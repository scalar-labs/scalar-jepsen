(ns scalardb.core
  (:require [cheshire.core :as cheshire]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.checker :as checker]
            [jepsen.independent :as independent]
            [scalardb.db-extend :as ext])
  (:import (com.scalar.db.api TransactionState)
           (com.scalar.db.schemaloader SchemaLoader)
           (com.scalar.db.service TransactionFactory
                                  StorageFactory)
           (com.scalar.db.transaction.consensuscommit CoordinatorStateAccessor)))

(def ^:const RETRIES 20)
(def ^:const RETRIES_FOR_ADDING_TABLES 5)
(def ^:const RETRIES_FOR_RECONNECTION 3)
(def ^:const FAILURES_BEFORE_RECOVERY 5)
(def ^:const MAX_RECOVERIES 2)
(def ^:private ^:const NUM_FAILURES_FOR_RECONNECTION 1000)
(def ^:private ^:const MAX_WAIT_MILLIS 32000)
(def ^:const INITIAL_TABLE_ID 1)
(def ^:const DEFAULT_TABLE_COUNT 3)

(def ^:const KEYSPACE "jepsen")
(def ^:const VERSION "tx_version")

(defn compute-exponential-backoff
  [r]
  (min MAX_WAIT_MILLIS (reduce * 1000 (repeat r 2))))

(defn exponential-backoff
  [r]
  (Thread/sleep (compute-exponential-backoff r)))

(defn setup-transaction-tables
  "Creates the given tables. The default budget is about 17 minutes per table;
  callers running during the test should pass RETRIES_FOR_ADDING_TABLES."
  ([test schemata] (setup-transaction-tables test schemata RETRIES))
  ([test schemata retries]
   (let [properties (ext/create-properties (:db test) test)
         options (ext/create-table-opts (:db test) test)]
     (doseq [schema (map cheshire/generate-string schemata)]
       (loop [remaining retries]
         (when (zero? remaining)
           (throw (ex-info "Failed to set up tables" {:schema schema})))
         (let [attempt (- retries remaining)]
           (when (pos? attempt)
             (exponential-backoff attempt)
             (try
               (SchemaLoader/repairAll properties schema options true)
               (catch Exception e (warn e "Repairing the schema failed")))
             (exponential-backoff attempt)))
         (let [result (try
                        (SchemaLoader/load properties schema options true)
                        :success
                        (catch Exception e
                          (warn e "Loading the schema failed")
                          :fail))]
           (when (= result :fail)
             (recur (dec remaining)))))))))

(defn- close-storage!
  [test]
  (let [storage (:storage test)]
    (locking storage
      (when @storage
        (.close @storage)
        (reset! storage nil)
        (info "The current storage service closed")))))

(defn- close-transaction!
  [test]
  (let [transaction (:transaction test)]
    (locking transaction
      (when @transaction
        (.close @transaction)
        (reset! transaction nil)
        (info "The current transaction service closed")))))

(defn close-all!
  [test]
  (close-storage! test)
  (close-transaction! test))

(defn- create-service-instance
  [test mode]
  (let [db (:db test)
        props (ext/create-properties db test)]
    (try
      (case mode
        :storage
        (-> (ext/create-storage-properties db test)
            StorageFactory/create
            .getStorage)

        :transaction
        (-> props
            TransactionFactory/create
            .getTransactionManager)

        (throw (ex-info (str "Unknown mode: " mode) {:mode mode})))
      (catch Exception e
        (warn e "Failed to create a service instance: " mode)))))

(defn- prepare-service!
  [test mode]
  (info "reconnecting to the cluster")
  (loop [tries RETRIES]
    (when (< tries RETRIES)
      (exponential-backoff (- RETRIES tries)))
    (if-not (pos? tries)
      (warn "Failed to connect to the cluster")
      (if-let [instance (create-service-instance test mode)]
        (do
          (condp = mode
            :storage (close-storage! test)
            :transaction (close-transaction! test))
          (reset! (mode test) instance)
          (info "reconnected to the cluster"))
        (when-not @(mode test)
          (recur (dec tries)))))))

(defn prepare-storage-service!
  [test]
  (prepare-service! test :storage))

(defn prepare-transaction-service!
  [test]
  (prepare-service! test :transaction))

(defn recover-connection!
  "Restart the DB nodes when supported, then reconnect the client."
  [test]
  (when-let [db (:db test)]
    (ext/restart-nodes! db test))
  (prepare-transaction-service! test))

(defn check-transaction-connection!
  [test]
  (when-not @(:transaction test)
    (prepare-transaction-service! test)))

(defn try-reconnection!
  [test prepare-fn]
  (when (= (swap! (:failures test) inc) NUM_FAILURES_FOR_RECONNECTION)
    (prepare-fn test)
    (reset! (:failures test) 0)))

(defn start-transaction
  [test]
  (some-> test :transaction deref .start))

(defn tx-id
  "Returns the ID of the transaction, or nil if the transaction has not begun.
  With piggyback-begin, the ScalarDB Cluster client begins a transaction with
  its first operation, and getId throws until then. Logs a warning when it
  returns nil, because nil is unexpected once an operation has succeeded."
  [tx]
  (try (.getId tx)
       (catch IllegalStateException e
         (warn "Could not get the transaction ID:" (.getMessage e))
         nil)))

(defn rollback-txs
  "Given transactions as a vector are rollbacked."
  [txs]
  (doseq [tx txs] (try (.rollback tx)
                       (catch Exception e (warn e "Rolling back the transaction failed")))))

(defn with-retry-and-recovery
  [connect-fn recover-fn test f]
  (loop [tries RETRIES
         failures 0]
    (when (< tries RETRIES)
      (exponential-backoff (- RETRIES tries)))
    (when (zero? (mod tries RETRIES_FOR_RECONNECTION))
      (connect-fn test))
    (if-let [results (f)]
      results
      (let [failures (inc failures)]
        (when (and recover-fn
                   (zero? (mod failures FAILURES_BEFORE_RECOVERY))
                   (<= (quot failures FAILURES_BEFORE_RECOVERY) MAX_RECOVERIES))
          (try
            (recover-fn test)
            (catch Exception e
              (warn e "Recovery failed"))))
        (if (pos? tries)
          (recur (dec tries) failures)
          (throw (ex-info "Failed to read records"
                          {:cause "Failed to read records"})))))))

(defmacro with-retry
  "If the result of the body is nil, it retries it"
  [connect-fn test & body]
  `(with-retry-and-recovery ~connect-fn nil ~test (fn [] ~@body)))

(defn- retry-when-exception*
  [tries f args fallback]
  (when (pos? tries)
    (let [res (try {:value (apply f args)}
                   (catch Exception e
                     (if (= tries 1)
                       (throw e)
                       {:exception e})))]
      (if-let [e (:exception res)]
        (do
          (warn e "An error occurred")
          (when fallback (fallback))
          (exponential-backoff (- RETRIES tries))
          (recur (dec tries) f args fallback))
        (:value res)))))

(defn retry-when-exception
  [f args & fallback]
  (retry-when-exception* RETRIES f args fallback))

(defn- is-committed-state?
  "Return true if the status is COMMITTED. Return nil if the read fails."
  [coordinator id]
  (try
    (let [state (.getState coordinator id)]
      (and (.isPresent state)
           (-> state .get .getState (.equals TransactionState/COMMITTED))))
    (catch Exception _ nil)))

(defn check-transaction-states
  "Return the number of COMMITTED states by checking the coordinator."
  [test ids]
  (if (seq ids)
    (do
      (when (nil? @(:storage test))
        (prepare-storage-service! test))
      (with-retry prepare-storage-service! test
        (let [coordinator (CoordinatorStateAccessor. @(:storage test))
              committed (map (partial is-committed-state? coordinator) ids)]
          (if (some nil? committed)
            nil
            (count (filter true? committed))))))
    0))

(defn- independent-stats-checker
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [result (checker/check (checker/stats) test history opts)]
        ;; ignore if no transaction succeeded
        (if (and (not (:valid? result))
                 (zero? (:ok-count result)))
          (assoc result :valid? true)
          result)))))

(defn- independent-workload-checker
  [workload-checker]
  (reify checker/Checker
    (check [_ test history opts]
      (let [result (checker/check workload-checker test history opts)]
        ;; ignore if no transaction succeeded
        (if (and (= (:valid? result) :unknown)
                 (= (:anomalies result) {:empty-transaction-graph true}))
          (assoc result :valid? true)
          result)))))

(defn independent-checker
  "wrapped checker for jepsen/independent"
  [workload-checker]
  (independent/checker
   (checker/compose
    {:stats (independent-stats-checker)
     :exceptions (checker/unhandled-exceptions)
     :workload (independent-workload-checker workload-checker)})))
