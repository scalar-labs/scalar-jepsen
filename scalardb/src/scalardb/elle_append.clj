(ns scalardb.elle-append
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.independent :as independent]
            [jepsen.tests.cycle.append :as append]
            [scalardb.core :as scalar :refer [KEYSPACE
                                              INITIAL_TABLE_ID
                                              DEFAULT_TABLE_COUNT
                                              RETRIES_FOR_ADDING_TABLES]])
  (:import (com.scalar.db.api Get
                              Put)
           (com.scalar.db.io IntValue
                             TextValue
                             Key)
           (com.scalar.db.exception.transaction
            UnknownTransactionStatusException)))

(def ^:const TABLE "txn")
(def ^:private ^:const ID "id")
(def ^:private ^:const VALUE "val")
(def ^:const SCHEMA {:transaction true
                     :partition-key [ID]
                     :clustering-key []
                     :columns {(keyword ID) "INT" (keyword VALUE) "TEXT"}})

(defn prepare-get
  [table id]
  (-> (Key. [(IntValue. ID id)])
      (Get.)
      (.forNamespace KEYSPACE)
      (.forTable table)))

(defn prepare-put
  [table id value]
  (-> (Key. [(IntValue. ID id)])
      (Put.)
      (.forNamespace KEYSPACE)
      (.forTable table)
      (.withValue (TextValue. VALUE value))))

(defn get-value
  [r]
  (some-> r .get (.getValue VALUE) .get .getString .get))

(defn tx-insert
  [tx table id value]
  (.put tx (prepare-put table id value)))

(defn tx-update
  [tx table id prev value]
  (.put tx (prepare-put table id (str prev "," value))))

(defn- tx-execute
  [seq-id tx [f k v]]
  (let [table (str TABLE seq-id \_ (mod (hash k) DEFAULT_TABLE_COUNT))]
    [f k (case f
           :r (let [result (.get tx (prepare-get table k))]
                (when (.isPresent result)
                  (mapv #(Long/valueOf %)
                        (str/split (get-value result) #","))))
           :append (let [v' (str v)
                         result (.get tx (prepare-get table k))]
                     (if (.isPresent result)
                       (tx-update tx table k (get-value result) v')
                       (tx-insert tx table k v'))
                     v))]))

(defn setup-tables
  [test]
  (doseq [id (range (inc INITIAL_TABLE_ID))
          i (range DEFAULT_TABLE_COUNT)]
    (scalar/setup-transaction-tables
     test [{(keyword (str KEYSPACE \. TABLE id \_ i)) SCHEMA}])))

(defn add-tables
  [test next-id]
  (let [table-id (:table-id test)]
    (when (< @table-id next-id)
      (locking table-id
        (when (< @table-id next-id)
          (info (str "Creating new tables for " next-id))
          (doseq [i (range DEFAULT_TABLE_COUNT)]
            (scalar/setup-transaction-tables
             test
             [{(keyword (str KEYSPACE \. TABLE next-id \_ i)) SCHEMA}]
             RETRIES_FOR_ADDING_TABLES))
          ;; publish the new ID only once every table exists
          (reset! table-id next-id))))))

(defrecord AppendClient [initialized?]
  client/Client
  (open! [_ _ _]
    (AppendClient. initialized?))

  (setup! [_ test]
    (locking initialized?
      (when (compare-and-set! initialized? false true)
        (setup-tables test)
        (scalar/prepare-transaction-service! test))))

  (invoke! [_ test op]
    (if-let [tx (try (scalar/start-transaction test)
                     (catch Exception e (warn e "Starting a transaction failed")))]
      ;; Record the transaction ID in every completion so that an op in an
      ;; anomaly can be matched with the IDs in the ScalarDB logs. Read it at
      ;; completion, not here: with piggyback-begin, the transaction has not
      ;; begun yet.
      (let [[seq-id txn] (:value op)]
        (try
          (when (<= @(:table-id test) seq-id)
            ;; add tables for the next sequence
            (add-tables test (inc seq-id)))
          (let [txn' (mapv (partial tx-execute seq-id tx) txn)]
            (.commit tx)
            (assoc op
                   :type :ok
                   :value (independent/tuple seq-id txn')
                   :tx-id (scalar/tx-id tx)))
          (catch UnknownTransactionStatusException e
            (if-let [id (scalar/tx-id tx)]
              (do
                (swap! (:unknown-tx test) conj id)
                (warn e "Unknown transaction: " id)
                (assoc op :type :info :tx-id id :error {:unknown-tx-status id}))
              (do
                (warn e "Unknown transaction status, but the transaction has not begun")
                (assoc op :type :info :error {:unknown-tx-status nil}))))
          (catch Exception e
            (warn e "An error occurred during the transaction")
            (scalar/rollback-txs [tx])
            (scalar/try-reconnection! test scalar/prepare-transaction-service!)
            (assoc op
                   :type :fail
                   :tx-id (scalar/tx-id tx)
                   :error {:crud-error (.getMessage e)}))))
      (do
        (scalar/try-reconnection! test scalar/prepare-transaction-service!)
        (assoc op :type :fail :error {:tx-error "starting tx failed"}))))

  (close! [_ _])

  (teardown! [_ test]
    (scalar/close-all! test)))

(defn append-test
  [opts]
  (append/test {:key-count 10
                :min-txn-length 1
                :max-txn-length 10
                :max-writes-per-key 10
                :consistency-models (:consistency-model opts)}))

(defn workload
  [opts]
  {:client (->AppendClient (atom false))
   :generator (independent/concurrent-generator
               (:concurrency opts)
               (range)
               (fn [_]
                 (->> (:generator (append-test opts))
                      (gen/limit 100)
                      (gen/process-limit
                       (:concurrency opts)))))
   :checker (scalar/independent-checker (:checker (append-test opts)))})
