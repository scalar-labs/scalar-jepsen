(ns scalardb.elle-append-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.client :as client]
            [scalardb.core :as scalar]
            [scalardb.elle-append :as elle-append]
            [spy.core :as spy])
  (:import (com.scalar.db.api DistributedTransaction
                              Get
                              Put
                              Result)
           (com.scalar.db.io Key
                             TextValue)
           (com.scalar.db.exception.transaction CommitException
                                                CrudException
                                                UnknownTransactionStatusException)
           (java.util Optional)))

(def ^:dynamic test-records (atom {0 {} 1 {} 2 {} 3 {} 4 {}}))

(def ^:dynamic get-count (atom 0))
(def ^:dynamic put-count (atom 0))
(def ^:dynamic commit-count (atom 0))
(def ^:dynamic rollback-count (atom 0))

(defn- key->id
  [^Key k]
  (-> k .get first .get))

(defn- mock-result
  [id]
  (reify
    Result
    (getValue [_ column]
      (if-let [v (get (@test-records id) (keyword column))]
        (->> v (TextValue. column) Optional/of)
        (Optional/empty)))))

(defn- mock-get
  [^Get g]
  (let [id (-> g .getPartitionKey key->id)]
    (swap! get-count inc)
    (if (seq (@test-records id))
      (Optional/of (mock-result id))
      (Optional/empty))))

(defn- mock-put
  [^Put p]
  (let [id (-> p .getPartitionKey key->id)
        v (some-> p .getValues (get "val") .getString .get)]
    (swap! test-records #(update % id assoc :val v))
    (swap! put-count inc)))

(def mock-transaction
  (reify
    DistributedTransaction
    (getId [_] "test-tx")
    (^Optional get [_ ^Get g] (mock-get g))
    (^void put [_ ^Put p] (mock-put p))
    (^void commit [_] (swap! commit-count inc))
    (^void rollback [_] (swap! rollback-count inc))))

(def mock-transaction-throws-exception
  (reify
    DistributedTransaction
    (getId [_] "failed-tx")
    (^Optional get [_ ^Get _] (throw (CrudException. "get failed" nil)))
    (^void put [_ ^Put _] (throw (CrudException. "put failed" nil)))
    (^void commit [_] (throw (CommitException. "commit failed" nil)))
    (^void rollback [_] (swap! rollback-count inc))))

(def mock-transaction-throws-unknown
  (reify
    DistributedTransaction
    (getId [_] "unknown-state-tx")
    (^Optional get [_ ^Get g] (mock-get g))
    (^void put [_ ^Put p] (mock-put p))
    (^void commit [_] (throw (UnknownTransactionStatusException. "unknown state" nil)))
    (^void rollback [_] (swap! rollback-count inc))))

(defn- mock-piggyback-transaction
  "Mimics the ScalarDB Cluster client with piggyback-begin: getId throws until
  the first operation begins the transaction"
  []
  (let [begun? (atom false)]
    (reify
      DistributedTransaction
      (getId [_]
        (if @begun?
          "piggyback-tx"
          (throw (IllegalStateException. "not begun"))))
      (^Optional get [_ ^Get g] (reset! begun? true) (mock-get g))
      (^void put [_ ^Put p] (reset! begun? true) (mock-put p))
      (^void commit [_] (reset! begun? true) (swap! commit-count inc))
      (^void rollback [_] (swap! rollback-count inc)))))

(def mock-not-begun-transaction-throws-exception
  (reify
    DistributedTransaction
    (getId [_] (throw (IllegalStateException. "not begun")))
    (^Optional get [_ ^Get _] (throw (CrudException. "get failed" nil)))
    (^void put [_ ^Put _] (throw (CrudException. "put failed" nil)))
    (^void commit [_] (throw (CommitException. "commit failed" nil)))
    (^void rollback [_] (swap! rollback-count inc))))

(def mock-not-begun-transaction-throws-unknown
  "getId keeps throwing, as when write buffering begins and commits a
  transaction with only blind writes in one batch"
  (reify
    DistributedTransaction
    (getId [_] (throw (IllegalStateException. "not begun")))
    (^Optional get [_ ^Get g] (mock-get g))
    (^void put [_ ^Put p] (mock-put p))
    (^void commit [_] (throw (UnknownTransactionStatusException. "unknown state" nil)))
    (^void rollback [_] (swap! rollback-count inc))))

(deftest append-client-init-test
  (with-redefs [scalar/setup-transaction-tables (spy/spy)
                scalar/prepare-transaction-service! (spy/spy)]
    (let [client (client/open! (elle-append/->AppendClient (atom false))
                               nil nil)]
      (client/setup! client nil)
      (is (true? @(:initialized? client)))
      (is (spy/called-n-times? scalar/setup-transaction-tables 6))
      (is (spy/called-once? scalar/prepare-transaction-service!))

        ;; setup isn't executed
      (client/setup! client nil)
      (is (spy/called-n-times? scalar/setup-transaction-tables 6)))))

(deftest append-client-invoke-test
  (binding [test-records (atom {0 {} 1 {} 2 {} 3 {} 4 {}})
            get-count (atom 0)
            put-count (atom 0)
            commit-count (atom 0)]
    (with-redefs [scalar/start-transaction (spy/stub mock-transaction)]
      (let [client (client/open! (elle-append/->AppendClient (atom false))
                                 nil nil)
            result (client/invoke! client
                                   {:isolation-level :serializable
                                    :table-id (atom 1)}
                                   {:type :invoke
                                    :f :txn
                                    :value [0
                                            [[:r 1 nil]
                                             [:append 1 0]
                                             [:r 0 nil]
                                             [:append 1 1]
                                             [:append 3 0]]]})]
        (is (spy/called-once? scalar/start-transaction))
        (is (= 5 @get-count))
        (is (= 3 @put-count))
        (is (= 1 @commit-count))
        (is (= {0 {} 1 {:val "0,1"} 2 {} 3 {:val "0"} 4 {}}
               @test-records))
        (is (= :ok (:type result)))
        (is (= "test-tx" (:tx-id result)))))))

(deftest append-client-invoke-crud-exception-test
  (binding [rollback-count (atom 0)]
    (with-redefs [scalar/start-transaction (spy/stub mock-transaction-throws-exception)
                  scalar/try-reconnection! (spy/spy)]
      (let [client (client/open! (elle-append/->AppendClient (atom false))
                                 nil nil)
            result (client/invoke! client
                                   {:isolation-level :serializable
                                    :table-id (atom 1)}
                                   {:type :invoke
                                    :f :txn
                                    :value [0 [[:r 1 nil]]]})]
        (is (spy/called-once? scalar/start-transaction))
        (is (spy/called-once? scalar/try-reconnection!))
        (is (= 1 @rollback-count))
        (is (= :fail (:type result)))
        (is (= "failed-tx" (:tx-id result)))))))

(deftest append-client-invoke-piggyback-begin-test
  (binding [test-records (atom {0 {} 1 {} 2 {} 3 {} 4 {}})
            get-count (atom 0)
            put-count (atom 0)
            commit-count (atom 0)]
    (with-redefs [scalar/start-transaction (spy/stub (mock-piggyback-transaction))]
      (let [client (client/open! (elle-append/->AppendClient (atom false))
                                 nil nil)
            result (client/invoke! client
                                   {:isolation-level :serializable
                                    :table-id (atom 1)}
                                   {:type :invoke
                                    :f :txn
                                    :value [0
                                            [[:r 1 nil]
                                             [:append 1 0]]]})]
        (is (= 1 @commit-count))
        (is (= :ok (:type result)))
        (is (= "piggyback-tx" (:tx-id result)))))))

(deftest append-client-invoke-not-begun-test
  (binding [rollback-count (atom 0)]
    (with-redefs [scalar/start-transaction (spy/stub mock-not-begun-transaction-throws-exception)
                  scalar/try-reconnection! (spy/spy)]
      (let [client (client/open! (elle-append/->AppendClient (atom false))
                                 nil nil)
            result (client/invoke! client
                                   {:isolation-level :serializable
                                    :table-id (atom 1)}
                                   {:type :invoke
                                    :f :txn
                                    :value [0 [[:r 1 nil]]]})]
        (is (= 1 @rollback-count))
        (is (= :fail (:type result)))
        (is (nil? (:tx-id result)))))))

(deftest append-client-invoke-unknown-exception-test
  (binding [get-count (atom 0)
            put-count (atom 0)]
    (with-redefs [scalar/start-transaction (spy/stub mock-transaction-throws-unknown)
                  scalar/try-reconnection! (spy/spy)]
      (let [client (client/open! (elle-append/->AppendClient (atom false))
                                 nil nil)
            result (client/invoke! client
                                   {:isolation-level :serializable
                                    :table-id (atom 1)
                                    :unknown-tx (atom #{})}
                                   {:type :invoke
                                    :f :txn
                                    :value [0
                                            [[:r 1 nil]
                                             [:append 1 0]]]})]
        (is (spy/called-once? scalar/start-transaction))
        (is (spy/not-called? scalar/try-reconnection!))
        (is (= 2 @get-count))
        (is (= 1 @put-count))
        (is (= :info (:type result)))
        (is (= "unknown-state-tx" (:tx-id result)))
        (is (= "unknown-state-tx" (get-in result
                                          [:error :unknown-tx-status])))))))

(deftest append-client-invoke-unknown-exception-not-begun-test
  (binding [test-records (atom {0 {} 1 {} 2 {} 3 {} 4 {}})
            get-count (atom 0)
            put-count (atom 0)]
    (with-redefs [scalar/start-transaction (spy/stub mock-not-begun-transaction-throws-unknown)
                  scalar/try-reconnection! (spy/spy)]
      (let [client (client/open! (elle-append/->AppendClient (atom false))
                                 nil nil)
            unknown-tx (atom #{})
            result (client/invoke! client
                                   {:isolation-level :serializable
                                    :table-id (atom 1)
                                    :unknown-tx unknown-tx}
                                   {:type :invoke
                                    :f :txn
                                    :value [0
                                            [[:r 1 nil]
                                             [:append 1 0]]]})]
        (is (spy/not-called? scalar/try-reconnection!))
        (is (= :info (:type result)))
        (is (nil? (:tx-id result)))
        (is (= {:unknown-tx-status nil} (:error result)))
        (is (empty? @unknown-tx))))))
