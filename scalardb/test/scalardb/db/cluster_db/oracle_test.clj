(ns scalardb.db.cluster-db.oracle-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jepsen.k8s.core :as k8s]
            [scalardb.db.cluster-db.cluster-db :as cluster-db]
            [scalardb.db.cluster-db.oracle :as oracle]))

(defn- command-string
  [args]
  (str/join " " (map #(if (keyword? %) (name %) (str %)) args)))

(defn- stub-kubectl!
  "Records kubectl calls and returns the given MAX_STRING_SIZE values in order."
  [commands values]
  (fn [_ & args]
    (let [command (command-string args)]
      (swap! commands conj command)
      (when (str/includes? command "FROM database_properties")
        (let [value (first @values)]
          (swap! values rest)
          value)))))

(deftest start-test
  (testing "leaves a database that is already EXTENDED alone"
    (let [commands (atom [])
          values (atom ["Session altered.\n\nEXTENDED\n"])]
      (with-redefs [k8s/kubectl! (stub-kubectl! commands values)]
        (cluster-db/start! (oracle/gen-cluster-db) {}))
      (is (some #(str/includes?
                  % "rollout status statefulset/oracle-scalardb-cluster")
                @commands))
      (is (= 1 (count (filter #(str/includes? % "FROM database_properties")
                              @commands))))
      (let [query (first (filter #(str/includes? % "FROM database_properties")
                                 @commands))]
        (is (< (str/index-of query "SET HEADING OFF")
               (str/index-of query "ALTER SESSION SET CONTAINER"))))
      (is (not-any? #(str/includes? % "utl32k.sql") @commands))))

  (testing "migrates a STANDARD database"
    (let [commands (atom [])
          values (atom ["Session altered.\n\nSTANDARD\n"
                        "Session altered.\n\nEXTENDED\n"])
          migration-command #(str/includes? % "utl32k.sql")]
      (with-redefs [k8s/kubectl! (stub-kubectl! commands values)]
        (cluster-db/start! (oracle/gen-cluster-db) {}))
      (is (= 2 (count (filter #(str/includes? % "FROM database_properties")
                              @commands))))
      (let [migration (first (filter migration-command @commands))]
        (is (some? migration))
        (is (str/includes?
             migration "ALTER PLUGGABLE DATABASE FREEPDB1 CLOSE IMMEDIATE;"))
        (is (str/includes?
             migration "ALTER PLUGGABLE DATABASE FREEPDB1 OPEN UPGRADE;"))
        (is (str/includes? migration "ALTER SYSTEM SET MAX_STRING_SIZE=EXTENDED;"))
        (is (str/includes? migration "@?/rdbms/admin/utl32k.sql"))
        (is (str/includes? migration "@?/rdbms/admin/utlrp.sql"))
        (is (str/includes?
             migration "ALTER PLUGGABLE DATABASE CLOSE IMMEDIATE;"))
        (is (str/includes? migration "ALTER PLUGGABLE DATABASE OPEN;")))))

  (testing "fails when MAX_STRING_SIZE stays STANDARD"
    (let [commands (atom [])
          values (atom ["STANDARD" "STANDARD\n"])]
      (with-redefs [k8s/kubectl! (stub-kubectl! commands values)]
        (is (thrown? clojure.lang.ExceptionInfo
                     (cluster-db/start! (oracle/gen-cluster-db) {})))))))
