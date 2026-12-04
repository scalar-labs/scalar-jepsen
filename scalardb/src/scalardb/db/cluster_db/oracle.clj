(ns scalardb.db.cluster-db.oracle
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.k8s.core :as k8s]
            [scalardb.db.cluster :refer [get-k8s-node-ip WIPE_TIMEOUT]]
            [scalardb.db.cluster-db.cluster-db :refer [ClusterDb
                                                       ClusterDbFileOptions
                                                       ClusterDbLogs]])
  (:import (java.util Properties)))

(def ^:private ^:const ORACLE_NAME "oracle-scalardb-cluster")
(def ^:private ^:const ORACLE_MANIFEST_YAML "oracle-free-jepsen.yaml")
(def ^:private ^:const ORACLE_USER "system")
(def ^:private ^:const ORACLE_PASSWORD "Str0ng!Pass")
(def ^:private ^:const ORACLE_PDB "FREEPDB1")
(def ^:private ^:const PDB_READY_TIMEOUT_SEC 600)
(def ^:private ^:const PDB_READY_INTERVAL_SEC 10)

(defn- sqlplus!
  "Runs SQL as SYSDBA in the Oracle pod."
  [test sql]
  (k8s/kubectl! test :exec (str ORACLE_NAME "-0") :-- :bash :-c
                (str "sqlplus -s / as sysdba <<'EOSQL'\n" sql "\nEOSQL")))

(defn- pdb-ready?
  [test]
  (try
    (k8s/kubectl! test :exec (str ORACLE_NAME "-0") :-- :bash :-c
                  (str "${ORACLE_BASE}/healthcheck.sh " ORACLE_PDB))
    true
    (catch Exception _ false)))

(defn- wait-for-pdb!
  "Waits until the image finished initializing and the PDB is open read-write.
  The TCP readiness probe passes as soon as the listener starts, which on a
  fresh volume happens before the PDB is ready."
  ([test] (wait-for-pdb! PDB_READY_TIMEOUT_SEC test))
  ([timeout-sec test]
   (when-not (pdb-ready? test)
     (if (>= PDB_READY_INTERVAL_SEC timeout-sec)
       (throw (ex-info "Timed out waiting for the Oracle PDB"
                       {:pdb ORACLE_PDB}))
       (do
         (Thread/sleep (* PDB_READY_INTERVAL_SEC 1000))
         (recur (- timeout-sec PDB_READY_INTERVAL_SEC) test))))))

(defn- max-string-size
  "Reads MAX_STRING_SIZE from the PDB, the same property ScalarDB checks."
  [test]
  (->> (sqlplus! test (str "WHENEVER SQLERROR EXIT FAILURE\n"
                           "SET HEADING OFF FEEDBACK OFF PAGESIZE 0 LINESIZE 200\n"
                           "ALTER SESSION SET CONTAINER=" ORACLE_PDB ";\n"
                           "SELECT property_value FROM database_properties "
                           "WHERE property_name = 'MAX_STRING_SIZE';\n"
                           "EXIT"))
       str/split-lines
       (map str/trim)
       (filter #{"STANDARD" "EXTENDED"})
       first))

(defn- enable-extended-max-string-size!
  "Migrates the PDB to MAX_STRING_SIZE=EXTENDED. The parameter is PDB-scoped
  and irreversible, so the caller checks the current value first."
  [test]
  (info "Migrating" ORACLE_PDB "to MAX_STRING_SIZE=EXTENDED")
  (sqlplus! test (str/join
                  "\n"
                  ["WHENEVER SQLERROR EXIT FAILURE"
                   (str "ALTER PLUGGABLE DATABASE " ORACLE_PDB
                        " CLOSE IMMEDIATE;")
                   (str "ALTER PLUGGABLE DATABASE " ORACLE_PDB " OPEN UPGRADE;")
                   (str "ALTER SESSION SET CONTAINER=" ORACLE_PDB ";")
                   "ALTER SYSTEM SET MAX_STRING_SIZE=EXTENDED;"
                   "@?/rdbms/admin/utl32k.sql"
                   "@?/rdbms/admin/utlrp.sql"
                   ;; utl32k.sql ends with WHENEVER SQLERROR CONTINUE.
                   "WHENEVER SQLERROR EXIT FAILURE"
                   "ALTER PLUGGABLE DATABASE CLOSE IMMEDIATE;"
                   "ALTER PLUGGABLE DATABASE OPEN;"
                   "EXIT"])))

(defn- ensure-extended-max-string-size!
  "ScalarDB declares COLLATE BINARY on TEXT columns, which Oracle rejects with
  ORA-43929 unless MAX_STRING_SIZE is EXTENDED."
  [test]
  (wait-for-pdb! test)
  (if (= "EXTENDED" (max-string-size test))
    (info "MAX_STRING_SIZE is already EXTENDED")
    (do
      (enable-extended-max-string-size! test)
      (when-not (= "EXTENDED" (max-string-size test))
        (throw (ex-info "MAX_STRING_SIZE is not EXTENDED after the migration"
                        {:pdb ORACLE_PDB}))))))

(defrecord ClusterDbOracle []
  ClusterDb
  (get-storage-type [_] "jdbc")

  (get-contact-points [_]
    "jdbc:oracle:thin:@oracle-scalardb-cluster.default.svc.cluster.local:1521/FREEPDB1")

  (get-username [_] ORACLE_USER)

  (get-password [_] ORACLE_PASSWORD)

  ;; Oracle is reached via NodePort + node IP, not a LoadBalancer.
  (get-lb-service-name [_] nil)

  (install! [_ _])

  (configure! [_ test]
    (try
      (k8s/kubectl! test :delete :secret "oracle-scalardb-cluster-secret")
      (catch Exception _))
    (k8s/kubectl! test :create :secret :generic "oracle-scalardb-cluster-secret"
                  (str "--from-literal=ORACLE_PASSWORD=" ORACLE_PASSWORD)))

  (start! [_ test]
    (k8s/kubectl! test :apply :-f ORACLE_MANIFEST_YAML)
    (k8s/kubectl! test :rollout :status (str "statefulset/" ORACLE_NAME)
                  :--timeout "300s")
    (ensure-extended-max-string-size! test))

  (wipe! [_ test]
    (doseq [cmd [#(k8s/kubectl! test :delete :-f ORACLE_MANIFEST_YAML
                                :--timeout WIPE_TIMEOUT "--ignore-not-found=true")
                 #(k8s/kubectl! test :delete :pvc "data-oracle-scalardb-cluster-0"
                                :--timeout WIPE_TIMEOUT "--ignore-not-found=true")]]
      (try (cmd)
           (catch Exception e (warn e "Failed to exec wipe command")))))

  (create-storage-properties [_ test]
    (let [ip (get-k8s-node-ip test)]
      (doto (Properties.)
        (.setProperty "scalar.db.storage" "jdbc")
        (.setProperty "scalar.db.contact_points"
                      (str "jdbc:oracle:thin:@" ip ":31521/FREEPDB1"))
        (.setProperty "scalar.db.username" ORACLE_USER)
        (.setProperty "scalar.db.password" ORACLE_PASSWORD))))

  ClusterDbFileOptions
  (file-io-options [_]
    {:volume-path "/opt/oracle/oradata"
     :file-path "/opt/oracle/oradata/**/*"
     :pod-selector {:app ORACLE_NAME}
     :container-names ["oracle"]})

  ClusterDbLogs
  (log-selector [_] {:app ORACLE_NAME}))

(defn gen-cluster-db [] (->ClusterDbOracle))
