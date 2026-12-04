(ns scalardb.db.cluster-db.cassandra-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.k8s.helm :as helm]
            [scalardb.db.cluster :as cluster]
            [scalardb.db.cluster-db.cassandra :as cassandra]
            [scalardb.db.cluster-db.cluster-db :as cluster-db]
            [scalardb.db-extend :as ext]))

(deftest connection-settings-test
  (let [db (cassandra/gen-cluster-db)]
    (is (= "cassandra" (cluster-db/get-storage-type db)))
    (is (= (str "cassandra-scalardb-cluster-0."
                "cassandra-scalardb-cluster-headless.default.svc.cluster.local,"
                "cassandra-scalardb-cluster-1."
                "cassandra-scalardb-cluster-headless.default.svc.cluster.local,"
                "cassandra-scalardb-cluster-2."
                "cassandra-scalardb-cluster-headless.default.svc.cluster.local")
           (cluster-db/get-contact-points db)))
    (is (= "cassandra" (cluster-db/get-username db)))
    (is (= "cassandra" (cluster-db/get-password db)))))

(deftest start-settings-test
  (let [install-opts (atom nil)
        db (cassandra/gen-cluster-db)]
    (with-redefs [helm/install! (fn [_ opts] (reset! install-opts opts))]
      (cluster-db/start! db {}))
    (is (= "cassandra-scalardb-cluster" (:release @install-opts)))
    (is (= "bitnami/cassandra" (:chart @install-opts)))
    (is (= "12.3.10" (:version @install-opts)))
    (is (true? (:wait? @install-opts)))
    (is (= "600s" (:timeout @install-opts)))
    (is (= 3 (get-in @install-opts [:set :replicaCount])))
    (is (true? (get-in @install-opts [:set :persistence.enabled])))
    (is (= "/var/lib/cassandra"
           (get-in @install-opts [:set :persistence.mountPath])))
    (is (= "library/cassandra"
           (get-in @install-opts [:set :image.repository])))
    (is (= "5.0.9" (get-in @install-opts [:set :image.tag])))
    (is (false? (get-in @install-opts
                        [:set :containerSecurityContext.enabled])))
    (is (false? (get-in @install-opts [:set :podSecurityContext.enabled])))
    (is (= "/usr/local/bin/docker-entrypoint.sh"
           (get-in @install-opts [:set "command[0]"])))
    (is (= "cassandra" (get-in @install-opts [:set "command[1]"])))
    (is (= "-f" (get-in @install-opts [:set "command[2]"])))
    (is (= "prepare-cassandra-config"
           (get-in @install-opts [:set "initContainers[0].name"])))
    (is (= "docker.io/library/cassandra:5.0.9"
           (get-in @install-opts [:set "initContainers[0].image"])))
    (is (= (str "cp -R /etc/cassandra/. /work/ && "
                "sed -i 's/^commitlog_sync:.*/commitlog_sync: batch/' "
                "/work/cassandra.yaml && "
                "sed -i '/^commitlog_sync_period:/d' /work/cassandra.yaml")
           (get-in @install-opts [:set "initContainers[0].args[0]"])))
    (is (= "app-default-conf-dir"
           (get-in @install-opts
                   [:set "initContainers[0].volumeMounts[0].subPath"])))
    (is (= "/etc/cassandra"
           (get-in @install-opts
                   [:set "extraVolumeMounts[0].mountPath"])))
    (is (= "app-default-conf-dir"
           (get-in @install-opts
                   [:set "extraVolumeMounts[0].subPath"])))))

(deftest create-storage-properties-test
  (with-redefs [cluster/get-load-balancer-ip (fn [_ _] "192.0.2.1")]
    (let [properties (cluster-db/create-storage-properties
                      (cassandra/gen-cluster-db)
                      {})]
      (is (= "cassandra"
             (.getProperty properties "scalar.db.storage")))
      (is (= "192.0.2.1"
             (.getProperty properties "scalar.db.contact_points")))
      (is (= "cassandra"
             (.getProperty properties "scalar.db.username")))
      (is (= "cassandra"
             (.getProperty properties "scalar.db.password"))))))

(deftest create-table-opts-test
  (let [backend-db (cassandra/gen-cluster-db)
        expected {"replication-strategy" "SimpleStrategy"
                  "compaction-strategy" "LCS"
                  "replication-factor" "3"}]
    (is (= expected (cluster-db/create-table-opts backend-db {})))
    (is (= expected
           (ext/create-table-opts (cluster/->ExtCluster backend-db) {})))
    (is (= {}
           (ext/create-table-opts (cluster/->ExtCluster (Object.)) {})))))
