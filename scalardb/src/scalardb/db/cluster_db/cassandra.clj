(ns scalardb.db.cluster-db.cassandra
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [warn]]
            [jepsen.k8s.core :as k8s]
            [jepsen.k8s.helm :as helm]
            [scalardb.db.cluster :refer [get-load-balancer-ip WIPE_TIMEOUT]]
            [scalardb.db.cluster-db.cluster-db :refer [ClusterDb
                                                       ClusterDbFileOptions
                                                       ClusterDbLogs
                                                       ClusterDbTableOptions]])
  (:import (java.util Properties)))

(def ^:private ^:const CASSANDRA_NAME "cassandra-scalardb-cluster")
(def ^:private ^:const CASSANDRA_USER "cassandra")
(def ^:private ^:const CASSANDRA_PASSWORD "cassandra")
(def ^:private ^:const CASSANDRA_REPLICA_COUNT 3)
(def ^:private ^:const CASSANDRA_CHART_VERSION "12.3.10")
(def ^:private ^:const CASSANDRA_VERSION "5.0.9")
(def ^:private ^:const CASSANDRA_DATA_DIR "/var/lib/cassandra")
(def ^:private ^:const CASSANDRA_IMAGE
  (str "docker.io/library/cassandra:" CASSANDRA_VERSION))
(def ^:private ^:const PREPARE_CONFIG_COMMAND
  (str "cp -R /etc/cassandra/. /work/ && "
       "sed -i 's/^commitlog_sync:.*/commitlog_sync: batch/' /work/cassandra.yaml && "
       "sed -i '/^commitlog_sync_period:/d' /work/cassandra.yaml"))

(defn- internal-contact-points
  []
  (->> (range CASSANDRA_REPLICA_COUNT)
       (map #(str CASSANDRA_NAME "-" % "." CASSANDRA_NAME
                  "-headless.default.svc.cluster.local"))
       (str/join ",")))

(defrecord ClusterDbCassandra []
  ClusterDb
  (get-storage-type [_] "cassandra")

  (get-contact-points [_] (internal-contact-points))

  (get-username [_] CASSANDRA_USER)

  (get-password [_] CASSANDRA_PASSWORD)

  (get-lb-service-name [_] CASSANDRA_NAME)

  (install! [_ test]
    (helm/repo-add! test "bitnami" "https://charts.bitnami.com/bitnami"))

  (configure! [_ _])

  (start! [_ test]
    (helm/install!
     test
     {:release CASSANDRA_NAME
      :chart "bitnami/cassandra"
      :version CASSANDRA_CHART_VERSION
      :wait? true
      :timeout "600s"
      :set {:dbUser.user CASSANDRA_USER
            :dbUser.password CASSANDRA_PASSWORD
            :replicaCount CASSANDRA_REPLICA_COUNT
            :persistence.enabled true
            :persistence.mountPath CASSANDRA_DATA_DIR
            ;; The official entrypoint needs root to chown the data/config,
            ;; and Chaos Mesh needs a writable root filesystem.
            ;; See the comment in the PostgreSQL backend.
            :containerSecurityContext.enabled false
            :podSecurityContext.enabled false
            :service.type "LoadBalancer"
            :jvm.maxHeapSize "1024M"
            :jvm.newHeapSize "256M"
            :resourcesPreset "none"
            :resources.requests.cpu "250m"
            :resources.requests.memory "1Gi"
            :resources.limits.cpu "1"
            :resources.limits.memory "2Gi"
            "command[0]" "/usr/local/bin/docker-entrypoint.sh"
            "command[1]" "cassandra"
            "command[2]" "-f"
            "initContainers[0].name" "prepare-cassandra-config"
            "initContainers[0].image" CASSANDRA_IMAGE
            "initContainers[0].command[0]" "bash"
            "initContainers[0].command[1]" "-ec"
            "initContainers[0].args[0]" PREPARE_CONFIG_COMMAND
            "initContainers[0].volumeMounts[0].name" "empty-dir"
            "initContainers[0].volumeMounts[0].mountPath" "/work"
            "initContainers[0].volumeMounts[0].subPath" "app-default-conf-dir"
            "extraVolumeMounts[0].name" "empty-dir"
            "extraVolumeMounts[0].mountPath" "/etc/cassandra"
            "extraVolumeMounts[0].subPath" "app-default-conf-dir"
            :image.repository "library/cassandra"
            :image.tag CASSANDRA_VERSION
            :volumePermissions.image.repository "bitnamilegacy/os-shell"
            :metrics.image.repository "bitnamilegacy/cassandra-exporter"
            :global.security.allowInsecureImages true}}))

  (wipe! [_ test]
    (doseq [cmd [#(helm/uninstall! test {:release CASSANDRA_NAME
                                         :timeout WIPE_TIMEOUT
                                         :ignore-not-found? true})
                 #(k8s/kubectl! test :delete :pvc
                                :-l (str "app.kubernetes.io/instance="
                                         CASSANDRA_NAME)
                                :--timeout WIPE_TIMEOUT
                                "--ignore-not-found=true")]]
      (try (cmd)
           (catch Exception e (warn e "Failed to exec wipe command")))))

  (create-storage-properties [_ test]
    (let [ip (get-load-balancer-ip test CASSANDRA_NAME)]
      (doto (Properties.)
        (.setProperty "scalar.db.storage" "cassandra")
        (.setProperty "scalar.db.contact_points" ip)
        (.setProperty "scalar.db.username" CASSANDRA_USER)
        (.setProperty "scalar.db.password" CASSANDRA_PASSWORD))))

  ClusterDbFileOptions
  (file-io-options [_]
    ;; The persistent volume is mounted at /var/lib/cassandra and holds the
    ;; SSTables, the commit log, the hints and the saved caches. Fault the
    ;; whole volume so a write can't reach any of them.
    {:volume-path CASSANDRA_DATA_DIR
     :file-path (str CASSANDRA_DATA_DIR "/**/*")
     :pod-selector {"app.kubernetes.io/instance" CASSANDRA_NAME
                    "app.kubernetes.io/name" "cassandra"}
     :container-names ["cassandra"]})

  ClusterDbLogs
  (log-selector [_] {"app.kubernetes.io/instance" CASSANDRA_NAME})

  ClusterDbTableOptions
  (create-table-opts [_ _]
    {"replication-strategy" "SimpleStrategy"
     "compaction-strategy" "LCS"
     "replication-factor" (str CASSANDRA_REPLICA_COUNT)}))

(defn gen-cluster-db [] (->ClusterDbCassandra))
