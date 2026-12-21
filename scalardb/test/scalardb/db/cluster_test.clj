(ns scalardb.db.cluster-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jepsen.k8s.chaos-mesh.stress :as stress]
            [jepsen.k8s.core :as k8s]
            [jepsen.store :as store]
            [scalardb.db.cluster :as cluster]
            [scalardb.db.cluster-db.cluster-db :as cluster-db]
            [spy.core :as spy]))

(def ^:private find-load-balancer-ip
  #'cluster/find-load-balancer-ip)

(def ^:private expose-loadbalancers!
  #'cluster/expose-loadbalancers!)

(def ^:private restart-nodes!
  #'cluster/restart-nodes!)

(defn- lb-service
  [name ingress]
  {:metadata {:name name}
   :spec {:type "LoadBalancer"}
   :status {:loadBalancer {:ingress [ingress]}}})

(deftest find-load-balancer-ip-test
  (testing "returns the ingress IP when present"
    (with-redefs [k8s/services
                  (spy/stub {:items [(lb-service "postgres" {:ip "1.2.3.4"})]})]
      (is (= "1.2.3.4" (find-load-balancer-ip {} "postgres")))))

  (testing "falls back to the ingress hostname when there is no IP (e.g. AWS)"
    (with-redefs [k8s/services
                  (spy/stub {:items [(lb-service "postgres"
                                                 {:hostname "abc.elb.amazonaws.com"})]})]
      (is (= "abc.elb.amazonaws.com" (find-load-balancer-ip {} "postgres")))))

  (testing "matches services by name prefix"
    (with-redefs [k8s/services
                  (spy/stub {:items [(lb-service "scalardb-cluster-envoy"
                                                 {:ip "10.0.0.9"})
                                     (lb-service "postgres" {:ip "1.2.3.4"})]})]
      (is (= "10.0.0.9"
             (find-load-balancer-ip {} "scalardb-cluster-envoy")))))

  (testing "ignores non-LoadBalancer services"
    (with-redefs [k8s/services
                  (spy/stub {:items [{:metadata {:name "postgres"}
                                      :spec {:type "ClusterIP"}
                                      :status {}}]})]
      (is (nil? (find-load-balancer-ip {} "postgres"))))))

(defn- node
  [addresses]
  {:status {:addresses addresses}})

(deftest get-k8s-node-ip-test
  (testing "prefers the node ExternalIP when it reports one (e.g. EKS/GKE)"
    (with-redefs [k8s/nodes
                  (spy/stub {:items [(node [{:type "ExternalIP" :address "1.2.3.4"}
                                            {:type "InternalIP" :address "10.0.0.1"}])]})]
      (is (= "1.2.3.4" (cluster/get-k8s-node-ip {})))))

  (testing "falls back to the InternalIP when no ExternalIP (e.g. kind)"
    (with-redefs [k8s/nodes
                  (spy/stub {:items [(node [{:type "InternalIP" :address "10.0.0.1"}])]})]
      (is (= "10.0.0.1" (cluster/get-k8s-node-ip {}))))))

(defn- backend-db
  [lb-name]
  (reify cluster-db/ClusterDb
    (get-lb-service-name [_] lb-name)
    (get-storage-type [_])
    (get-contact-points [_])
    (get-username [_])
    (get-password [_])
    (install! [_ _])
    (configure! [_ _])
    (start! [_ _])
    (wipe! [_ _])
    (create-storage-properties [_ _])))

(defn- annotated-services
  "Runs expose-loadbalancers! against a fixed service list and returns the set of
  service names that got the internet-facing annotation."
  [test lb-name services]
  (let [annotate (spy/spy)]
    (with-redefs [k8s/services (spy/stub {:items services})
                  k8s/kubectl! annotate]
      (expose-loadbalancers! test (backend-db lb-name)))
    (->> (spy/calls annotate)
         ;; each call is (test :annotate :svc <name> :-n <ns> ...)
         (map #(nth % 3))
         set)))

(deftest expose-loadbalancers-test
  (let [services [(lb-service "scalardb-cluster-envoy" {:hostname "envoy.elb"})
                  (lb-service "postgresql-scalardb-cluster" {:hostname "pg.elb"})
                  (lb-service "some-leftover-lb" {:hostname "leftover.elb"})
                  {:metadata {:name "scalardb-cluster"}
                   :spec {:type "ClusterIP"}
                   :status {}}]]
    (testing "annotates only the Envoy and this backend's LoadBalancer"
      (is (= #{"scalardb-cluster-envoy" "postgresql-scalardb-cluster"}
             (annotated-services {:name "scalardb-transfer" :lb-internet-facing true}
                                 "postgresql-scalardb-cluster"
                                 services))))

    (testing "leaves unrelated/leftover LoadBalancers untouched"
      (is (not (contains? (annotated-services {:name "scalardb-transfer" :lb-internet-facing true}
                                              "postgresql-scalardb-cluster"
                                              services)
                          "some-leftover-lb"))))

    (testing "annotates only Envoy when the backend has no LoadBalancer (NodePort)"
      (is (= #{"scalardb-cluster-envoy"}
             (annotated-services {:name "scalardb-transfer" :lb-internet-facing true}
                                 nil services))))

    (testing "does nothing unless --lb-internet-facing is set"
      (is (empty? (annotated-services {:name "scalardb-transfer" :lb-internet-facing false}
                                      "postgresql-scalardb-cluster"
                                      services))))))

(def file-io-options
  {:volume-path "/var/lib/database"
   :file-path "/var/lib/database/**/*"
   :pod-selector {:app "database"}
   :container-names ["database"]})

(def stress-options
  {:pod-selector "app.kubernetes.io/app=scalardb-cluster"
   :targets [:one]
   :cpu {:workers 2 :load 80}
   :memory {:workers 1 :size "50%"}})

(def backend-with-file-options
  (reify
    cluster-db/ClusterDbFileOptions
    (file-io-options [_] file-io-options)))

(def backend-with-logs
  (reify
    cluster-db/ClusterDbLogs
    (log-selector [_] {:app "database"})))

(defn- collected-logs
  "Runs get-logs with a mocked k8s, returning the log requests it made."
  [backend-db]
  (let [requests (atom [])]
    (with-redefs [store/path! (fn [_ & dirs] (str/join "/" dirs))
                  k8s/collect-logs! (fn [_ opts]
                                      (swap! requests conj opts))]
      (#'cluster/get-logs {} backend-db))
    @requests))

(def cluster-logs
  {:selector "app.kubernetes.io/app=scalardb-cluster" :output-dir "pods"})

(def chaos-mesh-logs
  {:namespace "chaos-mesh" :output-dir "pods/chaos-mesh"})

(deftest get-logs-test
  (testing "collects the cluster node, backend DB and Chaos Mesh logs"
    (is (= [cluster-logs
            {:selector {:app "database"} :output-dir "pods"}
            chaos-mesh-logs]
           (collected-logs backend-with-logs))))

  (testing "skips the backend DB logs for a backend without pods"
    (is (= [cluster-logs chaos-mesh-logs]
           (collected-logs (Object.)))))

  (testing "keeps collecting when one of the requests fails"
    (let [requests (atom [])]
      (with-redefs [store/path! (fn [_ & dirs] (str/join "/" dirs))
                    k8s/collect-logs!
                    (fn [_ opts]
                      (swap! requests conj opts)
                      (when (= {:app "database"} (:selector opts))
                        (throw (ex-info "boom" {}))))]
        (#'cluster/get-logs {} backend-with-logs))
      (is (= [cluster-logs
              {:selector {:app "database"} :output-dir "pods"}
              chaos-mesh-logs]
             @requests)))))

(deftest nemesis-options-test
  (testing "adds backend-specific options for the file-io nemesis"
    (is (= {:file-io file-io-options}
           (#'cluster/nemesis-options backend-with-file-options
                                      :postgres
                                      [:file-io]))))

  (testing "targets one ScalarDB Cluster node with CPU and memory stress"
    (is (= {:stress stress-options}
           (#'cluster/nemesis-options (Object.) :managed [:stress])))
    (is (map? (#'stress/validate-config stress-options))))

  (testing "combines stress with backend-specific file I/O options"
    (is (= {:stress stress-options
            :file-io file-io-options}
           (#'cluster/nemesis-options backend-with-file-options
                                      :postgres
                                      [:stress :file-io]))))

  (testing "does not require file options for other nemeses"
    (is (= {}
           (#'cluster/nemesis-options (Object.) :managed [:kill]))))

  (testing "rejects file I/O faults for a backend without file options"
    (let [exception (try
                      (#'cluster/nemesis-options
                       (Object.) :managed [:file-io])
                      nil
                      (catch clojure.lang.ExceptionInfo e e))]
      (is (= "Backend does not support the file-io nemesis"
             (ex-message exception)))
      (is (= {:db :managed} (ex-data exception))))))

(deftest restart-nodes-test
  (let [kubectl! (spy/spy)
        running-node {:metadata {:name "node"}
                      :status {:phase "Running"}}
        pods (spy/stub {:items (repeat 3 running-node)})
        wait! (spy/spy)]
    (with-redefs [k8s/kubectl! kubectl!
                  k8s/pods pods
                  k8s/wait! wait!]
      (restart-nodes! {}))
    (is (spy/called-with? kubectl! {} :delete :pods
                          :-l "app.kubernetes.io/app=scalardb-cluster"
                          :-n "default" :--timeout "180s"))
    (is (spy/called-with? wait! {} {:resource "pod"
                                    :selector "app.kubernetes.io/app=scalardb-cluster"
                                    :for "condition=Ready"
                                    :timeout "120s"}))))
