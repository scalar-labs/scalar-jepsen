(defproject cassandra "0.1.0-SNAPSHOT"
  :description "Jepsen testing for Cassandra"
  :url "http://github.com/scalar-labs/jepsen"
  :license {:name "Eclipse Public License"
            :url "http://www.eclipse.org/legal/epl-v10.html"}
  :dependencies [[org.clojure/clojure "1.12.5"]
                 [org.clojure/java.jmx "0.3.1"]
                 [jepsen "0.3.10" :exclusions [net.java.dev.jna/jna
                                               net.java.dev.jna/jna-platform]]
                 [net.java.dev.jna/jna "5.11.0"]
                 [net.java.dev.jna/jna-platform "5.11.0"]
                 [cc.qbits/alia "5.0.0" :exclusions [org.slf4j/slf4j-api]]
                 [cc.qbits/hayt "4.1.0"]]
  :repositories ^:replace [["central-mirror" {:url "https://maven-central.storage-download.googleapis.com/maven2/" :snapshots false}]
                           ["clojars" "https://repo.clojars.org/"]
                           ["sonatype" "https://central.sonatype.com/repository/maven-snapshots/"]
                           ["central" {:url "https://repo1.maven.org/maven2/" :snapshots false}]]
  :profiles {:dev {:dependencies [[tortue/spy "2.0.0"]]
                   :plugins [[lein-cloverage "1.1.2"]]}}
  :main cassandra.runner
  :aot [cassandra.runner])

