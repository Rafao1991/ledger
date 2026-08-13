(ns ledger.core.main
  (:require [ledger.core.grpc-native-server :as grpc-server]
            [ledger.core.service :as svc]
            [ledger.store.datomic :as datomic]
            [ledger.telemetry :as tel]
            [ledger.worker.auth-consumer :as worker]
            [ledger.worker.topics :as topics])
  (:gen-class))

(defn -main
  [& _]
  (tel/current)
  (let [uri (or (System/getenv "LEDGER_DATOMIC_URI") "datomic:mem://ledger-core")
        kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
        _ (worker/assert-broker-reachable! kafka-bootstrap)
        n (topics/ensure-requested-topics! kafka-bootstrap)
        _ (topics/assert-worker-partition-alignment! (worker/worker-thread-count) n)
        store (datomic/connect! {:uri uri})
        service (svc/create-service store)
        grpc-port (some-> (System/getenv "LEDGER_CORE_GRPC_PORT") Integer/parseInt)
        stop-grpc! (apply grpc-server/start-server! service
                          (cond-> []
                            grpc-port (conj :port grpc-port)))
        consumer-threads (worker/start-consumers! :service service
                                                  :kafka-bootstrap kafka-bootstrap)]
    (println (str "Ledger Core gRPC on 0.0.0.0:" (or grpc-port 50052)))
    (println (str "Datomic URI: " uri))
    (println (str "Kafka consumers started in-process threads="
                  (count consumer-threads)
                  " partitions=" (topics/partition-count)
                  " (bootstrap " kafka-bootstrap ")"))
    (.addShutdownHook (Runtime/getRuntime)
                      (Thread. #(do (println "Shutting down Core...")
                                    (stop-grpc! :timeout 100)
                                    (doseq [t consumer-threads] (.interrupt t)))))
    @(promise)))
