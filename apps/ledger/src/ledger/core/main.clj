(ns ledger.core.main
  (:require [ledger.core.grpc-native-server :as grpc-server]
            [ledger.core.service :as svc]
            [ledger.store.datomic :as datomic]
            [ledger.telemetry :as tel]
            [ledger.worker.auth-consumer :as worker])
  (:gen-class))

(defn -main
  [& _]
  (tel/current)
  (let [uri (or (System/getenv "LEDGER_DATOMIC_URI") "datomic:mem://ledger-core")
        store (datomic/connect! {:uri uri})
        service (svc/create-service store)
        grpc-port (some-> (System/getenv "LEDGER_CORE_GRPC_PORT") Integer/parseInt)
        stop-grpc! (apply grpc-server/start-server! service
                          (cond-> []
                            grpc-port (conj :port grpc-port)))
        consumer-thread (doto (Thread. #(worker/run-consumer! :service service))
                          (.setName "ledger-kafka-consumer")
                          (.setDaemon true)
                          (.start))]
    (println (str "Ledger Core gRPC on 0.0.0.0:" (or grpc-port 50052)))
    (println (str "Datomic URI: " uri))
    (println "Kafka consumer started in-process (requires broker at KAFKA_BOOTSTRAP)")
    (.addShutdownHook (Runtime/getRuntime)
                      (Thread. #(do (println "Shutting down Core...")
                                    (stop-grpc! :timeout 100)
                                    (.interrupt consumer-thread))))
    @(promise)))
