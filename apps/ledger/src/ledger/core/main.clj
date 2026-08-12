(ns ledger.core.main
  (:require [ledger.core.grpc-native-server :as grpc-server]
            [ledger.core.grpc-server :as http-server]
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
        http-port (some-> (System/getenv "LEDGER_CORE_PORT") Integer/parseInt)
        grpc-port (some-> (System/getenv "LEDGER_CORE_GRPC_PORT") Integer/parseInt)
        stop-http! (apply http-server/start-server! service
                          (cond-> []
                            http-port (conj :port http-port)))
        stop-grpc! (try
                     (apply grpc-server/start-server! service
                            (cond-> []
                              grpc-port (conj :port grpc-port)))
                     (catch Throwable t
                       (stop-http! :timeout 100)
                       (throw t)))
        consumer-thread (doto (Thread. #(worker/run-consumer! :service service))
                          (.setName "ledger-kafka-consumer")
                          (.setDaemon true)
                          (.start))]
    (println (str "Ledger Core HTTP JSON on http://0.0.0.0:"
                  (or http-port 50051)
                  " (proto contract: proto/ledger/v1/core.proto)"))
    (println (str "Ledger Core gRPC on 0.0.0.0:" (or grpc-port 50052)))
    (println (str "Datomic URI: " uri))
    (println "Kafka consumer started in-process (requires broker at KAFKA_BOOTSTRAP)")
    (.addShutdownHook (Runtime/getRuntime)
                      (Thread. #(do (println "Shutting down Core...")
                                    (stop-http! :timeout 100)
                                    (stop-grpc! :timeout 100)
                                    (.interrupt consumer-thread))))
    @(promise)))
