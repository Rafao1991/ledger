(ns ledger.core.main
  (:require [ledger.core.grpc-server :as server]
            [ledger.core.service :as svc]
            [ledger.store.datomic :as datomic]
            [ledger.telemetry :as tel])
  (:gen-class))

(defn -main
  [& _]
  (tel/current)
  (let [uri (or (System/getenv "LEDGER_DATOMIC_URI") "datomic:mem://ledger-core")
        store (datomic/connect! {:uri uri})
        service (svc/create-service store)
        port (some-> (System/getenv "LEDGER_CORE_PORT") Integer/parseInt)
        stop (apply server/start-server! service
                    (cond-> []
                      port (conj :port port)))]
    (println (str "Ledger Core HTTP JSON on http://0.0.0.0:"
                  (or port 50051)
                  " (proto contract: proto/ledger/v1/core.proto)"))
    (println (str "Datomic URI: " uri))
    (.addShutdownHook (Runtime/getRuntime)
                      (Thread. #(do (println "Shutting down Core...") (stop :timeout 100))))
    @(promise)))
