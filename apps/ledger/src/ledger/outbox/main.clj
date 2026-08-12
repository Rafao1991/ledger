(ns ledger.outbox.main
  (:require [ledger.outbox.publisher :as publisher]
            [ledger.store.datomic :as datomic]
            [ledger.telemetry :as tel]
            [ledger.worker.auth-consumer :as worker])
  (:gen-class))

(defn -main
  [& _]
  (tel/current)
  (let [uri (or (System/getenv "LEDGER_DATOMIC_URI") "datomic:mem://ledger-outbox")
        kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
        poll-ms (or (some-> (System/getenv "OUTBOX_POLL_MS") Integer/parseInt) 500)
        _ (worker/assert-broker-reachable! kafka-bootstrap)
        store (try
                (datomic/connect! {:uri uri})
                (catch Exception e
                  (throw (ex-info
                          (str "Datomic unreachable/unusable at " uri
                               " — set LEDGER_DATOMIC_URI to a URI shared with Core")
                          {:uri uri}
                          e))))]
    (println (str "Outbox publisher Datomic URI: " uri))
    (println (str "NOTE: datomic:mem:// is process-local — Core and outbox must share a durable URI for multi-JVM drain."))
    (publisher/run-loop! :store store
                         :kafka-bootstrap kafka-bootstrap
                         :poll-ms poll-ms)))
