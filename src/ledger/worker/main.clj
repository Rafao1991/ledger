(ns ledger.worker.main
  (:require [ledger.worker.auth-consumer :as consumer])
  (:gen-class))

(defn -main
  [& _]
  (consumer/run-consumer!))
