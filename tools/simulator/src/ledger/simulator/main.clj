(ns ledger.simulator.main
  (:require [ledger.simulator.auth-publisher :as publisher])
  (:gen-class))

(defn -main
  [& _]
  (publisher/run-publisher!))
