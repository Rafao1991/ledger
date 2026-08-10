(ns ledger.gateway.server
  (:require [ledger.gateway.handlers :as handlers]
            [org.httpkit.server :as http]))

(defn make-handler
  []
  (handlers/make-handler))

(defn start-server!
  [& {:keys [host port] :or {host "0.0.0.0" port 8080}}]
  (http/run-server (make-handler) {:ip host :port port}))
