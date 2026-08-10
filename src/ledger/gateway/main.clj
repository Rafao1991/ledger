(ns ledger.gateway.main
  (:require [ledger.gateway.server :as server])
  (:gen-class))

(defn -main
  [& _]
  (let [port (some-> (System/getenv "GATEWAY_PORT") Integer/parseInt)
        stop (apply server/start-server!
                    (cond-> []
                      port (conj :port port)))]
    (println (str "Ledger Gateway on http://0.0.0.0:"
                  (or port 8080)
                  " (public read API /v1/*)"))
    (println (str "Core URL: " (or (System/getenv "CORE_URL") "http://localhost:50051")))
    (.addShutdownHook (Runtime/getRuntime)
                      (Thread. #(do (println "Shutting down Gateway...") (stop :timeout 100))))
    @(promise)))
