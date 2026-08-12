(ns ledger.outbox.smoke
  (:require [clojure.data.json :as json]
            [ledger.core.service :as svc]
            [ledger.outbox.publisher :as publisher]
            [ledger.store.memory :as mem]
            [ledger.worker.auth-consumer :as worker])
  (:import (java.time Duration)
           (java.util Properties UUID)
           (org.apache.kafka.clients.consumer ConsumerConfig KafkaConsumer)
           (org.apache.kafka.common.serialization StringDeserializer))
  (:gen-class))

(def ^:const outcome-topic "ledger.auth.outcome")

(defn- consume-matching [bootstrap topic event-id timeout-ms]
  (let [props (doto (Properties.)
                (.put ConsumerConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap)
                (.put ConsumerConfig/GROUP_ID_CONFIG (str "outbox-smoke-" (UUID/randomUUID)))
                (.put ConsumerConfig/AUTO_OFFSET_RESET_CONFIG "earliest")
                (.put ConsumerConfig/ENABLE_AUTO_COMMIT_CONFIG "true")
                (.put ConsumerConfig/KEY_DESERIALIZER_CLASS_CONFIG (.getName StringDeserializer))
                (.put ConsumerConfig/VALUE_DESERIALIZER_CLASS_CONFIG (.getName StringDeserializer)))
        consumer (KafkaConsumer. props)]
    (try
      (.subscribe consumer [topic])
      (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
        (loop []
          (when (> (System/currentTimeMillis) deadline)
            (throw (ex-info "timeout waiting for outcome message"
                            {:topic topic :event-id event-id})))
          (let [recs (.poll consumer (Duration/ofMillis 500))
                match (->> (iterator-seq (.iterator recs))
                           (map #(.value ^org.apache.kafka.clients.consumer.ConsumerRecord %))
                           (filter (fn [raw]
                                     (= event-id (get (json/read-str raw) "eventId"))))
                           first)]
            (if match
              match
              (recur)))))
      (finally
        (.close consumer)))))

(defn -main [& _]
  (let [bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
        _ (worker/assert-broker-reachable! bootstrap)
        store (mem/create-store)
        service (svc/create-service store)
        event-id (str "smoke-outbox-" (UUID/randomUUID))
        _ (svc/seed! service {:customer-id "c-smoke" :account-id "a-smoke" :billing-day 5
                              :cards [{:card-id "card-smoke" :credit-limit 5000
                                       :last4 "9999" :token "tok_smoke"}]})
        _ (svc/apply-auth! service {:event-id event-id :account-id "a-smoke"
                                    :card-id "card-smoke" :amount 100 :currency "BRL"
                                    :auth-id event-id})
        producer (publisher/make-producer bootstrap)
        send (publisher/kafka-send-fn producer)
        pub-result (try
                     (publisher/publish-pending! store send)
                     (finally (.close producer)))
        raw (consume-matching bootstrap outcome-topic event-id 15000)
        body (json/read-str raw)]
    (when-not (= 1 (:published pub-result))
      (throw (ex-info "expected one published outbox row" pub-result)))
    (when-not (= "authorized" (get body "outcome"))
      (throw (ex-info "outcome mismatch" {:body body})))
    (println (str "smoke-outbox ok eventId=" event-id " topic=" outcome-topic))
    (System/exit 0)))
