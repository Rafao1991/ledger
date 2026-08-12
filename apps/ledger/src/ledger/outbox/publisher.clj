(ns ledger.outbox.publisher
  (:require [ledger.store.protocol :as store]
            [ledger.worker.auth-consumer :as worker])
  (:import (java.util Properties)
           (org.apache.kafka.clients.producer KafkaProducer ProducerConfig ProducerRecord)
           (org.apache.kafka.common.serialization StringSerializer)))

(defn publish-pending!
  "Drain pending outbox rows oldest-first. `send-fn` receives the row map.
  Stops at first failure so ordering is preserved."
  [fact-store send-fn]
  (loop [rows (store/list-pending-outbox fact-store)
         published 0
         failed 0]
    (if-let [row (first rows)]
      (let [ok? (try
                  (send-fn row)
                  true
                  (catch Exception e
                    (println (str "outbox publish failed id=" (:id row)
                                  " topic=" (:topic row)
                                  ": " (.getMessage e)))
                    false))]
        (if ok?
          (do
            (store/mark-outbox-published! fact-store (:id row))
            (recur (rest rows) (inc published) failed))
          {:published published :failed (inc failed)}))
      {:published published :failed failed})))

(defn producer-props [bootstrap]
  {ProducerConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap
   ProducerConfig/KEY_SERIALIZER_CLASS_CONFIG (.getName StringSerializer)
   ProducerConfig/VALUE_SERIALIZER_CLASS_CONFIG (.getName StringSerializer)
   ProducerConfig/ACKS_CONFIG "all"})

(defn make-producer [bootstrap]
  (KafkaProducer. (producer-props bootstrap)))

(defn kafka-send-fn
  [^KafkaProducer producer]
  (fn [{:keys [topic payload event-id]}]
    (let [fut (.send producer (ProducerRecord. topic (or event-id "") payload))]
      (.get fut)
      nil)))

(defn run-loop!
  [& {:keys [store kafka-bootstrap poll-ms send-fn]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           poll-ms (or (some-> (System/getenv "OUTBOX_POLL_MS") Integer/parseInt) 500)}}]
  (when-not store
    (throw (ex-info "run-loop! requires :store" {})))
  (let [producer (when-not send-fn (make-producer kafka-bootstrap))
        send (or send-fn (kafka-send-fn producer))]
    (println (str "Outbox publisher polling every " poll-ms "ms"
                  " (bootstrap " kafka-bootstrap ")"))
    (try
      (loop []
        (publish-pending! store send)
        (Thread/sleep poll-ms)
        (recur))
      (finally
        (when producer (.close producer))))))
