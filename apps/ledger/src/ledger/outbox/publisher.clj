(ns ledger.outbox.publisher
  (:require [ledger.store.protocol :as store]
            [ledger.telemetry :as tel])
  (:import (org.apache.kafka.clients.producer KafkaProducer ProducerConfig ProducerRecord)
           (org.apache.kafka.common.serialization StringSerializer)))

(defn outbox-batch
  ([] (outbox-batch (System/getenv "OUTBOX_BATCH")))
  ([s]
   (let [n (try (some-> s not-empty Integer/parseInt) (catch Exception _ nil))]
     (if (and n (pos? n)) n 100))))

(defn publish-pending!
  "Drain pending outbox rows oldest-first. `send-fn` receives the row map.
  Stops at first failure so ordering is preserved."
  [fact-store send-fn]
  (let [rows (store/list-pending-outbox fact-store (outbox-batch))]
    (if (empty? rows)
      {:published 0 :failed 0}
      (let [tel (tel/current)
            pending (count rows)
            span (tel/start-span! tel "ledger.outbox.publish" {:pending pending})
            t0 (System/nanoTime)]
        (try
          (loop [remaining rows
                 published 0
                 failed 0]
            (if-let [row (first remaining)]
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
                    (recur (rest remaining) (inc published) failed))
                  (let [result {:published published :failed (inc failed)}]
                    (tel/end-span! tel span (assoc result :status :error :pending pending))
                    (tel/record-duration-ms! tel "ledger_outbox_publish_duration_seconds"
                                             (/ (double (- (System/nanoTime) t0)) 1e6)
                                             {:status "error"})
                    (println (str "outbox published=" published " failed=" (inc failed)))
                    result)))
              (let [result {:published published :failed failed}]
                (tel/end-span! tel span (assoc result :status :ok :pending pending))
                (tel/record-duration-ms! tel "ledger_outbox_publish_duration_seconds"
                                         (/ (double (- (System/nanoTime) t0)) 1e6)
                                         {:status "ok"})
                (when (pos? published)
                  (println (str "outbox published=" published)))
                result)))
          (catch Exception e
            (tel/end-span! tel span {:status :error :error (.getMessage e) :pending pending})
            (throw e)))))))

(defn safe-publish!
  [fact-store send-fn]
  (try
    (publish-pending! fact-store send-fn)
    :ok
    (catch InterruptedException e
      (throw e))
    (catch Exception e
      (binding [*out* *err*]
        (println (str "outbox poll error: " (.getMessage e))))
      :error)))

(defn producer-props [bootstrap]
  {ProducerConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap
   ProducerConfig/KEY_SERIALIZER_CLASS_CONFIG (.getName StringSerializer)
   ProducerConfig/VALUE_SERIALIZER_CLASS_CONFIG (.getName StringSerializer)
   ProducerConfig/ACKS_CONFIG "all"
   ProducerConfig/LINGER_MS_CONFIG "20"})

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
        (when-not (.isInterrupted (Thread/currentThread))
          (try
            (safe-publish! store send)
            (Thread/sleep poll-ms)
            (catch InterruptedException _
              (.interrupt (Thread/currentThread))))
          (when-not (.isInterrupted (Thread/currentThread))
            (recur))))
      (finally
        (when producer (.close producer))))))
