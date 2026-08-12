(ns ledger.worker.auth-consumer
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [ledger.core.service :as svc]
            [ledger.telemetry :as tel])
  (:import (java.time Duration)
           (java.util Properties)
           (java.util.concurrent TimeUnit)
           (org.apache.kafka.clients.admin AdminClientConfig KafkaAdminClient)
           (org.apache.kafka.clients.consumer ConsumerConfig ConsumerRecords KafkaConsumer OffsetAndMetadata)
           (org.apache.kafka.common TopicPartition)
           (org.apache.kafka.common.serialization StringDeserializer)))

(def ^:const topic-auth "ledger.auth.requested")
(def ^:const topic-clear "ledger.clear.requested")
(def ^:const topic-settle "ledger.settle.requested")
(def ^:const topic-expire "ledger.auth.expire.requested")
(def ^:const topic-statement-close "ledger.statement.close.requested")

(def ^:const topic "ledger.auth.requested")

(def ^:const topics [topic-auth topic-clear topic-settle topic-expire topic-statement-close])

(def ^:const consumer-group "ledger-worker")

(defn parse-message
  "Kafka camelCase JSON → domain map for auth topic (kebab-case keys)."
  [json-str]
  (let [{:keys [eventId accountId cardId amount currency merchant authId]}
        (json/read-str json-str :key-fn keyword)]
    (cond-> {:event-id eventId
             :account-id accountId
             :card-id cardId
             :amount amount
             :currency currency}
      merchant (assoc :merchant merchant)
      authId (assoc :auth-id authId))))

(defn parse-clear-message
  [json-str]
  (let [{:keys [eventId accountId cardId authId amount currency clearId]}
        (json/read-str json-str :key-fn keyword)]
    (cond-> {:event-id eventId
             :account-id accountId
             :card-id cardId
             :auth-id authId
             :amount amount
             :currency currency}
      clearId (assoc :clear-id clearId))))

(defn parse-settle-message
  [json-str]
  (let [{:keys [eventId accountId cardId clearId settlementId]}
        (json/read-str json-str :key-fn keyword)]
    (cond-> {:event-id eventId
             :account-id accountId
             :card-id cardId
             :clear-id clearId}
      settlementId (assoc :settlement-id settlementId))))

(defn parse-expire-message
  [json-str]
  (let [{:keys [eventId accountId cardId authId]}
        (json/read-str json-str :key-fn keyword)]
    {:event-id eventId
     :account-id accountId
     :card-id cardId
     :auth-id authId}))

(defn parse-statement-close-message
  [json-str]
  (let [{:keys [eventId accountId statementId]}
        (json/read-str json-str :key-fn keyword)]
    (cond-> {:event-id eventId
             :account-id accountId}
      statementId (assoc :statement-id statementId))))

(def topic->parser
  {topic-auth parse-message
   topic-clear parse-clear-message
   topic-settle parse-settle-message
   topic-expire parse-expire-message
   topic-statement-close parse-statement-close-message})

(defn parse-message-by-topic
  [topic json-str]
  (if-let [parser (get topic->parser topic)]
    (parser json-str)
    (throw (ex-info "unknown topic" {:topic topic}))))

(def ^:const auth-ok-outcomes #{:authorized :declined})
(def ^:const lifecycle-ok-outcomes #{:cleared :settled :expired :closed :rejected})

(defn apply-auth-outcome?
  [result]
  (contains? auth-ok-outcomes (:outcome result)))

(defn lifecycle-outcome?
  [result]
  (contains? lifecycle-ok-outcomes (:outcome result)))

(defn success-outcome?
  [topic result]
  (if (= topic topic-auth)
    (apply-auth-outcome? result)
    (lifecycle-outcome? result)))

(def topic->apply
  {topic-auth #'svc/apply-auth!
   topic-clear #'svc/apply-clear!
   topic-settle #'svc/apply-settle!
   topic-expire #'svc/apply-expire!
   topic-statement-close #'svc/close-statement!})

(defn apply-domain!
  [service topic domain]
  (if-let [f (get topic->apply topic)]
    (f service domain)
    (throw (ex-info "unknown topic" {:topic topic}))))

(defn process-record!
  [service record]
  (let [topic (.topic record)
        telemetry (tel/current)
        attrs {:messaging.destination topic :topic topic}
        span (tel/start-span! telemetry "ledger.worker.process" attrs)
        t0 (System/nanoTime)]
    (try
      (let [ok? (try
                  (let [domain (parse-message-by-topic topic (.value record))
                        result (apply-domain! service topic domain)
                        label (or (last (str/split topic #"\.")) topic)]
                    (cond
                      (success-outcome? topic result)
                      (do (println (str label " ok event=" (:event-id domain)
                                        " outcome=" (name (:outcome result))))
                          true)
                      :else
                      (do (println (str label " unexpected outcome event=" (:event-id domain)
                                        " result=" result))
                          false)))
                  (catch Exception e
                    (println (str "Process error topic=" topic " offset=" (.offset record)
                                  ": " (.getMessage e)))
                    false))]
        (tel/end-span! telemetry span
                       (merge attrs {:status (if ok? :ok :error)
                                     :outcome (if ok? "success" "failure")}))
        (when ok?
          (tel/set-gauge! telemetry "ledger_consumer_lag" 0.0 {:topic topic}))
        ok?)
      (finally
        (tel/record-duration-ms! telemetry "ledger_worker_process_duration_seconds"
                                 (/ (double (- (System/nanoTime) t0)) 1e6)
                                 attrs)))))

(defn process-batch!
  "Process records in order; commit each success; stop at first failure."
  [process-fn commit-fn records]
  (loop [rs (seq records)]
    (when-let [r (first rs)]
      (when (process-fn r)
        (commit-fn r)
        (recur (rest rs))))))

(defn commit-record!
  [^KafkaConsumer consumer record]
  (let [tp (TopicPartition. (.topic record) (.partition record))
        offset (OffsetAndMetadata. (+ 1 (.offset record)))]
    (.commitSync consumer {tp offset})))

(defn consumer-props
  [bootstrap]
  {ConsumerConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap
   ConsumerConfig/GROUP_ID_CONFIG consumer-group
   ConsumerConfig/ENABLE_AUTO_COMMIT_CONFIG "false"
   ConsumerConfig/KEY_DESERIALIZER_CLASS_CONFIG (.getName StringDeserializer)
   ConsumerConfig/VALUE_DESERIALIZER_CLASS_CONFIG (.getName StringDeserializer)
   ConsumerConfig/AUTO_OFFSET_RESET_CONFIG "earliest"})

(defn assert-broker-reachable!
  "Fail loudly if Kafka is unreachable. Call before starting gRPC so Core
  never serves without a working consumer (Plan 09 always-on requirement)."
  ([bootstrap] (assert-broker-reachable! bootstrap 3000))
  ([bootstrap timeout-ms]
   (let [props (doto (Properties.)
                 (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap)
                 (.put AdminClientConfig/REQUEST_TIMEOUT_MS_CONFIG (str timeout-ms))
                 (.put AdminClientConfig/DEFAULT_API_TIMEOUT_MS_CONFIG (str timeout-ms)))
         admin (KafkaAdminClient/create props)]
     (try
       (-> admin .describeCluster .nodes (.get timeout-ms TimeUnit/MILLISECONDS))
       true
       (catch Exception e
         (throw (ex-info
                 (str "Kafka broker unreachable at " bootstrap
                      " — run `make compose-up` before `make run-core`")
                 {:kafka-bootstrap bootstrap}
                 e)))
       (finally
         (.close admin))))))

(defn records-seq
  [^ConsumerRecords records]
  (iterator-seq (.iterator records)))

(defn run-consumer!
  [& {:keys [kafka-bootstrap service poll-ms]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           poll-ms 1000}}]
  (when-not service
    (throw (ex-info "run-consumer! requires :service" {})))
  (let [consumer (KafkaConsumer. (consumer-props kafka-bootstrap))]
    (.subscribe consumer topics)
    (println (str "Worker consuming " (str/join ", " topics)
                  " → ledger.core.service in-process"
                  " (bootstrap " kafka-bootstrap ")"))
    (loop []
      (let [records (.poll consumer (Duration/ofMillis poll-ms))]
        (process-batch! #(process-record! service %)
                        #(commit-record! consumer %)
                        (records-seq records))
        (recur)))))
