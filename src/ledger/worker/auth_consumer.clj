(ns ledger.worker.auth-consumer
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [ledger.telemetry :as tel])
  (:import (org.apache.kafka.clients.consumer ConsumerConfig ConsumerRecords KafkaConsumer OffsetAndMetadata)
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

(def topic->path
  {topic-auth "/v1/apply-auth"
   topic-clear "/v1/apply-clear"
   topic-settle "/v1/apply-settle"
   topic-expire "/v1/apply-expire"
   topic-statement-close "/v1/close-statement"})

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

(defn domain->core-body
  "Domain map → Core HTTP JSON (snake_case keys) for auth."
  [{:keys [event-id account-id card-id amount currency merchant auth-id]}]
  (cond-> {:event_id event-id
           :account_id account-id
           :card_id card-id
           :amount amount
           :currency currency}
    (:name merchant) (assoc :merchant_name (:name merchant))
    auth-id (assoc :auth_id auth-id)))

(defn clear-domain->core-body
  [{:keys [event-id account-id card-id auth-id amount currency clear-id]}]
  (cond-> {:event_id event-id
           :account_id account-id
           :card_id card-id
           :auth_id auth-id
           :amount amount
           :currency currency}
    clear-id (assoc :clear_id clear-id)))

(defn settle-domain->core-body
  [{:keys [event-id account-id card-id clear-id settlement-id]}]
  (cond-> {:event_id event-id
           :account_id account-id
           :card_id card-id
           :clear_id clear-id}
    settlement-id (assoc :settlement_id settlement-id)))

(defn expire-domain->core-body
  [{:keys [event-id account-id card-id auth-id]}]
  {:event_id event-id
   :account_id account-id
   :card_id card-id
   :auth_id auth-id})

(defn statement-close-domain->core-body
  [{:keys [event-id account-id statement-id]}]
  (cond-> {:event_id event-id
           :account_id account-id}
    statement-id (assoc :statement_id statement-id)))

(defn domain->core-body-by-topic
  [topic domain]
  (if-let [body-fn (get {topic-auth domain->core-body
                         topic-clear clear-domain->core-body
                         topic-settle settle-domain->core-body
                         topic-expire expire-domain->core-body
                         topic-statement-close statement-close-domain->core-body}
                        topic)]
    (body-fn domain)
    (throw (ex-info "unknown topic" {:topic topic}))))

(defn apply-auth-response?
  "200 with authorized or declined business outcome."
  [status body]
  (and (= 200 status)
       (#{"authorized" "declined"} (:outcome body))))

(defn lifecycle-response?
  "200 with cleared, settled, expired, closed, or rejected business outcome."
  [status body]
  (and (= 200 status)
       (#{"cleared" "settled" "expired" "closed" "rejected"} (:outcome body))))

(defn success-response?
  [topic status body]
  (if (= topic topic-auth)
    (apply-auth-response? status body)
    (lifecycle-response? status body)))

(defn normalize-core-url
  [core-url]
  (if (str/ends-with? core-url "/")
    (subs core-url 0 (dec (count core-url)))
    core-url))

(defn post-json!
  [core-url path payload-map]
  (let [url (str (normalize-core-url core-url) path)
        payload (json/write-str payload-map)]
    (try
      (let [conn (.openConnection (java.net.URL. url))
            _ (doto ^java.net.HttpURLConnection conn
                (.setRequestMethod "POST")
                (.setDoOutput true)
                (.setConnectTimeout 5000)
                (.setReadTimeout 10000)
                (.setRequestProperty "Content-Type" "application/json"))
            _ (with-open [out (.getOutputStream conn)]
                (.write out (.getBytes payload "UTF-8")))
            status (.getResponseCode conn)
            stream (if (>= status 400) (.getErrorStream conn) (.getInputStream conn))
            raw (when stream (slurp stream :encoding "UTF-8"))
            body (when raw (json/read-str raw :key-fn keyword))]
        {:status status :body body})
      (catch java.io.IOException e
        {:status nil :body nil :error e}))))

(defn post-apply-auth!
  [core-url domain]
  (post-json! core-url "/v1/apply-auth" (domain->core-body domain)))

(defn post-apply!
  [core-url topic domain]
  (post-json! core-url (get topic->path topic) (domain->core-body-by-topic topic domain)))

(defn process-record!
  [core-url record]
  (let [topic (.topic record)
        telemetry (tel/current)
        attrs {:messaging.destination topic :topic topic}
        span (tel/start-span! telemetry "ledger.worker.process" attrs)
        t0 (System/nanoTime)]
    (try
      (let [path (get topic->path topic)
            ok? (if (nil? path)
                  (do (println (str "Unknown topic offset=" (.offset record) " topic=" topic))
                      false)
                  (try
                    (let [domain (parse-message-by-topic topic (.value record))
                          {:keys [status body error]} (post-apply! core-url topic domain)
                          label (subs path 4)]
                      (cond
                        error
                        (do (println (str label " connection error event=" (:event-id domain)
                                          ": " (.getMessage error)))
                            false)

                        (success-response? topic status body)
                        (do (println (str label " ok event=" (:event-id domain)
                                          " outcome=" (:outcome body)))
                            true)

                        (and status (>= status 500))
                        (do (println (str label " server error event=" (:event-id domain)
                                          " status=" status))
                            false)

                        :else
                        (do (println (str label " unexpected response event=" (:event-id domain)
                                          " status=" status " body=" body))
                            false)))
                    (catch Exception e
                      (println (str "Parse error topic=" topic " offset=" (.offset record)
                                    ": " (.getMessage e)))
                      false)))]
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

(defn records-seq
  [^ConsumerRecords records]
  (iterator-seq (.iterator records)))

(defn run-consumer!
  [& {:keys [kafka-bootstrap core-url poll-ms]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           core-url (or (System/getenv "CORE_URL") "http://localhost:50051")
           poll-ms 1000}}]
  (let [consumer (KafkaConsumer. (consumer-props kafka-bootstrap))]
    (.subscribe consumer topics)
    (println (str "Worker consuming " (str/join ", " topics)
                  " → " (normalize-core-url core-url)
                  " (bootstrap " kafka-bootstrap ")"))
    (loop []
      (let [records (.poll consumer poll-ms)]
        (process-batch! #(process-record! core-url %)
                        #(commit-record! consumer %)
                        (records-seq records))
        (recur)))))
