(ns ledger.worker.auth-consumer
  (:require [clojure.data.json :as json]
            [clojure.string :as str])
  (:import (org.apache.kafka.clients.consumer ConsumerConfig KafkaConsumer OffsetAndMetadata)
           (org.apache.kafka.common TopicPartition)
           (org.apache.kafka.common.serialization StringDeserializer)))

(def ^:const topic "ledger.auth.requested")
(def ^:const consumer-group "ledger-worker")

(defn parse-message
  "Kafka camelCase JSON → domain map (kebab-case keys)."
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

(defn domain->core-body
  "Domain map → Core HTTP JSON (snake_case keys)."
  [{:keys [event-id account-id card-id amount currency merchant auth-id]}]
  (cond-> {:event_id event-id
           :account_id account-id
           :card_id card-id
           :amount amount
           :currency currency}
    (:name merchant) (assoc :merchant_name (:name merchant))
    auth-id (assoc :auth_id auth-id)))

(defn apply-auth-response?
  "200 with authorized or declined business outcome."
  [status body]
  (and (= 200 status)
       (#{"authorized" "declined"} (:outcome body))))

(defn post-apply-auth!
  [core-url domain]
  (let [url (str (if (str/ends-with? core-url "/") (subs core-url 0 (dec (count core-url))) core-url)
                 "/v1/apply-auth")
        payload (json/write-str (domain->core-body domain))]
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

(defn process-record!
  [core-url record]
  (try
    (let [domain (parse-message (.value record))
          {:keys [status body error]} (post-apply-auth! core-url domain)]
      (cond
        error
        (do (println (str "ApplyAuth connection error event=" (:event-id domain) ": " (.getMessage error)))
            false)

        (apply-auth-response? status body)
        (do (println (str "ApplyAuth ok event=" (:event-id domain) " outcome=" (:outcome body)))
            true)

        (and status (>= status 500))
        (do (println (str "ApplyAuth server error event=" (:event-id domain) " status=" status))
            false)

        :else
        (do (println (str "ApplyAuth unexpected response event=" (:event-id domain)
                          " status=" status " body=" body))
            false)))
    (catch Exception e
      (println (str "ApplyAuth parse error offset=" (.offset record) ": " (.getMessage e)))
      false)))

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

(defn run-consumer!
  [& {:keys [kafka-bootstrap core-url poll-ms]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           core-url (or (System/getenv "CORE_URL") "http://localhost:50051")
           poll-ms 1000}}]
  (let [consumer (KafkaConsumer. (consumer-props kafka-bootstrap))]
    (.subscribe consumer [topic])
    (println (str "Worker consuming " topic " → " core-url "/v1/apply-auth"
                  " (bootstrap " kafka-bootstrap ")"))
    (loop []
      (let [records (.poll consumer poll-ms)]
        (process-batch! #(process-record! core-url %)
                        #(commit-record! consumer %)
                        (.records records topic))
        (recur)))))
