(ns ledger.simulator.auth-publisher
  (:require [clojure.data.json :as json]
            [clojure.string :as str])
  (:import (java.util UUID)
           (org.apache.kafka.clients.producer KafkaProducer ProducerRecord)
           (org.apache.kafka.common.serialization StringSerializer)))

(def ^:const topic "ledger.auth.requested")

(defn auth-msg->json
  "Domain map (kebab-case) → Kafka camelCase JSON string."
  [msg]
  (json/write-str
   {"eventId" (:event-id msg)
    "accountId" (:account-id msg)
    "cardId" (:card-id msg)
    "amount" (:amount msg)
    "currency" (:currency msg)
    "merchant" {"name" (get-in msg [:merchant :name])}
    "authId" (:auth-id msg)}))

(defn publish-auth!
  [producer topic msg]
  (.send producer (ProducerRecord. topic (:event-id msg) (auth-msg->json msg))))

(defn make-auth-msg
  [{:keys [event-id account-id card-id amount currency merchant-name auth-id]}]
  (cond-> {:event-id event-id
           :account-id account-id
           :card-id card-id
           :amount amount
           :currency currency
           :merchant {:name merchant-name}}
    auth-id (assoc :auth-id auth-id)))

(defn producer-props
  [bootstrap]
  {"bootstrap.servers" bootstrap
   "key.serializer" (.getName StringSerializer)
   "value.serializer" (.getName StringSerializer)
   "acks" "all"})

(defn make-producer
  [bootstrap]
  (KafkaProducer. (producer-props bootstrap)))

(defn normalize-core-url
  [core-url]
  (if (str/ends-with? core-url "/")
    (subs core-url 0 (dec (count core-url)))
    core-url))

(defn post-json!
  [url payload]
  (try
    (let [conn (.openConnection (java.net.URL. url))
          body (json/write-str payload)
          _ (doto ^java.net.HttpURLConnection conn
              (.setRequestMethod "POST")
              (.setDoOutput true)
              (.setConnectTimeout 5000)
              (.setReadTimeout 10000)
              (.setRequestProperty "Content-Type" "application/json"))
          _ (with-open [out (.getOutputStream conn)]
              (.write out (.getBytes body "UTF-8")))
          status (.getResponseCode conn)
          stream (if (>= status 400) (.getErrorStream conn) (.getInputStream conn))
          raw (when stream (slurp stream :encoding "UTF-8"))
          response (when raw (json/read-str raw :key-fn keyword))]
      {:status status :body response})
    (catch java.io.IOException e
      {:status nil :body nil :error e})))

(defn seed-body
  [{:keys [account-id card-id credit-limit]}]
  {:customer_id (str "sim-" account-id)
   :account_id account-id
   :billing_day 5
   :cards [{:card_id card-id
            :credit_limit credit-limit
            :last4 "4242"
            :token "sim-token"}]})

(defn post-seed!
  [core-url opts]
  (let [url (str (normalize-core-url core-url) "/v1/seed")
        {:keys [status body error]} (post-json! url (seed-body opts))]
    (cond
      error
      (throw (ex-info "Seed connection error" {:url url :error error}))

      (not= 200 status)
      (throw (ex-info "Seed failed" {:url url :status status :body body}))

      :else
      (do (println (str "Seed ok account=" (:account-id opts) " card=" (:card-id opts)))
          true))))

(defn unique-event-id
  [prefix n]
  (str prefix "-" n "-" (UUID/randomUUID)))

(defn publish-batch!
  [producer {:keys [count account-id card-id amount currency merchant-name rate-per-sec event-id-prefix]
             :or {count 10
                  amount 100
                  currency "BRL"
                  merchant-name "Simulator Shop"
                  event-id-prefix "sim"}}]
  (let [interval-ms (when (and rate-per-sec (pos? rate-per-sec))
                      (long (/ 1000 rate-per-sec)))]
    (doseq [n (range 1 (inc count))]
      (let [event-id (unique-event-id event-id-prefix n)
            msg (make-auth-msg {:event-id event-id
                                :account-id account-id
                                :card-id card-id
                                :amount amount
                                :currency currency
                                :merchant-name merchant-name
                                :auth-id event-id})]
        (publish-auth! producer topic msg)
        (println (str "Published event=" event-id " amount=" amount))
        (when (and interval-ms (< n count))
          (Thread/sleep interval-ms))))
    (.flush producer)
    (println (str "Published " count " auth(s) to " topic))))

(defn run-publisher!
  [& {:keys [kafka-bootstrap core-url account-id card-id count amount currency
             merchant-name rate-per-sec skip-seed credit-limit]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           core-url (or (System/getenv "CORE_URL") "http://localhost:50051")
           account-id (or (System/getenv "ACCOUNT_ID") "a1")
           card-id (or (System/getenv "CARD_ID") "card-1")
           count (some-> (System/getenv "COUNT") parse-long)
           amount (some-> (System/getenv "AMOUNT") parse-long)
           currency (or (System/getenv "CURRENCY") "BRL")
           merchant-name (or (System/getenv "MERCHANT_NAME") "Simulator Shop")
           rate-per-sec (some-> (System/getenv "RATE_PER_SEC") parse-double)
           skip-seed (= "true" (System/getenv "SKIP_SEED"))
           credit-limit (some-> (System/getenv "CREDIT_LIMIT") parse-long)}}]
  (let [count (or count 10)
        amount (or amount 100)
        credit-limit (or credit-limit (max 3000 (* count amount)))
        opts {:account-id account-id :card-id card-id :credit-limit credit-limit}
        publish-opts {:count count
                      :account-id account-id
                      :card-id card-id
                      :amount amount
                      :currency currency
                      :merchant-name merchant-name
                      :rate-per-sec rate-per-sec}]
    (println (str "Simulator → Kafka " topic " (bootstrap " kafka-bootstrap ")"))
    (when-not skip-seed
      (post-seed! core-url opts))
    (with-open [producer (make-producer kafka-bootstrap)]
      (publish-batch! producer publish-opts))))
