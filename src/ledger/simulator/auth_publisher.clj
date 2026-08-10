(ns ledger.simulator.auth-publisher
  (:require [clojure.data.json :as json]
            [clojure.string :as str])
  (:import (java.util UUID)
           (org.apache.kafka.clients.producer KafkaProducer ProducerRecord)
           (org.apache.kafka.common.serialization StringSerializer)))

(def ^:const topic "ledger.auth.requested")
(def ^:const topic-clear "ledger.clear.requested")
(def ^:const topic-settle "ledger.settle.requested")
(def ^:const topic-expire "ledger.auth.expire.requested")
(def ^:const topic-statement-close "ledger.statement.close.requested")

(def ^:private modes #{:auth-only :full :expire :statement-close :load-slo})

(defn parse-mode
  [mode-str]
  (let [m (keyword (str/lower-case (or mode-str "full")))]
    (when-not (contains? modes m)
      (throw (ex-info "invalid MODE" {:mode mode-str :allowed modes})))
    m))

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

(defn clear-msg->json
  [msg]
  (json/write-str
   (cond-> {"eventId" (:event-id msg)
            "accountId" (:account-id msg)
            "cardId" (:card-id msg)
            "authId" (:auth-id msg)
            "amount" (:amount msg)
            "currency" (:currency msg)}
     (:clear-id msg) (assoc "clearId" (:clear-id msg)))))

(defn settle-msg->json
  [msg]
  (json/write-str
   (cond-> {"eventId" (:event-id msg)
            "accountId" (:account-id msg)
            "cardId" (:card-id msg)
            "clearId" (:clear-id msg)}
     (:settlement-id msg) (assoc "settlementId" (:settlement-id msg)))))

(defn expire-msg->json
  [msg]
  (json/write-str
   {"eventId" (:event-id msg)
    "accountId" (:account-id msg)
    "cardId" (:card-id msg)
    "authId" (:auth-id msg)}))

(defn statement-close-msg->json
  [msg]
  (json/write-str
   (cond-> {"eventId" (:event-id msg)
            "accountId" (:account-id msg)
            "occurredAt" (:occurred-at msg)
            "producer" (:producer msg)}
     (:statement-id msg) (assoc "statementId" (:statement-id msg)))))

(defn publish-clear!
  [producer msg]
  (.send producer (ProducerRecord. topic-clear (:event-id msg) (clear-msg->json msg))))

(defn publish-settle!
  [producer msg]
  (.send producer (ProducerRecord. topic-settle (:event-id msg) (settle-msg->json msg))))

(defn publish-expire!
  [producer msg]
  (.send producer (ProducerRecord. topic-expire (:event-id msg) (expire-msg->json msg))))

(defn publish-statement-close!
  [producer msg]
  (.send producer (ProducerRecord. topic-statement-close (:event-id msg) (statement-close-msg->json msg))))

(defn make-auth-msg
  [{:keys [event-id account-id card-id amount currency merchant-name auth-id]}]
  (cond-> {:event-id event-id
           :account-id account-id
           :card-id card-id
           :amount amount
           :currency currency
           :merchant {:name merchant-name}}
    auth-id (assoc :auth-id auth-id)))

(defn make-clear-msg
  [{:keys [event-id account-id card-id auth-id amount currency clear-id]}]
  (cond-> {:event-id event-id
           :account-id account-id
           :card-id card-id
           :auth-id auth-id
           :amount amount
           :currency currency}
    clear-id (assoc :clear-id clear-id)))

(defn make-settle-msg
  [{:keys [event-id account-id card-id clear-id settlement-id]}]
  (cond-> {:event-id event-id
           :account-id account-id
           :card-id card-id
           :clear-id clear-id}
    settlement-id (assoc :settlement-id settlement-id)))

(defn make-expire-msg
  [{:keys [event-id account-id card-id auth-id]}]
  {:event-id event-id
   :account-id account-id
   :card-id card-id
   :auth-id auth-id})

(defn make-statement-close-msg
  [{:keys [event-id account-id occurred-at producer statement-id]
    :or {producer "simulator"}}]
  (cond-> {:event-id event-id
           :account-id account-id
           :occurred-at occurred-at
           :producer producer}
    statement-id (assoc :statement-id statement-id)))

(defn skip-seed?
  "Statement close summarizes an already-seeded period, and Core's seed resets the
   card projections it would report, so that mode skips the seed unless SKIP_SEED
   is explicitly \"false\". Publishing modes keep the opt-in default."
  [mode env-value]
  (if (= :statement-close mode)
    (not= "false" env-value)
    (= "true" env-value)))

(defn lifecycle-actions
  [mode]
  (case mode
    :auth-only []
    :full [:clear :settle]
    :expire [:expire]))

(defn unique-event-id
  [prefix n]
  (str prefix "-" n "-" (UUID/randomUUID)))

(defn publish-lifecycle!
  [producer mode {:keys [clear-delay-ms account-id card-id amount currency auth-id n event-id-prefix]
                  :or {event-id-prefix "sim"}}]
  (when (seq (lifecycle-actions mode))
    (when clear-delay-ms
      (Thread/sleep clear-delay-ms))
    (case mode
      :full
      (let [clear-event-id (unique-event-id (str event-id-prefix "-c") n)
            settle-event-id (unique-event-id (str event-id-prefix "-s") n)
            clear-msg (make-clear-msg {:event-id clear-event-id
                                       :account-id account-id
                                       :card-id card-id
                                       :auth-id auth-id
                                       :amount amount
                                       :currency currency
                                       :clear-id clear-event-id})
            settle-msg (make-settle-msg {:event-id settle-event-id
                                         :account-id account-id
                                         :card-id card-id
                                         :clear-id clear-event-id
                                         :settlement-id settle-event-id})]
        (publish-clear! producer clear-msg)
        (println (str "Published clear event=" clear-event-id " authId=" auth-id " amount=" amount))
        (publish-settle! producer settle-msg)
        (println (str "Published settle event=" settle-event-id " clearId=" clear-event-id)))

      :expire
      (let [expire-event-id (unique-event-id (str event-id-prefix "-x") n)
            expire-msg (make-expire-msg {:event-id expire-event-id
                                         :account-id account-id
                                         :card-id card-id
                                         :auth-id auth-id})]
        (publish-expire! producer expire-msg)
        (println (str "Published expire event=" expire-event-id " authId=" auth-id)))

      :auth-only nil)))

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

(defn publish-statement-close-once!
  [producer {:keys [event-id account-id statement-id]}]
  (let [msg (make-statement-close-msg {:event-id event-id
                                       :account-id account-id
                                       :occurred-at (str (java.time.Instant/now))
                                       :statement-id statement-id})]
    (publish-statement-close! producer msg)
    (.flush producer)
    (println (str "Published statement-close event=" event-id " account=" account-id
                  " topic=" topic-statement-close))))

(defn load-slo-account-spec
  [n {:keys [account-prefix card-prefix credit-limit]
      :or {account-prefix "slo-a" card-prefix "card-"}}]
  {:account-id (str account-prefix n)
   :card-id (str card-prefix n)
   :credit-limit credit-limit})

(defn load-slo-account-specs
  [account-count opts]
  (mapv #(load-slo-account-spec % opts) (range 1 (inc account-count))))

(defn load-slo-total-events
  [accounts events-per-account]
  (* accounts events-per-account))

(defn run-statement-close-publisher!
  [& {:keys [kafka-bootstrap core-url account-id event-id statement-id skip-seed
             card-id credit-limit]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           core-url (or (System/getenv "CORE_URL") "http://localhost:50051")
           account-id (or (System/getenv "ACCOUNT_ID") "a1")
           event-id (or (System/getenv "EVENT_ID") "sc-1")
           card-id (or (System/getenv "CARD_ID") "card-1")
           skip-seed (skip-seed? :statement-close (System/getenv "SKIP_SEED"))
           credit-limit (some-> (System/getenv "CREDIT_LIMIT") parse-long)
           statement-id (System/getenv "STATEMENT_ID")}}]
  (let [credit-limit (or credit-limit 3000)
        opts {:account-id account-id :card-id card-id :credit-limit credit-limit}]
    (println (str "Simulator → Kafka mode=statement-close (bootstrap " kafka-bootstrap ")"))
    (when-not skip-seed
      (post-seed! core-url opts))
    (with-open [producer (make-producer kafka-bootstrap)]
      (publish-statement-close-once! producer
                                   {:event-id event-id
                                    :account-id account-id
                                    :statement-id statement-id}))))

(defn publish-batch!
  [producer mode {:keys [count account-id card-id amount currency merchant-name rate-per-sec
                         event-id-prefix clear-delay-ms]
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
        (println (str "Published auth event=" event-id " amount=" amount))
        (publish-lifecycle! producer mode
                            {:clear-delay-ms clear-delay-ms
                             :account-id account-id
                             :card-id card-id
                             :amount amount
                             :currency currency
                             :auth-id event-id
                             :n n
                             :event-id-prefix event-id-prefix})
        (when (and interval-ms (< n count))
          (Thread/sleep interval-ms))))
    (.flush producer)
    (println (str "Published " count " auth(s) mode=" mode
                  (when (not= mode :auth-only)
                    (str " + lifecycle to "
                         (case mode
                           :full (str topic-clear ", " topic-settle)
                           :expire topic-expire)))))))

(defn run-load-slo-publisher!
  [& {:keys [kafka-bootstrap core-url accounts events-per-account amount currency
             merchant-name credit-limit clear-delay-ms rate-per-sec]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           core-url (or (System/getenv "CORE_URL") "http://localhost:50051")
           accounts (some-> (System/getenv "ACCOUNTS") parse-long)
           events-per-account (some-> (System/getenv "EVENTS_PER_ACCOUNT") parse-long)
           amount (some-> (System/getenv "AMOUNT") parse-long)
           currency (or (System/getenv "CURRENCY") "BRL")
           merchant-name (or (System/getenv "MERCHANT_NAME") "Simulator Shop")
           rate-per-sec (some-> (System/getenv "RATE_PER_SEC") parse-double)
           clear-delay-ms (some-> (System/getenv "CLEAR_DELAY_MS") parse-long)}}]
  (let [accounts (or accounts 100)
        events-per-account (or events-per-account 5)
        amount (or amount 100)
        credit-limit (or credit-limit (max 3000 (* events-per-account amount)))
        account-specs (load-slo-account-specs accounts {:credit-limit credit-limit})
        total-events (load-slo-total-events accounts events-per-account)
        start-ms (System/currentTimeMillis)]
    (println (str "Simulator → Kafka mode=load-slo (bootstrap " kafka-bootstrap
                  ") accounts=" accounts " eventsPerAccount=" events-per-account))
    (doseq [spec account-specs]
      (post-seed! core-url spec))
    (with-open [producer (make-producer kafka-bootstrap)]
      (doseq [{:keys [account-id card-id]} account-specs]
        (publish-batch! producer :full
                        {:count events-per-account
                         :account-id account-id
                         :card-id card-id
                         :amount amount
                         :currency currency
                         :merchant-name merchant-name
                         :rate-per-sec rate-per-sec
                         :clear-delay-ms clear-delay-ms
                         :event-id-prefix (str "slo-" account-id)})))
    (let [elapsed-ms (- (System/currentTimeMillis) start-ms)]
      (println (str "load-slo summary: accounts=" accounts
                    " events=" total-events
                    " elapsedMs=" elapsed-ms)))))

(defn run-publisher!
  [& {:keys [kafka-bootstrap core-url account-id card-id count amount currency
             merchant-name rate-per-sec skip-seed credit-limit mode clear-delay-ms
             event-id statement-id]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           core-url (or (System/getenv "CORE_URL") "http://localhost:50051")
           account-id (or (System/getenv "ACCOUNT_ID") "a1")
           card-id (or (System/getenv "CARD_ID") "card-1")
           count (some-> (System/getenv "COUNT") parse-long)
           amount (some-> (System/getenv "AMOUNT") parse-long)
           currency (or (System/getenv "CURRENCY") "BRL")
           merchant-name (or (System/getenv "MERCHANT_NAME") "Simulator Shop")
           rate-per-sec (some-> (System/getenv "RATE_PER_SEC") parse-double)
           credit-limit (some-> (System/getenv "CREDIT_LIMIT") parse-long)
           mode (parse-mode (or (System/getenv "MODE") "full"))
           clear-delay-ms (some-> (System/getenv "CLEAR_DELAY_MS") parse-long)
           event-id (or (System/getenv "EVENT_ID") "sc-1")
           statement-id (System/getenv "STATEMENT_ID")}}]
  (let [skip-seed (if (some? skip-seed)
                    skip-seed
                    (skip-seed? mode (System/getenv "SKIP_SEED")))]
    (cond
      (= mode :statement-close)
      (run-statement-close-publisher!
       :kafka-bootstrap kafka-bootstrap
       :core-url core-url
       :account-id account-id
       :event-id event-id
       :statement-id statement-id
       :skip-seed skip-seed
       :card-id card-id
       :credit-limit credit-limit)

      (= mode :load-slo)
      (run-load-slo-publisher!
       :kafka-bootstrap kafka-bootstrap
       :core-url core-url)

      :else
      (let [clear-delay-ms (or clear-delay-ms (when (= mode :full) 200))
            count (or count 10)
            amount (or amount 100)
            credit-limit (or credit-limit (max 3000 (* count amount)))
            opts {:account-id account-id :card-id card-id :credit-limit credit-limit}
            publish-opts {:count count
                          :account-id account-id
                          :card-id card-id
                          :amount amount
                          :currency currency
                          :merchant-name merchant-name
                          :rate-per-sec rate-per-sec
                          :clear-delay-ms clear-delay-ms}]
        (println (str "Simulator → Kafka mode=" mode " (bootstrap " kafka-bootstrap ")"))
        (when-not skip-seed
          (post-seed! core-url opts))
        (with-open [producer (make-producer kafka-bootstrap)]
          (publish-batch! producer mode publish-opts))))))
