(ns ledger.simulator.auth-publisher
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [ledger.simulator.core-client :as core-client]
            [ledger.simulator.stats :as stats])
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

(defn kafka-record-key [msg] (:account-id msg))

(defn publish-auth!
  [producer topic msg]
  (.send producer (ProducerRecord. topic (kafka-record-key msg) (auth-msg->json msg))))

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
  (.send producer (ProducerRecord. topic-clear (kafka-record-key msg) (clear-msg->json msg))))

(defn publish-settle!
  [producer msg]
  (.send producer (ProducerRecord. topic-settle (kafka-record-key msg) (settle-msg->json msg))))

(defn publish-expire!
  [producer msg]
  (.send producer (ProducerRecord. topic-expire (kafka-record-key msg) (expire-msg->json msg))))

(defn publish-statement-close!
  [producer msg]
  (.send producer (ProducerRecord. topic-statement-close (kafka-record-key msg) (statement-close-msg->json msg))))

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

(defn log-every
  "Positive LOG_EVERY override, else mode default (:load-slo 1000, :full 1)."
  [s mode]
  (let [n (try (some-> s not-empty Long/parseLong) (catch Exception _ nil))
        default (if (= mode :load-slo) 1000 1)]
    (if (and n (pos? n)) n default)))

(defn positive-long [s default]
  (let [n (try (some-> s not-empty Long/parseLong) (catch Exception _ nil))]
    (if (and n (pos? n)) n default)))

(defn seed-parallelism
  ([s] (positive-long s 8))
  ([] (seed-parallelism (System/getenv "SEED_PARALLELISM"))))

(defn parse-lag-range
  [min-s max-s default-min default-max]
  (let [parse (fn [s]
                (try (some-> s not-empty Double/parseDouble)
                     (catch Exception _ nil)))
        lo (parse min-s)
        hi (parse max-s)]
    (if (and lo hi (not (neg? lo)) (pos? hi) (< lo hi))
      [lo hi]
      (do (when (or min-s max-s)
            (println (str "WARN invalid CLEAR/SETTLE lag range min=" min-s " max=" max-s
                          " — using " default-min "-" default-max)))
          [default-min default-max]))))

(defn- rand-uniform
  [^java.util.Random rng lo hi]
  (+ lo (* (- hi lo) (.nextDouble rng))))

(defn plan-load-slo-cycles
  [account-specs events-per-account ^java.util.Random rng
   {:keys [amount currency merchant-name
           clear-lag-min clear-lag-max settle-lag-min settle-lag-max]
    :or {amount 100 currency "BRL" merchant-name "Simulator Shop"
         clear-lag-min 0.05 clear-lag-max 0.40
         settle-lag-min 0.05 settle-lag-max 0.40}}]
  (vec
   (for [{:keys [account-id card-id]} account-specs
         n (range 1 (inc events-per-account))]
     (let [auth-at (rand-uniform rng 0.0 1.0)
           clear-at (+ auth-at (rand-uniform rng clear-lag-min clear-lag-max))
           settle-at (+ clear-at (rand-uniform rng settle-lag-min settle-lag-max))
           prefix (str "slo-" account-id)]
       {:account-id account-id
        :card-id card-id
        :n n
        :auth-id (unique-event-id prefix n)
        :clear-id (unique-event-id (str prefix "-c") n)
        :settle-id (unique-event-id (str prefix "-s") n)
        :auth-at auth-at
        :clear-at clear-at
        :settle-at settle-at
        :amount amount
        :currency currency
        :merchant-name merchant-name}))))

(def ^:private kind-rank {:auth 0 :clear 1 :settle 2})

(defn timeline-load-slo-events
  [cycles]
  (->> cycles
       (mapcat (fn [c]
                 [{:t (:auth-at c) :kind :auth :cycle c}
                  {:t (:clear-at c) :kind :clear :cycle c}
                  {:t (:settle-at c) :kind :settle :cycle c}]))
       (sort-by (juxt :t
                      (comp kind-rank :kind)
                      (comp :account-id :cycle)
                      (comp :n :cycle)))
       vec))

(defn flush-producer!
  [producer]
  (.flush producer))

(defn publish-load-slo-timeline!
  ([producer events rate-per-sec]
   (publish-load-slo-timeline! producer events rate-per-sec 1))
  ([producer events rate-per-sec log-every]
   (let [interval-ms (when (and rate-per-sec (pos? rate-per-sec))
                       (long (/ 1000 rate-per-sec)))]
     (doseq [[i {:keys [kind cycle]}] (map-indexed vector events)]
       (let [{:keys [account-id card-id amount currency merchant-name
                     auth-id clear-id settle-id]} cycle
             log? (zero? (mod (inc i) log-every))]
         (case kind
           :auth
           (let [msg (make-auth-msg {:event-id auth-id :account-id account-id :card-id card-id
                                     :amount amount :currency currency
                                     :merchant-name merchant-name :auth-id auth-id})]
             (publish-auth! producer topic msg)
             (when log? (println (str "Published auth event=" auth-id " amount=" amount))))
           :clear
           (let [msg (make-clear-msg {:event-id clear-id :account-id account-id :card-id card-id
                                      :auth-id auth-id :amount amount :currency currency
                                      :clear-id clear-id})]
             (publish-clear! producer msg)
             (when log? (println (str "Published clear event=" clear-id " authId=" auth-id " amount=" amount))))
           :settle
           (let [msg (make-settle-msg {:event-id settle-id :account-id account-id :card-id card-id
                                       :clear-id clear-id :settlement-id settle-id})]
             (publish-settle! producer msg)
             (when log? (println (str "Published settle event=" settle-id " clearId=" clear-id))))))
       (when (and interval-ms (< (inc i) (count events)))
         (Thread/sleep interval-ms)))
     (flush-producer! producer))))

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
  "Seeds Core via in-process gRPC. Throws on RPC failure."
  [opts]
  (core-client/seed! (seed-body opts)
                     {:grpc-url (or (System/getenv "LEDGER_CORE_GRPC_URL") "localhost:50052")})
  (println (str "Seed ok account=" (:account-id opts) " card=" (:card-id opts)))
  true)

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
  [& {:keys [kafka-bootstrap account-id event-id statement-id skip-seed
             card-id credit-limit]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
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
      (post-seed! opts))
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
  [& {:keys [kafka-bootstrap accounts events-per-account amount currency
             merchant-name credit-limit rate-per-sec]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           amount (some-> (System/getenv "AMOUNT") parse-long)
           currency (or (System/getenv "CURRENCY") "BRL")
           merchant-name (or (System/getenv "MERCHANT_NAME") "Simulator Shop")
           rate-per-sec (some-> (System/getenv "RATE_PER_SEC") parse-double)}}]
  (let [accounts (or accounts (positive-long (System/getenv "ACCOUNTS") 100))
        events-per-account (or events-per-account (positive-long (System/getenv "EVENTS_PER_ACCOUNT") 5))
        amount (or amount 100)
        credit-limit (or credit-limit (max 3000 (* events-per-account amount)))
        account-specs (load-slo-account-specs accounts {:credit-limit credit-limit})
        total-events (load-slo-total-events accounts events-per-account)]
    (println (str "Simulator → Kafka mode=load-slo (bootstrap " kafka-bootstrap
                  ") accounts=" accounts " eventsPerAccount=" events-per-account))
    (let [seed-t0 (System/nanoTime)
          durations (atom [])
          ok (atom 0)
          fail (atom 0)
          par (seed-parallelism)
          seed-one! (fn [spec]
                      (let [t0 (System/nanoTime)]
                        (try
                          (post-seed! spec)
                          (swap! ok inc)
                          (catch Exception e
                            (swap! fail inc)
                            (throw e))
                          (finally
                            (swap! durations conj (/ (double (- (System/nanoTime) t0)) 1e6))))))]
      (doseq [batch (partition-all par account-specs)]
        (run! deref (mapv #(future (seed-one! %)) batch)))
      (let [seed-wall-ms (/ (double (- (System/nanoTime) seed-t0)) 1e6)
            seed (stats/seed-summary {:ok @ok :fail @fail :durations-ms @durations :wall-ms seed-wall-ms})
            pub-t0 (System/nanoTime)
            rng (if-let [s (not-empty (System/getenv "LOAD_SLO_RNG_SEED"))]
                  (java.util.Random. (Long/parseLong s))
                  (java.util.Random.))
            [cmin cmax] (parse-lag-range (System/getenv "CLEAR_LAG_MIN")
                                         (System/getenv "CLEAR_LAG_MAX")
                                         0.05 0.40)
            [smin smax] (parse-lag-range (System/getenv "SETTLE_LAG_MIN")
                                         (System/getenv "SETTLE_LAG_MAX")
                                         0.05 0.40)
            cycles (plan-load-slo-cycles account-specs events-per-account rng
                                         {:amount amount :currency currency
                                          :merchant-name merchant-name
                                          :clear-lag-min cmin :clear-lag-max cmax
                                          :settle-lag-min smin :settle-lag-max smax})
            events (timeline-load-slo-events cycles)]
        (with-open [producer (make-producer kafka-bootstrap)]
          (publish-load-slo-timeline! producer events rate-per-sec
                                      (log-every (System/getenv "LOG_EVERY") :load-slo)))
        (let [publish {:wallMs (/ (double (- (System/nanoTime) pub-t0)) 1e6)
                       :authCount total-events
                       :clearCount total-events
                       :settleCount total-events}
              report (stats/load-slo-report {:accounts accounts
                                             :events-per-account events-per-account
                                             :seed seed
                                             :publish publish})
              json (json/write-str report)]
          (println (str "load-slo-report: " json))
          (when-let [path (System/getenv "LOAD_SLO_REPORT")]
            (spit path json))
          report)))))

(defn run-publisher!
  [& {:keys [kafka-bootstrap account-id card-id count amount currency
             merchant-name rate-per-sec skip-seed credit-limit mode clear-delay-ms
             event-id statement-id]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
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
       :account-id account-id
       :event-id event-id
       :statement-id statement-id
       :skip-seed skip-seed
       :card-id card-id
       :credit-limit credit-limit)

      (= mode :load-slo)
      (run-load-slo-publisher!
       :kafka-bootstrap kafka-bootstrap)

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
          (post-seed! opts))
        (with-open [producer (make-producer kafka-bootstrap)]
          (publish-batch! producer mode publish-opts))))))
