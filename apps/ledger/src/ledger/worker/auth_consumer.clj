(ns ledger.worker.auth-consumer
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [ledger.core.service :as svc]
            [ledger.telemetry :as tel]
            [ledger.worker.lag :as lag])
  (:import (java.time Duration)
           (java.util Properties)
           (java.util.concurrent TimeUnit)
           (org.apache.kafka.clients.admin AdminClientConfig KafkaAdminClient)
           (org.apache.kafka.clients.consumer ConsumerConfig ConsumerRecord ConsumerRecords KafkaConsumer OffsetAndMetadata)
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
(def ^:const retryable-reasons #{:auth-not-found :clear-not-found})

(defn apply-auth-outcome?
  [result]
  (contains? auth-ok-outcomes (:outcome result)))

(defn lifecycle-outcome?
  [result]
  (contains? lifecycle-ok-outcomes (:outcome result)))

(defn retryable-rejection?
  [result]
  (and (= :rejected (:outcome result))
       (contains? retryable-reasons (:reason result))))

(defn success-outcome?
  [topic result]
  (cond
    (= :missing-event-id (:reason result)) false
    (retryable-rejection? result) false
    (= topic topic-auth) (apply-auth-outcome? result)
    :else (lifecycle-outcome? result)))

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

(declare log-every)

(defn process-record!
  [service record]
  (let [topic (.topic record)
        telemetry (tel/current)
        attrs {:messaging.destination topic :topic topic}
        span (tel/start-span! telemetry "ledger.worker.process" attrs)
        t0 (System/nanoTime)]
    (try
      (let [ok? (try
                  (let [domain (parse-message-by-topic topic (.value record))]
                    (try
                      (let [result (apply-domain! service topic domain)
                            label (or (last (str/split topic #"\.")) topic)]
                        (cond
                          (success-outcome? topic result)
                          (do (when (zero? (mod (inc (.offset record)) (log-every)))
                                (println (str label " ok event=" (:event-id domain)
                                              " outcome=" (name (:outcome result)))))
                              true)
                          (retryable-rejection? result)
                          (do (tel/inc-counter! telemetry "ledger_worker_retries_total"
                                                {:reason (name (:reason result))})
                              (when (zero? (mod (inc (.offset record)) (log-every)))
                                (println (str label " retryable rejection event=" (:event-id domain)
                                              " reason=" (name (:reason result)))))
                              :retryable)
                          :else
                          (do (println (str label " unexpected outcome event=" (:event-id domain)
                                            " result=" result))
                              false)))
                      (catch Exception e
                        (println (str "Process error topic=" topic " offset=" (.offset record)
                                      ": " (.getMessage e)))
                        :transient)))
                  (catch Exception e
                    (println (str "Process error topic=" topic " offset=" (.offset record)
                                  ": " (.getMessage e)))
                    false))]
        (tel/end-span! telemetry span
                       (merge attrs {:status (if (true? ok?) :ok :error)
                                     :outcome (if (true? ok?) "success" "failure")}))
        ok?)
      (finally
        (tel/record-duration-ms! telemetry "ledger_worker_process_duration_seconds"
                                 (/ (double (- (System/nanoTime) t0)) 1e6)
                                 {:topic topic})))))

(defn record-consumer-lag!
  "Scrapes this consumer's assigned partitions. Labels: topic, partition (string).
   Kafka 4 Consumer.committed takes Set<TopicPartition>, not a single TP.
   Failures stay on stderr — lag scrape must not kill the ingest thread."
  [telemetry consumer]
  (try
    (let [tps (.assignment consumer)]
      (when (seq tps)
        (let [end (.endOffsets consumer tps)
              committed-java (.committed consumer (set tps))
              committed (lag/java-committed->offset-map committed-java tps)
              end-map (into {} (map (fn [tp] [tp (long (.get end tp))]) tps))
              lags (lag/lags-for-assignment end-map committed)]
          (doseq [[tp n] lags]
            (tel/set-gauge! telemetry "ledger_consumer_lag" (double n)
                            {:topic (.topic tp)
                             :partition (str (.partition tp))})))))
    (catch Exception e
      (binding [*out* *err*]
        (println (str "ledger.worker.lag: " (.getMessage e)))))))

(defn process-batch!
  "Process records in order; commit each success; stop at first failure.
   Returns the failed record, or nil if the batch drained."
  [process-fn commit-fn records]
  (loop [rs (seq records)]
    (if-let [r (first rs)]
      (if (true? (process-fn r))
        (do (commit-fn r)
            (recur (rest rs)))
        r)
      nil)))

(defn records-by-topic-partition
  [records]
  (->> records
       (group-by (fn [r] (TopicPartition. (.topic r) (.partition r))))
       (into {} (map (fn [[tp rs]] [tp (vec (sort-by #(.offset %) rs))])))))

(def topic-process-rank
  {topic-auth 0
   topic-expire 1
   topic-clear 2
   topic-settle 3
   topic-statement-close 4})

(defn sorted-assigned-tps
  [tp->records]
  (sort-by (fn [[tp _]]
             [(get topic-process-rank (.topic tp) 99)
              (.partition tp)])
           tp->records))

(defn record->seek-args
  [^ConsumerRecord record]
  [(TopicPartition. (.topic record) (.partition record)) (.offset record)])

(defn seek-to-record!
  [consumer record]
  (let [[tp offset] (record->seek-args record)]
    (.seek consumer tp offset)))

(defn process-assigned-batch!
  "Fail-stop per TopicPartition; other partitions in the same poll still run.
   seek-fn is called with the failed record (not committed). Returns true if any seek ran."
  ([process-fn commit-fn records]
   (process-assigned-batch! process-fn commit-fn (fn [_]) records))
  ([process-fn commit-fn seek-fn records]
   (let [sought? (atom false)]
     (doseq [[_ rs] (sorted-assigned-tps (records-by-topic-partition records))]
       (when-let [failed (process-batch! process-fn commit-fn rs)]
         (seek-fn failed)
         (reset! sought? true)))
     @sought?)))

(defn collect-commit-fn
  [acc]
  (fn [record]
    (let [tp (TopicPartition. (.topic record) (.partition record))
          om (OffsetAndMetadata. (inc (.offset record)))]
      (swap! acc assoc tp om))))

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
                      " — run `make compose-up` (Kafka required)")
                 {:kafka-bootstrap bootstrap}
                 e)))
       (finally
         (.close admin))))))

(defn records-seq
  [^ConsumerRecords records]
  (iterator-seq (.iterator records)))

(defn worker-thread-count
  ([s]
   (let [n (try (some-> s not-empty Integer/parseInt) (catch Exception _ nil))]
     (if (and n (pos? n)) n 4)))
  ([]
   (worker-thread-count (System/getenv "LEDGER_WORKER_THREADS"))))

(defn retry-backoff-ms
  ([s]
   (let [n (try (some-> s not-empty Long/parseLong) (catch Exception _ nil))]
     (if (and n (pos? n)) n 50)))
  ([]
   (retry-backoff-ms (System/getenv "LEDGER_WORKER_RETRY_BACKOFF_MS"))))

(defn poison-seeks
  ([s]
   (let [n (try (some-> s not-empty Long/parseLong) (catch Exception _ nil))]
     (if (and n (pos? n)) n 20)))
  ([]
   (poison-seeks (System/getenv "LEDGER_WORKER_POISON_SEEKS"))))

(defn log-every
  ([s]
   (let [n (try (some-> s not-empty Long/parseLong) (catch Exception _ nil))]
     (if (and n (pos? n)) n 1000)))
  ([]
   (log-every (System/getenv "LOG_EVERY"))))

(defn poison-tick
  [state tp-key rec-offset retryable? threshold]
  (if retryable?
    [state false]
    (let [prev (get state tp-key)
          c (if (= rec-offset (:offset prev))
              (inc (:count prev 0))
              1)
          skip? (>= c threshold)]
      [(assoc state tp-key {:offset rec-offset :count c}) skip?])))

(defn wrap-process-fn
  "Wrap process-fn so poison skip after N same-offset seeks returns true (commit, no seek).
   Retryable results do not increment the poison counter."
  [process-fn poison threshold]
  (fn [r]
    (let [result (process-fn r)]
      (if (true? result)
        (do (vswap! poison dissoc [(.topic r) (.partition r)])
            true)
        (let [k [(.topic r) (.partition r)]
              retryable? (contains? #{:retryable :transient} result)
              [st skip?] (poison-tick @poison k (.offset r) retryable? threshold)]
          (vreset! poison st)
          (if (and skip? (not retryable?))
            (do (tel/inc-counter! (tel/current) "ledger_worker_poison_total"
                                  {:topic (.topic r)})
                (println (str "poison skip topic=" (.topic r)
                              " partition=" (.partition r)
                              " offset=" (.offset r)))
                true)
            result))))))

(defn process-record-or-poison!
  [service poison threshold record]
  ((wrap-process-fn #(process-record! service %) poison threshold) record))

(defn assigned-topic-partitions
  [thread-index topic-names]
  (mapv #(TopicPartition. % (int thread-index)) topic-names))

(defn run-partition-consumer!
  [& {:keys [kafka-bootstrap service poll-ms thread-index]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           poll-ms 1000
           thread-index 0}}]
  (when-not service
    (throw (ex-info "run-partition-consumer! requires :service" {})))
  (let [consumer (KafkaConsumer. (consumer-props kafka-bootstrap))
        tps (assigned-topic-partitions thread-index topics)
        poison (volatile! {})
        threshold (poison-seeks)]
    (try
      (.assign consumer tps)
      (println (str "Worker thread=" thread-index " assigned "
                    (str/join ", " (map #(str (.topic %) "-" (.partition %)) tps))
                    " (bootstrap " kafka-bootstrap ")"))
      (loop []
        (when-not (.isInterrupted (Thread/currentThread))
          (try
            (let [records (.poll consumer (Duration/ofMillis poll-ms))
                  commits (atom {})
                  sought? (process-assigned-batch! #(process-record-or-poison! service poison threshold %)
                                                   (collect-commit-fn commits)
                                                   #(seek-to-record! consumer %)
                                                   (records-seq records))]
              (when (seq @commits)
                (.commitSync consumer @commits))
              (when sought?
                (Thread/sleep (retry-backoff-ms)))
              (record-consumer-lag! (tel/current) consumer))
            (catch InterruptedException _
              (.interrupt (Thread/currentThread)))
            (catch Exception e
              (binding [*out* *err*]
                (println (str "Worker poll error thread=" thread-index ": " (.getMessage e))))))
          (when-not (.isInterrupted (Thread/currentThread))
            (recur))))
      (finally
        (.close consumer)))))

(defn start-consumers!
  [& {:keys [kafka-bootstrap service threads]
      :or {kafka-bootstrap (or (System/getenv "KAFKA_BOOTSTRAP") "localhost:9092")
           threads (worker-thread-count)}}]
  (when-not service
    (throw (ex-info "start-consumers! requires :service" {})))
  (mapv (fn [i]
          (doto (Thread. #(run-partition-consumer! :service service
                                                    :kafka-bootstrap kafka-bootstrap
                                                    :thread-index i))
            (.setName (str "ledger-kafka-consumer-" i))
            (.setDaemon true)
            (.start)))
        (range threads)))

(defn run-consumer!
  "Back-compat single worker on partition 0 (tests / smoke)."
  [& opts]
  (apply run-partition-consumer! opts))
