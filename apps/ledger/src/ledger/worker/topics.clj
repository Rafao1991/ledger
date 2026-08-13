(ns ledger.worker.topics
  (:require [ledger.worker.auth-consumer :as worker])
  (:import (java.util Properties)
           (java.util.concurrent TimeUnit)
           (org.apache.kafka.clients.admin AdminClientConfig KafkaAdminClient NewTopic)))

(defn partition-count
  ([s]
   (let [n (try (some-> s not-empty Integer/parseInt) (catch Exception _ nil))]
     (if (and n (pos? n)) n 4)))
  ([]
   (partition-count (System/getenv "LEDGER_TOPIC_PARTITIONS"))))

(defn partition-mismatches
  [expected topic->count]
  (vec (keep (fn [[topic actual]]
               (when (and (some? actual) (not= expected actual))
                 {:topic topic :expected expected :actual actual}))
             topic->count)))

(defn assert-worker-partition-alignment!
  [threads partitions]
  (when (not= threads partitions)
    (throw (ex-info
            "LEDGER_WORKER_THREADS must equal LEDGER_TOPIC_PARTITIONS"
            {:threads threads :partitions partitions})))
  partitions)

(defn- admin [bootstrap]
  (KafkaAdminClient/create
   (doto (Properties.)
     (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap))))

(defn- topic-partition-counts
  [admin names]
  (try
    (let [described (-> admin (.describeTopics names) .allTopicNames
                        (.get 10 TimeUnit/SECONDS))]
      (into {} (map (fn [t]
                      [t (when-let [td (.get described t)]
                           (count (.partitions td)))])
                    names)))
    (catch Exception _
      (into {} (map (fn [t] [t nil]) names)))))

(defn ensure-requested-topics!
  "Create missing requested topics with `n` partitions. If a topic exists with
   a different partition count, throw — operator must recreate the Kafka volume."
  ([bootstrap] (ensure-requested-topics! bootstrap (partition-count)))
  ([bootstrap n]
   (let [admin (admin bootstrap)
         names worker/topics]
     (try
       (let [counts (topic-partition-counts admin names)
             mismatches (partition-mismatches n counts)]
         (when (seq mismatches)
           (throw (ex-info
                   (str "Kafka topic partition count mismatch — run `make compose-down` "
                        "to recreate volumes, then `make compose-up`. expected=" n
                        " mismatches=" (pr-str mismatches))
                   {:mismatches mismatches :expected n})))
         (let [missing (filterv #(nil? (get counts %)) names)]
           (when (seq missing)
             (let [new-topics (mapv #(NewTopic. ^String % (int n) (short 1)) missing)]
               (-> admin (.createTopics new-topics) .all (.get 10 TimeUnit/SECONDS))
               (let [counts-after (topic-partition-counts admin names)
                     mismatches-after (partition-mismatches n counts-after)]
                 (when (seq mismatches-after)
                   (throw (ex-info
                           (str "Kafka topic partition count mismatch — run `make compose-down` "
                                "to recreate volumes, then `make compose-up`. expected=" n
                                " mismatches=" (pr-str mismatches-after))
                           {:mismatches mismatches-after :expected n}))))))))
       (finally
         (.close admin)))
     n)))
