(ns ledger.worker.lag)

(defn partition-lag
  "Offset lag for one partition. `committed` is the next offset to read
   (Kafka committed metadata), or nil if the group never committed.
   `end` is the log end offset (next offset to be written)."
  [end committed]
  (let [end (long (or end 0))
        committed (long (or committed 0))]
    (max 0 (- end committed))))

(defn lags-for-assignment
  "Maps assignment keys to lag. `end-offsets` must contain every key.
   Missing committed → treat as 0 consumed."
  [end-offsets committed-offsets]
  (into {}
        (map (fn [[k end]]
               [k (partition-lag end (get committed-offsets k))])
             end-offsets)))

(defn java-committed->offset-map
  "Normalize Consumer.committed(Set) → {TopicPartition offset-or-nil}.
   Kafka 4 removed committed(TopicPartition); a lone TP is not a Set."
  [committed tps]
  (into {}
        (map (fn [tp]
               [tp (when-let [om (get committed tp)]
                     (.offset om))])
             tps)))
