(ns ledger.simulator.stats)

(defn percentile
  "Nearest-rank percentile. `p` is 0–100. Empty sample → 0.0."
  [p xs]
  (let [sorted (vec (sort xs))
        n (count sorted)]
    (if (zero? n)
      0.0
      (let [rank (min n (max 1 (int (Math/ceil (* (/ (double p) 100.0) n)))))]
        (double (nth sorted (dec rank)))))))

(defn seed-summary
  [{:keys [ok fail durations-ms wall-ms]}]
  (let [wall (double (or wall-ms 0))
        ok (long (or ok 0))]
    {:ok ok
     :fail (long (or fail 0))
     :wallMs wall
     :p50Ms (percentile 50 durations-ms)
     :p95Ms (percentile 95 durations-ms)
     :p99Ms (percentile 99 durations-ms)
     :accountsPerSec (if (pos? wall) (* 1000.0 (/ ok wall)) 0.0)}))

(defn load-slo-report
  [{:keys [accounts events-per-account seed publish]}]
  {:workload {:accounts accounts
              :eventsPerAccount events-per-account
              :kafkaMessages (* accounts events-per-account 3)}
   :seed seed
   :publish publish})
