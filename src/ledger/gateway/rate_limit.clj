(ns ledger.gateway.rate-limit)

(defonce buckets (atom {}))

(def ^:dynamic *rate-per-min* nil)

(defn- rate-per-min
  []
  (or *rate-per-min*
      (Integer/parseInt (or (System/getenv "GATEWAY_RATE_PER_MIN") "120"))))

(defn- refill-tokens
  [{:keys [tokens last-refill] :as bucket} rate now]
  (let [capacity (double rate)
        elapsed (- now last-refill)
        added (* elapsed (/ rate 60000.0))
        refilled (min capacity (+ tokens added))]
    (assoc bucket :tokens refilled :last-refill now)))

(defn- try-consume-token
  [m sub rate now]
  (let [bucket (get m sub {:tokens (double rate) :last-refill now})
        {:keys [tokens] :as refilled} (refill-tokens bucket rate now)]
    (if (>= tokens 1.0)
      [(assoc m sub (assoc refilled :tokens (- tokens 1.0))) true]
      [m false])))

(defn reset-buckets!
  "Clear rate-limit state (tests)."
  []
  (reset! buckets {}))

(defn check!
  "Consume one token for sub. Throws ex-info {:status 429 :type :rate-limited} when exceeded."
  [sub]
  (let [rate (rate-per-min)
        now (System/currentTimeMillis)
        denied (volatile! false)]
    (swap! buckets
           (fn [m]
             (let [[new-m ok?] (try-consume-token m sub rate now)]
               (vreset! denied (not ok?))
               new-m)))
    (when @denied
      (throw (ex-info "rate limit exceeded"
                      {:status 429 :type :rate-limited})))))
