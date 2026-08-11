(ns ledger.telemetry)

(defprotocol Telemetry
  (start-span! [this name attrs] "Returns span handle")
  (end-span! [this span attrs] "attrs may include :status :ok|:error and :outcome")
  (add-event! [this span name attrs])
  (inc-counter! [this name attrs] "attrs = label map")
  (record-duration-ms! [this name duration-ms attrs])
  (set-gauge! [this name value attrs]))

(defn with-span!
  "Execute body inside a span. Records duration metric name if provided.
  Optional end-attrs-fn: (fn [result start-attrs] end-attrs) derives end-span attrs from body result."
  ([tel span-name attrs duration-metric f]
   (with-span! tel span-name attrs duration-metric nil f))
  ([tel span-name attrs duration-metric end-attrs-fn f]
   (let [span (start-span! tel span-name attrs)
         t0 (System/nanoTime)]
     (try
       (let [ret (f)
             end-attrs (if end-attrs-fn
                         (end-attrs-fn ret attrs)
                         (merge attrs {:status :ok}))]
         (end-span! tel span end-attrs)
         ret)
       (catch Exception e
         (end-span! tel span (merge attrs {:status :error :error (.getMessage e)}))
         (throw e))
       (finally
         (when duration-metric
           (record-duration-ms! tel duration-metric
                                (/ (double (- (System/nanoTime) t0)) 1e6)
                                attrs)))))))

(def ^:private telemetry-instance (volatile! nil))

(defn set-current!
  "Bind process-wide telemetry (tests or explicit init)."
  [tel]
  (vreset! telemetry-instance tel))

(defn reset-current!
  "Clear process-wide override (tests)."
  []
  (vreset! telemetry-instance nil))

(defn current
  "Process-wide telemetry. Default = OTel (no-op when SDK unset); tests use set-current! for atom store."
  []
  (or @telemetry-instance
      (do (vreset! telemetry-instance ((requiring-resolve 'ledger.telemetry.otel/create)))
          @telemetry-instance)))
