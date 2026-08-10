(ns ledger.telemetry)

(defprotocol Telemetry
  (start-span! [this name attrs] "Returns span handle")
  (end-span! [this span attrs] "attrs may include :status :ok|:error and :outcome")
  (add-event! [this span name attrs])
  (inc-counter! [this name attrs] "attrs = label map")
  (record-duration-ms! [this name duration-ms attrs])
  (set-gauge! [this name value attrs]))

(defn with-span!
  "Execute body inside a span. Records duration metric name if provided."
  [tel span-name attrs duration-metric f]
  (let [span (start-span! tel span-name attrs)
        t0 (System/nanoTime)]
    (try
      (let [ret (f)]
        (end-span! tel span (merge attrs {:status :ok}))
        ret)
      (catch Exception e
        (end-span! tel span (merge attrs {:status :error :error (.getMessage e)}))
        (throw e))
      (finally
        (when duration-metric
          (record-duration-ms! tel duration-metric
                               (/ (double (- (System/nanoTime) t0)) 1e6)
                               attrs))))))

(defn- otel-configured?
  []
  (boolean
   (or (System/getenv "OTEL_TRACES_EXPORTER")
       (System/getenv "OTEL_EXPORTER_OTLP_ENDPOINT")
       (System/getenv "OTEL_METRICS_EXPORTER"))))

(def ^:private telemetry-instance (volatile! nil))

(defn set-current!
  "Bind process-wide telemetry (tests or explicit init)."
  [tel]
  (vreset! telemetry-instance tel))

(defn current
  "Process-wide telemetry. Default = atom store in tests; OTel when OTEL env configured."
  []
  (or @telemetry-instance
      (if (otel-configured?)
        (do (vreset! telemetry-instance ((requiring-resolve 'ledger.telemetry.otel/create))))
        (do (vreset! telemetry-instance ((requiring-resolve 'ledger.telemetry.atom-store/create)))))))
