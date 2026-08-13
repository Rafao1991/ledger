(ns ledger.telemetry.otel
  (:require [ledger.telemetry :as tel]
            [ledger.telemetry.duration-buckets :as duration-buckets])
  (:import [io.opentelemetry.api GlobalOpenTelemetry]
           [io.opentelemetry.api.common Attributes AttributesBuilder]
           [io.opentelemetry.api.metrics DoubleGauge DoubleHistogram LongCounter]
           [io.opentelemetry.api.trace Span StatusCode Tracer]
           [io.opentelemetry.context Scope]))

(defn- attr-key [k]
  (if (keyword? k) (name k) (str k)))

(defn- attr-value [v]
  (cond
    (nil? v) ""
    (or (string? v) (number? v) (boolean? v)) v
    :else (str v)))

(defn- attrs->otel [attrs]
  (let [^AttributesBuilder builder (Attributes/builder)]
    (doseq [[k v] attrs]
      (let [key (attr-key k)
            val (attr-value v)]
        (cond
          (string? val) (.put builder key ^String val)
          (integer? val) (.put builder key (long val))
          (float? val) (.put builder key (double val))
          (and (number? val) (not (integer? val))) (.put builder key (double val))
          (boolean? val) (.put builder key (boolean val))
          :else (.put builder key (str val)))))
    (.build builder)))

(defn- tracer ^Tracer []
  (.getTracer (GlobalOpenTelemetry/get) "ledger"))

(defn- meter []
  (.getMeter (GlobalOpenTelemetry/get) "ledger"))

(defn- safe-call [f]
  (try
    (f)
    (catch Exception e
      ;; Metrics/traces must not break apply path, but silent swallow hid a
      ;; broken Meter API usage (extra .builder) for months of empty Prom series.
      (binding [*out* *err*]
        (println (str "ledger.telemetry.otel: " (.getMessage e))))
      nil)))

(defn create []
  ;; SdkMeter already caches instruments by name — do not cache locally.
  ;; A process-local cache can pin noop instruments if first touch races SDK init.
  (reify tel/Telemetry
    (start-span! [_ name attrs]
      (safe-call
       (fn []
         (let [^Span span (-> (.spanBuilder (tracer) name)
                              (.setAllAttributes (attrs->otel attrs))
                              (.startSpan))
               ^Scope scope (.makeCurrent span)]
           {:span span :scope scope}))))

    (end-span! [_ span-handle attrs]
      (safe-call
       (fn []
         (let [{:keys [span scope]} (if (map? span-handle)
                                      span-handle
                                      {:span span-handle})
               ^Span s span]
           (when (instance? Span s)
             (doseq [[k v] attrs]
               (.setAttribute s (attr-key k) (attr-value v)))
             (case (:status attrs)
               :ok (.setStatus s StatusCode/OK)
               :error (.setStatus s StatusCode/ERROR (or (:error attrs) "error"))
               nil)
             (.end s))
           (when scope
             (.close ^Scope scope))))))

    (add-event! [_ span-handle event-name attrs]
      (safe-call
       (fn []
         (let [^Span span (if (map? span-handle) (:span span-handle) span-handle)]
           (when (instance? Span span)
             (.addEvent span event-name (attrs->otel attrs)))))))

    (inc-counter! [_ name attrs]
      (safe-call
       (fn []
         (let [^LongCounter counter
               (.build (.counterBuilder (meter) name))]
           (.add counter 1 (attrs->otel attrs))))))

    (record-duration-ms! [_ name duration-ms attrs]
      (safe-call
       (fn []
         (let [^DoubleHistogram histogram
               (.build (doto (.histogramBuilder (meter) name)
                        (.setExplicitBucketBoundariesAdvice (duration-buckets/boundaries-list))))]
           (.record histogram (/ duration-ms 1000.0) (attrs->otel attrs))))))

    (set-gauge! [_ name value attrs]
      (safe-call
       (fn []
         (let [^DoubleGauge gauge
               (.build (.gaugeBuilder (meter) name))]
           (.set gauge (double value) (attrs->otel attrs))))))))
