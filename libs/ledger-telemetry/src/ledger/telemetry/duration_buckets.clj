(ns ledger.telemetry.duration-buckets)

(def ^:private boundaries-s
  "Upper bounds in seconds for latency histograms (~1 ms – 5 s)."
  [0.001 0.002 0.005 0.01 0.025 0.05 0.1 0.25 0.5 1.0 2.5 5.0])

(defn boundaries
  "Bucket upper bounds in seconds (for docs/tests)."
  []
  boundaries-s)

(defn boundaries-list
  ^java.util.List []
  (java.util.Arrays/asList (into-array Double (map double boundaries-s))))
