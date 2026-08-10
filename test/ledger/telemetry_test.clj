(ns ledger.telemetry-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.telemetry :as tel]
            [ledger.telemetry.atom-store :as atom-store]))

(deftest with-span-records-duration-and-outcome
  (let [store (atom-store/create)
        ret (tel/with-span! store "ledger.apply_auth" {:account_id "a1"}
                            "ledger_core_apply_duration_seconds"
                            (fn [] :authorized))]
    (is (= :authorized ret))
    (is (seq (atom-store/spans store)))
    (is (= "ledger.apply_auth" (:name (first (atom-store/spans store)))))
    (is (pos? (count (atom-store/durations store))))))

(deftest inc-counter-and-gauge
  (let [store (atom-store/create)]
    (tel/inc-counter! store "ledger_gateway_requests_total" {:status "200"})
    (tel/set-gauge! store "ledger_consumer_lag" 1.5 {:topic "ledger.auth.requested"})
    (is (= 1 (get-in (atom-store/counters store) ["ledger_gateway_requests_total" {:status "200"}])))
    (is (= 1.5 (get-in (atom-store/gauges store) ["ledger_consumer_lag" {:topic "ledger.auth.requested"}])))))

(deftest current-defaults-to-otel-not-atom-store
  (tel/reset-current!)
  (let [tel-impl (tel/current)]
    (is (satisfies? tel/Telemetry tel-impl))
    (is (not= (atom-store/create) tel-impl))))
