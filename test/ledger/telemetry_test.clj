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
    (tel/inc-counter! store "ledger_gateway_requests_total" {:status_class "2xx"})
    (tel/set-gauge! store "ledger_consumer_lag" 1.5 {:topic "ledger.auth.requested"})
    (is (= 1 (get-in (atom-store/counters store) ["ledger_gateway_requests_total" {:status_class "2xx"}])))
    (is (= 1.5 (get-in (atom-store/gauges store) ["ledger_consumer_lag" {:topic "ledger.auth.requested"}])))))

(deftest with-span-end-attrs-from-result
  (let [store (atom-store/create)
        ret (tel/with-span! store "ledger.gateway.request" {:http.route "/v1/me"}
                            nil
                            (fn [_resp start-attrs]
                              (merge start-attrs {:http.status_code 401 :status :error}))
                            (fn [] {:status 401}))]
    (is (= {:status 401} ret))
    (let [span (first (atom-store/spans store))]
      (is (= :error (:status (:end-attrs span))))
      (is (= 401 (:http.status_code (:end-attrs span)))))))

(deftest current-defaults-to-otel-not-atom-store
  (tel/reset-current!)
  (let [tel-impl (tel/current)]
    (is (satisfies? tel/Telemetry tel-impl))
    (is (not= (atom-store/create) tel-impl))))
