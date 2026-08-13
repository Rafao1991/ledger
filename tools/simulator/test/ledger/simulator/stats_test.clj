(ns ledger.simulator.stats-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.simulator.stats :as stats]))

(deftest percentile-nearest-rank
  (let [xs [1.0 2.0 3.0 4.0 5.0]]
    (is (= 3.0 (stats/percentile 50 xs)))
    (is (= 5.0 (stats/percentile 95 xs)))
    (is (= 5.0 (stats/percentile 99 xs))))
  (is (= 0.0 (stats/percentile 50 []))))

(deftest seed-summary-counts-and-rates
  (let [s (stats/seed-summary {:ok 10 :fail 0 :durations-ms [10.0 20.0 30.0] :wall-ms 1000.0})]
    (is (= 10 (:ok s)))
    (is (= 0 (:fail s)))
    (is (= 1000.0 (:wallMs s)))
    (is (= 10.0 (:accountsPerSec s)))
    (is (= 20.0 (:p50Ms s)))))

(deftest load-slo-report-shape
  (let [r (stats/load-slo-report
           {:accounts 100 :events-per-account 5
            :seed {:ok 100 :fail 0 :wallMs 2000.0 :p50Ms 5.0 :p95Ms 9.0 :p99Ms 12.0 :accountsPerSec 50.0}
            :publish {:wallMs 3000.0 :authCount 500 :clearCount 500 :settleCount 500}})]
    (is (= 100 (get-in r [:workload :accounts])))
    (is (= 1500 (get-in r [:workload :kafkaMessages])))
    (is (= 500 (get-in r [:publish :authCount])))))
