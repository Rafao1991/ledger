(ns ledger.telemetry.duration-buckets-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.telemetry.duration-buckets :as sut]))

(deftest boundaries-cover-millisecond-latencies
  (let [bounds (sut/boundaries)]
    (is (= 12 (count bounds)))
    (is (< (first bounds) 0.01))
    (is (= 5.0 (last bounds)))
    (is (= 12 (.size (sut/boundaries-list))))))
