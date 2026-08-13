(ns ledger.worker.topics-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.worker.topics :as topics]))

(deftest partition-count-defaults-to-four
  (is (= 4 (topics/partition-count nil)))
  (is (= 4 (topics/partition-count "")))
  (is (= 8 (topics/partition-count "8"))))

(deftest partition-mismatches-flag-wrong-existing-count
  (is (= [] (topics/partition-mismatches 4 {"ledger.auth.requested" 4})))
  (is (= [{:topic "ledger.auth.requested" :expected 4 :actual 1}]
         (topics/partition-mismatches 4 {"ledger.auth.requested" 1})))
  (is (= [] (topics/partition-mismatches 4 {"ledger.auth.requested" nil}))))
