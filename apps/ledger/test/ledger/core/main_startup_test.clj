(ns ledger.core.main-startup-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.worker.topics :as topics]))

(deftest assert-worker-partition-alignment-returns-partitions-when-equal
  (is (= 4 (topics/assert-worker-partition-alignment! 4 4)))
  (is (= 8 (topics/assert-worker-partition-alignment! 8 8))))

(deftest assert-worker-partition-alignment-throws-on-mismatch
  (testing "threads fewer than partitions"
    (let [e (try (topics/assert-worker-partition-alignment! 2 4)
                 (catch Exception e e))]
      (is (= "LEDGER_WORKER_THREADS must equal LEDGER_TOPIC_PARTITIONS" (ex-message e)))
      (is (= {:threads 2 :partitions 4} (ex-data e)))))
  (testing "threads more than partitions"
    (let [e (try (topics/assert-worker-partition-alignment! 4 2)
                 (catch Exception e e))]
      (is (= "LEDGER_WORKER_THREADS must equal LEDGER_TOPIC_PARTITIONS" (ex-message e)))
      (is (= {:threads 4 :partitions 2} (ex-data e))))))
