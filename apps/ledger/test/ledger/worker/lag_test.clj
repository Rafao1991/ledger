(ns ledger.worker.lag-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.worker.lag :as lag])
  (:import (org.apache.kafka.clients.consumer OffsetAndMetadata)
           (org.apache.kafka.common TopicPartition)))

(deftest partition-lag-end-minus-committed
  (is (= 0 (lag/partition-lag 10 10)))
  (is (= 7 (lag/partition-lag 10 3)))
  (is (= 10 (lag/partition-lag 10 nil)))
  (is (= 0 (lag/partition-lag 0 nil)))
  (is (= 0 (lag/partition-lag 3 10))))

(deftest lags-for-assignment-pairs-end-and-committed
  (let [tp-auth [:auth 0]
        tp-clear [:clear 0]
        rows (lag/lags-for-assignment
              {tp-auth 20 tp-clear 5}
              {tp-auth 12 tp-clear nil})]
    (is (= 8 (get rows tp-auth)))
    (is (= 5 (get rows tp-clear)))))

(deftest java-committed-map-reads-offsets
  (let [tp (TopicPartition. "ledger.auth.requested" 0)
        om (OffsetAndMetadata. 12)]
    (is (= {tp 12} (lag/java-committed->offset-map {tp om} [tp]))))
  (let [tp (TopicPartition. "ledger.auth.requested" 1)]
    (is (= {tp nil} (lag/java-committed->offset-map {} [tp])))))
