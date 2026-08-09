(ns ledger.worker.auth-consumer-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.worker.auth-consumer :as c])
  (:import (org.apache.kafka.clients.consumer ConsumerRecord)))

(deftest parse-auth-message
  (is (= {:event-id "e1" :account-id "a1" :card-id "card-1"
          :amount 1000 :currency "BRL" :merchant {:name "Cafe"} :auth-id "e1"}
         (c/parse-message
          "{\"eventId\":\"e1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"amount\":1000,\"currency\":\"BRL\",\"merchant\":{\"name\":\"Cafe\"},\"authId\":\"e1\"}"))))

(deftest domain-to-core-body
  (testing "snake_case for Core HTTP"
    (is (= {:event_id "e1"
            :account_id "a1"
            :card_id "card-1"
            :amount 1000
            :currency "BRL"
            :merchant_name "Cafe"
            :auth_id "e1"}
           (c/domain->core-body
            {:event-id "e1" :account-id "a1" :card-id "card-1"
             :amount 1000 :currency "BRL" :merchant {:name "Cafe"} :auth-id "e1"})))))

(deftest apply-auth-response-accepts-business-outcomes
  (is (c/apply-auth-response? 200 {:outcome "authorized" :auth_id "e1"}))
  (is (c/apply-auth-response? 200 {:outcome "declined" :auth_id "e1" :reason "limit"}))
  (is (not (c/apply-auth-response? 500 {:error "boom"})))
  (is (not (c/apply-auth-response? 200 {:outcome "unknown"}))))

(deftest process-batch-stops-at-first-failure
  (let [committed (atom [])
        records [:r1 :r2 :r3]
        process-fn (fn [r]
                     (case r
                       :r1 true
                       :r2 false
                       :r3 true))
        commit-fn #(swap! committed conj %)]
    (c/process-batch! process-fn commit-fn records)
    (is (= [:r1] @committed))))

(deftest process-record-declines-on-poison-parse
  (let [record (ConsumerRecord. "ledger.auth.requested" 0 42 "key" "not-json{{{")]
    (is (false? (c/process-record! "http://localhost:9999" record)))))
