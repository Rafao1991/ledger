(ns ledger.worker.auth-consumer-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.telemetry :as tel]
            [ledger.telemetry.atom-store :as atom-store]
            [ledger.worker.auth-consumer :as c])
  (:import (org.apache.kafka.clients.consumer ConsumerRecord)))

(deftest parse-auth-message
  (is (= {:event-id "e1" :account-id "a1" :card-id "card-1"
          :amount 1000 :currency "BRL" :merchant {:name "Cafe"} :auth-id "e1"}
         (c/parse-message
          "{\"eventId\":\"e1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"amount\":1000,\"currency\":\"BRL\",\"merchant\":{\"name\":\"Cafe\"},\"authId\":\"e1\"}"))))

(deftest parse-clear-message
  (is (= {:event-id "e-c1" :account-id "a1" :card-id "card-1"
          :auth-id "a1" :amount 1000 :currency "BRL"}
         (c/parse-clear-message
          "{\"eventId\":\"e-c1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"authId\":\"a1\",\"amount\":1000,\"currency\":\"BRL\"}"))))

(deftest parse-settle-message
  (is (= {:event-id "e-s1" :account-id "a1" :card-id "card-1" :clear-id "e-c1"}
         (c/parse-settle-message
          "{\"eventId\":\"e-s1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"clearId\":\"e-c1\"}"))))

(deftest parse-expire-message
  (is (= {:event-id "e-x1" :account-id "a1" :card-id "card-1" :auth-id "a1"}
         (c/parse-expire-message
          "{\"eventId\":\"e-x1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"authId\":\"a1\"}"))))

(deftest parse-statement-close-message
  (is (= {:event-id "e-st1" :account-id "a1"}
         (c/parse-statement-close-message
          "{\"eventId\":\"e-st1\",\"accountId\":\"a1\"}")))
  (is (= {:event-id "e-st2" :account-id "a1" :statement-id "stmt-1"}
         (c/parse-statement-close-message
          "{\"eventId\":\"e-st2\",\"accountId\":\"a1\",\"statementId\":\"stmt-1\"}"))))

(deftest topic-to-path-map
  (is (= "/v1/apply-auth" (get c/topic->path c/topic-auth)))
  (is (= "/v1/apply-clear" (get c/topic->path c/topic-clear)))
  (is (= "/v1/apply-settle" (get c/topic->path c/topic-settle)))
  (is (= "/v1/apply-expire" (get c/topic->path c/topic-expire)))
  (is (= "/v1/close-statement" (get c/topic->path c/topic-statement-close))))

(deftest domain-to-core-body
  (testing "snake_case for Core HTTP auth"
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

(deftest lifecycle-domain-to-core-body
  (is (= {:event_id "e-c1" :account_id "a1" :card_id "card-1"
          :auth_id "a1" :amount 1000 :currency "BRL"}
         (c/clear-domain->core-body
          {:event-id "e-c1" :account-id "a1" :card-id "card-1"
           :auth-id "a1" :amount 1000 :currency "BRL"})))
  (is (= {:event_id "e-s1" :account_id "a1" :card_id "card-1" :clear_id "e-c1"}
         (c/settle-domain->core-body
          {:event-id "e-s1" :account-id "a1" :card-id "card-1" :clear-id "e-c1"})))
  (is (= {:event_id "e-x1" :account_id "a1" :card_id "card-1" :auth_id "a1"}
         (c/expire-domain->core-body
          {:event-id "e-x1" :account-id "a1" :card-id "card-1" :auth-id "a1"})))
  (is (= {:event_id "e-st1" :account_id "a1"}
         (c/statement-close-domain->core-body
          {:event-id "e-st1" :account-id "a1"})))
  (is (= {:event_id "e-st2" :account_id "a1" :statement_id "stmt-1"}
         (c/statement-close-domain->core-body
          {:event-id "e-st2" :account-id "a1" :statement-id "stmt-1"}))))

(deftest apply-auth-response-accepts-business-outcomes
  (is (c/apply-auth-response? 200 {:outcome "authorized" :auth_id "e1"}))
  (is (c/apply-auth-response? 200 {:outcome "declined" :auth_id "e1" :reason "limit"}))
  (is (not (c/apply-auth-response? 500 {:error "boom"})))
  (is (not (c/apply-auth-response? 200 {:outcome "unknown"}))))

(deftest lifecycle-response-accepts-business-outcomes
  (is (c/lifecycle-response? 200 {:outcome "cleared" :clear_id "e-c1"}))
  (is (c/lifecycle-response? 200 {:outcome "settled" :settlement_id "e-s1"}))
  (is (c/lifecycle-response? 200 {:outcome "expired" :auth_id "a1"}))
  (is (c/lifecycle-response? 200 {:outcome "rejected" :reason "auth-not-open"}))
  (is (c/lifecycle-response? 200 {:outcome "closed" :statement {:statement_id "stmt-1"}}))
  (is (not (c/lifecycle-response? 500 {:error "boom"})))
  (is (not (c/lifecycle-response? 200 {:outcome "authorized"}))))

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

(deftest process-record-emits-telemetry
  (let [tel-store (atom-store/create)
        record (ConsumerRecord. "ledger.auth.requested" 0 42 "key"
                                "{\"eventId\":\"e1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"amount\":1000,\"currency\":\"BRL\"}")]
    (try
      (tel/set-current! tel-store)
      (with-redefs [c/post-apply! (fn [_ _ _] {:status 200 :body {:outcome "authorized"}})]
        (is (true? (c/process-record! "http://localhost:9999" record)))
        (let [span (first (atom-store/spans tel-store))
              duration (first (atom-store/durations tel-store))]
          (is (= "ledger.worker.process" (:name span)))
          (is (= "ledger.auth.requested" (:messaging.destination (:start-attrs span))))
          (is (= "success" (:outcome (:end-attrs span))))
          (is (= "ledger_worker_process_duration_seconds" (:name duration)))
          (is (= "ledger.auth.requested" (:topic (:attrs duration))))
          (is (= 0.0 (get-in (atom-store/gauges tel-store)
                              ["ledger_consumer_lag" {:topic "ledger.auth.requested"}])))))
      (finally
        (tel/reset-current!)))))
