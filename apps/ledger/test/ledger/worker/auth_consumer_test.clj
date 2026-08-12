(ns ledger.worker.auth-consumer-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.core.service :as svc]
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

(deftest apply-auth-outcome-accepts-business-outcomes
  (is (c/apply-auth-outcome? {:outcome :authorized :auth-id "e1"}))
  (is (c/apply-auth-outcome? {:outcome :declined :auth-id "e1" :reason :limit}))
  (is (not (c/apply-auth-outcome? {:outcome :unknown})))
  (is (not (c/apply-auth-outcome? nil))))

(deftest lifecycle-outcome-accepts-business-outcomes
  (is (c/lifecycle-outcome? {:outcome :cleared :clear-id "e-c1"}))
  (is (c/lifecycle-outcome? {:outcome :settled :settlement-id "e-s1"}))
  (is (c/lifecycle-outcome? {:outcome :expired :auth-id "a1"}))
  (is (c/lifecycle-outcome? {:outcome :rejected :reason :auth-not-open}))
  (is (c/lifecycle-outcome? {:outcome :closed :statement {:statement-id "stmt-1"}}))
  (is (not (c/lifecycle-outcome? {:outcome :authorized})))
  (is (not (c/lifecycle-outcome? nil))))

(deftest process-record-calls-service-and-succeeds-on-authorized
  (let [calls (atom [])
        service {:store :fake}
        record (ConsumerRecord. "ledger.auth.requested" 0 42 "key"
                                "{\"eventId\":\"e1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"amount\":1000,\"currency\":\"BRL\",\"authId\":\"e1\"}")]
    (with-redefs [svc/apply-auth!
                  (fn [svc domain]
                    (swap! calls conj {:svc svc :domain domain})
                    {:outcome :authorized :auth-id "e1"})]
      (is (true? (c/process-record! service record)))
      (is (= 1 (count @calls)))
      (is (= "e1" (get-in @calls [0 :domain :event-id])))
      (is (= service (get-in @calls [0 :svc]))))))

(deftest process-record-no-commit-signal-on-service-throw
  (let [service {:store :fake}
        record (ConsumerRecord. "ledger.auth.requested" 0 42 "key"
                                "{\"eventId\":\"e1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"amount\":1000,\"currency\":\"BRL\"}")]
    (with-redefs [svc/apply-auth! (fn [_ _] (throw (ex-info "boom" {})))]
      (is (false? (c/process-record! service record))))))

(deftest process-record-declines-on-poison-parse
  (let [record (ConsumerRecord. "ledger.auth.requested" 0 42 "key" "not-json{{{")]
    (is (false? (c/process-record! {:store :fake} record)))))

(deftest process-record-emits-telemetry
  (let [tel-store (atom-store/create)
        service {:store :fake}
        record (ConsumerRecord. "ledger.auth.requested" 0 42 "key"
                                "{\"eventId\":\"e1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"amount\":1000,\"currency\":\"BRL\"}")]
    (try
      (tel/set-current! tel-store)
      (with-redefs [svc/apply-auth! (fn [_ _] {:outcome :authorized})]
        (is (true? (c/process-record! service record)))
        (let [span (first (atom-store/spans tel-store))
              duration (first (atom-store/durations tel-store))]
          (is (= "ledger.worker.process" (:name span)))
          (is (= "ledger.auth.requested" (:messaging.destination (:start-attrs span))))
          (is (= "success" (:outcome (:end-attrs span))))
          (is (= "ledger_worker_process_duration_seconds" (:name duration)))))
      (finally
        (tel/reset-current!)))))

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

(deftest assert-broker-reachable-fails-loudly-when-down
  (let [ex (try
             (c/assert-broker-reachable! "127.0.0.1:1" 500)
             nil
             (catch Exception e e))]
    (is (some? ex))
    (is (re-find #"Kafka broker unreachable" (ex-message ex)))
    (is (= "127.0.0.1:1" (:kafka-bootstrap (ex-data ex))))))
