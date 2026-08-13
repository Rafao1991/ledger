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

(deftest process-record-does-not-zero-lag-gauge
  (let [tel-store (atom-store/create)
        record (ConsumerRecord. "ledger.auth.requested" 0 42 "key"
                                "{\"eventId\":\"e1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"amount\":1000,\"currency\":\"BRL\"}")]
    (try
      (tel/set-current! tel-store)
      (with-redefs [svc/apply-auth! (fn [_ _] {:outcome :authorized})]
        (is (true? (c/process-record! {:store :fake} record)))
        (is (empty? (atom-store/gauges tel-store))))
      (finally
        (tel/reset-current!)))))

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
          (is (= "ledger_worker_process_duration_seconds" (:name duration)))
          (is (= {:topic "ledger.auth.requested"} (:attrs duration)))
          (is (not (contains? (:attrs duration) :account_id)))
          (is (not (contains? (:attrs duration) :messaging.destination)))))
      (finally
        (tel/reset-current!)))))

(deftest retryable-rejection-is-auth-or-clear-not-found
  (is (true? (c/retryable-rejection? {:outcome :rejected :reason :auth-not-found})))
  (is (true? (c/retryable-rejection? {:outcome :rejected :reason :clear-not-found})))
  (is (false? (c/retryable-rejection? {:outcome :rejected :reason :amount-mismatch})))
  (is (false? (c/retryable-rejection? {:outcome :cleared})))
  (is (false? (c/retryable-rejection? {:outcome :authorized}))))

(deftest process-record-does-not-commit-retryable-rejected
  (let [record (ConsumerRecord. "ledger.clear.requested" 0 1 "a1"
                                "{\"eventId\":\"e-c1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"authId\":\"e1\",\"amount\":1000,\"currency\":\"BRL\"}")]
    (with-redefs [svc/apply-clear! (fn [_ _] {:outcome :rejected :reason :auth-not-found})]
      (is (false? (c/process-record! {:store :fake} record))))))

(deftest process-record-commits-terminal-rejected
  (let [record (ConsumerRecord. "ledger.clear.requested" 0 1 "a1"
                                "{\"eventId\":\"e-c1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"authId\":\"e1\",\"amount\":1000,\"currency\":\"BRL\"}")]
    (with-redefs [svc/apply-clear! (fn [_ _] {:outcome :rejected :reason :amount-mismatch})]
      (is (true? (c/process-record! {:store :fake} record))))))

(deftest process-record-retryable-increments-counter
  (let [tel-store (atom-store/create)
        record (ConsumerRecord. "ledger.clear.requested" 0 1 "a1"
                                "{\"eventId\":\"e-c1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"authId\":\"e1\",\"amount\":1000,\"currency\":\"BRL\"}")]
    (try
      (tel/set-current! tel-store)
      (with-redefs [svc/apply-clear! (fn [_ _] {:outcome :rejected :reason :auth-not-found})]
        (c/process-record! {:store :fake} record)
        (is (= 1 (get-in (atom-store/counters tel-store)
                         ["ledger_worker_retries_total" {:reason "auth-not-found"}]))))
      (finally
        (tel/reset-current!)))))

(deftest record-seek-args-use-record-offset
  (let [r (ConsumerRecord. "ledger.settle.requested" 0 1 "a1" "{}")
        [tp offset] (c/record->seek-args r)]
    (is (= "ledger.settle.requested" (.topic tp)))
    (is (= 0 (.partition tp)))
    (is (= 1 offset))))

(deftest process-assigned-batch-seeks-failed-partition-only
  (let [committed (atom [])
        sought (atom [])
        r0-ok (ConsumerRecord. "ledger.auth.requested" 0 0 "a1" "{}")
        r0-fail (ConsumerRecord. "ledger.auth.requested" 0 1 "a1" "{}")
        r1-ok (ConsumerRecord. "ledger.auth.requested" 1 0 "a2" "{}")
        process-fn (fn [r]
                     (not (and (zero? (.partition r)) (= 1 (.offset r)))))
        sought? (c/process-assigned-batch!
                 process-fn
                 #(swap! committed conj %)
                 #(swap! sought conj %)
                 [r0-ok r0-fail r1-ok])]
    (is (true? sought?))
    (is (= #{[0 0] [1 0]}
           (set (map (fn [r] [(.partition r) (.offset r)]) @committed))))
    (is (= [[0 1]]
           (map (fn [r] [(.partition r) (.offset r)]) @sought)))))

(deftest process-assigned-batch-no-seek-when-all-ok
  (let [sought (atom [])
        r (ConsumerRecord. "ledger.auth.requested" 0 0 "a1" "{}")]
    (is (false? (c/process-assigned-batch!
                 (constantly true)
                 (fn [_])
                 #(swap! sought conj %)
                 [r])))
    (is (= [] @sought))))

(deftest process-assigned-batch-continues-other-partitions
  (let [committed (atom [])
        r0-ok (ConsumerRecord. "ledger.auth.requested" 0 0 "a1" "{}")
        r0-fail (ConsumerRecord. "ledger.auth.requested" 0 1 "a1" "{}")
        r1-ok (ConsumerRecord. "ledger.auth.requested" 1 0 "a2" "{}")
        process-fn (fn [r]
                     (not (and (zero? (.partition r)) (= 1 (.offset r)))))]
    (c/process-assigned-batch! process-fn #(swap! committed conj %) [r0-ok r0-fail r1-ok])
    (is (= #{[0 0] [1 0]}
           (set (map (fn [r] [(.partition r) (.offset r)]) @committed))))))

(deftest process-batch-stops-at-first-failure
  (let [committed (atom [])
        records [:r1 :r2 :r3]
        process-fn (fn [r]
                     (case r
                       :r1 true
                       :r2 false
                       :r3 true))
        commit-fn #(swap! committed conj %)
        failed (c/process-batch! process-fn commit-fn records)]
    (is (= [:r1] @committed))
    (is (= :r2 failed))))

(deftest process-batch-nil-when-all-ok
  (let [committed (atom [])]
    (is (nil? (c/process-batch! (constantly true)
                                #(swap! committed conj %)
                                [:a :b])))
    (is (= [:a :b] @committed))))

(deftest retry-backoff-ms-defaults-to-50
  (is (= 50 (c/retry-backoff-ms nil)))
  (is (= 50 (c/retry-backoff-ms "")))
  (is (= 50 (c/retry-backoff-ms "0")))
  (is (= 50 (c/retry-backoff-ms "nope")))
  (is (= 100 (c/retry-backoff-ms "100"))))

(deftest worker-thread-count-defaults-to-four
  (is (= 4 (c/worker-thread-count nil)))
  (is (= 4 (c/worker-thread-count "0")))
  (is (= 2 (c/worker-thread-count "2"))))

(deftest assigned-topic-partitions-are-co-partitioned
  (let [tps (c/assigned-topic-partitions 2 ["ledger.auth.requested" "ledger.clear.requested"])]
    (is (= 2 (count tps)))
    (is (every? #(= 2 (.partition %)) tps))
    (is (= #{"ledger.auth.requested" "ledger.clear.requested"}
           (set (map #(.topic %) tps))))))

(deftest assert-broker-reachable-fails-loudly-when-down
  (let [ex (try
             (c/assert-broker-reachable! "127.0.0.1:1" 500)
             nil
             (catch Exception e e))]
    (is (some? ex))
    (is (re-find #"Kafka broker unreachable" (ex-message ex)))
    (is (= "127.0.0.1:1" (:kafka-bootstrap (ex-data ex))))))
