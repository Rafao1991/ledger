(ns ledger.worker.auth-consumer-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.core.service :as svc]
            [ledger.store.memory :as mem]
            [ledger.store.protocol :as store]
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
      (is (= :transient (c/process-record! service record))))))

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
  (is (false? (c/retryable-rejection? {:outcome :rejected :reason :auth-not-open})))
  (is (false? (c/retryable-rejection? {:outcome :rejected :reason :clear-rejected})))
  (is (false? (c/retryable-rejection? {:outcome :cleared})))
  (is (false? (c/retryable-rejection? {:outcome :authorized}))))

(deftest success-outcome-commits-terminal-clear-rejected
  (is (true? (c/success-outcome? "ledger.settle.requested"
                                 {:outcome :rejected :reason :clear-rejected})))
  (is (false? (c/success-outcome? "ledger.settle.requested"
                                  {:outcome :rejected :reason :clear-not-found}))))

(deftest process-record-does-not-commit-retryable-rejected
  (let [record (ConsumerRecord. "ledger.clear.requested" 0 1 "a1"
                                "{\"eventId\":\"e-c1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"authId\":\"e1\",\"amount\":1000,\"currency\":\"BRL\"}")]
    (with-redefs [svc/apply-clear! (fn [_ _] {:outcome :rejected :reason :auth-not-found})]
      (is (= :retryable (c/process-record! {:store :fake} record))))))

(deftest process-record-commits-terminal-rejected
  (let [record (ConsumerRecord. "ledger.clear.requested" 0 1 "a1"
                                "{\"eventId\":\"e-c1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"authId\":\"e1\",\"amount\":1000,\"currency\":\"BRL\"}")]
    (with-redefs [svc/apply-clear! (fn [_ _] {:outcome :rejected :reason :amount-mismatch})]
      (is (true? (c/process-record! {:store :fake} record))))))

(deftest process-record-blank-clear-event-id-is-not-success
  (let [store (mem/create-store)
        service (svc/create-service store)
        _ (svc/seed! service {:customer-id "c1" :account-id "a1" :billing-day 5
                              :cards [{:card-id "card-1" :credit-limit 3000 :last4 "1" :token "t"}]})
        record (ConsumerRecord. "ledger.clear.requested" 0 1 "a1"
                                "{\"eventId\":\"\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"authId\":\"e1\",\"amount\":1000,\"currency\":\"BRL\"}")]
    (is (not (true? (c/process-record! service record))))
    (is (nil? (store/lookup-event store "")))))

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

(deftest process-assigned-batch-clear-before-settle-same-poll
  (let [order (atom [])
        clear (ConsumerRecord. "ledger.clear.requested" 0 0 "a1" "{}")
        settle (ConsumerRecord. "ledger.settle.requested" 0 0 "a1" "{}")
        process-fn (fn [r]
                     (swap! order conj (.topic r))
                     true)]
    (c/process-assigned-batch! process-fn (fn [_]) [settle clear])
    (is (= ["ledger.clear.requested" "ledger.settle.requested"] @order))))

(deftest collect-commit-keeps-last-success-offset-plus-one
  (let [acc (atom {})
        r0 (ConsumerRecord. "ledger.auth.requested" 0 3 "a1" "{}")
        commit-fn (c/collect-commit-fn acc)]
    (commit-fn r0)
    (let [[tp om] (first @acc)]
      (is (= 0 (.partition tp)))
      (is (= 4 (.offset om))))))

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

(deftest process-batch-stops-on-retryable-keyword
  (let [committed (atom [])
        failed (c/process-batch! (fn [r] (if (= r :r1) true :retryable))
                                 #(swap! committed conj %)
                                 [:r1 :r2])]
    (is (= [:r1] @committed))
    (is (= :r2 failed))))

(deftest poison-seeks-defaults-to-20
  (is (= 20 (c/poison-seeks nil)))
  (is (= 20 (c/poison-seeks "")))
  (is (= 20 (c/poison-seeks "0")))
  (is (= 20 (c/poison-seeks "nope")))
  (is (= 2 (c/poison-seeks "2"))))

(deftest poison-tick-skips-after-n-same-offset
  (let [k ["ledger.auth.requested" 0]
        n (c/poison-seeks "2")]
    (is (= 2 n))
    (let [[s1 skip1] (c/poison-tick {} k 7 false n)
          [s2 skip2] (c/poison-tick s1 k 7 false n)]
      (is (false? skip1))
      (is (true? skip2)))))

(deftest poison-tick-ignores-retryable
  (let [k ["t" 0]
        [s1 _] (c/poison-tick {} k 1 false 20)
        [s2 skip] (c/poison-tick s1 k 1 true 20)]
    (is (false? skip))
    (is (= 1 (get-in s2 [k :count])))))

(deftest wrap-process-fn-skips-poison-after-n-and-counts
  (let [tel-store (atom-store/create)
        poison (volatile! {})
        r (ConsumerRecord. "ledger.auth.requested" 0 7 "k" "{}")
        wrapped (c/wrap-process-fn (constantly false) poison 2)]
    (try
      (tel/set-current! tel-store)
      (is (false? (wrapped r)))
      (is (true? (wrapped r)))
      (is (= 1 (get-in (atom-store/counters tel-store)
                       ["ledger_worker_poison_total" {:topic "ledger.auth.requested"}])))
      (finally
        (tel/reset-current!)))))

(deftest wrap-process-fn-retryable-does-not-count-or-skip
  (let [poison (volatile! {})
        r (ConsumerRecord. "ledger.clear.requested" 0 1 "k" "{}")
        wrapped (c/wrap-process-fn (constantly :retryable) poison 2)]
    (is (= :retryable (wrapped r)))
    (is (= :retryable (wrapped r)))
    (is (nil? (get-in @poison [["ledger.clear.requested" 0] :count])))))

(deftest wrap-process-fn-transient-does-not-count-or-skip
  (let [poison (volatile! {})
        r (ConsumerRecord. "ledger.auth.requested" 0 7 "k" "{}")
        wrapped (c/wrap-process-fn (constantly :transient) poison 2)]
    (is (= :transient (wrapped r)))
    (is (= :transient (wrapped r)))
    (dotimes [_ 20] (wrapped r))
    (is (nil? (get-in @poison [["ledger.auth.requested" 0] :count])))))

(deftest wrap-process-fn-apply-throw-never-poison-skips
  (let [poison (volatile! {})
        r (ConsumerRecord. "ledger.auth.requested" 0 42 "k"
                           "{\"eventId\":\"e1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"amount\":1000,\"currency\":\"BRL\"}")
        wrapped (c/wrap-process-fn #(c/process-record! {:store :fake} %) poison 20)]
    (with-redefs [svc/apply-auth! (fn [_ _] (throw (ex-info "boom" {})))]
      (dotimes [_ 20]
        (is (= :transient (wrapped r))))
      (is (nil? (get-in @poison [["ledger.auth.requested" 0] :count]))))))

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

(deftest log-every-defaults
  (is (= 1000 (c/log-every nil)))
  (is (= 1000 (c/log-every "0")))
  (is (= 1 (c/log-every "1")))
  (is (= 1000 (c/log-every "nope"))))

(def ^:private auth-json
  "{\"eventId\":\"e1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"amount\":1000,\"currency\":\"BRL\"}")

(deftest process-record-samples-ok-path-by-offset
  (with-redefs [svc/apply-auth! (fn [_ _] {:outcome :authorized :auth-id "e1"})
                c/log-every (constantly 2)]
    (let [out0 (with-out-str
                 (c/process-record! {:store :fake}
                                    (ConsumerRecord. "ledger.auth.requested" 0 0 "key" auth-json)))
          out1 (with-out-str
                 (c/process-record! {:store :fake}
                                    (ConsumerRecord. "ledger.auth.requested" 0 1 "key" auth-json)))]
      (is (not (re-find #" ok " out0)))
      (is (re-find #" ok " out1)))))

(deftest process-record-samples-retryable-by-offset
  (with-redefs [svc/apply-clear! (fn [_ _] {:outcome :rejected :reason :auth-not-found})
                c/log-every (constantly 2)]
    (let [json "{\"eventId\":\"e-c1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"authId\":\"e1\",\"amount\":1000,\"currency\":\"BRL\"}"
          out0 (with-out-str
                 (c/process-record! {:store :fake}
                                    (ConsumerRecord. "ledger.clear.requested" 0 0 "a1" json)))
          out1 (with-out-str
                 (c/process-record! {:store :fake}
                                    (ConsumerRecord. "ledger.clear.requested" 0 1 "a1" json)))]
      (is (not (re-find #"retryable" out0)))
      (is (re-find #"retryable" out1)))))

(deftest process-record-retryable-always-increments-when-sampled-off
  (let [tel-store (atom-store/create)]
    (try
      (tel/set-current! tel-store)
      (with-redefs [svc/apply-clear! (fn [_ _] {:outcome :rejected :reason :auth-not-found})
                    c/log-every (constantly 1000)]
        (c/process-record! {:store :fake}
                           (ConsumerRecord. "ledger.clear.requested" 0 0 "a1"
                                            "{\"eventId\":\"e-c1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"authId\":\"e1\",\"amount\":1000,\"currency\":\"BRL\"}"))
        (is (= 1 (get-in (atom-store/counters tel-store)
                         ["ledger_worker_retries_total" {:reason "auth-not-found"}]))))
      (finally
        (tel/reset-current!)))))

(deftest process-record-always-prints-error
  (with-redefs [svc/apply-auth! (fn [_ _] (throw (ex-info "boom" {})))
                c/log-every (constantly 1000)]
    (let [out (with-out-str
                (c/process-record! {:store :fake}
                                   (ConsumerRecord. "ledger.auth.requested" 0 0 "key" auth-json)))]
      (is (re-find #"Process error" out)))))

(deftest wrap-process-fn-always-prints-poison
  (let [tel-store (atom-store/create)
        poison (volatile! {})
        r (ConsumerRecord. "ledger.auth.requested" 0 7 "k" "{}")
        wrapped (c/wrap-process-fn (constantly false) poison 2)]
    (try
      (tel/set-current! tel-store)
      (let [out (with-out-str
                  (wrapped r)
                  (wrapped r))]
        (is (re-find #"poison" out)))
      (finally
        (tel/reset-current!)))))
