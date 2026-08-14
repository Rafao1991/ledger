(ns ledger.simulator.auth-publisher-test
  (:require [clojure.data.json :as json]
            [clojure.java.shell :as shell]
            [clojure.test :refer [deftest is testing]]
            [ledger.simulator.auth-publisher :as pub]))

(deftest auth-msg-json-format
  (testing "camelCase Kafka payload round-trips"
    (let [msg {:event-id "e1"
               :account-id "a1"
               :card-id "card-1"
               :amount 100
               :currency "BRL"
               :merchant {:name "Shop"}
               :auth-id "e1"}
          parsed (json/read-str (pub/auth-msg->json msg) :key-fn keyword)]
      (is (= {:eventId "e1"
              :accountId "a1"
              :cardId "card-1"
              :amount 100
              :currency "BRL"
              :merchant {:name "Shop"}
              :authId "e1"}
             parsed)))))

(deftest clear-msg-json-format
  (let [msg {:event-id "e-c1"
             :account-id "a1"
             :card-id "card-1"
             :auth-id "e1"
             :amount 100
             :currency "BRL"
             :clear-id "e-c1"}
        parsed (json/read-str (pub/clear-msg->json msg) :key-fn keyword)]
    (is (= {:eventId "e-c1"
            :accountId "a1"
            :cardId "card-1"
            :authId "e1"
            :amount 100
            :currency "BRL"
            :clearId "e-c1"}
           parsed))))

(deftest settle-msg-json-format
  (let [msg {:event-id "e-s1"
             :account-id "a1"
             :card-id "card-1"
             :clear-id "e-c1"
             :settlement-id "e-s1"}
        parsed (json/read-str (pub/settle-msg->json msg) :key-fn keyword)]
    (is (= {:eventId "e-s1"
            :accountId "a1"
            :cardId "card-1"
            :clearId "e-c1"
            :settlementId "e-s1"}
           parsed))))

(deftest expire-msg-json-format
  (let [msg {:event-id "e-x1"
             :account-id "a1"
             :card-id "card-1"
             :auth-id "e1"}
        parsed (json/read-str (pub/expire-msg->json msg) :key-fn keyword)]
    (is (= {:eventId "e-x1"
            :accountId "a1"
            :cardId "card-1"
            :authId "e1"}
           parsed))))

(deftest statement-close-msg-json-format
  (let [msg {:event-id "sc-1"
             :account-id "a1"
             :occurred-at "2026-08-10T18:00:00Z"
             :producer "simulator"}
        parsed (json/read-str (pub/statement-close-msg->json msg) :key-fn keyword)]
    (is (= {:eventId "sc-1"
            :accountId "a1"
            :occurredAt "2026-08-10T18:00:00Z"
            :producer "simulator"}
           parsed))))

(deftest statement-close-msg-json-includes-optional-statement-id
  (let [msg {:event-id "sc-2"
             :account-id "a1"
             :occurred-at "2026-08-10T18:00:00Z"
             :producer "simulator"
             :statement-id "stmt-1"}
        parsed (json/read-str (pub/statement-close-msg->json msg) :key-fn keyword)]
    (is (= "stmt-1" (:statementId parsed)))))

(deftest parse-mode-routing
  (is (= :full (pub/parse-mode nil)))
  (is (= :full (pub/parse-mode "full")))
  (is (= :auth-only (pub/parse-mode "auth-only")))
  (is (= :expire (pub/parse-mode "EXPIRE")))
  (is (= :statement-close (pub/parse-mode "statement-close")))
  (is (= :load-slo (pub/parse-mode "load-slo")))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"invalid MODE"
                        (pub/parse-mode "bogus"))))

(deftest load-slo-account-specs
  (let [specs (pub/load-slo-account-specs 3 {:credit-limit 5000})]
    (is (= 3 (count specs)))
    (is (= {:account-id "slo-a1" :card-id "card-1" :credit-limit 5000}
           (first specs)))
    (is (= "slo-a3" (:account-id (nth specs 2))))))

(deftest load-slo-total-events
  (is (= 500 (pub/load-slo-total-events 100 5)))
  (is (= 50 (pub/load-slo-total-events 10 5))))

(deftest lifecycle-actions-by-mode
  (is (= [] (pub/lifecycle-actions :auth-only)))
  (is (= [:clear :settle] (pub/lifecycle-actions :full)))
  (is (= [:expire] (pub/lifecycle-actions :expire))))

(deftest skip-seed-defaults-per-mode
  (testing "statement-close skips the seed so it cannot wipe the closing period"
    (is (true? (pub/skip-seed? :statement-close nil)))
    (is (true? (pub/skip-seed? :statement-close "true")))
    (is (false? (pub/skip-seed? :statement-close "false"))))
  (testing "publishing modes still seed by default"
    (is (false? (pub/skip-seed? :full nil)))
    (is (false? (pub/skip-seed? :expire "false")))
    (is (true? (pub/skip-seed? :full "true")))))

(deftest seed-body-shape
  (is (= {:customer_id "sim-a1"
          :account_id "a1"
          :billing_day 5
          :cards [{:card_id "card-1"
                   :credit_limit 3000
                   :last4 "4242"
                   :token "sim-token"}]}
         (pub/seed-body {:account-id "a1" :card-id "card-1" :credit-limit 3000}))))

(deftest kafka-record-key-is-account-id
  (is (= "slo-a1" (pub/kafka-record-key {:account-id "slo-a1" :event-id "e1"}))))

(deftest parse-lag-range-falls-back
  (is (= [0.05 0.40] (pub/parse-lag-range nil nil 0.05 0.40)))
  (is (= [0.05 0.40] (pub/parse-lag-range "0.9" "0.1" 0.05 0.40)))
  (is (= [0.1 0.2] (pub/parse-lag-range "0.1" "0.2" 0.05 0.40))))

(deftest parse-lag-range-allows-zero-min
  (is (= [0.0 0.4] (pub/parse-lag-range "0" "0.4" 0.05 0.40))))

(deftest load-slo-positive-counts
  (is (= 100 (pub/positive-long nil 100)))
  (is (= 100 (pub/positive-long "0" 100)))
  (is (= 3 (pub/positive-long "3" 100))))

(deftest seed-parallelism-defaults
  (is (= 8 (pub/seed-parallelism nil)))
  (is (= 8 (pub/seed-parallelism "")))
  (is (= 8 (pub/seed-parallelism "0")))
  (is (= 8 (pub/seed-parallelism "nope")))
  (is (= 3 (pub/seed-parallelism "3"))))

(deftest seed-parallelism-one-still-seeds-all-accounts
  (let [seeded (atom [])
        stop (ex-info "stop-after-seed" {})]
    (with-redefs [pub/seed-parallelism (constantly 1)
                  pub/post-seed! (fn [spec]
                                   (swap! seeded conj spec)
                                   true)
                  pub/make-producer (fn [_]
                                      (throw stop))]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"stop-after-seed"
                            (pub/run-load-slo-publisher!
                             :accounts 3
                             :events-per-account 1
                             :kafka-bootstrap "fake:9092")))
      (is (= 3 (count @seeded)))
      (is (= #{"slo-a1" "slo-a2" "slo-a3"}
             (set (map :account-id @seeded)))))))

(deftest plan-load-slo-cycles-causal-and-repeatable
  (let [specs [{:account-id "slo-a1" :card-id "card-1"}
               {:account-id "slo-a2" :card-id "card-2"}]
        opts {:amount 100 :currency "BRL" :merchant-name "Shop"
              :clear-lag-min 0.05 :clear-lag-max 0.40
              :settle-lag-min 0.05 :settle-lag-max 0.40}
        a (pub/plan-load-slo-cycles specs 2 (java.util.Random. 42) opts)
        b (pub/plan-load-slo-cycles specs 2 (java.util.Random. 42) opts)]
    (is (= 4 (count a)))
    (is (every? #(< (:auth-at %) (:clear-at %) (:settle-at %)) a))
    (is (= (map (juxt :account-id :n :auth-at :clear-at :settle-at) a)
           (map (juxt :account-id :n :auth-at :clear-at :settle-at) b)))
    (is (= 4 (count (set (map :auth-id a)))))))

(deftest timeline-load-slo-events-repeatable-with-seed
  (let [specs [{:account-id "slo-a1" :card-id "card-1"}
               {:account-id "slo-a2" :card-id "card-2"}]
        opts {:amount 100 :currency "BRL" :merchant-name "Shop"
              :clear-lag-min 0.05 :clear-lag-max 0.40
              :settle-lag-min 0.05 :settle-lag-max 0.40}
        cycles-a (pub/plan-load-slo-cycles specs 2 (java.util.Random. 42) opts)
        cycles-b (pub/plan-load-slo-cycles specs 2 (java.util.Random. 42) opts)
        events-a (pub/timeline-load-slo-events cycles-a)
        events-b (pub/timeline-load-slo-events cycles-b)]
    (is (= (map (juxt :auth-at :clear-at :settle-at) cycles-a)
           (map (juxt :auth-at :clear-at :settle-at) cycles-b)))
    (is (= (map :kind events-a) (map :kind events-b)))
    (is (= (map :t events-a) (map :t events-b)))))

(deftest timeline-mixes-topics-and-keeps-per-cycle-order
  (let [specs [{:account-id "slo-a1" :card-id "card-1"}
               {:account-id "slo-a2" :card-id "card-2"}
               {:account-id "slo-a3" :card-id "card-3"}]
        cycles (pub/plan-load-slo-cycles specs 2 (java.util.Random. 7)
                                         {:amount 100 :currency "BRL" :merchant-name "Shop"
                                          :clear-lag-min 0.05 :clear-lag-max 0.40
                                          :settle-lag-min 0.05 :settle-lag-max 0.40})
        events (pub/timeline-load-slo-events cycles)
        kinds (map :kind events)]
    (is (= (* 3 2 3) (count events)))
    (is (not= (concat (repeat 6 :auth) (repeat 6 :clear) (repeat 6 :settle))
              kinds))
    (doseq [c cycles]
      (let [idx (fn [k]
                  (->> events
                       (keep-indexed (fn [i e]
                                       (when (and (= k (:kind e))
                                                  (= c (:cycle e)))
                                         i)))
                       first))]
        (is (< (idx :auth) (idx :clear) (idx :settle)))))))

(deftest publish-timeline-sends-one-record-per-event
  (let [sent (atom [])
        producer (proxy [java.lang.Object] []
                   (flush [] nil))
        specs [{:account-id "slo-a1" :card-id "card-1"}]
        cycles (pub/plan-load-slo-cycles specs 1 (java.util.Random. 3)
                                         {:amount 50 :currency "BRL" :merchant-name "Shop"
                                          :clear-lag-min 0.05 :clear-lag-max 0.40
                                          :settle-lag-min 0.05 :settle-lag-max 0.40})
        events (pub/timeline-load-slo-events cycles)]
    (with-redefs [pub/publish-auth! (fn [_p _t msg]
                                      (swap! sent conj [:auth (:auth-id msg) (:account-id msg)]))
                  pub/publish-clear! (fn [_p msg]
                                       (swap! sent conj [:clear (:clear-id msg) (:account-id msg)]))
                  pub/publish-settle! (fn [_p msg]
                                        (swap! sent conj [:settle (:settlement-id msg) (:account-id msg)]))
                  pub/flush-producer! (fn [_] nil)]
      (pub/publish-load-slo-timeline! producer events nil)
      (is (= 3 (count @sent)))
      (is (= [:auth :clear :settle] (map first (sort-by (fn [[k]] ({:auth 0 :clear 1 :settle 2} k)) @sent))))
      (is (every? #(= "slo-a1" (nth % 2)) @sent)))))

(deftest publish-timeline-send-order-matches-events
  (let [sent (atom [])
        producer (proxy [java.lang.Object] []
                   (flush [] nil))
        specs [{:account-id "slo-a1" :card-id "card-1"}
               {:account-id "slo-a2" :card-id "card-2"}]
        cycles (pub/plan-load-slo-cycles specs 1 (java.util.Random. 1)
                                         {:amount 100 :currency "BRL" :merchant-name "Shop"
                                          :clear-lag-min 0.05 :clear-lag-max 0.40
                                          :settle-lag-min 0.05 :settle-lag-max 0.40})
        events (pub/timeline-load-slo-events cycles)]
    (with-redefs [pub/publish-auth! (fn [_ _ msg]
                                      (swap! sent conj {:topic pub/topic :kind :auth :id (:account-id msg)}))
                  pub/publish-clear! (fn [_ msg]
                                       (swap! sent conj {:topic pub/topic-clear :kind :clear :id (:account-id msg)}))
                  pub/publish-settle! (fn [_ msg]
                                        (swap! sent conj {:topic pub/topic-settle :kind :settle :id (:account-id msg)}))
                  pub/flush-producer! (fn [_] nil)]
      (pub/publish-load-slo-timeline! producer events nil)
      (is (= 6 (count @sent)))
      (is (= (map :kind events) (map :kind @sent)))
      (is (every? #(contains? #{"slo-a1" "slo-a2"} (:id %)) @sent)))))

(deftest log-every-defaults
  (is (= 1000 (pub/log-every nil :load-slo)))
  (is (= 1 (pub/log-every nil :full)))
  (is (= 1000 (pub/log-every "0" :load-slo)))
  (is (= 1 (pub/log-every "nope" :full)))
  (is (= 5 (pub/log-every "5" :full)))
  (is (= 5 (pub/log-every "5" :load-slo))))

(deftest publish-timeline-samples-stdout
  (let [producer (proxy [java.lang.Object] []
                   (flush [] nil))
        specs [{:account-id "slo-a1" :card-id "card-1"}]
        cycles (pub/plan-load-slo-cycles specs 1 (java.util.Random. 3)
                                         {:amount 50 :currency "BRL" :merchant-name "Shop"
                                          :clear-lag-min 0.05 :clear-lag-max 0.40
                                          :settle-lag-min 0.05 :settle-lag-max 0.40})
        events (pub/timeline-load-slo-events cycles)]
    (with-redefs [pub/publish-auth! (fn [_p _t _msg] nil)
                  pub/publish-clear! (fn [_p _msg] nil)
                  pub/publish-settle! (fn [_p _msg] nil)
                  pub/flush-producer! (fn [_] nil)]
      (let [out (with-out-str
                  (pub/publish-load-slo-timeline! producer events nil 2))]
        (is (= 1 (count (re-seq #"Published " out))))))))

(deftest post-seed-does-not-spawn-node
  (let [calls (atom [])]
    (with-redefs [ledger.simulator.core-client/seed!
                  (fn [body opts]
                    (swap! calls conj {:body body :opts opts})
                    true)
                  shell/sh
                  (fn [& _] (throw (ex-info "must not spawn node" {})))]
      (is (true? (pub/post-seed! {:account-id "a1" :card-id "card-1" :credit-limit 3000})))
      (is (= 1 (count @calls)))
      (is (= "a1" (:account_id (:body (first @calls))))))))
