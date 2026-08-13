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
