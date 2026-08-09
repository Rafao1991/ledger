(ns ledger.simulator.auth-publisher-test
  (:require [clojure.data.json :as json]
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

(deftest seed-body-shape
  (is (= {:customer_id "sim-a1"
          :account_id "a1"
          :billing_day 5
          :cards [{:card_id "card-1"
                   :credit_limit 3000
                   :last4 "4242"
                   :token "sim-token"}]}
         (pub/seed-body {:account-id "a1" :card-id "card-1" :credit-limit 3000}))))
