(ns ledger.domain.read-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.domain.read :as read]))

(deftest authorized-only
  (let [facts [{:fact-type :authorized :auth-id "a1" :amount 1000 :event-id "e-auth"}]
        tx (read/build-transaction "a1" facts)]
    (is (= "a1" (:auth-id tx)))
    (is (= :authorized (:status tx)))
    (is (= 1000 (:amount tx)))
    (is (= [{:type :authorized :at "e-auth" :amount 1000}] (:timeline tx)))
    (is (nil? (:clear-id tx)))
    (is (nil? (:settlement-id tx)))))

(deftest declined
  (let [facts [{:fact-type :declined :auth-id "a1" :reason :insufficient-limit :event-id "e-d"}]
        tx (read/build-transaction "a1" facts)]
    (is (= :declined (:status tx)))
    (is (= [{:type :declined :at "e-d"}] (:timeline tx)))))

(deftest declined-transaction-has-amount
  (let [facts [{:fact-type :declined :auth-id "a1" :amount 1000 :reason :insufficient-limit :event-id "e-d"}]
        tx (read/build-transaction "a1" facts)]
    (is (= :declined (:status tx)))
    (is (= 1000 (:amount tx)))))

(deftest cleared-chain
  (let [facts [{:fact-type :authorized :auth-id "a1" :amount 1000 :event-id "e-auth"}
               {:fact-type :cleared :auth-id "a1" :clear-id "c1" :amount 1000 :event-id "e-clear"}]
        tx (read/build-transaction "a1" facts)]
    (is (= :cleared (:status tx)))
    (is (= "c1" (:clear-id tx)))
    (is (= [{:type :authorized :at "e-auth" :amount 1000}
            {:type :cleared :at "e-clear" :amount 1000}]
           (:timeline tx)))))

(deftest settled-chain
  (let [facts [{:fact-type :authorized :auth-id "a1" :amount 1000 :event-id "e-auth"}
               {:fact-type :cleared :auth-id "a1" :clear-id "c1" :amount 1000 :event-id "e-clear"}
               {:fact-type :settled :clear-id "c1" :settlement-id "s1" :event-id "e-settle"}]
        tx (read/build-transaction "a1" facts)]
    (is (= :settled (:status tx)))
    (is (= "c1" (:clear-id tx)))
    (is (= "s1" (:settlement-id tx)))
    (is (= :settled (get-in tx [:timeline 2 :type])))))

(deftest expired-releases
  (let [facts [{:fact-type :authorized :auth-id "a1" :amount 500 :event-id "e-auth"}
               {:fact-type :expired :auth-id "a1" :amount 500 :event-id "e-exp"}]
        tx (read/build-transaction "a1" facts)]
    (is (= :expired (:status tx)))
    (is (= 500 (:amount tx)))))

(deftest voided
  (let [facts [{:fact-type :authorized :auth-id "a1" :amount 500 :event-id "e-auth"}
               {:fact-type :voided :auth-id "a1" :amount 500 :event-id "e-void"}]
        tx (read/build-transaction "a1" facts)]
    (is (= :voided (:status tx)))
    (is (= :voided (get-in tx [:timeline 1 :type])))))

(deftest status-precedence-settled-over-cleared
  (let [facts [{:fact-type :authorized :auth-id "a1" :amount 1000 :event-id "e-auth"}
               {:fact-type :cleared :auth-id "a1" :clear-id "c1" :amount 1000 :event-id "e-clear"}
               {:fact-type :settled :clear-id "c1" :settlement-id "s1" :event-id "e-settle"}]
        tx (read/build-transaction "a1" facts)]
    (is (= :settled (:status tx)))))

(deftest status-precedence-cleared-over-expired
  (let [facts [{:fact-type :authorized :auth-id "a1" :amount 1000 :event-id "e-auth"}
               {:fact-type :expired :auth-id "a1" :amount 1000 :event-id "e-exp"}
               {:fact-type :cleared :auth-id "a1" :clear-id "c1" :amount 1000 :event-id "e-clear"}]
        tx (read/build-transaction "a1" facts)]
    (is (= :cleared (:status tx)))))

(deftest no-matching-facts
  (is (nil? (read/build-transaction "a1" []))))
