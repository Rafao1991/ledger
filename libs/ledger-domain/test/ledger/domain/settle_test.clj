(ns ledger.domain.settle-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.domain.settle :as settle]))

(defn base [overrides]
  (merge {:event-id "e-s1" :settlement-id nil :clear-id "c1"
          :account-id "acc" :card-id "card" :prior-event-result nil
          :already-settled? false
          :clear-fact {:fact-type :cleared :auth-id "a1" :clear-id "c1"
                       :amount 1000 :event-id "e-c1"}}
         overrides))

(deftest settles-cleared-fact
  (let [r (settle/decide-settle (base {}))]
    (is (= :settled (:outcome r)))
    (is (= "c1" (:clear-id r)))
    (is (= "e-s1" (:settlement-id r)))
    (is (= [{:fact-type :settled :clear-id "c1" :settlement-id "e-s1" :event-id "e-s1"}]
           (:facts-to-append r)))
    (is (= [] (:auth-patches r)))
    (is (= {:held-delta 0 :open-balance-delta 0} (:card-projection-patch r)))))

(deftest uses-explicit-settlement-id
  (let [r (settle/decide-settle (base {:settlement-id "s-explicit"}))]
    (is (= "s-explicit" (:settlement-id r)))
    (is (= "s-explicit" (:settlement-id (first (:facts-to-append r)))))))

(deftest rejects-missing-clear
  (let [r (settle/decide-settle (base {:clear-fact nil}))]
    (is (= :rejected (:outcome r)))
    (is (= :clear-not-found (:reason r)))
    (is (= "c1" (:clear-id r)))))

(deftest rejects-stored-clear-reject
  (let [r (settle/decide-settle (base {:clear-fact nil
                                       :clear-event {:outcome :rejected :reason :amount-mismatch}}))]
    (is (= :rejected (:outcome r)))
    (is (= :clear-rejected (:reason r)))
    (is (= "c1" (:clear-id r)))))

(deftest rejects-already-settled
  (let [r (settle/decide-settle (base {:already-settled? true}))]
    (is (= :rejected (:outcome r)))
    (is (= :already-settled (:reason r)))
    (is (= "c1" (:clear-id r)))))

(deftest idempotent-replay
  (let [prior {:outcome :settled :clear-id "c1" :settlement-id "e-s1"}]
    (is (= prior (settle/decide-settle (base {:prior-event-result prior}))))))
