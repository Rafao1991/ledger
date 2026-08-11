(ns ledger.domain.payment-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.domain.payment :as sut]))

(deftest decide-payment-happy
  (let [r (sut/decide-payment
           {:event-id "p1" :account-id "a1" :card-id "c1" :amount 100
            :currency "BRL" :prior-event-result nil
            :card {:card-id "c1" :account-id "a1" :open-balance 500}})]
    (is (= :paid (:outcome r)))
    (is (= -100 (get-in r [:card-projection-patch :open-balance-delta])))
    (is (= :payment (get-in r [:facts-to-append 0 :fact-type])))))

(deftest decide-payment-rejects
  (is (= :invalid-amount
         (:reason (sut/decide-payment
                   {:event-id "p1" :amount 0 :card {:open-balance 100}
                    :prior-event-result nil}))))
  (is (= :insufficient-open-balance
         (:reason (sut/decide-payment
                   {:event-id "p1" :amount 200 :card {:open-balance 100}
                    :prior-event-result nil}))))
  (is (= :card-not-found
         (:reason (sut/decide-payment
                   {:event-id "p1" :amount 10 :card nil
                    :prior-event-result nil})))))

(deftest decide-payment-idempotent
  (let [prior {:outcome :paid :event-id "p1"}]
    (is (= prior
           (sut/decide-payment {:event-id "p1" :prior-event-result prior
                                :amount 10 :card {:open-balance 100}})))))
