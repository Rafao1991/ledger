(ns ledger.domain.statement-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.domain.statement :as sut]))

(defn close-base [overrides]
  (merge {:event-id "close-1" :account-id "a1" :statement-id nil
          :prior-event-result nil :period-facts [] :existing-statement nil}
         overrides))

(deftest close-builds-lines-from-period-facts
  (let [facts [{:fact-type :cleared :card-id "c1" :auth-id "auth1" :clear-id "cl1"
                :amount 1000 :event-id "e-clear"}
               {:fact-type :payment :card-id "c1" :amount 200 :event-id "e-pay"}
               {:fact-type :dispute-credit :card-id "c1" :clear-id "cl1"
                :amount 100 :event-id "e-credit"}]
        r (sut/decide-close-statement (close-base {:period-facts facts}))]
    (is (= :closed (:outcome r)))
    (is (= 3 (count (get-in r [:statement :lines]))))
    (is (= 700 (get-in r [:statement :total-due])))
    (is (= :closed (get-in r [:statement :status])))
    (is (= "close-1" (get-in r [:statement :statement-id])))
    (is (= "a1" (get-in r [:statement :account-id])))
    (is (= :statement-closed (get-in r [:facts-to-append 0 :fact-type])))
    (is (= 0 (get-in r [:card-projection-patch :open-balance-delta])))))

(deftest close-excludes-pending-auth
  (let [facts [{:fact-type :authorized :card-id "c1" :auth-id "auth-pending"
                :amount 500 :status :open :event-id "e-auth"}
               {:fact-type :cleared :card-id "c1" :auth-id "auth1" :clear-id "cl1"
                :amount 300 :event-id "e-clear"}]
        r (sut/decide-close-statement (close-base {:period-facts facts}))]
    (is (= 1 (count (get-in r [:statement :lines]))))
    (is (= 300 (get-in r [:statement :total-due])))
    (is (= :cleared (get-in r [:statement :lines 0 :fact-type])))))

(deftest close-empty-period
  (let [r (sut/decide-close-statement (close-base {}))]
    (is (= :closed (:outcome r)))
    (is (= [] (get-in r [:statement :lines])))
    (is (= 0 (get-in r [:statement :total-due])))))

(deftest close-idempotent-prior
  (let [prior {:outcome :closed :statement {:statement-id "close-1" :total-due 0}}]
    (is (= prior
           (sut/decide-close-statement
            (close-base {:prior-event-result prior
                         :period-facts [{:fact-type :cleared :amount 999}]}))))))

(deftest close-custom-statement-id
  (let [r (sut/decide-close-statement
           (close-base {:statement-id "stmt-custom"
                        :period-facts [{:fact-type :payment :card-id "c1"
                                        :amount 50 :event-id "e1"}]}))]
    (is (= "stmt-custom" (get-in r [:statement :statement-id])))
    (is (= "stmt-custom" (get-in r [:facts-to-append 0 :statement-id])))))

(deftest close-rejects-when-statement-id-already-closed
  (let [r (sut/decide-close-statement
           (close-base {:statement-id "stmt-custom"
                        :existing-statement {:statement-id "stmt-custom" :status :closed
                                             :total-due 900}
                        :period-facts [{:fact-type :cleared :card-id "c1"
                                        :amount 100 :event-id "e1"}]}))]
    (is (= :rejected (:outcome r)))
    (is (= :statement-already-exists (:reason r)))
    (is (nil? (:statement r)))
    (is (= [] (:facts-to-append r)))))

(deftest build-lines-and-total-due-helpers
  (let [facts [{:fact-type :cleared :card-id "c1" :amount 400 :event-id "e1"}
               {:fact-type :payment :card-id "c1" :amount 150 :event-id "e2"}
               {:fact-type :dispute-credit :card-id "c1" :amount 50 :event-id "e3"}
               {:fact-type :authorized :card-id "c1" :amount 999 :status :open :event-id "e4"}]]
    (is (= 3 (count (sut/build-lines facts))))
    (is (= 200 (sut/total-due facts)))))

(deftest total-due-is-credit-when-payments-and-credits-exceed-clears
  (is (= -400 (sut/total-due [{:fact-type :cleared :amount 1000}
                              {:fact-type :payment :amount 400}
                              {:fact-type :dispute-credit :amount 1000}]))))
