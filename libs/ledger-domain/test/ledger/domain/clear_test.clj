(ns ledger.domain.clear-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.domain.clear :as clear]))

(defn base [overrides]
  (merge {:event-id "e-c1" :auth-id "a1" :account-id "acc" :card-id "card"
          :amount 1000 :currency "BRL" :prior-event-result nil
          :open-auth {:fact-type :authorized :auth-id "a1" :amount 1000 :status :open}}
         overrides))

(deftest clears-full-amount
  (let [r (clear/decide-clear (base {}))]
    (is (= :cleared (:outcome r)))
    (is (= -1000 (get-in r [:card-projection-patch :held-delta])))
    (is (= 1000 (get-in r [:card-projection-patch :open-balance-delta])))
    (is (= :cleared (:status (first (:auth-patches r)))))))

(deftest rejects-amount-mismatch
  (is (= :amount-mismatch
         (:reason (clear/decide-clear (base {:amount 999}))))))

(deftest rejects-missing-open-auth
  (is (= :auth-not-found
         (:reason (clear/decide-clear (base {:open-auth nil}))))))

(deftest rejects-not-open
  (is (= :auth-not-open
         (:reason (clear/decide-clear
                   (base {:open-auth {:fact-type :authorized :auth-id "a1"
                                      :amount 1000 :status :expired}}))))))

(deftest rejects-declined-auth
  (is (= :auth-not-open
         (:reason (clear/decide-clear
                   (base {:open-auth {:fact-type :declined :auth-id "a1"
                                      :amount 1000 :reason :insufficient-limit}}))))))

(deftest idempotent-replay
  (let [prior {:outcome :cleared :clear-id "e-c1"}]
    (is (= prior (clear/decide-clear (base {:prior-event-result prior}))))))
