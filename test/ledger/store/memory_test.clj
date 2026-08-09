(ns ledger.store.memory-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.memory :as mem]
            [ledger.store.protocol :as p]
            [ledger.domain.auth :as auth]))

(deftest seed-and-authorize-idempotent
  (let [s (mem/create-store)
        _ (p/seed-customer!
           s {:customer-id "cust-1"
              :account-id "acc-1"
              :billing-day 10
              :cards [{:card-id "card-1" :credit-limit 5000 :last4 "1234" :token "tok_1"}]})
        ctx {:event-id "e1" :auth-id "e1" :account-id "acc-1" :card-id "card-1"
             :amount 1000 :currency "BRL" :merchant {:name "X"}
             :account (p/get-account s "acc-1")
             :card (assoc (p/get-card s "card-1") :facts (p/card-facts s "card-1"))
             :prior-event-result (p/lookup-event s "e1")}
        d1 (auth/decide-auth ctx)
        r1 (p/append-auth-result! s {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result d1})
        r2 (p/append-auth-result! s {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result d1})
        card (p/get-card s "card-1")]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))
    (is (= 1000 (:held card)))))
