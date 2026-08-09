(ns ledger.core.service-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.memory :as mem]
            [ledger.core.service :as svc]))

(deftest apply-auth-through-service
  (let [store (mem/create-store)
        s (svc/create-service store)
        _ (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                        :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
        r1 (svc/apply-auth! s {:event-id "e1" :account-id "a1" :card-id "card-1"
                               :amount 1500 :currency "BRL" :merchant {:name "Shop"}})
        r2 (svc/apply-auth! s {:event-id "e1" :account-id "a1" :card-id "card-1"
                               :amount 1500 :currency "BRL" :merchant {:name "Shop"}})]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))))
