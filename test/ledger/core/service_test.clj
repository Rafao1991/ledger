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

(deftest declines-when-card-belongs-to-other-account
  (let [store (mem/create-store)
        s (svc/create-service store)
        _ (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                        :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
        _ (svc/seed! s {:customer-id "c2" :account-id "a2" :billing-day 10 :cards []})
        r (svc/apply-auth! s {:event-id "e2" :account-id "a2" :card-id "card-1"
                              :amount 100 :currency "BRL"})]
    (is (= :declined (:outcome r)))
    (is (= :card-not-found (:reason r)))))
