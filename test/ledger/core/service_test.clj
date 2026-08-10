(ns ledger.core.service-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.memory :as mem]
            [ledger.store.protocol :as store]
            [ledger.core.service :as svc]))

(defn- seed-service []
  (let [store (mem/create-store)
        s (svc/create-service store)]
  (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
  {:store store :service s}))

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

(deftest auth-clear-through-service
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        clear-r (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                           :auth-id "e-auth" :amount 1000 :currency "BRL"})
        card (store/get-card store "card-1")]
    (is (= :cleared (:outcome clear-r)))
    (is (= 0 (:held card)))
    (is (= 1000 (:open-balance card)))))

(deftest clear-settle-through-service
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                    :auth-id "e-auth" :amount 1000 :currency "BRL"})
        settle-r (svc/apply-settle! service {:event-id "e-settle" :account-id "a1" :card-id "card-1"
                                             :clear-id "e-clear"})
        card (store/get-card store "card-1")]
    (is (= :settled (:outcome settle-r)))
    (is (= 0 (:held card)))
    (is (= 1000 (:open-balance card)))
    (is (true? (store/clear-already-settled? store "card-1" "e-clear")))))

(deftest auth-expire-through-service
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        expire-r (svc/apply-expire! service {:event-id "e-expire" :account-id "a1" :card-id "card-1"
                                              :auth-id "e-auth"})
        card (store/get-card store "card-1")]
    (is (= :expired (:outcome expire-r)))
    (is (= 0 (:held card)))
    (is (= 0 (:open-balance card)))))

(defn- seed-two-accounts [s]
  (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
  (svc/seed! s {:customer-id "c2" :account-id "a2" :billing-day 10 :cards []}))

(deftest clear-rejects-when-card-belongs-to-other-account
  (let [store (mem/create-store)
        service (svc/create-service store)
        _ (seed-two-accounts service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        before (store/get-card store "card-1")
        r (svc/apply-clear! service {:event-id "e-clear" :account-id "a2" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        after (store/get-card store "card-1")]
    (is (= :rejected (:outcome r)))
    (is (= :card-not-found (:reason r)))
    (is (= (:held before) (:held after)))
    (is (= (:open-balance before) (:open-balance after)))))

(deftest settle-rejects-when-card-belongs-to-other-account
  (let [store (mem/create-store)
        service (svc/create-service store)
        _ (seed-two-accounts service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        before (store/get-card store "card-1")
        r (svc/apply-settle! service {:event-id "e-settle" :account-id "a2" :card-id "card-1"
                                      :clear-id "e-clear"})
        after (store/get-card store "card-1")]
    (is (= :rejected (:outcome r)))
    (is (= :card-not-found (:reason r)))
    (is (= (:held before) (:held after)))
    (is (= (:open-balance before) (:open-balance after)))))

(deftest expire-rejects-when-card-belongs-to-other-account
  (let [store (mem/create-store)
        service (svc/create-service store)
        _ (seed-two-accounts service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        before (store/get-card store "card-1")
        r (svc/apply-expire! service {:event-id "e-expire" :account-id "a2" :card-id "card-1"
                                      :auth-id "e-auth"})
        after (store/get-card store "card-1")]
    (is (= :rejected (:outcome r)))
    (is (= :card-not-found (:reason r)))
    (is (= (:held before) (:held after)))
    (is (= (:open-balance before) (:open-balance after)))))
