(ns ledger.domain.auth-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.domain.auth :as auth]))

(defn base-ctx
  [overrides]
  (merge
   {:event-id "evt-1"
    :auth-id "evt-1"
    :account-id "acc-1"
    :card-id "card-1"
    :amount 1000
    :currency "BRL"
    :merchant {:name "Cafe"}
    :account {:status :active}
    :card {:status :active :credit-limit 5000 :facts [] :account-id "acc-1"}
    :prior-event-result nil}
   overrides))

(deftest authorizes-when-available
  (let [r (auth/decide-auth (base-ctx {}))]
    (is (= :authorized (:outcome r)))
    (is (= 1000 (get-in r [:card-projection-patch :held-delta])))))

(deftest declines-insufficient-limit
  (let [r (auth/decide-auth
           (base-ctx {:amount 6000
                      :card {:status :active :credit-limit 5000 :facts [] :account-id "acc-1"}}))]
    (is (= :declined (:outcome r)))
    (is (= :insufficient-limit (:reason r)))
    (is (= 6000 (:amount (first (:facts-to-append r)))))))

(deftest declines-when-held-plus-open-leaves-no-room
  (let [r (auth/decide-auth
           (base-ctx {:amount 100
                      :card {:status :active :credit-limit 5000 :held 4900
                             :open-balance 100 :account-id "acc-1"}}))]
    (is (= :insufficient-limit (:reason r)))))

(deftest authorizes-when-credit-balance-covers-amount-above-limit
  (let [r (auth/decide-auth
           (base-ctx {:amount 3100
                      :card {:status :active :credit-limit 3000 :held 0
                             :open-balance -400 :account-id "acc-1"}}))]
    (is (= :authorized (:outcome r)))))

(deftest declines-when-amount-exceeds-limit-plus-credit
  (let [r (auth/decide-auth
           (base-ctx {:amount 3401
                      :card {:status :active :credit-limit 3000 :held 0
                             :open-balance -400 :account-id "acc-1"}}))]
    (is (= :declined (:outcome r)))
    (is (= :insufficient-limit (:reason r)))))

(deftest declines-inactive-card
  (let [r (auth/decide-auth
           (base-ctx {:card {:status :inactive :credit-limit 5000 :facts [] :account-id "acc-1"}}))]
    (is (= :declined (:outcome r)))
    (is (= :card-inactive (:reason r)))))

(deftest declines-blocked-account
  (let [r (auth/decide-auth
           (base-ctx {:account {:status :blocked}}))]
    (is (= :declined (:outcome r)))
    (is (= :account-blocked (:reason r)))))

(deftest declines-closed-account
  (let [r (auth/decide-auth
           (base-ctx {:account {:status :closed}}))]
    (is (= :declined (:outcome r)))
    (is (= :account-blocked (:reason r)))))

(deftest declines-card-not-owned-by-account
  (let [r (auth/decide-auth
           (base-ctx {:account-id "acc-1"
                      :card {:status :active :credit-limit 5000 :facts []
                             :account-id "other-acc"}}))]
    (is (= :declined (:outcome r)))
    (is (= :card-not-found (:reason r)))))

(deftest declines-invalid-amount
  (is (= :invalid-amount
         (:reason (auth/decide-auth (base-ctx {:amount 0}))))))

(deftest idempotent-replay-returns-prior
  (let [prior {:outcome :authorized :auth-id "evt-1"}
        r (auth/decide-auth (base-ctx {:prior-event-result prior}))]
    (is (= prior r))))
