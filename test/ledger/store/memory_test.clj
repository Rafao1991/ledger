(ns ledger.store.memory-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.memory :as mem]
            [ledger.store.protocol :as p]
            [ledger.domain.auth :as auth]
            [ledger.domain.clear :as clear]
            [ledger.domain.expire :as expire]
            [ledger.domain.settle :as settle]
            [ledger.domain.projections :as proj]))

(defn- seed-store []
  (let [s (mem/create-store)]
    (p/seed-customer!
     s {:customer-id "cust-1"
        :account-id "acc-1"
        :billing-day 10
        :cards [{:card-id "card-1" :credit-limit 5000 :last4 "1234" :token "tok_1"}]})
    s))

(defn- auth-ctx [s event-id]
  {:event-id event-id :auth-id event-id :account-id "acc-1" :card-id "card-1"
   :amount 1000 :currency "BRL" :merchant {:name "X"}
   :account (p/get-account s "acc-1")
   :card (assoc (p/get-card s "card-1") :facts (p/card-facts s "card-1"))
   :prior-event-result (p/lookup-event s event-id)})

(deftest seed-and-authorize-idempotent
  (let [s (seed-store)
        d1 (auth/decide-auth (auth-ctx s "e1"))
        r1 (p/append-auth-result! s {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result d1})
        r2 (p/append-auth-result! s {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result d1})
        card (p/get-card s "card-1")]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))
    (is (= 1000 (:held card)))))

(deftest lifecycle-auth-clear-updates-held-and-open-balance
  (let [s (seed-store)
        auth-result (auth/decide-auth (auth-ctx s "e-auth"))
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1" :result auth-result})
        open-auth (p/find-open-auth s "card-1" "e-auth")]
    (is (= :open (:status open-auth)))
    (let [clear-result (clear/decide-clear
                        {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                         :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth})
          _ (p/append-result! s {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result clear-result})
          card (p/get-card s "card-1")
          cleared (p/find-clear s "card-1" "e-clear")]
      (is (= :cleared (:outcome clear-result)))
      (is (= 0 (:held card)))
      (is (= 1000 (:open-balance card)))
      (is (nil? (p/find-open-auth s "card-1" "e-auth")))
      (is (= :cleared (:fact-type cleared))))))

(deftest lifecycle-expire-releases-held
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth"))})
        open-auth (p/find-open-auth s "card-1" "e-auth")
        expire-result (expire/decide-expire
                       {:event-id "e-expire" :auth-id "e-auth" :prior-event-result nil
                        :open-auth open-auth})
        _ (p/append-result! s {:event-id "e-expire" :account-id "acc-1" :card-id "card-1" :result expire-result})
        card (p/get-card s "card-1")]
    (is (= :expired (:outcome expire-result)))
    (is (= 0 (:held card)))
    (is (= 0 (:open-balance card)))
    (is (nil? (p/find-open-auth s "card-1" "e-auth")))))

(deftest lifecycle-clear-idempotent-by-event-id
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth"))})
        open-auth (p/find-open-auth s "card-1" "e-auth")
        clear-ctx {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                   :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth}
        d1 (clear/decide-clear clear-ctx)
        r1 (p/append-result! s {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result d1})
        r2 (p/append-result! s {:event-id "e-clear" :account-id "acc-1" :card-id "card-1"
                                 :result (clear/decide-clear (assoc clear-ctx :prior-event-result r1))})
        card (p/get-card s "card-1")]
    (is (= r1 r2))
    (is (= 0 (:held card)))
    (is (= 1000 (:open-balance card)))))

(deftest clear-already-settled-finder
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth"))})
        open-auth (p/find-open-auth s "card-1" "e-auth")
        clear-result (clear/decide-clear
                      {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                       :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth})
        _ (p/append-result! s {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result clear-result})
        clear-fact (p/find-clear s "card-1" "e-clear")
        settle-result (settle/decide-settle
                       {:event-id "e-settle" :clear-id "e-clear" :prior-event-result nil
                        :clear-fact clear-fact :already-settled? false})]
    (is (false? (p/clear-already-settled? s "card-1" "e-clear")))
    (p/append-result! s {:event-id "e-settle" :account-id "acc-1" :card-id "card-1" :result settle-result})
    (is (true? (p/clear-already-settled? s "card-1" "e-clear")))))

(deftest list-cards-by-account-with-available
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth"))})
        cards (p/list-cards-by-account s "acc-1")
        card (first cards)
        facts (p/card-facts s "card-1")]
    (is (= 1 (count cards)))
    (is (= "card-1" (:card-id card)))
    (is (= 1000 (:held card)))
    (is (= 0 (:open-balance card)))
    (is (= 4000 (proj/available (:credit-limit card) facts)))))

(deftest list-account-ids-for-customer
  (let [s (seed-store)]
    (is (= ["acc-1"] (p/list-account-ids-for-customer s "cust-1")))
    (is (= [] (p/list-account-ids-for-customer s "unknown")))))

(deftest list-auth-ids-for-account
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth-1" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth-1"))})
        _ (p/append-result! s {:event-id "e-auth-2" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (assoc (auth-ctx s "e-auth-2")
                                                                :amount 500))})]
    (is (= ["e-auth-2" "e-auth-1"] (p/list-auth-ids-for-account s "acc-1" {})))
    (is (= ["e-auth-2" "e-auth-1"]
           (p/list-auth-ids-for-account s "acc-1" {:card-id "card-1"})))
    (is (= ["e-auth-2"] (p/list-auth-ids-for-account s "acc-1" {:limit 1 :offset 0})))
    (is (= ["e-auth-1"] (p/list-auth-ids-for-account s "acc-1" {:limit 1 :offset 1})))
    (is (= ["e-auth-2" "e-auth-1"]
           (p/list-auth-ids-for-account s "acc-1" {:status :authorized})))))

(deftest facts-for-auth-timeline
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth"))})
        open-auth (p/find-open-auth s "card-1" "e-auth")
        clear-result (clear/decide-clear
                      {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                       :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth})
        _ (p/append-result! s {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result clear-result})
        cleared (p/find-clear s "card-1" "e-clear")
        settle-result (settle/decide-settle
                       {:event-id "e-settle" :clear-id "e-clear" :prior-event-result nil
                        :clear-fact cleared :already-settled? false})
        _ (p/append-result! s {:event-id "e-settle" :account-id "acc-1" :card-id "card-1" :result settle-result})
        facts (p/facts-for-auth s "card-1" "e-auth")
        types (map :fact-type facts)]
    (is (= [:authorized :cleared :settled] types))
    (is (= :cleared (get-in (nth facts 0) [:status])))))
