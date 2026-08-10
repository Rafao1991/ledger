(ns ledger.store.datomic-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.datomic :as dstore]
            [ledger.store.protocol :as p]
            [ledger.domain.auth :as auth]
            [ledger.domain.clear :as clear]
            [ledger.domain.settle :as settle]
            [datomic.api :as d]))

(defn- fresh-store [uri-suffix]
  (let [uri (str "datomic:mem://ledger-test-" uri-suffix)]
    (d/delete-database uri)
    (d/create-database uri)
    (dstore/connect-mem uri)))

(defn- seed-store [store]
  (p/seed-customer!
   store {:customer-id "cust-1"
          :account-id "acc-1"
          :billing-day 10
          :cards [{:card-id "card-1" :credit-limit 5000 :last4 "1234" :token "tok_1"}]})
  store)

(defn- auth-ctx [s event-id]
  {:event-id event-id :auth-id event-id :account-id "acc-1" :card-id "card-1"
   :amount 1000 :currency "BRL" :merchant {:name "X"}
   :account (p/get-account s "acc-1")
   :card (assoc (p/get-card s "card-1") :facts (p/card-facts s "card-1"))
   :prior-event-result (p/lookup-event s event-id)})

(deftest datomic-auth-idempotent
  (let [store (seed-store (fresh-store "01"))
        decision (auth/decide-auth (auth-ctx store "e1"))
        r1 (p/append-auth-result! store {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result decision})
        r2 (p/append-auth-result! store {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result decision})]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))
    (is (= 1000 (:held (p/get-card store "card-1"))))))

(deftest datomic-lifecycle-auth-clear-settle
  (let [store (seed-store (fresh-store "02"))
        auth-result (auth/decide-auth (auth-ctx store "e-auth"))
        _ (p/append-result! store {:event-id "e-auth" :account-id "acc-1" :card-id "card-1" :result auth-result})
        open-auth (p/find-open-auth store "card-1" "e-auth")]
    (is (= :open (:status open-auth)))
    (let [clear-result (clear/decide-clear
                        {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                         :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth})
          _ (p/append-result! store {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result clear-result})
          card (p/get-card store "card-1")
          cleared (p/find-clear store "card-1" "e-clear")]
      (is (= :cleared (:outcome clear-result)))
      (is (= 0 (:held card)))
      (is (= 1000 (:open-balance card)))
      (is (nil? (p/find-open-auth store "card-1" "e-auth")))
      (is (= :cleared (:fact-type cleared)))
      (let [settle-result (settle/decide-settle
                           {:event-id "e-settle" :clear-id "e-clear" :prior-event-result nil
                            :clear-fact cleared :already-settled? false})
            _ (p/append-result! store {:event-id "e-settle" :account-id "acc-1" :card-id "card-1"
                                        :result settle-result})]
        (is (= :settled (:outcome settle-result)))
        (is (true? (p/clear-already-settled? store "card-1" "e-clear")))))))

(deftest datomic-lifecycle-clear-idempotent-by-event-id
  (let [store (seed-store (fresh-store "03"))
        _ (p/append-result! store {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                                    :result (auth/decide-auth (auth-ctx store "e-auth"))})
        open-auth (p/find-open-auth store "card-1" "e-auth")
        clear-ctx {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                   :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth}
        d1 (clear/decide-clear clear-ctx)
        r1 (p/append-result! store {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result d1})
        r2 (p/append-result! store {:event-id "e-clear" :account-id "acc-1" :card-id "card-1"
                                    :result (clear/decide-clear (assoc clear-ctx :prior-event-result r1))})
        card (p/get-card store "card-1")]
    (is (= r1 r2))
    (is (= 0 (:held card)))
    (is (= 1000 (:open-balance card)))))
