(ns ledger.store.datomic-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.datomic :as dstore]
            [ledger.store.protocol :as p]
            [ledger.domain.auth :as auth]
            [datomic.api :as d]))

(deftest datomic-auth-idempotent
  (let [uri "datomic:mem://ledger-test-01"
        _ (d/delete-database uri)
        _ (d/create-database uri)
        store (dstore/connect-mem uri)
        _ (p/seed-customer! store {:customer-id "c1" :account-id "a1" :billing-day 10
                                   :cards [{:card-id "card-1" :credit-limit 5000 :last4 "1111" :token "tok"}]})
        decision (auth/decide-auth
                  {:event-id "e1" :auth-id "e1" :account-id "a1" :card-id "card-1"
                   :amount 1000 :currency "BRL" :merchant {:name "Z"}
                   :account (p/get-account store "a1")
                   :card (assoc (p/get-card store "card-1") :facts (p/card-facts store "card-1"))
                   :prior-event-result nil})
        r1 (p/append-auth-result! store {:event-id "e1" :account-id "a1" :card-id "card-1" :result decision})
        r2 (p/append-auth-result! store {:event-id "e1" :account-id "a1" :card-id "card-1" :result decision})]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))
    (is (= 1000 (:held (p/get-card store "card-1"))))))
