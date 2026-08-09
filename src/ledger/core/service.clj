(ns ledger.core.service
  (:require [ledger.store.protocol :as store]
            [ledger.domain.auth :as auth]
            [ledger.core.locks :as locks]))

(defn create-service
  [fact-store]
  {:store fact-store
   :locks (locks/create-lock-table)})

(defn seed!
  [service seed]
  (store/seed-customer! (:store service) seed)
  :ok)

(defn apply-auth!
  [service {:keys [event-id account-id card-id] :as cmd}]
  (locks/with-account-lock
    (:locks service)
    account-id
    (fn []
      (let [st (:store service)
            prior (store/lookup-event st event-id)]
        (if prior
          prior
          (let [account (store/get-account st account-id)
                card (store/get-card st card-id)
                decision (auth/decide-auth
                          (assoc cmd
                                 :account account
                                 :card (when card
                                         (assoc card :facts (store/card-facts st card-id)))
                                 :prior-event-result nil))]
            (store/append-auth-result!
             st
             {:event-id event-id
              :account-id account-id
              :card-id card-id
              :result decision})))))))
