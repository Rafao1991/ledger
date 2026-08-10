(ns ledger.core.service
  (:require [ledger.store.protocol :as store]
            [ledger.domain.auth :as auth]
            [ledger.domain.clear :as clear]
            [ledger.domain.settle :as settle]
            [ledger.domain.expire :as expire]
            [ledger.core.locks :as locks]))

(defn create-service
  [fact-store]
  {:store fact-store
   :locks (locks/create-lock-table)})

(defn- card-not-found-rejection
  []
  {:outcome :rejected
   :reason :card-not-found
   :facts-to-append []
   :auth-patches []
   :card-projection-patch {:held-delta 0 :open-balance-delta 0}})

(defn- card-valid-for-account?
  [st card-id account-id]
  (when-let [card (store/get-card st card-id)]
    (when (= (:account-id card) account-id)
      card)))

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

(defn apply-clear!
  [service {:keys [event-id account-id card-id auth-id] :as cmd}]
  (locks/with-account-lock
    (:locks service)
    account-id
    (fn []
      (let [st (:store service)
            prior (store/lookup-event st event-id)]
        (if prior
          prior
          (let [decision (if-not (card-valid-for-account? st card-id account-id)
                           (card-not-found-rejection)
                           (let [open-auth (store/find-open-auth st card-id auth-id)]
                             (clear/decide-clear
                              (assoc cmd
                                     :open-auth open-auth
                                     :prior-event-result nil))))]
            (store/append-result!
             st
             {:event-id event-id
              :account-id account-id
              :card-id card-id
              :result decision})))))))

(defn apply-settle!
  [service {:keys [event-id account-id card-id clear-id] :as cmd}]
  (locks/with-account-lock
    (:locks service)
    account-id
    (fn []
      (let [st (:store service)
            prior (store/lookup-event st event-id)]
        (if prior
          prior
          (let [decision (if-not (card-valid-for-account? st card-id account-id)
                           (card-not-found-rejection)
                           (let [clear-fact (store/find-clear st card-id clear-id)
                                 already-settled? (store/clear-already-settled? st card-id clear-id)]
                             (settle/decide-settle
                              (assoc cmd
                                     :clear-fact clear-fact
                                     :already-settled? already-settled?
                                     :prior-event-result nil))))]
            (store/append-result!
             st
             {:event-id event-id
              :account-id account-id
              :card-id card-id
              :result decision})))))))

(defn apply-expire!
  [service {:keys [event-id account-id card-id auth-id] :as cmd}]
  (locks/with-account-lock
    (:locks service)
    account-id
    (fn []
      (let [st (:store service)
            prior (store/lookup-event st event-id)]
        (if prior
          prior
          (let [decision (if-not (card-valid-for-account? st card-id account-id)
                           (card-not-found-rejection)
                           (let [open-auth (store/find-open-auth st card-id auth-id)]
                             (expire/decide-expire
                              (assoc cmd
                                     :open-auth open-auth
                                     :prior-event-result nil))))]
            (store/append-result!
             st
             {:event-id event-id
              :account-id account-id
              :card-id card-id
              :result decision})))))))
