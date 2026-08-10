(ns ledger.core.service
  (:require [ledger.store.protocol :as store]
            [ledger.domain.auth :as auth]
            [ledger.domain.clear :as clear]
            [ledger.domain.settle :as settle]
            [ledger.domain.expire :as expire]
            [ledger.domain.read :as read]
            [ledger.domain.projections :as proj]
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

(defn- card->view
  [st card]
  (let [facts (store/card-facts st (:card-id card))]
    {:card-id (:card-id card)
     :credit-limit (:credit-limit card)
     :held (:held card)
     :open-balance (:open-balance card)
     :available (proj/available (:credit-limit card) facts)
     :status (:status card)
     :last4 (:last4 card)
     :token (:token card)}))

(defn- card-id-for-auth-on-account
  [st account-id auth-id]
  (some (fn [card]
          (when (seq (store/facts-for-auth st (:card-id card) auth-id))
            (:card-id card)))
        (store/list-cards-by-account st account-id)))

(defn get-customer-me
  [service customer-id]
  (let [st (:store service)
        account-ids (store/list-account-ids-for-customer st customer-id)]
    (when (seq account-ids)
      {:customer-id customer-id
       :account-id (first account-ids)})))

(defn get-account-view
  [service account-id]
  (when-let [account (store/get-account (:store service) account-id)]
    (let [cards (store/list-cards-by-account (:store service) account-id)
          total-open-balance (reduce + 0 (map :open-balance cards))]
      (assoc account :total-open-balance total-open-balance))))

(defn list-card-views
  [service account-id]
  (when (store/get-account (:store service) account-id)
    (mapv #(card->view (:store service) %)
          (store/list-cards-by-account (:store service) account-id))))

(defn get-card-view
  [service account-id card-id]
  (when-let [card (card-valid-for-account? (:store service) card-id account-id)]
    (card->view (:store service) card)))

(defn list-transactions
  [service account-id opts]
  (when (store/get-account (:store service) account-id)
    (let [st (:store service)
          auth-ids (store/list-auth-ids-for-account st account-id opts)]
      (vec (keep (fn [auth-id]
                   (when-let [card-id (card-id-for-auth-on-account st account-id auth-id)]
                     (read/build-transaction auth-id
                                             (store/facts-for-auth st card-id auth-id))))
                auth-ids)))))

(defn get-transaction
  [service account-id auth-id]
  (when (store/get-account (:store service) account-id)
    (when-let [card-id (card-id-for-auth-on-account (:store service) account-id auth-id)]
      (read/build-transaction auth-id
                              (store/facts-for-auth (:store service) card-id auth-id)))))
