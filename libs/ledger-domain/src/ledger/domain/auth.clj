(ns ledger.domain.auth
  (:require [ledger.domain.money :as money]
            [ledger.domain.projections :as proj]))

(def decline-reasons
  #{:insufficient-limit :card-inactive :account-blocked
    :invalid-amount :account-not-found :card-not-found})

(defn- decline
  [auth-id reason amount]
  {:outcome :declined
   :reason reason
   :auth-id auth-id
   :facts-to-append [{:fact-type :declined
                      :auth-id auth-id
                      :amount amount
                      :reason reason}]
   :card-projection-patch {:held-delta 0}})

(defn decide-auth
  [{:keys [event-id auth-id amount account-id account card prior-event-result] :as _ctx}]
  (if prior-event-result
    prior-event-result
    (let [auth-id (or (not-empty auth-id) event-id)
          account-status (:status account)
          card-status (:status card)
          limit (:credit-limit card)
          facts (:facts card)]
      (cond
        (nil? account) (decline auth-id :account-not-found amount)
        (nil? card) (decline auth-id :card-not-found amount)
        (not= (:account-id card) account-id) (decline auth-id :card-not-found amount)
        (not (money/valid-amount? amount)) (decline auth-id :invalid-amount amount)
        (not= :active account-status) (decline auth-id :account-blocked amount)
        (not= :active card-status) (decline auth-id :card-inactive amount)
        (< (if (contains? card :held)
             (- limit (or (:held card) 0) (or (:open-balance card) 0))
             (proj/available limit (or facts [])))
           amount)
        (decline auth-id :insufficient-limit amount)
        :else
        {:outcome :authorized
         :auth-id auth-id
         :facts-to-append [{:fact-type :authorized
                            :auth-id auth-id
                            :amount amount
                            :status :open
                            :event-id event-id}]
         :card-projection-patch {:held-delta amount}}))))
