(ns ledger.domain.auth
  (:require [ledger.domain.money :as money]
            [ledger.domain.projections :as proj]))

(def decline-reasons
  #{:insufficient-limit :card-inactive :account-blocked
    :invalid-amount :account-not-found :card-not-found})

(defn- decline
  [auth-id reason]
  {:outcome :declined
   :reason reason
   :auth-id auth-id
   :facts-to-append [{:fact-type :declined
                      :auth-id auth-id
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
        (nil? account) (decline auth-id :account-not-found)
        (nil? card) (decline auth-id :card-not-found)
        (not= (:account-id card) account-id) (decline auth-id :card-not-found)
        (not (money/valid-amount? amount)) (decline auth-id :invalid-amount)
        (not= :active account-status) (decline auth-id :account-blocked)
        (not= :active card-status) (decline auth-id :card-inactive)
        (< (proj/available limit facts) amount)
        (decline auth-id :insufficient-limit)
        :else
        {:outcome :authorized
         :auth-id auth-id
         :facts-to-append [{:fact-type :authorized
                            :auth-id auth-id
                            :amount amount
                            :status :open
                            :event-id event-id}]
         :card-projection-patch {:held-delta amount}}))))
