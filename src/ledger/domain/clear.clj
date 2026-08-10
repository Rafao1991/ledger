(ns ledger.domain.clear)

(defn decide-clear
  [{:keys [event-id clear-id auth-id amount open-auth prior-event-result]}]
  (if prior-event-result
    prior-event-result
    (let [clear-id (or (not-empty clear-id) event-id)]
      (cond
        (nil? open-auth)
        {:outcome :rejected :reason :auth-not-found :auth-id auth-id
         :facts-to-append [] :auth-patches [] :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

        (not= :open (:status open-auth))
        {:outcome :rejected :reason :auth-not-open :auth-id auth-id
         :facts-to-append [] :auth-patches [] :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

        (not= amount (:amount open-auth))
        {:outcome :rejected :reason :amount-mismatch :auth-id auth-id
         :facts-to-append [] :auth-patches [] :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

        :else
        {:outcome :cleared
         :auth-id auth-id
         :clear-id clear-id
         :facts-to-append [{:fact-type :cleared
                            :auth-id auth-id
                            :clear-id clear-id
                            :amount amount
                            :event-id event-id}]
         :auth-patches [{:auth-id auth-id :status :cleared}]
         :card-projection-patch {:held-delta (- amount)
                                 :open-balance-delta amount}}))))
