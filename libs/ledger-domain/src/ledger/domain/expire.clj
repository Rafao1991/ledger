(ns ledger.domain.expire)

(defn decide-expire
  [{:keys [event-id auth-id open-auth prior-event-result mode]}]
  (if prior-event-result
    prior-event-result
    (let [mode (or mode :expire)]
      (cond
        (nil? open-auth)
        {:outcome :rejected :reason :auth-not-found :auth-id auth-id
         :facts-to-append [] :auth-patches [] :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

        (not= :open (:status open-auth))
        {:outcome :rejected :reason :auth-not-open :auth-id auth-id
         :facts-to-append [] :auth-patches [] :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

        :else
        (let [amount (:amount open-auth)
              {:keys [outcome fact-type status]}
              (case mode
                :void {:outcome :voided :fact-type :voided :status :voided}
                {:outcome :expired :fact-type :expired :status :expired})]
          {:outcome outcome
           :auth-id auth-id
           :facts-to-append [{:fact-type fact-type
                              :auth-id auth-id
                              :amount amount
                              :event-id event-id}]
           :auth-patches [{:auth-id auth-id :status status}]
           :card-projection-patch {:held-delta (- amount)
                                   :open-balance-delta 0}})))))
