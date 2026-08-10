(ns ledger.domain.payment)

(defn decide-payment
  [{:keys [event-id amount card prior-event-result]}]
  (if prior-event-result
    prior-event-result
    (cond
      (nil? card)
      {:outcome :rejected :reason :card-not-found
       :facts-to-append [] :auth-patches []
       :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

      (or (nil? amount) (not (pos? amount)))
      {:outcome :rejected :reason :invalid-amount
       :facts-to-append [] :auth-patches []
       :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

      (> amount (:open-balance card 0))
      {:outcome :rejected :reason :insufficient-open-balance
       :facts-to-append [] :auth-patches []
       :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

      :else
      {:outcome :paid
       :facts-to-append [{:fact-type :payment
                          :card-id (:card-id card)
                          :amount amount
                          :event-id event-id}]
       :auth-patches []
       :card-projection-patch {:held-delta 0 :open-balance-delta (- amount)}})))
