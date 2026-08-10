(ns ledger.domain.settle)

(defn decide-settle
  [{:keys [event-id settlement-id clear-id clear-fact already-settled?
           prior-event-result]}]
  (if prior-event-result
    prior-event-result
    (let [settlement-id (or (not-empty settlement-id) event-id)]
      (cond
        (nil? clear-fact)
        {:outcome :rejected :reason :clear-not-found :clear-id clear-id
         :facts-to-append [] :auth-patches []
         :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

        already-settled?
        {:outcome :rejected :reason :already-settled :clear-id clear-id
         :facts-to-append [] :auth-patches []
         :card-projection-patch {:held-delta 0 :open-balance-delta 0}}

        :else
        {:outcome :settled
         :clear-id clear-id
         :settlement-id settlement-id
         :facts-to-append [{:fact-type :settled
                            :clear-id clear-id
                            :settlement-id settlement-id
                            :event-id event-id}]
         :auth-patches []
         :card-projection-patch {:held-delta 0 :open-balance-delta 0}}))))
