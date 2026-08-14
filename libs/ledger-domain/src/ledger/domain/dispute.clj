(ns ledger.domain.dispute)

(def ^:private eligible-auth-statuses #{:cleared :settled})

(defn- no-op-patch
  []
  {:held-delta 0 :open-balance-delta 0})

(defn- reject
  [reason & {:keys [clear-id dispute-id]}]
  (cond-> {:outcome :rejected
           :reason reason
           :facts-to-append []
           :auth-patches []
           :card-projection-patch (no-op-patch)}
    clear-id (assoc :clear-id clear-id)
    dispute-id (assoc :dispute-id dispute-id)))

(defn decide-open-dispute
  [{:keys [event-id dispute-id clear-id clear-fact auth-status active-dispute
           accepted-dispute prior-event-result]}]
  (if prior-event-result
    prior-event-result
    (cond
      (nil? clear-fact)
      (reject :clear-not-found :clear-id clear-id)

      (not (eligible-auth-statuses auth-status))
      (reject :auth-not-cleared :clear-id clear-id)

      active-dispute
      (reject :dispute-already-active :clear-id clear-id)

      ;; An accepted dispute already credited this clear; a second one would
      ;; credit the same amount again (double refund). Pay-then-accept is
      ;; different: the full clear is still credited, so leftover payment
      ;; becomes a customer credit (open-balance may go negative).
      accepted-dispute
      (reject :clear-already-disputed :clear-id clear-id)

      :else
      {:outcome :opened
       :dispute-id dispute-id
       :dispute-patch {:status :open}
       :facts-to-append [{:fact-type :dispute-opened
                          :dispute-id dispute-id
                          :clear-id clear-id
                          :auth-id (:auth-id clear-fact)
                          :amount (:amount clear-fact)
                          :event-id event-id}]
       :auth-patches []
       :card-projection-patch (no-op-patch)})))

(defn decide-start-review
  [{:keys [event-id dispute-id dispute prior-event-result]}]
  (if prior-event-result
    prior-event-result
    (cond
      (nil? dispute)
      (reject :dispute-not-found :dispute-id dispute-id)

      (not= :open (:status dispute))
      (reject :invalid-dispute-state :dispute-id dispute-id)

      :else
      {:outcome :under-review
       :dispute-id dispute-id
       :dispute-patch {:status :under-review}
       :facts-to-append [{:fact-type :dispute-under-review
                          :dispute-id dispute-id
                          :event-id event-id}]
       :auth-patches []
       :card-projection-patch (no-op-patch)})))

(defn decide-accept-dispute
  [{:keys [event-id dispute-id dispute prior-event-result]}]
  (if prior-event-result
    prior-event-result
    (cond
      (nil? dispute)
      (reject :dispute-not-found :dispute-id dispute-id)

      (not= :under-review (:status dispute))
      (reject :invalid-dispute-state :dispute-id dispute-id)

      :else
      (let [amount (:amount dispute)
            card-id (:card-id dispute)
            clear-id (:clear-id dispute)]
        {:outcome :accepted
         :dispute-id dispute-id
         :dispute-patch {:status :accepted}
         :facts-to-append [{:fact-type :dispute-credit
                            :dispute-id dispute-id
                            :clear-id clear-id
                            :card-id card-id
                            :amount amount
                            :event-id event-id}
                           {:fact-type :dispute-accepted
                            :dispute-id dispute-id
                            :event-id event-id}]
         :auth-patches []
         :card-projection-patch {:held-delta 0
                                 :open-balance-delta (- amount)}}))))

(defn decide-reject-dispute
  [{:keys [event-id dispute-id dispute prior-event-result]}]
  (if prior-event-result
    prior-event-result
    (cond
      (nil? dispute)
      (reject :dispute-not-found :dispute-id dispute-id)

      (not= :under-review (:status dispute))
      (reject :invalid-dispute-state :dispute-id dispute-id)

      :else
      {:outcome :rejected
       :dispute-id dispute-id
       :dispute-patch {:status :rejected}
       :facts-to-append [{:fact-type :dispute-rejected
                          :dispute-id dispute-id
                          :event-id event-id}]
       :auth-patches []
       :card-projection-patch (no-op-patch)})))
