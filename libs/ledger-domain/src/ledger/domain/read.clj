(ns ledger.domain.read)

(def timeline-types
  #{:authorized :declined :cleared :settled :expired :voided})

(defn- auth-facts [facts auth-id]
  (filter #(= auth-id (:auth-id %)) facts))

(defn- cleared-fact [facts auth-id]
  (some #(when (= :cleared (:fact-type %)) %) (auth-facts facts auth-id)))

(defn- settled-fact [facts cleared]
  (when cleared
    (some #(when (and (= :settled (:fact-type %))
                       (= (:clear-id cleared) (:clear-id %)))
             %)
          facts)))

(defn- derive-status [facts auth-id]
  (let [cleared (cleared-fact facts auth-id)]
    (cond
      (settled-fact facts cleared) :settled
      cleared :cleared
      (some #(= :expired (:fact-type %)) (auth-facts facts auth-id)) :expired
      (some #(= :voided (:fact-type %)) (auth-facts facts auth-id)) :voided
      (some #(= :authorized (:fact-type %)) (auth-facts facts auth-id)) :authorized
      (some #(= :declined (:fact-type %)) (auth-facts facts auth-id)) :declined
      :else nil)))

(defn- derive-amount [facts auth-id]
  (some :amount
        (filter #(and (= auth-id (:auth-id %))
                      (contains? #{:authorized :cleared :expired :voided :declined} (:fact-type %)))
                facts)))

(defn- fact->timeline-entry [fact]
  (when (contains? timeline-types (:fact-type fact))
    (cond-> {:type (:fact-type fact)}
      (:event-id fact) (assoc :at (:event-id fact))
      (:amount fact) (assoc :amount (:amount fact)))))

(defn build-transaction
  "facts for one auth-id → public transaction view"
  [auth-id facts]
  (when (seq facts)
    (let [cleared (cleared-fact facts auth-id)
          settled (settled-fact facts cleared)]
      {:auth-id auth-id
       :status (derive-status facts auth-id)
       :amount (derive-amount facts auth-id)
       :timeline (vec (keep fact->timeline-entry facts))
       :clear-id (:clear-id cleared)
       :settlement-id (:settlement-id settled)})))
