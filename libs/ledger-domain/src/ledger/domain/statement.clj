(ns ledger.domain.statement)

(def ^:private line-fact-types #{:cleared :payment :dispute-credit})

(defn- no-op-patch
  []
  {:held-delta 0 :open-balance-delta 0})

(defn- sum-amounts
  [facts ftype]
  (->> facts
       (filter #(= ftype (:fact-type %)))
       (map :amount)
       (reduce + 0)))

(defn- fact->line
  [fact]
  (cond-> {:fact-type (:fact-type fact)
           :amount (:amount fact)
           :event-id (:event-id fact)}
    (:card-id fact) (assoc :card-id (:card-id fact))
    (:auth-id fact) (assoc :auth-id (:auth-id fact))
    (:clear-id fact) (assoc :clear-id (:clear-id fact))))

(defn build-lines
  [period-facts]
  (->> period-facts
       (filter #(contains? line-fact-types (:fact-type %)))
       (map fact->line)
       vec))

(defn total-due
  [period-facts]
  (- (sum-amounts period-facts :cleared)
     (sum-amounts period-facts :payment)
     (sum-amounts period-facts :dispute-credit)))

(defn statement-id-for
  "Statement id defaults to the (idempotent) close event id."
  [{:keys [event-id statement-id]}]
  (or (not-empty statement-id) event-id))

(defn decide-close-statement
  [{:keys [event-id account-id period-facts existing-statement prior-event-result]
    :as ctx}]
  (if prior-event-result
    prior-event-result
    (let [sid (statement-id-for ctx)]
      (if existing-statement
        ;; A closed statement is immutable; a different close event reusing the
        ;; same statement-id would silently overwrite its lines and total.
        {:outcome :rejected
         :reason :statement-already-exists
         :statement-id sid
         :facts-to-append []
         :auth-patches []
         :card-projection-patch (no-op-patch)}
        {:outcome :closed
         :statement {:statement-id sid
                     :account-id account-id
                     :status :closed
                     :lines (build-lines period-facts)
                     :total-due (total-due period-facts)}
         :facts-to-append [{:fact-type :statement-closed
                            :statement-id sid
                            :account-id account-id
                            :event-id event-id}]
         :auth-patches []
         :card-projection-patch (no-op-patch)}))))
