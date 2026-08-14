(ns ledger.store.memory
  (:require [ledger.store.protocol :as p]))

(defn- apply-auth-patches [facts patches]
  (reduce (fn [fs {:keys [auth-id status]}]
            (mapv (fn [f]
                    (if (and (= :authorized (:fact-type f))
                             (= auth-id (:auth-id f)))
                      (assoc f :status status)
                      f))
                  fs))
          facts
          patches))

(defn- find-fact [facts pred]
  (some #(when (pred %) %) facts))

(defn- auth-status [all-facts auth-id]
  (let [auth-facts (filter #(= auth-id (:auth-id %)) all-facts)
        cleared-fact (some #(when (= :cleared (:fact-type %)) %) auth-facts)]
    (cond
      (and cleared-fact
           (some #(and (= :settled (:fact-type %))
                       (= (:clear-id cleared-fact) (:clear-id %)))
                 all-facts))
      :settled

      (some #(= :declined (:fact-type %)) auth-facts) :declined
      (some #(= :expired (:fact-type %)) auth-facts) :expired
      (some #(= :voided (:fact-type %)) auth-facts) :voided
      (some #(= :cleared (:fact-type %)) auth-facts) :cleared
      (some #(= :authorized (:fact-type %)) auth-facts) :authorized
      :else nil)))

(defn- auth-ids-newest-first [facts]
  (-> (reduce (fn [{:keys [ids seen] :as acc} f]
                (let [aid (:auth-id f)]
                  (if (and aid (not (contains? seen aid)))
                    {:ids (conj ids aid) :seen (conj seen aid)}
                    acc)))
              {:ids [] :seen #{}}
              facts)
      :ids
      reverse))

(defn- page-coll [coll {:keys [limit offset]}]
  (cond->> coll
    offset (drop offset)
    limit (take limit)))

(def ^:private active-dispute-statuses #{:open :under-review})

(defn- dispute-delta
  "Derives the dispute upsert fields from an append-result! payload/result pair.
   Only success transitions carry :dispute-patch; rejects are ignored here."
  [{:keys [account-id card-id]} result]
  (when-let [patch (:dispute-patch result)]
    (let [opened-fact (find-fact (:facts-to-append result)
                                  #(= :dispute-opened (:fact-type %)))]
      (cond-> {:dispute-id (:dispute-id result)}
        account-id (assoc :account-id account-id)
        card-id (assoc :card-id card-id)
        opened-fact (merge (select-keys opened-fact [:clear-id :auth-id :amount]))
        true (merge patch)))))

(defn- last-close-index [facts]
  (->> facts
       (map-indexed vector)
       (filter #(= :statement-closed (:fact-type (second %))))
       last
       first))

(defn- enrich-cleared [fact card-id]
  (if (= :cleared (:fact-type fact))
    (assoc fact :card-id card-id)
    fact))

(defn- card-write?
  [{:keys [facts-to-append auth-patches card-projection-patch]}]
  (or (seq facts-to-append)
      (seq auth-patches)
      (not (zero? (or (:held-delta card-projection-patch) 0)))
      (not (zero? (or (:open-balance-delta card-projection-patch) 0)))))

(defn- facts-tied-to-auth [facts auth-id]
  (let [clear-id (:clear-id (some #(when (and (= auth-id (:auth-id %))
                                               (= :cleared (:fact-type %)))
                                    %)
                                  facts))]
    (filter (fn [f]
              (or (= auth-id (:auth-id f))
                  (and clear-id
                       (= clear-id (:clear-id f))
                       (= :settled (:fact-type f)))))
            facts)))

(defn create-store []
  (let [state (atom {:accounts {} :cards {} :facts {} :events {}
                      :disputes {} :statements {} :outbox []})]
    (reify p/FactStore
      (seed-customer! [_ {:keys [customer-id account-id billing-day cards]}]
        (swap! state
               (fn [st]
                 (-> st
                     (assoc-in [:accounts account-id]
                               {:account-id account-id
                                :customer-id customer-id
                                :billing-day billing-day
                                :status :active})
                     (update :cards
                             (fn [m]
                               (reduce (fn [acc c]
                                         (assoc acc (:card-id c)
                                                (merge c
                                                       {:account-id account-id
                                                        :status :active
                                                        :held 0
                                                        :open-balance 0})))
                                       m
                                       cards)))))))

      (get-account [_ account-id]
        (get-in @state [:accounts account-id]))

      (get-card [_ card-id]
        (get-in @state [:cards card-id]))

      (card-facts [_ card-id]
        (get-in @state [:facts card-id] []))

      (lookup-event [_ event-id]
        (get-in @state [:events event-id]))

      (find-auth [_ card-id auth-id]
        (let [tied (filter #(= auth-id (:auth-id %))
                           (get-in @state [:facts card-id] []))]
          (or (find-fact tied #(= :authorized (:fact-type %)))
              (first tied))))

      (find-open-auth [this card-id auth-id]
        (let [f (p/find-auth this card-id auth-id)]
          (when (= :open (:status f)) f)))

      (find-clear [_ card-id clear-id]
        (find-fact (get-in @state [:facts card-id] [])
                   #(and (= :cleared (:fact-type %))
                         (= clear-id (:clear-id %)))))

      (clear-already-settled? [_ card-id clear-id]
        (boolean
         (find-fact (get-in @state [:facts card-id] [])
                    #(and (= :settled (:fact-type %))
                          (= clear-id (:clear-id %))))))

      (append-result! [_ {:keys [event-id account-id card-id result outbox]}]
        (let [prior (get-in @state [:events event-id])]
          (if prior
            prior
            (do
              (swap! state
                     (fn [st]
                       (let [card-ids (if card-id
                                        [card-id]
                                        (->> (:cards st) vals
                                             (filter #(= account-id (:account-id %)))
                                             (map :card-id)))
                             held-delta (get-in result [:card-projection-patch :held-delta] 0)
                             open-balance-delta (get-in result [:card-projection-patch :open-balance-delta] 0)
                             st (if-not (card-write? result)
                                  st
                                  (reduce (fn [st* cid]
                                            (let [existing (get-in st* [:facts cid] [])
                                                  patched (apply-auth-patches existing (:auth-patches result))
                                                  facts (vec (concat patched (:facts-to-append result)))]
                                              (-> st*
                                                  (assoc-in [:facts cid] facts)
                                                  (update-in [:cards cid :held] #(+ (or % 0) held-delta))
                                                  (update-in [:cards cid :open-balance] #(+ (or % 0) open-balance-delta)))))
                                          st
                                          card-ids))
                             ddelta (dispute-delta {:account-id account-id :card-id card-id} result)
                             st (if ddelta
                                  (update-in st [:disputes (:dispute-id ddelta)] merge ddelta)
                                  st)
                             st (if-let [statement (:statement result)]
                                  (assoc-in st [:statements (:statement-id statement)] statement)
                                  st)
                             st (if outbox
                                  (update st :outbox
                                          (fnil conj [])
                                          {:id (str (java.util.UUID/randomUUID))
                                           :topic (:topic outbox)
                                           :payload (:payload outbox)
                                           :status :pending
                                           :created-at (java.util.Date.)
                                           :event-id (:event-id outbox)})
                                  st)]
                         (assoc-in st [:events event-id] result))))
              result))))

      (append-auth-result! [this payload]
        (p/append-result! this payload))

      (list-cards-by-account [_ account-id]
        (->> (:cards @state)
             vals
             (filter #(= account-id (:account-id %)))
             vec))

      (list-account-ids-for-customer [_ customer-id]
        (->> (:accounts @state)
             vals
             (filter #(= customer-id (:customer-id %)))
             (map :account-id)
             vec))

      (list-auth-ids-for-account [_ account-id {:keys [card-id status limit offset]}]
        (let [card-ids (if card-id
                         [card-id]
                         (->> (:cards @state)
                              vals
                              (filter #(= account-id (:account-id %)))
                              (map :card-id)))
              all-facts (mapcat #(get-in @state [:facts %] []) card-ids)
              auth-ids (->> (auth-ids-newest-first all-facts)
                            (filter (fn [aid]
                                      (or (nil? status)
                                          (= status (auth-status all-facts aid)))))
                            (#(page-coll % {:limit limit :offset offset})))]
          (vec auth-ids)))

      (account-card-facts [_ account-id]
        (let [st @state
              card-ids (->> (:cards st)
                            vals
                            (filter #(= account-id (:account-id %)))
                            (map :card-id))]
          (into {}
                (map (fn [cid]
                       [cid (get-in st [:facts cid] [])])
                     card-ids))))

      (facts-for-auth [_ card-id auth-id]
        (vec (facts-tied-to-auth (get-in @state [:facts card-id] []) auth-id)))

      (find-clear-by-id [_ account-id clear-id]
        (let [card-ids (->> (:cards @state) vals
                             (filter #(= account-id (:account-id %)))
                             (map :card-id))]
          (some (fn [cid]
                  (when-let [f (find-fact (get-in @state [:facts cid] [])
                                           #(and (= :cleared (:fact-type %))
                                                 (= clear-id (:clear-id %))))]
                    {:card-id cid :clear-fact f}))
                card-ids)))

      (auth-status-for-clear [_ card-id clear-id]
        (let [facts (get-in @state [:facts card-id] [])]
          (when (find-fact facts #(and (= :cleared (:fact-type %))
                                        (= clear-id (:clear-id %))))
            (if (find-fact facts #(and (= :settled (:fact-type %))
                                        (= clear-id (:clear-id %))))
              :settled
              :cleared))))

      (find-active-dispute-for-clear [_ account-id clear-id]
        (->> (:disputes @state) vals
             (filter #(and (= account-id (:account-id %))
                           (= clear-id (:clear-id %))
                           (contains? active-dispute-statuses (:status %))))
             first))

      (find-accepted-dispute-for-clear [_ account-id clear-id]
        (->> (:disputes @state) vals
             (filter #(and (= account-id (:account-id %))
                           (= clear-id (:clear-id %))
                           (= :accepted (:status %))))
             first))

      (get-dispute [_ dispute-id]
        (get-in @state [:disputes dispute-id]))

      (list-disputes-by-account [_ account-id]
        (->> (:disputes @state) vals
             (filter #(= account-id (:account-id %)))
             vec))

      (put-dispute! [_ dispute-map]
        (swap! state update-in [:disputes (:dispute-id dispute-map)] merge dispute-map)
        (get-in @state [:disputes (:dispute-id dispute-map)]))

      (open-period-facts [_ account-id]
        (let [cards (->> (:cards @state) vals (filter #(= account-id (:account-id %))))]
          (vec (mapcat (fn [{:keys [card-id]}]
                         (let [facts (get-in @state [:facts card-id] [])
                               close-idx (last-close-index facts)
                               open-facts (if close-idx
                                            (subvec facts (inc close-idx))
                                            facts)]
                           (map #(enrich-cleared % card-id) open-facts)))
                       cards))))

      (get-statement [_ statement-id]
        (get-in @state [:statements statement-id]))

      (list-statements-by-account [_ account-id]
        (->> (:statements @state) vals
             (filter #(= account-id (:account-id %)))
             vec))

      (put-statement! [_ statement-map]
        (swap! state assoc-in [:statements (:statement-id statement-map)] statement-map)
        statement-map)

      (list-pending-outbox [_]
        (->> (:outbox @state)
             (filter #(= :pending (:status %)))
             (sort-by :created-at)
             vec))

      (list-pending-outbox [_ limit]
        (->> (:outbox @state)
             (filter #(= :pending (:status %)))
             (sort-by :created-at)
             (take limit)
             vec))

      (mark-outbox-published! [_ outbox-id]
        (swap! state
               (fn [st]
                 (update st :outbox
                         (fn [rows]
                           (mapv (fn [r]
                                   (if (= outbox-id (:id r))
                                     (assoc r :status :published)
                                     r))
                                 rows)))))
        nil))))
