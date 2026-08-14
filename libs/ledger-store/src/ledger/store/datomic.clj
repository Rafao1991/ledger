(ns ledger.store.datomic
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [datomic.api :as d]
            [ledger.store.protocol :as p]))

(defn- schema-tx []
  (-> "ledger/store/schema.edn" io/resource slurp edn/read-string))

(defn- install-schema! [conn]
  @(d/transact conn (schema-tx)))

(defn- entity->account [{:account/keys [id customer-id billing-day status]}]
  (when id
    {:account-id id
     :customer-id customer-id
     :billing-day billing-day
     :status status}))

(defn- entity->card [{:card/keys [id credit-limit held open-balance status last4 token]
                      card-account :card/account}]
  (when id
    {:card-id id
     :account-id (:account/id card-account)
     :credit-limit credit-limit
     :held (or held 0)
     :open-balance (or open-balance 0)
     :status status
     :last4 last4
     :token token}))

(defn- entity->fact [{:fact/keys [type auth-id clear-id settlement-id event-id amount status reason
                                  card-id dispute-id statement-id account-id]}]
  (cond-> {:fact-type type
           :auth-id auth-id}
    clear-id (assoc :clear-id clear-id)
    settlement-id (assoc :settlement-id settlement-id)
    event-id (assoc :event-id event-id)
    amount (assoc :amount amount)
    status (assoc :status status)
    reason (assoc :reason reason)
    card-id (assoc :card-id card-id)
    dispute-id (assoc :dispute-id dispute-id)
    statement-id (assoc :statement-id statement-id)
    account-id (assoc :account-id account-id)))

(defn- fact->tx [fact-id account-id card-id
                 {:keys [fact-type auth-id clear-id settlement-id event-id amount status reason]
                  :as fact}]
  (cond-> {:fact/id fact-id
           :fact/type fact-type
           :fact/account [:account/id account-id]
           :fact/card [:card/id card-id]}
    auth-id (assoc :fact/auth-id auth-id)
    clear-id (assoc :fact/clear-id clear-id)
    settlement-id (assoc :fact/settlement-id settlement-id)
    event-id (assoc :fact/event-id event-id)
    amount (assoc :fact/amount amount)
    status (assoc :fact/status status)
    reason (assoc :fact/reason reason)
    (:card-id fact) (assoc :fact/card-id (:card-id fact))
    (:dispute-id fact) (assoc :fact/dispute-id (:dispute-id fact))
    (:statement-id fact) (assoc :fact/statement-id (:statement-id fact))
    (:account-id fact) (assoc :fact/account-id (:account-id fact))))

(defn- pull-fact [db card-id query second-arg]
  (some-> (d/q query db card-id second-arg) entity->fact))

(defn- auth-patch-txs [db card-id patches]
  (mapcat
   (fn [{:keys [auth-id status]}]
     (->> (d/q '[:find ?f
                 :in $ ?card-id ?auth-id
                 :where
                 [?c :card/id ?card-id]
                 [?f :fact/card ?c]
                 [?f :fact/type :authorized]
                 [?f :fact/auth-id ?auth-id]]
               db card-id auth-id)
          (map (fn [[eid]] {:db/id eid :fact/status status}))))
   patches))

(defn- event->result [{:event/keys [payload]}]
  (when payload
    (edn/read-string payload)))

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

(defn- find-fact [facts pred]
  (some #(when (pred %) %) facts))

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

(defn- entity->dispute [{:dispute/keys [id account-id card-id clear-id auth-id amount status]}]
  (when id
    (cond-> {:dispute-id id}
      account-id (assoc :account-id account-id)
      card-id (assoc :card-id card-id)
      clear-id (assoc :clear-id clear-id)
      auth-id (assoc :auth-id auth-id)
      amount (assoc :amount amount)
      status (assoc :status status))))

(defn- dispute->tx [dispute-map]
  (let [{:keys [dispute-id account-id card-id clear-id auth-id amount status]} dispute-map]
    (cond-> {:dispute/id dispute-id}
      account-id (assoc :dispute/account-id account-id)
      card-id (assoc :dispute/card-id card-id)
      clear-id (assoc :dispute/clear-id clear-id)
      auth-id (assoc :dispute/auth-id auth-id)
      amount (assoc :dispute/amount amount)
      status (assoc :dispute/status status))))

(defn- entity->statement [{:statement/keys [payload]}]
  (when payload
    (edn/read-string payload)))

(defn- statement->tx [statement-map]
  {:statement/id (:statement-id statement-map)
   :statement/account-id (:account-id statement-map)
   :statement/status (:status statement-map)
   :statement/total-due (:total-due statement-map)
   :statement/payload (pr-str statement-map)})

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

(defn- disputes-for-clear [db account-id clear-id]
  (->> (d/q '[:find (pull ?d [*])
              :in $ ?account-id ?clear-id
              :where
              [?d :dispute/account-id ?account-id]
              [?d :dispute/clear-id ?clear-id]]
            db account-id clear-id)
       (map first)
       (map entity->dispute)))

(defn- card-ids-for-account [db account-id]
  (->> (d/q '[:find ?card-id
              :in $ ?account-id
              :where
              [?a :account/id ?account-id]
              [?c :card/account ?a]
              [?c :card/id ?card-id]]
            db account-id)
       (map first)
       vec))

(defn- facts-for-cards-by-tx [db card-ids]
  (->> card-ids
       (mapcat
        (fn [card-id]
          (d/q '[:find (pull ?e [*])
                 :in $ ?card-id
                 :where
                 [?c :card/id ?card-id]
                 [?e :fact/card ?c]]
               db card-id)))
       (map first)
       (sort-by :db/id)
       (map entity->fact)))

(defn- card-facts-by-tx [db card-id]
  (->> (d/q '[:find (pull ?e [*])
              :in $ ?card-id
              :where
              [?c :card/id ?card-id]
              [?e :fact/card ?c]]
            db card-id)
       (map first)
       (sort-by :db/id)
       (map entity->fact)))

(defn- list-pending-outbox-rows [db limit]
  (let [ids (d/q '[:find ?id ?created
                   :where
                   [?e :outbox/status :pending]
                   [?e :outbox/id ?id]
                   [?e :outbox/created-at ?created]]
                 db)
        selected (->> ids
                      (sort-by second)
                      (#(if limit (take limit %) %)))]
    (mapv (fn [[id _]]
            (let [e (d/pull db '[*] [:outbox/id id])]
              {:id (:outbox/id e)
               :topic (:outbox/topic e)
               :payload (:outbox/payload e)
               :status (:outbox/status e)
               :created-at (:outbox/created-at e)
               :event-id (:outbox/event-id e)}))
          selected)))

(defn- make-store [conn]
  (reify p/FactStore
    (seed-customer! [_ {:keys [customer-id account-id billing-day cards]}]
      (let [account-tid (d/tempid :db.part/user)]
        @(d/transact conn
                     (into [{:db/id account-tid
                             :account/id account-id
                             :account/customer-id customer-id
                             :account/billing-day billing-day
                             :account/status :active}]
                           (map (fn [{:keys [card-id credit-limit last4 token]}]
                                  {:card/id card-id
                                   :card/account account-tid
                                   :card/credit-limit credit-limit
                                   :card/held 0
                                   :card/open-balance 0
                                   :card/status :active
                                   :card/last4 last4
                                   :card/token token})
                                cards)))))

    (get-account [_ account-id]
      (entity->account
       (d/pull (d/db conn) '[*] [:account/id account-id])))

    (get-card [_ card-id]
      (entity->card
       (d/pull (d/db conn)
               '[* {:card/account [:account/id]}]
               [:card/id card-id])))

    (card-facts [_ card-id]
      (->> (d/q '[:find (pull ?f [*])
                  :in $ ?card-id
                  :where
                  [?c :card/id ?card-id]
                  [?f :fact/card ?c]]
                (d/db conn)
                card-id)
           (map first)
           (map entity->fact)
           vec))

    (lookup-event [_ event-id]
      (event->result
       (d/pull (d/db conn) '[*] [:event/id event-id])))

    (find-auth [_ card-id auth-id]
      (let [db (d/db conn)]
        (or (pull-fact db card-id
                       '[:find (pull ?f [*]) .
                         :in $ ?card-id ?auth-id
                         :where
                         [?c :card/id ?card-id]
                         [?f :fact/card ?c]
                         [?f :fact/type :authorized]
                         [?f :fact/auth-id ?auth-id]]
                       auth-id)
            (pull-fact db card-id
                       '[:find (pull ?f [*]) .
                         :in $ ?card-id ?auth-id
                         :where
                         [?c :card/id ?card-id]
                         [?f :fact/card ?c]
                         [?f :fact/auth-id ?auth-id]]
                       auth-id))))

    (find-open-auth [this card-id auth-id]
      (let [f (p/find-auth this card-id auth-id)]
        (when (= :open (:status f)) f)))

    (find-clear [_ card-id clear-id]
      (pull-fact (d/db conn) card-id
                 '[:find (pull ?f [*]) .
                   :in $ ?card-id ?clear-id
                   :where
                   [?c :card/id ?card-id]
                   [?f :fact/card ?c]
                   [?f :fact/type :cleared]
                   [?f :fact/clear-id ?clear-id]]
                 clear-id))

    (clear-already-settled? [_ card-id clear-id]
      (boolean
       (seq (d/q '[:find ?f
                   :in $ ?card-id ?clear-id
                   :where
                   [?c :card/id ?card-id]
                   [?f :fact/card ?c]
                   [?f :fact/type :settled]
                   [?f :fact/clear-id ?clear-id]]
                 (d/db conn) card-id clear-id))))

    (append-result! [_ {:keys [event-id account-id card-id result outbox]}]
      (if-let [prior (event->result
                      (d/pull (d/db conn) '[*] [:event/id event-id]))]
        prior
        (let [db (d/db conn)
              card-ids (if card-id
                         [card-id]
                         (card-ids-for-account db account-id))
              held-delta (get-in result [:card-projection-patch :held-delta] 0)
              open-balance-delta (get-in result [:card-projection-patch :open-balance-delta] 0)
              facts (:facts-to-append result)
              per-card-txs (if-not (card-write? result)
                             []
                             (mapcat
                              (fn [cid]
                                (let [card-pull (d/pull db '[:card/held :card/open-balance] [:card/id cid])
                                      new-held (+ (or (:card/held card-pull) 0) held-delta)
                                      new-open-balance (+ (or (:card/open-balance card-pull) 0) open-balance-delta)
                                      fact-txs (map-indexed
                                                (fn [idx fact]
                                                  (fact->tx (str event-id "-fact-" idx "-" cid)
                                                            account-id
                                                            cid
                                                            fact))
                                                facts)
                                      patch-txs (auth-patch-txs db cid (:auth-patches result))
                                      card-tx {:card/id cid
                                               :card/held new-held
                                               :card/open-balance new-open-balance}]
                                  (into [card-tx] (concat patch-txs fact-txs))))
                              card-ids))
              event-tx (cond-> {:event/id event-id
                                :event/outcome (:outcome result)
                                :event/payload (pr-str result)}
                         (:auth-id result) (assoc :event/auth-id (:auth-id result))
                         (:reason result) (assoc :event/reason (:reason result)))
              ddelta (dispute-delta {:account-id account-id :card-id card-id} result)
              dispute-tx (when ddelta [(dispute->tx ddelta)])
              statement-tx (when-let [statement (:statement result)] [(statement->tx statement)])
              outbox-tx (when outbox
                          [{:outbox/id (str (java.util.UUID/randomUUID))
                            :outbox/topic (:topic outbox)
                            :outbox/payload (:payload outbox)
                            :outbox/status :pending
                            :outbox/created-at (java.util.Date.)
                            :outbox/event-id (:event-id outbox)}])]
          (try
            @(d/transact conn (into [event-tx] (concat per-card-txs dispute-tx statement-tx outbox-tx)))
            result
            (catch Exception e
              (if-let [stored (event->result
                               (d/pull (d/db conn) '[*] [:event/id event-id]))]
                stored
                (throw e)))))))

    (append-auth-result! [this payload]
      (p/append-result! this payload))

    (list-cards-by-account [_ account-id]
      (->> (d/q '[:find (pull ?c [* {:card/account [:account/id]}])
                  :in $ ?account-id
                  :where
                  [?a :account/id ?account-id]
                  [?c :card/account ?a]]
                (d/db conn) account-id)
           (map first)
           (map entity->card)
           vec))

    (list-account-ids-for-customer [_ customer-id]
      (vec
       (d/q '[:find [?account-id ...]
             :in $ ?customer-id
             :where
             [?a :account/id ?account-id]
             [?a :account/customer-id ?customer-id]]
           (d/db conn) customer-id)))

    (list-auth-ids-for-account [_ account-id {:keys [card-id status limit offset]}]
      (let [db (d/db conn)
            card-ids (if card-id
                       [card-id]
                       (card-ids-for-account db account-id))
            all-facts (facts-for-cards-by-tx db card-ids)
            auth-ids (->> (auth-ids-newest-first all-facts)
                          (filter (fn [aid]
                                    (or (nil? status)
                                        (= status (auth-status all-facts aid)))))
                          (#(page-coll % {:limit limit :offset offset})))]
        (vec auth-ids)))

    (account-card-facts [_ account-id]
      (let [db (d/db conn)
            card-ids (card-ids-for-account db account-id)]
        (into {}
              (map (fn [cid]
                     [cid (vec (facts-for-cards-by-tx db [cid]))])
                   card-ids))))

    (facts-for-auth [_ card-id auth-id]
      (vec (facts-tied-to-auth (card-facts-by-tx (d/db conn) card-id) auth-id)))

    (find-clear-by-id [_ account-id clear-id]
      (let [db (d/db conn)
            card-ids (card-ids-for-account db account-id)]
        (some (fn [cid]
                (when-let [f (find-fact (card-facts-by-tx db cid)
                                         #(and (= :cleared (:fact-type %))
                                               (= clear-id (:clear-id %))))]
                  {:card-id cid :clear-fact f}))
              card-ids)))

    (auth-status-for-clear [_ card-id clear-id]
      (let [facts (card-facts-by-tx (d/db conn) card-id)]
        (when (find-fact facts #(and (= :cleared (:fact-type %))
                                      (= clear-id (:clear-id %))))
          (if (find-fact facts #(and (= :settled (:fact-type %))
                                     (= clear-id (:clear-id %))))
            :settled
            :cleared))))

    (find-active-dispute-for-clear [_ account-id clear-id]
      (->> (disputes-for-clear (d/db conn) account-id clear-id)
           (filter #(contains? active-dispute-statuses (:status %)))
           first))

    (find-accepted-dispute-for-clear [_ account-id clear-id]
      (->> (disputes-for-clear (d/db conn) account-id clear-id)
           (filter #(= :accepted (:status %)))
           first))

    (get-dispute [_ dispute-id]
      (entity->dispute (d/pull (d/db conn) '[*] [:dispute/id dispute-id])))

    (list-disputes-by-account [_ account-id]
      (->> (d/q '[:find (pull ?d [*])
                  :in $ ?account-id
                  :where
                  [?d :dispute/account-id ?account-id]]
                (d/db conn) account-id)
           (map first)
           (map entity->dispute)
           vec))

    (put-dispute! [_ dispute-map]
      @(d/transact conn [(dispute->tx dispute-map)])
      (entity->dispute (d/pull (d/db conn) '[*] [:dispute/id (:dispute-id dispute-map)])))

    (open-period-facts [_ account-id]
      (let [db (d/db conn)
            card-ids (card-ids-for-account db account-id)]
        (vec (mapcat
              (fn [cid]
                (let [facts (vec (card-facts-by-tx db cid))
                      close-idx (last-close-index facts)
                      open-facts (if close-idx (subvec facts (inc close-idx)) facts)]
                  (map #(enrich-cleared % cid) open-facts)))
              card-ids))))

    (get-statement [_ statement-id]
      (entity->statement (d/pull (d/db conn) '[*] [:statement/id statement-id])))

    (list-statements-by-account [_ account-id]
      (->> (d/q '[:find (pull ?s [*])
                  :in $ ?account-id
                  :where
                  [?s :statement/account-id ?account-id]]
                (d/db conn) account-id)
           (map first)
           (map entity->statement)
           vec))

    (put-statement! [_ statement-map]
      @(d/transact conn [(statement->tx statement-map)])
      statement-map)

    (list-pending-outbox [_]
      (list-pending-outbox-rows (d/db conn) nil))

    (list-pending-outbox [_ limit]
      (list-pending-outbox-rows (d/db conn) limit))

    (mark-outbox-published! [_ outbox-id]
      (when-let [eid (:db/id (d/pull (d/db conn) '[:db/id] [:outbox/id outbox-id]))]
        @(d/transact conn [{:db/id eid :outbox/status :published}]))
      nil)))

(defn connect-mem [uri]
  (let [conn (d/connect uri)]
    (install-schema! conn)
    (make-store conn)))

(defn connect! [{:keys [uri]}]
  (when uri
    (d/create-database uri))
  (let [conn (d/connect uri)]
    (install-schema! conn)
    (make-store conn)))
