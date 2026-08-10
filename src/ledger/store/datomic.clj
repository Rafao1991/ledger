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

(defn- entity->fact [{:fact/keys [type auth-id clear-id settlement-id event-id amount status reason]}]
  (cond-> {:fact-type type
           :auth-id auth-id}
    clear-id (assoc :clear-id clear-id)
    settlement-id (assoc :settlement-id settlement-id)
    event-id (assoc :event-id event-id)
    amount (assoc :amount amount)
    status (assoc :status status)
    reason (assoc :reason reason)))

(defn- fact->tx [fact-id account-id card-id
                 {:keys [fact-type auth-id clear-id settlement-id event-id amount status reason]}]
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
    reason (assoc :fact/reason reason)))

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
  (->> facts
       (reduce (fn [acc f]
                 (let [aid (:auth-id f)]
                   (if (and aid (not (contains? (set acc) aid)))
                     (conj acc aid)
                     acc)))
               [])
       reverse))

(defn- page-coll [coll {:keys [limit offset]}]
  (cond->> coll
    offset (drop offset)
    limit (take limit)))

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

    (find-open-auth [_ card-id auth-id]
      (pull-fact (d/db conn) card-id
                 '[:find (pull ?f [*]) .
                   :in $ ?card-id ?auth-id
                   :where
                   [?c :card/id ?card-id]
                   [?f :fact/card ?c]
                   [?f :fact/type :authorized]
                   [?f :fact/auth-id ?auth-id]
                   [?f :fact/status :open]]
                 auth-id))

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

    (append-result! [_ {:keys [event-id account-id card-id result]}]
      (if-let [prior (event->result
                      (d/pull (d/db conn) '[*] [:event/id event-id]))]
        prior
        (let [db (d/db conn)
              held-delta (get-in result [:card-projection-patch :held-delta] 0)
              open-balance-delta (get-in result [:card-projection-patch :open-balance-delta] 0)
              card-pull (d/pull db '[:card/held :card/open-balance] [:card/id card-id])
              new-held (+ (or (:card/held card-pull) 0) held-delta)
              new-open-balance (+ (or (:card/open-balance card-pull) 0) open-balance-delta)
              facts (:facts-to-append result)
              fact-txs (map-indexed
                        (fn [idx fact]
                          (fact->tx (str event-id "-fact-" idx)
                                    account-id
                                    card-id
                                    fact))
                        facts)
              patch-txs (auth-patch-txs db card-id (:auth-patches result))
              event-tx (cond-> {:event/id event-id
                                :event/outcome (:outcome result)
                                :event/payload (pr-str result)}
                         (:auth-id result) (assoc :event/auth-id (:auth-id result))
                         (:reason result) (assoc :event/reason (:reason result)))
              card-tx {:card/id card-id
                       :card/held new-held
                       :card/open-balance new-open-balance}]
          (try
            @(d/transact conn (into [event-tx card-tx] (concat patch-txs fact-txs)))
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

    (facts-for-auth [_ card-id auth-id]
      (vec (facts-tied-to-auth (card-facts-by-tx (d/db conn) card-id) auth-id)))))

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
