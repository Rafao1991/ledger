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

(defn create-store []
  (let [state (atom {:accounts {} :cards {} :facts {} :events {}})]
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

      (find-open-auth [_ card-id auth-id]
        (find-fact (get-in @state [:facts card-id] [])
                   #(and (= :authorized (:fact-type %))
                         (= auth-id (:auth-id %))
                         (= :open (:status %)))))

      (find-clear [_ card-id clear-id]
        (find-fact (get-in @state [:facts card-id] [])
                   #(and (= :cleared (:fact-type %))
                         (= clear-id (:clear-id %)))))

      (clear-already-settled? [_ card-id clear-id]
        (boolean
         (find-fact (get-in @state [:facts card-id] [])
                    #(and (= :settled (:fact-type %))
                          (= clear-id (:clear-id %))))))

      (append-result! [_ {:keys [event-id card-id result]}]
        (let [prior (get-in @state [:events event-id])]
          (if prior
            prior
            (do
              (swap! state
                     (fn [st]
                       (let [existing (get-in st [:facts card-id] [])
                             patched (apply-auth-patches existing (:auth-patches result))
                             facts (vec (concat patched (:facts-to-append result)))
                             held-delta (get-in result [:card-projection-patch :held-delta] 0)
                             open-balance-delta (get-in result [:card-projection-patch :open-balance-delta] 0)]
                         (-> st
                             (assoc-in [:facts card-id] facts)
                             (assoc-in [:events event-id] result)
                             (update-in [:cards card-id :held] #(+ (or % 0) held-delta))
                             (update-in [:cards card-id :open-balance] #(+ (or % 0) open-balance-delta))))))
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

      (facts-for-auth [_ card-id auth-id]
        (vec (facts-tied-to-auth (get-in @state [:facts card-id] []) auth-id))))))
