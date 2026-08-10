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
        (p/append-result! this payload)))))
