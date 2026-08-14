(ns ledger.core.service
  (:require [clojure.string :as str]
            [ledger.store.protocol :as store]
            [ledger.domain.auth :as auth]
            [ledger.domain.clear :as clear]
            [ledger.domain.settle :as settle]
            [ledger.domain.expire :as expire]
            [ledger.domain.payment :as payment]
            [ledger.domain.dispute :as dispute]
            [ledger.domain.statement :as statement]
            [ledger.domain.read :as read]
            [ledger.core.locks :as locks]
            [ledger.outbox.envelope :as envelope]
            [ledger.telemetry :as tel]))

(defn create-service
  [fact-store]
  {:store fact-store
   :locks (locks/create-lock-table)})

(def ^:private retryable-reasons #{:auth-not-found :clear-not-found})

(defn retryable-decision?
  [result]
  (and (= :rejected (:outcome result))
       (contains? retryable-reasons (:reason result))))

(defn- persist-or-retry
  [st payload result]
  (if (retryable-decision? result)
    result
    (store/append-result! st (assoc payload :result result))))

(defn- without-card-writes
  "Keep the decision (idempotent event + outbox) but do not touch card facts
   or projections — used when the card is missing or belongs to another account."
  [decision]
  (assoc decision
         :facts-to-append []
         :auth-patches []
         :card-projection-patch {:held-delta 0 :open-balance-delta 0}))

(defn- card-not-found-rejection
  []
  {:outcome :rejected
   :reason :card-not-found
   :facts-to-append []
   :auth-patches []
   :card-projection-patch {:held-delta 0 :open-balance-delta 0}})

(defn- card-valid-for-account?
  [st card-id account-id]
  (when-let [card (store/get-card st card-id)]
    (when (= (:account-id card) account-id)
      card)))

(defn- dispute-forbidden-rejection
  [dispute-id]
  {:outcome :rejected
   :reason :forbidden
   :dispute-id dispute-id
   :facts-to-append []
   :auth-patches []
   :card-projection-patch {:held-delta 0 :open-balance-delta 0}})

(defn- missing-event-id-rejection
  []
  {:outcome :rejected
   :reason :missing-event-id
   :facts-to-append []
   :auth-patches []
   :card-projection-patch {:held-delta 0 :open-balance-delta 0}})

(defn- with-event-id
  "Writes dedupe on event-id; a blank one would bypass lookup-event/append-result!
   entirely, so reject before touching the store."
  [{:keys [event-id]} f]
  (if (str/blank? (str event-id))
    (missing-event-id-rejection)
    (f)))

(defn- with-apply-span!
  [span-name account-id f]
  (let [tel (tel/current)
        span-attrs {:account_id account-id :command span-name}
        metric-attrs {:command span-name}
        span (tel/start-span! tel span-name span-attrs)
        t0 (System/nanoTime)]
    (try
      (let [r (f)]
        (tel/end-span! tel span
                       (cond-> (assoc span-attrs :status :ok)
                         (:outcome r) (assoc :outcome (name (:outcome r)))))
        r)
      (catch Exception e
        (tel/end-span! tel span (assoc span-attrs :status :error :error (.getMessage e)))
        (throw e))
      (finally
        (tel/record-duration-ms! tel "ledger_core_apply_duration_seconds"
                                 (/ (double (- (System/nanoTime) t0)) 1e6)
                                 metric-attrs)))))

(defn seed!
  [service {:keys [account-id customer-id] :as seed}]
  (let [tel (tel/current)
        span-attrs {:account_id account-id :customer_id customer-id :command "ledger.seed"}
        span (tel/start-span! tel "ledger.seed" span-attrs)
        t0 (System/nanoTime)]
    (try
      (locks/with-account-lock
        (:locks service)
        account-id
        (fn []
          (when (store/get-account (:store service) account-id)
            (throw (ex-info "account already exists"
                            {:reason :account-already-exists :account-id account-id})))
          (store/seed-customer! (:store service) seed)))
      (tel/end-span! tel span (assoc span-attrs :status :ok))
      :ok
      (catch Exception e
        (tel/end-span! tel span (assoc span-attrs :status :error :error (.getMessage e)))
        (throw e))
      (finally
        (tel/record-duration-ms! tel "ledger_core_seed_duration_seconds"
                                 (/ (double (- (System/nanoTime) t0)) 1e6)
                                 {:command "ledger.seed"})))))

(defn apply-auth!
  [service {:keys [event-id account-id card-id] :as cmd}]
  (with-apply-span! "ledger.apply_auth" account-id
    (fn []
      (with-event-id
        cmd
        (fn []
          (locks/with-account-lock
            (:locks service)
            account-id
            (fn []
              (let [st (:store service)
                    prior (store/lookup-event st event-id)]
                (if prior
                  prior
                  (let [account (store/get-account st account-id)
                        card (card-valid-for-account? st card-id account-id)
                        decision (auth/decide-auth
                                  (assoc cmd
                                         :account account
                                         :card card
                                         :prior-event-result nil))
                        result (if card decision (without-card-writes decision))]
                    (store/append-auth-result!
                     st
                     {:event-id event-id
                      :account-id account-id
                      :card-id (when card card-id)
                      :result result
                      :outbox (envelope/for-auth event-id account-id result)})))))))))))

(defn apply-clear!
  [service {:keys [event-id account-id card-id auth-id] :as cmd}]
  (with-apply-span! "ledger.apply_clear" account-id
    (fn []
      (with-event-id
        cmd
        (fn []
          (locks/with-account-lock
            (:locks service)
            account-id
            (fn []
              (let [st (:store service)
                    prior (store/lookup-event st event-id)]
                (if prior
                  prior
                  (let [decision (if-not (card-valid-for-account? st card-id account-id)
                                   (card-not-found-rejection)
                                   (let [open-auth (store/find-auth st card-id auth-id)]
                                     (clear/decide-clear
                                      (assoc cmd
                                             :open-auth open-auth
                                             :prior-event-result nil))))]
                    (persist-or-retry
                     st
                     {:event-id event-id
                      :account-id account-id
                      :card-id card-id
                      :outbox (envelope/for-clear event-id account-id decision)}
                     decision)))))))))))

(defn apply-settle!
  [service {:keys [event-id account-id card-id clear-id] :as cmd}]
  (with-apply-span! "ledger.apply_settle" account-id
    (fn []
      (with-event-id
        cmd
        (fn []
          (locks/with-account-lock
            (:locks service)
            account-id
            (fn []
              (let [st (:store service)
                    prior (store/lookup-event st event-id)]
                (if prior
                  prior
                  (let [decision (if-not (card-valid-for-account? st card-id account-id)
                                   (card-not-found-rejection)
                                   (let [clear-fact (store/find-clear st card-id clear-id)
                                         already-settled? (store/clear-already-settled? st card-id clear-id)
                                         clear-event (when (nil? clear-fact)
                                                       (store/lookup-event st clear-id))]
                                     (settle/decide-settle
                                      (assoc cmd
                                             :clear-fact clear-fact
                                             :clear-event clear-event
                                             :already-settled? already-settled?
                                             :prior-event-result nil))))]
                    (persist-or-retry
                     st
                     {:event-id event-id
                      :account-id account-id
                      :card-id card-id
                      :outbox (envelope/for-settle event-id account-id decision)}
                     decision)))))))))))

(defn apply-expire!
  [service {:keys [event-id account-id card-id auth-id] :as cmd}]
  (with-apply-span! "ledger.apply_expire" account-id
    (fn []
      (with-event-id
        cmd
        (fn []
          (locks/with-account-lock
            (:locks service)
            account-id
            (fn []
              (let [st (:store service)
                    prior (store/lookup-event st event-id)]
                (if prior
                  prior
                  (let [decision (if-not (card-valid-for-account? st card-id account-id)
                                   (card-not-found-rejection)
                                   (let [open-auth (store/find-auth st card-id auth-id)]
                                     (expire/decide-expire
                                      (assoc cmd
                                             :open-auth open-auth
                                             :prior-event-result nil))))]
                    (persist-or-retry
                     st
                     {:event-id event-id
                      :account-id account-id
                      :card-id card-id
                      :outbox (envelope/for-expire event-id account-id decision)}
                     decision)))))))))))

(defn record-payment!
  [service {:keys [event-id account-id card-id] :as cmd}]
  (with-apply-span! "ledger.record_payment" account-id
    (fn []
      (with-event-id
        cmd
        (fn []
          (locks/with-account-lock
            (:locks service)
            account-id
            (fn []
              (let [st (:store service)
                    prior (store/lookup-event st event-id)]
                (if prior
                  prior
                  (let [card (card-valid-for-account? st card-id account-id)
                        decision (payment/decide-payment
                                  (assoc cmd :card card :prior-event-result nil))]
                    (store/append-result!
                     st
                     {:event-id event-id
                      :account-id account-id
                      :card-id card-id
                      :result decision
                      :outbox (envelope/for-payment event-id account-id card-id decision)})))))))))))

(defn open-dispute!
  [service {:keys [event-id account-id card-id clear-id dispute-id] :as cmd}]
  (with-apply-span! "ledger.open_dispute" account-id
    (fn []
      (with-event-id
        cmd
        (fn []
          (locks/with-account-lock
            (:locks service)
            account-id
            (fn []
              (let [st (:store service)
                    prior (store/lookup-event st event-id)]
                (if prior
                  prior
                  (let [did (or dispute-id (str (java.util.UUID/randomUUID)))
                        card (card-valid-for-account? st card-id account-id)
                        clear-fact (when card (store/find-clear st card-id clear-id))
                        auth-status (when card (store/auth-status-for-clear st card-id clear-id))
                        active-dispute (store/find-active-dispute-for-clear st account-id clear-id)
                        accepted-dispute (store/find-accepted-dispute-for-clear st account-id clear-id)
                        decision (if-not card
                                   (card-not-found-rejection)
                                   (dispute/decide-open-dispute
                                    (assoc cmd
                                           :dispute-id did
                                           :clear-fact clear-fact
                                           :auth-status auth-status
                                           :active-dispute active-dispute
                                           :accepted-dispute accepted-dispute
                                           :prior-event-result nil)))]
                    (store/append-result!
                     st
                     {:event-id event-id
                      :account-id account-id
                      :card-id card-id
                      :result decision
                      :outbox (envelope/for-dispute event-id account-id decision "open")})))))))))))

(defn- transition-dispute!
  [service span-name {:keys [event-id account-id dispute-id] :as cmd} decide-fn action]
  (with-apply-span! span-name account-id
    (fn []
      (with-event-id
        cmd
        (fn []
          (locks/with-account-lock
            (:locks service)
            account-id
            (fn []
              (let [st (:store service)
                    prior (store/lookup-event st event-id)]
                (if prior
                  prior
                  (let [dispute (store/get-dispute st dispute-id)
                        mismatched? (and dispute (not= (:account-id dispute) account-id))]
                    ;; Appending here would write the event against the *dispute owner's*
                    ;; card, so a forbidden caller must return before touching the store.
                    (if mismatched?
                      (dispute-forbidden-rejection dispute-id)
                      (let [decision (decide-fn (assoc cmd
                                                       :dispute dispute
                                                       :prior-event-result nil))]
                        (store/append-result!
                         st
                         {:event-id event-id
                          :account-id account-id
                          :card-id (:card-id dispute)
                          :result decision
                          :outbox (envelope/for-dispute event-id account-id decision action)})))))))))))))

(defn start-dispute-review!
  [service cmd]
  (transition-dispute! service "ledger.start_dispute_review" cmd dispute/decide-start-review "review"))

(defn accept-dispute!
  [service cmd]
  (transition-dispute! service "ledger.accept_dispute" cmd dispute/decide-accept-dispute "accept"))

(defn reject-dispute!
  [service cmd]
  (transition-dispute! service "ledger.reject_dispute" cmd dispute/decide-reject-dispute "reject"))

(defn close-statement!
  [service {:keys [event-id account-id] :as cmd}]
  (with-apply-span! "ledger.close_statement" account-id
    (fn []
      (with-event-id
        cmd
        (fn []
          (locks/with-account-lock
            (:locks service)
            account-id
            (fn []
              (let [st (:store service)
                    prior (store/lookup-event st event-id)]
                (if prior
                  prior
                  (let [period-facts (store/open-period-facts st account-id)
                        existing (store/get-statement st (statement/statement-id-for cmd))
                        decision (statement/decide-close-statement
                                  (assoc cmd
                                         :period-facts period-facts
                                         :existing-statement existing
                                         :prior-event-result nil))]
                    (store/append-result!
                     st
                     {:event-id event-id
                      :account-id account-id
                      :card-id nil
                      :result decision
                      :outbox (envelope/for-statement-close event-id account-id decision)})))))))))))

(defn list-statements
  [service account-id]
  (when (store/get-account (:store service) account-id)
    (store/list-statements-by-account (:store service) account-id)))

(defn get-statement
  [service account-id statement-id]
  (when (store/get-account (:store service) account-id)
    (let [statement (store/get-statement (:store service) statement-id)]
      (when (= account-id (:account-id statement))
        statement))))

(defn list-disputes
  [service account-id]
  (when (store/get-account (:store service) account-id)
    (store/list-disputes-by-account (:store service) account-id)))

(defn get-dispute
  [service account-id dispute-id]
  (when (store/get-account (:store service) account-id)
    (let [dispute (store/get-dispute (:store service) dispute-id)]
      (when (= account-id (:account-id dispute))
        dispute))))

(defn- card->view
  [_st card]
  {:card-id (:card-id card)
   :credit-limit (:credit-limit card)
   :held (:held card)
   :open-balance (:open-balance card)
   :available (- (:credit-limit card) (or (:held card) 0) (or (:open-balance card) 0))
   :status (:status card)
   :last4 (:last4 card)
   :token (:token card)})

(defn get-customer-me
  [service customer-id]
  (let [st (:store service)
        account-ids (store/list-account-ids-for-customer st customer-id)]
    (when (seq account-ids)
      {:customer-id customer-id
       :account-id (first account-ids)})))

(defn get-account-view
  [service account-id]
  (when-let [account (store/get-account (:store service) account-id)]
    (let [cards (store/list-cards-by-account (:store service) account-id)
          total-open-balance (reduce + 0 (map :open-balance cards))]
      (assoc account :total-open-balance total-open-balance))))

(defn list-card-views
  [service account-id]
  (when (store/get-account (:store service) account-id)
    (mapv #(card->view (:store service) %)
          (store/list-cards-by-account (:store service) account-id))))

(defn get-card-view
  [service account-id card-id]
  (when-let [card (card-valid-for-account? (:store service) card-id account-id)]
    (card->view (:store service) card)))

(defn- facts-for-auth-id [facts auth-id]
  (let [tied (filter #(= auth-id (:auth-id %)) facts)
        clear-id (:clear-id (some #(when (= :cleared (:fact-type %)) %) tied))]
    (filter (fn [f]
              (or (= auth-id (:auth-id f))
                  (and clear-id (= clear-id (:clear-id f)) (= :settled (:fact-type f)))))
            facts)))

(defn list-transactions
  [service account-id opts]
  (when (store/get-account (:store service) account-id)
    (let [st (:store service)
          facts-by-card (store/account-card-facts st account-id)
          auth-ids (store/list-auth-ids-for-account st account-id opts)]
      (vec (keep (fn [auth-id]
                   (some (fn [[_ facts]]
                           (when (seq (filter #(= auth-id (:auth-id %)) facts))
                             (read/build-transaction auth-id
                                                     (facts-for-auth-id facts auth-id))))
                         facts-by-card))
                 auth-ids)))))

(defn get-transaction
  [service account-id auth-id]
  (when (store/get-account (:store service) account-id)
    (some (fn [[_ facts]]
            (when (seq (filter #(= auth-id (:auth-id %)) facts))
              (read/build-transaction auth-id (facts-for-auth-id facts auth-id))))
          (store/account-card-facts (:store service) account-id))))
