(ns ledger.core.service-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [ledger.store.memory :as mem]
            [ledger.store.protocol :as store]
            [ledger.core.service :as svc]
            [ledger.telemetry :as tel]
            [ledger.telemetry.atom-store :as atom-store]))

(defn- seed-service []
  (let [store (mem/create-store)
        s (svc/create-service store)]
  (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
  {:store store :service s}))

(deftest apply-auth-blank-event-id-rejected
  (let [{:keys [service]} (seed-service)
        r (svc/apply-auth! service {:event-id "" :account-id "a1" :card-id "card-1"
                                    :amount 100 :currency "BRL"})]
    (is (= :missing-event-id (:reason r)))))

(deftest apply-auth-through-service
  (let [store (mem/create-store)
        s (svc/create-service store)
        _ (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                        :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
        r1 (svc/apply-auth! s {:event-id "e1" :account-id "a1" :card-id "card-1"
                               :amount 1500 :currency "BRL" :merchant {:name "Shop"}})
        r2 (svc/apply-auth! s {:event-id "e1" :account-id "a1" :card-id "card-1"
                               :amount 1500 :currency "BRL" :merchant {:name "Shop"}})]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))))

(deftest seed-refuses-existing-account
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e1" :account-id "a1" :card-id "card-1"
                                    :amount 100 :currency "BRL"})
        held-before (:held (store/get-card store "card-1"))
        facts-before (store/card-facts store "card-1")
        ex (try
             (svc/seed! service {:customer-id "c1" :account-id "a1" :billing-day 5
                                 :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
             nil
             (catch Exception e e))]
    (is (some? ex))
    (is (= :account-already-exists (:reason (ex-data ex))))
    (is (= held-before (:held (store/get-card store "card-1"))))
    (is (= facts-before (store/card-facts store "card-1")))))

(deftest apply-auth-emits-telemetry-span
  (let [tel-store (atom-store/create)]
    (try
      (tel/set-current! tel-store)
      (let [store (mem/create-store)
            s (svc/create-service store)
            _ (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                            :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
            _ (svc/apply-auth! s {:event-id "e-tel" :account-id "a1" :card-id "card-1"
                                  :amount 100 :currency "BRL" :merchant {:name "Shop"}})
            spans (atom-store/spans tel-store)
            apply-span (first (filter #(= "ledger.apply_auth" (:name %)) spans))]
        (is (seq spans))
        (is (= "ledger.apply_auth" (:name apply-span)))
        (is (= "a1" (get-in apply-span [:start-attrs :account_id])))
        (is (= "authorized" (get-in apply-span [:end-attrs :outcome])))
        (is (pos? (count (atom-store/durations tel-store)))))
      (finally
        (tel/reset-current!)))))

(deftest apply-auth-duration-omits-account-id
  (let [tel-store (atom-store/create)]
    (try
      (tel/set-current! tel-store)
      (let [store (mem/create-store)
            s (svc/create-service store)
            _ (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                            :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
            _ (svc/apply-auth! s {:event-id "e-tel" :account-id "a1" :card-id "card-1"
                                  :amount 100 :currency "BRL" :merchant {:name "Shop"}})
            dur (->> (atom-store/durations tel-store)
                     (filter #(= "ledger_core_apply_duration_seconds" (:name %)))
                     first)]
        (is (= "a1" (get-in (first (atom-store/spans tel-store)) [:start-attrs :account_id])))
        (is (= "ledger.apply_auth" (get-in dur [:attrs :command])))
        (is (not (contains? (:attrs dur) :account_id))))
      (finally
        (tel/reset-current!)))))

(deftest seed-emits-duration-without-account-id
  (let [tel-store (atom-store/create)]
    (try
      (tel/set-current! tel-store)
      (let [s (svc/create-service (mem/create-store))]
        (is (= :ok (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                                 :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})))
        (let [span (first (atom-store/spans tel-store))
              dur (->> (atom-store/durations tel-store)
                       (filter #(= "ledger_core_seed_duration_seconds" (:name %)))
                       first)]
          (is (= "ledger.seed" (:name span)))
          (is (= "a1" (get-in span [:start-attrs :account_id])))
          (is (some? dur))
          (is (not (contains? (:attrs dur) :account_id)))
          (is (not (contains? (:attrs dur) :customer_id)))))
      (finally
        (tel/reset-current!)))))

(deftest declines-when-card-belongs-to-other-account
  (let [store (mem/create-store)
        s (svc/create-service store)
        _ (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                        :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
        _ (svc/seed! s {:customer-id "c2" :account-id "a2" :billing-day 10 :cards []})
        facts-before (store/card-facts store "card-1")
        r (svc/apply-auth! s {:event-id "e2" :account-id "a2" :card-id "card-1"
                              :amount 100 :currency "BRL"})]
    (is (= :declined (:outcome r)))
    (is (= :card-not-found (:reason r)))
    (is (= facts-before (store/card-facts store "card-1")))
    (is (some? (store/lookup-event store "e2")))))

(deftest apply-auth-missing-card-does-not-create-card
  (let [{:keys [store service]} (seed-service)
        r (svc/apply-auth! service {:event-id "e-ghost" :account-id "a1" :card-id "ghost"
                                    :amount 100 :currency "BRL"})]
    (is (= :declined (:outcome r)))
    (is (= :card-not-found (:reason r)))
    (is (nil? (store/get-card store "ghost")))
    (is (empty? (store/card-facts store "ghost")))
    (is (some? (store/lookup-event store "e-ghost")))))

(deftest clear-of-declined-auth-is-auth-not-open-and-stored
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 9999 :currency "BRL"})
        r (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 9999 :currency "BRL"})]
    (is (= :declined (:outcome (store/lookup-event store "e-auth"))))
    (is (= :rejected (:outcome r)))
    (is (= :auth-not-open (:reason r)))
    (is (some? (store/lookup-event store "e-clear")))))

(deftest settle-after-amount-mismatch-clear-is-terminal
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL"})
        clear-r (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                           :auth-id "e-auth" :amount 999 :currency "BRL"})
        r (svc/apply-settle! service {:event-id "e-settle" :account-id "a1" :card-id "card-1"
                                      :clear-id "e-clear"})]
    (is (= :amount-mismatch (:reason clear-r)))
    (is (= :rejected (:outcome r)))
    (is (= :clear-rejected (:reason r)))
    (is (some? (store/lookup-event store "e-settle")))))

(deftest auth-clear-through-service
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        clear-r (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                           :auth-id "e-auth" :amount 1000 :currency "BRL"})
        card (store/get-card store "card-1")]
    (is (= :cleared (:outcome clear-r)))
    (is (= 0 (:held card)))
    (is (= 1000 (:open-balance card)))))

(deftest clear-settle-through-service
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                    :auth-id "e-auth" :amount 1000 :currency "BRL"})
        settle-r (svc/apply-settle! service {:event-id "e-settle" :account-id "a1" :card-id "card-1"
                                             :clear-id "e-clear"})
        card (store/get-card store "card-1")]
    (is (= :settled (:outcome settle-r)))
    (is (= 0 (:held card)))
    (is (= 1000 (:open-balance card)))
    (is (true? (store/clear-already-settled? store "card-1" "e-clear")))))

(deftest settle-before-clear-is-not-stored
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL"})
        r (svc/apply-settle! service {:event-id "e-settle" :account-id "a1" :card-id "card-1"
                                      :clear-id "e-clear"})]
    (is (= :rejected (:outcome r)))
    (is (= :clear-not-found (:reason r)))
    (is (nil? (store/lookup-event store "e-settle")))))

(deftest settle-redeliver-after-clear-succeeds
  (let [{:keys [store service]} (seed-service)
        cmd {:event-id "e-settle" :account-id "a1" :card-id "card-1" :clear-id "e-clear"}
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL"})
        _ (svc/apply-settle! service cmd)
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        r (svc/apply-settle! service cmd)]
    (is (= :settled (:outcome r)))
    (is (some? (store/lookup-event store "e-settle")))))

(deftest clear-before-auth-is-not-stored
  (let [{:keys [store service]} (seed-service)
        r (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})]
    (is (= :auth-not-found (:reason r)))
    (is (nil? (store/lookup-event store "e-clear")))))

(deftest second-clear-is-auth-not-open-and-stored
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL"})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        r (svc/apply-clear! service {:event-id "e-clear-2" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})]
    (is (= :auth-not-open (:reason r)))
    (is (some? (store/lookup-event store "e-clear-2")))))

(deftest auth-expire-through-service
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        expire-r (svc/apply-expire! service {:event-id "e-expire" :account-id "a1" :card-id "card-1"
                                              :auth-id "e-auth"})
        card (store/get-card store "card-1")]
    (is (= :expired (:outcome expire-r)))
    (is (= 0 (:held card)))
    (is (= 0 (:open-balance card)))))

(defn- seed-two-accounts [s]
  (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
  (svc/seed! s {:customer-id "c2" :account-id "a2" :billing-day 10 :cards []}))

(deftest clear-rejects-when-card-belongs-to-other-account
  (let [store (mem/create-store)
        service (svc/create-service store)
        _ (seed-two-accounts service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        before (store/get-card store "card-1")
        r (svc/apply-clear! service {:event-id "e-clear" :account-id "a2" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        after (store/get-card store "card-1")]
    (is (= :rejected (:outcome r)))
    (is (= :card-not-found (:reason r)))
    (is (= (:held before) (:held after)))
    (is (= (:open-balance before) (:open-balance after)))))

(deftest settle-rejects-when-card-belongs-to-other-account
  (let [store (mem/create-store)
        service (svc/create-service store)
        _ (seed-two-accounts service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        before (store/get-card store "card-1")
        r (svc/apply-settle! service {:event-id "e-settle" :account-id "a2" :card-id "card-1"
                                      :clear-id "e-clear"})
        after (store/get-card store "card-1")]
    (is (= :rejected (:outcome r)))
    (is (= :card-not-found (:reason r)))
    (is (= (:held before) (:held after)))
    (is (= (:open-balance before) (:open-balance after)))))

(deftest expire-rejects-when-card-belongs-to-other-account
  (let [store (mem/create-store)
        service (svc/create-service store)
        _ (seed-two-accounts service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        before (store/get-card store "card-1")
        r (svc/apply-expire! service {:event-id "e-expire" :account-id "a2" :card-id "card-1"
                                      :auth-id "e-auth"})
        after (store/get-card store "card-1")]
    (is (= :rejected (:outcome r)))
    (is (= :card-not-found (:reason r)))
    (is (= (:held before) (:held after)))
    (is (= (:open-balance before) (:open-balance after)))))

(deftest get-customer-me
  (let [{:keys [service]} (seed-service)]
    (is (= {:customer-id "c1" :account-id "a1"}
           (svc/get-customer-me service "c1")))
    (is (nil? (svc/get-customer-me service "missing")))))

(deftest get-account-view
  (let [{:keys [service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        view (svc/get-account-view service "a1")]
    (is (= "a1" (:account-id view)))
    (is (= "c1" (:customer-id view)))
    (is (= 5 (:billing-day view)))
    (is (= :active (:status view)))
    (is (= 1000 (:total-open-balance view)))
    (is (nil? (svc/get-account-view service "missing")))))

(deftest card-views
  (let [{:keys [service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1500 :currency "BRL" :merchant {:name "Shop"}})
        cards (svc/list-card-views service "a1")
        card (svc/get-card-view service "a1" "card-1")]
    (is (= 1 (count cards)))
    (is (= 1500 (:held (first cards))))
    (is (= 1500 (:available (first cards))))
    (is (= (:held card) (:held (first cards))))
    (is (nil? (svc/get-card-view service "a1" "missing")))
    (is (nil? (svc/get-card-view service "a2" "card-1")))
    (is (nil? (svc/list-card-views service "missing")))))

(deftest card-view-available-matches-projections
  (let [{:keys [service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-100" :account-id "a1" :card-id "card-1"
                                    :amount 100 :currency "BRL"})
        card (svc/get-card-view service "a1" "card-1")]
    (is (= 100 (:held card)))
    (is (= 0 (:open-balance card)))
    (is (= 2900 (:available card)))))

(deftest transaction-reads
  (let [{:keys [service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        txs (svc/list-transactions service "a1" {})
        tx (svc/get-transaction service "a1" "e-auth")]
    (is (= 1 (count txs)))
    (is (= :cleared (:status (first txs))))
    (is (= "e-clear" (:clear-id tx)))
    (is (nil? (svc/get-transaction service "a1" "missing")))
    (is (nil? (svc/list-transactions service "missing" {})))))

(deftest list-transactions-two-auths
  (let [{:keys [service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth-1" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-auth! service {:event-id "e-auth-2" :account-id "a1" :card-id "card-1"
                                    :amount 500 :currency "BRL" :merchant {:name "Shop"}})
        txs (svc/list-transactions service "a1" {})]
    (is (= 2 (count txs)))
    (is (= ["e-auth-2" "e-auth-1"] (mapv :auth-id txs)))
    (is (= #{:authorized} (set (map :status txs))))))

(deftest record-payment-through-service
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        pay-r1 (svc/record-payment! service {:event-id "e-pay" :account-id "a1" :card-id "card-1"
                                             :amount 400 :currency "BRL"})
        pay-r2 (svc/record-payment! service {:event-id "e-pay" :account-id "a1" :card-id "card-1"
                                             :amount 400 :currency "BRL"})
        card (store/get-card store "card-1")]
    (is (= :paid (:outcome pay-r1)))
    (is (= pay-r1 pay-r2))
    (is (= 600 (:open-balance card)))))

(deftest record-payment-rejects-when-card-belongs-to-other-account
  (let [store (mem/create-store)
        service (svc/create-service store)
        _ (seed-two-accounts service)
        r (svc/record-payment! service {:event-id "e-pay" :account-id "a2" :card-id "card-1"
                                        :amount 100 :currency "BRL"})]
    (is (= :rejected (:outcome r)))
    (is (= :card-not-found (:reason r)))))

(deftest dispute-open-review-accept-through-service
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        open-r (svc/open-dispute! service {:event-id "e-open" :account-id "a1" :card-id "card-1"
                                           :clear-id "e-clear"})
        dispute-id (:dispute-id open-r)
        review-r (svc/start-dispute-review! service {:event-id "e-review" :account-id "a1"
                                                      :dispute-id dispute-id})
        accept-r (svc/accept-dispute! service {:event-id "e-accept" :account-id "a1"
                                               :dispute-id dispute-id})
        card (store/get-card store "card-1")]
    (is (= :opened (:outcome open-r)))
    (is (some? dispute-id))
    (is (= :under-review (:outcome review-r)))
    (is (= :accepted (:outcome accept-r)))
    (is (= 0 (:open-balance card)))
    (is (= dispute-id (:dispute-id (svc/get-dispute service "a1" dispute-id))))
    (is (= :accepted (:status (svc/get-dispute service "a1" dispute-id))))))

(deftest accept-dispute-after-partial-payment-is-customer-credit
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        _ (svc/record-payment! service {:event-id "e-pay" :account-id "a1" :card-id "card-1"
                                        :amount 400 :currency "BRL"})
        open-r (svc/open-dispute! service {:event-id "e-open" :account-id "a1" :card-id "card-1"
                                           :clear-id "e-clear"})
        dispute-id (:dispute-id open-r)
        _ (svc/start-dispute-review! service {:event-id "e-review" :account-id "a1"
                                              :dispute-id dispute-id})
        accept-r (svc/accept-dispute! service {:event-id "e-accept" :account-id "a1"
                                               :dispute-id dispute-id})
        card (store/get-card store "card-1")
        view (svc/get-card-view service "a1" "card-1")
        facts (store/card-facts store "card-1")
        close-r (svc/close-statement! service {:event-id "e-close" :account-id "a1"})
        spend (svc/apply-auth! service {:event-id "e-auth-credit" :account-id "a1"
                                        :card-id "card-1" :amount 3400 :currency "BRL"})
        over (svc/apply-auth! service {:event-id "e-auth-over" :account-id "a1"
                                       :card-id "card-1" :amount 1 :currency "BRL"})]
    (is (= :accepted (:outcome accept-r)))
    (is (= -400 (:open-balance card)))
    (is (= 3400 (:available view)))
    (is (= 1000 (:amount (some #(when (= :dispute-credit (:fact-type %)) %) facts))))
    (is (= -400 (get-in close-r [:statement :total-due])))
    (is (= :authorized (:outcome spend)))
    (is (= :declined (:outcome over)))
    (is (= :insufficient-limit (:reason over)))))

(deftest dispute-reject-through-service
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        open-r (svc/open-dispute! service {:event-id "e-open" :account-id "a1" :card-id "card-1"
                                           :clear-id "e-clear"})
        dispute-id (:dispute-id open-r)
        _ (svc/start-dispute-review! service {:event-id "e-review" :account-id "a1"
                                              :dispute-id dispute-id})
        reject-r (svc/reject-dispute! service {:event-id "e-reject" :account-id "a1"
                                               :dispute-id dispute-id})
        card (store/get-card store "card-1")]
    (is (= :rejected (:outcome reject-r)))
    (is (= 1000 (:open-balance card)))
    (is (= 1 (count (svc/list-disputes service "a1"))))))

(defn- cleared-service
  "Seeded service with 1000 authorized+cleared on card-1 of account a1."
  []
  (let [{:keys [store service]} (seed-service)]
    (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                              :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
    (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                               :auth-id "e-auth" :amount 1000 :currency "BRL"})
    {:store store :service service}))

(defn- accept-dispute-cycle!
  [service suffix]
  (let [open-r (svc/open-dispute! service {:event-id (str "e-open" suffix) :account-id "a1"
                                           :card-id "card-1" :clear-id "e-clear"})
        dispute-id (:dispute-id open-r)]
    (svc/start-dispute-review! service {:event-id (str "e-review" suffix) :account-id "a1"
                                        :dispute-id dispute-id})
    (svc/accept-dispute! service {:event-id (str "e-accept" suffix) :account-id "a1"
                                  :dispute-id dispute-id})
    open-r))

(deftest second-dispute-on-accepted-clear-is-rejected
  (let [{:keys [store service]} (cleared-service)
        _ (accept-dispute-cycle! service "-1")
        after-first (store/get-card store "card-1")
        retry (svc/open-dispute! service {:event-id "e-open-2" :account-id "a1"
                                          :card-id "card-1" :clear-id "e-clear"})
        after-retry (store/get-card store "card-1")]
    (is (= 0 (:open-balance after-first)))
    (is (= :rejected (:outcome retry)))
    (is (= :clear-already-disputed (:reason retry)))
    (is (= 0 (:open-balance after-retry)))
    (is (= 1 (count (svc/list-disputes service "a1"))))))

(deftest plan-04-writes-reject-blank-event-id
  (let [{:keys [store service]} (cleared-service)
        blank-cmds [[svc/record-payment! {:event-id nil :account-id "a1" :card-id "card-1"
                                          :amount 100 :currency "BRL"}]
                    [svc/record-payment! {:event-id "" :account-id "a1" :card-id "card-1"
                                          :amount 100 :currency "BRL"}]
                    [svc/open-dispute! {:event-id "  " :account-id "a1" :card-id "card-1"
                                        :clear-id "e-clear"}]
                    [svc/start-dispute-review! {:event-id nil :account-id "a1" :dispute-id "d1"}]
                    [svc/accept-dispute! {:event-id nil :account-id "a1" :dispute-id "d1"}]
                    [svc/reject-dispute! {:event-id nil :account-id "a1" :dispute-id "d1"}]
                    [svc/close-statement! {:event-id nil :account-id "a1"}]]
        results (mapv (fn [[f cmd]] (f service cmd)) blank-cmds)
        card (store/get-card store "card-1")]
    (is (every? #(= :rejected (:outcome %)) results))
    (is (every? #(= :missing-event-id (:reason %)) results))
    (is (= 1000 (:open-balance card)))
    (is (empty? (svc/list-disputes service "a1")))
    (is (empty? (svc/list-statements service "a1")))))

(deftest dispute-transition-across-accounts-appends-nothing
  (let [store (mem/create-store)
        service (svc/create-service store)
        _ (svc/seed! service {:customer-id "c1" :account-id "a1" :billing-day 5
                              :cards [{:card-id "card-1" :credit-limit 3000 :last4 "1" :token "t"}]})
        _ (svc/seed! service {:customer-id "c2" :account-id "a2" :billing-day 5
                              :cards [{:card-id "card-2" :credit-limit 3000 :last4 "2" :token "t"}]})
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        dispute-id (:dispute-id (svc/open-dispute! service {:event-id "e-open" :account-id "a1"
                                                            :card-id "card-1" :clear-id "e-clear"}))
        facts-before (store/card-facts store "card-1")
        r (svc/start-dispute-review! service {:event-id "e-forbidden" :account-id "a2"
                                              :dispute-id dispute-id})]
    (is (= :rejected (:outcome r)))
    (is (= :forbidden (:reason r)))
    (is (nil? (store/lookup-event store "e-forbidden")))
    (is (= facts-before (store/card-facts store "card-1")))
    (is (= :open (:status (svc/get-dispute service "a1" dispute-id))))))

(deftest close-statement-does-not-overwrite-existing-statement
  (let [{:keys [service]} (cleared-service)
        first-close (svc/close-statement! service {:event-id "e-close-1" :account-id "a1"
                                                   :statement-id "stmt-1"})
        _ (svc/apply-auth! service {:event-id "e-auth-2" :account-id "a1" :card-id "card-1"
                                    :amount 500 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear-2" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth-2" :amount 500 :currency "BRL"})
        second-close (svc/close-statement! service {:event-id "e-close-2" :account-id "a1"
                                                    :statement-id "stmt-1"})
        stored (svc/get-statement service "a1" "stmt-1")]
    (is (= :closed (:outcome first-close)))
    (is (= :rejected (:outcome second-close)))
    (is (= :statement-already-exists (:reason second-close)))
    (is (= 1000 (:total-due stored)))
    (is (= 1 (count (svc/list-statements service "a1"))))))

(deftest close-statement-through-service
  (let [{:keys [service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-auth" :account-id "a1" :card-id "card-1"
                                    :amount 1000 :currency "BRL" :merchant {:name "Shop"}})
        _ (svc/apply-clear! service {:event-id "e-clear" :account-id "a1" :card-id "card-1"
                                     :auth-id "e-auth" :amount 1000 :currency "BRL"})
        close-r1 (svc/close-statement! service {:event-id "e-close" :account-id "a1"})
        close-r2 (svc/close-statement! service {:event-id "e-close" :account-id "a1"})
        statement-id (get-in close-r1 [:statement :statement-id])
        statements (svc/list-statements service "a1")]
    (is (= :closed (:outcome close-r1)))
    (is (= close-r1 close-r2))
    (is (= 1000 (get-in close-r1 [:statement :total-due])))
    (is (= 1 (count statements)))
    (is (= statement-id (:statement-id (svc/get-statement service "a1" statement-id))))))

(deftest apply-auth-enqueues-outbox
  (let [{:keys [store service]} (seed-service)
        _ (svc/apply-auth! service {:event-id "e-obx" :account-id "a1" :card-id "card-1"
                                    :amount 100 :currency "BRL" :auth-id "e-obx"})
        pending (store/list-pending-outbox store)
        body (json/read-str (:payload (first pending)))]
    (is (= 1 (count pending)))
    (is (= "ledger.auth.outcome" (:topic (first pending))))
    (is (= "authorized" (get body "outcome")))
    (is (= "e-obx" (get body "eventId")))))

(deftest apply-auth-prior-event-does-not-enqueue-again
  (let [{:keys [store service]} (seed-service)
        cmd {:event-id "e-obx2" :account-id "a1" :card-id "card-1"
             :amount 100 :currency "BRL" :auth-id "e-obx2"}
        _ (svc/apply-auth! service cmd)
        _ (svc/apply-auth! service cmd)]
    (is (= 1 (count (store/list-pending-outbox store))))))

(deftest seed-does-not-enqueue-outbox
  (let [store (mem/create-store)
        s (svc/create-service store)
        _ (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                        :cards [{:card-id "card-1" :credit-limit 3000 :last4 "4242" :token "t"}]})]
    (is (empty? (store/list-pending-outbox store)))))

(deftest declined-auth-still-enqueues-outbox
  (let [store (mem/create-store)
        s (svc/create-service store)
        _ (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                        :cards [{:card-id "card-1" :credit-limit 100 :last4 "4242" :token "t"}]})
        r (svc/apply-auth! s {:event-id "e-dec" :account-id "a1" :card-id "card-1"
                              :amount 9999 :currency "BRL" :auth-id "e-dec"})
        pending (store/list-pending-outbox store)
        body (json/read-str (:payload (first pending)))]
    (is (= :declined (:outcome r)))
    (is (= 1 (count pending)))
    (is (= "declined" (get body "outcome")))))

(deftest open-dispute-enqueues-outbox
  (let [{:keys [store service]} (cleared-service)
        _ (svc/open-dispute! service {:event-id "e-open-obx" :account-id "a1" :card-id "card-1"
                                      :clear-id "e-clear"})
        pending (store/list-pending-outbox store)
        dispute-entries (filter #(= "ledger.dispute.outcome" (:topic %)) pending)
        body (json/read-str (:payload (first dispute-entries)))]
    (is (pos? (count dispute-entries)))
    (is (= "open" (get body "action")))
    (is (= "opened" (get body "outcome")))))
