(ns ledger.store.memory-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.memory :as mem]
            [ledger.store.protocol :as p]
            [ledger.domain.auth :as auth]
            [ledger.domain.clear :as clear]
            [ledger.domain.expire :as expire]
            [ledger.domain.settle :as settle]
            [ledger.domain.payment :as payment]
            [ledger.domain.dispute :as dispute]
            [ledger.domain.statement :as statement]
            [ledger.domain.projections :as proj]))

(defn- seed-store []
  (let [s (mem/create-store)]
    (p/seed-customer!
     s {:customer-id "cust-1"
        :account-id "acc-1"
        :billing-day 10
        :cards [{:card-id "card-1" :credit-limit 5000 :last4 "1234" :token "tok_1"}]})
    s))

(defn- auth-ctx [s event-id]
  {:event-id event-id :auth-id event-id :account-id "acc-1" :card-id "card-1"
   :amount 1000 :currency "BRL" :merchant {:name "X"}
   :account (p/get-account s "acc-1")
   :card (assoc (p/get-card s "card-1") :facts (p/card-facts s "card-1"))
   :prior-event-result (p/lookup-event s event-id)})

(deftest seed-and-authorize-idempotent
  (let [s (seed-store)
        d1 (auth/decide-auth (auth-ctx s "e1"))
        r1 (p/append-auth-result! s {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result d1})
        r2 (p/append-auth-result! s {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result d1})
        card (p/get-card s "card-1")]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))
    (is (= 1000 (:held card)))))

(deftest lifecycle-auth-clear-updates-held-and-open-balance
  (let [s (seed-store)
        auth-result (auth/decide-auth (auth-ctx s "e-auth"))
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1" :result auth-result})
        open-auth (p/find-open-auth s "card-1" "e-auth")]
    (is (= :open (:status open-auth)))
    (let [clear-result (clear/decide-clear
                        {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                         :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth})
          _ (p/append-result! s {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result clear-result})
          card (p/get-card s "card-1")
          cleared (p/find-clear s "card-1" "e-clear")]
      (is (= :cleared (:outcome clear-result)))
      (is (= 0 (:held card)))
      (is (= 1000 (:open-balance card)))
      (is (nil? (p/find-open-auth s "card-1" "e-auth")))
      (is (= :cleared (:fact-type cleared))))))

(deftest find-auth-returns-cleared-status
  (let [s (mem/create-store)]
    (p/seed-customer! s {:customer-id "c1" :account-id "acc-1" :billing-day 5
                         :cards [{:card-id "card-1" :credit-limit 5000 :last4 "1" :token "t"}]})
    (p/append-result! s {:event-id "e-a" :account-id "acc-1" :card-id "card-1"
                         :result {:outcome :authorized :auth-id "e-a"
                                  :facts-to-append [{:fact-type :authorized :auth-id "e-a" :amount 100 :status :open}]
                                  :card-projection-patch {:held-delta 100}}})
    (p/append-result! s {:event-id "e-c" :account-id "acc-1" :card-id "card-1"
                         :result {:outcome :cleared :auth-id "e-a"
                                  :facts-to-append [{:fact-type :cleared :auth-id "e-a" :clear-id "e-c" :amount 100}]
                                  :auth-patches [{:auth-id "e-a" :status :cleared}]
                                  :card-projection-patch {:held-delta -100 :open-balance-delta 100}}})
    (is (= :cleared (:status (p/find-auth s "card-1" "e-a"))))
    (is (nil? (p/find-open-auth s "card-1" "e-a")))))

(deftest find-auth-returns-declined-fact
  (let [s (seed-store)]
    (p/append-result! s {:event-id "e-d" :account-id "acc-1" :card-id "card-1"
                         :result {:outcome :declined :auth-id "e-d"
                                  :facts-to-append [{:fact-type :declined :auth-id "e-d" :amount 100
                                                     :reason :insufficient-limit}]
                                  :card-projection-patch {:held-delta 0}}})
    (is (= :declined (:fact-type (p/find-auth s "card-1" "e-d"))))
    (is (nil? (p/find-open-auth s "card-1" "e-d")))))

(deftest lifecycle-expire-releases-held
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth"))})
        open-auth (p/find-open-auth s "card-1" "e-auth")
        expire-result (expire/decide-expire
                       {:event-id "e-expire" :auth-id "e-auth" :prior-event-result nil
                        :open-auth open-auth})
        _ (p/append-result! s {:event-id "e-expire" :account-id "acc-1" :card-id "card-1" :result expire-result})
        card (p/get-card s "card-1")]
    (is (= :expired (:outcome expire-result)))
    (is (= 0 (:held card)))
    (is (= 0 (:open-balance card)))
    (is (nil? (p/find-open-auth s "card-1" "e-auth")))))

(deftest lifecycle-clear-idempotent-by-event-id
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth"))})
        open-auth (p/find-open-auth s "card-1" "e-auth")
        clear-ctx {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                   :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth}
        d1 (clear/decide-clear clear-ctx)
        r1 (p/append-result! s {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result d1})
        r2 (p/append-result! s {:event-id "e-clear" :account-id "acc-1" :card-id "card-1"
                                 :result (clear/decide-clear (assoc clear-ctx :prior-event-result r1))})
        card (p/get-card s "card-1")]
    (is (= r1 r2))
    (is (= 0 (:held card)))
    (is (= 1000 (:open-balance card)))))

(deftest clear-already-settled-finder
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth"))})
        open-auth (p/find-open-auth s "card-1" "e-auth")
        clear-result (clear/decide-clear
                      {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                       :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth})
        _ (p/append-result! s {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result clear-result})
        clear-fact (p/find-clear s "card-1" "e-clear")
        settle-result (settle/decide-settle
                       {:event-id "e-settle" :clear-id "e-clear" :prior-event-result nil
                        :clear-fact clear-fact :already-settled? false})]
    (is (false? (p/clear-already-settled? s "card-1" "e-clear")))
    (p/append-result! s {:event-id "e-settle" :account-id "acc-1" :card-id "card-1" :result settle-result})
    (is (true? (p/clear-already-settled? s "card-1" "e-clear")))))

(deftest list-cards-by-account-with-available
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth"))})
        cards (p/list-cards-by-account s "acc-1")
        card (first cards)
        facts (p/card-facts s "card-1")]
    (is (= 1 (count cards)))
    (is (= "card-1" (:card-id card)))
    (is (= 1000 (:held card)))
    (is (= 0 (:open-balance card)))
    (is (= 4000 (proj/available (:credit-limit card) facts)))))

(deftest list-account-ids-for-customer
  (let [s (seed-store)]
    (is (= ["acc-1"] (p/list-account-ids-for-customer s "cust-1")))
    (is (= [] (p/list-account-ids-for-customer s "unknown")))))

(deftest list-auth-ids-for-account
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth-1" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth-1"))})
        _ (p/append-result! s {:event-id "e-auth-2" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (assoc (auth-ctx s "e-auth-2")
                                                                :amount 500))})]
    (is (= ["e-auth-2" "e-auth-1"] (p/list-auth-ids-for-account s "acc-1" {})))
    (is (= ["e-auth-2" "e-auth-1"]
           (p/list-auth-ids-for-account s "acc-1" {:card-id "card-1"})))
    (is (= ["e-auth-2"] (p/list-auth-ids-for-account s "acc-1" {:limit 1 :offset 0})))
    (is (= ["e-auth-1"] (p/list-auth-ids-for-account s "acc-1" {:limit 1 :offset 1})))
    (is (= ["e-auth-2" "e-auth-1"]
           (p/list-auth-ids-for-account s "acc-1" {:status :authorized})))))

(deftest account-card-facts-after-two-auths
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth-1" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth-1"))})
        _ (p/append-result! s {:event-id "e-auth-2" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (assoc (auth-ctx s "e-auth-2")
                                                                :amount 500))})
        by-card (p/account-card-facts s "acc-1")]
    (is (>= (count (get by-card "card-1")) 2))))

(deftest facts-for-auth-timeline
  (let [s (seed-store)
        _ (p/append-result! s {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                               :result (auth/decide-auth (auth-ctx s "e-auth"))})
        open-auth (p/find-open-auth s "card-1" "e-auth")
        clear-result (clear/decide-clear
                      {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                       :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth})
        _ (p/append-result! s {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result clear-result})
        cleared (p/find-clear s "card-1" "e-clear")
        settle-result (settle/decide-settle
                       {:event-id "e-settle" :clear-id "e-clear" :prior-event-result nil
                        :clear-fact cleared :already-settled? false})
        _ (p/append-result! s {:event-id "e-settle" :account-id "acc-1" :card-id "card-1" :result settle-result})
        facts (p/facts-for-auth s "card-1" "e-auth")
        types (map :fact-type facts)]
    (is (= [:authorized :cleared :settled] types))
    (is (= :cleared (get-in (nth facts 0) [:status])))))

(defn- auth-and-clear!
  "Seeds an authorized+cleared amount on card-1, returns the clear-id."
  [s event-prefix amount]
  (let [auth-event (str event-prefix "-auth")
        clear-event (str event-prefix "-clear")]
    (p/append-result! s {:event-id auth-event :account-id "acc-1" :card-id "card-1"
                          :result (auth/decide-auth (assoc (auth-ctx s auth-event) :amount amount))})
    (let [open-auth (p/find-open-auth s "card-1" auth-event)
          clear-result (clear/decide-clear
                        {:event-id clear-event :auth-id auth-event :account-id "acc-1" :card-id "card-1"
                         :amount amount :currency "BRL" :prior-event-result nil :open-auth open-auth})]
      (p/append-result! s {:event-id clear-event :account-id "acc-1" :card-id "card-1" :result clear-result})
      clear-event)))

(deftest payment-reduces-open-balance
  (let [s (seed-store)
        _ (auth-and-clear! s "e1" 1000)
        pay-result (payment/decide-payment
                    {:event-id "e-pay" :amount 400 :card (p/get-card s "card-1") :prior-event-result nil})
        _ (p/append-result! s {:event-id "e-pay" :account-id "acc-1" :card-id "card-1" :result pay-result})
        card (p/get-card s "card-1")]
    (is (= :paid (:outcome pay-result)))
    (is (= 600 (:open-balance card)))
    (is (some #(= :payment (:fact-type %)) (p/card-facts s "card-1")))))

(deftest dispute-lifecycle-put-list-active-and-credit
  (let [s (seed-store)
        clear-id (auth-and-clear! s "e1" 1000)
        {:keys [card-id clear-fact]} (p/find-clear-by-id s "acc-1" clear-id)
        auth-status (p/auth-status-for-clear s card-id clear-id)
        open-result (dispute/decide-open-dispute
                     {:event-id "e-open" :dispute-id "d1" :clear-id clear-id
                      :clear-fact clear-fact :auth-status auth-status
                      :active-dispute (p/find-active-dispute-for-clear s "acc-1" clear-id)
                      :prior-event-result nil})
        _ (p/append-result! s {:event-id "e-open" :account-id "acc-1" :card-id card-id :result open-result})]
    (is (= "card-1" card-id))
    (is (= :cleared auth-status))
    (is (= :opened (:outcome open-result)))
    (is (= :open (:status (p/get-dispute s "d1"))))
    (is (= 1 (count (p/list-disputes-by-account s "acc-1"))))
    (is (some? (p/find-active-dispute-for-clear s "acc-1" clear-id)))
    (let [review-result (dispute/decide-start-review
                         {:event-id "e-review" :dispute-id "d1" :dispute (p/get-dispute s "d1")
                          :prior-event-result nil})
          _ (p/append-result! s {:event-id "e-review" :account-id "acc-1" :card-id card-id :result review-result})
          accept-result (dispute/decide-accept-dispute
                         {:event-id "e-accept" :dispute-id "d1" :dispute (p/get-dispute s "d1")
                          :prior-event-result nil})
          _ (p/append-result! s {:event-id "e-accept" :account-id "acc-1" :card-id card-id :result accept-result})
          card (p/get-card s "card-1")]
      (is (= :accepted (:status (p/get-dispute s "d1"))))
      (is (nil? (p/find-active-dispute-for-clear s "acc-1" clear-id)))
      (is (= 0 (:open-balance card)))
      (is (some #(= :dispute-credit (:fact-type %)) (p/card-facts s "card-1"))))))

(deftest close-statement-puts-statement-and-scopes-next-period
  (let [s (seed-store)
        _ (auth-and-clear! s "e1" 1000)
        _ (p/append-result! s {:event-id "e-pay" :account-id "acc-1" :card-id "card-1"
                               :result (payment/decide-payment
                                        {:event-id "e-pay" :amount 300
                                         :card (p/get-card s "card-1") :prior-event-result nil})})
        period-facts (p/open-period-facts s "acc-1")
        close-result (statement/decide-close-statement
                      {:event-id "e-close" :account-id "acc-1" :statement-id nil
                       :period-facts period-facts :prior-event-result nil})
        _ (p/append-result! s {:event-id "e-close" :account-id "acc-1" :card-id nil :result close-result})]
    (is (every? :card-id (filter #(= :cleared (:fact-type %)) period-facts)))
    (is (= :closed (:outcome close-result)))
    (is (= 700 (get-in close-result [:statement :total-due])))
    (let [stmt-id (get-in close-result [:statement :statement-id])]
      (is (= stmt-id (:statement-id (p/get-statement s stmt-id))))
      (is (= 1 (count (p/list-statements-by-account s "acc-1")))))
    (is (= [] (p/open-period-facts s "acc-1")))
    (let [_ (auth-and-clear! s "e2" 500)
          next-period (p/open-period-facts s "acc-1")]
      (is (= 1 (count (filter #(= :cleared (:fact-type %)) next-period))))
      (is (= 500 (:amount (first (filter #(= :cleared (:fact-type %)) next-period))))))))

(deftest close-statement-idempotent-by-event-id
  (let [s (seed-store)
        _ (auth-and-clear! s "e1" 1000)
        period-facts (p/open-period-facts s "acc-1")
        close-result (statement/decide-close-statement
                      {:event-id "e-close" :account-id "acc-1" :statement-id nil
                       :period-facts period-facts :prior-event-result nil})
        r1 (p/append-result! s {:event-id "e-close" :account-id "acc-1" :card-id nil :result close-result})
        r2 (p/append-result! s {:event-id "e-close" :account-id "acc-1" :card-id nil
                                 :result (statement/decide-close-statement
                                          {:event-id "e-close" :account-id "acc-1" :statement-id nil
                                           :period-facts period-facts :prior-event-result r1})})]
    (is (= r1 r2))
    (is (= 1 (count (p/list-statements-by-account s "acc-1"))))))

(deftest append-with-outbox-enqueues-pending
  (let [s (seed-store)
        d1 (auth/decide-auth (auth-ctx s "e-obx-1"))
        _ (p/append-result!
           s {:event-id "e-obx-1" :account-id "acc-1" :card-id "card-1" :result d1
              :outbox {:topic "ledger.auth.outcome"
                       :payload "{\"eventId\":\"e-obx-1\",\"accountId\":\"acc-1\",\"outcome\":\"authorized\"}"
                       :event-id "e-obx-1"}})
        pending (p/list-pending-outbox s)]
    (is (= 1 (count pending)))
    (is (= "ledger.auth.outcome" (:topic (first pending))))
    (is (= :pending (:status (first pending))))
    (is (= "e-obx-1" (:event-id (first pending))))
    (is (string? (:id (first pending))))
    (is (string? (:payload (first pending))))))

(deftest append-prior-event-does-not-enqueue-second-outbox
  (let [s (seed-store)
        d1 (auth/decide-auth (auth-ctx s "e-obx-2"))
        outbox {:topic "ledger.auth.outcome"
                :payload "{\"eventId\":\"e-obx-2\"}"
                :event-id "e-obx-2"}
        _ (p/append-result! s {:event-id "e-obx-2" :account-id "acc-1" :card-id "card-1"
                               :result d1 :outbox outbox})
        _ (p/append-result! s {:event-id "e-obx-2" :account-id "acc-1" :card-id "card-1"
                               :result d1 :outbox outbox})]
    (is (= 1 (count (p/list-pending-outbox s))))))

(deftest mark-outbox-published-removes-from-pending
  (let [s (seed-store)
        d1 (auth/decide-auth (auth-ctx s "e-obx-3"))
        _ (p/append-result!
           s {:event-id "e-obx-3" :account-id "acc-1" :card-id "card-1" :result d1
              :outbox {:topic "ledger.auth.outcome" :payload "{}" :event-id "e-obx-3"}})
        id (:id (first (p/list-pending-outbox s)))]
    (p/mark-outbox-published! s id)
    (is (empty? (p/list-pending-outbox s)))))

(deftest list-pending-outbox-oldest-first
  (let [s (seed-store)
        d1 (auth/decide-auth (auth-ctx s "e-a"))
        d2 (auth/decide-auth (assoc (auth-ctx s "e-b") :event-id "e-b" :auth-id "e-b"))]
    (p/append-result! s {:event-id "e-a" :account-id "acc-1" :card-id "card-1" :result d1
                         :outbox {:topic "ledger.auth.outcome" :payload "a" :event-id "e-a"}})
    (Thread/sleep 2)
    (p/append-result! s {:event-id "e-b" :account-id "acc-1" :card-id "card-1" :result d2
                         :outbox {:topic "ledger.auth.outcome" :payload "b" :event-id "e-b"}})
    (is (= ["e-a" "e-b"] (mapv :event-id (p/list-pending-outbox s))))))

(deftest list-pending-outbox-respects-limit
  (let [s (seed-store)
        d1 (auth/decide-auth (auth-ctx s "e-a"))
        d2 (auth/decide-auth (assoc (auth-ctx s "e-b") :event-id "e-b" :auth-id "e-b"))
        d3 (auth/decide-auth (assoc (auth-ctx s "e-c") :event-id "e-c" :auth-id "e-c"))]
    (p/append-result! s {:event-id "e-a" :account-id "acc-1" :card-id "card-1" :result d1
                         :outbox {:topic "ledger.auth.outcome" :payload "a" :event-id "e-a"}})
    (p/append-result! s {:event-id "e-b" :account-id "acc-1" :card-id "card-1" :result d2
                         :outbox {:topic "ledger.auth.outcome" :payload "b" :event-id "e-b"}})
    (p/append-result! s {:event-id "e-c" :account-id "acc-1" :card-id "card-1" :result d3
                         :outbox {:topic "ledger.auth.outcome" :payload "c" :event-id "e-c"}})
    (is (= 2 (count (p/list-pending-outbox s 2))))))
