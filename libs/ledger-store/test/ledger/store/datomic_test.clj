(ns ledger.store.datomic-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.datomic :as dstore]
            [ledger.store.protocol :as p]
            [ledger.domain.auth :as auth]
            [ledger.domain.clear :as clear]
            [ledger.domain.settle :as settle]
            [ledger.domain.payment :as payment]
            [ledger.domain.dispute :as dispute]
            [ledger.domain.statement :as statement]
            [ledger.domain.projections :as proj]
            [datomic.api :as d]))

(defn- fresh-store [uri-suffix]
  (let [uri (str "datomic:mem://ledger-test-" uri-suffix)]
    (d/delete-database uri)
    (d/create-database uri)
    (dstore/connect-mem uri)))

(defn- seed-store [store]
  (p/seed-customer!
   store {:customer-id "cust-1"
          :account-id "acc-1"
          :billing-day 10
          :cards [{:card-id "card-1" :credit-limit 5000 :last4 "1234" :token "tok_1"}]})
  store)

(defn- auth-ctx [s event-id]
  {:event-id event-id :auth-id event-id :account-id "acc-1" :card-id "card-1"
   :amount 1000 :currency "BRL" :merchant {:name "X"}
   :account (p/get-account s "acc-1")
   :card (assoc (p/get-card s "card-1") :facts (p/card-facts s "card-1"))
   :prior-event-result (p/lookup-event s event-id)})

(deftest datomic-auth-idempotent
  (let [store (seed-store (fresh-store "01"))
        decision (auth/decide-auth (auth-ctx store "e1"))
        r1 (p/append-auth-result! store {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result decision})
        r2 (p/append-auth-result! store {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result decision})]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))
    (is (= 1000 (:held (p/get-card store "card-1"))))))

(deftest datomic-lifecycle-auth-clear-settle
  (let [store (seed-store (fresh-store "02"))
        auth-result (auth/decide-auth (auth-ctx store "e-auth"))
        _ (p/append-result! store {:event-id "e-auth" :account-id "acc-1" :card-id "card-1" :result auth-result})
        open-auth (p/find-open-auth store "card-1" "e-auth")]
    (is (= :open (:status open-auth)))
    (let [clear-result (clear/decide-clear
                        {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                         :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth})
          _ (p/append-result! store {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result clear-result})
          card (p/get-card store "card-1")
          cleared (p/find-clear store "card-1" "e-clear")]
      (is (= :cleared (:outcome clear-result)))
      (is (= 0 (:held card)))
      (is (= 1000 (:open-balance card)))
      (is (nil? (p/find-open-auth store "card-1" "e-auth")))
      (is (= :cleared (:fact-type cleared)))
      (let [settle-result (settle/decide-settle
                           {:event-id "e-settle" :clear-id "e-clear" :prior-event-result nil
                            :clear-fact cleared :already-settled? false})
            _ (p/append-result! store {:event-id "e-settle" :account-id "acc-1" :card-id "card-1"
                                        :result settle-result})]
        (is (= :settled (:outcome settle-result)))
        (is (true? (p/clear-already-settled? store "card-1" "e-clear")))))))

(deftest find-auth-returns-cleared-status
  (let [s (seed-store (fresh-store "find-auth-1"))]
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
  (let [s (seed-store (fresh-store "find-auth-declined"))]
    (p/append-result! s {:event-id "e-d" :account-id "acc-1" :card-id "card-1"
                         :result {:outcome :declined :auth-id "e-d"
                                  :facts-to-append [{:fact-type :declined :auth-id "e-d" :amount 100
                                                     :reason :insufficient-limit}]
                                  :card-projection-patch {:held-delta 0}}})
    (is (= :declined (:fact-type (p/find-auth s "card-1" "e-d"))))
    (is (nil? (p/find-open-auth s "card-1" "e-d")))))

(deftest datomic-lifecycle-clear-idempotent-by-event-id
  (let [store (seed-store (fresh-store "03"))
        _ (p/append-result! store {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                                    :result (auth/decide-auth (auth-ctx store "e-auth"))})
        open-auth (p/find-open-auth store "card-1" "e-auth")
        clear-ctx {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                   :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth}
        d1 (clear/decide-clear clear-ctx)
        r1 (p/append-result! store {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result d1})
        r2 (p/append-result! store {:event-id "e-clear" :account-id "acc-1" :card-id "card-1"
                                    :result (clear/decide-clear (assoc clear-ctx :prior-event-result r1))})
        card (p/get-card store "card-1")]
    (is (= r1 r2))
    (is (= 0 (:held card)))
    (is (= 1000 (:open-balance card)))))

(deftest datomic-list-cards-by-account-with-available
  (let [store (seed-store (fresh-store "04"))
        _ (p/append-result! store {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                                    :result (auth/decide-auth (auth-ctx store "e-auth"))})
        cards (p/list-cards-by-account store "acc-1")
        card (first cards)
        facts (p/card-facts store "card-1")]
    (is (= 1 (count cards)))
    (is (= "card-1" (:card-id card)))
    (is (= 1000 (:held card)))
    (is (= 0 (:open-balance card)))
    (is (= 4000 (proj/available (:credit-limit card) facts)))))

(deftest datomic-list-account-ids-for-customer
  (let [store (seed-store (fresh-store "05"))]
    (is (= ["acc-1"] (p/list-account-ids-for-customer store "cust-1")))
    (is (= [] (p/list-account-ids-for-customer store "unknown")))))

(deftest datomic-list-auth-ids-for-account
  (let [store (seed-store (fresh-store "06"))
        _ (p/append-result! store {:event-id "e-auth-1" :account-id "acc-1" :card-id "card-1"
                                    :result (auth/decide-auth (auth-ctx store "e-auth-1"))})
        _ (p/append-result! store {:event-id "e-auth-2" :account-id "acc-1" :card-id "card-1"
                                    :result (auth/decide-auth (assoc (auth-ctx store "e-auth-2")
                                                                     :amount 500))})]
    (is (= ["e-auth-2" "e-auth-1"] (p/list-auth-ids-for-account store "acc-1" {})))
    (is (= ["e-auth-2" "e-auth-1"]
           (p/list-auth-ids-for-account store "acc-1" {:card-id "card-1"})))
    (is (= ["e-auth-2"] (p/list-auth-ids-for-account store "acc-1" {:limit 1 :offset 0})))
    (is (= ["e-auth-1"] (p/list-auth-ids-for-account store "acc-1" {:limit 1 :offset 1})))
    (is (= ["e-auth-2" "e-auth-1"]
           (p/list-auth-ids-for-account store "acc-1" {:status :authorized})))))

(deftest datomic-account-card-facts-after-two-auths
  (let [store (seed-store (fresh-store "acf-1"))
        _ (p/append-result! store {:event-id "e-auth-1" :account-id "acc-1" :card-id "card-1"
                                    :result (auth/decide-auth (auth-ctx store "e-auth-1"))})
        _ (p/append-result! store {:event-id "e-auth-2" :account-id "acc-1" :card-id "card-1"
                                    :result (auth/decide-auth (assoc (auth-ctx store "e-auth-2")
                                                                     :amount 500))})
        by-card (p/account-card-facts store "acc-1")]
    (is (>= (count (get by-card "card-1")) 2))))

(deftest datomic-facts-for-auth-timeline
  (let [store (seed-store (fresh-store "07"))
        _ (p/append-result! store {:event-id "e-auth" :account-id "acc-1" :card-id "card-1"
                                    :result (auth/decide-auth (auth-ctx store "e-auth"))})
        open-auth (p/find-open-auth store "card-1" "e-auth")
        clear-result (clear/decide-clear
                      {:event-id "e-clear" :auth-id "e-auth" :account-id "acc-1" :card-id "card-1"
                       :amount 1000 :currency "BRL" :prior-event-result nil :open-auth open-auth})
        _ (p/append-result! store {:event-id "e-clear" :account-id "acc-1" :card-id "card-1" :result clear-result})
        cleared (p/find-clear store "card-1" "e-clear")
        settle-result (settle/decide-settle
                       {:event-id "e-settle" :clear-id "e-clear" :prior-event-result nil
                        :clear-fact cleared :already-settled? false})
        _ (p/append-result! store {:event-id "e-settle" :account-id "acc-1" :card-id "card-1" :result settle-result})
        facts (p/facts-for-auth store "card-1" "e-auth")
        types (map :fact-type facts)]
    (is (= [:authorized :cleared :settled] types))
    (is (= :cleared (get-in (nth facts 0) [:status])))))

(defn- auth-and-clear!
  "Seeds an authorized+cleared amount on card-1, returns the clear-id."
  [store event-prefix amount]
  (let [auth-event (str event-prefix "-auth")
        clear-event (str event-prefix "-clear")]
    (p/append-result! store {:event-id auth-event :account-id "acc-1" :card-id "card-1"
                              :result (auth/decide-auth (assoc (auth-ctx store auth-event) :amount amount))})
    (let [open-auth (p/find-open-auth store "card-1" auth-event)
          clear-result (clear/decide-clear
                        {:event-id clear-event :auth-id auth-event :account-id "acc-1" :card-id "card-1"
                         :amount amount :currency "BRL" :prior-event-result nil :open-auth open-auth})]
      (p/append-result! store {:event-id clear-event :account-id "acc-1" :card-id "card-1" :result clear-result})
      clear-event)))

(deftest datomic-payment-reduces-open-balance
  (let [store (seed-store (fresh-store "08"))
        _ (auth-and-clear! store "e1" 1000)
        pay-result (payment/decide-payment
                    {:event-id "e-pay" :amount 400 :card (p/get-card store "card-1") :prior-event-result nil})
        _ (p/append-result! store {:event-id "e-pay" :account-id "acc-1" :card-id "card-1" :result pay-result})
        card (p/get-card store "card-1")]
    (is (= :paid (:outcome pay-result)))
    (is (= 600 (:open-balance card)))
    (is (some #(= :payment (:fact-type %)) (p/card-facts store "card-1")))))

(deftest datomic-dispute-lifecycle-put-list-active-and-credit
  (let [store (seed-store (fresh-store "09"))
        clear-id (auth-and-clear! store "e1" 1000)
        {:keys [card-id clear-fact]} (p/find-clear-by-id store "acc-1" clear-id)
        auth-status (p/auth-status-for-clear store card-id clear-id)
        open-result (dispute/decide-open-dispute
                     {:event-id "e-open" :dispute-id "d1" :clear-id clear-id
                      :clear-fact clear-fact :auth-status auth-status
                      :active-dispute (p/find-active-dispute-for-clear store "acc-1" clear-id)
                      :prior-event-result nil})
        _ (p/append-result! store {:event-id "e-open" :account-id "acc-1" :card-id card-id :result open-result})]
    (is (= "card-1" card-id))
    (is (= :cleared auth-status))
    (is (= :opened (:outcome open-result)))
    (is (= :open (:status (p/get-dispute store "d1"))))
    (is (= 1 (count (p/list-disputes-by-account store "acc-1"))))
    (is (some? (p/find-active-dispute-for-clear store "acc-1" clear-id)))
    (let [review-result (dispute/decide-start-review
                         {:event-id "e-review" :dispute-id "d1" :dispute (p/get-dispute store "d1")
                          :prior-event-result nil})
          _ (p/append-result! store {:event-id "e-review" :account-id "acc-1" :card-id card-id :result review-result})
          accept-result (dispute/decide-accept-dispute
                         {:event-id "e-accept" :dispute-id "d1" :dispute (p/get-dispute store "d1")
                          :prior-event-result nil})
          _ (p/append-result! store {:event-id "e-accept" :account-id "acc-1" :card-id card-id :result accept-result})
          card (p/get-card store "card-1")]
      (is (= :accepted (:status (p/get-dispute store "d1"))))
      (is (nil? (p/find-active-dispute-for-clear store "acc-1" clear-id)))
      (is (= 0 (:open-balance card)))
      (is (some #(= :dispute-credit (:fact-type %)) (p/card-facts store "card-1"))))))

(deftest datomic-close-statement-puts-statement-and-scopes-next-period
  (let [store (seed-store (fresh-store "10"))
        _ (auth-and-clear! store "e1" 1000)
        _ (p/append-result! store {:event-id "e-pay" :account-id "acc-1" :card-id "card-1"
                                    :result (payment/decide-payment
                                             {:event-id "e-pay" :amount 300
                                              :card (p/get-card store "card-1") :prior-event-result nil})})
        period-facts (p/open-period-facts store "acc-1")
        close-result (statement/decide-close-statement
                      {:event-id "e-close" :account-id "acc-1" :statement-id nil
                       :period-facts period-facts :prior-event-result nil})
        _ (p/append-result! store {:event-id "e-close" :account-id "acc-1" :card-id nil :result close-result})]
    (is (every? :card-id (filter #(= :cleared (:fact-type %)) period-facts)))
    (is (= :closed (:outcome close-result)))
    (is (= 700 (get-in close-result [:statement :total-due])))
    (let [stmt-id (get-in close-result [:statement :statement-id])]
      (is (= stmt-id (:statement-id (p/get-statement store stmt-id))))
      (is (= 1 (count (p/list-statements-by-account store "acc-1")))))
    (is (= [] (p/open-period-facts store "acc-1")))
    (let [_ (auth-and-clear! store "e2" 500)
          next-period (p/open-period-facts store "acc-1")]
      (is (= 1 (count (filter #(= :cleared (:fact-type %)) next-period))))
      (is (= 500 (:amount (first (filter #(= :cleared (:fact-type %)) next-period))))))))

(deftest datomic-close-statement-idempotent-by-event-id
  (let [store (seed-store (fresh-store "11"))
        _ (auth-and-clear! store "e1" 1000)
        period-facts (p/open-period-facts store "acc-1")
        close-result (statement/decide-close-statement
                      {:event-id "e-close" :account-id "acc-1" :statement-id nil
                       :period-facts period-facts :prior-event-result nil})
        r1 (p/append-result! store {:event-id "e-close" :account-id "acc-1" :card-id nil :result close-result})
        r2 (p/append-result! store {:event-id "e-close" :account-id "acc-1" :card-id nil
                                     :result (statement/decide-close-statement
                                              {:event-id "e-close" :account-id "acc-1" :statement-id nil
                                               :period-facts period-facts :prior-event-result r1})})]
    (is (= r1 r2))
    (is (= 1 (count (p/list-statements-by-account store "acc-1"))))))

(deftest datomic-append-with-outbox-enqueues-pending
  (let [store (seed-store (fresh-store "obx-1"))
        d1 (auth/decide-auth (auth-ctx store "e-obx-1"))
        _ (p/append-result!
           store {:event-id "e-obx-1" :account-id "acc-1" :card-id "card-1" :result d1
                  :outbox {:topic "ledger.auth.outcome"
                           :payload "{\"eventId\":\"e-obx-1\",\"accountId\":\"acc-1\",\"outcome\":\"authorized\"}"
                           :event-id "e-obx-1"}})
        pending (p/list-pending-outbox store)]
    (is (= 1 (count pending)))
    (is (= "ledger.auth.outcome" (:topic (first pending))))
    (is (= :pending (:status (first pending))))
    (is (= "e-obx-1" (:event-id (first pending))))
    (is (string? (:id (first pending))))
    (is (string? (:payload (first pending))))))

(deftest datomic-append-prior-event-does-not-enqueue-second-outbox
  (let [store (seed-store (fresh-store "obx-2"))
        d1 (auth/decide-auth (auth-ctx store "e-obx-2"))
        outbox {:topic "ledger.auth.outcome"
                :payload "{\"eventId\":\"e-obx-2\"}"
                :event-id "e-obx-2"}
        _ (p/append-result! store {:event-id "e-obx-2" :account-id "acc-1" :card-id "card-1"
                                   :result d1 :outbox outbox})
        _ (p/append-result! store {:event-id "e-obx-2" :account-id "acc-1" :card-id "card-1"
                                    :result d1 :outbox outbox})]
    (is (= 1 (count (p/list-pending-outbox store))))))

(deftest datomic-mark-outbox-published-removes-from-pending
  (let [store (seed-store (fresh-store "obx-3"))
        d1 (auth/decide-auth (auth-ctx store "e-obx-3"))
        _ (p/append-result!
           store {:event-id "e-obx-3" :account-id "acc-1" :card-id "card-1" :result d1
                  :outbox {:topic "ledger.auth.outcome" :payload "{}" :event-id "e-obx-3"}})
        id (:id (first (p/list-pending-outbox store)))]
    (p/mark-outbox-published! store id)
    (is (empty? (p/list-pending-outbox store)))))

(deftest datomic-mark-outbox-published-unknown-id-no-op
  (let [uri (str "datomic:mem://ledger-test-obx-4")
        _ (d/delete-database uri)
        _ (d/create-database uri)
        store (seed-store (dstore/connect-mem uri))
        unknown-id (str (java.util.UUID/randomUUID))]
    (p/mark-outbox-published! store unknown-id)
    (is (empty? (p/list-pending-outbox store)))
    (is (empty? (d/q '[:find ?e
                        :in $ ?id
                        :where [?e :outbox/id ?id]]
                      (d/db (d/connect uri))
                      unknown-id)))))
