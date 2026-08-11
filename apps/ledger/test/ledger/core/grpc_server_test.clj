(ns ledger.core.grpc-server-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [ledger.core.grpc-server :as grpc]
            [ledger.store.memory :as mem]
            [ledger.core.service :as svc]))

(defn- post-json [service path body & [headers]]
  (let [handler (grpc/make-handler service)
        {:keys [status body]} (handler (cond-> {:request-method :post
                                                :uri path
                                                :body (json/write-str body)}
                                         headers (assoc :headers headers)))]
    [status (json/read-str body :key-fn keyword)]))

(defn- get-json [service path & [query-string]]
  (let [handler (grpc/make-handler service)
        {:keys [status body]} (handler {:request-method :get
                                        :uri path
                                        :query-string query-string})]
    [status (json/read-str body :key-fn keyword)]))

(deftest seed-and-apply-auth-http
  (let [service (svc/create-service (mem/create-store))]
    (testing "seed"
      (let [[status res] (post-json service "/v1/seed"
                                   {:customer_id "c1"
                                    :account_id "a1"
                                    :billing_day 5
                                    :cards [{:card_id "card-1"
                                             :credit_limit 3000
                                             :last4 "9999"
                                             :token "t"}]})]
        (is (= 200 status))
        (is (= {:ok true} res))))
    (testing "apply-auth idempotent"
      (let [req {:event_id "e1"
                 :account_id "a1"
                 :card_id "card-1"
                 :amount 1500
                 :currency "BRL"
                 :merchant_name "Shop"
                 :auth_id "e1"}
            [s1 r1] (post-json service "/v1/apply-auth" req)
            [s2 r2] (post-json service "/v1/apply-auth" req)]
        (is (= 200 s1))
        (is (= 200 s2))
        (is (= "authorized" (:outcome r1)))
        (is (= r1 r2))))))

(deftest http-kit-bytes-body
  (let [service (svc/create-service (mem/create-store))
        handler (grpc/make-handler service)
        payload {:customer_id "c1"
                 :account_id "a1"
                 :billing_day 5
                 :cards [{:card_id "card-1"
                          :credit_limit 3000
                          :last4 "9999"
                          :token "t"}]}
        assert-seed
        (fn [body]
          (let [{:keys [status body]} (handler {:request-method :post
                                                :uri "/v1/seed"
                                                :body body})]
            (is (= 200 status))
            (is (= {:ok true} (json/read-str body :key-fn keyword)))))]
    (testing "ByteArrayInputStream"
      (assert-seed (java.io.ByteArrayInputStream.
                    (.getBytes (json/write-str payload) "UTF-8"))))
    (testing "BytesInputStream"
      (let [bytes (.getBytes (json/write-str payload) "UTF-8")]
        (assert-seed (org.httpkit.BytesInputStream. bytes (alength bytes)))))
    (testing "byte array"
      (assert-seed (.getBytes (json/write-str payload) "UTF-8")))
    (testing "ByteBuffer"
      (assert-seed (java.nio.ByteBuffer/wrap (.getBytes (json/write-str payload) "UTF-8"))))))

(deftest invalid-body-returns-400
  (let [service (svc/create-service (mem/create-store))
        handler (grpc/make-handler service)
        {:keys [status body]} (handler {:request-method :post
                                        :uri "/v1/seed"
                                        :body 42})]
    (is (= 400 status))
    (is (= {:error "invalid request body"} (json/read-str body :key-fn keyword)))))

(deftest decline-reason-uses-snake-case
  (let [service (svc/create-service (mem/create-store))
        _ (post-json service "/v1/seed"
                     {:customer_id "c1"
                      :account_id "a1"
                      :billing_day 5
                      :cards [{:card_id "card-1"
                               :credit_limit 100
                               :last4 "9999"
                               :token "t"}]})
        [_ res] (post-json service "/v1/apply-auth"
                           {:event_id "e-limit"
                            :account_id "a1"
                            :card_id "card-1"
                            :amount 500
                            :currency "BRL"})]
    (is (= "declined" (:outcome res)))
    (is (= "insufficient_limit" (:reason res)))))

(defn- seed-payload []
  {:customer_id "c1"
   :account_id "a1"
   :billing_day 5
   :cards [{:card_id "card-1"
            :credit_limit 3000
            :last4 "9999"
            :token "t"}]})

(defn- seed-service! [service]
  (post-json service "/v1/seed" (seed-payload)))

(deftest auth-clear-settle-http
  (let [service (svc/create-service (mem/create-store))]
    (seed-service! service)
    (let [auth-req {:event_id "e-auth"
                    :account_id "a1"
                    :card_id "card-1"
                    :amount 1000
                    :currency "BRL"
                    :merchant_name "Shop"
                    :auth_id "e-auth"}
          [_ auth-res] (post-json service "/v1/apply-auth" auth-req)
          clear-req {:event_id "e-clear"
                     :account_id "a1"
                     :card_id "card-1"
                     :auth_id "e-auth"
                     :amount 1000
                     :currency "BRL"}
          [s1 clear-res] (post-json service "/v1/apply-clear" clear-req)
          [s2 clear-res2] (post-json service "/v1/apply-clear" clear-req)
          settle-req {:event_id "e-settle"
                      :account_id "a1"
                      :card_id "card-1"
                      :clear_id "e-clear"}
          [s3 settle-res] (post-json service "/v1/apply-settle" settle-req)
          [s4 settle-res2] (post-json service "/v1/apply-settle" settle-req)]
      (is (= "authorized" (:outcome auth-res)))
      (is (= 200 s1))
      (is (= "cleared" (:outcome clear-res)))
      (is (= "e-auth" (:auth_id clear-res)))
      (is (= "e-clear" (:clear_id clear-res)))
      (is (= clear-res clear-res2))
      (is (= 200 s2))
      (is (= 200 s3))
      (is (= "settled" (:outcome settle-res)))
      (is (= "e-clear" (:clear_id settle-res)))
      (is (= "e-settle" (:settlement_id settle-res)))
      (is (= settle-res settle-res2))
      (is (= 200 s4)))))

(deftest lifecycle-rejected-returns-200-with-snake-case-reason
  (let [service (svc/create-service (mem/create-store))]
    (seed-service! service)
    (let [[clear-status clear-res] (post-json service "/v1/apply-clear"
                                              {:event_id "e-clear-miss"
                                               :account_id "a1"
                                               :card_id "card-1"
                                               :auth_id "missing"
                                               :amount 1000
                                               :currency "BRL"})
          [expire-status expire-res] (post-json service "/v1/apply-expire"
                                                {:event_id "e-expire-miss"
                                                 :account_id "a1"
                                                 :card_id "card-1"
                                                 :auth_id "missing"})]
      (is (= 200 clear-status))
      (is (= "rejected" (:outcome clear-res)))
      (is (= "auth_not_found" (:reason clear-res)))
      (is (= 200 expire-status))
      (is (= "rejected" (:outcome expire-res)))
      (is (= "auth_not_found" (:reason expire-res))))))

(deftest expire-after-auth-http
  (let [service (svc/create-service (mem/create-store))]
    (seed-service! service)
    (post-json service "/v1/apply-auth"
               {:event_id "e-auth-exp"
                :account_id "a1"
                :card_id "card-1"
                :amount 500
                :currency "BRL"
                :auth_id "e-auth-exp"})
    (let [[status res] (post-json service "/v1/apply-expire"
                                  {:event_id "e-expire"
                                   :account_id "a1"
                                   :card_id "card-1"
                                   :auth_id "e-auth-exp"})]
      (is (= 200 status))
      (is (= "expired" (:outcome res)))
      (is (= "e-auth-exp" (:auth_id res))))))

(deftest internal-read-http
  (let [service (svc/create-service (mem/create-store))]
    (seed-service! service)
    (post-json service "/v1/apply-auth"
               {:event_id "e-auth"
                :account_id "a1"
                :card_id "card-1"
                :amount 1000
                :currency "BRL"
                :merchant_name "Shop"
                :auth_id "e-auth"})
    (post-json service "/v1/apply-clear"
               {:event_id "e-clear"
                :account_id "a1"
                :card_id "card-1"
                :auth_id "e-auth"
                :amount 1000
                :currency "BRL"})
    (let [[me-status me] (get-json service "/v1/internal/customers/c1")
          [acc-status acc] (get-json service "/v1/internal/accounts/a1")
          [cards-status cards-res] (get-json service "/v1/internal/accounts/a1/cards")
          [card-status card] (get-json service "/v1/internal/accounts/a1/cards/card-1")
          [txs-status txs-res] (get-json service "/v1/internal/accounts/a1/transactions")
          [tx-status tx] (get-json service "/v1/internal/accounts/a1/transactions/e-auth")
          [miss-status _] (get-json service "/v1/internal/accounts/missing")]
      (is (= 200 me-status))
      (is (= {:customer_id "c1" :account_id "a1"} me))
      (is (= 200 acc-status))
      (is (= 1000 (:total_open_balance acc)))
      (is (= 200 cards-status))
      (is (= 0 (:held (first (:cards cards-res)))))
      (is (= 2000 (:available (first (:cards cards-res)))))
      (is (= 200 card-status))
      (is (= "card-1" (:card_id card)))
      (is (= 200 txs-status))
      (is (= "cleared" (:status (first (:transactions txs-res)))))
      (is (= 200 tx-status))
      (is (= "e-clear" (:clear_id tx)))
      (is (= 404 miss-status))
      (is (= 404 (first (get-json service "/v1/internal/accounts/a1/cards/missing"))))
      (is (= 404 (first (get-json service "/v1/internal/accounts/a1/transactions/missing")))))))

(deftest record-payment-http
  (let [service (svc/create-service (mem/create-store))]
    (seed-service! service)
    (post-json service "/v1/apply-auth"
               {:event_id "e-auth" :account_id "a1" :card_id "card-1"
                :amount 1000 :currency "BRL" :merchant_name "Shop" :auth_id "e-auth"})
    (post-json service "/v1/apply-clear"
               {:event_id "e-clear" :account_id "a1" :card_id "card-1"
                :auth_id "e-auth" :amount 1000 :currency "BRL"})
    (let [[s1 r1] (post-json service "/v1/record-payment"
                            {:event_id "e-pay" :account_id "a1" :card_id "card-1"
                             :amount 400 :currency "BRL"})
          [s2 r2] (post-json service "/v1/record-payment"
                            {:event_id "e-pay" :account_id "a1" :card_id "card-1"
                             :amount 400 :currency "BRL"})]
      (is (= 200 s1))
      (is (= "paid" (:outcome r1)))
      (is (= r1 r2))
      (is (= 200 s2)))))

(deftest record-payment-idempotency-key-header-http
  (let [service (svc/create-service (mem/create-store))]
    (seed-service! service)
    (post-json service "/v1/apply-auth"
               {:event_id "e-auth" :account_id "a1" :card_id "card-1"
                :amount 1000 :currency "BRL" :merchant_name "Shop" :auth_id "e-auth"})
    (post-json service "/v1/apply-clear"
               {:event_id "e-clear" :account_id "a1" :card_id "card-1"
                :auth_id "e-auth" :amount 1000 :currency "BRL"})
    (let [[s1 r1] (post-json service "/v1/record-payment"
                            {:account_id "a1" :card_id "card-1" :amount 400 :currency "BRL"}
                            {"idempotency-key" "idem-1"})
          [s2 r2] (post-json service "/v1/record-payment"
                            {:account_id "a1" :card_id "card-1" :amount 400 :currency "BRL"}
                            {"idempotency-key" "idem-1"})]
      (is (= 200 s1))
      (is (= "paid" (:outcome r1)))
      (is (= r1 r2))
      (is (= 200 s2)))))

(deftest plan-04-writes-without-event-id-return-400
  (let [service (svc/create-service (mem/create-store))]
    (seed-service! service)
    (doseq [[path body] [["/v1/record-payment" {:account_id "a1" :card_id "card-1"
                                                :amount 400 :currency "BRL"}]
                         ["/v1/open-dispute" {:account_id "a1" :card_id "card-1"
                                              :clear_id "e-clear"}]
                         ["/v1/start-dispute-review" {:account_id "a1" :dispute_id "d1"}]
                         ["/v1/accept-dispute" {:account_id "a1" :dispute_id "d1"}]
                         ["/v1/reject-dispute" {:account_id "a1" :dispute_id "d1"}]
                         ["/v1/close-statement" {:account_id "a1"}]]]
      (testing path
        (let [[status res] (post-json service path body)]
          (is (= 400 status))
          (is (= "rejected" (:outcome res)))
          (is (= "missing_event_id" (:reason res))))))))

(deftest dispute-lifecycle-http
  (let [service (svc/create-service (mem/create-store))]
    (seed-service! service)
    (post-json service "/v1/apply-auth"
               {:event_id "e-auth" :account_id "a1" :card_id "card-1"
                :amount 1000 :currency "BRL" :merchant_name "Shop" :auth_id "e-auth"})
    (post-json service "/v1/apply-clear"
               {:event_id "e-clear" :account_id "a1" :card_id "card-1"
                :auth_id "e-auth" :amount 1000 :currency "BRL"})
    (let [[open-status open-res] (post-json service "/v1/open-dispute"
                                            {:event_id "e-open" :account_id "a1"
                                             :card_id "card-1" :clear_id "e-clear"})
          dispute-id (:dispute_id open-res)
          [review-status review-res] (post-json service "/v1/start-dispute-review"
                                                 {:event_id "e-review" :account_id "a1"
                                                  :dispute_id dispute-id})
          [accept-status accept-res] (post-json service "/v1/accept-dispute"
                                                {:event_id "e-accept" :account_id "a1"
                                                 :dispute_id dispute-id})
          [disputes-status disputes-res] (get-json service "/v1/internal/accounts/a1/disputes")
          [dispute-status dispute-res] (get-json service (str "/v1/internal/accounts/a1/disputes/" dispute-id))]
      (is (= 200 open-status))
      (is (= "opened" (:outcome open-res)))
      (is (some? dispute-id))
      (is (= 200 review-status))
      (is (= "under-review" (:outcome review-res)))
      (is (= 200 accept-status))
      (is (= "accepted" (:outcome accept-res)))
      (is (= 200 disputes-status))
      (is (= 1 (count (:disputes disputes-res))))
      (is (= 200 dispute-status))
      (is (= "accepted" (:status dispute-res))))))

(deftest dispute-reject-http
  (let [service (svc/create-service (mem/create-store))]
    (seed-service! service)
    (post-json service "/v1/apply-auth"
               {:event_id "e-auth" :account_id "a1" :card_id "card-1"
                :amount 1000 :currency "BRL" :merchant_name "Shop" :auth_id "e-auth"})
    (post-json service "/v1/apply-clear"
               {:event_id "e-clear" :account_id "a1" :card_id "card-1"
                :auth_id "e-auth" :amount 1000 :currency "BRL"})
    (let [[_ open-res] (post-json service "/v1/open-dispute"
                                 {:event_id "e-open" :account_id "a1"
                                  :card_id "card-1" :clear_id "e-clear"})
          dispute-id (:dispute_id open-res)
          _ (post-json service "/v1/start-dispute-review"
                       {:event_id "e-review" :account_id "a1" :dispute_id dispute-id})
          [reject-status reject-res] (post-json service "/v1/reject-dispute"
                                                {:event_id "e-reject" :account_id "a1"
                                                 :dispute_id dispute-id})]
      (is (= 200 reject-status))
      (is (= "rejected" (:outcome reject-res))))))

(deftest close-statement-http
  (let [service (svc/create-service (mem/create-store))]
    (seed-service! service)
    (post-json service "/v1/apply-auth"
               {:event_id "e-auth" :account_id "a1" :card_id "card-1"
                :amount 1000 :currency "BRL" :merchant_name "Shop" :auth_id "e-auth"})
    (post-json service "/v1/apply-clear"
               {:event_id "e-clear" :account_id "a1" :card_id "card-1"
                :auth_id "e-auth" :amount 1000 :currency "BRL"})
    (let [[close-status close-res] (post-json service "/v1/close-statement"
                                              {:event_id "e-close" :account_id "a1"})
          statement-id (get-in close-res [:statement :statement_id])
          [list-status list-res] (get-json service "/v1/internal/accounts/a1/statements")
          [get-status get-res] (get-json service (str "/v1/internal/accounts/a1/statements/" statement-id))]
      (is (= 200 close-status))
      (is (= "closed" (:outcome close-res)))
      (is (= 1000 (get-in close-res [:statement :total_due])))
      (is (= 200 list-status))
      (is (= 1 (count (:statements list-res))))
      (is (= 200 get-status))
      (is (= statement-id (:statement_id get-res))))))
