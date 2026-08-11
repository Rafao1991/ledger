(ns ledger.gateway.handlers-test
  (:require [buddy.sign.jwt :as jwt]
            [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [ledger.gateway.auth :as auth]
            [ledger.gateway.core-client :as core]
            [ledger.gateway.handlers :as handlers]
            [ledger.gateway.rate-limit :as rate-limit]
            [ledger.telemetry :as tel]
            [ledger.telemetry.atom-store :as atom-store]))

(def test-secret "test-gateway-jwt-secret")

(defn sign-token
  [claims]
  (jwt/sign claims test-secret {:alg :hs256}))

(defn- get-json
  [handler uri & {:keys [authorization query-string]}]
  (let [{:keys [status body]} (handler {:request-method :get
                                        :uri uri
                                        :query-string query-string
                                        :headers (cond-> {}
                                                   authorization (assoc "authorization" authorization))})]
    [status (when body (json/read-str body :key-fn keyword))]))

(defn- customer-auth
  [account-id]
  (str "Bearer " (sign-token {:sub "cust-1"
                              :account_id account-id
                              :roles ["customer"]})))

(defn- ops-auth
  []
  (str "Bearer " (sign-token {:sub "ops-1"
                              :roles ["ops"]})))

(defn- post-json
  [handler uri & {:keys [authorization query-string body idempotency-key]}]
  (let [{:keys [status body]} (handler {:request-method :post
                                        :uri uri
                                        :query-string query-string
                                        :headers (cond-> {}
                                                   authorization (assoc "authorization" authorization)
                                                   idempotency-key (assoc "idempotency-key" idempotency-key))
                                        :body (json/write-str (or body {}))})]
    [status (when body (json/read-str body :key-fn keyword))]))

(deftest get-me-proxies-core
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/get-me (fn [customer-id]
                              {:status 200
                               :body {:customer_id customer-id
                                      :account_id "acc-1"}})]
    (let [handler (handlers/make-handler)
          [status body] (get-json handler "/v1/me"
                                  :authorization (customer-auth "acc-1"))]
      (is (= 200 status))
      (is (= "cust-1" (:customer_id body)))
      (is (= "acc-1" (:account_id body))))))

(deftest missing-token-returns-401
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)]
    (let [handler (handlers/make-handler)
          [status body] (get-json handler "/v1/me")]
      (is (= 401 status))
      (is (= "missing authorization" (:error body))))))

(deftest customer-forbidden-on-wrong-account-query
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/get-account (fn [_] {:status 200 :body {}})]
    (let [handler (handlers/make-handler)
          [status body] (get-json handler "/v1/account"
                                  :authorization (customer-auth "acc-1")
                                  :query-string "account_id=acc-2")]
      (is (= 403 status))
      (is (= "customer cannot access another account" (:error body))))))

(deftest get-cards-uses-claim-account
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/list-cards (fn [account-id]
                                  {:status 200
                                   :body {:cards [{:card_id "card-1"}]}})]
    (let [handler (handlers/make-handler)
          [status body] (get-json handler "/v1/cards"
                                  :authorization (customer-auth "acc-1"))]
      (is (= 200 status))
      (is (= "card-1" (:card_id (first (:cards body))))))))

(deftest get-transaction-by-auth-id
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/get-transaction (fn [_account-id auth-id]
                                       {:status 200
                                        :body {:auth_id auth-id
                                               :status "authorized"}})]
    (let [handler (handlers/make-handler)
          [status body] (get-json handler "/v1/transactions/e-auth"
                                  :authorization (customer-auth "acc-1"))]
      (is (= 200 status))
      (is (= "e-auth" (:auth_id body))))))

(deftest post-write-route-not-mounted
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)]
    (let [handler (handlers/make-handler)
          {:keys [status]} (handler {:request-method :post
                                    :uri "/v1/seed"
                                    :headers {"authorization" (customer-auth "acc-1")}
                                    :body "{}"})]
      (is (= 404 status)))))

(deftest post-close-statement-not-mounted
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)]
    (let [handler (handlers/make-handler)
          [status] (post-json handler "/v1/close-statement" :authorization (ops-auth))]
      (is (= 404 status)))))

(deftest post-payment-customer-forwards-idempotency-key
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/record-payment (fn [account-id body idempotency-key]
                                      {:status 200
                                       :body {:outcome "paid"
                                              :account_id account-id
                                              :card_id (:card-id body)
                                              :idempotency_key idempotency-key}})]
    (let [handler (handlers/make-handler)
          {:keys [status body]} (handler {:request-method :post
                                          :uri "/v1/payments"
                                          :headers {"authorization" (customer-auth "acc-1")
                                                    "idempotency-key" "idem-1"}
                                          :body (json/write-str {:card_id "card-1" :amount 100})})
          parsed (json/read-str body :key-fn keyword)]
      (is (= 200 status))
      (is (= "paid" (:outcome parsed)))
      (is (= "acc-1" (:account_id parsed)))
      (is (= "idem-1" (:idempotency_key parsed))))))

(deftest post-dispute-open-customer
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/open-dispute (fn [account-id body idempotency-key]
                                    {:status 200
                                     :body {:outcome "opened"
                                            :dispute_id "d1"
                                            :account_id account-id
                                            :clear_id (:clear-id body)}})]
    (let [handler (handlers/make-handler)
          [status body] (post-json handler "/v1/disputes"
                                   :authorization (customer-auth "acc-1")
                                   :idempotency-key "idem-open-1"
                                   :body {:card_id "card-1" :clear_id "clr-1"})]
      (is (= 200 status))
      (is (= "opened" (:outcome body)))
      (is (= "d1" (:dispute_id body))))))

(deftest post-writes-require-idempotency-key
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/record-payment (fn [& _] {:status 200 :body {:outcome "paid"}})
                core/open-dispute (fn [& _] {:status 200 :body {:outcome "opened"}})
                core/accept-dispute (fn [& _] {:status 200 :body {:outcome "accepted"}})]
    (let [handler (handlers/make-handler)]
      (testing "payments"
        (let [[status body] (post-json handler "/v1/payments"
                                       :authorization (customer-auth "acc-1")
                                       :body {:card_id "card-1" :amount 100})]
          (is (= 400 status))
          (is (= "missing Idempotency-Key header" (:error body)))))
      (testing "open dispute"
        (let [[status body] (post-json handler "/v1/disputes"
                                       :authorization (customer-auth "acc-1")
                                       :body {:card_id "card-1" :clear_id "clr-1"})]
          (is (= 400 status))
          (is (= "missing Idempotency-Key header" (:error body)))))
      (testing "ops dispute accept"
        (let [[status body] (post-json handler "/v1/disputes/d1/accept"
                                       :authorization (ops-auth)
                                       :query-string "account_id=acc-1")]
          (is (= 400 status))
          (is (= "missing Idempotency-Key header" (:error body))))))))

(deftest customer-only-writes-reject-ops-tokens
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/record-payment (fn [& _] {:status 200 :body {:outcome "paid"}})
                core/open-dispute (fn [& _] {:status 200 :body {:outcome "opened"}})]
    (let [handler (handlers/make-handler)]
      (testing "payments"
        (let [[status body] (post-json handler "/v1/payments"
                                       :authorization (ops-auth)
                                       :query-string "account_id=acc-1"
                                       :idempotency-key "idem-1"
                                       :body {:card_id "card-1" :amount 100})]
          (is (= 403 status))
          (is (= "customer role required" (:error body)))))
      (testing "open dispute"
        (let [[status body] (post-json handler "/v1/disputes"
                                       :authorization (ops-auth)
                                       :query-string "account_id=acc-1"
                                       :idempotency-key "idem-2"
                                       :body {:card_id "card-1" :clear_id "clr-1"})]
          (is (= 403 status))
          (is (= "customer role required" (:error body))))))))

(deftest core-business-reject-maps-to-422
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/open-dispute (fn [& _]
                                    {:status 200
                                     :body {:outcome "rejected"
                                            :reason "clear_already_disputed"
                                            :dispute_id "d1"}})]
    (let [handler (handlers/make-handler)
          [status body] (post-json handler "/v1/disputes"
                                   :authorization (customer-auth "acc-1")
                                   :idempotency-key "idem-3"
                                   :body {:card_id "card-1" :clear_id "clr-1"})]
      (is (= 422 status))
      (is (= "clear_already_disputed" (:reason body))))))

(deftest dispute-rejection-outcome-stays-200
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/reject-dispute (fn [& _]
                                      {:status 200
                                       :body {:outcome "rejected" :dispute_id "d1"}})]
    (let [handler (handlers/make-handler)
          [status body] (post-json handler "/v1/disputes/d1/reject"
                                   :authorization (ops-auth)
                                   :query-string "account_id=acc-1"
                                   :idempotency-key "idem-4")]
      (is (= 200 status))
      (is (= "rejected" (:outcome body))))))

(deftest post-dispute-review-requires-ops
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)]
    (let [handler (handlers/make-handler)
          [status body] (post-json handler "/v1/disputes/d1/review"
                                   :authorization (customer-auth "acc-1")
                                   :query-string "account_id=acc-1")]
      (is (= 403 status))
      (is (= "ops role required" (:error body))))))

(deftest post-dispute-accept-ops-forwards-idempotency
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/accept-dispute (fn [account-id dispute-id idempotency-key]
                                      {:status 200
                                       :body {:outcome "accepted"
                                              :dispute_id dispute-id
                                              :account_id account-id
                                              :idempotency_key idempotency-key}})]
    (let [handler (handlers/make-handler)
          {:keys [status body]} (handler {:request-method :post
                                          :uri "/v1/disputes/d1/accept"
                                          :query-string "account_id=acc-9"
                                          :headers {"authorization" (ops-auth)
                                                    "idempotency-key" "idem-9"}
                                          :body "{}"})
          parsed (json/read-str body :key-fn keyword)]
      (is (= 200 status))
      (is (= "accepted" (:outcome parsed)))
      (is (= "d1" (:dispute_id parsed)))
      (is (= "acc-9" (:account_id parsed)))
      (is (= "idem-9" (:idempotency_key parsed))))))

(deftest get-statements-customer
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/list-statements (fn [account-id]
                                       {:status 200
                                        :body {:statements [{:statement_id "s1"
                                                             :account_id account-id}]}})]
    (let [handler (handlers/make-handler)
          [status body] (get-json handler "/v1/statements"
                                  :authorization (customer-auth "acc-1"))]
      (is (= 200 status))
      (is (= "s1" (:statement_id (first (:statements body))))))))

(deftest get-disputes-by-id
  (rate-limit/reset-buckets!)
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/get-dispute (fn [account-id dispute-id]
                                   {:status 200
                                    :body {:dispute_id dispute-id
                                           :account_id account-id}})]
    (let [handler (handlers/make-handler)
          [status body] (get-json handler "/v1/disputes/d1"
                                  :authorization (customer-auth "acc-1"))]
      (is (= 200 status))
      (is (= "d1" (:dispute_id body))))))

(deftest gateway-request-emits-telemetry
  (let [tel-store (atom-store/create)]
    (try
      (tel/set-current! tel-store)
      (rate-limit/reset-buckets!)
      (with-redefs [auth/jwt-secret (constantly test-secret)
                    core/get-me (fn [customer-id]
                                  {:status 200
                                   :body {:customer_id customer-id
                                          :account_id "acc-1"}})]
        (let [handler (handlers/make-handler)
              [status _] (get-json handler "/v1/me"
                                   :authorization (customer-auth "acc-1"))
              span (first (atom-store/spans tel-store))]
          (is (= 200 status))
          (is (= "ledger.gateway.request" (:name span)))
          (is (= "/v1/me" (:http.route (:start-attrs span))))
          (is (= "get" (:http.method (:start-attrs span))))
          (is (= :ok (:status (:end-attrs span))))
          (is (= 200 (:http.status_code (:end-attrs span))))
          (is (pos? (count (atom-store/durations tel-store))))
          (is (= 1 (get-in (atom-store/counters tel-store)
                            ["ledger_gateway_requests_total"
                             {:status_class "2xx" :http.route "/v1/me"}])))))
      (finally
        (tel/reset-current!)))))

(deftest gateway-span-error-on-401
  (let [tel-store (atom-store/create)]
    (try
      (tel/set-current! tel-store)
      (rate-limit/reset-buckets!)
      (with-redefs [auth/jwt-secret (constantly test-secret)]
        (let [handler (handlers/make-handler)
              [status _] (get-json handler "/v1/me")
              span (first (atom-store/spans tel-store))]
          (is (= 401 status))
          (is (= :error (:status (:end-attrs span))))
          (is (= 401 (:http.status_code (:end-attrs span))))
          (is (= 1 (get-in (atom-store/counters tel-store)
                            ["ledger_gateway_requests_total"
                             {:status_class "4xx" :http.route "/v1/me"}])))))
      (finally
        (tel/reset-current!)))))

(deftest gateway-span-error-on-403
  (let [tel-store (atom-store/create)]
    (try
      (tel/set-current! tel-store)
      (rate-limit/reset-buckets!)
      (with-redefs [auth/jwt-secret (constantly test-secret)
                    core/get-account (fn [_] {:status 200 :body {}})]
        (let [handler (handlers/make-handler)
              [status _] (get-json handler "/v1/account"
                                   :authorization (customer-auth "acc-1")
                                   :query-string "account_id=acc-2")
              span (first (atom-store/spans tel-store))]
          (is (= 403 status))
          (is (= :error (:status (:end-attrs span))))
          (is (= 403 (:http.status_code (:end-attrs span))))
          (is (= 1 (get-in (atom-store/counters tel-store)
                            ["ledger_gateway_requests_total"
                             {:status_class "4xx" :http.route "/v1/account"}])))))
      (finally
        (tel/reset-current!)))))

(deftest rate-limit-returns-429
  (with-redefs [auth/jwt-secret (constantly test-secret)
                core/get-me (fn [_] {:status 200 :body {}})]
    (rate-limit/reset-buckets!)
    (binding [rate-limit/*rate-per-min* 1]
      (let [handler (handlers/make-handler)
            auth (customer-auth "acc-1")]
        (is (= 200 (first (get-json handler "/v1/me" :authorization auth))))
        (let [[status body] (get-json handler "/v1/me" :authorization auth)]
          (is (= 429 status))
          (is (= "rate limit exceeded" (:error body))))))))
