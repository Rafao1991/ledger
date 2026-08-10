(ns ledger.gateway.handlers-test
  (:require [buddy.sign.jwt :as jwt]
            [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [ledger.gateway.auth :as auth]
            [ledger.gateway.core-client :as core]
            [ledger.gateway.handlers :as handlers]
            [ledger.gateway.rate-limit :as rate-limit]))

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
