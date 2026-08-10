(ns ledger.gateway.handlers
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [ledger.gateway.auth :as auth]
            [ledger.gateway.authz :as authz]
            [ledger.gateway.core-client :as core]
            [ledger.gateway.rate-limit :as rate-limit]))

(defn- header
  [headers name]
  (get headers (str/lower-case name)))

(defn- query-param
  [query-string key]
  (when query-string
    (some (fn [pair]
            (let [[k v] (str/split pair #"=" 2)]
              (when (= k key) v)))
          (str/split query-string #"&"))))

(defn- forward-query
  [query-string]
  (when query-string
    (->> (str/split query-string #"&")
         (remove #(str/starts-with? % "account_id="))
         (str/join "&")
         not-empty)))

(defn- json-response
  [status body]
  {:status status
   :headers {"Content-Type" "application/json"}
   :body (if (string? body) body (json/write-str body))})

(defn- error-response
  [status message]
  (json-response status {:error message}))

(defn- core-response
  [{:keys [status body]}]
  (json-response status (or body {:error "not found"})))

(defn- dispatch-get
  [claims uri query-string]
  (let [account-id (fn []
                     (authz/resolve-account-id claims (query-param query-string "account_id")))]
    (cond
      (= uri "/v1/me")
      (core-response (core/get-me (:customer-id claims)))

      (= uri "/v1/account")
      (core-response (core/get-account (account-id)))

      (= uri "/v1/cards")
      (core-response (core/list-cards (account-id)))

      (re-matches #"^/v1/cards/[^/]+$" uri)
      (let [card-id (last (str/split uri #"/"))]
        (core-response (core/get-card (account-id) card-id)))

      (= uri "/v1/transactions")
      (core-response (core/list-transactions (account-id) (forward-query query-string)))

      (re-matches #"^/v1/transactions/[^/]+$" uri)
      (let [auth-id (last (str/split uri #"/"))]
        (core-response (core/get-transaction (account-id) auth-id)))

      :else
      (error-response 404 "not found"))))

(defn make-handler
  []
  (fn [{:keys [request-method uri query-string headers]}]
    (try
      (if (not= :get request-method)
        (error-response 404 "not found")
        (let [claims (auth/authenticate (header headers "authorization"))]
          (rate-limit/check! (:customer-id claims))
          (dispatch-get claims uri query-string)))
      (catch clojure.lang.ExceptionInfo e
        (let [{:keys [status type]} (ex-data e)]
          (case type
            (:unauthorized :forbidden :rate-limited)
            (error-response status (.getMessage e))
            (error-response 500 (.getMessage e)))))
      (catch Exception e
        (error-response 500 (.getMessage e))))))
