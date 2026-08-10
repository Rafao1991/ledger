(ns ledger.gateway.handlers
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [ledger.gateway.auth :as auth]
            [ledger.gateway.authz :as authz]
            [ledger.gateway.core-client :as core]
            [ledger.gateway.rate-limit :as rate-limit]
            [ledger.telemetry :as tel]))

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

(def ^:private business-reject-status 422)

(defn- field
  [body k]
  (if (map? body)
    (or (get body (name k)) (get body k))
    nil))

(defn- business-reject?
  "Core answers HTTP 200 with outcome=rejected when it refuses a command. A
  successful dispute rejection also reports outcome=rejected, but never carries a
  reason, so the reason field is what separates a refusal from an applied action."
  [body]
  (and (= "rejected" (field body :outcome))
       (some? (field body :reason))))

(defn- core-response
  [{:keys [status body]}]
  (json-response (if (and (= 200 status) (business-reject? body))
                   business-reject-status
                   status)
                 (or body {:error "not found"})))

(defn- require-idempotency-key!
  "Plan 04 writes dedupe on this header; without it Core would treat every retry
  as a new command."
  [idempotency-key]
  (when (str/blank? idempotency-key)
    (throw (ex-info "missing Idempotency-Key header"
                    {:status 400 :type :bad-request})))
  idempotency-key)

(defn- request-body->string
  [body]
  (cond
    (nil? body) nil
    (string? body) body
    (bytes? body) (String. ^bytes body "UTF-8")
    (instance? java.io.InputStream body) (slurp body :encoding "UTF-8")
    :else (str body)))

(defn- parse-json-body
  [body]
  (let [raw (request-body->string body)]
    (when (and raw (not (str/blank? raw)))
      (json/read-str raw :key-fn keyword))))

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

      (= uri "/v1/statements")
      (core-response (core/list-statements (account-id)))

      (re-matches #"^/v1/statements/[^/]+$" uri)
      (let [statement-id (last (str/split uri #"/"))]
        (core-response (core/get-statement (account-id) statement-id)))

      (= uri "/v1/disputes")
      (core-response (core/list-disputes (account-id)))

      (re-matches #"^/v1/disputes/[^/]+$" uri)
      (let [dispute-id (last (str/split uri #"/"))]
        (core-response (core/get-dispute (account-id) dispute-id)))

      :else
      (error-response 404 "not found"))))

(defn- dispatch-post
  [claims uri query-string headers body]
  (let [account-id (fn []
                     (authz/resolve-account-id claims (query-param query-string "account_id")))
        idempotency-key (header headers "idempotency-key")
        parsed (parse-json-body body)]
    (cond
      (= uri "/v1/payments")
      (do (authz/require-customer! claims)
          (require-idempotency-key! idempotency-key)
          (core-response (core/record-payment (account-id)
                                              {:card-id (:card_id parsed)
                                               :amount (:amount parsed)}
                                              idempotency-key)))

      (= uri "/v1/disputes")
      (do (authz/require-customer! claims)
          (require-idempotency-key! idempotency-key)
          (core-response (core/open-dispute (account-id)
                                            {:card-id (:card_id parsed)
                                             :clear-id (:clear_id parsed)}
                                            idempotency-key)))

      (re-matches #"^/v1/disputes/[^/]+/review$" uri)
      (let [dispute-id (nth (str/split uri #"/") 3)]
        (authz/require-ops! claims)
        (require-idempotency-key! idempotency-key)
        (core-response (core/start-dispute-review (account-id) dispute-id idempotency-key)))

      (re-matches #"^/v1/disputes/[^/]+/accept$" uri)
      (let [dispute-id (nth (str/split uri #"/") 3)]
        (authz/require-ops! claims)
        (require-idempotency-key! idempotency-key)
        (core-response (core/accept-dispute (account-id) dispute-id idempotency-key)))

      (re-matches #"^/v1/disputes/[^/]+/reject$" uri)
      (let [dispute-id (nth (str/split uri #"/") 3)]
        (authz/require-ops! claims)
        (require-idempotency-key! idempotency-key)
        (core-response (core/reject-dispute (account-id) dispute-id idempotency-key)))

      :else
      (error-response 404 "not found"))))

(defn- status-class
  [status]
  (cond
    (< status 200) "other"
    (< status 300) "2xx"
    (< status 400) "3xx"
    (< status 500) "4xx"
    :else "5xx"))

(defn- gateway-span-end-attrs
  [resp start-attrs]
  (let [status (:status resp)]
    (merge start-attrs
           {:http.status_code status
            :status (if (>= status 400) :error :ok)})))

(defn make-handler
  []
  (fn [{:keys [request-method uri query-string headers body]}]
    (tel/with-span!
      (tel/current)
      "ledger.gateway.request"
      {:http.route uri :http.method (name request-method)}
      "ledger_gateway_request_duration_seconds"
      gateway-span-end-attrs
      (fn []
        (let [resp (try
                     (let [claims (auth/authenticate (header headers "authorization"))]
                       (rate-limit/check! (:customer-id claims))
                       (case request-method
                         :get (dispatch-get claims uri query-string)
                         :post (dispatch-post claims uri query-string headers body)
                         (error-response 404 "not found")))
                     (catch clojure.lang.ExceptionInfo e
                       (let [{:keys [status type]} (ex-data e)]
                         (case type
                           (:unauthorized :forbidden :rate-limited :bad-request)
                           (error-response status (.getMessage e))
                           (error-response 500 (.getMessage e)))))
                     (catch Exception e
                       (error-response 500 (.getMessage e))))]
          (tel/inc-counter! (tel/current) "ledger_gateway_requests_total"
                            {:status_class (status-class (:status resp))
                             :http.route uri})
          resp)))))
