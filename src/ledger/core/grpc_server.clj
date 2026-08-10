(ns ledger.core.grpc-server
  "HTTP JSON transport mirroring ledger.v1.LedgerCore until protoc stubs exist."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [camel-snake-kebab.core :as csk]
            [ledger.core.service :as svc]
            [org.httpkit.server :as http]))

(defn- unsupported-body!
  [body]
  (throw (ex-info "unsupported request body type"
                  {:type :invalid-body
                   :body-type (str (type body))})))

(defn- request-body
  [body]
  (cond
    (nil? body) nil
    (string? body) body
    (bytes? body) (String. ^bytes body "UTF-8")
    (instance? java.nio.ByteBuffer body)
    (let [bb (.duplicate ^java.nio.ByteBuffer body)
          bytes (byte-array (.remaining bb))]
      (.get bb bytes)
      (String. bytes "UTF-8"))
    (instance? java.io.InputStream body)
    (slurp body :encoding "UTF-8")
    :else (unsupported-body! body)))

(defn- parse-body
  [body]
  (try
    (when-let [raw (not-empty (request-body body))]
      (json/read-str raw :key-fn (comp keyword csk/->kebab-case)))
    (catch clojure.lang.ExceptionInfo e
      (throw e))
    (catch Exception e
      (throw (ex-info "invalid request body"
                      {:type :invalid-body}
                      e)))))

(defn- json-response
  [status body]
  {:status status
   :headers {"Content-Type" "application/json"}
   :body (json/write-str body)})

(defn- card->domain
  [{:keys [card-id credit-limit last4 last-4 token]}]
  {:card-id card-id
   :credit-limit credit-limit
   :last4 (or last4 last-4)
   :token token})

(defn- seed-request->domain
  [{:keys [customer-id account-id billing-day cards]}]
  {:customer-id customer-id
   :account-id account-id
   :billing-day billing-day
   :cards (mapv card->domain cards)})

(defn- apply-auth-request->domain
  [{:keys [event-id account-id card-id amount currency merchant-name auth-id]}]
  (cond-> {:event-id event-id
           :account-id account-id
           :card-id card-id
           :amount amount
           :currency currency}
    merchant-name (assoc :merchant {:name merchant-name})
    auth-id (assoc :auth-id auth-id)))

(defn- auth-result->response
  [{:keys [outcome auth-id reason]}]
  (cond-> {:outcome (name outcome)
           :auth_id auth-id}
    reason (assoc :reason (csk/->snake_case_string reason))))

(defn- apply-clear-request->domain
  [{:keys [event-id account-id card-id auth-id amount currency clear-id]}]
  (cond-> {:event-id event-id
           :account-id account-id
           :card-id card-id
           :auth-id auth-id
           :amount amount
           :currency currency}
    clear-id (assoc :clear-id clear-id)))

(defn- clear-result->response
  [{:keys [outcome auth-id clear-id reason]}]
  (cond-> {:outcome (name outcome)}
    auth-id (assoc :auth_id auth-id)
    clear-id (assoc :clear_id clear-id)
    reason (assoc :reason (csk/->snake_case_string reason))))

(defn- apply-settle-request->domain
  [{:keys [event-id account-id card-id clear-id settlement-id]}]
  (cond-> {:event-id event-id
           :account-id account-id
           :card-id card-id
           :clear-id clear-id}
    settlement-id (assoc :settlement-id settlement-id)))

(defn- settle-result->response
  [{:keys [outcome clear-id settlement-id reason]}]
  (cond-> {:outcome (name outcome)}
    clear-id (assoc :clear_id clear-id)
    settlement-id (assoc :settlement_id settlement-id)
    reason (assoc :reason (csk/->snake_case_string reason))))

(defn- apply-expire-request->domain
  [{:keys [event-id account-id card-id auth-id]}]
  {:event-id event-id
   :account-id account-id
   :card-id card-id
   :auth-id auth-id})

(defn- expire-result->response
  [{:keys [outcome auth-id reason]}]
  (cond-> {:outcome (name outcome)
           :auth_id auth-id}
    reason (assoc :reason (csk/->snake_case_string reason))))

(defn- header-value
  [headers k]
  (when headers
    (get headers k)))

(defn- with-idempotency-key
  [req headers]
  (if (str/blank? (str (:event-id req)))
    (if-let [k (not-empty (header-value headers "idempotency-key"))]
      (assoc req :event-id k)
      req)
    req))

(defn- record-payment-request->domain
  [{:keys [event-id account-id card-id amount currency]}]
  {:event-id event-id
   :account-id account-id
   :card-id card-id
   :amount amount
   :currency currency})

(defn- payment-result->response
  [{:keys [outcome reason]}]
  (cond-> {:outcome (name outcome)}
    reason (assoc :reason (csk/->snake_case_string reason))))

(defn- open-dispute-request->domain
  [{:keys [event-id account-id card-id clear-id dispute-id]}]
  (cond-> {:event-id event-id
           :account-id account-id
           :card-id card-id
           :clear-id clear-id}
    dispute-id (assoc :dispute-id dispute-id)))

(defn- dispute-action-request->domain
  [{:keys [event-id account-id dispute-id]}]
  {:event-id event-id
   :account-id account-id
   :dispute-id dispute-id})

(defn- dispute-result->response
  [{:keys [outcome dispute-id reason]}]
  (cond-> {:outcome (name outcome)
           :dispute_id dispute-id}
    reason (assoc :reason (csk/->snake_case_string reason))))

(defn- close-statement-request->domain
  [{:keys [event-id account-id statement-id]}]
  (cond-> {:event-id event-id
           :account-id account-id}
    statement-id (assoc :statement-id statement-id)))

(defn- statement-line->response
  [{:keys [fact-type amount event-id card-id auth-id clear-id]}]
  (cond-> {:fact_type (csk/->snake_case_string fact-type)
           :amount amount
           :event_id event-id}
    card-id (assoc :card_id card-id)
    auth-id (assoc :auth_id auth-id)
    clear-id (assoc :clear_id clear-id)))

(defn- statement->response
  [{:keys [statement-id account-id status lines total-due]}]
  {:statement_id statement-id
   :account_id account-id
   :status (name status)
   :lines (mapv statement-line->response lines)
   :total_due total-due})

(defn- close-statement-result->response
  [{:keys [outcome statement reason]}]
  (cond-> {:outcome (name outcome)}
    statement (assoc :statement (statement->response statement))
    reason (assoc :reason (csk/->snake_case_string reason))))

(defn- write-status
  "Business rejections stay 200 with outcome=rejected; a blank event id is a
  malformed request instead, since the command was never idempotency-scoped."
  [{:keys [reason]}]
  (if (= :missing-event-id reason) 400 200))

(defn- dispute->response
  [{:keys [dispute-id account-id card-id clear-id auth-id amount status]}]
  (cond-> {:dispute_id dispute-id
           :status (name status)}
    account-id (assoc :account_id account-id)
    card-id (assoc :card_id card-id)
    clear-id (assoc :clear_id clear-id)
    auth-id (assoc :auth_id auth-id)
    amount (assoc :amount amount)))

(defn- parse-query-params
  [query-string]
  (when query-string
    (->> (str/split query-string #"&")
         (map #(str/split % #"=" 2))
         (map (fn [[k v]] [(keyword (csk/->kebab-case k)) v]))
         (into {}))))

(defn- parse-int-opt
  [v]
  (when v (Integer/parseInt v)))

(defn- list-transactions-opts
  [query-string]
  (let [{:keys [card-id status limit offset]} (parse-query-params query-string)]
    (cond-> {}
      card-id (assoc :card-id card-id)
      status (assoc :status (keyword status))
      limit (assoc :limit (parse-int-opt limit))
      offset (assoc :offset (parse-int-opt offset)))))

(defn- customer-me->response
  [{:keys [customer-id account-id]}]
  {:customer_id customer-id
   :account_id account-id})

(defn- account-view->response
  [{:keys [account-id customer-id billing-day status total-open-balance]}]
  {:account_id account-id
   :customer_id customer-id
   :billing_day billing-day
   :status (name status)
   :total_open_balance total-open-balance})

(defn- card-view->response
  [{:keys [card-id credit-limit held open-balance available status last4 token]}]
  {:card_id card-id
   :credit_limit credit-limit
   :held held
   :open_balance open-balance
   :available available
   :status (name status)
   :last4 last4
   :token token})

(defn- timeline-entry->response
  [{:keys [type at amount]}]
  (cond-> {:type (name type)}
    at (assoc :at at)
    amount (assoc :amount amount)))

(defn- transaction->response
  [{:keys [auth-id status amount timeline clear-id settlement-id]}]
  (cond-> {:auth_id auth-id
           :status (name status)
           :amount amount
           :timeline (mapv timeline-entry->response timeline)}
    clear-id (assoc :clear_id clear-id)
    settlement-id (assoc :settlement_id settlement-id)))

(defn- not-found-response
  []
  (json-response 404 {:error "not found"}))

(defn- dispatch-get
  [service uri query-string]
  (cond
    (re-matches #"^/v1/internal/customers/[^/]+$" uri)
    (let [customer-id (last (str/split uri #"/"))]
      (if-let [me (svc/get-customer-me service customer-id)]
        (json-response 200 (customer-me->response me))
        (not-found-response)))

    (re-matches #"^/v1/internal/accounts/[^/]+$" uri)
    (let [account-id (nth (str/split uri #"/") 4)]
      (if-let [view (svc/get-account-view service account-id)]
        (json-response 200 (account-view->response view))
        (not-found-response)))

    (re-matches #"^/v1/internal/accounts/[^/]+/cards$" uri)
    (let [account-id (nth (str/split uri #"/") 4)]
      (if-let [cards (svc/list-card-views service account-id)]
        (json-response 200 {:cards (mapv card-view->response cards)})
        (not-found-response)))

    (re-matches #"^/v1/internal/accounts/[^/]+/cards/[^/]+$" uri)
    (let [parts (str/split uri #"/")
          account-id (nth parts 4)
          card-id (nth parts 6)]
      (if-let [card (svc/get-card-view service account-id card-id)]
        (json-response 200 (card-view->response card))
        (not-found-response)))

    (re-matches #"^/v1/internal/accounts/[^/]+/transactions$" uri)
    (let [account-id (nth (str/split uri #"/") 4)
          opts (list-transactions-opts query-string)]
      (if-let [txs (svc/list-transactions service account-id opts)]
        (json-response 200 {:transactions (mapv transaction->response txs)})
        (not-found-response)))

    (re-matches #"^/v1/internal/accounts/[^/]+/transactions/[^/]+$" uri)
    (let [parts (str/split uri #"/")
          account-id (nth parts 4)
          auth-id (nth parts 6)]
      (if-let [tx (svc/get-transaction service account-id auth-id)]
        (json-response 200 (transaction->response tx))
        (not-found-response)))

    (re-matches #"^/v1/internal/accounts/[^/]+/statements$" uri)
    (let [account-id (nth (str/split uri #"/") 4)]
      (if-let [statements (svc/list-statements service account-id)]
        (json-response 200 {:statements (mapv statement->response statements)})
        (not-found-response)))

    (re-matches #"^/v1/internal/accounts/[^/]+/statements/[^/]+$" uri)
    (let [parts (str/split uri #"/")
          account-id (nth parts 4)
          statement-id (nth parts 6)]
      (if-let [statement (svc/get-statement service account-id statement-id)]
        (json-response 200 (statement->response statement))
        (not-found-response)))

    (re-matches #"^/v1/internal/accounts/[^/]+/disputes$" uri)
    (let [account-id (nth (str/split uri #"/") 4)]
      (if-let [disputes (svc/list-disputes service account-id)]
        (json-response 200 {:disputes (mapv dispute->response disputes)})
        (not-found-response)))

    (re-matches #"^/v1/internal/accounts/[^/]+/disputes/[^/]+$" uri)
    (let [parts (str/split uri #"/")
          account-id (nth parts 4)
          dispute-id (nth parts 6)]
      (if-let [dispute (svc/get-dispute service account-id dispute-id)]
        (json-response 200 (dispute->response dispute))
        (not-found-response)))

    :else
    (not-found-response)))

(defn make-handler
  [service]
  (fn [{:keys [uri request-method body query-string headers]}]
    (try
      (case request-method
        :get (dispatch-get service uri query-string)
        (case [request-method uri]
        [:post "/v1/seed"]
        (let [req (parse-body body)]
          (svc/seed! service (seed-request->domain req))
          (json-response 200 {:ok true}))

        [:post "/v1/apply-auth"]
        (let [req (parse-body body)
              result (svc/apply-auth! service (apply-auth-request->domain req))]
          (json-response 200 (auth-result->response result)))

        [:post "/v1/apply-clear"]
        (let [req (parse-body body)
              result (svc/apply-clear! service (apply-clear-request->domain req))]
          (json-response 200 (clear-result->response result)))

        [:post "/v1/apply-settle"]
        (let [req (parse-body body)
              result (svc/apply-settle! service (apply-settle-request->domain req))]
          (json-response 200 (settle-result->response result)))

        [:post "/v1/apply-expire"]
        (let [req (parse-body body)
              result (svc/apply-expire! service (apply-expire-request->domain req))]
          (json-response 200 (expire-result->response result)))

        [:post "/v1/record-payment"]
        (let [req (with-idempotency-key (parse-body body) headers)
              result (svc/record-payment! service (record-payment-request->domain req))]
          (json-response (write-status result) (payment-result->response result)))

        [:post "/v1/open-dispute"]
        (let [req (with-idempotency-key (parse-body body) headers)
              result (svc/open-dispute! service (open-dispute-request->domain req))]
          (json-response (write-status result) (dispute-result->response result)))

        [:post "/v1/start-dispute-review"]
        (let [req (with-idempotency-key (parse-body body) headers)
              result (svc/start-dispute-review! service (dispute-action-request->domain req))]
          (json-response (write-status result) (dispute-result->response result)))

        [:post "/v1/accept-dispute"]
        (let [req (with-idempotency-key (parse-body body) headers)
              result (svc/accept-dispute! service (dispute-action-request->domain req))]
          (json-response (write-status result) (dispute-result->response result)))

        [:post "/v1/reject-dispute"]
        (let [req (with-idempotency-key (parse-body body) headers)
              result (svc/reject-dispute! service (dispute-action-request->domain req))]
          (json-response (write-status result) (dispute-result->response result)))

        [:post "/v1/close-statement"]
        (let [req (with-idempotency-key (parse-body body) headers)
              result (svc/close-statement! service (close-statement-request->domain req))]
          (json-response (write-status result) (close-statement-result->response result)))

        (json-response 404 {:error "not found"})))
      (catch clojure.lang.ExceptionInfo e
        (if (= :invalid-body (:type (ex-data e)))
          (json-response 400 {:error "invalid request body"})
          (json-response 500 {:error (.getMessage e)})))
      (catch Exception e
        (json-response 500 {:error (.getMessage e)})))))

(defn start-server!
  [service & {:keys [host port] :or {host "0.0.0.0" port 50051}}]
  (http/run-server (make-handler service) {:ip host :port port}))
