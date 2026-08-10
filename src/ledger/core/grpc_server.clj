(ns ledger.core.grpc-server
  "HTTP JSON transport mirroring ledger.v1.LedgerCore until protoc stubs exist."
  (:require [clojure.data.json :as json]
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

(defn make-handler
  [service]
  (fn [{:keys [uri request-method body]}]
    (try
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

        (json-response 404 {:error "not found"}))
      (catch clojure.lang.ExceptionInfo e
        (if (= :invalid-body (:type (ex-data e)))
          (json-response 400 {:error "invalid request body"})
          (json-response 500 {:error (.getMessage e)})))
      (catch Exception e
        (json-response 500 {:error (.getMessage e)})))))

(defn start-server!
  [service & {:keys [host port] :or {host "0.0.0.0" port 50051}}]
  (http/run-server (make-handler service) {:ip host :port port}))
