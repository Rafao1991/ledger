(ns ledger.core.grpc-server
  "HTTP JSON transport mirroring ledger.v1.LedgerCore until protoc stubs exist."
  (:require [clojure.data.json :as json]
            [camel-snake-kebab.core :as csk]
            [ledger.core.service :as svc]
            [org.httpkit.server :as http]))

(defn- request-body
  [body]
  (cond
    (string? body) body
    (instance? java.io.InputStream body) (slurp body)
    :else (str body)))

(defn- parse-body
  [body]
  (when-let [raw (not-empty (request-body body))]
    (json/read-str raw :key-fn (comp keyword csk/->kebab-case))))

(defn- json-response
  [status body]
  {:status status
   :headers {"Content-Type" "application/json"}
   :body (json/write-str body)})

(defn- seed-request->domain
  [{:keys [customer-id account-id billing-day cards]}]
  {:customer-id customer-id
   :account-id account-id
   :billing-day billing-day
   :cards (mapv #(select-keys % [:card-id :credit-limit :last4 :token]) cards)})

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
    reason (assoc :reason (name reason))))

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

        (json-response 404 {:error "not found"}))
      (catch Exception e
        (json-response 500 {:error (.getMessage e)})))))

(defn start-server!
  [service & {:keys [host port] :or {host "0.0.0.0" port 50051}}]
  (http/run-server (make-handler service) {:ip host :port port}))
