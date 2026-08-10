(ns ledger.gateway.core-client
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [org.httpkit.client :as http]))

(defn core-url
  []
  (or (System/getenv "CORE_URL") "http://localhost:50051"))

(defn- parse-response
  [{:keys [status body error]}]
  (if error
    (throw (ex-info "core request failed"
                    {:status 502 :type :bad-gateway}
                    error))
    {:status status
     :body (when (and body (not (str/blank? body)))
             (json/read-str body))}))

(defn- http-get
  [path & [query-string]]
  (let [url (str (core-url) path (when query-string (str "?" query-string)))]
    (-> @(http/get url {:as :text})
        parse-response)))

(defn scoped-event-id
  "Namespace a client-chosen Idempotency-Key before it becomes a Core event id.

  Core dedupes on event id across every command and account, so an unscoped key
  would let a caller collide with (or replay) another account's event — for
  example replaying an auth event id as a payment. Scoping by account + command
  keeps each caller's keys inside their own namespace."
  [account-id command idempotency-key]
  (when-not (str/blank? idempotency-key)
    (str account-id ":" command ":" idempotency-key)))

(defn- http-post
  [path body & [event-id]]
  (let [url (str (core-url) path)
        headers (cond-> {"Content-Type" "application/json"}
                  event-id (assoc "Idempotency-Key" event-id))]
    (-> @(http/post url {:as :text
                         :headers headers
                         :body (json/write-str body)})
        parse-response)))

(defn get-me
  [customer-id]
  (http-get (str "/v1/internal/customers/" customer-id)))

(defn get-account
  [account-id]
  (http-get (str "/v1/internal/accounts/" account-id)))

(defn list-cards
  [account-id]
  (http-get (str "/v1/internal/accounts/" account-id "/cards")))

(defn get-card
  [account-id card-id]
  (http-get (str "/v1/internal/accounts/" account-id "/cards/" card-id)))

(defn list-transactions
  [account-id query-string]
  (http-get (str "/v1/internal/accounts/" account-id "/transactions") query-string))

(defn get-transaction
  [account-id auth-id]
  (http-get (str "/v1/internal/accounts/" account-id "/transactions/" auth-id)))

(defn list-statements
  [account-id]
  (http-get (str "/v1/internal/accounts/" account-id "/statements")))

(defn get-statement
  [account-id statement-id]
  (http-get (str "/v1/internal/accounts/" account-id "/statements/" statement-id)))

(defn list-disputes
  [account-id]
  (http-get (str "/v1/internal/accounts/" account-id "/disputes")))

(defn get-dispute
  [account-id dispute-id]
  (http-get (str "/v1/internal/accounts/" account-id "/disputes/" dispute-id)))

(defn record-payment
  [account-id {:keys [card-id amount]} idempotency-key]
  (http-post "/v1/record-payment"
             {:account_id account-id :card_id card-id :amount amount}
             (scoped-event-id account-id "record-payment" idempotency-key)))

(defn open-dispute
  [account-id {:keys [card-id clear-id]} idempotency-key]
  (http-post "/v1/open-dispute"
             {:account_id account-id :card_id card-id :clear_id clear-id}
             (scoped-event-id account-id "open-dispute" idempotency-key)))

(defn start-dispute-review
  [account-id dispute-id idempotency-key]
  (http-post "/v1/start-dispute-review"
             {:account_id account-id :dispute_id dispute-id}
             (scoped-event-id account-id "start-dispute-review" idempotency-key)))

(defn accept-dispute
  [account-id dispute-id idempotency-key]
  (http-post "/v1/accept-dispute"
             {:account_id account-id :dispute_id dispute-id}
             (scoped-event-id account-id "accept-dispute" idempotency-key)))

(defn reject-dispute
  [account-id dispute-id idempotency-key]
  (http-post "/v1/reject-dispute"
             {:account_id account-id :dispute_id dispute-id}
             (scoped-event-id account-id "reject-dispute" idempotency-key)))
