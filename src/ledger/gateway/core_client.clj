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
