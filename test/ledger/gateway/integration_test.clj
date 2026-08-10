(ns ledger.gateway.integration-test
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [ledger.core.grpc-server :as grpc]
            [ledger.core.service :as svc]
            [ledger.gateway.auth :as auth]
            [ledger.gateway.core-client :as core]
            [ledger.gateway.mint-jwt :as mint]
            [ledger.gateway.rate-limit :as rate-limit]
            [ledger.gateway.server :as gateway]
            [ledger.store.datomic :as dstore])
  (:import [java.net ServerSocket URI]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers]
           [java.time Duration]))

(def ^:private test-jwt-secret "gateway-integration-jwt-secret")

(defn- free-port []
  (with-open [socket (ServerSocket. 0)]
    (.getLocalPort socket)))

(defn- with-altered-roots
  [bindings thunk]
  (let [saved (into {} (map (fn [[v f]] [v (var-get v)]) bindings))]
    (try
      (doseq [[v f] bindings] (alter-var-root v (constantly f)))
      (thunk)
      (finally
        (doseq [[v orig] saved]
          (alter-var-root v (constantly orig)))))))

(defn- with-gateway-env
  "Mirror GATEWAY_JWT_SECRET + CORE_URL for http-kit worker threads."
  [core-port thunk]
  (System/setProperty "GATEWAY_JWT_SECRET" test-jwt-secret)
  (with-altered-roots {#'core/core-url (fn [] (str "http://127.0.0.1:" core-port))
                       #'auth/jwt-secret (constantly test-jwt-secret)}
    thunk))

(defn- http-request
  [port method path & {:keys [body authorization query-string]}]
  (let [url (str "http://127.0.0.1:" port path
                 (when query-string (str "?" query-string)))
        client (.build (HttpClient/newBuilder))
        builder (-> (HttpRequest/newBuilder)
                    (.uri (URI/create url))
                    (.timeout (Duration/ofSeconds 10))
                    (.header "Content-Type" "application/json")
                    (cond-> authorization (.header "Authorization" authorization)))
        req (if body
              (.POST builder (HttpRequest$BodyPublishers/ofString (json/write-str body)))
              (.GET builder))
        response (.send client (.build req) (HttpResponse$BodyHandlers/ofString))]
    {:status (.statusCode response)
     :body (let [s (.body response)]
             (when (and s (not (str/blank? s)))
               (json/read-str s :key-fn keyword)))}))

(defn- bearer-token
  [account-id]
  (str "Bearer " (mint/mint-token :secret test-jwt-secret
                                  :sub "c1"
                                  :account-id account-id
                                  :roles "customer")))

(defn- seed-payload []
  {:customer_id "c1"
   :account_id "a1"
   :billing_day 5
   :cards [{:card_id "card-1"
            :credit_limit 3000
            :last4 "4242"
            :token "tok_gw_it"}]})

(defn- auth-payload [auth-id]
  {:event_id auth-id
   :account_id "a1"
   :card_id "card-1"
   :amount 1500
   :currency "BRL"
   :merchant_name "Gateway Integration Shop"
   :auth_id auth-id})

(deftest gateway-core-read-integration
  (rate-limit/reset-buckets!)
  (let [uri (str "datomic:mem://ledger-gw-it-" (random-uuid))
        store (dstore/connect! {:uri uri})
        service (svc/create-service store)
        core-port (free-port)
        gw-port (free-port)
        auth-id "e-gw-it-1"
        stop-core (grpc/start-server! service :host "127.0.0.1" :port core-port)]
    (try
      (is (= 200 (:status (http-request core-port :post "/v1/seed" :body (seed-payload)))))
      (is (= "authorized"
             (:outcome (:body (http-request core-port :post "/v1/apply-auth"
                                            :body (auth-payload auth-id))))))

      (with-gateway-env core-port
        (fn []
          (let [stop-gw (gateway/start-server! :host "127.0.0.1" :port gw-port)]
            (try
              (testing "401 without token"
                (let [{:keys [status body]} (http-request gw-port :get "/v1/cards")]
                  (is (= 401 status))
                  (is (= "missing authorization" (:error body)))))

              (testing "403 customer wrong account query"
                (let [{:keys [status body]} (http-request gw-port :get "/v1/cards"
                                                            :authorization (bearer-token "a1")
                                                            :query-string "account_id=a2")]
                  (is (= 403 status))
                  (is (= "customer cannot access another account" (:error body)))))

              (testing "200 happy path — cards and transaction by auth id"
                (let [auth (bearer-token "a1")
                      cards-r (http-request gw-port :get "/v1/cards" :authorization auth)
                      tx-r (http-request gw-port :get (str "/v1/transactions/" auth-id)
                                         :authorization auth)]
                  (is (= 200 (:status cards-r)))
                  (is (= "card-1" (:card_id (first (:cards (:body cards-r))))))
                  (is (= 200 (:status tx-r)))
                  (is (= auth-id (:auth_id (:body tx-r))))
                  (is (= "authorized" (:status (:body tx-r))))))
              (finally
                (stop-gw :timeout 100))))))
      (finally
        (stop-core :timeout 100)))))
