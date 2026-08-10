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
  [port method path & {:keys [body authorization query-string idempotency-key]}]
  (let [url (str "http://127.0.0.1:" port path
                 (when query-string (str "?" query-string)))
        client (.build (HttpClient/newBuilder))
        builder (-> (HttpRequest/newBuilder)
                    (.uri (URI/create url))
                    (.timeout (Duration/ofSeconds 10))
                    (.header "Content-Type" "application/json")
                    (cond-> authorization (.header "Authorization" authorization))
                    (cond-> idempotency-key (.header "Idempotency-Key" idempotency-key)))
        req (if (= method :post)
              (.POST builder (HttpRequest$BodyPublishers/ofString (json/write-str (or body {}))))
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

(defn- clear-payload [event-id auth-id]
  {:event_id event-id
   :account_id "a1"
   :card_id "card-1"
   :auth_id auth-id
   :amount 1500
   :currency "BRL"})

(defn- ops-token []
  (str "Bearer " (mint/mint-token :secret test-jwt-secret
                                  :sub "ops-1"
                                  :account-id "a1"
                                  :roles "ops")))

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

              (testing "payment + dispute accept + statement list after Core close"
                (let [clear-id "e-gw-it-clear-1"
                      customer (bearer-token "a1")
                      ops (ops-token)]
                  (is (= "cleared"
                         (:outcome (:body (http-request core-port :post "/v1/apply-clear"
                                                        :body (clear-payload clear-id auth-id))))))

                  (testing "customer records a payment"
                    (let [{:keys [status body]}
                          (http-request gw-port :post "/v1/payments"
                                       :authorization customer
                                       :idempotency-key "e-gw-it-pay-1"
                                       :body {:card_id "card-1" :amount 200})]
                      (is (= 200 status))
                      (is (= "paid" (:outcome body)))))

                  (testing "customer opens a dispute on the clear"
                    (let [{:keys [status body]}
                          (http-request gw-port :post "/v1/disputes"
                                       :authorization customer
                                       :idempotency-key "e-gw-it-dispute-open-1"
                                       :body {:card_id "card-1" :clear_id clear-id})]
                      (is (= 200 status))
                      (is (= "opened" (:outcome body)))
                      (let [dispute-id (:dispute_id body)]

                        (testing "customer cannot review the dispute"
                          (let [{:keys [status body]}
                                (http-request gw-port :post (str "/v1/disputes/" dispute-id "/review")
                                             :authorization customer
                                             :idempotency-key "e-gw-it-dispute-review-forbidden")]
                            (is (= 403 status))
                            (is (= "ops role required" (:error body)))))

                        (testing "ops moves dispute to review then accepts it"
                          (let [review-r (http-request gw-port :post (str "/v1/disputes/" dispute-id "/review")
                                                       :authorization ops
                                                       :query-string "account_id=a1"
                                                       :idempotency-key "e-gw-it-dispute-review-1")
                                accept-r (http-request gw-port :post (str "/v1/disputes/" dispute-id "/accept")
                                                       :authorization ops
                                                       :query-string "account_id=a1"
                                                       :idempotency-key "e-gw-it-dispute-accept-1")]
                            (is (= 200 (:status review-r)))
                            (is (= "under-review" (:outcome (:body review-r))))
                            (is (= 200 (:status accept-r)))
                            (is (= "accepted" (:outcome (:body accept-r))))))

                        (testing "customer can read the accepted dispute"
                          (let [{:keys [status body]}
                                (http-request gw-port :get (str "/v1/disputes/" dispute-id)
                                             :authorization customer)]
                            (is (= 200 status))
                            (is (= "accepted" (:status body)))))

                        (testing "a second dispute on the credited clear is refused with 422"
                          (let [before (:body (http-request gw-port :get "/v1/cards/card-1"
                                                            :authorization customer))
                                {:keys [status body]}
                                (http-request gw-port :post "/v1/disputes"
                                             :authorization customer
                                             :idempotency-key "e-gw-it-dispute-open-2"
                                             :body {:card_id "card-1" :clear_id clear-id})
                                after (:body (http-request gw-port :get "/v1/cards/card-1"
                                                           :authorization customer))]
                            (is (= 422 status))
                            (is (= "clear_already_disputed" (:reason body)))
                            (is (= (:open_balance before) (:open_balance after)))))

                        (testing "writes without an Idempotency-Key are refused"
                          (let [{:keys [status body]}
                                (http-request gw-port :post "/v1/payments"
                                             :authorization customer
                                             :body {:card_id "card-1" :amount 50})]
                            (is (= 400 status))
                            (is (= "missing Idempotency-Key header" (:error body))))))))

                  (testing "close statement on Core (no public route) then list via Gateway"
                    (is (= "closed"
                           (:outcome (:body (http-request core-port :post "/v1/close-statement"
                                                          :body {:event_id "e-gw-it-close-1"
                                                                 :account_id "a1"})))))

                    (let [close-attempt (http-request gw-port :post "/v1/close-statement"
                                                       :authorization customer
                                                       :body {})]
                      (is (= 404 (:status close-attempt))))

                    (let [{:keys [status body]}
                          (http-request gw-port :get "/v1/statements" :authorization customer)]
                      (is (= 200 status))
                      (is (= 1 (count (:statements body))))))))
              (finally
                (stop-gw :timeout 100))))))
      (finally
        (stop-core :timeout 100)))))
