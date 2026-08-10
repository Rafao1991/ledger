(ns ledger.core.grpc-server-integration-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [ledger.core.grpc-server :as grpc]
            [ledger.core.service :as svc]
            [ledger.store.datomic :as dstore])
  (:import [java.net ServerSocket URI]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers]
           [java.time Duration]))

(defn- free-port []
  (with-open [socket (ServerSocket. 0)]
    (.getLocalPort socket)))

(defn- http-post-json [port path body-map]
  (let [client (.build (HttpClient/newBuilder))
        req (-> (HttpRequest/newBuilder)
                (.uri (URI/create (str "http://127.0.0.1:" port path)))
                (.timeout (Duration/ofSeconds 5))
                (.header "Content-Type" "application/json")
                (.POST (HttpRequest$BodyPublishers/ofString (json/write-str body-map)))
                (.build))
        response (.send client req (HttpResponse$BodyHandlers/ofString))]
  {:status (.statusCode response)
   :body (json/read-str (.body response) :key-fn keyword)}))

(deftest live-http-kit-seed-and-apply-auth
  (let [uri (str "datomic:mem://ledger-it-" (random-uuid))
        store (dstore/connect! {:uri uri})
        service (svc/create-service store)
        port (free-port)
        stop (grpc/start-server! service :host "127.0.0.1" :port port)]
    (try
      (testing "seed via live http-kit"
        (let [{:keys [status body]} (http-post-json port "/v1/seed"
                                                    {:customer_id "c1"
                                                     :account_id "a1"
                                                     :billing_day 5
                                                     :cards [{:card_id "card-1"
                                                              :credit_limit 3000
                                                              :last4 "4242"
                                                              :token "tok_it"}]})]
          (is (= 200 status))
          (is (= {:ok true} body))))

      (testing "apply-auth authorized and idempotent via live http-kit"
        (let [auth-req {:event_id "e-it-1"
                        :account_id "a1"
                        :card_id "card-1"
                        :amount 1500
                        :currency "BRL"
                        :merchant_name "Integration Shop"
                        :auth_id "e-it-1"}
              r1 (http-post-json port "/v1/apply-auth" auth-req)
              r2 (http-post-json port "/v1/apply-auth" auth-req)]
          (is (= 200 (:status r1)))
          (is (= 200 (:status r2)))
          (is (= "authorized" (get-in r1 [:body :outcome])))
          (is (= (:body r1) (:body r2)))))

      (testing "auth clear settle lifecycle via live http-kit"
        (let [auth-req {:event_id "e-it-lc-auth"
                        :account_id "a1"
                        :card_id "card-1"
                        :amount 800
                        :currency "BRL"
                        :merchant_name "Lifecycle Shop"
                        :auth_id "e-it-lc-auth"}
              clear-req {:event_id "e-it-lc-clear"
                         :account_id "a1"
                         :card_id "card-1"
                         :auth_id "e-it-lc-auth"
                         :amount 800
                         :currency "BRL"}
              settle-req {:event_id "e-it-lc-settle"
                          :account_id "a1"
                          :card_id "card-1"
                          :clear_id "e-it-lc-clear"}
              auth-r (http-post-json port "/v1/apply-auth" auth-req)
              clear-r (http-post-json port "/v1/apply-clear" clear-req)
              settle-r (http-post-json port "/v1/apply-settle" settle-req)]
          (is (= 200 (:status auth-r)))
          (is (= "authorized" (get-in auth-r [:body :outcome])))
          (is (= 200 (:status clear-r)))
          (is (= "cleared" (get-in clear-r [:body :outcome])))
          (is (= "e-it-lc-clear" (get-in clear-r [:body :clear_id])))
          (is (= 200 (:status settle-r)))
          (is (= "settled" (get-in settle-r [:body :outcome])))
          (is (= "e-it-lc-clear" (get-in settle-r [:body :clear_id])))))
      (finally
        (stop :timeout 100)))))
