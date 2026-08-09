(ns ledger.core.grpc-server-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [ledger.core.grpc-server :as grpc]
            [ledger.store.memory :as mem]
            [ledger.core.service :as svc]))

(defn- post-json [service path body]
  (let [handler (grpc/make-handler service)
        {:keys [status body]} (handler {:request-method :post
                                        :uri path
                                        :body (json/write-str body)})]
    [status (json/read-str body :key-fn keyword)]))

(deftest seed-and-apply-auth-http
  (let [service (svc/create-service (mem/create-store))]
    (testing "seed"
      (let [[status res] (post-json service "/v1/seed"
                                   {:customer_id "c1"
                                    :account_id "a1"
                                    :billing_day 5
                                    :cards [{:card_id "card-1"
                                             :credit_limit 3000
                                             :last4 "9999"
                                             :token "t"}]})]
        (is (= 200 status))
        (is (= {:ok true} res))))
    (testing "apply-auth idempotent"
      (let [req {:event_id "e1"
                 :account_id "a1"
                 :card_id "card-1"
                 :amount 1500
                 :currency "BRL"
                 :merchant_name "Shop"
                 :auth_id "e1"}
            [s1 r1] (post-json service "/v1/apply-auth" req)
            [s2 r2] (post-json service "/v1/apply-auth" req)]
        (is (= 200 s1))
        (is (= 200 s2))
        (is (= "authorized" (:outcome r1)))
        (is (= r1 r2))))))

(deftest http-kit-bytes-body
  (let [service (svc/create-service (mem/create-store))
        handler (grpc/make-handler service)
        payload {:customer_id "c1"
                 :account_id "a1"
                 :billing_day 5
                 :cards [{:card_id "card-1"
                          :credit_limit 3000
                          :last4 "9999"
                          :token "t"}]}
        assert-seed
        (fn [body]
          (let [{:keys [status body]} (handler {:request-method :post
                                                :uri "/v1/seed"
                                                :body body})]
            (is (= 200 status))
            (is (= {:ok true} (json/read-str body :key-fn keyword)))))]
    (testing "ByteArrayInputStream"
      (assert-seed (java.io.ByteArrayInputStream.
                    (.getBytes (json/write-str payload) "UTF-8"))))
    (testing "BytesInputStream"
      (let [bytes (.getBytes (json/write-str payload) "UTF-8")]
        (assert-seed (org.httpkit.BytesInputStream. bytes (alength bytes)))))
    (testing "byte array"
      (assert-seed (.getBytes (json/write-str payload) "UTF-8")))
    (testing "ByteBuffer"
      (assert-seed (java.nio.ByteBuffer/wrap (.getBytes (json/write-str payload) "UTF-8"))))))

(deftest invalid-body-returns-400
  (let [service (svc/create-service (mem/create-store))
        handler (grpc/make-handler service)
        {:keys [status body]} (handler {:request-method :post
                                        :uri "/v1/seed"
                                        :body 42})]
    (is (= 400 status))
    (is (= {:error "invalid request body"} (json/read-str body :key-fn keyword)))))

(deftest decline-reason-uses-snake-case
  (let [service (svc/create-service (mem/create-store))
        _ (post-json service "/v1/seed"
                     {:customer_id "c1"
                      :account_id "a1"
                      :billing_day 5
                      :cards [{:card_id "card-1"
                               :credit_limit 100
                               :last4 "9999"
                               :token "t"}]})
        [_ res] (post-json service "/v1/apply-auth"
                           {:event_id "e-limit"
                            :account_id "a1"
                            :card_id "card-1"
                            :amount 500
                            :currency "BRL"})]
    (is (= "declined" (:outcome res)))
    (is (= "insufficient_limit" (:reason res)))))
