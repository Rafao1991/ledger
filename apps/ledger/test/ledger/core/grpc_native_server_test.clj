(ns ledger.core.grpc-native-server-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.core.grpc-native-server :as grpc]
            [ledger.core.service :as svc]
            [ledger.store.memory :as mem])
  (:import [io.grpc ManagedChannel Server StatusRuntimeException]
           [io.grpc.inprocess InProcessChannelBuilder InProcessServerBuilder]
           [ledger.v1 LedgerCoreGrpc
            SeedRequest CardSeed
            ApplyAuthRequest ApplyClearRequest ApplySettleRequest ApplyExpireRequest
            GetCustomerRequest GetAccountRequest ListCardsRequest GetCardRequest
            ListTransactionsRequest GetTransactionRequest
            ListStatementsRequest GetStatementRequest
            ListDisputesRequest GetDisputeRequest
            CloseStatementRequest OpenDisputeRequest DisputeActionRequest
            RecordPaymentRequest]))

(defn- with-stub
  "Starts an in-process LedgerCore server backed by a fresh memory-store
   service, hands a blocking stub to f, tears both down afterward."
  [f]
  (let [service (svc/create-service (mem/create-store))
        server-name (str (java.util.UUID/randomUUID))
        ^Server server (-> (InProcessServerBuilder/forName server-name)
                           (.directExecutor)
                           (.addService (grpc/make-service service))
                           (.build)
                           (.start))
        ^ManagedChannel channel (-> (InProcessChannelBuilder/forName server-name)
                                    (.directExecutor)
                                    (.build))
        stub (LedgerCoreGrpc/newBlockingStub channel)]
    (try
      (f stub)
      (finally
        (.shutdownNow channel)
        (.shutdownNow server)))))

(defn- seed-request
  ([] (seed-request "card-1" 3000))
  ([card-id credit-limit]
   (-> (SeedRequest/newBuilder)
       (.setCustomerId "c1")
       (.setAccountId "a1")
       (.setBillingDay 5)
       (.addCards (-> (CardSeed/newBuilder)
                      (.setCardId card-id)
                      (.setCreditLimit credit-limit)
                      (.setLast4 "9999")
                      (.setToken "t")
                      (.build)))
       (.build))))

(deftest seed-and-apply-auth-grpc
  (with-stub
   (fn [stub]
     (testing "seed"
       (is (true? (.getOk (.seed stub (seed-request))))))
     (testing "apply-auth idempotent"
       (let [req (-> (ApplyAuthRequest/newBuilder)
                     (.setEventId "e1")
                     (.setAccountId "a1")
                     (.setCardId "card-1")
                     (.setAmount 1500)
                     (.setCurrency "BRL")
                     (.setMerchantName "Shop")
                     (.setAuthId "e1")
                     (.build))
             r1 (.applyAuth stub req)
             r2 (.applyAuth stub req)]
         (is (= "authorized" (.getOutcome r1)))
         (is (= (.getAuthId r1) (.getAuthId r2)))
         (is (= (.getOutcome r1) (.getOutcome r2))))))))

(deftest seed-existing-account-is-already-exists-grpc
  (with-stub
   (fn [stub]
     (is (true? (.getOk (.seed stub (seed-request)))))
     (let [ex (try
                (.seed stub (seed-request))
                nil
                (catch StatusRuntimeException e e))]
       (is (some? ex))
       (is (= io.grpc.Status$Code/ALREADY_EXISTS (.getCode (.getStatus ex))))
       (is (re-find #"account already exists" (.getMessage ex)))))))

(deftest decline-reason-uses-snake-case-grpc
  (with-stub
   (fn [stub]
     (.seed stub (seed-request "card-1" 100))
     (let [res (.applyAuth stub (-> (ApplyAuthRequest/newBuilder)
                                    (.setEventId "e-limit")
                                    (.setAccountId "a1")
                                    (.setCardId "card-1")
                                    (.setAmount 500)
                                    (.setCurrency "BRL")
                                    (.build)))]
       (is (= "declined" (.getOutcome res)))
       (is (= "insufficient_limit" (.getReason res)))))))

(deftest auth-clear-settle-grpc
  (with-stub
   (fn [stub]
     (.seed stub (seed-request))
     (let [auth-req (-> (ApplyAuthRequest/newBuilder)
                        (.setEventId "e-auth") (.setAccountId "a1") (.setCardId "card-1")
                        (.setAmount 1000) (.setCurrency "BRL") (.setMerchantName "Shop")
                        (.setAuthId "e-auth") (.build))
           _ (.applyAuth stub auth-req)
           clear-req (-> (ApplyClearRequest/newBuilder)
                        (.setEventId "e-clear") (.setAccountId "a1") (.setCardId "card-1")
                        (.setAuthId "e-auth") (.setAmount 1000) (.setCurrency "BRL") (.build))
           clear-res (.applyClear stub clear-req)
           clear-res2 (.applyClear stub clear-req)
           settle-req (-> (ApplySettleRequest/newBuilder)
                          (.setEventId "e-settle") (.setAccountId "a1") (.setCardId "card-1")
                          (.setClearId "e-clear") (.build))
           settle-res (.applySettle stub settle-req)
           settle-res2 (.applySettle stub settle-req)]
       (is (= "cleared" (.getOutcome clear-res)))
       (is (= "e-auth" (.getAuthId clear-res)))
       (is (= "e-clear" (.getClearId clear-res)))
       (is (= (.getOutcome clear-res) (.getOutcome clear-res2)))
       (is (= "settled" (.getOutcome settle-res)))
       (is (= "e-clear" (.getClearId settle-res)))
       (is (= "e-settle" (.getSettlementId settle-res)))
       (is (= (.getOutcome settle-res) (.getOutcome settle-res2)))))))

(deftest lifecycle-rejected-returns-snake-case-reason-grpc
  (with-stub
   (fn [stub]
     (.seed stub (seed-request))
     (let [clear-res (.applyClear stub (-> (ApplyClearRequest/newBuilder)
                                           (.setEventId "e-clear-miss") (.setAccountId "a1")
                                           (.setCardId "card-1") (.setAuthId "missing")
                                           (.setAmount 1000) (.setCurrency "BRL") (.build)))
           expire-res (.applyExpire stub (-> (ApplyExpireRequest/newBuilder)
                                             (.setEventId "e-expire-miss") (.setAccountId "a1")
                                             (.setCardId "card-1") (.setAuthId "missing") (.build)))]
       (is (= "rejected" (.getOutcome clear-res)))
       (is (= "auth_not_found" (.getReason clear-res)))
       (is (= "rejected" (.getOutcome expire-res)))
       (is (= "auth_not_found" (.getReason expire-res)))))))

(deftest expire-after-auth-grpc
  (with-stub
   (fn [stub]
     (.seed stub (seed-request))
     (.applyAuth stub (-> (ApplyAuthRequest/newBuilder)
                          (.setEventId "e-auth-exp") (.setAccountId "a1") (.setCardId "card-1")
                          (.setAmount 500) (.setCurrency "BRL") (.setAuthId "e-auth-exp") (.build)))
     (let [res (.applyExpire stub (-> (ApplyExpireRequest/newBuilder)
                                      (.setEventId "e-expire") (.setAccountId "a1")
                                      (.setCardId "card-1") (.setAuthId "e-auth-exp") (.build)))]
       (is (= "expired" (.getOutcome res)))
       (is (= "e-auth-exp" (.getAuthId res)))))))

(defn- seed-and-clear-a-transaction!
  [stub]
  (.seed stub (seed-request))
  (.applyAuth stub (-> (ApplyAuthRequest/newBuilder)
                       (.setEventId "e-auth") (.setAccountId "a1") (.setCardId "card-1")
                       (.setAmount 1000) (.setCurrency "BRL") (.setMerchantName "Shop")
                       (.setAuthId "e-auth") (.build)))
  (.applyClear stub (-> (ApplyClearRequest/newBuilder)
                        (.setEventId "e-clear") (.setAccountId "a1") (.setCardId "card-1")
                        (.setAuthId "e-auth") (.setAmount 1000) (.setCurrency "BRL") (.build))))

(deftest reads-grpc
  (with-stub
   (fn [stub]
     (seed-and-clear-a-transaction! stub)
     (let [me (.getCustomer stub (-> (GetCustomerRequest/newBuilder) (.setCustomerId "c1") (.build)))
           acc (.getAccount stub (-> (GetAccountRequest/newBuilder) (.setAccountId "a1") (.build)))
           cards (.listCards stub (-> (ListCardsRequest/newBuilder) (.setAccountId "a1") (.build)))
           card (.getCard stub (-> (GetCardRequest/newBuilder) (.setAccountId "a1") (.setCardId "card-1") (.build)))
           txs (.listTransactions stub (-> (ListTransactionsRequest/newBuilder) (.setAccountId "a1") (.build)))
           tx (.getTransaction stub (-> (GetTransactionRequest/newBuilder) (.setAccountId "a1") (.setAuthId "e-auth") (.build)))]
       (is (= "c1" (.getCustomerId me)))
       (is (= "a1" (.getAccountId me)))
       (is (= 1000 (.getTotalOpenBalance acc)))
       (is (= 0 (.getHeld (first (.getCardsList cards)))))
       (is (= 2000 (.getAvailable (first (.getCardsList cards)))))
       (is (= "card-1" (.getCardId (.getCard card))))
       (is (= "cleared" (.getStatus (first (.getTransactionsList txs)))))
       (is (= "e-clear" (.getClearId (.getTransaction tx))))))))

(deftest missing-reads-return-not-found-grpc
  (with-stub
   (fn [stub]
     (seed-and-clear-a-transaction! stub)
     (is (thrown? StatusRuntimeException
                  (.getAccount stub (-> (GetAccountRequest/newBuilder) (.setAccountId "missing") (.build)))))
     (is (thrown? StatusRuntimeException
                  (.getCard stub (-> (GetCardRequest/newBuilder) (.setAccountId "a1") (.setCardId "missing") (.build)))))
     (is (thrown? StatusRuntimeException
                  (.getTransaction stub (-> (GetTransactionRequest/newBuilder) (.setAccountId "a1") (.setAuthId "missing") (.build))))))))

(deftest close-statement-then-list-and-get-statements-grpc
  (with-stub
   (fn [stub]
     (seed-and-clear-a-transaction! stub)
     (let [close-res (.closeStatement stub (-> (CloseStatementRequest/newBuilder)
                                               (.setEventId "e-close") (.setAccountId "a1") (.build)))
           statement-id (.getStatementId (.getStatement close-res))
           listed (.listStatements stub (-> (ListStatementsRequest/newBuilder) (.setAccountId "a1") (.build)))
           got (.getStatement stub (-> (GetStatementRequest/newBuilder) (.setAccountId "a1") (.setStatementId statement-id) (.build)))]
       (is (= "closed" (.getOutcome close-res)))
       (is (= 1000 (.getTotalDue (.getStatement close-res))))
       (is (= 1 (.getStatementsCount listed)))
       (is (= statement-id (.getStatementId (.getStatement got))))))))

(deftest dispute-lifecycle-and-list-disputes-grpc
  (with-stub
   (fn [stub]
     (seed-and-clear-a-transaction! stub)
     (let [open-res (.openDispute stub (-> (OpenDisputeRequest/newBuilder)
                                           (.setEventId "e-open") (.setAccountId "a1")
                                           (.setCardId "card-1") (.setClearId "e-clear") (.build)))
           dispute-id (.getDisputeId open-res)
           _ (.startDisputeReview stub (-> (DisputeActionRequest/newBuilder)
                                           (.setEventId "e-review") (.setAccountId "a1")
                                           (.setDisputeId dispute-id) (.build)))
           accept-res (.acceptDispute stub (-> (DisputeActionRequest/newBuilder)
                                               (.setEventId "e-accept") (.setAccountId "a1")
                                               (.setDisputeId dispute-id) (.build)))
           listed (.listDisputes stub (-> (ListDisputesRequest/newBuilder) (.setAccountId "a1") (.build)))
           got (.getDispute stub (-> (GetDisputeRequest/newBuilder) (.setAccountId "a1") (.setDisputeId dispute-id) (.build)))]
       (is (= "opened" (.getOutcome open-res)))
       (is (= "accepted" (.getOutcome accept-res)))
       (is (= 1 (.getDisputesCount listed)))
       (is (= "accepted" (.getStatus (.getDispute got))))))))

(deftest record-payment-grpc
  (with-stub
   (fn [stub]
     (seed-and-clear-a-transaction! stub)
     (let [req (-> (RecordPaymentRequest/newBuilder)
                   (.setEventId "e-pay") (.setAccountId "a1") (.setCardId "card-1")
                   (.setAmount 400) (.setCurrency "BRL") (.build))
           r1 (.recordPayment stub req)
           r2 (.recordPayment stub req)]
       (is (= "paid" (.getOutcome r1)))
       (is (= (.getOutcome r1) (.getOutcome r2)))))))

(deftest writes-without-event-id-are-invalid-argument-grpc
  (with-stub
   (fn [stub]
     (seed-and-clear-a-transaction! stub)
     (is (thrown? StatusRuntimeException
                  (.recordPayment stub (-> (RecordPaymentRequest/newBuilder)
                                           (.setAccountId "a1") (.setCardId "card-1")
                                           (.setAmount 400) (.setCurrency "BRL") (.build)))))
     (is (thrown? StatusRuntimeException
                  (.openDispute stub (-> (OpenDisputeRequest/newBuilder)
                                         (.setAccountId "a1") (.setCardId "card-1")
                                         (.setClearId "e-clear") (.build)))))
     (is (thrown? StatusRuntimeException
                  (.closeStatement stub (-> (CloseStatementRequest/newBuilder) (.setAccountId "a1") (.build))))))))

(deftest dispute-reject-grpc
  (with-stub
   (fn [stub]
     (seed-and-clear-a-transaction! stub)
     (let [open-res (.openDispute stub (-> (OpenDisputeRequest/newBuilder)
                                           (.setEventId "e-open") (.setAccountId "a1")
                                           (.setCardId "card-1") (.setClearId "e-clear") (.build)))
           dispute-id (.getDisputeId open-res)
           _ (.startDisputeReview stub (-> (DisputeActionRequest/newBuilder)
                                           (.setEventId "e-review") (.setAccountId "a1")
                                           (.setDisputeId dispute-id) (.build)))
           reject-res (.rejectDispute stub (-> (DisputeActionRequest/newBuilder)
                                               (.setEventId "e-reject") (.setAccountId "a1")
                                               (.setDisputeId dispute-id) (.build)))]
       (is (= "rejected" (.getOutcome reject-res)))))))
