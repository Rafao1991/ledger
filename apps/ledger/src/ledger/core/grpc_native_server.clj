(ns ledger.core.grpc-native-server
  "Real io.grpc.Server implementing ledger.v1.LedgerCore (proto/ledger/v1/core.proto),
   generated via `make gen-proto`. Delegates to ledger.core.service — sole Core
   transport on LEDGER_CORE_GRPC_PORT (default 50052).

   Status code convention: business rejections stay Status/OK with
   outcome=\"rejected\" in the response body (mirrors HTTP-JSON's 200 +
   outcome=rejected); a blank event id on a write RPC is Status/INVALID_ARGUMENT
   instead, since the command was never idempotency-scoped; a missing entity on
   a read RPC is Status/NOT_FOUND.

   Reason fields use csk/->snake_case_string, matching HTTP-JSON's wire format
   exactly — including its existing inconsistency where outcome/status/type
   fields use plain (name ...) and are NOT snake-cased. That's intentional
   parity with the existing transport, not a bug to fix here."
  (:require [camel-snake-kebab.core :as csk]
            [ledger.core.service :as svc])
  (:import [io.grpc Status]
           [io.grpc.stub StreamObserver]
           [ledger.v1
            LedgerCoreGrpc$LedgerCoreImplBase
            SeedResponse
            ApplyAuthResponse ApplyClearResponse ApplySettleResponse ApplyExpireResponse
            GetCustomerRequest GetCustomerResponse
            GetAccountRequest GetAccountResponse
            CardView ListCardsRequest ListCardsResponse
            GetCardRequest GetCardResponse
            TimelineEntry TransactionView
            ListTransactionsRequest ListTransactionsResponse
            GetTransactionRequest GetTransactionResponse
            StatementLine StatementView
            ListStatementsRequest ListStatementsResponse
            GetStatementRequest GetStatementResponse
            DisputeView ListDisputesRequest ListDisputesResponse
            GetDisputeRequest GetDisputeResponse
            RecordPaymentRequest RecordPaymentResponse
            OpenDisputeRequest OpenDisputeResponse
            DisputeActionRequest DisputeActionResponse
            CloseStatementRequest CloseStatementResponse]))
(defn- blank->nil
  [s]
  (when (seq s) s))

(defn- respond!
  [^StreamObserver observer response]
  (.onNext observer response)
  (.onCompleted observer))

(defn- fail!
  [^StreamObserver observer ^Status status message]
  (.onError observer (-> status (.withDescription message) .asRuntimeException)))

;; ---- Seed ----

(defn- card-seed->domain
  [card]
  {:card-id (.getCardId card)
   :credit-limit (.getCreditLimit card)
   :last4 (.getLast4 card)
   :token (.getToken card)})

(defn- seed-request->domain
  [request]
  {:customer-id (.getCustomerId request)
   :account-id (.getAccountId request)
   :billing-day (.getBillingDay request)
   :cards (mapv card-seed->domain (.getCardsList request))})

;; ---- ApplyAuth ----

(defn- apply-auth-request->domain
  [request]
  (cond-> {:event-id (.getEventId request)
           :account-id (.getAccountId request)
           :card-id (.getCardId request)
           :amount (.getAmount request)
           :currency (.getCurrency request)}
    (blank->nil (.getMerchantName request)) (assoc :merchant {:name (.getMerchantName request)})
    (blank->nil (.getAuthId request)) (assoc :auth-id (.getAuthId request))))

(defn- auth-result->response
  [{:keys [outcome auth-id reason]}]
  (.build
   (cond-> (-> (ApplyAuthResponse/newBuilder)
               (.setOutcome (name outcome))
               (.setAuthId (or auth-id "")))
     reason (.setReason (csk/->snake_case_string reason)))))

;; ---- ApplyClear ----

(defn- apply-clear-request->domain
  [request]
  (cond-> {:event-id (.getEventId request)
           :account-id (.getAccountId request)
           :card-id (.getCardId request)
           :auth-id (.getAuthId request)
           :amount (.getAmount request)
           :currency (.getCurrency request)}
    (blank->nil (.getClearId request)) (assoc :clear-id (.getClearId request))))

(defn- clear-result->response
  [{:keys [outcome auth-id clear-id reason]}]
  (.build
   (cond-> (-> (ApplyClearResponse/newBuilder) (.setOutcome (name outcome)))
     auth-id (.setAuthId auth-id)
     clear-id (.setClearId clear-id)
     reason (.setReason (csk/->snake_case_string reason)))))

;; ---- ApplySettle ----

(defn- apply-settle-request->domain
  [request]
  (cond-> {:event-id (.getEventId request)
           :account-id (.getAccountId request)
           :card-id (.getCardId request)
           :clear-id (.getClearId request)}
    (blank->nil (.getSettlementId request)) (assoc :settlement-id (.getSettlementId request))))

(defn- settle-result->response
  [{:keys [outcome clear-id settlement-id reason]}]
  (.build
   (cond-> (-> (ApplySettleResponse/newBuilder) (.setOutcome (name outcome)))
     clear-id (.setClearId clear-id)
     settlement-id (.setSettlementId settlement-id)
     reason (.setReason (csk/->snake_case_string reason)))))

;; ---- ApplyExpire ----

(defn- apply-expire-request->domain
  [request]
  {:event-id (.getEventId request)
   :account-id (.getAccountId request)
   :card-id (.getCardId request)
   :auth-id (.getAuthId request)})

(defn- expire-result->response
  [{:keys [outcome auth-id reason]}]
  (.build
   (cond-> (-> (ApplyExpireResponse/newBuilder)
               (.setOutcome (name outcome))
               (.setAuthId (or auth-id "")))
     reason (.setReason (csk/->snake_case_string reason)))))

;; ---- Reads ----

(defn- customer-me->response
  [{:keys [customer-id account-id]}]
  (-> (GetCustomerResponse/newBuilder)
      (.setCustomerId customer-id)
      (.setAccountId account-id)
      (.build)))

(defn- account-view->response
  [{:keys [account-id customer-id billing-day status total-open-balance]}]
  (-> (GetAccountResponse/newBuilder)
      (.setAccountId account-id)
      (.setCustomerId customer-id)
      (.setBillingDay billing-day)
      (.setStatus (name status))
      (.setTotalOpenBalance total-open-balance)
      (.build)))

(defn- card-view->response
  [{:keys [card-id credit-limit held open-balance available status last4 token]}]
  (-> (CardView/newBuilder)
      (.setCardId card-id)
      (.setCreditLimit credit-limit)
      (.setHeld held)
      (.setOpenBalance open-balance)
      (.setAvailable available)
      (.setStatus (name status))
      (.setLast4 (or last4 ""))
      (.setToken (or token ""))
      (.build)))

(defn- timeline-entry->response
  [{:keys [type at amount]}]
  (.build
   (cond-> (-> (TimelineEntry/newBuilder) (.setType (name type)))
     at (.setAt at)
     amount (.setAmount amount))))

(defn- transaction->response
  [{:keys [auth-id status amount timeline clear-id settlement-id]}]
  (.build
   (cond-> (-> (TransactionView/newBuilder)
               (.setAuthId auth-id)
               (.setStatus (name status))
               (.setAmount (long (or amount 0)))
               (.addAllTimeline (mapv timeline-entry->response timeline)))
     clear-id (.setClearId clear-id)
     settlement-id (.setSettlementId settlement-id))))

(defn- statement-line->response
  [{:keys [fact-type amount event-id card-id auth-id clear-id]}]
  (.build
   (cond-> (-> (StatementLine/newBuilder)
               (.setFactType (csk/->snake_case_string fact-type))
               (.setAmount amount)
               (.setEventId event-id))
     card-id (.setCardId card-id)
     auth-id (.setAuthId auth-id)
     clear-id (.setClearId clear-id))))

(defn- statement->response
  [{:keys [statement-id account-id status lines total-due]}]
  (-> (StatementView/newBuilder)
      (.setStatementId statement-id)
      (.setAccountId account-id)
      (.setStatus (name status))
      (.addAllLines (mapv statement-line->response lines))
      (.setTotalDue total-due)
      (.build)))

(defn- dispute->response
  [{:keys [dispute-id account-id card-id clear-id auth-id amount status]}]
  (.build
   (cond-> (-> (DisputeView/newBuilder)
               (.setDisputeId dispute-id)
               (.setStatus (name status)))
     account-id (.setAccountId account-id)
     card-id (.setCardId card-id)
     clear-id (.setClearId clear-id)
     auth-id (.setAuthId auth-id)
     amount (.setAmount amount))))

(defn- list-transactions-opts
  "proto3 int32 has no null — 0 and 'unset' are indistinguishable, so 0 is
   treated as 'not provided' here, same effective default the store already
   applies when the option key is absent."
  [request]
  (cond-> {}
    (blank->nil (.getCardId request)) (assoc :card-id (.getCardId request))
    (blank->nil (.getStatus request)) (assoc :status (keyword (.getStatus request)))
    (pos? (.getLimit request)) (assoc :limit (.getLimit request))
    (pos? (.getOffset request)) (assoc :offset (.getOffset request))))

;; ---- Writes (record-payment, dispute lifecycle, close-statement) ----
;; All four go through ledger.core.service's with-event-id guard, which
;; rejects with {:reason :missing-event-id} on a blank event id — map that
;; one case to INVALID_ARGUMENT, everything else stays Status/OK per the
;; namespace's status-code convention documented at the top of this file.

(defn- respond-write!
  [responseObserver result ->response]
  (if (= :missing-event-id (:reason result))
    (fail! responseObserver Status/INVALID_ARGUMENT "missing event id")
    (respond! responseObserver (->response result))))

(defn- record-payment-request->domain
  [request]
  {:event-id (.getEventId request)
   :account-id (.getAccountId request)
   :card-id (.getCardId request)
   :amount (.getAmount request)
   :currency (.getCurrency request)})

(defn- payment-result->response
  [{:keys [outcome reason]}]
  (.build
   (cond-> (-> (RecordPaymentResponse/newBuilder) (.setOutcome (name outcome)))
     reason (.setReason (csk/->snake_case_string reason)))))

(defn- open-dispute-request->domain
  [request]
  (cond-> {:event-id (.getEventId request)
           :account-id (.getAccountId request)
           :card-id (.getCardId request)
           :clear-id (.getClearId request)}
    (blank->nil (.getDisputeId request)) (assoc :dispute-id (.getDisputeId request))))

(defn- open-dispute-result->response
  [{:keys [outcome dispute-id reason]}]
  (.build
   (cond-> (-> (OpenDisputeResponse/newBuilder)
               (.setOutcome (name outcome))
               (.setDisputeId (or dispute-id "")))
     reason (.setReason (csk/->snake_case_string reason)))))

(defn- dispute-action-request->domain
  [request]
  {:event-id (.getEventId request)
   :account-id (.getAccountId request)
   :dispute-id (.getDisputeId request)})

(defn- dispute-action-result->response
  [{:keys [outcome dispute-id reason]}]
  (.build
   (cond-> (-> (DisputeActionResponse/newBuilder)
               (.setOutcome (name outcome))
               (.setDisputeId (or dispute-id "")))
     reason (.setReason (csk/->snake_case_string reason)))))

(defn- close-statement-request->domain
  [request]
  (cond-> {:event-id (.getEventId request)
           :account-id (.getAccountId request)}
    (blank->nil (.getStatementId request)) (assoc :statement-id (.getStatementId request))))

(defn- close-statement-result->response
  [{:keys [outcome statement reason]}]
  (.build
   (cond-> (-> (CloseStatementResponse/newBuilder) (.setOutcome (name outcome)))
     statement (.setStatement (statement->response statement))
     reason (.setReason (csk/->snake_case_string reason)))))

(defn make-service
  "Builds the BindableService implementation of ledger.v1.LedgerCore, wired to
   `service` (a ledger.core.service instance, e.g. (svc/create-service store))."
  [service]
  (proxy [LedgerCoreGrpc$LedgerCoreImplBase] []
    (seed [request responseObserver]
      (try
        (svc/seed! service (seed-request->domain request))
        (respond! responseObserver (-> (SeedResponse/newBuilder) (.setOk true) (.build)))
        (catch Exception e
          (if (= :account-already-exists (:reason (ex-data e)))
            (fail! responseObserver Status/ALREADY_EXISTS "account already exists")
            (throw e)))))

    (applyAuth [request responseObserver]
      (respond-write! responseObserver
                      (svc/apply-auth! service (apply-auth-request->domain request))
                      auth-result->response))

    (applyClear [request responseObserver]
      (respond-write! responseObserver
                      (svc/apply-clear! service (apply-clear-request->domain request))
                      clear-result->response))

    (applySettle [request responseObserver]
      (respond-write! responseObserver
                      (svc/apply-settle! service (apply-settle-request->domain request))
                      settle-result->response))

    (applyExpire [request responseObserver]
      (respond-write! responseObserver
                      (svc/apply-expire! service (apply-expire-request->domain request))
                      expire-result->response))

    (getCustomer [request responseObserver]
      (if-let [me (svc/get-customer-me service (.getCustomerId request))]
        (respond! responseObserver (customer-me->response me))
        (fail! responseObserver Status/NOT_FOUND "customer not found")))

    (getAccount [request responseObserver]
      (if-let [view (svc/get-account-view service (.getAccountId request))]
        (respond! responseObserver (account-view->response view))
        (fail! responseObserver Status/NOT_FOUND "account not found")))

    (listCards [request responseObserver]
      (if-let [cards (svc/list-card-views service (.getAccountId request))]
        (respond! responseObserver
                  (-> (ListCardsResponse/newBuilder)
                      (.addAllCards (mapv card-view->response cards))
                      (.build)))
        (fail! responseObserver Status/NOT_FOUND "account not found")))

    (getCard [request responseObserver]
      (if-let [card (svc/get-card-view service (.getAccountId request) (.getCardId request))]
        (respond! responseObserver
                  (-> (GetCardResponse/newBuilder) (.setCard (card-view->response card)) (.build)))
        (fail! responseObserver Status/NOT_FOUND "card not found")))

    (listTransactions [request responseObserver]
      (if-let [txs (svc/list-transactions service (.getAccountId request) (list-transactions-opts request))]
        (respond! responseObserver
                  (-> (ListTransactionsResponse/newBuilder)
                      (.addAllTransactions (mapv transaction->response txs))
                      (.build)))
        (fail! responseObserver Status/NOT_FOUND "account not found")))

    (getTransaction [request responseObserver]
      (if-let [tx (svc/get-transaction service (.getAccountId request) (.getAuthId request))]
        (respond! responseObserver
                  (-> (GetTransactionResponse/newBuilder) (.setTransaction (transaction->response tx)) (.build)))
        (fail! responseObserver Status/NOT_FOUND "transaction not found")))

    (listStatements [request responseObserver]
      (if-let [statements (svc/list-statements service (.getAccountId request))]
        (respond! responseObserver
                  (-> (ListStatementsResponse/newBuilder)
                      (.addAllStatements (mapv statement->response statements))
                      (.build)))
        (fail! responseObserver Status/NOT_FOUND "account not found")))

    (getStatement [request responseObserver]
      (if-let [statement (svc/get-statement service (.getAccountId request) (.getStatementId request))]
        (respond! responseObserver
                  (-> (GetStatementResponse/newBuilder) (.setStatement (statement->response statement)) (.build)))
        (fail! responseObserver Status/NOT_FOUND "statement not found")))

    (listDisputes [request responseObserver]
      (if-let [disputes (svc/list-disputes service (.getAccountId request))]
        (respond! responseObserver
                  (-> (ListDisputesResponse/newBuilder)
                      (.addAllDisputes (mapv dispute->response disputes))
                      (.build)))
        (fail! responseObserver Status/NOT_FOUND "account not found")))

    (getDispute [request responseObserver]
      (if-let [dispute (svc/get-dispute service (.getAccountId request) (.getDisputeId request))]
        (respond! responseObserver
                  (-> (GetDisputeResponse/newBuilder) (.setDispute (dispute->response dispute)) (.build)))
        (fail! responseObserver Status/NOT_FOUND "dispute not found")))

    (recordPayment [request responseObserver]
      (respond-write! responseObserver
                      (svc/record-payment! service (record-payment-request->domain request))
                      payment-result->response))

    (openDispute [request responseObserver]
      (respond-write! responseObserver
                      (svc/open-dispute! service (open-dispute-request->domain request))
                      open-dispute-result->response))

    (startDisputeReview [request responseObserver]
      (respond-write! responseObserver
                      (svc/start-dispute-review! service (dispute-action-request->domain request))
                      dispute-action-result->response))

    (acceptDispute [request responseObserver]
      (respond-write! responseObserver
                      (svc/accept-dispute! service (dispute-action-request->domain request))
                      dispute-action-result->response))

    (rejectDispute [request responseObserver]
      (respond-write! responseObserver
                      (svc/reject-dispute! service (dispute-action-request->domain request))
                      dispute-action-result->response))

    (closeStatement [request responseObserver]
      (respond-write! responseObserver
                      (svc/close-statement! service (close-statement-request->domain request))
                      close-statement-result->response))))

(defn start-server!
  "Starts the real gRPC server on `port` (default 50052). Returns a stop
   function: (stop-fn) or (stop-fn :timeout ms)."
  [service & {:keys [port] :or {port 50052}}]
  (let [server (-> (io.grpc.ServerBuilder/forPort port)
                   (.addService (make-service service))
                   (.build)
                   (.start))]
    (fn stop [& {:keys [timeout] :or {timeout 200}}]
      (.shutdown server)
      (.awaitTermination server timeout java.util.concurrent.TimeUnit/MILLISECONDS)
      (.shutdownNow server)
      nil)))
