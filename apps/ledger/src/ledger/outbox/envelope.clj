(ns ledger.outbox.envelope
  (:require [clojure.data.json :as json]))

(defn- kw->str [x]
  (when x (name x)))

(defn- base [event-id account-id outcome]
  {"eventId" event-id
   "accountId" account-id
   "outcome" (kw->str outcome)})

(defn- row [topic event-id payload-map]
  {:topic topic
   :event-id event-id
   :payload (json/write-str payload-map)})

(defn for-auth [event-id account-id result]
  (row "ledger.auth.outcome" event-id
       (cond-> (base event-id account-id (:outcome result))
         (:auth-id result) (assoc "authId" (:auth-id result))
         (:reason result) (assoc "reason" (kw->str (:reason result))))))

(defn for-clear [event-id account-id result]
  (row "ledger.clear.outcome" event-id
       (cond-> (base event-id account-id (:outcome result))
         (:auth-id result) (assoc "authId" (:auth-id result))
         (:clear-id result) (assoc "clearId" (:clear-id result))
         (:reason result) (assoc "reason" (kw->str (:reason result))))))

(defn for-settle [event-id account-id result]
  (row "ledger.settle.outcome" event-id
       (cond-> (base event-id account-id (:outcome result))
         (:clear-id result) (assoc "clearId" (:clear-id result))
         (:settlement-id result) (assoc "settlementId" (:settlement-id result))
         (:reason result) (assoc "reason" (kw->str (:reason result))))))

(defn for-expire [event-id account-id result]
  (row "ledger.auth.expire.outcome" event-id
       (cond-> (base event-id account-id (:outcome result))
         (:auth-id result) (assoc "authId" (:auth-id result))
         (:reason result) (assoc "reason" (kw->str (:reason result))))))

(defn for-statement-close [event-id account-id result]
  (row "ledger.statement.close.outcome" event-id
       (cond-> (base event-id account-id (:outcome result))
         (get-in result [:statement :statement-id])
         (assoc "statementId" (get-in result [:statement :statement-id]))
         (:reason result) (assoc "reason" (kw->str (:reason result))))))

(defn for-payment [event-id account-id card-id result]
  (row "ledger.payment.outcome" event-id
       (cond-> (base event-id account-id (:outcome result))
         card-id (assoc "cardId" card-id)
         (:reason result) (assoc "reason" (kw->str (:reason result))))))

(defn for-dispute [event-id account-id result action]
  (row "ledger.dispute.outcome" event-id
       (cond-> (assoc (base event-id account-id (:outcome result)) "action" action)
         (:dispute-id result) (assoc "disputeId" (:dispute-id result))
         (:clear-id result) (assoc "clearId" (:clear-id result))
         (:reason result) (assoc "reason" (kw->str (:reason result))))))
