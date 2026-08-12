(ns ledger.outbox.envelope-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [ledger.outbox.envelope :as env]))

(deftest for-auth-payload
  (let [ob (env/for-auth "e1" "a1" {:outcome :authorized :auth-id "auth-1"})
        body (json/read-str (:payload ob))]
    (is (= "ledger.auth.outcome" (:topic ob)))
    (is (= "e1" (:event-id ob)))
    (is (= "e1" (get body "eventId")))
    (is (= "a1" (get body "accountId")))
    (is (= "authorized" (get body "outcome")))
    (is (= "auth-1" (get body "authId")))))

(deftest for-auth-includes-reason-when-declined
  (let [ob (env/for-auth "e2" "a1" {:outcome :declined :auth-id "a" :reason :limit})
        body (json/read-str (:payload ob))]
    (is (= "declined" (get body "outcome")))
    (is (= "limit" (get body "reason")))))

(deftest for-clear-payload
  (let [ob (env/for-clear "e1" "a1" {:outcome :cleared :auth-id "auth-1" :clear-id "clr-1"})
        body (json/read-str (:payload ob))]
    (is (= "ledger.clear.outcome" (:topic ob)))
    (is (= "clr-1" (get body "clearId")))
    (is (= "auth-1" (get body "authId")))))

(deftest for-settle-payload
  (let [ob (env/for-settle "e1" "a1" {:outcome :settled :clear-id "clr-1" :settlement-id "stl-1"})
        body (json/read-str (:payload ob))]
    (is (= "ledger.settle.outcome" (:topic ob)))
    (is (= "clr-1" (get body "clearId")))
    (is (= "stl-1" (get body "settlementId")))))

(deftest for-expire-payload
  (let [ob (env/for-expire "e1" "a1" {:outcome :expired :auth-id "auth-1"})
        body (json/read-str (:payload ob))]
    (is (= "ledger.auth.expire.outcome" (:topic ob)))
    (is (= "auth-1" (get body "authId")))))

(deftest for-statement-close-payload
  (let [ob (env/for-statement-close "e1" "a1" {:outcome :closed :statement {:statement-id "stmt-1"}})
        body (json/read-str (:payload ob))]
    (is (= "ledger.statement.close.outcome" (:topic ob)))
    (is (= "stmt-1" (get body "statementId")))))

(deftest for-payment-payload
  (let [ob (env/for-payment "e1" "a1" "card-1" {:outcome :paid})
        body (json/read-str (:payload ob))]
    (is (= "ledger.payment.outcome" (:topic ob)))
    (is (= "card-1" (get body "cardId")))))

(deftest for-dispute-includes-action
  (let [ob (env/for-dispute "e3" "a1" {:outcome :opened :dispute-id "d1" :clear-id "c1"} "open")
        body (json/read-str (:payload ob))]
    (is (= "ledger.dispute.outcome" (:topic ob)))
    (is (= "open" (get body "action")))
    (is (= "d1" (get body "disputeId")))))
