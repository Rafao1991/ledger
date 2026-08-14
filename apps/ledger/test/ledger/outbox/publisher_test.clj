(ns ledger.outbox.publisher-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.core.service :as svc]
            [ledger.outbox.publisher :as pub]
            [ledger.store.memory :as mem]
            [ledger.store.protocol :as p])
  (:import (org.apache.kafka.clients.producer ProducerConfig)))

(defn- seeded-with-auth []
  (let [store (mem/create-store)
        s (svc/create-service store)
        _ (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                        :cards [{:card-id "card-1" :credit-limit 3000 :last4 "1" :token "t"}]})
        _ (svc/apply-auth! s {:event-id "e1" :account-id "a1" :card-id "card-1"
                              :amount 10 :currency "BRL" :auth-id "e1"})]
    store))

(deftest publish-pending-sends-and-marks
  (let [store (seeded-with-auth)
        sent (atom [])
        send-fn (fn [row] (swap! sent conj row) nil)
        result (pub/publish-pending! store send-fn)]
    (is (= 1 (:published result)))
    (is (= 0 (:failed result)))
    (is (= 1 (count @sent)))
    (is (= "ledger.auth.outcome" (:topic (first @sent))))
    (is (empty? (p/list-pending-outbox store)))))

(deftest publish-pending-leaves-row-on-send-failure
  (let [store (seeded-with-auth)
        send-fn (fn [_] (throw (ex-info "kafka down" {})))
        result (pub/publish-pending! store send-fn)]
    (is (= 0 (:published result)))
    (is (= 1 (:failed result)))
    (is (= 1 (count (p/list-pending-outbox store))))))

(deftest outbox-batch-defaults-and-parses
  (is (= 100 (pub/outbox-batch nil)))
  (is (= 100 (pub/outbox-batch "")))
  (is (= 100 (pub/outbox-batch "0")))
  (is (= 100 (pub/outbox-batch "nope")))
  (is (= 50 (pub/outbox-batch "50"))))

(deftest producer-props-sets-linger-ms
  (is (= "20" (get (pub/producer-props "localhost:9092")
                   ProducerConfig/LINGER_MS_CONFIG))))

(deftest safe-publish-swallows-unexpected-throw
  (let [store (mem/create-store)]
    (with-redefs [pub/publish-pending! (fn [_ _] (throw (ex-info "datomic down" {})))]
      (is (= :error (pub/safe-publish! store (fn [_] nil)))))))
