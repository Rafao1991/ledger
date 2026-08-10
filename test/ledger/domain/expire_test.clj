(ns ledger.domain.expire-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.domain.expire :as expire]))

(defn base [overrides]
  (merge {:event-id "e-x1" :auth-id "a1" :account-id "acc" :card-id "card"
          :currency "BRL" :prior-event-result nil
          :open-auth {:fact-type :authorized :auth-id "a1" :amount 1000 :status :open}}
         overrides))

(deftest expires-releases-held
  (let [r (expire/decide-expire (base {}))]
    (is (= :expired (:outcome r)))
    (is (= -1000 (get-in r [:card-projection-patch :held-delta])))
    (is (= 0 (get-in r [:card-projection-patch :open-balance-delta])))
    (is (= :expired (:status (first (:auth-patches r)))))
    (is (= :expired (:fact-type (first (:facts-to-append r)))))))

(deftest rejects-missing-open-auth
  (is (= :auth-not-found
         (:reason (expire/decide-expire (base {:open-auth nil}))))))

(deftest rejects-not-open
  (is (= :auth-not-open
         (:reason (expire/decide-expire
                   (base {:open-auth {:fact-type :authorized :auth-id "a1"
                                      :amount 1000 :status :cleared}}))))))

(deftest idempotent-replay
  (let [prior {:outcome :expired :auth-id "a1"}]
    (is (= prior (expire/decide-expire (base {:prior-event-result prior}))))))
