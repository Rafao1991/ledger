(ns ledger.domain.dispute-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.domain.dispute :as sut]))

(defn open-base [overrides]
  (merge {:event-id "e-open" :account-id "a1" :card-id "c1" :clear-id "cl1"
          :dispute-id "d1" :prior-event-result nil
          :clear-fact {:fact-type :cleared :clear-id "cl1" :auth-id "auth1"
                       :amount 100 :card-id "c1"}
          :auth-status :cleared
          :active-dispute nil
          :accepted-dispute nil}
         overrides))

(defn transition-base [overrides]
  (merge {:event-id "e1" :account-id "a1" :dispute-id "d1"
          :prior-event-result nil
          :dispute {:dispute-id "d1" :status :open :clear-id "cl1"
                    :amount 100 :account-id "a1" :card-id "c1"}}
         overrides))

(deftest open-dispute-happy
  (let [r (sut/decide-open-dispute (open-base {}))]
    (is (= :opened (:outcome r)))
    (is (= "d1" (:dispute-id r)))
    (is (= :open (get-in r [:dispute-patch :status])))
    (is (= :dispute-opened (get-in r [:facts-to-append 0 :fact-type])))
    (is (= "cl1" (get-in r [:facts-to-append 0 :clear-id])))
    (is (= "auth1" (get-in r [:facts-to-append 0 :auth-id])))
    (is (= 100 (get-in r [:facts-to-append 0 :amount])))
    (is (= 0 (get-in r [:card-projection-patch :open-balance-delta])))))

(deftest open-rejects-missing-clear
  (is (= :clear-not-found
         (:reason (sut/decide-open-dispute (open-base {:clear-fact nil}))))))

(deftest open-rejects-auth-not-cleared
  (is (= :auth-not-cleared
         (:reason (sut/decide-open-dispute (open-base {:auth-status :authorized})))))
  (is (= :auth-not-cleared
         (:reason (sut/decide-open-dispute (open-base {:auth-status :expired}))))))

(deftest open-rejects-active-dispute
  (is (= :dispute-already-active
         (:reason (sut/decide-open-dispute
                   (open-base {:active-dispute {:dispute-id "d0" :status :open}}))))))

(deftest open-rejects-when-clear-already-credited
  (let [r (sut/decide-open-dispute
           (open-base {:accepted-dispute {:dispute-id "d0" :status :accepted}}))]
    (is (= :rejected (:outcome r)))
    (is (= :clear-already-disputed (:reason r)))
    (is (= [] (:facts-to-append r)))
    (is (= 0 (get-in r [:card-projection-patch :open-balance-delta])))))

(deftest start-review-only-from-open
  (let [r (sut/decide-start-review
           (transition-base {:dispute {:dispute-id "d1" :status :open :clear-id "cl1"
                                       :amount 100 :account-id "a1" :card-id "c1"}}))]
    (is (= :under-review (:outcome r)))
    (is (= :under-review (get-in r [:dispute-patch :status])))
    (is (= :dispute-under-review (get-in r [:facts-to-append 0 :fact-type]))))
  (is (= :invalid-dispute-state
         (:reason (sut/decide-start-review
                   (transition-base {:dispute {:dispute-id "d1" :status :under-review
                                                :clear-id "cl1" :amount 100
                                                :account-id "a1" :card-id "c1"}}))))))

(deftest accept-emits-credit
  (let [d {:dispute-id "d1" :status :under-review :clear-id "cl1"
           :amount 100 :account-id "a1" :card-id "c1"}
        r (sut/decide-accept-dispute
           {:event-id "e1" :dispute d :prior-event-result nil})]
    (is (= :accepted (:outcome r)))
    (is (= :dispute-credit (get-in r [:facts-to-append 0 :fact-type])))
    (is (= -100 (get-in r [:card-projection-patch :open-balance-delta])))))

(deftest accept-rejects-invalid-state
  (is (= :invalid-dispute-state
         (:reason (sut/decide-accept-dispute
                   {:event-id "e1"
                    :dispute {:dispute-id "d1" :status :open :clear-id "cl1"
                              :amount 100 :account-id "a1" :card-id "c1"}
                    :prior-event-result nil})))))

(deftest reject-from-under-review-no-credit
  (let [d {:dispute-id "d1" :status :under-review :clear-id "cl1"
           :amount 100 :account-id "a1" :card-id "c1"}
        r (sut/decide-reject-dispute
           {:event-id "e1" :dispute d :prior-event-result nil})]
    (is (= :rejected (:outcome r)))
    (is (= :dispute-rejected (get-in r [:facts-to-append 0 :fact-type])))
    (is (= 0 (get-in r [:card-projection-patch :open-balance-delta])))
    (is (= 1 (count (:facts-to-append r))))))

(deftest transition-rejects-missing-dispute
  (is (= :dispute-not-found
         (:reason (sut/decide-start-review
                   (transition-base {:dispute nil})))))
  (is (= :dispute-not-found
         (:reason (sut/decide-accept-dispute
                   {:event-id "e1" :dispute nil :prior-event-result nil}))))
  (is (= :dispute-not-found
         (:reason (sut/decide-reject-dispute
                   {:event-id "e1" :dispute nil :prior-event-result nil})))))

(deftest accept-reject-not-found-includes-dispute-id
  (let [ctx {:event-id "e1" :dispute-id "d1" :dispute nil :prior-event-result nil}
        accept-r (sut/decide-accept-dispute ctx)
        reject-r (sut/decide-reject-dispute ctx)]
    (is (= :dispute-not-found (:reason accept-r)))
    (is (= "d1" (:dispute-id accept-r)))
    (is (= :dispute-not-found (:reason reject-r)))
    (is (= "d1" (:dispute-id reject-r)))))

(deftest idempotent-replay
  (let [prior-open {:outcome :opened :dispute-id "d1"}
        prior-review {:outcome :under-review :dispute-id "d1"}
        prior-accept {:outcome :accepted :dispute-id "d1"}
        prior-reject {:outcome :rejected :dispute-id "d1"}]
    (is (= prior-open (sut/decide-open-dispute (open-base {:prior-event-result prior-open}))))
    (is (= prior-review (sut/decide-start-review (transition-base {:prior-event-result prior-review}))))
    (is (= prior-accept (sut/decide-accept-dispute
                         {:event-id "e1"
                          :dispute {:dispute-id "d1" :status :under-review :amount 100}
                          :prior-event-result prior-accept})))
    (is (= prior-reject (sut/decide-reject-dispute
                         {:event-id "e1"
                          :dispute {:dispute-id "d1" :status :under-review :amount 100}
                          :prior-event-result prior-reject})))))
