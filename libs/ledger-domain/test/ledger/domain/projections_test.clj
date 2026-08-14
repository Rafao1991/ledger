(ns ledger.domain.projections-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.domain.projections :as proj]))

(def base-facts
  [{:fact-type :authorized :amount 1000 :status :open}
   {:fact-type :cleared :amount 5000}
   {:fact-type :dispute-credit :amount 1000}
   {:fact-type :payment :amount 2000}])

(deftest held-sums-open-authorizations
  (is (= 1000 (proj/held base-facts)))
  (is (= 0 (proj/held [{:fact-type :authorized :amount 1000 :status :cleared}]))))

(deftest open-balance-formula
  ;; clears - dispute-credits - payments = 5000 - 1000 - 2000 = 2000
  (is (= 2000 (proj/open-balance base-facts))))

(deftest available-formula
  ;; limit 10000 - held 1000 - open 2000 = 7000
  (is (= 7000 (proj/available 10000 base-facts))))

(deftest pay-then-full-dispute-credit-is-customer-credit
  ;; clears − credits − payments = 1000 − 1000 − 400 = −400
  (let [facts [{:fact-type :cleared :amount 1000}
               {:fact-type :payment :amount 400}
               {:fact-type :dispute-credit :amount 1000}]]
    (is (= -400 (proj/open-balance facts)))
    (is (= 3400 (proj/available 3000 facts)))))
