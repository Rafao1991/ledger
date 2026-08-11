(ns ledger.gateway.authz-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.gateway.authz :as authz]))

(defn customer-claims
  [account-id]
  {:customer-id "cust-1"
   :account-id account-id
   :roles #{:customer}})

(defn ops-claims
  ([]
   {:customer-id "ops-1" :roles #{:ops}})
  ([account-id]
   (assoc (ops-claims) :account-id account-id)))

(deftest customer-uses-claim-account-id
  (is (= "acc-1" (authz/resolve-account-id (customer-claims "acc-1") nil)))
  (is (= "acc-1" (authz/resolve-account-id (customer-claims "acc-1") "acc-1"))))

(deftest customer-forbidden-when-query-differs
  (try
    (authz/resolve-account-id (customer-claims "acc-1") "acc-2")
    (is false "expected forbidden")
    (catch clojure.lang.ExceptionInfo e
      (is (= 403 (:status (ex-data e)))))))

(deftest customer-forbidden-without-account-id-claim
  (try
    (authz/resolve-account-id {:customer-id "cust-1" :roles #{:customer}} nil)
    (is false "expected forbidden")
    (catch clojure.lang.ExceptionInfo e
      (is (= 403 (:status (ex-data e)))))))

(deftest ops-uses-query-account-id
  (is (= "acc-9" (authz/resolve-account-id (ops-claims) "acc-9"))))

(deftest ops-falls-back-to-claim
  (is (= "acc-2" (authz/resolve-account-id (ops-claims "acc-2") nil))))

(deftest ops-forbidden-without-account-id
  (try
    (authz/resolve-account-id (ops-claims) nil)
    (is false "expected forbidden")
    (catch clojure.lang.ExceptionInfo e
      (is (= 403 (:status (ex-data e)))))))

(deftest forbidden-ex-has-status-403
  (try
    (authz/resolve-account-id (customer-claims "acc-1") "acc-2")
    (is false "expected exception")
    (catch clojure.lang.ExceptionInfo e
      (is (= 403 (:status (ex-data e))))
      (is (= :forbidden (:type (ex-data e)))))))

(deftest require-ops-passes-for-ops-role
  (is (nil? (authz/require-ops! (ops-claims)))))

(deftest require-ops-forbidden-for-customer-role
  (try
    (authz/require-ops! (customer-claims "acc-1"))
    (is false "expected forbidden")
    (catch clojure.lang.ExceptionInfo e
      (is (= 403 (:status (ex-data e))))
      (is (= :forbidden (:type (ex-data e)))))))

(deftest require-customer-passes-for-customer-role
  (is (nil? (authz/require-customer! (customer-claims "acc-1")))))

(deftest require-customer-forbidden-for-ops-role
  (try
    (authz/require-customer! (ops-claims "acc-1"))
    (is false "expected forbidden")
    (catch clojure.lang.ExceptionInfo e
      (is (= 403 (:status (ex-data e))))
      (is (= :forbidden (:type (ex-data e)))))))
