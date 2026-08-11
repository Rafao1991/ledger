(ns ledger.gateway.auth-test
  (:require [buddy.sign.jwt :as jwt]
            [clojure.test :refer [deftest is testing]]
            [ledger.gateway.auth :as auth]))

(def test-secret "test-gateway-jwt-secret")

(defn sign-token
  [claims]
  (jwt/sign claims test-secret {:alg :hs256}))

(deftest authenticate-valid-bearer-token
  (with-redefs [auth/jwt-secret (constantly test-secret)]
    (let [token (sign-token {:sub "cust-1"
                             :account_id "acc-1"
                             :roles ["customer"]})
          claims (auth/authenticate (str "Bearer " token))]
      (is (= "cust-1" (:customer-id claims)))
      (is (= "acc-1" (:account-id claims)))
      (is (= #{:customer} (:roles claims))))))

(deftest authenticate-missing-header
  (with-redefs [auth/jwt-secret (constantly test-secret)]
    (is (thrown-with-msg?
         clojure.lang.ExceptionInfo #"missing authorization"
         (auth/authenticate nil)))))

(deftest authenticate-invalid-bearer-format
  (with-redefs [auth/jwt-secret (constantly test-secret)]
    (is (thrown-with-msg?
         clojure.lang.ExceptionInfo #"invalid authorization"
         (auth/authenticate "Token abc")))))

(deftest authenticate-invalid-token
  (with-redefs [auth/jwt-secret (constantly test-secret)]
    (is (thrown-with-msg?
         clojure.lang.ExceptionInfo #"invalid token"
         (auth/authenticate "Bearer not-a-jwt")))))

(deftest authenticate-wrong-secret
  (let [token (sign-token {:sub "cust-1" :roles ["customer"]})]
    (with-redefs [auth/jwt-secret (constantly "other-secret")]
      (is (thrown-with-msg?
           clojure.lang.ExceptionInfo #"invalid token"
           (auth/authenticate (str "Bearer " token)))))))

(deftest unauthorized-ex-has-status-401
  (try
    (auth/authenticate nil)
    (is false "expected exception")
    (catch clojure.lang.ExceptionInfo e
      (is (= 401 (:status (ex-data e))))
      (is (= :unauthorized (:type (ex-data e)))))))
