(ns ledger.gateway.mint-jwt
  "Mint HS256 demo JWTs for Gateway acceptance (sub, account_id, roles)."
  (:require [buddy.sign.jwt :as jwt]
            [clojure.string :as str])
  (:gen-class))

(defn- parse-roles
  [s]
  (->> (str/split s #",")
       (map str/trim)
       (remove str/blank?)
       vec))

(defn mint-token
  "Sign HS256 JWT. Secret from arg or GATEWAY_JWT_SECRET."
  [& {:keys [secret sub account-id roles]}]
  (let [secret (or secret
                   (System/getenv "GATEWAY_JWT_SECRET")
                   (throw (ex-info "GATEWAY_JWT_SECRET not set" {})))
        claims {:sub (or sub (System/getenv "JWT_SUB") "c1")
                :account_id (or account-id (System/getenv "JWT_ACCOUNT_ID") "a1")
                :roles (parse-roles (or roles (System/getenv "JWT_ROLES") "customer"))}]
    (jwt/sign claims secret {:alg :hs256})))

(defn -main
  [& _]
  (println (mint-token))
  (System/exit 0))
