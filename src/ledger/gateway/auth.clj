(ns ledger.gateway.auth
  (:require [buddy.sign.jwt :as jwt]
            [clojure.string :as str]))

(defn jwt-secret
  "JWT signing secret from GATEWAY_JWT_SECRET."
  []
  (or (System/getenv "GATEWAY_JWT_SECRET")
      (throw (ex-info "GATEWAY_JWT_SECRET not configured"
                      {:type :configuration-error}))))

(defn- unauthorized!
  [message]
  (throw (ex-info message {:status 401 :type :unauthorized})))

(defn- parse-bearer-token
  [authorization]
  (when (str/blank? authorization)
    (unauthorized! "missing authorization"))
  (let [parts (str/split (str/trim authorization) #"\s+" 2)]
    (when (or (not= 2 (count parts))
              (not= "Bearer" (first parts))
              (str/blank? (second parts)))
      (unauthorized! "invalid authorization header"))
    (second parts)))

(defn- normalize-roles
  [roles]
  (into #{}
        (map keyword)
        (cond
          (nil? roles) []
          (set? roles) roles
          (sequential? roles) roles
          :else [roles])))

(defn- claims->map
  [claims]
  {:customer-id (:sub claims)
   :account-id (:account_id claims)
   :roles (normalize-roles (:roles claims))})

(defn verify-token
  "Verify HS256 JWT and return normalized claims map."
  [token secret]
  (try
    (-> (jwt/unsign token secret {:alg :hs256})
        claims->map)
    (catch Exception _
      (unauthorized! "invalid token"))))

(defn authenticate
  "Parse Authorization Bearer header and return claims.
  Throws ex-info {:status 401 :type :unauthorized} on missing/invalid token."
  [authorization]
  (let [token (parse-bearer-token authorization)]
    (verify-token token (jwt-secret))))
