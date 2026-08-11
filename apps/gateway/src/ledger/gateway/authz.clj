(ns ledger.gateway.authz
  "Account-scoped authorization for gateway handlers.

  Error contract for Task 6 handlers:
  - {:status 403 :type :forbidden} via ex-info on forbidden access
  - resolve-account-id returns account-id string on success")

(defn- forbidden!
  [message]
  (throw (ex-info message {:status 403 :type :forbidden})))

(defn- customer-account-id
  [{:keys [account-id]} query-account-id]
  (when (nil? account-id)
    (forbidden! "customer token missing account_id claim"))
  (when (and (some? query-account-id)
             (not= query-account-id account-id))
    (forbidden! "customer cannot access another account"))
  account-id)

(defn- ops-account-id
  [{:keys [account-id]} query-account-id]
  (or query-account-id
      account-id
      (forbidden! "ops requires account_id query param or claim")))

(defn require-ops!
  "Throws ex-info {:status 403 :type :forbidden} unless claims include the ops role."
  [{:keys [roles]}]
  (when-not (contains? roles :ops)
    (forbidden! "ops role required"))
  nil)

(defn require-customer!
  "Throws ex-info {:status 403 :type :forbidden} unless claims include the customer role.

  Guards writes that act on the account holder's behalf (payments, opening a
  dispute) so an ops token cannot originate them."
  [{:keys [roles]}]
  (when-not (contains? roles :customer)
    (forbidden! "customer role required"))
  nil)

(defn resolve-account-id
  "Resolve effective account-id from JWT claims and optional query param.

  - customer role: always uses claim account_id; 403 if query differs
  - ops role: uses query-account-id or claim account_id; 403 if neither

  Throws ex-info {:status 403 :type :forbidden} when access is denied."
  [{:keys [roles] :as claims} query-account-id]
  (cond
    (contains? roles :customer) (customer-account-id claims query-account-id)
    (contains? roles :ops) (ops-account-id claims query-account-id)
    :else (forbidden! "missing required role")))
