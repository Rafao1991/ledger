(ns ledger.core.locks)

(defn create-lock-table []
  (atom {}))

(defn with-account-lock
  "Serialize applies per account-id."
  [lock-table account-id f]
  (let [lock (get (swap! lock-table
                         (fn [m]
                           (if (contains? m account-id)
                             m
                             (assoc m account-id (Object.)))))
                  account-id)]
    (locking lock
      (f))))
