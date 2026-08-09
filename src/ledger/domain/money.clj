(ns ledger.domain.money)

(defn valid-amount?
  [amount]
  (and (int? amount) (pos? amount)))
