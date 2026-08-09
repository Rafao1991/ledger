(ns ledger.store.protocol)

(defprotocol FactStore
  (seed-customer! [this seed])
  (get-account [this account-id])
  (get-card [this card-id])
  (card-facts [this card-id])
  (lookup-event [this event-id])
  (append-auth-result! [this payload]))
