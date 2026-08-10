(ns ledger.store.protocol)

(defprotocol FactStore
  (seed-customer! [this seed])
  (get-account [this account-id])
  (get-card [this card-id])
  (card-facts [this card-id])
  (lookup-event [this event-id])
  (find-open-auth [this card-id auth-id])
  (find-clear [this card-id clear-id])
  (clear-already-settled? [this card-id clear-id])
  (append-result! [this payload])
  (append-auth-result! [this payload]))
