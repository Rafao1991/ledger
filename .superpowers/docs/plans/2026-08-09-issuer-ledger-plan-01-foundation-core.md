# Issuer Ledger Plan 01 — Foundation, Domain, Auth Hot Path

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship a runnable local slice: pure domain decisions for card available/auth, Ledger Core applying `AuthRequested` idempotently into Datomic, Kafka ingest worker, and traffic simulator publishing auth events.

**Architecture:** Monorepo, few processes. Pure `ledger.domain` owns invariants. `ledger.core` is single-writer per `account-id` (in-process lock map) exposing gRPC Apply/Seed. `ledger.worker` consumes Kafka `ledger.auth.requested` and calls Core. `ledger.simulator` publishes events. Fact store = Datomic (dev-local); projections `held` / `open-balance` materialized on card entities in the same transaction as facts.

**Tech Stack:**

- Clojure 1.12 + tools.deps
- Datomic Peer + `com.datomic/dev-local`
- Apache Kafka 3.x (Docker)
- gRPC via protobuf + `io.grpc` / `protojure` (or `clojobuf` + grpc-java) — plan uses **protobuf Java stubs + Clojure wrappers** for predictability
- test: `cognitect/test-runner` + `clojure.test`
- Docker Compose for Kafka (+ Zookeeper or KRaft)

## Global Constraints

- Follow `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md` invariants verbatim
- Money = **integer minor units**; currency `"BRL"`
- Limit / available / open-balance = **per card**
- Clear = full amount only (Plan 02); Plan 01 only **auth**
- Gateway **not** in this plan
- Public authorize **forbidden** (simulator + internal only)
- Idempotency key for async = `event-id`
- Decline reasons closed set from spec
- **Do not `git commit` unless the human explicitly says to commit** — commit steps below mean: stage readiness + ask user
- No real PAN; cards use `last4` + `token`

## File structure (create in this plan)

```
deps.edn
Makefile
docker-compose.yml
proto/ledger/v1/core.proto
src/ledger/domain/money.clj
src/ledger/domain/projections.clj
src/ledger/domain/auth.clj
src/ledger/domain/types.clj
src/ledger/store/protocol.clj
src/ledger/store/memory.clj
src/ledger/store/datomic.clj
src/ledger/store/schema.edn
src/ledger/core/locks.clj
src/ledger/core/service.clj
src/ledger/core/grpc_server.clj
src/ledger/core/main.clj
src/ledger/worker/auth_consumer.clj
src/ledger/worker/main.clj
src/ledger/simulator/auth_publisher.clj
src/ledger/simulator/main.clj
test/ledger/domain/projections_test.clj
test/ledger/domain/auth_test.clj
test/ledger/store/memory_test.clj
test/ledger/core/service_test.clj
test/ledger/worker/auth_consumer_test.clj
README.md
```

---

### Task 1: Repo scaffold + test runner

**Files:**

- Create: `deps.edn`
- Create: `Makefile`
- Create: `README.md`
- Test: run `make test` (expect 0 tests OK)

**Interfaces:**

- Consumes: nothing
- Produces: runnable `clojure -X:test`

- [ ] **Step 1: Write `deps.edn`**

```clojure
{:paths ["src" "resources"]
 :deps {org.clojure/clojure {:mvn/version "1.12.0"}
        com.datomic/peer {:mvn/version "1.0.7277"}
        com.datomic/dev-local {:mvn/version "1.0.243"}
        org.apache.kafka/kafka-clients {:mvn/version "3.8.0"}
        io.grpc/grpc-netty-shaded {:mvn/version "1.68.1"}
        io.grpc/grpc-protobuf {:mvn/version "1.68.1"}
        io.grpc/grpc-stub {:mvn/version "1.68.1"}
        javax.annotation/javax.annotation-api {:mvn/version "1.3.2"}
        metosin/malli {:mvn/version "0.16.4"}
        camel-snake-kebab/camel-snake-kebab {:mvn/version "0.4.3"}}
 :aliases
 {:test {:extra-paths ["test"]
         :extra-deps {io.github.cognitect-labs/test-runner
                      {:git/tag "v0.5.1" :git/sha "dfb30dd"}}
         :main-opts ["-m" "cognitect.test-runner"]
         :exec-fn cognitect.test-runner.api/test}
  :core {:main-opts ["-m" "ledger.core.main"]}
  :worker {:main-opts ["-m" "ledger.worker.main"]}
  :simulator {:main-opts ["-m" "ledger.simulator.main"]}}}
```

> If `com.datomic/dev-local` / peer versions 404 on Maven, pin versions from current Datomic docs at implement time — keep peer + dev-local pair compatible.

- [ ] **Step 2: Write `Makefile`**

```makefile
.PHONY: test run-core run-worker run-sim compose-up compose-down

test:
 clojure -X:test

compose-up:
 docker compose up -d

compose-down:
 docker compose down -v

run-core:
 clojure -M:core

run-worker:
 clojure -M:worker

run-sim:
 clojure -M:simulator
```

- [ ] **Step 3: Write stub `README.md`**

```markdown
# Issuer Ledger

Portfolio simulation of a credit-card **issuing bank** ledger.

Design: `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md`

## Plan 01 status

Auth hot path: Simulator → Kafka → Worker → Core (gRPC) → Datomic.

## Dev

```bash
make test
make compose-up
make run-core
make run-worker
make run-sim
```

```

- [ ] **Step 4: Run tests**

Run: `make test`  
Expected: PASS (0 tests) or cognitect runner exits 0 with “0 tests”

- [ ] **Step 5: Ask user whether to commit**

Propose message: `chore: scaffold Clojure monorepo and test runner`

---

### Task 2: Domain projections (pure)

**Files:**
- Create: `src/ledger/domain/types.clj`
- Create: `src/ledger/domain/projections.clj`
- Create: `test/ledger/domain/projections_test.clj`

**Interfaces:**
- Consumes: nothing
- Produces:
  - `(ledger.domain.projections/held card-facts) -> long`
  - `(ledger.domain.projections/open-balance card-facts) -> long`
  - `(ledger.domain.projections/available credit-limit card-facts) -> long`

- [ ] **Step 1: Write failing tests**

```clojure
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
```

- [ ] **Step 2: Run test — expect fail**

Run: `clojure -X:test :nses '[ledger.domain.projections-test]'`  
Expected: FAIL — namespace / var missing

- [ ] **Step 3: Implement types + projections**

```clojure
(ns ledger.domain.types)

;; fact-type keywords used across domain:
;; :authorized :declined :cleared :settled :voided :expired
;; :dispute-opened :dispute-under-review :dispute-accepted :dispute-rejected
;; :dispute-credit :payment :statement-closed
```

```clojure
(ns ledger.domain.projections)

(defn held
  "Sum of amounts for authorizations still open (status :open)."
  [card-facts]
  (->> card-facts
       (filter (fn [f]
                 (and (= :authorized (:fact-type f))
                      (= :open (:status f)))))
       (map :amount)
       (reduce + 0)))

(defn open-balance
  [card-facts]
  (let [sum (fn [ftype]
              (->> card-facts
                   (filter #(= ftype (:fact-type %)))
                   (map :amount)
                   (reduce + 0)))]
    (- (sum :cleared)
       (sum :dispute-credit)
       (sum :payment))))

(defn available
  [credit-limit card-facts]
  (- credit-limit (held card-facts) (open-balance card-facts)))
```

- [ ] **Step 4: Run tests — expect pass**

Run: `clojure -X:test :nses '[ledger.domain.projections-test]'`  
Expected: PASS

- [ ] **Step 5: Ask user whether to commit**

Propose: `feat: add per-card ledger projection formulas`

---

### Task 3: Domain apply-auth (pure decision)

**Files:**

- Create: `src/ledger/domain/auth.clj`
- Create: `src/ledger/domain/money.clj`
- Create: `test/ledger/domain/auth_test.clj`

**Interfaces:**

- Consumes: `ledger.domain.projections`
- Produces: `(ledger.domain.auth/decide-auth ctx) -> {:outcome :authorized|:declined :reason? :auth-id :facts-to-append :card-projection-patch}`

`ctx` map:

```clojure
{:event-id string
 :auth-id string          ;; default = event-id if blank
 :account-id string
 :card-id string
 :amount long             ;; minor units
 :currency "BRL"
 :merchant {:name string}
 :requested-at inst?
 :account {:status #{:active :blocked :closed}}
 :card {:status #{:active :inactive :blocked}
        :credit-limit long
        :facts [fact-maps]} ;; facts for THIS card only
 :prior-event-result nil | {:outcome ...} ;; idempotent replay
}
```

- [ ] **Step 1: Write failing tests**

```clojure
(ns ledger.domain.auth-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.domain.auth :as auth]))

(defn base-ctx
  [overrides]
  (merge
   {:event-id "evt-1"
    :auth-id "evt-1"
    :account-id "acc-1"
    :card-id "card-1"
    :amount 1000
    :currency "BRL"
    :merchant {:name "Cafe"}
    :account {:status :active}
    :card {:status :active :credit-limit 5000 :facts []}
    :prior-event-result nil}
   overrides))

(deftest authorizes-when-available
  (let [r (auth/decide-auth (base-ctx {}))]
    (is (= :authorized (:outcome r)))
    (is (= 1000 (get-in r [:card-projection-patch :held-delta])))))

(deftest declines-insufficient-limit
  (let [r (auth/decide-auth
           (base-ctx {:amount 6000
                      :card {:status :active :credit-limit 5000 :facts []}}))]
    (is (= :declined (:outcome r)))
    (is (= :insufficient-limit (:reason r)))))

(deftest declines-inactive-card
  (let [r (auth/decide-auth
           (base-ctx {:card {:status :inactive :credit-limit 5000 :facts []}}))]
    (is (= :declined (:outcome r)))
    (is (= :card-inactive (:reason r)))))

(deftest declines-blocked-account
  (let [r (auth/decide-auth
           (base-ctx {:account {:status :blocked}}))]
    (is (= :declined (:outcome r)))
    (is (= :account-blocked (:reason r)))))

(deftest declines-invalid-amount
  (is (= :invalid-amount
         (:reason (auth/decide-auth (base-ctx {:amount 0})))))

(deftest idempotent-replay-returns-prior
  (let [prior {:outcome :authorized :auth-id "evt-1"}
        r (auth/decide-auth (base-ctx {:prior-event-result prior}))]
    (is (= prior r))))
```

- [ ] **Step 2: Run — expect fail**

Run: `clojure -X:test :nses '[ledger.domain.auth-test]'`  
Expected: FAIL

- [ ] **Step 3: Implement money helpers + decide-auth**

```clojure
(ns ledger.domain.money)

(defn valid-amount?
  [amount]
  (and (int? amount) (pos? amount)))
```

```clojure
(ns ledger.domain.auth
  (:require [ledger.domain.money :as money]
            [ledger.domain.projections :as proj]))

(def decline-reasons
  #{:insufficient-limit :card-inactive :account-blocked
    :invalid-amount :account-not-found :card-not-found})

(defn- decline
  [auth-id reason]
  {:outcome :declined
   :reason reason
   :auth-id auth-id
   :facts-to-append [{:fact-type :declined
                      :auth-id auth-id
                      :reason reason}]
   :card-projection-patch {:held-delta 0}})

(defn decide-auth
  [{:keys [event-id auth-id amount account card prior-event-result] :as ctx}]
  (if prior-event-result
    prior-event-result
    (let [auth-id (or (not-empty auth-id) event-id)
          account-status (:status account)
          card-status (:status card)
          limit (:credit-limit card)
          facts (:facts card)]
      (cond
        (nil? account) (decline auth-id :account-not-found)
        (nil? card) (decline auth-id :card-not-found)
        (not (money/valid-amount? amount)) (decline auth-id :invalid-amount)
        (= :blocked account-status) (decline auth-id :account-blocked)
        (not= :active card-status) (decline auth-id :card-inactive)
        (< (proj/available limit facts) amount)
        (decline auth-id :insufficient-limit)
        :else
        {:outcome :authorized
         :auth-id auth-id
         :facts-to-append [{:fact-type :authorized
                            :auth-id auth-id
                            :amount amount
                            :status :open
                            :event-id event-id}]
         :card-projection-patch {:held-delta amount}}))))
```

- [ ] **Step 4: Run — expect pass**

Run: `clojure -X:test :nses '[ledger.domain.auth-test]'`  
Expected: PASS

- [ ] **Step 5: Ask user whether to commit**

Propose: `feat: pure decide-auth with idempotent replay`

---

### Task 4: Store protocol + memory adapter

**Files:**

- Create: `src/ledger/store/protocol.clj`
- Create: `src/ledger/store/memory.clj`
- Create: `test/ledger/store/memory_test.clj`

**Interfaces:**

- Consumes: domain fact maps
- Produces protocol:

```clojure
(defprotocol FactStore
  (seed-customer! [this {:keys [customer-id account-id billing-day cards]}])
  (get-account [this account-id])
  (get-card [this card-id])
  (card-facts [this card-id])
  (lookup-event [this event-id])
  (append-auth-result! [this {:keys [event-id account-id card-id result]}]))
```

`append-auth-result!` must: if `event-id` exists, return prior result; else append facts, bump card held, record event outcome.

- [ ] **Step 1: Write failing tests**

```clojure
(ns ledger.store.memory-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.memory :as mem]
            [ledger.domain.auth :as auth]))

(deftest seed-and-authorize-idempotent
  (let [s (mem/create-store)
        _ (mem/seed-customer!
           s {:customer-id "cust-1"
              :account-id "acc-1"
              :billing-day 10
              :cards [{:card-id "card-1" :credit-limit 5000 :last4 "1234" :token "tok_1"}]})
        ctx {:event-id "e1" :auth-id "e1" :account-id "acc-1" :card-id "card-1"
             :amount 1000 :currency "BRL" :merchant {:name "X"}
             :account (mem/get-account s "acc-1")
             :card (assoc (mem/get-card s "card-1") :facts (mem/card-facts s "card-1"))
             :prior-event-result (mem/lookup-event s "e1")}
        d1 (auth/decide-auth ctx)
        r1 (mem/append-auth-result! s {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result d1})
        r2 (mem/append-auth-result! s {:event-id "e1" :account-id "acc-1" :card-id "card-1" :result d1})
        card (mem/get-card s "card-1")]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))
    (is (= 1000 (:held card)))))
```

- [ ] **Step 2: Run — expect fail**

- [ ] **Step 3: Implement protocol + memory store**

```clojure
(ns ledger.store.protocol)

(defprotocol FactStore
  (seed-customer! [this seed])
  (get-account [this account-id])
  (get-card [this card-id])
  (card-facts [this card-id])
  (lookup-event [this event-id])
  (append-auth-result! [this payload]))
```

```clojure
(ns ledger.store.memory
  (:require [ledger.store.protocol :as p]))

(defn create-store []
  (atom {:accounts {} :cards {} :facts {} :events {}}))

(defn seed-customer!
  [store {:keys [customer-id account-id billing-day cards]}]
  (swap! store
         (fn [st]
           (-> st
               (assoc-in [:accounts account-id]
                         {:account-id account-id
                          :customer-id customer-id
                          :billing-day billing-day
                          :status :active})
               (update :cards
                       (fn [m]
                         (reduce (fn [acc c]
                                   (assoc acc (:card-id c)
                                          (merge c
                                                 {:account-id account-id
                                                  :status :active
                                                  :held 0
                                                  :open-balance 0})))
                                 m
                                 cards))))))

(defn get-account [store account-id]
  (get-in @store [:accounts account-id]))

(defn get-card [store card-id]
  (get-in @store [:cards card-id]))

(defn card-facts [store card-id]
  (get-in @store [:facts card-id] []))

(defn lookup-event [store event-id]
  (get-in @store [:events event-id]))

(defn append-auth-result!
  [store {:keys [event-id account-id card-id result]}]
  (let [prior (lookup-event store event-id)]
    (if prior
      prior
      (do
        (swap! store
               (fn [st]
                 (let [facts (vec (concat (get-in st [:facts card-id] [])
                                          (:facts-to-append result)))
                       held-delta (get-in result [:card-projection-patch :held-delta] 0)]
                   (-> st
                       (assoc-in [:facts card-id] facts)
                       (assoc-in [:events event-id] result)
                       (update-in [:cards card-id :held] #(+ (or % 0) held-delta))))))
        result))))

;; Optional: extend protocol for polymorphism later
(extend-protocol p/FactStore
  clojure.lang.Atom
  (seed-customer! [this seed] (seed-customer! this seed))
  (get-account [this id] (get-account this id))
  (get-card [this id] (get-card this id))
  (card-facts [this id] (card-facts this id))
  (lookup-event [this id] (lookup-event this id))
  (append-auth-result! [this payload] (append-auth-result! this payload)))
```

> Note: `extend-protocol` on `Atom` as written recurses on same fn names — **implement by putting logic in `reify` instead** if collision. Prefer:

```clojure
(defn create-store []
  (let [state (atom {:accounts {} :cards {} :facts {} :events {}})]
    (reify p/FactStore
      (seed-customer! [_ seed] ... use swap! on state ...)
      (get-account [_ id] ...)
      (get-card [_ id] ...)
      (card-facts [_ id] ...)
      (lookup-event [_ id] ...)
      (append-auth-result! [_ payload] ...))))
```

Rewrite memory store using `reify` (no name collision). Tests call protocol methods via `p/seed-customer!` etc.

- [ ] **Step 4: Fix tests to use protocol getters; run PASS**

- [ ] **Step 5: Ask user whether to commit**

Propose: `feat: memory FactStore with idempotent auth append`

---

### Task 5: Core service (in-process) + account locks

**Files:**

- Create: `src/ledger/core/locks.clj`
- Create: `src/ledger/core/service.clj`
- Create: `test/ledger/core/service_test.clj`

**Interfaces:**

- Consumes: `FactStore`, `ledger.domain.auth/decide-auth`
- Produces:
  - `(ledger.core.service/apply-auth! service auth-requested-map) -> result`
  - `(ledger.core.service/seed! service seed-map) -> :ok`

- [ ] **Step 1: Write failing test**

```clojure
(ns ledger.core.service-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.memory :as mem]
            [ledger.core.service :as svc]))

(deftest apply-auth-through-service
  (let [store (mem/create-store)
        s (svc/create-service store)
        _ (svc/seed! s {:customer-id "c1" :account-id "a1" :billing-day 5
                        :cards [{:card-id "card-1" :credit-limit 3000 :last4 "9999" :token "t"}]})
        r1 (svc/apply-auth! s {:event-id "e1" :account-id "a1" :card-id "card-1"
                               :amount 1500 :currency "BRL" :merchant {:name "Shop"}})
        r2 (svc/apply-auth! s {:event-id "e1" :account-id "a1" :card-id "card-1"
                               :amount 1500 :currency "BRL" :merchant {:name "Shop"}})]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))))
```

- [ ] **Step 2: Run — expect fail**

- [ ] **Step 3: Implement locks + service**

```clojure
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
```

```clojure
(ns ledger.core.service
  (:require [ledger.store.protocol :as store]
            [ledger.domain.auth :as auth]
            [ledger.core.locks :as locks]))

(defn create-service
  [fact-store]
  {:store fact-store
   :locks (locks/create-lock-table)})

(defn seed!
  [service seed]
  (store/seed-customer! (:store service) seed)
  :ok)

(defn apply-auth!
  [service {:keys [event-id account-id card-id] :as cmd}]
  (locks/with-account-lock
    (:locks service)
    account-id
    (fn []
      (let [st (:store service)
            prior (store/lookup-event st event-id)]
        (if prior
          prior
          (let [account (store/get-account st account-id)
                card (store/get-card st card-id)
                decision (auth/decide-auth
                          (assoc cmd
                                 :account account
                                 :card (when card
                                         (assoc card :facts (store/card-facts st card-id)))
                                 :prior-event-result nil))]
            (store/append-auth-result!
             st
             {:event-id event-id
              :account-id account-id
              :card-id card-id
              :result decision})))))))
```

- [ ] **Step 4: Run — PASS**

- [ ] **Step 5: Ask user whether to commit**

Propose: `feat: ledger core apply-auth with per-account lock`

---

### Task 6: Datomic schema + store adapter

**Files:**

- Create: `src/ledger/store/schema.edn`
- Create: `src/ledger/store/datomic.clj`
- Create: `test/ledger/store/datomic_test.clj`
- Modify: `deps.edn` if needed for dev-local config

**Interfaces:**

- Same `FactStore` protocol as memory
- Produces: `(ledger.store.datomic/connect! config) -> FactStore`

Schema attrs (minimal Plan 01):

```clojure
;; entities: account, card, fact, event-outcome
:account/id :db.type/string unique
:account/customer-id :db.type/string
:account/billing-day :db.type/long
:account/status :db.type/keyword

:card/id :db.type/string unique
:card/account :db.type/ref
:card/credit-limit :db.type/long
:card/held :db.type/long
:card/open-balance :db.type/long
:card/status :db.type/keyword
:card/last4 :db.type/string
:card/token :db.type/string

:fact/id :db.type/string unique
:fact/type :db.type/keyword
:fact/card :db.type/ref
:fact/account :db.type/ref
:fact/auth-id :db.type/string
:fact/event-id :db.type/string
:fact/amount :db.type/long
:fact/status :db.type/keyword
:fact/reason :db.type/keyword

:event/id :db.type/string unique
:event/outcome :db.type/keyword
:event/auth-id :db.type/string
:event/reason :db.type/keyword
:event/payload :db.type/string ;; edn-pr-str of full result for idempotent return
```

- [ ] **Step 1: Write failing integration test** (same scenario as memory, against Datomic)

```clojure
(ns ledger.store.datomic-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.store.datomic :as dstore]
            [ledger.store.protocol :as p]
            [ledger.domain.auth :as auth]
            [datomic.api :as d]))

(deftest datomic-auth-idempotent
  (let [uri "datomic:mem://ledger-test-01"
        _ (d/delete-database uri)
        _ (d/create-database uri)
        store (dstore/connect-mem uri)
        _ (p/seed-customer! store {:customer-id "c1" :account-id "a1" :billing-day 10
                                   :cards [{:card-id "card-1" :credit-limit 5000 :last4 "1111" :token "tok"}]})
        decision (auth/decide-auth
                  {:event-id "e1" :auth-id "e1" :account-id "a1" :card-id "card-1"
                   :amount 1000 :currency "BRL" :merchant {:name "Z"}
                   :account (p/get-account store "a1")
                   :card (assoc (p/get-card store "card-1") :facts (p/card-facts store "card-1"))
                   :prior-event-result nil})
        r1 (p/append-auth-result! store {:event-id "e1" :account-id "a1" :card-id "card-1" :result decision})
        r2 (p/append-auth-result! store {:event-id "e1" :account-id "a1" :card-id "card-1" :result decision})]
    (is (= :authorized (:outcome r1)))
    (is (= r1 r2))
    (is (= 1000 (:held (p/get-card store "card-1"))))))
```

> Prefer `datomic:mem://` for unit/integration tests; use `dev-local` in `main` for compose.

- [ ] **Step 2: Run — expect fail**

- [ ] **Step 3: Implement schema.edn + datomic adapter**

Implement `connect-mem`, `transact` schema once, `reify FactStore` mapping domain maps ↔ Datomic entities. `append-auth-result!` in **one transaction**: event outcome + facts + `card/held` cas/update.

Use `:db.fn/cas` or read held inside tx function for safety; Plan 01 OK to read held in process then transact absolute held under account lock (Core already locks).

- [ ] **Step 4: Run datomic test — PASS**

- [ ] **Step 5: Ask user whether to commit**

Propose: `feat: Datomic FactStore adapter for auth facts`

---

### Task 7: gRPC contract + Core server

**Files:**

- Create: `proto/ledger/v1/core.proto`
- Create: `src/ledger/core/grpc_server.clj`
- Create: `src/ledger/core/main.clj`
- Create: `scripts/gen-proto.sh` (or document manual `protoc` into `target/generated`)
- Modify: `deps.edn` — add path to generated classes

**Interfaces:**

- Produces gRPC service `ledger.v1.LedgerCore`:
  - `rpc Seed (SeedRequest) returns (SeedResponse)`
  - `rpc ApplyAuth (ApplyAuthRequest) returns (ApplyAuthResponse)`

```protobuf
syntax = "proto3";
package ledger.v1;
option java_package = "ledger.v1";
option java_multiple_files = true;

service LedgerCore {
  rpc Seed (SeedRequest) returns (SeedResponse);
  rpc ApplyAuth (ApplyAuthRequest) returns (ApplyAuthResponse);
}

message SeedRequest {
  string customer_id = 1;
  string account_id = 2;
  int32 billing_day = 3;
  repeated CardSeed cards = 4;
}

message CardSeed {
  string card_id = 1;
  int64 credit_limit = 2;
  string last4 = 3;
  string token = 4;
}

message SeedResponse { bool ok = 1; }

message ApplyAuthRequest {
  string event_id = 1;
  string account_id = 2;
  string card_id = 3;
  int64 amount = 4;
  string currency = 5;
  string merchant_name = 6;
  string auth_id = 7;
}

message ApplyAuthResponse {
  string outcome = 1; // authorized | declined
  string auth_id = 2;
  string reason = 3;
}
```

- [ ] **Step 1: Add proto + generation script; generate stubs**

```bash
#!/usr/bin/env bash
set -euo pipefail
mkdir -p target/generated
protoc -I=proto \
  --java_out=target/generated \
  --grpc-java_out=target/generated \
  proto/ledger/v1/core.proto
```

Document: install `protoc` + `protoc-gen-grpc-java`. Add `:paths ["src" "target/generated"]` only after compile — or use a thin hand-written Clojure map codec over HTTP as **temporary fallback** if protoc blocked; prefer real gRPC.

- [ ] **Step 2: Implement `grpc_server.clj` wrapping `service/apply-auth!` + `seed!`**

Listen default `0.0.0.0:50051`. Wire store from env:

- `LEDGER_DATOMIC_URI` default `datomic:dev://localhost:4334/ledger` or dev-local map
- For Plan 01 local without transactor: `datomic:mem://ledger-core` OK for first bring-up; switch to `dev-local` before compose demo

- [ ] **Step 3: `main.clj` starts server; manual smoke**

```bash
clojure -M:core
# other terminal: grpcurl or small Clojure client ApplyAuth after Seed
```

Expected: Seed ok; ApplyAuth `authorized`; second ApplyAuth same `event_id` identical

- [ ] **Step 4: Ask user whether to commit**

Propose: `feat: gRPC LedgerCore Seed + ApplyAuth`

---

### Task 8: Docker Compose Kafka + worker consumer

**Files:**

- Create: `docker-compose.yml`
- Create: `src/ledger/worker/auth_consumer.clj`
- Create: `src/ledger/worker/main.clj`
- Create: `test/ledger/worker/auth_consumer_test.clj`

**Interfaces:**

- Topic: `ledger.auth.requested`
- Message value JSON:

```json
{"eventId":"e1","accountId":"a1","cardId":"card-1","amount":1000,"currency":"BRL","merchant":{"name":"Cafe"},"authId":"e1"}
```

- Worker: parse → gRPC `ApplyAuth` → commit offset only on OK / business decline response (both are success). On UNAVAILABLE → retry (no commit).

- [ ] **Step 1: `docker-compose.yml` (KRaft single node OK)**

```yaml
services:
  kafka:
    image: bitnami/kafka:3.8
    ports:
      - "9092:9092"
    environment:
      KAFKA_CFG_NODE_ID: 0
      KAFKA_CFG_PROCESS_ROLES: controller,broker
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: "true"
```

Tune image/env to a known-good Bitnami/KRaft snippet if this drifts — keep host port `9092`.

- [ ] **Step 2: Failing unit test for JSON → command map pure fn**

```clojure
(ns ledger.worker.auth-consumer-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.worker.auth-consumer :as c]))

(deftest parse-auth-message
  (is (= {:event-id "e1" :account-id "a1" :card-id "card-1"
          :amount 1000 :currency "BRL" :merchant {:name "Cafe"} :auth-id "e1"}
         (c/parse-message
          "{\"eventId\":\"e1\",\"accountId\":\"a1\",\"cardId\":\"card-1\",\"amount\":1000,\"currency\":\"BRL\",\"merchant\":{\"name\":\"Cafe\"},\"authId\":\"e1\"}"))))
```

- [ ] **Step 3: Implement parse + consumer loop**

Use `kafka-clients` consumer group `ledger-worker`, `enable.auto.commit=false`, poll loop, gRPC stub to `CORE_HOST` default `localhost:50051`.

- [ ] **Step 4: Integration smoke (manual)**

```bash
make compose-up
make run-core
make run-worker
# produce one message with kafka-console-producer or simulator task
```

Expected: Core logs authorized; duplicate event no double held

- [ ] **Step 5: Ask user whether to commit**

Propose: `feat: Kafka auth worker calling Core ApplyAuth`

---

### Task 9: Traffic simulator (auth publisher)

**Files:**

- Create: `src/ledger/simulator/auth_publisher.clj`
- Create: `src/ledger/simulator/main.clj`

**Interfaces:**

- Env: `KAFKA_BOOTSTRAP=localhost:9092`, `RATE_PER_SEC`, `ACCOUNT_ID`, `CARD_ID`
- On start: optional gRPC Seed once; then publish `N` AuthRequested messages with unique `eventId`s

- [ ] **Step 1: Implement publisher**

```clojure
(ns ledger.simulator.auth-publisher
  (:require [clojure.data.json :as json]) ;; add org.clojure/data.json to deps.edn
  (:import (org.apache.kafka.clients.producer KafkaProducer ProducerRecord)))

(defn publish-auth!
  [producer topic msg]
  (.send producer (ProducerRecord. topic (:event-id msg) (json/write-str
    {"eventId" (:event-id msg)
     "accountId" (:account-id msg)
     "cardId" (:card-id msg)
     "amount" (:amount msg)
     "currency" (:currency msg)
     "merchant" {"name" (get-in msg [:merchant :name])}
     "authId" (:auth-id msg)}))))
```

Add `org.clojure/data.json` to `deps.edn`.

- [ ] **Step 2: `main` seeds via gRPC then publishes 10 auths of amount 100**

- [ ] **Step 3: E2E smoke**

```bash
make compose-up && make run-core && make run-worker && make run-sim
```

Expected: 10 authorized (or declines after limit); held matches Σ authorized open

- [ ] **Step 4: Update README with E2E steps + architecture pointer**

- [ ] **Step 5: Ask user whether to commit**

Propose: `feat: auth traffic simulator publishing to Kafka`

---

### Task 10: Plan 01 acceptance checklist

- [ ] **Step 1: Run full automated tests**

Run: `make test`  
Expected: all domain/store/core/worker unit tests PASS

- [ ] **Step 2: Run E2E smoke (compose)**

Verify: idempotent redelivery (publish same `eventId` twice → held unchanged)

- [ ] **Step 3: Write short `docs/plan-01-acceptance.md` with commands + observed held math**

- [ ] **Step 4: Ask user whether to commit**

Propose: `docs: Plan 01 acceptance notes`

---

## Spec coverage (Plan 01)

| Spec item | Task |
| ----------- | ------ |
| Per-card available formula | T2 |
| decide-auth + decline reasons | T3 |
| Idempotent event-id | T4–T5 |
| Account serialization | T5 locks |
| Datomic fact store | T6 |
| gRPC Core sync API | T7 |
| Async Kafka ingest | T8 |
| Simulator inside platform | T9 |
| Gateway / OAuth / clear / settle / dispute / statement / payment / OTel | **Plans 02–05** |

## Deferred open questions (locked for Plan 01)

| Question | Plan 01 choice |
| ---------- | ---------------- |
| Sync protocol | **gRPC** |
| Projection strategy | **Materialized `card/held` (+ open-balance later)** |
| Datomic topology | mem tests; dev-local/main configurable via env |
| Expire/close runners | Plan 02+ |

## Self-review notes

- No TBD left in Plan 01 steps; proto versions / Bitnami env may need pin at implement time — treat as version pin, not design hole
- Commit steps never auto-run; always ask
- Clear/settle deliberately absent so Plan 02 stays reviewable
