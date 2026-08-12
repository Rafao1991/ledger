# Acceptance — Compose Full Stack

Date: 2026-08-12
Branch: compose-full-stack

## Checks

- [x] `make compose-infra` starts only Kafka + Datomic
- [x] `make compose-up` starts Kafka + Datomic + Core + Outbox + Gateway
- [x] `localhost:50052` accepts gRPC (smoke-core or core-grpc.mjs)
- [x] `localhost:8080` serves Gateway with `GATEWAY_JWT_SECRET=dev-secret` token
- [x] Outbox container shares `datomic:dev://datomic:4334/ledger?password=datomic` and publishes to Kafka outcome topics after a mutating apply
- [x] `make run-sim` from host still publishes against Compose Kafka (`localhost:9092`)
- [x] `make compose-telemetry-up` brings Jaeger `:16686` / Prometheus `:9090`
- [x] `make test` still passes offline
- [x] Docs mention breaking `compose-up` + `compose-infra` escape hatch

## Notes

### `make compose-infra`

```bash
make compose-down
make compose-infra
docker compose ps --format '{{.Name}} {{.Service}}'
```

**Result:** only `ledger-kafka-1` / `kafka` and `ledger-datomic-1` / `datomic` running.

### `make compose-up`

```bash
make compose-up
docker compose ps --format '{{.Name}} {{.Service}} {{.Status}}'
```

**Result:** `kafka`, `datomic`, `core` (healthy), `outbox`, `gateway` (healthy) all up. Images rebuilt with `--build`.

### gRPC `:50052`

```bash
./scripts/smoke-core.sh
```

**Result:** `smoke ok` — seed + apply-auth (idempotent) + clear + settle.

### Gateway `:8080` + JWT

```bash
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
```

**Result:** HTTP 200 with account JSON after `make run-sim` seeded data. (`/v1/me` returns 404 when JWT `sub` does not match seeded `customer_id` — expected; use matching claims or `/v1/account`.)

### Outbox shared store + publish

```bash
docker logs ledger-outbox-1 2>&1 | head -5
# Outbox publisher Datomic URI: datomic:dev://datomic:4334/ledger?password=datomic

docker exec ledger-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic ledger.auth.outcome \
  --from-beginning --max-messages 2 --timeout-ms 5000
```

**Result:** Outbox uses shared dev URI; `ledger.auth.outcome` contains JSON outcome events after smoke-core and sim applies. Publisher is silent on success (only logs failures).

### `make run-sim` from host

```bash
make run-sim
```

**Result:** Published 10 auth + clear + settle cycles to `localhost:9092`; Core container logs `requested ok event=sim-… outcome=authorized`.

### Telemetry profile

```bash
make compose-telemetry-up
curl -s -o /dev/null -w "%{http_code}" http://localhost:16686/   # 200
curl -s -o /dev/null -w "%{http_code}" http://localhost:9090/    # 302
```

**Result:** Jaeger and Prometheus reachable; telemetry profile builds with `--build`.

### `make test`

```bash
make test
```

**Result (2026-08-12):** 166 Clojure tests + 60 gateway Jest tests, 0 failures.

### Docs

README (EN/PT) and learning guides (EN/PT) updated with dual-path DX: `compose-up` = full demo stack (breaking change), `compose-infra` = Kafka + Datomic escape hatch for host `run-*`.
