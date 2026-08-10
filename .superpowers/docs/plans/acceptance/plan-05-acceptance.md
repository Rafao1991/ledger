# Plan 05 acceptance

Branch: `plan-05-telemetry`  
Spec: `.superpowers/docs/specs/2026-08-09-issuer-ledger-design.md`  
Design: `.superpowers/docs/specs/2026-08-10-issuer-ledger-plan-05-design.md`  
Plan: `.superpowers/docs/plans/2026-08-10-issuer-ledger-plan-05-telemetry.md`

## Scope delivered

**OpenTelemetry** traces + metrics from Gateway, Core, and Worker into local **Collector → Jaeger + Prometheus** (compose profile `telemetry`). Hybrid instrumentation: optional **Java agent** (HTTP/Kafka auto-instrumentation) + manual business spans/metrics via `ledger.telemetry` facade (`atom_store` for tests, `otel` when OTLP configured).

In scope: compose stack (Collector `:4317`/`:4318`, Jaeger `:16686`, Prometheus `:9090`); `scripts/fetch-otel-agent.sh` (agent **v2.9.0** pinned); `make run-*-otel` targets; Core apply spans + duration histogram; Gateway request span + counters; Worker process span + **lag gauge MVP**; simulator `MODE=load-slo` + `scripts/run-load-slo.sh`; README SLO table + Prom query snippets + **150M partition narrative**.

Locked choices: `make test` **offline** (no live collector); agent **optional** at runtime (`make run-core` etc. work without agent); consumer lag gauge = **0 on successful process** (health proxy, not offset lag); SLO numbers = **honest demo SLA** under named local load only; Grafana/Tempo/Loki, alerting, billingDay cron, 150M data gen **out**.

Out of scope (deferred): Grafana dashboards, paging/alerting, billingDay cron enforcement, SaaS APM, full 150M dataset on laptop.

## Automated tests

```bash
make test
# equivalent: clojure -X:test
```

**Observed (2026-08-10, local):**

```sh
clojure -X:test
Running tests in #{"test"}
SLF4J: Failed to load class "org.slf4j.impl.StaticMDCBinder".
SLF4J: Defaulting to no-operation MDCAdapter implementation.
SLF4J: See http://www.slf4j.org/codes.html#no_static_mdc_binder for further details.
SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder".
SLF4J: Defaulting to no-operation (NOP) logger implementation
SLF4J: See http://www.slf4j.org/codes.html#StaticLoggerBinder for further details.
Aug 10, 2026 6:12:05 PM io.opentelemetry.api.GlobalOpenTelemetry maybeAutoConfigureAndSetGlobal
INFO: AutoConfiguredOpenTelemetrySdk found on classpath but automatic configuration is disabled. To enable, run your JVM with -Dotel.java.global-autoconfigure.enabled=true
Testing ledger.core.grpc-server-integration-test
Testing ledger.core.grpc-server-test
Testing ledger.core.service-test
Testing ledger.domain.auth-test
Testing ledger.domain.clear-test
Testing ledger.domain.dispute-test
Testing ledger.domain.expire-test
Testing ledger.domain.payment-test
Testing ledger.domain.projections-test
Testing ledger.domain.read-test
Testing ledger.domain.settle-test
Testing ledger.domain.statement-test
Testing ledger.gateway.auth-test
Testing ledger.gateway.authz-test
Testing ledger.gateway.core-client-test
Testing ledger.gateway.handlers-test
Testing ledger.gateway.integration-test
Testing ledger.simulator.auth-publisher-test
Testing ledger.store.datomic-test
Testing ledger.store.memory-test
Testing ledger.telemetry-test
Testing ledger.worker.auth-consumer-test
apply-auth ok event=e1 outcome=authorized
Parse error topic=ledger.auth.requested offset=42: JSON error (expected null)
Ran 188 tests containing 645 assertions.
0 failures, 0 errors.
```

SLF4J NOP warnings benign. OTel autoconfigure INFO expected offline (no `-javaagent`). `Parse error … expected null` from worker parse-error test stdout.

Suites cover: `ledger.telemetry-test` (span/duration/counter/gauge via atom store; `current` defaults to OTel impl not atom); `load-slo` simulator specs; Plans 01–04 paths still green (+28 tests / +114 assertions vs Plan 04).

## Compose telemetry (manual)

**Not executed in Task 9 environment** — full `make compose-telemetry-up` + multi-process OTel smoke not run (same Docker/compose constraint as Plans 01–04 acceptance). Stack config present and documented in README; offline unit tests validate telemetry facade without live Jaeger/Prometheus.

When Docker available:

```bash
make compose-telemetry-up      # Kafka + Collector + Jaeger + Prometheus
make fetch-otel-agent          # tools/opentelemetry-javaagent.jar (v2.9.0)
make run-core-otel
make run-worker-otel
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway-otel
./scripts/run-load-slo.sh      # default ACCOUNTS=100; raise for SLO measurement
# Jaeger http://localhost:16686 — services ledger-core / ledger-worker / ledger-gateway
# Prometheus http://localhost:9090 — query examples in README
```

**Caution:** `make compose-telemetry-down` tears down the **entire** compose project (including Kafka), not only telemetry services.

### Java agent (optional)

| Mode | Command | Agent |
| ---- | ------- | ----- |
| Offline tests | `make test` | No — atom/OTel SDK without export |
| Normal dev | `make run-core` / `run-worker` / `run-gateway` | No — manual spans only if OTLP env set |
| Full telemetry | `make run-*-otel` | Yes — `-javaagent:tools/opentelemetry-javaagent.jar` + OTLP to Collector |

Agent download is optional; apps run without it. Pin: `scripts/fetch-otel-agent.sh` → **v2.9.0**.

## SLO table (named local load)

Targets from parent design §7. **Measured** column filled after a real `MODE=load-slo` run with telemetry stack up — not captured in Task 9 (compose not run).

| SLO | Target | Measured | Signal |
| --- | ------ | -------- | ------ |
| Gateway availability (non-5xx) | ≥ 99% in demo window | **not run** — Docker/compose smoke deferred | `ledger_gateway_requests_total` ratio (README PromQL) |
| Read p95 (statement / tx) | < 300 ms unloaded; document under load | **not run** | `ledger_gateway_request_duration_seconds` histogram |
| Apply auth p95 | Document baseline + under load | **not run** | `ledger_core_apply_duration_seconds` histogram |
| Consumer lag | < 30 s in named scenario | **not run** (MVP gauge only) | `ledger_consumer_lag` + Kafka tooling |
| Non-idempotent double-apply | 0 | **verified offline** — Plans 01–04 idempotency tests green | Replay same `eventId`; identical outcome |

**Consumer lag gauge (MVP):** Worker sets `ledger_consumer_lag` to `0.0` on each successful `process-record` — a **health proxy**, not true Kafka offset lag. For real lag under load, use consumer-group tooling or Java-agent Kafka metrics until offset-based lag is wired.

**SLA copy:** numbers apply only under the stated local scenario (`ACCOUNTS`, `EVENTS_PER_ACCOUNT`, machine notes) — **not** a production bank SLA.

### Named load scenario

```bash
./scripts/run-load-slo.sh                                    # quick: ACCOUNTS=100, EVENTS_PER_ACCOUNT=5
ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh # toward 1k–10k design range
```

Seeds N accounts via Core `/v1/seed`, publishes auth → clear → settle bursts per account; prints `accounts`, `events`, `elapsedMs` summary.

## Scale to ~150M customers (design narrative)

Documented in README § "Scale to ~150M customers" and design §7–8. Summary:

- **Shard key = `accountId`** — cards under account; hot-path writes serialize per account (Plan 01+).
- **Horizontal scale** — more Kafka partitions + Core workers keyed by `hash(accountId)`; disjoint account sets per partition.
- **Local `N`** (1k–10k via `MODE=load-slo`) validates **correctness and latency shape**, not capacity. 150M throughput = partition count + fleet size — not a bigger single-laptop Datomic.

No 150M data generation on laptop (locked out).

## Known deviations from plan prose

| Plan / spec | Plan 05 actual |
| ------ | ------------ |
| Consumer lag | **MVP gauge** (0 on success) — not offset-based lag |
| SLO measured values | **Deferred to compose run** — acceptance documents "not run"; README points here |
| Java agent | **Optional** — required only for `run-*-otel`; tests offline without agent |
| Grafana / Tempo / Loki | **Out** — Jaeger + Prometheus only |
| billingDay cron | Still **deferred** |
| 150M dataset | **Docs only** — partition narrative, no data gen |

## Deferred (portfolio complete)

Roadmap ends at Plan 05. No Plan 06 unless added later.

- Grafana dashboards / Tempo / Loki
- Alerting / paging
- billingDay cron publisher
- Offset-based consumer lag metric
- SaaS OTel backends
- Keycloak as real IdP (optional profile from Plan 03)
- 150M data generation
