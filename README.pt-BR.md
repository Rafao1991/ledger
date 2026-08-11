# Issuer Ledger

[English](README.md) · **Português** · [Guia de aprendizado (detalhado)](docs/learning-guide.pt-BR.md)

Simulação de portfólio de um **ledger de banco emissor de cartão de crédito**: authorize → clear → settle (ou expire), faturas, pagamentos, disputas e uma API JWT de leitura/escrita — com caminhos assíncronos no Kafka, Core como único escritor e OpenTelemetry local.

## Por que este projeto existe

Este projeto nasceu enquanto eu me preparava para um **processo seletivo do Nubank**. Nesse caminho descobri que o stack do Nubank gira em torno de **Clojure + Datomic** — isso me motivou a estudar os dois a fundo. Decidi então colocar no portfólio um **ledger de cartão de crédito (emissor)** inspirado nesse universo (apply orientado a eventos, fatos imutáveis, corretude sob retentativa), sem pretender ser um clone interno do Nubank.

Bancos emissores de cartão precisam de um ledger **correto** sob concorrência, retentativas e escala. Este repositório é um **sistema de portfólio / aprendizado** que deixa esses cuidados visíveis num stack que cabe no laptop:

1. **Corretude primeiro** — fórmulas de saldo, apply idempotente por `eventId`, serialização por conta (sem “gastar duas vezes” no replay).
2. **Formato realista** — eventos de rede assíncronos no Kafka; API síncrona de cliente/ops no Gateway; Core como único escritor no fact store.
3. **Demo observável** — traces e métricas sob uma carga local nomeada (sem fingir “150M de clientes numa máquina só”).

**Não** é um banco de produção. Valores são inteiros em unidades menores (ex.: `100` = R$ 1,00 se a moeda for BRL). O storage padrão local é Datomic em memória.

## O que faz (em um parágrafo)

Você faz seed de cliente/conta/cartão com limite. O **Simulator** (ou scripts) publica eventos de ciclo de vida no **Kafka**. O **Worker** consome e chama o **Core**, que grava fatos e atualiza projeções (`held`, `openBalance`, `available`). O **Gateway** expõe HTTP autenticado para leituras (conta, cartões, transações, faturas, disputas) e algumas escritas síncronas (pagamentos, fluxo de disputa). O **fechamento de fatura** continua assíncrono (Kafka → Worker → Core). OpenTelemetry opcional exporta para Jaeger + Prometheus.

## Arquitetura

```text
                    ┌─────────────┐
   eventos de       │  Simulator  │  (ou publish-*.sh / curl)
   rede             └──────┬──────┘
                           │ tópicos Kafka
                           ▼
                    ┌─────────────┐
                    │   Worker    │
                    └──────┬──────┘
                           │ HTTP JSON (Apply*, CloseStatement, …)
                           ▼
   Cliente/Ops ───► ┌─────────────┐     ┌──────────────┐
      REST JWT      │   Gateway   │────►│     Core     │──► FactStore
                    └─────────────┘     │  (:50051)    │    (Datomic)
                                        └──────────────┘
                           │
                     OTLP (opcional)
                           ▼
              Collector → Jaeger + Prometheus
```

| Componente | Papel | Porta padrão |
| ---------- | ----- | ------------ |
| **Core** | Único escritor: seed, apply auth/clear/settle/expire, pagamentos, disputas, faturas | `50051` (HTTP JSON; gRPC opcional) |
| **Worker** | Consome Kafka → chama Core | — |
| **Gateway** | API pública JWT (leituras + pagamentos/disputas). Sem rotas de auth/clear/settle/close | `8080` |
| **Simulator** | Seed + tráfego demo (`MODE=full`, `expire`, `statement-close`, `load-slo`, …) | — |
| **Kafka** | Tópicos auth / clear / settle / expire / statement-close | `9092` |

### Projeções de dinheiro (por cartão)

```text
held[c]        = Σ autorizações abertas no cartão c
openBalance[c] = Σ clears − Σ dispute_credits − Σ payments
available[c]   = creditLimit[c] − held[c] − openBalance[c]
```

### Saldos no ciclo (valor autorizado A)

| Estágio | held | openBalance |
| ------- | ---- | ----------- |
| após auth | A | 0 |
| após clear | 0 | A |
| após settle | 0 | A (inalterado; settle é reconciliação/status) |
| após expire (em vez de clear) | 0 | 0 |

## Pré-requisitos

- **JDK 21+** (Clojure roda na JVM)
- **Clojure CLI** (`clojure`) — [Instalar Clojure](https://clojure.org/guides/install_clojure)
- **Docker** + Docker Compose (Kafka; telemetria opcional)
- **Make** (targets encapsulam os comandos comuns)
- Necessário para `apps/ledger`: `protoc` + `protoc-gen-grpc-java` (`brew install protobuf protoc-gen-grpc-java`) — `make gen-proto` (ou `make test`/`make run-core`, que dependem dele) gera e compila os stubs gRPC a partir de `proto/ledger/v1/core.proto`.
- `apps/gateway` (NestJS): Node.js ≥ 20, depois `cd apps/gateway && npm install`. `npm run gen-proto` (ou `npm run build`/`npm test`, que dependem dele) gera os stubs TypeScript gRPC a partir de `proto/ledger/v1/core.proto` via `ts-proto` — requer `protoc` no `PATH` (veja o pré-requisito de `apps/ledger` acima).

## Início rápido (ciclo completo do cartão)

Quatro terminais (ou jobs em background). Objetivo: auth → clear → settle em 10 eventos.

```bash
# 1) Kafka
make compose-up

# 2) Core (HTTP JSON em :50051)
make run-core

# 3) Worker (Kafka → Core)
make run-worker

# 4) Simulator (seed + publica ciclo de vida)
make run-sim
```

**Esperado:** logs do Worker com ~10 `ApplyAuth ok … outcome=authorized` (depois pode aparecer `declined` se o held passar do limite), depois clear/settle nos autorizados.

Encerrar infra:

```bash
make compose-down   # derruba o projeto compose (incluindo volumes)
```

## Testes

```bash
make test
```

Testes são **offline** — não precisam de Kafka/collector.

---

## Como cada peça funciona

### 1. Core (fonte da verdade)

O Core é dono do fact store e de todos os comandos que mutam estado. Enquanto o codegen gRPC não estiver no seu ambiente, o mesmo contrato aparece como **HTTP JSON** na porta `50051`, corpos em **snake_case** alinhados a `proto/ledger/v1/core.proto`.

| Env | Padrão | Uso |
| --- | ------ | --- |
| `LEDGER_DATOMIC_URI` | `datomic:mem://ledger-core` | URI do store |
| `LEDGER_CORE_PORT` | `50051` | Porta |

- `LEDGER_CORE_GRPC_PORT` — porta do servidor gRPC real (padrão `50052`). Roda junto com a porta HTTP-JSON acima; Gateway e Worker ainda não a usam (Plans 08/09).

```bash
make run-core
./scripts/smoke-core.sh
```

Seed + auth manual:

```bash
curl -X POST http://localhost:50051/v1/seed -H 'Content-Type: application/json' -d \
  '{"customer_id":"c1","account_id":"a1","billing_day":5,"cards":[{"card_id":"card-1","credit_limit":3000,"last4":"4242","token":"t"}]}'

curl -X POST http://localhost:50051/v1/apply-auth -H 'Content-Type: application/json' -d \
  '{"event_id":"e1","account_id":"a1","card_id":"card-1","amount":1500,"currency":"BRL","merchant_name":"Shop","auth_id":"e1"}'
```

Gerar stubs (opcional): `./scripts/gen-proto.sh`

### 2. Worker + tópicos Kafka

O Worker mapeia tópicos → RPCs do Core (`apply-auth`, `apply-clear`, `apply-settle`, `apply-expire`, `close-statement`). Suba o Kafka com `make compose-up` antes de `make run-worker`.

Broker padrão: `localhost:9092` (`KAFKA_BOOTSTRAP`).

### 3. Modos do Simulator

```bash
make run-sim
# ou: MODE=expire make run-sim
# ou: MODE=statement-close make run-sim
# ou: MODE=load-slo make run-sim
```

| Variável | Padrão | Uso |
| -------- | ------ | --- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Broker |
| `CORE_URL` | `http://localhost:50051` | Seed / HTTP do Core |
| `ACCOUNT_ID` | `a1` | Conta demo |
| `CARD_ID` | `card-1` | Cartão demo |
| `COUNT` | `10` | Eventos (modos de auth) |
| `AMOUNT` | `100` | Unidades menores |
| `MODE` | `full` | `auth-only` · `full` · `expire` · `statement-close` · `load-slo` |
| `CLEAR_DELAY_MS` | `200` quando `MODE=full` | Delay entre passos do ciclo |
| `RATE_PER_SEC` | (burst) | Rate limit opcional |
| `SKIP_SEED` | `false` | Pular seed no Core |

`MODE=full`: auth → clear → settle por evento.  
`MODE=expire`: auth → expire (held volta a 0).  
`MODE=statement-close`: publica fechamento (prefira `SKIP_SEED=true` se já houver saldos — reseeding zera as projeções).

### 4. Gateway (API pública)

Superfície pública com JWT. **Sem** `/v1/seed` ou `/v1/apply-*` públicos. Escritas síncronas: pagamentos + disputas. Fechamento de fatura **não** é rota pública (só assíncrono).

| Env | Padrão | Uso |
| --- | ------ | --- |
| `GATEWAY_JWT_SECRET` | *(obrigatório)* | Segredo HS256 (deve bater com o script de mint) |
| `GATEWAY_PORT` | `8080` | Porta |
| `GATEWAY_RATE_PER_MIN` | `120` | Rate limit por `sub` do JWT |

- `LEDGER_CORE_GRPC_URL` — destino gRPC do serviço Core em `apps/ledger` (padrão `localhost:50052`). Substitui a antiga `CORE_URL` (HTTP) agora que o Gateway é um cliente gRPC.

```bash
make run-core
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway
```

Mint de token demo:

```bash
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)
# ops: TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub ops-1 --account-id a1 --roles ops)
```

| Papel | Resolução de `account_id` |
| ----- | ------------------------- |
| `customer` | Sempre claim do JWT; **403** se a query for diferente |
| `ops` | Query `?account_id=` ou claim; **403** se faltar os dois |

Bearer inválido/ausente → **401**. Rate limit → **429**.

Exemplos de leitura (faça seed no Core antes):

```bash
curl -s http://localhost:8080/v1/me -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8080/v1/cards -H "Authorization: Bearer $TOKEN"
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
```

### 5. Faturas, pagamentos e disputas

**Fechar fatura** (assíncrono):

```bash
make compose-up && make run-core && make run-worker
# atividade antes (smoke-core ou MODE=full no sim), depois:
MODE=statement-close ./scripts/publish-statement-close.sh
```

Formato JSON no Kafka:

```json
{"eventId":"sc-1","accountId":"a1","occurredAt":"2026-08-10T18:00:00Z","producer":"simulator"}
```

**Escritas no Gateway** (depois de existir um clear real — use um `clear_id` válido):

```bash
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway
CUSTOMER_TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)
OPS_TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub ops-1 --account-id a1 --roles ops)

curl -s -X POST http://localhost:8080/v1/payments \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-demo-1" \
  -d '{"card_id":"card-1","amount":200}'

curl -s -X POST http://localhost:8080/v1/disputes \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: dispute-open-1" \
  -d '{"card_id":"card-1","clear_id":"YOUR_CLEAR_ID"}'

curl -s -X POST "http://localhost:8080/v1/disputes/{dispute_id}/review?account_id=a1" \
  -H "Authorization: Bearer $OPS_TOKEN" \
  -H "Idempotency-Key: dispute-review-1"

curl -s http://localhost:8080/v1/statements -H "Authorization: Bearer $CUSTOMER_TOKEN"
curl -s http://localhost:8080/v1/disputes -H "Authorization: Bearer $CUSTOMER_TOKEN"
```

Fluxo de disputa: open → review → accept | reject. Crédito no ledger **só no accept**. Rotas mutáveis síncronas exigem `Idempotency-Key`.

### 6. Telemetria e carga (opcional)

`make run-core` / `run-worker` / `run-gateway` normais funcionam **sem** Java agent. Use `run-core-otel` / `run-worker-otel` quando quiser auto-instrumentação + export OTLP (agent pinado em `scripts/fetch-otel-agent.sh`, hoje **v2.9.0**). **OTel do Gateway está postergado** — o Gateway NestJS ainda não tem instrumentação Node OTel (fica para um plano futuro), então `run-gateway-otel` apenas imprime um erro; use o `run-gateway` normal junto com os outros dois por enquanto.

```bash
make compose-telemetry-up   # Kafka + Collector + Jaeger + Prometheus
make fetch-otel-agent
make run-core-otel
make run-worker-otel
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway              # OTel do Gateway ainda não está integrado — rode normal por enquanto
./scripts/run-load-slo.sh   # ou MODE=load-slo make run-sim
```

| UI | URL |
| -- | --- |
| Jaeger | <http://localhost:16686> |
| Prometheus | <http://localhost:9090> |

**Cuidado:** `make compose-telemetry-down` roda `docker compose --profile telemetry down -v` e derruba o projeto compose **inteiro** (incluindo Kafka).

Controles de carga:

| Variável | Padrão | Uso |
| -------- | ------ | --- |
| `ACCOUNTS` | `100` | Contas para seed |
| `EVENTS_PER_ACCOUNT` | `5` | bursts auth→clear→settle por conta |
| `AMOUNT` | `100` | Unidades menores |

Exemplo mais pesado: `ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh`

#### SLOs de demo (alvos locais honestos)

Não é SLA de banco de produção. Os números abaixo valem só no cenário local `MODE=load-slo` na sua máquina. Preencha **Medido** depois de rodar telemetria + carga.

| SLO | Alvo | Medido | Sinal |
| --- | ---- | ------ | ----- |
| Disponibilidade do Gateway (não-5xx) | ≥ 99% na janela de demo | *(suba `compose-telemetry-up` + carga, depois PromQL)* | `ledger_gateway_requests_total` |
| Read p95 | &lt; 300 ms sem carga; documentar sob carga | *(idem)* | `ledger_gateway_request_duration_seconds` |
| Apply auth p95 | Documentar baseline + sob carga | *(idem)* | `ledger_core_apply_duration_seconds` |
| Consumer lag | &lt; 30 s no cenário nomeado | Gauge MVP apenas — ver nota | `ledger_consumer_lag` / tooling Kafka |
| Double-apply não idempotente | 0 | Coberto por testes unitários (`make test`) | Replay do mesmo `eventId` → mesmo outcome |

**Gauge de consumer lag (MVP):** o Worker zera `ledger_consumer_lag` a cada `process-record` bem-sucedido — proxy de saúde, não lag real de offset Kafka. Para lag de verdade sob carga, use tooling de consumer-group ou métricas Kafka do Java agent.

Exemplos PromQL:

```promql
# Core apply p95
histogram_quantile(0.95, sum(rate(ledger_core_apply_duration_seconds_bucket[5m])) by (le))

# Disponibilidade do Gateway (razão não-5xx)
sum(rate(ledger_gateway_requests_total{status!~"5.."}[5m])) / sum(rate(ledger_gateway_requests_total[5m]))

# Gateway read p95
histogram_quantile(0.95, sum(rate(ledger_gateway_request_duration_seconds_bucket[5m])) by (le))

# Worker process p95 por tópico
histogram_quantile(0.95, sum(rate(ledger_worker_process_duration_seconds_bucket[5m])) by (le, topic))
```

#### Narrativa de escala (~150M clientes)

Um laptop não hospeda 150M de contas. A história é **design de partição**:

- **Shard key = `accountId`** — cartões pertencem à conta; writes do hot path serializam por conta.
- **Escala horizontal** — mais partições Kafka e instâncias de Core/worker keyed por `hash(accountId)`; cada partição dona de um conjunto disjunto de contas.
- **`N` local** (ex.: 1k–10k via `MODE=load-slo`) valida **corretude e formato de latência**, não capacidade. Throughput em 150M vem de contagem de partições + frota — não de um Datomic single-node maior no notebook.

---

## Caminho sugerido para aprender

Resumo em 6 passos — para o roteiro completo (HTTP vs gRPC, ajuste de carga, comandos terminal a terminal e critérios de sucesso), veja o **[Guia de aprendizado](docs/learning-guide.pt-BR.md)**.

1. `make test` — domínio + serviços sem infra  
2. Só Core: `make run-core` + `./scripts/smoke-core.sh`  
3. Ciclo completo: compose + core + worker + `make run-sim`  
4. Leituras no Gateway: mint JWT + curl `/v1/me`, `/v1/cards`  
5. Faturas / pagamentos / disputas: script de statement-close + curls no Gateway  
6. Telemetria + carga: `compose-telemetry-up` + `run-*-otel` + `./scripts/run-load-slo.sh` + Jaeger/Prometheus  

## Layout do projeto (visão geral)

Cada módulo Clojure em `libs/`, `apps/ledger` e `tools/` tem seu próprio `deps.edn`; o `deps.edn` da raiz é só um agregador fino para os comandos `make run-*` continuarem funcionando na raiz do repositório. `apps/gateway` é um projeto Node/NestJS independente, com seu próprio `package.json`.

```text
libs/
  ledger-domain/     # Decisões puras + projeções (sem IO)
  ledger-store/      # FactStore (memory + Datomic)
  ledger-telemetry/  # Helpers OTel (folha — sem dependência de domain/store)
apps/
  ledger/            # Core (HTTP + main) + Worker (consumer Kafka)
  gateway/           # Gateway NestJS (TypeScript, cliente gRPC do Core)
tools/
  simulator/         # Publisher demo (ferramenta de dev, não app deployável)
proto/ledger/v1/   # Contrato LedgerCore (compartilhado entre módulos)
docs/              # Guias (aprendizado, HTTP vs gRPC, carga)
scripts/           # smoke, mint JWT, statement-close, load, otel agent
otel/              # Configs Collector + Prometheus
docker-compose.yml
```
