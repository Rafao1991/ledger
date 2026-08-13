# Issuer Ledger

[English](README.md) · **Português** · [Guia de aprendizado (detalhado)](docs/learning-guide.pt-BR.md)

Simulação de portfólio de um **ledger de banco emissor de cartão de crédito**: authorize → clear → settle (ou expire), faturas, pagamentos, disputas e uma API JWT de leitura/escrita — com caminhos assíncronos no Kafka, Core como único escritor e export OpenTelemetry para Jaeger + Prometheus.

## Por que este projeto existe

Este projeto nasceu enquanto eu me preparava para um **processo seletivo do Nubank**. Nesse caminho descobri que o stack do Nubank gira em torno de **Clojure + Datomic** — isso me motivou a estudar os dois a fundo. Decidi então colocar no portfólio um **ledger de cartão de crédito (emissor)** inspirado nesse universo (apply orientado a eventos, fatos imutáveis, corretude sob retentativa), sem pretender ser um clone interno do Nubank.

Bancos emissores de cartão precisam de um ledger **correto** sob concorrência, retentativas e escala. Este repositório é um **sistema de portfólio / aprendizado** que deixa esses cuidados visíveis num stack que cabe no laptop:

1. **Corretude primeiro** — fórmulas de saldo, apply idempotente por `eventId`, serialização por conta (sem “gastar duas vezes” no replay).
2. **Formato realista** — eventos de rede assíncronos no Kafka; API síncrona de cliente/ops no Gateway; Core como único escritor no fact store.
3. **Demo observável** — traces e métricas sob uma carga local nomeada (sem fingir “150M de clientes numa máquina só”).

**Não** é um banco de produção. Valores são inteiros em unidades menores (ex.: `100` = R$ 1,00 se a moeda for BRL). A stack demo usa storage Datomic dev dentro do Docker (`datomic:dev://datomic:4334/ledger`).

## O que faz (em um parágrafo)

Você faz seed de cliente/conta/cartão com limite. O **Simulator** (ou scripts) faz seed via gRPC e publica eventos de ciclo de vida no **Kafka**. O **Core** (JVM única) serve gRPC e roda um consumer Kafka in-process que chama `ledger.core.service` diretamente, gravando fatos e atualizando projeções (`held`, `openBalance`, `available`). O **Gateway** expõe HTTP autenticado para leituras (conta, cartões, transações, faturas, disputas) e algumas escritas síncronas (pagamentos, fluxo de disputa). O **fechamento de fatura** continua assíncrono (Kafka → consumer in-process no Core). Com `make compose-up`, Core, Outbox e Gateway exportam OTLP para um Collector → Jaeger + Prometheus.

## Arquitetura

```text
                    ┌─────────────┐
   eventos de       │  Simulator  │  (seed via core-grpc.mjs + publicação Kafka)
   rede             └──────┬──────┘
                           │ tópicos Kafka
                           ▼
   Cliente/Ops ───► ┌─────────────────────────────┐
      REST JWT      │           Core              │──► FactStore
                    │  gRPC :50052                  │    (Datomic)
                    │  + consumer Kafka in-process  │
                    └──────────────┬────────────────┘
                                   │ gRPC
                            ┌──────┴──────┐
                            │   Gateway   │
                            └─────────────┘
                           │
                           OTLP
                           ▼
              Collector → Jaeger + Prometheus
```

| Componente | Papel | Porta padrão |
| ---------- | ----- | ------------ |
| **Core** | Único escritor + consumer Kafka in-process: seed, apply auth/clear/settle/expire, pagamentos, disputas, faturas | `50052` (gRPC) |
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
- **Docker** + Docker Compose — obrigatório para a stack de runtime (Kafka, Datomic, Core, Outbox, Gateway, OTel)
- **Make** (targets encapsulam os comandos comuns)
- Necessário para `apps/ledger`: `protoc` + `protoc-gen-grpc-java` (`brew install protobuf protoc-gen-grpc-java`) — `make gen-proto` (ou `make test`) gera e compila os stubs gRPC a partir de `proto/ledger/v1/core.proto`.
- `apps/gateway` (NestJS): Node.js ≥ 20, depois `cd apps/gateway && npm install`. `npm run gen-proto` (ou `npm run build`/`npm test`, que dependem dele) gera os stubs TypeScript gRPC a partir de `proto/ledger/v1/core.proto` via `ts-proto` — requer `protoc` no `PATH` (veja o pré-requisito de `apps/ledger` acima).

## Início rápido

Suba a stack demo completa, gere tráfego a partir do host e acesse o Gateway:

```bash
# Stack completa: Kafka + Datomic + Core + Outbox + Gateway + Collector + Jaeger + Prometheus
make compose-up

# Ciclo de vida do cartão a partir do host
make run-sim

# Leituras no Gateway (segredo JWT igual ao env do compose)
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
```

**Esperado:** após `make run-sim`, logs do container Core mostram `ApplyAuth ok … outcome=authorized` (depois pode aparecer `declined` se o held passar do limite), depois clear/settle nos autorizados. O Outbox publica tópicos de outcome no Kafka.

**UIs de observabilidade** (iniciadas com `compose-up`):

| UI | URL |
| -- | --- |
| Jaeger | <http://localhost:16686> |
| Prometheus | <http://localhost:9090> |

Encerrar quando terminar:

```bash
make compose-down   # derruba o projeto compose (incluindo volumes)
```

**Mudança importante:** após atualizar o código, rode `make compose-up` de novo — ele rebuilda as imagens (`--build`).

## Testes

```bash
make test
```

Testes são **offline** — não precisam de Kafka/collector.

---

## Como cada peça funciona

### 1. Core (fonte da verdade)

O Core é dono do fact store e de todos os comandos que mutam estado. Expõe **gRPC** (`LedgerCore` em `proto/ledger/v1/core.proto`) e roda o consumer Kafka **in-process** — eventos de ciclo de vida chamam `ledger.core.service` diretamente (sem JVM Worker separada).

Dentro do Docker, o Core usa `datomic:dev://datomic:4334/ledger?password=datomic`. Clientes no host (Simulator, scripts de smoke, curl) alcançam o Core em `localhost:50052` e o Kafka em `localhost:9092`.

| Env | Padrão (clientes no host) | Uso |
| --- | ------- | ------- |
| `LEDGER_DATOMIC_URI` | definido no Compose para containers | URI do store |
| `LEDGER_CORE_GRPC_PORT` | `50052` | Porta gRPC |
| `LEDGER_CORE_GRPC_URL` | `localhost:50052` | Destino cliente (Gateway, seed do Simulator, `scripts/core-grpc.mjs`) |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Broker Kafka para clientes no host |

Com a stack rodando (`make compose-up`):

```bash
./scripts/smoke-core.sh
```

Seed + auth manual (JSON snake_case, mesmo formato do proto):

```bash
node scripts/core-grpc.mjs seed --json \
  '{"customer_id":"c1","account_id":"a1","billing_day":5,"cards":[{"card_id":"card-1","credit_limit":3000,"last4":"4242","token":"t"}]}'

node scripts/core-grpc.mjs apply-auth --json \
  '{"event_id":"e1","account_id":"a1","card_id":"card-1","amount":1500,"currency":"BRL","merchant_name":"Shop","auth_id":"e1"}'
```

Gerar stubs (opcional): `./scripts/gen-proto.sh`

### 2. Tópicos Kafka (consumidos no Core)

O consumer in-process mapeia tópicos → `ledger.core.service` (`apply-auth`, `apply-clear`, `apply-settle`, `apply-expire`, `close-statement`). Broker padrão: `localhost:9092` (`KAFKA_BOOTSTRAP`).

### 3. Outbox (tópicos de outcome)

Após cada apply mutante bem-sucedido (exceto seed), o Core enfileira uma linha de outbox na mesma transação do store. Um **container Outbox separado** drena linhas pendentes para tópicos Kafka de outcome:

| Tópico | Comando |
| ------ | ------- |
| `ledger.auth.outcome` | `apply-auth!` |
| `ledger.clear.outcome` | `apply-clear!` |
| `ledger.settle.outcome` | `apply-settle!` |
| `ledger.auth.expire.outcome` | `apply-expire!` |
| `ledger.statement.close.outcome` | `close-statement!` |
| `ledger.payment.outcome` | `record-payment!` |
| `ledger.dispute.outcome` | ações de disputa (campo `action` no payload) |

O Outbox roda automaticamente com `make compose-up`, compartilhando a mesma URI Datomic do Core.

| Env | Padrão (Compose) | Uso |
| --- | ------- | ------- |
| `KAFKA_BOOTSTRAP` | `kafka:9092` nos containers; `localhost:9092` do host | Broker |
| `LEDGER_DATOMIC_URI` | `datomic:dev://datomic:4334/ledger?password=datomic` | Compartilhado com o Core |
| `OUTBOX_POLL_MS` | `500` | Intervalo de poll entre ciclos de drain |

Smoke single-JVM (memory store + Kafka real; Core não necessário):

```bash
make compose-up
./scripts/smoke-outbox.sh
```

### 4. Modos do Simulator

```bash
make run-sim
# ou: MODE=expire make run-sim
# ou: MODE=statement-close make run-sim
# ou: MODE=load-slo make run-sim
```

| Variável | Padrão | Uso |
| -------- | ------ | --- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Broker |
| `LEDGER_CORE_GRPC_URL` | `localhost:50052` | Seed / gRPC do Core |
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

### 5. Gateway (API pública)

Superfície pública com JWT. **Sem** `/v1/seed` ou `/v1/apply-*` públicos. Escritas síncronas: pagamentos + disputas. Fechamento de fatura **não** é rota pública (só assíncrono).

O Gateway roda em Docker com `make compose-up` e escuta em `localhost:8080`.

| Env | Padrão | Uso |
| --- | ------ | --- |
| `GATEWAY_JWT_SECRET` | *(obrigatório)* | Segredo HS256 (deve bater com o script de mint) |
| `GATEWAY_PORT` | `8080` | Porta |
| `GATEWAY_RATE_PER_MIN` | `120` | Rate limit por `sub` do JWT |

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
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8080/v1/cards -H "Authorization: Bearer $TOKEN"
# /v1/me exige JWT sub = customer_id do seed (sim-a1 após run-sim, c1 após smoke-core)
curl -s http://localhost:8080/v1/me -H "Authorization: Bearer $TOKEN"
```

### 6. Faturas, pagamentos e disputas

**Fechar fatura** (assíncrono):

```bash
make compose-up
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

### 7. Telemetria e carga

A telemetria inicia com `make compose-up` — sem passo separado de bring-up. Core e Outbox sobem com o Java agent OpenTelemetry (v2.9.0) embutido na imagem ledger; o Compose define `JAVA_TOOL_OPTIONS` para anexá-lo. O Gateway pré-carrega `tracing.js` e exporta OTLP do container.

O Compose também define `OTEL_INSTRUMENTATION_GRPC_ENABLED=false` no Core e Outbox — a auto-instrumentação gRPC do agent quebra o servidor gRPC do Core (`GrpcSingletons` NoClassDefFoundError). `OTEL_JAVA_GLOBAL_AUTOCONFIGURE_ENABLED=true` faz os spans de `ledger.telemetry` exportarem via `GlobalOpenTelemetry` junto com o agent.

Gere carga a partir do host:

```bash
make compose-up
./scripts/run-load-slo.sh   # ou MODE=load-slo make run-sim
```

Depois abra Jaeger (<http://localhost:16686>) e Prometheus (<http://localhost:9090>).

**Cuidado:** `make compose-down` roda `docker compose down -v` e derruba o projeto compose **inteiro** (incluindo volumes Datomic).

Controles de carga:

| Variável | Padrão | Uso |
| -------- | ------ | --- |
| `ACCOUNTS` | `100` | Contas para seed |
| `EVENTS_PER_ACCOUNT` | `5` | bursts auth→clear→settle por conta |
| `AMOUNT` | `100` | Unidades menores |

Exemplo mais pesado: `ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh`

#### SLOs de demo (alvos locais honestos)

Não é SLA de banco de produção. Os números abaixo valem só no `MODE=load-slo` local com OTel Docker-only (**Medido** 2026-08-12).

Escada em ~4 vCPU / 8 GiB de memória Docker; cada passo + 40 leituras no Gateway. Run mais pesada: **5000×100** (500k eventos). Pico de mem da sessão **~6,7 GiB (~84%)** em 5000×100; runs `1000×N` anteriores amostraram menos após restart frio / GC.

| Carga | Eventos | Pico RAM (soma containers) |
| ----- | ------- | -------------------------- |
| 100×10 | 1,0k | ~3,7 GiB (~48%) |
| 150×8 | 1,2k | ~4,0 GiB (~51%) |
| 200×8 | 1,6k | ~4,1 GiB (~53%) |
| 250×8 | 2,0k | ~4,5 GiB (~57%) |
| 300×8 | 2,4k | ~4,8 GiB (~60%) |
| 350×8 | 2,8k | ~4,9 GiB (~61%) |
| 400×8 | 3,2k | ~5,1 GiB (~63%) |
| 450×8 | 3,6k | ~5,1 GiB (~64%) |
| 500×8 | 4,0k | ~5,3 GiB (~66%) |
| 550×8 | 4,4k | ~5,4 GiB (~68%) |
| 1000×10 | 10k | ~4,3 GiB (~53%) — restart frio da stack antes da run |
| 1000×50 | 50k | ~4,9 GiB (~61%) — publish OK; Core ainda drenando no scrape |
| **5000×100** | **500k** | **~6,7 GiB (~84%)** — exit 0; sem OOM; **arriscado** em 8 GiB |

| SLO | Alvo | Medido | Sinal |
| --- | ---- | ------ | ----- |
| Disponibilidade do Gateway (não-5xx) | ≥ 99% na janela de demo | **100%** (40/40 → 200 em cada passo) | `ledger_gateway_requests_total` |
| Latência de read | &lt; 300 ms sem carga; documentar sob carga | **~4–20 ms média** na escada; **5000×100 ~7 ms** `[5m]`; **não confiar no p95 PromQL** (buckets OTel padrão começam em `le=5` s → artefato ~4,75 s) | `ledger_gateway_request_duration_seconds` |
| Latência apply auth | Documentar baseline + sob carga | **~3–8 ms média** na escada (5000×100 auth **~8 ms** `[5m]`; janelas esparsas podem disparar) | `ledger_core_apply_duration_seconds` |
| Consumer lag | &lt; 30 s no cenário nomeado | **0** (gauge MVP) — ver nota; publishes grandes podem terminar antes do Core drenar o Kafka | `ledger_consumer_lag` / tooling Kafka |
| Double-apply não idempotente | 0 | Coberto por testes unitários (`make test`) | Replay do mesmo `eventId` → mesmo outcome |

**Recurso (nessa máquina):** compose idle ~3,2 GiB. Pico da sessão **~6,7 GiB (~84%)** em 5000×100 (core ~1,7 GiB, outbox ~1,5 GiB, datomic ~1,4 GiB). Passar de ~75% de 8 GiB sem caps de heap é **arriscado**; não escalar contas em 8 GiB. Amostras de RAM não são estritamente comparáveis entre restarts.

**Gauge de consumer lag (MVP):** o consumer in-process zera `ledger_consumer_lag` a cada `process-record` bem-sucedido — proxy de saúde, não lag real de offset Kafka. Para lag de verdade sob carga, use tooling de consumer-group ou métricas Kafka do Java agent.

**Nota p95:** histogramas da app usam buckets explícitos de **1 ms a 5 s** (`ledger.telemetry.duration-buckets` / gateway `duration-histogram-buckets.ts`). Depois de `docker compose up -d --build core gateway`, `histogram_quantile(0.95, …)` em `ledger_*_duration_seconds` faz sentido. Séries antigas com buckets grosseiros podem persistir até rotação de scrape; prefira janelas `[5m]` após rebuild. Cardinalidade alta de labels ainda pode distorcer agregados.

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
- **Escala horizontal** — mais partições Kafka e instâncias de Core keyed por `hash(accountId)`; cada partição dona de um conjunto disjunto de contas.
- **`N` local** (ex.: 1k–10k via `MODE=load-slo`) valida **corretude e formato de latência**, não capacidade. Throughput em 150M vem de contagem de partições + frota — não de um Datomic single-node maior no notebook.

---

## Caminho sugerido para aprender

Resumo em 6 passos — para o roteiro completo (HTTP vs gRPC, ajuste de carga, comandos terminal a terminal e critérios de sucesso), veja o **[Guia de aprendizado](docs/learning-guide.pt-BR.md)**.

1. `make test` — domínio + serviços sem infra  
2. `make compose-up` + `./scripts/smoke-core.sh` — Core gRPC a partir do host  
3. Ciclo completo: `make compose-up` + `make run-sim`  
4. Leituras no Gateway: mint JWT + curl `/v1/account`, `/v1/cards`  
5. Faturas / pagamentos / disputas: script de statement-close + curls no Gateway  
6. Telemetria + carga: `make compose-up` + `./scripts/run-load-slo.sh` + Jaeger/Prometheus  

## Layout do projeto (visão geral)

Cada módulo Clojure em `libs/`, `apps/ledger` e `tools/` tem seu próprio `deps.edn`; o `deps.edn` da raiz é um agregador fino. `apps/gateway` é um projeto Node/NestJS independente, com seu próprio `package.json`.

```text
libs/
  ledger-domain/     # Decisões puras + projeções (sem IO)
  ledger-store/      # FactStore (memory + Datomic)
  ledger-telemetry/  # Helpers OTel (folha — sem dependência de domain/store)
apps/
  ledger/            # Core (gRPC + consumer Kafka in-process)
  gateway/           # Gateway NestJS (TypeScript, cliente gRPC do Core)
tools/
  simulator/         # Publisher demo (ferramenta de dev, não app deployável)
proto/ledger/v1/   # Contrato LedgerCore (compartilhado entre módulos)
docs/              # Guias (aprendizado, HTTP vs gRPC, carga)
scripts/           # smoke, mint JWT, statement-close, load
otel/              # Configs Collector + Prometheus
docker-compose.yml
```
