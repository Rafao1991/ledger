# Issuer Ledger

[English](README.md) · **Português** · [Guia de aprendizado (detalhado)](docs/learning-guide.pt-BR.md)

**Demo de portfólio** de um **ledger de banco emissor de cartão de crédito** — não é um sistema pronto para produção. Authorize → clear → settle (ou expire), faturas, pagamentos, disputas e uma API JWT de leitura/escrita, com caminhos assíncronos no Kafka, Core como único escritor e export OpenTelemetry para Jaeger + Prometheus. Feito para rodar no laptop e mostrar como o domínio *pensa*, não para receber dinheiro real nem clientes reais.

## Por que este projeto existe

Este projeto nasceu enquanto eu me preparava para um **processo seletivo do Nubank**. Nesse caminho descobri que o stack do Nubank gira em torno de **Clojure + Datomic** — isso me motivou a estudar os dois a fundo. Decidi então colocar no **portfólio / aprendizado** um **ledger de cartão de crédito (emissor)** inspirado nesse universo (apply orientado a eventos, fatos imutáveis, corretude sob retentativa), sem pretender ser um clone interno do Nubank e **sem** pretender entregar um banco.

Bancos emissores de cartão precisam de um ledger **correto** sob concorrência, retentativas e escala. Este repositório deixa esses cuidados **visíveis** num stack que cabe no laptop. A barra é **corretude de domínio que dá para inspecionar**, não endurecimento de produção.

1. **Corretude primeiro** — fórmulas de saldo, apply idempotente por `eventId`, serialização por conta (sem “gastar duas vezes” no replay).
2. **Demo no formato de emissor** — eventos de rede assíncronos no Kafka; API síncrona de cliente/ops no Gateway; Core como único escritor no fact store.
3. **Demo observável** — traces e métricas sob uma carga local nomeada (sem fingir “150M de clientes numa máquina só”).

## Escopo: demo / portfólio, não pronto para produção

**Objetivo:** mostrar ideias de ledger de emissor (fórmulas, apply idempotente, serialização por conta, async vs sync, observabilidade local) num stack que você sobe com `make compose-up` no laptop.

**Não é o objetivo:** um banco pronto para produção, um clone do Nubank, uma reivindicação de capacidade, nem algo em que se colocaria dinheiro real ou clientes reais.

Este repositório é uma demo de propósito:

- Uma JVM de Core, Docker Compose, storage Datomic **dev** (`datomic:dev://datomic:4334/ledger`), JWTs HS256 com `dev-secret`
- Valores são inteiros em unidades menores (ex.: `100` = R$ 1,00 se a moeda for BRL)
- Números de carga são medições de **envelope local** (run nomeada no notebook), não SLAs nem capacidade de frota
- A história de ~150M de clientes mais abaixo é um **exercício de design de partição**, não algo que este stack executa
- Fora de escopo de propósito: HA, transactor em cluster, TLS, rotação de segredos, PCI, multi-região, runbooks de ops, auth de produção

Trate como peça de portfólio / aprendizado. Se uma seção parecer “de banco”, leia como **formato do problema**, não como promessa de produção.

## O que faz (em um parágrafo)

Nesta **demo**, você faz seed de cliente/conta/cartão com limite. O **Simulator** (ou scripts) faz seed via gRPC e publica eventos de ciclo de vida no **Kafka**. O **Core** (JVM única) serve gRPC e roda um consumer Kafka in-process que chama `ledger.core.service` diretamente, gravando fatos e atualizando projeções (`held`, `openBalance`, `available`). O **Gateway** expõe HTTP autenticado para leituras (conta, cartões, transações, faturas, disputas) e algumas escritas síncronas (pagamentos, fluxo de disputa). O **fechamento de fatura** continua assíncrono (Kafka → consumer in-process no Core). Com `make compose-up`, Core, Outbox e Gateway exportam OTLP para um Collector → Jaeger + Prometheus.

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
| **Gateway** | API JWT de demo (leituras + pagamentos/disputas). Sem rotas de auth/clear/settle/close | `8080` |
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

- Retryable `:auth-not-found` / `:clear-not-found` **não** são persistidos; workers fazem seek e reaplicam.
- **Exceções** no apply fazem seek; **JSON poison** ainda pula após `LEDGER_WORKER_POISON_SEEKS` (padrão 20).
- Kafka `eventId` em branco em clear/settle/expire/statement **não** é commitado.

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
`MODE=statement-close`: publica fechamento (prefira `SKIP_SEED=true` se já houver saldos — seed de um `account-id` existente falha com gRPC `ALREADY_EXISTS`). Repetir `load-slo` / `measure-slo` em volume Datomic persistente exige `make compose-down` (volumes) ou novos account ids.

### 5. Gateway (API de demo)

Superfície JWT de demo — não é API de produção. **Sem** `/v1/seed` ou `/v1/apply-*`. Escritas síncronas: pagamentos + disputas. Fechamento de fatura **não** é rota pública (só assíncrono).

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

- Campos monetários no JSON do Gateway são números. JWT demo `exp` = 24h (`npm run mint-jwt`).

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

**Cuidado:** `make compose-down` roda `docker compose down -v` e derruba o projeto compose **inteiro** (incluindo volumes Datomic e Kafka). Logs do Kafka ficam em `kafka-data` (`log.dirs=/var/lib/kafka/data`, retention 12h) para um burst grande de `load-slo` não encher o `/tmp` do container. Uma run de 1M ciclos ainda cresce o H2 do Datomic (`datomic.mv.db` ~22 GiB) no disco da VM Docker (~32 GiB) — esse store, não o Kafka, é o limite de disco.

Controles de carga:

| Variável | Padrão | Uso |
| -------- | ------ | --- |
| `ACCOUNTS` | `100` | Contas para seed |
| `EVENTS_PER_ACCOUNT` | `5` | ciclos auth/clear/settle por conta (timeline mista) |
| `AMOUNT` | `100` | Unidades menores |
| `LOAD_SLO_RNG_SEED` | unset | Opcional long; mesma seed → mesma ordem de publish |
| `CLEAR_LAG_MIN` / `CLEAR_LAG_MAX` | `0.05` / `0.40` | Lag virtual após auth (adimensional) |
| `SETTLE_LAG_MIN` / `SETTLE_LAG_MAX` | `0.05` / `0.40` | Lag virtual após clear |
| `LEDGER_WORKER_RETRY_BACKOFF_MS` | `50` | Sleep após seek no ingest |
| `SEED_PARALLELISM` | `8` | Seeds gRPC concorrentes em `load-slo` |

- `load-slo`: `LOG_EVERY` (padrão 1000); `CLEAR_LAG_MIN` pode ser `0`.

Exemplo mais pesado: `ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh`

#### SLOs de demo (alvos locais honestos — não pronto para produção)

São **alvos de aprendizado no laptop**, não um programa de SLO/SLA de produção e não uma reivindicação de que o stack está pronto para prod. Os números valem só no `MODE=load-slo` local neste envelope com OTel Docker-only.

**Envelope:** MacBook Pro M4 (24 GiB host); Docker Desktop **4 vCPU / 16 GiB**.
**Carga nomeada:** `ACCOUNTS=10000 EVENTS_PER_ACCOUNT=50` (~1,5M mensagens Kafka: auth+clear+settle).
**Reproduzir:** `make compose-up` e depois `ACCOUNTS=10000 EVENTS_PER_ACCOUNT=50 ./scripts/measure-slo.sh`

- **Não espere** que `10k×50` passe todos os SLOs no notebook — a tabela abaixo é uma run **histórica**, não garantia.
- `measure-slo`: Prometheus NaN no scrape → **MISS**, salvo `SLO_ALLOW_SIM_FALLBACK=1` (só seed p95; usa JSON do simulador).
- Metadados de envelope em `docs/slo-runs/*.json` vêm de `SLO_HOST`, `SLO_DOCKER_VCPU`, `SLO_DOCKER_RAM_GIB` (opcionais).

Sanity (não é a run de SLO): `./scripts/run-load-slo.sh` ainda usa padrão `100×5`.

| Termo | Significado aqui |
| ----- | ---------------- |
| SLI | Sinal (p95, razão não-5xx, offset lag, sucesso do seed) |
| SLO | Alvo interno para este envelope |
| SLA | Contrato. **Nenhum.** |

Contexto de mercado (não reivindicado): conversas de emissor/processadora costumam citar auth p99 ~150–250 ms e ~99,9% de disponibilidade mensal em frota — não um transactor Datomic.

| SLI | Sinal |
| --- | ----- |
| Sucesso do seed / p50 p95 p99 / contas/s | `ledger_core_seed_duration_seconds` + JSON do simulator |
| Apply auth / clear / settle p50 p95 p99 | `ledger_core_apply_duration_seconds{command=…}` |
| Processo do worker p50 p95 p99 | `ledger_worker_process_duration_seconds` |
| Offset lag (soma) | `ledger_consumer_lag` (end − committed, labels topic+partition) |
| Outbox p95 | `ledger_outbox_publish_duration_seconds` |
| Disponibilidade do Gateway + read p95 | `ledger_gateway_requests_total`, `ledger_gateway_request_duration_seconds` |
| Replay idempotente | `make test` |

| SLO | Alvo | Medido |
| --- | ---- | ------ |
| Sucesso do seed | 100% das 10k | **pass** 10000/10000 |
| Seed p95 (Core) | &lt; 200 ms | **miss** (Prom `[5m]` NaN no scrape; seed já tinha acabado ~30 min antes). Simulator p95 11,7 ms <!-- histograma de seed do Core é o SLI; célula SLO da run nomeada pode usar simulator p95 quando a janela `[5m]` do scrape está vazia --> |
| Disponibilidade do Gateway (janela de observação) | ≥ 99,5% | **pass** 100% (245/245) |
| Gateway read p95 sob carga | &lt; 300 ms | **miss** (~1038 ms) |
| Apply auth p95 durante drain | &lt; 100 ms | **pass** ~18,7 ms |
| Offset lag | 0 antes de 30 min após publish | **miss** (`lag_sum` 834399 aos 30 min) |
| Erros inesperados de apply | 0 | **pass** (Core ficou de pé; sem OOM) |
| Double-apply não idempotente | 0 | `make test` |

Run nomeada `2026-08-13` em 16 GiB (`docs/slo-runs/2026-08-13.json`): parede de seed 56,6 s (176,8 contas/s; simulator p50/p95/p99 = 4,1 / 11,7 / 25,2 ms). Parede de publish 16,8 s (1,5M msgs). Worker process ~322/s no scrape. Pico RSS 13,1 GiB (baseline 2,6 GiB) contra o teto Docker de 16 GiB. Apply auth p50/p95/p99 ≈ 6,2 / 18,7 / 39,6 ms. Tentativa anterior em 12 GiB matou o Core por OOM: `docs/slo-runs/2026-08-13-12gib-oom.json`.

**Honestidade:** um transactor Datomic — 4 workers in-process ≠ 4× TPS e ≠ frota de Core. 10k contas ≠ 150M. Lag é lag de **offset**. No ingest, workers fazem seek no offset que falhou após reject retryável — senão o `poll` do Kafka pularia o resto da partição. Se um SLO falhar, a célula Medido diz **miss** e o número.

**p95:** buckets explícitos 1 ms–5 s. Após rebuild, `histogram_quantile` em `[5m]` é a janela a usar. Séries grosseiras antigas podem persistir até rotação de scrape.

Exemplos PromQL:

```promql
# Core seed p95
histogram_quantile(0.95, sum(rate(ledger_core_seed_duration_seconds_bucket[5m])) by (le))

# Core apply p95
histogram_quantile(0.95, sum(rate(ledger_core_apply_duration_seconds_bucket[5m])) by (le))

# Disponibilidade do Gateway (razão não-5xx)
sum(rate(ledger_gateway_requests_total{status!~"5.."}[5m])) / sum(rate(ledger_gateway_requests_total[5m]))

# Gateway read p95
histogram_quantile(0.95, sum(rate(ledger_gateway_request_duration_seconds_bucket[5m])) by (le))

# Worker process p95 por tópico
histogram_quantile(0.95, sum(rate(ledger_worker_process_duration_seconds_bucket[5m])) by (le, topic))

# Offset lag (soma em topic+partition)
sum(ledger_consumer_lag)
```

#### Exercício de escala (~150M clientes — não este stack)

Um laptop não hospeda 150M de contas, e **esta demo não tenta**. A seção é um **exercício de design** (como se pensaria o sharding), não um roadmap e não algo que o Compose implementa:

- **Shard key = `accountId`** — cartões pertencem à conta; writes do hot path serializam por conta.
- **O que esta demo roda** — 4 partições Kafka e 4 workers in-process; produce key `accountId` roteia via `hash(accountId)`.
- **O que uma frota real acrescentaria** (não implementado aqui) — mais partições Kafka e instâncias de Core keyed por `hash(accountId)`; cada partição dona de um conjunto disjunto de contas.
- **`N` local** (ex.: 1k–10k via `MODE=load-slo`) valida **corretude e formato de latência**, não capacidade. Throughput em 150M viria de contagem de partições + frota — não de um Datomic single-node maior no notebook.

---

## Caminho sugerido para aprender

Resumo em 6 passos — para o roteiro completo (HTTP vs gRPC, ajuste de carga, comandos terminal a terminal e critérios de sucesso), veja o **[Guia de aprendizado](docs/learning-guide.pt-BR.md)**.

1. `make test` — domínio + serviços sem infra  
2. `make compose-up` + `./scripts/smoke-core.sh` — Core gRPC a partir do host  
3. Ciclo completo: `make compose-up` + `make run-sim`  
4. Leituras no Gateway: mint JWT + curl `/v1/account`, `/v1/cards`  
5. Faturas / pagamentos / disputas: script de statement-close + curls no Gateway  
6. Telemetria + carga: `make compose-up` + `./scripts/measure-slo.sh` + Jaeger/Prometheus  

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
