# Guia de aprendizado — Issuer Ledger

[English](learning-guide.md) · **Português**

Este guia complementa o [README principal](../README.pt-BR.md) com explicações passo a passo: quando usar HTTP vs gRPC, como ajustar carga de testes e um roteiro detalhado para explorar o projeto do zero.

> **Escopo:** isto é uma **demo de portfólio**, não um emissor pronto para produção. O roteiro serve para aprender o domínio e o stack no laptop — não para implantar um banco. Ver [README → Escopo](../README.pt-BR.md#escopo-demo--portfólio-não-pronto-para-produção).

Cada passo prova **uma coisa só**. Só avance quando o passo anterior “passar no olho”.

---

## HTTP vs gRPC — o que roda de verdade?

**Resumo:** o Core expõe **gRPC** em `:50052`. **Gateway → Core** e **ferramentas → Core** (`scripts/core-grpc.mjs`, seed do Simulator) usam gRPC. O consumer Kafka roda **in-process** na JVM do Core e chama `ledger.core.service` diretamente — sem processo Worker separado, sem HTTP-para-si-mesmo. Cliente/Ops → Gateway continua **HTTP REST + JWT**.

### O que roda hoje

| Caminho | Protocolo | Por quê |
| -------- | --------- | ------- |
| Cliente/Ops → **Gateway** (`:8080`) | **HTTP REST + JWT** | API de demo (leituras, pagamentos, disputas) |
| **Gateway** → **Core** (`:50052`) | **gRPC** | NestJS `ClientGrpc` + stubs `ts-proto` |
| **Simulator** / scripts → **Core** (seed) | **gRPC** | `LEDGER_CORE_GRPC_URL` / `scripts/core-grpc.mjs` |
| Simulator → **Kafka** | mensagens Kafka (JSON) | auth / clear / settle / expire / statement-close |
| **Kafka** → **Core** (ciclo assíncrono) | **chamada fn in-process** | Thread consumer na mesma JVM chama `ledger.core.service` |

Ao subir o Core você verá *"Ledger Core gRPC on 0.0.0.0:50052"* e *"Kafka consumer started in-process (requires broker at KAFKA_BOOTSTRAP)"*. Suba a stack com `make compose-up`; clientes no host usam `localhost:50052`, `localhost:9092` e `localhost:8080`.


### Onde entra gRPC?

1. **Contrato canônico:** `proto/ledger/v1/core.proto` define `service LedgerCore { rpc Seed… rpc ApplyAuth… }`.
2. **Transporte em runtime:** o Core serve gRPC real em `LEDGER_CORE_GRPC_PORT` (padrão `50052`). Gateway, seed do Simulator, scripts de smoke e e2e usam isso.
3. **Codegen:** `./scripts/gen-proto.sh` (Java) e `apps/gateway` `npm run gen-proto` (TypeScript) geram stubs do mesmo proto.

**Na prática do portfólio:** eventos assíncronos de rede de cartão vão Kafka → consumer in-process do Core; leituras/escritas síncronas vão Gateway HTTP → Core gRPC; seed/smoke usam `node scripts/core-grpc.mjs`.

### Regra mental

```text
Rede de cartão (auth/clear/settle)  →  Kafka  →  consumer in-process do Core  →  ledger.core.service
Cliente/ops (saldo, fatura)          →  Gateway HTTP JWT  →  Core gRPC
Ferramentas / seed                   →  Core gRPC (core-grpc.mjs)
```

O HTTP JSON do Core na porta `50051` foi removido no Plan 09. Não há `run-worker` separado.

### Outbox (tópicos de outcome)

Applies mutantes bem-sucedidos (exceto seed) enfileiram uma linha de outbox na mesma transação do store. O container Outbox (iniciado com `make compose-up`) faz poll das linhas pendentes e publica JSON nos tópicos de outcome (`ledger.auth.outcome`, `ledger.clear.outcome`, … — ver [README §3](../README.pt-BR.md#3-outbox-tópicos-de-outcome)).

| Env | Padrão (Compose) | Uso |
| --- | ------- | ------- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` do host | Broker |
| `LEDGER_DATOMIC_URI` | `datomic:dev://datomic:4334/ledger?password=datomic` | Compartilhado com o Core |
| `OUTBOX_POLL_MS` | `500` | Intervalo de poll |

**Smoke:** `./scripts/smoke-outbox.sh` após `make compose-up` — single JVM (memory store + Kafka real); Core não necessário.

---

## Como customizar a carga (mais ou menos agressiva)

Existem dois perfis principais: demo leve (`MODE=full`) e carga nomeada para SLO (`MODE=load-slo` / `./scripts/run-load-slo.sh`).

### A) Demo simples (`make run-sim`)

Uma conta (`a1` / `card-1`). Variáveis úteis:

| Variável | Padrão | Efeito |
| -------- | ------ | ------ |
| `COUNT` | `10` | Quantos ciclos auth (+ clear + settle no `full`) |
| `AMOUNT` | `100` | Valor por auth (unidades menores; ex.: `100` = R$ 1,00 em BRL) |
| `CLEAR_DELAY_MS` | `200` quando `MODE=full` | Pausa entre auth → clear → settle |
| `RATE_PER_SEC` | *(vazio = burst)* | Se definido, limita eventos por segundo |
| `MODE` | `full` | `auth-only` · `full` · `expire` · `statement-close` · `load-slo` |

Exemplos:

```bash
# Mais leve
COUNT=3 AMOUNT=50 make run-sim

# Mais agressivo na mesma conta
COUNT=50 RATE_PER_SEC=20 make run-sim

# Ciclo mais lento (útil para observar held → openBalance)
COUNT=5 CLEAR_DELAY_MS=1000 make run-sim
```

### B) Carga SLO (`./scripts/run-load-slo.sh` / `./scripts/measure-slo.sh`)

`run-load-slo.sh` fixa `MODE=load-slo` e usa defaults pensados para medir latência local (sanity: `100×5`). Para a **run nomeada de SLO**, use `measure-slo.sh` — faz seed via **gRPC in-process** ao Core, publica, espera o drain e grava `docs/slo-runs/YYYY-MM-DD.json`.

O publisher:

1. Faz **seed** de `ACCOUNTS` contas (`slo-a1`…`slo-aN`, cartões `card-1`…`card-N`) — gRPC ao Core, não Kafka.
2. Planeja `EVENTS_PER_ACCOUNT` ciclos por conta com `auth-at < clear-at < settle-at` virtual, ordena todos os eventos e publica em tópicos mistos (chave Kafka = `accountId`). Workers fazem seek em `auth-not-found` / `clear-not-found` retryáveis para não pular a partição.
3. Total de auths ≈ `ACCOUNTS × EVENTS_PER_ACCOUNT` (cada ciclo `full` gera mais mensagens Kafka além do auth).

- Retryable `:auth-not-found` / `:clear-not-found` **não** são persistidos; workers fazem seek e reaplicam.
- **Exceções** no apply fazem seek; **JSON poison** ainda pula após `LEDGER_WORKER_POISON_SEEKS` (padrão 20).
- Kafka `eventId` em branco em clear/settle/expire/statement **não** é commitado.

| Variável | Padrão | Uso |
| -------- | ------ | --- |
| `ACCOUNTS` | `100` | Contas seedadas no Core |
| `EVENTS_PER_ACCOUNT` | `5` | Ciclos auth/clear/settle por conta (timeline mista) |
| `AMOUNT` | `100` | Valor por auth |
| `LOAD_SLO_RNG_SEED` | unset | Long opcional; mesmo seed → mesma ordem de publish |
| `CLEAR_LAG_MIN` / `CLEAR_LAG_MAX` | `0.05` / `0.40` | Lag virtual após auth (sem unidade) |
| `SETTLE_LAG_MIN` / `SETTLE_LAG_MAX` | `0.05` / `0.40` | Lag virtual após clear |
| `LEDGER_WORKER_RETRY_BACKOFF_MS` | `50` | Sleep após seek no ingest |
| `SEED_PARALLELISM` | `8` | Seeds gRPC concorrentes em `load-slo` |
| `RATE_PER_SEC` | opcional | Throttle entre eventos |
| `CURRENCY` | `BRL` | Moeda |

- `load-slo`: `LOG_EVERY` (padrão 1000); `CLEAR_LAG_MIN` pode ser `0`.

**Fórmula mental:** volume ≈ `contas × eventos`.

- Padrão: `100 × 5 = 500` auths.
- Exemplo pesado do README: `1000 × 5 = 5000` auths.
- **Carga nomeada de SLO:** `10000 × 50` (~1,5M mensagens Kafka) — pesada; comece com os defaults antes de subir.
- Faixa honesta no notebook: ~1k–10k contas (valida corretude e *shape* de latência, não capacidade de produção). Este caminho de carga é **medição de demo**, não teste de prontidão para prod.

```bash
# Leve (sanity check)
ACCOUNTS=10 EVENTS_PER_ACCOUNT=2 ./scripts/run-load-slo.sh

# Padrão
./scripts/run-load-slo.sh

# Medição nomeada de SLO (após compose-up)
ACCOUNTS=10000 EVENTS_PER_ACCOUNT=50 ./scripts/measure-slo.sh

# Publish pesado apenas
ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh

# Pesado mas com throttle (não esmaga a máquina)
ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 RATE_PER_SEC=50 ./scripts/run-load-slo.sh

# Estica o lifecycle (útil com Jaeger)
ACCOUNTS=50 EVENTS_PER_ACCOUNT=3 CLEAR_DELAY_MS=100 ./scripts/run-load-slo.sh
```

O `credit-limit` no `load-slo` sobe automaticamente quando necessário: `max(3000, events_per_account × amount)` — evita `declined` por limite no meio da carga.

**Pré-requisito:** `make compose-up` (Kafka em `localhost:9092`, Core em `localhost:50052`). Sem Core, mensagens acumulam no Kafka e eventos não são aplicados.

---

## Roteiro passo a passo

### Caminho de runtime

| Caminho | Comando | O que roda |
| ---- | ------- | --------- |
| **Stack Docker + clientes no host** | `make compose-up` | Kafka + Datomic + Core + Outbox + Gateway + Collector + Jaeger + Prometheus; o host roda `make run-sim`, scripts de smoke e curl |

Clientes no host conectam nas portas publicadas: `localhost:8080` (Gateway), `localhost:50052` (Core gRPC), `localhost:9092` (Kafka).

---

### Passo 0 — Máquina ok

Confirme que as ferramentas existem:

```bash
java -version    # JDK 21+
clojure -version
docker --version
make --version
```

Se faltar Clojure, instale pela [guia oficial](https://clojure.org/guides/install_clojure). Sem isso, nada sobe.

---

### Passo 1 — Domínio sem infra (`make test`)

**O que é:** testes unitários do “cérebro” do ledger — auth, clear, settle, expire, projeções, idempotência. **Sem** Kafka, **sem** Core rodando.

```bash
cd /caminho/para/ledger
make test
```

**Sucesso:** suite verde.

**O que você aprende:** as fórmulas `held` / `openBalance` / `available` e a regra “mesmo `eventId` → mesmo outcome”.

**Se falhar:** pare aqui. Não é problema de Docker — é lógica de domínio ou ambiente Clojure.

---

### Passo 2 — Core gRPC a partir do host

**Objetivo:** Core rodando no Docker; você dirige escritas com `scripts/core-grpc.mjs` a partir do host.

```bash
make compose-up
```

Espere logs do container Core indicando gRPC em `:50052`.

**Smoke automatizado:**

```bash
./scripts/smoke-core.sh
```

**Ou manual:**

```bash
# 1) Criar cliente/conta/cartão
node scripts/core-grpc.mjs seed --json \
  '{"customer_id":"c1","account_id":"a1","billing_day":5,"cards":[{"card_id":"card-1","credit_limit":3000,"last4":"4242","token":"t"}]}'

# 2) Autorizar R$ 15,00 (1500 unidades menores)
node scripts/core-grpc.mjs apply-auth --json \
  '{"event_id":"e1","account_id":"a1","card_id":"card-1","amount":1500,"currency":"BRL","merchant_name":"Shop","auth_id":"e1"}'
```

**Sucesso:** resposta com `outcome` tipo `authorized`.

**Experimento extra:** repita o **mesmo** `event_id` — deve devolver o mesmo resultado (idempotência).

**O que você aprende:** Core = único escritor; porta `50052` = gRPC; JSON snake_case alinhado ao proto.

---

### Passo 3 — Kafka + Core + ciclo de cartão

Agora a “rede” manda eventos; o consumer in-process do Core aplica via `ledger.core.service`.

```bash
make compose-up
make run-sim
```

**O que o sim faz (`MODE=full` padrão):** seed no Core via gRPC → publica auth no Kafka → (delay) clear → settle, ~10 vezes na conta demo.

**Olhe os logs do Core:** linhas `ApplyAuth ok … outcome=authorized` (depois pode aparecer `declined` se `held` passar do limite).

**O que você aprende:**

```text
Simulator → tópicos Kafka → consumer in-process do Core → ledger.core.service → fatos + projeções
```

O Gateway **não** entra ainda. Auth/clear/settle **não** são rotas públicas.

**Encerrar infra depois:**

```bash
make compose-down
```

---

### Passo 4 — Gateway (o que o “cliente” vê)

O Core (e dados seedados) precisam existir. Com `make compose-up`, o Gateway já está em `:8080`.

```bash
# Seed via sim ou smoke-core antes, depois:
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub c1 --account-id a1 --roles customer)

curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8080/v1/cards -H "Authorization: Bearer $TOKEN"
# /v1/me exige JWT sub = customer_id do seed (sim-a1 após run-sim, c1 após smoke-core)
```

- Campos monetários no JSON do Gateway são números. JWT demo `exp` = 24h (`npm run mint-jwt`).

**Experimentos úteis:**

- Sem header `Authorization` → **401**
- Token de `customer` pedindo outra `account_id` na query → **403**
- Token `ops`:

```bash
OPS_TOKEN=$(cd apps/gateway && npm run mint-jwt --silent -- --sub ops-1 --account-id a1 --roles ops)
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $OPS_TOKEN"
```

**O que você aprende:** Gateway = superfície JWT para cliente/ops; **não** expõe `/v1/seed` nem `/v1/apply-*`.

---

### Passo 5 — Fatura, pagamento e disputa

Precisa existir **clear real** (saldo aberto). Melhor caminho: completar o Passo 3 com `MODE=full`, ou smoke + apply manual no Core.

**Fechar fatura (assíncrono — Kafka → consumer in-process do Core):**

```bash
# Stack rodando (make compose-up)
MODE=statement-close SKIP_SEED=true ./scripts/publish-statement-close.sh
```

Use `SKIP_SEED=true` se a conta já tem saldo — seed de um `account-id` existente falha com gRPC `ALREADY_EXISTS`. Repetir `load-slo` / `measure-slo` em volume Datomic persistente exige `make compose-down` (volumes) ou novos account ids.

**Pagamento e disputa (síncrono no Gateway):**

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
  -d '{"card_id":"card-1","clear_id":"SEU_CLEAR_ID"}'

curl -s -X POST "http://localhost:8080/v1/disputes/{dispute_id}/review?account_id=a1" \
  -H "Authorization: Bearer $OPS_TOKEN" \
  -H "Idempotency-Key: dispute-review-1"

curl -s http://localhost:8080/v1/statements -H "Authorization: Bearer $CUSTOMER_TOKEN"
curl -s http://localhost:8080/v1/disputes -H "Authorization: Bearer $CUSTOMER_TOKEN"
```

Substitua `SEU_CLEAR_ID` por um ID de clear válido (obtido após um ciclo `full` ou listagem de transações).

**Fluxo de disputa:** open → review (ops) → accept | reject. Crédito no ledger **só no accept**. Rotas mutáveis síncronas exigem header `Idempotency-Key`.

**O que você aprende:**

- Fechamento de fatura = caminho **assíncrono** (Kafka)
- Pagamento/disputa = caminho **síncrono** (Gateway HTTP)
- Idempotência na borda da API de demo

---

### Passo 6 — Telemetria + carga

**Objetivo:** ver traces e métricas sob carga **demo** nomeada — não fingir 150M de clientes num laptop, e não um programa de SLO de produção.

A telemetria já está rodando após `make compose-up`. Comece com a run de sanity nos defaults, depois use o script de medição nomeada:

```bash
make compose-up

# Sanity (padrão 100×5)
./scripts/run-load-slo.sh

# Medição nomeada de SLO (pesada: 10k×50 — só após sanity ok)
ACCOUNTS=10000 EVENTS_PER_ACCOUNT=50 ./scripts/measure-slo.sh
```

O seed acontece via **gRPC in-process** ao Core; Kafka carrega auth/clear/settle após o seed. O ingest local usa **4 partições / 4 workers in-process** keyed por `accountId`.

- **Não espere** que `10k×50` passe todos os SLOs no notebook — veja o README para resultados históricos da run nomeada.
- `measure-slo`: Prometheus NaN no scrape → **MISS**, salvo `SLO_ALLOW_SIM_FALLBACK=1` (só seed p95; usa JSON do simulador).
- Defina `SLO_HOST`, `SLO_DOCKER_VCPU`, `SLO_DOCKER_RAM_GIB` para gravar metadados de envelope em `docs/slo-runs/*.json`.

**UIs:**

| Ferramenta | URL |
| ---------- | --- |
| Jaeger | <http://localhost:16686> |
| Prometheus | <http://localhost:9090> |

Procure os serviços `ledger-core`, `ledger-gateway` e, idealmente, `ledger-outbox` após o drain.

Consulte os exemplos PromQL no [README principal](../README.pt-BR.md#7-telemetria-e-carga) (`ledger_core_apply_duration_seconds`, `ledger_gateway_requests_total`, etc.).

**Cuidado:** `make compose-down` derruba o projeto compose **inteiro** (incluindo volumes Datomic e Kafka). Logs do Kafka usam o volume `kafka-data` (`log.dirs=/var/lib/kafka/data`, retention 12h). Uma run de 1M ciclos cresce o H2 do Datomic (~22 GiB) no disco da VM Docker (~32 GiB).

**O que você aprende:** SLOs locais honestos de demo; a história de 150M é um **exercício** de partição por `accountId`, não uma reivindicação de que este stack está pronto para produção.

---

## Mapa mental (resumo)

```text
1. make test           → cérebro puro do domínio
2. compose-up + smoke  → escritor gRPC, idempotência
3. compose-up + sim    → rede de cartão assíncrona (consumer in-process)
4. Gateway + JWT       → API de demo leitura/escrita síncrona
5. statement/pay/disp  → assíncrono vs síncrono no mesmo Core
6. otel + measure-slo → observar sob N contas locais
```

**gRPC:** leia `proto/ledger/v1/core.proto` e rode `gen-proto.sh` depois que o roteiro estiver sólido — é o protocolo de fio para Gateway, ferramentas e seed do Simulator; o ciclo Kafka usa chamadas diretas ao service dentro do Core.

---

[← Voltar ao README principal](../README.pt-BR.md)
