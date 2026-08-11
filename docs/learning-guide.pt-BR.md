# Guia de aprendizado — Issuer Ledger

[English](learning-guide.md) · **Português**

Este guia complementa o [README principal](../README.pt-BR.md) com explicações passo a passo: quando usar HTTP vs gRPC, como ajustar carga de testes e um roteiro detalhado para explorar o projeto do zero.

Cada passo prova **uma coisa só**. Só avance quando o passo anterior “passar no olho”.

---

## HTTP vs gRPC — o que roda de verdade?

**Resumo:** hoje quase tudo é **HTTP**, com uma exceção: **Gateway → Core agora roda gRPC de verdade** (o Gateway NestJS é um `ClientGrpc` do `@nestjs/microservices`, gerado via `ts-proto`). Nos demais caminhos, gRPC é o **contrato canônico** no `.proto`, mas o transporte que sobe no laptop é HTTP JSON espelhando esse contrato.

### O que roda hoje

| Caminho | Protocolo | Por quê |
| -------- | --------- | ------- |
| Cliente/Ops → **Gateway** (`:8080`) | **HTTP REST + JWT** | API pública (leituras, pagamentos, disputas) |
| **Worker** → **Core** (`:50051`) | **HTTP JSON** | Worker consome Kafka e chama `apply-auth`, `apply-clear`, etc. |
| **Simulator** / scripts → **Core** (seed) | **HTTP JSON** | `POST /v1/seed` antes de publicar no Kafka |
| Simulator → **Kafka** | mensagens Kafka (JSON) | auth / clear / settle / expire / statement-close |
| Gateway → Core | **gRPC** | Gateway repassa leituras e escritas síncronas via stubs `ts-proto` gerados (`@nestjs/microservices` `ClientGrpc`) |

Ao subir o Core você verá algo como *“Ledger Core HTTP JSON on http://0.0.0.0:50051”*. O namespace `ledger.core.grpc-server` implementa **HTTP** que espelha o serviço `LedgerCore` definido em `proto/ledger/v1/core.proto` — o nome é legado do contrato, não do transporte atual.

### Onde entra gRPC?

1. **Contrato canônico:** `proto/ledger/v1/core.proto` define `service LedgerCore { rpc Seed… rpc ApplyAuth… }`.
2. **Codegen opcional:** `./scripts/gen-proto.sh` gera stubs Java em `target/generated` (requer `protoc` + `protoc-gen-grpc-java`).
3. **Fallback documentado:** enquanto os stubs gRPC não estiverem integrados ao runtime, o mesmo contrato aparece como HTTP JSON na porta `50051`, com corpos em **snake_case** alinhados ao proto.

**Na prática do portfólio:** você não “escolhe” gRPC no dia a dia. Usa HTTP. O proto documenta o shape; HTTP é o transporte atual.

### Regra mental

```text
Rede de cartão (auth/clear/settle)  →  Kafka (async)  →  Worker  →  Core HTTP
Cliente/ops (saldo, fatura, disputa) →  Gateway HTTP JWT  →  Core gRPC
gRPC                                 →  contrato canônico; fio real no Gateway → Core, espelho opcional nos demais
```

A porta `50051` é a porta “clássica” de gRPC em muitos sistemas, mas **neste repositório ela serve HTTP JSON**.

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

### B) Carga SLO (`./scripts/run-load-slo.sh`)

O script fixa `MODE=load-slo` e usa defaults pensados para medir latência local. O publisher:

1. Faz **seed** de `ACCOUNTS` contas (`slo-a1`…`slo-aN`, cartões `card-1`…`card-N`).
2. Por conta, publica `EVENTS_PER_ACCOUNT` bursts **auth → clear → settle**.
3. Total de auths ≈ `ACCOUNTS × EVENTS_PER_ACCOUNT` (cada ciclo `full` gera mais mensagens Kafka além do auth).

| Variável | Padrão | Uso |
| -------- | ------ | --- |
| `ACCOUNTS` | `100` | Contas seedadas no Core |
| `EVENTS_PER_ACCOUNT` | `5` | Ciclos auth→clear→settle por conta |
| `AMOUNT` | `100` | Valor por auth |
| `CLEAR_DELAY_MS` | `0` no script | Delay no ciclo (`0` = o mais apertado) |
| `RATE_PER_SEC` | opcional | Throttle entre eventos |
| `CURRENCY` | `BRL` | Moeda |

**Fórmula mental:** volume ≈ `contas × eventos`.

- Padrão: `100 × 5 = 500` auths.
- Exemplo pesado do README: `1000 × 5 = 5000` auths.
- Faixa honesta no notebook: ~1k–10k contas (valida corretude e *shape* de latência, não capacidade de produção).

```bash
# Leve (sanity check)
ACCOUNTS=10 EVENTS_PER_ACCOUNT=2 ./scripts/run-load-slo.sh

# Padrão
./scripts/run-load-slo.sh

# Pesado
ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh

# Pesado mas com throttle (não esmaga a máquina)
ACCOUNTS=1000 EVENTS_PER_ACCOUNT=5 RATE_PER_SEC=50 ./scripts/run-load-slo.sh

# Estica o lifecycle (útil com Jaeger)
ACCOUNTS=50 EVENTS_PER_ACCOUNT=3 CLEAR_DELAY_MS=100 ./scripts/run-load-slo.sh
```

O `credit-limit` no `load-slo` sobe automaticamente quando necessário: `max(3000, events_per_account × amount)` — evita `declined` por limite no meio da carga.

**Pré-requisito:** Kafka + Core + Worker rodando. Para medir SLOs, use também `compose-telemetry-up` e os targets `run-*-otel`. Sem Worker, mensagens acumulam no Kafka e o Core não aplica eventos.

---

## Roteiro passo a passo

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

### Passo 2 — Só o Core (HTTP na mão)

**Objetivo:** Core sozinho; você é o Worker manual com `curl`.

**Terminal 1:**

```bash
make run-core
```

Espere log indicando Core HTTP em `:50051`.

**Terminal 2 — smoke automatizado:**

```bash
./scripts/smoke-core.sh
```

**Ou manual:**

```bash
# 1) Criar cliente/conta/cartão
curl -X POST http://localhost:50051/v1/seed \
  -H 'Content-Type: application/json' \
  -d '{"customer_id":"c1","account_id":"a1","billing_day":5,"cards":[{"card_id":"card-1","credit_limit":3000,"last4":"4242","token":"t"}]}'

# 2) Autorizar R$ 15,00 (1500 unidades menores)
curl -X POST http://localhost:50051/v1/apply-auth \
  -H 'Content-Type: application/json' \
  -d '{"event_id":"e1","account_id":"a1","card_id":"card-1","amount":1500,"currency":"BRL","merchant_name":"Shop","auth_id":"e1"}'
```

**Sucesso:** resposta com `outcome` tipo `authorized`.

**Experimento extra:** repita o **mesmo** `event_id` — deve devolver o mesmo resultado (idempotência).

**O que você aprende:** Core = único escritor; porta `50051` = HTTP JSON; corpo em snake_case como o proto.

Ainda **não** precisa de Kafka.

---

### Passo 3 — Kafka + Worker + ciclo de cartão

Agora a “rede” manda eventos; o Worker traduz para chamadas HTTP ao Core.

**Ordem (importante):**

1. Infra Kafka  
2. Core  
3. Worker  
4. Simulator  

```bash
# Terminal 1
make compose-up

# Terminal 2
make run-core

# Terminal 3
make run-worker

# Terminal 4
make run-sim
```

**O que o sim faz (`MODE=full` padrão):** seed no Core → publica no Kafka auth → (delay) clear → settle, ~10 vezes na conta demo.

**Olhe os logs do Worker:** linhas `ApplyAuth ok … outcome=authorized` (depois pode aparecer `declined` se `held` passar do limite).

**O que você aprende:**

```text
Simulator → tópicos Kafka → Worker → HTTP Core → fatos + projeções
```

O Gateway **não** entra ainda. Auth/clear/settle **não** são rotas públicas.

**Encerrar infra depois:**

```bash
make compose-down
```

---

### Passo 4 — Gateway (o que o “cliente” vê)

O Core (e dados seedados) precisam existir. Worker/Kafka são opcionais se você só for **ler** o que já foi seedado no Passo 2 ou 3.

```bash
# Terminal 1 — Core (se não estiver rodando)
make run-core

# Terminal 2 — Gateway
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway

# Terminal 3 — token e leituras
export GATEWAY_JWT_SECRET=dev-secret
TOKEN=$(./scripts/mint-demo-jwt.sh)

curl -s http://localhost:8080/v1/me -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8080/v1/cards -H "Authorization: Bearer $TOKEN"
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $TOKEN"
```

**Experimentos úteis:**

- Sem header `Authorization` → **401**
- Token de `customer` pedindo outra `account_id` na query → **403**
- Token `ops`:

```bash
OPS_TOKEN=$(JWT_SUB=ops-1 JWT_ACCOUNT_ID=a1 JWT_ROLES=ops ./scripts/mint-demo-jwt.sh)
curl -s "http://localhost:8080/v1/account?account_id=a1" -H "Authorization: Bearer $OPS_TOKEN"
```

**O que você aprende:** Gateway = superfície JWT para cliente/ops; **não** expõe `/v1/seed` nem `/v1/apply-*`.

---

### Passo 5 — Fatura, pagamento e disputa

Precisa existir **clear real** (saldo aberto). Melhor caminho: completar o Passo 3 com `MODE=full`, ou smoke + apply manual no Core.

**Fechar fatura (assíncrono — Kafka → Worker → Core):**

```bash
# Core + Worker + Kafka ligados
MODE=statement-close SKIP_SEED=true ./scripts/publish-statement-close.sh
```

Use `SKIP_SEED=true` se a conta já tem saldo — reseeding zera as projeções.

**Pagamento e disputa (síncrono no Gateway):**

```bash
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway

CUSTOMER_TOKEN=$(./scripts/mint-demo-jwt.sh)
OPS_TOKEN=$(JWT_SUB=ops-1 JWT_ACCOUNT_ID=a1 JWT_ROLES=ops ./scripts/mint-demo-jwt.sh)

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
- Idempotência na borda da API pública

---

### Passo 6 — Telemetria + carga (opcional, mais pesado)

**Objetivo:** ver traces e métricas sob carga nomeada — não fingir 150M de clientes num laptop.

```bash
make compose-telemetry-up   # Kafka + Collector + Jaeger + Prometheus
make fetch-otel-agent

# Dois terminais com auto-instrumentação (OTel do Gateway está postergado para um plano futuro — NestJS ainda não tem essa integração)
make run-core-otel
make run-worker-otel
export GATEWAY_JWT_SECRET=dev-secret
make run-gateway

# Carga (comece leve)
ACCOUNTS=10 EVENTS_PER_ACCOUNT=2 ./scripts/run-load-slo.sh

# Depois suba gradualmente
ACCOUNTS=100 EVENTS_PER_ACCOUNT=5 ./scripts/run-load-slo.sh
```

**UIs:**

| Ferramenta | URL |
| ---------- | --- |
| Jaeger | <http://localhost:16686> |
| Prometheus | <http://localhost:9090> |

Consulte os exemplos PromQL no [README principal](../README.pt-BR.md#6-telemetria-e-carga-opcional) (`ledger_core_apply_duration_seconds`, `ledger_gateway_requests_total`, etc.).

**Cuidado:** `make compose-telemetry-down` derruba o projeto compose **inteiro** (incluindo Kafka, com volumes).

**O que você aprende:** SLOs locais honestos; a narrativa de escala é partição por `accountId`, não “Datomic maior no notebook”.

---

## Mapa mental (resumo)

```text
1. make test           → cérebro puro (domínio)
2. Core + curl         → escritor HTTP, idempotência
3. Kafka+Worker+sim    → rede async de cartão
4. Gateway + JWT       → API pública de leitura/escrita sync
5. statement/pay/disp  → async vs sync no mesmo Core
6. otel + load-slo     → observar sob N contas local
```

**gRPC:** leia `proto/ledger/v1/core.proto` e rode `gen-proto.sh` **depois** que HTTP estiver sólido — hoje é espelho de contrato, não o fio que o Worker usa.

---

[← Voltar ao README principal](../README.pt-BR.md)
