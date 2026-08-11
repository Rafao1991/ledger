import { ChildProcessWithoutNullStreams, spawn } from 'child_process';
import { randomUUID } from 'crypto';
import { createServer } from 'net';
import path from 'path';
import { INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { JwtService } from '@nestjs/jwt';
import request from 'supertest';
import { HttpExceptionFilter } from '../../src/common/http-exception.filter';

const REPO_ROOT = path.resolve(__dirname, '..', '..', '..', '..');
const TEST_SECRET = 'gateway-e2e-jwt-secret';

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.listen(0, () => {
      const address = server.address();
      if (address && typeof address === 'object') {
        const { port } = address;
        server.close(() => resolve(port));
      } else {
        reject(new Error('could not allocate a free port'));
      }
    });
  });
}

function waitForOutput(child: ChildProcessWithoutNullStreams, needle: string, timeoutMs: number): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timed out waiting for "${needle}"`)), timeoutMs);
    const onData = (chunk: Buffer) => {
      if (chunk.toString('utf8').includes(needle)) {
        clearTimeout(timer);
        child.stdout.off('data', onData);
        resolve();
      }
    };
    child.stdout.on('data', onData);
  });
}

async function startLedgerCore(httpPort: number, grpcPort: number): Promise<ChildProcessWithoutNullStreams> {
  const child = spawn('clojure', ['-M:core'], {
    cwd: path.join(REPO_ROOT, 'apps', 'ledger'),
    env: {
      ...process.env,
      LEDGER_CORE_PORT: String(httpPort),
      LEDGER_CORE_GRPC_PORT: String(grpcPort),
      LEDGER_DATOMIC_URI: `datomic:mem://gw-e2e-${randomUUID()}`,
    },
  });
  await waitForOutput(child, 'Ledger Core gRPC on', 60000);
  return child;
}

async function seedAndClear(httpPort: number, authId: string, clearId: string): Promise<void> {
  const base = `http://127.0.0.1:${httpPort}`;
  const post = (pathname: string, body: unknown) =>
    fetch(`${base}${pathname}`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });

  await post('/v1/seed', {
    customer_id: 'c1',
    account_id: 'a1',
    billing_day: 5,
    cards: [{ card_id: 'card-1', credit_limit: 3000, last4: '4242', token: 'tok_gw_e2e' }],
  });
  await post('/v1/apply-auth', {
    event_id: authId,
    account_id: 'a1',
    card_id: 'card-1',
    amount: 1500,
    currency: 'BRL',
    merchant_name: 'Gateway E2E Shop',
    auth_id: authId,
  });
  await post('/v1/apply-clear', {
    event_id: clearId,
    account_id: 'a1',
    card_id: 'card-1',
    auth_id: authId,
    amount: 1500,
    currency: 'BRL',
  });
}

function bearerToken(sub: string, accountId: string, roles: string): string {
  const jwtService = new JwtService();
  const token = jwtService.sign({ sub, account_id: accountId, roles: roles.split(',') }, { secret: TEST_SECRET, algorithm: 'HS256' });
  return `Bearer ${token}`;
}

describe('Gateway e2e (real apps/ledger gRPC server)', () => {
  let ledgerCore: ChildProcessWithoutNullStreams;
  let app: INestApplication;
  let httpPort: number;
  const authId = 'e-gw-e2e-1';
  const clearId = 'e-gw-e2e-clear-1';

  beforeAll(async () => {
    httpPort = await freePort();
    const grpcPort = await freePort();
    ledgerCore = await startLedgerCore(httpPort, grpcPort);
    await seedAndClear(httpPort, authId, clearId);

    process.env.GATEWAY_JWT_SECRET = TEST_SECRET;
    process.env.LEDGER_CORE_GRPC_URL = `127.0.0.1:${grpcPort}`;
    process.env.GATEWAY_RATE_PER_MIN = '1000';

    const { AppModule } = await import('../../src/app.module');
    app = await NestFactory.create(AppModule, { logger: false });
    app.useGlobalFilters(new HttpExceptionFilter());
    await app.init();
  }, 90000);

  afterAll(async () => {
    await app?.close();
    ledgerCore?.kill();
  });

  it('401s without a token', async () => {
    const res = await request(app.getHttpServer()).get('/v1/cards');
    expect(res.status).toBe(401);
    expect(res.body.error).toBe('missing authorization');
  });

  it('403s a customer querying another account', async () => {
    const res = await request(app.getHttpServer())
      .get('/v1/cards')
      .set('Authorization', bearerToken('c1', 'a1', 'customer'))
      .query({ account_id: 'a2' });
    expect(res.status).toBe(403);
    expect(res.body.error).toBe('customer cannot access another account');
  });

  it('reads cards and the transaction by auth id', async () => {
    const auth = bearerToken('c1', 'a1', 'customer');
    const cards = await request(app.getHttpServer()).get('/v1/cards').set('Authorization', auth);
    expect(cards.status).toBe(200);
    expect(cards.body.cards[0].card_id).toBe('card-1');

    const tx = await request(app.getHttpServer()).get(`/v1/transactions/${authId}`).set('Authorization', auth);
    expect(tx.status).toBe(200);
    expect(tx.body.auth_id).toBe(authId);
    expect(tx.body.status).toBe('cleared');
  });

  it('records a payment, opens+accepts a dispute, then lists statements after Core close', async () => {
    const customer = bearerToken('c1', 'a1', 'customer');
    const ops = bearerToken('ops-1', 'a1', 'ops');

    const payment = await request(app.getHttpServer())
      .post('/v1/payments')
      .set('Authorization', customer)
      .set('Idempotency-Key', 'e-gw-e2e-pay-1')
      .send({ card_id: 'card-1', amount: 200 });
    expect(payment.status).toBe(200);
    expect(payment.body.outcome).toBe('paid');

    const opened = await request(app.getHttpServer())
      .post('/v1/disputes')
      .set('Authorization', customer)
      .set('Idempotency-Key', 'e-gw-e2e-dispute-open-1')
      .send({ card_id: 'card-1', clear_id: clearId });
    expect(opened.status).toBe(200);
    expect(opened.body.outcome).toBe('opened');
    const disputeId = opened.body.dispute_id;

    const forbiddenReview = await request(app.getHttpServer())
      .post(`/v1/disputes/${disputeId}/review`)
      .set('Authorization', customer)
      .set('Idempotency-Key', 'e-gw-e2e-review-forbidden');
    expect(forbiddenReview.status).toBe(403);

    const review = await request(app.getHttpServer())
      .post(`/v1/disputes/${disputeId}/review`)
      .set('Authorization', ops)
      .set('Idempotency-Key', 'e-gw-e2e-review-1')
      .query({ account_id: 'a1' });
    expect(review.status).toBe(200);
    expect(review.body.outcome).toBe('under-review');

    const accept = await request(app.getHttpServer())
      .post(`/v1/disputes/${disputeId}/accept`)
      .set('Authorization', ops)
      .set('Idempotency-Key', 'e-gw-e2e-accept-1')
      .query({ account_id: 'a1' });
    expect(accept.status).toBe(200);
    expect(accept.body.outcome).toBe('accepted');

    const secondDispute = await request(app.getHttpServer())
      .post('/v1/disputes')
      .set('Authorization', customer)
      .set('Idempotency-Key', 'e-gw-e2e-dispute-open-2')
      .send({ card_id: 'card-1', clear_id: clearId });
    expect(secondDispute.status).toBe(422);
    expect(secondDispute.body.reason).toBe('clear_already_disputed');

    const missingKey = await request(app.getHttpServer())
      .post('/v1/payments')
      .set('Authorization', customer)
      .send({ card_id: 'card-1', amount: 50 });
    expect(missingKey.status).toBe(400);
    expect(missingKey.body.error).toBe('missing Idempotency-Key header');

    await fetch(`http://127.0.0.1:${httpPort}/v1/close-statement`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ event_id: 'e-gw-e2e-close-1', account_id: 'a1' }),
    });

    const statements = await request(app.getHttpServer()).get('/v1/statements').set('Authorization', customer);
    expect(statements.status).toBe(200);
    expect(statements.body.statements).toHaveLength(1);
  });

  it('404s an unmounted route', async () => {
    const res = await request(app.getHttpServer())
      .post('/v1/seed')
      .set('Authorization', bearerToken('c1', 'a1', 'customer'))
      .send({});
    expect(res.status).toBe(404);
    expect(res.body.error).toBe('not found');
  });
});
