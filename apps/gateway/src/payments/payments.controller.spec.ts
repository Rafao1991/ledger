import { BadRequestException, ForbiddenException } from '@nestjs/common';
import type { Response } from 'express';
import { Claims } from '../auth/claims';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { PaymentsController } from './payments.controller';

function fakeResponse(): Response {
  return { status: jest.fn().mockReturnThis() } as unknown as Response;
}

describe('PaymentsController', () => {
  const customerClaims: Claims = { customerId: 'cust-1', accountId: 'acc-1', roles: new Set(['customer']) };
  const opsClaims: Claims = { customerId: 'ops-1', accountId: 'acc-1', roles: new Set(['ops']) };

  it('records a payment, forwarding the scoped event id', async () => {
    const ledgerClient = { recordPayment: jest.fn().mockResolvedValue({ outcome: 'paid', reason: '' }) };
    const controller = new PaymentsController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const res = fakeResponse();
    const result = await controller.recordPayment(customerClaims, undefined, 'idem-1', { card_id: 'card-1', amount: 100 }, res);
    expect(result).toEqual({ outcome: 'paid' });
    expect(res.status).toHaveBeenCalledWith(200);
    expect(ledgerClient.recordPayment).toHaveBeenCalledWith('acc-1:record-payment:idem-1', 'acc-1', 'card-1', 100);
  });

  it('requires an Idempotency-Key', async () => {
    const controller = new PaymentsController(new AuthzService(), {} as LedgerClientService);
    await expect(
      controller.recordPayment(customerClaims, undefined, undefined, { card_id: 'card-1', amount: 100 }, fakeResponse()),
    ).rejects.toBeInstanceOf(BadRequestException);
  });

  it('rejects an ops token (customer-only write)', async () => {
    const controller = new PaymentsController(new AuthzService(), {} as LedgerClientService);
    await expect(
      controller.recordPayment(opsClaims, 'acc-1', 'idem-2', { card_id: 'card-1', amount: 100 }, fakeResponse()),
    ).rejects.toBeInstanceOf(ForbiddenException);
  });

  it('rejects a missing card_id before gRPC', async () => {
    const ledgerClient = { recordPayment: jest.fn() };
    const controller = new PaymentsController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    await expect(
      controller.recordPayment(customerClaims, undefined, 'idem-1', {} as { card_id: string; amount: number }, fakeResponse()),
    ).rejects.toBeInstanceOf(BadRequestException);
    expect(ledgerClient.recordPayment).not.toHaveBeenCalled();
  });
});
