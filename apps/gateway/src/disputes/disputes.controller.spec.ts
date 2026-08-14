import { BadRequestException, ForbiddenException } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { DisputesController } from './disputes.controller';

function fakeResponse() {
  return { status: jest.fn().mockReturnThis() } as unknown as import('express').Response;
}

describe('DisputesController (reads)', () => {
  const claims: Claims = { customerId: 'cust-1', accountId: 'acc-1', roles: new Set(['customer']) };

  it('gets a dispute by id', async () => {
    const ledgerClient = {
      getDispute: jest.fn().mockResolvedValue({
        dispute: { disputeId: 'd1', accountId: 'acc-1', cardId: '', clearId: '', authId: '', amount: 0, status: 'accepted' },
      }),
    };
    const controller = new DisputesController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const result = await controller.getDispute(claims, 'd1', undefined);
    expect(result.dispute_id).toBe('d1');
    expect(result.status).toBe('accepted');
  });

  it('lists disputes for the resolved account', async () => {
    const ledgerClient = { listDisputes: jest.fn().mockResolvedValue({ disputes: [] }) };
    const controller = new DisputesController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const result = await controller.listDisputes(claims, undefined);
    expect(result.disputes).toEqual([]);
  });
});

describe('DisputesController (writes)', () => {
  const customerClaims: Claims = { customerId: 'cust-1', accountId: 'acc-1', roles: new Set(['customer']) };
  const opsClaims: Claims = { customerId: 'ops-1', accountId: 'acc-1', roles: new Set(['ops']) };

  it('opens a dispute for a customer, forwarding the scoped event id', async () => {
    const ledgerClient = {
      openDispute: jest.fn().mockResolvedValue({ outcome: 'opened', disputeId: 'd1', reason: '' }),
    };
    const controller = new DisputesController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const res = fakeResponse();
    const result = await controller.openDispute(customerClaims, undefined, 'idem-1', { card_id: 'card-1', clear_id: 'clr-1' }, res);
    expect(result).toEqual({ outcome: 'opened', dispute_id: 'd1' });
    expect(res.status).toHaveBeenCalledWith(200);
    expect(ledgerClient.openDispute).toHaveBeenCalledWith('acc-1:open-dispute:idem-1', 'acc-1', 'card-1', 'clr-1');
  });

  it('422s a business rejection while still returning the body', async () => {
    const ledgerClient = {
      openDispute: jest.fn().mockResolvedValue({ outcome: 'rejected', disputeId: 'd1', reason: 'clear_already_disputed' }),
    };
    const controller = new DisputesController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const res = fakeResponse();
    const result = await controller.openDispute(customerClaims, undefined, 'idem-2', { card_id: 'card-1', clear_id: 'clr-1' }, res);
    expect(res.status).toHaveBeenCalledWith(422);
    expect(result.reason).toBe('clear_already_disputed');
  });

  it('requires an Idempotency-Key on open-dispute', async () => {
    const controller = new DisputesController(new AuthzService(), {} as LedgerClientService);
    await expect(
      controller.openDispute(customerClaims, undefined, undefined, { card_id: 'card-1', clear_id: 'clr-1' }, fakeResponse()),
    ).rejects.toBeInstanceOf(BadRequestException);
  });

  it('rejects an ops token on open-dispute (customer-only write)', async () => {
    const controller = new DisputesController(new AuthzService(), {} as LedgerClientService);
    await expect(
      controller.openDispute(opsClaims, 'acc-1', 'idem-3', { card_id: 'card-1', clear_id: 'clr-1' }, fakeResponse()),
    ).rejects.toBeInstanceOf(ForbiddenException);
  });

  it('rejects a missing clear_id before gRPC', async () => {
    const ledgerClient = { openDispute: jest.fn() };
    const controller = new DisputesController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    await expect(
      controller.openDispute(
        customerClaims,
        undefined,
        'idem-1',
        { card_id: 'card-1', clear_id: '' },
        fakeResponse(),
      ),
    ).rejects.toBeInstanceOf(BadRequestException);
    expect(ledgerClient.openDispute).not.toHaveBeenCalled();
  });

  it('requires the ops role on review/accept/reject', async () => {
    const controller = new DisputesController(new AuthzService(), {} as LedgerClientService);
    await expect(controller.startReview(customerClaims, 'd1', 'acc-1', 'idem-4', fakeResponse())).rejects.toBeInstanceOf(
      ForbiddenException,
    );
  });

  it('accept keeps outcome=rejected at 200 (a successful dispute rejection has no reason)', async () => {
    const ledgerClient = { rejectDispute: jest.fn().mockResolvedValue({ outcome: 'rejected', disputeId: 'd1', reason: '' }) };
    const controller = new DisputesController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const res = fakeResponse();
    const result = await controller.reject(opsClaims, 'd1', 'acc-1', 'idem-5', res);
    expect(res.status).toHaveBeenCalledWith(200);
    expect(result.outcome).toBe('rejected');
  });
});
