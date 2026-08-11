import { Claims } from '../auth/claims';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { DisputesController } from './disputes.controller';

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
