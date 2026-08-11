import { ForbiddenException } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { AccountController } from './account.controller';

describe('AccountController', () => {
  const claims: Claims = { customerId: 'cust-1', accountId: 'acc-1', roles: new Set(['customer']) };

  it('resolves the account id via AuthzService then maps the response', async () => {
    const ledgerClient = {
      getAccount: jest.fn().mockResolvedValue({ accountId: 'acc-1', customerId: 'cust-1', billingDay: 5, status: 'active', totalOpenBalance: 0 }),
    };
    const controller = new AccountController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const result = await controller.getAccount(claims, undefined);
    expect(result).toEqual({ account_id: 'acc-1', customer_id: 'cust-1', billing_day: 5, status: 'active', total_open_balance: 0 });
  });

  it('403s when the customer queries another account', async () => {
    const controller = new AccountController(new AuthzService(), {} as LedgerClientService);
    await expect(controller.getAccount(claims, 'acc-2')).rejects.toBeInstanceOf(ForbiddenException);
  });
});
