import { BadRequestException } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { TransactionsController } from './transactions.controller';

describe('TransactionsController', () => {
  const claims: Claims = { customerId: 'cust-1', accountId: 'acc-1', roles: new Set(['customer']) };

  it('gets a transaction by auth id, unwrapping the response', async () => {
    const ledgerClient = {
      getTransaction: jest.fn().mockResolvedValue({
        transaction: { authId: 'e-auth', status: 'authorized', amount: 1000, timeline: [], clearId: '', settlementId: '' },
      }),
    };
    const controller = new TransactionsController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const result = await controller.getTransaction(claims, 'e-auth', undefined);
    expect(result.auth_id).toBe('e-auth');
    expect(ledgerClient.getTransaction).toHaveBeenCalledWith('acc-1', 'e-auth');
  });

  it('forwards card_id/status/limit/offset query params, excluding account_id', async () => {
    const ledgerClient = { listTransactions: jest.fn().mockResolvedValue({ transactions: [] }) };
    const controller = new TransactionsController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    await controller.listTransactions(claims, undefined, 'card-1', 'cleared', '10', '0');
    expect(ledgerClient.listTransactions).toHaveBeenCalledWith('acc-1', { cardId: 'card-1', status: 'cleared', limit: 10, offset: 0 });
  });

  it('rejects a non-numeric limit', async () => {
    const ledgerClient = { listTransactions: jest.fn() };
    const controller = new TransactionsController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    await expect(controller.listTransactions(claims, undefined, undefined, undefined, 'abc', undefined)).rejects.toBeInstanceOf(
      BadRequestException,
    );
    expect(ledgerClient.listTransactions).not.toHaveBeenCalled();
  });
});
