import { NotFoundException } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { MeController } from './me.controller';

describe('MeController', () => {
  const claims: Claims = { customerId: 'cust-1', accountId: 'acc-1', roles: new Set(['customer']) };

  it('proxies Core and maps the response', async () => {
    const ledgerClient = { getCustomer: jest.fn().mockResolvedValue({ customerId: 'cust-1', accountId: 'acc-1' }) };
    const controller = new MeController(ledgerClient as unknown as LedgerClientService);
    await expect(controller.getMe(claims)).resolves.toEqual({ customer_id: 'cust-1', account_id: 'acc-1' });
    expect(ledgerClient.getCustomer).toHaveBeenCalledWith('cust-1');
  });

  it('propagates a not-found error', async () => {
    const ledgerClient = { getCustomer: jest.fn().mockRejectedValue(new NotFoundException('not found')) };
    const controller = new MeController(ledgerClient as unknown as LedgerClientService);
    await expect(controller.getMe(claims)).rejects.toBeInstanceOf(NotFoundException);
  });
});
