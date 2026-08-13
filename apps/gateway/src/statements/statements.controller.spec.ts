import { Claims } from '../auth/claims';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { StatementsController } from './statements.controller';

describe('StatementsController', () => {
  const claims: Claims = { customerId: 'cust-1', accountId: 'acc-1', roles: new Set(['customer']) };

  it('lists statements for the resolved account', async () => {
    const ledgerClient = {
      listStatements: jest.fn().mockResolvedValue({
        statements: [{ statementId: 's1', accountId: 'acc-1', status: 'closed', lines: [], totalDue: 0 }],
      }),
    };
    const controller = new StatementsController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const result = await controller.listStatements(claims, undefined);
    expect(result.statements).toHaveLength(1);
    expect(result.statements[0].statement_id).toBe('s1');
  });

  it('returns an empty array when gRPC omits the repeated statements field', async () => {
    const ledgerClient = { listStatements: jest.fn().mockResolvedValue({}) };
    const controller = new StatementsController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const result = await controller.listStatements(claims, undefined);
    expect(result.statements).toEqual([]);
  });
});
