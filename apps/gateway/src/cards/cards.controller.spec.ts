import { Claims } from '../auth/claims';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { CardsController } from './cards.controller';

describe('CardsController', () => {
  const claims: Claims = { customerId: 'cust-1', accountId: 'acc-1', roles: new Set(['customer']) };

  it('lists cards using the claim account id', async () => {
    const ledgerClient = {
      listCards: jest.fn().mockResolvedValue({
        cards: [{ cardId: 'card-1', creditLimit: 3000, held: 0, openBalance: 0, available: 3000, status: 'active', last4: '4242', token: 't' }],
      }),
    };
    const controller = new CardsController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const result = await controller.listCards(claims, undefined);
    expect(result.cards[0].card_id).toBe('card-1');
    expect(ledgerClient.listCards).toHaveBeenCalledWith('acc-1');
  });

  it('unwraps GetCardResponse.card into a flat body', async () => {
    const ledgerClient = {
      getCard: jest.fn().mockResolvedValue({
        card: { cardId: 'card-1', creditLimit: 3000, held: 0, openBalance: 0, available: 3000, status: 'active', last4: '4242', token: 't' },
      }),
    };
    const controller = new CardsController(new AuthzService(), ledgerClient as unknown as LedgerClientService);
    const result = await controller.getCard(claims, 'card-1', undefined);
    expect(result).toEqual({
      card_id: 'card-1',
      credit_limit: 3000,
      held: 0,
      open_balance: 0,
      available: 3000,
      status: 'active',
      last4: '4242',
      token: 't',
    });
  });
});
