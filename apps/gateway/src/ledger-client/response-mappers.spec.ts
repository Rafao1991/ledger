import {
  mapAccount,
  mapCard,
  mapCustomer,
  mapDispute,
  mapDisputeOutcome,
  mapPaymentOutcome,
  mapStatement,
  mapTransaction,
} from './response-mappers';

describe('response-mappers', () => {
  it('maps customer', () => {
    expect(mapCustomer({ customerId: 'c1', accountId: 'a1' })).toEqual({
      customer_id: 'c1',
      account_id: 'a1',
    });
  });

  it('maps account', () => {
    expect(
      mapAccount({ accountId: 'a1', customerId: 'c1', billingDay: 5, status: 'active', totalOpenBalance: 1000 }),
    ).toEqual({
      account_id: 'a1',
      customer_id: 'c1',
      billing_day: 5,
      status: 'active',
      total_open_balance: 1000,
    });
  });

  it('maps a card', () => {
    expect(
      mapCard({
        cardId: 'card-1',
        creditLimit: 3000,
        held: 0,
        openBalance: 1000,
        available: 2000,
        status: 'active',
        last4: '4242',
        token: 'tok',
      }),
    ).toEqual({
      card_id: 'card-1',
      credit_limit: 3000,
      held: 0,
      open_balance: 1000,
      available: 2000,
      status: 'active',
      last4: '4242',
      token: 'tok',
    });
  });

  it('maps a transaction, omitting absent clear/settlement ids', () => {
    expect(
      mapTransaction({ authId: 'e-auth', status: 'authorized', amount: 1000, timeline: [], clearId: '', settlementId: '' }),
    ).toEqual({ auth_id: 'e-auth', status: 'authorized', amount: 1000, timeline: [] });

    expect(
      mapTransaction({
        authId: 'e-auth',
        status: 'cleared',
        amount: 1000,
        timeline: [{ type: 'authorized', at: '2026-01-01T00:00:00Z', amount: 1000 }],
        clearId: 'e-clear',
        settlementId: '',
      }),
    ).toEqual({
      auth_id: 'e-auth',
      status: 'cleared',
      amount: 1000,
      timeline: [{ type: 'authorized', at: '2026-01-01T00:00:00Z', amount: 1000 }],
      clear_id: 'e-clear',
    });
  });

  it('maps a statement, including its lines', () => {
    expect(
      mapStatement({
        statementId: 's1',
        accountId: 'a1',
        status: 'closed',
        lines: [{ factType: 'clear', amount: 1000, eventId: 'e1', cardId: 'card-1', authId: '', clearId: 'e-clear' }],
        totalDue: 1000,
      }),
    ).toEqual({
      statement_id: 's1',
      account_id: 'a1',
      status: 'closed',
      lines: [{ fact_type: 'clear', amount: 1000, event_id: 'e1', card_id: 'card-1', clear_id: 'e-clear' }],
      total_due: 1000,
    });
  });

  it('maps undefined held and amount to 0', () => {
    expect(
      mapCard({
        cardId: 'card-1',
        creditLimit: 3000,
        held: undefined,
        openBalance: 1000,
        available: 2000,
        status: 'active',
        last4: '4242',
        token: 'tok',
      } as unknown as Parameters<typeof mapCard>[0]).held,
    ).toBe(0);
    expect(
      mapTransaction({
        authId: 'e-auth',
        status: 'authorized',
        amount: undefined,
        timeline: [],
        clearId: '',
        settlementId: '',
      } as unknown as Parameters<typeof mapTransaction>[0]).amount,
    ).toBe(0);
  });

  it('keeps timeline and dispute amount 0', () => {
    expect(mapTransaction({
      authId: 'a', status: 'expired', amount: 0,
      timeline: [{ type: 'expired', at: 'e', amount: 0 }],
      clearId: '', settlementId: '',
    }).timeline).toEqual([{ type: 'expired', at: 'e', amount: 0 }]);
    expect(mapDispute({
      disputeId: 'd', accountId: 'a', cardId: 'c', clearId: 'cl', authId: 'au', amount: 0, status: 'open',
    }).amount).toBe(0);
  });

  it('maps a dispute, omitting absent optional fields', () => {
    expect(
      mapDispute({ disputeId: 'd1', accountId: 'a1', cardId: 'card-1', clearId: 'e-clear', authId: '', amount: 1000, status: 'opened' }),
    ).toEqual({
      dispute_id: 'd1',
      status: 'opened',
      account_id: 'a1',
      card_id: 'card-1',
      clear_id: 'e-clear',
      amount: 1000,
    });
  });

  it('maps a payment outcome, omitting an absent reason', () => {
    expect(mapPaymentOutcome({ outcome: 'paid', reason: '' })).toEqual({ outcome: 'paid' });
    expect(mapPaymentOutcome({ outcome: 'rejected', reason: 'insufficient_limit' })).toEqual({
      outcome: 'rejected',
      reason: 'insufficient_limit',
    });
  });

  it('maps a dispute-action outcome, omitting an absent reason', () => {
    expect(mapDisputeOutcome({ outcome: 'opened', disputeId: 'd1', reason: '' })).toEqual({
      outcome: 'opened',
      dispute_id: 'd1',
    });
    expect(mapDisputeOutcome({ outcome: 'rejected', disputeId: '', reason: '' })).toEqual({
      outcome: 'rejected',
      dispute_id: '',
    });
  });
});
