import { grpcRepeated } from '../common/grpc-repeated';

type Json = Record<string, unknown>;

const present = (v: string | undefined | null): v is string => v != null && v !== '';
const n64 = (v: unknown): number => {
  const n = Number(v ?? 0);
  return Number.isFinite(n) ? n : 0;
};

export function mapCustomer(r: { customerId: string; accountId: string }): Json {
  return { customer_id: r.customerId, account_id: r.accountId };
}

export function mapAccount(r: {
  accountId: string;
  customerId: string;
  billingDay: number;
  status: string;
  totalOpenBalance: number;
}): Json {
  return {
    account_id: r.accountId,
    customer_id: r.customerId,
    billing_day: r.billingDay,
    status: r.status,
    total_open_balance: n64(r.totalOpenBalance),
  };
}

export function mapCard(c: {
  cardId: string;
  creditLimit: number;
  held: number;
  openBalance: number;
  available: number;
  status: string;
  last4: string;
  token: string;
}): Json {
  return {
    card_id: c.cardId,
    credit_limit: n64(c.creditLimit),
    held: n64(c.held),
    open_balance: n64(c.openBalance),
    available: n64(c.available),
    status: c.status,
    last4: c.last4,
    token: c.token,
  };
}

export function mapTimelineEntry(t: { type: string; at: string; amount: number }): Json {
  const out: Json = { type: t.type };
  if (present(t.at)) out.at = t.at;
  if (t.amount != null) out.amount = n64(t.amount);
  return out;
}

export function mapTransaction(t: {
  authId: string;
  status: string;
  amount: number;
  timeline: Array<{ type: string; at: string; amount: number }>;
  clearId: string;
  settlementId: string;
}): Json {
  const out: Json = {
    auth_id: t.authId,
    status: t.status,
    amount: n64(t.amount),
    timeline: grpcRepeated(t.timeline).map(mapTimelineEntry),
  };
  if (present(t.clearId)) out.clear_id = t.clearId;
  if (present(t.settlementId)) out.settlement_id = t.settlementId;
  return out;
}

export function mapStatementLine(l: {
  factType: string;
  amount: number;
  eventId: string;
  cardId: string;
  authId: string;
  clearId: string;
}): Json {
  const out: Json = { fact_type: l.factType, amount: n64(l.amount), event_id: l.eventId };
  if (present(l.cardId)) out.card_id = l.cardId;
  if (present(l.authId)) out.auth_id = l.authId;
  if (present(l.clearId)) out.clear_id = l.clearId;
  return out;
}

export function mapStatement(s: {
  statementId: string;
  accountId: string;
  status: string;
  lines: Parameters<typeof mapStatementLine>[0][];
  totalDue: number;
}): Json {
  return {
    statement_id: s.statementId,
    account_id: s.accountId,
    status: s.status,
    lines: grpcRepeated(s.lines).map(mapStatementLine),
    total_due: n64(s.totalDue),
  };
}

export function mapDispute(d: {
  disputeId: string;
  accountId: string;
  cardId: string;
  clearId: string;
  authId: string;
  amount: number;
  status: string;
}): Json {
  const out: Json = { dispute_id: d.disputeId, status: d.status };
  if (present(d.accountId)) out.account_id = d.accountId;
  if (present(d.cardId)) out.card_id = d.cardId;
  if (present(d.clearId)) out.clear_id = d.clearId;
  if (present(d.authId)) out.auth_id = d.authId;
  if (d.amount != null) out.amount = n64(d.amount);
  return out;
}

export function mapPaymentOutcome(r: { outcome: string; reason: string }): Json {
  const out: Json = { outcome: r.outcome };
  if (present(r.reason)) out.reason = r.reason;
  return out;
}

export function mapDisputeOutcome(r: { outcome: string; disputeId: string; reason: string }): Json {
  const out: Json = { outcome: r.outcome, dispute_id: r.disputeId };
  if (present(r.reason)) out.reason = r.reason;
  return out;
}
