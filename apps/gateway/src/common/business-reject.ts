/**
 * Core answers with outcome=rejected when it refuses a command. A successful
 * dispute rejection also reports outcome=rejected, but never carries a
 * reason — the reason field is what separates a refusal from an applied
 * action. Mirrors ledger.gateway.handlers/business-reject? exactly.
 */
export function isBusinessReject(body: Record<string, unknown>): boolean {
  const reason = body.reason;
  return body.outcome === 'rejected' && reason != null && reason !== '';
}
