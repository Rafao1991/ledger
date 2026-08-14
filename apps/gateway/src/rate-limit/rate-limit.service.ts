import { Injectable, Optional } from '@nestjs/common';

interface Bucket {
  tokens: number;
  lastRefill: number;
}

export type Clock = () => number;

@Injectable()
export class RateLimitService {
  private readonly buckets = new Map<string, Bucket>();

  constructor(@Optional() private readonly clock: Clock = Date.now) {}

  reset(): void {
    this.buckets.clear();
  }

  /** Consumes one token for `sub`. Returns false when the bucket is empty (caller should 429). */
  tryConsume(sub: string): boolean {
    const parsed = Number.parseInt(process.env.GATEWAY_RATE_PER_MIN ?? '120', 10);
    const rate = Number.isFinite(parsed) && parsed > 0 ? parsed : 120;
    const capacity = rate;
    const now = this.clock();
    const existing = this.buckets.get(sub) ?? { tokens: capacity, lastRefill: now };
    const elapsed = now - existing.lastRefill;
    const added = elapsed * (rate / 60000);
    const refilled = Math.min(capacity, existing.tokens + added);

    if (refilled >= 1) {
      this.buckets.set(sub, { tokens: refilled - 1, lastRefill: now });
      return true;
    }
    this.buckets.set(sub, { tokens: refilled, lastRefill: now });
    return false;
  }
}
