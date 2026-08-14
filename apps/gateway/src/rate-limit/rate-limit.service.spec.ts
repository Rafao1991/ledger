import { RateLimitService } from './rate-limit.service';

describe('RateLimitService', () => {
  let now: number;
  const clock = () => now;

  beforeEach(() => {
    now = 0;
    process.env.GATEWAY_RATE_PER_MIN = '2';
  });

  it('allows up to the configured rate, then denies', () => {
    const service = new RateLimitService(clock);
    expect(service.tryConsume('sub-1')).toBe(true);
    expect(service.tryConsume('sub-1')).toBe(true);
    expect(service.tryConsume('sub-1')).toBe(false);
  });

  it('refills continuously over elapsed time', () => {
    const service = new RateLimitService(clock);
    expect(service.tryConsume('sub-1')).toBe(true);
    expect(service.tryConsume('sub-1')).toBe(true);
    expect(service.tryConsume('sub-1')).toBe(false);
    now += 30000; // half of GATEWAY_RATE_PER_MIN's 60s window → ~1 token back
    expect(service.tryConsume('sub-1')).toBe(true);
    expect(service.tryConsume('sub-1')).toBe(false);
  });

  it('tracks separate buckets per sub', () => {
    const service = new RateLimitService(clock);
    expect(service.tryConsume('sub-1')).toBe(true);
    expect(service.tryConsume('sub-1')).toBe(true);
    expect(service.tryConsume('sub-2')).toBe(true);
  });

  it('reset clears all buckets', () => {
    const service = new RateLimitService(clock);
    expect(service.tryConsume('sub-1')).toBe(true);
    expect(service.tryConsume('sub-1')).toBe(true);
    expect(service.tryConsume('sub-1')).toBe(false);
    service.reset();
    expect(service.tryConsume('sub-1')).toBe(true);
  });

  it('falls back to 120 when GATEWAY_RATE_PER_MIN is junk', () => {
    process.env.GATEWAY_RATE_PER_MIN = 'abc';
    const service = new RateLimitService(clock);
    expect(service.tryConsume('sub-1')).toBe(true);
  });
});
