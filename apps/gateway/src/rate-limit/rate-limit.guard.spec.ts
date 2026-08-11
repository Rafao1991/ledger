import { ExecutionContext, HttpException } from '@nestjs/common';
import { RateLimitGuard } from './rate-limit.guard';
import { RateLimitService } from './rate-limit.service';

function contextWithSub(sub: string): ExecutionContext {
  const request = { claims: { customerId: sub, roles: new Set<string>() } };
  return { switchToHttp: () => ({ getRequest: () => request }) } as unknown as ExecutionContext;
}

describe('RateLimitGuard', () => {
  beforeEach(() => {
    process.env.GATEWAY_RATE_PER_MIN = '1';
  });

  it('allows the first request then throws 429', () => {
    const service = new RateLimitService();
    service.reset();
    const guard = new RateLimitGuard(service);
    const context = contextWithSub('cust-1');
    expect(guard.canActivate(context)).toBe(true);
    expect(() => guard.canActivate(context)).toThrow(new HttpException('rate limit exceeded', 429));
  });
});
