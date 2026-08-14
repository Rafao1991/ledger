import { ExecutionContext, UnauthorizedException } from '@nestjs/common';
import { JwtService } from '@nestjs/jwt';
import { JwtAuthGuard } from './jwt-auth.guard';

const TEST_SECRET = 'test-gateway-jwt-secret';

function contextWithHeader(authorization?: string): ExecutionContext {
  const request: Record<string, unknown> = { headers: authorization ? { authorization } : {} };
  return {
    switchToHttp: () => ({ getRequest: () => request }),
  } as unknown as ExecutionContext;
}

describe('JwtAuthGuard', () => {
  const jwtService = new JwtService();
  let guard: JwtAuthGuard;

  beforeEach(() => {
    process.env.GATEWAY_JWT_SECRET = TEST_SECRET;
    guard = new JwtAuthGuard(jwtService);
  });

  function sign(payload: Record<string, unknown>): string {
    return jwtService.sign(payload, { secret: TEST_SECRET, algorithm: 'HS256', expiresIn: '24h' });
  }

  it('accepts a valid bearer token and normalizes claims', () => {
    const token = sign({ sub: 'cust-1', account_id: 'acc-1', roles: ['customer'] });
    const context = contextWithHeader(`Bearer ${token}`);
    expect(guard.canActivate(context)).toBe(true);
    const request = context.switchToHttp().getRequest<{ claims: { customerId: string; accountId: string; roles: Set<string> } }>();
    expect(request.claims.customerId).toBe('cust-1');
    expect(request.claims.accountId).toBe('acc-1');
    expect(request.claims.roles.has('customer')).toBe(true);
  });

  it('rejects a missing authorization header', () => {
    expect(() => guard.canActivate(contextWithHeader())).toThrow(UnauthorizedException);
    try {
      guard.canActivate(contextWithHeader());
    } catch (e) {
      expect((e as UnauthorizedException).message).toBe('missing authorization');
    }
  });

  it('rejects a malformed authorization header', () => {
    expect(() => guard.canActivate(contextWithHeader('Token abc'))).toThrow(
      new UnauthorizedException('invalid authorization header'),
    );
  });

  it('rejects an invalid token', () => {
    expect(() => guard.canActivate(contextWithHeader('Bearer not-a-jwt'))).toThrow(
      new UnauthorizedException('invalid token'),
    );
  });

  it('rejects a token signed with the wrong secret', () => {
    const token = jwtService.sign({ sub: 'cust-1' }, { secret: 'other-secret', algorithm: 'HS256' });
    expect(() => guard.canActivate(contextWithHeader(`Bearer ${token}`))).toThrow(UnauthorizedException);
  });

  it('rejects a token without sub', () => {
    const token = jwtService.sign({ account_id: 'acc-1', roles: ['customer'] }, { secret: TEST_SECRET, algorithm: 'HS256', expiresIn: '24h' });
    expect(() => guard.canActivate(contextWithHeader(`Bearer ${token}`))).toThrow(UnauthorizedException);
  });

  it('rejects a token without exp', () => {
    const token = jwtService.sign({ sub: 'cust-1', account_id: 'acc-1', roles: ['customer'] }, { secret: TEST_SECRET, algorithm: 'HS256' });
    expect(() => guard.canActivate(contextWithHeader(`Bearer ${token}`))).toThrow(UnauthorizedException);
  });
});
