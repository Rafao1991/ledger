import { ForbiddenException } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { AuthzService } from './authz.service';

function customerClaims(accountId?: string): Claims {
  return { customerId: 'cust-1', accountId, roles: new Set(['customer']) };
}

function opsClaims(accountId?: string): Claims {
  return { customerId: 'ops-1', accountId, roles: new Set(['ops']) };
}

describe('AuthzService', () => {
  const authz = new AuthzService();

  it('customer uses claim account id', () => {
    expect(authz.resolveAccountId(customerClaims('acc-1'))).toBe('acc-1');
    expect(authz.resolveAccountId(customerClaims('acc-1'), 'acc-1')).toBe('acc-1');
  });

  it('customer is forbidden when the query account differs', () => {
    expect(() => authz.resolveAccountId(customerClaims('acc-1'), 'acc-2')).toThrow(ForbiddenException);
    try {
      authz.resolveAccountId(customerClaims('acc-1'), 'acc-2');
    } catch (e) {
      expect((e as ForbiddenException).message).toBe('customer cannot access another account');
      expect((e as ForbiddenException).getStatus()).toBe(403);
    }
  });

  it('customer is forbidden without an account_id claim', () => {
    expect(() => authz.resolveAccountId(customerClaims(undefined))).toThrow(ForbiddenException);
  });

  it('ops uses the query account id', () => {
    expect(authz.resolveAccountId(opsClaims(), 'acc-9')).toBe('acc-9');
  });

  it('ops falls back to the claim account id', () => {
    expect(authz.resolveAccountId(opsClaims('acc-2'))).toBe('acc-2');
  });

  it('ops is forbidden without any account id', () => {
    expect(() => authz.resolveAccountId(opsClaims())).toThrow(ForbiddenException);
  });

  it('requireOps passes for the ops role and throws for customer', () => {
    expect(() => authz.requireOps(opsClaims('acc-1'))).not.toThrow();
    expect(() => authz.requireOps(customerClaims('acc-1'))).toThrow(ForbiddenException);
  });

  it('requireCustomer passes for the customer role and throws for ops', () => {
    expect(() => authz.requireCustomer(customerClaims('acc-1'))).not.toThrow();
    expect(() => authz.requireCustomer(opsClaims('acc-1'))).toThrow(ForbiddenException);
  });
});
