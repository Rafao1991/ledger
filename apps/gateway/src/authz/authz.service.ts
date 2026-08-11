import { ForbiddenException, Injectable } from '@nestjs/common';
import { Claims } from '../auth/claims';

@Injectable()
export class AuthzService {
  resolveAccountId(claims: Claims, queryAccountId?: string): string {
    if (claims.roles.has('customer')) {
      return this.customerAccountId(claims, queryAccountId);
    }
    if (claims.roles.has('ops')) {
      return this.opsAccountId(claims, queryAccountId);
    }
    throw new ForbiddenException('missing required role');
  }

  requireCustomer(claims: Claims): void {
    if (!claims.roles.has('customer')) {
      throw new ForbiddenException('customer role required');
    }
  }

  requireOps(claims: Claims): void {
    if (!claims.roles.has('ops')) {
      throw new ForbiddenException('ops role required');
    }
  }

  private customerAccountId(claims: Claims, queryAccountId?: string): string {
    if (!claims.accountId) {
      throw new ForbiddenException('customer token missing account_id claim');
    }
    if (queryAccountId != null && queryAccountId !== claims.accountId) {
      throw new ForbiddenException('customer cannot access another account');
    }
    return claims.accountId;
  }

  private opsAccountId(claims: Claims, queryAccountId?: string): string {
    const accountId = queryAccountId ?? claims.accountId;
    if (!accountId) {
      throw new ForbiddenException('ops requires account_id query param or claim');
    }
    return accountId;
  }
}
