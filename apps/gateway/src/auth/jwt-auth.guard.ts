import { CanActivate, ExecutionContext, Injectable, UnauthorizedException } from '@nestjs/common';
import { JwtService } from '@nestjs/jwt';
import type { Request } from 'express';
import { Claims } from './claims';

function jwtSecret(): string {
  const secret = process.env.GATEWAY_JWT_SECRET;
  if (!secret) {
    throw new Error('GATEWAY_JWT_SECRET not configured');
  }
  return secret;
}

function parseBearerToken(authorization: string | undefined): string {
  if (!authorization || authorization.trim().length === 0) {
    throw new UnauthorizedException('missing authorization');
  }
  const parts = authorization.trim().split(/\s+/);
  if (parts.length !== 2 || parts[0] !== 'Bearer' || parts[1].trim().length === 0) {
    throw new UnauthorizedException('invalid authorization header');
  }
  return parts[1];
}

function normalizeRoles(roles: unknown): Set<string> {
  if (roles == null) return new Set();
  const list = Array.isArray(roles) ? roles : [roles];
  return new Set(list.map((role) => String(role)));
}

@Injectable()
export class JwtAuthGuard implements CanActivate {
  constructor(private readonly jwtService: JwtService) {}

  canActivate(context: ExecutionContext): boolean {
    const request = context.switchToHttp().getRequest<Request & { claims?: Claims }>();
    const token = parseBearerToken(request.headers['authorization'] as string | undefined);

    let payload: Record<string, unknown>;
    try {
      payload = this.jwtService.verify(token, { secret: jwtSecret(), algorithms: ['HS256'] });
    } catch {
      throw new UnauthorizedException('invalid token');
    }

    const sub = payload.sub;
    const exp = payload.exp;
    if (typeof sub !== 'string' || sub.length === 0) {
      throw new UnauthorizedException('invalid token');
    }
    if (typeof exp !== 'number') {
      throw new UnauthorizedException('invalid token');
    }

    request.claims = {
      customerId: sub,
      accountId: payload.account_id != null ? String(payload.account_id) : undefined,
      roles: normalizeRoles(payload.roles),
    };
    return true;
  }
}
