import { CanActivate, ExecutionContext, HttpException, Injectable } from '@nestjs/common';
import type { Request } from 'express';
import { Claims } from '../auth/claims';
import { RateLimitService } from './rate-limit.service';

@Injectable()
export class RateLimitGuard implements CanActivate {
  constructor(private readonly rateLimitService: RateLimitService) {}

  canActivate(context: ExecutionContext): boolean {
    const request = context.switchToHttp().getRequest<Request & { claims: Claims }>();
    if (!this.rateLimitService.tryConsume(request.claims.customerId)) {
      throw new HttpException('rate limit exceeded', 429);
    }
    return true;
  }
}
