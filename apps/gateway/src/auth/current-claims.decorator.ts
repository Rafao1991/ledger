import { createParamDecorator, ExecutionContext } from '@nestjs/common';
import type { Request } from 'express';
import { Claims } from './claims';

export const CurrentClaims = createParamDecorator((_data: unknown, ctx: ExecutionContext): Claims => {
  const request = ctx.switchToHttp().getRequest<Request & { claims: Claims }>();
  return request.claims;
});
