import { BadRequestException } from '@nestjs/common';

/** Plan 04 writes dedupe on this header; without it Core would treat every retry as a new command. */
export function requireIdempotencyKey(idempotencyKey: string | undefined): string {
  if (!idempotencyKey || idempotencyKey.trim().length === 0) {
    throw new BadRequestException('missing Idempotency-Key header');
  }
  return idempotencyKey;
}
