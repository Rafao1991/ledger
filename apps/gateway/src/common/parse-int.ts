import { BadRequestException } from '@nestjs/common';

export function parseOptionalNonNegInt(raw: string | undefined, name: string): number | undefined {
  if (raw == null || raw === '') return undefined;
  const n = Number.parseInt(raw, 10);
  if (!Number.isFinite(n) || n < 0) {
    throw new BadRequestException(`invalid ${name}`);
  }
  return n;
}
