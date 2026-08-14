import { BadRequestException } from '@nestjs/common';

function requireNonEmptyString(value: unknown, message: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new BadRequestException(message);
  }
  return value.trim();
}

export function requireCardId(value: unknown): string {
  return requireNonEmptyString(value, 'missing card_id');
}

export function requireClearId(value: unknown): string {
  return requireNonEmptyString(value, 'missing clear_id');
}

export function requirePositiveAmount(value: unknown): number {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
    throw new BadRequestException('invalid amount');
  }
  return value;
}
