import { BadRequestException } from '@nestjs/common';
import { requireCardId, requireClearId, requirePositiveAmount } from './write-body';

describe('write-body', () => {
  it('accepts a trimmed card_id', () => {
    expect(requireCardId(' card-1 ')).toBe('card-1');
  });
  it('rejects missing card_id', () => {
    expect(() => requireCardId('')).toThrow(BadRequestException);
    expect(() => requireCardId(undefined)).toThrow(BadRequestException);
  });
  it('rejects non-positive amount', () => {
    expect(() => requirePositiveAmount(0)).toThrow(BadRequestException);
    expect(() => requirePositiveAmount('10')).toThrow(BadRequestException);
    expect(requirePositiveAmount(10)).toBe(10);
  });
  it('rejects missing clear_id', () => {
    expect(() => requireClearId('')).toThrow(BadRequestException);
  });
});
