import { BadRequestException } from '@nestjs/common';
import { parseOptionalNonNegInt } from './parse-int';

describe('parseOptionalNonNegInt', () => {
  it('returns undefined for empty', () => {
    expect(parseOptionalNonNegInt(undefined, 'limit')).toBeUndefined();
    expect(parseOptionalNonNegInt('', 'limit')).toBeUndefined();
  });
  it('parses a non-negative int', () => {
    expect(parseOptionalNonNegInt('10', 'limit')).toBe(10);
    expect(parseOptionalNonNegInt('0', 'offset')).toBe(0);
  });
  it('rejects NaN and negatives', () => {
    expect(() => parseOptionalNonNegInt('abc', 'limit')).toThrow(BadRequestException);
    expect(() => parseOptionalNonNegInt('-1', 'offset')).toThrow(BadRequestException);
  });
});
