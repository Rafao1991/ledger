import { isBusinessReject } from './business-reject';

describe('isBusinessReject', () => {
  it('is true when outcome is rejected and a reason is present', () => {
    expect(isBusinessReject({ outcome: 'rejected', reason: 'clear_already_disputed' })).toBe(true);
  });

  it('is false when outcome is rejected but there is no reason (dispute rejection)', () => {
    expect(isBusinessReject({ outcome: 'rejected', dispute_id: 'd1' })).toBe(false);
  });

  it('is false for a non-rejected outcome', () => {
    expect(isBusinessReject({ outcome: 'paid' })).toBe(false);
  });
});
