import type { Response } from 'express';
import { isBusinessReject } from './business-reject';

/** Sets 422 when Core's response is a business rejection, 200 otherwise, then returns the body unchanged. */
export function respondWithOutcome<T extends Record<string, unknown>>(res: Response, body: T): T {
  res.status(isBusinessReject(body) ? 422 : 200);
  return body;
}
