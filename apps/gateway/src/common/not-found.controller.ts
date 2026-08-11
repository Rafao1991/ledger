import { All, Controller, NotFoundException } from '@nestjs/common';

/**
 * Catch-all for any route/method this Gateway doesn't mount (e.g. POST
 * /v1/seed, or an unmounted HTTP verb on a real path) — must be registered
 * last in AppModule's controllers array so specific routes win first.
 */
@Controller()
export class NotFoundController {
  @All('*')
  notFound(): never {
    throw new NotFoundException('not found');
  }
}
