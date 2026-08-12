import {
  CallHandler,
  ExecutionContext,
  HttpException,
  Inject,
  Injectable,
  NestInterceptor,
} from '@nestjs/common';
import type { Request, Response } from 'express';
import { Observable, tap } from 'rxjs';
import { TELEMETRY_RECORDER } from './telemetry.tokens';
import { TelemetryRecorder } from './telemetry.types';

@Injectable()
export class TelemetryInterceptor implements NestInterceptor {
  constructor(@Inject(TELEMETRY_RECORDER) private readonly telemetry: TelemetryRecorder) {}

  intercept(context: ExecutionContext, next: CallHandler): Observable<unknown> {
    const http = context.switchToHttp();
    const req = http.getRequest<Request>();
    const res = http.getResponse<Response>();
    const route = (req.route?.path as string | undefined) ?? req.path ?? 'unknown';
    const method = req.method ?? 'GET';
    const t0 = process.hrtime.bigint();
    const span = this.telemetry.startSpan('ledger.gateway.request', {
      'http.route': route,
      'http.method': method,
    });

    const finish = (statusCode: number): void => {
      const status = String(statusCode);
      const durationSeconds = Number(process.hrtime.bigint() - t0) / 1e9;
      const attrs = { status, 'http.route': route, 'http.method': method };
      this.telemetry.incCounter('ledger_gateway_requests_total', { status });
      this.telemetry.recordDurationSeconds(
        'ledger_gateway_request_duration_seconds',
        durationSeconds,
        attrs,
      );
      span.end({ ...attrs, 'http.status_code': statusCode });
    };

    return next.handle().pipe(
      tap({
        next: () => finish(res.statusCode || 200),
        error: (err: unknown) => {
          const status =
            err instanceof HttpException ? err.getStatus() : 500;
          finish(status);
        },
      }),
    );
  }
}
