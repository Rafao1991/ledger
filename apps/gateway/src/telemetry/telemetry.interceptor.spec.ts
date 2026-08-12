import { CallHandler, ExecutionContext } from '@nestjs/common';
import { of, throwError } from 'rxjs';
import { lastValueFrom } from 'rxjs';
import { HttpException } from '@nestjs/common';
import { TelemetryInterceptor } from './telemetry.interceptor';
import { MemoryRecorder } from './memory-recorder';

function mockHttpContext(method: string, path: string, routePath?: string): ExecutionContext {
  const req = { method, route: routePath ? { path: routePath } : undefined, path };
  const res = { statusCode: 200 };
  return {
    switchToHttp: () => ({
      getRequest: () => req,
      getResponse: () => res,
    }),
  } as unknown as ExecutionContext;
}

describe('TelemetryInterceptor', () => {
  it('records span, counter, and duration on success', async () => {
    const recorder = new MemoryRecorder();
    const interceptor = new TelemetryInterceptor(recorder);
    const ctx = mockHttpContext('GET', '/v1/cards', '/v1/cards');
    const next: CallHandler = { handle: () => of({ ok: true }) };

    await lastValueFrom(interceptor.intercept(ctx, next));

    expect(recorder.spans[0]?.name).toBe('ledger.gateway.request');
    expect(recorder.counters).toEqual([
      { name: 'ledger_gateway_requests_total', attrs: { status: '200' } },
    ]);
    expect(recorder.durations[0]?.name).toBe('ledger_gateway_request_duration_seconds');
    expect(recorder.durations[0]?.durationSeconds).toBeGreaterThanOrEqual(0);
    expect(recorder.durations[0]?.attrs).toMatchObject({ status: '200' });
  });

  it('records 5xx status on thrown HttpException', async () => {
    const recorder = new MemoryRecorder();
    const interceptor = new TelemetryInterceptor(recorder);
    const ctx = mockHttpContext('GET', '/v1/me', '/v1/me');
    const next: CallHandler = {
      handle: () => throwError(() => new HttpException('boom', 500)),
    };

    await expect(lastValueFrom(interceptor.intercept(ctx, next))).rejects.toBeTruthy();

    expect(recorder.counters.some((c) => c.attrs.status === '500')).toBe(true);
  });
});
