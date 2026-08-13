import { metrics, trace, SpanStatusCode } from '@opentelemetry/api';
import { DURATION_HISTOGRAM_BOUNDARIES_S } from './duration-histogram-buckets';
import { TelemetryAttrs, TelemetryRecorder, TelemetrySpanHandle } from './telemetry.types';

function toOtelAttrs(attrs: TelemetryAttrs): Record<string, string | number | boolean> {
  return { ...attrs };
}

export class OtelRecorder implements TelemetryRecorder {
  private readonly tracer = trace.getTracer('ledger-gateway');
  private readonly meter = metrics.getMeter('ledger-gateway');
  private readonly counters = new Map<string, ReturnType<typeof this.meter.createCounter>>();
  private readonly histograms = new Map<string, ReturnType<typeof this.meter.createHistogram>>();

  startSpan(name: string, attrs: TelemetryAttrs): TelemetrySpanHandle {
    const span = this.tracer.startSpan(name, { attributes: toOtelAttrs(attrs) });
    return {
      end: (endAttrs?: TelemetryAttrs) => {
        if (endAttrs) {
          for (const [k, v] of Object.entries(endAttrs)) {
            span.setAttribute(k, v as string | number | boolean);
          }
          if (endAttrs['http.status_code'] !== undefined) {
            const code = Number(endAttrs['http.status_code']);
            if (code >= 500) {
              span.setStatus({ code: SpanStatusCode.ERROR });
            }
          }
        }
        span.end();
      },
    };
  }

  incCounter(name: string, attrs: TelemetryAttrs): void {
    let counter = this.counters.get(name);
    if (!counter) {
      counter = this.meter.createCounter(name);
      this.counters.set(name, counter);
    }
    counter.add(1, toOtelAttrs(attrs));
  }

  recordDurationSeconds(name: string, durationSeconds: number, attrs: TelemetryAttrs): void {
    let hist = this.histograms.get(name);
    if (!hist) {
      hist = this.meter.createHistogram(name, {
        unit: 's',
        advice: { explicitBucketBoundaries: [...DURATION_HISTOGRAM_BOUNDARIES_S] },
      });
      this.histograms.set(name, hist);
    }
    hist.record(durationSeconds, toOtelAttrs(attrs));
  }
}
