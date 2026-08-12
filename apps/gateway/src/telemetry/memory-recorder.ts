import {
  TelemetryAttrs,
  TelemetryRecorder,
  TelemetrySpanHandle,
} from './telemetry.types';

export class MemoryRecorder implements TelemetryRecorder {
  readonly spans: Array<{ name: string; attrs: TelemetryAttrs; ended?: TelemetryAttrs }> = [];
  readonly counters: Array<{ name: string; attrs: TelemetryAttrs }> = [];
  readonly durations: Array<{ name: string; durationSeconds: number; attrs: TelemetryAttrs }> = [];

  startSpan(name: string, attrs: TelemetryAttrs): TelemetrySpanHandle {
    const entry: { name: string; attrs: TelemetryAttrs; ended?: TelemetryAttrs } = { name, attrs };
    this.spans.push(entry);
    return {
      end: (endAttrs?: TelemetryAttrs) => {
        entry.ended = endAttrs ?? {};
      },
    };
  }

  incCounter(name: string, attrs: TelemetryAttrs): void {
    this.counters.push({ name, attrs });
  }

  recordDurationSeconds(name: string, durationSeconds: number, attrs: TelemetryAttrs): void {
    this.durations.push({ name, durationSeconds, attrs });
  }
}
