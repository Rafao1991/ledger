export type TelemetryAttrs = Record<string, string | number | boolean>;

export interface TelemetrySpanHandle {
  end(attrs?: TelemetryAttrs): void;
}

export interface TelemetryRecorder {
  startSpan(name: string, attrs: TelemetryAttrs): TelemetrySpanHandle;
  incCounter(name: string, attrs: TelemetryAttrs): void;
  recordDurationSeconds(name: string, durationSeconds: number, attrs: TelemetryAttrs): void;
}
