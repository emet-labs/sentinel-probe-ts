import type { ReadableSpan } from "@opentelemetry/sdk-trace-base";
import type {
  Attributes,
  SpanContext as OtelSpanContext,
  Link,
  TimedEvent,
} from "@opentelemetry/api";

// resource and instrumentationScope are only read by the export gate.
/* eslint-disable @typescript-eslint/no-unsafe-type-assertion */
export function makeSpan(opts: {
  name: string;
  attributes?: Attributes;
  startTime?: [number, number];
  links?: Link[];
  events?: TimedEvent[];
  parentSpanContext?: OtelSpanContext;
  ended?: boolean;
  droppedAttributesCount?: number;
}): ReadableSpan {
  return {
    name: opts.name,
    kind: 0,
    spanContext: () => ({
      traceId: "ab".repeat(16),
      spanId: "cd".repeat(8),
      traceFlags: 1,
    }),
    parentSpanContext: opts.parentSpanContext,
    startTime: opts.startTime ?? [1700000000, 0],
    endTime: [1700000001, 0],
    status: { code: 0 },
    attributes: opts.attributes ?? {},
    links: opts.links ?? [],
    events: opts.events ?? [],
    duration: [1, 0],
    ended: opts.ended ?? true,
    resource: { attributes: {} },
    instrumentationScope: { name: "test" },
    droppedAttributesCount: opts.droppedAttributesCount ?? 0,
    droppedEventsCount: 0,
    droppedLinksCount: 0,
  } as ReadableSpan;
}
/* eslint-enable @typescript-eslint/no-unsafe-type-assertion */
