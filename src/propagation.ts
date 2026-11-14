/**
 * Parent Event id propagation between services (the Go and JVM convention).
 * The id travels in `x-sentinel-parent-event-id` on HTTP and message headers.
 * `tracestate` carries `sentinel=<eventId>` as an extract-time fallback for
 * hops that only forward W3C headers.
 */

export const PARENT_EVENT_ID_HEADER = "x-sentinel-parent-event-id";

/** A header bag: a plain object (Node `IncomingHttpHeaders`, a message header map) or a fetch `Headers`. */
export type PropagationCarrier =
  | Record<string, string | string[] | number | undefined>
  | {
      get(name: string): string | null;
      set(name: string, value: string): void;
    };

function isHeadersLike(carrier: PropagationCarrier): carrier is {
  get(name: string): string | null;
  set(name: string, value: string): void;
} {
  return (
    typeof (carrier as { get?: unknown }).get === "function" &&
    typeof (carrier as { set?: unknown }).set === "function"
  );
}

/** Write the parent Event id header. A blank id is ignored. */
export function injectParentEventId(
  carrier: PropagationCarrier,
  eventId: string,
): void {
  const id = eventId.trim();
  if (id === "") return;
  if (isHeadersLike(carrier)) {
    carrier.set(PARENT_EVENT_ID_HEADER, id);
    return;
  }
  for (const key of Object.keys(carrier)) {
    if (key.toLowerCase() === PARENT_EVENT_ID_HEADER) delete carrier[key];
  }
  carrier[PARENT_EVENT_ID_HEADER] = id;
}

/**
 * The parent Event id: the header, else the `sentinel` entry of
 * `tracestate`. Header names match case-insensitively; an array value uses
 * its first element. Undefined when neither is present and non-blank.
 */
export function extractParentEventId(
  carrier: PropagationCarrier,
): string | undefined {
  const header = read(carrier, PARENT_EVENT_ID_HEADER);
  if (header !== undefined) return header;
  const state = read(carrier, "tracestate");
  if (state === undefined) return undefined;
  for (const member of state.split(",")) {
    const eq = member.indexOf("=");
    if (eq > 0 && member.slice(0, eq).trim() === "sentinel") {
      const value = member.slice(eq + 1).trim();
      if (value !== "") return value;
    }
  }
  return undefined;
}

function read(carrier: PropagationCarrier, name: string): string | undefined {
  let raw: unknown;
  if (isHeadersLike(carrier)) {
    raw = carrier.get(name) ?? undefined;
  } else {
    for (const [key, value] of Object.entries(carrier)) {
      if (key.toLowerCase() === name) {
        raw = value;
        break;
      }
    }
  }
  const text = Array.isArray(raw)
    ? name === "tracestate"
      ? raw.join(",")
      : raw[0]
    : raw;
  if (typeof text !== "string") return undefined;
  const trimmed = text.trim();
  return trimmed === "" ? undefined : trimmed;
}
