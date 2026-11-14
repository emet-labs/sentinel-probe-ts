import { ProtoReader, ProtobufError } from "./protobuf";

/**
 * `ExportTraceServiceResponse.partial_success.rejected_spans` from an OTLP
 * trace export response body (#461).
 *
 * An empty body, or one without `partial_success`, rejects nothing. Sentinel
 * counts conflicts, admission refusals and Events above a closed boundary as
 * rejected; a duplicate is reported with zero rejected spans and a message.
 * An export succeeded only on HTTP 2xx with zero rejected spans.
 *
 * @throws {ProtobufError} when the body does not decode. An undecodable 2xx
 * body is an export failure.
 */
export function rejectedSpans(body: Uint8Array): bigint {
  const reader = new ProtoReader(body);
  let rejected = 0n;
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    if (field === 1 && wire === 2) {
      // Repeated embedded messages merge; the last scalar wins.
      rejected = readPartialSuccess(reader.bytes(), rejected);
    } else {
      reader.skip(wire);
    }
  }
  return rejected;
}

function readPartialSuccess(bytes: Uint8Array, merged: bigint): bigint {
  const reader = new ProtoReader(bytes);
  let rejected = merged;
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    if (field === 1 && wire === 0) {
      rejected = reader.varint();
      if (rejected >= 1n << 63n) {
        throw new ProtobufError("rejected_spans is negative");
      }
    } else {
      reader.skip(wire);
    }
  }
  return rejected;
}
