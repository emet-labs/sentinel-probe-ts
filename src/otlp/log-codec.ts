import { ProtoReader, ProtoWriter, ProtobufError } from "./protobuf";

/** `sentinel.payload.type` for a Verdict on the Probe log wire. */
export const VERDICT_PAYLOAD_TYPE = "sentinel.model.v1.Verdict";

/** `sentinel.payload.type` for an Event Filter the Probe log receiver stores. */
export const EVENT_FILTER_PAYLOAD_TYPE = "sentinel.model.v1.EventFilter";

/** `sentinel.payload.type` for a DecideResponse the Probe log receiver stores. */
export const DECIDE_RESPONSE_PAYLOAD_TYPE = "sentinel.probe.v1.DecideResponse";

/**
 * Log-record attribute present only on a DecideResponse. It equals that
 * message's `request_id`.
 */
export const REQUEST_ID_ATTRIBUTE = "sentinel.request_id";

/** `sentinel.payload.type` for a producer completeness signal sent to Sentinel. */
export const COMPLETENESS_PAYLOAD_TYPE =
  "sentinel.model.v1.ProducerCompletenessSignal";

export const PAYLOAD_TYPE_ATTRIBUTE = "sentinel.payload.type";

export class OtlpLogDecodeError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "OtlpLogDecodeError";
  }
}

export type LogBody =
  | { kind: "bytes"; value: Uint8Array }
  | { kind: "string"; value: string }
  | { kind: "other" };

export interface DecodedLogRecord {
  payloadType: string | undefined;
  body: LogBody;
  attributes: { key: string; value: string }[];
}

export interface ProbeLogRecord {
  payloadType: string;
  body: Uint8Array | string;
  attributes?: { key: string; value: string }[];
}

/** One OTLP log export the Probe log receiver can read. */
export function encodeProbeLogExport(record: ProbeLogRecord): Uint8Array {
  const log = new ProtoWriter();
  log.message(5, encodeBody(record.body));
  log.message(
    6,
    encodeStringAttribute(PAYLOAD_TYPE_ATTRIBUTE, record.payloadType),
  );
  for (const attribute of record.attributes ?? []) {
    log.message(6, encodeStringAttribute(attribute.key, attribute.value));
  }
  const scope = new ProtoWriter();
  scope.message(2, log.finish());
  const resource = new ProtoWriter();
  resource.message(2, scope.finish());
  const request = new ProtoWriter();
  request.message(1, resource.finish());
  return request.finish();
}

/** Decode an uncompressed `ExportLogsServiceRequest`. */
export function decodeProbeLogExport(bytes: Uint8Array): DecodedLogRecord[] {
  try {
    return readRequest(bytes);
  } catch (error) {
    if (error instanceof OtlpLogDecodeError) throw error;
    if (error instanceof ProtobufError) {
      throw new OtlpLogDecodeError(error.message);
    }
    throw error;
  }
}

function encodeBody(body: Uint8Array | string): Uint8Array {
  const writer = new ProtoWriter();
  if (typeof body === "string") {
    writer.string(1, body);
  } else {
    writer.message(7, body);
  }
  return writer.finish();
}

function encodeStringAttribute(key: string, value: string): Uint8Array {
  const any = new ProtoWriter();
  any.string(1, value);
  const attribute = new ProtoWriter();
  attribute.string(1, key);
  attribute.message(2, any.finish());
  return attribute.finish();
}

function readRequest(bytes: Uint8Array): DecodedLogRecord[] {
  const records: DecodedLogRecord[] = [];
  const reader = new ProtoReader(bytes);
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    if (field === 1 && wire === 2) {
      records.push(...readResourceLogs(reader.bytes()));
    } else {
      reader.skip(wire);
    }
  }
  return records;
}

function readResourceLogs(bytes: Uint8Array): DecodedLogRecord[] {
  const records: DecodedLogRecord[] = [];
  const reader = new ProtoReader(bytes);
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    if (field === 2 && wire === 2) {
      records.push(...readScopeLogs(reader.bytes()));
    } else {
      reader.skip(wire);
    }
  }
  return records;
}

function readScopeLogs(bytes: Uint8Array): DecodedLogRecord[] {
  const records: DecodedLogRecord[] = [];
  const reader = new ProtoReader(bytes);
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    if (field === 2 && wire === 2) {
      records.push(readLogRecord(reader.bytes()));
    } else {
      reader.skip(wire);
    }
  }
  return records;
}

function readLogRecord(bytes: Uint8Array): DecodedLogRecord {
  const reader = new ProtoReader(bytes);
  let body: LogBody = { kind: "other" };
  let sawBody = false;
  const attributes: { key: string; value: string }[] = [];
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    if (field === 5 && wire === 2) {
      if (sawBody) {
        throw new OtlpLogDecodeError("log record has more than one body");
      }
      sawBody = true;
      body = readAny(reader.bytes());
    } else if (field === 6 && wire === 2) {
      const attribute = readAttribute(reader.bytes());
      if (attribute !== undefined) {
        attributes.push(attribute);
      }
    } else {
      reader.skip(wire);
    }
  }
  const payloadType = attributes.find(
    (attribute) => attribute.key === PAYLOAD_TYPE_ATTRIBUTE,
  )?.value;
  return { payloadType, body, attributes };
}

function readAttribute(
  bytes: Uint8Array,
): { key: string; value: string } | undefined {
  const reader = new ProtoReader(bytes);
  let key: string | undefined;
  let value: LogBody | undefined;
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    if (field === 1 && wire === 2) {
      key = reader.string();
    } else if (field === 2 && wire === 2) {
      value = readAny(reader.bytes());
    } else {
      reader.skip(wire);
    }
  }
  if (key === undefined || value === undefined || value.kind !== "string") {
    return undefined;
  }
  return { key, value: value.value };
}

function readAny(bytes: Uint8Array): LogBody {
  const reader = new ProtoReader(bytes);
  let body: LogBody | undefined;
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    let next: LogBody | undefined;
    if (field === 1 && wire === 2) {
      next = { kind: "string", value: reader.string() };
    } else if (field === 7 && wire === 2) {
      next = { kind: "bytes", value: reader.bytes() };
    } else {
      reader.skip(wire);
      next = { kind: "other" };
    }
    if (body !== undefined) {
      throw new OtlpLogDecodeError("log value sets more than one variant");
    }
    body = next;
  }
  return body ?? { kind: "other" };
}
