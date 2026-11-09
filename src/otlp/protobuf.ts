/** Minimal protobuf reader and writer for the OTLP log envelope. */

const MAX_VARINT_BYTES = 10;

export class ProtobufError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ProtobufError";
  }
}

export class ProtoWriter {
  private readonly bytes: number[] = [];

  tag(field: number, wire: number): void {
    this.varint(BigInt((field << 3) | wire));
  }

  string(field: number, value: string): void {
    this.tag(field, 2);
    this.raw(new TextEncoder().encode(value));
  }

  message(field: number, payload: Uint8Array): void {
    this.tag(field, 2);
    this.raw(payload);
  }

  finish(): Uint8Array {
    return Uint8Array.from(this.bytes);
  }

  private varint(value: bigint): void {
    if (value < 0n) {
      throw new ProtobufError("varint must not be negative");
    }
    for (;;) {
      const byte = Number(value & 0x7fn);
      value >>= 7n;
      if (value === 0n) {
        this.bytes.push(byte);
        return;
      }
      this.bytes.push(byte | 0x80);
    }
  }

  private raw(value: Uint8Array): void {
    this.varint(BigInt(value.byteLength));
    for (const byte of value) {
      this.bytes.push(byte);
    }
  }
}

export class ProtoReader {
  private pos = 0;

  constructor(private readonly buf: Uint8Array) {}

  eof(): boolean {
    return this.pos >= this.buf.length;
  }

  tag(): { field: number; wire: number } {
    const value = this.varint();
    if (value > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new ProtobufError("protobuf tag does not fit a field number");
    }
    const tag = Number(value);
    return { field: tag >>> 3, wire: tag & 7 };
  }

  bytes(): Uint8Array {
    const length = this.length();
    const end = this.pos + length;
    const slice = this.buf.subarray(this.pos, end);
    this.pos = end;
    return slice;
  }

  string(): string {
    const bytes = this.bytes();
    try {
      return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
    } catch {
      throw new ProtobufError("protobuf string is not UTF-8");
    }
  }

  skip(wire: number): void {
    switch (wire) {
      case 0:
        this.varint();
        return;
      case 1:
        this.advance(8);
        return;
      case 2:
        this.advance(this.length());
        return;
      case 5:
        this.advance(4);
        return;
      default:
        throw new ProtobufError(
          `unsupported protobuf wire type ${String(wire)}`,
        );
    }
  }

  private length(): number {
    const value = this.varint();
    if (value > BigInt(this.buf.length - this.pos)) {
      throw new ProtobufError("protobuf length exceeds the buffer");
    }
    return Number(value);
  }

  private advance(count: number): void {
    if (this.pos + count > this.buf.length) {
      throw new ProtobufError("protobuf field is truncated");
    }
    this.pos += count;
  }

  private varint(): bigint {
    let result = 0n;
    let shift = 0n;
    for (let i = 0; i < MAX_VARINT_BYTES; i += 1) {
      if (this.pos >= this.buf.length) {
        throw new ProtobufError("truncated protobuf varint");
      }
      const byte = this.buf[this.pos];
      if (byte === undefined) {
        throw new ProtobufError("truncated protobuf varint");
      }
      this.pos += 1;
      result |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) {
        return result;
      }
      shift += 7n;
    }
    throw new ProtobufError("protobuf varint is too long");
  }
}
