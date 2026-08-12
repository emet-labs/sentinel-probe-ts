import { randomUUID } from "node:crypto";

/** Generate a fresh request ID (UUID v4 via crypto.randomUUID). */
export function generateRequestId(): string {
  return randomUUID();
}

/** Generate a fresh idempotency key (UUID v4). */
export function generateIdempotencyKey(): string {
  return randomUUID();
}
