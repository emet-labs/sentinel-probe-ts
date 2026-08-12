import { createConnectTransport } from "@connectrpc/connect-node";
import type { Transport } from "@connectrpc/connect";

export interface TransportOptions {
  baseUrl: string; // e.g. "http://sentinel.local:7070"
  // future: headers interceptor for source auth, timeout, etc.
}

export function createSentinelTransport(opts: TransportOptions): Transport {
  return createConnectTransport({ baseUrl: opts.baseUrl, httpVersion: "2" });
}
