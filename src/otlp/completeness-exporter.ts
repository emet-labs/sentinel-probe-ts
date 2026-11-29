import { toBinary } from "@bufbuild/protobuf";
import type { ProducerCompletenessSignal } from "../generated";
import { ProducerCompletenessSignalSchema } from "../generated";
import { bearerHeaders } from "./bearer";
import { COMPLETENESS_PAYLOAD_TYPE, encodeProbeLogExport } from "./log-codec";

const SOURCE_HANDLE_HEADER = "x-sentinel-source-handle";

export interface CompletenessExporterOptions {
  /** Sentinel base URL, for example `http://127.0.0.1:8080`. */
  sentinelBaseUrl: string;
  /** Value of `x-sentinel-source-handle` on `POST /v1/logs`. */
  sourceHandle: string;
  /**
   * Client token sent as `Authorization: Bearer` when Sentinel requires API
   * authentication (`SENTINEL_API_TOKENS_FILE`, #457). Omit for a loopback
   * Sentinel without a token file. A blank token is refused at construction.
   */
  bearerToken?: string;
  /** Injected for tests. Defaults to the global `fetch`. */
  fetch?: typeof fetch;
}

/** What Sentinel answered. `status` is 0 when there was no response. */
export interface CompletenessExportOutcome {
  accepted: boolean;
  status: number;
  body: string;
}

export interface CompletenessExporter {
  /** Never rejects: a transport failure resolves `{accepted: false, status: 0}`. */
  export(
    signal: ProducerCompletenessSignal,
  ): Promise<CompletenessExportOutcome>;
}

/**
 * Sends one producer completeness signal as an OTLP/HTTP protobuf log export
 * to `POST {sentinelBaseUrl}/v1/logs` (#461). Sentinel accepted the signal
 * exactly when it answered HTTP 2xx; a refused signal (for example a
 * regressed or reopened Sequence Epoch, HTTP 409) is not stored.
 */
export function createCompletenessExporter(
  options: CompletenessExporterOptions,
): CompletenessExporter {
  const sourceHandle = options.sourceHandle.trim();
  if (sourceHandle === "") {
    throw new TypeError("x-sentinel-source-handle must not be blank");
  }
  const bearer = bearerHeaders(options.bearerToken);
  const url = logsUrl(options.sentinelBaseUrl);
  const send = options.fetch ?? fetch;
  return {
    async export(signal): Promise<CompletenessExportOutcome> {
      const body = encodeProbeLogExport({
        payloadType: COMPLETENESS_PAYLOAD_TYPE,
        body: toBinary(ProducerCompletenessSignalSchema, signal),
        attributes: [{ key: "sentinel.source_handle", value: sourceHandle }],
      });
      try {
        const response = await send(url, {
          method: "POST",
          headers: {
            ...bearer,
            "content-type": "application/x-protobuf",
            [SOURCE_HANDLE_HEADER]: sourceHandle,
          },
          body,
        });
        return {
          accepted: response.status >= 200 && response.status <= 299,
          status: response.status,
          body: await response.text(),
        };
      } catch (error) {
        return {
          accepted: false,
          status: 0,
          body: error instanceof Error ? error.message : String(error),
        };
      }
    },
  };
}

function logsUrl(base: string): string {
  let parsed: URL;
  try {
    parsed = new URL(base);
  } catch {
    throw new TypeError(`Sentinel base URL is not a URL: ${base}`);
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new TypeError("Sentinel base URL must be http or https");
  }
  const prefix = parsed.pathname.replace(/\/$/, "");
  parsed.pathname = `${prefix}/v1/logs`;
  parsed.search = "";
  parsed.hash = "";
  return parsed.href;
}
