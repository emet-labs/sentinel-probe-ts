import { create } from "@bufbuild/protobuf";
import type {
  DecideRequest,
  DecideResponse,
  SpecificationDecision,
  DecisionAction,
  FailMode,
} from "../../src/generated";
import {
  DecideResponseSchema,
  SpecificationDecisionSchema,
} from "../../src/generated";

/**
 * In-process mock Decide transport. Implements EnforcementGateDeps.decide
 * as a configurable stub: canned response, scripted sequence, or throw.
 * Does NOT use a real HTTP server — the gate calls the dep function directly.
 */
export interface MockDecideServer {
  decide(request: DecideRequest): Promise<DecideResponse>;
  /** Assert: how many times decide was called. */
  callCount: number;
  /** Last request received. */
  lastRequest: DecideRequest | undefined;
  /** All requests received. */
  requests: DecideRequest[];
}

export interface MockDecideOptions {
  /** Canned response to return for every call. */
  response?: DecideResponse;
  /** Scripted sequence of responses (consumed in order; last repeats). */
  sequence?: DecideResponse[];
  /** If set, decide() throws this error instead of returning. */
  throw?: Error;
  /** Override the fail mode accepted contract. Default: FailMode.OPEN for all specs. */
  acceptedFailModeFor?: (spec: {
    failMode: FailMode;
    specificationId: string;
  }) => FailMode;
}

export function createMockDecideServer(
  opts: MockDecideOptions = {},
): MockDecideServer {
  let seqIndex = 0;
  const requests: DecideRequest[] = [];

  return {
    callCount: 0,
    get lastRequest() {
      return requests[requests.length - 1];
    },
    requests,

    async decide(request: DecideRequest): Promise<DecideResponse> {
      requests.push(request);
      this.callCount++;

      if (opts.throw) {
        throw opts.throw;
      }

      if (opts.sequence && opts.sequence.length > 0) {
        const resp =
          opts.sequence[seqIndex] ?? opts.sequence[opts.sequence.length - 1]!;
        if (seqIndex < opts.sequence.length - 1) seqIndex++;
        return resp;
      }

      if (opts.response) {
        return opts.response;
      }

      // Default: permit
      return create(DecideResponseSchema, {
        requestId: request.requestId,
        action: 1, // DecisionAction.PERMIT
      });
    },

    get acceptedFailModeFor() {
      return opts.acceptedFailModeFor ?? (() => FailMode.OPEN as FailMode);
    },
  };
}

/** Helper to build a canned DecideResponse. */
export function makeResponse(
  action: DecisionAction,
  specs: Partial<SpecificationDecision>[] = [],
): DecideResponse {
  return create(DecideResponseSchema, {
    requestId: "mock",
    action,
    specifications: specs.map((s) =>
      create(SpecificationDecisionSchema, {
        specificationId: s.specificationId ?? "spec-1",
        specificationVersion: s.specificationVersion ?? "1.0.0",
        action: s.action ?? 0,
        failMode: s.failMode ?? 0,
        unresolvedReason: s.unresolvedReason,
      }),
    ),
  });
}
