import { create } from "@bufbuild/protobuf";
import type {
  DecideRequest,
  DecideResponse,
  SpecificationDecision,
  DecisionAction,
} from "../../src/generated";
import {
  DecideResponseSchema,
  SpecificationDecisionSchema,
} from "../../src/generated";

/**
 * A DecideResponse the gate unit tests supply directly. There is no Decide
 * RPC server and no socket: the gate's `decide` dependency resolves to this
 * message, or rejects with the supplied error.
 */
export interface SuppliedDecision {
  decide(request: DecideRequest): Promise<DecideResponse>;
  callCount: number;
  lastRequest: DecideRequest | undefined;
}

export function supplyDecision(
  opts: {
    response?: DecideResponse;
    throw?: Error;
  } = {},
): SuppliedDecision {
  const requests: DecideRequest[] = [];
  return {
    get callCount() {
      return requests.length;
    },
    get lastRequest() {
      return requests[requests.length - 1];
    },
    async decide(request: DecideRequest): Promise<DecideResponse> {
      requests.push(request);
      if (opts.throw !== undefined) throw opts.throw;
      if (opts.response === undefined) {
        throw new Error("test supplied no DecideResponse");
      }
      return opts.response;
    },
  };
}

/** Helper to build a DecideResponse the gate reads instead of a transport. */
export function makeResponse(
  action: DecisionAction,
  specs: Partial<SpecificationDecision>[] = [],
): DecideResponse {
  return create(DecideResponseSchema, {
    requestId: "mock",
    action,
    specifications: specs.map((spec) =>
      create(SpecificationDecisionSchema, {
        specificationId: spec.specificationId ?? "spec-1",
        specificationVersion: spec.specificationVersion ?? "1.0.0",
        action: spec.action ?? 0,
        failMode: spec.failMode ?? 0,
        unresolvedReason: spec.unresolvedReason,
      }),
    ),
  });
}
