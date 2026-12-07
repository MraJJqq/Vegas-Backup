import test from "node:test";
import assert from "node:assert/strict";
import { isValidHistoryBoundaryProof } from "../kline/history-boundary-proof.js";

test("accepts only a structurally valid v1 epoch-floor proof", () => {
  const key = "gate-usdt:SIM_USDT:D";
  const proof = {
    version: 1, seriesKey: key, timeframe: "D", oldestTimestamp: 57600,
    method: "epoch-floor-reached", verifiedAt: Date.now(),
    probeWindows: [], emptyWindows: 0
  };
  const context = { key, timeframe: "D", oldestTimestamp: 57600, status: proof.method };
  assert.equal(isValidHistoryBoundaryProof(proof, context), true);
  assert.equal(isValidHistoryBoundaryProof({ ...proof, method: "gate-api-empty-multi-window-confirmed" }, context), false);
  assert.equal(isValidHistoryBoundaryProof({ ...proof, oldestTimestamp: 86400 }, { ...context, oldestTimestamp: 86400 }), false);
  assert.equal(isValidHistoryBoundaryProof({ ...proof, probeWindows: [{ from: 1, to: 0 }] }, context), false);
  assert.equal(isValidHistoryBoundaryProof({ ...proof, emptyWindows: 2 }, context), false);
  assert.equal(isValidHistoryBoundaryProof({ ...proof, seriesKey: "another-series" }, context), false);
  assert.equal(isValidHistoryBoundaryProof({ ...proof, verifiedAt: 0 }, context), false);
});

test("rejects malformed legacy v1 Gate-empty proofs instead of preserving them", () => {
  const key = "gate-usdt:SIM_USDT:1H", oldest = 3600;
  const proof = {
    version: 1, seriesKey: key, timeframe: "1H", oldestTimestamp: oldest,
    method: "gate-api-empty-multi-window-confirmed", verifiedAt: Date.now(),
    probeWindows: [], emptyWindows: 2
  };
  assert.equal(isValidHistoryBoundaryProof(proof, {
    key, timeframe: "1H", oldestTimestamp: oldest, status: proof.method
  }), false);
});
