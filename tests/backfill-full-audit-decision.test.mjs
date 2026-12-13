import test from "node:test";
import assert from "node:assert/strict";
import { shouldRunFullHistoryAudit } from "../kline/backfill/v10-backfill-system.js";

test("ordinary internal candle gaps use targeted repair without a full-history download", () => {
  assert.equal(shouldRunFullHistoryAudit({metadataCountMismatch:true,internalGapCount:2}), false);
  assert.equal(shouldRunFullHistoryAudit({internalGapCount:1}), false);
});

test("actual cache corruption still requires a full-history audit", () => {
  assert.equal(shouldRunFullHistoryAudit({invalidRowCount:1,internalGapCount:1}), true);
  assert.equal(shouldRunFullHistoryAudit({rowKeyMismatch:true}), true);
  assert.equal(shouldRunFullHistoryAudit({metadataBoundsMismatch:true}), true);
  assert.equal(shouldRunFullHistoryAudit({metadataCountMismatch:true,internalGapCount:0}), true);
});

test("an explicitly requested source audit remains available", () => {
  assert.equal(shouldRunFullHistoryAudit({forceSourceAudit:true}), true);
});
