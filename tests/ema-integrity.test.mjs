import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { EMA_PERIODS, calculateVegasEma, seedEmaValue, advanceEmaValue } from "../kline/ema-engine.js";

test("all seven EMA periods use SMA seed and the standard recursive EMA formula", () => {
  const rows = Array.from({ length: 700 }, (_, i) => ({ t: (i + 1) * 3600, c: 100 + i * 0.25 + (i % 7) }));
  const calculated = calculateVegasEma(rows);
  assert.deepEqual([...calculated.keys()], [...EMA_PERIODS]);
  for (const period of EMA_PERIODS) {
    const values = calculated.get(period);
    assert.ok(Number.isNaN(values[period - 2]));
    assert.equal(values[period - 1], seedEmaValue(rows, period));
    for (let i = period; i < rows.length; i++) {
      assert.ok(Math.abs(values[i] - advanceEmaValue(rows[i].c, values[i - 1], period)) < 1e-10);
    }
  }
});

test("shorter EMA periods are not blocked by the longest configured period", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  const readiness = source.match(/function isEmaSourceReady\(snapshot,rows,tf,now=Date\.now\(\)\)\{[\s\S]*?\n\}/);
  assert.ok(readiness, "local EMA readiness predicate must exist");
  assert.match(readiness[0], /closedCount>=Math\.min\(\.\.\.EMA_PERIODS\)/);
  assert.doesNotMatch(readiness[0], /closedCount>=Math\.max\(\.\.\.EMA_PERIODS\)/);
});

test("REST render cannot mistake a boolean verification flag for EMA value arrays", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /hasEma=!!emaValues&&typeof emaValues==="object"&&!Array\.isArray\(emaValues\)/);
  assert.doesNotMatch(source, /if\(!complete\|\|!emaValues/);
  assert.match(source, /async function verifyLatestEma\(key,rows,db\)\{[\s\S]*?return readEmaSeries\(key,rows,db\)/);
  assert.match(source, /const db=await getDB\(\),verifiedEma=emaResult\.updated&&db\?await verifyLatestEma\(key,persistedRows,db\):null/);
  assert.match(source, /const emaDB=await getDB\(\),verifiedEma=emaResult\.updated&&emaDB\?await verifyLatestEma\(key,repaired,emaDB\):null/);
});

test("incremental EMA corruption triggers a full-series rebuild before success", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /let verified=await readEmaSeries\(key,sourceRows,db\)/);
  assert.match(source, /if\(!verified&&!full\)\{[\s\S]*?result=await ensureEmaSeries\(key,sourceRows,db\)/);
  assert.match(source, /if\(!verified\)throw new Error\(\"EMA full-series independent verification failed\"\)/);
});

test("diagnostics validate EMA record identity, closed-source signature and latest snapshot", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /emaMeta\.valid===true/);
  assert.match(source, /sameCandleSnapshot\(emaMeta\.newestCandleSnapshot,rows\.at\(-1\)\)/);
  assert.match(source, /emaMeta\.closedSourceSignature===closedEmaSourceSignature\(rows,task\.timeframe\)/);
  assert.match(source, /record\.id!==task\.key\+\"\|\"\+candle\.t\|\|record\.series!==task\.key/);
  assert.match(source, /record\.valueSignature!==emaRecordSignature\(record\)/);
});


// Formal EMA eligibility requires a verified exchange-history boundary, not just local continuity.
test("EMA calculation readiness requires a valid exchange-boundary proof", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  const ready = source.match(/function isEmaHistoryReady\(snapshot,rows,tf,now=Date\.now\(\)\)\{[\s\S]*?\n\}/);
  assert.ok(ready, "EMA readiness predicate must exist");
  assert.match(ready[0], /snapshot\.cacheMode==="indexeddb"/);
  assert.match(ready[0], /snapshot\.historyBoundaryReached===true/);
  assert.match(ready[0], /snapshot\.historyComplete===true/);
  assert.match(ready[0], /isValidHistoryBoundaryProof\(snapshot\.historyBoundaryProof/);
  assert.match(ready[0], /isHistoryCacheConsistent\(snapshot,valid,tf\)/);
  assert.match(ready[0], /isHistorySnapshotVerified\(snapshot,valid,tf,now\)/);
  assert.match(ready[0], /findCandleGaps\(valid,tf\)\.length===0/);
  assert.match(ready[0], /hasLatestCoverage\(valid,tf,now\)/);
  const lifecycle = source.match(/export function getEmaReadiness\(snapshot,rows,tf,now=Date\.now\(\)\)\{[\s\S]*?\n\}/);
  assert.ok(lifecycle, "all EMA consumers must share one readiness classifier");
  assert.match(lifecycle[0], /isEmaSourceReady\(snapshot,rows,tf,now\)/);
  assert.match(lifecycle[0], /isEmaHistoryReady\(snapshot,rows,tf,now\)/);
  assert.match(lifecycle[0], /"unavailable"/);
  assert.match(lifecycle[0], /"provisional"/);
  assert.match(lifecycle[0], /"verified"/);
  assert.match(source, /isEmaRestoreSourceReady\(historyMeta,rows,tf\)/,
    "contiguous local history may provide provisional EMA while independent backfill continues");
  assert.match(source, /getEmaReadiness\(snapshot,sourceRows,tf\)==="unavailable"/);
  assert.match(source, /getEmaReadiness\(snapshot,rows,tf\)==="unavailable"/);
});

test("backfill defers EMA while the exchange-history boundary is unconfirmed", async () => {
  const source = await readFile(new URL("../kline/backfill/v9-backfill-system.js", import.meta.url), "utf8");
  const localBranch = source.match(/if\(!boundary\)\{[\s\S]*?boundaryCandidatePending/);
  assert.ok(localBranch, "local-history branch must persist before returning");
  assert.match(localBranch[0], /verifySeries\(task\)/);
  assert.match(localBranch[0], /emaDeferred/);
  assert.match(source, /historyBoundaryReached:true[\s\S]*?historyComplete:true[\s\S]*?verifySeries\(task\)/);
});

test("renderer preserves the current EMA overlay when an update has no verified EMA payload", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  const render = source.match(/function render\(rows,[\s\S]*?\n\s*async function repairGaps/);
  assert.ok(render, "controller renderer must exist");
  assert.doesNotMatch(render[0], /setVegasEmaCandles\?\.\(\[\],\{\}\)/,
    "routine renders must not clear an existing EMA overlay");
  assert.match(source, /if\(cachedRows\.length\)render\(candles,token,tf,cachedEma\|\|null,false,false\)/,
    "a symbol/timeframe switch renders only the target series cache and its matching EMA");
  assert.match(source, /if\(!latestEma\)frame\?\.contentWindow\?\.setVegasEmaCandles\?\.\(\[\],\{\}\)/,
    "fallback recovery clears the old overlay only when target EMA cannot be restored");
  assert.match(source, /if\(cachedRows\.length\)render\(candles,token,tf,cachedEma\|\|null,false,false\)/,
    "the target series is rendered with its own cached EMA");
  assert.doesNotMatch(render[0], /!complete\|\|!emaValues/);
});

test("EMA cache update distinguishes updated, deferred and failed outcomes", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  const update = source.match(/async function updateEmaCache\([\s\S]*?\n\s*async function persistEmaRepairTask/);
  assert.ok(update, "EMA cache update function must exist");
  assert.match(update[0], /status:"updated",updated:true,deferred:false/);
  assert.match(update[0], /status:"deferred",updated:false,deferred:true/);
  assert.match(update[0], /status:"failed",updated:false,deferred:false/);
  assert.doesNotMatch(source, /if\(!await updateEmaCache\(/,
    "callers must not interpret an object result as a boolean");
  assert.match(source, /emaResult\.status==="failed"/);
  assert.match(source, /emaResult\.deferred/);
});

test("EMA overlay never calculates or carries forward local fallback values", async () => {
  const source = await readFile(new URL("../kline/v9-vegas-ema.js", import.meta.url), "utf8");
  assert.match(source, /^import \{ EMA_DEFS \} from "\.\/ema-engine\.js\?v=/m,
    "overlay must import only the central EMA definitions, not a calculation helper");
  assert.doesNotMatch(source, /\bcalculateEmaFrom\b|\bcalculateEma\b|\bcalculateVegasEma\b/,
    "overlay must not retain or export independent EMA calculation APIs");
  const setCandles = source.match(/function setCandles\([\s\S]*?\n\s*function setEmaValues/);
  assert.ok(setCandles, "overlay setCandles method must exist");
  assert.doesNotMatch(setCandles[0], /calculateEmaFrom/,
    "overlay must not calculate EMA from an unverified candle subset");
  assert.match(setCandles[0], /EMA_DEFS\.every/);
  const setEmaValues = source.match(/function setEmaValues\([\s\S]*?\n\s*function renderNow/);
  assert.ok(setEmaValues, "overlay setEmaValues method must exist");
  assert.doesNotMatch(setEmaValues[0], /local=emas|get\(def\.period\).*set\(/,
    "new EMA input must not inherit prior locally-held values");
  assert.match(setEmaValues[0], /EMA_DEFS\.every/);
});

test("EMA cache rows are signed and routine reads avoid redundant full-history recalculation", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /EMA_VERSION=5/);
  assert.match(source, /record\.valueSignature=emaRecordSignature\(record\)/);
  assert.match(source, /output\.valueSignature=emaRecordSignature\(output\)/);
  const read = source.match(/async function readEmaSeries\(key,rows,db,verifyCalculation=false\)\{[\s\S]*?\n\}/);
  assert.ok(read, "EMA cache reader must expose an explicit full-calculation verification mode");
  assert.match(read[0], /record\?\.valueSignature!==emaRecordSignature\(record\)/);
  assert.match(read[0], /if\(verifyCalculation\)\{[\s\S]*calculateEmaRows/);
  const rebuild = source.match(/async function ensureEmaSeries\(key,rows,db\)\{[\s\S]*?\n\}/);
  assert.ok(rebuild);
  assert.match(rebuild[0], /readEmaSeries\(key,rows,db,true\)/,
    "full rebuild/reuse path must retain independent formula verification");
});

