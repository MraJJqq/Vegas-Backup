import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { EMA_PERIODS, calculateVegasEma, seedEmaValue, advanceEmaValue } from "../kline/ema-engine.js";
import { closedEmaSourceSignature, isEmaCacheMetadataCompatible, expectedLatestCandleTimestamp } from "../kline/gate-kline-controller.js";


test("EMA cache remains reusable while only the in-progress candle changes", () => {
  const step = 3600, latestClosed = expectedLatestCandleTimestamp("1H"), latestOpen = latestClosed + step;
  const rows = Array.from({ length: 20 }, (_, i) => {
    const t = latestOpen - (19 - i) * step, c = 100 + i;
    return { t, o: c, h: c + 1, l: c - 1, c, v: 10 };
  });
  const meta = {
    candleCount: rows.length, oldestTimestamp: rows[0].t, newestTimestamp: rows.at(-1).t,
    newestClose: rows.at(-1).c, newestCandleSnapshot: { ...rows.at(-1) },
    closedSourceSignature: closedEmaSourceSignature(rows, "1H")
  };
  const changedOpen = rows.map(row => ({ ...row }));
  changedOpen.at(-1).c += 3;
  changedOpen.at(-1).h += 3;
  changedOpen.at(-1).v += 5;
  assert.equal(isEmaCacheMetadataCompatible(meta, changedOpen, "1H"), true,
    "open-candle price/volume changes must not invalidate closed-candle EMA cache");
  const changedClosed = changedOpen.map(row => ({ ...row }));
  changedClosed.at(-2).c += 1;
  assert.equal(isEmaCacheMetadataCompatible(meta, changedClosed, "1H"), false,
    "a closed-candle close correction must invalidate EMA cache");
});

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
  assert.match(source, /if\(!verified&&!full\)\{[\s\S]*?result=await ensureEmaSeries\(key,sourceRows,db,snapshot\)/);
  assert.match(source, /if\(!verified\)throw new Error\(\"EMA full-series independent verification failed\"\)/);
});

test("diagnostics validate EMA record identity, closed-source signature and latest snapshot", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /emaMeta\.valid===true/);
  assert.match(source, /isEmaCacheMetadataCompatible\(emaMeta,rows,task\.timeframe\)/);
  assert.match(source, /meta\.closedSourceSignature!==closedEmaSourceSignature\(valid,tf\)/);
  assert.match(source, /isClosedCandle\(candle,task\.timeframe\)&&record\.sourceClose!==candle\.c/);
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
  assert.match(source, /isEmaCacheReadSourceReady\(rows,tf\)/,
    "cached EMA integrity is checked independently of current history metadata");
  assert.match(source, /getEmaReadiness\(snapshot,sourceRows,tf\)!=="verified"/,
    "provisional history must never authorize a new EMA calculation");
  assert.match(source, /getEmaReadiness\(snapshot,rows,tf\)!=="verified"/,
    "full rebuilds must independently enforce verified history eligibility");
  assert.match(source, /isValidHistoryBoundaryProof\(meta\.historyBoundaryProof/);
  assert.match(source, /meta\?\.version===5&&isEmaHistoryReady\(historyMeta,rows,tf\)/);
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
  assert.match(source, /if\(cachedRows\.length\)render\(candles,token,tf,null,false,false\)/,
    "cached K-line paints first; matching cached EMA attaches asynchronously");
  assert.match(render[0], /displayedEmaKey===seriesKey/,
    "last-known-good EMA may only be reused for the same symbol/timeframe identity");
  assert.match(render[0], /if\(!sameEmaSeries\)\{w\.setVegasEmaCandles\?\.\(\[\],\{\},false\)/,
    "a different series must not inherit the previous series EMA overlay");
  assert.doesNotMatch(source, /if\(!latestEma\)frame\?\.contentWindow\?\.setVegasEmaCandles/);
  assert.match(source, /render\(candles,token,tf,cachedEma,false,false\)/,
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
  assert.match(source, /EMA_VERSION=6/);
  assert.match(source, /record\.valueSignature=emaRecordSignature\(record\)/);
  assert.match(source, /output\.valueSignature=emaRecordSignature\(output\)/);
  const read = source.match(/async function readEmaSeries\(key,rows,db,verifyCalculation=false\)\{[\s\S]*?\n\}/);
  assert.ok(read, "EMA cache reader must expose an explicit full-calculation verification mode");
  assert.match(read[0], /record\?\.valueSignature!==emaRecordSignature\(record\)/);
  assert.match(read[0], /cacheProofValid=meta\?\.version===EMA_VERSION&&isValidHistoryBoundaryProof/);
  assert.match(read[0], /legacyProofValid=meta\?\.version===5&&isEmaHistoryReady/);
  assert.match(read[0], /if\(verifyCalculation\)\{[\s\S]*calculateEmaRows/);
  const rebuild = source.match(/async function ensureEmaSeries\(key,rows,db,snapshot=null\)\{[\s\S]*?\n\}/);
  assert.ok(rebuild);
  assert.match(rebuild[0], /readEmaSeries\(key,rows,db,true\)/,
    "full rebuild/reuse path must retain independent formula verification");
});

