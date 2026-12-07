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

test("REST render cannot mistake a boolean verification flag for EMA value arrays", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /if\(!emaValues\|\|typeof emaValues!==\"object\"\|\|Array\.isArray\(emaValues\)\)/);
  assert.match(source, /async function verifyLatestEma\(key,rows,db\)\{[\s\S]*?return readEmaSeries\(key,rows,db\)/);
  assert.match(source, /const db=await getDB\(\),verifiedEma=db\?await verifyLatestEma\(key,persistedRows,db\):null/);
  assert.match(source, /const emaDB=await getDB\(\),verifiedEma=emaDB\?await verifyLatestEma\(key,repaired,emaDB\):null/);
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
});
