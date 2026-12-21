import test from "node:test";
import assert from "node:assert/strict";
import { EMA_PERIODS, calculateVegasEma } from "../kline/ema-engine.js";
import { calculateEmaRows, expectedLatestCandleTimestamp } from "../kline/gate-kline-controller.js";

const TIMEFRAMES = ["15m", "30m", "1H", "4H", "6H"];
const STEP_SECONDS = { "15m": 900, "30m": 1800, "1H": 3600, "4H": 14400, "6H": 21600 };

test("unclosed candles never enter EMA calculations for any supported timeframe", () => {
  const now = Date.parse("2026-12-06T12:34:56Z");
  for (const timeframe of TIMEFRAMES) {
    const step = STEP_SECONDS[timeframe];
    const latestClosed = expectedLatestCandleTimestamp(timeframe, now);
    const closedRows = Array.from({ length: 700 }, (_, index) => ({
      t: latestClosed - (699 - index) * step,
      o: 100 + index,
      h: 103 + index,
      l: 99 + index,
      c: 101 + index * 0.25,
      v: 10
    }));
    const provisionalRows = [
      { t: latestClosed + step, o: 9000, h: 9999, l: 8000, c: 9500, v: 99 },
      { t: latestClosed + 2 * step, o: 1, h: 9999, l: 0.1, c: 0.2, v: 99 }
    ];
    const rows = [...closedRows, ...provisionalRows];
    const actual = calculateEmaRows(rows, timeframe, now);
    const expected = calculateVegasEma(closedRows);

    for (const period of EMA_PERIODS) {
      const actualValues = actual.get(period);
      const expectedValues = expected.get(period);
      assert.equal(actualValues.length, rows.length, timeframe + " EMA" + period + " output length");
      for (let index = 0; index < closedRows.length; index++) {
        const a = actualValues[index], e = expectedValues[index];
        if (Number.isNaN(e)) assert.ok(Number.isNaN(a), timeframe + " EMA" + period + " seed boundary");
        else assert.ok(Math.abs(a - e) <= Math.max(1e-10, Math.abs(e) * 1e-10), timeframe + " EMA" + period + " closed value at " + index);
      }
      const lastClosedValue = expectedValues.at(-1);
      for (let index = closedRows.length; index < rows.length; index++) {
        if (Number.isFinite(lastClosedValue)) assert.equal(actualValues[index], lastClosedValue, timeframe + " EMA" + period + " must carry the last closed value");
        else assert.ok(Number.isNaN(actualValues[index]), timeframe + " EMA" + period + " must remain unavailable before its seed");
      }
    }

    const changedProvisional = rows.map((row, index) => index < closedRows.length ? row : { ...row, c: row.c * 1000000 });
    const recalculated = calculateEmaRows(changedProvisional, timeframe, now);
    for (const period of EMA_PERIODS) {
      assert.deepEqual(
        Array.from(recalculated.get(period), value => Number.isNaN(value) ? null : value),
        Array.from(actual.get(period), value => Number.isNaN(value) ? null : value),
        timeframe + " EMA" + period + " must be independent of unclosed candle prices"
      );
    }
  }
});
