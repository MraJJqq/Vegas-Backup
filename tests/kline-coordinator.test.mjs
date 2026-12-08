import test from "node:test";
import assert from "node:assert/strict";
import { withKlineSeriesLock } from "../kline/series-coordinator.js";

test("same-series mutations serialize while different series proceed independently", async () => {
  const events=[];
  let releaseFirst;
  const gate=new Promise(resolve=>{releaseFirst=resolve});
  const first=withKlineSeriesLock("gate-usdt:SIM_USDT:1H",async()=>{events.push("first-start");await gate;events.push("first-end")});
  const second=withKlineSeriesLock("gate-usdt:SIM_USDT:1H",async()=>{events.push("second-start");events.push("second-end")});
  const other=withKlineSeriesLock("gate-usdt:OTHER_USDT:1H",async()=>{events.push("other-start");events.push("other-end")});
  await other;
  assert.deepEqual(events,["first-start","other-start","other-end"]);
  releaseFirst();
  await Promise.all([first,second]);
  assert.deepEqual(events,["first-start","other-start","other-end","first-end","second-start","second-end"]);
});

test("a failed mutation releases the series lock for the next operation", async () => {
  await assert.rejects(withKlineSeriesLock("gate-usdt:FAIL_USDT:4H",async()=>{throw new Error("expected")}),/expected/);
  assert.equal(await withKlineSeriesLock("gate-usdt:FAIL_USDT:4H",async()=>"recovered"),"recovered");
});
