import test from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";

const runtime = await readFile(new URL("../modules/v10-runtime.js", import.meta.url), "utf8");
const controller = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");

test("page resume restores live updates and runs the lifecycle backfill once without reconnect routing", () => {
  assert.match(runtime, /let backfill=null,maintenance=null,subscriptionManager=null;/);
  const resume = runtime.match(/function resumeRuntime\(\)\{[^}]*\}/)?.[0] || "";
  assert.ok(resume, "runtime resume handler must remain explicit");
  assert.ok(resume.indexOf("maintenance.resume()") < resume.indexOf("subscriptionManager?.resume()"));
  assert.doesNotMatch(runtime, /suppressResumeResync|websocket-reconnect/);
  assert.match(runtime, /onResync:\(\)=>\{void data\.resyncLatest\(\)\}/,
    "WebSocket reconnect must run latest-only calibration, not another historical backfill path");
  assert.match(controller, /async function resyncLatest\(\)/);
});

test("EMA cache failures do not trigger K-line history scans", () => {
  const routing = runtime.match(/onState:s=>\{\(data\?\.publishState\|\|seriesState\.apply\)\(s\);if\(s\.status==="request-failed"[\s\S]*?\}\}\);/)?.[0] || "";
  assert.ok(routing, "controller state routing must remain explicit");
  assert.doesNotMatch(routing, /s\.status==="ema-cache-write-failed"\)\s*&&!destroyed/);
  assert.match(routing, /s\.status==="cache-integrity-mismatch"/);
  assert.match(routing, /s\.status==="realtime-write-verification-failed"/);

  assert.match(controller, /onState\(\{status:"ema-cache-write-failed"[^}]*repairRequired:true\}\);\s*void queueEmaRepair\(key,error\)/);
  assert.match(controller, /function queueEmaRepair\(/);
  assert.match(controller, /function runEmaRepairQueue\(/);
});
