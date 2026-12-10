import test from "node:test";
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";

const runtime = await readFile(new URL("../modules/v9-runtime.js", import.meta.url), "utf8");
const controller = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");

test("page resume runs one maintenance scan and suppresses its matching websocket resync", () => {
  assert.match(runtime, /let backfill=null,maintenance=null,subscriptionManager=null,suppressResumeResync=false;/);
  const resume = runtime.match(/function resumeRuntime\(\)\{[^}]*\}/)?.[0] || "";
  assert.ok(resume, "runtime resume handler must remain explicit");
  assert.ok(resume.indexOf("suppressResumeResync=true") < resume.indexOf("maintenance.resume()"));
  assert.ok(resume.indexOf("maintenance.resume()") < resume.indexOf("subscriptionManager?.resume()"));

  const resyncStart = runtime.indexOf("onResync:");
  const resyncEnd = runtime.indexOf(",onState:", resyncStart);
  const resync = runtime.slice(resyncStart, resyncEnd);
  assert.ok(resyncStart >= 0 && resyncEnd > resyncStart, "websocket resync handler must remain explicit");
  assert.match(resync, /if\(suppressResumeResync\)\{suppressResumeResync=false;return;\}/);
  assert.match(resync, /maintenance\?\.run\("websocket-reconnect"\)/);
});

test("EMA cache failures do not trigger K-line history scans", () => {
  const routing = runtime.match(/onState:s=>\{if\(s\.status==="request-failed"[\s\S]*?\}\}\);/)?.[0] || "";
  assert.ok(routing, "controller state routing must remain explicit");
  assert.doesNotMatch(routing, /s\.status==="ema-cache-write-failed"\)\s*&&!destroyed/);
  assert.match(routing, /s\.status==="cache-integrity-mismatch"/);
  assert.match(routing, /s\.status==="realtime-write-verification-failed"/);

  assert.match(controller, /onState\(\{status:"ema-cache-write-failed"[^}]*repairRequired:true\}\);\s*void queueEmaRepair\(key,error\)/);
  assert.match(controller, /function queueEmaRepair\(/);
  assert.match(controller, /function runEmaRepairQueue\(/);
});
