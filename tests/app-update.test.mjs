import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const read = path => readFile(new URL(path, import.meta.url), "utf8");

test("V10 entry installs the home-screen update coordinator without changing app layout", async () => {
  const html = await read("../index.html");
  assert.match(html, /app-update\.js\?v=unified-data-20261223-1/);
  assert.match(html, /id="kline-host"/);
  assert.match(html, /id="logo-frame"/);
  assert.match(html, /id="timeframe-frame"/);
  assert.match(html, /id="rolling-cards-frame"/);
});

test("release checker bypasses HTTP cache and checks on launch and foreground", async () => {
  const source = await read("../app-update.js");
  assert.match(source, /cache:\s*"no-store"/);
  assert.match(source, /registration\.update\(\)/);
  assert.match(source, /updateViaCache:\s*"none"/);
  assert.match(source, /visibilitychange/);
  assert.match(source, /pageshow/);
  assert.match(source, /sessionStorage\.setItem/);
  assert.match(source, /deferReloadUntilIdle\(latest\)/);
  assert.match(source, /setInterval\(tryReloadWhenIdle, 1000\)/);
  assert.match(source, /state\.known !== true/);
  assert.match(source, /state\.backfillRunning \|\| state\.backfillRetryPending \|\| state\.maintenanceRunning/);
  assert.match(source, /state\.maintenancePending/);
  assert.equal((source.match(/location\.reload\(\)/g) || []).length, 1);
  assert.doesNotMatch(source, /controllerchange|VEGAS_SKIP_WAITING/);
});

test("service worker keeps navigation fresh and isolates app cache from market data", async () => {
  const source = await read("../service-worker.js");
  assert.match(source, /request\.mode !== "navigate"/);
  assert.match(source, /fetch\(request, \{ cache: "no-store" \}\)/);
  assert.match(source, /STATIC_DESTINATIONS/);
  assert.match(source, /version\.json/);
  assert.doesNotMatch(source, /indexedDB|deleteDatabase|localStorage\.clear/);
  assert.doesNotMatch(source, /skipWaiting|VEGAS_SKIP_WAITING/);
});

test("release marker matches deployed client version", async () => {
  const marker = JSON.parse(await read("../version.json"));
  const updater = await read("../app-update.js");
  const worker = await read("../service-worker.js");
  assert.equal(marker.version, "unified-data-20261223-1");
  assert.match(updater, new RegExp(marker.version));
  const runtime = await read("../modules/v10-runtime.js");
  assert.match(runtime, /get maintenanceState\(\)/);
  assert.match(runtime, /backfillRunning:backfillState\.running/);
  assert.match(runtime, /backfillRetryPending:backfillState\.retryPending/);
  assert.match(runtime, /backfillRetryAt:backfillState\.retryAt/);
  assert.match(runtime, /maintenanceRunning:maintenanceState\.running/);
  assert.match(runtime, /maintenancePending:maintenanceState\.pendingRun/);
  assert.match(worker, new RegExp(marker.version));
});
