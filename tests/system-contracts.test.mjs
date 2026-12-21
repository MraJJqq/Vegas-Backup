import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { captureViewportState, migrateLegacyViewportState, normalizeViewportState, resolveViewportRight, VIEWPORT_STORAGE_KEY } from "../kline/v10-viewport-state.js";

await import("../modules/shared/instrument-catalog.js");
const { INSTRUMENTS, GATE_CONTRACTS } = await import("../modules/shared/universe-v10.js");
const root = new URL("../", import.meta.url);
const source = path => readFile(new URL(path, root), "utf8");

test("rolling cards start paused by default", async () => {
  const cards = await source("cards/rolling-cards.js");
  assert.match(cards, /var paused=true;/);
});

test("backfill skips completed history and performs source verification only when required", async () => {
  const backfill = await source("kline/backfill/v10-backfill-system.js");
  assert.match(backfill, /let forceFullHistoryAudit=forceSourceAudit;/);
  assert.match(backfill, /shouldRunFullHistoryAudit\(\{invalidRowCount:invalidRawRows\.length,rowKeyMismatch,metadataBoundsMismatch,metadataCountMismatch,internalGapCount\}\)/);
  assert.doesNotMatch(backfill, /HISTORY_SOURCE_AUDIT_INTERVAL|Date\.now\(\)-meta\.fullHistoryGateVerifiedAt/);
  assert.match(backfill, /hasVerifiedCompletedHistory/);
  assert.match(backfill, /backfill-series-scan-skipped/);
  assert.doesNotMatch(backfill, /Every backfill patrol verifies the complete persisted local series|24-hour Gate source audit/);
  assert.match(backfill, /function resume\(\)[\s\S]*?start\("resume"\)/);
});

test("legacy V6 viewport state migrates into the V10 key without being discarded", () => {
  const values = new Map([["vegas-v6-kline-viewport-v2", JSON.stringify({ version: 2, barW: 11, anchorTime: 1700000000, anchorOffset: 0.25 })]]);
  const storage = { getItem: key => values.get(key) ?? null, setItem: (key, value) => values.set(key, value), removeItem: key => values.delete(key) };
  const migrated = migrateLegacyViewportState(storage);
  assert.equal(migrated.barW, 11);
  assert.equal(JSON.parse(values.get(VIEWPORT_STORAGE_KEY)).anchorTime, 1700000000);
  assert.equal(values.has("vegas-v6-kline-viewport-v2"), false);
});


test("timeframe switch keeps the shared zoom and reanchors a live-edge view to the newest candle", () => {
  const oldCandles = Array.from({ length: 5 }, (_, i) => ({ t: 1700000000 + i * 3600 }));
  const state = captureViewportState(oldCandles, 4.5, 12);
  const nextCandles = Array.from({ length: 8 }, (_, i) => ({ t: 1700000000 + i * 7200 }));
  const normalized = normalizeViewportState(state);
  assert.equal(normalized.barW, 12);
  assert.equal(normalized.anchorAtLatest, true);
  assert.equal(resolveViewportRight(nextCandles, normalized, 900), 7.5);
});

test("timeframe switch preserves a historical time anchor instead of jumping to the live edge", () => {
  const state = normalizeViewportState({ barW: 10, anchorTime: 1700007200, anchorOffset: 0.25 });
  const candles = Array.from({ length: 8 }, (_, i) => ({ t: 1700000000 + i * 3600 }));
  assert.equal(resolveViewportRight(candles, state, 900), 2.25);
});

test("catalog contains 11 unique instruments", () => {
  assert.equal(INSTRUMENTS.length, 11);
  assert.equal(new Set(INSTRUMENTS.map(item => item.symbol)).size, 11);
});
test("instrument categories are explicit and preserve the existing 7/4 grouping", () => {
  assert.equal(INSTRUMENTS.filter(item => item.category === "美股巨头").length, 7);
  assert.equal(INSTRUMENTS.filter(item => item.category === "核心能源").length, 4);
  assert.ok(INSTRUMENTS.every(item => item.category === "美股巨头" || item.category === "核心能源"));
  for (const item of INSTRUMENTS) {
    assert.equal(GATE_CONTRACTS[item.symbol], item.contract.replace(/USDT$/, "_USDT"));
  }
});

test("cards expose only batch quote updates and direct card ordering", async () => {
  const cards = await source("cards/rolling-cards.js");
  assert.match(cards, /window\.updateQuotes=function/);
  assert.match(cards, /window\.V10_INSTRUMENT_CATALOG/);
  assert.doesNotMatch(cards, /V6_INSTRUMENT_CATALOG/);
  assert.match(cards, /window\.setCardOrder=function/);
  assert.doesNotMatch(cards, /window\.updateQuote\s*=/);
  assert.doesNotMatch(cards, /VEGAS_SET_CARD_ORDER/);
  assert.match(cards, /VEGAS_CARD_INTERACTION/);
  assert.match(cards, /VEGAS_CARD_SELECT/);
  assert.match(cards, /lastX=new Float64Array\(N\),lastY=new Float64Array\(N\),lastScale=new Float64Array\(N\)/);
  assert.match(cards, /if\(tx!==lastX\[i\]\|\|ty!==lastY\[i\]\|\|sc!==lastScale\[i\]\)\{/);
  assert.match(cards, /lastX\[i\]=tx;lastY\[i\]=ty;lastScale\[i\]=sc/);
});

test("background is an independent system and preserves current visual baseline", async () => {
  const html = await source("index.html"), css = await source("background/background.css");
  assert.match(html, /id="background-layer"/);
  assert.match(css, /#background-layer\{[^}]*background:#07110D/);
});
test("all top-level panel geometry is owned by the global full-screen system", async () => {
  const full = await source("assets/css/full-screen-dynamic.css");
  const background = await source("background/background.css");
  assert.ok(full.includes("#background-layer{position:absolute;inset:0;z-index:0;pointer-events:none}"));
  assert.ok(full.includes("--v10-safe-top:env(safe-area-inset-top,0px)"));
  assert.ok(full.includes("#logo-frame{position:fixed;top:var(--v10-safe-top)"));
  assert.ok(full.includes("#timeframe-frame{position:fixed!important;left:calc(2.5vw + var(--v10-safe-left))!important;bottom:calc(5vh + var(--v10-safe-bottom))!important;bottom:calc(5dvh + var(--v10-safe-bottom))!important;"));
  assert.ok(full.includes("left:max(calc(2.5vw + var(--v10-safe-left)),6px)"));
  assert.ok(full.includes("#pd-pen{top:calc(var(--v10-safe-top) + 5vh);top:calc(var(--v10-safe-top) + 5dvh)}"));
  assert.ok(full.includes("#pd-trash{top:calc(var(--v10-safe-top) + 5vh + var(--b)*1.3);top:calc(var(--v10-safe-top) + 5dvh + var(--b)*1.3)}"));
  assert.ok(background.includes("#background-layer{background:#07110D;}"));
  assert.doesNotMatch(background, /position:absolute|inset:0|z-index:/);
  assert.doesNotMatch(full, /#bottom-signal/);
});

test("logo consumes the standalone V10 catalog without V9 module bindings", async () => {
  const logo = await source("modules/logo/logo.js");
  const catalog = await source("modules/shared/instrument-catalog.js");
  const html = await source("modules/logo/logo.html");
  assert.match(catalog, /root\.V10_INSTRUMENT_CATALOG=/);
  assert.match(logo, /globalThis\.V10_INSTRUMENT_CATALOG/);
  assert.match(logo, /CATALOG\.map\(item=>\[item\.symbol/);
  assert.match(logo, /createLifecycleScope/);
  assert.match(logo, /lifecycle\.timeout/);
  assert.match(logo, /ROOT\+entry\[1\]/);
  assert.doesNotMatch(logo, /V9|v9-/);
  assert.match(html, /v10-static-20261210-01/);
  assert.match(html, /v10-local-kline-20261207-01/);
});

test("restored five-period wheel keeps its original geometry, transparent surface and runtime bridge", async () => {
  const html = await source("modules/timeframe-switch/index.html");
  const full = await source("assets/css/full-screen-dynamic.css");
  assert.match(html, /var P=\['𝟏𝐇','𝟐𝐇','𝟒𝐇','𝟖𝐇','𝐃'\]/);
  assert.match(html, /background:transparent!important/);
  assert.match(html, /touch-action:none/);
  assert.match(html, /VEGAS_TIMEFRAME_CHANGE/);
  assert.match(html, /VEGAS_TIMEFRAME_INTERACTION/);
  assert.match(html, /VEGAS_TIMEFRAME_SET/);
  assert.match(html, /requestAnimationFrame\(tick\);\s*\}\)\(\);/);
  assert.doesNotMatch(html, /function wake\(\)/);
  assert.match(full, /--v10-timeframe-ch:clamp\(34px,7vmin,72px\)/);
  assert.match(full, /#timeframe-frame\{[^}]*left:calc\(2\.5vw \+ var\(--v10-safe-left\)\)!important[^}]*bottom:calc\(5dvh \+ var\(--v10-safe-bottom\)\)!important[^}]*z-index:2000!important/);
  assert.match(full, /@supports not\(height:100dvh\)\{#timeframe-frame\{bottom:calc\(5vh \+ var\(--v10-safe-bottom\)\)!important\}\}/);
  assert.doesNotMatch(full, /#timeframe-frame\{[^}]*height:calc\(100vh/);
});

test("K-line host fills the viewport and both canvases share its geometry and viewport", async () => {
  const full = await source("assets/css/full-screen-dynamic.css");
  const view = await source("kline/v10-kline-view.js");
  assert.match(full, /#app\{[^}]*position:relative/);
  assert.match(full, /#kline-host\{[^}]*position:absolute;inset:0;width:100%;height:100%/);
  assert.match(view, /host\.appendChild\(canvas\)/);
  assert.match(view, /host\.appendChild\(overlayCanvas\)/);
  assert.match(view, /observer\.observe\(host\)/);
  assert.match(view, /overlay\.setView\(viewport\(\)\)/);
  assert.match(view, /if\(!n\)\{ctx\.setTransform\(dpr,0,0,dpr,0,0\);ctx.clearRect\(0,0,W,H\);return;\}/);
});

test("lifecycle scope disposes owned resources once, including child scopes", async () => {
  const { createLifecycleScope } = await import("../modules/shared/lifecycle.js");
  const parent = createLifecycleScope();
  let disposed = 0;
  const release = parent.own(() => disposed++);
  const child = parent.child();
  child.own(() => disposed++);
  release(); parent.destroy(); parent.destroy();
  assert.equal(disposed, 2);
  assert.equal(parent.disposed, true);
  assert.equal(child.disposed, true);
});

test("page lifecycle suspends and resumes once across visibility and BFCache events", async () => {
  const { createPageLifecycle } = await import("../modules/shared/page-lifecycle-v10.js");
  const documentRef = new EventTarget(), windowRef = new EventTarget();
  documentRef.hidden = false;
  let suspended = 0, resumed = 0;
  const lifecycle = createPageLifecycle({
    documentRef, windowRef,
    onSuspend: () => suspended++, onResume: () => resumed++
  });
  documentRef.hidden = true;
  documentRef.dispatchEvent(new Event("visibilitychange"));
  documentRef.dispatchEvent(new Event("visibilitychange"));
  documentRef.hidden = false;
  documentRef.dispatchEvent(new Event("visibilitychange"));
  const hide = new Event("pagehide");
  Object.defineProperty(hide, "persisted", { value: true });
  windowRef.dispatchEvent(hide);
  windowRef.dispatchEvent(new Event("pageshow"));
  assert.equal(suspended, 2);
  assert.equal(resumed, 2);
  lifecycle.destroy();
  assert.equal(lifecycle.isSuspended(), true);
});


test("operating-flow documentation matches the current catalog and card interfaces", async () => {
  const docs = await source("OPERATING-FLOWS.md").catch(() => source("docs/SIX-SYSTEMS.md"));
  assert.match(docs, /modules\/shared\/instrument-catalog\.js/);
  assert.match(docs, /modules\/shared\/universe-v10\.js/);
  assert.doesNotMatch(docs, /gate-universe\.js/);
  assert.match(docs, /window\.updateQuotes/);
  assert.match(docs, /window\.setCardOrder/);
  assert.doesNotMatch(docs, /updateQuote\s*\/\s*updateQuotes/);
});

test("restored drawing tools preserve last-release controls and rotation pointer cancellation", async () => {
  const runtime = await source("modules/v10-runtime.js");
  const full = await source("assets/css/full-screen-dynamic.css");
  const drawing = await source("modules/drawing-tools/v10-drawing-tools.js");
  assert.match(runtime, /drawingLayoutRefreshSecond=lifecycle\.animationFrame/);
  assert.match(runtime, /screen\?\.orientation/);
  assert.match(runtime, /function resumeRuntime\(\)[\s\S]*?refreshDrawingLayout\(\)/);
  assert.match(drawing, /class="pd-btn" id="pd-pen"/);
  assert.match(drawing, /class="pd-btn off" id="pd-trash"/);
  assert.match(drawing, /const WIDTH=9,HOLD_MS=450,COLOR=\[252,245,85\]/);
  assert.match(drawing, /function cancelInteractionPointers\(\)/);
  assert.match(drawing, /window\.addEventListener\("orientationchange",cancelInteractionPointers\)/);
  assert.match(full, /#v10-drawing-tools\{[^}]*z-index:2500!important/);
  assert.match(full, /\.pd-btn\{--b:clamp\(44px,/);
});

test("responsive layout contracts retain dynamic viewport and safe-area handling", async () => {
  const full = await source("assets/css/full-screen-dynamic.css");
  const cards = await source("cards/rolling-cards.css");
  assert.match(full, /100dvh/);
  assert.match(full, /safe-area-inset/);
  assert.match(full, /orientation|landscape|portrait/i);
  assert.match(cards, /ResizeObserver|touch-action|pointer-events|overflow/i);
});


test("K-line touch gestures retain pan, pinch zoom and host interaction locking", async () => {
  const view = await source("kline/v10-kline-view.js");
  assert.match(view, /pointerdown/);
  assert.match(view, /pointermove/);
  assert.match(view, /startPinch/);
  assert.match(view, /updatePinch/);
  assert.match(view, /interaction\("kline-pointer",true\)/);
  assert.match(view, /interaction\("kline-pointer",false\)/);
});

test("all 11 catalog logos resolve to real local SVG assets", async () => {
  for (const item of INSTRUMENTS) {
    assert.ok(item.logo && item.logoGroup, `missing logo mapping for ${item.symbol}`);
    const svg = await source(`assets/logos/${item.logoGroup}/${item.logo}.svg`);
    assert.match(svg, /<svg[\s>]/i);
  }
});

test("timeframe iframe forwards K-line navigation and rotation pause keys to the host runtime", async () => {
  const runtime = await source("modules/v10-runtime.js");
  const timeframe = await source("modules/timeframe-switch/index.html");
  assert.match(timeframe, /k==='ArrowLeft'\|\|k==='ArrowRight'\|\|e\.code==='Space'/);
  assert.match(timeframe, /type:'VEGAS_KEYBOARD_ACTION'/);
  assert.match(timeframe, /parent\.postMessage/);
  assert.match(runtime, /event\.data\?\.type==="VEGAS_KEYBOARD_ACTION"/);
  assert.match(runtime, /key==="ArrowLeft"\|\|key==="ArrowRight"/);
  assert.match(runtime, /key==="Space"/);
  assert.match(runtime, /event\.source===timeframeFrame\?\.contentWindow/);
});

test("host, cards, timeframe and Logo retain their message integration contracts", async () => {
  const runtime = await source("modules/v10-runtime.js");
  const cards = await source("cards/rolling-cards.js");
  const timeframe = await source("modules/timeframe-switch/index.html");
  const logo = await source("modules/logo/logo.js");
  assert.match(runtime, /event\.origin!==location\.origin/);
  assert.match(runtime, /vegas-v9-selected-timeframe/);
  assert.match(runtime, /vegas-v9-last-random-start/);
  assert.match(runtime, /vegas-v6-selected-timeframe/);
  assert.match(runtime, /localStorage\.setItem\(STORAGE,saved\)/);
  assert.match(runtime, /vegas-v6-last-random-start/);
  assert.match(runtime, /event\.source===timeframeFrame\?\.contentWindow/);
  assert.match(runtime, /localStorage\.setItem\(STORAGE,next\)/);
  assert.match(runtime, /if\(symbolChanged\)sendLogoSymbol\(next\.symbolIndex\)/);
  assert.match(runtime, /const selectionReady=[\s\S]*?controller\.select\(item\.symbol,GATE_CONTRACTS\[item\.symbol\],timeframe\)/);
  assert.match(runtime, /Promise\.resolve\(selectionReady\)[\s\S]*?app\.classList\.remove\("is-symbol-transitioning"\)/);
  assert.match(runtime, /selectionApplied!==true\|\|selected\.symbol!==item\.symbol\|\|selected\.contract!==GATE_CONTRACTS\[item\.symbol\]\|\|selected\.timeframe!==timeframe/,
    "the incoming viewport must not fade in until the selected symbol, contract and timeframe match");
  assert.match(runtime, /VEGAS_TIMEFRAME_CHANGE/);
  assert.match(runtime, /VEGAS_TIMEFRAME_INTERACTION/);
  assert.match(timeframe, /VEGAS_TIMEFRAME_CHANGE/);
  assert.match(runtime, /VEGAS_CARD_INTERACTION/);
  assert.match(runtime, /VEGAS_CARD_SELECT/);
  assert.match(runtime, /VEGAS_LOGO_SET_SYMBOL/);
  assert.match(runtime, /VEGAS_TIMEFRAME_SET/);
  assert.match(cards, /VEGAS_CARD_INTERACTION/);
  assert.match(cards, /VEGAS_CARD_SELECT/);
  assert.match(timeframe, /VEGAS_TIMEFRAME_INTERACTION/);
  assert.match(logo, /VEGAS_LOGO_SET_SYMBOL/);
  assert.match(logo, /VEGAS_LOGO_SET_TIMEFRAME/);
});

test("WebSocket reconnect restores subscriptions without triggering historical backfill", async () => {
  const manager=await source("kline/gate-websocket-subscriptions.js"),runtime=await source("modules/v10-runtime.js");
  assert.match(manager,/websocket-subscriptions-ready/);
  assert.match(manager,/const reconnected=hasReachedReady;hasReachedReady=true/);
  assert.match(manager,/if\(reconnected\)\{try\{onResync\(\{reconnected:true,subscriptions:plan\.length\}\)/);
  assert.match(manager,/websocket-reconnect-scheduled/);
  assert.match(runtime,/onResync:\(\)=>\{void controller\.resyncLatest\(\)\}/, "reconnect must trigger latest-only calibration");
  assert.doesNotMatch(runtime,/onResync:[^\n]*refreshAll\(null,\{force:true\}\)/);
});

test("realtime continuity and reconnect recovery verify persisted K-lines before reporting success", async () => {
  const controller=await source("kline/gate-kline-controller.js");
  assert.match(controller,/recentGaps=findRealtimeCandleGaps\(snapshot\.candles,p\.rows,seriesTimeframe\)/);
  assert.match(controller,/source:"realtime-continuity-check"/);
  assert.match(controller,/source:"websocket-reconnect-history-check"/);
  assert.match(controller,/latestCoverage=hasLatestCoverage\(rows,item\.timeframe\)/);
  assert.match(controller,/(?:const|let) writeResult=await flushPendingWrites\(\)/);
  assert.match(controller,/status:ok\?"websocket-resync-latest-completed":"websocket-resync-latest-incomplete"/);
  assert.match(controller,/failedKeys\.push\(key\)/);
  assert.match(controller,/source:"daily-native-refresh-history-check"/);
  assert.match(controller,/source:"realtime-2h-aggregation-history-check"/);
  assert.match(controller,/timeframe:"2H",key:twoHourKey/);
  assert.match(controller,/pendingWriteCount>0\?pendingWriteCount:0/);
  assert.match(controller,/pendingWriteCount,persisted:writeResult\?\.ok===true&&pendingWriteCount===0/);
  assert.match(controller,/if\(resyncPromise\)return resyncPromise/);
  assert.match(controller,/resyncPromise=run\.finally\(\(\)=>\{resyncPromise=null\}\)/);
});

test("Gate quotes retain bounded foreground refresh and failure handling", async () => {
  const runtime = await source("modules/v10-runtime.js");
  assert.match(runtime, /300000/);
  assert.match(runtime, /api\.gateio\.ws\/api\/v4\/futures\/usdt\/tickers/);
  assert.match(runtime, /attempt<3/);
  assert.match(runtime, /new AbortController\(\)/);
});


test("EMA renders from available local history while backfill continues", async () => {
  const controller = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  const backfill = await readFile(new URL("../kline/backfill/v10-backfill-system.js", import.meta.url), "utf8");
  const overlay = await readFile(new URL("../kline/v10-vegas-ema.js", import.meta.url), "utf8");
  const view = await readFile(new URL("../kline/v10-kline-view.js", import.meta.url), "utf8");
  assert.doesNotMatch(controller, /cloudDataBase|syncCloudSnapshot|cloudLoaded|cloudDataReady|market-data/);
  assert.match(controller, /async function readEmaSeries\(key,rows,db,verifyCalculation=false\)/);
  assert.match(controller, /export function isEmaLocalSourceReady\(snapshot,rows,tf,now=Date\.now\(\)\)/);
  assert.match(controller, /isEmaCacheReadSourceReady\(rows,tf\)/);
  const cachedReader = controller.match(/async function readEmaSeries\(key,rows,db,verifyCalculation=false\)\{[\s\S]*?\n\}/);
  assert.ok(cachedReader, "EMA cache reader must exist");
  assert.match(cachedReader[0], /isEmaCacheReadSourceReady\(rows,tf\)/);
  assert.doesNotMatch(cachedReader[0], /isValidHistoryBoundaryProof|isEmaHistoryReady|historyMeta/,
    "valid cached EMA display must not depend on history-boundary proof");
  assert.match(controller, /export function isEmaLocalSourceReady\(snapshot,rows,tf,now=Date\.now\(\)\)/);
  assert.match(controller, /const localSourceReady=isEmaLocalSourceReady\(snapshot,sourceRows,tf\)/);
  assert.match(controller, /const cachedEmaPromise=readEmaDisplayCacheForSelection\(key,\{getDB,getHotSeries\}\)/);
  assert.match(controller, /async function readEmaDisplayCacheForSelection\(key,\{getDB,getHotSeries\}\)/);
  assert.match(controller, /const \[cached,cachedEmaPayload\]=await Promise\.all\(\[read\(key\),cachedEmaPromise\]\)/);
  assert.ok(controller.indexOf("const cachedEmaPromise=readEmaDisplayCacheForSelection(key,{getDB,getHotSeries})") < controller.indexOf("const [cached,cachedEmaPayload]=await Promise.all"),
    "EMA cache retrieval must start before the paired cache wait");
  assert.match(controller, /synchronized:true/);
  assert.match(controller, /const displayDBPromise=displayRows\.length\?getDB\(\):Promise\.resolve\(null\)/);
  assert.match(controller, /const verifiedEma=await loadOrRebuildEmaSeries\(key,displayRows,cached,displayDB,cachedEma,true\)/);
  assert.match(controller, /Full signatures, source compatibility and rebuilds run after the paired cache display/);
  assert.match(controller, /sameEmaSourceRows\(candles,displayRows,tf\)/);
  assert.match(controller, /timezone=utc8/);
  assert.doesNotMatch(controller, /sendSubscription|expectedInterval=INTERVALS\[timeframe\]/);
  assert.match(controller, /async function ingestRealtime\(nextContract,tf,rawRows\)/);
  const ingest=controller.match(/async function ingestRealtime\([\s\S]*?\n async function reconcileBackfillUpdate/);
  assert.ok(ingest);
  assert.doesNotMatch(ingest[0], /render\(/, "realtime ingestion must stage K-line rows until EMA persistence");
  assert.match(ingest[0], /scheduleWrite\(key,incoming,false,"websocket-global-update"\)/);
  const flush=controller.match(/async function flushPendingWrites\([\s\S]*?\n async function request/);
  assert.ok(flush);
  assert.ok(flush[0].indexOf("await updateEmaCache(key,p.rows)") < flush[0].indexOf("render(candles,selection,timeframe,emaValues||null,emaResult.deferred)"),
    "realtime K-line and EMA must be submitted after the same persisted update");
  assert.doesNotMatch(controller, /aggregateDaily\(hourlyRows\.slice\(-48\)\)/);
  assert.doesNotMatch(controller, /aggregateDailyLive\(dailyHourly\)/);
  assert.match(controller, /aggregate2HLive\(twoHourHourly\)/);
  assert.match(controller, /mergePendingWriteRows\(pendingWrites\.get\(key\)/);
  assert.match(controller, /setVegasEmaCandles\?\.\(\[\],\{\s*\},false\);w\.setCandles/);
  assert.doesNotMatch(controller, /preserveExisting=!hasEma&&sameEmaSeries|setVegasEmaCandles\?\.\(payload\.rows,payload\.values,false\)/);
  assert.doesNotMatch(controller, /if\(!latestEma\)frame\?\.contentWindow\?\.setVegasEmaCandles/);
  assert.doesNotMatch(controller, /async function updateLatest\(|async function repairGaps\(/);
  assert.match(controller, /async function refreshNativeDaily\(nextContract\)/);
  assert.match(backfill, /if\(!boundary\)\{[\s\S]*?stageAndMerge\([\s\S]*?verifySeries\(task\)[\s\S]*?boundaryCandidatePending/);
  assert.match(controller, /function isClosedCandle\(/);
  assert.match(controller, /function calculateEmaRows\(/);
  assert.doesNotMatch(controller, /w\.setVegasEmaCandles\?\.\(complete\?rows:\[\]\)/);
  assert.doesNotMatch(controller, /payload\.ema|cloudEma/);
  assert.match(controller, /from "\.\/ema-engine\.js\?v=/);
  assert.match(overlay, /from "\.\/ema-engine\.js\?v=/);
  assert.doesNotMatch(overlay, /function calculateEmaFrom\(/);
  assert.match(view, /host\.dataset\.emaAvailablePeriods=/);
  assert.match(view, /overlay\.setCandles\(a,values,preserveExisting\)/);
  assert.match(overlay, /function setCandles\(next,precomputed=null,preserveExisting=false\)/);
  assert.match(view, /viewportSaveTimer/);
  assert.match(view, /persistViewport\(\)/);
  assert.doesNotMatch(controller, /getContracts|assertContract|contractsPromise/);
  const activeSelect = controller.slice(controller.indexOf("async function select("), controller.indexOf("function suspend()"));
  const pairedCacheRead=activeSelect.indexOf("const [cached,cachedEmaPayload]=await Promise.all([read(key),cachedEmaPromise])");
  assert.ok(pairedCacheRead >= 0, "selection must read the durable K-line and EMA caches together");
  assert.doesNotMatch(activeSelect, /updateLatest\s*\(|refreshNativeDaily\s*\(|request\(/, "selection must not launch any REST request");
  assert.doesNotMatch(activeSelect, /await restoreEmaRepairTasks\(\)/, "EMA repair recovery must not block cached K-line display");
  assert.ok(activeSelect.indexOf("const volatileRows=merge(memoryCache.get(key)?.candles||[])") < pairedCacheRead, "volatile cache rows must be available while durable cache reads run");
  assert.ok(pairedCacheRead < activeSelect.indexOf("render(candles,token,tf,displayEma,false,false)"), "durable K-line and matching EMA cache must be paired before first paint");
  const cacheRead = controller.slice(controller.indexOf("async function read(key)"), controller.indexOf("function scheduleCacheMaintenance(key)"));
  assert.match(cacheRead, /transaction\(\[LEGACY_STORE,STORE,META_STORE\],"readonly"\)/, "cache read must use a readonly IndexedDB transaction");
  assert.doesNotMatch(cacheRead, /\.put\(|\.delete\(/, "cache read must not migrate or clean records inline");
  assert.match(cacheRead, /const cacheMaintenancePending=!!legacy\|\|rawRows\.length!==persistedRows\.length\|\|metadataMismatch/, "only actionable cache cleanup conditions may schedule background maintenance");
  assert.doesNotMatch(cacheRead, /inspectCandleCacheIntegrity/, "deep integrity checks must not block the immediate cache read");
  assert.doesNotMatch(controller, /cacheMaintenancePending:[^;]*integrity\.mismatch/, "persistent history gaps must not trigger repeated cache cleanup transactions");
  assert.match(controller, /candleCount:integrity\.rows\.length,oldestTimestamp:integrity\.rows\[0\]\?\.t\?\?null,newestTimestamp:integrity\.rows\.at\(-1\)\?\.t\?\?null/, "background maintenance must reconcile cached metadata bounds");
  assert.match(controller, /const unresolvedIssues=integrity\.issues\.filter\(issue=>issue==="internal-gaps"\|\|issue==="ohlcv-conflicts"\)/, "unresolved history gaps remain flagged without rerunning cleanup");
  assert.doesNotMatch(controller, /enableHistoryBackfill|startHistoryQueue|runHistoryQueue|runBackfillPeriod|backfillPeriod|historyQueue/, "legacy controller history queue must be removed");
  assert.match(controller, /markDBUnavailable/);
});




test("bottom signal display system and its orphaned modules are fully removed", async () => {
  const html = await source("index.html");
  assert.doesNotMatch(html, /bottom-signal|signal-ticker|daily_signals|pending_signals/);
  for (const path of [
    "modules/bottom-signal.js",
    "assets/css/bottom-signal.css",
    "modules/signal-ticker/signal-ticker.js",
    "modules/signal-ticker/signal-ticker.css"
  ]) {
    await assert.rejects(source(path));
  }
});


test("V10 startup starts subscriptions and backfill without an all-series latest-data patrol", async () => {
  const runtime = await source("modules/v10-runtime.js");
  const backfill = await source("kline/backfill/v10-backfill-system.js");
  const startup = runtime.slice(runtime.indexOf("void selectSymbol(sessionQueue[logoIndex].symbol)"), runtime.indexOf("sendTimeframeState();startSymbolRotation()"));
  assert.match(startup, /runKlineMaintenance\(\)/);
  assert.doesNotMatch(startup, /controller\.refreshAll|createLocalInventory/, "startup must not launch a separate latest-data patrol");
  const rotation = runtime.slice(runtime.indexOf("function beginTransition("), runtime.indexOf("function requestTransition("));
  assert.match(rotation, /controller\.select\(/);
  assert.doesNotMatch(rotation, /backfill\.(start|suspend|resume|destroy)\(/);
  const suspend = runtime.slice(runtime.indexOf("function suspendRuntime("), runtime.indexOf("function resumeRuntime("));
  assert.match(suspend, /maintenance\.suspend\(\)/);
  const resume = runtime.slice(runtime.indexOf("function resumeRuntime("), runtime.indexOf("function teardown("));
  assert.match(resume, /maintenance\.resume\(\)/);
  assert.match(runtime, /maintenance\.suspend\(\)/);
  assert.match(runtime, /maintenance\.destroy\(\)/);
  assert.match(backfill, /const MARKET_DB="vegas-v9-market-cache".*BACKFILL_DB="vegas-v9-backfill"/);
  assert.match(backfill, /if\(!canSchedule\(\)\|\|running\)return runPromise/);
  assert.doesNotMatch(backfill, /latestSweepAbort|reconcileLatest|latest-open-sweep/);
  assert.match(backfill, /fetchRows\(contract,tf,abort\.signal,undefined,undefined,rows\.length\?3:PAGE,"latest"\)/);
});

test("K-line realtime writes and historical backfill share one per-series coordinator", async () => {
  const controller = await source("kline/gate-kline-controller.js");
  const backfill = await source("kline/backfill/v10-backfill-system.js");
  const coordinator = await source("kline/series-coordinator.js");
  const crossTabLocks = await source("kline/cross-tab-locks.js");
  assert.match(controller, /withKlineSeriesLock\(key,\(\)=>writeUnlocked/);
  assert.match(controller, /withKlineSeriesLock\(key,async\(\)=>/);
  assert.match(backfill, /withKlineSeriesLock\(key,\(\)=>stageAndMergeUnlocked/);
  assert.match(backfill, /withKlineSeriesLock\(key,async\(\)=>/);
  assert.match(backfill, /withKlineSeriesLock\(key,async\(\)=>/);
  assert.match(backfill, /candleSourceWins\(row,req\.result\)/);
  assert.match(backfill, /invalidateEmaCache\(marketDB,key/);
  assert.match(coordinator, /withKlineNamedLock/);
  assert.match(coordinator, /failClosed: false/);
  assert.match(crossTabLocks, /navigator\?\.locks/);
  assert.match(crossTabLocks, /indexedDB\.open/);
  assert.match(crossTabLocks, /localQueues/);
});

test("historical candle mutations invalidate EMA metadata until a verified rebuild", async () => {
  const controller = await source("kline/gate-kline-controller.js");
  const backfill = await source("kline/backfill/v10-backfill-system.js");
  assert.match(controller, /EMA_VERSION=6/);
  assert.match(controller, /newestCandleSnapshot:candleSnapshot\(rows\[rows\.length-1\]\)/);
  assert.match(controller, /export function isEmaCacheMetadataCompatible\(meta,rows,tf\)/);
  assert.match(controller, /meta\.closedSourceSignature!==closedEmaSourceSignature\(valid,tf\)/);
  assert.match(controller, /isClosedCandle\(candle,tf\)&&record\?\.sourceClose!==candle\.c/);
  assert.doesNotMatch(controller, /meta\.sourceSignature!==emaSourceSignature\(rows\).*meta\.closedSourceSignature/);
  assert.match(controller, /meta\.valid!==true/);
  assert.match(controller, /valid:true,candleCount:rows\.length/);
  assert.match(backfill, /valid:false,invalidatedAt:Date\.now\(\)/);
  assert.match(backfill, /invalidateEmaCache\(marketDB,key,"backfill-candle-series-changed"\)/);
});

test("backfill no longer starts a competing periodic latest-candle patrol", async () => {
  const backfill = await source("kline/backfill/v10-backfill-system.js");
  const start = backfill.slice(backfill.indexOf("async function start(reason="), backfill.indexOf("async function exportDiagnostics()"));
  assert.doesNotMatch(start, /startPostClosePatrol\(\)/);
  assert.doesNotMatch(backfill, /reconcileLatest|latest-open-sweep|post-close-reconciliation/);
  assert.match(start, /runTaskWithSeriesLease/);
});

test("backfill in-memory merges also preserve the freshest Gate/WebSocket source", async () => {
  const backfill = await source("kline/backfill/v10-backfill-system.js");
  assert.match(backfill, /const merge=\(\.\.\.groups\)=>\{const m=new Map\(\);for\(const rows of groups\)for\(const r of rows\|\|\[\]\)\{const old=m\.get\(r\.t\);if\(!old\|\|candleSourceWins\(r,old\)\)m\.set\(r\.t,r\)\}/);
  assert.match(backfill, /const mergePreserve=.*candleSourceWins\(row,old\)/);
  assert.match(backfill, /withKlineSeriesLock\(key,\(\)=>stageAndMergeUnlocked/);
});


test("cache integrity mismatches request targeted serialized history repair", async () => {
  const runtime = await source("modules/v10-runtime.js");
  const backfill = await source("kline/backfill/v10-backfill-system.js");
  assert.match(runtime, /status==="cache-integrity-mismatch"\|\|s\.status==="realtime-write-verification-failed"\|\|s\.status==="websocket-resync-failed"\|\|s\.status==="daily-native-refresh-failed"/);
  assert.match(runtime, /s\.key\):backfill\?\.requestRepair/);
  assert.match(await source("kline/gate-kline-controller.js"), /key,status:"websocket-resync-failed"/);
  assert.doesNotMatch(runtime, /s\.status==="ema-cache-write-failed"\)\s*&&!destroyed/);
  assert.match(runtime, /function runKlineMaintenance\(\)\{[^}]*maintenance\.run\("open"\)/);
  assert.match(backfill, /function requestRepair\(reason="scheduled",targetKey=null\)[\s\S]*?reason==="integrity-mismatch"\|\|reason==="manual-refresh"/);
  assert.match(backfill, /if\(rerunRequested&&canSchedule\(\)\)\{const rerunKey=rerunTargetKey,nextReason=rerunReason;rerunRequested=false;rerunTargetKey=null;rerunReason="manual-refresh";queueMicrotask/);
});
 
test("five-minute timer refreshes card quotes only while K-line maintenance remains startup/resume driven", async () => {
  const runtime = await source("modules/v10-runtime.js");
  const backfill = await source("kline/backfill/v10-backfill-system.js");
  const html = await source("index.html");
  assert.match(html, /modules\/v10-runtime\.js\?v=v10-20261213-01/);
  const timer = runtime.slice(runtime.indexOf("function startForegroundTimers()"), runtime.indexOf("function stopForegroundTimers()"));
  assert.doesNotMatch(timer, /runKlineMaintenance\(\)/);
  assert.match(runtime, /selectSymbol\(sessionQueue\[logoIndex\]\.symbol\);runKlineMaintenance\(\)/);
  assert.match(runtime, /maintenance\.resume\(\)/);
  const fullHistoryCheck = backfill.slice(backfill.indexOf("async function runTask("), backfill.indexOf("async function runTaskWithSeriesLease("));
  assert.match(fullHistoryCheck, /fetchRange\(contract,tf,historyFrom,expected,abort\.signal\)/);
  assert.match(fullHistoryCheck, /Persisted full-local-history verification failed/);
  assert.match(backfill, /fullHistoryAuditDue=forceFullHistoryAudit/);
  assert.match(backfill, /latestCoveragePresent=rows\.length>0&&rows\.at\(-1\)\.t>=expectedLatestCandleTimestamp\(tf\)/);
  assert.match(backfill, /candleSourceWins\(row,localExpected\.find\(item=>item\.t===row\.t\)\)/);
  assert.match(backfill, /fullHistoryAuditDue=forceFullHistoryAudit;/);
  assert.doesNotMatch(backfill, /HISTORY_SOURCE_AUDIT_INTERVAL|Date\.now\(\)-meta\.fullHistoryGateVerifiedAt/);
  assert.match(backfill, /if\(expected<historyFrom\)/);
  assert.match(backfill, /full-history-audit-deferred/);
  assert.doesNotMatch(backfill, /async function isSeriesComplete/);
  assert.match(backfill, /if\(!canSchedule\(\)\|\|running\)return runPromise/);
});


test("all-series realtime subscriptions and historical backfill are the only K-line maintenance engines", async () => {
  const controller=await source("kline/gate-kline-controller.js"),backfill=await source("kline/backfill/v10-backfill-system.js");
  const runtime=await source("modules/v10-runtime.js"),manager=await source("kline/gate-websocket-subscriptions.js");
  assert.doesNotMatch(controller,/createLocalInventory|refreshAll|latest-patrol|latestPatrolOffset/,
    "the controller must not retain a second all-series latest-data patrol");
  assert.doesNotMatch(controller,/enableHistoryBackfill|startHistoryQueue|runHistoryQueue|runBackfillPeriod|backfillPeriod|historyQueue/,
    "the controller must not contain a second historical queue");
  assert.match(backfill,/export function createV10BackfillSystem/, "the independent backfill engine remains the sole owner of full-history pagination");
  assert.match(backfill,/meta\.latestGapStatus==="clear"/);
  assert.match(backfill,/meta\.cacheIntegrityStatus==="verified"&&meta\.structureVerified===true/);
  assert.match(backfill,/meta\.newestTimestamp>=expectedLatestCandleTimestamp\(tf\)/,
    "a completed-history task with a stale latest candle must be rechecked by backfill");
  assert.doesNotMatch(backfill,/fullInventoryPass/, "startup and resume must not force an all-series inventory");
  assert.match(backfill,/const explicitTargetRepair=\(reason==="integrity-mismatch"\|\|reason==="manual-refresh"\)/,
    "explicit repair may bypass verified-history skipping only for its target series");
  assert.match(backfill,/reason==="resume"&&prev\?\.status==="completed"/,
    "resume must preserve completed history tasks and only continue unfinished work");
  assert.match(backfill,/const sourcePlan=selectedPlan\.filter\(task=>task\.timeframe==="1H"\|\|task\.timeframe==="2H"\)/,
    "resume must verify 2H sources only for series selected by the timestamp-window gap scan");
  assert.match(backfill,/async function verifyTwoHourSources\([\s\S]*?canContinue=\(\)=>true/);
  assert.match(backfill,/verifyTwoHourSources\(sourcePlan,backDB,marketDB,emit,failed,onSeriesUpdated,reason==="integrity-mismatch",canWork\)/,
    "2H source verification must stop when the page becomes hidden");
  assert.match(controller,/async function ingestRealtime\(nextContract,tf,rawRows\)/);
  assert.match(manager,/\[\["1h","1H"\],\["4h","4H"\],\["8h","8H"\],\["1d","D"\]\]/);
  assert.match(controller,/if\(tf==="D"\)[\s\S]*?refreshNativeDaily\(nextContract\)/);
  assert.doesNotMatch(controller,/async function updateLatest\(|async function repairGaps\(/);
  assert.match(controller,/aggregate2HLive|twoHourHourly/);
  assert.match(manager,/buildGateSubscriptionPlan/);
  assert.match(manager,/payload:\[sub\.interval,sub\.contract\]/);
  assert.match(runtime,/subscriptionManager\.start\(\)/);
  assert.doesNotMatch(runtime,/websocket-reconnect/);
  assert.match(backfill,/fullHistoryAuditDue=forceFullHistoryAudit;/);
  assert.doesNotMatch(backfill,/HISTORY_SOURCE_AUDIT_INTERVAL|Date\.now\(\)-meta\.fullHistoryGateVerifiedAt/);
  assert.match(controller,/async function queueEmaRepair\(key,error\)/);
  assert.match(controller,/async function runEmaRepairQueue\(\)/);
  assert.match(controller,/emaRepair\|/);
  assert.match(controller,/values:verified/);
  const maintenance=await source("kline/maintenance-coordinator.js");
  assert.doesNotMatch(maintenance,/controller\.refreshAll|createLocalInventory/,
    "maintenance coordination must not launch an independent latest-data patrol");
  assert.match(maintenance,/backfill\.requestRepair\(reason,targetKey\|\|undefined\)/);
  assert.doesNotMatch(maintenance,/websocket-reconnect/);
  assert.match(runtime,/maintenance\.run\("integrity-mismatch",s\.key\)/);
  assert.match(runtime,/maintenance\.run\("manual-refresh","gate-usdt:"\+state\.contract\+":"\+state\.timeframe\)/);
  assert.match(runtime,/maintenance\.run\("open"\)/);
  assert.match(runtime,/void selectSymbol\(sessionQueue\[logoIndex\]\.symbol\);runKlineMaintenance\(\)/);
  assert.match(controller,/const TIMEFRAMES=Object\.freeze\(\["1H","2H","4H","8H","D"\]\)/);
  const config=await source("modules/shared/config.js");
  assert.match(config,/instrumentCount:11/);
});

test("cross-tab Gate deduplication shares only active requests and never completed responses", async () => {
  const cache = await source("kline/cross-tab-request-cache.js");
  assert.match(cache, /new BroadcastChannel\(CHANNEL_NAME\)/);
  assert.match(cache, /type: "join"/);
  assert.match(cache, /type: "started"/);
  assert.match(cache, /type: "result"/);
  assert.match(cache, /localActive\.delete\(requestKey\)/);
  assert.doesNotMatch(cache, /CACHE_TTL|responseCache|expiresAt/);
});

test("both K-line engines share one prioritized Gate request scheduler", async () => {
  const controller = await source("kline/gate-kline-controller.js");
  const backfill = await source("kline/backfill/v10-backfill-system.js");
  const scheduler = await source("kline/gate-request-scheduler.js");
  assert.match(controller, /requestGateJSON\(url/);
  assert.match(backfill, /requestGateJSON\(url/);
  assert.match(scheduler, /activeHistory < concurrency - 1/);
  assert.match(scheduler, /inFlightRequests/);
  assert.match(scheduler, /vegas-v9-gate-rest-slot-/);
  assert.match(scheduler, /withKlineNamedLock/);
  assert.match(scheduler, /return subscribe\(existing, signal\)/);
  assert.match(controller, /keyOf\(c,"1H"\)/);
  assert.match(backfill, /tf==="2H"\?"1H":tf/);
});
