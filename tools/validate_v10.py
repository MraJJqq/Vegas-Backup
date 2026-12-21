#!/usr/bin/env python3
"""Static integrity checks for the standalone VEGAS V10 Pages site."""
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlsplit, unquote
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
errors = []

def fail(message):
    errors.append(message)

def local_target(base, raw):
    raw = (raw or "").strip()
    if not raw or raw.startswith("#") or raw.startswith("data:"):
        return None
    parsed = urlsplit(raw)
    if parsed.scheme or parsed.netloc:
        return None
    path = unquote(parsed.path)
    if not path:
        return None
    if path.startswith("/"):
        return (ROOT / path.lstrip("/")).resolve()
    return (base / path).resolve()

class PageParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.refs = []
        self.inline_scripts = []
        self._script = None
    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag in ("script", "img", "iframe", "source", "link"):
            for key in ("src", "href"):
                if attrs.get(key):
                    self.refs.append((tag, attrs[key]))
        if tag == "script" and not attrs.get("src"):
            self._script = [attrs.get("type", ""), ""]
    def handle_data(self, data):
        if self._script is not None:
            self._script[1] += data
    def handle_endtag(self, tag):
        if tag == "script" and self._script is not None:
            kind, source = self._script
            if source.strip() and "json" not in kind.lower():
                self.inline_scripts.append(source)
            self._script = None

html_files = list(ROOT.rglob("*.html"))
for page in html_files:
    parser = PageParser()
    parser.feed(page.read_text(encoding="utf-8"))
    for tag, ref in parser.refs:
        target = local_target(page.parent, ref)
        if target is not None and not target.is_file():
            fail(f"{page.relative_to(ROOT)}: missing {tag} reference {ref}")
    for index, source in enumerate(parser.inline_scripts, 1):
        result = subprocess.run(
            ["node", "--input-type=module", "--check"],
            input=source, text=True, capture_output=True
        )
        if result.returncode:
            fail(f"{page.relative_to(ROOT)} inline script #{index}: {result.stderr.strip()}")

for css in ROOT.rglob("*.css"):
    source = css.read_text(encoding="utf-8")
    for raw in re.findall(r"url\(\s*['\"]?([^'\")]+)", source, re.I):
        target = local_target(css.parent, raw)
        if target is not None and not target.is_file():
            fail(f"{css.relative_to(ROOT)}: missing CSS resource {raw}")

import_re = re.compile(r"(?:\bfrom\s*|\bimport\s*)['\"]([^'\"]+)['\"]")
for js in ROOT.rglob("*.js"):
    source = js.read_text(encoding="utf-8")
    for ref in import_re.findall(source):
        if not ref.startswith("."):
            continue
        target = local_target(js.parent, ref)
        if target is not None and not target.is_file():
            fail(f"{js.relative_to(ROOT)}: missing module {ref}")

runtime_files = html_files + list(ROOT.rglob("*.js"))
workflow_path = ROOT / ".github/workflows/pages.yml"
if workflow_path.is_file():
    runtime_files.append(workflow_path)
runtime_text = "\\n".join(path.read_text(encoding="utf-8") for path in runtime_files)
for forbidden in ("MraJJqq/V5", "bitget", "yahoo"):
    if forbidden.lower() in runtime_text.lower():
        fail(f"unexpected runtime dependency reference: {forbidden}")

for old_name in ("universe-v4.js", "page-lifecycle-v4.js",
                 "v5-kline-view.js", "v5-vegas-ema.js", "v5-viewport-state.js"):
    if (ROOT / "modules/shared" / old_name).exists() or (ROOT / "kline" / old_name).exists():
        fail(f"legacy module file remains: {old_name}")

runtime = (ROOT / "modules/v10-runtime.js").read_text(encoding="utf-8")
if "universe-v10.js" not in runtime or "page-lifecycle-v10.js" not in runtime:
    fail("runtime is not wired exclusively to the V10 shared infrastructure")
if "createV10KlineView" not in runtime:
    fail("runtime is not wired to the V10 K-line view")
if "selectSymbol(sessionQueue[logoIndex].symbol)" not in runtime:
    fail("page startup must select the active symbol before starting K-line maintenance")
controller = (ROOT / "kline/gate-kline-controller.js").read_text(encoding="utf-8")
legacy_queue_tokens = ("enableHistoryBackfill", "startHistoryQueue", "runHistoryQueue",
                       "runBackfillPeriod", "backfillPeriod", "historyQueue",
                       "queueRunning", "historyRoundTimer", "forceLatestSweep")
if any(token in controller for token in legacy_queue_tokens):
    fail("retired controller full-history queue or its state remains")
if "buildPatrolPlan" not in controller or "ordered.flatMap(item=>periods.map(tf=>" not in controller:
    fail("full-universe latest-series planning is missing")
if "instruments:GATE_INSTRUMENTS" not in runtime:
    fail("K-line maintenance must receive the authoritative V10 instrument universe")
if any(token in controller for token in ("createLocalInventory", "refreshAll", "latest-patrol", "latestPatrolOffset")):
    fail("a competing all-series latest REST patrol remains in the K-line controller")
if "async function ingestRealtime(nextContract,tf,rawRows)" not in controller:
    fail("Gate realtime subscription ingestion entry is missing")
if "withKlineSeriesLock" not in controller or "withKlineSeriesLock" not in (ROOT / "kline/backfill/v10-backfill-system.js").read_text(encoding="utf-8"):
    fail("realtime and historical backfill must share the same per-series write coordinator")

if (ROOT / "kline/latest-patrol-scheduler.js").exists() or (ROOT / "tests/latest-patrol-scheduler.test.mjs").exists():
    fail("retired latest-candle patrol module or test remains")

# Guard the global layout contract: the timeframe iframe's outer size has one owner.
if (ROOT / "modules/timeframe-switch/host.css").exists():
    fail("obsolete timeframe host stylesheet remains; global full-screen CSS owns its geometry")
# Guard the global layout contract: Logo outer geometry must live only in the
# global full-screen system, never in a Logo-specific host stylesheet.
full_screen_path = ROOT / "assets/css/full-screen-dynamic.css"
full_screen_source = full_screen_path.read_text(encoding="utf-8")
if not re.search(r"#app\s*\{[^}]*position\s*:\s*relative", full_screen_source):
    fail("global full-screen stylesheet must establish #app as the K-line positioning root")
if not re.search(r"#kline-host\s*\{[^}]*position\s*:\s*absolute[^}]*inset\s*:\s*0", full_screen_source):
    fail("K-line host must fill the complete #app viewport")
kline_view_source = (ROOT / "kline/v10-kline-view.js").read_text(encoding="utf-8")
if "host.appendChild(canvas)" not in kline_view_source or "host.appendChild(overlayCanvas)" not in kline_view_source:
    fail("K-line and EMA canvases must share the full-screen K-line host")
if "observer.observe(host)" not in kline_view_source or "overlay.setView(viewport())" not in kline_view_source:
    fail("K-line and EMA overlays must share host sizing and viewport coordinates")
if not re.search(r"#timeframe-frame\s*\{[^}]*height\s*:\s*calc\(var\(--v10-timeframe-ch\)\*6\.4\)", full_screen_source):
    fail("global full-screen stylesheet must restore the five-period wheel geometry")
if not re.search(r"#timeframe-frame\s*\{[^}]*z-index\s*:\s*2000", full_screen_source):
    fail("timeframe wheel must retain z-index 2000")
if not re.search(r"#logo-frame\s*\{[^}]*position\s*:\s*fixed", full_screen_source):
    fail("Logo outer geometry is missing from the global full-screen system")
if (ROOT / "modules/logo/host.css").exists():
    fail("conflicting Logo-specific host layout stylesheet remains")
background_css = ROOT / "background/background.css"
if not background_css.is_file():
    fail("independent background system stylesheet is missing")
index_source = (ROOT / "index.html").read_text(encoding="utf-8")
if 'id="background-layer"' not in index_source or "background/background.css" not in index_source:
    fail("background system is not mounted by the page entry")
if "modules/logo/host.css" in index_source:
    fail("index.html still loads the Logo-specific host stylesheet")

controller = (ROOT / "kline/gate-kline-controller.js").read_text(encoding="utf-8")
flush_start = controller.find("async function flushPendingWrites()")
flush_end = controller.find("async function request(url,tf", flush_start)
flush = controller[flush_start:flush_end]
realtime_write = flush.find("await write(key,p.rows")
persisted_read = flush.find("const emaResult=await updateEmaCache(key,p.rows),snapshot=emaResult.snapshot||await read(key)")
ema_verify = flush.find("readEmaSeries(key,snapshot.candles,db)")
if min(flush_start, flush_end, realtime_write, persisted_read, ema_verify) < 0 or not (realtime_write < persisted_read < ema_verify):
    fail("realtime K-line writes must persist first, then update and verify EMA from the persisted cache")
native_6h_refresh = controller.find("async function refreshNative6H(nextContract)")
native_6h_fetch = controller.find("async function fetchNative6H(c)")
if min(native_6h_refresh, native_6h_fetch) < 0 or "&interval=6h" not in controller[native_6h_fetch:native_6h_refresh] or 'if(tf==="1H")void refreshNative6H(nextContract)' not in controller:
    fail("native 6H REST refresh must use the exchange 6H interval and be triggered by 1H WebSocket updates")
if "async function updateLatest(" in controller or "async function repairGaps(" in controller:
    fail("a competing controller-side latest REST or gap-repair engine remains")
if 'putMemory(key,volatile||{},rows,done,status,error)' not in controller or "memoryCacheIncomplete.add(key)" not in controller or 'mode:"memory-fallback"' not in controller:
    fail("K-line must retain the full volatile-cache fallback when IndexedDB is unavailable")
backfill_source = (ROOT / "kline/backfill/v10-backfill-system.js").read_text(encoding="utf-8")
if "updateEmaCache" in backfill_source or "emaRows" in backfill_source[backfill_source.find("async function stageAndMerge"):backfill_source.find("function retryDelay")]:
    fail("independent backfill must not update EMA rows or EMA metadata")
if ("createV10BackfillSystem" not in runtime or "enableHistoryBackfill" in runtime or
        "maintenance=createKlineMaintenanceCoordinator({controller,backfill,isHidden:isRuntimeHidden})" not in runtime or
        'function runKlineMaintenance(){if(destroyed||isRuntimeHidden())return;void maintenance.run("open")}' not in runtime or
        "void selectSymbol(sessionQueue[logoIndex].symbol);runKlineMaintenance()" not in runtime or
        "void maintenance.resume()" not in runtime or
        'maintenance?.run("websocket-reconnect")' in runtime or
        "refreshCardQuotes();runKlineMaintenance()" in runtime):
    fail("runtime must coordinate startup and resume through the independent backfill engine; WebSocket reconnect must not trigger historical backfill")
if "maintenance.suspend()" not in runtime or "void maintenance.resume()" not in runtime:
    fail("page lifecycle must suspend and resume both K-line engines through the maintenance coordinator")
if "newestTimestamp:candles.at(-1)?.t" not in controller:
    fail("controller must expose the actual newest cached candle timestamp")
if "PAGE=2000" not in backfill_source:
    fail("Gate history retrieval must use bounded pages and continue historical pagination")
if "hasLatestCoverage" not in controller or "latest-verified" not in controller:
    fail("latest candle integrity verification is missing")
if "latest-verified" not in controller:
    fail("successful gap repair does not mark the series verified")
if 'DB_NAME="vegas-v9-market-cache"' not in controller:
    fail("Gate IndexedDB namespace is not V10-isolated")

controller = (ROOT / "kline/gate-kline-controller.js").read_text(encoding="utf-8")
if 'DB_VERSION=3' not in controller or 'META_STORE="seriesMeta"' not in controller or 'EMA_STORE="emaRows"' not in controller:
    fail("V10 persistent EMA cache schema version 3 is missing")
if "ensureEmaSeries" not in controller or "updateLatestEma" not in controller:
    fail("V10 full-history and incremental EMA cache handling is missing")
ema_overlay_source = (ROOT / "kline/v10-vegas-ema.js").read_text(encoding="utf-8")
if "preserveExisting&&candles.length" not in ema_overlay_source or "const oldPositions=new Map(candles.map((row,index)=>[row.t,index]))" not in ema_overlay_source:
    fail("same-series EMA values must remain visible by timestamp while background revalidation runs")
if "memoryCacheIncomplete" not in controller or "while(memoryCache.size>8)" not in controller or "const data=merge(previous.candles,rows)" not in controller:
    fail("V10 volatile fallback must preserve each retained series in full and mark evicted series incomplete")
if "truncated:" in controller or "cache-memory-limit" in controller:
    fail("V10 volatile fallback still truncates candle history")
if 'createIndex("series","series"' not in controller or not ('rowsStore.put({id:key+"|"+c.t,series:key,...c})' in controller or 'rowsStore.put({id,series:key,...row})' in controller) or 'const id=key+"|"+row.t' not in controller:
    fail("V10 per-candle IndexedDB storage is missing")
if "navigator.storage?.estimate" in controller or "cache-storage-pressure" in controller:
    fail("obsolete one-shot browser storage pressure check remains in the K-line runtime")
if "memoryCacheIncomplete" not in controller:
    fail("V10 fallback cache eviction can incorrectly mark partial history complete")
if "discardedLegacyArray" not in controller:
    fail("V10 legacy cache migration may retain a duplicate full candle array in metadata")


# Static CSS/JS entry resources use explicit per-system cache tokens.
STATIC_ASSET_VERSION = "v10-static-20261210-01"
KLINE_SYNC_VERSION = "v10-local-kline-20261207-01"
VIEW_SYNC_VERSION = "v10-ema-stale-while-revalidate-20261210-1"
CONTROLLER_SYNC_VERSION = "v10-native-timeframes-20261221-01"
APP_UPDATE_VERSION = "v10-20261221-01"
CARDS_PAUSED_VERSION = "v10-cards-paused-20261209-01"
static_versions = set()
static_version_sources = {}
for page in html_files:
    source = page.read_text(encoding="utf-8")
    for match in re.finditer(r"""(?:href|src)=["']([^"']+\.(?:css|js))\?v=([^"']+)["']""", source):
        static_versions.add(match.group(2))
        static_version_sources.setdefault(match.group(2), []).append(str(page.relative_to(ROOT)))
if static_versions != {STATIC_ASSET_VERSION, CONTROLLER_SYNC_VERSION, APP_UPDATE_VERSION, CARDS_PAUSED_VERSION}:
    fail(f"static CSS/JS cache versions are not unified: { {version: sorted(paths) for version, paths in static_version_sources.items()} }")
if f'app-update.js?v={APP_UPDATE_VERSION}' not in (ROOT / "index.html").read_text(encoding="utf-8"):
    fail("home-screen update coordinator entry version is missing")
if not (ROOT / "service-worker.js").is_file() or not (ROOT / "version.json").is_file():
    fail("home-screen update worker or release marker is missing")
if (f'const BUILD_RELEASE = "{APP_UPDATE_VERSION}"' not in (ROOT / "app-update.js").read_text(encoding="utf-8") or
        f'const RELEASE = "{APP_UPDATE_VERSION}"' not in (ROOT / "service-worker.js").read_text(encoding="utf-8") or
        f'"version": "{APP_UPDATE_VERSION}"' not in (ROOT / "version.json").read_text(encoding="utf-8")):
    fail("Home Screen updater, service worker and release marker must use the same release version")
if f'modules/v10-runtime.js?v={APP_UPDATE_VERSION}' not in (ROOT / "index.html").read_text(encoding="utf-8"):
    fail("V10 runtime entry cache version is not refreshed for the current release")
if f'cards/rolling-cards.js?v={CARDS_PAUSED_VERSION}' not in (ROOT / "index.html").read_text(encoding="utf-8"):
    fail("rolling card paused-default release cache version is missing")
runtime_source = (ROOT / "modules/v10-runtime.js").read_text(encoding="utf-8")
if f'v10-kline-view.js?v={VIEW_SYNC_VERSION}' not in runtime_source:
    fail("V10 K-line view import cache version is not refreshed")
if f'gate-kline-controller.js?v={CONTROLLER_SYNC_VERSION}' not in runtime_source:
    fail("Gate K-line controller import cache version is not refreshed")
backfill_source = (ROOT / "kline/backfill/v10-backfill-system.js").read_text(encoding="utf-8")
if f'gate-kline-controller.js?v={CONTROLLER_SYNC_VERSION}' not in backfill_source:
    fail("backfill engine imports a stale Gate K-line controller module")
websocket_source = (ROOT / "kline/gate-websocket-subscriptions.js").read_text(encoding="utf-8")
if '["15m","15m"]' not in websocket_source or '["30m","30m"]' not in websocket_source or '["1h","1H"]' not in websocket_source or '["4h","4H"]' not in websocket_source or '["6h","6H"]' in websocket_source:
    fail("native WebSocket plan must subscribe 15m, 30m, 1H and 4H only; 6H is native REST")
selection_source = controller[controller.find("async function select(nextSymbol,nextContract,tf=timeframe){"):]
paired_cache_read = "const [cached,cachedEmaPayload]=await Promise.all([read(key),cachedEmaPromise])"
paired_cache_paint = "render(candles,token,tf,displayEma,false,false)"
if paired_cache_read not in selection_source or selection_source.find(paired_cache_read) > selection_source.find(paired_cache_paint):
    fail("K-line selection must pair the selected durable K-line and EMA caches before the first display")
if "cachedEmaPromise.then(" in selection_source:
    fail("EMA cache must not paint independently ahead of its matching K-line snapshot")
if f'kline-rotation-pause.js?v={KLINE_SYNC_VERSION}' not in runtime_source:
    fail("independent K-line rotation pause controller is not imported")
pause_controller = (ROOT / "modules/kline-rotation-pause.js").read_text(encoding="utf-8")
if "createKlineRotationPause" not in pause_controller or "<=320" not in pause_controller or ">4" not in pause_controller:
    fail("K-line double-tap pause recognition rules are incomplete")
if "userRotationPaused" not in runtime_source:
    fail("K-line and Logo user pause state is not isolated from interaction locks")


controller = (ROOT / "kline/gate-kline-controller.js").read_text(encoding="utf-8")
backfill = (ROOT / "kline/backfill/v10-backfill-system.js").read_text(encoding="utf-8")
if 'const TIMEFRAMES=Object.freeze(["15m","30m","1H","4H","6H"])' not in controller:
    fail("controller active timeframe set must be exactly 15m, 30m, 1H, 4H and 6H")
if 'const TF=Object.freeze(["15m","30m","1H","4H","6H"])' not in backfill:
    fail("historical backfill active timeframe set must match the five native periods")
if 'const INTERVAL=Object.freeze({"15m":"15m","30m":"30m","1H":"1h","4H":"4h","6H":"6h"})' not in backfill:
    fail("backfill must map 6H directly to Gate native 6h candles")
if 'async function fetchNative6H(c)' not in controller or '&interval=6h' not in controller:
    fail("controller must refresh 6H from Gate native REST data, not synthesized candles")
if 'async function refreshNative6H(nextContract)' not in controller or 'if(tf==="1H")void refreshNative6H(nextContract)' not in controller:
    fail("native 6H refresh must be coalesced and triggered by the 1H WebSocket feed")
if 'const TIMEFRAMES=Object.freeze(["15m","30m","1H","4H","6H"])' in controller and 'const TF=Object.freeze(["15m","30m","1H","4H","6H"])' in backfill:
    pass
if 'if(!boundary&&canWork())' not in backfill or 'const probe2To=probeFrom-1' not in backfill or 'gate-api-empty-multi-window-confirmed' not in backfill:
    fail("historical boundary must be confirmed by probing multiple complete earlier ranges")
if "Number.isFinite(v)" not in controller or "v:first.v+second.v" not in controller:
    fail("Gate volume must be retained and aggregated into 2H candles")
if "ohlcvMismatches" not in controller or "sameOHLCV(found,row)" not in backfill or "volumeVerification:hourly.length===0||checked===0?" not in controller:
    fail("2H source verification must compare persisted OHLCV and reject empty source checks")
if "history-page-saved" not in backfill or "const queue=selectedPlan.map" not in backfill or "queue.push(task)" not in backfill or "async function worker(){" not in backfill or "while(canWork())" not in backfill:
    fail("independent historical pagination must requeue unfinished series fairly")
if "independent recalculation mismatch" not in controller or "const recalculatedEma=calculateEmaRows(rows,task.timeframe)" not in controller or "closedIndex=isClosedCandle(rows[i],task.timeframe)?i:i-1" not in controller:
    fail("persisted EMA values must be independently recalculated before verification")
scheduler = (ROOT / "kline/gate-request-scheduler.js").read_text(encoding="utf-8")
if "status === 408" not in scheduler or "retryAfter" not in scheduler or "RETRYABLE_STATUS" not in scheduler:
    fail("shared Gate request scheduler must retry HTTP 408/429/5xx and honor Retry-After")
if "latestCoveragePresent=rows.length>0&&rows.at(-1).t>=expectedLatestCandleTimestamp(tf)" not in backfill or "candleSourceWins(row,localExpected.find(item=>item.t===row.t))" not in backfill:
    fail("backfill must only fill missing latest coverage and preserve concurrent fresher cache writes")
if "gate-request-scheduler.js?v=v10-kline-coordination-20261206-8" not in controller or "gate-request-scheduler.js?v=v10-kline-coordination-20261206-8" not in backfill:
    fail("both K-line engines must load the same current shared Gate scheduler release")
series_coordinator = (ROOT / "kline/series-coordinator.js").read_text(encoding="utf-8")
if "cross-tab-locks.js?v=v10-cross-tab-locks-20261206-3" not in series_coordinator or "cross-tab-locks.js?v=v10-cross-tab-locks-20261206-3" not in scheduler or "failClosed: false" not in series_coordinator:
    fail("K-line series mutations must use the current cross-tab lease coordinator with same-tab fallback when cross-tab storage is unavailable")
if 'TASKS="tasks"' not in backfill or "function writeTask(db,task)" not in backfill or 'status:"failed"' not in backfill or "nextRetryAt" not in backfill:
    fail("failed historical gap tasks must persist in the independent backfill IndexedDB")
if "scheduleRetry" not in backfill or "retryTimer" not in backfill or "latestCoveragePresent" not in backfill:
    fail("failed historical and stale latest-tail tasks must retry through the backfill queue")

# The shared timeframe system is fixed to five native periods.
timeframe = (ROOT / "modules/timeframe-switch/index.html").read_text(encoding="utf-8")
runtime = (ROOT / "modules/v10-runtime.js").read_text(encoding="utf-8")
logo = (ROOT / "modules/logo/logo.js").read_text(encoding="utf-8")
controller = (ROOT / "kline/gate-kline-controller.js").read_text(encoding="utf-8")
for label, source in (("timeframe selector", timeframe), ("runtime", runtime), ("logo countdown", logo), ("K-line controller", controller)):
    if not all(period in source for period in ("15m", "30m", "1H", "4H", "6H")):
        fail(f"{label} does not include all five native timeframes")
if not re.search(r"var P=\['𝟏𝟓','𝟑𝟎','𝟏𝐇','𝟒𝐇','𝟔𝐇'\]", timeframe):
    fail("timeframe wheel must retain the requested 15m, 30m, 1H, 4H, 6H order")
if "VEGAS_TIMEFRAME_CHANGE" not in timeframe or "VEGAS_TIMEFRAME_INTERACTION" not in timeframe or "VEGAS_TIMEFRAME_SET" not in timeframe:
    fail("timeframe wheel interaction and synchronization bridge is incomplete")
if "VEGAS_TIMEFRAME_CHANGE" not in runtime or "VEGAS_TIMEFRAME_INTERACTION" not in runtime:
    fail("runtime timeframe change and interaction-lock bridge is incomplete")
drawing = (ROOT / "modules/drawing-tools/v10-drawing-tools.js").read_text(encoding="utf-8")
if 'class="pd-btn" id="pd-pen"' not in drawing or 'class="pd-btn off" id="pd-trash"' not in drawing:
    fail("last-release drawing toolbar controls are missing")
if "function cancelInteractionPointers()" not in drawing or 'orientationchange",cancelInteractionPointers' not in drawing:
    fail("drawing pointer lifecycle is not cancelled on viewport rotation")
if "z-index:2500!important" not in full_screen_source or ".pd-btn{--b:clamp(44px," not in full_screen_source:
    fail("drawing toolbar layer or original button geometry is missing")
if 'const INTERVAL=Object.freeze({"15m":"15m","30m":"30m","1H":"1h","4H":"4h","6H":"6h"})' not in backfill:
    fail("backfill must map all five displayed periods to native Gate intervals")

# Card quote/order APIs are intentionally single-path; reject removed compatibility shims.
card_source = (ROOT / "cards/rolling-cards.js").read_text(encoding="utf-8")
if "window.updateQuote=" in card_source or "VEGAS_SET_CARD_ORDER" in card_source:
    fail("obsolete single-quote or message-based card-order API remains")
if "window.updateQuotes=function" not in card_source or "window.setCardOrder=function" not in card_source:
    fail("card batch quote and direct order APIs are required")
universe_source = (ROOT / "modules/shared/universe-v10.js").read_text(encoding="utf-8")
if "category:index<" in universe_source or "...item,index" not in universe_source:
    fail("instrument categories must come from explicit catalog fields, not array positions")

# Guard the configured 11-symbol local instrument pool.
catalog = (ROOT / "modules/shared/instrument-catalog.js").read_text(encoding="utf-8")
catalog_symbols = re.findall(r'\["([A-Z0-9]+)","[A-Z0-9]+USDT"', catalog)
if len(catalog_symbols) != 11 or len(set(catalog_symbols)) != 11:
    fail(f"local instrument catalog must contain exactly 11 unique symbols; found {len(catalog_symbols)}")
config = (ROOT / "modules/shared/config.js").read_text(encoding="utf-8")
universe = (ROOT / "modules/shared/universe-v10.js").read_text(encoding="utf-8")
if "instrumentCount:11" not in config or "DEFINITIONS.length!==V10_CONFIG.app.instrumentCount" not in universe:
    fail("V10 runtime universe must use the configured 11-symbol local pool")


# The browser K-line system is local-cache-only; no cloud publisher or snapshot consumer remains.
for forbidden in ("cloudDataBase", "syncCloudSnapshot", "cloudLoaded", "cloudDataReady", "market-data", "raw.githubusercontent.com"):
    if forbidden in controller or forbidden in runtime:
        fail(f"legacy cloud K-line dependency remains: {forbidden}")
if (ROOT / "tools/refresh_market_data.py").exists() or (ROOT / "tests/test_refresh_market_data.py").exists() or (ROOT.parent / ".github/workflows/v6-kline-cloud-update.yml").exists():
    fail("legacy cloud K-line publisher, tests, or scheduled workflow remain")

# Report every check only after all validation rules have run.
if errors:
    print("V10 validation FAILED:")
    for error in errors:
        print(" -", error)
    sys.exit(1)
print(f"V10 validation passed: {len(html_files)} HTML files; local references, inline scripts, CSS, imports, namespaces and dependencies checked.")
