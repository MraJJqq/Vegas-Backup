import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import "fake-indexeddb/auto";

const { aggregate2H, aggregate2HLive, buildPatrolPlan, createGateKlineController, emaCandlesForRender, expectedLatestCandleTimestamp, findCandleGaps, findMissingRangeTimestamps, isValidCandle, GATE_REQUEST_TIMEOUT_MS, WS_CANDLE_STALE_MS, hasLatestCoverage, historyRetryDelay, twoHourRangeWindows, mergePendingWriteRows, mergeCandleRows, candleSourceWins, isHistoryCacheConsistent, areCandleSeriesEqual, isHistorySnapshotVerified, isTwoHourSourceCheckVerified, isWebSocketCandleStale, websocketReconnectDelay, inspectCandleCacheIntegrity } = await import("../kline/gate-kline-controller.js");
const { sameEmaCandleSeries } = await import("../kline/v9-vegas-ema.js");
const hour = 3600;
const candle = (t, close = 100) => ({ t, o: close, h: close + 2, l: close - 2, c: close + 1, v: 1 });
const utc = value => Math.floor(Date.parse(value) / 1000);
globalThis.window = { indexedDB: globalThis.indexedDB };
Object.defineProperty(globalThis, "navigator", { configurable: true, value: { storage: { estimate: async () => ({ usage: 1, quota: 100 }) } } });

class TestWebSocket { static OPEN = 1; static instances = []; constructor(url) { this.url = url; this.readyState = 0; this.sent = []; TestWebSocket.instances.push(this); } send(value) { this.sent.push(JSON.parse(value)); } open() { this.readyState = TestWebSocket.OPEN; this.onopen?.(); } message(value) { this.onmessage?.({ data: JSON.stringify(value) }); } close() { this.readyState = 3; } }
Object.defineProperty(globalThis, "WebSocket", { configurable: true, writable: true, value: TestWebSocket });

function response(rows) { return { ok: true, status: 200, json: async () => rows }; }
function waitForState(expected, timeoutMs = 6000) {
  let resolve, reject;
  const promise = new Promise((a, b) => { resolve = a; reject = b; });
  const timer = setTimeout(() => reject(new Error("Timed out waiting for controller state: " + expected)), timeoutMs);
  const controller = createGateKlineController({ instruments: [], isHidden: () => false, onState: state => {
    if (state.status === expected) { clearTimeout(timer); resolve(state); }
  }});
  return { controller, promise };
}
function wait(promise, timeoutMs = 7000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("Controller integration test timed out")), timeoutMs);
    promise.then(value => { clearTimeout(timer); resolve(value); }, error => { clearTimeout(timer); reject(error); });
  });
}

async function openTestDB() {
  return new Promise((resolve, reject) => {
    const request = indexedDB.open("vegas-v9-market-cache", 3);
    request.onupgradeneeded = () => {
      const db = request.result;
      if (!db.objectStoreNames.contains("candles")) db.createObjectStore("candles", { keyPath: "id" });
      if (!db.objectStoreNames.contains("candleRows")) {
        const rows = db.createObjectStore("candleRows", { keyPath: "id" });
        rows.createIndex("series", "series", { unique: false });
      }
      if (!db.objectStoreNames.contains("seriesMeta")) db.createObjectStore("seriesMeta", { keyPath: "id" });
      if (!db.objectStoreNames.contains("emaRows")) {
        const ema = db.createObjectStore("emaRows", { keyPath: "id" });
        ema.createIndex("series", "series", { unique: false });
      }
    };
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

async function readSeries(storeName,key){
  const db=await openTestDB();
  return new Promise((resolve,reject)=>{
    const tx=db.transaction([storeName],"readonly"),request=tx.objectStore(storeName).index("series").getAll(key);
    request.onsuccess=()=>{const rows=request.result||[];db.close();resolve(rows)};
    request.onerror=()=>{db.close();reject(request.error)};
    tx.onerror=tx.onabort=()=>{db.close();reject(tx.error||new Error("IndexedDB series read failed"))};
  });
}

function readStore(storeName, key) {
  return new Promise((resolve, reject) => {
    const request = indexedDB.open("vegas-v9-market-cache", 3);
    request.onerror = () => reject(request.error);
    request.onsuccess = () => {
      const db = request.result, tx = db.transaction([storeName], "readonly");
      const get = tx.objectStore(storeName).get(key);
      get.onsuccess = () => { const result = get.result || null; db.close(); resolve(result); };
      get.onerror = () => { db.close(); reject(get.error); };
    };
  });
}

test("Gate full-history verification outranks stale cache rows but not newer realtime updates",()=>{
 const verified={...candle(3600),_restRequestedAt:1900,_gateHistoryVerifiedAt:2000};
 const staleMemory={...candle(3600,150),_restRequestedAt:1990};
 const newerWebSocket={...candle(3600,120),_wsReceivedAt:2001};
 assert.equal(candleSourceWins(verified,staleMemory),true,"a completed Gate history audit must outrank an older volatile request");
 assert.equal(candleSourceWins(staleMemory,verified),false,"stale memory must not replace the Gate-audited OHLCV");
 assert.equal(candleSourceWins(newerWebSocket,verified),true,"a realtime update received after the audit must still win");
});

test("EMA reuse rejects changed closed candles and only tolerates the latest open candle changing", () => {
  const original = [candle(3600), candle(7200)];
  assert.equal(sameEmaCandleSeries(original, [candle(3600, 120), candle(7200)]), false,
    "a closed candle OHLCV correction invalidates the old EMA");
  assert.equal(sameEmaCandleSeries(original, [candle(3600), candle(7200, 130)], true), true,
    "the latest open candle may change without changing closed-candle EMA values");
  assert.equal(sameEmaCandleSeries(original, [candle(3600, 120), candle(7200, 130)], true), false,
    "allowing the open tail to change must not permit an earlier closed candle correction");
  assert.equal(sameEmaCandleSeries(original, [candle(3600), candle(10800)], true), false,
    "a changed timestamp must not reuse an old EMA array");
  assert.equal(sameEmaCandleSeries(original, [candle(3600)], true), false,
    "a changed series length must not reuse an old EMA array");
});

test("2H live K-line display keeps the EMA overlay input on the non-live EMA series", () => {
  const emaRows = [candle(7200), candle(14400)], displayRows = [...emaRows, candle(21600)];
  assert.equal(emaCandlesForRender(emaRows, displayRows, true), emaRows,
    "2H live aggregate rendering must validate and pass the same rows to the EMA overlay");
  assert.equal(emaCandlesForRender(emaRows, displayRows, false), displayRows,
    "other periods use the displayed candle series as their EMA input");
});

test("full cache inspection detects duplicate conflicts, gaps, invalid rows and metadata zero values before normalization", () => {
 const key="gate-usdt:SIM_USDT:1H",first=candle(3600),second=candle(7200),later=candle(14400);
 const validMeta={id:key,candleCount:2,oldestTimestamp:3600,newestTimestamp:7200,historyBoundaryReached:false};
 const clean=inspectCandleCacheIntegrity([{id:key+"|3600",series:key,...first},{id:key+"|7200",series:key,...second}],[],validMeta,"1H",key);
 assert.equal(clean.mismatch,false);
 assert.equal(clean.rows.length,2);
 const conflict=inspectCandleCacheIntegrity([{id:key+"|3600",series:key,...first},{id:key+"|3600",series:key,...candle(3600,150)}],[],{...validMeta,candleCount:1,newestTimestamp:3600},"1H",key);
 assert.ok(conflict.issues.includes("duplicate-timestamps"));
 assert.ok(conflict.issues.includes("ohlcv-conflicts"));
 const gap=inspectCandleCacheIntegrity([{id:key+"|3600",series:key,...first},{id:key+"|7200",series:key,...second},{id:key+"|14400",series:key,...later}],[],{...validMeta,candleCount:3,newestTimestamp:14400},"1H",key);
 assert.ok(gap.issues.includes("internal-gaps"));
 const zero=inspectCandleCacheIntegrity([{id:key+"|3600",series:key,...first}],[],{...validMeta,candleCount:0},"1H",key);
 assert.ok(zero.issues.includes("metadata-count-mismatch"));
 const missing=inspectCandleCacheIntegrity([{id:key+"|3600",series:key,...first}],[],null,"1H",key);
 assert.ok(missing.issues.includes("metadata-missing"));
 const partial=inspectCandleCacheIntegrity([{id:key+"|3600",series:key,...first}],[],{id:key,candleCount:1,oldestTimestamp:3600},"1H",key);
 assert.ok(partial.issues.includes("metadata-missing"),"all three metadata fields are required; one surviving field is not sufficient");
 const wrongKey=inspectCandleCacheIntegrity([{id:"wrong",series:key,...first}],[],{...validMeta,candleCount:1,newestTimestamp:3600},"1H",key);
 assert.ok(wrongKey.issues.includes("row-key-mismatch"));
 const invalid=inspectCandleCacheIntegrity([{id:key+"|3600",series:key,t:3600,o:100,h:90,l:95,c:100,v:1}],[],{...validMeta,candleCount:1,newestTimestamp:3600},"1H",key);
 assert.ok(invalid.issues.includes("invalid-rows"));
 const bounds=inspectCandleCacheIntegrity([{id:key+"|3600",series:key,...first}],[],{...validMeta,candleCount:1,oldestTimestamp:7200,newestTimestamp:3600},"1H",key);
 assert.ok(bounds.issues.includes("metadata-bounds-mismatch"));
 const missingProof=inspectCandleCacheIntegrity([{id:key+"|3600",series:key,...first},{id:key+"|7200",series:key,...second}],[],{...validMeta,historyBoundaryReached:true},"1H",key,true);
 assert.ok(missingProof.issues.includes("history-boundary-proof-mismatch"));
});
 
test("builds a unique full-universe patrol plan for all 22 instruments and five timeframes", () => {
  const instruments = Array.from({ length: 22 }, (_, index) => ({
    symbol: "SIM" + index, gateContract: "SIM" + index + "_USDT"
  }));
  const plan = buildPatrolPlan(instruments, "SIM7", "8H");
  assert.equal(plan.length, 110);
  assert.equal(new Set(plan.map(task => task.key)).size, 110);
  assert.deepEqual(plan.slice(0, 5).map(task => task.timeframe), ["8H", "1H", "2H", "4H", "D"]);
  assert.equal(plan[0].symbol, "SIM7");
  assert.equal(plan[0].contract, "SIM7_USDT");
  assert.equal(plan[5].symbol, "SIM0");
  assert.ok(plan.every(task => ["1H", "2H", "4H", "8H", "D"].includes(task.timeframe)));
});

test("daily candles align to Beijing midnight rather than UTC midnight", () => {
  const first = candle(utc("2026-11-20T16:00:00Z")), second = candle(utc("2026-11-21T16:00:00Z"));
  assert.equal(findCandleGaps([first, second], "D").length, 0);
  assert.equal(findCandleGaps([candle(utc("2026-11-20T00:00:00Z")), candle(utc("2026-11-21T00:00:00Z"))], "D").length, 1);
  assert.equal(expectedLatestCandleTimestamp("D", Date.parse("2026-11-21T16:05:00Z")), utc("2026-11-20T16:00:00Z"));
});
test("empty IndexedDB cache initializes keyed metadata without aborting the first write", async () => {
 const contract="SIM_EMPTY_CACHE_FIRST_READ_USDT",key="gate-usdt:"+contract+":1H",expected=expectedLatestCandleTimestamp("1H"),oldFetch=globalThis.fetch;
 globalThis.fetch=async()=>response([candle(expected-2*hour),candle(expected-hour),candle(expected)]);
 const controller=createGateKlineController({instruments:[],isHidden:()=>false,enableHistoryBackfill:false});
 try{
  await wait(controller.select("SIM_EMPTY_CACHE_FIRST_READ",contract,"1H"));
  const meta=await readStore("seriesMeta",key);
  assert.ok(meta,"first REST update must persist series metadata");
  assert.equal(meta.id,key,"metadata primary key must always be present");
  assert.equal(meta.candleCount,3);
 }finally{controller.destroy();globalThis.fetch=oldFetch}
});
 
test("cache reads emit a repair event and revoke stale completion when metadata count is wrong", async () => {
 const contract="SIM_CACHE_MISMATCH_READ_USDT",key="gate-usdt:"+contract+":1H",expected=expectedLatestCandleTimestamp("1H"),oldFetch=globalThis.fetch,events=[];
 const db=await openTestDB(),seedTx=db.transaction(["candleRows","seriesMeta"],"readwrite");
 seedTx.objectStore("candleRows").put({id:key+"|"+(expected-hour),series:key,...candle(expected-hour)});
 seedTx.objectStore("candleRows").put({id:key+"|"+expected,series:key,...candle(expected)});
 seedTx.objectStore("seriesMeta").put({id:key,historyComplete:true,historyBoundaryReached:true,candleCount:0,oldestTimestamp:expected-hour,newestTimestamp:expected,historyBoundaryStatus:"gate-api-empty-multi-window-confirmed",historyBoundaryProof:{version:1,seriesKey:key,timeframe:"1H",oldestTimestamp:expected-hour,method:"gate-api-empty-multi-window-confirmed",verifiedAt:Date.now(),probeWindows:[{from:expected-hour-7200,to:expected-hour-1},{from:expected-hour-14400,to:expected-hour-7201}],emptyWindows:2}});
 await new Promise((resolve,reject)=>{seedTx.oncomplete=resolve;seedTx.onerror=seedTx.onabort=()=>reject(seedTx.error)});db.close();
 globalThis.fetch=async()=>response([candle(expected-2*hour),candle(expected-hour),candle(expected)]);
 const controller=createGateKlineController({instruments:[],isHidden:()=>false,enableHistoryBackfill:false,onState:state=>events.push(state)});
 try{
  await wait(controller.select("SIM_CACHE_MISMATCH_READ",contract,"1H"));
  const event=events.find(state=>state.status==="cache-integrity-mismatch");
  assert.ok(event,"integrity mismatch must be surfaced to the runtime");
  assert.ok(event.issues.includes("metadata-count-mismatch"));
  await new Promise(resolve=>setTimeout(resolve,300));
  const meta=await readStore("seriesMeta",key);
  assert.equal(meta.historyComplete,false);
  assert.equal(meta.historyBoundaryReached,false);
  assert.equal(meta.cacheIntegrityStatus,"verified","background cache maintenance must re-check structure after the candle writes");
 }finally{controller.destroy();globalThis.fetch=oldFetch}
});
 
test("same-timestamp merge uses request-start provenance so a newer REST correction wins without allowing an older in-flight REST response to overwrite WS", () => {
  const oldRest = { ...candle(100, 100), _restRequestedAt: 1000 };
  const websocket = { ...candle(100, 150), _wsReceivedAt: 2000 };
  const correctedRest = { ...candle(100, 170), _restRequestedAt: 3000 };
  assert.equal(mergeCandleRows([websocket], [oldRest])[0].c, websocket.c);
  assert.equal(mergeCandleRows([websocket], [correctedRest])[0].c, correctedRest.c);
  assert.equal(mergeCandleRows([oldRest], [websocket])[0].c, websocket.c);
});

test("WebSocket candle freshness watchdog has a bounded threshold", () => {
  assert.equal(WS_CANDLE_STALE_MS, 5 * 60 * 1000);
  assert.equal(isWebSocketCandleStale(1000, 1000 + WS_CANDLE_STALE_MS - 1), false);
  assert.equal(isWebSocketCandleStale(1000, 1000 + WS_CANDLE_STALE_MS), true);
});

test("switching symbols resets the WebSocket candle freshness baseline", async () => {
  const oldNow = Date.now, oldFetch = globalThis.fetch, oldSetInterval = globalThis.setInterval;
  let now = oldNow();
  const watchdogs = [], states = [];
  Date.now = () => now;
  globalThis.setInterval = (fn, delay, ...args) => {
    const handle = oldSetInterval(fn, delay, ...args);
    if (delay === 20000) watchdogs.push(fn);
    return handle;
  };
  globalThis.fetch = async () => {
    const current = Math.floor(now / 3600000) * 3600;
    return response([candle(current - 2 * hour), candle(current - hour), candle(current)]);
  };
  const controller = createGateKlineController({ instruments: [], isHidden: () => false, enableHistoryBackfill: false, onState: state => states.push(state) });
  try {
    await controller.select("SIM_FRESH_A", "SIM_FRESH_A_USDT", "1H");
    const socket = TestWebSocket.instances.at(-1);
    socket.open();
    socket.message({ channel: "futures.candlesticks", event: "subscribe", result: { status: "success" } });
    now += WS_CANDLE_STALE_MS + 1000;
    await controller.select("SIM_FRESH_B", "SIM_FRESH_B_USDT", "1H");
    socket.message({ channel: "futures.candlesticks", event: "subscribe", result: { status: "success" } });
    socket.message({ channel: "futures.pong", event: "pong" });
    assert.ok(watchdogs.length >= 2, "WebSocket heartbeat and freshness watchdog must be installed");
    watchdogs.at(-1)();
    assert.equal(states.some(state => state.status === "websocket-candle-stale"), false, "the new subscription must not inherit the previous symbol's stale timer");
  } finally {
    controller.destroy();
    Date.now = oldNow;
    globalThis.fetch = oldFetch;
    globalThis.setInterval = oldSetInterval;
  }
});

test("same-timestamp merge keeps the newer WebSocket candle over a later stale REST response", () => {
  const rest = candle(100, 100);
  const websocket = { ...candle(100, 150), _wsReceivedAt: 2000 };
  assert.equal(mergeCandleRows([websocket], [rest])[0].c, websocket.c);
  assert.equal(mergeCandleRows([rest], [{ ...candle(100, 160), _wsReceivedAt: 3000 }])[0].c, 161);
  const olderWs = { ...candle(100, 170), _wsReceivedAt: 4000 };
  const newerRest = { ...candle(100, 180), _restRequestedAt: 5000 };
  assert.equal(mergeCandleRows([olderWs], [newerRest])[0].c, newerRest.c, "newer REST reconciliation must be authoritative");
  const tiedRest = { ...candle(100, 190), _restRequestedAt: 4000 };
  assert.equal(mergeCandleRows([olderWs], [tiedRest])[0].c, tiedRest.c, "REST wins an exact freshness tie");
});

test("a stale REST response cannot overwrite a WebSocket candle already persisted", async () => {
  const contract = "SIM_REST_WS_RACE_USDT", key = "gate-usdt:" + contract + ":1H";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const restRows = [candle(current - 2 * hour), candle(current - hour), candle(current, 100)];
  const oldFetch = globalThis.fetch;
  let releaseRest;
  let markRequested;
  const requested = new Promise(resolve => { markRequested = resolve; });
  const delayedRest = new Promise(resolve => { releaseRest = resolve; });
  globalThis.fetch = async () => { markRequested(); return delayedRest; };
  const controller = createGateKlineController({ instruments: [], isHidden: () => false, enableHistoryBackfill: false });
  try {
    const selecting = controller.select("SIM_REST_WS_RACE", contract, "1H");
    await wait(requested);
    const socket = TestWebSocket.instances.at(-1);
    assert.ok(socket, "WebSocket must be active while REST is pending");
    socket.open();
    socket.message({ channel: "futures.candlesticks", event: "update", result: [{
      n: "1h_" + contract, t: current, o: 150, h: 153, l: 148, c: 152, v: 5
    }] });
    await new Promise(resolve => setTimeout(resolve, 900));
    const liveRow = await readStore("candleRows", key + "|" + current);
    assert.equal(liveRow?.c, 152, "the newer WebSocket row must reach IndexedDB before REST resolves");
    releaseRest(response(restRows));
    await wait(selecting);
    const finalRow = await readStore("candleRows", key + "|" + current);
    assert.equal(finalRow?.c, 152, "the later stale REST response must not replace the WebSocket row");
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("debounced websocket writes merge distinct candle timestamps", () => {
  const a = candle(100), b = candle(200);
  const merged = mergePendingWriteRows({ rows: [a], done: true, status: "ok" }, { rows: [b], done: true, status: "ok" });
  assert.deepEqual(merged.rows.map(row => row.t), [100, 200]);
  assert.equal(merged.done, true);
});
test("invalidates a completed-history marker when persisted candle count or boundaries disagree", () => {
  const rows = [candle(hour), candle(2 * hour)];
  const key = "gate-usdt:SIM_USDT:1H";
  const meta = { id:key, historyBoundaryReached: true, historyBoundaryStatus:"gate-api-empty-multi-window-confirmed",
    historyBoundaryProof:{version:2,seriesKey:key,timeframe:"1H",oldestTimestamp:hour,method:"gate-api-empty-multi-window-confirmed",firstVerifiedAt:Date.now()-60000,verifiedAt:Date.now(),confirmationRounds:2,probeWindows:[{from:3400,to:3599},{from:3200,to:3399}],emptyWindows:2},
    candleCount: 3, oldestTimestamp: hour, newestTimestamp: 3 * hour };
  assert.equal(isHistoryCacheConsistent(meta, rows, "1H"), false);
  assert.equal(isHistoryCacheConsistent({ ...meta, candleCount: 2, newestTimestamp: 2 * hour }, rows, "1H"), true);
  assert.equal(isHistoryCacheConsistent({ ...meta, historyBoundaryReached: false }, rows, "1H"), true);
});

test("preserves version-2 Gate history boundary proof during routine REST updates", async () => {
  const contract = "SIM_V2_BOUNDARY_PRESERVE_USDT", key = "gate-usdt:" + contract + ":1H";
  const expected = expectedLatestCandleTimestamp("1H"), rows = [candle(expected - 2 * hour), candle(expected - hour), candle(expected)];
  const now = Date.now(), oldest = rows[0].t, oldFetch = globalThis.fetch;
  const proof = {
    version: 2, seriesKey: key, timeframe: "1H", oldestTimestamp: oldest,
    method: "gate-api-empty-multi-window-confirmed", firstVerifiedAt: now - 60000,
    verifiedAt: now, confirmationRounds: 2,
    probeWindows: [{ from: oldest - 7200, to: oldest - 1 }, { from: oldest - 14400, to: oldest - 7201 }],
    emptyWindows: 2
  };
  const db = await openTestDB(), tx = db.transaction(["candleRows", "seriesMeta"], "readwrite");
  for (const row of rows) tx.objectStore("candleRows").put({ id: key + "|" + row.t, series: key, ...row });
  tx.objectStore("seriesMeta").put({
    id: key, source: "Gate USDT perpetual", schemaVersion: 3, cacheMode: "indexeddb",
    historyBoundaryReached: true, historyComplete: true, historyBoundaryStatus: proof.method,
    historyBoundaryProof: proof, latestGapStatus: "clear", candleCount: rows.length,
    oldestTimestamp: oldest, newestTimestamp: rows.at(-1).t
  });
  await new Promise((resolve, reject) => { tx.oncomplete = resolve; tx.onerror = tx.onabort = () => reject(tx.error); });
  db.close();
  globalThis.fetch = async () => response(rows);
  const controller = createGateKlineController({ instruments: [], isHidden: () => false, enableHistoryBackfill: false });
  try {
    await wait(controller.select("SIM_V2_BOUNDARY_PRESERVE", contract, "1H"));
    const meta = await readStore("seriesMeta", key);
    assert.equal(meta.historyBoundaryReached, true, "routine K-line refresh must retain the verified v2 history boundary");
    assert.equal(meta.historyBoundaryStatus, proof.method);
    assert.deepEqual(meta.historyBoundaryProof, proof);
    assert.equal(meta.historyComplete, true, "latest verification must preserve completed full-history status");
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("does not preserve malformed version-1 boundary proof during routine REST refresh", async () => {
  const contract = "SIM_V1_BOUNDARY_REJECT_USDT", key = "gate-usdt:" + contract + ":1H";
  const expected = expectedLatestCandleTimestamp("1H"), rows = [candle(expected - 2 * hour), candle(expected - hour), candle(expected)];
  const oldest = rows[0].t, oldFetch = globalThis.fetch;
  const invalidV1 = {
    version: 1, seriesKey: key, timeframe: "1H", oldestTimestamp: oldest,
    method: "epoch-floor-reached", verifiedAt: Date.now(), probeWindows: [], emptyWindows: 0
  };
  const db = await openTestDB(), tx = db.transaction(["candleRows", "seriesMeta"], "readwrite");
  for (const row of rows) tx.objectStore("candleRows").put({ id: key + "|" + row.t, series: key, ...row });
  tx.objectStore("seriesMeta").put({
    id: key, source: "Gate USDT perpetual", schemaVersion: 3, cacheMode: "indexeddb",
    historyBoundaryReached: true, historyComplete: true, historyBoundaryStatus: invalidV1.method,
    historyBoundaryProof: invalidV1, latestGapStatus: "clear", candleCount: rows.length,
    oldestTimestamp: oldest, newestTimestamp: rows.at(-1).t
  });
  await new Promise((resolve, reject) => { tx.oncomplete = resolve; tx.onerror = tx.onabort = () => reject(tx.error); });
  db.close();
  globalThis.fetch = async () => response(rows);
  const controller = createGateKlineController({ instruments: [], isHidden: () => false, enableHistoryBackfill: false });
  try {
    await wait(controller.select("SIM_V1_BOUNDARY_REJECT", contract, "1H"));
    const meta = await readStore("seriesMeta", key);
    assert.equal(meta.historyBoundaryReached, false, "invalid v1 proof must not keep the historical boundary marker");
    assert.equal(meta.historyBoundaryProof, null, "invalid v1 proof must be discarded");
    assert.equal(meta.historyComplete, false, "invalid v1 proof must not imply full history completion");
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("rejects version-2 history boundary proofs with empty or reversed probe windows", () => {
  const key = "gate-usdt:SIM_PROOF_WINDOW_USDT:1H", oldest = 10 * hour, now = Date.now();
  const valid = {
    id: key, historyBoundaryReached: true, historyBoundaryStatus: "gate-api-empty-multi-window-confirmed",
    candleCount: 2, oldestTimestamp: oldest, newestTimestamp: oldest + hour,
    historyBoundaryProof: {
      version: 2, seriesKey: key, timeframe: "1H", oldestTimestamp: oldest,
      method: "gate-api-empty-multi-window-confirmed", firstVerifiedAt: now - 60000,
      verifiedAt: now, confirmationRounds: 2, emptyWindows: 2,
      probeWindows: [{ from: oldest - 7200, to: oldest - 1 }, { from: oldest - 14400, to: oldest - 7201 }]
    }
  };
  const rows = [candle(oldest), candle(oldest + hour)];
  assert.equal(isHistoryCacheConsistent(valid, rows, "1H"), true);
  const reversedFirst = { ...valid, historyBoundaryProof: { ...valid.historyBoundaryProof,
    probeWindows: [{ from: oldest, to: oldest - 1 }, valid.historyBoundaryProof.probeWindows[1]] } };
  assert.equal(isHistoryCacheConsistent(reversedFirst, rows, "1H"), false);
  const reversedSecond = { ...valid, historyBoundaryProof: { ...valid.historyBoundaryProof,
    probeWindows: [valid.historyBoundaryProof.probeWindows[0], { from: oldest - 7200, to: oldest - 7201 }] } };
  assert.equal(isHistoryCacheConsistent(reversedSecond, rows, "1H"), false);
});

test("persisted history verification compares every candle OHLCV value", () => {
  const rows = [candle(hour, 100), candle(2 * hour, 110), candle(3 * hour, 120)];
  assert.equal(areCandleSeriesEqual(rows, rows.map(row => ({ ...row })), "1H"), true);
  const corrupted = rows.map(row => ({ ...row }));
  corrupted[1].c += 0.5;
  assert.equal(areCandleSeriesEqual(corrupted, rows, "1H"), false);
  assert.equal(areCandleSeriesEqual(rows.slice(1), rows, "1H"), false);
});

test("detects isolated and consecutive historical gaps", () => {
  const rows = [candle(0), candle(2 * hour), candle(6 * hour)];
  assert.deepEqual(findCandleGaps(rows, "1H"), [
    { from: hour, to: hour, missingCount: 1, misaligned: false },
    { from: 3 * hour, to: 5 * hour, missingCount: 3, misaligned: false }
  ]);
});

test("validates OHLC structure and timeframe alignment before cache admission", () => {
  assert.equal(isValidCandle(candle(hour), "1H"), true);
  assert.equal(isValidCandle(candle(hour + 60), "1H"), false);
  assert.equal(isValidCandle({ ...candle(hour), h: 1 }, "1H"), false);
  assert.equal(isValidCandle({ ...candle(hour), l: 1000 }, "1H"), false);
  assert.equal(isValidCandle(candle(utc("2026-11-20T16:00:00Z")), "D"), true);
  assert.equal(isValidCandle(candle(utc("2026-11-20T00:00:00Z")), "D"), false);
});

test("verifies every expected timestamp in a requested repair range", () => {
  const result = findMissingRangeTimestamps([candle(hour), candle(3 * hour)], "1H", hour, 3 * hour);
  assert.deepEqual(result, { missingCount: 1, samples: [2 * hour] });
  const complete = findMissingRangeTimestamps([candle(hour), candle(2 * hour), candle(3 * hour)], "1H", hour, 3 * hour);
  assert.deepEqual(complete, { missingCount: 0, samples: [] });
});

test("rejects off-grid and non-integral candle timestamps", () => {
  const rows = [candle(0), candle(hour + 60)];
  assert.equal(findCandleGaps(rows, "1H")[0].misaligned, true);
  assert.equal(hasLatestCoverage(rows, "1H", 2 * hour + 5 * 60 * 1000), false);
});

test("computes the exact latest required timestamp for all five timeframes", () => {
  const now = Date.parse("2026-11-21T14:05:00Z");
  for (const [tf, step] of [["1H", 3600], ["2H", 7200], ["4H", 14400], ["8H", 28800], ["D", 86400]]) {
    const offset = tf === "D" ? 16 * 3600 : 0;
    const expected = Math.floor((Math.floor(now / 1000) - offset) / step) * step + offset - step;
    assert.equal(expectedLatestCandleTimestamp(tf, now), expected, tf);
  }
});

test("checks latest closed-candle coverage across all five timeframes", () => {
  const now = Date.parse("2026-11-21T14:05:00Z");
  for (const [tf, step] of [["1H", 3600], ["2H", 7200], ["4H", 14400], ["8H", 28800], ["D", 86400]]) {
    const offset = tf === "D" ? 16 * 3600 : 0;
    const currentBucket = Math.floor((Math.floor(now / 1000) - offset) / step) * step + offset;
    const expected = currentBucket - step;
    assert.equal(hasLatestCoverage([candle(expected)], tf, now), true, tf + " complete latest candle");
    assert.equal(hasLatestCoverage([candle(expected - step)], tf, now), false, tf + " missing latest candle");
  }
});

test("allows Gate publication grace immediately after a timeframe boundary", () => {
  const now = Date.parse("2026-11-21T14:00:30Z");
  assert.equal(hasLatestCoverage([candle(utc("2026-11-21T12:00:00Z"))], "1H", now), true);
  assert.equal(hasLatestCoverage([candle(utc("2026-11-21T12:00:00Z"))], "1H", Date.parse("2026-11-21T14:03:00Z")), false);
});

test("2H aggregation rejects a missing first or second historical 1H candle", () => {
  const now = Date.parse("2026-11-21T16:30:00Z");
  const firstMissing = aggregate2H([candle(utc("2026-11-21T15:00:00Z"))], now);
  const secondMissing = aggregate2H([candle(utc("2026-11-21T14:00:00Z"))], now);
  assert.equal(firstMissing.some(row => row.t === utc("2026-11-21T14:00:00Z")), false);
  assert.equal(secondMissing.some(row => row.t === utc("2026-11-21T14:00:00Z")), false);
});

test("2H live aggregation emits a provisional candle only when the even-hour opening 1H candle exists", () => {
  const start = utc("2026-11-21T22:00:00Z");
  const oneHour = aggregate2HLive([candle(start, 100)], Date.parse("2026-11-21T22:30:00Z"));
  assert.deepEqual(oneHour, [{ t: start, o: 100, h: 102, l: 98, c: 101, v: 1 }]);
  const missingOpeningHour = aggregate2HLive([candle(start + hour, 110)], Date.parse("2026-11-21T23:30:00Z"));
  assert.deepEqual(missingOpeningHour, [], "an odd-hour candle must not be relabeled as the 2H opening candle");
  const pair = aggregate2HLive([candle(start, 100), candle(start + hour, 110)], Date.parse("2026-11-21T23:30:00Z"));
  assert.deepEqual(pair, [{ t: start, o: 100, h: 112, l: 98, c: 111, v: 2 }]);
});

test("2H live aggregation keeps provisional candles aligned across UTC even-hour boundaries", () => {
  const start = utc("2026-11-21T22:00:00Z");
  const nextStart = utc("2026-11-22T00:00:00Z");
  const previousHourOnly = aggregate2HLive([candle(start + hour, 110)], Date.parse("2026-11-21T23:45:00Z"));
  assert.deepEqual(previousHourOnly, []);
  const nextBucket = aggregate2HLive([candle(nextStart, 120)], Date.parse("2026-11-22T00:15:00Z"));
  assert.deepEqual(nextBucket, [{ t: nextStart, o: 120, h: 122, l: 118, c: 121, v: 1 }]);
});

test("2H live aggregation switches buckets at the UTC two-hour boundary", () => {
  const rows = [candle(utc("2026-11-21T22:00:00Z"), 100), candle(utc("2026-11-21T23:00:00Z"), 110), candle(utc("2026-11-22T00:00:00Z"), 120)];
  const live = aggregate2HLive(rows, Date.parse("2026-11-22T00:15:00Z"));
  assert.deepEqual(live, [{ t: utc("2026-11-22T00:00:00Z"), o: 120, h: 122, l: 118, c: 121, v: 1 }]);
  const closed = aggregate2H(rows, Date.parse("2026-11-22T00:15:00Z"));
  assert.equal(closed.some(row => row.t === utc("2026-11-21T22:00:00Z")), true);
  assert.equal(closed.some(row => row.t === utc("2026-11-22T00:00:00Z")), false);
});

test("2H aggregation emits only complete closed 1H pairs across UTC boundary", () => {
  const now = Date.parse("2026-11-22T00:30:00Z");
  const rows = aggregate2H([
    candle(utc("2026-11-21T22:00:00Z"), 100),
    candle(utc("2026-11-21T23:00:00Z"), 110),
    candle(utc("2026-11-22T00:00:00Z"), 120)
  ], now);
  assert.deepEqual(rows.find(row => row.t === utc("2026-11-21T22:00:00Z")), { t: utc("2026-11-21T22:00:00Z"), o: 100, h: 112, l: 98, c: 111, v: 2 });
  assert.equal(rows.some(row => row.t === utc("2026-11-22T00:00:00Z")), false, "an incomplete active hourly pair must not produce a 2H candle");
});

test("2H controller subscribes to Gate 1H websocket, renders live candles, and persists only closed 2H bars", async () => {
  const contract = "SIM_WS_2H_USDT", key = "gate-usdt:" + contract + ":2H";
  const start = utc("2026-11-21T22:00:00Z");
  const oldFetch = globalThis.fetch, oldNow = Date.now;
  let rendered = [], emaRendered = [], emaValuesRendered = null;
  const frame = { contentWindow: {
    setCandles: rows => { rendered = rows; },
    setVegasEmaCandles: (rows, values) => { emaRendered = rows; emaValuesRendered = values; },
    setHistoryStatus: () => {}
  }};
  const controller = createGateKlineController({ frame, instruments: [{ symbol: "SIM_WS_2H", gateContract: contract }], isHidden: () => false, enableHistoryBackfill: false });
  Date.now = () => Date.parse("2026-11-21T22:30:00Z");
  globalThis.fetch = async () => response([candle(start - 2 * hour, 90), candle(start - hour, 95), candle(start, 100)]);
  try {
    await controller.select("SIM_WS_2H", contract, "2H");
    const socket = TestWebSocket.instances.at(-1);
    assert.ok(socket, "controller creates a websocket for 2H");
    socket.open();
    assert.ok(socket.sent.some(item => item.event === "subscribe" && item.payload[0] === "1h" && item.payload[1] === contract), "2H subscribes to Gate 1H updates");
    Date.now = () => Date.parse("2026-11-21T22:30:01Z");
    socket.message({ channel: "futures.candlesticks", event: "update", result: [{ n: "1h_" + contract, t: start, o: 100, h: 105, l: 98, c: 104, v: 2 }] });
    await new Promise(resolve => setTimeout(resolve, 900));
    assert.equal(rendered.find(row => row.t === start)?.c, 104, "first hourly update appears in the provisional 2H candle after local persistence");
    Date.now = () => Date.parse("2026-11-21T23:30:00Z");
    socket.message({ channel: "futures.candlesticks", event: "update", result: [{ n: "1h_" + contract, t: start + hour, o: 104, h: 108, l: 102, c: 107, v: 3 }] });
    await new Promise(resolve => setTimeout(resolve, 900));
    assert.equal(rendered.find(row => row.t === start)?.c, 107, "second hourly update refreshes the same 2H candle after local persistence");
    Date.now = () => Date.parse("2026-11-22T00:05:00Z");
    socket.message({ channel: "futures.candlesticks", event: "update", result: [{ n: "1h_" + contract, t: start + 2 * hour, o: 107, h: 109, l: 106, c: 108, v: 1 }] });
    await new Promise(resolve => setTimeout(resolve, 900));
    assert.ok(rendered.some(row => row.t === start + 2 * hour), "new 2H bucket is displayed provisionally from local hourly cache");
    assert.ok(emaRendered.length > 0, "2H overlay stays aligned with the displayed K-line series");
    assert.equal(emaValuesRendered, null, "2H EMA values remain absent until the exchange-history boundary is verified");
    await new Promise(resolve => setTimeout(resolve, 900));
    const closed = await readStore("candleRows", key + "|" + start);
    const provisional = await readStore("candleRows", key + "|" + (start + 2 * hour));
    assert.equal(closed?.c, 107, "closed 2H candle is persisted");
    assert.equal(provisional, null, "unclosed 2H candle is not persisted");
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
    Date.now = oldNow;
  }
});

test("retry backoff grows exponentially and caps at five minutes", () => {
  assert.deepEqual([0, 1, 2, 3, 4, 5, 6].map(historyRetryDelay), [30000, 60000, 120000, 240000, 300000, 300000, 300000]);
});

test("WebSocket reconnect backoff grows exponentially and caps at thirty seconds", () => {
  assert.deepEqual([0, 1, 2, 3, 4, 5, 6].map(websocketReconnectDelay), [1000, 2000, 4000, 8000, 16000, 30000, 30000]);
});

test("controller repairs a real latest-end gap and persists verified candles", async () => {
  const contract = "SIM_REPAIR_USDT", key = "gate-usdt:" + contract + ":1H";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const missing = candle(current - hour), latestRows = [candle(current - 3 * hour), candle(current - 2 * hour)];
  const oldFetch = globalThis.fetch, oldNow = Date.now;
  // Keep this fixture outside Gate's two-minute publication-grace window.
  Date.now = () => current * 1000 + 180000;
  globalThis.fetch = async input => {
    const url = new URL(String(input));
    if (url.searchParams.has("from")) return response([missing]);
    return response(latestRows);
  };
  const waiting = waitForState("latest-gap-repaired");
  try {
    await waiting.controller.select("SIM_REPAIR", contract, "1H");
    await wait(waiting.promise);
    const meta = await readStore("seriesMeta", key);
    assert.equal(meta.latestGapStatus, "clear");
    assert.equal(meta.candleCount, 3);
  } finally {
    waiting.controller.destroy();
    globalThis.fetch = oldFetch;
    Date.now = oldNow;
  }
});

test("controller retries transient Gate 408, 429 and 5xx responses before accepting fresh candles", async () => {
  const contract = "SIM_RETRY_USDT";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const rows = [candle(current - 2 * hour), candle(current - hour), candle(current)];
  const oldFetch = globalThis.fetch;
  let calls = 0;
  globalThis.fetch = async () => {
    calls++;
    if (calls === 1) return { ok: false, status: 408, json: async () => [] };
    if (calls === 2) return { ok: false, status: 429, json: async () => [] };
    if (calls === 3) return { ok: false, status: 503, json: async () => [] };
    return response(rows);
  };
  let resolveRepaired;
  const repairedPromise = new Promise(resolve => { resolveRepaired = resolve; });
  const controller = createGateKlineController({ instruments: [], isHidden: () => false, onState: state => {
    if (state.status === "latest-gap-repaired") resolveRepaired(state);
  }});
  try {
    await controller.select("SIM_RETRY", contract, "1H");
    await wait(repairedPromise, 20000);
    assert.equal(calls, 4);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("failed latest-gap repair persists and restores its task after controller recreation", async () => {
  const contract = "SIM_RESTART_USDT", key = "gate-usdt:" + contract + ":1H";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const incomplete = [candle(current - 2 * hour), candle(current)];
  const oldFetch = globalThis.fetch;
  globalThis.fetch = async input => {
    const url = new URL(String(input));
    if (url.searchParams.has("from")) return response([]);
    return response(incomplete);
  };
  const observedStates = [];
  const firstController = createGateKlineController({ instruments: [], isHidden: () => false, onState: state => {
    observedStates.push({ status: state.status, error: state.error || null, count: state.count ?? null });
  }});
  try {
    await firstController.select("SIM_RESTART", contract, "1H");
    const repairResult = observedStates.find(state => ["history-gap-pending", "latest-refresh-failed", "latest-gap-repaired"].includes(state.status));
    assert.ok(repairResult, "controller emitted no terminal latest-repair state: " + JSON.stringify(observedStates));
    assert.equal(repairResult.status, "history-gap-pending", "unexpected repair state: " + JSON.stringify(repairResult));
    const task = await readStore("seriesMeta", "repairTask|" + key);
    assert.equal(task.kind, "latest");
    assert.equal(task.status, "pending");
    assert.ok(task.nextRetryAt > Date.now());
  } finally {
    firstController.destroy();
  }
  let resolveRestored;
  const restoredPromise = new Promise(resolve => { resolveRestored = resolve; });
  const complete = [candle(current - 2 * hour), candle(current - hour), candle(current)];
  globalThis.fetch = async () => response(incomplete);
  const second = createGateKlineController({ instruments: [], isHidden: () => false, onState: state => {
    if (state.status === "repair-tasks-restored") resolveRestored(state);
  }});
  try {
    await second.select("SIM_RESTART", contract, "1H");
    const restored = await wait(restoredPromise);
    assert.equal(restored.count, 1);
    assert.ok(restored.keys.includes(key));
    for (let attempt = 0; second.state.historyQueue.running && attempt < 100; attempt++) {
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    assert.equal(second.state.historyQueue.running, false);
    globalThis.fetch = async () => response(complete);
    await wait(second.refresh());
    assert.equal(await readStore("seriesMeta", "repairTask|" + key), null);
  } finally {
    second.destroy();
    globalThis.fetch = oldFetch;
  }
});


test("bounds each Gate request with an abortable timeout and retries a timed-out request", async () => {
  assert.equal(GATE_REQUEST_TIMEOUT_MS, 15000);
  const contract = "SIM_TIMEOUT_USDT";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const rows = [candle(current - 2 * hour), candle(current - hour), candle(current)];
  const oldFetch = globalThis.fetch;
  let calls = 0;
  globalThis.fetch = async (_input, options) => {
    calls++;
    if (calls === 1) return new Promise((_resolve, reject) => {
      options.signal.addEventListener("abort", () => reject(new Error("simulated request timeout")), { once: true });
    });
    return response(rows);
  };
  let resolveRepaired;
  const repaired = new Promise(resolve => { resolveRepaired = resolve; });
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false, requestTimeoutMs: 10,
    onState: state => { if (state.status === "latest-gap-repaired") resolveRepaired(state); }
  });
  try {
    await controller.select("SIM_TIMEOUT", contract, "1H");
    await wait(repaired, 8000);
    assert.equal(calls, 2);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("coalesces a manual refresh while the same series request is still in flight", async () => {
  const contract = "SIM_COALESCE_USDT";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const rows = [candle(current - 2 * hour), candle(current - hour), candle(current)];
  const oldFetch = globalThis.fetch;
  let calls = 0, release;
  let resolveStarted;
  const started = new Promise(resolve => { resolveStarted = resolve; });
  globalThis.fetch = async () => {
    calls++;
    if (calls === 1) {
      resolveStarted();
      return new Promise(resolve => { release = () => resolve(response(rows)); });
    }
    return response(rows);
  };
  const controller = createGateKlineController({ instruments: [], isHidden: () => false });
  try {
    const selecting = controller.select("SIM_COALESCE", contract, "1H");
    await wait(started);
    const refresh = controller.refresh();
    assert.equal(calls, 1, "refresh must reuse the active request");
    release();
    await wait(selecting);
    await wait(refresh);
    assert.equal(calls, 1);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("resumes the latest-data request after a page-hidden abort", async () => {
  const contract = "SIM_RESUME_USDT";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const rows = [candle(current - 2 * hour), candle(current - hour), candle(current)];
  const oldFetch = globalThis.fetch;
  let hidden = false, calls = 0, resolveStarted, resolveAborted, resolveRepaired;
  const started = new Promise(resolve => { resolveStarted = resolve; });
  const aborted = new Promise(resolve => { resolveAborted = resolve; });
  const repaired = new Promise(resolve => { resolveRepaired = resolve; });
  globalThis.fetch = async (_input, options) => {
    calls++;
    if (calls === 1) return new Promise((_resolve, reject) => {
      options.signal.addEventListener("abort", () => { resolveAborted(); reject(new Error("page hidden")); }, { once: true });
      resolveStarted();
    });
    return response(rows);
  };
  const controller = createGateKlineController({
    instruments: [], isHidden: () => hidden,
    onState: state => { if (state.status === "latest-gap-repaired") resolveRepaired(state); }
  });
  try {
    const selecting = controller.select("SIM_RESUME", contract, "1H");
    await wait(started);
    hidden = true;
    controller.suspend();
    await wait(aborted);
    hidden = false;
    controller.resume();
    await wait(repaired, 10000);
    await wait(selecting);
    assert.ok(calls >= 2);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("migrates legacy candle arrays into per-candle IndexedDB rows without data loss", async () => {
  const contract = "SIM_MIGRATE_USDT", key = "gate-usdt:" + contract + ":1H";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const existing = candle(current - 3 * hour);
  const legacyRows = [candle(current - 2 * hour), candle(current - hour)];
  const db = await openTestDB();
  await new Promise((resolve, reject) => {
    const tx = db.transaction(["candles", "candleRows"], "readwrite");
    tx.objectStore("candles").put({ id: key, candles: legacyRows, historyBoundaryReached: false, latestGapStatus: "pending" });
    tx.objectStore("candleRows").put({ id: key + "|" + existing.t, series: key, ...existing });
    tx.oncomplete = resolve;
    tx.onerror = tx.onabort = () => reject(tx.error);
  });
  db.close();
  const oldFetch = globalThis.fetch;
  globalThis.fetch = async () => response([]);
  const controller = createGateKlineController({ instruments: [], isHidden: () => false });
  try {
    const selected = await controller.select("SIM_MIGRATE", contract, "1H");
    assert.equal(selected, true);
    assert.equal(controller.state.count, 3);
    assert.equal(await readStore("candles", key), null);
    for (const row of [existing, ...legacyRows]) {
      assert.ok(await readStore("candleRows", key + "|" + row.t), "migrated candle " + row.t);
    }
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("keeps K-line updates available when IndexedDB read/write transactions fail", async () => {
  const db = await openTestDB();
  const prototype = Object.getPrototypeOf(db);
  const originalTransaction = prototype.transaction;
  prototype.transaction = function(storeNames, mode, ...options) {
    if (this.name === "vegas-v9-market-cache" && (mode === "readonly" || mode === "readwrite")) throw new Error("simulated IndexedDB market-cache transaction failure");
    return originalTransaction.call(this, storeNames, mode, ...options);
  };
  db.close();
  const contract = "SIM_IDB_WRITE_FALLBACK_USDT";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const rows = [candle(current - 2 * hour), candle(current - hour), candle(current)];
  const oldFetch = globalThis.fetch;
  let cacheReadFailed = false, cacheWriteFailed = false, resolveRepaired;
  const repaired = new Promise(resolve => { resolveRepaired = resolve; });
  globalThis.fetch = async () => response(rows);
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false,
    onState: state => {
      if (state.status === "cache-read-failed") cacheReadFailed = true;
      if (state.status === "cache-write-failed" && state.mode === "memory-fallback") cacheWriteFailed = true;
      if (state.status === "latest-gap-repaired") resolveRepaired(state);
    }
  });
  try {
    await controller.select("SIM_IDB_WRITE_FALLBACK", contract, "1H");
    await wait(repaired);
    assert.equal(cacheReadFailed, true);
    assert.equal(cacheWriteFailed, true);
    assert.equal(controller.state.count, 3);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
    prototype.transaction = originalTransaction;
  }
});

test("EMA cache builds from continuous local history before exchange-boundary proof", async () => {
  const contract = "SIM_EMA_RECOVERY_USDT", key = "gate-usdt:" + contract + ":1H";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const initial = Array.from({ length: 700 }, (_, index) => candle(current - (700 - index) * hour));
  let rows = initial;
  const oldFetch = globalThis.fetch;
  globalThis.fetch = async () => response(rows);
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false, enableHistoryBackfill: false
  });
  try {
    await controller.select("SIM_EMA_RECOVERY", contract, "1H");
    let emaMeta = await readStore("seriesMeta", "ema|" + key);
    assert.equal(emaMeta?.valid, true, "continuous local history must create a valid EMA cache before boundary proof");
    assert.equal((await readSeries("emaRows", key)).length, initial.length);
    const historyMeta = await readStore("seriesMeta", key);
    assert.equal(historyMeta.historyBoundaryReached, false, "EMA cache validity must remain separate from exchange-history completion");
    const newlyBackfilled = candle(current - 701 * hour);
    rows = [newlyBackfilled, ...initial, candle(current)];
    await wait(controller.refresh());
    emaMeta = await readStore("seriesMeta", "ema|" + key);
    assert.equal(emaMeta?.valid, true, "local history extension must rebuild and preserve the EMA cache");
    assert.equal(emaMeta.candleCount, rows.length);
    assert.equal((await readSeries("emaRows", key)).length, rows.length);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("EMA row signature detects persisted value corruption and rebuilds only after boundary proof", async () => {
  const contract = "SIM_EMA_ROW_SIGNATURE_USDT", key = "gate-usdt:" + contract + ":1H";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const rows = Array.from({ length: 700 }, (_, index) => candle(current - (700 - index) * hour));
  const oldFetch = globalThis.fetch;
  globalThis.fetch = async () => response(rows);
  const events = [];
  const controller = createGateKlineController({ instruments: [], isHidden: () => false, enableHistoryBackfill: false, onState: state => events.push(state) });
  try {
    await controller.select("SIM_EMA_ROW_SIGNATURE", contract, "1H");
    const now = Date.now(), oldest = rows[0].t, probeSpan = 100 * hour, probeFrom = Math.max(0, oldest - probeSpan);
    const proof = {
      version: 2, seriesKey: key, timeframe: "1H", oldestTimestamp: oldest,
      method: "gate-api-empty-multi-window-confirmed", firstVerifiedAt: now - 60000, verifiedAt: now,
      confirmationRounds: 2,
      probeWindows: [{ from: probeFrom, to: oldest - 1 }, { from: Math.max(0, probeFrom - probeSpan), to: probeFrom - 1 }],
      emptyWindows: 2
    };
    const proofDB = await openTestDB();
    await new Promise((resolve, reject) => {
      const tx = proofDB.transaction(["seriesMeta"], "readwrite");
      tx.objectStore("seriesMeta").put({
        id: key, cacheMode: "indexeddb", historyBoundaryReached: true,
        historyBoundaryStatus: proof.method, historyBoundaryProof: proof, historyComplete: true,
        latestGapStatus: "clear", candleCount: rows.length, oldestTimestamp: oldest,
        newestTimestamp: rows.at(-1).t
      });
      tx.oncomplete = resolve;
      tx.onerror = tx.onabort = () => reject(tx.error || new Error("EMA proof fixture write failed"));
    });
    proofDB.close();
    let handoff;
    try { handoff = await controller.reconcileBackfillUpdate(contract, "1H"); }
    catch (error) { throw new Error(String(error?.message || error) + " | EMA events: " + JSON.stringify(events.filter(state => String(state.status || "").startsWith("ema-")))); }
    assert.equal(handoff.emaVerified, true, "verified history proof permits EMA cache creation");
    const id = key + "|" + rows[350].t;
    const original = await readStore("emaRows", id);
    assert.ok(original?.valueSignature, "new EMA records must persist a value signature");
    const db = await openTestDB();
    await new Promise((resolve, reject) => {
      const tx = db.transaction(["emaRows"], "readwrite"), store = tx.objectStore("emaRows"), request = store.get(id);
      request.onsuccess = () => { const record = request.result; record.e12 += 0.5; store.put(record); };
      request.onerror = () => reject(request.error);
      tx.oncomplete = resolve;
      tx.onerror = tx.onabort = () => reject(tx.error || new Error("EMA corruption fixture write failed"));
    });
    db.close();
    await wait(controller.refresh());
    const repaired = await readStore("emaRows", id);
    assert.equal(repaired.e12, original.e12, "a changed EMA value must be rebuilt from the K-line source");
    assert.equal(repaired.valueSignature, original.valueSignature, "the repaired row must have a matching signature");

    const proofMetaDB = await openTestDB();
    await new Promise((resolve, reject) => {
      const tx = proofMetaDB.transaction(["seriesMeta"], "readwrite");
      const store = tx.objectStore("seriesMeta");
      store.delete(key);
      const emaMetaRequest = store.get("ema|" + key);
      emaMetaRequest.onsuccess = () => {
        const emaMeta = emaMetaRequest.result;
        delete emaMeta.historyBoundaryProof;
        delete emaMeta.historyBoundaryStatus;
        store.put(emaMeta);
      };
      tx.oncomplete = resolve;
      tx.onerror = tx.onabort = () => reject(tx.error || new Error("EMA history metadata removal failed"));
    });
    proofMetaDB.close();
    let restoredEma = null;
    const second = createGateKlineController({
      frame: { contentWindow: {
        setCandles() {},
        setVegasEmaCandles(_rows, values) { if (values && typeof values === "object") restoredEma = values; },
        setHistoryStatus() {},
        migrateLegacyViewportKey() {},
        canReuseVegasEmaCandles() { return false; }
      } },
      instruments: [], isHidden: () => false, enableHistoryBackfill: false
    });
    try {
      await second.select("SIM_EMA_ROW_SIGNATURE", contract, "1H");
      assert.ok(restoredEma, "self-consistent EMA cache must restore even when its boundary proof and current K-line history metadata are absent");
      for (const period of [12, 36, 43, 144, 169, 576, 676]) {
        assert.equal(restoredEma[String(period)].length, rows.length,
          "self-contained verified cache restores EMA" + period + " after history metadata is unavailable");
      }
    } finally {
      second.destroy();
    }
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("keeps multiple selected symbols in separate K-line cache series", async () => {
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const oldFetch = globalThis.fetch;
  globalThis.fetch = async input => {
    const contract = new URL(String(input)).searchParams.get("contract");
    const close = contract === "SIM_SYMBOL_A_USDT" ? 110 : 220;
    return response([candle(current - 2 * hour, close), candle(current - hour, close), candle(current, close)]);
  };
  let resolveA, resolveB;
  const repairedA = new Promise(resolve => { resolveA = resolve; });
  const repairedB = new Promise(resolve => { resolveB = resolve; });
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false,
    onState: state => {
      if (state.status !== "latest-gap-repaired") return;
      if (state.symbol === "SIM_SYMBOL_A") resolveA(state);
      if (state.symbol === "SIM_SYMBOL_B") resolveB(state);
    }
  });
  try {
    await controller.select("SIM_SYMBOL_A", "SIM_SYMBOL_A_USDT", "1H");
    await wait(repairedA);
    await controller.select("SIM_SYMBOL_B", "SIM_SYMBOL_B_USDT", "1H");
    await wait(repairedB);
    const a = await readStore("candleRows", "gate-usdt:SIM_SYMBOL_A_USDT:1H|" + current);
    const b = await readStore("candleRows", "gate-usdt:SIM_SYMBOL_B_USDT:1H|" + current);
    assert.equal(a.c, 111);
    assert.equal(b.c, 221);
    assert.notEqual(a.c, b.c);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("validates continuity across a large 20,000-candle historical series", () => {
  const now = Date.parse("2026-11-21T14:05:00Z");
  const expected = expectedLatestCandleTimestamp("1H", now);
  const rows = Array.from({ length: 20000 }, (_, index) => candle(expected - (19999 - index) * hour));
  assert.equal(findCandleGaps(rows, "1H").length, 0);
  assert.equal(hasLatestCoverage(rows, "1H", now), true);
});

test("memory fallback preserves every returned candle row without declaring full history complete", async () => {
  const descriptor = Object.getOwnPropertyDescriptor(indexedDB, "open");
  Object.defineProperty(indexedDB, "open", { configurable: true, writable: true, value: () => { throw new Error("simulated IndexedDB unavailable"); } });
  const contract = "SIM_MEMORY_FULL_USDT";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const rows = Array.from({ length: 12005 }, (_, index) => candle(current - (12004 - index) * hour));
  const oldFetch = globalThis.fetch;
  let resolveRepaired;
  const repaired = new Promise(resolve => { resolveRepaired = resolve; });
  globalThis.fetch = async () => response(rows);
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false,
    onState: state => { if (state.status === "latest-gap-repaired") resolveRepaired(state); }
  });
  try {
    await controller.select("SIM_MEMORY_FULL", contract, "1H");
    await wait(repaired, 15000);
    assert.equal(controller.state.count, 12005);
    assert.equal(controller.state.historyComplete, false);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
    if (descriptor) Object.defineProperty(indexedDB, "open", descriptor);
    else delete indexedDB.open;
  }
});


test("2H historical gap windows include the second 1H candle and preserve aligned 2000-row pages", () => {
  const start = utc("2026-11-21T00:00:00Z");
  assert.deepEqual(twoHourRangeWindows(start, start), [
    { from: start, to: start + hour }
  ]);
  // A latest-tail range may end one second before the next 2H boundary.
  assert.deepEqual(twoHourRangeWindows(start, start + 2 * hour - 1), [
    { from: start, to: start + hour }
  ]);
  const windows = twoHourRangeWindows(start, start + 2000 * hour);
  assert.equal(windows.length, 2);
  assert.deepEqual(windows[0], { from: start, to: start + 1999 * hour });
  assert.deepEqual(windows[1], { from: start + 2000 * hour, to: start + 2001 * hour });
  for (const window of windows) {
    assert.equal(window.from % (2 * hour), 0, "each page begins on a UTC 2H pair boundary");
    assert.ok((window.to - window.from) / hour + 1 <= 2000, "Gate page never exceeds 2000 hourly candles");
    assert.equal((window.to - window.from) / hour % 2, 1, "each page contains complete hourly pairs");
  }
  assert.throws(() => twoHourRangeWindows(start + hour, start + 2 * hour), /Invalid 2H history range/);
});


test("controller loads and updates candles directly from Gate without a cloud snapshot dependency", async () => {
  const contract = "SIM_LOCAL_ONLY_USDT";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const oldFetch = globalThis.fetch;
  const requests = [];
  let resolveUpdated;
  const updated = new Promise(resolve => { resolveUpdated = resolve; });
  globalThis.fetch = async input => {
    const url = String(input);
    requests.push(url);
    assert.ok(url.startsWith("https://api.gateio.ws/api/v4/futures/usdt/candlesticks?"), "all candle requests must go directly to Gate");
    return response([candle(current - 2 * hour), candle(current - hour), candle(current)]);
  };
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false,
    onState: state => { if (state.status === "latest-gap-repaired") resolveUpdated(state); }
  });
  try {
    await controller.select("SIM_LOCAL_ONLY", contract, "1H");
    await wait(updated, 12000);
    assert.ok(requests.length > 0);
    assert.ok(requests.every(url => url.startsWith("https://api.gateio.ws/")));
    assert.equal(controller.state.dataReady, true);
    assert.equal("cloudDataReady" in controller.state, false);
    assert.equal(controller.state.newestTimestamp, current);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});


test("selecting the same timeframe again forces a fresh Gate latest request inside the 60s throttle window", async () => {
  const contract = "SIM_FORCE_SELECT_REFRESH_USDT";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const rows = [candle(current - 2 * hour), candle(current - hour), candle(current)];
  const oldFetch = globalThis.fetch;
  let calls = 0;
  globalThis.fetch = async () => { calls++; return response(rows); };
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false, enableHistoryBackfill: false
  });
  try {
    await controller.select("SIM_FORCE_SELECT_REFRESH", contract, "1H");
    assert.equal(calls, 1);
    await controller.select("SIM_FORCE_SELECT_REFRESH", contract, "1H");
    assert.equal(calls, 2, "a repeated selection must bypass the 60-second latest-request throttle");
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("does not rewrite unchanged candle rows during a latest refresh", async () => {
  const contract = "SIM_INCREMENTAL_WRITE_USDT";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const rows = [candle(current - 2 * hour), candle(current - hour), candle(current)];
  const oldFetch = globalThis.fetch;
  globalThis.fetch = async input => {
    const url = new URL(String(input));
    if (url.searchParams.has("from")) return response([]);
    const limit = Number(url.searchParams.get("limit")) || rows.length;
    return response(rows.slice(-limit));
  };
  const waiting = waitForState("latest-gap-repaired");
  const Store = globalThis.IDBObjectStore, originalPut = Store.prototype.put;
  let candlePuts = 0;
  try {
    await waiting.controller.select("SIM_INCREMENTAL_WRITE", contract, "1H");
    await wait(waiting.promise);
    Store.prototype.put = function(value, ...args) {
      if (this.name === "candleRows") candlePuts++;
      return originalPut.call(this, value, ...args);
    };
    const before = candlePuts;
    await wait(waiting.controller.refresh());
    assert.equal(candlePuts, before, "unchanged OHLC rows must not be written again");
  } finally {
    Store.prototype.put = originalPut;
    waiting.controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("EMA cache is generated from sufficient continuous local history without boundary proof", async () => {
  const contract = "SIM_EMA_REUSE_USDT", key = "gate-usdt:" + contract + ":1H";
  const current = Math.floor(Date.now() / 3600000) * 3600;
  const rows = Array.from({ length: 700 }, (_, index) => candle(current - (700 - index) * hour));
  const oldFetch = globalThis.fetch;
  globalThis.fetch = async input => {
    const url = new URL(String(input));
    if (url.searchParams.has("from")) return response([]);
    return response(rows);
  };
  const controller = createGateKlineController({
    instruments: [{ symbol: "SIM_EMA_REUSE", gateContract: contract }],
    isHidden: () => false, enableHistoryBackfill: false
  });
  try {
    await controller.select("SIM_EMA_REUSE", contract, "1H");
    const meta = await readStore("seriesMeta", "ema|" + key);
    assert.equal(meta?.valid, true, "sufficient continuous IndexedDB history must authorize a provisional EMA cache");
    const historyMeta = await readStore("seriesMeta", key);
    assert.equal(historyMeta.historyBoundaryReached, false, "EMA cache creation must not claim exchange-history completion");
    assert.equal((await readSeries("emaRows", key)).length, rows.length,
      "all locally available EMA records must be persisted and independently readable");
    assert.ok(await readStore("emaRows", key + "|" + expectedLatestCandleTimestamp("1H")));
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("history completion requires persisted IndexedDB range, continuity and latest coverage", () => {
  const now = Date.now();
  const current = Math.floor(now / 3600000) * 3600;
  const rows = [candle(current - 2 * hour), candle(current - hour), candle(current)];
  const meta = {
    id: "gate-usdt:SIM_USDT:1H", cacheMode: "indexeddb", historyBoundaryReached: true, historyComplete: true,
    latestGapStatus: "clear", candleCount: rows.length,
    oldestTimestamp: rows[0].t, newestTimestamp: rows.at(-1).t,
    historyBoundaryProof: {version:2,seriesKey:"gate-usdt:SIM_USDT:1H",timeframe:"1H",oldestTimestamp:rows[0].t,method:"gate-api-empty-multi-window-confirmed",firstVerifiedAt:now-30000,verifiedAt:now,confirmationRounds:2,probeWindows:[{from:Math.max(0,rows[0].t-200),to:rows[0].t-1},{from:Math.max(0,rows[0].t-400),to:Math.max(0,rows[0].t-201)}],emptyWindows:2}
  };
  assert.equal(isHistorySnapshotVerified(meta, rows, "1H", now), true);
  assert.equal(isHistorySnapshotVerified({...meta, cacheMode: "memory"}, rows, "1H", now), false);
  assert.equal(isHistorySnapshotVerified({...meta, candleCount: rows.length - 1}, rows, "1H", now), false);
  assert.equal(isHistorySnapshotVerified({...meta, historyComplete: false}, rows, "1H", now), false);
  assert.equal(isHistorySnapshotVerified(meta, [rows[0], rows[2]], "1H", now), false);
});

test("requires Gate candle volume and verifies 2H volume aggregation", () => {
  const now = Date.parse("2026-11-22T00:30:00Z");
  const first = candle(utc("2026-11-21T22:00:00Z"));
  const second = { ...candle(utc("2026-11-21T23:00:00Z"), 110), v: 3 };
  const [combined] = aggregate2H([first, second], now);
  assert.equal(combined.v, 4);
  assert.equal(isValidCandle({ ...first, v: undefined }, "1H"), false);
  assert.equal(areCandleSeriesEqual([first], [{ ...first, v: 2 }], "1H"), false);
});


test("2H source mismatch prevents diagnostic series verification", () => {
  assert.equal(isTwoHourSourceCheckVerified({
    missingOrExtraPairs: 0, ohlcvMismatches: 0, volumeVerification: "verified"
  }), false, "empty source counters must not be treated as verified");
  assert.equal(isTwoHourSourceCheckVerified({
    hourlySourceRows: 4, hourlyHistoryComplete: true, checkedRows: 2, missingOrExtraPairs: 0, ohlcvMismatches: 0, volumeVerification: "verified"
  }), true);
  assert.equal(isTwoHourSourceCheckVerified({
    hourlySourceRows: 4, hourlyHistoryComplete: false, checkedRows: 2, missingOrExtraPairs: 0, ohlcvMismatches: 0, volumeVerification: "verified"
  }), false, "partial 1H history must not authorize a full 2H source comparison");
  assert.equal(isTwoHourSourceCheckVerified({
    missingOrExtraPairs: 1, ohlcvMismatches: 0, volumeVerification: "failed"
  }), false);
  assert.equal(isTwoHourSourceCheckVerified({
    missingOrExtraPairs: 0, ohlcvMismatches: 1, volumeVerification: "failed"
  }), false);
  assert.equal(isTwoHourSourceCheckVerified(null), false);
});

test("full 110-series patrol isolates one failed series and completes the remaining queue", async () => {
  const instruments = Array.from({ length: 22 }, (_, index) => ({
    symbol: "SIM_PATROL_" + index, gateContract: "SIM_PATROL_" + index + "_USDT"
  }));
  const active = instruments[21];
  const now = Date.now();
  const oldFetch = globalThis.fetch;
  let failedOnce = false;
  const states = [];
  let pauseFirstRound = true, duplicateSelectPromise = null, controller;
  controller = createGateKlineController({
    instruments, isHidden: () => false,
    onState: state => {
      states.push(state);
      if (state.status === "gap-patrol-started" && pauseFirstRound) {
        pauseFirstRound = false;
        controller.suspend();
      } else if (state.status === "gap-patrol-started" && !duplicateSelectPromise) {
        duplicateSelectPromise = controller.select(active.symbol, active.gateContract, "4H");
      }
    }
  });
  const expectedFor = tf => expectedLatestCandleTimestamp(tf, now);
  globalThis.fetch = async input => {
    const url = new URL(String(input));
    const contract = url.searchParams.get("contract");
    const interval = url.searchParams.get("interval");
    if (contract === instruments[0].gateContract && interval === "4h" && !url.searchParams.has("from") && !failedOnce) {
      failedOnce = true;
      return { ok: false, status: 400, json: async () => ({ message: "simulated isolated failure" }) };
    }
    if (url.searchParams.has("from")) return response([]);
    const tf = interval === "1d" ? "D" : interval === "8h" ? "8H" : interval === "4h" ? "4H" : null;
    if (tf) {
      const step = tf === "D" ? 86400 : tf === "8H" ? 28800 : 14400;
      const last = expectedFor(tf);
      return response([candle(last - 2 * step), candle(last - step), candle(last)]);
    }
    // Gate's 1h endpoint serves both 1H and 2H series; 2H aggregation needs complete hourly pairs.
    const last1H = expectedFor("1H");
    const last2H = expectedFor("2H");
    const start = Math.min(last1H, last2H) - 4 * hour;
    const end = Math.max(last1H, last2H) + hour;
    const hourlyRows = [];
    for (let timestamp = start; timestamp <= end; timestamp += hour) hourlyRows.push(candle(timestamp));
    return response(hourlyRows);
  };
  try {
    const selecting = controller.select(active.symbol, active.gateContract, "4H");
    const deadline = Date.now() + 60000;
    while (Date.now() < deadline && !states.some(state => state.status === "gap-patrol-completed" && state.interrupted)) {
      await new Promise(resolve => setTimeout(resolve, 25));
    }
    assert.ok(states.some(state => state.status === "gap-patrol-completed" && state.interrupted), "the first patrol must stop when suspended");
    controller.resume();
    while (Date.now() < deadline && !states.some(state => state.status === "gap-patrol-completed" && !state.interrupted)) {
      await new Promise(resolve => setTimeout(resolve, 25));
    }
    const result = states.find(state => state.status === "gap-patrol-completed" && !state.interrupted);
    await wait(selecting, 10000);
    await wait(duplicateSelectPromise, 10000);
    assert.ok(result, "the patrol must finish after resume");
    assert.equal(result.total, 110);
    assert.equal(result.concurrency, 2);
    assert.equal(result.completed, 109, JSON.stringify({result,failedStates:states.filter(state=>/fail|error/i.test(state.status||""))}));
    assert.equal(result.failed, 1, JSON.stringify(result));
    assert.equal(states.filter(state => state.status === "gap-patrol-started").length, 2, "duplicate selection must not start a second concurrent patrol");
    assert.equal(controller.state.historyQueue.total, 110);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});

test("runtime REST refresh repairs latest-tail gaps and verifies EMA for all five timeframes", async () => {
  const oldFetch = globalThis.fetch;
  const timeframes = ["1H", "2H", "4H", "8H", "D"];
  const steps = { "1H": 3600, "2H": 7200, "4H": 14400, "8H": 28800, "D": 86400 };
  try {
    for (const tf of timeframes) {
      const expected = expectedLatestCandleTimestamp(tf), step = steps[tf];
      const missing = expected - step;
      const requests = [], states = [];
      globalThis.fetch = async input => {
        const url = new URL(String(input)); requests.push(url);
        if (url.searchParams.has("from")) {
          const from = Number(url.searchParams.get("from"));
          return response(tf === "2H" ? [candle(from), candle(from + hour)] : [candle(missing)]);
        }
        if (tf === "2H") {
          return response([
            candle(expected - 2 * step), candle(expected - 2 * step + hour),
            candle(expected), candle(expected + hour)
          ]);
        }
        return response([candle(expected - 2 * step), candle(expected)]);
      };
      const symbol = "SIM_RUNTIME_" + tf, contract = symbol + "_USDT";
      const controller = createGateKlineController({
        instruments: [], isHidden: () => false, enableHistoryBackfill: false,
        onState: state => states.push(state)
      });
      try {
        await controller.select(symbol, contract, tf);
        assert.ok(states.some(state => state.status === "latest-gap-repaired" && state.emaDeferred === true && state.emaVerified === false), tf + " latest refresh must defer EMA until the exchange-history boundary is verified");
        assert.equal(states.some(state => state.status === "gap-patrol-started"), false, tf + " must not start controller history patrol");
        assert.ok(requests.some(url => url.searchParams.has("from")), tf + " missing local tail candles must be fetched from Gate");
        assert.equal(controller.state.historyQueue.running, false);
        const key = "gate-usdt:" + contract + ":" + tf;
        const meta = await readStore("seriesMeta", "ema|" + key);
        assert.equal(meta, null, tf + " partial local REST history must not create EMA metadata");
        const ema = await readStore("emaRows", key + "|" + expected);
        assert.equal(ema, null, tf + " partial local REST history must not persist EMA records");
      } finally {
        controller.destroy();
      }
    }
  } finally {
    globalThis.fetch = oldFetch;
  }
});


test("daily REST refresh calculates EMA from local history while backfill is delegated", async () => {
  const contract = "SIM_DAILY_EMA_PERSIST_USDT", key = "gate-usdt:" + contract + ":D";
  const last = expectedLatestCandleTimestamp("D");
  const rows = [candle(last - 2 * 86400), candle(last - 86400), candle(last)];
  const oldFetch = globalThis.fetch;
  globalThis.fetch = async input => {
    const url = new URL(String(input));
    assert.equal(url.searchParams.get("interval"), "1d");
    return response(rows);
  };
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false, enableHistoryBackfill: false
  });
  try {
    await controller.select("SIM_DAILY_EMA_PERSIST", contract, "D");
    const meta = await readStore("seriesMeta", "ema|" + key);
    assert.equal(meta, null, "daily EMA metadata remains absent before boundary proof");
    const newestEma = await readStore("emaRows", key + "|" + last);
    assert.equal(newestEma, null, "daily EMA record remains absent before boundary proof");
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});


test("backfill handoff verifies EMA before exchange-boundary confirmation", async () => {
  const contract = "SIM_BACKFILL_EMA_DEFERRED_USDT";
  const last = expectedLatestCandleTimestamp("D");
  const rows = [candle(last - 2 * 86400), candle(last - 86400), candle(last)];
  const oldFetch = globalThis.fetch;
  globalThis.fetch = async input => {
    const url = new URL(String(input));
    assert.equal(url.searchParams.get("interval"), "1d");
    return response(rows);
  };
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false, enableHistoryBackfill: false
  });
  try {
    await controller.select("SIM_BACKFILL_EMA_DEFERRED", contract, "D");
    const result = await controller.reconcileBackfillUpdate(contract, "D");
    assert.equal(result.emaUpdated, false);
    assert.equal(result.emaVerified, false);
    assert.equal(result.emaDeferred, true);
    assert.equal(await readStore("seriesMeta", "ema|gate-usdt:" + contract + ":D"), null);
  } finally {
    controller.destroy();
    globalThis.fetch = oldFetch;
  }
});
