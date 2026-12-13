import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import "fake-indexeddb/auto";

const { aggregate2H, aggregate2HLive, buildPatrolPlan, createGateKlineController, emaCandlesForRender, expectedLatestCandleTimestamp, findCandleGaps, findRealtimeCandleGaps, findMissingRangeTimestamps, isValidCandle, GATE_REQUEST_TIMEOUT_MS, hasLatestCoverage, historyRetryDelay, twoHourRangeWindows, mergePendingWriteRows, mergeCandleRows, candleSourceWins, isHistoryCacheConsistent, areCandleSeriesEqual, isHistorySnapshotVerified, isTwoHourSourceCheckVerified, inspectCandleCacheIntegrity } = await import("../kline/gate-kline-controller.js");
const { websocketReconnectDelay } = await import("../kline/gate-websocket-subscriptions.js");
const { sameEmaCandleSeries } = await import("../kline/v10-vegas-ema.js");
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

function waitForStore(storeName,key,predicate,timeoutMs=7000){
  return new Promise((resolve,reject)=>{
    let settled=false,timer=0;
    const finish=(error,value)=>{
      if(settled)return;
      settled=true;
      if(timer)clearTimeout(timer);
      if(error)reject(error);else resolve(value);
    };
    const poll=async()=>{
      if(settled)return;
      try{
        const value=await readStore(storeName,key);
        if(predicate(value)){finish(null,value);return}
        if(!settled)timer=setTimeout(poll,10);
      }catch(error){finish(error)}
    };
    timer=setTimeout(()=>finish(new Error("Timed out waiting for IndexedDB record: "+storeName+"/"+key)),timeoutMs);
    void poll();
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

async function seedSeries(key,tf,rows,metaPatch={}){
 const db=await openTestDB();
 return new Promise((resolve,reject)=>{
  const tx=db.transaction(["candleRows","seriesMeta"],"readwrite"),store=tx.objectStore("candleRows");
  for(const row of rows)store.put({id:key+"|"+row.t,series:key,...row});
  tx.objectStore("seriesMeta").put({id:key,source:"Gate USDT perpetual",schemaVersion:3,cacheMode:"indexeddb",historyBoundaryReached:false,historyComplete:false,latestGapStatus:"clear",requestStatus:"test-seed",candleCount:rows.length,oldestTimestamp:rows[0]?.t??null,newestTimestamp:rows.at(-1)?.t??null,...metaPatch});
  tx.oncomplete=()=>{db.close();resolve(true)};
  tx.onerror=tx.onabort=()=>{const error=tx.error||new Error("Test K-line cache seed failed");db.close();reject(error)};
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

test("realtime gap detection follows incoming candle boundaries across the full cached series",()=>{
 const base=utc("2026-11-21T00:00:00Z");
 const existing=[candle(base),candle(base+hour)];
 const incoming=[candle(base+3*hour)];
 assert.deepEqual(findRealtimeCandleGaps(existing,incoming,"1H"),[
  {from:base+2*hour,to:base+2*hour,missingCount:1,misaligned:false}
 ]);
 // A gap unrelated to the newly received boundary is not re-reported on every tick.
 const oldGap=[candle(base),candle(base+2*hour),candle(base+3*hour)];
 assert.deepEqual(findRealtimeCandleGaps(oldGap,[candle(base+4*hour)],"1H"),[]);
 // A batch containing a gap is also detected, even without an earlier cached row.
 assert.equal(findRealtimeCandleGaps([], [candle(base),candle(base+2*hour)],"1H").length,1);
});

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
test("empty IndexedDB cache initializes keyed metadata on the first realtime write", async () => {
 const contract="SIM_EMPTY_CACHE_FIRST_READ_USDT",key="gate-usdt:"+contract+":1H",current=Math.floor(Date.now()/3600000)*3600;
 const controller=createGateKlineController({instruments:[],isHidden:()=>false});
 try{
  await controller.select("SIM_EMPTY_CACHE_FIRST_READ",contract,"1H");
  await controller.ingestRealtime(contract,"1H",[candle(current-2*hour),candle(current-hour),candle(current)]);
  await new Promise(resolve=>setTimeout(resolve,700));
  const meta=await readStore("seriesMeta",key);
  assert.ok(meta,"first realtime write must persist series metadata");
  assert.equal(meta.id,key,"metadata primary key must always be present");
  assert.equal(meta.candleCount,3);
 }finally{controller.destroy()}
});
 
test("IndexedDB cache reads defer deep integrity inspection until after cache-first display", async () => {
 const source=await readFile(new URL("../kline/gate-kline-controller.js",import.meta.url),"utf8");
 const read=source.match(/async function read\(key\)\{[\s\S]*?\n \}\n function scheduleCacheMaintenance/);
 assert.ok(read,"IndexedDB read path must remain explicit");
 assert.doesNotMatch(read[0],/inspectCandleCacheIntegrity/,"deep integrity inspection must not block the cached candle read");
 assert.doesNotMatch(read[0],/cacheIntegrityStatus==="pending"/,"routine write-pending metadata must not trigger a full-history integrity scan");
 assert.match(read[0],/candles:merge\(persistedRows/,"normalized cached candles must be returned immediately");
 const maintenance=source.slice(source.indexOf("function scheduleCacheMaintenance"),source.indexOf("async function writeUnlocked"));
 assert.match(maintenance,/inspectCandleCacheIntegrity/,"deep integrity inspection remains in background maintenance");
 assert.match(maintenance,/source:"background-cache-maintenance"/,"background mismatches must still trigger targeted repair");
});

test("cache reads emit a repair event and revoke stale completion when metadata count is wrong", async () => {
 const contract="SIM_CACHE_MISMATCH_READ_USDT",key="gate-usdt:"+contract+":1H",expected=expectedLatestCandleTimestamp("1H"),oldFetch=globalThis.fetch,events=[];
 const db=await openTestDB(),seedTx=db.transaction(["candleRows","seriesMeta"],"readwrite");
 seedTx.objectStore("candleRows").put({id:key+"|"+(expected-hour),series:key,...candle(expected-hour)});
 seedTx.objectStore("candleRows").put({id:key+"|"+expected,series:key,...candle(expected)});
 seedTx.objectStore("seriesMeta").put({id:key,historyComplete:true,historyBoundaryReached:true,candleCount:0,oldestTimestamp:expected-hour,newestTimestamp:expected,historyBoundaryStatus:"gate-api-empty-multi-window-confirmed",historyBoundaryProof:{version:1,seriesKey:key,timeframe:"1H",oldestTimestamp:expected-hour,method:"gate-api-empty-multi-window-confirmed",verifiedAt:Date.now(),probeWindows:[{from:expected-hour-7200,to:expected-hour-1},{from:expected-hour-14400,to:expected-hour-7201}],emptyWindows:2}});
 await new Promise((resolve,reject)=>{seedTx.oncomplete=resolve;seedTx.onerror=seedTx.onabort=()=>reject(seedTx.error)});db.close();
 globalThis.fetch=async()=>response([candle(expected-2*hour),candle(expected-hour),candle(expected)]);
 const controller=createGateKlineController({instruments:[],isHidden:()=>false,onState:state=>events.push(state)});
 try{
  await wait(controller.select("SIM_CACHE_MISMATCH_READ",contract,"1H"));
  for(let attempt=0;attempt<30&&!events.some(state=>state.status==="cache-integrity-mismatch");attempt++)await new Promise(resolve=>setTimeout(resolve,10));
  const event=events.find(state=>state.status==="cache-integrity-mismatch");
  assert.ok(event,"background integrity mismatch must be surfaced to the runtime");
  assert.equal(event.source,"background-cache-maintenance");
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

test("controller accepts realtime candles through the global subscription handoff", async () => {
  const contract = "SIM_GLOBAL_INGEST_USDT", key = "gate-usdt:" + contract + ":1H";
  const now = Math.floor(Date.now() / 3600000) * 3600;
  const oldFetch = globalThis.fetch;
  globalThis.fetch = async () => response([candle(now - 2 * hour), candle(now - hour), candle(now)]);
  const controller = createGateKlineController({ instruments: [], isHidden: () => false });
  try {
    await controller.select("SIM_GLOBAL_INGEST", contract, "1H");
    assert.equal(typeof controller.ingestRealtime, "function");
    assert.equal(await controller.ingestRealtime(contract, "1H", [{n:"1h_"+contract,t:now,o:150,h:153,l:148,c:152,v:5}]), true);
    await new Promise(resolve => setTimeout(resolve, 900));
    const row = await readStore("candleRows", key + "|" + now);
    assert.equal(row?.c, 152);
  } finally { controller.destroy(); globalThis.fetch = oldFetch; }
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
  const controller = createGateKlineController({ instruments: [], isHidden: () => false });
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

test("global 1H subscription updates live 2H rendering and persists only closed 2H bars", async () => {
  const contract="SIM_WS_2H_USDT",key="gate-usdt:"+contract+":2H",start=utc("2026-11-21T22:00:00Z");
  const oldFetch=globalThis.fetch,oldNow=Date.now;let rendered=[],emaRendered=[];
  const frame={contentWindow:{setCandles:rows=>{rendered=rows},setVegasEmaCandles:rows=>{emaRendered=rows},setHistoryStatus:()=>{}}};
  const controller=createGateKlineController({frame,instruments:[{symbol:"SIM_WS_2H",gateContract:contract}],isHidden:()=>false});
  Date.now=()=>Date.parse("2026-11-21T22:30:00Z");
  globalThis.fetch=async()=>response([candle(start-2*hour,90),candle(start-hour,95),candle(start,100)]);
  try{
    await controller.select("SIM_WS_2H",contract,"2H");
    Date.now=()=>Date.parse("2026-11-21T22:30:01Z");
    await controller.ingestRealtime(contract,"1H",[{n:"1h_"+contract,t:start,o:100,h:105,l:98,c:104,v:2}]);
    await new Promise(resolve=>setTimeout(resolve,900));
    assert.equal(rendered.find(row=>row.t===start)?.c,104);
    Date.now=()=>Date.parse("2026-11-21T23:30:00Z");
    await controller.ingestRealtime(contract,"1H",[{n:"1h_"+contract,t:start+hour,o:104,h:108,l:102,c:107,v:3}]);
    await new Promise(resolve=>setTimeout(resolve,900));
    assert.equal(rendered.find(row=>row.t===start)?.c,107);
    Date.now=()=>Date.parse("2026-11-22T00:05:00Z");
    await controller.ingestRealtime(contract,"1H",[{n:"1h_"+contract,t:start+2*hour,o:107,h:109,l:106,c:108,v:1}]);
    await new Promise(resolve=>setTimeout(resolve,900));
    assert.ok(rendered.some(row=>row.t===start+2*hour));
    assert.ok(emaRendered.length>0);
    assert.equal((await readStore("candleRows",key+"|"+start))?.c,107);
    assert.equal(await readStore("candleRows",key+"|"+(start+2*hour)),null);
  }finally{controller.destroy();globalThis.fetch=oldFetch;Date.now=oldNow;}
});

test("retry backoff grows exponentially and caps at five minutes", () => {
  assert.deepEqual([0, 1, 2, 3, 4, 5, 6].map(historyRetryDelay), [30000, 60000, 120000, 240000, 300000, 300000, 300000]);
});

test("WebSocket reconnect backoff grows exponentially and caps at thirty seconds", () => {
  assert.deepEqual([0, 1, 2, 3, 4, 5, 6].map(websocketReconnectDelay), [1000, 2000, 4000, 8000, 16000, 30000, 30000]);
});

test("native daily Gate REST request is abortable and retries a timed-out request", async () => {
  const contract="SIM_DAILY_TIMEOUT_USDT",expected=expectedLatestCandleTimestamp("D");
  const rows=[candle(expected-2*86400),candle(expected-86400),candle(expected)];
  const oldFetch=globalThis.fetch;let calls=0,resolveUpdated;
  const updated=new Promise(resolve=>{resolveUpdated=resolve});
  globalThis.fetch=async (_input,options)=>{
    calls++;
    if(calls===1)return new Promise((_resolve,reject)=>options.signal.addEventListener("abort",()=>reject(new Error("simulated daily timeout")),{once:true}));
    return response(rows);
  };
  const controller=createGateKlineController({instruments:[],isHidden:()=>false,requestTimeoutMs:10,
    onState:state=>{if(state.status==="daily-native-rest-updated")resolveUpdated(state)}});
  try{
    await controller.ingestRealtime(contract,"D",[]);
    await wait(updated,8000);
    assert.equal(calls,2);
  }finally{controller.destroy();globalThis.fetch=oldFetch}
});

test("opening the unified cache deletes obsolete controller latest-repair task records", async () => {
  const db=await openTestDB();
  await new Promise((resolve,reject)=>{
    const tx=db.transaction(["seriesMeta"],"readwrite");
    tx.objectStore("seriesMeta").put({id:"repairTask|gate-usdt:OLD_USDT:1H",kind:"latest",status:"pending"});
    tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error);
  });
  db.close();
  const controller=createGateKlineController({instruments:[],isHidden:()=>false});
  try{
    await controller.select("SIM_LEGACY_TASK_CLEANUP","SIM_LEGACY_TASK_CLEANUP_USDT","1H");
    await wait(new Promise(resolve=>{const poll=()=>readStore("seriesMeta","repairTask|gate-usdt:OLD_USDT:1H").then(value=>value===null?resolve():setTimeout(poll,10));poll()}));
    assert.equal(await readStore("seriesMeta","repairTask|gate-usdt:OLD_USDT:1H"),null);
  }finally{controller.destroy()}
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
  let resolveMaintenance;
  const maintenanceDone=new Promise(resolve=>{resolveMaintenance=resolve});
  const controller = createGateKlineController({ instruments: [], isHidden: () => false, onState:state=>{if(state.status==="cache-maintenance-completed")resolveMaintenance(state)} });
  try {
    const selected = await controller.select("SIM_MIGRATE", contract, "1H");
    await wait(maintenanceDone);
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
  let cacheReadFailed = false, cacheWriteFailed = false, resolveWriteFailed;
  const writeFailed = new Promise(resolve => { resolveWriteFailed = resolve; });
  globalThis.fetch = async () => response(rows);
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false,
    onState: state => {
      if (state.status === "cache-read-failed") cacheReadFailed = true;
      if (state.status === "cache-write-failed" && state.mode === "memory-fallback") cacheWriteFailed = true;
      if (state.status === "realtime-write-verification-failed") resolveWriteFailed(state);
    }
  });
  try {
    await controller.select("SIM_IDB_WRITE_FALLBACK", contract, "1H");
    await controller.ingestRealtime(contract,"1H",[candle(current-2*hour),candle(current-hour),candle(current)]);
    await wait(writeFailed);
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
    instruments: [], isHidden: () => false
  });
  try {
    await seedSeries(key,"1H",initial);
    await controller.select("SIM_EMA_RECOVERY", contract, "1H");
    await waitForStore("seriesMeta","ema|"+key,meta=>meta?.valid===true);
    let emaMeta = await readStore("seriesMeta", "ema|" + key);
    assert.equal(emaMeta?.valid, true, "continuous local history must create a valid EMA cache before boundary proof");
    assert.equal((await readSeries("emaRows", key)).length, initial.length);
    const historyMeta = await readStore("seriesMeta", key);
    assert.equal(historyMeta.historyBoundaryReached, false, "EMA cache validity must remain separate from exchange-history completion");
    const newlyBackfilled = candle(current - 701 * hour);
    rows = [newlyBackfilled, ...initial, candle(current)];
    await seedSeries(key,"1H",rows);
    await controller.reconcileBackfillUpdate(contract,"1H");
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
  const controller = createGateKlineController({ instruments: [], isHidden: () => false, onState: state => events.push(state) });
  try {
    await seedSeries(key,"1H",rows);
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
    await controller.select("SIM_EMA_ROW_SIGNATURE", contract, "1H");
    await controller.reconcileBackfillUpdate(contract,"1H");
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
        setVegasEmaCandles(_rows, values) { if (values && typeof values === "object" && Object.keys(values).length) restoredEma = values; },
        setHistoryStatus() {},
        migrateLegacyViewportKey() {},
        canReuseVegasEmaCandles() { return false; }
      } },
      instruments: [], isHidden: () => false
    });
    try {
      await second.select("SIM_EMA_ROW_SIGNATURE", contract, "1H");
      await wait(new Promise(resolve=>{const poll=()=>restoredEma?resolve():setTimeout(poll,10);poll()}));
      assert.ok(restoredEma, "self-consistent EMA cache must restore even when its boundary proof and current K-line history metadata are absent");
      const missingPeriods=[12,36,43,144,169,576,676].filter(period=>!Array.isArray(restoredEma[String(period)]));
      assert.deepEqual(missingPeriods,[], "restored EMA periods must be arrays; available keys="+JSON.stringify(Object.keys(restoredEma)));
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
  const rowsA=[candle(current-2*hour,110),candle(current-hour,110),candle(current,110)];
  const rowsB=[candle(current-2*hour,220),candle(current-hour,220),candle(current,220)];
  await seedSeries("gate-usdt:SIM_SYMBOL_A_USDT:1H","1H",rowsA);
  await seedSeries("gate-usdt:SIM_SYMBOL_B_USDT:1H","1H",rowsB);
  let resolveA, resolveB;
  const repairedA = new Promise(resolve => { resolveA = resolve; });
  const repairedB = new Promise(resolve => { resolveB = resolve; });
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false,
    onState: state => {
      if (state.status !== "cache-loaded") return;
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
  let resolveWrite;
  const writeCompleted = new Promise(resolve => { resolveWrite = resolve; });
  globalThis.fetch = async () => { throw new Error("non-D K-line selection must not issue REST"); };
  const controller = createGateKlineController({
    instruments: [], isHidden: () => false,
    onState: state => { if (state.status === "cache-write-failed") resolveWrite(state); }
  });
  try {
    await controller.select("SIM_MEMORY_FULL", contract, "1H");
    await controller.ingestRealtime(contract,"1H",rows);
    await wait(writeCompleted, 15000);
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


test("select reads IndexedDB immediately and does not start a separate latest REST refresh", async () => {
  const contract="SIM_LOCAL_CACHE_ONLY_USDT",key="gate-usdt:"+contract+":1H";
  const current=Math.floor(Date.now()/3600000)*3600,rows=[candle(current-2*hour),candle(current-hour),candle(current)];
  await seedSeries(key,"1H",rows);
  const oldFetch=globalThis.fetch;let calls=0;
  globalThis.fetch=async()=>{calls++;throw new Error("unexpected REST bootstrap")};
  const controller=createGateKlineController({instruments:[],isHidden:()=>false});
  try{
    await controller.select("SIM_LOCAL_CACHE_ONLY",contract,"1H");
    assert.equal(calls,0);
    assert.equal(controller.state.count,rows.length);
    assert.equal(controller.state.dataReady,true);
    assert.equal("cloudDataReady" in controller.state,false);
  }finally{controller.destroy();globalThis.fetch=oldFetch}
});

test("reselecting the same series never starts another latest REST request", async () => {
  const contract="SIM_NO_RESELECT_REST_USDT";const oldFetch=globalThis.fetch;let calls=0;
  globalThis.fetch=async()=>{calls++;throw new Error("unexpected REST bootstrap")};
  const controller=createGateKlineController({instruments:[],isHidden:()=>false});
  try{
    await controller.select("SIM_NO_RESELECT_REST",contract,"1H");
    await controller.select("SIM_NO_RESELECT_REST",contract,"1H");
    assert.equal(calls,0);
  }finally{controller.destroy();globalThis.fetch=oldFetch}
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
    isHidden: () => false
  });
  try {
    await seedSeries(key,"1H",rows);
    await controller.select("SIM_EMA_REUSE", contract, "1H");
    await waitForStore("seriesMeta","ema|"+key,meta=>meta?.valid===true);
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

test("controller has no legacy full-history queue or queue diagnostics", async () => {
  const controller = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.doesNotMatch(controller, /enableHistoryBackfill|startHistoryQueue|runHistoryQueue|runBackfillPeriod|backfillPeriod|historyQueue|forceLatest=false/);
  assert.match(controller, /async function reconcileBackfillUpdate/);
  assert.doesNotMatch(controller, /async function repairGaps|async function updateLatest\s*\(|latestRepairTimer|scheduleLatestRepairRetry|restoreRepairTasks|persistRepairTask/);
  assert.match(controller, /async function refreshNativeDaily/);
  assert.match(controller, /async function fetchNativeDaily/);
});

test("selecting any timeframe leaves REST acquisition to subscriptions and backfill", async () => {
  const oldFetch=globalThis.fetch;let calls=0;
  globalThis.fetch=async()=>{calls++;throw new Error("selection must not issue REST")};
  const controller=createGateKlineController({instruments:[],isHidden:()=>false});
  try{
    for(const tf of ["1H","2H","4H","8H","D"])await controller.select("SIM_NO_REST_"+tf,"SIM_NO_REST_"+tf+"_USDT",tf);
    assert.equal(calls,0);
  }finally{controller.destroy();globalThis.fetch=oldFetch}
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
    instruments: [], isHidden: () => false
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


test("native daily websocket events refresh Gate UTC+8 native 1d candles through REST", async () => {
 const contract="SIM_NATIVE_D_REALTIME_USDT",key="gate-usdt:"+contract+":D",expected=expectedLatestCandleTimestamp("D"),oldFetch=globalThis.fetch,calls=[];
 const events=[];
 const rows=[candle(expected-2*86400),candle(expected-86400),candle(expected)];
 globalThis.fetch=async url=>{calls.push(String(url));return response(rows)};
 let resolveDone;
 const done=new Promise(resolve=>{resolveDone=resolve});
 const controller=createGateKlineController({instruments:[],isHidden:()=>false,onState:state=>{
  events.push(state);
  if(state.status==="daily-native-rest-updated"&&state.timeframe==="D")resolveDone(state);
 }});
 try{
  assert.equal(await controller.ingestRealtime(contract,"D",[candle(utc("2026-12-10T00:00:00Z"))]),true);
  await wait(done,7000);
  assert.ok(calls.some(url=>url.includes("interval=1d")&&url.includes("timezone=utc8")),
   "a native 1d websocket update must trigger a native UTC+8 daily REST read");
  const stored=await readSeries("candleRows",key);
  assert.equal(stored.length,3);
  assert.ok(stored.every(row=>(row.t-16*3600)%86400===0),
   "UTC+8 native daily candles must remain aligned and must not be replaced by timezone-ambiguous websocket OHLCV");
 }finally{controller.destroy();globalThis.fetch=oldFetch}
});

test("select displays K-line and EMA from one matched cache snapshot", async () => {
 const source=await readFile(new URL("../kline/gate-kline-controller.js",import.meta.url),"utf8");
 const start=source.indexOf("async function select(");
 const end=source.indexOf("function suspend()",start);
 assert.ok(start>=0&&end>start,"controller select implementation must be present");
 const body=source.slice(start,end);
 const pairedRead=body.indexOf("const [cached,cachedEmaPayload]=await Promise.all([read(key),cachedEmaPromise])");
 const pairedPaint=body.indexOf("const displayCommitted=render(candles,token,tf,displayEma,false,false)");
 const backgroundDbWait=body.indexOf("await displayDBPromise");
 assert.match(body,/const cachedEmaPromise=readEmaDisplayCacheForSelection\(key,\{getDB,getHotSeries\}\)/);
 assert.ok(pairedRead>body.indexOf("const cachedEmaPromise="),"both caches must be read in parallel");
 assert.ok(pairedPaint>pairedRead&&backgroundDbWait>pairedPaint,
  "the matched cache snapshot must be painted before background verification");
 assert.match(body,/sameEmaSourceRows\(candles,cachedEmaPayload\.rows,tf\)\?cachedEmaPayload\.values:null/,
  "EMA values may be displayed only when their source rows match the selected K-line rows");
 assert.doesNotMatch(body,/cachedEmaPromise\.then\(payload=>[\s\S]*?setVegasEmaCandles/,
  "EMA cache completion must not paint independently ahead of its matching K-line series");
 assert.doesNotMatch(body.slice(0,pairedRead),/candles=\[\]\s*;\s*loadedKey=/,
  "selection must not clear the current chart while IndexedDB is still loading");
 assert.match(body,/return loadedKey===key/,
  "an empty but committed target snapshot is still a successful selection");
 assert.match(body,/return render\(candles,token,tf,null,false,false\)&&loadedKey===key/,
  "cache read failure must commit same-series or volatile fallback rows, never retain another symbol");
 assert.match(body,/cachedEmaPromise=readEmaDisplayCacheForSelection[\s\S]*?return null;/,
  "EMA cache failure must not prevent the matching K-line snapshot from being displayed");
 assert.doesNotMatch(source,/websocket-hourly-daily-aggregation|aggregateDaily\(hourlyRows/,
  "D history must never be synthesized from 1H websocket updates");
});



test("realtime K-line and EMA are committed together after EMA persistence", async () => {
 const source=await readFile(new URL("../kline/gate-kline-controller.js",import.meta.url),"utf8");
 const ingest=source.match(/async function ingestRealtime\([\s\S]*?\n async function reconcileBackfillUpdate/);
 assert.ok(ingest,"realtime ingestion function must exist");
 assert.doesNotMatch(ingest[0],/render\(/,
  "websocket ingestion must stage rows instead of painting K-line ahead of EMA");
 assert.match(ingest[0],/scheduleWrite\(key,incoming,false,"websocket-global-update"\)/,
  "staged realtime rows must flow through the existing persistence pipeline");
 const flush=source.match(/async function flushPendingWrites\([\s\S]*?\n async function request/);
 assert.ok(flush,"debounced cache flush must exist");
 assert.match(flush[0],/await updateEmaCache\(key,p\.rows\)/,
  "EMA persistence must complete before the active snapshot is painted");
 assert.match(flush[0],/render\(candles,selection,timeframe,emaValues\|\|null,emaResult\.deferred\)/,
  "the active K-line snapshot must be painted only with its matching EMA values or with the overlay cleared");
 const render=source.match(/function render\(rows,[\s\S]*?\n async function refreshNativeDaily/);
 const noEmaBranch=render?.[0]?.slice(render[0].indexOf("}else{"))||"";
 assert.ok(noEmaBranch.indexOf("setVegasEmaCandles?.([]")<noEmaBranch.indexOf("w.setCandles?.(displayRows"),
  "missing EMA data must clear the previous overlay before the new K-line rows are submitted");
});
test("same-series EMA overlay retains its last good values by timestamp during background revalidation", async () => {
 const overlay=await readFile(new URL("../kline/v10-vegas-ema.js",import.meta.url),"utf8");
 const controller=await readFile(new URL("../kline/gate-kline-controller.js",import.meta.url),"utf8");
 assert.ok(overlay.includes("preserveExisting&&candles.length"),
  "same-series cache refresh must retain the previous EMA overlay");
 assert.ok(overlay.includes("const oldPositions=new Map(candles.map((row,index)=>[row.t,index]))"),
  "retained EMA values must be remapped by candle timestamp");
 const render=controller.match(/function render\(rows,[\s\S]*?\n async function refreshNativeDaily/);
 assert.ok(render,"controller render function must exist");
 assert.match(render[0],/setVegasEmaCandles\?\.\(\[\],\{\s*\},false\);w\.setCandles/,
  "an unpaired K-line repaint must clear stale EMA values before painting the new rows");
 assert.doesNotMatch(render[0],/preserveExisting/,
  "the controller must not carry forward EMA values from a different candle snapshot");
});


// UTC+8 2H rule: every even Beijing hour is a candle boundary.
test("UTC+8 2H boundaries cover all twelve even hours and minute-edge transitions", () => {
  const day = "2026-12-11";
  for (let hourOfDay = 0; hourOfDay < 24; hourOfDay += 2) {
    const label = String(hourOfDay).padStart(2, "0");
    const start = utc(day + "T" + label + ":00:00+08:00");
    assert.equal(new Date(start * 1000).toISOString(), new Date(Date.parse(day + "T" + label + ":00:00+08:00")).toISOString());
    const before = Math.floor((start - 60) / 7200) * 7200;
    const at = Math.floor(start / 7200) * 7200;
    const after = Math.floor((start + 60) / 7200) * 7200;
    assert.equal(at, start, "Beijing " + label + ":00 must start a 2H candle");
    assert.equal(after, start, "one minute after Beijing " + label + ":00 must remain in the same 2H candle");
    assert.equal(before, start - 7200, "one minute before Beijing " + label + ":00 must remain in the prior 2H candle");
  }
});

test("UTC+8 2H historical aggregation preserves OHLCV and 2H direction across midnight", () => {
  const starts = [
    utc("2026-12-10T22:00:00+08:00"),
    utc("2026-12-11T00:00:00+08:00"),
    utc("2026-12-11T22:00:00+08:00")
  ];
  for (const start of starts) {
    const rows = [
      { t: start, o: 100, h: 108, l: 98, c: 105, v: 12 },
      { t: start + hour, o: 105, h: 110, l: 103, c: 107, v: 18 }
    ];
    const [result] = aggregate2H(rows, (start + 7200 + hour) * 1000);
    assert.ok(result, "complete 1H pair must form one closed 2H candle");
    assert.deepEqual(
      { t: result.t, o: result.o, h: result.h, l: result.l, c: result.c, v: result.v },
      { t: start, o: 100, h: 110, l: 98, c: 107, v: 30 }
    );
    assert.equal(result.c >= result.o, true, "2H direction must compare its own close with its own open");
    assert.ok(Math.abs((result.c - result.o) / result.o * 100 - 7) < 1e-12, "2H percentage must use (2H close - 2H open) / 2H open");
  }
});

test("UTC+8 2H historical aggregation rejects either missing 1H leg", () => {
  const start = utc("2026-12-11T08:00:00+08:00");
  const first = { t: start, o: 100, h: 105, l: 99, c: 103, v: 4 };
  const second = { t: start + hour, o: 103, h: 106, l: 101, c: 102, v: 5 };
  assert.deepEqual(aggregate2H([first], (start + 7200 + hour) * 1000), []);
  assert.deepEqual(aggregate2H([second], (start + 7200 + hour) * 1000), []);
  assert.deepEqual(aggregate2H([first, { ...second, t: start + 2 * hour }], (start + 4 * hour) * 1000), []);
});

test("UTC+8 2H live aggregation transitions from first hour to second hour and next period", () => {
  const start = utc("2026-12-11T14:00:00+08:00");
  const first = { t: start, o: 100, h: 104, l: 98, c: 102, v: 7 };
  const second = { t: start + hour, o: 102, h: 109, l: 101, c: 108, v: 11 };
  const firstHour = aggregate2HLive([first], (start + 30 * 60) * 1000);
  assert.equal(firstHour.length, 1);
  assert.deepEqual({ t: firstHour[0].t, o: firstHour[0].o, h: firstHour[0].h, l: firstHour[0].l, c: firstHour[0].c, v: firstHour[0].v },
    { t: start, o: 100, h: 104, l: 98, c: 102, v: 7 });
  const missingSecondHour = aggregate2HLive([first], (start + hour + 30 * 60) * 1000);
  assert.deepEqual(missingSecondHour, [],
    "after the odd hour begins, a missing second 1H candle must not produce a stale partial 2H candle");
  const secondHour = aggregate2HLive([first, second], (start + hour + 30 * 60) * 1000);
  assert.equal(secondHour.length, 1);
  assert.deepEqual({ t: secondHour[0].t, o: secondHour[0].o, h: secondHour[0].h, l: secondHour[0].l, c: secondHour[0].c, v: secondHour[0].v },
    { t: start, o: 100, h: 109, l: 98, c: 108, v: 18 });
  assert.deepEqual(aggregate2HLive([first, second], (start + 2 * hour) * 1000), [],
    "at the next even Beijing hour, the previous live pair must no longer be exposed as current");
});

test("2H cache seed merges rather than overwrites realtime 1H rows received during the async read", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.doesNotMatch(source, /twoHourHourly=hourlyRows\.slice\(-12\)/,
    "a realtime cache refresh must not overwrite websocket rows already in memory");
  assert.match(source, /twoHourHourly=merge\(twoHourHourly,hourlyRows\)\.slice\(-12\)/,
    "the delayed cache seed must merge with the current in-memory realtime 1H rows");
  const start = utc("2026-12-11T14:00:00+08:00");
  const realtime = { t: start + hour, o: 102, h: 110, l: 101, c: 109, v: 12, _wsReceivedAt: 1000 };
  const cached = { t: start + hour, o: 102, h: 108, l: 101, c: 107, v: 9 };
  const merged = mergeCandleRows([realtime], [cached]);
  assert.deepEqual(merged, [realtime],
    "a delayed cache snapshot without a newer source timestamp must not replace the in-flight websocket candle");
});

test("2H candle view determines body color from the aggregated close and open", async () => {
  const source = await readFile(new URL("../kline/v10-kline-view.js", import.meta.url), "utf8");
  assert.match(source, /c\.c\s*>=\s*c\.o/);
  assert.match(source, /#22b07d/);
  assert.match(source, /#e5484d/);
});


test("2H EMA update is gated by successful 2H K-line persistence", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /const twoPersisted=await write\(twoKey,changed[\s\S]*?if\(twoPersisted!==true\)throw new Error\([\s\S]*?2H K-line persistence is pending/,
    "2H EMA must not run when the corresponding 2H candle write is not durable");
});

test("websocket reconnect calibrates latest data and routes detected gaps to targeted repair", async () => {
  const controller = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  const runtime = await readFile(new URL("../modules/v10-runtime.js", import.meta.url), "utf8");
  const subscriptions = await readFile(new URL("../kline/gate-websocket-subscriptions.js", import.meta.url), "utf8");
  assert.match(controller, /async function resyncLatest\(\)/);
  assert.match(controller, /interval=\"\+interval\+\"&limit=3/);
  assert.match(controller, /refreshNativeDaily\(nextContract\)/);
  assert.match(controller, /resyncLatest,resume,suspend/);
  assert.match(runtime, /onResync:\(\)=>\{void controller\.resyncLatest\(\)\}/);
  assert.match(subscriptions, /if\(reconnected\)\{try\{onResync\(/);
  const reconnect=controller.slice(controller.indexOf("async function resyncLatest"), controller.indexOf("async function ingestRealtime"));
  assert.doesNotMatch(reconnect,/reconcileBackfillUpdate|requestRepair|fetchRange|backfill\./,
    "reconnect must delegate repair through the shared integrity event, not embed a second backfill engine");
  assert.match(reconnect,/websocket-reconnect-history-check/);
  assert.match(reconnect,/cache-integrity-mismatch/);
  assert.match(reconnect,/flushPendingWrites\(\)/);
  assert.match(reconnect,/websocket-resync-latest-incomplete/);
});

test("pending realtime writes are drained after an in-flight flush", async () => {
 const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
 assert.match(source, /setTimeout\(\(\)=>\{writeTimer=0;void flushPendingWrites\(\)\},100\)/, "a fired debounce timer must clear its handle before attempting a flush");
 assert.match(source, /run\.finally\(\(\)=>\{flushPromise=null;if\(!stopped&&pendingWrites\.size&&!writeTimer&&!cacheRetryTimer\)writeTimer=setTimeout\(/, "writes queued during a single-flight flush must receive a follow-up flush");
});

test("destroyed controller does not schedule cache retry timers", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /if\(!stopped&&!cacheRetryTimer\)cacheRetryTimer=setTimeout/);
  assert.match(source, /cacheRetryTimer=0;if\(stopped\)return/);
});


test("pending K-line writes are journaled and restored after controller restart", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /PENDING_WRITE_JOURNAL_KEY="vegas-v9-pending-kline-writes-v1"/);
  assert.match(source, /localStorage\.setItem\(PENDING_WRITE_JOURNAL_KEY,JSON\.stringify\(\{version:1,savedAt:Date\.now\(\),entries\}\)\)/);
  assert.match(source, /function restorePendingWriteJournal\(\)/);
  assert.match(source, /durablePendingWrites\.set\(key,task\);pendingWrites\.set\(key,mergePendingWriteRows/);
  assert.match(source, /restorePendingWriteJournal\(\);\s*if\(pendingWrites\.size&&!writeTimer\)writeTimer=setTimeout/);
  assert.match(source, /if\(persisted!==true\)throw new Error\("K-line cache write is still pending persistence"\);\s*const journalTask=durablePendingWrites\.get\(key\)/);
  assert.match(source, /pending-kline-journal-write-failed/);
  assert.match(source, /pending-kline-journal-restore-failed/);
});
