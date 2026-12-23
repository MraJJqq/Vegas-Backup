import test from "node:test";
import assert from "node:assert/strict";
import { createGateSourceAdapter } from "../modules/data/gate-source-adapter.js";
import { createSeriesStateStore } from "../modules/data/series-state-store.js";
import { createIndexedDbCacheInterface } from "../modules/data/indexeddb-cache-interface.js";
import { createUnifiedDataInterface } from "../modules/data/unified-data-interface.js";

test("Gate adapter accepts only aligned, valid native timeframe candles",()=>{
 const gate=createGateSourceAdapter();
 assert.deepEqual(gate.normalizeRealtime("BTC_USDT","1H",[{t:3600,o:1,h:3,l:1,c:2,v:4}]),[{t:3600,o:1,h:3,l:1,c:2,v:4}]);
 assert.deepEqual(gate.normalizeRealtime("BTC_USDT","1H",[{t:3601,o:1,h:3,l:1,c:2,v:4}]),[]);
 assert.deepEqual(gate.normalizeRealtime("BTC_USDT","1H",[{t:3600,o:1,h:1,l:1,c:2,v:4}]),[]);
});
test("series state store keys all source states by contract and timeframe",()=>{
 const store=createSeriesStateStore();store.apply({contract:"BTC_USDT",timeframe:"1H",status:"websocket-update"});
 assert.equal(store.get("BTC_USDT","1H").status,"websocket-update");assert.equal(store.snapshot().series.length,1);
});
test("cache interface validates keys and delegates to the durable driver",async()=>{
 const calls=[],driver={readSeries:async key=>(calls.push(["read",key]),{candles:[]}),writeSeries:async(...args)=>(calls.push(["write",...args]),true),flushPending:async()=>(calls.push(["flush"]),true)};
 const cache=createIndexedDbCacheInterface(driver);await cache.readSeries("gate-usdt:BTC_USDT:1H");await cache.writeSeries("gate-usdt:BTC_USDT:1H",[],{});await cache.flushPending();assert.equal(calls.length,3);
 assert.throws(()=>cache.readSeries("bad-key"),/Invalid series cache key/);
});
test("unified interface routes realtime and backfill handoff through one controller boundary",async()=>{
 const calls=[],store=createSeriesStateStore(),cache=createIndexedDbCacheInterface({readSeries:async()=>({candles:[]}),writeSeries:async()=>true,flushPending:async()=>true}),controller={state:{},select:async()=>true,ingestRealtime:async(...args)=>(calls.push(["ws",...args]),true),reconcileBackfillUpdate:async(...args)=>(calls.push(["history",...args]),{emaUpdated:true}),resyncLatest:async()=>(calls.push(["resync"]),true)};
 const data=createUnifiedDataInterface({controller,cache,stateStore:store,sourceAdapter:createGateSourceAdapter(),restAdapter:{requestTickers:async()=>[]}});
 await data.ingestRealtime("BTC_USDT","1H",[{t:3600,o:1,h:3,l:1,c:2,v:4}]);await data.reconcileBackfillUpdate("BTC_USDT","1H");await data.resyncLatest();
 assert.deepEqual(calls.map(x=>x[0]),["ws","history","resync"]);assert.equal(store.get("BTC_USDT","1H").status,"unified-history-reconciled");
});

import { createGateRestAdapter } from "../modules/data/gate-rest-adapter.js";

test("Gate REST adapter shares the request scheduler and rejects foreign endpoints",async()=>{
 const calls=[],adapter=createGateRestAdapter({requestJSON:async(url,options)=>(calls.push({url,options}),{rows:[],requestedAt:1})});
 await adapter.request("https://api.gateio.ws/api/v4/futures/usdt/candlesticks",{priority:"history"});
 assert.equal(calls.length,1);assert.equal(calls[0].options.priority,"history");
 await assert.rejects(()=>adapter.request("https://example.com/candles"),/rejected/);
});

test("card tickers use the same Gate REST adapter and source normalization",async()=>{
 const gate=createGateSourceAdapter(),rest=createGateRestAdapter({requestJSON:async()=>({rows:[{contract:"BTC_USDT",last:"110",change_price:"10"}],requestedAt:1})});
 const rows=await rest.requestTickers();assert.deepEqual(gate.normalizeTickers(rows,[{index:0,symbol:"BTC",gateContract:"BTC_USDT"}]),[[0,110,100]]);
});


test("unified interface exposes cache writes and a single state subscription facade",async()=>{
 const store=createSeriesStateStore(),cache=createIndexedDbCacheInterface({readSeries:async()=>({candles:[]}),writeSeries:async(key,rows,options)=>({key,count:rows.length,options}),flushPending:async()=>true});
 const controller={state:{},select:async()=>true,ingestRealtime:async()=>true,reconcileBackfillUpdate:async()=>({emaUpdated:true}),resyncLatest:async()=>true};
 const data=createUnifiedDataInterface({controller,cache,stateStore:store,sourceAdapter:createGateSourceAdapter(),restAdapter:{requestTickers:async()=>[]}});
 const events=[];const unsubscribe=data.subscribeSeries(event=>events.push(event.status));
 await data.writeCachedSeries("BTC_USDT","1H",[{t:3600}],{status:"test"});
 data.publishState({contract:"BTC_USDT",timeframe:"1H",status:"test-state"});
 assert.equal((await data.readCachedSeries("BTC_USDT","1H")).candles.length,0);
 assert.equal(data.getSeriesState("BTC_USDT","1H").status,"test-state");
 assert.deepEqual(events,["test-state"]);unsubscribe();
});
