import test from "node:test";
import assert from "node:assert/strict";
import "fake-indexeddb/auto";
import { createV9BackfillSystem } from "../kline/backfill/v9-backfill-system.js";
import { expectedLatestCandleTimestamp } from "../kline/gate-kline-controller.js";

const hour = 3600;
const candle = (t, close=101) => [t, 5, close, close+2, close-2, close-1];
const response = rows => ({ok:true,status:200,headers:{get:()=>null},json:async()=>rows});
async function openMarketDB(){
 return new Promise((resolve,reject)=>{
  const req=indexedDB.open("vegas-v9-market-cache",3);
  req.onupgradeneeded=()=>{const db=req.result;if(!db.objectStoreNames.contains("candleRows")){const s=db.createObjectStore("candleRows",{keyPath:"id"});s.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains("seriesMeta"))db.createObjectStore("seriesMeta",{keyPath:"id"});if(!db.objectStoreNames.contains("emaRows")){const s=db.createObjectStore("emaRows",{keyPath:"id"});s.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains("candles"))db.createObjectStore("candles",{keyPath:"id"})};
  req.onsuccess=()=>resolve(req.result);req.onerror=()=>reject(req.error);
 });
}
async function seed(){
 const db=await openMarketDB(),tx=db.transaction(["candleRows","emaRows"],"readwrite");
 const now=Date.now(),expected=expectedLatestCandleTimestamp("4H",now),t=expected-2*4*hour,key="gate-usdt:SIM_USDT:4H",currentHour=Math.floor(now/3600000)*hour,partial2H=Math.floor(currentHour/(2*hour))*2*hour,partial2HKey="gate-usdt:SIM_USDT:2H";
 tx.objectStore("candleRows").put({id:key+"|"+t,series:key,t,o:776,h:779,l:775,c:777,v:1});
 tx.objectStore("candleRows").put({id:partial2HKey+"|"+partial2H,series:partial2HKey,t:partial2H,o:800,h:805,l:795,c:802,v:2});
 tx.objectStore("emaRows").put({id:"sentinel",series:"sentinel",t:1,e12:777});
 await new Promise((resolve,reject)=>{tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error)});
 db.close();return {key,t,partial2HKey,partial2H};
}
async function readOne(store,key){
 const db=await openMarketDB();return new Promise((resolve,reject)=>{const tx=db.transaction([store],"readonly"),req=tx.objectStore(store).get(key);req.onsuccess=()=>{const value=req.result||null;db.close();resolve(value)};req.onerror=()=>{db.close();reject(req.error)}});
}

test("independent backfill scans all five periods, preserves valid rows, and never writes EMA", async()=>{
 const seeded=await seed(),oldFetch=globalThis.fetch,events=[];
 const now=Date.now(),currentHour=Math.floor(now/3600000)*hour;
 const hourly=Array.from({length:12},(_,i)=>candle(currentHour-(11-i)*hour));
 globalThis.fetch=async input=>{
  const url=new URL(String(input)),interval=url.searchParams.get("interval");
  if(url.searchParams.has("from"))return response([]);
  if(interval==="1h")return response(hourly);
  const tf=interval==="4h"?"4H":interval==="8h"?"8H":"D",step=tf==="4H"?4*hour:tf==="8H"?8*hour:24*hour,expected=expectedLatestCandleTimestamp(tf,now);
  return response([candle(expected-2*step),candle(expected-step),candle(expected)]);
 };
 const system=createV9BackfillSystem({instruments:[{symbol:"SIM",gateContract:"SIM_USDT"}],isHidden:()=>false,onState:s=>events.push(s)});
 try{
  await system.start();
  const result=events.find(event=>event.status==="backfill-finished");
  assert.ok(result,JSON.stringify(events));
  assert.equal(result.total,5);
  assert.equal(result.failed,0,JSON.stringify(events.filter(x=>x.status.includes("failed"))));
  const preserved=await readOne("candleRows",seeded.key+"|"+seeded.t);
  assert.equal(preserved.c,777,"valid existing candle must not be overwritten by Gate response");
  const ema=await readOne("emaRows","sentinel");
  assert.equal(ema.e12,777,"independent backfill must not touch EMA storage");
  const sourceCheck=events.find(x=>x.status==="backfill-two-hour-source-check");
  assert.equal(sourceCheck.verified,true,JSON.stringify(sourceCheck));
  assert.equal(sourceCheck.removedUnpairedRows,1,"stale incomplete 2H candle must be removed after complete 1H source verification");
  assert.equal(await readOne("candleRows",seeded.partial2HKey+"|"+seeded.partial2H),null,"incomplete 2H candle must not remain in market cache");
  const report=await system.exportDiagnostics();
  assert.equal(report.totalTasks,5);
  assert.equal(report.statusCounts.completed,5);
 } finally {
  system.destroy();globalThis.fetch=oldFetch;
 }
});
