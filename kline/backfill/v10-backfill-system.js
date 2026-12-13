import { isValidHistoryBoundaryProof } from "../history-boundary-proof.js?v=v10-history-proof-20261206-1";
import { aggregate2H, buildPatrolPlan, candleSourceWins, expectedLatestCandleTimestamp, findCandleGaps, findMissingRangeTimestamps, isValidCandle, twoHourRangeWindows } from "../gate-kline-controller.js?v=v10-ema-synchronized-render-20261210-1";
import { withKlineSeriesLock } from "../series-coordinator.js";
import { requestGateJSON } from "../gate-request-scheduler.js?v=v10-kline-coordination-20261206-8";

const MARKET_DB="vegas-v9-market-cache", MARKET_VERSION=3, BACKFILL_DB="vegas-v9-backfill", BACKFILL_VERSION=2;
const ROWS="candleRows", META="seriesMeta", TASKS="tasks", STAGING="staging", LOCKS="locks";
const API="https://api.gateio.ws/api/v4/futures/usdt", PAGE=2000, CONCURRENCY=2;
const TF=Object.freeze(["1H","2H","4H","8H","D"]);
const STEP=Object.freeze({"1H":3600,"2H":7200,"4H":14400,"8H":28800,"D":86400});
const INTERVAL=Object.freeze({"1H":"1h","2H":"1h","4H":"4h","8H":"8h","D":"1d"});
const offset=tf=>tf==="D"?57600:0;
const keyOf=(contract,tf)=>"gate-usdt:"+contract+":"+tf;
const normalize=(rows,tf)=>{
 const map=new Map(),step=STEP[tf],off=offset(tf);
 for(const r of Array.isArray(rows)?rows:[]){
  if(!r)continue;
  const raw=Array.isArray(r)?{t:r[0],v:r[1],c:r[2],h:r[3],l:r[4],o:r[5],_restRequestedAt:r._restRequestedAt,_wsReceivedAt:r._wsReceivedAt,_gateHistoryVerifiedAt:r._gateHistoryVerifiedAt}:r;
  const row={t:Number(raw.t),o:Number(raw.o),h:Number(raw.h),l:Number(raw.l),c:Number(raw.c),v:Number(raw.v),...(Number(raw._wsReceivedAt)>0?{_wsReceivedAt:Number(raw._wsReceivedAt)}:{}),...(Number(raw._restRequestedAt||r?._restRequestedAt)>0?{_restRequestedAt:Number(raw._restRequestedAt||r?._restRequestedAt)}:{}),...(Number(raw._gateHistoryVerifiedAt)>0?{_gateHistoryVerifiedAt:Number(raw._gateHistoryVerifiedAt)}:{})};
  if(Number.isSafeInteger(row.t)&&row.t>0&&(row.t-off)%step===0&&[row.o,row.h,row.l,row.c,row.v].every(Number.isFinite)&&row.o>0&&row.h>=Math.max(row.o,row.c)&&row.l<=Math.min(row.o,row.c)&&row.h>=row.l&&row.v>=0)map.set(row.t,row);
 }
 return [...map.values()].sort((a,b)=>a.t-b.t);
};
const merge=(...groups)=>{const m=new Map();for(const rows of groups)for(const r of rows||[]){const old=m.get(r.t);if(!old||candleSourceWins(r,old))m.set(r.t,r)}return [...m.values()].sort((a,b)=>a.t-b.t)};
const mergePreserve=(existing,incoming,tf)=>{const map=new Map(normalize(existing,tf).map(row=>[row.t,row]));for(const row of normalize(incoming,tf)){const old=map.get(row.t);if(!old||candleSourceWins(row,old))map.set(row.t,row)}return [...map.values()].sort((a,b)=>a.t-b.t)};
function fingerprintRows(rows){let a=2166136261,b=2246822519;for(const row of rows){for(const value of [row.t,row.o,row.h,row.l,row.c,row.v]){const part=String(value);for(let i=0;i<part.length;i++){const code=part.charCodeAt(i);a=Math.imul(a^code,16777619);b=Math.imul(b^code,2246822519)}a=Math.imul(a^124,16777619);b=Math.imul(b^124,2246822519)}}return rows.length+":"+(a>>>0).toString(36)+":"+(b>>>0).toString(36)}
const aggregateComplete2H=rows=>aggregate2H(rows);

const openDB=(name,version,upgrade)=>new Promise((resolve,reject)=>{let settled=false;const fail=error=>{if(settled)return;settled=true;reject(error)};const req=indexedDB.open(name,version);req.onupgradeneeded=()=>{try{upgrade(req.result)}catch(error){try{req.transaction?.abort()}catch(_){}fail(error)}};req.onsuccess=()=>{const db=req.result;db.onversionchange=()=>db.close();if(settled){db.close();return}settled=true;resolve(db)};req.onerror=()=>fail(req.error||new Error(name+" open failed"));req.onblocked=()=>fail(new Error(name+" upgrade blocked"))});
function openBackfillDB(){return openDB(BACKFILL_DB,BACKFILL_VERSION,db=>{if(!db.objectStoreNames.contains(TASKS))db.createObjectStore(TASKS,{keyPath:"id"});if(!db.objectStoreNames.contains(STAGING)){const s=db.createObjectStore(STAGING,{keyPath:"id"});s.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains(LOCKS))db.createObjectStore(LOCKS,{keyPath:"id"})})}
function openMarketDB(){return openDB(MARKET_DB,MARKET_VERSION,db=>{if(!db.objectStoreNames.contains(ROWS)){const s=db.createObjectStore(ROWS,{keyPath:"id"});s.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains(META))db.createObjectStore(META,{keyPath:"id"});if(!db.objectStoreNames.contains("emaRows")){const s=db.createObjectStore("emaRows",{keyPath:"id"});s.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains("candles"))db.createObjectStore("candles",{keyPath:"id"})})}
function readAll(db,store,index,key){return new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([store],"readonly")}catch(e){reject(e);return}const source=index?tx.objectStore(store).index(index):tx.objectStore(store),req=index?source.getAll(key):source.getAll();req.onsuccess=()=>resolve(req.result||[]);req.onerror=()=>reject(req.error||tx.error);tx.onabort=()=>reject(tx.error||new Error("IndexedDB read aborted"))})}
function readOne(db,store,key){return new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([store],"readonly")}catch(e){reject(e);return}const req=tx.objectStore(store).get(key);req.onsuccess=()=>resolve(req.result||null);req.onerror=()=>reject(req.error||tx.error);tx.onabort=()=>reject(tx.error||new Error("IndexedDB read aborted"))})}
function writeTask(db,task){return new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([TASKS],"readwrite")}catch(e){reject(e);return}const record={...task,id:task.id||task.key||keyOf(task.contract,task.timeframe)};if(!record.id){reject(new Error("Backfill task missing stable key: "+JSON.stringify(task)));try{tx.abort()}catch(_){}return}tx.objectStore(TASKS).put(record);tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Backfill task save failed"))})}
async function request(url,signal,priority="history",seriesKey=null){
 const {rows,requestedAt}=await requestGateJSON(url,{signal,priority,seriesKey,shouldContinue:()=>!signal?.aborted});
 return rows.map(row=>{if(Array.isArray(row)){const stamped=row.slice();stamped._restRequestedAt=requestedAt;return stamped}return {...row,_restRequestedAt:requestedAt}});
}
function urlFor(contract,tf,from,to,limit){
 const interval=INTERVAL[tf],timezone=tf==="D"?"&timezone=utc8":"";
 let q="?contract="+encodeURIComponent(contract)+"&interval="+interval;
 if(from!==undefined)q+="&from="+from;
 if(to!==undefined)q+="&to="+to;
 if(limit!==undefined)q+="&limit="+limit;
 return API+"/candlesticks"+q+timezone;
}
async function fetchRows(contract,tf,signal,from,to,limit,priority="history",seriesKey=keyOf(contract,tf==="2H"?"1H":tf)){
 if(tf!=="2H")return normalize(await request(urlFor(contract,tf,from,to,limit),signal,priority,seriesKey),tf);
 if(from===undefined){const hourly=normalize(await request(urlFor(contract,"1H",undefined,undefined,Math.min(PAGE,Math.max(4,(limit||3)*2+2))),signal,priority,seriesKey),"1H");return aggregateComplete2H(hourly)}
 const hourly=normalize(await request(urlFor(contract,"1H",from,to),signal,priority,seriesKey),"1H");return normalize(aggregateComplete2H(hourly),"2H");
}
function assertCoverage(rows,tf,from,to){
 const step=STEP[tf],off=offset(tf),present=new Set(rows.map(r=>r.t));
 const first=Math.ceil((from-off)/step)*step+off;
 for(let t=first;t<=to;t+=step)if(!present.has(t))throw new Error("Gate range incomplete at "+t);
}
async function requestRangePage(contract,tf,from,to,signal,seriesKey){
 let rows=[];
 for(let attempt=0;attempt<3;attempt++){
  rows=normalize(await request(urlFor(contract,tf,from,to),signal,"history",seriesKey),tf);
  if(rows.length)return rows;
  if(attempt<2)await new Promise((resolve,reject)=>{
   if(signal?.aborted){reject(new Error("Gate range retry aborted"));return}
   const timer=setTimeout(done,400*(attempt+1));
   function done(){signal?.removeEventListener("abort",cancel);resolve()}
   function cancel(){clearTimeout(timer);signal?.removeEventListener("abort",cancel);reject(new Error("Gate range retry aborted"))}
   signal?.addEventListener("abort",cancel,{once:true});
  });
 }
 return rows;
}
export async function fetchTargetedCandle(contract,tf,timestamp,signal,seriesKey){
 const step=STEP[tf];
 if(!step||!Number.isSafeInteger(timestamp))throw new TypeError("Invalid targeted Gate candle request");
 // A one-candle from/to query can return an empty page even when the candle
 // is present in the exchange history. Probe a wider aligned window, then
 // accept only the exact requested timestamp.
 if(tf==="2H"){
  const from=Math.max(0,timestamp-2*STEP["2H"]),to=timestamp+3*STEP["2H"]-1,hourly=[];
  for(const window of twoHourRangeWindows(from,to)){
   hourly.push(...await requestRangePage(contract,"1H",window.from,window.to,signal,seriesKey));
  }
  return aggregateComplete2H(hourly).filter(row=>row.t===timestamp);
 }
 const from=Math.max(offset(tf),timestamp-2*step),to=timestamp+3*step-1;
 return (await requestRangePage(contract,tf,from,to,signal,seriesKey)).filter(row=>row.t===timestamp);
}
export function shouldRunFullHistoryAudit({forceSourceAudit=false,invalidRowCount=0,rowKeyMismatch=false,metadataBoundsMismatch=false,metadataCountMismatch=false,internalGapCount=0}={}){
 return forceSourceAudit===true||Number(invalidRowCount)>0||rowKeyMismatch===true||metadataBoundsMismatch===true||(metadataCountMismatch===true&&Number(internalGapCount)<=0);
}

export async function repairSparseRangeGaps(rows,tf,from,to,fetchMissing){
 let result=merge(rows);
 if(typeof fetchMissing!=="function")throw new TypeError("Sparse gap recovery requires a Gate fetch function");
 // A failed timestamp must not prevent later timestamps in the same range
 // from being repaired. Track attempted timestamps while expanding the
 // bounded sample window; report unresolved gaps only after all are tried.
 const attempted=new Set(),unavailable=[];
 let sampleLimit=20;
 while(true){
  const missing=findMissingRangeTimestamps(result,tf,from,to,sampleLimit);
  if(!missing.missingCount)return result;
  const batch=missing.samples.filter(timestamp=>!attempted.has(timestamp));
  if(!batch.length){
   if(sampleLimit<missing.missingCount){sampleLimit=Math.min(missing.missingCount,sampleLimit+20);continue}
   const first=unavailable[0]?.timestamp??missing.samples[0]??"unknown";
   throw new Error("Gate historical candle unavailable after targeted retries: "+unavailable.length+" unresolved; first timestamp "+first);
  }
  for(const timestamp of batch){
   attempted.add(timestamp);
   let recovered=false,lastError=null;
   for(let attempt=0;attempt<2&&!recovered;attempt++){
    try{
     const patch=await fetchMissing(timestamp);
     result=merge(result,patch);
     recovered=result.some(row=>row.t===timestamp);
    }catch(error){lastError=error}
   }
   if(!recovered)unavailable.push({timestamp,error:String(lastError?.message||lastError||"targeted response did not contain requested candle")});
  }
 }
}
export async function fetchRange(contract,tf,from,to,signal,seriesKey=keyOf(contract,tf==="2H"?"1H":tf)){
 const rows=[];if(to<from)return rows;
 if(tf==="2H"){
  for(const w of twoHourRangeWindows(from,to)){const hourly=await requestRangePage(contract,"1H",w.from,w.to,signal,seriesKey);const part=aggregateComplete2H(hourly);rows.push(...part)}
 }else{
  const step=STEP[tf];let cursor=from;
  while(cursor<=to){
   const end=Math.min(to,cursor+(PAGE-1)*step),part=await requestRangePage(contract,tf,cursor,end,signal,seriesKey);
   if(!part.length){
    const recovered=await repairSparseRangeGaps([],tf,cursor,end,timestamp=>fetchTargetedCandle(contract,tf,timestamp,signal,seriesKey));
    if(!recovered.length)throw new Error("Gate history gap could not be filled after targeted recovery at "+cursor);
    rows.push(...recovered);cursor=end+step;continue;
   }
   rows.push(...part);const next=part.at(-1).t+step;if(next<=cursor)throw new Error("Gate range pagination stalled");cursor=next;
  }
 }
 const result=await repairSparseRangeGaps(rows,tf,from,to,timestamp=>fetchTargetedCandle(contract,tf,timestamp,signal,seriesKey));
 assertCoverage(result,tf,from,to);return result;
}
async function stageAndMergeUnlocked(backDB,marketDB,key,tf,rows,metaPatch={},overwrite=false){
 const valid=normalize(rows,tf);
 await new Promise((resolve,reject)=>{let tx;try{tx=backDB.transaction([STAGING],"readwrite")}catch(e){reject(e);return}const s=tx.objectStore(STAGING);for(const row of valid)s.put({id:key+"|"+row.t,series:key,...row});tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Backfill staging failed"))});
 let inserted=0,changedRows=0;
 await new Promise((resolve,reject)=>{let tx;try{tx=marketDB.transaction([ROWS,META],"readwrite")}catch(e){reject(e);return}const store=tx.objectStore(ROWS),metaStore=tx.objectStore(META),metaReq=metaStore.get(key);let meta=null,ready=false,pending=valid.length,failed=false;
 const finish=()=>{if(!ready||pending||failed)return;
  const count=Number(meta?.candleCount);
  if(Number.isFinite(count)){
   let oldest=Number.isFinite(meta.oldestTimestamp)?meta.oldestTimestamp:null,newest=Number.isFinite(meta.newestTimestamp)?meta.newestTimestamp:null;
   for(const row of valid){oldest=oldest===null?row.t:Math.min(oldest,row.t);newest=newest===null?row.t:Math.max(newest,row.t)}
   metaStore.put({...meta,id:key,source:"Gate USDT perpetual",schemaVersion:3,updatedAt:Date.now(),candleCount:Math.max(0,count+inserted),oldestTimestamp:oldest,newestTimestamp:newest,cacheMode:"indexeddb",...metaPatch});
  }else{
   const allReq=store.index("series").getAll(key);
   allReq.onsuccess=()=>{const all=allReq.result||[],validRows=all.filter(row=>isValidCandle(row,tf)).sort((a,b)=>a.t-b.t);for(const row of all)if(!isValidCandle(row,tf))store.delete(row.id);metaStore.put({...meta,id:key,source:"Gate USDT perpetual",schemaVersion:3,updatedAt:Date.now(),candleCount:validRows.length,oldestTimestamp:validRows[0]?.t??null,newestTimestamp:validRows.at(-1)?.t??null,cacheMode:"indexeddb",...metaPatch})};
   allReq.onerror=()=>{failed=true;try{tx.abort()}catch(_){}};
  }
 };
 metaReq.onsuccess=()=>{meta=metaReq.result||{};ready=true;for(const row of valid){const id=key+"|"+row.t,req=store.get(id);req.onsuccess=()=>{if(overwrite||!req.result||!isValidCandle(req.result,tf)||candleSourceWins(row,req.result)){if(!req.result||!sameOHLCV(req.result,row))changedRows++;const stored={id,series:key,...row};if(!Number.isFinite(stored._gateHistoryVerifiedAt)&&Number.isFinite(req.result?._gateHistoryVerifiedAt)&&sameOHLCV(req.result,row))stored._gateHistoryVerifiedAt=req.result._gateHistoryVerifiedAt;store.put(stored);if(!req.result||!isValidCandle(req.result,tf))inserted++}pending--;finish()};req.onerror=()=>{failed=true;try{tx.abort()}catch(_){}}}if(!valid.length)finish()};metaReq.onerror=()=>{failed=true;try{tx.abort()}catch(_){}};tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("K-line merge transaction failed"))});
  if(changedRows>0)await invalidateEmaCache(marketDB,key,"backfill-candle-series-changed");
 await new Promise((resolve,reject)=>{let tx;try{tx=backDB.transaction([STAGING],"readwrite")}catch(e){reject(e);return}const s=tx.objectStore(STAGING);for(const row of valid)s.delete(key+"|"+row.t);tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Staging cleanup failed"))});
 return inserted;
}
async function invalidateEmaCache(marketDB,key,reason){
 await new Promise((resolve,reject)=>{
  let tx;try{tx=marketDB.transaction([META],"readwrite")}catch(error){reject(error);return}
  const store=tx.objectStore(META),req=store.get("ema|"+key);
  req.onsuccess=()=>{const current=req.result;if(current)store.put({...current,valid:false,invalidatedAt:Date.now(),invalidationReason:reason})};
  req.onerror=()=>{try{tx.abort()}catch(_){}};
  tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("EMA invalidation transaction failed"));
 });
}
async function stageAndMerge(backDB,marketDB,key,tf,rows,metaPatch={},overwrite=false){
 return withKlineSeriesLock(key,()=>stageAndMergeUnlocked(backDB,marketDB,key,tf,rows,metaPatch,overwrite));
}
async function removeUnpairedTwoHourRowsUnlocked(marketDB,key,validTimes){
 let removed=0;
 await new Promise((resolve,reject)=>{let tx;try{tx=marketDB.transaction([ROWS,META],"readwrite")}catch(e){reject(e);return}
  const store=tx.objectStore(ROWS),metaStore=tx.objectStore(META),rowsReq=store.index("series").getAll(key),metaReq=metaStore.get(key);
  let rows=null,meta=null,rowsReady=false,metaReady=false,failed=false;
  const finish=()=>{if(!rowsReady||!metaReady||failed)return;const keep=[];for(const row of rows){if(isValidCandle(row,"2H")&&validTimes.has(row.t))keep.push(row);else{store.delete(row.id);removed++}}keep.sort((a,b)=>a.t-b.t);metaStore.put({...meta,id:key,candleCount:keep.length,oldestTimestamp:keep[0]?.t??null,newestTimestamp:keep.at(-1)?.t??null,updatedAt:Date.now()})};
  rowsReq.onsuccess=()=>{rows=rowsReq.result||[];rowsReady=true;finish()};metaReq.onsuccess=()=>{meta=metaReq.result||{};metaReady=true;finish()};
  rowsReq.onerror=metaReq.onerror=()=>{failed=true;try{tx.abort()}catch(_){}};
  tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("2H invalid-pair cleanup failed"));
 });
 return removed;
}
async function removeUnpairedTwoHourRows(marketDB,key,validTimes){return withKlineSeriesLock(key,()=>removeUnpairedTwoHourRowsUnlocked(marketDB,key,validTimes))}
async function verifyTwoHourSources(plan,backDB,marketDB,emit,failed,onSeriesUpdated,forceCheck=false,canContinue=()=>true){
 const contracts=[...new Set(plan.map(task=>task.contract))];
 for(const contract of contracts){
  if(!canContinue())return;
  try{
  const oneKey=keyOf(contract,"1H"),twoKey=keyOf(contract,"2H");
  const [oneMeta,twoMeta]=await Promise.all([readOne(marketDB,META,oneKey),readOne(marketDB,META,twoKey)]);
  if(!canContinue())return;
  // Fingerprint current persisted 1H OHLCV rows; unchanged source means the 2H comparison remains valid.
  const oneRaw=await readAll(marketDB,ROWS,"series",oneKey);
  if(!canContinue())return;
  const hourly=normalize(oneRaw.map(({id,series,...row})=>row),"1H");
  const sourceFingerprint=fingerprintRows(hourly),sourceFingerprintCount=hourly.length,oneTask=await readOne(backDB,TASKS,oneKey);
  if(!canContinue())return;
  const oneHourSourceVerified=oneTask?.status==="completed"&&oneMeta?.historyComplete===true&&oneMeta?.historyBoundaryReached===true&&
   oneMeta.latestGapStatus==="clear"&&isVerifiedHistoryBoundary(oneMeta,oneKey,hourly,"1H")&&
   oneMeta.candleCount===hourly.length&&oneMeta.oldestTimestamp===(hourly[0]?.t??null)&&
   oneMeta.newestTimestamp===(hourly.at(-1)?.t??null)&&hourly.length>0&&
   hourly.at(-1).t>=expectedLatestCandleTimestamp("1H")&&findCandleGaps(hourly,"1H").length===0;
  const twoRaw=await readAll(marketDB,ROWS,"series",twoKey);
  if(!canContinue())return;
  let actual=normalize(twoRaw.map(({id,series,...row})=>row),"2H");
  const twoFingerprint=fingerprintRows(actual),twoFingerprintCount=actual.length;
  if(oneHourSourceVerified&&twoMeta?.twoHourSourceVerified===true&&shouldSkipTwoHourSourceCheck(twoMeta,sourceFingerprint,sourceFingerprintCount,twoFingerprint,twoFingerprintCount,forceCheck)){
   emit({status:"backfill-two-hour-source-check-skipped",contract,reason:"verified 1H source and 2H output fingerprints unchanged",sourceFingerprintCount,twoFingerprintCount});
   continue;
  }
  const expected=normalize(aggregateComplete2H(hourly),"2H"),expectedTimes=new Set(expected.map(row=>row.t));
  let removedUnpairedRows=0;
  let byTime=new Map(actual.map(row=>[row.t,row]));
  const corrections=expected.filter(row=>!sameOHLCV(byTime.get(row.t),row));
  if(oneHourSourceVerified&&expected.length&&corrections.length){
   if(!canContinue())return;
   await stageAndMerge(backDB,marketDB,twoKey,"2H",corrections,{latestGapStatus:"pending",requestStatus:"two-hour-source-correction"},true);
   if(!canContinue())return;
  }
  if(oneHourSourceVerified&&expected.length){
   if(!canContinue())return;
   removedUnpairedRows=await removeUnpairedTwoHourRows(marketDB,twoKey,expectedTimes);
   if(!canContinue())return;
  }
  if(corrections.length||removedUnpairedRows){
   if(!canContinue())return;
   const handoff=await onSeriesUpdated({contract,timeframe:"2H",key:twoKey,reason:removedUnpairedRows?"two-hour-unpaired-cleanup":"two-hour-source-correction"});
   if(!canContinue())return;
   if(handoff?.emaUpdated===false)throw new Error("2H EMA cache failed verification after source correction");
  }
  const persisted=await readAll(marketDB,ROWS,"series",twoKey);
  if(!canContinue())return;
  actual=normalize(persisted.map(({id,series,...row})=>row),"2H");byTime=new Map(actual.map(row=>[row.t,row]));
  let missingOrExtra=0,mismatches=0,checked=0;
  for(const row of expected){const found=byTime.get(row.t);if(!found){missingOrExtra++;continue}checked++;if(!sameOHLCV(found,row))mismatches++}
  for(const row of actual)if(!expectedTimes.has(row.t))missingOrExtra++;
  const verified=oneHourSourceVerified&&expected.length>0&&checked>0&&actual.length===expected.length&&missingOrExtra===0&&mismatches===0;
  if(verified){
   if(!canContinue())return;
   await stageAndMerge(backDB,marketDB,twoKey,"2H",[],{twoHourSourceAuditVerifiedAt:Date.now(),twoHourSourceFingerprint:sourceFingerprint,twoHourSourceFingerprintCount:sourceFingerprintCount,twoHourDataFingerprint:fingerprintRows(actual),twoHourDataFingerprintCount:actual.length,twoHourSourceVerified:true});
   if(!canContinue())return;
  }
  const task=await readOne(backDB,TASKS,twoKey);
  if(!canContinue())return;
  if(!verified){
   const sourceIncomplete=!oneHourSourceVerified||!expected.length,attempt=(task?.attempt||0)+(sourceIncomplete?0:1);
   const message=sourceIncomplete?"2H verification deferred: complete 1H source is not yet available":"2H/1H source mismatch: missingOrExtra="+missingOrExtra+", OHLCV="+mismatches;
   if(!canContinue())return;
   await writeTask(backDB,{id:twoKey,key:twoKey,contract,timeframe:"2H",symbol:plan.find(item=>item.contract===contract)?.symbol||task?.symbol||contract,status:sourceIncomplete?"pending":"failed",historyCursor:task?.historyCursor??null,attempt,nextRetryAt:Date.now()+retryDelay(Math.max(0,attempt)),lastError:message,updatedAt:Date.now()});
   if(!canContinue())return;
   if(!sourceIncomplete)failed.push(twoKey);
   await stageAndMerge(backDB,marketDB,twoKey,"2H",[],{historyComplete:false,latestGapStatus:"pending",twoHourSourceVerified:false,requestStatus:sourceIncomplete?"two-hour-source-verification-deferred":"two-hour-source-verification-failed",lastError:message});
   if(!canContinue())return;
  }
  emit({status:"backfill-two-hour-source-check",contract,verified,verificationStatus:!oneHourSourceVerified||!expected.length?"source-incomplete":(verified?"verified":"mismatch"),oneHourSourceVerified,oneHourRows:hourly.length,twoHourRows:actual.length,expectedRows:expected.length,correctedRows:corrections.length,removedUnpairedRows,checkedRows:checked,missingOrExtra,mismatches});
  }catch(error){
   if(!canContinue())return;
   const twoKey=keyOf(contract,"2H"),message=String(error?.message||error),task=await readOne(backDB,TASKS,twoKey).catch(()=>null),attempt=(task?.attempt||0)+1,nextRetryAt=Date.now()+retryDelay(attempt);
   if(!canContinue())return;
   failed.push(twoKey);
   await writeTask(backDB,{id:twoKey,key:twoKey,contract,timeframe:"2H",symbol:plan.find(item=>item.contract===contract)?.symbol||task?.symbol||contract,status:"failed",attempt,nextRetryAt,lastError:message,updatedAt:Date.now()});
   emit({status:"backfill-two-hour-source-check-failed",contract,key:twoKey,error:message});
  }
 }
}

export function shouldSkipTwoHourSourceCheck(twoMeta,sourceFingerprint,sourceFingerprintCount,twoFingerprint,twoFingerprintCount,forceCheck=false){
 return !forceCheck&&sourceFingerprintCount>0&&twoFingerprintCount>0&&
  twoMeta?.twoHourSourceFingerprint===sourceFingerprint&&
  twoMeta?.twoHourSourceFingerprintCount===sourceFingerprintCount&&
  twoMeta?.twoHourDataFingerprint===twoFingerprint&&
  twoMeta?.twoHourDataFingerprintCount===twoFingerprintCount;
}
function sameOHLCV(a,b){return !!a&&!!b&&a.t===b.t&&a.o===b.o&&a.h===b.h&&a.l===b.l&&a.c===b.c&&a.v===b.v}
function lockRequest(db,mode,work){return new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([LOCKS],mode)}catch(e){reject(e);return}work(tx.objectStore(LOCKS));tx.oncomplete=()=>resolve(true);tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Backfill lease transaction failed"))})}
function acquireLease(db,owner,id="global"){return new Promise((resolve,reject)=>{let tx,acquired=false;try{tx=db.transaction([LOCKS],"readwrite")}catch(e){reject(e);return}const store=tx.objectStore(LOCKS),req=store.get(id);req.onsuccess=()=>{const current=req.result;if(current&&current.expiresAt>Date.now()&&current.owner!==owner)return;acquired=true;store.put({id,owner,expiresAt:Date.now()+60000})};req.onerror=()=>{try{tx.abort()}catch(_){}};tx.oncomplete=()=>resolve(acquired);tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Backfill lease acquisition failed"))})}
function renewLease(db,owner,id="global"){return new Promise((resolve,reject)=>{let tx,renewed=false;try{tx=db.transaction([LOCKS],"readwrite")}catch(e){reject(e);return}const store=tx.objectStore(LOCKS),req=store.get(id);req.onsuccess=()=>{if(req.result?.owner===owner){store.put({id,owner,expiresAt:Date.now()+60000});renewed=true}};req.onerror=()=>{try{tx.abort()}catch(_){}};tx.oncomplete=()=>resolve(renewed);tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Backfill lease renewal failed"))})}
function releaseLease(db,owner,id="global"){return lockRequest(db,"readwrite",store=>{const req=store.get(id);req.onsuccess=()=>{if(req.result?.owner===owner)store.delete(id)}})}
function retryDelay(attempt){return Math.min(300000,30000*2**Math.min(4,Math.max(0,attempt||0)))}
export function isVerifiedHistoryBoundary(meta,key=null,rows=null,tf=null){
 const proof=meta?.historyBoundaryProof;
 if(meta?.historyBoundaryReached!==true||!proof)return false;
 if(Array.isArray(rows)){const valid=normalize(rows,proof.timeframe);if(!valid.length||valid[0].t!==proof.oldestTimestamp)return false}
 return isValidHistoryBoundaryProof(proof,{key,timeframe:tf,oldestTimestamp:Array.isArray(rows)?proof.oldestTimestamp:null,status:meta?.historyBoundaryStatus});
}
export function hasVerifiedCompletedHistory(task,meta,key,tf,rawRows){
 if(!Array.isArray(rawRows))return false;
 const rows=normalize(rawRows.map(({id,series,...row})=>row),tf);
 const rawRowsValid=rawRows.length===rows.length&&rawRows.every(row=>
  row?.id===key+"|"+Number(row?.t)&&row?.series===key&&isValidCandle(row,tf));
 return task?.status==="completed"&&task.result?.boundaryReached===true&&rawRowsValid&&rows.length>0&&
  meta?.historyBoundaryReached===true&&meta.historyComplete===true&&meta.historyBoundaryStatus!=="cache-integrity-mismatch"&&
  meta.requestStatus!=="cache-integrity-mismatch"&&meta.latestGapStatus==="clear"&&
  meta.cacheIntegrityStatus==="verified"&&meta.structureVerified===true&&
  Number.isFinite(meta.newestTimestamp)&&meta.newestTimestamp>=expectedLatestCandleTimestamp(tf)&&
  meta.candleCount===rows.length&&meta.oldestTimestamp===rows[0].t&&meta.newestTimestamp===rows.at(-1).t&&
  findCandleGaps(rows,tf).length===0&&
  meta.historyBoundaryProof?.oldestTimestamp===meta.oldestTimestamp&&
  isVerifiedHistoryBoundary(meta,key,rows,tf);
 }

export function createV10BackfillSystem({instruments=[],onState=()=>{},onSeriesUpdated=()=>{},verifySeries=async()=>true,isHidden=()=>document.hidden}={}){
 let stopped=false,running=false,paused=false,runPromise=null,abort=null,retryTimer=0,retryAt=0,lockTimer=0,leaseLost=false,engineAttempt=0,rerunRequested=false,rerunTargetKey=null,rerunReason="manual-refresh";
 const LIFECYCLE_KEY="vegas-v9-backfill-lifecycle-v2";
 let resumeWindow=null;
 function readLifecycleMarker(){try{const value=JSON.parse(localStorage.getItem(LIFECYCLE_KEY)||"null");return value&&(Number.isFinite(value.backgroundAt)||Number.isFinite(value.completedThrough))?value:null}catch(_){return null}}
 function writeLifecycleMarker(value){try{localStorage.setItem(LIFECYCLE_KEY,JSON.stringify(value));return true}catch(_){return false}}
 function hasMissingCandlesInWindow(rawRows,tf,fromMs,toMs){
  if(!Number.isFinite(fromMs)||!Number.isFinite(toMs)||toMs<=fromMs)return false;
  const rows=normalize((rawRows||[]).map(({id,series,...row})=>row),tf),present=new Set(rows.map(row=>row.t));
  const step=STEP[tf],off=offset(tf),first=Math.max(off,Math.floor((Math.floor(fromMs/1000)-off)/step)*step+off-step);
  const last=expectedLatestCandleTimestamp(tf,toMs);
  for(let timestamp=first;timestamp<=last;timestamp+=step)if(!present.has(timestamp))return true;
  return false;
 }
 const canSchedule=()=>!stopped&&!paused&&!isHidden();
 function clearRetry(){if(retryTimer){clearTimeout(retryTimer);retryTimer=0}retryAt=0}
 function scheduleRetry(delay){
  if(!canSchedule())return;
  const due=Date.now()+Math.max(0,delay);
  if(retryTimer&&retryAt<=due)return;
  clearRetry();
  retryAt=due;
  retryTimer=setTimeout(()=>{retryTimer=0;retryAt=0;if(canSchedule())void start()},Math.max(0,due-Date.now()));
 }
 const owner=globalThis.crypto?.randomUUID?.()||("v10-backfill-"+Date.now()+"-"+Math.random().toString(36).slice(2));
 const emit=s=>{try{onState(s)}catch(_){}};
 const canWork=()=>canSchedule()&&!leaseLost;
  async function runTask(task,backDB,marketDB,forceSourceAudit=false){
  const {symbol,contract,timeframe:tf,key}=task;
  const quickTask=await readOne(backDB,TASKS,key);
  const previousResult=quickTask?.result||null;
  // Historical source verification is triggered only for a new, incomplete,
  // or explicitly damaged series; completed series are skipped by the planner.
  let forceFullHistoryAudit=forceSourceAudit;
  const staged=await readAll(backDB,STAGING,"series",key);if(staged.length)await stageAndMerge(backDB,marketDB,key,tf,staged.map(({id,series,...row})=>row));let rawRows=[],rows=[],meta={},initialFingerprint="";
  await withKlineSeriesLock(key,async()=>{
   rawRows=await readAll(marketDB,ROWS,"series",key);
   rows=normalize(rawRows.map(({id,series,...r})=>r),tf);
   meta=await readOne(marketDB,META,key)||{};
   const rowKeyMismatch=rawRows.some(row=>row?.id!==key+"|"+Number(row?.t)||row?.series!==key);
   const internalGapCount=findCandleGaps(rows,tf).length;
   const metadataCountMismatch=meta.candleCount!==rows.length;
   const metadataBoundsMismatch=meta.oldestTimestamp!==(rows[0]?.t??null)||meta.newestTimestamp!==(rows.at(-1)?.t??null);
   const structuralMismatch=metadataCountMismatch||metadataBoundsMismatch||rowKeyMismatch||internalGapCount>0;
   const invalidRawRows=rawRows.filter(row=>!isValidCandle(row,tf)||row?.id!==key+"|"+Number(row?.t)||row?.series!==key);
   if(invalidRawRows.length||structuralMismatch){
     if(shouldRunFullHistoryAudit({invalidRowCount:invalidRawRows.length,rowKeyMismatch,metadataBoundsMismatch,metadataCountMismatch,internalGapCount}))forceFullHistoryAudit=true;
    await new Promise((resolve,reject)=>{let tx;try{tx=marketDB.transaction([ROWS,META],"readwrite")}catch(error){reject(error);return}const store=tx.objectStore(ROWS);for(const row of invalidRawRows)store.delete(row.id);const patch=structuralMismatch?{historyComplete:false,historyBoundaryReached:false,historyBoundaryStatus:"cache-integrity-mismatch",historyBoundaryProof:null,latestGapStatus:"pending",requestStatus:"cache-integrity-mismatch",cacheIntegrityStatus:"mismatch",structureVerified:false}:{cacheIntegrityStatus:"verified",structureVerified:true,cacheIntegrityIssues:[]};tx.objectStore(META).put({...meta,id:key,...patch,candleCount:rows.length,oldestTimestamp:rows[0]?.t??null,newestTimestamp:rows.at(-1)?.t??null,updatedAt:Date.now(),metadataReconciledAt:Date.now()});tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("K-line metadata reconciliation failed"))});
    meta=await readOne(marketDB,META,key)||meta;
   }
   initialFingerprint=(invalidRawRows.length||structuralMismatch)?"":fingerprintRows(rows);
  });
  if(Number.isFinite(task.historyCursor)&&rows.length&&rows[0].t!==task.historyCursor){
    emit({status:"backfill-cursor-reconciled",symbol,contract,timeframe:tf,savedCursor:task.historyCursor,actualOldestTimestamp:rows[0].t});
    await writeTask(backDB,{...task,status:"running",historyCursor:rows[0].t,updatedAt:Date.now()});
   }
  const preserveVerifiedHistory=meta.historyComplete===true&&meta.latestGapStatus==="clear"&&
   isVerifiedHistoryBoundary(meta,key,rows,tf)&&rows.length>0&&
   rows.at(-1).t>=expectedLatestCandleTimestamp(tf)&&findCandleGaps(rows,tf).length===0;
  // A routine full scan must not erase a still-valid completion proof merely
  // because the page is suspended or Gate temporarily fails mid-audit.
  // Structural damage and real gaps still invalidate the proof below.
  await stageAndMerge(backDB,marketDB,key,tf,[],{
   ...(preserveVerifiedHistory?{}:{historyComplete:false,latestGapStatus:"pending"}),
   requestStatus:"backfill-running"
  });
  // Realtime subscriptions own routine latest OHLCV updates. Backfill fetches a tail only when this device lacks the expected latest closed candle.
  const latestCoveragePresent=rows.length>0&&rows.at(-1).t>=expectedLatestCandleTimestamp(tf);
  const latest=latestCoveragePresent?[]:await fetchRows(contract,tf,abort.signal,undefined,undefined,rows.length?3:PAGE,"latest");
  rows=merge(rows,latest);if(latest.length)await stageAndMerge(backDB,marketDB,key,tf,latest);
  let gaps=findCandleGaps(rows,tf);
  if(gaps.length){
   const g=gaps[0];
   if(g.misaligned||g.missingCount<1)throw new Error("Misaligned existing K-line timestamps");
   const added=await fetchRange(contract,tf,g.from,g.to,abort.signal);
   if(!added.length)throw new Error("Empty response for internal K-line gap");
   await stageAndMerge(backDB,marketDB,key,tf,added);rows=mergePreserve(rows,added,tf);
   gaps=findCandleGaps(rows,tf);
   if(gaps.length){
    await stageAndMerge(backDB,marketDB,key,tf,[],{historyComplete:false,latestGapStatus:"pending",requestStatus:"gap-page-saved"});
    return {more:true,historyCursor:rows[0].t,symbol,contract,timeframe:tf,count:rows.length,gapCount:gaps.length};
   }
  }
  const expected=expectedLatestCandleTimestamp(tf),step=STEP[tf],last=rows.at(-1)?.t;
  if(last===undefined)throw new Error("Gate returned no candles for "+contract+" "+tf);
  if(last<expected){const tail=await fetchRange(contract,tf,last+step,expected,abort.signal);await stageAndMerge(backDB,marketDB,key,tf,tail);rows=mergePreserve(rows,tail,tf)}
  if(findCandleGaps(rows,tf).length||rows.at(-1).t<expected)throw new Error("Latest/internal gap verification failed");
  let boundary=isVerifiedHistoryBoundary(meta,key,rows,tf),boundaryStatus=boundary?(meta.historyBoundaryStatus||"verified-existing-proof"):"not-yet-confirmed",boundaryProof=boundary?meta.historyBoundaryProof:null,boundaryCandidatePending=false;
  if(!boundary&&canWork()){
   const oldest=rows[0].t;
   if(oldest<=offset(tf)){boundary=true;boundaryStatus="epoch-floor-reached";boundaryProof={version:1,seriesKey:key,timeframe:tf,oldestTimestamp:oldest,method:boundaryStatus,verifiedAt:Date.now(),probeWindows:[],emptyWindows:0}}
   else{
    let older;
    if(tf==="2H"){
     const from=Math.max(0,oldest-PAGE*STEP["1H"]),to=oldest-1;older=await fetchRows(contract,tf,abort.signal,from,to);
    }else{
     const from=Math.max(0,oldest-PAGE*step),to=oldest-1;older=await fetchRows(contract,tf,abort.signal,from,to);
    }
    if(!older.length){
     const probeSpan=100*(tf==="2H"?STEP["1H"]:step),probeFrom=Math.max(0,oldest-probeSpan);
     const probe=await fetchRows(contract,tf,abort.signal,probeFrom,oldest-1);
     const probe2To=probeFrom-1,probe2From=Math.max(0,probe2To-probeSpan+1);
     const probe2=probe2To>=probe2From?await fetchRows(contract,tf,abort.signal,probe2From,probe2To):[];
     const confirmed=merge(probe,probe2),probeWindows=[{from:probeFrom,to:oldest-1},{from:probe2From,to:probe2To}];
     if(confirmed.length){
      if(confirmed.at(-1).t>=oldest)throw new Error("Historical pagination did not move backward");
      await stageAndMerge(backDB,marketDB,key,tf,confirmed,{historyBoundaryCandidate:null});
      rows=mergePreserve(rows,confirmed,tf);
     }else{
      const previous=meta.historyBoundaryCandidate;
      const sameCandidate=previous?.seriesKey===key&&previous?.timeframe===tf&&previous?.oldestTimestamp===oldest&&
       Array.isArray(previous.probeWindows)&&previous.probeWindows.length===2&&previous.probeWindows.every((window,index)=>window.from===probeWindows[index].from&&window.to===probeWindows[index].to);
      const now=Date.now();
      if(sameCandidate&&Number.isFinite(previous.firstCheckedAt)&&now-previous.firstCheckedAt>=30000){
       boundary=true;boundaryStatus="gate-api-empty-multi-window-confirmed";
       boundaryProof={version:2,seriesKey:key,timeframe:tf,oldestTimestamp:oldest,method:boundaryStatus,firstVerifiedAt:previous.firstCheckedAt,verifiedAt:now,confirmationRounds:2,probeWindows,emptyWindows:2};
       await stageAndMerge(backDB,marketDB,key,tf,[],{historyBoundaryCandidate:null});
      }else{
       const candidate={version:1,seriesKey:key,timeframe:tf,oldestTimestamp:oldest,firstCheckedAt:sameCandidate?previous.firstCheckedAt:now,probeWindows};
       await stageAndMerge(backDB,marketDB,key,tf,[],{historyBoundaryCandidate:candidate});
       boundaryCandidatePending=true;
      }
     }
    }else{
     if(older[0].t>=oldest)throw new Error("Historical pagination did not move backward");
     await stageAndMerge(backDB,marketDB,key,tf,older,{historyBoundaryCandidate:null});rows=mergePreserve(rows,older,tf);
    }
    const inner=findCandleGaps(rows,tf);
    for(const g of inner){if(g.misaligned||g.missingCount<1)throw new Error("Misaligned historical page");const patch=await fetchRange(contract,tf,g.from,g.to,abort.signal);await stageAndMerge(backDB,marketDB,key,tf,patch);rows=mergePreserve(rows,patch,tf)}
   }
  }
  if(!canWork())return {interrupted:true};
  if(findCandleGaps(rows,tf).length||rows.at(-1).t<expected)throw new Error("Final continuity/latest verification failed");
  // Historical pages already came directly from Gate and were checked for continuity.
  // Re-download the entire history only after an explicit integrity repair request.
  const fullHistoryAuditDue=forceFullHistoryAudit;
  let historyAuditPatch={};
  if(fullHistoryAuditDue){
   const historyFrom=rows[0].t;
   if(expected<historyFrom){
    emit({status:"full-history-audit-deferred",symbol,contract,timeframe:tf,historyFrom,expected,reason:"no-completed-range"});
   }else{
   const gateHistory=await fetchRange(contract,tf,historyFrom,expected,abort.signal);
   if(!gateHistory.length)throw new Error("Gate full-history verification returned no candles");
   const gateTimes=new Set(gateHistory.map(row=>row.t));
   const localInRange=rows.filter(row=>row.t>=historyFrom&&row.t<=expected);
   const sourceChanged=localInRange.length!==gateHistory.length||gateHistory.some((row,index)=>!sameOHLCV(localInRange[index],row));
   const auditVerifiedAt=Date.now();
   const verifiedGateHistory=gateHistory.map(row=>({...row,_gateHistoryVerifiedAt:auditVerifiedAt}));
   historyAuditPatch={fullHistoryGateAuditVersion:2,fullHistoryGateVerifiedAt:auditVerifiedAt,fullHistoryGateVerifiedCount:gateHistory.length,fullHistoryGateFingerprint:fingerprintRows(gateHistory)};
   await stageAndMerge(backDB,marketDB,key,tf,verifiedGateHistory,{
    ...(sourceChanged?{historyComplete:false,latestGapStatus:"pending",requestStatus:"full-history-source-reconciled"}:{}),
    ...historyAuditPatch
   },true);
   if(sourceChanged){
    rows=[...rows.filter(row=>row.t<historyFrom||row.t>expected),...gateHistory].sort((a,b)=>a.t-b.t);
    await withKlineSeriesLock(key,()=>new Promise((resolve,reject)=>{
     let tx;try{tx=marketDB.transaction([ROWS,META],"readwrite")}catch(error){reject(error);return}
     const store=tx.objectStore(ROWS),metaStore=tx.objectStore(META),rowsReq=store.index("series").getAll(key),metaReq=metaStore.get(key);
     let all=null,metaValue=null,rowsReady=false,metaReady=false;
     const finish=()=>{
      if(!rowsReady||!metaReady)return;
      for(const row of all)if(row.t>=historyFrom&&row.t<=expected&&!gateTimes.has(row.t))store.delete(row.id);
      const kept=all.filter(row=>!(row.t>=historyFrom&&row.t<=expected&&!gateTimes.has(row.t))&&isValidCandle(row,tf)).sort((a,b)=>a.t-b.t);
      metaStore.put({...metaValue,id:key,candleCount:kept.length,oldestTimestamp:kept[0]?.t??null,newestTimestamp:kept.at(-1)?.t??null,updatedAt:Date.now()});
     };
     rowsReq.onsuccess=()=>{all=rowsReq.result||[];rowsReady=true;finish()};
     metaReq.onsuccess=()=>{metaValue=metaReq.result||{};metaReady=true;finish()};
     rowsReq.onerror=metaReq.onerror=()=>{try{tx.abort()}catch(_){}};
     tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Full-history stale-row reconciliation failed"));
    }));
   }
   }
  }
  const persistedSnapshot=await withKlineSeriesLock(key,async()=>{
   const raw=await readAll(marketDB,ROWS,"series",key),metaValue=await readOne(marketDB,META,key);
   return {raw,rows:normalize(raw.map(({id,series,...row})=>row),tf),meta:metaValue};
  });
  const persisted=persistedSnapshot.rows,persistedMeta=persistedSnapshot.meta;
  const dataChanged=!initialFingerprint||fingerprintRows(persisted)!==initialFingerprint;
  const persistedRowsValid=persistedSnapshot.raw.length===persisted.length&&persistedSnapshot.raw.every(row=>isValidCandle(row,tf)&&row.id===key+"|"+Number(row.t)&&row.series===key);
  if(!persistedRowsValid||persistedMeta?.candleCount!==persisted.length||persistedMeta?.oldestTimestamp!==(persisted[0]?.t??null)||persistedMeta?.newestTimestamp!==(persisted.at(-1)?.t??null))throw new Error("Persisted IndexedDB rows/metadata verification failed");
  let localExpected=rows.filter(row=>row.t<=expected);
  const persistedRange=persisted.filter(row=>row.t>=rows[0].t&&row.t<=expected);
  if(persistedRange.length!==localExpected.length||persistedRange.some((row,index)=>row.t!==localExpected[index]?.t)||
     findCandleGaps(persisted,tf).length||persisted.at(-1).t<expected)throw new Error("Persisted full-local-history verification failed");
  const concurrentNewerRows=persistedRange.filter((row,index)=>!sameOHLCV(row,localExpected[index]));
  if(concurrentNewerRows.some(row=>!candleSourceWins(row,localExpected.find(item=>item.t===row.t))))throw new Error("Persisted full-local-history verification failed: unexplained concurrent OHLCV conflict");
  if(concurrentNewerRows.length){rows=mergePreserve(rows,persistedRange,tf);localExpected=rows.filter(row=>row.t<=expected)}
  // Local history is structurally complete through the latest candle. Persist
  // that state before asking the EMA controller to calculate and verify it.
  if(!boundary){
   await stageAndMerge(backDB,marketDB,key,tf,[],{historyBoundaryReached:false,historyComplete:false,historyBoundaryStatus:meta.historyBoundaryStatus||"not-yet-confirmed",latestGapStatus:"clear",requestStatus:"history-page-saved",cacheIntegrityStatus:"verified",structureVerified:true,cacheIntegrityIssues:[],cacheIntegrityCheckedAt:Date.now(),lastError:null,...historyAuditPatch});
   const emaCheck=(dataChanged||previousResult?.emaVerified!==true)?await verifySeries(task):{emaVerified:true,emaUpdated:true};
   const emaDeferred=emaCheck?.deferred===true||emaCheck?.emaDeferred===true||emaCheck?.status==="deferred";
   if(!emaDeferred&&(emaCheck===false||(emaCheck&&typeof emaCheck==="object"&&(emaCheck.emaVerified===false||emaCheck.emaUpdated===false))))throw new Error("EMA cache verification failed after local-history scan");
   if(boundaryCandidatePending)return {boundaryPending:true,historyCursor:rows[0].t,symbol,contract,timeframe:tf,emaVerified:emaCheck===true||emaCheck?.emaVerified===true||emaCheck?.emaUpdated===true};
   return {more:true,historyCursor:rows[0].t,symbol,contract,timeframe:tf,count:rows.length,emaVerified:emaCheck===true||emaCheck?.emaVerified===true||emaCheck?.emaUpdated===true};
  }
  if(!boundaryProof||boundaryProof.seriesKey!==key||boundaryProof.timeframe!==tf||boundaryProof.oldestTimestamp!==rows[0].t)throw new Error("Historical boundary proof does not match the persisted series");
   const patch={historyBoundaryReached:true,historyBoundaryStatus:boundaryStatus,historyBoundaryProof:boundaryProof,historyBoundaryCandidate:null,historyComplete:true,latestGapStatus:"clear",requestStatus:"history-complete-verified",cacheIntegrityStatus:"verified",structureVerified:true,cacheIntegrityIssues:[],cacheIntegrityCheckedAt:Date.now(),localHistoryFingerprint:fingerprintRows(persisted),localHistoryFingerprintCount:persisted.length,lastError:null,...historyAuditPatch};
  await stageAndMerge(backDB,marketDB,key,tf,[],patch);
  const emaCheck=(dataChanged||!meta.historyComplete||previousResult?.emaVerified!==true)?await verifySeries(task):{emaVerified:true,emaUpdated:true};
  if(emaCheck===false||(emaCheck&&typeof emaCheck==="object"&&(emaCheck.emaVerified===false||emaCheck.emaUpdated===false)))throw new Error("EMA cache verification failed after verified history boundary");
  return {symbol,contract,timeframe:tf,count:persisted.length,boundaryReached:true,cacheFingerprint:fingerprintRows(persisted),emaVerified:emaCheck===true||emaCheck?.emaVerified===true||emaCheck?.emaUpdated===true};
 }
 async function runTaskWithSeriesLease(task,backDB,marketDB,forceSourceAudit=false){
  const seriesOwner=owner+"|"+task.key;
  while(canWork()){
   const acquired=await acquireLease(backDB,seriesOwner,task.key);
   if(acquired){
    const timer=setInterval(()=>{void renewLease(backDB,seriesOwner,task.key).then(ok=>{if(!ok){leaseLost=true;abort?.abort("series-lease-lost");emit({status:"backfill-series-lease-lost",key:task.key})}}).catch(error=>{leaseLost=true;abort?.abort("series-lease-error");emit({status:"backfill-series-lease-error",key:task.key,error:String(error?.message||error)})})},25000);
    try{return await runTask(task,backDB,marketDB,forceSourceAudit)}
    finally{clearInterval(timer);try{await releaseLease(backDB,seriesOwner,task.key)}catch(_){}}
   }
   await new Promise(resolve=>setTimeout(resolve,200));
  }
  return {interrupted:true};
 }

 async function start(reason="scheduled",targetKey=null){
  if(!canSchedule()||running)return runPromise;
  // A fresh page load is also a foreground return. Reuse the persisted
  // background timestamp so reload/reopen follows the same bounded-window path.
  if(reason==="open"){
   const marker=readLifecycleMarker(),now=Date.now();
   if(marker){
    if(Number.isFinite(marker.backgroundAt)){
     resumeWindow={backgroundAt:marker.backgroundAt,from:marker.backgroundAt,to:now};
     writeLifecycleMarker({...marker,foregroundAt:now});
    }else resumeWindow=null;
    // A completed lifecycle marker means this is a routine reopen, not a
    // first-install inventory pass.
    reason="resume";
   }
  }
  paused=false;leaseLost=false;running=true;abort=new AbortController();
  runPromise=(async()=>{
   let backDB,marketDB,lease=false;try{
    backDB=await openBackfillDB();
     marketDB=await openMarketDB();
    lease=await acquireLease(backDB,owner);if(!lease){emit({status:"backfill-already-running"});scheduleRetry(30000);return {skipped:true,reason:"lease-unavailable",failed:0,interrupted:true}}
    leaseLost=false;lockTimer=setInterval(()=>{void renewLease(backDB,owner).then(ok=>{if(!ok){leaseLost=true;abort?.abort("lease-lost");emit({status:"backfill-lease-lost"})}}).catch(error=>{leaseLost=true;abort?.abort("lease-error");emit({status:"backfill-lease-error",error:String(error?.message||error)})})},20000);
    const plan=buildPatrolPlan(instruments,"","4H"),existing=await readAll(backDB,TASKS,null);
    const old=new Map(existing.map(t=>[t.id,t])),selectedPlan=[];
    for(const task of plan){
     if(targetKey&&task.key!==targetKey)continue;
     const prev=old.get(task.key);
     const retryGateBypass=reason==="integrity-mismatch"||reason==="manual-refresh";
     if(!retryGateBypass&&(prev?.status==="failed"||prev?.status==="pending")&&Number.isFinite(prev?.nextRetryAt)&&prev.nextRetryAt>Date.now()){
      emit({status:"backfill-series-retry-deferred",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,key:task.key,nextRetryAt:prev.nextRetryAt});
      continue;
     }
     const meta=await readOne(marketDB,META,task.key);
     // Completed series are judged from the shared cache, not by blindly
     // inventorying Gate history on startup. Explicit integrity/manual repair
     // bypasses this skip only for its selected target series.
     const explicitTargetRepair=(reason==="integrity-mismatch"||reason==="manual-refresh")&&(!targetKey||task.key===targetKey);
     let localRows=null,localCacheReadFailed=false,resumeWindowHasGap=false;
     if(reason==="resume"&&prev?.status==="completed"){
      try{
       localRows=await readAll(marketDB,ROWS,"series",task.key);
       resumeWindowHasGap=!!resumeWindow&&hasMissingCandlesInWindow(localRows,task.timeframe,resumeWindow.from,resumeWindow.to);
      }catch(error){localCacheReadFailed=true;emit({status:"backfill-series-cache-read-failed",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,key:task.key,error:String(error?.message||error)})}
      // A clean background window is not proof that older cache ranges are
      // continuous. Always continue to the full local-cache integrity proof
      // below before allowing a completed series to be skipped.
      if(resumeWindow&&!resumeWindowHasGap&&!localCacheReadFailed){
       emit({status:"backfill-series-window-checked",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,key:task.key,reason:"background-window-cache-complete"});
      }
      if(resumeWindowHasGap)emit({status:"backfill-series-window-gap-detected",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,key:task.key,from:resumeWindow.from,to:resumeWindow.to});
     }
     // Completion metadata alone must never hide a missing candle. A read
     // fault is isolated to that series and reaches the normal repair worker.
     if(prev?.status==="completed"&&!localRows&&!localCacheReadFailed){
      try{localRows=await readAll(marketDB,ROWS,"series",task.key)}
      catch(error){localCacheReadFailed=true;emit({status:"backfill-series-cache-read-failed",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,key:task.key,error:String(error?.message||error)})}
     }
     if(!localCacheReadFailed&&!(reason==="resume"&&resumeWindowHasGap)&&!explicitTargetRepair&&hasVerifiedCompletedHistory(prev,meta,task.key,task.timeframe,localRows)){
      emit({status:"backfill-series-scan-skipped",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,key:task.key,reason:"completed-history-proof-valid"});
      continue;
     }
     selectedPlan.push(task);
     await writeTask(backDB,{id:task.key,...task,status:"pending",attempt:prev?.attempt||0,historyCursor:prev?.historyCursor??null,nextRetryAt:0,updatedAt:Date.now()});
    }
    const failed=[];
    const queue=selectedPlan.map(task=>({...task,historyCursor:old.get(task.key)?.historyCursor??null}));
    async function worker(){
     while(canWork()){
      const task=queue.shift();if(!task)return;
      const prior=old.get(task.key);
      let taskStarted=false;
      try{
       await writeTask(backDB,{id:task.key,...task,status:"running",historyCursor:task.historyCursor??prior?.historyCursor??null,result:prior?.result??null,previousStatus:prior?.status??null,updatedAt:Date.now()});
       taskStarted=true;
       const result=await runTaskWithSeriesLease(task,backDB,marketDB,reason==="integrity-mismatch");
       if(result?.interrupted){
        await writeTask(backDB,{id:task.key,...task,status:"pending",historyCursor:task.historyCursor??prior?.historyCursor??null,updatedAt:Date.now()});
        return;
       }
       if(result?.boundaryPending){
        const attempt=(prior?.attempt||0)+1,nextRetryAt=Date.now()+retryDelay(attempt);
        failed.push(task.key);
        await writeTask(backDB,{id:task.key,...task,status:"failed",historyCursor:result.historyCursor,attempt,nextRetryAt,lastError:"Historical boundary requires an independent second verification",updatedAt:Date.now()});
        emit({status:"backfill-series-failed",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,error:"Historical boundary requires an independent second verification",retryPending:true,nextRetryAt});
        continue;
       }
       if(result?.more){
        await writeTask(backDB,{id:task.key,...task,status:"pending",historyCursor:result.historyCursor,attempt:prior?.attempt||0,nextRetryAt:0,updatedAt:Date.now()});
        task.historyCursor=result.historyCursor;
        queue.push(task);
        emit({status:"backfill-series-progress",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,count:result.count,historyCursor:result.historyCursor});
        continue;
       }
       await writeTask(backDB,{id:task.key,...task,status:"completed",historyCursor:null,attempt:0,nextRetryAt:0,updatedAt:Date.now(),result});
       emit({status:"backfill-series-completed",...result});
      }catch(error){
       if(!taskStarted){
        failed.push(task.key);
        emit({status:"backfill-task-state-write-failed",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,key:task.key,error:String(error?.message||error)});
        if(canWork())scheduleRetry(30000);
        continue;
       }
       if(!canWork()||abort?.signal.aborted){
        try{await writeTask(backDB,{id:task.key,...task,status:"pending",historyCursor:task.historyCursor??prior?.historyCursor??null,updatedAt:Date.now()})}
        catch(persistError){emit({status:"backfill-task-state-write-failed",key:task.key,error:String(persistError?.message||persistError)})}
        return;
       }
       let message=String(error?.message||error);
       try{
        const recovery=await onSeriesUpdated({contract:task.contract,timeframe:task.timeframe,key:task.key,reason:"backfill-failure-ema-recovery"});
        if(recovery?.emaUpdated===false||recovery?.emaVerified===false)message+="; EMA recovery did not verify";
       }catch(recoveryError){message+="; EMA recovery failed: "+String(recoveryError?.message||recoveryError)}
       const attempt=(prior?.attempt||0)+1,nextRetryAt=Date.now()+retryDelay(attempt);
       failed.push(task.key);
       try{await writeTask(backDB,{id:task.key,...task,status:"failed",attempt,nextRetryAt,lastError:message,updatedAt:Date.now()})}
       catch(persistError){message+="; task failure state could not be persisted: "+String(persistError?.message||persistError);if(canWork())scheduleRetry(30000)}
       emit({status:"backfill-series-failed",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,error:message,nextRetryAt});
      }
     }
    }
    emit({status:"backfill-started",total:selectedPlan.length,concurrency:CONCURRENCY});
    const workerResults=await Promise.allSettled(Array.from({length:CONCURRENCY},worker));
    for(const result of workerResults)if(result.status==="rejected"){
     failed.push("worker-error");
     emit({status:"backfill-worker-failed",error:String(result.reason?.message||result.reason)});
    }
    const sourcePlan=selectedPlan.filter(task=>task.timeframe==="1H"||task.timeframe==="2H");
    if(canWork()&&sourcePlan.length)await verifyTwoHourSources(sourcePlan,backDB,marketDB,emit,failed,onSeriesUpdated,reason==="integrity-mismatch",canWork);
    const summary={total:selectedPlan.length,failed:failed.length,failedKeys:[...failed],interrupted:!canWork()};
    emit({status:"backfill-finished",...summary});
    if(reason==="resume"&&resumeWindow&&!summary.failed&&!summary.interrupted){
     const marker=readLifecycleMarker();
     if(marker&&marker.backgroundAt===resumeWindow.backgroundAt){
      writeLifecycleMarker({...marker,completedThrough:resumeWindow.to,backgroundAt:null});
     }
     resumeWindow=null;
    }
    if(canWork())engineAttempt=0;
    if(canWork()){
      const currentTasks=await readAll(backDB,TASKS,null);
      const retryTimes=currentTasks.filter(task=>Number.isFinite(task.nextRetryAt)&&task.nextRetryAt>0&&(task.status==="failed"||(task.status==="pending"&&task.timeframe==="2H"&&String(task.lastError||"").startsWith("2H verification deferred:")))).map(task=>task.nextRetryAt);
      if(retryTimes.length)scheduleRetry(Math.max(1000,Math.min(...retryTimes)-Date.now()));
     }
    return summary;
   }catch(error){
    const message=String(error?.stack||error?.message||error);
    emit({status:"backfill-engine-failed",error:message});
    if(canWork()){engineAttempt++;scheduleRetry(retryDelay(engineAttempt))}
    return {failed:1,engineFailed:true,error:message,interrupted:false}
   }
   finally{
      if(lockTimer){clearInterval(lockTimer);lockTimer=0}
      if(lease&&backDB)try{await releaseLease(backDB,owner)}catch(_){}
      backDB?.close();marketDB?.close();running=false;abort=null;runPromise=null;
      if(rerunRequested&&canSchedule()){const rerunKey=rerunTargetKey,nextReason=rerunReason;rerunRequested=false;rerunTargetKey=null;rerunReason="manual-refresh";queueMicrotask(()=>{if(canSchedule())void start(nextReason,rerunKey)})}
      if(leaseLost&&canSchedule())scheduleRetry(30000);
     }
  })();return runPromise;
 }
 function requestRepair(reason="scheduled",targetKey=null){
  if(!canSchedule())return runPromise;
  if(running){
   if(reason==="integrity-mismatch"||reason==="manual-refresh"){
    const priority=value=>value==="integrity-mismatch"?2:1;
    if(!rerunRequested){rerunRequested=true;rerunReason=reason;rerunTargetKey=targetKey}
    else{
     if(priority(reason)>priority(rerunReason))rerunReason=reason;
     if(targetKey===null||rerunTargetKey===null||targetKey!==rerunTargetKey)rerunTargetKey=null;
    }
   }
   return runPromise;
  }
  return start(reason,targetKey);
 }
 async function exportDiagnostics(){
  const db=await openBackfillDB();try{
   const [tasks,staged,lease]=await Promise.all([readAll(db,TASKS,null),readAll(db,STAGING,null),readOne(db,LOCKS,"global")]);
   const statusCounts={pending:0,running:0,completed:0,failed:0};for(const task of tasks)statusCounts[task.status]=(statusCounts[task.status]||0)+1;
   return {generatedAt:new Date().toISOString(),database:BACKFILL_DB,databaseVersion:BACKFILL_VERSION,expectedSeries:instruments.length*TF.length,totalTasks:tasks.length,statusCounts,stagedRows:staged.length,activeLease:!!lease&&lease.expiresAt>Date.now(),leaseExpiresAt:lease?.expiresAt??null,lifecycleMarker:readLifecycleMarker(),activeResumeWindow:resumeWindow?{...resumeWindow}:null,tasks:tasks.map(task=>({symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,status:task.status,historyCursor:task.historyCursor??null,attempt:task.attempt||0,nextRetryAt:task.nextRetryAt||0,lastError:task.lastError||null,result:task.result||null}))};
  }finally{db.close()}
 }
 function suspend(){
  if(stopped||paused)return;
  paused=true;
  const now=Date.now(),marker=readLifecycleMarker()||{};
  // If an earlier resume was interrupted, retain its original start so the
  // next foreground pass cannot lose an older unfilled interval.
  const backgroundAt=Number.isFinite(marker.backgroundAt)?marker.backgroundAt:now;
  writeLifecycleMarker({...marker,backgroundAt,backgroundRecordedAt:now});
  abort?.abort("page-hidden");clearRetry();
 }
 function resume(){
  if(stopped||isHidden())return Promise.resolve(false);
  const marker=readLifecycleMarker(),now=Date.now();
  resumeWindow=marker&&Number.isFinite(marker.backgroundAt)?{backgroundAt:marker.backgroundAt,from:marker.backgroundAt,to:now}:null;
  if(resumeWindow)writeLifecycleMarker({...marker,foregroundAt:now});
  paused=false;
  if(running)return runPromise?.finally(()=>{if(canSchedule())return start("resume")})??Promise.resolve(false);
  return start("resume");
 }
 function destroy(){stopped=true;paused=true;abort?.abort("destroyed");clearRetry()}
 return Object.freeze({start,requestRepair,suspend,resume,destroy,exportDiagnostics,get state(){return Object.freeze({running,paused,stopped,retryPending:!!retryTimer||retryAt>0,retryAt})}});
}
