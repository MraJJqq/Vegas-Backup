import { isValidHistoryBoundaryProof } from "./history-boundary-proof.js?v=v9-history-proof-20261206-1";
import { EMA_PERIODS, calculateVegasEma, emaSourceSignature, advanceEmaValue, seedEmaValue } from "./ema-engine.js?v=v9-local-kline-20261202-3";
import { withKlineSeriesLock } from "./series-coordinator.js";
import { requestGateJSON } from "./gate-request-scheduler.js?v=v9-kline-coordination-20261206-8";
const DB_NAME="vegas-v9-market-cache",DB_VERSION=3,LEGACY_STORE="candles",STORE="candleRows",META_STORE="seriesMeta",EMA_STORE="emaRows",EMA_VERSION=6;
function emaRecordSignature(record){
 let a=2166136261,b=2246822519;
 for(const period of EMA_PERIODS){
  const value=record["e"+period],part=period+":"+(value===null?"null":Number.isFinite(value)?value.toPrecision(15):"invalid")+";";
  for(let i=0;i<part.length;i++){const code=part.charCodeAt(i);a=Math.imul(a^code,16777619);b=Math.imul(b^code,2246822519)}
 }
 return (a>>>0).toString(36)+":"+(b>>>0).toString(36);
}
function hasCurrentEmaPeriods(meta){return Array.isArray(meta?.periods)&&meta.periods.length===EMA_PERIODS.length&&EMA_PERIODS.every((period,index)=>meta.periods[index]===period)}
const TIMEFRAMES=Object.freeze(["1H","2H","4H","8H","D"]);
const MS=Object.freeze({"1H":3600000,"2H":7200000,"4H":14400000,"8H":28800000,"D":86400000});
export const GATE_REQUEST_TIMEOUT_MS=15000;
const PAGE=2000,API="https://api.gateio.ws/api/v4/futures/usdt";
const sourceTimestamp=()=>{const wall=Date.now(),perf=globalThis.performance,high=Number(perf?.timeOrigin)+Number(perf?.now?.());return Number.isFinite(high)&&Math.abs(high-wall)<1000?high:wall+(Number(perf?.now?.())||0)/1e6};
export function twoHourRangeWindows(from,to,pageSize=PAGE){
 const step=3600,bucket=7200,limit=Math.min(PAGE,Math.floor(Number(pageSize)/2)*2);
 if(!Number.isSafeInteger(from)||!Number.isSafeInteger(to)||from<0||to<from||from%bucket!==0)throw new TypeError("Invalid 2H history range");
 if(!Number.isFinite(limit)||limit<2)throw new TypeError("2H history page size must allow a complete hourly pair");
 const end=Math.floor(to/bucket)*bucket+step,windows=[];
 for(let cursor=from;cursor<=end;){
  const windowEnd=Math.min(end,cursor+(limit-1)*step);
  windows.push({from:cursor,to:windowEnd});
  cursor=windowEnd+step;
 }
 return windows;
}
// UTC+8 midnight is 16:00 UTC; align daily candle timestamps to that epoch offset.
const timeframeOffsetSeconds=tf=>tf==="D"?16*3600:0;
export function isValidCandle(row,tf){
 const step=MS[tf]/1000,offset=timeframeOffsetSeconds(tf);
 if(!step||!row||!Number.isSafeInteger(row.t)||row.t<=0||(row.t-offset)%step!==0)return false;
 const {o,h,l,c,v}=row;
 return [o,h,l,c].every(value=>Number.isFinite(value)&&value>0)&&Number.isFinite(v)&&v>=0&&h>=Math.max(o,c)&&l<=Math.min(o,c)&&h>=l;
}
export function findMissingRangeTimestamps(rows,tf,from,to,sampleLimit=10){
 const step=MS[tf]/1000,offset=timeframeOffsetSeconds(tf);
 if(!step||!Number.isSafeInteger(from)||!Number.isSafeInteger(to)||to<from)throw new TypeError("Invalid candle verification range");
 const present=new Set((Array.isArray(rows)?rows:[]).filter(row=>isValidCandle(row,tf)).map(row=>row.t));
 const first=Math.ceil((from-offset)/step)*step+offset;
 let missingCount=0;const samples=[];
 for(let timestamp=first;timestamp<=to;timestamp+=step){
  if(!present.has(timestamp)){missingCount++;if(samples.length<sampleLimit)samples.push(timestamp)}
 }
 return {missingCount,samples};
}
export function findCandleGaps(rows,tf){
 const step=MS[tf]/1000,offset=timeframeOffsetSeconds(tf);if(!step||!Array.isArray(rows))throw new TypeError("Unsupported timeframe or candle rows");
 const gaps=[];for(let i=1;i<rows.length;i++){const previous=rows[i-1].t,current=rows[i].t,delta=current-previous,misaligned=(previous-offset)%step!==0||(current-offset)%step!==0||delta%step!==0;if(delta>step||misaligned)gaps.push({from:previous+step,to:current-step,missingCount:Math.max(0,Math.floor(delta/step)-1),misaligned})}return gaps;
}
// Only report gaps whose boundary touches a newly received candle. This avoids
// rescanning and re-alerting on unrelated historical ranges for every WS tick.
export function findRealtimeCandleGaps(existingRows,incomingRows,tf){
 const incoming=normalize(incomingRows,tf),incomingTimes=new Set(incoming.map(row=>row.t));
 if(!incoming.length)return [];
 const combined=mergeCandleRows(normalize(existingRows,tf),incoming);
 const step=MS[tf]/1000;
 return findCandleGaps(combined,tf).filter(gap=>incomingTimes.has(gap.to+step)||incomingTimes.has(gap.from-step));
}
export function expectedLatestCandleTimestamp(tf,now=Date.now(),graceMs=0){
 const stepMs=MS[tf],offsetMs=timeframeOffsetSeconds(tf)*1000;if(!stepMs)throw new TypeError("Unsupported timeframe");
 const bucket=Math.floor((now-offsetMs)/stepMs)*stepMs+offsetMs,withinBucket=now-bucket;
 return (bucket-stepMs-(withinBucket<Math.min(graceMs,stepMs/10)?stepMs:0))/1000;
}
export function hasLatestCoverage(rows,tf,now=Date.now(),graceMs=120000){
 const stepMs=MS[tf];if(!stepMs||!Array.isArray(rows)||!rows.length)return false;
 if(rows.some(row=>!isValidCandle(row,tf))||findCandleGaps(rows,tf).length)return false;
 return rows[rows.length-1].t>=expectedLatestCandleTimestamp(tf,now,graceMs);
}
export function isHistoryCacheConsistent(meta,rows,tf){
 if(!meta||meta.historyBoundaryReached!==true)return true;
 const valid=normalize(rows,tf),proof=meta.historyBoundaryProof;
 const proofValid=isValidHistoryBoundaryProof(proof,{key:meta.id,timeframe:tf,oldestTimestamp:valid[0]?.t??null,status:meta.historyBoundaryStatus});
 return meta.candleCount===valid.length&&meta.oldestTimestamp===(valid[0]?.t??null)&&meta.newestTimestamp===(valid.at(-1)?.t??null)&&proofValid;
}
export function areCandleSeriesEqual(actualRows,expectedRows,tf){
 const actual=normalize(actualRows,tf),expected=normalize(expectedRows,tf);
 return actual.length===expected.length&&actual.every((row,index)=>{
  const target=expected[index];
  return target&&row.t===target.t&&row.o===target.o&&row.h===target.h&&row.l===target.l&&row.c===target.c&&row.v===target.v;
 });
}
export function historyRetryDelay(attempt){return Math.min(300000,30000*2**Math.min(Math.max(0,Number(attempt)||0),4));}
export function isTwoHourSourceCheckVerified(check){return !!check&&check.hourlyHistoryComplete===true&&Number(check.hourlySourceRows)>0&&Number(check.checkedRows)>0&&check.missingOrExtraPairs===0&&check.ohlcvMismatches===0&&check.volumeVerification==="verified";}
const keyOf=(contract,tf)=>"gate-usdt:"+contract+":"+tf;
export function buildPatrolPlan(instruments=[],activeSymbol="",activeTimeframe="4H"){
 const active=instruments.find(item=>item.symbol===activeSymbol);
 const ordered=active?[active,...instruments.filter(item=>item!==active)]:instruments;
 const periods=[activeTimeframe,...TIMEFRAMES.filter(tf=>tf!==activeTimeframe)];
 return ordered.flatMap(item=>periods.map(tf=>{
  const contract=item.gateContract||String(item.contract||"").replace(/USDT$/,"_USDT");
  return {symbol:item.symbol,contract,timeframe:tf,key:keyOf(contract,tf)};
 }));
}
const normalize=(rows,tf="1H")=>{
 const unique=new Map();
 for(const r of Array.isArray(rows)?rows:[]){
  if(!r)continue;
  const rawVolume=r.v??(Array.isArray(r)?r[1]:undefined);
  if(rawVolume===undefined||!Number.isFinite(Number(rawVolume))||Number(rawVolume)<0)continue;
  const x={t:Number(r.t??r[0]),o:Number(r.o??r[5]??r[1]),h:Number(r.h??r[3]??r[2]),l:Number(r.l??r[4]??r[3]),c:Number(r.c??r[2]??r[4]),v:Number(rawVolume)},wsReceivedAt=Number(r._wsReceivedAt)||0,restRequestedAt=Number(r._restRequestedAt)||0,gateHistoryVerifiedAt=Number(r._gateHistoryVerifiedAt)||0;
  if(wsReceivedAt)x._wsReceivedAt=wsReceivedAt;
  if(restRequestedAt)x._restRequestedAt=restRequestedAt;
  if(gateHistoryVerifiedAt)x._gateHistoryVerifiedAt=gateHistoryVerifiedAt;
  if(isValidCandle(x,tf))unique.set(x.t,x);
 }
 return [...unique.values()].sort((a,b)=>a.t-b.t);
};

export function inspectCandleCacheIntegrity(rawRows=[],legacyRows=[],meta=null,tf="1H",key=null,requireBoundaryProof=false){
 const candidates=[...(Array.isArray(rawRows)?rawRows:[]).map(({id,series,...row})=>row),...(Array.isArray(legacyRows)?legacyRows:[])];
 const byTime=new Map(),issues=[];
 let invalidRows=0,duplicateTimestamps=0,ohlcvConflicts=0,rowKeyMismatches=0;
 for(const row of Array.isArray(rawRows)?rawRows:[])if(key!==null&&(row?.id!==key+"|"+Number(row?.t)||row?.series!==key))rowKeyMismatches++;
 for(const candidate of candidates){
  const normalized=normalize([candidate],tf),row=normalized[0];
  if(!row){invalidRows++;continue}
  const previous=byTime.get(row.t);
  if(previous){
   duplicateTimestamps++;
   if(previous.o!==row.o||previous.h!==row.h||previous.l!==row.l||previous.c!==row.c||previous.v!==row.v)ohlcvConflicts++;
  }else byTime.set(row.t,row);
 }
 const rows=[...byTime.values()].sort((a,b)=>a.t-b.t),gaps=findCandleGaps(rows,tf);
 if(invalidRows)issues.push("invalid-rows");
 if(rowKeyMismatches)issues.push("row-key-mismatch");
 if(duplicateTimestamps)issues.push("duplicate-timestamps");
 if(ohlcvConflicts)issues.push("ohlcv-conflicts");
 if(gaps.length)issues.push("internal-gaps");
 const has=field=>!!meta&&Object.prototype.hasOwnProperty.call(meta,field);
 const countMismatch=has("candleCount")&&meta.candleCount!==rows.length;
 const oldest=rows[0]?.t??null,newest=rows.at(-1)?.t??null;
 const boundsMismatch=(has("oldestTimestamp")&&meta.oldestTimestamp!==oldest)||(has("newestTimestamp")&&meta.newestTimestamp!==newest);
 const missingMetadata=rows.length>0&&(!meta||!["candleCount","oldestTimestamp","newestTimestamp"].every(has));
 const boundaryMismatch=meta?.historyBoundaryReached===true&&requireBoundaryProof&&(!meta.historyBoundaryProof||!isHistoryCacheConsistent(meta,rows,tf));
 if(countMismatch)issues.push("metadata-count-mismatch");
 if(boundsMismatch)issues.push("metadata-bounds-mismatch");
 if(missingMetadata)issues.push("metadata-missing");
 if(boundaryMismatch)issues.push("history-boundary-proof-mismatch");
 return {rows,issues,invalidRows,duplicateTimestamps,ohlcvConflicts,rowKeyMismatches,gapCount:gaps.length,countMismatch,boundsMismatch,missingMetadata,boundaryMismatch,mismatch:issues.length>0};
}

const candleSourceTime=row=>Math.max(Number(row?._wsReceivedAt)||0,Number(row?._restRequestedAt)||0);
const candleSourcePriority=row=>Number(row?._restRequestedAt)>0?2:Number(row?._wsReceivedAt)>0?1:0;
const candleAuthorityTime=row=>Math.max(candleSourceTime(row),Number(row?._gateHistoryVerifiedAt)||0);
export const candleSourceWins=(candidate,current)=>{
 const candidateAuthority=candleAuthorityTime(candidate),currentAuthority=candleAuthorityTime(current);
 if(candidateAuthority!==currentAuthority)return candidateAuthority>currentAuthority;
 const candidateVerified=Number(candidate?._gateHistoryVerifiedAt)||0,currentVerified=Number(current?._gateHistoryVerifiedAt)||0;
 if(candidateVerified!==currentVerified)return candidateVerified>currentVerified;
 return candleSourcePriority(candidate)>=candleSourcePriority(current);
};
export function fingerprintCandleRows(rows){
 let a=2166136261,b=2246822519;
 for(const row of rows){for(const value of [row.t,row.o,row.h,row.l,row.c,row.v]){const part=String(value);for(let i=0;i<part.length;i++){const code=part.charCodeAt(i);a=Math.imul(a^code,16777619);b=Math.imul(b^code,2246822519)}a=Math.imul(a^124,16777619);b=Math.imul(b^124,2246822519)}}
 return rows.length+":"+ (a>>>0).toString(36)+":"+(b>>>0).toString(36);
}
export const mergeCandleRows=(...groups)=>{const m=new Map();for(const g of groups)for(const c of g||[]){const old=m.get(c.t);if(!old||candleSourceWins(c,old))m.set(c.t,c)}return [...m.values()].sort((a,b)=>a.t-b.t)};
const merge=mergeCandleRows;
export function isHistorySnapshotVerified(meta,rows,tf,now=Date.now()){
 const valid=normalize(rows,tf);
 return meta?.cacheMode==="indexeddb"&&meta.historyBoundaryReached===true&&meta.historyComplete===true&&meta.latestGapStatus==="clear"&&
  meta.candleCount===valid.length&&meta.oldestTimestamp===(valid[0]?.t??null)&&meta.newestTimestamp===(valid.at(-1)?.t??null)&&
  valid.length>0&&findCandleGaps(valid,tf).length===0&&hasLatestCoverage(valid,tf,now);
}

// Local EMA eligibility is intentionally independent of exchange-history boundary proof.
// It requires a durable, continuous, current local series with enough closed candles.
export function isEmaLocalSourceReady(snapshot,rows,tf,now=Date.now()){
 const valid=normalize(rows,tf),oldestTimestamp=valid[0]?.t??null;
 const closedCount=valid.reduce((count,row)=>count+(isClosedCandle(row,tf,now)?1:0),0);
 return !!snapshot&&snapshot.cacheMode==="indexeddb"&&valid.length===rows.length&&valid.length>0&&
  closedCount>=Math.min(...EMA_PERIODS)&&snapshot.candleCount===valid.length&&
  snapshot.oldestTimestamp===oldestTimestamp&&snapshot.newestTimestamp===(valid.at(-1)?.t??null)&&
  findCandleGaps(valid,tf).length===0&&hasLatestCoverage(valid,tf,now);
}
function isEmaCacheReadSourceReady(rows,tf){
 const valid=normalize(rows,tf),closedCount=valid.reduce((count,row)=>count+(isClosedCandle(row,tf)?1:0),0);
 return valid.length===rows.length&&valid.length>0&&closedCount>=Math.min(...EMA_PERIODS)&&
  findCandleGaps(valid,tf).length===0;
}
// Local source readiness is checked once by isEmaLocalSourceReady. This helper
// validates only the exchange-history boundary proof; it does not rescan candle rows.
function isEmaHistoryReady(snapshot,tf){
 return !!snapshot&&snapshot.cacheMode==="indexeddb"&&snapshot.historyBoundaryReached===true&&
  snapshot.historyComplete===true&&snapshot.latestGapStatus==="clear"&&
  isValidHistoryBoundaryProof(snapshot.historyBoundaryProof,{key:snapshot.id,timeframe:tf,oldestTimestamp:snapshot.oldestTimestamp,status:snapshot.historyBoundaryStatus});
}
export function getEmaReadiness(snapshot,rows,tf,now=Date.now()){
 if(!isEmaLocalSourceReady(snapshot,rows,tf,now))return "unavailable";
 return isEmaHistoryReady(snapshot,tf)?"verified":"provisional";
}
export function mergePendingWriteRows(previous,next){return {rows:merge(previous?.rows,next.rows),done:previous?previous.done===true&&next.done===true:next.done===true,status:next.status||previous?.status||"ok",error:next.error??previous?.error??null}};
export function aggregate2H(rows,now=Date.now()){
 const groups=new Map();
 for(const candle of normalize(rows,"1H")){
  const start=Math.floor(candle.t/7200)*7200;
  if(!groups.has(start))groups.set(start,[]);
  groups.get(start).push(candle);
 }
 const currentHour=Math.floor(now/3600000)*3600,out=[];
 for(const [start,items] of groups){
  items.sort((a,b)=>a.t-b.t);
  const first=items[0],second=items[1];
  if(items.length===2&&first.t===start&&second.t===start+3600&&start+7200<=currentHour){
   const wsReceivedAt=Math.max(Number(first._wsReceivedAt)||0,Number(second._wsReceivedAt)||0),restRequestedAt=Math.max(Number(first._restRequestedAt)||0,Number(second._restRequestedAt)||0);out.push({t:start,o:first.o,h:Math.max(first.h,second.h),l:Math.min(first.l,second.l),c:second.c,v:first.v+second.v,...(wsReceivedAt?{_wsReceivedAt:wsReceivedAt}:{}),...(restRequestedAt?{_restRequestedAt:restRequestedAt}:{})});
  }
 }
 return out;
}
export function aggregate2HLive(rows,now=Date.now()){
 const currentHour=Math.floor(now/3600000)*3600,start=Math.floor(currentHour/7200)*7200;
 const items=normalize(rows,"1H").filter(row=>row.t>=start&&row.t<=currentHour&&row.t<start+7200);
 // A provisional 2H candle must begin with the even-hour 1H candle.
 // Never relabel an odd-hour candle as the 2H opening candle.
 if(!items.length||items[0].t!==start)return [];
 // Once the odd UTC+8 hour has begun, do not expose a stale first-hour-only aggregate.
 if(currentHour>=start+3600&&(items.length<2||items[1].t!==start+3600))return [];
 if(items.length>1&&items[1].t!==start+3600)return [];
 const wsReceivedAt=Math.max(...items.map(row=>Number(row._wsReceivedAt)||0)),restRequestedAt=Math.max(...items.map(row=>Number(row._restRequestedAt)||0));return [{t:start,o:items[0].o,h:Math.max(...items.map(row=>row.h)),l:Math.min(...items.map(row=>row.l)),c:items[items.length-1].c,v:items.reduce((sum,row)=>sum+row.v,0),...(wsReceivedAt?{_wsReceivedAt:wsReceivedAt}:{}),...(restRequestedAt?{_restRequestedAt:restRequestedAt}:{})}];
}
function openDB(){return new Promise((resolve,reject)=>{if(!("indexedDB"in window))return reject(new Error("IndexedDB unavailable; durable K-line cache cannot start"));const q=indexedDB.open(DB_NAME,DB_VERSION);q.onupgradeneeded=()=>{const db=q.result;if(!db.objectStoreNames.contains(STORE)){const rows=db.createObjectStore(STORE,{keyPath:"id"});rows.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains(META_STORE))db.createObjectStore(META_STORE,{keyPath:"id"});if(!db.objectStoreNames.contains(EMA_STORE)){const ema=db.createObjectStore(EMA_STORE,{keyPath:"id"});ema.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains(LEGACY_STORE))db.createObjectStore(LEGACY_STORE,{keyPath:"id"})};q.onsuccess=()=>{const db=q.result;db.onversionchange=()=>db.close();resolve(db);setTimeout(()=>{try{const tx=db.transaction([STORE,META_STORE,EMA_STORE,LEGACY_STORE],"readwrite"),prefix="gate-usdt:TSM_USDT:";for(const name of [STORE,EMA_STORE,LEGACY_STORE,META_STORE]){const store=tx.objectStore(name),req=store.openCursor();req.onsuccess=()=>{const cursor=req.result;if(!cursor)return;const value=cursor.value||{},id=String(value.id??cursor.key??""),series=String(value.series??"");if(id.startsWith(prefix)||series===prefix.slice(0,-1)||series.startsWith(prefix)||id.startsWith("ema|"+prefix)||id.startsWith("emaRepair|"+prefix)||id.startsWith("repairTask|"+prefix)||(name===META_STORE&&id.startsWith("repairTask|")))cursor.delete();cursor.continue()}}}catch(_){}},0)};q.onerror=()=>reject(q.error||new Error("IndexedDB open failed"));q.onblocked=()=>reject(new Error("IndexedDB upgrade blocked"))})}
function isClosedCandle(row,tf,now=Date.now()){return !!row&&row.t<=expectedLatestCandleTimestamp(tf,now)}
export function closedEmaSourceSignature(rows,tf){return emaSourceSignature(rows.filter(row=>isClosedCandle(row,tf)))}
function sameEmaSourceRows(actualRows,expectedRows,tf,now=Date.now()){
 const actual=normalize(actualRows,tf),expected=normalize(expectedRows,tf);
 if(actual.length!==expected.length)return false;
 return actual.every((row,index)=>{
  const other=expected[index];
  if(!other||row.t!==other.t)return false;
  if(isClosedCandle(row,tf,now)||isClosedCandle(other,tf,now))
   return row.o===other.o&&row.h===other.h&&row.l===other.l&&row.c===other.c&&row.v===other.v;
  // The latest open candle may change without changing the closed-candle EMA source.
  return true;
 });
}
 // EMA depends only on closed-candle closes. An in-progress candle may change
 // OHLCV repeatedly without invalidating the durable EMA series.
 export function isEmaCacheMetadataCompatible(meta,rows,tf){
  const valid=normalize(rows,tf),latest=valid.at(-1);
  if(!meta||!valid.length||meta.candleCount!==valid.length||
     meta.oldestTimestamp!==valid[0].t||meta.newestTimestamp!==latest.t||
     meta.closedSourceSignature!==closedEmaSourceSignature(valid,tf))return false;
  if(isClosedCandle(latest,tf))
   return meta.newestClose===latest.c&&sameCandleSnapshot(meta.newestCandleSnapshot,latest);
  return true;
 }
export function emaCandlesForRender(rows,displayRows,hasLiveAggregate){return hasLiveAggregate?rows:displayRows}
function candleSnapshot(row){return row?{t:row.t,o:row.o,h:row.h,l:row.l,c:row.c,v:row.v}:null}
function sameCandleSnapshot(a,b){return !!a&&!!b&&a.t===b.t&&a.o===b.o&&a.h===b.h&&a.l===b.l&&a.c===b.c&&a.v===b.v}
export function calculateEmaRows(rows,tf,now=Date.now()){
 const source=Array.isArray(rows)?rows:[],closedCount=source.reduce((count,row)=>count+(isClosedCandle(row,tf,now)?1:0),0),closed=source.slice(0,closedCount),calculated=calculateVegasEma(closed);
 return new Map(EMA_PERIODS.map(period=>{
  const values=new Float64Array(source.length);values.fill(NaN);
  const series=calculated.get(period);
  for(let i=0;i<closedCount;i++)values[i]=series[i];
  const carried=closedCount?series[closedCount-1]:NaN;
  for(let i=closedCount;i<source.length;i++)values[i]=carried;
  return [period,values];
 }));
}
async function ensureEmaSeries(key,rows,db,snapshot=null){
 if(!Array.isArray(rows)||!rows.length||!db)return false;
 const tf=key.slice(key.lastIndexOf(":")+1);
 const cached=await readEmaSeries(key,rows,db,true);if(cached)return cached;
 if(!isEmaLocalSourceReady(snapshot,rows,tf))return false;
 return new Promise((resolve,reject)=>{
  let tx;try{tx=db.transaction([EMA_STORE,META_STORE],"readwrite")}catch(error){reject(error);return}
  const store=tx.objectStore(EMA_STORE),metaStore=tx.objectStore(META_STORE),rowsByTime=new Map(rows.map(row=>[row.t,row]));
  let cursorDone=false,finished=false,result=null;
  const fail=error=>{if(finished)return;finished=true;try{tx.abort()}catch(_){}reject(error||new Error("EMA cache transaction failed"))};
  const cursorReq=store.index("series").openCursor(IDBKeyRange.only(key));
  cursorReq.onsuccess=()=>{
   const cursor=cursorReq.result;
   if(cursor){const row=cursor.value,source=rowsByTime.get(row.t);if(!source||row.id!==key+"|"+row.t||row.series!==key||row.sourceClose!==source.c)cursor.delete();cursor.continue();return}
   if(cursorDone||finished)return;
   cursorDone=true;
   const values=calculateEmaRows(rows,tf),periods=EMA_PERIODS;result=Object.fromEntries(periods.map(period=>[String(period),[]]));
   for(let i=0;i<rows.length;i++){
    const record={id:key+"|"+rows[i].t,series:key,t:rows[i].t,sourceClose:rows[i].c};
    for(const period of periods){const value=values.get(period)[i],valid=Number.isFinite(value)?value:null;record["e"+period]=valid;result[String(period)].push(valid)}
    record.valueSignature=emaRecordSignature(record);
    store.put(record);
   }
   metaStore.put({id:"ema|"+key,version:EMA_VERSION,valid:true,candleCount:rows.length,oldestTimestamp:rows[0].t,newestTimestamp:rows[rows.length-1].t,newestClose:rows[rows.length-1].c,newestCandleSnapshot:candleSnapshot(rows[rows.length-1]),sourceSignature:emaSourceSignature(rows),closedSourceSignature:closedEmaSourceSignature(rows,tf),historyBoundaryStatus:snapshot.historyBoundaryStatus,historyBoundaryProof:snapshot.historyBoundaryProof,periods,updatedAt:Date.now()});
  };
  cursorReq.onerror=()=>fail(tx.error);
  tx.oncomplete=()=>{if(!finished){finished=true;resolve(result||false)}};
  tx.onerror=tx.onabort=()=>fail(tx.error);
 });
}
async function readEmaSeries(key,rows,db,verifyCalculation=false){
 if(!Array.isArray(rows)||!rows.length||!db)return null;
 const tf=key.slice(key.lastIndexOf(":")+1);
 return new Promise(resolve=>{
  let tx,meta=null,records=null,ready=0,finished=false;
  const done=()=>{
   if(finished||ready!==2)return;
   finished=true;
   // A complete, self-consistent EMA cache is displayable without an exchange-boundary
   // proof. Boundary proof remains mandatory for generating/rebuilding EMA from history.
   if(!isEmaCacheReadSourceReady(rows,tf)) {resolve(null);return}
   if(!meta||meta.version!==EMA_VERSION||meta.valid!==true||!hasCurrentEmaPeriods(meta)||meta.candleCount!==rows.length||
      meta.oldestTimestamp!==rows[0].t||meta.newestTimestamp!==rows[rows.length-1].t||
      !isEmaCacheMetadataCompatible(meta,rows,tf)||!Array.isArray(records)||records.length!==rows.length){resolve(null);return}
   records.sort((a,b)=>a.t-b.t);
   const periods=EMA_PERIODS,values=Object.fromEntries(periods.map(period=>[String(period),[]]));
   for(let i=0;i<rows.length;i++){
    const record=records[i],candle=rows[i];
    if(record?.id!==key+"|"+candle.t||record?.series!==key||record?.t!==candle.t||
       (isClosedCandle(candle,tf)&&record?.sourceClose!==candle.c)||record?.valueSignature!==emaRecordSignature(record)){resolve(null);return}
    for(const period of periods){
     const value=record["e"+period],closedIndex=isClosedCandle(candle,tf)?i:i-1,shouldExist=closedIndex>=period-1;
     if(shouldExist?!(Number.isFinite(value)&&value>0):value!==null){resolve(null);return}
     values[String(period)].push(shouldExist?value:null);
    }
   }
   if(verifyCalculation){
    const independentlyCalculated=calculateEmaRows(rows,tf);
    for(const period of periods){const expected=independentlyCalculated.get(period),actual=values[String(period)];for(let i=0;i<rows.length;i++){const target=expected?.[i],value=actual[i];if(!Number.isFinite(target)?value!==null:(!Number.isFinite(value)||Math.abs(value-target)>Math.max(1e-10,Math.abs(target)*1e-10))){resolve(null);return}}}
   }
   setHotEma(key,rows,values,meta.sourceSignature);
   resolve(values);
  };
  try{tx=db.transaction([EMA_STORE,META_STORE],"readonly")}catch(_){resolve(null);return}
  const store=tx.objectStore(EMA_STORE),metaStore=tx.objectStore(META_STORE),metaReq=metaStore.get("ema|"+key),rowsReq=store.index("series").getAll(key);
  metaReq.onsuccess=()=>{meta=metaReq.result||null;ready++;done()};
  rowsReq.onsuccess=()=>{records=rowsReq.result||[];ready++;done()};
  metaReq.onerror=rowsReq.onerror=()=>{if(!finished){finished=true;resolve(null)}};
  tx.onabort=tx.onerror=()=>{if(!finished){finished=true;resolve(null)}};
 });
}
const EMA_DISPLAY_HOT_CACHE=new Map();
function getHotEma(key,rows){const entry=EMA_DISPLAY_HOT_CACHE.get(key);if(!entry||entry.rows!==rows){EMA_DISPLAY_HOT_CACHE.delete(key);return null}EMA_DISPLAY_HOT_CACHE.delete(key);EMA_DISPLAY_HOT_CACHE.set(key,entry);return entry.values}
function setHotEma(key,rows,values,signature){if(!Array.isArray(rows)||typeof signature!=="string"||!signature){EMA_DISPLAY_HOT_CACHE.delete(key);return}EMA_DISPLAY_HOT_CACHE.delete(key);EMA_DISPLAY_HOT_CACHE.set(key,{signature,rows,values});while(EMA_DISPLAY_HOT_CACHE.size>8)EMA_DISPLAY_HOT_CACHE.delete(EMA_DISPLAY_HOT_CACHE.keys().next().value)}
async function readEmaDisplayCacheForSelection(key,{getDB,getHotSeries}){
 const hotSeries=getHotSeries(key),hotRows=Array.isArray(hotSeries?.candles)?hotSeries.candles:null;
 const hotValues=hotRows?.length?getHotEma(key,hotRows):null;
 if(hotValues)return {rows:hotRows,values:hotValues,source:"memory"};
 const db=await getDB();if(!db)return null;
 const tf=key.slice(key.lastIndexOf(":")+1);
 return new Promise(resolve=>{
  let tx,rows=hotRows,meta=null,records=null,ready=0,finished=false;
  const done=()=>{
   if(finished||ready!==(hotRows?2:3))return;
   finished=true;
   if(!rows?.length||!meta||meta.version!==EMA_VERSION||meta.valid!==true||!hasCurrentEmaPeriods(meta)||
      meta.candleCount!==rows.length||meta.oldestTimestamp!==rows[0].t||meta.newestTimestamp!==rows[rows.length-1].t||
      !isEmaCacheMetadataCompatible(meta,rows,tf)||!Array.isArray(records)||records.length!==rows.length)return resolve(null);
   records.sort((a,b)=>a.t-b.t);
   const values=Object.fromEntries(EMA_PERIODS.map(period=>[String(period),[]]));
   for(let i=0;i<rows.length;i++){
    const candle=rows[i],record=records[i];
    if(record?.id!==key+"|"+candle.t||record?.series!==key||record?.t!==candle.t||
       (isClosedCandle(candle,tf)&&record?.sourceClose!==candle.c)||record?.valueSignature!==emaRecordSignature(record))return resolve(null);
    for(const period of EMA_PERIODS){
     const value=record["e"+period],closedIndex=isClosedCandle(candle,tf)?i:i-1,shouldExist=closedIndex>=period-1;
     if(shouldExist?!(Number.isFinite(value)&&value>0):value!==null)return resolve(null);
     values[String(period)].push(shouldExist?value:null);
    }
   }
   setHotEma(key,rows,values,emaSourceSignature(rows));
   resolve({rows,values,source:"indexeddb"});
  };
  try{tx=db.transaction(hotRows?[EMA_STORE,META_STORE]:[STORE,EMA_STORE,META_STORE],"readonly")}catch(_){resolve(null);return}
  const metaReq=tx.objectStore(META_STORE).get("ema|"+key),emaReq=tx.objectStore(EMA_STORE).index("series").getAll(key);
  const rowsReq=hotRows?null:tx.objectStore(STORE).index("series").getAll(key);
  metaReq.onsuccess=()=>{meta=metaReq.result||null;ready++;done()};
  emaReq.onsuccess=()=>{records=emaReq.result||[];ready++;done()};
  if(rowsReq)rowsReq.onsuccess=()=>{rows=merge(normalize(rowsReq.result.map(({id,series,...row})=>row),tf));ready++;done()};
  metaReq.onerror=emaReq.onerror=()=>{if(!finished){finished=true;resolve(null)}};
  if(rowsReq)rowsReq.onerror=()=>{if(!finished){finished=true;resolve(null)}};
  tx.onabort=tx.onerror=()=>{if(!finished){finished=true;resolve(null)}};
 });
}
async function readEmaDisplayCache(key,rows,db){
 if(!Array.isArray(rows)||!rows.length||!db)return null;
 const hot=getHotEma(key,rows);if(hot)return hot;
 const tf=key.slice(key.lastIndexOf(":")+1);
 return new Promise(resolve=>{
  let tx,meta=null,records=null,ready=0,finished=false;
  const done=()=>{
   if(finished||ready!==2)return;
   finished=true;
   if(!meta||meta.version!==EMA_VERSION||meta.valid!==true||!hasCurrentEmaPeriods(meta)||
      meta.candleCount!==rows.length||meta.oldestTimestamp!==rows[0].t||meta.newestTimestamp!==rows[rows.length-1].t||
      !isEmaCacheMetadataCompatible(meta,rows,tf)||!Array.isArray(records)||records.length!==rows.length)return resolve(null);
   records.sort((a,b)=>a.t-b.t);
   const values=Object.fromEntries(EMA_PERIODS.map(period=>[String(period),[]]));
   for(let i=0;i<rows.length;i++){
    const candle=rows[i],record=records[i];
    if(record?.id!==key+"|"+candle.t||record?.series!==key||record?.t!==candle.t||
       (isClosedCandle(candle,tf)&&record?.sourceClose!==candle.c)||record?.valueSignature!==emaRecordSignature(record))return resolve(null);
    for(const period of EMA_PERIODS){
     const value=record["e"+period],closedIndex=isClosedCandle(candle,tf)?i:i-1,shouldExist=closedIndex>=period-1;
     if(shouldExist?!(Number.isFinite(value)&&value>0):value!==null)return resolve(null);
     values[String(period)].push(shouldExist?value:null);
    }
   }
   setHotEma(key,rows,values);
   resolve(values);
  };
  try{tx=db.transaction([EMA_STORE,META_STORE],"readonly")}catch(_){resolve(null);return}
  const metaReq=tx.objectStore(META_STORE).get("ema|"+key),rowsReq=tx.objectStore(EMA_STORE).index("series").getAll(key);
  metaReq.onsuccess=()=>{meta=metaReq.result||null;ready++;done()};
  rowsReq.onsuccess=()=>{records=rowsReq.result||[];ready++;done()};
  metaReq.onerror=rowsReq.onerror=()=>{if(!finished){finished=true;resolve(null)}};
  tx.onabort=tx.onerror=()=>{if(!finished){finished=true;resolve(null)}};
 });
}
async function loadOrRebuildEmaSeries(key,rows,snapshot,db,cachedValues=null,cacheWasRead=false){
 let values=cacheWasRead?cachedValues:await readEmaSeries(key,rows,db);
 const tf=key.slice(key.lastIndexOf(":")+1);
 if(values||!db||!isEmaLocalSourceReady(snapshot,rows,tf))return values;
 const rebuilt=await ensureEmaSeries(key,rows,db,snapshot);
 if(!rebuilt)return null;
 return readEmaSeries(key,rows,db,true);
}
async function updateLatestEma(key,rows,db,snapshot=null){
 if(!Array.isArray(rows)||!rows.length||!db)return false;
 return new Promise((resolve,reject)=>{
  let tx;try{tx=db.transaction([EMA_STORE,META_STORE],"readwrite")}catch(error){reject(error);return}
  const store=tx.objectStore(EMA_STORE),metaStore=tx.objectStore(META_STORE),metaReq=metaStore.get("ema|"+key);
  let meta=null,ready=false,finished=false,needsFull=false;
  const fail=error=>{if(finished)return;finished=true;try{tx.abort()}catch(_){}reject(error||new Error("EMA latest cache transaction failed"))};
  const full=()=>{needsFull=true;try{tx.abort()}catch(_){}};
  metaReq.onsuccess=()=>{
   meta=metaReq.result||null;ready=true;
   if(!meta||meta.version!==EMA_VERSION||meta.valid!==true||!hasCurrentEmaPeriods(meta)||!meta.candleCount){full();return}
   // A changed earliest candle changes the EMA seed; rebuild the complete series.
   if(meta.oldestTimestamp!==rows[0].t){full();return}
   const sourceSignature=emaSourceSignature(rows),last=rows[rows.length-1],same=meta.newestTimestamp===last.t,tf=key.slice(key.lastIndexOf(":")+1);
   const closedSignature=closedEmaSourceSignature(rows,tf),snapshotValid=sameCandleSnapshot(meta.newestCandleSnapshot,last);
   if(meta.sourceSignature===sourceSignature&&meta.closedSourceSignature===closedSignature&&meta.candleCount===rows.length&&snapshotValid){finished=true;resolve(true);return}
   if(!isClosedCandle(last,tf)){
    const priorRows=meta.newestCandleSnapshot?[...rows.slice(0,-1),meta.newestCandleSnapshot]:null;
    const priorSignature=priorRows?emaSourceSignature(priorRows):"";
    if(meta.candleCount!==rows.length||!same||!meta.newestCandleSnapshot||meta.newestCandleSnapshot.t!==last.t||
       meta.closedSourceSignature!==closedSignature||meta.sourceSignature!==priorSignature){full();return}
    const latestReq=store.get(key+"|"+last.t);
    latestReq.onsuccess=()=>{
     const existing=latestReq.result;
     if(!existing||existing.id!==key+"|"+last.t||existing.series!==key||existing.t!==last.t){full();return}
     store.put({...existing,sourceClose:last.c});
     metaStore.put({...meta,id:"ema|"+key,newestClose:last.c,newestCandleSnapshot:candleSnapshot(last),sourceSignature,closedSourceSignature:closedSignature,updatedAt:Date.now()});
    };
    latestReq.onerror=()=>fail(tx.error);
    return;
   }
   if(rows.length!==meta.candleCount+1||same||!sameCandleSnapshot(meta.newestCandleSnapshot,rows[rows.length-2])||
      meta.sourceSignature!==emaSourceSignature(rows.slice(0,-1))||meta.closedSourceSignature!==emaSourceSignature(rows.slice(0,-1))){full();return}
   const previousTime=rows[rows.length-2]?.t,previousReq=previousTime?store.get(key+"|"+previousTime):null;
   const apply=record=>{
    const previous=rows[rows.length-2];
    const validRecord=record&&record.id===key+"|"+previousTime&&record.series===key&&record.t===previousTime&&record.sourceClose===previous.c;
    if(!validRecord){full();return}
    const periods=EMA_PERIODS,output={id:key+"|"+last.t,series:key,t:last.t,sourceClose:last.c};
    for(const period of periods){
     let value=null;
     if(rows.length>=period){
      if(rows.length===period){value=seedEmaValue(rows,period)}
      else{const prior=record["e"+period];if(!Number.isFinite(prior)||prior<=0){full();return}value=advanceEmaValue(last.c,prior,period)}
     }else if(record["e"+period]!==null){full();return}
     output["e"+period]=Number.isFinite(value)?value:null;
    }
    output.valueSignature=emaRecordSignature(output);
    store.put(output);metaStore.put({...meta,id:"ema|"+key,valid:true,candleCount:rows.length,newestTimestamp:last.t,newestClose:last.c,newestCandleSnapshot:candleSnapshot(last),sourceSignature,closedSourceSignature:closedSignature,updatedAt:Date.now()});
   };
   if(previousReq){previousReq.onsuccess=()=>apply(previousReq.result);previousReq.onerror=()=>fail(tx.error)}else full();
  };
  metaReq.onerror=()=>fail(tx.error);
  tx.oncomplete=()=>{if(!finished){finished=true;resolve(true)}};
  tx.onabort=()=>{if(needsFull&&!finished){finished=true;void ensureEmaSeries(key,rows,db,snapshot).then(()=>resolve(true),reject)}else if(!finished)fail(tx.error)};
  tx.onerror=()=>{if(!needsFull)fail(tx.error)};
 });
}
export function createGateKlineController({frame,instruments=[],onState=()=>{},isHidden=()=>document.hidden,requestTimeoutMs=GATE_REQUEST_TIMEOUT_MS}={}){
 let dbp=null,dbRetryAt=0,cacheRetryTimer=0;
 const memoryCache=new Map(),memoryCacheIncomplete=new Set(),cacheMaintenancePending=new Set(),bySymbol=new Map(instruments.map(x=>[x.symbol,x]));
 const realtimeGapAlerts=new Set();let resyncPromise=null;
 const hotSeriesCache=new Map(),HOT_SERIES_LIMIT=8;
 function getHotSeries(key){const value=hotSeriesCache.get(key);if(!value)return null;hotSeriesCache.delete(key);hotSeriesCache.set(key,value);return value}
 function setHotSeries(key,value){hotSeriesCache.delete(key);hotSeriesCache.set(key,value);while(hotSeriesCache.size>HOT_SERIES_LIMIT)hotSeriesCache.delete(hotSeriesCache.keys().next().value)}
 const hotCacheChannel=typeof BroadcastChannel!=="undefined"?new BroadcastChannel("vegas-v9-kline-cache-v1"):null;
 if(hotCacheChannel)hotCacheChannel.onmessage=event=>{const key=event.data?.key;if(typeof key==="string"){hotSeriesCache.delete(key);EMA_DISPLAY_HOT_CACHE.delete(key)}};
 function broadcastHotCacheInvalidation(key){try{hotCacheChannel?.postMessage({key})}catch(_){}}
 async function getDB(){
  if(dbp)return dbp;
  if(Date.now()<dbRetryAt)return null;
  dbp=openDB().catch(error=>{dbRetryAt=Date.now()+15000;dbp=null;onState({status:"cache-unavailable",mode:"memory-fallback",retryInMs:15000,error:String(error?.message||error)});return null;});
  return dbp;
 }
 function markDBUnavailable(error){
  dbRetryAt=Date.now()+15000;const pending=dbp;dbp=null;
  if(pending)void pending.then(db=>db?.close()).catch(()=>{});
  if(!stopped&&!cacheRetryTimer)cacheRetryTimer=setTimeout(()=>{cacheRetryTimer=0;if(stopped)return;void flushPendingWrites();void restoreEmaRepairTasks().then(()=>scheduleEmaRepair()).catch(error=>onState({status:"ema-repair-task-recovery-failed",error:String(error?.message||error)}))},15000);
  onState({status:"cache-unavailable",mode:"memory-fallback",retryInMs:15000,error:String(error?.message||error)});
 }
 async function updateEmaCache(key,rows,full=false){
  return withKlineSeriesLock(key,async()=>{
   if(!Array.isArray(rows)||!rows.length)return {status:"failed",updated:false,deferred:false,reason:"empty-source"};
   let snapshot=null;
   try{
    const db=await getDB();
    if(!db)throw new Error("IndexedDB unavailable; EMA cannot be persisted");
    const tf=key.slice(key.lastIndexOf(":")+1);snapshot=await read(key);const sourceRows=normalize(snapshot.candles||[],tf);
    if(snapshot.cacheMode!=="indexeddb"||!sourceRows.length)throw new Error("EMA rebuild requires the current persisted IndexedDB K-line series");
    const localSourceReady=isEmaLocalSourceReady(snapshot,sourceRows,tf);
    const readiness=localSourceReady?(isEmaHistoryReady(snapshot,tf)?"verified":"provisional"):"unavailable";
    if(!localSourceReady){
     onState({status:"ema-deferred-local-source-incomplete",key,readiness,historyBoundaryReached:snapshot.historyBoundaryReached===true,candleCount:sourceRows.length});
     return {status:"deferred",updated:false,deferred:true,reason:"local-source-not-ready",readiness,snapshot};
    }
    const result=full?await ensureEmaSeries(key,sourceRows,db,snapshot):await updateLatestEma(key,sourceRows,db,snapshot);
    if(result===false)throw new Error("EMA cache update was not persisted");
    // Routine subscription updates trust the atomic incremental write. Full-series
    // verification is reserved for explicit rebuilds and targeted repair.
    const verified=full?await readEmaSeries(key,sourceRows,db):null;
    if(full&&!verified)throw new Error("EMA full-series rebuild verification failed");
    EMA_DISPLAY_HOT_CACHE.delete(key);
    onState({status:"ema-cache-updated",key,readiness,candleCount:sourceRows.length,historyBoundaryReached:snapshot.historyBoundaryReached===true});
    return {status:"updated",updated:true,deferred:false,readiness,values:verified,snapshot};   }catch(error){
    markDBUnavailable(error);
    onState({status:"ema-cache-write-failed",key,error:String(error?.message||error),repairRequired:true});
    void queueEmaRepair(key,error);
    return {status:"failed",updated:false,deferred:false,error:String(error?.message||error),snapshot};
   }
  });
 }
 async function persistEmaRepairTask(key,task){
  const db=await getDB();if(!db)return false;
  return new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([META_STORE],"readwrite")}catch(error){reject(error);return}
   tx.objectStore(META_STORE).put({id:"emaRepair|"+key,key,status:"pending",attempt:task.attempt,nextRetryAt:task.nextRetryAt,error:task.error,updatedAt:Date.now()});
   tx.oncomplete=()=>resolve(true);tx.onerror=tx.onabort=()=>reject(tx.error||new Error("EMA repair task persistence failed"));
  });
 }
 async function queueEmaRepair(key,error){
  const previous=emaRepairTasks.get(key),attempt=(previous?.attempt||0)+1,nextRetryAt=Date.now()+historyRetryDelay(attempt),task={attempt,nextRetryAt,error:String(error?.message||error||"EMA cache verification failed")};
  emaRepairTasks.set(key,task);
  try{await persistEmaRepairTask(key,task)}catch(persistError){onState({status:"ema-repair-task-persist-failed",key,error:String(persistError?.message||persistError)})}
  scheduleEmaRepair();
 }
 function scheduleEmaRepair(){
  if(stopped||paused||isHidden()||!emaRepairTasks.size)return;
  const due=Math.min(...[...emaRepairTasks.values()].map(task=>task.nextRetryAt||Date.now()));
  if(emaRepairTimer&&emaRepairTimerDue<=due)return;
  if(emaRepairTimer)clearTimeout(emaRepairTimer);
  emaRepairTimerDue=due;
  emaRepairTimer=setTimeout(()=>{emaRepairTimer=0;emaRepairTimerDue=0;void runEmaRepairQueue()},Math.max(0,due-Date.now()));
 }
 async function restoreEmaRepairTasks(){
  if(emaRepairTasksLoaded)return;
  if(emaRepairRestorePromise)return emaRepairRestorePromise;
  emaRepairRestorePromise=(async()=>{
   const db=await getDB();if(!db)return;
   const tasks=await new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([META_STORE],"readonly")}catch(error){reject(error);return}const req=tx.objectStore(META_STORE).getAll();req.onsuccess=()=>resolve(req.result||[]);req.onerror=()=>reject(req.error||tx.error||new Error("EMA repair task recovery failed"));tx.onerror=tx.onabort=()=>reject(tx.error||new Error("EMA repair task recovery transaction failed"))});
   for(const task of tasks){if(!String(task?.id||"").startsWith("emaRepair|")||!task.key)continue;emaRepairTasks.set(task.key,{attempt:Math.max(0,Number(task.attempt)||0),nextRetryAt:Math.max(Date.now(),Number(task.nextRetryAt)||Date.now()),error:String(task.error||"EMA repair pending")})}
   emaRepairTasksLoaded=true;scheduleEmaRepair();
  })().finally(()=>{emaRepairRestorePromise=null});
  return emaRepairRestorePromise;
 }
 async function clearEmaRepairTask(key){
  const db=await getDB();if(!db)return false;
  return new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([META_STORE],"readwrite")}catch(error){reject(error);return}tx.objectStore(META_STORE).delete("emaRepair|"+key);tx.oncomplete=()=>resolve(true);tx.onerror=tx.onabort=()=>reject(tx.error||new Error("EMA repair task cleanup failed"))});
 }
 async function runEmaRepairQueue(){
  if(stopped||paused||isHidden())return;
  for(const [key,task] of [...emaRepairTasks]){
   if(!canWork())break;
   if((task.nextRetryAt||0)>Date.now())continue;
   const attempt=task.attempt;
   try{
    const snapshot=await read(key),tf=key.slice(key.lastIndexOf(":")+1),rows=normalize(snapshot.candles||[],tf);
    if(snapshot.cacheMode!=="indexeddb"||!rows.length)throw new Error("EMA repair has no persisted IndexedDB K-line source rows");
    const emaResult=await updateEmaCache(key,rows,true);if(emaResult.status==="failed")throw new Error("EMA full rebuild returned false");if(emaResult.deferred){task.nextRetryAt=Date.now()+300000;emaRepairTasks.set(key,task);await persistEmaRepairTask(key,task);continue}
    const current=await read(key),currentRows=normalize(current.candles||[],tf);
    if(!emaResult.values)throw new Error("EMA full rebuild failed independent verification");
    await clearEmaRepairTask(key);emaRepairTasks.delete(key);
    onState({status:"ema-repair-completed",key,candleCount:currentRows.length,attempt,verified:true});
   }catch(error){
    const current=emaRepairTasks.get(key);
    if(current?.attempt===attempt)await queueEmaRepair(key,error);
   }
  }
  scheduleEmaRepair();
 }
 let symbol="",contract="",timeframe="4H",candles=[],twoHourHourly=[],complete=false,stopped=false,selection=0,writeTimer=0,loadedKey="";
 const pendingWrites=new Map(),requestControllers=new Set(),dailyRefreshJobs=new Map(),dailyRefreshAt=new Map(),dailyRefreshRetryTimers=new Map(),dailyRefreshRetryAttempts=new Map(),dailyRefreshFailures=new Set(),emaRepairTasks=new Map();
 const PENDING_WRITE_JOURNAL_KEY="vegas-v9-pending-kline-writes-v1",durablePendingWrites=new Map();
 let pendingJournalWarning=false;
 function persistPendingWriteJournal(){
  try{
   if(typeof localStorage==="undefined")throw new Error("localStorage unavailable");
   if(!durablePendingWrites.size){localStorage.removeItem(PENDING_WRITE_JOURNAL_KEY);pendingJournalWarning=false;return true}
   const entries=[...durablePendingWrites.entries()];
   localStorage.setItem(PENDING_WRITE_JOURNAL_KEY,JSON.stringify({version:1,savedAt:Date.now(),entries}));
   pendingJournalWarning=false;return true;
  }catch(error){
   if(!pendingJournalWarning){pendingJournalWarning=true;onState({status:"pending-kline-journal-write-failed",durable:false,error:String(error?.message||error)})}
   return false;
  }
 }
 function restorePendingWriteJournal(){
  try{
   if(typeof localStorage==="undefined")return;
   const raw=localStorage.getItem(PENDING_WRITE_JOURNAL_KEY);if(!raw)return;
   const journal=JSON.parse(raw);
   if(journal?.version!==1||!Array.isArray(journal.entries))throw new Error("Unsupported pending K-line journal format");
   for(const entry of journal.entries){
    if(!Array.isArray(entry)||entry.length!==2)continue;
    const [key,value]=entry,tf=String(key).slice(String(key).lastIndexOf(":")+1);
    if(typeof key!=="string"||!key.startsWith("gate-usdt:")||!TIMEFRAMES.includes(tf)||!Array.isArray(value?.rows))continue;
    const rows=normalize(value.rows,tf);if(!rows.length)continue;
    const task={rows,done:value.done===true,status:String(value.status||"recovered-pending-write"),error:value.error==null?null:String(value.error)};
    durablePendingWrites.set(key,task);pendingWrites.set(key,mergePendingWriteRows(pendingWrites.get(key),task));
   }
   if(pendingWrites.size)onState({status:"pending-kline-journal-restored",seriesCount:pendingWrites.size,savedAt:Number(journal.savedAt)||null});
  }catch(error){onState({status:"pending-kline-journal-restore-failed",durable:false,error:String(error?.message||error)})}
 }
 function rememberPendingWrite(key,task){
  durablePendingWrites.set(key,mergePendingWriteRows(durablePendingWrites.get(key),task));
  persistPendingWriteJournal();
 }
 let emaRepairTimer=0,emaRepairTimerDue=0,emaRepairRestorePromise=null,emaRepairTasksLoaded=false;
 restorePendingWriteJournal();
 if(pendingWrites.size&&!writeTimer)writeTimer=setTimeout(()=>{void flushPendingWrites()},100);
 let paused=false;
 const canWork=()=>!stopped&&!paused&&!isHidden();
 function trimMemoryCache(){
  while(memoryCache.size>8){let victim=null,oldest=Infinity;for(const [key,value] of memoryCache){if((value.updatedAt||0)<oldest){oldest=value.updatedAt||0;victim=key}}if(victim===null)break;memoryCache.delete(victim);memoryCacheIncomplete.add(victim)}
 }
 function putMemory(key,previous,rows,done,status,error){
  const data=merge(previous.candles,rows),invalidateHistory=status==="history-verification-failed"||status==="cache-integrity-mismatch",boundary=!invalidateHistory&&!memoryCacheIncomplete.has(key)&&(done===true||previous.historyBoundaryReached===true),gap=(status==="latest-verified")?"clear":(["latest-data-updated","history-gap-pending","history-verification-failed","cache-integrity-mismatch","failed","paused"].includes(status)?"pending":(previous.latestGapStatus||"pending"));
  memoryCache.set(key,{id:key,source:"Gate USDT perpetual",updatedAt:Date.now(),schemaVersion:3,historyComplete:boundary&&gap==="clear",historyBoundaryReached:boundary,historyBoundaryStatus:boundary?("gate-api-empty-page-confirmed"):"not-yet-confirmed",latestGapStatus:gap,requestStatus:status,lastError:error??previous.lastError??null,candleCount:data.length,oldestTimestamp:data[0]?.t??null,newestTimestamp:data.at(-1)?.t??null,candles:data,cacheMode:"memory"});
  trimMemoryCache();
  hotSeriesCache.delete(key);EMA_DISPLAY_HOT_CACHE.delete(key);broadcastHotCacheInvalidation(key);
 }
 async function read(key){
  const hot=getHotSeries(key);if(hot)return hot;
  const db=await getDB();
  if(!db)return memoryCache.get(key)||{candles:[],historyBoundaryReached:false,latestGapStatus:"pending",cacheMode:"memory"};
  return new Promise((resolve,reject)=>{
   let tx;
   try{tx=db.transaction([LEGACY_STORE,STORE,META_STORE],"readonly")}catch(error){reject(error);return}
   const legacyStore=tx.objectStore(LEGACY_STORE),rowsStore=tx.objectStore(STORE),metaStore=tx.objectStore(META_STORE);
   const legacyReq=legacyStore.get(key),rowsReq=rowsStore.index("series").getAll(key),metaReq=metaStore.get(key);
   let legacy=null,rawRows=[],meta=null,ready=0,result=null;
   const finish=()=>{
    if(++ready!==3)return;
    const tf=key.slice(key.lastIndexOf(":")+1),legacyRows=Array.isArray(legacy?.candles)?legacy.candles:[],{candles:discardedLegacyArray,...legacyMeta}=legacy||{},baseMeta={...legacyMeta,...(meta||{})};
    // Normalize only what is required to paint the cached series. Deep integrity
    // inspection and repair run asynchronously after this read returns.
    const persistedRows=merge(normalize(rawRows.map(({id,series,...row})=>row),tf),normalize(legacyRows,tf)),volatile=memoryCache.get(key);
    const savedMeta={...baseMeta,id:key,schemaVersion:3,cacheMode:"indexeddb"};
    const metadataMismatch=rawRows.length>0&&(!meta||meta.candleCount!==persistedRows.length||meta.oldestTimestamp!==(persistedRows[0]?.t??null)||meta.newestTimestamp!==(persistedRows.at(-1)?.t??null));
    const cacheMaintenancePending=!!legacy||rawRows.length!==persistedRows.length||metadataMismatch||(!meta?.cacheIntegrityStatus&&meta?.structureVerified!==true&&rawRows.length>0);
    result={...savedMeta,meta:savedMeta,rawRows:rawRows.slice(),candles:merge(persistedRows,normalize(volatile?.candles||[],tf)),historyBoundaryReached:savedMeta.historyBoundaryReached===true,latestGapStatus:savedMeta.latestGapStatus||"pending",latestVerified:savedMeta.latestGapStatus==="clear"&&savedMeta.requestStatus==="latest-verified",cacheMode:"indexeddb",integrityMismatch:false,integrityIssues:[],cacheMaintenancePending};
    setHotSeries(key,result);
   };
   legacyReq.onsuccess=()=>{legacy=legacyReq.result||null;finish()};
   rowsReq.onsuccess=()=>{rawRows=rowsReq.result||[];finish()};
   metaReq.onsuccess=()=>{meta=metaReq.result||null;finish()};
   legacyReq.onerror=rowsReq.onerror=metaReq.onerror=()=>{try{tx.abort()}catch(_){}};
   tx.oncomplete=()=>{
    resolve(result||{candles:[],historyBoundaryReached:false,latestGapStatus:"pending",cacheMode:"indexeddb"});
    if(result?.cacheMaintenancePending)scheduleCacheMaintenance(key);
   };
   tx.onerror=tx.onabort=()=>reject(tx.error||new Error("IndexedDB cache read failed"));
  }).catch(error=>{
   const fallback=memoryCache.get(key);
   markDBUnavailable(error);
   onState({status:"cache-read-failed",key,mode:"memory-fallback",error:String(error?.message||error)});
   return fallback||{candles:[],historyBoundaryReached:false,latestGapStatus:"pending",cacheMode:"memory",lastError:String(error?.message||error)};
  });
 }
 function scheduleCacheMaintenance(key){
  if(cacheMaintenancePending.has(key))return;
  cacheMaintenancePending.add(key);
  setTimeout(()=>{void withKlineSeriesLock(key,async()=>{
   const db=await getDB();if(!db)return false;
   let maintenanceIntegrityMismatch=false,maintenanceIntegrityIssues=[];
   await new Promise((resolve,reject)=>{
    let tx;try{tx=db.transaction([LEGACY_STORE,STORE,META_STORE],"readwrite")}catch(error){reject(error);return}
    const legacyStore=tx.objectStore(LEGACY_STORE),rowsStore=tx.objectStore(STORE),metaStore=tx.objectStore(META_STORE);
    const legacyReq=legacyStore.get(key),rowsReq=rowsStore.index("series").getAll(key),metaReq=metaStore.get(key);
    let legacy=null,rawRows=[],meta=null,ready=0,finished=false;
    const fail=error=>{if(finished)return;finished=true;try{tx.abort()}catch(_){}reject(error||tx.error||new Error("Background cache maintenance failed"))};
    const finish=()=>{
     if(++ready!==3||finished)return;
     const tf=key.slice(key.lastIndexOf(":")+1),legacyRows=Array.isArray(legacy?.candles)?legacy.candles:[],{candles:discardedLegacyArray,...legacyMeta}=legacy||{},baseMeta={...legacyMeta,...(meta||{})};
     const integrity=inspectCandleCacheIntegrity(rawRows,legacyRows,baseMeta,tf,key,true);
     maintenanceIntegrityMismatch=integrity.mismatch;maintenanceIntegrityIssues=integrity.issues;
     let pending=0,applied=false;
     const save=()=>{
      if(pending||applied||finished)return;
      applied=true;
      const savedMeta={...baseMeta,id:key,schemaVersion:3,cacheMode:"indexeddb",updatedAt:Date.now(),candleCount:integrity.rows.length,oldestTimestamp:integrity.rows[0]?.t??null,newestTimestamp:integrity.rows.at(-1)?.t??null};
      const unresolvedIssues=integrity.issues.filter(issue=>issue==="internal-gaps"||issue==="ohlcv-conflicts");
      if(unresolvedIssues.length){
       Object.assign(savedMeta,{historyComplete:false,historyBoundaryReached:false,historyBoundaryStatus:"cache-integrity-mismatch",historyBoundaryProof:null,latestGapStatus:"pending",requestStatus:"cache-integrity-mismatch",cacheIntegrityStatus:"mismatch",structureVerified:false,cacheIntegrityIssues:unresolvedIssues,cacheIntegrityCheckedAt:Date.now()});
       memoryCache.delete(key);memoryCacheIncomplete.add(key);
      }else if(integrity.rows.length){
       if(integrity.mismatch)Object.assign(savedMeta,{historyComplete:false,historyBoundaryReached:false,historyBoundaryStatus:"not-yet-confirmed",historyBoundaryProof:null,latestGapStatus:"pending",requestStatus:"cache-maintenance-reconciled"});
       Object.assign(savedMeta,{cacheIntegrityStatus:"verified",structureVerified:true,cacheIntegrityIssues:[],cacheIntegrityCheckedAt:Date.now()});
      }else Object.assign(savedMeta,{cacheIntegrityStatus:"empty",structureVerified:false,cacheIntegrityIssues:[],cacheIntegrityCheckedAt:Date.now()});
      metaStore.put(savedMeta);
      if(legacy)legacyStore.delete(key);
     };
     for(const row of rawRows)if(!isValidCandle(row,tf)||row.id!==key+"|"+Number(row.t)||row.series!==key)rowsStore.delete(row.id);
     for(const row of normalize(legacyRows,tf)){
      pending++;
      const req=rowsStore.get(key+"|"+row.t);
      req.onsuccess=()=>{if(!req.result)rowsStore.put({id:key+"|"+row.t,series:key,...row});pending--;save()};
      req.onerror=()=>fail(req.error);
     }
     save();
    };
    legacyReq.onsuccess=()=>{legacy=legacyReq.result||null;finish()};
    rowsReq.onsuccess=()=>{rawRows=rowsReq.result||[];finish()};
    metaReq.onsuccess=()=>{meta=metaReq.result||null;finish()};
    legacyReq.onerror=rowsReq.onerror=metaReq.onerror=()=>fail(tx.error);
    tx.oncomplete=()=>resolve(true);
    tx.onerror=tx.onabort=()=>fail(tx.error||new Error("Background cache maintenance transaction failed"));
   });
   hotSeriesCache.delete(key);EMA_DISPLAY_HOT_CACHE.delete(key);broadcastHotCacheInvalidation(key);
   onState({status:"cache-maintenance-completed",key,integrityMismatch:maintenanceIntegrityMismatch});
   if(maintenanceIntegrityMismatch)onState({status:"cache-integrity-mismatch",key,issues:maintenanceIntegrityIssues,repairRequired:true,source:"background-cache-maintenance"});
   return true;
  }).catch(error=>onState({status:"cache-maintenance-failed",key,error:String(error?.message||error)})).finally(()=>cacheMaintenancePending.delete(key))},0);
 }
 async function writeUnlocked(key,rows,done,status="ok",error=null){
  const tf=key.slice(key.lastIndexOf(":")+1),volatile=memoryCache.get(key);rows=merge(normalize(volatile?.candles||[],tf),normalize(rows,tf));if(memoryCacheIncomplete.has(key))done=false;
  const db=await getDB();if(!db){putMemory(key,volatile||{},rows,done,status,error);if(!cacheRetryTimer)cacheRetryTimer=setTimeout(()=>{cacheRetryTimer=0;void flushPendingWrites();void restoreEmaRepairTasks().then(()=>scheduleEmaRepair()).catch(error=>onState({status:"ema-repair-task-recovery-failed",error:String(error?.message||error)}))},15000);onState({status:"cache-write-failed",key,mode:"memory-fallback",error:"IndexedDB unavailable; kept latest rows in memory"});return false}
  try{await new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([LEGACY_STORE,STORE,META_STORE],"readwrite")}catch(e){reject(e);return}
   const legacyStore=tx.objectStore(LEGACY_STORE),rowsStore=tx.objectStore(STORE),metaStore=tx.objectStore(META_STORE),legacyReq=legacyStore.get(key),metaReq=metaStore.get(key);let lr=false,mr=false,failed=false,applied=false;
   const fail=e=>{if(failed)return;failed=true;try{tx.abort()}catch(_){}reject(e||new Error("IndexedDB cache write failed"))};
   const apply=()=>{if(!lr||!mr||failed||applied)return;applied=true;const previous=metaReq.result||legacyReq.result||{},legacy=legacyReq.result;
    if(legacy){for(const row of legacy.candles||[])rowsStore.put({id:key+"|"+row.t,series:key,...row});legacyStore.delete(key)}
    let pending=rows.length,metadataStarted=false;
    const finishRows=()=>{if(pending||metadataStarted||failed)return;metadataStarted=true;
     const idx=rowsStore.index("series"),cr=idx.count(key),fr=idx.openCursor(IDBKeyRange.only(key),"next"),rr=idx.openCursor(IDBKeyRange.only(key),"prev");let count,first,last,cd=false,fd=false,rd=false;
     const save=()=>{if(!cd||!fd||!rd)return;const invalidateHistory=status==="history-verification-failed"||status==="cache-integrity-mismatch",priorProof=previous.historyBoundaryProof,proofWindows=priorProof?.probeWindows,sameBoundary=previous.historyBoundaryReached===true&&isValidHistoryBoundaryProof(priorProof,{key,timeframe:tf,oldestTimestamp:first?.value?.t??null,status:previous.historyBoundaryStatus})&&previous.oldestTimestamp===(first?.value?.t??null),boundary=!invalidateHistory&&sameBoundary,proof=boundary&&sameBoundary?previous.historyBoundaryProof:null,gap=status==="latest-verified"?"clear":(["latest-data-updated","history-gap-pending","failed","paused"].includes(status)?"pending":(previous.latestGapStatus||"pending"));metaStore.put({id:key,source:"Gate USDT perpetual",updatedAt:Date.now(),schemaVersion:3,historyComplete:boundary&&gap==="clear",historyBoundaryReached:boundary,historyBoundaryStatus:boundary?previous.historyBoundaryStatus:"not-yet-confirmed",historyBoundaryProof:proof,latestGapStatus:gap,requestStatus:status,lastError:error??(status==="failed"?previous.lastError:null),candleCount:count,oldestTimestamp:first?.value?.t??null,newestTimestamp:last?.value?.t??null,cacheMode:"indexeddb",cacheIntegrityStatus:"pending",structureVerified:false,cacheIntegrityIssues:[],cacheIntegrityCheckedAt:null})};
     cr.onsuccess=()=>{count=cr.result;cd=true;save()};fr.onsuccess=()=>{first=fr.result;fd=true;save()};rr.onsuccess=()=>{last=rr.result;rd=true;save()};cr.onerror=fr.onerror=rr.onerror=()=>fail(new Error("IndexedDB cache index update failed"));
    };
    if(!pending)finishRows();
    for(const row of rows){const id=key+"|"+row.t,req=rowsStore.get(id);req.onsuccess=()=>{const old=req.result,wins=!old||candleSourceWins(row,old);if(!old||(wins&&(old.o!==row.o||old.h!==row.h||old.l!==row.l||old.c!==row.c||old.v!==row.v)))rowsStore.put({id,series:key,...row});pending--;finishRows()};req.onerror=()=>fail(req.error||tx.error)}
   };
   legacyReq.onsuccess=()=>{lr=true;apply()};metaReq.onsuccess=()=>{mr=true;apply()};legacyReq.onerror=metaReq.onerror=()=>fail(tx.error);tx.oncomplete=()=>{memoryCache.delete(key);memoryCacheIncomplete.delete(key);EMA_DISPLAY_HOT_CACHE.delete(key);const hot=getHotSeries(key);if(hot){const updatedRows=merge(hot.candles||[],rows);setHotSeries(key,{...hot,candles:updatedRows,candleCount:updatedRows.length,oldestTimestamp:updatedRows[0]?.t??null,newestTimestamp:updatedRows.at(-1)?.t??null,updatedAt:Date.now()});}broadcastHotCacheInvalidation(key);resolve()};tx.onerror=tx.onabort=()=>fail(tx.error||new Error("IndexedDB write transaction failed"))
  })}catch(error){putMemory(key,memoryCache.get(key)||{},rows,done,status,String(error?.message||error));markDBUnavailable(error);onState({status:"cache-write-failed",key,mode:"memory-fallback",error:String(error?.message||error)});return false}
  return true;
 }
 async function write(key,rows,done,status="ok",error=null){
  const persisted=await withKlineSeriesLock(key,()=>writeUnlocked(key,rows,done,status,error));
  if(persisted!==true){
   const task={rows:rows.slice(),done,status,error};pendingWrites.set(key,mergePendingWriteRows(pendingWrites.get(key),task));rememberPendingWrite(key,task);
   if(!stopped&&!cacheRetryTimer)cacheRetryTimer=setTimeout(()=>{cacheRetryTimer=0;if(stopped)return;void flushPendingWrites()},15000);
  }
  return persisted;
 }
 function scheduleWrite(key,rows,done,status="ok",error=null){const task={rows:rows.slice(),done,status,error};pendingWrites.set(key,mergePendingWriteRows(pendingWrites.get(key),task));rememberPendingWrite(key,task);if(!writeTimer)writeTimer=setTimeout(()=>{writeTimer=0;void flushPendingWrites()},100)}
 let flushPromise=null;
 async function flushPendingWrites(){
  if(flushPromise)return flushPromise;
  const run=(async()=>{
  if(writeTimer){clearTimeout(writeTimer);writeTimer=0}
  const jobs=[...pendingWrites.entries()];pendingWrites.clear();
  const failedKeys=[];
  await Promise.all(jobs.map(async([key,p])=>{
   try{
    const persisted=await write(key,p.rows,p.done,p.status,p.error);
    if(persisted!==true)throw new Error("K-line cache write is still pending persistence");
    const journalTask=durablePendingWrites.get(key);
    if(journalTask&&JSON.stringify(journalTask)===JSON.stringify(p)){durablePendingWrites.delete(key);persistPendingWriteJournal();}
    const emaResult=await updateEmaCache(key,p.rows),snapshot=emaResult.snapshot||await read(key);
    if(emaResult.status==="failed")throw new Error("EMA persistence failed after K-line write");
    let emaValues=emaResult.values||null;
    if(isActive(contract,timeframe)&&key===keyOf(contract,timeframe)&&canWork()){
     if(emaResult.updated&&!emaValues){const db=await getDB();emaValues=db?await readEmaSeries(key,snapshot.candles,db):null;if(!emaValues)throw new Error("Active EMA display read failed after incremental update")}
     candles=merge(snapshot.candles||[]);loadedKey=key;complete=isHistorySnapshotVerified(snapshot,candles,timeframe);
     render(candles,selection,timeframe,emaValues||null,emaResult.deferred);
    }
    if(key.startsWith("gate-usdt:")&&key.endsWith(":1H")&&canWork()){
     const sourceContract=key.slice(10,-3),hourlyRows=normalize(snapshot.candles,"1H");
     const closedPairs=aggregate2H(hourlyRows.slice(-8)),twoKey=keyOf(sourceContract,"2H");
     const twoSnapshot=await read(twoKey),byTime=new Map((twoSnapshot.candles||[]).map(row=>[row.t,row]));
     const changed=closedPairs.filter(row=>{const old=byTime.get(row.t);return !old||old.o!==row.o||old.h!==row.h||old.l!==row.l||old.c!==row.c||old.v!==row.v});
     if(changed.length){const twoPersisted=await write(twoKey,changed,twoSnapshot.historyBoundaryReached===true,"websocket-hourly-aggregation");if(twoPersisted!==true)throw new Error("2H K-line persistence is pending; EMA update must wait");}
     if(contract===sourceContract&&timeframe==="2H")twoHourHourly=merge(twoHourHourly,hourlyRows).slice(-12);
     if(changed.length||contract===sourceContract&&timeframe==="2H"){
      let persistedTwo=twoSnapshot,twoEma=null;
      if(changed.length){
       const twoResult=await updateEmaCache(twoKey,changed);
       persistedTwo=twoResult.snapshot||await read(twoKey);
       if(twoResult.status==="failed")throw new Error("2H EMA persistence failed after global 1H subscription update");
       twoEma=twoResult.values||null;
       if(twoResult.updated&&contract===sourceContract&&timeframe==="2H"&&!twoEma){const twoDB=await getDB();twoEma=twoDB?await readEmaSeries(twoKey,persistedTwo.candles,twoDB):null}
      }else if(contract===sourceContract&&timeframe==="2H"){
       const twoDB=await getDB();
       twoEma=twoDB?await readEmaSeries(twoKey,persistedTwo.candles,twoDB):null;
      }
      if(contract===sourceContract&&timeframe==="2H"){
       candles=merge(persistedTwo.candles||[]);loadedKey=twoKey;
       complete=isHistorySnapshotVerified(persistedTwo,candles,"2H");
       render(candles,selection,"2H",twoEma||null);
      }
     }

     const latestTwoSnapshot=await read(twoKey),twoHourGaps=findRealtimeCandleGaps(latestTwoSnapshot?.candles||[],changed,"2H");
     if(twoHourGaps.length){if(!realtimeGapAlerts.has(twoKey)){realtimeGapAlerts.add(twoKey);onState({status:"cache-integrity-mismatch",key:twoKey,contract:sourceContract,timeframe:"2H",gapCount:twoHourGaps.length,gaps:twoHourGaps.slice(0,5),source:"realtime-2h-aggregation-history-check"});}}else realtimeGapAlerts.delete(twoKey);
    }
    const seriesTimeframe=key.slice(key.lastIndexOf(":")+1);
    if(["1H","4H","8H"].includes(seriesTimeframe)&&/websocket|realtime/i.test(String(p.status||""))){
     const recentGaps=findRealtimeCandleGaps(snapshot.candles,p.rows,seriesTimeframe);
     if(recentGaps.length){if(!realtimeGapAlerts.has(key)){realtimeGapAlerts.add(key);onState({status:"cache-integrity-mismatch",key,timeframe:seriesTimeframe,gapCount:recentGaps.length,gaps:recentGaps.slice(0,5),source:"realtime-continuity-check"});}}else realtimeGapAlerts.delete(key);
    }
    onState({status:"realtime-write-verified",key,candleCount:snapshot.candles.length,
     emaVerified:emaResult.updated,emaDeferred:emaResult.deferred,renderedFromIndexedDB:true});
   }catch(error){
    const message=String(error?.message||error);
    failedKeys.push(key);
    onState({status:"realtime-write-verification-failed",key,error:message,repairRequired:true});
    pendingWrites.set(key,mergePendingWriteRows(pendingWrites.get(key),p));
    rememberPendingWrite(key,p);
    if(!stopped&&!cacheRetryTimer)cacheRetryTimer=setTimeout(()=>{cacheRetryTimer=0;if(stopped)return;void flushPendingWrites()},15000);
    if(/IndexedDB|database|transaction/i.test(message))markDBUnavailable(error);
   }
  }));
  return {ok:failedKeys.length===0,failedKeys};
  })();
  flushPromise=run.finally(()=>{flushPromise=null;if(!stopped&&pendingWrites.size&&!writeTimer&&!cacheRetryTimer)writeTimer=setTimeout(()=>{writeTimer=0;void flushPendingWrites()},100)});
  return flushPromise;
 }
 async function request(url,tf,priority="history",seriesKey=null){
  if(!canWork())throw new Error("History request paused");
  const controller=new AbortController();requestControllers.add(controller);
  try{
   const {rows:body,requestedAt}=await requestGateJSON(url,{signal:controller.signal,priority,seriesKey,timeoutMs:requestTimeoutMs,shouldContinue:canWork});
   const rows=normalize(body,tf).map(row=>({...row,_restRequestedAt:requestedAt}));
   if(body.length&&!rows.length)throw new Error("Gate returned no valid candlesticks");
   return rows;
  }finally{requestControllers.delete(controller)}
 }
 async function fetchNativeDaily(c){
  const url=API+"/candlesticks?contract="+encodeURIComponent(c)+"&interval=1d&limit=3&timezone=utc8";
  return request(url,"D","latest",keyOf(c,"D"));
 }
 function isActive(c,tf){return !stopped&&c===contract&&tf===timeframe}
 function retainActiveRows(c,tf,rows){
  const key=keyOf(c,tf);if(!isActive(c,tf)||loadedKey!==key)return merge(rows);
  const existing=merge(candles),incoming=merge(rows),byTime=new Map(existing.map(row=>[row.t,row])),latestTime=existing.at(-1)?.t;
  for(const row of incoming){const prior=byTime.get(row.t);if(!prior||row.t===latestTime&&candleSourceWins(row,prior))byTime.set(row.t,row)}
  return [...byTime.values()].sort((a,b)=>a.t-b.t);
 }
 function render(rows,token=selection,tf=timeframe,emaValues=null,deferEma=false,preserveViewport=true){if(stopped||token!==selection||tf!==timeframe)return false;void deferEma;const w=frame?.contentWindow;if(!w)return false;const sourceRows=normalize(rows,tf),live=tf==="2H"?aggregate2HLive(twoHourHourly):[],displayRows=normalize(live.length?merge(sourceRows.filter(row=>row.t!==live[0].t),live):sourceRows,tf),emaRows=emaCandlesForRender(sourceRows,displayRows,live.length>0),hasEma=!!emaValues&&typeof emaValues==="object"&&!Array.isArray(emaValues);if(hasEma){w.setCandles?.(displayRows,{preserveViewport});w.setVegasEmaCandles?.(emaRows,emaValues,false)}else{w.setVegasEmaCandles?.([],{ },false);w.setCandles?.(displayRows,{preserveViewport});w.setVegasEmaCandles?.(emaRows,null,false)}w.setHistoryStatus?.(symbol,displayRows.length,complete,complete?"ready":"loading","",tf);return true}
 function current(token=selection){return !stopped&&token===selection}
 function scheduleDailyRefreshRetry(nextContract){
  const key=keyOf(nextContract,"D");dailyRefreshFailures.add(key);
  if(!canWork()||dailyRefreshRetryTimers.has(key))return;
  const attempt=(dailyRefreshRetryAttempts.get(key)||0)+1;dailyRefreshRetryAttempts.set(key,attempt);
  const delay=Math.min(300000,15000*2**Math.min(attempt-1,4));
  const timer=setTimeout(()=>{dailyRefreshRetryTimers.delete(key);if(!canWork())return;void refreshNativeDaily(nextContract).catch(error=>onState({contract:nextContract,timeframe:"D",status:"daily-native-refresh-failed",retryScheduled:true,error:String(error?.message||error)}))},delay);
  dailyRefreshRetryTimers.set(key,timer);
  onState({contract:nextContract,timeframe:"D",status:"daily-native-retry-scheduled",retryInMs:delay,attempt});
 }
 async function refreshNativeDaily(nextContract){
  const key=keyOf(nextContract,"D"),last=dailyRefreshAt.get(key)||0;
  if(Date.now()-last<60000)return true;
  if(dailyRefreshJobs.has(key))return dailyRefreshJobs.get(key);
  const job=(async()=>{
   const fresh=await fetchNativeDaily(nextContract);
   if(!fresh.length)throw new Error("Gate native UTC+8 daily candle request returned empty");
   if(!canWork()){dailyRefreshFailures.add(key);return false;}
   const persisted=await write(key,fresh,false,"daily-native-rest-update");
   if(persisted!==true)throw new Error("Daily K-line cache persistence is pending");
   const emaResult=await updateEmaCache(key,fresh),snapshot=emaResult.snapshot||await read(key),rows=normalize(snapshot.candles||[],"D");
   const dailyGaps=findCandleGaps(rows,"D");
   if(dailyGaps.length){if(!realtimeGapAlerts.has(key)){realtimeGapAlerts.add(key);onState({status:"cache-integrity-mismatch",key,contract:nextContract,timeframe:"D",gapCount:dailyGaps.length,gaps:dailyGaps.slice(0,5),source:"daily-native-refresh-history-check"});}}else realtimeGapAlerts.delete(key);
   if(emaResult.status==="failed")throw new Error("Daily EMA cache update failed after native REST refresh");
   if(contract===nextContract&&timeframe==="D"&&canWork()){
    candles=rows;loadedKey=key;
    complete=isHistorySnapshotVerified(snapshot,rows,"D");
    let emaValues=emaResult.values||null;
    if(emaResult.updated&&!emaValues){const db=await getDB();emaValues=db?await readEmaSeries(key,rows,db):null}
    render(candles,selection,"D",emaValues||null,emaResult.deferred);
   }
   dailyRefreshAt.set(key,Date.now());dailyRefreshFailures.delete(key);dailyRefreshRetryAttempts.delete(key);
   const retryTimer=dailyRefreshRetryTimers.get(key);if(retryTimer){clearTimeout(retryTimer);dailyRefreshRetryTimers.delete(key)}
   onState({contract:nextContract,timeframe:"D",count:rows.length,status:"daily-native-rest-updated",emaVerified:emaResult.updated,emaDeferred:emaResult.deferred});
   return true;
  })().catch(error=>{scheduleDailyRefreshRetry(nextContract);throw error}).finally(()=>dailyRefreshJobs.delete(key));
  dailyRefreshJobs.set(key,job);return job;
 }
 async function resyncLatest(){
  if(resyncPromise)return resyncPromise;
  if(!canWork())return false;
  const run=(async()=>{
  const native=[["1H","1h"],["4H","4h"],["8H","8h"]],jobs=[],series=[];
  for(const item of instruments){
   const nextContract=item.gateContract||String(item.contract||"").replace(/USDT$/,"_USDT");
   if(!nextContract)continue;
   for(const [tf,interval] of native){
    const key=keyOf(nextContract,tf),url=API+"/candlesticks?contract="+encodeURIComponent(nextContract)+"&interval="+interval+"&limit=3";
    series.push({contract:nextContract,timeframe:tf,key});
    jobs.push((async()=>{const rows=await request(url,tf,"latest",key);if(!rows.length)throw new Error("Reconnect calibration returned no valid candles");scheduleWrite(key,rows,false,"websocket-reconnect-latest-calibration");return true;})().catch(error=>{onState({contract:nextContract,timeframe:tf,key,status:"websocket-resync-failed",error:String(error?.message||error)});return false}));
   }
   const dailyKey=keyOf(nextContract,"D");series.push({contract:nextContract,timeframe:"D",key:dailyKey});
   const twoHourKey=keyOf(nextContract,"2H");series.push({contract:nextContract,timeframe:"2H",key:twoHourKey});
   jobs.push(refreshNativeDaily(nextContract).then(Boolean).catch(error=>{onState({contract:nextContract,timeframe:"D",key:dailyKey,status:"websocket-resync-failed",error:String(error?.message||error)});return false}));
  }
  const outcomes=await Promise.all(jobs);
  let writeResult=await flushPendingWrites();
  for(let attempt=0;attempt<5&&pendingWrites.size>0&&writeResult?.ok!==false;attempt++)writeResult=await flushPendingWrites();
  let gapSeries=0;
  for(const item of series){
   if(!canWork())return false;
   const snapshot=await read(item.key),rows=merge(snapshot?.candles||[]);
   const gaps=findCandleGaps(rows,item.timeframe),latestCoverage=hasLatestCoverage(rows,item.timeframe);
   if(gaps.length||!latestCoverage){gapSeries++;if(!realtimeGapAlerts.has(item.key)){realtimeGapAlerts.add(item.key);onState({status:"cache-integrity-mismatch",key:item.key,contract:item.contract,timeframe:item.timeframe,gapCount:gaps.length,gaps:gaps.slice(0,5),latestCoverageMissing:!latestCoverage,source:"websocket-reconnect-history-check"});}}else realtimeGapAlerts.delete(item.key);
  }
  const pendingWriteCount=pendingWrites.size;
  const failed=outcomes.filter(value=>value!==true).length+(writeResult?.ok===false?writeResult.failedKeys.length:0)+(pendingWriteCount>0?pendingWriteCount:0);
  const ok=failed===0&&gapSeries===0;
  onState({status:ok?"websocket-resync-latest-completed":"websocket-resync-latest-incomplete",seriesCount:series.length,failedSeries:failed,gapSeries,pendingWriteCount,persisted:writeResult?.ok===true&&pendingWriteCount===0});
  return ok;
  })();
  resyncPromise=run.finally(()=>{resyncPromise=null});
  return resyncPromise;
 }
 async function ingestRealtime(nextContract,tf,rawRows){
  if(stopped||!canWork()||!nextContract||!["1H","4H","8H","D"].includes(tf))return false;
  // Gate WS exposes a native 1d feed without a timezone selector. Use its updates
  // as a realtime trigger, then fetch the native UTC+8 daily candle via REST;
  // never relabel a UTC0 daily OHLCV bar as a UTC+8 candle.
  if(tf==="D"){
   void refreshNativeDaily(nextContract).catch(error=>onState({contract:nextContract,timeframe:"D",key:keyOf(nextContract,"D"),status:"daily-native-refresh-failed",error:String(error?.message||error)}));
   return true;
  }
  const normalized=normalize(rawRows,tf);
  if(!normalized.length)return false;
  const receivedAt=sourceTimestamp(),incoming=normalized.map(row=>({...row,_wsReceivedAt:receivedAt}));
  const key=keyOf(nextContract,tf);
  // Stage the incoming rows; K-line and EMA are painted together after the
  // persisted EMA update has completed for this exact candle snapshot.
  if(contract===nextContract&&timeframe===tf){
   candles=loadedKey===key?retainActiveRows(nextContract,tf,merge(candles,incoming)):merge(incoming);
   loadedKey=key;
  }else if(tf==="1H"&&contract===nextContract&&timeframe==="2H"){
   twoHourHourly=merge(twoHourHourly,incoming).slice(-12);
  }
  scheduleWrite(key,incoming,false,"websocket-global-update");
  return true;
 }
 async function reconcileBackfillUpdate(nextContract,tf){
  if(!nextContract||!TIMEFRAMES.includes(tf))throw new Error("Invalid backfill cache handoff");
  const key=keyOf(nextContract,tf),snapshot=await read(key),rows=merge(snapshot.candles||[]);
  if(!findCandleGaps(rows,tf).length&&hasLatestCoverage(rows,tf))realtimeGapAlerts.delete(key);
  // EMA handoff requires a contiguous, current local series and independent
  // cache verification. Exchange-boundary completion remains a separate status.
  if(!isEmaLocalSourceReady(snapshot,rows,tf)){
   if(contract===nextContract&&timeframe===tf){
    candles=retainActiveRows(nextContract,tf,rows);loadedKey=key;complete=false;
    render(candles,selection,tf,null,true);
   }
   return {key,count:rows.length,emaUpdated:false,emaVerified:false,emaDeferred:true};
  }
  const db=await getDB();
  let emaValues=rows.length&&db?await readEmaSeries(key,rows,db):null;
  let verifiedEma=emaValues;
  if(rows.length&&!verifiedEma){
   const emaResult=await updateEmaCache(key,rows,true);if(emaResult.status==="failed")throw new Error("Backfill handoff EMA rebuild failed for "+key);if(emaResult.deferred)return {key,count:rows.length,emaUpdated:false,emaVerified:false,emaDeferred:true};emaValues=emaResult.values||null;verifiedEma=emaValues;
  }
  if(rows.length&&!verifiedEma)throw new Error("Backfill handoff EMA cache failed independent verification for "+key);
  if(contract===nextContract&&timeframe===tf){
   candles=rows;loadedKey=key;complete=isHistorySnapshotVerified(snapshot,rows,tf);
   render(candles,selection,tf,emaValues);
  }
  return {key,count:rows.length,emaUpdated:!!verifiedEma,emaVerified:!!verifiedEma};
 }
 async function select(nextSymbol,nextContract,tf=timeframe){
  if(stopped)return false;
  if(!TIMEFRAMES.includes(tf))throw new Error("Unsupported timeframe: "+tf);
  const item=bySymbol.get(nextSymbol),c=nextContract||item?.gateContract||item?.contract;
  if(!c)throw new Error("A Gate USDT perpetual contract is required");
  const key=keyOf(c,tf),sameSelectedSeries=loadedKey===key,previousComplete=complete;
  selection++;const token=selection;twoHourHourly=[];symbol=nextSymbol;contract=c;timeframe=tf;complete=sameSelectedSeries?previousComplete:false;
  frame?.contentWindow?.migrateLegacyViewportKey?.(key);
  const volatileRows=merge(memoryCache.get(key)?.candles||[]);
  try{
   // Read the K-line and EMA caches in parallel, then submit one matched display snapshot.
   const cachedEmaPromise=readEmaDisplayCacheForSelection(key,{getDB,getHotSeries}).catch(error=>{
    onState({symbol:nextSymbol,contract:c,timeframe:tf,status:"ema-cache-read-failed",error:String(error?.message||error)});
    return null;
   });
   const [cached,cachedEmaPayload]=await Promise.all([read(key),cachedEmaPromise]);
   if(!current(token)||!canWork())return false;
   const cachedRows=Array.isArray(cached.candles)?cached.candles:[];
   const displayRows=cachedRows;
   const displayDBPromise=displayRows.length?getDB():Promise.resolve(null);
   if(cachedRows.length){
    candles=sameSelectedSeries?candles:cachedRows;
    loadedKey=key;
   }else if(!sameSelectedSeries){
    candles=volatileRows;loadedKey=key;complete=false;
   }
   complete=cachedRows.length?isHistorySnapshotVerified(cached,cachedRows,tf):(sameSelectedSeries?previousComplete:false);
   onState({symbol,contract,timeframe,count:cachedRows.length,historyComplete:complete,status:"cache-loaded"});
   const displayEma=cachedEmaPayload&&sameEmaSourceRows(candles,cachedEmaPayload.rows,tf)?cachedEmaPayload.values:null;
   // Rendering is a presentation concern: a missing or temporarily unavailable view
   // must not abort cache migration, EMA verification/rebuild, or 2H cache seeding.
   const displayCommitted=render(candles,token,tf,displayEma,false,false);
   if(!displayCommitted)onState({symbol,contract,timeframe:tf,key,status:"view-render-deferred",dataReady:true});
   if(displayEma)onState({status:"ema-cache-display-ready",key,candleCount:cachedEmaPayload.rows.length,source:cachedEmaPayload.source,synchronized:true});

   // Full signatures, source compatibility and rebuilds run after the paired cache display.
   void restoreEmaRepairTasks().catch(error=>onState({status:"ema-repair-task-recovery-failed",error:String(error?.message||error)}));
   if(cachedRows.length){
    void (async()=>{
     try{
      const cachedEma=cachedEmaPayload&&sameEmaSourceRows(candles,displayRows,tf)?cachedEmaPayload.values:null;
      // Full signatures, source compatibility and rebuilds run after independent cache display.
      const displayDB=await displayDBPromise;
      const verifiedEma=await loadOrRebuildEmaSeries(key,displayRows,cached,displayDB,cachedEma,true);
      if(!current(token)||!canWork()||loadedKey!==key||!sameEmaSourceRows(candles,displayRows,tf)||!verifiedEma)return;
      onState({status:"ema-cache-background-verified",key,candleCount:displayRows.length,source:"indexeddb"});
      render(candles,token,tf,verifiedEma,false,false);
     }catch(error){onState({symbol,contract:c,timeframe:tf,status:"ema-load-deferred",error:String(error?.message||error)})}
    })();
   }

   // 2H is the only derived live timeframe and is built from its 1H source.
   // D is sourced from Gate native 1d REST; its WS feed triggers that native refresh.
   if(tf==="2H"){
    void (async()=>{
     try{
      const oneKey=keyOf(c,"1H"),oneSnapshot=await read(oneKey);
      if(!current(token)||!canWork())return;
      const hourlyRows=normalize(oneSnapshot.candles||[],"1H");
      // Merge the asynchronous cache seed with 1H rows received while the read was in flight.
      // The realtime rows carry source timestamps and must not be overwritten by an older cache snapshot.
      twoHourHourly=merge(twoHourHourly,hourlyRows).slice(-12);
      if(loadedKey===key&&candles.length){
       const db=await getDB(),emaValues=db?await readEmaSeries(key,candles,db):null;
       if(current(token)&&loadedKey===key)render(candles,token,tf,emaValues||null);
      }
     }catch(error){onState({symbol,contract:c,timeframe:tf,status:"2h-cache-seed-failed",error:String(error?.message||error)})}
    })();
   }
   // Cached K-lines are the immediate display source. Realtime subscriptions update them;
   // the independent backfill engine owns every missing range and latest-tail repair.
   // A committed empty snapshot is still a successful selection: it clears the
   // outgoing symbol instead of exposing its candles while this series is empty.
   return loadedKey===key;
  }catch(e){
   if(!current(token))return false;
   if(!sameSelectedSeries){
    candles=volatileRows;
    loadedKey=key;
    complete=false;
   }
   onState({symbol,contract,timeframe,count:candles.length,historyComplete:complete,status:"cache-read-failed",error:String(e?.message||e)});
   // On a failed cache read, commit only same-series/volatile fallback rows.
   // Never leave the previous symbol's K-line or EMA visible under the new Logo.
   return render(candles,token,tf,null,false,false)&&loadedKey===key;
  }
 }
 function suspend(){paused=true;if(emaRepairTimer){clearTimeout(emaRepairTimer);emaRepairTimer=0;emaRepairTimerDue=0}if(cacheRetryTimer){clearTimeout(cacheRetryTimer);cacheRetryTimer=0}for(const timer of dailyRefreshRetryTimers.values())clearTimeout(timer);dailyRefreshRetryTimers.clear();for(const controller of requestControllers)controller.abort("page-hidden");void flushPendingWrites()}
 function resume(){
  if(stopped||isHidden())return false;
  paused=false;
  if(pendingWrites.size)void flushPendingWrites();
  for(const key of dailyRefreshFailures){const nextContract=key.slice(10,-2);void refreshNativeDaily(nextContract).catch(error=>onState({contract:nextContract,timeframe:"D",status:"daily-native-refresh-failed",retryScheduled:true,error:String(error?.message||error)}))}
  void restoreEmaRepairTasks().then(()=>scheduleEmaRepair(0)).catch(error=>onState({status:"ema-repair-task-recovery-failed",error:String(error?.message||error)}));
  if(contract){
   return select(symbol,contract,timeframe);
  }
  return false;
 }
 function destroy(){if(stopped)return;stopped=true;paused=true;if(emaRepairTimer){clearTimeout(emaRepairTimer);emaRepairTimer=0;emaRepairTimerDue=0}if(cacheRetryTimer){clearTimeout(cacheRetryTimer);cacheRetryTimer=0}for(const timer of dailyRefreshRetryTimers.values())clearTimeout(timer);dailyRefreshRetryTimers.clear();selection++;realtimeGapAlerts.clear();for(const controller of requestControllers)controller.abort("controller-destroyed");hotCacheChannel?.close();for(const key of hotSeriesCache.keys())EMA_DISPLAY_HOT_CACHE.delete(key);hotSeriesCache.clear();void flushPendingWrites()}

 async function exportDiagnostics(){
  const db=await getDB();
  if(!db)throw new Error("IndexedDB unavailable; local cache diagnostics cannot be read");
  const plan=buildPatrolPlan(instruments,symbol,timeframe),series=[];
  const hourlyByContract=new Map(),hourlyCompleteByContract=new Map();
  for(const task of plan){
   const result=await new Promise((resolve,reject)=>{
    let tx;
    try{tx=db.transaction([STORE,META_STORE,EMA_STORE,LEGACY_STORE],"readonly")}catch(error){reject(error);return}
    const rowsReq=tx.objectStore(STORE).index("series").getAll(task.key);
    const metaReq=tx.objectStore(META_STORE).get(task.key);
    const emaReq=tx.objectStore(EMA_STORE).index("series").getAll(task.key);
    const emaMetaReq=tx.objectStore(META_STORE).get("ema|"+task.key);
    const legacyReq=tx.objectStore(LEGACY_STORE).get(task.key);
    const values={rows:null,meta:null,emaRows:null,emaMeta:null,legacy:null};
    let ready=0,settled=false;
    const done=(name,request)=>{request.onsuccess=()=>{values[name]=request.result??null;if(++ready===5&&!settled){settled=true;resolve(values)}};request.onerror=()=>{if(!settled){settled=true;reject(request.error||tx.error||new Error("Diagnostic IndexedDB read failed"))}}};
    done("rows",rowsReq);done("meta",metaReq);done("emaRows",emaReq);done("emaMeta",emaMetaReq);done("legacy",legacyReq);
    tx.onerror=tx.onabort=()=>{if(!settled){settled=true;reject(tx.error||new Error("Diagnostic IndexedDB transaction failed"))}};
   });
   const raw=result.rows||[],legacyRows=normalize(result.legacy?.candles||[],task.timeframe);
   const rawValid=raw.filter(row=>isValidCandle(row,task.timeframe));
   const rows=merge(normalize(raw.map(({id,series,...row})=>row),task.timeframe),legacyRows);
   const volatileRows=normalize(memoryCache.get(task.key)?.candles||[],task.timeframe);
   const indexedByTime=new Map(rawValid.map(row=>[row.t,row]));
   const volatileConflicts=volatileRows.filter(row=>{const indexed=indexedByTime.get(row.t);return indexed&&(indexed.o!==row.o||indexed.h!==row.h||indexed.l!==row.l||indexed.c!==row.c||indexed.v!==row.v)});
   const volatileConflictsAgainstGateVerified=volatileConflicts.filter(row=>Number(indexedByTime.get(row.t)?._gateHistoryVerifiedAt)>0);
   const volatileConflictsThatWouldWin=volatileConflicts.filter(row=>candleSourceWins(row,indexedByTime.get(row.t)));
   const uniqueTimes=new Set(rawValid.map(row=>row.t));
   const gaps=findCandleGaps(rows,task.timeframe);
   const meta=result.meta||null,emaMeta=result.emaMeta||null,emaRows=result.emaRows||[];
   const emaByTime=new Map(emaRows.map(row=>[row.t,row]));
   const emaErrors={};
   for(const period of EMA_PERIODS){
    let invalid=0;
    for(let i=0;i<rows.length;i++){
     const candle=rows[i],record=emaByTime.get(candle.t),value=record?.["e"+period],closedIndex=isClosedCandle(candle,task.timeframe)?i:i-1,shouldExist=closedIndex>=period-1;
     if(!record||record.id!==task.key+"|"+candle.t||record.series!==task.key||record.t!==candle.t||
        (isClosedCandle(candle,task.timeframe)&&record.sourceClose!==candle.c)||record.valueSignature!==emaRecordSignature(record)||
        (shouldExist?!(Number.isFinite(value)&&value>0):value!==null))invalid++;
    }
    emaErrors[String(period)]=invalid;
   }
   const emaSignatureMatches=!!emaMeta&&emaMeta.version===EMA_VERSION&&emaMeta.valid===true&&
    isEmaCacheMetadataCompatible(emaMeta,rows,task.timeframe);
   // Detect every independent recalculation mismatch, not only invalid/missing latest values.
   const recalculatedEma=calculateEmaRows(rows,task.timeframe);
   for(const period of EMA_PERIODS){const expected=recalculatedEma.get(period);for(let i=0;i<rows.length;i++){const actual=emaByTime.get(rows[i].t)?.["e"+period],target=expected?.[i],closedIndex=isClosedCandle(rows[i],task.timeframe)?i:i-1;if(!Number.isFinite(target)?actual!==null:(!Number.isFinite(actual)||Math.abs(actual-target)>Math.max(1e-10,Math.abs(target)*1e-10)))emaErrors[String(period)]++}}
   const emaVerified=emaSignatureMatches&&emaRows.length===rows.length&&Object.values(emaErrors).every(count=>count===0);
   const metaCountMatches=!!meta&&meta.candleCount===rows.length;
   const metaBoundsMatch=!!meta&&meta.oldestTimestamp===(rows[0]?.t??null)&&meta.newestTimestamp===(rows.at(-1)?.t??null);
   const latestExpected=expectedLatestCandleTimestamp(task.timeframe);
   const latestLagPeriods=rows.length?Math.max(0,Math.floor((latestExpected-rows.at(-1).t)/(MS[task.timeframe]/1000))):null;
   const auditRows=rows.filter(row=>row.t<=(latestExpected??-Infinity));
   const gateHistoryVerifiedRows=auditRows.filter(row=>Number(row._gateHistoryVerifiedAt)>0).length;
   const gateHistoryUnverifiedRows=Math.max(0,auditRows.length-gateHistoryVerifiedRows);
   const localHistoryFingerprint=fingerprintCandleRows(auditRows);
   const sourceAuditCountMatches=Number(meta?.fullHistoryGateVerifiedCount)===auditRows.length&&auditRows.length>0;
   const sourceAuditFingerprintMatches=!!meta?.fullHistoryGateFingerprint&&meta.fullHistoryGateFingerprint===localHistoryFingerprint;
   const gateHistoryAuditVerified=meta?.fullHistoryGateAuditVersion===2&&Number.isFinite(meta?.fullHistoryGateVerifiedAt)&&sourceAuditCountMatches&&sourceAuditFingerprintMatches&&gateHistoryUnverifiedRows===0;
   const sourceProvenanceSamples=rawValid.slice(-10).map(row=>({t:row.t,restRequestedAt:row._restRequestedAt??null,wsReceivedAt:row._wsReceivedAt??null,gateHistoryVerifiedAt:row._gateHistoryVerifiedAt??null}));
   const volatileConflictSamples=volatileConflicts.slice(0,10).map(row=>{const indexed=indexedByTime.get(row.t);return {t:row.t,indexedOHLCV:[indexed.o,indexed.h,indexed.l,indexed.c,indexed.v],volatileOHLCV:[row.o,row.h,row.l,row.c,row.v],indexedGateHistoryVerifiedAt:indexed._gateHistoryVerifiedAt??null,volatileRestRequestedAt:row._restRequestedAt??null,volatileWsReceivedAt:row._wsReceivedAt??null,volatileWouldWin:candleSourceWins(row,indexed)}});
   const historyVerified=isHistorySnapshotVerified(meta,rows,task.timeframe);
   const entry={
    symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,key:task.key,
    rawIndexedRows:raw.length,legacyRows:legacyRows.length,validRows:rows.length,
    invalidIndexedRows:raw.length-rawValid.length,duplicateIndexedTimestamps:Math.max(0,rawValid.length-uniqueTimes.size),
    oldestTimestamp:rows[0]?.t??null,newestTimestamp:rows.at(-1)?.t??null,
    internalGapCount:gaps.length,missingCandleCount:gaps.reduce((sum,gap)=>sum+gap.missingCount,0),
    gapSamples:gaps.slice(0,20),latestExpectedTimestamp:latestExpected,latestLagPeriods,
    latestCoverage:hasLatestCoverage(rows,task.timeframe),volumeMissingRows:raw.filter(row=>!Number.isFinite(Number(row.v))).length+(result.legacy?.candles||[]).filter(row=>!Number.isFinite(Number(row.v))).length,
    historyBoundaryReached:meta?.historyBoundaryReached===true,historyComplete:meta?.historyComplete===true,
    fullHistoryGateAuditVersion:meta?.fullHistoryGateAuditVersion??null,fullHistoryGateVerifiedAt:meta?.fullHistoryGateVerifiedAt??null,fullHistoryGateVerifiedCount:meta?.fullHistoryGateVerifiedCount??null,
    fullHistoryGateFingerprint:meta?.fullHistoryGateFingerprint??null,localHistoryFingerprint,
    sourceAuditCountMatches,sourceAuditFingerprintMatches,gateHistoryAuditVerified,
    gateHistoryVerifiedRows,gateHistoryUnverifiedRows,
    rowsWithRestRequestTimestamp:rawValid.filter(row=>Number(row._restRequestedAt)>0).length,
    rowsWithWebSocketTimestamp:rawValid.filter(row=>Number(row._wsReceivedAt)>0).length,
    rowsWithoutRequestTimestamp:rawValid.filter(row=>!(Number(row._restRequestedAt)>0)&&!(Number(row._wsReceivedAt)>0)).length,
    sourceProvenanceSamples,
    volatileCacheRows:volatileRows.length,volatileOhlcvConflicts:volatileConflicts.length,
    volatileConflictsAgainstGateVerified:volatileConflictsAgainstGateVerified.length,
    volatileConflictsThatWouldWin:volatileConflictsThatWouldWin.length,volatileConflictSamples,
    latestGapStatus:meta?.latestGapStatus??"missing-meta",requestStatus:meta?.requestStatus??"missing-meta",
    lastError:meta?.lastError??null,cachedCandleCount:meta?.candleCount??null,
    metaCountMatches,metaBoundsMatch,historyVerified,
    emaIndexedRows:emaRows.length,emaMetaCount:emaMeta?.candleCount??null,
    emaSignatureMatches,emaInvalidRowsByPeriod:emaErrors,emaVerified,
    fullyVerified:historyVerified&&metaCountMatches&&metaBoundsMatch&&emaVerified,
    cacheMode:meta?.cacheMode??"missing"
   };
   series.push(entry);
   if(task.timeframe==="1H"){
    hourlyByContract.set(task.contract,rows);
    hourlyCompleteByContract.set(task.contract,isHistorySnapshotVerified(meta,rows,"1H")&&isHistoryCacheConsistent(meta,rows,"1H")&&gaps.length===0);
   }
  }
  const byKey=new Map(series.map(item=>[item.key,item]));
  for(const task of plan.filter(item=>item.timeframe==="2H")){
   const actual=byKey.get(task.key),hourly=hourlyByContract.get(task.contract)||[];
   const actualRowsResult=await new Promise((resolve,reject)=>{
    let tx;try{tx=db.transaction([STORE],"readonly")}catch(error){reject(error);return}
    const req=tx.objectStore(STORE).index("series").getAll(task.key);
    req.onsuccess=()=>resolve(normalize((req.result||[]).map(({id,series,...row})=>row),"2H"));
    req.onerror=()=>reject(req.error||tx.error||new Error("2H diagnostic read failed"));
    tx.onerror=tx.onabort=()=>reject(tx.error||new Error("2H diagnostic transaction failed"));
   });
   const hourlyHistoryComplete=hourlyCompleteByContract.get(task.contract)===true;
   if(!hourlyHistoryComplete){
    actual.twoHourSourceCheck={hourlySourceRows:hourly.length,hourlyHistoryComplete:false,checkedRows:0,missingOrExtraPairs:0,ohlcvMismatches:0,volumeVerification:"source-incomplete"};
   }else{
    const expected=aggregate2H(hourly),expectedByTime=new Map(expected.map(row=>[row.t,row])),actualByTime=new Map(actualRowsResult.map(row=>[row.t,row]));
    let missingPairs=0,mismatches=0,checked=0;
    for(const pair of expected){
     const row=actualByTime.get(pair.t);
     if(!row){missingPairs++;continue}
     checked++;
     if(row.o!==pair.o||row.h!==pair.h||row.l!==pair.l||row.c!==pair.c||row.v!==pair.v)mismatches++;
    }
    for(const row of actualRowsResult)if(!expectedByTime.has(row.t))missingPairs++;
    actual.twoHourSourceCheck={hourlySourceRows:hourly.length,hourlyHistoryComplete:true,checkedRows:checked,missingOrExtraPairs:missingPairs,ohlcvMismatches:mismatches,volumeVerification:hourly.length===0||checked===0?"source-incomplete":(missingPairs===0&&mismatches===0?"verified":"failed")};
   }
   actual.fullyVerified=actual.fullyVerified&&isTwoHourSourceCheckVerified(actual.twoHourSourceCheck);
  }
  const complete=series.filter(item=>item.fullyVerified).length;
  return {
   generatedAt:new Date().toISOString(),readOnly:true,database:DB_NAME,databaseVersion:DB_VERSION,
   expectedSeries:plan.length,verifiedSeries:complete,unverifiedSeries:plan.length-complete,
   symbols:instruments.map(item=>item.symbol),timeframes:TIMEFRAMES,
   series
  };
 }
 return Object.freeze({select,ingestRealtime,reconcileBackfillUpdate,resyncLatest,resume,suspend,destroy,exportDiagnostics,get state(){const key=keyOf(contract,timeframe);return Object.freeze({symbol,contract,timeframe,count:candles.length,oldestTimestamp:candles[0]?.t??null,newestTimestamp:candles.at(-1)?.t??null,dataReady:loadedKey===key,historyComplete:complete})}});
}
