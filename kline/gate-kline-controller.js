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
let storageCheckAt=0;
const INTERVALS=Object.freeze({"1H":"1h","2H":"1h","4H":"4h","8H":"8h","D":"1d"});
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
function assertRangeCoverage(rows,tf,from,to){
 const result=findMissingRangeTimestamps(rows,tf,from,to);
 if(result.missingCount)throw new Error("Gate range incomplete: "+result.missingCount+" candle(s) missing; first="+result.samples[0]);
}
export function findCandleGaps(rows,tf){
 const step=MS[tf]/1000,offset=timeframeOffsetSeconds(tf);if(!step||!Array.isArray(rows))throw new TypeError("Unsupported timeframe or candle rows");
 const gaps=[];for(let i=1;i<rows.length;i++){const previous=rows[i-1].t,current=rows[i].t,delta=current-previous,misaligned=(previous-offset)%step!==0||(current-offset)%step!==0||delta%step!==0;if(delta>step||misaligned)gaps.push({from:previous+step,to:current-step,missingCount:Math.max(0,Math.floor(delta/step)-1),misaligned})}return gaps;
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
function isEmaSourceReady(snapshot,rows,tf,now=Date.now()){
 const valid=normalize(rows,tf),oldestTimestamp=valid[0]?.t??null;
 const closedCount=valid.reduce((count,row)=>count+(isClosedCandle(row,tf)?1:0),0);
 return !!snapshot&&snapshot.cacheMode==="indexeddb"&&closedCount>=Math.min(...EMA_PERIODS)&&
  snapshot.candleCount===valid.length&&snapshot.oldestTimestamp===oldestTimestamp&&
  snapshot.newestTimestamp===(valid.at(-1)?.t??null)&&
  isHistoryCacheConsistent(snapshot,valid,tf)&&
  findCandleGaps(valid,tf).length===0&&hasLatestCoverage(valid,tf,now);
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
function isEmaHistoryReady(snapshot,rows,tf,now=Date.now()){
 const valid=normalize(rows,tf),oldestTimestamp=valid[0]?.t??null;
 return !!snapshot&&snapshot.cacheMode==="indexeddb"&&isEmaSourceReady(snapshot,valid,tf,now)&&snapshot.historyBoundaryReached===true&&
  snapshot.historyComplete===true&&snapshot.latestGapStatus==="clear"&&
  isValidHistoryBoundaryProof(snapshot.historyBoundaryProof,{key:snapshot.id,timeframe:tf,oldestTimestamp,status:snapshot.historyBoundaryStatus})&&
  isHistoryCacheConsistent(snapshot,valid,tf)&&isHistorySnapshotVerified(snapshot,valid,tf,now)&&
  findCandleGaps(valid,tf).length===0&&hasLatestCoverage(valid,tf,now);
}
export function getEmaReadiness(snapshot,rows,tf,now=Date.now()){
 if(!isEmaSourceReady(snapshot,rows,tf,now))return "unavailable";
 return isEmaHistoryReady(snapshot,rows,tf,now)?"verified":"provisional";
}
export function mergePendingWriteRows(previous,next){return {rows:merge(previous?.rows,next.rows),done:previous?previous.done===true&&next.done===true:next.done===true,status:next.status||previous?.status||"ok",error:next.error??previous?.error??null}};
export function aggregate2H(rows,now=Date.now()){
 const groups=new Map();
 for(const candle of merge(rows)){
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
 const items=merge(rows).filter(row=>row.t>=start&&row.t<=currentHour&&row.t<start+7200);
 // A provisional 2H candle must begin with the even-hour 1H candle.
 // Never relabel an odd-hour candle as the 2H opening candle.
 if(!items.length||items[0].t!==start)return [];
 if(items.length>1&&items[1].t!==start+3600)return [];
 const wsReceivedAt=Math.max(...items.map(row=>Number(row._wsReceivedAt)||0)),restRequestedAt=Math.max(...items.map(row=>Number(row._restRequestedAt)||0));return [{t:start,o:items[0].o,h:Math.max(...items.map(row=>row.h)),l:Math.min(...items.map(row=>row.l)),c:items[items.length-1].c,v:items.reduce((sum,row)=>sum+row.v,0),...(wsReceivedAt?{_wsReceivedAt:wsReceivedAt}:{}),...(restRequestedAt?{_restRequestedAt:restRequestedAt}:{})}];
}
function openDB(){return new Promise((resolve,reject)=>{if(!("indexedDB"in window))return reject(new Error("IndexedDB unavailable; durable K-line cache cannot start"));const q=indexedDB.open(DB_NAME,DB_VERSION);q.onupgradeneeded=()=>{const db=q.result;if(!db.objectStoreNames.contains(STORE)){const rows=db.createObjectStore(STORE,{keyPath:"id"});rows.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains(META_STORE))db.createObjectStore(META_STORE,{keyPath:"id"});if(!db.objectStoreNames.contains(EMA_STORE)){const ema=db.createObjectStore(EMA_STORE,{keyPath:"id"});ema.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains(LEGACY_STORE))db.createObjectStore(LEGACY_STORE,{keyPath:"id"})};q.onsuccess=()=>{q.result.onversionchange=()=>q.result.close();resolve(q.result)};q.onerror=()=>reject(q.error||new Error("IndexedDB open failed"));q.onblocked=()=>reject(new Error("IndexedDB upgrade blocked"))})}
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
async function readEmaDisplayCache(key,rows,db){
 if(!Array.isArray(rows)||!rows.length||!db)return null;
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
async function verifyLatestEma(key,rows,db){
 if(!Array.isArray(rows)||!rows.length||!db)return null;
 // Validate every persisted EMA row and its source metadata using per-row value signatures.
 // Full formula recalculation is reserved for rebuilds and explicit integrity audits.
 return readEmaSeries(key,rows,db);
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
 async function getDB(){
  if(dbp)return dbp;
  if(Date.now()<dbRetryAt)return null;
  dbp=openDB().catch(error=>{dbRetryAt=Date.now()+15000;dbp=null;onState({status:"cache-unavailable",mode:"memory-fallback",retryInMs:15000,error:String(error?.message||error)});return null;});
  return dbp;
 }
 function markDBUnavailable(error){
  dbRetryAt=Date.now()+15000;const pending=dbp;dbp=null;
  if(pending)void pending.then(db=>db?.close()).catch(()=>{});
  if(!cacheRetryTimer)cacheRetryTimer=setTimeout(()=>{cacheRetryTimer=0;if(contract&&timeframe&&canWork())void updateLatest(contract,timeframe,selection,true);void restoreEmaRepairTasks().then(()=>scheduleEmaRepair()).catch(error=>onState({status:"ema-repair-task-recovery-failed",error:String(error?.message||error)}));void restoreRepairTasks().then(()=>scheduleLatestRepairRetry()).catch(error=>onState({status:"repair-task-recovery-failed",error:String(error?.message||error)}))},15000);
  onState({status:"cache-unavailable",mode:"memory-fallback",retryInMs:15000,error:String(error?.message||error)});
 }
 async function updateEmaCache(key,rows,full=false){
  return withKlineSeriesLock(key,async()=>{
   if(!Array.isArray(rows)||!rows.length)return {status:"failed",updated:false,deferred:false,reason:"empty-source"};
   try{
    const db=await getDB();
    if(!db)throw new Error("IndexedDB unavailable; EMA cannot be persisted");
    const tf=key.slice(key.lastIndexOf(":")+1),snapshot=await read(key),sourceRows=normalize(snapshot.candles||[],tf);
    if(snapshot.cacheMode!=="indexeddb"||!sourceRows.length)throw new Error("EMA rebuild requires the current persisted IndexedDB K-line series");
    const readiness=getEmaReadiness(snapshot,sourceRows,tf);
    if(!isEmaLocalSourceReady(snapshot,sourceRows,tf)){
     onState({status:"ema-deferred-local-source-incomplete",key,readiness,historyBoundaryReached:snapshot.historyBoundaryReached===true,candleCount:sourceRows.length});
     return {status:"deferred",updated:false,deferred:true,reason:"local-source-not-ready",readiness};
    }
    const result=full?await ensureEmaSeries(key,sourceRows,db,snapshot):await updateLatestEma(key,sourceRows,db,snapshot);
    if(result===false)throw new Error("EMA cache update was not persisted");
    // Routine subscription updates trust the atomic incremental write. Full-series
    // verification is reserved for explicit rebuilds and targeted repair.
    const verified=full?await readEmaSeries(key,sourceRows,db):null;
    if(full&&!verified)throw new Error("EMA full-series rebuild verification failed");
    onState({status:"ema-cache-updated",key,readiness,candleCount:sourceRows.length,historyBoundaryReached:snapshot.historyBoundaryReached===true});
    return {status:"updated",updated:true,deferred:false,readiness,values:verified};   }catch(error){
    markDBUnavailable(error);
    onState({status:"ema-cache-write-failed",key,error:String(error?.message||error),repairRequired:true});
    void queueEmaRepair(key,error);
    return {status:"failed",updated:false,deferred:false,error:String(error?.message||error)};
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
 const pendingWrites=new Map(),requestControllers=new Set(),latestJobs=new Map(),latestCheckedAt=new Map(),emaRepairTasks=new Map();
 let emaRepairTimer=0,emaRepairTimerDue=0,emaRepairRestorePromise=null,emaRepairTasksLoaded=false;
 let paused=false,latestRepairTimer=0;
 const failed=new Map(),retryAttempts=new Map(),retryDueAt=new Map();
 let repairTasksLoaded=false,repairTasksLoading=null;
 const canWork=()=>!stopped&&!paused&&!isHidden();
 function trimMemoryCache(){
  while(memoryCache.size>8){let victim=null,oldest=Infinity;for(const [key,value] of memoryCache){if((value.updatedAt||0)<oldest){oldest=value.updatedAt||0;victim=key}}if(victim===null)break;memoryCache.delete(victim);memoryCacheIncomplete.add(victim)}
 }
 function putMemory(key,previous,rows,done,status,error){
  const data=merge(previous.candles,rows),invalidateHistory=status==="history-verification-failed"||status==="cache-integrity-mismatch",boundary=!invalidateHistory&&!memoryCacheIncomplete.has(key)&&(done===true||previous.historyBoundaryReached===true),gap=(status==="latest-verified")?"clear":(["latest-data-updated","history-gap-pending","history-verification-failed","cache-integrity-mismatch","failed","paused"].includes(status)?"pending":(previous.latestGapStatus||"pending"));
  memoryCache.set(key,{id:key,source:"Gate USDT perpetual",updatedAt:Date.now(),schemaVersion:3,historyComplete:boundary&&gap==="clear",historyBoundaryReached:boundary,historyBoundaryStatus:boundary?("gate-api-empty-page-confirmed"):"not-yet-confirmed",latestGapStatus:gap,requestStatus:status,lastError:error??previous.lastError??null,candleCount:data.length,oldestTimestamp:data[0]?.t??null,newestTimestamp:data.at(-1)?.t??null,candles:data,cacheMode:"memory"});
  trimMemoryCache();
 }
 async function read(key){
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
    const integrity=inspectCandleCacheIntegrity(rawRows,legacyRows,baseMeta,tf,key,true);
    const persistedRows=integrity.rows,volatile=memoryCache.get(key);
    const savedMeta={...baseMeta,id:key,schemaVersion:3,cacheMode:"indexeddb"};
    result={...savedMeta,meta:savedMeta,rawRows:rawRows.slice(),candles:merge(persistedRows,normalize(volatile?.candles||[],tf)),historyBoundaryReached:savedMeta.historyBoundaryReached===true,latestGapStatus:savedMeta.latestGapStatus||"pending",latestVerified:savedMeta.latestGapStatus==="clear"&&savedMeta.requestStatus==="latest-verified",cacheMode:"indexeddb",integrityMismatch:integrity.mismatch,integrityIssues:integrity.issues,cacheMaintenancePending:!!legacy||integrity.invalidRows>0||integrity.rowKeyMismatches>0||integrity.missingMetadata||integrity.countMismatch||integrity.boundsMismatch||meta?.cacheIntegrityStatus==="pending"||(!meta?.cacheIntegrityStatus&&meta?.structureVerified!==true&&rawRows.length>0)};
   };
   legacyReq.onsuccess=()=>{legacy=legacyReq.result||null;finish()};
   rowsReq.onsuccess=()=>{rawRows=rowsReq.result||[];finish()};
   metaReq.onsuccess=()=>{meta=metaReq.result||null;finish()};
   legacyReq.onerror=rowsReq.onerror=metaReq.onerror=()=>{try{tx.abort()}catch(_){}};
   tx.oncomplete=()=>{
    if(result?.integrityMismatch)onState({status:"cache-integrity-mismatch",key,issues:result.integrityIssues,repairRequired:true,source:"indexeddb-read"});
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
   let maintenanceIntegrityMismatch=false;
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
     maintenanceIntegrityMismatch=integrity.mismatch;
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
   onState({status:"cache-maintenance-completed",key,integrityMismatch:maintenanceIntegrityMismatch});
   return true;
  }).catch(error=>onState({status:"cache-maintenance-failed",key,error:String(error?.message||error)})).finally(()=>cacheMaintenancePending.delete(key))},0);
 }
 async function checkStorage(){if(storageCheckAt||!navigator.storage?.estimate)return;storageCheckAt=Date.now();try{const e=await navigator.storage.estimate(),usage=Number(e.usage)||0,quota=Number(e.quota)||0,ratio=quota?usage/quota:0;if(ratio>=.8)onState({status:"cache-storage-pressure",usageBytes:usage,quotaBytes:quota,usageRatio:ratio,level:ratio>=.9?"critical":"warning"})}catch(_){}}
 async function persistRepairTask(key,error,attempt){
  const db=await getDB();if(!db)return false;
  return new Promise((resolve,reject)=>{
   let tx;try{tx=db.transaction([META_STORE],"readwrite")}catch(e){reject(e);return}
   tx.objectStore(META_STORE).put({id:"repairTask|"+key,key,kind:"latest",status:"pending",error:String(error||""),attempt,nextRetryAt:Date.now()+historyRetryDelay(attempt),updatedAt:Date.now()});
   tx.oncomplete=()=>resolve(true);tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Latest repair task persistence failed"));
  });
 }
 async function clearRepairTask(key){
  const db=await getDB();if(!db)return false;
  return new Promise((resolve,reject)=>{
   let tx;try{tx=db.transaction([META_STORE],"readwrite")}catch(e){reject(e);return}
   tx.objectStore(META_STORE).delete("repairTask|"+key);
   tx.oncomplete=()=>{retryDueAt.delete(key);resolve(true)};
   tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Latest repair task cleanup failed"));
  });
 }
 async function restoreRepairTasks(){
  if(repairTasksLoaded)return;
  if(repairTasksLoading)return repairTasksLoading;
  repairTasksLoading=(async()=>{
   const db=await getDB();if(!db)return;
   await new Promise((resolve,reject)=>{
    let tx;try{tx=db.transaction([META_STORE],"readwrite")}catch(error){reject(error);return}
    const store=tx.objectStore(META_STORE),req=store.getAll();
    req.onsuccess=()=>{for(const task of req.result||[]){
     if(!String(task?.id||"").startsWith("repairTask|")||!task.key)continue;
     if(task.kind==="latest"){
      failed.set(task.key,String(task.error||"Previous latest repair failed"));
      retryAttempts.set(task.key,Math.max(0,Number(task.attempt)||0));
      retryDueAt.set(task.key,Math.max(Date.now(),Number(task.nextRetryAt)||Date.now()));
     }else store.delete(task.id);
    }};
    tx.oncomplete=()=>resolve(true);req.onerror=()=>reject(req.error||tx.error||new Error("Latest repair task recovery read failed"));
    tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Latest repair task recovery transaction failed"));
   });
   repairTasksLoaded=true;
   if(failed.size)onState({status:"repair-tasks-restored",count:failed.size,keys:[...failed.keys()]});
  })().finally(()=>{repairTasksLoading=null});
  return repairTasksLoading;
 }
 function scheduleLatestRepairRetry(){
  const key=contract&&timeframe?keyOf(contract,timeframe):null;
  if(latestRepairTimer||stopped||paused||isHidden()||!key||!failed.has(key))return;
  const due=retryDueAt.get(key)||Date.now();
  latestRepairTimer=setTimeout(()=>{
   latestRepairTimer=0;
   if(canWork()&&contract&&timeframe&&failed.has(keyOf(contract,timeframe)))void updateLatest(contract,timeframe,selection,true);
  },Math.max(1000,due-Date.now()));
 }
 async function writeUnlocked(key,rows,done,status="ok",error=null){
  const tf=key.slice(key.lastIndexOf(":")+1),volatile=memoryCache.get(key);rows=merge(normalize(volatile?.candles||[],tf),normalize(rows,tf));if(memoryCacheIncomplete.has(key))done=false;
  const db=await getDB();if(!db){putMemory(key,volatile||{},rows,done,status,error);if(!cacheRetryTimer)cacheRetryTimer=setTimeout(()=>{cacheRetryTimer=0;void restoreRepairTasks().then(()=>scheduleLatestRepairRetry()).catch(error=>onState({status:"repair-task-recovery-failed",error:String(error?.message||error)}));if(contract&&timeframe&&canWork())void updateLatest(contract,timeframe,selection,true)},15000);onState({status:"cache-write-failed",key,mode:"memory-fallback",error:"IndexedDB unavailable; kept latest rows in memory"});return}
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
   legacyReq.onsuccess=()=>{lr=true;apply()};metaReq.onsuccess=()=>{mr=true;apply()};legacyReq.onerror=metaReq.onerror=()=>fail(tx.error);tx.oncomplete=()=>{memoryCache.delete(key);memoryCacheIncomplete.delete(key);resolve()};tx.onerror=tx.onabort=()=>fail(tx.error||new Error("IndexedDB write transaction failed"))
  })}catch(error){putMemory(key,memoryCache.get(key)||{},rows,done,status,String(error?.message||error));markDBUnavailable(error);onState({status:"cache-write-failed",key,mode:"memory-fallback",error:String(error?.message||error)});return}
  void checkStorage();
 }
 async function write(key,rows,done,status="ok",error=null){return withKlineSeriesLock(key,()=>writeUnlocked(key,rows,done,status,error))}
 function scheduleWrite(key,rows,done,status="ok",error=null){pendingWrites.set(key,mergePendingWriteRows(pendingWrites.get(key),{rows:rows.slice(),done,status,error}));if(!writeTimer)writeTimer=setTimeout(()=>{void flushPendingWrites()},100)}
 async function flushPendingWrites(){
  if(writeTimer){clearTimeout(writeTimer);writeTimer=0}
  const jobs=[...pendingWrites.entries()];pendingWrites.clear();
  await Promise.all(jobs.map(async([key,p])=>{
   try{
    await write(key,p.rows,p.done,p.status,p.error,true);
    const snapshot=await read(key),emaResult=await updateEmaCache(key,snapshot.candles);
    if(emaResult.status==="failed")throw new Error("EMA persistence failed after K-line write");
    let emaValues=emaResult.values||null;
    if(isActive(contract,timeframe)&&key===keyOf(contract,timeframe)&&canWork()){
     if(emaResult.updated&&!emaValues){const db=await getDB();emaValues=db?await readEmaSeries(key,snapshot.candles,db):null;if(!emaValues)throw new Error("Active EMA display read failed after incremental update")}
     candles=retainActiveRows(contract,timeframe,snapshot.candles);loadedKey=key;complete=isHistorySnapshotVerified(snapshot,candles,timeframe);
     render(candles,selection,timeframe,emaValues||null,emaResult.deferred);
    }
    if(key.startsWith("gate-usdt:")&&key.endsWith(":1H")&&canWork()){
     const sourceContract=key.slice(10,-3),hourlyRows=normalize(snapshot.candles,"1H");
     const closedPairs=aggregate2H(hourlyRows.slice(-8)),twoKey=keyOf(sourceContract,"2H");
     const twoSnapshot=await read(twoKey),byTime=new Map((twoSnapshot.candles||[]).map(row=>[row.t,row]));
     const changed=closedPairs.filter(row=>{const old=byTime.get(row.t);return !old||old.o!==row.o||old.h!==row.h||old.l!==row.l||old.c!==row.c||old.v!==row.v});
     if(changed.length)await write(twoKey,changed,twoSnapshot.historyBoundaryReached===true,"websocket-hourly-aggregation");
     if(contract===sourceContract&&timeframe==="2H")twoHourHourly=hourlyRows.slice(-12);
     if(changed.length||contract===sourceContract&&timeframe==="2H"){
      const persistedTwo=changed.length?await read(twoKey):twoSnapshot;
      let twoEma=null;
      if(changed.length){
       const twoResult=await updateEmaCache(twoKey,persistedTwo.candles);
       if(twoResult.status==="failed")throw new Error("2H EMA persistence failed after global 1H subscription update");
       twoEma=twoResult.values||null;
       if(twoResult.updated&&contract===sourceContract&&timeframe==="2H"&&!twoEma){const twoDB=await getDB();twoEma=twoDB?await readEmaSeries(twoKey,persistedTwo.candles,twoDB):null}
      }else if(contract===sourceContract&&timeframe==="2H"){
       const twoDB=await getDB();
       twoEma=twoDB?await readEmaSeries(twoKey,persistedTwo.candles,twoDB):null;
      }
      if(contract===sourceContract&&timeframe==="2H"){
       candles=retainActiveRows(sourceContract,"2H",persistedTwo.candles);loadedKey=twoKey;
       complete=isHistorySnapshotVerified(persistedTwo,candles,"2H");
       render(candles,selection,"2H",twoEma||null);
      }
     }

    }
    onState({status:"realtime-write-verified",key,candleCount:snapshot.candles.length,
     emaVerified:emaResult.updated,emaDeferred:emaResult.deferred,renderedFromIndexedDB:true});
   }catch(error){
    const message=String(error?.message||error);
    onState({status:"realtime-write-verification-failed",key,error:message,repairRequired:true});
    void queueEmaRepair(key,error);if(!cacheRetryTimer)markDBUnavailable(error);
   }
  }));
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
 async function latest(c,n,tf){if(tf==="2H"){const count=Math.min(2000,Math.max(4,n*2+2)),u=API+"/candlesticks?contract="+encodeURIComponent(c)+"&interval=1h&limit="+count,source=await request(u,"1H","latest",keyOf(c,"1H"));return merge(aggregate2H(source),aggregate2HLive(source))}const timezone=tf==="D"?"&timezone=utc8":"";const u=API+"/candlesticks?contract="+encodeURIComponent(c)+"&interval="+INTERVALS[tf]+"&limit="+n+timezone;return merge(await request(u,tf,"latest",keyOf(c,tf)))}

 async function range(c,tf,from,to){
  let rows=[];
  if(tf==="2H"){
   for(const window of twoHourRangeWindows(from,to)){
    if(!canWork())return rows;
    const u=API+"/candlesticks?contract="+encodeURIComponent(c)+"&interval=1h&from="+window.from+"&to="+window.to,part=await request(u,"1H","history",keyOf(c,"1H"));
    if(!canWork())return rows;
    if(!part.length)throw new Error("Gate history gap could not be filled");
    rows=merge(rows,aggregate2H(part));
   }
  }else{
   const step=MS[tf]/1000;let cursor=Math.max(0,from);
   while(cursor<=to&&canWork()){
    const end=Math.min(to,cursor+(PAGE-1)*step),timezone=tf==="D"?"&timezone=utc8":"",u=API+"/candlesticks?contract="+encodeURIComponent(c)+"&interval="+INTERVALS[tf]+"&from="+cursor+"&to="+end+timezone,part=await request(u,tf,"history",keyOf(c,tf));
    if(!canWork())return rows;
    if(!part.length)throw new Error("Gate history gap could not be filled");
    rows=merge(rows,part);
    const next=part[part.length-1].t+step;
    if(next<=cursor)throw new Error("Gate gap repair pagination stalled");
    cursor=next;
   }
  }
  if(canWork())assertRangeCoverage(rows,tf,from,to);
  return rows;
 }
 function isActive(c,tf){return !stopped&&c===contract&&tf===timeframe}
 function retainActiveRows(c,tf,rows){
  const key=keyOf(c,tf);if(!isActive(c,tf)||loadedKey!==key)return merge(rows);
  const existing=merge(candles),incoming=merge(rows),byTime=new Map(existing.map(row=>[row.t,row])),latestTime=existing.at(-1)?.t;
  for(const row of incoming){const prior=byTime.get(row.t);if(!prior||row.t===latestTime&&candleSourceWins(row,prior))byTime.set(row.t,row)}
  return [...byTime.values()].sort((a,b)=>a.t-b.t);
 }
 let displayedEmaKey=null;
 function render(rows,token=selection,tf=timeframe,emaValues=null,deferEma=false,preserveViewport=true){if(stopped||token!==selection||tf!==timeframe)return;void deferEma;if(loadedKey===keyOf(contract,tf)&&candles.length)rows=retainActiveRows(contract,tf,rows);const w=frame?.contentWindow;if(!w)return;const live=tf==="2H"?aggregate2HLive(twoHourHourly):[],displayRows=live.length?merge(rows.filter(row=>row.t!==live[0].t),live):rows,emaRows=emaCandlesForRender(rows,displayRows,live.length>0),hasEma=!!emaValues&&typeof emaValues==="object"&&!Array.isArray(emaValues),seriesKey=keyOf(contract,tf),sameEmaSeries=displayedEmaKey===seriesKey,preserveExisting=!hasEma&&sameEmaSeries;w.setCandles?.(displayRows,{preserveViewport});if(hasEma){w.setVegasEmaCandles?.(emaRows,emaValues,false);displayedEmaKey=seriesKey}else{if(!sameEmaSeries){w.setVegasEmaCandles?.([],{},false);displayedEmaKey=seriesKey}w.setVegasEmaCandles?.(emaRows,null,preserveExisting)}w.setHistoryStatus?.(symbol,displayRows.length,complete,complete?"ready":"loading","",tf)}
 async function repairGaps(c,tf,source){
  let rows=source,guard=0;const key=keyOf(c,tf);
  while(canWork()&&guard++<10000){
   const gap=findCandleGaps(rows,tf)[0];
   if(!gap)break;
   if(gap.misaligned||gap.missingCount<1)throw new Error("Gate history contains misaligned candle timestamps");
   const added=await range(c,tf,gap.from,gap.to);
   if(!canWork())return rows;
   const next=merge(rows,added);
   if(next.length===rows.length)throw new Error("Gate history gap remains unresolved");
   await write(key,added,false);if(dbRetryAt>Date.now())return rows;
   rows=normalize((await read(key)).candles||[],tf);
   if(isActive(c,tf)){candles=retainActiveRows(c,tf,rows);loadedKey=keyOf(c,tf);complete=false}
  }
  if(guard>=10000)throw new Error("Gate history gap repair limit reached");
  if(!canWork())return rows;
  if(rows.length){
   const step=MS[tf]/1000,expected=expectedLatestCandleTimestamp(tf),last=rows[rows.length-1].t;
   if(last<expected){
    const from=last+step,to=expected+step-1;
    const added=await range(c,tf,from,to);
    if(!canWork())return rows;
    const next=merge(rows,added);
    if(next.length===rows.length||next[next.length-1].t<expected)throw new Error("Gate latest candle gap could not be filled");
    await write(key,added,false,"latest-tail-repaired");
    rows=normalize((await read(key)).candles||[],tf);
    if(isActive(c,tf)){candles=retainActiveRows(c,tf,rows);loadedKey=keyOf(c,tf);complete=false}
   }
  }
  // Re-scan the complete merged series after tail repair; newly appended rows can expose an earlier gap.
  let finalGuard=0;
  while(canWork()&&finalGuard++<10000){
   const gap=findCandleGaps(rows,tf)[0];
   if(!gap)break;
   if(gap.misaligned||gap.missingCount<1)throw new Error("Gate history contains misaligned candle timestamps");
   const added=await range(c,tf,gap.from,gap.to);
   if(!canWork())return rows;
   const next=merge(rows,added);
   if(next.length===rows.length)throw new Error("Gate history gap remains unresolved");
   await write(key,added,false);
   rows=normalize((await read(key)).candles||[],tf);
   if(dbRetryAt>Date.now())return rows;
  }
  if(finalGuard>=10000)throw new Error("Gate final continuity verification limit reached");
  if(!canWork())return rows;
  if(rows.some(row=>!isValidCandle(row,tf))||findCandleGaps(rows,tf).length)throw new Error("Gate final candle continuity verification failed");
  if(!hasLatestCoverage(rows,tf))throw new Error("Gate latest candle coverage is stale or incomplete");
  return rows
 }
 function current(token=selection){return !stopped&&token===selection}
 async function updateLatest(c,tf,token,force=false,initialSnapshot=null){
  const key=keyOf(c,tf),last=latestCheckedAt.get(key)||0;
  if(!force&&Date.now()-last<60000)return true;
  if(latestJobs.has(key))return latestJobs.get(key);
  const job=(async()=>{
   const cached=initialSnapshot||await read(key);if(!canWork())return false;
   const freshRows=await latest(c,cached.candles?.length?3:PAGE,tf);if(!freshRows.length)throw new Error("Latest market data request returned empty");if(!canWork())return false;
   const latestPersisted=await read(key),base=merge(isActive(c,tf)&&loadedKey===key?candles:cached.candles,latestPersisted.candles);
   const merged=merge(base,freshRows);
   await write(key,merged,cached.historyBoundaryReached===true,"latest-data-updated-independent");

    // The runtime delegates full-history pagination, not latest-tail integrity.
    // Every REST refresh must still close gaps between this device's cached tail and Gate's latest candle.
    try{
     const repaired=await repairGaps(c,tf,merged);
     if(!canWork())return true;
     if(!hasLatestCoverage(repaired,tf)||findCandleGaps(repaired,tf).length)throw new Error("Latest Gate candle continuity verification failed");
     await write(key,[],cached.historyBoundaryReached===true,"latest-verified");
     const persisted=await read(key),persistedRows=normalize(persisted.candles,tf);
     if(!hasLatestCoverage(persistedRows,tf)||findCandleGaps(persistedRows,tf).length||!areCandleSeriesEqual(persistedRows,repaired,tf)){
      throw new Error("Persisted latest K-line verification failed");
     }
     const emaResult=await updateEmaCache(key,persistedRows);
     if(emaResult.status==="failed"){
      const fallback=await read(key);
      if(fallback.cacheMode!=="memory")throw new Error("Latest K-line was saved but EMA persistence failed");
      if(isActive(c,tf)&&current(token)){candles=retainActiveRows(c,tf,fallback.candles||persistedRows);loadedKey=key;render(candles,token,tf,null);}
      onState({symbol,contract:c,timeframe:tf,count:persistedRows.length,status:"latest-gap-repaired",cacheMode:"memory",durable:false,emaVerified:false,repairPending:true});
      return true;
     }
     const activeSeries=isActive(c,tf)&&current(token),db=activeSeries?await getDB():null,verifiedEma=emaResult.updated&&db?await verifyLatestEma(key,persistedRows,db):null;if(activeSeries&&emaResult.updated&&!verifiedEma)throw new Error("Active EMA display read failed after latest refresh");latestCheckedAt.set(key,Date.now());failed.delete(key);retryAttempts.delete(key);retryDueAt.delete(key);try{await clearRepairTask(key)}catch(error){onState({status:"repair-task-cleanup-failed",key,error:String(error?.message||error)})}
     if(isActive(c,tf)&&current(token)){
      candles=retainActiveRows(c,tf,persistedRows);loadedKey=key;complete=isHistorySnapshotVerified(persisted,persistedRows,tf);
      render(candles,token,tf,verifiedEma||null);
     }
     const emaReady=!!verifiedEma;
      onState({symbol,contract:c,timeframe:tf,count:persistedRows.length,historyComplete:complete,status:"latest-gap-repaired",emaVerified:emaReady,emaDeferred:emaResult.deferred||!emaReady});
    }catch(error){
     const message=String(error?.message||error),attempt=(retryAttempts.get(key)||0)+1;
     retryAttempts.set(key,attempt);retryDueAt.set(key,Date.now()+historyRetryDelay(attempt));failed.set(key,message);
     await write(key,[],cached.historyBoundaryReached===true,"history-gap-pending",message);
     try{await persistRepairTask(key,message,attempt)}catch(persistError){onState({status:"repair-task-persist-failed",key,error:String(persistError?.message||persistError)})}
     scheduleLatestRepairRetry();
     if(isActive(c,tf)&&current(token))onState({symbol,contract:c,timeframe:tf,status:"history-gap-pending",error:message});
     return false;
    }
    onState({symbol,contract:c,timeframe:tf,count:merged.length,historyComplete:complete,status:"latest-data-updated"});
    return true;
  })().catch(async error=>{
   const message=String(error?.message||error);
   try{const snapshot=await read(key);await write(key,snapshot.candles,false,"history-gap-pending",message)}catch(_){}
   const attempt=(retryAttempts.get(key)||0)+1,nextRetryAt=Date.now()+historyRetryDelay(attempt);
   retryAttempts.set(key,attempt);retryDueAt.set(key,nextRetryAt);failed.set(key,message);
   try{await persistRepairTask(key,message,attempt)}catch(persistError){onState({status:"repair-task-persist-failed",key,error:String(persistError?.message||persistError)})}
   scheduleLatestRepairRetry();
   if(isActive(c,tf)&&current(token))onState({symbol,contract:c,timeframe:tf,status:"latest-refresh-failed",error:message});
   return false;
  }).finally(()=>latestJobs.delete(key));
  latestJobs.set(key,job);return job;
 }
 async function ingestRealtime(nextContract,tf,rawRows){
  if(stopped||!canWork()||!nextContract||!["1H","4H","8H","D"].includes(tf))return false;
  // Gate WS exposes a native 1d feed without a timezone selector. Use its updates
  // as a realtime trigger, then fetch the native UTC+8 daily candle via REST;
  // never relabel a UTC0 daily OHLCV bar as a UTC+8 candle.
  if(tf==="D"){
   const token=contract===nextContract&&timeframe==="D"?selection:null;
   void updateLatest(nextContract,"D",token,false).catch(error=>onState({contract:nextContract,timeframe:"D",status:"daily-native-refresh-failed",error:String(error?.message||error)}));
   return true;
  }
  const normalized=normalize(rawRows,tf);
  if(!normalized.length)return false;
  const receivedAt=sourceTimestamp(),incoming=normalized.map(row=>({...row,_wsReceivedAt:receivedAt}));
  const key=keyOf(nextContract,tf);
  // Paint subscribed candles before IndexedDB persistence and EMA work.
  if(contract===nextContract&&timeframe===tf){
   candles=loadedKey===key?retainActiveRows(nextContract,tf,merge(candles,incoming)):merge(incoming);
   loadedKey=key;
   render(candles,selection,tf,null,false,true);
  }else if(tf==="1H"&&contract===nextContract&&timeframe==="2H"){
   twoHourHourly=merge(twoHourHourly,incoming).slice(-12);
   if(loadedKey===keyOf(nextContract,timeframe)&&candles.length)render(candles,selection,timeframe,null,false,true);
  }
  scheduleWrite(key,incoming,false,"websocket-global-update");
  return true;
 }
 async function reconcileBackfillUpdate(nextContract,tf){
  if(!nextContract||!TIMEFRAMES.includes(tf))throw new Error("Invalid backfill cache handoff");
  const key=keyOf(nextContract,tf),snapshot=await read(key),rows=merge(snapshot.candles||[]);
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
   candles=retainActiveRows(nextContract,tf,rows);loadedKey=key;complete=isHistorySnapshotVerified(snapshot,rows,tf);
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
  try{
   // Paint volatile device-local cache before opening IndexedDB.
   const volatileRows=merge(memoryCache.get(key)?.candles||[]);
   if(volatileRows.length){candles=volatileRows;loadedKey=key;complete=false;render(candles,token,tf,null,false,false)}
   // Keep the currently painted series intact while the selected series is read from IndexedDB.
   // A confirmed empty cache is cleared only after that read completes.
   // IndexedDB is the durable cache and is merged with any newer volatile updates when ready.
   const [cached,displayDB]=await Promise.all([read(key),getDB()]);if(!current(token)||!canWork())return false;
   const cachedRows=merge(cached.candles);
   if(cachedRows.length){
    candles=merge(cachedRows,volatileRows,sameSelectedSeries?candles:[]);
    loadedKey=key;
   }else if(!sameSelectedSeries&&!volatileRows.length){
    candles=[];loadedKey=key;complete=false;
    render([],token,tf,null,false,false);
   }
   complete=cachedRows.length?isHistorySnapshotVerified(cached,cachedRows,tf):(sameSelectedSeries?previousComplete:false);
   onState({symbol,contract,timeframe,count:cachedRows.length,historyComplete:complete,status:"cache-loaded"});
   if(cachedRows.length)render(candles,token,tf,null,false,false);

   // EMA cache is read in parallel with the K-line cache; verification or repair never
   // blocks the first paint or the live subscription path.
   void restoreEmaRepairTasks().catch(error=>onState({status:"ema-repair-task-recovery-failed",error:String(error?.message||error)}));
   if(cachedRows.length){
    void (async()=>{
     try{
      const displayRows=normalize(cachedRows,tf);
      let cachedEma=displayDB?await readEmaDisplayCache(key,displayRows,displayDB):null;
      if(cachedEma&&current(token)&&canWork()&&loadedKey===key&&sameEmaSourceRows(candles,displayRows,tf)){
       onState({status:"ema-cache-display-ready",key,candleCount:displayRows.length,source:"indexeddb",verified:"metadata-and-shape"});
       render(candles,token,tf,cachedEma,false,false);
      }
      // Full signatures, source compatibility and rebuilds run only after cached EMA is painted.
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
      const oneKey=keyOf(c,"1H"),hourlyLatest=await latest(c,8,"1H");
      if(!current(token)||!canWork())return;
      await write(oneKey,hourlyLatest,false,"two-hour-live-seed");
      const oneSnapshot=await read(oneKey),hourlyRows=merge(oneSnapshot.candles);
      twoHourHourly=hourlyRows.slice(-12);
      const emaResult=await updateEmaCache(oneKey,oneSnapshot.candles);
      if(emaResult.status==="failed")throw new Error("1H EMA cache failed during 2H live seed");
      if(loadedKey===key&&candles.length)render(candles,token,tf);
     }catch(error){onState({symbol,contract:c,timeframe:tf,status:"2h-live-seed-failed",error:String(error?.message||error)})}
    })();
   }
   // Latest-tail refresh starts only after the cached series has painted.
   void restoreRepairTasks().then(()=>scheduleLatestRepairRetry()).catch(error=>onState({status:"repair-task-recovery-failed",error:String(error?.message||error)}));
   try{await updateLatest(c,tf,token,true,cached)}catch(error){onState({symbol,contract:c,timeframe:tf,status:"latest-refresh-failed",error:String(error?.message||error)})}
   if(!current(token)||!canWork())return false;
   return loadedKey===key&&candles.length>0;
  }catch(e){
   if(current(token))onState({symbol,contract,timeframe,count:candles.length,historyComplete:complete,status:"cache-read-failed",error:String(e?.message||e)});
   return false;
  }
 }
 async function refresh(){if(stopped||!contract||!canWork())return false;return updateLatest(contract,timeframe,selection,true)}
 async function createLocalInventory(){
  const plan=buildPatrolPlan(instruments,symbol,timeframe),inventory=new Map();
  for(let offset=0;offset<plan.length;offset+=8){
   if(!canWork())throw new Error("Local K-line inventory interrupted");
   const batch=plan.slice(offset,offset+8),snapshots=await Promise.all(batch.map(task=>read(task.key)));
   for(let i=0;i<batch.length;i++)inventory.set(batch[i].key,snapshots[i]);
  }
  onState({status:"local-cache-inventory-ready",total:plan.length,readSeries:inventory.size,deviceLocal:true});
  return inventory;
 }
 let allSeriesRefreshPromise=null,refreshAllRequested=false,latestPatrolOffset=0;
 async function refreshAll(inventory=null,options={}){
  if(stopped||!canWork())return {total:0,updated:0,failed:0,skipped:true};
  if(allSeriesRefreshPromise){refreshAllRequested=true;return allSeriesRefreshPromise;}
  const basePlan=buildPatrolPlan(instruments,symbol,timeframe),offset=basePlan.length?latestPatrolOffset%basePlan.length:0;
  const plan=basePlan.slice(offset).concat(basePlan.slice(0,offset));
  const job=(async()=>{
   let cursor=0,processed=0,updated=0,failed=0;const finishedIndexes=new Set();
   onState({status:"latest-patrol-started",total:plan.length,concurrency:2});
   const worker=async()=>{
    while(cursor<plan.length&&canWork()&&!stopped){
     const taskIndex=cursor++,task=plan[taskIndex];
     let ok=false;
     try{
      ok=options.force!==true&&Date.now()-(latestCheckedAt.get(task.key)||0)<60000?true:await updateLatest(task.contract,task.timeframe,null,true,inventory?.get(task.key)||null);
     }catch(error){ok=false;onState({status:"latest-patrol-series-failed",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,error:String(error?.message||error)})}
     if(ok)updated++;else failed++;
     if(canWork()){processed++;finishedIndexes.add(taskIndex)}
     onState({status:"latest-patrol-progress",symbol:task.symbol,timeframe:task.timeframe,completed:processed,total:plan.length,updated,failed});
    }
   };
   await Promise.all(Array.from({length:Math.min(2,plan.length)},worker));
   let completedPrefix=0;while(finishedIndexes.has(completedPrefix))completedPrefix++;
   latestPatrolOffset=(offset+completedPrefix)%Math.max(1,basePlan.length);
   const result={total:plan.length,updated,failed,interrupted:completedPrefix<plan.length||!canWork()};
   onState({status:"latest-patrol-finished",...result});
   return result;
  })().finally(()=>{if(allSeriesRefreshPromise===job)allSeriesRefreshPromise=null;if(refreshAllRequested&&canWork()&&!stopped){refreshAllRequested=false;queueMicrotask(()=>{if(canWork()&&!stopped)void refreshAll()})}});
  allSeriesRefreshPromise=job;
  return job;
 }
 function suspend(){paused=true;refreshAllRequested=false;if(emaRepairTimer){clearTimeout(emaRepairTimer);emaRepairTimer=0;emaRepairTimerDue=0}if(latestRepairTimer){clearTimeout(latestRepairTimer);latestRepairTimer=0}if(cacheRetryTimer){clearTimeout(cacheRetryTimer);cacheRetryTimer=0}for(const controller of requestControllers)controller.abort("page-hidden");void flushPendingWrites()}
 function resume(){
  if(stopped||isHidden())return false;
  paused=false;
  void restoreEmaRepairTasks().then(()=>scheduleEmaRepair(0)).catch(error=>onState({status:"ema-repair-task-recovery-failed",error:String(error?.message||error)}));
  if(contract){
   const resumeSymbol=symbol,resumeContract=contract,resumeTimeframe=timeframe;
   const pending=latestJobs.get(keyOf(resumeContract,resumeTimeframe));
   if(pending)return pending.finally(()=>canWork()&&contract===resumeContract&&timeframe===resumeTimeframe?select(resumeSymbol,resumeContract,resumeTimeframe):false);
   return select(resumeSymbol,resumeContract,resumeTimeframe);
  }
  return false;
 }
 function destroy(){if(stopped)return;stopped=true;paused=true;if(emaRepairTimer){clearTimeout(emaRepairTimer);emaRepairTimer=0;emaRepairTimerDue=0}if(latestRepairTimer){clearTimeout(latestRepairTimer);latestRepairTimer=0}if(cacheRetryTimer){clearTimeout(cacheRetryTimer);cacheRetryTimer=0}selection++;for(const controller of requestControllers)controller.abort("controller-destroyed");void flushPendingWrites()}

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
 return Object.freeze({select,refresh,createLocalInventory,refreshAll,ingestRealtime,reconcileBackfillUpdate,resume,suspend,destroy,exportDiagnostics,get state(){const key=keyOf(contract,timeframe);return Object.freeze({symbol,contract,timeframe,count:candles.length,oldestTimestamp:candles[0]?.t??null,newestTimestamp:candles.at(-1)?.t??null,dataReady:loadedKey===key,historyComplete:complete})}});
}
