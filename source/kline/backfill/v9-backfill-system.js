import { aggregate2H, buildPatrolPlan, expectedLatestCandleTimestamp, findCandleGaps, isValidCandle, twoHourRangeWindows } from "../gate-kline-controller.js?v=v9-local-kline-20261203-19";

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
  const raw=Array.isArray(r)?{t:r[0],v:r[1],c:r[2],h:r[3],l:r[4],o:r[5]}:r;
  const row={t:Number(raw.t),o:Number(raw.o),h:Number(raw.h),l:Number(raw.l),c:Number(raw.c),v:Number(raw.v)};
  if(Number.isSafeInteger(row.t)&&row.t>0&&(row.t-off)%step===0&&[row.o,row.h,row.l,row.c,row.v].every(Number.isFinite)&&row.o>0&&row.h>=Math.max(row.o,row.c)&&row.l<=Math.min(row.o,row.c)&&row.h>=row.l&&row.v>=0)map.set(row.t,row);
 }
 return [...map.values()].sort((a,b)=>a.t-b.t);
};
const merge=(...groups)=>{const m=new Map();for(const rows of groups)for(const r of rows||[])m.set(r.t,r);return [...m.values()].sort((a,b)=>a.t-b.t)};
const mergePreserve=(existing,incoming,tf)=>{const map=new Map(normalize(existing,tf).map(row=>[row.t,row]));for(const row of normalize(incoming,tf))if(!map.has(row.t))map.set(row.t,row);return [...map.values()].sort((a,b)=>a.t-b.t)};
const aggregateComplete2H=rows=>aggregate2H(rows);

const openDB=(name,version,upgrade)=>new Promise((resolve,reject)=>{const req=indexedDB.open(name,version);req.onupgradeneeded=()=>upgrade(req.result);req.onsuccess=()=>{req.result.onversionchange=()=>req.result.close();resolve(req.result)};req.onerror=()=>reject(req.error||new Error(name+" open failed"));req.onblocked=()=>reject(new Error(name+" upgrade blocked"))});
function openBackfillDB(){return openDB(BACKFILL_DB,BACKFILL_VERSION,db=>{if(!db.objectStoreNames.contains(TASKS))db.createObjectStore(TASKS,{keyPath:"id"});if(!db.objectStoreNames.contains(STAGING)){const s=db.createObjectStore(STAGING,{keyPath:"id"});s.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains(LOCKS))db.createObjectStore(LOCKS,{keyPath:"id"})})}
function openMarketDB(){return openDB(MARKET_DB,MARKET_VERSION,db=>{if(!db.objectStoreNames.contains(ROWS)){const s=db.createObjectStore(ROWS,{keyPath:"id"});s.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains(META))db.createObjectStore(META,{keyPath:"id"});if(!db.objectStoreNames.contains("emaRows")){const s=db.createObjectStore("emaRows",{keyPath:"id"});s.createIndex("series","series",{unique:false})}if(!db.objectStoreNames.contains("candles"))db.createObjectStore("candles",{keyPath:"id"})})}
function readAll(db,store,index,key){return new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([store],"readonly")}catch(e){reject(e);return}const source=index?tx.objectStore(store).index(index):tx.objectStore(store),req=index?source.getAll(key):source.getAll();req.onsuccess=()=>resolve(req.result||[]);req.onerror=()=>reject(req.error||tx.error);tx.onabort=()=>reject(tx.error||new Error("IndexedDB read aborted"))})}
function readOne(db,store,key){return new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([store],"readonly")}catch(e){reject(e);return}const req=tx.objectStore(store).get(key);req.onsuccess=()=>resolve(req.result||null);req.onerror=()=>reject(req.error||tx.error);tx.onabort=()=>reject(tx.error||new Error("IndexedDB read aborted"))})}
function writeTask(db,task){return new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([TASKS],"readwrite")}catch(e){reject(e);return}const record={...task,id:task.id||task.key||keyOf(task.contract,task.timeframe)};if(!record.id){reject(new Error("Backfill task missing stable key: "+JSON.stringify(task)));try{tx.abort()}catch(_){}return}tx.objectStore(TASKS).put(record);tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Backfill task save failed"))})}
function request(url,signal){
 return (async()=>{let last;for(let attempt=0;attempt<5;attempt++){if(signal?.aborted)throw new Error("Backfill request aborted");const controller=new AbortController(),timer=setTimeout(()=>controller.abort("timeout"),15000);const abort=()=>controller.abort(signal.reason||"paused");signal?.addEventListener("abort",abort,{once:true});if(signal?.aborted)abort();try{const res=await fetch(url,{cache:"no-store",headers:{Accept:"application/json"},signal:controller.signal});if(res.status===408||res.status===429||res.status>=500){const e=new Error("Gate HTTP "+res.status);e.retryable=true;e.retryAfter=res.headers?.get?.("Retry-After");throw e}if(!res.ok)throw new Error("Gate HTTP "+res.status);const body=await res.json();if(!Array.isArray(body))throw new Error("Gate returned non-array candlesticks");return body}catch(e){last=e;if(signal?.aborted)throw e;const retryable=e.retryable||e instanceof TypeError||controller.signal.aborted;if(!retryable||attempt===4)throw e;const n=Number(e.retryAfter),date=Date.parse(e.retryAfter||"");const delay=Number.isFinite(n)&&n>0?Math.min(30000,n*1000):Number.isFinite(date)?Math.max(0,Math.min(30000,date-Date.now())):Math.min(8000,1000*2**attempt);await new Promise(r=>setTimeout(r,delay))}finally{clearTimeout(timer);signal?.removeEventListener("abort",abort)}}throw last||new Error("Gate request failed")})()
}
function urlFor(contract,tf,from,to,limit){
 const interval=INTERVAL[tf],timezone=tf==="D"?"&timezone=utc8":"";
 let q="?contract="+encodeURIComponent(contract)+"&interval="+interval;
 if(from!==undefined)q+="&from="+from;
 if(to!==undefined)q+="&to="+to;
 if(limit!==undefined)q+="&limit="+limit;
 return API+"/candlesticks"+q+timezone;
}
async function fetchRows(contract,tf,signal,from,to,limit){
 if(tf!=="2H")return normalize(await request(urlFor(contract,tf,from,to,limit),signal),tf);
 if(from===undefined){const hourly=normalize(await request(urlFor(contract,"1H",undefined,undefined,Math.min(PAGE,Math.max(4,(limit||3)*2+2))),signal),"1H");return aggregateComplete2H(hourly)}
 const hourly=normalize(await request(urlFor(contract,"1H",from,to),signal),"1H");return normalize(aggregateComplete2H(hourly),"2H");
}
function assertCoverage(rows,tf,from,to){
 const step=STEP[tf],off=offset(tf),present=new Set(rows.map(r=>r.t));
 const first=Math.ceil((from-off)/step)*step+off;
 for(let t=first;t<=to;t+=step)if(!present.has(t))throw new Error("Gate range incomplete at "+t);
}
async function fetchRange(contract,tf,from,to,signal){
 const rows=[];if(to<from)return rows;
 if(tf==="2H"){
  for(const w of twoHourRangeWindows(from,to)){const hourly=normalize(await request(urlFor(contract,"1H",w.from,w.to),signal),"1H");const part=aggregateComplete2H(hourly);rows.push(...part)}
 }else{
  const step=STEP[tf];let cursor=from;
  while(cursor<=to){const end=Math.min(to,cursor+(PAGE-1)*step),part=normalize(await request(urlFor(contract,tf,cursor,end),signal),tf);if(!part.length)throw new Error("Gate history gap could not be filled");rows.push(...part);const next=part.at(-1).t+step;if(next<=cursor)throw new Error("Gate range pagination stalled");cursor=next}
 }
 const result=merge(rows);assertCoverage(result,tf,from,to);return result;
}
async function stageAndMerge(backDB,marketDB,key,tf,rows,metaPatch={}){
 const valid=normalize(rows,tf);
 await new Promise((resolve,reject)=>{let tx;try{tx=backDB.transaction([STAGING],"readwrite")}catch(e){reject(e);return}const s=tx.objectStore(STAGING);for(const row of valid)s.put({id:key+"|"+row.t,series:key,...row});tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Backfill staging failed"))});
 let inserted=0;
 await new Promise((resolve,reject)=>{let tx;try{tx=marketDB.transaction([ROWS,META],"readwrite")}catch(e){reject(e);return}const store=tx.objectStore(ROWS),metaStore=tx.objectStore(META),metaReq=metaStore.get(key);let meta=null,ready=false,pending=valid.length,failed=false;
 const finish=()=>{if(!ready||pending||failed)return;const allReq=store.index("series").getAll(key);allReq.onsuccess=()=>{const all=allReq.result||[],valid=all.filter(row=>isValidCandle(row,tf)).sort((a,b)=>a.t-b.t);for(const row of all)if(!isValidCandle(row,tf))store.delete(row.id);metaStore.put({...meta,id:key,source:"Gate USDT perpetual",schemaVersion:3,updatedAt:Date.now(),candleCount:valid.length,oldestTimestamp:valid[0]?.t??null,newestTimestamp:valid.at(-1)?.t??null,cacheMode:"indexeddb",...metaPatch})};allReq.onerror=()=>{failed=true;try{tx.abort()}catch(_){}}};
 metaReq.onsuccess=()=>{meta=metaReq.result||{};ready=true;for(const row of valid){const id=key+"|"+row.t,req=store.get(id);req.onsuccess=()=>{if(!req.result||!isValidCandle(req.result,tf)){store.put({id,series:key,...row});inserted++}pending--;finish()};req.onerror=()=>{failed=true;try{tx.abort()}catch(_){}}}if(!valid.length)finish()};metaReq.onerror=()=>{failed=true;try{tx.abort()}catch(_){}};tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("K-line merge transaction failed"))});
 await new Promise((resolve,reject)=>{let tx;try{tx=backDB.transaction([STAGING],"readwrite")}catch(e){reject(e);return}const s=tx.objectStore(STAGING);for(const row of valid)s.delete(key+"|"+row.t);tx.oncomplete=resolve;tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Staging cleanup failed"))});
 return inserted;
}
async function removeUnpairedTwoHourRows(marketDB,key,validTimes){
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
async function verifyTwoHourSources(plan,backDB,marketDB,emit,failed){
 const contracts=[...new Set(plan.map(task=>task.contract))];
 for(const contract of contracts){
  const oneKey=keyOf(contract,"1H"),twoKey=keyOf(contract,"2H");
  const [oneRaw,twoRaw,oneTask,oneMeta]=await Promise.all([readAll(marketDB,ROWS,"series",oneKey),readAll(marketDB,ROWS,"series",twoKey),readOne(backDB,TASKS,oneKey),readOne(marketDB,META,oneKey)]);
  const hourly=normalize(oneRaw.map(({id,series,...row})=>row),"1H"),expected=normalize(aggregateComplete2H(hourly),"2H"),expectedTimes=new Set(expected.map(row=>row.t));
  let removedUnpairedRows=0;
  if(oneTask?.status==="completed"&&oneMeta?.historyComplete===true)removedUnpairedRows=await removeUnpairedTwoHourRows(marketDB,twoKey,expectedTimes);
  const twoRows=removedUnpairedRows?await readAll(marketDB,ROWS,"series",twoKey):twoRaw;
  const actual=normalize(twoRows.map(({id,series,...row})=>row),"2H");
  const byTime=new Map(actual.map(row=>[row.t,row]));let missingOrExtra=0,mismatches=0;
  for(const row of expected){const found=byTime.get(row.t);if(!found){missingOrExtra++;continue}if(found.o!==row.o||found.h!==row.h||found.l!==row.l||found.c!==row.c||found.v!==row.v)mismatches++}
  for(const row of actual)if(!expectedTimes.has(row.t))missingOrExtra++;
  const verified=hourly.length>0&&actual.length>0&&missingOrExtra===0&&mismatches===0,task=await readOne(backDB,TASKS,twoKey);
  if(!verified&&task){const attempt=(task.attempt||0)+1,message="2H/1H source mismatch: missingOrExtra="+missingOrExtra+", OHLCV="+mismatches;await writeTask(backDB,{id:task.key,...task,status:"failed",attempt,nextRetryAt:Date.now()+retryDelay(attempt),lastError:message,updatedAt:Date.now()});failed.push(twoKey);await stageAndMerge(backDB,marketDB,twoKey,"2H",[],{historyComplete:false,latestGapStatus:"pending",requestStatus:"two-hour-source-verification-failed",lastError:message})}
  emit({status:"backfill-two-hour-source-check",contract,verified,oneHourRows:hourly.length,twoHourRows:actual.length,expectedRows:expected.length,removedUnpairedRows,missingOrExtra,mismatches});
 }
}
function lockRequest(db,mode,work){return new Promise((resolve,reject)=>{let tx;try{tx=db.transaction([LOCKS],mode)}catch(e){reject(e);return}work(tx.objectStore(LOCKS));tx.oncomplete=()=>resolve(true);tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Backfill lease transaction failed"))})}
function acquireLease(db,owner){return new Promise((resolve,reject)=>{let tx,acquired=false;try{tx=db.transaction([LOCKS],"readwrite")}catch(e){reject(e);return}const store=tx.objectStore(LOCKS),req=store.get("global");req.onsuccess=()=>{const current=req.result;if(current&&current.expiresAt>Date.now()&&current.owner!==owner)return;acquired=true;store.put({id:"global",owner,expiresAt:Date.now()+60000})};req.onerror=()=>{try{tx.abort()}catch(_){}};tx.oncomplete=()=>resolve(acquired);tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Backfill lease acquisition failed"))})}
function renewLease(db,owner){return new Promise((resolve,reject)=>{let tx,renewed=false;try{tx=db.transaction([LOCKS],"readwrite")}catch(e){reject(e);return}const store=tx.objectStore(LOCKS),req=store.get("global");req.onsuccess=()=>{if(req.result?.owner===owner){store.put({id:"global",owner,expiresAt:Date.now()+60000});renewed=true}};req.onerror=()=>{try{tx.abort()}catch(_){}};tx.oncomplete=()=>resolve(renewed);tx.onerror=tx.onabort=()=>reject(tx.error||new Error("Backfill lease renewal failed"))})}
function releaseLease(db,owner){return lockRequest(db,"readwrite",store=>{const req=store.get("global");req.onsuccess=()=>{if(req.result?.owner===owner)store.delete("global")}})}
function retryDelay(attempt){return Math.min(300000,30000*2**Math.min(4,Math.max(0,attempt||0)))}

export function createV9BackfillSystem({instruments=[],onState=()=>{},isHidden=()=>document.hidden}={}){
 let stopped=false,running=false,paused=false,runPromise=null,abort=null,retryTimer=0,lockTimer=0,leaseLost=false;
 const owner=globalThis.crypto?.randomUUID?.()||("v9-backfill-"+Date.now()+"-"+Math.random().toString(36).slice(2));
 const emit=s=>{try{onState(s)}catch(_){}};
 const canWork=()=>!stopped&&!paused&&!leaseLost&&!isHidden();
 async function runTask(task,backDB,marketDB){
  const {symbol,contract,timeframe:tf,key}=task;const staged=await readAll(backDB,STAGING,"series",key);if(staged.length)await stageAndMerge(backDB,marketDB,key,tf,staged.map(({id,series,...row})=>row));let rows=normalize((await readAll(marketDB,ROWS,"series",key)).map(({id,series,...r})=>r),tf),meta=await readOne(marketDB,META,key)||{};
  await stageAndMerge(backDB,marketDB,key,tf,[],{historyComplete:false,latestGapStatus:"pending",requestStatus:"backfill-running"});
  const latest=await fetchRows(contract,tf,abort.signal,undefined,undefined,rows.length?3:PAGE);
  rows=mergePreserve(rows,latest,tf);await stageAndMerge(backDB,marketDB,key,tf,latest);
  let gaps=findCandleGaps(rows,tf),guard=0;
  while(gaps.length&&canWork()&&guard++<10000){const g=gaps[0];if(g.misaligned||g.missingCount<1)throw new Error("Misaligned existing K-line timestamps");const added=await fetchRange(contract,tf,g.from,g.to,abort.signal);if(!added.length)throw new Error("Empty response for internal K-line gap");await stageAndMerge(backDB,marketDB,key,tf,added);rows=mergePreserve(rows,added,tf);gaps=findCandleGaps(rows,tf)}
  if(guard>=10000)throw new Error("Gap repair guard limit reached");
  const expected=expectedLatestCandleTimestamp(tf),step=STEP[tf],last=rows.at(-1)?.t;
  if(last===undefined)throw new Error("Gate returned no candles for "+contract+" "+tf);
  if(last<expected){const tail=await fetchRange(contract,tf,last+step,expected,abort.signal);await stageAndMerge(backDB,marketDB,key,tf,tail);rows=mergePreserve(rows,tail,tf)}
  if(findCandleGaps(rows,tf).length||rows.at(-1).t<expected)throw new Error("Latest/internal gap verification failed");
  let boundary=meta.historyBoundaryReached===true,boundaryStatus=meta.historyBoundaryStatus||"not-yet-confirmed";
  while(!boundary&&canWork()){
   const oldest=rows[0].t;
   if(oldest<=offset(tf)){boundary=true;boundaryStatus="epoch-floor-reached";break}
   let older;
   if(tf==="2H"){
    const from=Math.max(0,oldest-PAGE*STEP["1H"]),to=oldest-1;older=await fetchRows(contract,tf,abort.signal,from,to);
   }else{
    const from=Math.max(0,oldest-PAGE*step),to=oldest-1;older=await fetchRows(contract,tf,abort.signal,from,to);
   }
   if(!older.length){
    const probeFrom=tf==="2H"?Math.max(0,oldest-PAGE*STEP["1H"]):0;
    const probe=await fetchRows(contract,tf,abort.signal,probeFrom,oldest-1);
    if(probe.length){if(probe[0].t>=oldest)throw new Error("Historical pagination did not move backward");await stageAndMerge(backDB,marketDB,key,tf,probe);rows=mergePreserve(rows,probe,tf);continue}
    boundary=true;boundaryStatus="gate-api-empty-page-confirmed";break;
   }
   if(older[0].t>=oldest)throw new Error("Historical pagination did not move backward");
   await stageAndMerge(backDB,marketDB,key,tf,older);rows=mergePreserve(rows,older,tf);
   const inner=findCandleGaps(rows,tf);
   for(const g of inner){if(g.misaligned||g.missingCount<1)throw new Error("Misaligned historical page");const patch=await fetchRange(contract,tf,g.from,g.to,abort.signal);await stageAndMerge(backDB,marketDB,key,tf,patch);rows=mergePreserve(rows,patch,tf)}
  }
  if(!canWork())return {interrupted:true};
  if(findCandleGaps(rows,tf).length||rows.at(-1).t<expected)throw new Error("Final continuity/latest verification failed");
  const persisted=normalize((await readAll(marketDB,ROWS,"series",key)).map(({id,series,...row})=>row),tf),persistedTimes=new Set(persisted.map(row=>row.t));
  if(rows.some(row=>!persistedTimes.has(row.t))||findCandleGaps(persisted,tf).length||persisted.at(-1).t<expected)throw new Error("Persisted K-line merge verification failed");
  const patch={historyBoundaryReached:boundary,historyBoundaryStatus:boundary?boundaryStatus:(meta.historyBoundaryStatus||"not-yet-confirmed"),historyComplete:boundary,latestGapStatus:"clear",requestStatus:boundary?"history-complete-verified":"continuity-verified",lastError:null};
  await stageAndMerge(backDB,marketDB,key,tf,[],patch);
  return {symbol,contract,timeframe:tf,count:rows.length,boundaryReached:boundary};
 }
 async function start(){
  if(stopped||running||isHidden())return runPromise;
  paused=false;running=true;abort=new AbortController();
  runPromise=(async()=>{
   let backDB,marketDB,lease=false;try{
    [backDB,marketDB]=await Promise.all([openBackfillDB(),openMarketDB()]);
    lease=await acquireLease(backDB,owner);if(!lease){emit({status:"backfill-already-running"});retryTimer=setTimeout(()=>{retryTimer=0;void start()},30000);return}
    leaseLost=false;lockTimer=setInterval(()=>{void renewLease(backDB,owner).then(ok=>{if(!ok){leaseLost=true;abort?.abort("lease-lost");emit({status:"backfill-lease-lost"})}}).catch(error=>{leaseLost=true;abort?.abort("lease-error");emit({status:"backfill-lease-error",error:String(error?.message||error)})})},20000);
    const plan=buildPatrolPlan(instruments,"","4H"),existing=await readAll(backDB,TASKS,null);
    const old=new Map(existing.map(t=>[t.id,t]));
    for(const task of plan){const prev=old.get(task.key),waiting=prev?.status==="failed"&&prev.nextRetryAt>Date.now();await writeTask(backDB,{id:task.key,...task,status:waiting?"failed":"pending",attempt:prev?.attempt||0,nextRetryAt:waiting?prev.nextRetryAt:0,updatedAt:Date.now()})}
    const failed=[];
    let cursor=0;
    async function worker(){while(canWork()){const i=cursor++;if(i>=plan.length)return;const task=plan[i],prior=old.get(task.key);if(prior?.status==="failed"&&prior.nextRetryAt>Date.now()){const local=normalize((await readAll(marketDB,ROWS,"series",task.key)).map(({id,series,...row})=>row),task.timeframe),meta=await readOne(marketDB,META,task.key)||{};failed.push(task.key);emit({status:"backfill-series-deferred",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,reason:"retry-backoff",localRows:local.length,gapCount:findCandleGaps(local,task.timeframe).length,latestCovered:local.length>0&&local.at(-1).t>=expectedLatestCandleTimestamp(task.timeframe),historyBoundaryReached:meta.historyBoundaryReached===true,nextRetryAt:prior.nextRetryAt});continue}
      await writeTask(backDB,{id:task.key,...task,status:"running",updatedAt:Date.now()});
      try{const result=await runTask(task,backDB,marketDB);if(result?.interrupted){await writeTask(backDB,{id:task.key,...task,status:"pending",updatedAt:Date.now()});return}await writeTask(backDB,{id:task.key,...task,status:"completed",attempt:0,nextRetryAt:0,updatedAt:Date.now(),result});emit({status:"backfill-series-completed",...result})}
      catch(error){if(!canWork()||abort?.signal.aborted){await writeTask(backDB,{id:task.key,...task,status:"pending",updatedAt:Date.now()});return}const attempt=(prior?.attempt||0)+1,message=String(error?.message||error),nextRetryAt=Date.now()+retryDelay(attempt);failed.push(task.key);await writeTask(backDB,{id:task.key,...task,status:"failed",attempt,nextRetryAt,lastError:message,updatedAt:Date.now()});emit({status:"backfill-series-failed",symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,error:message})}
    }}
    emit({status:"backfill-started",total:plan.length,concurrency:CONCURRENCY});
    await Promise.all(Array.from({length:CONCURRENCY},worker));
    if(canWork())await verifyTwoHourSources(plan,backDB,marketDB,emit,failed);
    emit({status:"backfill-finished",total:plan.length,failed:failed.length,failedKeys:failed,interrupted:!canWork()});
    if(failed.length&&canWork()){const delay=Math.max(1000,Math.min(...failed.map(key=>(old.get(key)?.nextRetryAt||Date.now()+30000)-Date.now())));retryTimer=setTimeout(()=>{retryTimer=0;void start()},delay)}
   }catch(error){emit({status:"backfill-engine-failed",error:String(error?.stack||error?.message||error)})}
   finally{if(lockTimer){clearInterval(lockTimer);lockTimer=0}if(lease&&backDB)try{await releaseLease(backDB,owner)}catch(_){}backDB?.close();marketDB?.close();running=false;abort=null;runPromise=null}
  })();return runPromise;
 }
 async function exportDiagnostics(){
  const db=await openBackfillDB();try{
   const [tasks,staged,lease]=await Promise.all([readAll(db,TASKS,null),readAll(db,STAGING,null),readOne(db,LOCKS,"global")]);
   const statusCounts={pending:0,running:0,completed:0,failed:0};for(const task of tasks)statusCounts[task.status]=(statusCounts[task.status]||0)+1;
   return {generatedAt:new Date().toISOString(),database:BACKFILL_DB,databaseVersion:BACKFILL_VERSION,expectedSeries:instruments.length*TF.length,totalTasks:tasks.length,statusCounts,stagedRows:staged.length,activeLease:!!lease&&lease.expiresAt>Date.now(),leaseExpiresAt:lease?.expiresAt??null,tasks:tasks.map(task=>({symbol:task.symbol,contract:task.contract,timeframe:task.timeframe,status:task.status,attempt:task.attempt||0,nextRetryAt:task.nextRetryAt||0,lastError:task.lastError||null,result:task.result||null}))};
  }finally{db.close()}
 }
 function suspend(){paused=true;abort?.abort("page-hidden");if(retryTimer){clearTimeout(retryTimer);retryTimer=0}}
 function resume(){if(stopped||isHidden())return;paused=false;if(running){void runPromise?.finally(()=>{if(canWork())void start()});return}void start()}
 function destroy(){stopped=true;paused=true;abort?.abort("destroyed");if(retryTimer){clearTimeout(retryTimer);retryTimer=0}}
 return Object.freeze({start,suspend,resume,destroy,exportDiagnostics,get state(){return Object.freeze({running,paused,stopped})}});
}
