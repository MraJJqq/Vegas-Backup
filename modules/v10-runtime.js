import { createLifecycleScope } from "./shared/lifecycle.js";
import { mountV10DrawingTools } from "./drawing-tools/v10-drawing-tools.js";
import { createPageLifecycle } from "./shared/page-lifecycle-v10.js";
import { INSTRUMENTS, GATE_CONTRACTS, createSessionQueue } from "./shared/universe-v10.js";
import { createV10KlineView } from "../kline/v10-kline-view.js?v=v10-ema-stale-while-revalidate-20261210-1";
import { createGateKlineController } from "../kline/gate-kline-controller.js?v=v10-native-timeframes-20261221-02";
import { createV10BackfillSystem } from "../kline/backfill/v10-backfill-system.js?v=v10-backfill-gap-recovery-20261211-01";
import { createKlineMaintenanceCoordinator } from "../kline/maintenance-coordinator.js?v=v10-maintenance-cleanup-20261211-02";
import { createGateWebSocketSubscriptions } from "../kline/gate-websocket-subscriptions.js?v=v10-gate-ws-native-8h-20261221-01";
import { createKlineRotationPause } from "./kline-rotation-pause.js?v=v10-local-kline-20261207-01";
import { createGateSourceAdapter } from "./data/gate-source-adapter.js?v=unified-data-20261223-1";
import { createSeriesStateStore } from "./data/series-state-store.js?v=unified-data-20261223-1";
import { createIndexedDbCacheInterface } from "./data/indexeddb-cache-interface.js?v=unified-data-20261223-1";
import { createUnifiedDataInterface } from "./data/unified-data-interface.js?v=unified-data-20261223-1";

const lifecycle=createLifecycleScope();
try{localStorage.removeItem("vegas-v9-signal-lifecycle-v1")}catch(_){}
let pageLifecycle=null;
const isRuntimeHidden=()=>pageLifecycle?pageLifecycle.isSuspended():document.hidden;
const app=document.getElementById("app"),rollingFrame=document.getElementById("rolling-cards-frame");
const logoFrame=document.getElementById("logo-frame"),timeframeFrame=document.getElementById("timeframe-frame");
const klineHost=document.getElementById("kline-host"),STORAGE="vegas-v9-selected-timeframe",RANDOM_START="vegas-v9-last-random-start";
let timeframe="4H",destroyed=false,logoIndex=0,rotationTimer=null,transitionTimer=null,interactionResumeTimer=null,userRotationPaused=false;
let transitionActive=false,activeTarget=null,queuedTarget=null,transitionRun=0;
let quoteBusy=false,foregroundInterval=null,quoteAbort=null;
const interactionLocks=new Set();
try{let saved=localStorage.getItem(STORAGE);if(!["15m","30m","1H","4H","8H"].includes(saved)){const legacy=localStorage.getItem("vegas-v6-selected-timeframe");if(["15m","30m","1H","4H","8H"].includes(legacy)){saved=legacy;localStorage.setItem(STORAGE,saved)}}if(["15m","30m","1H","4H","8H"].includes(saved))timeframe=saved}catch(_){}
let sessionQueue=[...createSessionQueue()],previous="";
try{previous=localStorage.getItem(RANDOM_START)||"";if(!previous){const legacy=localStorage.getItem("vegas-v6-last-random-start")||"";if(INSTRUMENTS.some(item=>item.symbol===legacy)){previous=legacy;localStorage.setItem(RANDOM_START,legacy)}}}catch(_){}
const firstIndex=sessionQueue.findIndex(item=>item.symbol!==previous);
if(firstIndex>0)sessionQueue=[...sessionQueue.slice(firstIndex),...sessionQueue.slice(0,firstIndex)];
else if(firstIndex<0&&sessionQueue.length>1)sessionQueue.push(sessionQueue.shift());
try{localStorage.setItem(RANDOM_START,sessionQueue[0].symbol)}catch(_){}
if(INSTRUMENTS.length!==11||Object.keys(GATE_CONTRACTS).length!==INSTRUMENTS.length)throw new Error("V10 instrument universe mismatch");
const GATE_INSTRUMENTS=INSTRUMENTS.map(item=>Object.freeze({...item,gateContract:GATE_CONTRACTS[item.symbol]}));
if(GATE_INSTRUMENTS.some(item=>!item.gateContract))throw new Error("V10 Gate contract mapping incomplete");
function sendLogoSymbol(index=logoIndex){const item=sessionQueue[index];if(item&&logoFrame?.contentWindow)logoFrame.contentWindow.postMessage({type:"VEGAS_LOGO_SET_SYMBOL",symbol:item.symbol},location.origin);}
function sendLogoTimeframe(value=timeframe){if(logoFrame?.contentWindow)logoFrame.contentWindow.postMessage({type:"VEGAS_LOGO_SET_TIMEFRAME",timeframe:value},location.origin);}
function sendLogoState(index=logoIndex,value=timeframe){sendLogoSymbol(index);sendLogoTimeframe(value);}
function sendTimeframeState(value=timeframe){timeframeFrame?.contentWindow?.postMessage({type:"VEGAS_TIMEFRAME_SET",timeframe:value},location.origin);}
function setInteractionLock(source,active){
 if(destroyed)return;
 if(active){interactionLocks.add(source);if(interactionResumeTimer!==null){clearTimeout(interactionResumeTimer);interactionResumeTimer=null;}if(rotationTimer!==null){clearTimeout(rotationTimer);rotationTimer=null;}return;}
 interactionLocks.delete(source);
 if(interactionLocks.size||interactionResumeTimer!==null||transitionActive)return;
 interactionResumeTimer=setTimeout(()=>{interactionResumeTimer=null;if(!destroyed&&!isRuntimeHidden()&&!interactionLocks.size&&!userRotationPaused)scheduleSymbolRotation();},0);
}
const view=createV10KlineView({host:klineHost,onInteractionChange:setInteractionLock});
const drawingTools=mountV10DrawingTools({app,onModeChange:active=>setInteractionLock("drawing-tools",active)});
let drawingLayoutRefresh=null,drawingLayoutRefreshSecond=null;
function refreshDrawingLayout(){
 if(destroyed)return;
 drawingLayoutRefresh?.();
 drawingLayoutRefreshSecond?.();
 // iOS rotation can report the new orientation before viewport geometry settles.
 // Wait two animation frames so the shared layout and hit regions use final dimensions.
 drawingLayoutRefresh=lifecycle.animationFrame(()=>{
  drawingLayoutRefresh=null;
  drawingLayoutRefreshSecond=lifecycle.animationFrame(()=>{
   drawingLayoutRefreshSecond=null;
   drawingTools.refreshLayout();
  });
 });
}
lifecycle.listen(window,"resize",refreshDrawingLayout,{passive:true});
lifecycle.listen(window,"orientationchange",refreshDrawingLayout,{passive:true});
if(window.screen?.orientation)lifecycle.listen(window.screen.orientation,"change",refreshDrawingLayout,{passive:true});
if(window.visualViewport)lifecycle.listen(window.visualViewport,"resize",refreshDrawingLayout,{passive:true});
function setUserRotationPaused(paused){
 if(userRotationPaused===paused)return;
 userRotationPaused=paused;
 if(paused){
  if(rotationTimer!==null){clearTimeout(rotationTimer);rotationTimer=null;}
  if(interactionResumeTimer!==null){clearTimeout(interactionResumeTimer);interactionResumeTimer=null;}
  return;
 }
 if(!destroyed&&!isRuntimeHidden()&&!interactionLocks.size&&!transitionActive)scheduleSymbolRotation();
}
const rotationPause=createKlineRotationPause({target:klineHost,onToggle:()=>setUserRotationPaused(!userRotationPaused)});
lifecycle.listen(document,"keydown",event=>{
 if(event.code!=="Space"||event.repeat)return;
 const target=event.target;
 if(target&&(target.isContentEditable||/^(INPUT|TEXTAREA|SELECT)$/.test(target.tagName)))return;
 event.preventDefault();
 setUserRotationPaused(!userRotationPaused);
},{capture:true,passive:false});
let backfill=null,maintenance=null,subscriptionManager=null;
const seriesState=createSeriesStateStore();
const controller=createGateKlineController({frame:{contentWindow:view},instruments:GATE_INSTRUMENTS,isHidden:isRuntimeHidden,onState:s=>{seriesState.apply(s);if(s.status==="request-failed"||s.status==="cache-unavailable"||s.status==="cache-write-failed"||s.status==="cache-read-failed"||s.status==="ema-cache-write-failed"||s.status==="realtime-write-verification-failed")console.warn("[VEGAS V10 data]",s);if((s.status==="cache-integrity-mismatch"||s.status==="realtime-write-verification-failed"||s.status==="websocket-resync-failed")&&!destroyed&&!isRuntimeHidden())void (maintenance?maintenance.run("integrity-mismatch",s.key):backfill?.requestRepair("integrity-mismatch",s.key));}});
const cache=createIndexedDbCacheInterface(controller.cache);
const data=createUnifiedDataInterface({controller,cache,stateStore:seriesState,sourceAdapter:createGateSourceAdapter()});
backfill=createV10BackfillSystem({instruments:GATE_INSTRUMENTS,isHidden:isRuntimeHidden,verifySeries:({contract,timeframe})=>data.reconcileBackfillUpdate(contract,timeframe),onSeriesUpdated:({contract,timeframe})=>data.reconcileBackfillUpdate(contract,timeframe),onState:s=>{seriesState.apply(s);if(s.status==="backfill-series-failed"||s.status==="backfill-engine-failed")console.warn("[VEGAS V10 backfill]",s);else if(s.status==="backfill-finished")console.info("[VEGAS V10 backfill]",s)}});
maintenance=createKlineMaintenanceCoordinator({controller,backfill,isHidden:isRuntimeHidden});
subscriptionManager=createGateWebSocketSubscriptions({instruments:GATE_INSTRUMENTS,onCandle:(contract,timeframe,rows)=>data.ingestRealtime(contract,timeframe,rows),onResync:()=>{void data.resyncLatest()},onState:s=>{seriesState.apply(s);if(s.status!=="websocket-update")console.info("[VEGAS V10 subscription]",s)}});
lifecycle.listen(window,"unhandledrejection",event=>console.error("[VEGAS V10 unhandled rejection]",event.reason));
lifecycle.listen(window,"error",event=>console.error("[VEGAS V10 runtime error]",event.message,event.filename,event.lineno));
function selectSymbol(symbol){const item=INSTRUMENTS.find(x=>x.symbol===symbol),contract=GATE_CONTRACTS[symbol];if(!item||!contract){console.warn("[VEGAS V10] Unknown symbol:",symbol);return Promise.resolve(false);}drawingTools.setSymbol(symbol);return data.select(symbol,contract,timeframe);}
function clearRotationTimers(){if(rotationTimer!==null){clearTimeout(rotationTimer);rotationTimer=null;}if(transitionTimer!==null){clearTimeout(transitionTimer);transitionTimer=null;}}
function desiredTarget(){return queuedTarget||activeTarget||{symbolIndex:logoIndex,timeframe};}
function beginTransition(target){
 if(destroyed||isRuntimeHidden())return;
 const next={symbolIndex:target.symbolIndex,timeframe:target.timeframe};
 if(next.symbolIndex===logoIndex&&next.timeframe===timeframe){scheduleSymbolRotation();return;}
 transitionActive=true;activeTarget=next;
 const previousState={symbolIndex:logoIndex,timeframe};
 const run=++transitionRun;
 if(rotationTimer!==null){clearTimeout(rotationTimer);rotationTimer=null;}
 const symbolChanged=next.symbolIndex!==logoIndex,timeframeChanged=next.timeframe!==timeframe;
 // Fade the outgoing K-line + EMA viewport for 1.5s before changing its data.
 app.classList.add("is-symbol-transitioning");
 if(symbolChanged)sendLogoSymbol(next.symbolIndex);
 transitionTimer=setTimeout(()=>{
  transitionTimer=null;
  if(destroyed||isRuntimeHidden()||run!==transitionRun)return;
  logoIndex=next.symbolIndex;
  if(timeframeChanged){
   timeframe=next.timeframe;
   try{localStorage.setItem(STORAGE,timeframe)}catch(_){}
   if(!queuedTarget||queuedTarget.timeframe===timeframe)sendTimeframeState(timeframe);
   sendLogoTimeframe(timeframe);
  }
  const item=sessionQueue[logoIndex];
  const selectionReady=(symbolChanged||timeframeChanged)&&item
   ? (symbolChanged?drawingTools.setSymbol(item.symbol):undefined,data.select(item.symbol,GATE_CONTRACTS[item.symbol],timeframe))
   : Promise.resolve(true);
  // Keep the viewport hidden until the new timeframe's cached K-line and EMA
  // have both been handed to the view. Only then start the 1.5s incoming fade.
  Promise.resolve(selectionReady).catch(error=>{
   console.warn("[VEGAS V10] viewport selection failed",error);
   return false;
  }).then(selectionApplied=>{
   if(destroyed||isRuntimeHidden()||run!==transitionRun)return;
   const selected=controller.state;
   if(selectionApplied!==true||selected.symbol!==item.symbol||selected.contract!==GATE_CONTRACTS[item.symbol]||selected.timeframe!==timeframe){
    console.warn("[VEGAS V10] viewport selection not committed; restoring the last committed symbol",{
     expected:{symbol:item.symbol,contract:GATE_CONTRACTS[item.symbol],timeframe},
     actual:{symbol:selected.symbol,contract:selected.contract,timeframe},
     selectionApplied
    });
    const previousItem=sessionQueue[previousState.symbolIndex];
    if(!previousItem){transitionActive=false;activeTarget=null;return;}
    logoIndex=previousState.symbolIndex;
    timeframe=previousState.timeframe;
    try{localStorage.setItem(STORAGE,timeframe)}catch(_){}
    sendLogoState(logoIndex,timeframe);
    sendTimeframeState(timeframe);
    drawingTools.setSymbol(previousItem.symbol);
    Promise.resolve(data.select(previousItem.symbol,GATE_CONTRACTS[previousItem.symbol],timeframe)).catch(error=>{
     console.warn("[VEGAS V10] previous viewport restore failed",error);
     return false;
    }).then(restored=>{
     if(destroyed||isRuntimeHidden()||run!==transitionRun)return;
     const state=controller.state;
     const restoredOk=restored===true&&state.symbol===previousItem.symbol&&state.contract===GATE_CONTRACTS[previousItem.symbol]&&state.timeframe===timeframe;
     if(restoredOk)app.classList.remove("is-symbol-transitioning");
     transitionActive=false;activeTarget=null;
     const queued=queuedTarget;queuedTarget=null;
     if(queued&&(queued.symbolIndex!==logoIndex||queued.timeframe!==timeframe))beginTransition(queued);
     else if(restoredOk&&!interactionLocks.size&&!userRotationPaused)scheduleSymbolRotation();
    });
    return;
   }
   app.classList.remove("is-symbol-transitioning");
   transitionTimer=setTimeout(()=>{
    transitionTimer=null;
    if(run!==transitionRun)return;
    transitionActive=false;activeTarget=null;
    const queued=queuedTarget;queuedTarget=null;
    if(queued&&(queued.symbolIndex!==logoIndex||queued.timeframe!==timeframe))beginTransition(queued);
    else if(!interactionLocks.size&&!userRotationPaused)scheduleSymbolRotation();
   },1500);
  });
 },1500);
}
function requestTransition(patch){
 if(destroyed||isRuntimeHidden()||!sessionQueue.length)return;
 const base=desiredTarget(),next={...base,...patch};
 if(transitionActive){queuedTarget=next;return;}
 if(next.symbolIndex===logoIndex&&next.timeframe===timeframe)return;
 beginTransition(next);
}
function switchTimeframe(next){
 if(!["15m","30m","1H","4H","8H"].includes(next))return;
 if(next===desiredTarget().timeframe)return;
 try{localStorage.setItem(STORAGE,next)}catch(_){}
 requestTransition({timeframe:next});
}
function scheduleSymbolRotation(){
 if(destroyed||isRuntimeHidden()||interactionLocks.size||userRotationPaused||transitionActive)return;
 if(rotationTimer!==null)clearTimeout(rotationTimer);
 rotationTimer=setTimeout(()=>{rotationTimer=null;requestTransition({symbolIndex:(logoIndex+1)%sessionQueue.length});},7000);
}
function transitionToIndex(index){
 if(destroyed||isRuntimeHidden()||interactionLocks.size||!sessionQueue.length)return;
 const normalized=((index%sessionQueue.length)+sessionQueue.length)%sessionQueue.length;
 if(normalized===desiredTarget().symbolIndex)return;
 requestTransition({symbolIndex:normalized});
}
/* V10 K-line keyboard navigation: left=previous symbol, right=next symbol. */
lifecycle.listen(document,"keydown",event=>{
 if(event.key!=="ArrowLeft"&&event.key!=="ArrowRight")return;
 const target=event.target;
 if(target&&(target.isContentEditable||/^(INPUT|TEXTAREA|SELECT)$/.test(target.tagName)))return;
 if(destroyed||isRuntimeHidden()||interactionLocks.size||!sessionQueue.length)return;
 event.preventDefault();
 const base=desiredTarget().symbolIndex;
 transitionToIndex(base+(event.key==="ArrowRight"?1:-1));
},{capture:true,passive:false});
function startSymbolRotation(){if(destroyed||isRuntimeHidden())return;sendLogoState();scheduleSymbolRotation();}
function stopSymbolRotation(){transitionRun++;clearRotationTimers();transitionActive=false;activeTarget=null;queuedTarget=null;app.classList.remove("is-symbol-transitioning");}
async function refreshCardQuotes(){
 if(destroyed||isRuntimeHidden()||quoteBusy||typeof window.updateQuotes!=="function")return;
 quoteBusy=true;const abort=new AbortController();quoteAbort=abort;
 try{
  let rows=null,lastError=null;
  for(let attempt=0;attempt<3;attempt++){
   try{const response=await fetch("https://api.gateio.ws/api/v4/futures/usdt/tickers",{cache:"no-store",headers:{Accept:"application/json"},signal:abort.signal});if(!response.ok)throw new Error("Gate futures tickers HTTP "+response.status);const body=await response.json();if(!Array.isArray(body))throw new Error("Gate futures tickers response invalid");rows=body;break;}
   catch(error){lastError=error;if(abort.signal.aborted||destroyed||isRuntimeHidden()||attempt===2)throw error;await new Promise(resolve=>setTimeout(resolve,700*Math.pow(2,attempt)));}
  }
  if(!rows)throw lastError||new Error("Gate futures tickers unavailable");
  if(destroyed||isRuntimeHidden())return;
  const byContract=new Map(rows.map(row=>[String(row.contract||""),row])),updates=[];
  for(const item of INSTRUMENTS){
   const row=byContract.get(GATE_CONTRACTS[item.symbol]);if(!row)continue;
   const last=Number(row.last);if(!Number.isFinite(last)||last<=0)continue;
   const change=Number(row.change_price);let open=Number.isFinite(change)?last-change:NaN;
   if(!(open>0)){const pct=Number(row.change_percentage);if(Number.isFinite(pct)&&pct>-100)open=last/(1+pct/100);}
   if(open>0&&Number.isFinite(open))updates.push([item.index,last,open]);
  }
  if(!destroyed&&!isRuntimeHidden())window.updateQuotes(updates);
 }catch(error){if(error.name!=="AbortError"&&!isRuntimeHidden()&&!destroyed)console.warn("[VEGAS V10 Gate card quotes]",error);}
 finally{if(quoteAbort===abort)quoteAbort=null;quoteBusy=false;}
}
function runKlineMaintenance(){if(destroyed||isRuntimeHidden())return;void maintenance.run("open")}
function startForegroundTimers(){if(destroyed||isRuntimeHidden())return;if(!foregroundInterval)foregroundInterval=lifecycle.interval(()=>{refreshCardQuotes();},300000);}
function stopForegroundTimers(){foregroundInterval?.();foregroundInterval=null;quoteAbort?.abort();quoteAbort=null;}
function suspendRuntime(){if(destroyed)return;subscriptionManager?.suspend();interactionLocks.clear();if(interactionResumeTimer!==null){clearTimeout(interactionResumeTimer);interactionResumeTimer=null;}document.documentElement.classList.add("vegas-page-hidden");stopForegroundTimers();stopSymbolRotation();maintenance.suspend();}
function resumeRuntime(){if(destroyed||isRuntimeHidden())return;document.documentElement.classList.remove("vegas-page-hidden");void maintenance.resume();subscriptionManager?.resume();refreshDrawingLayout();startForegroundTimers();startSymbolRotation();refreshCardQuotes();}
function teardown(){if(destroyed)return;destroyed=true;drawingTools.destroy();if(interactionResumeTimer!==null)clearTimeout(interactionResumeTimer);interactionLocks.clear();pageLifecycle?.destroy();subscriptionManager?.destroy();stopForegroundTimers();stopSymbolRotation();maintenance.destroy();rotationPause.destroy();view.destroy();lifecycle.destroy();}
pageLifecycle=createPageLifecycle({documentRef:document,windowRef:window,onSuspend:suspendRuntime,onResume:resumeRuntime,onPageHideFinal:teardown});
document.documentElement.classList.toggle("vegas-page-hidden",isRuntimeHidden());
lifecycle.listen(window,"beforeunload",teardown,{once:true});
lifecycle.listen(logoFrame,"load",()=>{if(!isRuntimeHidden()){if(transitionActive&&activeTarget)sendLogoState(activeTarget.symbolIndex,timeframe);else sendLogoState();}});
lifecycle.listen(timeframeFrame,"load",sendTimeframeState);
lifecycle.listen(window,"message",event=>{
 if(event.origin!==location.origin)return;
 if(event.source===timeframeFrame?.contentWindow){
  if(event.data?.type==="VEGAS_TIMEFRAME_CHANGE"&&typeof event.data.timeframe==="string"){switchTimeframe(event.data.timeframe);return;}
  if(event.data?.type==="VEGAS_TIMEFRAME_INTERACTION"&&typeof event.data.active==="boolean"){setInteractionLock("timeframe-wheel",event.data.active);return;}
  if(event.data?.type==="VEGAS_KEYBOARD_ACTION"){
   const key=event.data.key;
   if(key==="Space"){
    if(!event.data.repeat&&!destroyed&&!isRuntimeHidden())setUserRotationPaused(!userRotationPaused);
    return;
   }
   if(key==="ArrowLeft"||key==="ArrowRight"){
    if(destroyed||isRuntimeHidden()||interactionLocks.size||!sessionQueue.length)return;
    const base=desiredTarget().symbolIndex;
    transitionToIndex(base+(key==="ArrowRight"?1:-1));
    return;
   }
  }
  return;
 }
 if(event.source!==window)return;
 if(event.data?.type==="VEGAS_CARD_INTERACTION"&&typeof event.data.active==="boolean"){setInteractionLock("rolling-cards",event.data.active);return;}
 if(event.data?.type==="VEGAS_CARD_SELECT"&&typeof event.data.symbol==="string"){const i=sessionQueue.findIndex(x=>x.symbol===event.data.symbol);if(i>=0)transitionToIndex(i);}
});
function initializeCards(){
 if(typeof window.setCardOrder!=="function")return false;
 const ready=window.setCardOrder(sessionQueue.map(x=>x.symbol));
 if(ready){rollingFrame?.classList.add("is-ready");refreshCardQuotes();}
 return ready;
}
if(!initializeCards()&&document.readyState!=="complete")lifecycle.listen(window,"load",initializeCards,{once:true});
void selectSymbol(sessionQueue[logoIndex].symbol);runKlineMaintenance();subscriptionManager.start();sendTimeframeState();startSymbolRotation();refreshCardQuotes();startForegroundTimers();
window.V10Kline=Object.freeze({select:selectSymbol,setTimeframe:switchTimeframe,refresh:()=>{const state=controller.state;return maintenance.run("manual-refresh","gate-usdt:"+state.contract+":"+state.timeframe)},exportDiagnostics:async()=>({market:await controller.exportDiagnostics(),backfill:await backfill.exportDiagnostics()}),get maintenanceState(){const backfillState=backfill.state,maintenanceState=maintenance.state;return Object.freeze({known:true,backfillRunning:backfillState.running,backfillPaused:backfillState.paused,backfillRetryPending:backfillState.retryPending,backfillRetryAt:backfillState.retryAt,maintenanceRunning:maintenanceState.running,maintenancePending:maintenanceState.pendingRun,maintenanceSuspended:maintenanceState.suspended,destroyed:maintenanceState.destroyed})},get state(){return controller.state;},get dataState(){return seriesState.snapshot();}});

console.info("[VEGAS V10] mounted",INSTRUMENTS.length,"Gate K-line + 5 native timeframes + local cards");
