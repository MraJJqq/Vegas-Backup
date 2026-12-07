import { createLifecycleScope } from "./shared/lifecycle.js";
import { mountV9DrawingTools } from "./drawing-tools/v9-drawing-tools.js";
import { createPageLifecycle } from "./shared/page-lifecycle-v9.js";
import { INSTRUMENTS, GATE_CONTRACTS, createSessionQueue } from "./shared/universe-v9.js";
import { createV9KlineView } from "../kline/v9-kline-view.js?v=v9-local-kline-20261205-2";
import { createGateKlineController } from "../kline/gate-kline-controller.js?v=v9-local-kline-20261206-14";
import { createV9BackfillSystem } from "../kline/backfill/v9-backfill-system.js?v=v9-20261207-02";
import { createKlineMaintenanceCoordinator } from "../kline/maintenance-coordinator.js?v=v9-kline-coordination-20261206-10";
import { createKlineRotationPause } from "./kline-rotation-pause.js?v=v9-local-kline-20261205-2";

const lifecycle=createLifecycleScope();
try{localStorage.removeItem("vegas-v9-signal-lifecycle-v1")}catch(_){}
let pageLifecycle=null;
const isRuntimeHidden=()=>pageLifecycle?pageLifecycle.isSuspended():document.hidden;
const app=document.getElementById("app"),rollingFrame=document.getElementById("rolling-cards-frame");
const logoFrame=document.getElementById("logo-frame"),timeframeFrame=document.getElementById("timeframe-frame");
const klineHost=document.getElementById("kline-host"),STORAGE="vegas-v9-selected-timeframe",RANDOM_START="vegas-v9-last-random-start";
let timeframe="4H",destroyed=false,logoIndex=0,rotationTimer=null,transitionTimer=null,interactionResumeTimer=null,userRotationPaused=false;
let transitionActive=false,activeTarget=null,queuedTarget=null;
let quoteBusy=false,foregroundInterval=null,quoteAbort=null;
const interactionLocks=new Set();
try{let saved=localStorage.getItem(STORAGE);if(!["1H","2H","4H","8H","D"].includes(saved)){const legacy=localStorage.getItem("vegas-v6-selected-timeframe");if(["1H","2H","4H","8H","D"].includes(legacy)){saved=legacy;localStorage.setItem(STORAGE,saved)}}if(["1H","2H","4H","8H","D"].includes(saved))timeframe=saved}catch(_){}
let sessionQueue=[...createSessionQueue()],previous="";
try{previous=localStorage.getItem(RANDOM_START)||"";if(!previous){const legacy=localStorage.getItem("vegas-v6-last-random-start")||"";if(INSTRUMENTS.some(item=>item.symbol===legacy)){previous=legacy;localStorage.setItem(RANDOM_START,legacy)}}}catch(_){}
const firstIndex=sessionQueue.findIndex(item=>item.symbol!==previous);
if(firstIndex>0)sessionQueue=[...sessionQueue.slice(firstIndex),...sessionQueue.slice(0,firstIndex)];
else if(firstIndex<0&&sessionQueue.length>1)sessionQueue.push(sessionQueue.shift());
try{localStorage.setItem(RANDOM_START,sessionQueue[0].symbol)}catch(_){}
if(INSTRUMENTS.length!==22||Object.keys(GATE_CONTRACTS).length!==INSTRUMENTS.length)throw new Error("V9 instrument universe mismatch");
const GATE_INSTRUMENTS=INSTRUMENTS.map(item=>Object.freeze({...item,gateContract:GATE_CONTRACTS[item.symbol]}));
if(GATE_INSTRUMENTS.some(item=>!item.gateContract))throw new Error("V9 Gate contract mapping incomplete");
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
const view=createV9KlineView({host:klineHost,onInteractionChange:setInteractionLock});
const drawingTools=mountV9DrawingTools({app,onModeChange:active=>setInteractionLock("drawing-tools",active)});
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
let backfill=null,maintenance=null;
const controller=createGateKlineController({frame:{contentWindow:view},instruments:GATE_INSTRUMENTS,isHidden:isRuntimeHidden,enableHistoryBackfill:false,onState:s=>{if(s.status==="request-failed"||s.status==="cache-unavailable"||s.status==="cache-write-failed"||s.status==="cache-read-failed"||s.status==="ema-cache-write-failed"||s.status==="realtime-write-verification-failed")console.warn("[VEGAS V9 data]",s);if((s.status==="cache-integrity-mismatch"||s.status==="realtime-write-verification-failed"||s.status==="ema-cache-write-failed")&&!destroyed&&!isRuntimeHidden())void (maintenance?maintenance.run("integrity-mismatch"):backfill?.requestFullScan("integrity-mismatch"));}});
backfill=createV9BackfillSystem({instruments:GATE_INSTRUMENTS,isHidden:isRuntimeHidden,verifySeries:({contract,timeframe})=>controller.reconcileBackfillUpdate(contract,timeframe),onSeriesUpdated:({contract,timeframe})=>controller.reconcileBackfillUpdate(contract,timeframe),onState:s=>{if(s.status==="backfill-series-failed"||s.status==="backfill-engine-failed")console.warn("[VEGAS V9 backfill]",s);else if(s.status==="backfill-finished")console.info("[VEGAS V9 backfill]",s);}});
maintenance=createKlineMaintenanceCoordinator({controller,backfill,isHidden:isRuntimeHidden});
lifecycle.listen(window,"unhandledrejection",event=>console.error("[VEGAS V9 unhandled rejection]",event.reason));
lifecycle.listen(window,"error",event=>console.error("[VEGAS V9 runtime error]",event.message,event.filename,event.lineno));
function selectSymbol(symbol,patrolOnOpen=false){const item=INSTRUMENTS.find(x=>x.symbol===symbol),contract=GATE_CONTRACTS[symbol];if(!item||!contract){console.warn("[VEGAS V9] Unknown symbol:",symbol);return Promise.resolve(false);}drawingTools.setSymbol(symbol);return controller.select(symbol,contract,timeframe,patrolOnOpen);}
function clearRotationTimers(){if(rotationTimer!==null){clearTimeout(rotationTimer);rotationTimer=null;}if(transitionTimer!==null){clearTimeout(transitionTimer);transitionTimer=null;}}
function desiredTarget(){return queuedTarget||activeTarget||{symbolIndex:logoIndex,timeframe};}
function beginTransition(target){
 if(destroyed||isRuntimeHidden())return;
 const next={symbolIndex:target.symbolIndex,timeframe:target.timeframe};
 if(next.symbolIndex===logoIndex&&next.timeframe===timeframe){scheduleSymbolRotation();return;}
 transitionActive=true;activeTarget=next;
 if(rotationTimer!==null){clearTimeout(rotationTimer);rotationTimer=null;}
 const symbolChanged=next.symbolIndex!==logoIndex,timeframeChanged=next.timeframe!==timeframe;
 app.classList.add("is-symbol-transitioning");
 if(symbolChanged)sendLogoSymbol(next.symbolIndex);
 transitionTimer=setTimeout(()=>{
  transitionTimer=null;
  if(destroyed||isRuntimeHidden()){transitionActive=false;activeTarget=null;return;}
  logoIndex=next.symbolIndex;
  if(timeframeChanged){
   timeframe=next.timeframe;
   try{localStorage.setItem(STORAGE,timeframe)}catch(_){}
   if(!queuedTarget||queuedTarget.timeframe===timeframe)sendTimeframeState(timeframe);
   sendLogoTimeframe(timeframe);
  }
  if(symbolChanged||timeframeChanged){
   const item=sessionQueue[logoIndex];
   if(item){
    if(symbolChanged)drawingTools.setSymbol(item.symbol);
    void controller.select(item.symbol,GATE_CONTRACTS[item.symbol],timeframe);
   }
  }
  app.classList.remove("is-symbol-transitioning");
  transitionTimer=setTimeout(()=>{
   transitionTimer=null;transitionActive=false;activeTarget=null;
   const queued=queuedTarget;queuedTarget=null;
   if(queued&&(queued.symbolIndex!==logoIndex||queued.timeframe!==timeframe))beginTransition(queued);
   else if(!interactionLocks.size&&!userRotationPaused)scheduleSymbolRotation();
  },1500);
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
 if(!["1H","2H","4H","8H","D"].includes(next))return;
 if(next===desiredTarget().timeframe)return;
 // Persist the user's selection immediately; the transition animation must not own state durability.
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
/* V9 K-line keyboard navigation: left=previous symbol, right=next symbol. */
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
function stopSymbolRotation(){clearRotationTimers();transitionActive=false;activeTarget=null;queuedTarget=null;app.classList.remove("is-symbol-transitioning");}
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
 }catch(error){if(error.name!=="AbortError"&&!isRuntimeHidden()&&!destroyed)console.warn("[VEGAS V9 Gate card quotes]",error);}
 finally{if(quoteAbort===abort)quoteAbort=null;quoteBusy=false;}
}
function runKlineMaintenance(){if(destroyed||isRuntimeHidden())return;void maintenance.run()}
function startForegroundTimers(){if(destroyed||isRuntimeHidden())return;if(!foregroundInterval)foregroundInterval=lifecycle.interval(()=>{refreshCardQuotes();runKlineMaintenance();},300000);}
function stopForegroundTimers(){foregroundInterval?.();foregroundInterval=null;quoteAbort?.abort();quoteAbort=null;}
function suspendRuntime(){if(destroyed)return;interactionLocks.clear();if(interactionResumeTimer!==null){clearTimeout(interactionResumeTimer);interactionResumeTimer=null;}document.documentElement.classList.add("vegas-page-hidden");stopForegroundTimers();stopSymbolRotation();maintenance.suspend();}
function resumeRuntime(){if(destroyed||isRuntimeHidden())return;document.documentElement.classList.remove("vegas-page-hidden");void maintenance.resume();refreshDrawingLayout();startForegroundTimers();startSymbolRotation();refreshCardQuotes();}
function teardown(){if(destroyed)return;destroyed=true;drawingTools.destroy();if(interactionResumeTimer!==null)clearTimeout(interactionResumeTimer);interactionLocks.clear();pageLifecycle?.destroy();stopForegroundTimers();stopSymbolRotation();maintenance.destroy();rotationPause.destroy();view.destroy();lifecycle.destroy();}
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
void selectSymbol(sessionQueue[logoIndex].symbol,true);runKlineMaintenance();sendTimeframeState();startSymbolRotation();refreshCardQuotes();startForegroundTimers();
window.V9Kline=Object.freeze({select:selectSymbol,setTimeframe:switchTimeframe,refresh:()=>controller.refresh(),exportDiagnostics:async()=>({market:await controller.exportDiagnostics(),backfill:await backfill.exportDiagnostics()}),get state(){return controller.state;}});
if(new URLSearchParams(location.search).get("diagnostics")==="1"){
 const button=document.createElement("button");
 button.type="button";button.textContent="导出诊断 JSON";
 Object.assign(button.style,{position:"fixed",right:"max(16px,env(safe-area-inset-right))",bottom:"max(20px,env(safe-area-inset-bottom))",zIndex:"99999",padding:"13px 18px",border:"1px solid rgba(255,255,255,.24)",borderRadius:"12px",background:"#17212b",color:"#fff",font:"600 14px system-ui",boxShadow:"0 4px 18px rgba(0,0,0,.35)"});
 button.addEventListener("click",async()=>{
  if(button.disabled)return;
  button.disabled=true;const label=button.textContent;button.textContent="正在读取诊断数据…";
  try{
   const diagnostics=await window.V9Kline.exportDiagnostics();
   const file=new File([JSON.stringify(diagnostics,null,2)],"V9-Kline-Diagnostics-"+new Date().toISOString().replace(/[:.]/g,"-")+".json",{type:"application/json"});
   if(navigator.canShare?.({files:[file]})&&navigator.share){
    await navigator.share({files:[file],title:"V9 K线诊断数据"});
   }else{
    const url=URL.createObjectURL(file),link=document.createElement("a");
    link.href=url;link.download=file.name;link.style.display="none";document.body.append(link);link.click();link.remove();
    setTimeout(()=>URL.revokeObjectURL(url),60000);
   }
   button.textContent="诊断文件已生成";
  }catch(error){
   if(error?.name==="AbortError"){button.textContent=label;}
   else{console.error("[VEGAS V9 diagnostics export]",error);button.textContent="导出失败，点击重试";}
  }finally{button.disabled=false;}
 });
 document.body.append(button);
}
console.info("[VEGAS V9] mounted",INSTRUMENTS.length,"Gate K-line + 5 timeframes + local cards");
