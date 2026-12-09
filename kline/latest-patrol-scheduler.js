const DEFAULT_INTERVAL_MS=60000;
const DEFAULT_RETRY_MS=15000;

export function createLatestPatrolScheduler({
 run,
 intervalMs=DEFAULT_INTERVAL_MS,
 retryMs=DEFAULT_RETRY_MS,
 isActive=()=>true,
 setTimeoutImpl=setTimeout,
 clearTimeoutImpl=clearTimeout
}={}){
 if(typeof run!=="function")throw new TypeError("Latest patrol requires a run function");
 let started=false,destroyed=false,running=false,timer=null,runPromise=null,lastResult=null;
 const canRun=()=>started&&!destroyed&&isActive();
 function clearScheduled(){if(timer!==null){clearTimeoutImpl(timer);timer=null}}
 function schedule(delay){
  if(!canRun()||timer!==null||running)return;
  timer=setTimeoutImpl(()=>{timer=null;void tick()},Math.max(0,Number(delay)||0));
 }
 async function tick(){
  if(!canRun()||running)return;
  running=true;
  const current=(async()=>{
   let delay=intervalMs;
   try{
    const result=await run();
    lastResult=result??null;
    if(result?.failed>0||result?.interrupted===true)delay=retryMs;
   }catch(error){
    lastResult={failed:1,error:String(error?.message||error)};
    delay=retryMs;
   }finally{
    running=false;
    runPromise=null;
    schedule(delay);
   }
   return lastResult;
  })();
  runPromise=current;
  return current;
 }
 function start(){if(destroyed)return false;started=true;schedule(0);return true}
 function suspend(){if(destroyed)return;started=false;clearScheduled()}
 function resume(){return start()}
 function destroy(){if(destroyed)return;started=false;destroyed=true;clearScheduled()}
 return Object.freeze({start,suspend,resume,destroy,get state(){return Object.freeze({started,destroyed,running,timerScheduled:timer!==null,lastResult})}});
}
