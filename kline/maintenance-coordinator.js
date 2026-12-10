export function createKlineMaintenanceCoordinator({controller,backfill,isHidden=()=>false}={}) {
  if (!controller || !backfill) throw new TypeError("K-line lifecycle requires both engines");
  let destroyed=false,suspended=false,cyclePromise=null,resumePromise=null;
  let pendingRun=false,pendingReason="scheduled",pendingTargetKey=null;
  let lifecycleEpoch=0,initialBackfillStarted=false;

  const canRun=()=>!destroyed&&!suspended&&!isHidden();
  const priority=reason=>reason==="integrity-mismatch"?3:(reason==="websocket-reconnect"||reason==="manual-refresh")?2:1;

  async function executeCycle(reason,resuming=false,epoch=lifecycleEpoch,targetKey=null) {
    if(resuming) await controller.resume();
    if(!canRun()||epoch!==lifecycleEpoch)return {skipped:true,reason:"not-active"};

    const backfillDue=resuming||reason==="integrity-mismatch"||
      reason==="websocket-reconnect"||reason==="manual-refresh"||!initialBackfillStarted;
    if(!backfillDue)return {skipped:true,reason:"no-backfill-trigger"};

    initialBackfillStarted=true;
    const result=await Promise.resolve().then(()=>
      resuming?backfill.resume():backfill.requestFullScan(reason,targetKey||undefined)
    );
    const failed=result&&typeof result==="object"?
      Math.max(0,Number(result.failed)||0)+(result.engineFailed&&!(Number(result.failed)>0)?1:0):0;
    return {skipped:false,backfill:{status:"fulfilled",value:result},
      failures:{backfill:failed},failed};
  }

  function startCycle(reason,resuming=false,targetKey=null) {
    const current=executeCycle(reason,resuming,lifecycleEpoch,targetKey).catch(error=>({
      skipped:false,backfill:{status:"rejected",reason:error},
      failures:{backfill:1},failed:1
    })).finally(()=>{
      if(cyclePromise===current)cyclePromise=null;
      if(pendingRun&&!resumePromise&&canRun()){
        const nextReason=pendingReason,nextTargetKey=pendingTargetKey;
        pendingRun=false;pendingReason="scheduled";pendingTargetKey=null;
        queueMicrotask(()=>{if(canRun()&&!cyclePromise)void startCycle(nextReason,false,nextTargetKey)});
      }
    });
    cyclePromise=current;
    return current;
  }

  function run(reason="scheduled",targetKey=null) {
    if(!canRun())return Promise.resolve({skipped:true,reason:"not-active"});
    if(cyclePromise){
      pendingRun=true;
      if(priority(reason)>priority(pendingReason))pendingReason=reason;
      if(targetKey)pendingTargetKey=targetKey;
      return cyclePromise;
    }
    return startCycle(reason,false,targetKey);
  }

  function suspend(){
    if(destroyed||suspended)return;
    suspended=true;lifecycleEpoch++;pendingRun=false;
    pendingReason="scheduled";pendingTargetKey=null;
    controller.suspend();backfill.suspend();
  }

  function resume(){
    if(destroyed||isHidden())return Promise.resolve(false);
    if(resumePromise)return resumePromise;
    suspended=false;
    const current=(async()=>{
      while(cyclePromise){const active=cyclePromise;try{await active}catch(_){}}
      if(!canRun())return false;
      pendingRun=false;pendingReason="scheduled";pendingTargetKey=null;
      await startCycle("resume",true);
      return true;
    })().finally(()=>{
      if(resumePromise===current)resumePromise=null;
      if(pendingRun&&canRun()&&!cyclePromise){
        const nextReason=pendingReason,nextTargetKey=pendingTargetKey;
        pendingRun=false;pendingReason="scheduled";pendingTargetKey=null;
        queueMicrotask(()=>{if(canRun()&&!cyclePromise)void startCycle(nextReason,false,nextTargetKey)});
      }
    });
    resumePromise=current;return current;
  }

  function destroy(){
    if(destroyed)return;
    destroyed=true;suspended=true;pendingRun=false;
    controller.destroy();backfill.destroy();
  }

  return Object.freeze({run,suspend,resume,destroy,
    get state(){return Object.freeze({destroyed,suspended,running:!!cyclePromise,pendingRun,pendingReason})}
  });
}
