export function createKlineMaintenanceCoordinator({controller,backfill,isHidden=()=>false}={}) {
  if (!controller || !backfill) throw new TypeError("K-line lifecycle requires both engines");
  let destroyed=false,suspended=false,cyclePromise=null,resumePromise=null;
  let pendingRun=false,pendingReason="scheduled",pendingFullScan=false;
  const pendingTargetKeys=new Set();
  let lifecycleEpoch=0;

  const canRun=()=>!destroyed&&!suspended&&!isHidden();
  const priority=reason=>reason==="integrity-mismatch"?2:reason==="manual-refresh"?1:0;
  function clearPending(){pendingRun=false;pendingReason="scheduled";pendingFullScan=false;pendingTargetKeys.clear()}
  function queuePending(reason,targetKey){
    pendingRun=true;
    if(priority(reason)>priority(pendingReason))pendingReason=reason;
    if(targetKey===null||targetKey===undefined){pendingFullScan=true;pendingTargetKeys.clear();return}
    if(!pendingFullScan){pendingTargetKeys.add(targetKey);if(pendingTargetKeys.size>1){pendingFullScan=true;pendingTargetKeys.clear()}}
  }
  function takePending(){const next={reason:pendingReason,targetKey:pendingFullScan?null:(pendingTargetKeys.values().next().value??null)};clearPending();return next}

  async function executeCycle(reason,resuming=false,epoch=lifecycleEpoch,targetKey=null) {
    if(!canRun()||epoch!==lifecycleEpoch)return {skipped:true,reason:"not-active"};

    const backfillDue=resuming||reason==="open"||reason==="integrity-mismatch"||reason==="manual-refresh";
    if(!backfillDue)return {skipped:true,reason:"no-backfill-trigger"};

    const result=await Promise.resolve().then(()=>
      resuming?backfill.resume():backfill.requestRepair(reason,targetKey||undefined)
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
        const {reason:nextReason,targetKey:nextTargetKey}=takePending();
        queueMicrotask(()=>{if(canRun()&&!cyclePromise)void startCycle(nextReason,false,nextTargetKey)});
      }
    });
    cyclePromise=current;
    return current;
  }

  function run(reason="scheduled",targetKey=null) {
    if(!canRun())return Promise.resolve({skipped:true,reason:"not-active"});
    if(reason!=="open"&&reason!=="integrity-mismatch"&&reason!=="manual-refresh")return Promise.resolve({skipped:true,reason:"no-backfill-trigger"});
    if(cyclePromise){
      queuePending(reason,targetKey);
      return cyclePromise;
    }
    return startCycle(reason,false,targetKey);
  }

  function suspend(){
    if(destroyed||suspended)return;
    suspended=true;lifecycleEpoch++;clearPending();
    controller.suspend();backfill.suspend();
  }

  function resume(){
    if(destroyed||isHidden())return Promise.resolve(false);
    if(resumePromise)return resumePromise;
    suspended=false;
    // Resume live K-line immediately; do not wait for a backfill cycle.
    const controllerResume=Promise.resolve().then(()=>controller.resume()).then(
      value=>({ok:true,value}),error=>({ok:false,error})
    );
    const current=(async()=>{
      while(cyclePromise){const active=cyclePromise;try{await active}catch(_){}}
      if(!canRun())return false;
      clearPending();
      await startCycle("resume",true);
      const liveResume=await controllerResume;
      if(!liveResume.ok)throw liveResume.error;
      return true;
    })().finally(()=>{
      if(resumePromise===current)resumePromise=null;
      if(pendingRun&&canRun()&&!cyclePromise){
        const {reason:nextReason,targetKey:nextTargetKey}=takePending();
        queueMicrotask(()=>{if(canRun()&&!cyclePromise)void startCycle(nextReason,false,nextTargetKey)});
      }
    });
    resumePromise=current;return current;
  }

  function destroy(){
    if(destroyed)return;
    destroyed=true;suspended=true;clearPending();
    controller.destroy();backfill.destroy();
  }

  return Object.freeze({run,suspend,resume,destroy,
    get state(){return Object.freeze({destroyed,suspended,running:!!cyclePromise,pendingRun,pendingReason})}
  });
}
