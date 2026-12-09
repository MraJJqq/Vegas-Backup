export function createKlineMaintenanceCoordinator({controller,backfill,isHidden=()=>false}={}) {
  if (!controller || !backfill) throw new TypeError("K-line maintenance requires both engines");
  const BACKFILL_AUDIT_INTERVAL=24*60*60*1000;
  let destroyed=false,suspended=false,cyclePromise=null,resumePromise=null,pendingRun=false,pendingReason="scheduled",lifecycleEpoch=0,lastBackfillRunAt=0;

  const canRun=()=>!destroyed&&!suspended&&!isHidden();
  const settle=work=>Promise.resolve().then(work).then(
    value=>({status:"fulfilled",value}),
    reason=>({status:"rejected",reason})
  );
  const failureCount=result=>{
    if(!result||result.status==="rejected")return 1;
    const value=result.value;
    if(!value||typeof value!=="object")return 0;
    const failures=Number.isFinite(Number(value.failed))?Math.max(0,Number(value.failed)):0;
    return failures+(value.engineFailed&&failures===0?1:0)+(value.interrupted&&!value.skipped&&failures===0&&!value.engineFailed?1:0);
  };

  async function executeCycle(reason,resuming=false,epoch=lifecycleEpoch) {
    if(resuming) await controller.resume();
    if(!canRun()||epoch!==lifecycleEpoch)return {skipped:true,reason:"not-active"};
    // A single device-local inventory seeds both engines. Writes and
    // post-merge verification continue to read fresh persisted data.
    const inventoryResult=typeof controller.createLocalInventory==="function"
      ?await settle(()=>controller.createLocalInventory()):{status:"fulfilled",value:null};
    if(!canRun()||epoch!==lifecycleEpoch)return {skipped:true,reason:"not-active",inventory:inventoryResult};
    const inventory=inventoryResult.status==="fulfilled"?inventoryResult.value:null;
    const update=await settle(()=>controller.refreshAll(inventory));
    if(!canRun()||epoch!==lifecycleEpoch)return {skipped:true,reason:"not-active",update,inventory:inventoryResult};
    let backfillResult;
    const backfillDue=resuming||reason==="integrity-mismatch"||!lastBackfillRunAt||Date.now()-lastBackfillRunAt>=BACKFILL_AUDIT_INTERVAL;
    if(backfillDue){
      lastBackfillRunAt=Date.now();
      backfillResult=await settle(()=>resuming?backfill.resume():backfill.requestFullScan(reason));
    }else{
      backfillResult={status:"fulfilled",value:{skipped:true,reason:"24-hour-audit-not-due"}};
    }
    return {
      skipped:false,
      inventory:inventoryResult,
      update,
      backfill:backfillResult,
      failures:{inventory:inventoryResult.status==="rejected"?1:0,update:failureCount(update),backfill:failureCount(backfillResult)},
      failed:(inventoryResult.status==="rejected"?1:0)+failureCount(update)+failureCount(backfillResult)
    };
  }

  function startCycle(reason,resuming=false) {
    const current=executeCycle(reason,resuming,lifecycleEpoch).finally(()=>{
      if(cyclePromise===current)cyclePromise=null;
      if(pendingRun&&!resumePromise&&canRun()){
        const nextReason=pendingReason;
        pendingRun=false;
        pendingReason="scheduled";
        queueMicrotask(()=>{if(canRun()&&!cyclePromise)void startCycle(nextReason,false)});
      }
    });
    cyclePromise=current;
    return current;
  }

  function run(reason="scheduled") {
    if(!canRun())return Promise.resolve({skipped:true,reason:"not-active"});
    if(cyclePromise){
      pendingRun=true;
      if(reason==="integrity-mismatch"||pendingReason!=="integrity-mismatch")pendingReason=reason;
      return cyclePromise;
    }
    return startCycle(reason,false);
  }

  function suspend(){
    if(destroyed||suspended)return;
    suspended=true;
    lifecycleEpoch++;
    pendingRun=false;
    pendingReason="scheduled";
    controller.suspend();
    backfill.suspend();
  }

  function resume(){
    if(destroyed||isHidden())return Promise.resolve(false);
    if(resumePromise)return resumePromise;
    suspended=false;
    const current=(async()=>{
      // Wait for any pre-suspend cycle to settle before starting the single
      // resume cycle. This prevents refreshAll and backfill from overlapping.
      while(cyclePromise){
        const active=cyclePromise;
        try{await active}catch(_){}
      }
      if(!canRun())return false;
      pendingRun=false;
      pendingReason="scheduled";
      await startCycle("resume",true);
      return true;
    })().finally(()=>{
      if(resumePromise===current)resumePromise=null;
      if(pendingRun&&canRun()&&!cyclePromise){
        const nextReason=pendingReason;
        pendingRun=false;
        pendingReason="scheduled";
        queueMicrotask(()=>{if(canRun()&&!cyclePromise)void startCycle(nextReason,false)});
      }
    });
    resumePromise=current;
    return current;
  }

  function destroy(){
    if(destroyed)return;
    destroyed=true;
    suspended=true;
    pendingRun=false;
    controller.destroy();
    backfill.destroy();
  }

  return Object.freeze({
    run,suspend,resume,destroy,
    get state(){return Object.freeze({destroyed,suspended,running:!!cyclePromise,pendingRun,pendingReason})}
  });
}
