export function createKlineMaintenanceCoordinator({controller,backfill,isHidden=()=>false}={}) {
  if (!controller || !backfill) throw new TypeError("K-line maintenance requires both engines");
  let destroyed=false,suspended=false,cyclePromise=null,resumePromise=null,pendingRun=false,pendingReason="scheduled",pendingTargetKey=null,lifecycleEpoch=0,initialBackfillStarted=false;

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

  async function executeCycle(reason,resuming=false,epoch=lifecycleEpoch,targetKey=null) {
    if(resuming) await controller.resume();
    if(!canRun()||epoch!==lifecycleEpoch)return {skipped:true,reason:"not-active"};
    // One device-local inventory seeds the latest-data engine. Backfill always
    // rereads persisted rows after the update engine has completed.
    const inventoryResult=typeof controller.createLocalInventory==="function"
      ?await settle(()=>controller.createLocalInventory()):{status:"fulfilled",value:null};
    if(!canRun()||epoch!==lifecycleEpoch)return {skipped:true,reason:"not-active",inventory:inventoryResult};
    const inventory=inventoryResult.status==="fulfilled"?inventoryResult.value:null;
    const update=await settle(()=>controller.refreshAll(inventory));
    if(!canRun()||epoch!==lifecycleEpoch)return {skipped:true,reason:"not-active",update,inventory:inventoryResult};
    let backfillResult;
    const backfillDue=resuming||reason==="integrity-mismatch"||!initialBackfillStarted;
    if(backfillDue){
      initialBackfillStarted=true;
      backfillResult=await settle(()=>resuming?backfill.resume():backfill.requestFullScan(reason,targetKey||undefined));
    }else{
      backfillResult={status:"fulfilled",value:{skipped:true,reason:"no-backfill-trigger"}};
    }
    const inventoryFailures=inventoryResult.status==="rejected"?1:0;
    const updateFailures=failureCount(update);
    const backfillFailures=failureCount(backfillResult);
    return {
      skipped:false,
      inventory:inventoryResult,
      update,
      backfill:backfillResult,
      failures:{inventory:inventoryFailures,update:updateFailures,backfill:backfillFailures},
      failed:inventoryFailures+updateFailures+backfillFailures
    };
  }

  function startCycle(reason,resuming=false,targetKey=null) {
    const current=executeCycle(reason,resuming,lifecycleEpoch,targetKey).finally(()=>{
      if(cyclePromise===current)cyclePromise=null;
      if(pendingRun&&!resumePromise&&canRun()){
        const nextReason=pendingReason,nextTargetKey=pendingTargetKey;
        pendingRun=false;
        pendingReason="scheduled";
        pendingTargetKey=null;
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
      if(reason==="integrity-mismatch"||pendingReason!=="integrity-mismatch")pendingReason=reason;
      if(targetKey)pendingTargetKey=targetKey;
      return cyclePromise;
    }
    return startCycle(reason,false,targetKey);
  }

  function suspend(){
    if(destroyed||suspended)return;
    suspended=true;
    lifecycleEpoch++;
    pendingRun=false;
    pendingReason="scheduled";
    pendingTargetKey=null;
    controller.suspend();
    backfill.suspend();
  }

  function resume(){
    if(destroyed||isHidden())return Promise.resolve(false);
    if(resumePromise)return resumePromise;
    suspended=false;
    const current=(async()=>{
      while(cyclePromise){
        const active=cyclePromise;
        try{await active}catch(_){}
      }
      if(!canRun())return false;
      pendingRun=false;
      pendingReason="scheduled";
      pendingTargetKey=null;
      await startCycle("resume",true);
      return true;
    })().finally(()=>{
      if(resumePromise===current)resumePromise=null;
      if(pendingRun&&canRun()&&!cyclePromise){
        const nextReason=pendingReason,nextTargetKey=pendingTargetKey;
        pendingRun=false;
        pendingReason="scheduled";
        pendingTargetKey=null;
        queueMicrotask(()=>{if(canRun()&&!cyclePromise)void startCycle(nextReason,false,nextTargetKey)});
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
