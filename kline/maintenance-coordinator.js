export function createKlineMaintenanceCoordinator({controller,backfill,isHidden=()=>false}={}) {
  if (!controller || !backfill) throw new TypeError("K-line maintenance requires both engines");
  let destroyed=false,suspended=false,cyclePromise=null,pendingRun=false,pendingReason="scheduled";

  const canRun=()=>!destroyed&&!suspended&&!isHidden();
  const settle=work=>Promise.resolve().then(work).then(
    value=>({status:"fulfilled",value}),
    reason=>({status:"rejected",reason})
  );

  async function executeCycle(reason) {
    // One device-local snapshot seeds both independent engines. Writes and
    // post-merge verification still read fresh data; this snapshot is never
    // reused to certify a completed backfill.
    const inventoryResult=typeof controller.createLocalInventory==="function"
      ?await settle(()=>controller.createLocalInventory()):{status:"fulfilled",value:null};
    const inventory=inventoryResult.status==="fulfilled"?inventoryResult.value:null;
    const update=await settle(()=>controller.refreshAll(inventory));
    if(!canRun())return {skipped:true,reason:"not-active",update,inventory:inventoryResult};
    const backfillResult=await settle(()=>backfill.requestFullScan(reason,inventory));
    return {
      skipped:false,
      inventory:inventoryResult,
      update,
      backfill:backfillResult,
      failed:[update,backfillResult].filter(item=>item.status==="rejected").length
    };
  }

  function run(reason="scheduled") {
    if(!canRun())return Promise.resolve({skipped:true,reason:"not-active"});
    if(cyclePromise){
      pendingRun=true;
      if(reason==="integrity-mismatch"||pendingReason!=="integrity-mismatch")pendingReason=reason;
      return cyclePromise;
    }
    const current=executeCycle(reason).finally(()=>{
      if(cyclePromise===current)cyclePromise=null;
      if(pendingRun&&canRun()){
        const nextReason=pendingReason;
        pendingRun=false;
        pendingReason="scheduled";
        queueMicrotask(()=>{if(canRun())void run(nextReason)});
      }
    });
    cyclePromise=current;
    return current;
  }

  function suspend(){
    if(destroyed||suspended)return;
    suspended=true;
    pendingRun=false;
    pendingReason="scheduled";
    controller.suspend();
    backfill.suspend();
  }

  async function resume(){
    if(destroyed||isHidden())return false;
    suspended=false;
    pendingRun=false;
    pendingReason="scheduled";
    await controller.resume();
    if(!canRun())return false;
    const update=await settle(()=>controller.refreshAll());
    if(!canRun())return false;
    await settle(()=>backfill.resume());
    return true;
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
