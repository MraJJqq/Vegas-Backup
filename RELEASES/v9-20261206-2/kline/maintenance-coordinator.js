export function createKlineMaintenanceCoordinator({controller,backfill,isHidden=()=>false}={}) {
  if (!controller || !backfill) throw new TypeError("K-line maintenance requires both engines");
  let destroyed=false,suspended=false,cyclePromise=null,pendingRun=false,pendingReason="scheduled";

  const canRun=()=>!destroyed&&!suspended&&!isHidden();

  function run(reason="scheduled") {
    if(!canRun())return Promise.resolve({skipped:true,reason:"not-active"});
    if(cyclePromise){
      pendingRun=true;
      if(reason==="integrity-mismatch"||pendingReason!=="integrity-mismatch")pendingReason=reason;
      return cyclePromise;
    }
    const current=Promise.allSettled([
      controller.refreshAll(),
      backfill.requestFullScan(reason)
    ]).then(results=>({
      skipped:false,
      update:results[0],
      backfill:results[1],
      failed:results.filter(item=>item.status==="rejected").length
    })).finally(()=>{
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
    await Promise.allSettled([controller.refreshAll(),backfill.resume()]);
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
