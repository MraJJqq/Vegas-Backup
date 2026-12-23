export function createUnifiedDataInterface({controller,cache,stateStore,sourceAdapter}){
 if(!controller||!cache||!stateStore||!sourceAdapter)throw new TypeError("Unified data interface requires controller, cache, state store and source adapter");
 const keyOf=(contract,timeframe)=>"gate-usdt:"+contract+":"+timeframe;
 async function select(symbol,contract,timeframe){const result=await controller.select(symbol,contract,timeframe);stateStore.apply({contract,timeframe,key:keyOf(contract,timeframe),status:result?"selection-committed":"selection-deferred"});return result}
 async function ingestRealtime(contract,timeframe,rows){
  const normalized=sourceAdapter.normalizeRealtime(contract,timeframe,rows);if(!normalized.length)return false;
  const accepted=await controller.ingestRealtime(contract,timeframe,normalized);
  if(accepted)stateStore.apply({contract,timeframe,key:keyOf(contract,timeframe),status:"unified-realtime-accepted",rowCount:normalized.length});return accepted;
 }
 async function reconcileBackfillUpdate(contract,timeframe){const result=await controller.reconcileBackfillUpdate(contract,timeframe);stateStore.apply({contract,timeframe,key:keyOf(contract,timeframe),status:"unified-history-reconciled",...result});return result}
 function resyncLatest(){return sourceAdapter.requestLatest(controller)}
 function readCachedSeries(contract,timeframe){return cache.readSeries(keyOf(contract,timeframe))}
 return Object.freeze({select,ingestRealtime,reconcileBackfillUpdate,resyncLatest,readCachedSeries,flushCache:()=>cache.flushPending(),get state(){return controller.state},get cache(){return cache}})
}
