export function createUnifiedDataInterface({controller,cache,stateStore,sourceAdapter,restAdapter}){
 if(!controller||!cache||!stateStore||!sourceAdapter||!restAdapter)throw new TypeError("Unified data interface requires controller, cache, state store and source adapter");
 const keyOf=(contract,timeframe)=>"gate-usdt:"+contract+":"+timeframe;
 function publishState(event){return stateStore.apply(event)}
 async function select(symbol,contract,timeframe){const result=await controller.select(symbol,contract,timeframe);publishState({contract,timeframe,key:keyOf(contract,timeframe),status:result?"selection-committed":"selection-deferred"});return result}
 async function ingestRealtime(contract,timeframe,rows){
  const normalized=sourceAdapter.normalizeRealtime(contract,timeframe,rows);if(!normalized.length)return false;
  const accepted=await controller.ingestRealtime(contract,timeframe,normalized);
  if(accepted)publishState({contract,timeframe,key:keyOf(contract,timeframe),status:"unified-realtime-accepted",rowCount:normalized.length});return accepted;
 }
 async function reconcileBackfillUpdate(contract,timeframe){const result=await controller.reconcileBackfillUpdate(contract,timeframe);publishState({contract,timeframe,key:keyOf(contract,timeframe),status:"unified-history-reconciled",...result});return result}
 function resyncLatest(){return sourceAdapter.requestLatest(controller)}
 async function fetchCardQuotes(instruments,options={}){if(typeof restAdapter?.requestTickers!=="function")throw new TypeError("Unified data interface has no Gate ticker adapter");const rows=await restAdapter.requestTickers(options);return sourceAdapter.normalizeTickers(rows,instruments)}
 function readCachedSeries(contract,timeframe){return cache.readSeries(keyOf(contract,timeframe))}
 function writeCachedSeries(contract,timeframe,rows,options={}){return cache.writeSeries(keyOf(contract,timeframe),rows,options)}
 return Object.freeze({select,ingestRealtime,reconcileBackfillUpdate,resyncLatest,fetchCardQuotes,readCachedSeries,writeCachedSeries,flushCache:()=>cache.flushPending(),publishState,getSeriesState:(contract,timeframe)=>stateStore.get(contract,timeframe),subscribeSeries:listener=>stateStore.subscribe(listener),get state(){return controller.state},get cache(){return cache}})
}
