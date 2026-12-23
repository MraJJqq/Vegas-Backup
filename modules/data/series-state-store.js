const VALID=new Set(["15m","30m","1H","4H","8H"]);
function resolveIdentity(event){
 if(event?.key&&String(event.key).startsWith("gate-usdt:")){const parts=String(event.key).split(":");return {key:event.key,contract:parts[1]||"",timeframe:parts[2]||""}}
 if(event?.contract&&VALID.has(event.timeframe))return {key:"gate-usdt:"+event.contract+":"+event.timeframe,contract:event.contract,timeframe:event.timeframe};
 return null;
}
export function createSeriesStateStore(){
 const series=new Map(),listeners=new Set();let revision=0;
 function apply(event){
  const identity=resolveIdentity(event);if(!identity)return null;
  const previous=series.get(identity.key)||{...identity,revision:0,status:"unknown",updatedAt:0};
  const next=Object.freeze({...previous,...identity,status:String(event.status||previous.status),revision:++revision,updatedAt:Date.now(),lastEvent:Object.freeze({...event})});
  series.set(identity.key,next);for(const listener of listeners){try{listener(next)}catch(error){queueMicrotask(()=>{throw error})}}return next;
 }
 function get(contract,timeframe){if(!VALID.has(timeframe))return null;return series.get("gate-usdt:"+contract+":"+timeframe)||null}
 function subscribe(listener){if(typeof listener!=="function")throw new TypeError("State listener must be a function");listeners.add(listener);return ()=>listeners.delete(listener)}
 function snapshot(){return Object.freeze({revision,series:Object.freeze([...series.values()])})}
 return Object.freeze({apply,get,subscribe,snapshot,clear(){series.clear();revision++}});
}
