const localQueues=new Map();

export async function withKlineSeriesLock(key,work){
 const lockName="vegas-v9-kline:"+String(key);
 const locks=globalThis.navigator?.locks;
 if(locks?.request)return locks.request(lockName,{mode:"exclusive"},work);
 const previous=localQueues.get(lockName)||Promise.resolve();
 let release;
 const gate=new Promise(resolve=>{release=resolve});
 const tail=previous.catch(()=>{}).then(()=>gate);
 localQueues.set(lockName,tail);
 await previous.catch(()=>{});
 try{return await work()}
 finally{release();if(localQueues.get(lockName)===tail)localQueues.delete(lockName)}
}
