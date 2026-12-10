import test from "node:test";
import assert from "node:assert/strict";
import { createKlineMaintenanceCoordinator } from "../kline/maintenance-coordinator.js";
import { candleSourceWins, calculateEmaRows } from "../kline/gate-kline-controller.js";

function deferred(){
  let resolve;
  const promise=new Promise(r=>{resolve=r});
  return {promise,resolve};
}

test("maintenance coordinator queues a scheduled cycle received during an active cycle",async()=>{
  const gate=deferred();
  let refreshCalls=0,backfillCalls=0;
  const controller={refreshAll(){refreshCalls++;return refreshCalls===1?gate.promise:Promise.resolve({updated:1})},suspend(){},resume(){},destroy(){}};
  const backfill={requestFullScan(){backfillCalls++;return Promise.resolve({completed:true})},suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const first=coordinator.run("open");
  const overlapping=coordinator.run("scheduled");
  assert.equal(overlapping,first);
  assert.equal(coordinator.state.pendingRun,true);
  gate.resolve({updated:1});
  await first;
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(refreshCalls,2);
  assert.equal(backfillCalls,1);
  assert.equal(coordinator.state.pendingRun,false);
  coordinator.destroy();
});

test("integrity-mismatch reason is not downgraded by a later scheduled trigger",async()=>{
  const gate=deferred();
  const reasons=[];
  const controller={refreshAll(){return gate.promise},suspend(){},resume(){},destroy(){}};
  const backfill={requestFullScan(reason){reasons.push(reason);return Promise.resolve()},suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const first=coordinator.run("open");
  coordinator.run("integrity-mismatch");
  coordinator.run("scheduled");
  gate.resolve();
  await first;
  await new Promise(resolve=>setImmediate(resolve));
  assert.deepEqual(reasons,["open","integrity-mismatch"]);
  coordinator.destroy();
});

test("destroy prevents a queued maintenance rerun",async()=>{
  const gate=deferred();
  let refreshCalls=0;
  const controller={refreshAll(){refreshCalls++;return gate.promise},suspend(){},resume(){},destroy(){}};
  const backfill={requestFullScan(){return Promise.resolve()},suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const first=coordinator.run("open");
  coordinator.run("scheduled");
  coordinator.destroy();
  gate.resolve();
  await first;
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(refreshCalls,1);
});

test("REST candles win conflicts against newer WebSocket timestamps",()=>{
  const staleRest={t:100,o:10,h:12,l:9,c:11,v:100,_restRequestedAt:1000};
  const websocket={t:100,o:10,h:13,l:9,c:12,v:120,_wsReceivedAt:5000};
  const freshRest={t:100,o:10,h:14,l:9,c:13,v:130,_restRequestedAt:6000};
  assert.equal(candleSourceWins(staleRest,websocket),false);
  assert.equal(candleSourceWins(websocket,staleRest),true);
  assert.equal(candleSourceWins(freshRest,websocket),true);
  assert.equal(candleSourceWins(websocket,freshRest),false);
});

test("newer REST responses win over older REST responses",()=>{
  const oldRest={t:100,o:10,h:12,l:9,c:11,v:100,_restRequestedAt:1000};
  const newRest={t:100,o:10,h:13,l:9,c:12,v:120,_restRequestedAt:2000};
  assert.equal(candleSourceWins(newRest,oldRest),true);
  assert.equal(candleSourceWins(oldRest,newRest),false);
});

test("EMA ignores the unfinished candle close and carries the last confirmed value",()=>{
  const step=3600;
  const now=15*step*1000+30*60*1000;
  const candles=Array.from({length:15},(_,index)=>({
    t:(index+1)*step,
    o:100+index,
    h:102+index,
    l:99+index,
    c:101+index,
    v:10
  }));
  const changedOpen=[...candles];
  changedOpen[14]={...changedOpen[14],c:999,h:1000};
  const first=calculateEmaRows(candles,"1H",now);
  const second=calculateEmaRows(changedOpen,"1H",now);
  for(const period of [12,36,43,144,169,576,676]){
    const a=first.get(period),b=second.get(period);
    assert.equal(a.length,candles.length);
    assert.equal(a[14],a[13]);
    assert.equal(b[14],b[13]);
    assert.equal(a[14],b[14]);
  }
});

test("suspend clears a queued follow-up so resume does not replay stale work",async()=>{
  const gate=deferred();
  let refreshCalls=0;
  const controller={refreshAll(){refreshCalls++;return gate.promise},suspend(){},resume(){},destroy(){}};
  const backfill={requestFullScan(){return Promise.resolve()},suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const first=coordinator.run("open");
  coordinator.run("scheduled");
  coordinator.suspend();
  assert.equal(coordinator.state.pendingRun,false);
  gate.resolve();
  await first;
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(refreshCalls,1);
  coordinator.destroy();
});


test("maintenance result counts per-series update and backfill failures",async()=>{
  const controller={refreshAll:async()=>({total:22,updated:20,failed:2,interrupted:false}),suspend(){},resume(){},destroy(){}};
  const backfill={requestFullScan:async()=>({total:110,failed:3,failedKeys:["A:1H","B:4H","C:D"],interrupted:false}),suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const result=await coordinator.run("open");
  assert.deepEqual(result.failures,{inventory:0,update:2,backfill:3});
  assert.equal(result.failed,5,"resolved patrols with per-series failures must not be reported as successful");
  coordinator.destroy();
});
