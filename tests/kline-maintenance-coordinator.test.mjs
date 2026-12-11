import test from "node:test";
import assert from "node:assert/strict";
import { createKlineMaintenanceCoordinator } from "../kline/maintenance-coordinator.js";

const deferred=()=>{let resolve;const promise=new Promise(r=>{resolve=r});return {promise,resolve}};

test("maintenance coordinator runs only the independent history backfill",async()=>{
  const calls=[];
  const controller={
    createLocalInventory(){calls.push("inventory");throw new Error("must not run")},
    refreshAll(){calls.push("latest-patrol");throw new Error("must not run")},
    suspend(){},resume(){calls.push("controller-resume")},destroy(){}
  };
  const backfill={requestRepair(reason,key){calls.push(["backfill",reason,key]);return Promise.resolve({total:110,failed:0})},
    suspend(){},resume(){calls.push("backfill-resume");return Promise.resolve({failed:0})},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  await coordinator.run("open");
  assert.deepEqual(calls,[["backfill","open",undefined]]);
  assert.equal(coordinator.state.pendingRun,false);
  coordinator.destroy();
});

test("integrity repair is queued while websocket reconnect is ignored",async()=>{
  const gate=deferred(),calls=[];
  const controller={refreshAll(){calls.push("latest-patrol")},suspend(){},resume(){},destroy(){}};
  const backfill={requestRepair(reason,key){calls.push([reason,key]);return calls.length===1?gate.promise:Promise.resolve({failed:0})},
    suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const first=coordinator.run("open");
  coordinator.run("websocket-reconnect");
  coordinator.run("integrity-mismatch","series-A");
  gate.resolve({failed:0});
  await first;
  await new Promise(resolve=>setImmediate(resolve));
  assert.deepEqual(calls,[["open",undefined],["integrity-mismatch","series-A"]]);
  coordinator.destroy();
});

test("manual refresh is routed to a targeted backfill after startup",async()=>{
  const calls=[];
  const controller={suspend(){},resume(){return Promise.resolve(true)},destroy(){}};
  const backfill={requestRepair(reason,key){calls.push([reason,key]);return Promise.resolve({failed:0})},
    suspend(){},resume(){return Promise.resolve({failed:0})},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  await coordinator.run("open");
  await coordinator.run("manual-refresh","series-A");
  assert.deepEqual(calls,[["open",undefined],["manual-refresh","series-A"]]);
  coordinator.destroy();
});

test("resume restores the selected series and resumes the persistent backfill queue",async()=>{
  const calls=[];
  const controller={suspend(){calls.push("controller-suspend")},resume(){calls.push("controller-resume");return Promise.resolve(true)},destroy(){}};
  const backfill={requestRepair(){calls.push("full-scan")},suspend(){calls.push("backfill-suspend")},
    resume(){calls.push("backfill-resume");return Promise.resolve({failed:0})},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  coordinator.suspend();
  assert.deepEqual(calls,["controller-suspend","backfill-suspend"]);
  assert.equal(await coordinator.resume(),true);
  assert.deepEqual(calls,["controller-suspend","backfill-suspend","controller-resume","backfill-resume"]);
  coordinator.destroy();
});

test("destroy prevents a queued backfill rerun",async()=>{
  const gate=deferred();let calls=0;
  const controller={suspend(){},resume(){},destroy(){}};
  const backfill={requestRepair(){calls++;return gate.promise},suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const first=coordinator.run("open");coordinator.run("integrity-mismatch","series-A");
  coordinator.destroy();gate.resolve({failed:0});await first;
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(calls,1);
});

test("only startup, integrity recovery, manual repair and resume can trigger backfill",async()=>{
  const calls=[];
  const controller={suspend(){},resume(){calls.push("controller-resume")},destroy(){}};
  const backfill={requestRepair(reason,key){calls.push(["scan",reason,key]);return Promise.resolve({failed:0})},
    suspend(){},resume(){calls.push("resume-backfill");return Promise.resolve({failed:0})},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  await coordinator.run("open");
  await coordinator.run("ordinary-event");
  await coordinator.run("integrity-mismatch","A:1H");
  assert.deepEqual(calls,[["scan","open",undefined],["scan","integrity-mismatch","A:1H"]]);
  coordinator.suspend();await coordinator.resume();
  assert.deepEqual(calls.slice(-2),["controller-resume","resume-backfill"]);
  coordinator.destroy();
});

test("a failed backfill is surfaced without starting a second data patrol",async()=>{
  const controller={suspend(){},resume(){},destroy(){}};
  const backfill={requestRepair:async()=>({failed:2}),suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const result=await coordinator.run("open");
  assert.equal(result.failed,2);
  assert.deepEqual(result.failures,{backfill:2});
  coordinator.destroy();
});


test("distinct queued repair targets are promoted to one full integrity patrol",async()=>{
  const gate=deferred(),calls=[];
  const controller={suspend(){},resume(){},destroy(){}};
  const backfill={requestRepair(reason,key){
    calls.push([reason,key]);
    return calls.length===1?gate.promise:Promise.resolve({failed:0});
  },suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const first=coordinator.run("open");
  coordinator.run("integrity-mismatch","series-A");
  coordinator.run("integrity-mismatch","series-B");
  gate.resolve({failed:0});
  await first;
  await new Promise(resolve=>setImmediate(resolve));
  assert.deepEqual(calls,[["open",undefined],["integrity-mismatch",undefined]]);
  coordinator.destroy();
});

test("duplicate queued repair targets remain a single targeted repair",async()=>{
  const gate=deferred(),calls=[];
  const controller={suspend(){},resume(){},destroy(){}};
  const backfill={requestRepair(reason,key){
    calls.push([reason,key]);
    return calls.length===1?gate.promise:Promise.resolve({failed:0});
  },suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const first=coordinator.run("open");
  coordinator.run("integrity-mismatch","series-A");
  coordinator.run("manual-refresh","series-A");
  gate.resolve({failed:0});
  await first;
  await new Promise(resolve=>setImmediate(resolve));
  assert.deepEqual(calls,[["open",undefined],["integrity-mismatch","series-A"]]);
  coordinator.destroy();
});
