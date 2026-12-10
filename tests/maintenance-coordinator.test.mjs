import test from "node:test";
import assert from "node:assert/strict";
import { createKlineMaintenanceCoordinator } from "../kline/maintenance-coordinator.js";

test("only startup, integrity recovery, reconnect and resume can trigger backfill",async()=>{
  const calls=[];
  const controller={suspend(){},resume(){calls.push("controller-resume")},destroy(){}};
  const backfill={requestFullScan(reason,key){calls.push(["scan",reason,key]);return Promise.resolve({failed:0})},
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
  const backfill={requestFullScan:async()=>({failed:2}),suspend(){},resume(){},destroy(){}};
  const coordinator=createKlineMaintenanceCoordinator({controller,backfill});
  const result=await coordinator.run("open");
  assert.equal(result.failed,2);
  assert.deepEqual(result.failures,{backfill:2});
  coordinator.destroy();
});
