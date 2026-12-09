import test from "node:test";
import assert from "node:assert/strict";
import { createLatestPatrolScheduler } from "../kline/latest-patrol-scheduler.js";

function fakeTimers(){
 let nextId=1;
 const jobs=new Map();
 return {
  setTimeout(fn,delay){const id=nextId++;jobs.set(id,{fn,delay});return id},
  clearTimeout(id){jobs.delete(id)},
  async runNext(){const entry=jobs.entries().next().value;if(!entry)return false;jobs.delete(entry[0]);entry[1].fn();await new Promise(resolve=>setImmediate(resolve));return true},
  get jobs(){return [...jobs.values()]}
 };
}

test("latest patrol starts immediately and repeats after a completed full sweep",async()=>{
 const timers=fakeTimers();let calls=0;
 const scheduler=createLatestPatrolScheduler({run:async()=>{calls++;return {total:110,failed:0,interrupted:false}},setTimeoutImpl:timers.setTimeout,clearTimeoutImpl:timers.clearTimeout});
 scheduler.start();
 assert.equal(timers.jobs[0].delay,0);
 await timers.runNext();
 assert.equal(calls,1);
 assert.equal(timers.jobs[0].delay,60000);
 await timers.runNext();
 assert.equal(calls,2);
 scheduler.destroy();
 assert.equal(timers.jobs.length,0);
});

test("latest patrol retries failed or interrupted sweeps sooner",async()=>{
 const timers=fakeTimers();
 const scheduler=createLatestPatrolScheduler({run:async()=>({total:110,failed:2,interrupted:false}),setTimeoutImpl:timers.setTimeout,clearTimeoutImpl:timers.clearTimeout});
 scheduler.start();
 await timers.runNext();
 assert.equal(timers.jobs[0].delay,15000);
 scheduler.destroy();
});

test("latest patrol suspends timers and resumes with an immediate sweep",async()=>{
 const timers=fakeTimers();let calls=0,active=true;
 const scheduler=createLatestPatrolScheduler({run:async()=>{calls++;return {failed:0}},isActive:()=>active,setTimeoutImpl:timers.setTimeout,clearTimeoutImpl:timers.clearTimeout});
 scheduler.start();
 scheduler.suspend();
 assert.equal(timers.jobs.length,0);
 active=true;scheduler.resume();
 await timers.runNext();
 assert.equal(calls,1);
 scheduler.destroy();
 assert.equal(scheduler.state.destroyed,true);
});
