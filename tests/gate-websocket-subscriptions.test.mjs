import test from "node:test";
import assert from "node:assert/strict";
import {buildGateSubscriptionPlan} from "../kline/gate-websocket-subscriptions.js";
test("subscribes every Gate instrument to native 1H, 4H, 8H and D feeds; 2H remains derived",()=>{
 const instruments=Array.from({length:22},(_,index)=>({symbol:"S"+index,gateContract:"S"+index+"_USDT"}));
 const plan=buildGateSubscriptionPlan(instruments);
 assert.equal(plan.length,88);
 assert.equal(plan[0].contract,"S0_USDT");
 assert.equal(new Set(plan.map(item=>item.key)).size,88);
 assert.deepEqual([...new Set(plan.map(item=>item.timeframe))],["1H","4H","8H","D"]);
 assert.equal(plan.some(item=>item.timeframe==="2H"),false);
 assert.deepEqual(plan.filter(item=>item.timeframe==="D").map(item=>item.interval),Array(22).fill("1d"));
});
test("derives contract names from USDT symbols and deduplicates identical contracts",()=>{
 const plan=buildGateSubscriptionPlan([{symbol:"BTC",contract:"BTCUSDT"},{symbol:"BTC2",gateContract:"BTC_USDT"}]);
 assert.equal(plan.length,4);
 assert.deepEqual(plan.map(item=>item.key),["1h|BTC_USDT","4h|BTC_USDT","8h|BTC_USDT","1d|BTC_USDT"]);
});
