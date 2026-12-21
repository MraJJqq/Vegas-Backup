import test from "node:test";
import assert from "node:assert/strict";
import {buildGateSubscriptionPlan} from "../kline/gate-websocket-subscriptions.js";
test("subscribes every Gate instrument to all five native 15m, 30m, 1H, 4H and 8H WebSocket feeds",()=>{
 const instruments=Array.from({length:22},(_,index)=>({symbol:"S"+index,gateContract:"S"+index+"_USDT"}));
 const plan=buildGateSubscriptionPlan(instruments);
 assert.equal(plan.length,110);
 assert.equal(plan[0].contract,"S0_USDT");
 assert.equal(new Set(plan.map(item=>item.key)).size,110);
 assert.deepEqual([...new Set(plan.map(item=>item.timeframe))],["15m","30m","1H","4H","8H"]);
 assert.equal(plan.some(item=>item.timeframe==="8H"),true,"8H must be subscribed as a native Gate candlestick interval");
 assert.deepEqual(plan.filter(item=>item.timeframe==="15m").map(item=>item.interval),Array(22).fill("15m"));
 assert.deepEqual(plan.filter(item=>item.timeframe==="30m").map(item=>item.interval),Array(22).fill("30m"));
});
test("derives contract names from USDT symbols and deduplicates identical contracts",()=>{
 const plan=buildGateSubscriptionPlan([{symbol:"BTC",contract:"BTCUSDT"},{symbol:"BTC2",gateContract:"BTC_USDT"}]);
 assert.equal(plan.length,5);
 assert.deepEqual(plan.map(item=>item.key),["15m|BTC_USDT","30m|BTC_USDT","1h|BTC_USDT","4h|BTC_USDT","8h|BTC_USDT"]);
});
