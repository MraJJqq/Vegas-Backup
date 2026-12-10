import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("K-line series reads use a bounded LRU hot cache before IndexedDB", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /const hotSeriesCache=new Map\(\),HOT_SERIES_LIMIT=8/);
  assert.match(source, /const hot=getHotSeries\(key\);if\(hot\)return hot;/);
  assert.match(source, /setHotSeries\(key,result\)/);
  assert.match(source, /while\(hotSeriesCache\.size>HOT_SERIES_LIMIT\)/);
  const volatileFallback = source.match(/function putMemory\(key,previous,rows,done,status,error\)\{[\s\S]*?\n \}/);
  assert.ok(volatileFallback, "volatile fallback must remain a distinct cache path");
  assert.match(volatileFallback[0], /hotSeriesCache\.delete\(key\);EMA_DISPLAY_HOT_CACHE\.delete\(key\);broadcastHotCacheInvalidation\(key\)/,
    "volatile writes must invalidate stale persisted hot rows before subsequent reads");
});

test("K-line writes refresh local hot rows and broadcast cross-tab invalidation", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /const updatedRows=merge\(hot\.candles\|\|\[\],rows\)/);
  assert.match(source, /hotCacheChannel\?\.postMessage\(\{key\}\)/);
  assert.match(source, /hotCacheChannel\.onmessage=event=>\{const key=event\.data\?\.key;[\s\S]*?hotSeriesCache\.delete\(key\)/);
  assert.match(source, /function destroy\(\)[\s\S]*?hotCacheChannel\?\.close\(\)/, "controller teardown must close its BroadcastChannel");
  assert.match(source, /function broadcastHotCacheInvalidation\(key\)\{try\{hotCacheChannel\?\.postMessage\(\{key\}\)\}catch\(_\)\{\}\}/);
});

test("EMA hot display values use constant-time row-identity validation", async () => {
  const source = await readFile(new URL("../kline/gate-kline-controller.js", import.meta.url), "utf8");
  assert.match(source, /const EMA_DISPLAY_HOT_CACHE=new Map\(\)/);
  const hotReader = source.match(/function getHotEma\(key,rows\)\{[\s\S]*?\n/);
  assert.ok(hotReader, "EMA hot-cache reader must exist");
  assert.match(hotReader[0], /entry\.rows!==rows/);
  assert.doesNotMatch(hotReader[0], /emaSourceSignature/,
    "symbol switching must not rescan every candle to validate the EMA hot cache");
  assert.match(source, /EMA_DISPLAY_HOT_CACHE\.set\(key,\{signature,rows,values\}\)/);
  assert.match(source, /setHotEma\(key,rows,values,meta\.sourceSignature\)/);
  assert.match(source, /hotSeriesCache\.delete\(key\);EMA_DISPLAY_HOT_CACHE\.delete\(key\)/,
    "K-line mutations must invalidate the corresponding EMA hot cache");
  assert.match(source, /hotCacheChannel\.onmessage=event=>\{const key=event\.data\?\.key;if\(typeof key===\"string\"\)\{hotSeriesCache\.delete\(key\);EMA_DISPLAY_HOT_CACHE\.delete\(key\)\}\}/);
});
