export function createIndexedDbCacheInterface(driver){
 if(!driver||typeof driver.readSeries!=="function"||typeof driver.writeSeries!=="function"||typeof driver.flushPending!=="function")throw new TypeError("IndexedDB cache driver is incomplete");
 return Object.freeze({
  readSeries(key){if(typeof key!=="string"||!key.startsWith("gate-usdt:"))throw new TypeError("Invalid series cache key");return driver.readSeries(key)},
  writeSeries(key,rows,options={}){if(typeof key!=="string"||!key.startsWith("gate-usdt:")||!Array.isArray(rows))throw new TypeError("Invalid series cache write");return driver.writeSeries(key,rows,options)},
  flushPending(){return driver.flushPending()}
 });
}
