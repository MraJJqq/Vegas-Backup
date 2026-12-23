const TIMEFRAMES=new Set(["15m","30m","1H","4H","8H"]);
const number=value=>{const n=Number(value);return Number.isFinite(n)?n:null};
function normalizeCandle(row,timeframe){
 if(!TIMEFRAMES.has(timeframe)||!row||typeof row!=="object")return null;
 const t=number(row.t??row.timestamp??row.ts),o=number(row.o??row.open),h=number(row.h??row.high),l=number(row.l??row.low),c=number(row.c??row.close),v=number(row.v??row.volume);
 if(![t,o,h,l,c,v].every(Number.isFinite)||t<=0||o<=0||h<=0||l<=0||c<=0||v<0||h<Math.max(o,c)||l>Math.min(o,c)||h<l)return null;
 const step=({ "15m":900,"30m":1800,"1H":3600,"4H":14400,"8H":28800})[timeframe];
 if(t%step!==0)return null;
 return {t,o,h,l,c,v};
}
export function createGateSourceAdapter(){
 return Object.freeze({
  id:"gate-usdt-perpetual",
  normalizeRealtime(contract,timeframe,rows){
   if(typeof contract!=="string"||!contract.endsWith("_USDT")||!Array.isArray(rows))return [];
   return rows.map(row=>normalizeCandle(row,timeframe)).filter(Boolean);
  },
  normalizeHistory(timeframe,rows){return (Array.isArray(rows)?rows:[]).map(row=>normalizeCandle(row,timeframe)).filter(Boolean)},
  requestLatest(controller){if(typeof controller?.resyncLatest!=="function")throw new TypeError("Gate latest adapter requires a K-line controller");return controller.resyncLatest()}
 });
}
