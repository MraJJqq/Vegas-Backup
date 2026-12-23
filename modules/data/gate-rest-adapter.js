export function createGateRestAdapter({requestJSON}={}){
 if(typeof requestJSON!=="function")throw new TypeError("Gate REST adapter requires the shared request scheduler");
 return Object.freeze({
  id:"gate-usdt-rest",
  request(url,options={}){
   if(typeof url!=="string"||!url.startsWith("https://api.gateio.ws/api/v4/futures/usdt/"))throw new TypeError("Gate REST adapter rejected a non-Gate USDT futures URL");
   return requestJSON(url,options);
  }
 });
}
