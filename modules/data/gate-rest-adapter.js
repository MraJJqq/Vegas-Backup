const TICKERS_URL="https://api.gateio.ws/api/v4/futures/usdt/tickers";
function wait(ms,signal){return new Promise((resolve,reject)=>{if(signal?.aborted){reject(new DOMException("Aborted","AbortError"));return}const timer=setTimeout(done,ms);function done(){signal?.removeEventListener("abort",cancel);resolve()}function cancel(){clearTimeout(timer);signal?.removeEventListener("abort",cancel);reject(new DOMException("Aborted","AbortError"))}signal?.addEventListener("abort",cancel,{once:true})})}
export function createGateRestAdapter({requestJSON}={}){
 if(typeof requestJSON!=="function")throw new TypeError("Gate REST adapter requires the shared request scheduler");
 async function request(url,options={}){
  if(typeof url!=="string"||!url.startsWith("https://api.gateio.ws/api/v4/futures/usdt/"))throw new TypeError("Gate REST adapter rejected a non-Gate USDT futures URL");
  return requestJSON(url,options);
 }
 async function requestTickers({signal,shouldContinue=()=>!signal?.aborted}={}){
  let lastError=null;
  for(let attempt=0;attempt<3;attempt++){
   if(signal?.aborted||!shouldContinue())throw new DOMException("Aborted","AbortError");
   try{const result=await request(TICKERS_URL,{signal,priority:"latest",timeoutMs:15000,shouldContinue});if(!Array.isArray(result?.rows))throw new Error("Gate futures tickers response invalid");return result.rows}
   catch(error){lastError=error;if(signal?.aborted||!shouldContinue()||error?.name==="AbortError"||attempt===2)throw error;await wait(700*2**attempt,signal)}
  }
  throw lastError||new Error("Gate futures tickers unavailable");
 }
 return Object.freeze({id:"gate-usdt-rest",request,requestTickers});
}
