const WS_URL="wss://fx-ws.gateio.ws/v4/ws/usdt";
const CHANNEL="futures.candlesticks";
const NATIVE_INTERVALS=Object.freeze([["15m","15m"],["30m","30m"],["1h","1H"],["4h","4H"],["8h","8H"]]);
export const WS_SUBSCRIBE_ACK_TIMEOUT_MS=15000;
const RECONNECT_BASE_MS=1000,RECONNECT_MAX_MS=30000;
export function websocketReconnectDelay(attempt){return Math.min(RECONNECT_MAX_MS,RECONNECT_BASE_MS*2**Math.min(5,Math.max(0,Number(attempt)||0)));}
export function buildGateSubscriptionPlan(instruments=[]){
 const seen=new Set(),plan=[];
 for(const instrument of instruments){
  const rawContract=String(instrument?.gateContract||instrument?.contract||"");
  const contract=rawContract.endsWith("_USDT")?rawContract:rawContract.replace(/USDT$/,"_USDT");
  if(!contract)continue;
  for(const [interval,timeframe] of NATIVE_INTERVALS){
   const key=interval+"|"+contract;
   if(seen.has(key))continue;
   seen.add(key);plan.push(Object.freeze({contract,interval,timeframe,key}));
  }
 }
 return plan;
}
export function createGateWebSocketSubscriptions({
 instruments=[],onCandle=()=>{},onResync=()=>{},onState=()=>{},
 WebSocketImpl=globalThis.WebSocket,setTimeoutImpl=setTimeout,clearTimeoutImpl=clearTimeout,
 setIntervalImpl=setInterval,clearIntervalImpl=clearInterval
}={}){
 if(typeof onCandle!=="function")throw new TypeError("WebSocket subscription requires onCandle");
 const plan=buildGateSubscriptionPlan(instruments),byKey=new Map(plan.map(item=>[item.interval+"|"+item.contract,item]));
 let socket=null,started=false,destroyed=false,attempt=0,nextId=1,lastPongAt=0,connectedAt=0;
 let reconnectTimer=0,pingTimer=0,watchdogTimer=0,ackTimer=0,sendTimer=0;
 let pendingAcks=new Map(),acknowledged=0,connectionGeneration=0,hasReachedReady=false;
 function clearTimers(){
  if(reconnectTimer)clearTimeoutImpl(reconnectTimer);
  if(ackTimer)clearTimeoutImpl(ackTimer);
  if(sendTimer)clearTimeoutImpl(sendTimer);
  if(pingTimer)clearIntervalImpl(pingTimer);
  if(watchdogTimer)clearIntervalImpl(watchdogTimer);
  reconnectTimer=ackTimer=sendTimer=pingTimer=watchdogTimer=0;
 }
 function closeSocket(reason){
  clearTimers();pendingAcks.clear();acknowledged=0;
  const old=socket;socket=null;
  if(old){old.onopen=old.onmessage=old.onerror=old.onclose=null;try{old.close(1000,reason||"subscription-reset")}catch(_){}}
 }
 function scheduleReconnect(reason){
  if(!started||destroyed||reconnectTimer)return;
  const delay=websocketReconnectDelay(attempt++);
  onState({status:"websocket-reconnect-scheduled",reason,retryInMs:delay,attempt});
  reconnectTimer=setTimeoutImpl(()=>{reconnectTimer=0;connect()},delay);
 }
 function connect(){
  if(!started||destroyed||socket)return;
  if(typeof WebSocketImpl!=="function"){onState({status:"websocket-unavailable"});return}
  let ws;try{ws=new WebSocketImpl(WS_URL)}catch(_){scheduleReconnect("socket-construction-failed");return}
  socket=ws;connectedAt=0;const generation=++connectionGeneration;
  onState({status:"websocket-connecting",subscriptions:plan.length});
  ws.onopen=()=>{
   if(socket!==ws||!started)return;
   connectedAt=Date.now();lastPongAt=connectedAt;pendingAcks.clear();acknowledged=0;
   let index=0;
   const sendNext=()=>{
    if(socket!==ws||generation!==connectionGeneration||ws.readyState!==WebSocketImpl.OPEN||!started)return;
    if(index>=plan.length){
     ackTimer=setTimeoutImpl(()=>{
      if(socket===ws&&pendingAcks.size){onState({status:"websocket-subscribe-ack-timeout",pending:pendingAcks.size,total:plan.length});try{ws.close()}catch(_){}}
     },WS_SUBSCRIBE_ACK_TIMEOUT_MS);
     return;
    }
    const sub=plan[index++],id=nextId++;
    pendingAcks.set(id,sub);
    try{ws.send(JSON.stringify({id,time:Math.floor(Date.now()/1000),channel:CHANNEL,event:"subscribe",payload:[sub.interval,sub.contract]}))}
    catch(error){onState({status:"websocket-subscribe-send-failed",contract:sub.contract,timeframe:sub.timeframe,error:String(error?.message||error)});try{ws.close()}catch(_){}return}
    sendTimer=setTimeoutImpl(sendNext,25);
   };
   pingTimer=setIntervalImpl(()=>{if(socket===ws&&ws.readyState===WebSocketImpl.OPEN)try{ws.send(JSON.stringify({time:Math.floor(Date.now()/1000),channel:"futures.ping"}))}catch(_){try{ws.close()}catch(__){}}},20000);
   watchdogTimer=setIntervalImpl(()=>{if(socket===ws&&ws.readyState===WebSocketImpl.OPEN&&Date.now()-lastPongAt>65000){onState({status:"websocket-heartbeat-timeout"});try{ws.close()}catch(_){}}},20000);
   sendNext();
  };
  ws.onmessage=event=>{
   if(socket!==ws||!started)return;
   let message;try{message=JSON.parse(event.data)}catch(_){return}
   if(message.channel==="futures.pong"||message.event==="pong"){lastPongAt=Date.now();return}
   if(message.channel===CHANNEL&&message.event==="subscribe"){
    const id=Number(message.id),sub=pendingAcks.get(id);
    if(message.error||message.result?.status==="error"){
     onState({status:"websocket-subscribe-failed",contract:sub?.contract||"",timeframe:sub?.timeframe||"",error:message.error||message.result||message});
     try{ws.close()}catch(_){}return;
    }
    if(sub){pendingAcks.delete(id);acknowledged++}
    if(acknowledged===plan.length&&pendingAcks.size===0){
     if(ackTimer){clearTimeoutImpl(ackTimer);ackTimer=0}
     onState({status:"websocket-subscriptions-ready",subscriptions:acknowledged,total:plan.length});
     const reconnected=hasReachedReady;hasReachedReady=true;
     if(reconnected){try{onResync({reconnected:true,subscriptions:plan.length})}catch(error){onState({status:"websocket-resync-callback-failed",error:String(error?.message||error)})}}
    }
    return;
   }
   if(message.event==="error"){onState({status:"websocket-server-error",error:message.error||message.result||message});try{ws.close()}catch(_){}return}
   if(message.channel!==CHANNEL||message.event!=="update"||!Array.isArray(message.result))return;
   for(const row of message.result){
    const identity=String(row?.n||""),separator=identity.indexOf("_");
    if(separator<=0)continue;
    const sub=byKey.get(identity.slice(0,separator)+"|"+identity.slice(separator+1));
    if(sub)onCandle(sub.contract,sub.timeframe,[row]);
   }
  };
  ws.onerror=()=>{try{ws.close()}catch(_){}};
  ws.onclose=()=>{
   if(socket!==ws)return;
   socket=null;clearTimers();pendingAcks.clear();acknowledged=0;
   if(connectedAt>0&&Date.now()-connectedAt>=60000)attempt=0;
   onState({status:"websocket-disconnected"});
   scheduleReconnect("socket-close");
  };
 }
 function start(){if(destroyed||started)return false;started=true;connect();return true}
 function suspend(){if(destroyed)return;started=false;closeSocket("page-hidden")}
 function resume(){if(destroyed)return false;if(started&&socket)return true;started=true;connect();return true}
 function destroy(){if(destroyed)return;started=false;destroyed=true;closeSocket("destroyed")}
 return Object.freeze({start,suspend,resume,destroy,get state(){return Object.freeze({started,destroyed,connected:!!socket&&socket.readyState===WebSocketImpl.OPEN,subscriptions:plan.length,acknowledged,pendingAcks:pendingAcks.size,reconnectAttempt:attempt})}});
}
