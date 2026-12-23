(function(){
"use strict";
/* ============ 可调参数 ============ */
var SPEED=Math.PI/60; // 巡航速度（弧度/秒）
var OPACITY=.85;
var SHOW=3.6;
var CURVE=.28;
var FRICTION=1.8;
var FLING_MAX=5;
var SLOP=4;
var CRUISE_MS=1000/30; // 巡航时约 30fps；拖动和惯性阶段仍按屏幕刷新率运行
var FLUSH_MS=250;   // 行情文字最多每 250ms 写一次 DOM
/* ================================= */

var CATALOG=window.V10_INSTRUMENT_CATALOG;
if(!Array.isArray(CATALOG)||CATALOG.length!==11)throw new Error("V10 instrument catalog unavailable");

/* 性能 CSS：独立图层 + 隔离布局（不用 paint 包含，避免裁掉发光/阴影） */
var perfCss=document.createElement("style");
perfCss.textContent=".c{will-change:transform,opacity;backface-visibility:hidden;-webkit-backface-visibility:hidden;contain:layout style}";
document.head.appendChild(perfCss);

var SYMS=CATALOG.map(function(item){return [item.symbol,0]});
var N=SYMS.length,W=172,H=100,TAU=Math.PI*2,step=TAU/N,A=SHOW*step;

var ring=document.getElementById("ring"),vp=document.getElementById("vp");
var els=[],pe=[],ce=[],lastX=new Float64Array(N),lastY=new Float64Array(N),lastScale=new Float64Array(N),slotAngle=new Float64Array(N),slotSin=new Float64Array(N),slotCos=new Float64Array(N);
lastX.fill(NaN);lastY.fill(NaN);lastScale.fill(NaN);
for(var si=0;si<N;si++){slotAngle[si]=si*step;slotSin[si]=Math.sin(slotAngle[si]);slotCos[si]=Math.cos(slotAngle[si]);}
var price=new Float64Array(N),open=new Float64Array(N),op=new Float64Array(N);
var dirty=new Uint8Array(N),hid=new Uint8Array(N).fill(1),dn=new Int8Array(N).fill(-1);
var lastPriceText=new Array(N).fill(null),lastChangeText=new Array(N).fill(null);
var order=new Uint8Array(N);for(var oi=0;oi<N;oi++)order[oi]=oi;

var tpl=document.createElement("div");
tpl.className="c";
tpl.innerHTML='<div class="fg"><div class="row"><div class="sym"><img class="ico" alt=""><span class="nm"></span></div></div><div class="quote"><div class="price"></div><div class="chg"></div></div></div>';
var frag=document.createDocumentFragment();

for(var i=0;i<N;i++){
  var e=tpl.cloneNode(true),name=SYMS[i][0],ic=e.querySelector(".ico");
  e.dataset.symbol=name;
  var asset=CATALOG[i],logo=asset.logo;
  /* Logo 启动时一次性预载，避免滚入时解码卡一下 */
  if(logo){ic.alt=name;ic.decoding="async";ic.src="./assets/logos/"+asset.logoGroup+"/"+logo+".svg";}
  else{ic.remove();}
  e.querySelector(".nm").textContent=name+"USDT";
  e.style.visibility="hidden";
  els.push(e);pe.push(e.querySelector(".price"));ce.push(e.querySelector(".chg"));
  price[i]=0;open[i]=0;dirty[i]=1;
  frag.appendChild(e);
}
vp.appendChild(frag);

function fmt(v){
  var d=v>=1000?1:v>=10?2:v>=1?3:v>=.01?4:8,s=v.toFixed(d);
  if(v>=1000){var p=s.split(".");s=p[0].replace(/\B(?=(\d{3})+(?!\d))/g,",")+"."+p[1]}
  return s;
}
function flush(i){
  dirty[i]=0;
  var p=price[i],o=open[i];
  if(!(p>0)){if(lastPriceText[i]!=="--"){pe[i].textContent="--";lastPriceText[i]="--"}if(lastChangeText[i]!=="--"){ce[i].textContent="--";lastChangeText[i]="--"}return}
  var up=!(o>0)||p>=o,pct=o>0?(p-o)/o*100:0;
  var priceText=fmt(p),changeText=o>0?(up?"▲ +":"▼ ")+Math.abs(pct).toFixed(2)+"%":"--";
  if(priceText!==lastPriceText[i]){pe[i].textContent=priceText;lastPriceText[i]=priceText}
  if(changeText!==lastChangeText[i]){ce[i].textContent=changeText;lastChangeText[i]=changeText}
  var d=up?0:1;
  if(d!==dn[i]){dn[i]=d;els[i].classList.toggle("dn",d===1)}
}

for(var j=0;j<N;j++)flush(j);

/* 只刷新当前可见且有新数据的卡片（隐藏的卡片滚入时再刷） */
var needFlush=false,lastFlush=0;
function flushVisible(){for(var k=0;k<N;k++){if(!hid[k]&&dirty[k])flush(k)}}

var Wd=0,Hd=0,bs=1,Rx=1,Ry=0,x0=0,y0=0;
function layout(force){
  var nextWidth=vp.clientWidth,nextHeight=vp.clientHeight;
  if(!force&&nextWidth===Wd&&nextHeight===Hd)return;
  Wd=nextWidth;Hd=nextHeight;
  A=SHOW*step;
  var cw=Math.min(Wd/7.6,Hd*1.6);
  bs=cw/W;
  Rx=cw*1.08/step;
  Ry=CURVE*Hd/(1-Math.cos(A));
  x0=Wd/2-W/2;
  y0=Hd*.96-cw*H/W/2-H/2;
  render();
}

var pos=0;
function render(){
  var sinPos=Math.sin(pos),cosPos=Math.cos(pos);
  for(var slot=0;slot<N;slot++){
    var i=order[slot];
    var f=pos+slotAngle[slot];f-=TAU*Math.round(f/TAU);
    var a=f<0?-f:f,e=els[i];
    if(a>=A){if(!hid[i]){hid[i]=1;op[i]=0;e.style.opacity=0;e.style.visibility="hidden";e.style.pointerEvents="none"}continue}
    if(hid[i]){hid[i]=0;e.style.visibility="visible";e.style.pointerEvents="auto";if(dirty[i])flush(i)}
    var sinF=sinPos*slotCos[slot]+cosPos*slotSin[slot];
    var c=cosPos*slotCos[slot]-sinPos*slotSin[slot];
    var tx=Math.round((x0+sinF*Rx)*100)/100,ty=Math.round((y0-(1-c)*Ry)*100)/100,sc=Math.round(bs*(.62+.38*c)*10000)/10000;
    if(tx!==lastX[i]||ty!==lastY[i]||sc!==lastScale[i]){
      e.style.transform="translate3d("+tx.toFixed(2)+"px,"+ty.toFixed(2)+"px,0) scale("+sc.toFixed(4)+")";
      lastX[i]=tx;lastY[i]=ty;lastScale[i]=sc;
    }
    var o=(1-a/A)*2.4;o=o>1?1:o;o=Math.round(o*OPACITY*400)/400;
    if(o!==op[i]){op[i]=o;e.style.opacity=o}
  }
}

/* 主循环 */
var vel=0,dir=1,vis=true,raf=0,cruiseTimer=0,last=0,drag=false;
var paused=true;
var pid=-1,lx=0,cx=0,sx=0,lastTap=0,tapSymbol=null,lastTouchEnd=0;
var st=new Float64Array(8),sp=new Float64Array(8),sn=0;

function wake(){if(cruiseTimer){clearTimeout(cruiseTimer);cruiseTimer=0}if(!raf&&vis&&!document.hidden){last=performance.now();raf=requestAnimationFrame(tick)}}
function stop(){if(raf){cancelAnimationFrame(raf);raf=0}if(cruiseTimer){clearTimeout(cruiseTimer);cruiseTimer=0}}
function tick(ts){
  raf=0;
  if(!vis||document.hidden)return;
  /* 巡航限帧：慢速移动 30fps 肉眼无差别，帧时间更稳 */
  if(pid===-1&&!drag&&!paused&&Math.abs(vel-dir*SPEED)<.003&&ts-last<CRUISE_MS){cruiseTimer=setTimeout(function(){cruiseTimer=0;if(!raf&&vis&&!document.hidden)raf=requestAnimationFrame(tick)},Math.max(0,CRUISE_MS-(ts-last)));return}
  var dt=(ts-last)/1000;dt=dt>.05?.05:dt<0?0:dt;last=ts;
  var target=paused?0:dir*SPEED;
  if(pid!==-1&&drag){
    pos+=(cx-lx)/Rx;lx=cx;
    var k=sn&7;st[k]=ts;sp[k]=pos;sn++;
  }else{
    vel+=(target-vel)*(1-Math.exp(-dt*FRICTION));
    pos+=vel*dt;
  }
  render();
  /* 行情文字节流：拖动时不写 DOM，且最多每 250ms 一次 */
  if(needFlush&&!drag&&ts-lastFlush>=FLUSH_MS){lastFlush=ts;needFlush=false;flushVisible()}
  if(drag||!paused||needFlush||vel-target>.003||target-vel>.003)raf=requestAnimationFrame(tick);
  else vel=0;
}

/* 手势 / 鼠标 */
function fling(now){
  var n=sn<8?sn:8,nk=(sn-1)&7;
  if(n<2||now-st[nk]>80)return 0;
  var ok=nk;
  for(var m=1;m<n;m++){var k=(sn-1-m)&7;if(st[nk]-st[k]>100)break;ok=k}
  var t=st[nk]-st[ok];
  return t>16?(sp[nk]-sp[ok])/(t/1000):0;
}
function setDir(){if(vel>.05)dir=1;else if(vel<-.05)dir=-1}

ring.addEventListener("touchend",function(e){if(e.changedTouches.length!==1||e.touches.length!==0)return;var now=performance.now();if(lastTouchEnd&&now-lastTouchEnd<=320){e.preventDefault();lastTouchEnd=0}else lastTouchEnd=now},{passive:false});
ring.addEventListener("touchcancel",function(){lastTouchEnd=0},{passive:true});
ring.addEventListener("pointerdown",function(e){
  if(pid!==-1)return;
  if(e.pointerType==="mouse"&&e.button!==0)return;
  pid=e.pointerId;drag=false;sx=lx=cx=e.clientX;
  var t=e.target,card=t&&t.closest?t.closest(".c"):null;
  tapSymbol=card?card.dataset.symbol:null;
  ring.setPointerCapture(pid);
  wake(); // 按下即恢复全帧率，避免首次拖动延迟
});
ring.addEventListener("pointermove",function(e){
  if(e.pointerId!==pid)return;
  if(!drag){
    if(Math.abs(e.clientX-sx)<SLOP)return;
    drag=true;window.parent.postMessage({type:"VEGAS_CARD_INTERACTION",active:true},location.origin);tapSymbol=null;vel=0;sn=0;lx=cx=e.clientX;wake();return;
  }
  cx=e.clientX;
});
function end(e){
  if(e.pointerId!==pid)return;
  pid=-1;
  if(drag){
    drag=false;window.parent.postMessage({type:"VEGAS_CARD_INTERACTION",active:false},location.origin);pos+=(cx-lx)/Rx;
    var v=fling(performance.now());vel=v>FLING_MAX?FLING_MAX:v<-FLING_MAX?-FLING_MAX:v;
    setDir();
  }else if(e.type==="pointerup"){
    var hit=document.elementFromPoint(e.clientX,e.clientY),card=hit&&hit.closest?hit.closest(".c"):null;
    if(tapSymbol&&card&&card.dataset.symbol===tapSymbol)window.parent.postMessage({type:"VEGAS_CARD_SELECT",symbol:tapSymbol},location.origin);
    var t=performance.now();
    if(t-lastTap<320){paused=!paused;lastTap=0}else lastTap=t;
  }
  tapSymbol=null;
  wake();
}
ring.addEventListener("pointerup",end);
ring.addEventListener("pointercancel",end);
ring.addEventListener("lostpointercapture",end);
ring.addEventListener("wheel",function(e){
  e.preventDefault();
  var d=Math.abs(e.deltaX)>Math.abs(e.deltaY)?e.deltaX:e.deltaY;
  if(e.deltaMode===1)d*=16;else if(e.deltaMode===2)d*=Wd;
  vel-=d*.003;vel=vel>FLING_MAX?FLING_MAX:vel<-FLING_MAX?-FLING_MAX:vel;
  setDir();wake();
},{passive:false});

/* 系统事件（变量先声明，修复 intersectionObserver 被重置为 null 的 bug） */
var lr=0,intersectionObserver=null,resizeObserver=null,orientationRaf=0;
function relayout(){lr=0;layout();wake()}
function refreshAfterOrientation(){
  if(orientationRaf)cancelAnimationFrame(orientationRaf);
  orientationRaf=requestAnimationFrame(function(){
    orientationRaf=requestAnimationFrame(function(){
      orientationRaf=0;layout(true);wake();
    });
  });
}
document.addEventListener("visibilitychange",function(){if(document.hidden)stop();else wake()});
window.addEventListener("pagehide",function(){stop();if(intersectionObserver)intersectionObserver.disconnect();if(resizeObserver)resizeObserver.disconnect()});
window.addEventListener("pageshow",function(){if(intersectionObserver)intersectionObserver.observe(ring);if(resizeObserver)resizeObserver.observe(vp);wake()});
if("IntersectionObserver" in window){intersectionObserver=new IntersectionObserver(function(en){vis=en[0].isIntersecting;if(vis)wake()});intersectionObserver.observe(ring)}
/* 布局只保留 ResizeObserver + 一次旋转修正，去掉重复的 resize 监听 */
window.addEventListener("orientationchange",refreshAfterOrientation);
if("ResizeObserver" in window){resizeObserver=new ResizeObserver(function(){if(!lr)lr=requestAnimationFrame(relayout)});resizeObserver.observe(vp)}
else window.addEventListener("resize",function(){if(!lr)lr=requestAnimationFrame(relayout)});

/* 随机轮播顺序 */
window.setCardOrder=function(symbols){
  if(!Array.isArray(symbols)||symbols.length!==N)return false;
  var next=new Uint8Array(N),seen=new Uint8Array(N);
  for(var slot=0;slot<N;slot++){
    var index=-1;
    for(var j=0;j<N;j++){if(SYMS[j][0]===symbols[slot]){index=j;break}}
    if(index<0||seen[index])return false;
    next[slot]=index;seen[index]=1;
  }
  order=next;
  render();
  wake();
  return true;
};

/* 行情接口：只写缓存，文字由主循环节流刷新 */
window.updateQuotes=function(l){
  for(var k=0;k<l.length;k++){var q=l[k],i=q[0];if(i>=0&&i<N&&Number.isFinite(q[1])&&q[1]>0){price[i]=q[1];if(Number.isFinite(q[2])&&q[2]>0)open[i]=q[2];dirty[i]=1;needFlush=true}}
  wake();
};

layout();wake();
})();