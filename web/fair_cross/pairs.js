"use strict";
const $ = id => document.getElementById(id);
const V = ["Bitget","Gate","Binance RX"];
const colors = ["#66c5ff","#a69bff","#f5c46d","#57e4c1","#ff929b"];
const states = {natural:"自然四腿",protected:"含风险对冲的四腿",emergency:"配平后强退",operator_exit:"停机后人工减仓",unpaired:"未完整配平",open:"持有中"};
const triggers={pair_edge:"配对边际",adverse_fair:"定价逆向",giveback:"回吐保护",account_window:"账户核验临近失效",passive:"被动配对",no_book:"缺有效盘口",no_fair:"定价失效",stopped:"停止交易",portfolio_risk:"组合风险",residual_budget:"尾量超限",no_executable_ioc:"没有可执行 IOC"};
const legs = {build:"卫星建仓",hedge_open:"RX 配对",unwind:"卫星反向",hedge_close:"RX 减仓",emergency_reduce:"紧急减仓"};
const action = {place:"报单",amend:"改价",cancel:"撤单"};
const venueTime = new Intl.DateTimeFormat("zh-CN",{timeZone:"Asia/Shanghai",hour12:false,hour:"2-digit",minute:"2-digit",second:"2-digit",fractionalSecondDigits:3});
const time = us => venueTime.format(new Date(Math.floor(us/1000)));
const fmt = (v,d=5) => v==null?"—":Number(v).toLocaleString("en-US",{maximumFractionDigits:d,useGrouping:false});
const text = (tag,str,cls) => {
  const el=document.createElement(tag);
  el.textContent=str;
  if(cls) el.className=cls;
  return el;
};
const colour = x=>Number(x)>0?"pos":Number(x)<0?"neg":"";
function choose(id, value, name){
  const o=text("option",name);o.value=value;$(id).append(o);
}
function link(label,fn){
  const el=text("button",label);
  el.addEventListener("click",fn);
  return el;
}
function table(id,head,body,empty){
  const box=$(id);
  box.replaceChildren();
  if(!body.length){box.append(text("p",empty));return}
  const t=document.createElement("table");
  const tr=t.createTHead().insertRow();
  head.forEach(k=>tr.append(text("th",k)));
  const b=t.createTBody();
  body.forEach(row=>{
    const tr=b.insertRow();
    row.forEach(k=>tr.insertCell().append(k instanceof Node?k:document.createTextNode(k)));
  });
  box.append(t);
}
let ledger, selection, eventMode=false;
function details(){
  const s=ledger.signals.find(r=>String(r.decision)===$("decision").value);
  $("terms").replaceChildren();
  $("why").replaceChildren();
  if(!s){$("why").textContent="该范围没有委托决策。";return}
  const reason=s.reasons.map(r=>(r==="risk_stop"&&s.risk_detail)||ledger.reasons[r]||r).join(" · ");
  const title=[time(s.time_us),V[s.venue],s.symbol,s.side>0?"买":"卖",legs[s.leg],action[s.action],s.reduce?"ReduceOnly":"",s.delivered?"":"发送未确认"].filter(Boolean);
  $("why").append(text("strong",title.join("  ·  ")),text("div",reason+(s.trigger?"  /  "+(triggers[s.trigger]||s.trigger)+" ("+s.trigger+")":"")));
  const line=(a)=>$("why").append(text("p",a.join("    ·    ")));
  line(["FairPrice "+fmt(s.fair,8),"委托价 "+fmt(s.requested_price,8),"本所 "+fmt(s.local_bp,3)+" bp","配对 "+fmt(s.hedge_bp,3)+" bp","门槛 "+fmt(s.required_bp,3)+" bp","Basis "+fmt(s.basis_bp,3)+" bp"]);
  line(["库存 "+s.occupied+" / "+s.capacity+" 格","使用率 "+fmt(s.utilization*100,2)+"%","预测资金成本 "+fmt(s.funding_cost_bp,3)+" bp","信号上限 "+s.signal_cap+" 格","挂单余量 "+fmt(s.remaining,0)+" 格","初报 #"+s.opened_by]);
  if(s.pair_edge_bp!=null)line(["RX 主动配对相对优势 "+fmt(s.pair_edge_bp,4)+" bp","已扣分所定价差与费用"]);
  if(!s.terms_bp){$("terms").append(text("p","本次无有效因子快照。"));return}
  s.terms_bp.map((v,i)=>[ledger.factors[i],v]).sort((a,b)=>Math.abs(b[1])-Math.abs(a[1])).forEach(([name,v])=>{
    const e=text("div","");e.append(text("span",name),text("span",fmt(v,5),colour(v)));$("terms").append(e);
  });
}
function summary(){
  selection=ledger.cycles.filter(c=>$("cycle").value==="all"||String(c.number)===$("cycle").value);
  const n=status=>selection.filter(c=>c.status===status).length;
  const total=selection.length&&selection.every(c=>c.net!=null)?selection.reduce((a,c)=>a+Number(c.net),0):null;
  const groups=selection.filter(c=>c.paired).length;
  const kpis=$("kpis");kpis.replaceChildren();
  for(const [label,value,shade] of [
    ["建对 / 自然四腿 / 风险四腿",groups+" / "+n("natural")+" / "+n("protected")],
    ["强退 / 人工 / 未配平退出",n("emergency")+" / "+n("operator_exit")+" / "+n("unpaired")],
    ["实际净额 · U",fmt(total,8),colour(total)],
    ["峰值配对 · U",fmt(Math.max(0,...selection.map(c=>c.peak_pair)),3)],
    ["峰值净敞口 · U",fmt(Math.max(0,...selection.map(c=>c.peak_net)),3)]
  ]){
    const item=text("div","");item.append(text("small",label),text("strong",value,shade));kpis.append(item);
  }
  const all=$("cycle").value==="all";
  const owned=new Set(selection.flatMap(c=>c.fills.map(f=>f.opened_by)));
  const actions=ledger.signals.filter(s=>all||owned.has(s.opened_by));
  $("activity").textContent=V.map((v,i)=>{
    const n=a=>actions.filter(s=>s.venue===i&&s.action===a).length;
    return v+"  报 "+n("place")+"  /  改 "+n("amend")+"  /  撤 "+n("cancel");
  }).join("　　");
  const counts=new Map();
  for(const s of actions.filter(s=>s.action==="cancel")){
    const label=s.risk_detail||ledger.reasons[s.primary]||s.primary;
    if(!counts.has(label))counts.set(label,[]);
    counts.get(label).push(s.decision);
  }
  $("causes").replaceChildren();
  for(const [label,group] of [...counts].sort((a,b)=>b[1].length-a[1].length)){
    const btn=link(label+"  × "+group.length,()=>{
      const current=group.indexOf(Number($("decision").value));
      $("decision").value=group[(current+1)%group.length];details();
      $("decision").scrollIntoView({block:"center"});
    });
    btn.title="定位到一条撤单决策，再次点击切换同类样本";
    $("causes").append(btn);
  }
  const risks=[];
  if(!ledger.complete)risks.push("窗口提前结束，已核对的成交保留在下表。");
  if(!ledger.flat_verified)risks.push("三所空仓状态待核对。");
  if(ledger.settled_us)risks.push("策略结束时仍有库存，人工 ReduceOnly 于 "+time(ledger.settled_us)+" 完成，独立复核三所已清。");
  if(ledger.cash_verified===false)risks.push("余额变化扣除成交现金流后"+ledger.cash_gap.map((v,i)=>" "+V[i]+" "+fmt(v,10)+" U").join("，")+"。");
  if(selection.some(c=>c.status==="open"))risks.push("存在未平仓位。");
  if(selection.some(c=>c.funding==null))risks.push("跨结算的资金费待核。");
  if(selection.some(c=>Number(c.pending_rx_rebate)>0))risks.push("RX 返佣为交易所报告值，入账待核。");
  if(selection.some(c=>c.fills.some(f=>!f.liquidity)))risks.push("部分成交的 Maker / Taker 身份待核。");
  $("alert").textContent=risks.join(" ");
  table("pnl",["周期","标的","结果","RX 主动配对原因","建对价差","反向价差","其他","返佣","扣费","资金费","净额","首腿 bp"],
    selection.map(c=>[link("#"+c.number,()=>{$("cycle").value=c.number;summary()}),c.symbol,states[c.status],
      c.rx_ioc.map(k=>triggers[k]||k).join("、")||"—",
      ...[c.entry_spread,c.exit_spread,c.other,c.rebate,c.fee,c.funding].map(v=>fmt(v,8)),text("b",fmt(c.net,8),colour(c.net)),fmt(c.bp,3)]),"没有成交周期，空仓不代表完成了配对。");
  const ids=owned;
  const fills=selection.flatMap(c=>c.fills.map(f=>({...f,number:c.number}))).sort((a,b)=>a.time_ms-b.time_ms);
  table("fills",["决策","交易所时间","标的","场所","动作","方向","成交角色","数量","成交价","返佣","扣费"],fills.map(f=>[
    f.opened_by==null?"人工减仓":link("#"+f.opened_by,()=>{$("decision").value=f.opened_by;details();$("decision").scrollIntoView({block:"center"})}),
    time(f.time_ms*1000),f.symbol,V[f.venue],legs[f.leg],f.side>0?"买":"卖",f.liquidity||"待核",
    fmt(f.qty,8),fmt(f.price,8),fmt(f.rebate,8),fmt(f.charge,8)]),"没有交易所成交。");
  const s=actions;
  $("decision").replaceChildren();
  s.forEach(r=>choose("decision",r.decision,"#"+r.decision+"  "+V[r.venue]+"  "+r.symbol+"  "+action[r.action]+(ids.has(r.opened_by)?"  · 有成交":"")));
  if(fills.length)$("decision").value=fills[0].opened_by;
  details();chart();
}
function chart(){
  const box=$("chart");
  box.replaceChildren();$("legend").replaceChildren();$("cursor").replaceChildren();
  const points=selection.flatMap(c=>c.curve.map(p=>({...p,name:c.symbol,cycle:c.number,values:p.inventory.concat([p.paired,p.net])})));
  if(!points.length){box.append(text("p","暂无已确认成交，无法重建库存变化。"));return}
  const labels=V.concat(["已配平","净敞口"]);
  labels.forEach((name,i)=>{
    const a=text("span","●  "+name);
    a.style.color=colors[i];$("legend").append(a);
  });
  const width=Math.max(246,box.clientWidth), height=285,left=46,right=14,top=15,bottom=37;
  const plotW=width-left-right,plotH=height-bottom-top;
  const peak=Math.max(0.01,...points.flatMap(p=>p.values.map(Math.abs)));
  const cap=Math.ceil(peak/5)*5;
  const begin=points[0].at,end=points.at(-1).at,span=Math.max(1,end-begin);
  const x=(p,i)=>left+plotW*(.03+.94*(eventMode?i/Math.max(1,points.length-1):(p.at-begin)/span));
  const y=v=>top+plotH*(1-v/cap)*.5;
  function node(tag,attrs,parent){
    const a=document.createElementNS("http://www.w3.org/2000/svg",tag);
    for(const [k,v] of Object.entries(attrs))a.setAttribute(k,v);
    parent.append(a);
    return a;
  }
  const svg=node("svg",{height,viewBox:[0,0,width,height].join(" "),role:"img","aria-label":"成交顺序下的已配平量、未配平敞口和分所仓位",tabindex:0},box);
  for(const v of [-cap,-.5*cap,0,.5*cap,cap]){
    node("line",{x1:left,x2:width-right,y1:y(v),y2:y(v),stroke:v?"#283e51":"#64768b"},svg);
    node("text",{x:left-9,y:y(v)+4,"text-anchor":"end",fill:"#9bb1c8","font-size":11},svg).textContent=fmt(v,1);
  }
  const ticks=Math.max(1,Math.min(6,Math.floor(plotW/122),eventMode?points.length-1:6));
  for(let j=0;j<=ticks;j++){
    const index=Math.round(j/ticks*(points.length-1));
    const p=points[index];
    const t=eventMode?x(p,index):left+plotW*(.03+.94*j/ticks);
    node("text",{x:t,y:height-12,fill:"#9bb1c8","font-size":11,"text-anchor":!j?"start":j===ticks?"end":"middle"},svg).textContent=eventMode?(p.seq==null?"人工":"#"+p.seq):time(begin+j*span/ticks);
  }
  // 重合的净量、单腿、配对量用断续线和线宽区分。
  for(const j of [0,1,2,3,4]){
    if(j<3&&!points.some(p=>p.values[j]))continue;
    const d=["M",left,y(0)];
    points.forEach((p,i)=>d.push("H",x(p,i),"V",y(p.values[j])));
    d.push("H",width-right);
    node("path",{d:d.join(" "),stroke:colors[j],fill:"none","stroke-width":j<3?3:2,"stroke-dasharray":j===4?"3 3":j===3?"8 4":"none"},svg);
  }
  const line=node("line",{y1:top,y2:height-bottom,stroke:"#c3d6e7","stroke-opacity":.65,"stroke-dasharray":"3 3"},svg);
  let index=0;
  const show=i=>{
    index=i;
    const p=points[i];const px=x(p,i);
    line.setAttribute("x1",px);line.setAttribute("x2",px);
    $("cursor").textContent=[time(p.at),(p.seq==null?"人工减仓":"#"+p.seq)+" "+p.name,...labels.map((v,j)=>v+" "+fmt(p.values[j],4))].join("  ·  ");
  };
  svg.addEventListener("pointermove",e=>{
    const q=e.clientX-svg.getBoundingClientRect().left;
    let i=0;while(i+1<points.length&&x(points[i+1],i+1)<=q)i++;
    show(i);
  });
  svg.addEventListener("keydown",e=>{
    if(["ArrowLeft","ArrowRight"].includes(e.key)){e.preventDefault();show(Math.max(0,Math.min(points.length-1,index+(e.key==="ArrowLeft"?-1:1))))}
  });
  const maxNet=Math.max(...points.map(p=>Math.abs(p.net)));
  show(points.findIndex(p=>Math.abs(p.net)===maxNet));
}
async function init(){
  const response=await fetch("./pairs.json",{cache:"no-store"});
  if(!response.ok)throw new Error("no data");
  ledger=await response.json();
  if(ledger.schema!=="fair_cross_pairs")throw new Error("wrong file");
  const intervals=[ledger,...(ledger.history||[])];
  intervals.forEach((w,i)=>choose("interval",i,new Date(w.start_us/1000).toLocaleDateString("zh-CN",{timeZone:"Asia/Shanghai"})+"  "+time(w.start_us)+" · "+w.cycles.length+" 组"));
  function openWindow(){
  ledger=intervals[Number($("interval").value)];
  $("cycle").replaceChildren();
  choose("cycle","all","全部周期");
  const date=new Date(ledger.start_us/1000).toLocaleDateString("zh-CN",{timeZone:"Asia/Shanghai"});
  $("period").textContent=date+"   "+time(ledger.start_us)+" – "+time(ledger.end_us)+"   ·   北京时间   ·   封口快照";
  $("proof").textContent=ledger.flat_verified?"已核验三所空仓"+(ledger.cash_verified?" · 现金已核对":""):"尚未核验空仓";
  $("proof").className=ledger.flat_verified?"ok":"";
  ledger.cycles.forEach(c=>choose("cycle",c.number,"#"+c.number+"  "+c.symbol+"  "+states[c.status]));
  summary();
  }
  $("interval").onchange=openWindow;
  $("cycle").onchange=summary;$("decision").onchange=details;
  ["real","event"].forEach(id=>$(id).onclick=()=>{
    eventMode=id==="event";
    $("real").setAttribute("aria-pressed",String(!eventMode));
    $("event").setAttribute("aria-pressed",String(eventMode));
    chart();
  });
  window.addEventListener("resize",chart);
  openWindow();
}
init().catch(()=>{$("proof").textContent="未加载";$("alert").textContent="尚无可用的封口账本，或当前会话已失效。"});
