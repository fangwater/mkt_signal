'use strict';

const $ = id => document.getElementById(id);
const venues = ['Gate','Bitget','Binance'];
const fixed = (v,d=2) => Number.isFinite(v) ? v.toLocaleString('en-US',{
  minimumFractionDigits:d,maximumFractionDigits:d
}) : '—';
const simple = v => Number.isFinite(v) ? String(v) : '—';
const asTime = (ts,full=false) => {
  if (!Number.isFinite(ts) || ts<=0 || ts>8.64e15) return '—';
  const iso = new Date(ts).toISOString();
  return full ? iso.slice(5,23).replace('T',' ') : iso.slice(11,19);
};
const put = (el,text,cls) => {
  if (el.textContent!==text) el.textContent=text;
  if (cls!==undefined && el.className!==cls) el.className=cls;
};
const tint = n => n>0?'positive':n<0?'negative':'';
let shown=null, latest=null, paused=false, statusFilter='all', period=5;
let samples=[], pointer=null, lastRows='';
const cards = new Map();
for (const venue of venues) {
  const card=$('venue').content.firstElementChild.cloneNode(true);
  card.dataset.venue=venue;
  put(card.querySelector('h3'),venue);
  put(card.querySelector('.role'),venue==='Binance'?'RX · 对冲':'Maker · 首腿');
  cards.set(venue,card);
  $('accounts').append(card);
}

function accountCard(a,ts,total) {
  const card=cards.get(a.venue);
  const age=card.querySelector('.age'), live=Number.isFinite(a.equity);
  const sec=a.ts>0?Math.floor((ts-a.ts)/1000):null;
  age.dataset.status=live?'on':'off';
  put(age,live?sec+' 秒前':sec>60?'权益过期':'等待权益');
  put(card.querySelector('.venue-equity strong'),fixed(a.equity));
  const ratio=live && total>0 ? a.equity/total : null;
  put(card.querySelector('.venue-equity small'),ratio===null?'占比 —':'占比 '+fixed(ratio*100,1)+'%');
  card.querySelector('progress').value=ratio??0;
  const [avail,mm,cover]=card.querySelectorAll('dd');
  put(avail,fixed(a.available),a.available<0?'negative':'');
  put(mm,fixed(a.mm));
  const valid=a.mm>0 && Number.isFinite(a.cover);
  put(cover,valid?fixed(a.cover)+'×':'—',valid && a.cover<=1?'negative':'');
  const line = !live?'权益不可用':a.gate_query?'Gate UA · 查询':a.rx_equity?'RX · 财务权益':a.venue==='Gate'?'Gate UA · 推送':a.venue==='Bitget'?'Bitget UTA · 推送':'RX · 风险快照';
  put(card.querySelector('.source span'),line);
  put(card.querySelector('time'),a.ts?asTime(a.ts)+' UTC':'—');
}

function overview(s) {
  const list=s?.accounts??venues.map(venue=>({venue}));
  const current=list.filter(a=>Number.isFinite(a.equity));
  const full=!!s && s.status==='ok' && current.length===3 && Number.isFinite(s.nav);
  put($('coverage'),s?current.length+' / 3':'—');
  put($('quality'),s?'权益更新 · 60 秒内有效':'等待账户快照');
  put($('clock'),s?asTime(s.ts)+' UTC':'—');
  put($('nav'),full?s.nav.toFixed(6):'—');
  put($('equity'),full?fixed(s.equity):'—');
  put($('reference'),fixed(s?.reference));
  const change=full?(s.nav-1)*100:null;
  put($('change'),full?(change>0?'+':'')+fixed(change,3)+'%':'—',tint(change));
  const warnings=[];
  if (s) {
    if (paused) warnings.push('画面已暂停，数值停留在 '+asTime(s.ts)+' UTC');
    const missing=list.filter(a=>!Number.isFinite(a.equity)).map(a=>a.venue);
    if (missing.length) warnings.push(missing.join('、')+' 权益缺失或已过期，暂停汇总');
    const rx=list.find(a=>a.venue==='Binance');
    if (rx.rx_recovery===false) warnings.push('Binance RX 风控恢复数据未就绪，权益仅供查看');
    else if (rx.rx_recovery==null) warnings.push('Binance RX 风控恢复状态未知');
    for (const a of current) {
      if (a.available<0) warnings.push(a.venue+' 可用保证金为负');
      if (a.mm>0 && Number.isFinite(a.cover) && a.cover<=1) warnings.push(a.venue+' 保证金覆盖倍数 ≤ 1');
    }
  }
  const note=$('warning');
  note.hidden=!warnings.length;
  put(note,warnings.join('。'));
  for (const a of list) accountCard(a,s?.ts,full?s.equity:null);
  const omitted=list.reduce((sum,a)=>sum+(a.omitted||0),0);
  put($('footnote'),'持仓和委托仅展示账户流内的近期更新，未做全量对账。'+(omitted?' 窗口外另有 '+omitted+' 条记录。':''));
}

// 表格只在记录或筛选条件变化时重绘。ID 始终保持字符串，交易所文本只写 textContent。
function records(id,rows,empty) {
  const body=$(id), frag=document.createDocumentFragment();
  for (const fields of rows) {
    const row=document.createElement('tr');
    for (const [i,field] of fields.entries()) {
      const cell=row.insertCell();
      cell.dataset.field=body.parentElement.tHead.rows[0].cells[i].textContent;
      if (Array.isArray(field)) put(cell,...field);
      else put(cell,field);
    }
    frag.append(row);
  }
  if (!rows.length) {
    const row=document.createElement('tr'), cell=row.insertCell();
    cell.colSpan=body.parentElement.tHead.rows[0].cells.length;
    put(cell,empty,'blank');
    frag.append(row);
  }
  body.replaceChildren(frag);
}
function activity() {
  const q=$('filter-input').value.trim().toUpperCase();
  const venue=$('venue-filter').value, hide=$('hide-zero').checked;
  const keep=r=>(!venue||venue===r.venue) && (!q||r.symbol.toUpperCase().includes(q)||r.id?.includes(q));
  const orders=(shown?.orders??[]).filter(o=>keep(o) &&
    (statusFilter==='working'?!o.terminal:statusFilter==='filled'?o.filled>0:statusFilter==='done'?o.terminal:true));
  const pos=(shown?.positions??[]).filter(p=>keep(p) && (!hide||p.amount!==0))
    .sort((a,b)=>b.ts-a.ts);
  const signature=JSON.stringify([!!shown,hide,q,venue,statusFilter,pos,orders]);
  if (signature===lastRows) return;
  lastRows=signature;
  put($('pc'),shown?String(pos.length):'—');
  put($('oc'),shown?String(orders.length):'—');
  records('positions',pos.map(p=>{
    const dir=p.amount===0?0:(p.side==='S'||p.side==='s')?-1:(p.side==='L')?1:Math.sign(p.amount);
    return [p.venue,p.symbol,[dir>0?'多':dir<0?'空':'已平',tint(dir)],simple(p.amount),asTime(p.ts,true),asTime(p.received_ms,true)];
  }),!shown?'等待账户快照':q||venue?'无匹配的持仓记录':hide?'当前窗口未见非零持仓':'当前窗口未收到持仓更新');
  records('orders',orders.map(o=>[
    o.venue,o.symbol,[o.side==='BUY'?'买':o.side==='SELL'?'卖':o.side,o.side==='BUY'?'positive':o.side==='SELL'?'negative':''],
    o.price>0?simple(o.price):'—',simple(o.filled)+' / '+simple(o.quantity),
    [o.status,o.status==='FILLED'?'positive':o.status==='REJECTED'?'negative':!o.terminal?'caution':''],
    asTime(o.ts,true),[o.id,'order-id']
  ]),!shown?'等待账户快照':q||venue||statusFilter!=='all'?'无匹配的委托回报':'当前窗口未收到委托回报');
}

// 只在浏览器内存中保留最近一小时。缺数断线，绝不对缺口插值或填零。
function remember(s) {
  if (latest && (latest.reference!==s.reference || s.ts<latest.ts)) samples=[];
  if (s.ts!==samples.at(-1)?.ts) samples.push({ts:s.ts,nav:s.status==='ok'?s.nav:null});
  while (samples.length && (samples[0].ts<s.ts-3600000 || samples.length>3601)) samples.shift();
}
function drawCurve() {
  const canvas=$('curve'), {width:w,height:h}=canvas.getBoundingClientRect();
  if (w<110 || h<20) return;
  const dpr=Math.min(3,window.devicePixelRatio||1);
  if (canvas.width!==Math.round(w*dpr) || canvas.height!==Math.round(h*dpr)) {
    canvas.width=Math.round(w*dpr); canvas.height=Math.round(h*dpr);
  }
  const ctx=canvas.getContext('2d');
  ctx.setTransform(dpr,0,0,dpr,0,0);
  ctx.clearRect(0,0,w,h);
  const end=shown?.ts??0;
  const batch=samples.filter(p=>p.ts>=end-period*60000 && p.ts<=end);
  const good=batch.filter(p=>Number.isFinite(p.nav));
  const ready=good.length>=2;
  $('plot-empty').hidden=ready;
  put($('plot-empty'),good.length?'正在收集净值样本':'等待三所权益');
  put($('rangeInfo'),'本次连接');
  if (!ready) return;
  const first=batch[0].ts;
  const values=good.map(p=>p.nav), lo=Math.min(...values),hi=Math.max(...values);
  const padding=Math.max((hi-lo)*.15,.000001);
  const top=hi+padding, bottom=lo-padding;
  const left=3,right=w-70,base=h-21;
  const x=t=>left+(right-left)*(t-first)/Math.max(1,end-first);
  const y=n=>8+(base-8)*(top-n)/(top-bottom);
  ctx.font='11px "Segoe UI",Arial,sans-serif';
  ctx.fillStyle='#96a1ae'; ctx.strokeStyle='#303b47'; ctx.lineWidth=1;
  ctx.textAlign='right'; ctx.textBaseline='middle'; ctx.setLineDash([3,4]);
  for(const n of [top,(top+bottom)/2,bottom]) {
    const py=y(n);
    ctx.beginPath();ctx.moveTo(left,py);ctx.lineTo(right,py);ctx.stroke();
    ctx.fillText(n.toFixed(6),w-1,py);
  }
  ctx.setLineDash([]);
  const ticks=Math.min(Math.max(1,Math.floor((right-left)/120)),Math.floor((end-first)/1000)||1);
  for (let i=0;i<=ticks;i++) {
    const t=first+(end-first)*i/ticks;
    ctx.textAlign=i===0?'left':i===ticks?'right':'center';
    ctx.fillText(asTime(t),x(t),h-6);
  }
  const fill=ctx.createLinearGradient(0,0,0,base);
  fill.addColorStop(0,'rgba(88,166,255,.28)'); fill.addColorStop(1,'rgba(88,166,255,.015)');
  const dot=(p,r)=>{
    ctx.beginPath();ctx.arc(x(p.ts),y(p.nav),r,0,Math.PI*2);ctx.fillStyle='#79c0ff';ctx.fill();
  };
  for (let i=0;i<batch.length;) {
    if (!Number.isFinite(batch[i].nav)) { i++; continue; }
    const a=batch[i];
    ctx.beginPath();ctx.moveTo(x(a.ts),y(a.nav));
    while (++i<batch.length && Number.isFinite(batch[i].nav) && batch[i].ts-batch[i-1].ts<3500) {
      ctx.lineTo(x(batch[i].ts),y(batch[i].nav));
    }
    const b=batch[i-1];
    if (a===b) { dot(a,2);continue; }
    ctx.strokeStyle='#58a6ff'; ctx.lineWidth=1.8; ctx.lineJoin='round'; ctx.stroke();
    ctx.lineTo(x(b.ts),base);ctx.lineTo(x(a.ts),base);ctx.closePath();ctx.fillStyle=fill;ctx.fill();
    dot(b,2.8);
  }
  if (pointer!=null && pointer<=right) {
    const p=batch.reduce((a,b)=>Math.abs(x(a.ts)-pointer)<Math.abs(x(b.ts)-pointer)?a:b);
    const ok=Number.isFinite(p.nav)&&Math.abs(x(p.ts)-pointer)<Math.max(6,1700*(right-left)/(end-first));
    if(ok){
      ctx.strokeStyle='#96a1ae'; ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(x(p.ts),3);ctx.lineTo(x(p.ts),base);ctx.stroke();
      dot(p,4);put($('rangeInfo'),asTime(p.ts)+' · '+p.nav.toFixed(6));
    } else put($('rangeInfo'),'此处缺少样本');
  }
}

function connection(status,text) {
  $('feed').dataset.status=status;put($('feed'),text);
}
function display(s) {
  shown=s; overview(s); activity(); drawCurve();
}
function reset(message) {
  latest=null;paused=false;samples=[];pointer=null;
  $('pause').disabled=true;
  $('pause').setAttribute('aria-pressed','false');
  put($('pause'),'暂停刷新');
  connection('off',message);
  display(null);
}
function receive(s) {
  if (s?.schema!=='fair_cross' || s.mode!=='observe' || s.trading!==false || s.reconciled!==false ||
      !['ok','partial'].includes(s.status) || !Number.isFinite(s.ts) || s.accounts?.length!==3 ||
      !venues.every(v=>s.accounts.some(a=>a.venue===v)) || !Array.isArray(s.positions) || !Array.isArray(s.orders)) {
    reset('数据不可用');return;
  }
  // 服务端核验源时钟。收到新的缺数帧即取消暂停，不能让已失效的数字继续挂在屏上。
  if (paused && (s.status!=='ok' || s.reference!==shown.reference || s.ts-shown.ts>60000 ||
        s.accounts.some(a=>a.rx_recovery===false && shown.accounts.find(x=>x.venue===a.venue)?.rx_recovery!==false))) {
    setPause(false);
  }
  remember(s);latest=s;
  $('pause').disabled=s.status!=='ok';
  if (!paused) {
    display(s);
    connection(s.status==='ok'?'on':'warn',s.status==='ok'?'WS 已连接':'权益未齐');
  }
}
function setPause(value) {
  paused=value;
  $('pause').setAttribute('aria-pressed',String(paused));
  put($('pause'),paused?'继续刷新':'暂停刷新');
  if (latest) display(paused?shown:latest);
  connection(paused?'warn':'on',paused?'已暂停':'WS 已连接');
}
for (const el of ['venue-filter','hide-zero','filter-input']) $(el).addEventListener('input',activity);
$('pause').onclick=()=>setPause(!paused);
for (const buttons of [$('period'),$('order-filter')]) {
  buttons.onclick=e=>{
    const button=e.target.closest('button');
    if (!button) return;
    for (const child of buttons.children) child.setAttribute('aria-pressed',String(child===button));
    if (buttons.id==='period') {period=Number(button.dataset.value);drawCurve();}
    else {statusFilter=button.dataset.value;activity();}
  };
}
$('curve').onpointermove=e=>{pointer=e.offsetX;drawCurve();};
$('curve').onpointerleave=()=>{pointer=null;drawCurve();};
new ResizeObserver(drawCurve).observe($('curve'));
let socket, retry, watchdog;
function connect() {
  clearTimeout(retry);clearTimeout(watchdog);
  if (socket) {socket.onclose=null;socket.onmessage=null;socket.close();}
  reset('连接中');
  connection('warn','连接中');
  const url=new URL('./ws/fair-cross',location.href);
  url.protocol=location.protocol==='https:'?'wss:':'ws:';
  const ws=new WebSocket(url);
  socket=ws;
  const expire=()=>{reset('连接超时');ws.onmessage=null;ws.close();};
  watchdog=setTimeout(expire,4000);
  ws.onmessage=event=>{
    clearTimeout(watchdog);
    watchdog=setTimeout(expire,3500);
    try {receive(JSON.parse(event.data));} catch {reset('数据异常');}
  };
  ws.onclose=async()=>{
    clearTimeout(watchdog);
    reset('连接中断');
    if (location.pathname.startsWith('/cross/fair_cross/')) {
      try {
        const res=await fetch('./healthz',{cache:'no-store',signal:AbortSignal.timeout(3000)});
        if (socket!==ws) return;
        if (res.status===401) {location.reload();return;}
      } catch {}
    }
    if (socket===ws) retry=setTimeout(connect,1500);
  };
}
$('connect').onclick=connect;
connect();
