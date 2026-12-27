'use strict';
const el = id => document.getElementById(id);
const fmt = (x,n=4) => x == null ? '—' : Number(x).toFixed(n);
const pct = x => x == null ? '—' : fmt(100*x,2)+'%';
const tone = (id, text, kind) => {
  el(id).textContent=text;
  el(id).className='pill '+kind;
};
const stages=['限开','冻结','扣款','入账','复核'];
const names={Gate:'Unified Account',Bitget:'UTA',Binance:'RX Portfolio Margin'};
const nativeNames={Gate:'R / 100',Bitget:'UTA',Binance:'uniMMR'};
const risks={NORMAL:'正常',RATIO_LOCK:'限开 · 覆盖率复核',CAPACITY_LOCK:'限开 · 额度',DELEVERAGE:'需降杠杆',TAKEOVER:'已接管'};
const phases={RESERVED:'已冻结',DEBITED:'已扣未到',SETTLED:'已到账',UNKNOWN:'待核账',RELEASED:'冻结已解除'};
const reasons={starting:'等待快照',stale:'快照已过期',clock:'时间戳冲突',missing:'未找到快照',timeout:'读取超时',
  invalid:'输入不完整',account:'三所账户未核齐',conflict:'风险字段冲突',transfer:'划转状态冲突',
  disconnected:'数据流中断',oversize:'快照超出限制'};
const time = t => new Date(t).toISOString().slice(11,19);

function unavailable(code) {
  el('content').hidden=true;
  el('error').hidden=false;
  el('error').textContent=(reasons[code] || '快照不可用')+'  ·  净值和风控状态未知';
  el('clock').textContent='无有效快照';
}
function plot(points,step) {
  const demo=step!=null;
  const w=Math.max(250,el('chart').clientWidth), h=146, l=14, r=w-70;
  const values=points.filter(p=>p[1]!=null).map(p=>p[1]);
  if (!values.length) {el('chart').textContent='等待可核对净值';return;}
  const low=Math.min(...values), high=Math.max(...values);
  const pad=Math.max(0.00001,(high-low)*0.15);
  const first=points[0][0], last=points.at(-1)[0];
  const X=t=>l+(r-l)*(t-first)/Math.max(1,last-first);
  const Y=v=>12+94*(high+pad-v)/(high-low+2*pad);
  const svg=['<svg role="img" aria-label="净值曲线" viewBox="0 0 '+w+' '+h+'">'];
  for (const v of high===low ? [high] : [high,(high+low)/2,low]) {
    const y=Y(v);
    svg.push('<path class="gridline" d="M0 '+y+'H'+r+'"/><text x="'+(w-1)+'" y="'+(y+4)+'" text-anchor="end">'+fmt(v,5)+'</text>');
  }
  let d='',pen=false;
  points.forEach(([t,v],i)=>{
    const x=X(t);
    if(v==null){pen=false;return;}
    d+=(pen?'L':'M')+x+' '+Y(v)+' ';
    pen=true;
    if(demo || i===points.length-1 || points[i-1]?.[1]==null) {
      svg.push('<circle cx="'+x+'" cy="'+Y(v)+'" r="3"><title>'+fmt(v,6)+'</title></circle>');
    }
    if(demo) svg.push('<text x="'+x+'" y="135" text-anchor="middle">'+stages[i]+'</text>');
  });
  svg.push('<path class="curve" d="'+d+'"/>');
  if(!demo)svg.push('<text x="0" y="135">'+time(first)+'</text><text x="'+r+'" y="135" text-anchor="end">'+time(last)+'</text>');
  const [t,v]=points[step??points.length-1];
  if(v!=null)svg.push('<circle class="cursor" cx="'+X(t)+'" cy="'+Y(v)+'" r="5"/>');
  el('chart').innerHTML=svg.join('')+'</svg>';
}
function account(a) {
  const danger=a.halt?'停止 · 核账':risks[a.danger];
  const kind=a.halt||['DELEVERAGE','TAKEOVER'].includes(a.danger)?'bad':a.danger==='NORMAL'?'ok':'warn';
  const raw=a.native_ratio==null?'':'<small>'+nativeNames[a.name]+' '+fmt(a.native_ratio,2)+'×</small>';
  const val=(field,label,value,style='')=>'<div class="'+style+'" data-label="'+label+'"><b>'+value+'</b>'+field+'</div>';
  return '<div class="acct"><div><strong>'+a.name+'</strong><small>'+names[a.name]+'</small></div>'+
    val('','权益',fmt(a.equity))+val('','可用',fmt(a.free),a.free<=0?'red':'')+
    val(' / '+fmt(a.limit,2)+'×','压力杠杆',a.leverage==null?'∞':fmt(a.leverage,2)+'×',a.leverage==null||a.leverage>=a.limit?'amber':'')+
    val(' / '+fmt(a.threshold,2)+'×'+raw,'压力覆盖率',a.ratio==null?'无维持需求':fmt(a.ratio,2)+'×',a.ratio!=null&&a.ratio<=a.threshold?'amber':'')+
    '<div><span class="pill '+kind+'">'+danger+'</span></div></div>';
}
let current=null, lastUpdate=0;
function render(m) {
  lastUpdate=Date.now();
  tone('mode',m.demo?'合成回放 · 非实盘':'只读快照',m.demo?'warn':'');
  if(m.status!=='ok'){current=null;unavailable(m.status);return;}
  const s=m.snapshot, t=s.transfer, accounts=s.accounts;
  el('content').hidden=false;
  el('error').hidden=true;
  el('clock').textContent=m.demo?'场景 '+(m.step+1)+' / 5':time(s.ts)+' UTC · '+m.age+' ms';
  if(m.demo && current?.demo && current.step===m.step)return;
  current=m;
  const nav=m.nav, ratio=s.cap>0?s.gross/s.cap:null;
  el('range').textContent=m.demo?'五帧完整回放 · 圆点为当前帧':'最近 '+m.history.length+' 个采样点 · UTC';
  el('nav').textContent=fmt(nav,5);
  el('ret').textContent=nav==null?'待核账':(nav>1?'+':'')+pct(nav-1);
  el('ret').className=nav==null?'amber':nav<1?'red':nav>1?'green':'muted';
  el('navnote').textContent=nav==null?'在途资产未确权':t?.phase==='DEBITED'?'含确权在途净额':'内部划转仅计费用';
  plot(m.history,m.step);
  const stop=accounts.some(a=>a.halt), local=accounts.filter(a=>a.danger!=='NORMAL');
  const pressure=accounts.filter(a=>a.ratio!=null&&a.ratio<=a.threshold);
  const blocked=s.lock||local.length;
  tone('state',stop?'停用核查':s.forced?'紧急降杠杆':s.lock?'联合限开':local.length?'局部限开':'未触发限制',
       stop||s.forced?'bad':blocked?'warn':'ok');
  let why='三所均已通过风控复核。';
  if(stop||s.forced)why=local.map(a=>a.name+' '+(a.halt?'停用核查':risks[a.danger])).join(' · ');
  else if(s.gross>=s.cap)why='组合 Gross 触及上限。';
  else if(pressure.length)why=pressure.map(a=>a.name+' 覆盖率 '+fmt(a.ratio,2)+'× ≤ '+fmt(a.threshold,2)+'×').join(' · ');
  else if(s.lock)why=t?.phase==='SETTLED'?'资金已到账，等待风控复核。':'等待本轮划转或覆盖率复核。';
  else if(local.length)why=local.map(a=>a.name+' 额度受限').join(' · ');
  el('why').textContent=why;
  el('usage').textContent=pct(ratio);
  el('bar').style.width=Math.min(100,(ratio??1)*100)+'%';
  el('bar').style.background=s.gross>=s.cap?'var(--red)':'var(--mint)';
  el('gross').textContent='已用 '+fmt(s.gross);
  el('cap').textContent='上限 '+fmt(s.cap);
  el('net').textContent=fmt(s.residual);
  el('accounts').innerHTML='<div class="acct head"><span>场所</span><span>权益</span><span>可用</span><span>压力杠杆</span><span>压力覆盖率</span><span>本所状态</span></div>'+accounts.map(account).join('');
  tone('phase',t?phases[t.phase]:'无在途',t&&!['SETTLED','RELEASED'].includes(t.phase)?'warn':'');
  el('flow').textContent=t ? t.from+'   →   '+t.to+'     ·     '+(t.phase==='RESERVED'?'冻结 ':'划转 ')+fmt(t.debit)+
    (t.phase==='SETTLED'?'     ·     实收 '+fmt(t.credit)+'     ·     费用 '+fmt(t.debit-t.credit):
     t.phase==='DEBITED'?'     ·     确权应收 '+fmt(t.credit)+'     ·     到账前不释放额度':'') :
    'Gate 与 Bitget 之间暂无未结流水。';
}
function connect(){
  const ws=new WebSocket('ws://'+location.host+'/ws');
  ws.onmessage=e=>render(JSON.parse(e.data));
  ws.onclose=()=>{current=null; unavailable('disconnected');setTimeout(connect,1500);};
}
setInterval(()=>{if(current && Date.now()-lastUpdate>3500){current=null;unavailable('disconnected');}},500);
window.addEventListener('resize',()=>{if(current)plot(current.history,current.step);});
connect();
