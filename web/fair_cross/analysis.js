'use strict';
const $ = id=>document.getElementById(id);
const esc = x=>String(x??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=(v,n=4)=>v==null?'—':Number(v).toFixed(n);
const val=v=>v==null?'—':esc(v);
const color=v=>Number(v)>0?'green':Number(v)<0?'red':'';
const span=(s,c='')=>'<span class="'+c+'">'+esc(s)+'</span>';
const pair=(a,b,c='')=>'<div class="between item">'+span(a,'muted')+span(b,c)+'</div>';
const button=(tab,id,text)=>'<button data-tab="'+tab+'" data-id="'+id+'">'+esc(text)+'</button>';
const labels={orders:'决策',fills:'成交核对',pairs:'FIFO 配平',issues:'待核对'};
let runs, run, tab, page, listToken=0, detailToken=0;
function options(id,title,values){
  $(id).replaceChildren(new Option(title,''),...values.map(x=>new Option(x,x)));
}
async function read(path) {
  const response=await fetch(path,{cache:'no-store'});
  if(!response.ok)throw Error(response.status);
  return response.json();
}
function query(params) {
  return read('/api/rows?'+new URLSearchParams({run:$('run').value,...params}));
}
function error(){
  $('detail').textContent='读取失败，请确认分析服务在线后刷新。';
}
function drawMetrics(){
  const s=run.stats, c=run.counts;
  $('mode').textContent=run.mode;
  $('note').textContent=run.note+'  ·  汇总按整个账本计算';
  const signal=run.mode.includes('仅信号');
  const tiles=signal?[
    ['虚拟订单',s.orders],['决策次数',s.decisions],['撤单决策',s.cancels],['涉及标的',run.symbols.length]
  ]:[
    [c.orders?'已核对成交':'数量相符订单',s.verified+' / '+c.fills],
    ['已配平净额',fmt(s.net),color(s.net)],
    ['撤单在途成交 · 份',s.pending],['未配平净量 · 标的',s.residual]
  ];
  $('metrics').innerHTML=tiles.map(([title,x,c])=>'<div>'+span(title,'muted')+'<b class="'+(c||'')+'">'+val(x)+'</b></div>').join('');
}
function reset(){
  options('venue','全部交易所',run.venues);
  options('symbol','全部标的',run.symbols);
  options('action','全部动作',['报单','改单','撤单','保留原价','数据失效']);
  $('order').value='';
}
function switchRun(){
  run=runs[Number($('run').value)];
  drawMetrics();
  reset();
  selectTab(run.counts.orders?'orders':'fills');
}
function selectTab(next){
  tab=next;
  $('tabs').innerHTML=Object.entries(labels).map(([k,v])=>
    '<button data-name="'+k+'" aria-pressed="'+(k===tab)+'">'+v+' <small>'+run.counts[k]+'</small></button>').join('');
  $('action').hidden=tab!=='orders';
  listing(1);
}
function row(r){
  const title=r.symbol+' · '+r.venue+(r.other?' → '+r.other:'');
  let left='订单 '+r.order, main=r.reason, right=r.action, bottom=r.price;
  if(tab==='orders') {
    left='D'+r.decision+'  /  #'+r.order;
    right=r.action+' · '+r.role;
  }else if(tab==='pairs'){
    main='#'+r.order+' → #'+r.other_order;
    left='FIFO '+(r.id+1);
    right=fmt(r.net);
    bottom=r.base_qty+' 标的';
  }else{
    main=r.status;
    right=r.role??r.side;
    bottom=r.base==null?'—':r.base+' 标的';
    if(r.cancel)main+=' · 撤单在途';
  }
  return '<button class="record" data-row="'+r.id+'"><span><b>'+esc(left)+'</b>'+
    span(r.side,r.side==='BUY'?'green':'red')+'</span><span><b>'+esc(title)+'</b><small>'+esc(main)+'</small></span>'+
    '<span><b class="'+(tab==='pairs'?color(r.net):r.action==='撤单'?'amber':'')+'">'+esc(right)+'</b><small>'+val(bottom)+'</small></span></button>';
}
async function listing(p){
  const token=++listToken;
  ++detailToken;
  page=p;
  $('detail').textContent='正在读取…';
  $('records').replaceChildren();
  const params={tab,page:p,order:$('order').value.trim(),venue:$('venue').value,symbol:$('symbol').value};
  if(tab==='orders')params.action=$('action').value;
  try{
    const data=await query(params);
    if(token!==listToken)return;
    $('records').innerHTML=data.rows.map(row).join('')||'<p class="empty">本次筛选没有记录</p>';
    $('count').textContent=data.total+' 条 · 第 '+p+' / '+Math.max(1,Math.ceil(data.total/data.size))+' 页';
    $('prev').disabled=p<=1;
    $('next').disabled=p*data.size>=data.total;
    $('records').scrollTop=0;
    if(data.rows.length)detail(tab,data.rows[0].id);
    else $('detail').textContent=run.note;
  }catch{if(token===listToken)error();}
}
function table(header,rows){
  return '<div class="scroll"><table><thead><tr>'+header.map(h=>'<th>'+esc(h)+'</th>').join('')+'</tr></thead><tbody>'+
    rows.map(cells=>'<tr>'+cells.map(c=>'<td>'+esc(c)+'</td>').join('')+'</tr>').join('')+'</tbody></table></div>';
}
function decision(row){
  const gates=row.gates.map(([name,a,b])=>pair(name+' · bp',fmt(a)+(a>b?' > ':' ≤ ')+fmt(b),a>b?'green':'amber')).join('');
  let html='<div class="links">'+row.chain.map(d=>d===row.decision?span('D'+d,'pill ok'):button('orders',d-1,'D'+d)).join('')+
      row.links.map(ref=>button(ref.tab,ref.id,labels[ref.tab]+' '+(ref.id+1))).join('')+'</div>';
  html+=pair('动作',row.action+' · '+row.role)+pair('订单版本','v'+row.version+'  /  生效决策 D'+row.version_by)+
    pair('委托价格',row.price)+
    (row.size==null?'':pair('本单剩余 / 总预算 · 份',row.size+' / '+row.budget))+
    (row.lot?pair('每份标的 / 原生数量',row.lot.join(' / '))+pair('折算余量 · 标的 / 原生',row.amounts.join(' / ')):'')+
    '<h3>触发依据</h3><p>'+esc(row.explanation)+'</p>';
  if(row.causes.length>1)html+='<p class="amber">同时命中 '+esc(row.causes.slice(1).join('、'))+'</p>';
  html+=gates;
  if(row.fair!=null)html+=pair('FairPrice',fmt(row.fair,6));
  if(row.queue!=null)html+=pair('Queue Ahead',fmt(row.queue));
  if(Object.keys(row.changes).length) {
    html+='<h3>相对上次通过的穿价变化 · bp</h3>';
    for(const [name,v] of Object.entries(row.changes))if(v!==0)html+=pair(name,fmt(v,6),color(v));
  }
  if(row.factors.length){
    html+='<h3>定价因子 · '+row.factors.length+' 列</h3>'+pair('Binance mid',fmt(row.mid,6))+
      pair('Basis · bp',fmt(row.basis,6))+pair('Spot / US · bp',fmt(row.spot,5)+' / '+fmt(row.us,5))+
      table(['因子','输入','权重','贡献 bp'],row.factors.map(([k,x,b,v])=>[k,fmt(x,6),fmt(b,6),fmt(v,7)]));
  }else html+='<p class="muted">本次无可核实的因子快照。</p>';
  return html;
}
function key(s){
  return s?'<details><summary>from_key · 64 B</summary><code>'+esc(s)+'</code></details>':'';
}
function fill(r){
  let html=pair('核对结果',r.status);
  if(r.parts){
    html+=pair('Trade 累计峰值 · 已换算',r.trade_total)+pair('Uniform 增量合计',r.base)+
      '<h3>Uniform 明细</h3>';
    for(const p of r.parts){
      html+=pair('增量 / 角色',p.base+' / '+p.role)+pair('委托价',p.limit)+pair('记录时间 · µs',p.time_us);
      if(p.reason)html+=pair('FCK 原因',p.reason)+key(p.from_key);
    }
    return html;
  }
  if(r.trade!=null)html+=pair('Trade ID',r.trade)+pair('成交时刻 · µs',r.time_us)+
    pair('成交价 / 角色',r.price+' / '+r.role)+pair('原生数量',r.native)+pair('标的数量',r.base)+pair('费用',r.fee);
  html+=pair('共同份数',r.qty);
  if(r.decision)html+='<div class="links">'+button('orders',r.decision-1,'生效报价 D'+r.decision)+
    (r.cancel?button('orders',r.cancel-1,'在途撤单 D'+r.cancel):'')+'</div>';
  return html;
}
function matched(r){
  let html=pair('配平标的数量',r.base_qty)+pair('价差毛额',r.gross)+pair('两腿费用',r.fees)+pair('配平净额',r.net,color(r.net));
  for(const [side,name,venue] of [['open','先成交',r.venue],['close','后成交',r.other]]){
    const d=r[side+'_decision'], c=r[side+'_cancel'];
    html+='<h3>'+name+' · '+esc(venue)+'</h3>'+pair('订单 / 成交','#'+r[side+'_order']+' / '+r[side+'_trade'])+
      pair('成交价 / 分摊费用',r[side+'_price']+' / '+r[side+'_fee'])+
      '<div class="links">'+button('orders',d-1,'生效报价 D'+d)+(c?button('orders',c-1,'在途撤单 D'+c):'')+'</div>';
  }
  return html;
}
async function detail(type,id,scroll=false){
  const token=++detailToken;
  try {
    const r=await query({tab:type,id});
    if(token!==detailToken)return;
    for(const b of $('records').children)b.classList.toggle('active',type===tab && Number(b.dataset.row)===Number(id));
    const name=type==='orders'?'D'+r.decision+' · '+r.action:labels[type]+' '+(r.id+1);
    $('detail').innerHTML='<div class="between"><h2>'+esc(name)+'</h2>'+span('#'+r.order+' · '+r.venue,'pill')+'</div>'+
      '<p class="small">'+esc(r.symbol)+' · '+esc(r.side)+'</p>'+
      (type==='orders'?decision(r):type==='pairs'?matched(r):fill(r))+key(r.from_key);
    if(scroll && innerWidth<920)$('detail').scrollIntoView({block:'start'});
  }catch{if(token===detailToken)error();}
}
$('run').onchange=switchRun;
$('tabs').onclick=e=>{const b=e.target.closest('button');if(b)selectTab(b.dataset.name);};
$('filters').onsubmit=e=>{e.preventDefault();listing(1);};
for(const field of ['symbol','venue','action'])$(field).onchange=()=>listing(1);
$('clear').onclick=()=>{reset();listing(1);};
$('prev').onclick=()=>listing(page-1);
$('next').onclick=()=>listing(page+1);
$('records').onclick=e=>{const b=e.target.closest('button');if(b)detail(tab,b.dataset.row,true);};
$('detail').onclick=e=>{const b=e.target.closest('button');if(b)detail(b.dataset.tab,b.dataset.id,true);};
read('/api/runs').then(data=>{
  runs=data;
  $('run').replaceChildren(...runs.map((r,i)=>new Option(r.label,i)));
  switchRun();
}).catch(error);
