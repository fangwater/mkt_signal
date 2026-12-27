'use strict';
// Isolated local 4191 contract test. No production address, session or account data.
const {chromium}=require('playwright-core');
const {spawn}=require('node:child_process'),{once}=require('node:events');
const fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const http=require('node:http'),net=require('node:net'),assert=require('node:assert/strict');
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
const repo=path.resolve(__dirname,'../..');
const read=p=>fs.readFileSync(path.join(repo,p),'utf8');
const temp=fs.mkdtempSync(path.join(os.tmpdir(),'fair-gateway-'));
const file=path.join(temp,'snapshot');
async function port(){
  const server=net.createServer();
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  const p=server.address().port;
  await new Promise(resolve=>server.close(resolve));
  return p;
}
let scenario='empty';
function write(){
  const ts=Date.now();
  const state={schema:'fair_cross',mode:'observe',ts,trading:false,reconciled:false,
    reference:6000,equity:6000,nav:1,orders:[],positions:[],
    accounts:['Bitget','Gate','Binance'].map(venue=>({venue,ts,equity:2000,omitted:0}))};
  if(scenario!=='empty') {
    const [bg,gate,rx]=state.accounts;
    Object.assign(bg,{equity:1981.43,available:1724.52,mm:12.29,cover:161.22,ts:ts-17000});
    Object.assign(gate,{equity:2032.62,available:1910.02,mm:8.72,cover:233.10,gate_query:true,ts:ts-11000});
    Object.assign(rx,{equity:1999.79,rx_equity:true,rx_recovery:false,ts:ts-2000});
    state.equity=state.accounts.reduce((sum,a)=>sum+a.equity,0);
    state.nav=state.equity/state.reference;
    state.positions=[
      {venue:'Gate',symbol:'XAUUSDT',side:'L',amount:0.25,received_ms:ts-408,ts:ts-412},
      {venue:'Binance',symbol:'XAUUSDT',side:'S',amount:-0.25,received_ms:ts-400,ts:ts-403},
      {venue:'Bitget',symbol:'AAPLUSDT',side:'N',amount:0,received_ms:ts-3033,ts:ts-3036}
    ];
    state.orders=[
      {venue:'Binance',symbol:'XAUUSDT',side:'SELL',price:2843.08,quantity:0.25,filled:0.25,status:'FILLED',terminal:true,id:'9223372036854775806',ts:ts-403},
      {venue:'Gate',symbol:'XAUUSDT',side:'BUY',price:2841.85,quantity:0.5,filled:0.25,status:'PARTIALLY_FILLED',terminal:false,id:'8136772543327213316',ts:ts-412},
      {venue:'Bitget',symbol:'AAPLUSDT',side:'SELL',price:243.02,quantity:7,filled:0,status:'CANCELED',terminal:true,id:'7191781393322871192',ts:ts-3036}
    ];
    if(scenario==='recovered') {
      Object.assign(rx,{rx_equity:false,rx_recovery:true,available:1899.75,mm:0,cover:null});
    }
    if(scenario==='missing') {
      Object.assign(gate,{ts:ts-63000,equity:null,available:null,mm:null,cover:null,gate_query:false});
      state.equity=state.nav=null;
    }
    if(scenario==='invalid') state.trading=true;
  }
  fs.writeFileSync(file+'.tmp',JSON.stringify(state));
  fs.renameSync(file+'.tmp',file);
}
async function main(){
  const mock=http.createServer((req,res)=>{
    const ok=req.url==='/auth/verify-login' && req.headers.cookie==='fixture=only-local'
      && req.headers['x-original-method']==='GET';
    res.writeHead(ok?204:401);res.end();
  });
  let viz,gw,timer,browser;
  try{
    mock.listen(0,'127.0.0.1');await once(mock,'listening');
    write();timer=setInterval(write,300);
    viz=spawn(process.env.FAIR_VIZ_BIN||path.join(repo,'target/debug/fair_cross_viz'),['--port','0','--account-state',file]);
    const upstream=(await once(viz.stderr,'data'))[0].toString().match(/127\.0\.0\.1:(\d+)/)[1];
    const web=path.join(temp,'www');
    fs.mkdirSync(web);
    for(const name of ['accounts.html','style.css','accounts.js','pairs.html','pairs.js','pairs.css'])
      fs.copyFileSync(path.join(repo,'web/fair_cross',name),path.join(web,name==='accounts.html'?'index.html':name));
    fs.writeFileSync(path.join(web,'pairs.json'),JSON.stringify({schema:"fair_cross_pairs",start_us:1,end_us:2,complete:true,flat_verified:true,cycles:[],signals:[]}));
    const gateway=await port();
    const login=read('config/nginx_delist_access.conf').replaceAll('127.0.0.1:8787','127.0.0.1:'+mock.address().port);
    const rules=read('config/nginx/fair_cross.conf').replaceAll('127.0.0.1:18741','127.0.0.1:'+upstream).replaceAll('/var/www/fair_cross/',web+'/');
    const cfg='daemon off; master_process off; error_log stderr warn; pid '+temp+'/pid; events {} http { access_log off; '+
      ['client_body','proxy','fastcgi','uwsgi','scgi'].map(k=>k+'_temp_path '+temp+'/'+k+';').join('\n')+
      'types { text/html html; text/css css; application/javascript js; } server { listen 127.0.0.1:'+gateway+';\n location = /unused-fr { set $delist_original_uri $uri; return 404; }\n'+login+'\n'+rules+'\n} }';
    fs.writeFileSync(path.join(temp,'nginx.conf'),cfg);
    gw=spawn(process.env.NGINX_BIN||'nginx',['-p',temp+'/','-c',path.join(temp,'nginx.conf')],{stdio:['ignore','ignore','inherit']});
    const origin='http://127.0.0.1:'+gateway,base=origin+'/cross/fair_cross/';
    for(let i=0;i<40;i++){
      if(await fetch(base,{redirect:'manual'}).catch(()=>false))break;
      await sleep(50);
    }
    const headers={cookie:'fixture=only-local'};
    const get=(p,opts={})=>fetch(base+p,{redirect:'manual',...opts});
    assert.equal(new URL((await get('')).headers.get('location'),base).pathname,'/delist/');
    for(const p of ['healthz','api/snapshot'])assert.equal((await get(p)).status,401);
    assert.equal((await get('api/snapshot',{method:'POST',headers})).status,405);
    assert.equal((await get('run/accounts.json',{headers})).status,404);
    assert.equal((await get('index.html',{headers})).status,200);
    for(const p of ['pairs.html','pairs.js','pairs.css','pairs.json']){
      assert.notEqual((await get(p)).status,200);
      assert.equal((await get(p,{headers})).status,200);
    }
    assert.equal((await get('trial.jsonl',{headers})).status,404);
    const handshake=(from,cookie)=>new Promise((resolve,reject)=>{
      const req=http.get(base+'ws/fair-cross',{headers:{origin:from,cookie,upgrade:'websocket',connection:'Upgrade',
        'sec-websocket-key':'AQIDBAUGBwgJCgsMDQ4PEA==','sec-websocket-version':'13'}},res=>{res.resume();resolve(res.statusCode)});
      req.on('upgrade',(_,s)=>{s.destroy();resolve(101)});req.on('error',reject);
    });
    assert.equal(await handshake(origin,''),401);
    assert.equal(await handshake('http://other.invalid',headers.cookie),403);
    console.log('OK login redirect, anonymous API + WS denied, foreign origin denied, read-only, private files excluded');
    browser=await chromium.launch({executablePath:process.env.CHROMIUM_BIN||'/snap/bin/chromium',args:['--no-sandbox','--no-proxy-server']});
    for(const width of [1340,390]){
      const page=await browser.newPage({viewport:{width,height:850}});
      await page.context().addCookies([{name:'fixture',value:'only-local',url:origin}]);
      const errors=[],resources=[];
      let frames=0;
      page.on('pageerror',e=>errors.push(e.name));
      page.on('response',r=>resources.push([r.url(),r.status()]));
      page.on('websocket',s=>{assert.equal(s.url(),base.replace('http://','ws://')+'ws/fair-cross');s.on('framereceived',()=>frames++);});
      await page.goto(base);
      await page.waitForFunction(()=>document.querySelector('#coverage')?.textContent==='3 / 3',null,{timeout:5000});
      const t=await page.locator('#clock').textContent();
      await page.waitForFunction(t=>document.querySelector('#clock').textContent!==t,t,{timeout:5000});
      assert.ok(frames>=2);assert.deepEqual(errors,[]);
      for(const asset of ['style.css','accounts.js'])assert.ok(resources.some(([url,status])=>url===base+asset&&status===200));
      assert.equal(await page.locator('#nav').textContent(),'1.000000');
      assert.equal((await get('healthz',{headers})).status,200);
      assert.equal((await (await get('api/snapshot',{headers})).json()).trading,false);
      console.log('OK',width,'px, gateway assets, API and streaming frames',frames);
      const waitText=(selector,value)=>page.waitForFunction(([sel,v])=>document.querySelector(sel)?.textContent===v,[selector,value],{timeout:6000});
      const fits=async()=>assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
      await fits();
      scenario='records';
      await waitText('#oc','3');await waitText('#pc','2');
      await fits();
      assert.match(await page.locator('#warning').textContent(),/RX/);
      assert.match(await page.locator('#accounts').textContent(),/Gate UA · 查询/);
      assert.equal(await page.locator('#orders tr .order-id').first().textContent(),'9223372036854775806');
      assert.equal(await page.locator('#nav').textContent(),'1.002307');
      await page.click('#hide-zero');await waitText('#pc','3');
      await page.selectOption('#venue-filter','Gate');await waitText('#oc','1');
      assert.equal(await page.locator('#nav').textContent(),'1.002307');
      await page.selectOption('#venue-filter','');await page.fill('#filter-input','9223372036854775806');
      await waitText('#oc','1');await waitText('#pc','0');
      await page.fill('#filter-input','xAu');await waitText('#oc','2');await waitText('#pc','2');
      await page.fill('#filter-input','');await page.click('#hide-zero');
      for(const [filter,count] of [['working',1],['done',2],['filled',2],['all',3]]) {
        await page.click('#order-filter [data-value='+filter+']');await waitText('#oc',String(count));
      }
      await page.click('#period [data-value="15"]');await page.click('#pause');
      const frozen=await page.locator('#clock').textContent();
      await sleep(1150);assert.equal(await page.locator('#clock').textContent(),frozen);
      scenario='missing';await waitText('#coverage','2 / 3');
      for(const id of ['#nav','#equity'])await waitText(id,'—');
      assert.equal(await page.locator('#pause').getAttribute('aria-pressed'),'false');
      scenario='recovered';
      await waitText('[data-venue=Binance] .source span','RX · 风险快照');
      assert.equal(await page.locator('#warning').isVisible(),false);
      assert.deepEqual(await page.locator('[data-venue=Binance] dd').allTextContents(),['1,899.75','0.00','—']);
      scenario='records';
      await waitText('[data-venue=Binance] .source span','RX · 财务权益');
      assert.equal(await page.locator('#warning').isVisible(),true);
      assert.deepEqual(await page.locator('[data-venue=Binance] dd').allTextContents(),['—','—','—']);
      console.log('OK',width,'px, native RX risk, no MM sentinel, recovery warning returns on invalidation');
      scenario='invalid';await waitText('#coverage','—');
      assert.equal(await page.locator('#orders .order-id').count(),0);
      scenario='empty';await page.click('#connect');
      await waitText('#coverage','3 / 3');
      assert.deepEqual(errors,[]);await fits();
      console.log('OK',width,'px, scope, source, filters, pause, freshness, invalid frames and reconnect');
      await page.close();
    }
  }finally{
    clearInterval(timer);
    await browser?.close();
    for(const p of [gw,viz])if(p?.pid&&p.exitCode===null){p.kill('SIGTERM');await once(p,'exit');}
    mock.close();
    fs.rmSync(temp,{recursive:true});
  }
}
main().catch(e=>{console.error(e);process.exitCode=1});
