'use strict';
// Node 22. Run against a local guard checkout, without touching the running dashboard.
const assert = require('node:assert/strict');
const {spawn, execFileSync} = require('node:child_process');
const {once} = require('node:events');
const path = require('node:path'), os = require('node:os'), fs = require('node:fs');
const {summarize} = require('./risk_summary.cjs');
const root = path.resolve(__dirname, '../..');
const margin = path.resolve(process.argv[2]);
const demo = require(path.join(margin, 'examples.js'));
const guard = require(path.join(margin, 'guard.js'));
const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fair-snapshot-'));
const file = path.join(dir,'sample.json');
const tool = path.join(__dirname,'risk_summary.cjs');

async function test(){
  const fixture=execFileSync(process.execPath,[tool,margin,'--demo'],{encoding:'utf8'});
  assert.equal(fixture,fs.readFileSync(path.join(root,'web/fair_cross/margin_demo.jsonl'),'utf8'));
  const {frame,result}=demo.walk(guard,demo.make())[2];
  const example={frame,units:1};
  assert.equal(summarize(example,result.risk).transfer.credit,null);
  assert.equal(summarize({...example,receivable:{id:'other',verified:true,net:.01}},result.risk).transfer.credit,null);
  const b=frame.accounts.Bitget.books;
  b.DEMO.pos+=5;
  b.B.pos-=5;
  assert.equal(summarize(example,guard.check(frame).risk).residual,0.01);
  b.B.lotValue*=2;
  assert.equal(summarize(example,guard.check(frame).risk).residual,null);
  console.log('ok guard demo, verified transfer identity, residual by symbol, inconsistent marks');
  const child=spawn(path.join(root,'target/debug/fair_cross_viz'),['--input',file,'--ttl-ms','1800','--port','0']);
  let ws;
  try{
    const [banner]=await once(child.stderr,'data');
    const base=banner.toString().match(/http:\/\/127\.0\.0\.1:\d+/)[0];
    ws=new WebSocket(base.replace('http','ws')+'/ws');
    const messages=[];
    ws.onmessage=event=>messages.push(JSON.parse(event.data));
    await once(ws,'open');
    async function status(code,expectedHealth){
      for(let tries=0;tries<60;tries++){
        const m=messages.at(-1);
        if(m?.status===code){
          const r=await fetch(base+'/healthz');
          assert.equal(r.status,expectedHealth);
          const poll=await (await fetch(base+'/api/snapshot')).json();
          assert.equal(poll.status,code);
          if(code!=='ok')assert(!('snapshot' in poll) && !('nav' in poll) && !('history' in poll));
          assert(!poll.demo);
          console.log('ok ws and http',code,r.status);
          return poll;
        }
        await new Promise(resolve=>setTimeout(resolve,60));
      }
      throw Error('expected '+code+' got '+JSON.stringify(messages.at(-1)));
    }
    await status('missing',503);
    const publish=()=>{
      const sample=demo.make();
      sample.now=Date.now();
      for(const a of Object.values(sample.accounts)){
        a.ts=sample.now;
        a.bookTs=sample.now;
        a.validUntil=sample.now+5000;
      }
      execFileSync(process.execPath,[tool,margin,'--stream',file],{input:JSON.stringify({frame:sample,units:1})});
    };
    publish();
    const first=await status('ok',200);
    assert.equal(first.nav,1);
    const changed=first.snapshot;
    changed.accounts[0].equity+=0.1;
    fs.writeFileSync(file,JSON.stringify(changed));
    await status('clock',503);
    fs.writeFileSync(file,'{"valid":true}');
    await status('invalid',503);
    publish();
    await status('ok',200);
    await status('stale',503);
    publish();
    const last=await status('ok',200);
    assert(last.history.some(row=>row[1]===null));
    assert.equal((await fetch(base+'/api/snapshot',{method:'POST'})).status,405);
    assert.equal((await fetch(base+'/api/runs')).status,404);
    const closed=once(ws,'close');
    ws.send('ignored');
    await closed;
    console.log('ok recovery with gap, no POST, no analysis endpoints, socket rejects commands');
  }finally{
    ws?.close();
    child.kill();
    if(child.exitCode===null && !child.signalCode)await once(child,'exit');
  }
}
test().catch(e=>{console.error(e);process.exitCode=1;}).finally(()=>fs.rmSync(dir,{recursive:true,force:true}));
