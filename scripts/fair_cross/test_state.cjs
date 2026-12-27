'use strict';
// Dedicated account WebSocket. Synthetic local snapshots only.
const {spawn}=require('node:child_process'),{once}=require('node:events');
const fs=require('node:fs'),path=require('node:path'),os=require('node:os'),assert=require('node:assert/strict');
const delay=ms=>new Promise(resolve=>setTimeout(resolve,ms));
(async()=>{
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'fair-account-')),file=path.join(dir,'state');
  const bin=process.env.FAIR_VIZ_BIN||path.resolve(__dirname,'../../target/debug/fair_cross_viz');
  const server=spawn(bin,['--port','0','--account-state',file,'--ttl-ms','1500']);
  const start=Date.now();
  let socket,writer;
  try{
    const port=(await once(server.stderr,'data'))[0].toString().match(/127\.0\.0\.1:(\d+)/)[1];
    const base='127.0.0.1:'+port;
    const frames=[];
    socket=new WebSocket('ws://'+base+'/ws/fair-cross');
    socket.onmessage=e=>frames.push(JSON.parse(e.data));
    writer=setInterval(()=>{
      const t=Date.now();
      const data={mode:'observe',schema:'fair_cross',ts:t,trading:false,reconciled:false,reference:6000,
        equity:6000,nav:1,accounts:['Bitget','Gate','Binance'].map(venue=>({venue,ts:t,equity:2000,mm:10,omitted:0})),
        positions:[{venue:'Gate',symbol:'XAUUSDT',side:'B',amount:3,ts:t}],
        orders:[{venue:'Gate',symbol:'XAUUSDT',id:'9223372036854775806',side:'BUY',price:100,
          quantity:5,filled:3,status:'PARTIALLY_FILLED',terminal:false,ts:t}]};
      fs.writeFileSync(file+'.tmp',JSON.stringify(data));fs.renameSync(file+'.tmp',file);
    },250);
    async function waitFor(state){
      while(frames.at(-1)?.status!==state){assert(Date.now()-start<12000,'missing '+state);await delay(100);}
    }
    await waitFor('ok');
    const msg=frames.at(-1);
    assert.equal(msg.nav,1);assert.equal(msg.positions[0].amount,3);assert.equal(msg.orders[0].id,'9223372036854775806');
    assert.equal((await fetch('http://'+base+'/healthz')).status,200);
    console.log('OK loopback WebSocket, NAV, position, 64-bit ID, partial order');
    clearInterval(writer);
    await waitFor('unavailable');
    assert.equal(frames.at(-1).positions,undefined);
    assert.equal((await fetch('http://'+base+'/healthz')).status,503);
    console.log('OK stale source clears snapshot, returns 503');
  }finally{
    clearInterval(writer);socket?.close();server.kill();fs.rmSync(dir,{recursive:true,force:true});
  }
})().catch(e=>{console.error(e);process.exitCode=1;});
