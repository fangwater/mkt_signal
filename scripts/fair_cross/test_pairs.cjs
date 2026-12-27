'use strict';
// Only synthetic data and the analysis server bound to loopback.
const {chromium} = require('playwright-core');
const {spawn,execFileSync} = require('node:child_process');
const {once} = require('node:events');
const assert = require('node:assert/strict');
const path = require('node:path');
const os = require('node:os');
const fs = require('node:fs');
(async()=>{
  const fixture=fs.mkdtempSync(path.join(os.tmpdir(),'pairs-fixture-'));
  let browser,server;
  try{
    const code='from test_pair_ledger import sample\nfrom pair_ledger import audit,save,Path\nimport sys\ndata=audit(*sample())\ndata["flat_verified"]=True\nsave(data,Path(sys.argv[1]))';
    execFileSync('python3',['-B','-c',code,fixture],{cwd:__dirname});
    server=spawn('python3',['-Bu','analysis_server.py','--pairs',path.join(fixture,'pairs.json'),'--port','0'],{cwd:__dirname,stdio:['ignore','pipe','inherit']});
    const [buf]=await once(server.stdout,'data');
    const url=buf.toString().match(/http:\/\/127\.0\.0\.1:\d+/)[0]+'/';
    browser=await chromium.launch({executablePath:process.env.CHROMIUM_BIN||'/snap/bin/chromium',args:['--no-sandbox','--no-proxy-server']});
    for(const width of [1440,390]){
      const page=await browser.newPage({viewport:{width,height:944}});
      const errors=[];
      page.on('pageerror',e=>errors.push(e.message));
      await page.goto(url);
      await page.waitForSelector('#chart svg',{timeout:4500});
      assert.match(await page.locator('#kpis').innerText(),/0.0122/);
      assert.equal(await page.locator('#terms div').count(),14);
      assert.equal(await page.locator('#fills tbody tr').count(),4);
      assert.equal(await page.locator('#pnl tbody tr').count(),1);
      await page.locator('#event').click();
      await page.locator('#chart svg').focus();
      await page.keyboard.press('ArrowRight');
      assert.match(await page.locator('#cursor').innerText(),/#2/);
      await page.locator('#cycle').selectOption('1');
      await page.locator('#fills button').last().click();
      assert.match(await page.locator('#why').innerText(),/RX 减仓/);
      assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
      if(process.env.PAIRS_SCREEN){
        await page.evaluate(()=>scrollTo(0,0));
        await page.screenshot({path:path.join(process.env.PAIRS_SCREEN,'pair-'+width+'.png'),fullPage:true});
      }
      assert.deepEqual(errors,[]);
      console.log('OK',width,'px, chart, fills, signal attribution, four legs');
      await page.close();
    }
  }finally{
    if(browser)await browser.close();
    if(server)server.kill('SIGTERM');
    fs.rmSync(fixture,{recursive:true,force:true});
  }
})().catch(e=>{console.error(e);process.exitCode=1});
