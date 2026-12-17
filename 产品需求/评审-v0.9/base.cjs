const {chromium}=require('playwright'),{pathToFileURL}=require('url'),assert=require('assert')
const href=pathToFileURL(process.env.H||require('node:path').resolve(__dirname,'../v0.9/前端设计/IoT设备管理平台-交互原型.html')).href
;(async()=>{
 const browser=await chromium.launch({channel:'chrome'})
 try{
 const p=await browser.newPage({viewport:{width:1440,height:930},offline:true})
 p.setDefaultTimeout(2300)
 const err=[],over=[],requests=[]
 p.on('pageerror',e=>{err.push(e.message);console.error(e.stack?.slice(0,400))});p.on('request',r=>{if(r.url().startsWith('http'))requests.push(r.url())})
 const l=s=>p.locator('#mqttApp '+s).first()
 const click=s=>l(s).click()
 const act=a=>click('[data-do="'+a+'"]')
 const prompt=()=>click('dialog[open] button[type=submit]')
 const fill=(s,v)=>l(s).fill(v)
 const txt=()=>l('main').innerText()
 const has=async val=>{assert((await txt()).includes(val),val+' missing: '+(await txt()).slice(0,120))}
 const jump=async hash=>{await p.goto(href+'#/'+hash);await p.waitForFunction(()=>document.querySelector('#mqttApp').shadowRoot.querySelector('header h1')?.innerText===document.title.split(' ·')[0]);await p.waitForTimeout(45)}
 const widthCheck=async name=>{
  const widths=await p.evaluate(()=>[document.documentElement.scrollWidth,innerWidth])
  if(widths[0]>widths[1]+1)over.push([name,...widths])
 }
 await p.goto(href);await has('消息流入速率')
 const nav=[['dashboard','clients','subscriptions','retained'],['authentication','authorization','banned-clients'],['webhook','rule','connector'],['mqtt','listener','log','gateway','exhook','plugins'],['websocket','log-trace'],['users','api-key','profile','storage','notifications'],['departments','roles','permissions','menus','apis','review'],['security','audit','limits']]
 for(const [i,group] of nav.entries())for(const k of group){
 if(!await l('aside [data-do="to:'+k+'"]').isVisible())await act('expand:'+i)
 await click('aside [data-do="to:'+k+'"]')
 await p.waitForFunction(k=>location.hash==='#/'+k,k)
 assert((await txt()).length>32,k)
 await widthCheck(k)}
 console.log('OK 8 menu groups / 32 routes')
 await jump('dashboard/overview')
 await l('#range').selectOption({index:4});await act('chart:0');assert((await l('dialog').innerText()).includes('最近 3 天'));await act('close')
 await act('resetChart');await prompt();await has('历史已清空');await act('recover')
 await act('node');await click('dialog [data-do="to:clients/online"]');await has('共 13 条')
 await click('main [data-do="to:clients/detail/1"]')
 await act('addSub:1');await fill('dialog [name="topic"]','/a/#/b');await prompt()
 assert((await l('.error').innerText()).includes('过滤器'))
 await fill('dialog [name="topic"]','test/b:c/+');await prompt();await has('test/b:c/+')
 await jump('subscriptions/topics');await fill('[name=query]','test/b:c');await click('#filter button')
 await act('byTopic:test/b:c/+');await has('仅看 test/b:c/+');await has('GW-01')
 await act('delSub:1:2');await prompt();await has('共 0 条')
 await jump('clients/detail/1');await act('trace:1');await prompt();await has('trace-GW-01')
 await jump('clients/detail/1');await act('kick:1');await prompt();await has('离线')
 await jump('dashboard');await has('12')
 console.log('OK trends, node drilldown, subscribe, validation, topic lookup, unsubscribe, trace, kick')
 await jump('banned-clients')
 await act('create');await fill('[name=n0]','sample');await fill('[name=n1]','检修');await prompt();await has('sample')
 await jump('websocket');await fill('#wsid','sample');await act('connect');await has('已列入黑名单')
 await jump('banned-clients');await act('toggle:0');await prompt()
 await jump('websocket');await act('connect');await has('已连接')
 await click('#wsSub button');await click('#wsPub button');await has('PUBLISH ↓');await has('PUBACK')
 await fill('#wsPub [name=topic]','lab/private');await click('#wsPub button');await has('拒绝发布')
 await jump('log-trace');await act('logs:1')
 assert((await l('dialog').innerText()).includes('test/hello'))
 await act('close');await jump('websocket');await act('connect')
 await jump('clients');await has('共 16 条')
 console.log('OK blocked, disabled ban, connect, subscribe, publish, ack, feedback, deny, log trace, disconnect')
 await jump('rule');await act('probe:0');await act('testMatch:0');assert((await l('#probeResult').innerText()).includes('主题匹配'));await act('close')
 await jump('connector');await act('delete:0');assert((await l('dialog').innerText()).includes('引用'));await act('close')
 await jump('mqtt/session');await fill('[name=f0]','128');await click('#cfg button.primary');await prompt();await jump('mqtt');await jump('mqtt/session');assert.equal(await l('[name=f0]').inputValue(),'128')
 await jump('listener');await act('create');await fill('[name=n0]','test');await fill('[name=n2]','1883');await prompt();assert((await l('.error').innerText()).includes('占用'));await act('close')
 await act('search');await fill('#find','LAB-006');await l('#find').press('Enter');await has('LAB-006')

 assert.equal(await p.locator('#mqttApp [data-do^="device"]').count(),0)
 await act('help')
 assert(!(await l('dialog').innerText()).includes('设备'))
 await act('close')
 await jump('gateway');await has('协议网关')
 assert((await txt()).includes('暂未开放'))
 await jump('clients')
 await fill('[name=query]','10.0')
 await l('[name=state]').selectOption('在线')
 await click('#filter button');await act('next')
 await click('tbody button')
 await act('returnList')
 assert.equal(await l('[name=query]').inputValue(),'10.0')
 assert.equal(await l('[name=state]').inputValue(),'在线')
 await has('2 / 2')
 console.log('OK rules, connection dependencies, settings, filter and pagination, quick search, help, protocol gateway')
 for(let w of [320,390,768,1024,1280]){
  await p.setViewportSize({width:w,height:820})
  for(let k of [...nav.flat(),'clients/detail/1','subscriptions/topics','mqtt/session','mqtt/retainer','mqtt/system-topic','mqtt/force-shutdown','mqtt/session-persistence','dashboard/metrics','dashboard/nodes']){
   await jump(k)
   await widthCheck(k)
   assert(!/设备管理|OTA|测试组|型号|固件|查看设备|查看网关/.test(await l('.wrap').innerText()),k)
   assert.equal(await p.locator('#mqttApp [data-do^="device"]').count(),0)
  }

 }
 console.log('width scan',JSON.stringify(over),'network',requests,'errors',err)
 assert(!requests.length&&!err.length&&!over.length)

 const legacy=['?variant=A','?variant=B','?variant=C','#LAB/devices','#LAB/model:0','#LAB/models','#LAB/tests','#LAB/firmware','#LAB/ota','#LAB/records','#LAB/gateways','#device:LAB-001','#ENV/devices','#/devices','#/ota']
 for(const route of legacy){
  await p.goto(href+route)
  await l('.overview').waitFor()
  assert.equal(await p.title(),'集群概览 · MQTT 控制台')
  assert.equal(await p.locator('#shell,#drawer,#consoleBack').count(),0)
 }
 assert.deepStrictEqual(err,[])
 console.log('OK 15 legacy links show MQTT only')
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1})
