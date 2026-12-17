const {chromium}=require('playwright'),{pathToFileURL}=require('url'),assert=require('assert'),fs=require('fs')
const folder=process.env.F||require('node:path').resolve(__dirname,'../v0.9/前端设计')
const href=pathToFileURL(folder+'/IoT设备管理平台-交互原型.html').href
;(async()=>{
 const browser=await chromium.launch({channel:'chrome'})
 try{
 const p=await browser.newPage({viewport:{width:1280,height:900},offline:true})
 p.setDefaultTimeout(2100)
 const errors=[]
 p.on('pageerror',e=>errors.push(e.message))
 const headings=[...fs.readFileSync(folder+'/04-一期MQTT控制台.md','utf8').matchAll(/\| \[([^\]]+)\]\(IoT设备管理平台-交互原型.html(#\/.+?)\)/g)]
 assert.equal(headings.length,32)
 for(const [a,b,c] of headings){
 await p.goto(href+c);await p.waitForFunction(title=>document.title.startsWith(title+' ·'),b)
 }
 console.log('32 named links aligned with page titles')
 await p.goto(href+'#/clients/detail/1')
 const l=s=>p.locator('#mqttApp '+s).first()
 const act=k=>l('[data-do="'+k+'"]').click()
 for(const q of ['1','0']){
  await act('addSub:1');await l('dialog [name=topic]').fill('test/+/data');await l('dialog [name=q]').selectOption(q);await l('dialog [type=submit]').click()
  assert.equal(await p.locator('#mqttApp tbody tr').count(),3)
  assert.equal(await l('tbody tr:last-child td:nth-child(2)').textContent(),q)
 }
 console.log('subscription replacement QoS 1 -> 0 verified, stable count')
 await p.reload();await l('tbody').waitFor();assert.equal(await p.locator('#mqttApp tbody tr').count(),2)
 console.log('reload resets test data')
 assert.deepStrictEqual(errors,[])
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1})
