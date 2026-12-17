const {chromium}=require('playwright')
const {resolve}=require('node:path'),{pathToFileURL}=require('node:url'),assert=require('node:assert/strict')
const href=pathToFileURL(process.env.H||resolve(__dirname,'../v0.9/前端设计/IoT设备管理平台-交互原型.html')).href
;(async()=>{
 const browser=await chromium.launch({channel:'chrome'})
 try{
  const errors=[],network=[]
  const p=await browser.newPage({viewport:{width:1440,height:920},offline:true,reducedMotion:'reduce'})
  p.setDefaultTimeout(3400)
  p.on('pageerror',e=>errors.push(e.message))
  p.on('request',r=>{if(/^https?:/.test(r.url()))network.push(r.url())})
  const app=p.locator('#mqttApp'),l=s=>app.locator(s).first(),click=s=>l(s).click()
  const a=k=>click('[data-do="'+k+'"]'),confirm=()=>click('dialog[open] [type=submit]'),v=()=>l('dialog [name=verified]').check()
  const local=async (u='admin')=>{await l('#localLogin select').selectOption(u);await click('#localLogin button')}
  const jump=async t=>{
   await p.goto(href+'#/users/'+t)
   await l('.tabs [aria-current][data-do="to:users/'+t+'"]').waitFor()
  }
  const waitLoggedIn=async u=>{await l('.overview').waitFor();assert.equal(await l('.account-name').textContent(),u)}
  const doSignIn=async i=>{await a('sso:'+i);await confirm()}
  const body=()=>l('main').innerText()
  const shot=async n=>{
   if(!process.env.SHOTS)return
   await l('.snack').waitFor({state:'hidden',timeout:5500})
   await p.mouse.move(1,1)
   await p.evaluate(async()=>{await document.fonts.ready;scrollTo(0,0)})
   await p.screenshot({path:resolve(process.env.SHOTS,n+'.png'),fullPage:true})
  }
  await jump('accounts');await shot('desktop-accounts')
  await jump('bindings');await shot('desktop-bindings')
  await jump('enterprise');await shot('desktop-enterprise')
  for(const k of [0,1,2]){await a('details:'+k);assert.match(await l('dialog').innerText(),/callback/);await a('close')}
  await a('logout');await shot('desktop-login')
  assert.equal(await app.locator('.provider-choices button').count(),3)
  await p.keyboard.press('Control+k');assert.equal(await app.locator('dialog[open]').count(),0)
  await p.goto(href+'#/clients');await l('#localLogin').waitFor()
  assert.equal(await app.locator('main table').count(),0)
  await doSignIn(1);assert.match(await body(),/尚未绑定/)
  await local();await l('[data-do="bind:1"]').waitFor()
  await a('bind:1');await shot('desktop-bind');await confirm()
  assert(await l('dialog').isVisible());await v();await confirm()
  await a('bind:2');await v();await a('close')
  assert(await l('[data-do="bind:2"]').isVisible())
  await a('bind:2');await v();await confirm()
  await jump('accounts');assert.equal(await app.locator('tbody tr').count(),2)
  assert.match(await body(),/企业微信、钉钉、飞书/)
  console.log('PASS 未绑定拒绝、回到本地登录、逐项绑定及取消，无新增用户')
  for(const i of [0,1,2]){
   await jump('bindings');await a('logout');await doSignIn(i);await waitLoggedIn('admin')
   await jump('bindings');await a('unlink:'+i);await v();await confirm()
   await l('#localLogin').waitFor();await doSignIn(i);assert.match(await body(),/尚未绑定/)
   await local();await a('bind:'+i);await v();await confirm()
  }
  console.log('PASS 企业微信、钉钉、飞书分别登录、解绑、会话失效、重新绑定')
  await jump('accounts');await a('switch:1');await jump('bindings')
  await a('bind:0');await v();await confirm()
  assert.match(await l('dialog .error').textContent(),/不能重复绑定/)
  await l('dialog [name=person]').selectOption('周宁');await confirm()
  const secure=async()=>{await l('dialog [name=second]').check();await confirm()}
  await a('logout');await local();await jump('accounts');await a('toggle:1');await secure()
  await a('logout');await a('sso:0');await l('dialog [name=person]').selectOption('周宁');await confirm();assert.match(await l('dialog .error').textContent(),/停用/)
  await a('close');await local();await jump('accounts')
  await a('toggle:1');await secure();await a('edit:1');await l('dialog [name=n0]').fill('ops');await secure()
  await a('logout');await a('sso:0');await l('dialog [name=person]').selectOption('周宁');await confirm();await waitLoggedIn('ops')
  await p.goto(href+'#/profile');await a('logout');await doSignIn(0)
  console.log('PASS 身份冲突不覆盖，停用账户不能登录，改名后绑定保留')
  await jump('enterprise');await a('provider:0');await v();await confirm()
  await l('#localLogin').waitFor();assert.equal(await app.locator('[data-do="sso:0"]').count(),0)
  await local('admin');await jump('enterprise');await a('provider:0');await v();await confirm()
  await a('outage');await a('logout')
  assert.equal(await app.locator('.provider-choices button[disabled]').count(),3)
  await local('admin');await jump('enterprise');await a('outage');await a('logout')
  await doSignIn(2);await waitLoggedIn('admin');await jump('accounts')
  await a('delete:1');await secure();await a('logout');await a('sso:0')
  await l('dialog [name=person]').selectOption('周宁');await confirm()
  assert.match(await body(),/尚未绑定/)
  console.log('PASS 平台停用、外网中断本地登录、删除账户移除绑定')
  for(const width of [320,390,768,1024,1280]){
   await p.setViewportSize({width,height:844});await p.goto(href+'#/login');await p.reload()
   async function check(name){
    const overflow=await p.evaluate(()=>document.documentElement.scrollWidth-innerWidth)
    assert(overflow<=1,width+' '+name+' overflow '+overflow)
    if(width===390)await shot('mobile-'+name)
   }
   await check('login');await local()
   await jump('accounts');await check('accounts')
   if(width<740)assert(await l('.tablebox').evaluate(n=>n.scrollWidth<=n.clientWidth+1))
   await jump('bindings');await check('bindings')
   await a('bind:1');await check('bind');await a('close')
   await jump('enterprise');await check('enterprise')
  }
  assert.deepEqual(errors,[]);assert.deepEqual(network,[])
  console.log('PASS 320 / 390 / 768 / 1024 / 1280 无整页溢出、脚本错误或外部 HTTP 请求')
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1})

