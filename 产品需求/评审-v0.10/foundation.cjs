const {chromium}=require('playwright'),assert=require('node:assert/strict'),{resolve}=require('node:path'),{pathToFileURL}=require('node:url')
const href=pathToFileURL(process.env.H||resolve(__dirname,'../前端设计/IoT设备管理平台-交互原型.html')).href
;(async()=>{
 const browser=await chromium.launch({channel:'chrome'})
 try{
 const p=await browser.newPage({viewport:{width:1440,height:930},offline:true,reducedMotion:'reduce'})
 p.setDefaultTimeout(3000)
 const bad=[],net=[]
 p.on('pageerror',e=>{bad.push(e.message);console.error(e.message)})
 p.on('request',r=>{if(/^https?:/.test(r.url()))net.push(r.url())})
 const app=p.locator('#mqttApp'),l=s=>app.locator(s).first(),click=s=>l(s).click()
 const a=k=>click('[data-do="'+k+'"]'),wb=(k,i='')=>a('wb:'+k+':'+i)
 const field=n=>l('dialog[open] [name="'+n+'"]'),text=()=>l('main').innerText()
 const go=async k=>{
  await p.goto(href+'#/'+k)
  await p.waitForTimeout(45)
 }
 const ok=async()=>{
  for(const input of await app.locator('dialog[open] input[required][type=checkbox]').all())await input.check()
  await click('dialog[open] [type=submit]')
  if(await l('dialog[open] .error').count())assert.equal(await l('dialog[open] .error').textContent(),'')
 }
 const login=async u=>{await l('#localLogin select').selectOption(u);await click('#localLogin button')}
 const clean=async()=>{await p.goto(href);await p.reload();await l('.overview').waitFor()}
 const snap=async name=>{
  if(!process.env.SHOTS)return
  await l('.snack').waitFor({state:'hidden',timeout:5500})
  await p.mouse.move(1,1);await p.evaluate(async()=>{await document.fonts.ready;scrollTo(0,0)})
  await p.screenshot({path:resolve(process.env.SHOTS,name+'.png'),fullPage:true})
 }
 await clean()
 const paths=['profile','profile/sessions','profile/bindings','profile/requests','users','departments','roles','permissions','menus','apis','review','storage','storage/positions','storage/results','notifications','notifications/templates','notifications/scenes','notifications/results','security','audit','audit/incidents','limits','limits/people','login']
 for(const width of [1440,390,320,768,1024,1280]){
  await p.setViewportSize({width,height:width===1440?930:844})
  for(const route of paths){
   await go(route);const body=await text();assert(body.length>25&&!body.includes('无权访问'),route+' '+body.slice(0,80))
   assert(await p.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1),width+'/'+route)
   if([1440,390].includes(width)&&!route.includes('/'))await snap((width===1440?'desktop':'mobile')+'-'+route)
  }
  await login('admin')
 }
 console.log('PASS 24 routes/tabs x 6 widths, 320–1440 px')
 await p.setViewportSize({width:1440,height:930})
 await go('users');await a('switch:1');assert.match(await text(),/监控只读/)
 await go('roles');assert.match(await text(),/无权访问/)
 await go('clients/detail/1')
 assert.equal(await app.locator('[data-do^="kick:"],[data-do^="addSub"],[data-do^="delSub:"],[data-do^="trace:"]').count(),0)
 await a('search');await l('#find').fill('存储配置');assert.equal(await app.locator('.finder button').count(),0);await a('close')
 await go('profile/requests');await wb('request');await field('reason').fill('夜间运维');await ok()
 await a('to:profile/overview');await l('[data-do=logout]').waitFor();await a('logout');await login('admin')
 await go('review');await wb('review','A-1002');await field('reason').fill('核对通过');await ok()
 assert.match(await text(),/已通过/)
 await go('users');await a('switch:1');assert.match(await text(),/运维工程师/)
 await go('clients/detail/1');assert(await l('[data-do="kick:1"]').isVisible())
 await go('profile');await a('logout');await login('admin')
 console.log('PASS read-only navigation, quick search, deep links, actions, role request, review and new access')
 await go('roles');await wb('role',2);await field('a1').uncheck();await ok();await ok()
 await go('users');await a('switch:1');await go('clients/detail/1')
 assert.equal(await app.locator('[data-do="kick:1"]').count(),0);assert(await l('[data-do="addSub:1"]').isVisible())
 await go('profile');await a('logout');await login('admin')
 await go('menus');await wb('menu','clients');await field('hidden').check();await ok()
 await go('dashboard');assert.equal(await app.locator('aside [data-do="to:clients"]').count(),0)
 await go('clients');assert.match(await text(),/GW-01/)
 await go('menus');await wb('resetMenu','clients');await ok()
 await go('departments');await wb('delDept',1);assert.match(await l('dialog').innerText(),/无法删除/);await a('close')
 await wb('department');await field('name').fill('现场支持');await ok();assert.match(await text(),/现场支持/)
 await go('users');await wb('assign',1);await field('role3').check();await ok();await ok();assert.match(await text(),/监控只读、运维工程师、安全审计员/)
 console.log('PASS API scope intersection, hidden menu vs direct authorized URL, department reference and role assignment')
 await go('profile');await a('logout');await wb('apply');await field('account').fill('field.ops');await field('reason').fill('交付');await ok()
 await a('close');await wb('status');await field('id').fill('A-1003');await ok();assert.match(await l('dialog').innerText(),/待审批/);await a('close')
 await login('admin');await go('review');await wb('review','A-1003');await field('reason').fill('确认');await field('proof').check();await ok();assert.match(await l('dialog').innerText(),/待激活/);await a('close')
 await go('users');assert.match(await text(),/field\.ops/)
 await go('review');await wb('review','A-1001');await field('decision').selectOption('驳回');await field('reason').fill('请补充');await ok();assert.match(await text(),/已驳回/)
 console.log('PASS separate account application, approval, rejection and tracking')
 await go('storage');await wb('removeBucket',0);assert.match(await l('dialog').innerText(),/仍被引用/);await a('close')
 await wb('bucket');await field('name').fill('export-demo');await ok()
 await go('storage/positions');await wb('position');await field('name').fill('导出');await field('bucket').selectOption('export-demo');await ok();assert.match(await text(),/export-demo/)
 await go('notifications');await wb('channel',0);await field('enabled').check();await ok()
 await go('notifications/templates');await wb('template',0);await field('body').fill('没有变量')
 await field('second').check();await click('dialog [type=submit]');assert.match(await l('.error').innerText(),/变量/);await a('close')
 await go('notifications/scenes');await wb('sceneTest',0);await field('result').selectOption('失败');await ok();await a('close')
 await go('notifications/results');assert.match(await text(),/失败/)
 await go('audit/incidents');await wb('incident',0);await field('conclusion').fill('已核对');await ok();assert.match(await text(),/已复核/)
 console.log('PASS bucket reference, storage locations, templates, mock verification and incident review')
 await go('limits');await wb('quota','all');await field('n').fill('80');await ok();assert.match(await text(),/80 次/)
 await wb('resetQuota',0);await ok();assert.doesNotMatch(await text(),/单独配置/)
 await go('limits/people');await wb('quota',1);await ok();assert.match(await text(),/单独配置/)
 await go('security');await wb('policy',3);await field('required').check();await ok()
 await go('mqtt');await l('#cfg [name=f0]').fill('4096');await click('#cfg button.primary');assert(await field('second').isVisible());await ok()
 await go('profile/sessions');await wb('revoke');await ok();assert.doesNotMatch(await text(),/Firefox/)
 await go('profile');await wb('email');await ok();assert.match(await text(),/ops@example.invalid/);await wb('totp');await ok()
 await a('logout');await login('admin');assert.match(await l('dialog').innerText(),/登录验证/);await ok()
 await go('audit');await l('#filter [name=query]').fill('登录');await click('#filter button')
 assert.match(await text(),/登录/);await click('tbody button');assert.match(await l('dialog').innerText(),/审计详情/)
 assert.deepEqual(bad,[]);assert.deepEqual(net,[])
 console.log('PASS default and personal limits, step-up, session revocation, email, TOTP and audit. No HTTP calls or script errors.')
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1})

