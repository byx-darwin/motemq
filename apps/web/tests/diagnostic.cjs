const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const readline = require("node:readline");

async function main() {
  const env = process.env;
  const base = "http://127.0.0.1:" + env.MOTEMQ_API_PORT;
  const client = env.MOTEMQ_TEST_CLIENT || "";
  assert.ok(["", "mqttx", "emqtt"].includes(client));
  assert.ok(env.MOTEMQ_TEST_SHOTS, "Run the diagnostic suite through tests/browser_diagnostic.py");
  const shots = env.MOTEMQ_TEST_SHOTS + "/";
  const browser = await chromium.launch({ channel: "chrome",
    args: ["--ignore-certificate-errors-spki-list=" + env.MOTEMQ_TEST_SPKI] });
  const control = readline.createInterface({ input: process.stdin });
  const replies = control[Symbol.asyncIterator]();
  async function check(step) {
    console.log(step);
    assert.equal((await replies.next()).value, "ok");
  }
  try {
    const context = await browser.newContext({ viewport: { width: 1360, height: 960 } });
    const page = await context.newPage();
    const errors = [];
    const secret = env.MOTEMQ_TEST_PASSWORD;
    page.on("pageerror", err => errors.push(err.name));
    page.on("request", req => {
      if (!req.url().startsWith(base + "/") || req.url().includes(secret)
        || req.postData()?.includes(secret)) errors.push("unexpected request");
    });
    const urls = [];
    page.on("websocket", socket => urls.push(socket.url()));
    page.setDefaultTimeout(6500);
    const button = name => page.getByRole("button", { name, exact: true });
    const click = name => button(name).click();
    const label = name => page.getByLabel(name, { exact: true });
    const text = name => page.getByText(name, { exact: true }).first();
    const history = page.locator(".diag-event");
    const entry = value => history.filter({ hasText: value }).first();
    const login = async () => {
      await page.locator("#password").fill(env.MOTEMQ_ADMIN_PASSWORD);
      await click("本地登录");
      await page.getByRole("link", { name: "WebSocket 客户端" }).waitFor();
    };
    await page.goto(base);
    await login();
    if (client) {
      for (const [name, output] of [["warm", { target: "local/warm" }], ["post", { webhook: "alerts" }]]) {
        const rule = await page.request.post(base + "/api/admin/v1/RuleService/ChangeRule", {
          headers: { Origin: base, "X-MoteMQ-Console": "1" },
          data: { action: "save", name, expectedVersion: "new", definition: {
            enabled: true, filter: "local/sensor", ...output, path: "temp",
            op: "gt", operand: "20", fields: { temperature: "temp" },
          } },
        });
        assert.equal(rule.status(), 200);
      }
    }
    const trace = await page.context().newPage();
    trace.setDefaultTimeout(6500);
    trace.on("pageerror", e => errors.push(e.name));
    await trace.goto(base + "/log-trace");
    const traceButton = name => trace.getByRole("button", { name, exact: true });
    const traceLabel = name => trace.getByLabel(name, { exact: true });
    const rows = trace.locator(".trace-event");
    await traceLabel("任务名称").fill("设备联调");
    await traceLabel("匹配值").fill("browser-check");
    await traceButton("开始追踪").click();
    await traceButton("暂停追踪").waitFor();
    await traceLabel("任务名称").fill("消息路由");
    await traceLabel("追踪方式").selectOption("topic");
    await traceLabel("匹配值").fill("local/#/bad");
    await traceButton("开始追踪").click();
    await trace.getByRole("alert").filter({ hasText: "过滤器" }).waitFor();
    await traceLabel("匹配值").fill("local/+");
    await traceButton("开始追踪").click();
    await trace.locator(".trace-task[aria-pressed=true]", { hasText: "消息路由" }).waitFor();
    await page.bringToFront();
    await page.getByRole("link", { name: "WebSocket 客户端" }).click();
    await page.reload();
    const wss = "wss://127.0.0.1:" + env.MOTEMQ_TEST_WSS + "/mqtt";
    const ws = "ws://127.0.0.1:" + env.MOTEMQ_TEST_WS + "/mqtt";
    assert.equal(await label("连接地址").inputValue(), wss);
    assert.equal(await label("MQTT 协议版本").inputValue(), "5");
    await label("客户端 ID").fill("browser-check");
    const connect = async (value = secret) => {
      await label("MQTT 密码").fill(value);
      await click("连接");
      if (value === secret) await text("已连接").waitFor();
      assert.equal(await label("MQTT 密码").inputValue(), "");
    };
    await connect("wrong");
    await entry(/0x86/).waitFor();
    await connect();
    assert.deepEqual(urls, [wss, wss]);
    await label("主题过滤器").fill("private/#");
    await click("订阅");
    await entry(/SUBACK.*0x87/).waitFor();
    assert.equal(await button("取消订阅").count(), 0);
    await label("主题过滤器").fill("local/+");
    await label("订阅 QoS").selectOption("2");
    await click("订阅");
    await button("取消订阅").waitFor();
    await check("from device");
    await entry(/收到.*local\/sensor.*QoS 1/).getByRole("button", { name: "查看正文" }).click();
    await click("JSON");
    await page.locator(".json-tree").waitFor();
    assert.match(await page.locator(".json-tree").innerText(), /"temp": 24/);
    await click("关闭");
    if (client) {
      await entry(/收到.*local\/warm.*QoS 1/).getByRole("button", { name: "查看正文" }).click();
      await click("JSON");
      await page.locator(".json-tree").waitFor();
      assert.match(await page.locator(".json-tree").innerText(), /"temperature": 24/);
      await page.screenshot({ path: shots + "rule-output.png", fullPage: true });
      await click("关闭");
    }
    await label("发布主题").fill("private/room");
    await label("消息正文").fill("blocked");
    await click("发布");
    await entry(/PUBACK.*0x87/).waitFor();
    await label("发布主题").fill("local/room");
    await label("发布 QoS").selectOption("2");
    await label("正文格式").selectOption("HEX");
    await label("消息正文").fill("FF 0");
    await click("发布");
    await page.getByRole("alert").filter({ hasText: /HEX/ }).waitFor();
    await label("消息正文").fill("00 FF 80");
    await click("发布");
    await entry(/PUBCOMP/).waitFor();
    await check("binary");
    await entry(/收到.*local\/room/).getByRole("button", { name: "查看正文" }).click();
    await page.getByRole("dialog").getByText("00 FF 80").waitFor();
    await click("关闭");
    await page.screenshot({ path: shots + "websocket.png", fullPage: true });
    await page.setViewportSize({ width: 320, height: 800 });
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    await page.screenshot({ path: shots + "websocket-mobile.png", fullPage: true });
    await click("取消订阅");
    await entry(/UNSUBACK/).waitFor();
    await label("发布 QoS").selectOption("0");
    await label("正文格式").selectOption("UTF-8");
    await label("消息正文").fill("");
    await label("保留消息").check();
    await click("发布");
    await page.getByRole("alert").filter({ hasText: "空保留消息" }).waitFor();
    await label("保留消息").uncheck();
    await click("发布");
    await entry(/不确认/).waitFor();
    await check("empty");
    await click("断开");
    await button("连接").waitFor();
    await check("closed");
    await label("连接地址").selectOption(ws);
    await connect();
    await label("发布 QoS").selectOption("1");
    await label("消息正文").fill(" 42 ");
    await click("发布");
    await entry(/PUBACK.*0x00/).waitFor();
    await check("spaces");
    await check("ban");
    await button("连接").waitFor();
    await entry(/DISCONNECT.*0x87/).waitFor();
    await check("unban");
    await trace.bringToFront();
    await traceButton("刷新").click();
    await rows.filter({ hasText: "local/sensor" }).first().waitFor();
    assert.equal(await rows.filter({ hasText: "private/room" }).count(), 0);
    await trace.locator(".trace-task", { hasText: "设备联调" }).click();
    await rows.filter({ hasText: "PUBCOMP" }).first().waitFor();
    await rows.filter({ hasText: "解除封禁" }).first().waitFor();
    await trace.screenshot({ path: shots + "trace.png", fullPage: true });
    await traceLabel("事件类型").selectOption("authorization");
    await rows.filter({ hasText: "0x87" }).first().waitFor();
    assert.equal(await rows.filter({ hasText: "PUBACK" }).count(), 0);
    assert.ok(!(await trace.locator("main").innerText()).includes(secret));
    await trace.setViewportSize({ width: 320, height: 800 });
    assert.ok(await trace.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    await trace.screenshot({ path: shots + "trace-mobile.png", fullPage: true });
    await traceButton("暂停追踪").click();
    await traceButton("恢复追踪").click();
    await traceButton("清空记录").click();
    await traceButton("确认清空").click();
    await trace.getByText("等待匹配的事件", { exact: true }).waitFor();
    await traceButton("删除任务").click();
    await traceButton("确认删除").click();
    await trace.locator(".trace-task", { hasText: "设备联调" }).waitFor({ state: "detached" });
    await page.bringToFront();
    await click("清空记录");
    assert.equal(await history.count(), 0);
    if (!client) {
      const protocol = label("MQTT 协议版本");
      await protocol.selectOption("4");
      await connect("wrong");
      await entry(/CONNACK.*0x04/).waitFor();
      await connect();
      assert.ok(await protocol.isDisabled());
      await check("legacy");
      await label("主题过滤器").fill("local/legacy");
      await click("订阅");
      await button("取消订阅").waitFor();
      await label("发布主题").fill("local/legacy");
      await label("消息正文").fill("old-sensor");
      await click("发布");
      await entry(/收到.*local\/legacy.*QoS 1/).waitFor();
      await click("取消订阅");
      await entry(/PUBACK.*发布已确认/).waitFor();
      await entry(/UNSUBACK.*退订已确认/).waitFor();
      assert.equal(await button("取消订阅").count(), 0);
      await page.evaluate(() => window.scrollTo(0, 0));
      await page.waitForFunction(() => window.scrollY === 0);
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      await page.screenshot({ path: shots + "websocket-311-mobile.png", fullPage: true });
      await page.setViewportSize({ width: 1360, height: 960 });
      await page.waitForFunction(() => window.innerWidth === 1360 && window.scrollY === 0);
      await page.setViewportSize({ width: 1360, height: await page.evaluate(() => document.documentElement.scrollHeight) });
      await page.screenshot({ path: shots + "websocket-311.png", animations: "disabled" });
      await click("断开");
      await check("closed");
      await protocol.selectOption("5");
      await click("清空记录");
    }
    await connect();
    await label("主题过滤器").fill("$share/console/local/#");
    await click("订阅");
    await button("取消订阅").waitFor();
    if (client) {
      console.log("shared");
      const expected = JSON.parse((await replies.next()).value);
      const jobs = history.filter({ hasText: "收到" }).locator("code");
      await jobs.nth(1).waitFor();
      assert.deepEqual((await jobs.allTextContents()).reverse(), expected);
      console.error("Shared subscription verified, browser received", expected.join(", "));
      await page.setViewportSize({ width: 1360, height: 960 });
      await page.evaluate(() => window.scrollTo(0, 0));
      await page.waitForFunction(() => window.scrollY === 0);
      await page.screenshot({ path: shots + "websocket-shared.png", fullPage: true });
    }
    await label("消息正文").fill("private draft");
    await click("退出");
    await text("登录控制台").waitFor();
    await check("closed");
    await login();
    await trace.reload();
    await traceLabel("任务名称").waitFor();
    assert.equal(await trace.locator(".trace-task").count(), 0);
    await trace.close();
    await label("消息正文").waitFor();
    assert.notEqual(await label("消息正文").inputValue(), "private draft");
    assert.equal(await history.count(), 0);
    assert.ok(!await page.evaluate(p => JSON.stringify([localStorage, sessionStorage]).includes(p), secret));
    // A login in another tab replaces the shared session cookie without a reload here.
    await connect();
    await label("消息正文").fill("other session draft");
    const changeSession = async (action, data) => {
      const response = await page.context().request.post(base + "/api/admin/v1/AuthService/" + action,
        { headers: { "X-MoteMQ-Console": "1", Origin: base }, data });
      assert.equal(response.status(), 200);
    };
    await changeSession("Login", { username: "admin", password: env.MOTEMQ_ADMIN_PASSWORD });
    await text("未连接").waitFor({ timeout: 11000 });
    await check("closed");
    assert.equal(await label("消息正文").inputValue(), "");
    assert.equal(await history.count(), 0);
    await connect();
    await changeSession("Logout", {});
    await text("登录控制台").waitFor({ timeout: 11000 });
    await check("closed");
    assert.deepEqual(urls, [wss, wss, ws, ...(client ? [] : [ws, ws]), ws, wss, wss]);
    assert.deepEqual(errors, []);
  } finally {
    control.close();
    await browser.close();
  }
}
main().catch(err => { console.error(err); process.exitCode = 1; });
