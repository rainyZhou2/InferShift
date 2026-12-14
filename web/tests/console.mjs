import { language } from "./language.mjs";
import { centers } from "./centers.mjs";
import { atomicPlans } from "./atomic.mjs";
import { compute } from "./compute.mjs";
import { routing } from "./routing.mjs";
import { insights } from "./insights.mjs";
import { platform } from "./platform.mjs";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const root = fileURLToPath(new URL("../../", import.meta.url));
const port = "4191";
const host = "http://127.0.0.1:" + port;
const lab = spawn(root + "bin/infershift-lab", ["-port", port], {
  cwd: root,
  stdio: "inherit",
});
const exited = once(lab, "exit");
let browser;
try {
  for (let i = 0; i < 70; i++) {
    if (lab.exitCode != null) throw Error("lab failed");
    if (
      await fetch(host)
        .then((r) => r.ok)
        .catch(() => false)
    )
      break;
    await delay(100);
  }
  browser = await chromium.launch({
    executablePath:
      process.env.CHROME_BIN ||
      (process.platform === "darwin"
        ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
        : undefined),
    args: ["--no-proxy-server"],
  });
  const page = await browser.newPage({
    locale: "zh-CN",
    viewport: { width: 1440, height: 960 },
  });
  page.setDefaultTimeout(13000);
  const capture = async (name) => {
    if (process.argv.includes("--screenshots"))
      await page.screenshot({
        path: root + "dist/console-1.0.0-rc.7-" + name + ".png",
        animations: "disabled",
      });
  };
  const errors = [];
  page.on("pageerror", (err) => errors.push(err.message));
  page.on("response", async (r) => {
    if (r.status() >= 400)
      errors.push([r.url(), r.status(), await r.text().catch(() => "")]);
  });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const click = async (name) => button(name).click();
  const visit = async (key) => page.goto(host + "/#" + key);
  const see = async (text) =>
    page.getByText(text, { exact: true }).first().waitFor();
  const change = async (name) => {
    await click(name);
    await click("确认操作");
    await button("确认操作").waitFor({ state: "hidden" });
  };
  try {
    await visit("overview");
    await see("全球资源拓扑");
    assert.equal(await page.locator(".pin").count(), 8);
    await capture("overview");
    await language(browser, host);
    await atomicPlans(browser, host);
    await platform(page, host, capture);
    await visit("overview");
    await click("上海");
    await see("生命周期");
    await click("关闭");
    await click("展开拓扑");
    await see("物理依赖关系");
    await click("放大");
    await click("复位");
    await page.getByLabel("选择资源").selectOption("power-b");
    await capture("topology");
    await visit("alerts");
    await see("告警与通知");
    await capture("alerts");
    await button("确认告警").first().click();
    await see("告警已确认");
    await visit("simulation");
    await click("运行仿真");
    await see("SLO 达标");
    await page.locator(".toast").waitFor({ state: "hidden" });
    await capture("simulation");
    const report = page.waitForEvent("download");
    await click("导出 JSON");
    const stream = await (await report).createReadStream();
    let raw = "";
    for await (const part of stream) raw += part;
    const data = JSON.parse(raw);
    assert.equal(data.Predicted.Logical, 3600);
    assert.equal(data.Cold.ReusedTokens, 0);
    assert.ok(data.Predicted.Delivered > 0);
    await page
      .locator("input[type=file]")
      .setInputFiles(root + "examples/control/arrivals.json");
    const response = page.waitForResponse((r) =>
      r.url().endsWith("/v1/simulations"),
    );
    await click("运行仿真");
    const trace = await (await response).json();
    assert.equal(trace.Predicted.Logical, 7);
    assert.equal(trace.Predicted.Cancelled, 1);
    await visit("plans");
    await click("资源占用");
    await see("物理余量");
    await see("可用余量");
    await see("backbone");
    await page.getByLabel("筛选资源").fill("backbone");
    await page
      .getByRole("dialog")
      .getByRole("button", { name: "关闭" })
      .click();
    await click("新建容量评估");
    await click("提交评估");
    await page.locator("tbody tr").first().click();
    await see("未分配流量与等价模型");
    await click("导出证据");
    await click("关闭");
    await routing(page, host);
    await capture("routing");
    await compute(page, host);
    await capture("models");
    await insights(page, host);
    await capture("costs");
    await centers(page, host, capture);
    await visit("clusters");
    await click("接入集群");
    for (const [name, value] of Object.entries({
      name: "杭州",
      id: "hz-1",
      region: "cn-east",
      pool: "hz-p",
      lat: "30.25",
      lon: "120.16",
    })) {
      await page.locator('input[name="' + name + '"]').fill(value);
    }
    await click("保存");
    await page.locator("tbody tr").filter({ hasText: "hz-1" }).click();
    await click("编辑配置");
    await page.locator('input[name="name"]').fill("杭州二期");
    await click("保存");
    await see("杭州二期 · hz-1");
    await see("已确认");
    await change("启用集群");
    await change("开始排空");
    await change("进入维护");
    await change("退役集群");
    await page.locator("dialog .chip.RETIRED").waitFor();
    await click("关闭");

    await visit("checks");
    await see("运行条件自检");
    await page.setViewportSize({ width: 390, height: 844 });
    await visit("overview");
    await see("全球资源拓扑");
    assert.ok(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    );
    await page.locator(".toast").waitFor({ state: "hidden" });
    await capture("mobile");
    assert.deepEqual(errors, []);
    console.log(
      "Console passed: map, alerts, simulation, evidence, lifecycle, routing, models, insights, incidents, workflows, governance, readiness and mobile.",
    );
  } catch (err) {
    console.error(errors, (await page.locator("body").innerText()).slice(-700));
    throw err;
  }
} finally {
  await browser?.close();
  lab.kill("SIGTERM");
  await exited;
}
