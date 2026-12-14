import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";

export async function centers(page, host, capture) {
  const visit = (key) => page.goto(host + "/#" + key);
  const see = (text) => page.getByText(text, { exact: true }).first().waitFor();
  const click = (name) =>
    page.getByRole("button", { name, exact: true }).click();
  await visit("organization");
  for (const [id, name, owner] of [
    ["science", "研发中心", ""],
    ["sandbox", "沙箱项目", "alice"],
  ]) {
    await click("新增单元");
    await page.getByLabel("单元标识").fill(id);
    await page.getByLabel("单元名称").fill(name);
    if (owner) {
      await page.getByLabel("上级组织").selectOption("science");
      await page.getByLabel("初始管理员").fill(owner);
    }
    await click("保存单元");
    await see(name);
  }
  await page.reload();
  await see("沙箱项目");
  await see("alice");
  await capture("organization");
  await visit("partitions");
  await click("复核当前快照");
  await see("unverified-topology");
  const scale = fileURLToPath(new URL("../../bin/scale", import.meta.url));
  const frozen = execFileSync(scale, ["-dump"], { maxBuffer: 8 << 20 });
  const cli = JSON.parse(execFileSync(scale, [], { encoding: "utf8" }));
  const history = host + "/v1/insights/partitions";
  const interruptHistory = (route) =>
    route.request().method() === "GET" ? route.abort() : route.continue();
  await page.route(history, interruptHistory);
  await page.getByLabel("冻结输入").setInputFiles({
    name: "frozen.json",
    mimeType: "application/json",
    buffer: frozen,
  });
  await click("复核导入文件");
  await page.getByRole("alert").waitFor();
  await page.unroute(history, interruptHistory);
  const reportDownload = page.waitForEvent("download");
  await click("导出复核报告");
  let report = "";
  for await (const part of await (await reportDownload).createReadStream())
    report += part;
  const parsed = JSON.parse(report);
  assert.equal(parsed.ResultDigest, cli.ResultDigest);
  assert.equal(parsed.FrozenDigest, cli.FrozenDigest);
  assert.equal(parsed.Shards, cli.Shards);
  await page.reload();
  await see("CANDIDATE");
  await capture("partitions");
  await visit("budget");
  await click("新增成本中心");
  await page.getByLabel("中心标识").fill("training");
  await page.getByLabel("预算上限（元）").fill("100");
  await page.getByLabel("计费集群").selectOption({ index: 0 });
  await click("保存预算");
  await see("training");
  await click("登记账单");
  await page.getByLabel("账单行号").fill("bill-001");
  await page.getByLabel("算力费（元）").fill("120");
  await click("提交账单");
  await see("已超预算");
  await see("bill-001");
  await capture("budget");
  await visit("drills");
  await click("开始演练");
  await see("演练结束");
  await page.reload();
  await see("演练结束");
  await page.getByLabel("最近演练").waitFor();
  const download = page.waitForEvent("download");
  await click("导出演练记录");
  const stream = await (await download).createReadStream();
  let raw = "";
  for await (const part of stream) raw += part;
  const data = JSON.parse(raw);
  assert.ok(data.Records.length > 0);
  assert.ok(
    data.Records.every(
      (v) => v.Result?.Predicted.Logical > 0 && v.Result?.TraceHash,
    ),
  );
  await capture("drills");
}
