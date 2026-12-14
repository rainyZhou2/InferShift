import assert from "node:assert/strict";

export async function insights(page, host) {
  const visit = (key) => page.goto(host + "/#" + key);
  const see = (text) => page.getByText(text, { exact: true }).first().waitFor();
  const button = (name) => page.getByRole("button", { name, exact: true });
  await visit("experiments");
  await button("新建实验").click();
  await page.getByLabel("到达模式").selectOption("burst");
  const trafficClass = await page.locator('select[name="Class"]').inputValue();
  await page.locator('input[name="Traffic"]').setInputFiles({
    name: "protected.json",
    mimeType: "application/json",
    buffer: Buffer.from(
      JSON.stringify([
        {
          Class: trafficClass,
          Protected: true,
          Trace: [{ AtMS: 100, Input: 1, Output: 1, CancelMS: 120 }],
        },
      ]),
    ),
  });
  const sub = page.waitForResponse(
    (r) =>
      r.url().endsWith("/v1/insights/jobs") && r.request().method() === "POST",
  );
  await button("提交实验").click();
  const submitted = await sub;
  assert.equal(submitted.status(), 202);
  await see("策略对比");
  const download = page.waitForEvent("download");
  await button("导出实验").click();
  const stream = await (await download).createReadStream();
  let raw = "";
  for await (const part of stream) raw += part;
  const result = JSON.parse(raw);
  assert.equal(result.Input.Workload, "burst");
  assert.equal(result.Report.Runs.length, 4);
  await see("分组覆盖");
  for (const run of result.Report.Runs) {
    const group = run.Groups["protected/" + trafficClass];
    assert.equal(group.Logical, 1);
    assert.equal(group.Delivered, 0);
    assert.equal(run.Groups[trafficClass].Logical, 1200);
  }
  assert.equal(
    result.Report.Runs.find((v) => v.Strategy === "cold").ReusedTokens,
    0,
  );
  await visit("metrics");
  await see("时延与吞吐");
  await page.getByLabel("历史范围").selectOption("168");
  await see("按小时聚合");
  await visit("forecast");
  await see("扩容建议");
  await page.getByLabel("预测跨度").selectOption("60");
  await see("留出误差");
  await visit("costs");
  await see("模型分摊");
  await page.getByLabel("账期").selectOption("7");
  await see("model-1");
  await button("调整单价").click();
  await page.getByLabel("单卡每小时（元）").fill("18");
  await button("保存单价").click();
  await see("单价已更新");
}
