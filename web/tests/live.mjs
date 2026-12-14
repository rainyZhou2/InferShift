import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const [origin, credentials, scenario] = process.argv.slice(2);
assert.match(origin, /^https:\/\/127\.0\.0\.1:\d+$/);
const secret = [];
for await (const chunk of process.stdin) secret.push(chunk);
const token = Buffer.concat(secret).toString().trim();
const browser = await chromium.launch({
  executablePath:
    process.env.CHROME_BIN ||
    (process.platform === "darwin"
      ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
      : undefined),
  args: ["--no-proxy-server"],
});
try {
  const context = await browser.newContext({
    locale: "zh-CN",
    ignoreHTTPSErrors: true,
    clientCertificates: [
      {
        origin,
        certPath: credentials + "/tls.crt",
        keyPath: credentials + "/tls.key",
      },
    ],
  });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  if (scenario === "partitions") await partitions(page);
  else if (scenario === "telemetry") await telemetry(page);
  else if (scenario === "approval") await approve(page);
  else if (scenario === "settled") await settled(page);
  else throw Error("Unknown scenario");
  assert.deepEqual(errors, []);
  await context.close();
} finally {
  await browser.close();
}

async function login(page) {
  await page.getByLabel("访问令牌").fill(token);
  await page.getByRole("button", { name: "登录" }).click();
}

async function download(page, name) {
  const pending = page.waitForEvent("download");
  await page.getByRole("button", { name }).click();
  return JSON.parse(readFileSync(await (await pending).path(), "utf8"));
}

async function partitions(page) {
  const scale = fileURLToPath(new URL("../../bin/scale", import.meta.url));
  const frozen = execFileSync(scale, ["-dump"], { maxBuffer: 8 << 20 });
  const cli = JSON.parse(execFileSync(scale, [], { encoding: "utf8" }));
  await page.goto(origin + "/#partitions");
  await login(page);
  await page.getByLabel("冻结输入").setInputFiles({
    name: "frozen.json",
    mimeType: "application/json",
    buffer: frozen,
  });
  const pending = page.waitForResponse(
    (res) =>
      res.url() === origin + "/v1/insights/partitions" &&
      res.request().method() === "POST",
  );
  await page.getByRole("button", { name: "复核导入文件" }).click();
  const res = await pending;
  assert.equal(res.status(), 200);
  const report = await res.json();
  assert.equal(res.request().headers()["idempotency-key"], report.RequestID);
  assert.equal(report.FrozenDigest, cli.FrozenDigest);
  assert.equal(report.ResultDigest, cli.ResultDigest);
  assert.equal(report.Pools, 2000);
  assert.equal(report.Shards, 100);
  await page.getByText(report.ResultDigest, { exact: false }).waitFor();
  assert.ok(
    (await page.locator("main").innerText()).includes(report.FrozenDigest),
  );
  assert.deepEqual(await download(page, "导出复核报告"), report);
  await page.reload();
  await login(page);
  assert.deepEqual(await download(page, "导出复核报告"), report);
  await page.goto(origin + "/#drills");
  await page.getByText("演练结束", { exact: true }).waitFor();
  const drill = await download(page, "导出演练记录");
  assert.equal(drill.RequestID, "recover");
  assert.deepEqual(
    drill.Records.map((r) => r.Domain),
    ["idc-a", "power-c"],
  );
  assert.ok(drill.Records.every((r) => r.Result.Predicted.Logical === 1050));
  assert.ok(
    drill.Records.every(
      (r) =>
        r.Result.Predicted.Delivered > 0 && r.Result.Predicted.TPOT99 === 0,
    ),
  );
  assert.doesNotMatch(await page.locator("main table").innerText(), /\b0 ms\b/);
}

async function telemetry(page) {
  await page.goto(origin + "/#clusters");
  const next = page.waitForResponse((r) =>
    r.url().startsWith(origin + "/v1/fleet?after="),
  );
  await login(page);
  await page.getByRole("button", { name: "集群末页" }).click();
  assert.equal((await (await next).json()).Clusters.length, 2);
  const row = (name) => page.getByRole("row").filter({ hasText: name });
  assert.match(await row("site-127").innerText(), /300 ms/);
  assert.match(await row("site-129").innerText(), /缺测/);
  const details = page.getByRole("dialog");
  for (const [name, ttft, tpot] of [
    ["site-127", "300 ms", "25 ms"],
    ["site-128", "231 ms", "不适用"],
    ["site-129", "缺测", "缺测"],
  ]) {
    await row(name).click();
    for (const [label, expected] of [
      ["TTFT P99", ttft],
      ["TPOT P99", tpot],
    ]) {
      const value = details.locator(".facts > div").filter({ hasText: label });
      assert.equal(await value.locator("b").innerText(), expected);
    }
    await details.getByRole("button", { name: "关闭" }).click();
  }
  await page.goto(origin + "/#incidents");
  const alert = row("时延观测缺失");
  assert.match(await alert.innerText(), /17 RPS/);
  await alert.getByRole("button", { name: "诊断" }).click();
  await details.getByText("导出复盘").waitFor();
  assert.doesNotMatch(await details.innerText(), /\b0 ms\b/);
  await details.getByRole("button", { name: "关闭" }).click();
  await page.goto(origin + "/#checks");
  await page.getByText("占用计划核验", { exact: true }).waitFor();
  const result = await download(page, "导出本页检查");
  for (const [name, expected] of [
    ["输入快照", /未发布/],
    ["告警处置", /1 条/],
    ["执行配置", /未开启|未确认/],
  ]) {
    const entry = result.checks.find((v) => v[0] === name);
    assert.equal(entry[1], false);
    assert.match(entry[2], expected);
  }
  await centers(page);
}

async function centers(page) {
  // Clusters, incidents and checks have been exercised above. This tenant has
  // no inventory, published snapshot or deployment, so empty states matter.
  const screens = [
    ["overview", "全球资源拓扑"],
    ["onboarding", "授权新集群", "compute/permits"],
    ["topology", "尚未发布依赖图"],
    ["resources", "算力清单", "compute"],
    ["models", "模型仓库", "compute"],
    ["market", "项目模型市场", "compute"],
    ["routing", "调度历史", "routing/"],
    ["metrics", "归档明细", "insights/history"],
    ["simulation", "请先发布带有标定信息的快照"],
    ["experiments", "请先发布带标定的快照。", "insights/jobs"],
    ["forecast", "扩容建议", "insights/forecast"],
    ["partitions", "分片容量复核", "insights/partitions"],
    ["plans", "容量评估与预留"],
    ["drills", "尚无演练记录或可用业务快照", "insights/drills"],
    ["alerts", "告警与通知"],
    ["workflows", "执行记录", "workflows"],
    ["channels", "投递队列", "channels"],
    ["costs", "集群费用", "insights/costs"],
    ["budget", "组织与项目预算", "insights/budget"],
    ["organization", "新增单元", "organization"],
    ["access", "API 凭据", "access"],
    ["activity", "操作记录", "activity"],
  ];
  const image = "registry.invalid/embedding@sha256:" + "a".repeat(64);
  for (const [key, content, endpoint] of screens) {
    const response =
      endpoint &&
      page.waitForResponse(
        (r) => new URL(r.url()).pathname === "/v1/" + endpoint,
      );
    await page.goto(origin + "/#" + key);
    if (response) assert.equal((await response).status(), 200, endpoint);
    await page
      .locator("main")
      .getByText(content, { exact: true })
      .first()
      .waitFor();
    if (key === "models") {
      await page.getByRole("button", { name: "登记版本" }).click();
      await page.getByLabel("模型标识").fill("embedding");
      await page.getByLabel("版本号").fill("v1");
      await page.getByLabel("镜像地址").fill(image);
      await page.getByRole("button", { name: "确认登记" }).click();
      await page.getByRole("cell", { name: "embedding" }).waitFor();
    }
    if (key === "market") {
      await page.getByLabel("搜索模型市场").fill("embedding");
      await page.getByText("镜像与制品摘要").click();
      await page.getByText(image, { exact: true }).waitFor();
      await page.getByText("当前阶段无匹配资源").waitFor();
      assert.ok(
        await page
          .getByRole("button", { name: "部署 embedding / v1" })
          .isDisabled(),
      );
    }
  }
}

async function approve(page) {
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.goto(origin + "/#workflows");
  await login(page);
  await button("执行详情").click();
  const result = page.waitForResponse(
    (r) =>
      r.url() === origin + "/v1/workflows" && r.request().method() === "POST",
  );
  await button("批准当前步骤").click();
  const response = await result;
  assert.equal(response.status(), 200);
  const posted = response.request().postDataJSON();
  assert.equal(posted.Action, "APPROVE");
  assert.match(posted.Digest, /^sha256:[0-9a-f]{64}$/);
  assert.equal(
    response.request().headers()["if-match"],
    '"' + posted.Version + '"',
  );
  await button("批准当前步骤").waitFor({ state: "hidden" });
}

async function settled(page) {
  const [id, expectedCount, ingressCount, lastRoute] = process.argv.slice(5);
  const count = Number(expectedCount);
  page.setDefaultTimeout(18000);
  const failures = [];
  page.on("response", (r) => {
    // Before the login form appears, the initial anonymous probe returns 401.
    if (
      r.status() >= 400 &&
      !(r.status() === 401 && !r.request().headers().authorization)
    )
      failures.push([new URL(r.url()).pathname, r.status()]);
  });
  try {
    await page.goto(origin + "/#plans");
    await login(page);
    await page
      .getByRole("button", { name: id.slice(0, 12), exact: true })
      .click();
    const group = page.getByLabel("跨分片原子授权");
    await group
      .getByText(
        new RegExp(
          ingressCount +
            " 个入口.*" +
            count.toLocaleString("en-US") +
            " 条路径",
        ),
      )
      .waitFor();
    assert.equal(await group.getByText(/整组许可有效至/).count(), 0);
    await page.getByLabel("筛选入口回执").fill(lastRoute);
    await page.getByRole("cell", { name: lastRoute, exact: true }).waitFor();
    assert.ok((await page.locator("dialog tbody tr").count()) <= 100);
    const plan = await download(page, "导出证据");
    const receipts = await download(page, "导出入口回执");
    assert.equal(plan.d.steps[0].limits.length, count);
    assert.equal(plan.proof.AtomicShards.length, Number(ingressCount));
    assert.equal(receipts.Plan, id);
    assert.equal(receipts.State, "REVOKED");
    assert.equal(receipts.Reserved, false);
    assert.equal(receipts.Entries.length, count);
    assert.equal(new Set(receipts.Entries.map((row) => row.Route)).size, count);
    assert.ok(
      receipts.Entries.every(
        (row) => row.Status === "DRAINED" && row.IntentRPS === 0,
      ),
    );
    assert.deepEqual(failures, []);
  } catch (err) {
    console.error(
      "HTTP failures",
      failures.slice(0, 8),
      "console",
      (await page.locator("body").innerText()).slice(-420),
    );
    throw err;
  }
}
