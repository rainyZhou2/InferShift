import assert from "node:assert/strict";
export async function platform(page, host, capture) {
  const visit = (k) => page.goto(host + "/#" + k);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const see = (text) => page.getByText(text, { exact: true }).first().waitFor();
  await failedRefresh(page, host);
  await approvalRoles(page, host);
  await visit("incidents");
  await button("诊断").first().click();
  await see("事件时间线");
  await page.getByLabel("跟进行动").fill("复核首 Token 时延");
  await button("保存复盘").click();
  await see("复盘已保存");
  await button("关闭").click();
  await button("历史归档").click();
  await page
    .getByRole("row")
    .filter({ hasText: "修订 1" })
    .getByRole("button", { name: "查看复盘" })
    .first()
    .click();
  assert.equal(
    await page.getByLabel("跟进行动").inputValue(),
    "复核首 Token 时延",
  );
  await button("关闭").click();
  await capture("incidents");
  await visit("workflows");
  await button("新建工作流").click();
  await page.getByLabel("流程名称").fill("每日体检");
  await retryLostResponse(page, host + "/v1/workflows", button("保存流程"));
  await page.getByRole("row").filter({ hasText: "每日体检" }).waitFor();
  assert.equal(
    await page.getByRole("row").filter({ hasText: "每日体检" }).count(),
    1,
  );
  await button("立即运行").click();
  await see("已完成");
  await button("执行详情").first().click();
  await see("执行时间线");
  const file = page.waitForEvent("download");
  await button("导出步骤证据").first().click();
  const source = await (await file).createReadStream();
  let body = "";
  for await (const chunk of source) body += chunk;
  const evidence = JSON.parse(body);
  assert.equal(evidence.Evidence.Kind, "CHECK");
  assert.equal(evidence.Sample.At, evidence.Evidence.SampleAt);
  await button("关闭").click();
  await missingBinding(page, host);
  await capture("workflows");
  await visit("access");
  await button("编辑项目").click();
  await page.getByLabel("项目名称").fill("推理平台");
  await button("保存项目").click();
  await see("推理平台");
  await button("签发凭据").click();
  await page.getByLabel("服务身份").fill("bot");
  await page.getByLabel("客户端证书摘要").fill("sha256:" + "f".repeat(64));
  await retryLostResponse(page, host + "/v1/access/keys", button("确认签发"));
  const token = await page.getByLabel("一次性凭据").inputValue();
  assert.match(token, /^isk\.team\.chat-prod\..+\.[a-f0-9]{64}$/);
  await button("关闭").click();
  assert.equal(await button("吊销").count(), 1);
  await button("吊销").click();
  await button("确认吊销").click();
  await see("已吊销");
  await capture("access");
  await notificationChannels(page, host);
  await visit("activity");
  await see("/v1/access/keys");
  await page.getByLabel("检索条件").fill("/v1/workflows");
  await button("检索").click();
  await see("/v1/workflows");
  await capture("activity");
}

export async function notificationChannels(page, host) {
  const path = host + "/v1/channels*";
  await page.route(path, async (route) => {
    const response = await route.fetch();
    const data = await response.json();
    data.Channels.push({
      ID: "oncall",
      Kind: "pagerduty",
      Level: "critical",
      Paused: false,
      Version: 1,
    });
    await route.fulfill({ response, json: data });
  });
  try {
    await page.goto(host + "/#channels");
    await page.getByText("投递队列", { exact: true }).waitFor();
    await page.getByText("PagerDuty · oncall", { exact: true }).waitFor();
    await page.getByLabel("通知通道筛选").selectOption("oncall");
    await page.getByText("仅严重告警 · 已启用", { exact: true }).waitFor();
  } finally {
    await page.unroute(path);
  }
}

async function retryLostResponse(page, path, button) {
  const bodies = [];
  const handler = async (route) => {
    bodies.push(route.request().postData());
    const result = await route.fetch();
    assert.equal(result.status(), 200);
    if (bodies.length === 1) return route.abort();
    await route.fulfill({ response: result });
  };
  await page.route(path, handler);
  await button.click();
  await page.getByRole("dialog").getByRole("alert").waitFor();
  await button.click();
  await button.waitFor({ state: "hidden" });
  await page.unroute(path, handler);
  assert.equal(bodies.length, 2);
  assert.equal(bodies[1], bodies[0]);
}

async function failedRefresh(page, host) {
  const stream = await page.context().browser().newPage({ locale: "zh-CN" });
  stream.setDefaultTimeout(12000);
  let reads = 0;
  const cursors = [];
  try {
    await stream.route(host + "/v1/console", async (route) => {
      if (++reads === 1)
        return route.fulfill({ status: 503, json: { code: "unavailable" } });
      const response = await route.fetch();
      const json = await response.json();
      if (reads === 2) json.Next = json.Clusters[0].ID;
      json.Clusters.forEach((c) => {
        c.Region = "same";
      });
      await route.fulfill({ response, json });
    });
    await stream.route(host + "/v1/fleet?*", (route) =>
      route.fulfill({ status: 503, json: { code: "unavailable" } }),
    );
    await stream.route(host + "/v1/stream", async (route) => {
      cursors.push(route.request().headers()["last-event-id"]);
      const body =
        cursors.length === 1
          ? "id: 77\nevent: refresh\ndata: 1\n\n"
          : "event: pulse\ndata: 2\n\n";
      await route.fulfill({
        status: 200,
        contentType: "text/event-stream",
        body,
      });
    });
    const reconnect = stream.waitForRequest(
      (req) => req.url() === host + "/v1/stream" && cursors.length > 0,
    );
    await stream.goto(host + "/#overview");
    assert.notEqual((await reconnect).headers()["last-event-id"], "77");
    await stream.getByText("全球资源拓扑", { exact: true }).waitFor();
    assert.ok(reads >= 3);
    await stream.route(host + "/v1/checks?*", async (route) => {
      const response = await route.fetch();
      const board = await response.json();
      board.JobsReady = true;
      board.Plans = [
        {
          ID: "expired",
          State: "COMMITTED",
          AgeSec: 10,
          ReadbackSec: 1,
          Window: "FRESH",
          Routes: 1,
          Covered: 1,
          Regional: true,
          Serving: true,
          VerifiedUntil: board.At,
        },
      ];
      await route.fulfill({ response, json: board });
    });
    await stream.goto(host + "/#checks");
    const regions = stream
      .locator(".checklist .between")
      .filter({ hasText: "区域观测" });
    await regions.getByText("未满足", { exact: true }).waitFor();
    await stream.getByText("任务进度", { exact: true }).waitFor();
    await stream
      .locator(".checklist .between")
      .filter({ hasText: "业务接流" })
      .getByText("未满足", { exact: true })
      .waitFor();
    await stream
      .locator("tr")
      .filter({ hasText: "expired" })
      .getByText("未核验")
      .waitFor();
  } finally {
    await stream.close();
  }
}

async function missingBinding(page, host) {
  const isolated = await page.context().browser().newPage({ locale: "zh-CN" });
  isolated.setDefaultTimeout(5000);
  try {
    await isolated.route(host + "/v1/workflows?*", async (route) => {
      const response = await route.fetch();
      const board = await response.json();
      Object.assign(board.Recipes[0], {
        Steps: [{ Kind: "HOLD", When: "ALWAYS", DelaySec: 0 }],
        Plan: "unavailable-plan",
        CanRequestHold: false,
      });
      await route.fulfill({ response, json: board });
    });
    await isolated.goto(host + "/#workflows");
    await isolated
      .getByRole("button", { name: "编辑", exact: true })
      .first()
      .waitFor();
    assert.equal(
      await isolated.getByRole("button", { name: "申请一次性冻结" }).count(),
      0,
    );
    await isolated
      .getByRole("button", { name: "编辑", exact: true })
      .first()
      .click();
    assert.equal(
      await isolated.getByLabel("绑定计划").inputValue(),
      "unavailable-plan",
    );
    assert.ok(
      await isolated.getByRole("button", { name: "保存流程" }).isDisabled(),
    );
  } finally {
    await isolated.close();
  }
}

async function approvalRoles(page, host) {
  const approval = await page.context().browser().newPage({ locale: "zh-CN" });
  approval.setDefaultTimeout(7000);
  const recipe = {
    Name: "隔离复核",
    Version: 1,
    Target: "east",
    Steps: [{ Kind: "DRAIN" }],
  };
  const run = {
    ID: "run-1",
    Recipe: recipe,
    Index: 0,
    State: "APPROVAL",
    Owner: { Subject: "owner" },
    Version: 2,
    Created: 1000,
    Due: 1900,
    Deadline: 86400,
    Digest: "sha256:" + "f".repeat(64),
    History: [],
    Evidence: [],
  };
  let posted,
    user = "owner";
  try {
    await approval.route(host + "/v1/console", async (route) => {
      const response = await route.fetch(),
        json = await response.json();
      json.Environment = "control";
      json.Now = 1100;
      json.User = { ...json.User, Role: "approver", Subject: user };
      await route.fulfill({ response, json });
    });
    await approval.route(host + "/v1/stream", (route) =>
      route.fulfill({
        status: 200,
        contentType: "text/event-stream",
        body: "event: refresh\nid: 1\ndata: 1100\n\nevent: pulse\ndata: 1100\n\n",
      }),
    );
    await approval.route(host + "/v1/workflows*", async (route) => {
      const req = route.request();
      if (req.method() === "POST") {
        posted = { body: req.postDataJSON(), headers: req.headers() };
        run.State = "AUTHORIZED";
        run.Version = 3;
        return route.fulfill({ json: { ID: run.ID } });
      }
      await route.fulfill({ json: { Recipes: [], Runs: [run], Next: "" } });
    });
    const approve = approval.getByRole("button", { name: "批准当前步骤" });
    await approval.goto(host + "/#workflows");
    await approval.getByRole("button", { name: "执行详情" }).click();
    assert.equal(await approve.count(), 0);
    user = "reviewer";
    await approval.reload();
    await approval.getByRole("button", { name: "执行详情" }).click();
    await approve.click();
    await approve.waitFor({ state: "hidden" });
    assert.equal(posted.body.Action, "APPROVE");
    assert.equal(posted.body.Digest, run.Digest);
    assert.equal(posted.body.Version, 2);
    assert.equal(posted.headers["if-match"], '"2"');
    assert.equal(posted.headers["idempotency-key"], posted.body.RequestID);
    Object.assign(run, {
      State: "APPROVAL",
      Protection: {
        Author: "operator",
        Generation: 2,
        RuleVersion: 1,
        Until: 1200,
        Decision: run.Digest,
      },
      Recipe: {
        ...recipe,
        Trigger: "ALARM",
        Signal: "OFFLINE",
        Plan: "pilot",
        Steps: [{ Kind: "HOLD", When: "CRITICAL" }],
      },
    });
    await approval.reload();
    await approval.getByRole("button", { name: "执行详情" }).click();
    assert.equal(await approve.count(), 0);
    const confirmHold = approval.getByRole("button", {
      name: "批准一次性冻结",
    });
    await confirmHold.click();
    await confirmHold.waitFor({ state: "hidden" });
    assert.equal(posted.body.Action, "APPROVE_HOLD");
    assert.equal(posted.body.Digest, run.Digest);
    assert.equal(posted.body.Version, 3);
  } finally {
    await approval.close();
  }
}
