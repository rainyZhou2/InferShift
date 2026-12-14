import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";

function hash(value) {
  const raw = JSON.stringify(value, (_, object) =>
    object && typeof object === "object" && !Array.isArray(object)
      ? Object.fromEntries(
          Object.entries(object).sort(([a], [b]) =>
            a < b ? -1 : a > b ? 1 : 0,
          ),
        )
      : object,
  );
  return "sha256:" + createHash("sha256").update(raw).digest("hex");
}

function evidence(shards) {
  const Cells = Object.fromEntries(shards.map((v) => [v.Ingress, v.Routes]));
  const Charges = {};
  for (const shard of shards)
    for (const [name, n] of Object.entries(shard.Charges))
      Charges[name] = (Charges[name] ?? 0) + n;
  return { AtomicShards: shards, Cells, Charges };
}

function receipts(limits, group) {
  return limits.map((l, i) => ({
    Route: [l.ingress, l.pool, l.trafficClass].join("/"),
    GrantID: "ticket-" + i,
    Status: "LEASED",
    Seq: 2,
    IntentRPS: l.incrementRps,
    Observed: {
      Group: group,
      LeaseUntil: 1110,
      Frozen: false,
      Drained: false,
      Active: 0,
      Digest: hash(["receipt", i]),
      Limit: l,
    },
  }));
}

export async function atomicPlans(browser, host) {
  const page = await browser.newPage({ locale: "zh-CN" });
  page.setDefaultTimeout(6500);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const mode = page.getByLabel("运行模式");
  const atomic = page.getByRole("checkbox", { name: "跨分片原子授权" });
  const digest = (s) => "sha256:" + s.repeat(64);
  const decision = {
    ...JSON.parse(
      readFileSync(new URL("../../examples/decision.json", import.meta.url)),
    ),
    mode: "Guarded",
    atomicDigest: digest("1"),
  };
  const shards = [
    {
      Ingress: "edge-b",
      Routes: ["edge-b/chat-b/interactive"],
      Charges: { backbone: 24 },
      Digest: digest("2"),
    },
    {
      Ingress: "edge-c",
      Routes: ["edge-c/chat-c/interactive"],
      Charges: { backbone: 32 },
      Digest: digest("3"),
    },
  ];
  let proof = evidence(shards);
  decision.atomicDigest = hash(shards);
  decision.proof = hash(proof);
  const plan = {
    ID: decision.planId,
    RequestID: decision.requestId,
    Mode: "Guarded",
    State: "PROPOSED",
    Requester: "owner",
    Version: 4,
    Created: 1000,
    Demand: 100,
  };
  const user = {
    Scope: decision.scope,
    Tenant: "team",
    Role: "sre",
    Subject: "owner",
  };
  const catalog = {
    Guarded: true,
    Demand: 100,
    Graph: { "idc-a": [] },
    Pools: [
      { ID: "idc-a", Ingress: "edge-b" },
      { ID: "idc-c", Ingress: "edge-c" },
    ],
    Manifest: {
      Snapshot: decision.snapshot,
      Policy: decision.policy,
      Calibration: decision.calibration,
      Revision: 4,
    },
  };
  const execution = {
    Plan: plan.ID,
    At: 1100,
    ObservedAt: 0,
    Group: "",
    Reserved: false,
    Windows: 0,
    LastWindow: 0,
    Entries: [],
    AtomicDigest: decision.atomicDigest,
  };
  const posts = [],
    errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  let clusters = [];
  const record = (route) => {
    const req = route.request();
    posts.push({ body: req.postDataJSON(), headers: req.headers() });
    return route.fulfill({ status: 202, json: {} });
  };
  try {
    await page.route(host + "/v1/console", (route) =>
      route.fulfill({
        json: {
          Now: 1100,
          Environment: "control",
          Freshness: 30,
          Next: "",
          User: user,
          Clusters: clusters,
          Plans: [plan],
          Catalog: catalog,
        },
      }),
    );
    await page.route(host + "/v1/stream", (route) =>
      route.fulfill({
        contentType: "text/event-stream",
        body: "event: refresh\nid: 1\ndata: 1100\n\n",
      }),
    );
    await page.route(host + "/v1/insights/partitions", (route) =>
      route.fulfill({ json: [] }),
    );
    await page.route(host + "/v1/evaluations", record);
    await page.route(host + "/v1/decisions/" + plan.RequestID, (route) =>
      route.fulfill({
        json: decision,
        headers: {
          ETag: '"' + plan.Version + '"',
          "Plan-Digest": hash(decision),
          "Plan-State": plan.State,
        },
      }),
    );
    await page.route(host + "/v1/evidence/*", (route) =>
      proof
        ? route.fulfill({ json: proof })
        : route.fulfill({ status: 503, json: { code: "unavailable" } }),
    );
    const base = host + "/v1/plans/" + plan.ID;
    await page.route(base + "/execution", (route) =>
      route.fulfill({ json: { ...execution, State: plan.State } }),
    );
    await page.route(base + "/transitions", record);
    await page.goto(host + "/#partitions");
    await button("前往评估与审批").click();
    assert.equal(posts.length, 0);
    await button("新建容量评估").click();
    assert.equal(await atomic.count(), 0);
    await mode.selectOption("Guarded");
    assert.ok(await atomic.isDisabled());
    catalog.AtomicShards = true;
    await page.reload();
    await button("新建容量评估").click();
    await mode.selectOption("Guarded");
    assert.ok(!(await atomic.isChecked()));
    await page.locator('[name="replaces"]').fill("old-plan");
    assert.ok(await atomic.isDisabled());
    await page.locator('[name="replaces"]').clear();
    await atomic.check();
    assert.ok(await page.locator('[name="replaces"]').isDisabled());
    await mode.selectOption("Replay");
    await button("提交评估").click();
    await button("提交评估").waitFor({ state: "hidden" });
    assert.equal("atomicShards" in posts[0].body, false);
    await button("新建容量评估").click();
    await mode.selectOption("Guarded");
    await atomic.check();
    await button("提交评估").click();
    await button("提交评估").waitFor({ state: "hidden" });
    assert.equal(posts[1].body.atomicShards, true);
    assert.equal(posts[1].body.mode, "Guarded");
    assert.equal(posts[1].body.snapshot, decision.snapshot);
    assert.equal("replaces" in posts[1].body, false);
    assert.equal(posts[1].headers["idempotency-key"], posts[1].body.requestId);

    user.Role = "approver";
    await page.reload();
    await button(plan.ID).click();
    await page.getByText(decision.atomicDigest, { exact: true }).waitFor();
    assert.equal(await button("批准").count(), 0);
    user.Subject = "reviewer";
    proof = { AtomicShards: shards.slice(0, 1) };
    await page.reload();
    await button(plan.ID).click();
    await page.getByText("缺少完整的分片证据").waitFor();
    assert.equal(await button("批准").count(), 0);
    for (const broken of [
      evidence([shards[0], shards[0]]),
      evidence([
        shards[0],
        { ...shards[1], Routes: ["edge-c/other/interactive"] },
      ]),
      { ...evidence(shards), Charges: { backbone: 55 } },
      { ...evidence(shards), Cells: {} },
      evidence([shards[0], { ...shards[1], Digest: digest("a") }]),
    ]) {
      proof = broken;
      await page.reload();
      await button(plan.ID).click();
      await button("导出证据").waitFor();
      assert.equal(await button("批准").count(), 0);
      await page.getByText("缺少完整的分片证据").waitFor();
    }
    proof = evidence(shards);
    await page.reload();
    await button(plan.ID).click();
    const group = page.getByRole("region", { name: "跨分片原子授权" });
    for (const shard of shards) {
      await group.getByText(shard.Ingress, { exact: true }).click();
      await group.getByText(shard.Digest, { exact: true }).waitFor();
      await group.getByText(shard.Routes[0], { exact: true }).waitFor();
    }
    assert.equal(await group.getByText("backbone", { exact: true }).count(), 2);
    await button("批准").click();
    await button("确认批准").click();
    await button("确认批准").waitFor({ state: "hidden" });
    assert.equal(posts[2].body.action, "APPROVE");
    assert.equal(posts[2].body.planDigest, hash(decision));
    assert.equal(posts[2].body.evidence, decision.proof);
    assert.equal(posts[2].headers["if-match"], '"4"');
    user.Role = "executor";
    user.Subject = "executor";
    for (const [state, label, action] of [
      ["APPROVED", "预留资源", "RESERVE"],
      ["RESERVED", "执行首步", "APPLY"],
    ]) {
      plan.State = state;
      plan.Version++;
      await page.reload();
      await button(plan.ID).click();
      await button(label).click();
      await button("确认" + label).click();
      await button("确认" + label).waitFor({ state: "hidden" });
      const last = posts.at(-1);
      assert.equal(last.body.action, action);
      assert.equal(last.body.step, 0);
      assert.equal(last.body.planDigest, hash(decision));
      assert.equal(last.headers["if-match"], '"' + plan.Version + '"');
      assert.equal(last.headers["idempotency-key"], last.body.requestId);
    }
    plan.Version++;
    plan.State = "VERIFYING";
    Object.assign(execution, {
      Group: digest("5"),
      ObservedAt: 1100,
      Reserved: true,
      PermitUntil: 1110,
      AtomicDigest: digest("6"),
      Entries: receipts(decision.steps[0].limits, digest("5")),
    });
    await page.reload();
    await button(plan.ID).click();
    await group.getByText(/无法核实整组许可/).waitFor();
    assert.equal(await group.getByText(/整组许可有效至/).count(), 0);
    execution.AtomicDigest = decision.atomicDigest;
    const entries = execution.Entries;
    const [first, last] = entries;
    for (const broken of [
      [first],
      [first, first],
      [first, { ...last, Status: "UNCONFIRMED" }],
      [first, { ...last, Observed: undefined }],
      [first, { ...last, Observed: { ...last.Observed, Group: digest("7") } }],
      [first, { ...last, Observed: { ...last.Observed, LeaseUntil: 1099 } }],
    ]) {
      execution.Entries = broken;
      await page.reload();
      await button(plan.ID).click();
      await button("导出入口回执").waitFor();
      assert.equal(await group.getByText(/整组许可有效至/).count(), 0);
      assert.equal(await page.getByText(/租约有效/).count(), 0);
      await button("冻结").waitFor();
    }
    execution.Entries = entries;
    execution.PermitUntil = execution.At + 1;
    await page.reload();
    await button(plan.ID).click();
    await group.getByText(/整组许可有效至/).waitFor();
    await group.getByText(/未确认有效的整组许可/).waitFor({ timeout: 2400 });
    assert.equal(await page.getByText(/租约有效/).count(), 0);
    execution.PermitUntil = 1110;
    execution.IssuanceAudit = {
      Time: 1098,
      Action: "authorize",
      Evidence: digest("b"),
    };
    execution.PermitAudit = {
      Time: 1100,
      Action: "renew",
      Evidence: digest("c"),
    };
    await page.reload();
    await button(plan.ID).click();
    await page.getByText(/整组许可有效至/).waitFor();
    await group.getByText("签发与许可审计").click();
    await group.getByText(/许可续期/).waitFor();
    await group.getByText(digest("c"), { exact: true }).first().waitFor();
    assert.equal(
      await group.locator("summary").filter({ hasText: "租约有效" }).count(),
      2,
    );
    plan.State = "HOLD";
    delete execution.PermitUntil;
    await page.getByText(/整组冻结/).waitFor();
    assert.equal(await page.getByText(/整组许可有效至/).count(), 0);
    assert.equal(await page.getByText(/租约有效/).count(), 0);
    proof = null;
    await page.reload();
    await button(plan.ID).click();
    await button("撤销").waitFor();
    await page.getByText("缺少完整的分片证据").waitFor();
    assert.equal(await group.getByText(/整组许可有效至/).count(), 0);

    const large = largePlan();
    Object.assign(catalog, large.catalog);
    proof = large.proof;
    decision.steps = [
      { ...decision.steps[0], limits: large.limits, unassignedRps: 0 },
    ];
    decision.proof = hash(proof);
    decision.atomicDigest = hash(proof.AtomicShards);
    plan.State = "COMMITTED";
    plan.Version++;
    plan.Demand = 4096;
    Object.assign(execution, {
      Entries: receipts(large.limits, execution.Group),
      AtomicDigest: decision.atomicDigest,
      PermitUntil: 1110,
    });
    await page.reload();
    await button(plan.ID).click();
    await group.getByText(/整组许可有效至/).waitFor();
    await group.getByText(/16 个入口.*4,096 条路径/).waitFor();
    assert.ok((await page.locator("dialog tbody tr").count()) <= 100);
    const finalRoute = "edge-15/pool-1999/class-1";
    await group.getByLabel("筛选分片").fill("pool-1999");
    await group.getByText("edge-15", { exact: true }).click();
    await group.getByLabel("筛选分片路径").fill(finalRoute);
    await group.getByText(finalRoute, { exact: true }).waitFor();
    await group.getByLabel("筛选分片资源").fill("pool-1999");
    await group.getByText("pool-rate/pool-1999", { exact: true }).waitFor();
    await page.getByLabel("筛选入口回执").fill(finalRoute);
    await page.getByRole("cell", { name: finalRoute, exact: true }).waitFor();
    await page.getByLabel("筛选第一步路径").fill(finalRoute);
    await page.getByRole("cell", { name: "pool-1999", exact: true }).waitFor();
    await group.getByText(/整组资源占用/).click();
    await group.getByLabel("筛选整组资源").fill("backbone");
    await group.getByText("4,096", { exact: true }).waitFor();
    const planFile = page.waitForEvent("download");
    await button("导出证据").click();
    const planData = JSON.parse(
      readFileSync(await (await planFile).path(), "utf8"),
    );
    assert.equal(planData.d.steps[0].limits.length, 4096);
    assert.equal(planData.proof.AtomicShards.length, 16);
    assert.equal(planData.proof.Charges.backbone, 4096);
    const file = page.waitForEvent("download");
    await button("导出入口回执").click();
    const exported = JSON.parse(
      readFileSync(await (await file).path(), "utf8"),
    );
    assert.equal(exported.Entries.length, 4096);
    await button("关闭").click();
    user.Role = "sre";
    clusters = catalog.Pools.map((p, i) => ({
      ID: "cluster-" + i,
      Name: "cluster-" + i,
      Pool: p.ID,
      State: "ACTIVE",
      LatE3: 40_000,
      LonE3: 100_000,
      Alarms: [],
      History: [],
      Rules: {},
      Region: "east",
    }));
    await page.goto(host + "/#topology");
    await page.reload();
    await page.getByLabel("筛选资源池").waitFor();
    assert.ok((await page.locator("tbody tr").count()) <= 50);
    await button("资源池末页").click();
    await page.getByRole("cell", { name: "pool-1999", exact: true }).waitFor();
    await page.getByLabel("筛选资源池").fill("pool-0000");
    await page.getByRole("cell", { name: "pool-0000", exact: true }).waitFor();
    assert.equal(await page.locator("tbody tr").count(), 1);
    assert.equal(await page.locator(".pin").count(), 2000);
    await page.getByLabel("筛选依赖节点").fill("backbone");
    await page.getByLabel("选择资源", { exact: true }).selectOption("backbone");
    await page.getByLabel("筛选直接影响").fill("pool-1999");
    await button("pool-1999").click();
    await page.goto(host + "/#clusters");
    await button("集群末页").click();
    await page.getByText("cluster-1999", { exact: true }).first().waitFor();
    const resource = {
      Kind: "KV",
      Protected: 0,
      Pending: 1,
      Backlog: 0,
      Ceiling: 20,
      Used: 5,
      Free: 15,
      PhysicalFree: 15,
      Deficit: 0,
    };
    await page.route(host + "/v1/capacity", (route) =>
      route.fulfill({
        json: {
          Snapshot: decision.snapshot,
          At: 1100,
          State: "OBSERVED",
          Resources: Object.fromEntries(
            catalog.Pools.map((p) => ["kv-" + p.ID, resource]),
          ),
        },
      }),
    );
    await page.route(host + "/v1/surveys", (route) =>
      route.fulfill({
        json: {
          Snapshot: decision.snapshot,
          Digest: digest("9"),
          Revision: 5,
          Requester: "owner",
          AsOf: 1100,
          Excluded: [],
          Removed: [],
          Added: catalog.Pools.map((p) => p.ID),
          Sources: Object.fromEntries(
            catalog.Pools.map((p, i) => [
              p.ID,
              {
                Cluster: "cluster-" + i,
                Generation: 2,
                Sequence: 4,
                Watermark: 1100,
              },
            ]),
          ),
          Deltas: catalog.Pools.map((p) => ({
            Key: "kv-" + p.ID,
            Before: resource,
            After: resource,
          })),
        },
      }),
    );
    await page.goto(host + "/#plans");
    await page.route(base + "/audit", (route) =>
      route.fulfill({ status: 503, json: { code: "unavailable" } }),
    );
    await button(plan.ID).click();
    await page.getByText(/审计记录不可用/).waitFor();
    await button("冻结").waitFor();
    await button("关闭").click();
    await button("资源占用").click();
    await button("资源末页").click();
    await page
      .getByRole("cell", { name: "kv-pool-1999", exact: true })
      .waitFor();
    await page.getByLabel("筛选资源", { exact: true }).fill("kv-pool-0000");
    await page
      .getByRole("cell", { name: "kv-pool-0000", exact: true })
      .waitFor();
    assert.equal(await page.locator("dialog tbody tr").count(), 1);
    await button("关闭").click();
    await button("拓扑快照").click();
    await button("生成差异预览").click();
    await page.getByLabel("筛选采集来源").fill("pool-1999");
    await page
      .getByRole("cell", { name: "cluster-1999", exact: true })
      .waitFor();
    await page.getByLabel("筛选容量差异").fill("kv-pool-1999");
    await page.getByRole("cell", { name: /kv-pool-1999/ }).waitFor();
    assert.equal(await page.locator("dialog tbody tr").count(), 2);
    await button("关闭").click();
    await button("新建容量评估").click();
    await mode.selectOption("Guarded");
    await atomic.check();
    await page.getByLabel("筛选故障域").fill("pool-1999");
    await page.locator('[name="domains"]').selectOption("pool-1999");
    await button("提交评估").click();
    await button("提交评估").waitFor({ state: "hidden" });
    assert.deepEqual(posts[5].body.failedDomains, ["pool-1999"]);
    assert.equal(posts[5].body.atomicShards, true);
    assert.equal(posts.length, 6);
    assert.deepEqual(errors, []);
  } finally {
    await page.close();
  }
}

function largePlan() {
  const Pools = [],
    limits = [],
    shards = [],
    Graph = {};
  for (let n = 0; n < 16; n++) {
    const Ingress = "edge-" + String(n).padStart(2, "0");
    const shard = { Ingress, Routes: [], Charges: { backbone: 256 } };
    for (let i = 0; i < 256; i++) {
      const ID = "pool-" + String(125 * n + (i % 125)).padStart(4, "0");
      const trafficClass = "class-" + Math.floor(i / 125);
      if (i < 125) {
        Pools.push({ ID, Ingress, Model: "chat", Resources: ["backbone"] });
        Graph[ID] = ["backbone"];
      }
      limits.push({
        pool: ID,
        ingress: Ingress,
        trafficClass,
        incrementRps: 1,
        maxInFlight: 1,
        burstRequests: 0,
        retryRps: 0,
        bottleneck: "LINK",
      });
      shard.Routes.push([Ingress, ID, trafficClass].join("/"));
      const key = "pool-rate/" + ID;
      shard.Charges[key] = (shard.Charges[key] ?? 0) + 1;
    }
    shards.push({ ...shard, Digest: hash(shard) });
  }
  Graph.backbone = [];
  return {
    catalog: { Pools, Graph, Demand: 4096 },
    limits,
    proof: evidence(shards),
  };
}
