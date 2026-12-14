import assert from "node:assert/strict";

export async function compute(page, host) {
  const button = (name) => page.getByRole("button", { name, exact: true });
  const see = (text) => page.getByText(text, { exact: true }).first().waitFor();
  await page.goto(host + "/#resources");
  await button("查看 shanghai-01").click();
  await see("1g.10gb");
  await see("NVLink");
  await button("关闭").click();
  await page.goto(host + "/#models");
  await button("登记版本").click();
  const bind = page.getByLabel("绑定运行时和模型文件");
  await bind.check();
  assert.equal(await page.getByLabel("权重摘要").getAttribute("required"), "");
  assert.equal(
    await page.getByLabel("分词器摘要").getAttribute("required"),
    "",
  );
  await bind.uncheck();
  await page.getByLabel("模型标识").fill("embed");
  await page.getByLabel("版本号").fill("v3");
  await page
    .getByLabel("镜像地址")
    .fill("lab.invalid/embed@sha256:" + "a".repeat(64));
  await button("确认登记").click();
  await see("版本已登记");
  await button("新建部署").click();
  await page.getByLabel("部署标识").fill("embed-test");
  await page
    .getByText(/单节点最大连续可放置/)
    .first()
    .waitFor();
  await page.locator('dialog select[name="Artifact"]').selectOption("embed/v3");
  const res = page.waitForResponse((r) =>
    r.url().endsWith("/v1/compute/deployments"),
  );
  await button("提交部署").click();
  assert.equal((await res).status(), 200);
  await button("embed-test").click();
  await see("服务地址");
  await see("验收主版本");
  await see("每副本节点数");
  await button("关闭").click();
  await button("批量调度与迁移").click();
  await page.getByLabel("新部署标识").fill("packed-embed");
  await page.getByLabel("调度模型版本").selectOption("embed/v3");
  await page.getByLabel("单设备最小显存").fill("4096");
  await page.getByLabel("每副本节点数").fill("1");
  await page.getByLabel("允许的集群和型号").first().check();
  await button("加入批次").click();
  const preview = page.waitForResponse((r) =>
    r.url().endsWith("/v1/compute/placements"),
  );
  await button("预览放置").click();
  const schedule = await (await preview).json();
  assert.equal(schedule.Units, 1);
  assert.equal(schedule.Placements[0].Spec.MinMemoryMiB, 4096);
  assert.equal(schedule.Placements[0].Hosts.length, 1);
  assert.equal(schedule.Placements[0].Spec.Pack, true);
  await button("确认预留并部署").click();
  await button("packed-embed").click();
  await see("绑定节点");
  await button("关闭").click();
  await lockDeploymentTarget(page, host);
  await marketplaceAndOnboarding(page, host);
}

async function lockDeploymentTarget(page, host) {
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("新建部署").click();
  await page.getByLabel("部署标识").fill("stale-target");
  const site = page.getByLabel("目标集群");
  const choices = await site.locator("option").allTextContents();
  assert.ok(choices.length > 1);
  await site.selectOption(choices[1]);
  const versions = page.locator('dialog select[name="Artifact"]');
  await versions.selectOption("chat/v2");
  const sku = page.getByLabel("GPU 型号");
  const selectedSKU = await sku.inputValue();
  const path = host + "/v1/compute";
  let sent = false;
  const submitted = (request) => {
    if (request.url() === path + "/deployments") sent = true;
  };
  page.on("request", submitted);
  const omit = async (route) => {
    const res = await route.fetch();
    const data = await res.json();
    data.Clusters = data.Clusters.filter((c) => c.Cluster !== choices[1]);
    data.Artifacts = data.Artifacts.filter((a) => a.Version !== "v2");
    await route.fulfill({ response: res, json: data });
  };
  await page.route(path, omit);
  try {
    await page.locator("dialog [role=alert]").waitFor();
    assert.ok(await button("提交部署").isDisabled());
    assert.equal(await site.inputValue(), "");
    assert.equal(await versions.inputValue(), "");
    assert.ok((await site.textContent()).includes(choices[1]));
    assert.ok((await versions.textContent()).includes("chat/v2"));
    assert.ok((await sku.textContent()).includes(selectedSKU));
    await page.getByLabel("部署标识").press("Enter");
    assert.equal(sent, false);
  } finally {
    await page.unroute(path, omit);
    page.off("request", submitted);
    await button("关闭").click();
  }
}

async function marketplaceAndOnboarding(page, host) {
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.goto(host + "/#market");
  await page.getByLabel("搜索模型市场").fill("embed");
  await page.getByLabel("筛选市场引擎").selectOption("sglang");
  await page.getByText("没有符合条件的模型版本").waitFor();
  await page.getByLabel("筛选市场引擎").selectOption("vllm");
  await button("部署 embed / v3").click();
  assert.equal(
    await page.locator('dialog select[name="Artifact"]').inputValue(),
    "embed/v3",
  );
  await button("关闭").click();
  await page.goto(host + "/#onboarding");
  await page
    .getByRole("combobox", { name: "云环境", exact: true })
    .selectOption("aws");
  await button("授权新集群").click();
  for (const [name, v] of Object.entries({
    UID: "kube-cloud-lab",
    ID: "cloud-lab",
    Source: "cloud-agent",
    Region: "cloud-a",
    Name: "云端演练",
    Pool: "cloud-pool",
    Lat: "36",
    Lon: "112",
  })) {
    await page.locator('dialog input[name="' + name + '"]').fill(v);
  }
  const response = page.waitForResponse(
    (r) =>
      r.url().endsWith("/v1/compute/permits") &&
      r.request().method() === "POST",
  );
  await button("确认授权").click();
  assert.equal((await response).status(), 200);
  await page.reload();
  await page.getByLabel("已授权集群").selectOption("cloud-lab");
  await page
    .getByLabel("控制面 HTTPS 地址")
    .fill("https://user:pass@control.invalid");
  await page
    .getByLabel("代理镜像")
    .fill("lab.invalid/agent@sha256:" + "a".repeat(64));
  await button("生成只读配置").click();
  await page
    .getByText("请输入不含凭据、路径或查询参数的 HTTPS 地址。")
    .waitFor();
  await page.getByLabel("控制面 HTTPS 地址").fill("https://control.invalid");
  await button("生成只读配置").click();
  await page.getByLabel("遥测来源").selectOption("site");
  await page.getByLabel("站点输出 PVC").fill("site-output");
  await button("生成只读配置").click();
  const download = page.waitForEvent("download");
  await button("下载 Helm 参数").click();
  const stream = await (await download).createReadStream();
  let raw = "";
  for await (const chunk of stream) raw += chunk;
  const values = JSON.parse(raw);
  assert.equal(values.clusterID, "cloud-lab");
  assert.equal(values.apply, false);
  assert.equal(values.controlURL, "https://control.invalid");
  assert.equal(values.credentialsSecret, "infershift-agent");
  assert.equal(values.token, undefined);
  assert.equal(values.siteOutputClaim, "site-output");
  assert.equal(values.prometheusURL, undefined);
  assert.ok(!raw.includes("pass@"));
  await page.goto(host + "/#models");
  await button("新建部署").waitFor();
}
