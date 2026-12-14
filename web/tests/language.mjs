import assert from "node:assert/strict";

export async function language(browser, host) {
  const page = await browser.newPage({ locale: "en-US" });
  page.setDefaultTimeout(6000);
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  const click = (name) =>
    page.getByRole("button", { name, exact: true }).click();
  const see = (label) =>
    page.getByText(label, { exact: true }).first().waitFor();
  try {
    await page.goto(host + "/#overview");
    await see("Global resource topology");
    assert.equal(await page.locator("html").getAttribute("lang"), "en");
    assert.match(await page.title(), /Inference Cluster Console/);
    await click("Shanghai");
    await see("Lifecycle");
    await click("Close");
    await page.setViewportSize({ width: 390, height: 844 });
    assert.ok(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    );
    await click("简体中文");
    await see("全球资源拓扑");
    await click("English");
    await page.setViewportSize({ width: 1440, height: 960 });
    await click("New simulation");
    const rate = page.locator('input[name="RPS"]');
    await rate.fill("37");
    await page.locator('input[type="file"]').setInputFiles({
      name: "自定义.json",
      mimeType: "application/json",
      buffer: Buffer.from("[]"),
    });
    await see("自定义.json");
    await click("简体中文");
    await see("运行仿真");
    await see("自定义.json");
    assert.equal(await rate.inputValue(), "37");
    assert.equal(new URL(page.url()).hash, "#simulation");
    await page.reload();
    await see("运行仿真");
    assert.equal(await page.locator("html").getAttribute("lang"), "zh-CN");
    await click("English");
    await click("Run simulation");
    await see("SLO met");
    await click("简体中文");
    await see("SLO 达标");
    await click("English");
    await page.reload();
    await see("Run simulation");
    await page.route("**/v1/simulations", (route) =>
      route.fulfill({ status: 400, json: { code: "invalid-scenario" } }),
    );
    await click("Run simulation");
    await see(
      "Check simulation settings. The limit is 20,000 logical requests.",
    );
    await click("简体中文");
    await see("请检查仿真参数，逻辑请求总数不得超过 20,000");
    await click("English");
    await page.route("**/v1/console", (route) =>
      route.fulfill({ status: 401, json: { code: "unauthorized" } }),
    );
    await page.reload();
    await page.getByLabel("Access token").fill("local-test");
    await click("简体中文");
    assert.equal(await page.getByLabel("访问令牌").inputValue(), "local-test");
    await see("登录");
    assert.deepEqual(errors, []);
  } finally {
    await page.close();
  }
}
