import assert from "node:assert/strict";

export async function routing(page, host) {
  await page.goto(host + "/#routing");
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.getByLabel("推理阶段").selectOption("split");
  const preview = page.waitForResponse((r) =>
    r.url().endsWith("/v1/routing/preview"),
  );
  await button("生成路由建议").click();
  const result = await (await preview).json();
  assert.equal(result.Verdict, "CANDIDATE");
  assert.equal(result.Paths[0].Decode, "decode-shanghai-01");
  await page
    .getByText("prefill-shanghai-01 → decode-shanghai-01", { exact: true })
    .first()
    .waitFor();
  await button("配置策略").click();
  await page.getByLabel("调度算法").selectOption("least-token");
  const change = page.waitForResponse((r) =>
    r.url().endsWith("/v1/routing/policy"),
  );
  await button("保存策略").click();
  const applied = await (await change).json();
  assert.equal(applied.Strategy, "least-token");
  await page.getByLabel("推理阶段").selectOption("unified");
  const unified = page.waitForResponse((r) =>
    r.url().endsWith("/v1/routing/preview"),
  );
  await button("生成路由建议").click();
  const decision = await (await unified).json();
  assert.ok(
    decision.Paths.length > 0 && decision.Paths.every((p) => p.TokenSample),
  );
  assert.equal(decision.Version, applied.Version);
}
