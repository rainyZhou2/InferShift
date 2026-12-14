import assert from "node:assert/strict";
import test from "node:test";
import { previewWarning } from "./preview.ts";

const preview = { Version: 2, At: 100, Paths: [{ Target: "a", Decode: "b" }] };
const paths = [
  { ID: "a", Until: 110 },
  { ID: "b", Until: 104 },
];

test("A preview must not outlive its policy or its selected deployments", () => {
  assert.equal(previewWarning(preview, 2, paths, 101), "");
  assert.match(previewWarning(preview, 3, paths, 101), /策略已变更/);
  assert.match(previewWarning(preview, 2, [paths[0]], 101), /部署/);
  assert.match(previewWarning(preview, 2, paths, 104), /部署/);
  assert.match(previewWarning(preview, 2, paths, 99), /时间/);
  assert.match(
    previewWarning(
      preview,
      2,
      [
        { ID: "a", Until: 140 },
        { ID: "b", Until: 140 },
      ],
      110,
    ),
    /重新预览/,
  );
});
