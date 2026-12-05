import assert from "node:assert/strict";
import fs from "node:fs";

const pkg = JSON.parse(fs.readFileSync("package.json", "utf8"));
const manifest = JSON.parse(fs.readFileSync("ooda.plugin.json", "utf8"));

assert.match(pkg.version, /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/, `Invalid package version: ${pkg.version}`);
assert.equal(manifest.version, pkg.version, `ooda.plugin.json version ${manifest.version} !== ${pkg.version}`);
assert.equal(pkg.publishConfig?.access, "public", 'package.json missing publishConfig.access = "public"');
assert.ok(pkg.repository?.url, "package.json missing repository.url");
assert.ok(!String(pkg.dependencies?.["@unblocklabs/ooda-sdk"] ?? "").startsWith("file:"), "@unblocklabs/ooda-sdk must not use a local file: dependency");

const releaseTag = process.env.RELEASE_TAG?.trim();
if (releaseTag) {
  assert.equal(releaseTag, `v${pkg.version}`, `Release tag ${releaseTag} does not match package version v${pkg.version}`);
}

console.log(`release:check OK — ${pkg.name}@${pkg.version}`);
