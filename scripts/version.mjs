import { execFileSync } from "node:child_process";
import fs from "node:fs";

const SEMVER_RE = /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/;
const nextVersion = process.argv[2]?.trim();
if (!nextVersion || !SEMVER_RE.test(nextVersion)) {
  console.error("Usage: node scripts/version.mjs <semver> (e.g. 0.0.1)");
  process.exit(1);
}

const pkg = JSON.parse(fs.readFileSync("package.json", "utf8"));
pkg.version = nextVersion;
fs.writeFileSync("package.json", `${JSON.stringify(pkg, null, 2)}\n`);

const manifest = JSON.parse(fs.readFileSync("ooda.plugin.json", "utf8"));
manifest.version = nextVersion;
fs.writeFileSync("ooda.plugin.json", `${JSON.stringify(manifest, null, 2)}\n`);

execFileSync("npm", ["install", "--package-lock-only", "--ignore-scripts"], { stdio: "inherit" });
console.log(`Synced @unblocklabs/ooda-slack and ooda.plugin.json to ${nextVersion}`);
