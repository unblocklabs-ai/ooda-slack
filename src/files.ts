import { randomUUID } from "node:crypto";
import fs, { mkdir, writeFile } from "node:fs/promises";
import { basename, join } from "node:path";
import type { SlackFile } from "./classify.js";
import type { SlackConfig } from "./config.js";

const DOWNLOAD_PREFIX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-/i;

function isMissing(error: unknown) {
  return error instanceof Error && "code" in error && error.code === "ENOENT";
}

function ignoreMissing(error: unknown) {
  if (!isMissing(error)) throw error;
}

export async function pruneSlackDownloads(
  { downloadsDir, downloadsRetentionDays, downloadsMaxBytes }: SlackConfig,
  signal: AbortSignal,
  graceMs = 60 * 60 * 1000,
) {
  const result = { deleted: 0, failed: 0 };
  if (signal.aborted || (!downloadsRetentionDays && !downloadsMaxBytes)) return result;
  const dir = await fs.stat(downloadsDir).catch(ignoreMissing);
  if (signal.aborted || !dir?.isDirectory()) return result;

  const now = Date.now();
  const cutoff = downloadsRetentionDays ? now - downloadsRetentionDays * 86_400_000 : -Infinity;
  const files = [];
  let total = 0;
  for (const name of await fs.readdir(downloadsDir)) {
    if (signal.aborted) return result;
    if (!DOWNLOAD_PREFIX.test(name)) continue;
    const path = join(downloadsDir, name);
    const stat = await fs.lstat(path).catch(ignoreMissing);
    if (!stat?.isFile()) continue;
    files.push({ path, size: stat.size, mtime: stat.mtimeMs });
    total += stat.size;
  }

  for (const file of files.sort((a, b) => a.mtime - b.mtime)) {
    if (signal.aborted) break;
    const overBudget = downloadsMaxBytes > 0 && total > downloadsMaxBytes;
    if (file.mtime >= cutoff && (!overBudget || file.mtime > now - graceMs)) break;
    try {
      await fs.unlink(file.path);
      result.deleted++;
    } catch (error) {
      if (!isMissing(error)) {
        result.failed++;
        continue;
      }
    }
    total -= file.size;
  }
  return result;
}

export async function downloadSlackFile(cfg: SlackConfig, file: SlackFile, signal?: AbortSignal) {
  const source = file.url_private_download || file.url_private;
  if (!source) throw new Error("Slack file has no download URL");
  const url = new URL(source);
  if (url.origin !== "https://files.slack.com" || url.username || url.password) {
    throw new Error("Expected an HTTPS download URL on files.slack.com");
  }
  const response = await fetch(url, {
    headers: { Authorization: `Bearer ${cfg.botToken}` },
    redirect: "error",
    signal,
  });
  const maxBytes = cfg.downloadMaxBytes;
  if (!response.ok || !response.body || (maxBytes && Number(response.headers.get("content-length")) > maxBytes)) {
    await response.body?.cancel();
    throw new Error(`Slack file unavailable or too large (HTTP ${response.status})`);
  }

  const chunks: Uint8Array[] = [];
  let total = 0;
  // Cancels the body on an early exit, including a missing/incorrect Content-Length.
  const reader = response.body.getReader();
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (maxBytes && total > maxBytes) throw new Error(`Slack file exceeds downloadMaxBytes (${maxBytes} bytes)`);
      chunks.push(value);
    }
  } finally {
    await reader.cancel().catch(() => {});
  }

  const name = basename((file.name || url.pathname.split("/").pop() || "attachment").replaceAll("\\", "/"))
    .replace(/[\x00-\x1f\x7f]/g, "_").slice(0, 50) || "attachment";
  const mimeType = file.mimetype || response.headers.get("content-type")?.split(";")[0] || "application/octet-stream";
  const localPath = join(cfg.downloadsDir, `${randomUUID()}-${name}`);
  const data = Buffer.concat(chunks, total);
  signal?.throwIfAborted();
  await mkdir(cfg.downloadsDir, { recursive: true, mode: 0o700 });
  await writeFile(localPath, data, { flag: "wx", mode: 0o600 });
  return { localPath, name, mimeType, data };
}
