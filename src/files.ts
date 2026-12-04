import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { basename, join } from "node:path";
import type { SlackFile } from "./classify.js";
import type { SlackConfig } from "./config.js";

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
