import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { ErrorCode, WebClient, type ChatPostMessageArguments, type WebAPICallResult } from "@slack/web-api";
import type { MediumDeliveryTarget, OodaHostContext } from "@unblocklabs/ooda-sdk";

export type SlackBlocks = Extract<ChatPostMessageArguments, { blocks: unknown }>["blocks"];
export const MAX_TEXT = 3900;

export function splitSlackText(text: string): string[] {
  const chunks: string[] = [];
  while (text.length > MAX_TEXT) {
    const window = text.slice(0, MAX_TEXT);
    const floor = Math.floor(MAX_TEXT * 0.75);
    const newline = window.lastIndexOf("\n") + 1;
    const space = window.lastIndexOf(" ") + 1;
    let end = newline >= floor ? newline : space >= floor ? space : MAX_TEXT;
    if (/[\uD800-\uDBFF]/.test(window[end - 1])) end--;
    chunks.push(text.slice(0, end));
    text = text.slice(end);
  }
  if (text) chunks.push(text);
  return chunks;
}

export function boundedText(text: string, limit: number): string {
  return text.length <= limit ? text : `${text.slice(0, limit - 1).replace(/[\uD800-\uDBFF]$/, "")}…`;
}

export function plainSection(text: string): SlackBlocks[number] {
  return { type: "section", text: { type: "plain_text", text: boundedText(text, 3000) } };
}

export function stripBasicMarkdown(text: string): string {
  return text
    .replace(/\*\*(.+?)\*\*/g, "$1")
    .replace(/__(.+?)__/g, "$1")
    .replace(/`([^`]+)`/g, "$1")
    .replace(/\[([^\]]+)\]\(([^)]+)\)/g, "$1 ($2)");
}

function toRichText(text: string) {
  const paragraphs = boundedText(text.trim(), 2800).split(/\n{2,}/).filter(Boolean);
  const elements: Array<Record<string, unknown>> = [];
  paragraphs.forEach((paragraph, index) => {
    if (index > 0) {
      elements.push({ type: "rich_text_section", elements: [{ type: "text", text: "\n" }] });
    }
    elements.push({ type: "rich_text_section", elements: [{ type: "text", text: paragraph }] });
  });
  return { type: "rich_text", elements };
}

export function taskCardBlock(input: {
  taskId: string;
  blockId: string;
  title: string;
  status: "in_progress" | "complete" | "error";
  details?: string;
  output?: string;
}): SlackBlocks[number] {
  const block: Record<string, unknown> = {
    type: "task_card",
    block_id: boundedText(input.blockId, 255),
    task_id: boundedText(input.taskId, 255),
    title: boundedText(input.title, 180),
    status: input.status,
  };
  if (input.details?.trim()) block.details = toRichText(input.details);
  if (input.output?.trim()) block.output = toRichText(input.output);
  return block as unknown as SlackBlocks[number];
}

export function slackBlocks(value: unknown): SlackBlocks {
  if (!Array.isArray(value) || !value.every((block: unknown): block is SlackBlocks[number] =>
    typeof block === "object" && block !== null && "type" in block && typeof block.type === "string")) {
    throw new Error("blocks must be a JSON array of Slack blocks");
  }
  return value;
}

export function slackError(error: unknown): string | undefined {
  if (typeof error === "object" && error && "data" in error && typeof error.data === "object" && error.data
    && "error" in error.data && typeof error.data.error === "string" && /^[a-z0-9_]+$/.test(error.data.error)) {
    return error.data.error;
  }
  return undefined;
}

export interface DeliverySource {
  sessionId: string;
  runId?: string;
  operationId?: string;
}

export class SlackPostUncertainError extends Error {
  constructor(cause: unknown) {
    super("Slack message may already exist; do not resend", { cause });
  }
}

export function postClient(token: string): WebClient {
  return new WebClient(token, { retryConfig: { retries: 0 }, rejectRateLimitedCalls: true });
}

export async function postSlack(client: WebClient, args: ChatPostMessageArguments, maxWaitMs: number) {
  let remainingMs = maxWaitMs;
  for (let attempt = 1; ; attempt++) {
    try {
      return await client.chat.postMessage(args);
    } catch (error) {
      if (attempt === 3 || maxWaitMs === 0 || typeof error !== "object" || !error
        || !("code" in error) || error.code !== ErrorCode.RateLimitedError
        || !("retryAfter" in error) || typeof error.retryAfter !== "number") throw error;
      const waitMs = error.retryAfter * 1000;
      if (!Number.isFinite(waitMs) || waitMs < 0 || waitMs > remainingMs) throw error;
      remainingMs -= waitMs;
      if (waitMs > 0) await delay(waitMs);
    }
  }
}

export async function writeSlack<T extends WebAPICallResult>(
  host: OodaHostContext,
  source: DeliverySource | undefined,
  target: MediumDeliveryTarget,
  action: "post" | "update" | "delete" | "upload",
  call: () => Promise<T>,
  messageId?: string,
): Promise<T> {
  const intent = source && {
    sessionId: source.sessionId, runId: source.runId, operationId: source.operationId ?? randomUUID(), medium: "slack", target,
  };
  const record = (status: "committed" | "failed" | "unknown", platformReceipt: Record<string, unknown>) => {
    if (!intent) return;
    try {
      host.recordOutboundIntent({ ...intent, status, platformReceipt });
    } catch {
      // Don't retry a potentially successful Slack write because recording its receipt failed.
      host.logger.warn("Slack outbound receipt could not be recorded", { operationId: intent.operationId, status });
    }
  };
  if (intent) host.recordOutboundIntent({ ...intent, status: "in_flight", platformReceipt: { action, messageId } });
  let response: T;
  try {
    response = await call();
  } catch (error) {
    const rejected = typeof error === "object" && error !== null && "code" in error
      && (error.code === ErrorCode.PlatformError || error.code === ErrorCode.RateLimitedError);
    record(rejected ? "failed" : "unknown", { action, messageId, error: slackError(error) });
    if (!rejected && action === "post") throw new SlackPostUncertainError(error);
    throw error;
  }
  if (!response.ok) {
    record("failed", { action, messageId, error: response.error });
    throw new Error(response.error ?? "Slack write failed");
  }
  const ts = "ts" in response && typeof response.ts === "string" ? response.ts : messageId;
  if (action === "post" && !ts) {
    record("unknown", { action });
    throw new SlackPostUncertainError(new Error("Slack postMessage did not return a message timestamp"));
  }
  record("committed", { action, messageId: ts });
  return response;
}
