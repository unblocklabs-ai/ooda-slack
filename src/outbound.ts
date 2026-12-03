import { randomUUID } from "node:crypto";
import { ErrorCode, type ChatPostMessageArguments, type WebAPICallResult } from "@slack/web-api";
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
}

export async function writeSlack<T extends WebAPICallResult>(
  host: OodaHostContext,
  source: DeliverySource | undefined,
  target: MediumDeliveryTarget,
  action: "post" | "update" | "delete" | "upload",
  call: () => Promise<T>,
  messageId?: string,
): Promise<T> {
  const intent = source && { ...source, operationId: randomUUID(), medium: "slack", target };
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
    const rejected = typeof error === "object" && error !== null && "code" in error && error.code === ErrorCode.PlatformError;
    record(rejected ? "failed" : "unknown", { action, messageId, error: slackError(error) });
    throw error;
  }
  if (!response.ok) {
    record("failed", { action, messageId, error: response.error });
    throw new Error(response.error ?? "Slack write failed");
  }
  const ts = "ts" in response && typeof response.ts === "string" ? response.ts : messageId;
  if (action === "post" && !ts) {
    record("unknown", { action });
    throw new Error("Slack postMessage did not return a message timestamp");
  }
  record("committed", { action, messageId: ts });
  return response;
}
