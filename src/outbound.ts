import { AsyncLocalStorage } from "node:async_hooks";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { ErrorCode, WebClient, type ChatPostMessageArguments, type WebAPICallResult } from "@slack/web-api";
import type { MediumDeliveryTarget, OodaHostContext, OutboundIntentRecord } from "@unblocklabs/ooda-sdk";
import { raceAbort } from "@unblocklabs/ooda-sdk";
import type { SlackConfig } from "./config.js";
import { markdownToSlack } from "./mrkdwn.js";

export type SlackBlocks = Extract<ChatPostMessageArguments, { blocks: unknown }>["blocks"];
export const MAX_TEXT = 3900;
// Leave room for Slack's formatting expansion on plain chat.update calls.
export const MAX_PLAIN_TEXT = 3200;
export const MAX_MARKDOWN_TEXT = 12_000;
export const MAX_STREAM_TEXT = MAX_MARKDOWN_TEXT - 500;

type ChunkLimit = typeof MAX_TEXT | typeof MAX_PLAIN_TEXT | typeof MAX_STREAM_TEXT | typeof MAX_MARKDOWN_TEXT;

export function splitSlackText(text: string, limit: ChunkLimit = MAX_TEXT): string[] {
  const chunks: string[] = [];
  while (text.length > limit) {
    const window = text.slice(0, limit);
    const floor = Math.floor(limit * 0.75);
    const newline = window.lastIndexOf("\n") + 1;
    const space = window.lastIndexOf(" ") + 1;
    let end = newline >= floor ? newline : space >= floor ? space : limit;
    if (/[\uD800-\uDBFF]/.test(window[end - 1])) end--;
    chunks.push(text.slice(0, end));
    text = text.slice(end);
  }
  if (text) chunks.push(text);
  return chunks;
}

/** Chunk `index` of a durable reply. An existing native stream and plain posts have separate ID ranges. */
export function replyChunkId(operationId: string, stream: boolean, index: number): string {
  if (!stream) return `${operationId}:${index}`;
  return index ? `${operationId}:stream:${index}` : `${operationId}:stream`;
}

/** Live replies and recovery must agree on chunk boundaries, or a recovered index would hold the wrong text. */
export function splitReply(text: string, stream: boolean, formatMrkdwn: boolean): string[] {
  // One native stream can carry the whole reply whatever `formatMrkdwn` says.
  if (stream && text.length <= MAX_STREAM_TEXT) return text ? [text] : [];
  return splitSlackText(text, formatMrkdwn ? (stream ? MAX_STREAM_TEXT : MAX_TEXT) : MAX_PLAIN_TEXT);
}

export function boundedText(text: string, limit: number): string {
  return !limit || text.length <= limit ? text : `${text.slice(0, limit - 1).replace(/[\uD800-\uDBFF]$/, "")}…`;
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

/** Slack rejects `markdown_text` alongside `text`/`blocks` or above 12,000 chars. Block Kit fallbacks, oversized edits, and the raw opt-out stay `text`. */
export function slackBody(text: string, blocks: SlackBlocks | undefined, formatMrkdwn: boolean) {
  if (!formatMrkdwn || blocks) return { text, blocks };
  if (text.length > MAX_MARKDOWN_TEXT) return { text: markdownToSlack(text), blocks: undefined };
  return { markdown_text: text };
}

/** An edit of one reply chunk. Only a whole native stream exceeds the plain limit, and it was Markdown already. */
export function replyEditBody(text: string, blocks: SlackBlocks | undefined, formatMrkdwn: boolean) {
  return slackBody(text, blocks, formatMrkdwn || text.length > MAX_PLAIN_TEXT);
}

export function slackError(error: unknown): string | undefined {
  if (error instanceof SlackPostUncertainError) return slackError(error.cause);
  if (typeof error === "object" && error && "data" in error && typeof error.data === "object" && error.data
    && "error" in error.data && typeof error.data.error === "string" && /^[a-z0-9_]+$/.test(error.data.error)) {
    return error.data.error;
  }
  return undefined;
}

// Slack can report internal errors after writing. Only explicit rejections are safe to retry.
const CREATE_REJECTIONS = new Set([
  "missing_scope", "not_allowed_token_type", "channel_not_found", "invalid_arguments", "invalid_arg_name",
  "invalid_auth", "not_authed", "token_revoked", "not_in_channel", "is_archived", "restricted_action",
  "missing_recipient_team_id", "missing_recipient_user_id", "team_not_found", "user_not_found",
  "method_not_supported_for_channel_type", "channel_type_not_supported", "enterprise_is_restricted",
  "invalid_blocks", "invalid_blocks_format", "msg_blocks_too_long", "markdown_text_conflict", "block_mismatch",
  "msg_too_long", "no_text",
  "thread_not_found", "account_inactive", "message_limit_exceeded", "cannot_reply_to_message",
]);
/** The message still exists, but Slack will never accept an edit. */
const UNEDITABLE_MESSAGE_CODES = new Set(["cant_update_message", "edit_window_closed"]);
export const DRAFT_UNEDITABLE = "draft_uneditable";
const CONNECT_CODES = new Set<unknown>(["ECONNREFUSED", "EHOSTUNREACH", "ENETUNREACH", "ETIMEDOUT"]);

/** Proves that no connection was established, so the request never reached Slack. A reset or broken pipe proves nothing. */
export function isConnectFailure(error: unknown): boolean {
  if (typeof error !== "object" || error === null) return false;
  if (error instanceof AggregateError) return error.errors.length > 0 && error.errors.every(isConnectFailure);
  const { code, syscall, original, cause } = error as { code?: unknown; syscall?: unknown; original?: unknown; cause?: unknown };
  if (code === "ECONNRESET" || code === "EPIPE") return false;
  const inner = original ?? cause;
  if (typeof inner === "object" && inner !== null) return isConnectFailure(inner);
  return code === "ENOTFOUND" || code === "EAI_AGAIN" || (syscall === "connect" && CONNECT_CODES.has(code));
}

export function isRateLimited(error: unknown): error is { code: ErrorCode.RateLimitedError; retryAfter?: unknown } {
  return typeof error === "object" && error !== null && "code" in error && error.code === ErrorCode.RateLimitedError;
}

export function isDefiniteCreateRejection(error: unknown): boolean {
  return !(error instanceof SlackPostUncertainError) && (isRateLimited(error) || isConnectFailure(error)
    || CREATE_REJECTIONS.has(slackError(error) ?? ""));
}

/** For clients that retry by themselves: the last connect failure says nothing about the attempts before it. */
export function isDefiniteRetriedRejection(error: unknown): boolean {
  return isDefiniteCreateRejection(error) && !isConnectFailure(error);
}

export function isGoneMessage(code: string | undefined): boolean {
  return code === "message_not_found";
}

export function isUneditableMessage(code: string | undefined): boolean {
  return code !== undefined && UNEDITABLE_MESSAGE_CODES.has(code);
}

export function isLostMessage(code: string): boolean {
  return isGoneMessage(code) || isUneditableMessage(code);
}

export function isPermanentUpdateRejection(code: string | undefined): boolean {
  return code !== undefined && (CREATE_REJECTIONS.has(code) || isLostMessage(code));
}

export function parseSlackAddress(raw: string): { userId: string } | { channelId: string } {
  const id = raw.trim().replace(/^slack:\s*/i, "");
  const prefix = /^(user|channel):/i.exec(id)?.[1].toLowerCase();
  const address = prefix ? id.slice(prefix.length + 1).trim() : id;
  const mention = /^<#([CDG][A-Z0-9]+)(?:\|[^>]+)?>$/.exec(address);
  if (prefix !== "channel" && /^[UW][A-Z0-9]+$/.test(address)) return { userId: address };
  if (prefix === "user") throw new Error("Invalid Slack user ID");
  if (!address || address.toLowerCase() === "slack") throw new Error("Slack channel ID is required");
  return { channelId: mention?.[1] ?? address };
}

export type SlackOutboundIntent = Parameters<OodaHostContext["recordOutboundIntent"]>[0];

export interface DeliverySource {
  sessionId: string;
  runId?: string;
  operationId?: string;
  rememberIntent?: (intent: SlackOutboundIntent) => void;
  /** A confirmed create is still partial: keep it `in_flight` with its timestamp until the final text lands. */
  draft?: boolean;
}

type SlackWriteAction = "post" | "update" | "delete" | "upload";

/** What a write carried, stored with its receipt so readers can tell a bare file from one that came with text. */
export type SlackReceiptDetails = { hasText?: boolean; fileName?: string; fileIds?: string[] };

/** File IDs from a `files.uploadV2` response, which nests one completion (with its own `files`) per upload job. */
function uploadedFileIds(value: unknown): string[] {
  if (!value || typeof value !== "object") return [];
  const nested = "files" in value && Array.isArray(value.files) ? value.files.flatMap(uploadedFileIds) : [];
  return "id" in value && typeof value.id === "string" ? [value.id, ...nested] : nested;
}

export function recordSlackReceipt(host: OodaHostContext, intent: SlackOutboundIntent): void {
  try {
    host.recordOutboundIntent(intent);
  } catch {
    // Don't retry a potentially successful Slack write because recording its receipt failed.
    host.logger.warn("Slack outbound receipt could not be recorded", { operationId: intent.operationId, status: intent.status });
  }
}

export function beginSlackWrite(host: OodaHostContext, source: DeliverySource, target: MediumDeliveryTarget, action: SlackWriteAction,
  messageId?: string, details?: SlackReceiptDetails) {
  const intent = { sessionId: source.sessionId, operationId: source.operationId ?? randomUUID(), medium: "slack", target };
  const started: SlackOutboundIntent = { ...intent, runId: source.runId, status: "in_flight", platformReceipt: { action, messageId, ...details } };
  host.recordOutboundIntent(started);
  source.rememberIntent?.(started);
  return (outcome: "draft" | "committed" | "failed" | "unknown", ts = messageId, error?: string, fileIds?: string[]) => {
    const draft = outcome === "draft";
    const status = draft ? "in_flight" as const : outcome;
    const platformReceipt = { action: draft ? "draft" : action, messageId: ts, ...details, ...(fileIds && { fileIds }), ...(error ? { error } : {}) };
    const receipt = { ...intent, runId: source.runId, status, platformReceipt };
    source.rememberIntent?.(receipt);
    recordSlackReceipt(host, receipt);
  };
}

/** Whether a chunk may be created: nothing was ever sent for it, or Slack proved that nothing remains of it. */
function isReleased(row: OutboundIntentRecord | undefined): boolean {
  return !row || (row.status === "failed" && row.error !== DRAFT_UNEDITABLE);
}

export type ReplyChunkState =
  | { kind: "absent" }
  | { kind: "ambiguous" }
  | { kind: "uneditable"; ts?: string }
  | { kind: "committed"; ts?: string }
  | { kind: "draft"; ts: string };

function chunkState(row: OutboundIntentRecord | undefined): ReplyChunkState {
  if (!row || isReleased(row)) return { kind: "absent" };
  if (row.status === "failed") return { kind: "uneditable", ts: row.externalId };
  if (row.status === "committed" || row.status === "delivered") return { kind: "committed", ts: row.externalId };
  return row.externalId ? { kind: "draft", ts: row.externalId } : { kind: "ambiguous" };
}

/** Reads what earlier attempts recorded for a durable reply. Live rows have no run ID until they commit. */
export function readReplyChunks(host: OodaHostContext, operationId: string, sessionId: string) {
  const read = (stream: boolean): OutboundIntentRecord[] => {
    const rows: OutboundIntentRecord[] = [];
    for (;;) {
      const id = replyChunkId(operationId, stream, rows.length);
      const row = host.transcripts.listOutboundIntents({ operationId: id, sessionId, limit: 0 }).find(({ intentId }) => intentId === id);
      if (!row) return rows;
      rows.push(row);
    }
  };
  const streamed = read(true);
  const stream = streamed.some((row) => !isReleased(row));
  const rows = stream ? streamed : read(false);
  // A reused operation ID must keep its target, which also preserves first-reply threading.
  const first = rows[0] ?? streamed[0];
  const target: MediumDeliveryTarget | undefined = first && { channelId: first.target, threadId: first.threadId };
  return { stream, target, chunks: rows.map(chunkState) };
}

/** Only a rejection of the first chunk proves the whole delivery wrote nothing. */
export class SlackDeliveryRejectedError extends Error {
  readonly definiteNotDelivered = true;

  constructor(cause: unknown) {
    super(cause instanceof Error ? cause.message : "Slack rejected the delivery", { cause });
  }
}

/** Slack still shows a partial draft that it no longer lets us edit. Reposting would duplicate it. */
export class SlackDraftUneditableError extends Error {
  constructor(cause?: unknown) {
    super(DRAFT_UNEDITABLE, { cause });
  }
}

export class SlackPostUncertainError extends Error {
  readonly outcomeUnknown = true;

  constructor(cause: unknown) {
    super("Slack message may already exist; do not resend", { cause });
  }
}

export function assertSlackAccount(target: MediumDeliveryTarget, accountId: string): void {
  if (target.accountId && target.accountId !== accountId) throw new Error("Slack target belongs to a different account");
}

export function withTimeoutSignal(timeoutMs: number, base: AbortSignal): AbortSignal;
export function withTimeoutSignal(timeoutMs: number, base?: AbortSignal): AbortSignal | undefined;
export function withTimeoutSignal(timeoutMs: number, base?: AbortSignal): AbortSignal | undefined {
  const timeout = timeoutMs ? AbortSignal.timeout(timeoutMs) : undefined;
  return base && timeout ? AbortSignal.any([base, timeout]) : base ?? timeout;
}

export function postClient(token: string | undefined): WebClient {
  return new WebClient(token, { retryConfig: { retries: 0 }, rejectRateLimitedCalls: true });
}

const requestSignal = new AsyncLocalStorage<AbortSignal | undefined>();

export function createSignalClient() {
  let web: WebClient | undefined;
  const client = (token: string | undefined): WebClient => {
    if (!web || web.token !== token) {
      web = new WebClient(token, {
        retryConfig: { retries: 0 },
        rejectRateLimitedCalls: true,
        // Slack's queue starts waiting jobs in the previous job's async context.
        maxRequestConcurrency: Infinity,
        requestInterceptor: (request) => ({ ...request, signal: requestSignal.getStore() }),
      });
    }
    return web;
  };
  return {
    client,
    async run<T>(token: string | undefined, signal: AbortSignal | undefined, fn: (client: WebClient) => Promise<T>): Promise<T> {
      if (signal?.aborted) throw new DOMException("Aborted", "AbortError");
      const current = client(token);
      return requestSignal.run(signal, () => fn(current));
    },
  };
}

export async function withSlackRateLimit<T>(send: () => Promise<T>,
  maxWaitMs: number, maxAttempts: number, signal: AbortSignal, requestSignal?: AbortSignal) {
  const deadline = Date.now() + maxWaitMs;
  // Wall-clock adjustments must not extend the retry window.
  const monotonicDeadline = performance.now() + maxWaitMs;
  const remainingMs = () => Math.min(deadline - Date.now(), monotonicDeadline - performance.now());
  for (let attempt = 1; ; attempt++) {
    try {
      return await raceAbort(send(), requestSignal);
    } catch (error) {
      if ((maxAttempts && attempt >= maxAttempts) || !maxWaitMs || signal.aborted
        || !isRateLimited(error) || typeof error.retryAfter !== "number") throw error;
      if (!Number.isFinite(error.retryAfter) || error.retryAfter < 0) throw error;
      // Yield even for Retry-After: 0 so shutdown can be observed.
      const waitMs = Math.max(1, Math.ceil(error.retryAfter * 1000));
      if (waitMs >= remainingMs()) throw error;
      try {
        await delay(waitMs, undefined, { signal });
      } catch {
        throw error; // The last attempt was explicitly rejected, not ambiguous.
      }
      if (signal.aborted || remainingMs() <= 0) throw error;
    }
  }
}

export type SlackPosting = {
  postWeb: WebClient;
  cfg: SlackConfig;
  signal: AbortSignal;
  onPosted?: (channelId: string, threadTs: string) => void;
};

export async function postSlack(host: OodaHostContext, { postWeb, cfg, signal, onPosted }: SlackPosting, target: MediumDeliveryTarget,
  text: string, blocks?: SlackBlocks, source?: DeliverySource, maxWaitMs = cfg.rateLimitMaxWaitMs, requestSignal?: AbortSignal) {
  const response = await writeSlack(host, source, target, "post", () => withSlackRateLimit(() => postWeb.chat.postMessage({
    channel: target.channelId, thread_ts: target.threadId ?? undefined, ...slackBody(text, blocks, cfg.formatMrkdwn),
  }), maxWaitMs, cfg.rateLimitMaxAttempts, signal, requestSignal), undefined, undefined, { hasText: Boolean(text.trim()) });
  const threadTs = target.threadId ?? response.ts;
  if (threadTs) onPosted?.(target.channelId, threadTs);
  return response;
}

export async function writeSlack<T extends WebAPICallResult>(
  host: OodaHostContext,
  source: DeliverySource | undefined,
  target: MediumDeliveryTarget,
  action: SlackWriteAction,
  call: () => Promise<T>,
  messageId?: string,
  signal?: AbortSignal,
  details?: SlackReceiptDetails,
  /** `call` uses a client that retries by itself. */
  retrying = false,
): Promise<T> {
  const record = source && beginSlackWrite(host, source, target, action, messageId, details);
  let response: T;
  try {
    response = await raceAbort(call(), signal);
    if (!response.ok) {
      throw Object.assign(new Error(response.error ?? "Slack write failed"), {
        code: ErrorCode.PlatformError, data: { error: response.error },
      });
    }
  } catch (error) {
    const code = slackError(error);
    const rejected = (retrying ? isDefiniteRetriedRejection : isDefiniteCreateRejection)(error) || (action === "update" && isPermanentUpdateRejection(code));
    record?.(rejected ? "failed" : "unknown", messageId, code);
    if (!rejected && action === "post") throw new SlackPostUncertainError(error);
    throw error;
  }
  const ts = "ts" in response && typeof response.ts === "string" ? response.ts : messageId;
  if (action === "post" && !ts) {
    record?.("unknown");
    throw new SlackPostUncertainError(new Error("Slack postMessage did not return a message timestamp"));
  }
  record?.(source?.draft ? "draft" : "committed", ts, undefined, action === "upload" ? [...new Set(uploadedFileIds(response))] : undefined);
  return response;
}
