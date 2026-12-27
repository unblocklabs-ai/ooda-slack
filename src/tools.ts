import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import type { WebAPICallResult } from "@slack/web-api";
import type { JsonSchemaObject, MediumDeliveryTarget, OodaTool, ToolCallContext, ToolExecutionResult } from "@unblocklabs/ooda-sdk";
import type { SlackAdapter } from "./adapter.js";
import type { SlackFile } from "./classify.js";
import { expandHome } from "./config.js";
import { downloadSlackFile } from "./files.js";
import { markdownToSlack } from "./mrkdwn.js";
import { parseSlackAddress, slackBlocks, withTimeoutSignal, type SlackBlocks } from "./outbound.js";

const string: JsonSchemaObject = { type: "string" };
const SAME_THREAD_HINT = "Posted to the originating user thread.";
const addressing = { channel: string, target: string, threadId: string, ts: string };

function schema(actions: string[], properties: Record<string, JsonSchemaObject>): JsonSchemaObject {
  return {
    type: "object", required: ["action"], additionalProperties: false,
    properties: { action: { type: "string", enum: actions }, ...addressing, ...properties },
  };
}

function optionalString(params: Record<string, unknown>, key: string): string | undefined {
  const value = params[key];
  return typeof value === "string" && value.trim() ? value : undefined;
}

function required(value: string | undefined, field: string): string {
  if (!value) throw new Error(`${field} is required`);
  return value;
}

function textOrBlocks(text: string | undefined, blocks: SlackBlocks | undefined): string {
  return required(text ?? (blocks?.length ? "Slack message" : undefined), "text or blocks");
}

function optionalLimit(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1) throw new Error("limit must be a positive integer");
  return value;
}

function jsonResult(value: Record<string, unknown>): ToolExecutionResult {
  return { content: [{ type: "text", text: JSON.stringify(value) }], details: value };
}

function apiResult(response: WebAPICallResult, extra?: Record<string, unknown>): ToolExecutionResult {
  if (!response.ok) throw new Error(response.error ?? "Slack API call failed");
  return jsonResult({ ...response, ...extra });
}

export function createSlackTools(adapter: SlackAdapter): OodaTool[] {
  function destination(params: Record<string, unknown>, ctx: ToolCallContext) {
    const conversation = ctx.principal.medium === "slack" && ctx.principal.channelId
      ? null : adapter.host.transcripts.getConversation(ctx.conversationId);
    const current = conversation?.medium === "slack"
      ? { channelId: conversation.nativeChannelId, threadId: conversation.threadId, accountId: conversation.accountId }
      : ctx.principal.medium === "slack" ? ctx.principal : {};
    const channel = optionalString(params, "channel");
    const target = optionalString(params, "target");
    const isMedium = channel?.trim().toLowerCase() === "slack";
    if (isMedium && !target) throw new Error('target is required when channel is "slack"');
    const rawAddress = isMedium ? target : channel ?? target;
    const address = rawAddress ? parseSlackAddress(rawAddress) : undefined;
    if (!isMedium && channel && target && !isDeepStrictEqual(address, parseSlackAddress(target))) {
      throw new Error("channel and target conflict; provide one Slack address or matching values");
    }
    const channelId = address ? ("channelId" in address ? address.channelId : address.userId) : current.channelId ?? undefined;
    const explicitThread = optionalString(params, "threadId");
    // A subagent has no implicit Slack route, but its principal still carries the thread it was spawned from.
    const origin = current.channelId ? current : ctx.principal;
    return {
      explicitThread, channelId, rawAddress,
      /** Non-blocking guidance for a subagent that wrote into the thread it came from. Cron has no parent to report to. */
      hint: (target: MediumDeliveryTarget) => ctx.lane === "subagent" && origin.channelId
        && target.channelId === origin.channelId && (target.threadId ?? null) === (origin.threadId ?? null)
        ? { hint: SAME_THREAD_HINT } : undefined,
      target: () => ({
        channelId: required(channelId, "channel or target"),
        threadId: explicitThread ?? (channelId === current.channelId ? current.threadId : undefined),
        accountId: current.accountId,
      }),
    };
  }

  const message: OodaTool = {
    name: "message",
    label: "Slack Message",
    description: "Send, read, edit or delete Slack messages; manage reactions, look up members, open DMs, or transfer files. Use Slack IDs and message timestamps. Send/edit text uses standard Markdown when formatting is enabled (unless blocks are passed).",
    parameters: schema([
      "send", "read", "react", "reactions", "member-info", "download-file", "upload-file", "edit", "delete", "conversation-open",
    ], {
      text: string, limit: { type: "integer", minimum: 1 }, emoji: string, userId: string,
      fileId: string, url: string, path: string, name: string,
      blocks: { anyOf: [string, { type: "array", items: { type: "object", required: ["type"], properties: { type: string } } }] },
    }),
    async execute(params, ctx) {
      const web = adapter.webClient;
      const readWeb = adapter.readWebClient;
      const cfg = adapter.config;
      const get = (key: string) => optionalString(params, key);
      let resolved: ReturnType<typeof destination> | undefined;
      const route = () => (resolved ??= destination(params, ctx));
      const channel = () => required(route().channelId, "channel or target");
      const ts = () => required(get("ts"), "ts");
      const user = get("userId")?.replace(/^<@([^>|]+)(?:\|[^>]+)?>$/, "$1");
      const blocks = () => params.blocks === undefined ? undefined
        : slackBlocks(typeof params.blocks === "string" ? JSON.parse(params.blocks) : params.blocks);
      switch (params.action) {
        case "send": {
          const dest = route();
          const body = blocks();
          const text = textOrBlocks(get("text"), body);
          const requested = dest.target();
          const posts = await adapter.withReplyTarget(requested, ctx, dest.explicitThread, (target, confirm) =>
            adapter.send({ ...target, channelId: dest.rawAddress ?? target.channelId }, text, body, ctx, confirm));
          return jsonResult({ ...posts[0], messageIds: posts.map((post) => post.ts), ...dest.hint(requested) });
        }
        case "read": {
          const dest = route();
          const args = { channel: channel(), limit: optionalLimit(params.limit) };
          return apiResult(dest.explicitThread
            ? await readWeb.conversations.replies({ ...args, ts: dest.explicitThread })
            : await readWeb.conversations.history(args));
        }
        case "react":
          return apiResult(await web.reactions.add({ channel: channel(), timestamp: ts(), name: required(get("emoji") ?? get("name"), "emoji").replace(/^:|:$/g, "") }));
        case "reactions":
          return apiResult(await readWeb.reactions.get({ channel: channel(), timestamp: ts() }));
        case "member-info":
          return apiResult(user ? await readWeb.users.info({ user }) : await readWeb.users.list({ limit: optionalLimit(params.limit) }));
        case "download-file": {
          const fileId = get("fileId");
          const url = get("url");
          let file: SlackFile | undefined;
          if (fileId) {
            const response = await web.files.info({ file: fileId });
            apiResult(response);
            file = response.file;
          } else if (url) {
            file = { name: get("name"), url_private_download: url };
          }
          if (!file) throw new Error(fileId ? "Slack did not return the file" : "fileId or url is required");
          const signal = withTimeoutSignal(cfg.toolDownloadTimeoutMs, ctx.signal);
          const { localPath, name, mimeType } = await downloadSlackFile(cfg, file, signal);
          return jsonResult({ localPath, name, mimeType });
        }
        case "upload-file": {
          const dest = route();
          const file = path.resolve(ctx.workspace, expandHome(required(get("path"), "path")));
          const requested = dest.target();
          return adapter.withReplyTarget(requested, ctx, dest.explicitThread, async (target, confirm) => {
            const text = get("text");
            const comment = text && cfg.formatMrkdwn ? markdownToSlack(text) : text;
            const filename = get("name") ?? path.basename(file);
            const upload = { file, filename, channel_id: target.channelId, initial_comment: comment };
            const response = await adapter.write(ctx, target, "upload", () => web.files.uploadV2(
              target.threadId ? { ...upload, thread_ts: target.threadId } : upload,
            ), undefined, { hasText: Boolean(text?.trim()), fileName: filename });
            confirm?.();
            return apiResult(response, dest.hint(requested));
          });
        }
        case "edit": {
          const body = blocks();
          return apiResult(await adapter.update(route().target(), ts(), textOrBlocks(get("text"), body), body, ctx));
        }
        case "delete": {
          const target = route().target();
          const messageId = ts();
          return apiResult(await adapter.write(ctx, target, "delete", () => web.chat.delete({ channel: target.channelId, ts: messageId }), messageId));
        }
        case "conversation-open":
          return apiResult(await web.conversations.open({ users: required(user, "userId") }));
        default:
          throw new Error(`Unknown message action: ${String(params.action)}`);
      }
    },
  };

  return [message];
}
