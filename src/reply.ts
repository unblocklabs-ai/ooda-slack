import { ErrorCode, type ChatStreamer } from "@slack/web-api";
import type { TurnEvent } from "@unblocklabs/ooda-sdk";
import type { SlackConfig } from "./config.js";
import { markdownToSlack } from "./mrkdwn.js";
import { boundedText, slackError, splitSlackText, type beginSlackWrite } from "./outbound.js";
import { SlackMessageSlot } from "./slot.js";

interface StreamDelivery {
  streamer: ChatStreamer;
  record: ReturnType<typeof beginSlackWrite>;
}

interface ReplyDelivery {
  nativeStream?(): StreamDelivery | undefined;
  post(text: string, operationId: string): Promise<string>;
  update(ts: string, text: string): Promise<void>;
  delete(ts: string): Promise<void>;
  warn(error: unknown): void;
}

type NativeStream = StreamDelivery & {
  offset: number;
  delivered: boolean;
};

// Slack can report internal errors after writing; only known rejections are safe to fall back from.
const STREAM_REJECTIONS = new Set([
  "missing_scope", "not_allowed_token_type", "channel_not_found", "invalid_arguments", "invalid_arg_name",
  "invalid_auth", "not_authed", "token_revoked", "not_in_channel", "is_archived", "restricted_action",
  "missing_recipient_team_id", "missing_recipient_user_id", "team_not_found", "user_not_found",
  "method_not_supported_for_channel_type", "channel_type_not_supported", "enterprise_is_restricted",
]);

function silentToken(text: string): string {
  return text.trim().replace(/^`+|`+$/g, "");
}

export type ToolCounts = Map<string, { done: number; failed: number }>;

export function countTool(tools: ToolCounts, name: string, isError?: boolean): void {
  const count = tools.get(name) ?? { done: 0, failed: 0 };
  count.done++;
  if (isError) count.failed++;
  tools.set(name, count);
}

export function toolCounts(tools: ToolCounts): string {
  return Array.from(tools, ([name, { done, failed }]) => `${name} ×${done}${failed ? ` (${failed} failed)` : ""}`).join(" · ");
}

/** A logical reply owns its segments, with at most one render in flight. */
export class SlackReply {
  private readonly slots = new Map<number, SlackMessageSlot>();
  private readonly active = new Map<string, string>();
  private readonly completed: ToolCounts = new Map();
  private stream?: NativeStream | "legacy" | "rejected" | "uncertain";
  private buffer = "";
  private timer?: NodeJS.Timeout;
  private inFlight?: Promise<void>;
  private dirty = false;
  private finished = false;
  private nextFlushAt = 0;
  private readonly cfg: SlackConfig;
  private readonly delivery: ReplyDelivery;
  private readonly silentCandidate: boolean;

  constructor(cfg: SlackConfig, delivery: ReplyDelivery, silentCandidate = false) {
    this.cfg = cfg;
    this.delivery = delivery;
    this.silentCandidate = silentCandidate;
  }

  onEvent(event: TurnEvent): void {
    if (this.finished) return;
    if (event.type === "delta" && this.cfg.streamEdits) {
      this.buffer += event.text;
    } else if (event.type === "tool_start" && this.cfg.progressCards) {
      this.active.set(event.toolCallId, event.toolName);
    } else if (event.type === "tool_end" && this.cfg.progressCards) {
      this.active.delete(event.toolCallId);
      countTool(this.completed, event.toolName, event.isError);
    } else {
      return;
    }
    this.dirty = true;
    this.schedule();
  }

  private progress(): string {
    const active = this.active.size ? `Running: ${[...new Set(this.active.values())].join(", ")}` : "";
    const completed = this.completed.size ? `Completed: ${toolCounts(this.completed)}` : "";
    return boundedText([active, completed].filter(Boolean).join(" | "), 500);
  }

  private schedule(): void {
    if (this.finished || !this.dirty || this.timer || this.inFlight || this.stream === "rejected" || this.stream === "uncertain") return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.dirty = false;
      if (this.silentCandidate && "NO_REPLY".startsWith(silentToken(this.buffer)) && !this.active.size && !this.completed.size
        && [...this.slots.values()].every((slot) => slot.empty)) {
        return;
      }
      this.inFlight = this.flush().catch((error: unknown) => this.delivery.warn(error)).finally(() => {
        this.nextFlushAt = !this.delivery.nativeStream || this.stream === "legacy" ? Date.now() + this.cfg.streamThrottleMs : 0;
        this.inFlight = undefined;
        this.schedule();
      });
    }, Math.max(0, this.nextFlushAt - Date.now()));
    this.timer.unref();
  }

  private async flush(): Promise<void> {
    if (!this.stream && this.delivery.nativeStream && this.buffer.trim()) {
      const delivery = this.delivery.nativeStream();
      this.stream = delivery ? { ...delivery, offset: 0, delivered: false } : "legacy";
    }
    if (typeof this.stream === "object") {
      await this.appendNative(this.stream, this.buffer);
    } else {
      await this.render([this.buffer, this.progress()].filter((part) => part.trim()).join("\n\n"));
    }
  }

  private async appendNative(stream: NativeStream, text: string): Promise<void> {
    const tail = text.slice(stream.offset);
    if (!tail) return;
    try {
      const result = await stream.streamer.append({ markdown_text: tail });
      stream.offset = text.length;
      // A null result means the SDK still has the text in its local buffer.
      stream.delivered ||= result !== null;
    } catch (error) {
      await this.failNative(stream, error);
    }
  }

  private async failNative(stream: NativeStream, error: unknown): Promise<void> {
    const code = slackError(error);
    const rejected = (code !== undefined && STREAM_REJECTIONS.has(code))
      || (typeof error === "object" && error !== null && "code" in error && error.code === ErrorCode.RateLimitedError);
    const ts = stream.streamer.ts;
    if (rejected && !stream.delivered) {
      this.stream = "rejected";
      stream.record("failed", ts, code);
      // SDK stop() can create an empty stream before Slack rejects the buffered text.
      if (ts) await this.delivery.delete(ts).catch((error: unknown) => this.delivery.warn(error));
    } else {
      this.stream = "uncertain";
      stream.record("unknown", ts, code);
      this.delivery.warn(new Error(`Slack native reply may already be visible; not reposting (${code ?? (error instanceof Error ? error.message : String(error))})`));
    }
  }

  async finish(text: string, noReply = false): Promise<void> {
    this.finished = true;
    clearTimeout(this.timer);
    await this.inFlight;
    this.active.clear();
    const isSilent = noReply || (this.silentCandidate && silentToken(text) === "NO_REPLY");
    const final = isSilent ? "" : text.trim() ? text : this.progress();
    if (typeof this.stream === "object") await this.finishNative(this.stream, final);
    if (!this.stream || this.stream === "legacy" || this.stream === "rejected") await this.render(final);
  }

  private async finishNative(stream: NativeStream, text: string): Promise<void> {
    if (!text) {
      // A late noReply must not flush the SDK's pending draft.
      const ts = stream.streamer.ts;
      try {
        if (ts) await this.delivery.delete(ts);
        stream.record(!ts && stream.delivered ? "unknown" : "failed", ts);
      } catch (error) {
        stream.record("unknown", ts, slackError(error));
        throw error;
      }
      return;
    }
    const rewritten = !text.startsWith(this.buffer.slice(0, stream.offset));
    if (rewritten && !stream.delivered) {
      stream.record("failed");
      this.stream = "rejected";
      return;
    }
    if (!rewritten) {
      await this.appendNative(stream, text);
      if (this.stream !== stream) return;
    }
    let ts: string;
    try {
      const response = await stream.streamer.stop();
      const receiptTs = response.ts ?? response.message?.ts ?? stream.streamer.ts;
      if (!receiptTs) throw new Error("Slack stopStream did not return a message timestamp");
      ts = receiptTs;
    } catch (error) {
      await this.failNative(stream, error);
      return;
    }
    stream.record("committed", ts);
    // Native streams are append-only. A runner rewrite needs an in-place edit, never another post.
    if (rewritten) await this.delivery.update(ts, this.cfg.formatMrkdwn ? markdownToSlack(text) : text);
  }

  private async render(text: string): Promise<void> {
    const chunks = splitSlackText(this.cfg.formatMrkdwn ? markdownToSlack(text) : text);
    for (const [i, chunk] of chunks.entries()) {
      const slot = this.slots.get(i) ?? new SlackMessageSlot();
      this.slots.set(i, slot);
      await slot.render(chunk, {
        post: (operationId) => this.delivery.post(chunk, operationId),
        update: (ts) => this.delivery.update(ts, chunk),
      });
    }
    for (const [i, slot] of this.slots) {
      if (i < chunks.length) continue;
      await slot.delete((ts) => this.delivery.delete(ts));
      if (slot.empty) this.slots.delete(i);
    }
  }
}
