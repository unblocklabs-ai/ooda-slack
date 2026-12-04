import { isSilentReply, SILENT_SENTINELS, startTimer } from "@unblocklabs/ooda-sdk";
import type { TurnEvent } from "@unblocklabs/ooda-sdk";
import { boundedText, isDefiniteCreateRejection, slackError, splitSlackText } from "./outbound.js";
import { SlackMessageSlot } from "./slot.js";
import type { ReplyWriter } from "./writer.js";

type NativeStream = NonNullable<ReturnType<ReplyWriter["startStream"]>> & {
  offset: number;
  messageTs?: string;
  failure?: { rejected: boolean; code?: string };
};

function looksLikeSilentPrefix(text: string, lane?: string): boolean {
  const token = text.trim().replace(/^`|`$/g, "");
  return SILENT_SENTINELS.NO_REPLY.startsWith(token)
    || ((lane === "cron" || lane === "heartbeat") && SILENT_SENTINELS.HEARTBEAT_OK.startsWith(token));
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
  private stream?: NativeStream | "legacy";
  private buffer = "";
  private cancelTimer?: () => void;
  private inFlight?: Promise<void>;
  private dirty = false;
  private finished = false;
  private nextFlushAt = 0;
  constructor(
    private readonly writer: ReplyWriter,
    private readonly recipient: Parameters<ReplyWriter["startStream"]>[0],
    private readonly lane?: string,
  ) {}

  private get cfg() { return this.writer.config; }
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
    if (this.finished || !this.dirty || this.cancelTimer || this.inFlight
      || (typeof this.stream === "object" && this.stream.failure)) return;
    this.cancelTimer = startTimer(Math.max(0, this.nextFlushAt - Date.now()), () => {
      this.cancelTimer = undefined;
      this.dirty = false;
      if (looksLikeSilentPrefix(this.buffer, this.lane) && !this.active.size && !this.completed.size
        && [...this.slots.values()].every((slot) => slot.empty)) {
        return;
      }
      this.inFlight = this.flush().catch((error: unknown) => this.writer.warn(error)).finally(() => {
        this.nextFlushAt = typeof this.stream === "object" ? 0 : Date.now() + this.cfg.streamThrottleMs;
        this.inFlight = undefined;
        this.schedule();
      });
    });
  }

  private async flush(): Promise<void> {
    if (!this.stream && this.buffer.trim()) {
      const delivery = this.writer.startStream(this.recipient);
      this.stream = delivery ? { ...delivery, offset: 0 } : "legacy";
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
      if (result !== null) {
        const ts = stream.streamer.ts;
        if (!result.ok || !ts) throw new Error("Slack stream append did not confirm a message timestamp");
        stream.messageTs = ts;
        this.writer.confirmVisible();
      }
    } catch (error) {
      this.failNative(stream, error);
    }
  }

  private failNative(stream: NativeStream, error: unknown): void {
    const code = slackError(error);
    const rejected = !stream.messageTs && isDefiniteCreateRejection(error);
    // stop() can create an empty stream before trying to publish its buffered text.
    stream.messageTs ??= stream.streamer.ts;
    stream.failure = { rejected, code };
    if (!rejected) {
      this.writer.warn(new Error(`Slack native reply may already be visible; not reposting (${code ?? (error instanceof Error ? error.message : String(error))})`));
    }
  }

  async finish(text: string, noReply = false): Promise<void> {
    this.finished = true;
    this.cancelTimer?.();
    await this.inFlight;
    this.active.clear();
    const isSilent = noReply || isSilentReply(text, this.lane);
    const final = isSilent ? "" : text.trim() ? text : this.progress();
    if (typeof this.stream !== "object" || await this.finishNative(this.stream, final)) await this.render(final, true);
    if (!final) this.writer.confirmVisible(); // Terminal silence also releases the parent barrier.
  }

  /** Returns true only when a replacement legacy create is safe. */
  private async finishNative(stream: NativeStream, text: string): Promise<boolean> {
    const rewritten = !text.startsWith(this.buffer.slice(0, stream.offset));
    if (text && !stream.failure && (!rewritten || stream.messageTs)) {
      if (!rewritten) await this.appendNative(stream, text);
      if (!stream.failure) {
        try {
          const result = await stream.streamer.stop();
          const ts = result.ts ?? result.message?.ts ?? stream.streamer.ts;
          if (!result.ok || !ts) throw new Error("Slack stopStream did not confirm a message timestamp");
          stream.messageTs = ts;
          this.writer.confirmVisible();
        } catch (error) {
          this.failNative(stream, error);
        }
      }
      if (!stream.failure && stream.messageTs) {
        const ts = stream.messageTs;
        try {
          // Native streams are append-only; a rewrite must succeed in place before we commit.
          if (rewritten) await this.writer.update(ts, this.writer.format(text));
        } catch (error) {
          stream.record("unknown", ts, slackError(error));
          throw error;
        }
        stream.record("committed", ts);
        return false;
      }
    }
    const { messageTs, failure } = stream;
    if (failure && !failure.rejected && (text || !messageTs)) {
      stream.record("unknown", messageTs, failure.code);
      return false;
    }
    // Do not stop/flush a silent draft, even if the last append was unconfirmed.
    try {
      if (messageTs) await this.writer.delete(messageTs);
      stream.record("failed", messageTs, failure?.code);
    } catch (error) {
      stream.record("unknown", messageTs, slackError(error));
      throw error;
    }
    return Boolean(text);
  }

  private async render(text: string, final = false): Promise<void> {
    const chunks = splitSlackText(this.writer.format(text));
    for (const [i, chunk] of chunks.entries()) {
      const slot = this.slots.get(i) ?? new SlackMessageSlot();
      this.slots.set(i, slot);
      if (final && slot.uncertain) {
        this.writer.warnSkippedFinal(i);
        continue;
      }
      await slot.render(chunk, {
        post: (operationId) => this.writer.post(chunk, operationId),
        update: (ts) => this.writer.update(ts, chunk),
      });
    }
    for (const [i, slot] of this.slots) {
      if (i < chunks.length) continue;
      await slot.delete((ts) => this.writer.delete(ts));
      if (slot.empty) this.slots.delete(i);
    }
  }
}
