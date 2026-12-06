import { isSilentReply, SILENT_SENTINELS, startTimer } from "@unblocklabs/ooda-sdk";
import type { TurnEvent } from "@unblocklabs/ooda-sdk";
import { boundedText, isDefiniteCreateRejection, slackError, splitSlackText } from "./outbound.js";
import { SlackMessageSlot } from "./slot.js";
import type { ReplyWriter } from "./writer.js";

type NativeStream = NonNullable<ReturnType<ReplyWriter["startStream"]>> & {
  offset: number;
  ts?: string;
};

type ReplyDelivery =
  | { kind: "pending" | "legacy" }
  | { kind: "native"; stream: NativeStream }
  | { kind: "nativeBroken"; stream: NativeStream; ts: string; code?: string }
  | { kind: "nativeRejected" | "nativeUncertain"; stream: NativeStream; ts?: string; code?: string };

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
  private delivery: ReplyDelivery = { kind: "pending" };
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
    if (this.finished || !this.dirty || this.cancelTimer || this.inFlight || this.writer.shutdownSignal.aborted
      || (this.delivery.kind !== "pending" && this.delivery.kind !== "legacy" && this.delivery.kind !== "native")) return;
    this.cancelTimer = startTimer(Math.max(0, this.nextFlushAt - Date.now()), () => {
      this.cancelTimer = undefined;
      this.dirty = false;
      if (looksLikeSilentPrefix(this.buffer, this.lane) && !this.active.size && !this.completed.size
        && [...this.slots.values()].every((slot) => slot.empty)) {
        return;
      }
      const signal = this.flushSignal();
      this.inFlight = this.flush(signal).catch((error: unknown) => this.writer.warn(error)).finally(() => {
        this.nextFlushAt = this.delivery.kind === "native" ? 0 : Date.now() + this.cfg.streamThrottleMs;
        this.inFlight = undefined;
        this.schedule();
      });
    });
  }

  private flushSignal(): AbortSignal {
    const shutdown = this.writer.shutdownSignal;
    return this.cfg.replyFlushTimeoutMs ? AbortSignal.any([shutdown, AbortSignal.timeout(this.cfg.replyFlushTimeoutMs)]) : shutdown;
  }

  private async flush(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return;
    if (this.delivery.kind === "pending" && this.buffer.trim()) {
      const delivery = this.writer.startStream(this.recipient);
      this.delivery = delivery ? { kind: "native", stream: { ...delivery, offset: 0 } } : { kind: "legacy" };
    }
    if (this.delivery.kind === "native") {
      await this.appendNative(this.delivery.stream, this.buffer, signal);
    } else {
      await this.render([this.buffer, this.progress()].filter((part) => part.trim()).join("\n\n"), signal);
    }
  }

  private async appendNative(stream: NativeStream, text: string, signal?: AbortSignal): Promise<void> {
    const tail = text.slice(stream.offset);
    if (!tail) return;
    try {
      const result = await this.writer.streamWrite(signal, () => stream.streamer.append({ markdown_text: tail }));
      stream.offset = text.length;
      if (result !== null) {
        const ts = stream.streamer.ts;
        if (!result.ok || !ts) throw new Error("Slack stream append did not confirm a message timestamp");
        stream.ts = ts;
        this.writer.confirmVisible();
      }
    } catch (error) {
      this.failNative(stream, error, "append");
    }
  }

  private failNative(stream: NativeStream, error: unknown, stage: "append" | "stop"): void {
    const code = slackError(error);
    // stop() can create an empty stream before trying to publish its buffered text.
    const ts = stream.ts ?? stream.streamer.ts;
    const rejected = !stream.ts && isDefiniteCreateRejection(error);
    this.delivery = stage === "append" && ts
      ? { kind: "nativeBroken", stream, ts, code }
      : { kind: rejected ? "nativeRejected" : "nativeUncertain", stream, ts, code };
    if (!ts || !rejected) this.writer.settleCreate(rejected ? "rejected" : "uncertain");
    if (!rejected) this.writer.warn(error);
  }

  async finish(text: string, noReply = false): Promise<void> {
    this.finished = true;
    this.cancelTimer?.();
    await this.inFlight;
    this.active.clear();
    const isSilent = noReply || isSilentReply(text, this.lane);
    const final = isSilent ? "" : text.trim() ? text : this.progress();
    if (await this.finishNative(final)) await this.render(final, this.writer.shutdownSignal, true);
  }

  /** Returns true only when a replacement legacy create is safe. */
  private async finishNative(text: string): Promise<boolean> {
    if (this.delivery.kind === "native") {
      const { stream } = this.delivery;
      const rewritten = !text.startsWith(this.buffer.slice(0, stream.offset));
      if (text && (!rewritten || stream.ts)) {
        if (!rewritten) await this.appendNative(stream, text, this.flushSignal());
        if (this.delivery.kind === "native") {
          let ts: string | undefined;
          try {
            const result = await this.writer.streamWrite(this.flushSignal(), () => stream.streamer.stop());
            ts = result.ts ?? result.message?.ts ?? stream.streamer.ts;
            if (!result.ok || !ts) throw new Error("Slack stopStream did not confirm a message timestamp");
          } catch (error) {
            this.failNative(stream, error, "stop");
          }
          if (this.delivery.kind === "native" && ts) {
            this.writer.confirmVisible();
            // Native streams are append-only; a rewrite must succeed before we commit the final reply.
            if (rewritten) await this.completeNativeEdit(stream, ts, text);
            else stream.record("committed", ts);
            return false;
          }
        }
      }
    }
    const delivery = this.delivery;
    if (!("stream" in delivery)) return true;
    const { stream } = delivery;
    const ts = delivery.kind === "native" ? stream.ts : delivery.ts;
    const code = delivery.kind === "native" ? undefined : delivery.code;
    if (text && delivery.kind === "nativeBroken") {
      try {
        await this.writer.stopBrokenStream(delivery.ts, this.flushSignal());
      } catch (error) {
        this.writer.warn(error); // Still try the idempotent edit; the stream may already be closed.
      }
      await this.completeNativeEdit(stream, delivery.ts, text);
      return false;
    }
    if (delivery.kind === "nativeUncertain" && (text || !ts)) {
      stream.record("unknown", ts, code);
      return false;
    }
    // Do not stop/flush a silent draft, even if the last append was unconfirmed.
    try {
      if (ts) await this.writer.delete(ts, this.flushSignal());
      if (delivery.kind === "nativeRejected") this.writer.settleCreate("rejected");
      stream.record("failed", ts, code);
    } catch (error) {
      stream.record("unknown", ts, slackError(error));
      throw error;
    }
    return Boolean(text);
  }

  private async completeNativeEdit(stream: NativeStream, ts: string, text: string): Promise<void> {
    try {
      // A lost timestamp can leave us with a fresh final post instead.
      const finalTs = await this.render(text, this.flushSignal(), true, ts);
      stream.record(finalTs === ts ? "committed" : finalTs ? "failed" : "unknown", ts);
    } catch (error) {
      stream.record("unknown", ts, slackError(error));
      throw error;
    }
  }

  private async render(text: string, signal: AbortSignal, final = false, knownTs?: string): Promise<string | undefined> {
    const chunks = splitSlackText(this.writer.format(text));
    let firstTs: string | undefined;
    for (const [i, chunk] of chunks.entries()) {
      if (final) signal.throwIfAborted();
      if (signal.aborted) break;
      const slot = this.slots.get(i) ?? new SlackMessageSlot();
      this.slots.set(i, slot);
      const replaceDraft = slot.unconfirmedEdit;
      if (replaceDraft && !final) continue;
      if (replaceDraft) {
        // An HTTP abort doesn't order the server-side edit. Retire its timestamp before replacing it.
        await slot.delete((ts) => this.writer.delete(ts, signal));
      }
      const delivery = {
        post: (operationId: string) => this.writer.post(chunk, operationId, signal),
        update: (ts: string) => this.writer.update(ts, chunk, signal, final),
      };
      let result = await slot.render(chunk, delivery, i === 0 ? knownTs : undefined);
      if (final && result.kind === "lost") result = await slot.render(chunk, { ...delivery, replaceLost: true });
      if (result.kind === "created" || result.kind === "posted") {
        if (i === 0) firstTs = result.ts;
      } else if (final) {
        this.writer.warnSkippedFinal(i);
      }
    }
    for (const [i, slot] of this.slots) {
      if (i < chunks.length) continue;
      if (final) signal.throwIfAborted();
      if (signal.aborted) break;
      await slot.delete((ts) => this.writer.delete(ts, signal));
      if (slot.empty) this.slots.delete(i);
    }
    return firstTs;
  }
}
