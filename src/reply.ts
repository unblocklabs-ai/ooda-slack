import { isSilentReply, SILENT_SENTINELS, startTimer } from "@unblocklabs/ooda-sdk";
import type { TurnEvent } from "@unblocklabs/ooda-sdk";
import { isDefiniteCreateRejection, MAX_PLAIN_TEXT, MAX_STREAM_TEXT, slackError, splitSlackText, withTimeoutSignal } from "./outbound.js";
import { SlackMessageSlot } from "./slot.js";
import type { ReplyWriter } from "./writer.js";

type NativeStream = NonNullable<ReturnType<ReplyWriter["startStream"]>> & {
  offset: number;
  ts?: string;
};

type ReplyDelivery =
  | { kind: "pending" | "legacy" }
  | { kind: "native"; stream: NativeStream }
  | { kind: "nativeClosed"; stream: NativeStream; ts: string }
  | { kind: "nativeBroken"; stream: NativeStream; ts: string; code?: string }
  | { kind: "nativeRejected" | "nativeUncertain"; stream: NativeStream; ts?: string; code?: string };

function looksLikeSilentPrefix(text: string, lane?: string): boolean {
  const token = text.trim().replace(/^`|`$/g, "");
  return SILENT_SENTINELS.NO_REPLY.startsWith(token)
    || ((lane === "cron" || lane === "heartbeat") && SILENT_SENTINELS.HEARTBEAT_OK.startsWith(token));
}

/** A logical reply owns its segments, with at most one render in flight. */
export class SlackReply {
  private readonly slots = new Map<number, SlackMessageSlot>();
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
    if (event.type !== "delta" || !this.cfg.streamEdits) return;
    this.buffer += event.text;
    this.dirty = true;
    this.schedule();
  }

  private schedule(): void {
    if (this.finished || !this.dirty || this.cancelTimer || this.inFlight || this.writer.shutdownSignal.aborted
      || (this.delivery.kind !== "pending" && this.delivery.kind !== "legacy" && this.delivery.kind !== "native")) return;
    const at = this.delivery.kind === "native" ? 0 : this.nextFlushAt;
    this.cancelTimer = startTimer(Math.max(0, at - Date.now()), () => {
      this.cancelTimer = undefined;
      this.dirty = false;
      // A draft never shows text that may still become a silent sentinel.
      if (looksLikeSilentPrefix(this.buffer, this.lane)) return;
      const signal = this.flushSignal();
      this.inFlight = this.flush(signal).catch((error: unknown) => this.writer.warn(error)).finally(() => {
        this.nextFlushAt = this.delivery.kind === "native" ? 0 : Date.now() + this.cfg.streamThrottleMs;
        this.inFlight = undefined;
        this.schedule();
      });
    });
  }

  private flushSignal(): AbortSignal {
    return withTimeoutSignal(this.cfg.replyFlushTimeoutMs, this.writer.shutdownSignal);
  }

  private async flush(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return;
    if (this.delivery.kind === "pending") {
      const delivery = this.writer.startStream(this.recipient);
      this.delivery = delivery ? { kind: "native", stream: { ...delivery, offset: 0 } } : { kind: "legacy" };
    }
    if (this.delivery.kind === "native") {
      await this.appendNative(this.delivery.stream, this.buffer, signal);
    }
    if (this.delivery.kind === "legacy") {
      await this.render(this.buffer, signal);
    }
  }

  private async appendNative(stream: NativeStream, text: string, signal?: AbortSignal): Promise<void> {
    if (text.length > MAX_STREAM_TEXT) {
      if (!stream.ts) {
        stream.record("failed");
        this.delivery = { kind: "legacy" };
        return;
      }
      const ts = await this.closeNative(stream, "overflow");
      if (ts) this.delivery = { kind: "nativeClosed", stream, ts };
      return;
    }
    const tail = text.slice(stream.offset);
    if (!tail) return;
    const endWrite = this.writer.beginWrite();
    try {
      const result = await this.writer.streamWrite(signal, () => stream.streamer.append({ markdown_text: tail }));
      stream.offset = text.length;
      if (result === null) {
        endWrite("noop");
      } else {
        const ts = stream.streamer.ts;
        if (!result.ok || !ts) {
          endWrite("uncertain");
          throw new Error("Slack stream append did not confirm a message timestamp");
        }
        stream.ts = ts;
        endWrite("sent");
        this.writer.confirmVisible();
      }
    } catch (error) {
      endWrite(!stream.ts && isDefiniteCreateRejection(error) ? "noop" : "uncertain");
      this.failNative(stream, error, "append");
    }
  }

  private failNative(stream: NativeStream, error: unknown, stage: "append" | "overflow" | "stop"): void {
    const code = slackError(error);
    // stop() can create an empty stream before trying to publish its buffered text.
    const ts = stream.ts ?? stream.streamer.ts;
    const rejected = !stream.ts && isDefiniteCreateRejection(error);
    this.delivery = stage !== "stop" && ts
      ? { kind: "nativeBroken", stream, ts, code }
      : { kind: rejected ? "nativeRejected" : "nativeUncertain", stream, ts, code };
    if (!ts || !rejected) this.writer.settleCreate(rejected ? "rejected" : "uncertain");
    if (!rejected) this.writer.warn(error);
  }

  async finish(text: string, noReply = false): Promise<void> {
    this.finished = true;
    this.cancelTimer?.();
    await this.inFlight;
    const final = noReply || isSilentReply(text, this.lane) || !text.trim() ? "" : text;
    if (await this.finishNative(final)) await this.render(final, this.writer.shutdownSignal, true);
  }

  private async stopNative(stream: NativeStream, text: string): Promise<boolean> {
    const rewritten = !text.startsWith(this.buffer.slice(0, stream.offset));
    if (!text || (rewritten && !stream.ts)) return false;
    if (!rewritten) await this.appendNative(stream, text, this.flushSignal());
    if (this.delivery.kind !== "native") return false;
    const ts = await this.closeNative(stream, "stop");
    if (!ts) return false;
    // Native streams are append-only; a rewrite must succeed before we commit the final reply.
    if (rewritten) await this.completeNativeEdit(stream, ts, text);
    else stream.record("committed", ts);
    return true;
  }

  private async closeNative(stream: NativeStream, stage: "overflow" | "stop"): Promise<string | undefined> {
    let ts: string | undefined;
    const endWrite = this.writer.beginWrite();
    try {
      const result = await this.writer.streamWrite(this.flushSignal(), () => stream.streamer.stop());
      ts = result.ts ?? result.message?.ts ?? stream.streamer.ts;
      if (!result.ok || !ts) {
        endWrite("uncertain");
        throw new Error("Slack stopStream did not confirm a message timestamp");
      }
      endWrite("sent");
    } catch (error) {
      endWrite(!stream.ts && isDefiniteCreateRejection(error) ? "noop" : "uncertain");
      this.failNative(stream, error, stage);
      return;
    }
    this.writer.confirmVisible();
    return ts;
  }

  /** Returns true only when a replacement legacy create is safe. */
  private async finishNative(text: string): Promise<boolean> {
    if (this.delivery.kind === "native" && await this.stopNative(this.delivery.stream, text)) return false;
    const delivery = this.delivery;
    if (!("stream" in delivery)) return true;
    const { stream } = delivery;
    const ts = delivery.kind === "native" ? stream.ts : delivery.ts;
    const code = "code" in delivery ? delivery.code : undefined;
    if (text && (delivery.kind === "nativeClosed" || delivery.kind === "nativeBroken")) {
      if (delivery.kind === "nativeBroken") {
        try {
          await this.writer.stopBrokenStream(delivery.ts, this.flushSignal());
        } catch (error) {
          this.writer.warn(error); // Still try the idempotent edit; the stream may already be closed.
        }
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
      const finalTs = await this.render(text, this.writer.shutdownSignal, true, ts);
      stream.record(finalTs === ts ? "committed" : finalTs ? "failed" : "unknown", ts);
    } catch (error) {
      stream.record("unknown", ts, slackError(error));
      throw error;
    }
  }

  private async render(text: string, signal: AbortSignal, final = false, knownTs?: string): Promise<string | undefined> {
    const limit = this.cfg.formatMrkdwn ? (knownTs ? MAX_STREAM_TEXT : undefined) : MAX_PLAIN_TEXT;
    const chunks = splitSlackText(text, limit);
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
