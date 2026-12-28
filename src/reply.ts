import { isSilentReply, SILENT_SENTINELS, startTimer } from "@unblocklabs/ooda-sdk";
import type { TurnEvent } from "@unblocklabs/ooda-sdk";
import { DRAFT_UNEDITABLE, isDefiniteCreateRejection, isUneditableMessage, MAX_STREAM_TEXT, replyChunkId, SlackDraftUneditableError, slackError, splitReply, withTimeoutSignal, type ReplyChunkState } from "./outbound.js";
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
  | { kind: "nativeRejected"; stream: NativeStream; ts?: undefined; code?: string }
  | { kind: "nativeUncertain"; stream: NativeStream; ts?: string; code?: string };

/** `ChatStreamer` falls back to its own default when we pass no buffer size. */
const SDK_STREAM_BUFFER_SIZE = 256;

function looksLikeSilentPrefix(text: string, lane?: string): boolean {
  const token = text.trim().replace(/^`|`$/g, "");
  return SILENT_SENTINELS.NO_REPLY.startsWith(token)
    || ((lane === "cron" || lane === "heartbeat") && SILENT_SENTINELS.HEARTBEAT_OK.startsWith(token));
}

/** The core outbox row behind a reply, with the chunks an interrupted attempt left in Slack. */
export type DurableReply = { operationId: string; stream: boolean; chunks: ReplyChunkState[] };
/** `retry` is always safe: recovery only creates chunks that provably do not exist, and edits the rest. */
export type ReplyOutcome = { outcome: "delivered" | "retry" | "unknown"; messageId?: string };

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
  private operationId?: string;
  /** Chunk 0 is a native stream's message; later chunks and all sizes follow the stream layout. */
  private streamLayout = false;
  /** An adopted stream may still be open, and Slack only edits closed ones. */
  private adoptedStream?: string;
  private touched = false;
  private messageId?: string;
  private unconfirmed?: "retry" | "unknown";
  constructor(
    private readonly writer: ReplyWriter,
    private readonly recipient: Parameters<ReplyWriter["startStream"]>[0],
    private readonly lane?: string,
    durable?: DurableReply,
  ) {
    this.operationId = durable?.operationId;
    if (!durable?.chunks.some(({ kind }) => kind !== "absent")) return;
    this.delivery = { kind: "legacy" };
    this.streamLayout = durable.stream;
    for (const [i, chunk] of durable.chunks.entries()) {
      const ts = "ts" in chunk ? chunk.ts : undefined;
      const uncertain = !ts && chunk.kind !== "absent";
      this.slots.set(i, new SlackMessageSlot({ operationId: this.chunkId(i), ts, uncertain, uneditable: chunk.kind === "uneditable" }));
      if (i === 0 && durable.stream) this.adoptedStream = ts;
    }
  }

  private chunkId(index: number): string | undefined {
    return this.operationId && replyChunkId(this.operationId, this.streamLayout, index);
  }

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
    this.touched = true;
    if (this.delivery.kind === "pending") {
      const delivery = this.writer.startStream(this.recipient, this.operationId && replyChunkId(this.operationId, true, 0));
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
    // Below the buffer size the SDK sends nothing, so there is nothing to record yet.
    if (text.length >= (this.cfg.streamBufferSize || SDK_STREAM_BUFFER_SIZE)) stream.begin();
    const endWrite = this.writer.beginWrite();
    try {
      const result = await this.writer.streamWrite(signal, () => stream.streamer.append({ markdown_text: tail }));
      if (this.operationId && !stream.ts && stream.streamer.ts) stream.record("draft", stream.streamer.ts);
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
    const ts = stream.ts ?? stream.streamer.ts;
    if (!ts && isDefiniteCreateRejection(error)) {
      // Recovery would read a leftover `in_flight` row as an ambiguous create, so release a durable one right away.
      if (this.operationId) stream.record("failed", undefined, code);
      this.delivery = { kind: "nativeRejected", stream, code };
      this.writer.settleCreate("rejected");
      return;
    }
    this.delivery = stage !== "stop" && ts
      ? { kind: "nativeBroken", stream, ts, code }
      : { kind: "nativeUncertain", stream, ts, code };
    this.writer.settleCreate("uncertain");
    this.writer.warn(error);
  }

  /** Stops draft updates and waits for the one in flight. The message and its receipts stay for boot recovery. */
  async suspend(): Promise<void> {
    this.finished = true;
    this.cancelTimer?.();
    await this.inFlight;
  }

  private finalText(text: string, noReply: boolean): string {
    return noReply || isSilentReply(text, this.lane) || !text.trim() ? "" : text;
  }

  async finish(text: string, noReply = false): Promise<ReplyOutcome> {
    await this.suspend();
    const final = this.finalText(text, noReply);
    if (await this.finishNative(final)) this.messageId = await this.render(final, this.writer.shutdownSignal, true);
    return { outcome: this.unconfirmed ?? "delivered", messageId: this.messageId };
  }

  /** Ends a turn whose answer was not committed. A later attempt still owns the durable ID, so a notice never uses it. */
  async finishUncommitted(text: string, noReply = false): Promise<void> {
    if (!this.operationId) {
      await this.finish(text, noReply);
      return;
    }
    await this.suspend();
    const notice = this.finalText(text, noReply);
    // A silent turn that never wrote may be a claim miss: an adopted draft then belongs to whoever holds the claim.
    if (!notice && !this.touched) return;
    await this.finish("", true).catch((error: unknown) => this.writer.warn(error));
    if (!notice) return;
    this.operationId = undefined;
    this.streamLayout = false;
    this.slots.clear();
    await this.render(notice, this.writer.shutdownSignal, true);
  }

  private async stopNative(stream: NativeStream, text: string): Promise<boolean> {
    // Without a timestamp all text is still in the SDK's buffer, and stop() would take two requests to publish it.
    // One ordinary post leaves no window for a crash between them.
    if (!text || !stream.ts) return false;
    const rewritten = !text.startsWith(this.buffer.slice(0, stream.offset));
    if (!rewritten) await this.appendNative(stream, text, this.flushSignal());
    if (this.delivery.kind !== "native") return false;
    const ts = await this.closeNative(stream, "stop");
    if (!ts) return false;
    // Native streams are append-only; a rewrite must succeed before we commit the final reply.
    if (rewritten) await this.completeNativeEdit(stream, ts, text);
    else {
      stream.record("committed", ts);
      this.messageId = ts;
    }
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
      endWrite("uncertain");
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
      this.unconfirmed = ts ? "retry" : "unknown";
      return false;
    }
    // Do not stop/flush a silent draft, even if the last append was unconfirmed.
    try {
      if (ts) await this.writer.delete(ts, this.flushSignal());
      stream.record("failed", ts, code);
    } catch (error) {
      stream.record("unknown", ts, slackError(error));
      throw error;
    }
    return Boolean(text);
  }

  private async completeNativeEdit(stream: NativeStream, ts: string, text: string): Promise<void> {
    this.streamLayout = true;
    if (this.operationId) {
      // Each chunk settles its own receipt, and an unconfirmed edit keeps the draft's.
      this.messageId = await this.render(text, this.writer.shutdownSignal, true, ts);
      return;
    }
    try {
      // A lost timestamp can leave us with a fresh final post instead.
      const finalTs = await this.render(text, this.writer.shutdownSignal, true, ts);
      stream.record(finalTs === ts ? "committed" : finalTs ? "failed" : "unknown", ts);
    } catch (error) {
      if (error instanceof SlackDraftUneditableError) stream.record("failed", ts, DRAFT_UNEDITABLE);
      else stream.record("unknown", ts, slackError(error));
      throw error;
    }
  }

  private async render(text: string, signal: AbortSignal, final = false, knownTs?: string): Promise<string | undefined> {
    const chunks = splitReply(text, this.streamLayout, this.cfg.formatMrkdwn);
    if (chunks.length && this.adoptedStream) {
      const ts = this.adoptedStream;
      this.adoptedStream = undefined;
      await this.writer.stopBrokenStream(ts, signal).catch(() => {}); // Usually closed already; the edit decides.
    }
    let firstTs: string | undefined;
    for (const [i, chunk] of chunks.entries()) {
      if (final) signal.throwIfAborted();
      if (signal.aborted) break;
      const chunkId = this.chunkId(i);
      const slot = this.slots.get(i) ?? new SlackMessageSlot({ operationId: chunkId });
      this.slots.set(i, slot);
      const replaceDraft = slot.unconfirmedEdit;
      if (replaceDraft && !final) continue;
      if (replaceDraft) {
        // An HTTP abort doesn't order the server-side edit. Retire its timestamp before replacing it.
        await slot.delete((ts) => this.writer.delete(ts, signal));
        if (chunkId) this.writer.settleChunk(chunkId, "failed");
      }
      const delivery = {
        post: (operationId: string) => this.writer.post(chunk, operationId, signal, !final && Boolean(chunkId)),
        update: (ts: string) => this.writer.update(ts, chunk, signal, final),
      };
      let result = await slot.render(chunk, delivery, i === 0 ? knownTs : undefined);
      if (final && result.kind === "lost") {
        if (isUneditableMessage(result.code)) {
          // The draft is still visible, so a replacement would duplicate it.
          if (chunkId) this.writer.settleChunk(chunkId, "failed", result.ts, DRAFT_UNEDITABLE);
          throw new SlackDraftUneditableError();
        }
        if (chunkId) this.writer.settleChunk(chunkId, "failed", result.ts);
        result = await slot.render(chunk, { ...delivery, replaceLost: true });
      }
      // A create that carried the final text committed itself; an earlier draft commits now.
      if (final && chunkId && result.kind === "posted") this.writer.settleChunk(chunkId, "committed", result.ts);
      if (result.kind === "created" || result.kind === "posted") {
        if (i === 0) firstTs = result.ts;
      } else if (final) {
        this.unconfirmed = "unknown";
        this.writer.warnSkippedFinal(i);
      }
    }
    for (const [i, slot] of this.slots) {
      if (i < chunks.length) continue;
      if (final) signal.throwIfAborted();
      if (signal.aborted) break;
      await slot.delete((ts) => this.writer.delete(ts, signal));
      if (final && !text && slot.uncertain) this.unconfirmed = "unknown";
      if (!slot.empty) continue;
      const chunkId = this.chunkId(i);
      if (chunkId) this.writer.settleChunk(chunkId, "failed");
      this.slots.delete(i);
    }
    return firstTs;
  }
}
