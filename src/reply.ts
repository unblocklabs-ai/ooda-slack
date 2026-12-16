import type { ChatAppendStreamArguments } from "@slack/web-api";
import { isSilentReply, SILENT_SENTINELS, startTimer } from "@unblocklabs/ooda-sdk";
import type { TurnEvent } from "@unblocklabs/ooda-sdk";
import { boundedText, isDefiniteCreateRejection, slackError, splitSlackText, withTimeoutSignal } from "./outbound.js";
import { PLAN_MAX_TASKS, planProgress, QUIET_REPLY_TOOLS, safeOperation, type TaskStatus } from "./plan.js";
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

type ToolCounts = Map<string, { done: number; failed: number }>;
type StreamChunk = NonNullable<ChatAppendStreamArguments["chunks"]>[number];
type ToolTask = { toolName: string; status: TaskStatus };

function countTool(tools: ToolCounts, name: string, isError?: boolean): void {
  const count = tools.get(name) ?? { done: 0, failed: 0 };
  count.done++;
  if (isError) count.failed++;
  tools.set(name, count);
}

function toolCounts(tools: ToolCounts): string {
  return Array.from(tools, ([name, { done, failed }]) => `${name} ×${done}${failed ? ` (${failed} failed)` : ""}`).join(" · ");
}

/** A logical reply owns its segments, with at most one render in flight. */
export class SlackReply {
  private readonly slots = new Map<number, SlackMessageSlot>();
  private readonly active = new Map<string, string>();
  private readonly completed: ToolCounts = new Map();
  // Native plan rows by tool call; only the first PLAN_MAX_TASKS get rows, every call counts in the title.
  private readonly tasks = new Map<string, ToolTask>();
  private readonly changedTasks = new Set<string>();
  // Once a native stream starts, every fallback footer uses the plan's safe labels instead of tool names.
  private safeProgress = false;
  // Plan-only appends wait out streamThrottleMs so tool bursts share one appendStream; text never waits.
  private nextPlanAt = 0;
  private planTimer = false;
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
      if (QUIET_REPLY_TOOLS.has(event.toolName)) return;
      this.active.set(event.toolCallId, event.toolName);
      this.trackTask(event.toolCallId, event.toolName, "in_progress");
    } else if (event.type === "tool_end" && this.cfg.progressCards) {
      if (QUIET_REPLY_TOOLS.has(event.toolName)) return;
      this.active.delete(event.toolCallId);
      countTool(this.completed, event.toolName, event.isError);
      this.trackTask(event.toolCallId, event.toolName, event.isError ? "error" : "complete");
    } else {
      return;
    }
    this.dirty = true;
    this.schedule();
  }

  private trackTask(id: string, toolName: string, status: TaskStatus): void {
    this.tasks.set(id, { toolName, status });
    this.changedTasks.add(id);
  }

  /** Drains task changes as a plan title plus task rows. Rows never carry raw tool names or arguments. */
  private planChunks(): StreamChunk[] {
    if (!this.changedTasks.size) return [];
    const chunks: StreamChunk[] = [{ type: "plan_update", title: planProgress([...this.tasks.values()]) }];
    let index = 0;
    for (const [id, { toolName, status }] of this.tasks) {
      if (index++ >= PLAN_MAX_TASKS) break;
      if (!this.changedTasks.has(id)) continue;
      const ended = status === "complete" || status === "error";
      chunks.push({ type: "task_update", id, title: safeOperation(toolName, ended, status === "error"), status });
    }
    this.changedTasks.clear();
    return chunks;
  }

  private progress(): string {
    if (this.safeProgress) return this.safeProgressText();
    const active = this.active.size ? `Running: ${[...new Set(this.active.values())].join(", ")}` : "";
    const completed = this.completed.size ? `Completed: ${toolCounts(this.completed)}` : "";
    return boundedText([active, completed].filter(Boolean).join(" | "), 500);
  }

  /** The legacy footer built from plan rows, so it never names a tool. */
  private safeProgressText(): string {
    const running = new Set<string>();
    const finished = new Map<string, number>();
    for (const { toolName, status } of this.tasks.values()) {
      if (status === "in_progress" || status === "pending") {
        running.add(safeOperation(toolName, false));
      } else {
        const label = safeOperation(toolName, true, status === "error");
        finished.set(label, (finished.get(label) ?? 0) + 1);
      }
    }
    const active = running.size ? `Running: ${[...running].join(", ")}` : "";
    const completed = finished.size ? `Completed: ${Array.from(finished, ([label, count]) => `${label} ×${count}`).join(" · ")}` : "";
    return boundedText([active, completed].filter(Boolean).join(" | "), 500);
  }

  /** True when the native stream has visible text to append, as opposed to only plan rows. */
  private nativeTextPending(): boolean {
    return this.delivery.kind === "native" && this.buffer.length > this.delivery.stream.offset
      && !looksLikeSilentPrefix(this.buffer, this.lane);
  }

  private schedule(): void {
    if (this.cancelTimer && this.planTimer && this.nativeTextPending()) {
      // New text must not sit behind a throttled plan batch; it carries the pending rows with it.
      this.cancelTimer();
      this.cancelTimer = undefined;
    }
    if (this.finished || !this.dirty || this.cancelTimer || this.inFlight || this.writer.shutdownSignal.aborted
      || (this.delivery.kind !== "pending" && this.delivery.kind !== "legacy" && this.delivery.kind !== "native")) return;
    this.planTimer = this.delivery.kind === "native" && !this.nativeTextPending();
    const at = this.delivery.kind !== "native" ? this.nextFlushAt : this.planTimer ? this.nextPlanAt : 0;
    this.cancelTimer = startTimer(Math.max(0, at - Date.now()), () => {
      this.cancelTimer = undefined;
      this.planTimer = false;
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
    return withTimeoutSignal(this.cfg.replyFlushTimeoutMs, this.writer.shutdownSignal);
  }

  private async flush(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return;
    // With progress cards, the first tool call can open the stream before any text arrives.
    if (this.delivery.kind === "pending" && (this.buffer.trim() || (this.cfg.progressCards && this.tasks.size))) {
      const delivery = this.writer.startStream(this.recipient);
      this.delivery = delivery ? { kind: "native", stream: { ...delivery, offset: 0 } } : { kind: "legacy" };
      this.safeProgress ||= this.delivery.kind === "native";
    }
    if (this.delivery.kind === "native") {
      const { stream } = this.delivery;
      // Plan rows can flush while the text still looks like a silent sentinel; hold that text back.
      const silent = looksLikeSilentPrefix(this.buffer, this.lane);
      await this.appendNative(stream, silent ? this.buffer.slice(0, stream.offset) : this.buffer, signal);
    } else {
      // A draft never shows text that may still become a silent sentinel.
      const text = looksLikeSilentPrefix(this.buffer, this.lane) ? "" : this.buffer;
      await this.render([text, this.progress()].filter((part) => part.trim()).join("\n\n"), signal);
    }
  }

  private async appendNative(stream: NativeStream, text: string, signal?: AbortSignal, plan = true): Promise<void> {
    const tail = text.slice(stream.offset);
    const chunks = plan ? this.planChunks() : [];
    if (!tail && !chunks.length) return;
    if (chunks.length) this.nextPlanAt = Date.now() + this.cfg.streamThrottleMs;
    try {
      const result = await this.writer.streamWrite(signal, () =>
        stream.streamer.append(chunks.length ? { markdown_text: tail, chunks } : { markdown_text: tail }));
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
    if (rejected && !ts && stage === "append" && this.cfg.progressCards && !this.finished) {
      // Slack created nothing, so live progress continues as an edited message.
      stream.record("failed", undefined, code);
      this.writer.settleCreate("rejected");
      this.delivery = { kind: "legacy" };
      this.safeProgress = true;
      this.dirty = true;
      return;
    }
    this.delivery = stage === "append" && ts
      ? { kind: "nativeBroken", stream, ts, code }
      : { kind: rejected ? "nativeRejected" : "nativeUncertain", stream, ts, code };
    if (!ts || !rejected) this.writer.settleCreate(rejected ? "rejected" : "uncertain");
    if (!rejected) this.writer.warn(error);
  }

  /** `failed` marks a turn that errored or was aborted: its unfinished tool rows end as errors, not completions. */
  async finish(text: string, noReply = false, failed = false): Promise<void> {
    this.finished = true;
    this.cancelTimer?.();
    await this.inFlight;
    this.active.clear();
    for (const [id, task] of this.tasks) {
      if (task.status === "in_progress") this.trackTask(id, task.toolName, failed ? "error" : "complete");
    }
    const isSilent = noReply || isSilentReply(text, this.lane);
    // A streamed plan is itself the visible result of a text-less turn.
    const planOnly = !isSilent && !text.trim() && this.delivery.kind === "native"
      && this.tasks.size > 0 && this.delivery.stream.offset === 0;
    const final = isSilent || planOnly ? "" : text.trim() ? text : this.progress();
    // If the plan stream cannot be stopped, a tool-only turn is not silent: keep a safe summary, never delete it.
    const fallback = planOnly ? this.progress() : final;
    if (await this.finishNative(final, planOnly, fallback)) await this.render(fallback, this.writer.shutdownSignal, true);
  }

  private async stopNative(stream: NativeStream, text: string, planOnly = false): Promise<boolean> {
    const rewritten = !text.startsWith(this.buffer.slice(0, stream.offset));
    if ((!text && !planOnly) || (rewritten && !stream.ts)) return false;
    if (!rewritten) await this.appendNative(stream, text, this.flushSignal(), false);
    if (this.delivery.kind !== "native") return false;
    let ts: string | undefined;
    const chunks = this.planChunks();
    try {
      const result = await this.writer.streamWrite(this.flushSignal(), () =>
        stream.streamer.stop(chunks.length ? { chunks } : undefined));
      ts = result.ts ?? result.message?.ts ?? stream.streamer.ts;
      if (!result.ok || !ts) throw new Error("Slack stopStream did not confirm a message timestamp");
    } catch (error) {
      this.failNative(stream, error, "stop");
      return false;
    }
    this.writer.confirmVisible();
    // Native streams are append-only; a rewrite must succeed before we commit the final reply.
    if (rewritten) await this.completeNativeEdit(stream, ts, text);
    else stream.record("committed", ts);
    return true;
  }

  /** Returns true only when a replacement legacy create is safe. */
  private async finishNative(text: string, planOnly = false, fallback = text): Promise<boolean> {
    if (this.delivery.kind === "native" && await this.stopNative(this.delivery.stream, text, planOnly)) return false;
    text = fallback;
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
