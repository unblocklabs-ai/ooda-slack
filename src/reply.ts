import type { TurnEvent } from "@unblocklabs/ooda-sdk";
import type { SlackConfig } from "./config.js";
import { markdownToSlack } from "./mrkdwn.js";
import { boundedText, splitSlackText } from "./outbound.js";
import { SlackMessageSlot } from "./slot.js";

interface ReplyDelivery {
  post(text: string, operationId: string): Promise<string>;
  update(ts: string, text: string): Promise<void>;
  delete(ts: string): Promise<void>;
  warn(error: unknown): void;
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

  private looksLikeSilentPrefix(text: string): boolean {
    const trimmed = text.trim().replace(/^`+|`+$/g, "");
    return "NO_REPLY".startsWith(trimmed);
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
    if (this.finished || !this.dirty || this.timer || this.inFlight) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.dirty = false;
      if (this.silentCandidate && this.looksLikeSilentPrefix(this.buffer) && !this.active.size && !this.completed.size
        && [...this.slots.values()].every((slot) => slot.empty)) {
        return;
      }
      const text = [this.buffer, this.progress()].filter((part) => part.trim()).join("\n\n");
      this.inFlight = this.render(text).catch((error: unknown) => this.delivery.warn(error)).finally(() => {
        this.nextFlushAt = Date.now() + this.cfg.streamThrottleMs;
        this.inFlight = undefined;
        this.schedule();
      });
    }, Math.max(0, this.nextFlushAt - Date.now()));
    this.timer.unref();
  }

  async finish(text: string, noReply = false): Promise<void> {
    this.finished = true;
    clearTimeout(this.timer);
    await this.inFlight;
    this.active.clear();
    const isSilent = noReply || (this.silentCandidate && /^\s*`?NO_REPLY`?\s*$/.test(text));
    await this.render(isSilent ? "" : text.trim() ? text : this.progress());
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
