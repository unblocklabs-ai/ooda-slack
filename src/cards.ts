import { raceAbort, startTimer, type ChildLifecycleEvent, type ChildRunInfo, type OodaHostContext } from "@unblocklabs/ooda-sdk";
import { boundedText, isPermanentUpdateRejection, isRateLimited, plainSection, postSlack, slackError, writeSlack, type SlackBlocks } from "./outbound.js";
import { SlackMessageSlot } from "./slot.js";
import type { SlackWriteClients } from "./writer.js";

interface ChildCard {
  postWeb: SlackWriteClients["postWeb"];
  accountId: string;
  child: ChildRunInfo;
  slot: SlackMessageSlot;
  revision: number;
  lastFlushAt: number;
  pending?: "routine" | "immediate";
  timer?: ReturnType<typeof setTimeout>;
  releaseParentWait?: () => void;
  inFlight?: Promise<void>;
  fallbackSections?: boolean;
  milestone?: string;
  renderedMilestone?: string;
  operation?: string;
  ended?: boolean;
}

type TaskCardBlock = Extract<SlackBlocks[number], { type: "task_card" }>;
type RichTextBlock = NonNullable<TaskCardBlock["details"]>;

function richText(text: string, max: number): RichTextBlock | undefined {
  const paragraphs = boundedText(text.trim(), max).split(/\n{2,}/).filter(Boolean);
  if (!paragraphs.length) return;
  return {
    type: "rich_text",
    elements: paragraphs.flatMap((paragraph, index) => (index ? ["\n", paragraph] : [paragraph]).map((text) => ({
      type: "rich_text_section", elements: [{ type: "text", text }],
    }))),
  };
}

function stripBasicMarkdown(text: string): string {
  return text
    .replace(/\*\*(.+?)\*\*/g, "$1")
    .replace(/__(.+?)__/g, "$1")
    .replace(/`([^`]+)`/g, "$1")
    .replace(/\[([^\]]+)\]\(([^)]+)\)/g, "$1 ($2)");
}

function safeOperation(toolName: string, ended: boolean, isError?: boolean): string {
  // Never render tool names or args directly.
  if (isError) return "Tool step failed";
  switch (toolName) {
    case "bash": case "exec": return ended ? "Ran a command" : "Running a command";
    case "read": return ended ? "Read a file" : "Reading a file";
    case "write": case "edit": return ended ? "Edited a file" : "Editing a file";
    case "web_search": return ended ? "Searched the web" : "Searching the web";
    case "web_fetch": return ended ? "Fetched a page" : "Fetching a page";
    case "browser": return ended ? "Used the browser" : "Using the browser";
    default: return ended ? "Finished a tool step" : "Working with tools";
  }
}

function elapsedTime(startedAt: number, finishedAt: number): string {
  const seconds = Math.max(0, Math.floor((finishedAt - startedAt) / 1000));
  return seconds < 60 ? `${seconds}s` : `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
}

async function retryTerminalUpdate(send: () => Promise<void>, signal: AbortSignal): Promise<void> {
  // A fixed timestamp is safe to retry even if Slack applied the edit and lost the receipt.
  for (let backoff = 100; ; backoff = Math.min(backoff * 2, 5_000)) {
    signal.throwIfAborted();
    try {
      return await raceAbort(send(), signal);
    } catch (error) {
      if (signal.aborted || isPermanentUpdateRejection(slackError(error))) throw error;
      const retryAfter = isRateLimited(error) && typeof error.retryAfter === "number" ? error.retryAfter * 1000 : 0;
      const wait = Number.isFinite(retryAfter) ? Math.min(Number.MAX_SAFE_INTEGER, Math.max(backoff, retryAfter)) : backoff;
      let cancel!: () => void;
      const elapsed = new Promise<void>((resolve) => { cancel = startTimer(wait, resolve); });
      try {
        await raceAbort(elapsed, signal);
        signal.throwIfAborted();
      } finally {
        cancel();
      }
    }
  }
}

export class ChildCardPresenter {
  // A null value suppresses duplicate creates without retaining the child or its client.
  private readonly cards = new Map<string, ChildCard | null>();
  private readonly waitingForParent = new Map<string, Promise<void>>();

  constructor(private readonly host: OodaHostContext, private readonly clients: () => SlackWriteClients,
    private readonly terminalSignal: () => AbortSignal) {}

  beginParent(sessionId: string) {
    let resolve!: () => void;
    const promise = new Promise<void>((done) => { resolve = done; });
    this.waitingForParent.set(sessionId, promise);
    const close = () => {
      if (this.waitingForParent.get(sessionId) === promise) this.waitingForParent.delete(sessionId);
    };
    const confirm = () => { resolve(); close(); };
    return { confirm, close };
  }

  prepareToStop() {
    const terminal: Promise<void>[] = [];
    for (const card of this.cards.values()) {
      if (!card) continue;
      this.clearTimer(card);
      if (!card.ended) card.pending = undefined;
      card.releaseParentWait?.();
      if (card.ended && card.inFlight) terminal.push(card.inFlight);
    }
    if (terminal.length) return Promise.allSettled(terminal);
  }

  async stop(keepCards: boolean): Promise<void> {
    await Promise.all([...this.cards.values()].map((card) => card?.inFlight));
    if (!keepCards) {
      // Only interrupted edits to known messages survive a full stop.
      for (const [runId, card] of this.cards) {
        if (card && !(card.ended && card.pending)) this.cards.delete(runId);
      }
    }
  }

  resume(): void {
    const { cfg } = this.clients();
    for (const [runId, card] of this.cards) {
      if (!card) continue;
      if (card.accountId !== cfg.accountId) this.cards.delete(runId);
      else if (card.ended) this.schedule(card);
    }
  }

  onConfigReload(subagentCards: boolean): void {
    for (const card of this.cards.values()) {
      if (!card) continue;
      if (!subagentCards) {
        if (!card.ended) card.milestone = card.renderedMilestone;
        if (!card.ended || (card.slot.empty && !card.child.cardMessageId)) card.pending = undefined;
        this.clearTimer(card);
        card.releaseParentWait?.();
      } else if (card.pending === "routine") {
        this.clearTimer(card);
        if (!card.inFlight) this.schedule(card);
      }
    }
  }

  onEvent(event: ChildLifecycleEvent): Promise<void> | undefined {
    const clients = this.clients();
    const { cfg, signal } = clients;
    if (signal.aborted) return;
    if (event.type === "progress") {
      const card = this.cards.get(event.runId);
      if (!cfg.subagentCards || !card || card.accountId !== cfg.accountId || card.ended) return;
      const status = event.statusText?.trim();
      // SDK 1.3 doesn't declare activityKind. Older harnesses encode starts and milestones in statusText.
      const kind = "activityKind" in event ? event.activityKind : undefined;
      const legacyStart = status?.match(/^(?:Started|Running)\s+(.+)$/s)?.[1];
      const ended = kind === "tool_end" || (kind === undefined && legacyStart === undefined
        && (event.durationMs !== undefined || event.isError !== undefined));
      const started = kind === "tool_start" || (kind === undefined && !ended
        && (legacyStart !== undefined || event.toolName !== undefined));
      if (started || ended) {
        const toolName = event.toolName ?? legacyStart ?? "";
        if (toolName === "report_progress") return;
        // A successful wrapper end must not hide more useful nested tool activity.
        if (toolName === "codemode" && ended && card.operation && !event.isError) return;
        card.operation = safeOperation(toolName, ended, ended && event.isError);
        return this.queue(card, "routine");
      }
      if (kind === "routine") {
        card.operation = safeOperation(event.toolName ?? legacyStart ?? "", false, false);
        return this.queue(card, "routine");
      }
      if (status && (kind === "milestone" || (kind === undefined && /^\[.+\]\s+\S/s.test(status)))) {
        card.milestone = status;
        return this.queue(card, "immediate");
      }
      return;
    }
    if (event.type !== "spawned" && event.type !== "ended") return;
    const { child } = event;
    if (child.medium !== "slack" || !child.channelId || child.accountId !== cfg.accountId) return;
    const existing = this.cards.get(child.runId);
    if (existing === null) return;
    if (event.type === "spawned" && (!cfg.subagentCards || existing)) return;
    if (existing?.ended || (existing && existing.accountId !== child.accountId)
      || (!cfg.subagentCards && !existing && !child.cardMessageId)) return;
    const card: ChildCard = existing ?? {
      postWeb: clients.postWeb, accountId: cfg.accountId, child, slot: new SlackMessageSlot(), revision: 0, lastFlushAt: 0,
    };
    card.child = child;
    card.ended = event.type === "ended";
    this.cards.set(child.runId, card);
    return this.queue(card, "immediate");
  }

  private clearTimer(card: ChildCard): void {
    if (card.timer !== undefined) clearTimeout(card.timer);
    card.timer = undefined;
  }

  private queue(card: ChildCard, priority: NonNullable<ChildCard["pending"]>): Promise<void> | undefined {
    if (card.pending !== "immediate") card.pending = priority;
    if (card.inFlight) return priority === "immediate" ? card.inFlight : undefined;
    return this.schedule(card);
  }

  private waitForRoutine(card: ChildCard): number {
    const { subagentCardUpdateIntervalMs: interval } = this.clients().cfg;
    return card.pending === "routine" && interval ? Math.max(0, card.lastFlushAt + interval - Date.now()) : 0;
  }

  private schedule(card: ChildCard): Promise<void> | undefined {
    const { signal } = this.clients();
    if (!card.pending || signal.aborted) return;
    const wait = this.waitForRoutine(card);
    if (wait) {
      card.timer ??= setTimeout(() => {
        card.timer = undefined;
        this.schedule(card);
      }, wait);
      return;
    }
    this.clearTimer(card);
    // Install the lock before calling host or Slack callbacks.
    return card.inFlight = Promise.resolve().then(() => this.flush(card, signal));
  }

  private async flush(card: ChildCard, signal: AbortSignal): Promise<void> {
    try {
      while (card.pending && !this.waitForRoutine(card) && (card.ended || !signal.aborted)) {
        if (card.slot.empty && !card.child.cardMessageId) {
          const parent = this.waitingForParent.get(card.child.parentSessionId);
          const { subagentCards, subagentCardDelayMs } = this.clients().cfg;
          if (!signal.aborted && subagentCards && parent && subagentCardDelayMs) {
            await this.waitForParent(card, parent, subagentCardDelayMs);
          }
          if (!card.pending || signal.aborted || !this.clients().cfg.subagentCards) {
            card.pending = undefined;
            this.cards.delete(card.child.runId);
            return;
          }
        }
        card.pending = undefined;
        const ended = card.ended;
        if (await this.render(card, signal) === "interrupted") {
          card.pending = "immediate";
          return;
        }
        card.lastFlushAt = Date.now();
        if (card.slot.uncertain) {
          card.pending = undefined;
          this.cards.set(card.child.runId, null);
          return;
        }
        if (ended) {
          this.cards.delete(card.child.runId);
          return;
        }
      }
    } finally {
      card.inFlight = undefined;
      this.schedule(card);
    }
  }

  private async waitForParent(card: ChildCard, parent: Promise<void>, maxMs: number): Promise<void> {
    const timeout = new Promise<void>((resolve) => {
      const cancel = startTimer(maxMs, resolve);
      card.releaseParentWait = () => { cancel(); resolve(); };
    });
    try {
      await Promise.race([parent, timeout]);
    } finally {
      card.releaseParentWait?.();
      card.releaseParentWait = undefined;
    }
  }

  private async render(card: ChildCard, signal: AbortSignal): Promise<"interrupted" | void> {
    const { child, postWeb, accountId, milestone, operation, ended } = card;
    card.renderedMilestone = milestone;
    const terminalSignal = this.terminalSignal();
    const { cfg } = this.clients();
    if (!child.channelId || child.accountId !== accountId || accountId !== cfg.accountId) return;
    const target = { channelId: child.channelId, threadId: child.threadId, accountId: child.accountId };
    const source = { sessionId: child.parentSessionId, runId: child.runId };
    const title = boundedText(child.label || "Background task", cfg.taskCardTitleMaxChars);
    const elapsed = elapsedTime(child.startedAt, child.endedAt ?? Date.now());
    const activity = `${ended ? "Finished" : operation ?? "Working"} (${elapsed})`;
    const bodyLimit = cfg.taskCardBodyMaxChars;
    const milestoneLimit = bodyLimit - activity.length - " · ".length;
    const details = milestone && (!bodyLimit || milestoneLimit > 0)
      ? `${boundedText(milestone, bodyLimit ? milestoneLimit : 0)} · ${activity}`
      : boundedText(activity, bodyLimit);
    const outcome = ended ? (child.status === "completed" ? child.resultText : child.error || "Stopped") : undefined;
    const output = outcome ? boundedText(boundedText(stripBasicMarkdown(outcome).trim(), cfg.taskCardOutputMaxChars), bodyLimit) : "";
    const heading = `${title} — ${child.status === "killed" ? "cancelled" : child.status}`;
    const text = [heading, details, output].filter(Boolean).join("\n");
    const sections: SlackBlocks = [heading, details, output].filter(Boolean).map(plainSection);
    const style = card.fallbackSections ? "section" : cfg.subagentCardStyle;
    const sendWithFallback = async <T>(send: (blocks: SlackBlocks) => Promise<T>): Promise<T> => {
      if (card.fallbackSections || style === "section") return send(sections);
      const task: TaskCardBlock = {
        type: "task_card",
        block_id: boundedText(`${child.runId}:${++card.revision}`, 255),
        task_id: boundedText(child.runId, 255),
        title,
        status: !ended && child.status === "running" ? "in_progress" : child.status === "completed" ? "complete" : "error",
      };
      const richDetails = richText(details, cfg.taskCardBodyMaxChars);
      const richOutput = richText(output, cfg.taskCardBodyMaxChars);
      if (richDetails) task.details = richDetails;
      if (richOutput) task.output = richOutput;
      try {
        return await send([task]);
      } catch (error) {
        const code = slackError(error);
        if (code !== "invalid_blocks" && code !== "invalid_blocks_format") throw error;
        if (ended) terminalSignal.throwIfAborted();
        card.fallbackSections = true;
        return send(sections);
      }
    };
    let messageId: string | undefined;
    try {
      const ts = await card.slot.render(`${style}\n${text}`, {
        post: (operationId) => sendWithFallback(async (blocks) => {
          signal.throwIfAborted();
          return (await raceAbort(postSlack(this.host, { postWeb, cfg, signal }, target, text, blocks, { ...source, operationId }), signal)).ts!;
        }),
        update: async (ts) => {
          messageId = ts;
          const send = async () => {
            await sendWithFallback((blocks) => writeSlack(this.host, source, target, "update", () =>
              postWeb.chat.update({ channel: target.channelId, ts, text, blocks }), ts));
          };
          if (ended) await retryTerminalUpdate(send, terminalSignal);
          else await raceAbort(send(), terminalSignal);
        },
      }, child.cardMessageId);
      if (ts) this.host.children.setCardMessageId(child.runId, ts);
    } catch (error) {
      const code = slackError(error);
      if (ended && messageId && terminalSignal.aborted && !isPermanentUpdateRejection(code)) return "interrupted";
      if (!ended && terminalSignal.aborted) return;
      this.host.logger.warn("Slack subagent card write failed", {
        ...source, ...target, action: messageId ? "update" : "post", messageId, slackError: code ?? "unconfirmed",
      });
    }
  }
}
