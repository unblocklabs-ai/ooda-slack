import { randomUUID } from "node:crypto";
import { raceAbort, startTimer, type ChildLifecycleEvent, type ChildRunInfo, type OodaHostContext } from "@unblocklabs/ooda-sdk";
import type { SlackConfig } from "./config.js";
import { boundedText, createSignalClient, isPermanentUpdateRejection, isRateLimited, plainSection, postSlack, slackError, withTimeoutSignal, writeSlack, type SlackBlocks, type SlackPosting } from "./outbound.js";
import { SlackMessageSlot } from "./slot.js";

type TerminalEdit = {
  kind: "terminalPending"; operationId: string; attempts: number; nextAttemptAt: number;
  delivery?: "update" | "replace";
};
type CardState = { kind: "open" } | TerminalEdit | { kind: "closed" };

interface ChildCard {
  state: CardState;
  postToken: string;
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

function cardKey(accountId: string, runId: string): string {
  return JSON.stringify([accountId, runId]);
}

function formatActivity(activity: string, milestone: string | undefined, limit: number): string {
  const milestoneLimit = limit - activity.length - " · ".length;
  return milestone && (!limit || milestoneLimit > 0)
    ? `${boundedText(milestone, limit ? milestoneLimit : 0)} · ${activity}`
    : boundedText(activity, limit);
}

const NATIVE_SUMMARY_HEADING_MAX = 200;
const NATIVE_SUMMARY_ACTIVITY_MAX = 240;

function formatCardContent(child: ChildRunInfo, cfg: SlackConfig, ended: boolean, milestone?: string, operation?: string) {
  const title = boundedText(child.label || "Background task", cfg.taskCardTitleMaxChars);
  const elapsed = elapsedTime(child.startedAt, child.endedAt ?? Date.now());
  const activity = `${ended ? "Finished" : operation ?? "Working"} (${elapsed})`;
  const bodyLimit = cfg.taskCardBodyMaxChars;
  const details = formatActivity(activity, milestone, bodyLimit);
  const outcome = ended ? (child.status === "completed" ? child.resultText : child.error || "Stopped") : undefined;
  const output = outcome ? boundedText(boundedText(stripBasicMarkdown(outcome).trim(), cfg.taskCardOutputMaxChars), bodyLimit) : "";
  const stateLabel = ` — ${child.status === "killed" ? "cancelled" : child.status}`;
  const heading = `${title}${stateLabel}`;
  const lines = [heading, details, output].filter(Boolean);
  // A task card can collapse its details. Put a compact readout in a sibling
  // section, with no stale in-flight milestone or verbose output at terminal.
  const summary = plainSection([
    `${boundedText(title.replace(/\s+/g, " ").trim(), NATIVE_SUMMARY_HEADING_MAX - stateLabel.length)}${stateLabel}`,
    formatActivity(activity, ended ? undefined : milestone?.replace(/\s+/g, " ").trim(),
      Math.min(bodyLimit || NATIVE_SUMMARY_ACTIVITY_MAX, NATIVE_SUMMARY_ACTIVITY_MAX)),
  ].join("\n"));
  return { title, details, output, summary, text: lines.join("\n"), sections: lines.map(plainSection) as SlackBlocks };
}

async function retryTerminalUpdate(send: () => Promise<void>, signal: AbortSignal, edit: TerminalEdit, maxAttempts: number): Promise<void> {
  // A fixed timestamp is safe to retry even if Slack applied the edit and lost the receipt.
  for (;;) {
    signal.throwIfAborted();
    if (maxAttempts && edit.attempts >= maxAttempts) throw new Error("Slack terminal edit reached its retry limit");
    const remaining = edit.nextAttemptAt - performance.now();
    if (remaining > 0) {
      let cancel!: () => void;
      const elapsed = new Promise<void>((resolve) => { cancel = startTimer(remaining, resolve); });
      try {
        await raceAbort(elapsed, signal);
      } finally {
        cancel();
      }
      continue;
    }
    edit.attempts++;
    try {
      return await send();
    } catch (error) {
      if (isPermanentUpdateRejection(slackError(error))) throw error;
      const rateLimited = isRateLimited(error);
      if (signal.aborted && !rateLimited) {
        edit.attempts--; // A shutdown interruption is resumed, not counted as an attempt timeout.
        throw error;
      }
      if (maxAttempts && edit.attempts >= maxAttempts) throw error;
      const backoff = Math.min(100 * 2 ** (edit.attempts - 1), 5_000);
      const retryAfter = rateLimited && typeof error.retryAfter === "number" ? error.retryAfter * 1000 : 0;
      const wait = Number.isFinite(retryAfter) ? Math.max(backoff, retryAfter) : backoff;
      edit.nextAttemptAt = Math.min(Number.MAX_SAFE_INTEGER, performance.now() + wait);
    }
  }
}

export class ChildCardPresenter {
  private readonly cards = new Map<string, ChildCard>();
  // Suppress re-creates without retaining the child or its Slack client.
  private readonly closedCards = new Map<string, { ended: boolean }>();
  private readonly waitingForParent = new Map<string, Promise<void>>();
  private readonly client = createSignalClient();
  private phase: "active" | "reconnecting" | "stopping" = "active";

  constructor(private readonly host: OodaHostContext, private readonly clients: () => SlackPosting,
    private readonly terminalSignal: () => AbortSignal) {}

  beginParent(sessionId: string): () => void {
    let resolve!: () => void;
    const promise = new Promise<void>((done) => { resolve = done; });
    this.waitingForParent.set(sessionId, promise);
    return () => {
      resolve();
      if (this.waitingForParent.get(sessionId) === promise) this.waitingForParent.delete(sessionId);
    };
  }

  prepareToStop(reconnecting: boolean) {
    this.phase = reconnecting ? "reconnecting" : "stopping";
    const terminal: Promise<void>[] = [];
    for (const card of this.cards.values()) {
      this.clearTimer(card);
      if (!reconnecting) card.pending = undefined;
      card.releaseParentWait?.();
      if (card.state.kind === "terminalPending" && card.inFlight) terminal.push(card.inFlight);
    }
    if (terminal.length) return Promise.allSettled(terminal);
  }

  async stop(keepCards: boolean): Promise<void> {
    await Promise.all([...this.cards.values()].map((card) => card.inFlight));
    if (!keepCards) {
      // Interrupted terminal writes and open cards with unconfirmed progress edits survive a full stop.
      for (const card of this.cards.values()) {
        if (card.slot.unconfirmedEdit) continue;
        if (card.state.kind !== "terminalPending"
          || (card.slot.empty && !card.child.cardMessageId && card.state.delivery !== "replace")) this.close(card);
      }
      for (const [key, card] of this.closedCards) {
        if (card.ended) this.closedCards.delete(key);
      }
    }
  }

  resume(): void {
    this.phase = "active";
    const { cfg } = this.clients();
    for (const card of this.cards.values()) {
      if (card.accountId !== cfg.accountId) this.close(card);
      else this.schedule(card);
    }
  }

  onConfigReload(subagentCards: boolean): void {
    for (const card of this.cards.values()) {
      if (!subagentCards) {
        if (card.state.kind !== "terminalPending") card.milestone = card.renderedMilestone;
        card.pending = undefined;
        this.clearTimer(card);
        card.releaseParentWait?.();
      } else if (card.pending === "routine") {
        this.clearTimer(card);
        this.schedule(card);
      }
    }
  }

  onEvent(event: ChildLifecycleEvent): Promise<void> | undefined {
    const clients = this.clients();
    const { cfg, signal } = clients;
    const acceptingNewCards = cfg.subagentCards && (this.phase === "reconnecting" || (this.phase === "active" && !signal.aborted));
    if (event.type === "progress") {
      const card = this.cards.get(cardKey(cfg.accountId, event.runId));
      if (!acceptingNewCards || !card || card.state.kind === "terminalPending") return;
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
    if (child.medium !== "slack" || !child.accountId) return;
    const key = cardKey(child.accountId, child.runId);
    const closed = this.closedCards.get(key);
    if (closed) {
      if (event.type === "ended") closed.ended = true;
      return;
    }
    if (!child.channelId || child.accountId !== cfg.accountId) return;
    const existing = this.cards.get(key);
    if (event.type === "spawned" && (!acceptingNewCards || existing)) return;
    if (existing?.state.kind === "terminalPending" || (!existing && !child.cardMessageId && !acceptingNewCards)) return;
    const card: ChildCard = existing ?? {
      state: { kind: "open" }, postToken: clients.postWeb.token ?? cfg.botToken, accountId: cfg.accountId,
      child, slot: new SlackMessageSlot(), revision: 0, lastFlushAt: 0,
    };
    card.child = child;
    this.cards.set(key, card);
    if (event.type === "ended") {
      card.state = { kind: "terminalPending", operationId: randomUUID(), attempts: 0, nextAttemptAt: 0 };
      card.pending = undefined;
      this.schedule(card);
      return; // Terminal retry belongs to the presenter, not the child event listener.
    }
    return this.queue(card, "immediate");
  }

  private clearTimer(card: ChildCard): void {
    if (card.timer !== undefined) clearTimeout(card.timer);
    card.timer = undefined;
  }

  private queue(card: ChildCard, priority: NonNullable<ChildCard["pending"]>): Promise<void> | undefined {
    if (card.pending !== "immediate") card.pending = priority;
    if (card.inFlight && priority === "routine") return;
    return this.schedule(card);
  }

  private waitForRoutine(card: ChildCard): number {
    const { subagentCardUpdateIntervalMs: interval } = this.clients().cfg;
    return card.pending === "routine" && interval ? Math.max(0, card.lastFlushAt + interval - Date.now()) : 0;
  }

  private schedule(card: ChildCard): Promise<void> | undefined {
    if (card.inFlight) return card.inFlight;
    const { signal } = this.clients();
    if (this.phase !== "active" || signal.aborted || card.state.kind === "closed"
      || (card.state.kind === "terminalPending" ? this.terminalSignal().aborted : !card.pending)) return;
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
      if (card.slot.empty && !card.child.cardMessageId && !signal.aborted) {
        const parent = this.waitingForParent.get(card.child.parentSessionId);
        const { subagentCards, subagentCardDelayMs } = this.clients().cfg;
        if (subagentCards && parent && subagentCardDelayMs) {
          await this.waitForParent(card, parent, subagentCardDelayMs);
        }
      }
      for (;;) {
        const state = card.state;
        if (state.kind === "closed") return;
        const terminal = state.kind === "terminalPending" ? state : undefined;
        const creating = card.slot.empty && !card.child.cardMessageId && terminal?.delivery !== "replace";
        if (creating && !this.clients().cfg.subagentCards) return this.close(card);
        if (terminal ? (this.terminalSignal().aborted || (creating && signal.aborted))
          : (signal.aborted || !card.pending || this.waitForRoutine(card))) return;
        card.pending = undefined;
        const result = await this.render(card, signal, terminal);
        card.lastFlushAt = Date.now();
        if (result === "interrupted") return;
        if (result === "lost" || card.slot.uncertain) return this.close(card, true);
        if (terminal) return this.close(card);
      }
    } finally {
      card.inFlight = undefined;
      this.schedule(card);
    }
  }

  private close(card: ChildCard, suppressCreate = false): void {
    const key = cardKey(card.accountId, card.child.runId);
    if (suppressCreate) {
      this.closedCards.set(key, { ended: card.state.kind === "terminalPending" });
    }
    card.state = { kind: "closed" };
    this.clearTimer(card);
    this.cards.delete(key);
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

  private async render(card: ChildCard, signal: AbortSignal, terminal?: TerminalEdit): Promise<"interrupted" | "lost" | void> {
    const { child, postToken, accountId, milestone, operation } = card;
    card.renderedMilestone = milestone;
    const terminalSignal = this.terminalSignal();
    const { cfg, onPosted } = this.clients();
    const ended = terminal !== undefined;
    if (!child.channelId || child.accountId !== accountId || accountId !== cfg.accountId) return;
    const target = { channelId: child.channelId, threadId: child.threadId, accountId: child.accountId };
    const source = { sessionId: child.parentSessionId, runId: child.runId };
    const { title, details, output, summary, text, sections } = formatCardContent(child, cfg, ended, milestone, operation);
    const style = card.fallbackSections ? "section" : cfg.subagentCardStyle;
    let task: TaskCardBlock | undefined;
    const sendWithFallback = async <T>(send: (blocks: SlackBlocks) => Promise<T>, writeSignal: AbortSignal): Promise<T> => {
      writeSignal.throwIfAborted();
      if (card.fallbackSections || style === "section") return send(sections);
      if (!task) {
        const richDetails = richText(details, cfg.taskCardBodyMaxChars);
        const richOutput = richText(output, cfg.taskCardBodyMaxChars);
        task = {
          type: "task_card",
          block_id: boundedText(`${child.runId}:${++card.revision}`, 255),
          task_id: boundedText(child.runId, 255),
          title,
          status: !ended && child.status === "running" ? "in_progress" : child.status === "completed" ? "complete" : "error",
          ...(richDetails && { details: richDetails }),
          ...(richOutput && { output: richOutput }),
        };
      }
      try {
        return await send([task, summary]);
      } catch (error) {
        const code = slackError(error);
        if (code !== "invalid_blocks" && code !== "invalid_blocks_format") throw error;
        writeSignal.throwIfAborted();
        card.fallbackSections = true;
        return send(sections);
      }
    };
    const lifecycle = terminal ? terminalSignal : signal;
    const editSignal = () => withTimeoutSignal(cfg.subagentCardEditTimeoutMs, lifecycle);
    if (terminal && terminal.delivery !== "update" && card.slot.unconfirmedEdit) terminal.delivery = "replace";
    const replacing = terminal?.delivery === "replace";
    let action: "post" | "update" | "delete" = "post";
    let messageId: string | undefined;
    try {
      if (replacing) {
        // A delayed progress edit can still land. Retire its timestamp before posting the terminal card.
        action = "delete";
        await card.slot.delete(async (ts) => {
          messageId = ts;
          const deleteSignal = editSignal();
          await this.client.run(postToken, deleteSignal, (postWeb) =>
            writeSlack(this.host, source, target, "delete", () =>
              postWeb.chat.delete({ channel: target.channelId, ts }), ts, deleteSignal));
        });
        if (lifecycle.aborted) return "interrupted";
        action = "post";
        messageId = undefined;
      }
      const postSignal = replacing ? lifecycle : signal;
      const result = await card.slot.render(`${style}\n${text}`, {
        post: (operationId) => sendWithFallback((blocks) =>
          this.client.run(postToken, postSignal, async (postWeb) => (await postSlack(this.host, { postWeb, cfg, signal: postSignal, onPosted },
            target, text, blocks, { ...source, operationId }, undefined, postSignal)).ts!), postSignal),
        update: async (ts) => {
          action = "update";
          messageId = ts;
          if (terminal) terminal.delivery = "update";
          const send = async (): Promise<void> => {
            const updateSignal = editSignal();
            await sendWithFallback((blocks) => this.client.run(postToken, updateSignal, (postWeb) =>
              writeSlack(this.host, { ...source, operationId: terminal?.operationId }, target, "update", () =>
                postWeb.chat.update({ channel: target.channelId, ts, text, blocks }), ts, updateSignal)), updateSignal);
          };
          if (terminal) await retryTerminalUpdate(send, terminalSignal, terminal, cfg.subagentCardTerminalMaxAttempts);
          else await send();
        },
      }, replacing ? undefined : child.cardMessageId);
      if (result.kind === "created") this.host.children.setCardMessageId(child.runId, result.ts);
      if (result.kind === "lost") {
        this.host.logger.warn("Slack subagent card write failed", {
          ...source, ...target, action: "update", messageId: result.ts, slackError: result.code,
        });
        return "lost";
      }
    } catch (error) {
      const code = slackError(error);
      if (ended && (messageId || replacing) && terminalSignal.aborted && !card.slot.uncertain
        && !isPermanentUpdateRejection(code)) return "interrupted";
      if (!ended && signal.aborted) return;
      this.host.logger.warn("Slack subagent card write failed", {
        ...source, ...target, action, messageId, slackError: code ?? "unconfirmed",
      });
      if (action === "delete") return "lost";
    }
  }
}
