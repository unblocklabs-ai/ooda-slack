import { randomUUID } from "node:crypto";
import { raceAbort, startTimer, type ChildLifecycleEvent, type ChildRunInfo, type OodaHostContext } from "@unblocklabs/ooda-sdk";
import type { SlackConfig } from "./config.js";
import { boundedText, createSignalClient, isPermanentUpdateRejection, isRateLimited, MAX_TEXT, plainSection, postSlack, slackError, withTimeoutSignal, writeSlack, type SlackBlocks, type SlackPosting } from "./outbound.js";
import { fitTitle, normalizeTaskStatus, PLAN_MAX_TASKS, planBlock, QUIET_CARD_TOOLS, richText, safeOperation, taskLine, windowTasks, type PlanTask, type TaskStatus } from "./plan.js";
import { SlackMessageSlot } from "./slot.js";

type TerminalEdit = {
  kind: "terminalPending"; operationId: string; attempts: number; nextAttemptAt: number;
  delivery?: "update" | "replace";
};
type CardState = { kind: "open" } | TerminalEdit | { kind: "closed" };

interface Activity {
  milestone?: string;
  operation?: string;
}

interface PlanStep {
  id?: string;
  title: string;
  status: TaskStatus;
  details?: string;
}

/** Plan state that a cancelled (never rendered) update must not leak into a later render. */
interface PlanSnapshot {
  milestone?: string;
  pastMilestones: string[];
  droppedMilestones: number;
  steps?: PlanStep[];
  planTitle?: string;
}

interface ChildCard extends Activity, PlanSnapshot {
  state: CardState;
  postToken: string;
  accountId: string;
  child: ChildRunInfo;
  slot: SlackMessageSlot;
  revision: number;
  lastFlushAt: number;
  jitterMs: number;
  pending?: "routine" | "immediate";
  timer?: ReturnType<typeof setTimeout>;
  releaseParentWait?: () => void;
  inFlight?: Promise<void>;
  fallbackSections?: boolean;
  rendered?: PlanSnapshot;
}

/** Fields newer harnesses send that SDK 0.0.44 does not declare. `surface` is absent before ooda-core computes it. */
type ChildDetails = ChildRunInfo & {
  surface?: "card" | "none";
  telemetry?: {
    steps?: unknown; planTitle?: unknown;
    isOrchestrator?: boolean; depth?: number; profile?: string | null;
    spawnerLane?: string; stewardRouteProfile?: string; originPrincipal?: { medium?: string };
  };
};

const BACKGROUND_SOURCES: ReadonlySet<string | undefined> = new Set(["cron", "heartbeat"]);
const BACKGROUND_SESSION_KEY = /^(?:cron|heartbeat|steward|objective-steward|system):/;

type ProgressEvent = Extract<ChildLifecycleEvent, { type: "progress" }>;

function stripBasicMarkdown(text: string): string {
  return text
    .replace(/\*\*(.+?)\*\*/g, "$1")
    .replace(/__(.+?)__/g, "$1")
    .replace(/`([^`]+)`/g, "$1")
    .replace(/\[([^\]]+)\]\(([^)]+)\)/g, "$1 ($2)");
}

function elapsedTime(startedAt: number, finishedAt: number): string {
  const seconds = Math.max(0, Math.floor((finishedAt - startedAt) / 1000));
  return seconds < 60 ? `${seconds}s` : `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
}

function cardKey(accountId: string, runId: string): string {
  return JSON.stringify([accountId, runId]);
}

function childLabel(child: ChildRunInfo): string {
  return child.label?.trim() || "Background task";
}

function activityLabel(child: ChildRunInfo, ended: boolean, operation?: string): string {
  const elapsed = elapsedTime(child.startedAt, child.endedAt ?? Date.now());
  const label = ended
    ? child.status === "completed" ? "Finished" : terminalLabel(child.status)
    : operation ?? "Working";
  return `${label} (${elapsed})`;
}

function activityDetails(activity: string, bodyLimit: number, milestone?: string): string {
  const milestoneLimit = bodyLimit - activity.length - " · ".length;
  return milestone && (!bodyLimit || milestoneLimit > 0)
    ? `${boundedText(milestone, bodyLimit ? milestoneLimit : 0)} · ${activity}`
    : boundedText(activity, bodyLimit);
}

function outcomeText(child: ChildRunInfo, cfg: SlackConfig): string {
  const outcome = child.status === "completed" ? child.resultText : child.error || "Stopped";
  return outcome ? boundedText(boundedText(stripBasicMarkdown(outcome).trim(), cfg.taskCardOutputMaxChars), cfg.taskCardBodyMaxChars) : "";
}

function formatCardContent(child: ChildRunInfo, cfg: SlackConfig, ended: boolean, { milestone, operation }: Activity) {
  const title = boundedText(childLabel(child), cfg.taskCardTitleMaxChars);
  const state = ` — ${child.status === "killed" ? "cancelled" : child.status}`;
  const heading = title + state;
  const activity = activityLabel(child, ended, operation);
  const details = activityDetails(activity, cfg.taskCardBodyMaxChars, milestone);
  const output = ended ? outcomeText(child, cfg) : "";
  const lines = [heading, details, output].filter(Boolean);
  return { title, state, heading, activity, details, output, text: lines.join("\n"), sections: lines.map(plainSection) as SlackBlocks };
}

// Reserve room for state and elapsed time even when local title and body caps are disabled.
function taskSummary({ title, state, activity }: CardContent, bodyLimit: number, milestone?: string) {
  const heading = boundedText(title.replace(/\s+/g, " ").trim(), 200 - state.length) + state;
  const details = activityDetails(activity, Math.min(bodyLimit || 240, 240), milestone?.replace(/\s+/g, " ").trim());
  return plainSection(`${heading}\n${details}`);
}

function terminalLabel(status: ChildRunInfo["status"]): string {
  switch (status) {
    case "failed": return "Failed";
    case "killed": return "Cancelled";
    case "interrupted": return "Interrupted";
    default: return "Stopped";
  }
}

/** The Slack plan for one card: its steps, else a milestone timeline, else one row for the child. */
function planModel(card: ChildCard, cfg: SlackConfig, ended: boolean) {
  const { child } = card;
  const titleMax = cfg.taskCardTitleMaxChars;
  const bodyMax = cfg.taskCardBodyMaxChars;
  const steps = card.steps ?? [];
  const structured = steps.length > 0;
  let earlier = 0; // Completed milestones that no longer fit in Slack's plan.
  let tasks: PlanTask[];
  if (structured) {
    tasks = steps.map((step, index): PlanTask => ({
      id: `${child.runId}:${step.id ?? index + 1}`,
      title: boundedText(step.title, titleMax),
      status: step.status,
      ...(step.details && { details: boundedText(step.details, bodyMax) }),
    }));
  } else if (card.milestone) {
    earlier = card.droppedMilestones;
    const timeline = [...card.pastMilestones, card.milestone];
    tasks = timeline.map((milestone, index): PlanTask => ({
      id: `${child.runId}:m${earlier + index + 1}`,
      title: boundedText(milestone, titleMax),
      status: index < timeline.length - 1 ? "complete" : "in_progress",
      ...(index === timeline.length - 1 && { details: boundedText(activityLabel(child, ended, card.operation), bodyMax) }),
    }));
  } else {
    tasks = [{
      id: child.runId,
      title: boundedText(childLabel(child), titleMax),
      status: "in_progress",
      details: boundedText(activityLabel(child, ended, card.operation), bodyMax),
    }];
  }
  if (ended) {
    const settled: TaskStatus = child.status === "completed" ? "complete" : "error";
    const unreachedDetails = child.status === "completed" ? "Not completed" : terminalLabel(child.status);
    let lastInProgress = -1;
    let lastComplete = -1;
    tasks = tasks.map((task, index) => {
      if (task.status === "in_progress") {
        lastInProgress = index;
        if (settled === "complete") lastComplete = index;
        return { ...task, status: settled };
      }
      if (task.status === "pending") {
        // Slack keeps the plan card spinning as long as any task remains pending.
        return { ...task, status: "error", details: task.details ?? unreachedDetails };
      }
      if (task.status === "complete") lastComplete = index;
      return task;
    });
    const terminal = lastInProgress >= 0 ? lastInProgress
      : child.status === "completed" ? lastComplete
      : tasks.length - 1;
    const output = outcomeText(child, cfg);
    if (output && terminal >= 0) {
      const task = tasks[terminal];
      tasks[terminal] = { ...task, output: task.output ? boundedText(`${task.output}\n\n${output}`, bodyMax) : output };
    } else if (output) {
      // A successful result must not land on an unreached step's error row.
      tasks.push({ id: `${child.runId}:summary`, title: boundedText(childLabel(child), titleMax), status: settled, output });
    }
  }
  const done = earlier + tasks.filter(({ status }) => status === "complete").length;
  const progress = `${done}/${earlier + tasks.length} complete`;
  const status = ended && child.status !== "completed" ? `${terminalLabel(child.status)} · ` : "";
  const title = fitTitle(card.planTitle?.trim() || childLabel(child), titleMax, status, ` — ${progress}`);
  const working: PlanTask | undefined = !ended && structured ? {
    id: `${child.runId}:working`,
    title: boundedText(card.operation ?? "Working", titleMax),
    status: "pending",
    details: boundedText([card.milestone, elapsedTime(child.startedAt, Date.now())].filter(Boolean).join(" · "), bodyMax),
  } : undefined;
  const visible = working ? [working, ...windowTasks(tasks, PLAN_MAX_TASKS - 1)] : windowTasks(tasks);
  return { title, tasks, visible, structured };
}

interface CardContent extends ReturnType<typeof formatCardContent> {
  /** Distinguishes renders for the message slot, including plan rows the text does not show. */
  key: string;
  block?: (blockId: string) => SlackBlocks[number];
}

/** `style` is what this render sends; a plan card that fell back to sections still lists its plan rows. */
function cardContent(card: ChildCard, cfg: SlackConfig, ended: boolean, style: SlackConfig["subagentCardStyle"]): CardContent {
  const base = formatCardContent(card.child, cfg, ended, card);
  if (cfg.subagentCardStyle !== "plan") return { ...base, key: `${style}\n${base.text}` };
  const plan = planModel(card, cfg, ended);
  const block = (blockId: string) => planBlock(plan.title, plan.visible, { title: cfg.taskCardTitleMaxChars, body: cfg.taskCardBodyMaxChars }, blockId);
  const key = `${style}\n${base.text}\n${JSON.stringify([plan.title, plan.visible])}`;
  // A lone row reads best as the familiar card text; richer plans list every visible row.
  if (!plan.structured && plan.tasks.length <= 1) return { ...base, key, block };
  const summary = [plan.title, ...plan.visible.map(taskLine)].join("\n");
  const parts = [base.heading, summary, base.output].filter(Boolean);
  return { ...base, key, block, text: boundedText(parts.join("\n"), MAX_TEXT), sections: parts.map(plainSection) as SlackBlocks };
}

/** Normalizes structured plan steps and title from a progress event or persisted child telemetry. */
function parsePlanFields(rawSteps: unknown, rawTitle: unknown): Pick<PlanSnapshot, "steps" | "planTitle"> & { hasSteps: boolean; hasTitle: boolean } {
  const hasSteps = Array.isArray(rawSteps);
  const steps = hasSteps ? rawSteps.flatMap((item: unknown): PlanStep[] => {
    if (!item || typeof item !== "object") return [];
    const record = item as Record<string, unknown>;
    const title = [record.title, record.label].find((value) => typeof value === "string" && value.trim());
    if (typeof title !== "string") return [];
    const id = typeof record.id === "string" && record.id.trim() ? record.id.trim()
      : typeof record.id === "number" && Number.isFinite(record.id) ? String(record.id) : undefined;
    const details = typeof record.details === "string" && record.details.trim() ? record.details.trim() : undefined;
    return [{ ...(id && { id }), title: title.trim(), status: normalizeTaskStatus(record.status, "pending"), ...(details && { details }) }];
  }) : undefined;
  const hasTitle = typeof rawTitle === "string" || rawTitle === null;
  const planTitle = typeof rawTitle === "string" && rawTitle.trim() ? rawTitle.trim() : undefined;
  return { hasSteps, steps: steps?.length ? steps : undefined, hasTitle, planTitle };
}

/** Reads structured plan steps from SDK builds that forward them on progress events. */
function planUpdate(event: ProgressEvent): Pick<PlanSnapshot, "steps" | "planTitle"> & { hasSteps: boolean; hasTitle: boolean } {
  return parsePlanFields("steps" in event ? event.steps : undefined, "planTitle" in event ? event.planTitle : undefined);
}

/** Hydrates persisted plan state from child telemetry when a card was not in memory (e.g. after restart). */
function hydratePlanFromChild(card: ChildCard, child: ChildRunInfo): void {
  const { telemetry } = child as ChildDetails;
  if (!telemetry) return;
  const plan = parsePlanFields(telemetry.steps, telemetry.planTitle);
  if (card.steps === undefined && plan.hasSteps) card.steps = plan.steps;
  if (card.planTitle === undefined && plan.hasTitle) card.planTitle = plan.planTitle;
}

function snapshot(card: ChildCard): PlanSnapshot {
  const { milestone, pastMilestones, droppedMilestones, steps, planTitle } = card;
  return { milestone, pastMilestones: [...pastMilestones], droppedMilestones, steps, planTitle };
}

/** Drops plan changes that were queued but never reached Slack. */
function restore(card: ChildCard, saved: PlanSnapshot | undefined): void {
  card.milestone = saved?.milestone;
  card.pastMilestones = [...saved?.pastMilestones ?? []];
  card.droppedMilestones = saved?.droppedMilestones ?? 0;
  card.steps = saved?.steps;
  card.planTitle = saved?.planTitle;
}

function recordMilestone(card: ChildCard, milestone: string): void {
  if (card.milestone && card.milestone !== milestone) {
    card.pastMilestones.push(card.milestone);
    // Earlier milestones beyond Slack's plan ceiling only contribute to the count.
    if (card.pastMilestones.length >= PLAN_MAX_TASKS) {
      card.pastMilestones.shift();
      card.droppedMilestones++;
    }
  }
  card.milestone = milestone;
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
  private backoffUntil = 0;
  private readonly cards = new Map<string, ChildCard>();
  // Suppress re-creates without retaining the child or its Slack client.
  private readonly closedCards = new Map<string, { ended: boolean }>();
  private readonly waitingForParent = new Map<string, Promise<void>>();
  private readonly client = createSignalClient();
  private phase: "active" | "reconnecting" | "stopping" = "reconnecting";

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

  /** Track children from here on. Their cards render once `resume` reports a connection. */
  beginConnect(): void { this.phase = "reconnecting"; }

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
        if (card.state.kind !== "terminalPending") restore(card, card.rendered);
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
      const key = cardKey(cfg.accountId, event.runId);
      const card = this.cards.get(key);
      if (!acceptingNewCards || !card || card.state.kind === "terminalPending") return;
      let priority = this.applyActivity(card, event);
      const plan = planUpdate(event);
      const before = JSON.stringify([card.steps, card.planTitle]);
      if (plan.hasSteps) card.steps = plan.steps;
      if (plan.hasTitle) card.planTitle = plan.planTitle;
      if (cfg.subagentCardStyle === "plan" && JSON.stringify([card.steps, card.planTitle]) !== before) priority = "immediate";
      return priority && this.queue(card, priority);
    }
    if (event.type !== "spawned" && event.type !== "ended") return;
    const { child } = event;
    // Only a Slack-routed child in this account can have a card.
    if (child.medium !== "slack" || !child.accountId || !child.channelId) return;
    const key = cardKey(child.accountId, child.runId);
    const closed = this.closedCards.get(key);
    if (closed) {
      if (event.type === "ended") closed.ended = true;
      return;
    }
    if (child.accountId !== cfg.accountId) return;
    const existing = this.cards.get(key);
    if (event.type === "spawned" && (!acceptingNewCards || existing)) return;
    if (!existing && !this.mayOpenCard(event.type, child)) return;
    if (existing?.state.kind === "terminalPending" || (!existing && !child.cardMessageId && !acceptingNewCards)) return;
    const card: ChildCard = existing ?? {
      state: { kind: "open" }, postToken: clients.postWeb.token ?? cfg.botToken, accountId: cfg.accountId,
      child, slot: new SlackMessageSlot(), revision: 0, lastFlushAt: 0, jitterMs: Math.random() * 100,
      pastMilestones: [], droppedMilestones: 0,
    };
    card.child = child;
    hydratePlanFromChild(card, child);
    this.cards.set(key, card);
    if (event.type === "ended") {
      card.state = { kind: "terminalPending", operationId: randomUUID(), attempts: 0, nextAttemptAt: 0 };
      card.pending = undefined;
      this.schedule(card);
      return; // Terminal retry belongs to the presenter, not the child event listener.
    }
    return this.queue(card, "immediate");
  }

  /**
   * Whether an event may start tracking a card this presenter does not hold. Core decides with `surface`; older cores
   * omit it, so only a proven interactive depth-1 orchestrator qualifies. An `ended` event never creates a message:
   * it can only repair the card Slack already has (e.g. after a restart), whatever its `surface`.
   */
  private mayOpenCard(type: "spawned" | "ended", child: ChildDetails): boolean {
    const { surface, telemetry } = child;
    if (type === "ended") return Boolean(child.cardMessageId);
    if (surface !== undefined && surface !== "card") return false;
    if (surface === "card") return true;
    if (telemetry?.isOrchestrator !== true || telemetry.depth !== 1 || telemetry.profile === "reviewer"
      || telemetry.stewardRouteProfile !== undefined
      || BACKGROUND_SOURCES.has(telemetry.spawnerLane) || BACKGROUND_SOURCES.has(telemetry.originPrincipal?.medium)) return false;
    try {
      // A cron job can carry its creator's Slack principal, so only the parent session proves an interactive origin.
      const parent = this.host.transcripts.getSession(child.parentSessionId);
      return parent !== null && (parent.lane === "user" || parent.lane === "cli") && !BACKGROUND_SESSION_KEY.test(parent.sessionKey);
    } catch {
      return false;
    }
  }

  /** Maps tool and milestone activity onto a card; returns the edit priority it needs. */
  private applyActivity(card: ChildCard, event: ProgressEvent): ChildCard["pending"] {
    const status = event.statusText?.trim();
    // SDK 1.3 doesn't declare activityKind. Older harnesses encode starts and milestones in statusText.
    const kind = "activityKind" in event ? event.activityKind : undefined;
    const legacyStart = status?.match(/^(?:Started|Running)\s+(.+)$/s)?.[1];
    const ended = kind === "tool_end" || (kind === undefined && legacyStart === undefined
      && (event.durationMs !== undefined || event.isError !== undefined));
    const started = kind === "tool_start" || (kind === undefined && !ended
      && (legacyStart !== undefined || event.toolName !== undefined));
    const toolName = event.toolName ?? legacyStart ?? "";
    if ((started || ended || kind === "routine") && QUIET_CARD_TOOLS.has(toolName)) return;
    if (started || ended) {
      // A successful wrapper end must not hide more useful nested tool activity.
      if (toolName === "codemode" && ended && card.operation && !event.isError) return;
      card.operation = safeOperation(toolName, ended, ended && event.isError);
      return "routine";
    }
    if (kind === "routine") {
      card.operation = safeOperation(toolName, false, false);
      return "routine";
    }
    if (status && (kind === "milestone" || (kind === undefined && /^\[.+\]\s+\S/s.test(status)))) {
      recordMilestone(card, status);
      return "immediate";
    }
  }

  private clearTimer(card: ChildCard): void {
    if (card.timer !== undefined) clearTimeout(card.timer);
    card.timer = undefined;
  }

  private queue(card: ChildCard, priority: NonNullable<ChildCard["pending"]>): Promise<void> | undefined {
    if (priority === "immediate" && card.pending === "routine") this.clearTimer(card);
    if (card.pending !== "immediate") card.pending = priority;
    if (card.inFlight && priority === "routine") return;
    return this.schedule(card);
  }

  private waitForRender(card: ChildCard): number {
    if (card.state.kind !== "open") return 0;
    const { subagentCardUpdateIntervalMs: interval } = this.clients().cfg;
    const routineAt = card.pending === "routine" ? card.lastFlushAt + interval : 0;
    return Math.max(0, routineAt - Date.now(), this.backoffUntil ? this.backoffUntil + card.jitterMs - performance.now() : 0);
  }

  private schedule(card: ChildCard): Promise<void> | undefined {
    if (card.inFlight) return card.inFlight;
    const { signal } = this.clients();
    if (this.phase !== "active" || signal.aborted || card.state.kind === "closed"
      || (card.state.kind === "terminalPending" ? this.terminalSignal().aborted : !card.pending)) return;
    const wait = this.waitForRender(card);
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
          : (signal.aborted || !card.pending || this.waitForRender(card))) return;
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
    const { child, postToken, accountId } = card;
    card.rendered = snapshot(card);
    const terminalSignal = this.terminalSignal();
    const { cfg, onPosted } = this.clients();
    const ended = terminal !== undefined;
    if (!child.channelId || child.accountId !== accountId || accountId !== cfg.accountId) return;
    const target = { channelId: child.channelId, threadId: child.threadId, accountId: child.accountId };
    const source = { sessionId: child.parentSessionId, runId: child.runId };
    const style = card.fallbackSections ? "section" : cfg.subagentCardStyle;
    const content = cardContent(card, cfg, ended, style);
    const { title, details, output, text, sections } = content;
    const summary = style === "task_card" ? taskSummary(content, cfg.taskCardBodyMaxChars, ended ? undefined : card.milestone) : undefined;
    let task: SlackBlocks[number] | undefined;
    const sendWithFallback = async <T>(send: (blocks: SlackBlocks) => Promise<T>, writeSignal: AbortSignal): Promise<T> => {
      writeSignal.throwIfAborted();
      if (card.fallbackSections || style === "section") return send(sections);
      if (!task && content.block) task = content.block(`${child.runId}:${++card.revision}`);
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
        return await send(summary ? [task, summary] : [task]);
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
      const result = await card.slot.render(content.key, {
        post: (operationId) => sendWithFallback((blocks) =>
          this.client.run(postToken, postSignal, async (postWeb) => (await postSlack(this.host, { postWeb, cfg, signal: postSignal, onPosted },
            target, text, blocks, { ...source, operationId }, terminal ? undefined : 0, postSignal)).ts!), postSignal),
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
      if (!ended && isRateLimited(error)) {
        // Share Retry-After across open cards (floor 0 to 1s; preserve positive values). A newer render may already be pending.
        const seconds = typeof error.retryAfter === "number" && Number.isFinite(error.retryAfter) && error.retryAfter > 0
          ? error.retryAfter : 1;
        this.backoffUntil = Math.max(this.backoffUntil, performance.now() + seconds * 1000);
        if (card.state.kind === "open" && this.clients().cfg.subagentCards) card.pending = "immediate";
        return;
      }
      this.host.logger.warn("Slack subagent card write failed", {
        ...source, ...target, action, messageId, slackError: code ?? "unconfirmed",
      });
      if (action === "delete") return "lost";
    }
  }
}
