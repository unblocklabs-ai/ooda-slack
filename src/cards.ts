import { startTimer, type ChildLifecycleEvent, type ChildRunInfo, type OodaHostContext } from "@unblocklabs/ooda-sdk";
import { boundedText, plainSection, postSlack, slackError, writeSlack, type SlackBlocks } from "./outbound.js";
import { countTool, toolCounts, type ToolCounts } from "./reply.js";
import { SlackMessageSlot } from "./slot.js";
import type { SlackWriteClients } from "./writer.js";

interface ChildCard {
  clients: SlackWriteClients;
  child: ChildRunInfo;
  slot: SlackMessageSlot;
  tools: ToolCounts;
  revision: number;
  tail?: Promise<void>;
  fallbackSections?: boolean;
  note?: string;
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

export class ChildCardPresenter {
  private readonly cards = new Map<string, ChildCard>();
  private readonly waitingForParent = new Map<string, Promise<void>>();

  constructor(private readonly host: OodaHostContext, private readonly clients: () => SlackWriteClients) {}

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

  reset(): void {
    // A reconnect does not make an unconfirmed create safe to retry.
    for (const [runId, card] of this.cards) if (!card.slot.uncertain) this.cards.delete(runId);
  }

  onEvent(event: ChildLifecycleEvent): Promise<void> | undefined {
    const clients = this.clients();
    const { cfg } = clients;
    if (event.type === "progress") {
      const card = this.cards.get(event.runId);
      if (!cfg.subagentCards || !card || card.clients.cfg.accountId !== cfg.accountId
        || card.ended || (!event.toolName && !event.statusText)) return;
      if (event.toolName) countTool(card.tools, event.toolName, event.isError);
      if (event.statusText) card.note = event.statusText;
      return this.render(card, clients.signal);
    }
    const { child } = event;
    if (child.medium !== "slack" || !child.channelId || child.accountId !== cfg.accountId) return;
    const existing = this.cards.get(child.runId);
    if (event.type === "spawned" && (!cfg.subagentCards || existing)) return;
    if (existing?.ended || (existing && existing.child.accountId !== child.accountId)
      || (!cfg.subagentCards && !existing && !child.cardMessageId)) return;
    const card: ChildCard = existing ?? { clients, child, slot: new SlackMessageSlot(), tools: new Map(), revision: 0 };
    card.child = child;
    card.ended = event.type === "ended";
    this.cards.set(child.runId, card);
    return this.render(card, clients.signal);
  }

  private async waitForParent(parent: Promise<void> | undefined, maxMs: number): Promise<void> {
    if (!parent || !maxMs) return;
    let cancel!: () => void;
    const timeout = new Promise<void>((resolve) => { cancel = startTimer(maxMs, resolve); });
    try {
      await Promise.race([parent, timeout]);
    } finally {
      cancel();
    }
  }

  private render(card: ChildCard, signal: AbortSignal): Promise<void> {
    const { child, clients, tools, note, ended } = card;
    const { cfg, web } = clients;
    if (!child.channelId || child.accountId !== cfg.accountId) return Promise.resolve();
    const pendingParent = this.waitingForParent.get(child.parentSessionId);
    const target = { channelId: child.channelId, threadId: child.threadId, accountId: child.accountId };
    const source = { sessionId: child.parentSessionId, runId: child.runId };
    const title = boundedText(child.label || "Background task", cfg.taskCardTitleMaxChars);
    const counts = tools.size ? `Tools: ${boundedText(toolCounts(tools), 650)}` : "";
    const details = [note, counts].filter(Boolean).join("\n\n");
    const outcome = ended ? (child.status === "completed" ? child.resultText : child.error || "Stopped") : undefined;
    const output = outcome ? boundedText(stripBasicMarkdown(outcome).trim(), cfg.taskCardOutputMaxChars) : "";
    const heading = `${title} — ${child.status}`;
    const body = boundedText([counts, ended ? output : note].filter(Boolean).join("\n\n"), cfg.taskCardBodyMaxChars);
    const text = [heading, body].filter(Boolean).join("\n");
    const sections: SlackBlocks = [plainSection(heading), ...(body ? [plainSection(body)] : [])];
    const sendWithFallback = async <T>(send: (blocks: SlackBlocks) => Promise<T>): Promise<T> => {
      if (card.fallbackSections || cfg.subagentCardStyle === "section") return send(sections);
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
        card.fallbackSections = true;
        return send(sections);
      }
    };
    const next = (card.tail ?? Promise.resolve()).then(async () => {
      try {
        if (card.slot.empty && !child.cardMessageId) await this.waitForParent(pendingParent, cfg.subagentCardDelayMs);
        if (target.accountId !== this.clients().cfg.accountId) return;
        const ts = await card.slot.render(text, {
          post: async (operationId) => (await sendWithFallback((blocks) =>
            postSlack(this.host, { ...clients, signal }, target, text, blocks, { ...source, operationId }))).ts!,
          update: async (ts) => {
            await sendWithFallback((blocks) => writeSlack(this.host, undefined, target, "update", () =>
              web.chat.update({ channel: target.channelId, ts, text, blocks }), ts));
          },
        }, child.cardMessageId);
        if (ts) this.host.children.setCardMessageId(child.runId, ts);
      } finally {
        if (ended) this.cards.delete(child.runId);
      }
    });
    card.tail = next.catch(() => {});
    return next;
  }
}
