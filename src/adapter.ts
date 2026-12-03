import { SocketModeClient } from "@slack/socket-mode";
import { WebClient, type WebAPICallResult } from "@slack/web-api";
import type {
  ChildLifecycleEvent, ChildRunInfo, DispatchAcceptedTurnInput, InboundAttachment, InboundImage,
  MediumDeliveryTarget, OodaHostContext, OodaMedium, Principal,
} from "@unblocklabs/ooda-sdk";
import { routeSlackEvent, slackSessionKey, type SlackInboundEvent } from "./classify.js";
import { normalizeSlackConfig, type SlackConfig } from "./config.js";
import { downloadSlackFile } from "./files.js";
import { markdownToSlack } from "./mrkdwn.js";
import { boundedText, plainSection, slackBlocks, slackError, splitSlackText, writeSlack, type DeliverySource, type SlackBlocks } from "./outbound.js";
import { countTool, SlackReply, toolCounts, type ToolCounts } from "./reply.js";

const PRESENCE_NUDGE = "[System: Still working — post a brief progress update for the user in Slack if helpful.]";
const SILENT_REPLY_HINT = "[Slack: You were not @mentioned directly. If this message is not for you and needs no response, reply with exactly NO_REPLY and nothing else.]";
const ENRICHMENT_MS = 1800;

class SerialByKey {
  private readonly tails = new Map<string, Promise<void>>();

  async run(key: string, fn: () => Promise<void>): Promise<void> {
    const next = (this.tails.get(key) ?? Promise.resolve()).then(fn);
    const tail = next.catch(() => {});
    this.tails.set(key, tail);
    try {
      await next;
    } finally {
      if (this.tails.get(key) === tail) this.tails.delete(key);
    }
  }
}

interface ChildCard {
  child: ChildRunInfo;
  ts: string | null;
  tools: ToolCounts;
  note?: string;
  ended?: boolean;
}

type SocketEnvelope = { ack: () => Promise<void>; event: SlackInboundEvent };

export class SlackAdapter implements OodaMedium {
  readonly id = "slack";
  readonly host: OodaHostContext;
  private cfg: SlackConfig;
  private web: WebClient;
  private socket?: SocketModeClient;
  private bot?: { userId: string; botId?: string };
  private unsubscribeChildren?: () => void;
  private readonly pending = new Set<Promise<void>>();
  private readonly senderNames = new Map<string, Promise<string>>();
  private readonly lifecycle = new SerialByKey();
  private readonly ingress = new SerialByKey();
  private readonly turns = new SerialByKey();
  private readonly activeTurnUsers = new Map<string, string>();
  private readonly childWrites = new SerialByKey();
  private readonly childCards = new Map<string, ChildCard>();
  private readonly firstReplies = new Map<string, { messageId: string; used: boolean }>();
  private readonly presence = new Set<(target: MediumDeliveryTarget) => void>();

  constructor(host: OodaHostContext) {
    this.host = host;
    this.cfg = normalizeSlackConfig(host.pluginConfig, host.stateDir);
    this.web = new WebClient(this.cfg.botToken);
  }

  get config(): SlackConfig { return this.cfg; }
  get webClient(): WebClient { return this.web; }

  start(): Promise<void> {
    return this.lifecycle.run(this.id, () => this.connect());
  }

  stop(): Promise<void> {
    return this.lifecycle.run(this.id, () => this.disconnect());
  }

  private async connect(): Promise<void> {
    if (this.socket) return;
    if (!this.cfg.appToken || !this.cfg.botToken) throw new Error("Slack appToken and botToken are required");
    const auth = await this.web.auth.test();
    if (!auth.ok || !auth.user_id) throw new Error("Slack auth.test did not return the bot user ID");
    const socket = new SocketModeClient({ appToken: this.cfg.appToken });
    this.bot = { userId: auth.user_id, botId: auth.bot_id };
    this.socket = socket;
    socket.on("message", this.onSocketEvent);
    socket.on("app_mention", this.onSocketEvent);
    this.unsubscribeChildren = this.host.children.onEvent((event) => {
      switch (event.type) {
        case "spawned": return this.spawnChild(event.child);
        case "progress": return this.progressChild(event);
        case "ended": return this.endChild(event.child);
      }
    });
    try {
      await socket.start();
    } catch (error) {
      await this.disconnect().catch(() => {});
      throw error;
    }
  }

  private async disconnect(): Promise<void> {
    const socket = this.socket;
    if (!socket) return;
    this.bot = undefined;
    this.socket = undefined;
    socket.off("message", this.onSocketEvent);
    socket.off("app_mention", this.onSocketEvent);
    this.unsubscribeChildren?.();
    this.unsubscribeChildren = undefined;
    try {
      await socket.disconnect();
    } finally {
      while (this.pending.size) await Promise.all(this.pending);
      this.childCards.clear();
    }
  }

  onConfigReload(raw: Record<string, unknown>): Promise<void> {
    return this.lifecycle.run(this.id, async () => {
      const next = normalizeSlackConfig(raw, this.host.stateDir);
      const previous = this.cfg;
      const credentialsChanged = next.appToken !== previous.appToken || next.botToken !== previous.botToken
        || next.accountId !== previous.accountId;
      if (!credentialsChanged) {
        this.cfg = next;
        return;
      }
      if (!next.appToken || !next.botToken) throw new Error("Slack appToken and botToken are required");
      const running = Boolean(this.socket);
      if (running) await this.disconnect();
      const previousWeb = this.web;
      this.web = new WebClient(next.botToken);
      this.cfg = next;
      this.senderNames.clear();
      if (!running) return;
      try {
        await this.connect();
      } catch (error) {
        this.cfg = previous;
        this.web = previousWeb;
        await this.connect().catch(() => this.host.logger.error("Slack connection could not be restored after config reload"));
        throw error;
      }
    });
  }

  private track(task: Promise<void>, description: string): Promise<void> {
    const handled = task.catch((error: unknown) => this.host.logger.warn(description, { slackError: slackError(error) }));
    this.pending.add(handled);
    void handled.then(() => this.pending.delete(handled));
    return handled;
  }

  private readonly onSocketEvent = ({ ack, event }: SocketEnvelope): void => {
    void this.track(this.receive(ack, event), "Slack ingress handling failed; uncommitted events were not acknowledged");
  };

  private async receive(ack: () => Promise<void>, event: SlackInboundEvent): Promise<void> {
    const cfg = this.cfg;
    const inbound = this.bot && routeSlackEvent(event, cfg, this.bot.userId, this.bot.botId);
    if (!inbound) {
      await ack();
      return;
    }
    const { sessionKey, principal, firstReplyOnly, allowSilentReply, requiresParticipatingThread } = inbound;
    const enriched = requiresParticipatingThread ? undefined : this.enrich(cfg, event, principal);
    await this.ingress.run(sessionKey, async () => {
      // A tagged root may still be enriching ahead of this reply on the same key.
      if (requiresParticipatingThread && !this.host.transcripts.getSessionByKey(sessionKey)) {
        await ack();
        return;
      }
      const { userName, images, attachments, notes } = await (enriched ?? this.enrich(cfg, event, principal));
      principal.userName = userName;
      const text = [inbound.prompt, ...notes].filter(Boolean).join("\n");
      const labeled = userName ? `From: ${userName} (${principal.userId})\n${text}` : text;
      const prompt = allowSilentReply ? `${labeled}\n\n${SILENT_REPLY_HINT}` : labeled;
      const occurredAt = Number(event.ts) * 1000;
      const receipt = this.host.commitIngress({
        eventKey: `slack:${event.channel}:${event.ts}`, sessionKey, prompt, displayText: inbound.prompt,
        images, attachments, principal, occurredAt: Number.isFinite(occurredAt) ? Math.floor(occurredAt) : undefined,
      });
      // An ACK transport failure cannot undo a committed turn: retries will now see a duplicate.
      try {
        await ack();
      } catch {
        this.host.logger.warn("Slack ACK failed after ingress was committed");
      }
      if (!receipt.accepted) return;
      const { sessionId } = receipt;
      const added = cfg.ackReaction ? this.react("add", event, cfg.ackReaction) : undefined;
      const work = async () => {
        if (cfg.queueMode === "steer" && !images?.length && principal.userId
          && this.activeTurnUsers.get(sessionId) === principal.userId && this.host.isSessionRunning(sessionId)) {
          // Steer is text-only; image-bearing events need a dispatch to preserve vision input.
          const steered = await this.host.steerSession(sessionId, prompt).catch(() => {
            this.host.logger.warn("Slack live steer failed; queueing a follow-up");
            return false;
          });
          if (steered) return;
        }
        await this.turns.run(
          sessionId,
          () => this.runReply(cfg, {
            sessionId, ingressEventId: receipt.eventId, sessionKey, prompt, principal, images,
          }, firstReplyOnly, allowSilentReply),
        );
      };
      void this.track(work().finally(async () => {
        if (cfg.ackReaction && await added) await this.react("remove", event, cfg.ackReaction);
      }), "Slack turn handling failed");
    });
  }

  private async enrich(cfg: SlackConfig, event: SlackInboundEvent, principal: Principal) {
    const signal = AbortSignal.timeout(ENRICHMENT_MS);
    const name = cfg.labelSenders && principal.userId ? this.senderName(principal.userId, signal) : undefined;
    const files = await Promise.all((event.files ?? []).map(async (file) => {
      try {
        return { file: await downloadSlackFile(cfg, file, signal) };
      } catch {
        return { unavailable: file.name ?? "unnamed file" };
      }
    }));
    const images: InboundImage[] = [];
    const attachments: InboundAttachment[] = [];
    const notes = files.map((result) => {
      if (!result.file) return `[Slack attachment unavailable: ${result.unavailable}]`;
      const { localPath, name, mimeType, data } = result.file;
      attachments.push({ localPath, name, mimeType });
      if (mimeType.startsWith("image/")) images.push({ data: data.toString("base64"), mimeType });
      return `[Attached file: ${localPath} (${name}, ${mimeType})]`;
    });
    return { userName: await name, images: images.length ? images : undefined, attachments: attachments.length ? attachments : undefined, notes };
  }

  private async senderName(userId: string, signal: AbortSignal): Promise<string> {
    let name = this.senderNames.get(userId);
    if (!name) {
      name = this.web.users.info({ user: userId }).then(({ ok, user }) => {
        if (!ok) throw new Error("Slack users.info failed");
        return [user?.profile?.display_name, user?.real_name, user?.profile?.real_name, user?.name]
          .find((value) => value?.trim())?.replace(/\s+/g, " ").trim() ?? userId;
      }).catch(() => {
        this.senderNames.delete(userId);
        return userId;
      });
      // Bound the cache for long-running medium instances.
      if (this.senderNames.size >= 1000) {
        const oldest = this.senderNames.keys().next().value;
        if (oldest !== undefined) this.senderNames.delete(oldest);
      }
      this.senderNames.set(userId, name);
    }
    if (signal.aborted) return userId;
    let timeout = () => {};
    const fallback = new Promise<string>((resolve) => {
      timeout = () => resolve(userId);
      signal.addEventListener("abort", timeout, { once: true });
    });
    try {
      return await Promise.race([name, fallback]);
    } finally {
      signal.removeEventListener("abort", timeout);
    }
  }

  private async react(action: "add" | "remove", event: SlackInboundEvent, name: string): Promise<boolean> {
    let failure: string | undefined;
    try {
      const response = await this.web.reactions[action]({ channel: event.channel, timestamp: event.ts, name });
      if (response.ok) return true;
      failure = response.error;
    } catch (error) {
      failure = slackError(error);
    }
    if (failure !== "already_reacted" && failure !== "no_reaction" && failure !== "missing_scope") {
      this.host.logger.warn(`Slack reactions.${action} failed`, { slackError: failure });
    }
    return false;
  }

  replyTarget(target: MediumDeliveryTarget, source: { sessionId: string; principal: Principal }, explicitThread?: string): MediumDeliveryTarget {
    const { principal, sessionId } = source;
    const first = this.firstReplies.get(sessionId);
    if (explicitThread || !first || first.messageId !== principal.messageId || !target.threadId
      || target.channelId !== principal.channelId || target.threadId !== principal.threadId) return target;
    if (first.used) return { ...target, threadId: undefined };
    first.used = true;
    return target;
  }

  private async runReply(
    cfg: SlackConfig,
    request: DispatchAcceptedTurnInput,
    firstReplyOnly: boolean,
    allowSilentReply = false,
  ): Promise<void> {
    const { principal, sessionId } = request;
    if (!principal.channelId) throw new Error("Slack turn missing channel ID");
    const origin = { channelId: principal.channelId, threadId: principal.threadId, accountId: principal.accountId };
    if (firstReplyOnly && principal.messageId) this.firstReplies.set(sessionId, { messageId: principal.messageId, used: false });
    let target: MediumDeliveryTarget | undefined;
    const route = () => target ??= this.replyTarget(origin, request);
    const source: DeliverySource = { sessionId };
    const reply = new SlackReply(cfg, {
      post: async (body) => (await this.post(route(), body, undefined, source)).ts!,
      update: async (ts, body) => { await this.writeUpdate(route(), ts, body, undefined, source); },
      delete: async (ts) => {
        const address = route();
        await this.write(source, address, "delete", () => this.web.chat.delete({ channel: address.channelId, ts }), ts);
      },
      warn: () => this.host.logger.warn("Slack streaming reply write failed"),
    }, allowSilentReply);
    const stopPresence = this.turnPresence(cfg, sessionId, origin);
    try {
      let result;
      try {
        result = await this.dispatchReply(request, reply);
      } catch (error) {
        stopPresence();
        await reply.finish("Could not complete this turn.");
        throw error;
      }
      stopPresence();
      source.runId = result.runId;
      await reply.finish(result.text || (result.aborted ? "Turn cancelled." : ""), result.noReply);
    } finally {
      stopPresence();
      this.firstReplies.delete(sessionId);
    }
  }

  private async dispatchReply(request: DispatchAcceptedTurnInput, reply: SlackReply) {
    const { sessionId, principal } = request;
    if (principal.userId) this.activeTurnUsers.set(sessionId, principal.userId);
    try {
      return await this.host.dispatchTurn({ ...request, onEvent: (event) => reply.onEvent(event) });
    } finally {
      this.activeTurnUsers.delete(sessionId);
    }
  }

  private turnPresence(cfg: SlackConfig, sessionId: string, origin: MediumDeliveryTarget): () => void {
    if (!cfg.turnPresenceSec) return () => {};
    let timer: NodeJS.Timeout | undefined;
    const arm = () => {
      clearTimeout(timer);
      timer = setTimeout(() => {
        if (this.host.isSessionRunning(sessionId)) {
          void this.host.steerSession(sessionId, PRESENCE_NUDGE).catch(() => this.host.logger.warn("Slack presence nudge failed"));
        }
      }, cfg.turnPresenceSec * 1000);
      timer.unref();
    };
    const onSend = (target: MediumDeliveryTarget) => {
      if (target.channelId === origin.channelId && (target.threadId ?? null) === (origin.threadId ?? null)) arm();
    };
    this.presence.add(onSend);
    arm();
    return () => {
      clearTimeout(timer);
      this.presence.delete(onSend);
    };
  }

  async write<T extends WebAPICallResult>(
    source: DeliverySource | undefined, target: MediumDeliveryTarget, action: "post" | "update" | "delete" | "upload",
    call: () => Promise<T>, messageId?: string,
  ): Promise<T> {
    if (target.accountId && target.accountId !== this.cfg.accountId) throw new Error("Slack target belongs to a different account");
    const result = await writeSlack(this.host, source, { ...target, accountId: this.cfg.accountId }, action, call, messageId);
    if (action !== "delete") for (const onSend of this.presence) onSend(target);
    return result;
  }

  private post(target: MediumDeliveryTarget, text: string, blocks?: SlackBlocks, source?: DeliverySource) {
    return this.write(source, target, "post", () => this.web.chat.postMessage({
      channel: target.channelId, thread_ts: target.threadId ?? undefined, text, blocks,
    }));
  }

  private writeUpdate(target: MediumDeliveryTarget, ts: string, text: string, blocks?: SlackBlocks, source?: DeliverySource) {
    return this.write(source, target, "update", () => this.web.chat.update({ channel: target.channelId, ts, text, blocks }), ts);
  }

  update(target: MediumDeliveryTarget, ts: string, text: string, blocks?: SlackBlocks, source?: DeliverySource) {
    const formatted = this.cfg.formatMrkdwn && !blocks ? markdownToSlack(text) : text;
    return this.writeUpdate(target, ts, formatted, blocks, source);
  }

  async send(target: MediumDeliveryTarget, text: string, blocks?: SlackBlocks, source?: DeliverySource) {
    const formatted = this.cfg.formatMrkdwn && !blocks ? markdownToSlack(text) : text;
    const chunks = splitSlackText(formatted || (blocks?.length ? "Slack message" : ""));
    const posts = [];
    for (const [index, chunk] of chunks.entries()) posts.push(await this.post(target, chunk, index === 0 ? blocks : undefined, source));
    return posts;
  }

  async deliver(target: MediumDeliveryTarget, text: string, opts?: { native?: unknown }): Promise<{ messageId?: string }> {
    const chatType = target.channelId.startsWith("D") ? "direct" : "channel";
    const key = slackSessionKey(chatType, target.channelId, target.threadId);
    const session = this.host.transcripts.getSessionByKey(key);
    const native = opts?.native;
    let blocks: unknown;
    if (Array.isArray(native)) blocks = native;
    else if (native && typeof native === "object" && "blocks" in native) blocks = native.blocks;
    const [post] = await this.send(target, text, blocks === undefined ? undefined : slackBlocks(blocks), session ?? undefined);
    return { messageId: post?.ts };
  }

  private spawnChild(child: ChildRunInfo): Promise<void> | void {
    if (!this.cfg.subagentCards || child.medium !== "slack" || !child.channelId || this.childCards.has(child.runId)) return;
    const card = { child, ts: child.cardMessageId, tools: new Map() };
    this.childCards.set(child.runId, card);
    return this.renderChild(card);
  }

  private progressChild(event: Extract<ChildLifecycleEvent, { type: "progress" }>): Promise<void> | void {
    const card = this.childCards.get(event.runId);
    if (!this.cfg.subagentCards || !card || card.ended || (!event.toolName && !event.statusText)) return;
    if (event.toolName) countTool(card.tools, event.toolName, event.isError);
    if (event.statusText) card.note = event.statusText;
    return this.renderChild(card);
  }

  private endChild(child: ChildRunInfo): Promise<void> | void {
    if (child.medium !== "slack" || !child.channelId) return;
    const card: ChildCard = this.childCards.get(child.runId) ?? { child, ts: child.cardMessageId, tools: new Map() };
    if ((!this.cfg.subagentCards && !this.childCards.has(child.runId) && !card.ts) || card.ended) return;
    card.ended = true;
    card.child = child;
    card.ts ??= child.cardMessageId;
    this.childCards.set(child.runId, card);
    return this.renderChild(card);
  }

  private renderChild(card: ChildCard): Promise<void> {
    const { child, tools, note, ended } = card;
    const heading = `${boundedText(child.label, 180)} — ${child.status}`;
    const counts = tools.size ? `Tools: ${boundedText(toolCounts(tools), 650)}` : "";
    const summary = ended ? child.resultText || child.error : note;
    const body = [counts, summary ? boundedText(summary, 1400) : ""].filter(Boolean).join("\n");
    const blocks = [plainSection(heading), ...(body ? [plainSection(body)] : [])];
    const text = [heading, body].filter(Boolean).join("\n");
    return this.track(this.childWrites.run(child.runId, async () => {
      try {
        if (!child.channelId) return;
        const target = { channelId: child.channelId, threadId: child.threadId };
        const source = { sessionId: child.parentSessionId, runId: child.runId };
        if (card.ts) await this.writeUpdate(target, card.ts, text, blocks, source);
        else {
          const { ts } = await this.post(target, text, blocks, source);
          if (ts) {
            card.ts = ts;
            this.host.children.setCardMessageId(child.runId, ts);
          }
        }
      } finally {
        if (ended) this.childCards.delete(child.runId);
      }
    }), "Slack subagent card write failed");
  }
}
