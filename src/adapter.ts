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
import { beginSlackWrite, boundedText, plainSection, postClient, postSlack, slackBlocks, slackError, splitSlackText, stripBasicMarkdown, taskCardBlock, writeSlack, type DeliverySource, type SlackBlocks } from "./outbound.js";
import { countTool, SlackReply, toolCounts, type ToolCounts } from "./reply.js";
import { SlackMessageSlot } from "./slot.js";

const PRESENCE_NUDGE = "[System: Still working — post a brief progress update for the user in Slack if helpful.]";
const SILENT_REPLY_HINT = "[Slack: You were not @mentioned directly. If this message is not for you and needs no response, reply with exactly NO_REPLY and nothing else.]";
const STALE_DM_ERRORS = new Set(["channel_not_found", "not_in_channel", "is_archived"]);

function writeToken(cfg: SlackConfig): string {
  return cfg.userTokenReadOnly === false ? cfg.userToken ?? cfg.botToken : cfg.botToken;
}

function enrichmentSignal(cfg: SlackConfig): AbortSignal {
  return cfg.enrichmentTimeoutMs ? AbortSignal.timeout(cfg.enrichmentTimeoutMs) : new AbortController().signal;
}

function deliveryAddress(raw: string): { userId: string } | { channelId: string } {
  const id = raw.trim();
  const prefix = /^(user|channel):/i.exec(id)?.[1].toLowerCase();
  const address = prefix ? id.slice(prefix.length + 1).trim() : id;
  if (prefix !== "channel" && /^[UW][A-Z0-9]+$/.test(address)) return { userId: address };
  if (prefix === "user") throw new Error("Invalid Slack user ID");
  if (!address) throw new Error("Slack channel ID is required");
  return { channelId: address };
}

async function untilAborted<T>(promise: Promise<T>, signal: AbortSignal): Promise<T | undefined> {
  let abort = () => {};
  const aborted = new Promise<undefined>((resolve) => {
    abort = () => resolve(undefined);
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
  });
  try {
    return await Promise.race([aborted, promise]);
  } finally {
    signal.removeEventListener("abort", abort);
  }
}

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
  slot: SlackMessageSlot;
  tools: ToolCounts;
  revision: number;
  fallbackSections?: boolean;
  note?: string;
  ended?: boolean;
}

type SocketEnvelope = { ack: () => Promise<void>; event: SlackInboundEvent };
type Posting = { postWeb: WebClient; cfg: SlackConfig };

export class SlackAdapter implements OodaMedium {
  readonly id = "slack";
  readonly host: OodaHostContext;
  private cfg: SlackConfig;
  private web: WebClient;
  private postWeb: WebClient;
  private userWeb?: WebClient;
  private socket?: SocketModeClient;
  private bot?: { userId: string; botId?: string; teamId?: string };
  private unsubscribeChildren?: () => void;
  private readonly pending = new Set<Promise<void>>();
  private readonly senderNames = new Map<string, Promise<string>>();
  private dmChannels = new Map<string, Promise<string>>();
  private dmShutdown = new AbortController();
  private readonly enriching = new Map<string, { users: number; result?: ReturnType<SlackAdapter["enrich"]> }>();
  private readonly lifecycle = new SerialByKey();
  private readonly ingress = new SerialByKey();
  private readonly turns = new SerialByKey();
  private readonly activeTurns = new Map<string, DispatchAcceptedTurnInput>();
  private readonly activeTurnDone = new Map<string, Promise<void>>();
  private readonly childWrites = new SerialByKey();
  private readonly childCards = new Map<string, ChildCard>();
  private readonly firstReplies = new Map<string, { messageId: string; used: boolean }>();
  private readonly presence = new Set<(target: MediumDeliveryTarget) => void>();

  constructor(host: OodaHostContext) {
    this.host = host;
    this.cfg = normalizeSlackConfig(host.pluginConfig, host.stateDir);
    this.web = new WebClient(this.cfg.botToken);
    this.postWeb = postClient(writeToken(this.cfg));
    this.userWeb = this.cfg.userToken ? new WebClient(this.cfg.userToken) : undefined;
  }

  get config(): SlackConfig { return this.cfg; }
  get webClient(): WebClient { return this.cfg.userTokenReadOnly === false ? this.readWebClient : this.web; }
  get readWebClient(): WebClient { return this.userWeb ?? this.web; }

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
    if (this.dmShutdown.signal.aborted) this.dmShutdown = new AbortController();
    this.bot = { userId: auth.user_id, botId: auth.bot_id, teamId: auth.team_id };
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
      this.recoverIngress(this.cfg);
      await socket.start();
    } catch (error) {
      await this.disconnect().catch(() => {});
      throw error;
    }
  }

  private recoverIngress(cfg: SlackConfig): void {
    const pending = this.host.listPendingIngress?.("slack", { accountId: cfg.accountId }) ?? [];
    for (const { sessionId, eventId, sessionKey, prompt, principal, recoveryMeta } of pending.toSorted((a, b) => a.seq - b.seq)) {
      void this.track(this.turns.run(sessionId, () => this.runReply(cfg, {
        sessionId, ingressEventId: eventId, sessionKey, prompt, principal,
      }, recoveryMeta?.firstReplyOnly === true, recoveryMeta?.allowSilentReply === true)), "Slack pending ingress recovery failed");
    }
  }

  private async disconnect(dmAbortReason = "Slack adapter stopped while opening a DM"): Promise<void> {
    this.dmShutdown.abort(new Error(dmAbortReason));
    this.dmChannels = new Map();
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
      // A reconnect does not make an unconfirmed create safe to retry.
      for (const [runId, card] of this.childCards) if (!card.slot.uncertain) this.childCards.delete(runId);
    }
  }

  onConfigReload(raw: Record<string, unknown>): Promise<void> {
    return this.lifecycle.run(this.id, async () => {
      const next = normalizeSlackConfig(raw, this.host.stateDir);
      const previous = this.cfg;
      const credentialsChanged = next.appToken !== previous.appToken || next.botToken !== previous.botToken
        || next.accountId !== previous.accountId;
      if (credentialsChanged && (!next.appToken || !next.botToken)) throw new Error("Slack appToken and botToken are required");
      const reconnect = credentialsChanged && Boolean(this.socket);
      if (reconnect) await this.disconnect("Slack delivery credentials changed while opening a DM");
      const previousWeb = this.web;
      const previousPostWeb = this.postWeb;
      const previousUserWeb = this.userWeb;
      if (next.botToken !== previous.botToken) this.web = new WebClient(next.botToken);
      if (writeToken(next) !== writeToken(previous)) this.postWeb = postClient(writeToken(next));
      if (next.userToken !== previous.userToken) this.userWeb = next.userToken ? new WebClient(next.userToken) : undefined;
      this.cfg = next;
      if (this.postWeb !== previousPostWeb || next.accountId !== previous.accountId) this.dmChannels = new Map();
      if (credentialsChanged || this.userWeb !== previousUserWeb) this.senderNames.clear();
      if (!reconnect) return;
      try {
        await this.connect();
      } catch (error) {
        this.cfg = previous;
        this.web = previousWeb;
        this.postWeb = previousPostWeb;
        this.userWeb = previousUserWeb;
        this.dmChannels = new Map();
        this.senderNames.clear();
        await this.connect().catch(() => this.host.logger.error("Slack connection could not be restored after config reload"));
        throw error;
      }
    });
  }

  private track(task: Promise<void>, description: string): Promise<void> {
    const handled = task.catch((error: unknown) => this.host.logger.warn(description, {
      error: error instanceof Error ? error.message : String(error), slackError: slackError(error),
    }));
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
    const eventKey = `slack:${event.channel}:${event.ts}`;
    const historyLimit = event.thread_ts
      ? cfg.channels[event.channel]?.initialHistoryLimit ?? cfg.channels["*"]?.initialHistoryLimit ?? cfg.initialHistoryLimit
      : 0;
    const shared = this.enriching.get(eventKey) ?? { users: 0 };
    this.enriching.set(eventKey, shared);
    shared.users++;
    const enrich = () => shared.result ??= this.enrich(cfg, event, principal);
    // Observe an eagerly started rejection until the serialized commit can await it.
    if (!requiresParticipatingThread) void enrich().catch(() => {});
    await this.ingress.run(sessionKey, async () => {
      // A tagged root may still be enriching ahead of this reply on the same key.
      const session = (requiresParticipatingThread || historyLimit > 0) && this.host.transcripts.getSessionByKey(sessionKey);
      if (requiresParticipatingThread && !session) {
        await ack();
        return;
      }
      const [{ userName, images, attachments, notes }, history] = await Promise.all([
        enrich(),
        !session && historyLimit > 0 ? this.threadHistory(cfg, event, historyLimit) : undefined,
      ]);
      principal.userName = userName;
      const text = [inbound.prompt, ...notes].filter(Boolean).join("\n");
      const labeled = userName ? `From: ${userName} (${principal.userId})\n${text}` : text;
      const prompt = [history, labeled, allowSilentReply ? SILENT_REPLY_HINT : undefined].filter(Boolean).join("\n\n");
      const occurredAt = Number(event.ts) * 1000;
      const receipt = this.host.commitIngress({
        eventKey, sessionKey, prompt, displayText: inbound.prompt,
        images, attachments, principal, occurredAt: Number.isFinite(occurredAt) ? Math.floor(occurredAt) : undefined,
        recoveryMeta: {
          firstReplyOnly, allowSilentReply, accountId: cfg.accountId, threadId: principal.threadId,
          channelId: principal.channelId, messageId: principal.messageId,
        },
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
          && this.activeTurns.get(sessionId)?.principal.userId === principal.userId && this.host.isSessionRunning(sessionId)) {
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
    }).finally(() => {
      if (--shared.users === 0) this.enriching.delete(eventKey);
    });
  }

  private async enrich(cfg: SlackConfig, event: SlackInboundEvent, principal: Principal) {
    const signal = enrichmentSignal(cfg);
    const name = cfg.labelSenders && principal.userId ? this.senderName(principal.userId, signal) : undefined;
    const files = await Promise.all((event.files ?? []).map(async (file) => {
      try {
        return { file: await downloadSlackFile(cfg, file, signal) };
      } catch {
        return { unavailable: file.name ?? "unnamed file", id: file.id };
      }
    }));
    const images: InboundImage[] = [];
    const attachments: InboundAttachment[] = [];
    const notes = files.map((result) => {
      if (!result.file) return `[Slack attachment unavailable: ${result.unavailable}${result.id ? ` (fileId: ${result.id})` : ""}]`;
      const { localPath, name, mimeType, data } = result.file;
      attachments.push({ localPath, name, mimeType });
      if (mimeType.startsWith("image/")) images.push({ data: data.toString("base64"), mimeType });
      return `[Attached file: ${localPath} (${name}, ${mimeType})]`;
    });
    return { userName: await name, images: images.length ? images : undefined, attachments: attachments.length ? attachments : undefined, notes };
  }

  private async threadHistory(cfg: SlackConfig, event: SlackInboundEvent, limit: number): Promise<string | undefined> {
    if (!event.thread_ts) return;
    const signal = enrichmentSignal(cfg);
    const response = await untilAborted(this.readWebClient.conversations.replies({
      channel: event.channel, ts: event.thread_ts, limit: limit + 2,
    }), signal).catch(() => undefined);
    if (!response?.ok) return;
    const before = Number(event.ts);
    const messages = (response.messages ?? []).flatMap(({ ts, text, user }) => {
      const time = Number(ts);
      const body = text?.trim();
      return time < before && body ? [{ time, body, user }] : [];
    }).sort((a, b) => a.time - b.time).slice(-limit);
    if (!messages.length) return;
    const lines = await Promise.all(messages.map(async ({ body, user }) =>
      cfg.labelSenders && user ? `${await this.senderName(user, signal)}: ${body}` : body));
    const history = lines.join("\n").replace(/<(\/?slack_thread_history)>/g, "&lt;$1&gt;");
    return `<slack_thread_history>\n${history}\n</slack_thread_history>`;
  }

  private async senderName(userId: string, signal: AbortSignal): Promise<string> {
    if (signal.aborted) return userId;
    let name = this.senderNames.get(userId);
    if (!name) {
      name = this.readWebClient.users.info({ user: userId }).then(({ ok, user }) => {
        if (!ok) throw new Error("Slack users.info failed");
        return [user?.profile?.display_name, user?.real_name, user?.profile?.real_name, user?.name]
          .find((value) => value?.trim())?.replace(/\s+/g, " ").trim() ?? userId;
      }).catch(() => {
        if (this.senderNames.get(userId) === name) this.senderNames.delete(userId);
        return userId;
      });
      // Bound the cache for long-running medium instances.
      if (this.senderNames.size >= 1000) {
        const oldest = this.senderNames.keys().next().value;
        if (oldest !== undefined) this.senderNames.delete(oldest);
      }
      this.senderNames.set(userId, name);
    }
    return await untilAborted(name, signal) ?? userId;
  }

  private async react(action: "add" | "remove", event: SlackInboundEvent, name: string): Promise<boolean> {
    let failure: string | undefined;
    try {
      const response = await this.webClient.reactions[action]({ channel: event.channel, timestamp: event.ts, name });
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
    const { postWeb } = this;
    const teamId = this.bot?.teamId;
    const reply = new SlackReply(cfg, {
      nativeStream: cfg.nativeStreaming && cfg.streamEdits && !cfg.progressCards && origin.threadId ? () => {
        const address = route();
        if (!address.threadId) return;
        this.assertAccount(address, cfg.accountId);
        const streamer = postWeb.chatStream({
          channel: address.channelId, thread_ts: address.threadId,
          recipient_team_id: teamId, recipient_user_id: principal.userId,
          buffer_size: cfg.streamBufferSize || undefined,
        });
        return { streamer, record: beginSlackWrite(this.host, source, { ...address, accountId: cfg.accountId }, "post") };
      } : undefined,
      post: async (body, operationId) => (await this.post(route(), body, undefined, { ...source, operationId })).ts!,
      update: async (ts, body) => { await this.writeUpdate(route(), ts, body); },
      delete: async (ts) => {
        const address = route();
        await this.write(undefined, address, "delete", () => this.webClient.chat.delete({ channel: address.channelId, ts }), ts);
      },
      warn: (error) => this.host.logger.warn("Slack streaming reply write failed", { error: error instanceof Error ? error.message : String(error) }),
    }, allowSilentReply);
    const stopPresence = this.turnPresence(cfg, request, origin);
    try {
      let result;
      try {
        result = await this.dispatchReply(request, reply);
      } catch (error) {
        stopPresence();
        await this.track(reply.finish("Could not complete this turn."), "Slack failure reply could not be delivered");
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
    const { sessionId } = request;
    let acceptingEvents = true;
    let resolveDone!: () => void;
    const donePromise = new Promise<void>((resolve) => { resolveDone = resolve; });
    this.activeTurnDone.set(sessionId, donePromise);
    try {
      return await this.host.dispatchTurn({ ...request, onEvent: (event) => {
        if (!acceptingEvents) return;
        this.activeTurns.set(sessionId, request);
        reply.onEvent(event);
      } });
    } finally {
      acceptingEvents = false;
      if (this.activeTurns.get(sessionId) === request) this.activeTurns.delete(sessionId);
      if (this.activeTurnDone.get(sessionId) === donePromise) this.activeTurnDone.delete(sessionId);
      resolveDone();
    }
  }

  private turnPresence(cfg: SlackConfig, request: DispatchAcceptedTurnInput, origin: MediumDeliveryTarget): () => void {
    if (!cfg.turnPresenceSec) return () => {};
    const { sessionId } = request;
    let timer: NodeJS.Timeout | undefined;
    const arm = () => {
      clearTimeout(timer);
      timer = setTimeout(() => {
        if (this.activeTurns.get(sessionId) === request && this.host.isSessionRunning(sessionId)) {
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

  private assertAccount(target: MediumDeliveryTarget, accountId = this.cfg.accountId): void {
    if (target.accountId && target.accountId !== accountId) throw new Error("Slack target belongs to a different account");
  }

  private posting(): Posting {
    return { postWeb: this.postWeb, cfg: this.cfg };
  }

  async write<T extends WebAPICallResult>(
    source: DeliverySource | undefined, target: MediumDeliveryTarget, action: "post" | "update" | "delete" | "upload",
    call: () => Promise<T>, messageId?: string,
  ): Promise<T> {
    this.assertAccount(target);
    return this.writeToTarget(source, { ...target, accountId: this.cfg.accountId }, action, call, messageId);
  }

  private async writeToTarget<T extends WebAPICallResult>(
    source: DeliverySource | undefined, target: MediumDeliveryTarget, action: "post" | "update" | "delete" | "upload",
    call: () => Promise<T>, messageId?: string,
  ): Promise<T> {
    const result = await writeSlack(this.host, source, target, action, call, messageId);
    if (action !== "delete") for (const onSend of this.presence) onSend(target);
    return result;
  }

  private async post(target: MediumDeliveryTarget, text: string, blocks?: SlackBlocks, source?: DeliverySource,
    { postWeb, cfg } = this.posting(), maxWaitMs = cfg.rateLimitMaxWaitMs) {
    this.assertAccount(target, cfg.accountId);
    return this.writeToTarget(source, { ...target, accountId: cfg.accountId }, "post", () => postSlack(postWeb, {
      channel: target.channelId, thread_ts: target.threadId ?? undefined, text, blocks,
    }, maxWaitMs));
  }

  private writeUpdate(target: MediumDeliveryTarget, ts: string, text: string, blocks?: SlackBlocks, source?: DeliverySource) {
    return this.write(source, target, "update", () => this.webClient.chat.update({ channel: target.channelId, ts, text, blocks }), ts);
  }

  update(target: MediumDeliveryTarget, ts: string, text: string, blocks?: SlackBlocks, source?: DeliverySource) {
    const formatted = this.cfg.formatMrkdwn && !blocks ? markdownToSlack(text) : text;
    return this.writeUpdate(target, ts, formatted, blocks, source);
  }

  send(target: MediumDeliveryTarget, text: string, blocks?: SlackBlocks, source?: DeliverySource) {
    return this.sendChunks(this.posting(), target, text, blocks, source);
  }

  private async sendChunks(posting: Posting, target: MediumDeliveryTarget, text: string, blocks?: SlackBlocks, source?: DeliverySource) {
    const formatted = posting.cfg.formatMrkdwn && !blocks ? markdownToSlack(text) : text;
    const chunks = splitSlackText(formatted || (blocks?.length ? "Slack message" : ""));
    const posts = [];
    const maxWaitMs = chunks.length === 1 ? posting.cfg.rateLimitMaxWaitMs : 0;
    for (const [index, chunk] of chunks.entries()) posts.push(await this.post(target, chunk, index === 0 ? blocks : undefined, source, posting, maxWaitMs));
    return posts;
  }

  private async openDm(userId: string, { postWeb, cfg }: Posting, shutdown: AbortSignal): Promise<string> {
    const signal = cfg.dmOpenTimeoutMs ? AbortSignal.any([shutdown, AbortSignal.timeout(cfg.dmOpenTimeoutMs)]) : shutdown;
    // conversations.open has no per-call signal. A dedicated client's interceptor cancels the HTTP request as well as the wait.
    const client = new WebClient(postWeb.token, {
      retryConfig: { retries: 0 }, rejectRateLimitedCalls: true, requestInterceptor: (request) => ({ ...request, signal }),
    });
    const result = await untilAborted(client.conversations.open({ users: userId }), signal);
    signal.throwIfAborted();
    const channelId = result?.channel?.id?.trim();
    if (!result?.ok || !channelId) throw new Error(`Slack returned no DM channel ID for ${userId}`);
    return channelId;
  }

  private async resolveDelivery(target: MediumDeliveryTarget, posting: Posting) {
    this.assertAccount(target, posting.cfg.accountId);
    const address = deliveryAddress(target.channelId);
    if ("channelId" in address) return { destination: { ...target, channelId: address.channelId } };
    const { userId } = address;
    const cache = this.dmChannels;
    const shutdown = this.dmShutdown.signal;
    shutdown.throwIfAborted();
    let pending = cache.get(userId);
    if (!pending) {
      pending = this.openDm(userId, posting, shutdown).catch((error: unknown) => {
        cache.delete(userId);
        throw error;
      });
      cache.set(userId, pending);
    }
    const channelId = await pending;
    shutdown.throwIfAborted();
    if (cache !== this.dmChannels) throw new Error("Slack delivery credentials changed while opening a DM");
    return {
      destination: { ...target, channelId },
      evictDm: () => { if (cache.get(userId) === pending) cache.delete(userId); },
    };
  }

  async previewDelivery(target: MediumDeliveryTarget): Promise<MediumDeliveryTarget> {
    return (await this.resolveDelivery(target, this.posting())).destination;
  }

  async deliver(target: MediumDeliveryTarget, text: string, opts?: { native?: unknown }): Promise<{ messageId?: string }> {
    const posting = this.posting();
    const { destination, evictDm } = await this.resolveDelivery(target, posting);
    const { channelId, threadId } = destination;
    const chatType = channelId.startsWith("D") ? "direct" : "channel";
    const key = slackSessionKey(chatType, channelId, threadId);
    const session = this.host.transcripts.getSessionByKey(key);
    const native = opts?.native;
    let blocks: unknown;
    if (Array.isArray(native)) blocks = native;
    else if (native && typeof native === "object" && "blocks" in native) blocks = native.blocks;
    try {
      const [post] = await this.sendChunks(posting, destination, text, blocks === undefined ? undefined : slackBlocks(blocks), session ?? undefined);
      return { messageId: post?.ts };
    } catch (error) {
      if (evictDm && STALE_DM_ERRORS.has(slackError(error) ?? "")) evictDm();
      throw error;
    }
  }

  private spawnChild(child: ChildRunInfo): Promise<void> | void {
    if (!this.cfg.subagentCards || child.medium !== "slack" || !child.channelId || this.childCards.has(child.runId)) return;
    const card: ChildCard = { child, slot: new SlackMessageSlot(), tools: new Map(), revision: 0 };
    this.childCards.set(child.runId, card);
    return this.renderChild(card, true);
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
    const existing = this.childCards.get(child.runId);
    if ((!this.cfg.subagentCards && !existing && !child.cardMessageId) || existing?.ended) return;
    const card: ChildCard = existing ?? { child, slot: new SlackMessageSlot(), tools: new Map(), revision: 0 };
    card.ended = true;
    card.child = child;
    this.childCards.set(child.runId, card);
    return this.renderChild(card);
  }

  private renderChild(card: ChildCard, initialSpawn = false): Promise<void> {
    const { child, tools, note, ended } = card;
    const status: "in_progress" | "complete" | "error" = !ended && child.status === "running"
      ? "in_progress"
      : child.status === "completed" ? "complete" : "error";
    const title = boundedText(child.label || "Background task", 180);
    const counts = tools.size ? `Tools: ${boundedText(toolCounts(tools), 650)}` : "";
    const details = [note, counts].filter(Boolean).join("\n\n");
    const rawOutcome = ended ? (child.status === "completed" ? child.resultText : child.error || "Stopped") : undefined;
    const output = rawOutcome ? boundedText(stripBasicMarkdown(rawOutcome).trim(), 320) : undefined;
    const fallbackHeading = `${title} — ${child.status}`;
    const fallbackBody = [counts, ended ? output : note].filter(Boolean).join("\n\n");
    const fallbackBlocks: SlackBlocks = [plainSection(fallbackHeading), ...(fallbackBody ? [plainSection(fallbackBody)] : [])];
    const text = [fallbackHeading, fallbackBody].filter(Boolean).join("\n");
    return this.track(this.childWrites.run(child.runId, async () => {
      try {
        if (!child.channelId) return;
        // Let a fast parent Mouth ack finish posting first so the task card lands cleanly below it.
        if (initialSpawn && card.revision === 0 && !child.cardMessageId && this.cfg.subagentCardDelayMs > 0) {
          const parentDone = this.activeTurnDone.get(child.parentSessionId);
          if (parentDone) {
            await Promise.race([parentDone, new Promise((resolve) => setTimeout(resolve, this.cfg.subagentCardDelayMs).unref())]);
          }
        }
        const useSections = card.fallbackSections || this.cfg.subagentCardStyle === "section";
        const buildBlocks = (): SlackBlocks => useSections
          ? fallbackBlocks
          : [taskCardBlock({
              taskId: child.runId,
              blockId: `${child.runId}:${++card.revision}`,
              title,
              status,
              details: details || undefined,
              output,
            })];
        const target = { channelId: child.channelId, threadId: child.threadId };
        const source = { sessionId: child.parentSessionId, runId: child.runId };
        const sendWithFallback = async <T>(fn: (blocks: SlackBlocks) => Promise<T>): Promise<T> => {
          try {
            return await fn(buildBlocks());
          } catch (err) {
            const code = slackError(err);
            if (!card.fallbackSections && (code === "invalid_blocks" || code === "invalid_blocks_format")) {
              card.fallbackSections = true;
              return await fn(fallbackBlocks);
            }
            throw err;
          }
        };
        const ts = await card.slot.render(text, {
          post: async (operationId) => (await sendWithFallback((blocks) => this.post(target, text, blocks, { ...source, operationId }))).ts!,
          update: async (ts) => { await sendWithFallback((blocks) => this.writeUpdate(target, ts, text, blocks)); },
        }, child.cardMessageId);
        if (ts) this.host.children.setCardMessageId(child.runId, ts);
      } finally {
        if (ended) this.childCards.delete(child.runId);
      }
    }), "Slack subagent card write failed");
  }
}
