import { unlink } from "node:fs/promises";
import { SocketModeClient } from "@slack/socket-mode";
import { ErrorCode, WebClient, type ConversationsRepliesResponse, type WebAPICallResult } from "@slack/web-api";
import { isIngressDeniedError, KeyedQueue, raceAbort, startTimer } from "@unblocklabs/ooda-sdk";
import type {
  CanonicalEvent, DispatchAcceptedTurnInput, InboundAttachment, InboundImage,
  MediumDeliveryOptions, MediumDeliveryTarget, OodaHostContext, OodaMedium, Principal,
} from "@unblocklabs/ooda-sdk";
import { ChildCardPresenter } from "./cards.js";
import { ambientSlackEvent, decodeSlackEntities, routeSlackEvent, slackSenderWorkspace, slackSessionKey, type SlackInboundEvent } from "./classify.js";
import { normalizeSlackConfig, type SlackConfig } from "./config.js";
import { createSlackDirectory, type SlackDirectory } from "./directory.js";
import { downloadSlackFile, pruneSlackDownloads } from "./files.js";
import { assertSlackAccount, createSignalClient, isDefiniteCreateRejection, parseSlackAddress, postClient, postSlack, SlackDeliveryRejectedError, SlackPostUncertainError, slackBlocks, slackBody, slackError, splitSlackText, withTimeoutSignal, writeSlack, type DeliverySource, type SlackBlocks, type SlackPosting, type SlackReceiptDetails } from "./outbound.js";
import { SlackReply } from "./reply.js";
import { SlackStatus, type WriteAttemptOutcome } from "./status.js";
import { ReplyWriter, type ReplyTargetClaim } from "./writer.js";

const PRESENCE_NUDGE = "[System: Still working — post a brief progress update for the user in Slack if helpful.]";
const LEGACY_SILENT_REPLY_HINT = "[Slack: You were not @mentioned directly. Reply NO_REPLY unless you have something genuinely useful to add.]";
type Addressing = { mentioned: boolean; selfMention?: string; allowSilentReply: boolean };
const STALE_DM_ERRORS = new Set(["channel_not_found", "not_in_channel", "is_archived"]);
const PERMANENT_PARTICIPATION_ERRORS = new Set([
  "missing_scope", "channel_not_found", "thread_not_found", "not_in_channel", "is_archived",
  "invalid_auth", "not_authed", "token_revoked", "account_inactive",
  "method_not_supported_for_channel_type", "channel_type_not_supported",
]);
const TERMINAL_CARD_DRAIN_MS = 500;

function writeToken(cfg: SlackConfig): string {
  return cfg.userTokenReadOnly === false ? cfg.userToken ?? cfg.botToken : cfg.botToken;
}

function enrichmentSignal(cfg: SlackConfig): AbortSignal {
  return cfg.enrichmentTimeoutMs ? AbortSignal.timeout(cfg.enrichmentTimeoutMs) : new AbortController().signal;
}

type UserLookup = ReturnType<SlackDirectory["getUser"]>;
type ThreadReplyMessage = NonNullable<ConversationsRepliesResponse["messages"]>[number] & { username?: string };

function senderName(userId: string, user: Awaited<UserLookup>): string {
  return [user?.displayName, user?.realName, user?.name]
    .find((value) => value?.trim())?.replace(/\s+/g, " ").trim() ?? userId;
}

function messageSenderLabel(
  user: string | undefined,
  info: Awaited<UserLookup>,
  botName?: string,
  botId?: string,
  selfBot?: { userId: string; botId?: string },
): string | undefined {
  const userId = user ?? (botId && selfBot?.botId && botId === selfBot.botId ? selfBot.userId : undefined);
  const name = [info?.displayName, info?.realName, info?.name, botName]
    .find((value) => value?.trim())?.replace(/\s+/g, " ").trim();
  if (name && userId && name !== userId) return `${name} (${userId})`;
  return name ?? userId ?? botId;
}

function threadCacheKey(channelId: string, threadTs: string): string {
  return `${channelId}:${threadTs}`;
}

type SlackDispatch = DispatchAcceptedTurnInput & { cleanUserText: string; principal: Principal };
type SlackTranscripts = OodaHostContext["transcripts"] & {
  eventsSince?(opts: { sessionId: string }): CanonicalEvent[];
};
type SocketEnvelope = {
  ack: () => Promise<void>;
  body?: { is_ext_shared_channel?: boolean };
  event: SlackInboundEvent;
  retry_num?: number;
};
type ResolvedDelivery = { destination: MediumDeliveryTarget; evictDm?: () => void };
/** `edited` changes an existing message; `posted` and `uploaded` add new entries. */
type ReplyWrite = "posted" | "uploaded" | "edited";
type ReplyWriteHooks = {
  beginWrite(target: MediumDeliveryTarget): (outcome: WriteAttemptOutcome) => void;
  confirm(target: MediumDeliveryTarget, write: ReplyWrite, token?: string): void;
};
type ReplySource = { sessionId: string; principal: Principal };

export class SlackAdapter implements OodaMedium {
  readonly id = "slack";
  readonly supportsIdempotentDelivery = true;
  readonly host: OodaHostContext;
  private cfg: SlackConfig;
  private web: WebClient;
  private postWeb: WebClient;
  private userWeb?: WebClient;
  private socket?: SocketModeClient;
  // Started and not stopped, even while a failed reload has left no socket.
  private running = false;
  private downloadsTimer?: NodeJS.Timeout;
  private bot?: { userId: string; botId?: string; teamId?: string };
  private unsubscribeChildren?: () => void;
  private readonly pending = new Set<Promise<void>>();
  private readonly userLookups = new Map<string, { expiresAt: number; lookup: UserLookup }>();
  private readonly postedThreads = new Set<string>();
  private readonly threadParticipationMisses = new Map<string, number>();
  private dmChannels = new Map<string, Promise<string>>();
  private shutdown = new AbortController();
  private terminalCards = new AbortController();
  private readonly enriching = new Map<string, {
    users: number; result?: ReturnType<SlackAdapter["enrich"]>; receipt?: "accepted" | "duplicate";
  }>();
  private readonly lifecycle = new KeyedQueue();
  private readonly ingress = new KeyedQueue();
  private readonly turns = new KeyedQueue();
  private readonly cards: ChildCardPresenter;
  private readonly status: SlackStatus;
  private readonly dmClient = createSignalClient();
  private readonly threadClient = createSignalClient();
  private readonly firstReplies = new Map<string, { messageId: string; status: "unused" | "sending" | "reserved" | "used" }>();
  private readonly replyWrites = new Map<string, ReplyWriteHooks>();
  readonly directory: SlackDirectory = createSlackDirectory(() => ({
    token: this.cfg.userToken ?? this.cfg.botToken, shutdown: this.shutdown.signal,
  }));

  constructor(host: OodaHostContext) {
    this.host = host;
    this.cfg = normalizeSlackConfig(host.pluginConfig, host.stateDir);
    if (this.cfg.progressCards) host.logger.warn("Slack progressCards is deprecated and has no effect; remove it from the config");
    this.web = new WebClient(this.cfg.botToken);
    this.postWeb = postClient(writeToken(this.cfg));
    this.userWeb = this.cfg.userToken ? new WebClient(this.cfg.userToken) : undefined;
    this.status = new SlackStatus(host.logger);
    this.cards = new ChildCardPresenter(host, () => this.posting(), () => this.terminalCards.signal);
  }

  get config(): SlackConfig { return this.cfg; }
  get webClient(): WebClient { return this.cfg.userTokenReadOnly === false ? this.readWebClient : this.web; }
  get readWebClient(): WebClient { return this.userWeb ?? this.web; }

  channelOverrides(channelId: string) {
    const { channels } = this.cfg;
    const rule = Object.hasOwn(channels, channelId) ? channels[channelId] : undefined;
    const defaults = channels["*"];
    const skills: readonly string[] | undefined = rule?.skills ?? defaults?.skills;
    return {
      systemPrompt: rule?.systemPrompt ?? defaults?.systemPrompt,
      skills,
      model: rule?.model ?? defaults?.model,
      runner: rule?.runner ?? defaults?.runner,
      thinkingLevel: rule?.thinkingLevel ?? defaults?.thinkingLevel,
    } as const;
  }

  start(): Promise<void> {
    return this.lifecycle.enqueue(this.id, async () => {
      await this.connect();
      this.running = true;
    });
  }

  stop(): Promise<void> {
    return this.lifecycle.enqueue(this.id, () => {
      this.running = false;
      return this.disconnect();
    });
  }

  private async connect(keepCardsOnFailure = false): Promise<void> {
    if (this.socket) return;
    if (!this.cfg.appToken || !this.cfg.botToken) throw new Error("Slack appToken and botToken are required");
    const auth = await this.web.auth.test();
    if (!auth.ok || !auth.user_id) throw new Error("Slack auth.test did not return the bot user ID");
    const socket = new SocketModeClient({ appToken: this.cfg.appToken });
    if (this.shutdown.signal.aborted) {
      this.shutdown = new AbortController();
      this.terminalCards = new AbortController();
    }
    this.bot = { userId: auth.user_id, botId: auth.bot_id, teamId: auth.team_id };
    this.socket = socket;
    socket.on("message", this.onSocketEvent);
    socket.on("app_mention", this.onSocketEvent);
    this.unsubscribeChildren ??= this.host.children.onEvent((event) => this.cards.onEvent(event));
    try {
      this.recoverIngress(this.cfg);
      await socket.start();
      this.cards.resume();
      void this.sweepDownloads();
    } catch (error) {
      await this.disconnect(undefined, keepCardsOnFailure).catch(() => {});
      throw error;
    }
  }

  private async sweepDownloads(): Promise<void> {
    const { signal } = this.shutdown;
    await this.track(pruneSlackDownloads(this.cfg, signal).then(({ deleted, failed }) => {
      if (failed) this.host.logger.warn("Could not remove Slack downloads", { failed });
      if (deleted) this.host.logger.info("Pruned Slack downloads", { deleted });
    }), "Slack download pruning failed");
    if (!signal.aborted) {
      this.downloadsTimer = setTimeout(() => void this.sweepDownloads(), 3_600_000).unref();
    }
  }

  private recoverIngress(cfg: SlackConfig): void {
    const pending = this.host.listPendingIngress?.("slack", { accountId: cfg.accountId }) ?? [];
    for (const { sessionId, eventId, sessionKey, prompt, principal, recoveryMeta } of pending.toSorted((a, b) => a.seq - b.seq)) {
      const { cleanUserText, firstReplyOnly, allowSilentReply } = recoveryMeta ?? {};
      void this.track(this.turns.enqueue(sessionId, () => this.runReply({
        sessionId, ingressEventId: eventId, sessionKey, prompt, principal,
        cleanUserText: typeof cleanUserText === "string" ? cleanUserText
          : this.host.transcripts.readActiveBranch(sessionId)?.events.find((event) => event.eventId === eventId)?.visibility.display ?? "",
      }, firstReplyOnly === true, allowSilentReply === true)), "Slack pending ingress recovery failed");
    }
  }

  private async disconnect(abortReason = "Slack adapter stopped while opening a DM", keepCards = false): Promise<void> {
    const socket = this.socket;
    this.socket = undefined;
    this.bot = undefined;
    socket?.off("message", this.onSocketEvent);
    socket?.off("app_mention", this.onSocketEvent);
    const reason = new Error(abortReason);
    this.shutdown.abort(reason);
    clearTimeout(this.downloadsTimer);
    const terminal = this.cards.prepareToStop(keepCards);
    if (terminal) {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const deadline = new Promise<void>((resolve) => { timer = setTimeout(resolve, TERMINAL_CARD_DRAIN_MS); });
      await Promise.race([terminal, deadline]);
      clearTimeout(timer);
    }
    this.terminalCards.abort(reason);
    this.dmChannels = new Map();
    try {
      await socket?.disconnect();
    } finally {
      while (this.pending.size) await Promise.all(this.pending);
      this.userLookups.clear();
      this.postedThreads.clear();
      this.threadParticipationMisses.clear();
      // Keep receiving lifecycle evidence through reauthentication.
      if (!keepCards) {
        this.unsubscribeChildren?.();
        this.unsubscribeChildren = undefined;
      }
      await this.cards.stop(keepCards);
    }
  }

  onConfigReload(raw: Record<string, unknown>): Promise<void> {
    return this.lifecycle.enqueue(this.id, async () => {
      const next = normalizeSlackConfig(raw, this.host.stateDir);
      const previous = this.cfg;
      const credentialsChanged = next.appToken !== previous.appToken || next.botToken !== previous.botToken
        || next.accountId !== previous.accountId;
      if (credentialsChanged && (!next.appToken || !next.botToken)) throw new Error("Slack appToken and botToken are required");
      // A missing socket while running means a prior reload and its rollback both failed; retry now.
      const hadSocket = Boolean(this.socket);
      const reconnect = this.running && (credentialsChanged || !hadSocket);
      if (previous.subagentCards && !next.subagentCards) this.cards.onConfigReload(false);
      if (reconnect) {
        const reason = credentialsChanged
          ? "Slack delivery credentials changed while opening a DM"
          : "Slack connection is recovering during config reload";
        await this.disconnect(reason, true);
      }
      const previousWeb = this.web;
      const previousPostWeb = this.postWeb;
      const previousUserWeb = this.userWeb;
      if (next.botToken !== previous.botToken) {
        this.web = new WebClient(next.botToken);
        this.status.reset();
      }
      if (writeToken(next) !== writeToken(previous)) this.postWeb = postClient(writeToken(next));
      if (next.userToken !== previous.userToken) this.userWeb = next.userToken ? new WebClient(next.userToken) : undefined;
      this.cfg = next;
      if (next.subagentCards && (!previous.subagentCards || next.subagentCardUpdateIntervalMs !== previous.subagentCardUpdateIntervalMs)) {
        this.cards.onConfigReload(true);
      }
      if (this.postWeb !== previousPostWeb || next.accountId !== previous.accountId) this.dmChannels = new Map();
      if (credentialsChanged || this.postWeb !== previousPostWeb) this.postedThreads.clear();
      if (credentialsChanged || this.userWeb !== previousUserWeb || next.userLookupCacheMs !== previous.userLookupCacheMs) {
        this.userLookups.clear();
      }
      if (credentialsChanged || this.userWeb !== previousUserWeb
        || next.threadParticipationCacheMs !== previous.threadParticipationCacheMs) {
        this.threadParticipationMisses.clear();
      }
      this.trimUserLookups(next.nameCacheMax);
      this.trimThreadCaches(next.threadParticipationCacheMax);
      if (!reconnect) return;
      try {
        await this.connect(true);
      } catch (error) {
        if (!hadSocket && !credentialsChanged) throw error;
        this.cfg = previous;
        this.web = previousWeb;
        this.postWeb = previousPostWeb;
        this.userWeb = previousUserWeb;
        this.dmChannels = new Map();
        this.userLookups.clear();
        this.postedThreads.clear();
        this.threadParticipationMisses.clear();
        await this.connect(true).catch(() => this.host.logger.error("Slack connection could not be restored after config reload"));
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

  private readonly onSocketEvent = (envelope: SocketEnvelope): void => {
    void this.track(this.receive(envelope), "Slack ingress handling failed; uncommitted events were not acknowledged");
  };

  private hasLegacyIngress(sessionKey: string, eventKey: string, accountId: string): boolean {
    const transcripts: SlackTranscripts = this.host.transcripts;
    const sessionId = transcripts.getSessionByKey(sessionKey)?.sessionId;
    if (!sessionId) return false;
    const events = transcripts.eventsSince?.({ sessionId }) ?? transcripts.readActiveBranch(sessionId)?.events;
    return events?.some(({ kind, idempotencyKey, payload }) => {
      if (kind !== "user" || idempotencyKey !== eventKey) return false;
      // The Slack session key is intentionally account-agnostic. Check the event's owner, not the session's.
      const { principal } = payload;
      return typeof principal === "object" && principal !== null && "accountId" in principal && principal.accountId === accountId;
    }) ?? false;
  }

  private async receive({ ack, body, event, retry_num }: SocketEnvelope): Promise<void> {
    const cfg = this.cfg;
    const bot = this.bot;
    const inbound = bot && routeSlackEvent(event, cfg, bot.userId, bot.botId);
    if (!inbound) {
      await ack();
      if (bot) this.observeAmbient(cfg, bot, event, body);
      return;
    }
    const {
      sessionKey, firstReplyOnly, allowSilentReply, allowBots, requiresParticipatingThread,
      initialHistoryLimit: historyLimit, prompt: cleanUserText,
    } = inbound;
    const eventKey = `slack:${encodeURIComponent(cfg.accountId)}:${event.channel}:${event.ts}`;
    // commitIngress is insert-on-miss, not a probe. Only read the old key for retries
    // (or envelopes with no retry metadata); always write the account-scoped key.
    if (retry_num !== 0 && this.hasLegacyIngress(sessionKey, `slack:${event.channel}:${event.ts}`, cfg.accountId)) {
      await ack();
      return;
    }
    const shared = this.enriching.get(eventKey) ?? { users: 0 };
    this.enriching.set(eventKey, shared);
    shared.users++;
    const enrich = () => shared.result ??= this.enrich(cfg, event, allowBots);
    // Observe an eagerly started rejection until the serialized commit can await it.
    if (!requiresParticipatingThread) void enrich().catch(() => {});
    await this.ingress.enqueue(sessionKey, async () => {
      // A tagged root may still be enriching ahead of this reply on the same key.
      const session = (requiresParticipatingThread || historyLimit > 0) && this.host.transcripts.getSessionByKey(sessionKey);
      let prefetchedReplies: ThreadReplyMessage[] | undefined;
      if (requiresParticipatingThread && !session) {
        const participation = await this.checkThreadParticipation(cfg, bot, event, historyLimit);
        if (!participation.participating) {
          await ack();
          this.observeAmbient(cfg, bot, event, body);
          return;
        }
        prefetchedReplies = participation.messages;
      }
      const [enriched, history] = await Promise.all([
        enrich(),
        !session && historyLimit > 0 ? this.threadHistory(cfg, event, historyLimit, prefetchedReplies) : undefined,
      ]);
      if (!enriched) {
        await ack();
        return;
      }
      const { user, userName, images, attachments, notes } = enriched;
      const externallyShared = body?.is_ext_shared_channel;
      const workspaceId = slackSenderWorkspace(event, externallyShared, bot?.teamId, user?.teamId);
      const principal = {
        ...inbound.principal, userName,
        isBot: inbound.principal.isBot || user?.isBot === true,
        isGuest: user?.teamId && user.teamId !== workspaceId ? undefined : user?.isGuest,
        workspaceId,
        senderVerified: externallyShared !== true || workspaceId !== undefined,
      };
      const text = [cleanUserText, ...notes].filter(Boolean).join("\n");
      const labeled = userName ? `From: ${userName} (${principal.userId})\n${text}` : text;
      const hostHandlesAddressing = (this.host.sdkMinorVersion ?? 0) >= 13;
      const prompt = [history, labeled, !hostHandlesAddressing && allowSilentReply ? LEGACY_SILENT_REPLY_HINT : undefined].filter(Boolean).join("\n\n");
      const addressing: Addressing = { mentioned: inbound.mentioned, selfMention: `<@${bot.userId}>`, allowSilentReply };
      const occurredAt = Number(event.ts) * 1000;
      let receipt: ReturnType<OodaHostContext["commitIngress"]>;
      try {
        receipt = this.host.commitIngress({
          eventKey, sessionKey, prompt, displayText: cleanUserText,
          images, attachments, principal, occurredAt: Number.isFinite(occurredAt) ? Math.floor(occurredAt) : undefined,
          addressing,
          recoveryMeta: {
            cleanUserText, firstReplyOnly, allowSilentReply, accountId: cfg.accountId, threadId: principal.threadId,
            channelId: principal.channelId, messageId: principal.messageId,
          },
        } as Parameters<OodaHostContext["commitIngress"]>[0] & { addressing: Addressing });
      } catch (err) {
        if (!isIngressDeniedError(err)) throw err;
        // A permission denial is terminal: Slack retries would be denied again.
        this.host.logger.debug("Slack ingress denied at commit", { channelId: principal.channelId, userId: principal.userId });
        await ack();
        return;
      }
      if (receipt.accepted) shared.receipt = "accepted";
      else shared.receipt ??= "duplicate";
      // An ACK transport failure cannot undo a committed turn: retries will now see a duplicate.
      try {
        await ack();
      } catch {
        this.host.logger.warn("Slack ACK failed after ingress was committed");
      }
      if (!receipt.accepted) return;
      const { sessionId } = receipt;
      const added = cfg.ackReaction ? this.react("add", event, cfg.ackReaction) : undefined;
      // Only event-bound dispatch can claim and settle a committed ingress row.
      const work = this.turns.enqueue(sessionId, () => this.runReply({
        sessionId, ingressEventId: receipt.eventId, sessionKey, prompt, cleanUserText, principal, images,
      }, firstReplyOnly, allowSilentReply));
      void this.track(work.finally(async () => {
        if (cfg.ackReaction && await added) await this.react("remove", event, cfg.ackReaction);
      }), "Slack turn handling failed");
    }).finally(async () => {
      if (--shared.users !== 0) return;
      this.enriching.delete(eventKey);
      // Concurrent duplicate envelopes may share the files of an accepted event.
      // Otherwise (duplicate, denied or failed after enrichment) nothing claimed the downloads.
      if (shared.receipt === "accepted") return;
      const enriched = await shared.result?.catch(() => undefined);
      await Promise.all((enriched?.attachments ?? []).map(async ({ localPath }) => {
        try {
          await unlink(localPath);
        } catch (error) {
          if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) {
            this.host.logger.warn("Slack unclaimed attachment could not be removed");
          }
        }
      }));
    });
  }

  // Fire-and-forget after ACK: a Signal Bus failure is logged and never reaches Socket Mode.
  private observeAmbient(cfg: SlackConfig, bot: NonNullable<SlackAdapter["bot"]>, event: SlackInboundEvent, body: SocketEnvelope["body"]): void {
    const signals = this.host.signals;
    const ambient = signals && ambientSlackEvent(event, cfg, bot.userId, bot.botId);
    if (!ambient) return;
    void this.track((async () => {
      const user = event.user?.trim() ? await this.lookupUser(cfg, ambient.userId) : null;
      if (user?.isBot && !ambient.allowBots) return;
      const shared = body?.is_ext_shared_channel;
      if (shared === true && slackSenderWorkspace(event, shared, bot.teamId, user?.teamId) === undefined) return;
      const { channel: channelId, ts, thread_ts: threadTs } = event;
      const thread = threadTs ? { threadId: threadTs } : {};
      const occurredAt = Number(ts) * 1000;
      await signals.emit({
        source: "ooda-slack",
        kind: "message.ambient",
        key: `slack:${channelId}`,
        dedupeKey: `slack:${encodeURIComponent(cfg.accountId)}:${channelId}:${ts}`,
        actor: ambient.userId,
        ...(Number.isFinite(occurredAt) && { ts: Math.floor(occurredAt) }),
        audience: { scope: "channel", medium: "slack", accountId: cfg.accountId, channelId, ...thread },
        pointer: { medium: "slack", channelId, ...thread, messageId: ts },
        payload: {
          channelId, ...(threadTs && { threadTs }), ts, userId: ambient.userId, chatType: ambient.chatType,
          hasFiles: Boolean(event.files?.length), ...(cfg.observeAmbient.storeText && { text: decodeSlackEntities(event.text ?? "") }),
        },
        summary: "Ambient Slack message",
        selfCaused: false,
      });
    })(), "Slack ambient signal could not be emitted");
  }

  private async enrich(cfg: SlackConfig, event: SlackInboundEvent, allowBots: boolean) {
    const userId = event.user?.trim();
    const user = userId ? await this.lookupUser(cfg, userId) : null;
    if (user?.isBot && !allowBots) return null;
    const userName = cfg.labelSenders && userId ? senderName(userId, user) : undefined;
    const signal = enrichmentSignal(cfg);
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
    return { user, userName, images: images.length ? images : undefined, attachments: attachments.length ? attachments : undefined, notes };
  }

  private isBotReplyMessage(message: ThreadReplyMessage, bot: { userId: string; botId?: string }): boolean {
    if (message.user?.trim() === bot.userId) return true;
    if (bot.botId && (message.bot_id?.trim() === bot.botId || message.bot_profile?.id?.trim() === bot.botId)) return true;
    return message.reply_users?.includes(bot.userId) === true;
  }

  private async checkThreadParticipation(
    cfg: SlackConfig,
    bot: { userId: string; botId?: string },
    event: SlackInboundEvent,
    historyLimit: number,
  ): Promise<{ participating: boolean; messages?: ThreadReplyMessage[] }> {
    const threadTs = event.thread_ts;
    if (!threadTs) return { participating: false };
    if (event.parent_user_id?.trim() === bot.userId) return { participating: true };
    const key = threadCacheKey(event.channel, threadTs);
    if (this.postedThreads.has(key)) return { participating: true };
    if (this.cfg.threadParticipationCacheMs) {
      const expiresAt = this.threadParticipationMisses.get(key);
      if (expiresAt !== undefined) {
        if (expiresAt > Date.now()) return { participating: false };
        this.threadParticipationMisses.delete(key);
      }
    }
    const signal = withTimeoutSignal(cfg.enrichmentTimeoutMs, this.shutdown.signal);
    const readToken = cfg.userToken ?? cfg.botToken;
    const scanLimit = cfg.threadParticipationScanLimit || 1000;
    const fetchLimit = Math.max(scanLimit, historyLimit + 2);
    let response: ConversationsRepliesResponse;
    try {
      response = await this.threadClient.run(readToken, signal, (client) =>
        raceAbort(client.conversations.replies({
          channel: event.channel, ts: threadTs, limit: fetchLimit,
        }), signal, () => signal.reason));
      if (!response.ok) {
        throw Object.assign(new Error(response.error ?? "Slack conversations.replies failed"), {
          code: ErrorCode.PlatformError, data: { error: response.error },
        });
      }
    } catch (error) {
      const code = slackError(error);
      if (!this.shutdown.signal.aborted && code && PERMANENT_PARTICIPATION_ERRORS.has(code)) {
        this.host.logger.warn("Slack thread participation lookup failed", {
          channel: event.channel, threadTs, slackError: code,
        });
        this.rememberThreadMiss(key, this.cfg.threadParticipationCacheMs, cfg.accountId);
        return { participating: false };
      }
      throw error;
    }
    const messages = (response.messages ?? []) as ThreadReplyMessage[];
    if (messages.some((message) => this.isBotReplyMessage(message, bot))) {
      this.rememberPostedThread(event.channel, threadTs, cfg.accountId);
      return { participating: true, messages };
    }
    this.rememberThreadMiss(key, this.cfg.threadParticipationCacheMs, cfg.accountId);
    return { participating: false };
  }

  private rememberPostedThread(channelId: string, threadTs: string | undefined, accountId?: string): void {
    if (!threadTs || (accountId && accountId !== this.cfg.accountId)) return;
    const key = threadCacheKey(channelId, threadTs);
    this.threadParticipationMisses.delete(key);
    this.postedThreads.delete(key);
    this.postedThreads.add(key);
    this.trimSet(this.postedThreads, this.cfg.threadParticipationCacheMax);
  }

  private invalidateThreadMiss(channelId: string, threadTs: string | undefined, accountId?: string): void {
    if (!threadTs || (accountId && accountId !== this.cfg.accountId)) return;
    this.threadParticipationMisses.delete(threadCacheKey(channelId, threadTs));
  }

  private rememberThreadMiss(key: string, ttl: number, accountId: string): void {
    if (!ttl || accountId !== this.cfg.accountId || this.postedThreads.has(key)) return;
    const now = Date.now();
    for (const [candidate, expiresAt] of this.threadParticipationMisses) {
      if (expiresAt <= now) this.threadParticipationMisses.delete(candidate);
    }
    this.threadParticipationMisses.delete(key);
    this.threadParticipationMisses.set(key, now + ttl);
    this.trimMap(this.threadParticipationMisses, this.cfg.threadParticipationCacheMax);
  }

  private trimThreadCaches(max: number): void {
    this.trimSet(this.postedThreads, max);
    this.trimMap(this.threadParticipationMisses, max);
  }

  private async threadHistory(
    cfg: SlackConfig,
    event: SlackInboundEvent,
    limit: number,
    prefetchedReplies?: ThreadReplyMessage[],
  ): Promise<string | undefined> {
    if (!event.thread_ts) return;
    const signal = enrichmentSignal(cfg);
    let rawMessages = prefetchedReplies;
    if (!rawMessages) {
      const response = await raceAbort(this.readWebClient.conversations.replies({
        channel: event.channel, ts: event.thread_ts, limit: limit + 2,
      }), signal).catch(() => undefined);
      if (!response?.ok) return;
      rawMessages = (response.messages ?? []) as ThreadReplyMessage[];
    }
    const before = Number(event.ts);
    const messages = rawMessages.flatMap(({ ts, text, user, bot_id, bot_profile, username }) => {
      const time = Number(ts);
      const body = text ? decodeSlackEntities(text).trim() : "";
      const senderUser = user?.trim() || undefined;
      const botName = bot_profile?.name?.trim() || username?.trim() || undefined;
      const botId = bot_id?.trim() || bot_profile?.id?.trim() || undefined;
      return time < before && body ? [{ time, body, user: senderUser, botName, botId }] : [];
    }).sort((a, b) => a.time - b.time).slice(-limit);
    if (!messages.length) return;
    const lines = await Promise.all(messages.map(async ({ body, user, botName, botId }) => {
      if (!cfg.labelSenders) return body;
      const info = user && !signal.aborted
        ? await raceAbort(this.lookupUser(cfg, user), signal).catch(() => null)
        : null;
      const label = messageSenderLabel(user, info, botName, botId, this.bot);
      return label ? `${label}: ${body}` : body;
    }));
    const history = lines.join("\n").replace(/<(\/?slack_thread_history)>/g, "&lt;$1&gt;");
    return `<slack_thread_history>\n${history}\n</slack_thread_history>`;
  }

  private lookupUser(cfg: SlackConfig, userId: string): UserLookup {
    const { userLookupCacheMs: ttl, nameCacheMax } = this.cfg;
    const cached = this.userLookups.get(userId);
    if (ttl && cached && cached.expiresAt > Date.now()) return cached.lookup;
    const lookup = this.directory.getUser(userId, { signal: enrichmentSignal(cfg) }).then((user) => {
      if (!user) throw new Error("no matching user");
      return user;
    }).catch((error: unknown) => {
      console.warn("Slack users.info lookup failed", userId, error instanceof Error ? error.message : String(error));
      return null;
    });
    if (ttl) {
      // Coalesce in-flight lookups and cache misses to avoid hammering Slack during failures.
      const entry = { expiresAt: Infinity, lookup };
      this.userLookups.delete(userId);
      this.userLookups.set(userId, entry);
      this.trimUserLookups(nameCacheMax);
      void lookup.then(() => { entry.expiresAt = Date.now() + ttl; });
    }
    return lookup;
  }

  private trimUserLookups(max: number): void {
    this.trimMap(this.userLookups, max);
  }

  private trimMap<K, V>(map: Map<K, V>, max: number): void {
    if (!max) return;
    for (const key of map.keys()) {
      if (map.size <= max) break;
      map.delete(key);
    }
  }

  private trimSet<T>(set: Set<T>, max: number): void {
    if (!max) return;
    for (const value of set) {
      if (set.size <= max) break;
      set.delete(value);
    }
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

  private claimReplyTarget(target: MediumDeliveryTarget, source: ReplySource, explicitThread?: string): ReplyTargetClaim {
    const { principal, sessionId } = source;
    const first = this.firstReplies.get(sessionId);
    if (explicitThread || !first || first.messageId !== principal.messageId || !target.threadId
      || target.channelId !== principal.channelId || target.threadId !== principal.threadId) return { target };
    if (first.status !== "unused") return { target: { ...target, threadId: undefined } };
    first.status = "sending";
    return {
      target,
      settle: (outcome) => {
        if (first.status === "sending") {
          first.status = outcome === "confirmed" ? "used" : outcome === "rejected" ? "unused" : "reserved";
        }
      },
    };
  }

  async withReplyTarget<T>(target: MediumDeliveryTarget, source: ReplySource, explicitThread: string | undefined,
    send: (target: MediumDeliveryTarget, confirm?: () => void) => Promise<T>): Promise<T> {
    const claim = this.claimReplyTarget(target, source, explicitThread);
    try {
      const result = await send(claim.target, () => claim.settle?.("confirmed"));
      claim.settle?.("confirmed");
      return result;
    } catch (error) {
      claim.settle?.(isDefiniteCreateRejection(error) ? "rejected" : "uncertain");
      throw error;
    }
  }

  private async runReply(request: SlackDispatch, firstReplyOnly: boolean, allowSilentReply: boolean): Promise<void> {
    const { principal, sessionId } = request;
    if (!principal.channelId) throw new Error("Slack turn missing channel ID");
    const origin = { channelId: principal.channelId, threadId: principal.threadId, accountId: principal.accountId };
    const clients = this.posting();
    const { cfg } = clients;
    const writer = new ReplyWriter(this.host, { ...clients, target: origin }, sessionId,
      (target) => this.claimReplyTarget(target, request),
      (target) => confirmWrite(target, "posted", clients.postWeb.token),
      (target) => inOriginThread(target) ? status.beginWrite() : () => {});
    const reply = new SlackReply(writer, { teamId: principal.workspaceId, userId: principal.userId }, request.lane);
    const botToken = this.web.token;
    const status = this.status.turn({
      token: botToken, cfg, signal: clients.signal, channelId: origin.channelId, threadId: origin.threadId, allowSilentReply,
    });
    const releaseParent = this.cards.beginParent(sessionId);
    let acceptingEvents = true;
    let started = false;
    let cancelPresence: (() => void) | undefined;
    const armPresence = () => {
      cancelPresence?.();
      if (!cfg.turnPresenceSec || !acceptingEvents) return;
      cancelPresence = startTimer(cfg.turnPresenceSec * 1000, () => {
        cancelPresence = undefined;
        if (started && this.host.isSessionRunning(sessionId)) {
          void this.host.steerSession(sessionId, PRESENCE_NUDGE).catch(() => this.host.logger.warn("Slack presence nudge failed"));
        }
      });
    };
    const inOriginThread = (target: MediumDeliveryTarget) => target.accountId === cfg.accountId
      && target.channelId === origin.channelId && (target.threadId ?? null) === (origin.threadId ?? null);
    const confirmWrite = (target: MediumDeliveryTarget, write: ReplyWrite, token?: string) => {
      releaseParent();
      armPresence();
      // An edit leaves the status up. Only a message posted by the bot itself is documented to clear it.
      if (write !== "edited" && inOriginThread(target)) {
        status.markVisible(write === "posted" && token === botToken);
      }
    };
    this.replyWrites.set(sessionId, {
      beginWrite: (target) => inOriginThread(target) ? status.beginWrite() : () => {},
      confirm: (target, write, token) => {
        if (inOriginThread(target)) confirmWrite(target, write, token);
      },
    });
    if (firstReplyOnly && principal.messageId) this.firstReplies.set(sessionId, { messageId: principal.messageId, status: "unused" });
    const stopPresence = () => {
      acceptingEvents = false;
      cancelPresence?.();
      status.freeze();
    };
    armPresence();
    try {
      status.start();
      let result;
      try {
        const { model, runner, thinkingLevel } = this.channelOverrides(principal.channelId);
        result = await this.host.dispatchTurn({
          ...request,
          ...(model && { model }),
          ...(runner && { runner }),
          ...(thinkingLevel && { thinkingLevel }),
          onEvent: (event) => {
          if (!acceptingEvents) return;
          if (!started) {
            started = true;
            if (!cancelPresence) armPresence();
          }
          status.onEvent(event);
          reply.onEvent(event);
        } });
      } catch (error) {
        stopPresence();
        if (isIngressDeniedError(error)) {
          // A denied turn is not a failure: close the reply silently without notifying the denied user.
          await reply.finish("", true).catch((finishError: unknown) =>
            this.host.logger.warn("Slack failure reply could not be delivered", { slackError: slackError(finishError) }));
          return;
        }
        await reply.finish("Could not complete this turn.").catch((error: unknown) =>
          this.host.logger.warn("Slack failure reply could not be delivered", { slackError: slackError(error) }));
        throw error;
      }
      stopPresence();
      writer.setRunId(result.runId);
      await reply.finish(result.text || (result.aborted ? "Turn cancelled." : ""), result.noReply);
    } finally {
      stopPresence();
      releaseParent();
      this.replyWrites.delete(sessionId);
      this.firstReplies.delete(sessionId);
      await status.clear();
    }
  }

  private posting(): SlackPosting {
    const accountId = this.cfg.accountId;
    return {
      postWeb: this.postWeb,
      cfg: this.cfg,
      signal: this.shutdown.signal,
      onPosted: (channelId, threadTs) => this.rememberPostedThread(channelId, threadTs, accountId),
    };
  }

  async write<T extends WebAPICallResult>(
    source: DeliverySource, target: MediumDeliveryTarget, action: "update" | "delete" | "upload",
    call: () => Promise<T>, messageId?: string, details?: SlackReceiptDetails,
  ): Promise<T> {
    assertSlackAccount(target, this.cfg.accountId);
    const address = { ...target, accountId: this.cfg.accountId };
    let result: T;
    const endWrite = action === "upload" ? this.replyWrites.get(source.sessionId)?.beginWrite(address) : undefined;
    try {
      result = await writeSlack(this.host, source, address, action, call, messageId, undefined, details);
    } catch (error) {
      const rejected = isDefiniteCreateRejection(error);
      endWrite?.(rejected ? "noop" : "uncertain");
      if (action === "upload" && address.threadId && !rejected) {
        this.invalidateThreadMiss(address.channelId, address.threadId, address.accountId);
      }
      throw error;
    }
    endWrite?.("sent");
    if (action === "upload" && address.threadId) {
      this.rememberPostedThread(address.channelId, address.threadId, address.accountId);
    }
    if (action !== "delete") this.replyWrites.get(source.sessionId)?.confirm(address, action === "upload" ? "uploaded" : "edited");
    return result;
  }

  update(target: MediumDeliveryTarget, ts: string, text: string, blocks: SlackBlocks | undefined, source: DeliverySource) {
    const { formatMrkdwn } = this.cfg;
    return this.write(source, target, "update", () =>
      this.webClient.chat.update({ channel: target.channelId, ts, ...slackBody(text, blocks, formatMrkdwn) }), ts);
  }

  async send(target: MediumDeliveryTarget, text: string, blocks: SlackBlocks | undefined, source: DeliverySource, onSent?: () => void) {
    const posting = this.posting();
    return this.sendChunks(posting, await this.resolveDelivery(target, posting), text, blocks, source, onSent);
  }

  private async sendChunks(posting: SlackPosting, { destination, evictDm }: ResolvedDelivery, text: string,
    blocks?: SlackBlocks, source?: DeliverySource, onSent?: () => void) {
    const target = { ...destination, accountId: posting.cfg.accountId };
    // Text sent with blocks is Slack mrkdwn, including overflow chunks that carry no blocks themselves.
    const chunkPosting = blocks ? { ...posting, cfg: { ...posting.cfg, formatMrkdwn: false } } : posting;
    const chunks = splitSlackText(text || (blocks?.length ? "Slack message" : ""));
    const posts = [];
    for (const [index, chunk] of chunks.entries()) {
      const chunkSource = source?.operationId ? { ...source, operationId: `${source.operationId}:${index}` } : source;
      if (chunkSource?.operationId) {
        const previous = this.intent(chunkSource.operationId, chunkSource);
        if (previous && previous.status !== "failed") {
          if (previous.status !== "committed" && previous.status !== "delivered") {
            throw new SlackPostUncertainError(new Error(`Chunk ${index} is ${previous.status}`));
          }
          posts.push({ ok: true, ts: previous.externalId });
          continue;
        }
      }
      const endWrite = source ? this.replyWrites.get(source.sessionId)?.beginWrite(target) : undefined;
      try {
        posts.push(await postSlack(this.host, chunkPosting, target, chunk, index === 0 ? blocks : undefined, chunkSource));
      } catch (error) {
        const rejected = isDefiniteCreateRejection(error);
        endWrite?.(rejected ? "noop" : "uncertain");
        if (target.threadId && !rejected) {
          this.invalidateThreadMiss(target.channelId, target.threadId, target.accountId);
        }
        if (evictDm && STALE_DM_ERRORS.has(slackError(error) ?? "")) evictDm();
        if (index === 0 && source?.operationId && rejected) throw new SlackDeliveryRejectedError(error);
        throw error;
      }
      endWrite?.("sent");
      if (index === 0) onSent?.();
      if (source) this.replyWrites.get(source.sessionId)?.confirm(target, "posted", posting.postWeb.token);
    }
    return posts;
  }

  private async openDm(userId: string, { postWeb, cfg, signal: shutdown }: SlackPosting): Promise<string> {
    const signal = withTimeoutSignal(cfg.dmOpenTimeoutMs, shutdown);
    // conversations.open has no per-call signal; the signal client cancels the HTTP request as well as the wait.
    const result = await this.dmClient.run(postWeb.token, signal, (client) =>
      raceAbort(client.conversations.open({ users: userId }), signal, () => signal.reason));
    signal.throwIfAborted();
    const channelId = result?.channel?.id?.trim();
    if (!result?.ok || !channelId) throw new Error(`Slack returned no DM channel ID for ${userId}`);
    return channelId;
  }

  private async resolveDelivery(target: MediumDeliveryTarget, posting: SlackPosting): Promise<ResolvedDelivery> {
    assertSlackAccount(target, posting.cfg.accountId);
    const address = parseSlackAddress(target.channelId);
    if ("channelId" in address) return { destination: { ...target, channelId: address.channelId } };
    const { userId } = address;
    const cache = this.dmChannels;
    const shutdown = posting.signal;
    shutdown.throwIfAborted();
    let pending = cache.get(userId);
    if (!pending) {
      pending = this.openDm(userId, posting).catch((error: unknown) => {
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

  private intent(operationId: string, scope?: { sessionId?: string; runId?: string }) {
    // Older transcript readers ignore the optional operationId filter; include session/run when known.
    const query = {
      operationId,
      ...(scope?.sessionId && { sessionId: scope.sessionId }),
      ...(scope?.runId && { runId: scope.runId }),
      limit: 0,
    };
    return this.host.transcripts.listOutboundIntents(query).find(row => row.intentId === operationId);
  }

  async deliver(target: MediumDeliveryTarget, text: string, opts?: MediumDeliveryOptions): Promise<{ messageId?: string }> {
    const posting = this.posting();
    const resolved = await this.resolveDelivery(target, posting);
    const { channelId, threadId } = resolved.destination;
    const chatType = channelId.startsWith("D") ? "direct" : "channel";
    const key = slackSessionKey(chatType, channelId, threadId);
    // A cron/CLI delivery may have no Slack session. Its enclosing intent still owns a durable session.
    const operationId = opts?.operationId;
    const sessionId = (operationId && this.intent(operationId, { runId: opts?.runId })?.sessionId) || this.host.transcripts.getSessionByKey(key)?.sessionId;
    if (operationId && !sessionId) throw new SlackDeliveryRejectedError(new Error("Missing Slack delivery session"));
    const source = sessionId ? { sessionId, runId: opts?.runId, operationId } : undefined;
    const native = opts?.native;
    let blocks: unknown;
    if (Array.isArray(native)) blocks = native;
    else if (native && typeof native === "object" && "blocks" in native) blocks = native.blocks;
    const [post] = await this.sendChunks(posting, resolved, text, blocks === undefined ? undefined : slackBlocks(blocks), source);
    return { messageId: post?.ts };
  }
}
