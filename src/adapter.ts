import { unlink } from "node:fs/promises";
import { SocketModeClient } from "@slack/socket-mode";
import { ErrorCode, WebClient, type ConversationsRepliesResponse, type WebAPICallResult } from "@slack/web-api";
import { isIngressDeniedError, KeyedQueue, raceAbort, startTimer, turnReplyOperationId } from "@unblocklabs/ooda-sdk";
import type {
  CanonicalEvent, DispatchAcceptedTurnInput, InboundAttachment, InboundImage,
  MediumDeliveryOptions, MediumDeliveryTarget, OodaHostContext, OodaMedium, Principal, RunnerTurnResult,
} from "@unblocklabs/ooda-sdk";
import { ChildCardPresenter } from "./cards.js";
import { ambientSlackEvent, decodeSlackEntities, routeSlackEvent, slackSenderWorkspace, slackSessionKey, type SlackInboundEvent } from "./classify.js";
import { normalizeSlackConfig, type SlackConfig } from "./config.js";
import { createSlackDirectory, type SlackDirectory } from "./directory.js";
import { downloadSlackFile, pruneSlackDownloads } from "./files.js";
import { assertSlackAccount, createSignalClient, DRAFT_UNEDITABLE, isDefiniteCreateRejection, isDefiniteRetriedRejection, isGoneMessage, isUneditableMessage, MAX_TEXT, parseSlackAddress, postClient, postSlack, readReplyChunks, recordSlackReceipt, replyChunkId, replyEditBody, SlackDeliveryRejectedError, SlackDraftUneditableError, SlackPostUncertainError, slackBlocks, slackBody, slackError, splitReply, splitSlackText, withSlackRateLimit, withTimeoutSignal, writeSlack, type DeliverySource, type ReplyChunkState, type SlackBlocks, type SlackPosting, type SlackReceiptDetails } from "./outbound.js";
import { SlackReply, type ReplyOutcome } from "./reply.js";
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

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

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

function nativeBlocks(native: unknown): SlackBlocks | undefined {
  const blocks = native && typeof native === "object" && "blocks" in native ? native.blocks : Array.isArray(native) ? native : undefined;
  return blocks === undefined ? undefined : slackBlocks(blocks);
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

/** The client reconnects through its own start() and drops the rejection, so only an override sees it give up. */
class ReconnectingSocket extends SocketModeClient {
  constructor(appToken: string, private readonly onStartFailed: () => void) {
    super({ appToken });
  }

  override async start(): ReturnType<SocketModeClient["start"]> {
    try {
      return await super.start();
    } catch (error) {
      this.onStartFailed();
      throw error;
    }
  }
}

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
  private connection: "ready" | "connecting" | "degraded" = "connecting";
  private pendingReplyCount = 0;
  /** Cancels the starts and reload reconnects requested before the latest stop. */
  private starts = new AbortController();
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
  private readonly authClient = createSignalClient();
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

  private get hasOutbox(): boolean { return (this.host.sdkMinorVersion ?? 0) >= 15; }

  readiness(): "ready" | "connecting" | "degraded" { return this.connection; }
  /** Accepted turns whose reply is not final yet. */
  pendingReplies(): number { return this.pendingReplyCount; }

  start(): Promise<void> {
    const { signal } = this.starts;
    return this.lifecycle.enqueue(this.id, async () => {
      await this.connect(signal);
      this.running = true;
    });
  }

  stop(): Promise<void> {
    // An offline start can wait forever. Release it now, or the cleanup queued behind it never runs.
    this.starts.abort(new Error("Slack adapter stopped while connecting"));
    this.starts = new AbortController();
    return this.lifecycle.enqueue(this.id, () => {
      this.running = false;
      return this.disconnect();
    });
  }

  private async connect(signal: AbortSignal): Promise<void> {
    if (this.socket) return;
    const { appToken, botToken } = this.cfg;
    if (!appToken || !botToken) {
      this.connection = "degraded";
      throw new Error("Slack appToken and botToken are required");
    }
    signal.throwIfAborted();
    this.connection = "connecting";
    // Children keep running while Slack is unreachable. Their cards wait for the socket, across failed starts too.
    this.cards.beginConnect();
    this.unsubscribeChildren ??= this.host.children.onEvent((event) => this.cards.onEvent(event));
    let socket: SocketModeClient | undefined;
    try {
      const probe = (web: WebClient) => raceAbort(web.auth.test(), signal, () => signal.reason);
      // A 1.15 host retries start() itself. Older hosts fail to boot, so their probe keeps the client's own retries.
      const auth = await (this.hasOutbox ? this.authClient.run(botToken, signal, probe) : probe(this.web));
      if (!auth.ok || !auth.user_id) throw new Error("Slack auth.test did not return the bot user ID");
      const opened: SocketModeClient = new ReconnectingSocket(appToken, () => {
        if (this.socket === opened) this.onSocketDead();
      });
      socket = opened;
      if (this.shutdown.signal.aborted) {
        this.shutdown = new AbortController();
        this.terminalCards = new AbortController();
      }
      this.bot = { userId: auth.user_id, botId: auth.bot_id, teamId: auth.team_id };
      this.socket = socket;
      socket.on("message", this.onSocketEvent);
      socket.on("app_mention", this.onSocketEvent);
      this.recoverIngress(this.cfg);
      const started = socket.start();
      try {
        await raceAbort(started, signal, () => signal.reason);
      } catch (error) {
        // disconnect() cannot cancel a start that is still fetching its URL, so close whatever opens afterwards.
        if (signal.aborted) void started.then(() => opened.disconnect()).catch(() => {});
        throw error;
      }
      // The client reconnects by itself: `close` starts that, and `connected` or a failed start ends it.
      socket.on("close", this.onSocketClose);
      socket.on("connected", this.onSocketReady);
      socket.on("disconnected", this.onSocketDead);
      this.cards.resume();
      this.onSocketReady();
      void this.sweepDownloads();
    } catch (error) {
      if (socket) await this.disconnect(undefined, true).catch(() => {});
      this.connection = "degraded";
      throw error;
    }
  }

  private readonly onSocketClose = (): void => {
    // On its last close the client reports `disconnected` before this listener runs.
    if (this.connection === "ready") this.connection = "connecting";
  };

  private readonly onSocketDead = (): void => { this.connection = "degraded"; };

  private readonly onSocketReady = (): void => {
    this.connection = "ready";
    if (!this.hasOutbox) return;
    try {
      this.host.notifyMediumReady?.(this.id);
    } catch (error) {
      this.host.logger.warn("Slack readiness could not be reported", { error: errorMessage(error) });
    }
  };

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
      void this.track(this.enqueueReply({
        sessionId, ingressEventId: eventId, sessionKey, prompt, principal,
        cleanUserText: typeof cleanUserText === "string" ? cleanUserText
          : this.host.transcripts.readActiveBranch(sessionId)?.events.find((event) => event.eventId === eventId)?.visibility.display ?? "",
      }, firstReplyOnly === true, allowSilentReply === true), "Slack pending ingress recovery failed");
    }
  }

  private enqueueReply(request: SlackDispatch, firstReplyOnly: boolean, allowSilentReply: boolean): Promise<void> {
    this.pendingReplyCount++;
    return this.turns.enqueue(request.sessionId, () => this.runReply(request, firstReplyOnly, allowSilentReply))
      .finally(() => { this.pendingReplyCount--; });
  }

  private async disconnect(abortReason = "Slack adapter stopped while opening a DM", keepCards = false): Promise<void> {
    const socket = this.socket;
    this.socket = undefined;
    this.bot = undefined;
    this.connection = "degraded";
    socket?.off("message", this.onSocketEvent);
    socket?.off("app_mention", this.onSocketEvent);
    socket?.off("close", this.onSocketClose);
    socket?.off("connected", this.onSocketReady);
    socket?.off("disconnected", this.onSocketDead);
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
    const { signal } = this.starts;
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
        await this.connect(signal);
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
        if (!signal.aborted) await this.connect(signal).catch(() => this.host.logger.error("Slack connection could not be restored after config reload"));
        throw error;
      }
    });
  }

  private track(task: Promise<void>, description: string): Promise<void> {
    const handled = task.catch((error: unknown) => this.host.logger.warn(description, {
      error: errorMessage(error), slackError: slackError(error),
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
      const work = this.enqueueReply({
        sessionId, ingressEventId: receipt.eventId, sessionKey, prompt, cleanUserText, principal, images,
      }, firstReplyOnly, allowSilentReply);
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

  private invalidateThreadMiss(channelId: string, threadTs: string | null | undefined, accountId?: string | null): void {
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
    // Bound before the first delta, so a crash at any point leaves chunks that recovery can find.
    const operationId = this.hasOutbox && request.ingressEventId ? turnReplyOperationId(request.ingressEventId) : undefined;
    const recorded = operationId ? readReplyChunks(this.host, operationId, sessionId) : undefined;
    const writer = new ReplyWriter(this.host, { ...clients, target: origin }, sessionId,
      (target) => this.claimReplyTarget(target, request),
      (target) => confirmWrite(target, "posted", clients.postWeb.token),
      (target) => inOriginThread(target) ? status.beginWrite() : () => {},
      recorded);
    const reply = new SlackReply(writer, { teamId: principal.workspaceId, userId: principal.userId }, request.lane,
      operationId && recorded ? { operationId, ...recorded } : undefined);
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
          ...(operationId && { reply: { owner: "medium" } }),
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
        await reply.finishUncommitted("Could not complete this turn.").catch((error: unknown) =>
          this.host.logger.warn("Slack failure reply could not be delivered", { slackError: slackError(error) }));
        throw error;
      }
      stopPresence();
      writer.setRunId(result.runId);
      await this.finishReply(reply, result);
    } finally {
      stopPresence();
      releaseParent();
      this.replyWrites.delete(sessionId);
      this.firstReplies.delete(sessionId);
      await status.clear();
    }
  }

  private async finishReply(reply: SlackReply, { text, noReply, aborted, interrupted, delivery }: RunnerTurnResult): Promise<void> {
    // Boot recovery owns an interrupted turn, and the core worker owns a delivery that is not ours to finish.
    if (interrupted || (delivery && delivery.state !== "delivering")) return reply.suspend();
    const final = text || (aborted ? "Turn cancelled." : "");
    if (!delivery) {
      // Nothing replays a cancelled turn, so its draft can become the final message.
      if (aborted) await reply.finish(final, noReply);
      else await reply.finishUncommitted(final, noReply);
      return;
    }
    let settled: Omit<ReplyOutcome, "outcome"> & { outcome: ReplyOutcome["outcome"] | "failed"; error?: string } = { outcome: "retry" };
    try {
      settled = await reply.finish(final, noReply);
    } catch (error) {
      settled = {
        outcome: error instanceof SlackDraftUneditableError ? "failed" : error instanceof SlackPostUncertainError ? "unknown" : "retry",
        error: errorMessage(error),
      };
      throw error;
    } finally {
      this.settleReply({ operationId: delivery.operationId, ...settled });
    }
  }

  private settleReply(input: Parameters<NonNullable<OodaHostContext["settleReply"]>>[0]): void {
    if (!this.hasOutbox) return;
    try {
      this.host.settleReply?.(input);
    } catch (error) {
      // The row stays `delivering`; boot reclaims it and finds the chunk receipts.
      this.host.logger.warn("Slack reply could not be settled", { operationId: input.operationId, error: errorMessage(error) });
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

  /** Tool writes. Every `call` goes through `webClient`, which retries by itself. */
  async write<T extends WebAPICallResult>(
    source: DeliverySource, target: MediumDeliveryTarget, action: "update" | "delete" | "upload",
    call: () => Promise<T>, messageId?: string, details?: SlackReceiptDetails,
  ): Promise<T> {
    assertSlackAccount(target, this.cfg.accountId);
    const address = { ...target, accountId: this.cfg.accountId };
    let result: T;
    const endWrite = action === "upload" ? this.replyWrites.get(source.sessionId)?.beginWrite(address) : undefined;
    try {
      result = await writeSlack(this.host, source, address, action, call, messageId, undefined, details, true);
    } catch (error) {
      const rejected = isDefiniteRetriedRejection(error);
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

  /** Text sent with blocks is Slack mrkdwn, including overflow chunks that carry no blocks themselves. */
  private blockPosting(posting: SlackPosting, blocks?: SlackBlocks): SlackPosting {
    return blocks ? { ...posting, cfg: { ...posting.cfg, formatMrkdwn: false } } : posting;
  }

  private async sendChunks(posting: SlackPosting, { destination, evictDm }: ResolvedDelivery, text: string,
    blocks?: SlackBlocks, source?: DeliverySource, onSent?: () => void) {
    const target = { ...destination, accountId: posting.cfg.accountId };
    const chunkPosting = this.blockPosting(posting, blocks);
    const posts = [];
    for (const [index, chunk] of splitSlackText(text || (blocks?.length ? "Slack message" : "")).entries()) {
      posts.push(await this.postChunk(chunkPosting, target, chunk, index === 0 ? blocks : undefined, source, evictDm));
      if (index === 0) onSent?.();
    }
    return posts;
  }

  private async postChunk(posting: SlackPosting, target: MediumDeliveryTarget, chunk: string, blocks?: SlackBlocks,
    source?: DeliverySource, evictDm?: () => void) {
    const writes = source && this.replyWrites.get(source.sessionId);
    const endWrite = writes?.beginWrite(target);
    let post;
    try {
      post = await postSlack(this.host, posting, target, chunk, blocks, source);
    } catch (error) {
      const rejected = isDefiniteCreateRejection(error);
      endWrite?.(rejected ? "noop" : "uncertain");
      if (target.threadId && !rejected) {
        this.invalidateThreadMiss(target.channelId, target.threadId, target.accountId);
      }
      if (evictDm && STALE_DM_ERRORS.has(slackError(error) ?? "")) evictDm();
      throw error;
    }
    endWrite?.("sent");
    if (source) this.replyWrites.get(source.sessionId)?.confirm(target, "posted", posting.postWeb.token);
    return post;
  }

  /**
   * Brings Slack to exactly the final text of a durable reply, whatever an earlier attempt left behind. A chunk is
   * created only when nothing can exist for it, a known message is only ever edited, and an ambiguous create stops here.
   */
  private async reconcileReply(posting: SlackPosting, { destination, evictDm }: ResolvedDelivery,
    recorded: ReturnType<typeof readReplyChunks>, text: string | undefined, blocks: SlackBlocks | undefined,
    source: DeliverySource & { operationId: string }): Promise<{ messageId?: string }> {
    const { sessionId, runId, operationId } = source;
    const { stream } = recorded;
    const { signal, onPosted, cfg: { rateLimitMaxWaitMs, rateLimitMaxAttempts, accountId } } = posting;
    const chunkPosting = this.blockPosting(posting, blocks);
    const { postWeb, cfg } = chunkPosting;
    const target = { ...destination, accountId };
    const chunkId = (index: number) => replyChunkId(operationId, stream, index);
    const record = (index: number, status: "committed" | "failed", messageId: string, error?: string) =>
      recordSlackReceipt(this.host, {
        sessionId, runId, operationId: chunkId(index), medium: "slack", target, status,
        platformReceipt: { action: "post", messageId, hasText: true, ...(error && { error }) },
      });
    const write = <T extends WebAPICallResult>(action: "update" | "delete", ts: string, call: () => Promise<T>) =>
      writeSlack(this.host, undefined, target, action, () =>
        withSlackRateLimit(call, rateLimitMaxWaitMs, rateLimitMaxAttempts, signal, signal), ts);
    const uncertain = (index: number) => new SlackPostUncertainError(new Error(`Chunk ${index} may already be in Slack`));

    /** False when Slack proves that the message is gone. */
    const edit = async (index: number, ts: string, chunk: string): Promise<boolean> => {
      if (stream && index === 0) {
        // The crashed process may have left the stream open. The edit below decides whether this mattered.
        await raceAbort(postWeb.chat.stopStream({ channel: target.channelId, ts }), signal).catch(() => {});
      }
      const body = replyEditBody(chunk, index === 0 ? blocks : undefined, cfg.formatMrkdwn);
      try {
        await write("update", ts, () => postWeb.chat.update({ channel: target.channelId, ts, ...body }));
      } catch (error) {
        const code = slackError(error);
        if (isGoneMessage(code)) {
          record(index, "failed", ts);
          return false;
        }
        if (!isUneditableMessage(code)) throw error;
        record(index, "failed", ts, DRAFT_UNEDITABLE);
        throw new SlackDraftUneditableError(error);
      }
      record(index, "committed", ts);
      if (target.threadId) onPosted?.(target.channelId, target.threadId);
      return true;
    };

    // Blocks never stream, so their text keeps the limit of an ordinary send.
    const chunks = text === undefined ? [] : blocks ? splitSlackText(text || (blocks.length ? "Slack message" : ""))
      : splitReply(text, stream, cfg.formatMrkdwn);
    let messageId: string | undefined;
    for (const [index, chunk] of chunks.entries()) {
      const state: ReplyChunkState = recorded.chunks[index] ?? { kind: "absent" };
      if (state.kind === "ambiguous") throw uncertain(index);
      if (state.kind === "uneditable") throw new SlackDraftUneditableError();
      let ts = state.kind === "absent" ? undefined : state.ts;
      if (state.kind === "absent" || (state.kind === "draft" && !await edit(index, state.ts, chunk))) {
        try {
          ({ ts } = await this.postChunk(chunkPosting, target, chunk, index === 0 ? blocks : undefined,
            { sessionId, runId, operationId: chunkId(index) }, evictDm));
        } catch (error) {
          if (index === 0 && isDefiniteCreateRejection(error)) throw new SlackDeliveryRejectedError(error);
          throw error;
        }
      }
      if (index === 0) messageId = ts;
    }
    let ambiguous: number | undefined;
    for (const [index, state] of recorded.chunks.entries()) {
      if (index < chunks.length) continue;
      if (state.kind === "ambiguous") ambiguous ??= index;
      if (state.kind !== "draft") continue;
      try {
        await write("delete", state.ts, () => postWeb.chat.delete({ channel: target.channelId, ts: state.ts }));
      } catch (error) {
        if (!isGoneMessage(slackError(error))) throw error;
      }
      record(index, "failed", state.ts);
    }
    // The answer is complete without a possible stray chunk, but a retraction is not.
    if (text === undefined && ambiguous !== undefined) throw uncertain(ambiguous);
    return { messageId };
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

  async deliver(target: MediumDeliveryTarget, text: string, opts?: MediumDeliveryOptions): Promise<{ messageId?: string }> {
    const posting = this.posting();
    const { operationId, runId, native, retract } = opts ?? {};
    // A cron/CLI delivery may have no Slack session. Its enclosing intent still owns a durable session.
    // Live rows have no run ID yet, so only the operation ID can find them.
    const owner = operationId ? this.host.transcripts.listOutboundIntents({ operationId, limit: 0 })
      .find(({ intentId }) => intentId === operationId)?.sessionId : undefined;
    let recorded = operationId && owner ? readReplyChunks(this.host, operationId, owner) : undefined;
    let resolved: ResolvedDelivery;
    try {
      assertSlackAccount(target, posting.cfg.accountId);
      resolved = recorded?.target ? { destination: recorded.target } : await this.resolveDelivery(target, posting);
    } catch (error) {
      // Nothing is posted while a destination is being resolved.
      throw new SlackDeliveryRejectedError(error);
    }
    const { channelId, threadId } = resolved.destination;
    const chatType = channelId.startsWith("D") ? "direct" : "channel";
    const sessionId = owner || this.host.transcripts.getSessionByKey(slackSessionKey(chatType, channelId, threadId))?.sessionId;
    if (!operationId) {
      if (retract) return {};
      const [post] = await this.sendChunks(posting, resolved, text, nativeBlocks(native), sessionId ? { sessionId, runId } : undefined);
      return { messageId: post?.ts };
    }
    if (!sessionId) throw new SlackDeliveryRejectedError(new Error("Missing Slack delivery session"));
    if (!recorded) {
      recorded = readReplyChunks(this.host, operationId, sessionId);
      if (recorded.target) resolved = { destination: recorded.target };
    }
    try {
      return await this.reconcileReply(posting, resolved, recorded, retract ? undefined : text,
        retract ? undefined : nativeBlocks(native), { sessionId, runId, operationId });
    } catch (error) {
      // The host would retry this for as long as it retries anything. No later attempt can succeed.
      if (error instanceof SlackDraftUneditableError) {
        this.settleReply({ operationId, outcome: "failed", error: DRAFT_UNEDITABLE });
      }
      throw error;
    }
  }
}
