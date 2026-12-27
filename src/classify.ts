import type { Principal } from "@unblocklabs/ooda-sdk";
import type { ReplyToMode, SlackChatType, SlackConfig } from "./config.js";

export interface SlackFile {
  id?: string;
  name?: string;
  mimetype?: string;
  url_private?: string;
  url_private_download?: string;
}

export interface SlackInboundEvent {
  type: string;
  channel: string;
  ts: string;
  user?: string;
  text?: string;
  thread_ts?: string;
  parent_user_id?: string;
  channel_type?: string;
  bot_id?: string;
  bot_profile?: { id?: string };
  subtype?: string;
  user_team?: string;
  source_team?: string;
  team?: string;
  files?: SlackFile[];
}

export function slackSenderWorkspace(event: SlackInboundEvent, shared: boolean | undefined, installationTeam?: string, directoryTeam?: string) {
  const home = event.user_team?.trim() || directoryTeam;
  if (home || shared !== false) return home;
  // The delivery workspace is not sender evidence. Use only matching event teams.
  const teams = [event.team?.trim(), event.source_team?.trim()].filter(Boolean);
  if (teams.length && teams.every((team) => team === installationTeam)) return installationTeam;
}

export function slackSessionKey(chatType: SlackChatType, channel: string, threadId?: string | null): string {
  const base = `slack:${chatType === "direct" ? "dm" : "channel"}:${channel}`;
  return threadId ? `${base}:thread:${threadId}` : base;
}

function allows(entries: string[], userId: string): boolean {
  return entries.some((entry) => entry === "*" || entry.replace(/^(?:slack:|user:)+/i, "")
    .replace(/^<@([^>|]+)(?:\|[^>]+)?>$/, "$1") === userId);
}

export function classifySlackEvent(
  event: SlackInboundEvent,
  cfg: SlackConfig,
  botUserId: string,
  botId?: string,
  hasThreadSession?: (sessionKey: string) => boolean,
) {
  const route = routeSlackEvent(event, cfg, botUserId, botId);
  if (!route) return null;
  const { requiresParticipatingThread, allowBots: _allowBots, initialHistoryLimit: _initialHistoryLimit, ...inbound } = route;
  const participatingThread = Boolean(
    event.thread_ts && (event.parent_user_id?.trim() === botUserId || hasThreadSession?.(inbound.sessionKey)),
  );
  return requiresParticipatingThread && !participatingThread ? null : { ...inbound, participatingThread };
}

// Sender and place gates shared by turn routing and ambient observation. Never admits the bot's own echoes.
function slackOrigin(event: SlackInboundEvent, cfg: SlackConfig, botUserId: string, botId?: string) {
  const senderUser = event.user?.trim();
  const senderBot = event.bot_id?.trim() || event.bot_profile?.id?.trim();
  const userId = senderUser || senderBot;
  if (!event.channel || !event.ts || !userId || senderUser === botUserId || (senderBot && senderBot === botId)) return null;
  if (event.subtype && event.subtype !== "file_share" && event.subtype !== "bot_message" && event.subtype !== "thread_broadcast") return null;

  const channelType = event.channel_type ?? event.channel[0];
  const chatType: SlackChatType = channelType === "im" || channelType === "D" ? "direct"
    : channelType === "group" || channelType === "mpim" || channelType === "G" ? "group" : "channel";
  const rule = Object.hasOwn(cfg.channels, event.channel) ? cfg.channels[event.channel] : undefined;
  const defaults = cfg.channels["*"];
  const isBot = Boolean(senderBot || event.bot_profile || event.subtype === "bot_message" || senderUser === "USLACKBOT");
  const allowBots = rule?.allowBots ?? defaults?.allowBots ?? cfg.allowBots;
  if (isBot && !allowBots) return null;

  const policy = chatType === "direct" ? cfg.dmPolicy : cfg.groupPolicy;
  if (policy === "disabled" || (rule?.enabled ?? defaults?.enabled) === false) return null;
  return { userId, chatType, rule, defaults, isBot, allowBots, policy };
}

const SLACK_HTML_ENTITIES: Record<string, string> = { "&amp;": "&", "&lt;": "<", "&gt;": ">" };

/** Decodes Slack's three mrkdwn-escaped text entities in a single pass (never double-decoding `&amp;lt;`). */
export function decodeSlackEntities(text: string): string {
  return text.replace(/&(?:amp|lt|gt);/g, (entity) => SLACK_HTML_ENTITIES[entity] ?? entity);
}

/** Matches complete `<@UBOT>` or Slack's labeled `<@UBOT|Name>` mention tokens. */
function mentionsBot(text: string | undefined, botUserId: string): boolean {
  if (!text || !botUserId) return false;
  const prefix = `<@${botUserId}`;
  let from = 0;
  while ((from = text.indexOf(prefix, from)) !== -1) {
    const after = from + prefix.length;
    const next = text[after];
    if (next === ">") return true;
    if (next === "|") {
      const close = text.indexOf(">", after + 1);
      if (close !== -1) {
        const label = text.slice(after + 1, close);
        if (!label.includes("<") && !label.includes("\n")) return true;
      }
    }
    from = after;
  }
  return false;
}

/**
 * A message the bot may hear but was not asked to act on. Observation is not command: the opted-in
 * channel list replaces the turn allowlists, but DMs (always addressed) and @mentions never qualify.
 */
export function ambientSlackEvent(event: SlackInboundEvent, cfg: SlackConfig, botUserId: string, botId?: string) {
  const { enabled, channels } = cfg.observeAmbient;
  if (!enabled || event.type !== "message" || mentionsBot(event.text, botUserId)) return null;
  if (channels.length && !channels.includes(event.channel)) return null;
  const origin = slackOrigin(event, cfg, botUserId, botId);
  if (!origin || origin.chatType === "direct") return null;
  const { userId, chatType, allowBots } = origin;
  return { userId, chatType, allowBots };
}

export function routeSlackEvent(event: SlackInboundEvent, cfg: SlackConfig, botUserId: string, botId?: string) {
  if (event.type !== "message" && event.type !== "app_mention") return null;
  const origin = slackOrigin(event, cfg, botUserId, botId);
  if (!origin) return null;
  const { userId, chatType, rule, defaults, isBot, allowBots, policy } = origin;
  if (policy === "allowlist" && chatType !== "direct" && !rule && defaults?.enabled !== true) return null;
  const allowFrom = rule?.allowFrom ?? defaults?.allowFrom ?? (policy === "allowlist"
    && (chatType === "direct" || cfg.allowFrom.length) ? cfg.allowFrom : undefined);
  if (allowFrom && !allows(allowFrom, userId)) return null;

  const text = event.text ?? "";
  const mentioned = event.type === "app_mention" || mentionsBot(text, botUserId);
  const mode: ReplyToMode = rule?.replyToMode ?? defaults?.replyToMode ?? cfg.replyToModeByChatType[chatType] ?? cfg.replyToMode;
  const threadId = event.thread_ts || (mode === "off" ? undefined : event.ts);
  const sessionKey = slackSessionKey(chatType, event.channel, threadId);
  const requireMention = chatType === "direct"
    ? false
    : (rule?.requireMention ?? defaults?.requireMention ?? cfg.requireMention);
  const wakeOnParticipatingThread =
    rule?.wakeOnParticipatingThread ?? defaults?.wakeOnParticipatingThread ?? cfg.wakeOnParticipatingThread;
  const requiresParticipatingThread = requireMention && !mentioned;
  if (requiresParticipatingThread && (!event.thread_ts || !wakeOnParticipatingThread)) return null;

  const prompt = decodeSlackEntities(text).trim();
  if (!prompt && !event.files?.length) return null;

  const allowSilentReply = chatType === "direct"
    ? false
    : Boolean((rule?.allowSilentReply ?? defaults?.allowSilentReply ?? cfg.allowSilentReply) && !mentioned);

  const initialHistoryLimit = event.thread_ts
    ? (rule?.initialHistoryLimit ?? defaults?.initialHistoryLimit ?? cfg.initialHistoryLimit)
    : 0;
  const principal: Principal = {
    medium: "slack", accountId: cfg.accountId, userId, channelId: event.channel, messageId: event.ts,
    threadId, chatType, isBot,
  };
  return {
    sessionKey, principal, prompt,
    firstReplyOnly: mode === "first" && !event.thread_ts,
    mentioned, requiresParticipatingThread, allowSilentReply, allowBots, initialHistoryLimit,
  };
}
