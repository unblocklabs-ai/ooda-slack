import type { Principal } from "@unblocklabs/ooda-sdk";
import type { ReplyToMode, SlackChatType, SlackConfig } from "./config.js";

export interface SlackFile {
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
  channel_type?: string;
  bot_id?: string;
  subtype?: string;
  files?: SlackFile[];
}

export function slackSessionKey(chatType: SlackChatType, channel: string, threadTs?: string | null): string {
  const base = `slack:${chatType === "direct" ? "dm" : "channel"}:${channel}`;
  return threadTs ? `${base}:thread:${threadTs}` : base;
}

function allows(entries: string[], userId: string): boolean {
  return entries.some((entry) => entry === "*" || entry.replace(/^(?:slack:|user:)+/i, "")
    .replace(/^<@([^>|]+)(?:\|[^>]+)?>$/, "$1") === userId);
}

export function classifySlackEvent(event: SlackInboundEvent, cfg: SlackConfig, botUserId: string, botId?: string) {
  if (event.type !== "message" && event.type !== "app_mention") return null;
  const userId = event.user || event.bot_id;
  if (!event.channel || !event.ts || !userId || event.user === botUserId || (event.bot_id && event.bot_id === botId)) return null;
  if (event.subtype && event.subtype !== "file_share" && event.subtype !== "bot_message") return null;

  const channelType = event.channel_type ?? event.channel[0];
  const chatType: SlackChatType = channelType === "im" || channelType === "D" ? "direct"
    : channelType === "group" || channelType === "mpim" || channelType === "G" ? "group" : "channel";
  const rule = Object.hasOwn(cfg.channels, event.channel) ? cfg.channels[event.channel] : undefined;
  const defaults = cfg.channels["*"];
  const isBot = Boolean(event.bot_id || event.subtype === "bot_message");
  if (isBot && !(rule?.allowBots ?? defaults?.allowBots ?? cfg.allowBots)) return null;

  const policy = chatType === "direct" ? cfg.dmPolicy : cfg.groupPolicy;
  if (policy === "disabled" || (rule?.enabled ?? defaults?.enabled) === false) return null;
  if (policy === "allowlist" && chatType !== "direct" && !rule && defaults?.enabled !== true) return null;
  const allowFrom = rule?.allowFrom ?? defaults?.allowFrom ?? (policy === "allowlist"
    && (chatType === "direct" || cfg.allowFrom.length) ? cfg.allowFrom : undefined);
  if (allowFrom && !allows(allowFrom, userId)) return null;

  const mention = `<@${botUserId}>`;
  const text = event.text ?? "";
  if ((rule?.requireMention ?? defaults?.requireMention) && event.type !== "app_mention" && !text.includes(mention)) return null;
  const prompt = text.replaceAll(` ${mention} `, " ").replaceAll(mention, "").trim();
  if (!prompt && !event.files?.length) return null;

  const mode: ReplyToMode = rule?.replyToMode ?? defaults?.replyToMode ?? cfg.replyToModeByChatType[chatType] ?? cfg.replyToMode;
  const threadTs = event.thread_ts || (mode === "off" ? undefined : event.ts);
  const principal: Principal = {
    medium: "slack", accountId: cfg.accountId, userId, channelId: event.channel, messageId: event.ts,
    threadTs, chatType, trustTier: "external_untrusted", isBot,
  };
  return {
    sessionKey: slackSessionKey(chatType, event.channel, threadTs), principal, prompt,
    firstReplyOnly: mode === "first" && !event.thread_ts,
  };
}
