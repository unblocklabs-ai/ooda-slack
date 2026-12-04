import { homedir } from "node:os";
import { join, resolve } from "node:path";
import type { ChatType } from "@unblocklabs/ooda-sdk";

export type SlackChatType = Exclude<ChatType, "internal">;
export type ReplyToMode = "all" | "first" | "off";
type Policy = "open" | "allowlist" | "disabled";

interface ChannelRule {
  enabled?: boolean;
  requireMention?: boolean;
  wakeOnParticipatingThread?: boolean;
  allowSilentReply?: boolean;
  allowBots?: boolean;
  allowFrom?: string[];
  replyToMode?: ReplyToMode;
  initialHistoryLimit?: number;
}

export interface SlackConfig {
  appToken: string;
  botToken: string;
  userToken?: string;
  userTokenReadOnly: boolean;
  accountId: string;
  dmPolicy: Policy;
  groupPolicy: Policy;
  allowFrom: string[];
  requireMention: boolean;
  wakeOnParticipatingThread: boolean;
  allowSilentReply: boolean;
  channels: Record<string, ChannelRule>;
  replyToMode: ReplyToMode;
  replyToModeByChatType: Partial<Record<SlackChatType, ReplyToMode>>;
  ackReaction?: string;
  formatMrkdwn: boolean;
  queueMode: "steer" | "followup";
  allowBots: boolean;
  labelSenders: boolean;
  enrichmentTimeoutMs: number;
  dmOpenTimeoutMs: number;
  initialHistoryLimit: number;
  rateLimitMaxWaitMs: number;
  streamEdits: boolean;
  nativeStreaming: boolean;
  streamBufferSize: number;
  streamThrottleMs: number;
  progressCards: boolean;
  subagentCards: boolean;
  subagentCardStyle: "task_card" | "section";
  subagentCardDelayMs: number;
  turnPresenceSec: number;
  downloadsDir: string;
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? { ...value } : {};
}

function string(value: unknown): string | undefined {
  return typeof value === "string" ? value.trim() || undefined : undefined;
}

function boolean(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

function choice<T extends string>(value: unknown, choices: readonly T[]): T | undefined {
  return choices.find((candidate) => candidate === value);
}

function list(value: unknown): string[] | undefined {
  return Array.isArray(value) ? value.map(string).filter((entry) => entry !== undefined) : undefined;
}

function interval(value: unknown, fallback: number, max: number): number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? Math.min(value, max) : fallback;
}

function nonnegativeInteger(value: unknown): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

function timeoutMs(value: unknown, fallback: number, field: string): number {
  const delay = nonnegativeInteger(value ?? fallback);
  // Node timers cannot represent delays greater than the signed 32-bit millisecond limit.
  if (delay === undefined || delay > 2_147_483_647) {
    throw new RangeError(`Slack ${field} must be a nonnegative integer within the Node timer range`);
  }
  return delay;
}

export function expandHome(value: string): string {
  return value === "~" ? homedir() : value.startsWith("~/") ? join(homedir(), value.slice(2)) : value;
}

const modes = ["all", "first", "off"] as const;
const policies = ["open", "allowlist", "disabled"] as const;

export function normalizeSlackConfig(raw: Record<string, unknown>, stateDir: string): SlackConfig {
  const chatTypes = record(raw.replyToModeByChatType);
  return {
    appToken: string(raw.appToken) ?? "",
    botToken: string(raw.botToken) ?? "",
    userToken: string(raw.userToken),
    userTokenReadOnly: boolean(raw.userTokenReadOnly) ?? true,
    accountId: string(raw.accountId) ?? "default",
    dmPolicy: choice(raw.dmPolicy, policies) ?? "allowlist",
    groupPolicy: choice(raw.groupPolicy, policies) ?? "allowlist",
    allowFrom: list(raw.allowFrom) ?? [],
    requireMention: boolean(raw.requireMention) ?? true,
    wakeOnParticipatingThread: boolean(raw.wakeOnParticipatingThread) ?? true,
    allowSilentReply: boolean(raw.allowSilentReply) ?? true,
    channels: Object.fromEntries(Object.entries(record(raw.channels)).map(([channel, value]) => {
      const rule = record(value);
      return [channel, {
        enabled: boolean(rule.enabled),
        requireMention: boolean(rule.requireMention),
        wakeOnParticipatingThread: boolean(rule.wakeOnParticipatingThread),
        allowSilentReply: boolean(rule.allowSilentReply),
        allowBots: boolean(rule.allowBots),
        allowFrom: list(rule.allowFrom),
        replyToMode: choice(rule.replyToMode, modes),
        initialHistoryLimit: nonnegativeInteger(rule.initialHistoryLimit),
      }];
    })),
    replyToMode: choice(raw.replyToMode, modes) ?? "all",
    replyToModeByChatType: {
      direct: choice(chatTypes.direct ?? chatTypes.dm, modes),
      channel: choice(chatTypes.channel, modes),
      group: choice(chatTypes.group, modes),
    },
    ackReaction: string(raw.ackReaction)?.replace(/^:|:$/g, "") || undefined,
    formatMrkdwn: boolean(raw.formatMrkdwn) ?? true,
    queueMode: choice(raw.queueMode, ["steer", "followup"]) ?? "steer",
    allowBots: boolean(raw.allowBots) ?? false,
    labelSenders: boolean(raw.labelSenders) ?? false,
    enrichmentTimeoutMs: timeoutMs(raw.enrichmentTimeoutMs, 10_000, "enrichmentTimeoutMs"),
    dmOpenTimeoutMs: timeoutMs(raw.dmOpenTimeoutMs, 15_000, "dmOpenTimeoutMs"),
    initialHistoryLimit: nonnegativeInteger(raw.initialHistoryLimit) ?? 0,
    rateLimitMaxWaitMs: interval(raw.rateLimitMaxWaitMs, 10_000, 2_147_483_647),
    streamEdits: boolean(raw.streamEdits) ?? true,
    nativeStreaming: boolean(raw.nativeStreaming) ?? true,
    streamBufferSize: nonnegativeInteger(raw.streamBufferSize) ?? 20,
    streamThrottleMs: interval(raw.streamThrottleMs, 1000, 2_147_483_647),
    progressCards: boolean(raw.progressCards) ?? false,
    subagentCards: boolean(raw.subagentCards) ?? false,
    subagentCardStyle: choice(raw.subagentCardStyle, ["task_card", "section"]) ?? "task_card",
    subagentCardDelayMs: interval(raw.subagentCardDelayMs, 2500, 2_147_483_647),
    turnPresenceSec: interval(raw.turnPresenceSec, 0, 2_147_483.647),
    downloadsDir: resolve(stateDir, expandHome(string(raw.downloadsDir) ?? "slack-downloads")),
  };
}
