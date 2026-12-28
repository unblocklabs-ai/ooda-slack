import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { MAX_TIMER_MS } from "@unblocklabs/ooda-sdk";
import type { ChatType, ThinkingLevel } from "@unblocklabs/ooda-sdk";

export type SlackChatType = Exclude<ChatType, "internal">;
export type ReplyToMode = "all" | "first" | "off";
type Policy = "open" | "allowlist" | "disabled";

export interface ChannelRule {
  enabled?: boolean;
  requireMention?: boolean;
  wakeOnParticipatingThread?: boolean;
  allowSilentReply?: boolean;
  allowBots?: boolean;
  /** The users alias applies only when allowFrom is absent. */
  allowFrom?: string[];
  systemPrompt?: string;
  skills?: string[];
  model?: string;
  runner?: string;
  thinkingLevel?: ThinkingLevel;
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
  allowBots: boolean;
  labelSenders: boolean;
  nameCacheMax: number;
  userLookupCacheMs: number;
  threadParticipationCacheMs: number;
  threadParticipationCacheMax: number;
  threadParticipationScanLimit: number;
  enrichmentTimeoutMs: number;
  dmOpenTimeoutMs: number;
  initialHistoryLimit: number;
  rateLimitMaxWaitMs: number;
  rateLimitMaxAttempts: number;
  streamEdits: boolean;
  nativeStreaming: boolean;
  streamBufferSize: number;
  streamThrottleMs: number;
  replyFlushTimeoutMs: number;
  /** @deprecated Accepted so existing configs keep loading; Mouth tool-call plans were removed and this has no effect. */
  progressCards?: boolean;
  subagentCards: boolean;
  subagentCardStyle: "plan" | "task_card" | "section";
  subagentCardDelayMs: number;
  subagentCardUpdateIntervalMs: number;
  subagentCardEditTimeoutMs: number;
  subagentCardTerminalMaxAttempts: number;
  taskCardTitleMaxChars: number;
  taskCardOutputMaxChars: number;
  taskCardBodyMaxChars: number;
  turnPresenceSec: number;
  /** Native `assistant.threads.setStatus` indicator while a threaded turn runs. */
  threadStatus: boolean;
  threadStatusText: string;
  threadStatusThrottleMs: number;
  threadStatusTimeoutMs: number;
  downloadsDir: string;
  downloadsRetentionDays: number;
  downloadsMaxBytes: number;
  downloadMaxBytes: number;
  toolDownloadTimeoutMs: number;
  /** Pointer-first `message.ambient` signals for messages that do not dispatch a turn. `channels: []` = everywhere. */
  observeAmbient: { enabled: boolean; channels: string[]; storeText: boolean };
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

function budget(value: unknown, field: string, max = Number.MAX_SAFE_INTEGER, fractional = false): number {
  if (typeof value === "string" && /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(value.trim())) {
    value = Number(value);
  }
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0 || value > max
    || (!fractional && !Number.isSafeInteger(value))) {
    throw new RangeError(`Slack ${field} must be a ${fractional ? "number" : "whole number"} between 0 and ${max}`);
  }
  return value;
}

export function expandHome(value: string): string {
  return value === "~" ? homedir() : value.startsWith("~/") ? join(homedir(), value.slice(2)) : value;
}

const modes = ["all", "first", "off"] as const;
const policies = ["open", "allowlist", "disabled"] as const;
const thinkingLevels = ["off", "minimal", "low", "medium", "high", "xhigh", "max"] as const;

export function normalizeSlackConfig(raw: Record<string, unknown>, stateDir: string): SlackConfig {
  const chatTypes = record(raw.replyToModeByChatType);
  const ambient = record(raw.observeAmbient);
  const number = (field: string, fallback: number, max?: number, fractional?: boolean) =>
    budget(raw[field] ?? fallback, field, max, fractional);
  const timer = (field: string, fallback: number) => number(field, fallback, MAX_TIMER_MS);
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
        allowFrom: list(rule.allowFrom == null ? rule.users : rule.allowFrom),
        systemPrompt: string(rule.systemPrompt),
        skills: list(rule.skills),
        model: string(rule.model),
        runner: string(rule.runner),
        thinkingLevel: choice(rule.thinkingLevel, thinkingLevels),
        replyToMode: choice(rule.replyToMode, modes),
        initialHistoryLimit: rule.initialHistoryLimit == null ? undefined
          : budget(rule.initialHistoryLimit, `channels.${channel}.initialHistoryLimit`, Number.MAX_SAFE_INTEGER - 2),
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
    allowBots: boolean(raw.allowBots) ?? false,
    labelSenders: boolean(raw.labelSenders) ?? true,
    nameCacheMax: number("nameCacheMax", 1000),
    userLookupCacheMs: number("userLookupCacheMs", 300_000),
    threadParticipationCacheMs: number("threadParticipationCacheMs", 60_000),
    threadParticipationCacheMax: number("threadParticipationCacheMax", 1000),
    threadParticipationScanLimit: number("threadParticipationScanLimit", 100),
    enrichmentTimeoutMs: timer("enrichmentTimeoutMs", 10_000),
    dmOpenTimeoutMs: timer("dmOpenTimeoutMs", 15_000),
    initialHistoryLimit: number("initialHistoryLimit", 0, Number.MAX_SAFE_INTEGER - 2),
    rateLimitMaxWaitMs: timer("rateLimitMaxWaitMs", 10_000),
    rateLimitMaxAttempts: number("rateLimitMaxAttempts", 3),
    streamEdits: boolean(raw.streamEdits) ?? true,
    nativeStreaming: boolean(raw.nativeStreaming) ?? true,
    streamBufferSize: number("streamBufferSize", 20),
    streamThrottleMs: timer("streamThrottleMs", 1000),
    replyFlushTimeoutMs: timer("replyFlushTimeoutMs", 10_000),
    progressCards: boolean(raw.progressCards),
    subagentCards: boolean(raw.subagentCards) ?? false,
    subagentCardStyle: choice(raw.subagentCardStyle, ["plan", "task_card", "section"]) ?? "plan",
    subagentCardDelayMs: timer("subagentCardDelayMs", 2500),
    subagentCardUpdateIntervalMs: timer("subagentCardUpdateIntervalMs", 20_000),
    subagentCardEditTimeoutMs: timer("subagentCardEditTimeoutMs", 10_000),
    subagentCardTerminalMaxAttempts: number("subagentCardTerminalMaxAttempts", 6),
    taskCardTitleMaxChars: number("taskCardTitleMaxChars", 180),
    taskCardOutputMaxChars: number("taskCardOutputMaxChars", 320),
    taskCardBodyMaxChars: number("taskCardBodyMaxChars", 2800),
    turnPresenceSec: number("turnPresenceSec", 0, MAX_TIMER_MS / 1000, true),
    threadStatus: boolean(raw.threadStatus) ?? true,
    threadStatusText: string(raw.threadStatusText) ?? "is thinking...",
    threadStatusThrottleMs: timer("threadStatusThrottleMs", 1500),
    threadStatusTimeoutMs: timer("threadStatusTimeoutMs", 2000),
    downloadsDir: resolve(stateDir, expandHome(string(raw.downloadsDir) ?? "slack-downloads")),
    downloadsRetentionDays: number("downloadsRetentionDays", 14),
    downloadsMaxBytes: number("downloadsMaxBytes", 0),
    downloadMaxBytes: number("downloadMaxBytes", 25 * 1024 * 1024),
    toolDownloadTimeoutMs: timer("toolDownloadTimeoutMs", 30_000),
    observeAmbient: {
      enabled: boolean(ambient.enabled) ?? false,
      channels: parseAmbientChannels(ambient.channels),
      storeText: boolean(ambient.storeText) ?? false,
    },
  };
}

function parseAmbientChannels(value: unknown): string[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new Error("observeAmbient.channels must be an array of non-empty channel IDs");
  return value.map((item) => {
    if (typeof item !== "string" || !item.trim()) {
      throw new Error("observeAmbient.channels must contain only non-empty strings");
    }
    return item.trim();
  });
}
