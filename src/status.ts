import { raceAbort, startTimer } from "@unblocklabs/ooda-sdk";
import type { OodaLogger, TurnEvent } from "@unblocklabs/ooda-sdk";
import type { SlackConfig } from "./config.js";
import { createSignalClient, isDefiniteCreateRejection, slackError, withSlackRateLimit, withTimeoutSignal } from "./outbound.js";
import { QUIET_CARD_TOOLS, safeOperation } from "./plan.js";

const PERMANENT_STATUS_ERRORS = new Set([
  "missing_scope", "not_allowed_token_type", "unknown_method", "method_deprecated",
  "account_inactive", "invalid_auth", "not_authed", "token_revoked",
]);

export type WriteAttemptOutcome = "sent" | "uncertain" | "noop";

export interface StatusTurn {
  /** Always the bot token: Slack rejects user tokens here. */
  token: string | undefined;
  cfg: SlackConfig;
  signal: AbortSignal;
  channelId: string;
  threadId?: string | null;
  allowSilentReply: boolean;
}

/** Slack prefixes the app name: "<Bot> is running a command...". Tool names and args are never shown. */
function statusPhrase(toolName: string): string {
  const operation = safeOperation(toolName, false);
  return operation === "Working with tools" ? "is working..." : `is ${operation[0].toLowerCase()}${operation.slice(1)}...`;
}

/** Sends native thread statuses, and remembers when the current bot token cannot. */
export class SlackStatus {
  // this.web retries for up to 30 minutes, which could land a stale status after its clear. This client never retries.
  private readonly client = createSignalClient();
  private unsupportedToken?: string;

  constructor(private readonly logger: OodaLogger) {}

  /** A replaced bot token may have the missing capability. */
  reset(): void { this.unsupportedToken = undefined; }

  warnClearFailed(channelId: string, threadId: string | null | undefined, outcome: "rejected" | "unknown"): void {
    this.logger.warn("Slack thread status clear did not succeed", { channelId, threadId: threadId ?? undefined, outcome });
  }

  supports(token: string | undefined): token is string {
    return Boolean(token) && token !== this.unsupportedToken;
  }

  turn(turn: StatusTurn): TurnStatus { return new TurnStatus(this, turn); }

  /** Never throws. `rejected` proves that Slack kept the previous status; `unknown` does not. */
  async send({ token, cfg, channelId, threadId }: StatusTurn, status: string, signal: AbortSignal): Promise<"ok" | "rejected" | "unknown"> {
    if (!threadId || !this.supports(token) || signal.aborted) return "rejected";
    const call = () => this.client.run(token, signal, (web) =>
      web.assistant.threads.setStatus({ channel_id: channelId, thread_ts: threadId, status }));
    try {
      // Only a clear is worth retrying: a dropped progress update is replaced by the next one.
      const clearMaxWait = cfg.threadStatusTimeoutMs
        ? Math.min(cfg.rateLimitMaxWaitMs, cfg.threadStatusTimeoutMs)
        : cfg.rateLimitMaxWaitMs;
      await (status ? raceAbort(call(), signal)
        : withSlackRateLimit(call, clearMaxWait, cfg.rateLimitMaxAttempts, signal, signal));
      return "ok";
    } catch (error) {
      const code = slackError(error);
      if (!code || !PERMANENT_STATUS_ERRORS.has(code)) {
        this.logger.debug("Slack thread status update failed", { slackError: code });
        return isDefiniteCreateRejection(error) ? "rejected" : "unknown";
      }
      if (this.supports(token)) {
        this.unsupportedToken = token;
        this.logger.warn("Slack thread status is unavailable for this bot token; disabled until botToken changes", { slackError: code });
      }
      return "rejected";
    }
  }
}

/** One turn's status: at most one call in flight, the latest update wins, and nothing is sent after the clear. */
export class TurnStatus {
  private readonly enabled: boolean;
  private closed = false;
  private visible = false;
  /** Number of outbound writes currently attempting to send; pauses new status launches without closing. */
  private pausedWrites = 0;
  /** Slack may be showing a status that no reply has cleared. */
  private shown = false;
  /** A status call overlapped a reply that reached Slack, so Slack may have applied them in either order. */
  private overlapped = false;
  private current?: string;
  private next?: string;
  private nextAt = 0;
  private cancelTimer?: () => void;
  private inFlight?: Promise<void>;
  private clearing?: Promise<void>;

  constructor(private readonly sender: SlackStatus, private readonly turn: StatusTurn) {
    this.enabled = turn.cfg.threadStatus && Boolean(turn.threadId);
  }

  start(): void {
    // A turn that may stay silent shows nothing until it does real work; onEvent starts its status.
    if (this.enabled && !this.turn.allowSilentReply) this.launch(this.turn.cfg.threadStatusText);
  }

  onEvent(event: TurnEvent): void {
    if (!this.enabled || this.closed || event.type !== "tool_start" || event.nested || QUIET_CARD_TOOLS.has(event.toolName)) return;
    this.next = statusPhrase(event.toolName);
    this.pump();
  }

  /** Temporarily pauses new status launches while a write is attempted; reversible if nothing reached Slack. */
  beginWrite(): (outcome: WriteAttemptOutcome) => void {
    const overlappedInFlight = Boolean(this.inFlight);
    this.pausedWrites++;
    this.cancelTimer?.();
    this.cancelTimer = undefined;
    let settled = false;
    return (outcome) => {
      if (settled) return;
      settled = true;
      this.pausedWrites = Math.max(0, this.pausedWrites - 1);
      if (outcome === "noop") {
        this.pump();
        return;
      }
      if (overlappedInFlight) this.overlapped = true;
      if (outcome === "uncertain") this.freeze();
    };
  }

  /** Stops new updates permanently. Call when a turn finishes or an uncertain write may have reached Slack. */
  freeze(): void {
    this.closed = true;
    this.next = undefined;
    this.cancelTimer?.();
    this.cancelTimer = undefined;
    if (this.inFlight) this.overlapped = true;
  }

  /** A reply is in the thread. Slack clears the status itself only for the bot's own messages. */
  markVisible(autoCleared: boolean): void {
    if (this.visible) return;
    this.visible = true;
    this.freeze();
    if (autoCleared && !this.overlapped) this.shown = false;
    else void this.clear();
  }

  clear(): Promise<void> {
    this.freeze();
    return this.clearing ??= (async () => {
      await this.inFlight;
      // Deliberately not tied to shutdown, which would otherwise leave the spinner behind.
      if (this.shown) {
        const timeoutMs = this.turn.cfg.threadStatusTimeoutMs;
        const clearSignal = timeoutMs ? AbortSignal.timeout(timeoutMs) : new AbortController().signal;
        const outcome = await this.sender.send(this.turn, "", clearSignal);
        if (outcome !== "ok") this.sender.warnClearFailed(this.turn.channelId, this.turn.threadId, outcome);
      }
    })();
  }

  private pump(): void {
    if (this.closed || this.pausedWrites > 0 || this.inFlight || this.cancelTimer || !this.next) return;
    if (this.next === this.current) {
      this.next = undefined;
      return;
    }
    const wait = this.nextAt - performance.now();
    if (wait > 0) {
      this.cancelTimer = startTimer(wait, () => {
        this.cancelTimer = undefined;
        this.pump();
      });
      return;
    }
    const status = this.next;
    this.next = undefined;
    this.nextAt = performance.now() + this.turn.cfg.threadStatusThrottleMs;
    this.launch(status);
  }

  private launch(status: string): void {
    const { signal, cfg } = this.turn;
    if (signal.aborted || !this.sender.supports(this.turn.token)) return;
    this.current = status;
    this.inFlight = this.sender.send(this.turn, status, withTimeoutSignal(cfg.threadStatusTimeoutMs, signal)).then((outcome) => {
      if (outcome !== "rejected") this.shown = true;
      if (outcome !== "ok") this.current = undefined;
      this.inFlight = undefined;
      this.pump();
    });
  }
}
