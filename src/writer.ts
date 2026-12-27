import type { MediumDeliveryTarget, OodaHostContext } from "@unblocklabs/ooda-sdk";
import { raceAbort } from "@unblocklabs/ooda-sdk";
import { formatSlackText } from "./mrkdwn.js";
import { assertSlackAccount, beginSlackWrite, createSignalClient, isDefiniteCreateRejection, postSlack, recordSlackReceipt, withSlackRateLimit, writeSlack, type DeliverySource, type SlackOutboundIntent, type SlackPosting } from "./outbound.js";
import type { WriteAttemptOutcome } from "./status.js";

type CreateOutcome = "confirmed" | "rejected" | "uncertain";
export type ReplyTargetClaim = { target: MediumDeliveryTarget; settle?: (outcome: CreateOutcome) => void };

/** A logical reply uses one set of clients, policy and destination for every write. */
export class ReplyWriter {
  private readonly source: DeliverySource;
  private readonly earlyCreates = new Map<string, SlackOutboundIntent>();
  private readonly writeClient = createSignalClient();
  private target?: MediumDeliveryTarget;
  private claim?: ReplyTargetClaim;

  constructor(
    private readonly host: OodaHostContext,
    private readonly snapshot: SlackPosting & { target: MediumDeliveryTarget },
    sessionId: string,
    private readonly claimThread: (target: MediumDeliveryTarget) => ReplyTargetClaim,
    private readonly onVisibleWrite: (target: MediumDeliveryTarget) => void,
    private readonly onBeginWrite?: (target: MediumDeliveryTarget) => (outcome: WriteAttemptOutcome) => void,
  ) {
    this.source = { sessionId };
    assertSlackAccount(snapshot.target, snapshot.cfg.accountId);
  }

  get config() { return this.snapshot.cfg; }
  get shutdownSignal() { return this.snapshot.signal; }
  private get token() { return this.snapshot.postWeb.token; }

  streamWrite<T>(signal: AbortSignal | undefined, call: () => Promise<T>): Promise<T> {
    return this.writeClient.run(this.token, signal, () => raceAbort(call(), signal));
  }
  setRunId(runId: string): void {
    this.source.runId = runId;
    for (const intent of this.earlyCreates.values()) recordSlackReceipt(this.host, { ...intent, runId });
    this.earlyCreates.clear();
  }

  private destination(): MediumDeliveryTarget {
    // A message tool may use the first implicit threaded reply before we write.
    if (this.target) return this.target;
    this.claim = this.claimThread(this.snapshot.target);
    return this.target = { ...this.claim.target, accountId: this.config.accountId };
  }

  settleCreate(outcome: CreateOutcome): void {
    if (!this.claim) return;
    this.claim.settle?.(outcome);
    this.claim = undefined;
    if (outcome === "rejected") this.target = undefined;
  }

  format(text: string): string { return formatSlackText(text, this.config.formatMrkdwn); }

  startStream(recipient: { teamId?: string; userId?: string }) {
    if (!recipient.teamId || !recipient.userId || !this.config.nativeStreaming || !this.config.streamEdits
      || !this.snapshot.target.threadId) return;
    const target = this.destination();
    if (!target.threadId) return;
    const streamer = this.writeClient.client(this.token).chatStream({
      channel: target.channelId, thread_ts: target.threadId,
      recipient_team_id: recipient.teamId, recipient_user_id: recipient.userId,
      buffer_size: this.config.streamBufferSize || undefined,
    });
    return { streamer, record: beginSlackWrite(this.host, this.source, target, "post", undefined, { hasText: true }) };
  }

  beginWrite(): (outcome: WriteAttemptOutcome) => void {
    return this.onBeginWrite?.(this.destination()) ?? (() => {});
  }

  async post(text: string, operationId: string, signal: AbortSignal): Promise<string> {
    const source = this.source;
    const target = this.destination();
    const endWrite = this.onBeginWrite?.(target);
    const result = await this.writeClient.run(this.token, signal, (postWeb) =>
      postSlack(this.host, { ...this.snapshot, postWeb, signal }, target, text, undefined, {
        sessionId: source.sessionId,
        operationId,
        // The HTTP response can arrive on either side of dispatch returning.
        get runId() { return source.runId; },
        rememberIntent: (intent) => {
          if (intent.runId === undefined) this.earlyCreates.set(operationId, intent);
        },
      }, undefined, signal)).catch((error: unknown) => {
        const rejected = isDefiniteCreateRejection(error);
        endWrite?.(rejected ? "noop" : "uncertain");
        this.settleCreate(rejected ? "rejected" : "uncertain");
        throw error;
      });
    endWrite?.("sent");
    this.confirmVisible();
    return result.ts!;
  }

  async update(ts: string, text: string, signal: AbortSignal, retryRateLimit = false): Promise<void> {
    const target = this.destination();
    await this.writeClient.run(this.token, signal, (web) => {
      const send = () => web.chat.update({ channel: target.channelId, ts, text });
      return writeSlack(this.host, undefined, target, "update", () => retryRateLimit
        ? withSlackRateLimit(send, this.config.rateLimitMaxWaitMs, this.config.rateLimitMaxAttempts, signal, signal)
        : send(), ts, retryRateLimit ? undefined : signal);
    });
    this.confirmVisible();
  }

  async stopBrokenStream(ts: string, signal?: AbortSignal): Promise<void> {
    const target = this.destination();
    // ChatStreamer.stop() flushes its failed append buffer, which we are replacing in full.
    const response = await this.writeClient.run(this.token, signal, (web) =>
      raceAbort(web.chat.stopStream({ channel: target.channelId, ts }), signal));
    if (!response.ok) throw new Error(response.error ?? "Slack stopStream failed");
  }

  async delete(ts: string, signal: AbortSignal): Promise<void> {
    const target = this.destination();
    await this.writeClient.run(this.token, signal, (web) =>
      writeSlack(this.host, undefined, target, "delete", () =>
        web.chat.delete({ channel: target.channelId, ts }), ts, signal));
  }

  confirmVisible(): void {
    this.settleCreate("confirmed");
    this.onVisibleWrite(this.destination());
  }

  warn(error: unknown): void {
    this.host.logger.warn("Slack streaming reply write failed", { error: error instanceof Error ? error.message : String(error) });
  }

  warnSkippedFinal(segment: number): void {
    this.host.logger.warn("Slack skipped final render for an unconfirmed message", { ...this.source, segment });
  }
}
