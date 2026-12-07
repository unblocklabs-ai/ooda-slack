import { AsyncLocalStorage } from "node:async_hooks";
import type { WebClient } from "@slack/web-api";
import type { MediumDeliveryTarget, OodaHostContext } from "@unblocklabs/ooda-sdk";
import { raceAbort } from "@unblocklabs/ooda-sdk";
import { formatSlackText } from "./mrkdwn.js";
import { beginSlackWrite, isDefiniteCreateRejection, postClient, postSlack, recordSlackReceipt, withSlackRateLimit, writeSlack, type DeliverySource, type SlackOutboundIntent, type SlackPosting } from "./outbound.js";

export type SlackWriteClients = SlackPosting & { web: WebClient };
type CreateOutcome = "confirmed" | "rejected" | "uncertain";
export type ReplyTargetClaim = { target: MediumDeliveryTarget; settle?: (outcome: CreateOutcome) => void };

const requestSignal = new AsyncLocalStorage<AbortSignal | undefined>();

/** A logical reply uses one set of clients, policy and destination for every write. */
export class ReplyWriter {
  private readonly source: DeliverySource;
  private readonly earlyCreates = new Map<string, SlackOutboundIntent>();
  private readonly writeClient: WebClient;
  private target?: MediumDeliveryTarget;
  private claim?: ReplyTargetClaim;

  constructor(
    private readonly host: OodaHostContext,
    private readonly snapshot: SlackWriteClients & { target: MediumDeliveryTarget; accountId: string },
    sessionId: string,
    private readonly claimThread: (target: MediumDeliveryTarget) => ReplyTargetClaim,
    private readonly onVisibleWrite: () => void,
  ) {
    this.source = { sessionId };
    this.writeClient = postClient(snapshot.postWeb.token, () => requestSignal.getStore());
    if (snapshot.target.accountId && snapshot.target.accountId !== snapshot.accountId) {
      throw new Error("Slack target belongs to a different account");
    }
  }

  get config() { return this.snapshot.cfg; }
  get shutdownSignal() { return this.snapshot.signal; }

  private async usingSignal<T>(signal: AbortSignal | undefined, call: () => Promise<T>): Promise<T> {
    if (signal?.aborted) throw new DOMException("Aborted", "AbortError");
    return requestSignal.run(signal, call);
  }

  streamWrite<T>(signal: AbortSignal | undefined, call: () => Promise<T>): Promise<T> {
    return this.usingSignal(signal, () => raceAbort(call(), signal));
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
    return this.target = { ...this.claim.target, accountId: this.snapshot.accountId };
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
      || this.config.progressCards || !this.snapshot.target.threadId) return;
    const target = this.destination();
    if (!target.threadId) return;
    const streamer = this.writeClient.chatStream({
      channel: target.channelId, thread_ts: target.threadId,
      recipient_team_id: recipient.teamId, recipient_user_id: recipient.userId,
      buffer_size: this.config.streamBufferSize || undefined,
    });
    return { streamer, record: beginSlackWrite(this.host, this.source, target, "post") };
  }

  async post(text: string, operationId: string, signal: AbortSignal): Promise<string> {
    const source = this.source;
    const posting = { postWeb: this.writeClient, cfg: this.config, signal };
    const result = await this.usingSignal(signal, () => postSlack(this.host, posting, this.destination(), text, undefined, {
      sessionId: source.sessionId,
      operationId,
      // The HTTP response can arrive on either side of dispatch returning.
      get runId() { return source.runId; },
      rememberIntent: (intent) => {
        if (intent.runId === undefined) this.earlyCreates.set(operationId, intent);
      },
    }, undefined, signal)).catch((error: unknown) => {
      this.settleCreate(isDefiniteCreateRejection(error) ? "rejected" : "uncertain");
      throw error;
    });
    this.confirmVisible();
    return result.ts!;
  }

  async update(ts: string, text: string, signal: AbortSignal, retryRateLimit = false): Promise<void> {
    const target = this.destination();
    const send = () => this.writeClient.chat.update({ channel: target.channelId, ts, text });
    await this.usingSignal(signal, () => writeSlack(this.host, undefined, target, "update", () => retryRateLimit
      ? withSlackRateLimit(send, this.config.rateLimitMaxWaitMs, this.config.rateLimitMaxAttempts, signal, signal)
      : send(), ts, retryRateLimit ? undefined : signal));
    this.confirmVisible();
  }

  async stopBrokenStream(ts: string, signal?: AbortSignal): Promise<void> {
    const target = this.destination();
    // ChatStreamer.stop() flushes its failed append buffer, which we are replacing in full.
    const response = await this.streamWrite(signal, () => this.writeClient.chat.stopStream({ channel: target.channelId, ts }));
    if (!response.ok) throw new Error(response.error ?? "Slack stopStream failed");
  }

  async delete(ts: string, signal: AbortSignal): Promise<void> {
    const target = this.destination();
    await this.usingSignal(signal, () => writeSlack(this.host, undefined, target, "delete", () =>
      this.writeClient.chat.delete({ channel: target.channelId, ts }), ts, signal));
  }

  confirmVisible(): void {
    this.settleCreate("confirmed");
    this.onVisibleWrite();
  }

  warn(error: unknown): void {
    this.host.logger.warn("Slack streaming reply write failed", { error: error instanceof Error ? error.message : String(error) });
  }

  warnSkippedFinal(segment: number): void {
    this.host.logger.warn("Slack skipped final render for an unconfirmed message", { ...this.source, segment });
  }
}
