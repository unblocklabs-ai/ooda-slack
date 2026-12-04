import type { WebClient } from "@slack/web-api";
import type { MediumDeliveryTarget, OodaHostContext } from "@unblocklabs/ooda-sdk";
import { formatSlackText } from "./mrkdwn.js";
import { beginSlackWrite, postSlack, recordSlackReceipt, writeSlack, type DeliverySource, type SlackOutboundIntent, type SlackPosting } from "./outbound.js";

export type SlackWriteClients = SlackPosting & { web: WebClient };

/** A logical reply uses one set of clients, policy and destination for every write. */
export class ReplyWriter {
  private readonly source: DeliverySource;
  private readonly earlyCreates = new Map<string, SlackOutboundIntent>();
  private target?: MediumDeliveryTarget;

  constructor(
    private readonly host: OodaHostContext,
    private readonly snapshot: SlackWriteClients & { target: MediumDeliveryTarget; accountId: string },
    sessionId: string,
    private readonly claimThread: (target: MediumDeliveryTarget) => MediumDeliveryTarget,
    private readonly onVisibleWrite: () => void,
  ) {
    this.source = { sessionId };
    if (snapshot.target.accountId && snapshot.target.accountId !== snapshot.accountId) {
      throw new Error("Slack target belongs to a different account");
    }
  }

  get config() { return this.snapshot.cfg; }
  setRunId(runId: string): void {
    this.source.runId = runId;
    for (const intent of this.earlyCreates.values()) recordSlackReceipt(this.host, { ...intent, runId });
    this.earlyCreates.clear();
  }

  private destination(): MediumDeliveryTarget {
    // A message tool may use the first implicit threaded reply before we write.
    return this.target ??= { ...this.claimThread(this.snapshot.target), accountId: this.snapshot.accountId };
  }

  format(text: string): string { return formatSlackText(text, this.config.formatMrkdwn); }

  startStream(recipient: { teamId?: string; userId?: string }) {
    if (!this.config.nativeStreaming || !this.config.streamEdits || this.config.progressCards || !this.snapshot.target.threadId) return;
    const target = this.destination();
    if (!target.threadId) return;
    const streamer = this.snapshot.postWeb.chatStream({
      channel: target.channelId, thread_ts: target.threadId,
      recipient_team_id: recipient.teamId, recipient_user_id: recipient.userId,
      buffer_size: this.config.streamBufferSize || undefined,
    });
    return { streamer, record: beginSlackWrite(this.host, this.source, target, "post") };
  }

  async post(text: string, operationId: string): Promise<string> {
    const source = this.source;
    const result = await postSlack(this.host, this.snapshot, this.destination(), text, undefined, {
      sessionId: source.sessionId,
      operationId,
      // The HTTP response can arrive on either side of dispatch returning.
      get runId() { return source.runId; },
      rememberIntent: (intent) => {
        if (intent.runId === undefined) this.earlyCreates.set(operationId, intent);
      },
    });
    this.confirmVisible();
    return result.ts!;
  }

  async update(ts: string, text: string): Promise<void> {
    const target = this.destination();
    await writeSlack(this.host, undefined, target, "update", () =>
      this.snapshot.web.chat.update({ channel: target.channelId, ts, text }), ts);
    this.confirmVisible();
  }

  async delete(ts: string): Promise<void> {
    const target = this.destination();
    await writeSlack(this.host, undefined, target, "delete", () =>
      this.snapshot.web.chat.delete({ channel: target.channelId, ts }), ts);
  }

  confirmVisible(): void { this.onVisibleWrite(); }

  warn(error: unknown): void {
    this.host.logger.warn("Slack streaming reply write failed", { error: error instanceof Error ? error.message : String(error) });
  }

  warnSkippedFinal(segment: number): void {
    this.host.logger.warn("Slack skipped final render for an unconfirmed message", { ...this.source, segment });
  }
}
