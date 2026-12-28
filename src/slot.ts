import { randomUUID } from "node:crypto";
import { isDefiniteCreateRejection, isGoneMessage, isLostMessage, slackError, SlackPostUncertainError } from "./outbound.js";

/** Edits can no longer land. Unless the code proves that the message is gone, Slack still shows it. */
type Lost = { kind: "lost"; ts: string; code: string };
type Uncertain = { kind: "uncertain"; operationId: string };

type SlotState =
  | { kind: "empty" }
  | { kind: "creating"; operationId: string }
  | { kind: "posted"; ts: string; text?: string; unconfirmedEdit?: true }
  | Lost
  | Uncertain;

type SlotRender = { kind: "created" | "posted"; ts: string } | { kind: "deferred" } | Lost | Uncertain;

/** One logical Slack message. The owner serializes renders and deletes. */
export class SlackMessageSlot {
  private state: SlotState = { kind: "empty" };
  private readonly operationId?: string;

  /** An owner-supplied operation ID makes creates durable; the rest resumes what an earlier attempt left. */
  constructor(seed: { operationId?: string; ts?: string; uncertain?: boolean; uneditable?: boolean } = {}) {
    this.operationId = seed.operationId;
    if (seed.ts && seed.uneditable) this.state = { kind: "lost", ts: seed.ts, code: "cant_update_message" };
    else if (seed.ts) this.state = { kind: "posted", ts: seed.ts };
    else if (seed.uncertain) this.state = { kind: "uncertain", operationId: seed.operationId ?? randomUUID() };
  }

  get empty(): boolean { return this.state.kind === "empty"; }
  get uncertain(): boolean { return this.state.kind === "uncertain"; }
  get unconfirmedEdit(): boolean { return this.state.kind === "posted" && this.state.unconfirmedEdit === true; }

  async render(text: string, delivery: {
    post(operationId: string): Promise<string>;
    update(ts: string): Promise<void>;
    replaceLost?: boolean;
  }, knownTs?: string | null): Promise<SlotRender> {
    if (this.state.kind === "empty" && knownTs) this.state = { kind: "posted", ts: knownTs };
    const state = this.state;
    if (state.kind === "creating") return { kind: "deferred" };
    if (state.kind === "uncertain") return state;
    if (state.kind === "posted") {
      if (state.text !== text) {
        try {
          await delivery.update(state.ts);
        } catch (error) {
          const code = slackError(error);
          if (code && isLostMessage(code)) return this.state = { kind: "lost", ts: state.ts, code };
          if (!isDefiniteCreateRejection(error)) {
            state.text = undefined;
            state.unconfirmedEdit = true;
          }
          throw error;
        }
        state.text = text;
      }
      return { kind: "posted", ts: state.ts };
    }
    if (state.kind === "lost" && !delivery.replaceLost) return state;

    // A definite rejection frees the slot; the next create may claim a different thread.
    const operationId = this.operationId ?? randomUUID();
    this.state = { kind: "creating", operationId };
    try {
      const ts = await delivery.post(operationId);
      this.state = { kind: "posted", ts, text };
      return { kind: "created", ts };
    } catch (error) {
      const uncertain = error instanceof SlackPostUncertainError || (error instanceof Error && error.name === "AbortError");
      this.state = uncertain ? { kind: "uncertain", operationId } : { kind: "empty" };
      throw error;
    }
  }

  async delete(remove: (ts: string) => Promise<void>): Promise<void> {
    if (this.state.kind !== "posted" && !(this.state.kind === "lost" && !isGoneMessage(this.state.code))) return;
    try {
      await remove(this.state.ts);
    } catch (error) {
      if (slackError(error) !== "message_not_found") throw error;
    }
    this.state = { kind: "empty" };
  }
}
