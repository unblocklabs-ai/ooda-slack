import { randomUUID } from "node:crypto";
import { SlackPostUncertainError } from "./outbound.js";

type SlotState =
  | { kind: "empty"; operationId?: string }
  | { kind: "creating" }
  | { kind: "posted"; ts: string; text?: string }
  | { kind: "uncertain" };

/** One logical Slack message. The owner serializes renders and deletes. */
export class SlackMessageSlot {
  private state: SlotState = { kind: "empty" };

  get empty(): boolean { return this.state.kind === "empty"; }
  get uncertain(): boolean { return this.state.kind === "uncertain"; }

  async render(text: string, delivery: {
    post(operationId: string): Promise<string>;
    update(ts: string): Promise<void>;
  }, knownTs?: string | null): Promise<string | undefined> {
    if (this.state.kind === "empty" && knownTs) this.state = { kind: "posted", ts: knownTs };
    if (this.state.kind === "posted") {
      if (this.state.text !== text) {
        await delivery.update(this.state.ts);
        this.state.text = text;
      }
      return;
    }
    if (this.state.kind !== "empty") return;

    const operationId = this.state.operationId ?? randomUUID();
    this.state = { kind: "creating" };
    try {
      const ts = await delivery.post(operationId);
      this.state = { kind: "posted", ts, text };
      return ts;
    } catch (error) {
      this.state = error instanceof SlackPostUncertainError ? { kind: "uncertain" } : { kind: "empty", operationId };
      throw error;
    }
  }

  async delete(remove: (ts: string) => Promise<void>): Promise<void> {
    if (this.state.kind !== "posted") return;
    await remove(this.state.ts);
    this.state = { kind: "empty" };
  }
}
