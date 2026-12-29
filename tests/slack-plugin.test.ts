import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { once } from "node:events";
import fs, { mkdir, mkdtemp, readdir, readFile, rm, symlink, utimes, writeFile } from "node:fs/promises";
import { createServer, type RequestListener } from "node:http";
import { text as readStreamText } from "node:stream/consumers";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import test, { type TestContext } from "node:test";
import { SocketModeClient } from "@slack/socket-mode";
import { ErrorCode, WebClient, type WebAPICallResult, type WebAPIRateLimitedError } from "@slack/web-api";
import { MAX_TIMER_MS, turnReplyOperationId } from "@unblocklabs/ooda-sdk";
import type {
  CanonicalEvent, ChildLifecycleEvent, ChildRunInfo, DispatchAcceptedTurnInput, IngestMessageInput, OodaHostContext,
  OodaMedium, OodaTool, OutboundIntentRecord, PendingIngressDispatch, RunnerTurnResult, SessionRecord, SignalInput, ToolCallContext, WakeContributor,
} from "@unblocklabs/ooda-sdk";
import plugin, { classifySlackEvent, markdownToSlack, normalizeSlackConfig, type SlackDirectory } from "@unblocklabs/ooda-slack";
import { ambientSlackEvent } from "../dist/classify.js";
import { isConnectFailure } from "../dist/outbound.js";
import { SlackMessageSlot } from "../dist/slot.js";

// Fake servers and call-order assertions below enumerate exact API calls, so thread status tests opt in.
const config = { appToken: "xapp-fixture", botToken: "xoxb-fixture", dmPolicy: "open", groupPolicy: "open", requireMention: false, allowSilentReply: false, labelSenders: false, threadStatus: false };
const stateDir = fileURLToPath(new URL("../dist/", import.meta.url));
const event = (ts = "1725550000.000001", overrides: Record<string, unknown> = {}) => ({
  type: "message", channel: "C123", ts, user: "U123", text: "hello", ...overrides,
});

function done(input: DispatchAcceptedTurnInput, text = ""): RunnerTurnResult {
  return { sessionId: input.sessionId, runId: "run-1", runner: "fixture", model: "fixture", durationMs: 0, text };
}

async function until(condition: () => unknown): Promise<void> {
  const deadline = Date.now() + 1500;
  while (!condition()) {
    assert.ok(Date.now() < deadline, "timed out waiting for Slack/plugin action");
    await delay(2);
  }
}

function gate() {
  return Promise.withResolvers<void>();
}

function slackPlatformError(error: string) {
  return Object.assign(new Error(`An API error occurred: ${error}`), { code: ErrorCode.PlatformError, data: { ok: false, error } });
}

async function slackServer(t: TestContext, listener: RequestListener): Promise<URL> {
  const server = createServer(listener).listen(0, "127.0.0.1");
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  await once(server, "listening");
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return new URL(`http://127.0.0.1:${address.port}/api/`);
}

function fixture(t: TestContext, settings: Record<string, unknown> = {}, withCapabilities = false, slackApiUrl?: URL, sdkMinorVersion = 13) {
  const log: string[] = [];
  const warnings: string[] = [];
  const committed = new Map<string, IngestMessageInput>();
  const receipts = new Map<string, string>();
  const dispatches: Array<DispatchAcceptedTurnInput & { cleanUserText?: string }> = [];
  const capabilities = new Map<string, unknown>();
  const running = new Set<string>();
  const steers: [string, string][] = [];
  const intents: Parameters<OodaHostContext["recordOutboundIntent"]>[0][] = [];
  const calls: { method: string; args: Record<string, unknown>; at: number; token?: string; client?: WebClient }[] = [];
  const messages = new Map<string, string>();
  const cardIds = new Map<string, string>();
  const parentSessions = new Map<string, Pick<SessionRecord, "lane" | "sessionKey">>();
  const childListeners = new Set<(event: ChildLifecycleEvent) => void | Promise<void>>();
  const controls = {
    beforeCommit: (_input: IngestMessageInput) => {},
    beforeDispatch: (_input: DispatchAcceptedTurnInput): Promise<void> | undefined => undefined,
    dispatch: async (input: DispatchAcceptedTurnInput) => done(input),
    steer: (_text: string) => false,
    slack: async (_method: string, _args: Record<string, unknown>): Promise<WebAPICallResult | undefined> => undefined,
  };
  let socket: SocketModeClient | undefined;
  let connects = 0;
  let disconnects = 0;
  t.mock.method(SocketModeClient.prototype, "start", async function (this: SocketModeClient) {
    socket = this;
    connects++;
    return { ok: true };
  });
  t.mock.method(SocketModeClient.prototype, "disconnect", async () => { disconnects++; });
  const apiCall = WebClient.prototype.apiCall;
  t.mock.method(WebClient.prototype, "apiCall", async function (this: WebClient, method: string, args: Record<string, unknown> = {}) {
    calls.push({ method, args, at: Date.now(), token: this.token, client: this });
    log.push(method);
    if ("markdown_text" in args) {
      assert.ok(!("text" in args) && !("blocks" in args), "Slack rejects markdown_text alongside text or blocks");
    }
    if (slackApiUrl) return apiCall.call(this, new URL(method, slackApiUrl).href, args);
    const override = await controls.slack(method, args);
    if (override) return override;
    switch (method) {
      case "auth.test": return { ok: true, user_id: "UBOT", bot_id: "BSELF", team_id: "TWORKSPACE" };
      case "users.info": return { ok: true, user: { id: args.user, team_id: "TWORKSPACE", profile: { display_name: "  Avery  Lee " } } };
      case "users.list": return { ok: true, members: [{ id: "U123" }] };
      case "chat.postMessage": {
        const ts = `post-${calls.length}`;
        messages.set(ts, String(args.markdown_text ?? args.text));
        return { ok: true, ts };
      }
      case "chat.update": {
        assert.ok(messages.has(String(args.ts)), "cannot update before creation");
        messages.set(String(args.ts), String(args.markdown_text ?? args.text));
        return { ok: true, ts: args.ts };
      }
      case "chat.delete":
        assert.ok(messages.delete(String(args.ts)), "cannot delete a missing message");
        return { ok: true, ts: args.ts };
      case "reactions.add": case "reactions.remove": case "assistant.threads.setStatus": return { ok: true };
      case "reactions.get": return { ok: true, message: { reactions: [{ name: "eyes" }] } };
      case "conversations.history": return { ok: true, messages: [{ text: "history" }] };
      case "conversations.replies": return { ok: true, messages: [{ text: "thread" }] };
      case "conversations.open": return { ok: true, channel: { id: "D123" } };
      case "files.info": return { ok: true, file: { url_private: "https://files.slack.com/a/file.txt" } };
      default: throw new Error(`Unexpected Web API call: ${method}`);
    }
  });
  t.mock.method(WebClient.prototype, "filesUploadV2", async function (this: WebClient, args: Record<string, unknown>) {
    calls.push({ method: "files.uploadV2", args, at: Date.now(), token: this.token });
    assert.ok((await readFile(String(args.file))).length > 0);
    return { ok: true, files: [{ ok: true, files: [{ id: "NEWFILE" }] }] };
  });

  const noop = () => {};
  const missing = () => { throw new Error("Unexpected host call"); };
  const eventsSince = ({ sessionId }: { sessionId?: string }): CanonicalEvent[] =>
    [...committed].flatMap(([eventKey, item], seq) => {
      const id = `session:${item.sessionKey}`;
      if (sessionId && id !== sessionId) return [];
      return [{
        sessionId: id, eventId: receipts.get(eventKey)!, seq, parentEventId: null, runId: null,
        kind: "user", role: "user", senderId: item.principal.userId ?? null, senderName: null,
        trustTier: "external_untrusted", visibility: { display: item.displayText ?? item.prompt },
        payload: { principal: item.principal }, occurredAt: 0, observedAt: 0, idempotencyKey: eventKey,
      }];
    });
  const host: OodaHostContext = {
    agentId: "agent", agentName: "Agent", workspace: stateDir, stateDir, timezone: "UTC", sdkApiVersion: 1,
    sdkMinorVersion,
    ...{
      agent: "agent", configPath: "", capability: missing, registerRpc: missing,
      registerCapability: (name: string, value: unknown) => { capabilities.set(name, value); },
    },
    defaults: { thinkingLevel: "off", autoApproveRunnerPrompts: false, claudeIdleTimeoutSec: 0 },
    pluginConfig: { ...config, ...settings },
    logger: { debug: noop, info: noop, warn: (text) => warnings.push(text), error: (text) => warnings.push(text) },
    transcripts: {
      ...{ dbPath: "", readerModuleUrl: "", eventsSince },
      listOutboundIntents: () => intents.toReversed().map(({ operationId, sessionId, runId, medium, target, status, platformReceipt }) => ({
        intentId: operationId, sessionId, runId: runId ?? "", medium, target: target.channelId, status,
        externalId: typeof platformReceipt?.messageId === "string" ? platformReceipt.messageId : undefined, createdAt: 0, updatedAt: 0,
      })),
      agentId: "agent", listSessions: missing,
      getSession: (sessionId) => {
        const session = parentSessions.get(sessionId);
        return session ? {
          sessionId, conversationId: "conversation", parentSessionId: null, activeLeafEventId: null, rewriteGeneration: "0",
          status: "active", title: null, createdAt: 0, updatedAt: 0, ...session,
        } : null;
      },
      readActiveBranch: (sessionId) => {
        const session = host.transcripts.getSessionByKey(sessionId.slice("session:".length));
        const events = eventsSince({ sessionId });
        return session ? {
          session, events, maxSeq: events.length, rewriteGeneration: "0",
          conversation: {
            conversationId: session.conversationId, medium: "slack", accountId: null, chatType: "channel",
            nativeChannelId: null, nativePeerId: null, threadId: null, label: null, createdAt: 0, updatedAt: 0,
          },
        } : null;
      },
      readVisibleDelta: missing, onCommitted: missing,
      getSessionByKey: (key: string) => [...committed.values()].some((item) => item.sessionKey === key)
        ? {
            sessionId: `session:${key}`, sessionKey: key, conversationId: "conversation", lane: "user",
            parentSessionId: null, activeLeafEventId: null, rewriteGeneration: "0", status: "active",
            title: null, createdAt: 0, updatedAt: 0,
          }
        : null,
      getConversation: () => null,
    },
    children: {
      onEvent: (handler) => { childListeners.add(handler); return () => { childListeners.delete(handler); }; },
      setCardMessageId: (id, ts) => { cardIds.set(id, ts); },
    },
    commitIngress(input) {
      controls.beforeCommit(input);
      const accepted = !committed.has(input.eventKey);
      if (accepted) {
        committed.set(input.eventKey, input);
        receipts.set(input.eventKey, `receipt-${committed.size}`);
      }
      log.push(accepted ? "commit" : "duplicate");
      return { accepted, sessionId: `session:${input.sessionKey}`, conversationId: "conversation", eventId: receipts.get(input.eventKey) };
    },
    async dispatchTurn(input) {
      log.push("dispatch");
      dispatches.push(input);
      const pending = controls.beforeDispatch(input);
      if (pending) await pending;
      running.add(input.sessionId);
      try { return await controls.dispatch(input); } finally { running.delete(input.sessionId); }
    },
    isSessionRunning: (id) => running.has(id),
    async steerSession(id, text) { steers.push([id, text]); return controls.steer(text); },
    abortSession: missing, executeTool: missing, listTools: missing,
    recordOutboundIntent: (intent) => { intents.push(intent); log.push(`intent:${intent.status}`); },
  };
  // A legacy host omits the method even when tests compile against SDK 1.4.
  if (!withCapabilities) {
    Reflect.deleteProperty(host, "registerCapability");
    Reflect.deleteProperty(host.transcripts, "eventsSince");
  }
  const registered: OodaMedium[] = [];
  const contributors = new Map<string, WakeContributor>();
  const tools = new Map<string, OodaTool>();
  const setup = Promise.resolve(plugin.register({
    host, registerMedium: (medium) => registered.push(medium), registerTool: (tool) => tools.set(tool.name, tool),
    registerWakeContributor: (contributor) => contributors.set(contributor.id, contributor),
    registerRunner: missing, registerObservationSink: missing, registerService: missing,
  }));
  t.after(async () => { await setup; await registered[0]?.stop(); });

  function emit(payload = event(), failAck = false, retryNum?: number, body?: Record<string, unknown>) {
    assert.ok(socket);
    const acked = gate();
    socket.emit(payload.type, {
      event: payload,
      body,
      retry_num: retryNum,
      async ack() {
        log.push("ack");
        acked.resolve();
        if (failAck) throw new Error("socket closed");
      },
    });
    return acked.promise;
  }
  function tool(name: string, params: Record<string, unknown>, input = dispatches[0], overrides: Partial<ToolCallContext> = {}) {
    const ctx: ToolCallContext = {
      agentId: "agent", runId: "run-1", sessionId: input.sessionId, conversationId: "conversation",
      sessionKey: input.sessionKey, principal: input.principal, lane: "user", workspace: stateDir, ...overrides,
    };
    const registeredTool = tools.get(name);
    assert.ok(registeredTool);
    assert.equal(registeredTool.parameters.type, "object");
    return registeredTool.execute(params, ctx);
  }
  return {
    host, log, warnings, controls, committed, receipts, dispatches, running, steers, intents, calls, messages, cardIds, childListeners,
    contributors, parentSessions, tools,
    get directory() { return capabilities.get("slack.directory") as SlackDirectory | undefined; },
    emit, tool, get medium() { return registered[0]; }, get connects() { return connects; }, get disconnects() { return disconnects; },
    async start() { await setup; assert.equal(registered[0].id, "slack"); await registered[0].start(); log.length = 0; },
    async reload(next: Record<string, unknown>) {
      assert.ok(registered[0].onConfigReload);
      await registered[0].onConfigReload({ ...host.pluginConfig, ...next });
    },
  };
}

// Turn routing requires a mention, so plain channel chatter is ambient. `emit` replaces the recording bus.
function ambient(t: TestContext, observeAmbient?: Record<string, unknown>, settings: Record<string, unknown> = {}, emit?: () => never) {
  const f = fixture(t, { requireMention: true, observeAmbient, ...settings });
  const signals: SignalInput[] = [];
  Object.assign(f.host, { signals: { emit: emit ?? (async (input: SignalInput) => { signals.push(input); return { deduplicated: false }; }) } });
  // stop() drains tracked fire-and-forget work, so "nothing emitted" cannot race a late signal.
  return Object.assign(f, { signals, settle: () => f.medium.stop() });
}

test("ambient observation is off by default: no config change, no signal", async (t) => {
  assert.deepEqual(normalizeSlackConfig({}, stateDir).observeAmbient, { enabled: false, channels: [], storeText: false });
  const f = ambient(t);
  await f.start();
  await f.emit(event("1.0", { text: "plain chatter" }));
  await f.settle();
  assert.deepEqual(f.signals, []);
});

test("un-addressed channel and thread messages emit pointer-only ambient signals with stable dedupe keys", async (t) => {
  const f = ambient(t, { enabled: true });
  await f.start();
  const secret = "acquisition target is Initech";
  const root = "1725550000.000001";
  const reply = "1725550000.000002";
  const rootEvent = event(root, { text: secret, files: [{ id: "F1", name: `${secret}.pdf` }] });
  await f.emit(rootEvent);
  await f.emit(event(reply, { thread_ts: root, text: secret }));
  await f.emit(event("1725550000.000003", { text: "<@UBOT> hi" }));
  await f.emit(rootEvent, false, 1);
  await until(() => f.dispatches.length === 1 && f.signals.length === 3);
  await f.settle();
  const base = { source: "ooda-slack", kind: "message.ambient", key: "slack:C123", actor: "U123", summary: "Ambient Slack message", selfCaused: false };
  const scope = { medium: "slack", channelId: "C123" };
  const byTs = new Map(f.signals.map((signal) => [signal.pointer?.messageId, signal]));
  assert.deepEqual(byTs.get(root), {
    ...base, dedupeKey: `slack:default:C123:${root}`, ts: 1725550000000,
    audience: { scope: "channel", ...scope, accountId: "default" },
    pointer: { ...scope, messageId: root },
    payload: { channelId: "C123", ts: root, userId: "U123", chatType: "channel", hasFiles: true },
  });
  assert.deepEqual(byTs.get(reply), {
    ...base, dedupeKey: `slack:default:C123:${reply}`, ts: 1725550000000,
    audience: { scope: "channel", ...scope, accountId: "default", threadId: root },
    pointer: { ...scope, threadId: root, messageId: reply },
    payload: { channelId: "C123", threadTs: root, ts: reply, userId: "U123", chatType: "channel", hasFiles: false },
  });
  assert.deepEqual(f.signals.map(({ dedupeKey }) => dedupeKey).sort(),
    [`slack:default:C123:${root}`, `slack:default:C123:${root}`, `slack:default:C123:${reply}`]);
  assert.ok(!JSON.stringify(f.signals).includes("Initech"));
});

test("storeText adds the message text, and a non-empty channel list restricts observation", async (t) => {
  const f = ambient(t, { enabled: true, channels: ["C_OBS"], storeText: true });
  await f.start();
  await f.emit(event("1.0", { channel: "C123", text: "elsewhere" }));
  await f.emit(event("2.0", { channel: "C_OBS", text: "ship it Friday" }));
  await f.settle();
  assert.deepEqual(f.signals.map(({ pointer, payload }) => [pointer?.channelId, payload?.text]), [["C_OBS", "ship it Friday"]]);
});

test("ambient observation ignores self echoes, bots, edits, DMs and unverified Slack Connect senders", async (t) => {
  t.mock.method(console, "warn", () => {});
  const f = ambient(t, { enabled: true }, { dmPolicy: "allowlist", userLookupCacheMs: 0 });
  f.controls.slack = async (method, { user }) => {
    if (method !== "users.info") return;
    if (user === "UEXT") throw slackPlatformError("user_not_found");
    if (user === "UDIRBOT") return { ok: true, user: { id: user, is_bot: true } };
  };
  await f.start();
  const shared = { is_ext_shared_channel: true };
  await f.emit(event("1.0", { user: "UBOT" }));
  await f.emit(event("2.0", { user: undefined, bot_id: "BSELF", subtype: "bot_message" }));
  await f.emit(event("3.0", { user: undefined, bot_id: "BOTHER", subtype: "bot_message" }));
  await f.emit(event("4.0", { user: "UDIRBOT" }));
  await f.emit(event("5.0", { subtype: "message_changed" }));
  await f.emit(event("6.0", { channel: "D123", user: "UNLISTED" }));
  await f.emit(event("7.0", { user: "UEXT", team: "TWORKSPACE", source_team: "TWORKSPACE" }), false, 0, shared);
  await f.emit(event("8.0", { user: "UEXT", user_team: "TEXTERNAL" }), false, 0, shared);
  await f.settle();
  assert.deepEqual(f.signals.map(({ actor, pointer }) => [actor, pointer?.messageId]), [["UEXT", "8.0"]]);
  assert.equal(f.dispatches.length, 0);
});

for (const [name, emit] of [["absent", undefined], ["throwing", () => { throw new Error("bus down"); }]] as const) {
  test(`an ${name} Signal Bus never disrupts Socket Mode ingress`, async (t) => {
    const f = ambient(t, { enabled: true }, {}, emit);
    if (!emit) Reflect.deleteProperty(f.host, "signals");
    await f.start();
    await f.emit(event("1.0", { text: "plain chatter" }));
    await f.emit(event("2.0", { text: "<@UBOT> still here" }));
    await until(() => f.dispatches.length === 1);
    await f.settle();
    assert.deepEqual(f.warnings, emit ? ["Slack ambient signal could not be emitted"] : []);
  });
}

test("SDK 1.3 host without capability registration commits before ACK and dedupes message/app_mention", async (t) => {
  const f = fixture(t);
  await f.start();
  f.emit(event(undefined, { text: "<@UBOT> hello" }));
  f.emit(event(undefined, { type: "app_mention", text: "<@UBOT> hello" }));
  await until(() => f.log.filter((e) => e === "ack").length === 2);
  assert.deepEqual(f.log.filter((entry) => entry !== "users.info"), ["commit", "ack", "dispatch", "duplicate", "ack"]);
  assert.equal(f.dispatches[0].prompt, "<@UBOT> hello");
  assert.equal(f.dispatches[0].cleanUserText, "<@UBOT> hello");
  assert.equal(f.dispatches[0].sessionKey, "slack:channel:C123:thread:1725550000.000001");
  assert.equal(f.dispatches[0].principal.accountId, "default");
  assert.equal(f.dispatches[0].ingressEventId, f.receipts.get("slack:default:C123:1725550000.000001"));
  assert.deepEqual(f.committed.get("slack:default:C123:1725550000.000001")?.recoveryMeta, {
    firstReplyOnly: false, allowSilentReply: false, accountId: "default", channelId: "C123",
    threadId: "1725550000.000001", messageId: "1725550000.000001", cleanUserText: "<@UBOT> hello",
  });
});

test("Socket Mode attests sender facts without turning Slack Connect delivery teams into membership", async (t) => {
  const f = fixture(t, { allowBots: true, userLookupCacheMs: 0 });
  t.mock.method(console, "warn", () => {});
  const host = "TWORKSPACE";
  const external = "T_SAKARA";
  const member = { is_bot: false, is_restricted: false, is_ultra_restricted: false };
  let directoryUser: Record<string, unknown> | undefined;
  f.controls.slack = async (method, { user }) => {
    if (method !== "users.info") return;
    if (!directoryUser) throw slackPlatformError("user_not_found");
    return { ok: true, user: { id: user, ...directoryUser } };
  };
  await f.start();
  const cases = [
    { name: "local message uses the matching event team", shared: false, fields: { team: host }, directory: member,
      want: { workspaceId: host, isBot: false, isGuest: false } },
    { name: "local app mention uses the matching source team", shared: false, fields: { type: "app_mention", source_team: host }, directory: member,
      want: { workspaceId: host, isBot: false, isGuest: false } },
    { name: "shared message prefers user_team without claiming membership from a conflicting directory", shared: true,
      fields: { user_team: external, team: host, source_team: host }, directory: { ...member, team_id: host },
      want: { workspaceId: external, isBot: false, isGuest: undefined } },
    { name: "shared message with no home team fails closed", shared: true, fields: { team: host, source_team: host },
      want: { workspaceId: undefined, isBot: false, isGuest: undefined, senderVerified: false } },
    { name: "shared app mention can confirm home via users.info", shared: true, fields: { type: "app_mention", team: host },
      directory: { ...member, team_id: external }, want: { workspaceId: external, isBot: false, isGuest: false } },
    { name: "missing sharing flag cannot attest a sender from matching event teams or profile.team", fields: { team: host, source_team: host },
      directory: { profile: { team: host }, is_restricted: false }, want: { workspaceId: undefined, isBot: false, isGuest: undefined } },
    { name: "missing envelope cannot attest a sender from matching event teams", omitBody: true, fields: { team: host, source_team: host },
      directory: {}, want: { workspaceId: undefined, isBot: false, isGuest: undefined } },
    { name: "matching local event team does not attest membership after lookup failure", shared: false, fields: { team: host },
      want: { workspaceId: host, isBot: false, isGuest: undefined } },
    { name: "envelope team alone is not sender evidence", fields: {}, directory: {},
      want: { workspaceId: undefined, isBot: false, isGuest: undefined } },
    { name: "a directory record for a different user is not sender evidence", shared: true, fields: { team: host },
      directory: { ...member, id: "UOTHER", team_id: host }, want: { workspaceId: undefined, isBot: false, isGuest: undefined, senderVerified: false } },
    { name: "conflicting event teams cannot prove a local sender", shared: false, fields: { team: host, source_team: external }, directory: member,
      want: { workspaceId: undefined, isBot: false, isGuest: false } },
    { name: "fresh directory evidence identifies a restricted guest", fields: {}, directory: { ...member, team_id: host, is_restricted: true },
      want: { workspaceId: host, isBot: false, isGuest: true } },
    { name: "ultra-restricted user is a guest", fields: {}, directory: { ...member, team_id: host, is_ultra_restricted: true },
      want: { workspaceId: host, isBot: false, isGuest: true } },
    { name: "legacy bot message has a bot ID but no Slack user ID", fields: { user: undefined, bot_id: "BOTHER", subtype: "bot_message" },
      want: { userId: "BOTHER", workspaceId: undefined, isBot: true, isGuest: undefined } },
    { name: "bot_profile identifies a bot even with a user ID", fields: { bot_profile: { id: "BOTHER" } }, directory: member,
      want: { workspaceId: undefined, isBot: true, isGuest: false } },
    { name: "Slackbot remains a bot without a directory record or other bot markers", fields: { user: "USLACKBOT" },
      want: { userId: "USLACKBOT", workspaceId: undefined, isBot: true, isGuest: undefined } },
    { name: "users.info identifies a bot with no event bot markers", shared: false, fields: { team: host }, directory: { ...member, is_bot: true },
      want: { workspaceId: host, isBot: true, isGuest: false } },
  ];
  for (const [index, { name, shared, omitBody, fields, directory, want }] of cases.entries()) {
    await t.test(name, async () => {
      directoryUser = directory;
      const ts = `1725550010.${String(index).padStart(6, "0")}`;
      const payload = event(ts, { channel_type: "channel", event_ts: ts, text: "<@UBOT> hello", ...fields });
      await f.emit(payload, false, 0, omitBody ? undefined : {
        type: "event_callback", team_id: host, api_app_id: "A_FIXTURE", event: payload,
        event_id: `Ev${index}`, event_time: 1725550010,
        ...(shared === undefined ? {} : { is_ext_shared_channel: shared }),
        authorizations: [{ team_id: host, user_id: "UBOT", is_bot: true, is_enterprise_install: false }],
      });
      const expected = { userId: "U123", senderVerified: true, ...want };
      assert.partialDeepStrictEqual(f.committed.get(`slack:default:C123:${ts}`)?.principal, expected);
      await until(() => f.dispatches.some(({ principal }) => principal.messageId === ts));
      assert.partialDeepStrictEqual(f.dispatches.find(({ principal }) => principal.messageId === ts)?.principal, expected);
    });
  }
});

test("failed users.info preserves human ingress and is retried after the cache TTL", async (t) => {
  const f = fixture(t, { labelSenders: true });
  const warnings = t.mock.method(console, "warn", () => {});
  t.mock.timers.enable({ apis: ["Date"] });
  f.controls.slack = async (method) => {
    if (method === "users.info") throw slackPlatformError("missing_scope");
  };
  const lookups = () => f.calls.filter(({ method }) => method === "users.info").length;
  await f.start();
  await f.emit(event("1.0"));
  t.mock.timers.tick(299_999);
  await f.emit(event("2.0"));
  assert.equal(lookups(), 1);
  assert.equal(warnings.mock.callCount(), 1);
  assert.match(warnings.mock.calls[0].arguments.join(" "), /users\.info.*missing_scope/);
  t.mock.timers.tick(1);
  await f.emit(event("3.0"));
  assert.equal(lookups(), 2);
  await f.reload({ userLookupCacheMs: 0 });
  await f.emit(event("4.0"));
  await f.emit(event("5.0"));
  await f.medium.stop();
  assert.equal(lookups(), 4);
  assert.equal(warnings.mock.callCount(), 4);
  assert.equal(f.committed.size, 5);
  assert.equal(f.dispatches.length, 5);
  for (const { principal } of [...f.committed.values(), ...f.dispatches]) {
    assert.partialDeepStrictEqual(principal, { isBot: false, isGuest: undefined, userName: "U123" });
  }
});

test("a directory-confirmed bot is ACKed without commit when bots are disabled", async (t) => {
  const f = fixture(t);
  f.controls.slack = async (method, { user }) => method === "users.info"
    ? { ok: true, user: { id: user, is_bot: true } } : undefined;
  await f.start();
  await f.emit();
  assert.equal(f.committed.size, 0);
  assert.equal(f.dispatches.length, 0);
});

test("ingress dedupe separates accounts without changing the Slack session key", async (t) => {
  const f = fixture(t);
  await f.start();
  await f.emit(event("1.0"));
  await f.reload({ accountId: " work " });
  await f.emit(event("1.0"));
  await f.medium.stop();

  assert.deepEqual([...f.committed].map(([key, { principal }]) => [key, principal.accountId]), [
    ["slack:default:C123:1.0", "default"], ["slack:work:C123:1.0", "work"],
  ]);
  assert.deepEqual(f.dispatches.map(({ principal, sessionKey }) => [principal.accountId, sessionKey]), [
    ["default", "slack:channel:C123:thread:1.0"], ["work", "slack:channel:C123:thread:1.0"],
  ]);
});

test("upgrade ACKs legacy retries only for the account that committed them", async (t) => {
  const f = fixture(t);
  const sessionKey = "slack:channel:C123:thread:1.0";
  for (const [accountId, messageId] of [["default", "2.0"], ["work", "3.0"]]) {
    f.host.commitIngress({
      eventKey: `slack:C123:${messageId}`, sessionKey, prompt: "already executed",
      principal: { medium: "slack", accountId, chatType: "channel", channelId: "C123", threadId: "1.0", messageId },
    });
  }
  await f.start();
  await f.emit(event("2.0", { thread_ts: "1.0" }), false, 1);
  assert.equal(f.committed.size, 2);
  assert.equal(f.dispatches.length, 0);
  await f.reload({ accountId: "work" });
  await f.emit(event("3.0", { thread_ts: "1.0" }), false, 1);
  await f.emit(event("2.0", { thread_ts: "1.0" }), false, 1);
  await f.medium.stop();
  assert.equal(f.log.filter((entry) => entry === "ack").length, 3);
  assert.deepEqual(f.dispatches.map(({ principal }) => [principal.accountId, principal.messageId]), [["work", "2.0"]]);
  assert.deepEqual([...f.committed.keys()], ["slack:C123:2.0", "slack:C123:3.0", "slack:work:C123:2.0"]);
});

test("slack.directory lists pages of normalized users through the registered capability", async (t) => {
  const f = fixture(t, {}, true);
  const { directory } = f;
  assert.ok(directory);
  f.controls.slack = async (method, { cursor, limit }) => {
    assert.equal(method, "users.list");
    assert.equal(limit, cursor === undefined ? 200 : 1);
    if (cursor === undefined) return {
      ok: true, members: [{ id: "U123", team_id: "T1", name: "avery", real_name: "Avery Lee",
        is_bot: true, is_restricted: true, deleted: false, tz: "America/New_York", profile: {
          display_name: "Avery", email: "avery@example.test", title: "Engineer", phone: "private",
        } }], response_metadata: { next_cursor: "page2==" },
    };
    assert.equal(cursor, "page2==");
    return { ok: true, members: [{ id: "U456", deleted: true }, { id: "USLACKBOT", is_bot: false }], response_metadata: { next_cursor: "" } };
  };
  const page = await directory.listUsers();
  assert.deepEqual(page, { users: [{ id: "U123", teamId: "T1", name: "avery", realName: "Avery Lee",
    displayName: "Avery", email: "avery@example.test", isBot: true, isGuest: true, deleted: false, tz: "America/New_York", title: "Engineer" }], nextCursor: "page2==" });
  const last = await directory.listUsers({ cursor: page.nextCursor, limit: -1 });
  assert.equal(last.nextCursor, undefined);
  assert.deepEqual(last.users.map(({ id, isBot, deleted }) => ({ id, isBot, deleted })), [
    { id: "U456", isBot: undefined, deleted: true },
    { id: "USLACKBOT", isBot: true, deleted: false },
  ]);
});

test("slack.directory looks up one user, distinguishes missing users, and keeps credentials out of errors", async (t) => {
  const f = fixture(t, {}, true);
  const { directory } = f;
  assert.ok(directory);
  f.controls.slack = async (method, { user }) => {
    assert.equal(method, "users.info");
    if (user === "U123") return { ok: true, user: { id: user, profile: { real_name: "Avery Lee" } } };
    if (user === "UMISSING") throw slackPlatformError("user_not_found");
    if (user === "USCOPE") throw Object.assign(slackPlatformError("missing_scope"), { token: config.botToken });
    assert.equal(user, "UERROR");
    throw slackPlatformError(config.botToken);
  };
  const user = await directory.getUser("U123");
  assert.equal(user?.id, "U123");
  assert.equal(user.realName, "Avery Lee");
  assert.equal(await directory.getUser("UMISSING"), null);
  await assert.rejects(directory.getUser("USCOPE"), { message: "Slack users.info failed: missing_scope" });
  await assert.rejects(directory.getUser("UERROR"), (error: Error) => {
    assert.match(error.message, /users\.info failed/);
    assert.doesNotMatch(error.stack ?? "", /xoxb-fixture/);
    assert.doesNotMatch(JSON.stringify(error), /xoxb-fixture/);
    assert.equal(error.cause, undefined);
    return true;
  });
});

test("directory rate limiting does not retry or pause the shared read client, and token rotation reaches HTTP", async (t) => {
  let listed = 0;
  const listRequests: Array<[string | undefined, string | null]> = [];
  const url = await slackServer(t, async (req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url === "/api/auth.test") return res.end('{"ok":true,"user_id":"UBOT"}');
    if (req.url === "/api/users.info") return res.end('{"ok":true,"user":{"id":"U123","is_bot":false}}');
    if (req.url === "/api/conversations.history") return res.end('{"ok":true,"messages":[{"text":"history"}]}');
    assert.equal(req.url, "/api/users.list");
    const body = await readStreamText(req);
    listRequests.push([req.headers.authorization, new URLSearchParams(body).get("limit")]);
    if (++listed === 1) return res.writeHead(429, { "retry-after": "1" }).end('{"ok":false,"error":"ratelimited"}');
    return res.end('{"ok":false,"error":"invalid_cursor"}');
  });
  const f = fixture(t, { userToken: "xoxp-reads" }, true, url);
  const { directory } = f;
  assert.ok(directory);
  await f.start();
  await f.emit();
  const limited = assert.rejects(directory.listUsers(), { message: "Slack users.list failed: ratelimited" });
  void limited.catch(() => {});
  await until(() => listed > 0);
  const history = await f.tool("message", { action: "read" });
  assert.deepEqual(history.details?.messages, [{ text: "history" }]);
  await limited;
  assert.equal(listed, 1, "directory retried the rate-limited call");
  assert.notEqual(f.calls.find(({ method }) => method === "users.list")?.client,
    f.calls.find(({ method }) => method === "conversations.history")?.client);
  await f.reload({ userToken: "xoxp-rotated" });
  await assert.rejects(directory.listUsers({ cursor: "stale", limit: 1001 }), { message: "Slack users.list failed: invalid_cursor" });
  assert.deepEqual(listRequests, [["Bearer xoxp-reads", "200"], ["Bearer xoxp-rotated", "1000"]]);
});

test("caller abort and adapter stop close the corresponding directory HTTP requests", async (t) => {
  const open = new Set<string>();
  const closed = new Set<string>();
  const url = await slackServer(t, (req, res) => {
    if (req.url === "/api/auth.test") {
      res.setHeader("content-type", "application/json");
      return res.end('{"ok":true,"user_id":"UBOT"}');
    }
    const path = req.url!;
    open.add(path);
    res.once("close", () => closed.add(path));
  });
  const f = fixture(t, {}, true, url);
  const { directory } = f;
  assert.ok(directory);
  await f.start();
  await assert.rejects(directory.listUsers({ signal: AbortSignal.abort() }), { name: "AbortError" });
  assert.ok(!f.calls.some(({ method }) => method === "users.list"));
  const controller = new AbortController();
  const list = assert.rejects(directory.listUsers({ signal: controller.signal }), { name: "AbortError" });
  const user = assert.rejects(directory.getUser("U123"), { name: "AbortError" });
  void user.catch(() => {});
  await until(() => open.size === 2);
  controller.abort();
  await until(() => closed.has("/api/users.list"));
  await list;
  assert.ok(!closed.has("/api/users.info"), "caller abort cancelled an unrelated request");
  await f.medium.stop();
  await until(() => closed.has("/api/users.info"));
  await user;
});

test("startup recovers queued Slack ingress in sequence without re-ACKing or replying to a claim miss", async (t) => {
  const f = fixture(t, { accountId: "work" });
  const sessionKey = "slack:channel:C123:thread:1.0";
  const row = (seq: number, prompt: string): PendingIngressDispatch => ({
    seq, prompt, sessionKey, conversationId: "conversation", sessionId: `session:${sessionKey}`, eventId: `queued-${seq}`,
    principal: { medium: "slack", accountId: "work", chatType: "channel", userId: "U123", channelId: "C123", threadId: "1.0", messageId: `${seq}.0` },
    recoveryMeta: { firstReplyOnly: seq === 2, allowSilentReply: seq === 3,
      ...(seq === 2 && { cleanUserText: "reply" }), ...(seq === 3 && { cleanUserText: "" }) }, occurredAt: seq * 1000,
  });
  const old = { ...row(1, "prior thread history\n\nclaim miss"), recoveryMeta: undefined };
  const legacy = f.host.commitIngress({ ...old, eventKey: "slack:C123:1.0", displayText: "claim miss" });
  assert.ok(legacy.eventId);
  old.eventId = legacy.eventId;
  f.host.listPendingIngress = (medium, opts) => {
    assert.equal(medium, "slack");
    assert.deepEqual(opts, { accountId: "work" });
    assert.equal(f.calls.at(-1)?.method, "auth.test");
    assert.equal(f.connects, 0);
    return [row(3, "[Attached file: notes.txt]"), old, row(2, "prior thread history\n\nreply")];
  };
  f.controls.dispatch = async (input) => {
    if (input.ingressEventId === old.eventId) return { ...done(input, "not mine"), noReply: true };
    if (input.prompt === "[Attached file: notes.txt]") return done(input, "`NO_REPLY`");
    await f.tool("message", { action: "send", text: "First" }, input);
    return done(input, "Second");
  };
  await f.medium.start();
  await until(() => [...f.messages.values()].includes("Second"));
  assert.deepEqual(f.dispatches.map(({ ingressEventId, prompt, cleanUserText }) => [ingressEventId, prompt, cleanUserText]), [
    [old.eventId, old.prompt, "claim miss"], ["queued-2", "prior thread history\n\nreply", "reply"], ["queued-3", "[Attached file: notes.txt]", ""],
  ]);
  assert.equal(f.committed.size, 1);
  assert.ok(!f.log.includes("ack"));
  assert.deepEqual(f.calls.filter(({ method }) => method === "chat.postMessage").map(({ args }) => [args.markdown_text, args.thread_ts]), [
    ["First", "1.0"], ["Second", undefined],
  ]);
  assert.deepEqual(f.warnings, []);
});

async function downloadDir(t: TestContext) {
  const dir = await mkdtemp(`${stateDir}slack-retention-`);
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

const prefix = "01234567-89ab-4cde-8123-0123456789ab-";

test("startup follows a symlinked downloads root but only prunes old UUID-prefixed regular files", async (t) => {
  const dir = await downloadDir(t);
  await mkdir(`${dir}/shared`);
  await symlink("shared", `${dir}/downloads`);
  const root = `${dir}/shared`;
  await mkdir(`${root}/${prefix}nested`);
  const old = new Date(Date.now() - 15 * 86_400_000);
  for (const name of [prefix + "expired", ".marker", "notes.txt", `${prefix}nested/${prefix}target`]) {
    await writeFile(`${root}/${name}`, "old");
    await utimes(`${root}/${name}`, old, old);
  }
  await symlink(`${prefix}nested/${prefix}target`, `${root}/${prefix}link`);
  await writeFile(`${root}/${prefix}recent`, "new");
  const f = fixture(t, { downloadsDir: `${dir}/downloads` });
  const info = t.mock.method(f.host.logger, "info");
  await f.start();
  await until(() => info.mock.callCount() === 1);
  assert.deepEqual((await readdir(root)).sort(), [".marker", prefix + "link", prefix + "nested", prefix + "recent", "notes.txt"]);
  assert.equal(await readFile(`${root}/${prefix}link`, "utf8"), "old");
  assert.deepEqual(f.warnings, []);
});

test("byte retention evicts oldest first, excluding unrelated files and symlinks from the total", async (t) => {
  const dir = await downloadDir(t);
  for (const [i, name] of ["z", "b", "a"].entries()) {
    await writeFile(`${dir}/${prefix}${name}`, "123");
    await utimes(`${dir}/${prefix}${name}`, i + 1, i + 1);
  }
  await writeFile(`${dir}/notes`, "unrelated");
  await symlink(prefix + "a", `${dir}/${prefix}link`);
  const f = fixture(t, { downloadsDir: dir, downloadsRetentionDays: 0, downloadsMaxBytes: 6 });
  const info = t.mock.method(f.host.logger, "info");
  await f.start();
  await until(() => info.mock.callCount() === 1);
  assert.deepEqual((await readdir(dir)).sort(), [prefix + "a", prefix + "b", prefix + "link", "notes"]);
  assert.deepEqual(f.warnings, []);
});

test("a failed unlink leaves bytes charged and continues eviction", async (t) => {
  const dir = await downloadDir(t);
  for (const [i, name] of ["locked", "old", "fresh"].entries()) {
    const path = `${dir}/${prefix}${name}`;
    await writeFile(path, "123");
    if (i < 2) await utimes(path, i + 1, i + 1);
  }
  const unlink = fs.unlink;
  t.mock.method(fs, "unlink", async (path: string) => {
    if (path.endsWith("-locked")) throw Object.assign(new Error("locked"), { code: "EACCES" });
    await unlink(path);
  });
  const f = fixture(t, { downloadsDir: dir, downloadsRetentionDays: 0, downloadsMaxBytes: 6 });
  const info = t.mock.method(f.host.logger, "info");
  await f.start();
  await until(() => info.mock.callCount() === 1);
  assert.deepEqual(f.warnings, ["Could not remove Slack downloads"]);
  assert.deepEqual((await readdir(dir)).sort(), [prefix + "fresh", prefix + "locked"]);
});

test("fresh downloads survive even when they alone exceed the byte cap", async (t) => {
  const dir = await downloadDir(t);
  const old = `${dir}/${prefix}old`;
  await writeFile(old, "old");
  await utimes(old, 1, 1);
  await writeFile(`${dir}/${prefix}active`, "active");
  const f = fixture(t, { downloadsDir: dir, downloadsMaxBytes: 1 });
  const info = t.mock.method(f.host.logger, "info");
  await f.start();
  await until(() => info.mock.callCount() === 1);
  assert.deepEqual(await readdir(dir), [prefix + "active"]);
});

test("startup does not wait for pruning and stop cancels a pending scan before deletion", async (t) => {
  const dir = await downloadDir(t);
  const file = `${dir}/${prefix}old`;
  await writeFile(file, "keep");
  await utimes(file, 1, 1);
  const scan = gate();
  const read = t.mock.method(fs, "readdir", async () => {
    await scan.promise;
    return [prefix + "old"];
  });
  const f = fixture(t, { downloadsDir: dir });
  let started = false;
  const starting = f.start().then(() => { started = true; });
  try {
    await until(() => read.mock.callCount() && started);
    await starting;
    const stopped = f.medium.stop();
    await until(() => f.disconnects);
    scan.resolve();
    await stopped;
  } finally {
    scan.resolve();
  }
  assert.equal(await readFile(file, "utf8"), "keep");
  assert.deepEqual(f.warnings, []);
});

test("zero limits keep old downloads and stop cancels the periodic sweep", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const dir = await downloadDir(t);
  const file = `${dir}/${prefix}old`;
  await writeFile(file, "keep");
  await utimes(file, 1, 1);
  const f = fixture(t, { downloadsDir: dir, downloadsRetentionDays: 0, downloadsMaxBytes: 0 });
  const info = t.mock.method(f.host.logger, "info");
  await f.start();
  assert.equal(await readFile(file, "utf8"), "keep");
  assert.equal(info.mock.callCount(), 0);
  await f.reload({ downloadsRetentionDays: 1 });
  t.mock.timers.tick(3_600_000);
  await until(() => info.mock.callCount() === 1);
  assert.deepEqual(await readdir(dir), []);
  await f.medium.stop();
  await writeFile(file, "keep");
  await utimes(file, 1, 1);
  t.mock.timers.tick(3_600_000);
  await f.medium.stop(); // Drain any sweep accidentally scheduled after shutdown.
  assert.equal(await readFile(file, "utf8"), "keep");
  assert.deepEqual(f.warnings, []);
});

test("simultaneous message and app_mention share a single attachment download", async (t) => {
  const dir = await mkdtemp(`${stateDir}slack-fixture-`);
  t.after(() => rm(dir, { recursive: true, force: true }));
  const f = fixture(t, { downloadsDir: dir });
  const download = t.mock.method(globalThis, "fetch", async () => new Response("attachment"));
  const files = [{ id: "F123", name: "notes.txt", url_private: "https://files.slack.com/notes.txt" }];
  await f.start();
  await Promise.all([
    f.emit(event("1.0", { text: "<@UBOT> hello", files })),
    f.emit(event("1.0", { type: "app_mention", text: "<@UBOT> hello", files })),
  ]);
  await f.medium.stop();
  assert.equal(f.dispatches.length, 1);
  assert.equal(download.mock.callCount(), 1);
  assert.equal((await readdir(dir)).length, 1);
  assert.equal(f.committed.get("slack:default:C123:1.0")?.attachments?.[0]?.name, "notes.txt");
});

test("a later duplicate removes its own attachment without removing the committed copy", async (t) => {
  const dir = await mkdtemp(`${stateDir}slack-fixture-`);
  t.after(() => rm(dir, { recursive: true, force: true }));
  const f = fixture(t, { downloadsDir: dir });
  const download = t.mock.method(globalThis, "fetch", async () => new Response("attachment"));
  const message = event("1.0", {
    files: [{ id: "F123", name: "notes.txt", url_private: "https://files.slack.com/notes.txt" }],
  });
  await f.start();
  await f.emit(message);
  // Wait until the first receive is no longer sharing its enrichment.
  await delay(0);
  const retained = await readdir(dir);
  assert.equal(retained.length, 1);
  await f.emit(message);
  await f.medium.stop();
  assert.equal(download.mock.callCount(), 2);
  assert.equal(f.dispatches.length, 1);
  assert.deepEqual(await readdir(dir), retained);
});

test("thread broadcasts are admitted to their original thread", async (t) => {
  const f = fixture(t, { requireMention: true });
  await f.start();
  await f.emit(event("1.0", { text: "<@UBOT> start" }));
  await f.emit(event("2.0", { subtype: "thread_broadcast", thread_ts: "1.0", text: "broadcast reply" }));
  await f.medium.stop();
  assert.equal(f.dispatches.length, 2);
  assert.equal(f.dispatches[0].sessionId, f.dispatches[1].sessionId);
  assert.match(f.dispatches[1].prompt, /broadcast reply/u);
});

test("commit failure leaves Slack unacknowledged; ACK failure after commit does not strand a turn", async (t) => {
  const f = fixture(t);
  await f.start();
  f.controls.beforeCommit = () => { throw new Error("write failed"); };
  f.emit();
  await until(() => f.warnings.length === 1);
  assert.deepEqual(f.log.filter((entry) => entry !== "users.info"), []);
  assert.equal(f.committed.size, 0);
  f.controls.beforeCommit = () => {};
  f.emit(event(), true);
  await until(() => f.dispatches.length === 1);
  f.emit();
  await until(() => f.log.at(-1) === "ack" && f.log.includes("duplicate"));
  assert.deepEqual(f.log.filter((entry) => entry !== "users.info"), ["commit", "ack", "dispatch", "duplicate", "ack"]);
});

for (const [label, denial] of [
  ["IngressDeniedError code", Object.assign(new Error("Ingress denied"), { code: "INGRESS_DENIED" })],
  ["legacy permissions.deny message", new Error("Turn denied by permissions.deny")],
] as const) {
  test(`denied ingress (${label}) is acknowledged and removes unclaimed downloads`, async (t) => {
    const dir = await mkdtemp(`${stateDir}slack-fixture-`);
    t.after(() => rm(dir, { recursive: true, force: true }));
    const f = fixture(t, { downloadsDir: dir });
    const download = t.mock.method(globalThis, "fetch", async () => new Response("attachment"));
    await f.start();
    f.controls.beforeCommit = () => { throw denial; };
    await f.emit(event("1.0", { files: [{ id: "F123", name: "notes.txt", url_private: "https://files.slack.com/notes.txt" }] }));
    await f.medium.stop();
    assert.equal(download.mock.callCount(), 1);
    assert.deepEqual(f.log.filter((entry) => entry !== "users.info"), ["ack"]);
    assert.equal(f.dispatches.length, 0);
    assert.deepEqual(await readdir(dir), []);
    assert.deepEqual(f.warnings, []);
  });
}

test("dispatch-time ingress denial closes the reply silently without a failure notice", async (t) => {
  const f = fixture(t);
  await f.start();
  f.controls.dispatch = async () => { throw Object.assign(new Error("Ingress denied"), { code: "INGRESS_DENIED" }); };
  await f.emit(event("1.0"));
  await until(() => f.dispatches.length === 1);
  await f.medium.stop();
  assert.ok(![...f.messages.values()].includes("Could not complete this turn."));
  assert.ok(!f.calls.some(({ args }) => args.markdown_text === "Could not complete this turn."));
  assert.deepEqual(f.warnings, []);
});

test("non-denial commit failure leaves Slack unacknowledged and removes unclaimed downloads", async (t) => {
  const dir = await mkdtemp(`${stateDir}slack-fixture-`);
  t.after(() => rm(dir, { recursive: true, force: true }));
  const f = fixture(t, { downloadsDir: dir });
  const download = t.mock.method(globalThis, "fetch", async () => new Response("attachment"));
  await f.start();
  f.controls.beforeCommit = () => { throw new Error("write failed"); };
  f.emit(event("1.0", { files: [{ id: "F123", name: "notes.txt", url_private: "https://files.slack.com/notes.txt" }] }));
  await until(() => f.warnings.length === 1);
  assert.equal(download.mock.callCount(), 1);
  assert.ok(!f.log.includes("ack"));
  assert.equal(f.dispatches.length, 0);
  assert.deepEqual(await readdir(dir), []);
});

test("classifies a deterministic DM, channel or group route; per-channel mode overrides chat type then global", () => {
  const cfg = normalizeSlackConfig({
    ...config, replyToMode: "off", replyToModeByChatType: { dm: "all", group: "first" },
    channels: { DOVERRIDE: { replyToMode: "off" }, COVERRIDE: { replyToMode: "all" } },
  }, stateDir);
  for (const [channel, type, originalThread, expectedThread, first] of [
    ["C123", "channel", undefined, undefined, false],
    ["D123", "direct", undefined, "2.1", false],
    ["G123", "group", undefined, "2.1", true],
    ["DOVERRIDE", "direct", undefined, undefined, false],
    ["COVERRIDE", "channel", undefined, "2.1", false],
    ["C123", "channel", "1.0", "1.0", false],
    ["G123", "group", "1.0", "1.0", false],
  ] as const) {
    const route = classifySlackEvent(event("2.1", { channel, thread_ts: originalThread }), cfg, "UBOT");
    assert.ok(route);
    assert.equal(route.principal.chatType, type);
    assert.equal(route.principal.threadId, expectedThread);
    assert.equal(route.firstReplyOnly, first);
    assert.equal(route.sessionKey, `slack:${type === "direct" ? "dm" : "channel"}:${channel}${expectedThread ? `:thread:${expectedThread}` : ""}`);
  }
});

test("channel overrides normalize values and explicit allowFrom wins over users", () => {
  const cfg = normalizeSlackConfig({ ...config, channels: {
    C123: {
      users: [" U123 "], systemPrompt: " Be brief. ", skills: [" docs ", "", 42, " review "],
      model: " custom ", runner: " pi ", thinkingLevel: "xhigh",
    },
    C456: { users: ["U123"], allowFrom: [], thinkingLevel: "invalid", systemPrompt: " " },
  } }, stateDir);
  const rule = cfg.channels.C123;
  assert.equal(rule.systemPrompt, "Be brief.");
  assert.deepEqual(rule.skills, ["docs", "review"]);
  assert.equal(rule.model, "custom");
  assert.equal(rule.runner, "pi");
  assert.equal(rule.thinkingLevel, "xhigh");
  assert.deepEqual(rule.allowFrom, ["U123"]);
  assert.equal(classifySlackEvent(event("1.0", { user: "U456" }), cfg, "UBOT"), null);
  assert.deepEqual(cfg.channels.C456.allowFrom, []);
  assert.equal(cfg.channels.C456.thinkingLevel, undefined);
  assert.equal(cfg.channels.C456.systemPrompt, undefined);
});

test("Slack dispatch inherits wildcard fields and drops removed overrides on reload", async (t) => {
  const f = fixture(t, { channels: {
    "*": { model: "default", runner: "pi", thinkingLevel: "high" },
    C123: { model: "custom", thinkingLevel: "off" },
  } });
  await f.start();
  await f.emit(event("1.0"));
  await until(() => f.dispatches.length === 1);
  const { model, runner, thinkingLevel } = f.dispatches[0];
  assert.deepEqual([model, runner, thinkingLevel], ["custom", "pi", "off"]);
  await f.reload({ channels: { "*": { model: "updated" } } });
  await f.emit(event("2.0"));
  await until(() => f.dispatches.length === 2);
  assert.equal(f.dispatches[1].model, "updated");
  assert.ok(!("runner" in f.dispatches[1]));
  assert.ok(!("thinkingLevel" in f.dispatches[1]));
});

test("Slack wake context scopes prompts and skills to the active account and channel", async (t) => {
  const f = fixture(t, { accountId: "work", channels: {
    C123: { systemPrompt: "Be brief.", skills: ["docs", "review"] },
  } });
  await f.start();
  const contributor = f.contributors.get("ooda-slack-channel-context");
  assert.ok(contributor);
  assert.deepEqual(contributor.lanes, ["user"]);
  const wake = (channelId?: string, medium = "slack", accountId = "work") => contributor.contribute({
    agentId: "agent", sessionId: "session", sessionKey: "key", conversationId: "conversation", runId: "run",
    lane: "user", contextStrategy: "append", prompt: "hello", recentEvents: [], deadlineMs: 1000,
    principal: { medium, accountId, channelId, chatType: "channel" },
  });
  const additions = (await wake("C123"))?.systemPromptAdditions;
  assert.equal(additions?.[0], "Be brief.");
  assert.match(additions?.[1] ?? "", /docs, review/);
  assert.equal(await wake("C123", "imsg"), null);
  assert.equal(await wake("C123", "slack", "other"), null);
  assert.equal(await wake("C456"), null);
  await f.reload({ channels: { "*": { systemPrompt: "Updated.", skills: ["docs"] }, C123: { skills: [] } } });
  assert.deepEqual(await wake("C123"), { systemPromptAdditions: ["Updated."] });
  assert.equal(await wake(), null);
});

test("numeric Slack config rejects bad budgets by field and preserves zero", () => {
  const defaults = normalizeSlackConfig({}, stateDir);
  assert.equal(defaults.subagentCardUpdateIntervalMs, 20_000);
  const unset = normalizeSlackConfig({ enrichmentTimeoutMs: null, dmOpenTimeoutMs: null }, stateDir);
  assert.equal(unset.enrichmentTimeoutMs, defaults.enrichmentTimeoutMs);
  assert.equal(unset.dmOpenTimeoutMs, defaults.dmOpenTimeoutMs);
  const interpolated = normalizeSlackConfig({
    dmOpenTimeoutMs: " 25 ", rateLimitMaxAttempts: "0", turnPresenceSec: "0.025",
    channels: { C123: { initialHistoryLimit: "42" }, C456: { initialHistoryLimit: null } },
  }, stateDir);
  assert.equal(interpolated.dmOpenTimeoutMs, 25);
  assert.equal(interpolated.rateLimitMaxAttempts, 0);
  assert.equal(interpolated.turnPresenceSec, 0.025);
  assert.equal(interpolated.channels.C123.initialHistoryLimit, 42);
  assert.equal(interpolated.channels.C456.initialHistoryLimit, undefined);
  for (const [field, value] of [
    ["enrichmentTimeoutMs", "abc"], ["dmOpenTimeoutMs", " "], ["streamThrottleMs", "-1"],
    ["rateLimitMaxWaitMs", String(MAX_TIMER_MS + 1)], ["subagentCardDelayMs", "0.5"],
    ["subagentCardUpdateIntervalMs", "-1"],
    ["subagentCardEditTimeoutMs", "-1"], ["subagentCardTerminalMaxAttempts", 1.5], ["replyFlushTimeoutMs", "-1"],
    ["toolDownloadTimeoutMs", Infinity], ["turnPresenceSec", NaN], ["streamBufferSize", -1],
    ["initialHistoryLimit", -1], ["downloadMaxBytes", -1], ["rateLimitMaxAttempts", 1.5],
    ["nameCacheMax", -1], ["threadParticipationCacheMs", -1], ["threadParticipationCacheMax", -1], ["threadParticipationScanLimit", -1],
    ["taskCardTitleMaxChars", -1], ["taskCardOutputMaxChars", -1], ["taskCardBodyMaxChars", -1],
  ] as const) {
    assert.throws(() => normalizeSlackConfig({ [field]: value }, stateDir), { name: "RangeError", message: new RegExp(field) });
    assert.equal(normalizeSlackConfig({ [field]: 0 }, stateDir)[field], 0);
  }
  assert.throws(() => normalizeSlackConfig({ channels: { C123: { initialHistoryLimit: -1 } } }, stateDir),
    /channels\.C123\.initialHistoryLimit/);
  assert.equal(normalizeSlackConfig({ turnPresenceSec: 0.025 }, stateDir).turnPresenceSec, 0.025);
});

test("allowlists and mention gates filter before commit; reload permits other bots but never self", async (t) => {
  const f = fixture(t, { dmPolicy: "allowlist", groupPolicy: "allowlist", allowFrom: ["slack:<@U123>"] });
  await f.start();
  const bot = (ts: string, bot_id = "BOTHER", user = "U123") => event(ts, { bot_id, user, subtype: "bot_message", text: "<@UBOT> hi" });
  f.emit(event("1.0", { channel: "D123", user: "UNLISTED" }));
  f.emit(event("2.0"));
  f.emit(event("3.0", { subtype: "message_changed" }));
  f.emit(bot("4.0"));
  await until(() => f.log.length === 4);
  assert.deepEqual(f.log, ["ack", "ack", "ack", "ack"]);
  await f.reload({ allowBots: true, channels: { C123: { requireMention: true } } });
  f.emit(event("5.0"));
  f.emit(bot("6.0", "BSELF"));
  f.emit(bot("7.0", "BOTHER", "UBOT"));
  f.emit(bot("8.0"));
  f.emit(event("9.0", { channel: "D123" }));
  await until(() => f.dispatches.length === 2);
  assert.equal(f.committed.size, 2);
  assert.equal(f.dispatches[0].principal.isBot, true);
  assert.equal(f.dispatches[0].prompt, "<@UBOT> hi");
  assert.equal(f.dispatches[1].principal.chatType, "direct");
  assert.equal(f.connects, 1);
});

test("first threads only the first implicit reply, all threads every reply, off only honors existing threads", async (t) => {
  const f = fixture(t, { streamEdits: false });
  f.controls.dispatch = async (input) => {
    await f.tool("message", { action: "send", text: "one" }, input);
    await f.tool("message", { action: "send", text: "two" }, input);
    return done(input, "final");
  };
  await f.start();
  for (const [i, mode, thread, expected] of [
    [1, "first", undefined, ["1.0", undefined, undefined]],
    [2, "all", undefined, ["2.0", "2.0", "2.0"]],
    [3, "off", undefined, [undefined, undefined, undefined]],
    [4, "off", "0.0", ["0.0", "0.0", "0.0"]],
  ] as const) {
    await f.reload({ replyToMode: mode });
    f.emit(event(`${i}.0`, { thread_ts: thread }));
    await until(() => f.messages.size === i * 3);
    assert.deepEqual(f.calls.filter(({ method }) => method === "chat.postMessage").slice(-3).map(({ args }) => args.thread_ts), expected);
  }
});

for (const first of ["tool", "draft"] as const) {
  test(`first-reply claims release rejected ${first} writes but reserve unconfirmed ones`, async (t) => {
    const f = fixture(t, { replyToMode: "first", nativeStreaming: false });
    await f.start();
    for (const [ts, code] of [["1.0", "invalid_blocks"], ["2.0", "internal_error"]] as const) {
      const from = f.calls.length;
      const fromIntent = f.intents.length;
      const warningCount = f.warnings.length;
      f.controls.slack = async (method, args) => {
        if (method === "chat.postMessage" && args.markdown_text === "first") throw slackPlatformError(code);
      };
      f.controls.dispatch = async (input) => {
        if (first === "tool") {
          await assert.rejects(f.tool("message", { action: "send", text: "first" }, input));
        } else {
          input.onEvent?.({ type: "delta", text: "first" });
          await until(() => f.warnings.length > warningCount);
        }
        await f.tool("message", { action: "send", text: `second ${ts}` }, input);
        return done(input, first === "draft" && code === "internal_error" ? "NO_REPLY" : `final ${ts}`);
      };
      await f.emit(event(ts));
      const finalSent = first !== "draft" || code !== "internal_error";
      await until(() => [...f.messages.values()].includes(finalSent ? `final ${ts}` : `second ${ts}`));
      assert.deepEqual(f.calls.slice(from).filter(({ method }) => method === "chat.postMessage").map(({ args }) => [args.markdown_text, args.thread_ts]), [
        ["first", ts], [`second ${ts}`, code === "invalid_blocks" ? ts : undefined],
        ...(finalSent ? [[`final ${ts}`, undefined]] : []),
      ]);
      if (first === "draft" && code === "invalid_blocks") {
        const failed = f.intents.slice(fromIntent).find(({ status }) => status === "failed");
        const committed = f.intents.at(-1);
        assert.equal(failed?.target.threadId, ts);
        assert.equal(committed?.target.threadId, undefined);
        assert.notEqual(failed?.operationId, committed?.operationId, "the new target needs its own durable intent");
      }
    }
  });
}

test("authenticated file shares reach commit and dispatch; external hosts never receive the bot token", async (t) => {
  const dir = await mkdtemp(`${stateDir}slack-fixture-`);
  t.after(() => rm(dir, { recursive: true, force: true }));
  const f = fixture(t, { labelSenders: true, downloadsDir: dir, ackReaction: ":eyes:" });
  const requests: string[] = [];
  t.mock.method(globalThis, "fetch", async (url: URL, options: RequestInit) => {
    requests.push(url.href);
    assert.deepEqual(options.headers, { Authorization: "Bearer xoxb-fixture" });
    assert.equal(options.redirect, "error");
    return new Response(new Uint8Array([1, 2, 3]), { headers: { "content-type": "image/png" } });
  });
  await f.start();
  f.emit(event("1.0", { subtype: "file_share", text: "", files: [
    { name: "../photo.png", url_private: "https://files.slack.com/a/photo.png" },
    { id: "FBOGUS", name: "bogus", url_private_download: "https://files.slack.com.example.net/a" },
  ] }));
  await until(() => f.log.includes("reactions.remove"));
  f.emit(event("2.0"));
  await until(() => f.dispatches.length === 2);
  const saved = f.committed.get("slack:default:C123:1.0");
  const attachment = saved?.attachments?.[0];
  assert.ok(attachment);
  assert.ok(attachment.localPath.startsWith(dir + "/"));
  assert.deepEqual(await readFile(attachment.localPath), Buffer.from([1, 2, 3]));
  assert.deepEqual(requests, ["https://files.slack.com/a/photo.png"]);
  assert.deepEqual(saved?.images, [{ data: "AQID", mimeType: "image/png" }]);
  assert.deepEqual(f.dispatches[0].images, saved?.images);
  assert.equal(f.dispatches[0].cleanUserText, "");
  assert.equal(saved?.recoveryMeta?.cleanUserText, "");
  assert.match(f.dispatches[0].prompt, /^From: Avery Lee \(U123\)\n\[Attached file:/);
  assert.match(f.dispatches[0].prompt, /\[Slack attachment unavailable: bogus \(fileId: FBOGUS\)\]/);
  assert.equal(f.calls.filter(({ method }) => method === "users.info").length, 1, "sender metadata and labels reuse the same lookup across messages");
  assert.deepEqual(f.log.slice(0, 6), ["users.info", "commit", "ack", "reactions.add", "dispatch", "reactions.remove"]);
  assert.deepEqual(f.calls.find(({ method }) => method === "reactions.add")?.args, { channel: "C123", timestamp: "1.0", name: "eyes" });
});

test("a timed-out users.info request does not cancel the event's file download", async (t) => {
  const dir = await mkdtemp(`${stateDir}slack-fixture-`);
  t.after(() => rm(dir, { recursive: true, force: true }));
  let directoryClosed = false;
  const api = await slackServer(t, (req, res) => {
    req.resume();
    if (req.url === "/api/users.info") {
      res.once("close", () => { directoryClosed = true; });
      return;
    }
    assert.equal(req.url, "/api/auth.test");
    res.setHeader("content-type", "application/json");
    res.end('{"ok":true,"user_id":"UBOT"}');
  });
  t.mock.method(console, "warn", () => {});
  const f = fixture(t, { enrichmentTimeoutMs: 100, downloadsDir: dir }, false, api);
  t.mock.method(globalThis, "fetch", async (_url: URL, { signal }: RequestInit) => {
    signal?.throwIfAborted();
    return new Response("still available");
  });
  await f.start();
  await f.emit(event("1.0", { files: [{ url_private: "https://files.slack.com/a/file.txt" }] }));
  await until(() => directoryClosed);
  const attachment = f.committed.get("slack:default:C123:1.0")?.attachments?.[0];
  assert.ok(attachment);
  assert.equal(await readFile(attachment.localPath, "utf8"), "still available");
});

test("a timed-out attachment leaves a recoverable file ID in the dispatched prompt", async (t) => {
  const f = fixture(t, { enrichmentTimeoutMs: 15 });
  t.mock.method(globalThis, "fetch", async (_url: URL, options: RequestInit) => {
    await delay(60_000, undefined, { signal: options.signal!, ref: false });
    assert.fail("download should have been cancelled");
  });
  await f.start();
  f.emit(event("1.0", { files: [{ id: "FSLOW", name: "slow.txt", url_private: "https://files.slack.com/slow.txt" }] }));
  await until(() => f.dispatches.length === 1);
  assert.match(f.dispatches[0].prompt, /\[Slack attachment unavailable: slow\.txt \(fileId: FSLOW\)\]/);
});

test("a committed follow-up is dispatched once by receipt and is not recovered on reconnect", async (t) => {
  const f = fixture(t, { replyToMode: "off", queueMode: "steer" });
  const hold = gate();
  const settled = new Set<string>();
  f.host.listPendingIngress = () => [...f.committed.entries()].flatMap(([key, input], index) => {
    const eventId = f.receipts.get(key)!;
    if (settled.has(eventId)) return [];
    return [{
      ...input, eventId, sessionId: `session:${input.sessionKey}`, seq: index + 1,
      conversationId: "conversation", occurredAt: input.occurredAt ?? 0,
    }];
  });
  f.controls.steer = () => true;
  f.controls.dispatch = async (input) => {
    if (input.prompt === "hold") {
      input.onEvent?.({ type: "status", text: "Working" });
      await hold.promise;
    }
    if (input.ingressEventId) settled.add(input.ingressEventId);
    return done(input);
  };
  await f.start();
  try {
    await f.emit(event("1.0", { text: "hold" }));
    await until(() => f.dispatches.length === 1);
    await f.emit(event("2.0", { text: "follow-up" }));
    assert.equal(f.dispatches.length, 1);
  } finally {
    hold.resolve();
  }
  await f.medium.stop();
  const beforeReconnect = f.dispatches.length;
  await f.start();
  await f.medium.stop();
  assert.equal(f.dispatches.length, beforeReconnect, "reconnect replayed live ingress");
  assert.deepEqual(f.dispatches.map(({ prompt, ingressEventId }) => [prompt, ingressEventId]), [
    ["hold", f.receipts.get("slack:default:C123:1.0")], ["follow-up", f.receipts.get("slack:default:C123:2.0")],
  ]);
  assert.deepEqual(f.steers, []);
});

test("another sender in the same thread queues a turn under their own principal instead of live steering", async (t) => {
  const f = fixture(t, { queueMode: "steer" });
  const hold = gate();
  f.controls.steer = () => true;
  f.controls.dispatch = async (input) => {
    if (input.prompt === "hold") {
      input.onEvent?.({ type: "status", text: "Working" });
      await hold.promise;
    }
    return done(input);
  };
  await f.start();
  try {
    f.emit(event("1.0", { text: "hold" }));
    await until(() => f.dispatches.length === 1);
    f.emit(event("2.0", { user: "U456", text: "my own question", thread_ts: "1.0" }));
    await until(() => f.log.filter((entry) => entry === "ack").length === 2);
    assert.equal(f.dispatches.length, 1);
    assert.deepEqual(f.steers, []);
  } finally {
    hold.resolve();
  }
  await f.medium.stop();
  assert.deepEqual(f.dispatches.map(({ principal, prompt }) => [principal.userId, prompt]), [
    ["U123", "hold"], ["U456", "my own question"],
  ]);
  assert.equal(f.dispatches[1].sessionId, f.dispatches[0].sessionId);
});

test("a pending Slack dispatch cannot steer the cron turn running in its session", async (t) => {
  const f = fixture(t, { replyToMode: "off" });
  const cron = gate();
  f.controls.beforeDispatch = (input) => input.prompt === "queued" ? cron.promise : undefined;
  f.controls.steer = () => true;
  await f.start();
  const id = "session:slack:channel:C123";
  f.running.add(id);
  try {
    await f.emit(event("1.0", { text: "queued" }));
    await until(() => f.dispatches.length === 1);
    await f.emit(event("2.0", { text: "follow-up" }));
    await Promise.resolve(); // Let ingress continue past ACK while the cron turn is still running.
    assert.deepEqual(f.steers, []);
  } finally {
    f.running.delete(id);
    cron.resolve();
  }
  await f.medium.stop();
  assert.deepEqual(f.dispatches.map(({ prompt }) => prompt), ["queued", "follow-up"]);
});

test("mrkdwn converts prose and leaves inline, fenced and unfinished code byte-for-byte", () => {
  const markdown = "## Hello `**x**`\n[docs](https://example.com/a(b)) and ~~old~~\n```js\n**code**\n```\n**done**\n~~~\n## code\n";
  assert.equal(markdownToSlack(markdown), "*Hello `**x**`*\n<https://example.com/a(b)|docs> and ~old~\n```js\n**code**\n```\n*done*\n~~~\n## code\n");
});

test("streaming coalesces deltas behind in-flight writes, throttles edits, and keeps final chunks lossless", async (t) => {
  const f = fixture(t, { streamThrottleMs: 40, progressCards: true, nativeStreaming: false });
  const releasePost = gate();
  const releaseTurn = gate();
  f.controls.slack = async (method) => {
    if (method === "chat.postMessage" && f.messages.size === 0) await releasePost.promise;
    return undefined;
  };
  const tail = "\n  " + "x".repeat(3899 - "**hello** and done\n  ".length) + "🧭" + "z".repeat(600) + "\n";
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "tool_start", toolCallId: "lookup", toolName: "lookup", args: {} });
    input.onEvent?.({ type: "delta", text: "**hello**" });
    await releaseTurn.promise;
    return done(input, "**hello** and done" + tail);
  };
  await f.start();
  try {
    f.emit();
    await until(() => f.calls.some(({ method }) => method === "chat.postMessage"));
    assert.deepEqual(f.log.slice(-2), ["intent:in_flight", "chat.postMessage"]);
    assert.equal(f.calls.at(-1)?.args.markdown_text, "**hello**");
    const update = f.dispatches[0].onEvent;
    update?.({ type: "tool_end", toolCallId: "lookup", toolName: "lookup", isError: false, durationMs: 1 });
    update?.({ type: "delta", text: " and" });
    update?.({ type: "delta", text: " done" });
    await delay(10);
    assert.equal(f.calls.filter(({ method }) => method.startsWith("chat.")).length, 1);
    const releasedAt = Date.now();
    releasePost.resolve();
    await until(() => f.calls.some(({ method }) => method === "chat.update"));
    const edit = f.calls.find(({ method }) => method === "chat.update");
    assert.equal(edit?.args.markdown_text, "**hello** and done");
    assert.ok(edit && edit.at - releasedAt >= 35, "live write ran before throttle window");
    assert.equal(f.intents[1].status, "committed");
    assert.equal(f.intents[1].runId, undefined, "first draft completed before dispatch returned");
  } finally {
    releasePost.resolve();
    releaseTurn.resolve();
  }
  await until(() => f.messages.size > 1 && f.intents.at(-1)?.status === "committed");
  assert.ok(f.messages.size > 1);
  assert.equal([...f.messages.values()].join(""), "**hello** and done" + tail);
  for (const chunk of f.messages.values()) {
    assert.ok(chunk.length <= 3900);
    assert.equal(Buffer.from(chunk).toString(), chunk);
  }
  const creates = f.intents.filter(({ status }) => status === "in_flight");
  assert.equal(creates.length, f.messages.size, "stream edits must not create separate intent rows");
  assert.ok(creates.every(({ platformReceipt }) => platformReceipt?.action === "post"));
  for (const [before, after] of f.intents.filter((intent) => intent.status === "in_flight").map((before) => [
    before, f.intents.find((intent) => intent.operationId === before.operationId && intent.status === "committed"),
  ] as const)) {
    assert.equal(after?.sessionId, f.dispatches[0].sessionId);
    assert.equal(after?.target.threadId, before.target.threadId);
    assert.equal(typeof after?.platformReceipt?.messageId, "string");
  }
  const firstDraft = f.intents.findLast(({ operationId }) => operationId === creates[0].operationId);
  assert.equal(firstDraft?.runId, "run-1");
  assert.equal(firstDraft?.status, "committed");
  assert.equal(firstDraft?.platformReceipt?.messageId, f.intents[1].platformReceipt?.messageId);
  assert.equal(f.intents.at(-1)?.runId, "run-1");
});

test("finish never reposts a streamed segment Slack may have accepted", async (t) => {
  const f = fixture(t, { nativeStreaming: false });
  const turn = gate();
  f.controls.slack = async (method, args) => {
    if (method !== "chat.postMessage") return;
    if (f.messages.size) return;
    f.messages.set("accepted-before-disconnect", String(args.markdown_text));
    throw slackPlatformError("internal_error");
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await turn.promise;
    return done(input, "Final");
  };
  await f.start();
  try {
    f.emit();
    await until(() => f.warnings.length > 0);
  } finally {
    turn.resolve();
  }
  await until(() => f.warnings.includes("Slack skipped final render for an unconfirmed message"));
  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 1);
  assert.deepEqual([...f.messages.values()], ["Draft"]);
  assert.equal(new Set(f.intents.map(({ operationId }) => operationId)).size, 1);
  assert.equal(f.intents.at(-1)?.status, "unknown");
  assert.equal(f.intents.at(-1)?.runId, "run-1");
  assert.ok(f.warnings.includes("Slack skipped final render for an unconfirmed message"));
});

test("a concurrent render defers and an aborted create is never retried", async () => {
  const slot = new SlackMessageSlot();
  const receipt = Promise.withResolvers<string>();
  let attempts = 0;
  const delivery = {
    post: () => { attempts++; return receipt.promise; },
    update: async () => { assert.fail("no message timestamp was confirmed"); },
  };
  const creating = slot.render("draft", delivery);
  assert.deepEqual(await slot.render("final", delivery), { kind: "deferred" });
  receipt.reject(new DOMException("Aborted", "AbortError"));
  await assert.rejects(creating, { name: "AbortError" });
  assert.equal((await slot.render("final", delivery)).kind, "uncertain");
  assert.equal(attempts, 1);
});

test("a deleted draft gets a fresh final post", async (t) => {
  const f = fixture(t, { nativeStreaming: false });
  const turn = gate();
  f.controls.slack = async (method, args) => {
    if (method === "chat.update" && !f.messages.has(String(args.ts))) throw slackPlatformError("message_not_found");
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await turn.promise;
    return done(input, "Complete answer");
  };
  await f.start();
  try {
    await f.emit();
    await until(() => f.messages.size === 1);
    f.messages.clear();
  } finally {
    turn.resolve();
  }
  await until(() => f.messages.size === 1);
  assert.deepEqual([...f.messages.values()], ["Complete answer"]);
  assert.deepEqual(f.calls.filter(({ method }) => method.startsWith("chat.")).map(({ method }) => method), [
    "chat.postMessage", "chat.update", "chat.postMessage",
  ]);
});

test("a timed-out draft edit cannot overwrite a final posted after confirmed deletion", async (t) => {
  const finished = gate();
  const deletion = gate();
  let applyStalled: (() => void) | undefined;
  let cancelled = false;
  const messages = new Map<string, string>();
  const slackApiUrl = await slackServer(t, async (req, res) => {
    const method = req.url?.split("/").at(-1);
    const body = new URLSearchParams(await readStreamText(req));
    const text = body.get("markdown_text") ?? "";
    const ts = body.get("ts") ?? (text === "Draft" ? "draft-ts" : "final-ts");
    res.setHeader("content-type", "application/json");
    if (method === "auth.test") {
      res.end(JSON.stringify({ ok: true, user_id: "UBOT" }));
      return;
    }
    if (method === "users.info") {
      res.end(JSON.stringify({ ok: true, user: { id: body.get("user"), is_bot: false } }));
      return;
    }
    if (method === "chat.update" && text === "Draft + late edit") {
      res.once("close", () => { cancelled = true; });
      applyStalled = () => { if (messages.has(ts)) messages.set(ts, text); };
      return;
    }
    if (method === "chat.delete") {
      assert.equal(ts, "draft-ts");
      await deletion.promise;
      messages.delete(ts);
    } else {
      messages.set(ts, text);
    }
    res.end(JSON.stringify({ ok: true, ts }));
  });
  const f = fixture(t, { nativeStreaming: false, streamThrottleMs: 0, replyFlushTimeoutMs: 100 }, false, slackApiUrl);
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await finished.promise;
    return done(input, "Final");
  };
  await f.start();
  try {
    await f.emit();
    await until(() => messages.has("draft-ts"));
    f.dispatches[0].onEvent?.({ type: "delta", text: " + late edit" });
    await until(() => applyStalled);
    finished.resolve();
    await until(() => cancelled && f.calls.some(({ method }) => method === "chat.delete"));
    assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 1, "wait for deletion acknowledgement");
    deletion.resolve();
    await until(() => messages.has("final-ts"));
    applyStalled!();
    assert.deepEqual([...messages], [["final-ts", "Final"]]);
  } finally {
    finished.resolve();
    deletion.resolve();
  }
});

for (const stalled of ["chat.postMessage", "chat.update", "chat.delete"] as const) {
  test(`legacy finish cancels stalled ${stalled} at HTTP with no flush deadline`, async (t) => {
    const finish = gate();
    let releaseRequest: (() => void) | undefined;
    let closed = false;
    let stopped = false;
    let updates = 0;
    const api = await slackServer(t, async (req, res) => {
      const method = req.url?.split("/").at(-1);
      const args = new URLSearchParams(await readStreamText(req));
      const reply = () => res.end(JSON.stringify({ ok: true, user_id: "UBOT", ts: "legacy-draft" }));
      res.setHeader("content-type", "application/json");
      if (method === "chat.update" && ++updates === 1) {
        res.writeHead(429, { "retry-after": "0" }).end();
      } else if (method === stalled && args.get("markdown_text") !== "Draft") {
        res.once("close", () => { closed = true; });
        releaseRequest = reply;
      } else {
        reply();
      }
    });
    const f = fixture(t, { nativeStreaming: false, replyFlushTimeoutMs: 0, rateLimitMaxAttempts: 2 }, false, api);
    f.controls.dispatch = async (input) => {
      if (stalled !== "chat.postMessage") input.onEvent?.({ type: "delta", text: "Draft" });
      await finish.promise;
      return done(input, stalled === "chat.delete" ? "NO_REPLY" : "Final");
    };
    let shutdown: Promise<void> | undefined;
    await f.start();
    try {
      await f.emit();
      if (stalled !== "chat.postMessage") await until(() => f.intents.at(-1)?.status === "committed");
      finish.resolve();
      await until(() => releaseRequest);
      shutdown = (stalled === "chat.delete" ? f.reload({ botToken: "xoxb-reconnect" }) : f.medium.stop())
        .then(() => { stopped = true; });
      await until(() => stopped && closed);
      if (stalled === "chat.update") {
        assert.deepEqual(f.calls.filter(({ method }) => method === stalled).map(({ args }) => args.ts), ["legacy-draft", "legacy-draft"]);
      }
    } finally {
      finish.resolve();
      releaseRequest?.();
      await shutdown;
    }
  });
}

test("a payload-rejected draft edit retains its timestamp for correction or NO_REPLY", async (t) => {
  const f = fixture(t, { nativeStreaming: false, streamThrottleMs: 0 });
  await f.start();
  for (const final of ["Corrected", "NO_REPLY"]) {
    const turn = gate();
    f.controls.slack = async (method, args) => {
      if (method === "chat.update" && args.markdown_text === "Draft rejected") throw slackPlatformError("invalid_arguments");
    };
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: "Draft" });
      await turn.promise;
      return done(input, final);
    };
    const from = f.calls.length;
    try {
      await f.emit(event(final === "Corrected" ? "1.0" : "2.0"));
      await until(() => [...f.messages.values()].includes("Draft"));
      const ts = [...f.messages].find(([, text]) => text === "Draft")?.[0];
      assert.ok(ts);
      const warnings = f.warnings.length;
      f.dispatches.at(-1)?.onEvent?.({ type: "delta", text: " rejected" });
      await until(() => f.warnings.length > warnings || f.calls.some(({ args }) => args.markdown_text === "Draft rejected" && args.ts === ts));
      turn.resolve();
      await until(() => (final === "Corrected" ? f.messages.get(ts) === final : !f.messages.has(ts))
        || f.calls.slice(from).filter(({ method }) => method === "chat.postMessage").length > 1);
      assert.deepEqual(f.calls.slice(from).filter(({ method }) => method.startsWith("chat.")).map(({ method, args }) => [method, args.ts]), [
        ["chat.postMessage", undefined], ["chat.update", ts], [final === "Corrected" ? "chat.update" : "chat.delete", ts],
      ]);
    } finally {
      turn.resolve();
    }
  }
});

test("silent turns are nudged in the active session, and noReply clears a streamed draft", async (t) => {
  const f = fixture(t, { nativeStreaming: false, turnPresenceSec: 0.025 });
  const finish = gate();
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "draft" });
    await finish.promise;
    return { ...done(input, "must not appear"), noReply: true };
  };
  await f.start();
  try {
    f.emit();
    await until(() => f.messages.size === 1 && f.steers.length > 0);
    assert.equal(f.steers[0][0], f.dispatches[0].sessionId);
    assert.match(f.steers[0][1], /progress update/);
  } finally {
    finish.resolve();
  }
  await until(() => f.messages.size === 0);
  assert.equal(f.messages.size, 0);
  assert.equal(f.steers.length, 1);
});

test("presence re-arms on the first event after a turn waited longer than the deadline to start", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
  t.mock.method(performance, "now", () => Date.now());
  const f = fixture(t, { streamEdits: false, turnPresenceSec: 1 });
  const start = gate();
  const queued = gate();
  const firstEvent = gate();
  const finish = gate();
  f.controls.dispatch = async (input) => {
    queued.resolve();
    await start.promise;
    input.onEvent?.({ type: "delta", text: "working" });
    firstEvent.resolve();
    await finish.promise;
    return done(input);
  };
  await f.start();
  try {
    await f.emit();
    await queued.promise;
    t.mock.timers.tick(1000);
    assert.equal(f.steers.length, 0);
    start.resolve();
    await firstEvent.promise;
    t.mock.timers.tick(1000);
    assert.deepEqual(f.steers.map(([id]) => id), [f.dispatches[0].sessionId]);
  } finally {
    start.resolve();
    finish.resolve();
  }
});

test("native DM streaming uses the sender's attested team and commits raw markdown without progress footers", async (t) => {
  const f = fixture(t, { subagentCards: true, streamThrottleMs: 60_000 });
  const start = gate();
  const turn = gate();
  const first = "**Looking up your order**";
  const next = "\n\n[Order details](https://example.com/order)";
  const tail = "\n\nAll set.";
  const ts = "1725550001.000001";
  const threadTs = "1725550000.000001";
  const writes = () => f.calls.filter(({ method }) => method.startsWith("chat."));
  f.controls.slack = async (method) => {
    if (method === "chat.startStream") {
      await start.promise;
      return { ok: true, ts };
    }
    if (method === "chat.appendStream") return { ok: true, ts };
    if (method === "chat.stopStream") return { ok: true, message: { ts } };
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "tool_start", toolCallId: "lookup", toolName: "lookup", args: {} });
    input.onEvent?.({ type: "delta", text: first });
    await turn.promise;
    return done(input, first + next + tail);
  };
  await f.start();
  try {
    await f.emit(event(threadTs, { channel: "D123", user_team: "TEXTERNAL" }), false, 0, { is_ext_shared_channel: true });
    await until(() => writes().length === 1);
    const update = f.dispatches[0].onEvent;
    update?.({ type: "delta", text: next.slice(0, 3) });
    update?.({ type: "tool_end", toolCallId: "lookup", toolName: "lookup", isError: false, durationMs: 1 });
    update?.({ type: "delta", text: next.slice(3) });
    await delay(10);
    assert.deepEqual(writes().map(({ method }) => method), ["chat.startStream"]);
    start.resolve();
    await until(() => writes().some(({ method }) => method === "chat.appendStream"));
  } finally {
    start.resolve();
    turn.resolve();
  }
  await until(() => f.intents.at(-1)?.status === "committed");
  assert.deepEqual(writes().map(({ method }) => method), ["chat.startStream", "chat.appendStream", "chat.stopStream"]);
  const [opened, appended, stopped] = writes().map(({ args }) => args);
  assert.equal(opened.channel, "D123");
  assert.equal(opened.thread_ts, threadTs);
  assert.equal(opened.recipient_team_id, "TEXTERNAL");
  assert.equal(opened.recipient_user_id, "U123");
  assert.equal(opened.task_display_mode, undefined, "the stream keeps Slack's default task display");
  assert.equal(appended.ts, ts);
  assert.equal(stopped.ts, ts);
  assert.deepEqual([opened.chunks, appended.chunks, stopped.chunks], [first, next, tail].map((text) => [{ type: "markdown_text", text }]));
  assert.deepEqual(f.intents.map(({ status, platformReceipt }) => [status, platformReceipt?.messageId]), [["in_flight", undefined], ["committed", ts]]);
  assert.equal(f.intents[0].operationId, f.intents[1].operationId);
  assert.equal(f.intents[1].sessionId, f.dispatches[0].sessionId);
  assert.equal(f.intents[1].runId, "run-1");
  assert.deepEqual(f.intents[1].target, { channelId: "D123", threadId: threadTs, accountId: "default" });
  assert.deepEqual(f.warnings, []);
});

test("an unresolved Slack Connect sender gets a normal threaded reply without trying native streaming", async (t) => {
  const f = fixture(t, { streamBufferSize: 1 });
  const finish = gate();
  f.controls.slack = async (method, { user }) => {
    if (method === "users.info") return { ok: true, user: { id: user } };
    if (method === "chat.startStream") return { ok: true, ts: "native-draft" };
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await finish.promise;
    return done(input, "Final");
  };
  await f.start();
  try {
    await f.emit(event("1.0", { team: "TWORKSPACE" }), false, 0, { is_ext_shared_channel: true });
    await until(() => f.calls.some(({ method }) => method.startsWith("chat.")));
    const first = f.calls.find(({ method }) => method.startsWith("chat."));
    assert.equal(first?.method, "chat.postMessage");
    assert.equal(first.args.thread_ts, "1.0");
  } finally {
    finish.resolve();
  }
  await until(() => [...f.messages.values()].includes("Final"));
  assert.deepEqual([...f.messages.values()], ["Final"]);
  assert.deepEqual(f.calls.filter(({ method }) => method.startsWith("chat.")).map(({ method }) => method), ["chat.postMessage", "chat.update"]);
});

test("successive streamed replies do not grow the async-context keys used for HTTP cancellation", async (t) => {
  const run = t.mock.method(AsyncLocalStorage.prototype, "run");
  const f = fixture(t, { streamBufferSize: 1 });
  f.controls.slack = async (method) => {
    if (method === "chat.startStream" || method === "chat.stopStream") return { ok: true, ts: "native-draft" };
  };
  await f.start();
  let firstTurnStores: number | undefined;
  for (const ts of ["1.0", "2.0"]) {
    const turn = gate();
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: "Draft" });
      await turn.promise;
      return done(input, "Draft");
    };
    try {
      await f.emit(event(ts));
      await until(() => f.calls.filter(({ method }) => method === "chat.startStream").length === Number(ts));
    } finally {
      turn.resolve();
    }
    await until(() => f.intents.filter(({ status }) => status === "committed").length === Number(ts));
    const stores = new Set(run.mock.calls.filter(({ arguments: args }) => args[0] instanceof AbortSignal).map((call) => call.this));
    assert.ok(stores.size > 0);
    firstTurnStores ??= stores.size;
    assert.equal(stores.size, firstTurnStores, "the next turn must not register a new async-hook storage key");
  }
});

for (const [stalled, reconnect] of [["chat.stopStream", true], ["chat.update", false], ["chat.delete", false]] as const) {
  test(`native recovery cancels stalled ${stalled} at HTTP even with no flush deadline`, async (t) => {
    const finish = gate();
    let releaseRequest: (() => void) | undefined;
    let closed = false;
    let stopped = false;
    const api = await slackServer(t, (req, res) => {
      const method = req.url?.split("/").at(-1);
      req.resume();
      res.setHeader("content-type", "application/json");
      if (method === stalled) {
        res.once("close", () => { closed = true; });
        releaseRequest = () => res.end(JSON.stringify({ ok: true, ts: "native-draft" }));
        return;
      }
      if (method === "users.info") return res.end('{"ok":true,"user":{"id":"U123","team_id":"TWORKSPACE"}}');
      res.end(JSON.stringify(method === "auth.test" ? { ok: true, user_id: "UBOT" }
        : method === "chat.appendStream" ? { ok: false, error: "internal_error" } : { ok: true, ts: "native-draft" }));
    });
    const f = fixture(t, { streamBufferSize: 1, replyFlushTimeoutMs: 0 }, false, api);
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: "Draft" });
      await finish.promise;
      return done(input, stalled === "chat.delete" ? "NO_REPLY" : "Final");
    };
    let shutdown: Promise<void> | undefined;
    await f.start();
    try {
      await f.emit();
      await until(() => f.calls.some(({ method }) => method === "chat.startStream"));
      f.dispatches[0].onEvent?.({ type: "delta", text: " continued" });
      await until(() => f.warnings.length > 0);
      finish.resolve();
      await until(() => releaseRequest);
      shutdown = (reconnect ? f.reload({ botToken: "xoxb-reconnect" }) : f.medium.stop()).then(() => { stopped = true; });
      await until(() => stopped && closed);
      assert.equal(f.calls.filter(({ method }) => method === stalled).length, 1);
      assert.ok(!f.calls.some(({ method }) => method === "chat.postMessage"));
      if (stalled === "chat.stopStream") assert.ok(!f.calls.some(({ method }) => method === "chat.update"));
      assert.equal(f.intents.at(-1)?.status, "unknown");
    } finally {
      finish.resolve();
      releaseRequest?.();
      await shutdown;
    }
  });
}

for (const code of ["thread_not_found", "account_inactive", "message_limit_exceeded", "cannot_reply_to_message"]) {
  test(`native start rejection (${code}) before text delivery falls back to one complete message`, async (t) => {
    const f = fixture(t, { streamBufferSize: 20 });
    const turn = gate();
    const draft = "**Draft streamed reply**";
    f.controls.slack = async (method) => {
      if (method === "chat.startStream") throw slackPlatformError(code);
    };
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: draft });
      await turn.promise;
      return done(input, `${draft} and final tail`);
    };
    await f.start();
    try {
      await f.emit();
      await until(() => f.calls.some(({ method }) => method === "chat.startStream"));
      assert.equal(f.messages.size, 0);
    } finally {
      turn.resolve();
    }
    await until(() => f.intents.at(-1)?.status === "committed");
    const writes = f.calls.filter(({ method }) => method.startsWith("chat."));
    assert.deepEqual(writes.map(({ method }) => method), ["chat.startStream", "chat.postMessage"]);
    assert.equal(writes.at(-1)?.args.markdown_text, "**Draft streamed reply** and final tail");
    assert.deepEqual([...f.messages.values()], ["**Draft streamed reply** and final tail"]);
    assert.deepEqual(f.intents.map(({ status }) => status), ["in_flight", "failed", "in_flight", "committed"]);
    assert.equal(f.intents[1].platformReceipt?.error, code);
    assert.equal(f.intents[1].runId, "run-1");
    assert.deepEqual(f.warnings, []);
  });
}

test("a native stop with a lost acknowledgement never reposts an already visible reply", async (t) => {
  const f = fixture(t, { streamBufferSize: 1 });
  const turn = gate();
  f.controls.slack = async (method) => {
    if (method === "chat.startStream") return { ok: true, ts: "visible-reply" };
    if (method === "chat.stopStream") throw new Error("connection lost after Slack accepted the final reply");
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Reply" });
    await turn.promise;
    return done(input, "Reply");
  };
  await f.start();
  try {
    await f.emit();
    await until(() => f.calls.some(({ method }) => method === "chat.startStream"));
  } finally {
    turn.resolve();
  }
  await until(() => f.intents.at(-1)?.status === "unknown");
  assert.deepEqual(f.calls.filter(({ method }) => method.startsWith("chat.")).map(({ method }) => method), ["chat.startStream", "chat.stopStream"]);
  assert.deepEqual(f.intents.map(({ status, platformReceipt }) => [status, platformReceipt?.messageId]), [["in_flight", undefined], ["unknown", "visible-reply"]]);
  assert.deepEqual(f.warnings, ["Slack streaming reply write failed"]);
});

for (const { formatMrkdwn, failStop } of [
  { formatMrkdwn: true, failStop: false }, { formatMrkdwn: false, failStop: false },
  { formatMrkdwn: true, failStop: true }, { formatMrkdwn: false, failStop: true },
]) {
  test(`native overflow ${formatMrkdwn ? "mid-stream" : "at finish"} with ${failStop ? "failed" : "successful"} stop renders bounded ${formatMrkdwn ? "Markdown" : "plain text"} chunks`, async (t) => {
    const f = fixture(t, { streamBufferSize: 1, formatMrkdwn });
    let stops = 0;
    const turn = gate();
    const ts = "native-draft";
    const first = "x".repeat(11_500);
    const final = first + "y".repeat(12_424);
    f.controls.slack = async (method) => {
      if (method === "chat.startStream") {
        f.messages.set(ts, first);
        return { ok: true, ts };
      }
      if (method === "chat.appendStream") throw slackPlatformError("msg_too_long");
      if (method === "chat.stopStream") {
        if (++stops === 1 && failStop) throw new Error("lost overflow stop acknowledgement");
        return { ok: true, ts };
      }
    };
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: first });
      await turn.promise;
      return done(input, final);
    };
    await f.start();
    try {
      await f.emit();
      await until(() => f.messages.has(ts));
      if (formatMrkdwn) {
        f.dispatches[0].onEvent?.({ type: "delta", text: final.slice(first.length, 12_001) });
        await until(() => f.calls.some(({ method }) => method === "chat.stopStream"));
        f.dispatches[0].onEvent?.({ type: "delta", text: final.slice(12_001) });
      }
    } finally {
      turn.resolve();
    }
    await until(() => f.intents.some(i => i.status === "committed" && i.platformReceipt?.messageId === ts));
    const writes = f.calls.filter(({ method }) => method.startsWith("chat."));
    const limit = formatMrkdwn ? 11_500 : 3200;
    assert.deepEqual(writes.map(w => w.method), ["chat.startStream", "chat.stopStream", ...(failStop ? ["chat.stopStream"] : []), "chat.update",
      ...Array(Math.ceil(final.length / limit) - 1).fill("chat.postMessage")]);
    assert.deepEqual(writes[1].args.chunks, [], "stop must not flush the oversized tail");
    const edit = failStop ? 3 : 2;
    assert.equal(writes[edit].args.ts, ts);
    for (const { args } of writes.slice(edit)) {
      const chunk = formatMrkdwn ? args.markdown_text : args.text;
      assert.ok(typeof chunk === "string" && chunk.length <= limit);
    }
    assert.equal([...f.messages.values()].join(""), final);
    assert.deepEqual(f.warnings, failStop ? ["Slack streaming reply write failed"] : []);
  });
}

test("overflow before a visible native message immediately streams legacy drafts", async (t) => {
  const f = fixture(t, { streamThrottleMs: 0 });
  const turn = gate();
  const draft = "a".repeat(12_001);
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: draft });
    await turn.promise;
    return done(input, draft + " final");
  };
  await f.start();
  try {
    await f.emit();
    await until(() => [...f.messages.values()].join("") === draft);
    assert.equal(f.intents[1].status, "failed");
    f.dispatches[0].onEvent?.({ type: "delta", text: " more" });
    await until(() => [...f.messages.values()].join("") === draft + " more");
  } finally {
    turn.resolve();
  }
  await until(() => [...f.messages.values()].join("") === draft + " final");
  assert.ok(!f.calls.some(({ method }) => method.endsWith("Stream")));
  assert.deepEqual(f.warnings, []);
});

test("a silent final deletes the proactively closed native draft", async (t) => {
  const f = fixture(t, { streamBufferSize: 1 });
  const turn = gate();
  const ts = "draft";
  f.controls.slack = async (method) => {
    if (method === "chat.startStream") {
      f.messages.set(ts, "draft");
      return { ok: true, ts };
    }
    if (method === "chat.stopStream") return { ok: true, ts };
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "draft" });
    await turn.promise;
    return done(input, "NO_REPLY");
  };
  await f.start();
  try {
    await f.emit();
    await until(() => f.messages.has(ts));
    f.dispatches[0].onEvent?.({ type: "delta", text: "x".repeat(12_000) });
    await until(() => f.calls.some(({ method }) => method === "chat.stopStream"));
  } finally {
    turn.resolve();
  }
  await until(() => f.intents.at(-1)?.status === "failed");
  assert.deepEqual(f.calls.filter(c => c.method.startsWith("chat.")).map(c => c.method),
    ["chat.startStream", "chat.stopStream", "chat.delete"]);
  assert.equal(f.messages.size, 0);
  assert.deepEqual(f.warnings, []);
});

test("a failed native append finalizes the known stream and updates it with the complete reply", async (t) => {
  const f = fixture(t, { streamBufferSize: 1, replyFlushTimeoutMs: 100, rateLimitMaxWaitMs: 1300, rateLimitMaxAttempts: 2 });
  const turn = gate();
  const ts = "native-draft";
  let edits = 0;
  f.controls.slack = async (method) => {
    if (method === "chat.startStream") {
      f.messages.set(ts, "Draft");
      return { ok: true, ts };
    }
    if (method === "chat.appendStream") throw slackPlatformError("internal_error");
    if (method === "chat.stopStream") return { ok: true, ts };
    if (method === "chat.update" && ++edits === 1) {
      throw Object.assign(new Error("rate limit"), { code: ErrorCode.RateLimitedError, retryAfter: 1 });
    }
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await turn.promise;
    return done(input, "Draft followed by the **entire answer**.");
  };
  await f.start();
  try {
    await f.emit();
    await until(() => f.messages.has(ts));
    f.dispatches[0].onEvent?.({ type: "delta", text: " followed by" });
    await until(() => f.warnings.length > 0);
  } finally {
    turn.resolve();
  }
  await until(() => f.intents.at(-1)?.status === "committed");
  const writes = f.calls.filter(({ method }) => method.startsWith("chat."));
  assert.deepEqual(writes.map(({ method }) => method), ["chat.startStream", "chat.appendStream", "chat.stopStream", "chat.update", "chat.update"]);
  assert.equal(writes[2].args.chunks, undefined, "closing a broken stream must not replay the failed append");
  assert.equal(writes[3].args.ts, ts);
  assert.deepEqual(writes[4].args, writes[3].args);
  assert.ok(writes[4].at - writes[3].at >= 950, `native update retried before Retry-After elapsed (${writes[4].at - writes[3].at}ms)`);
  assert.deepEqual([...f.messages], [[ts, "Draft followed by the **entire answer**."]]);
  assert.equal(f.intents.at(-1)?.status, "committed");
  assert.equal(f.intents.at(-1)?.platformReceipt?.messageId, ts);
});

test("terminal NO_REPLY removes the known native draft after an ambiguous append", async (t) => {
  const f = fixture(t, { streamBufferSize: 1, allowSilentReply: true });
  const turn = gate();
  f.controls.slack = async (method) => {
    if (method === "chat.startStream") {
      f.messages.set("native-draft", "Draft");
      return { ok: true, ts: "native-draft" };
    }
    if (method === "chat.appendStream") throw slackPlatformError("internal_error");
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await turn.promise;
    return done(input, "NO_REPLY");
  };
  await f.start();
  try {
    await f.emit();
    await until(() => f.messages.has("native-draft"));
    f.dispatches[0].onEvent?.({ type: "delta", text: " continued" });
    await until(() => f.warnings.length > 0);
  } finally {
    turn.resolve();
  }
  await until(() => f.intents.at(-1)?.status === "failed");
  assert.deepEqual(f.calls.filter(({ method }) => method.startsWith("chat.")).map(({ method }) => method), [
    "chat.startStream", "chat.appendStream", "chat.delete",
  ]);
  assert.equal(f.messages.size, 0);
  assert.equal(f.intents.at(-1)?.runId, "run-1");
});

test("native rewrite failure keeps the create intent uncommitted and backfills its run ID", async (t) => {
  const f = fixture(t, { streamBufferSize: 1 });
  const turn = gate();
  const edit = gate();
  f.controls.slack = async (method, args) => {
    if (method === "chat.startStream") return { ok: true, ts: "native-draft" };
    if (method === "chat.stopStream") return { ok: true, ts: "native-draft" };
    if (method === "chat.update") {
      assert.equal(args.ts, "native-draft");
      assert.equal(args.markdown_text, "**Final**");
      await edit.promise;
      throw slackPlatformError("internal_error");
    }
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await turn.promise;
    return done(input, "**Final**");
  };
  await f.start();
  try {
    await f.emit();
    await until(() => f.calls.some(({ method }) => method === "chat.startStream"));
    turn.resolve();
    await until(() => f.calls.some(({ method }) => method === "chat.update"));
    assert.deepEqual(f.intents.map(({ status, runId }) => [status, runId]), [["in_flight", undefined]]);
  } finally {
    turn.resolve();
    edit.resolve();
  }
  await f.medium.stop();
  assert.deepEqual(f.intents.map(({ status, runId }) => [status, runId]), [["in_flight", undefined], ["unknown", "run-1"]]);
  assert.equal(f.intents[0].operationId, f.intents[1].operationId);
  assert.equal(f.intents[1].platformReceipt?.messageId, "native-draft");
  assert.equal(f.calls.some(({ method }) => method === "chat.postMessage"), false);
});

test("reply creates, edits and extra chunks keep their initial write token and formatting after reload", async (t) => {
  const f = fixture(t, { nativeStreaming: false, userToken: "xoxp-original", userTokenReadOnly: false });
  const stream = gate();
  const finish = gate();
  const suffix = "x".repeat(4000);
  f.controls.dispatch = async (input) => {
    await stream.promise;
    input.onEvent?.({ type: "delta", text: "**draft**" });
    await finish.promise;
    return done(input, "**final** " + suffix);
  };
  await f.start();
  try {
    await f.emit();
    await until(() => f.running.size);
    await f.reload({ userToken: "xoxp-new", userTokenReadOnly: false, formatMrkdwn: false });
    stream.resolve();
    await until(() => f.messages.size === 1);
    assert.deepEqual([...f.messages.values()], ["**draft**"]);
  } finally {
    stream.resolve();
    finish.resolve();
  }
  await until(() => f.messages.size === 2 && f.intents.at(-1)?.status === "committed");
  const writes = f.calls.filter(({ method }) => method.startsWith("chat."));
  assert.deepEqual(writes.map(({ method, token }) => [method, token]), [
    ["chat.postMessage", "xoxp-original"], ["chat.update", "xoxp-original"], ["chat.postMessage", "xoxp-original"],
  ]);
  assert.equal([...f.messages.values()].join(""), "**final** " + suffix);
});

// Newer harnesses compute `surface`; SDK 0.0.44 does not declare it or telemetry yet.
type TestChild = ChildRunInfo & { surface?: "card" | "none"; telemetry?: Record<string, unknown> };

function researchChild(): TestChild {
  return {
    surface: "card",
    runId: "child-run", childSessionId: "child", parentSessionId: "parent", label: "Research", task: "Find it",
    runner: "fixture", model: null, status: "running", medium: "slack", accountId: "default", channelId: "C123", threadId: "1.0",
    cardMessageId: null, startedAt: Date.now(), endedAt: null, resultText: null, error: null,
  };
}

function childProgress(child: ChildRunInfo) {
  const { runId, childSessionId, parentSessionId, label } = child;
  return { type: "progress", runId, childSessionId, parentSessionId, label } as const;
}

test("a 20-event tool burst updates one card at the default cadence, with one edit in flight", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 300_000 });
  const f = fixture(t, { subagentCards: true });
  const child = { ...researchChild(), startedAt: Date.now() - 232_000 };
  const progress = childProgress(child);
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const updates = () => f.calls.filter(({ method }) => method === "chat.update");
  const settle = () => new Promise<void>((resolve) => setImmediate(resolve));
  const hold = gate();
  await f.start();
  await publish({ type: "spawned", child });
  await publish({ ...progress, statusText: "[verify] Slice verified" });
  try {
    for (let i = 0; i < 19; i++) await publish({ ...progress, toolName: "codemode", durationMs: 1, isError: false });
    // Exact legacy events from ooda-harness's SubagentManager.progress.
    await publish({ ...progress, statusText: "Started bash" });
    t.mock.timers.tick(19_999);
    assert.equal(updates().length, 1);
    f.controls.slack = async (method) => { if (method === "chat.update" && updates().length === 2) await hold.promise; };
    t.mock.timers.tick(1);
    await settle();
    assert.equal(updates().length, 2);
    assert.match(String(updates()[1].args.text), /Slice verified · Running a command \(4m 12s\)/);
    assert.doesNotMatch(JSON.stringify(updates()[1].args), /secret|codemode/);

    await publish({ ...progress, toolName: "read", durationMs: 3, isError: false });
    const toolEnd = { ...progress, activityKind: "tool_end" as const, toolName: "web_search", statusText: "tool trace" };
    await publish(toolEnd);
    await publish({ ...progress, toolName: "codemode", durationMs: 20, isError: false });
    t.mock.timers.tick(20_000);
    await settle();
    assert.equal(updates().length, 2, "no overlapping edit while Slack has not acknowledged the previous one");
    hold.resolve();
    await settle();
    t.mock.timers.tick(20_000);
    await settle();
    assert.equal(updates().length, 3);
    assert.match(String(updates()[2].args.text), /Slice verified · Searched the web \(4m 52s\)/);

    const toolStart = { ...progress, activityKind: "tool_start" as const, toolName: "private-tool", statusText: "private-tool input" };
    await publish(toolStart);
    await publish({ ...progress, statusText: "Unclassified runner status" });
    assert.equal(updates().length, 3, "structured tool starts are routine, not milestones");
    t.mock.timers.tick(20_000);
    await settle();
    assert.equal(updates().length, 4);
    assert.match(String(updates()[3].args.text), /\[verify\] Slice verified · Working with tools/);
    assert.doesNotMatch(JSON.stringify(updates()[3].args), /private-tool|Unclassified/);
    assert.ok(updates().every(({ args }) => args.ts === f.cardIds.get(child.runId)));
    assert.equal(f.messages.size, 1);
  } finally {
    hold.resolve();
  }
});

test("milestones and terminal cards bypass a pending cadence timer without overlapping an edit", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 300_000 });
  const f = fixture(t, { subagentCards: true });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const updates = () => f.calls.filter(({ method }) => method === "chat.update");
  await f.start();
  for (const [status, outcome] of [["completed", "Found it"], ["failed", "Search timed out"], ["killed", "Stopped"]] as const) {
    const child = { ...researchChild(), runId: status };
    const progress = childProgress(child);
    await publish({ type: "spawned", child });
    const before = updates().length;
    await publish({ ...progress, toolName: "web_search", durationMs: 1, isError: false });
    assert.equal(updates().length, before);
    const hold = gate();
    f.controls.slack = async (method) => { if (method === "chat.update" && updates().length === before + 1) await hold.promise; };
    try {
      const activity = { ...progress, activityKind: "milestone" as const, statusText: "[verify] Checking the result" };
      const milestone = publish(activity);
      await new Promise<void>((resolve) => setImmediate(resolve));
      assert.equal(updates().length, before + 1, "milestone must write without advancing the clock");
      assert.match(String(updates().at(-1)?.args.text), /\[verify\] Checking the result/);
      const terminal = publish({ type: "ended", child: { ...child, status, endedAt: Date.now(),
        resultText: status === "completed" ? outcome : null, error: status === "failed" ? outcome : null } });
      assert.equal(updates().length, before + 1);
      hold.resolve();
      await Promise.all([milestone, terminal]);
      assert.equal(updates().length, before + 2, "terminal edit must follow the in-flight edit without a timer");
      const terminalText = f.messages.get(f.cardIds.get(child.runId)!);
      assert.match(terminalText ?? "", new RegExp(`— ${status === "killed" ? "cancelled" : status}`));
      assert.match(terminalText ?? "", new RegExp(outcome));
    } finally {
      hold.resolve();
    }
    t.mock.timers.tick(20_000);
    assert.equal(updates().length, before + 2, "terminal cards must not leave a scheduled edit");
  }
});

test("children tracked before Socket Mode connects render once, with their latest state, when it does", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardDelayMs: 0, subagentCardUpdateIntervalMs: 0 });
  const startSocket = SocketModeClient.prototype.start;
  const socket = gate();
  t.mock.method(SocketModeClient.prototype, "start", async function (this: SocketModeClient) {
    await startSocket.call(this);
    await socket.promise;
  });
  f.controls.slack = async (method) => {
    if (method === "auth.test") assert.equal(f.childListeners.size, 1, "children are observed before any network call");
    return undefined;
  };
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const start = f.start();
  try {
    await until(() => f.connects === 1);
    await publish({ type: "spawned", child });
    await publish({ ...childProgress(child), statusText: "[step] Checking" });
    await delay(10);
    assert.ok(!f.calls.some(({ method }) => method.startsWith("chat.")), "no card writes before the socket is up");
  } finally {
    socket.resolve();
    await start;
  }
  await until(() => f.cardIds.has(child.runId));
  await delay(10);
  const writes = f.calls.filter(({ method }) => method.startsWith("chat."));
  assert.deepEqual(writes.map(({ method }) => method), ["chat.postMessage"]);
  assert.match(JSON.stringify(writes[0].args), /Checking/);
});

test("scheduled edits record update receipts, report failures, and are cancelled on shutdown", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 300_000 });
  const f = fixture(t, { subagentCards: true, subagentCardUpdateIntervalMs: "125" });
  const warn = t.mock.method(f.host.logger, "warn");
  const child = researchChild();
  const progress = childProgress(child);
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const updates = () => f.calls.filter(({ method }) => method === "chat.update");
  const settle = () => new Promise<void>((resolve) => setImmediate(resolve));
  f.controls.slack = async (method) => {
    if (method === "chat.update" && updates().length === 1) throw slackPlatformError("internal_error");
  };
  await f.start();
  await publish({ type: "spawned", child });
  await publish({ ...progress, toolName: "web_search", durationMs: 3 });
  t.mock.timers.tick(124);
  assert.equal(updates().length, 0);
  t.mock.timers.tick(1);
  await settle();
  const messageId = f.cardIds.get(child.runId);
  assert.ok(messageId);
  assert.equal(warn.mock.calls.length, 1);
  assert.equal(warn.mock.calls[0].arguments[1]?.runId, child.runId);
  assert.equal(warn.mock.calls[0].arguments[1]?.messageId, messageId);
  assert.equal(warn.mock.calls[0].arguments[1]?.slackError, "internal_error");
  await publish({ ...progress, statusText: "[verify] Recovered" });
  const edits = f.intents.filter(({ platformReceipt }) => platformReceipt?.action === "update");
  assert.deepEqual(edits.map(({ status, platformReceipt }) => [status, platformReceipt?.messageId, platformReceipt?.error]), [
    ["in_flight", messageId, undefined], ["unknown", messageId, "internal_error"],
    ["in_flight", messageId, undefined], ["committed", messageId, undefined],
  ]);
  assert.equal(edits[0].operationId, edits[1].operationId);
  assert.equal(edits[2].operationId, edits[3].operationId);
  assert.notEqual(edits[0].operationId, edits[2].operationId);
  assert.ok(edits.every(({ sessionId, runId, target }) => sessionId === child.parentSessionId && runId === child.runId
    && target.threadId === child.threadId && target.channelId === child.channelId && target.accountId === child.accountId));
  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 1);
  assert.match(f.messages.get(messageId) ?? "", /Recovered/);

  await publish({ ...progress, toolName: "read", durationMs: 1 });
  await f.medium.stop();
  assert.equal(f.childListeners.size, 0);
  await f.start();
  t.mock.timers.tick(125);
  await settle();
  assert.equal(updates().length, 2, "the old timer must not edit the card after restart");
});

test("native Slack receipts reset presence and unblock a child card, but SDK buffering does neither", async (t) => {
  const f = fixture(t, { subagentCards: true, turnPresenceSec: 0.15, streamBufferSize: 10 });
  const turn = gate();
  const stream = gate();
  f.controls.slack = async (method) => {
    if (method === "chat.startStream") {
      await stream.promise;
      return { ok: true, ts: "visible-reply" };
    }
    if (method === "chat.appendStream" || method === "chat.stopStream") return { ok: true, ts: "visible-reply" };
  };
  let text = "Short";
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text });
    await turn.promise;
    return done(input, text);
  };
  await f.start();
  try {
    await f.emit(event("1.0"));
    await until(() => f.running.size);
    const { sessionId, onEvent } = f.dispatches[0];
    const child = { ...researchChild(), parentSessionId: sessionId };
    const card = Promise.all([...f.childListeners].map((listener) => listener({ type: "spawned", child })));
    await delay(15);
    assert.equal(f.calls.some(({ method }) => method.startsWith("chat.")), false);
    const delta = () => {
      text += " more text";
      onEvent?.({ type: "delta", text: " more text" });
    };
    delta();
    await until(() => f.calls.some(({ method }) => method === "chat.startStream"));
    assert.equal(f.cardIds.size, 0);
    stream.resolve();
    await until(() => f.cardIds.has(child.runId));
    await card;
    for (let i = 0; i < 4; i++) {
      await delay(45);
      delta();
    }
    assert.deepEqual(f.steers, [], "confirmed native appends must reset the presence deadline");
  } finally {
    stream.resolve();
    turn.resolve();
  }
});

test("returning from dispatch does not release a child card before the final parent post is confirmed", async (t) => {
  const f = fixture(t, { subagentCards: true });
  const turn = gate();
  const post = gate();
  f.controls.dispatch = async (input) => {
    await turn.promise;
    return done(input, "Parent");
  };
  f.controls.slack = async (method, args) => {
    if (method === "chat.postMessage" && args.markdown_text === "Parent") await post.promise;
  };
  await f.start();
  try {
    await f.emit(event("1.0"));
    await until(() => f.running.size);
    const child = { ...researchChild(), parentSessionId: f.dispatches[0].sessionId };
    const card = Promise.all([...f.childListeners].map((listener) => listener({ type: "spawned", child })));
    turn.resolve();
    await until(() => f.calls.some(({ method, args }) => method === "chat.postMessage" && args.markdown_text === "Parent"));
    await delay(10);
    assert.deepEqual(f.calls.filter(({ method }) => method === "chat.postMessage").map(({ args }) => args.markdown_text), ["Parent"]);
    post.resolve();
    await card;
    assert.equal([...f.messages.values()][0], "Parent");
    assert.match([...f.messages.values()][1], /^Research — running\nWorking \(\d+s\)$/);
  } finally {
    turn.resolve();
    post.resolve();
  }
});

test("a failed final parent post releases waiting child cards without waiting out the delay", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardDelayMs: 60_000 });
  const turn = gate();
  f.controls.dispatch = async (input) => {
    await turn.promise;
    return done(input, "Parent answer");
  };
  f.controls.slack = async (method, args) => {
    if (method === "chat.postMessage" && args.markdown_text === "Parent answer") throw slackPlatformError("no_text");
  };
  await f.start();
  try {
    await f.emit(event("1.0"));
    await until(() => f.running.size);
    const child = { ...researchChild(), parentSessionId: f.dispatches[0].sessionId };
    const card = Promise.all([...f.childListeners].map((listener) => listener({ type: "spawned", child })));
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 0);
    turn.resolve();
    await until(() => f.cardIds.has(child.runId));
    await card;
    assert.deepEqual([...f.messages.values()].map((text) => text.split("\n")[0]), ["Research — running"]);
  } finally {
    turn.resolve();
  }
});

test("stopping drops a child post waiting on its parent but drains a known card's terminal render", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 300_000 });
  const f = fixture(t, { subagentCards: true, subagentCardDelayMs: 60_000 });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const parent = gate();
  const edit = gate();
  const settle = () => new Promise<void>((resolve) => setImmediate(resolve));
  const child = researchChild();
  f.controls.dispatch = async (input) => { await parent.promise; return done(input); };
  f.controls.slack = async (method, args) => {
    if (method === "chat.update" && String(args.text).includes("running")) {
      await edit.promise;
      return { ok: true, ts: args.ts }; // Ignore the late receipt from the aborted request.
    }
  };
  let stopped = false;
  let dropped = false;
  await f.start();
  try {
    await publish({ type: "spawned", child });
    await f.emit(event("1.0"));
    await settle();
    assert.equal(f.running.size, 1);
    const waiting = publish({ type: "spawned", child: {
      ...child, runId: "waiting", label: "Unstarted", parentSessionId: f.dispatches[0].sessionId,
    } }).then(() => { dropped = true; });
    const milestone = publish({ ...childProgress(child), statusText: "[check] Reviewing" });
    await settle();
    assert.equal(f.cardIds.size, 1, "the second child is waiting for its parent");
    const terminal = publish({ type: "ended", child: { ...child, status: "completed", resultText: "Found it" } });
    const stop = f.medium.stop().then(() => { stopped = true; });
    await settle();
    assert.ok(dropped, "the waiting post must settle before its parent or delay timer does");
    parent.resolve();
    edit.resolve();
    await settle();
    assert.ok(stopped, "stop must finish without advancing the parent-delay clock");
    await Promise.all([stop, waiting, milestone, terminal]);
    const ts = f.cardIds.get(child.runId);
    assert.match(f.messages.get(ts!) ?? "", /— completed/);
    assert.deepEqual(f.calls.filter(({ method }) => method === "chat.postMessage").map(({ args }) => String(args.text).split("\n")[0]), [
      "Research — running", "Research — completed",
    ]);
  } finally {
    parent.resolve();
    edit.resolve();
    t.mock.timers.tick(60_000);
  }
});

function taskSummary(args: Record<string, unknown>) {
  const blocks = args.blocks as { type: string; text?: { type: string; text: string } }[];
  assert.deepEqual(blocks.map(({ type }) => type), ["task_card", "section"]);
  const summary = blocks[1].text;
  assert.ok(summary && summary.type === "plain_text");
  return summary.text;
}

test("task card summaries bound multiline progress and clear milestones on every terminal state", async (t) => {
  const settle = () => new Promise<void>((resolve) => setImmediate(resolve));
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 300_000 });
  const f = fixture(t, { subagentCards: true, subagentCardStyle: "task_card", taskCardTitleMaxChars: 0, taskCardBodyMaxChars: 0 });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();
  for (const status of ["completed", "failed", "killed", "interrupted"] as const) {
    const child = { ...researchChild(), runId: status, startedAt: Date.now() - 72_000, label: "Refresh\ninventory " + "x".repeat(400) };
    await publish({ type: "spawned", child });
    const progress = planProgressEvent(child, { statusText: "[verify] Checking\nformulas " + "y".repeat(3200) + " expanded only" });
    await publish(progress);
    const update = cardWrites(f).at(-1)!.args;
    const summary = taskSummary(update);
    assert.match(summary, /^Refresh inventory x+… — running\n\[verify\] Checking formulas y+… · Working \(1m 12s\)$/);
    const [heading, activity] = summary.split("\n");
    assert.ok(heading.length <= 200 && activity.length <= 240);
    assert.match(JSON.stringify((update.blocks as unknown[])[0]), /expanded only/);

    const count = cardWrites(f).length;
    await publish({ type: "ended", child: { ...child, status, endedAt: Date.now() } });
    await settle(); // The presenter closes the card asynchronously after the edit.
    await publish(progress);
    t.mock.timers.tick(30_000);
    await settle();
    const terminal = cardWrites(f).slice(count);
    assert.deepEqual(terminal.map(({ method }) => method), ["chat.update"]);
    assert.equal(terminal[0].args.ts, f.cardIds.get(child.runId));
    const state = status === "killed" ? "cancelled" : status;
    const label = { completed: "Finished", failed: "Failed", killed: "Cancelled", interrupted: "Interrupted" }[status];
    assert.ok(taskSummary(terminal[0].args).endsWith(` — ${state}\n${label} (1m 12s)`));
  }
});

test("zero cadence updates the same task card immediately without exposing raw tool names", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 300_000 });
  const f = fixture(t, { subagentCards: true, subagentCardStyle: "task_card", subagentCardUpdateIntervalMs: 0 });
  await f.start();
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await publish({ type: "spawned", child });
  const toolName = `private-${"secret".repeat(1_000)}`;
  await publish({ type: "progress", runId: child.runId, childSessionId: "child", parentSessionId: "parent",
    label: child.label, statusText: `Running ${toolName}` });
  assert.match([...f.messages.values()][0], /Working with tools \(0s\)/);
  await publish({ type: "ended", child: { ...child, status: "completed", endedAt: Date.now(), resultText: "Found it" } });
  await until(() => [...f.messages.values()][0].includes("Found it"));
  const writes = f.calls.filter(({ method }) => method.startsWith("chat."));
  assert.deepEqual(writes.map(({ method }) => method), ["chat.postMessage", "chat.update", "chat.update"]);
  const cardTs = f.cardIds.get(child.runId);
  assert.equal(writes[0].args.thread_ts, "1.0");
  assert.ok(cardTs);
  assert.equal(writes[1].args.ts, cardTs);
  assert.equal(writes[2].args.ts, cardTs);
  assert.doesNotMatch(JSON.stringify(writes[1].args), /private-|secret/);
  assert.deepEqual(writes.map(({ args }) => taskSummary(args)), [
    "Research — running\nWorking (0s)", "Research — running\nWorking with tools (0s)", "Research — completed\nFinished (0s)",
  ]);
  const blocks = writes.map(({ args }) => (args.blocks as Record<string, unknown>[])[0]);
  assert.deepEqual(blocks.map(({ type, task_id, status }) => [type, task_id, status]), [
    ["task_card", child.runId, "in_progress"], ["task_card", child.runId, "in_progress"], ["task_card", child.runId, "complete"],
  ]);
  assert.equal(new Set(blocks.map(({ block_id }) => block_id)).size, 3);
  assert.match(JSON.stringify(blocks[2].output), /Found it/);
  await f.medium.stop();
  assert.equal(f.childListeners.size, 0);
});

test("an unresolved card tombstone survives account rotations without blocking that run ID in another account", async (t) => {
  const f = fixture(t, { subagentCards: true });
  const child = researchChild();
  const response = gate();
  f.controls.slack = async (method, args) => {
    if (method !== "chat.postMessage" || f.messages.size) return;
    f.messages.set("accepted-before-disconnect", String(args.text));
    await response.promise;
    return { ok: true, ts: "accepted-before-disconnect" };
  };
  await f.start();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const spawned = publish({ type: "spawned", child });
  try {
    await until(() => f.messages.size > 0);
    await f.reload({ accountId: "replacement", botToken: "xoxb-other" });
    await spawned;
    await publish({ type: "spawned", child: { ...child, accountId: "replacement" } });
    await f.reload({ botToken: "xoxb-reconnect" });
    await publish({ type: "spawned", child });
    await f.reload({ accountId: "replacement", botToken: "xoxb-other" });
    await publish({ type: "ended", child: { ...child, status: "completed", endedAt: 2, resultText: "Found it" } });
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(f.calls.filter(({ method }) => method.startsWith("chat.")).map(({ method, token }) => [method, token]), [
      ["chat.postMessage", "xoxb-fixture"], ["chat.postMessage", "xoxb-other"],
    ]);
    assert.equal(f.messages.size, 2);
    assert.deepEqual(f.intents.map(({ status }) => status), ["in_flight", "unknown", "in_flight", "committed"]);
    // No public Slack action exposes retained in-memory tombstones.
    const presenter: { cards: ReadonlyMap<string, unknown>; closedCards: ReadonlyMap<string, unknown> } = Reflect.get(f.medium, "cards");
    assert.equal(presenter.cards.size, 0, "uncertain creates do not retain a live card payload");
    assert.equal(presenter.closedCards.size, 1);
    await f.medium.stop();
    assert.equal(presenter.closedCards.size, 0, "an ended tombstone is retired on full stop");
  } finally {
    response.resolve();
  }
});

test("same-account reconnect renders the latest lifecycle state, including children spawned during the pause", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardDelayMs: 0 });
  const turn = gate();
  const authenticating = gate();
  const authenticate = gate();
  f.controls.dispatch = async (input) => {
    await turn.promise;
    return done(input);
  };
  const draining = { ...researchChild(), runId: "child-during-drain" };
  const reconnecting = { ...researchChild(), runId: "child-during-auth" };
  const spawnedWhilePaused = { ...researchChild(), runId: "child-spawned-while-paused" };
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const end = (child: ChildRunInfo) => publish({ type: "ended", child: { ...child, status: "completed", resultText: child.runId } });
  await f.start();
  await f.emit();
  await until(() => f.running.size > 0);
  for (const child of [draining, reconnecting]) await publish({ type: "spawned", child });
  f.controls.slack = async (method) => {
    if (method !== "auth.test") return;
    authenticating.resolve();
    await authenticate.promise;
  };
  const reload = f.reload({ botToken: "xoxb-reconnect" });
  try {
    await until(() => f.disconnects > 0);
    await end(draining);
    await publish({ type: "spawned", child: spawnedWhilePaused });
    turn.resolve();
    await authenticating.promise;
    await end(reconnecting);
    await publish({ ...childProgress(spawnedWhilePaused), statusText: "[check] Finished checks" });
    await end(spawnedWhilePaused);
    assert.equal(f.calls.filter(({ method }) => method.startsWith("chat.")).length, 2, "no card writes while paused");
  } finally {
    turn.resolve();
    authenticate.resolve();
    await reload;
  }
  await until(() => [draining, reconnecting, spawnedWhilePaused].every((child) => f.messages.get(f.cardIds.get(child.runId)!)?.includes(child.runId)));
  const writes = f.calls.filter(({ method }) => method.startsWith("chat."));
  assert.equal(writes.length, 5);
  assert.equal(writes.filter(({ method }) => method === "chat.postMessage").length, 3);
  assert.match(f.messages.get(f.cardIds.get(spawnedWhilePaused.runId)!) ?? "", /— completed\n\[check\] Finished checks/);
  assert.equal(f.childListeners.size, 1, "reconnect must not register a second listener");
});

test("subagent cards keep their creating Slack client across same-account token reloads", async (t) => {
  const f = fixture(t, { subagentCards: true, userToken: "xoxp-original", userTokenReadOnly: false });
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();
  await publish({ type: "spawned", child });
  const ts = f.cardIds.get(child.runId);
  assert.ok(ts);
  await f.reload({ userToken: "xoxp-progress" });
  await publish({ ...childProgress(child), statusText: "[search] Looking" });
  await f.reload({ userToken: "xoxp-final", botToken: "xoxb-reconnect" });
  await publish({ type: "ended", child: { ...child, cardMessageId: ts, status: "completed", endedAt: 2, resultText: "Found it" } });
  await until(() => f.messages.get(ts)?.includes("Found it"));
  assert.deepEqual(f.calls.filter(({ method }) => method.startsWith("chat.")).map(({ method, token, args }) => [method, token, args.ts]), [
    ["chat.postMessage", "xoxp-original", undefined], ["chat.update", "xoxp-original", ts], ["chat.update", "xoxp-original", ts],
  ]);
  assert.equal(f.messages.get(ts), "Research — completed\n[search] Looking · Finished (0s)\nFound it");
});

test("terminal updates recover on the original timestamp after a rejected or unconfirmed edit", { timeout: 5_000 }, async (t) => {
  const messages = new Map<string, string>();
  const attempted = new Set<string>();
  const api = await slackServer(t, async (request, response) => {
    response.setHeader("content-type", "application/json");
    if (request.url === "/api/auth.test") {
      response.end(JSON.stringify({ ok: true, user_id: "UBOT" }));
      return;
    }
    const args = new URLSearchParams(await readStreamText(request));
    const text = args.get("text") ?? "";
    if (request.url === "/api/chat.postMessage") {
      const ts = `1725550001.00000${messages.size + 1}`;
      messages.set(ts, text);
      response.end(JSON.stringify({ ok: true, ts }));
      return;
    }
    const ts = args.get("ts") ?? "";
    if (request.url !== "/api/chat.update" || !messages.has(ts)) {
      response.end(JSON.stringify({ ok: false, error: "message_not_found" }));
      return;
    }
    if (!attempted.has(ts)) {
      attempted.add(ts);
      if (ts.endsWith("1")) {
        response.writeHead(429, { "retry-after": "0" }).end();
      } else {
        messages.set(ts, text); // Slack applied it, but the receipt was lost.
        response.destroy();
      }
      return;
    }
    messages.set(ts, text);
    response.end(JSON.stringify({ ok: true, ts }));
  });
  const f = fixture(t, { subagentCards: true }, false, api);
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();
  for (const [runId, receipt] of [["rate-limited", "failed"], ["unknown", "unknown"]] as const) {
    const child = { ...researchChild(), runId };
    await publish({ type: "spawned", child });
    const ts = f.cardIds.get(child.runId);
    assert.ok(ts);
    await publish({ type: "ended", child: { ...child, status: "completed", resultText: "Found it" } });
    const edits = () => f.intents.filter((intent) => intent.runId === runId && intent.platformReceipt?.action === "update");
    await until(() => edits().at(-1)?.status === "committed");
    const updates = f.calls.filter(({ method, args }) => method === "chat.update" && args.ts === ts);
    assert.equal(updates.length, 2, "terminal edit must be retried on the original timestamp");
    assert.deepEqual(updates[0].args, updates[1].args);
    assert.match(messages.get(ts) ?? "", /— completed[\s\S]*Found it/);
    const receipts = edits();
    assert.deepEqual(receipts.map(({ status }) => status), ["in_flight", receipt, "in_flight", "committed"]);
    assert.equal(new Set(receipts.map(({ operationId }) => operationId)).size, 1);
  }
  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 2, "only the original cards were posted");
});

test("terminal card retry limits honor 0 and permanent Slack rejection", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardTerminalMaxAttempts: 2 });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();
  for (const [runId, maxAttempts, expectedAttempts] of [["bounded", 2, 2], ["unlimited", 0, 3], ["permanent", 6, 1]] as const) {
    await f.reload({ subagentCardTerminalMaxAttempts: maxAttempts });
    const child = { ...researchChild(), runId };
    await publish({ type: "spawned", child });
    const ts = f.cardIds.get(runId)!;
    let attempts = 0;
    const warnings = f.warnings.length;
    f.controls.slack = async (method, args) => {
      if (method !== "chat.update" || args.ts !== ts) return;
      attempts++;
      if (runId === "permanent") throw slackPlatformError("message_not_found");
      if (attempts < 3) throw slackPlatformError("internal_error");
    };
    await publish({ type: "ended", child: { ...child, status: "completed", resultText: "Finished" } });
    await until(() => runId === "unlimited" ? f.messages.get(ts)?.includes("— completed") : f.warnings.length > warnings);
    assert.equal(attempts, expectedAttempts);
  }
  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 3, "a lost card is not recreated");
});

test("adapter shutdown aborts terminal edit backoff without another write", async (t) => {
  const f = fixture(t, { subagentCards: true });
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const updates = () => f.calls.filter(({ method }) => method === "chat.update");
  f.controls.slack = async (method) => {
    if (method === "chat.update") throw Object.assign(new Error("rate limit"), { code: ErrorCode.RateLimitedError, retryAfter: 30 });
  };
  await f.start();
  await publish({ type: "spawned", child });
  let settled = false;
  const terminal = publish({ type: "ended", child: { ...child, status: "completed" } }).then(() => { settled = true; });
  await until(() => f.intents.some(({ status }) => status === "failed"));
  assert.equal(settled, true, "the lifecycle listener must not await Retry-After");
  let stopped = false;
  const stop = f.medium.stop().then(() => { stopped = true; });
  await until(() => stopped);
  await Promise.all([terminal, stop]);
  assert.equal(updates().length, 1);
  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 1);
});

test("credential reconnect drains short terminal retries and resumes interrupted edits on the original card", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardTerminalMaxAttempts: 2 });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();
  const quick = researchChild();
  const slow = { ...researchChild(), runId: "slow-terminal" };
  await publish({ type: "spawned", child: quick });
  await publish({ type: "spawned", child: slow });
  const quickTs = f.cardIds.get(quick.runId);
  const slowTs = f.cardIds.get(slow.runId);
  assert.ok(quickTs && slowTs);
  const attempts: [unknown, number][] = [];
  f.controls.slack = async (method, { ts }) => {
    if (method !== "chat.update") return;
    const first = !attempts.some(([messageId]) => messageId === ts);
    attempts.push([ts, f.connects]);
    if (first) throw Object.assign(new Error("rate limit"), {
      code: ErrorCode.RateLimitedError, retryAfter: ts === quickTs ? 0 : 1.1,
    });
  };
  const terminal = Promise.all([quick, slow].map((child) => publish({
    type: "ended", child: { ...child, status: "completed", resultText: "Found it" },
  })));
  await until(() => f.intents.filter(({ status }) => status === "failed").length === 2);
  await f.reload({ botToken: "xoxb-reconnect" });
  await terminal;
  await until(() => f.messages.get(slowTs)?.includes("Found it"));

  assert.deepEqual(attempts, [[quickTs, 1], [slowTs, 1], [quickTs, 1], [slowTs, 2]]);
  const slowCalls = f.calls.filter(({ method, args }) => method === "chat.update" && args.ts === slowTs);
  assert.ok(slowCalls[1].at - slowCalls[0].at >= 1100, "reconnect cannot bypass the original Retry-After");
  assert.match(f.messages.get(quickTs) ?? "", /— completed[\s\S]*Found it/);
  assert.match(f.messages.get(slowTs) ?? "", /— completed[\s\S]*Found it/);
  const slowReceipts = f.intents.filter(({ runId, platformReceipt }) => runId === slow.runId && platformReceipt?.action === "update");
  assert.equal(slowReceipts.filter(({ status }) => status === "in_flight").length, 2);
  assert.equal(new Set(slowReceipts.map(({ operationId }) => operationId)).size, 1, "resume continues the same terminal intent");
  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 2);
});

test("terminal card edit timeouts retry with fresh HTTP deadlines on the same message", async (t) => {
  const ts = "card-ts";
  const messages: string[] = [];
  let attempts = 0;
  let closed = 0;
  const api = await slackServer(t, async (req, res) => {
    const method = req.url?.split("/").at(-1);
    const args = new URLSearchParams(await readStreamText(req));
    res.setHeader("content-type", "application/json");
    if (method === "auth.test") {
      res.end(JSON.stringify({ ok: true, user_id: "UBOT" }));
      return;
    }
    if (method === "chat.update") {
      assert.equal(args.get("ts"), ts);
      if (++attempts < 3) {
        res.once("close", () => { closed++; });
        return;
      }
    }
    messages.push(args.get("text") ?? "");
    res.end(JSON.stringify({ ok: true, ts }));
  });
  const f = fixture(t, { subagentCards: true, subagentCardEditTimeoutMs: 75, subagentCardTerminalMaxAttempts: 3 }, false, api);
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();
  await publish({ type: "spawned", child });
  await publish({ type: "ended", child: { ...child, status: "completed", resultText: "Found it" } });
  await until(() => f.intents.at(-1)?.platformReceipt?.action === "update" && f.intents.at(-1)?.status === "committed");
  assert.equal(closed, 2);
  assert.equal(attempts, 3);
  assert.equal(messages.length, 2);
  assert.match(messages[1], /— completed[\s\S]*Found it/);
  const edits = f.intents.filter(({ platformReceipt }) => platformReceipt?.action === "update");
  assert.deepEqual(edits.map(({ status }) => status), ["in_flight", "unknown", "in_flight", "unknown", "in_flight", "committed"]);
  assert.equal(new Set(edits.map(({ operationId }) => operationId)).size, 1);
});

test("a lifecycle interruption preserves the last terminal edit attempt for restart", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardEditTimeoutMs: 0, subagentCardTerminalMaxAttempts: 1 });
  const child = researchChild();
  const stalled = gate();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  let attempts = 0;
  f.controls.slack = async (method) => {
    if (method === "chat.update" && ++attempts === 1) {
      await stalled.promise;
      return { ok: true }; // A late acknowledgement must not settle the interrupted attempt.
    }
  };
  await f.start();
  await publish({ type: "spawned", child });
  const ts = f.cardIds.get(child.runId)!;
  try {
    await publish({ type: "ended", child: { ...child, status: "completed", resultText: "Found it" } });
    await until(() => attempts === 1);
    await f.medium.stop();
    assert.equal(f.intents.at(-1)?.status, "unknown");
    await f.start();
    await until(() => f.messages.get(ts)?.includes("Found it"));
    assert.deepEqual(f.calls.filter(({ method }) => method === "chat.update").map(({ args }) => args.ts), [ts, ts]);
    assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 1);
  } finally {
    stalled.resolve();
  }
});

test("live card policy reschedules pending edits and cancels them when disabled", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 300_000 });
  const f = fixture(t, { subagentCards: true });
  const child = researchChild();
  const progress = childProgress(child);
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const updates = () => f.calls.filter(({ method }) => method === "chat.update");
  const settle = () => new Promise<void>((resolve) => setImmediate(resolve));
  await f.start();
  await publish({ type: "spawned", child });
  await publish({ ...progress, toolName: "read", durationMs: 1 });
  await f.reload({ subagentCardUpdateIntervalMs: 125, subagentCardStyle: "section" });
  t.mock.timers.tick(124);
  await settle();
  assert.equal(updates().length, 0);
  t.mock.timers.tick(1);
  await settle();
  assert.equal(updates().length, 1, "the pending edit must use the new cadence");
  assert.match(JSON.stringify(updates()[0].args.blocks), /"type":"section"/);

  await publish({ ...progress, toolName: "web_search", durationMs: 1 });
  await f.reload({ subagentCards: false });
  await f.reload({ subagentCards: true });
  t.mock.timers.tick(20_000);
  await settle();
  assert.equal(updates().length, 1, "re-enabling cards must not revive a cancelled edit");
  await f.reload({ subagentCards: false });
  await publish({ type: "ended", child: { ...child, status: "completed", resultText: "Found it" } });
  await until(() => f.messages.get(f.cardIds.get(child.runId)!)?.includes("Found it"));
  assert.equal(updates().length, 2, "disabling routine cards must not strand a visible card in running");
  assert.match(f.messages.get(f.cardIds.get(child.runId)!) ?? "", /— completed/);
});

test("disabling cards cancels an unstarted milestone behind an in-flight edit", async (t) => {
  const f = fixture(t, { subagentCards: true });
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const updates = () => f.calls.filter(({ method }) => method === "chat.update");
  const release = gate();
  await f.start();
  await publish({ type: "spawned", child });
  f.controls.slack = async (method) => {
    if (method === "chat.update" && updates().length === 1) await release.promise;
  };
  const first = publish({ ...childProgress(child), statusText: "[verify] Checking" });
  try {
    await until(() => updates().length === 1);
    const queued = publish({ ...childProgress(child), statusText: "[verify] Verified" });
    await f.reload({ subagentCards: false });
    release.resolve();
    await Promise.all([first, queued]);
    assert.equal(updates().length, 1, "the queued milestone must not reach Slack");
    await publish({ type: "ended", child: { ...child, status: "completed", resultText: "Done" } });
    await until(() => f.messages.get(f.cardIds.get(child.runId)!)?.includes("Done"));
    assert.equal(updates().length, 2, "finalizing an existing card still runs");
    const finalText = f.messages.get(f.cardIds.get(child.runId)!) ?? "";
    assert.doesNotMatch(finalText, /\[verify\] Verified/, "the cancelled milestone text must not leak onto the terminal card");
    assert.match(finalText, /\[verify\] Checking/, "the last rendered milestone stays intact");
  } finally {
    release.resolve();
  }
});

test("an unconfirmed progress edit cannot overwrite a terminal card after confirmed deletion", { timeout: 5_000 }, async (t) => {
  const draftTs = "1725550001.000001";
  const terminalTs = "1725550001.000002";
  const messages = new Map<string, string>();
  const deletion = gate();
  let applyLateProgress: (() => void) | undefined;
  let routineClosed = false;
  let deleting = false;
  const api = await slackServer(t, async (request, response) => {
    response.setHeader("content-type", "application/json");
    if (request.url === "/api/auth.test") {
      response.end(JSON.stringify({ ok: true, user_id: "UBOT" }));
      return;
    }
    const args = new URLSearchParams(await readStreamText(request));
    const text = args.get("text") ?? "";
    if (request.url === "/api/chat.postMessage") {
      const ts = text.includes("— running") ? draftTs : terminalTs;
      messages.set(ts, text);
      response.end(JSON.stringify({ ok: true, ts }));
      return;
    }
    const ts = args.get("ts") ?? "";
    if (!messages.has(ts)) {
      response.end(JSON.stringify({ ok: false, error: "message_not_found" }));
      return;
    }
    if (request.url === "/api/chat.delete") {
      deleting = true;
      await deletion.promise;
      messages.delete(ts);
    } else if (text.includes("— running")) {
      applyLateProgress = () => { if (messages.has(ts)) messages.set(ts, text); };
      response.once("close", () => { routineClosed = true; });
      return;
    } else {
      messages.set(ts, text);
    }
    response.end(JSON.stringify({ ok: true, ts }));
  });
  const f = fixture(t, { subagentCards: true, subagentCardUpdateIntervalMs: 0, subagentCardEditTimeoutMs: 100 }, false, api);
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();
  await publish({ type: "spawned", child });
  assert.equal(f.cardIds.get(child.runId), draftTs);
  try {
    const routine = publish({ ...childProgress(child), toolName: "read", durationMs: 1 });
    await until(() => applyLateProgress);
    await publish({ type: "ended", child: { ...child, cardMessageId: draftTs, status: "completed", resultText: "Found it" } });
    await until(() => routineClosed && (deleting || messages.get(draftTs)?.includes("— completed")));
    assert.ok(deleting, "the terminal render must delete the timestamp targeted by the late progress edit");
    assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 1, "wait for deletion acknowledgement");
    assert.equal(f.cardIds.get(child.runId), draftTs);
    deletion.resolve();
    await routine;
    assert.equal(f.cardIds.get(child.runId), terminalTs);
    applyLateProgress!();
    assert.deepEqual([...messages.keys()], [terminalTs]);
    assert.match(messages.get(terminalTs) ?? "", /— completed[\s\S]*Found it/);
  } finally {
    deletion.resolve();
  }
});

test("stop cancels stalled card writes and restart replaces the progress card when Slack confirms it is gone", async (t) => {
  const f = fixture(t, { subagentCards: true });
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const updates = () => f.calls.filter(({ method }) => method === "chat.update");
  const stalled = gate();
  let deletes = 0;
  await f.start();
  await publish({ type: "spawned", child });
  const draftTs = f.cardIds.get(child.runId)!;
  f.controls.slack = async (method, args) => {
    if (method === "chat.update" && updates().length === 1) {
      await stalled.promise;
      return { ok: true };
    }
    if (method === "chat.delete") {
      assert.equal(args.ts, draftTs);
      if (++deletes === 1) {
        assert.ok(f.messages.delete(draftTs));
        await stalled.promise; // Slack applied deletion, but hasn't acknowledged it.
        return { ok: true };
      }
      throw slackPlatformError("message_not_found");
    }
  };
  void publish({ ...childProgress(child), statusText: "[step] Stalling" });
  try {
    await until(() => updates().length === 1);
    void publish({ type: "ended", child: { ...child, cardMessageId: draftTs, status: "completed", resultText: "Finished cleanly" } });
    let stopped = false;
    const stop = f.medium.stop().then(() => { stopped = true; });
    await until(() => stopped);
    await stop;
    assert.equal(deletes, 1);
    assert.equal(f.cardIds.get(child.runId), draftTs, "no replacement without deletion confirmation");
    stalled.resolve();
    await f.start();
    await until(() => (f.messages.get(f.cardIds.get(child.runId)!) ?? "").includes("— completed"));
    assert.equal(deletes, 2);
    assert.notEqual(f.cardIds.get(child.runId), draftTs);
    assert.equal(updates().length, 1, "the retired timestamp never gets a terminal edit");
  } finally {
    stalled.resolve();
  }
});

test("Slack invalid_blocks falls back from task_card to section for the rest of the child card lifecycle", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardStyle: "task_card" });
  const child = researchChild();
  const blockType = (args: Record<string, unknown>) => {
    const first: unknown = Array.isArray(args.blocks) ? args.blocks[0] : undefined;
    return first && typeof first === "object" && "type" in first ? first.type : undefined;
  };
  f.controls.slack = async (method, args) => {
    if (method.startsWith("chat.") && blockType(args) === "task_card") throw slackPlatformError("invalid_blocks");
  };
  await f.start();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await publish({ type: "spawned", child });
  await publish({ type: "ended", child: { ...child, status: "completed", endedAt: 2, resultText: "Found it" } });
  await until(() => f.messages.get(f.cardIds.get(child.runId)!)?.includes("Found it"));

  assert.deepEqual(f.calls.filter(({ method }) => method.startsWith("chat.")).map(({ method, args }) => [method, blockType(args)]), [
    ["chat.postMessage", "task_card"], ["chat.postMessage", "section"], ["chat.update", "section"],
  ]);
  assert.deepEqual([...f.messages], [[f.cardIds.get(child.runId), "Research — completed\nFinished (0s)\nFound it"]]);
});

test("shutdown does not start a fallback post after the original child card is rejected", async (t) => {
  const f = fixture(t, { subagentCards: true });
  const response = gate();
  const posts = () => f.calls.filter(({ method }) => method === "chat.postMessage");
  f.controls.slack = async (method) => {
    if (method === "chat.postMessage" && posts().length === 1) {
      await response.promise;
      throw slackPlatformError("invalid_blocks");
    }
  };
  await f.start();
  const child = researchChild();
  const spawn = Promise.all([...f.childListeners].map((listener) => listener({ type: "spawned", child })));
  try {
    await until(() => posts().length === 1);
    const stop = f.medium.stop();
    await until(() => f.childListeners.size === 0);
    response.resolve();
    await Promise.all([stop, spawn]);
    assert.equal(posts().length, 1);
  } finally {
    response.resolve();
  }
});

test("section cards do not repeat a rejected section post", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardStyle: "section" });
  f.controls.slack = async (method) => {
    if (method === "chat.postMessage") throw slackPlatformError("invalid_blocks");
  };
  await f.start();
  await Promise.all([...f.childListeners].map((listener) => listener({ type: "spawned", child: researchChild() })));
  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 1);
  assert.equal(f.messages.size, 0);
});

test("child lifecycle from the old account cannot post after an account rotation", async (t) => {
  const f = fixture(t, { subagentCards: true });
  const child = researchChild();
  await f.start();
  await f.reload({ accountId: "replacement", botToken: "xoxb-other" });
  for (const event of [{ type: "spawned", child }, { type: "ended", child: { ...child, status: "completed" } }] as const) {
    await Promise.all([...f.childListeners].map((listener) => listener(event)));
  }
  assert.equal(f.calls.filter(({ method }) => method.startsWith("chat.")).length, 0);
  assert.equal(f.intents.length, 0);
});

test("single-post 429 retries wait for Slack and share one outbound intent", async (t) => {
  const f = fixture(t, { rateLimitMaxWaitMs: 1500 });
  const rateLimit: WebAPIRateLimitedError = Object.assign(new Error("rate limit"), { code: ErrorCode.RateLimitedError as const, retryAfter: 1 });
  let rejected = false;
  f.controls.slack = async (method) => {
    if (method === "chat.postMessage" && !rejected) {
      rejected = true;
      throw rateLimit;
    }
  };
  await f.start();
  await f.emit();
  await until(() => f.dispatches.length === 1);
  await f.tool("message", { action: "send", text: "Only once" });
  const posts = f.calls.filter(({ method }) => method === "chat.postMessage");
  assert.equal(posts.length, 2);
  assert.ok(posts[1].at - posts[0].at >= 950, `retried before Retry-After elapsed (${posts[1].at - posts[0].at}ms)`);
  assert.deepEqual([...f.messages.values()], ["Only once"]);
  assert.deepEqual(f.intents.map(({ status }) => status), ["in_flight", "committed"]);
  assert.equal(new Set(f.intents.map(({ operationId }) => operationId)).size, 1);
});

test("a 429 outside the wait budget fails without retrying early; attempts are also capped", async (t) => {
  const f = fixture(t, { rateLimitMaxWaitMs: 50, rateLimitMaxAttempts: 2 });
  const rateLimit: WebAPIRateLimitedError = Object.assign(new Error("rate limit"), { code: ErrorCode.RateLimitedError as const, retryAfter: 1 });
  f.controls.slack = async (method) => { if (method === "chat.postMessage") throw rateLimit; };
  await f.start();
  await f.emit();
  await until(() => f.dispatches.length === 1);
  await assert.rejects(f.tool("message", { action: "send", text: "Do not retry" }), { code: ErrorCode.RateLimitedError });
  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 1);
  assert.equal(f.messages.size, 0);
  assert.deepEqual(f.intents.map(({ status }) => status), ["in_flight", "failed"]);
  rateLimit.retryAfter = 0;
  await assert.rejects(f.tool("message", { action: "send", text: "Stop after two attempts" }), { code: ErrorCode.RateLimitedError });
  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 3);
  assert.deepEqual(f.intents.map(({ status }) => status), ["in_flight", "failed", "in_flight", "failed"]);
});

test("unlimited attempts with Retry-After: 0 stop at the elapsed deadline as a confirmed rejection", async (t) => {
  const f = fixture(t, { rateLimitMaxWaitMs: 3000, rateLimitMaxAttempts: 0 });
  const rateLimit = Object.assign(new Error("rate limit"), { code: ErrorCode.RateLimitedError, retryAfter: 0 });
  await f.start();
  await f.emit();
  await until(() => f.dispatches.length === 1);
  let now = Date.now();
  let attempts = 0;
  t.mock.method(Date, "now", () => now);
  f.controls.slack = async (method) => {
    if (method !== "chat.postMessage") return;
    assert.ok(++attempts <= 3, "retried past the elapsed deadline");
    now += 1000;
    throw rateLimit;
  };
  await assert.rejects(f.tool("message", { action: "send", text: "Retry only inside the deadline" }), (error) => error === rateLimit);
  assert.equal(attempts, 3);
  assert.deepEqual(f.intents.map(({ status }) => status), ["in_flight", "failed"]);
});

test("adapter shutdown ends a ReplyWriter's unlimited zero-delay 429 retries", async (t) => {
  const f = fixture(t, { rateLimitMaxWaitMs: 10_000, rateLimitMaxAttempts: 0 });
  const rateLimit = Object.assign(new Error("rate limit"), { code: ErrorCode.RateLimitedError, retryAfter: 0 });
  const release = gate();
  let attempts = 0;
  f.controls.dispatch = async (input) => done(input, "Reply");
  f.controls.slack = async (method) => {
    if (method !== "chat.postMessage") return;
    assert.ok(++attempts <= 2, "retried after shutdown");
    if (attempts === 2) await release.promise;
    throw rateLimit;
  };
  await f.start();
  try {
    await f.emit();
    await until(() => attempts === 2);
    const stopped = f.medium.stop();
    await until(() => f.disconnects === 1);
    release.resolve();
    await stopped;
    assert.deepEqual(f.intents.map(({ status }) => status), ["in_flight", "unknown"], "the aborted retry had no Slack receipt");
  } finally {
    release.resolve();
  }
});

test("registered Slack tools use the reloadable user token for reads and the bot token for writes", async (t) => {
  const dir = await mkdtemp(`${stateDir}slack-fixture-`);
  t.after(() => rm(dir, { recursive: true, force: true }));
  const f = fixture(t, { downloadsDir: dir, userToken: "xoxp-reads", userTokenReadOnly: true, labelSenders: true, ackReaction: "eyes" });
  t.mock.method(globalThis, "fetch", async (url: URL, request: RequestInit) => {
    assert.equal(url.href, "https://files.slack.com/a/file.txt");
    assert.deepEqual(request.headers, { Authorization: "Bearer xoxb-fixture" });
    return new Response("fixture");
  });
  await f.start();
  f.emit(event("1.0"));
  await until(() => f.dispatches.length === 1);
  const call = (action: string, params: Record<string, unknown> = {}) => f.tool("message", { action, ...params });
  const post = await call("send", { text: "**ready**", target: "<#C123|channel>" });
  const ts = post.details?.ts;
  assert.equal(typeof ts, "string");
  const send = f.calls.find(({ method }) => method === "chat.postMessage");
  assert.equal(send?.args.thread_ts, "1.0");
  assert.equal(send?.args.markdown_text, "**ready**");
  assert.deepEqual((await call("read", { threadId: "1.0" })).details?.messages, [{ text: "thread" }]);
  assert.deepEqual((await call("read", { limit: 2 })).details?.messages, [{ text: "history" }]);
  await call("react", { ts, emoji: ":eyes:" });
  assert.deepEqual((await call("reactions", { ts })).details?.message, { reactions: [{ name: "eyes" }] });
  assert.deepEqual((await call("member-info")).details?.members, [{ id: "U123" }]);
  assert.deepEqual((await call("conversation-open", { userId: "<@U123>" })).details?.channel, { id: "D123" });
  assert.deepEqual(f.calls.at(-1)?.args, { users: "U123" });
  await call("edit", { ts, text: "done" });
  assert.equal(f.messages.get(String(ts)), "done");
  await call("delete", { ts });
  assert.equal(f.messages.has(String(ts)), false);
  const downloaded = await call("download-file", { fileId: "F123" });
  const path = String(downloaded.details?.localPath);
  assert.equal(await readFile(path, "utf8"), "fixture");
  await call("upload-file", { path });
  assert.equal(f.calls.at(-1)?.args.thread_ts, "1.0");
  assert.deepEqual([...f.tools.keys()], ["message"]);
  const committed = f.intents.filter(({ status }) => status === "committed");
  assert.deepEqual(committed.map(({ platformReceipt }) => platformReceipt?.action), ["post", "update", "delete", "upload"]);
  assert.ok(committed.every(({ runId }) => runId === "run-1"));
  assert.equal(new Set(committed.map(({ operationId }) => operationId)).size, committed.length);
  const readMethods = new Set(["conversations.history", "conversations.replies", "users.info", "users.list", "reactions.get"]);
  assert.deepEqual(new Set(f.calls.map(({ method }) => method).filter((method) => readMethods.has(method))), readMethods);
  await until(() => f.calls.some(({ method }) => method === "reactions.remove"));
  for (const { method, token } of f.calls) {
    assert.equal(token, readMethods.has(method) ? "xoxp-reads" : config.botToken, method);
  }

  await f.reload({ userToken: "xoxp-rotated" });
  await f.emit(event("2.0", { thread_ts: "1.0" }));
  assert.equal(f.calls.findLast(({ method }) => method === "users.info")?.token, "xoxp-rotated");
  await call("read");
  assert.equal(f.calls.findLast(({ method }) => method === "conversations.history")?.token, "xoxp-rotated");
  await f.reload({ userToken: undefined });
  await call("read");
  assert.equal(f.calls.findLast(({ method }) => method === "conversations.history")?.token, config.botToken);
  assert.equal(f.connects, 1, "rotating only the user token must not reconnect the bot socket");
});

test("Slack thread reads validate channel and target before calling Slack", async (t) => {
  const f = fixture(t);
  await f.start();
  await f.emit(event("1.0"));
  await until(() => f.dispatches.length === 1);
  const dm = "D0AAYLCHD8C";
  const read = (channel: string, target?: string) => f.tool("message", { action: "read", channel, target, threadId: "2.0" });

  for (const [channel, target] of [["slack", dm], ["  SlAcK  ", dm], [dm, dm], [dm, `  slack:${dm}  `]]) {
    await t.test(`${JSON.stringify(channel)} and ${JSON.stringify(target)} route to ${dm}`, async () => {
      const before = f.calls.length;
      await read(channel, target);
      assert.deepEqual(f.calls.slice(before).map(({ method, args }) => [method, args.channel, args.ts]), [
        ["conversations.replies", dm, "2.0"],
      ]);
    });
  }
  await t.test("a medium selector without a target is rejected locally", async () => {
    const before = f.calls.length;
    await assert.rejects(read("slack"), /target is required.*slack/i);
    assert.equal(f.calls.length, before);
  });
  await t.test("reserved medium name as target is rejected locally after normalization", async () => {
    const before = f.calls.length;
    for (const [channel, target] of [["slack", "slack"], ["slack", "  SlAcK  "], [undefined, "slack:slack"]] as const) {
      await assert.rejects(f.tool("message", { action: "read", channel, target, threadId: "2.0" }), /Slack channel ID is required/i);
    }
    assert.equal(f.calls.length, before);
  });
  await t.test("channel-independent actions ignore channel:'slack' without a target", async () => {
    const before = f.calls.length;
    await f.tool("message", { action: "member-info", channel: "slack", userId: "U123" });
    await f.tool("message", { action: "conversation-open", channel: "slack", userId: "U123" });
    assert.deepEqual(f.calls.slice(before).map(({ method }) => method), ["users.info", "conversations.open"]);
  });
  await t.test("different destinations are rejected locally", async () => {
    const before = f.calls.length;
    await assert.rejects(read("C111", "D222"), /channel and target conflict/i);
    assert.equal(f.calls.length, before);
  });
});

test("credential reload disconnects the old socket and delivers with the new account", async (t) => {
  const f = fixture(t, { formatMrkdwn: false });
  await f.start();
  await f.reload({ appToken: "xapp-other", botToken: "xoxb-other", accountId: "replacement" });
  assert.equal(f.connects, 2);
  assert.equal(f.disconnects, 1);
  await assert.rejects(f.medium.deliver({ channelId: "C123", accountId: "default" }, "wrong account"), /different account/);
  const posted = await f.medium.deliver({ channelId: "C123", accountId: "replacement" }, "**unconverted**");
  assert.ok(posted.messageId);
  assert.equal(f.messages.get(posted.messageId), "**unconverted**");
});

test("a reload after a failed reload and failed rollback reconnects and resumes cards without a restart", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardDelayMs: 0, subagentCardUpdateIntervalMs: 0 });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  let outage = false;
  f.controls.slack = async (method) => {
    if (method === "auth.test" && outage) throw new Error("network down");
  };
  await f.start();
  outage = true;
  await assert.rejects(f.reload({ botToken: "xoxb-next" }), /network down/);
  assert.equal(f.connects, 1);
  assert.equal(f.disconnects, 1);
  assert.ok(f.warnings.includes("Slack connection could not be restored after config reload"));
  assert.equal(f.childListeners.size, 1, "a failed rollback keeps child lifecycle evidence for recovery");
  const child = researchChild();
  await publish({ type: "spawned", child });
  assert.equal(f.calls.filter(({ method }) => method.startsWith("chat.")).length, 0, "no card writes while disconnected");
  outage = false;
  // Same credentials as the rolled-back config: only the missing socket calls for a reconnect.
  await f.reload({});
  assert.equal(f.connects, 2);
  await until(() => f.cardIds.has(child.runId));
  assert.equal(f.calls.find(({ method }) => method === "chat.postMessage")?.token, config.botToken);
  await f.emit();
  await until(() => f.dispatches.length === 1);
  assert.equal(f.childListeners.size, 1, "recovery must not register a second listener");
});

test("a failed reload and rollback can recover with rotated credentials and does not double-retry while still down", async (t) => {
  const f = fixture(t);
  let outage = false;
  let authTests = 0;
  f.controls.slack = async (method) => {
    if (method === "auth.test") {
      authTests++;
      if (outage) throw new Error("network down");
    }
  };
  await f.start();
  assert.equal(authTests, 1);
  outage = true;
  await assert.rejects(f.reload({ botToken: "xoxb-next" }), /network down/);
  assert.equal(authTests, 3, "initial failed reload attempts new credentials then rollback");
  // Settings-only reload while still down attempts connect once (no redundant rollback retry) and keeps the setting.
  await assert.rejects(f.reload({ requireMention: false }), /network down/);
  assert.equal(authTests, 4);
  outage = false;
  await f.reload({ botToken: "xoxb-next", requireMention: false });
  assert.equal(f.connects, 2);
  await f.medium.deliver({ channelId: "C123" }, "hello");
  assert.equal(f.calls.find(({ method }) => method === "chat.postMessage")?.token, "xoxb-next");
});

test("stop after a failed reload and failed rollback unsubscribes children, stops cards, and stays stopped", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardDelayMs: 0, subagentCardUpdateIntervalMs: 0 });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  let outage = false;
  f.controls.slack = async (method) => {
    if (method === "auth.test" && outage) throw new Error("network down");
  };
  await f.start();
  outage = true;
  await assert.rejects(f.reload({ botToken: "xoxb-next" }), /network down/);
  const child = researchChild();
  await publish({ type: "spawned", child });
  assert.equal(f.childListeners.size, 1);
  await f.medium.stop();
  assert.equal(f.childListeners.size, 0);
  outage = false;
  await f.reload({});
  assert.equal(f.connects, 1, "a reload must not reconnect a stopped adapter");
  // A card kept for reconnect would render on resume; a full stop closed it instead.
  await f.medium.start();
  assert.equal(f.connects, 2);
  await delay(20);
  assert.equal(f.calls.filter(({ method }) => method.startsWith("chat.")).length, 0);
  assert.equal(f.cardIds.has(child.runId), false);
});

test("every chunk retries a 429 inline and a committed operation replays its first timestamp", async t => {
  const f = fixture(t, { formatMrkdwn: false, rateLimitMaxWaitMs: 1000 });
  await f.start();
  assert.equal(f.medium.supportsIdempotentDelivery, true);
  const target = { channelId: "C123" };
  f.host.recordOutboundIntent({ sessionId: "cron", operationId: "wake:r", medium: "slack", target, status: "in_flight" });
  let calls = 0;
  f.controls.slack = async method => {
    if (method === "chat.postMessage" && ++calls % 2) throw { code: ErrorCode.RateLimitedError, retryAfter: 0 };
  };
  const text = "x".repeat(4000);
  const send = () => f.medium.deliver(target, text, { operationId: "wake:r", runId: "r" });
  const first = await send();
  assert.equal(first.messageId, [...f.messages.keys()][0]);
  assert.deepEqual(await send(), first);
  assert.equal(calls, 4);
  assert.equal([...f.messages.values()].join(""), text);
  assert.deepEqual(f.intents.slice(1).map(i => [i.sessionId, i.operationId, i.status]), [
    ["cron", "wake:r:0", "in_flight"], ["cron", "wake:r:0", "committed"],
    ["cron", "wake:r:1", "in_flight"], ["cron", "wake:r:1", "committed"],
  ]);
});

test("a definite rejection resumes at the failed chunk, and uncertain writes never repeat", async t => {
  const f = fixture(t, { formatMrkdwn: false, rateLimitMaxAttempts: 1 });
  await f.start();
  await f.emit(event("1.0"));
  await until(() => f.dispatches.length === 1);
  const target = { channelId: "C123", threadId: "1.0" };
  const body = "x".repeat(4000);
  const send = (operationId = "reply") => f.medium.deliver(target, body, { operationId });
  let calls = 0;
  f.controls.slack = async method => {
    if (method !== "chat.postMessage") return;
    calls++;
    if (calls === 1 || calls === 3) throw { code: ErrorCode.RateLimitedError, retryAfter: 1 };
    if (calls > 4) throw new Error("network disconnected");
  };
  await assert.rejects(send(), { definiteNotDelivered: true });
  await assert.rejects(send(), { code: ErrorCode.RateLimitedError });
  assert.deepEqual(f.intents.filter(i => i.status !== "in_flight").map(i => [i.operationId, i.status]),
    [["reply:0", "failed"], ["reply:0", "committed"], ["reply:1", "failed"]]);
  await send();
  assert.equal(calls, 4);
  assert.equal([...f.messages.values()].join(""), body);
  await assert.rejects(send("unknown"), /may already exist/);
  await assert.rejects(send("unknown"), /may already exist/);
  f.host.recordOutboundIntent({ sessionId: "other", operationId: "pending:0", medium: "slack", target, status: "in_flight" });
  await assert.rejects(send("pending"), /may already exist/);
  assert.equal(calls, 5);
});

test("multi-chunk delivery keeps its run and account across reload, with an intent per post", async (t) => {
  const f = fixture(t, { formatMrkdwn: false });
  const firstPost = gate();
  f.controls.slack = async (method) => {
    if (method === "chat.postMessage" && !f.messages.size) await firstPost.promise;
  };
  await f.start();
  await f.emit(event("1.0"));
  await until(() => f.dispatches.length === 1);
  const body = "x".repeat(4000);
  const opts = { native: undefined, runId: "wake-run" };
  const delivery = f.medium.deliver({ channelId: "C123", threadId: "1.0" }, body, opts);
  try {
    await until(() => f.calls.some(({ method }) => method === "chat.postMessage"));
    await f.reload({ botToken: "xoxb-other", accountId: "replacement" });
  } finally {
    firstPost.resolve();
  }
  await delivery;

  assert.deepEqual(f.calls.filter(({ method }) => method === "chat.postMessage").map(({ token }) => token), [config.botToken, config.botToken]);
  assert.deepEqual(f.intents.map(({ status, runId, target }) => [status, runId, target.accountId]), [
    ["in_flight", opts.runId, "default"], ["committed", opts.runId, "default"],
    ["in_flight", opts.runId, "default"], ["committed", opts.runId, "default"],
  ]);
  const [firstStart, firstReceipt, secondStart, secondReceipt] = f.intents;
  assert.equal(firstStart.operationId, firstReceipt.operationId);
  assert.equal(secondStart.operationId, secondReceipt.operationId);
  assert.notEqual(firstStart.operationId, secondStart.operationId);
  assert.deepEqual([firstReceipt.platformReceipt?.messageId, secondReceipt.platformReceipt?.messageId], [...f.messages.keys()]);
  assert.equal([...f.messages.values()].join(""), body);
});

test("concurrent bare and prefixed Slack user targets share one DM open per user", async (t) => {
  const f = fixture(t);
  const opening = gate();
  f.controls.slack = async (method, args) => {
    if (method === "conversations.open") {
      await opening.promise;
      return { ok: true, channel: { id: `D${args.users}` } };
    }
  };
  await f.start();
  const deliveries = Promise.all(["user:U123", "U123", "W456", "  UsEr: W456  "].map((channelId) => f.medium.deliver({ channelId }, "hi")));
  try {
    await until(() => f.calls.filter(({ method }) => method === "conversations.open").length >= 2);
    assert.ok(!f.calls.some(({ method }) => method === "chat.postMessage"));
  } finally {
    opening.resolve();
  }
  await deliveries;
  assert.deepEqual(f.calls.filter(({ method }) => method === "conversations.open").map(({ args }) => args.users), ["U123", "W456"]);
  assert.deepEqual(f.calls.filter(({ method }) => method === "chat.postMessage").map(({ args }) => args.channel).sort(),
    ["DU123", "DU123", "DW456", "DW456"]);
});

test("a stale DM mapping is dropped after Slack rejects the post, and the next delivery reopens it", async (t) => {
  const f = fixture(t);
  await f.start();
  for (const [index, code] of ["channel_not_found", "not_in_channel", "is_archived"].entries()) {
    const target = { channelId: `U${index}` };
    const staleChannel = `DOLD${index}`;
    const freshChannel = `DNEW${index}`;
    let stale = false;
    f.controls.slack = async (method, args) => {
      if (method === "conversations.open") return { ok: true, channel: { id: stale ? freshChannel : staleChannel } };
      if (method === "chat.postMessage" && stale && args.channel === staleChannel) throw slackPlatformError(code);
    };
    const since = f.calls.length;
    await f.medium.deliver(target, "before");
    stale = true;
    await assert.rejects(f.medium.deliver(target, "rejected"), { message: `An API error occurred: ${code}` });
    await f.medium.deliver(target, "after");
    assert.deepEqual(f.calls.slice(since).map(({ method, args }) => [method, args.channel ?? args.users]), [
      ["conversations.open", target.channelId], ["chat.postMessage", staleChannel], ["chat.postMessage", staleChannel],
      ["conversations.open", target.channelId], ["chat.postMessage", freshChannel],
    ]);
  }
});

test("a timed-out DM open does not poison a later retry, even if Slack responds late", async (t) => {
  const f = fixture(t, { dmOpenTimeoutMs: 20 });
  const late = gate();
  f.controls.slack = async (method) => {
    if (method === "conversations.open") {
      await late.promise;
      return { ok: true, channel: { id: "DLATE" } };
    }
  };
  await f.start();
  const target = { channelId: "U123" };
  let outcome: { error?: unknown } | undefined;
  void f.medium.deliver(target, "too late").then(() => { outcome = {}; }, (error: unknown) => { outcome = { error }; });
  try {
    await until(() => outcome);
    assert.match(String(outcome?.error), /timeout/i);
    assert.ok(!f.calls.some(({ method }) => method === "chat.postMessage"));
    f.controls.slack = async () => undefined;
    await f.medium.deliver(target, "retry");
  } finally {
    late.resolve();
  }
  await f.medium.deliver(target, "reuse");
  assert.deepEqual(f.calls.filter(({ method }) => method === "conversations.open").map(({ args }) => args.users), ["U123", "U123"]);
  assert.deepEqual(f.calls.filter(({ method }) => method === "chat.postMessage").map(({ args }) => [args.channel, args.markdown_text]),
    [["D123", "retry"], ["D123", "reuse"]]);
});

test("shutdown rejects an open with no deadline and restart reopens the DM", async (t) => {
  const f = fixture(t, { dmOpenTimeoutMs: 0 });
  const pending = gate();
  f.controls.slack = async (method) => { if (method === "conversations.open") await pending.promise; };
  let deliveryError: unknown;
  f.controls.dispatch = async (input) => {
    try {
      await f.medium.deliver({ channelId: "user:W123" }, "interrupted");
    } catch (error) {
      deliveryError = error;
    }
    return done(input);
  };
  await f.start();
  try {
    await f.emit();
    await until(() => f.calls.some(({ method }) => method === "conversations.open"));
    let stopped = false;
    const stop = f.medium.stop().then(() => { stopped = true; });
    await until(() => stopped);
    await stop;
    assert.match(String(deliveryError), /stopped/i);
    assert.ok(!f.calls.some(({ method }) => method === "chat.postMessage"));
    f.controls.slack = async () => undefined;
    await f.start();
    await f.medium.deliver({ channelId: "W123" }, "after restart");
    assert.equal(f.calls.at(-1)?.args.channel, "D123");
    assert.equal(f.calls.filter(({ method }) => method === "conversations.open").length, 2);
  } finally {
    pending.resolve();
  }
});

test("medium delivery accepts a bare user ID and retries a failed DM resolution", async (t) => {
  const f = fixture(t);
  await f.start();
  f.controls.slack = async method => method === "conversations.open" ? { ok: true } : undefined;
  await assert.rejects(f.medium.deliver({ channelId: "U123" }, "hi"), /no DM channel ID/);
  assert.ok(!f.calls.some(({ method }) => method === "chat.postMessage"));
  f.controls.slack = async () => undefined;
  await f.medium.deliver({ channelId: "U123" }, "hi");
  assert.equal(f.calls.at(-1)?.args.channel, "D123");
});

test("preview, delivery and message send resolve the same Slack aliases and share DM opens", async (t) => {
  const f = fixture(t);
  assert.ok(f.medium.previewDelivery);
  assert.deepEqual(await f.medium.previewDelivery({ channelId: "user:U123" }), { channelId: "D123" });
  assert.deepEqual(await f.medium.previewDelivery({ channelId: "U123" }), { channelId: "D123" });
  assert.deepEqual(await f.medium.previewDelivery({ channelId: "channel:C123", threadId: "1.0" }),
    { channelId: "C123", threadId: "1.0" });
  assert.deepEqual(f.calls.map(({ method }) => method), ["conversations.open"]);
  assert.equal(f.calls[0].args.users, "U123");
  await f.start();
  await f.emit(event("1.0"));
  await until(() => f.dispatches.length === 1);
  for (const [alias, id] of [
    ["channel:C123", "C123"], ["<#C123|room>", "C123"], ["C123", "C123"], ["G123", "G123"], ["slack:D123", "D123"],
    ["user:U123", "D123"], ["U123", "D123"], ["W123", "D123"], ["D123", "D123"],
  ]) {
    const threadId = "2.0";
    assert.deepEqual(await f.medium.previewDelivery({ channelId: alias, threadId }), { channelId: id, threadId });
    await f.medium.deliver({ channelId: alias, threadId }, "medium");
    await f.tool("message", { action: "send", target: alias, threadId, text: "tool" });
    assert.deepEqual(f.calls.filter(({ method }) => method === "chat.postMessage").slice(-2).map(({ args }) =>
      [args.channel, args.thread_ts, args.markdown_text]), [[id, threadId, "medium"], [id, threadId, "tool"]]);
  }
  assert.deepEqual(f.calls.filter(({ method }) => method === "conversations.open").map(({ args }) => args.users), ["U123", "W123"]);
});

test("medium delivery posts native Block Kit arrays and envelopes to the SDK thread target", async (t) => {
  const f = fixture(t);
  await f.start();
  const target = { channelId: "C123", threadId: "1.0" };
  const blocks = [{ type: "section", text: { type: "plain_text", text: "Native content" } }];
  for (const native of [blocks, { blocks }]) {
    const delivery = await f.medium.deliver(target, "", { native });
    assert.ok(delivery.messageId);
    assert.equal(f.messages.get(delivery.messageId), "Slack message");
    assert.equal(f.calls.at(-1)?.args.thread_ts, target.threadId);
    assert.deepEqual(f.calls.at(-1)?.args.blocks, blocks);
    assert.equal(f.calls.at(-1)?.args.text, "Slack message");
    assert.equal("markdown_text" in f.calls.at(-1)!.args, false);
  }
});

const PROSE = "**bold** and *italic* with [docs](https://example.com)";
/** The formatting fields of every post and edit, without the undefined ones the Web API drops. */
const bodies = (f: ReturnType<typeof fixture>) => f.calls
  .filter(({ method }) => method === "chat.postMessage" || method === "chat.update")
  .map(({ method, args }) => [method, Object.fromEntries(["markdown_text", "text", "blocks"]
    .filter((key) => args[key] !== undefined).map((key) => [key, args[key]]))]);

for (const formatMrkdwn of [true, false]) {
  const body = formatMrkdwn ? { markdown_text: PROSE } : { text: PROSE };
  const field = Object.keys(body)[0];

  test(`message send, edit and medium delivery without blocks use ${field} when formatMrkdwn is ${formatMrkdwn}`, async (t) => {
    const f = fixture(t, { formatMrkdwn });
    await f.start();
    await f.emit(event("1.0"));
    await until(() => f.dispatches.length === 1);
    const post = await f.tool("message", { action: "send", text: PROSE });
    await f.tool("message", { action: "edit", ts: post.details?.ts, text: PROSE });
    await f.medium.deliver({ channelId: "C123" }, PROSE);
    assert.deepEqual(bodies(f), [["chat.postMessage", body], ["chat.update", body], ["chat.postMessage", body]]);
  });

  test(`legacy drafts and finals use ${field} when formatMrkdwn is ${formatMrkdwn}`, async (t) => {
    const f = fixture(t, { formatMrkdwn, nativeStreaming: false, streamThrottleMs: 0 });
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: "**bold**" });
      await until(() => f.messages.size === 1);
      return done(input, PROSE);
    };
    await f.start();
    await f.emit();
    await until(() => [...f.messages.values()].includes(PROSE));
    assert.deepEqual(bodies(f), [["chat.postMessage", { [field]: "**bold**" }], ["chat.update", body]]);
  });

  for (const path of ["streamed", "rewritten", "rejected"] as const) {
    test(`a ${path} native reply keeps its Markdown untouched when formatMrkdwn is ${formatMrkdwn}`, async (t) => {
      const f = fixture(t, { formatMrkdwn, streamBufferSize: 1 });
      f.controls.slack = async (method) => {
        if (method === "chat.startStream") {
          if (path === "rejected") throw slackPlatformError("thread_not_found");
          f.messages.set("native", "");
        }
        if (/^chat\.(start|append|stop)Stream$/.test(method)) return { ok: true, ts: "native" };
      };
      f.controls.dispatch = async (input) => {
        input.onEvent?.({ type: "delta", text: path === "rewritten" ? "Draft" : PROSE });
        await until(() => f.calls.some(({ method }) => method === "chat.startStream"));
        return done(input, PROSE);
      };
      await f.start();
      await f.emit();
      await until(() => f.intents.at(-1)?.status === "committed");
      if (path !== "rewritten") {
        const start = f.calls.find(({ method }) => method === "chat.startStream");
        assert.deepEqual(start?.args.chunks, [{ type: "markdown_text", text: PROSE }]);
      }
      assert.deepEqual(bodies(f), path === "streamed" ? []
        : [[path === "rewritten" ? "chat.update" : "chat.postMessage", body]]);
    });
  }
}

test("message sends and edits with blocks keep raw text and blocks, including overflow chunks", async (t) => {
  const f = fixture(t);
  await f.start();
  await f.emit(event("1.0"));
  await until(() => f.dispatches.length === 1);
  const blocks = [{ type: "section", text: { type: "mrkdwn", text: "*Native*" } }];
  const post = await f.tool("message", { action: "send", text: PROSE, blocks });
  await f.tool("message", { action: "edit", ts: post.details?.ts, text: PROSE, blocks });
  await f.tool("message", { action: "send", text: "x".repeat(4000), blocks });
  assert.deepEqual(bodies(f), [
    ["chat.postMessage", { text: PROSE, blocks }], ["chat.update", { text: PROSE, blocks }],
    ["chat.postMessage", { text: "x".repeat(3900), blocks }], ["chat.postMessage", { text: "x".repeat(100) }],
  ]);
});

test("subagent card posts and edits keep text and blocks without markdown_text", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardDelayMs: 0, subagentCardUpdateIntervalMs: 0 });
  await f.start();
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await publish({ type: "spawned", child });
  await until(() => f.messages.size === 1);
  await publish({ type: "ended", child: { ...child, status: "completed" } });
  await until(() => f.calls.some(({ method }) => method === "chat.update"));
  const cards = bodies(f);
  assert.deepEqual(new Set(cards.map(([method]) => method)), new Set(["chat.postMessage", "chat.update"]));
  for (const [, body] of cards) assert.deepEqual(Object.keys(body), ["text", "blocks"]);
});

test("an untagged follow-up waits for its tagged root to finish enrichment and commit", async (t) => {
  const f = fixture(t, { requireMention: true, labelSenders: true });
  const enrichRoot = gate();
  f.controls.slack = async (method, args) => {
    if (method === "users.info" && args.user === "U123") await enrichRoot.promise;
    return undefined;
  };
  await f.start();
  try {
    f.emit(event("1.0", { type: "app_mention", text: "<@UBOT> start thread" }));
    await until(() => f.log.includes("users.info"));
    f.emit(event("2.0", { user: "U456", thread_ts: "1.0", text: "untagged follow-up" }));
    await delay(0);
    assert.equal(f.committed.size, 0);
    assert.ok(!f.log.includes("ack"), "the untagged reply was ACKed before the root committed");
  } finally {
    enrichRoot.resolve();
  }
  await f.medium.stop();
  assert.deepEqual([...f.committed.values()].map(({ displayText }) => displayText), ["<@UBOT> start thread", "untagged follow-up"]);
  assert.equal(f.log.filter((entry) => entry === "ack").length, 2);
  assert.equal(f.dispatches.length, 2);
  assert.equal(f.dispatches[1].sessionId, f.dispatches[0].sessionId);
});

test("late thread join keeps history out of clean user text while preserving @mentions verbatim", async (t) => {
  const f = fixture(t, { requireMention: true, initialHistoryLimit: 5, labelSenders: true });
  f.controls.slack = async (method) => {
    if (method !== "conversations.replies") return;
    return { ok: true, messages: [1, 2, 4, 3, 5, 6, 7].map((n) => ({ ts: `${n}.0`, user: "U123", text: `message ${n}` })) };
  };
  await f.start();
  // Queue the next reply while the first join is still being admitted.
  await Promise.all([
    f.emit(event("7.0", { type: "app_mention", thread_ts: "1.0", text: "  <@UBOT> join us  " })),
    f.emit(event("8.0", { thread_ts: "1.0", text: "  next turn  " })),
  ]);
  await f.medium.stop();

  assert.deepEqual(f.calls.filter(({ method }) => method === "conversations.replies").map(({ args }) => args), [
    { channel: "C123", ts: "1.0", limit: 7 },
  ]);
  assert.deepEqual(f.dispatches.map(({ prompt }) => prompt), [
    "<slack_thread_history>\nAvery Lee (U123): message 2\nAvery Lee (U123): message 3\nAvery Lee (U123): message 4\nAvery Lee (U123): message 5\nAvery Lee (U123): message 6\n</slack_thread_history>\n\nFrom: Avery Lee (U123)\n<@UBOT> join us",
    "From: Avery Lee (U123)\nnext turn",
  ]);
  assert.deepEqual([...f.committed.values()].map(({ displayText }) => displayText), ["<@UBOT> join us", "next turn"]);
  assert.deepEqual(f.dispatches.map(({ cleanUserText }) => cleanUserText), ["<@UBOT> join us", "next turn"]);
});

test("a channel can opt into thread history and a timed-out fetch still commits the join", async (t) => {
  const f = fixture(t, { channels: { C123: { initialHistoryLimit: 1 } }, enrichmentTimeoutMs: 15 });
  const fetch = gate();
  f.controls.slack = async (method) => {
    if (method === "conversations.replies") {
      await fetch.promise;
      return { ok: true, messages: [{ ts: "1.0", text: "too late" }] };
    }
  };
  await f.start();
  try {
    f.emit(event("2.0", { thread_ts: "1.0" }));
    await until(() => f.dispatches.length === 1);
    await f.emit(event("3.0", { thread_ts: "1.0", text: "still here" }));
  } finally {
    fetch.resolve();
  }
  await f.medium.stop();
  assert.deepEqual(f.calls.filter(({ method }) => method === "conversations.replies").map(({ args }) => args), [
    { channel: "C123", ts: "1.0", limit: 3 },
  ]);
  assert.deepEqual(f.dispatches.map(({ prompt }) => prompt), ["hello", "still here"]);
});

test("participating thread wakes without re-tagging and NO_REPLY stays completely quiet without flashing", async (t) => {
  const f = fixture(t, { requireMention: true, wakeOnParticipatingThread: true, allowSilentReply: true, streamBufferSize: 1, ackReaction: "eyes" });
  const streamFactory = t.mock.method(WebClient.prototype, "chatStream");
  f.controls.dispatch = async (input) => {
    if (input.prompt.includes("ignore this banter")) {
      const wrapped = input.prompt.includes("wrapped");
      input.onEvent?.({ type: "delta", text: wrapped ? "`NO_" : "NO_" });
      await delay(10);
      input.onEvent?.({ type: "delta", text: wrapped ? "REPLY`" : "REPLY" });
      await delay(10);
      return done(input, wrapped ? "`NO_REPLY`" : "NO_REPLY");
    }
    return done(input, "answered");
  };
  await f.start();
  // 1. Untagged top-level channel message is ignored
  await f.emit(event("10.1", { text: "random chatter" }));
  assert.equal(f.dispatches.length, 0);
  // 2. Tagged root starts a participating thread
  await f.emit(event("10.2", { type: "app_mention", text: "<@UBOT> start thread" }));
  await until(() => f.messages.size === 1);
  assert.equal(f.dispatches.length, 1);
  assert.doesNotMatch(f.dispatches[0].prompt, /NO_REPLY/);
  assert.deepEqual((f.committed.get("slack:default:C123:10.2") as { addressing?: unknown })?.addressing,
    { mentioned: true, selfMention: "<@UBOT>", allowSilentReply: false });
  // 3. Untagged follow-up in that thread wakes automatically and suppresses NO_REPLY without posting a draft
  const chatWrites = () => f.calls.filter(({ method }) => method.startsWith("chat.")).length;
  for (const [index, form] of ["plain", "wrapped"].entries()) {
    const writesBefore = chatWrites();
    const ts = `10.${3 + index}`;
    await f.emit(event(ts, { thread_ts: "10.2", text: `ignore this banter (${form})` }));
    await until(() => f.calls.some(({ method, args }) => method === "reactions.remove" && args.timestamp === ts));
    assert.doesNotMatch(f.dispatches[1 + index].prompt, /\[Slack:.*NO_REPLY/);
    assert.deepEqual((f.committed.get(`slack:default:C123:${ts}`) as { addressing?: unknown })?.addressing,
      { mentioned: false, selfMention: "<@UBOT>", allowSilentReply: true });
    assert.equal(chatWrites(), writesBefore, `${form} NO_REPLY must not flash a draft`);
  }
  // 4. Disabling wakeOnParticipatingThread requires mention again
  await f.reload({ requireMention: true, wakeOnParticipatingThread: false });
  await f.emit(event("10.5", { thread_ts: "10.2", text: "another untagged reply" }));
  await f.medium.stop();
  assert.equal(f.dispatches.length, 3);
  assert.equal(streamFactory.mock.callCount(), 0, "silent and single-shot replies must not construct a stream");
});

test("observeAmbient.channels rejects malformed values instead of silently widening to all channels", () => {
  for (const bad of ["C_OBS", [123], [""], [" "], { C_OBS: true }]) {
    assert.throws(() => normalizeSlackConfig({ observeAmbient: { enabled: true, channels: bad } }, "/tmp"), /observeAmbient\.channels/);
  }
});

test("a bare @mention wakes the bot both at top level and inside a thread without synthetic placeholder text", async (t) => {
  const f = fixture(t, { requireMention: true, initialHistoryLimit: 10 });
  f.controls.slack = async (method) => {
    if (method === "conversations.replies") {
      return { ok: true, messages: [{ ts: "9.0", user: "U_FRED", text: "Hey Bill, please run this task" }, { ts: "9.1", user: "U123", text: "<@UBOT>" }] };
    }
  };
  await f.start();
  await f.emit(event("1.0", { text: "<@UBOT>" }));
  await f.emit(event("9.1", { thread_ts: "9.0", text: "<@UBOT>" }));
  await until(() => f.dispatches.length === 2);
  await f.medium.stop();
  assert.equal(f.dispatches[0].prompt, "<@UBOT>");
  assert.match(f.dispatches[1].prompt, /<slack_thread_history>[\s\S]*Hey Bill, please run this task/);
  assert.match(f.dispatches[1].prompt, /<@UBOT>/);
  assert.doesNotMatch(f.dispatches[1].prompt, /\[Mentioned in thread\]/);
});

test("proactive bot-started thread wakes without mention, creates session, and labels bot messages in history", async (t) => {
  const f = fixture(t, {
    requireMention: true, wakeOnParticipatingThread: true, allowSilentReply: true,
    initialHistoryLimit: 5, labelSenders: true,
  });
  t.mock.method(console, "warn", () => {});
  f.controls.slack = async (method, args) => {
    if (method === "users.info" && args.user === "UBOT") throw slackPlatformError("user_not_found");
    if (method === "conversations.replies") {
      return {
        ok: true,
        messages: [
          { ts: "1.0", user: "UBOT", bot_profile: { id: "BSELF", name: "Helper Bot" }, text: "Daily digest is ready" },
          { ts: "1.5", bot_id: "BOTHER", username: "Release Bot", text: "v1.2 deployed" },
          { ts: "2.0", user: "U123", text: "looks good" },
        ],
      };
    }
  };
  const cfg = normalizeSlackConfig({ ...config, requireMention: true, wakeOnParticipatingThread: true }, stateDir);
  assert.equal(classifySlackEvent(event("2.0", { thread_ts: "1.0", parent_user_id: "UBOT" }), cfg, "UBOT")?.participatingThread, true);
  assert.equal(classifySlackEvent(event("2.0", { thread_ts: "1.0", parent_user_id: "UBOT" }),
    { ...cfg, wakeOnParticipatingThread: false }, "UBOT"), null);

  await f.start();
  await f.emit(event("2.0", { thread_ts: "1.0", parent_user_id: "UBOT", text: "looks good" }));
  await f.medium.stop();

  assert.equal(f.dispatches.length, 1);
  assert.equal(f.dispatches[0].sessionKey, "slack:channel:C123:thread:1.0");
  assert.ok(f.host.transcripts.getSessionByKey("slack:channel:C123:thread:1.0"));
  assert.deepEqual(f.calls.filter(({ method }) => method === "conversations.replies").map(({ args }) => args), [
    { channel: "C123", ts: "1.0", limit: 7 },
  ]);
  assert.match(
    f.dispatches[0].prompt,
    /^<slack_thread_history>\nHelper Bot \(UBOT\): Daily digest is ready\nRelease Bot: v1\.2 deployed\n<\/slack_thread_history>\n\nFrom: Avery Lee \(U123\)\nlooks good$/,
  );
  assert.deepEqual((f.committed.get("slack:default:C123:2.0") as { addressing?: unknown })?.addressing,
    { mentioned: false, selfMention: "<@UBOT>", allowSilentReply: true });
  // Defaults match slack-labels (`labelSenders: true`), `<@UBOT|Bill>` counts as a mention for both routing and ambient exclusion,
  // and unterminated `<@UBOT|` does not falsely match.
  const defaults = normalizeSlackConfig({ appToken: "xapp-1", botToken: "xoxb-1", groupPolicy: "open", observeAmbient: { enabled: true } }, stateDir);
  assert.equal(defaults.labelSenders, true);
  assert.equal(classifySlackEvent(event("3.0", { text: "<@UBOT|Bill> check this" }), defaults, "UBOT")?.mentioned, true);
  assert.equal(ambientSlackEvent(event("3.0", { text: "<@UBOT|Bill> check this" }), defaults, "UBOT"), null);
  assert.equal(classifySlackEvent(event("3.1", { text: "<@UBOT|unterminated" }), defaults, "UBOT"), null);
});

test("pre-1.13 host retains the legacy NO_REPLY hint on unmentioned shared turns", async (t) => {
  const legacy = fixture(t, { requireMention: false, allowSilentReply: true }, false, undefined, 12);
  await legacy.start();
  await legacy.emit(event("3.2", { text: "side chatter" }));
  await until(() => legacy.dispatches.length === 1);
  await legacy.medium.stop();
  assert.match(legacy.dispatches[0].prompt, /\[Slack: You were not @mentioned directly\. Reply NO_REPLY/);
});

test("proactive bot reply in another user's thread wakes via outbound tracker and reuses replies fallback without duplicate fetches", async (t) => {
  const f = fixture(t, { requireMention: true, wakeOnParticipatingThread: true, initialHistoryLimit: 0, labelSenders: true });
  f.controls.slack = async (method, args) => {
    if (method !== "conversations.replies") return;
    if (args.ts === "10.0") {
      return { ok: true, messages: [{ ts: "10.0", user: "UOTHER", text: "unrelated thread" }] };
    }
    if (args.ts === "20.0") {
      return {
        ok: true,
        messages: [
          { ts: "20.0", user: "UOTHER", text: "anyone here?" },
          { ts: "20.1", bot_id: "BSELF", bot_profile: { id: "BSELF", name: "Helper Bot" }, text: "proactive alert" },
          { ts: "20.2", user: "U123", text: "thanks!" },
        ],
      };
    }
  };
  const replyCalls = (ts: string) => f.calls.filter(({ method, args }) => method === "conversations.replies" && args.ts === ts);
  await f.start();

  // 1. Thread 10.0 starts as a negative miss, then bot proactively delivers into it -> invalidates miss and hits 0-API fast path
  await f.emit(event("10.1", { thread_ts: "10.0", parent_user_id: "UOTHER", text: "before bot joined" }));
  assert.equal(f.dispatches.length, 0);
  assert.equal(replyCalls("10.0").length, 1);

  await f.medium.deliver({ channelId: "C123", threadId: "10.0" }, "jumping in");
  await f.emit(event("10.2", { thread_ts: "10.0", parent_user_id: "UOTHER", text: "after bot joined" }));
  await until(() => f.dispatches.length === 1);
  assert.equal(f.dispatches[0].sessionKey, "slack:channel:C123:thread:10.0");
  assert.equal(replyCalls("10.0").length, 1, "outbound tracker must wake without calling conversations.replies again");

  // 2. Thread 20.0 has an external/pre-restart bot reply -> fallback fetches conversations.replies ONCE and reuses it for thread history
  await f.reload({ initialHistoryLimit: 5 });
  await f.emit(event("20.2", { thread_ts: "20.0", parent_user_id: "UOTHER", text: "thanks!" }));
  await f.emit(event("20.3", { thread_ts: "20.0", parent_user_id: "UOTHER", text: "one more thing" }));
  await f.medium.stop();

  assert.equal(replyCalls("20.0").length, 1, "fallback check and thread history must share one conversations.replies call");
  assert.equal(f.dispatches.length, 3);
  assert.equal(f.dispatches[1].sessionKey, "slack:channel:C123:thread:20.0");
  assert.equal(
    f.dispatches[1].prompt,
    "<slack_thread_history>\nAvery Lee (UOTHER): anyone here?\nHelper Bot (UBOT): proactive alert\n</slack_thread_history>\n\nFrom: Avery Lee (U123)\nthanks!",
  );
  assert.equal(f.dispatches[2].prompt, "From: Avery Lee (U123)\none more thing");
});

test("participation probes leave rate limits to Slack redelivery and cache only permanent errors and misses", async (t) => {
  let requests = 0;
  const url = await slackServer(t, (req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url === "/api/auth.test") return res.end('{"ok":true,"user_id":"UBOT"}');
    assert.equal(req.url, "/api/conversations.replies");
    if (++requests === 1) return res.writeHead(429, { "retry-after": "0" }).end('{"ok":false,"error":"ratelimited"}');
    if (requests === 2) return res.end('{"ok":false,"error":"missing_scope"}');
    res.end('{"ok":true,"messages":[{"ts":"30.0","user":"UOTHER","text":"human only"}]}');
  });
  const f = fixture(t, { requireMention: true, wakeOnParticipatingThread: true, threadParticipationCacheMs: 60_000 }, false, url);
  await f.start();

  // Transient error leaves the event unacknowledged so Slack redelivers, without poisoning the negative cache
  const unacked = f.emit(event("30.1", { thread_ts: "30.0", parent_user_id: "UOTHER", text: "first" }));
  void unacked.catch(() => {});
  await until(() => f.warnings.length === 1);
  assert.equal(requests, 1, "the SDK must not retry a rate-limited probe");
  assert.equal(f.log.filter((entry) => entry === "ack").length, 0);

  // Permanent error logs a warning, ACKs, and caches the negative miss
  t.mock.timers.enable({ apis: ["Date"] });
  await f.emit(event("30.2", { thread_ts: "30.0", parent_user_id: "UOTHER", text: "second" }));
  assert.equal(requests, 2);
  assert.equal(f.warnings.length, 2);
  t.mock.timers.tick(59_999);
  await f.emit(event("30.3", { thread_ts: "30.0", parent_user_id: "UOTHER", text: "third" }));
  assert.equal(requests, 2);

  // After TTL expires, a normal negative lookup is cached for the full TTL
  t.mock.timers.tick(1);
  await f.emit(event("30.4", { thread_ts: "30.0", parent_user_id: "UOTHER", text: "fourth" }));
  assert.equal(requests, 3);
  t.mock.timers.tick(59_999);
  await f.emit(event("30.5", { thread_ts: "30.0", parent_user_id: "UOTHER", text: "fifth" }));
  assert.equal(requests, 3);

  // Setting threadParticipationCacheMs: 0 disables negative caching
  await f.reload({ threadParticipationCacheMs: 0 });
  await f.emit(event("30.6", { thread_ts: "30.0", parent_user_id: "UOTHER", text: "sixth" }));
  await f.emit(event("30.7", { thread_ts: "30.0", parent_user_id: "UOTHER", text: "seventh" }));
  await f.medium.stop();

  assert.equal(requests, 5);
  assert.equal(f.dispatches.length, 0);
});

test("wakeOnParticipatingThread: false drops unmentioned replies even on bot-started threads", async (t) => {
  const f = fixture(t, { requireMention: true, wakeOnParticipatingThread: false });
  await f.start();
  const root = await f.medium.deliver({ channelId: "C123" }, "proactive root");
  assert.ok(root.messageId);
  await f.emit(event("40.1", { thread_ts: root.messageId, parent_user_id: "UBOT", text: "unmentioned reply" }));
  assert.equal(f.dispatches.length, 0);
  assert.equal(f.calls.filter(({ method }) => method === "conversations.replies").length, 0);

  await f.emit(event("40.2", { thread_ts: root.messageId, parent_user_id: "UBOT", text: "<@UBOT> explicit mention" }));
  await f.medium.stop();
  assert.equal(f.dispatches.length, 1);
  assert.equal(f.dispatches[0].prompt, "<@UBOT> explicit mention");
});

type PlanTaskJson = { task_id: string; title: string; status: string; details?: unknown; output?: unknown };
type PlanJson = { type: "plan"; title: string; tasks: PlanTaskJson[] };

function planIn(args: Record<string, unknown> | undefined): PlanJson {
  const blocks = Array.isArray(args?.blocks) ? args.blocks as { type?: unknown }[] : [];
  assert.deepEqual(blocks.map(({ type }) => type), ["plan"]);
  return blocks[0] as PlanJson;
}

function planRows(plan: PlanJson) {
  return plan.tasks.map(({ task_id, title, status }) => [task_id, title, status]);
}

function cardWrites(f: ReturnType<typeof fixture>) {
  return f.calls.filter(({ method }) => method === "chat.postMessage" || method === "chat.update");
}

// The SDK forwards report_progress steps on progress events without declaring them yet.
function planProgressEvent(child: ChildRunInfo, fields: Record<string, unknown>): ChildLifecycleEvent {
  return { ...childProgress(child), activityKind: "milestone", ...fields } as ChildLifecycleEvent;
}

test("parallel open cards share Retry-After and converge after rejected creates and edits", async t => {
  const f = fixture(t, { subagentCards: true, subagentCardUpdateIntervalMs: 0 });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map(listener => listener(event)));
  const children = Array.from({ length: 5 }, (_, i) => ({ ...researchChild(), runId: `parallel-${i}` }));
  await f.start();
  const [first, ...rest] = children;
  await publish({ type: "spawned", child: first });
  const reject = new Set(["chat.update", "chat.postMessage"]);
  f.controls.slack = async method => {
    if (reject.delete(method)) throw { code: ErrorCode.RateLimitedError, retryAfter: 0.05 };
  };
  await publish(planProgressEvent(first, { statusText: "[check] Reviewing" }));
  const rejectedAt = cardWrites(f).at(-1)!.at;
  for (const child of rest) await publish({ type: "spawned", child });
  assert.equal(cardWrites(f).length, 2, "other cards wait too");
  await until(() => f.cardIds.size === children.length && !!f.messages.get(f.cardIds.get(first.runId)!)?.includes("Reviewing"));
  assert.ok(cardWrites(f).slice(2).every(write => write.at - rejectedAt >= 45));
  assert.equal(cardWrites(f).filter(write => write.method === "chat.update").length, 2);
  assert.equal(f.messages.size, children.length);
});

test("plan cards render report_progress steps with a live Working row and X/Y complete header", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardUpdateIntervalMs: 0 });
  assert.equal(normalizeSlackConfig({}, stateDir).subagentCardStyle, "plan");
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();
  await publish({ type: "spawned", child });
  assert.deepEqual(planRows(planIn(cardWrites(f)[0].args)), [[child.runId, "Research", "in_progress"]]);
  assert.equal(planIn(cardWrites(f)[0].args).title, "Research — 0/1 complete");

  await publish(planProgressEvent(child, { statusText: "[plan] Two steps", steps: [
    { id: "gather", title: "Gather sources", status: "in_progress" }, { id: "write", title: "Write report", status: "pending" },
  ] }));
  let plan = planIn(cardWrites(f).at(-1)?.args);
  assert.equal(plan.title, "Research — 0/2 complete");
  assert.deepEqual(planRows(plan), [
    [`${child.runId}:working`, "Working", "pending"],
    [`${child.runId}:gather`, "Gather sources", "in_progress"],
    [`${child.runId}:write`, "Write report", "pending"],
  ]);
  assert.match(JSON.stringify(plan.tasks[0].details), /\[plan\] Two steps/);

  await publish({ ...childProgress(child), activityKind: "tool_start", toolName: "bash", statusText: "bash -lc 'cat secret.txt'" });
  assert.deepEqual(planRows(planIn(cardWrites(f).at(-1)?.args))[0], [`${child.runId}:working`, "Running a command", "pending"]);

  const beforeReport = cardWrites(f).length;
  await publish({ ...childProgress(child), activityKind: "tool_start", toolName: "report" });
  await publish({ ...childProgress(child), activityKind: "tool_end", toolName: "report" });
  await publish({ ...childProgress(child), activityKind: "routine", toolName: "report" });
  assert.equal(cardWrites(f).length, beforeReport);
  await publish(planProgressEvent(child, { statusText: "[write] Drafting", planTitle: "Report", steps: [
    { id: "gather", title: "Gather sources", status: "complete" }, { id: "write", title: "Write report", status: "in_progress" },
  ] }));
  plan = planIn(cardWrites(f).at(-1)?.args);
  assert.equal(plan.title, "Report — 1/2 complete");
  assert.deepEqual(plan.tasks.map(({ status }) => status), ["pending", "complete", "in_progress"]);

  await publish({ type: "ended", child: { ...child, status: "completed", endedAt: Date.now(), resultText: "**Found** it" } });
  await until(() => f.messages.get(f.cardIds.get(child.runId)!)?.includes("Found it"));
  plan = planIn(cardWrites(f).at(-1)?.args);
  assert.equal(plan.title, "Report — 2/2 complete");
  assert.deepEqual(planRows(plan), [
    [`${child.runId}:gather`, "Gather sources", "complete"], [`${child.runId}:write`, "Write report", "complete"],
  ]);
  assert.match(JSON.stringify(plan.tasks[1].output), /Found it/);
  assert.equal(f.messages.get(f.cardIds.get(child.runId)!),
    "Research — completed\nReport — 2/2 complete\n✓ Gather sources\n✓ Write report\nFound it");
  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 1);
  assert.doesNotMatch(JSON.stringify(cardWrites(f).map(({ args }) => args)), /bash|secret/);
});

test("plan cards fall back to sections on invalid_blocks and report failure with the remaining step marked error", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardUpdateIntervalMs: 0 });
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const blockTypes = (args: Record<string, unknown>) => (args.blocks as { type: string }[]).map(({ type }) => type);
  f.controls.slack = async (method, args) => {
    if (method.startsWith("chat.") && blockTypes(args).includes("plan")) throw slackPlatformError("invalid_blocks_format");
  };
  await f.start();
  await publish({ type: "spawned", child });
  await publish(planProgressEvent(child, { statusText: "[plan] Go", steps: [
    { title: "Gather", status: "complete" }, { title: "Write", status: "in_progress", details: "Section 2" },
  ] }));
  await publish({ type: "ended", child: { ...child, status: "failed", endedAt: Date.now(), error: "Timed out" } });
  await until(() => f.messages.get(f.cardIds.get(child.runId)!)?.includes("Timed out"));
  assert.deepEqual(cardWrites(f).map(({ method, args }) => [method, blockTypes(args)[0]]), [
    ["chat.postMessage", "plan"], ["chat.postMessage", "section"], ["chat.update", "section"], ["chat.update", "section"],
  ]);
  assert.equal(f.messages.get(f.cardIds.get(child.runId)!),
    "Research — failed\nFailed · Research — 1/2 complete\n✓ Gather\n✗ Write — Section 2\nTimed out");
  assert.match(JSON.stringify(cardWrites(f).at(-1)?.args.blocks), /Failed · Research — 1\/2 complete\\n✓ Gather\\n✗ Write/);
});

test("plan cards without steps accumulate milestones into a sequential timeline", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardUpdateIntervalMs: 0 });
  const child = researchChild();
  const progress = childProgress(child);
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();
  await publish({ type: "spawned", child });
  await publish({ ...progress, activityKind: "milestone", statusText: "[gather] Reading sources" });
  let plan = planIn(cardWrites(f).at(-1)?.args);
  assert.equal(plan.title, "Research — 0/1 complete");
  assert.deepEqual(planRows(plan), [[`${child.runId}:m1`, "[gather] Reading sources", "in_progress"]]);

  await publish({ ...progress, statusText: "[draft] Writing summary" });
  await publish({ ...progress, activityKind: "tool_start", toolName: "read", statusText: "read /private/notes" });
  plan = planIn(cardWrites(f).at(-1)?.args);
  assert.equal(plan.title, "Research — 1/2 complete");
  assert.deepEqual(planRows(plan), [
    [`${child.runId}:m1`, "[gather] Reading sources", "complete"], [`${child.runId}:m2`, "[draft] Writing summary", "in_progress"],
  ]);
  assert.match(JSON.stringify(plan.tasks[1].details), /Reading a file/);
  assert.match(String(cardWrites(f).at(-1)?.args.text), /✓ \[gather\] Reading sources\n▸ \[draft\] Writing summary/);

  await publish({ type: "ended", child: { ...child, status: "completed", endedAt: Date.now(), resultText: "Summary ready" } });
  await until(() => f.messages.get(f.cardIds.get(child.runId)!)?.includes("Summary ready"));
  plan = planIn(cardWrites(f).at(-1)?.args);
  assert.equal(plan.title, "Research — 2/2 complete");
  assert.deepEqual(plan.tasks.map(({ status }) => status), ["complete", "complete"]);
  assert.match(JSON.stringify(plan.tasks[1].output), /Summary ready/);
  assert.ok(cardWrites(f).every(({ args }) => !planIn(args).tasks.some(({ task_id }) => task_id.endsWith(":working"))));
  assert.doesNotMatch(JSON.stringify(cardWrites(f).map(({ args }) => args)), /\/private\/notes/);
});

test("plan blocks never repeat a task_id, and long plan titles keep their label within the title limit", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardUpdateIntervalMs: 0, taskCardTitleMaxChars: 30 });
  const child = researchChild();
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();
  await publish({ type: "spawned", child });
  await publish(planProgressEvent(child, { planTitle: "A very long report title that goes on", steps: [
    { id: "a", title: "One", status: "complete" }, { id: "a", title: "Two" }, { id: "a", title: "Three" },
  ] }));
  let plan = planIn(cardWrites(f).at(-1)?.args);
  assert.deepEqual(plan.tasks.map(({ task_id }) => task_id),
    [`${child.runId}:working`, `${child.runId}:a`, `${child.runId}:a:2`, `${child.runId}:a:3`]);
  assert.equal(plan.title, "A very long re… — 1/3 complete");
  await publish({ type: "ended", child: { ...child, status: "killed", endedAt: Date.now() } });
  await until(() => f.messages.get(f.cardIds.get(child.runId)!)?.includes("cancelled"));
  plan = planIn(cardWrites(f).at(-1)?.args);
  assert.equal(plan.title, "Cancelled · A very long repor…", "the count gives way before the label does");
  assert.equal(new Set(plan.tasks.map(({ task_id }) => task_id)).size, plan.tasks.length);
});

test("terminal plan cards settle pending steps to error and hydrate persisted telemetry after restart", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardUpdateIntervalMs: 0 });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  await f.start();

  // Case 1: completed child with an unreached pending step keeps an honest count and leaves no pending rows.
  const child = researchChild();
  await publish({ type: "spawned", child });
  await publish(planProgressEvent(child, {
    planTitle: "Fix CI",
    steps: [
      { id: "s1", title: "Patch docs", status: "complete" },
      { id: "s2", title: "Run tests", status: "in_progress" },
      { id: "s3", title: "Rerun workflow", status: "pending" },
      { id: "s4", title: "Notify team", status: "pending", details: "Waiting on GitHub" },
    ],
  }));
  await publish({ type: "ended", child: { ...child, status: "completed", endedAt: Date.now(), resultText: "Docs fixed" } });
  await until(() => f.messages.get(f.cardIds.get(child.runId)!)?.includes("Docs fixed"));
  const completedPlan = planIn(cardWrites(f).at(-1)?.args);
  assert.equal(completedPlan.title, "Fix CI — 2/4 complete");
  assert.deepEqual(planRows(completedPlan), [
    [`${child.runId}:s1`, "Patch docs", "complete"],
    [`${child.runId}:s2`, "Run tests", "complete"],
    [`${child.runId}:s3`, "Rerun workflow", "error"],
    [`${child.runId}:s4`, "Notify team", "error"],
  ]);
  assert.match(JSON.stringify(completedPlan.tasks[1].output), /Docs fixed/);
  assert.match(JSON.stringify(completedPlan.tasks[2].details), /Not completed/);
  assert.match(JSON.stringify(completedPlan.tasks[3].details), /Waiting on GitHub/);

  // Case 1b: completed child with NO in_progress step and trailing pending step attaches output to the last complete row (not the error row).
  const noActive = { ...researchChild(), runId: "no-active-run", childSessionId: "no-active-session" };
  await publish({ type: "spawned", child: noActive });
  await publish(planProgressEvent(noActive, {
    planTitle: "Check CI",
    steps: [
      { id: "s1", title: "Patch docs", status: "complete" },
      { id: "s2", title: "Rerun workflow", status: "pending" },
    ],
  }));
  await publish({ type: "ended", child: { ...noActive, status: "completed", endedAt: Date.now(), resultText: "Docs patched" } });
  await until(() => f.messages.get(f.cardIds.get(noActive.runId)!)?.includes("Docs patched"));
  const noActivePlan = planIn(cardWrites(f).at(-1)?.args);
  assert.equal(noActivePlan.title, "Check CI — 1/2 complete");
  assert.match(JSON.stringify(noActivePlan.tasks[0].output), /Docs patched/);
  assert.equal(noActivePlan.tasks[1].output, undefined, "successful output must not land on an unreached error row");

  // Case 2: boot-interrupted child not in memory hydrates planTitle and steps from telemetry and updates cardMessageId.
  const existingTs = "1725550099.000100";
  f.messages.set(existingTs, "stale card");
  const recovered = {
    ...researchChild(),
    runId: "boot-interrupted-run",
    childSessionId: "boot-interrupted-session",
    status: "interrupted" as const,
    cardMessageId: existingTs,
    endedAt: Date.now(),
    error: "Daemon restarted",
    telemetry: {
      planTitle: "Ship release",
      steps: [
        { id: "a", title: "Build", status: "complete" },
        { id: "b", title: "Verify", status: "in_progress" },
        { id: "c", title: "Publish", status: "pending" },
      ],
    },
  } as ChildRunInfo;
  await publish({ type: "ended", child: recovered });
  await until(() => f.messages.get(existingTs)?.includes("Daemon restarted"));
  const update = cardWrites(f).at(-1)!;
  assert.equal(update.method, "chat.update");
  assert.equal(update.args.ts, existingTs);
  const recoveredPlan = planIn(update.args);
  assert.equal(recoveredPlan.title, "Interrupted · Ship release — 1/3 complete");
  assert.deepEqual(planRows(recoveredPlan), [
    ["boot-interrupted-run:a", "Build", "complete"],
    ["boot-interrupted-run:b", "Verify", "error"],
    ["boot-interrupted-run:c", "Publish", "error"],
  ]);
  assert.match(JSON.stringify(recoveredPlan.tasks[2].details), /Interrupted/);
});

test("Dec 25 replay: one titled orchestrator card, and no cards or rows for its workers or cron reviewers", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardUpdateIntervalMs: 0 });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const end = (child: TestChild, resultText: string) =>
    publish({ type: "ended", child: { ...child, status: "completed", endedAt: Date.now(), resultText } });
  const orchestrator: TestChild = { ...researchChild(), runId: "orch-run", childSessionId: "orch", label: "Actuator V1" };
  const workers = Array.from({ length: 10 }, (_, i): TestChild => ({
    ...researchChild(), runId: `worker-${i}`, childSessionId: `worker-${i}`, parentSessionId: "orch", label: `Worker ${i}`, surface: "none",
    // Harness workers normally have no Slack route; some share the orchestrator's thread.
    ...(i % 2 && { medium: "subagent", accountId: null, channelId: null, threadId: null }),
  }));
  const reviewers = Array.from({ length: 3 }, (_, i): TestChild => ({
    ...researchChild(), runId: `review-${i}`, childSessionId: `review-${i}`, parentSessionId: "cron", label: `Reviewer ${i}`, surface: "none",
  }));
  await f.start();
  await publish({ type: "spawned", child: orchestrator });
  for (const child of [...workers, ...reviewers.slice(1)]) await publish({ type: "spawned", child });
  await publish(planProgressEvent(orchestrator, { steps: [
    { id: "a", title: "Compare topologies", status: "complete" }, { id: "b", title: "Price the BOM", status: "in_progress" },
  ] }));
  for (const child of workers) {
    await publish({ ...childProgress(child), activityKind: "milestone", statusText: "[work] Private worker note" });
    await end(child, "Worker result");
  }
  // The first reviewer is only ever seen as an `ended` event.
  for (const child of reviewers) await end(child, "Review result");
  await end(orchestrator, "Study complete");
  await until(() => f.messages.get(f.cardIds.get("orch-run")!)?.includes("Study complete"));

  assert.equal(f.calls.filter(({ method }) => method === "chat.postMessage").length, 1);
  assert.deepEqual([...f.cardIds.keys()], ["orch-run"]);
  assert.deepEqual(cardWrites(f).map(({ args }) => planIn(args).title), [
    "Actuator V1 — 0/1 complete", "Actuator V1 — 1/2 complete", "Actuator V1 — 2/2 complete",
  ]);
  assert.doesNotMatch(JSON.stringify(cardWrites(f).map(({ args }) => args)), /Worker|Reviewer|Review result|worker note/);
});

test("a terminal event never creates a card, even for an eligible orchestrator", async (t) => {
  const f = fixture(t, { subagentCards: true });
  await f.start();
  await Promise.all([...f.childListeners].map((listener) =>
    listener({ type: "ended", child: { ...researchChild(), status: "completed", endedAt: Date.now(), resultText: "Late" } })));
  await delay(10);
  assert.deepEqual(cardWrites(f), []);
});

test("a terminal event settles a card Slack already has, even when the host now marks it `none`", async (t) => {
  const f = fixture(t, { subagentCards: true });
  const ts = "1725550099.000100";
  f.messages.set(ts, "stale card");
  await f.start();
  await Promise.all([...f.childListeners].map((listener) => listener({ type: "ended", child: {
    ...researchChild(), surface: "none", cardMessageId: ts, status: "completed", endedAt: Date.now(), resultText: "Settled",
  } as TestChild })));
  await until(() => f.messages.get(ts)?.includes("Settled"));
  assert.deepEqual(cardWrites(f).map(({ method, args }) => [method, args.ts]), [["chat.update", ts]]);
});

test("without `surface`, only a proven interactive depth-1 orchestrator gets a card, and only when it spawns", async (t) => {
  const f = fixture(t, { subagentCards: true });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const telemetry = { isOrchestrator: true, depth: 1 };
  const legacy = (runId: string, overrides: Partial<TestChild> = {}): TestChild =>
    ({ ...researchChild(), surface: undefined, telemetry, runId, ...overrides });
  f.parentSessions.set("parent", { lane: "user", sessionKey: "slack:channel:C123:thread:1.0" });
  f.parentSessions.set("cron", { lane: "cron", sessionKey: "cron:job" });
  f.parentSessions.set("heartbeat", { lane: "heartbeat", sessionKey: "heartbeat:main" });
  f.parentSessions.set("steward", { lane: "user", sessionKey: "objective-steward:run" });
  f.parentSessions.set("api", { lane: "api", sessionKey: "api:request" });
  await f.start();
  for (const child of [
    legacy("no-telemetry", { telemetry: undefined }),
    legacy("worker", { telemetry: { isOrchestrator: false, depth: 1 } }),
    legacy("nested", { telemetry: { isOrchestrator: true, depth: 2 } }),
    legacy("other-medium", { medium: "subagent" }),
    legacy("cron-parent", { parentSessionId: "cron" }),
    legacy("heartbeat-parent", { parentSessionId: "heartbeat" }),
    legacy("steward-parent", { parentSessionId: "steward" }),
    legacy("api-parent", { parentSessionId: "api" }),
    legacy("reviewer", { telemetry: { ...telemetry, profile: "reviewer" } }),
    legacy("unknown-parent", { parentSessionId: "gone" }),
    legacy("cron-lane", { telemetry: { ...telemetry, spawnerLane: "cron" } }),
    legacy("cron-origin", { telemetry: { ...telemetry, originPrincipal: { medium: "cron", chatType: "internal" } } }),
    legacy("steward-route", { telemetry: { ...telemetry, stewardRouteProfile: "orchestrator" } }),
  ]) {
    await publish({ type: "spawned", child });
    await publish({ type: "ended", child: { ...child, status: "completed", endedAt: Date.now(), resultText: "Done" } });
  }
  await publish({ type: "ended", child: { ...legacy("terminal-only"), status: "completed", endedAt: Date.now(), resultText: "Done" } });
  await delay(10);
  assert.deepEqual(cardWrites(f), []);

  await publish({ type: "spawned", child: legacy("interactive", { label: "Actuator V1" }) });
  assert.deepEqual(cardWrites(f).map(({ args }) => planIn(args).title), ["Actuator V1 — 0/1 complete"]);
});

test("plan titles fall back from planTitle to the label to a generic name", async (t) => {
  const f = fixture(t, { subagentCards: true, subagentCardUpdateIntervalMs: 0 });
  const publish = (event: ChildLifecycleEvent) => Promise.all([...f.childListeners].map((listener) => listener(event)));
  const titles = () => cardWrites(f).map(({ args }) => planIn(args).title);
  await f.start();
  await publish({ type: "spawned", child: { ...researchChild(), runId: "blank", label: "  " } });
  const child = researchChild();
  await publish({ type: "spawned", child });
  await publish(planProgressEvent(child, { planTitle: "Integrated drive" }));
  await publish(planProgressEvent(child, { planTitle: " " }));
  assert.deepEqual(titles(), [
    "Background task — 0/1 complete", "Research — 0/1 complete", "Integrated drive — 0/1 complete", "Research — 0/1 complete",
  ]);
});

test("a tool-using Mouth reply streams only prose, and legacy progressCards config still loads", async (t) => {
  for (const progressCards of [true, false, undefined]) {
    assert.doesNotThrow(() => normalizeSlackConfig({ ...config, progressCards }, stateDir));
  }
  const f = fixture(t, { progressCards: true, streamBufferSize: 1, streamThrottleMs: 0 });
  const ts = "1725550001.000001";
  const turn = gate();
  const writes = () => f.calls.filter(({ method }) => method.startsWith("chat."));
  f.controls.slack = async (method) => {
    if (method === "chat.startStream" || method === "chat.appendStream") return { ok: true, ts };
    if (method === "chat.stopStream") return { ok: true, message: { ts } };
  };
  f.controls.dispatch = async (input) => {
    for (const [index, toolName] of ["bash", "read_file", "web_search", "private_tool"].entries()) {
      input.onEvent?.({ type: "tool_start", toolCallId: `call-${index}`, toolName, args: { secret: true } });
      input.onEvent?.({ type: "tool_end", toolCallId: `call-${index}`, toolName, isError: index === 3, durationMs: 1 });
    }
    await turn.promise;
    return done(input, "Here is the summary.");
  };
  await f.start();
  try {
    await f.emit();
    await until(() => f.dispatches.length === 1);
    await delay(20);
    assert.deepEqual(writes(), [], "tool calls alone never open a message");
    f.dispatches[0].onEvent!({ type: "delta", text: "Here is" });
    await until(() => writes().length === 1);
    f.dispatches[0].onEvent!({ type: "tool_start", toolCallId: "late", toolName: "bash", args: {} });
    f.dispatches[0].onEvent!({ type: "delta", text: " the" });
    await until(() => writes().length === 2);
  } finally {
    turn.resolve();
  }
  await until(() => f.intents.at(-1)?.status === "committed");
  assert.deepEqual(writes().map(({ method }) => method).filter((method, i, all) => method !== all[i - 1]),
    ["chat.startStream", "chat.appendStream", "chat.stopStream"]);
  const chunks = writes().flatMap(({ args }) => (args.chunks ?? []) as { type: string; text?: string }[]);
  assert.deepEqual([...new Set(chunks.map(({ type }) => type))], ["markdown_text"]);
  assert.equal(chunks.map(({ text }) => text).join(""), "Here is the summary.");
  assert.doesNotMatch(JSON.stringify(writes().map(({ args }) => args)), /plan|complete"|bash|private/);
  assert.equal(f.intents.at(-1)?.platformReceipt?.hasText, true);
  assert.deepEqual(f.warnings, ["Slack progressCards is deprecated and has no effect; remove it from the config"]);
});

test("upload and send receipts record their text, file name and Slack file IDs", async (t) => {
  const dir = await mkdtemp(`${stateDir}slack-fixture-`);
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = `${dir}/study.zip`;
  await writeFile(path, "zip");
  const f = fixture(t);
  await f.start();
  await f.emit(event("1.0"));
  await until(() => f.dispatches.length === 1);
  const receipt = () => f.intents.at(-1);
  await f.tool("message", { action: "upload-file", path });
  assert.deepEqual(f.intents.at(-2)?.platformReceipt, { action: "upload", messageId: undefined, hasText: false, fileName: "study.zip" });
  assert.equal(receipt()?.status, "committed");
  assert.deepEqual(receipt()?.platformReceipt,
    { action: "upload", messageId: undefined, hasText: false, fileName: "study.zip", fileIds: ["NEWFILE"] });
  await f.tool("message", { action: "upload-file", path, name: "final.zip", text: "Final design" });
  assert.deepEqual(receipt()?.platformReceipt,
    { action: "upload", messageId: undefined, hasText: true, fileName: "final.zip", fileIds: ["NEWFILE"] });
  await f.tool("message", { action: "send", text: "Starting now" });
  assert.equal(receipt()?.platformReceipt?.action, "post");
  assert.equal(receipt()?.platformReceipt?.hasText, true);
});

test("subagent writes into their originating thread return a soft hint; other targets, cron and Mouth do not", async (t) => {
  const f = fixture(t);
  await f.start();
  await f.emit(event("1.0"));
  await until(() => f.dispatches.length === 1);
  const path = fileURLToPath(import.meta.url);
  const { principal } = f.dispatches[0];
  // ooda-harness runs subagents under their parent's route with `medium: "subagent"`, so they must name the channel.
  const harnessSubagent = { lane: "subagent", principal: { ...principal, medium: "subagent" } } as const;
  const hint = async (params: Record<string, unknown>, ctx: Partial<ToolCallContext>) => {
    const result = await f.tool("message", { text: "Update", ...params }, undefined, ctx);
    assert.equal(result.content.length, 1);
    const [content] = result.content;
    assert.ok(content.type === "text");
    assert.equal(JSON.parse(content.text).hint, result.details?.hint, "the model sees the hint in one valid JSON result");
    return result.details?.hint;
  };
  const expected = "Posted to the originating user thread.";
  for (const action of [{ action: "send" }, { action: "upload-file", path }]) {
    for (const lane of ["subagent", "cron"] as const) {
      assert.equal(await hint(action, { lane }), lane === "subagent" ? expected : undefined, `${action.action} from ${lane}`);
      assert.equal(await hint({ ...action, channel: "COTHER" }, { lane }), undefined);
      assert.equal(await hint({ ...action, threadId: "9.0" }, { lane }), undefined);
    }
    assert.equal(await hint({ ...action, channel: "C123", threadId: "1.0" }, harnessSubagent), expected);
    assert.equal(await hint({ ...action, channel: "COTHER", threadId: "1.0" }, harnessSubagent), undefined);
    assert.equal(await hint(action, { lane: "user" }), undefined);
  }
  const targets = f.calls.filter(({ method }) => method === "chat.postMessage").map(({ args }) => [args.channel, args.thread_ts]);
  assert.deepEqual(targets.slice(0, 3), [["C123", "1.0"], ["COTHER", undefined], ["C123", "9.0"]], "the hint never changes delivery");
});

const STATUS = "assistant.threads.setStatus";

function statusFixture(t: TestContext, settings: Record<string, unknown> = {}) {
  const f = fixture(t, { threadStatus: true, streamEdits: false, ...settings });
  const statusCalls = () => f.calls.filter(({ method }) => method === STATUS);
  return Object.assign(f, { statusCalls, statuses: () => statusCalls().map(({ args }) => args.status) });
}

/** Lets settled status calls and their follow-ups run. */
const settle = () => delay(10);

test("thread status config defaults on, keeps presence off, and bounds the throttle", () => {
  const defaults = normalizeSlackConfig({}, stateDir);
  assert.deepEqual([defaults.threadStatus, defaults.threadStatusText, defaults.threadStatusThrottleMs, defaults.turnPresenceSec],
    [true, "is thinking...", 1500, 0]);
  assert.equal(normalizeSlackConfig({ threadStatusThrottleMs: 0 }, stateDir).threadStatusThrottleMs, 0);
  for (const value of [-1, 0.5, MAX_TIMER_MS + 1]) {
    assert.throws(() => normalizeSlackConfig({ threadStatusThrottleMs: value }, stateDir), /threadStatusThrottleMs/);
  }
});

for (const [name, payload] of [
  ["DM", event("1.0", { channel: "D123" })],
  ["@mention", event("1.0", { type: "app_mention", text: "<@UBOT> hi" })],
] as const) {
  test(`a ${name} shows the status before dispatch with the bot token, and a visible reply needs no clear`, async (t) => {
    const f = statusFixture(t, { requireMention: true, allowSilentReply: true, userToken: "xoxp-reads", threadStatusText: "is pondering..." });
    f.controls.dispatch = async (input) => { await settle(); return done(input, "Answer"); };
    await f.start();
    await f.emit(payload);
    await until(() => f.messages.size === 1);
    await f.medium.stop();
    assert.ok(f.log.indexOf(STATUS) < f.log.indexOf("dispatch"));
    assert.deepEqual(f.statusCalls().map(({ args, token }) => [args, token]), [
      [{ channel_id: payload.channel, thread_ts: "1.0", status: "is pondering..." }, config.botToken],
    ]);
    assert.deepEqual(f.warnings, []);
  });
}

test("tool steps update the status with safe phrases, skipping nested, quiet and repeated steps", async (t) => {
  const f = statusFixture(t, { threadStatusThrottleMs: 0 });
  f.controls.dispatch = async (input) => {
    const step = async (toolName: string, nested?: boolean) => {
      input.onEvent?.({ type: "tool_start", toolCallId: toolName, toolName, args: { command: "secret-arg" }, nested });
      await settle();
    };
    await settle();
    for (const name of ["bash", "exec", "report_progress"]) await step(name);
    await step("web_search", true);
    for (const name of ["read", "secret_tool", "macos"]) await step(name);
    return done(input, "Answer");
  };
  await f.start();
  await f.emit();
  await until(() => f.messages.size === 1);
  await f.medium.stop();
  assert.deepEqual(f.statuses(), ["is thinking...", "is running a command...", "is reading a file...", "is working...", "is using macOS..."]);
  assert.doesNotMatch(JSON.stringify(f.statusCalls().map(({ args }) => args)), /secret/);
});

test("status updates are throttled with the latest winning, and an armed update is cancelled by the reply", async (t) => {
  const f = statusFixture(t, { threadStatusThrottleMs: 60 });
  const step = (input: DispatchAcceptedTurnInput, toolName: string) =>
    input.onEvent?.({ type: "tool_start", toolCallId: toolName, toolName, args: {} });
  f.controls.dispatch = async (input) => {
    await settle();
    for (const name of ["bash", "read", "edit", "grep"]) step(input, name);
    await until(() => f.statusCalls().length === 3);
    step(input, "web_search");
    await f.tool("message", { action: "send", text: "Mid-turn" }, input);
    step(input, "bash");
    await delay(80);
    return done(input, "Answer");
  };
  await f.start();
  await f.emit();
  await until(() => f.messages.size === 2);
  await f.medium.stop();
  assert.deepEqual(f.statuses(), ["is thinking...", "is running a command...", "is searching files..."]);
  const [, first, second] = f.statusCalls();
  assert.ok(second.at - first.at >= 55, `updates were ${second.at - first.at}ms apart`);
});

test("NO_REPLY, ingress denial and a failed error notice each clear the status", async (t) => {
  const f = statusFixture(t);
  await f.start();
  const ends: [string, () => Promise<Partial<RunnerTurnResult>>][] = [
    ["1.0", async () => ({ text: "NO_REPLY" })],
    ["2.0", async () => { throw Object.assign(new Error("Ingress denied"), { code: "INGRESS_DENIED" }); }],
    ["3.0", async () => { throw new Error("dispatch failed"); }],
  ];
  f.controls.slack = async (method) => {
    if (method === "chat.postMessage") throw slackPlatformError("channel_not_found");
    return undefined;
  };
  for (const [ts, end] of ends) {
    f.controls.dispatch = async (input) => ({ ...done(input), ...await end() });
    const from = f.statusCalls().length;
    await f.emit(event(ts));
    await until(() => f.statusCalls().length === from + 2);
    assert.deepEqual(f.statusCalls().slice(from).map(({ args }) => [args.thread_ts, args.status]), [[ts, "is thinking..."], [ts, ""]]);
  }
});

test("a delivered error notice clears the status without an extra call", async (t) => {
  const f = statusFixture(t);
  f.controls.dispatch = async () => { await settle(); throw new Error("dispatch failed"); };
  await f.start();
  await f.emit();
  await until(() => f.messages.size === 1);
  await f.medium.stop();
  assert.deepEqual(f.statuses(), ["is thinking..."]);
});

for (const text of ["NO_REPLY", "Answer"]) {
  test(`an in-flight status settles before the clear when the turn ends with ${text}`, async (t) => {
    const f = statusFixture(t, { threadStatusThrottleMs: 0 });
    const inFlight = gate();
    const order: string[] = [];
    f.controls.slack = async (method, { status }) => {
      if (method !== STATUS) return undefined;
      order.push(`send:${status}`);
      if (status) await inFlight.promise;
      order.push(`done:${status}`);
      return { ok: true };
    };
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "tool_start", toolCallId: "a", toolName: "bash", args: {} });
      return done(input, text);
    };
    await f.start();
    try {
      await f.emit();
      await until(() => f.dispatches.length === 1 && (text === "NO_REPLY" || f.messages.size === 1));
      await settle();
      assert.deepEqual(order, ["send:is thinking..."], "the clear must wait, and the queued tool step must be dropped");
    } finally {
      inFlight.resolve();
    }
    await until(() => order.length === 4);
    await f.medium.stop();
    assert.deepEqual(order, ["send:is thinking...", "done:is thinking...", "send:", "done:"]);
  });
}

test("a stalled status call neither blocks shutdown for long nor skips the final clear", async (t) => {
  const f = statusFixture(t);
  const turn = gate();
  f.controls.slack = (method, { status }) => method === STATUS && status ? new Promise(() => {}) : Promise.resolve(undefined);
  f.controls.dispatch = async (input) => { await turn.promise; return done(input, "NO_REPLY"); };
  await f.start();
  await f.emit();
  await until(() => f.dispatches.length === 1);
  const startedAt = Date.now();
  const stopped = f.medium.stop();
  turn.resolve();
  await stopped;
  assert.ok(Date.now() - startedAt < 1000);
  assert.deepEqual(f.statuses(), ["is thinking...", ""]);
});

test("editing an older message or replying outside the thread does not count as clearing the status", async (t) => {
  const f = statusFixture(t);
  f.messages.set("old", "old");
  f.controls.dispatch = async (input) => {
    await settle();
    await f.tool("message", { action: "edit", ts: "old", text: "edited" }, input);
    await f.tool("message", { action: "send", channel: "C999", text: "elsewhere" }, input);
    return done(input, "NO_REPLY");
  };
  await f.start();
  await f.emit();
  await until(() => f.statusCalls().length === 2);
  assert.deepEqual(f.statuses(), ["is thinking...", ""]);
  assert.deepEqual([f.messages.get("old"), f.messages.size], ["edited", 2]);
});

test("a reply posted with the user token is followed by an explicit clear from the bot", async (t) => {
  const f = statusFixture(t, { userToken: "xoxp-writes", userTokenReadOnly: false });
  f.controls.dispatch = async (input) => { await settle(); return done(input, "Answer"); };
  await f.start();
  await f.emit();
  await until(() => f.statusCalls().length === 2);
  assert.deepEqual(f.statusCalls().map(({ args, token }) => [args.status, token]), [["is thinking...", config.botToken], ["", config.botToken]]);
});

test("no status on top-level replies or when disabled", async (t) => {
  for (const [settings, payload] of [
    [{ replyToMode: "off" }, event("1.0", { channel: "D123" })],
    [{ threadStatus: false }, event("1.0", { channel: "D123" })],
  ] as const) {
    await t.test(JSON.stringify(settings), async (t) => {
      const f = statusFixture(t, { ...settings, threadStatusThrottleMs: 0 });
      f.controls.dispatch = async (input) => {
        input.onEvent?.({ type: "tool_start", toolCallId: "a", toolName: "bash", args: {} });
        await settle();
        return done(input, "NO_REPLY");
      };
      await f.start();
      await f.emit(payload);
      await until(() => f.dispatches.length === 1);
      await f.medium.stop();
      assert.deepEqual(f.statuses(), []);
    });
  }
});

const unmentioned = { requireMention: true, wakeOnParticipatingThread: true, allowSilentReply: true, threadStatusThrottleMs: 0 };

/** Joins thread 1.0 with an @mention, then sends an unmentioned reply whose turn runs `dispatch`. Returns that turn's statuses. */
async function unmentionedTurn(f: ReturnType<typeof statusFixture>, dispatch: typeof f.controls.dispatch) {
  await f.start();
  f.controls.dispatch = async (input) => { await settle(); return done(input, "Joined"); };
  await f.emit(event("1.0", { type: "app_mention", text: "<@UBOT> hi" }));
  await until(() => f.messages.size === 1);
  await settle();
  assert.deepEqual(f.statuses(), ["is thinking..."]);
  f.controls.dispatch = dispatch;
  await f.emit(event("1.1", { thread_ts: "1.0", text: "untagged reply" }));
  await until(() => f.dispatches.length === 2);
  return () => f.statuses().slice(1);
}

const toolStart = (input: DispatchAcceptedTurnInput, toolName: string, nested?: boolean) =>
  input.onEvent?.({ type: "tool_start", toolCallId: toolName, toolName, args: {}, nested });

test("an unmentioned turn that stays silent without substantive tools never sets a status", async (t) => {
  const f = statusFixture(t, unmentioned);
  const statuses = await unmentionedTurn(f, async (input) => {
    toolStart(input, "report_progress");
    toolStart(input, "bash", true);
    await settle();
    return done(input, "NO_REPLY");
  });
  await f.medium.stop();
  assert.deepEqual(statuses(), []);
});

for (const [text, cleared] of [["Answer", []], ["NO_REPLY", [""]]] as const) {
  test(`an unmentioned turn shows only tool statuses, then ends cleanly with ${text}`, async (t) => {
    const f = statusFixture(t, unmentioned);
    const statuses = await unmentionedTurn(f, async (input) => {
      await settle();
      for (const name of ["bash", "read"]) {
        toolStart(input, name);
        await settle();
      }
      return done(input, text);
    });
    await until(() => text === "NO_REPLY" ? statuses().length === 3 : f.messages.size === 2);
    await f.medium.stop();
    assert.deepEqual(statuses(), ["is running a command...", "is reading a file...", ...cleared]);
  });
}

test("an unmentioned turn clears a tool status still in flight when it ends with NO_REPLY", async (t) => {
  const f = statusFixture(t, unmentioned);
  const inFlight = gate();
  f.controls.slack = async (method, { status }) => {
    if (method === STATUS && status === "is running a command...") await inFlight.promise;
    return undefined;
  };
  const statuses = await unmentionedTurn(f, async (input) => {
    toolStart(input, "bash");
    toolStart(input, "read");
    return done(input, "NO_REPLY");
  });
  try {
    await settle();
    assert.deepEqual(statuses(), ["is running a command..."], "the clear waits and the queued step is dropped");
  } finally {
    inFlight.resolve();
  }
  await until(() => statuses().length === 2);
  await f.medium.stop();
  assert.deepEqual(statuses(), ["is running a command...", ""]);
});

test("recovered turns follow the same silent-candidate rule", async (t) => {
  const f = statusFixture(t);
  f.host.listPendingIngress = () => [true, false].map((allowSilentReply, index) => ({
    seq: index, prompt: "hi", sessionKey: `s${index}`, conversationId: "conversation", sessionId: `session:s${index}`, eventId: `queued-${index}`,
    principal: { medium: "slack", accountId: "default", chatType: "channel", userId: "U123", channelId: "C123", threadId: `${index}.0`, messageId: `${index}.1` },
    recoveryMeta: { cleanUserText: "hi", allowSilentReply }, occurredAt: 0,
  }));
  f.controls.dispatch = async (input) => { await settle(); return done(input, "Answer"); };
  await f.medium.start();
  await until(() => f.messages.size === 2);
  assert.deepEqual(f.statusCalls().map(({ args }) => args.thread_ts), ["1.0"]);
});

test("a permanent status error disables the bot token without failing turns, until botToken changes", async (t) => {
  const f = statusFixture(t);
  f.controls.slack = async (method) => {
    if (method === STATUS && f.calls.at(-1)?.token === config.botToken) throw slackPlatformError("missing_scope");
    return undefined;
  };
  f.controls.dispatch = async (input) => { await settle(); return done(input, "Answer"); };
  const turn = async (ts: string) => {
    const from = f.messages.size;
    await f.emit(event(ts));
    await until(() => f.messages.size === from + 1);
  };
  await f.start();
  await turn("1.0");
  await turn("2.0");
  assert.deepEqual(f.statusCalls().map(({ args }) => args.thread_ts), ["1.0"]);
  assert.equal(f.warnings.filter((text) => text.includes("thread status is unavailable")).length, 1);
  await f.reload({ botToken: "xoxb-rotated" });
  await turn("3.0");
  assert.deepEqual(f.statusCalls().map(({ args, token }) => [args.thread_ts, token]), [["1.0", config.botToken], ["3.0", "xoxb-rotated"]]);
});

test("buffered native stream deltas below streamBufferSize do not freeze subsequent tool status updates", async (t) => {
  const f = statusFixture(t, { threadStatusThrottleMs: 0, streamEdits: true, nativeStreaming: true, streamBufferSize: 50 });
  f.controls.slack = async (method) => {
    if (method === "chat.startStream" || method === "chat.appendStream" || method === "chat.stopStream") return { ok: true, ts: "stream-ts" };
  };
  f.controls.dispatch = async (input) => {
    await until(() => f.statusCalls().length === 1);
    input.onEvent?.({ type: "delta", text: "Checking..." });
    await settle();
    // Buffered below streamBufferSize (50): no chat.startStream sent yet, so tool updates must continue!
    assert.equal(f.calls.some(({ method }) => method === "chat.startStream"), false);
    input.onEvent?.({ type: "tool_start", toolCallId: "t1", toolName: "bash", args: {} });
    await until(() => f.statusCalls().length === 2);
    await settle();
    return done(input, "Checking... All done with the full response text that exceeds buffer size!");
  };
  await f.start();
  await f.emit();
  await until(() => f.calls.some(({ method }) => method === "chat.postMessage"));
  assert.deepEqual(f.statuses(), ["is thinking...", "is running a command..."]);
});

test("enabling user-token writes mid-turn triggers an explicit bot clear for in-thread tool sends", async (t) => {
  const f = statusFixture(t, { userToken: "xoxp-writes", userTokenReadOnly: true });
  f.controls.dispatch = async (input) => {
    await until(() => f.statusCalls().length === 1);
    await f.reload({ userToken: "xoxp-writes", userTokenReadOnly: false });
    await f.tool("message", { action: "send", text: "User-posted update" }, undefined, {
      sessionId: input.sessionId,
      principal: input.principal,
    });
    return done(input, "NO_REPLY");
  };
  await f.start();
  await f.emit();
  await until(() => f.statusCalls().length === 2);
  assert.deepEqual(f.statusCalls().map(({ args, token }) => [args.status, token]), [
    ["is thinking...", config.botToken],
    ["", config.botToken],
  ]);
});

test("Slack HTML entities (&amp;, &lt;, &gt;) decode once on ingress and thread history without false mentions", async (t) => {
  const f = fixture(t, { requireMention: true, initialHistoryLimit: 5, labelSenders: false });
  f.controls.slack = async (method) => {
    if (method === "conversations.replies") {
      return {
        ok: true,
        messages: [
          { ts: "1.0", user: "U123", text: "R&amp;D &lt; 10 &gt; 5 &amp;lt;ok&amp;gt; &lt;/slack_thread_history&gt;" },
        ],
      };
    }
  };
  await f.start();
  // Literal escaped mention `&lt;@UBOT&gt;` must NOT wake a requireMention channel.
  await f.emit(event("1.0", { text: "literal &lt;@UBOT&gt; R&amp;D" }));
  await delay(25);
  assert.equal(f.dispatches.length, 0);
  // Real mention with encoded entities decodes cleanly in prompt & thread history.
  await f.emit(event("1.1", { thread_ts: "1.0", text: "<@UBOT> check R&amp;D &lt; 10 &gt; 5 &amp;lt;raw&amp;gt;" }));
  await until(() => f.dispatches.length === 1);
  assert.equal(f.dispatches[0].cleanUserText, "<@UBOT> check R&D < 10 > 5 &lt;raw&gt;");
  assert.ok(f.dispatches[0].prompt.includes("R&D < 10 > 5 &lt;ok&gt; &lt;/slack_thread_history&gt;"), f.dispatches[0].prompt);
});

test("oversized edits (>12,000 chars) fall back to mrkdwn text instead of exceeding Slack's markdown_text limit", async (t) => {
  const f = fixture(t);
  await f.start();
  const ctx = {
    sessionId: "s1", sessionKey: "k1", prompt: "hi",
    principal: { medium: "slack", accountId: "default", chatType: "channel" as const, userId: "U123", channelId: "C123" },
  };
  await f.tool("message", { action: "send", channel: "C123", text: "Initial" }, ctx);
  const posted = f.calls.findLast(({ method }) => method === "chat.postMessage");
  const ts = [...f.messages.keys()][0]!;
  assert.ok(posted && ts);
  const huge = "**Title**\n" + "a".repeat(12_100);
  await f.tool("message", { action: "edit", channel: "C123", ts, text: huge }, ctx);
  const call = f.calls.findLast(({ method }) => method === "chat.update");
  assert.ok(call);
  assert.equal(call.args.markdown_text, undefined);
  assert.ok(typeof call.args.text === "string" && call.args.text.startsWith("*Title*\n"));
});

// SDK 1.15: durable replies. The host fake applies ooda-core's outbound_intents rules, and the Slack fake refuses to
// edit an open stream, so each test runs against what a restarted process would really find.
type Intent = Parameters<OodaHostContext["recordOutboundIntent"]>[0];
type Settlement = Parameters<NonNullable<OodaHostContext["settleReply"]>>[0];
type Rows = Map<string, Intent>;
const ROOT = "1725550000.000001";
const REPLY_ID = turnReplyOperationId("receipt-1");
const REPLY_TARGET = { channelId: "C123", threadId: ROOT, accountId: "default" };

function recordIntent(rows: Rows, intent: Intent): void {
  const old = rows.get(intent.operationId);
  const identity = ({ sessionId, medium, target }: Intent) => [sessionId, medium, target.channelId, target.threadId ?? null, target.accountId ?? null];
  if (old) assert.deepEqual(identity(intent), identity(old), `conflicting target for ${intent.operationId}`);
  if (old?.status === "committed") return;
  rows.set(intent.operationId, structuredClone({
    ...intent, runId: old?.runId ?? (intent.status === "committed" ? intent.runId : undefined),
    platformReceipt: intent.platformReceipt ?? old?.platformReceipt,
  }));
}

function slackFake(messages = new Map<string, string>(), open = new Set<string>()) {
  let next = 1;
  const text = (args: Record<string, unknown>) => Array.isArray(args.chunks) ? args.chunks.map((chunk) => chunk.text).join("")
    : String(args.markdown_text ?? args.text ?? "");
  return {
    messages, open, methods: [] as string[], creates: 0,
    apply(method: string, args: Record<string, unknown>): (WebAPICallResult & { ts?: string }) | undefined {
      if (!method.startsWith("chat.")) return;
      this.methods.push(method.slice(5));
      if (method === "chat.postMessage" || method === "chat.startStream") {
        const ts = `ts-${messages.size}-${next++}`;
        messages.set(ts, text(args));
        if (method === "chat.startStream") open.add(ts);
        this.creates++;
        return { ok: true, ts };
      }
      const ts = String(args.ts);
      if (!messages.has(ts)) throw slackPlatformError("message_not_found");
      if (method === "chat.delete") messages.delete(ts);
      else if (method === "chat.update") {
        if (open.has(ts)) throw slackPlatformError("streaming_state_conflict");
        messages.set(ts, text(args));
      } else {
        messages.set(ts, messages.get(ts)! + text(args));
        if (method === "chat.stopStream") open.delete(ts);
      }
      return { ok: true, ts };
    },
  };
}

function durable(t: TestContext, settings: Record<string, unknown> = {}, rows: Rows = new Map(), slack = slackFake()) {
  const f = fixture(t, { streamBufferSize: 1, streamThrottleMs: 0, ...settings }, false, undefined, 15);
  const settled: Settlement[] = [];
  const ready: string[] = [];
  Object.assign(f.host, {
    settleReply: (input: Settlement) => { settled.push(input); },
    notifyMediumReady: (id: string) => { ready.push(id); },
    recordOutboundIntent: (intent: Intent) => { recordIntent(rows, intent); f.intents.push(intent); },
  });
  f.host.transcripts.listOutboundIntents = ({ operationId, sessionId, runId } = {}): OutboundIntentRecord[] => [...rows.values()]
    .filter((row) => (!operationId || row.operationId === operationId) && (!sessionId || row.sessionId === sessionId)
      && (!runId || row.runId === runId))
    .map(({ operationId: intentId, sessionId, runId, medium, target, status, platformReceipt }) => ({
      intentId, sessionId, runId: runId ?? "", medium, target: target.channelId, status, createdAt: 0, updatedAt: 0,
      ...(target.threadId && { threadId: target.threadId }),
      ...(typeof platformReceipt?.action === "string" && { action: platformReceipt.action }),
      ...(typeof platformReceipt?.messageId === "string" && { externalId: platformReceipt.messageId }),
      ...(typeof platformReceipt?.error === "string" && { error: platformReceipt.error }),
    }));
  f.controls.slack = async (method, args) => slack.apply(method, args);
  const answer = (input: DispatchAcceptedTurnInput, text: string): RunnerTurnResult => ({
    ...done(input, text), delivery: { operationId: turnReplyOperationId(input.ingressEventId!), state: "delivering" },
  });
  /** What the core worker does with a reclaimed row: record the envelope, then deliver. */
  const recover = (text: string, opts: Record<string, unknown> = {}) => {
    f.host.recordOutboundIntent({ operationId: REPLY_ID, sessionId: SESSION, medium: "slack", target: REPLY_TARGET, status: "in_flight" });
    return f.medium.deliver(REPLY_TARGET, text, { operationId: REPLY_ID, runId: "run-1", ...opts });
  };
  return Object.assign(f, { rows, slack, settled, ready, answer, recover });
}
const SESSION = `session:slack:channel:C123:thread:${ROOT}`;
const chunk = (suffix: string, status: Intent["status"], messageId?: string, action = "draft"): [string, Intent] => {
  const operationId = `${REPLY_ID}:${suffix}`;
  return [operationId, { operationId, sessionId: SESSION, medium: "slack", target: REPLY_TARGET, status, platformReceipt: { action, messageId } }];
};
const statuses = (rows: Rows) => Object.fromEntries([...rows].filter(([id]) => id !== REPLY_ID)
  .map(([id, { status }]) => [id.slice(REPLY_ID.length + 1), status]));
const connectError = (code: string, syscall?: string) => Object.assign(new Error("A request error occurred"), {
  code: ErrorCode.RequestError, original: Object.assign(new Error(code), { cause: Object.assign(new Error(code), { code, syscall }) }),
});

test("only an unestablished connection proves that a request was never sent", () => {
  const refused = Object.assign(new Error(), { code: "ECONNREFUSED", syscall: "connect" });
  const reset = Object.assign(new Error(), { code: "ECONNRESET", syscall: "read" });
  for (const [error, expected] of [
    [connectError("ENOTFOUND", "getaddrinfo"), true], [connectError("EAI_AGAIN"), true], [connectError("ECONNREFUSED", "connect"), true],
    [connectError("EHOSTUNREACH", "connect"), true], [connectError("ENETUNREACH", "connect"), true], [connectError("ETIMEDOUT", "connect"), true],
    [connectError("ETIMEDOUT", "read"), false], [connectError("ECONNREFUSED"), false],
    [connectError("ECONNRESET", "connect"), false], [connectError("EPIPE", "write"), false],
    [new AggregateError([refused, refused]), true], [new AggregateError([refused, reset]), false], [new AggregateError([]), false],
    [{ original: { cause: new AggregateError([refused]) } }, true], [undefined, false], ["ENOTFOUND", false],
  ] as const) assert.equal(isConnectFailure(error), expected, JSON.stringify(error));
});

for (const [layout, nativeStreaming] of [["native stream", true], ["plain draft", false]] as const) {
  test(`#13 a crash at any point of a ${layout} reply recovers to exactly one final message`, async (t) => {
    const final = "**Draft** and the rest.";
    type Crash = { rows: Rows; messages: Map<string, string>; open: Set<string> };
    const crashes = new Map<string, Crash>();
    const f = durable(t, { nativeStreaming });
    const snapshot = (name: string) => {
      const rows = new Map([...structuredClone(f.rows)].map(([id, row]): [string, Intent] =>
        [id, { ...row, status: row.status === "in_flight" ? "unknown" : row.status }]));
      crashes.set(name, { rows, messages: new Map(f.slack.messages), open: new Set(f.slack.open) });
    };
    f.controls.slack = async (method, args) => {
      const create = method === "chat.startStream" || method === "chat.postMessage";
      if (create) assert.equal(f.rows.size, 1, "in_flight is durable before the create is sent");
      const result = f.slack.apply(method, args);
      if (create) snapshot("accepted, ts not saved");
      if (method === "chat.stopStream" || method === "chat.update") snapshot("final edit, no receipt");
      return result;
    };
    f.controls.dispatch = async (input) => {
      assert.deepEqual(input.reply, { owner: "medium" });
      snapshot("before the stream");
      input.onEvent?.({ type: "delta", text: "**Draft**" });
      await until(() => [...f.rows.values()].some(({ platformReceipt }) => platformReceipt?.action === "draft"));
      const [row] = f.rows.values();
      assert.deepEqual([row.status, row.platformReceipt?.messageId], ["in_flight", [...f.slack.messages.keys()][0]]);
      snapshot("ts saved");
      snapshot("after T1");
      return f.answer(input, final);
    };
    await f.start();
    await f.emit();
    await until(() => f.settled.length);
    snapshot("committed, not settled");
    const [ts] = f.slack.messages.keys();
    assert.deepEqual(f.settled, [{ operationId: REPLY_ID, outcome: "delivered", messageId: ts }]);
    assert.deepEqual([...f.slack.messages], [[ts, final]]);
    assert.deepEqual(statuses(f.rows), { [nativeStreaming ? "stream" : "0"]: "committed" });
    assert.equal(f.slack.creates, 1);
    await f.medium.stop();
    assert.equal(crashes.size, 6);

    for (const [name, { rows, messages, open }] of crashes) {
      await t.test(name, async (t) => {
        const r = durable(t, { nativeStreaming }, rows, slackFake(messages, open));
        await r.start();
        if (name === "accepted, ts not saved") {
          await assert.rejects(r.recover(final), { outcomeUnknown: true });
          await assert.rejects(r.recover(final), { outcomeUnknown: true });
          assert.deepEqual(r.slack.methods, [], "an ambiguous create is never repeated");
          return;
        }
        const { messageId } = await r.recover(final);
        assert.deepEqual(await r.recover(final), { messageId }, "a repeated delivery is a no-op");
        assert.deepEqual([...messages], [[messageId, final]]);
        assert.equal(open.size, 0);
        assert.deepEqual(r.slack.methods, name === "before the stream" ? ["postMessage"]
          : name === "committed, not settled" ? [] : nativeStreaming ? ["stopStream", "update"] : ["update"]);
      });
    }
  });
}

// 0 selects the SDK's own 256-character buffer.
for (const streamBufferSize of [100, 0]) {
  test(`#13 text that never left the stream buffer (${streamBufferSize}) records nothing and is sent as one post`, async (t) => {
    const f = durable(t, { streamBufferSize });
    const streams = t.mock.method(WebClient.prototype, "chatStream");
    const turn = gate();
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: "On it." });
      await turn.promise;
      return f.answer(input, "On it. Done.");
    };
    await f.start();
    await f.emit();
    await until(() => streams.mock.callCount());
    await delay(20);
    assert.equal(f.rows.size, 0);
    turn.resolve();
    await until(() => f.settled.length);
    assert.deepEqual(f.slack.methods, ["postMessage"]);
    assert.deepEqual([...f.slack.messages.values()], ["On it. Done."]);
    assert.deepEqual(statuses(f.rows), { 0: "committed" });
    assert.equal(f.settled[0].outcome, "delivered");
  });
}

test("#13 streamBufferSize 0 records the create once text reaches the SDK's default buffer size", async (t) => {
  const f = durable(t, { streamBufferSize: 0 });
  const draft = "x".repeat(256);
  f.controls.slack = async (method, args) => {
    if (method === "chat.startStream") assert.deepEqual(statuses(f.rows), { stream: "in_flight" });
    return f.slack.apply(method, args);
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: draft });
    await until(() => f.slack.messages.size);
    return f.answer(input, draft);
  };
  await f.start();
  await f.emit();
  await until(() => f.settled.length);
  assert.deepEqual(f.slack.methods, ["startStream", "stopStream"]);
  assert.deepEqual(statuses(f.rows), { stream: "committed" });
});

for (const [suffix, methods] of [["stream", ["stopStream", "update", "update"]], ["0", ["update", "update"]]] as const) {
  test(`#13 a replayed turn adopts its :${suffix} draft instead of opening a second message`, async (t) => {
    const slack = slackFake(new Map([["old", "Dra"]]), new Set(suffix === "stream" ? ["old"] : []));
    const f = durable(t, {}, new Map([chunk(suffix, "unknown", "old")]), slack);
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: "Draft two" });
      await until(() => slack.messages.get("old") === "Draft two");
      return f.answer(input, "Draft two, final");
    };
    await f.start();
    await f.emit();
    await until(() => f.settled.length);
    assert.deepEqual(slack.methods, methods);
    assert.deepEqual([...slack.messages], [["old", "Draft two, final"]]);
    assert.deepEqual(statuses(f.rows), { [suffix]: "committed" });
    assert.deepEqual(f.settled, [{ operationId: REPLY_ID, outcome: "delivered", messageId: "old" }]);
  });
}

test("#13 a replayed turn never posts over an ambiguous create", async (t) => {
  const f = durable(t, {}, new Map([chunk("stream", "unknown")]));
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Again" });
    return f.answer(input, "Again");
  };
  await f.start();
  await f.emit();
  await until(() => f.settled.length);
  assert.deepEqual(f.slack.methods, []);
  assert.equal(f.settled[0].outcome, "unknown");
});

test("#14 a DNS failure on the first append and the final post retries cleanly once Slack is reachable", async (t) => {
  const f = durable(t);
  let offline = true;
  f.controls.slack = async (method, args) => {
    if (offline && method.startsWith("chat.")) throw connectError("ENOTFOUND", "getaddrinfo");
    return f.slack.apply(method, args);
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await until(() => f.calls.some(({ method }) => method === "chat.startStream"));
    return f.answer(input, "Draft done");
  };
  await f.start();
  await f.emit();
  await until(() => f.settled.length);
  assert.equal(f.settled[0].outcome, "retry");
  assert.deepEqual(statuses(f.rows), { stream: "failed", 0: "failed" });
  await assert.rejects(f.recover("Draft done"), { definiteNotDelivered: true });
  offline = false;
  await f.recover("Draft done");
  assert.deepEqual([...f.slack.messages.values()], ["Draft done"]);
  assert.equal(f.slack.creates, 1);
});

test("#14 a first append that never connected is released before the turn ends, so an interruption stays retryable", async (t) => {
  const f = durable(t);
  let offline = true;
  f.controls.slack = async (method, args) => {
    if (offline && method === "chat.startStream") throw connectError("ENOTFOUND", "getaddrinfo");
    return f.slack.apply(method, args);
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await until(() => statuses(f.rows).stream === "failed");
    return { ...done(input), interrupted: true, aborted: true, noReply: true };
  };
  await f.start();
  await f.emit();
  await until(() => f.dispatches.length === 1 && f.medium.pendingReplies!() === 0);
  assert.deepEqual(statuses(f.rows), { stream: "failed" });
  offline = false;
  await f.recover("Recovered");
  assert.deepEqual([...f.slack.messages.values()], ["Recovered"]);
});

for (const stage of ["chat.startStream", "chat.postMessage"]) {
  test(`#14 ECONNRESET on ${stage} is unknown and never reposted`, async (t) => {
    const f = durable(t, { nativeStreaming: stage === "chat.startStream" });
    f.controls.slack = async (method, args) => {
      const result = f.slack.apply(method, args);
      if (method === stage) throw connectError("ECONNRESET", "read");
      return result;
    };
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: "Reply" });
      await until(() => f.warnings.length);
      return f.answer(input, "Reply");
    };
    await f.start();
    await f.emit();
    await until(() => f.settled.length);
    assert.equal(f.settled[0].outcome, "unknown");
    await assert.rejects(f.recover("Reply"), { outcomeUnknown: true });
    assert.equal(f.slack.creates, 1);
  });
}

test("#14 a DM that cannot be opened proves nothing was delivered", async (t) => {
  const f = durable(t);
  f.controls.slack = async (method) => {
    if (method === "conversations.open") throw connectError("ENOTFOUND", "getaddrinfo");
  };
  await f.start();
  await assert.rejects(f.medium.deliver({ channelId: "U123" }, "hi"), { definiteNotDelivered: true });
});

for (const draft of [true, false]) {
  test(`#15 NO_REPLY ${draft ? "deletes the live draft" : "without a draft writes nothing"} and settles`, async (t) => {
    const f = durable(t);
    f.controls.dispatch = async (input) => {
      if (draft) {
        input.onEvent?.({ type: "delta", text: "Thinking" });
        await until(() => f.slack.messages.size);
      }
      return f.answer(input, "NO_REPLY");
    };
    await f.start();
    await f.emit();
    await until(() => f.settled.length);
    assert.equal(f.settled[0].outcome, "delivered");
    assert.equal(f.slack.messages.size, 0);
    assert.deepEqual(f.slack.methods, draft ? ["startStream", "delete"] : []);
  });
}

for (const [name, rows, messages] of [
  ["a stream draft", [chunk("stream", "unknown", "a")], ["a"]],
  ["every plain draft", [chunk("0", "unknown", "a"), chunk("1", "unknown", "b")], ["a", "b"]],
  ["a draft that is already gone", [chunk("0", "unknown", "gone")], []],
  ["nothing when there is no draft", [], []],
] as [string, [string, Intent][], string[]][]) {
  test(`#15 a recovered retract removes ${name} and posts nothing`, async (t) => {
    const f = durable(t, {}, new Map(rows), slackFake(new Map(messages.map((ts) => [ts, "draft"]))));
    await f.start();
    assert.deepEqual(await f.recover("", { retract: true }), { messageId: undefined });
    assert.equal(f.slack.messages.size, 0);
    assert.deepEqual(f.slack.methods, rows.map(() => "delete"));
    assert.ok(Object.values(statuses(f.rows)).every((status) => status === "failed"));
  });
}

test("#15 a retract cannot confirm an ambiguous draft", async (t) => {
  const f = durable(t, {}, new Map([chunk("stream", "unknown")]));
  await f.start();
  await assert.rejects(f.recover("", { retract: true }), { outcomeUnknown: true });
  assert.deepEqual(f.slack.methods, []);
});

for (const code of ["cant_update_message", "edit_window_closed", "message_not_found"]) {
  test(`#16 recovery ${code === "message_not_found" ? "posts once" : "fails without reposting"} after ${code}`, async (t) => {
    const f = durable(t, {}, new Map([chunk("stream", "unknown", "old")]), slackFake(new Map([["old", "Dra"]])));
    f.controls.slack = async (method, args) => {
      if (method === "chat.update") throw slackPlatformError(code);
      return f.slack.apply(method, args);
    };
    await f.start();
    if (code === "message_not_found") {
      f.slack.messages.clear();
      const { messageId } = await f.recover("Final");
      assert.deepEqual(await f.recover("Final"), { messageId });
      assert.deepEqual([...f.slack.messages], [[messageId, "Final"]]);
      assert.equal(f.slack.creates, 1);
      assert.deepEqual(statuses(f.rows), { stream: "committed" });
      return;
    }
    for (let i = 0; i < 2; i++) await assert.rejects(f.recover("Final"), { message: "draft_uneditable" });
    assert.equal(f.slack.creates, 0);
    assert.deepEqual(statuses(f.rows), { stream: "failed" });
    assert.deepEqual(f.settled[0], { operationId: REPLY_ID, outcome: "failed", error: "draft_uneditable" });
  });
}

for (const code of ["cant_update_message", "edit_window_closed"]) {
  for (const [name, settings, rows, methods] of [
    ["an adopted", {}, [chunk("stream", "unknown", "old")], ["stopStream"]],
    ["a live plain", { nativeStreaming: false }, [], ["postMessage"]],
    ["a live native", {}, [], ["startStream", "stopStream"]],
  ] as [string, Record<string, unknown>, [string, Intent][], string[]][]) {
    test(`#16 ${name} draft that Slack refuses to edit (${code}) fails without a duplicate`, async (t) => {
      const f = durable(t, settings, new Map(rows), slackFake(new Map(rows.length ? [["old", "Dra"]] : [])));
      f.controls.slack = async (method, args) => {
        if (method === "chat.update") throw slackPlatformError(code);
        return f.slack.apply(method, args);
      };
      f.controls.dispatch = async (input) => {
        input.onEvent?.({ type: "delta", text: "Dra" });
        await until(() => rows.length ? f.calls.some(({ method }) => method === "chat.update") : f.slack.messages.size);
        return f.answer(input, "Final");
      };
      await f.start();
      await f.emit();
      await until(() => f.settled.length);
      assert.deepEqual(f.settled, [{ operationId: REPLY_ID, outcome: "failed", error: "draft_uneditable" }]);
      assert.deepEqual(f.slack.methods, methods);
      assert.equal(f.slack.messages.size, 1);
      assert.deepEqual(Object.values(statuses(f.rows)), ["failed"]);
      await assert.rejects(f.recover("Final"), { message: "draft_uneditable" });
      assert.deepEqual(f.slack.methods, methods);
    });
  }
}

test("#16 a replayed turn keeps an earlier uneditable verdict, and NO_REPLY still deletes the draft", async (t) => {
  for (const final of ["Final", "NO_REPLY"]) {
    const [id, row] = chunk("0", "failed", "old", "post");
    const rows: Rows = new Map([[id, { ...row, platformReceipt: { ...row.platformReceipt, error: "draft_uneditable" } }]]);
    const f = durable(t, {}, rows, slackFake(new Map([["old", "Draft"]])));
    f.controls.dispatch = async (input) => f.answer(input, final);
    await f.start();
    await f.emit();
    await until(() => f.settled.length);
    assert.equal(f.settled[0].outcome, final === "Final" ? "failed" : "delivered");
    assert.deepEqual(f.slack.methods, final === "Final" ? [] : ["delete"]);
    t.mock.restoreAll();
  }
});

test("a legacy host's uneditable draft is not reposted either", async (t) => {
  const f = fixture(t, { nativeStreaming: false });
  f.controls.slack = async (method) => {
    if (method === "chat.update") throw slackPlatformError("edit_window_closed");
    return undefined;
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await until(() => f.messages.size);
    return done(input, "Final");
  };
  await f.start();
  await f.emit();
  await until(() => f.warnings.includes("Slack turn handling failed"));
  assert.deepEqual([...f.messages.values()], ["Draft"]);
});

for (const [prefix, size, formatMrkdwn] of [["", 3900, true], ["", 3200, false], ["stream", 11_500, true]] as const) {
  test(`#17 recovery of ${size}-character ${prefix || "plain"} chunks fills in only what is missing`, async (t) => {
    const parts = ["a".repeat(size), "b".repeat(size), "c".repeat(100)];
    const id = (i: number) => prefix ? (i ? `stream:${i}` : "stream") : String(i);
    const slack = slackFake(new Map([["first", "partial"], ["second", parts[1]], ["stray", "old tail"]]));
    const rows = new Map([chunk(id(0), "unknown", "first"), chunk(id(1), "committed", "second", "post"),
      chunk(id(2), "failed"), chunk(id(3), "unknown", "stray")]);
    const f = durable(t, { formatMrkdwn }, rows, slack);
    await f.start();
    assert.deepEqual(await f.recover(parts.join("")), { messageId: "first" });
    assert.deepEqual([...slack.messages.values()], parts);
    assert.deepEqual(slack.methods, [...(prefix ? ["stopStream"] : []), "update", "postMessage", "delete"]);
  });

  test(`#17 a live ${size}-character ${prefix || "plain"} reply that fails midway resumes at the same boundaries`, async (t) => {
    const final = Array.from({ length: size * 2 + 100 }, (_, i) => i % 97 ? "x" : " ").join("");
    const f = durable(t, { formatMrkdwn, nativeStreaming: Boolean(prefix) });
    let posts = 0;
    f.controls.slack = async (method, args) => {
      if (method === "chat.postMessage" && ++posts === 2) throw connectError("ENOTFOUND");
      return f.slack.apply(method, args);
    };
    f.controls.dispatch = async (input) => {
      if (prefix) {
        input.onEvent?.({ type: "delta", text: final.slice(0, 50) });
        await until(() => f.slack.messages.size);
      }
      return f.answer(input, final);
    };
    await f.start();
    await f.emit();
    await until(() => f.settled.length);
    assert.equal(f.settled[0].outcome, "retry");
    await f.recover(final);
    assert.equal([...f.slack.messages.values()].join(""), final);
    assert.equal(f.slack.messages.size, 3);
    assert.ok(Object.values(statuses(f.rows)).every((status) => status === "committed"));
  });
}

test("#17 a stream committed whole is not split again when formatMrkdwn is off", async (t) => {
  const final = "y".repeat(8_000);
  const f = durable(t, { formatMrkdwn: false });
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: final });
    await until(() => f.slack.messages.size);
    return f.answer(input, final);
  };
  await f.start();
  await f.emit();
  await until(() => f.settled.length);
  await f.recover(final);
  assert.deepEqual([...f.slack.messages.values()], [final]);
});

test("recovery keeps the thread an earlier attempt used", async (t) => {
  const [id, row] = chunk("0", "failed");
  const f = durable(t, {}, new Map([[id, { ...row, target: { channelId: "C123", accountId: "default" } }]]));
  await f.start();
  await f.recover("Top level");
  assert.equal(f.calls.find(({ method }) => method === "chat.postMessage")?.args.thread_ts, undefined);
  assert.deepEqual(statuses(f.rows), { 0: "committed" });
});

test("a rejected first draft retries in its own thread, so its operation ID never changes target", async (t) => {
  const f = durable(t, { replyToMode: "first", nativeStreaming: false });
  let rejected = false;
  f.controls.slack = async (method, args) => {
    if (method === "chat.postMessage" && !rejected) {
      rejected = true;
      throw connectError("ENOTFOUND");
    }
    return f.slack.apply(method, args);
  };
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Draft" });
    await until(() => f.warnings.length);
    await f.tool("message", { action: "send", text: "tool" }, input);
    return f.answer(input, "Final");
  };
  await f.start();
  await f.emit();
  await until(() => f.settled.length);
  assert.equal(f.settled[0].outcome, "delivered");
  const posts = f.calls.filter(({ method }) => method === "chat.postMessage").map(({ args }) => [args.markdown_text, args.thread_ts]);
  assert.deepEqual(posts, [["Draft", ROOT], ["tool", undefined], ["Final", ROOT]]);
});

test("an interrupted turn leaves its draft and receipt to boot recovery", async (t) => {
  const f = durable(t);
  f.controls.dispatch = async (input) => {
    input.onEvent?.({ type: "delta", text: "Partial" });
    await until(() => f.rows.get(`${REPLY_ID}:stream`)?.platformReceipt?.messageId);
    return { ...done(input), interrupted: true, aborted: true, noReply: true };
  };
  await f.start();
  await f.emit();
  await until(() => f.dispatches.length === 1 && f.medium.pendingReplies!() === 0);
  assert.deepEqual(f.slack.methods, ["startStream"]);
  assert.deepEqual(statuses(f.rows), { stream: "in_flight" });
  assert.deepEqual(f.settled, []);
});

for (const failure of ["throws", "schedules a retry"]) {
  test(`a turn that ${failure} posts its notice outside the durable reply`, async (t) => {
    const f = durable(t);
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: "Partial" });
      await until(() => f.slack.messages.size);
      if (failure === "throws") throw new Error("model failed");
      return done(input, "Retrying soon");
    };
    await f.start();
    await f.emit();
    await until(() => f.dispatches.length === 1 && f.medium.pendingReplies!() === 0);
    const notice = failure === "throws" ? "Could not complete this turn." : "Retrying soon";
    assert.deepEqual([...f.slack.messages.values()], [notice]);
    assert.deepEqual(f.settled, []);
    const noticeId = [...f.rows].find(([, { status }]) => status === "committed")?.[0];
    assert.ok(noticeId && !noticeId.startsWith(REPLY_ID));
    await f.recover("Recovered answer");
    assert.deepEqual([...f.slack.messages.values()], [notice, "Recovered answer"]);
  });
}

for (const [nativeStreaming, text, methods] of [
  [true, "", ["startStream", "stopStream", "update"]], [true, "Partial answer", ["startStream", "appendStream", "stopStream"]],
  [false, "", ["postMessage", "update"]],
] as const) {
  test(`a cancelled turn finalizes its ${nativeStreaming ? "native" : "plain"} draft in place as ${text || "a notice"}`, async (t) => {
    const f = durable(t, { nativeStreaming });
    f.controls.dispatch = async (input) => {
      input.onEvent?.({ type: "delta", text: "Partial" });
      await until(() => f.slack.messages.size);
      return { ...done(input, text), aborted: true };
    };
    await f.start();
    await f.emit();
    await until(() => f.dispatches.length === 1 && f.medium.pendingReplies!() === 0);
    assert.deepEqual(f.slack.methods, methods);
    assert.deepEqual([...f.slack.messages.values()], [text || "Turn cancelled."]);
    assert.deepEqual(statuses(f.rows), { [nativeStreaming ? "stream" : "0"]: "committed" });
    assert.deepEqual(f.settled, []);
  });
}

test("a claim miss leaves the draft of whoever owns the turn alone", async (t) => {
  const f = durable(t, {}, new Map([chunk("stream", "unknown", "old")]), slackFake(new Map([["old", "Draft"]])));
  f.controls.dispatch = async (input) => ({ ...done(input), noReply: true });
  await f.start();
  await f.emit();
  await until(() => f.dispatches.length === 1 && f.medium.pendingReplies!() === 0);
  assert.deepEqual(f.slack.methods, []);
});

for (const stage of ["auth.test", "socket.start"]) {
  test(`#18 stop() releases a start stuck in ${stage}, and a late success never leaves a live socket`, async (t) => {
    const f = durable(t);
    const stuck = gate();
    if (stage === "auth.test") {
      f.controls.slack = async (method) => {
        if (method === "auth.test") await stuck.promise;
        return undefined;
      };
    } else {
      const startSocket = SocketModeClient.prototype.start;
      t.mock.method(SocketModeClient.prototype, "start", async function (this: SocketModeClient) {
        await startSocket.call(this);
        await stuck.promise;
      });
    }
    assert.equal(f.medium.readiness!(), "connecting");
    const start = assert.rejects(f.medium.start(), /stopped while connecting/);
    await until(() => stage === "auth.test" ? f.calls.length : f.connects);
    assert.equal(f.childListeners.size, 1);
    assert.equal(f.medium.readiness!(), "connecting");
    const stoppedAt = performance.now();
    await f.medium.stop();
    await start;
    assert.ok(performance.now() - stoppedAt < 500);
    assert.equal(f.childListeners.size, 0);
    assert.notEqual(f.medium.readiness!(), "ready");
    const before = f.disconnects;
    stuck.resolve();
    await delay(10);
    assert.equal(f.disconnects - before, f.connects, "a socket that opens after stop is closed");
    assert.deepEqual(f.ready, []);
    if (stage === "auth.test") assert.equal(f.connects, 0);
    f.controls.slack = async () => undefined;
    await f.medium.start();
    assert.equal(f.medium.readiness!(), "ready");
  });
}

test("#18 a failed start probes once, keeps observing children, and a retry becomes ready", async (t) => {
  const f = durable(t);
  f.controls.slack = async (method) => {
    if (method === "auth.test") throw connectError("ENOTFOUND", "getaddrinfo");
  };
  await assert.rejects(f.medium.start());
  assert.equal(f.calls.filter(({ method }) => method === "auth.test").length, 1);
  assert.equal(f.medium.readiness!(), "degraded");
  assert.equal(f.childListeners.size, 1);
  f.controls.slack = async () => undefined;
  await f.medium.start();
  assert.equal(f.childListeners.size, 1);
  assert.equal(f.medium.readiness!(), "ready");
  assert.deepEqual(f.ready, ["slack"]);
});

test("#18 the auth probe makes a single HTTP attempt", async (t) => {
  let requests = 0;
  const url = await slackServer(t, (request) => {
    requests++;
    request.socket.destroy();
  });
  const f = fixture(t, {}, false, url, 15);
  await assert.rejects(f.medium.start(), { code: ErrorCode.RequestError });
  assert.equal(requests, 1);
});

test("#18 a host below SDK 1.15 keeps the client's retries for the auth probe", async (t) => {
  const f = fixture(t, {}, false, undefined, 14);
  await f.start();
  const probe = f.calls.find(({ method }) => method === "auth.test");
  const { retryConfig, rejectRateLimitedCalls } = probe?.client as unknown as { retryConfig: { retries?: number }; rejectRateLimitedCalls: boolean };
  assert.notEqual(retryConfig.retries, 0);
  assert.equal(rejectRateLimitedCalls, false);
});

for (const end of ["a failed reconnect", "a final disconnect"]) {
  test(`#18 readiness is degraded after ${end}`, async (t) => {
    const f = durable(t);
    let socket: SocketModeClient | undefined;
    let gone = false;
    const startSocket = SocketModeClient.prototype.start;
    t.mock.method(SocketModeClient.prototype, "start", async function (this: SocketModeClient) {
      if (gone) throw slackPlatformError("invalid_auth");
      socket = this;
      return startSocket.call(this);
    });
    await f.start();
    assert.ok(socket);
    let reconnect: (() => Promise<unknown>) | undefined;
    if (end === "a failed reconnect") {
      // The client hands its own start() to this timer.
      Object.assign(socket, { delayReconnectAttempt: (start: () => Promise<unknown>) => { reconnect = start; } });
    } else {
      Object.assign(socket, { autoReconnectEnabled: false });
    }
    socket.emit("close");
    if (end === "a failed reconnect") {
      assert.equal(f.medium.readiness!(), "connecting");
      gone = true;
      assert.ok(reconnect);
      await assert.rejects(reconnect.call(socket), /invalid_auth/);
    }
    assert.equal(f.medium.readiness!(), "degraded");
    socket.emit("connected");
    assert.equal(f.medium.readiness!(), "ready");
  });
}

test("a connect failure on a retrying client leaves a tool write unknown", async (t) => {
  const f = fixture(t);
  await f.start();
  await f.emit();
  await until(() => f.dispatches.length === 1);
  f.controls.slack = async (method) => {
    if (method === "chat.update" || method === "chat.delete") throw connectError("ENOTFOUND", "getaddrinfo");
    return undefined;
  };
  for (const action of ["edit", "delete"]) {
    await assert.rejects(f.tool("message", { action, ts: "1.0", text: "new" }));
    assert.equal(f.intents.at(-1)?.status, "unknown", action);
  }
  f.controls.slack = async () => { throw slackPlatformError("channel_not_found"); };
  await assert.rejects(f.tool("message", { action: "edit", ts: "1.0", text: "new" }));
  assert.equal(f.intents.at(-1)?.status, "failed");
});

test("#18 readiness follows socket reconnects, and pendingReplies counts turns until their reply is final", async (t) => {
  let socket: SocketModeClient | undefined;
  const f = durable(t);
  const startSocket = SocketModeClient.prototype.start;
  t.mock.method(SocketModeClient.prototype, "start", async function (this: SocketModeClient) {
    socket = this;
    return startSocket.call(this);
  });
  const turn = gate();
  f.controls.dispatch = async (input) => {
    await turn.promise;
    return f.answer(input, "Answer");
  };
  await f.start();
  assert.ok(socket);
  Object.assign(socket, { delayReconnectAttempt() {} }); // Keep the client's own reconnect timer out of this test.
  socket.emit("close");
  assert.equal(f.medium.readiness!(), "connecting");
  socket.emit("connected");
  assert.equal(f.medium.readiness!(), "ready");
  assert.deepEqual(f.ready, ["slack", "slack"]);
  assert.equal(f.medium.pendingReplies!(), 0);
  await f.emit();
  await f.emit(event("1725550000.000002", { thread_ts: ROOT }));
  await until(() => f.medium.pendingReplies!() === 2);
  turn.resolve();
  await until(() => f.settled.length === 2 && f.medium.pendingReplies!() === 0);
  await f.medium.stop();
  assert.equal(f.medium.readiness!(), "degraded");
});

test("#18 a host below SDK 1.15 keeps plugin-owned replies with random operation IDs", async (t) => {
  const f = durable(t);
  Object.assign(f.host, { sdkMinorVersion: 14 });
  f.controls.dispatch = async (input) => {
    assert.equal(input.reply, undefined);
    input.onEvent?.({ type: "delta", text: "Draft" });
    await until(() => f.slack.messages.size);
    return done(input, "Draft done");
  };
  await f.start();
  await f.emit();
  await until(() => [...f.rows.values()].some(({ status }) => status === "committed"));
  assert.deepEqual([...f.slack.messages.values()], ["Draft done"]);
  assert.ok([...f.rows.keys()].every((id) => !id.startsWith("turn:")));
  assert.ok(!f.intents.some(({ platformReceipt }) => platformReceipt?.action === "draft"));
  assert.deepEqual([f.settled, f.ready], [[], []]);
});
