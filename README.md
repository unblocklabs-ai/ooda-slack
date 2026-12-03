# OODA Slack Medium

Standalone Socket Mode plugin for `@unblocklabs/ooda-sdk` API v1. The host loads `ooda.plugin.json` and `dist/index.js`; no TypeScript loader is needed.

```sh
npm install
npm run build
npm run typecheck
npm test
```

The Gate 1 SDK dependency expects a built checkout at `../ooda-harness/packages/ooda-sdk`.

Set `appToken` and `botToken` in the host's `ooda-slack` plugin config. DMs and rooms default to `allowlist`: use `allowFrom` for user IDs and `channels` for room IDs. Set a policy to `open` to admit messages without an allowlist, or `disabled` to reject them. A room rule can narrow admission with `allowFrom` or `requireMention`.

Reply mode precedence is exact channel → `channels["*"]` → `replyToModeByChatType` → `replyToMode` (default `all`). `all` threads every implicit reply to a new message, `first` threads the first logical reply, and `off` leaves replies to new messages at top level. Existing threads and explicit tool targets are preserved. The ingress session key uses the original thread or the selected root message, not the number of replies sent.

Ingress commits through the host before ACK. If the process dies between commit and dispatch, replay of the committed event is a host responsibility. Replies, tool writes, and subagent cards record outbound intents against their source session. Host calls to `deliver` can record an intent only when the target resolves to an existing session; the SDK delivery API does not carry a source session ID.
