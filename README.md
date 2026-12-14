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

With `streamEdits` on and `progressCards` off, threaded replies use Slack native streaming when the sender's workspace is known. Set `nativeStreaming: false` to use message edits instead. `streamBufferSize` defaults to 20 characters; `0` uses the Slack SDK default. If an append fails after Slack confirms a timestamp, the final reply replaces the draft at that timestamp. `replyFlushTimeoutMs` defaults to 10,000; `0` disables the draft flush deadline.

With `subagentCards` enabled, the default `subagentCardStyle: "task_card"` shows a compact summary in the thread (run state, elapsed time, and latest activity) without needing to expand the native task card. Expand it for full details and output, or set `subagentCardStyle: "section"` for a section-only card. Progress and final state edit the same message.

`subagentCardUpdateIntervalMs` defaults to 20,000. Tool activity is coalesced between edits; `0` lets it flush as soon as the previous edit finishes. Milestones and terminal states bypass the interval. `subagentCardEditTimeoutMs` defaults to 10,000; `0` disables the edit deadline. `subagentCardTerminalMaxAttempts` defaults to 6; `0` allows unlimited terminal edit attempts.

Ingress commits through the host before ACK. Slack dispatches each accepted event by its receipt in session order, including follow-ups; the old `queueMode` setting no longer changes this. On startup, the host can provide queued ingress to resume without ACKing again. Automatic subagent card edits record `update` receipts separately from the create intent. Reply segments and explicit tool writes also record intents. Host calls to `deliver` can record an intent only when the target resolves to an existing session.

`accountId` defaults to `default`. Use a distinct label per workspace to separate ingress dedupe without changing Slack session keys.

`enrichmentTimeoutMs` defaults to 10,000 (0 disables the deadline). User lookups and file downloads have separate deadlines. Unavailable attachments include their Slack file ID when present so they can be retried with `message download-file`.

`initialHistoryLimit` defaults to `0` (disabled). Set it globally or in `channels` to include up to that many prior messages from one Slack replies page when the agent first joins a thread (including proactive bot-started or bot-joined threads waking without an existing session). A failed or timed-out fetch does not block the turn.

Set `userToken` to use a separate token for conversation history, thread replies, member lookups, and reaction reads. Writes still use `botToken` unless you explicitly set `userTokenReadOnly: false`.

SDK 1.4 hosts can use the read-only `slack.directory` capability for `listUsers` and `getUser`. The read token needs `users:read`, plus `users:read.email` to return email addresses.

Incoming sender lookups cache results and failures for `userLookupCacheMs` (default 300,000; `0` disables caching). With `wakeOnParticipatingThread` enabled, unmentioned replies in threads started or joined by the bot wake without an existing local session (falling back to one `conversations.replies` page using history scopes when needed). Negative participation lookups cache misses for `threadParticipationCacheMs` (default 60,000; `0` disables negative caching) and scan up to `threadParticipationScanLimit` messages per page (default 100; `0` uses Slack's 1,000-message page maximum).

`rateLimitMaxWaitMs` defaults to 10,000 (0 disables retries). A single `chat.postMessage` retries only on a confirmed rate limit within that wait budget, up to `rateLimitMaxAttempts` attempts (default 3; 0 removes the attempt cap). If Slack may have accepted a message, do not resend it.

`dmOpenTimeoutMs` defaults to 15,000. Set it to `0` to disable the deadline; stopping the adapter still cancels pending DM opens.

Local caps are `nameCacheMax` (1,000 cached users), `threadParticipationCacheMax` (1,000 tracked/missed threads), `downloadMaxBytes` (25 MiB), and `taskCardTitleMaxChars` / `taskCardOutputMaxChars` / `taskCardBodyMaxChars` (180 / 320 / 2,800). Set any of these to `0` to remove that local cap; Slack's Block Kit limits still apply. `toolDownloadTimeoutMs` defaults to 30,000; `0` disables the download deadline. Automatic child cards require the child's Slack account to match the connected account.
