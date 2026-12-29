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

With `streamEdits` on, threaded replies use Slack native streaming when the sender's workspace is known. Set `nativeStreaming: false` to use message edits instead. Replies stream prose only: tool calls never add plan rows or a progress footer. The old `progressCards` setting is still accepted but does nothing except log a deprecation warning at startup. Drafts never show text that may still become `NO_REPLY` or `HEARTBEAT_OK`. `streamBufferSize` defaults to 20 characters; `0` uses the Slack SDK default. If an append fails after Slack confirms a timestamp, the final reply replaces the draft at that timestamp. `replyFlushTimeoutMs` defaults to 10,000; `0` disables the draft flush deadline.

Replies, medium deliveries, and `message` sends and edits without `blocks` go to Slack as standard Markdown (`markdown_text`), the same as native streams. Text sent with `blocks` and upload comments use Slack mrkdwn. Set `formatMrkdwn: false` to send non-streamed text as raw Slack mrkdwn instead.

While a threaded turn runs, Slack shows its native indicator (`assistant.threads.setStatus`), such as "Bot is thinking...", then the current step in safe general terms ("Bot is running a command..."), never tool names or arguments. It goes away when the bot replies, or is cleared if the turn ends without a reply. Turns without a thread show nothing. Unmentioned messages the bot may answer with `NO_REPLY` skip the first text and show a status only once a tool runs. `threadStatus` (default `true`) turns it on or off, `threadStatusText` (default `"is thinking..."`) sets the first text, `threadStatusThrottleMs` (default 1,500; `0` = unthrottled) spaces out step updates, and `threadStatusTimeoutMs` (default 2,000; `0` disables the deadline) caps each status request. The bot token needs `chat:write`; if Slack permanently refuses the call, the indicator stays off until `botToken` changes or the plugin restarts.

With `subagentCards` enabled, each interactive orchestrator gets one card, updated in place. The host decides which children qualify by setting `surface: "card"` or `"none"` on the child. Older hosts omit `surface`; then a card opens only when a depth-1 orchestrator spawns on Slack from a `user` or `cli` session that is not cron, heartbeat or steward. Workers and reviewers never get a card or a row. A child that ends without an existing card never creates one, but an `ended` event still updates a card Slack already has, for example after a restart.

`subagentCardStyle` defaults to `"plan"`: a Slack `plan` block titled `Title — X/Y complete`, with one `task_card` row per item. The title is the child's `planTitle`, then its label, then "Background task". Long titles shorten first; if too little would remain, the count is dropped before the title. Rows come from the child's structured `report_progress` steps. Without steps, rows show its milestones in order, or a single row for its label. While a child with steps is running, a leading `pending` "Working" row shows its current safe operation; on completion the remaining `in_progress` row becomes `complete` (or `error` with a `Failed`/`Cancelled` header) and carries the final output. Duplicate task IDs get `:2`, `:3` suffixes. Plans show at most Slack's 50 tasks (the most recent ones); the header still counts all of them.

With `subagentCardStyle: "task_card"`, a plain-text section below the expandable card shows the run state, latest activity, and elapsed time as of the last edit. When the task ends, the summary drops the milestone and shows the final state and duration. Expand the card for details and output. Set `subagentCardStyle: "section"` for plain text alone. Both native styles fall back to sections if Slack returns `invalid_blocks` or `invalid_blocks_format`.

`message` receipts record `hasText` for sends, and `hasText`, `fileName` and Slack `fileIds` for uploads. When a `subagent` turn sends or uploads into the thread it came from, the tool result also carries a `hint` to return its report to the parent. Delivery is unchanged.

`subagentCardUpdateIntervalMs` defaults to 20,000. Tool activity is coalesced between edits; `0` lets it flush as soon as the previous edit finishes. Milestones and terminal states bypass the interval. `subagentCardEditTimeoutMs` defaults to 10,000; `0` disables the edit deadline. `subagentCardTerminalMaxAttempts` defaults to 6; `0` allows unlimited terminal edit attempts.

Ingress commits through the host before ACK. Slack dispatches each accepted event by its receipt in session order, including follow-ups; the old `queueMode` setting no longer changes this. On startup, the host can provide queued ingress to resume without ACKing again. Automatic subagent card edits record `update` receipts separately from the create intent. Reply segments and explicit tool writes also record intents. Host calls to `deliver` can record an intent only when the target resolves to an existing session.

On SDK 1.15 hosts, the host stores each finished reply before Slack shows it and redelivers it after a crash. Reply chunks are recorded under `turn:<eventId>:final`, and a draft's timestamp is saved as soon as Slack returns it, so recovery edits that message instead of posting another. A send that never connected (DNS failure, refused connection) is retried. A send Slack may have accepted is marked `unknown` and never repeated. If Slack no longer allows a draft to be edited, delivery fails with `draft_uneditable` instead of posting a duplicate. Older hosts keep plugin-managed replies.

`accountId` defaults to `default`. Use a distinct label per workspace to separate ingress dedupe without changing Slack session keys.

`enrichmentTimeoutMs` defaults to 10,000 (0 disables the deadline). User lookups and file downloads have separate deadlines. Unavailable attachments include their Slack file ID when present so they can be retried with `message download-file`.

`initialHistoryLimit` defaults to `0` (disabled). Set it globally or in `channels` to include up to that many prior messages from one Slack replies page when the agent first joins a thread (including proactive bot-started or bot-joined threads waking without an existing session). A failed or timed-out fetch does not block the turn.

Set `userToken` to use a separate token for conversation history, thread replies, member lookups, and reaction reads. Writes still use `botToken` unless you explicitly set `userTokenReadOnly: false`.

SDK 1.4 hosts can use the read-only `slack.directory` capability for `listUsers` and `getUser`. The read token needs `users:read`, plus `users:read.email` to return email addresses.

Incoming sender lookups cache results and failures for `userLookupCacheMs` (default 300,000; `0` disables caching). With `wakeOnParticipatingThread` enabled, unmentioned replies in threads started or joined by the bot wake without an existing local session (falling back to one `conversations.replies` page using history scopes when needed). Negative participation lookups cache misses for `threadParticipationCacheMs` (default 60,000; `0` disables negative caching) and scan up to `threadParticipationScanLimit` messages per page (default 100; `0` uses Slack's 1,000-message page maximum).

`rateLimitMaxWaitMs` defaults to 10,000 (0 disables retries). A single `chat.postMessage` retries only on a confirmed rate limit within that wait budget, up to `rateLimitMaxAttempts` attempts (default 3; 0 removes the attempt cap). If Slack may have accepted a message, do not resend it.

`dmOpenTimeoutMs` defaults to 15,000. Set it to `0` to disable the deadline; stopping the adapter still cancels pending DM opens.

Use a dedicated `downloadsDir` (default `slack-downloads` under the state directory). On startup and hourly, Slack removes regular files with the `<uuid>-` download prefix older than `downloadsRetentionDays` (default 14, 0 keeps files indefinitely by age), then removes the oldest remaining files by modification time until their combined size fits `downloadsMaxBytes` (default 0, unlimited). Files under one hour old count toward the byte limit but are protected from eviction. The directory itself may be a symlink. Symlink entries and subdirectories are skipped. The separate `downloadMaxBytes` limit applies per attachment.

Local caps are `nameCacheMax` (1,000 cached users), `threadParticipationCacheMax` (1,000 tracked/missed threads), `downloadMaxBytes` (25 MiB), and `taskCardTitleMaxChars` / `taskCardOutputMaxChars` / `taskCardBodyMaxChars` (180 / 320 / 2,800). Set any of these to `0` to remove that local cap; Slack's Block Kit limits still apply. `toolDownloadTimeoutMs` defaults to 30,000; `0` disables the download deadline. Automatic child cards require the child's Slack account to match the connected account.
