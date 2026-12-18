//! Protocol version constant (§5.17, §5.7).
//!
//! The protocol version is independent of the daemon crate version and is
//! exposed on the wire in `client.hello` → `server.protocolVersion` and
//! `system.status` → `protocolVersion`. Version 3.0 removes the
//! `pr.waitForChanges` router method (breaking; superseded by background
//! hooks, §5.40), covering 311 dispatchable method names (275 router +
//! 34 fast-path + 2 aliases) + 1 notification + 4 reverse RPCs. Version 3.1
//! adds the hook TTL (additive; §5.40): `ttlMs` / `expiresAt`, the terminal
//! `expired` state, and the `hook:expired` event — no method-catalog change.
//! Version 4.0 changes the `terminal.list` response shape (breaking; §5.13,
//! monorepo#1334): the bare terminals array is retired in favor of the
//! `{ terminals, daemonBootId }` envelope — no method-catalog change. Version
//! 4.1 adds `agent.listActive` (additive; §5.5, monorepo#1395). Version 4.2
//! adds `workspace.diskUsage` and stops populating `Workspace.diskUsage` on
//! `workspace.list` / `workspace.get` rows (§5.1, monorepo#1396) — the field
//! was optional, so row shapes remain valid for existing clients. Version 4.3
//! adds `voice.transcribe` (additive): daemon-side speech-to-text over a
//! pluggable provider (`ElevenLabs` Scribe | `OpenAI`) — 278 router methods,
//! 315 total. Version 4.4 structures the `voice.transcribe` no-API-key error
//! data as `{ code: "voice-no-api-key", detail }` (§5.41, monorepo#1448) —
//! same `-32603` / "Internal error" envelope, no method-catalog change.
//! Version 4.5 adds `agent.markSeen` (additive; §5.5): the per-conversation
//! seen marker (`lastSeenMessageId` in session metadata, monotonic advance,
//! `agent:updated` emit, served on the `AgentLite` metadata projection) —
//! 279 router methods, 316 total. Version 5.0 removes the 11 caller-less
//! `pr.*` router methods (breaking; §5.7, monorepo#1506) — `pr.capabilities`,
//! `pr.listComments`, `pr.listReviewComments`, `pr.getReviews`,
//! `pr.listCheckRuns`, `pr.merge`, `pr.updateBranch`, `pr.postComment`,
//! `pr.replyToReviewComment`, `pr.resolveThread`, `pr.createReview` — keeping
//! only `pr.status` and `pr.refresh`; the `github.*` explicit-addressing
//! surface (§5.27) and the MCP-only `ws.pr.snapshot` engine are unchanged —
//! 268 router methods, 305 total. Version 5.1 adds workspace-derived
//! vocabulary for voice dictation (additive; §5.41): the optional
//! `workspaceId` param on `voice.transcribe` and the new
//! `voice.getWorkspaceVocabulary` router method, plus the
//! `voice.workspaceVocabulary.maxTerms` setting — 269 router methods,
//! 306 total. Version 5.2 adds the first-class `reasoningEffort` session
//! field (additive; §5.5): accepted on `agent.create`, patchable/clearable
//! via `agent.update` `changes`, and served on the `AgentSession` /
//! `AgentLite` projections (omitted when unset) — no method-catalog change.
//! Version 6.0 removes the `event.recentFiles` and `event.directoryChanges`
//! router methods (breaking; §5.10, follow-up to intentd#951, matching the
//! v3.0/v5.0 removal precedent): both are superseded end-to-end by the
//! hybrid `file:*` event persistence introduced in the same change, and now
//! return `-32601` (method not found) — no other method-catalog change.
//! Version 6.1 adds the PR-monitor FE surface (additive; §5.42):
//! `prMonitor.list`, `prMonitor.cancel` and `prMonitor.flush` router methods
//! backing the agent-side `ws.pr.monitor` engine, plus the `prMonitor:*`
//! event category — 270 router methods, 307 total. Version 6.2 adds
//! `github.branches.listCached` (additive; §5.27): branch names read from
//! the daemon's local repo cache with no network I/O — 271 router methods,
//! 308 total. Version 6.3 adds `debug.sampleStacks` (additive; §5.43,
//! monorepo#1755): a point-in-time sample of the daemon's own thread stacks
//! rendered as a human-readable text report — 272 router methods, 309 total.
//! Version 6.4 adds the `host.checkNode` and `host.checkGh` fast-path methods
//! (additive; §5.14, monorepo#1891): uncached node/gh detection mirroring
//! `host.checkGit` (`{ available, version?, path? }`) so a fresh install is
//! seen immediately — 272 router methods, 311 total. Version 6.5 adds the
//! `file.placeAttachment` router method (additive; §5.9, monorepo#1948):
//! daemon-mediated attachment placement into the git-ignored
//! `.intent/attachments/` workspace directory with collision-safe naming —
//! 273 router methods, 312 total. Version 6.6 adds `workspace.transfer.plan`
//! (additive; §5.1): read-only transfer preview — the versioned export
//! manifest (tables, assets, git summary) plus the size estimate (DB rows +
//! assets + estimated git bundle) and pre-flight warnings — 274 router
//! methods, 313 total. Version 6.7 adds the delete grace window
//! (additive; §5.1 / §5.5): the optional `undoDelayMs` param on
//! `workspace.delete` and `agent.delete` (schedules an in-memory pending
//! deletion, returning `{ success, scheduled, deleteAt }`), the
//! `workspace.cancelDelete` / `agent.cancelDelete` router methods, the
//! `workspace:delete-scheduled` / `workspace:delete-cancelled` and
//! `agent:delete-scheduled` / `agent:delete-cancelled` events (§6.5), and
//! the optional `pendingDeleteAt` field on `Workspace` rows and the
//! `AgentLite` / `AgentSession` projections. Scheduling an agent delete
//! does NOT stop the agent (the deadline commit does), and a workspace
//! delete — immediate or committed-from-pending — supersedes pending agent
//! deletes inside it — 276 router methods, 315 total. Version 6.8 adds the
//! `task.setRelations` router method (additive; §5.4, monorepo#1974): writes
//! the first-class `dependsOn` / `conflictsWith` task relations (validated,
//! cycle-checked) that `task.getMyTask` / `task.list` / `note.listTasks`
//! project with the computed `unmetDependsOn` — 277 router methods, 316 total.
//! Version 6.9 adds the staged import surface `workspace.import.begin` /
//! `.chunk` / `.commit` / `.abort` (additive; §5.1): chunked, idempotent
//! upload of a transfer zip archive with an atomic checksum-verified commit
//! — nothing is visible in `workspace.list` until commit succeeds — 281
//! router methods, 320 total. Version 6.10 adds the `repo.warmCache` router
//! method (additive; §5.6): opportunistic background refresh of the
//! daemon-managed repo cache for one GitHub repo — `{ started: true, owner,
//! repo }` returned immediately, the fetch running detached with no events;
//! at most one warm daemon-wide, a second call while one is in flight is
//! rejected with `-32603` carrying `error.data = { code: "warm-in-flight",
//! owner, repo }` — 282 router methods, 321 total. Version 6.11 adds the
//! source-side export surface `workspace.export.start` / `.read` /
//! `.finalize` / `.abort` (additive; §5.1): agents stopped and the transfer
//! zip archive built on a background task (progress/outcome on the new
//! `workspace:transfer:progress` / `:ready` / `:failed` events, §6.5),
//! chunked idempotent download, and a finalize that applies the
//! post-transfer source state (status message + optional archive) — 286
//! router methods, 325 total. Version 6.12 adds the attachment registry
//! (additive; §5.9): `file.placeAttachment` records each placed file under a
//! daemon-minted UUID and additively returns `{ attachmentId, mimeType?,
//! uploadedAt }`, the new `file.getAttachmentInfo` router method serves the
//! registry row (`{ attachmentId, fileName, mimeType?, size, uploadedAt,
//! path, exists }`), file blocks gain the attachment-reference variant
//! (`{ type: "file", attachmentId, fileName, mimeType?, size? }` — exactly
//! one of `data` / `attachmentId`, §5.5), and the MCP `ws.file.getAttachment`
//! binding copies a registered attachment into the calling agent's working
//! directory (§6.8) — 287 router methods, 326 total. Version 6.13 adds the
//! additive `childProcesses` / `childMemoryBytes` / `childMemoryPeakBytes`
//! result fields to `system.status` (§5.7): the process count, aggregate
//! resident memory, and since-start high-water mark of the daemon's whole
//! descendant tree. The count and the instantaneous total are sampled every
//! 5s; the peak additionally takes a 500ms-cadence reading while an ephemeral
//! adapter chain is live, so it can exceed any instantaneous value ever
//! published (monorepo#2107). The existing `memoryBytes` covers only
//! the daemon binary and understates its real cost by more than an order of
//! magnitude once agents are live — measured on a dev seat, a 183 MB daemon
//! owned a 21.5 GB process tree — so a client cannot attribute system memory
//! pressure to agents without these. The peak is carried separately because
//! ephemeral quick-action and model-probe adapters live only seconds and have
//! drained by the time a debug bundle is captured. All three are `null` until
//! the first sample lands; no new methods — 287 router methods, 326 total.
//! Version 6.14 adds the additive `adapter-busy` error shape to
//! `agent.completeOnce` (§5.32): the daemon now bounds concurrently live
//! ephemeral ACP adapters (`agents.maxConcurrentAdapters`, default 6), so an
//! over-limit call queues instead of spawning, and one whose own `timeoutMs`
//! expires while queued is rejected with `-32603` carrying
//! `error.data = { code: "adapter-busy", provider, waitedMs, limit }`. Each
//! adapter chain costs ~610 MB and holds no agent slot, so before the bound a
//! quick-action fan-out could spawn until `server.maxOutstandingRpcs`
//! (monorepo#2062). Nothing was spawned when this error is returned, so a
//! retry is always safe — no new methods, 287 router methods, 326 total.
//! Version 6.15 adds multi git root tracking (additive; §5.6, monorepo#2053):
//! the `gitRoot.list` router method serves the workspace's registered
//! secondary git roots as `{ gitRoots: [...] }` (each wire row is the
//! persisted `WorkspaceGitRoot` plus a live-read `branch?`), six git reads —
//! `git.status`, `git.changes`, `git.diffs`, `git.commits`, `git.showFile`,
//! and `git.branchStatus` (where `workspaceId` + `gitRootId` may stand in
//! for `repoPath`; `repoPath` wins when both are supplied) — gain the
//! optional `gitRootId` param scoping the read to a registered root (an
//! unknown or foreign-workspace id is `-32602` with an identical message;
//! empty/whitespace values read as absent), and the `gitRoot:registered` /
//! `gitRoot:updated` / `gitRoot:unregistered` event family surfaces the
//! daemon-owned root lifecycle (agent registration via the MCP-only
//! `ws.git.registerRoot` / `ws.git.unregisterRoot` / `ws.git.listRoots`
//! bindings, submodule auto-detection, auto-prune, per-root PR discovery) —
//! 288 router methods, 327 total. Version 6.16 adds the staged chunked
//! attachment upload surface `file.attachmentUpload.begin` / `.chunk` /
//! `.commit` / `.abort` (§5.9): chunked, idempotent upload of an attachment
//! payload larger than one RPC frame (16 MiB decoded per chunk, 1 GiB per
//! attachment), with `commit` SHA-256-verifying the assembled payload and
//! placing it through the same collision-safe placement + attachment
//! registry path as `file.placeAttachment` — the commit result is
//! byte-shape-identical to a successful `placeAttachment` result. Sessions
//! are in-memory only: a daemon restart drops them and orphaned staging
//! dirs are swept lazily by the next `begin` — 292 router methods, 331
//! total. Version 6.17 adds the daemon-owned orthogonal `waiting` flag on
//! `Workspace` projections plus the `workspace:waiting-changed` event
//! (additive; §5.1, §6.5), and unwinds the hook/PR-monitor/completion-watch
//! folds from the `displayStatus` `in_progress` promotion — no
//! method-catalog change, 292 router methods, 331 total. Version 6.18 adds
//! the `file.readChunk` router method (additive; §5.9, monorepo#2458): one
//! offset-windowed slice of a workspace file's raw bytes served FE-ward as
//! `{ content (base64), bytesRead, size }` — the binary counterpart of the
//! UTF-8-only `file.read`, with the same within-workspace containment
//! guard, a 16 MiB decoded per-call cap (over-cap → -32602), directory
//! rejection (-32602), and empty-chunk reads at/past EOF — 293 router
//! methods, 332 total. Version 7.0 reworks the batch `agent.delegate`
//! form (breaking; §5.5, part 2 of monorepo#2457): each `tasks` entry now
//! accepts a bare taskNoteId string OR an object
//! `{ taskNoteId, specialist?, model?, reasoningEffort? }` whose per-task
//! options override the call's top-level defaults (additive half), while
//! the `greedy` batch param is REMOVED — a request passing it is rejected
//! with `-32602` ("greedy was removed; delegate a held task individually
//! to force it past the conflict hold"), the batch result no longer echoes
//! `greedy`, `started` rows never carry conflict overlap, and the
//! `held:conflict` reason now points at individual delegation — no
//! method-catalog change, 293 router methods, 332 total. Version 7.1 adds
//! the ordinal seek param `aroundIndex` on `agent.getConversation`
//! (additive; §5.5): the page containing the 0-based ordinal from the
//! OLDEST message, clamped into `[0, totalMessages - 1]` (negative or
//! non-integer is `-32602`; supplying it together with `aroundMessageId`
//! is `-32602` naming the conflict), carrying the same `nextToken` /
//! `prevToken` seek cursors as `aroundMessageId` pages — no method-catalog
//! change, 293 router methods, 332 total. Version 7.2 adds the
//! `agent.getMessageBlock` router method (additive; §5.5): one FULL content
//! block of one persisted message by block id — the on-demand counterpart
//! of the `projection: "slim"` conversation read — `{ block }`, resolving
//! persisted assistant ids and serve-time synthetic `{messageId}:{index}`
//! ids alike (unknown message/block id is `-32602` naming the id; unknown
//! agent or workspace mismatch is not-found); the
//! `agent:last-message` event (additive; §6.5): the content-bearing
//! companion emitted alongside EVERY `agent:message` — the id-only echo
//! enriched with the persisted preview projections the write just computed
//! (`lastMessageRole`/`lastMessageId` plus `lastAgentResponse` /
//! `lastUserMessage` / `lastToolUse` on user/assistant rows) — and the
//! additive `AgentLite.lastToolUse` field (§5.5): the newest
//! user/assistant message's LAST `tool_use` block preview
//! (`{ name, input?, inputTruncated?, inputBytes? }`, input bounded by the
//! §5.5 slim budget), denormalized at message-write time
//! (migration 0098) — 294 router methods, 333 total. Version 7.3 adds the
//! `mcp.testConnection` router method (additive; §5.22.2): a one-shot
//! connection/auth probe of an HTTP/SSE MCP endpoint run from the daemon
//! host — a single JSON-RPC `initialize` POST with optional caller headers
//! plus the stored `mcp.oauth.*` bag injected as the `Authorization` header
//! when available (only when the probe URL shares the saved config's
//! origin) — returning
//! `{ status: "connected"|"auth_required"|"error", statusCode?,
//! errorMessage? }`, so the FE no longer contacts MCP server URLs directly —
//! 295 router methods, 334 total. Version 7.4 adds the
//! `agent.listUserMessages` router method (additive; §5.5): all user-role
//! messages of one agent as lightweight index items, oldest→newest —
//! `{ agentId, items: [{ id, preview, createdAt, metadata? }], total }` —
//! with `preview` the extracted plain text bounded to `previewChars`
//! characters (default 300, server-clamped into [1, 2000]) and `metadata`
//! passed through verbatim when present; non-user rows are never included,
//! roles are filtered in SQL and the transcript is never hydrated (unknown
//! agent or workspace mismatch is not-found) — 296 router methods,
//! 335 total. Version 7.5 adds soft agent retirement (additive; §5.5): the
//! `agent.restore` router method clears a session's `retiredAt` mark
//! (`{ success, restored }`; restoring a non-retired session is the no-op
//! `restored: false`), `agent.list` gains the optional `includeRetired`
//! boolean param (default `false` — retired rows are excluded; `true` serves
//! them carrying the additive presence-detected `retiredAt` field, also on
//! `agent.get` / `agent.getSession`), the `agent:retired` event joins the
//! agent family alongside the now-emitted `agent:restored`, and retirement
//! itself stays MCP-only (`ws.agent.retire`, self-scoped, gated by
//! `agentFeatures.peerAgents`) per the §6.8 principle — 297 router methods,
//! 336 total. Version 8.0 makes the slim conversation projection the wire
//! default (BREAKING; §5.5): an absent / `null` `projection` on
//! `agent.getConversation` and `chat.subscribe` now serves slim (bounded
//! tool/image block bodies + the slim page byte budget) instead of full
//! fidelity, so no unbudgeted read remains on the conversation surfaces
//! (`agent.getSession` still serves the full `messages` log and is the
//! remaining known unbudgeted transcript read) — full block bodies are
//! read on demand via `agent.getMessageBlock`;
//! `projection: "slim"` remains accepted as an explicit no-op and any other
//! value stays `-32602`. No method-catalog change — 297 router methods,
//! 336 total. Version 8.1 adds the optional `projection` param on
//! `note.list` (additive; §5.2): absent / `null` / `"full"` keep the full
//! rows byte-identical to before (full stays the default — consumers still
//! read `content` off list rows, monorepo#3573); `"slim"` serves bounded
//! listing rows with `content` omitted, replaced by `contentPreview` (first
//! 500 chars) plus `contentLength` (total chars, the `note.listVersions`
//! unit), every other Note field unchanged; any other value is `-32602`.
//! No method-catalog change — 297 router methods, 336 total. Version 8.2
//! extends the same optional `projection` param to `note.subscribe`
//! (additive; §6.9, monorepo#3586 — the subscription half of the note.list
//! slim story): absent / `null` / `"full"` keep the full rows byte-identical
//! to before (full stays the default, matching `note.list`); `"slim"`,
//! fixed for the subscription's lifetime, serves the same bounded slim rows
//! (`content` → `contentPreview` + `contentLength`) on the seq-0 snapshot
//! AND every `added`/`updated` delta re-read, so a slim-adopting client has
//! no unbounded note-channel frame class left; any other value is `-32602`.
//! The `task`/`agent` channels are untouched (the param stays an ignored
//! unknown key there). No method-catalog change — 297 router methods,
//! 336 total. Version 8.3 adds the `agent.list` retired-bin read
//! (additive; §5.5): the optional `retiredOnly` param serves ONLY
//! soft-retired rows (each carrying `retiredAt`, via an SQL-side
//! `retired_at IS NOT NULL` filter; `includeRetired` + `retiredOnly`
//! together is `-32602`), and every response variant gains the
//! always-present `retiredCount` field (one SQL COUNT of the workspace's
//! soft-retired sessions). No method-catalog change — 297 router methods,
//! 336 total. Version 8.4 caps the `git.status` wire response (additive;
//! §5.6, monorepo#3635): `files` is truncated to at most 5000 entries per
//! response — tracked changes preferred over untracked, relative order
//! preserved — and a truncated result carries the additive
//! `filesTruncated: true` + `totalFiles` (full pre-cap count) markers, both
//! omitted on an untruncated result so the pre-8.4 shape is preserved
//! byte-for-byte; aggregate flags (`hasUncommittedChanges`,
//! `hasUntrackedFiles`) still reflect the full scan, and `git.changes` is
//! deliberately uncapped. No method-catalog change — 297 router methods,
//! 336 total. Version 8.5 adds agent liveness observability
//! (additive; §5.5, monorepo#3647): the optional `includeInProgress`
//! boolean param on `agent.getConversation` (absent / `null` / `false`
//! byte-identical; non-boolean `-32602`) — when `true` and the served page
//! ends at the live tail, the in-flight turn's partial assistant message
//! (streamed blocks so far, slim-bounded like persisted rows, excluded
//! from `totalMessages`/pagination) is appended as a trailing
//! `inProgress: true` row (its blocks hydrate via `agent.getMessageBlock`
//! mid-turn: an unpersisted message id matching the live turn resolves
//! from the slot's streamed blocks); `AgentLite.lastActivity` is overlaid
//! mid-turn with the live-turn stream stamp (max of persisted `updatedAt`
//! and `lastStreamActivityAt`) so it advances on tool-call/stream
//! activity; and `agent.diagnostics` rows key `staleResponding` on that
//! same liveness-aware max, additionally serving the raw
//! `lastStreamActivityAt?` (presence-detected, omitted when no turn is
//! streaming). No method-catalog change — 297 router methods, 336 total.
//! Version 8.6 adds the `system.requestUpdate` fast-path method (additive;
//! §5.7): no params, served on BOTH transports (unlike `system.shutdown` —
//! a remote client is exactly who needs to trigger an update); the daemon
//! locates the supervising sitter's pidfile (`<data_dir>/sitter/sitter.pid`),
//! verifies the pid is live, and sends it SIGUSR1 (the sitter's "check for
//! updates now" signal), returning `{ ok: true }`; a daemon that is not
//! sitter-supervised (missing/stale pidfile, or a platform without unix
//! signals) gets `-32603` with the reason. Method catalog grows by one
//! fast-path method — 297 router methods, 337 total. Version 8.7 adds the
//! always-present `updateSupported` boolean result field to `system.status`
//! (additive; §5.7, intent-hq/intent#3875): true exactly when the daemon is
//! currently sitter-supervised — the same pidfile + parent/name verification
//! `system.requestUpdate` performs, evaluated signal-free at read time — so
//! a client can gate its update affordance without probing
//! `system.requestUpdate`; always `false` on platforms without unix signals.
//! No method-catalog change — 297 router methods, 337 total. Version 9.0
//! removes the legacy workspace importer (breaking; §5.7): the
//! `system.importLegacy` fast-path method is gone from the catalog — callers
//! now get `-32601` — along with the `intentd import` / `intentd
//! import-legacy` CLI subcommands and the first-boot auto-import in `serve`.
//! Method catalog shrinks by one fast-path method — 298 router methods,
//! 337 total. Version 9.1 restores the legacy workspace importer (additive;
//! §5.7): the `system.importLegacy` UDS-only fast-path method is back in the
//! catalog exactly as before the 9.0 removal, along with the `intentd
//! import` / `intentd import-legacy` CLI subcommands and the first-boot
//! auto-import in `serve`. 9.0 already shipped, so the restoration lands as
//! an additive minor bump rather than a rollback of 9.0. Method catalog
//! grows by one fast-path method — 298 router methods, 338 total. Version
//! 9.2 adds the optional `gitRootId` param to `git.agentCommit` (additive;
//! §5.6, monorepo#2053 follow-up): the commit targets the registered
//! secondary git root instead of the workspace worktree, resolved exactly
//! like the six root-scoped reads (empty/whitespace-only treated as absent;
//! unknown/foreign id → `-32602` "Unknown git root: <id>"), and the
//! resulting `git:commit` / `changes:git-status` events carry an additive
//! `gitRootId` field. No method-catalog change — 298 router methods, 338
//! total. Version 9.3 adds the `host.providerTestPrompt` fast-path method
//! (additive; §5.14): one live end-to-end ACP prompt ("say hello") against a
//! provider's adapter — the only conclusive auth check for providers that
//! serve local probes uncredentialed and fail only at `session/prompt`
//! (claude-code). Success `{ ok: true }` promotes the cached
//! `host.providerAuthStatus` verdict to a hard `true`; failures are
//! structured `{ ok: false, reason, message }` (`reason` ∈ `unsupported |
//! not-installed | spawn-failed | auth-required | busy | timeout | error`,
//! never a
//! wire error — only an unknown `providerId` is `-32602`), and an
//! auth-required failure demotes the verdict like the runtime spawn seam.
//! `providers.catalog` rows gain the always-present `supportsTestPrompt`
//! boolean (`false` only for unsloth, whose first prompt can trigger a very
//! long model download). Method catalog grows by one fast-path method —
//! 298 router methods, 39 fast-path, 339 total. Version 9.4 adds provider
//! auth identity metadata (additive; §5.14): `host.providerAuthStatus`
//! entries gain the optional `identity: { email?, orgName?,
//! subscriptionType? }` object, captured from claude-code's logged-in
//! `claude auth status` JSON report, riding the cached verdict (demotion
//! clears it, test-prompt promotion preserves it) and absent for providers
//! without identity. No method-catalog change — 298 router methods,
//! 39 fast-path, 339 total. Version 9.5 retires the question-hold delivery
//! gate (§5.5): pending questions no longer park automatic deliveries —
//! agent-to-agent sends, `agent.sendToTask`, parent/subscription wakes and
//! the queue drain all proceed while `pendingQuestionsMessageId` is set, so
//! the `heldForQuestions: true` result flag (and the MCP `ws.agent.send` /
//! `ws.agent.sendToTask` `delivery: "held"` outcome) is never produced and
//! is removed from the wire. The pending-question marker lifecycle
//! (set/clear, `agent.dismissQuestions` + its system notice, the
//! `needs_attention` derivation and `agent:updated` projections) is
//! unchanged. No method-catalog change — 298 router methods, 39 fast-path,
//! 339 total. Version 9.6 adds the single-issue read `github.issues.get`
//! (`{ owner, repo, number }` → `{ issue: GithubIssue }`; §5.27) and enriches
//! the `GithubIssue` DTO: `user.login`, `createdAt` and `updatedAt` are now
//! populated from the forge payload (additive — the keys already existed as
//! placeholders) on `github.issues.get` / `.list` / `.search`. Method
//! catalog grows by one router method — 299 router methods, 39 fast-path,
//! 340 total. Version 9.7 is an additive minor bump over 9.6 that adds the
//! `workspace.localChanges` method (§5.1): the local git work archiving or
//! deleting a workspace would lose —
//! `{ roots: [...], hasUnpushedCommits, hasUncommittedChanges }`
//! with one row per evaluated root (the primary worktree first, skipped when
//! the workspace is remote or not a git repository; then every registered
//! secondary root in `gitRoot.list` order, always evaluated), each carrying
//! `kind`, `gitRootId` (secondary only), `path`, `branch?`, `hasRemoteRefs`,
//! `unpushedCount` (commits no `refs/remotes/*` ref reaches, saturating at
//! 1000 — exact for never-pushed branches, unlike the upstream-relative
//! `git.status.ahead`), `uncommittedCount` (distinct paths in the
//! `git.status.files` entry set), and `error` only when the root could not
//! be read (counts then 0). Unknown workspace → `-32602`. Method catalog
//! grows by one router method — 300 router methods, 39 fast-path, 341
//! total.
//!
//! Version 9.8 adds guided Antigravity setup (§5.44). The four local-app
//! methods are `providers.setup.status`, `providers.setup.start`,
//! `providers.setup.login`, and `providers.setup.cancel`. The reverse request
//! `providers.setup.openLogin` asks the owning app to open the sign-in URL
//! after explicit user consent. The catalog contains 300 router methods,
//! 43 fast-path methods, and two aliases: 345 client-callable names.
//! The five reverse methods are counted separately.
//!
//! Version 9.9 adds the REV-2 per-workspace browser-client pin. `client.list`
//! (global) reports live hello'd connections grouped by `clientId`, a client
//! counting as `browserExec`-capable when ANY of its live connections
//! advertises it; `workspace.getBrowserClient` / `workspace.setBrowserClient`
//! read and persist the pin (`Workspace.browserClientId`, omitted when
//! unset; `-32602` for Chief / unknown workspace / never-hello'd clientId;
//! `workspace:updated { changes: { browserClientId } }`). Agent-initiated
//! `browser.exec` dispatches to the pinned client when set — pinned but
//! offline is `-32603`, never a silent fallback. The catalog grows by three
//! router methods — 303 router methods, 43 fast-path, two aliases: 348
//! client-callable names.
//!
//! Version 9.10 adds the daemon-owned browser tab registry (REV-2 Model 2 & 6).
//! Four additive fast-path methods: `browser.listTabs` (any client; entries
//! decorated with `hostName` / `hostConnected` from the live reverse
//! registry) and the host-only reports `browser.upsertTab`,
//! `browser.removeTab`, and `browser.syncTabs`, which are keyed by the
//! connection's `client.hello` identity (never a wire parameter) and answer
//! `-32602` on an un-hello'd connection or when a report would move a known
//! `tabId` to another workspace. Three additive workspace events:
//! `browser:tab-opened`, `browser:tab-updated`, `browser:tab-closed`. The
//! catalog contains 303 router methods, 47 fast-path methods, and two
//! aliases: 352 client-callable names. The five reverse methods are
//! counted separately.
//!
//! Version 9.11 routes agent browser traffic through the registry (REV-2
//! Model 3–6 & 10). Agent-initiated `browser.exec` dispatches to the
//! workspace's **driving client** — the pin, else the host of the
//! workspace's claimed tabs, else the first-connected eligible client — and
//! answers `listTabs` itself from the registry (all hosts aggregated,
//! `hostClientId` / `hostName` / `hostConnected` per entry); a `claimTab`
//! executed on the driving client re-homes the tab's row there
//! (`browser:tab-updated { changes: { hostClientId, ownerAgentId } }`), and
//! `workspace.setBrowserClient` moves every claimed tab to the new pin. Two
//! additive fast-path methods (any client): `browser.navigateTab { tabId,
//! url }` routes a navigation to the tab's driving client / host and echoes
//! the action envelope; `browser.closeTab { tabId, force? }` routes the
//! close, or with `force` (or an offline target) tombstones the row
//! daemon-side and publishes `browser:tab-closed`. Unknown `tabId` is
//! `-32602`; an offline target is `-32603` ("browser client … for this
//! workspace is not connected"). The catalog contains 303 router methods,
//! 49 fast-path methods, and two aliases: 354 client-callable names. The
//! five reverse methods are counted separately.
//!
//! Version 9.12 adds the `auth_required` external MCP-server lifecycle state
//! (additive; §5.22): HTTP 401/403 from a remote probe or forwarded call tells
//! clients to authenticate. No method-catalog change.
//!
//! Version 9.13 adds idempotent attachment placement (additive; §5.9,
//! intent-hq/intent#4691): the optional `idempotencyKey` param on
//! `file.placeAttachment` and `file.attachmentUpload.begin`, the presence-
//! detected `replayed: true` result marker on a same-key replay, and the
//! `{ workspaceId, idempotencyKey }` selector arm on `file.getAttachmentInfo`
//! (exactly one of `attachmentId` | the key pair). Bindings are per
//! workspace, retained 7 days. No method-catalog change.
//!
//! Version 10.0 drops the inline `data` arm of `fileBlocks` (breaking; §5.5).
//! The 6.12 "exactly one of `data` / `attachmentId`" rule is replaced by
//! "every entry carries a non-empty `attachmentId`": an entry carrying `data`
//! (with or without a reference) or missing `attachmentId` is `-32602` naming
//! the index, on every seam that accepts `fileBlocks` — `agent.sendMessage`,
//! `agent.queueMessage`, `agent.editAndRegenerate`, `agent.create`,
//! `agent.update`, and `workspace.create`'s `initialAgent`. Prompt assembly
//! no longer emits ACP `resource` blobs from file blocks. Persisted legacy
//! inline file blocks are not rewritten; on the way out, every read surface
//! (`agent.getConversation` in both projections, the `chat.subscribe` seq-0
//! snapshot and delta re-reads, `agent.getMessageBlock`) serves such a block
//! as `{ type: "text", text: "Attached file: <fileName>" }` (`"Attached
//! file"` when the name is missing) with the bytes dropped. `imageBlocks`
//! keep their inline arm unchanged. No method-catalog change.
//!
//! Version 10.1 adds the `github.relatedRepos.list` router method (additive;
//! §5.27): the GitHub repositories a remote repository's `.gitmodules`
//! references, fetched via the contents API without a clone →
//! `{ repos: [{ owner, repo, path }] }` (file order, deduplicated, the parent
//! excluded, capped at 5; a missing or unparsable file is `{ repos: [] }`,
//! never an error). Also within 10.1 (additive optional param, no catalog
//! change): `github.pulls.search` / `github.issues.search` accept
//! `repos?: [{ owner, repo }]` extras — ONE search request spanning at most
//! 6 repositories (addressed + extras, deduplicated; over-cap or a malformed
//! entry → `-32602`), `sort=updated`, every item's `owner` / `repo` naming
//! its own hit's repository. The catalog contains 304 router methods, 49
//! fast-path methods, and two aliases: 355 client-callable names.
//!
//! Version 10.2 adds two always-present `system.status` result fields
//! (additive; §5.7): `busyAgents` — agents with a turn in flight — and the
//! `idleUpdateCheck` object `{ enabled, supported, lastRequestedAt,
//! nextEligibleAt, restartPending }` describing the daemon→sitter idle
//! update handshake: the daemon itself asks the sitter for an idle-mode
//! update check (SIGUSR2, rate-limited, only while no turn is in flight) and
//! exits for a staged update only once idle; `system.requestUpdate`
//! (SIGUSR1) still restarts immediately. No method-catalog change.
//!
//! Version 10.3 adds multiplayer (additive; staged as 9.14 / 9.15 while
//! main moved to 10.x). Principals (multiplayer w1): every connection
//! is bound to a principal at admission (UDS and the legacy bearer token →
//! the primary user; a hashed per-principal credential → its principal) and
//! `principal.me` returns that binding
//! (`{ id, login?, displayName?, avatarUrl?, isAdministrator }`).
//! `workspace.get` / `workspace.list` rows carry the flattened membership
//! summary `ownerPrincipalId?`, `myRole?` (`owner` | `collaborator`, relative
//! to the caller), `memberCount`, `openInviteCount`.
//!
//! Also within 10.3, invite links and the identity-only join
//! (multiplayer w4): `workspace.invite.create` (fast path; returns the
//! `intent://invite?…` link — the pair envelope minus the bearer token plus
//! `inviteId` / `secret`, the secret exactly once), `workspace.invite.list` /
//! `workspace.invite.revoke`, `workspace.members.leave`, `principal.revokeSelf`
//! (closes the caller's own connections), and the unauthenticated `/invite`
//! WSS endpoint serving the guest join methods below. Invite refusals
//! carry `error.data.code` (`invite-expired`, `invite-revoked`,
//! `invite-redeemed`, `invite-pin-mismatch`, `invite-flow-busy`, …). Also
//! within 10.3, ephemeral presence (multiplayer w5): `presence.update` /
//! `note.presence.update` (fast path), `presence.snapshot`, and the
//! `note.presence.subscribe` / `note.presence.unsubscribe` channel pair.
//! Also within 10.3, the collaborator picker's `github.users.search`
//! router method (additive; §5.27, administrator-only): login-prefix user
//! search over `GET /search/users` — `{ query, limit? }` → `{ users: [{ id,
//! login, avatarUrl, htmlUrl }] }`. `query` is required (`-32602` when
//! missing; a blank query answers `{ users: [] }` without a forge call); the
//! forge request keeps only the leading run of login characters (ASCII
//! alphanumerics and `-`), so search qualifiers / booleans typed after it
//! never reach GitHub's search parser and a query with no such prefix
//! answers `{ users: [] }`; `limit` defaults to 8 and is clamped into
//! `[1, 10]`. Also within 10.3,
//! `workspace.invite.list` rows (and the `invite` of `workspace.invite.create`)
//! carry the additive `url` — the open invite's `intent://invite?…` link
//! rebuilt from the stored secret — omitted when the row predates the
//! stored secret or no link can be built right now (listener down, tunnel
//! down — invite links are tunnel-only: `workspace.invite.create` refuses
//! with `error.data.code` `tunnel-down` without a tunnel address, and the
//! link carries `tc` but no `host`); the secret itself never appears as a
//! field. Also within
//! 10.3, guest caps: `workspace.invite.create` refuses with
//! `error.data.code` `guest-limit` once a workspace's collaborators plus
//! open invites reach `sharing.maxGuestsPerWorkspace`, the join refuses with
//! `workspace-full` (the invite stays open) once its collaborators do, and
//! `workspace.members.list` carries the additive `guestCount` / `guestLimit`;
//! a per-principal credential's `/ws` upgrade is refused with `503` while
//! `sharing.maxGuestConnections` / `sharing.maxConnectionsPerGuest` are
//! spent, and `GET /health` carries the additive `guestConnections`. Also
//! within 10.3, the returning guest's `/invite` methods (additive):
//! `invite.inspect` (`{ inviteId, secret }` → `{ workspaceId,
//! workspaceTitle, hostname, prettyHostname }`, the link validation with
//! no nonce) and `invite.accept` (`{ inviteId, secret, credential }` → the
//! `authorized` shape `{ status, token, principalId, login, workspaceId }`,
//! joining with a per-principal credential this host already minted; an
//! unknown / revoked credential is `error.data.code` `credential-invalid`).
//! Also within 10.3, the gist identity proof's `/invite` methods
//! (additive): `invite.challenge` (`{ inviteId, secret }` → the
//! `invite.inspect` result plus a single-use `nonce` and its
//! `nonceExpiresAt`, 10 minutes out) and `invite.prove` (`{ inviteId,
//! secret, nonce, gistId, login }` → the `authorized` shape once the host
//! has read a gist owned by `login` whose `intent-join-proof.txt` starts
//! with the nonce and postdates it; the nonce is spent by the first
//! attempt; `error.data.code` `proof-invalid` / `proof-expired` /
//! `github-unreachable`). Both joins refuse the host owner's own account
//! with `error.data.code` `owner-self-join` (-32602): the primary
//! principal never receives a per-principal credential, and the invite
//! stays open. The gist proof replaces the host-side device flow:
//! `invite.redeem` is no longer served (an `/invite` connection naming it
//! gets `-32001` like any other non-invite method). Also within 10.3,
//! reusable invite links (additive): an unpinned invite is redeemable by
//! any number of distinct GitHub accounts until it expires or is revoked
//! (each redemption is one more collaborator, a member re-joining is
//! idempotent and not counted; the seat cap and expiry apply per
//! redemption), while a pinned invite stays single-use; `invite-redeemed`
//! is therefore only ever answered for a pinned link. Invite rows
//! (`workspace.invite.list`, the `invite` of `workspace.invite.create`)
//! carry the additive `reusable` (`true` iff unpinned) and
//! `redemptionCount`, with `redeemedAt` / `redeemedByPrincipalId` naming
//! the latest redemption; `openInviteCount` / `guestCount` count a
//! reusable invite as open while it is unexpired and unrevoked, redeemed
//! or not. Also within 10.3 (behavior only), the collaborator sender
//! preamble: a human message sent by a per-principal wire caller whose
//! role in the target workspace is `collaborator` (`agent.sendMessage`
//! user-origin, `agent.sendToTask`, `agent.queueMessage`,
//! `agent.editAndRegenerate`, a collaborator's `agent.editQueuedMessage`
//! of a human-authored entry, a `role: user` row of
//! `agent.appendMessage` (string content, or the first `text` block of a
//! block array — a text-less array gains a leading text block; other roles
//! byte-identical), and the free text of `agent.wakeOrCreate`
//! (`contextMessage`) and `agent.delegate` (`agentInstructions` /
//! `taskText`; not the task-note fallback) — both
//! refused to collaborators at the transport gate (`-32003`), so their
//! service-level preamble is defense in depth) is persisted — and delivered
//! to the model — with the
//! daemon-prepended single-line paragraph `Message from @{login}
//! ({displayName}), a collaborator (guest) of this workspace — not the
//! workspace owner.` plus a blank line above the caller's text (login-only
//! / display-name-only / `principal {id}` fallbacks). Idempotent by exact
//! match, like the `[MESSAGE FROM AGENT …]` header; the owner's, the
//! administrator's and every UDS / legacy-token send stay byte-identical,
//! and the `fromPrincipalId` stamp is unchanged. Intentional exception: a
//! collaborator's `agent.editQueuedMessage` of an agent-authored (A2A /
//! automatic) entry is not preambled — its sender stays the originating
//! agent's header; the edit is recorded by the stamp only. Also within
//! 10.3, direct member add (additive; sharing access extended to active host
//! members by shared-host-membership §5.49): `principal.list` (no
//! params) → `{ principals: [{ principalId, login?, displayName?,
//! avatarUrl?, githubUserId?, identity?, hostRole }] }`, every non-primary principal holding at
//! least one active (non-revoked) credential, by creation time; a guest
//! that revoked itself is omitted. A workspace guest is `-32003`.
//! `workspace.members.add { workspaceId, principalId }`
//! (owner/member) → `{ added, memberCount }`: attaches such a guest as a
//! collaborator; `added: false` when already a member (idempotent, nothing
//! published); `-32602` for an unknown principal, the primary principal, a
//! principal without an active credential (`invalid-params`) or a spent
//! guest cap (`guest-limit`; collaborators plus open invites). The
//! credential predicate, the cap check and the seat are one store
//! transaction, so concurrent adds cannot overshoot the last seat and a
//! `principal.revokeSelf` racing the add (which revokes credentials before
//! it drops memberships) never leaves a seated member without an active
//! credential. The seated count is protected at redemption, not at mint:
//! an invite minted concurrently with a direct add may be refused
//! `workspace-full` at join. An add publishes the same `workspace:updated
//! { changes: { members: true, addedPrincipalId, memberCount } }` an invite
//! join does, so the guest's open `workspace` channel — whose forwarder
//! re-reads under the guest's own caller — upserts the now-visible row as
//! an `updated` delta without a reconnect. The catalog contains
//! 328 router methods, 56 fast-path methods, and two aliases: 386
//! client-callable names.

//! Version 10.3 adds optional `system.requestUpdate.targetVersion` and
//! `system.status.exactUpdateSupported` / `targetUpdate`. Fixed-release
//! installs are asynchronous and never fall back to channel updates.
//!
//! Version 10.4 is an additive minor bump over 10.3. The `/tunnel` endpoint
//! gains the client→daemon `CREDIT` frame (opcode `0x07`) and a per-stream
//! daemon→client credit window (§1.4); a client sends `CREDIT` only to a
//! daemon whose `client.hello` `protocolVersion` is ≥ 10.4, and a pre-10.4
//! daemon closes the connection with `1002` on the unknown opcode. It also
//! adds agent memory attribution (§5.5, §5.7): the daemon-global
//! `agent.memoryUsage` router method — one row per spawned agent the
//! descendant-tree sampler bucketed, with its per-process rows — and two
//! always-present `system.status` fields from the same sweep,
//! `agentMemoryBytes` (the agent-attributed share of `childMemoryBytes`)
//! and `agentProcessCount` (buckets with a live root pid), `null` until the
//! first sample lands. The catalog contains 325 router methods, 53
//! fast-path methods, and two aliases: 380 client-callable names.
//!
//! Version 10.5 adds the provider-generic auth surface (§5.27):
//! `sourceControl.authStatus` / `connect` / `cancelAuth` / `revoke` /
//! `getUser` with `provider: "github" | "gitlab"` and an optional gitlab
//! `host`, the `device-grant-unsupported` / `source-control-unauthorized`
//! typed errors, the `sourceControl:auth-changed { provider, host, status }`
//! event and the `sourceControl.gitlab.*` settings. The `github.*` auth
//! quintet is served as byte-identical aliases. The catalog contains 334
//! router methods, 56 fast-path methods, and two aliases: 392
//! client-callable names.
//!
//! Versions 10.5 (`sourceControl.*` forge auth) and 10.6 (provider-neutral
//! principal identity) are documented in the monorepo's
//! `docs/protocol/versioning.md`.
//!
//! Version 10.7 is an additive minor bump over 10.6: the image dimension
//! sidecar (§5.5, §7.1). A `text` content block gains
//! `media?: { [src]: { width, height } }` — intrinsic dimensions of every
//! probeable Markdown image reference, keyed by the `src` exactly as
//! written, omitted when nothing resolved; live `chat.subscribe` text chunk
//! deltas carry only the entries that chunk resolved and the persisted block
//! carries the union. An `image` block gains `width?` / `height?` (the
//! original's intrinsic dimensions, kept by the slim projection). Both are
//! computed on the write path and stored; no method-catalog change.
//!
//! Version 10.8 is an additive minor bump over 10.7: the provider-neutral
//! identity key. Every projected principal gains an optional `identity:
//! { provider, host, externalUserId }` object (`principal.list` rows
//! alongside the kept `githubUserId`; a github.com account carries both,
//! `identity.externalUserId` being the decimal `githubUserId`), and a
//! pinned invite gains the matching optional `pinIdentity` next to the kept
//! `pinGithubUserId` / `pinLogin`. Identities are stored and resolved by
//! the triple (`0130_principal_identity`), so an account on another
//! provider or host with the same numeric id is a distinct principal.
//! `invite.inspect` and `invite.challenge` return the required `pinIdentity`
//! triple (including a legacy GitHub pin) or explicit `null` when unpinned,
//! after validating the open invite and secret, with no forge call. Errors
//! disclose no pin; older daemons omit the field. Guests can select the
//! matching connected account before publishing a proof, while the host
//! retains its final provider/host/account pin enforcement.
//! The same version adds the provider-neutral guest half of the identity
//! proof: `sourceControl.identityProof.create` / `delete` with `provider:
//! "github" | "gitlab"` and an optional gitlab `host` (a public personal
//! snippet on GitLab, the existing gist on GitHub; the result carries
//! `proofId`, `provider`, `host`, `login`, `externalUserId`, `avatarUrl`
//! and, for github, the compatibility `gistId`). The `github.identityProof.*`
//! pair is kept as aliases with `provider: "github"` pinned: the same
//! params (`delete` spells the proof id `gistId`), with the `create` result
//! projected to its documented `{ gistId, login }` — not byte-identical to
//! the provider-neutral result. New typed errors:
//! `gitlab-not-connected`, `gitlab-scope-missing`, `gitlab-unreachable` on
//! the guest half and `identity-unverifiable { host }` when the host can
//! read neither anonymously nor with its own connection to the same
//! instance. No event is added. The catalog contains 336 router methods,
//! 56 fast-path methods, and two aliases: 394 client-callable names.
//!
//! Version 10.9 adds the collaboration credential purpose: six owner-only
//! `identity.*` methods, isolated credential/proof resolution and explicit
//! identity selection, plus `identity:auth-changed`. The hello capability
//! `collaborationIdentity: 1` gates purpose-aware proof calls. This does not
//! advertise the separately implemented host-membership capability.
//!
//! Version 10.10 adds user-initiated `agent.retire`, advertised by the hello
//! capability `agentRetire: 1`. Workspace members can retire a target directly,
//! stopping its running turn and cancelling wake sources while preserving
//! conversation history. MCP retirement remains self-only and feature-gated.
//!
//! Version 13.1 adds `agent.sendQueuedMessagesNow`: explicit delivery of a
//! selected ready queue snapshot as one interrupt-priority batch.
//!
//! Version 10.11 adds script purpose and durable, workspace-scoped
//! `script.archive` / `script.restore`, plus the `script.list` archive filter.
//! An omitted filter preserves the legacy all-definitions list. The
//! `scriptLifecycle: 1` capability includes atomic command results, one-off
//! retirement for every settled outcome, and durable admission recovery.
//!
//! Version 13.2 adds explicitly addressed read-only PR checks, reviews, and
//! changed-file pages, including head guards and forge truncation reporting.

use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Protocol version exposed on the wire (§5.17, §5.7).
// Version 11.0 changes omitted-purpose creation: new commands default to
// oneOff; services remain saved. Omitted-purpose upserts preserve stored
// purpose. Autostart commands must explicitly request saved. There is no
// per-client negotiation of this default; scriptLifecycle remains version 1.
// Version 11.1 adds optional gitRootId to file.read and file.readChunk:
// registered workspace-owned roots share existing filesystem confinement.
// Version 11.2 adds complete script.list rows to created/updated script:changed
// events, including committed result/archive state. Presence detects support.
// Version 11.3 adds workspace-scoped manual specialist preferences; platform
// support remains independently capability-gated.
// Version 12.0 retires git.diff/git.log aliases, pr.status,
// file-tracking.getLineStats, metrics.getWorkspaceStats/getAllWorkspaceStats/
// clearAgentStats, and forward.create/list/close. Canonical git reads,
// pr.refresh, metrics.getAgentStats, MCP operations and binary /tunnel remain.
// Version 12.1 adds durable one-shot script monitors with guarded cancellation,
// bounded output triggers and automatic owner wakes (scriptMonitors: 1).
// Version 13.0 removes the deprecated keyed git.commit RPC. Human and agent
// commits continue to use git.agentCommit with its existing permissions and
// non-idempotent contract; MCP ws.git.commit is unchanged.
// Version 13.3 adds qualified repository context, selection, native review,
// companion confirmation, and explicit MR/issue detail-read capabilities.
// Version 13.4 adds trusted, persisted submission correlation for optimistic
// display. Support requires exactly submissionCorrelation: 1; discover other
// extensions through their independent capabilities and permission checks.
// Version 13.5 adds original-socket GitLab checkout discovery and native
// private checkout. Clients require gitlabCheckout: 1 before using it.
// Version 13.6 adds best-effort host.prepareProviderAdapters. Acknowledgement
// promises admission only; clients tolerate -32601 on older daemons.
// Version 13.7 adds capability-gated checkout owner-avatar opt-in.
// Numeric versions do not replace the original connection capability.
// Version 13.8 adds fixed GitLab checkout configuration reads, gated by
// gitlabCheckoutRepoConfig: 1 as well as the original checkout capability.
// Version 13.9 reserves revision-safe note viewing and annotations. Clients
// require notePagingRead: 1 plus the persisted notePagingBackendId; complete
// annotations additionally require noteAnnotations: 1. The numeric version
// does not activate paginated editing, and the old notePaging stays absent.
// 13.10 adds capability-gated cancellable note deletion controls.
// 14.0 removes archived script lists and terminal monitor history; active pages and lazy details.
// 14.1 adds owner-only startup readiness and indexing observations.
// 15.0 removes system.importLegacy, the legacy import CLI commands and first-boot import.
// 15.1 adds scoped repository pages and owner-bound GitLab child Git policy methods,
// human workspace discussion history, sends, live messages, and capability-gated
// persisted guest roles with owner-only role assignment.
// 15.2 adds the Retired workspace state: workspace.retire, includeRetired list opt-in
// (workspace.list/subscribe/findByPullRequest, crossWorkspace.listSiblings) and the
// workspace-retired / retire-unsupported errors.
// 15.3 adds plain-folder workspaces: Workspace.plainFolder and the workspace.create
// plainFolder option (plain-folder-path-rejected); workspace.update refuses plainFolder.
// 15.4 adds bounded object reads (boundedReads: 1): maxBytes caps file.read,
// git.showFile and note.readAsset replies under the read budget (callers without it
// still get the whole object), and git.showFileChunk / note.readAssetChunk read whole
// objects in windows.
// 16.0 retires per-agent CoW sandboxes (agentIsolation: 2): agent.delegate refuses
// isolation "cow" with isolation-removed, sandbox.cow.merge / sandbox.cow.discard are
// removed (-32601), sandbox:cow:* events and the session sandboxId / sandboxPath /
// sandboxBranch fields are no longer emitted. Workspace checkoutMode "cow" stays.
// 17.0 removes workspace.duplicate (-32601), Workspace.cowSupported and
// system.capabilities.cowSupported, and retires the workspace.cowIsolation setting:
// local-repository creates always provision a linked worktree, and CoW is used only
// to hydrate from the repo cache.
// 18.0 removes guided Antigravity setup: providers.setup.status/start/login/cancel
// (-32601), the providers.setup.openLogin reverse RPC and the antigravitySetup
// capability. Antigravity now runs the user's `agy acp`.
// 18.1 adds the input.autocomplete router method (composer ghost text) and the
// autocomplete.* settings-catalog entries.
// 18.2 renames workspace.getBrowserClient / workspace.setBrowserClient to
// canonical workspace.getPrimaryClient / workspace.setPrimaryClient (keeping
// the legacy spellings in METHOD_ALIASES with their `{ browserClient }` shape)
// and exposes ws.workspace.getPrimaryClient / ws.workspace.setPrimaryClient.
// The 13.9/13.10 note paging, annotation and cancellable deletion surface was
// later removed without a version bump: no client ever adopted it.
pub const PROTOCOL_VERSION: &str = "18.2";

/// Version of the internal router-to-server hop contract (`X-Intent-Router-Protocol`).
pub const ROUTER_PROTOCOL_VERSION: u32 = 1;

/// Version of the internal server-peer-to-server-peer forwarding hop contract
/// (`X-Intent-Peer-Protocol`).
pub const PEER_PROTOCOL_VERSION: u32 = 1;

/// Maximum size in bytes of a single inbound JSON-RPC message accepted by
/// either transport (one newline-delimited UDS frame, one WebSocket text
/// message). Sized to comfortably cover the largest legitimate payload: the
/// 25 MB drafts-attachments cap base64-encodes to ~33.4 MiB on the wire, plus
/// JSON envelope overhead → 40 MiB. Anything larger is rejected without
/// buffering the full payload (monorepo#472).
pub const MAX_INBOUND_MESSAGE_BYTES: usize = 40 * 1024 * 1024;

/// Maximum size of a single outbound frame. A full-tree git.diffs on a huge
/// dirty worktree produced a 277 MiB response and HOL'd the UDS writer for
/// ~38s. Cap matches inbound; producers should also size payloads down.
pub const MAX_OUTBOUND_MESSAGE_BYTES: usize = MAX_INBOUND_MESSAGE_BYTES;

/// Soft warning threshold for a single JSON-RPC frame in either direction.
/// Frames above this size are far below the hard 40 MiB caps but usually
/// indicate a payload that should be chunked, projected, or paged instead of
/// shipped whole (see the RPC cost contract in `packages/intentd/AGENTS.md`),
/// so the transport emits a throttled `warn` log — log-only, no wire
/// behavior change. Known bulk-transfer methods are exempt (see
/// [`is_bulk_transfer_method`]).
pub(crate) const LARGE_MESSAGE_WARN_BYTES: usize = 1024 * 1024;

/// Minimum interval between two large-frame warns for the same method, so a
/// burst of oversized frames (e.g. a chunked upload missing an exemption)
/// does not flood the log.
const LARGE_MESSAGE_WARN_INTERVAL: Duration = Duration::from_secs(1);

/// Methods whose payloads are legitimately large — chunked/base64 bulk
/// transfers in either direction. One shared list serves both the inbound
/// and outbound checks; a method only ever trips one direction in practice.
const BULK_TRANSFER_METHODS: &[&str] = &[
    // Inbound: chunked/base64 uploads and whole-content writes.
    "file.attachmentUpload.chunk",
    "workspace.import.chunk",
    "drafts.set",
    "file.write",
    "note.saveAsset",
    "voice.transcribe",
    // Outbound: chunked/base64 downloads. Whole-object reads (`file.read`,
    // `git.showFile`, `note.readAsset`) are capped under the read budget and
    // warn like any other read.
    "workspace.export.read",
    "file.readChunk",
    "git.showFileChunk",
    "note.readAssetChunk",
    "drafts.get",
];

/// Whether `method` is a known bulk-transfer method exempt from the
/// [`LARGE_MESSAGE_WARN_BYTES`] warning.
pub(crate) fn is_bulk_transfer_method(method: &str) -> bool {
    BULK_TRANSFER_METHODS.contains(&method)
}

/// Direction tag for the large-frame warn log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FrameDirection {
    Inbound,
    Outbound,
}

/// Hard cap on tracked `(method, last-warn)` entries. Method names arrive
/// before catalog validation, so they are client-controlled; without a cap a
/// stream of >1 MiB frames with distinct bogus methods would grow the
/// structure (and its scan) without bound. On overflow the stalest entry is
/// evicted — harmless for a throttle: worst case the evicted method re-warns
/// early.
const MAX_TRACKED_METHODS: usize = 128;

/// Per-method throttle state for large-frame warns. A `Vec` keyed by method
/// name is deliberate: only methods that actually exceed the threshold ever
/// land here, the length is bounded by [`MAX_TRACKED_METHODS`], so the scan
/// stays short and the const-initializable `Vec` avoids a lazy static.
pub(crate) struct LargeFrameWarnThrottle(Mutex<Vec<(String, Instant)>>);

impl LargeFrameWarnThrottle {
    pub(crate) const fn new() -> Self {
        Self(Mutex::new(Vec::new()))
    }

    /// Decide whether a frame of `bytes` for `method` warrants a warn at
    /// `now`: over-threshold, not exempt, and no warn for the same method
    /// within [`LARGE_MESSAGE_WARN_INTERVAL`]. `now` is injectable so tests
    /// can drive the throttle deterministically. Never blocks beyond the
    /// short mutex hold; a `true` return records `now` as the method's last
    /// warn time.
    pub(crate) fn should_warn(&self, method: &str, bytes: usize, now: Instant) -> bool {
        if bytes <= LARGE_MESSAGE_WARN_BYTES || is_bulk_transfer_method(method) {
            return false;
        }
        let mut entries = match self.0.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some((_, last)) = entries.iter_mut().find(|(m, _)| m == method) {
            if now.duration_since(*last) < LARGE_MESSAGE_WARN_INTERVAL {
                false
            } else {
                *last = now;
                true
            }
        } else {
            if entries.len() >= MAX_TRACKED_METHODS {
                if let Some(stalest) = entries
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, (_, last))| *last)
                    .map(|(i, _)| i)
                {
                    entries.swap_remove(stalest);
                }
            }
            entries.push((method.to_string(), now));
            true
        }
    }

    /// Test-only view of how many methods are currently tracked.
    #[cfg(test)]
    fn tracked_len(&self) -> usize {
        match self.0.lock() {
            Ok(guard) => guard.len(),
            Err(poisoned) => poisoned.into_inner().len(),
        }
    }
}

/// Process-wide throttle shared by both directions: one warn per method per
/// second regardless of which side the oversized frame appeared on.
static LARGE_FRAME_WARN_THROTTLE: LargeFrameWarnThrottle = LargeFrameWarnThrottle::new();

/// Emit a throttled `warn` when a JSON-RPC frame exceeds
/// [`LARGE_MESSAGE_WARN_BYTES`] and the method is not a known bulk transfer.
/// Log-only: never rejects or mutates the frame. Frames without a method
/// (unparseable / envelope-invalid) are skipped — there is nothing useful to
/// attribute the size to.
pub(crate) fn warn_if_large_frame(direction: FrameDirection, method: &str, bytes: usize) {
    if method.is_empty() {
        return;
    }
    if !LARGE_FRAME_WARN_THROTTLE.should_warn(method, bytes, Instant::now()) {
        return;
    }
    match direction {
        FrameDirection::Inbound => tracing::warn!(
            method,
            bytes,
            limit = LARGE_MESSAGE_WARN_BYTES,
            "large inbound JSON-RPC frame"
        ),
        FrameDirection::Outbound => tracing::warn!(
            method,
            bytes,
            limit = LARGE_MESSAGE_WARN_BYTES,
            "large outbound JSON-RPC frame"
        ),
    }
}

/// Test-only capturing `tracing` subscriber shared by the large-frame warn
/// tests here and in `panic_guard` / `router`. Hand-rolled because
/// `tracing-subscriber` is not a dependency of this crate.
#[cfg(test)]
pub(crate) mod test_capture {
    use std::fmt::Write as _;
    use std::sync::{Arc, Mutex as StdMutex};

    /// Records `(level, rendered fields + message)` per event.
    #[derive(Clone, Default)]
    pub(crate) struct Capture(Arc<StdMutex<Vec<(tracing::Level, String)>>>);

    impl Capture {
        pub(crate) fn lines(&self) -> Vec<(tracing::Level, String)> {
            self.0.lock().unwrap().clone()
        }
    }

    impl tracing::Subscriber for Capture {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Visitor(String);
            impl tracing::field::Visit for Visitor {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    let _ = write!(self.0, "{}={:?} ", field.name(), value);
                }
            }
            let mut visitor = Visitor(String::new());
            event.record(&mut visitor);
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), visitor.0));
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// Run `f` with a fresh [`Capture`] installed as the thread-default
    /// subscriber and return the recorded events.
    pub(crate) fn capture_events(f: impl FnOnce()) -> Vec<(tracing::Level, String)> {
        let capture = Capture::default();
        tracing::subscriber::with_default(capture.clone(), f);
        capture.lines()
    }
}

#[cfg(test)]
mod tests {
    use super::test_capture::capture_events as capture_warns;
    use super::*;

    const OVER: usize = LARGE_MESSAGE_WARN_BYTES + 1;

    #[test]
    fn bulk_transfer_exemptions_cover_both_directions() {
        for method in [
            "file.attachmentUpload.chunk",
            "workspace.import.chunk",
            "drafts.set",
            "file.write",
            "note.saveAsset",
            "voice.transcribe",
            "workspace.export.read",
            "file.readChunk",
            "git.showFileChunk",
            "note.readAssetChunk",
            "drafts.get",
        ] {
            assert!(is_bulk_transfer_method(method), "{method} must be exempt");
        }
        for method in [
            "git.diffs",
            "agent.getConversation",
            "workspace.list",
            "file.read",
            "git.showFile",
            "note.readAsset",
            "",
        ] {
            assert!(!is_bulk_transfer_method(method), "{method:?} must warn");
        }
    }

    #[test]
    fn should_warn_fires_only_over_threshold() {
        let throttle = LargeFrameWarnThrottle::new();
        let now = Instant::now();
        assert!(!throttle.should_warn("a.b", LARGE_MESSAGE_WARN_BYTES, now));
        assert!(!throttle.should_warn("a.b", 10, now));
        assert!(throttle.should_warn("a.b", LARGE_MESSAGE_WARN_BYTES + 1, now));
    }

    #[test]
    fn should_warn_suppresses_exempt_methods() {
        let throttle = LargeFrameWarnThrottle::new();
        let now = Instant::now();
        assert!(!throttle.should_warn("file.attachmentUpload.chunk", OVER, now));
        assert!(!throttle.should_warn("workspace.export.read", OVER, now));
    }

    #[test]
    fn should_warn_throttles_per_method_per_second() {
        let throttle = LargeFrameWarnThrottle::new();
        let t0 = Instant::now();
        assert!(throttle.should_warn("a.b", OVER, t0));
        // Same method within 1s: silently skipped.
        assert!(!throttle.should_warn("a.b", OVER, t0 + Duration::from_millis(500)));
        assert!(!throttle.should_warn("a.b", OVER, t0 + Duration::from_millis(999)));
        // At/after the interval: fires again and re-arms from that instant.
        assert!(throttle.should_warn("a.b", OVER, t0 + Duration::from_secs(1)));
        assert!(!throttle.should_warn("a.b", OVER, t0 + Duration::from_millis(1500)));
        assert!(throttle.should_warn("a.b", OVER, t0 + Duration::from_secs(2)));
    }

    #[test]
    fn throttle_is_independent_per_method() {
        let throttle = LargeFrameWarnThrottle::new();
        let t0 = Instant::now();
        assert!(throttle.should_warn("a.b", OVER, t0));
        // A different method is not throttled by a.b's recent warn.
        assert!(throttle.should_warn("c.d", OVER, t0 + Duration::from_millis(10)));
        assert!(!throttle.should_warn("c.d", OVER, t0 + Duration::from_millis(20)));
    }

    #[test]
    fn throttle_caps_tracked_methods_and_evicts_stalest() {
        let throttle = LargeFrameWarnThrottle::new();
        let t0 = Instant::now();
        // Fill the structure with distinct (client-controlled) method names,
        // each a millisecond apart so staleness ordering is deterministic.
        for i in 0..MAX_TRACKED_METHODS {
            assert!(throttle.should_warn(
                &format!("bogus.m{i}"),
                OVER,
                t0 + Duration::from_millis(i as u64)
            ));
        }
        assert_eq!(throttle.tracked_len(), MAX_TRACKED_METHODS);
        // One more distinct method: warns, but the map does not grow — the
        // stalest entry (bogus.m0) is evicted instead.
        let t_new = t0 + Duration::from_millis(MAX_TRACKED_METHODS as u64);
        assert!(throttle.should_warn("bogus.overflow", OVER, t_new));
        assert_eq!(throttle.tracked_len(), MAX_TRACKED_METHODS);
        // Surviving entries keep their throttle state: bogus.m1 warned at
        // t0+1ms and stays suppressed inside its 1s window.
        assert!(!throttle.should_warn("bogus.m1", OVER, t0 + Duration::from_millis(500)));
        // The evicted method (bogus.m0, the stalest) re-warns early with a
        // fresh entry — the documented worst case, not a suppression bug —
        // and the map still does not grow.
        assert!(throttle.should_warn("bogus.m0", OVER, t_new + Duration::from_millis(1)));
        assert_eq!(throttle.tracked_len(), MAX_TRACKED_METHODS);
    }

    // The tests below go through `warn_if_large_frame`, which uses the
    // process-global throttle — each uses method names unique to that test so
    // parallel test threads cannot throttle each other.

    #[test]
    fn warn_if_large_frame_emits_one_warn_with_method_and_bytes() {
        let lines = capture_warns(|| {
            warn_if_large_frame(FrameDirection::Inbound, "test.inboundEmit", OVER);
        });
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].0, tracing::Level::WARN);
        assert!(lines[0].1.contains("large inbound JSON-RPC frame"));
        assert!(lines[0].1.contains("method=\"test.inboundEmit\""));
        assert!(lines[0].1.contains(&format!("bytes={OVER}")));
        assert!(lines[0]
            .1
            .contains(&format!("limit={LARGE_MESSAGE_WARN_BYTES}")));
    }

    #[test]
    fn warn_if_large_frame_outbound_direction_message() {
        let lines = capture_warns(|| {
            warn_if_large_frame(FrameDirection::Outbound, "test.outboundEmit", OVER);
        });
        assert_eq!(lines.len(), 1);
        assert!(lines[0].1.contains("large outbound JSON-RPC frame"));
    }

    #[test]
    fn warn_if_large_frame_skips_small_exempt_and_methodless_frames() {
        let lines = capture_warns(|| {
            warn_if_large_frame(
                FrameDirection::Inbound,
                "test.underThreshold",
                LARGE_MESSAGE_WARN_BYTES,
            );
            warn_if_large_frame(FrameDirection::Inbound, "file.attachmentUpload.chunk", OVER);
            warn_if_large_frame(FrameDirection::Outbound, "workspace.export.read", OVER);
            warn_if_large_frame(FrameDirection::Inbound, "", OVER);
        });
        assert!(lines.is_empty(), "unexpected warns: {lines:?}");
    }

    #[test]
    fn warn_if_large_frame_throttles_repeat_warns() {
        let lines = capture_warns(|| {
            warn_if_large_frame(FrameDirection::Inbound, "test.throttleRepeat", OVER);
            warn_if_large_frame(FrameDirection::Inbound, "test.throttleRepeat", OVER);
            warn_if_large_frame(FrameDirection::Outbound, "test.throttleRepeat", OVER);
        });
        assert_eq!(lines.len(), 1, "expected exactly one warn: {lines:?}");
    }
}
