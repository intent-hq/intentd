//! Event-type taxonomy (§10; ported from `~/src/intent/src/features/events/types.ts`
//! `WorkspaceEventType`).
//!
//! These are the canonical `Event::event_type` strings carried on the wire as
//! `type`. They must match the TS values **exactly** so serialized events stay
//! drop-in compatible with the live iOS WebSocket client. The richer event bus
//! (publish/subscribe) lands in later Milestone 2 tasks; this module only fixes
//! the string vocabulary plus a small membership helper for filter wiring.

// File events. The watcher picks the type via the TS `change-processor.ts`
// `getEventType` mapping: `create` → `file:created`, `delete` → `file:deleted`,
// and both `modify` and `rename` → `file:changed`. `data.action` always carries
// the raw `create|modify|delete|rename` verb. `file:renamed` is part of the
// taxonomy but stays reserved-but-unused (no emitter), matching the TS source.
// The shared prefix of the file family. Used by the event bus to apply hybrid
// persistence: only agent-attributed `file:*` events are persisted, the rest are
// broadcast-only.
pub const FILE_PREFIX: &str = "file:";
pub const FILE_CHANGED: &str = "file:changed";
pub const FILE_CREATED: &str = "file:created";
pub const FILE_DELETED: &str = "file:deleted";
pub(crate) const FILE_RENAMED: &str = "file:renamed";

// Agent lifecycle events.
pub const AGENT_STARTED: &str = "agent:started";
pub const AGENT_COMPLETED: &str = "agent:completed";
// Terminal turn failure. Payload: `{ agentId, error, turnId? }`, plus — when
// the failure classifies as a provider usage/quota rejection
// (`intent_acp::is_quota_exceeded`) — the additive pair `errorCode:
// "quota-exceeded"` and `providerId` (the provider whose allowance ran out,
// omitted when it cannot be resolved). Both are ABSENT on every other
// failure, never `false`/`null`: they exist so clients can offer "retry on
// another provider" without pattern-matching the rendered `error` prose.
pub const AGENT_FAILED: &str = "agent:failed";
pub const AGENT_TOOL_CALL: &str = "agent:tool:call";
pub const AGENT_MESSAGE: &str = "agent:message";
// Content-bearing companion to the id-only `agent:message` echo (§6.5):
// emitted alongside EVERY `agent:message`, carrying the persisted preview
// projections the write just computed — `{ agentId, messageId, role,
// appMessageId?, turnId?, lastMessageRole?, lastMessageId?,
// lastAgentResponse?, lastUserMessage?, lastToolUse? }` — so clients update
// agent-card previews with zero follow-up RPCs. `agent:message` stays the
// lean back-compat echo.
pub const AGENT_LAST_MESSAGE: &str = "agent:last-message";

// Agent interaction events (agent-to-agent communication).
pub const AGENT_CREATED: &str = "agent:created";
pub const AGENT_DELETED: &str = "agent:deleted";
// Delete grace window (PROTOCOL §5.5): an `agent.delete` with
// `undoDelayMs > 0` schedules an in-memory pending deletion instead of
// committing immediately. Self-sufficient payloads: `delete-scheduled`
// carries `{ agentId, workspaceId, deleteAt }` (the ISO commit deadline)
// and `delete-cancelled` carries `{ agentId, workspaceId }` so clients
// flip the pending state without a follow-up read.
pub const AGENT_DELETE_SCHEDULED: &str = "agent:delete-scheduled";
pub const AGENT_DELETE_CANCELLED: &str = "agent:delete-cancelled";
// Soft retire (PROTOCOL §5.5): `agent:retired` marks a session inert
// (`retired_at` set — `ws.agent.retire`); `agent:restored` clears it
// (`agent.restore`). Both carry `{ agentId, agentName }`, and the session
// row survives with its full conversation on both sides.
pub const AGENT_RETIRED: &str = "agent:retired";
pub const AGENT_RESTORED: &str = "agent:restored";
pub const AGENT_RENAMED: &str = "agent:renamed";
pub const AGENT_UPDATED: &str = "agent:updated";
pub const AGENT_IDLE: &str = "agent:idle";
pub const AGENT_STATUS_CHANGED: &str = "agent:status-changed";
pub(crate) const AGENT_MESSAGE_SENT: &str = "agent:message:sent";
pub(crate) const AGENT_MESSAGE_RECEIVED: &str = "agent:message:received";
pub(crate) const AGENT_SUBSCRIBED: &str = "agent:subscribed";
pub(crate) const AGENT_UNSUBSCRIBED: &str = "agent:unsubscribed";
pub(crate) const AGENT_WOKEN_BY_SUBSCRIPTION: &str = "agent:woken-by-subscription";
pub(crate) const AGENT_DELIVERY_CONFIRMED: &str = "agent:delivery-confirmed";
pub(crate) const AGENT_EVENT_DELIVERY_FAILED: &str = "agent:event-delivery-failed";
pub(crate) const AGENT_EVENT_DELIVERY_TIMEOUT: &str = "agent:event-delivery-timeout";
pub(crate) const AGENT_SUBSCRIPTIONS_RESTORED: &str = "agent:subscriptions-restored";
pub const AGENT_SUBSCRIPTIONS_CHANGED: &str = "agent:subscriptions-changed";
pub(crate) const AGENT_MESSAGE_DELIVERY_FAILED: &str = "agent:message:delivery-failed";

// Agent streaming events (for the WebSocket API). All share the
// `agent:stream:` prefix — the high-volume stream family the §10.2
// retention/compaction sweep is allowed to trim.
pub const AGENT_STREAM_PREFIX: &str = "agent:stream:";
pub const AGENT_STREAM_START: &str = "agent:stream:start";
// Per-agent activity signal (renamed from `agent:stream:chunk`): broadcast
// while a turn streams so clients can tick busy/stall state and update
// watched-agent preview rows without receiving the transcript firehose.
// Payload is `{ agentId, messageId }` plus the server-derived live preview
// (`lastAgentResponse` / `digest`, each omitted until derivable from the
// streamed-so-far text); leading-edge throttled per agent (first activity of
// a turn emits immediately, then at most one per second). Emitted from BOTH
// the assistant-text-chunk arm and the tool-call arm, sharing the one
// per-agent throttle window, so a tool-heavy stretch keeps ticking; the
// tool-call emit additionally carries `lastToolUse: { name, status }`
// describing the call just recorded (absent on text-chunk emits). Full
// transcript content flows on the internal chat channel
// (`CHAT_STREAM_DELTA`) instead.
pub const AGENT_STREAM_ACTIVITY: &str = "agent:stream:activity";
// Terminal stream frame. The transcript-bearing terminal paths — normal
// prompt-turn completion, harness-wake finalize, and the user-interrupt
// flush — also carry the final `lastAgentResponse` / `digest` preview values
// (same optional fields as the activity signal, derived from the turn's full
// text) so a client tracking the live preview lands on the turn's true final
// state; the last throttled activity may have missed the response tail. The
// pre-output terminal-failure emit has no transcript, so it carries neither.
pub const AGENT_STREAM_END: &str = "agent:stream:end";
// Pre-first-token turn-startup status hints (new in intentd; PROTOCOL §6.5 /
// §7). Emitted while an agent turn is starting so the chat spinner can show
// the current phase (`launch` / `init` / `session-create` / `session-load` /
// `prompt`) before the first `agent:stream:activity` arrives; cleared by the
// FE on the first activity / `agent:stream:end` / `agent:failed`.
// Self-sufficient payload `{ agentId, workspaceId, phase, message, level,
// timestamp }` so a thin client renders the hint directly without a
// follow-up fetch. Mirrors the TS reference `acp-provider.ts` `emitStatus()`
// call sites.
pub const AGENT_STREAM_STATUS: &str = "agent:stream:status";

// Internal chat-channel content delta (PROTOCOL §7.1). Carries the full
// incremental transcript payload (`content` + block identity) that the
// per-agent `chat.subscribe` forwarder accumulates into block deltas.
// Deliberately OUTSIDE the `agent:*` family so `agent:*` (and bare-`*`)
// `events.subscribe` filters never receive the high-volume content firehose —
// external subscribers get the throttled `AGENT_STREAM_ACTIVITY` signal
// instead. Transient / broadcast-only, like the activity event.
pub const CHAT_STREAM_DELTA: &str = "chat:stream:delta";

// Agent queue events (for the WebSocket API).
pub const AGENT_QUEUE_UPDATED: &str = "agent:queue:updated";
pub const AGENT_QUEUE_PROCESSING: &str = "agent:queue:processing";
pub(crate) const AGENT_QUEUE_PROCESSING_CANCELLED: &str = "agent:queue:processing-cancelled";
pub(crate) const AGENT_QUEUE_STALE_MESSAGE: &str = "agent:queue:stale-message";

// Agent process-registry lifecycle events (new in intentd; PROTOCOL §6.5). Emitted
// by the daemon-internal `ProcessRegistry` when a spawn queues for admission
// (all slots active, or the aggregate memory budget is exceeded — monorepo#2063),
// when a queued spawn resumes, and when the registry evicts the LRU idle process.
// Self-sufficient payloads carry `{ agentId, used, cap, reason }` — `reason` is
// `"slots"` or `"memory-budget"`, naming the admission constraint that drove the
// event — so a client can render the saturation state without polling. Mirrors
// the TS reference `agent-process-registry.ts` logging.
pub const AGENT_PROCESS_QUEUED: &str = "agent:process:queued";
pub const AGENT_PROCESS_RESUMED: &str = "agent:process:resumed";
pub const AGENT_PROCESS_EVICTED: &str = "agent:process:evicted";

// Agent user message events (cross-client sync).
pub(crate) const AGENT_USER_MESSAGE_SENT: &str = "agent:user-message:sent";

// Agent permission events (new in intentd; PROTOCOL §8). The TS reference
// surfaced `session/request_permission` over Electron IPC rather than a
// `WorkspaceEvent`; a wire backend instead pushes these to subscribed clients
// and awaits a response RPC. `agent:permission:request` carries the normalized
// `PermissionRequestData`; `agent:permission:resolved` carries the chosen
// outcome (`selected`/`cancelled`). Both are scoped to the agent (`sessionId ==
// agentId`) so a client can route the prompt to the right agent view.
pub const AGENT_PERMISSION_REQUEST: &str = "agent:permission:request";
pub const AGENT_PERMISSION_RESOLVED: &str = "agent:permission:resolved";

// Agent session-stats event (new in intentd; PROTOCOL §5.24 / §6.5). Pushed when
// a session's per-session credit/message/tool rollup changes. Self-sufficient
// payload `{ sessionId, agentId?, stats: SessionStats }` (§6.7) so an agent card
// re-renders without a follow-up `agent.getSessionStats`.
pub const AGENT_SESSION_STATS_CHANGED: &str = "agent:session-stats-changed";

// Agent attention request (new in intentd). Emitted by
// `ws.agent.requestDiscussion` / `ws.agent.reportBlocker` when an agent
// explicitly raises attention before ending its turn. Self-sufficient payload
// `{ workspaceId, agentId, agentName, kind, reason, parentAgentId? }` (`kind`:
// `"discussion" | "blocker"`) drives the FE sticky "Switch To" toast without
// a follow-up fetch. `parentAgentId` is present only when the caller is a
// delegated child — omitted entirely (never `null`) for parentless agents;
// `agent:failed` carries the same optional field (enriched centrally in
// `publish_agent_event`).
pub const AGENT_ATTENTION_REQUESTED: &str = "agent:attention-requested";

// Provider worker observations (PROTOCOL §5.5b). Transient (broadcast, never
// persisted — `event.query` has no rows) complete `WorkerSnapshot` replacement
// `{ workspaceId, agentId, provider, acpSessionId, connectionGeneration,
// support, continuity, asOf, truncated, workers }` emitted when the bounded
// projection of an agent's provider-reported background workers changes. It
// never opens a turn, triggers completion watches or changes agent status.
pub const AGENT_WORKERS_CHANGED: &str = "agent:workers-changed";

// Pull-request events (new in intentd; §7.6). The TS reference broadcasts PR
// refresh deltas over Electron IPC (`workspace:background-enrichment-complete`,
// renderer-only); a wire backend instead emits `pr:*` WorkspaceEvents so the
// iOS WS client updates linked-PR state without polling. Self-sufficient
// payloads carry the new derived values: `pr:linked` →
// `{ workspaceId, prNumber, prUrl, prStatus, activePullRequest }`, `pr:updated`
// → `{ workspaceId, prNumber, prStatus, activePullRequest }`, `pr:unlinked` →
// `{ workspaceId }`. All three are emitted **only on change** by the background
// / on-demand PR refresh.
pub const PR_LINKED: &str = "pr:linked";
pub const PR_UPDATED: &str = "pr:updated";
pub const PR_UNLINKED: &str = "pr:unlinked";

// Git events.
pub const GIT_COMMIT: &str = "git:commit";
pub const GIT_PUSH: &str = "git:push";
pub const GIT_PULL: &str = "git:pull";
pub const GIT_BRANCH: &str = "git:branch";
pub(crate) const GIT_MERGE: &str = "git:merge";

// Workspace-git-root events (multi git root tracking,
// intent-hq/monorepo#2053). Emitted when a secondary git root is registered
// for a workspace, when a registered root's row changes (re-registration
// attribution merge, PR-field refresh), and when a root is unregistered or
// auto-pruned. Self-sufficient payloads: `gitRoot:registered` /
// `gitRoot:updated` carry `{ workspaceId, gitRoot }` (the full wire
// `WorkspaceGitRoot` row); `gitRoot:unregistered` carries
// `{ workspaceId, gitRootId, path }`.
pub const GIT_ROOT_REGISTERED: &str = "gitRoot:registered";
pub const GIT_ROOT_UPDATED: &str = "gitRoot:updated";
pub const GIT_ROOT_UNREGISTERED: &str = "gitRoot:unregistered";

/// Workspace-wide discussion metadata lifecycle.
pub const DISCUSSION_CREATED: &str = "discussion:created";
/// Workspace-wide discussion metadata lifecycle.
pub const DISCUSSION_UPDATED: &str = "discussion:updated";
/// Workspace-wide discussion metadata lifecycle.
pub const DISCUSSION_DELETED: &str = "discussion:deleted";
/// Versioned activity of an explicitly addressed discussion invocation.
pub const DISCUSSION_ACTIVITY: &str = "discussion:activity";
/// A newly persisted discussion message.
pub const DISCUSSION_MESSAGE: &str = "discussion:message";
/// Transient committed reaction metadata; never a new message.
pub const DISCUSSION_REACTION: &str = "discussion:reaction";

// Note events.
pub const NOTE_CREATED: &str = "note:created";
pub const NOTE_UPDATED: &str = "note:updated";
pub const NOTE_DELETED: &str = "note:deleted";

// Line-attribution events (new in intentd; PROTOCOL §5.2.1). Emitted after the
// daemon recomputes per-line attributions for a note (post-mutation,
// debounced). The self-sufficient payload `{ workspaceId, noteId,
// attributions: { <lineNumber>: { timestamp, author? } } }` lets the FE
// gutter re-render without a follow-up `note.lineAttribution.load`.
pub const LINE_ATTRIBUTION_UPDATED: &str = "line-attribution:updated";

// Task events.
// Emitted once per note becoming a task, across every creation path
// (`@@@task` block conversion, `task.createPrerequisite`, and
// `task.markAsTask` on a note that was not previously a task). The
// self-sufficient payload `{ noteId, noteTitle, status, createdAt, agentId? }`
// parallels `task:status-changed` so a feed renders the new task without a
// follow-up read.
pub const TASK_CREATED: &str = "task:created";
pub const TASK_UPDATED: &str = "task:updated";
pub const TASK_STATUS_CHANGED: &str = "task:status-changed";
pub const TASK_READY_TASKS_CHANGED: &str = "task:ready-tasks-changed";
// Task↔agent linkage events (new in intentd; PROTOCOL §5.4 / §6.5). Migrate
// the renderer-only `taskAgentAssociations` slice into daemon-emitted events.
// Self-sufficient payloads carry the full row so subscribers rebuild the
// `byNoteId → byTaskKey → link` map without a follow-up `listAgentLinks`.
// `task:agent-linked` → `{ workspaceId, noteId, taskKey, link: TaskAgentLink }`;
// `task:agent-unlinked` → `{ workspaceId, noteId, taskKey }`.
pub const TASK_AGENT_LINKED: &str = "task:agent-linked";
pub const TASK_AGENT_UNLINKED: &str = "task:agent-unlinked";

// Terminal events.
pub(crate) const TERMINAL_COMMAND: &str = "terminal:command";
// Interactive PTY streaming family (new in intentd; PROTOCOL §5.13/§6.5). The
// daemon fans live PTY output to subscribers as `terminal:data` (base64 `chunk`)
// and signals process exit with `terminal:exit`; `terminal:title`/`terminal:cwd`
// carry detected title / working-directory changes, and `terminal:process`
// carries foreground program changes (`{ terminalId, foregroundProcess,
// lastProcess }`). All payloads are self-sufficient and carry the `terminalId`.
pub const TERMINAL_DATA: &str = "terminal:data";
pub const TERMINAL_EXIT: &str = "terminal:exit";
pub const TERMINAL_PROCESS: &str = "terminal:process";
pub(crate) const TERMINAL_TITLE: &str = "terminal:title";
pub(crate) const TERMINAL_CWD: &str = "terminal:cwd";

// Script streaming family (new in intentd; PROTOCOL §5.8/§6.5). Scripts run on
// the unified PTY host (§12); the daemon fans live script output to subscribers
// as `script:output` (base64 `chunk`), publishes runtime/state transitions
// (start, exit, auto-restart, URL detection) as `script:state`, and definition
// mutations as `script:changed`. All payloads carry the `scriptId`.
pub const SCRIPT_OUTPUT: &str = "script:output";
pub const SCRIPT_MONITOR_REGISTERED: &str = "scriptMonitor:registered";
pub const SCRIPT_MONITOR_COMPLETED: &str = "scriptMonitor:completed";
pub const SCRIPT_MONITOR_EXPIRED: &str = "scriptMonitor:expired";
pub const SCRIPT_MONITOR_TRIGGERED: &str = "scriptMonitor:triggered";
pub const SCRIPT_MONITOR_CANCELLED: &str = "scriptMonitor:cancelled";
pub const SCRIPT_STATE: &str = "script:state";
pub const SCRIPT_CHANGED: &str = "script:changed";

// Background-hook lifecycle events (new in intentd). Emitted by the hook
// scheduler on lifecycle transitions: `hook:scheduled` (schedule accepted),
// `hook:run-started` / `hook:run-completed` (one run of the script),
// `hook:dispatched` (script signalled dispatch; owner woken, hook terminated),
// `hook:evicted` (throw/timeout; owner woken with the reason),
// `hook:cancelled` (owner- or FE-initiated cancel), and `hook:expired` (TTL
// elapsed; owner woken so it can reschedule).
pub const HOOK_SCHEDULED: &str = "hook:scheduled";
pub const HOOK_RUN_STARTED: &str = "hook:run-started";
pub const HOOK_RUN_COMPLETED: &str = "hook:run-completed";
pub const HOOK_DISPATCHED: &str = "hook:dispatched";
pub const HOOK_EVICTED: &str = "hook:evicted";
pub const HOOK_CANCELLED: &str = "hook:cancelled";
pub const HOOK_EXPIRED: &str = "hook:expired";

// PR-monitor lifecycle events (`ws.pr.monitor`). Emitted by the centralized
// monitor loop: `prMonitor:registered` (a monitor armed or re-armed),
// `prMonitor:changed` (a poll detected changes; they accumulate for the
// debounce window), `prMonitor:emitted` (the consolidated wake was
// delivered), `prMonitor:completed` (the PR merged/closed; monitoring
// stopped), and `prMonitor:cancelled` (agent- or FE-initiated cancel).
pub const PR_MONITOR_REGISTERED: &str = "prMonitor:registered";
pub const PR_MONITOR_CHANGED: &str = "prMonitor:changed";
pub const PR_MONITOR_EMITTED: &str = "prMonitor:emitted";
/// UI-only: a poll changed only the informational merge-queue entry of the
/// monitor's `lastSnapshot` (pending set unchanged), so UI clients re-read
/// `prMonitor.list`. Never a wake; off-limits to agent-owned subscriptions.
pub const PR_MONITOR_REFRESHED: &str = "prMonitor:refreshed";
pub const PR_MONITOR_COMPLETED: &str = "prMonitor:completed";
pub const PR_MONITOR_CANCELLED: &str = "prMonitor:cancelled";

// Test events.
pub(crate) const TEST_STARTED: &str = "test:started";
pub(crate) const TEST_COMPLETED: &str = "test:completed";

// Build events.
pub(crate) const BUILD_STARTED: &str = "build:started";
pub(crate) const BUILD_COMPLETED: &str = "build:completed";

// Workspace events.
pub const WORKSPACE_CREATED: &str = "workspace:created";
pub const WORKSPACE_UPDATED: &str = "workspace:updated";
pub const WORKSPACE_DELETED: &str = "workspace:deleted";
// Delete grace window (PROTOCOL §5.1): a `workspace.delete` with
// `undoDelayMs > 0` schedules an in-memory pending deletion instead of
// committing immediately. Self-sufficient payloads: `delete-scheduled`
// carries `{ workspaceId, deleteAt }` (the ISO commit deadline) and
// `delete-cancelled` carries `{ workspaceId }` so clients flip the pending
// state without a follow-up read.
pub const WORKSPACE_DELETE_SCHEDULED: &str = "workspace:delete-scheduled";
pub const WORKSPACE_DELETE_CANCELLED: &str = "workspace:delete-cancelled";
pub const WORKSPACE_OPENED: &str = "workspace:opened";
pub const WORKSPACE_CLOSED: &str = "workspace:closed";
// Setup-script lifecycle of the `workspace.create` setup stage (PROTOCOL
// §6.5). `workspace:setup:started` `{ workspaceId }` fires when an effective
// setup script was resolved and a spawn will be attempted;
// `workspace:setup:completed` `{ workspaceId, ranScript, exitCode? }` fires
// exactly once per logical create on every terminal path (no script, spawn
// failure, script exit) — including create paths that never reach the setup
// stage (`skipWorktree`, no worktree). Idempotent replays publish nothing (same as `workspace:created`).
pub const WORKSPACE_SETUP_STARTED: &str = "workspace:setup:started";
pub const WORKSPACE_SETUP_COMPLETED: &str = "workspace:setup:completed";
pub(crate) const WORKSPACE_ACTIVITY: &str = "workspace:activity";
// Workspace status-change family (new in intentd; PROTOCOL §6.5). Self-sufficient
// payloads carry the new derived value so the FE flips the green/blue dot with no
// follow-up fetch: `workspace:activity-changed` → `{ workspaceId, activity }`,
// `workspace:attention-changed` → `{ workspaceId, attention }`. `activity-changed`
// is reserved-but-unused until the M6 status model lands an `activity` transition;
// `attention-changed` is emitted by `workspace.dismissAttention`/`markSeen` (§9.9).
pub const WORKSPACE_ACTIVITY_CHANGED: &str = "workspace:activity-changed";
pub const WORKSPACE_ATTENTION_CHANGED: &str = "workspace:attention-changed";
// Derived `Workspace.displayStatus` rollup transition (PROTOCOL §6.5):
// recomputed-and-compared after the task/PR mutations that can move the
// derivation; the self-sufficient payload `{ workspaceId, displayStatus }`
// updates the workspace card badge with no follow-up fetch.
pub const WORKSPACE_DISPLAY_STATUS_CHANGED: &str = "workspace:displayStatus-changed";
// Orthogonal `Workspace.waiting` flag transition (PROTOCOL §5.1 / §6.5):
// recomputed
// and compared after the hook / PR-monitor / completion-watch lifecycle
// transitions that can move the derivation; the self-sufficient payload
// `{ workspaceId, waiting }` (§6.7) flips the workspace wait indicator with
// no follow-up fetch.
pub const WORKSPACE_WAITING_CHANGED: &str = "workspace:waiting-changed";
// Orthogonal `Workspace.scriptsRunning` flag transition (PROTOCOL §5.1 /
// §6.5): a command-mode script run entered or left flight. Self-sufficient
// payload `{ workspaceId, scriptsRunning }` (§6.7).
pub const WORKSPACE_SCRIPTS_RUNNING_CHANGED: &str = "workspace:scriptsRunning-changed";
// Orthogonal `Workspace.backgroundTasksRunning` flag transition (PROTOCOL
// §5.1 / §6.5): an agent of the workspace reported its first, or the
// workspace lost its last, still-running §5.5b provider background task.
// Self-sufficient payload `{ workspaceId, backgroundTasksRunning }` (§6.7).
pub const WORKSPACE_BACKGROUND_TASKS_RUNNING_CHANGED: &str =
    "workspace:backgroundTasksRunning-changed";
/// Changed-only authoritative workspace task counts.
pub const WORKSPACE_TASK_STATS_CHANGED: &str = "workspace:task-stats-changed";
// Token/credit usage recomputed by the daemon-internal scan job (§5.23 / §19.1).
// The self-sufficient payload `{ workspaceId, tokenUsage: TokenUsage }` carries
// the new snapshot so the FE re-renders without a follow-up `getTokenUsage`.
pub const WORKSPACE_TOKEN_USAGE_CHANGED: &str = "workspace:tokenUsage-changed";
// Chat context items changed for a workspace (new in intentd; PROTOCOL §5.1 /
// §6.5). Emitted by `workspace.updateContext`; the self-sufficient payload
// `{ workspaceId, items: ContextItem[] }` carries the new authoritative list
// so subscribers refresh without a follow-up `workspace.getContext`.
pub const WORKSPACE_CONTEXT_CHANGED: &str = "workspace:context-changed";
// Workspace transfer/export lifecycle (PROTOCOL §5.1 / §6.5), emitted by the
// source-side `workspace.export.*` build task. Self-sufficient payloads:
// `progress` carries `{ workspaceId, exportId, stage, bytesWritten? }`,
// `ready` carries `{ workspaceId, exportId, manifest, archiveSizeBytes,
// archiveSha256, maxChunkBytes, totalChunks }` (everything the FE hands to
// `workspace.import.begin` on the target), and `failed` carries
// `{ workspaceId, exportId, reason }`.
pub const WORKSPACE_TRANSFER_PROGRESS: &str = "workspace:transfer:progress";
pub const WORKSPACE_TRANSFER_READY: &str = "workspace:transfer:ready";
pub const WORKSPACE_TRANSFER_FAILED: &str = "workspace:transfer:failed";

// Spec / goal events.
pub(crate) const SPEC_UPDATED: &str = "spec:updated";
pub(crate) const GOAL_UPDATED: &str = "goal:updated";

// Comment events.
pub const COMMENT_ADDED: &str = "comment:added";
/// A durable deletion; retain the thread identity after the row is gone.
pub const COMMENT_DELETED: &str = "comment:deleted";
// Emitted by `comment.resolveThread` when a thread is (un)resolved. The
// self-sufficient payload `{ noteId, threadId, resolved }` lets a client flip
// the thread's resolved state without a follow-up read.
pub const COMMENT_RESOLVED: &str = "comment:resolved";

// Presence events (multiplayer w5). Both are **transient** (broadcast, never
// persisted — `event.query` has no presence rows) and workspace-scoped, so
// the collaborator gate narrows them by membership like any other row.
// `presence:changed` → `{ workspaceId, members: [{ principalId, login?,
// displayName?, avatarUrl?, focus: [{ workspaceId, agentId?, noteId? }],
// typing: [{ source, agentId, since, pulse }] }] }` — the workspace's
// currently-online members (a row's presence IS its online state; there is
// no `online` flag) with their focus items *in this workspace* and one
// typing entry per typing connection, keyed by the connection's opaque
// daemon-minted `source` (`since` = episode start, `pulse` = per-source
// activity counter); emitted on every connect / disconnect /
// `presence.update` that changes the aggregate. `note:presence` → `{ workspaceId, noteId,
// principalId, login?, displayName?, avatarUrl?, kind: "joined" | "updated"
// | "left", cursor?: { rev, anchor, head } }` — a per-note viewer delta
// (the `note.presence` channel filters by `data.noteId`); the daemon stamps
// `principalId` and coalesces `updated` to ≤10/s per (principal, note).
pub const PRESENCE_CHANGED: &str = "presence:changed";
pub const NOTE_PRESENCE: &str = "note:presence";

// Code-changes-review events (new in intentd; PROTOCOL §5.18–§5.20, §6.5). The
// BE records attribution internally (there is no `file-tracking.trackChange`
// RPC), so these self-sufficient payloads let the FE re-render without polling:
// `changes:tracked` → `{ workspaceId, changes: TrackedChange[] }`,
// `changes:git-status` → `{ workspaceId, status: WorkspaceGitStatus }`,
// `changes:metrics-changed` → `{ workspaceId, agentId?, metrics: Metrics }`.
pub(crate) const CHANGES_TRACKED: &str = "changes:tracked";
pub const CHANGES_GIT_STATUS: &str = "changes:git-status";
pub const CHANGES_METRICS_CHANGED: &str = "changes:metrics-changed";
// `changes:agent-locks` → `{ workspaceId, autoCommitEnabled, lockedAgentIds,
// lockedFilePaths }` — the daemon-computed agent-lock snapshot (§5.19, §6.5):
// which agents' files must not be manually staged/reverted because the agent
// is actively working with auto-commit enabled. Emitted on change only.
pub const CHANGES_AGENT_LOCKS: &str = "changes:agent-locks";

// Search streaming events (new in intentd; §5.15 / §6.5). Large or long-running
// `search.*` requests return `{ requestId }` promptly, then the daemon pushes
// incremental `search:result` batches (`data: { requestId, matches }`) followed
// by a terminal `search:done` (`data: { requestId, total, truncated }`), all
// correlated by `requestId`.
pub const SEARCH_RESULT: &str = "search:result";
pub const SEARCH_DONE: &str = "search:done";

// Drafts events (new in intentd; PROTOCOL §5.16/§6.5). Emitted after
// `drafts.set` / `drafts.clear`; the self-sufficient payload
// `{ workspaceId, agentId, clientId, hasDraft }` deliberately OMITS the draft
// text (no leakage) — it only signals that a client's draft exists or was
// cleared so other connections can sync/refetch.
pub const DRAFT_CHANGED: &str = "draft:changed";

// Streaming `git.clone` events (new in intentd; PROTOCOL §5.6 / §6.5). The
// `git.clone` method returns `{ requestId }` promptly, then the daemon streams
// `git:clone:progress` frames (`data: { requestId, phase, percent, message,
// transfer? }`; `transfer` carries git's download counters on `receiving`)
// as parsed from `git clone --progress` stderr, followed by a terminal
// `git:clone:done` (`data: { requestId, ok, error? }`), all correlated by
// `requestId`. Payloads never carry the source URL / credentials.
pub const GIT_CLONE_PROGRESS: &str = "git:clone:progress";
pub const GIT_CLONE_DONE: &str = "git:clone:done";

// Streaming `host.execStream` events (new in intentd; PROTOCOL §5.14 / §6.5).
// The `host.execStream` method returns `{ requestId }` promptly, then the daemon
// streams `host:exec:stdout` / `host:exec:stderr` frames (`data: { requestId,
// chunk }` — `chunk` is base64-encoded so binary output crosses the wire
// intact) as the child produces output, followed by a terminal `host:exec:exit`
// (`data: { requestId, exitCode?, timedOut?, cancelled?, ok }`), all correlated
// by `requestId`. Payloads never carry the command's env or argv (secret-safe;
// mirrors the one-shot `host.exec` guarantees).
pub const HOST_EXEC_STDOUT: &str = "host:exec:stdout";
pub const HOST_EXEC_STDERR: &str = "host:exec:stderr";
pub const HOST_EXEC_EXIT: &str = "host:exec:exit";

// MCP events.
pub(crate) const MCP_NOTIFICATION: &str = "mcp:notification";

// External MCP-server lifecycle (new in intentd; PROTOCOL §5.22/§6.5, §18.3).
// Emitted on every health/lifecycle transition (started/stopped/error/
// restarting) of a **user-configured external** MCP server. The self-sufficient
// payload `{ serverId, status: McpServerStatus }` carries the new runtime state
// so a client re-renders without polling. Distinct from the agent→BE callback
// (`mcp:notification`, §6.8).
pub const MCP_SERVERS_STATUS_CHANGED: &str = "mcp.servers:status-changed";

// MCP Events extension subscriptions (PROTOCOL §5.22.3/§6.5). Emitted on
// subscribe, cancel, expiry, or server-initiated termination of an external
// MCP event subscription.
pub const MCP_EVENTS_SUBSCRIPTION_CHANGED: &str = "mcp.events:subscription-changed";

// MCP 2026-07-28 MRTR interactive elicitation (PROTOCOL §5.22.4/§6.5).
// Transient, workspace-scoped, owner-only; `resolved` never carries submitted
// form values.
pub const MCP_ELICITATION_REQUESTED: &str = "mcp.elicitation:requested";
pub const MCP_ELICITATION_RESOLVED: &str = "mcp.elicitation:resolved";

// Settings events (new in intentd; PROTOCOL §5.12/§6.5, §9.8). Emitted after a
// successful `settings.update`/`settings.reset`; the self-sufficient payload
// `{ changes: [{ path, value }] }` carries the applied pairs with **sensitive**
// values redacted (presence/placeholder only) so every connected client stays
// in sync without leaking secrets.
pub const SETTINGS_CHANGED: &str = "settings:changed";

// Storage monitoring and cleanup events (PROTOCOL §5.61/§6.5). Global (empty
// workspace id) and administrator-only.
pub const STORAGE_UPDATED: &str = "storage:updated";
pub const STORAGE_CLEANUP_COMPLETED: &str = "storage:cleanup-completed";

// Guided provider auth flow events (PROTOCOL §5.62/§6.5). Emitted on each
// phase transition or auth-URL/code-prompt update of a daemon-owned provider
// CLI sign-in flow; global (empty workspace id) and administrator-only. Never
// carries secret tokens or OAuth callback codes.
pub const PROVIDERS_AUTH_FLOW_CHANGED: &str = "providers:auth-flow-changed";

// Provider profile events (PROTOCOL §5.54/§6.5). Emitted once per committed
// `providers.profiles.*` mutation (exactly one profile each); global like
// `settings:changed` (empty workspace id) and administrator-only. The payload
// `{ revision, change, profileId, profile?, envChanged? }` never carries
// environment keys or values.
pub const PROVIDERS_PROFILES_CHANGED: &str = "providers:profiles-changed";

// GitHub auth events (new in intentd; PROTOCOL §5.27). Emitted by the
// daemon-owned device-flow poller on terminal transitions (authorized /
// expired / denied / error) and by `github.revoke`. Global like
// `settings:changed` (empty workspace id). The self-sufficient payload
// `{ status }` carries only the transition — never a token, user code, or
// device code — so subscribers refresh via `github.authStatus`.
pub const GITHUB_AUTH_CHANGED: &str = "github:auth-changed";

// Provider-generic forge auth events (new in intentd v10.5; PROTOCOL §5.27
// "Provider-generic auth — `sourceControl.*`"). Emitted on every terminal
// transition of any provider's auth surface: device-grant outcomes, a
// successful PAT connect (`authorized`), and `sourceControl.revoke`
// (`revoked`). Payload `{ provider, host, status }` — global like
// `settings:changed`; never a token, device code or PAT. GitHub transitions
// emit this event AND the unchanged `github:auth-changed`.
pub const SOURCE_CONTROL_AUTH_CHANGED: &str = "sourceControl:auth-changed";

/// Owner-only authentication transition for an isolated collaboration credential.
/// Payload `{ provider, host, purpose: "collaboration", status, flowId? }`.
pub const IDENTITY_AUTH_CHANGED: &str = "identity:auth-changed";

// Primary-identity re-key (protocol 10.8). Emitted when the primary
// principal's identity triple is replaced by `identity.select` or `identity.provider`
// change — never on the implicit refresh (the identity lock blocks those).
// Payload `{ principalId, identity: { provider, host, externalUserId },
// login? }`; owner-only, like `sourceControl:auth-changed`.
// Daemon-to-daemon remote agents, backend side: an exposed machine was
// added, removed, changed state or reported new capabilities. Payload
// `{ machine: RemoteMachine }` or `{ machineId, removed: true }`; global and
// owner-only, never the executor token.
pub const REMOTE_MACHINE_CHANGED: &str = "remoteMachine:changed";
// Cloud machines (E2B), backend side: the provider was configured or
// removed, or a cloud machine row or its sandbox changed. Payload
// `{ provider }`, `{ providerId, removed: true }`, `{ machine }` or
// `{ machineId, removed: true }`; global, never the E2B key or a token.
pub const CLOUD_MACHINE_CHANGED: &str = "cloudMachine:changed";
// Owner-only capture of executor-link traffic: a batch of new records, or
// (with `records: []`) capture starting or stopping. Payload `{ records:
// LinkTrafficRecord[], capture: LinkTrafficCapture }`; global, owner-only and
// never persisted. Records are redacted before they are kept.
pub const REMOTE_LINK_TRAFFIC_RECORDS: &str = "remoteLinkTraffic:records";
// Owner-only saved hosts registry changed (desktop sync or incoming transfer).
// Payload `{ action: "updated" | "imported" | "removed", count, hosts }`;
// global, owner-only, never carries bearer tokens.
pub const SAVED_HOSTS_CHANGED: &str = "savedHosts:changed";

pub const HOST_MEMBERS_CHANGED: &str = "host:members-changed";
pub const HOST_INVITES_CHANGED: &str = "host:invites-changed";
pub const HOST_EXECUTION_CONTEXT_CHANGED: &str = "host:execution-context-changed";

pub const PRINCIPAL_IDENTITY_CHANGED: &str = "principal:identity-changed";

// App-UI events (new in intentd; daemon-owned UI-driving surface for the
// chief workspace). `app:ui-navigate` → `{ route, workspaceId, highlightId?,
// durationMs? }`, `app:ui-highlight` → `{ id, workspaceId, durationMs? }`,
// `app:workspace-open` → `{ workspaceId, openInNewWindow? }`. Ported from the
// reference's Electron-main IPC sends (IPC_CHANNELS.APP.UI_NAVIGATE / UI_HIGHLIGHT
// + APP_WORKSPACE_OPERATION_CHANNEL); the daemon emits events and the FE bridge
// subscribes.
pub const APP_UI_NAVIGATE: &str = "app:ui-navigate";
pub const APP_UI_HIGHLIGHT: &str = "app:ui-highlight";
pub const APP_WORKSPACE_OPEN: &str = "app:workspace-open";

// App library events (PROTOCOL §5.60, Labs). Daemon-global, persisted,
// administrator connections only; unrelated to the `app:ui-*` events above.
// `app:installed` → `{ appId, version, bundleHash, replaced }`,
// `app:removed` → `{ appId }`, `app:approval-changed` → `{ appId,
// bundleHash, status, level, features }`.
pub const APP_INSTALLED: &str = "app:installed";
pub const APP_REMOVED: &str = "app:removed";
pub const APP_APPROVAL_CHANGED: &str = "app:approval-changed";
// M3 (privileged capabilities): transient, never persisted as history
// rows; administrator connections only. `app:secret-requested` → `{ appId,
// requestId, name, reason }`, `app:secrets-changed` → `{ appId, names }`,
// `app:permission-request` → `AppPermissionRequest`,
// `app:permission-resolved` → `{ appId, requestId, outcome }`.
pub const APP_SECRET_REQUESTED: &str = "app:secret-requested";
pub const APP_SECRETS_CHANGED: &str = "app:secrets-changed";
pub const APP_PERMISSION_REQUEST: &str = "app:permission-request";
pub const APP_PERMISSION_RESOLVED: &str = "app:permission-resolved";

// Skills events (new in intentd; PROTOCOL §5.33/§6.5). Emitted when the
// discovered skill set changes for a workspace (file-watch on skill roots).
// Payload: `{ workspaceId }`.
pub const SKILLS_CHANGED: &str = "skills:changed";

// Specialists events (new in intentd; PROTOCOL §5.11/§6.5). Emitted when the
// resolved specialist set changes for a workspace (file-watch on the user
// `~/.intent/specialists/` and project `<workspace>/.intent/specialists/`
// tiers); user-tier changes fan out to one event per workspace. Payload:
// `{ workspaceId }`.
pub const SPECIALISTS_CHANGED: &str = "specialists:changed";

// Daemon-owned browser tab registry events (REV-2, intent-hq/intent#461).
// Workspace-scoped; the self-sufficient payload is `{ tab }` for
// `browser:tab-opened` / `browser:tab-closed` and `{ tab, changes }` for
// `browser:tab-updated`, where `changes` is the field-wise diff of the
// host-reported wire fields (url / requestedUrl / title / owner / visibility /
// emulatedSize). Emitted from the host-reporting RPCs (`browser.upsertTab`,
// `browser.removeTab`, `browser.syncTabs`); a report that changes nothing
// emits nothing. A `tabId` is bound to the workspace that created it: a
// report naming another `workspaceId` is rejected (-32602) rather than moving
// the row, since a move would strand the old workspace's subscribers with a
// ghost tab.
pub const BROWSER_TAB_OPENED: &str = "browser:tab-opened";
pub const BROWSER_TAB_UPDATED: &str = "browser:tab-updated";
pub const BROWSER_TAB_CLOSED: &str = "browser:tab-closed";

// Logical-client presence transitions (REV-2, §6; published by the
// transport's primary reverse registry). Global (empty `workspaceId`, like
// `settings:changed`): `client:connected` when a `clientId` gains its first
// live hello'd connection, `client:disconnected` when it loses its last.
// Payload keeps `{ clientId, name?, capabilities }` and adds the admitted
// principal projection. Updates carry the full row. Owner/member see the host
// roster; guests see only their own principal (live and durable reads).
pub const CLIENT_CONNECTED: &str = "client:connected";
pub const CLIENT_DISCONNECTED: &str = "client:disconnected";
pub const CLIENT_UPDATED: &str = "client:updated";
pub const CLIENT_EVENT_TYPES: &[&str] = &[CLIENT_CONNECTED, CLIENT_DISCONNECTED, CLIENT_UPDATED];

/// Device audiences are checked separately from workspace membership.
#[must_use]
pub fn is_client_event_type(event_type: &str) -> bool {
    matches!(
        event_type,
        CLIENT_CONNECTED | CLIENT_DISCONNECTED | CLIENT_UPDATED
    )
}

/// Every canonical event-type string in the taxonomy above. Useful for
/// validation and the filter/subscription wiring added in later M2 tasks.
pub const DESKTOP_PERMISSION_REQUESTED: &str = "desktop:permission-requested";
pub const DESKTOP_PERMISSION_RESOLVED: &str = "desktop:permission-resolved";
pub const DESKTOP_PERMISSION_CHANGED: &str = "desktop:permission-changed";
pub const DESKTOP_SESSION_CHANGED: &str = "desktop:session-changed";

pub const ALL_EVENT_TYPES: &[&str] = &[
    DESKTOP_PERMISSION_REQUESTED,
    DESKTOP_PERMISSION_RESOLVED,
    DESKTOP_PERMISSION_CHANGED,
    DESKTOP_SESSION_CHANGED,
    FILE_CHANGED,
    FILE_CREATED,
    FILE_DELETED,
    FILE_RENAMED,
    AGENT_STARTED,
    AGENT_COMPLETED,
    AGENT_FAILED,
    AGENT_TOOL_CALL,
    AGENT_MESSAGE,
    AGENT_LAST_MESSAGE,
    AGENT_CREATED,
    AGENT_DELETED,
    AGENT_DELETE_SCHEDULED,
    AGENT_DELETE_CANCELLED,
    AGENT_RETIRED,
    AGENT_RESTORED,
    AGENT_RENAMED,
    AGENT_UPDATED,
    AGENT_IDLE,
    AGENT_STATUS_CHANGED,
    AGENT_MESSAGE_SENT,
    AGENT_MESSAGE_RECEIVED,
    AGENT_SUBSCRIBED,
    AGENT_UNSUBSCRIBED,
    AGENT_WOKEN_BY_SUBSCRIPTION,
    AGENT_DELIVERY_CONFIRMED,
    AGENT_EVENT_DELIVERY_FAILED,
    AGENT_EVENT_DELIVERY_TIMEOUT,
    AGENT_SUBSCRIPTIONS_RESTORED,
    AGENT_SUBSCRIPTIONS_CHANGED,
    AGENT_MESSAGE_DELIVERY_FAILED,
    AGENT_STREAM_START,
    AGENT_STREAM_ACTIVITY,
    AGENT_STREAM_END,
    AGENT_STREAM_STATUS,
    CHAT_STREAM_DELTA,
    AGENT_QUEUE_UPDATED,
    AGENT_QUEUE_PROCESSING,
    AGENT_QUEUE_PROCESSING_CANCELLED,
    AGENT_QUEUE_STALE_MESSAGE,
    AGENT_PROCESS_QUEUED,
    AGENT_PROCESS_RESUMED,
    AGENT_PROCESS_EVICTED,
    AGENT_USER_MESSAGE_SENT,
    AGENT_PERMISSION_REQUEST,
    AGENT_PERMISSION_RESOLVED,
    AGENT_SESSION_STATS_CHANGED,
    AGENT_ATTENTION_REQUESTED,
    AGENT_WORKERS_CHANGED,
    PR_LINKED,
    PR_UPDATED,
    PR_UNLINKED,
    GIT_COMMIT,
    GIT_PUSH,
    GIT_PULL,
    GIT_BRANCH,
    GIT_MERGE,
    GIT_ROOT_REGISTERED,
    GIT_ROOT_UPDATED,
    GIT_ROOT_UNREGISTERED,
    DISCUSSION_MESSAGE,
    DISCUSSION_CREATED,
    DISCUSSION_UPDATED,
    DISCUSSION_DELETED,
    DISCUSSION_ACTIVITY,
    DISCUSSION_REACTION,
    NOTE_CREATED,
    NOTE_UPDATED,
    NOTE_DELETED,
    LINE_ATTRIBUTION_UPDATED,
    TASK_CREATED,
    TASK_UPDATED,
    TASK_STATUS_CHANGED,
    TASK_READY_TASKS_CHANGED,
    TASK_AGENT_LINKED,
    TASK_AGENT_UNLINKED,
    TERMINAL_COMMAND,
    TERMINAL_DATA,
    TERMINAL_EXIT,
    TERMINAL_PROCESS,
    TERMINAL_TITLE,
    TERMINAL_CWD,
    SCRIPT_OUTPUT,
    SCRIPT_STATE,
    SCRIPT_CHANGED,
    SCRIPT_MONITOR_REGISTERED,
    SCRIPT_MONITOR_COMPLETED,
    SCRIPT_MONITOR_EXPIRED,
    SCRIPT_MONITOR_TRIGGERED,
    SCRIPT_MONITOR_CANCELLED,
    HOOK_SCHEDULED,
    HOOK_RUN_STARTED,
    HOOK_RUN_COMPLETED,
    HOOK_DISPATCHED,
    HOOK_EVICTED,
    HOOK_CANCELLED,
    HOOK_EXPIRED,
    PR_MONITOR_REGISTERED,
    PR_MONITOR_CHANGED,
    PR_MONITOR_EMITTED,
    PR_MONITOR_REFRESHED,
    PR_MONITOR_COMPLETED,
    PR_MONITOR_CANCELLED,
    TEST_STARTED,
    TEST_COMPLETED,
    BUILD_STARTED,
    BUILD_COMPLETED,
    WORKSPACE_CREATED,
    WORKSPACE_UPDATED,
    WORKSPACE_DELETED,
    WORKSPACE_DELETE_SCHEDULED,
    WORKSPACE_DELETE_CANCELLED,
    WORKSPACE_OPENED,
    WORKSPACE_CLOSED,
    WORKSPACE_SETUP_STARTED,
    WORKSPACE_SETUP_COMPLETED,
    WORKSPACE_ACTIVITY,
    WORKSPACE_ACTIVITY_CHANGED,
    WORKSPACE_ATTENTION_CHANGED,
    WORKSPACE_DISPLAY_STATUS_CHANGED,
    WORKSPACE_WAITING_CHANGED,
    WORKSPACE_SCRIPTS_RUNNING_CHANGED,
    WORKSPACE_BACKGROUND_TASKS_RUNNING_CHANGED,
    WORKSPACE_TASK_STATS_CHANGED,
    WORKSPACE_TOKEN_USAGE_CHANGED,
    WORKSPACE_CONTEXT_CHANGED,
    WORKSPACE_TRANSFER_PROGRESS,
    WORKSPACE_TRANSFER_READY,
    WORKSPACE_TRANSFER_FAILED,
    SPEC_UPDATED,
    GOAL_UPDATED,
    COMMENT_ADDED,
    COMMENT_DELETED,
    COMMENT_RESOLVED,
    PRESENCE_CHANGED,
    NOTE_PRESENCE,
    CHANGES_TRACKED,
    CHANGES_GIT_STATUS,
    CHANGES_METRICS_CHANGED,
    CHANGES_AGENT_LOCKS,
    SEARCH_RESULT,
    SEARCH_DONE,
    DRAFT_CHANGED,
    GIT_CLONE_PROGRESS,
    GIT_CLONE_DONE,
    HOST_EXEC_STDOUT,
    HOST_EXEC_STDERR,
    HOST_EXEC_EXIT,
    MCP_NOTIFICATION,
    MCP_SERVERS_STATUS_CHANGED,
    MCP_EVENTS_SUBSCRIPTION_CHANGED,
    MCP_ELICITATION_REQUESTED,
    MCP_ELICITATION_RESOLVED,
    SETTINGS_CHANGED,
    STORAGE_UPDATED,
    STORAGE_CLEANUP_COMPLETED,
    PROVIDERS_AUTH_FLOW_CHANGED,
    PROVIDERS_PROFILES_CHANGED,
    GITHUB_AUTH_CHANGED,
    SOURCE_CONTROL_AUTH_CHANGED,
    IDENTITY_AUTH_CHANGED,
    PRINCIPAL_IDENTITY_CHANGED,
    HOST_MEMBERS_CHANGED,
    HOST_INVITES_CHANGED,
    HOST_EXECUTION_CONTEXT_CHANGED,
    REMOTE_MACHINE_CHANGED,
    CLOUD_MACHINE_CHANGED,
    REMOTE_LINK_TRAFFIC_RECORDS,
    SAVED_HOSTS_CHANGED,
    APP_UI_NAVIGATE,
    APP_UI_HIGHLIGHT,
    APP_WORKSPACE_OPEN,
    APP_INSTALLED,
    APP_REMOVED,
    APP_APPROVAL_CHANGED,
    APP_SECRET_REQUESTED,
    APP_SECRETS_CHANGED,
    APP_PERMISSION_REQUEST,
    APP_PERMISSION_RESOLVED,
    SKILLS_CHANGED,
    SPECIALISTS_CHANGED,
    BROWSER_TAB_OPENED,
    BROWSER_TAB_UPDATED,
    BROWSER_TAB_CLOSED,
    CLIENT_CONNECTED,
    CLIENT_DISCONNECTED,
    CLIENT_UPDATED,
];

/// How an [`EventDiscriminator`]'s `values` relate to the field at its `path`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscriminatorKind {
    /// The field is a string drawn from `values`.
    Value,
    /// The field is an object whose keys are drawn from `values`.
    Keys,
}

impl DiscriminatorKind {
    /// The golden's `kind` string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Value => "value",
            Self::Keys => "keys",
        }
    }
}

/// A payload value clients classify on inside one event type's `data`.
/// Mirrored into the checked-in golden `tests/goldens/event_types.json`
/// (`discriminators`), which downstream clients copy verbatim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventDiscriminator {
    /// The event type whose payload carries the discriminator.
    pub event_type: &'static str,
    /// Dotted path from the event envelope to the discriminating field.
    pub path: &'static str,
    pub kind: DiscriminatorKind,
    /// Sorted, deduplicated.
    pub values: &'static [&'static str],
    /// What a payload WITHOUT the field means, when the daemon emits that
    /// shape too; `None` when the field is always present.
    pub absent: Option<&'static str>,
}

/// Every payload discriminator the daemon emits. `task:ready-tasks-changed`
/// carries `triggeredBy.reason` only for non-status triggers (a status
/// change emits `triggeredBy: { noteId, previousStatus, newStatus }`
/// instead); `workspace:updated` carries the applied delta under `changes`,
/// whose keys are the camelCase `WorkspaceUpdate` fields plus the ad-hoc
/// keys of the archive / unarchive / auto-commit / browser-client /
/// MCP-toggle emitters.
pub const EVENT_DISCRIMINATORS: &[EventDiscriminator] = &[
    EventDiscriminator {
        event_type: TASK_READY_TASKS_CHANGED,
        path: "data.triggeredBy.reason",
        kind: DiscriminatorKind::Value,
        values: &["note-deleted", "note-moved", "relations-changed"],
        absent: Some("status change: triggeredBy is { noteId, previousStatus, newStatus }"),
    },
    EventDiscriminator {
        event_type: WORKSPACE_UPDATED,
        path: "data.changes",
        kind: DiscriminatorKind::Keys,
        values: &[
            "activePullRequest",
            "archived",
            "archivedAt",
            "attention",
            "autoArchiveDisabled",
            "autoCommitEnabled",
            "autoUnarchive",
            "baseCommitSha",
            "baseRef",
            "branch",
            "browserClientId",
            "defaultModel",
            "isRemote",
            "label",
            "lastActivity",
            "mcpServerToggled",
            "members",
            "path",
            "prNumber",
            "prStatus",
            "prUrl",
            "pullRequests",
            "removedPrincipalId",
            "repositoryName",
            "repositoryOwner",
            "repositoryPath",
            "retiredAt",
            "revived",
            "scope",
            "setupScript",
            "skipIsolation",
            "status",
            "statusImageAssetId",
            "statusMessage",
            "tags",
            "title",
            "workDone",
            "worktreePath",
        ],
        absent: None,
    },
];

/// True iff `event_type` is part of the canonical taxonomy.
#[must_use]
pub fn is_known_event_type(event_type: &str) -> bool {
    ALL_EVENT_TYPES.contains(&event_type)
}

/// Event types a **non-administrator** principal (workspace collaborator)
/// may receive — live over `events.subscribe` and the subscription channels,
/// and durably through `event.query` / `event.agentActivity` /
/// `event.workspaceSummary` / `search.events` (multiplayer w3, default-deny).
/// Every fan-out matches an event against this list at delivery time when
/// the subscribing connection is bound to a non-administrator caller, and
/// the durable readers narrow their SQL query to it, so a type outside the
/// list is never delivered whatever the subscription pattern asked for (an
/// all-disallowed subscription still gets its id and simply stays silent).
///
/// Each entry is `(canonical type, vetting note)`: what the payload reveals
/// and why a guest needs it. The golden test in `tests/events.rs` requires
/// every [`ALL_EVENT_TYPES`] entry to be classified exactly once — here or in
/// the refused remainder frozen there — so a new event type must be vetted
/// explicitly.
///
/// Owner-only by design (never listed): `terminal:*` (raw PTY bytes),
/// `host:exec:*` (host command output), `script:*` (host process output /
/// state), `hook:run-*` (hook code and carried state),
/// `agent:permission:*` (separately admitted for current workspace managers),
/// `workspace:transfer:*` and `git:clone:*` (host paths / transfer
/// progress), `gitRoot:*` (host paths), `test:*` / `build:*` (host process
/// results), `app:*` (steers a client's UI; owner clients only, like reverse
/// RPCs), `settings:changed`, `github:auth-changed`,
/// `sourceControl:auth-changed`, `identity:auth-changed`, `principal:identity-changed`, `mcp:*` /
/// `mcp.servers:*`, and the agent-to-agent delivery bookkeeping events.
pub const COLLABORATOR_EVENT_TYPES: &[(&str, &str)] = &[
    (AGENT_ATTENTION_REQUESTED, "Agent lifecycle: an agent asked for input; { agentId, kind, reason }. Needed to render attention badges."),
    (AGENT_COMPLETED, "Agent lifecycle: turn finished; agent/workspace ids only."),
    (AGENT_CREATED, "Agent lifecycle: new agent row of a workspace."),
    (AGENT_DELETE_CANCELLED, "Agent lifecycle: pending deletion cancelled; { agentId, workspaceId }."),
    (AGENT_DELETE_SCHEDULED, "Agent lifecycle: deletion scheduled; { agentId, workspaceId, deleteAt }."),
    (AGENT_DELETED, "Agent lifecycle: agent row removed."),
    (AGENT_FAILED, "Agent lifecycle: turn failed; { agentId, error, turnId? } — the provider error text an owner also sees in the transcript."),
    (AGENT_IDLE, "Agent lifecycle: agent went idle."),
    (AGENT_LAST_MESSAGE, "Agent stream: persisted preview projections of the latest message; conversation content the guest can read anyway."),
    (AGENT_MESSAGE, "Agent stream: id-only echo of a persisted conversation row."),
    (AGENT_PROCESS_EVICTED, "Agent lifecycle: process pool eviction of an agent; ids only."),
    (AGENT_PROCESS_QUEUED, "Agent lifecycle: process pool admission queued; ids only."),
    (AGENT_PROCESS_RESUMED, "Agent lifecycle: process pool resumed the agent; ids only."),
    (AGENT_QUEUE_PROCESSING, "Agent lifecycle: queued message being delivered; message ids."),
    (AGENT_QUEUE_PROCESSING_CANCELLED, "Agent lifecycle: queued delivery cancelled; message ids."),
    (AGENT_QUEUE_STALE_MESSAGE, "Agent lifecycle: stale queue entry notice; message ids."),
    (AGENT_QUEUE_UPDATED, "Agent lifecycle: pending message queue changed; the queue is workspace conversation content."),
    (AGENT_RENAMED, "Agent lifecycle: agent name changed."),
    (AGENT_RESTORED, "Agent lifecycle: retired agent restored; { agentId, agentName }."),
    (AGENT_RETIRED, "Agent lifecycle: agent retired; { agentId, agentName }."),
    (AGENT_SESSION_STATS_CHANGED, "Agent lifecycle: token/session counters of an agent."),
    (AGENT_STARTED, "Agent lifecycle: turn started; agent/workspace ids only."),
    (AGENT_STATUS_CHANGED, "Agent lifecycle: runtime status transition."),
    (AGENT_STREAM_ACTIVITY, "Agent stream: throttled busy signal with the live preview of the streamed text; conversation content."),
    (AGENT_STREAM_END, "Agent stream: terminal frame of a turn with the final preview; conversation content."),
    (AGENT_STREAM_START, "Agent stream: a turn started streaming; ids only."),
    (AGENT_STREAM_STATUS, "Agent stream: pre-first-token phase hint; { phase, message, level }."),
    (AGENT_SUBSCRIPTIONS_CHANGED, "Agent lifecycle: an agent's event/completion subscriptions changed; ids and event patterns only."),
    (AGENT_TOOL_CALL, "Agent stream: a recorded tool call; transcript content the guest reads through the conversation."),
    (AGENT_UPDATED, "Agent lifecycle: agent row fields changed."),
    (AGENT_USER_MESSAGE_SENT, "Agent stream: a human message reached an agent; conversation content."),
    (AGENT_WORKERS_CHANGED, "Agent lifecycle: provider-reported background worker snapshot (§5.5b); task labels (a shell label may be its command line, already visible in the transcript) and states, no output or output paths. Same projection agent.workers.list serves."),
    (BROWSER_TAB_CLOSED, "Browser tab registry (guestBrowserTabs: 1): a tab of a member workspace closed; { tab } with the URL, title and host client id browser.listTabs already shows the guest."),
    (BROWSER_TAB_OPENED, "Browser tab registry (guestBrowserTabs: 1): a tab of a member workspace opened; { tab }, the browser.listTabs row."),
    (BROWSER_TAB_UPDATED, "Browser tab registry (guestBrowserTabs: 1): a tab of a member workspace changed; { tab, changes }, the browser.listTabs row and its field-wise diff."),
    (CHANGES_AGENT_LOCKS, "Changes: which agent holds which file lock; workspace-relative paths."),
    (CHANGES_GIT_STATUS, "Changes: working-tree status counters of the workspace repo."),
    (CHANGES_METRICS_CHANGED, "Changes: line-count metrics of tracked changes."),
    (CHANGES_TRACKED, "Changes: a file change was attributed to an agent; workspace-relative path."),
    (CHAT_STREAM_DELTA, "Chat channel: incremental transcript content of a conversation the guest can read; scoped per agent by the chat forwarder."),
    (CLIENT_CONNECTED, "Authenticated devices: host-wide for owner/member, own principal only for guests; delivery and durable reads enforce the audience."),
    (CLIENT_DISCONNECTED, "Authenticated devices: same audience as client.list; final connection departed."),
    (CLIENT_UPDATED, "Authenticated devices: full row after metadata, profile or role changes; same audience as client.list."),
    (COMMENT_ADDED, "Comment: a comment landed on a note."),
    (COMMENT_DELETED, "Comment: a comment was deleted from a note."),
    (COMMENT_RESOLVED, "Comment: a thread was resolved."),
    (DESKTOP_PERMISSION_CHANGED, "Desktop authority: only the retained granting principal with workspace access; live and durable delivery also enforce the exact authorized connection incarnation."),
    (DESKTOP_PERMISSION_REQUESTED, "Desktop authority: only the retained granting principal with workspace access; live and durable delivery also enforce the exact authorized connection incarnation."),
    (DESKTOP_PERMISSION_RESOLVED, "Desktop authority: only the retained granting principal with workspace access; live and durable delivery also enforce the exact authorized connection incarnation."),
    (DESKTOP_SESSION_CHANGED, "Desktop authority: only the retained granting principal with workspace access; live and durable delivery also enforce the exact authorized connection incarnation."),
    (DISCUSSION_ACTIVITY, "Discussion: versioned activity for one explicitly addressed invocation."),
    (DISCUSSION_CREATED, "Workspace-wide discussion created."),
    (DISCUSSION_DELETED, "Workspace-wide discussion deleted."),
    (DISCUSSION_MESSAGE, "Human discussion: authenticated member message in the workspace."),
    (DISCUSSION_REACTION, "Human discussion: participant-visible reaction metadata update."),
    (DISCUSSION_UPDATED, "Workspace-wide discussion updated."),
    (DRAFT_CHANGED, "Draft: a client's composer draft exists or was cleared; { workspaceId, agentId, clientId, hasDraft } — never the text."),
    (FILE_CHANGED, "File: a watched file changed; payload paths are workspace-relative (`events::watcher::relative_path`), never absolute."),
    (FILE_CREATED, "File: a watched file was created; workspace-relative path."),
    (FILE_DELETED, "File: a watched file was deleted; workspace-relative path."),
    (FILE_RENAMED, "File: reserved rename type (no emitter); workspace-relative path by contract."),
    (GIT_BRANCH, "Git: branch switched in the workspace worktree; branch names only."),
    (GIT_COMMIT, "Git: a commit landed; hash, message and workspace-relative files."),
    (GIT_MERGE, "Git: a merge ran in the workspace worktree; ref names only."),
    (GIT_PULL, "Git: a pull ran; the guest may pull (COLLABORATOR_METHODS)."),
    (GIT_PUSH, "Git: a push ran; the guest may push (COLLABORATOR_METHODS)."),
    (GOAL_UPDATED, "Note: the goal note changed."),
    (HOOK_CANCELLED, "Hook lifecycle: a hook was cancelled; hook id and name (hook.list is Collaborator+)."),
    (HOOK_DISPATCHED, "Hook lifecycle: a hook fired its wake; hook id, name and the dispatch message."),
    (HOOK_EVICTED, "Hook lifecycle: a hook was evicted; hook id and the evicting error text."),
    (HOOK_EXPIRED, "Hook lifecycle: a hook's TTL elapsed; hook id and name."),
    (HOOK_SCHEDULED, "Hook lifecycle: a hook was registered; hook id, name and schedule."),
    (LINE_ATTRIBUTION_UPDATED, "Note: per-line authorship of a note changed."),
    (NOTE_CREATED, "Note: a note was created."),
    (NOTE_DELETED, "Note: a note was deleted."),
    (NOTE_PRESENCE, "Presence: a member joined / moved its caret in / left a note the guest is a member of; principal profile fields and a caret position (rev/anchor/head) only. Transient."),
    (NOTE_UPDATED, "Note: note content or metadata changed."),
    (PR_LINKED, "PR: a pull request was linked to the workspace; PR number/url/state."),
    (PR_UNLINKED, "PR: the workspace PR link was removed."),
    (PR_UPDATED, "PR: the linked PR's badge state changed."),
    (PR_MONITOR_CANCELLED, "PR monitor: a monitor was cancelled; monitor and PR identity (prMonitor.list is Collaborator+)."),
    (PR_MONITOR_CHANGED, "PR monitor: pending PR changes recorded; PR checklist state."),
    (PR_MONITOR_COMPLETED, "PR monitor: the PR merged/closed; PR identity."),
    (PR_MONITOR_EMITTED, "PR monitor: a debounced report was delivered; PR checklist state."),
    (PR_MONITOR_REFRESHED, "PR monitor: only the merge-queue position/estimate changed (UI re-read hint); PR identity."),
    (PR_MONITOR_REGISTERED, "PR monitor: a monitor was registered; monitor and PR identity."),
    (PRESENCE_CHANGED, "Presence: the online members of a member workspace with their focus in that workspace and typing targets; principal profile fields already exposed by workspace.members.list. Transient."),
    (SCRIPT_MONITOR_CANCELLED, "Script monitor: cancelled; full workspace-scoped monitor snapshot including opt-in bounded matching line."),
    (SCRIPT_MONITOR_COMPLETED, "Script monitor: completed; full workspace-scoped monitor snapshot including opt-in bounded matching line."),
    (SCRIPT_MONITOR_EXPIRED, "Script monitor: expired; full workspace-scoped monitor snapshot including opt-in bounded matching line."),
    (SCRIPT_MONITOR_REGISTERED, "Script monitor: registered; full workspace-scoped monitor snapshot including opt-in bounded matching line."),
    (SCRIPT_MONITOR_TRIGGERED, "Script monitor: triggered; full workspace-scoped monitor snapshot including opt-in bounded matching line."),
    (SEARCH_DONE, "Search: a workspace-scoped search finished; correlated by the caller's requestId."),
    (SEARCH_RESULT, "Search: a page of workspace-scoped search matches; correlated by the caller's requestId."),
    (SKILLS_CHANGED, "Skills: the discovered skill set of a workspace changed; { workspaceId } only."),
    (SPEC_UPDATED, "Note: the spec note changed."),
    (SPECIALISTS_CHANGED, "Specialists: the resolved specialist set of a workspace changed; { workspaceId } only."),
    (TASK_AGENT_LINKED, "Task: an agent was assigned to a task note."),
    (TASK_AGENT_UNLINKED, "Task: a task note lost its agent."),
    (TASK_CREATED, "Task: a task note was created."),
    (TASK_READY_TASKS_CHANGED, "Task: the startable task set changed; task ids."),
    (TASK_STATUS_CHANGED, "Task: a task's status changed."),
    (TASK_UPDATED, "Task: complete changed task summaries and removed ids."),
    (WORKSPACE_ACTIVITY, "Workspace: activity heartbeat of a workspace the guest is a member of."),
    (WORKSPACE_ACTIVITY_CHANGED, "Workspace: the aggregated activity marker changed (workspace channel delta)."),
    (WORKSPACE_ATTENTION_CHANGED, "Workspace: the attention marker changed (workspace channel delta)."),
    (WORKSPACE_BACKGROUND_TASKS_RUNNING_CHANGED, "Workspace: the agent-background-tasks-running marker changed (workspace channel delta)."),
    (WORKSPACE_CLOSED, "Workspace: a workspace was closed; id only."),
    (WORKSPACE_CONTEXT_CHANGED, "Workspace: context items (note/link references) changed."),
    (WORKSPACE_CREATED, "Workspace: a workspace row was created (workspace channel delta; rows are membership-filtered in the service layer)."),
    (WORKSPACE_DELETE_CANCELLED, "Workspace: a pending deletion was cancelled; id only."),
    (WORKSPACE_DELETE_SCHEDULED, "Workspace: a deletion was scheduled; id and deadline."),
    (WORKSPACE_DELETED, "Workspace: a workspace row was deleted; id only."),
    (WORKSPACE_DISPLAY_STATUS_CHANGED, "Workspace: the display status changed (workspace channel delta)."),
    (WORKSPACE_OPENED, "Workspace: a workspace was opened; id only."),
    (WORKSPACE_SCRIPTS_RUNNING_CHANGED, "Workspace: the command-scripts-running marker changed (workspace channel delta)."),
    (WORKSPACE_SETUP_COMPLETED, "Workspace: setup finished; id and outcome."),
    (WORKSPACE_SETUP_STARTED, "Workspace: setup started; id only."),
    (WORKSPACE_TASK_STATS_CHANGED, "Workspace: authoritative task statistics changed."),
    (WORKSPACE_TOKEN_USAGE_CHANGED, "Workspace: token usage counters changed (workspace.getTokenUsage is Collaborator+)."),
    (WORKSPACE_UPDATED, "Workspace: title / tags / status fields changed (workspace channel delta); `changes.members` + `removedPrincipalId` on a membership removal, `addedPrincipalId` on an add (invite join or `workspace.members.add`)."),
    (WORKSPACE_WAITING_CHANGED, "Workspace: the waiting marker changed (workspace channel delta)."),
];

/// True iff a non-administrator principal may receive `event_type` (it is
/// listed in [`COLLABORATOR_EVENT_TYPES`]). Types outside the canonical
/// taxonomy are refused too: the allowlist is default-deny.
#[must_use]
pub fn is_collaborator_event_type(event_type: &str) -> bool {
    static ALLOWED: std::sync::OnceLock<std::collections::HashSet<&'static str>> =
        std::sync::OnceLock::new();
    ALLOWED
        .get_or_init(|| COLLABORATOR_EVENT_TYPES.iter().map(|(t, _)| *t).collect())
        .contains(event_type)
}

/// Additional types available to active host members. Workspace types still
/// require effective access to the referenced ordinary workspace; global
/// membership/context notifications have explicit delivery rules. Permission
/// types also admit guests with current workspace-management authority.
pub const MEMBER_EVENT_TYPES: &[&str] = &[
    AGENT_PERMISSION_REQUEST,
    AGENT_PERMISSION_RESOLVED,
    BUILD_COMPLETED,
    BUILD_STARTED,
    CLOUD_MACHINE_CHANGED,
    GIT_CLONE_DONE,
    GIT_CLONE_PROGRESS,
    GIT_ROOT_REGISTERED,
    GIT_ROOT_UNREGISTERED,
    GIT_ROOT_UPDATED,
    HOOK_RUN_COMPLETED,
    HOOK_RUN_STARTED,
    HOST_EXEC_EXIT,
    HOST_EXEC_STDERR,
    HOST_EXEC_STDOUT,
    HOST_EXECUTION_CONTEXT_CHANGED,
    HOST_MEMBERS_CHANGED,
    SCRIPT_CHANGED,
    SCRIPT_OUTPUT,
    SCRIPT_STATE,
    TERMINAL_COMMAND,
    TERMINAL_CWD,
    TERMINAL_DATA,
    TERMINAL_EXIT,
    TERMINAL_PROCESS,
    TERMINAL_TITLE,
    TEST_COMPLETED,
    TEST_STARTED,
    WORKSPACE_TRANSFER_FAILED,
    WORKSPACE_TRANSFER_PROGRESS,
    WORKSPACE_TRANSFER_READY,
];

/// Whether a type is a member addition; delivery still checks its scope.
#[must_use]
pub fn is_member_execution_event_type(event_type: &str) -> bool {
    MEMBER_EVENT_TYPES.contains(&event_type)
}

/// Permission events use the current workspace-management grant, including
/// retained guest ownership, rather than general host execution authority.
#[must_use]
pub fn is_permission_event_type(event_type: &str) -> bool {
    matches!(
        event_type,
        AGENT_PERMISSION_REQUEST | AGENT_PERMISSION_RESOLVED
    )
}
