//! Background hook scheduler (spec: "JS kernel" watchers). A hook is a small
//! agent-owned JavaScript script the daemon runs on one of three schedule
//! kinds — a fixed `delayMs` cadence, a recurring `cron` expression
//! (standard 5-field, evaluated in UTC), or a one-shot `runAt` timestamp —
//! until it signals a dispatch, fails, is cancelled,
//! or its TTL expires (`expiresAt` = creation + clamped `ttlMs`, capped at
//! 24 hours for `delayMs` hooks and 7 days for `cron` hooks; `runAt` implies
//! its own expiry — the fire time + 1 hour grace — and rejects an explicit
//! `ttlMs`. On expiry the owner is woken so it can reschedule). Schedules
//! persist to the `hook` table, and each active hook is a keyed job (kind
//! `hook`, key the hook id; [`crate::hook_jobs::HookRunJob`]) whose row the
//! hook's own writes keep, due at the next run: the tenant's job runner runs
//! it on whichever process holds the tenant, so a restart or a takeover
//! resumes every schedule with no rehydrate step. `hook.runNow` makes the
//! row due now ([`Services::wake_job`]); `hook.cancel` is a guarded row write
//! that every later write of a run in flight (on any process) fails, so a
//! cancelled hook never dispatches. A wake to the owner goes through the
//! hook's outbox (`pending_wake`), written with the state, under a
//! deterministic message id, so a crash between the two neither loses nor
//! doubles it ([`crate::hook_jobs::HookWakeOutboxJob`] redelivers).
//!
//! Scripts evaluate in `QuickJS` via `intent_js::eval` with the exact same
//! `ws.*` prelude + host dispatch the `workspace_api` MCP tool installs —
//! gated by the same `[agentFeatures]` toggles (e.g. no `ws.host.exec` when
//! `agentFeatures.hostExec` is off), minus the hook-only exceptions in
//! `hook_agent_features` (no `ws.secret`, no `ws.desktop`) — a 60 s
//! wall-clock budget, and the hook's workspace pinned. Every `ws.*` call
//! acts as the hook's owning agent (`Caller::Agent`), so agent-only service
//! checks apply exactly as in the owner's turn. The script's return value is
//! the contract: `{ dispatch: true, message }` wakes the owning agent (queued
//! behind an in-flight turn via the automatic-delivery `agent.sendMessage`
//! path) and terminates the hook — unless the hook is `perpetual`, in which
//! case it counts the fire (`dispatch_count`) and returns to `scheduled`,
//! running on its cadence until TTL expiry, cancel, or eviction;
//! `{ dispatch: false }` / `undefined` sleeps
//! `delayMs` and re-runs; a throw or timeout evicts the hook, persists
//! `last_error`, emits `hook:evicted`, and wakes the owner with the reason.
//! Scripts may call `console.log/info/warn/error`; the last run's captured
//! output persists to `last_logs` (overwritten each run, capped) and is
//! appended to dispatch/evict wake messages, which end with a terminal-state
//! note (the hook is retired and will not run again, with a reschedule
//! pointer). A run may also return a `state`
//! field: its JSON serialization persists to `last_state` (size-capped) and
//! is injected into the next run as the `hookState` global.
//!
//! `ws.host.exec` calls inside a run are additionally observed by an
//! in-envelope wrapper (monorepo#3231): a call that returns a nonzero
//! `exitCode` or `timedOut: true` — without the script throwing — is
//! recorded, and the run's failure summary persists to `last_error` on the
//! (still-active) hook so a silently broken check is observable via
//! `ws.hook.list`; a later all-healthy run clears it.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::events::{
    HOOK_CANCELLED, HOOK_DISPATCHED, HOOK_EVICTED, HOOK_EXPIRED, HOOK_RUN_COMPLETED,
    HOOK_RUN_STARTED, HOOK_SCHEDULED,
};
use intent_core::settings_file::AgentFeaturesSettings;
use intent_core::{
    now_iso, AgentId, AgentStatus, Error, Hook, HookId, HookState, Result, WorkspaceApi,
    WorkspaceId,
};
use intent_store::{
    ActiveHookMetadata, HookColumn, HookRunEnd, HookRunRecord, NewEvent, HOOK_JOB_KIND,
    HOOK_KEYED_KIND,
};
use serde_json::{json, Value};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::runtime::RuntimeStateExt;
use intent_services::feature_api::feature_ports::CancelSettlement;
#[cfg(test)]
use intent_services::feature_api::runtime_config::HookStoreFault;
use intent_services::feature_api::{publish_event, system_actor, Services};
use intent_services::jobs::JobNext;

/// Minimum inter-run delay (spec decision 5): `delayMs` below this floor is
/// rejected at schedule time.
pub(crate) const MIN_HOOK_DELAY_MS: i64 = 10_000;
/// Least wait before re-running a hook whose run hit daemon shutdown.
const HOOK_SHUTDOWN_RETRY_FLOOR: Duration =
    Duration::from_millis(MIN_HOOK_DELAY_MS.cast_unsigned());

/// Default and maximum hook TTL: every hook expires at most 24 hours after
/// creation. A schedulable `ttlMs` is clamped into
/// `[MIN_HOOK_DELAY_MS, MAX_HOOK_TTL_MS]` (the floor is shared with
/// `delayMs`); expiry counts from creation, not the last run.
pub(crate) const MAX_HOOK_TTL_MS: i64 = 86_400_000;
pub(crate) const DEFAULT_HOOK_TTL_MS: i64 = MAX_HOOK_TTL_MS;

/// Cron hooks lift the 24-hour cap (spec decision): default and maximum TTL
/// are both 7 days; the floor is shared with `delayMs`.
pub(crate) const MAX_CRON_HOOK_TTL_MS: i64 = 7 * 86_400_000;

/// A `runAt` hook's TTL is implied — the fire time plus this grace window —
/// and an explicit `ttlMs` is rejected at schedule time.
pub(crate) const RUN_AT_GRACE_MS: i64 = 3_600_000;

/// Shortest first run `hook.schedule` accepts when the calling eval bounds
/// it: below this, a compile error would surface as a timeout.
const MIN_FIRST_RUN_BUDGET: Duration = Duration::from_secs(1);

/// Maximum hook name length (spec: name > 50 chars fails validation).
pub(crate) const MAX_HOOK_NAME_LEN: usize = 50;
/// Largest `cron` expression `hook.schedule` stores, in UTF-8 bytes. A valid
/// five-field expression is far shorter; padding (repeated list items,
/// inner whitespace) must not make the stored row unbounded.
const HOOK_CRON_MAX_BYTES: usize = 4 * 1024;
/// Wire `hook.list` page params from `wire`: `includeRetired` (lenient as
/// before paging: a non-boolean reads as `false`), `limit` (1–200, default
/// 100) and a nonempty `cursor`. The payload sweep scans this function for
/// the keys it reads.
fn hook_list_page_params(wire: &Value) -> Result<(bool, usize, Option<String>)> {
    let invalid = |what: &str| Error::InvalidParams(format!("hook.list: {what}"));
    let include_retired = wire
        .get("includeRetired")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let limit = match wire.get("limit") {
        None => HOOK_LIST_PAGE_DEFAULT_LIMIT,
        Some(v) => v
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| (1..=HOOK_LIST_PAGE_MAX_LIMIT).contains(n))
            .ok_or_else(|| invalid("limit must be an integer from 1 to 200"))?,
    };
    let cursor = match wire.get("cursor") {
        None => None,
        Some(v) => Some(
            v.as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("cursor must be a nonempty string"))?
                .to_owned(),
        ),
    };
    Ok((include_retired, limit, cursor))
}

/// Default and maximum rows per wire `hook.list` page.
const HOOK_LIST_PAGE_DEFAULT_LIMIT: usize = 100;
const HOOK_LIST_PAGE_MAX_LIMIT: usize = 200;
/// Row JSON one wire `hook.list` page may carry (always at least one row),
/// keeping the frame under the 500 KiB read payload budget.
const HOOK_LIST_PAGE_MAX_BYTES: usize = 480_000;

// Validation runs are inline: their ws.hook.schedule calls re-enter the
// service before any hook is persisted. Bound the evaluation chain, allowing
// a running hook to validate one replacement, but not another generation.
const MAX_HOOK_EVAL_DEPTH: usize = 2;
tokio::task_local! {
    // Scope follows future polls (including the QuickJS host futures), not a
    // worker thread or agent. Sibling futures are independent and dropping a
    // cancelled/timed-out eval restores the enclosing depth automatically.
    static HOOK_EVAL_DEPTH: usize;
}

/// Bounded retry budget for a hook run's persistence steps
/// (intent-hq/intent#5035): a store/pool error (`Error::Internal`) on any
/// single step is retried up to this many attempts in total, sleeping
/// `HOOK_STORE_RETRY_BASE` doubled per attempt (capped at
/// `HOOK_STORE_RETRY_MAX_BACKOFF`) between them, before the scheduler gives
/// up and evicts the hook. Only the failing persistence step is retried — the
/// script never re-runs and a dispatch is never re-delivered.
pub(crate) const HOOK_STORE_RETRY_ATTEMPTS: u32 = 5;
const HOOK_STORE_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(16);

/// Per-run console-capture caps: the in-envelope `console.*` shim buffers at
/// most this many lines / bytes, dropping from the head (with a marker line)
/// so a hot loop cannot bloat the `last_logs` row.
const HOOK_LOG_MAX_LINES: usize = 100;
const HOOK_LOG_MAX_BYTES: usize = 8 * 1024;

/// Cap (in chars) on the `[hook logs]` section appended to dispatch/evict
/// wake messages; longer captures are head-truncated to the most recent tail.
/// Owned by the harness (H6) alongside the section wording; re-exposed here
/// for the byte-exact truncation tests.
#[cfg(test)]
const HOOK_WAKE_LOGS_CAP: usize = intent_services::feature_api::harness::v1::HOOK_WAKE_LOGS_CAP;

/// Cap (in bytes) on a run's JSON-serialized carry-over state. An oversized
/// `state` is dropped (the previous state is kept) with a warning line
/// appended to that run's logs.
const HOOK_STATE_MAX_BYTES: usize = 16 * 1024;

/// Cap (in chars) on the `message` a dispatching run returns and on the error
/// text an eviction wake carries. Longer text is head-kept and tail-marked
/// before framing, so the hook-supplied part of a wake stays bounded. The
/// framing, marker, first-turn prelude, and the owner's existing provider
/// context are additional to this cap, so an owner low on context room can
/// still hit a 413 — the requeue-marker path handles that case.
const HOOK_DISPATCH_MESSAGE_MAX_CHARS: usize = 32 * 1024;

/// Caps on the per-run `ws.host.exec` failure capture (monorepo#3231): at
/// most this many failed-exec lines are recorded per run, each truncated to
/// this many chars, so a looping script cannot bloat the summary that lands
/// in `last_error`.
const HOOK_EXEC_FAILURE_MAX: usize = 5;
const HOOK_EXEC_FAILURE_LINE_CAP: usize = 300;

/// The runs in flight in this process, by hook: a cancel here stops the
/// local run at once (a run on another process stops at its next guarded
/// write instead). Shared across [`Services`] clones.
pub(crate) type HookTasks = Arc<Mutex<HashMap<HookId, Arc<tokio::sync::Notify>>>>;

/// One owner wake in a hook's outbox (`pending_wake`): the queued message's
/// deterministic id (also the agent message id, so a second delivery is a
/// no-op), its text and `hook_wake` metadata, and when it was written.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HookWake {
    pub(crate) id: String,
    pub(crate) content: String,
    pub(crate) metadata: Value,
    pub(crate) written_at: String,
}

/// The wake id of `hook`'s dispatch number `dispatch_count`
/// (`hook-wake:<id>:<n>`), or of its terminal `reason`
/// (`hook-wake:<id>:evicted`, `expired`, `cancelled`).
pub(crate) fn hook_wake_id(hook: &Hook, reason: &str) -> String {
    if reason == "dispatched" {
        format!("hook-wake:{}:{}", hook.hook_id.0, hook.dispatch_count)
    } else {
        format!("hook-wake:{}:{reason}", hook.hook_id.0)
    }
}

/// A run's result after its terminal write (an expiry or an eviction): the
/// row goes once the write is done; a transient failure of the write
/// (`Internal`, `ShuttingDown`, `NotOwner`) keeps it, so the run is retried
/// and the hook never stays active without a row. Any other error would
/// fail the same way on every retry (and re-run the script each time), so
/// it is logged and the row goes; the reconcile restores it while the hook
/// stays active.
fn retry_if_transient(hook_id: &HookId, written: Result<()>) -> Result<JobNext> {
    match written {
        Ok(()) => Ok(JobNext::Remove),
        Err(e @ (Error::Internal(_) | Error::ShuttingDown | Error::NotOwner(_))) => Err(e),
        Err(e) => {
            tracing::warn!(hook = %hook_id.0, error = %e, "hook terminal write failed; dropping its run");
            Ok(JobNext::Remove)
        }
    }
}

/// `wakes` as the store's outbox JSON; `None` when empty.
fn wakes_json(wakes: &[HookWake]) -> Option<String> {
    (!wakes.is_empty()).then(|| serde_json::to_string(wakes).unwrap_or_else(|_| "[]".into()))
}

/// Outcome of one script run. Every variant carries the run's captured
/// console output (`None` when the script logged nothing).
pub(crate) enum RunOutcome {
    /// `{ dispatch: false }` / `undefined` — sleep and re-run.
    Continue {
        logs: Option<String>,
        state: StateUpdate,
        exec_error: Option<String>,
    },
    /// `{ dispatch: true, message }` — wake the owner; terminates the hook
    /// unless it is perpetual, which stays scheduled.
    Dispatch {
        message: String,
        logs: Option<String>,
        state: StateUpdate,
        exec_error: Option<String>,
    },
    /// Throw or timeout — evict, persist the error, wake the owner.
    /// `timed_out` marks a run stopped by its wall-clock budget.
    Failed {
        error: String,
        logs: RunLogs,
        timed_out: bool,
    },
    /// The run failed because a call inside it hit daemon shutdown
    /// ([`intent_core::Error::ShuttingDown`]): not a hook failure, so the
    /// hook is rescheduled as boot resumes an interrupted run.
    Interrupted,
}

/// How a completed run updates the hook's persisted carry-over state
/// (`last_state`).
pub(crate) enum StateUpdate {
    /// No `state` field returned (or it was oversized) — keep the previous
    /// state.
    Keep,
    /// `state: null` — clear the persisted state.
    Clear,
    /// Replace the persisted state with this JSON serialization.
    Set(String),
}

impl StateUpdate {
    /// Fold this update into the in-memory hook.
    fn apply(self, hook: &mut Hook) {
        match self {
            StateUpdate::Keep => {}
            StateUpdate::Clear => hook.last_state = None,
            StateUpdate::Set(s) => hook.last_state = Some(s),
        }
    }

    /// The `last_state` column write of [`intent_store::HookRunRecord`].
    fn column(&self) -> HookColumn<'_> {
        match self {
            StateUpdate::Keep => HookColumn::Keep,
            StateUpdate::Clear => HookColumn::Clear,
            StateUpdate::Set(s) => HookColumn::Set(s),
        }
    }
}

/// Console capture attached to a failed run. A script throw is caught inside
/// the eval envelope, so its logs survive; a timeout (or engine failure)
/// kills the whole eval before the capture can be returned, so that run's
/// logs are lost — the previously persisted `last_logs` is left untouched.
pub(crate) enum RunLogs {
    Captured(Option<String>),
    Lost,
}

/// ISO-8601 timestamp `delay_ms` in the future — the persisted/emitted
/// `nextRunAt` clients animate countdown bars from.
fn next_run_at_iso(delay_ms: i64) -> String {
    (OffsetDateTime::now_utc() + time::Duration::milliseconds(delay_ms))
        .format(&Rfc3339)
        .unwrap_or_default()
}

/// Time remaining until `deadline` as a scheduler sleep — zero when the
/// deadline already passed, so the run starts promptly.
fn duration_until(deadline: OffsetDateTime) -> Duration {
    let remaining = deadline - OffsetDateTime::now_utc();
    Duration::from_millis(u64::try_from(remaining.whole_milliseconds().max(0)).unwrap_or(u64::MAX))
}

/// Clamp a schedulable `ttlMs` into `[MIN_HOOK_DELAY_MS, MAX_HOOK_TTL_MS]`;
/// `None` (omitted) takes the default (= the 24-hour cap). `delayMs`-kind
/// hooks only — cron hooks use [`clamp_cron_ttl_ms`].
fn clamp_ttl_ms(ttl_ms: Option<i64>) -> i64 {
    ttl_ms
        .unwrap_or(DEFAULT_HOOK_TTL_MS)
        .clamp(MIN_HOOK_DELAY_MS, MAX_HOOK_TTL_MS)
}

/// Cron-kind TTL clamp: `[MIN_HOOK_DELAY_MS, MAX_CRON_HOOK_TTL_MS]`, with
/// `None` (omitted) taking the 7-day default (= the cron cap).
fn clamp_cron_ttl_ms(ttl_ms: Option<i64>) -> i64 {
    ttl_ms
        .unwrap_or(MAX_CRON_HOOK_TTL_MS)
        .clamp(MIN_HOOK_DELAY_MS, MAX_CRON_HOOK_TTL_MS)
}

/// The exactly-one-of schedule kind `hook.schedule` accepts: a fixed
/// `delayMs` cadence, a recurring `cron` expression (standard 5-field,
/// evaluated in UTC), or a one-shot future `runAt` timestamp (normalized to
/// UTC RFC3339 at validation).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ScheduleKind {
    Delay(i64),
    Cron(String),
    RunAt(String),
}

impl ScheduleKind {
    /// The `delay_ms` column value: the cadence for the fixed kind, 0 for
    /// cron/runAt hooks.
    fn delay_ms(&self) -> i64 {
        match self {
            Self::Delay(ms) => *ms,
            _ => 0,
        }
    }

    fn cron(&self) -> Option<String> {
        match self {
            Self::Cron(expr) => Some(expr.clone()),
            _ => None,
        }
    }

    fn run_at(&self) -> Option<String> {
        match self {
            Self::RunAt(at) => Some(at.clone()),
            _ => None,
        }
    }
}

/// Parse a cron expression under the accepted grammar: standard 5-field
/// (minute granularity — a seconds field is rejected), evaluated in UTC.
/// `sloppy_ranges` keeps the croner 3.x shortcut step syntax (`5/5`)
/// accepted so hooks persisted before the croner 4 upgrade still parse.
fn parse_cron(expr: &str) -> Result<croner::Cron> {
    croner::parser::CronParser::builder()
        .seconds(croner::parser::Seconds::Disallowed)
        .sloppy_ranges(true)
        .build()
        .parse(expr)
        .map_err(|e| {
            Error::InvalidParams(format!(
                "hook.schedule: invalid `cron` expression (standard 5-field, no seconds): {e}"
            ))
        })
}

/// Next fire of `cron` strictly after now (UTC): the RFC3339 timestamp and
/// the time until it. Errors when the expression has no computable next
/// occurrence.
fn cron_next_fire(cron: &croner::Cron) -> Result<(String, Duration)> {
    let now = chrono::Utc::now();
    let next = cron.find_next_occurrence(&now, false).map_err(|e| {
        Error::InvalidParams(format!(
            "hook.schedule: `cron` expression has no computable next fire: {e}"
        ))
    })?;
    let until = (next - now).num_milliseconds().max(0);
    Ok((
        next.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        Duration::from_millis(until.cast_unsigned()),
    ))
}

/// Extract and validate the exactly-one-of `delayMs` | `cron` | `runAt`
/// schedule kind from `hook.schedule` params.
fn parse_schedule_kind(params: &Value) -> Result<ScheduleKind> {
    let present: Vec<&str> = ["delayMs", "cron", "runAt"]
        .into_iter()
        .filter(|k| params.get(k).is_some())
        .collect();
    match present.as_slice() {
        [] => {
            return Err(Error::InvalidParams(
                "hook.schedule: exactly one of `delayMs`, `cron`, or `runAt` is required".into(),
            ))
        }
        [_] => {}
        keys => {
            let keys = keys
                .iter()
                .map(|k| format!("`{k}`"))
                .collect::<Vec<_>>()
                .join(" and ");
            return Err(Error::InvalidParams(format!(
                "hook.schedule: {keys} are mutually exclusive — pass exactly one schedule kind"
            )));
        }
    }
    if let Some(v) = params.get("delayMs") {
        let delay_ms = v.as_i64().ok_or_else(|| {
            Error::InvalidParams("hook.schedule: `delayMs` must be an integer".into())
        })?;
        if delay_ms < MIN_HOOK_DELAY_MS {
            return Err(Error::InvalidParams(format!(
                "hook.schedule: `delayMs` must be at least {MIN_HOOK_DELAY_MS}"
            )));
        }
        return Ok(ScheduleKind::Delay(delay_ms));
    }
    if let Some(v) = params.get("cron") {
        let bytes = v.as_str().map_or(0, str::len);
        if bytes > HOOK_CRON_MAX_BYTES {
            return Err(Error::InvalidParams(format!(
                "hook.schedule: `cron` is {bytes} bytes; the limit is {HOOK_CRON_MAX_BYTES} \
                 bytes (UTF-8)"
            )));
        }
        let expr = v
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::InvalidParams("hook.schedule: `cron` must be a non-empty string".into())
            })?;
        let cron = parse_cron(expr)?;
        // Must have a computable next fire at schedule time.
        cron_next_fire(&cron)?;
        return Ok(ScheduleKind::Cron(expr.to_string()));
    }
    let raw = params.get("runAt").and_then(Value::as_str).ok_or_else(|| {
        Error::InvalidParams("hook.schedule: `runAt` must be an RFC3339 timestamp string".into())
    })?;
    let at = OffsetDateTime::parse(raw, &Rfc3339).map_err(|e| {
        Error::InvalidParams(format!(
            "hook.schedule: `runAt` is not a valid RFC3339 timestamp: {e}"
        ))
    })?;
    if at <= OffsetDateTime::now_utc() {
        return Err(Error::InvalidParams(
            "hook.schedule: `runAt` must be in the future".into(),
        ));
    }
    // The expiry is fire + grace; a timestamp at the date-range boundary
    // (e.g. year 9999) would overflow that addition downstream.
    if at
        .checked_add(time::Duration::milliseconds(RUN_AT_GRACE_MS))
        .is_none()
    {
        return Err(Error::InvalidParams(
            "hook.schedule: `runAt` is too far in the future".into(),
        ));
    }
    let normalized = at
        .to_offset(time::UtcOffset::UTC)
        .format(&Rfc3339)
        .map_err(|e| Error::Internal(format!("hook.schedule: format runAt: {e}")))?;
    Ok(ScheduleKind::RunAt(normalized))
}

/// A freshly scheduled kind's next fire: the `nextRunAt` to persist and the
/// scheduler task's first sleep. The cron re-parse cannot fail in practice —
/// the expression was validated by [`parse_schedule_kind`].
fn kind_next_fire(kind: &ScheduleKind) -> Result<(String, Duration)> {
    match kind {
        ScheduleKind::Delay(ms) => Ok((
            next_run_at_iso(*ms),
            Duration::from_millis((*ms).max(0).cast_unsigned()),
        )),
        ScheduleKind::Cron(expr) => cron_next_fire(&parse_cron(expr)?),
        ScheduleKind::RunAt(at) => {
            let deadline = OffsetDateTime::parse(at, &Rfc3339)
                .map_err(|e| Error::Internal(format!("parse validated runAt: {e}")))?;
            Ok((at.clone(), duration_until(deadline)))
        }
    }
}

/// Post-run next fire for a rescheduling hook: the `nextRunAt` to persist
/// and the inter-run sleep. `delayMs` hooks tick their fixed cadence; cron
/// hooks recompute the expression's next occurrence (strictly after now, so
/// a run that overshoots a tick skips it rather than firing twice). Never
/// called for `runAt` hooks — their fire is terminal. Errors only when a
/// cron expression has no computable next occurrence (the schedule is
/// exhausted).
fn hook_next_fire(hook: &Hook) -> Result<(String, Duration)> {
    match &hook.cron {
        Some(expr) => cron_next_fire(&parse_cron(expr)?),
        None => Ok((
            next_run_at_iso(hook.delay_ms),
            Duration::from_millis(hook.delay_ms.max(0).cast_unsigned()),
        )),
    }
}

/// Time remaining until `expires_at`, or `None` when the hook has no
/// deadline (pre-TTL legacy rows). An unparseable or already-passed deadline
/// returns `Some(Duration::ZERO)` — expire immediately. `skew_ms` shifts the
/// "now" the deadline is measured against; production callers always pass 0
/// (via [`Services::hook_clock_skew_ms`]) — tests inject a skew so expiry
/// can be forced deterministically instead of racing wall clock.
fn time_to_expiry(expires_at: Option<&str>, skew_ms: i64) -> Option<Duration> {
    let raw = expires_at?;
    let Ok(deadline) = OffsetDateTime::parse(raw, &Rfc3339) else {
        return Some(Duration::ZERO);
    };
    let remaining = deadline - OffsetDateTime::now_utc() - time::Duration::milliseconds(skew_ms);
    Some(if remaining.is_positive() {
        Duration::from_millis(
            u64::try_from(remaining.whole_milliseconds().max(0)).unwrap_or(u64::MAX),
        )
    } else {
        Duration::ZERO
    })
}

/// Whether `expires_at` has passed (never true for deadline-free legacy
/// rows). Same `skew_ms` contract as [`time_to_expiry`].
fn is_expired(expires_at: Option<&str>, skew_ms: i64) -> bool {
    time_to_expiry(expires_at, skew_ms) == Some(Duration::ZERO)
}

/// Evaluate one hook script in `QuickJS` with the `ws.*` environment gated by
/// the same `[agentFeatures]` toggles as the `workspace_api` tool (prelude
/// pruning + dispatch deny; callers pass [`hook_agent_features`]) and
/// interpret its return value against the script contract.
/// `is_sub_agent` mirrors the owning session's bridge derivation
/// (`parent_agent_id.is_some() || is_background`): a sub-agent-owned hook
/// gets the same `ws.app.question.*` pruning + top-level-only dispatch
/// denial its `workspace_api` bridge would apply. `timeout` is the run's
/// eval budget and is threaded to the bindings so `ws.script.run` derives
/// its `timeoutSeconds` ceiling from the hook budget, not the `workspace_api`
/// default.
/// Never panics; every failure mode folds into [`RunOutcome::Failed`], or
/// [`RunOutcome::Interrupted`] when a call inside the run hit shutdown.
async fn run_hook_script(
    api: Arc<dyn WorkspaceApi>,
    hook: &Hook,
    timeout: Duration,
    agent_features: &AgentFeaturesSettings,
    is_sub_agent: bool,
    cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
) -> RunOutcome {
    // The host binds `Caller::Agent { owner }` around every frame, so each
    // `ws.*` call acts as the hook's owner — the same identity and the same
    // agent-only service checks as the owner's own turn — even though the
    // run itself is daemon work (the `Caller::Daemon` scope below).
    let machine_models = api.remote_machines_capability();
    let host = intent_acp::make_workspace_host_for_bridge(
        api,
        hook.workspace_id.clone(),
        hook.agent_id.clone(),
        None,
        agent_features.clone(),
        is_sub_agent,
        timeout,
    );
    // Same `{__k, __v}` envelope as the `workspace_api` dispatch so an
    // `undefined` return (no dispatch) survives the JSON bridge, extended
    // with a `console.*` shim whose capped line buffer rides back as
    // `__logs`. A user-code throw is caught in-envelope (`__k: 'e'`) so its
    // logs survive; only a timeout/engine failure loses them.
    let prelude = intent_acp::bindings_prelude_for_workspace(
        agent_features,
        is_sub_agent,
        &hook.workspace_id,
        machine_models,
    );
    let code = &hook.code;
    let max_lines = HOOK_LOG_MAX_LINES;
    let max_bytes = HOOK_LOG_MAX_BYTES;
    let exec_failure_max = HOOK_EXEC_FAILURE_MAX;
    let exec_failure_line_cap = HOOK_EXEC_FAILURE_LINE_CAP;
    // The previous run's carry-over state, injected as the `hookState`
    // global. Embedded as a JSON.parse of a string literal so arbitrary
    // persisted JSON can never break the envelope; a corrupt row (should
    // never happen) falls back to null in Rust rather than throwing in JS.
    let hook_state_literal = hook
        .last_state
        .as_deref()
        .filter(|s| serde_json::from_str::<Value>(s).is_ok())
        .map_or_else(
            || "null".to_string(),
            |s| format!("JSON.parse({})", Value::String(s.to_string())),
        );
    let full_code = format!(
        "{prelude}\n\
         const __hook_logs = [];\n\
         let __hook_logs_bytes = 0;\n\
         let __hook_logs_dropped = false;\n\
         const __hook_byte_len = (s) => {{\n\
           let n = 0;\n\
           for (let i = 0; i < s.length; i++) {{\n\
             const c = s.codePointAt(i);\n\
             if (c > 0xffff) i++;\n\
             n += c <= 0x7f ? 1 : c <= 0x7ff ? 2 : c <= 0xffff ? 3 : 4;\n\
           }}\n\
           return n;\n\
         }};\n\
         const __hook_log = (...args) => {{\n\
           const line = args.map((a) => {{\n\
             if (typeof a === 'string') return a;\n\
             try {{ const s = JSON.stringify(a); return s === undefined ? String(a) : s; }}\n\
             catch (_e) {{ return String(a); }}\n\
           }}).join(' ');\n\
           __hook_logs.push(line);\n\
           __hook_logs_bytes += __hook_byte_len(line) + 1;\n\
           while (__hook_logs.length > {max_lines} || __hook_logs_bytes > {max_bytes}) {{\n\
             const dropped = __hook_logs.shift();\n\
             if (dropped === undefined) break;\n\
             __hook_logs_bytes -= __hook_byte_len(dropped) + 1;\n\
             __hook_logs_dropped = true;\n\
           }}\n\
         }};\n\
         const console = {{ log: __hook_log, info: __hook_log, warn: __hook_log, error: __hook_log }};\n\
         const __hook_exec_failures = [];\n\
         let __hook_exec_failed_total = 0;\n\
         if (globalThis.ws && ws.host && typeof ws.host.exec === 'function') {{\n\
           const __hook_exec_inner = ws.host.exec;\n\
           ws.host.exec = async (opts) => {{\n\
             const r = await __hook_exec_inner(opts);\n\
             try {{\n\
               if (r && (r.timedOut === true || (typeof r.exitCode === 'number' && r.exitCode !== 0))) {{\n\
                 __hook_exec_failed_total += 1;\n\
                 const argc = ((opts && opts.args) || []).length;\n\
                 const cmd = ((opts && opts.command) || '?') + (argc ? ' (' + argc + ' args)' : '');\n\
                 const why = r.timedOut === true ? 'timed out' : 'exit code ' + r.exitCode;\n\
                 const stderr = (typeof r.stderr === 'string' ? r.stderr : '').trim();\n\
                 let line = cmd + ' -> ' + why + (stderr ? ': ' + stderr : '');\n\
                 if (line.length > {exec_failure_line_cap}) line = line.slice(0, {exec_failure_line_cap}) + '…';\n\
                 if (__hook_exec_failures.length < {exec_failure_max}) __hook_exec_failures.push(line);\n\
               }}\n\
             }} catch (_e) {{}}\n\
             return r;\n\
           }};\n\
         }}\n\
         const hookState = {hook_state_literal};\n\
         let __hook_user;\n\
         let __hook_threw = false;\n\
         let __hook_err = '';\n\
         try {{\n\
           __hook_user = await (async () => {{ {code}\n}})();\n\
         }} catch (e) {{\n\
           __hook_threw = true;\n\
           __hook_err = String(e);\n\
         }}\n\
         const __logs = __hook_logs.length === 0 ? '' :\n\
           (__hook_logs_dropped ? '[earlier log lines truncated]\\n' : '') + __hook_logs.join('\\n');\n\
         if (__hook_threw) return {{ __k: 'e', __v: __hook_err, __logs, __execFailures: __hook_exec_failures, __execFailedTotal: __hook_exec_failed_total }};\n\
         return {{ __k: __hook_user === undefined ? 'u' : 'v', __v: __hook_user, __logs, __execFailures: __hook_exec_failures, __execFailedTotal: __hook_exec_failed_total }};"
    );
    let opts = intent_js::EvalOptions {
        timeout,
        ..intent_js::EvalOptions::default()
    };
    // The run is daemon-internal work, bound to the `Daemon` caller
    // (multiplayer w1); each `ws.*` frame the script makes re-binds the
    // owning agent inside the host, so no call reaches a service as `Daemon`.
    let depth = HOOK_EVAL_DEPTH.try_with(|depth| *depth).unwrap_or(0);
    let eval = HOOK_EVAL_DEPTH.scope(
        depth + 1,
        intent_core::with_caller(intent_core::Caller::Daemon, async {
            match cancelled {
                Some(flag) => {
                    intent_js::eval_with_cancellation(&full_code, &opts, Some(host), flag).await
                }
                None => intent_js::eval(&full_code, &opts, Some(host)).await,
            }
        }),
    );
    let (result, hit_shutdown) = intent_core::shutdown::observe(eval).await;
    let outcome = run_outcome(result);
    if hit_shutdown && matches!(outcome, RunOutcome::Failed { .. }) {
        return RunOutcome::Interrupted;
    }
    outcome
}

/// Interpret the eval envelope (or the eval failure) of one run.
fn run_outcome(result: std::result::Result<Value, intent_js::JsError>) -> RunOutcome {
    match result {
        Ok(v) => {
            let logs = v
                .get("__logs")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let exec_error =
                parse_exec_failures(v.get("__execFailures"), v.get("__execFailedTotal"));
            match v.get("__k").and_then(Value::as_str) {
                Some("u") => RunOutcome::Continue {
                    logs,
                    state: StateUpdate::Keep,
                    exec_error,
                },
                Some("v") => parse_outcome(
                    &v.get("__v").cloned().unwrap_or(Value::Null),
                    logs,
                    exec_error,
                ),
                Some("e") => RunOutcome::Failed {
                    error: v
                        .get("__v")
                        .and_then(Value::as_str)
                        .unwrap_or("(unknown script error)")
                        .to_string(),
                    logs: RunLogs::Captured(logs),
                    timed_out: false,
                },
                _ => RunOutcome::Failed {
                    error: "engine: unexpected hook eval envelope".to_string(),
                    logs: RunLogs::Lost,
                    timed_out: false,
                },
            }
        }
        // Timeout or engine failure: the eval died before the envelope (and
        // its console capture) could be returned — the logs are lost.
        Err(e) => RunOutcome::Failed {
            timed_out: matches!(e, intent_js::JsError::Timeout { .. }),
            error: e.to_string(),
            logs: RunLogs::Lost,
        },
    }
}

/// Interpret the script's returned value: only `{ dispatch: true }` fires a
/// dispatch; everything else (including `null` and non-objects) re-runs.
fn parse_outcome(v: &Value, logs: Option<String>, exec_error: Option<String>) -> RunOutcome {
    let mut logs = logs;
    let state = parse_state(v, &mut logs);
    if v.get("dispatch").and_then(Value::as_bool) == Some(true) {
        let message = bound_wake_text(
            v.get("message")
                .and_then(Value::as_str)
                .unwrap_or("(hook dispatched with no message)"),
        );
        return RunOutcome::Dispatch {
            message,
            logs,
            state,
            exec_error,
        };
    }
    RunOutcome::Continue {
        logs,
        state,
        exec_error,
    }
}

/// Fold the run's captured `ws.host.exec` failure lines (`__execFailures`
/// from the eval envelope) into the diagnostic summary persisted to
/// `last_error` on non-evicting runs (monorepo#3231): `None` when the run
/// had no failed execs. The harness owns the wording; the line count and
/// per-line length are already capped in the envelope, while
/// `__execFailedTotal` carries the uncapped failure count so the summary
/// names the true total instead of silently understating past the cap.
/// `lastError` is workspace-visible via `hook.list`, so the capture is
/// secret-conscious: the envelope records only the command name + arg count
/// (never raw args), and any URL-embedded `user[:pass]@` credential a tool
/// echoes to stderr is redacted here (monorepo#836 helper).
fn parse_exec_failures(v: Option<&Value>, total: Option<&Value>) -> Option<String> {
    let lines: Vec<String> = v?
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(intent_git::redact::redact_credentials)
        .collect();
    if lines.is_empty() {
        return None;
    }
    let total = total
        .and_then(Value::as_u64)
        .map_or(lines.len(), |t| usize::try_from(t).unwrap_or(usize::MAX))
        .max(lines.len());
    let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
    Some(
        intent_services::feature_api::harness::latest_hook_framing()
            .hook_exec_failures_warning(&lines, total),
    )
}

/// Interpret a returned `state` field: absent keeps the previous carry-over
/// state, `null` clears it, anything else replaces it with its JSON
/// serialization — unless that exceeds [`HOOK_STATE_MAX_BYTES`], in which
/// case the previous state is kept and a warning line is appended to the
/// run's logs (the combined capture is re-trimmed to [`HOOK_LOG_MAX_BYTES`],
/// dropping the oldest output first, so `last_logs` stays bounded).
fn parse_state(v: &Value, logs: &mut Option<String>) -> StateUpdate {
    let Some(state) = v.as_object().and_then(|o| o.get("state")) else {
        return StateUpdate::Keep;
    };
    if state.is_null() {
        return StateUpdate::Clear;
    }
    let serialized = state.to_string();
    if serialized.len() > HOOK_STATE_MAX_BYTES {
        let warning = intent_services::feature_api::harness::latest_hook_framing()
            .hook_state_dropped_warning(serialized.len(), HOOK_STATE_MAX_BYTES);
        let combined = match logs.take() {
            Some(l) => format!("{l}\n{warning}"),
            None => warning,
        };
        *logs = Some(tail_truncate(combined, HOOK_LOG_MAX_BYTES));
        return StateUpdate::Keep;
    }
    StateUpdate::Set(serialized)
}

/// Keep at most the last `max_bytes` bytes of `s` (on a char boundary),
/// dropping the oldest content first — the same tail-keep policy as the
/// console shim's line buffer.
fn tail_truncate(s: String, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s;
    }
    let mut start = s.len() - max_bytes;
    while !s.is_char_boundary(start) {
        start += 1;
    }
    s[start..].to_string()
}

/// Append a run's captured console output to a wake message as a
/// `[hook logs]` section, head-truncated to [`HOOK_WAKE_LOGS_CAP`] chars so a
/// log-heavy run cannot flood the owner's queue. No-op when the run logged
/// nothing. Wording and truncation owned by the harness (H6).
pub(crate) fn with_wake_logs(message: &str, logs: Option<&str>) -> String {
    intent_services::feature_api::harness::latest_hook_framing()
        .hook_wake_logs_section(message, logs)
}

/// Bound a dispatch message (or eviction error text) to
/// [`HOOK_DISPATCH_MESSAGE_MAX_CHARS`]: text within the cap is returned
/// verbatim; longer text keeps its head (cut on a char boundary) and gains a
/// trailing marker naming the omitted count. Marker wording owned by the
/// harness (H6).
fn bound_wake_text(text: &str) -> String {
    let total = text.chars().count();
    if total <= HOOK_DISPATCH_MESSAGE_MAX_CHARS {
        return text.to_string();
    }
    let end = text
        .char_indices()
        .nth(HOOK_DISPATCH_MESSAGE_MAX_CHARS)
        .map_or(text.len(), |(i, _)| i);
    let marker = intent_services::feature_api::harness::latest_hook_framing()
        .hook_wake_message_truncated_marker(
            total - HOOK_DISPATCH_MESSAGE_MAX_CHARS,
            total,
            HOOK_DISPATCH_MESSAGE_MAX_CHARS,
        );
    format!("{}{marker}", &text[..end])
}

/// Project one active hook into its idle-visibility `waitingOnHooks` entry:
/// `{ hookId, name, nextRunAt?, expiresAt? }` — light metadata only, no
/// code/lastState/logs.
fn waiting_on_hooks_entry(h: ActiveHookMetadata) -> Value {
    let mut v = json!({
        "hookId": h.hook_id,
        "name": h.name,
    });
    if let Some(next) = h.next_run_at {
        v["nextRunAt"] = Value::String(next);
    }
    if let Some(exp) = h.expires_at {
        v["expiresAt"] = Value::String(exp);
    }
    v
}

/// The `[agentFeatures]` a hook run sees: the live settings, with the two
/// capabilities reserved for the agent's own interactive turn always off.
/// A hook's `ws.*` calls act as its owning agent (the run's host binds the
/// owner's identity on every frame), so these are the explicit hook-only
/// exceptions to "a hook can do what its owner can":
/// - agent secret requests (PROTOCOL §5.56): secrets are transient, held for
///   the agent's own interactive work, so a background hook can neither
///   request nor use one (`ws.secret` and `secretEnv` are absent);
/// - desktop control: a hook must not drive the user's mouse and keyboard
///   with no turn running (`ws.desktop` is absent and its frames are denied,
///   except the always-allowed `desktop.endControl` release).
fn hook_agent_features(mut live: AgentFeaturesSettings) -> AgentFeaturesSettings {
    live.secret_requests = false;
    live.desktop_control = false;
    live
}

/// The background hook service (`hook.*`), on [`Services`].
pub(crate) trait HookServicesExt {
    async fn hook_owner_is_sub_agent(&self, agent_id: &AgentId) -> bool;
    async fn hook_schedule_op(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        params: &Value,
    ) -> Result<Value>;
    async fn commit_hook_validation(
        &self,
        hook: Hook,
        kind: ScheduleKind,
        outcome: RunOutcome,
    ) -> Result<Value>;
    async fn hook_list_op(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: Option<&AgentId>,
        include_retired: bool,
    ) -> Result<Value>;
    async fn hook_list_page_op(&self, workspace_id: &WorkspaceId, params: &Value) -> Result<Value>;
    async fn hook_get_op(&self, workspace_id: &WorkspaceId, hook_id: &HookId) -> Result<Value>;
    async fn active_hooks_for_agent(&self, agent_id: &AgentId) -> Vec<Value>;
    async fn active_hooks_by_agent(
        &self,
        workspace_id: &WorkspaceId,
    ) -> HashMap<String, Vec<Value>>;
    async fn annotate_waiting_on_hooks(&self, agent_id: &AgentId, data: &mut Value) -> Vec<Value>;
    async fn hook_cancel_op(
        &self,
        workspace_id: &WorkspaceId,
        hook_id: &HookId,
        caller: Option<&AgentId>,
    ) -> Result<Value>;
    async fn cancel_active_hook(
        &self,
        hook: Hook,
        settlement: CancelSettlement<'_>,
    ) -> Result<Hook>;
    async fn cancel_workspace_hooks(
        &self,
        workspace_id: &WorkspaceId,
    ) -> BTreeMap<AgentId, Vec<(String, HookId)>>;
    async fn cancel_agent_hooks(&self, agent_id: &AgentId);
    async fn abort_workspace_hook_tasks(&self, workspace_id: &WorkspaceId);
    async fn hook_run_now_op(&self, workspace_id: &WorkspaceId, hook_id: &HookId) -> Result<Value>;
    async fn reconcile_hook_jobs(&self) -> Result<u64>;
    #[cfg(test)]
    fn hook_run_in_flight(&self, hook_id: &HookId) -> bool;
    fn abort_hook_run(&self, hook_id: &HookId);
    async fn run_hook_job(&self, hook_id: &HookId) -> Result<JobNext>;
    async fn run_active_hook(&self, hook: Hook) -> Result<JobNext>;
    async fn redeliver_hook_wakes(&self, written_before: OffsetDateTime) -> Result<usize>;
    async fn execute_hook_run(&self, hook: &mut Hook) -> Result<Option<Duration>>;
    async fn hook_store_retry<T, F, Fut>(
        &self,
        hook_id: &HookId,
        step: &'static str,
        op: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>;
    async fn evict_hook_after_store_error(&self, hook: &mut Hook, cause: &Error) -> Result<()>;
    async fn expire_hook(&self, hook: &mut Hook) -> Result<()>;
    fn expiry_wake(&self, hook: &Hook) -> HookWake;
    fn run_at_fired_wake(&self, hook: &Hook) -> HookWake;
    async fn finish_expiry(&self, hook: &Hook, wake: &HookWake);
    async fn resettle_owner_after_hook_terminal(&self, hook: &Hook);
    fn hook_wake(&self, hook: &Hook, message: &str, reason: &str) -> HookWake;
    async fn deliver_hook_wakes(&self, hook: &Hook, wakes: &[HookWake]);
    async fn hook_wake_is_durable(&self, agent_id: &AgentId, id: &str) -> bool;
    async fn emit_hook_event(&self, event_type: &str, hook: &Hook, next_run_at: Option<String>);
}

impl HookServicesExt for Services {
    /// Whether a hook's owning session is a sub-agent
    /// (`parent_agent_id.is_some() || is_background`) — the same derivation
    /// the session's `workspace_api` bridge captures at spawn, so a
    /// sub-agent-owned hook gets the same `ws.app.question.*` gate. A
    /// missing/unreadable session falls back to `false`: the dispatch host
    /// still requires a live turn registry for `question.ask`, so nothing is
    /// exposed by treating an orphan as top-level.
    async fn hook_owner_is_sub_agent(&self, agent_id: &AgentId) -> bool {
        match self.store().get_agent_session_summary(agent_id).await {
            Ok(session) => session.parent_agent_id.is_some() || session.is_background,
            Err(_) => false,
        }
    }

    /// `hook.schedule`: validate, run the script once immediately (a real run
    /// — a dispatch wakes the owner and, for a one-shot hook, never persists
    /// a schedule; a perpetual hook persists and schedules anyway; a failure
    /// rejects the call), then persist the hook and spawn its scheduler task.
    /// Rejected outright when `agentFeatures.backgroundHooks` is off (services
    /// layer defense in depth behind the MCP dispatch deny); already-active
    /// hooks are unaffected by the toggle and run to their terminal state/TTL.
    async fn hook_schedule_op(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        params: &Value,
    ) -> Result<Value> {
        if HOOK_EVAL_DEPTH.try_with(|depth| *depth).unwrap_or(0) >= MAX_HOOK_EVAL_DEPTH {
            return Err(Error::InvalidParams(
                "hook.schedule: nested hook validation limit reached; a hook may validate \
                 one replacement, but that validation must not schedule another hook"
                    .into(),
            ));
        }
        let agent_features = hook_agent_features(self.effective_settings().agent_features);
        if !agent_features.background_hooks {
            return Err(Error::InvalidParams(
                "hook.schedule: disabled in settings (agentFeatures.backgroundHooks = false)"
                    .into(),
            ));
        }
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::InvalidParams("hook.schedule: `name` is required".into()))?;
        if name.chars().count() > MAX_HOOK_NAME_LEN {
            return Err(Error::InvalidParams(format!(
                "hook.schedule: `name` must be at most {MAX_HOOK_NAME_LEN} characters"
            )));
        }
        let code = params
            .get("code")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| Error::InvalidParams("hook.schedule: `code` is required".into()))?;
        // Exactly one of `delayMs` | `cron` | `runAt` (spec: schedule kinds).
        let kind = parse_schedule_kind(params)?;
        // Perpetual hooks survive a dispatch; omitted defaults to one-shot.
        // A `runAt` hook fires once by definition — `perpetual` is rejected.
        let perpetual = params
            .get("perpetual")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if perpetual && matches!(kind, ScheduleKind::RunAt(_)) {
            return Err(Error::InvalidParams(
                "hook.schedule: `perpetual` cannot be combined with `runAt` — a runAt hook \
                 fires exactly once"
                    .into(),
            ));
        }
        // TTL per kind: `delayMs` keeps the 24-hour clamp, `cron` lifts it
        // to 7 days, and `runAt` implies its own expiry (the fire time +
        // 1h grace) — an explicit `ttlMs` is rejected there.
        let ttl_ms = params.get("ttlMs").and_then(Value::as_i64);
        let ttl_ms = match &kind {
            ScheduleKind::Delay(_) => Some(clamp_ttl_ms(ttl_ms)),
            ScheduleKind::Cron(_) => Some(clamp_cron_ttl_ms(ttl_ms)),
            ScheduleKind::RunAt(_) => {
                if params.get("ttlMs").is_some() {
                    return Err(Error::InvalidParams(
                        "hook.schedule: `ttlMs` cannot be combined with `runAt` — the hook \
                         expires 1 hour after its fire time"
                            .into(),
                    ));
                }
                None
            }
        };
        // Per-agent cap on active hooks (`[hooks] maxPerAgent`).
        let cap = self.feature_hooks_max_per_agent() as usize;
        let active = self
            .store()
            .list_hooks_by_agent(agent_id)
            .await?
            .into_iter()
            .filter(|h| matches!(h.state, HookState::Scheduled | HookState::Running))
            .count();
        if active >= cap {
            return Err(Error::InvalidParams(format!(
                "hook.schedule: agent already has {active} active hooks (max {cap})"
            )));
        }

        // expiresAt: for `delayMs`/`cron` it counts from creation (one
        // instant feeds both fields); for `runAt` it is the fire time + the
        // grace window.
        let created = OffsetDateTime::now_utc();
        let created_at = created.format(&Rfc3339).unwrap_or_else(|_| now_iso());
        let expires_at = match (&kind, ttl_ms) {
            (ScheduleKind::RunAt(at), _) => {
                let fire = OffsetDateTime::parse(at, &Rfc3339)
                    .map_err(|e| Error::Internal(format!("parse validated runAt: {e}")))?;
                // Overflow rejected by parse_schedule_kind; checked here too
                // so a boundary timestamp can never panic.
                fire.checked_add(time::Duration::milliseconds(RUN_AT_GRACE_MS))
                    .ok_or_else(|| {
                        Error::InvalidParams(
                            "hook.schedule: `runAt` is too far in the future".into(),
                        )
                    })?
                    .format(&Rfc3339)
                    .unwrap_or_default()
            }
            (_, ttl_ms) => (created + time::Duration::milliseconds(ttl_ms.unwrap_or_default()))
                .format(&Rfc3339)
                .unwrap_or_default(),
        };
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: workspace_id.clone(),
            agent_id: agent_id.clone(),
            name: name.to_string(),
            code: code.to_string(),
            delay_ms: kind.delay_ms(),
            cron: kind.cron(),
            run_at: kind.run_at(),
            state: HookState::Running,
            created_at,
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(expires_at),
            perpetual,
            dispatch_count: 0,
        };

        // Validation run (spec decision 4): a REAL run, before anything
        // persists. Failure rejects the schedule (nothing is persisted and no
        // lifecycle event fires — the error surfaces on the call itself); a
        // dispatch wakes the owner immediately and the hook never schedules.
        // The run must also end before the calling eval's deadline, or the
        // call times out with nothing persisted (intent-hq/intent#10618):
        // stopped by that shorter budget, the hook still schedules.
        let hook_timeout = self.feature_hook_eval_timeout();
        let call_budget = params
            .get(intent_core::HOOK_VALIDATION_BUDGET_PARAM)
            .and_then(Value::as_u64)
            .map(Duration::from_millis)
            .filter(|budget| *budget < hook_timeout);
        // Too little time to even compile the script: an engine timeout
        // would hide a syntax error behind `firstRunTimedOut`.
        if let Some(budget) = call_budget.filter(|b| *b < MIN_FIRST_RUN_BUDGET) {
            return Err(Error::InvalidParams(format!(
                "hook.schedule: only {} ms of this call's budget is left for the first run \
                 (at least {} ms is needed); schedule the hook in a new workspace_api call",
                budget.as_millis(),
                MIN_FIRST_RUN_BUDGET.as_millis()
            )));
        }
        let api: Arc<dyn WorkspaceApi> = Arc::new(self.clone());
        let is_sub_agent = self.hook_owner_is_sub_agent(agent_id).await;
        let outcome = run_hook_script(
            api,
            &hook,
            call_budget.unwrap_or(hook_timeout),
            &agent_features,
            is_sub_agent,
            (HOOK_EVAL_DEPTH.try_with(|depth| *depth).unwrap_or(0) > 0)
                .then(|| self.feature_delivery_tasks().cancellation_flag()),
        )
        .await;
        let first_run_timed_out = matches!(
            (&outcome, call_budget),
            (
                RunOutcome::Failed {
                    timed_out: true,
                    ..
                },
                Some(_)
            )
        );
        let outcome = match (outcome, call_budget) {
            (
                RunOutcome::Failed {
                    timed_out: true, ..
                },
                Some(budget),
            ) => RunOutcome::Continue {
                logs: None,
                state: StateUpdate::Keep,
                exec_error: Some(format!(
                    "first run stopped after {} ms so ws.hook.schedule could return within its \
                     workspace_api call budget; the hook is scheduled and later runs get the \
                     full {} s budget",
                    budget.as_millis(),
                    hook_timeout.as_secs()
                )),
            },
            (outcome, _) => outcome,
        };
        // A failed validation has no durable outcome or notification to own.
        // Preserve its original error, including pre-closed JS cancellation.
        if matches!(outcome, RunOutcome::Failed { .. } | RunOutcome::Interrupted) {
            return self.commit_hook_validation(hook, kind, outcome).await;
        }
        // Inline validation may be running inside a parent's cancellable JS
        // evaluation. Transfer the outcome before the first durable write so
        // cancelling that parent cannot discard a committed child notification.
        let services = self.clone();
        let (finished, result) = tokio::sync::oneshot::channel();
        self.feature_delivery_tasks()
            .spawn_draining(async move {
                let outcome = intent_services::feature_api::workspace_mutations::boxed(
                    services.commit_hook_validation(hook, kind, outcome),
                )
                .await;
                let _ = finished.send(outcome);
            })
            .ok_or_else(|| Error::Internal("daemon is shutting down".into()))?;
        let committed = result
            .await
            .map_err(|_| Error::Internal("hook validation commit task failed".into()))?;
        committed.map(|mut value| {
            if first_run_timed_out {
                value["firstRunTimedOut"] = Value::Bool(true);
            }
            value
        })
    }

    async fn commit_hook_validation(
        &self,
        hook: Hook,
        kind: ScheduleKind,
        outcome: RunOutcome,
    ) -> Result<Value> {
        let workspace_id = &hook.workspace_id.clone();
        let _mutation = self.feature_workspace_mutations().enter(workspace_id)?;
        self.store().get_workspace(workspace_id).await?;
        match outcome {
            RunOutcome::Failed { error, .. } => Err(Error::InvalidParams(format!(
                "hook.schedule: first run failed: {error}"
            ))),
            RunOutcome::Interrupted => Err(Error::ShuttingDown),
            RunOutcome::Dispatch {
                message,
                logs,
                state,
                exec_error,
            } => {
                let mut hook = hook;
                hook.last_run_at = Some(now_iso());
                hook.run_count = 1;
                hook.last_logs = logs;
                hook.last_error = exec_error;
                state.apply(&mut hook);
                hook.dispatch_count = 1;
                let message = with_wake_logs(&message, hook.last_logs.as_deref());
                // Perpetual (spec decision 4b): a dispatching validation run
                // wakes the owner AND persists the ACTIVE schedule — unlike
                // one-shot, where the hook never schedules.
                if hook.perpetual {
                    // In-flight-run-at-expiry parity: a validation run can
                    // outlive a short TTL, so a dispatch landing at/after
                    // `expiresAt` must expire the hook instead of persisting
                    // a re-armed active schedule — matching the run's
                    // dispatch path, which resolves this exact race the same
                    // way. The dispatch still wins (the owner is woken below
                    // regardless).
                    let expired = is_expired(hook.expires_at.as_deref(), self.hook_clock_skew_ms());
                    hook.state = if expired {
                        HookState::Expired
                    } else {
                        HookState::Scheduled
                    };
                    hook.next_run_at = if expired {
                        None
                    } else {
                        Some(kind_next_fire(&kind)?.0)
                    };
                    // The wakes go in the outbox with the row: a crash before
                    // the delivery below loses neither.
                    let dispatch_wake = self.hook_wake(&hook, &message, "dispatched");
                    let expiry_wake = expired.then(|| self.expiry_wake(&hook));
                    let mut wakes = vec![dispatch_wake.clone()];
                    wakes.extend(expiry_wake.clone());
                    self.store()
                        .insert_hook_with_wakes(&hook, wakes_json(&wakes).as_deref())
                        .await?;
                    self.emit_hook_event(HOOK_RUN_COMPLETED, &hook, None).await;
                    self.deliver_hook_wakes(&hook, &[dispatch_wake]).await;
                    self.emit_hook_event(HOOK_DISPATCHED, &hook, None).await;
                    if let Some(wake) = expiry_wake {
                        self.finish_expiry(&hook, &wake).await;
                        return Ok(json!({ "hook": hook, "dispatched": true }));
                    }
                    self.emit_hook_event(HOOK_SCHEDULED, &hook, hook.next_run_at.clone())
                        .await;
                    // The insert wrote the hook's job row; this runner may
                    // be asleep past its due time.
                    self.notify_job_runner();
                    // A newly persisted active hook can promote the derived
                    // displayStatus to `in_progress` (§6.5) and raise the
                    // orthogonal `waiting` flag (§5.1).
                    self.maybe_emit_display_status_changed(workspace_id).await;
                    self.maybe_emit_waiting_changed(workspace_id).await;
                    return Ok(json!({ "hook": hook, "dispatched": true }));
                }
                hook.state = HookState::Dispatched;
                let wake = self.hook_wake(&hook, &message, "dispatched");
                self.store()
                    .insert_hook_with_wakes(
                        &hook,
                        wakes_json(std::slice::from_ref(&wake)).as_deref(),
                    )
                    .await?;
                self.emit_hook_event(HOOK_RUN_COMPLETED, &hook, None).await;
                self.deliver_hook_wakes(&hook, &[wake]).await;
                self.emit_hook_event(HOOK_DISPATCHED, &hook, None).await;
                // Hook settled terminal: recompute the derived displayStatus
                // (§6.5) and the orthogonal `waiting` flag (§5.1) —
                // best-effort, transition-only emission.
                self.maybe_emit_display_status_changed(workspace_id).await;
                self.maybe_emit_waiting_changed(workspace_id).await;
                Ok(json!({ "hook": hook, "dispatched": true }))
            }
            RunOutcome::Continue {
                logs,
                state,
                exec_error,
            } => {
                let mut hook = hook;
                hook.last_run_at = Some(now_iso());
                hook.run_count = 1;
                hook.last_logs = logs;
                hook.last_error = exec_error;
                state.apply(&mut hook);
                // A validation run that outlasts a short TTL completes
                // normally, but a continue at/after expiresAt expires
                // instead of scheduling (the in-flight-run-at-expiry rule).
                if is_expired(hook.expires_at.as_deref(), self.hook_clock_skew_ms()) {
                    hook.state = HookState::Expired;
                    let wake = self.expiry_wake(&hook);
                    self.store()
                        .insert_hook_with_wakes(
                            &hook,
                            wakes_json(std::slice::from_ref(&wake)).as_deref(),
                        )
                        .await?;
                    self.emit_hook_event(HOOK_RUN_COMPLETED, &hook, None).await;
                    self.finish_expiry(&hook, &wake).await;
                    return Ok(json!({ "hook": hook, "dispatched": false }));
                }
                hook.state = HookState::Scheduled;
                let (next, _) = kind_next_fire(&kind)?;
                hook.next_run_at = Some(next);
                // Writes the hook's job row, due at its next run.
                self.store().insert_hook(&hook).await?;
                self.emit_hook_event(HOOK_RUN_COMPLETED, &hook, hook.next_run_at.clone())
                    .await;
                self.emit_hook_event(HOOK_SCHEDULED, &hook, hook.next_run_at.clone())
                    .await;
                self.notify_job_runner();
                // A newly persisted active hook can promote the derived
                // displayStatus to `in_progress` (§6.5) and raise the
                // orthogonal `waiting` flag (§5.1).
                self.maybe_emit_display_status_changed(workspace_id).await;
                self.maybe_emit_waiting_changed(workspace_id).await;
                Ok(json!({ "hook": hook, "dispatched": false }))
            }
        }
    }

    /// `hook.list`: hooks in a workspace (optionally one agent's), oldest
    /// first, as `{ hooks: [Hook] }`. By default only ACTIVE
    /// (`scheduled`/`running`) hooks are listed, as full rows (the FE chip
    /// row reads `code` for its expanded view). With `include_retired`, the
    /// terminal rows (`dispatched`/`evicted`/`cancelled`/`expired`) are
    /// listed too, as a LIGHT projection — `code`, `lastState` and
    /// `lastLogs` omitted — so a long-lived workspace's retired history never
    /// inflates the frame (intent-hq/intent#5307); `hook.get` remains the
    /// full-row recovery path. The state filter and the projection are
    /// applied in SQL ([`Store::list_hook_rows`]), so the handler is
    /// O(rows returned) and never hydrates a retired row's blobs.
    async fn hook_list_op(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: Option<&AgentId>,
        include_retired: bool,
    ) -> Result<Value> {
        let hooks = self
            .store()
            .list_hook_rows(workspace_id, agent_id, include_retired)
            .await?;
        Ok(json!({ "hooks": hooks }))
    }

    /// Wire `hook.list`: [`Self::hook_list_op`]'s workspace rows one page at
    /// a time — `limit?` (1–200, default 100) rows and at most
    /// [`HOOK_LIST_PAGE_MAX_BYTES`] of row JSON (always at least one row; a
    /// row too big on its own drops its largest fields as `<field>Omitted` /
    /// `<field>Bytes`),
    /// oldest first, with `nextCursor` while more rows follow. The cursor is
    /// bound to the workspace and `includeRetired`.
    async fn hook_list_page_op(&self, workspace_id: &WorkspaceId, params: &Value) -> Result<Value> {
        let (include_retired, limit, cursor) = hook_list_page_params(params)?;
        let scope = json!(["hook.list", workspace_id.as_str(), include_retired]).to_string();
        let boundary = intent_core::script_lists::ScriptListOptions {
            summary: false,
            limit,
            cursor,
        }
        .boundary(&scope)
        .map_err(|_| Error::InvalidParams("hook.list: invalid or mismatched cursor".into()))?;
        let rows = self
            .store()
            .list_hook_rows_page(
                workspace_id,
                include_retired,
                boundary.as_ref().map(|(c, id)| (c.as_str(), id.as_str())),
                limit + 1,
            )
            .await?;
        let mut hooks = Vec::new();
        let mut bytes = 0usize;
        for (_, row) in &rows {
            let mut value =
                serde_json::to_value(row).map_err(|e| Error::Internal(e.to_string()))?;
            intent_services::feature_api::pagination::bound_row(
                &mut value,
                HOOK_LIST_PAGE_MAX_BYTES - 1024,
                &["hookId", "workspaceId", "agentId", "createdAt", "status"],
            );
            let len = serde_json::to_vec(&value).map_or(0, |v| v.len()) + 1;
            if hooks.len() == limit || (!hooks.is_empty() && bytes + len > HOOK_LIST_PAGE_MAX_BYTES)
            {
                break;
            }
            bytes += len;
            hooks.push(value);
        }
        let mut page = json!({ "hooks": [] });
        if hooks.len() < rows.len() {
            let created_at = &rows[hooks.len() - 1].0;
            let id = hooks[hooks.len() - 1]["hookId"]
                .as_str()
                .unwrap_or_default();
            page["nextCursor"] = json!(intent_core::script_lists::cursor(&scope, created_at, id));
        }
        page["hooks"] = Value::Array(hooks);
        Ok(page)
    }

    /// `hook.get` (MCP-only): one hook row by id — the full row including
    /// `code`, for active AND terminal (retired) hooks, so an agent can
    /// recover a retired hook's script to re-arm it. A hook belonging to
    /// another workspace reads as `NotFound` (mirrors `hook.cancel` /
    /// `hook.runNow`), so hooks are never readable across workspaces.
    async fn hook_get_op(&self, workspace_id: &WorkspaceId, hook_id: &HookId) -> Result<Value> {
        let hook = self.store().get_hook(hook_id).await?;
        if &hook.workspace_id != workspace_id {
            return Err(Error::NotFound(format!("hook {} not found", hook_id.0)));
        }
        Ok(json!(hook))
    }

    /// Light metadata for `agent_id`'s ACTIVE (`scheduled`/`running`) hooks —
    /// the idle-visibility `waitingOnHooks` payload: one
    /// `{ hookId, name, nextRunAt?, expiresAt? }` object per active hook,
    /// oldest first (no code/lastState/logs — payloads stay light). Empty when
    /// the agent owns no active hook; a store failure is logged and reads as
    /// empty (visibility is best-effort and must never block an idle emit or
    /// wake delivery).
    async fn active_hooks_for_agent(&self, agent_id: &AgentId) -> Vec<Value> {
        let hooks = match self.store().active_hook_metadata_by_agent(agent_id).await {
            Ok(hooks) => hooks,
            Err(e) => {
                tracing::warn!(
                    agent = %agent_id.0,
                    error = %e,
                    "active-hooks lookup failed; waitingOnHooks reads as empty"
                );
                return Vec::new();
            }
        };
        hooks.into_iter().map(waiting_on_hooks_entry).collect()
    }

    /// Workspace-batched variant of
    /// [`active_hooks_for_agent`](Self::active_hooks_for_agent) for
    /// `agent.list`: one store query for the whole workspace, grouped by
    /// owning agent id (agents with no active hook are absent). A store
    /// failure is logged and reads as empty, same as the per-agent lookup.
    async fn active_hooks_by_agent(
        &self,
        workspace_id: &WorkspaceId,
    ) -> HashMap<String, Vec<Value>> {
        let hooks = match self
            .store()
            .active_hook_metadata_by_workspace(workspace_id)
            .await
        {
            Ok(hooks) => hooks,
            Err(e) => {
                tracing::warn!(
                    workspace = %workspace_id.0,
                    error = %e,
                    "active-hooks workspace lookup failed; waitingOnHooks reads as empty"
                );
                return HashMap::new();
            }
        };
        let mut by_agent: HashMap<String, Vec<Value>> = HashMap::new();
        for h in hooks {
            let agent = h.agent_id.0.clone();
            by_agent
                .entry(agent)
                .or_default()
                .push(waiting_on_hooks_entry(h));
        }
        by_agent
    }

    /// Stamp `waitingOnHooks` onto an `agent:idle`-style event `data` object
    /// when `agent_id` owns at least one active hook (the field is omitted —
    /// never `[]` — otherwise, and an existing stamp is left untouched).
    /// Returns the stamped list (empty when nothing was stamped and no stamp
    /// was present).
    async fn annotate_waiting_on_hooks(&self, agent_id: &AgentId, data: &mut Value) -> Vec<Value> {
        if let Some(existing) = data.get("waitingOnHooks").and_then(Value::as_array) {
            return existing.clone();
        }
        let hooks = self.active_hooks_for_agent(agent_id).await;
        if !hooks.is_empty() {
            if let Some(obj) = data.as_object_mut() {
                obj.insert("waitingOnHooks".to_string(), Value::Array(hooks.clone()));
            }
        }
        hooks
    }

    /// `hook.cancel`: stop an active hook's task, mark it cancelled, and emit
    /// `hook:cancelled`. `caller` is the cancelling agent (MCP): hooks are
    /// agent-owned, so a non-owner is rejected and an owner cancel delivers
    /// no self-wake. The FE path (`caller = None`) cancels any hook and
    /// additionally wakes the owning agent with a notice.
    async fn hook_cancel_op(
        &self,
        workspace_id: &WorkspaceId,
        hook_id: &HookId,
        caller: Option<&AgentId>,
    ) -> Result<Value> {
        let hook = self.store().get_hook(hook_id).await?;
        if &hook.workspace_id != workspace_id {
            return Err(Error::NotFound(format!("hook {} not found", hook_id.0)));
        }
        if let Some(caller) = caller {
            if caller != &hook.agent_id {
                return Err(Error::InvalidParams(format!(
                    "hook.cancel: hook {} is owned by agent {} — you can only cancel your own hooks",
                    hook_id.0, hook.agent_id.0
                )));
            }
        }
        if !matches!(hook.state, HookState::Scheduled | HookState::Running) {
            return Err(Error::InvalidParams(format!(
                "hook.cancel: hook {} is not active",
                hook_id.0
            )));
        }
        // FE-cancel (no agent caller) wakes the owner with a notice;
        // owner-side cancel delivers no wake.
        let notice = caller.is_none().then(|| {
            intent_services::feature_api::harness::latest_hook_framing()
                .hook_cancelled_from_app_notice()
        });
        let settlement = match notice.as_deref() {
            Some(notice) => CancelSettlement::Notify(notice),
            None => CancelSettlement::Resettle,
        };
        let hook = self.cancel_active_hook(hook, settlement).await?;
        Ok(json!({ "ok": true, "hook": hook }))
    }

    /// Core cancel transition shared by [`Services::hook_cancel_op`](crate::hook_manager::HookServicesExt::hook_cancel_op) and the
    /// archive / retire sweeps ([`Services::cancel_workspace_hooks`](crate::hook_manager::HookServicesExt::cancel_workspace_hooks),
    /// [`Services::cancel_agent_hooks`](crate::hook_manager::HookServicesExt::cancel_agent_hooks)): one guarded store write
    /// ([`intent_store::Store::cancel_hook`]) persists `cancelled`, clears
    /// `nextRunAt` and deletes the hook's job row, so a run in flight on any
    /// process fails its next state write and never dispatches; a run in
    /// this process is also stopped at once. Then `hook:cancelled` is
    /// emitted. How the owner's deferred completion watches settle is the
    /// caller's [`CancelSettlement`] choice (an app cancel's notice goes in
    /// the hook's wake outbox with the state). `InvalidParams` when the hook
    /// is no longer active (it ended or was cancelled meanwhile).
    async fn cancel_active_hook(
        &self,
        mut hook: Hook,
        settlement: CancelSettlement<'_>,
    ) -> Result<Hook> {
        hook.state = HookState::Cancelled;
        hook.next_run_at = None;
        let wakes = match settlement {
            CancelSettlement::Notify(notice) => vec![self.hook_wake(&hook, notice, "cancelled")],
            CancelSettlement::Resettle | CancelSettlement::Deferred => Vec::new(),
        };
        let cancelled = self
            .store()
            .cancel_hook(&hook.hook_id, wakes_json(&wakes).as_deref())
            .await?;
        if !cancelled {
            // A run that ended the hook first (dispatch, eviction, expiry)
            // is left to finish its tail: its event and its owner's wake.
            return Err(Error::InvalidParams(format!(
                "hook.cancel: hook {} is not active",
                hook.hook_id.0
            )));
        }
        self.abort_hook_run(&hook.hook_id);
        self.emit_hook_event(HOOK_CANCELLED, &hook, None).await;
        match settlement {
            CancelSettlement::Notify(_) => self.deliver_hook_wakes(&hook, &wakes).await,
            CancelSettlement::Resettle => self.resettle_owner_after_hook_terminal(&hook).await,
            CancelSettlement::Deferred => {}
        }
        // The last active hook settling can demote the derived displayStatus
        // (§6.5) and drop the orthogonal `waiting` flag (§5.1) —
        // best-effort, transition-only emission.
        self.maybe_emit_display_status_changed(&hook.workspace_id)
            .await;
        self.maybe_emit_waiting_changed(&hook.workspace_id).await;
        Ok(hook)
    }

    /// Archive sweep (`workspace.archive`): cancel every ACTIVE
    /// (`scheduled`/`running`) hook in the workspace through the shared
    /// cancel transition ([`Services::cancel_active_hook`](crate::hook_manager::HookServicesExt::cancel_active_hook)) — task aborted,
    /// state persisted to `cancelled`, `hook:cancelled` emitted, waiting
    /// recomputed (§5.1). Each cancel is SILENT (no per-hook wake) and
    /// DEFERRED ([`CancelSettlement::Deferred`]: no per-item completion
    /// backstop either): the cancelled hooks are returned grouped by owner
    /// as `(name, hook_id)` pairs, and the archive tail
    /// ([`intent_services::feature_api::Services::notify_owners_of_archived_watches`]) folds them
    /// with the swept PR monitors into ONE consolidated notice per agent and
    /// only THEN runs the backstop — so a completion watch deferred on a
    /// monitoring-idle owner sees the queued notice and stays armed, exactly
    /// as it did behind the retired per-item wakes.
    /// Terminal hooks (`dispatched`/`evicted`/`cancelled`/`expired`) are
    /// untouched, and unarchive does NOT resurrect cancelled hooks — the
    /// notice tells the owner to reschedule if the condition still matters.
    /// Best-effort per hook: a store failure is logged and the sweep moves
    /// on — archiving must not fail because one hook row would not update.
    async fn cancel_workspace_hooks(
        &self,
        workspace_id: &WorkspaceId,
    ) -> BTreeMap<AgentId, Vec<(String, HookId)>> {
        let mut cancelled: BTreeMap<AgentId, Vec<(String, HookId)>> = BTreeMap::new();
        let hooks = match self.store().list_hooks_by_workspace(workspace_id).await {
            Ok(hooks) => hooks,
            Err(e) => {
                tracing::warn!(
                    workspace = %workspace_id.0,
                    error = %e,
                    "archive hook sweep: hook list failed; skipping"
                );
                return cancelled;
            }
        };
        for hook in hooks {
            if !matches!(hook.state, HookState::Scheduled | HookState::Running) {
                continue;
            }
            let hook_id = hook.hook_id.clone();
            match self
                .cancel_active_hook(hook, CancelSettlement::Deferred)
                .await
            {
                Ok(hook) => cancelled
                    .entry(hook.agent_id)
                    .or_default()
                    .push((hook.name, hook.hook_id)),
                Err(e) => {
                    tracing::warn!(
                        workspace = %workspace_id.0,
                        hook = %hook_id.0,
                        error = %e,
                        "archive hook sweep: cancel failed; continuing"
                    );
                }
            }
        }
        cancelled
    }

    /// Retire sweep (`ws.agent.retire`): cancel every ACTIVE
    /// (`scheduled`/`running`) hook owned by the retiring agent through the
    /// shared cancel transition ([`Services::cancel_active_hook`](crate::hook_manager::HookServicesExt::cancel_active_hook)) — task
    /// aborted, state persisted to `cancelled`, `nextRunAt` cleared,
    /// `hook:cancelled` emitted, waiting recomputed (§5.1). NO wake notice:
    /// the owner retired itself and is inert, so parking a notice in its
    /// queue is noise (the backstop in `cancel_active_hook` settles any
    /// deferred watches directly). Restore does NOT resurrect cancelled
    /// hooks (mirrors the unarchive precedent) — the agent re-registers if
    /// the condition still matters. Best-effort per hook: a store failure
    /// is logged and the sweep moves on — retiring must not fail because
    /// one hook row would not update.
    async fn cancel_agent_hooks(&self, agent_id: &AgentId) {
        let hooks = match self.store().list_hooks_by_agent(agent_id).await {
            Ok(hooks) => hooks,
            Err(e) => {
                tracing::warn!(
                    agent = %agent_id.0,
                    error = %e,
                    "retire hook sweep: hook list failed; skipping"
                );
                return;
            }
        };
        for hook in hooks {
            if !matches!(hook.state, HookState::Scheduled | HookState::Running) {
                continue;
            }
            let hook_id = hook.hook_id.clone();
            if let Err(e) = self
                .cancel_active_hook(hook, CancelSettlement::Resettle)
                .await
            {
                tracing::warn!(
                    agent = %agent_id.0,
                    hook = %hook_id.0,
                    error = %e,
                    "retire hook sweep: cancel failed; continuing"
                );
            }
        }
    }

    /// Delete teardown (`workspace.delete`): delete the job rows of the
    /// workspace's hooks and stop their runs in flight in this process. The
    /// store cascade then drops the hook rows; a row this misses goes at its
    /// next run (the re-read finds the hook gone) or at the next reconcile.
    /// Must run BEFORE the cascade
    /// so the rows are still listable. Best-effort: a list failure is logged
    /// and skipped.
    async fn abort_workspace_hook_tasks(&self, workspace_id: &WorkspaceId) {
        let hooks = match self.store().list_hooks_by_workspace(workspace_id).await {
            Ok(hooks) => hooks,
            Err(e) => {
                tracing::warn!(
                    workspace = %workspace_id.0,
                    error = %e,
                    "delete hook sweep: hook list failed; runs stop at their next write"
                );
                return;
            }
        };
        for hook in hooks {
            // The cascade deletes the hook without a terminal write, so drop
            // its job row here rather than leave a run due for a missing hook
            // (that run would only remove the row; the reconcile prunes it too).
            if let Err(e) = self.store().drop_hook_job(&hook.hook_id).await {
                tracing::warn!(
                    hook = %hook.hook_id.0,
                    error = %e,
                    "delete hook sweep: job row delete failed; the reconcile prunes it"
                );
            }
            self.abort_hook_run(&hook.hook_id);
        }
    }

    /// `hook.runNow`: make an active hook's job row due now
    /// ([`Services::wake_job`]), so the runner runs it at once (and its next
    /// run is timed from this one). A run in flight finishes first and the
    /// hook runs again right after it. On a `runAt` hook the triggered run IS
    /// the one-shot fire — the hook fires early and retires whether or not it
    /// dispatched ([`Services::execute_hook_run`](crate::hook_manager::HookServicesExt::execute_hook_run) treats any `runAt` run as
    /// terminal), so the one-shot contract is honored over the timestamp.
    async fn hook_run_now_op(&self, workspace_id: &WorkspaceId, hook_id: &HookId) -> Result<Value> {
        let hook = self.store().get_hook(hook_id).await?;
        if &hook.workspace_id != workspace_id {
            return Err(Error::NotFound(format!("hook {} not found", hook_id.0)));
        }
        if !matches!(hook.state, HookState::Scheduled | HookState::Running) {
            return Err(Error::InvalidParams(format!(
                "hook.runNow: hook {} is not active",
                hook_id.0
            )));
        }
        // An active hook without a row (from before hooks were jobs, until
        // the first reconcile) gets its row from the reconcile, then runs.
        if !self.wake_job(HOOK_JOB_KIND, &hook_id.0).await?
            && (self.reconcile_hook_jobs().await? == 0
                || !self.wake_job(HOOK_JOB_KIND, &hook_id.0).await?)
        {
            return Err(Error::Internal(format!(
                "hook.runNow: hook {} has no scheduled run",
                hook_id.0
            )));
        }
        Ok(json!({ "ok": true, "hookId": hook_id }))
    }

    /// Repairs the hook job rows (the `hook` kind of `jobs.reconcile-keyed`)
    /// at once: rows for active hooks that have none (an import), none for
    /// gone ones. Resolves to the rows inserted.
    async fn reconcile_hook_jobs(&self) -> Result<u64> {
        let changed = self.store().reconcile_keyed_jobs(&HOOK_KEYED_KIND).await?;
        if changed.inserted > 0 {
            self.notify_job_runner();
        }
        Ok(changed.inserted)
    }

    /// Whether a run of `hook_id` is in flight in this process.
    #[cfg(test)]
    fn hook_run_in_flight(&self, hook_id: &HookId) -> bool {
        self.runtime()
            .hook_tasks
            .lock()
            .unwrap()
            .contains_key(hook_id)
    }

    /// Stop `hook_id`'s run in flight in this process, if any; it records
    /// nothing more (its hook was cancelled or deleted).
    fn abort_hook_run(&self, hook_id: &HookId) {
        let stop = self.runtime().hook_tasks.lock().unwrap().remove(hook_id);
        if let Some(stop) = stop {
            stop.notify_one();
        }
    }

    /// One run of the `hook` job keyed `hook_id`
    /// ([`crate::hook_jobs::HookRunJob`]), under its job lease. The hook is
    /// re-read first: gone or no longer active, the row goes
    /// ([`JobNext::Remove`]). An owner that is gone (deleted or retired, the
    /// retire sweep missed by a crash) cancels it silently; a passed
    /// `expiresAt` expires it (owner woken). Otherwise the run executes and
    /// the row is due again at the kind's next fire, capped at `expiresAt`,
    /// so the expiry is itself a run. A store error past the retries evicts
    /// the hook; a run cut short by shutdown fails, so the row stays and the
    /// run is retried (the row stays `running`, which the next run claims).
    ///
    /// The run stays inside the job's run (under its lease and write guard),
    /// so a shutdown that releases the lease also drops the run: no other
    /// process can run the hook while this one still does. Its owner wakes
    /// are durable before delivery (the outbox), so a run dropped mid-way
    /// loses none ([`Services::deliver_hook_wakes`](crate::hook_manager::HookServicesExt::deliver_hook_wakes)).
    async fn run_hook_job(&self, hook_id: &HookId) -> Result<JobNext> {
        let read = self
            .hook_store_retry(hook_id, "get_hook", || self.store().get_hook(hook_id))
            .await;
        let hook = match read {
            Ok(hook) if matches!(hook.state, HookState::Scheduled | HookState::Running) => hook,
            Ok(_) | Err(Error::NotFound(_)) => return Ok(JobNext::Remove),
            Err(e) => return Err(e),
        };
        self.run_active_hook(hook).await
    }

    /// [`Self::run_hook_job`] past its re-read: `hook` was active.
    async fn run_active_hook(&self, mut hook: Hook) -> Result<JobNext> {
        let hook_id = &hook.hook_id.clone();
        let owner_gone = match self.store().get_agent_session_summary(&hook.agent_id).await {
            Ok(session) => session.status == AgentStatus::Deleted || session.retired_at.is_some(),
            Err(Error::NotFound(_)) => true,
            Err(e) => return Err(e),
        };
        if owner_gone {
            let hook_id = hook.hook_id.clone();
            if let Err(e) = self
                .cancel_active_hook(hook, CancelSettlement::Deferred)
                .await
            {
                tracing::debug!(hook = %hook_id.0, error = %e, "owner-gone hook cancel skipped");
            }
            return Ok(JobNext::Remove);
        }
        if is_expired(hook.expires_at.as_deref(), self.hook_clock_skew_ms()) {
            let expired = self.expire_hook(&mut hook).await;
            return retry_if_transient(hook_id, expired);
        }
        let stop = Arc::new(tokio::sync::Notify::new());
        self.runtime()
            .hook_tasks
            .lock()
            .unwrap()
            .insert(hook_id.clone(), Arc::clone(&stop));
        let outcome = tokio::select! {
            biased;
            () = stop.notified() => Ok(None),
            outcome = self.execute_hook_run(&mut hook) => outcome,
        };
        {
            let mut runs = self.runtime().hook_tasks.lock().unwrap();
            if runs.get(hook_id).is_some_and(|s| Arc::ptr_eq(s, &stop)) {
                runs.remove(hook_id);
            }
        }
        match outcome {
            Ok(Some(next)) => {
                let to_expiry =
                    time_to_expiry(hook.expires_at.as_deref(), self.hook_clock_skew_ms());
                Ok(JobNext::After(to_expiry.map_or(next, |d| next.min(d))))
            }
            Ok(None) => Ok(JobNext::Remove),
            Err(Error::ShuttingDown) => Err(Error::ShuttingDown),
            Err(e) => {
                let evicted = self.evict_hook_after_store_error(&mut hook, &e).await;
                retry_if_transient(hook_id, evicted)
            }
        }
    }

    /// Delivers the wakes left in hooks' outboxes ([`HookWake`]) that were
    /// written before `written_before` (a crash between a hook's state write
    /// and its delivery, or a delivery refused by shutdown). Each wake has a
    /// deterministic id, so one already queued or in the owner's history is
    /// not delivered again. Resolves to the wakes delivered.
    async fn redeliver_hook_wakes(&self, written_before: OffsetDateTime) -> Result<usize> {
        let mut delivered = 0;
        for pending in self.store().hook_pending_wakes().await? {
            let wakes: Vec<HookWake> = match serde_json::from_str(&pending.wakes) {
                Ok(wakes) => wakes,
                Err(e) => {
                    tracing::warn!(hook = %pending.hook_id.0, error = %e, "dropping a malformed hook wake outbox");
                    let ids: Vec<String> = serde_json::from_str::<Value>(&pending.wakes)
                        .ok()
                        .and_then(|v| v.as_array().cloned())
                        .unwrap_or_default()
                        .iter()
                        .filter_map(|w| w["id"].as_str().map(str::to_owned))
                        .collect();
                    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
                    self.store()
                        .clear_hook_wakes(&pending.hook_id, &refs)
                        .await?;
                    continue;
                }
            };
            let due: Vec<HookWake> = wakes
                .into_iter()
                .filter(|w| {
                    OffsetDateTime::parse(&w.written_at, &Rfc3339)
                        .map_or(true, |at| at < written_before)
                })
                .collect();
            if due.is_empty() {
                continue;
            }
            let hook = match self.store().get_hook(&pending.hook_id).await {
                Ok(hook) => hook,
                Err(Error::NotFound(_)) => continue,
                Err(e) => return Err(e),
            };
            delivered += due.len();
            self.deliver_hook_wakes(&hook, &due).await;
        }
        Ok(delivered)
    }

    /// One run of `hook`'s script. Returns `Ok(Some(sleep))` when the hook
    /// stays active (the script continued, or a perpetual hook dispatched,
    /// and the hook was rescheduled — `sleep` is the wait its kind computed),
    /// `Ok(None)` when it is no longer active (dispatched, evicted, expired,
    /// a one-shot `runAt` fire, or cancelled meanwhile), and
    /// `Err(ShuttingDown)` when shutdown cut the run short before any
    /// outcome committed (the row stays `running` for the next run).
    ///
    /// Every state write is guarded by the hook still being active
    /// ([`intent_store::Store::claim_hook_run`], `reschedule_hook`,
    /// `finish_hook`): once a cancel landed (on any process) the run stops
    /// at its next write, emits nothing more and wakes nobody. A write that
    /// wakes the owner carries the wakes into the hook's outbox.
    async fn execute_hook_run(&self, hook: &mut Hook) -> Result<Option<Duration>> {
        // Every store step below goes through `hook_store_retry` (a
        // transient store/pool error must not evict a healthy hook —
        // intent-hq/intent#5035). The closures capture plain references so
        // the in-memory hook stays mutable between steps.
        let store = &self.store();
        let hook_id = hook.hook_id.clone();
        let id = &hook_id;
        let claimed = self
            .hook_store_retry(id, "update_hook_state(running)", move || {
                store.claim_hook_run(id)
            })
            .await?;
        if !claimed {
            return Ok(None);
        }
        hook.state = HookState::Running;
        // The pre-run steps above may have slept through retries: re-check
        // the deadline, so a script never starts at/after `expiresAt`.
        if is_expired(hook.expires_at.as_deref(), self.hook_clock_skew_ms()) {
            self.expire_hook(hook).await?;
            return Ok(None);
        }
        self.emit_hook_event(HOOK_RUN_STARTED, hook, None).await;
        let api: Arc<dyn WorkspaceApi> = Arc::new(self.clone());
        // Feature flags are read fresh per run: a hook outlives sessions and
        // daemon restarts, so the current effective `[agentFeatures]` gate is
        // the same one a newly created session's bridge would capture. The
        // owner's sub-agent status is likewise re-derived per run.
        let agent_features = hook_agent_features(self.effective_settings().agent_features);
        let is_sub_agent = self.hook_owner_is_sub_agent(&hook.agent_id).await;
        let evaluation = async {
            #[cfg(test)]
            if let Some(park) = self.feature_hook_eval_park() {
                park.pause().await;
            }
            run_hook_script(
                api,
                hook,
                self.feature_hook_eval_timeout(),
                &agent_features,
                is_sub_agent,
                Some(self.feature_delivery_tasks().cancellation_flag()),
            )
            .await
        };
        // No outcome has committed yet: leave the Running row for the next
        // run and drop evaluation on shutdown. Once selected, the outcome
        // below owns its durable handoff (the outbox) and must finish it.
        let outcome = tokio::select! {
            biased;
            () = self.feature_delivery_tasks().closed() => return Err(Error::ShuttingDown),
            outcome = evaluation => outcome,
        };
        // A non-yielding script can finish its interrupt handler in the same
        // poll that observes shutdown. Cancellation is not a failed hook run.
        if self.feature_delivery_tasks().is_closed() {
            return Err(Error::ShuttingDown);
        }
        let last_run_at = now_iso();
        // A finished run records its whole outcome (count, logs, state,
        // error, dispatch count, end and wakes) in one guarded write
        // ([`Store::record_hook_run`]): a stop that drops the run keeps all
        // of it or none, so the next run never starts from a state the count
        // has moved past.
        match outcome {
            RunOutcome::Continue {
                logs,
                state,
                exec_error,
            } => {
                // In-flight-run-at-expiry: a run already executing when the
                // TTL passes completes normally, but a continue at/after
                // `expiresAt` expires the hook instead of rescheduling it
                // (a dispatch still wins — see the Dispatch arm). A `runAt`
                // fire that continues is likewise terminal — the one-shot
                // timer has fired and there is no later tick — but retires
                // with the fired notice, not the TTL wording. A cron
                // schedule whose expression has no computable next
                // occurrence is exhausted: expire it (owner woken) rather
                // than leave the row active with no future fire.
                let expired = is_expired(hook.expires_at.as_deref(), self.hook_clock_skew_ms());
                let next = if expired || hook.run_at.is_some() {
                    None
                } else {
                    match hook_next_fire(hook) {
                        Ok(next) => Some(next),
                        Err(e) => {
                            tracing::warn!(
                                hook = %hook.hook_id.0,
                                error = %e,
                                "cron schedule exhausted; expiring hook"
                            );
                            None
                        }
                    }
                };
                let error_change = if hook.last_error == exec_error {
                    HookColumn::Keep
                } else {
                    HookColumn::from_value(exec_error.as_deref())
                };
                let Some((next_run_at, next_delay)) = next else {
                    // The hook as it stands after this run, for the wake.
                    let mut after = hook.clone();
                    after.state = HookState::Expired;
                    after.last_run_at = Some(last_run_at.clone());
                    after.next_run_at = None;
                    after.run_count += 1;
                    after.last_logs.clone_from(&logs);
                    let wake = if after.run_at.is_some() && !expired {
                        self.run_at_fired_wake(&after)
                    } else {
                        self.expiry_wake(&after)
                    };
                    let wakes = wakes_json(std::slice::from_ref(&wake));
                    let run = HookRunRecord {
                        last_run_at: &last_run_at,
                        last_logs: HookColumn::from_value(logs.as_deref()),
                        last_state: state.column(),
                        last_error: error_change,
                        dispatch_count: None,
                        end: HookRunEnd::Finish(HookState::Expired),
                        wakes: wakes.as_deref(),
                    };
                    let finished = self
                        .hook_store_retry(id, "record_hook_run", move || async move {
                            store.record_hook_run(id, &run).await
                        })
                        .await?;
                    if !finished {
                        return Ok(None);
                    }
                    state.apply(&mut after);
                    after.last_error = exec_error;
                    *hook = after;
                    self.emit_hook_event(HOOK_RUN_COMPLETED, hook, None).await;
                    self.finish_expiry(hook, &wake).await;
                    return Ok(None);
                };
                let run = HookRunRecord {
                    last_run_at: &last_run_at,
                    last_logs: HookColumn::from_value(logs.as_deref()),
                    last_state: state.column(),
                    last_error: error_change,
                    dispatch_count: None,
                    end: HookRunEnd::Reschedule {
                        next_run_at: &next_run_at,
                    },
                    wakes: None,
                };
                let rescheduled = self
                    .hook_store_retry(id, "record_hook_run", move || async move {
                        store.record_hook_run(id, &run).await
                    })
                    .await?;
                if !rescheduled {
                    return Ok(None);
                }
                state.apply(hook);
                hook.last_error = exec_error;
                hook.state = HookState::Scheduled;
                hook.last_run_at = Some(last_run_at.clone());
                hook.next_run_at = Some(next_run_at.clone());
                hook.run_count += 1;
                hook.last_logs = logs;
                self.emit_hook_event(HOOK_RUN_COMPLETED, hook, Some(next_run_at))
                    .await;
                Ok(Some(next_delay))
            }
            RunOutcome::Dispatch {
                message,
                logs,
                state,
                exec_error,
            } => {
                let error_change = if hook.last_error == exec_error {
                    HookColumn::Keep
                } else {
                    HookColumn::from_value(exec_error.as_deref())
                };
                // The wake's message and the in-memory hook reflect this run
                // before the write; the write records them together.
                let message = with_wake_logs(&message, logs.as_deref());
                let dispatched = hook.dispatch_count + 1;
                // A perpetual hook survives its own dispatch: count the fire,
                // wake the owner, then return to `scheduled`.
                // `hook:dispatched` is non-terminal here and may fire once
                // per cadence tick. In-flight-run-at-expiry: the dispatch
                // still wins (the owner is woken below regardless), but a
                // fire at/after `expiresAt` expires the hook instead of
                // rescheduling it. An exhausted cron expression (no
                // computable next occurrence) expires the same way —
                // `perpetual` is rejected for `runAt`, so re-arming only
                // ever recomputes a delay or cron cadence.
                let next = if !hook.perpetual
                    || is_expired(hook.expires_at.as_deref(), self.hook_clock_skew_ms())
                {
                    None
                } else {
                    match hook_next_fire(hook) {
                        Ok(next) => Some(next),
                        Err(e) => {
                            tracing::warn!(
                                hook = %hook.hook_id.0,
                                error = %e,
                                "cron schedule exhausted; expiring hook"
                            );
                            None
                        }
                    }
                };
                // The hook as it stands after this run, for the wakes.
                let mut after = hook.clone();
                after.last_run_at = Some(last_run_at.clone());
                after.run_count += 1;
                after.dispatch_count = dispatched;
                after.last_logs.clone_from(&logs);
                let (end_state, next_run_at, next_delay) = match (&next, hook.perpetual) {
                    (Some((at, sleep)), _) => {
                        (HookState::Scheduled, Some(at.clone()), Some(*sleep))
                    }
                    (None, true) => (HookState::Expired, None, None),
                    (None, false) => (HookState::Dispatched, None, None),
                };
                after.state = end_state;
                after.next_run_at.clone_from(&next_run_at);
                let dispatch_wake = self.hook_wake(&after, &message, "dispatched");
                let expiry_wake =
                    (end_state == HookState::Expired).then(|| self.expiry_wake(&after));
                let mut wakes = vec![dispatch_wake.clone()];
                wakes.extend(expiry_wake.clone());
                let wakes = wakes_json(&wakes);
                let end = match next_run_at.as_deref() {
                    Some(next_run_at) => HookRunEnd::Reschedule { next_run_at },
                    None => HookRunEnd::Finish(end_state),
                };
                let run = HookRunRecord {
                    last_run_at: &last_run_at,
                    last_logs: HookColumn::from_value(logs.as_deref()),
                    last_state: state.column(),
                    last_error: error_change,
                    dispatch_count: Some(dispatched),
                    end,
                    wakes: wakes.as_deref(),
                };
                let written = self
                    .hook_store_retry(id, "record_hook_run", move || async move {
                        store.record_hook_run(id, &run).await
                    })
                    .await?;
                if !written {
                    return Ok(None);
                }
                state.apply(&mut after);
                after.last_error = exec_error;
                *hook = after;
                self.emit_hook_event(HOOK_RUN_COMPLETED, hook, None).await;
                self.deliver_hook_wakes(hook, &[dispatch_wake]).await;
                self.emit_hook_event(HOOK_DISPATCHED, hook, None).await;
                if let Some(wake) = expiry_wake {
                    self.finish_expiry(hook, &wake).await;
                    return Ok(None);
                }
                if hook.state == HookState::Scheduled {
                    self.emit_hook_event(HOOK_SCHEDULED, hook, hook.next_run_at.clone())
                        .await;
                    return Ok(next_delay);
                }
                // The last active hook settling can demote the derived
                // displayStatus (§6.5) and drop the `waiting` flag (§5.1).
                self.maybe_emit_display_status_changed(&hook.workspace_id)
                    .await;
                self.maybe_emit_waiting_changed(&hook.workspace_id).await;
                Ok(None)
            }
            RunOutcome::Interrupted => {
                // A call inside the run hit shutdown: not a hook failure.
                // Reschedule to the kind's next fire (a `runAt` hook, whose
                // fire is now, re-fires), at least a floor later so a call
                // refused before the runner sees shutdown cannot spin.
                let fallback = || (next_run_at_iso(0), Duration::ZERO);
                let (mut next_run_at, mut next_delay) = if hook.run_at.is_some() {
                    fallback()
                } else {
                    hook_next_fire(hook).unwrap_or_else(|_| fallback())
                };
                if next_delay < HOOK_SHUTDOWN_RETRY_FLOOR {
                    next_delay = HOOK_SHUTDOWN_RETRY_FLOOR;
                    next_run_at = next_run_at_iso(MIN_HOOK_DELAY_MS);
                }
                let next_ref = next_run_at.as_str();
                let rescheduled = self
                    .hook_store_retry(id, "update_hook_state(scheduled)", move || {
                        store.reschedule_hook(id, next_ref, None)
                    })
                    .await?;
                if !rescheduled {
                    return Ok(None);
                }
                hook.state = HookState::Scheduled;
                hook.next_run_at = Some(next_run_at.clone());
                self.emit_hook_event(HOOK_SCHEDULED, hook, Some(next_run_at))
                    .await;
                Ok(Some(next_delay))
            }
            RunOutcome::Failed { error, logs, .. } => {
                // A timed-out/engine-failed eval dies before the capture can
                // be returned (RunLogs::Lost): leave the previous run's
                // persisted last_logs untouched rather than clobbering it.
                let mut after = hook.clone();
                if let RunLogs::Captured(ref logs) = logs {
                    after.last_logs.clone_from(logs);
                }
                after.state = HookState::Evicted;
                after.last_run_at = Some(last_run_at.clone());
                after.next_run_at = None;
                after.run_count += 1;
                after.last_error = Some(error.clone());
                let notice = intent_services::feature_api::harness::latest_hook_framing()
                    .hook_evicted_failed_run_notice(&after.name, &bound_wake_text(&error));
                let notice = match logs {
                    RunLogs::Captured(ref l) => with_wake_logs(&notice, l.as_deref()),
                    RunLogs::Lost => notice,
                };
                let wake = self.hook_wake(&after, &notice, "evicted");
                let wakes = wakes_json(std::slice::from_ref(&wake));
                // The error lands with the terminal state: a reader that
                // observes `evicted` always sees `lastError`.
                let run = HookRunRecord {
                    last_run_at: &last_run_at,
                    last_logs: match logs {
                        RunLogs::Captured(ref l) => HookColumn::from_value(l.as_deref()),
                        RunLogs::Lost => HookColumn::Keep,
                    },
                    last_state: HookColumn::Keep,
                    last_error: HookColumn::Set(&error),
                    dispatch_count: None,
                    end: HookRunEnd::Finish(HookState::Evicted),
                    wakes: wakes.as_deref(),
                };
                let finished = self
                    .hook_store_retry(id, "record_hook_run", move || async move {
                        store.record_hook_run(id, &run).await
                    })
                    .await?;
                if !finished {
                    return Ok(None);
                }
                *hook = after;
                self.emit_hook_event(HOOK_EVICTED, hook, None).await;
                self.deliver_hook_wakes(hook, &[wake]).await;
                // The last active hook settling can demote the derived
                // displayStatus (§6.5) and drop the `waiting` flag (§5.1).
                self.maybe_emit_display_status_changed(&hook.workspace_id)
                    .await;
                self.maybe_emit_waiting_changed(&hook.workspace_id).await;
                Ok(None)
            }
        }
    }

    /// Run one persistence step of a hook run, retrying a store/pool failure
    /// (`Error::Internal`) with bounded exponential backoff
    /// (intent-hq/intent#5035): up to [`HOOK_STORE_RETRY_ATTEMPTS`] attempts,
    /// sleeping `hook_store_retry_base` doubled per attempt and capped at
    /// [`HOOK_STORE_RETRY_MAX_BACKOFF`]. Only the store call is repeated —
    /// `op` must be idempotent and must not re-run the script or re-deliver
    /// a wake. A run's outcome write (`record_hook_run`) satisfies this: it
    /// keys its `run_count` bump on `last_run_at` and raises
    /// `dispatch_count` to a floor rather than incrementing it, so a retry
    /// after an error reported on an already-committed write never
    /// double-counts. Any other error (`NotFound`, …) is returned at once; when
    /// the budget is exhausted the last `Internal` error is returned annotated
    /// with the step and attempt count (so the eviction's `lastError` and
    /// notice name both), and the scheduler loop then evicts the hook.
    async fn hook_store_retry<T, F, Fut>(
        &self,
        hook_id: &HookId,
        step: &'static str,
        mut op: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let mut backoff = self.feature_hook_store_retry_base();
        for attempt in 1..=HOOK_STORE_RETRY_ATTEMPTS {
            #[cfg(test)]
            let injected = self
                .feature_hook_store_fault()
                .and_then(|fault| (fault.lock().unwrap())(step));
            #[cfg(not(test))]
            let injected: Option<Error> = None;
            let result = match injected {
                Some(e) => Err(e),
                None => op().await,
            };
            match result {
                Ok(v) => return Ok(v),
                Err(Error::Internal(msg)) if attempt == HOOK_STORE_RETRY_ATTEMPTS => {
                    return Err(Error::Internal(format!(
                        "{step} failed after {HOOK_STORE_RETRY_ATTEMPTS} attempts: {msg}"
                    )));
                }
                Err(Error::Internal(msg)) => {
                    tracing::warn!(
                        hook = %hook_id.0,
                        step,
                        attempt,
                        max_attempts = HOOK_STORE_RETRY_ATTEMPTS,
                        backoff_ms = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX),
                        error = %msg,
                        "hook persistence step failed; retrying"
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(HOOK_STORE_RETRY_MAX_BACKOFF);
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!("hook_store_retry loop returns on the final attempt")
    }

    /// Eviction after a store error ended a run: without this the row can
    /// stay `running`/`scheduled` and be retried forever. The write is
    /// guarded (a hook cancelled meanwhile stays cancelled, and no one is
    /// woken) and carries the owner's wake. If that write fails too (the
    /// store is still failing) nothing is announced and the error is
    /// returned, so the hook's job row stays and the run is retried; the
    /// steps after the write are best-effort.
    async fn evict_hook_after_store_error(&self, hook: &mut Hook, cause: &Error) -> Result<()> {
        let error = format!("scheduler stopped after a store error: {cause}");
        tracing::warn!(hook = %hook.hook_id.0, error = %error, "evicting hook after store error");
        if let Err(e) = self
            .store()
            .update_hook_last_error(&hook.hook_id, Some(&error))
            .await
        {
            tracing::warn!(hook = %hook.hook_id.0, error = %e, "failed to persist hook lastError");
        }
        hook.state = HookState::Evicted;
        hook.next_run_at = None;
        hook.last_error = Some(error.clone());
        let notice = intent_services::feature_api::harness::latest_hook_framing()
            .hook_evicted_internal_error_notice(&hook.name, &bound_wake_text(&error));
        let wake = self.hook_wake(hook, &notice, "evicted");
        let wakes = wakes_json(std::slice::from_ref(&wake));
        let id = &hook.hook_id;
        match self
            .hook_store_retry(id, "evict_hook", || {
                self.store()
                    .finish_hook(id, HookState::Evicted, wakes.as_deref())
            })
            .await
        {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(e) => {
                tracing::warn!(hook = %hook.hook_id.0, error = %e, "failed to persist hook evicted state; the run is retried");
                return Err(e);
            }
        }
        self.emit_hook_event(HOOK_EVICTED, hook, None).await;
        self.deliver_hook_wakes(hook, &[wake]).await;
        // The last active hook settling can demote the derived displayStatus
        // (§6.5) and drop the `waiting` flag (§5.1) — best-effort like
        // everything else on this path.
        self.maybe_emit_display_status_changed(&hook.workspace_id)
            .await;
        self.maybe_emit_waiting_changed(&hook.workspace_id).await;
        Ok(())
    }

    /// Expire an active hook whose TTL deadline has passed and no run is in
    /// flight: one guarded write persists `expired` with the owner's wake in
    /// the outbox, then [`Services::finish_expiry`](crate::hook_manager::HookServicesExt::finish_expiry) emits and delivers it. A
    /// hook that is no longer active (cancelled meanwhile) is left untouched.
    /// A failed write announces nothing and returns the error, so the hook's
    /// job row stays and the expiry run is retried.
    async fn expire_hook(&self, hook: &mut Hook) -> Result<()> {
        hook.state = HookState::Expired;
        hook.next_run_at = None;
        let wake = self.expiry_wake(hook);
        let wakes = wakes_json(std::slice::from_ref(&wake));
        let id = &hook.hook_id;
        match self
            .hook_store_retry(id, "expire_hook", || {
                self.store()
                    .finish_hook(id, HookState::Expired, wakes.as_deref())
            })
            .await
        {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(e) => {
                tracing::warn!(hook = %hook.hook_id.0, error = %e, "failed to persist hook expiry; the run is retried");
                return Err(e);
            }
        }
        self.finish_expiry(hook, &wake).await;
        Ok(())
    }

    /// The TTL-expiry wake: names the hook, its run count and the reschedule
    /// option, with `[hook logs]` per the existing wake conventions
    /// (`reason: "expired"`). A perpetual hook may have fired repeatedly
    /// before expiring, so its notice reports runs AND dispatches instead of
    /// "without a dispatch".
    fn expiry_wake(&self, hook: &Hook) -> HookWake {
        let notice = intent_services::feature_api::harness::latest_hook_framing()
            .hook_expired_notice(
                &hook.name,
                &hook.hook_id.0,
                hook.perpetual,
                hook.run_count,
                hook.dispatch_count,
            );
        let notice = with_wake_logs(&notice, hook.last_logs.as_deref());
        self.hook_wake(hook, &notice, "expired")
    }

    /// The wake of a `runAt` fire that continued (no dispatch): the one-shot
    /// timer fired and is retired — the same persisted terminal state
    /// (`expired`) and plumbing as the TTL expiry, but the notice says the
    /// timer FIRED rather than that a TTL elapsed.
    fn run_at_fired_wake(&self, hook: &Hook) -> HookWake {
        let notice = intent_services::feature_api::harness::latest_hook_framing()
            .hook_run_at_fired_notice(
                &hook.name,
                &hook.hook_id.0,
                hook.run_at.as_deref().unwrap_or_default(),
            );
        let notice = with_wake_logs(&notice, hook.last_logs.as_deref());
        self.hook_wake(hook, &notice, "expired")
    }

    /// Terminal-expiry tail shared by every expiry path (the caller has
    /// already persisted `state = expired` with `wake` in the outbox): emit
    /// `hook:expired` (payload shape parity with `hook:cancelled`) and
    /// deliver the wake so the model can consciously reschedule.
    async fn finish_expiry(&self, hook: &Hook, wake: &HookWake) {
        self.emit_hook_event(HOOK_EXPIRED, hook, None).await;
        self.deliver_hook_wakes(hook, std::slice::from_ref(wake))
            .await;
        // The last active hook settling can demote the derived displayStatus
        // (§6.5) and drop the `waiting` flag (§5.1) — best-effort,
        // transition-only emission.
        self.maybe_emit_display_status_changed(&hook.workspace_id)
            .await;
        self.maybe_emit_waiting_changed(&hook.workspace_id).await;
    }

    /// Idle-visibility deferral backstop: after a hook reaches a terminal
    /// state, re-run the deferred-completion redelivery for the owner. A
    /// completion watch on an idle owner defers while it owns active hooks;
    /// the wake-carrying transitions (dispatch/eviction/expiry — and the FE
    /// cancel notice) resolve via the owner's wake turn ending, but a
    /// terminal transition whose wake was not delivered (owner-side cancel
    /// of the last hook, or a failed wake delivery) would otherwise strand
    /// the deferred watch forever. Routes through
    /// [`Services::redeliver_completion_after_queue_mutation`], whose guards
    /// (interim-skip marker recorded, queue empty, not busy, no REMAINING
    /// active hooks) make this a no-op in every other situation.
    async fn resettle_owner_after_hook_terminal(&self, hook: &Hook) {
        self.redeliver_completion_after_queue_mutation(&hook.agent_id)
            .await;
    }

    /// The owner wake of a hook transition ([`HookWake`]), for the hook's
    /// outbox: the automatic-delivery `agent.sendMessage` text with the
    /// `hook_wake` metadata and a deterministic id ([`hook_wake_id`]), which
    /// the queued entry and the message row take, so a redelivery is a no-op.
    ///
    /// `dispatched` / `evicted` wakes end with a state note (after any
    /// `[hook logs]` section): a one-shot dispatch and any eviction tell the
    /// owner the hook is retired and will not run again, with a reschedule
    /// pointer — the expiry notice states this explicitly in its own
    /// wording, and cancellation implies it. A re-armed PERPETUAL dispatch is
    /// the one non-terminal wake: its note says the hook remains active until
    /// `expiresAt`, with a `ws.hook.cancel` pointer. `dispatched` wakes also
    /// carry `hookStillActive` in the `hook_wake` messageMetadata (`true`
    /// only for the re-armed perpetual branch) so consumers can tell the two
    /// apart without parsing the note text.
    fn hook_wake(&self, hook: &Hook, message: &str, reason: &str) -> HookWake {
        // Only meaningful for `dispatched` wakes: a perpetual dispatch that
        // also lands at/after `expiresAt` is terminalized (Expired), not
        // re-armed — the caller adds a separate expiry wake for that, so
        // this wake must NOT claim the hook remains active (it would
        // contradict the immediately-following expiry notice).
        let dispatch_still_active = hook.perpetual && hook.state != HookState::Expired;
        let id = hook_wake_id(hook, reason);
        let mut metadata = json!({
            "type": "hook_wake",
            "hookId": hook.hook_id,
            "hookName": hook.name,
            "reason": reason,
            "wakeId": id,
        });
        if reason == "dispatched" {
            metadata["hookStillActive"] = json!(dispatch_still_active);
        }
        let harness = intent_services::feature_api::harness::latest_hook_framing();
        let state_note = match reason {
            "dispatched" if dispatch_still_active => {
                Some(harness.hook_dispatch_active_note(hook.expires_at.as_deref()))
            }
            "dispatched" => Some(harness.hook_dispatch_retired_note(&hook.hook_id.0)),
            "evicted" => Some(harness.hook_evicted_state_note(&hook.hook_id.0)),
            _ => None,
        };
        // Messages often embed colored script output; deliver plain text.
        let message = intent_core::ansi::clean_terminal_text(message);
        HookWake {
            id,
            content: harness.hook_wake_framing(&hook.name, &message, state_note.as_deref()),
            metadata,
            written_at: now_iso(),
        }
    }

    /// Deliver `wakes` (already in `hook`'s outbox) to the owning agent via
    /// the automatic-delivery `agent.sendMessage` path (queue behind an
    /// in-flight turn, question hold respected), then clear them from the
    /// outbox. A wake already queued or in the owner's history (same id) is
    /// skipped by the delivery. Best-effort: a failed delivery is logged,
    /// never propagated — the hook's own transition already persisted. A
    /// failed wake stays in the outbox for
    /// [`crate::hook_jobs::HookWakeOutboxJob`] unless the failure is
    /// permanent (the owner is gone: `InvalidParams` / `NotFound`). A delivered wake is cleared
    /// only once it is durable ([`Services::hook_wake_is_durable`](crate::hook_manager::HookServicesExt::hook_wake_is_durable): in the
    /// owner's saved queue or messages, since a delivery may succeed with an
    /// in-memory enqueue whose save failed) and shutdown has not begun (the
    /// settings group, closed first, or automatic deliveries closed: its
    /// queue entry may land after the queues' last save). A kept wake is
    /// delivered by a later outbox pass, or found there by id and only
    /// cleared. Delivery is therefore at least once: a kept wake the user
    /// removed from the queue before that pass is queued again.
    ///
    /// Every wake marks a hook transition the owner may be waiting on, so
    /// the deferral backstop runs after each delivery attempt: a FAILED wake
    /// on an idle owner whose last hook just terminated must still settle
    /// the owner's deferred completion watches (a successful wake makes the
    /// backstop a no-op — the queued/running wake turn owns the settlement).
    /// Whether hook wake `id` is saved for `agent_id`: in its saved queue
    /// or its messages (a read error counts as not saved).
    async fn hook_wake_is_durable(&self, agent_id: &AgentId, id: &str) -> bool {
        if matches!(self.store().agent_queue_has(agent_id, id).await, Ok(true)) {
            return true;
        }
        matches!(
            self.store()
                .get_agent_message_by_id_with_pruned(agent_id, id)
                .await,
            Ok(Some(_))
        )
    }

    async fn deliver_hook_wakes(&self, hook: &Hook, wakes: &[HookWake]) {
        let mut cleared = Vec::with_capacity(wakes.len());
        for wake in wakes {
            #[cfg(test)]
            if let Some(park) = self.feature_hook_wake_park() {
                park.pause().await;
            }
            #[cfg(test)]
            let injected = self
                .feature_hook_store_fault()
                .and_then(|fault| (fault.lock().unwrap())("deliver_wake"));
            #[cfg(not(test))]
            let injected: Option<Error> = None;
            let delivered = match injected {
                Some(e) => Err(e),
                None => {
                    self.feature_agent_wake()
                        .deliver_wake_message(
                            self,
                            &hook.workspace_id,
                            &hook.agent_id,
                            &wake.content,
                            Some(&wake.metadata),
                        )
                        .await
                }
            };
            match delivered {
                Ok(_)
                    if self.feature_settings_tasks().is_closed()
                        || self.feature_delivery_tasks().is_closed() =>
                {
                    tracing::info!(
                        hook = %hook.hook_id.0,
                        "hook owner wake delivered during shutdown; the outbox keeps it"
                    );
                }
                Ok(_) if self.hook_wake_is_durable(&hook.agent_id, &wake.id).await => {
                    cleared.push(wake.id.as_str());
                }
                Ok(_) => {
                    tracing::info!(
                        hook = %hook.hook_id.0,
                        "hook owner wake queued but not yet saved; the outbox keeps it"
                    );
                }
                // The recipient is gone (`unknown agent id`, or its session
                // vanished): no later pass can deliver it.
                Err(e @ (Error::InvalidParams(_) | Error::NotFound(_))) => {
                    tracing::warn!(
                        hook = %hook.hook_id.0,
                        agent = %hook.agent_id.0,
                        error = %e,
                        "hook owner wake undeliverable; dropping it"
                    );
                    cleared.push(wake.id.as_str());
                }
                // Anything else may be transient (`StoreBusy`, `Internal`,
                // shutdown, a lost lease): the outbox keeps the wake.
                Err(e) => {
                    tracing::warn!(
                        hook = %hook.hook_id.0,
                        agent = %hook.agent_id.0,
                        error = %e,
                        "hook owner wake delivery failed; the outbox keeps it"
                    );
                }
            }
            self.resettle_owner_after_hook_terminal(hook).await;
        }
        if let Err(e) = self.store().clear_hook_wakes(&hook.hook_id, &cleared).await {
            tracing::warn!(hook = %hook.hook_id.0, error = %e, "failed to clear delivered hook wakes");
        }
    }

    /// Emit one `hook:*` lifecycle event with the canonical
    /// `{ workspaceId, agentId, hookId, name, nextRunAt?, state, perpetual,
    /// dispatchCount, lastError? }` payload — `perpetual`/`dispatchCount` are
    /// included for FE/inspection parity with `hook.list` (an event
    /// subscriber must be able to tell a non-terminal perpetual
    /// `hook:dispatched` from a terminal one-shot dispatch without a
    /// follow-up `hook.list` call).
    async fn emit_hook_event(&self, event_type: &str, hook: &Hook, next_run_at: Option<String>) {
        let mut data = json!({
            "workspaceId": hook.workspace_id,
            "agentId": hook.agent_id,
            "hookId": hook.hook_id,
            "name": hook.name,
            "state": hook.state,
            "perpetual": hook.perpetual,
            "dispatchCount": hook.dispatch_count,
        });
        if let Some(next) = next_run_at {
            data["nextRunAt"] = Value::String(next);
        }
        if let Some(err) = &hook.last_error {
            if event_type == HOOK_EVICTED {
                data["lastError"] = Value::String(err.clone());
            }
        }
        let event = NewEvent {
            workspace_id: hook.workspace_id.clone(),
            timestamp: now_iso(),
            event_type: event_type.to_string(),
            actor: system_actor(),
            session_id: Some(hook.agent_id.0.clone()),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data,
        };
        publish_event(self.feature_event_bus(), event).await;
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use intent_core::{AgentSession, AgentStatus, Workspace, WorkspaceStatus};
    use intent_store::Store;

    use super::*;
    use intent_services::feature_api::events::EventBus;

    /// Hook runs never get agent secret requests (PROTOCOL §5.56) or desktop
    /// control, whatever the live settings — the explicit exceptions to a
    /// hook acting with its owner's identity: no `ws.secret` / `ws.desktop`
    /// in the prelude, every other toggle passed through unchanged.
    #[test]
    fn hook_runs_never_get_secret_requests_or_desktop_control() {
        let live = AgentFeaturesSettings {
            secret_requests: true,
            desktop_control: true,
            ..AgentFeaturesSettings::default()
        };
        let hook = hook_agent_features(live.clone());
        assert!(!hook.secret_requests);
        assert!(!hook.desktop_control);
        assert_eq!(
            hook,
            AgentFeaturesSettings {
                secret_requests: false,
                desktop_control: false,
                ..live.clone()
            }
        );
        let workspace = WorkspaceId::from_string("ws-hook");
        let live_prelude =
            intent_acp::bindings_prelude_for_workspace(&live, false, &workspace, false);
        let hook_prelude =
            intent_acp::bindings_prelude_for_workspace(&hook, false, &workspace, false);
        for installer in ["ws.secret = {", "ws.desktop = Object"] {
            assert!(live_prelude.contains(installer), "{installer}");
            assert!(!hook_prelude.contains(installer), "{installer}");
        }
    }

    struct TempDb {
        path: PathBuf,
    }

    impl TempDb {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("intentd-hook-{}.db", uuid::Uuid::new_v4()));
            Self { path }
        }
    }

    impl Drop for TempDb {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let _ =
                    std::fs::remove_file(PathBuf::from(format!("{}{suffix}", self.path.display())));
            }
        }
    }

    fn workspace(id: &WorkspaceId) -> Workspace {
        let ts = now_iso();
        Workspace {
            id: id.clone(),
            title: "WS".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
            ..Default::default()
        }
    }

    fn note(ws: &WorkspaceId, id: &str, content: &str) -> intent_core::Note {
        let ts = now_iso();
        intent_core::Note {
            id: intent_core::NoteId::from(id),
            workspace_id: ws.clone(),
            title: "Probe".to_string(),
            content: content.to_string(),
            content_type: intent_core::ContentType::Markdown,
            tags: vec![],
            is_pinned: false,
            is_archived: false,
            is_default: false,
            parent_id: None,
            visibility: intent_core::NoteVisibility::Workspace,
            metadata: intent_core::NoteMetadata::default(),
            created_at: ts.clone(),
            rev: 0,
            updated_at: ts,
        }
    }

    fn agent(ws: &WorkspaceId, id: &str) -> AgentSession {
        AgentSession {
            id: AgentId::from(id),
            workspace_id: ws.clone(),
            name: "Owner".to_string(),
            name_explicitly_set: true,
            status: AgentStatus::Active,
            created_at: now_iso(),
            updated_at: now_iso(),
            ..Default::default()
        }
    }

    /// Store + Services + workspace + owning agent, with an event bus wired
    /// so `hook:*` lifecycle events persist to the event log. The temp
    /// workspaces root keeps `ws.workspace.*` bindings hermetic (tests must
    /// never touch `~/intent/workspaces`).
    async fn setup() -> (TempDb, tempfile::TempDir, Services, WorkspaceId, AgentId) {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let owner = AgentId::from("agent-hooks");
        store
            .insert_agent_session(&agent(&ws, "agent-hooks"))
            .await
            .expect("agent");
        let bus = EventBus::new(store.clone());
        let root = tempfile::tempdir().expect("temp workspaces root");
        let services = crate::test_runtime::with_runtime(Services::new_isolated(store))
            .with_event_bus(bus)
            .with_workspaces_root(root.path().to_path_buf());
        (tmp, root, services, ws, owner)
    }

    use crate::test_runtime::start_hook_jobs;

    /// Whether `id` has its `hook` job row (an active hook's schedule).
    async fn hook_job_alive(svc: &Services, id: &HookId) -> bool {
        svc.store()
            .job_status(HOOK_JOB_KIND, &id.0)
            .await
            .expect("job status")
            .is_some()
    }

    #[tokio::test]
    async fn self_queue_owner_hook_retains_stale_warning_without_payloads() {
        let (_db, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let mut session = svc
            .store()
            .get_agent_session_without_messages(&owner)
            .await
            .unwrap();
        session.status = AgentStatus::Idle;
        svc.store()
            .update_agent_session(&ws, &session)
            .await
            .unwrap();
        svc.enqueue_message_for_test(
            &owner,
            "PENDING-SECRET-content".into(),
            Some(json!([{"type":"image", "data":"PENDING-SECRET-image"}])),
            Some(json!([{"type":"resource", "uri":"PENDING-SECRET-file"}])),
            Some(json!({"extra":"PENDING-SECRET-metadata"})),
            false,
            intent_core::MessageOrigin::Automatic,
        );
        {
            let mut queues = svc.feature_agent_queues().lock().unwrap();
            queues.get_mut(&owner).unwrap()[0].queued_at = "2020-01-01T00:00:00Z".into();
        }
        let before = svc.queue_snapshot_for_test(&owner);
        let out = svc.hook_schedule_op(&ws, &owner, &json!({
            "name":"stale self queue", "delayMs":600_000,
            "code": r"
                for (const opts of [{}, {agentId:'agent-hooks'}]) {
                    const d = await ws.agent.diagnostics(opts);
                    const q = d.diagnostics.queues.find(q => q.agentId === 'agent-hooks');
                    if (q.queueLength !== 1 || q.entries.length !== 0 || JSON.stringify(d).includes('PENDING-SECRET'))
                        throw new Error('owner hook exposed pending payloads or lost count');
                    const risk = d.diagnostics.stuckRisks.find(r => r.type === 'stale-queue-entry');
                    if (!risk || risk.count !== 1 || risk.ageMs <= 300000 || !d.text.includes('stale-queue-entry'))
                        throw new Error('owner hook lost stale warning');
                    if (!d.text.includes('contents hidden')) throw new Error('owner hook lost delivery notice');
                }
                return {dispatch:false};
            "
        })).await.expect("owner hook validation preserves stale warning");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        svc.hook_cancel_op(&ws, &hook.hook_id, Some(&owner))
            .await
            .unwrap();
        assert_eq!(
            svc.queue_snapshot_for_test(&owner),
            before,
            "hook reads never consume"
        );
    }

    /// Fixed deadline for the polling helpers below. Generous on purpose:
    /// under a loaded host (e.g. a parallel `cargo build`) persistence can
    /// lag far behind the happy path, and a short deadline fails
    /// otherwise-passing tests (intent-hq/monorepo#1358).
    fn poll_deadline() -> Duration {
        intentd_test_support::test_timeout(Duration::from_secs(10))
    }

    /// Poll the persisted hook until `pred` holds or the timeout elapses.
    async fn wait_for_hook<F>(svc: &Services, id: &HookId, pred: F) -> Hook
    where
        F: Fn(&Hook) -> bool,
    {
        let deadline = std::time::Instant::now() + poll_deadline();
        loop {
            let hook = svc.store().get_hook(id).await.expect("get hook");
            if pred(&hook) {
                return hook;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for hook state; last = {:?}",
                hook.state
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Poll until the hook's job row is gone and no run is in flight — the
    /// terminal state persists BEFORE the run ends, so asserting either
    /// right after a state wait races the run's tail.
    async fn wait_for_task_exit(svc: &Services, id: &HookId) {
        let deadline = std::time::Instant::now() + poll_deadline();
        while hook_job_alive(svc, id).await || svc.hook_run_in_flight(id) {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for the hook's job to end"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Poll the owner's persisted session until some message contains
    /// `needle`, returning the serialized messages. The wake lands after the
    /// terminal state persists, so a plain read can race it.
    async fn wait_for_wake(svc: &Services, owner: &AgentId, needle: &str) -> String {
        let deadline = std::time::Instant::now() + poll_deadline();
        loop {
            let session = svc
                .store()
                .get_agent_session_with_transcript(owner)
                .await
                .unwrap();
            let text = serde_json::to_string(&session.messages).unwrap();
            if text.contains(needle) {
                return text;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "wake never contained {needle:?}; last = {text}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Persisted `hook:*` event types for a workspace, oldest-first. Event
    /// persistence is asynchronous relative to the hook-state writes tests
    /// gate on, so callers pass the types they positively assert and the
    /// helper polls until all are present (on deadline it returns whatever
    /// was seen — the caller's asserts then report the shortfall).
    async fn hook_event_types(svc: &Services, ws: &WorkspaceId, expected: &[&str]) -> Vec<String> {
        let deadline = std::time::Instant::now() + poll_deadline();
        loop {
            let mut evs = svc
                .store()
                .query_events(&intent_store::EventQuery {
                    workspace_id: Some(ws.clone()),
                    ..Default::default()
                })
                .await
                .expect("query events");
            evs.retain(|e| e.event_type.starts_with("hook:"));
            evs.reverse();
            let types: Vec<String> = evs.into_iter().map(|e| e.event_type).collect();
            let all_present = expected.iter().all(|t| types.iter().any(|ty| ty == t));
            if all_present || std::time::Instant::now() >= deadline {
                return types;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Exercise the real service/QuickJS/host-dispatch chain in a disposable
    /// process. The payload is finite even if the depth guard regresses.
    #[cfg(unix)]
    #[test]
    fn recursive_hook_validation_is_bounded() {
        const WORKER: &str = "INTENTD_HOOK_RECURSION_WORKER";
        if let Ok(mode) = std::env::var(WORKER) {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
                .block_on(recursive_hook_worker(&mode));
            return;
        }
        for mode in ["direct", "indirect"] {
            let root = intent_services::feature_api::test_support::test_tempdir("hook-recursion-");
            let log_path = root.path().join("worker.log");
            let log = std::fs::File::create(&log_path).unwrap();
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "hook_manager::tests::recursive_hook_validation_is_bounded",
                    "--nocapture",
                ])
                .env(WORKER, mode)
                .env("TMPDIR", root.path())
                .env("INTENT_CONFIG_DIR", root.path())
                .current_dir(root.path())
                .stdout(log.try_clone().unwrap())
                .stderr(log);
            let mut child = intentd_test_support::GuardedChild::spawn(&mut command).unwrap();
            let status = child
                .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(30)))
                .unwrap();
            assert!(
                status.is_some_and(|s| s.success()),
                "{mode} worker failed ({status:?}): {}",
                std::fs::read_to_string(log_path).unwrap()
            );
        }
    }

    #[cfg(unix)]
    async fn recursive_hook_worker(mode: &str) {
        let (_db, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Three finite child validations exceed the two-evaluation boundary.
        // Repeat a name for direct nesting; alternate names and an async
        // helper for indirect nesting. Neither payload can reproduce itself.
        let mut code = "return {dispatch: false};".to_string();
        for generation in 0..3 {
            let name = if mode == "direct" || generation % 2 == 0 {
                "first"
            } else {
                "second"
            };
            let call = format!(
                "return await ws.hook.schedule({{name: {name:?}, delayMs: 600000, code: {}}});",
                json!(code)
            );
            code = if mode == "indirect" {
                format!("async function next() {{ {call} }} return await next();")
            } else {
                call
            };
        }
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "root", "delayMs": 600_000, "code": code
                }),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("nested hook validation limit"),
            "{err}"
        );
        assert!(svc
            .store()
            .list_hooks_by_agent(&owner)
            .await
            .unwrap()
            .is_empty());
        assert!(svc.runtime().hook_tasks.lock().unwrap().is_empty());

        // A rejected chain must not poison the owner or unrelated work.
        let other = AgentId::from("agent-unrelated");
        svc.store()
            .insert_agent_session(&agent(&ws, &other.0))
            .await
            .unwrap();
        for id in [&owner, &other] {
            let result = svc
                .hook_schedule_op(
                    &ws,
                    id,
                    &json!({
                        "name": "ordinary", "delayMs": 600_000, "code": "return {dispatch: false};"
                    }),
                )
                .await
                .unwrap();
            let hook: Hook = serde_json::from_value(result["hook"].clone()).unwrap();
            svc.hook_cancel_op(&ws, &hook.hook_id, Some(id))
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn hook_validation_allows_one_level_renewal() {
        let (_db, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // A finite two-generation renewal chain: each replacement only
        // schedules its successor on a later run, after its validation.
        let mut code = "return {dispatch: false, state: {armed: true}};".to_string();
        for _ in 0..2 {
            code = format!(
                "if (!hookState) return {{dispatch: false, state: {{armed: true}}}}; \
                 await ws.hook.schedule({{name: 'replacement', delayMs: 600000, code: {}}}); \
                 return {{dispatch: true, message: 'renewed'}};",
                json!(code)
            );
        }
        let result = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "original", "delayMs": 600_000, "code": code
                }),
            )
            .await
            .unwrap();
        let mut current: Hook = serde_json::from_value(result["hook"].clone()).unwrap();
        // A spawned replacement starts with a fresh depth on its later run.
        for _ in 0..2 {
            svc.hook_run_now_op(&ws, &current.hook_id).await.unwrap();
            wait_for_hook(&svc, &current.hook_id, |h| h.state == HookState::Dispatched).await;
            wait_for_task_exit(&svc, &current.hook_id).await;
            let active: Vec<_> = svc
                .store()
                .list_hooks_by_agent(&owner)
                .await
                .unwrap()
                .into_iter()
                .filter(|h| h.state == HookState::Scheduled)
                .collect();
            assert_eq!(active.len(), 1);
            current = active.into_iter().next().unwrap();
            assert_eq!(current.name, "replacement");
            assert_eq!(current.run_count, 1);
        }
        svc.hook_cancel_op(&ws, &current.hook_id, Some(&owner))
            .await
            .unwrap();
        wait_for_task_exit(&svc, &current.hook_id).await;
    }

    /// Schedules `code` through the `ws.hook.schedule` binding the way a
    /// `workspace_api` eval with `budget` does, failing if the call outlives
    /// that budget (the transport's eval timeout).
    async fn schedule_within_call_budget(
        svc: &Services,
        ws: &WorkspaceId,
        owner: &AgentId,
        budget: Duration,
        code: &str,
    ) -> std::result::Result<Value, String> {
        let features = hook_agent_features(svc.effective_settings().agent_features);
        let api: Arc<dyn WorkspaceApi> = Arc::new(svc.clone());
        let host = intent_acp::make_workspace_host_for_bridge(
            api,
            ws.clone(),
            owner.clone(),
            None,
            features,
            false,
            budget,
        );
        let frame = json!({
            "method": "hook.schedule",
            "args": { "name": "release wait", "delayMs": 600_000, "code": code },
        });
        tokio::time::timeout(budget, host(frame))
            .await
            .expect("ws.hook.schedule returned within the workspace_api call budget")
    }

    /// intent-hq/intent#10618: a first run slower than the calling
    /// `workspace_api` budget timed the call out before anything persisted,
    /// so the agent was left with no hook and no error naming why.
    #[tokio::test]
    async fn slow_first_run_is_scheduled_within_the_call_budget() {
        let (_db, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = schedule_within_call_budget(
            &svc,
            &ws,
            &owner,
            Duration::from_secs(8),
            "await new Promise(() => {}); return {dispatch: false, state: {armed: true}};",
        )
        .await
        .expect("slow first run is scheduled, not rejected");
        assert_eq!(out["firstRunTimedOut"], json!(true), "{out}");
        assert_eq!(out["dispatched"], json!(false), "{out}");
        let hooks = svc.store().list_hooks_by_agent(&owner).await.unwrap();
        assert_eq!(hooks.len(), 1);
        let hook = &hooks[0];
        assert_eq!(hook.state, HookState::Scheduled);
        assert_eq!(hook.last_state, None, "the next run starts unarmed");
        assert!(
            hook.last_error
                .as_deref()
                .is_some_and(|e| e.contains("workspace_api call budget")),
            "{:?}",
            hook.last_error
        );
        svc.hook_cancel_op(&ws, &hook.hook_id, Some(&owner))
            .await
            .unwrap();
        wait_for_task_exit(&svc, &hook.hook_id).await;
    }

    #[tokio::test]
    async fn throwing_first_run_is_still_rejected_under_a_call_budget() {
        let (_db, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = schedule_within_call_budget(
            &svc,
            &ws,
            &owner,
            Duration::from_secs(8),
            "throw new Error('boom');",
        )
        .await
        .expect_err("a throwing first run rejects the call");
        assert!(out.contains("first run failed"), "{out}");
        assert!(svc
            .store()
            .list_hooks_by_agent(&owner)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn first_run_without_time_to_compile_is_rejected() {
        let (_db, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = schedule_within_call_budget(
            &svc,
            &ws,
            &owner,
            Duration::from_millis(5_500),
            "return {dispatch:",
        )
        .await
        .expect_err("a first run with under 1 s left is rejected");
        assert!(out.contains("of this call's budget is left"), "{out}");
        assert!(svc
            .store()
            .list_hooks_by_agent(&owner)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn shutdown_cancels_nested_inline_validation_before_poll() {
        let (_db, _root, svc, ws, owner) = setup().await;
        let svc = svc.with_hook_eval_timeout(Duration::from_millis(500));
        start_hook_jobs(&svc);
        svc.feature_delivery_tasks().close();
        // The same task-local depth used by a scheduled parent's ws.hook.schedule
        // binding. Pre-close removes the host-return/loop-entry scheduling race.
        let error = HOOK_EVAL_DEPTH
            .scope(
                1,
                svc.hook_schedule_op(
                    &ws,
                    &owner,
                    &json!({
                        "name":"closed-child", "delayMs":10_000, "code":"for (;;) {}"
                    }),
                ),
            )
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("execution cancelled"),
            "nested validation ignored closure: {error}"
        );
        assert!(svc
            .store()
            .list_hooks_by_agent(&owner)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_cancels_nested_hook_validation_hot_loop() {
        use intent_services::feature_api::agent_manager::{AgentManager, BusEventSink};
        let (_db, _root, svc, ws, owner) = setup().await;
        // The child's first run gets the parent's remaining budget less the
        // 5 s reply reserve, so the parent budget must leave room to spin.
        let svc = svc.with_hook_eval_timeout(Duration::from_secs(20));
        start_hook_jobs(&svc);
        let mgr = Arc::new(AgentManager::new(
            svc.clone(),
            Arc::new(BusEventSink::new(svc.feature_event_bus().cloned().unwrap())),
            8,
        ));
        svc.attach_agent_manager(&mgr);
        let child_code =
            "await ws.workspace.setStatusMessage('nested hot loop entered'); for (;;) {}";
        let code = format!("if (!hookState) return {{dispatch:false,state:{{armed:true}}}}; await ws.hook.schedule({{name:'nested-spinner',delayMs:600000,code:{}}}); return {{dispatch:false}};", json!(child_code));
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({"name":"nested-root","delayMs":600_000,"code":code}),
            )
            .await
            .unwrap();
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id).await.unwrap();
        tokio::time::timeout(poll_deadline(), async {
            loop {
                if svc
                    .store()
                    .get_workspace(&ws)
                    .await
                    .unwrap()
                    .status_message
                    .as_deref()
                    == Some("nested hot loop entered")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        mgr.begin_shutdown();
        let shutdown_svc = svc.clone();
        let mut shutdown = tokio::spawn(async move {
            shutdown_svc.shutdown_agent_deliveries().await;
        });
        let timely = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(1)),
            &mut shutdown,
        )
        .await
        .is_ok();
        if !timely {
            tokio::time::timeout(poll_deadline(), shutdown)
                .await
                .unwrap()
                .unwrap();
        }
        mgr.shutdown().await;
        assert!(
            timely,
            "nested validation must observe scheduled hook shutdown, not its budget"
        );
        let hooks = svc.store().list_hooks_by_agent(&owner).await.unwrap();
        assert_eq!(
            hooks.len(),
            1,
            "cancelled child validation must not persist a schedule"
        );
        assert_eq!(hooks[0].state, HookState::Running);
    }

    #[tokio::test]
    async fn hook_validation_scope_survives_cancellation_and_parallel_work() {
        let (_db, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let other = AgentId::from("agent-parallel");
        svc.store()
            .insert_agent_session(&agent(&ws, &other.0))
            .await
            .unwrap();
        let child_code = "await ws.workspace.setStatusMessage('validation entered'); \
                          await new Promise(() => {});";
        let params = json!({
            "name": "cancelled-root", "delayMs": 600_000,
            "code": format!("await ws.hook.schedule({{name: 'cancelled-child', delayMs: 600000, code: {}}});", json!(child_code))
        });
        let mut pending = Box::pin(svc.hook_schedule_op(&ws, &owner, &params));
        let ordinary_nested = json!({
            "name": "healthy-root", "delayMs": 600_000,
            "code": "await ws.hook.schedule({name: 'healthy-child', delayMs: 600000, code: 'return {dispatch: false};'});"
        });
        // Poll independent work on the SAME task while the nested evaluation
        // is suspended. A process-wide or thread-local depth leaks here.
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            async {
                tokio::select! {
                    result = &mut pending => panic!("pending validation completed: {result:?}"),
                    () = async {
                        loop {
                            if svc.store().get_workspace(&ws).await.unwrap().status_message.as_deref()
                                == Some("validation entered") { break; }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        svc.hook_schedule_op(&ws, &other, &ordinary_nested).await.unwrap();
                    } => {}
                }
            },
        )
        .await
        .unwrap();
        drop(pending);
        assert!(svc
            .store()
            .list_hooks_by_agent(&owner)
            .await
            .unwrap()
            .is_empty());
        // Dropping a suspended validation must restore its enclosing scope.
        svc.hook_schedule_op(&ws, &owner, &ordinary_nested)
            .await
            .unwrap();
        for id in [&owner, &other] {
            let hooks = svc.store().list_hooks_by_agent(id).await.unwrap();
            assert_eq!(hooks.len(), 2);
            for hook in hooks {
                assert!(hook.name.starts_with("healthy-"));
                svc.hook_cancel_op(&ws, &hook.hook_id, Some(id))
                    .await
                    .unwrap();
                wait_for_task_exit(&svc, &hook.hook_id).await;
            }
        }
    }

    #[tokio::test]
    async fn schedule_validates_name_delay_and_code() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Name too long (51 chars > 50 cap).
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "a".repeat(51), "code": "return;", "delayMs": 10_000 }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("at most 50"), "{err}");
        // Delay below the floor.
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "ok", "code": "return;", "delayMs": 9_999 }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("at least 10000"), "{err}");
        // Missing code.
        let err = svc
            .hook_schedule_op(&ws, &owner, &json!({ "name": "ok", "delayMs": 10_000 }))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("`code` is required"), "{err}");
        // Nothing persisted by any failed validation.
        let hooks = svc.store().list_hooks_by_agent(&owner).await.unwrap();
        assert!(hooks.is_empty());
    }

    /// `hook.schedule` accepts exactly one of `delayMs` | `cron` | `runAt`:
    /// zero kinds and every pairing are rejected, and nothing persists.
    #[tokio::test]
    async fn schedule_requires_exactly_one_schedule_kind() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // No kind at all.
        let err = svc
            .hook_schedule_op(&ws, &owner, &json!({ "name": "ok", "code": "return;" }))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("exactly one of `delayMs`, `cron`, or `runAt`"),
            "{err}"
        );
        // Every pairing is mutually exclusive.
        let future = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&Rfc3339)
            .unwrap();
        for params in [
            json!({ "name": "ok", "code": "return;", "delayMs": 10_000, "cron": "*/5 * * * *" }),
            json!({ "name": "ok", "code": "return;", "delayMs": 10_000, "runAt": future }),
            json!({ "name": "ok", "code": "return;", "cron": "*/5 * * * *", "runAt": future }),
        ] {
            let err = svc
                .hook_schedule_op(&ws, &owner, &params)
                .await
                .unwrap_err();
            assert!(err.to_string().contains("mutually exclusive"), "{err}");
        }
        let hooks = svc.store().list_hooks_by_agent(&owner).await.unwrap();
        assert!(hooks.is_empty());
    }

    /// Cron grammar back-compat: the croner 3.x shortcut step syntax
    /// (`5/5` — start at 5, step by 5) keeps parsing alongside the standard
    /// `*/5` form so persisted user hooks survive the croner 4 upgrade (which
    /// rejects the shortcut by default); a seconds field stays rejected.
    #[test]
    fn parse_cron_keeps_sloppy_step_syntax_and_rejects_seconds() {
        for ok in ["5/5 * * * *", "*/5 * * * *"] {
            parse_cron(ok).unwrap_or_else(|e| panic!("expected {ok:?} to parse: {e}"));
        }
        let err = parse_cron("*/5 * * * * *").unwrap_err();
        assert!(err.to_string().contains("no seconds"), "{err}");
    }

    /// Cron-kind validation: garbage and six-field (seconds) expressions are
    /// rejected; a valid five-field expression schedules with `cron` set,
    /// `delay_ms` 0, a computed `nextRunAt`, and the 7-day default TTL.
    #[tokio::test]
    async fn schedule_validates_cron_expression() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        for bad in ["not a cron", "61 * * * *", "*/5 * * * * *", ""] {
            let err = svc
                .hook_schedule_op(
                    &ws,
                    &owner,
                    &json!({ "name": "bad-cron", "code": "return;", "cron": bad }),
                )
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("cron"),
                "expected cron error for {bad:?}, got: {err}"
            );
        }
        assert!(svc
            .store()
            .list_hooks_by_agent(&owner)
            .await
            .unwrap()
            .is_empty());

        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "cron-hook",
                    "code": "return { dispatch: false };",
                    "cron": "*/5 * * * *",
                }),
            )
            .await
            .expect("schedule cron hook");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.cron.as_deref(), Some("*/5 * * * *"));
        assert_eq!(hook.run_at, None);
        assert_eq!(hook.delay_ms, 0);
        assert_eq!(hook.state, HookState::Scheduled);
        let next = hook.next_run_at.as_deref().expect("nextRunAt computed");
        assert!(OffsetDateTime::parse(next, &Rfc3339).unwrap() > OffsetDateTime::now_utc());
        assert_eq!(ttl_of(&hook), MAX_CRON_HOOK_TTL_MS);
        // Round-trips through the store.
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.cron.as_deref(), Some("*/5 * * * *"));
        assert_eq!(stored.run_at, None);
    }

    /// `cron` is capped at 4 KiB of UTF-8 before parsing. The padded
    /// expressions here are valid (inner whitespace), so only the size
    /// decides: one byte over is refused and nothing is stored; exactly at
    /// the limit schedules.
    #[tokio::test]
    async fn schedule_caps_cron_expression_bytes() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let padded = |total: usize| {
            let tail = "* * * *";
            format!("0{}{tail}", " ".repeat(total - 1 - tail.len()))
        };
        let over = padded(HOOK_CRON_MAX_BYTES + 1);
        assert_eq!(over.len(), HOOK_CRON_MAX_BYTES + 1);
        parse_cron(&over).expect("padding keeps the expression valid");
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "big-cron", "code": "return;", "cron": over }),
            )
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("`cron`") && msg.contains(&format!("{HOOK_CRON_MAX_BYTES} bytes")),
            "{msg}"
        );
        assert!(svc
            .store()
            .list_hooks_by_agent(&owner)
            .await
            .unwrap()
            .is_empty());

        let at = padded(HOOK_CRON_MAX_BYTES);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "max-cron", "code": "return { dispatch: false };", "cron": at }),
            )
            .await
            .expect("cron at the limit schedules");
        assert_eq!(
            out["hook"]["cron"].as_str().map(str::len),
            Some(HOOK_CRON_MAX_BYTES)
        );

        // A row stored before the cap is not rewritten and stays readable.
        let scheduled: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        let legacy = Hook {
            hook_id: HookId::new(),
            name: "legacy-cron".into(),
            cron: Some(padded(HOOK_CRON_MAX_BYTES * 2)),
            ..scheduled
        };
        svc.store().insert_hook(&legacy).await.unwrap();
        let stored = svc.store().get_hook(&legacy.hook_id).await.unwrap();
        assert_eq!(stored.cron, legacy.cron);
        let listed = svc.hook_list_op(&ws, None, false).await.unwrap();
        let row = listed["hooks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|h| h["name"] == "legacy-cron")
            .expect("legacy hook listed");
        assert_eq!(
            row["cron"].as_str().map(str::len),
            Some(HOOK_CRON_MAX_BYTES * 2)
        );
    }

    /// runAt-kind validation: non-RFC3339 and past timestamps are rejected,
    /// as are `perpetual` and `ttlMs` combinations; a valid future timestamp
    /// schedules with `runAt` normalized to UTC and expiry = fire + 1h.
    #[tokio::test]
    async fn schedule_validates_run_at() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let future = (OffsetDateTime::now_utc() + time::Duration::hours(2))
            .format(&Rfc3339)
            .unwrap();
        // Not a timestamp.
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "bad", "code": "return;", "runAt": "tomorrow" }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("RFC3339"), "{err}");
        // In the past.
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "past", "code": "return;", "runAt": "2020-01-01T00:00:00Z" }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("must be in the future"), "{err}");
        // Date-range boundary: fire + grace would overflow OffsetDateTime —
        // a validation error, not a panic.
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "eon", "code": "return;", "runAt": "9999-12-31T23:59:59Z" }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("too far in the future"), "{err}");
        // A one-shot fire time contradicts `perpetual`.
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "perp", "code": "return;", "runAt": future, "perpetual": true }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("`perpetual`"), "{err}");
        // ...and implies its own TTL, so an explicit `ttlMs` is rejected.
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "ttl", "code": "return;", "runAt": future, "ttlMs": 60_000 }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("`ttlMs`"), "{err}");
        assert!(svc
            .store()
            .list_hooks_by_agent(&owner)
            .await
            .unwrap()
            .is_empty());

        // Valid: offset timestamps normalize to UTC; expiry = fire + grace.
        let offset_future = (OffsetDateTime::now_utc() + time::Duration::hours(2))
            .to_offset(time::UtcOffset::from_hms(2, 0, 0).unwrap())
            .format(&Rfc3339)
            .unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "run-at-hook",
                    "code": "return { dispatch: false };",
                    "runAt": offset_future,
                }),
            )
            .await
            .expect("schedule runAt hook");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        let run_at = hook.run_at.as_deref().expect("runAt persisted");
        assert!(run_at.ends_with('Z'), "normalized to UTC: {run_at}");
        assert_eq!(hook.cron, None);
        assert_eq!(hook.delay_ms, 0);
        assert!(!hook.perpetual);
        assert_eq!(hook.next_run_at.as_deref(), Some(run_at));
        let fire = OffsetDateTime::parse(run_at, &Rfc3339).unwrap();
        let expires = OffsetDateTime::parse(hook.expires_at.as_deref().unwrap(), &Rfc3339).unwrap();
        assert_eq!(
            (expires - fire).whole_milliseconds(),
            i128::from(RUN_AT_GRACE_MS)
        );
    }

    /// Wire Hook JSON is additive: `cron` / `runAt` appear only when set.
    #[tokio::test]
    async fn hook_json_carries_schedule_kind_fields_only_when_set() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "legacy", "code": "return { dispatch: false };",
                         "delayMs": 10_000 }),
            )
            .await
            .expect("schedule delay hook");
        let obj = out["hook"].as_object().unwrap();
        assert!(!obj.contains_key("cron"), "cron absent for delayMs hooks");
        assert!(!obj.contains_key("runAt"), "runAt absent for delayMs hooks");

        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "cron", "code": "return { dispatch: false };",
                         "cron": "0 * * * *" }),
            )
            .await
            .expect("schedule cron hook");
        assert_eq!(out["hook"]["cron"], json!("0 * * * *"));
        assert!(!out["hook"].as_object().unwrap().contains_key("runAt"));
    }

    #[tokio::test]
    async fn hook_list_pages_follow_cursors_and_respect_the_byte_budget() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let pad = "x".repeat(200 * 1024);
        for i in 0..5 {
            let code = if i < 3 {
                format!("return {{ dispatch: false }}; // {pad}")
            } else {
                "return { dispatch: false };".to_string()
            };
            svc.hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": format!("h{i}"), "code": code, "delayMs": 60_000 }),
            )
            .await
            .expect("schedule");
        }
        let all = svc.hook_list_op(&ws, None, false).await.unwrap();
        let ids: Vec<Value> = all["hooks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["hookId"].clone())
            .collect();
        assert_eq!(ids.len(), 5);

        // Three 200 KiB hooks: the byte budget stops the first page at two.
        let first = svc.hook_list_page_op(&ws, &json!({})).await.unwrap();
        let mut seen: Vec<Value> = first["hooks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["hookId"].clone())
            .collect();
        assert_eq!(seen.len(), 2);
        assert!(serde_json::to_vec(&first).unwrap().len() < 500 * 1024);
        let mut cursor = first["nextCursor"].as_str().expect("more pages").to_owned();
        loop {
            let page = svc
                .hook_list_page_op(&ws, &json!({ "limit": 2, "cursor": cursor }))
                .await
                .unwrap();
            let rows = page["hooks"].as_array().unwrap();
            assert!(!rows.is_empty() && rows.len() <= 2);
            seen.extend(rows.iter().map(|h| h["hookId"].clone()));
            match page.get("nextCursor") {
                Some(next) => cursor = next.as_str().unwrap().to_owned(),
                None => break,
            }
        }
        let key = |v: &Value| v.as_str().unwrap().to_owned();
        let mut got: Vec<String> = seen.iter().map(key).collect();
        let mut want: Vec<String> = ids.iter().map(key).collect();
        got.sort();
        want.sort();
        assert_eq!(got, want, "pages cover every hook exactly once");

        for bad in [
            json!({ "limit": 0 }),
            json!({ "limit": 201 }),
            json!({ "cursor": "" }),
            json!({ "cursor": "not-a-cursor" }),
            json!({ "includeRetired": true, "cursor": first["nextCursor"] }),
        ] {
            assert!(
                matches!(
                    svc.hook_list_page_op(&ws, &bad).await,
                    Err(Error::InvalidParams(_))
                ),
                "{bad}"
            );
        }
    }

    #[tokio::test]
    async fn hook_list_bounds_an_oversized_singleton_row() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let quotes = "\"".repeat(300_000);
        let mut ids = Vec::new();
        for i in 0..3 {
            let code = if i == 1 {
                format!("return {{ dispatch: false }}; // {quotes}")
            } else {
                "return { dispatch: false };".to_string()
            };
            let out = svc
                .hook_schedule_op(
                    &ws,
                    &owner,
                    &json!({ "name": format!("h{i}"), "code": code, "delayMs": 60_000 }),
                )
                .await
                .expect("schedule");
            ids.push(out["hook"]["hookId"].as_str().unwrap().to_owned());
        }
        let mut seen = Vec::new();
        let mut params = json!({});
        loop {
            let page = svc.hook_list_page_op(&ws, &params).await.unwrap();
            let size = serde_json::to_vec(&page).unwrap().len();
            assert!(size <= HOOK_LIST_PAGE_MAX_BYTES, "page is {size} bytes");
            for row in page["hooks"].as_array().unwrap() {
                seen.push(row["hookId"].as_str().unwrap().to_owned());
                if row["name"] == "h1" {
                    assert!(row.get("code").is_none(), "oversized code omitted");
                    assert_eq!(row["codeOmitted"], true);
                    assert!(row["codeBytes"].as_u64().unwrap() > 300_000);
                } else {
                    assert!(row["code"].is_string());
                }
            }
            match page.get("nextCursor") {
                Some(next) => params = json!({ "limit": 1, "cursor": next }),
                None => break,
            }
        }
        seen.sort();
        ids.sort();
        assert_eq!(seen, ids, "pages cover every hook exactly once");
    }

    #[tokio::test]
    async fn schedule_accepts_fifty_char_name() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let name = "b".repeat(50);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": name,
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule with 50-char name");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.name, name);
        assert_eq!(hook.state, HookState::Scheduled);
        // Round-trips through list untouched.
        let listed = svc.hook_list_op(&ws, Some(&owner), false).await.unwrap();
        let hooks = listed["hooks"].as_array().unwrap();
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0]["name"], json!(name));
    }

    #[tokio::test]
    async fn schedule_persists_perpetual_flag_and_defaults() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "watcher",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                    "perpetual": true,
                }),
            )
            .await
            .expect("schedule perpetual");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert!(hook.perpetual);
        assert_eq!(hook.dispatch_count, 0);
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert!(stored.perpetual);
        // `hook.list` carries both fields (camelCase).
        let listed = svc.hook_list_op(&ws, Some(&owner), false).await.unwrap();
        let hooks = listed["hooks"].as_array().unwrap();
        assert_eq!(hooks[0]["perpetual"], json!(true));
        assert_eq!(hooks[0]["dispatchCount"], json!(0));

        // Omitting `perpetual` keeps the one-shot default.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "one-shot",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule one-shot");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert!(!hook.perpetual);
        assert!(!svc.store().get_hook(&hook.hook_id).await.unwrap().perpetual);
    }

    #[tokio::test]
    async fn schedule_runs_immediately_and_registers_task() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "poller",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        assert_eq!(out["dispatched"], json!(false));
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.state, HookState::Scheduled);
        assert_eq!(hook.run_count, 1);
        assert!(hook.next_run_at.is_some(), "nextRunAt persisted");
        assert!(hook_job_alive(&svc, &hook.hook_id).await, "task registered");
        // Immediate first run emitted run-completed + scheduled.
        let types = hook_event_types(&svc, &ws, &[HOOK_RUN_COMPLETED, HOOK_SCHEDULED]).await;
        assert!(types.contains(&HOOK_RUN_COMPLETED.to_string()), "{types:?}");
        assert!(types.contains(&HOOK_SCHEDULED.to_string()), "{types:?}");
        // list surfaces it.
        let listed = svc.hook_list_op(&ws, Some(&owner), false).await.unwrap();
        assert_eq!(listed["hooks"].as_array().unwrap().len(), 1);
    }

    /// Regression (intent-hq/intent#5307): `hook.list` is active-only by
    /// default, and `includeRetired` appends the terminal rows as a light
    /// projection — `code` / `lastState` / `lastLogs` omitted — while active
    /// rows keep the full shape (the FE chip row reads `code`). The
    /// unscoped (workspace-wide) and agent-scoped reads behave the same.
    #[tokio::test]
    async fn list_defaults_to_active_and_lightens_retired_rows() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // A dispatching hook retires on its validation run, carrying state
        // and logs the light projection must drop.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "retired",
                    "code": "console.log('fired'); \
                             return { dispatch: true, message: 'done', state: { n: 1 } };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule dispatching hook");
        assert_eq!(out["dispatched"], json!(true));
        let retired: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(retired.state, HookState::Dispatched);
        assert!(retired.last_state.is_some() && retired.last_logs.is_some());
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "active",
                    "code": "return { dispatch: false, state: { n: 2 } };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule active hook");
        let active: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(active.state, HookState::Scheduled);

        for agent in [None, Some(&owner)] {
            // Default: the active row only, full shape.
            let listed = svc.hook_list_op(&ws, agent, false).await.unwrap();
            let hooks = listed["hooks"].as_array().unwrap();
            assert_eq!(hooks.len(), 1, "active only by default: {listed}");
            assert_eq!(hooks[0]["hookId"], json!(active.hook_id));
            assert_eq!(hooks[0]["code"], json!(active.code));
            assert_eq!(hooks[0]["lastState"], json!("{\"n\":2}"));

            // includeRetired: both rows, oldest first; the retired one light.
            let listed = svc.hook_list_op(&ws, agent, true).await.unwrap();
            let hooks = listed["hooks"].as_array().unwrap();
            assert_eq!(hooks.len(), 2, "{listed}");
            let light = &hooks[0];
            assert_eq!(light["hookId"], json!(retired.hook_id));
            assert_eq!(light["state"], json!("dispatched"));
            assert_eq!(light["name"], json!("retired"));
            assert_eq!(light["agentId"], json!(owner));
            assert_eq!(light["runCount"], json!(1));
            assert_eq!(light["dispatchCount"], json!(1));
            assert_eq!(light["perpetual"], json!(false));
            assert!(light["createdAt"].is_string(), "{light}");
            for heavy in ["code", "lastState", "lastLogs"] {
                assert!(
                    light.get(heavy).is_none(),
                    "retired row must omit `{heavy}`: {light}"
                );
            }
            let full = &hooks[1];
            assert_eq!(full["hookId"], json!(active.hook_id));
            assert_eq!(full["code"], json!(active.code), "active row keeps code");
            assert_eq!(full["lastState"], json!("{\"n\":2}"));
        }
    }

    /// Idle-visibility gating: the `waitingOnHooks` stamp applied by every
    /// `agent:idle` emit site carries the owner's ACTIVE (scheduled/running)
    /// hooks only — light metadata, no code/logs — and is omitted entirely
    /// (never `[]`) when the agent owns no active hook.
    #[tokio::test]
    async fn annotate_waiting_on_hooks_stamps_only_when_active_hooks_exist() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // No hooks at all: nothing stamped.
        let mut data = json!({ "agentId": owner.0 });
        let stamped = svc.annotate_waiting_on_hooks(&owner, &mut data).await;
        assert!(stamped.is_empty());
        assert!(
            data.get("waitingOnHooks").is_none(),
            "field omitted when no active hooks: {data}"
        );

        // A terminal (dispatched) hook is not active: still nothing stamped.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "done-now",
                    "code": "return { dispatch: true, message: 'done' };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule dispatching hook");
        assert_eq!(out["dispatched"], json!(true));
        let mut data = json!({ "agentId": owner.0 });
        svc.annotate_waiting_on_hooks(&owner, &mut data).await;
        assert!(
            data.get("waitingOnHooks").is_none(),
            "terminal hooks never stamp: {data}"
        );

        // An active (scheduled) hook stamps the light entry.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "watcher",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule active hook");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        let mut data = json!({ "agentId": owner.0 });
        let stamped = svc.annotate_waiting_on_hooks(&owner, &mut data).await;
        assert_eq!(stamped.len(), 1);
        let entry = &data["waitingOnHooks"][0];
        assert_eq!(entry["hookId"], json!(hook.hook_id));
        assert_eq!(entry["name"], json!("watcher"));
        assert!(entry["nextRunAt"].is_string(), "{entry}");
        assert!(entry["expiresAt"].is_string(), "{entry}");
        // Payloads stay light: no code/lastState/logs.
        assert!(entry.get("code").is_none());
        assert!(entry.get("lastState").is_none());
        assert!(entry.get("lastLogs").is_none());
        // Another agent's idle is unaffected by this owner's hooks.
        let other = AgentId::from("agent-other");
        let mut data = json!({ "agentId": other.0 });
        svc.annotate_waiting_on_hooks(&other, &mut data).await;
        assert!(data.get("waitingOnHooks").is_none());
    }

    #[tokio::test]
    async fn immediate_dispatch_short_circuits_schedule() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "one-shot",
                    "code": "return { dispatch: true, message: 'done already' };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        assert_eq!(out["dispatched"], json!(true));
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.state, HookState::Dispatched);
        // A one-shot hook's sole fire must still be counted (monorepo review
        // nit): `dispatchCount` means "fires so far" for every hook, not
        // just perpetual ones.
        assert_eq!(hook.dispatch_count, 1);
        assert!(
            !hook_job_alive(&svc, &hook.hook_id).await,
            "no task spawned"
        );
        // Owner was woken with the dispatch message (store-only path — no
        // AgentManager attached in tests).
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        let last = session.messages.last().expect("wake message persisted");
        let text = serde_json::to_string(&last.content).unwrap();
        assert!(text.contains("done already"), "{text}");
        // The validation-run dispatch wake ends with the terminal note, and
        // its metadata marks the hook as no longer active.
        assert!(
            text.contains("now retired and will not run again"),
            "{text}"
        );
        assert!(text.contains("ws.hook.schedule"), "{text}");
        assert!(text.contains(r#""hookStillActive":false"#), "{text}");
        let types = hook_event_types(&svc, &ws, &[HOOK_DISPATCHED]).await;
        assert!(types.contains(&HOOK_DISPATCHED.to_string()), "{types:?}");
    }

    #[tokio::test]
    async fn perpetual_schedule_time_dispatch_persists_active_schedule() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "perpetual-now",
                    "code": "return { dispatch: true, message: 'fired at once' };",
                    "delayMs": 10_000,
                    "perpetual": true,
                }),
            )
            .await
            .expect("schedule perpetual dispatcher");
        // Unlike one-shot, a dispatching validation run still schedules.
        assert_eq!(out["dispatched"], json!(true));
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.state, HookState::Scheduled);
        assert!(hook.next_run_at.is_some(), "nextRunAt persisted");
        assert_eq!(hook.dispatch_count, 1);
        assert!(hook_job_alive(&svc, &hook.hook_id).await, "task spawned");
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Scheduled);
        assert_eq!(stored.dispatch_count, 1);
        // The wake note says the hook stays active to TTL, and the metadata
        // marks it still active.
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        let last = session.messages.last().expect("wake message persisted");
        let text = serde_json::to_string(&last.content).unwrap();
        assert!(text.contains("fired at once"), "{text}");
        assert!(text.contains("remains active until"), "{text}");
        assert!(
            text.contains(hook.expires_at.as_deref().expect("expiresAt set")),
            "{text}"
        );
        assert!(text.contains("ws.hook.cancel"), "{text}");
        assert!(text.contains(r#""hookStillActive":true"#), "{text}");
        // Never the one-shot retirement wording.
        assert!(!text.contains("retired"), "{text}");
        let types = hook_event_types(&svc, &ws, &[HOOK_DISPATCHED, HOOK_SCHEDULED]).await;
        assert!(types.contains(&HOOK_DISPATCHED.to_string()), "{types:?}");
        assert!(types.contains(&HOOK_SCHEDULED.to_string()), "{types:?}");
    }

    /// Schedule-time counterpart to `perpetual_dispatch_at_expiry_wakes_then_expires`:
    /// a perpetual validation run can outlive a very short TTL, and a
    /// dispatch landing at/after `expiresAt` must expire the hook instead of
    /// persisting a re-armed active schedule — the dispatch still wins (the
    /// owner is woken), but the hook never gets a scheduler task and its own
    /// wake must not contradict the immediately-following expiry notice.
    #[tokio::test]
    async fn perpetual_schedule_time_dispatch_at_expiry_expires_instead_of_scheduling() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let skew = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let svc = svc.with_hook_clock_skew(skew.clone());
        start_hook_jobs(&svc);
        // Skew "now" past the deadline before the validation run even
        // starts, so the dispatching first run is provably at/after expiry.
        skew.store(120_000, std::sync::atomic::Ordering::SeqCst);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "perpetual-expiring",
                    "code": "return { dispatch: true, message: 'last gasp at schedule' };",
                    "delayMs": 10_000,
                    "ttlMs": 10_000,
                    "perpetual": true,
                }),
            )
            .await
            .expect("schedule perpetual dispatcher at expiry");
        // The dispatch still wins (owner woken, dispatch counted)...
        assert_eq!(out["dispatched"], json!(true));
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        // ...but the hook is terminalized, not re-armed.
        assert_eq!(hook.state, HookState::Expired);
        assert!(hook.next_run_at.is_none(), "no reschedule after expiry");
        assert_eq!(hook.dispatch_count, 1, "the fire still counted");
        assert!(
            !hook_job_alive(&svc, &hook.hook_id).await,
            "no task spawned"
        );
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Expired);
        // The dispatch wake must not contradict the expiry notice: the
        // terminalized fire uses the one-shot note and stillActive=false.
        let dispatch_wake = wait_for_wake(&svc, &owner, "last gasp at schedule").await;
        assert!(!dispatch_wake.contains("remains active"), "{dispatch_wake}");
        assert!(
            dispatch_wake.contains(r#""hookStillActive":false"#),
            "{dispatch_wake}"
        );
        let expiry_wake = wait_for_wake(&svc, &owner, "expired after reaching its TTL").await;
        assert!(expiry_wake.contains("1 run, 1 dispatch"), "{expiry_wake}");
        let types = hook_event_types(&svc, &ws, &[HOOK_DISPATCHED, HOOK_EXPIRED]).await;
        assert!(types.contains(&HOOK_DISPATCHED.to_string()), "{types:?}");
        assert!(types.contains(&HOOK_EXPIRED.to_string()), "{types:?}");
        assert!(!types.contains(&HOOK_SCHEDULED.to_string()), "{types:?}");
    }

    #[tokio::test]
    async fn perpetual_dispatch_reschedules_and_counts_each_fire() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // The validation run sees "wait" and continues; flipping the note to
        // "go" makes every subsequent `runNow` dispatch — a perpetual hook
        // must survive each one.
        let mut probe = note(&ws, "perp-note", "wait");
        svc.store().insert_note(&probe).await.unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "perp-watch",
                    "code": "const n = await ws.note.read('perp-note'); \
                             if (n.content.includes('go')) { \
                               return { dispatch: true, message: 'still green' }; \
                             } \
                             return { dispatch: false };",
                    "delayMs": 10_000,
                    "perpetual": true,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.state, HookState::Scheduled);
        assert_eq!(hook.dispatch_count, 0);
        probe.content = "go".to_string();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&probe.workspace_id, &probe.id)
                    .await,
                &probe,
            )
            .await
            .unwrap();

        for fire in 1..=2 {
            svc.hook_run_now_op(&ws, &hook.hook_id)
                .await
                .expect("runNow");
            // Each fire counts, then returns the hook to an active,
            // rescheduled state with its task still alive.
            wait_for_hook(&svc, &hook.hook_id, |h| h.dispatch_count == fire).await;
            let h = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Scheduled).await;
            assert_eq!(h.run_count, fire + 1, "validation run plus {fire} fires");
            assert!(h.next_run_at.is_some(), "fresh nextRunAt after fire {fire}");
            assert!(
                hook_job_alive(&svc, &hook.hook_id).await,
                "task alive after fire"
            );
        }
        let text = wait_for_wake(&svc, &owner, "still green").await;
        assert!(text.contains("remains active until"), "{text}");
        assert!(text.contains(r#""hookStillActive":true"#), "{text}");
        assert!(!text.contains("retired"), "{text}");
    }

    #[tokio::test]
    async fn perpetual_dispatch_at_expiry_wakes_then_expires() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        // Same clock choreography as `in_flight_dispatch_at_expiry_still_wins`:
        // the dispatch wins (owner woken, dispatch counted), but a perpetual
        // fire at/after `expiresAt` expires instead of rescheduling.
        let skew = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let mut svc = svc.with_hook_clock_skew(skew.clone());
        let park = intent_services::feature_api::CompletionClassifyPark::new("hook eval");
        svc.set_hook_eval_park_for_test(park.clone());
        start_hook_jobs(&svc);
        let mut gate = note(&ws, "perp-exp-gate", "wait");
        svc.store().insert_note(&gate).await.unwrap();
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "perp-slow-dispatch".to_string(),
            code: "for (;;) { \
                     const n = await ws.note.read('perp-exp-gate'); \
                     if (n.content.includes('go')) { \
                       return { dispatch: true, message: 'last gasp' }; \
                     } \
                   }"
            .to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(60_000)),
            perpetual: true,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        // Running is persisted before the final expiry guard. Wait until
        // evaluation has passed that guard before moving the clock.
        park.wait_reached().await;
        skew.store(120_000, std::sync::atomic::Ordering::SeqCst);
        gate.content = "go".to_string();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&gate.workspace_id, &gate.id)
                    .await,
                &gate,
            )
            .await
            .unwrap();
        park.release();
        let expired = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Expired).await;
        assert_eq!(expired.run_count, 1);
        assert_eq!(expired.dispatch_count, 1, "the fire still counted");
        assert!(expired.next_run_at.is_none(), "no reschedule after expiry");
        // The dispatch wake landed, then the expiry notice. A perpetual fire
        // that lands at/after expiry is terminalized, not re-armed, so its
        // own wake must NOT claim "remains active" (that would contradict
        // the immediately-following expiry notice) and must carry
        // stillActive=false.
        let dispatch_wake = wait_for_wake(&svc, &owner, "last gasp").await;
        assert!(!dispatch_wake.contains("remains active"), "{dispatch_wake}");
        assert!(
            dispatch_wake.contains(r#""hookStillActive":false"#),
            "{dispatch_wake}"
        );
        assert!(
            !dispatch_wake.contains(r#""hookStillActive":true"#),
            "{dispatch_wake}"
        );
        let text = wait_for_wake(&svc, &owner, "expired after reaching its TTL").await;
        // Perpetual expiry reports runs AND dispatches.
        assert!(text.contains("1 run, 1 dispatch"), "{text}");
        assert!(!text.contains("without a dispatch"), "{text}");
        let types = hook_event_types(&svc, &ws, &[HOOK_DISPATCHED, HOOK_EXPIRED]).await;
        assert!(types.contains(&HOOK_DISPATCHED.to_string()), "{types:?}");
        assert!(types.contains(&HOOK_EXPIRED.to_string()), "{types:?}");
        // Task deregistered after the terminal outcome.
        let deadline = std::time::Instant::now() + poll_deadline();
        while hook_job_alive(&svc, &hook.hook_id).await {
            assert!(std::time::Instant::now() < deadline, "task not removed");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Every `ws.*` call a hook script makes reaches the service as the
    /// hook's owning agent (`Caller::Agent { owner }`), even though the run
    /// itself is bound to `Caller::Daemon`: agent-only checks (the
    /// last-top-level retire guard, self-queue redaction, …) must hold from
    /// a hook exactly as in the owner's own turn. The probe covers frames
    /// from several namespaces, including ones the retired per-method
    /// allowlist never re-scoped (`workspace.info`, `note.list`).
    #[tokio::test]
    async fn hook_calls_reach_the_service_as_the_owning_agent() {
        struct ProbeApi {
            ws: Workspace,
            seen: std::sync::Mutex<Vec<(&'static str, Option<intent_core::Caller>)>>,
        }
        impl ProbeApi {
            fn record(&self, what: &'static str) {
                self.seen
                    .lock()
                    .unwrap()
                    .push((what, intent_core::current_caller()));
            }
        }
        impl WorkspaceApi for ProbeApi {
            fn get_workspace(
                &self,
                _id: WorkspaceId,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<Workspace>> {
                self.record("get_workspace");
                let snapshot = self.ws.clone();
                Box::pin(async move { Ok(snapshot) })
            }
            fn list_notes<'a>(
                &'a self,
                _workspace_id: &'a WorkspaceId,
            ) -> intent_core::BoxFuture<'a, intent_core::Result<Vec<intent_core::Note>>>
            {
                self.record("list_notes");
                Box::pin(async { Ok(Vec::new()) })
            }
            fn agent_retire(
                &self,
                _agent_id: AgentId,
                _workspace_id: Option<WorkspaceId>,
                _reason: Option<String>,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
                self.record("agent_retire");
                Box::pin(async { Ok(json!({ "success": true, "retiredAt": "t" })) })
            }
        }
        let ws = WorkspaceId::new();
        let owner = AgentId::from("agent-hooks");
        let api = Arc::new(ProbeApi {
            ws: workspace(&ws),
            seen: std::sync::Mutex::new(Vec::new()),
        });
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws,
            agent_id: owner.clone(),
            name: "caller-probe".to_string(),
            code: "await ws.workspace.info(); await ws.note.list(); \
                   await ws.agent.retire('probe'); return { dispatch: false };"
                .to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: None,
            perpetual: false,
            dispatch_count: 0,
        };
        let outcome = run_hook_script(
            api.clone(),
            &hook,
            Duration::from_secs(10),
            &hook_agent_features(AgentFeaturesSettings::default()),
            false,
            None,
        )
        .await;
        assert!(
            matches!(outcome, RunOutcome::Continue { .. }),
            "probe script must complete without dispatching"
        );
        let seen = api.seen.lock().unwrap().clone();
        let reached: Vec<_> = seen.iter().map(|(what, _)| *what).collect();
        for what in ["get_workspace", "list_notes", "agent_retire"] {
            assert!(reached.contains(&what), "{what} not reached: {seen:?}");
        }
        let owner_caller = Some(intent_core::Caller::Agent { agent_id: owner });
        assert!(
            seen.iter().all(|(_, caller)| caller == &owner_caller),
            "a hook call reached the service without the owner's identity: {seen:?}"
        );
    }

    /// `ws.desktop` is a hook-only exception: absent from the prelude and its
    /// frames refused, so a background hook never drives the desktop even
    /// though it otherwise acts as its owner.
    #[tokio::test]
    async fn hook_runs_cannot_control_the_desktop() {
        struct NoApi;
        impl WorkspaceApi for NoApi {}
        let ws = WorkspaceId::new();
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws,
            agent_id: AgentId::from("agent-hooks"),
            name: "desktop-probe".to_string(),
            code: "const installed = typeof ws.desktop; \
                   let refused = ''; \
                   try { await host({ method: 'desktop.startControl', args: {} }); } \
                   catch (e) { refused = String(e); } \
                   return { dispatch: true, message: installed + '|' + refused };"
                .to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: None,
            perpetual: false,
            dispatch_count: 0,
        };
        let outcome = run_hook_script(
            Arc::new(NoApi),
            &hook,
            Duration::from_secs(10),
            &hook_agent_features(AgentFeaturesSettings::default()),
            false,
            None,
        )
        .await;
        let RunOutcome::Dispatch { message, .. } = outcome else {
            panic!("desktop probe must dispatch its findings");
        };
        let (installed, refused) = message.split_once('|').expect("probe message");
        assert_eq!(installed, "undefined");
        assert!(refused.contains("desktopControl = false"), "{refused}");
    }

    #[tokio::test]
    async fn schedule_rejects_when_first_run_throws() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "broken",
                    "code": "throw new Error('boom');",
                    "delayMs": 10_000,
                }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("first run failed"), "{err}");
        assert!(err.to_string().contains("boom"), "{err}");
        let hooks = svc.store().list_hooks_by_agent(&owner).await.unwrap();
        assert!(hooks.is_empty(), "failed validation run persists nothing");
    }

    // The hook bridge threads the hook eval budget (60s by default) into the
    // bindings, so `ws.script.run`'s `timeoutSeconds` ceiling is budget − 5s
    // = 55s — not the 25s the `workspace_api` default budget would give. The
    // nonexistent script id never spawns anything: the ceiling check fires
    // before the service call, so the schedule-time validation run fails
    // immediately with the rejection text.
    #[tokio::test]
    async fn hook_script_run_ceiling_follows_default_hook_budget() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "over-budget-run",
                    "code": "return await ws.script.run('no-such-script', { timeoutSeconds: 56 })",
                    "delayMs": 10_000,
                }),
            )
            .await
            .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("first run failed"), "{text}");
        assert!(text.contains("timeoutSeconds 56 exceeds"), "{text}");
        assert!(text.contains("ceiling 55s, budget 60s"), "{text}");
    }

    // Right at the hook ceiling (55s) the request is NOT rejected by the
    // budget check: the call reaches the service layer, which fails on the
    // unknown script id instead — proving the ceiling moved past the 25s
    // `workspace_api` default without waiting 55s for a real process.
    #[tokio::test]
    async fn hook_script_run_at_hook_ceiling_reaches_service_layer() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "at-ceiling-run",
                    "code": "return await ws.script.run('no-such-script', { timeoutSeconds: 55 })",
                    "delayMs": 10_000,
                }),
            )
            .await
            .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("first run failed"), "{text}");
        assert!(!text.contains("exceeds"), "{text}");
        assert!(text.contains("no-such-script"), "{text}");
    }

    // The ceiling tracks the injected hook eval budget, not a constant: with
    // a 20s budget the ceiling is 15s and 16s is rejected with the budget
    // named in the message.
    #[tokio::test]
    async fn hook_script_run_ceiling_follows_overridden_hook_budget() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let svc = svc.with_hook_eval_timeout(Duration::from_secs(20));
        start_hook_jobs(&svc);
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "over-short-budget-run",
                    "code": "return await ws.script.run('no-such-script', { timeoutSeconds: 16 })",
                    "delayMs": 10_000,
                }),
            )
            .await
            .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("timeoutSeconds 16 exceeds"), "{text}");
        assert!(text.contains("ceiling 15s, budget 20s"), "{text}");
    }

    #[tokio::test]
    async fn per_agent_cap_is_enforced() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let svc = svc.with_hooks_max_per_agent(2);
        start_hook_jobs(&svc);
        for i in 0..2 {
            svc.hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": format!("hook-{i}"),
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule under cap");
        }
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "one-too-many",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("max 2"), "{err}");
    }

    /// `a_hook_wake_is_delivered_once`: a crash between a hook's terminal
    /// write and the owner's wake leaves the wake in the hook's outbox, and
    /// the outbox job delivers it once; a second delivery (a crash after the
    /// delivery, before the outbox was cleared) is a no-op, because the wake
    /// keeps its deterministic id as the owner's message id.
    #[tokio::test]
    async fn a_hook_wake_is_delivered_once() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "crash-window".to_string(),
            code: "return { dispatch: true, message: 'x' };".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Dispatched,
            created_at: now_iso(),
            last_run_at: Some(now_iso()),
            next_run_at: None,
            run_count: 1,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(MAX_HOOK_TTL_MS)),
            perpetual: false,
            dispatch_count: 1,
        };
        let wake = svc.hook_wake(&hook, "the crash-window wake", "dispatched");
        assert_eq!(wake.id, format!("hook-wake:{}:1", hook.hook_id.0));
        // The terminal write committed with its wake; the process died
        // before the delivery.
        svc.store()
            .insert_hook_with_wakes(&hook, wakes_json(std::slice::from_ref(&wake)).as_deref())
            .await
            .unwrap();
        let later = OffsetDateTime::now_utc() + time::Duration::seconds(1);
        assert_eq!(svc.redeliver_hook_wakes(later).await.unwrap(), 1);
        assert_eq!(
            wait_for_wake_count(&svc, &owner, "the crash-window wake", 1).await,
            1
        );
        assert!(
            svc.store().hook_pending_wakes().await.unwrap().is_empty(),
            "delivery clears the outbox"
        );
        assert_eq!(svc.redeliver_hook_wakes(later).await.unwrap(), 0);

        // Delivered, but the outbox was not cleared: the redelivery is a
        // no-op.
        svc.deliver_hook_wakes(&hook, std::slice::from_ref(&wake))
            .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(wake_count(&svc, &owner, "the crash-window wake").await, 1);
    }

    #[tokio::test]
    async fn run_now_dispatch_wakes_owner_and_terminates() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // The script polls a note through the real `ws.*` bindings: the first
        // (validation) run sees "wait" and continues; the test then flips the
        // note to "go" and triggers a `runNow`, exercising the periodic
        // re-run → dispatch contract without waiting out the 10s floor.
        let mut probe = note(&ws, "ci-note", "wait");
        svc.store().insert_note(&probe).await.unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "ci-watch",
                    "code": "const n = await ws.note.read('ci-note'); \
                             if (n.content.includes('go')) { \
                               return { dispatch: true, message: 'CI is green' }; \
                             } \
                             return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.state, HookState::Scheduled);
        probe.content = "go".to_string();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&probe.workspace_id, &probe.id)
                    .await,
                &probe,
            )
            .await
            .unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Dispatched).await;
        assert_eq!(hook.run_count, 2);
        assert!(hook.next_run_at.is_none());
        // The one-shot hook's sole fire must be counted (monorepo review
        // nit): `dispatchCount` means "fires so far" for every hook.
        assert_eq!(hook.dispatch_count, 1);
        let text = wait_for_wake(&svc, &owner, "CI is green").await;
        // The scheduler-run dispatch wake ends with the terminal note, and
        // its metadata marks the hook as no longer active.
        assert!(
            text.contains("now retired and will not run again"),
            "{text}"
        );
        assert!(text.contains(r#""hookStillActive":false"#), "{text}");
        // Task deregistered after the terminal outcome.
        let deadline = std::time::Instant::now() + poll_deadline();
        while hook_job_alive(&svc, &hook.hook_id).await {
            assert!(std::time::Instant::now() < deadline, "task not removed");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn shutdown_nested_committed_hook_dispatch_keeps_one_durable_wake() {
        shutdown_nested_committed_validation(false).await;
    }

    #[tokio::test]
    async fn shutdown_nested_expired_perpetual_validation_preserves_wakes() {
        shutdown_nested_committed_validation(true).await;
    }

    async fn shutdown_nested_committed_validation(expired_perpetual: bool) {
        use intent_services::feature_api::agent_manager::{AgentManager, BusEventSink};
        let (_tmp, _root, mut svc, ws, owner) = setup().await;
        if expired_perpetual {
            // Child TTL is ten seconds; the parent's default TTL is a day.
            svc = svc.with_hook_clock_skew(Arc::new(std::sync::atomic::AtomicI64::new(20_000)));
        }
        let park = intent_services::feature_api::CompletionClassifyPark::new("hook wake");
        svc.set_hook_wake_park_for_test(park.clone());
        start_hook_jobs(&svc);
        let mgr = Arc::new(AgentManager::new(
            svc.clone(),
            Arc::new(BusEventSink::new(svc.feature_event_bus().cloned().unwrap())),
            8,
        ));
        svc.attach_agent_manager(&mgr);
        let mut probe = note(&ws, "nested-shutdown-probe", "wait");
        svc.store().insert_note(&probe).await.unwrap();
        let code = r#"
            const n = await ws.note.read('nested-shutdown-probe');
            if (!n.content.includes('go')) return {dispatch:false};
            await ws.hook.schedule({name:'nested committed child',delayMs:600000,ttlMs:10000,perpetual:EXPIRED_PERPETUAL,
                code:"console.log('child evaluated once'); return {dispatch:true,message:'preserve nested committed wake'};"});
            return {dispatch:false};
        "#;
        let code = code.replace(
            "EXPIRED_PERPETUAL",
            if expired_perpetual { "true" } else { "false" },
        );
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name":"nested shutdown parent", "delayMs":600_000, "code":code
                }),
            )
            .await
            .unwrap();
        let parent: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        probe.content = "go".into();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&probe.workspace_id, &probe.id)
                    .await,
                &probe,
            )
            .await
            .unwrap();
        svc.hook_run_now_op(&ws, &parent.hook_id).await.unwrap();
        park.wait_reached().await;
        let child = svc
            .store()
            .list_hooks_by_agent(&owner)
            .await
            .unwrap()
            .into_iter()
            .find(|h| h.name == "nested committed child")
            .unwrap();
        let terminal = if expired_perpetual {
            HookState::Expired
        } else {
            HookState::Dispatched
        };
        assert_eq!(child.state, terminal);
        assert_eq!(child.run_count, 1);
        mgr.begin_shutdown();
        mgr.checkpoint_shutdown().await;
        let draining = svc.clone();
        let shutdown = tokio::spawn(async move {
            draining.shutdown_agent_deliveries().await;
        });
        park.release();
        if expired_perpetual {
            // Expired perpetual validation sends a dispatch and an expiry notice.
            park.wait_reached().await;
            park.release();
        }
        tokio::time::timeout(poll_deadline(), shutdown)
            .await
            .unwrap()
            .unwrap();
        mgr.shutdown().await;
        let restarted =
            crate::test_runtime::with_runtime(Services::new_isolated(svc.store().clone()));
        restarted.rehydrate_agent_queues().await.unwrap();
        let queue = restarted.queue_snapshot_for_test(&owner);
        assert_eq!(
            queue.len(),
            if expired_perpetual { 2 } else { 1 },
            "cancelling the parent evaluator must not discard its child's committed wake"
        );
        assert!(queue[0]["content"]
            .as_str()
            .unwrap()
            .contains("preserve nested committed wake"));
        restarted.rehydrate_agent_queues().await.unwrap();
        assert_eq!(restarted.queue_snapshot_for_test(&owner).len(), queue.len());
        assert_eq!(
            queue
                .iter()
                .filter(|entry| entry["content"]
                    .as_str()
                    .unwrap()
                    .contains("preserve nested committed wake"))
                .count(),
            1
        );
        let recovered = restarted.store().get_hook(&child.hook_id).await.unwrap();
        assert_eq!(recovered.state, terminal);
        assert_eq!(
            recovered.run_count, 1,
            "recovery must not rerun the committed child script"
        );
    }

    #[tokio::test]
    async fn shutdown_committed_hook_dispatch_keeps_one_durable_wake() {
        use intent_services::feature_api::agent_manager::{AgentManager, BusEventSink};
        use std::sync::Arc;
        let (_tmp, _root, mut svc, ws, owner) = setup().await;
        let park = intent_services::feature_api::CompletionClassifyPark::new("hook wake");
        svc.set_hook_wake_park_for_test(park.clone());
        let mgr = Arc::new(AgentManager::new(
            svc.clone(),
            Arc::new(BusEventSink::new(svc.feature_event_bus().cloned().unwrap())),
            8,
        ));
        svc.attach_agent_manager(&mgr);
        start_hook_jobs(&svc);
        let mut probe = note(&ws, "shutdown-probe", "wait");
        svc.store().insert_note(&probe).await.unwrap();
        let out = svc.hook_schedule_op(&ws, &owner, &json!({
            "name": "shutdown-committed",
            "code": "const n = await ws.note.read('shutdown-probe'); return {dispatch:n.content.includes('go'),message:'keep committed wake'};",
            "delayMs": 10000
        })).await.unwrap();
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        probe.content = "go".into();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&probe.workspace_id, &probe.id)
                    .await,
                &probe,
            )
            .await
            .unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id).await.unwrap();
        park.wait_reached().await;
        assert_eq!(
            svc.store().get_hook(&hook.hook_id).await.unwrap().state,
            HookState::Dispatched
        );
        assert!(mgr.try_begin_turn_for_test(&owner, &ws).await.is_some());
        svc.set_live_turn(
            &owner,
            "committed-hook-partial",
            vec![json!({"type":"text","text":"save before waiting"})],
        );
        svc.enqueue_message_with_id_for_test(
            &owner,
            Some("committed-hook-popped".into()),
            "popped payload".into(),
            None,
            None,
            None,
            false,
            intent_core::MessageOrigin::User,
        );
        svc.persist_queue_snapshot_for_test(&owner).await;
        let (_entry, draining) = svc.dequeue_message_draining_for_test(&owner).unwrap();
        svc.persist_queue_snapshot_for_test(&owner).await;
        mgr.begin_shutdown();
        // A committed tail may still be waiting on event publication. Recovery
        // must already be durable before shutdown awaits that tail.
        tokio::time::timeout(poll_deadline(), mgr.checkpoint_shutdown())
            .await
            .unwrap();
        assert!(svc
            .store()
            .get_interrupted_agent(&owner)
            .await
            .unwrap()
            .is_some());
        assert!(svc
            .store()
            .get_agent_message_by_id(&owner, "committed-hook-partial")
            .await
            .unwrap()
            .is_some());
        assert_eq!(svc.store().load_all_agent_queues().await.unwrap().len(), 1);
        let shutdown_svc = svc.clone();
        let shutdown = tokio::spawn(async move {
            shutdown_svc.shutdown_agent_deliveries().await;
        });
        while !svc.feature_delivery_tasks().is_closed() {
            tokio::task::yield_now().await;
        }
        park.release();
        tokio::time::timeout(poll_deadline(), shutdown)
            .await
            .unwrap()
            .unwrap();
        mgr.shutdown().await;
        drop(draining);
        let restarted =
            crate::test_runtime::with_runtime(Services::new_isolated(svc.store().clone()));
        restarted.rehydrate_agent_queues().await.unwrap();
        // The committed dispatch's wake survives the shutdown exactly once,
        // wherever the race between its delivery and the shutdown left it:
        // in the durable queue, in the owner's messages (persisted for the
        // interrupted turn's recovery) or still in the hook's outbox. One
        // outbox pass, as the restarted process's runner makes, settles it:
        // an undelivered wake is delivered (this test's restarted `Services`
        // has no agent manager, so as the owner's message under its
        // deterministic id), a delivered one is recognised by that id and
        // only cleared.
        let later = OffsetDateTime::now_utc() + Duration::from_secs(1);
        let delivered = restarted.redeliver_hook_wakes(later).await.unwrap();
        assert!(delivered <= 1, "{delivered}");
        assert!(
            svc.store().hook_pending_wakes().await.unwrap().is_empty(),
            "the outbox pass settles the wake"
        );
        let queue = restarted.queue_snapshot_for_test(&owner);
        assert_eq!(queue[0]["id"], "committed-hook-popped");
        let queued = queue
            .iter()
            .filter(|e| {
                e["content"]
                    .as_str()
                    .unwrap()
                    .contains("keep committed wake")
            })
            .count();
        let wake_id = format!("hook-wake:{}:1", hook.hook_id.0);
        let as_message = svc
            .store()
            .get_agent_message_by_id(&owner, &wake_id)
            .await
            .unwrap()
            .is_some();
        assert_eq!(
            queued + usize::from(as_message),
            1,
            "committed hook dispatch must survive scheduler shutdown exactly once: {queue:?}"
        );
        assert_eq!(
            restarted.redeliver_hook_wakes(later).await.unwrap(),
            0,
            "a settled wake is not redelivered"
        );
        assert!(mgr.list_busy().is_empty());
        assert_eq!(
            svc.store().get_hook(&hook.hook_id).await.unwrap().run_count,
            2
        );
    }

    #[tokio::test]
    async fn shutdown_cancels_hook_evaluation_and_persists_recovery() {
        use intent_services::feature_api::agent_manager::{AgentManager, BusEventSink};
        use std::sync::Arc;
        let (_tmp, _root, mut svc, ws, owner) = setup().await;
        let park = intent_services::feature_api::CompletionClassifyPark::new("hook eval");
        svc.set_hook_eval_park_for_test(park.clone());
        let mgr = Arc::new(AgentManager::new(
            svc.clone(),
            Arc::new(BusEventSink::new(svc.feature_event_bus().cloned().unwrap())),
            8,
        ));
        svc.attach_agent_manager(&mgr);
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "parked-evaluation", "code": "return {dispatch:false};", "delayMs":10000
                }),
            )
            .await
            .unwrap();
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id).await.unwrap();
        park.wait_reached().await;
        assert!(mgr.try_begin_turn_for_test(&owner, &ws).await.is_some());
        svc.set_live_turn(
            &owner,
            "hook-shutdown-partial",
            vec![json!({"type":"text","text":"partial output"})],
        );
        svc.enqueue_message_with_id_for_test(
            &owner,
            Some("hook-shutdown-queue".into()),
            "keep payload".into(),
            None,
            None,
            None,
            false,
            intent_core::MessageOrigin::User,
        );
        svc.persist_queue_snapshot_for_test(&owner).await;
        let (_entry, draining) = svc.dequeue_message_draining_for_test(&owner).unwrap();
        svc.persist_queue_snapshot_for_test(&owner).await;
        let shutdown_mgr = mgr.clone();
        let mut shutdown = tokio::spawn(async move {
            shutdown_mgr.shutdown().await;
        });
        let timely = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            &mut shutdown,
        )
        .await
        .is_ok();
        // Always release the fixture before asserting the expected baseline failure.
        park.release();
        if !timely {
            tokio::time::timeout(poll_deadline(), shutdown)
                .await
                .unwrap()
                .unwrap();
        }
        drop(draining);
        assert!(
            timely,
            "shutdown must cancel evaluation before waiting out the hook budget"
        );
        let restarted =
            crate::test_runtime::with_runtime(Services::new_isolated(svc.store().clone()));
        restarted.rehydrate_agent_queues().await.unwrap();
        assert_eq!(
            restarted.queue_snapshot_for_test(&owner)[0]["id"],
            "hook-shutdown-queue"
        );
        assert!(svc
            .store()
            .get_interrupted_agent(&owner)
            .await
            .unwrap()
            .is_some());
        assert!(svc
            .store()
            .get_agent_message_by_id(&owner, "hook-shutdown-partial")
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            svc.store().get_hook(&hook.hook_id).await.unwrap().state,
            HookState::Running
        );
    }

    #[tokio::test]
    async fn throwing_run_evicts_and_wakes_owner() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Seed a scheduled row directly (the throwing script would fail the
        // schedule-time validation run); its insert writes its job row.
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "will-throw".to_string(),
            code: "throw new Error('kaput');".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(MAX_HOOK_TTL_MS)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Evicted).await;
        assert!(hook.last_error.as_deref().unwrap().contains("kaput"));
        let types = hook_event_types(&svc, &ws, &[HOOK_EVICTED]).await;
        assert!(types.contains(&HOOK_EVICTED.to_string()), "{types:?}");
        let text = wait_for_wake(&svc, &owner, "evicted").await;
        assert!(text.contains("kaput"), "{text}");
        // The eviction wake ends with the will-not-run-again note; only
        // dispatched wakes carry the hookStillActive metadata flag.
        assert!(text.contains("will not run again"), "{text}");
        assert!(text.contains("ws.hook.schedule"), "{text}");
        assert!(!text.contains("hookStillActive"), "{text}");
    }

    #[tokio::test]
    async fn timeout_run_evicts_and_wakes_owner() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let svc = svc.with_hook_eval_timeout(Duration::from_millis(200));
        start_hook_jobs(&svc);
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "spinner".to_string(),
            code: "for (;;) {}".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(MAX_HOOK_TTL_MS)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Evicted).await;
        assert!(
            hook.last_error.as_deref().unwrap().contains("timed out"),
            "{:?}",
            hook.last_error
        );
        // Timeout kills the eval before the console capture can return: the
        // logs from that run are lost and last_logs stays untouched.
        assert_eq!(hook.last_logs, None);
        let text = wait_for_wake(&svc, &owner, "evicted").await;
        // The eviction wake ends with the will-not-run-again note.
        assert!(text.contains("will not run again"), "{text}");
    }

    /// Build a fault injector that fails `step` with a pool-style
    /// `Error::Internal` for the first `failures` attempts (any step) and
    /// records every attempt it saw.
    fn store_fault(
        step: &'static str,
        failures: usize,
    ) -> (HookStoreFault, Arc<Mutex<Vec<&'static str>>>) {
        let seen: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let mut remaining = failures;
        let fault: HookStoreFault = Arc::new(Mutex::new(Box::new(move |name: &str| {
            if name != step {
                return None;
            }
            // `step` is a static string; map the dynamic name back for the log.
            log.lock().unwrap().push(step);
            if remaining == 0 {
                return None;
            }
            remaining -= 1;
            Some(Error::Internal(
                "pool timed out while waiting for an open connection".to_string(),
            ))
        })));
        (fault, seen)
    }

    /// Script that appends a `tick` to the `runs` note — a script-execution
    /// counter independent of hook bookkeeping — and continues with a state
    /// counter.
    const TICK_SCRIPT: &str = "await ws.note.add('runs', { content: 'tick' }); \
                               return { dispatch: false, state: { n: (hookState?.n ?? 0) + 1 } };";
    /// [`TICK_SCRIPT`] plus a `ws.host.exec` whose exit code changes every
    /// run, so each run's `lastError` summary differs and is persisted.
    const TICK_EXEC_SCRIPT: &str = "const n = (hookState?.n ?? 0) + 1; \
                                    await ws.note.add('runs', { content: 'tick' }); \
                                    await ws.host.exec({ command: 'sh', args: ['-c', 'exit ' + (2 + n)] }); \
                                    return { dispatch: false, state: { n } };";
    /// [`TICK_SCRIPT`]'s dispatching sibling: continues until the `gate`
    /// note reads `go`, then dispatches `flaky-fire`.
    const TICK_DISPATCH_SCRIPT: &str = "await ws.note.add('runs', { content: 'tick' }); \
                                        const g = await ws.note.read('gate'); \
                                        if (g.content.includes('go')) { \
                                          return { dispatch: true, message: 'flaky-fire' }; \
                                        } \
                                        return { dispatch: false };";

    struct FlakyHook {
        _tmp: TempDb,
        _root: tempfile::TempDir,
        svc: Services,
        ws: WorkspaceId,
        owner: AgentId,
        id: HookId,
        seen: Arc<Mutex<Vec<&'static str>>>,
    }

    /// Schedule a hook running `code` with `step` failing for the first
    /// `HOOK_STORE_RETRY_ATTEMPTS - 1` attempts. The validation run persists
    /// via `insert_hook` (outside the retried steps), so it passes and
    /// counts one tick.
    async fn flaky_hook(step: &'static str, code: &str, perpetual: bool) -> FlakyHook {
        let (tmp, root, svc, ws, owner) = setup().await;
        let (fault, seen) = store_fault(step, (HOOK_STORE_RETRY_ATTEMPTS - 1) as usize);
        let svc = svc
            .with_hook_store_retry_base(Duration::from_millis(5))
            .with_hook_store_fault(fault);
        start_hook_jobs(&svc);
        svc.store()
            .insert_note(&note(&ws, "runs", ""))
            .await
            .unwrap();
        svc.store()
            .insert_note(&note(&ws, "gate", "wait"))
            .await
            .unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": format!("flaky-{step}"),
                    "code": code,
                    "delayMs": 10_000,
                    "perpetual": perpetual,
                }),
            )
            .await
            .expect("schedule");
        assert_eq!(out["dispatched"], json!(false), "{step}");
        let id = HookId(out["hook"]["hookId"].as_str().unwrap().to_string());
        assert_eq!(
            ticks(&svc, &ws).await,
            1,
            "{step}: validation run executed once"
        );
        FlakyHook {
            _tmp: tmp,
            _root: root,
            svc,
            ws,
            owner,
            id,
            seen,
        }
    }

    /// Number of script executions recorded in the `runs` note.
    async fn ticks(svc: &Services, ws: &WorkspaceId) -> usize {
        let note = svc
            .store()
            .get_note(ws, &intent_core::NoteId::from("runs"))
            .await
            .expect("runs note");
        note.content.matches("tick").count()
    }

    /// Flip the `gate` note so [`TICK_DISPATCH_SCRIPT`] dispatches.
    async fn open_gate(svc: &Services, ws: &WorkspaceId) {
        let mut gate = svc
            .store()
            .get_note(ws, &intent_core::NoteId::from("gate"))
            .await
            .expect("gate note");
        gate.content = "go".to_string();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&gate.workspace_id, &gate.id)
                    .await,
                &gate,
            )
            .await
            .unwrap();
    }

    /// Number of the owner's persisted messages containing `needle`.
    async fn wake_count(svc: &Services, owner: &AgentId, needle: &str) -> usize {
        let session = svc
            .store()
            .get_agent_session_with_transcript(owner)
            .await
            .unwrap();
        session
            .messages
            .iter()
            .filter(|m| serde_json::to_string(m).unwrap().contains(needle))
            .count()
    }

    /// Poll until the owner has at least `n` messages containing `needle`
    /// (the wake lands after the state a test gated on), then return the
    /// count so the caller can assert it is exactly `n`.
    async fn wait_for_wake_count(svc: &Services, owner: &AgentId, needle: &str, n: usize) -> usize {
        let deadline = std::time::Instant::now() + poll_deadline();
        loop {
            let count = wake_count(svc, owner, needle).await;
            if count >= n || std::time::Instant::now() >= deadline {
                return count;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// A transient store failure on any pre- or post-run persistence step of
    /// a continuing run is retried, not fatal (intent-hq/intent#5035): the
    /// script executes exactly once for that run, the hook returns to
    /// `scheduled` with a fresh `nextRunAt` and its state persisted, the owner
    /// is never woken with an eviction, and the following scheduled run
    /// executes exactly once more.
    #[tokio::test]
    async fn transient_store_error_on_persistence_retries_instead_of_evicting() {
        for step in ["get_hook", "update_hook_state(running)", "record_hook_run"] {
            let h = flaky_hook(step, TICK_SCRIPT, false).await;
            h.svc.hook_run_now_op(&h.ws, &h.id).await.expect("runNow");
            let hook = wait_for_hook(&h.svc, &h.id, |x| {
                x.run_count == 2 && x.state == HookState::Scheduled
            })
            .await;
            assert_eq!(hook.last_state.as_deref(), Some(r#"{"n":2}"#), "{step}");
            assert!(hook.next_run_at.is_some(), "{step}: rescheduled");
            assert_eq!(hook.last_error, None, "{step}");
            assert_eq!(ticks(&h.svc, &h.ws).await, 2, "{step}: script ran once");
            assert_eq!(
                h.seen.lock().unwrap().len(),
                HOOK_STORE_RETRY_ATTEMPTS as usize,
                "{step}: {:?}",
                h.seen.lock().unwrap()
            );
            assert!(
                hook_job_alive(&h.svc, &h.id).await,
                "{step}: task must stay alive"
            );
            // The next scheduled run occurs exactly once; the step now
            // succeeds on its first attempt.
            h.svc
                .hook_run_now_op(&h.ws, &h.id)
                .await
                .expect("runNow again");
            let hook = wait_for_hook(&h.svc, &h.id, |x| {
                x.run_count == 3 && x.state == HookState::Scheduled
            })
            .await;
            assert_eq!(hook.last_state.as_deref(), Some(r#"{"n":3}"#), "{step}");
            assert_eq!(ticks(&h.svc, &h.ws).await, 3, "{step}: next run ran once");
            assert_eq!(
                h.seen.lock().unwrap().len(),
                HOOK_STORE_RETRY_ATTEMPTS as usize + 1,
                "{step}"
            );
            assert_eq!(
                wake_count(&h.svc, &h.owner, "store error").await,
                0,
                "{step}"
            );
            let types = hook_event_types(&h.svc, &h.ws, &[HOOK_RUN_COMPLETED]).await;
            assert!(
                !types.contains(&HOOK_EVICTED.to_string()),
                "{step}: {types:?}"
            );
        }
    }

    /// The post-run `lastError` write (a run whose `ws.host.exec` summary
    /// changed) recovers from a transient failure the same way, and the
    /// following run persists its own summary.
    #[tokio::test]
    async fn transient_store_error_on_last_error_persistence_recovers() {
        let h = flaky_hook("record_hook_run", TICK_EXEC_SCRIPT, false).await;
        h.svc.hook_run_now_op(&h.ws, &h.id).await.expect("runNow");
        let hook = wait_for_hook(&h.svc, &h.id, |x| {
            x.run_count == 2 && x.state == HookState::Scheduled
        })
        .await;
        let err = hook.last_error.as_deref().expect("lastError persisted");
        assert!(err.contains("exit code 4"), "{err}");
        assert_eq!(ticks(&h.svc, &h.ws).await, 2);
        assert_eq!(
            h.seen.lock().unwrap().len(),
            HOOK_STORE_RETRY_ATTEMPTS as usize
        );
        h.svc
            .hook_run_now_op(&h.ws, &h.id)
            .await
            .expect("runNow again");
        let hook = wait_for_hook(&h.svc, &h.id, |x| {
            x.run_count == 3 && x.state == HookState::Scheduled
        })
        .await;
        let err = hook.last_error.as_deref().expect("lastError persisted");
        assert!(err.contains("exit code 5"), "{err}");
        assert_eq!(ticks(&h.svc, &h.ws).await, 3);
        assert_eq!(wake_count(&h.svc, &h.owner, "store error").await, 0);
    }

    /// A transient store failure on any persistence step of a dispatching
    /// run still delivers exactly ONE dispatch wake: the script executes
    /// once, the fire is counted once, and the hook lands `dispatched`.
    #[tokio::test]
    async fn transient_store_error_on_dispatch_wakes_owner_once() {
        for step in ["record_hook_run"] {
            let h = flaky_hook(step, TICK_DISPATCH_SCRIPT, false).await;
            open_gate(&h.svc, &h.ws).await;
            h.svc.hook_run_now_op(&h.ws, &h.id).await.expect("runNow");
            let hook = wait_for_hook(&h.svc, &h.id, |x| x.state == HookState::Dispatched).await;
            wait_for_task_exit(&h.svc, &h.id).await;
            assert_eq!(hook.run_count, 2, "{step}");
            assert_eq!(hook.dispatch_count, 1, "{step}: fire counted once");
            assert_eq!(ticks(&h.svc, &h.ws).await, 2, "{step}: script ran once");
            assert_eq!(
                h.seen.lock().unwrap().len(),
                HOOK_STORE_RETRY_ATTEMPTS as usize,
                "{step}"
            );
            assert_eq!(
                wait_for_wake_count(&h.svc, &h.owner, "flaky-fire", 1).await,
                1,
                "{step}: exactly one dispatch wake"
            );
            assert_eq!(
                wake_count(&h.svc, &h.owner, "store error").await,
                0,
                "{step}"
            );
        }
    }

    /// The perpetual dispatch branch: a transient failure on the fire count
    /// or on the reschedule (the return to `scheduled` with its next run,
    /// one guarded write) still wakes the owner exactly once per fire, keeps
    /// the job alive, and the next fire occurs exactly once.
    #[tokio::test]
    async fn transient_store_error_on_perpetual_dispatch_reschedules_and_wakes_once() {
        for step in ["record_hook_run"] {
            let h = flaky_hook(step, TICK_DISPATCH_SCRIPT, true).await;
            open_gate(&h.svc, &h.ws).await;
            h.svc.hook_run_now_op(&h.ws, &h.id).await.expect("runNow");
            let hook = wait_for_hook(&h.svc, &h.id, |x| {
                x.dispatch_count == 1 && x.state == HookState::Scheduled
            })
            .await;
            assert_eq!(hook.run_count, 2, "{step}");
            assert!(hook.next_run_at.is_some(), "{step}: rescheduled after fire");
            assert!(
                hook_job_alive(&h.svc, &h.id).await,
                "{step}: task must stay alive"
            );
            assert_eq!(ticks(&h.svc, &h.ws).await, 2, "{step}: script ran once");
            assert_eq!(
                h.seen.lock().unwrap().len(),
                HOOK_STORE_RETRY_ATTEMPTS as usize,
                "{step}"
            );
            assert_eq!(
                wait_for_wake_count(&h.svc, &h.owner, "flaky-fire", 1).await,
                1,
                "{step}: exactly one dispatch wake"
            );
            // The next fire occurs exactly once.
            h.svc
                .hook_run_now_op(&h.ws, &h.id)
                .await
                .expect("runNow again");
            let hook = wait_for_hook(&h.svc, &h.id, |x| {
                x.dispatch_count == 2 && x.state == HookState::Scheduled
            })
            .await;
            assert_eq!(hook.run_count, 3, "{step}");
            assert_eq!(ticks(&h.svc, &h.ws).await, 3, "{step}: next fire ran once");
            assert_eq!(
                wait_for_wake_count(&h.svc, &h.owner, "flaky-fire", 2).await,
                2,
                "{step}: one wake per fire"
            );
            assert_eq!(
                wake_count(&h.svc, &h.owner, "store error").await,
                0,
                "{step}"
            );
        }
    }

    /// A pre-run step that recovers only after `expiresAt` has passed must
    /// not start the script: the scheduler loop's deadline guard ran before
    /// the retries, so the run re-checks it and expires the hook instead.
    #[tokio::test]
    async fn expiry_during_pre_run_retry_expires_instead_of_running() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let skew = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let attempts = Arc::new(Mutex::new(0usize));
        let fault: HookStoreFault = {
            let skew = Arc::clone(&skew);
            let attempts = Arc::clone(&attempts);
            Arc::new(Mutex::new(Box::new(move |name: &str| {
                if name != "update_hook_state(running)" {
                    return None;
                }
                let mut n = attempts.lock().unwrap();
                *n += 1;
                if *n > 1 {
                    return None;
                }
                // The deadline passes while the first attempt is failing.
                skew.store(120_000, std::sync::atomic::Ordering::SeqCst);
                Some(Error::Internal("pool timed out".to_string()))
            })))
        };
        let svc = svc
            .with_hook_clock_skew(skew)
            .with_hook_store_retry_base(Duration::from_millis(5))
            .with_hook_store_fault(fault);
        start_hook_jobs(&svc);
        svc.store()
            .insert_note(&note(&ws, "runs", ""))
            .await
            .unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "expires-mid-retry",
                    "code": TICK_SCRIPT,
                    "delayMs": 10_000,
                    "ttlMs": 60_000,
                }),
            )
            .await
            .expect("schedule");
        let id = HookId(out["hook"]["hookId"].as_str().unwrap().to_string());
        assert_eq!(ticks(&svc, &ws).await, 1);
        svc.hook_run_now_op(&ws, &id).await.expect("runNow");
        let hook = wait_for_hook(&svc, &id, |h| h.state == HookState::Expired).await;
        wait_for_task_exit(&svc, &id).await;
        assert_eq!(*attempts.lock().unwrap(), 2, "retried once, then recovered");
        assert_eq!(hook.run_count, 1, "no run recorded after expiry");
        assert_eq!(
            ticks(&svc, &ws).await,
            1,
            "script never started after expiry"
        );
        assert!(hook.next_run_at.is_none());
        let text = wait_for_wake(&svc, &owner, "expired after reaching its TTL").await;
        assert!(!text.contains("store error"), "{text}");
        let types = hook_event_types(&svc, &ws, &[HOOK_EXPIRED]).await;
        assert!(types.contains(&HOOK_EXPIRED.to_string()), "{types:?}");
        assert!(!types.contains(&HOOK_EVICTED.to_string()), "{types:?}");
    }

    /// A stop that lands while a run records its outcome keeps the whole
    /// outcome or none of it: whichever post-run write the stop cuts, the
    /// run count and the carried state still agree once the hook runs
    /// again. (A stop drops the run mid-flight; split writes kept the count
    /// of a run whose state was lost, and the rerun started from the old
    /// state.)
    #[tokio::test]
    async fn a_stop_while_recording_a_run_keeps_count_and_state_together() {
        for cut in 1..=4usize {
            let (_tmp, _root, svc, ws, owner) = setup().await;
            let post_run = Arc::new(Mutex::new(0usize));
            let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let fault: HookStoreFault = {
                let post_run = Arc::clone(&post_run);
                let armed = Arc::clone(&armed);
                Arc::new(Mutex::new(Box::new(move |name: &str| {
                    if !armed.load(std::sync::atomic::Ordering::SeqCst)
                        || matches!(name, "get_hook" | "update_hook_state(running)")
                    {
                        return None;
                    }
                    let mut n = post_run.lock().unwrap();
                    *n += 1;
                    (*n == cut).then_some(Error::ShuttingDown)
                })))
            };
            let svc = svc
                .with_hook_store_retry_base(Duration::from_millis(5))
                .with_hook_store_fault(fault);
            start_hook_jobs(&svc);
            svc.store()
                .insert_note(&note(&ws, "runs", ""))
                .await
                .unwrap();
            let out = svc
                .hook_schedule_op(
                    &ws,
                    &owner,
                    &json!({ "name": format!("cut-{cut}"), "code": TICK_SCRIPT, "delayMs": 10_000 }),
                )
                .await
                .expect("schedule");
            let id = HookId(out["hook"]["hookId"].as_str().unwrap().to_string());
            // The cut run, then a clean one; each ends once its script has
            // ticked and its task has exited.
            for (run, ticks_after) in [("cut", 2), ("clean", 3)] {
                svc.hook_run_now_op(&ws, &id).await.expect("runNow");
                let deadline = std::time::Instant::now() + poll_deadline();
                while ticks(&svc, &ws).await < ticks_after && std::time::Instant::now() < deadline {
                    // timing-guard: poll interval while the run's script executes
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                assert_eq!(
                    ticks(&svc, &ws).await,
                    ticks_after,
                    "cut {cut}: the {run} run executed"
                );
                while svc.hook_run_in_flight(&id) {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "cut {cut}: the {run} run ends"
                    );
                    // timing-guard: poll interval while the run records its outcome
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                // Only the first run is cut.
                armed.store(false, std::sync::atomic::Ordering::SeqCst);
            }
            let hook = svc.store().get_hook(&id).await.unwrap();
            assert_eq!(hook.state, HookState::Scheduled, "cut {cut}");
            let state: Value = serde_json::from_str(hook.last_state.as_deref().unwrap()).unwrap();
            assert_eq!(
                state["n"].as_i64(),
                Some(hook.run_count),
                "cut {cut}: the carried count is the run count (after the post-run write the stop cut)"
            );
        }
    }

    /// The retry budget is bounded: a store that keeps failing past
    /// `HOOK_STORE_RETRY_ATTEMPTS` still evicts the hook, with `lastError`
    /// and the single eviction wake naming the step, the attempt count, and
    /// the store error.
    #[tokio::test]
    async fn persistent_store_error_still_evicts_after_retry_budget() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let (fault, seen) = store_fault("record_hook_run", usize::MAX);
        let svc = svc
            .with_hook_store_retry_base(Duration::from_millis(5))
            .with_hook_store_fault(fault);
        start_hook_jobs(&svc);
        svc.store()
            .insert_note(&note(&ws, "runs", ""))
            .await
            .unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "dead-store",
                    "code": TICK_SCRIPT,
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let id = HookId(out["hook"]["hookId"].as_str().unwrap().to_string());
        svc.hook_run_now_op(&ws, &id).await.expect("runNow");
        let hook = wait_for_hook(&svc, &id, |h| h.state == HookState::Evicted).await;
        wait_for_task_exit(&svc, &id).await;
        let err = hook.last_error.as_deref().expect("lastError persisted");
        assert!(
            err.contains("scheduler stopped after a store error"),
            "{err}"
        );
        assert!(
            err.contains(&format!(
                "record_hook_run failed after {HOOK_STORE_RETRY_ATTEMPTS} attempts"
            )),
            "{err}"
        );
        assert!(err.contains("pool timed out"), "{err}");
        // The failed step never landed: the validation run's state stays,
        // and the script ran exactly once for the evicted run.
        assert_eq!(hook.last_state.as_deref(), Some(r#"{"n":1}"#));
        assert_eq!(ticks(&svc, &ws).await, 2);
        assert_eq!(
            seen.lock().unwrap().len(),
            HOOK_STORE_RETRY_ATTEMPTS as usize
        );
        assert_eq!(
            wait_for_wake_count(&svc, &owner, "store error", 1).await,
            1,
            "exactly one eviction wake"
        );
        let text = wait_for_wake(&svc, &owner, "evicted").await;
        assert!(
            text.contains(&format!("after {HOOK_STORE_RETRY_ATTEMPTS} attempts")),
            "{text}"
        );
        assert!(text.contains("record_hook_run"), "{text}");
    }

    #[tokio::test]
    async fn cancel_stops_task_and_fe_cancel_wakes_owner() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "cancel-me",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert!(hook_job_alive(&svc, &hook.hook_id).await);
        // FE-initiated cancel (no agent caller) → owner woken.
        let cancelled = svc
            .hook_cancel_op(&ws, &hook.hook_id, None)
            .await
            .expect("cancel");
        assert_eq!(cancelled["hook"]["state"], json!("cancelled"));
        assert!(!hook_job_alive(&svc, &hook.hook_id).await, "task aborted");
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Cancelled);
        assert!(stored.next_run_at.is_none());
        let types = hook_event_types(&svc, &ws, &[HOOK_CANCELLED]).await;
        assert!(types.contains(&HOOK_CANCELLED.to_string()), "{types:?}");
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        let text = serde_json::to_string(&session.messages).unwrap();
        assert!(text.contains("cancelled from the app"), "{text}");
        // Cancellation keeps its own wording — no dispatch/eviction terminal
        // note, no hookStillActive metadata flag.
        assert!(!text.contains("will not run again"), "{text}");
        assert!(!text.contains("retired"), "{text}");
        assert!(!text.contains("hookStillActive"), "{text}");
        // A second cancel fails: the hook is no longer active.
        let err = svc
            .hook_cancel_op(&ws, &hook.hook_id, Some(&owner))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not active"), "{err}");
    }

    #[tokio::test]
    async fn owner_cancel_does_not_wake_owner() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "self-cancel",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        svc.hook_cancel_op(&ws, &hook.hook_id, Some(&owner))
            .await
            .expect("owner cancel");
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        assert!(
            session.messages.is_empty(),
            "owner-initiated cancel must not wake the owner"
        );
    }

    /// Regression (intent-hq/monorepo#1563): an agent cancelling a sibling
    /// agent's hook is rejected with an error naming the owner, and the hook
    /// stays active with its scheduler task alive — the accidental
    /// list+cancel-all cleanup idiom cannot kill another agent's watch.
    #[tokio::test]
    async fn cross_agent_cancel_is_rejected_and_leaves_hook_active() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let other = AgentId::from("agent-other");
        svc.store()
            .insert_agent_session(&agent(&ws, "agent-other"))
            .await
            .expect("other agent");
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "owned-watch",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();

        let err = svc
            .hook_cancel_op(&ws, &hook.hook_id, Some(&other))
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("only cancel your own hooks"), "{msg}");
        assert!(msg.contains(&owner.0), "error names the owner: {msg}");

        // The hook survives untouched: still scheduled, task alive, no wake.
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Scheduled);
        assert!(
            hook_job_alive(&svc, &hook.hook_id).await,
            "task still alive"
        );
        let types = hook_event_types(&svc, &ws, &[]).await;
        assert!(
            !types.iter().any(|t| t == HOOK_CANCELLED),
            "no cancel event: {types:?}"
        );
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        assert!(session.messages.is_empty(), "owner not woken");

        // The owner can still cancel it.
        svc.hook_cancel_op(&ws, &hook.hook_id, Some(&owner))
            .await
            .expect("owner cancel");
    }

    /// `workspace.archive` cancels every ACTIVE hook in the workspace per
    /// the existing cancel semantics — state persisted to `cancelled`, task
    /// aborted, `hook:cancelled` emitted, owner told why — while terminal
    /// hooks are untouched.
    #[intent_test_macros::daemon_test]
    async fn archive_cancels_active_hooks_and_leaves_terminal_hooks_untouched() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // A terminal hook first: an immediate dispatch short-circuits the
        // schedule, leaving a `dispatched` row with no live task.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "already-done",
                    "code": "return { dispatch: true, message: 'done' };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule dispatched");
        let dispatched: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(dispatched.state, HookState::Dispatched);
        // And one active hook with a live scheduler task.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "watching",
                    "code": "return { dispatch: false };",
                    "delayMs": 600_000,
                }),
            )
            .await
            .expect("schedule active");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert!(hook_job_alive(&svc, &hook.hook_id).await);

        let archived = svc
            .archive_workspace(ws.clone(), None)
            .await
            .expect("archive");
        assert!(archived.archived, "workspace archived");

        assert!(
            !hook_job_alive(&svc, &hook.hook_id).await,
            "hook task aborted"
        );
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Cancelled);
        assert!(stored.next_run_at.is_none());
        let types = hook_event_types(&svc, &ws, &[HOOK_CANCELLED]).await;
        assert!(types.contains(&HOOK_CANCELLED.to_string()), "{types:?}");
        // Terminal hooks are untouched by the sweep.
        let stored = svc.store().get_hook(&dispatched.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Dispatched);
        // The owner learns why its watch stopped (store-only wake here: no
        // manager attached, so nothing can spawn a turn).
        let text = wait_for_wake(&svc, &owner, "workspace was archived").await;
        assert!(text.contains("cancelled"), "{text}");
    }

    /// `workspace.retire` on an Active workspace runs the archive teardown
    /// first, so every ACTIVE hook is cancelled exactly as on archive: task
    /// aborted, row `cancelled`, `hook:cancelled` emitted.
    #[intent_test_macros::daemon_test]
    async fn workspace_retire_from_active_cancels_active_hooks() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "watching",
                    "code": "return { dispatch: false };",
                    "delayMs": 600_000,
                }),
            )
            .await
            .expect("schedule active");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert!(hook_job_alive(&svc, &hook.hook_id).await);
        // Retire only admits a git worktree checkout: give the row one.
        let scratch =
            intent_services::feature_api::test_support::test_tempdir("intentd-retire-wt-");
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        row.repository_path = Some(scratch.path().join("repo").to_string_lossy().into_owned());
        row.worktree_path = Some(
            svc.feature_workspaces_root()
                .expect("test workspaces root")
                .join(ws.as_str())
                .join("wt")
                .to_string_lossy()
                .into_owned(),
        );
        row.checkout_mode = Some(intent_core::CheckoutMode::Worktree);
        svc.store().update_workspace(&row).await.unwrap();

        let retired = svc
            .retire_workspace(ws.clone(), None)
            .await
            .expect("retire");
        assert_eq!(retired.status, intent_core::WorkspaceStatus::Retired);

        assert!(
            !hook_job_alive(&svc, &hook.hook_id).await,
            "hook task aborted"
        );
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Cancelled);
        let types = hook_event_types(&svc, &ws, &[HOOK_CANCELLED]).await;
        assert!(types.contains(&HOOK_CANCELLED.to_string()), "{types:?}");
    }

    /// Retire sweep (`ws.agent.retire`): the retiring agent's ACTIVE hooks
    /// are cancelled through the shared transition — task aborted, row
    /// `cancelled`, `nextRunAt` cleared, `hook:cancelled` emitted — with NO
    /// wake notice (the owner retired itself and is inert). Terminal hooks
    /// and other agents' hooks are untouched, and `agent.restore` does NOT
    /// resurrect the cancelled hooks.
    #[tokio::test]
    async fn retire_cancels_active_hooks_without_waking_the_owner() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // A terminal hook first: an immediate dispatch short-circuits the
        // schedule, leaving a `dispatched` row with no live task.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "already-done",
                    "code": "return { dispatch: true, message: 'done' };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule dispatched");
        let dispatched: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(dispatched.state, HookState::Dispatched);
        // An active hook with a live scheduler task.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "watching",
                    "code": "return { dispatch: false };",
                    "delayMs": 600_000,
                }),
            )
            .await
            .expect("schedule active");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert!(hook_job_alive(&svc, &hook.hook_id).await);
        // A bystander agent's active hook must survive the sweep.
        let bystander = AgentId::from("agent-bystander");
        svc.store()
            .insert_agent_session(&agent(&ws, "agent-bystander"))
            .await
            .unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &bystander,
                &json!({
                    "name": "bystander",
                    "code": "return { dispatch: false };",
                    "delayMs": 600_000,
                }),
            )
            .await
            .expect("schedule bystander");
        let bystander_hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();

        let res = svc
            .agent_retire_op_for_test(owner.clone(), None, None)
            .await
            .expect("retire");
        assert_eq!(res["success"], json!(true));

        assert!(
            !hook_job_alive(&svc, &hook.hook_id).await,
            "hook task aborted"
        );
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Cancelled);
        assert!(stored.next_run_at.is_none());
        let types = hook_event_types(&svc, &ws, &[HOOK_CANCELLED]).await;
        assert!(types.contains(&HOOK_CANCELLED.to_string()), "{types:?}");
        // Terminal hooks and the bystander's hook are untouched.
        let stored = svc.store().get_hook(&dispatched.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Dispatched);
        let stored = svc.store().get_hook(&bystander_hook.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Scheduled);
        assert!(hook_job_alive(&svc, &bystander_hook.hook_id).await);
        // NO wake notice from the sweep (contrast the archive sweep, which
        // does notify). The only message is the terminal hook's own earlier
        // dispatch wake.
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        let text = serde_json::to_string(&session.messages).unwrap();
        assert!(
            !text.contains("cancelled"),
            "no cancellation wake queued for the retired owner: {text}"
        );

        // Restore does NOT resurrect: the row stays cancelled and the
        // reconcile writes no job row for it (the bystander keeps its own).
        svc.agent_restore_op_for_test(owner.clone(), None)
            .await
            .expect("restore");
        assert_eq!(svc.reconcile_hook_jobs().await.unwrap(), 0);
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Cancelled);
    }

    /// Backstop: a run of a hook whose owner is soft-retired cancels it
    /// instead — a crash window could have missed the retire-time sweep
    /// ([`Services::cancel_agent_hooks`](crate::hook_manager::HookServicesExt::cancel_agent_hooks)).
    #[tokio::test]
    async fn a_run_cancels_the_hooks_of_a_retired_owner() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let row = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "stranded".to_string(),
            code: "return { dispatch: false };".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(MAX_HOOK_TTL_MS)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&row).await.unwrap();
        assert!(svc
            .store()
            .set_agent_session_retired_at(&ws, &owner, Some(&now_iso()), &now_iso())
            .await
            .unwrap());

        svc.hook_run_now_op(&ws, &row.hook_id)
            .await
            .expect("runNow");
        wait_for_hook(&svc, &row.hook_id, |h| h.state == HookState::Cancelled).await;
        wait_for_task_exit(&svc, &row.hook_id).await;
        let pruned = svc.store().get_hook(&row.hook_id).await.unwrap();
        assert_eq!(pruned.run_count, 0, "the script never ran");
        assert_eq!(pruned.state, HookState::Cancelled);
        assert!(pruned.next_run_at.is_none());
    }

    /// Persisted `workspace:updated` archive deltas for a workspace,
    /// oldest-first: only the events whose `changes` carry `archived: true`.
    /// Event persistence is asynchronous relative to the store writes tests
    /// gate on, so callers poll.
    async fn archive_delta_events(svc: &Services, ws: &WorkspaceId) -> Vec<Value> {
        let mut evs = svc
            .store()
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec![intent_core::events::WORKSPACE_UPDATED.to_string()],
                ..Default::default()
            })
            .await
            .expect("query workspace:updated events");
        evs.reverse();
        evs.into_iter()
            .map(|e| e.data)
            .filter(|d| d["changes"]["archived"] == json!(true))
            .collect()
    }

    /// Regression (intent-hq/monorepo#1577): a hook script calling
    /// `ws.workspace.archive()` is itself swept by the archive's own hook
    /// cancellation, so the post-persist tail — sweeps, derived fields, and
    /// the §6.5 `workspace:updated` emit — must survive the caller's
    /// cancellation. Contract pinned here: the workspace is archived, the
    /// archive delta is published exactly once, and BOTH the initiating hook
    /// and an unrelated bystander hook end `cancelled` (the initiator does
    /// not keep polling an archived workspace, and its `archive()` call never
    /// returns to the script).
    #[tokio::test]
    async fn hook_initiated_archive_publishes_the_archive_delta() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // An unrelated active hook: the sweep must still cancel it.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "bystander",
                    "code": "return { dispatch: false };",
                    "delayMs": 600_000,
                }),
            )
            .await
            .expect("schedule bystander");
        let bystander: Hook = serde_json::from_value(out["hook"].clone()).unwrap();

        // The archiving hook polls a note: the schedule-time validation run
        // sees "wait" and continues, then flipping the note and driving a
        // `runNow` makes the scheduled run archive the workspace.
        let mut probe = note(&ws, "archive-gate", "wait");
        svc.store().insert_note(&probe).await.unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "archiver",
                    "code": "const n = await ws.note.read('archive-gate'); \
                             if (n.content.includes('go')) { \
                               await ws.workspace.archive(); \
                             } \
                             return { dispatch: false };",
                    "delayMs": 600_000,
                }),
            )
            .await
            .expect("schedule archiver");
        let archiver: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(archiver.state, HookState::Scheduled);
        probe.content = "go".to_string();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&probe.workspace_id, &probe.id)
                    .await,
                &probe,
            )
            .await
            .unwrap();
        svc.hook_run_now_op(&ws, &archiver.hook_id)
            .await
            .expect("runNow");

        // The archive lands in the store...
        let deadline = std::time::Instant::now() + poll_deadline();
        loop {
            let row = svc.store().get_workspace(&ws).await.expect("get workspace");
            if row.archived {
                assert_eq!(row.status, WorkspaceStatus::Archived);
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "hook-initiated archive never persisted"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // ...and the §6.5 delta is published exactly once, in full.
        let deadline = std::time::Instant::now() + poll_deadline();
        let deltas = loop {
            let deltas = archive_delta_events(&svc, &ws).await;
            if !deltas.is_empty() {
                break deltas;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "hook-initiated archive published no workspace:updated delta"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        assert_eq!(deltas.len(), 1, "exactly one archive delta: {deltas:?}");
        let changes = &deltas[0]["changes"];
        assert_eq!(changes["status"], json!("Archived"), "{changes}");
        assert!(
            changes["archivedAt"].is_string(),
            "delta carries archivedAt: {changes}"
        );

        // Both hooks end cancelled: the sweep terminalizes the bystander and
        // the initiator alike, so neither keeps polling an archived
        // workspace.
        for (label, id) in [
            ("bystander", &bystander.hook_id),
            ("archiver", &archiver.hook_id),
        ] {
            let hook = wait_for_hook(&svc, id, |h| h.state == HookState::Cancelled).await;
            assert!(hook.next_run_at.is_none(), "{label} has no nextRunAt");
            assert!(!hook_job_alive(&svc, id).await, "{label} task aborted");
        }
    }

    /// `workspace.delete` aborts the workspace's live hook scheduler tasks
    /// EAGERLY — the task is gone the moment delete returns, not lazily at
    /// its next tick — and the store cascade drops the row.
    #[intent_test_macros::daemon_test]
    async fn delete_aborts_live_hook_tasks_eagerly() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "doomed",
                    "code": "return { dispatch: false };",
                    "delayMs": 600_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert!(hook_job_alive(&svc, &hook.hook_id).await);

        svc.delete_workspace(ws.clone()).await.expect("delete");

        assert!(
            !hook_job_alive(&svc, &hook.hook_id).await,
            "hook task aborted eagerly, not at its next tick"
        );
        let err = svc.store().get_hook(&hook.hook_id).await.unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "{err}");
    }

    /// Persisted `workspace:displayStatus-changed` payload statuses for a
    /// workspace, oldest-first.
    async fn display_status_events(svc: &Services, ws: &WorkspaceId) -> Vec<String> {
        let mut evs =
            svc.store()
                .query_events(&intent_store::EventQuery {
                    workspace_id: Some(ws.clone()),
                    event_types: vec![
                        intent_core::events::WORKSPACE_DISPLAY_STATUS_CHANGED.to_string()
                    ],
                    ..Default::default()
                })
                .await
                .expect("query displayStatus events");
        evs.reverse();
        evs.into_iter()
            .map(|e| e.data["displayStatus"].as_str().unwrap().to_string())
            .collect()
    }

    /// An active (`scheduled`) hook sets the orthogonal `waiting` flag on
    /// the list/get enrichment path without promoting the derived
    /// `displayStatus` — the base rollup (`idle` here) is served as-is; the
    /// flag drops once the hook settles.
    #[tokio::test]
    async fn active_hook_sets_waiting_without_promoting_display_status() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        assert!(
            !svc.workspace_has_active_hooks_or_script_monitors_for_test(&ws)
                .await
        );
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "watcher",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert!(
            svc.workspace_has_active_hooks_or_script_monitors_for_test(&ws)
                .await
        );
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        svc.enrich_workspace_aggregates(&mut row).await;
        assert!(
            row.waiting,
            "idle owner with an active hook must read waiting"
        );
        assert_eq!(
            row.display_status,
            Some(intent_core::WorkspaceDisplayStatus::Idle),
            "an active hook never promotes the displayStatus rollup"
        );

        // Settle the hook: the waiting flag lapses; the rollup is unchanged.
        svc.hook_cancel_op(&ws, &hook.hook_id, Some(&owner))
            .await
            .expect("cancel");
        assert!(
            !svc.workspace_has_active_hooks_or_script_monitors_for_test(&ws)
                .await
        );
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        svc.enrich_workspace_aggregates(&mut row).await;
        assert!(!row.waiting, "terminal hooks never read waiting");
        assert_eq!(
            row.display_status,
            Some(intent_core::WorkspaceDisplayStatus::Idle),
        );
    }

    /// `needs_attention` (step 0) coexists with the hook wait signal: a
    /// top-level agent with a pending attention request serves
    /// `needs_attention` while the active hook sets `waiting`.
    #[tokio::test]
    async fn needs_attention_coexists_with_hook_waiting() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        svc.hook_schedule_op(
            &ws,
            &owner,
            &json!({
                "name": "watcher",
                "code": "return { dispatch: false };",
                "delayMs": 10_000,
            }),
        )
        .await
        .expect("schedule");
        svc.store()
            .set_attention_request(&ws, &owner, "discussion", "need input", &now_iso())
            .await
            .unwrap();
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        svc.enrich_workspace_aggregates(&mut row).await;
        assert_eq!(
            row.display_status,
            Some(intent_core::WorkspaceDisplayStatus::NeedsAttention),
        );
        assert!(row.waiting, "the wait flag is orthogonal to attention");
    }

    /// Hook lifecycle transitions no longer move the derived `displayStatus`
    /// (the wait signal is the orthogonal `waiting` flag): neither schedule,
    /// nor cancel, nor the spawned-task dispatch settle path emits
    /// `workspace:displayStatus-changed`.
    #[tokio::test]
    async fn hook_transitions_never_emit_display_status_changed() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Seed the last-observed baseline (a seed never emits).
        svc.maybe_emit_display_status_changed(&ws).await;
        assert_eq!(display_status_events(&svc, &ws).await, Vec::<String>::new());

        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "watcher",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(display_status_events(&svc, &ws).await, Vec::<String>::new());

        // Re-running the recompute without a transition emits nothing.
        svc.maybe_emit_display_status_changed(&ws).await;
        assert_eq!(display_status_events(&svc, &ws).await, Vec::<String>::new());

        svc.hook_cancel_op(&ws, &hook.hook_id, Some(&owner))
            .await
            .expect("cancel");
        assert_eq!(display_status_events(&svc, &ws).await, Vec::<String>::new());

        // The spawned-task dispatch settle path is silent too. The script
        // polls a note: schedule-time validation sees "wait" and continues;
        // the test flips it to "go" and `runNow` drives the dispatch.
        let mut probe = note(&ws, "gate-note", "wait");
        svc.store().insert_note(&probe).await.unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "gate-watch",
                    "code": "const n = await ws.note.read('gate-note'); \
                             if (n.content.includes('go')) { \
                               return { dispatch: true, message: 'done' }; \
                             } \
                             return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        probe.content = "go".to_string();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&probe.workspace_id, &probe.id)
                    .await,
                &probe,
            )
            .await
            .unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Dispatched).await;
        // The settled dispatch drops the waiting flag without any
        // displayStatus transition.
        let deadline = std::time::Instant::now() + poll_deadline();
        loop {
            if !svc.workspace_is_waiting_for_test(&ws).await {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "dispatch settle never dropped the waiting flag"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(display_status_events(&svc, &ws).await, Vec::<String>::new());
    }

    /// Persisted `workspace:waiting-changed` payload flags for a workspace,
    /// oldest-first.
    async fn waiting_events(svc: &Services, ws: &WorkspaceId) -> Vec<bool> {
        let mut evs = svc
            .store()
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec![intent_core::events::WORKSPACE_WAITING_CHANGED.to_string()],
                ..Default::default()
            })
            .await
            .expect("query waiting events");
        evs.reverse();
        evs.into_iter()
            .map(|e| e.data["waiting"].as_bool().unwrap())
            .collect()
    }

    /// Hook lifecycle transitions emit `workspace:waiting-changed` exactly
    /// once per actual transition with the self-sufficient
    /// `{ workspaceId, waiting }` payload: schedule raises the flag, a no-op
    /// recompute stays silent, and cancel drops it.
    #[tokio::test]
    async fn hook_transitions_emit_waiting_changed_on_transition_only() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Seed the last-observed baseline (a seed never emits).
        svc.maybe_emit_waiting_changed(&ws).await;
        assert_eq!(waiting_events(&svc, &ws).await, Vec::<bool>::new());

        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "watcher",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(waiting_events(&svc, &ws).await, vec![true]);
        // The payload is self-sufficient: it names the workspace too.
        let evs = svc
            .store()
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec![intent_core::events::WORKSPACE_WAITING_CHANGED.to_string()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(evs[0].data["workspaceId"], json!(ws.as_str()));

        // Re-running the recompute without a transition emits nothing.
        svc.maybe_emit_waiting_changed(&ws).await;
        assert_eq!(waiting_events(&svc, &ws).await, vec![true]);

        svc.hook_cancel_op(&ws, &hook.hook_id, Some(&owner))
            .await
            .expect("cancel");
        assert_eq!(waiting_events(&svc, &ws).await, vec![true, false]);
    }

    /// A hook expiring at its TTL drops the workspace's last wait signal, so
    /// the expiry path emits the `waiting: false` transition.
    #[tokio::test]
    async fn hook_expiry_emits_waiting_changed() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let skew = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let svc = svc.with_hook_clock_skew(skew.clone());
        start_hook_jobs(&svc);
        svc.maybe_emit_waiting_changed(&ws).await;

        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "watcher",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                    "ttlMs": 60_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(waiting_events(&svc, &ws).await, vec![true]);

        // Push "now" past the deadline; the next run expires the hook.
        skew.store(120_000, std::sync::atomic::Ordering::SeqCst);
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Expired).await;
        let deadline = std::time::Instant::now() + poll_deadline();
        loop {
            if waiting_events(&svc, &ws).await == vec![true, false] {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "expiry never emitted the waiting:false transition"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// The reconcile (`jobs.reconcile-keyed`, and the transfer import)
    /// writes the job row of each active hook that has none — rows from
    /// before hooks were jobs — and none for terminal ones; a run of a hook
    /// whose owner is gone cancels it instead of running it.
    #[tokio::test]
    async fn the_reconcile_schedules_pre_upgrade_hooks_and_a_run_prunes_orphans() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let mk = |name: &str, state: HookState, agent: &AgentId| Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: agent.clone(),
            name: name.to_string(),
            code: "return { dispatch: false };".to_string(),
            delay_ms: 600_000,
            cron: None,
            run_at: None,
            state,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 3,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(MAX_HOOK_TTL_MS)),
            perpetual: false,
            dispatch_count: 0,
        };
        let scheduled = mk("sched", HookState::Scheduled, &owner);
        let running = mk("mid-run", HookState::Running, &owner);
        let done = mk("done", HookState::Dispatched, &owner);
        // Owned by an agent whose session row is gone.
        let ghost_owner = AgentId::from("agent-ghost");
        svc.store()
            .insert_agent_session(&agent(&ws, "agent-ghost"))
            .await
            .unwrap();
        let orphan = mk("orphan", HookState::Scheduled, &ghost_owner);
        for h in [&scheduled, &running, &done, &orphan] {
            svc.store().insert_hook(h).await.unwrap();
            // As before hooks were jobs: no job rows.
            svc.store()
                .delete_keyed_job(HOOK_JOB_KIND, &h.hook_id.0)
                .await
                .unwrap();
        }
        svc.store()
            .set_agent_session_status(
                &ws,
                &ghost_owner,
                AgentStatus::Deleted,
                false,
                &now_iso(),
                None,
            )
            .await
            .unwrap();

        assert_eq!(svc.reconcile_hook_jobs().await.expect("reconcile"), 3);
        assert!(hook_job_alive(&svc, &scheduled.hook_id).await);
        assert!(hook_job_alive(&svc, &running.hook_id).await);
        assert!(!hook_job_alive(&svc, &done.hook_id).await);
        assert!(hook_job_alive(&svc, &orphan.hook_id).await);
        // Idempotent: a second pass writes nothing new.
        assert_eq!(svc.reconcile_hook_jobs().await.expect("second pass"), 0);

        // The orphan's run cancels it without running the script.
        svc.hook_run_now_op(&ws, &orphan.hook_id)
            .await
            .expect("runNow");
        let orphaned =
            wait_for_hook(&svc, &orphan.hook_id, |h| h.state == HookState::Cancelled).await;
        assert_eq!(orphaned.run_count, 3);
        wait_for_task_exit(&svc, &orphan.hook_id).await;
        // The mid-run row runs again on its next fire (a fresh delay), not
        // at once: it is still `running` until then.
        let mid = svc.store().get_hook(&running.hook_id).await.unwrap();
        assert_eq!(mid.state, HookState::Running);
        assert_eq!(mid.run_count, 3);
    }

    /// Transfer reaches the hook job reconcile through the runtime port.
    #[tokio::test]
    async fn the_hook_job_reconcile_runs_through_the_port() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "sched".to_string(),
            code: "return { dispatch: false };".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(MAX_HOOK_TTL_MS)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        svc.store()
            .delete_keyed_job(HOOK_JOB_KIND, &hook.hook_id.0)
            .await
            .unwrap();

        let written = svc
            .feature_runtime()
            .reconcile_hook_jobs(&svc)
            .await
            .expect("port reconcile");
        assert_eq!(written, 1);
        assert!(hook_job_alive(&svc, &hook.hook_id).await);
        let again = svc
            .feature_runtime()
            .reconcile_hook_jobs(&svc)
            .await
            .expect("second pass");
        assert_eq!(again, 0, "an idempotent pass");
    }

    /// Row template for the countdown tests below: a 10-minute cadence hook
    /// whose persisted `next_run_at`/`expires_at` the caller controls
    /// (intent-hq/monorepo#2856).
    fn countdown_row(
        ws: &WorkspaceId,
        owner: &AgentId,
        name: &str,
        next_run_at: Option<String>,
        expires_at: String,
    ) -> Hook {
        Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: name.to_string(),
            code: "return { dispatch: false };".to_string(),
            delay_ms: 600_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at,
            run_count: 1,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(expires_at),
            perpetual: false,
            dispatch_count: 0,
        }
    }

    /// A hook's job row is due at its persisted `nextRunAt`, so a
    /// long-cadence hook nearing its run keeps that near deadline — and the
    /// run actually fires on it — instead of restarting a full period out
    /// (intent-hq/monorepo#2856).
    #[tokio::test]
    async fn a_hook_runs_at_its_persisted_next_run() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // 10-minute cadence, but the persisted countdown is nearly done:
        // the run is due 1s out.
        let due_at = next_run_at_iso(1_000);
        let hook = countdown_row(
            &ws,
            &owner,
            "long-cadence",
            Some(due_at.clone()),
            next_run_at_iso(MAX_HOOK_TTL_MS),
        );
        svc.store().insert_hook(&hook).await.unwrap();
        // The persisted countdown stays verbatim... unless the due run
        // already fired under load (`update_hook_run` replaces `next_run_at`
        // atomically with the `run_count` bump), which itself proves the
        // near deadline was honored.
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        if stored.run_count == 1 {
            assert_eq!(stored.next_run_at.as_deref(), Some(due_at.as_str()));
        }
        // ...and the run fires on it, nowhere near the 10-minute cadence a
        // reset countdown would impose (the poll deadline is 10s).
        // `run_count` persists before the Running→Scheduled state write, so
        // wait on both — a `run_count`-only poll can legally observe the row
        // mid-run as `Running` (intent-hq/monorepo#3055).
        let ran = wait_for_hook(&svc, &hook.hook_id, |h| {
            h.run_count == 2 && h.state == HookState::Scheduled
        })
        .await;
        assert!(ran.next_run_at.is_some(), "rescheduled after the run");
    }

    /// A hook whose persisted `nextRunAt` passed while no runner ran is
    /// overdue: it runs promptly — not dropped, not pushed a full `delayMs`
    /// period out (intent-hq/monorepo#2856).
    #[tokio::test]
    async fn an_overdue_hook_runs_promptly() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let hook = countdown_row(
            &ws,
            &owner,
            "overdue",
            Some(next_run_at_iso(-60_000)),
            next_run_at_iso(MAX_HOOK_TTL_MS),
        );
        svc.store().insert_hook(&hook).await.unwrap();
        // Wait on state too — `run_count` persists before the
        // Running→Scheduled write (intent-hq/monorepo#3055).
        let ran = wait_for_hook(&svc, &hook.hook_id, |h| {
            h.run_count == 2 && h.state == HookState::Scheduled
        })
        .await;
        assert!(ran.next_run_at.is_some(), "rescheduled after the run");
    }

    /// A row left mid-run (`Running`) by a run cut short before hooks
    /// were jobs keeps the fresh-cadence recovery: its `nextRunAt` is the
    /// deadline of the run that already started, so the reconcile makes its
    /// row due a full `delayMs` out instead of re-executing a potentially
    /// non-idempotent run at once.
    #[tokio::test]
    async fn the_reconcile_gives_an_interrupted_running_row_a_fresh_countdown() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let mut hook = countdown_row(
            &ws,
            &owner,
            "mid-run",
            Some(next_run_at_iso(-60_000)),
            next_run_at_iso(MAX_HOOK_TTL_MS),
        );
        hook.state = HookState::Running;
        svc.store().insert_hook(&hook).await.unwrap();
        svc.store()
            .delete_keyed_job(HOOK_JOB_KIND, &hook.hook_id.0)
            .await
            .unwrap();
        assert_eq!(svc.reconcile_hook_jobs().await.unwrap(), 1);
        let due_in = svc
            .store()
            .job_status(HOOK_JOB_KIND, &hook.hook_id.0)
            .await
            .unwrap()
            .expect("a row")
            .due_in;
        assert!(
            due_in >= Duration::from_secs(590),
            "full countdown, not the interrupted run's overdue deadline: {due_in:?}"
        );
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.run_count, 1, "no immediate re-execution");
    }

    /// A row with no persisted `nextRunAt` (or an unparseable one) is due a
    /// fresh `now + delayMs` countdown out; a persisted deadline is kept as
    /// it is.
    #[tokio::test]
    async fn a_hook_row_without_a_next_run_waits_a_fresh_delay() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let far_out = next_run_at_iso(MAX_HOOK_TTL_MS);
        let absent = countdown_row(&ws, &owner, "absent", None, far_out.clone());
        let garbled = countdown_row(
            &ws,
            &owner,
            "garbled",
            Some("not-a-timestamp".into()),
            far_out.clone(),
        );
        let later = countdown_row(
            &ws,
            &owner,
            "later",
            Some(next_run_at_iso(3_600_000)),
            far_out,
        );
        for hook in [&absent, &garbled, &later] {
            svc.store().insert_hook(hook).await.unwrap();
        }
        let due_in = |hook: &Hook| {
            let svc = svc.clone();
            let id = hook.hook_id.0.clone();
            async move {
                svc.store()
                    .job_status(HOOK_JOB_KIND, &id)
                    .await
                    .unwrap()
                    .expect("a row")
                    .due_in
            }
        };
        for hook in [&absent, &garbled] {
            let due = due_in(hook).await;
            assert!(
                due > Duration::from_secs(570) && due <= Duration::from_secs(600),
                "{}: a fresh countdown, {due:?}",
                hook.name
            );
        }
        let due = due_in(&later).await;
        assert!(
            due > Duration::from_secs(3_570) && due <= Duration::from_secs(3_600),
            "the persisted deadline: {due:?}"
        );
    }

    /// The expiry guard outranks an overdue countdown: a hook whose
    /// persisted `nextRunAt` AND `expiresAt` both passed while no runner ran
    /// expires on its next run without running the script.
    #[tokio::test]
    async fn an_overdue_hook_past_its_deadline_expires_without_running() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let hook = countdown_row(
            &ws,
            &owner,
            "overdue-expired",
            Some(next_run_at_iso(-120_000)),
            next_run_at_iso(-60_000),
        );
        svc.store().insert_hook(&hook).await.unwrap();
        let expired = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Expired).await;
        assert_eq!(expired.run_count, 1, "no run at/after expiry");
        assert!(expired.next_run_at.is_none());
        assert!(!hook_job_alive(&svc, &hook.hook_id).await);
    }

    /// A failed expiry write announces nothing and keeps the hook's job
    /// row (the run fails and is retried): the hook stays active in the
    /// store, so it must keep a row, and its owner is not told it expired.
    #[tokio::test]
    async fn a_failed_expiry_write_keeps_the_job_row() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let (fault, seen) = store_fault("expire_hook", usize::MAX);
        let svc = svc
            .with_hook_store_retry_base(Duration::from_millis(5))
            .with_hook_store_fault(fault);
        start_hook_jobs(&svc);
        let hook = countdown_row(
            &ws,
            &owner,
            "expiry-write-fails",
            Some(next_run_at_iso(-120_000)),
            next_run_at_iso(-60_000),
        );
        svc.store().insert_hook(&hook).await.unwrap();
        let deadline = std::time::Instant::now() + poll_deadline();
        while seen.lock().unwrap().len() < HOOK_STORE_RETRY_ATTEMPTS as usize {
            assert!(std::time::Instant::now() < deadline, "the expiry run ran");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Past the first run's retries the runner has recorded its failure.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.state, HookState::Scheduled);
        assert!(
            hook_job_alive(&svc, &hook.hook_id).await,
            "an active hook keeps its job row"
        );
        let types = hook_event_types(&svc, &ws, &[]).await;
        assert!(!types.contains(&HOOK_EXPIRED.to_string()), "{types:?}");
        assert_eq!(wake_count(&svc, &owner, "expired").await, 0);
    }

    /// A cancel that loses the race to a run's own terminal write (the hook
    /// already dispatched) is refused and leaves that run alone, so the run
    /// finishes its tail (its event and its owner's wake).
    #[tokio::test]
    async fn a_cancel_after_the_run_ended_the_hook_does_not_stop_the_run() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let hook = countdown_row(
            &ws,
            &owner,
            "ended-first",
            Some(next_run_at_iso(600_000)),
            next_run_at_iso(3_600_000),
        );
        svc.store().insert_hook(&hook).await.unwrap();
        // The run in flight in this process, which just committed the
        // hook's dispatch.
        let stop = Arc::new(tokio::sync::Notify::new());
        svc.runtime()
            .hook_tasks
            .lock()
            .unwrap()
            .insert(hook.hook_id.clone(), Arc::clone(&stop));
        assert!(svc
            .store()
            .finish_hook(&hook.hook_id, HookState::Dispatched, None)
            .await
            .unwrap());
        let err = svc
            .hook_cancel_op(&ws, &hook.hook_id, Some(&owner))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidParams(_)), "{err}");
        let stopped = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(100)),
            stop.notified(),
        )
        .await;
        assert!(stopped.is_err(), "the run was not stopped");
    }

    /// A wake delivered once shutdown has begun stays in the outbox (its
    /// queue entry may miss the queues' last save); the next process's
    /// outbox pass finds it delivered and only clears it.
    #[tokio::test]
    async fn a_wake_delivered_during_shutdown_stays_in_the_outbox_until_the_next_pass() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let mut hook = countdown_row(
            &ws,
            &owner,
            "shutdown-wake",
            None,
            next_run_at_iso(3_600_000),
        );
        hook.state = HookState::Dispatched;
        hook.dispatch_count = 1;
        let wake = svc.hook_wake(&hook, "late wake", "dispatched");
        svc.store()
            .insert_hook_with_wakes(&hook, wakes_json(std::slice::from_ref(&wake)).as_deref())
            .await
            .unwrap();
        svc.feature_settings_tasks().close();
        svc.deliver_hook_wakes(&hook, std::slice::from_ref(&wake))
            .await;
        assert_eq!(wait_for_wake_count(&svc, &owner, "late wake", 1).await, 1);
        assert_eq!(
            svc.store().hook_pending_wakes().await.unwrap().len(),
            1,
            "kept for the next process"
        );
        let restarted =
            crate::test_runtime::with_runtime(Services::new_isolated(svc.store().clone()));
        let later = OffsetDateTime::now_utc() + Duration::from_secs(1);
        assert_eq!(restarted.redeliver_hook_wakes(later).await.unwrap(), 1);
        assert!(svc.store().hook_pending_wakes().await.unwrap().is_empty());
        assert_eq!(
            wake_count(&svc, &owner, "late wake").await,
            1,
            "not doubled"
        );
    }

    /// A delivery that fails with a transient store error (`StoreBusy`: a
    /// pool checkout timed out before anything was queued) keeps the wake
    /// in the outbox; the next pass delivers it. A permanent failure (the
    /// owner is gone) drops it.
    #[tokio::test]
    async fn a_store_busy_delivery_keeps_the_wake_and_a_gone_owner_drops_it() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let busy = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let fault: HookStoreFault = {
            let busy = Arc::clone(&busy);
            Arc::new(Mutex::new(Box::new(move |name: &str| {
                (name == "deliver_wake" && busy.load(std::sync::atomic::Ordering::SeqCst))
                    .then(|| Error::StoreBusy("pool timed out".to_string()))
            })))
        };
        let svc = svc.with_hook_store_fault(fault);
        let mut hook = countdown_row(&ws, &owner, "busy-wake", None, next_run_at_iso(3_600_000));
        hook.state = HookState::Dispatched;
        hook.dispatch_count = 1;
        let wake = svc.hook_wake(&hook, "busy wake", "dispatched");
        svc.store()
            .insert_hook_with_wakes(&hook, wakes_json(std::slice::from_ref(&wake)).as_deref())
            .await
            .unwrap();
        svc.deliver_hook_wakes(&hook, std::slice::from_ref(&wake))
            .await;
        assert_eq!(
            svc.store().hook_pending_wakes().await.unwrap().len(),
            1,
            "a transient failure keeps the wake"
        );
        busy.store(false, std::sync::atomic::Ordering::SeqCst);
        let later = OffsetDateTime::now_utc() + Duration::from_secs(1);
        assert_eq!(svc.redeliver_hook_wakes(later).await.unwrap(), 1);
        assert_eq!(wait_for_wake_count(&svc, &owner, "busy wake", 1).await, 1);
        assert!(svc.store().hook_pending_wakes().await.unwrap().is_empty());

        // An owner that is gone cannot take a later delivery either.
        let mut orphan =
            countdown_row(&ws, &owner, "orphan-wake", None, next_run_at_iso(3_600_000));
        orphan.state = HookState::Dispatched;
        let wake = svc.hook_wake(&orphan, "orphan wake", "dispatched");
        svc.store()
            .insert_hook_with_wakes(&orphan, wakes_json(std::slice::from_ref(&wake)).as_deref())
            .await
            .unwrap();
        let mut gone = orphan.clone();
        gone.agent_id = AgentId("agent-gone".to_string());
        svc.deliver_hook_wakes(&gone, std::slice::from_ref(&wake))
            .await;
        assert!(svc.store().hook_pending_wakes().await.unwrap().is_empty());
    }

    /// The outbox pass leaves a wake younger than its bound (it may still be
    /// in its own run's delivery) and delivers it once the bound passes it.
    #[tokio::test]
    async fn the_outbox_pass_skips_a_wake_younger_than_its_bound() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let mut hook = countdown_row(&ws, &owner, "young-wake", None, next_run_at_iso(3_600_000));
        hook.state = HookState::Dispatched;
        let wake = svc.hook_wake(&hook, "young wake", "dispatched");
        svc.store()
            .insert_hook_with_wakes(&hook, wakes_json(&[wake]).as_deref())
            .await
            .unwrap();
        let bound = OffsetDateTime::now_utc() - crate::hook_jobs::HOOK_WAKE_REDELIVERY_AGE;
        assert_eq!(svc.redeliver_hook_wakes(bound).await.unwrap(), 0);
        assert_eq!(svc.store().hook_pending_wakes().await.unwrap().len(), 1);
        assert_eq!(wake_count(&svc, &owner, "young wake").await, 0);
        let later = OffsetDateTime::now_utc() + Duration::from_secs(1);
        assert_eq!(svc.redeliver_hook_wakes(later).await.unwrap(), 1);
        assert!(svc.store().hook_pending_wakes().await.unwrap().is_empty());
        assert_eq!(wait_for_wake_count(&svc, &owner, "young wake", 1).await, 1);
    }

    /// A cron hook's post-run reschedule recomputes the next fire from the
    /// EXPRESSION — after a `runNow` just like a natural tick — instead of
    /// ticking a fixed `delay_ms` cadence (which is 0 for cron rows and
    /// would busy-loop the scheduler).
    #[tokio::test]
    async fn cron_run_reschedules_from_expression() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "cron-tick",
                    "code": "return { dispatch: false };",
                    "cron": "* * * * *",
                }),
            )
            .await
            .expect("schedule cron hook");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.state, HookState::Scheduled);
        let before = OffsetDateTime::now_utc();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        // Wait on state too — `run_count` persists before the
        // Running→Scheduled write (intent-hq/monorepo#3055).
        let ran = wait_for_hook(&svc, &hook.hook_id, |h| {
            h.run_count == 2 && h.state == HookState::Scheduled
        })
        .await;
        let next = OffsetDateTime::parse(ran.next_run_at.as_deref().unwrap(), &Rfc3339)
            .expect("parse recomputed nextRunAt");
        assert!(next > before, "strictly future: {next}");
        assert!(
            next <= before + time::Duration::seconds(121),
            "the every-minute expression's next occurrence, not a stale or \
             far-out deadline: {next}"
        );
        assert!(
            hook_job_alive(&svc, &hook.hook_id).await,
            "task still alive"
        );
    }

    /// `runNow` on a `runAt` hook fires the one-shot EARLY and retires it —
    /// the manual trigger is honored over the timestamp: the hook goes
    /// terminal with the FIRED notice and there is no re-arm back to the
    /// original fire time.
    #[tokio::test]
    async fn run_now_on_run_at_fires_early_and_retires() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "early-timer",
                    "code": "return { dispatch: false };",
                    "runAt": next_run_at_iso(3_600_000),
                }),
            )
            .await
            .expect("schedule runAt hook");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.state, HookState::Scheduled);
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        let fired = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Expired).await;
        assert_eq!(fired.run_count, 2, "validation run + the early fire");
        assert!(
            fired.next_run_at.is_none(),
            "no re-arm to the original fire time"
        );
        wait_for_task_exit(&svc, &hook.hook_id).await;
        let text = wait_for_wake(&svc, &owner, "fired and is now retired").await;
        assert!(!text.contains("expired after reaching its TTL"), "{text}");
    }

    /// A `runAt` fire that continues (no dispatch) is terminal: the one-shot
    /// timer retires as `expired` with the FIRED notice — not the TTL
    /// wording — and the task exits (no re-arm).
    #[tokio::test]
    async fn run_at_fire_without_dispatch_retires_hook() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Overdue-but-in-grace row (fire passed while no runner ran): its
        // job row is due at the absolute deadline, so the run starts
        // promptly — the deterministic way to drive a one-shot fire without
        // waiting out a real future timestamp.
        let fire_at = next_run_at_iso(-5_000);
        let mut hook = countdown_row(
            &ws,
            &owner,
            "one-shot-timer",
            Some(fire_at.clone()),
            next_run_at_iso(RUN_AT_GRACE_MS - 5_000),
        );
        hook.delay_ms = 0;
        hook.run_at = Some(fire_at);
        svc.store().insert_hook(&hook).await.unwrap();
        let fired = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Expired).await;
        assert_eq!(fired.run_count, 2, "the fire ran exactly once");
        assert!(fired.next_run_at.is_none(), "no re-arm after the fire");
        wait_for_task_exit(&svc, &hook.hook_id).await;
        let text = wait_for_wake(&svc, &owner, "fired and is now retired").await;
        assert!(!text.contains("expired after reaching its TTL"), "{text}");
        let types = hook_event_types(&svc, &ws, &[HOOK_RUN_COMPLETED, HOOK_EXPIRED]).await;
        assert!(types.contains(&HOOK_EXPIRED.to_string()), "{types:?}");
    }

    /// A `runAt` fire that dispatches takes the normal one-shot dispatch
    /// path: owner woken with the message + retired note, terminal
    /// `dispatched` state.
    #[tokio::test]
    async fn run_at_fire_with_dispatch_wakes_owner() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let fire_at = next_run_at_iso(-5_000);
        let mut hook = countdown_row(
            &ws,
            &owner,
            "one-shot-dispatch",
            Some(fire_at.clone()),
            next_run_at_iso(RUN_AT_GRACE_MS - 5_000),
        );
        hook.delay_ms = 0;
        hook.run_at = Some(fire_at);
        hook.code = "return { dispatch: true, message: 'timer went off' };".to_string();
        svc.store().insert_hook(&hook).await.unwrap();
        let fired = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Dispatched).await;
        assert_eq!(fired.dispatch_count, 1);
        assert!(fired.next_run_at.is_none());
        wait_for_task_exit(&svc, &hook.hook_id).await;
        let text = wait_for_wake(&svc, &owner, "timer went off").await;
        assert!(text.contains("now retired"), "{text}");
    }

    #[tokio::test]
    async fn hook_scripts_reach_ws_bindings() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // The script calls a real `ws.*` binding (workspace details) during
        // its immediate validation run, proving the prelude + host dispatch
        // are wired with the hook's workspace pinned (the same environment
        // that carries `ws.host.exec`).
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "ws-probe",
                    "code": "const d = await ws.workspace.details(); \
                             if (!d.id) throw new Error('no workspace'); \
                             return { dispatch: true, message: 'ws id ' + d.id };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        assert_eq!(out["dispatched"], json!(true));
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        let text = serde_json::to_string(&session.messages).unwrap();
        assert!(text.contains(&format!("ws id {}", ws.0)), "{text}");
    }

    #[tokio::test]
    async fn console_logs_persist_on_continue_and_dispatch() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Continue run (the schedule-time validation run) captures logs.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "logger",
                    "code": "console.log('checked', 3, 'PRs'); \
                             console.warn({ ok: true }); \
                             return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(
            hook.last_logs.as_deref(),
            Some("checked 3 PRs\n{\"ok\":true}")
        );
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.last_logs, hook.last_logs);
        // hook.list serializes lastLogs.
        let listed = svc.hook_list_op(&ws, Some(&owner), false).await.unwrap();
        assert_eq!(
            listed["hooks"][0]["lastLogs"],
            json!("checked 3 PRs\n{\"ok\":true}")
        );

        // Dispatch run persists that run's logs and appends them to the wake.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "one-shot-log",
                    "code": "console.info('all green'); \
                             return { dispatch: true, message: 'done' };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.last_logs.as_deref(), Some("all green"));
        let text = wait_for_wake(&svc, &owner, "[hook logs]").await;
        assert!(text.contains("all green"), "{text}");
        // The terminal note is the final line — after the [hook logs] section.
        let logs_at = text.find("[hook logs]").expect("logs section");
        let note_at = text
            .find("now retired and will not run again")
            .expect("terminal note");
        assert!(note_at > logs_at, "{text}");
    }

    #[tokio::test]
    async fn no_logging_leaves_last_logs_null() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "silent",
                    "code": "return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.last_logs, None);
        let listed = svc.hook_list_op(&ws, Some(&owner), false).await.unwrap();
        assert_eq!(listed["hooks"][0].get("lastLogs"), None);
        // No `[hook logs]` section on a log-free run's wake path either.
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        let text = serde_json::to_string(&session.messages).unwrap();
        assert!(!text.contains("[hook logs]"), "{text}");
    }

    #[tokio::test]
    async fn console_logs_persist_when_run_throws() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Seed a scheduled row directly (the throwing script would fail the
        // schedule-time validation run); its insert writes its job row.
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "log-then-throw".to_string(),
            code: "console.log('made it here'); throw new Error('kaput');".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(MAX_HOOK_TTL_MS)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Evicted).await;
        assert!(hook.last_error.as_deref().unwrap().contains("kaput"));
        assert_eq!(hook.last_logs.as_deref(), Some("made it here"));
        // The evict wake carries the logs section, with the terminal note
        // after it.
        let text = wait_for_wake(&svc, &owner, "[hook logs]").await;
        assert!(text.contains("made it here"), "{text}");
        let logs_at = text.find("[hook logs]").expect("logs section");
        let note_at = text.find("will not run again").expect("terminal note");
        assert!(note_at > logs_at, "{text}");
    }

    #[tokio::test]
    async fn console_buffer_truncates_from_the_head() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // 150 lines > the 100-line cap: the head is dropped and the marker
        // line prepended; the newest lines survive.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "chatty",
                    "code": "for (let i = 0; i < 150; i++) console.log('line', i); \
                             return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        let logs = hook.last_logs.expect("logs captured");
        assert!(
            logs.starts_with("[earlier log lines truncated]\n"),
            "{logs}"
        );
        assert!(!logs.contains("line 49\n"), "head dropped: {logs}");
        assert!(logs.contains("line 50"), "{logs}");
        assert!(logs.ends_with("line 149"), "{logs}");
        let lines = logs.lines().count();
        assert_eq!(lines, 101, "100 kept + marker, got {lines}");
    }

    #[test]
    fn wake_logs_section_is_head_truncated() {
        assert_eq!(with_wake_logs("msg", None), "msg");
        assert_eq!(with_wake_logs("msg", Some("")), "msg");
        assert_eq!(
            with_wake_logs("msg", Some("a\nb")),
            "msg\n\n[hook logs]\na\nb"
        );
        let long = "x".repeat(HOOK_WAKE_LOGS_CAP + 100);
        let out = with_wake_logs("msg", Some(&long));
        assert!(out.starts_with("msg\n\n[hook logs]\n[earlier log lines truncated]\n"));
        assert!(out.ends_with(&"x".repeat(HOOK_WAKE_LOGS_CAP)));
        assert_eq!(
            out.len(),
            "msg\n\n[hook logs]\n[earlier log lines truncated]\n".len() + HOOK_WAKE_LOGS_CAP
        );
    }

    #[test]
    fn bound_wake_text_keeps_under_cap_and_head_truncates_over_cap() {
        assert_eq!(bound_wake_text("short"), "short");
        let exact = "x".repeat(HOOK_DISPATCH_MESSAGE_MAX_CHARS);
        assert_eq!(bound_wake_text(&exact), exact);

        let over = "x".repeat(HOOK_DISPATCH_MESSAGE_MAX_CHARS + 100);
        let out = bound_wake_text(&over);
        assert!(out.starts_with(&exact), "head kept");
        let marker = &out[HOOK_DISPATCH_MESSAGE_MAX_CHARS..];
        assert!(
            marker.starts_with("\n[hook message truncated: 100 of "),
            "{marker}"
        );
        assert!(marker.ends_with(']'), "{marker}");

        // Multi-byte chars: the cut lands on a char boundary and counts
        // chars, not bytes.
        let wide = "é".repeat(HOOK_DISPATCH_MESSAGE_MAX_CHARS + 1);
        let out = bound_wake_text(&wide);
        assert!(out.starts_with(&"é".repeat(HOOK_DISPATCH_MESSAGE_MAX_CHARS)));
        assert!(out.contains("[hook message truncated: 1 of "), "{out}");
    }

    /// A hook returning a multi-megabyte dispatch `message` cannot queue it
    /// verbatim: the persisted wake carries the head plus a truncation
    /// marker, bounded near the cap.
    #[tokio::test]
    async fn oversized_dispatch_message_is_bounded_before_wake() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "chatty",
                    "code": "return { dispatch: true, message: 'x'.repeat(2 * 1024 * 1024) };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        assert_eq!(out["dispatched"], json!(true));
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        let last = session.messages.last().expect("wake message persisted");
        let text = serde_json::to_string(&last.content).unwrap();
        assert!(text.contains("[hook message truncated:"), "marker missing");
        assert!(
            !text.contains(&"x".repeat(HOOK_DISPATCH_MESSAGE_MAX_CHARS + 1)),
            "payload past the cap leaked into the wake"
        );
        assert!(
            text.len() < HOOK_DISPATCH_MESSAGE_MAX_CHARS + 1024,
            "wake not bounded: {} bytes",
            text.len()
        );
    }

    /// A run that throws a multi-megabyte error cannot flood the eviction
    /// wake either: the notice carries the bounded error text.
    #[tokio::test]
    async fn oversized_eviction_error_is_bounded_before_wake() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "loud-throw".to_string(),
            code: "throw new Error('k'.repeat(2 * 1024 * 1024));".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(MAX_HOOK_TTL_MS)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Evicted).await;
        wait_for_wake(&svc, &owner, "[hook message truncated:").await;
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        let last = session.messages.last().expect("wake message persisted");
        let text = serde_json::to_string(&last.content).unwrap();
        assert!(text.contains("evicted"), "eviction notice missing");
        assert!(
            !text.contains(&"k".repeat(HOOK_DISPATCH_MESSAGE_MAX_CHARS + 1)),
            "error text past the cap leaked into the wake"
        );
        assert!(
            text.len() < HOOK_DISPATCH_MESSAGE_MAX_CHARS + 1024,
            "wake not bounded: {} bytes",
            text.len()
        );
    }

    /// Functional counterpart of the store-only bound test above: with a real
    /// `AgentManager` attached and the mock ACP provider, the validation-run
    /// dispatch of a 2 MiB message wakes the owner through the runtime path
    /// (`deliver_wake_message` → `try_begin_turn` → worker), the prompt the
    /// provider actually receives is bounded and carries the marker, and a
    /// follow-up turn on the same session completes normally.
    #[tokio::test]
    async fn oversized_dispatch_wake_drives_bounded_provider_turn() {
        use std::sync::Arc;

        use intent_acp::EventSink;

        use intent_services::feature_api::agent_manager::{
            AgentManager, BusEventSink, TurnOptions,
        };

        let script = intent_core::canonicalize(
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../intentd/tests/fixtures/mock-acp-agent.mjs"),
        )
        .expect("mock-acp-agent.mjs fixture exists")
        .display()
        .to_string();
        let prompt_log =
            std::env::temp_dir().join(format!("itd-hook-bound-{}.jsonl", uuid::Uuid::new_v4()));
        let prompt_log_s = prompt_log.to_string_lossy().into_owned();
        let _env = intent_services::feature_api::agent_manager::tests::EnvGuard::set_all(&[
            ("MOCK_AGENT_SCRIPT_PATH", script.as_str()),
            ("MOCK_AGENT_PROMPT_LOG", prompt_log_s.as_str()),
        ]);

        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let owner = AgentId::from("agent-hooks-mock");
        let mut session = agent(&ws, "agent-hooks-mock");
        session.provider = Some("mock".to_string());
        store.insert_agent_session(&session).await.expect("agent");
        let bus = EventBus::new(store.clone());
        let root = tempfile::tempdir().expect("temp workspaces root");
        let svc = crate::test_runtime::with_runtime(Services::new_isolated(store))
            .with_event_bus(bus.clone())
            .with_workspaces_root(root.path().to_path_buf());
        let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus));
        let mgr = Arc::new(AgentManager::new(svc.clone(), sink, 8));
        svc.attach_agent_manager(&mgr);

        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "chatty",
                    "code": "return { dispatch: true, message: 'x'.repeat(2 * 1024 * 1024) };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        assert_eq!(out["dispatched"], json!(true));

        // The wake drove a real provider turn: an assistant row lands and the
        // manager settles idle.
        let assistant_rows = |messages: &[intent_core::AgentMessage]| {
            messages.iter().filter(|m| m.role == "assistant").count()
        };
        let messages = wait_for_assistant_rows(&svc, &mgr, &owner, 1).await;
        assert_eq!(assistant_rows(&messages), 1, "{messages:?}");

        // What the provider RECEIVED (mock prompt log, turn 1) is the bounded
        // wake: the marker is present and the payload run is exactly the cap
        // (the first-turn prelude around it is not the hook's to bound).
        let log = std::fs::read_to_string(&prompt_log).expect("mock prompt log written");
        let turn1: serde_json::Value =
            serde_json::from_str(log.lines().next().expect("turn 1 logged")).unwrap();
        assert_eq!(turn1["turn"], json!(1));
        let prompt = turn1["text"].as_str().expect("prompt text");
        assert!(
            prompt.contains("[hook message truncated:"),
            "provider prompt lacks the marker"
        );
        assert!(
            prompt.contains(&"x".repeat(HOOK_DISPATCH_MESSAGE_MAX_CHARS)),
            "the kept head did not reach the provider"
        );
        assert!(
            !prompt.contains(&"x".repeat(HOOK_DISPATCH_MESSAGE_MAX_CHARS + 1)),
            "payload past the cap reached the provider"
        );

        // The owner keeps working after the bounded wake: a follow-up turn
        // runs to completion on the same session.
        mgr.send_message(
            owner.clone(),
            ws.clone(),
            "follow-up after the bounded wake".to_string(),
            None,
            TurnOptions::default(),
        )
        .await
        .expect("follow-up send_message");
        let messages = wait_for_assistant_rows(&svc, &mgr, &owner, 2).await;
        assert_eq!(assistant_rows(&messages), 2, "{messages:?}");
        let log = std::fs::read_to_string(&prompt_log).expect("mock prompt log");
        assert_eq!(
            log.lines().count(),
            2,
            "provider saw exactly two prompts: {log}"
        );
        let _ = std::fs::remove_file(&prompt_log);
    }

    /// Poll the persisted transcript until it holds `want` assistant rows and
    /// the manager reports the owner idle (the mock ACP turn is a real child
    /// process, so allow well past `poll_deadline()`).
    async fn wait_for_assistant_rows(
        svc: &Services,
        mgr: &intent_services::feature_api::agent_manager::AgentManager,
        owner: &AgentId,
        want: usize,
    ) -> Vec<intent_core::AgentMessage> {
        let deadline =
            std::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(30));
        loop {
            let messages = svc
                .store()
                .get_agent_messages(owner, None)
                .await
                .expect("messages");
            let have = messages.iter().filter(|m| m.role == "assistant").count();
            if have >= want && !mgr.is_busy_for_test(owner) {
                return messages;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "turn never completed: {have}/{want} assistant rows, busy={}",
                mgr.is_busy_for_test(owner)
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test]
    async fn state_persists_from_validation_run_and_carries_into_next_run() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // The validation run sees `hookState === null`, persists a counter,
        // and each later run increments it — dispatching once it reaches 2.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "counter",
                    "code": "const n = (hookState === null) ? 0 : hookState.n; \
                             if (n >= 2) { \
                               return { dispatch: true, message: 'count ' + n }; \
                             } \
                             return { dispatch: false, state: { n: n + 1 } };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        // The validation (arming) run persisted its state.
        assert_eq!(hook.last_state.as_deref(), Some("{\"n\":1}"));
        // hook.list serializes lastState.
        let listed = svc.hook_list_op(&ws, Some(&owner), false).await.unwrap();
        assert_eq!(listed["hooks"][0]["lastState"], json!("{\"n\":1}"));
        // Second run reads the injected state and advances it.
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| {
            h.last_state.as_deref() == Some("{\"n\":2}")
        })
        .await;
        // Third run dispatches with the carried-over count.
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow again");
        wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Dispatched).await;
        wait_for_wake(&svc, &owner, "count 2").await;
    }

    /// Regression for intent-hq/monorepo#3231 (functional half): a hook's
    /// `ws.host.exec` with no explicit `cwd` runs from the workspace root,
    /// not the daemon's own process cwd.
    #[cfg(unix)]
    #[tokio::test]
    async fn hook_host_exec_defaults_cwd_to_workspace_root() {
        let (_tmp, _root, svc, _ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // A second workspace WITH a filesystem root (the setup default has
        // none): the hook's exec must land there.
        let root = tempfile::tempdir().expect("workspace root");
        let ws = WorkspaceId::new();
        let mut row = workspace(&ws);
        row.worktree_path = Some(root.path().to_string_lossy().into_owned());
        svc.store().insert_workspace(&row).await.expect("ws");
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "cwd-probe",
                    "code": "const r = await ws.host.exec({ command: 'pwd' }); \
                             return { dispatch: true, message: 'pwd=' + r.stdout.trim() };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        assert_eq!(out["dispatched"], json!(true));
        let expected = root.path().to_string_lossy().into_owned();
        // macOS `/tmp` resolves through a `/private` symlink; accept either.
        let canonical = intent_core::canonicalize(root.path())
            .map_or_else(|_| expected.clone(), |p| p.to_string_lossy().into_owned());
        let session = svc
            .store()
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        let text = serde_json::to_string(&session.messages).unwrap();
        assert!(
            text.contains(&format!("pwd={expected}")) || text.contains(&format!("pwd={canonical}")),
            "hook exec must run from the workspace root ({expected} or {canonical}): {text}"
        );
    }

    /// Regression for intent-hq/monorepo#3231 (observability half): a run
    /// whose `ws.host.exec` fails (nonzero exit) without the script throwing
    /// persists a failure summary to `lastError` on the still-active hook,
    /// and a later all-healthy run clears it.
    #[cfg(unix)]
    #[tokio::test]
    async fn host_exec_failure_persists_last_error_and_recovery_clears_it() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Note-driven command switch: `fail` → exit 3, anything else → ok.
        let mut probe = note(&ws, "exec-note", "fail");
        svc.store().insert_note(&probe).await.unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "exec-failures",
                    "code": "const n = await ws.note.read('exec-note'); \
                             const arg = n.content.includes('fail') ? 'echo broken >&2; exit 3' : 'true'; \
                             await ws.host.exec({ command: 'sh', args: ['-c', arg] }); \
                             return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        // The validation run's failed exec landed in lastError, the hook is
        // still active, and hook.list serializes it.
        assert_eq!(hook.state, HookState::Scheduled);
        let err = hook.last_error.as_deref().expect("lastError persisted");
        assert!(err.contains("1 host exec call failed"), "{err}");
        assert!(err.contains("exit code 3"), "{err}");
        assert!(err.contains("broken"), "stderr snippet included: {err}");
        // lastError is workspace-visible: raw args stay out (command name +
        // arg count only), so a token passed as an argument never persists.
        assert!(err.contains("sh (2 args)"), "{err}");
        assert!(
            !err.contains("echo broken"),
            "raw args must not persist: {err}"
        );
        let listed = svc.hook_list_op(&ws, Some(&owner), false).await.unwrap();
        assert_eq!(
            listed["hooks"][0]["lastError"].as_str(),
            hook.last_error.as_deref()
        );
        // A recovered run clears the warning.
        probe.content = "ok".to_string();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&probe.workspace_id, &probe.id)
                    .await,
                &probe,
            )
            .await
            .unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        // Wait on state too — `run_count` and `last_error` persist before
        // the Running→Scheduled write (intent-hq/monorepo#3055,
        // intent-hq/intent#5006).
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| {
            h.run_count == 2 && h.last_error.is_none() && h.state == HookState::Scheduled
        })
        .await;
        assert_eq!(hook.last_error, None);
        assert_eq!(hook.state, HookState::Scheduled);
    }

    /// A run whose `ws.host.exec` is refused because the daemon is shutting
    /// down is not a hook failure: the hook stays active with no `lastError`
    /// and runs again on its next tick (a release watcher was evicted with
    /// "internal error: daemon shutting down" after 4 healthy runs).
    #[cfg(unix)]
    #[tokio::test]
    async fn run_that_hits_shutdown_stays_active_and_runs_again() {
        async fn set_gate(svc: &Services, gate: &mut intent_core::Note, content: &str) {
            gate.content = content.to_string();
            svc.store()
                .update_note(
                    &svc.store()
                        .lock_note_content(&gate.workspace_id, &gate.id)
                        .await,
                    gate,
                )
                .await
                .unwrap();
        }
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let mut gate = note(&ws, "gate-note", "skip");
        svc.store().insert_note(&gate).await.unwrap();
        let code = "const n = await ws.note.read('gate-note'); \
                    if (n.content.includes('exec')) await ws.host.exec({ command: 'true' }); \
                    return { dispatch: false };";
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "shutdown-retry", "code": code, "delayMs": 600_000 }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.run_count, 1);
        let scheduled_for = hook.next_run_at.clone();

        svc.host_exec_runtime().shutdown().await;
        set_gate(&svc, &mut gate, "exec").await;
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| {
            h.state == HookState::Scheduled && h.next_run_at != scheduled_for
        })
        .await;
        assert_eq!(hook.run_count, 1, "an interrupted run is not counted");
        assert_eq!(hook.last_error, None);
        assert!(hook_job_alive(&svc, &hook.hook_id).await);

        set_gate(&svc, &mut gate, "skip").await;
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| {
            h.run_count == 2 && h.state == HookState::Scheduled
        })
        .await;
        assert_eq!(hook.last_error, None);

        // A first run that hits shutdown refuses the schedule as a shutdown,
        // not as a broken script.
        set_gate(&svc, &mut gate, "exec").await;
        let refused = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "shutdown-first", "code": code, "delayMs": 600_000 }),
            )
            .await;
        assert!(matches!(refused, Err(Error::ShuttingDown)), "{refused:?}");
    }

    /// The summary names the uncapped failure total and flags the lines the
    /// per-run capture cap omitted, so >cap failures never read as exactly
    /// cap; an absent total (defensive) falls back to the captured count.
    #[test]
    fn exec_failure_summary_flags_over_cap_total() {
        let lines = json!(["a -> exit code 1", "b -> exit code 1"]);
        let out = parse_exec_failures(Some(&lines), Some(&json!(8))).unwrap();
        assert!(out.contains("8 host exec calls failed"), "{out}");
        assert!(out.contains("…and 6 more not shown"), "{out}");
        let out = parse_exec_failures(Some(&lines), None).unwrap();
        assert!(out.contains("2 host exec calls failed"), "{out}");
        assert!(!out.contains("more not shown"), "{out}");
    }

    #[tokio::test]
    async fn absent_state_keeps_and_null_state_clears() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Validation run sets state; the note-driven script then omits
        // `state` (keep) and finally returns `state: null` (clear).
        let mut probe = note(&ws, "state-note", "keep");
        svc.store().insert_note(&probe).await.unwrap();
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "keep-clear",
                    "code": "const n = await ws.note.read('state-note'); \
                             if (hookState === null) { \
                               return { dispatch: false, state: { armed: true } }; \
                             } \
                             if (n.content.includes('clear')) { \
                               return { dispatch: false, state: null }; \
                             } \
                             return { dispatch: false };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.last_state.as_deref(), Some("{\"armed\":true}"));
        // Omitted `state` keeps the previous value.
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| h.run_count == 2).await;
        assert_eq!(hook.last_state.as_deref(), Some("{\"armed\":true}"));
        // `state: null` clears it.
        probe.content = "clear".to_string();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&probe.workspace_id, &probe.id)
                    .await,
                &probe,
            )
            .await
            .unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow again");
        // run_count persists before the state clear — wait on both.
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| {
            h.run_count == 3 && h.last_state.is_none()
        })
        .await;
        assert_eq!(hook.last_state, None);
    }

    #[tokio::test]
    async fn oversized_state_is_dropped_with_a_log_warning() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // First run persists a small state; the second returns one beyond
        // the 16 KiB cap — the previous state must survive and the run's
        // logs must carry the warning line.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "too-big",
                    "code": "if (hookState === null) { \
                               return { dispatch: false, state: { small: true } }; \
                             } \
                             return { dispatch: false, state: { big: 'x'.repeat(20000) } };",
                    "delayMs": 10_000,
                }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(hook.last_state.as_deref(), Some("{\"small\":true}"));
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        // run_count persists before last_logs — wait for the warning too.
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| {
            h.run_count == 2
                && h.last_logs
                    .as_deref()
                    .is_some_and(|l| l.contains("[hook state dropped:"))
        })
        .await;
        assert_eq!(
            hook.last_state.as_deref(),
            Some("{\"small\":true}"),
            "previous state kept on overflow"
        );
        let logs = hook.last_logs.expect("warning logged");
        assert!(logs.contains("[hook state dropped:"), "{logs}");
    }

    #[tokio::test]
    async fn a_persisted_hook_state_is_injected_into_the_next_run() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Seed a scheduled row whose last_state was persisted by a previous
        // daemon lifetime, and prove its next run sees the injected
        // hookState by dispatching with its value.
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "persisted".to_string(),
            code: "return { dispatch: true, message: 'saw n=' + hookState.n };".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 1,
            last_error: None,
            last_logs: None,
            last_state: Some("{\"n\":7}".to_string()),
            expires_at: Some(next_run_at_iso(MAX_HOOK_TTL_MS)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        // A null/missing hookState would throw on `.n` and evict instead.
        wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Dispatched).await;
        wait_for_wake(&svc, &owner, "saw n=7").await;
    }

    /// Wire a settings registry with the given `agentFeatures.*` overrides
    /// applied, so gates under test read them via `effective_settings()`.
    fn features_registry(
        overrides: &[(&str, bool)],
    ) -> (
        tempfile::TempDir,
        Arc<intent_services::feature_api::SettingsRegistry>,
    ) {
        let dir = tempfile::tempdir().expect("temp config dir");
        let registry = Arc::new(
            intent_services::feature_api::SettingsRegistry::load(dir.path().join("config.toml"))
                .expect("load registry"),
        );
        let changes: Vec<(String, Value)> = overrides
            .iter()
            .map(|(key, on)| (format!("agentFeatures.{key}"), json!(on)))
            .collect();
        registry.apply(&changes).expect("apply overrides");
        (dir, registry)
    }

    #[tokio::test]
    async fn schedule_rejected_when_background_hooks_disabled() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let (_cfg, registry) = features_registry(&[("backgroundHooks", false)]);
        let svc = svc.with_settings_registry(registry);
        start_hook_jobs(&svc);
        let err = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "gated", "code": "return { dispatch: false };",
                         "delayMs": 10_000 }),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("disabled in settings (agentFeatures.backgroundHooks = false)"),
            "{err}"
        );
        // Rejected before the validation run: nothing persisted.
        assert!(svc.store().load_active_hooks().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn active_hooks_keep_running_when_background_hooks_disabled() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let (_cfg, registry) = features_registry(&[("backgroundHooks", false)]);
        let svc = svc.with_settings_registry(registry);
        start_hook_jobs(&svc);
        // An active row from before the toggle: the toggle only rejects NEW
        // schedules, so this hook keeps running to its terminal state.
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "survivor".to_string(),
            code: "return { dispatch: true, message: 'ran while disabled' };".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 1,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(MAX_HOOK_TTL_MS)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow still drives an already-active hook");
        wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Dispatched).await;
        wait_for_wake(&svc, &owner, "ran while disabled").await;
    }

    #[tokio::test]
    async fn hook_runs_use_feature_gated_prelude_and_dispatch() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let (_cfg, registry) = features_registry(&[("hostExec", false)]);
        let svc = svc.with_settings_registry(registry);
        start_hook_jobs(&svc);
        // The validation run executes with the gated environment: `ws.host`
        // is pruned from the prelude and a raw `host({...})` frame is denied
        // at dispatch. Both observations ride back on the dispatch message.
        let code = "let denied = '';\n\
                    try { await host({ method: 'host.exec', args: { command: 'echo' } }); }\n\
                    catch (e) { denied = String(e); }\n\
                    return { dispatch: true, message: typeof ws.host + '|' + denied };";
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "gated-env", "code": code, "delayMs": 10_000 }),
            )
            .await
            .expect("validation run dispatches");
        assert_eq!(out.get("dispatched"), Some(&json!(true)));
        let wake = wait_for_wake(&svc, &owner, "undefined|").await;
        assert!(
            wake.contains("disabled in settings (agentFeatures.hostExec = false)"),
            "{wake}"
        );
    }

    /// A hook owned by a sub-agent session (`is_background`, and equally a
    /// `parent_agent_id`) runs with the sub-agent question gate: the prelude
    /// omits `ws.app.question` and a raw `host({...})` frame is denied with
    /// the top-level-only redirect — never the settings-gate error. The
    /// top-level owner's hook keeps the binding installed.
    #[tokio::test]
    async fn sub_agent_owned_hook_runs_with_question_gate() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let mut bg = agent(&ws, "agent-bg-hooks");
        bg.is_background = true;
        svc.store().insert_agent_session(&bg).await.unwrap();
        let code = "let denied = '';\n\
                    try { await host({ method: 'app.question.ask', args: { question: { header: 'h', question: 'q', options: [{label:'a'},{label:'b'}] } } }); }\n\
                    catch (e) { denied = String(e); }\n\
                    return { dispatch: true, message: typeof (ws.app && ws.app.question) + '|' + denied };";
        let out = svc
            .hook_schedule_op(
                &ws,
                &bg.id,
                &json!({ "name": "sub-agent-gate", "code": code, "delayMs": 10_000 }),
            )
            .await
            .expect("validation run dispatches");
        assert_eq!(out.get("dispatched"), Some(&json!(true)));
        let wake = wait_for_wake(&svc, &bg.id, "undefined|").await;
        assert!(
            wake.contains("only available to top-level agents")
                && wake.contains("ws.agent.requestDiscussion"),
            "{wake}"
        );
        assert!(!wake.contains("disabled in settings"), "{wake}");

        // The top-level owner's hook keeps the question binding installed.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "top-level-env",
                         "code": "return { dispatch: true, message: 'q=' + typeof (ws.app && ws.app.question) };",
                         "delayMs": 10_000 }),
            )
            .await
            .expect("validation run dispatches");
        assert_eq!(out.get("dispatched"), Some(&json!(true)));
        wait_for_wake(&svc, &owner, "q=object").await;
    }

    #[test]
    fn ttl_clamp_defaults_and_bounds() {
        assert_eq!(clamp_ttl_ms(None), MAX_HOOK_TTL_MS);
        assert_eq!(clamp_ttl_ms(Some(100_000_000)), MAX_HOOK_TTL_MS);
        assert_eq!(clamp_ttl_ms(Some(1)), MIN_HOOK_DELAY_MS);
        assert_eq!(clamp_ttl_ms(Some(0)), MIN_HOOK_DELAY_MS);
        assert_eq!(clamp_ttl_ms(Some(-5)), MIN_HOOK_DELAY_MS);
        assert_eq!(clamp_ttl_ms(Some(300_000)), 300_000);
        assert_eq!(clamp_ttl_ms(Some(7_200_000)), 7_200_000);
        // Cron-kind clamp: same floor, 7-day default and cap.
        assert_eq!(clamp_cron_ttl_ms(None), MAX_CRON_HOOK_TTL_MS);
        assert_eq!(clamp_cron_ttl_ms(Some(i64::MAX)), MAX_CRON_HOOK_TTL_MS);
        assert_eq!(clamp_cron_ttl_ms(Some(0)), MIN_HOOK_DELAY_MS);
        // A value over the 24h delay cap but under the cron cap survives.
        assert_eq!(clamp_cron_ttl_ms(Some(2 * 86_400_000)), 2 * 86_400_000);
    }

    /// Milliseconds between a hook's `created_at` and `expires_at`.
    fn ttl_of(hook: &Hook) -> i64 {
        let created = OffsetDateTime::parse(&hook.created_at, &Rfc3339).expect("created_at");
        let expires =
            OffsetDateTime::parse(hook.expires_at.as_deref().expect("expires_at"), &Rfc3339)
                .expect("expires_at");
        i64::try_from((expires - created).whole_milliseconds()).expect("ttl fits in i64")
    }

    #[tokio::test]
    async fn schedule_persists_clamped_expires_at() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Omitted ttlMs → the 24-hour default.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "default-ttl", "code": "return { dispatch: false };",
                         "delayMs": 10_000 }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(ttl_of(&hook), MAX_HOOK_TTL_MS);
        // Oversized ttlMs → clamped to the cap; undersized → the 10s floor.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "big-ttl", "code": "return { dispatch: false };",
                         "delayMs": 10_000, "ttlMs": 100_000_000 }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(ttl_of(&hook), MAX_HOOK_TTL_MS);
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "small-ttl", "code": "return { dispatch: false };",
                         "delayMs": 10_000, "ttlMs": 1 }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(ttl_of(&hook), MIN_HOOK_DELAY_MS);
        // In-range ttlMs persists as-is; the row round-trips and hook.list
        // serializes expiresAt.
        let out = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({ "name": "mid-ttl", "code": "return { dispatch: false };",
                         "delayMs": 10_000, "ttlMs": 300_000 }),
            )
            .await
            .expect("schedule");
        let hook: Hook = serde_json::from_value(out["hook"].clone()).unwrap();
        assert_eq!(ttl_of(&hook), 300_000);
        let stored = svc.store().get_hook(&hook.hook_id).await.unwrap();
        assert_eq!(stored.expires_at, hook.expires_at);
        let listed = svc.hook_list_op(&ws, Some(&owner), false).await.unwrap();
        let mid = listed["hooks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|h| h["name"] == json!("mid-ttl"))
            .expect("mid-ttl listed");
        assert_eq!(mid["expiresAt"], json!(hook.expires_at.unwrap()));
    }

    #[tokio::test]
    async fn hook_expires_during_sleep_and_wakes_owner() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        // Deadline 3s out (wide enough that a loaded host cannot burn
        // through it before the insert — monorepo#1358), inter-run delay 10
        // minutes: the row is due at the expiry, and that run expires the
        // hook without running the script.
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "short-ttl".to_string(),
            code: "return { dispatch: false };".to_string(),
            delay_ms: 600_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 2,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(3_000)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        let expired = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Expired).await;
        assert_eq!(expired.run_count, 2, "no run at/after expiry");
        assert!(expired.next_run_at.is_none());
        let types = hook_event_types(&svc, &ws, &[HOOK_EXPIRED]).await;
        assert!(types.contains(&HOOK_EXPIRED.to_string()), "{types:?}");
        assert!(!types.contains(&HOOK_RUN_STARTED.to_string()), "{types:?}");
        let text = wait_for_wake(&svc, &owner, "expired after reaching its TTL").await;
        assert!(text.contains("2 runs completed"), "{text}");
        assert!(text.contains("ws.hook.schedule"), "{text}");
        // Expiry keeps its own wording — no dispatch/eviction terminal note,
        // no hookStillActive metadata flag.
        assert!(!text.contains("will not run again"), "{text}");
        assert!(!text.contains("retired"), "{text}");
        assert!(!text.contains("hookStillActive"), "{text}");
        // Task deregistered after the terminal outcome.
        let deadline = std::time::Instant::now() + poll_deadline();
        while hook_job_alive(&svc, &hook.hook_id).await {
            assert!(std::time::Instant::now() < deadline, "task not removed");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn run_now_after_expiry_is_rejected_and_no_run_starts() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        // Deterministic expiry (monorepo#1358): the deadline is far out and
        // the injected clock skew moves "now" past it while the scheduler
        // sleeps — no wall-clock race. Once expired, runNow must reject
        // (not active) and no run may ever have started.
        let skew = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let svc = svc.with_hook_clock_skew(skew.clone());
        start_hook_jobs(&svc);
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "expired-runnow".to_string(),
            code: "return { dispatch: true, message: 'must never run' };".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(60_000)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        // Skewed past the deadline before its run: the run expires the hook
        // (owner woken) without running the script.
        skew.store(120_000, std::sync::atomic::Ordering::SeqCst);
        assert!(svc.wake_job(HOOK_JOB_KIND, &hook.hook_id.0).await.unwrap());
        let expired = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Expired).await;
        assert_eq!(expired.run_count, 0, "the dispatching script never ran");
        let err = svc.hook_run_now_op(&ws, &hook.hook_id).await.unwrap_err();
        assert!(err.to_string().contains("not active"), "{err}");
        let types = hook_event_types(&svc, &ws, &[HOOK_EXPIRED]).await;
        assert!(!types.contains(&HOOK_RUN_STARTED.to_string()), "{types:?}");
        assert!(!types.contains(&HOOK_DISPATCHED.to_string()), "{types:?}");
        assert!(types.contains(&HOOK_EXPIRED.to_string()), "{types:?}");
        let text = wait_for_wake(&svc, &owner, "expired after reaching its TTL").await;
        assert!(!text.contains("must never run"), "{text}");
    }

    #[tokio::test]
    async fn in_flight_run_at_expiry_completes_then_expires_on_continue() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        // Deterministic in-flight expiry (monorepo#1355): the deadline is far
        // out, the script gates on a note, and the test moves the expiry
        // clock past the deadline while the run is provably in flight —
        // no assertion races the wall clock. Order is enforced end-to-end:
        // the skew is stored before the note flips to "go", so the script's
        // continue always lands after the deadline "passed".
        let skew = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let mut svc = svc.with_hook_clock_skew(skew.clone());
        let park = intent_services::feature_api::CompletionClassifyPark::new("hook eval");
        svc.set_hook_eval_park_for_test(park.clone());
        start_hook_jobs(&svc);
        let mut gate = note(&ws, "exp-gate", "wait");
        svc.store().insert_note(&gate).await.unwrap();
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "slow-continue".to_string(),
            code: "for (;;) { \
                     const n = await ws.note.read('exp-gate'); \
                     if (n.content.includes('go')) { return { dispatch: false }; } \
                   }"
            .to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(60_000)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        // Running is persisted before the final expiry guard. Wait until
        // evaluation has passed that guard before moving the clock.
        park.wait_reached().await;
        skew.store(120_000, std::sync::atomic::Ordering::SeqCst);
        gate.content = "go".to_string();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&gate.workspace_id, &gate.id)
                    .await,
                &gate,
            )
            .await
            .unwrap();
        park.release();
        let expired = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Expired).await;
        assert_eq!(expired.run_count, 1, "the in-flight run completed");
        assert!(expired.last_run_at.is_some());
        assert!(expired.next_run_at.is_none(), "no reschedule after expiry");
        let types = hook_event_types(
            &svc,
            &ws,
            &[HOOK_RUN_STARTED, HOOK_RUN_COMPLETED, HOOK_EXPIRED],
        )
        .await;
        assert!(types.contains(&HOOK_RUN_STARTED.to_string()), "{types:?}");
        assert!(types.contains(&HOOK_RUN_COMPLETED.to_string()), "{types:?}");
        assert!(types.contains(&HOOK_EXPIRED.to_string()), "{types:?}");
        wait_for_wake(&svc, &owner, "expired after reaching its TTL").await;
    }

    #[tokio::test]
    async fn in_flight_dispatch_at_expiry_still_wins() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        // Same clock choreography as the continue variant above, but the
        // released run returns a dispatch — which wins over the passed TTL.
        let skew = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let mut svc = svc.with_hook_clock_skew(skew.clone());
        let park = intent_services::feature_api::CompletionClassifyPark::new("hook eval");
        svc.set_hook_eval_park_for_test(park.clone());
        start_hook_jobs(&svc);
        let mut gate = note(&ws, "disp-gate", "wait");
        svc.store().insert_note(&gate).await.unwrap();
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "slow-dispatch".to_string(),
            code: "for (;;) { \
                     const n = await ws.note.read('disp-gate'); \
                     if (n.content.includes('go')) { \
                       return { dispatch: true, message: 'made it in time' }; \
                     } \
                   }"
            .to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(60_000)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        svc.hook_run_now_op(&ws, &hook.hook_id)
            .await
            .expect("runNow");
        // Running is persisted before the final expiry guard. Wait until
        // evaluation has passed that guard before moving the clock.
        park.wait_reached().await;
        skew.store(120_000, std::sync::atomic::Ordering::SeqCst);
        gate.content = "go".to_string();
        svc.store()
            .update_note(
                &svc.store()
                    .lock_note_content(&gate.workspace_id, &gate.id)
                    .await,
                &gate,
            )
            .await
            .unwrap();
        park.release();
        let hook = wait_for_hook(&svc, &hook.hook_id, |h| h.state == HookState::Dispatched).await;
        assert_eq!(hook.run_count, 1);
        wait_for_wake(&svc, &owner, "made it in time").await;
        let types = hook_event_types(&svc, &ws, &[HOOK_DISPATCHED]).await;
        assert!(types.contains(&HOOK_DISPATCHED.to_string()), "{types:?}");
        assert!(!types.contains(&HOOK_EXPIRED.to_string()), "{types:?}");
    }

    #[tokio::test]
    async fn a_run_expires_a_hook_past_its_deadline_and_keeps_the_original_expiry() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let mk = |name: &str, expires_at: String| Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: name.to_string(),
            code: "return { dispatch: false };".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 4,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(expires_at),
            perpetual: false,
            dispatch_count: 0,
        };
        // Expired while no runner ran vs. still inside its TTL.
        let stale = mk("stale", next_run_at_iso(-60_000));
        let fresh = mk("fresh", next_run_at_iso(MAX_HOOK_TTL_MS));
        svc.store().insert_hook(&stale).await.unwrap();
        svc.store().insert_hook(&fresh).await.unwrap();

        let expired = wait_for_hook(&svc, &stale.hook_id, |h| h.state == HookState::Expired).await;
        wait_for_task_exit(&svc, &stale.hook_id).await;
        assert!(hook_job_alive(&svc, &fresh.hook_id).await);
        assert!(expired.next_run_at.is_none());
        let types = hook_event_types(&svc, &ws, &[HOOK_EXPIRED]).await;
        assert!(types.contains(&HOOK_EXPIRED.to_string()), "{types:?}");
        // The expiry wakes the owner too.
        let text = wait_for_wake(&svc, &owner, "expired after reaching its TTL").await;
        assert!(text.contains("4 runs completed"), "{text}");
        // The live hook keeps its ORIGINAL expiresAt (TTL never resets).
        let kept = svc.store().get_hook(&fresh.hook_id).await.unwrap();
        assert_eq!(kept.expires_at, fresh.expires_at);
    }

    #[test]
    fn time_to_expiry_handles_missing_past_and_future() {
        assert_eq!(time_to_expiry(None, 0), None);
        assert!(!is_expired(None, 0), "legacy rows never expire");
        assert_eq!(
            time_to_expiry(Some("not-a-timestamp"), 0),
            Some(Duration::ZERO)
        );
        assert_eq!(
            time_to_expiry(Some(&next_run_at_iso(-5_000)), 0),
            Some(Duration::ZERO)
        );
        assert!(is_expired(Some(&next_run_at_iso(-5_000)), 0));
        let future = next_run_at_iso(30_000);
        let remaining = time_to_expiry(Some(&future), 0).expect("future deadline");
        assert!(remaining > Duration::from_secs(25), "{remaining:?}");
        assert!(!is_expired(Some(&future), 0));
        // A skew past the deadline expires it; one short of it does not.
        assert!(is_expired(Some(&future), 60_000));
        assert!(!is_expired(Some(&future), 5_000));
        assert!(!is_expired(None, 60_000), "skew never expires legacy rows");
    }

    #[test]
    fn parse_state_keeps_clears_sets_and_caps() {
        let mut logs = None;
        assert!(matches!(
            parse_state(&json!({ "dispatch": false }), &mut logs),
            StateUpdate::Keep
        ));
        assert!(matches!(
            parse_state(&json!({ "state": null }), &mut logs),
            StateUpdate::Clear
        ));
        match parse_state(&json!({ "state": { "a": 1 } }), &mut logs) {
            StateUpdate::Set(s) => assert_eq!(s, "{\"a\":1}"),
            _ => panic!("expected Set"),
        }
        assert_eq!(logs, None);
        // Oversized: kept, with the warning appended to existing logs.
        let mut logs = Some("prior line".to_string());
        let big = json!({ "state": "y".repeat(HOOK_STATE_MAX_BYTES + 1) });
        assert!(matches!(parse_state(&big, &mut logs), StateUpdate::Keep));
        let logs = logs.unwrap();
        assert!(
            logs.starts_with("prior line\n[hook state dropped:"),
            "{logs}"
        );
        // Appending the warning never grows the capture past the log cap:
        // the combined text is tail-truncated (oldest output dropped first).
        let mut logs = Some("x".repeat(HOOK_LOG_MAX_BYTES));
        assert!(matches!(parse_state(&big, &mut logs), StateUpdate::Keep));
        let logs = logs.unwrap();
        assert!(logs.len() <= HOOK_LOG_MAX_BYTES, "len = {}", logs.len());
        assert!(logs.contains("[hook state dropped:"), "{logs}");
    }

    /// `hook.get` returns the full row — including `code` — even for a hook
    /// in a TERMINAL state, so a retired hook's script can be recovered for
    /// re-arming.
    #[tokio::test]
    async fn hook_get_returns_full_row_for_terminal_hooks() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "retired".to_string(),
            code: "return { dispatch: true, message: 'done' };".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Dispatched,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 1,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: None,
            perpetual: false,
            dispatch_count: 1,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        let row = svc.hook_get_op(&ws, &hook.hook_id).await.unwrap();
        assert_eq!(row["hookId"], json!(hook.hook_id.0));
        assert_eq!(row["code"], json!(hook.code));
        assert_eq!(row["state"], json!("dispatched"));
    }

    #[tokio::test]
    async fn hook_get_missing_id_is_not_found() {
        let (_tmp, _root, svc, ws, _owner) = setup().await;
        start_hook_jobs(&svc);
        let err = svc.hook_get_op(&ws, &HookId::new()).await.unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "{err:?}");
    }

    /// A hook belonging to another workspace reads as `NotFound` — hooks are
    /// never readable across workspaces — while its own workspace still
    /// resolves it.
    #[tokio::test]
    async fn hook_get_from_another_workspace_is_not_found() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        start_hook_jobs(&svc);
        let hook = Hook {
            hook_id: HookId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            name: "scoped".to_string(),
            code: "return { dispatch: false };".to_string(),
            delay_ms: 10_000,
            cron: None,
            run_at: None,
            state: HookState::Scheduled,
            created_at: now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some(next_run_at_iso(60_000)),
            perpetual: false,
            dispatch_count: 0,
        };
        svc.store().insert_hook(&hook).await.unwrap();
        let other = WorkspaceId::new();
        let err = svc.hook_get_op(&other, &hook.hook_id).await.unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "{err:?}");
        let row = svc.hook_get_op(&ws, &hook.hook_id).await.unwrap();
        assert_eq!(row["code"], json!(hook.code));
    }

    /// Regression: a hook whose `ws.host.exec` requests a timeout near or
    /// above the hook's eval budget (even when the child traps SIGTERM) must
    /// cap `timeoutMs` against the remaining budget, reap within the reserve,
    /// return `{ timedOut: true }`, and keep the hook scheduled instead of
    /// evicting it with `javascript execution timed out`.
    #[cfg(unix)]
    #[tokio::test]
    async fn slow_host_exec_with_large_timeout_returns_timed_out_and_keeps_hook_scheduled() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let svc =
            svc.with_hook_eval_timeout(intentd_test_support::test_timeout(Duration::from_secs(4)));
        start_hook_jobs(&svc);
        let code = r#"
            if (!(hookState && hookState.armed)) {
                return { dispatch: false, state: { armed: true } };
            }
            const run = await ws.host.exec({
                command: "sh",
                args: ["-c", "trap '' TERM; sleep 60"],
                timeoutMs: 50_000,
            });
            if (run.timedOut) {
                return { dispatch: false, state: { armed: true, timedOut: true } };
            }
            return { dispatch: true, message: "unexpected" };
        "#;
        let scheduled = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "slow-host-exec-bounded",
                    "delayMs": 600_000,
                    "code": code,
                }),
            )
            .await
            .expect("schedule armed hook");
        let hook_id = HookId::from(scheduled["hook"]["hookId"].as_str().unwrap());
        svc.hook_run_now_op(&ws, &hook_id).await.expect("runNow");
        let after = wait_for_hook(&svc, &hook_id, |h| {
            h.state == HookState::Evicted || (h.state == HookState::Scheduled && h.run_count >= 2)
        })
        .await;
        assert_eq!(
            after.state,
            HookState::Scheduled,
            "hook must stay scheduled instead of being evicted: last_error={:?}",
            after.last_error
        );
        let state: Value = serde_json::from_str(after.last_state.as_deref().unwrap()).unwrap();
        assert_eq!(state, json!({ "armed": true, "timedOut": true }));
        assert!(
            after
                .last_error
                .as_deref()
                .is_some_and(|e| e.contains("timed out")),
            "active hook should record the exec timeout warning: {:?}",
            after.last_error
        );
    }

    /// Omitting `timeoutMs` on a slow `ws.host.exec` inside a bounded hook
    /// must also inherit the remaining-budget ceiling rather than waiting
    /// unbounded until the eval timer evicts the hook.
    #[cfg(unix)]
    #[tokio::test]
    async fn slow_host_exec_without_timeout_returns_timed_out_and_keeps_hook_scheduled() {
        let (_tmp, _root, svc, ws, owner) = setup().await;
        let svc =
            svc.with_hook_eval_timeout(intentd_test_support::test_timeout(Duration::from_secs(4)));
        start_hook_jobs(&svc);
        let code = r#"
            if (!(hookState && hookState.armed)) {
                return { dispatch: false, state: { armed: true } };
            }
            const run = await ws.host.exec({
                command: "sleep",
                args: ["60"],
            });
            if (run.timedOut) {
                return { dispatch: false, state: { armed: true, timedOut: true } };
            }
            return { dispatch: true, message: "unexpected" };
        "#;
        let scheduled = svc
            .hook_schedule_op(
                &ws,
                &owner,
                &json!({
                    "name": "unbounded-host-exec-bounded",
                    "delayMs": 600_000,
                    "code": code,
                }),
            )
            .await
            .expect("schedule armed hook");
        let hook_id = HookId::from(scheduled["hook"]["hookId"].as_str().unwrap());
        svc.hook_run_now_op(&ws, &hook_id).await.expect("runNow");
        let after = wait_for_hook(&svc, &hook_id, |h| {
            h.state == HookState::Evicted || (h.state == HookState::Scheduled && h.run_count >= 2)
        })
        .await;
        assert_eq!(
            after.state,
            HookState::Scheduled,
            "hook must stay scheduled instead of being evicted: last_error={:?}",
            after.last_error
        );
        let state: Value = serde_json::from_str(after.last_state.as_deref().unwrap()).unwrap();
        assert_eq!(state, json!({ "armed": true, "timedOut": true }));
    }
}
