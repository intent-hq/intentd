//! Per-RPC dispatch profiling (expensive-RPC guardrail).
//!
//! [`RpcProfileLayer`] watches the `rpc_dispatch` span the JSON-RPC router
//! wraps around every dispatch (see
//! [`intent_transport::router::RPC_DISPATCH_SPAN_TARGET`]) and counts SQL
//! statements via `intent-store`'s zero-allocation `sqlite3_trace_v2`
//! (`SQLITE_TRACE_STMT`) hook: [`RpcProfileLayer::on_enter`] / `on_exit` bind
//! the dispatch's atomic counter in thread-local storage (following sqlx's
//! worker-thread span forwarding), without enabling always-on `sqlx::query`
//! tracing in production. Trigger sub-programs (`-- ...`), transaction framing
//! (`BEGIN`/`COMMIT`/`ROLLBACK`/`SAVEPOINT`/`RELEASE`), and pool
//! connection-setup PRAGMAs are excluded; handler-issued PRAGMAs such as
//! `PRAGMA defer_foreign_keys = ON` still count. When the span closes, the
//! layer emits:
//!
//! - one WARN when the statement count exceeds the statement threshold
//!   (default [`DEFAULT_STATEMENT_WARN_THRESHOLD`]; N+1 / hydrate-then-discard
//!   regressions), and
//! - one WARN when the wall-clock duration exceeds the duration threshold
//!   for the method's tier, and
//! - one WARN when the intended serialized response exceeds the fixed
//!   [`RESPONSE_SIZE_WARN_THRESHOLD_BYTES`] soft limit.
//!
//! Every WARN includes additive response-encoding fields recorded on the same
//! dispatch span: `response_bytes`, `encode_elapsed_ms`,
//! `oversized_replacement`, and `encode_failed`. Notifications record zero
//! bytes/time and false states. A hard-cap replacement records the rejected
//! envelope's size, not the replacement frame's size. When the handler
//! recorded a request variant on the span
//! ([`RPC_REQUEST_SHAPE_FIELD`] — `agent.list` records `default` /
//! `includeRetired` / `retiredOnly` / `scope=<bin>`, intent-hq/intent#5531)
//! every WARN additionally carries it as `request_shape`; the field is
//! omitted for dispatches that recorded none.
//!
//! Every WARN also names the caller when the transport bound one
//! ([`intent_transport::context::RpcOrigin`], intent-hq/intent#11812):
//! `transport` (`uds` / `wss` / `forwarded`), the daemon's `conn_id`, and the
//! `client_id` from `client.hello`. Ids only, never a credential. The fields
//! live on the `rpc_dispatch` span, so events inside it inherit them too.
//!
//! Duration budgets are tiered: methods that fan out to a network-bound
//! upstream ([`is_network_tier_method`] — `github.*`, `linear.*`, `sentry.*`,
//! `pr.refresh`, `pr.state`, `workspace.create`) get a higher default budget
//! ([`DEFAULT_NETWORK_DURATION_WARN_MS`]) so normal upstream latency doesn't
//! drown out the local-regression signal; every other method keeps the
//! default budget ([`DEFAULT_DURATION_WARN_MS`]; catches fs walks / git scans
//! that never touch `SQLite`). The statement-count budget is tiered the same
//! way: legitimately compound multi-entity ops
//! ([`is_compound_statement_method`] — `workspace.create`,
//! `workspace.delete`, `workspace.import.commit`, `workspace.unarchive`,
//! `workspace.restore`) get a higher default budget
//! ([`DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD`]) so their by-design
//! statement count doesn't drown out the N+1 signal, a compound op whose
//! legitimate ceiling exceeds even that tier carries its own budget
//! ([`PER_METHOD_STATEMENT_BUDGETS`] — `agent.sendMessage`,
//! `agent.sendToTask`, `agent.sendQueuedMessageNow`,
//! `agent.resolveProposal`, `agent.dismissQuestions`,
//! `agent.queueMessage`), and every other method keeps the default
//! budget ([`DEFAULT_STATEMENT_WARN_THRESHOLD`]).
//!
//! All tier thresholds are overridable via [`STATEMENT_THRESHOLD_ENV`],
//! [`COMPOUND_STATEMENT_THRESHOLD_ENV`], [`DURATION_THRESHOLD_ENV`], and
//! [`NETWORK_DURATION_THRESHOLD_ENV`] (read once at layer construction);
//! the per-method budgets are compile-time constants. Logging only — no
//! wire-contract impact; overhead is one span per dispatch plus a counter
//! increment per statement.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Level, Metadata, Subscriber};
use tracing_subscriber::layer::{Context, Filter, Layer};
use tracing_subscriber::registry::LookupSpan;

use intent_transport::router::{
    RPC_DISPATCH_SPAN_NAME, RPC_DISPATCH_SPAN_TARGET, RPC_REQUEST_SHAPE_FIELD,
};

/// Default statement-count threshold: a dispatch executing more than this
/// many SQL statements draws a WARN.
pub const DEFAULT_STATEMENT_WARN_THRESHOLD: u64 = 25;
/// Default statement-count threshold for compound-op-tier methods (see
/// [`is_compound_statement_method`]): a dispatch executing more than this
/// many SQL statements draws a WARN. Higher than
/// [`DEFAULT_STATEMENT_WARN_THRESHOLD`] so a legitimately compound
/// multi-entity op doesn't trip the guardrail. Sized off observed dispatch
/// counts — `workspace.create` deterministically runs ~40 statements — while
/// staying an order of magnitude below the hundreds a real N+1 regression
/// produces. Incremental `workspace.delete` cleanup intentionally adds
/// statements per session and history batch (intent-hq/intent#5337), so large
/// deletes can exceed this budget just like large imports; their responsiveness
/// is guarded by writer-interleaving tests, not a constant total query count.
pub const DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD: u64 = 100;
/// Default duration threshold in milliseconds for non-network-tier methods: a
/// dispatch running longer than this draws a WARN.
pub const DEFAULT_DURATION_WARN_MS: u64 = 1000;
/// Default duration threshold in milliseconds for network-tier methods (see
/// [`is_network_tier_method`]): a dispatch running longer than this draws a
/// WARN. Higher than [`DEFAULT_DURATION_WARN_MS`] so normal upstream latency
/// doesn't trip the guardrail.
pub const DEFAULT_NETWORK_DURATION_WARN_MS: u64 = 10_000;
/// Fixed soft response-size threshold: the read payload budget
/// ([`intent_transport::catalog::READ_PAYLOAD_BUDGET_BYTES`], 500 KiB) that
/// the payload sweep in `crates/intent-app/tests/payload_budget/` enforces on
/// the large fixture. Far below the transport's 40 MiB hard cap, so a read
/// that outgrows its budget in the field is visible long before it
/// approaches frame rejection.
pub const RESPONSE_SIZE_WARN_THRESHOLD_BYTES: u64 =
    intent_transport::catalog::READ_PAYLOAD_BUDGET_BYTES as u64;
/// Env override for the statement-count threshold (u64).
pub const STATEMENT_THRESHOLD_ENV: &str = "INTENTD_RPC_STATEMENT_WARN_THRESHOLD";
/// Env override for the compound-op-tier statement-count threshold (u64).
pub const COMPOUND_STATEMENT_THRESHOLD_ENV: &str = "INTENTD_RPC_COMPOUND_STATEMENT_WARN_THRESHOLD";
/// Env override for the non-network-tier duration threshold in milliseconds
/// (u64).
pub const DURATION_THRESHOLD_ENV: &str = "INTENTD_RPC_DURATION_WARN_MS";
/// Env override for the network-tier duration threshold in milliseconds
/// (u64).
pub const NETWORK_DURATION_THRESHOLD_ENV: &str = "INTENTD_RPC_NETWORK_DURATION_WARN_MS";

/// Method name prefixes that identify a network-bound RPC (see
/// [`is_network_tier_method`]).
const NETWORK_TIER_PREFIXES: &[&str] = &["github.", "linear.", "sentry."];
/// Exact method names (outside the prefix list) that identify a network-bound
/// RPC (see [`is_network_tier_method`]). `workspace.create` belongs here
/// because its dominant cost is git provisioning — clone/fetch from the
/// remote plus worktree checkout — so its normal duration tracks upstream
/// and disk latency, not local SQL work (intent-hq/monorepo#2994).
const NETWORK_TIER_METHODS: &[&str] = &["pr.refresh", "pr.state", "workspace.create"];

/// Whether `method` fans out to a network-bound upstream and should use the
/// network-tier duration budget ([`DEFAULT_NETWORK_DURATION_WARN_MS`] /
/// [`NETWORK_DURATION_THRESHOLD_ENV`]) instead of the default one.
fn is_network_tier_method(method: &str) -> bool {
    NETWORK_TIER_PREFIXES
        .iter()
        .any(|prefix| method.starts_with(prefix))
        || NETWORK_TIER_METHODS.contains(&method)
}

/// Exact method names of legitimately compound multi-entity ops (see
/// [`is_compound_statement_method`]). `workspace.delete` belongs here
/// because deletion fans out over the workspace's contents — per-session
/// teardown, completion-watch and subscription sweeps, then incremental store
/// cleanup — so its statement count scales with sessions and cleanup batches
/// (intent-hq/intent#5337). `workspace.import.commit` likewise inserts one
/// row per transferred row inside the dispatch, so its count scales with the
/// imported workspace's contents. Import counts are unbounded (322 observed
/// on a large import), so a big import or delete can still overrun the compound budget
/// — that residual WARN on a rare, deliberate op is accepted rather than
/// raising the shared threshold high enough to blunt the N+1 signal for the
/// bounded members. `workspace.unarchive` is a compound lifecycle op —
/// workspace row update, agent/watcher re-arming, watch re-registration for
/// the worktree, event emission — that runs ~40 statements
/// (intent-hq/monorepo#3496); `workspace.restore` is its wire alias
/// (`WorkspaceApi::restore_workspace` delegates to `unarchive_workspace`),
/// so it shares the exact same statement shape and tier. `workspace.archive`
/// stays on the default tier deliberately: its compound work (interrupt
/// sweep, hook/PR-monitor cancels, last-activity derive, event emit) runs on
/// a detached spawned tail (intent-hq/monorepo#1577) outside the dispatch
/// span, so only the workspace row read + update are counted — well under
/// the default budget.
const COMPOUND_STATEMENT_METHODS: &[&str] = &[
    "workspace.create",
    "workspace.delete",
    "workspace.import.commit",
    "workspace.unarchive",
    "workspace.restore",
];

/// Whether `method` is a legitimately compound multi-entity op — it
/// executes many statements by design (e.g. `workspace.create` persists the
/// workspace, spec note, initial agent, and bookkeeping rows in one
/// dispatch; `workspace.delete` tears all of that down) — and should use the
/// compound-op statement budget
/// ([`DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD`] /
/// [`COMPOUND_STATEMENT_THRESHOLD_ENV`]) instead of the default one.
fn is_compound_statement_method(method: &str) -> bool {
    COMPOUND_STATEMENT_METHODS.contains(&method)
}

/// Per-method statement budgets for compound ops whose legitimate ceiling
/// exceeds even the compound-op tier. `agent.sendMessage` is a compound
/// queue operation (queue insert, queue reordering / single-pending-sender
/// enforcement, watch arming, event emission, attention bookkeeping) whose
/// statement count scales with message/queue content — 26–150 observed under
/// normal coordinator fan-out (intent-hq/monorepo#3492) — so it gets its own
/// budget sized above that ceiling with headroom, rather than raising the
/// shared compound threshold high enough to blunt the N+1 signal for the
/// bounded members. `agent.sendToTask` resolves the task's assignee and then
/// routes through the same delivery path (`agent_send_to_task_op` mirrors
/// `agent.sendMessage`'s `manager.send_message` / `interrupt_send_message`
/// routing, DELIV-1), so it carries the same content-scaled shape plus a
/// task lookup and gets the same budget. `agent.sendQueuedMessageNow`
/// drains one queued entry through that same delivery path (queue shrink,
/// user-row persist, turn start / interrupt) and `agent.resolveProposal`
/// persists the resolution and then delivers the proposal-resolved notice
/// through the shared wake/delivery machinery — 27–28 statements observed
/// on both, deterministically over the flat budget
/// (intent-hq/monorepo#5376) — so both ride the same tier.
/// `agent.dismissQuestions` has the same persist-then-deliver shape: it
/// persists the dismissal marker, emits the self-contained `agent:updated`
/// event, recomputes the display status, declines the message's secret
/// requests, delivers the questions-dismissed notice (first dismissal only)
/// and kicks the queue drain — 29–33 statements observed
/// (intent-hq/intent#8325). `agent.queueMessage` enqueues and then kicks
/// the same drain, which can start a turn through the delivery path
/// `agent.sendQueuedMessageNow` uses — 40 observed (intent-hq/intent#8325).
/// Both ride the same tier.
const PER_METHOD_STATEMENT_BUDGETS: &[(&str, u64)] = &[
    ("agent.sendMessage", 250),
    ("agent.sendToTask", 250),
    ("agent.sendQueuedMessageNow", 250),
    ("agent.resolveProposal", 250),
    ("agent.dismissQuestions", 250),
    ("agent.queueMessage", 250),
];

/// The per-method statement budget for `method`, if it has one (see
/// [`PER_METHOD_STATEMENT_BUDGETS`]). Takes precedence over the tier
/// budgets.
fn per_method_statement_budget(method: &str) -> Option<u64> {
    PER_METHOD_STATEMENT_BUDGETS
        .iter()
        .find(|(m, _)| *m == method)
        .map(|&(_, budget)| budget)
}

/// Target the layer's own WARN events are emitted under.
const WARN_TARGET: &str = "intentd::rpc_profile";

/// Per-layer filter for [`RpcProfileLayer`]:
/// - rejects all events at callsite registration (`Interest::never()`), so
///   `sqlx::query` DEBUG/TRACE events stay disabled in production unless
///   requested by an output layer's `RUST_LOG`;
/// - always enables the router's `rpc_dispatch` span (`INFO`);
/// - enables child spans created inside an active `rpc_dispatch` span so
///   `Filtered::on_enter`/`on_exit` still forward to [`RpcProfileLayer`] when
///   `sqlx-sqlite` carries a child span onto its worker thread.
#[derive(Debug, Clone, Copy, Default)]
pub struct RpcProfileFilter;

impl RpcProfileFilter {
    fn is_rpc_dispatch_span(meta: &Metadata<'_>) -> bool {
        meta.is_span()
            && meta.target() == RPC_DISPATCH_SPAN_TARGET
            && meta.name() == RPC_DISPATCH_SPAN_NAME
            && *meta.level() <= Level::INFO
    }
}

impl<S> Filter<S> for RpcProfileFilter
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn callsite_enabled(&self, meta: &'static Metadata<'static>) -> Interest {
        // Reject events AND `tracing::enabled!` hints (`Kind::HINT`, where both
        // `is_event()` and `is_span()` are false) so `sqlx::query` DEBUG/TRACE
        // checks stay disabled unless requested by an output layer's `RUST_LOG`.
        if !meta.is_span() {
            return Interest::never();
        }
        if Self::is_rpc_dispatch_span(meta) {
            return Interest::always();
        }
        Interest::sometimes()
    }

    fn enabled(&self, meta: &Metadata<'_>, cx: &Context<'_, S>) -> bool {
        if !meta.is_span() {
            return false;
        }
        if Self::is_rpc_dispatch_span(meta) {
            return true;
        }
        cx.lookup_current().is_some_and(|span| {
            span.scope()
                .any(|ancestor| ancestor.extensions().get::<DispatchProfile>().is_some())
        })
    }
}

/// Per-layer filter for [`RpcProfileLayer`]. See [`RpcProfileFilter`].
pub fn profile_filter() -> RpcProfileFilter {
    RpcProfileFilter
}

/// Tracing layer that counts SQL statements and times each RPC dispatch,
/// warning when either exceeds its budget. See the module docs.
#[expect(clippy::struct_field_names)] // each field is a distinct named threshold; the suffix is the meaning
pub struct RpcProfileLayer {
    statement_threshold: u64,
    compound_statement_threshold: u64,
    duration_threshold: Duration,
    network_duration_threshold: Duration,
}

impl RpcProfileLayer {
    pub fn new(
        statement_threshold: u64,
        compound_statement_threshold: u64,
        duration_threshold: Duration,
        network_duration_threshold: Duration,
    ) -> Self {
        Self {
            statement_threshold,
            compound_statement_threshold,
            duration_threshold,
            network_duration_threshold,
        }
    }

    /// Build with defaults, honoring the [`STATEMENT_THRESHOLD_ENV`] /
    /// [`COMPOUND_STATEMENT_THRESHOLD_ENV`] / [`DURATION_THRESHOLD_ENV`] /
    /// [`NETWORK_DURATION_THRESHOLD_ENV`] overrides (unparseable values fall
    /// back to the defaults).
    pub fn from_env() -> Self {
        Self::from_env_with(|var| std::env::var(var).ok())
    }

    /// [`from_env`](Self::from_env) with an injectable variable lookup so
    /// tests never mutate process-global env (which races under parallel
    /// `cargo test`).
    fn from_env_with(get: impl Fn(&str) -> Option<String>) -> Self {
        let parse = |var: &str, default: u64| {
            get(var)
                .and_then(|s| s.trim().parse().ok())
                .unwrap_or(default)
        };
        Self::new(
            parse(STATEMENT_THRESHOLD_ENV, DEFAULT_STATEMENT_WARN_THRESHOLD),
            parse(
                COMPOUND_STATEMENT_THRESHOLD_ENV,
                DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD,
            ),
            Duration::from_millis(parse(DURATION_THRESHOLD_ENV, DEFAULT_DURATION_WARN_MS)),
            Duration::from_millis(parse(
                NETWORK_DURATION_THRESHOLD_ENV,
                DEFAULT_NETWORK_DURATION_WARN_MS,
            )),
        )
    }

    /// The statement budget that applies to `method`: its own budget when
    /// [`per_method_statement_budget`] has one, the compound-op tier when
    /// [`is_compound_statement_method`] matches, the default tier otherwise.
    fn statement_threshold_for(&self, method: &str) -> u64 {
        if let Some(budget) = per_method_statement_budget(method) {
            budget
        } else if is_compound_statement_method(method) {
            self.compound_statement_threshold
        } else {
            self.statement_threshold
        }
    }

    /// The duration budget that applies to `method`: the network tier for
    /// [`is_network_tier_method`] matches, the default tier otherwise.
    fn duration_threshold_for(&self, method: &str) -> Duration {
        if is_network_tier_method(method) {
            self.network_duration_threshold
        } else {
            self.duration_threshold
        }
    }
}

/// Span-extension state for one in-flight dispatch.
struct DispatchProfile {
    method: String,
    /// The request variant the handler recorded on the span
    /// ([`RPC_REQUEST_SHAPE_FIELD`]; `agent.list` only today) — carried on
    /// every WARN as `request_shape` so an oversize / slow dispatch is
    /// attributable to a read shape (intent-hq/intent#5531). `None` when
    /// the handler recorded nothing; the field is then omitted.
    request_shape: Option<String>,
    /// Who sent the call: `uds` / `wss` / `forwarded`, the daemon's
    /// connection id and the `client.hello` client id, as the transport
    /// recorded them on the span. Each is omitted from the WARNs when unknown.
    transport: Option<String>,
    conn_id: Option<u64>,
    client_id: Option<String>,
    /// Shared atomic counter held by the span and cloned into `intent-store`'s
    /// TLS stack on `on_enter` so even forgotten span guards remain memory-safe.
    statements: Arc<AtomicU64>,
    started: Instant,
    response_bytes: u64,
    encode_elapsed_ms: u64,
    oversized_replacement: bool,
    encode_failed: bool,
}

/// Extracts the `method` field recorded on the dispatch span.
struct MethodVisitor<'a>(&'a mut String);

impl Visit for MethodVisitor<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "method" {
            self.0.push_str(value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "method" && self.0.is_empty() {
            use std::fmt::Write;
            let _ = write!(self.0, "{value:?}");
        }
    }
}

struct ResponseFieldsVisitor<'a>(&'a mut DispatchProfile);

impl Visit for ResponseFieldsVisitor<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            RPC_REQUEST_SHAPE_FIELD => self.0.request_shape = Some(value.to_string()),
            "transport" => self.0.transport = Some(value.to_string()),
            "client_id" => self.0.client_id = Some(value.to_string()),
            _ => {}
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "conn_id" => self.0.conn_id = Some(value),
            "response_bytes" => self.0.response_bytes = value,
            "encode_elapsed_ms" => self.0.encode_elapsed_ms = value,
            _ => {}
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        match field.name() {
            "oversized_replacement" => self.0.oversized_replacement = value,
            "encode_failed" => self.0.encode_failed = value,
            _ => {}
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn std::fmt::Debug) {}
}

impl<S> Layer<S> for RpcProfileLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let meta = attrs.metadata();
        if meta.target() != RPC_DISPATCH_SPAN_TARGET || meta.name() != RPC_DISPATCH_SPAN_NAME {
            return;
        }
        let mut method = String::new();
        attrs.record(&mut MethodVisitor(&mut method));
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(DispatchProfile {
                method,
                request_shape: None,
                transport: None,
                conn_id: None,
                client_id: None,
                statements: Arc::new(AtomicU64::new(0)),
                started: Instant::now(),
                response_bytes: 0,
                encode_elapsed_ms: 0,
                oversized_replacement: false,
                encode_failed: false,
            });
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        let mut extensions = span.extensions_mut();
        let Some(profile) = extensions.get_mut::<DispatchProfile>() else {
            return;
        };
        values.record(&mut ResponseFieldsVisitor(profile));
    }

    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            for ancestor in span.scope() {
                if let Some(profile) = ancestor.extensions().get::<DispatchProfile>() {
                    intent_store::enter_rpc_sql_counter(Arc::clone(&profile.statements));
                    return;
                }
            }
        }
    }

    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            for ancestor in span.scope() {
                if let Some(profile) = ancestor.extensions().get::<DispatchProfile>() {
                    intent_store::exit_rpc_sql_counter(&profile.statements);
                    return;
                }
            }
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else { return };
        let Some(profile) = span.extensions_mut().remove::<DispatchProfile>() else {
            return;
        };
        let statements = profile.statements.load(Ordering::Acquire);
        let elapsed = profile.started.elapsed();
        let elapsed_ms =
            u64::try_from(elapsed.as_millis().min(u128::from(u64::MAX))).unwrap_or(u64::MAX);
        let statement_threshold = self.statement_threshold_for(&profile.method);
        let request_shape = profile.request_shape.as_deref();
        let transport = profile.transport.as_deref();
        let conn_id = profile.conn_id;
        let client_id = profile.client_id.as_deref();
        if statements > statement_threshold {
            tracing::warn!(
                target: WARN_TARGET,
                method = %profile.method,
                request_shape,
                transport,
                conn_id,
                client_id,
                statements,
                threshold = statement_threshold,
                elapsed_ms,
                response_bytes = profile.response_bytes,
                encode_elapsed_ms = profile.encode_elapsed_ms,
                oversized_replacement = profile.oversized_replacement,
                encode_failed = profile.encode_failed,
                "rpc dispatch exceeded SQL statement budget"
            );
        }
        let duration_threshold = self.duration_threshold_for(&profile.method);
        if elapsed > duration_threshold {
            tracing::warn!(
                target: WARN_TARGET,
                method = %profile.method,
                request_shape,
                transport,
                conn_id,
                client_id,
                statements,
                threshold_ms = u64::try_from(duration_threshold.as_millis().min(u128::from(u64::MAX))).unwrap_or(u64::MAX),
                elapsed_ms,
                response_bytes = profile.response_bytes,
                encode_elapsed_ms = profile.encode_elapsed_ms,
                oversized_replacement = profile.oversized_replacement,
                encode_failed = profile.encode_failed,
                "rpc dispatch exceeded duration budget"
            );
        }
        if profile.response_bytes > RESPONSE_SIZE_WARN_THRESHOLD_BYTES {
            tracing::warn!(
                target: WARN_TARGET,
                method = %profile.method,
                request_shape,
                transport,
                conn_id,
                client_id,
                statements,
                threshold_bytes = RESPONSE_SIZE_WARN_THRESHOLD_BYTES,
                elapsed_ms,
                response_bytes = profile.response_bytes,
                encode_elapsed_ms = profile.encode_elapsed_ms,
                oversized_replacement = profile.oversized_replacement,
                encode_failed = profile.encode_failed,
                "rpc response exceeded soft size budget"
            );
        }
        if profile.encode_failed {
            tracing::warn!(
                target: WARN_TARGET,
                method = %profile.method,
                request_shape,
                transport,
                conn_id,
                client_id,
                statements,
                elapsed_ms,
                response_bytes = profile.response_bytes,
                encode_elapsed_ms = profile.encode_elapsed_ms,
                oversized_replacement = profile.oversized_replacement,
                encode_failed = true,
                "rpc response envelope serialization failed"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write as _;
    use std::sync::{Arc, Mutex};
    use tracing::Event;
    use tracing_subscriber::layer::SubscriberExt;

    /// Test layer capturing every event as `(target, rendered fields)`.
    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<(String, String)>>>);

    struct FieldsVisitor(String);

    impl Visit for FieldsVisitor {
        fn record_str(&mut self, field: &Field, value: &str) {
            let _ = write!(self.0, "{}={} ", field.name(), value);
        }
        fn record_u64(&mut self, field: &Field, value: u64) {
            let _ = write!(self.0, "{}={} ", field.name(), value);
        }
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            let _ = write!(self.0, "{}={:?} ", field.name(), value);
        }
    }

    impl<S: Subscriber> Layer<S> for Capture {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            let mut visitor = FieldsVisitor(String::new());
            event.record(&mut visitor);
            self.0
                .lock()
                .unwrap()
                .push((event.metadata().target().to_string(), visitor.0));
        }
    }

    fn warns(capture: &Capture) -> Vec<String> {
        capture
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|(target, _)| target == WARN_TARGET)
            .map(|(_, fields)| fields.clone())
            .collect()
    }

    /// Run `f` inside a dispatch-shaped span under a subscriber composed of
    /// the given profile layer (filtered with [`profile_filter`]) plus a
    /// capture layer; returns captured warns.
    fn run_dispatch(layer: RpcProfileLayer, method: &str, f: impl FnOnce()) -> Vec<String> {
        let capture = Capture::default();
        let subscriber = tracing_subscriber::registry()
            .with(layer.with_filter(profile_filter()))
            .with(capture.clone());
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(
                target: RPC_DISPATCH_SPAN_TARGET,
                "rpc_dispatch",
                method,
                request_shape = tracing::field::Empty,
                response_bytes = tracing::field::Empty,
                encode_elapsed_ms = tracing::field::Empty,
                oversized_replacement = tracing::field::Empty,
                encode_failed = tracing::field::Empty,
            );
            span.in_scope(f);
            drop(span);
        });
        warns(&capture)
    }

    fn sqlx_event() {
        intent_store::record_rpc_sql_statement(b"SELECT 1");
    }

    /// The connection-establishment PRAGMAs `sqlite3_trace_v2` observes for a
    /// read pool connect.
    fn sqlx_connect_pragma_event() {
        for stmt in [
            b"PRAGMA journal_mode = WAL".as_slice(),
            b"PRAGMA foreign_keys = ON",
            b"PRAGMA synchronous = NORMAL",
            b"PRAGMA cache_size = -4000",
            b"PRAGMA temp_store = MEMORY",
        ] {
            intent_store::record_rpc_sql_statement(stmt);
        }
    }

    /// A connect batch led by `auto_vacuum` (write pool file creation).
    fn sqlx_write_pool_connect_pragma_event() {
        for stmt in [
            b"PRAGMA auto_vacuum = INCREMENTAL".as_slice(),
            b"PRAGMA journal_mode = WAL",
            b"PRAGMA foreign_keys = ON",
            b"PRAGMA synchronous = NORMAL",
            b"PRAGMA cache_size = -16000",
            b"PRAGMA temp_store = MEMORY",
        ] {
            intent_store::record_rpc_sql_statement(stmt);
        }
    }

    /// A handler-issued single PRAGMA (`note_repo::adopt_stray_spec_note`
    /// runs `PRAGMA defer_foreign_keys = ON`), which must still count.
    fn sqlx_handler_pragma_event() {
        intent_store::record_rpc_sql_statement(b"PRAGMA defer_foreign_keys = ON");
    }

    #[test]
    fn over_threshold_emits_exactly_one_statement_warn() {
        let layer =
            RpcProfileLayer::new(2, 2, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "workspace.list", || {
            sqlx_event();
            sqlx_event();
            sqlx_event();
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("method=workspace.list"), "{warns:?}");
        assert!(warns[0].contains("statements=3"), "{warns:?}");
    }

    /// Regression test for intent-hq/intent#5000: a lazy pool connect inside
    /// a dispatch (every idle connection held by concurrent work) runs the
    /// connection-setup PRAGMA batch in the acquiring dispatch's span, and
    /// the layer used to charge it as a handler statement — the
    /// load-dependent 11th statement on `workspace.get`. Pool setup is not
    /// handler work, so it must not count against the budget.
    #[test]
    fn pool_connect_pragma_batch_is_not_charged_to_the_dispatch() {
        let layer =
            RpcProfileLayer::new(3, 3, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "workspace.get", || {
            sqlx_event();
            sqlx_event();
            sqlx_connect_pragma_event();
            sqlx_event();
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    /// Control for the exclusion above: only the PRAGMA batch is skipped;
    /// the handler's own statements still count.
    #[test]
    fn pool_connect_pragma_batch_does_not_hide_a_real_overrun() {
        let layer =
            RpcProfileLayer::new(3, 3, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "workspace.get", || {
            sqlx_connect_pragma_event();
            sqlx_event();
            sqlx_event();
            sqlx_event();
            sqlx_event();
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("statements=4"), "{warns:?}");
    }

    /// A connect batch whose summary starts with another PRAGMA is excluded
    /// too (`auto_vacuum` here, but the batch still carries the marker).
    #[test]
    fn write_pool_connect_pragma_batch_is_not_charged_to_the_dispatch() {
        let layer =
            RpcProfileLayer::new(3, 3, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "note.create", || {
            sqlx_write_pool_connect_pragma_event();
            sqlx_event();
            sqlx_event();
            sqlx_event();
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    /// Only the connect batch is excluded: a PRAGMA a handler issues itself
    /// is real work and still counts.
    #[test]
    fn handler_pragma_is_still_charged_to_the_dispatch() {
        let layer =
            RpcProfileLayer::new(3, 3, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "note.create", || {
            sqlx_event();
            sqlx_event();
            sqlx_event();
            sqlx_handler_pragma_event();
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("statements=4"), "{warns:?}");
    }

    #[test]
    fn late_response_fields_are_added_to_the_same_dispatch_warn() {
        let layer =
            RpcProfileLayer::new(0, 0, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "workspace.list", || {
            sqlx_event();
            let span = tracing::Span::current();
            span.record("response_bytes", 321_u64);
            span.record("encode_elapsed_ms", 7_u64);
            span.record("oversized_replacement", true);
            span.record("encode_failed", false);
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("response_bytes=321"), "{warns:?}");
        assert!(warns[0].contains("encode_elapsed_ms=7"), "{warns:?}");
        assert!(warns[0].contains("oversized_replacement=true"), "{warns:?}");
        assert!(warns[0].contains("encode_failed=false"), "{warns:?}");
    }

    #[test]
    fn response_size_soft_limit_warns_without_timing_sleeps() {
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let warns = run_dispatch(layer, "note.list", || {
            let span = tracing::Span::current();
            span.record("response_bytes", RESPONSE_SIZE_WARN_THRESHOLD_BYTES + 1);
            span.record("encode_elapsed_ms", 3_u64);
            span.record("oversized_replacement", false);
            span.record("encode_failed", false);
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(
            warns[0].contains("rpc response exceeded soft size budget"),
            "{warns:?}"
        );
        assert!(
            warns[0].contains(&format!(
                "threshold_bytes={RESPONSE_SIZE_WARN_THRESHOLD_BYTES}"
            )),
            "{warns:?}"
        );
    }

    /// The soft limit is the 500 KiB read payload budget the payload sweep
    /// enforces: a reply of exactly the budget stays quiet, one byte more
    /// warns (a 600 KB reply, under the old 1 MiB limit, now warns).
    #[test]
    fn response_size_soft_limit_is_the_read_payload_budget() {
        assert_eq!(RESPONSE_SIZE_WARN_THRESHOLD_BYTES, 500 * 1024);
        for (bytes, expected) in [
            (RESPONSE_SIZE_WARN_THRESHOLD_BYTES, 0),
            (RESPONSE_SIZE_WARN_THRESHOLD_BYTES + 1, 1),
            (600_000, 1),
        ] {
            let layer = RpcProfileLayer::new(
                u64::MAX,
                u64::MAX,
                Duration::from_secs(3600),
                Duration::from_secs(3600),
            );
            let warns = run_dispatch(layer, "agent.list", || {
                let span = tracing::Span::current();
                span.record("response_bytes", bytes);
                span.record("encode_elapsed_ms", 1_u64);
                span.record("oversized_replacement", false);
                span.record("encode_failed", false);
            });
            assert_eq!(warns.len(), expected, "{bytes} bytes: {warns:?}");
        }
    }

    /// intent-hq/intent#5531: a handler-recorded request variant rides the
    /// oversize WARN as `request_shape` (so the log says WHICH `agent.list`
    /// read overflowed); a dispatch that recorded none omits the field
    /// rather than printing an empty value.
    #[test]
    fn request_shape_rides_the_oversize_warn_when_recorded() {
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let warns = run_dispatch(layer, "agent.list", || {
            let span = tracing::Span::current();
            span.record(RPC_REQUEST_SHAPE_FIELD, "scope=delegated");
            span.record("response_bytes", RESPONSE_SIZE_WARN_THRESHOLD_BYTES + 1);
            span.record("encode_elapsed_ms", 3_u64);
            span.record("oversized_replacement", false);
            span.record("encode_failed", false);
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("method=agent.list"), "{warns:?}");
        assert!(
            warns[0].contains("request_shape=scope=delegated"),
            "{warns:?}"
        );

        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let warns = run_dispatch(layer, "note.list", || {
            let span = tracing::Span::current();
            span.record("response_bytes", RESPONSE_SIZE_WARN_THRESHOLD_BYTES + 1);
            span.record("encode_elapsed_ms", 3_u64);
            span.record("oversized_replacement", false);
            span.record("encode_failed", false);
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(!warns[0].contains("request_shape"), "{warns:?}");
    }

    #[test]
    fn serialization_failure_warns_with_fallback_size_metrics() {
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let warns = run_dispatch(layer, "workspace.get", || {
            let span = tracing::Span::current();
            span.record("response_bytes", 77_u64);
            span.record("encode_elapsed_ms", 1_u64);
            span.record("oversized_replacement", false);
            span.record("encode_failed", true);
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(
            warns[0].contains("rpc response envelope serialization failed"),
            "{warns:?}"
        );
        assert!(warns[0].contains("response_bytes=77"), "{warns:?}");
        assert!(warns[0].contains("encode_failed=true"), "{warns:?}");
    }

    #[test]
    fn notification_metrics_are_zero_on_dispatch_warn() {
        let layer =
            RpcProfileLayer::new(0, 0, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "workspace.list", sqlx_event);
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("response_bytes=0"), "{warns:?}");
        assert!(warns[0].contains("encode_elapsed_ms=0"), "{warns:?}");
        assert!(
            warns[0].contains("oversized_replacement=false"),
            "{warns:?}"
        );
        assert!(warns[0].contains("encode_failed=false"), "{warns:?}");
    }

    #[test]
    fn at_threshold_emits_no_warn() {
        let layer =
            RpcProfileLayer::new(2, 2, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "workspace.list", || {
            sqlx_event();
            sqlx_event();
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn slow_dispatch_emits_duration_warn() {
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_millis(0),
            Duration::from_millis(0),
        );
        let warns = run_dispatch(layer, "git.diffs", || {
            std::thread::sleep(Duration::from_millis(2));
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("method=git.diffs"), "{warns:?}");
        assert!(warns[0].contains("threshold_ms=0"), "{warns:?}");
    }

    #[test]
    fn statements_outside_dispatch_span_are_not_counted() {
        let capture = Capture::default();
        let subscriber = tracing_subscriber::registry()
            .with(RpcProfileLayer::new(
                0,
                0,
                Duration::from_secs(3600),
                Duration::from_secs(3600),
            ))
            .with(capture.clone());
        tracing::subscriber::with_default(subscriber, || {
            sqlx_event();
            sqlx_event();
            let span = tracing::info_span!(target: RPC_DISPATCH_SPAN_TARGET, "rpc_dispatch", method = "workspace.get");
            span.in_scope(|| {});
            drop(span);
        });
        assert!(warns(&capture).is_empty(), "warns: {:?}", warns(&capture));
    }

    #[test]
    fn network_tier_method_under_network_threshold_emits_no_warn() {
        // Below the network-tier threshold but above the default one: only
        // the network budget should apply to a network-tier method.
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_millis(0),
            Duration::from_secs(3600),
        );
        let warns = run_dispatch(layer, "github.listIssues", || {
            std::thread::sleep(Duration::from_millis(2));
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn network_tier_method_over_network_threshold_warns_with_network_threshold() {
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_secs(3600),
            Duration::from_millis(0),
        );
        let warns = run_dispatch(layer, "pr.refresh", || {
            std::thread::sleep(Duration::from_millis(2));
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("method=pr.refresh"), "{warns:?}");
        assert!(warns[0].contains("threshold_ms=0"), "{warns:?}");
    }

    #[test]
    fn non_network_method_over_default_threshold_still_warns() {
        // A high network-tier budget must not affect a non-network method:
        // it should still warn against the default threshold.
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_millis(0),
            Duration::from_secs(3600),
        );
        let warns = run_dispatch(layer, "workspace.list", || {
            std::thread::sleep(Duration::from_millis(2));
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("method=workspace.list"), "{warns:?}");
        assert!(warns[0].contains("threshold_ms=0"), "{warns:?}");
    }

    #[test]
    fn compound_tier_method_under_compound_threshold_emits_no_warn() {
        // Above the default statement budget but within the compound-op one:
        // only the compound budget should apply to a compound-tier method.
        let layer =
            RpcProfileLayer::new(2, 5, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "workspace.create", || {
            sqlx_event();
            sqlx_event();
            sqlx_event();
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn compound_tier_method_over_compound_threshold_warns_with_compound_threshold() {
        let layer = RpcProfileLayer::new(
            u64::MAX,
            2,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let warns = run_dispatch(layer, "workspace.create", || {
            sqlx_event();
            sqlx_event();
            sqlx_event();
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("method=workspace.create"), "{warns:?}");
        assert!(warns[0].contains("statements=3"), "{warns:?}");
        assert!(warns[0].contains("threshold=2"), "{warns:?}");
    }

    #[test]
    fn non_compound_method_over_default_statement_threshold_still_warns() {
        // A high compound-op budget must not affect a non-compound method:
        // it should still warn against the default statement threshold.
        let layer = RpcProfileLayer::new(
            2,
            u64::MAX,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let warns = run_dispatch(layer, "workspace.list", || {
            sqlx_event();
            sqlx_event();
            sqlx_event();
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("method=workspace.list"), "{warns:?}");
        assert!(warns[0].contains("threshold=2"), "{warns:?}");
    }

    #[test]
    fn from_env_overrides_defaults() {
        let layer = RpcProfileLayer::from_env_with(|var| match var {
            STATEMENT_THRESHOLD_ENV => Some("3".to_string()),
            COMPOUND_STATEMENT_THRESHOLD_ENV => Some("70".to_string()),
            DURATION_THRESHOLD_ENV => Some("50".to_string()),
            NETWORK_DURATION_THRESHOLD_ENV => Some("500".to_string()),
            _ => None,
        });
        assert_eq!(layer.statement_threshold, 3);
        assert_eq!(layer.compound_statement_threshold, 70);
        assert_eq!(layer.duration_threshold, Duration::from_millis(50));
        assert_eq!(layer.network_duration_threshold, Duration::from_millis(500));

        let defaults = RpcProfileLayer::from_env_with(|_| None);
        assert_eq!(
            defaults.statement_threshold,
            DEFAULT_STATEMENT_WARN_THRESHOLD
        );
        assert_eq!(
            defaults.compound_statement_threshold,
            DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD
        );
        assert_eq!(
            defaults.duration_threshold,
            Duration::from_millis(DEFAULT_DURATION_WARN_MS)
        );
        assert_eq!(
            defaults.network_duration_threshold,
            Duration::from_millis(DEFAULT_NETWORK_DURATION_WARN_MS)
        );

        let unparseable = RpcProfileLayer::from_env_with(|_| Some("nonsense".to_string()));
        assert_eq!(
            unparseable.statement_threshold,
            DEFAULT_STATEMENT_WARN_THRESHOLD
        );
        assert_eq!(
            unparseable.compound_statement_threshold,
            DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD
        );
        assert_eq!(
            unparseable.duration_threshold,
            Duration::from_millis(DEFAULT_DURATION_WARN_MS)
        );
        assert_eq!(
            unparseable.network_duration_threshold,
            Duration::from_millis(DEFAULT_NETWORK_DURATION_WARN_MS)
        );
    }

    #[test]
    fn is_network_tier_method_matches_prefixes_and_exact_methods() {
        assert!(is_network_tier_method("github.listIssues"));
        assert!(is_network_tier_method("linear.listIssues"));
        assert!(is_network_tier_method("sentry.listIssues"));
        assert!(is_network_tier_method("pr.refresh"));
        assert!(is_network_tier_method("pr.state"));
        assert!(is_network_tier_method("workspace.create"));
        assert!(!is_network_tier_method("workspace.list"));
        assert!(!is_network_tier_method("pr.list"));
        assert!(!is_network_tier_method("github"));
    }

    #[test]
    fn is_compound_statement_method_matches_exact_members_only() {
        assert!(is_compound_statement_method("workspace.create"));
        assert!(is_compound_statement_method("workspace.delete"));
        assert!(is_compound_statement_method("workspace.import.commit"));
        assert!(is_compound_statement_method("workspace.unarchive"));
        assert!(is_compound_statement_method("workspace.restore"));
        assert!(!is_compound_statement_method("workspace.list"));
        assert!(!is_compound_statement_method("workspace.get"));
        assert!(!is_compound_statement_method("workspace.archive"));
        assert!(!is_compound_statement_method("workspace.import.begin"));
        assert!(!is_compound_statement_method("workspace"));
    }

    #[test]
    fn statement_threshold_for_selects_tier() {
        let layer = RpcProfileLayer::from_env_with(|_| None);
        assert_eq!(
            layer.statement_threshold_for("workspace.create"),
            DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD
        );
        assert_eq!(
            layer.statement_threshold_for("workspace.delete"),
            DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD
        );
        assert_eq!(
            layer.statement_threshold_for("workspace.import.commit"),
            DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD
        );
        assert_eq!(
            layer.statement_threshold_for("workspace.unarchive"),
            DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD
        );
        assert_eq!(
            layer.statement_threshold_for("workspace.restore"),
            DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD
        );
        assert_eq!(
            layer.statement_threshold_for("agent.sendMessage"),
            per_method_statement_budget("agent.sendMessage").unwrap()
        );
        assert_eq!(
            layer.statement_threshold_for("agent.sendToTask"),
            per_method_statement_budget("agent.sendToTask").unwrap()
        );
        assert_eq!(
            layer.statement_threshold_for("agent.sendQueuedMessageNow"),
            per_method_statement_budget("agent.sendQueuedMessageNow").unwrap()
        );
        assert_eq!(
            layer.statement_threshold_for("agent.resolveProposal"),
            per_method_statement_budget("agent.resolveProposal").unwrap()
        );
        assert_eq!(
            layer.statement_threshold_for("agent.dismissQuestions"),
            per_method_statement_budget("agent.dismissQuestions").unwrap()
        );
        assert_eq!(
            layer.statement_threshold_for("agent.queueMessage"),
            per_method_statement_budget("agent.queueMessage").unwrap()
        );
        assert_eq!(
            layer.statement_threshold_for("workspace.list"),
            DEFAULT_STATEMENT_WARN_THRESHOLD
        );
    }

    #[test]
    fn per_method_budget_matches_exact_members_only() {
        assert_eq!(per_method_statement_budget("agent.sendMessage"), Some(250));
        assert_eq!(per_method_statement_budget("agent.sendToTask"), Some(250));
        assert_eq!(
            per_method_statement_budget("agent.sendQueuedMessageNow"),
            Some(250)
        );
        assert_eq!(
            per_method_statement_budget("agent.resolveProposal"),
            Some(250)
        );
        assert_eq!(
            per_method_statement_budget("agent.dismissQuestions"),
            Some(250)
        );
        assert_eq!(per_method_statement_budget("agent.queueMessage"), Some(250));
        assert_eq!(per_method_statement_budget("agent.list"), None);
        assert_eq!(per_method_statement_budget("agent.markSeen"), None);
        assert_eq!(per_method_statement_budget("workspace.create"), None);
    }

    #[test]
    fn unarchive_at_observed_ceiling_emits_no_warn_under_defaults() {
        // 40 statements observed on a real unarchive
        // (intent-hq/monorepo#3496) must fit the compound-op budget.
        let layer = RpcProfileLayer::from_env_with(|_| None);
        let warns = run_dispatch(layer, "workspace.unarchive", || {
            for _ in 0..40 {
                sqlx_event();
            }
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn restore_at_observed_ceiling_emits_no_warn_under_defaults() {
        // `workspace.restore` is the wire alias of `workspace.unarchive`
        // (`WorkspaceApi::restore_workspace` delegates to
        // `unarchive_workspace`), so the same ~40-statement shape
        // (intent-hq/monorepo#3496) must fit its budget too.
        let layer = RpcProfileLayer::from_env_with(|_| None);
        let warns = run_dispatch(layer, "workspace.restore", || {
            for _ in 0..40 {
                sqlx_event();
            }
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn send_to_task_at_observed_ceiling_emits_no_warn_under_defaults() {
        // `agent.sendToTask` routes through the same delivery path as
        // `agent.sendMessage` plus a task lookup, so the same content-scaled
        // ceiling (intent-hq/monorepo#3492) must fit its budget too.
        let layer = RpcProfileLayer::from_env_with(|_| None);
        let warns = run_dispatch(layer, "agent.sendToTask", || {
            for _ in 0..150 {
                sqlx_event();
            }
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn send_queued_message_now_at_observed_ceiling_emits_no_warn_under_defaults() {
        // `agent.sendQueuedMessageNow` drains a queued entry through the
        // same delivery path as `agent.sendMessage` (queue shrink + user-row
        // persist + turn start), so the same content-scaled ceiling
        // (intent-hq/monorepo#3492) must fit its budget; 28 observed
        // (intent-hq/monorepo#5376) tripped the flat budget.
        let layer = RpcProfileLayer::from_env_with(|_| None);
        let warns = run_dispatch(layer, "agent.sendQueuedMessageNow", || {
            for _ in 0..150 {
                sqlx_event();
            }
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn resolve_proposal_at_observed_ceiling_emits_no_warn_under_defaults() {
        // `agent.resolveProposal` persists the resolution and then delivers
        // the proposal-resolved notice through the same wake/delivery path,
        // so the same content-scaled ceiling (intent-hq/monorepo#3492) must
        // fit its budget; 27 observed (intent-hq/monorepo#5376) tripped the
        // flat budget.
        let layer = RpcProfileLayer::from_env_with(|_| None);
        let warns = run_dispatch(layer, "agent.resolveProposal", || {
            for _ in 0..150 {
                sqlx_event();
            }
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn dismiss_questions_at_observed_ceiling_emits_no_warn_under_defaults() {
        // `agent.dismissQuestions` persists the dismissal marker and then
        // declines the message's secret requests, delivers the
        // questions-dismissed notice, and kicks the queue drain through the
        // same wake/delivery path, so the same content-scaled ceiling
        // (intent-hq/monorepo#3492) must fit its budget; 29 and 33 observed
        // (intent-hq/intent#8325) tripped the flat budget.
        let layer = RpcProfileLayer::from_env_with(|_| None);
        let warns = run_dispatch(layer, "agent.dismissQuestions", || {
            for _ in 0..150 {
                sqlx_event();
            }
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn queue_message_at_observed_ceiling_emits_no_warn_under_defaults() {
        // `agent.queueMessage` enqueues and then kicks the queue drain,
        // which can start a turn through the same delivery path as
        // `agent.sendQueuedMessageNow`, so the same content-scaled ceiling
        // (intent-hq/monorepo#3492) must fit its budget; 40 observed
        // (intent-hq/intent#8325) tripped the flat budget.
        let layer = RpcProfileLayer::from_env_with(|_| None);
        let warns = run_dispatch(layer, "agent.queueMessage", || {
            for _ in 0..150 {
                sqlx_event();
            }
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn dismiss_questions_over_per_method_budget_still_warns() {
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let budget = per_method_statement_budget("agent.dismissQuestions").unwrap();
        let warns = run_dispatch(layer, "agent.dismissQuestions", || {
            for _ in 0..=budget {
                sqlx_event();
            }
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(
            warns[0].contains("method=agent.dismissQuestions"),
            "{warns:?}"
        );
        assert!(
            warns[0].contains(&format!("threshold={budget}")),
            "{warns:?}"
        );
    }

    #[test]
    fn send_queued_message_now_over_per_method_budget_still_warns() {
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let budget = per_method_statement_budget("agent.sendQueuedMessageNow").unwrap();
        let warns = run_dispatch(layer, "agent.sendQueuedMessageNow", || {
            for _ in 0..=budget {
                sqlx_event();
            }
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(
            warns[0].contains("method=agent.sendQueuedMessageNow"),
            "{warns:?}"
        );
        assert!(
            warns[0].contains(&format!("threshold={budget}")),
            "{warns:?}"
        );
    }

    #[test]
    fn resolve_proposal_over_per_method_budget_still_warns() {
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let budget = per_method_statement_budget("agent.resolveProposal").unwrap();
        let warns = run_dispatch(layer, "agent.resolveProposal", || {
            for _ in 0..=budget {
                sqlx_event();
            }
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(
            warns[0].contains("method=agent.resolveProposal"),
            "{warns:?}"
        );
        assert!(
            warns[0].contains(&format!("threshold={budget}")),
            "{warns:?}"
        );
    }

    #[test]
    fn unarchive_over_compound_budget_still_warns() {
        let layer = RpcProfileLayer::from_env_with(|_| None);
        let warns = run_dispatch(layer, "workspace.unarchive", || {
            for _ in 0..=DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD {
                sqlx_event();
            }
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("method=workspace.unarchive"), "{warns:?}");
        assert!(
            warns[0].contains(&format!(
                "threshold={DEFAULT_COMPOUND_STATEMENT_WARN_THRESHOLD}"
            )),
            "{warns:?}"
        );
    }

    #[test]
    fn send_message_at_observed_ceiling_emits_no_warn_under_defaults() {
        // 150 statements observed on a large coordinator send
        // (intent-hq/monorepo#3492) must fit the per-method budget.
        let layer = RpcProfileLayer::from_env_with(|_| None);
        let warns = run_dispatch(layer, "agent.sendMessage", || {
            for _ in 0..150 {
                sqlx_event();
            }
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn send_message_over_per_method_budget_still_warns() {
        // Tier thresholds set to u64::MAX must not mask the per-method
        // budget: it takes precedence in both directions.
        let layer = RpcProfileLayer::new(
            u64::MAX,
            u64::MAX,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        );
        let budget = per_method_statement_budget("agent.sendMessage").unwrap();
        let warns = run_dispatch(layer, "agent.sendMessage", || {
            for _ in 0..=budget {
                sqlx_event();
            }
        });
        assert_eq!(warns.len(), 1, "warns: {warns:?}");
        assert!(warns[0].contains("method=agent.sendMessage"), "{warns:?}");
        assert!(
            warns[0].contains(&format!("threshold={budget}")),
            "{warns:?}"
        );
    }

    #[test]
    fn profile_filter_does_not_enable_sqlx_query_debug_tracing() {
        let subscriber = tracing_subscriber::registry()
            .with(
                RpcProfileLayer::new(
                    25,
                    100,
                    Duration::from_secs(3600),
                    Duration::from_secs(3600),
                )
                .with_filter(profile_filter()),
            )
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::sink)
                    .with_filter(tracing_subscriber::EnvFilter::new("info")),
            );
        tracing::subscriber::with_default(subscriber, || {
            assert!(
                !tracing::enabled!(target: "sqlx::query", tracing::Level::DEBUG),
                "profile_filter must not enable sqlx::query DEBUG tracing in production"
            );
            assert!(
                !tracing::enabled!(target: "sqlx::query", tracing::Level::TRACE),
                "profile_filter must not enable sqlx::query TRACE tracing in production"
            );
            assert!(
                tracing::enabled!(target: "sqlx::query", tracing::Level::WARN),
                "slow-query sqlx::query WARN events must remain enabled"
            );
        });
    }

    #[test]
    fn triggers_and_transaction_control_are_not_charged_to_the_dispatch() {
        let layer =
            RpcProfileLayer::new(2, 2, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "workspace.get", || {
            intent_store::record_rpc_sql_statement(b"BEGIN IMMEDIATE");
            intent_store::record_rpc_sql_statement(b"SELECT 1");
            intent_store::record_rpc_sql_statement(b"-- trigger_rebalance_bytes");
            intent_store::record_rpc_sql_statement(b"SAVEPOINT sp1");
            intent_store::record_rpc_sql_statement(b"UPDATE note SET title = 'a'");
            intent_store::record_rpc_sql_statement(b"RELEASE SAVEPOINT sp1");
            intent_store::record_rpc_sql_statement(b"COMMIT");
        });
        assert!(warns.is_empty(), "warns: {warns:?}");
    }

    #[test]
    fn child_span_sql_is_counted_including_worker_thread_forwarding() {
        let layer =
            RpcProfileLayer::new(2, 2, Duration::from_secs(3600), Duration::from_secs(3600));
        let warns = run_dispatch(layer, "workspace.get", || {
            // Directly inside a non-rpc_dispatch child span (filtered by profile_filter).
            let child = tracing::debug_span!(target: "intent_services::worker", "child_op");
            let _child_guard = child.enter();
            sqlx_event();

            // Simulate sqlx-sqlite forwarding the child span to a dedicated worker thread.
            let forwarded = tracing::Span::current();
            let dispatch = tracing::dispatcher::get_default(Clone::clone);
            std::thread::spawn(move || {
                tracing::dispatcher::with_default(&dispatch, || {
                    let _worker_guard = forwarded.enter();
                    sqlx_event();
                    sqlx_event();
                });
            })
            .join()
            .expect("worker thread");
        });
        assert_eq!(warns.len(), 1, "expected budget warn, got: {warns:?}");
        assert!(
            warns[0].contains("statements=3"),
            "expected all 3 statements inside child span to be counted: {warns:?}"
        );
    }

    #[test]
    fn forgotten_enter_guard_and_dropped_span_remain_memory_safe() {
        // Run on a dedicated thread so forgetting the enter guard does not leave
        // a leaked TLS entry on the test runner thread and also exercises thread
        // teardown of the TLS `Arc<AtomicU64>`.
        std::thread::spawn(|| {
            let subscriber = tracing_subscriber::registry().with(
                RpcProfileLayer::new(
                    25,
                    100,
                    Duration::from_secs(3600),
                    Duration::from_secs(3600),
                )
                .with_filter(profile_filter()),
            );
            tracing::subscriber::with_default(subscriber, || {
                let span = tracing::info_span!(
                    target: RPC_DISPATCH_SPAN_TARGET,
                    "rpc_dispatch",
                    method = "workspace.get",
                );
                let guard = span.enter();
                std::mem::forget(guard);
                drop(span);
                // Must not UAF even though the span closed before exiting.
                intent_store::record_rpc_sql_statement(b"SELECT 1");
            });
        })
        .join()
        .expect("forgotten guard thread must not panic");
    }
}
