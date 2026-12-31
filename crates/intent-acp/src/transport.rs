//! NDJSON JSON-RPC transport over piped stdio (§6.3).
//!
//! One writer task owns the child's stdin and is fed whole lines through an
//! `mpsc` channel, guaranteeing per-message atomicity (no interleaving even for
//! messages larger than `PIPE_BUF`). A reader task frames stdout on `\n`, parses
//! each line as JSON-RPC, and dispatches: responses → the pending `oneshot` map
//! (keyed per id), agent→client requests → a client-served handler hook, and
//! notifications → a streaming-router hook. A stderr task drains the child's
//! stderr into a bounded ring buffer, flags configured auth-error patterns,
//! and — when a capture dir is configured — forwards every line through a
//! bounded channel to a dedicated writer task that appends it to a
//! daily-rotated per-agent log file (STAB-53).

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::task::JoinHandle;

#[path = "transport_review_history.rs"]
pub(crate) mod review_history;

use crate::callback_registration::{CallbackFailure, CallbackToolRoutes};
use crate::error::{AcpError, AcpResult, JsonRpcError};

/// Default per-request timeout (§6.4). `initialize` uses its own, more
/// generous timeout — see `handshake::initialize_timeout` (monorepo#616).
pub(crate) const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum number of recent stderr entries retained (parity:
/// `MAX_RECENT_STDERR_ERRORS`).
const MAX_RECENT_STDERR_ERRORS: usize = 5;
/// Maximum characters retained per stderr entry (parity:
/// `MAX_RECENT_STDERR_ENTRY_CHARS`).
const MAX_RECENT_STDERR_ENTRY_CHARS: usize = 10_000;
/// Outbound writer channel capacity.
const WRITER_CHANNEL_CAPACITY: usize = 256;

struct PendingRequest {
    sender: oneshot::Sender<Result<Value, JsonRpcError>>,
    session_id: Option<String>,
}

type PendingMap = Arc<Mutex<HashMap<i64, PendingRequest>>>;
type SessionConfigOptions = Arc<Mutex<HashMap<String, Value>>>;
type SessionTitles = HashMap<String, (u64, Option<String>)>;
type TitleControls = Arc<Mutex<HashMap<String, String>>>;

/// Scoped setup control: its matching title echo is metadata, not turn output.
#[must_use]
pub struct SessionTitleControl {
    controls: TitleControls,
    session_id: String,
}

impl Drop for SessionTitleControl {
    fn drop(&mut self) {
        self.controls.lock().unwrap().remove(&self.session_id);
    }
}

fn retain_config_options(configs: &SessionConfigOptions, session_id: Option<&str>, value: &Value) {
    if let (Some(session_id), Some(options)) = (
        session_id,
        value
            .get("configOptions")
            .filter(|options| options.is_array()),
    ) {
        configs
            .lock()
            .unwrap()
            .insert(session_id.to_owned(), options.clone());
    }
}

/// Optional prompt admission gets one second AFTER the original writer slot is
/// reserved. The ordinary response timeout still begins only after queueing.
pub const PROMPT_ADMISSION_TIMEOUT: Duration = Duration::from_secs(1);

/// Test-only stand-in for [`PROMPT_ADMISSION_TIMEOUT`] on one connection
/// ([`Connection::set_admission_deadline`]): a prompt admission runs out only
/// when the test calls [`AdmissionDeadline::expire`], never by the clock.
/// Without it, a test asserting a prompt with a required admission (a
/// monitor wake) races one second of wall time, which a loaded host loses.
#[cfg(any(test, feature = "test-hooks"))]
#[derive(Clone, Debug)]
pub struct AdmissionDeadline(Arc<tokio::sync::Semaphore>);

#[cfg(any(test, feature = "test-hooks"))]
impl Default for AdmissionDeadline {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::Semaphore::new(0)))
    }
}

#[cfg(any(test, feature = "test-hooks"))]
impl AdmissionDeadline {
    /// The next admission still running (or the next to start) runs out,
    /// exactly as if its budget had elapsed.
    pub fn expire(&self) {
        self.0.add_permits(1);
    }

    async fn expired(&self) {
        // The semaphore is never closed, so acquire only waits.
        if let Ok(permit) = self.0.acquire().await {
            permit.forget();
        }
    }
}

const PROMPT_OPEN: u8 = 0;
const PROMPT_QUEUED: u8 = 1;
const PROMPT_RETIRED: u8 = 2;

/// Allocation identity for one original prompt transfer, never an RPC/session ID.
pub struct AcpPromptBoundary(Arc<()>, Option<PromptDestination>);

struct PromptDestination {
    writer: mpsc::Sender<String>,
    session_id: String,
    params: Value,
}

impl AcpPromptBoundary {
    /// Check the encoded destination against an original trusted transport
    /// capture. This is a binding check, never authority by session ID alone.
    #[must_use]
    pub fn is_for(&self, connection: &Connection, session_id: &str) -> bool {
        self.1.as_ref().is_some_and(|destination| {
            destination.writer.same_channel(&connection.writer_tx)
                && destination.session_id == session_id
        })
    }

    /// Compare the complete already-encoded enriched prompt with the retained
    /// original body. A matching session alone must not admit substituted text,
    /// attachments or metadata. This check does not grant transfer authority.
    #[must_use]
    pub fn has_params(&self, expected: &Value) -> bool {
        self.1
            .as_ref()
            .is_some_and(|destination| &destination.params == expected)
    }
}

/// Created only by consuming the original queue slot. It proves queue ownership
/// transfer, not a socket write, model receipt, or reusable approval.
pub struct AcpPromptReceipt(Arc<()>);

/// Choose one of the two already encoded forms of the SAME session prompt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromptVariant {
    Base,
    WithGuidance,
}

/// Optional refusal does not authorize replacement of an already queued effect.
pub enum AcpPromptAdmissionOutcome {
    Transferred(AcpPromptReceipt),
    ConsumerClosed,
    ForeignBoundary,
    OmitOptional,
}

/// A trusted owner of the original prompt capture. This neutral transport does
/// not manufacture that capture or validate repository/provider authority.
pub trait AcpPromptAdmission: Send + Sync {
    /// Bind required prompt metadata to the exact caller-supplied payload.
    /// This only prepares bytes; `admit` must still authorize their final write.
    ///
    /// # Errors
    /// Returns an error if the required original payload cannot be bound.
    fn required_params(
        &self,
        params: serde_json::Value,
    ) -> crate::error::AcpResult<serde_json::Value> {
        Ok(params)
    }

    /// Validate the original capture, then consume the borrowed packet while
    /// retaining the required guards. Release guards before returning. Never
    /// detach, retry, rebind, or reconstruct authority from public identifiers.
    fn admit<'a>(
        &'a self,
        original: &'a AcpPromptBoundary,
        packet: PreparedAcpPromptTransfer<'a>,
    ) -> intent_core::BoxFuture<'a, AcpPromptAdmissionOutcome>;
}

struct PromptSlot {
    permit: Option<mpsc::OwnedPermit<String>>,
    base: Option<String>,
    enriched: Option<String>,
    queued: bool,
}

/// No public constructor, payload accessor, Clone, or reusable approval. All
/// opaque owners, response state and unchosen bytes remain outside the action.
#[must_use]
pub struct PreparedAcpPromptTransfer<'a> {
    original: &'a AcpPromptBoundary,
    state: &'a AtomicU8,
    writer: &'a mpsc::Sender<String>,
    slot: &'a mut PromptSlot,
}

impl PreparedAcpPromptTransfer<'_> {
    /// Atomically claim the still-original pending transfer and move one
    /// pre-encoded String into its reserved slot. No lock, serialization, queue
    /// reservation, await, I/O, spawn, or authority callback occurs here.
    ///
    /// # Panics
    ///
    /// Panics only if the private packet's encoded-variant invariant is broken.
    #[must_use]
    pub fn transfer(
        self,
        original: &AcpPromptBoundary,
        variant: PromptVariant,
    ) -> AcpPromptAdmissionOutcome {
        if !Arc::ptr_eq(&self.original.0, &original.0) {
            return AcpPromptAdmissionOutcome::ForeignBoundary;
        }
        // A required whole-prompt admission has no ordinary variant. Even a
        // trusted optional policy cannot downgrade it to an unguarded prompt.
        if variant == PromptVariant::Base && self.slot.base.is_none() {
            return AcpPromptAdmissionOutcome::OmitOptional;
        }
        if self.writer.is_closed()
            || self.slot.permit.is_none()
            || self
                .state
                .compare_exchange(
                    PROMPT_OPEN,
                    PROMPT_QUEUED,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_err()
        {
            return AcpPromptAdmissionOutcome::ConsumerClosed;
        }
        // This claim linearizes against original pending retirement. Once it
        // wins, even a later auth/reader failure cannot erase the queue effect.
        let line = match variant {
            PromptVariant::Base => self.slot.base.take(),
            PromptVariant::WithGuidance => self.slot.enriched.take(),
        };
        let permit = self
            .slot
            .permit
            .take()
            .expect("original unused prompt slot");
        self.slot.queued = true;
        permit.send(line.expect("original encoded prompt variant"));
        AcpPromptAdmissionOutcome::Transferred(AcpPromptReceipt(Arc::clone(&original.0)))
    }
}

/// Only qualified prompts register here. Ordinary pending-map behavior stays
/// unchanged. Reader retirement precedes removal/draining of the original sender.
#[derive(Default)]
struct PromptPending {
    closed: bool,
    entries: HashMap<i64, Arc<AtomicU8>>,
}

impl PromptPending {
    fn insert(&mut self, id: i64) -> Arc<AtomicU8> {
        let state = Arc::new(AtomicU8::new(if self.closed {
            PROMPT_RETIRED
        } else {
            PROMPT_OPEN
        }));
        self.entries.insert(id, Arc::clone(&state));
        state
    }

    fn retire(&mut self, id: i64) {
        if let Some(state) = self.entries.remove(&id) {
            Self::retire_state(&state);
        }
    }

    fn retire_state(state: &AtomicU8) {
        let _ = state.compare_exchange(
            PROMPT_OPEN,
            PROMPT_RETIRED,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
    }

    fn close(&mut self) {
        self.closed = true;
        for (_, state) in self.entries.drain() {
            Self::retire_state(&state);
        }
    }
}

struct PromptPendingGuard<'a> {
    original: PendingEntryGuard,
    prompts: &'a Mutex<PromptPending>,
    state: Arc<AtomicU8>,
}

impl Drop for PromptPendingGuard<'_> {
    fn drop(&mut self) {
        PromptPending::retire_state(&self.state);
        self.prompts.lock().unwrap().retire(self.original.id);
    }
}

struct CaughtPromptAdmission<'a> {
    future: Option<intent_core::BoxFuture<'a, AcpPromptAdmissionOutcome>>,
    state: &'a AtomicU8,
}

impl Future for CaughtPromptAdmission<'_> {
    type Output = Option<AcpPromptAdmissionOutcome>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match catch_unwind(AssertUnwindSafe(|| {
            self.future
                .as_mut()
                .expect("live admission future")
                .as_mut()
                .poll(cx)
        })) {
            Ok(Poll::Ready(result)) => Poll::Ready(Some(result)),
            // A policy yielding after transfer cannot postpone the ordinary
            // response wait, spend a second admission budget, or cause replay.
            Ok(Poll::Pending) if self.state.load(Ordering::SeqCst) == PROMPT_QUEUED => {
                Poll::Ready(None)
            }
            Ok(Poll::Pending) => Poll::Pending,
            Err(_) => Poll::Ready(None),
        }
    }
}

impl Drop for CaughtPromptAdmission<'_> {
    fn drop(&mut self) {
        // Cleanup stays outside the consuming action, including cancellation
        // before the policy future's first poll.
        let future = self.future.take();
        let _ = catch_unwind(AssertUnwindSafe(|| drop(future)));
    }
}

/// The error a request gets when the agent's stdout is closed: the shape the
/// reader's EOF drain sends, shared by requests registered after the drain.
fn stdout_closed_error() -> JsonRpcError {
    JsonRpcError {
        code: 0,
        message: "agent stdout closed".to_string(),
        data: None,
    }
}

fn prompt_response(
    response: Result<Result<Value, JsonRpcError>, oneshot::error::RecvError>,
) -> AcpResult<Value> {
    match response {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(AcpError::Rpc(error)),
        Err(_) => Err(AcpError::Transport("response channel dropped".into())),
    }
}

/// Removes a request's pending-map entry when the request future completes or
/// is dropped, making [`Connection::request_timeout`] cancel-safe with respect
/// to the correlation map: a caller that abandons the future mid-flight (e.g.
/// `session::prompt`'s idle-timeout early return) no longer leaks the entry
/// until the agent closes stdout. Removal after the reader task already
/// dispatched the response is a harmless no-op.
struct PendingEntryGuard {
    pending: PendingMap,
    id: i64,
}

impl Drop for PendingEntryGuard {
    fn drop(&mut self) {
        self.pending.lock().unwrap().remove(&self.id);
    }
}

pub(crate) enum CallbackRequestOutcome {
    Response(Value),
    NotSent(CallbackFailure),
    Unknown(CallbackFailure),
}

// Unlike ordinary pending cleanup, an abandoned callback request also attempts
// peer cancellation. No await, task, or retry is allowed in this guard.
struct CallbackPendingGuard<'a> {
    connection: &'a Connection,
    id: i64,
    queued: bool,
    completed: bool,
}

impl Drop for CallbackPendingGuard<'_> {
    fn drop(&mut self) {
        self.connection.pending.lock().unwrap().remove(&self.id);
        if self.queued && !self.completed {
            let _ = self.connection.try_notify(
                "$/cancel_request",
                &serde_json::json!({"requestId":self.id}),
            );
        }
    }
}

/// An agent→client request that must be served by a client-side handler
/// (`fs/*`, `terminal/*`, `session/request_permission`). For M3.3 this is a
/// plumbing hook; the handlers themselves land in M3.5.
#[derive(Debug, Clone)]
pub struct IncomingRequest {
    /// The JSON-RPC id to respond against.
    pub id: Value,
    /// The request method name.
    pub method: String,
    /// The request params (`Null` when absent).
    pub params: Value,
}

/// Write-time fences keyed by request id ([`Connection::request_fenced`]).
#[derive(Default)]
struct WriteFences {
    by_id: Mutex<HashMap<i64, Arc<AtomicBool>>>,
    count: AtomicUsize,
}

/// Disarms a fence whose line never made it into the outbound queue.
struct FenceArmGuard<'a> {
    fences: &'a WriteFences,
    id: i64,
    /// Cleared once the line is queued: the writer owns the entry from then.
    armed: bool,
}

impl Drop for FenceArmGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.fences.disarm(self.id);
        }
    }
}

/// The id of an outbound line, and whether it is a request. Only our own
/// requests (`method` + `id`) can carry a fence; a result/error response to
/// an agent request reuses the agent's id and must never claim one.
#[derive(serde::Deserialize)]
struct LineId {
    id: Option<i64>,
    method: Option<serde::de::IgnoredAny>,
}

/// JSON-RPC error a fenced request receives when it is withheld.
const FENCED_WRITE_CODE: i64 = -32000;
const FENCED_WRITE_PRE_QUEUE_MSG: &str = "write fence revoked before the request was queued";
const FENCED_WRITE_AT_WRITE_MSG: &str =
    "request withheld: its write fence was revoked before the write";

/// Whether `err` means [`Connection::request_fenced`] withheld the write
/// because its fence was already revoked before the request reached stdin.
#[must_use]
pub(crate) fn is_fenced_write_revoked(err: &AcpError) -> bool {
    match err {
        AcpError::Transport(msg) => msg == FENCED_WRITE_PRE_QUEUE_MSG,
        AcpError::Rpc(rpc) => {
            rpc.code == FENCED_WRITE_CODE && rpc.message == FENCED_WRITE_AT_WRITE_MSG
        }
        _ => false,
    }
}

impl WriteFences {
    fn arm(&self, id: i64, fence: Arc<AtomicBool>) {
        if self.by_id.lock().unwrap().insert(id, fence).is_none() {
            self.count.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn disarm(&self, id: i64) -> Option<Arc<AtomicBool>> {
        let fence = self.by_id.lock().unwrap().remove(&id);
        if fence.is_some() {
            self.count.fetch_sub(1, Ordering::SeqCst);
        }
        fence
    }

    /// Whether `line` is a fenced request whose fence is revoked; if so its
    /// pending caller (if still waiting) is failed. The writer consumes the
    /// fence entry either way: it is the queued line's owner. Ordinary lines
    /// are not parsed unless a fenced request is outstanding.
    fn revoked_at_write(&self, line: &str, pending: &PendingMap) -> bool {
        if self.count.load(Ordering::SeqCst) == 0 {
            return false;
        }
        let Some(id) = serde_json::from_str::<LineId>(line)
            .ok()
            .filter(|l| l.method.is_some())
            .and_then(|l| l.id)
        else {
            return false;
        };
        let revoked = self
            .disarm(id)
            .is_some_and(|fence| fence.load(Ordering::SeqCst));
        if revoked {
            let request = pending.lock().unwrap().remove(&id);
            if let Some(request) = request {
                let _ = request.sender.send(Err(JsonRpcError {
                    code: FENCED_WRITE_CODE,
                    message: FENCED_WRITE_AT_WRITE_MSG.into(),
                    data: None,
                }));
            }
        }
        revoked
    }
}

/// A notification from the agent (`session/update`, …). For M3.3 this is a
/// plumbing hook; the streaming router lands in M3.4.
#[derive(Debug, Clone)]
pub struct IncomingNotification {
    /// The notification method name.
    pub method: String,
    /// The notification params (`Null` when absent).
    pub params: Value,
}

/// Handle to a long-lived JSON-RPC request started via [`Connection::start_request`].
/// Dropping the handle removes the pending entry from the connection's map.
pub struct PendingCall {
    id: i64,
    rx: oneshot::Receiver<std::result::Result<Value, JsonRpcError>>,
    _guard: PendingEntryGuard,
}

impl PendingCall {
    /// The JSON-RPC request id assigned to this call.
    #[must_use]
    pub fn id(&self) -> i64 {
        self.id
    }

    /// Await the final JSON-RPC response for this request.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Rpc`] if the peer answered with an error or
    /// [`AcpError::Transport`] if the response channel was dropped.
    pub async fn wait(self) -> AcpResult<Value> {
        match self.rx.await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(err)) => Err(AcpError::Rpc(err)),
            Err(_) => Err(AcpError::Transport("response channel dropped".to_string())),
        }
    }
}

/// Hooks the reader forwards inbound traffic to, plus auth-error patterns the
/// stderr drain matches against.
#[derive(Default)]
pub struct ConnectionHooks {
    /// Sink for agent→client requests (client-served handlers).
    pub requests: Option<mpsc::UnboundedSender<IncomingRequest>>,
    /// Sink for agent notifications (streaming router).
    pub notifications: Option<mpsc::UnboundedSender<IncomingNotification>>,
    /// Sink for provider worker reports (PROTOCOL §5.5b). When set, worker
    /// `session/update`s and metadata-only backgrounded markers are diverted
    /// here (or dropped) and never reach `notifications`. The reader drops
    /// the sender when stdout closes, which is the consumer's disconnect.
    pub workers: Option<mpsc::UnboundedSender<crate::workers::WorkerFrame>>,
    /// Case-insensitive substrings that mark an auth failure on stderr.
    pub auth_error_patterns: Vec<String>,
    /// When set, every stderr line is also appended to
    /// `<dir>/<YYYY-MM-DD>.log` (the per-agent capture dir, STAB-53). Writes
    /// are best-effort in a dedicated writer task behind a bounded channel:
    /// lines are dropped when the writer stalls or fails, so capture never
    /// backpressures the stderr drain or the agent runtime.
    pub stderr_log_dir: Option<PathBuf>,
    /// Diagnostics-only owner of this connection: the agent id the reader
    /// attributes an unparseable stdout line to. `None` for connections with
    /// no agent (e.g. ephemeral adapter runs); never affects behavior.
    pub agent_id: Option<String>,
}

/// Lines buffered between the stderr drain and the log writer task before
/// drop-on-full kicks in (STAB-53).
const STDERR_LOG_CHANNEL_CAPACITY: usize = 256;

/// Best-effort daily-rotated file sink for the stderr capture (STAB-53).
///
/// A bounded channel decouples the stderr drain loop from file I/O: the drain
/// side `try_send`s lines and drops them when the channel is full or the
/// writer has exited, so a stalled disk can never backpressure the child's
/// stderr pipe. A dedicated writer task owns the file handle — it opens
/// `<dir>/<YYYY-MM-DD>.log` lazily in append mode, reopens when the (UTC)
/// date rolls over, and exits on the first write failure so a bad disk never
/// loops warnings per line.
struct StderrLogSink {
    tx: mpsc::Sender<String>,
    writer: JoinHandle<()>,
    drop_warned: bool,
}

impl StderrLogSink {
    fn new(dir: PathBuf) -> Self {
        let (tx, rx) = mpsc::channel::<String>(STDERR_LOG_CHANNEL_CAPACITY);
        let writer = tokio::spawn(stderr_log_writer(dir, rx));
        Self {
            tx,
            writer,
            drop_warned: false,
        }
    }

    /// Hand a line to the writer task without ever awaiting: on a full
    /// channel (stalled disk) or a closed one (writer exited after an I/O
    /// error) the line is dropped — capture is best-effort by design.
    /// Returns whether the writer accepted the line.
    fn send_line(&mut self, line: &str) -> bool {
        match self.tx.try_send(line.to_string()) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                if !self.drop_warned {
                    self.drop_warned = true;
                    tracing::warn!("agent stderr log capture dropping lines (writer backlogged)");
                }
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    /// Close the channel and wait for the writer to drain the backlog and
    /// flush the capture file (monorepo#3570): called at stderr EOF so
    /// "settled" means every captured line is durably on disk.
    async fn finish(self) {
        drop(self.tx);
        let _ = self.writer.await;
    }
}

/// Writer task behind [`StderrLogSink`]: owns the daily-rotated file and
/// exits on the first write failure (subsequent sends then see a closed
/// channel and drop silently). When the sink is dropped (child exited /
/// connection closed) it drains the remaining lines and flushes.
async fn stderr_log_writer(dir: PathBuf, mut rx: mpsc::Receiver<String>) {
    let mut current: Option<(String, tokio::fs::File)> = None;
    while let Some(line) = rx.recv().await {
        let flush = rx.is_empty();
        if let Err(e) = write_stderr_log_line(&dir, &mut current, &line, flush).await {
            tracing::warn!(dir = %dir.display(), error = %e, "agent stderr log capture disabled (write failed)");
            return;
        }
    }
    if let Some((_, mut file)) = current {
        let _ = file.flush().await;
    }
}

/// Append one line to the daily capture file, opening/rolling it as needed.
/// Flushes only when the writer's channel drained empty, batching flushes
/// under bursts.
async fn write_stderr_log_line(
    dir: &Path,
    current: &mut Option<(String, tokio::fs::File)>,
    line: &str,
    flush: bool,
) -> std::io::Result<()> {
    let name = intent_core::current_agent_log_file_name();
    if current.as_ref().map(|(n, _)| n.as_str()) != Some(name.as_str()) {
        // Hardened creation (STAB-56): dir `0700` / file `0600` on Unix via
        // the shared intent-core helpers, applied at creation time so there
        // is no world-readable window. `spawn_blocking` keeps the rare sync
        // open (once per day/connection) off the async runtime; failures
        // surface exactly like the previous create/open errors — the writer
        // exits and capture is disabled — and the bounded channel still
        // shields the stderr drain loop (STAB-53).
        let dir_owned = dir.to_path_buf();
        let path = dir.join(&name);
        let file = tokio::task::spawn_blocking(move || {
            intent_core::create_agent_log_dir(&dir_owned)?;
            intent_core::open_agent_log_file(&path)
        })
        .await
        .map_err(std::io::Error::other)??;
        *current = Some((name, tokio::fs::File::from_std(file)));
    }
    let (_, file) = current.as_mut().expect("sink file just opened");
    file.write_all(line.as_bytes()).await?;
    file.write_all(b"\n").await?;
    if flush {
        file.flush().await?;
    }
    Ok(())
}

/// Bounded ring buffer of recent stderr lines (parity: `recentStderrErrors`).
#[derive(Default)]
struct StderrBuffer {
    entries: VecDeque<String>,
}

impl StderrBuffer {
    fn push(&mut self, line: String) {
        let bounded = if line.len() > MAX_RECENT_STDERR_ENTRY_CHARS {
            truncate_middle(&line, MAX_RECENT_STDERR_ENTRY_CHARS)
        } else {
            line
        };
        self.entries.push_back(bounded);
        while self.entries.len() > MAX_RECENT_STDERR_ERRORS {
            self.entries.pop_front();
        }
    }

    fn recent(&self) -> Vec<String> {
        self.entries.iter().cloned().collect()
    }
}

/// Truncate a string in the middle, keeping head and tail (parity:
/// `truncateMiddleContent`).
fn truncate_middle(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let marker = "…[truncated]…";
    let keep = max.saturating_sub(marker.len());
    let head = keep / 2;
    let tail = keep - head;
    let head_str: String = s.chars().take(head).collect();
    let tail_str: String = s
        .chars()
        .rev()
        .take(tail)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("{head_str}{marker}{tail_str}")
}

/// Route one parsed JSON-RPC message to the pending map / request hook /
/// notification hook (§6.3 reader dispatch).
///
/// Every response line (a message with an `id` and no `method`) bumps the
/// response watermark BEFORE the pending-map lookup, so a response whose
/// pending entry was already removed (the caller dropped its request future —
/// see [`PendingEntryGuard`]) still advances the watermark. This is
/// client-side bookkeeping only; nothing changes on the wire.
#[expect(
    clippy::too_many_arguments,
    reason = "reader-owned state is passed to the ordered dispatcher"
)]
fn dispatch(
    value: &Value,
    pending: &PendingMap,
    config_options: &SessionConfigOptions,
    titles: &watch::Sender<SessionTitles>,
    title_controls: &TitleControls,
    requests: Option<&mpsc::UnboundedSender<IncomingRequest>>,
    notifications: Option<&mpsc::UnboundedSender<IncomingNotification>>,
    workers: Option<&mpsc::UnboundedSender<crate::workers::WorkerFrame>>,
    response_seq: &AtomicU64,
    response_notify: &Notify,
    client_request_seq: &AtomicU64,
) {
    let Some(obj) = value.as_object() else { return };
    let method = obj.get("method").and_then(|m| m.as_str());
    let id = obj.get("id").cloned().filter(|v| !v.is_null());

    if let Some(method) = method {
        let method = method.to_string();
        let params = obj.get("params").cloned().unwrap_or(Value::Null);
        if let Some(id) = id {
            // Count BEFORE forwarding: the watermark must never read
            // lower than the number of requests already handed to a
            // handler that may side-effect (fs writes, terminal exec).
            client_request_seq.fetch_add(1, Ordering::SeqCst);
            if let Some(tx) = requests {
                let _ = tx.send(IncomingRequest { id, method, params });
            }
        } else {
            if method == "session/update"
                && params["update"]["sessionUpdate"] == "config_option_update"
            {
                // Observe before routing: idle/replay drains may discard the
                // notification, but the next turn still needs its metadata.
                retain_config_options(
                    config_options,
                    params["sessionId"].as_str(),
                    &params["update"],
                );
            }
            if method == "session/update"
                && params["update"]["sessionUpdate"] == "session_info_update"
            {
                if let (Some(id), Some(title)) =
                    (params["sessionId"].as_str(), params["update"].get("title"))
                {
                    if title.is_null() || title.is_string() {
                        // Decide before waking the waiter, which may drop its guard.
                        let is_control = title_controls
                            .lock()
                            .unwrap()
                            .get(id)
                            .is_some_and(|expected| title.as_str() == Some(expected.as_str()));
                        titles.send_modify(|titles| {
                            let revision = titles
                                .get(id)
                                .map_or(1, |(revision, _)| revision.saturating_add(1));
                            titles.insert(
                                id.to_owned(),
                                (revision, title.as_str().map(str::to_owned)),
                            );
                        });
                        if is_control {
                            return;
                        }
                    }
                }
            }
            if let (Some(sink), "session/update") = (workers, method.as_str()) {
                // Worker reports are never turn content; diverting them here
                // also keeps them out of the idle wake listener (§5.5b).
                match crate::workers::route(&params) {
                    crate::workers::Routing::Worker => {
                        let _ = sink.send(crate::workers::frame(&params));
                        return;
                    }
                    crate::workers::Routing::Marker => return,
                    crate::workers::Routing::Forward => {}
                }
            }
            if let Some(tx) = notifications {
                let _ = tx.send(IncomingNotification { method, params });
            }
        }
        return;
    }

    let Some(id) = id else { return };
    response_seq.fetch_add(1, Ordering::SeqCst);
    response_notify.notify_waiters();
    let Some(key) = id.as_i64() else { return };
    let Some(request) = pending.lock().unwrap().remove(&key) else {
        return;
    };
    if let Some(err) = obj.get("error") {
        let _ = request.sender.send(Err(JsonRpcError {
            code: err.get("code").and_then(Value::as_i64).unwrap_or(0),
            message: err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            data: err.get("data").cloned(),
        }));
    } else {
        let result = obj.get("result").cloned().unwrap_or(Value::Null);
        // Record responses in the same stdout order as notifications. Updating
        // after await in a caller could overwrite a newer capability update.
        retain_config_options(
            config_options,
            request
                .session_id
                .as_deref()
                .or_else(|| result["sessionId"].as_str()),
            &result,
        );
        let _ = request.sender.send(Ok(result));
    }
}

/// A live JSON-RPC connection to a spawned agent over piped stdio.
///
/// Owns the writer/reader tasks and the pending-request correlation map.
/// All outbound traffic is serialized through a single writer task; inbound
/// traffic is routed by [`dispatch`]. Dropping the connection aborts the
/// writer/reader tasks — but NOT the stderr drain task (monorepo#3570): the
/// drain runs to the child's stderr EOF so the dying words a crashing child
/// writes right as teardown drops the connection still reach the capture
/// file. Every teardown path kills the child's whole process group, which
/// normally closes the pipe promptly — but a descendant that re-`setsid`
/// into its OWN group survives the `killpg` and can hold the write end open,
/// so the detached drain (and its capture file) may outlive the connection
/// until that process exits or the daemon's shutdown sweep reaps it.
pub struct Connection {
    review_monitoring: Arc<Mutex<crate::review_monitoring::ConnectionState>>,
    pub(crate) codex_sandboxes: Mutex<HashMap<String, crate::codex_sandbox::CodexSandbox>>,
    callback_routes: Arc<CallbackToolRoutes>,
    writer_tx: mpsc::Sender<String>,
    /// Write-time fences of outstanding fenced requests, by request id
    /// ([`Connection::request_fenced`]). The writer consults this only while
    /// [`WriteFences::count`] is nonzero, so ordinary traffic pays one load.
    write_fences: Arc<WriteFences>,
    pending: PendingMap,
    /// Set by the reader at stdout EOF, under the `pending` lock and before
    /// it drains the map (intent-hq/intent#8145). A request registered after
    /// the drain checks it under the same lock, so a child that died before
    /// the request was sent fails it at once instead of after its timeout.
    stdout_closed: Arc<AtomicBool>,
    config_options: SessionConfigOptions,
    session_titles: watch::Receiver<SessionTitles>,
    title_controls: TitleControls,
    prompt_pending: Arc<Mutex<PromptPending>>,
    next_id: AtomicI64,
    response_seq: Arc<AtomicU64>,
    response_notify: Arc<Notify>,
    client_request_seq: Arc<AtomicU64>,
    stderr: Arc<Mutex<StderrBuffer>>,
    auth_error: Arc<AtomicBool>,
    stderr_settled: watch::Receiver<bool>,
    stderr_captured: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<()>>,
    #[cfg(any(test, feature = "test-hooks"))]
    admission_deadline: Mutex<Option<AdmissionDeadline>>,
}

impl Connection {
    /// Wire up the writer/reader/stderr tasks around a child's piped stdio.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub fn new<W, R>(
        stdin: W,
        stdout: R,
        stderr: Option<Box<dyn AsyncRead + Unpin + Send>>,
        hooks: ConnectionHooks,
    ) -> Self
    where
        W: AsyncWrite + Unpin + Send + 'static,
        R: AsyncRead + Unpin + Send + 'static,
    {
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let stdout_closed = Arc::new(AtomicBool::new(false));
        let config_options = SessionConfigOptions::default();
        let (titles_tx, session_titles) = watch::channel(SessionTitles::new());
        let title_controls = TitleControls::default();
        let prompt_pending = Arc::new(Mutex::new(PromptPending::default()));
        let response_seq = Arc::new(AtomicU64::new(0));
        let response_notify = Arc::new(Notify::new());
        let client_request_seq = Arc::new(AtomicU64::new(0));
        let stderr_buf = Arc::new(Mutex::new(StderrBuffer::default()));
        let auth_error = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::new();
        let review_monitoring = Arc::new(Mutex::new(
            crate::review_monitoring::ConnectionState::default(),
        ));

        // Writer task: drain whole lines to stdin, one at a time.
        let (writer_tx, mut writer_rx) = mpsc::channel::<String>(WRITER_CHANNEL_CAPACITY);
        let review_writer = review_monitoring.clone();
        let write_fences = Arc::new(WriteFences::default());
        let fences_writer = Arc::clone(&write_fences);
        let pending_writer = Arc::clone(&pending);
        tasks.push(tokio::spawn(async move {
            let mut stdin = stdin;
            while let Some(line) = writer_rx.recv().await {
                // A fenced request whose fence was revoked while it waited in
                // this queue is never written; its caller gets an error now.
                if fences_writer.revoked_at_write(&line, &pending_writer) {
                    continue;
                }
                if stdin.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                if stdin.flush().await.is_err() {
                    break;
                }
            }
            review_writer.lock().unwrap().close();
        }));

        // Reader task: frame on `\n`, parse, dispatch.
        let pending_reader = Arc::clone(&pending);
        let stdout_closed_reader = Arc::clone(&stdout_closed);
        let configs_reader = Arc::clone(&config_options);
        let title_controls_reader = Arc::clone(&title_controls);
        let prompt_pending_reader = Arc::clone(&prompt_pending);
        let seq_reader = Arc::clone(&response_seq);
        let notify_reader = Arc::clone(&response_notify);
        let client_req_seq_reader = Arc::clone(&client_request_seq);
        let requests = hooks.requests;
        let notifications = hooks.notifications;
        let workers = hooks.workers;
        let agent_id_reader = hooks.agent_id;
        let review_reader = review_monitoring.clone();
        tasks.push(tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<Value>(&line) {
                    Ok(value) => {
                        if value.get("method").and_then(Value::as_str).is_none() {
                            if let Some(id) = value.get("id").and_then(Value::as_i64) {
                                prompt_pending_reader.lock().unwrap().retire(id);
                            }
                        }
                        dispatch(
                            &value,
                            &pending_reader,
                            &configs_reader,
                            &titles_tx,
                            &title_controls_reader,
                            requests.as_ref(),
                            notifications.as_ref(),
                            workers.as_ref(),
                            &seq_reader,
                            &notify_reader,
                            &client_req_seq_reader,
                        );
                    }
                    // Attribution without content: the agent id and the line
                    // length locate the offending child, the line itself is
                    // never logged.
                    Err(e) => tracing::warn!(
                        agent = agent_id_reader.as_deref().unwrap_or("unknown"),
                        line_len = line.len(),
                        error = %e,
                        "failed to parse ACP stdout line"
                    ),
                }
            }
            review_reader.lock().unwrap().close();
            // stdout closed: fail every still-pending request.
            prompt_pending_reader.lock().unwrap().close();
            {
                let mut map = pending_reader.lock().unwrap();
                stdout_closed_reader.store(true, Ordering::SeqCst);
                for (_, sender) in map.drain() {
                    let _ = sender.sender.send(Err(stdout_closed_error()));
                }
            }
            // Wake watermark waiters so they recheck instead of sleeping out
            // their full timeout against a dead child; no response arrived,
            // so the seq is NOT bumped and `await_response_after`'s timeout
            // remains the backstop.
            notify_reader.notify_waiters();
        }));

        // Stderr drain task: ring-buffer recent lines, flag auth-error
        // patterns, and append every raw line to the per-agent capture file
        // when configured. NOT abort-on-drop (monorepo#3570): the drain runs
        // to stderr EOF so the dying words a crashing child writes while the
        // terminal-failure teardown drops the connection are still captured.
        // Reads bytes + lossy-decodes so one invalid-UTF-8 blob cannot kill
        // capture for the rest of the child's life. At EOF it finishes the
        // sink (drain backlog + flush) and then flips the settled watch.
        let (settled_tx, stderr_settled) = watch::channel(stderr.is_none());
        let stderr_captured = Arc::new(AtomicBool::new(false));
        if let Some(stderr) = stderr {
            let stderr_buf_task = Arc::clone(&stderr_buf);
            let auth_flag = Arc::clone(&auth_error);
            let captured_flag = Arc::clone(&stderr_captured);
            let patterns: Vec<String> = hooks
                .auth_error_patterns
                .iter()
                .map(|p| p.to_lowercase())
                .collect();
            let mut log_sink = hooks.stderr_log_dir.map(StderrLogSink::new);
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr);
                let mut buf = Vec::new();
                loop {
                    buf.clear();
                    match reader.read_until(b'\n', &mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                    if buf.last() == Some(&b'\n') {
                        buf.pop();
                        if buf.last() == Some(&b'\r') {
                            buf.pop();
                        }
                    }
                    let line = String::from_utf8_lossy(&buf);
                    if let Some(sink) = log_sink.as_mut() {
                        if sink.send_line(&line) {
                            captured_flag.store(true, Ordering::SeqCst);
                        }
                    }
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if !patterns.is_empty() {
                        let lower = trimmed.to_lowercase();
                        if patterns.iter().any(|p| lower.contains(p)) {
                            auth_flag.store(true, Ordering::SeqCst);
                        }
                    }
                    stderr_buf_task.lock().unwrap().push(trimmed.to_string());
                }
                if let Some(sink) = log_sink.take() {
                    sink.finish().await;
                }
                let _ = settled_tx.send(true);
            });
        }

        Self {
            review_monitoring,
            callback_routes: Arc::new(CallbackToolRoutes::default()),
            codex_sandboxes: Mutex::new(HashMap::new()),
            writer_tx,
            write_fences,
            pending,
            stdout_closed,
            config_options,
            session_titles,
            title_controls,
            prompt_pending,
            next_id: AtomicI64::new(1),
            response_seq,
            response_notify,
            client_request_seq,
            stderr: stderr_buf,
            auth_error,
            stderr_settled,
            stderr_captured,
            tasks,
            #[cfg(any(test, feature = "test-hooks"))]
            admission_deadline: Mutex::new(None),
        }
    }

    /// Test-only: prompt admissions on this connection run out when
    /// `deadline` is expired instead of after [`PROMPT_ADMISSION_TIMEOUT`].
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_admission_deadline(&self, deadline: AdmissionDeadline) {
        *self.admission_deadline.lock().unwrap() = Some(deadline);
    }

    /// `admission` within its budget: `None` once the budget runs out.
    async fn admission_within<T>(&self, admission: impl Future<Output = T>) -> Option<T> {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let deadline = self.admission_deadline.lock().unwrap().clone();
            if let Some(deadline) = deadline {
                return tokio::select! {
                    biased;
                    outcome = admission => Some(outcome),
                    () = deadline.expired() => None,
                };
            }
        }
        tokio::time::timeout(PROMPT_ADMISSION_TIMEOUT, admission)
            .await
            .ok()
    }

    /// Historical callback attribution belonging only to this connection.
    #[must_use]
    pub fn callback_tool_routes(&self) -> Arc<CallbackToolRoutes> {
        Arc::clone(&self.callback_routes)
    }

    pub(crate) async fn request_callback(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        cancelled: impl Future<Output = ()>,
    ) -> CallbackRequestOutcome {
        let deadline = tokio::time::sleep(timeout);
        tokio::pin!(deadline, cancelled);
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.pending.lock().unwrap();
            if self.stdout_closed.load(Ordering::SeqCst) {
                return CallbackRequestOutcome::NotSent(CallbackFailure::Connection(
                    AcpError::Rpc(stdout_closed_error()),
                ));
            }
            pending.insert(
                id,
                PendingRequest {
                    sender: tx,
                    session_id: params
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                },
            );
        }
        let mut guard = CallbackPendingGuard {
            connection: self,
            id,
            queued: false,
            completed: false,
        };
        let line = match encode_message(Some(id), method, &params) {
            Ok(line) => line,
            Err(error) => {
                return CallbackRequestOutcome::NotSent(CallbackFailure::Connection(error))
            }
        };
        // Reserving is cancellation-safe. The queued flag and send occur in the
        // same poll, with no await between them; NotSent therefore means no send.
        let permit = tokio::select! {
            biased;
            () = &mut cancelled => return CallbackRequestOutcome::NotSent(CallbackFailure::Cancelled),
            () = &mut deadline => return CallbackRequestOutcome::NotSent(CallbackFailure::Deadline),
            permit = self.writer_tx.reserve() => match permit {
                Ok(permit) => permit,
                Err(_) => return CallbackRequestOutcome::NotSent(CallbackFailure::Connection(AcpError::Transport("writer task closed".into()))),
            },
        };
        guard.queued = true;
        permit.send(line);
        tokio::select! {
            biased;
            () = &mut cancelled => CallbackRequestOutcome::Unknown(CallbackFailure::Cancelled),
            () = &mut deadline => CallbackRequestOutcome::Unknown(CallbackFailure::Deadline),
            response = rx => match response {
                Ok(Ok(value)) => {
                    guard.completed = true;
                    CallbackRequestOutcome::Response(value)
                }
                Ok(Err(error)) => CallbackRequestOutcome::Unknown(CallbackFailure::Connection(AcpError::Rpc(error))),
                Err(_) => CallbackRequestOutcome::Unknown(CallbackFailure::Connection(AcpError::Transport("response channel dropped".into()))),
            },
        }
    }

    /// Send a request and await its response with the default timeout (§6.4).
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Transport`] if the connection is closed or the write fails; [`AcpError::Rpc`] if the agent answers with a JSON-RPC error; [`AcpError::Timeout`] if no response arrives in time.
    pub async fn request(&self, method: &str, params: Value) -> AcpResult<Value> {
        self.request_timeout(method, params, DEFAULT_REQUEST_TIMEOUT)
            .await
    }

    /// Send a request and await its response with an explicit timeout.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Transport`] if the connection is closed or the write fails; [`AcpError::Rpc`] if the agent answers with a JSON-RPC error; [`AcpError::Timeout`] if no response arrives in time.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub async fn request_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> AcpResult<Value> {
        if method == "initialize" {
            self.review_monitoring.lock().unwrap().retire();
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        self.request_with_id(id, method, params, timeout, None)
            .await
    }

    /// [`Connection::request_timeout`] bound to a revocable write fence: the
    /// request is refused when `fence` is already set, and the writer drops
    /// it instead of writing it when `fence` is set while it waits in the
    /// outbound queue. Either way nothing reaches the agent and the caller
    /// gets an error (PROTOCOL §5.5b stop).
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Transport`] when the fence is already revoked,
    /// [`AcpError::Rpc`] when it is revoked before the write, and otherwise
    /// the errors of [`Connection::request_timeout`].
    pub async fn request_fenced(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        fence: Arc<AtomicBool>,
    ) -> AcpResult<Value> {
        if fence.load(Ordering::SeqCst) {
            return Err(AcpError::Transport(FENCED_WRITE_PRE_QUEUE_MSG.into()));
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        // The fence travels with the queued line: once enqueued only the
        // writer removes it (when it writes or withholds the line), so a
        // timeout, an error or a dropped caller can never leave the line
        // queued without its fence.
        self.request_with_id(id, method, params, timeout, Some(fence))
            .await
    }

    pub(crate) async fn initialize_recipient(
        &self,
        params: Value,
        timeout: Duration,
    ) -> AcpResult<(Value, Arc<crate::review_monitoring::Generation>)> {
        let generation = self.review_monitoring.lock().unwrap().begin();
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let response = self
            .request_with_id(id, "initialize", params, timeout, None)
            .await?;
        Ok((response, generation))
    }

    /// [`Connection::request_timeout`] that also tells the peer about an
    /// abandoned request: when the request times out, the notification
    /// `cancel(id)` yields (`(method, params)`, e.g. MCP's
    /// `notifications/cancelled { requestId, reason }`) is sent for the
    /// abandoned request id. The pending slot is already gone by then, so a
    /// late reply to that id is discarded rather than delivered. The cancel
    /// is best-effort and never waits: it is queued only if the writer has
    /// room right now (a full queue means the peer has stopped reading its
    /// stdin, and the timed-out caller must not block behind it). A cancel
    /// that is dropped or fails to send is logged, never surfaced — the
    /// timeout is the caller-facing outcome either way, on the timer's
    /// schedule.
    ///
    /// # Errors
    ///
    /// Same as [`Connection::request_timeout`].
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub async fn request_timeout_with_cancel(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        cancel: impl FnOnce(i64) -> (String, Value),
    ) -> AcpResult<Value> {
        if method == "initialize" {
            self.review_monitoring.lock().unwrap().retire();
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let result = self
            .request_with_id(id, method, params, timeout, None)
            .await;
        if matches!(result, Err(AcpError::Timeout(_))) {
            let (cancel_method, cancel_params) = cancel(id);
            if let Err(e) = self.try_notify(&cancel_method, &cancel_params) {
                tracing::debug!(
                    method,
                    id,
                    error = %e,
                    "cancel notification for timed-out request not sent"
                );
            }
        }
        result
    }

    /// [`Connection::notify`] that never waits for writer capacity: the line
    /// is queued if the outbound channel has room right now, else dropped.
    fn try_notify(&self, method: &str, params: &Value) -> AcpResult<()> {
        let line = encode_message(None, method, params)?;
        self.writer_tx.try_send(line).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => {
                AcpError::Transport("writer queue full".to_string())
            }
            mpsc::error::TrySendError::Closed(_) => {
                AcpError::Transport("writer task closed".to_string())
            }
        })
    }

    /// Non-blocking [`Self::notify`]: returns `Ok(true)` if queued on the
    /// writer channel immediately, `Ok(false)` if the bounded writer queue is
    /// full (for example, a wedged provider stdin pipe), or `Err` on encoding
    /// failure or a closed writer task.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Json`] if serialization fails or
    /// [`AcpError::Transport`] if the writer task has closed.
    pub fn try_notify_if_room(&self, method: &str, params: &Value) -> AcpResult<bool> {
        let line = encode_message(None, method, params)?;
        match self.writer_tx.try_send(line) {
            Ok(()) => Ok(true),
            Err(mpsc::error::TrySendError::Full(_)) => Ok(false),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(AcpError::Transport("writer task closed".to_string()))
            }
        }
    }

    /// Send a JSON-RPC request and return its assigned id + response receiver
    /// without waiting for the reply. Used by long-lived stdio subscription
    /// requests (`subscriptions/listen`, `events/stream`) that correlate
    /// notifications by `_meta["io.modelcontextprotocol/subscriptionId"]` and
    /// later await a graceful completion response or cancel by id.
    ///
    /// Dropping the returned [`PendingCall`] removes the pending slot cleanly.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Rpc`] if stdout has already closed, [`AcpError::Json`]
    /// if serialization fails, or [`AcpError::Transport`] if the writer task closed.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    pub async fn start_request(&self, method: &str, params: Value) -> AcpResult<PendingCall> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.pending.lock().unwrap();
            if self.stdout_closed.load(Ordering::SeqCst) {
                return Err(AcpError::Rpc(stdout_closed_error()));
            }
            pending.insert(
                id,
                PendingRequest {
                    sender: tx,
                    session_id: params
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                },
            );
        }
        let guard = PendingEntryGuard {
            pending: Arc::clone(&self.pending),
            id,
        };
        let line = encode_message(Some(id), method, &params)?;
        if self.writer_tx.send(line).await.is_err() {
            return Err(AcpError::Transport("writer task closed".to_string()));
        }
        Ok(PendingCall {
            id,
            rx,
            _guard: guard,
        })
    }

    /// The request body shared by the `request_timeout*` entry points. The
    /// pending slot for `id` is dropped with the guard on return, so a caller
    /// that names the request to the peer afterwards does so with no slot
    /// left for a late reply to land in.
    async fn request_with_id(
        &self,
        id: i64,
        method: &str,
        params: Value,
        timeout: Duration,
        fence: Option<Arc<AtomicBool>>,
    ) -> AcpResult<Value> {
        let (tx, rx) = oneshot::channel();
        {
            // Under the lock the reader drains with: either the EOF drain
            // fails this entry, or the closed flag is already visible here.
            let mut pending = self.pending.lock().unwrap();
            if self.stdout_closed.load(Ordering::SeqCst) {
                return Err(AcpError::Rpc(stdout_closed_error()));
            }
            pending.insert(
                id,
                PendingRequest {
                    sender: tx,
                    session_id: params
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                },
            );
        }
        // Drop-guard cleanup: covers the error/timeout arms below AND the
        // caller dropping this future mid-flight (cancel-safety for the
        // pending map — see `PendingEntryGuard`).
        let _guard = PendingEntryGuard {
            pending: Arc::clone(&self.pending),
            id,
        };

        let line = encode_message(Some(id), method, &params)?;
        // Arm right before enqueueing. Until the line is queued the guard
        // disarms on every exit (closed writer, a dropped caller); after it
        // is queued the writer owns the fence entry.
        let mut armed = fence.map(|fence| {
            self.write_fences.arm(id, fence);
            FenceArmGuard {
                fences: &self.write_fences,
                id,
                armed: true,
            }
        });
        if self.writer_tx.send(line).await.is_err() {
            return Err(AcpError::Transport("writer task closed".to_string()));
        }
        if let Some(guard) = armed.as_mut() {
            guard.armed = false;
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(value))) => Ok(value),
            Ok(Ok(Err(err))) => Err(AcpError::Rpc(err)),
            Ok(Err(_)) => Err(AcpError::Transport("response channel dropped".to_string())),
            Err(_) => Err(AcpError::Timeout(method.to_string())),
        }
    }

    /// Latest advertised options for this session, observed in stdout order
    /// from both responses and `config_option_update` notifications. An explicit
    /// empty list clears previous capabilities; an omitted field preserves them.
    /// This only records metadata and never sends a control to a running turn.
    ///
    /// # Panics
    /// Panics if the internal metadata mutex is poisoned.
    pub fn session_config_options(&self, session_id: &str) -> Option<Value> {
        self.config_options.lock().unwrap().get(session_id).cloned()
    }

    /// Latest title observed in stdout order, with a per-session revision.
    /// An explicit null clears the title; omitted title fields leave it intact.
    pub fn session_title(&self, session_id: &str) -> Option<(u64, Option<String>)> {
        self.session_titles.borrow().get(session_id).cloned()
    }

    /// Consume only the matching setup-title echo while this guard is alive.
    /// Other notifications retain their normal routing and retry safeguards.
    ///
    /// # Errors
    /// Returns an error if another title control is active for this session.
    ///
    /// # Panics
    /// Panics if the title-control mutex is poisoned.
    pub fn session_title_control(
        &self,
        session_id: &str,
        title: &str,
    ) -> AcpResult<SessionTitleControl> {
        let mut controls = self.title_controls.lock().unwrap();
        if controls.contains_key(session_id) {
            return Err(AcpError::Protocol(
                "session title control already active".into(),
            ));
        }
        controls.insert(session_id.to_owned(), title.to_owned());
        Ok(SessionTitleControl {
            controls: Arc::clone(&self.title_controls),
            session_id: session_id.to_owned(),
        })
    }

    /// Wait for a fresh title echo. The caller must bound the whole operation.
    ///
    /// # Errors
    /// Returns a transport error if the adapter closes before confirming it.
    pub async fn wait_session_title(
        &self,
        session_id: &str,
        title: &str,
        after: u64,
    ) -> AcpResult<()> {
        let mut titles = self.session_titles.clone();
        loop {
            if titles
                .borrow_and_update()
                .get(session_id)
                .is_some_and(|(revision, current)| {
                    *revision > after && current.as_deref() == Some(title)
                })
            {
                return Ok(());
            }
            titles.changed().await.map_err(|_| {
                AcpError::Transport("adapter closed before session title confirmation".into())
            })?;
        }
    }

    /// Only `session::prompt_with_guidance` constructs these matched parameters.
    /// No public arbitrary-method or alternate-request admission entry exists.
    pub(crate) async fn request_prompt_with_admission(
        &self,
        base_params: Value,
        enriched_params: Value,
        admission: Box<dyn AcpPromptAdmission>,
        timeout: Duration,
    ) -> AcpResult<Value> {
        self.request_admitted_prompt(Some(base_params), enriched_params, admission, timeout)
            .await
    }

    /// The entire prompt requires original admission. There is no ordinary
    /// fallback payload to send after refusal, timeout or failed preparation.
    pub(crate) async fn request_required_prompt(
        &self,
        params: Value,
        admission: Box<dyn AcpPromptAdmission>,
        timeout: Duration,
    ) -> AcpResult<Value> {
        self.request_admitted_prompt(None, params, admission, timeout)
            .await
    }

    async fn request_admitted_prompt(
        &self,
        base_params: Option<Value>,
        enriched_params: Value,
        admission: Box<dyn AcpPromptAdmission>,
        timeout: Duration,
    ) -> AcpResult<Value> {
        let required = base_params.is_none();
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, mut rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(
            id,
            PendingRequest {
                sender: tx,
                session_id: enriched_params
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            },
        );
        let state = self.prompt_pending.lock().unwrap().insert(id);
        let _guard = PromptPendingGuard {
            original: PendingEntryGuard {
                pending: Arc::clone(&self.pending),
                id,
            },
            prompts: &self.prompt_pending,
            state: Arc::clone(&state),
        };
        if state.load(Ordering::SeqCst) != PROMPT_OPEN {
            return Err(AcpError::Transport("agent stdout closed".into()));
        }
        let base = base_params
            .as_ref()
            .map(|params| encode_message(Some(id), "session/prompt", params))
            .transpose()?;
        let enriched = encode_message(Some(id), "session/prompt", &enriched_params)?;
        let permit = tokio::select! {
            biased;
            response = &mut rx => return prompt_response(response),
            permit = self.writer_tx.clone().reserve_owned() => {
                permit.map_err(|_| AcpError::Transport("writer task closed".into()))?
            }
        };
        let boundary = AcpPromptBoundary(
            Arc::new(()),
            enriched_params
                .get("sessionId")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .map(|session_id| PromptDestination {
                    writer: self.writer_tx.clone(),
                    session_id,
                    params: enriched_params,
                }),
        );
        let mut slot = PromptSlot {
            permit: Some(permit),
            base,
            enriched: Some(enriched),
            queued: false,
        };
        // Construction, polling and cleanup may execute opaque owner code, so
        // all occur outside the consuming action. The packet only borrows slot.
        {
            let packet = PreparedAcpPromptTransfer {
                original: &boundary,
                state: &state,
                writer: &self.writer_tx,
                slot: &mut slot,
            };
            let future = catch_unwind(AssertUnwindSafe(|| admission.admit(&boundary, packet)));
            if let Ok(future) = future {
                let future = CaughtPromptAdmission {
                    future: Some(future),
                    state: &state,
                };
                let outcome = tokio::select! {
                    biased;
                    response = &mut rx => return prompt_response(response),
                    () = self.writer_tx.closed() => {
                        return Err(AcpError::Transport("writer task closed".into()));
                    }
                    outcome = self.admission_within(future) => outcome,
                };
                if let Some(Some(AcpPromptAdmissionOutcome::Transferred(receipt))) = outcome {
                    // A foreign claim is never authority. Slot consumption below
                    // remains factual even after a bad receipt or policy panic.
                    let _original_receipt = Arc::ptr_eq(&boundary.0, &receipt.0);
                }
            }
        }
        if !slot.queued {
            match rx.try_recv() {
                Ok(response) => return prompt_response(Ok(response)),
                Err(oneshot::error::TryRecvError::Closed) => {
                    return Err(AcpError::Transport("response channel dropped".into()));
                }
                Err(oneshot::error::TryRecvError::Empty) => {}
            }
            if required {
                return Err(AcpError::Transport(
                    "required prompt admission refused".into(),
                ));
            }
            let packet = PreparedAcpPromptTransfer {
                original: &boundary,
                state: &state,
                writer: &self.writer_tx,
                slot: &mut slot,
            };
            // Reader retirement precedes dispatch/drain. A retired transfer
            // keeps the original receiver's exact result if it has not arrived yet.
            if !matches!(
                packet.transfer(&boundary, PromptVariant::Base),
                AcpPromptAdmissionOutcome::Transferred(_)
            ) && state.load(Ordering::SeqCst) != PROMPT_RETIRED
            {
                return Err(AcpError::Transport(
                    "original prompt transfer closed".into(),
                ));
            }
        }
        drop(slot);
        // Same post-send response timeout as request_with_id. Optional admission
        // never spends this budget; the session's outer idle loop is unchanged.
        match tokio::time::timeout(timeout, rx).await {
            Ok(response) => prompt_response(response),
            Err(_) => Err(AcpError::Timeout("session/prompt".into())),
        }
    }

    /// Number of in-flight request correlation entries (test observability
    /// for the pending-map cancel-safety guarantee).
    #[cfg(test)]
    pub(crate) fn pending_len(&self) -> usize {
        self.pending.lock().unwrap().len()
    }

    /// Current response watermark: the number of response lines the reader
    /// has dispatched so far. The counter is bumped for EVERY response line
    /// (a message with an `id` and no `method`) before the pending-map
    /// lookup, so it also counts responses to abandoned requests whose
    /// pending entry the drop-guard already removed. Client-side transport
    /// bookkeeping only — nothing changes on the wire.
    pub fn response_seq(&self) -> u64 {
        self.response_seq.load(Ordering::SeqCst)
    }

    /// Current agent→client request watermark: the number of agent-initiated
    /// requests (`fs/*`, `terminal/*`, `session/request_permission`, …) the
    /// reader has forwarded to the client-served handler so far. Bumped
    /// BEFORE the forward, so a caller comparing watermarks across a
    /// `session/prompt` attempt sees every request that may have
    /// side-effected (file writes, terminal commands) even if its handler is
    /// still running. Client-side transport bookkeeping only.
    pub fn client_request_seq(&self) -> u64 {
        self.client_request_seq.load(Ordering::SeqCst)
    }

    /// Wait until the response watermark advances past `since` (i.e.
    /// `response_seq() > since`), returning `true` when it does and `false`
    /// on timeout. Lets a caller that abandoned a request (dropped its
    /// future) wait — bounded — for the straggling response to actually
    /// arrive. Cancel-safe: dropping this future mid-wait mutates nothing.
    pub async fn await_response_after(&self, since: u64, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            // Arm the waiter BEFORE the recheck so a bump+notify landing
            // between the load and the await cannot be missed.
            let notified = self.response_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.response_seq.load(Ordering::SeqCst) > since {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.response_seq.load(Ordering::SeqCst) > since;
            }
        }
    }

    /// Whether any request correlation entries are still in flight (their
    /// futures are live and awaiting a response).
    #[cfg(test)]
    pub(crate) fn has_pending_requests(&self) -> bool {
        !self.pending.lock().unwrap().is_empty()
    }

    /// Send a notification (no id, no response).
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Transport`] if the connection is closed or the write fails.
    pub async fn notify(&self, method: &str, params: Value) -> AcpResult<()> {
        let line = encode_message(None, method, &params)?;
        self.writer_tx
            .send(line)
            .await
            .map_err(|_| AcpError::Transport("writer task closed".to_string()))
    }

    /// Send a successful response to an agent→client request.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Transport`] if the connection is closed or the write fails.
    pub async fn respond_result(&self, id: Value, result: Value) -> AcpResult<()> {
        let msg = serde_json::json!({ "jsonrpc": "2.0", "id": id, "result": result });
        let line = format!("{}\n", serde_json::to_string(&msg)?);
        self.writer_tx
            .send(line)
            .await
            .map_err(|_| AcpError::Transport("writer task closed".to_string()))
    }

    /// Send an error response to an agent→client request.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Transport`] if the connection is closed or the write fails.
    pub async fn respond_error(&self, id: Value, error: JsonRpcError) -> AcpResult<()> {
        let msg = serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": error.code, "message": error.message, "data": error.data },
        });
        let line = format!("{}\n", serde_json::to_string(&msg)?);
        self.writer_tx
            .send(line)
            .await
            .map_err(|_| AcpError::Transport("writer task closed".to_string()))
    }

    /// Recent stderr lines captured from the agent (newest last).
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub fn recent_stderr(&self) -> Vec<String> {
        self.stderr.lock().unwrap().recent()
    }

    /// Whether a configured auth-error pattern has been seen on stderr.
    pub(crate) fn auth_error_detected(&self) -> bool {
        self.auth_error.load(Ordering::SeqCst)
    }

    /// Cheap transport liveness probe: `false` once the writer task has
    /// exited (its exit drops `writer_rx`, closing the channel) — e.g. after
    /// a broken-pipe write to a dead child's stdin. NOTE this signal is lazy:
    /// the writer only notices the dead pipe on its NEXT write, so a child
    /// that died with no traffic since still reports `true` here — pair with
    /// `Child::try_wait` for a strong dead-child check (monorepo#764).
    pub fn is_alive(&self) -> bool {
        !self.writer_tx.is_closed()
    }

    /// Wait — bounded by `timeout` — until the stderr drain has hit EOF and
    /// the capture sink has flushed to disk (monorepo#3570). Returns `true`
    /// when settled (immediately when the connection had no stderr pipe),
    /// `false` on timeout. Callers about to log "stderr captured at <path>"
    /// after killing the child should await this first so the claim is true.
    pub async fn await_stderr_settled(&self, timeout: Duration) -> bool {
        let mut rx = self.stderr_settled.clone();
        tokio::time::timeout(timeout, rx.wait_for(|settled| *settled))
            .await
            .is_ok_and(|r| r.is_ok())
    }

    /// Whether THIS connection's child wrote at least one stderr line that
    /// the capture sink accepted (monorepo#3570). Distinguishes a fresh
    /// capture from stale daily files an earlier child left in the same
    /// per-agent dir, so the "stderr captured at <dir>" WARN never points at
    /// a directory this child contributed nothing to.
    pub fn stderr_captured(&self) -> bool {
        self.stderr_captured.load(Ordering::SeqCst)
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.review_monitoring.lock().unwrap().close();
        // Aborts the writer/reader tasks only; the stderr drain task is
        // deliberately not owned here — it runs to stderr EOF so the child's
        // dying words reach the capture file (monorepo#3570).
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Serialize a JSON-RPC request/notification frame with a trailing newline.
fn encode_message(id: Option<i64>, method: &str, params: &Value) -> AcpResult<String> {
    let msg = match id {
        Some(id) => serde_json::json!({
            "jsonrpc": "2.0", "id": id, "method": method, "params": params,
        }),
        None => serde_json::json!({
            "jsonrpc": "2.0", "method": method, "params": params,
        }),
    };
    Ok(format!("{}\n", serde_json::to_string(&msg)?))
}

#[cfg(test)]
mod prompt_transfer_tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::AtomicUsize;

    // Explicit neutral authority fixtures, not repository/Store/P validation.
    #[derive(Clone, Copy)]
    enum Mode {
        Accept,
        Refuse,
        ConstructorPanic,
        PollPanic,
        Hang,
        ForeignBoundary,
        ForeignReceipt,
        AfterPanic,
        AfterHang,
        AfterBadReceipt,
        DropPanic,
        Hold,
    }

    struct Observation {
        calls: AtomicUsize,
        polls: AtomicUsize,
        future_drops: AtomicUsize,
        owner_drops: AtomicUsize,
        currency: AtomicBool,
        boundaries: Mutex<Vec<Arc<()>>>,
        hold: intentd_test_support::PausePoint,
    }

    impl Default for Observation {
        fn default() -> Self {
            Self {
                calls: AtomicUsize::default(),
                polls: AtomicUsize::default(),
                future_drops: AtomicUsize::default(),
                owner_drops: AtomicUsize::default(),
                currency: AtomicBool::default(),
                boundaries: Mutex::default(),
                hold: intentd_test_support::PausePoint::unshared("prompt admission hold"),
            }
        }
    }

    struct Policy {
        mode: Mode,
        seen: Arc<Observation>,
    }

    struct FutureDrop {
        seen: Arc<Observation>,
        panic: bool,
    }
    impl Drop for FutureDrop {
        fn drop(&mut self) {
            self.seen.future_drops.fetch_add(1, Ordering::SeqCst);
            assert!(!self.panic, "injected future cleanup panic");
        }
    }
    impl Drop for Policy {
        fn drop(&mut self) {
            self.seen.owner_drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl AcpPromptAdmission for Policy {
        fn admit<'a>(
            &'a self,
            original: &'a AcpPromptBoundary,
            packet: PreparedAcpPromptTransfer<'a>,
        ) -> intent_core::BoxFuture<'a, AcpPromptAdmissionOutcome> {
            self.seen.calls.fetch_add(1, Ordering::SeqCst);
            self.seen
                .boundaries
                .lock()
                .unwrap()
                .push(Arc::clone(&original.0));
            assert!(
                !matches!(self.mode, Mode::ConstructorPanic),
                "injected constructor panic"
            );
            let cleanup = FutureDrop {
                seen: Arc::clone(&self.seen),
                panic: matches!(self.mode, Mode::DropPanic),
            };
            Box::pin(async move {
                let _cleanup = cleanup;
                self.seen.polls.fetch_add(1, Ordering::SeqCst);
                match self.mode {
                    Mode::Refuse | Mode::DropPanic => AcpPromptAdmissionOutcome::OmitOptional,
                    Mode::PollPanic => panic!("injected poll panic"),
                    Mode::Hang => std::future::pending().await,
                    Mode::ForeignBoundary => packet.transfer(
                        &AcpPromptBoundary(Arc::new(()), None),
                        PromptVariant::WithGuidance,
                    ),
                    Mode::ForeignReceipt => {
                        AcpPromptAdmissionOutcome::Transferred(AcpPromptReceipt(Arc::new(())))
                    }
                    Mode::AfterPanic => {
                        let _ = packet.transfer(original, PromptVariant::WithGuidance);
                        panic!("injected panic after actual queue transfer");
                    }
                    Mode::AfterHang => {
                        let _ = packet.transfer(original, PromptVariant::WithGuidance);
                        std::future::pending().await
                    }
                    Mode::AfterBadReceipt => {
                        let _ = packet.transfer(original, PromptVariant::WithGuidance);
                        AcpPromptAdmissionOutcome::Transferred(AcpPromptReceipt(Arc::new(())))
                    }
                    Mode::Hold => {
                        self.seen.hold.pause().await;
                        let variant = if self.seen.currency.load(Ordering::SeqCst) {
                            PromptVariant::WithGuidance
                        } else {
                            PromptVariant::Base
                        };
                        packet.transfer(original, variant)
                    }
                    Mode::Accept | Mode::ConstructorPanic => {
                        let variant = if self.seen.currency.load(Ordering::SeqCst) {
                            PromptVariant::WithGuidance
                        } else {
                            PromptVariant::Base
                        };
                        packet.transfer(original, variant)
                    }
                }
            })
        }
    }

    fn policy(mode: Mode) -> (Box<dyn AcpPromptAdmission>, Arc<Observation>) {
        let seen = Arc::new(Observation::default());
        seen.currency.store(true, Ordering::SeqCst);
        (
            Box::new(Policy {
                mode,
                seen: Arc::clone(&seen),
            }),
            seen,
        )
    }

    fn fixture() -> (
        Connection,
        BufReader<tokio::io::DuplexStream>,
        tokio::io::DuplexStream,
    ) {
        let (input, output) = tokio::io::duplex(4096);
        let (reply, read) = tokio::io::duplex(4096);
        let conn = Connection::new(input, read, None, ConnectionHooks::default());
        (conn, BufReader::new(output), reply)
    }

    fn request(
        conn: &Connection,
        admission: Box<dyn AcpPromptAdmission>,
        timeout: Duration,
    ) -> impl Future<Output = AcpResult<Value>> + '_ {
        conn.request_prompt_with_admission(
            json!({"sessionId":"same-public-session","prompt":[{"type":"text","text":"original"}]}),
            json!({"sessionId":"same-public-session","prompt":[{"type":"text","text":"original"},{"type":"text","text":"optional"}]}),
            admission, timeout,
        )
    }

    async fn poll_pending<F: Future>(mut future: Pin<&mut F>) {
        std::future::poll_fn(|cx| {
            assert!(future.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }

    async fn read_frame<F: Future>(
        reader: &mut BufReader<tokio::io::DuplexStream>,
        mut future: Pin<&mut F>,
    ) -> Value {
        let mut line = String::new();
        tokio::select! {
            biased;
            read = reader.read_line(&mut line) => { assert!(read.unwrap() > 0); }
            _ = &mut future => panic!("request settled before the test replied"),
            () = tokio::time::sleep(Duration::from_secs(3)) => panic!("no outbound frame"),
        }
        serde_json::from_str(&line).unwrap()
    }

    async fn reply(writer: &mut tokio::io::DuplexStream, id: &Value) {
        writer
            .write_all(
                format!(
                    "{}\n",
                    json!({"jsonrpc":"2.0","id":id,"result":{"originalResult":true}})
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    }

    async fn no_frame(reader: &mut BufReader<tokio::io::DuplexStream>) {
        let mut extra = String::new();
        assert!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_millis(30)),
                reader.read_line(&mut extra)
            )
            .await
            .is_err(),
            "unexpected frame: {extra}"
        );
    }

    async fn until(mut predicate: impl FnMut() -> bool) {
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(3)),
            async {
                while !predicate() {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .unwrap();
    }

    fn reserve_all(conn: &Connection) -> Vec<mpsc::OwnedPermit<String>> {
        (0..WRITER_CHANNEL_CAPACITY)
            .map(|_| conn.writer_tx.clone().try_reserve_owned().unwrap())
            .collect()
    }

    fn required_request(
        conn: &Connection,
        admission: Box<dyn AcpPromptAdmission>,
    ) -> impl Future<Output = AcpResult<Value>> + '_ {
        conn.request_required_prompt(
            json!({"sessionId":"same-public-session","prompt":[{"type":"text","text":"private monitor wake"}]}),
            admission,
            Duration::from_secs(2),
        )
    }

    #[tokio::test]
    async fn required_prompt_refusal_never_falls_back_or_accepts_foreign_receipts() {
        for mode in [
            Mode::Refuse,
            Mode::ConstructorPanic,
            Mode::PollPanic,
            Mode::ForeignBoundary,
            Mode::ForeignReceipt,
            Mode::DropPanic,
            Mode::Hang,
        ] {
            let (conn, mut reader, _writer) = fixture();
            let (admission, seen) = policy(mode);
            let result = required_request(&conn, admission).await;
            assert!(result.is_err());
            assert_eq!(seen.calls.load(Ordering::SeqCst), 1);
            assert_eq!(conn.pending_len(), 0);
            assert!(conn.prompt_pending.lock().unwrap().entries.is_empty());
            no_frame(&mut reader).await;
        }
    }

    #[tokio::test]
    async fn required_prompt_preserves_one_actual_transfer_despite_late_policy_failure() {
        for mode in [
            Mode::Accept,
            Mode::AfterPanic,
            Mode::AfterHang,
            Mode::AfterBadReceipt,
        ] {
            let (conn, mut reader, mut writer) = fixture();
            let (admission, seen) = policy(mode);
            let mut future = Box::pin(required_request(&conn, admission));
            let frame = read_frame(&mut reader, future.as_mut()).await;
            assert_eq!(frame["params"]["prompt"][0]["text"], "private monitor wake");
            assert_eq!(frame["params"]["prompt"].as_array().unwrap().len(), 1);
            reply(&mut writer, &frame["id"]).await;
            assert_eq!(future.await.unwrap(), json!({"originalResult":true}));
            assert_eq!(seen.calls.load(Ordering::SeqCst), 1);
            assert_eq!(conn.pending_len(), 0);
            no_frame(&mut reader).await;
        }
    }

    #[tokio::test]
    async fn required_prompt_cannot_downgrade_after_backpressure_or_admission_wait() {
        for held_policy in [false, true] {
            let (conn, mut reader, _writer) = fixture();
            let mut reserved = if held_policy {
                Vec::new()
            } else {
                reserve_all(&conn)
            };
            let (admission, seen) = policy(if held_policy {
                Mode::Hold
            } else {
                Mode::Accept
            });
            let mut future = Box::pin(required_request(&conn, admission));
            poll_pending(future.as_mut()).await;
            assert_eq!(seen.calls.load(Ordering::SeqCst), usize::from(held_policy));
            seen.currency.store(false, Ordering::SeqCst);
            if held_policy {
                seen.hold.release();
            } else {
                drop(reserved.pop());
            }
            assert!(future.await.is_err());
            assert_eq!(conn.pending_len(), 0);
            no_frame(&mut reader).await;
        }
    }

    #[tokio::test]
    async fn required_prompt_cancellation_before_reserved_slot_has_no_effect() {
        let (conn, mut reader, _writer) = fixture();
        let reserved = reserve_all(&conn);
        let (admission, seen) = policy(Mode::Accept);
        let mut future = Box::pin(required_request(&conn, admission));
        poll_pending(future.as_mut()).await;
        drop(future);
        drop(reserved);
        assert_eq!(seen.calls.load(Ordering::SeqCst), 0);
        assert_eq!(conn.pending_len(), 0);
        assert!(conn.prompt_pending.lock().unwrap().entries.is_empty());
        no_frame(&mut reader).await;
    }

    #[tokio::test]
    async fn prompt_variants_preserve_one_id_slot_result_and_post_effect_truth() {
        for mode in [
            Mode::Accept,
            Mode::Refuse,
            Mode::ConstructorPanic,
            Mode::PollPanic,
            Mode::ForeignBoundary,
            Mode::ForeignReceipt,
            Mode::AfterPanic,
            Mode::AfterHang,
            Mode::AfterBadReceipt,
            Mode::DropPanic,
        ] {
            let (conn, mut reader, mut writer) = fixture();
            let (admission, seen) = policy(mode);
            let mut future = Box::pin(request(&conn, admission, Duration::from_secs(2)));
            let frame = read_frame(&mut reader, future.as_mut()).await;
            assert_eq!(frame["id"], 1);
            assert_eq!(frame["method"], "session/prompt");
            assert_eq!(frame["params"]["prompt"][0]["text"], "original");
            let enriched = matches!(
                mode,
                Mode::Accept | Mode::AfterPanic | Mode::AfterHang | Mode::AfterBadReceipt
            );
            assert_eq!(
                frame["params"]["prompt"].as_array().unwrap().len(),
                if enriched { 2 } else { 1 }
            );
            assert_eq!(conn.pending_len(), 1);
            assert_eq!(conn.next_id.load(Ordering::SeqCst), 2);
            reply(&mut writer, &frame["id"]).await;
            assert_eq!(future.await.unwrap(), json!({"originalResult":true}));
            assert_eq!(seen.calls.load(Ordering::SeqCst), 1);
            assert_eq!(seen.owner_drops.load(Ordering::SeqCst), 1);
            assert_eq!(
                seen.future_drops.load(Ordering::SeqCst),
                usize::from(!matches!(mode, Mode::ConstructorPanic))
            );
            assert_eq!(conn.pending_len(), 0);
            assert!(conn.prompt_pending.lock().unwrap().entries.is_empty());
            no_frame(&mut reader).await;
        }
    }

    #[tokio::test]
    async fn prompt_backpressure_rechecks_optional_currency_using_original_slot() {
        let (conn, mut reader, mut writer) = fixture();
        let mut reserved = reserve_all(&conn);
        let (admission, seen) = policy(Mode::Accept);
        let mut future = Box::pin(request(&conn, admission, Duration::from_secs(2)));
        poll_pending(future.as_mut()).await;
        assert_eq!(conn.pending_len(), 1);
        assert_eq!(seen.calls.load(Ordering::SeqCst), 0);
        assert_eq!(conn.writer_tx.capacity(), 0);
        seen.currency.store(false, Ordering::SeqCst);
        drop(reserved.pop());
        let frame = read_frame(&mut reader, future.as_mut()).await;
        assert_eq!(frame["params"]["prompt"].as_array().unwrap().len(), 1);
        reply(&mut writer, &frame["id"]).await;
        assert!(future.await.is_ok());
        assert_eq!(conn.next_id.load(Ordering::SeqCst), 2);
        assert_eq!(seen.calls.load(Ordering::SeqCst), 1);
        assert_eq!(conn.writer_tx.capacity(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn prompt_optional_timeout_uses_base_without_spending_response_timeout() {
        let (conn, mut reader, mut writer) = fixture();
        let (admission, seen) = policy(Mode::Hang);
        let mut future = Box::pin(request(&conn, admission, Duration::from_millis(50)));
        poll_pending(future.as_mut()).await;
        tokio::time::advance(PROMPT_ADMISSION_TIMEOUT).await;
        let frame = read_frame(&mut reader, future.as_mut()).await;
        assert_eq!(frame["params"]["prompt"].as_array().unwrap().len(), 1);
        assert_eq!(seen.future_drops.load(Ordering::SeqCst), 1);
        reply(&mut writer, &frame["id"]).await;
        assert!(future.await.is_ok());
        assert_eq!(seen.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn prompt_cancellation_unpolled_queue_and_admission_leave_no_send() {
        for stage in 0..3 {
            let (conn, mut reader, _writer) = fixture();
            let reserved = if stage == 1 {
                reserve_all(&conn)
            } else {
                Vec::new()
            };
            let (admission, seen) = policy(Mode::Hold);
            let mut future = Box::pin(request(&conn, admission, Duration::from_secs(2)));
            if stage > 0 {
                poll_pending(future.as_mut()).await;
            }
            assert_eq!(conn.pending_len(), usize::from(stage > 0));
            drop(future);
            assert_eq!(conn.pending_len(), 0);
            assert!(conn.prompt_pending.lock().unwrap().entries.is_empty());
            assert_eq!(seen.owner_drops.load(Ordering::SeqCst), 1);
            assert_eq!(seen.calls.load(Ordering::SeqCst), usize::from(stage == 2));
            assert_eq!(
                seen.future_drops.load(Ordering::SeqCst),
                usize::from(stage == 2)
            );
            drop(reserved);
            no_frame(&mut reader).await;
        }
    }

    #[tokio::test]
    async fn prompt_stdout_close_and_writer_close_are_original_failures() {
        for close_writer in [false, true] {
            let (conn, reader, writer) = fixture();
            let (admission, seen) = policy(Mode::Hold);
            let mut future = Box::pin(request(&conn, admission, Duration::from_secs(2)));
            poll_pending(future.as_mut()).await;
            if close_writer {
                drop(reader);
                conn.notify("fixture", json!({})).await.unwrap();
                until(|| !conn.is_alive()).await;
            } else {
                drop(writer);
                until(|| conn.prompt_pending.lock().unwrap().closed).await;
            }
            assert!(future.await.is_err());
            assert_eq!(conn.pending_len(), 0);
            assert_eq!(seen.future_drops.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn prompt_response_timeout_late_reply_and_new_request_keep_correlation() {
        let (conn, mut reader, mut writer) = fixture();
        let (admission, _) = policy(Mode::AfterHang);
        let mut future = Box::pin(request(&conn, admission, Duration::from_millis(50)));
        let first = read_frame(&mut reader, future.as_mut()).await;
        tokio::time::advance(Duration::from_millis(51)).await;
        assert!(matches!(future.await, Err(AcpError::Timeout(_))));
        assert_eq!(conn.pending_len(), 0);
        let (admission, _) = policy(Mode::Accept);
        let mut next = Box::pin(request(&conn, admission, Duration::from_secs(2)));
        let second = read_frame(&mut reader, next.as_mut()).await;
        assert_eq!(second["id"], 2);
        reply(&mut writer, &first["id"]).await;
        assert!(conn.await_response_after(0, Duration::from_secs(2)).await);
        poll_pending(next.as_mut()).await;
        assert_eq!(conn.pending_len(), 1);
        reply(&mut writer, &second["id"]).await;
        assert!(next.await.is_ok());
        assert_eq!(conn.response_seq(), 2);
    }

    #[tokio::test]
    async fn prompt_cancel_after_transfer_preserves_effect_without_duplicate() {
        let (conn, mut reader, mut writer) = fixture();
        let (admission, seen) = policy(Mode::AfterHang);
        let mut future = Box::pin(request(&conn, admission, Duration::from_secs(2)));
        let frame = read_frame(&mut reader, future.as_mut()).await;
        drop(future);
        assert_eq!(conn.pending_len(), 0);
        assert_eq!(seen.future_drops.load(Ordering::SeqCst), 1);
        reply(&mut writer, &frame["id"]).await;
        assert!(conn.await_response_after(0, Duration::from_secs(2)).await);
        no_frame(&mut reader).await;
    }

    #[tokio::test]
    async fn prompt_equal_public_ids_on_other_connection_do_not_replace_boundary() {
        struct Foreign(AcpPromptBoundary);
        impl AcpPromptAdmission for Foreign {
            fn admit<'a>(
                &'a self,
                _: &'a AcpPromptBoundary,
                packet: PreparedAcpPromptTransfer<'a>,
            ) -> intent_core::BoxFuture<'a, AcpPromptAdmissionOutcome> {
                Box::pin(async move { packet.transfer(&self.0, PromptVariant::WithGuidance) })
            }
        }
        let (first, mut first_reader, mut first_writer) = fixture();
        let (second, mut second_reader, mut second_writer) = fixture();
        let (admission, seen) = policy(Mode::Hold);
        let mut first_request = Box::pin(request(&first, admission, Duration::from_secs(2)));
        poll_pending(first_request.as_mut()).await;
        let foreign = AcpPromptBoundary(Arc::clone(&seen.boundaries.lock().unwrap()[0]), None);
        let mut second_request = Box::pin(request(
            &second,
            Box::new(Foreign(foreign)),
            Duration::from_secs(2),
        ));
        let second_frame = read_frame(&mut second_reader, second_request.as_mut()).await;
        assert_eq!(second_frame["id"], 1);
        assert_eq!(
            second_frame["params"]["prompt"].as_array().unwrap().len(),
            1
        );
        reply(&mut second_writer, &second_frame["id"]).await;
        assert!(second_request.await.is_ok());
        assert_eq!(first.pending_len(), 1);
        seen.hold.release();
        let first_frame = read_frame(&mut first_reader, first_request.as_mut()).await;
        assert_eq!(first_frame["id"], second_frame["id"]);
        assert_eq!(
            first_frame["params"]["sessionId"],
            second_frame["params"]["sessionId"]
        );
        assert_eq!(first_frame["params"]["prompt"].as_array().unwrap().len(), 2);
        reply(&mut first_writer, &first_frame["id"]).await;
        assert!(first_request.await.is_ok());
    }

    #[tokio::test]
    async fn prompt_drained_original_pending_drops_unpolled_admission_without_send() {
        struct Drain {
            connection: Arc<Connection>,
            seen: Arc<Observation>,
        }
        impl AcpPromptAdmission for Drain {
            fn admit<'a>(
                &'a self,
                original: &'a AcpPromptBoundary,
                packet: PreparedAcpPromptTransfer<'a>,
            ) -> intent_core::BoxFuture<'a, AcpPromptAdmissionOutcome> {
                self.connection.prompt_pending.lock().unwrap().retire(1);
                self.connection
                    .pending
                    .lock()
                    .unwrap()
                    .remove(&1)
                    .unwrap()
                    .sender
                    .send(Err(JsonRpcError {
                        code: -32000,
                        message: "Authentication required".into(),
                        data: None,
                    }))
                    .unwrap();
                let cleanup = FutureDrop {
                    seen: Arc::clone(&self.seen),
                    panic: false,
                };
                Box::pin(async move {
                    let _cleanup = cleanup;
                    self.seen.polls.fetch_add(1, Ordering::SeqCst);
                    packet.transfer(original, PromptVariant::WithGuidance)
                })
            }
        }
        let (connection, mut reader, _writer) = fixture();
        let connection = Arc::new(connection);
        let seen = Arc::new(Observation::default());
        let admission = Box::new(Drain {
            connection: Arc::clone(&connection),
            seen: Arc::clone(&seen),
        });
        assert!(matches!(
            request(&connection, admission, Duration::from_secs(2)).await,
            Err(AcpError::Rpc(_))
        ));
        assert_eq!(seen.polls.load(Ordering::SeqCst), 0);
        assert_eq!(seen.future_drops.load(Ordering::SeqCst), 1);
        assert_eq!(connection.pending_len(), 0);
        no_frame(&mut reader).await;
    }
}

#[cfg(test)]
mod prompt_retirement_tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn prompt_retirement_before_sender_settlement_preserves_original_error() {
        struct Retire(Arc<Connection>);
        impl AcpPromptAdmission for Retire {
            fn admit<'a>(
                &'a self,
                _: &'a AcpPromptBoundary,
                _: PreparedAcpPromptTransfer<'a>,
            ) -> intent_core::BoxFuture<'a, AcpPromptAdmissionOutcome> {
                self.0.prompt_pending.lock().unwrap().retire(1);
                let sender = self.0.pending.lock().unwrap().remove(&1).unwrap();
                // Explicitly schedule the reader's retire-before-settle gap.
                tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    let _ = sender.sender.send(Err(JsonRpcError {
                        code: -123,
                        message: "original terminal error".into(),
                        data: Some(json!({"original":true})),
                    }));
                });
                Box::pin(async { AcpPromptAdmissionOutcome::OmitOptional })
            }
        }
        let (conn, mut reader, _writer) = super::watermark_tests::silent_connection();
        let conn = Arc::new(conn);
        let error = conn
            .request_prompt_with_admission(
                json!({}),
                json!({"optional":true}),
                Box::new(Retire(Arc::clone(&conn))),
                Duration::from_secs(2),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error,AcpError::Rpc(ref e) if e.code == -123 && e.data == Some(json!({"original":true})))
        );
        assert_eq!(conn.pending_len(), 0);
        let mut line = String::new();
        assert!(tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(30)),
            BufReader::new(&mut reader).read_line(&mut line)
        )
        .await
        .is_err());
    }
}

#[cfg(test)]
mod watermark_tests {
    use super::*;
    use serde_json::json;

    /// A duplex-backed `Connection` whose "agent" never responds on its own:
    /// the test holds both remote ends and writes response lines by hand.
    pub(super) fn silent_connection(
    ) -> (Connection, tokio::io::DuplexStream, tokio::io::DuplexStream) {
        let (c2a_client, c2a_agent) = tokio::io::duplex(4096);
        let (a2c_agent, a2c_client) = tokio::io::duplex(4096);
        let conn = Connection::new(c2a_client, a2c_client, None, ConnectionHooks::default());
        (conn, c2a_agent, a2c_agent)
    }

    /// The response to an abandoned request (future dropped, pending entry
    /// removed by the drop guard) still bumps the watermark — the bump
    /// happens before the pending-map lookup.
    #[tokio::test]
    async fn abandoned_request_response_still_bumps_watermark() {
        let (conn, _c2a_agent, mut a2c_agent) = silent_connection();
        assert_eq!(conn.response_seq(), 0);

        let mut fut =
            Box::pin(conn.request_timeout("session/prompt", json!({}), Duration::from_secs(60)));
        tokio::select! {
            _ = &mut fut => panic!("request must still be pending"),
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        drop(fut);
        assert!(!conn.has_pending_requests(), "drop guard removed the entry");

        // The straggling response for the abandoned id (first id is 1).
        a2c_agent
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n")
            .await
            .unwrap();
        a2c_agent.flush().await.unwrap();

        assert!(
            conn.await_response_after(0, Duration::from_secs(2)).await,
            "watermark advances for the abandoned request's response"
        );
        assert_eq!(conn.response_seq(), 1);
        assert!(!conn.has_pending_requests());
    }

    /// `await_response_after` resolves `true` when a later response lands and
    /// `false` on timeout when none does.
    #[tokio::test]
    async fn await_response_after_resolves_and_times_out() {
        let (conn, _c2a_agent, mut a2c_agent) = silent_connection();

        assert!(
            !conn
                .await_response_after(conn.response_seq(), Duration::from_millis(50))
                .await,
            "no response → false on timeout"
        );

        // Arm a waiter first, then land a response (an id with no pending
        // entry still counts — the bump precedes the lookup).
        let conn = Arc::new(conn);
        let waiter = {
            let conn = Arc::clone(&conn);
            tokio::spawn(async move { conn.await_response_after(0, Duration::from_secs(2)).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        a2c_agent
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":99,\"result\":null}\n")
            .await
            .unwrap();
        a2c_agent.flush().await.unwrap();
        assert!(waiter.await.unwrap(), "later response → true");
        assert_eq!(conn.response_seq(), 1);
    }

    /// `has_pending_requests` tracks the in-flight vs settled state of the
    /// correlation map.
    #[tokio::test]
    async fn has_pending_requests_reflects_in_flight_state() {
        let (conn, _c2a_agent, mut a2c_agent) = silent_connection();
        assert!(!conn.has_pending_requests(), "fresh connection: none");

        let mut fut =
            Box::pin(conn.request_timeout("session/ping", json!({}), Duration::from_secs(60)));
        tokio::select! {
            _ = &mut fut => panic!("request must still be pending"),
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        assert!(conn.has_pending_requests(), "in-flight request: pending");

        a2c_agent
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n")
            .await
            .unwrap();
        a2c_agent.flush().await.unwrap();
        fut.await.expect("request resolves");
        assert!(!conn.has_pending_requests(), "settled request: none");
    }

    /// Agent→client requests bump the client-request watermark; responses
    /// and notifications do not. The bump happens even with no request sink
    /// wired (`ConnectionHooks::default()`), so the watermark is trustworthy
    /// regardless of handler wiring.
    #[tokio::test]
    async fn client_request_seq_counts_only_agent_requests() {
        let (conn, _c2a_agent, mut a2c_agent) = silent_connection();
        assert_eq!(conn.client_request_seq(), 0);

        // A notification (method, no id) does NOT bump it.
        a2c_agent
            .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{}}\n")
            .await
            .unwrap();
        // A response (id, no method) does NOT bump it.
        a2c_agent
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":42,\"result\":{}}\n")
            .await
            .unwrap();
        // Agent→client requests (id + method) DO bump it.
        a2c_agent
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"fs/write_text_file\",\"params\":{}}\n",
            )
            .await
            .unwrap();
        a2c_agent
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":8,\"method\":\"terminal/create\",\"params\":{}}\n",
            )
            .await
            .unwrap();
        a2c_agent.flush().await.unwrap();

        // Wait for the reader to process all four lines (the response line
        // bumps the response watermark, giving us an ordering fence past
        // line 2; poll briefly for the request lines behind it).
        assert!(conn.await_response_after(0, Duration::from_secs(2)).await);
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(2));
        while conn.client_request_seq() < 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(conn.client_request_seq(), 2, "exactly the two requests");
        assert_eq!(
            conn.response_seq(),
            1,
            "response watermark untouched by requests"
        );
    }
}

#[cfg(test)]
mod cancel_on_timeout_tests {
    use super::watermark_tests::silent_connection;
    use super::*;
    use serde_json::json;

    fn cancelled(id: i64) -> (String, Value) {
        (
            "notifications/cancelled".to_string(),
            json!({ "requestId": id, "reason": "test" }),
        )
    }

    async fn read_json(reader: &mut BufReader<tokio::io::DuplexStream>) -> Value {
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        serde_json::from_str(&line).unwrap()
    }

    /// A timed-out request is followed on the wire by the cancel notification
    /// naming its id, sent once the pending slot is gone.
    #[tokio::test]
    async fn timed_out_request_sends_cancel_for_its_id() {
        let (conn, c2a_agent, _a2c_agent) = silent_connection();
        let err = conn
            .request_timeout_with_cancel(
                "tools/call",
                json!({ "name": "slow" }),
                Duration::from_millis(50),
                cancelled,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, AcpError::Timeout(_)), "got: {err}");
        assert!(!conn.has_pending_requests(), "slot dropped on timeout");

        let mut reader = BufReader::new(c2a_agent);
        let request = read_json(&mut reader).await;
        assert_eq!(request["method"], json!("tools/call"));
        let id = request["id"].as_i64().unwrap();
        let cancel = read_json(&mut reader).await;
        assert_eq!(cancel["method"], json!("notifications/cancelled"));
        assert!(cancel.get("id").is_none(), "notification: {cancel}");
        assert_eq!(cancel["params"]["requestId"], json!(id));
        assert_eq!(cancel["params"]["reason"], json!("test"));
    }

    /// A peer that has stopped reading its stdin with the writer queue full
    /// must not hold the timed-out caller hostage: the cancel is dropped and
    /// the request returns `Timeout` on the timer's schedule.
    ///
    /// Paused time: the clock only advances when the runtime is idle, so the
    /// 20ms settle below always fires before the request's 200ms timer no
    /// matter how the host schedules the test, and the 2s guard measures the
    /// wedged send by advancing past it rather than by waiting it out.
    #[tokio::test(start_paused = true)]
    async fn timed_out_request_with_full_writer_queue_still_returns_on_time() {
        let (conn, _c2a_agent_unread, _a2c_agent) = silent_connection();
        let mut fut = Box::pin(conn.request_timeout_with_cancel(
            "tools/call",
            json!({}),
            Duration::from_millis(200),
            cancelled,
        ));
        // Let the request line reach the writer before the flood.
        tokio::select! {
            _ = &mut fut => panic!("request must still be pending"),
            () = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
        // Wedge the writer: one line larger than the duplex buffer (which the
        // peer never drains) parks it mid-write, then the bounded channel
        // behind it is filled to capacity. Top off after yielding, since the
        // writer takes one item off the channel before it parks.
        let noise = json!({ "pad": "x".repeat(8192) });
        for _ in 0..8 {
            loop {
                match conn.try_notify("noise", &noise) {
                    Ok(()) => {}
                    Err(AcpError::Transport(msg)) => {
                        assert_eq!(msg, "writer queue full");
                        break;
                    }
                    Err(e) => panic!("unexpected: {e}"),
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            if conn.writer_tx.capacity() == 0 {
                break;
            }
        }
        assert_eq!(conn.writer_tx.capacity(), 0, "writer queue wedged full");

        let outcome = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            fut,
        )
        .await;
        let err = outcome
            .expect("timed-out call returned within budget")
            .unwrap_err();
        assert!(matches!(err, AcpError::Timeout(_)), "got: {err}");
        assert!(!conn.has_pending_requests(), "slot dropped on timeout");
    }

    /// A request settled by the peer (here with a JSON-RPC error) sends no
    /// cancel: only the request itself is on the wire.
    #[tokio::test]
    async fn answered_request_sends_no_cancel() {
        let (conn, c2a_agent, mut a2c_agent) = silent_connection();
        let mut fut = Box::pin(conn.request_timeout_with_cancel(
            "tools/call",
            json!({}),
            Duration::from_secs(60),
            cancelled,
        ));
        tokio::select! {
            _ = &mut fut => panic!("request must still be pending"),
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        a2c_agent
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32602,\"message\":\"nope\"}}\n")
            .await
            .unwrap();
        a2c_agent.flush().await.unwrap();
        let err = fut.await.unwrap_err();
        assert!(matches!(err, AcpError::Rpc(_)), "got: {err}");

        let mut reader = BufReader::new(c2a_agent);
        let request = read_json(&mut reader).await;
        assert_eq!(request["id"], json!(1));
        let mut extra = String::new();
        let quiet = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(100)),
            reader.read_line(&mut extra),
        )
        .await
        .is_err();
        assert!(quiet, "unexpected line after the request: {extra}");
    }
}

#[cfg(test)]
mod worker_routing_tests {
    use super::*;
    use serde_json::json;

    async fn write_line(agent: &mut tokio::io::DuplexStream, value: &Value) {
        let mut line = serde_json::to_vec(value).unwrap();
        line.push(b'\n');
        agent.write_all(&line).await.unwrap();
        agent.flush().await.unwrap();
    }

    fn update(update: Value) -> Value {
        let mut frame = json!({ "jsonrpc": "2.0", "method": "session/update",
                                "params": { "sessionId": "s-1" } });
        frame["params"]["update"] = update;
        frame
    }

    /// PROTOCOL §5.5b: with a worker sink wired, worker reports reach only the
    /// sink, metadata-only markers reach nothing, and everything else (a mixed
    /// marker included) still reaches the turn router in order.
    #[tokio::test]
    async fn reader_diverts_worker_reports_and_markers_from_the_turn_router() {
        let (c2a_client, _c2a_agent) = tokio::io::duplex(4096);
        let (mut a2c_agent, a2c_client) = tokio::io::duplex(4096);
        let (note_tx, mut note_rx) = mpsc::unbounded_channel();
        let (worker_tx, mut worker_rx) = mpsc::unbounded_channel();
        let conn = Connection::new(
            c2a_client,
            a2c_client,
            None,
            ConnectionHooks {
                notifications: Some(note_tx),
                workers: Some(worker_tx),
                ..ConnectionHooks::default()
            },
        );
        let marker_meta =
            json!({ "jetbrains": { "air": { "asyncTasks": { "backgrounded": true } } } });
        write_line(&mut a2c_agent, &update(json!({ "sessionUpdate": "async_task_spawned", "asyncTaskId": "t-1", "taskType": "shell" }))).await;
        write_line(&mut a2c_agent, &update(json!({ "sessionUpdate": "tool_call_update", "toolCallId": "c-1", "_meta": marker_meta }))).await;
        write_line(&mut a2c_agent, &update(json!({ "sessionUpdate": "tool_call_update", "toolCallId": "c-1", "status": "completed", "_meta": marker_meta }))).await;
        write_line(&mut a2c_agent, &update(json!({ "sessionUpdate": "async_task_state_update", "asyncTaskId": "t-1", "state": "completed" }))).await;
        write_line(&mut a2c_agent, &update(json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "hi" } }))).await;

        let first = worker_rx.recv().await.expect("spawn diverted");
        assert_eq!(first.session_id.as_deref(), Some("s-1"));
        assert_eq!(first.update["asyncTaskId"], "t-1");
        let second = worker_rx.recv().await.expect("state diverted");
        assert_eq!(second.update["state"], "completed");
        assert!(second.received_at_ms >= first.received_at_ms);

        let mixed = note_rx.recv().await.expect("mixed marker forwarded");
        assert_eq!(mixed.params["update"]["status"], "completed");
        let chunk = note_rx.recv().await.expect("ordinary update forwarded");
        assert_eq!(
            chunk.params["update"]["sessionUpdate"],
            "agent_message_chunk"
        );
        assert!(
            note_rx.try_recv().is_err(),
            "no worker frame or bare marker reached the turn router"
        );

        drop(a2c_agent);
        assert!(
            worker_rx.recv().await.is_none(),
            "stdout close drops the worker sink"
        );
        drop(conn);
    }

    /// Without a worker sink (providers that never requested the extension)
    /// the reader forwards everything unchanged.
    #[tokio::test]
    async fn reader_without_worker_sink_forwards_everything() {
        let (c2a_client, _c2a_agent) = tokio::io::duplex(4096);
        let (mut a2c_agent, a2c_client) = tokio::io::duplex(4096);
        let (note_tx, mut note_rx) = mpsc::unbounded_channel();
        let _conn = Connection::new(
            c2a_client,
            a2c_client,
            None,
            ConnectionHooks {
                notifications: Some(note_tx),
                ..ConnectionHooks::default()
            },
        );
        write_line(
            &mut a2c_agent,
            &update(json!({ "sessionUpdate": "async_task_spawned", "asyncTaskId": "t-1" })),
        )
        .await;
        let forwarded = note_rx.recv().await.expect("forwarded");
        assert_eq!(
            forwarded.params["update"]["sessionUpdate"],
            "async_task_spawned"
        );
    }
}

#[cfg(test)]
mod write_fence_tests {
    use super::*;
    use serde_json::json;
    use tokio::io::AsyncReadExt;

    /// A connection whose agent-side stdin is a tiny pipe nobody reads yet,
    /// so the writer task blocks on the first large line.
    fn blocked_writer() -> (
        Arc<Connection>,
        tokio::io::DuplexStream,
        tokio::io::DuplexStream,
    ) {
        let (c2a_client, c2a_agent) = tokio::io::duplex(64);
        let (a2c_agent, a2c_client) = tokio::io::duplex(4096);
        let conn = Connection::new(c2a_client, a2c_client, None, ConnectionHooks::default());
        (Arc::new(conn), c2a_agent, a2c_agent)
    }

    async fn read_until(agent: &mut tokio::io::DuplexStream, needle: &str) -> String {
        let mut seen = String::new();
        let mut buf = [0_u8; 1024];
        // Read until the needle has arrived and the line holding it is complete.
        while !(seen.contains(needle) && seen.ends_with('\n')) {
            let n = tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                agent.read(&mut buf),
            )
            .await
            .expect("agent stdin read timed out")
            .unwrap();
            assert!(n > 0, "stdin closed before {needle}");
            seen.push_str(&String::from_utf8_lossy(&buf[..n]));
        }
        seen
    }

    /// PROTOCOL §5.5b stop: a fence revoked while the request waits in the
    /// outbound queue means the line is never written and the caller fails
    /// at once; later traffic still flows.
    #[tokio::test]
    async fn a_fence_revoked_while_queued_withholds_the_write() {
        let (conn, mut agent_in, _agent_out) = blocked_writer();
        conn.notify("bulk/first", json!({ "pad": "x".repeat(8192) }))
            .await
            .unwrap();
        let fence = Arc::new(AtomicBool::new(false));
        let request = {
            let (conn, fence) = (Arc::clone(&conn), Arc::clone(&fence));
            tokio::spawn(async move {
                conn.request_fenced(
                    "_session/async_task/stop",
                    json!({}),
                    Duration::from_secs(30),
                    fence,
                )
                .await
            })
        };
        // timing-guard: let the fenced request reach the queue behind the blocked writer
        tokio::time::sleep(Duration::from_millis(100)).await;
        fence.store(true, Ordering::SeqCst);
        conn.notify("after/fence", json!({})).await.unwrap();
        let written = read_until(&mut agent_in, "after/fence").await;
        assert!(written.contains("bulk/first"));
        assert!(
            !written.contains("_session/async_task/stop"),
            "the withheld line was written: {written}"
        );
        match request.await.unwrap() {
            Err(AcpError::Rpc(err)) => assert_eq!(err.code, FENCED_WRITE_CODE),
            other => panic!("expected a withheld write, got {other:?}"),
        }
        assert!(!conn.has_pending_requests());
    }

    #[tokio::test]
    async fn a_revoked_fence_is_refused_before_queueing_and_an_open_one_writes() {
        let (conn, mut agent_in, mut agent_out) = blocked_writer();
        let revoked = Arc::new(AtomicBool::new(true));
        assert!(matches!(
            conn.request_fenced(
                "_session/async_task/stop",
                json!({}),
                Duration::from_secs(5),
                revoked
            )
            .await,
            Err(AcpError::Transport(_))
        ));
        let open = Arc::new(AtomicBool::new(false));
        let request = {
            let conn = Arc::clone(&conn);
            tokio::spawn(async move {
                conn.request_fenced(
                    "_session/async_task/stop",
                    json!({ "asyncTaskId": "t" }),
                    Duration::from_secs(5),
                    open,
                )
                .await
            })
        };
        let written = read_until(&mut agent_in, "_session/async_task/stop").await;
        let id: Value = serde_json::from_str(written.trim().lines().last().unwrap()).unwrap();
        agent_out
            .write_all(
                format!(
                    "{}\n",
                    json!({ "jsonrpc": "2.0", "id": id["id"], "result": { "stopped": true } })
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(request.await.unwrap().unwrap(), json!({ "stopped": true }));
        assert_eq!(
            conn.write_fences.count.load(Ordering::SeqCst),
            0,
            "fence disarmed after the answer"
        );
    }

    /// A fenced request whose caller gave up (timeout) or was cancelled
    /// while its line was still queued keeps its fence: revoking it later
    /// still withholds the write.
    #[tokio::test]
    async fn a_timed_out_or_cancelled_fenced_request_stays_fenced_in_the_queue() {
        let (conn, mut agent_in, _agent_out) = blocked_writer();
        conn.notify("bulk/first", json!({ "pad": "x".repeat(8192) }))
            .await
            .unwrap();
        let timed_out_fence = Arc::new(AtomicBool::new(false));
        let timed_out = conn
            .request_fenced(
                "stop/timed-out",
                json!({}),
                Duration::from_millis(200),
                Arc::clone(&timed_out_fence),
            )
            .await;
        assert!(
            matches!(timed_out, Err(AcpError::Timeout(_))),
            "{timed_out:?}"
        );
        let cancelled_fence = Arc::new(AtomicBool::new(false));
        let cancelled = {
            let (conn, fence) = (Arc::clone(&conn), Arc::clone(&cancelled_fence));
            tokio::spawn(async move {
                conn.request_fenced("stop/cancelled", json!({}), Duration::from_secs(30), fence)
                    .await
            })
        };
        // timing-guard: let the cancelled request's line reach the queue first
        tokio::time::sleep(Duration::from_millis(100)).await;
        cancelled.abort();
        assert_eq!(
            conn.write_fences.count.load(Ordering::SeqCst),
            2,
            "both queued lines keep their fences"
        );
        timed_out_fence.store(true, Ordering::SeqCst);
        cancelled_fence.store(true, Ordering::SeqCst);
        conn.notify("after/fence", json!({})).await.unwrap();
        let written = read_until(&mut agent_in, "after/fence").await;
        assert!(
            !written.contains("stop/timed-out"),
            "timed-out line was written: {written}"
        );
        assert!(
            !written.contains("stop/cancelled"),
            "cancelled line was written: {written}"
        );
        assert_eq!(
            conn.write_fences.count.load(Ordering::SeqCst),
            0,
            "the writer consumed both fences"
        );
    }

    /// A queued response to an agent request that happens to reuse the
    /// numeric id of a fenced stop can neither consume nor be withheld by the
    /// stop's fence: the response is written and the stop is withheld.
    #[tokio::test]
    async fn a_response_reusing_a_fenced_request_id_never_claims_its_fence() {
        let (conn, mut agent_in, _agent_out) = blocked_writer();
        conn.notify("bulk/first", json!({ "pad": "x".repeat(8192) }))
            .await
            .unwrap();
        let colliding = conn.next_id.load(Ordering::SeqCst);
        conn.respond_result(json!(colliding), json!({ "collision": "response" }))
            .await
            .unwrap();
        let fence = Arc::new(AtomicBool::new(false));
        let stop = {
            let (conn, fence) = (Arc::clone(&conn), Arc::clone(&fence));
            tokio::spawn(async move {
                conn.request_fenced("stop/colliding", json!({}), Duration::from_secs(30), fence)
                    .await
            })
        };
        // timing-guard: let the fenced stop reach the queue behind the response
        tokio::time::sleep(Duration::from_millis(100)).await;
        fence.store(true, Ordering::SeqCst);
        conn.notify("after/fence", json!({})).await.unwrap();
        let written = read_until(&mut agent_in, "after/fence").await;
        assert!(
            written.contains("\"collision\":\"response\""),
            "the response was withheld: {written}"
        );
        assert!(
            !written.contains("stop/colliding"),
            "the fenced stop was written: {written}"
        );
        assert!(matches!(stop.await.unwrap(), Err(AcpError::Rpc(_))));
    }

    #[tokio::test]
    async fn prompt_fenced_withholds_write_and_returns_cancelled_when_fence_is_revoked() {
        let (conn, mut agent_in, _agent_out) = blocked_writer();
        let activity = crate::session::ActivityTracker::new();

        // Pre-revoked fence: rejected before queuing and returns Cancelled.
        let pre_revoked = Arc::new(AtomicBool::new(true));
        let pre = crate::session::prompt_fenced(&conn, "s1", vec![], &activity, pre_revoked)
            .await
            .expect("pre-revoked fence resolves as Cancelled");
        assert_eq!(pre.stop_reason, crate::session::StopReason::Cancelled);

        // Revoked while queued behind a blocked write: writer withholds it and returns Cancelled.
        conn.notify("bulk/first", json!({ "pad": "x".repeat(8192) }))
            .await
            .unwrap();
        let queued_fence = Arc::new(AtomicBool::new(false));
        let prompt_task = {
            let (conn, activity, fence) = (
                Arc::clone(&conn),
                activity.clone(),
                Arc::clone(&queued_fence),
            );
            tokio::spawn(async move {
                crate::session::prompt_fenced(&conn, "s1", vec![], &activity, fence).await
            })
        };
        while conn.write_fences.count.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        queued_fence.store(true, Ordering::SeqCst);
        conn.notify("session/cancel", json!({ "sessionId": "s1" }))
            .await
            .unwrap();
        let written = read_until(&mut agent_in, "session/cancel").await;
        assert!(
            !written.contains("session/prompt"),
            "revoked prompt must not be written: {written}"
        );
        let queued = prompt_task
            .await
            .unwrap()
            .expect("revoked queued prompt resolves as Cancelled");
        assert_eq!(queued.stop_reason, crate::session::StopReason::Cancelled);
        assert!(!conn.has_pending_requests());
    }
}

#[cfg(test)]
mod request_after_stdout_eof_tests {
    //! intent-hq/intent#8145: a child that exits before the daemon registers
    //! its next request (an agent dying on launch, raced by a slow
    //! instrumented daemon sending `initialize`) closes stdout BEFORE the
    //! request is in the pending map. The reader's EOF drain cannot fail a
    //! request it never saw, so the request must notice the closed stream
    //! itself instead of waiting out its whole timeout.
    use super::watermark_tests::silent_connection;
    use super::*;
    use serde_json::json;

    /// Close the agent's stdout and wait until the reader has drained it: a
    /// request already in flight is failed with "agent stdout closed".
    async fn close_stdout_and_wait_for_drain(
        conn: &Connection,
        a2c_agent: tokio::io::DuplexStream,
    ) {
        let mut in_flight =
            Box::pin(conn.request_timeout("session/ping", json!({}), Duration::from_secs(60)));
        tokio::select! {
            _ = &mut in_flight => panic!("request must still be pending"),
            () = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
        drop(a2c_agent);
        let err = in_flight.await.unwrap_err();
        assert!(
            err.to_string().contains("agent stdout closed"),
            "in-flight request failed by the EOF drain: {err}"
        );
    }

    fn assert_stdout_closed(err: &AcpError) {
        assert!(
            matches!(err, AcpError::Rpc(e) if e.code == 0 && e.message == "agent stdout closed"),
            "same error shape as the EOF drain, not a timeout: {err:?}"
        );
    }

    /// Paused time: a request that waited on the dead stream would see its
    /// 60s timer auto-advance and return `Timeout` — the bug — instead of
    /// the immediate stdout-closed error.
    #[tokio::test(start_paused = true)]
    async fn request_after_stdout_eof_fails_fast_instead_of_timing_out() {
        let (conn, _c2a_agent, a2c_agent) = silent_connection();
        close_stdout_and_wait_for_drain(&conn, a2c_agent).await;

        let err = conn
            .request_timeout("session/new", json!({}), Duration::from_secs(60))
            .await
            .unwrap_err();
        assert_stdout_closed(&err);
        assert!(!conn.has_pending_requests(), "no slot left behind");
    }

    /// The handshake path the #8145 flake took: `initialize` sent to a child
    /// that already exited fails with the stdout-closed error, so the spawn
    /// retry classifies it as a child death (and names the stderr capture).
    #[tokio::test(start_paused = true)]
    async fn initialize_after_stdout_eof_fails_fast_instead_of_timing_out() {
        let (conn, _c2a_agent, a2c_agent) = silent_connection();
        close_stdout_and_wait_for_drain(&conn, a2c_agent).await;

        let Err(err) = conn
            .initialize_recipient(json!({}), Duration::from_secs(30))
            .await
        else {
            panic!("initialize to a closed stdout must fail");
        };
        assert_stdout_closed(&err);
    }

    /// Callback requests register in the same pending map: one issued after
    /// the drain is refused unsent instead of waiting out its deadline.
    #[tokio::test(start_paused = true)]
    async fn callback_after_stdout_eof_is_refused_unsent() {
        let (conn, _c2a_agent, a2c_agent) = silent_connection();
        close_stdout_and_wait_for_drain(&conn, a2c_agent).await;

        let outcome = conn
            .request_callback(
                "callback/test",
                json!({}),
                Duration::from_secs(60),
                std::future::pending(),
            )
            .await;
        match outcome {
            CallbackRequestOutcome::NotSent(CallbackFailure::Connection(err)) => {
                assert_stdout_closed(&err);
            }
            CallbackRequestOutcome::NotSent(_) => panic!("unsent, but not a connection error"),
            CallbackRequestOutcome::Unknown(_) => panic!("sent to a dead child and timed out"),
            CallbackRequestOutcome::Response(_) => panic!("no agent answered"),
        }
        assert!(!conn.has_pending_requests(), "no slot left behind");
    }
}
