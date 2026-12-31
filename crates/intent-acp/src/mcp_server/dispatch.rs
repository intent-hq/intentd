//! Tool-call dispatch: after the WSAPI-8 cutover the daemon exposes exactly
//! one MCP tool — `workspace_api` — whose arguments carry agent-supplied
//! JavaScript that is evaluated against the shared `WorkspaceApi` via the
//! `ws.*` bindings in [`super::bindings`] (the "two front doors" rule; the
//! FE's JSON-RPC router uses the same trait, §6.8).

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use intent_core::settings_file::AgentFeaturesSettings;
use intent_core::{
    new_attachment_id, now_iso, AgentId, AttachmentPolicy, TurnAttachment, TurnAttachmentRegistry,
    WorkspaceApi, WorkspaceId, ATTACHMENT_ID_KEY,
};
use intent_js::{eval as js_eval, eval_guarded, BoxFuture, EvalOptions, HostFn, JsError};
use serde_json::{json, Value};

use super::call_ledger::CallLedger;

/// Per-invocation collector of turn attachments stamped at binding call time
/// (monorepo#2637): every `host({...})` frame whose result carries
/// `__mcpContentItems` contributes its resource items here, so registration
/// at the tool result no longer depends on the agent's JS returning the
/// envelope. Shared between the host closure and `dispatch_workspace_api`.
///
/// Frames are keyed by a sequence number taken synchronously when the JS
/// invokes `host()` — NOT when the dispatch future resolves — so parallel
/// calls (`Promise.all([...])`) drain in call order even when an earlier
/// call's I/O finishes later.
#[derive(Default)]
struct PendingAttachmentState {
    /// Next `host()` frame sequence number (call order).
    next_seq: u64,
    /// Collected batches, keyed by their frame's sequence number.
    entries: Vec<(u64, Vec<TurnAttachment>)>,
}

impl PendingAttachmentState {
    /// Flatten the collected batches in `host()` call order.
    fn drain_in_call_order(&mut self) -> Vec<TurnAttachment> {
        let mut entries = std::mem::take(&mut self.entries);
        entries.sort_by_key(|(seq, _)| *seq);
        entries.into_iter().flat_map(|(_, batch)| batch).collect()
    }
}

/// Shared handle to [`PendingAttachmentState`] between the host closure and
/// `dispatch_workspace_api`.
type PendingAttachments = Arc<Mutex<PendingAttachmentState>>;

/// Per-dispatch stage tracker (monorepo#2709): names the stage a dispatch is
/// currently in so the sentinel task can attribute a wedge at default log
/// level. Shared between the dispatch body (which advances it) and the
/// sentinel task (which reads it when the eval budget elapses with the
/// dispatch still in flight).
struct DispatchStage(Mutex<&'static str>);

impl DispatchStage {
    fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new("eval")))
    }

    fn set(&self, stage: &'static str) {
        *self.0.lock().unwrap() = stage;
    }

    fn get(&self) -> &'static str {
        *self.0.lock().unwrap()
    }
}

/// Sentinel guard for one dispatch: a separate task that fires ONE warn —
/// naming the in-flight stage and the `summary` arg — when the dispatch is
/// still running well past the eval budget. Because it polls in its own
/// task, it fires even when the dispatch future is wedged inside a single
/// synchronous poll (the exact state the bridge watchdog aborts, which would
/// otherwise preempt any completion-time logging), and warn-level is visible
/// at the daemon's default `info` filter. Dropping the guard (normal
/// completion) aborts the task, so a within-budget call logs nothing extra.
///
/// Fires at 1.5× the eval budget: enough grace that an ordinary eval timeout
/// (which returns shortly after the budget and already warns at completion)
/// never double-warns, and strictly before the bridge watchdog deadline
/// (`max(120s, 2×budget)`) so an await-wedged dispatch is attributed before
/// the watchdog abort drops this guard.
struct StageSentinel(tokio::task::JoinHandle<()>);

impl StageSentinel {
    fn arm(
        stage: Arc<DispatchStage>,
        budget: Duration,
        interactive_wait: Option<intent_js::InteractiveWaitBudget>,
        summary: String,
    ) -> Self {
        Self(tokio::spawn(async move {
            intent_js::sleep_until_budget_exceeded(budget + budget / 2, interactive_wait.as_ref())
                .await;
            tracing::warn!(
                summary,
                stage = stage.get(),
                elapsed_ms = u64::try_from((budget + budget / 2).as_millis()).unwrap_or(u64::MAX),
                budget_ms = u64::try_from(budget.as_millis()).unwrap_or(u64::MAX),
                "workspace_api dispatch still in flight past the JS eval budget"
            );
        }))
    }
}

/// Upper bound on cumulative interactive user-input pause (5 MRTR elicitation
/// rounds × 5-minute TTL + 30s grace).
pub(crate) const MAX_INTERACTIVE_WAIT: Duration = Duration::from_secs(5 * 300 + 30);

impl Drop for StageSentinel {
    fn drop(&mut self) {
        self.0.abort();
    }
}

use super::private_results::{
    refusal_tool_result, ArtifactAccounting, ArtifactOutcome, McpPrivateBoundaryKind,
    McpPrivateInvocation, SealedPrivateOutput,
};
use super::WorkspaceMcpServer;

/// Wall-clock budget for one `workspace_api` invocation — matches the 30s
/// timeout in the reference `workspace-js-api-tool.ts`. Tests override it via
/// [`WorkspaceMcpServer::with_workspace_api_timeout`].
pub(super) const WORKSPACE_API_TIMEOUT: Duration = Duration::from_secs(30);

/// The effective default budget: `INTENTD_WORKSPACE_API_TIMEOUT_MS` when set
/// to a positive integer (defensive knob, monorepo#871), else
/// [`WORKSPACE_API_TIMEOUT`]. Read at server construction time.
#[must_use]
pub fn default_workspace_api_timeout() -> Duration {
    workspace_api_timeout_from(
        std::env::var("INTENTD_WORKSPACE_API_TIMEOUT_MS")
            .ok()
            .as_deref(),
    )
}

/// Parse an override in milliseconds; anything unset, non-numeric, or
/// non-positive keeps the [`WORKSPACE_API_TIMEOUT`] default.
fn workspace_api_timeout_from(raw: Option<&str>) -> Duration {
    raw.and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&ms| ms > 0)
        .map_or(WORKSPACE_API_TIMEOUT, Duration::from_millis)
}

/// Default for `workspaceApi.maxOutputChars` — mirrors the settings-catalog
/// default in `intent-services`; used when `settings.get` fails.
const DEFAULT_MAX_OUTPUT_CHARS: usize = 100_000;

/// Default for `workspaceApi.toonOutput` — mirrors the settings-catalog
/// default in `intent-services`; used when `settings.get` fails.
const DEFAULT_TOON_OUTPUT: bool = true;

/// Head-preview size (characters) included in the redirect message when an
/// oversized output is written to a file.
const OUTPUT_PREVIEW_CHARS: usize = 2000;

impl WorkspaceMcpServer {
    /// WSAPI-2 dispatch: evaluate agent-supplied JavaScript against the
    /// workspace API and shape the MCP tool result in-line (reference parity
    /// with `workspace-js-api-tool.ts` — a pretty-printed JSON body on
    /// success, `(no return value)` for `undefined`, and a readable text
    /// body with `isError: true` on any JS-side failure).
    pub(super) async fn dispatch_workspace_api(&self, args: &Value) -> Value {
        let started = Instant::now();
        let Some(code) = args.get("code").and_then(Value::as_str) else {
            return workspace_api_error("`code` is required and must be a string");
        };
        // `summary` is required by the input schema but is not fed into the
        // engine — it is a UI hint for the caller, not part of the eval
        // environment. Accept and ignore for now.
        // Sub-agent bridges see `structuredQuestions` forced off in the
        // effective features (prelude/help pruning); the flag itself rides
        // separately so the dispatch deny can name the top-level-only rule.
        let effective_features = self.effective_agent_features();
        // Binding-time attachment collection (monorepo#2637): only when both
        // the registry and a caller agent are wired — otherwise host-time
        // stamping would mint nonces that never register.
        let pending: Option<PendingAttachments> = self
            .publishes_attachments()
            .then(|| Arc::new(Mutex::new(PendingAttachmentState::default())));
        let ledger = CallLedger::default();
        let interactive_wait = intent_js::current_interactive_wait()
            .unwrap_or_else(|| intent_js::InteractiveWaitBudget::new(MAX_INTERACTIVE_WAIT));
        let host = make_workspace_host_with_pending(
            self.api.clone(),
            self.workspace_id.clone(),
            self.caller_agent_id.clone(),
            self.turn_attachments.clone(),
            effective_features.clone(),
            self.is_sub_agent,
            self.workspace_api_timeout,
            pending.clone(),
            self.frame_router.clone(),
            Some(ledger.clone()),
            Some(interactive_wait.clone()),
            self.workspace_api_docs,
        );
        // Wrap user code so the engine sees a small `{__k, __v}` envelope,
        // preserving the `undefined` vs `null` distinction that
        // `serde_json::Value` cannot represent on its own. `__k` is `"u"` for
        // an undefined return (prints "(no return value)") and `"v"` for a
        // JSON-serializable value (prints as pretty JSON, including `null`).
        let mut bindings_prelude = super::bindings::prelude_for_agent_bridge(
            &effective_features,
            self.is_sub_agent,
            &self.workspace_id,
            self.installs_machine_models(),
        );
        if self.api.offers_setup_retry() {
            bindings_prelude.push_str(super::bindings::setup_retry_prelude());
        }
        let full_code = format!(
            "{bindings_prelude}\n\
             const __wsapi_user = await (async () => {{ {code}\n}})();\n\
             return {{ __k: __wsapi_user === undefined ? 'u' : 'v', __v: __wsapi_user }};"
        );
        let opts = EvalOptions {
            timeout: self.workspace_api_timeout,
            interactive_wait: Some(interactive_wait.clone()),
            ..EvalOptions::default()
        };
        // Stage breadcrumbs (monorepo#2709): trace-level markers bracket each
        // dispatch stage so a wedged dispatch — one the bridge watchdog later
        // aborts — leaves a trail naming the stage it never left. Normal
        // calls emit exactly one debug event (below); a dispatch exceeding
        // the eval budget upgrades it to warn. The stage tracker + sentinel
        // additionally warn IN FLIGHT — visible at the default `info` filter —
        // when the dispatch is still running well past the budget, because a
        // watchdog abort would preempt all completion-time logging.
        let stage = DispatchStage::new();
        let _sentinel = StageSentinel::arm(
            stage.clone(),
            self.workspace_api_timeout,
            Some(interactive_wait.clone()),
            args.get("summary")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        );
        tracing::trace!("workspace_api dispatch: eval starting");
        let eval_started = Instant::now();
        // Bind the calling agent as the request's caller for every `ws.*`
        // call the script makes (multiplayer w1); host calls run inline on
        // this task, so the task-local scope covers them. A bridge with no
        // caller agent leaves whatever caller the enclosing scope bound.
        let invocation = McpPrivateInvocation::current();
        let eval = async {
            match &invocation {
                Some(invocation) => {
                    eval_guarded(&full_code, &opts, Some(invocation.guarded_host(host))).await
                }
                None => js_eval(&full_code, &opts, Some(host)).await,
            }
        };
        let eval_result = match &self.caller_agent_id {
            Some(agent_id) => {
                intent_core::with_caller(
                    intent_core::Caller::Agent {
                        agent_id: agent_id.clone(),
                    },
                    eval,
                )
                .await
            }
            None => eval.await,
        };
        let eval_ms = u64::try_from(eval_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let eval_ok = eval_result.is_ok();
        tracing::trace!(eval_ms, eval_ok, "workspace_api dispatch: eval finished");
        // QuickJS has cleaned up its pending host futures. Seal before ANY
        // output publication, independent of what the script returned/caught.
        let output = match invocation
            .as_ref()
            .map(McpPrivateInvocation::seal)
            .transpose()
        {
            Ok(output) => output.flatten(),
            Err(()) => return refusal_tool_result(),
        };
        // Drain the binding-time collection unconditionally: the attachments
        // were stamped and handed to the agent's JS with `ok: true`, so they
        // register no matter what the script did afterwards — discarded the
        // envelope, returned something else, or even threw (monorepo#2637).
        let pending_batch: Vec<TurnAttachment> = pending
            .map(|p| p.lock().unwrap().drain_in_call_order())
            .unwrap_or_default();
        let mut settings_ms: Option<u64> = None;
        let mut finalize_ms: Option<u64> = None;
        let result = match eval_result {
            Ok(v) => match v.get("__k").and_then(Value::as_str) {
                Some("u") => {
                    if self
                        .register_pending_attachments(pending_batch, output.as_ref())
                        .await
                        .is_err()
                    {
                        return refusal_tool_result();
                    }
                    workspace_api_success("(no return value)")
                }
                Some("v") => {
                    let value = v.get("__v").cloned().unwrap_or(Value::Null);

                    // Check for __mcpContentItems (parity with FE workspace-js-api-tool line 281)
                    if let Some(content_items) =
                        value.get("__mcpContentItems").and_then(Value::as_array)
                    {
                        // §7.1 deterministic attach: register any resource
                        // content item in the turn-attachment registry (nonce
                        // stamped into the outgoing items) so the transcript
                        // writer does not depend on the provider echoing this
                        // result intact. Items already collected at binding
                        // call time (nonce in `pending_batch`) are not
                        // re-stamped or re-registered. No-op unless both the
                        // registry and a caller agent are wired.
                        let Ok(content_items) = self
                            .register_turn_attachments(
                                content_items,
                                pending_batch,
                                output.as_ref(),
                            )
                            .await
                        else {
                            return refusal_tool_result();
                        };
                        // Return MCP content items directly
                        json!({
                            "content": content_items,
                            "isError": false,
                        })
                    } else {
                        if self
                            .register_pending_attachments(pending_batch, output.as_ref())
                            .await
                            .is_err()
                        {
                            return refusal_tool_result();
                        }
                        // Error results and the `__mcpContentItems` pass-through
                        // above are exempt from both knobs: only the plain
                        // success body is TOON-encoded / size-limited.
                        // Each post-eval stage gets its own start marker: a
                        // dispatch that wedges in one of these awaits never
                        // reaches the tail event, so the last marker in the
                        // log names the stage it never left.
                        stage.set("settings read");
                        tracing::trace!("workspace_api dispatch: settings read starting");
                        let stage_started = Instant::now();
                        let (toon_output, max_chars) = self.workspace_api_output_settings().await;
                        settings_ms = Some(
                            u64::try_from(stage_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                        );
                        let (body, ext) = render_workspace_api_value(&value, toon_output);
                        stage.set("output finalize");
                        tracing::trace!("workspace_api dispatch: output finalize starting");
                        let stage_started = Instant::now();
                        let out = self
                            .finalize_workspace_api_output(body, ext, max_chars, output.as_ref())
                            .await;
                        finalize_ms = Some(
                            u64::try_from(stage_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                        );
                        out
                    }
                }
                _ => {
                    if self
                        .register_pending_attachments(pending_batch, output.as_ref())
                        .await
                        .is_err()
                    {
                        return refusal_tool_result();
                    }
                    workspace_api_error("Error: engine: unexpected workspace_api envelope")
                }
            },
            Err(e) => {
                if self
                    .register_pending_attachments(pending_batch, output.as_ref())
                    .await
                    .is_err()
                {
                    return refusal_tool_result();
                }
                // intent-hq/intent#8592: the rejection discards every
                // earlier call's result, so report what those calls did.
                workspace_api_error(&ledger.annotate(&format_js_error(&e), output.is_none()))
            }
        };
        let total = started.elapsed();
        let total_ms = u64::try_from(total.as_millis()).unwrap_or(u64::MAX);
        if total
            > self
                .workspace_api_timeout
                .saturating_add(interactive_wait.total_paused())
        {
            // Slow-dispatch marker (monorepo#2709): the whole dispatch took
            // longer than the JS eval budget, so the post-eval awaits (or a
            // stalled eval that beat the timeout by little) ate real time.
            // `summary` is the caller's UI hint for the call — safe to log.
            let summary = args.get("summary").and_then(Value::as_str).unwrap_or("");
            tracing::warn!(
                summary,
                eval_ms,
                eval_ok,
                settings_ms = ?settings_ms,
                finalize_ms = ?finalize_ms,
                total_ms,
                budget_ms = u64::try_from(self.workspace_api_timeout.as_millis()).unwrap_or(u64::MAX),
                "workspace_api dispatch exceeded the JS eval budget"
            );
        } else {
            tracing::debug!(
                eval_ms,
                eval_ok,
                settings_ms = ?settings_ms,
                finalize_ms = ?finalize_ms,
                total_ms,
                "workspace_api dispatch complete"
            );
        }
        result
    }

    /// Read the `workspaceApi.*` output knobs live for one invocation via
    /// `settings.get`, falling back to the catalog defaults when the settings
    /// backend errors or returns an unexpected shape.
    async fn workspace_api_output_settings(&self) -> (bool, usize) {
        let toon_output = match self
            .api
            .settings_get("workspaceApi.toonOutput".to_string())
            .await
        {
            Ok(v) => v
                .get("value")
                .and_then(Value::as_bool)
                .unwrap_or(DEFAULT_TOON_OUTPUT),
            Err(_) => DEFAULT_TOON_OUTPUT,
        };
        let max_chars = match self
            .api
            .settings_get("workspaceApi.maxOutputChars".to_string())
            .await
        {
            Ok(v) => v
                .get("value")
                .and_then(Value::as_f64)
                .filter(|n| n.is_finite() && *n >= 0.0)
                .map_or(DEFAULT_MAX_OUTPUT_CHARS, |n| {
                    // Guarded finite + non-negative; float→int casts saturate.
                    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                    let n = n as usize;
                    n
                }),
            Err(_) => DEFAULT_MAX_OUTPUT_CHARS,
        };
        (toon_output, max_chars)
    }

    /// Enforce `workspaceApi.maxOutputChars` on one success text body: within
    /// the limit (or unlimited, `0`) the text passes through unchanged; over
    /// the limit the FULL text is written to `<workspace-folder>/tool-outputs/`
    /// — the workspace's own directory, a SIBLING of the repo checkout, never
    /// inside the git tree — and a short redirect message (total size, limit,
    /// absolute path, head preview, inspection hints) is returned instead.
    /// When the redirect cannot be written (e.g. no resolvable workspace
    /// directory) a truncated head — never more than `max_chars` of the
    /// output — is returned instead (monorepo#3038); the tool call never
    /// fails because of the redirect.
    async fn finalize_workspace_api_output(
        &self,
        text: String,
        ext: &str,
        max_chars: usize,
        output: Option<&SealedPrivateOutput>,
    ) -> Value {
        if max_chars == 0 {
            return workspace_api_success(&text);
        }
        let total_chars = text.chars().count();
        if total_chars <= max_chars {
            return workspace_api_success(&text);
        }
        match self.write_oversized_output(&text, ext, output).await {
            Ok(path) => {
                let preview: String = text.chars().take(OUTPUT_PREVIEW_CHARS).collect();
                workspace_api_success(&format!(
                    "Output too large: {total_chars} characters (limit: {max_chars}). \
                     The full output was written to:\n{path}\n\n\
                     This file is OUTSIDE the workspace root (a sibling of the repo \
                     checkout), so `ws.file.read` cannot reach it. Inspect it \
                     selectively with terminal commands (grep, head, tail, ranged \
                     reads) or absolute-path file tools instead of reading it \
                     whole.\n\nFirst {OUTPUT_PREVIEW_CHARS} characters:\n{preview}"
                ))
            }
            Err(SpillError::Refused) => refusal_tool_result(),
            Err(SpillError::Failed(reason)) => {
                // A qualified error can contain a private path. It is shaped
                // privately below and must pass the separate response boundary.
                if output.is_none() {
                    tracing::warn!(
                        "workspace_api: oversized output ({total_chars} chars > {max_chars}) \
                     could not be redirected to a file ({reason}); returning truncated head"
                    );
                }
                let head: String = text.chars().take(max_chars).collect();
                workspace_api_success(&format!(
                    "Output too large: {total_chars} characters (limit: {max_chars}). \
                     The full output could NOT be written to a file ({reason}), so \
                     everything past the first {max_chars} characters was dropped. \
                     Re-run the call with a narrower query (filter, project fewer \
                     fields, or page the results) to see the rest.\n\n\
                     First {max_chars} characters:\n{head}"
                ))
            }
        }
    }

    /// Write one oversized output to
    /// `<workspace-folder>/tool-outputs/<utc-timestamp>-<short-id>.<ext>`,
    /// resolving `<workspace-folder>` as the parent of the workspace's
    /// checkout ([`Workspace::effective_path`]: `path`, else `worktreePath`,
    /// else `repositoryPath` — monorepo#3778) — today's layout is
    /// `<workspaces-root>/<workspace-name>/<repo-name>`, so the file lands
    /// next to (not inside) the git tree and needs no git exclusion. Writes
    /// through direct tokio fs on purpose: the `ws.file.*` surface is
    /// worktree-rooted and cannot reach this folder. Returns the absolute
    /// file path.
    async fn write_oversized_output(
        &self,
        text: &str,
        ext: &str,
        output: Option<&SealedPrivateOutput>,
    ) -> std::result::Result<String, SpillError> {
        let ws = self
            .api
            .get_workspace(self.workspace_id.clone())
            .await
            .map_err(|e| SpillError::Failed(format!("get_workspace: {e}")))?;
        let checkout = ws.effective_path().ok_or_else(|| {
            SpillError::Failed("workspace has no on-disk checkout path".to_string())
        })?;
        let folder = std::path::Path::new(checkout)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .ok_or_else(|| {
                SpillError::Failed(format!(
                    "checkout path `{checkout}` has no parent directory"
                ))
            })?;
        let dir = folder.join("tool-outputs");
        let stamp = now_iso().replace(':', "-");
        let short_id = uuid::Uuid::new_v4().simple().to_string();
        let file = dir.join(format!("{stamp}-{}.{ext}", &short_id[..8]));
        // One bounded writer job per invocation; prepare all bytes/name/location
        // before START. No create/write occurs inside an admission action.
        let job = ArtifactJob {
            dir,
            file,
            bytes: text.as_bytes().to_vec(),
            outcome: ArtifactOutcome::NotStarted,
            accounting: output.map(SealedPrivateOutput::artifact_accounting),
        };
        let job = match output {
            Some(output) => output
                .transfer_prepared(McpPrivateBoundaryKind::ArtifactStart, || {
                    StartedArtifactJob(job)
                })
                .await
                .map_err(|()| SpillError::Refused)?,
            None => StartedArtifactJob(job),
        };
        job.run().await.map_err(SpillError::Failed)
    }

    /// §7.1 deterministic attach — registration side. For every well-formed
    /// resource content item (`{ type: "resource", resource: { uri, name,
    /// mimeType, text } }`) in a `workspace_api` result: mint a nonce, stamp
    /// it (as [`ATTACHMENT_ID_KEY`]) into the resource's JSON-object `text`,
    /// and register the canonical payload in the turn-attachment registry
    /// under `AtToolResult`. All resource items of one result register as ONE
    /// batch — together with `pending_batch`, the attachments already
    /// collected at binding call time (monorepo#2637) — so the claim attaches
    /// every one of them together. A resource item whose text already carries
    /// a `pending_batch` nonce was stamped at binding time and is NOT
    /// re-stamped or duplicated. The first nonce is also stamped into every
    /// JSON-object text item so a provider that collapses the content-item
    /// array to the first text item still echoes it — that echo (or, failing
    /// that, the `workspace_api` FIFO fallback) is what links the completed
    /// tool call back to the registered batch. Registration happens strictly
    /// before the result returns to the provider, so the entries always exist
    /// by the time the provider can echo the tool's completion. Pass-through
    /// (no clone mutation, no registration) when the registry or caller agent
    /// is unwired.
    async fn register_turn_attachments(
        &self,
        items: &[Value],
        pending_batch: Vec<TurnAttachment>,
        output: Option<&SealedPrivateOutput>,
    ) -> Result<Vec<Value>, ()> {
        if !self.publishes_attachments() {
            return Ok(items.to_vec());
        }
        let known: HashSet<String> = pending_batch.iter().map(|a| a.id.clone()).collect();
        let mut out = items.to_vec();
        let new_entries = stamp_and_collect(&mut out, &known);
        let mut batch = pending_batch;
        batch.extend(new_entries);
        self.publish_attachments(batch, output).await?;
        Ok(out)
    }

    /// Whether this bridge publishes a call's cards: to the daemon-wide
    /// registry for its caller agent, or (a remote agent's node, which has
    /// no registry) through its frame router to head.
    fn publishes_attachments(&self) -> bool {
        self.caller_agent_id.is_some()
            && (self.turn_attachments.is_some()
                || self
                    .frame_router
                    .as_ref()
                    .is_some_and(|router| router.publishes_attachments()))
    }

    /// Publish one call's cards as one batch, before the call answers.
    async fn publish_attachments(
        &self,
        batch: Vec<TurnAttachment>,
        output: Option<&SealedPrivateOutput>,
    ) -> Result<(), ()> {
        let Some(agent_id) = &self.caller_agent_id else {
            return Ok(());
        };
        let batch = prepare_attachment_publication(batch, output).await?;
        if let Some(registry) = &self.turn_attachments {
            registry.register_all(agent_id, batch);
        } else if let Some(router) = &self.frame_router {
            if !batch.is_empty() && router.publishes_attachments() {
                router.publish_attachments(batch).await;
            }
        }
        Ok(())
    }

    /// Register the binding-time attachment batch on the result paths that do
    /// NOT return `__mcpContentItems` — the agent's JS discarded (or threw
    /// past) the envelope, but the proposals it produced still attach to the
    /// tool result via the `workspace_api` FIFO claim (monorepo#2637).
    async fn register_pending_attachments(
        &self,
        pending_batch: Vec<TurnAttachment>,
        output: Option<&SealedPrivateOutput>,
    ) -> Result<(), ()> {
        if !self.publishes_attachments() {
            return Ok(());
        }
        self.publish_attachments(pending_batch, output).await
    }
}

async fn prepare_attachment_publication(
    batch: Vec<TurnAttachment>,
    output: Option<&SealedPrivateOutput>,
) -> Result<Vec<TurnAttachment>, ()> {
    match output {
        Some(output) if !batch.is_empty() => {
            output
                .transfer(McpPrivateBoundaryKind::Attachments, batch)
                .await
        }
        _ => Ok(batch),
    }
}

enum SpillError {
    Refused,
    Failed(String),
}

struct ArtifactJob {
    dir: std::path::PathBuf,
    file: std::path::PathBuf,
    bytes: Vec<u8>,
    outcome: ArtifactOutcome,
    accounting: Option<ArtifactAccounting>,
}

// Creating this envelope is a pure ownership move in the START action. Its
// drop accounts for admitted-but-unobserved work even when admission's future
// is cancelled before releasing its guards. It never performs filesystem I/O.
struct StartedArtifactJob(ArtifactJob);

impl StartedArtifactJob {
    async fn run(mut self) -> Result<String, String> {
        // Tokio filesystem work can outlive a cancelled await. Once START was
        // admitted, cancellation means unknown, never a claim of no file effect.
        self.0.outcome = ArtifactOutcome::Unknown;
        if let Some(accounting) = &self.0.accounting {
            accounting.record(ArtifactOutcome::Unknown);
        }
        let result = async {
            tokio::fs::create_dir_all(&self.0.dir)
                .await
                .map_err(|e| format!("create {}: {e}", self.0.dir.display()))?;
            tokio::fs::write(&self.0.file, &self.0.bytes)
                .await
                .map_err(|e| format!("write {}: {e}", self.0.file.display()))?;
            Ok(self.0.file.to_string_lossy().into_owned())
        }
        .await;
        self.0.outcome = if result.is_ok() {
            ArtifactOutcome::Written
        } else {
            ArtifactOutcome::Failed
        };
        if let Some(accounting) = &self.0.accounting {
            accounting.record(self.0.outcome);
        }
        result
    }
}

impl Drop for StartedArtifactJob {
    fn drop(&mut self) {
        if matches!(
            self.0.outcome,
            ArtifactOutcome::NotStarted | ArtifactOutcome::Unknown
        ) {
            if let Some(accounting) = &self.0.accounting {
                accounting.record(ArtifactOutcome::Unknown);
            }
            // Accounting only: no logging/I/O in a destructor that can run
            // inside a transfer action. Never remove a successor or retry.
        }
    }
}

/// Render a `workspace_api` success value as a text body plus the file
/// extension an oversized redirect would use. Object/array results are
/// TOON-encoded when `workspaceApi.toonOutput` is enabled (falling back to
/// pretty JSON if the encoder rejects the value); every other result
/// (strings, numbers, booleans, `null`) keeps the pretty-JSON behavior.
fn render_workspace_api_value(value: &Value, toon_output: bool) -> (String, &'static str) {
    let is_structured = value.is_object() || value.is_array();
    if toon_output && is_structured {
        if let Ok(encoded) = toon_format::encode_default(value) {
            return (encoded, "toon");
        }
    }
    let pretty = serde_json::to_string_pretty(value).unwrap_or_else(|_| "(unserializable)".into());
    (pretty, if is_structured { "json" } else { "txt" })
}

/// Stamp [`ATTACHMENT_ID_KEY`] into a serialized JSON **object** payload,
/// returning the re-serialized text (`pretty` matches the pretty-printed text
/// items the bindings emit; compact otherwise). `None` when the text is not a
/// JSON object — non-object payloads pass through unstamped (their entry is
/// still claimable via the `workspace_api` FIFO fallback).
fn stamp_attachment_id(text: &str, nonce: &str, pretty: bool) -> Option<String> {
    let mut parsed: Value = serde_json::from_str(text).ok()?;
    let obj = parsed.as_object_mut()?;
    obj.insert(
        ATTACHMENT_ID_KEY.to_string(),
        Value::String(nonce.to_string()),
    );
    if pretty {
        serde_json::to_string_pretty(&parsed).ok()
    } else {
        serde_json::to_string(&parsed).ok()
    }
}

/// Read a previously stamped [`ATTACHMENT_ID_KEY`] back out of a serialized
/// JSON-object payload. `None` for non-object payloads or when no nonce is
/// stamped.
fn existing_attachment_id(text: &str) -> Option<String> {
    let parsed: Value = serde_json::from_str(text).ok()?;
    parsed
        .get(ATTACHMENT_ID_KEY)
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// Shared stamping/collection core for both registration sites (binding call
/// time and the top-level `__mcpContentItems` path). For every well-formed
/// resource content item in `items`: mint a nonce, stamp it into the
/// resource's JSON-object `text`, and collect the canonical `AtToolResult`
/// payload — SKIPPING items whose text already carries a nonce listed in
/// `known` (they were stamped by an earlier pass; re-stamping would duplicate
/// their registry entry). The first freshly minted nonce is also stamped into
/// every JSON-object text item so a provider that collapses the content-item
/// array to the first text item still echoes it. Returns the collected
/// attachments in item order.
fn stamp_and_collect(items: &mut [Value], known: &HashSet<String>) -> Vec<TurnAttachment> {
    let mut batch: Vec<TurnAttachment> = Vec::new();
    let mut first_nonce: Option<String> = None;
    for item in items.iter_mut() {
        if item.get("type").and_then(Value::as_str) != Some("resource") {
            continue;
        }
        let Some(resource) = item.get_mut("resource").and_then(Value::as_object_mut) else {
            continue;
        };
        let (Some(mime_type), Some(text)) = (
            resource.get("mimeType").and_then(Value::as_str),
            resource.get("text").and_then(Value::as_str),
        ) else {
            continue;
        };
        if existing_attachment_id(text).is_some_and(|id| known.contains(&id)) {
            continue;
        }
        let nonce = new_attachment_id();
        let stamped = stamp_attachment_id(text, &nonce, false).unwrap_or_else(|| text.into());
        batch.push(TurnAttachment {
            id: nonce.clone(),
            policy: AttachmentPolicy::AtToolResult,
            mime_type: mime_type.to_string(),
            uri: resource
                .get("uri")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            name: resource
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            text: stamped.clone(),
        });
        resource.insert("text".to_string(), Value::String(stamped));
        first_nonce.get_or_insert(nonce);
    }
    if let Some(nonce) = first_nonce {
        for item in items.iter_mut() {
            if item.get("type").and_then(Value::as_str) != Some("text") {
                continue;
            }
            let Some(obj) = item.as_object_mut() else {
                continue;
            };
            if let Some(stamped) = obj
                .get("text")
                .and_then(Value::as_str)
                .and_then(|t| stamp_attachment_id(t, &nonce, true))
            {
                obj.insert("text".to_string(), Value::String(stamped));
            }
        }
    }
    batch
}

/// `HostFn` factory plus the sub-agent flag: `app.question.*`
/// frames from a sub-agent caller are denied with the explicit
/// top-level-only redirect error before the feature-gate check, so a raw
/// `host({...})` call cannot bypass the description/prelude pruning and the
/// error never misleads with "disabled in settings".
///
/// `pub` (re-exported as `intent_acp::make_workspace_host_for_bridge`) so
/// the background hook scheduler in `intent-services` applies the same
/// sub-agent gate to hooks owned by background/delegated sessions.
/// `eval_budget` is the wall-clock budget of the enclosing eval (the hook
/// runner's per-run timeout); bindings that bound a wait by the eval budget
/// (`ws.script.run`) derive their ceiling from it, so every caller must pass
/// its real budget.
///
/// `owner` is required: every frame runs with `Caller::Agent { owner }`
/// bound, whatever scope the eval itself runs in. A hook run is daemon work
/// (`Caller::Daemon`), but its `ws.*` calls act for the hook's owner, so
/// every agent-only service check (the last-top-level retire guard,
/// self-queue redaction, repository admission, …) holds from a hook exactly
/// as it does in the owner's own turn — no per-method allowlist to keep in
/// sync. Hook-only exceptions are capability removals in the runner's
/// feature set, never a different identity.
pub fn make_workspace_host_for_bridge(
    api: Arc<dyn WorkspaceApi>,
    workspace_id: WorkspaceId,
    owner: AgentId,
    turn_attachments: Option<Arc<TurnAttachmentRegistry>>,
    agent_features: AgentFeaturesSettings,
    is_sub_agent: bool,
    eval_budget: Duration,
) -> HostFn {
    make_workspace_host_with_pending(
        api,
        workspace_id,
        Some(owner),
        turn_attachments,
        agent_features,
        is_sub_agent,
        eval_budget,
        None,
        None,
        None,
        None,
        &super::workspace_api_docs::WORKSPACE_API_DOCS_V1,
    )
}

/// [`make_workspace_host_for_bridge`] plus the binding-time attachment
/// collector (monorepo#2637): when `pending` is wired, every host frame whose
/// result carries `__mcpContentItems` gets its resource items nonce-stamped
/// and collected immediately, so `dispatch_workspace_api` registers them at
/// the tool result regardless of what the agent's JS returns. Private —
/// only the `workspace_api` dispatch wires a collector. `eval_budget` is the
/// wall-clock budget of the enclosing eval, threaded to the bindings; its
/// clock starts HERE (both callers build the host immediately before the
/// eval), so a binding dispatched late in the eval sees only the remaining
/// time (intent-hq/intent#5387). `docs` shapes `ws.help` replies for the
/// session's harness version; hook runs get the shared text.
#[expect(clippy::too_many_arguments)]
fn make_workspace_host_with_pending(
    api: Arc<dyn WorkspaceApi>,
    workspace_id: WorkspaceId,
    caller_agent_id: Option<AgentId>,
    turn_attachments: Option<Arc<TurnAttachmentRegistry>>,
    agent_features: AgentFeaturesSettings,
    is_sub_agent: bool,
    eval_budget: Duration,
    pending: Option<PendingAttachments>,
    router: Option<Arc<dyn super::HostFrameRouter>>,
    ledger: Option<CallLedger>,
    interactive_wait: Option<intent_js::InteractiveWaitBudget>,
    docs: &'static dyn super::workspace_api_docs::WorkspaceApiDocs,
) -> HostFn {
    let features = Arc::new(agent_features);
    let eval_budget = super::bindings::EvalBudget::starting_now(eval_budget);
    Arc::new(move |arg| {
        let api = api.clone();
        let workspace_id = workspace_id.clone();
        let caller = caller_agent_id.clone();
        let registry = turn_attachments.clone();
        let features = features.clone();
        let pending = pending.clone();
        let router = router.clone();
        let interactive_wait = interactive_wait.clone();
        let allow_elicitation = interactive_wait.is_some();
        let caller_scope = caller_agent_id
            .clone()
            .map(|agent_id| intent_core::Caller::Agent { agent_id });
        // Take the frame's sequence number NOW — synchronously, while the JS
        // engine is invoking `host()` — so parallel calls
        // (`Promise.all([...])`) keep call order even when an earlier call's
        // dispatch awaits I/O and resolves later.
        let seq = pending.as_ref().map(|p| {
            let mut state = p.lock().unwrap();
            let seq = state.next_seq;
            state.next_seq += 1;
            seq
        });
        // Recorded when the frame first runs, like `seq`; a frame never run
        // before the script ends never ran its call either.
        let slot = ledger.as_ref().map(|ledger| {
            let method = arg.get("method").and_then(Value::as_str).unwrap_or("?");
            (ledger.clone(), ledger.start(method))
        });
        let help = arg.get("method").and_then(Value::as_str) == Some("help.get");
        let frame = async move {
            let claimed = router.as_ref().and_then(|router| {
                let method = arg.get("method").and_then(Value::as_str)?;
                let args = arg.get("args").cloned().unwrap_or(Value::Null);
                router.route(method, &args)
            });
            let result = match claimed {
                Some(claimed) => claimed.await,
                None => {
                    workspace_host_dispatch(
                        api,
                        workspace_id,
                        caller,
                        registry,
                        &features,
                        is_sub_agent,
                        allow_elicitation,
                        eval_budget,
                        arg,
                    )
                    .await
                }
            };
            let result = match result {
                Ok(Value::String(text)) if help => Ok(Value::String(docs.help(text))),
                result => result,
            };
            if let Some((ledger, slot)) = &slot {
                ledger.finish(*slot, &result);
            }
            match (result, &pending, seq) {
                (Ok(mut value), Some(pending), Some(seq)) => {
                    collect_binding_attachments(&mut value, pending, seq);
                    Ok(value)
                }
                (result, ..) => result,
            }
        };
        // Box `frame` before scoping so `workspace_host_dispatch`'s state
        // machine is never copied by value on the stack inside `TaskLocal::scope`.
        let frame: BoxFuture<'static, std::result::Result<Value, String>> = Box::pin(frame);
        let frame: BoxFuture<'static, std::result::Result<Value, String>> = match interactive_wait {
            Some(budget) => Box::pin(intent_js::scope_interactive_wait(budget, frame)),
            None => frame,
        };
        // Bind the frame's agent as its caller (multiplayer w1) around the
        // whole frame, routed or dispatched, so the identity a service sees
        // is the host's agent no matter which scope invoked `host()`: the
        // `workspace_api` turn already runs as that agent, and a hook run
        // (`Caller::Daemon`) or remote-node call must not lend the frame a
        // different identity. Work a binding spawns inherits it.
        let frame: BoxFuture<'static, std::result::Result<Value, String>> = match caller_scope {
            Some(caller) => Box::pin(intent_core::with_caller(caller, frame)),
            None => frame,
        };
        frame
    })
}

/// Binding-time collection (monorepo#2637): when a host frame's result
/// carries `__mcpContentItems`, stamp a fresh nonce into each resource item
/// (mutating the value the agent's JS will see, so a returned envelope
/// carries the SAME nonce) and stash the canonical payloads in the
/// per-invocation collector under the frame's call-order sequence number.
/// `dispatch_workspace_api` drains the collector (sorted by that number)
/// into the registry when the tool call completes.
fn collect_binding_attachments(value: &mut Value, pending: &PendingAttachments, seq: u64) {
    let Some(items) = value
        .get_mut("__mcpContentItems")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    let batch = stamp_and_collect(items, &HashSet::new());
    if !batch.is_empty() {
        pending.lock().unwrap().entries.push((seq, batch));
    }
}

/// The dispatch-layer denial for a sub-agent's `app.question.*` frame —
/// routes routine questions to conversation and reserves attention for stalled work.
pub(super) const SUB_AGENT_QUESTION_DENIED: &str =
    "ws.app.question.ask is only available to top-level agents — use ordinary conversation \
     with your parent for routine clarification and plan approval; reserve \
     ws.agent.requestDiscussion for an issue in concrete assigned work that leaves you \
     unsure how to proceed without a user/coordinator decision. Check available context \
     and use your judgment for routine choices first; report completed or progressing \
     work with ws.agent.reportToParent";

/// The dispatch-layer denial for a sub-agent's `secret.*` frame (PROTOCOL
/// §5.56): secrets belong to the top-level agent that asked the user.
pub(super) const SUB_AGENT_SECRET_DENIED: &str =
    "ws.secret is only available to top-level agents — a sub-agent cannot ask the user for \
     secrets or use another agent's secrets. Report the need to your parent with \
     ws.agent.reportToParent so it can request the secret and run the command itself";

/// The dispatch-layer denial for a sub-agent's sibling-workspace proposal.
pub(super) const SUB_AGENT_PROPOSE_SIBLING_DENIED: &str =
    "ws.workspace.proposeSibling is only available to foreground top-level agents — report the opportunity to your parent with ws.agent.reportToParent";

/// The dispatch-layer denial for a sub-agent's proposal apply: only the
/// foreground top-level agent that proposed a sibling can apply it.
pub(super) const SUB_AGENT_APPLY_PROPOSAL_DENIED: &str =
    "ws.workspace.applyProposal is only available to foreground top-level agents — a proposal can only be applied by the agent that proposed it on the user's instruction";

/// The dispatch-layer denial for a sub-agent's `agent.create` frame with
/// `topLevel: true` — creating independent top-level agents is a
/// top-level-agent capability.
pub(super) const SUB_AGENT_CREATE_TOP_LEVEL_DENIED: &str =
    "ws.agent.create with topLevel: true is only available to top-level agents — use \
     ws.agent.create (without topLevel) or ws.agent.delegate to start sub-agents instead";

/// Route one `host({method, args})` frame to a `WorkspaceApi` method via
/// [`super::bindings::try_dispatch`], which owns the per-namespace method →
/// trait mapping. Sub-agent `app.question.*` frames and methods gated by a
/// disabled `[agentFeatures]` toggle are denied before dispatch.
#[expect(clippy::too_many_arguments)]
async fn workspace_host_dispatch(
    api: Arc<dyn WorkspaceApi>,
    workspace_id: WorkspaceId,
    caller_agent_id: Option<AgentId>,
    turn_attachments: Option<Arc<TurnAttachmentRegistry>>,
    agent_features: &AgentFeaturesSettings,
    is_sub_agent: bool,
    allow_elicitation: bool,
    eval_budget: super::bindings::EvalBudget,
    arg: Value,
) -> std::result::Result<Value, String> {
    let method = arg
        .get("method")
        .and_then(Value::as_str)
        .ok_or_else(|| "host: `method` is required".to_string())?;
    // Sub-agent question gate FIRST: the redirect error must win over the
    // feature-gate denial (a sub-agent bridge's effective features force
    // `structuredQuestions` off, which would otherwise claim the frame with
    // a misleading "disabled in settings").
    if is_sub_agent && method.starts_with("app.question.") {
        return Err(format!("host: {SUB_AGENT_QUESTION_DENIED}"));
    }
    if is_sub_agent && method.starts_with("secret.") {
        return Err(format!("host: {SUB_AGENT_SECRET_DENIED}"));
    }
    if is_sub_agent && method == "workspace.proposeSibling" {
        return Err(format!("host: {SUB_AGENT_PROPOSE_SIBLING_DENIED}"));
    }
    if is_sub_agent && method == "workspace.applyProposal" {
        return Err(format!("host: {SUB_AGENT_APPLY_PROPOSAL_DENIED}"));
    }
    // Top-level-only rule for creating independent top-level agents (the
    // arg-conditional `agent.create` + `topLevel: true` path): like the
    // question gate, this redirect must win over the feature-gate denial so
    // a sub-agent gets the actionable message rather than a settings
    // complaint.
    let create_top_level = method == "agent.create"
        && arg
            .get("args")
            .and_then(|a| a.get("topLevel"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
    if is_sub_agent && create_top_level {
        return Err(format!("host: {SUB_AGENT_CREATE_TOP_LEVEL_DENIED}"));
    }
    // Arg-conditional `peerAgents` gate for create-with-topLevel: plain
    // `agent.create` is never feature-gated, so the method-level
    // `denied_feature` table cannot express this split.
    if create_top_level && !agent_features.peer_agents {
        return Err(
            "host: `agent.create` with topLevel: true is disabled in settings \
             (agentFeatures.peerAgents = false)"
                .to_string(),
        );
    }
    if let Some(feature) = super::tools::denied_feature(agent_features, method) {
        return Err(format!(
            "host: method `{method}` is disabled in settings ({feature} = false)"
        ));
    }
    // Retired-caller guard: retirement lands mid-turn (`ws.agent.retire` is
    // terminal by contract, but the ACP stream only stops at the turn
    // boundary), so without this check the retiring turn could keep issuing
    // workspace_api calls after the mark landed. Fail closed on every
    // subsequent frame from a retired caller — the same inertness the
    // service layer enforces for inbound interaction. The send bindings run
    // this same read INSIDE their spawned, budget-bounded delivery
    // (`RETIRED_SEND_METHODS`): awaited here it would be one more
    // cancellable store read on the send path (intent-hq/intent#5387).
    if !super::bindings::RETIRED_SEND_METHODS.contains(&method) {
        if let Some(caller) = caller_agent_id.as_ref() {
            if api.agent_is_retired(caller.clone()).await {
                return Err(retired_caller_error());
            }
        }
    }
    let args = arg.get("args").cloned().unwrap_or(Value::Null);
    if let Some(v) = super::bindings::try_dispatch(
        &api,
        &workspace_id,
        caller_agent_id.as_ref(),
        turn_attachments.as_ref(),
        agent_features,
        is_sub_agent,
        allow_elicitation,
        eval_budget,
        method,
        &args,
    )
    .await?
    {
        return Ok(v);
    }
    Err(format!("host: unknown method `{method}`"))
}

/// The error every `workspace_api` frame from a retired caller fails with —
/// shared by the dispatch guard above and the send bindings' deferred check.
pub(crate) fn retired_caller_error() -> String {
    "host: this agent session is retired — the session is inert and no further \
     workspace_api calls run (only the user can restore it via agent.restore)"
        .to_string()
}

/// Success MCP tool result for `workspace_api`: a single text content block
/// with `isError: false`.
fn workspace_api_success(text: &str) -> Value {
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": false,
    })
}

/// Error MCP tool result for `workspace_api`: a single text content block
/// with `isError: true`. JS-side failures are surfaced as tool results
/// (not JSON-RPC protocol errors) to mirror the reference TS tool.
fn workspace_api_error(text: &str) -> Value {
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": true,
    })
}

/// Render a [`JsError`] into the reference tool's error-text style. Syntax
/// errors and `Cannot read properties of undefined` `TypeErrors` get a
/// clearer human-facing rewrite; everything else falls through as `Error: …`.
fn format_js_error(err: &JsError) -> String {
    match err {
        JsError::Timeout { ms } => format!("Error: javascript execution timed out after {ms}ms"),
        JsError::Engine(msg) => format!("Error: {msg}"),
        JsError::Runtime(msg) => {
            if looks_like_syntax_error(msg) {
                format!(
                    "SyntaxError in your code: {msg}. Check for unclosed brackets, braces, quotes, or template literals."
                )
            } else if msg.contains("TypeError")
                && msg.contains("Cannot read properties of undefined")
            {
                // Reference message: name the missing property to help the
                // agent notice the wrong namespace on `ws.*`.
                let prop = extract_missing_prop(msg);
                match prop {
                    Some(p) => format!(
                        "TypeError: Attempted to call '{p}' on an undefined object. Check that the namespace exists on the `ws` object (e.g. ws.workspace)."
                    ),
                    None => format!("TypeError: {msg}"),
                }
            } else {
                format!("Error: {msg}")
            }
        }
    }
}

/// `QuickJS` reports syntax errors as bare `Error: ...` with an indicative
/// phrase in the body (e.g. `unexpected token`, `expected identifier`),
/// unlike V8 which stamps `SyntaxError:` on the message. Match both so the
/// friendlier prefix still triggers on either engine.
fn looks_like_syntax_error(msg: &str) -> bool {
    msg.contains("SyntaxError")
        || msg.contains("unexpected token")
        || msg.contains("expected identifier")
        || msg.contains("unexpected end of input")
        || msg.contains("Unexpected end of input")
        || msg.contains("Invalid or unexpected token")
}

/// Pull the property name out of a `Cannot read properties of undefined
/// (reading 'foo')` `TypeError` message, matching the reference regex.
fn extract_missing_prop(msg: &str) -> Option<String> {
    let key = "(reading '";
    let start = msg.find(key)? + key.len();
    let rest = &msg[start..];
    let end = rest.find('\'')?;
    Some(rest[..end].to_string())
}

#[cfg(test)]
mod pending_attachment_order_tests {
    use super::*;

    fn attachment(name: &str) -> TurnAttachment {
        TurnAttachment {
            id: new_attachment_id(),
            policy: AttachmentPolicy::AtToolResult,
            mime_type: "application/vnd.intent.proposal+json".into(),
            uri: format!("intent-proposal://test/{name}"),
            name: name.to_string(),
            text: "{}".into(),
        }
    }

    /// Parallel `host()` calls can resolve out of order (`Promise.all` where
    /// the first call awaits I/O the second does not); the drain must yield
    /// call order — the frame sequence number — not completion order.
    #[test]
    fn drain_yields_call_order_not_completion_order() {
        let mut state = PendingAttachmentState::default();
        let (seq_a, seq_b) = (state.next_seq, state.next_seq + 1);
        state.next_seq += 2;
        // Completion order reversed: the second call's batch lands first.
        state.entries.push((seq_b, vec![attachment("Second")]));
        state.entries.push((seq_a, vec![attachment("First")]));
        let drained = state.drain_in_call_order();
        assert_eq!(
            drained.iter().map(|a| a.name.as_str()).collect::<Vec<_>>(),
            vec!["First", "Second"]
        );
        assert!(state.entries.is_empty(), "drain empties the collector");
    }
}

#[cfg(test)]
mod timeout_override_tests {
    use super::*;

    #[test]
    fn unset_keeps_default() {
        assert_eq!(workspace_api_timeout_from(None), WORKSPACE_API_TIMEOUT);
    }

    #[test]
    fn positive_millis_override() {
        assert_eq!(
            workspace_api_timeout_from(Some("120000")),
            Duration::from_secs(120)
        );
        assert_eq!(
            workspace_api_timeout_from(Some(" 500 ")),
            Duration::from_millis(500)
        );
    }

    #[test]
    fn invalid_values_keep_default() {
        for raw in ["0", "-5", "abc", "", "1.5"] {
            assert_eq!(
                workspace_api_timeout_from(Some(raw)),
                WORKSPACE_API_TIMEOUT,
                "raw={raw:?}"
            );
        }
    }
}

#[cfg(test)]
mod interactive_wait_tests {
    use super::*;
    use intent_core::BoxFuture;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::oneshot;

    struct DelayedMcpApi {
        reply_rx: Mutex<Option<oneshot::Receiver<Value>>>,
        started_tx: Mutex<Option<oneshot::Sender<()>>>,
        dropped: Arc<AtomicBool>,
        enters_elicitation: bool,
    }

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl WorkspaceApi for DelayedMcpApi {
        fn mcp_list_servers(
            &self,
            _workspace_id: Option<WorkspaceId>,
        ) -> BoxFuture<'_, intent_core::Result<Value>> {
            Box::pin(async {
                // Yield once so any sibling promise spawned in the same JS turn
                // is polled into its interactive elicitation wait before we return.
                tokio::task::yield_now().await;
                Ok(json!({ "servers": [] }))
            })
        }

        fn mcp_call_tool(
            &self,
            _server_id: String,
            _tool_name: String,
            _args: Value,
            _timeout_ms: Option<u64>,
            _workspace_id: Option<WorkspaceId>,
            interactive_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, intent_core::Result<Value>> {
            assert!(
                interactive_agent_id.is_some(),
                "interactive workspace_api turn must pass caller agent id for elicitation"
            );
            let rx = self.reply_rx.lock().unwrap().take().expect("single call");
            let started = self.started_tx.lock().unwrap().take();
            let dropped = self.dropped.clone();
            let enters_elicitation = self.enters_elicitation;
            Box::pin(async move {
                let _flag = DropFlag(dropped);
                let _guard = if enters_elicitation {
                    intent_js::enter_interactive_wait()
                } else {
                    None
                };
                if let Some(tx) = started {
                    let _ = tx.send(());
                }
                Ok(rx.await.expect("response delivered"))
            })
        }
    }

    #[tokio::test]
    async fn interactive_elicitation_wait_survives_past_js_eval_timeout() {
        let (reply_tx, reply_rx) = oneshot::channel();
        let (started_tx, started_rx) = oneshot::channel();
        let api: Arc<dyn WorkspaceApi> = Arc::new(DelayedMcpApi {
            reply_rx: Mutex::new(Some(reply_rx)),
            started_tx: Mutex::new(Some(started_tx)),
            dropped: Arc::new(AtomicBool::new(false)),
            enters_elicitation: true,
        });
        let eval_budget = Duration::from_millis(80);
        let server = WorkspaceMcpServer::new(api, WorkspaceId::from("ws-elicit"))
            .with_caller_agent_id(Some(AgentId::from("agent-elicit")))
            .with_workspace_api_timeout(eval_budget);

        let responder = tokio::spawn(async move {
            started_rx.await.unwrap();
            // Respond well after the 80ms JS eval budget + 250ms outer safety margin.
            tokio::time::sleep(Duration::from_millis(450)).await;
            let _ = reply_tx.send(json!({
                "content": [{ "type": "text", "text": "approved-after-budget" }]
            }));
        });

        let resp = server
            .handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "workspace_api",
                    "arguments": {
                        "summary": "Call MCP tool with slow user elicitation",
                        "code": "return await ws.mcp.callTool('srv-1', 'confirm_action', {});"
                    }
                }
            }))
            .await
            .expect("response");
        responder.await.unwrap();

        assert_ne!(
            resp["result"]["isError"].as_bool(),
            Some(true),
            "interactive elicitation wait should not time out at JS eval budget: {resp}"
        );
        let text = resp["result"]["content"][0]["text"].as_str().unwrap_or("");
        assert!(
            text.contains("approved-after-budget"),
            "expected elicitation result in tool output: {text}"
        );
    }

    #[tokio::test]
    async fn ordinary_slow_mcp_call_still_times_out_at_js_eval_budget() {
        let (_reply_tx, reply_rx) = oneshot::channel();
        let (started_tx, mut started_rx) = oneshot::channel();
        let dropped = Arc::new(AtomicBool::new(false));
        let api: Arc<dyn WorkspaceApi> = Arc::new(DelayedMcpApi {
            reply_rx: Mutex::new(Some(reply_rx)),
            started_tx: Mutex::new(Some(started_tx)),
            dropped: dropped.clone(),
            enters_elicitation: false,
        });
        let eval_budget = Duration::from_millis(80);
        let server = WorkspaceMcpServer::new(api, WorkspaceId::from("ws-elicit"))
            .with_caller_agent_id(Some(AgentId::from("agent-elicit")))
            .with_workspace_api_timeout(eval_budget);

        let resp = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            server.handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "workspace_api",
                    "arguments": {
                        "summary": "Slow non-elicitation MCP tool call",
                        "code": "return await ws.mcp.callTool('srv-1', 'slow_network_tool', {});"
                    }
                }
            })),
        )
        .await
        .expect("ordinary slow MCP call must still time out at eval budget")
        .expect("response");

        let _ = started_rx.try_recv();
        assert_eq!(
            resp["result"]["isError"].as_bool(),
            Some(true),
            "ordinary slow MCP call without elicitation must fail with timeout: {resp}"
        );
        let text = resp["result"]["content"][0]["text"].as_str().unwrap_or("");
        assert!(
            text.contains("timed out"),
            "expected timeout error for slow non-elicitation MCP call: {text}"
        );
        assert!(
            dropped.load(Ordering::SeqCst),
            "timed-out MCP call future must be dropped"
        );
    }

    #[tokio::test]
    async fn parallel_js_hot_loop_is_still_killed_during_active_elicitation() {
        let (_reply_tx, reply_rx) = oneshot::channel();
        let (started_tx, mut started_rx) = oneshot::channel();
        let dropped = Arc::new(AtomicBool::new(false));
        let api: Arc<dyn WorkspaceApi> = Arc::new(DelayedMcpApi {
            reply_rx: Mutex::new(Some(reply_rx)),
            started_tx: Mutex::new(Some(started_tx)),
            dropped: dropped.clone(),
            enters_elicitation: true,
        });
        let eval_budget = Duration::from_millis(120);
        let server = WorkspaceMcpServer::new(api, WorkspaceId::from("ws-elicit"))
            .with_caller_agent_id(Some(AgentId::from("agent-elicit")))
            .with_workspace_api_timeout(eval_budget);

        let resp = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            server.handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {
                    "name": "workspace_api",
                    "arguments": {
                        "summary": "Parallel hot loop while elicitation is open",
                        "code": "const p = ws.mcp.callTool('srv-1', 'confirm_action', {}); await ws.mcp.listServers(); while (true) {} return await p;"
                    }
                }
            })),
        )
        .await
        .expect("parallel JS hot loop must be interrupted at eval_budget even during elicitation")
        .expect("response");

        assert!(
            started_rx.try_recv().is_ok(),
            "elicitation guard must have been actively entered before the hot loop was interrupted"
        );
        assert_eq!(
            resp["result"]["isError"].as_bool(),
            Some(true),
            "parallel hot loop must time out: {resp}"
        );
        let text = resp["result"]["content"][0]["text"].as_str().unwrap_or("");
        assert!(
            text.contains("timed out"),
            "expected timeout error for parallel hot loop: {text}"
        );
        assert!(
            dropped.load(Ordering::SeqCst),
            "interrupted eval must drop the in-flight elicitation future"
        );
    }

    #[tokio::test]
    async fn cancelling_dispatch_drops_in_flight_interactive_mcp_call() {
        let (_reply_tx, reply_rx) = oneshot::channel();
        let (started_tx, started_rx) = oneshot::channel();
        let dropped = Arc::new(AtomicBool::new(false));
        let api: Arc<dyn WorkspaceApi> = Arc::new(DelayedMcpApi {
            reply_rx: Mutex::new(Some(reply_rx)),
            started_tx: Mutex::new(Some(started_tx)),
            dropped: dropped.clone(),
            enters_elicitation: true,
        });
        let server = WorkspaceMcpServer::new(api, WorkspaceId::from("ws-elicit"))
            .with_caller_agent_id(Some(AgentId::from("agent-elicit")))
            .with_workspace_api_timeout(Duration::from_millis(80));

        let handle = tokio::spawn(async move {
            let _ = server
                .handle_message(&json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "workspace_api",
                        "arguments": {
                            "summary": "Aborted elicitation call",
                            "code": "return await ws.mcp.callTool('srv-1', 'confirm_action', {});"
                        }
                    }
                }))
                .await;
        });

        started_rx.await.unwrap();
        handle.abort();
        let _ = handle.await;
        assert!(
            dropped.load(Ordering::SeqCst),
            "aborting dispatch must drop the in-flight interactive mcp_call_tool future"
        );
    }
}

#[cfg(test)]
#[path = "dispatch_owner_scope_tests.rs"]
mod owner_scope_tests;

#[cfg(test)]
#[path = "dispatch_toon_golden_tests.rs"]
mod toon_golden_tests;
