//! Transport-agnostic JSON-RPC 2.0 router (PROTOCOL §3, §9).
//!
//! [`handle_message`] takes a single request string and returns the response
//! string, or `None` for notifications (a request without an `id` member).
//! Envelope validation, the notification-vs-request distinction, and the
//! `-32700/-32600/-32601/-32602/-32603` error matrix all live here so every
//! transport (UDS today, WS/TLS later) shares one code path.
//!
//! Discovery/configuration requests may carry optional routing-only `workspaceId`
//! (docs/protocol/workspace-routing.md). These handlers deliberately consume only
//! their semantic selectors: catalogs/settings/capabilities/client registry remain
//! daemon-wide, and specialist project writes still require explicit scope/path.
//! No workspace lookup or extra service argument is needed for this metadata.
//!
//! Selected resource continuations likewise accept optional routing context:
//! agent/terminal/upload/export/search IDs keep selecting the resource, and the
//! service authorizes its actual owner. In particular, source export follow-ups
//! retain their exportId/seq/archiveSource semantics without a workspace lookup.

use intent_core::{
    AgentCreateExtra, AgentDelegateInput, AgentId, AgentWakeCreateOptions, AgentWakeOrCreateInput,
    ClientId, ContextItem, Error, EventQueryParams, MessageOrigin, NoteAddInput, NoteCreate,
    NoteEditInput, NoteEditLinesInput, NoteId, NoteUpdateInput, RepoRef, ScriptCreateParams,
    ScriptMode, TaskAgentLink, WorkspaceApi, WorkspaceCreate, WorkspaceGitRootId, WorkspaceId,
    WorkspaceUpdate,
};
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::time::Instant;
use tracing::Instrument;

/// Target of the per-dispatch profiling span wrapped around [`dispatch`] in
/// [`handle_message`]. Matched (together with [`RPC_DISPATCH_SPAN_NAME`]) by
/// the statement-count / duration profiling layer installed by the `intentd`
/// composition root, which attributes `sqlx::query` statement events and
/// wall-clock duration to the active RPC and WARNs when either exceeds its
/// budget. Logging only — no wire-contract impact.
pub const RPC_DISPATCH_SPAN_TARGET: &str = "intent_transport::rpc_dispatch";
/// Name of the per-dispatch profiling span (the literal passed to
/// `info_span!` in [`handle_message`]).
pub const RPC_DISPATCH_SPAN_NAME: &str = "rpc_dispatch";

/// Record the current [`crate::context::RpcOrigin`] on an `rpc_dispatch` span
/// declared with empty `transport` / `conn_id` / `client_id` fields, so the
/// `rpc_profile` WARNs and every event inside the span name the caller.
pub(crate) fn record_rpc_origin(span: &tracing::Span) {
    let Some(origin) = crate::context::current_rpc_origin() else {
        return;
    };
    span.record("transport", origin.transport.as_str());
    if let Some(conn_id) = origin.conn_id {
        span.record("conn_id", conn_id);
    }
    if let Some(client_id) = &origin.client_id {
        span.record("client_id", client_id.as_str());
    }
}
/// Optional string field on the per-dispatch profiling span naming the
/// request VARIANT a handler served (intent-hq/intent#5531): today only
/// `agent.list` records it — `default`, `includeRetired`, `retiredOnly`, or
/// `scope=<bin>` (+ ` parentAgentId` when the delegated read is narrowed) —
/// so the profiling layer's oversize / slow WARNs say which read shape
/// overflowed. Flags only, never ids or payload. Absent on every other
/// dispatch.
pub const RPC_REQUEST_SHAPE_FIELD: &str = "request_shape";

const PARSE_ERROR: i32 = -32700;
const INVALID_REQUEST: i32 = -32600;
const METHOD_NOT_FOUND: i32 = -32601;
const INVALID_PARAMS: i32 = -32602;
/// A serialized response exceeded [`crate::MAX_OUTBOUND_MESSAGE_BYTES`] and was
/// replaced with this error so the client fails fast instead of timing out on
/// a dropped frame.
const OVERSIZED_RESPONSE: i32 = -32010;

/// A JSON-RPC error to surface to the client.
struct RpcErr {
    code: i32,
    message: String,
    data: Option<Value>,
}

fn rpc(code: i32, message: impl Into<String>) -> RpcErr {
    RpcErr {
        code,
        message: message.into(),
        data: None,
    }
}

/// `-32602` for bad or missing request params, carrying the machine-readable
/// discriminator `error.data.code = "invalid-params"` (monorepo#1320).
fn invalid_params(message: impl Into<String>) -> RpcErr {
    RpcErr {
        code: INVALID_PARAMS,
        message: message.into(),
        data: Some(json!({ "code": "invalid-params" })),
    }
}

/// `-32602` for a lookup of an entity that does not exist, carrying the
/// machine-readable discriminator `error.data.code = "not-found"` so clients
/// can distinguish deletion from bad params (monorepo#1320).
fn not_found(message: impl Into<String>) -> RpcErr {
    RpcErr {
        code: INVALID_PARAMS,
        message: message.into(),
        data: Some(json!({ "code": "not-found" })),
    }
}

/// An integral JSON number at or above `min`, accepting integral floats
/// (`10.0`) like the reference `Number.isInteger`; anything else is `None`.
fn json_integer_at_least(value: &Value, min: u64) -> Option<u64> {
    let n = value.as_u64().or_else(|| {
        let f = value.as_f64()?;
        // Integral, non-negative and below 2^53 → exact in u64.
        #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let n =
            (f.fract() == 0.0 && (0.0..9_007_199_254_740_992.0).contains(&f)).then_some(f as u64);
        n
    })?;
    (n >= min).then_some(n)
}

/// `maxContentBytes` on `note.get` / `note.subscribe` (truncated note reads):
/// absent or `null` → `None` (the unbounded read, byte-identical); a positive
/// integer → the UTF-8 byte limit; anything else → the documented `-32602`.
pub(crate) fn max_content_bytes_param(
    params: &Map<String, Value>,
) -> std::result::Result<Option<usize>, &'static str> {
    match params.get("maxContentBytes") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => json_integer_at_least(v, 1)
            .map(|n| Some(usize::try_from(n).unwrap_or(usize::MAX)))
            .ok_or("maxContentBytes must be a positive integer"),
    }
}

/// `offset` / `maxBytes` on `agent.getMessageBlock` (capped and paged block
/// reads, PROTOCOL §5.5): absent or `null` → the default; `offset` a
/// non-negative integer, `maxBytes` a positive integer (clamped later);
/// anything else → the documented `-32602`.
fn parse_message_block_page(
    params: &Map<String, Value>,
) -> std::result::Result<intent_core::MessageBlockPage, RpcErr> {
    let offset = match params.get("offset") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            json_integer_at_least(v, 0)
                .ok_or_else(|| invalid_params("offset must be a non-negative integer"))?,
        ),
    };
    let max_bytes = match params.get("maxBytes") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            json_integer_at_least(v, 1)
                .ok_or_else(|| invalid_params("maxBytes must be a positive integer"))?,
        ),
    };
    Ok(intent_core::MessageBlockPage { offset, max_bytes })
}

/// `maxBytes` on `git.diffs` / `git.branchDiff` (§5.6 "Response budget"):
/// a positive integer sets the packed result's budget (the daemon clamps it into
/// [64 KiB, 480,000]); absent / `null` → `None` (the 480,000-byte default);
/// anything else → `-32602`.
fn git_diff_max_bytes(params: &Map<String, Value>) -> Result<Option<usize>, RpcErr> {
    match params.get("maxBytes") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => json_integer_at_least(v, 1)
            .map(|n| Some(usize::try_from(n).unwrap_or(usize::MAX)))
            .ok_or_else(|| invalid_params("maxBytes must be a positive integer".to_string())),
    }
}

fn parse_max_content_bytes(
    params: &Map<String, Value>,
) -> std::result::Result<Option<usize>, RpcErr> {
    max_content_bytes_param(params).map_err(invalid_params)
}

/// The page a list read serves (bounded reads, `server.capabilities.boundedReads`):
/// `limit` is clamped into `1..=max` (default `default`); `nextToken` must be
/// a non-empty string.
fn parse_page_request(
    params: &Map<String, Value>,
    default: usize,
    max: usize,
) -> std::result::Result<intent_core::note_read_bounds::PageRequest, RpcErr> {
    let limit = opt_positive_usize(params, "limit")?;
    let next_token = match params.get("nextToken") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        Some(_) => return Err(invalid_params("nextToken must be a non-empty string")),
    };
    Ok(intent_core::note_read_bounds::PageRequest::new(
        limit, default, max, next_token,
    ))
}

/// Bounded-reads write guard: a whole-content write (`note.setContent`, the
/// content arm of `note.update`) to a note whose default read is cut
/// ([`intent_core::note_read_bounds::note_default_read_is_cut`]) must send
/// `baseContentBytes`. A client that read the note by default saw only the
/// cut prefix; without the guard its save would replace the full text.
/// `-32602` with `error.data.code: "content-base-required"`; a note that
/// cannot be read is left to the write's own error.
async fn require_base_for_cut_note(
    api: &dyn WorkspaceApi,
    ws: &WorkspaceId,
    note_id: &NoteId,
    base_content_bytes: Option<u64>,
) -> std::result::Result<(), RpcErr> {
    if base_content_bytes.is_some() {
        return Ok(());
    }
    let Ok(note) = api.get_note(ws.clone(), note_id.clone()).await else {
        return Ok(());
    };
    if !intent_core::note_read_bounds::note_default_read_is_cut(&note) {
        return Ok(());
    }
    Err(RpcErr {
        code: INVALID_PARAMS,
        message: "baseContentBytes is required to replace the content of a note larger than the read budget".to_string(),
        data: Some(json!({
            "code": "content-base-required",
            "contentBytes": note.content.len(),
        })),
    })
}

/// An optional positive integer param (`startLine`, `maxLines`, `limit`):
/// absent or `null` → `None`; a positive integer → its value; anything else
/// → `-32602 "<name> must be a positive integer"`.
fn opt_positive_usize(
    params: &Map<String, Value>,
    name: &str,
) -> std::result::Result<Option<usize>, RpcErr> {
    match params.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => json_integer_at_least(v, 1)
            .map(|n| Some(usize::try_from(n).unwrap_or(usize::MAX)))
            .ok_or_else(|| invalid_params(format!("{name} must be a positive integer"))),
    }
}

/// `baseContentBytes` on whole-content note writes (truncated-read write
/// guard): absent or `null` → unguarded; a non-negative integer → the
/// writer's base size; anything else → the documented `-32602`.
fn parse_base_content_bytes(
    params: &Map<String, Value>,
) -> std::result::Result<Option<u64>, RpcErr> {
    match params.get("baseContentBytes") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => json_integer_at_least(v, 0)
            .map(Some)
            .ok_or_else(|| invalid_params("baseContentBytes must be a non-negative integer")),
    }
}

/// Map a domain [`Error`] to its JSON-RPC representation (§9). Internal errors
/// surface as `-32603 "Internal error"` carrying the original cause in `data`.
fn domain_to_rpc(e: Error) -> RpcErr {
    match e {
        Error::ExecutionAuthorization {
            source,
            authorization,
        } => {
            let code = match source.as_ref() {
                Error::CloneFailed { .. } | Error::SourceControlUnauthorized { .. } => {
                    source.code()
                }
                _ => -32603,
            };
            let data_code = match source.as_ref() {
                Error::CloneFailed { category, .. } => category.as_str(),
                Error::SourceControlUnauthorized { .. } => "source-control-unauthorized",
                _ => "host-execution-authorization",
            };
            RpcErr {
                code,
                message: authorization.message(),
                data: Some(json!({
                    "code": data_code, "executionAuthorization": authorization,
                })),
            }
        }
        Error::Internal(msg) | Error::GitAuthorization(msg) => RpcErr {
            code: -32603,
            message: "Internal error".to_string(),
            data: Some(Value::String(msg)),
        },
        ref e @ Error::PathNotFound { .. } => RpcErr {
            code: -32603,
            message: "Internal error".to_string(),
            data: Some(Value::String(e.to_string())),
        },
        // Optimistic-concurrency conflict: -32005 carrying the current entity
        // under `data.current` so the client can reconcile (PROTOCOL §4, §5.6).
        Error::Conflict { current } => RpcErr {
            code: -32005,
            message: "Conflict".to_string(),
            data: Some(json!({ "code": "conflict", "current": current })),
        },
        // Unresolvable base ref during checkout provisioning: same -32602 code
        // and human message as before, plus machine-readable data so clients
        // stop matching on prose (monorepo#761).
        ref e @ Error::BaseRefUnresolvable { ref base_ref } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "base-ref-unresolvable", "baseRef": base_ref })),
        },
        // Guarded whole-content note write whose base size did not match the
        // resolved base (or the base is unknown): -32602 with the documented
        // machine-readable data, no write ("Truncated note reads").
        ref e @ Error::ContentBaseMismatch {
            base_content_bytes,
            resolved_base_bytes,
        } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({
                "code": "content-base-mismatch",
                "baseContentBytes": base_content_bytes,
                "resolvedBaseBytes": resolved_base_bytes,
            })),
        },
        // Provider profile failure (§5.54): -32602 (or -32603 for an
        // unreadable profile file) with the service-built `data` verbatim —
        // `data.code` plus `fieldErrors` / `inUse` / `providerRef`.
        // No node can run the requested placement: the documented -32602
        // with `data.code: "placement-unavailable"` and the alternatives.
        ref e @ Error::PlacementUnavailable(ref failure) => RpcErr {
            code: e.code(),
            message: failure.message(),
            data: Some(failure.data()),
        },
        // No exposed machine offers the requested model: -32602 with
        // `data.code: "model-unavailable"` and what each machine has.
        ref e @ Error::ModelUnavailable(ref failure) => RpcErr {
            code: e.code(),
            message: failure.message(),
            data: Some(failure.data()),
        },
        // Backend and machine share no node-link version: -32602 with
        // `data.code: "machine-update-required"` and the side to update.
        ref e @ Error::MachineUpdateRequired(ref failure) => RpcErr {
            code: e.code(),
            message: failure.message(),
            data: Some(failure.data()),
        },
        // The WSS listener is stopped (`executor.mint` has no routes to
        // report): -32603 with `data.code: "listener-down"`, as on
        // `pairing.getInfo`.
        ref e @ Error::ListenerDown => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "listener-down" })),
        },
        // An exposed-machine request failed (`machine-unreachable` with the
        // routes tried, `machine-revoked`, `machine-in-use`): the
        // service-built `data` verbatim.
        ref e @ (Error::RemoteMachine(ref failure)
        | Error::ProviderProfile(ref failure)
        | Error::ConfirmationRequired(ref failure)) => RpcErr {
            code: e.code(),
            message: failure.message.clone(),
            data: Some(failure.data.clone()),
        },
        // Classified clone/provisioning failure: human message carries the
        // sanitized git stderr tail, `data.code` carries the machine-readable
        // category so clients stop showing a bare "Internal error"
        // (monorepo#826).
        ref e @ Error::CloneFailed {
            category,
            ref detail,
        } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": category.as_str(), "detail": detail })),
        },
        // Failed workspace base refresh (§9.2): readable message (the
        // variant's Display, already redacted by the producer) plus the
        // machine-readable `base-refresh-failed` envelope.
        ref e @ Error::BaseRefreshFailed(ref failure) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({
                "code": "base-refresh-failed",
                "category": failure.category.as_str(),
                "detail": failure.detail,
                "baseRef": failure.base_ref,
                "remote": failure.remote,
            })),
        },
        // Missing voice provider API key: same -32603 code and "Internal
        // error" message as before (deliberately not the variant's Display,
        // which carries the detail), plus machine-readable `data.code` with
        // the descriptive text preserved in `data.detail` (monorepo#1448).
        ref e @ Error::VoiceNotConfigured { ref detail } => RpcErr {
            code: e.code(),
            message: "Internal error".to_string(),
            data: Some(json!({ "code": "voice-no-api-key", "detail": detail })),
        },
        // Local Whisper model not downloaded: the same envelope with its
        // own data code, so clients offer the download, not a key prompt.
        ref e @ Error::VoiceModelMissing { ref detail } => RpcErr {
            code: e.code(),
            message: "Internal error".to_string(),
            data: Some(json!({ "code": "voice-whisper-model-missing", "detail": detail })),
        },
        // `git.showFile` on a non-blob tree entry (gitlink / tree): -32602
        // with machine-readable `data = { code: "not-a-file", path, mode }`
        // so clients can route submodule pins to a dedicated presentation
        // instead of matching on prose (monorepo#1739).
        ref e @ Error::NotAFile { ref path, ref mode } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "not-a-file", "path": path, "mode": mode })),
        },
        // Mutation on a retired workspace (§5.1 "Retired workspaces"):
        // -32602 with `data = { code: "workspace-retired", workspaceId }`.
        ref e @ Error::WorkspaceRetired { ref workspace_id } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "workspace-retired", "workspaceId": workspace_id })),
        },
        // `workspace.retire` on a non-worktree checkout (§5.1): -32602 with
        // `data = { code: "retire-unsupported", checkoutMode? }`.
        ref e @ Error::RetireUnsupported {
            ref checkout_mode,
            plain_folder,
            ..
        } => {
            let mut data = json!({ "code": "retire-unsupported" });
            if let Some(mode) = checkout_mode {
                data["checkoutMode"] = json!(mode);
            }
            if plain_folder {
                data["plainFolder"] = json!(true);
            }
            RpcErr {
                code: e.code(),
                message: e.to_string(),
                data: Some(data),
            }
        }
        // A standalone checkout's retire refused for now (§5.1): -32602 with
        // `data = { code: "retire-refused", reason, ... }`.
        ref e @ Error::RetireRefused(ref refusal) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(refusal.wire_data()),
        },
        // An operation needing git or a forge on a plain-folder workspace
        // (§5.1 "Plain-folder workspaces"): -32602 with `data = { code:
        // "plain-folder-unsupported", operation }`.
        ref e @ Error::PlainFolderUnsupported { operation } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "plain-folder-unsupported", "operation": operation })),
        },
        // Workspace lineage (§5.1): -32602 with `data = { code:
        // "parent-workspace-not-found", parentWorkspaceId }`.
        ref e @ Error::ParentWorkspaceNotFound {
            ref parent_workspace_id,
        } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({
                "code": "parent-workspace-not-found",
                "parentWorkspaceId": parent_workspace_id,
            })),
        },
        // Retired per-agent CoW isolation (`methods/nodes.md` "Errors and
        // retirement gates"): -32602 with `data = { code: "isolation-removed" }`.
        ref e @ Error::IsolationRemoved => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "isolation-removed" })),
        },
        // `isolated: true` with a shared-checkout option (`methods/nodes.md`
        // "Isolated sub-agents"): -32602 `isolated-conflict`.
        ref e @ Error::IsolatedConflict(_) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "isolated-conflict" })),
        },
        // Plain-folder create shape rejection (§5.1 "Plain-folder
        // workspaces"): -32602 with `data = { code: "invalid-params" }`.
        ref e @ Error::PlainFolderInvalidParams(_) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "invalid-params" })),
        },
        // Plain-folder create path rejection (§5.1): -32602 with
        // `data = { code: "plain-folder-path-rejected", reason, path,
        // repositoryRoot? }`.
        ref e @ Error::PlainFolderPathRejected(ref rejection) => {
            let mut data = json!({
                "code": "plain-folder-path-rejected",
                "reason": rejection.reason.as_str(),
                "path": rejection.path,
            });
            if let Some(root) = &rejection.repository_root {
                data["repositoryRoot"] = json!(root);
            }
            RpcErr {
                code: e.code(),
                message: e.to_string(),
                data: Some(data),
            }
        }
        // Opportunistic warm rejected because one is already in flight:
        // -32603 with machine-readable `data = { code: "warm-in-flight",
        // owner, repo }` naming the repo currently being warmed, so the FE
        // can stay silent without matching on prose.
        ref e @ Error::WarmInFlight {
            ref owner,
            ref repo,
        } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "warm-in-flight", "owner": owner, "repo": repo })),
        },
        // `agent.completeOnce` queued past its own timeout at the daemon-wide
        // ephemeral-adapter bound: -32603 with machine-readable
        // `data = { code: "adapter-busy", provider, waitedMs, limit }` so a
        // client tells daemon saturation apart from a slow model — and knows
        // the retry is safe, since nothing was spawned (monorepo#2062).
        ref e @ Error::AdapterBusy {
            ref provider,
            waited_ms,
            limit,
        } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({
                "code": "adapter-busy",
                "provider": provider,
                "waitedMs": waited_ms,
                "limit": limit,
            })),
        },
        // Provider-generic auth typed errors (§5.27): -32603 with the stable
        // `data = { code, provider, host }` so the FE keys its PAT fallback
        // and "credential rejected" presentation on `data.code`, not prose.
        ref e @ Error::DeviceGrantUnsupported {
            ref provider,
            ref host,
        } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({
                "code": "device-grant-unsupported",
                "provider": provider,
                "host": host,
            })),
        },
        ref e @ Error::HostMembershipRequired => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "host-membership-required" })),
        },
        ref e @ Error::ConversationGoal(goal_error) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: goal_error.data(),
        },
        ref e @ (Error::SecretRequest { code, .. } | Error::AgentCompact { code, .. }) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": code })),
        },
        ref e @ Error::SteerUnsupported { ref agent_id } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "steer-unsupported", "agentId": agent_id })),
        },
        ref e @ (Error::IdentityMismatch | Error::IdentityInUse) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(
                json!({ "code": if matches!(e, Error::IdentityMismatch) { "identity-mismatch" } else { "identity-in-use" } }),
            ),
        },
        ref e @ Error::SourceControlUnauthorized {
            ref provider,
            ref host,
        } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({
                "code": "source-control-unauthorized",
                "provider": provider,
                "host": host,
            })),
        },
        // -32602 discriminator (monorepo#1320): `data.code` distinguishes a
        // nonexistent entity from bad request params; messages are unchanged.
        e @ Error::NotFound(_) => not_found(e.to_string()),
        e @ (Error::InvalidParams(_) | Error::InvalidInput(_)) => invalid_params(e.to_string()),
        // Capability refusal (multiplayer w3): the same `-32003 "Forbidden"`
        // envelope the connection-level allowlist emits, with the reason in
        // `data.detail` so a client cannot tell the two refusals apart by
        // code or message.
        // Intent apps (§5.60): the typed refusal travels as given.
        Error::App(app) => RpcErr {
            code: app.rpc_code,
            message: app.message,
            data: Some(app.data),
        },
        Error::Forbidden(detail) => RpcErr {
            code: crate::catalog::FORBIDDEN_ERROR_CODE,
            message: crate::catalog::FORBIDDEN_ERROR_MESSAGE.to_string(),
            data: Some(json!({ "code": "forbidden", "detail": detail })),
        },
        // Node mode: the same `-32003` envelope the connection-level
        // node-mode gate emits, `data.code: "node-mode"`.
        Error::NodeMode(detail) => RpcErr {
            code: crate::catalog::FORBIDDEN_ERROR_CODE,
            message: crate::catalog::NODE_MODE_ERROR_MESSAGE.to_string(),
            data: Some(crate::catalog::node_mode_error_data(&detail)),
        },
        // Orchestrator mode (nodes.md "Orchestrator mode"): local work is
        // refused with `data.code: "orchestrator-mode"`.
        Error::OrchestratorMode(detail) => RpcErr {
            code: crate::catalog::FORBIDDEN_ERROR_CODE,
            message: format!("Not available on an orchestrator: {detail}"),
            data: Some(crate::catalog::orchestrator_mode_error_data(&detail)),
        },
        // A cloud tenant (`TenantKind::Cloud`): a path Intent cloud manages
        // instead of this server, `data.code: "cloud-managed"`.
        Error::CloudManaged(detail) => RpcErr {
            code: crate::catalog::FORBIDDEN_ERROR_CODE,
            message: crate::catalog::CLOUD_MANAGED_ERROR_MESSAGE.to_string(),
            data: Some(crate::catalog::cloud_managed_error_data(&detail)),
        },
        // Tenant object storage errors (PROTOCOL §9): structured `data.code`
        // on existing numeric codes.
        ref e @ Error::StorageQuota { current, max } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({
                "code": "storage-quota",
                "limit": "bytes",
                "current": current,
                "max": max,
            })),
        },
        ref e @ Error::StorageBusy(_) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({
                "code": "storage-busy",
                "retryable": true,
            })),
        },
        ref e @ Error::StorageUnavailable(_) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({
                "code": "storage-unavailable",
                "retryable": true,
            })),
        },
        // workspace.md "Local folders on an orchestrator": the exact
        // documented message, `data.code: "orchestrator-mode"`.
        ref e @ Error::OrchestratorLocalFolder => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "orchestrator-mode" })),
        },
        // §5.27 "Creating repositories": a taken name is `-32602`
        // `repo-name-taken`.
        ref e @ Error::RepoNameTaken(_) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "repo-name-taken" })),
        },
        // Invite / identity-only join refusal (multiplayer w4): the kind's
        // own code with the stable `data.code` so an invite client can route
        // "expired" / "pin mismatch" / "denied" without matching on prose.
        ref e @ Error::Invite(kind) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": kind.as_str() })),
        },
        // Identity-proof refusal (guest half): `-32603` with the stable
        // `data.code` (`<provider>-not-connected` / `-scope-missing` /
        // `-unreachable`) so the join flow can route "sign in" vs "retry"
        // without matching on prose.
        ref e @ Error::IdentityProof(kind) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": kind.as_str() })),
        },
        // Identity-proof refusal (host half, protocol 10.8): the forge will
        // not serve the proof to this host — `data.host` names the instance
        // so the guest can be told which connection the host lacks.
        ref e @ Error::IdentityUnverifiable { ref host } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "identity-unverifiable", "host": host })),
        },
        // Forge rate limiting — every cause the source-control layer
        // classifies as `RateLimited` (REST primary 403/429, secondary-limit
        // 403s, GraphQL RATE_LIMIT) on `github.getUser`, the identity-proof
        // methods and PR reads: same `-32603` code and human message, plus
        // the stable `data.code` so clients route "wait for the limit to
        // reset" instead of prompting a sign-in (intent-hq/intent#5627).
        ref e @ Error::RateLimited(_) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "rate-limited" })),
        },
        // Linear integration failures (§5.28, §9): `-32603` with the human
        // message and stable `data.code` (`not-configured`, `rate-limited`,
        // `unauthorized`) so clients branch on typed codes instead of
        // matching English prose.
        ref e @ Error::Linear { kind, .. } => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": kind.as_str() })),
        },
        ref e @ Error::ProviderRequest(_) => RpcErr {
            code: e.code(),
            message: e.to_string(),
            data: Some(json!({ "code": "provider-error" })),
        },
        other => RpcErr {
            code: other.code(),
            message: other.to_string(),
            data: None,
        },
    }
}

/// Classification of one parsed JSON-RPC envelope — the single implementation
/// of the §3/§9 envelope-validity rules. Consumed by [`handle_message`], which
/// maps each failure to its exact `-32600` message, and by the dispatch
/// pre-check in `conn.rs`, which only needs valid-vs-not.
pub(crate) enum EnvelopeCheck<'a> {
    /// The frame is JSON but not an object (answered with id `null`).
    NotObject,
    /// `jsonrpc` is missing or not exactly `"2.0"`. The request id is echoed
    /// only when its type is valid, else `null`.
    BadJsonRpc { echo_id: Value },
    /// `method` is missing, not a string, or empty (same id-echo rule as
    /// [`EnvelopeCheck::BadJsonRpc`]).
    BadMethod { echo_id: Value },
    /// `id` is present but not a string, number, or null — an invalid id is
    /// never echoed, so the response id is `null`.
    BadId,
    /// The envelope is valid and may be dispatched. `is_notification` is true
    /// when the `id` member is absent entirely (`id: null` is a request).
    Valid {
        echo_id: Value,
        method: &'a str,
        is_notification: bool,
    },
}

/// Classify a parsed frame against the envelope-validity rules (§3, §9):
/// `jsonrpc` must be exactly `"2.0"`, `method` a non-empty string, and `id` —
/// when present — a string, number, or null. Failures are reported in
/// jsonrpc → method → id order, matching the message precedence in
/// [`handle_message`].
pub(crate) fn check_envelope(value: &Value) -> EnvelopeCheck<'_> {
    let Some(obj) = value.as_object() else {
        return EnvelopeCheck::NotObject;
    };
    let id_member = obj.get("id");
    let id_type_ok = match id_member {
        None => true,
        Some(v) => v.is_string() || v.is_number() || v.is_null(),
    };
    let echo_id = match id_member {
        Some(v) if id_type_ok => v.clone(),
        _ => Value::Null,
    };
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return EnvelopeCheck::BadJsonRpc { echo_id };
    }
    let method = obj
        .get("method")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty());
    let Some(method) = method else {
        return EnvelopeCheck::BadMethod { echo_id };
    };
    if !id_type_ok {
        return EnvelopeCheck::BadId;
    }
    EnvelopeCheck::Valid {
        echo_id,
        method,
        is_notification: id_member.is_none(),
    }
}

/// Handle one JSON-RPC frame. Returns `Some(response)` for requests and `None`
/// for notifications (including unknown / failed ones, per §3.4).
pub async fn handle_message(api: &dyn WorkspaceApi, message: &str) -> Option<String> {
    prepare_message(api, message)
        .await
        .map(PreparedReply::into_frame)
}

/// Classification comes from dispatch/encoding, never from response JSON.
pub(crate) struct PreparedReply {
    pub(crate) frame: String,
    pub(crate) service: Option<(
        intent_core::repository_request::RepositoryReadReplyKind,
        Value,
    )>,
}

impl PreparedReply {
    pub(crate) fn transport(frame: String) -> Self {
        Self {
            frame,
            service: None,
        }
    }

    pub(crate) fn into_frame(self) -> String {
        self.frame
    }
}

fn prepared_error(id: &Value, code: i32, message: &str, data: Option<Value>) -> PreparedReply {
    PreparedReply::transport(error_string(id, code, message, data))
}

/// A final local refusal uses the existing domain-error encoder and size cap.
pub(crate) fn delivery_error(id: &Value, error: Error) -> String {
    encode_dispatch_result(
        id,
        "",
        false,
        Err(domain_to_rpc(error)),
        crate::MAX_OUTBOUND_MESSAGE_BYTES,
    )
    .frame
    .expect("a request error has a frame")
}

pub(crate) async fn prepare_message(
    api: &dyn WorkspaceApi,
    message: &str,
) -> Option<PreparedReply> {
    let value: Value = match serde_json::from_str(message) {
        Ok(v) => v,
        // Parse errors are always answered with id null (§9), even for
        // would-be notifications — notification status is not yet known.
        Err(_) => {
            return Some(prepared_error(
                &Value::Null,
                PARSE_ERROR,
                "Parse error",
                None,
            ))
        }
    };

    // Envelope validation (-32600). Answered even for notification-shaped
    // frames: notification status is not trusted until the envelope is valid.
    let (echo_id, method, is_notification) = match check_envelope(&value) {
        EnvelopeCheck::NotObject => {
            return Some(prepared_error(
                &Value::Null,
                INVALID_REQUEST,
                "Invalid Request: expected an object",
                None,
            ))
        }
        EnvelopeCheck::BadJsonRpc { echo_id } => {
            return Some(prepared_error(
                &echo_id,
                INVALID_REQUEST,
                "Invalid Request: jsonrpc must be \"2.0\"",
                None,
            ))
        }
        EnvelopeCheck::BadMethod { echo_id } => {
            return Some(prepared_error(
                &echo_id,
                INVALID_REQUEST,
                "Invalid Request: method must be a non-empty string",
                None,
            ))
        }
        EnvelopeCheck::BadId => {
            return Some(prepared_error(
                &Value::Null,
                INVALID_REQUEST,
                "Invalid Request: id must be a string, number, or null",
                None,
            ))
        }
        EnvelopeCheck::Valid {
            echo_id,
            method,
            is_notification,
        } => (echo_id, method, is_notification),
    };

    if intent_core::sandbox_idle::remaining().is_some() && crate::catalog::is_client_use(method) {
        intent_core::sandbox_idle::record_use();
    }

    // params: object kept as-is; positional array coerced to {}; absent/null
    // treated as empty; any other scalar is invalid (§3.1).
    let params: Map<String, Value> = match value.get("params") {
        Some(Value::Object(m)) => m.clone(),
        None | Some(Value::Null | Value::Array(_)) => Map::new(),
        Some(_) => {
            if is_notification {
                return None;
            }
            return Some(prepared_error(
                &echo_id,
                INVALID_PARAMS,
                "Invalid params",
                Some(json!({ "code": "invalid-params" })),
            ));
        }
    };

    // Keep one span alive through dispatch AND response encoding. The writer
    // queue consumes the returned frame later, so queue latency is deliberately
    // excluded from `encode_elapsed_ms`. `request_shape` is recorded by the
    // handlers that opt in (see [`RPC_REQUEST_SHAPE_FIELD`]) so the
    // rpc_profile WARNs can attribute an oversize / slow dispatch to a
    // request variant — flags only, never payload.
    let span = tracing::info_span!(
        target: RPC_DISPATCH_SPAN_TARGET,
        RPC_DISPATCH_SPAN_NAME,
        method,
        request_shape = tracing::field::Empty,
        response_bytes = tracing::field::Empty,
        encode_elapsed_ms = tracing::field::Empty,
        oversized_replacement = tracing::field::Empty,
        encode_failed = tracing::field::Empty,
        transport = tracing::field::Empty,
        conn_id = tracing::field::Empty,
        client_id = tracing::field::Empty,
    );
    record_rpc_origin(&span);
    let profile_span = span.clone();
    async move {
        // On a replica every step runs inside its request-write scope: the
        // replica gate, the gates, home routing and dispatch alike
        // (`WorkspaceApi::replica_scope`), except a call already inside a
        // scope (it keeps that one) and the reads of state that is per
        // process by decision (`ReplicaDecision::LocalUnscoped`). Boxed off
        // this frame, so it cannot grow the request future.
        let replica = api.is_replica();
        let replica_log = if replica
            && !intent_core::request_scope::is_set()
            && crate::replica_gate::call_decision(method, &params, false)
                != crate::replica_gate::ReplicaDecision::LocalUnscoped
        {
            api.replica_scope()
        } else {
            None
        };
        let result = match replica_log {
            Some(log) => {
                crate::stack_frame::boxed_await(|| {
                    intent_core::request_scope::scope(
                        log,
                        gated_dispatch(api, method, &params, true),
                    )
                })
                .await
            }
            None => gated_dispatch(api, method, &params, replica).await,
        };
        let kind = if result.is_ok() {
            intent_core::repository_request::RepositoryReadReplyKind::Result
        } else {
            intent_core::repository_request::RepositoryReadReplyKind::ServiceError
        };
        let encode_started = Instant::now();
        let encoded = encode_dispatch_result(
            &echo_id,
            method,
            is_notification,
            result,
            crate::MAX_OUTBOUND_MESSAGE_BYTES,
        );
        let encode_elapsed_ms = if is_notification {
            0
        } else {
            millis_u64(encode_started.elapsed().as_millis())
        };
        profile_span.record(
            "response_bytes",
            u64::try_from(encoded.response_bytes).unwrap_or(u64::MAX),
        );
        profile_span.record("encode_elapsed_ms", encode_elapsed_ms);
        profile_span.record("oversized_replacement", encoded.oversized_replacement);
        profile_span.record("encode_failed", encoded.encode_failed);
        encoded.frame.map(|frame| {
            if encoded.oversized_replacement || encoded.encode_failed {
                PreparedReply::transport(frame)
            } else {
                PreparedReply {
                    frame,
                    service: Some((kind, echo_id)),
                }
            }
        })
    }
    .instrument(span)
    .await
}

/// A home call's failure as this daemon answers it: the machine's error
/// unchanged, a local refusal as any domain error.
fn home_call_to_rpc(failure: intent_core::node_link::HomeCallFailure) -> RpcErr {
    match failure {
        intent_core::node_link::HomeCallFailure::Local(error) => domain_to_rpc(error),
        intent_core::node_link::HomeCallFailure::Home(error) => RpcErr {
            code: i32::try_from(error.code).unwrap_or(-32603),
            message: error.message,
            data: error.data,
        },
    }
}

/// The JSON-RPC error frame of a call the workspace's home failed, for
/// the fast paths that route to the home outside [`dispatch`].
pub(crate) fn home_failure_frame(
    id: &Value,
    failure: intent_core::node_link::HomeCallFailure,
) -> String {
    let err = home_call_to_rpc(failure);
    error_string(id, err.code, &err.message, err.data)
}

fn millis_u64(millis: u128) -> u64 {
    u64::try_from(millis.min(u128::from(u64::MAX))).unwrap_or(u64::MAX)
}

struct ResponseEncoding {
    frame: Option<String>,
    /// Serialized size of the intended envelope. For a hard-cap replacement,
    /// this remains the rejected envelope's size rather than the small error
    /// frame's size so profiling retains the payload-cost signal.
    response_bytes: usize,
    oversized_replacement: bool,
    encode_failed: bool,
}

/// Encode a dispatched result and apply the hard response cap. Notifications
/// have no envelope, therefore all response-encoding metrics are zero/false.
fn encode_dispatch_result(
    id: &Value,
    method: &str,
    is_notification: bool,
    result: Result<Value, RpcErr>,
    max_response_bytes: usize,
) -> ResponseEncoding {
    if is_notification {
        return ResponseEncoding {
            frame: None,
            response_bytes: 0,
            oversized_replacement: false,
            encode_failed: false,
        };
    }

    let encoded = match result {
        Ok(value) => success_frame(id, &value),
        Err(err) => error_frame(id, err.code, &err.message, err.data),
    };
    let response_bytes = encoded.frame.len();
    if response_bytes > max_response_bytes {
        let replacement = oversized_response_frame(id, method, response_bytes, max_response_bytes);
        ResponseEncoding {
            frame: Some(replacement.frame),
            response_bytes,
            oversized_replacement: true,
            encode_failed: encoded.encode_failed || replacement.encode_failed,
        }
    } else {
        ResponseEncoding {
            frame: Some(encoded.frame),
            response_bytes,
            oversized_replacement: false,
            encode_failed: encoded.encode_failed,
        }
    }
}

async fn dispatch_desktop(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    let connection = intent_core::desktop::current_connection().ok_or_else(|| {
        domain_to_rpc(intent_core::Error::Forbidden(
            "Desktop client.hello is required".into(),
        ))
    })?;
    api.desktop_client_call(
        method.trim_start_matches("desktop.").to_string(),
        serde_json::Value::Object(params.clone()),
        connection,
    )
    .await
    .map_err(|e| RpcErr {
        code: e.numeric_code(),
        message: e.detail.clone(),
        data: Some(serde_json::to_value(e).expect("desktop error serializes")),
    })
}

fn discussion_optional_id(
    params: &Map<String, Value>,
    key: &str,
) -> std::result::Result<Option<String>, RpcErr> {
    params
        .get(key)
        .map(|v| {
            v.as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .ok_or_else(|| invalid_params(format!("{key} must be a non-empty string")))
        })
        .transpose()
}
fn discussion_limit(params: &Map<String, Value>) -> std::result::Result<u32, RpcErr> {
    params
        .get("limit")
        .map(|v| {
            v.as_u64()
                .filter(|n| (1..=100).contains(n))
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| invalid_params("limit must be an integer from 1 to 100"))
        })
        .transpose()
        .map(|v| v.unwrap_or(50))
}

/// Bytes a single-definition read may carry: the shared 480,000-byte page
/// budget, so the frame stays under the 500 KiB read payload budget.
const SINGLE_READ_BUDGET_BYTES: usize = 480_000;

/// `script.get` (bounded reads, §5.8): one definition, with a `command`
/// too big for one reply served in parts (`commandOffset` in,
/// `nextCommandOffset` out). Kept out of [`dispatch`] and awaited boxed, so
/// its locals do not grow `dispatch`'s debug-build poll frame.
async fn bounded_script_get(
    params: &Map<String, Value>,
    api: &dyn WorkspaceApi,
) -> Result<Value, RpcErr> {
    let ws = require_ws_note(params)?;
    let offset = match params.get("commandOffset") {
        None | Some(Value::Null) => 0,
        Some(v) => json_integer_at_least(v, 1)
            .map(|n| usize::try_from(n).unwrap_or(usize::MAX))
            .ok_or_else(|| invalid_params("commandOffset must be a positive integer"))?,
    };
    let mut row = api
        .script_get(ws, require_str_param(params, "scriptId")?)
        .await
        .map_err(domain_to_rpc)?;
    intent_core::text_field_page::page_text_field(
        &mut row,
        "command",
        offset,
        SINGLE_READ_BUDGET_BYTES,
    )
    .map_err(invalid_params)?;
    Ok(row)
}

/// Dispatch a validated request to the injected [`WorkspaceApi`].
/// `note.list` (bounded reads, §5.2). Kept out of [`dispatch`] and awaited
/// boxed, so its locals do not grow `dispatch`'s debug-build poll frame.
async fn bounded_note_list(
    api: &dyn WorkspaceApi,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    let ws_id = match params.get("workspaceId").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => WorkspaceId::from(s),
        _ => return Err(invalid_params("workspaceId is required")),
    };
    let projection = parse_note_list_projection(params)?;
    let page = parse_page_request(
        params,
        intent_core::note_read_bounds::NOTE_LIST_DEFAULT_LIMIT,
        intent_core::note_read_bounds::NOTE_LIST_MAX_LIMIT,
    )?;
    let notes = api.list_notes(&ws_id).await.map_err(domain_to_rpc)?;
    let (rows, next) = intent_core::note_read_bounds::note_list_page(
        notes,
        ws_id.as_str(),
        projection,
        None,
        &page,
        intent_core::note_read_bounds::NOTE_READ_BUDGET_BYTES,
    )
    .map_err(invalid_params)?;
    Ok(json!({ "notes": rows, "nextToken": next }))
}

/// `task.list` (§5.4). Without `limit` / `nextToken` the reply is the whole
/// list as before; with either it is one bounded page (bounded reads) as
/// `{ tasks, stats, nextToken }`, the read the `task.subscribe` snapshot's
/// `nextToken` continues through. Kept out of [`dispatch`] and awaited
/// boxed, so its locals do not grow `dispatch`'s debug-build poll frame.
async fn task_list(api: &dyn WorkspaceApi, params: &Map<String, Value>) -> Result<Value, RpcErr> {
    let ws = require_ws_note(params)?;
    let status = opt_str(params, "status");
    let paged = ["limit", "nextToken"]
        .iter()
        .any(|key| params.get(*key).is_some_and(|v| !v.is_null()));
    if !paged {
        let result = api.task_list(ws, status).await.map_err(domain_to_rpc)?;
        return Ok(json!({ "tasks": result.tasks, "stats": result.stats }));
    }
    let page = parse_page_request(
        params,
        intent_core::note_read_bounds::TASK_LIST_DEFAULT_LIMIT,
        intent_core::note_read_bounds::TASK_LIST_MAX_LIMIT,
    )?;
    let result = api
        .task_list_page(ws, status, page)
        .await
        .map_err(domain_to_rpc)?;
    Ok(json!({ "tasks": result.tasks, "stats": result.stats, "nextToken": result.next_token }))
}

/// `note.get` (bounded reads, §5.2). Kept out of [`dispatch`] and awaited
/// boxed, so its locals do not grow `dispatch`'s debug-build poll frame.
async fn bounded_note_get(
    api: &dyn WorkspaceApi,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    let ws = require_ws_note(params)?;
    let note_id = require_note_id(params)?;
    let max_content_bytes = parse_max_content_bytes(params)?;
    let content_offset = opt_positive_usize(params, "contentOffset")?.unwrap_or(0);
    match api.get_note(ws, note_id).await {
        // Bounded reads: whatever `maxContentBytes` asks for, the row
        // is cut to fit the read budget (`contentTruncated`), and
        // `nextContentOffset` reads the rest, so nothing is lost.
        Ok(note) => {
            let row = intent_core::note_read_bounds::note_get_row(
                &note,
                max_content_bytes,
                content_offset,
                intent_core::note_read_bounds::NOTE_READ_BUDGET_BYTES,
            )
            .map_err(|e| invalid_params(e.to_string()))?;
            Ok(json!({ "note": row }))
        }
        Err(Error::NotFound(_)) => Err(not_found("Note not found")),
        Err(e) => Err(domain_to_rpc(e)),
    }
}

/// `note.listTasks` (bounded reads, §5.2). Kept out of [`dispatch`] and awaited
/// boxed, so its locals do not grow `dispatch`'s debug-build poll frame.
async fn bounded_note_list_tasks(
    api: &dyn WorkspaceApi,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    let ws = require_ws_note(params)?;
    let note_id = require_note_id(params)?;
    let page = parse_page_request(
        params,
        intent_core::note_read_bounds::NOTE_TASKS_DEFAULT_LIMIT,
        intent_core::note_read_bounds::NOTE_TASKS_MAX_LIMIT,
    )?;
    let ws_key = ws.as_str().to_string();
    let note_key = note_id.as_str().to_string();
    let tasks = api
        .list_note_tasks(ws, note_id)
        .await
        .map_err(domain_to_rpc)?;
    // Bounded reads: one page as `{ tasks, nextToken }`.
    let (rows, next) = intent_core::note_read_bounds::note_tasks_page(
        &tasks,
        &ws_key,
        &note_key,
        &page,
        intent_core::note_read_bounds::NOTE_READ_BUDGET_BYTES,
    )
    .map_err(invalid_params)?;
    Ok(json!({ "tasks": rows, "nextToken": next }))
}

/// `note.lineAttribution.load` (bounded reads, §5.2). Kept out of [`dispatch`] and awaited
/// boxed, so its locals do not grow `dispatch`'s debug-build poll frame.
async fn bounded_line_attribution_load(
    api: &dyn WorkspaceApi,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    let ws = require_ws_note(params)?;
    let note_id = require_note_id(params)?;
    let window = intent_core::note_read_bounds::LineWindow {
        start_line: opt_positive_usize(params, "startLine")?,
        max_lines: opt_positive_usize(params, "maxLines")?,
        start_offset: None,
    };
    let data = api
        .line_attribution_load(ws, note_id)
        .await
        .map_err(domain_to_rpc)?;
    // Bare LineAttributionData | null so the FE gutter’s
    // `line-attribution:load` decoder round-trips as-is. A page
    // that holds fewer than every attributed line (a window, or the
    // read budget) adds `truncated` and `nextStartLine`.
    let Some(mut data) = data else {
        return Ok(Value::Null);
    };
    let page = intent_core::note_read_bounds::line_attribution_page(
        &mut data,
        window,
        intent_core::note_read_bounds::NOTE_READ_BUDGET_BYTES,
    );
    let mut value = to_result_value(&data)?;
    if page.truncated {
        if let Some(obj) = value.as_object_mut() {
            obj.insert("truncated".into(), Value::Bool(true));
            obj.insert("nextStartLine".into(), json!(page.next_start_line));
        }
    }
    Ok(value)
}

/// `comment.list` (bounded reads, §5.2). Kept out of [`dispatch`] and awaited
/// boxed, so its locals do not grow `dispatch`'s debug-build poll frame.
async fn bounded_comment_list(
    api: &dyn WorkspaceApi,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    let ws = require_ws_note(params)?;
    let note_id = require_note_id(params)?;
    let since = opt_str(params, "since");
    let author_type = opt_str(params, "authorType");
    let status = opt_str(params, "status");
    let include_comments = parse_bool(params, "includeComments");
    let page = parse_page_request(
        params,
        intent_core::note_read_bounds::COMMENT_LIST_DEFAULT_LIMIT,
        intent_core::note_read_bounds::COMMENT_LIST_MAX_LIMIT,
    )?;
    let ws_key = ws.as_str().to_string();
    let note_key = note_id.as_str().to_string();
    let result = api
        .comment_list(ws, note_id, since, author_type, status, include_comments)
        .await
        .map_err(domain_to_rpc)?;
    // Totals count every thread the filters keep, not just this page.
    let (rows, next) = intent_core::note_read_bounds::comment_list_page(
        result.threads,
        &ws_key,
        &note_key,
        &page,
        intent_core::note_read_bounds::NOTE_READ_BUDGET_BYTES,
    )
    .map_err(invalid_params)?;
    Ok(json!({
        "threads": rows,
        "totalThreads": result.total_threads,
        "totalComments": result.total_comments,
        "nextToken": next,
    }))
}

/// `crossWorkspace.readNote` (bounded reads, §5.2). Kept out of [`dispatch`] and awaited
/// boxed, so its locals do not grow `dispatch`'s debug-build poll frame.
async fn bounded_cross_workspace_read_note(
    api: &dyn WorkspaceApi,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    let ws = require_ws_note(params)?;
    let target = require_str_param(params, "targetWorkspaceId").map(WorkspaceId::from)?;
    let note_id = require_note_id(params)?;
    let window = intent_core::note_read_bounds::LineWindow {
        start_line: opt_positive_usize(params, "startLine")?,
        max_lines: opt_positive_usize(params, "maxLines")?,
        start_offset: opt_positive_usize(params, "startOffset")?,
    };
    api.cross_workspace_read_note(ws, target, note_id, window, true)
        .await
        .map_err(domain_to_rpc)
}

/// `note.update` with the cut-note write guard (bounded reads, §5.2). Kept out
/// of [`dispatch`] and awaited boxed: its locals live across two awaits.
async fn guarded_note_update(
    api: &dyn WorkspaceApi,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    let ws = require_ws_note(params)?;
    let note_id = require_note_id(params)?;
    let input = NoteUpdateInput {
        content: opt_str(params, "content"),
        title: opt_str(params, "title"),
        tags: opt_tags(params, "tags"),
        expected_version: opt_int(params, "expectedVersion"),
        base_content_bytes: parse_base_content_bytes(params)?,
    };
    if input.content.is_some() {
        crate::stack_frame::boxed_await(|| {
            require_base_for_cut_note(api, &ws, &note_id, input.base_content_bytes)
        })
        .await?;
    }
    let note = api
        .update_note(ws, note_id, input)
        .await
        .map_err(domain_to_rpc)?;
    Ok(json!({ "note": note }))
}

/// `note.setContent` with the cut-note write guard (bounded reads, §5.2). Kept out
/// of [`dispatch`] and awaited boxed: its locals live across two awaits.
async fn guarded_note_set_content(
    api: &dyn WorkspaceApi,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    let ws = require_ws_note(params)?;
    let note_id = require_note_id(params)?;
    let content = require_str_param(params, "content")?;
    let confirm = parse_confirm(params);
    let expected_version = opt_int(params, "expectedVersion");
    let base_content_bytes = parse_base_content_bytes(params)?;
    crate::stack_frame::boxed_await(|| {
        require_base_for_cut_note(api, &ws, &note_id, base_content_bytes)
    })
    .await?;
    let result = api
        .set_note_content_guarded(
            ws,
            note_id,
            content,
            confirm,
            expected_version,
            base_content_bytes,
            None,
        )
        .await
        .map_err(domain_to_rpc)?;
    to_result_value(&result)
}

/// The retired and plain-folder gates, home routing, then [`dispatch`]:
/// inside a request-write scope for an allow-listed method with the switch
/// on (`request_role`), unless the caller already runs it in one (a
/// replica's, `scoped`).
async fn gated_dispatch(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
    scoped: bool,
) -> Result<Value, RpcErr> {
    // Replica mode (stage D): a method this process does not serve is
    // refused before the retired and plain-folder gates and before home
    // routing, whose machine links only the lease holder has
    // (`replica_gate`).
    if api.is_replica()
        && crate::replica_gate::call_decision(method, params, false)
            == crate::replica_gate::ReplicaDecision::Refuse
    {
        let (code, message, data) =
            crate::replica_gate::refusal(method, api.replica_lease_holder().as_deref());
        return Err(RpcErr {
            code,
            message,
            data: Some(data),
        });
    }
    // Retired workspaces are read-only and plain-folder workspaces have
    // no git or forge (§5.1): refuse gated writes before any handler runs.
    let gate = match crate::retired_gate::check(api, method, params).await {
        Ok(()) => crate::plain_folder_gate::check(api, method, params).await,
        Err(e) => Err(e),
    };
    match gate {
        Ok(()) => match api.home_route(method, params).await {
            // The scoped arm is boxed off this frame, so it cannot grow the
            // request future.
            None => {
                match crate::request_role::request_write_scope(method, params).filter(|_| !scoped) {
                    Some(log) => {
                        crate::stack_frame::boxed_await(|| {
                            intent_core::request_scope::scope(log, dispatch(api, method, params))
                        })
                        .await
                    }
                    None => dispatch(api, method, params).await,
                }
            }
            Some(routed) => routed.map_err(home_call_to_rpc),
        },
        Err(e) => Err(domain_to_rpc(e)),
    }
}

/// Route `method` to its namespace's `*_methods` function (the text before
/// the first `.`).
///
/// In a debug build a poll frame reserves room for the locals of every
/// `match` arm, so one match over all methods reserved ~900 KiB per call.
/// Each namespace function is built off-frame by `boxed_await`, so a call
/// reserves only its own namespace's frame. Add a method's arm to its
/// namespace function; a new namespace needs a function and a route here.
/// `router::dispatch_stack_tests` guards the frame sizes.
async fn dispatch(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    let namespace = method
        .split_once('.')
        .map_or(method, |(namespace, _)| namespace);
    match namespace {
        "workspace" => {
            crate::stack_frame::boxed_await(|| workspace_methods(api, method, params)).await
        }
        "sourceControl" => {
            crate::stack_frame::boxed_await(|| source_control_methods(api, method, params)).await
        }
        "discussion" => {
            crate::stack_frame::boxed_await(|| discussion_methods(api, method, params)).await
        }
        "host" => crate::stack_frame::boxed_await(|| host_methods(api, method, params)).await,
        "executor" => {
            crate::stack_frame::boxed_await(|| executor_methods(api, method, params)).await
        }
        "remoteMachines" => {
            crate::stack_frame::boxed_await(|| remote_machines_methods(api, method, params)).await
        }
        "cloudMachines" => {
            crate::stack_frame::boxed_await(|| cloud_machines_methods(api, method, params)).await
        }
        "savedHosts" => {
            crate::stack_frame::boxed_await(|| saved_hosts_methods(api, method, params)).await
        }
        "remoteLinkTraffic" => {
            crate::stack_frame::boxed_await(|| remote_link_traffic_methods(api, method, params))
                .await
        }
        "client" => crate::stack_frame::boxed_await(|| client_methods(api, method, params)).await,
        "desktop" => crate::stack_frame::boxed_await(|| desktop_methods(api, method, params)).await,
        "repoConfig" => {
            crate::stack_frame::boxed_await(|| repo_config_methods(api, method, params)).await
        }
        "note" => crate::stack_frame::boxed_await(|| note_methods(api, method, params)).await,
        "task" => crate::stack_frame::boxed_await(|| task_methods(api, method, params)).await,
        "comment" => crate::stack_frame::boxed_await(|| comment_methods(api, method, params)).await,
        "event" => crate::stack_frame::boxed_await(|| event_methods(api, method, params)).await,
        "agent" => crate::stack_frame::boxed_await(|| agent_methods(api, method, params)).await,
        "secret" => crate::stack_frame::boxed_await(|| secret_methods(api, method, params)).await,
        "models" => crate::stack_frame::boxed_await(|| models_methods(api, method, params)).await,
        "stats" => crate::stack_frame::boxed_await(|| stats_methods(api, method, params)).await,
        "git" => crate::stack_frame::boxed_await(|| git_methods(api, method, params)).await,
        "gitRoot" => {
            crate::stack_frame::boxed_await(|| git_root_methods(api, method, params)).await
        }
        "repo" => crate::stack_frame::boxed_await(|| repo_methods(api, method, params)).await,
        "pr" => crate::stack_frame::boxed_await(|| pr_methods(api, method, params)).await,
        "github" => crate::stack_frame::boxed_await(|| github_methods(api, method, params)).await,
        "identity" => {
            crate::stack_frame::boxed_await(|| identity_methods(api, method, params)).await
        }
        "principal" => {
            crate::stack_frame::boxed_await(|| principal_methods(api, method, params)).await
        }
        "app" => crate::stack_frame::boxed_await(|| app_methods(api, method, params)).await,
        "presence" => {
            crate::stack_frame::boxed_await(|| presence_methods(api, method, params)).await
        }
        "push" => crate::stack_frame::boxed_await(|| push_methods(api, method)).await,
        "linear" => crate::stack_frame::boxed_await(|| linear_methods(api, method, params)).await,
        "sentry" => crate::stack_frame::boxed_await(|| sentry_methods(api, method, params)).await,
        "file-tracking" => {
            crate::stack_frame::boxed_await(|| file_tracking_methods(api, method, params)).await
        }
        "metrics" => crate::stack_frame::boxed_await(|| metrics_methods(api, method, params)).await,
        "settings" => {
            crate::stack_frame::boxed_await(|| settings_methods(api, method, params)).await
        }
        "system" => crate::stack_frame::boxed_await(|| system_methods(api, method, params)).await,
        "debug" => crate::stack_frame::boxed_await(|| debug_methods(api, method, params)).await,
        "providers" => {
            crate::stack_frame::boxed_await(|| providers_methods(api, method, params)).await
        }
        "unsloth" => crate::stack_frame::boxed_await(|| unsloth_methods(api, method, params)).await,
        "storage" => crate::stack_frame::boxed_await(|| storage_methods(api, method, params)).await,
        "voice" => crate::stack_frame::boxed_await(|| voice_methods(api, method, params)).await,
        "input" => crate::stack_frame::boxed_await(|| input_methods(api, method, params)).await,
        "accept-changes" => {
            crate::stack_frame::boxed_await(|| accept_changes_methods(api, method, params)).await
        }
        "search" => crate::stack_frame::boxed_await(|| search_methods(api, method, params)).await,
        "terminal" => {
            crate::stack_frame::boxed_await(|| terminal_methods(api, method, params)).await
        }
        "file" => crate::stack_frame::boxed_await(|| file_methods(api, method, params)).await,
        "media" => crate::stack_frame::boxed_await(|| media_methods(api, method, params)).await,
        "primitive" => {
            crate::stack_frame::boxed_await(|| primitive_methods(api, method, params)).await
        }
        "crossWorkspace" => {
            crate::stack_frame::boxed_await(|| cross_workspace_methods(api, method, params)).await
        }
        "script" => crate::stack_frame::boxed_await(|| script_methods(api, method, params)).await,
        "scriptMonitor" => {
            crate::stack_frame::boxed_await(|| script_monitor_methods(api, method, params)).await
        }
        "hook" => crate::stack_frame::boxed_await(|| hook_methods(api, method, params)).await,
        "prMonitor" => {
            crate::stack_frame::boxed_await(|| pr_monitor_methods(api, method, params)).await
        }
        "rules" => crate::stack_frame::boxed_await(|| rules_methods(api, method, params)).await,
        "specialist" => {
            crate::stack_frame::boxed_await(|| specialist_methods(api, method, params)).await
        }
        "skill" => crate::stack_frame::boxed_await(|| skill_methods(api, method, params)).await,
        "mcp" => crate::stack_frame::boxed_await(|| mcp_methods(api, method, params)).await,
        "plugin" => crate::stack_frame::boxed_await(|| plugin_methods(api, method, params)).await,
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn workspace_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "workspace.repositorySelection.capture" => {
            let input: intent_core::repository_request::RepositorySelectionQuery =
                serde_json::from_value(Value::Object(params.clone()))
                    .map_err(|e| invalid_params(e.to_string()))?;
            let r = api
                .repository_selection_capture(input)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(r))
        }
        "workspace.repositorySelection.save" => {
            let input: intent_core::repository_request::RepositorySelectionSaveQuery =
                serde_json::from_value(Value::Object(params.clone()))
                    .map_err(|e| invalid_params(e.to_string()))?;
            let r = api
                .repository_selection_save(input)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(r))
        }
        "workspace.repositorySelection.reset" => {
            let input: intent_core::repository_request::RepositorySelectionBoundQuery =
                serde_json::from_value(Value::Object(params.clone()))
                    .map_err(|e| invalid_params(e.to_string()))?;
            let r = api
                .repository_selection_reset(input)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(r))
        }
        "workspace.repositorySelection.reconcile" => {
            let input: intent_core::repository_request::RepositorySelectionBoundQuery =
                serde_json::from_value(Value::Object(params.clone()))
                    .map_err(|e| invalid_params(e.to_string()))?;
            let r = api
                .repository_selection_reconcile(input)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(r))
        }
        "workspace.repositorySelection.release" => {
            let input: intent_core::repository_request::RepositorySelectionBoundQuery =
                serde_json::from_value(Value::Object(params.clone()))
                    .map_err(|e| invalid_params(e.to_string()))?;
            let r = api
                .repository_selection_release(input)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(r))
        }
        "workspace.repositoryContext.capture" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_context_capture(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "workspace.repositoryContext" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_context(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "workspace.repositoryContext.release" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_context_release(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "workspace.list" => {
            let include_archived = params
                .get("includeArchived")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            // Retired rows are opt-in only (§5.1): `includeArchived` alone
            // never returns them.
            let include_retired = opt_bool_if_present(params, "includeRetired")?.unwrap_or(false);
            let filter = intent_core::WorkspaceListFilter::new(include_archived, include_retired);
            // Paged for every caller (§5.1 "Paged workspace lists"): the
            // reply always carries `nextToken` (`null` after the last page).
            let (limit, next_token) = list_page_params(params)?;
            let page = api
                .list_workspaces_page(filter, false, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({ "workspaces": page.workspaces, "nextToken": page.next_token }))
        }
        "workspace.findByPullRequest" => {
            let url = params
                .get("url")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid_params("Missing required parameter: url"))?;
            let include_retired = opt_bool_if_present(params, "includeRetired")?.unwrap_or(false);
            let workspaces = api
                .find_workspaces_by_pull_request(url.to_string(), include_retired)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({ "workspaces": workspaces }))
        }
        "workspace.get" => {
            let id = require_workspace_id(params)?;
            let ws = api.get_workspace(id).await.map_err(workspace_err)?;
            Ok(json!({ "workspace": ws }))
        }
        "workspace.listPullRequests" => {
            let id = require_workspace_id(params)?;
            let (limit, next_token) = list_page_params(params)?;
            let page = api
                .list_workspace_pull_requests(id, limit, next_token)
                .await
                .map_err(workspace_err)?;
            Ok(json!({
                "pullRequests": page.pull_requests,
                "total": page.total,
                "nextToken": page.next_token,
            }))
        }
        "workspace.create" => {
            // Agent ids are server-assigned: reject stale clients that still
            // send `initialAgent.agentId` before any provisioning runs.
            if params
                .get("initialAgent")
                .and_then(|a| a.get("agentId"))
                .is_some_and(|v| !v.is_null())
            {
                return Err(invalid_params(
                    "initialAgent.agentId: agent IDs are server-assigned and the field must be omitted",
                ));
            }
            let idempotency_key = opt_str(params, "idempotencyKey");
            let input: WorkspaceCreate = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            let res = api
                .create_workspace(input, idempotency_key)
                .await
                .map_err(workspace_err)?;
            let mut result = json!({ "workspace": res.workspace });
            if let Some(agent) = res.initial_agent {
                result["initialAgent"] = agent;
            }
            if let Some(imported) = res.imported_session {
                result["importedSession"] = json!(imported);
            }
            if let Some(origin) = res.proposal_origin {
                result["proposalOrigin"] = json!(origin);
            }
            // A placed initial agent's launch notice, as on `agent.create`.
            if let Some(notice) = res.notice {
                result["notice"] = json!(notice);
            }
            Ok(result)
        }
        "workspace.update" => {
            let id = require_workspace_id(params)?;
            let mut rest = params.clone();
            rest.remove("workspaceId");
            let update: WorkspaceUpdate = serde_json::from_value(Value::Object(rest))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            let ws = api
                .update_workspace(id, update)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "workspace": ws }))
        }
        "workspace.delete" => {
            let id = require_workspace_id(params)?;
            // Delete grace window (§5.1): `undoDelayMs > 0` schedules an
            // in-memory pending deletion instead of committing now. Absent
            // or 0 keeps the immediate-delete behavior byte-identical.
            let undo_delay_ms = match params.get("undoDelayMs") {
                None | Some(Value::Null) => 0,
                Some(v) => v.as_u64().ok_or_else(|| {
                    invalid_params("Invalid parameter: undoDelayMs must be a non-negative integer")
                })?,
            };
            if undo_delay_ms > 0 {
                let delete_at = api
                    .schedule_workspace_delete(id, undo_delay_ms)
                    .await
                    .map_err(workspace_err)?;
                Ok(json!({ "success": true, "scheduled": true, "deleteAt": delete_at }))
            } else {
                api.delete_workspace(id).await.map_err(workspace_err)?;
                Ok(json!({ "success": true }))
            }
        }
        "workspace.cancelDelete" => {
            let id = require_workspace_id(params)?;
            let cancelled = api
                .cancel_workspace_delete(id)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "cancelled": cancelled }))
        }
        "workspace.archive" => {
            let id = require_workspace_id(params)?;
            let ws = api
                .archive_workspace(id, None)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "workspace": ws }))
        }
        "workspace.setHome" => {
            let id = require_workspace_id(params)?;
            api.set_workspace_home(id, Value::Object(params.clone()))
                .await
                .map_err(workspace_err)
        }
        "workspace.retire" => {
            let id = require_workspace_id(params)?;
            let ws = api
                .retire_workspace(id, None)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "workspace": ws }))
        }
        "workspace.unarchive" => {
            let id = require_workspace_id(params)?;
            let ws = api.unarchive_workspace(id).await.map_err(workspace_err)?;
            Ok(json!({ "workspace": ws }))
        }
        "workspace.diskUsage" => {
            let id = require_workspace_id(params)?;
            let result = api.workspace_disk_usage(id).await.map_err(workspace_err)?;
            Ok(result)
        }
        "workspace.localChanges" => {
            let id = require_workspace_id(params)?;
            let result = api
                .workspace_local_changes(id)
                .await
                .map_err(workspace_err)?;
            Ok(result)
        }
        "workspace.transfer.plan" => {
            let id = require_workspace_id(params)?;
            let plan = api
                .workspace_transfer_plan(id)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "plan": plan }))
        }
        "workspace.import.begin" => {
            let manifest = params
                .get("manifest")
                .cloned()
                .ok_or_else(|| invalid_params("manifest is required"))?;
            let archive_size_bytes = require_u64(params, "archiveSizeBytes")?;
            let archive_sha256 = require_str_param(params, "archiveSha256")?;
            api.workspace_import_begin(manifest, archive_size_bytes, archive_sha256)
                .await
                .map_err(workspace_err)
        }
        "workspace.import.chunk" => {
            let import_id = require_str_param(params, "importId")?;
            let seq = require_u64(params, "seq")?;
            let data = require_str_param(params, "data")?;
            api.workspace_import_chunk(import_id, seq, data)
                .await
                .map_err(workspace_err)
        }
        "workspace.import.commit" => {
            let import_id = require_str_param(params, "importId")?;
            api.workspace_import_commit(import_id)
                .await
                .map_err(workspace_err)
        }
        "workspace.import.abort" => {
            let import_id = require_str_param(params, "importId")?;
            api.workspace_import_abort(import_id)
                .await
                .map_err(workspace_err)
        }
        "workspace.export.start" => {
            let id = require_workspace_id(params)?;
            api.workspace_export_start(id).await.map_err(workspace_err)
        }
        "workspace.export.read" => {
            let export_id = require_str_param(params, "exportId")?;
            let seq = require_u64(params, "seq")?;
            api.workspace_export_read(export_id, seq)
                .await
                .map_err(workspace_err)
        }
        "workspace.export.finalize" => {
            let export_id = require_str_param(params, "exportId")?;
            let archive_source = opt_bool_strict(params, "archiveSource")?.unwrap_or(false);
            let final_status_message = opt_str(params, "finalStatusMessage");
            api.workspace_export_finalize(export_id, archive_source, final_status_message)
                .await
                .map_err(workspace_err)
        }
        "workspace.export.abort" => {
            let export_id = require_str_param(params, "exportId")?;
            api.workspace_export_abort(export_id)
                .await
                .map_err(workspace_err)
        }
        "workspace.dismissAttention" => {
            let id = require_workspace_id(params)?;
            let ws = api.dismiss_attention(id).await.map_err(workspace_err)?;
            Ok(json!({ "workspace": ws }))
        }
        "workspace.markSeen" => {
            let id = require_workspace_id(params)?;
            let ws = api.mark_seen(id).await.map_err(workspace_err)?;
            Ok(json!({ "workspace": ws }))
        }
        // `workspace.members.*` (multiplayer w3): membership roster of one
        // workspace. Member+ may list; add / removal are Owner-only in the
        // service layer (`-32003` for a collaborator, `-32602` for a
        // non-member).
        "workspace.members.list" => {
            let id = require_workspace_id(params)?;
            let r = api
                .workspace_members_list(id)
                .await
                .map_err(workspace_err)?;
            Ok(r)
        }
        // `workspace.members.add` (direct member add): attach a credentialed
        // guest as a collaborator; `-32602` for an unknown / primary /
        // uncredentialed principal or a spent guest cap.
        "workspace.members.add" => {
            let id = require_workspace_id(params)?;
            let principal_id = require_str_param(params, "principalId")?;
            let r = api
                .workspace_members_add(id, intent_core::PrincipalId::from(principal_id))
                .await
                .map_err(workspace_err)?;
            Ok(r)
        }
        "workspace.members.setRole" => {
            let id = require_workspace_id(params)?;
            let principal_id = require_str_param(params, "principalId")?;
            let role = match require_str_param(params, "role")?.as_str() {
                "collaborator" => intent_core::WorkspaceRole::Collaborator,
                "manager" => intent_core::WorkspaceRole::Manager,
                _ => return Err(invalid_params("role must be collaborator or manager")),
            };
            api.workspace_members_set_role(id, intent_core::PrincipalId::from(principal_id), role)
                .await
                .map_err(workspace_err)
        }
        "workspace.members.remove" => {
            let id = require_workspace_id(params)?;
            let principal_id = require_str_param(params, "principalId")?;
            let r = api
                .workspace_members_remove(id, intent_core::PrincipalId::from(principal_id))
                .await
                .map_err(workspace_err)?;
            Ok(r)
        }
        // `workspace.members.leave` (multiplayer w4): the bound collaborator
        // drops its own membership; an owner is `-32602`.
        "workspace.members.leave" => {
            let id = require_workspace_id(params)?;
            let r = api
                .workspace_members_leave(id)
                .await
                .map_err(workspace_err)?;
            Ok(r)
        }
        "workspace.invite.list" => {
            let id = require_workspace_id(params)?;
            let r = api.workspace_invite_list(id).await.map_err(workspace_err)?;
            Ok(r)
        }
        "workspace.invite.revoke" => {
            let id = require_workspace_id(params)?;
            let invite_id = require_str_param(params, "inviteId")?;
            let r = api
                .workspace_invite_revoke(id, invite_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "workspace.getTokenUsage" => {
            let id = require_workspace_id(params)?;
            let token_usage = api.get_token_usage(id).await.map_err(workspace_err)?;
            Ok(json!({ "tokenUsage": token_usage }))
        }
        "workspace.getAutoCommit" => {
            let id = require_workspace_id(params)?;
            let auto_commit = api
                .get_workspace_auto_commit(id)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "autoCommit": auto_commit }))
        }
        "workspace.setAutoCommit" => {
            let id = require_workspace_id(params)?;
            let enabled = match params.get("enabled") {
                Some(Value::Bool(b)) => *b,
                Some(_) => {
                    return Err(invalid_params(
                        "Invalid parameter: enabled must be a boolean",
                    ))
                }
                None => {
                    return Err(invalid_params(
                        "Missing required parameter: enabled (boolean)",
                    ))
                }
            };
            let auto_commit = api
                .set_workspace_auto_commit(id, enabled)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "autoCommit": auto_commit }))
        }
        "workspace.getPrimaryClient" | "workspace.getBrowserClient" => {
            let id = require_workspace_id(params)?;
            let primary_client = api
                .get_workspace_browser_client(id)
                .await
                .map_err(workspace_err)?;
            let key = if method == "workspace.getBrowserClient" {
                "browserClient"
            } else {
                "primaryClient"
            };
            Ok(json!({ key: primary_client }))
        }
        "workspace.setPrimaryClient" | "workspace.setBrowserClient" => {
            let id = require_workspace_id(params)?;
            let client_id = match params.get("clientId") {
                Some(Value::String(s)) if !s.trim().is_empty() => {
                    Some(ClientId::from_string(s.clone()))
                }
                Some(Value::Null) => None,
                Some(_) => {
                    return Err(invalid_params(
                        "Invalid parameter: clientId must be a non-empty string or null",
                    ))
                }
                None => {
                    return Err(invalid_params(
                        "Missing required parameter: clientId (string | null)",
                    ))
                }
            };
            let primary_client = api
                .set_workspace_browser_client(id, client_id)
                .await
                .map_err(workspace_err)?;
            let key = if method == "workspace.setBrowserClient" {
                "browserClient"
            } else {
                "primaryClient"
            };
            Ok(json!({ key: primary_client }))
        }
        "workspace.getSetupScript" => {
            let id = require_workspace_id(params)?;
            let setup_script = api.get_setup_script(id).await.map_err(workspace_err)?;
            Ok(json!({ "setupScript": setup_script }))
        }
        "workspace.saveSetupScript" => {
            let id = require_workspace_id(params)?;
            let script = require_str_param(params, "script")?;
            let setup_script = api
                .save_setup_script(id, script)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "setupScript": setup_script }))
        }
        "workspace.detectProjectType" => {
            let id = require_workspace_id(params)?;
            let project_type = api.detect_project_type(id).await.map_err(workspace_err)?;
            Ok(json!({ "projectType": project_type }))
        }
        "workspace.generateSetupScript" => {
            let id = require_workspace_id(params)?;
            let setup_script = api.generate_setup_script(id).await.map_err(workspace_err)?;
            Ok(json!({ "setupScript": setup_script }))
        }
        "workspace.getContext" => {
            let id = require_workspace_id(params)?;
            let items = api.get_workspace_context(id).await.map_err(workspace_err)?;
            Ok(json!({ "items": items }))
        }
        "workspace.updateContext" => {
            let id = require_workspace_id(params)?;
            let items = require_context_items(params)?;
            let items = api
                .update_workspace_context(id, items)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "items": items }))
        }
        "workspace.getUiContext" => {
            let id = require_workspace_id(params)?;
            let ui_context = api
                .get_workspace_ui_context(id)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "uiContext": ui_context }))
        }
        "workspace.updateUiContext" => {
            let id = require_workspace_id(params)?;
            let ui_context = params
                .get("uiContext")
                .ok_or_else(|| invalid_params("uiContext required"))?
                .clone();
            let persisted = api
                .update_workspace_ui_context(id, ui_context)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "uiContext": persisted }))
        }
        "workspace.restore" => {
            let id = require_workspace_id(params)?;
            let ws = api.restore_workspace(id).await.map_err(workspace_err)?;
            Ok(json!({ "workspace": ws }))
        }
        "workspace.cleanup" => {
            let id = require_workspace_id(params)?;
            api.cleanup_workspace(id).await.map_err(workspace_err)?;
            Ok(json!({ "success": true }))
        }
        "workspace.findRepositories" => {
            let directory = require_str_param(params, "directory")?;
            let repositories = api
                .find_repositories(directory)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({ "repositories": repositories }))
        }
        "workspace.initializeRepository" => {
            let path = require_str_param(params, "path")?;
            api.initialize_repository(path)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({ "success": true }))
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn source_control_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "sourceControl.gitlab.childGit.get" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .gitlab_child_git_policy_get(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "sourceControl.gitlab.childGit.set" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .gitlab_child_git_policy_set(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "sourceControl.read.resolveKnownRepository" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_resource_resolve_known(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "sourceControl.read.captureScoped" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_resource_capture_scoped(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "sourceControl.read.detailScoped" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_resource_detail_scoped(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "sourceControl.read.releaseScoped" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_resource_release_scoped(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "sourceControl.read.list" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_resource_list(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "sourceControl.read.discussions" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_resource_discussions(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "sourceControl.read.capture" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_resource_capture(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "sourceControl.read.detail" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_resource_detail(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        "sourceControl.read.release" => {
            let input = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            Ok(json!(api
                .repository_resource_release(input)
                .await
                .map_err(domain_to_rpc)?))
        }
        // `sourceControl.identityProof.*` (protocol 10.8): the
        // provider-generic form of the pair above — `provider` required
        // (`github` | `gitlab`), `host` optional and gitlab-only, parsed
        // strictly like the `sourceControl.*` auth methods; `proofId` is the
        // gist id / snippet id `create` answered.
        "sourceControl.identityProof.create" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let nonce = require_str_param(params, "nonce")?;
            let host_label = require_str_param(params, "hostLabel")?;
            let r = api
                .source_control_identity_proof_create(
                    provider,
                    host,
                    nonce,
                    host_label,
                    opt_str_strict(params, "purpose")?,
                    params
                        .get("expectedIdentity")
                        .filter(|v| !v.is_null())
                        .map(|v| {
                            serde_json::from_value(v.clone())
                                .map_err(|_| invalid_params("invalid expectedIdentity"))
                        })
                        .transpose()?,
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sourceControl.identityProof.delete" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let proof_id = require_str_param(params, "proofId")?;
            let r = api
                .source_control_identity_proof_delete(
                    provider,
                    host,
                    proof_id,
                    opt_str_strict(params, "purpose")?,
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        // `host` names the forge, never an intentd routing destination.
        // Optional `workspaceId` leaves provider/host credential selection intact.
        "sourceControl.checkout.capture" => {
            let query = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(e.to_string()))?;
            let result = api
                .repository_checkout_capture(query)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(result))
        }
        "sourceControl.checkout.projects" => {
            let query = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(e.to_string()))?;
            let result = api
                .repository_checkout_projects(query)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(result))
        }
        "sourceControl.checkout.project" => {
            let query = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(e.to_string()))?;
            let result = api
                .repository_checkout_project(query)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(result))
        }
        "sourceControl.checkout.branches" => {
            let query = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(e.to_string()))?;
            let result = api
                .repository_checkout_branches(query)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(result))
        }
        "sourceControl.checkout.namespaces" => {
            let query = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(e.to_string()))?;
            let result = api
                .repository_checkout_namespaces(query)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(result))
        }
        "sourceControl.checkout.createProject" => {
            let query = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(e.to_string()))?;
            let result = api
                .repository_checkout_create_project(query)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(result))
        }
        "sourceControl.checkout.repoConfig" => {
            let query = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(e.to_string()))?;
            let result = api
                .repository_checkout_repo_config(query)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(result))
        }
        "sourceControl.checkout.warm" => {
            let query = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(e.to_string()))?;
            let result = api
                .repository_checkout_warm(query)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(result))
        }
        "sourceControl.checkout.release" => {
            let query = serde_json::from_value(Value::Object(params.clone()))
                .map_err(|e| invalid_params(e.to_string()))?;
            let result = api
                .repository_checkout_release(query)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!(result))
        }
        "sourceControl.authStatus" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let instance_base_url = opt_str_strict(params, "instanceBaseUrl")?;
            let r = api
                .source_control_auth_status_for_instance(provider, host, instance_base_url)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sourceControl.connect" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let instance_base_url = opt_str_strict(params, "instanceBaseUrl")?;
            let method = opt_str_strict(params, "method")?;
            let token = opt_str_strict(params, "token")?;
            let r = api
                .source_control_connect_for_instance(
                    provider,
                    host,
                    method,
                    token,
                    instance_base_url,
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sourceControl.cancelAuth" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let instance_base_url = opt_str_strict(params, "instanceBaseUrl")?;
            let r = api
                .source_control_cancel_auth_for_instance(provider, host, instance_base_url)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sourceControl.revoke" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let instance_base_url = opt_str_strict(params, "instanceBaseUrl")?;
            let r = api
                .source_control_revoke_for_instance(provider, host, instance_base_url)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sourceControl.getUser" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let instance_base_url = opt_str_strict(params, "instanceBaseUrl")?;
            let r = api
                .source_control_get_user_for_instance(provider, host, instance_base_url)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn discussion_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "discussion.rename" | "discussion.delete" => {
            let ws = require_workspace_id(params)?;
            let id = require_non_empty_str(params, "conversationId")?;
            if method == "discussion.delete" {
                api.discussion_delete(ws, id).await.map_err(domain_to_rpc)
            } else {
                api.discussion_rename(ws, id, require_str_param(params, "name")?)
                    .await
                    .map_err(domain_to_rpc)
            }
        }
        "discussion.conversations" | "discussion.recipients" => {
            let id = require_workspace_id(params)?;
            let limit = discussion_limit(params)?;
            if method == "discussion.conversations" {
                api.discussion_conversations(id, discussion_optional_id(params, "beforeId")?, limit)
                    .await
                    .map_err(domain_to_rpc)
            } else {
                let query = match params.get("query") {
                    None => String::new(),
                    Some(v) => v
                        .as_str()
                        .ok_or_else(|| invalid_params("query must be a string"))?
                        .to_string(),
                };
                api.discussion_recipients(
                    id,
                    query,
                    discussion_optional_id(params, "afterPrincipalId")?,
                    limit,
                )
                .await
                .map_err(domain_to_rpc)
            }
        }
        "discussion.list" => {
            let id = require_workspace_id(params)?;
            let before = params
                .get("beforeSequence")
                .map(|v| {
                    v.as_i64()
                        .filter(|n| *n > 0)
                        .ok_or_else(|| invalid_params("beforeSequence must be a positive integer"))
                })
                .transpose()?;
            let after = params
                .get("afterSequence")
                .map(|v| {
                    v.as_i64().filter(|n| *n >= 0).ok_or_else(|| {
                        invalid_params("afterSequence must be a nonnegative integer")
                    })
                })
                .transpose()?;
            if before.is_some() && after.is_some() {
                return Err(invalid_params(
                    "beforeSequence and afterSequence are mutually exclusive",
                ));
            }
            let limit = params
                .get("limit")
                .map(|v| {
                    v.as_u64()
                        .filter(|n| (1..=100).contains(n))
                        .and_then(|n| u32::try_from(n).ok())
                        .ok_or_else(|| invalid_params("limit must be an integer from 1 to 100"))
                })
                .transpose()?
                .unwrap_or(intent_core::discussion::DISCUSSION_PAGE_DEFAULT);
            let page = api
                .discussion_list(
                    id,
                    discussion_optional_id(params, "conversationId")?
                        .unwrap_or_else(|| "default".into()),
                    before,
                    after,
                    limit,
                )
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&page)
        }
        "discussion.react" => {
            let id = require_workspace_id(params)?;
            let message_id = require_str_param(params, "messageId")?;
            let reaction = require_str_param(params, "reaction")?;
            let active = params
                .get("active")
                .and_then(Value::as_bool)
                .ok_or_else(|| invalid_params("active must be a boolean"))?;
            let result = api
                .discussion_react(
                    id,
                    discussion_optional_id(params, "conversationId")?
                        .unwrap_or_else(|| "default".into()),
                    message_id,
                    reaction,
                    active,
                )
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "discussion.stopAgent" | "discussion.retryAgent" => {
            let request: intent_core::discussion::DiscussionAgentControl =
                serde_json::from_value(Value::Object(params.clone())).map_err(|_| {
                    invalid_params("expected workspaceId, messageId, agentId and positive attempt")
                })?;
            if request.attempt == 0
                || request.message_id.trim().is_empty()
                || request.agent_id.as_str().is_empty()
            {
                return Err(invalid_params("invalid discussion invocation"));
            }
            api.discussion_control_agent(request, method == "discussion.retryAgent")
                .await
                .map_err(domain_to_rpc)
        }
        "discussion.send" => {
            let id = require_workspace_id(params)?;
            let message_id = require_str_param(params, "messageId")?;
            let body = require_str_param(params, "body")?;
            let conversation_id = discussion_optional_id(params, "conversationId")?;
            let recipient_principal_ids = params
                .get("recipientPrincipalIds")
                .map(|v| {
                    v.as_array()
                        .ok_or_else(|| invalid_params("recipientPrincipalIds must be an array"))?
                        .iter()
                        .map(|p| {
                            p.as_str()
                                .filter(|s| !s.is_empty())
                                .map(intent_core::PrincipalId::from)
                                .ok_or_else(|| {
                                    invalid_params(
                                        "recipientPrincipalIds must contain nonempty strings",
                                    )
                                })
                        })
                        .collect::<std::result::Result<Vec<_>, _>>()
                })
                .transpose()?;
            let recipient_agent_ids = params
                .get("recipientAgentIds")
                .map(|value| {
                    serde_json::from_value::<Vec<intent_core::AgentId>>(value.clone()).map_err(
                        |_| invalid_params("recipientAgentIds must be an array of strings"),
                    )
                })
                .transpose()?
                .unwrap_or_default();
            let result = api
                .discussion_send(
                    id,
                    message_id,
                    body,
                    intent_core::discussion::DiscussionTarget {
                        create_conversation: params
                            .get("createConversation")
                            .map(|v| {
                                v.as_bool().ok_or_else(|| {
                                    invalid_params("createConversation must be a boolean")
                                })
                            })
                            .transpose()?
                            .unwrap_or(false),
                        principal_mentions: params
                            .get("principalMentions")
                            .map(|v| {
                                serde_json::from_value(v.clone())
                                    .map_err(|_| invalid_params("invalid principalMentions"))
                            })
                            .transpose()?
                            .unwrap_or_default(),
                        agent_mentions: params
                            .get("agentMentions")
                            .map(|v| {
                                serde_json::from_value(v.clone())
                                    .map_err(|_| invalid_params("invalid agentMentions"))
                            })
                            .transpose()?
                            .unwrap_or_default(),
                        recipient_agent_ids,
                        conversation_id,
                        recipient_principal_ids,
                        reply_to_message_id: discussion_optional_id(params, "replyToMessageId")?,
                    },
                )
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn host_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // `workspace.invite.*` (multiplayer w4): owner-only invite links.
        // `workspace.invite.create` is handled on the connection fast-path
        // (it wraps the secret into the `intent://invite` link with the
        // listener's own hosts/port); only list/revoke route here.
        "host.members.list" => api.host_members_list().await.map_err(domain_to_rpc),
        "host.members.remove" => api
            .host_members_remove(intent_core::PrincipalId(require_str_param(
                params,
                "principalId",
            )?))
            .await
            .map_err(domain_to_rpc),
        "host.executionContext" => api.host_execution_context().await.map_err(domain_to_rpc),
        "host.invite.searchAccounts" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let query = require_str_param(params, "query")?;
            let limit = params
                .get("limit")
                .map(|value| {
                    value
                        .as_u64()
                        .filter(|n| (1..=10).contains(n))
                        .map(|n| u8::try_from(n).expect("bounded limit"))
                        .ok_or_else(|| invalid_params("limit must be an integer from 1 to 10"))
                })
                .transpose()?;
            api.host_invite_search_accounts(provider, host, query, limit)
                .await
                .map_err(domain_to_rpc)
        }
        "host.invite.list" => api.host_invite_list().await.map_err(domain_to_rpc),
        "host.invite.revoke" => api
            .host_invite_revoke(require_str_param(params, "inviteId")?)
            .await
            .map_err(domain_to_rpc),
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn executor_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // Daemon-to-daemon executor credentials (nodes.md "Machine methods:
        // executor credentials"): owner-only, daemon-global. The services
        // recheck the owner role; the minted token is in the result only.
        "executor.mint" => api
            .executor_mint(Value::Object(params.clone()))
            .await
            .map_err(domain_to_rpc),
        "executor.list" => api.executor_list().await.map_err(domain_to_rpc),
        "executor.revoke" => {
            let credential = params.get("credentialId").filter(|v| !v.is_null());
            let invite = params.get("inviteId").filter(|v| !v.is_null());
            match (credential, invite) {
                (Some(_), None) => api
                    .executor_revoke(require_str_param(params, "credentialId")?)
                    .await
                    .map_err(domain_to_rpc),
                (None, Some(_)) => api
                    .executor_invite_revoke(require_str_param(params, "inviteId")?)
                    .await
                    .map_err(domain_to_rpc),
                _ => Err(invalid_params(
                    "executor.revoke takes exactly one of credentialId and inviteId",
                )),
            }
        }
        "executor.invite.create" => api
            .executor_invite_create(Value::Object(params.clone()))
            .await
            .map_err(domain_to_rpc),
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn remote_machines_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // Daemon-to-daemon exposed machines (nodes.md "Backend methods:
        // exposed machines"): owner-only, daemon-global. The services
        // recheck the owner role; `add` carries the executor token, which no
        // result or error ever echoes.
        "remoteMachines.backendInfo" => remote_machines(api, "backendInfo", params).await,
        "remoteMachines.add" => remote_machines(api, "add", params).await,
        "remoteMachines.claim" => remote_machines(api, "claim", params).await,
        "remoteMachines.list" => remote_machines(api, "list", params).await,
        "remoteMachines.remove" => remote_machines(api, "remove", params).await,
        "remoteMachines.models" => remote_machines(api, "models", params).await,
        "remoteMachines.refresh" => remote_machines(api, "refresh", params).await,
        "remoteMachines.order" => remote_machines(api, "order", params).await,
        "remoteMachines.setOrder" => remote_machines(api, "setOrder", params).await,
        "remoteMachines.setRole" => remote_machines(api, "setRole", params).await,
        "remoteMachines.setStrategy" => remote_machines(api, "setStrategy", params).await,
        "remoteMachines.transferExport" => remote_machines(api, "transferExport", params).await,
        "remoteMachines.transferImport" => remote_machines(api, "transferImport", params).await,
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn saved_hosts_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "savedHosts.list" => saved_hosts(api, "list", params).await,
        "savedHosts.upsert" => saved_hosts(api, "upsert", params).await,
        "savedHosts.remove" => saved_hosts(api, "remove", params).await,
        "savedHosts.exportSecrets" => saved_hosts(api, "exportSecrets", params).await,
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn cloud_machines_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "cloudMachines.configure" => cloud_machines(api, "configure", params).await,
        "cloudMachines.list" => cloud_machines(api, "list", params).await,
        "cloudMachines.remove" => cloud_machines(api, "remove", params).await,
        "cloudMachines.pause" => cloud_machines(api, "pause", params).await,
        "cloudMachines.kill" => cloud_machines(api, "kill", params).await,
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn remote_link_traffic_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // Executor-link traffic capture (nodes.md "Link traffic capture"):
        // owner-only, daemon-global; the services recheck the owner role.
        "remoteLinkTraffic.start" => remote_link_traffic(api, "start", params).await,
        "remoteLinkTraffic.stop" => remote_link_traffic(api, "stop", params).await,
        "remoteLinkTraffic.snapshot" => remote_link_traffic(api, "snapshot", params).await,
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn client_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    _params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "client.list" => {
            let clients = api.client_list().await.map_err(workspace_err)?;
            Ok(json!({ "clients": clients }))
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn desktop_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "desktop.getState" => dispatch_desktop(api, "desktop.getState", params).await,
        "desktop.pushFrame" => dispatch_desktop(api, "desktop.pushFrame", params).await,
        "desktop.respondPermission" => {
            dispatch_desktop(api, "desktop.respondPermission", params).await
        }
        "desktop.revoke" => dispatch_desktop(api, "desktop.revoke", params).await,
        "desktop.setPermission" => dispatch_desktop(api, "desktop.setPermission", params).await,
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn repo_config_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "repoConfig.get" => {
            let id = require_workspace_id(params)?;
            let config = api.get_repo_config(id).await.map_err(workspace_err)?;
            Ok(json!({ "config": config }))
        }
        "repoConfig.save" => {
            let id = require_workspace_id(params)?;
            let config_value = params
                .get("config")
                .ok_or_else(|| invalid_params("Missing required parameter: config"))?;
            // Keep the raw JSON object so the service can distinguish absent
            // keys (preserve) from explicit `null` (clear) when merging.
            let patch = config_value
                .as_object()
                .cloned()
                .ok_or_else(|| invalid_params("invalid config: expected a JSON object"))?;
            // Validate field types up front so malformed payloads fail with -32602.
            serde_json::from_value::<intent_core::RepoConfig>(Value::Object(patch.clone()))
                .map_err(|e| invalid_params(format!("invalid config: {e}")))?;
            let saved_config = api
                .save_repo_config(id, patch)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "config": saved_config }))
        }
        "repoConfig.has" => {
            let id = require_workspace_id(params)?;
            let exists = api.has_repo_config(id).await.map_err(workspace_err)?;
            Ok(json!({ "exists": exists }))
        }
        "repoConfig.ensureDir" => {
            let id = require_workspace_id(params)?;
            api.ensure_repo_intent_dir(id)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "ok": true }))
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn note_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // Boxed off `dispatch`'s debug poll frame (see `crate::stack_frame`).
        "note.list" => crate::stack_frame::boxed_await(|| bounded_note_list(api, params)).await,
        // Boxed off `dispatch`'s debug poll frame (see `crate::stack_frame`).
        "note.get" => crate::stack_frame::boxed_await(|| bounded_note_get(api, params)).await,
        "note.create" => {
            let ws = require_ws_note(params)?;
            let title = require_str_param(params, "title")?;
            let idempotency_key = opt_str(params, "idempotencyKey");
            let input = NoteCreate {
                title,
                content: opt_str(params, "content"),
                tags: opt_tags(params, "tags"),
                parent_id: opt_str(params, "parentId"),
            };
            // Transport (UDS + WSS) is the user-originated JSON-RPC path; no
            // caller-agent context is threaded here, so note-version author
            // resolves to the user. Agent writes come through MCP bindings.
            // Result is `{note, convertedCount, createdTaskNoteIds,
            // createdTasks, warnings}` — additive over the old `{note}` shape.
            let result = api
                .create_note(ws, input, idempotency_key, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        // Whole arm boxed: the write guard adds a second await, and locals live
        // across two awaits would grow every `dispatch` state (see `crate::stack_frame`).
        "note.update" => crate::stack_frame::boxed_await(|| guarded_note_update(api, params)).await,
        "note.add" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let content = require_str_param(params, "content")?;
            let input = NoteAddInput {
                content,
                heading: opt_str(params, "heading"),
                position: opt_str(params, "position"),
            };
            let result = api
                .add_to_note(ws, note_id, input, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "note.edit" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let old = require_str_param(params, "old")?;
            let new = require_str_param(params, "new")?;
            let input = NoteEditInput { old, new };
            let result = api
                .edit_note(ws, note_id, input, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "note.editLines" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            require_present(params, "start")?;
            require_present(params, "end")?;
            let content = require_str_param(params, "content")?;
            // Non-numeric/absent coerce to 0 so the service emits the TS
            // "must be a positive integer" message.
            let start = parse_int_loose(params.get("start")).unwrap_or(0);
            let end = parse_int_loose(params.get("end")).unwrap_or(0);
            let input = NoteEditLinesInput {
                start,
                end,
                content,
            };
            let result = api
                .edit_note_lines(ws, note_id, input, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        // Whole arm boxed: the write guard adds a second await, and locals live
        // across two awaits would grow every `dispatch` state (see `crate::stack_frame`).
        "note.setContent" => {
            crate::stack_frame::boxed_await(|| guarded_note_set_content(api, params)).await
        }
        "note.updateMetadata" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let title = opt_str(params, "title");
            let tags = opt_tags(params, "tags");
            let expected_version = opt_int(params, "expectedVersion");
            let result = api
                .update_note_metadata(ws, note_id, title, tags, expected_version, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "note.move" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let parent_id = match params.get("parentId") {
                None => {
                    return Err(invalid_params("Missing required parameter: parentId"));
                }
                Some(Value::Null) => None,
                Some(Value::String(s)) if !s.trim().is_empty() => Some(NoteId::from_string(s)),
                Some(_) => {
                    return Err(invalid_params(
                        "parentId must be a non-empty note ID or null",
                    ));
                }
            };
            let expected_version = opt_int(params, "expectedVersion");
            let result = api
                .move_note(ws, note_id, parent_id, expected_version, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "note.delete" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let expected_version = opt_int(params, "expectedVersion");
            let result = api
                .delete_note(ws, note_id, expected_version)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        // Boxed off `dispatch`'s debug poll frame (see `crate::stack_frame`).
        "note.listTasks" => {
            crate::stack_frame::boxed_await(|| bounded_note_list_tasks(api, params)).await
        }
        "note.readAsset" => {
            let ws = require_ws_note(params)?;
            let asset = require_str_param(params, "asset")?;
            let max_bytes = bounded_read::max_bytes_param(params)?;
            let result = api.read_asset(ws, asset).await.map_err(domain_to_rpc)?;
            bounded_read::bound_asset(to_result_value(&result)?, max_bytes)
        }
        "note.readAssetChunk" => {
            let ws = require_ws_note(params)?;
            let asset = require_str_param(params, "asset")?;
            let offset = require_u64(params, "offset")?;
            let length = require_u64(params, "length")?;
            api.read_asset_chunk(ws, asset, offset, length)
                .await
                .map_err(domain_to_rpc)
        }
        "note.saveAsset" => {
            let ws = require_ws_note(params)?;
            let data = require_str_param(params, "data")?;
            let mime_type = require_str_param(params, "mimeType")?;
            let original_name = opt_str(params, "originalName");
            let result = api
                .save_asset(ws, data, mime_type, original_name)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "note.listVersions" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let versions = api
                .list_note_versions(ws, note_id)
                .await
                .map_err(domain_to_rpc)?;
            // Bare array, like `note.listTasks`.
            to_result_value(&versions)
        }
        "note.getVersion" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let v = require_int_param(params, "v")?;
            let version = api
                .get_note_version(ws, note_id, v)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&version)
        }
        "note.restoreVersion" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let v = require_int_param(params, "v")?;
            let result = api
                .restore_note_version(ws, note_id, v, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        // Boxed off `dispatch`'s debug poll frame (see `crate::stack_frame`).
        "note.lineAttribution.load" => {
            crate::stack_frame::boxed_await(|| bounded_line_attribution_load(api, params)).await
        }
        "note.lineAttribution.computeNow" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let result = api
                .line_attribution_compute_now(ws, note_id)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn task_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "task.updateStatus" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let task_text = require_str_param(params, "taskText")?;
            let status = require_str_param(params, "status")?;
            // FE/RPC front door: no agent provenance (the MCP path passes the
            // caller agent so a redirected write's `task:status-changed`
            // carries `agentId`).
            let result = api
                .task_update_status(ws, note_id, task_text, status, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "task.updateNoteStatus" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let status = require_str_param(params, "status")?;
            let expected_version = opt_int(params, "expectedVersion");
            // FE/RPC front door: no agent provenance (the MCP path passes the
            // caller agent so `task:status-changed` carries `agentId`).
            let result = api
                .task_update_note_status(ws, note_id, status, expected_version, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "task.update" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            require_present(params, "line")?;
            // Non-numeric/absent coerce to 0 so the service emits the TS
            // "Line number must be a positive integer" message.
            let line = parse_int_loose(params.get("line")).unwrap_or(0);
            let text = opt_str(params, "text");
            let status = opt_str(params, "status");
            let expected = opt_str(params, "expected");
            let result = api
                .task_update(ws, note_id, line, text, status, expected, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "task.getMyTask" => {
            let ws = require_ws_note(params)?;
            let task_note_id = require_str_param(params, "taskNoteId").map(NoteId::from)?;
            let result = api
                .get_my_task(ws, task_note_id)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "task.markAsTask" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let status = require_str_param(params, "status")?;
            let acceptance_criteria = normalize_acceptance_criteria(params);
            let effort = opt_str(params, "effort");
            let depends_on = opt_note_id_array(params, "dependsOn");
            let conflicts_with = opt_note_id_array(params, "conflictsWith");
            let result = api
                .mark_as_task(
                    ws,
                    note_id,
                    status,
                    acceptance_criteria,
                    effort,
                    depends_on,
                    conflicts_with,
                    None,
                )
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "task.setRelations" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let depends_on = opt_note_id_array(params, "dependsOn");
            let conflicts_with = opt_note_id_array(params, "conflictsWith");
            let result = api
                .task_set_relations(ws, note_id, depends_on, conflicts_with)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "task.convertBlocks" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let result = api
                .convert_task_blocks(ws, note_id, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "task.createPrerequisite" => {
            let ws = require_ws_note(params)?;
            let dependent_note_id =
                require_str_param(params, "dependentNoteId").map(NoteId::from)?;
            let title = require_str_param(params, "title")?;
            let content = opt_str(params, "content");
            let status = opt_str(params, "status");
            let result = api
                .create_prerequisite(ws, dependent_note_id, title, content, status, None)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "task.assignAgent" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let agent_id = require_str_param(params, "agentId")?;
            let force = opt_bool(params, "force");
            let result = api
                .assign_agent(ws, note_id, agent_id, force)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "task.removeAgentFromAllTasks" => {
            let ws = require_ws_note(params)?;
            let agent_id = require_str_param(params, "agentId").map(AgentId::from)?;
            let result = api
                .remove_agent_from_all_tasks(ws, agent_id)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        // Boxed off `dispatch`'s debug poll frame (see `crate::stack_frame`).
        "task.list" => crate::stack_frame::boxed_await(|| task_list(api, params)).await,
        "task.get" => {
            let ws = require_ws_note(params)?;
            let task_note_id = require_str_param(params, "taskNoteId").map(NoteId::from)?;
            match api.task_get(ws, task_note_id).await {
                Ok(task) => Ok(json!({ "task": task })),
                Err(Error::NotFound(_)) => Err(not_found("Task not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "task.linkAgent" => {
            let workspace_id = require_workspace_id(params)?;
            let note_id = require_note_id(params)?;
            let task_text = require_non_empty_str(params, "taskText")?;
            let agent_id = require_non_empty_str(params, "agentId")?;
            let task_key = opt_nonempty_str(params, "taskKey").unwrap_or_else(|| task_text.clone());
            let link = api
                .link_task_agent(workspace_id, note_id, task_key, task_text, agent_id)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "link": link }))
        }
        "task.unlinkAgent" => {
            let workspace_id = require_workspace_id(params)?;
            let note_id = require_note_id(params)?;
            let task_key = require_non_empty_str(params, "taskKey")?;
            let removed = api
                .unlink_task_agent(workspace_id, note_id, task_key)
                .await
                .map_err(workspace_err)?;
            Ok(json!({ "removed": removed }))
        }
        "task.listAgentLinks" => {
            let workspace_id = require_workspace_id(params)?;
            let links = api
                .list_task_agent_links(workspace_id)
                .await
                .map_err(workspace_err)?;
            Ok(json!({
                "links": links,
                "linksByNoteId": links_by_note_id(&links),
            }))
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn comment_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "comment.add" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let search_context = require_str_param(params, "searchContext")?;
            let comment_target = require_str_param(params, "commentTarget")?;
            let comment = require_str_param(params, "comment")?;
            let kind = opt_str(params, "type");
            let author = opt_str(params, "author");
            let author_type = opt_str(params, "authorType");
            let idempotency_key = opt_nonempty_str(params, "idempotencyKey");
            let comment_id = opt_str(params, "commentId");
            let result = api
                .comment_add(
                    ws,
                    note_id,
                    search_context,
                    comment_target,
                    comment,
                    kind,
                    author,
                    author_type,
                    idempotency_key,
                    comment_id,
                )
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        // Boxed off `dispatch`'s debug poll frame (see `crate::stack_frame`).
        "comment.list" => {
            crate::stack_frame::boxed_await(|| bounded_comment_list(api, params)).await
        }
        "comment.getThread" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let thread_id = opt_str(params, "threadId");
            let comment_id = opt_str(params, "commentId");
            let result = api
                .comment_get_thread(ws, note_id, thread_id, comment_id)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "comment.respond" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let comment = require_str_param(params, "comment")?;
            let thread_id = opt_str(params, "threadId");
            let comment_id = opt_str(params, "commentId");
            let kind = opt_str(params, "type");
            let author = opt_str(params, "author");
            let author_type = opt_str(params, "authorType");
            let suggestion_original = opt_str(params, "suggestionOriginal");
            let suggestion_proposed = opt_str(params, "suggestionProposed");
            let result = api
                .comment_respond(
                    ws,
                    note_id,
                    thread_id,
                    comment_id,
                    comment,
                    kind,
                    author,
                    author_type,
                    suggestion_original,
                    suggestion_proposed,
                )
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "comment.delete" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let comment_id = require_str_param(params, "commentId")?;
            let result = api
                .comment_delete(ws, note_id, comment_id)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "comment.resolveThread" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let thread_id = opt_str(params, "threadId");
            let comment_id = opt_str(params, "commentId");
            let resolved = opt_bool(params, "resolved").unwrap_or(true);
            let result = api
                .comment_resolve_thread(ws, note_id, thread_id, comment_id, resolved)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn event_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "event.agentActivity" => {
            let ws = require_ws_note(params)?;
            let agent_id = opt_str(params, "agentId");
            let minutes_ago = opt_int(params, "minutesAgo");
            let result = api
                .event_agent_activity(ws, agent_id, minutes_ago)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "event.workspaceSummary" => {
            let ws = require_ws_note(params)?;
            let result = api
                .event_workspace_summary(ws, opt_int(params, "minutesAgo"))
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&result)
        }
        "event.query" => {
            let ws = require_ws_note(params)?;
            let query = EventQueryParams {
                event_type: opt_str(params, "eventType"),
                actor_type: opt_str(params, "actorType"),
                actor_id: opt_str(params, "actorId"),
                path: opt_str(params, "path"),
                minutes_ago: opt_int(params, "minutesAgo"),
                limit: opt_int(params, "limit"),
                paginate: params.get("paginate").and_then(Value::as_bool),
                page_token: opt_str(params, "nextToken"),
            };
            api.event_query(ws, query).await.map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn agent_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "agent.list" => {
            let ws = require_ws_note(params)?;
            // Soft retire (§5.5): retired rows are excluded by default;
            // `includeRetired: true` serves them too, `retiredOnly: true`
            // serves ONLY them (retired rows carrying `retiredAt`). The two
            // flags together are contradictory → `-32602`. Both flags are
            // deliberately lenient — a non-bool value coerces to `false`
            // (documented `includeRetired` precedent), it is NOT `-32602`
            // like v8.1 `note.list` `projection`. Every variant additionally
            // carries `retiredCount` (one covering-index SQL COUNT of the
            // workspace's soft-retired sessions, v8.2). The count is a
            // second statement after the rows read, with no snapshot
            // isolation across the two: a retire/restore landing between
            // them can skew `retiredCount` off the returned rows by one —
            // tolerated by design, since the paired `agent:retired` /
            // `agent:restored` events let clients reconcile.
            let include_retired = params
                .get("includeRetired")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let retired_only = params
                .get("retiredOnly")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if include_retired && retired_only {
                return Err(invalid_params(
                    "includeRetired and retiredOnly are mutually exclusive",
                ));
            }
            // Row scope (§5.5): `scope` selects ONE bin of the non-retired
            // sessions — `"topLevel"` / `"delegated"` / `"background"` —
            // while absent / null / `"all"` keep today's read. Unlike the
            // lenient retired flags, an unknown or non-string `scope` is
            // `-32602`, never coerced, and a bin scope cannot be combined
            // with either retired flag (retired is its own bin). A
            // `delegated` read narrows by `parentAgentId` OR `orphanedOnly`
            // (never both). Every variant additionally carries
            // `scopeCounts` (one grouped SQL aggregate over the non-retired
            // rows) and `delegatedCounts` (one grouped aggregate over the
            // non-retired delegated rows, per direct parent, with its
            // `orphaned` sub-aggregate) under the same
            // no-snapshot-isolation tolerance as `retiredCount`.
            let scope = parse_agent_list_scope(params, include_retired || retired_only)?;
            // Attribute the dispatch to its read variant for the profiling
            // WARNs (flags only — see `RPC_REQUEST_SHAPE_FIELD`).
            tracing::Span::current().record(
                RPC_REQUEST_SHAPE_FIELD,
                agent_list_request_shape(scope.as_ref(), include_retired, retired_only).as_str(),
            );
            // Paged for every caller (§5.5 "Paged agent lists and queues"):
            // the reply carries `nextToken` (`null` after the last page) next
            // to the whole-workspace counts.
            let (limit, token) = list_page_params(params)?;
            let selection = match scope {
                Some(scope) => intent_core::AgentListSelection::Scoped(scope),
                None if retired_only => intent_core::AgentListSelection::RetiredOnly,
                None if include_retired => intent_core::AgentListSelection::All,
                None => intent_core::AgentListSelection::Active,
            };
            let page = api
                .agent_list_page(ws.clone(), selection, limit, token)
                .await
                .map_err(domain_to_rpc)?;
            let next_token = page.next_token;
            let agents = page.agents;
            let retired_count = api
                .agent_retired_count(ws.clone())
                .await
                .map_err(domain_to_rpc)?;
            let scope_counts = api
                .agent_scope_counts(ws.clone())
                .await
                .map_err(domain_to_rpc)?;
            let delegated_counts = api
                .agent_delegated_counts(ws)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({
                "agents": agents,
                "retiredCount": retired_count,
                "scopeCounts": scope_counts,
                "delegatedCounts": delegated_counts,
                "nextToken": next_token,
            }))
        }
        "agent.listActive" => api.agent_list_active().await.map_err(domain_to_rpc),
        "agent.get" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            match api.agent_get(agent_id, ws).await {
                Ok(agent) => Ok(json!({ "agent": agent })),
                Err(Error::NotFound(_)) => Err(not_found("Agent not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.getCondensedTimeline" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            let limit = match params.get("limit") {
                None | Some(Value::Null) => None,
                Some(v) => match v.as_i64() {
                    Some(i) => Some(i),
                    _ => return Err(invalid_params("limit must be an integer")),
                },
            };
            let next_token = opt_str_strict(params, "nextToken")?.filter(|s| !s.trim().is_empty());
            let around_message_id =
                opt_str_strict(params, "aroundMessageId")?.filter(|s| !s.trim().is_empty());
            let around_seq = match params.get("aroundSeq") {
                None | Some(Value::Null) => None,
                Some(v) => match v.as_i64() {
                    Some(i) if i >= 0 => Some(i),
                    None if v.as_u64().is_some() => Some(i64::MAX),
                    _ => return Err(invalid_params("aroundSeq must be a non-negative integer")),
                },
            };
            let include_in_progress = match params.get("includeInProgress") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => {
                    return Err(invalid_params("includeInProgress must be a boolean"));
                }
            };
            let request = intent_core::condensed_timeline::CondensedTimelineRequest {
                agent_id,
                workspace_id: ws,
                limit,
                next_token,
                around_message_id,
                around_seq,
                include_in_progress,
            };
            match api.agent_get_condensed_timeline(request).await {
                Ok(v) => Ok(v),
                Err(Error::NotFound(_)) => Err(not_found("Agent not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.getCondensedGroup" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            let start_seq = match params.get("startSeq").and_then(Value::as_i64) {
                Some(i) if i >= 0 => i,
                _ => return Err(invalid_params("startSeq must be a non-negative integer")),
            };
            let end_seq = match params.get("endSeq").and_then(Value::as_i64) {
                Some(i) if i >= start_seq => i,
                _ => return Err(invalid_params("endSeq must be an integer >= startSeq")),
            };
            let detail = match params.get("detail") {
                None | Some(Value::Null) => {
                    intent_core::condensed_timeline::CondensedGroupDetail::Headers
                }
                Some(Value::String(s)) if s == "headers" => {
                    intent_core::condensed_timeline::CondensedGroupDetail::Headers
                }
                Some(Value::String(s)) if s == "messages" => {
                    intent_core::condensed_timeline::CondensedGroupDetail::Messages
                }
                Some(_) => {
                    return Err(invalid_params("detail must be \"headers\" or \"messages\""));
                }
            };
            let limit = match params.get("limit") {
                None | Some(Value::Null) => None,
                Some(v) => match v.as_i64() {
                    Some(i) => Some(i),
                    _ => return Err(invalid_params("limit must be an integer")),
                },
            };
            let next_token = opt_str_strict(params, "nextToken")?.filter(|s| !s.trim().is_empty());
            let around_message_id =
                opt_str_strict(params, "aroundMessageId")?.filter(|s| !s.trim().is_empty());
            let include_bookkeeping = match params.get("includeBookkeeping") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => {
                    return Err(invalid_params("includeBookkeeping must be a boolean"));
                }
            };
            let request = intent_core::condensed_timeline::CondensedGroupRequest {
                agent_id,
                start_seq,
                end_seq,
                detail,
                limit,
                next_token,
                around_message_id,
                include_bookkeeping,
                workspace_id: ws,
            };
            match api.agent_get_condensed_group(request).await {
                Ok(v) => Ok(v),
                Err(Error::NotFound(_)) => Err(not_found("Agent not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.getConversation" => {
            let agent_id = require_agent_id(params)?;
            let limit = opt_int(params, "limit");
            let ws = opt_workspace_id(params);
            let page_token = opt_str(params, "nextToken");
            // Additive seek params (§5.5): `aroundMessageId` — the page
            // containing this message (unknown ids surface as `-32602`
            // naming the id via domain_to_rpc; empty/whitespace ids are
            // treated as absent) — and `aroundIndex` — the page containing
            // this 0-based ordinal from the oldest message (out-of-range
            // clamps in the service; negative or non-integer is `-32602`).
            // Supplying both is `-32602` naming the conflict.
            let around_message_id =
                opt_str(params, "aroundMessageId").filter(|s| !s.trim().is_empty());
            let around_index = match params.get("aroundIndex") {
                None | Some(Value::Null) => None,
                Some(v) => match v.as_i64() {
                    Some(i) if i >= 0 => Some(i),
                    // Integers beyond i64::MAX are still valid overshoots —
                    // clamp them like any other out-of-range estimate.
                    None if v.as_u64().is_some() => Some(i64::MAX),
                    _ => return Err(invalid_params("aroundIndex must be a non-negative integer")),
                },
            };
            if around_message_id.is_some() && around_index.is_some() {
                return Err(invalid_params(
                    "aroundMessageId and aroundIndex are mutually exclusive",
                ));
            }
            // `projection` param (§5.5): slim is the wire default since
            // v8.0 — absent / null and the explicit `"slim"` all serve
            // bounded tool/image block bodies; any other value is `-32602`.
            let projection = parse_projection(params)?;
            // Additive `includeInProgress` param (§5.5, monorepo#3647):
            // opt-in to the in-flight turn's partial assistant message as a
            // trailing `inProgress: true` row on tail pages. Absent / null /
            // false keep responses byte-identical; any non-boolean is
            // `-32602`.
            let include_in_progress = match params.get("includeInProgress") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => {
                    return Err(invalid_params("includeInProgress must be a boolean"));
                }
            };
            match api
                .agent_get_conversation(
                    agent_id,
                    limit,
                    ws,
                    page_token,
                    around_message_id,
                    around_index,
                    projection,
                    include_in_progress,
                )
                .await
            {
                Ok(v) => Ok(v),
                Err(Error::NotFound(_)) => Err(not_found("Agent not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.listUserMessages" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            let preview_chars = opt_int(params, "previewChars");
            let limit = opt_int(params, "limit");
            let next_token = opt_str_strict(params, "nextToken")?;
            match api
                .agent_list_user_messages(agent_id, ws, preview_chars, limit, next_token)
                .await
            {
                Ok(v) => Ok(v),
                Err(Error::NotFound(_)) => Err(not_found("Agent not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.getMessageBlock" => {
            let agent_id = require_agent_id(params)?;
            let message_id = require_str_param(params, "messageId")?;
            let block_id = require_str_param(params, "blockId")?;
            let ws = opt_workspace_id(params);
            let page = parse_message_block_page(params)?;
            match api
                .agent_get_message_block(agent_id, message_id, block_id, ws, page)
                .await
            {
                Ok(v) => Ok(v),
                Err(Error::NotFound(_)) => Err(not_found("Agent not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.getSessionStats" => {
            let session_id =
                require_str_param(params, "sessionId").map(|s| AgentId::from(s.as_str()))?;
            let ws = opt_workspace_id(params);
            match api.agent_get_session_stats(session_id, ws).await {
                Ok(v) => Ok(v),
                Err(Error::NotFound(_)) => Err(not_found("Session not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.getSession" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            match api.agent_get_session_bounded(agent_id, ws).await {
                Ok(session) => Ok(json!({ "session": session })),
                Err(Error::NotFound(_)) => Err(not_found("Agent not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.update" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            let changes = params
                .get("changes")
                .cloned()
                .ok_or_else(|| invalid_params("Missing required parameter: changes"))?;
            match api.agent_update(agent_id, ws, changes).await {
                Ok(v) => Ok(v),
                Err(Error::NotFound(_)) => Err(not_found("Agent not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.appendMessage" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            let role = require_str_param(params, "role")?;
            let content = params
                .get("contentBlocks")
                .or_else(|| params.get("content"))
                .cloned()
                .ok_or_else(|| invalid_params("Missing required parameter: contentBlocks"))?;
            let metadata = opt_value(params, "metadata");
            match api
                .agent_append_message(agent_id, ws, role, content, metadata)
                .await
            {
                Ok(v) => Ok(v),
                Err(Error::NotFound(_)) => Err(not_found("Agent not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.replaceMessages" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            let messages = params
                .get("messages")
                .cloned()
                .ok_or_else(|| invalid_params("Missing required parameter: messages"))?;
            match api.agent_replace_messages(agent_id, ws, messages).await {
                Ok(v) => Ok(v),
                Err(Error::NotFound(_)) => Err(not_found("Agent not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "agent.getCreationPreferences" => api
            .agent_get_creation_preferences(require_ws_note(params)?)
            .await
            .map_err(domain_to_rpc),
        "agent.create" => {
            // Agent ids are server-assigned: reject stale clients that still
            // send `agentId` before the request reaches the service (checked
            // ahead of every other param so the stale-client signal is
            // unambiguous even on otherwise-malformed requests).
            if params.get("agentId").is_some_and(|v| !v.is_null()) {
                return Err(invalid_params(
                    "agentId: agent IDs are server-assigned and the field must be omitted",
                ));
            }
            if let Some(message) = intent_core::placement::misplaced_member(params) {
                return Err(invalid_params(message));
            }
            let ws = require_ws_note(params)?;
            let name = opt_str(params, "name");
            let model = opt_str(params, "model");
            let specialist_id = opt_str(params, "specialistId");
            let idempotency_key = opt_str(params, "idempotencyKey");
            // Widened FE-facing spawn hints (P2-12a): `provider`/`agentType`/
            // `metadata`/`workspacePath`/`workspaceContext`. All optional and
            // additive — omitted params behave exactly as pre-widening
            // callers. Empty/whitespace-only string hints are collapsed to
            // `None` at the boundary so downstream selection logic never sees
            // an ambiguous `Some("")` (Copilot #78 review).
            //
            // `nameExplicitlySet` lets a client mark a supplied `name` as a
            // non-explicit placeholder (`false`) so the agent's guarded
            // opening-turn self-rename (`agent.rename` with
            // `skipIfExplicitlySet: true`) still applies. Omitted/null keeps
            // the service default (`name.is_some()`); non-boolean values are
            // rejected rather than silently dropped because a dropped value
            // would flip the persisted flag's default.
            let name_explicitly_set = opt_bool_strict(params, "nameExplicitlySet")?;
            // `reasoningEffort` deliberately uses `opt_str`, not
            // `opt_nonempty_str`: at creation a present-but-blank value is an
            // explicit clear, and the service seam distinguishes it from an
            // absent param (absent is what lets the settings default
            // `model.defaultReasoningEffort` apply). Collapsing `""` here
            // would silently promote a caller's clear into the settings
            // default. The blank is dropped downstream, so the persisted
            // field is still `NULL` either way.
            let extra = AgentCreateExtra {
                remember_specialist: opt_bool_strict(params, "rememberSpecialist")?
                    .unwrap_or(false),
                provider: opt_nonempty_str(params, "provider"),
                reasoning_effort: opt_str(params, "reasoningEffort"),
                agent_type: opt_nonempty_str(params, "agentType"),
                metadata: opt_value(params, "metadata"),
                workspace_path: opt_nonempty_str(params, "workspacePath"),
                workspace_context: opt_value(params, "workspaceContext"),
                context_references: opt_value(params, "contextReferences"),
                image_blocks: opt_value(params, "imageBlocks"),
                file_blocks: opt_value(params, "fileBlocks"),
                is_background: opt_bool(params, "isBackground"),
                name_explicitly_set,
                // The documented placement object; omitted means local,
                // `null` or an invalid object is `-32602`.
                placement: params
                    .get("placement")
                    .map(|value| serde_json::from_value(value.clone()))
                    .transpose()
                    .map_err(|e| invalid_params(format!("placement: {e}")))?,
                isolated: opt_bool_strict(params, "isolated")?,
            };
            // FE/RPC front door: top-level creates stay parentless.
            let result = api
                .agent_create(ws, name, model, specialist_id, None, idempotency_key, extra)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.delegate" => {
            let entries = params.get("tasks").and_then(Value::as_array);
            if let Some(message) = std::iter::once(params)
                .chain(entries.into_iter().flatten().filter_map(Value::as_object))
                .find_map(intent_core::placement::misplaced_member)
            {
                return Err(invalid_params(message));
            }
            let ws = require_ws_note(params)?;
            let mut rest = params.clone();
            rest.remove("workspaceId");
            let input: AgentDelegateInput = serde_json::from_value(Value::Object(rest))
                .map_err(|e| invalid_params(format!("invalid params: {e}")))?;
            // FE/RPC front door: top-level creates stay parentless.
            let result = api
                .agent_delegate(ws, input, None)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.sendToTask" => {
            let ws = require_ws_note(params)?;
            let task_note_id = require_str_param(params, "taskNoteId").map(NoteId::from)?;
            let message = require_str_param(params, "message")?;
            let priority = opt_str(params, "priority");
            // Same opaque per-message payload as `agent.sendMessage` below
            // (PROTOCOL §5.5) — persisted on the assignee's user row.
            // Attribution fields are reserved (daemon-stamped, agent callers
            // only) and stripped at this user-origin front door.
            let message_metadata = strip_sender_attribution(opt_value(params, "messageMetadata"));
            let result = api
                .agent_send_to_task(ws, task_note_id, message, priority, message_metadata)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.sendMessage" => {
            let agent_id = require_agent_id(params)?;
            let content = require_str_param(params, "content")?;
            let ws = require_ws_note(params)?;
            // Conversation goal (§5.5): a recognized `/goal` command runs here,
            // before every send-path side effect; nothing below sees it.
            if let Some(statement) = goal_command_statement(params, &content)? {
                return api
                    .agent_goal_command(Some(ws), agent_id, statement)
                    .await
                    .map_err(domain_to_rpc);
            }
            let message_id = opt_str(params, "messageId");
            let image_blocks = opt_value(params, "imageBlocks");
            let file_blocks = opt_value(params, "fileBlocks");
            let priority = opt_str(params, "priority");
            // Per-turn prompt-assembly hints (PROTOCOL §5.5): `stdinContext`
            // is prepended verbatim to the outbound prompt as a `Context:`
            // block (reference-parity `acp-provider.ts`); `noteIds` and
            // `contextReferences` are threaded to the prompt builder for
            // downstream note-image / context-reference resolution.
            let note_ids = opt_value(params, "noteIds");
            let stdin_context = opt_str(params, "stdinContext");
            let context_references = opt_value(params, "contextReferences");
            // Opaque per-message payload (PROTOCOL §5.5): the FE attaches
            // arbitrary JSON to distinguish daemon-initiated turns (e.g.
            // `{ source: "system" }`). Persisted on the user message row via
            // the store's metadata-aware append — passed through unmodified
            // except the reserved attribution fields, which are stripped at
            // this user-origin front door.
            let message_metadata = strip_sender_attribution(opt_value(params, "messageMetadata"));
            // `userAppMessageId` (PROTOCOL §5.5): the FE's client-minted
            // logical identity for its optimistic user message. Folded into
            // the row `metadata` here so it persists without a schema change,
            // then lifted back out as the wire `appMessageId` on transcript
            // reads and echoed on the `agent:message` event so the FE dedup
            // guard can match its optimistic insert. The assistant-side ids
            // (`assistantMessageId` / `assistantAppMessageId`) remain
            // unconsumed: assistant rows are keyed on the server-minted
            // UUIDv7 id.
            let message_metadata = merge_user_app_message_id(params, message_metadata)?;
            // Origin (PROTOCOL §5.5): the FE RPC front door is the ONLY
            // user-originated entry point. A user send does not by itself
            // resolve pending questions: only an answer-tagged row
            // (`messageMetadata.type = "question_answers"`) or
            // `agent.dismissQuestions` retires the pending Q&A.
            let result = api
                .agent_send_message(
                    ws,
                    agent_id,
                    content,
                    message_id,
                    image_blocks,
                    file_blocks,
                    priority,
                    note_ids,
                    stdin_context,
                    context_references,
                    message_metadata,
                    MessageOrigin::User,
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.sendQueuedMessagesNow" => {
            let agent_id = require_agent_id(params)?;
            let ws = require_ws_note(params)?;
            let ids = params
                .get("messageIds")
                .ok_or_else(|| invalid_params("messageIds is required"))?;
            let message_ids: Vec<String> =
                serde_json::from_value(ids.clone()).map_err(|e| invalid_params(e.to_string()))?;
            api.agent_send_queued_messages_now(ws, agent_id, message_ids)
                .await
                .map_err(domain_to_rpc)
        }
        "agent.sendQueuedMessageNow" => {
            let agent_id = require_agent_id(params)?;
            let message_id = require_str_param(params, "messageId")?;
            let ws = require_ws_note(params)?;
            // `mode` (agent steer): "interrupt" (default) or "steer".
            let steer = match params.get("mode") {
                None | Some(Value::Null) => false,
                Some(Value::String(mode)) if mode == "interrupt" => false,
                Some(Value::String(mode)) if mode == "steer" => true,
                Some(_) => return Err(invalid_params("mode must be \"interrupt\" or \"steer\"")),
            };
            let result = if steer {
                api.agent_steer_queued_message_now(ws, agent_id, message_id)
                    .await
            } else {
                api.agent_send_queued_message_now(ws, agent_id, message_id)
                    .await
            }
            .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.dismissQuestions" => {
            let agent_id = require_agent_id(params)?;
            let message_id = require_str_param(params, "messageId")?;
            let ws = require_ws_note(params)?;
            let result = api
                .agent_dismiss_questions(ws, agent_id, message_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.resolveProposal" => {
            let agent_id = require_agent_id(params)?;
            let proposal_id = require_str_param(params, "proposalId")?;
            let outcome = require_str_param(params, "outcome")?;
            let detail = opt_str(params, "detail");
            let ws = require_ws_note(params)?;
            let result = api
                .agent_resolve_proposal(ws, agent_id, proposal_id, outcome, detail, None)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.rpcMethods" => {
            let methods = crate::agent_rpc::agent_rpc_methods();
            Ok(json!({ "count": methods.len(), "methods": methods }))
        }
        "agent.resolveRpcProposal" => {
            let agent_id = require_agent_id(params)?;
            let proposal_id = require_str_param(params, "proposalId")?;
            let decision = require_str_param(params, "decision")?;
            let ws = require_ws_note(params)?;
            api.agent_resolve_rpc_proposal(ws, agent_id, proposal_id, decision)
                .await
                .map_err(domain_to_rpc)
        }
        "agent.setGoal" => {
            let agent_id = require_agent_id(params)?;
            // `goal: string | null`; empty (after trim) or null removes it.
            let goal = match params.get("goal") {
                Some(Value::String(goal)) => Some(goal.clone()),
                Some(Value::Null) => None,
                None => return Err(invalid_params("goal is required (a string or null)")),
                Some(_) => return Err(invalid_params("goal must be a string or null")),
            };
            api.agent_set_goal(opt_workspace_id(params), agent_id, goal)
                .await
                .map_err(domain_to_rpc)
        }
        "agent.compact" => {
            let agent_id = require_agent_id(params)?;
            // `thenMessage` is an ordinary user send: the caller-supplied
            // metadata is cleaned like the `agent.sendMessage` front door's.
            let then_message = match params.get("thenMessage") {
                None | Some(Value::Null) => None,
                Some(Value::Object(then)) => {
                    let metadata = strip_sender_attribution(then.get("messageMetadata").cloned());
                    let metadata = merge_user_app_message_id(then, metadata)?;
                    let mut then = then.clone();
                    then.remove("userAppMessageId");
                    match metadata {
                        Some(metadata) => then.insert("messageMetadata".into(), metadata),
                        None => then.remove("messageMetadata"),
                    };
                    Some(Value::Object(then))
                }
                Some(_) => return Err(invalid_params("thenMessage must be an object")),
            };
            api.agent_compact(opt_workspace_id(params), agent_id, then_message)
                .await
                .map_err(domain_to_rpc)
        }
        "agent.handOff" => {
            if let Some(message) = intent_core::placement::misplaced_member(params) {
                return Err(invalid_params(message));
            }
            api.agent_hand_off(Value::Object(params.clone()))
                .await
                .map_err(domain_to_rpc)
        }
        "agent.markSeen" => {
            let agent_id = require_agent_id(params)?;
            let message_id = require_str_param(params, "messageId")?;
            let ws = require_ws_note(params)?;
            let result = api
                .agent_mark_seen(ws, agent_id, message_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.editAndRegenerate" => {
            let agent_id = require_agent_id(params)?;
            let message_id = require_str_param(params, "messageId")?;
            let content = require_str_param(params, "content")?;
            let ws = require_ws_note(params)?;
            let image_blocks = opt_value(params, "imageBlocks");
            let file_blocks = opt_value(params, "fileBlocks");
            let model = opt_str(params, "model");
            let result = api
                .agent_edit_and_regenerate(
                    ws,
                    agent_id,
                    message_id,
                    content,
                    image_blocks,
                    file_blocks,
                    model,
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.queueMessage" => {
            let agent_id = require_agent_id(params)?;
            let content = require_str_param(params, "content")?;
            // Conversation goal (§5.5): a recognized `/goal` command runs
            // before queueing and enqueues nothing; a running turn continues.
            // `messageId` has no effect on a command, so it is checked after.
            if let Some(statement) = goal_command_statement(params, &content)? {
                return api
                    .agent_goal_command(opt_workspace_id(params), agent_id, statement)
                    .await
                    .map_err(domain_to_rpc);
            }
            let message_id = match params.get("messageId") {
                None => None,
                Some(Value::String(id)) if !id.is_empty() => Some(id.clone()),
                Some(_) => return Err(invalid_params("messageId must be a nonempty string")),
            };
            let image_blocks = opt_value(params, "imageBlocks");
            let file_blocks = opt_value(params, "fileBlocks");
            // Opaque per-message payload (PROTOCOL §5.5), captured on the
            // queued entry so the drain-time persist writes the same row
            // metadata a direct `agent.sendMessage` would (a queued
            // `question_answers` answer resolves the pending question set).
            // Same user-origin front door as `agent.sendMessage`: the
            // reserved attribution fields are stripped; a non-object value
            // is rejected.
            let message_metadata = match opt_value(params, "messageMetadata") {
                None => None,
                Some(Value::Object(obj)) => strip_sender_attribution(Some(Value::Object(obj))),
                Some(_) => return Err(invalid_params("messageMetadata must be an object")),
            };
            let result = api
                .agent_queue_submission(
                    agent_id,
                    message_id,
                    content,
                    image_blocks,
                    file_blocks,
                    message_metadata,
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.editQueuedMessage" => {
            let agent_id = require_agent_id(params)?;
            let message_id = require_str_param(params, "messageId")?;
            let content = require_str_param(params, "content")?;
            let editing = opt_bool(params, "editing");
            let result = api
                .agent_edit_queued_message(agent_id, message_id, content, editing)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.removeQueuedMessage" => {
            let agent_id = require_agent_id(params)?;
            let message_id = require_str_param(params, "messageId")?;
            let result = api
                .agent_remove_queued_message(agent_id, message_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.getQueue" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            // Paged for every caller (§5.5 "Paged agent lists and queues").
            let (limit, token) = list_page_params(params)?;
            api.agent_get_queue_page(agent_id, ws, limit, token)
                .await
                .map_err(domain_to_rpc)
        }
        "agent.workers.list" => {
            let ws = WorkspaceId::from(require_wire_id(params, "workspaceId")?);
            let agent = AgentId::from(require_wire_id(params, "agentId")?.as_str());
            api.agent_workers_list(ws, agent)
                .await
                .map_err(domain_to_rpc)
        }
        "agent.workers.stop" => {
            let ws = WorkspaceId::from(require_wire_id(params, "workspaceId")?);
            let agent = AgentId::from(require_wire_id(params, "agentId")?.as_str());
            let generation = require_wire_id(params, "connectionGeneration")?;
            let task = require_wire_id(params, "asyncTaskId")?;
            api.agent_workers_stop(ws, agent, generation, task)
                .await
                .map_err(domain_to_rpc)
        }
        "agent.stop" => {
            let agent_id = require_agent_id(params)?;
            let result = api.agent_stop(agent_id).await.map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.setModel" => {
            let agent_id = require_agent_id(params)?;
            let model_id = require_str_param(params, "modelId")?;
            // Optional explicit provider (additive, PROTOCOL §5.5): empty /
            // whitespace-only (and JSON null) are treated as absent so older
            // clients sending a blank field keep the historical behavior; a
            // present non-string value is a malformed request — reject it
            // rather than silently falling back to the legacy path.
            match params.get("providerId") {
                None | Some(Value::Null | Value::String(_)) => {}
                Some(_) => {
                    return Err(invalid_params(
                        "agent.setModel: providerId must be a string",
                    ))
                }
            }
            let provider_id = opt_nonempty_str(params, "providerId").map(|s| s.trim().to_string());
            let ws = require_ws_note(params)?;
            let result = api
                .agent_set_model(ws, agent_id, model_id, provider_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.getModels" => {
            let result = api.agent_get_models().await.map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.enhancePrompt" => {
            // One-shot prompt-enhance / AI-layout generation (PROTOCOL §5.31).
            let prompt = require_str_param(params, "prompt")?;
            if prompt.trim().is_empty() {
                return Err(invalid_params("prompt cannot be empty"));
            }
            let mode = opt_str(params, "mode").unwrap_or_else(|| "enhance".to_string());
            if mode != "enhance" && mode != "layout" {
                return Err(invalid_params("mode must be \"enhance\" or \"layout\""));
            }
            let model = opt_str(params, "model");
            let ws = opt_workspace_id(params);
            let timeout_ms = match params.get("timeoutMs") {
                None | Some(Value::Null) => None,
                Some(v) => Some(
                    v.as_u64()
                        .filter(|n| *n > 0)
                        .ok_or_else(|| invalid_params("timeoutMs must be a positive integer"))?,
                ),
            };
            let result = api
                .agent_enhance_prompt(prompt, mode, model, ws, timeout_ms)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.completeOnce" => {
            // Stateless one-shot prompt→completion RPC (PROTOCOL §5.32). Ports
            // the FE `background-request.service.ts` slug-generation +
            // note-status callers so no ACPProvider / ephemeral session is
            // needed. The daemon reaps the CLI on any failure path — no
            // session/agent state is created, so there is nothing to
            // garbage-collect on error.
            let prompt = require_str_param(params, "prompt")?;
            if prompt.trim().is_empty() {
                return Err(invalid_params("prompt cannot be empty"));
            }
            let system_prompt = opt_str(params, "systemPrompt");
            let model = opt_str(params, "model");
            let reasoning_effort = match params.get("reasoningEffort") {
                None | Some(Value::Null) => None,
                Some(Value::String(value)) => Some(value.clone()),
                Some(_) => return Err(invalid_params("reasoningEffort must be a string or null")),
            };
            // Optional quick-action `type` hint (`commit` / `pr` / `review` /
            // `fast`): keys `quickActions.typeOverrides` in the daemon-side
            // resolution the op applies when no explicit `model` is sent
            // (monorepo#1734). Free-form on the wire — an unknown key simply
            // misses the override map.
            let quick_action_type = opt_nonempty_str(params, "type");
            let ws = opt_workspace_id(params);
            let timeout_ms = match params.get("timeoutMs") {
                None | Some(Value::Null) => None,
                Some(v) => Some(
                    v.as_u64()
                        .filter(|n| *n > 0)
                        .ok_or_else(|| invalid_params("timeoutMs must be a positive integer"))?,
                ),
            };
            let result = api
                .agent_complete_once(
                    prompt,
                    system_prompt,
                    model,
                    quick_action_type,
                    ws,
                    timeout_ms,
                    reasoning_effort,
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.respondPermission" => {
            // Resolve an outstanding interactive prompt (PROTOCOL §8). `requestId`
            // is required; the §8 `outcome` object is validated in the handler so
            // a malformed shape surfaces as -32602.
            let request_id = require_str_param(params, "requestId")?;
            require_present(params, "outcome")?;
            let outcome = params.get("outcome").cloned().unwrap_or(Value::Null);
            let result = api
                .agent_respond_permission(request_id, outcome)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.pendingPermissions" => {
            // Snapshot outstanding prompts (PROTOCOL §8), optionally filtered to a
            // single agent by `agentId` (= `sessionId`).
            let agent_id = opt_str(params, "agentId").map(|s| AgentId::from(s.as_str()));
            let result = api
                .agent_pending_permissions(agent_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.importableSessions.list" => {
            // Existing provider sessions that can become Intent agents
            // (PROTOCOL §5.5). `provider` narrows to one provider (unknown
            // is `-32602`); `query` filters title / cwd / sessionId.
            let provider = opt_str_strict(params, "provider")?.filter(|p| !p.trim().is_empty());
            let query = opt_str_strict(params, "query")?;
            let cursor = opt_str_strict(params, "cursor")?;
            let limit = opt_positive_usize(params, "limit")?;
            api.agent_importable_sessions_list(provider, query, cursor, limit)
                .await
                .map_err(domain_to_rpc)
        }
        "agent.importSession" => {
            // Import one listed session as a new top-level agent with its
            // history (PROTOCOL §5.5). A missing session is `-32602 not-found`.
            let ws = require_ws_note(params)?;
            let provider = require_str_param(params, "provider")?;
            let session_id = require_str_param(params, "sessionId")?;
            let name = opt_str_strict(params, "name")?;
            api.agent_import_session(ws, provider, session_id, name)
                .await
                .map_err(domain_to_rpc)
        }
        "agent.rename" => {
            let agent_id = require_agent_id(params)?;
            let name = require_str_param(params, "name")?;
            let trimmed = name.trim().to_string();
            if trimmed.is_empty() {
                return Err(invalid_params("Name cannot be empty"));
            }
            // `skipIfExplicitlySet` (optional, default false): leave an
            // already-explicitly-named session untouched (P3-1.2b; the FE
            // `renameAgent` option) — the result then carries `skipped: true`.
            let skip_if_explicitly_set = opt_bool(params, "skipIfExplicitlySet").unwrap_or(false);
            let result = api
                .agent_rename(agent_id, trimmed, skip_if_explicitly_set)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.delete" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            // Delete grace window (§5.5): `undoDelayMs > 0` schedules an
            // in-memory pending deletion instead of committing now. Absent
            // or 0 keeps the immediate-delete behavior byte-identical.
            let undo_delay_ms = match params.get("undoDelayMs") {
                None | Some(Value::Null) => 0,
                Some(v) => v.as_u64().ok_or_else(|| {
                    invalid_params("Invalid parameter: undoDelayMs must be a non-negative integer")
                })?,
            };
            if undo_delay_ms > 0 {
                let delete_at = api
                    .agent_schedule_delete(agent_id, ws, undo_delay_ms)
                    .await
                    .map_err(domain_to_rpc)?;
                Ok(json!({ "success": true, "scheduled": true, "deleteAt": delete_at }))
            } else {
                let result = api
                    .agent_delete(agent_id, ws)
                    .await
                    .map_err(domain_to_rpc)?;
                Ok(result)
            }
        }
        "agent.cancelDelete" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            let cancelled = api
                .agent_cancel_delete(agent_id, ws)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({ "cancelled": cancelled }))
        }
        "agent.retire" => {
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            let reason = opt_str_strict(params, "reason")?;
            api.agent_retire(agent_id, ws, reason)
                .await
                .map_err(domain_to_rpc)
        }
        "agent.restore" => {
            // Soft retire undo (§5.5): clear `retiredAt`, returning the
            // session to normal service. User/FE-initiated only — there is
            // deliberately no MCP binding. Restoring a non-retired session
            // is the no-op `{ success: true, restored: false }`.
            let agent_id = require_agent_id(params)?;
            let ws = opt_workspace_id(params);
            let result = api
                .agent_restore(agent_id, ws)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.retry" => {
            let agent_id = require_agent_id(params)?;
            let ws = require_ws_note(params)?;
            let result = api.agent_retry(ws, agent_id).await.map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.retrySetup" => {
            let agent_id = require_agent_id(params)?;
            let ws = require_ws_note(params)?;
            let result = api
                .agent_retry_setup(ws, agent_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.wakeOrCreate" => {
            if let Some(message) = std::iter::once(params)
                .chain(params.get("create").and_then(Value::as_object))
                .find_map(intent_core::placement::misplaced_member)
            {
                return Err(invalid_params(message));
            }
            let ws = require_ws_note(params)?;
            let task_note_id = require_str_param(params, "taskNoteId").map(NoteId::from)?;
            let context_message = require_str_param(params, "contextMessage")?;
            // Widened wire input (C1d-10a). All fields optional so the
            // pre-widening 3-required-params call shape stays green;
            // `create.*` is parsed via serde (a missing `create` object
            // collapses to `None`, empty subfields collapse to `None`).
            let create = params
                .get("create")
                .filter(|v| !v.is_null())
                .cloned()
                .map(serde_json::from_value::<AgentWakeCreateOptions>)
                .transpose()
                .map_err(|e| {
                    invalid_params(format!("agent.wakeOrCreate: invalid `create` payload: {e}"))
                })?;
            // `reasoningEffort` uses `opt_str` for the same reason as
            // `agent.create` above: on the create branch a present-but-blank
            // value is an explicit clear that must not fall through to the
            // settings default.
            let input = AgentWakeOrCreateInput {
                model: opt_nonempty_str(params, "model"),
                reasoning_effort: opt_str(params, "reasoningEffort"),
                caller_agent_id: opt_nonempty_str(params, "callerAgentId")
                    .map(|s| AgentId::from(s.as_str())),
                delegation_depth: params.get("delegationDepth").and_then(Value::as_i64),
                // Reserved attribution fields stripped: same user-origin
                // front door rule as `agent.sendMessage` / `agent.sendToTask`.
                message_metadata: strip_sender_attribution(opt_value(params, "messageMetadata")),
                create,
            };
            let result = api
                .agent_wake_or_create(ws, task_note_id, context_message, input)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.summary" => {
            let ws = require_ws_note(params)?;
            let agent_id = require_agent_id(params)?;
            let result = api
                .agent_summary(ws, agent_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.reportToParent" => {
            let ws = require_ws_note(params)?;
            require_present(params, "report")?;
            let report = params.get("report").cloned().unwrap_or(Value::Null);
            // No agent-caller context over the RPC front door → always -32603.
            let result = api
                .agent_report_to_parent(ws, report, None)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.getSubscriptions" => {
            let ws = require_ws_note(params)?;
            let agent_id = require_agent_id(params)?;
            let result = api
                .agent_get_subscriptions(ws, agent_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.cancelSubscriptions" => {
            let ws = require_ws_note(params)?;
            let agent_id = require_agent_id(params)?;
            // Optional scoping (additive): cancel one watch and/or one
            // delegation group instead of everything. A present-but-non-string
            // id is rejected — falling back to `None` would silently turn a
            // malformed scoped request into an unscoped cancel-everything.
            let subscription_id = match params.get("subscriptionId") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.clone()),
                Some(_) => return Err(invalid_params("subscriptionId must be a string")),
            };
            let group_id = match params.get("groupId") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.clone()),
                Some(_) => return Err(invalid_params("groupId must be a string")),
            };
            let result = api
                .agent_cancel_subscriptions(ws, agent_id, subscription_id, group_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.diagnostics" => {
            let ws = require_ws_note(params)?;
            let agent_id = opt_str(params, "agentId").map(AgentId::from);
            let task_note_id = opt_str(params, "taskNoteId").map(NoteId::from);
            let stale_responding_after_ms = opt_int(params, "staleRespondingAfterMs");
            let row_limit = opt_int(params, "limit");
            let result = api
                .agent_diagnostics(
                    ws,
                    agent_id,
                    task_note_id,
                    stale_responding_after_ms,
                    row_limit,
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.listInterrupted" => {
            // No required params; returns pending interrupted agents across all workspaces.
            let result = api.agent_list_interrupted().await.map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.memoryUsage" => {
            // No workspaceId: per-agent memory attribution spans every live
            // agent the daemon's descendant-tree sampler bucketed (§5.5).
            let result = api.agent_memory_usage().await.map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.resolveInterrupted" => {
            // Optional resume/abandon arrays; ids must be pending interrupted_agent rows.
            // If present, must be arrays of strings (reject non-array and non-string elements).
            let resume = match params.get("resume") {
                None => None,
                Some(Value::Array(arr)) => {
                    let mut ids = Vec::with_capacity(arr.len());
                    for (i, v) in arr.iter().enumerate() {
                        match v.as_str() {
                            Some(s) => ids.push(s.to_string()),
                            None => {
                                return Err(invalid_params(format!("resume[{i}] must be a string")))
                            }
                        }
                    }
                    Some(ids)
                }
                Some(_) => return Err(invalid_params("resume must be an array")),
            };
            let abandon = match params.get("abandon") {
                None => None,
                Some(Value::Array(arr)) => {
                    let mut ids = Vec::with_capacity(arr.len());
                    for (i, v) in arr.iter().enumerate() {
                        match v.as_str() {
                            Some(s) => ids.push(s.to_string()),
                            None => {
                                return Err(invalid_params(format!(
                                    "abandon[{i}] must be a string"
                                )))
                            }
                        }
                    }
                    Some(ids)
                }
                Some(_) => return Err(invalid_params("abandon must be an array")),
            };
            let result = api
                .agent_resolve_interrupted(resume, abandon)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.subscribe" => {
            let ws = require_ws_note(params)?;
            require_present(params, "eventTypes")?;
            let event_types = match params.get("eventTypes") {
                Some(Value::Array(items)) => items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect::<Vec<_>>(),
                _ => return Err(invalid_params("eventTypes must be an array")),
            };
            // Optional subscriber identity (monorepo#937): when present, the
            // named agent receives batched wake messages on matching events;
            // absent (FE front door) registers a match-only subscription.
            let subscriber = params
                .get("agentId")
                .and_then(Value::as_str)
                .map(AgentId::from);
            let exclude_self = params.get("excludeSelf").and_then(Value::as_bool);
            let batch_window = opt_int(params, "batchWindow");
            let result = api
                .agent_subscribe(ws, subscriber, event_types, exclude_self, batch_window)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "agent.unsubscribe" => {
            let ws = require_ws_note(params)?;
            let subscription_id = require_str_param(params, "subscriptionId")?;
            let result = api
                .agent_unsubscribe(ws, subscription_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn secret_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // Secret requests (PROTOCOL §5.56). `secret.provide` carries a secret
        // value: it is handed to the service call and never logged, echoed or
        // copied into an error (the request params own the original string).
        "secret.provide" => {
            let ws = require_ws_note(params)?;
            let request_id = require_str_param(params, "requestId")?;
            let value = match params.get("value") {
                Some(Value::String(value)) => value.clone(),
                _ => return Err(invalid_params("Missing required parameter: value")),
            };
            api.secret_provide(ws, request_id, value)
                .await
                .map_err(domain_to_rpc)
        }
        "secret.dismiss" => {
            let ws = require_ws_note(params)?;
            let request_id = require_str_param(params, "requestId")?;
            api.secret_dismiss(ws, request_id)
                .await
                .map_err(domain_to_rpc)
        }
        "secret.list" => {
            let ws = require_ws_note(params)?;
            let agent_id = require_agent_id(params)?;
            api.secret_list(ws, agent_id).await.map_err(domain_to_rpc)
        }
        "secret.forget" => {
            let ws = require_ws_note(params)?;
            let agent_id = require_agent_id(params)?;
            let name = require_str_param(params, "name")?;
            api.secret_forget(ws, agent_id, name)
                .await
                .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn models_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "models.list" => {
            // Additive rich model catalog (PROTOCOL §5.30); optional
            // `providerId` (omitted or empty/whitespace → backward-compatible
            // auggie path) and `forceRefresh` (skip the cache read, await a
            // fresh probe).
            let provider_id = opt_nonempty_str(params, "providerId");
            let force_refresh = opt_bool(params, "forceRefresh").unwrap_or(false);
            let result = api
                .models_list(provider_id, force_refresh)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn stats_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "stats.getUsage" => {
            // Global usage-stats read behind the agentic usage-stats cards;
            // no workspaceId. `period` is "24h" / "month" / "year"; `key`
            // ("YYYY-MM" / "YYYY") is required for month/year and ignored for
            // 24h; `tzOffsetMinutes` (minutes east of UTC, default 0) shifts
            // buckets into the client's local time before grouping.
            let period = require_str_param(params, "period")?;
            let key = opt_str(params, "key");
            let tz_offset_minutes = match params.get("tzOffsetMinutes") {
                None | Some(Value::Null) => 0,
                Some(v) => v
                    .as_i64()
                    .ok_or_else(|| invalid_params("tzOffsetMinutes must be an integer"))?,
            };
            let result = api
                .stats_get_usage(period, key, tz_offset_minutes)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        "stats.getRateHistory" => {
            // Global per-minute token-rate history behind the HUD TOK/MIN
            // chart (§5.39); no workspaceId. `limit` (default 60, max 1440)
            // is the number of trailing minute samples returned.
            let limit = match params.get("limit") {
                None | Some(Value::Null) => None,
                Some(v) => Some(
                    v.as_i64()
                        .ok_or_else(|| invalid_params("limit must be an integer"))?,
                ),
            };
            let result = api
                .stats_get_rate_history(limit)
                .await
                .map_err(domain_to_rpc)?;
            Ok(result)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn git_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "git.status" => {
            let ws = require_ws_note(params)?;
            // §5.6 extension (monorepo#2053): optional `gitRootId` scopes the
            // scan to a registered git root; an unknown/foreign id is -32602.
            let git_root_id = opt_git_root_id(params);
            let force_refresh = opt_bool(params, "forceRefresh").unwrap_or(false);
            let status = api
                .git_status_with_options(ws, git_root_id, force_refresh)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&status)
        }
        "git.getConfig" => {
            let ws = require_ws_note(params)?;
            let config = api.git_get_config(ws).await.map_err(domain_to_rpc)?;
            Ok(json!({ "config": config }))
        }
        "git.stage" => {
            let ws = require_ws_note(params)?;
            require_present(params, "paths")?;
            let paths = params.get("paths").cloned().unwrap_or(Value::Null);
            let staged = api.git_stage(ws, paths).await.map_err(domain_to_rpc)?;
            Ok(json!({ "ok": true, "paths": staged }))
        }
        "git.unstage" => {
            let ws = require_ws_note(params)?;
            require_present(params, "paths")?;
            let paths = params.get("paths").cloned().unwrap_or(Value::Null);
            let unstaged = api.git_unstage(ws, paths).await.map_err(domain_to_rpc)?;
            Ok(json!({ "ok": true, "paths": unstaged }))
        }
        "git.discard" => {
            let ws = require_ws_note(params)?;
            require_present(params, "paths")?;
            let paths = params.get("paths").cloned().unwrap_or(Value::Null);
            let discarded = api.git_discard(ws, paths).await.map_err(domain_to_rpc)?;
            Ok(json!({ "ok": true, "paths": discarded }))
        }
        "git.stageHunk" => {
            let ws = require_ws_note(params)?;
            let file_path = require_str_param(params, "filePath")?;
            let hunk_patch = require_str_param(params, "hunkPatch")?;
            api.git_stage_hunk(ws, file_path, hunk_patch)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({ "ok": true }))
        }
        "git.unstageHunk" => {
            let ws = require_ws_note(params)?;
            let file_path = require_str_param(params, "filePath")?;
            let hunk_patch = require_str_param(params, "hunkPatch")?;
            api.git_unstage_hunk(ws, file_path, hunk_patch)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({ "ok": true }))
        }
        "git.push" => {
            let ws = require_ws_note(params)?;
            let force = parse_bool(params, "force");
            let r = api.git_push(ws, force).await.map_err(domain_to_rpc)?;
            Ok(json!({
                "ok": true,
                "branch": r.get("branch").cloned().unwrap_or(Value::Null),
                "pushedSha": r.get("pushedSha").cloned().unwrap_or(Value::Null),
            }))
        }
        "git.fetch" => {
            let ws = require_ws_note(params)?;
            api.git_fetch(ws).await.map_err(domain_to_rpc)?;
            Ok(json!({ "ok": true }))
        }
        "git.createBranch" => {
            let ws = require_ws_note(params)?;
            let branch_name = require_str_param(params, "branchName")?;
            // Default is `true` (TS parity with `gitService.createBranch`);
            // callers wanting a bare `git branch <name>` pass `checkout:false`.
            // Uses `parse_bool` (rather than `Value::as_bool`) so a string
            // `"false"` is honoured, matching every other boolean arm.
            let checkout = if params.contains_key("checkout") {
                parse_bool(params, "checkout")
            } else {
                true
            };
            let r = api
                .git_create_branch(ws, branch_name, checkout)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({
                "ok": true,
                "branch": r.get("branch").cloned().unwrap_or(Value::Null),
            }))
        }
        "git.checkoutBranch" => {
            let ws = require_ws_note(params)?;
            let branch_name = require_str_param(params, "branchName")?;
            let r = api
                .git_checkout_branch(ws, branch_name)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({
                "ok": true,
                "branch": r.get("branch").cloned().unwrap_or(Value::Null),
            }))
        }
        "git.renameBranch" => {
            let ws = require_ws_note(params)?;
            let old_branch_name = require_str_param(params, "oldBranchName")?;
            let new_branch_name = require_str_param(params, "newBranchName")?;
            let r = api
                .git_rename_branch(ws, old_branch_name, new_branch_name)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({
                "ok": true,
                "oldBranch": r.get("oldBranch").cloned().unwrap_or(Value::Null),
                "newBranch": r.get("newBranch").cloned().unwrap_or(Value::Null),
            }))
        }
        "git.removeLockFile" => {
            let ws = require_ws_note(params)?;
            let r = api.git_remove_lock_file(ws).await.map_err(domain_to_rpc)?;
            Ok(json!({
                "ok": true,
                "removed": r.get("removed").cloned().unwrap_or(Value::Bool(false)),
            }))
        }
        // Path-based Git calls accept optional routing-only `workspaceId`.
        // The explicit path still selects the filesystem target on this daemon.
        "git.getBranches" => {
            let repo_path = require_str_param(params, "repoPath")?;
            let include_remote = parse_bool(params, "includeRemote");
            match api.git_get_branches(repo_path, include_remote).await {
                Ok(branches) => to_result_value(&branches),
                // Nonexistent / non-git repo path → -32602 with the service
                // message verbatim (no `invalid params:` prefix from
                // `domain_to_rpc`).
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "git.branchStatus" => {
            // §5.6 extension (monorepo#2053): `workspaceId` + `gitRootId` may
            // stand in for `repoPath` — the registered root resolves to its
            // path (unknown/foreign id → -32602). `repoPath` wins when both
            // are supplied so existing callers are byte-identical.
            let repo_path = match opt_str(params, "repoPath") {
                Some(p) => p,
                None => match opt_git_root_id(params) {
                    Some(id) => {
                        let ws = require_ws_note(params)?;
                        // An unknown/foreign id maps through `domain_to_rpc`
                        // like the other five scoped reads, so all six carry
                        // the identical `invalid params: Unknown git root: X`
                        // message (§5.6).
                        api.git_root_path(ws, id).await.map_err(domain_to_rpc)?
                    }
                    // Neither supplied: the pre-existing missing-param error.
                    None => return Err(require_str_param(params, "repoPath").unwrap_err()),
                },
            };
            let branch_name = require_str_param(params, "branchName")?;
            match api.git_branch_status(repo_path, branch_name).await {
                Ok(status) => to_result_value(&status),
                // Same validation as `git.getBranches`: nonexistent / non-git
                // repo path surfaces verbatim as `-32602` without the
                // `invalid params:` prefix `domain_to_rpc` would add.
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "git.pull" => {
            let repo_path = require_str_param(params, "repoPath")?;
            let branch_name = require_str_param(params, "branchName")?;
            match api.git_pull(repo_path, branch_name).await {
                // Ordinary pull failures are a structured `{ ok: false, error }`
                // result (the FE shows its pull-conflict dialog), never a
                // JSON-RPC error.
                Ok(r) => to_result_value(&r),
                // Same validation as `git.getBranches`: nonexistent / non-git
                // repo path surfaces verbatim as `-32602` without the
                // `invalid params:` prefix `domain_to_rpc` would add.
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "git.clone" => {
            let url = require_str_param(params, "url")?;
            let parent_dir = require_str_param(params, "parentDir")?;
            let target_name = opt_str(params, "targetName");
            // Empty/whitespace-only `requestId` is treated as absent so it
            // cannot correlate `git:clone:*` streams (Copilot #78 review).
            let request_id = opt_nonempty_str(params, "requestId");
            let r = api
                .git_clone(url, parent_dir, target_name, request_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "git.agentCommit" => {
            let ws = require_ws_note(params)?;
            let message = require_str_param(params, "message")?;
            let files = opt_str_array(params, "files");
            let user_requested = parse_bool(params, "userRequested");
            // §5.6 extension (monorepo#2053 follow-up): optional `gitRootId`
            // targets the commit at a registered git root; an unknown/foreign
            // id is -32602, identical to the six root-scoped reads.
            let git_root_id = opt_git_root_id(params);
            // The FE/transport path has no agent context, so no attribution
            // trailers are written here (mirrors the reference, which composes
            // attribution at the agent-context MCP layer).
            let r = api
                .git_agent_commit(ws, message, None, None, files, user_requested, git_root_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(json!({
                "ok": true,
                "hash": r.hash,
                "files": r.files,
                "fileCount": r.file_count,
            }))
        }
        "git.checkMergeConflicts" => {
            let ws = require_ws_note(params)?;
            let target = opt_str(params, "targetBranch");
            let r = api
                .git_check_merge_conflicts(ws, target)
                .await
                .map_err(domain_to_rpc)?;
            to_result_value(&r)
        }
        "git.changes" => {
            let ws = require_ws_note(params)?;
            // §5.6 extension (monorepo#2053): optional `gitRootId` scopes the
            // scan to a registered git root; an unknown/foreign id is -32602.
            let git_root_id = opt_git_root_id(params);
            let r = api
                .git_changes(ws, git_root_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "git.diffs" => {
            let ws = require_ws_note(params)?;
            // §5.6 extension: `paths` narrows the diff to exactly those
            // workspace-relative files (literal matching). The legacy single
            // `path` is folded into the same set; when both are supplied they
            // are unioned. Absent/empty ⇒ full tree; malformed ⇒ -32602.
            let mut paths = strict_opt_str_array(params, "paths")?.unwrap_or_default();
            if let Some(path) = opt_str(params, "path") {
                if !paths.contains(&path) {
                    paths.push(path);
                }
            }
            let paths = if paths.is_empty() { None } else { Some(paths) };
            let staged = parse_bool(params, "staged");
            // §5.6 extension: when `commitHash` is set the result is the hunks
            // for `<commitHash>^..<commitHash>` and `staged` is ignored.
            let commit_hash = opt_str(params, "commitHash");
            // §5.6 extension (monorepo#2053): optional `gitRootId` scopes the
            // walk to a registered git root; an unknown/foreign id is -32602.
            let git_root_id = opt_git_root_id(params);
            let max_bytes = git_diff_max_bytes(params)?;
            // §5.6 "Response budget": resumes the file list a previous
            // page cut (its trailing `{ nextToken }` entry).
            let next_token = opt_str(params, "nextToken");
            let r = api
                .git_diffs_budgeted(
                    ws,
                    paths,
                    staged,
                    commit_hash,
                    git_root_id,
                    intent_core::GitDiffPage {
                        max_bytes,
                        next_token,
                    },
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "git.commitDetails" => {
            let ws = require_ws_note(params)?;
            let commit_hash = require_str_param(params, "commitHash")?;
            // §5.6 extension (monorepo#2477): optional `gitRootId` scopes the
            // read to a registered git root; an unknown/foreign id is -32602.
            let git_root_id = opt_git_root_id(params);
            let r = api
                .git_commit_details(ws, commit_hash, git_root_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "git.commits" => {
            let ws = require_ws_note(params)?;
            // §5.5 page params arrive nested under `page` ({ continuationToken,
            // limit }); fall back to top-level `limit`/`nextToken` for parity
            // with the other paginated reads.
            let (limit, page_token) = parse_page_params(params);
            // §5.6 extension (monorepo#2053): optional `gitRootId` scopes the
            // walk to a registered git root; an unknown/foreign id is -32602.
            let git_root_id = opt_git_root_id(params);
            let r = api
                .git_commits(ws, limit, page_token, git_root_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "git.showFile" => {
            let ws = require_ws_note(params)?;
            let file_path = require_str_param(params, "filePath")?;
            let git_ref = require_str_param(params, "ref")?;
            // §5.6 extension (monorepo#2053): optional `gitRootId` scopes the
            // read to a registered git root; an unknown/foreign id is -32602.
            let git_root_id = opt_git_root_id(params);
            let max_bytes = bounded_read::max_bytes_param(params)?;
            let r = api
                .git_show_file(ws, file_path, git_ref, git_root_id)
                .await
                .map_err(domain_to_rpc)?;
            match r.get("content").and_then(Value::as_str) {
                Some(text) => bounded_read::bound_text(
                    "git.showFile",
                    "git.showFileChunk",
                    text.to_string(),
                    max_bytes,
                    |content| json!({ "content": content }),
                ),
                None => Ok(r),
            }
        }
        "git.showFileChunk" => {
            // One offset window of the blob `git.showFile` reads (same
            // path/ref/root rules), as base64; sent over a transfer
            // connection when `git.showFile` reports `truncated`.
            let ws = require_ws_note(params)?;
            let file_path = require_str_param(params, "filePath")?;
            let git_ref = require_str_param(params, "ref")?;
            let git_root_id = opt_git_root_id(params);
            let offset = require_u64(params, "offset")?;
            let length = require_u64(params, "length")?;
            api.git_show_file_chunk(ws, file_path, git_ref, git_root_id, offset, length)
                .await
                .map_err(domain_to_rpc)
        }
        "git.numstat" => {
            // §5.6 extension: per-file additions/deletions for a workspace's
            // tracked changes (or a branch-base two-dot range when `baseRef`
            // / `baseCommitSha` is set). `staged` is honoured only when no
            // base is supplied; `targetRef` defaults to `HEAD`.
            let ws = require_ws_note(params)?;
            let staged = opt_bool(params, "staged");
            let base_ref = opt_nonempty_str(params, "baseRef");
            let base_sha = opt_nonempty_str(params, "baseCommitSha");
            let target_ref = opt_nonempty_str(params, "targetRef");
            let paths = opt_str_array(params, "paths");
            let r = api
                .git_numstat(ws, staged, base_ref, base_sha, target_ref, paths)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "git.branchDiff" => {
            // §5.6 extension: committed diff of `targetRef` vs the branch
            // boundary (merge-base of `targetRef` and `baseRef`, else
            // `baseCommitSha` when it is an ancestor of `targetRef`). At
            // least one of `baseRef` / `baseCommitSha` is required (-32602);
            // `targetRef` defaults to `HEAD`.
            let ws = require_ws_note(params)?;
            let base_ref = opt_nonempty_str(params, "baseRef");
            let base_sha = opt_nonempty_str(params, "baseCommitSha");
            if base_ref.is_none() && base_sha.is_none() {
                return Err(invalid_params(
                    "git.branchDiff requires baseRef or baseCommitSha".to_string(),
                ));
            }
            let target_ref = opt_nonempty_str(params, "targetRef");
            let paths = opt_str_array(params, "paths");
            let max_bytes = git_diff_max_bytes(params)?;
            let next_token = opt_str(params, "nextToken");
            let r = api
                .git_branch_diff_budgeted(
                    ws,
                    base_ref,
                    base_sha,
                    target_ref,
                    paths,
                    intent_core::GitDiffPage {
                        max_bytes,
                        next_token,
                    },
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "git.getRemoteUrl" => {
            // §5.6 extension: path-based read like `git.getBranches` — a
            // nonexistent / non-git repo path surfaces verbatim as -32602
            // without the `invalid params:` prefix `domain_to_rpc` would add.
            let repo_path = require_str_param(params, "repoPath")?;
            let remote_name = opt_nonempty_str(params, "remoteName");
            match api.git_get_remote_url(repo_path, remote_name).await {
                Ok(r) => Ok(r),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn git_root_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "gitRoot.list" => {
            // Every registered git root for a workspace (agent-registered and
            // auto-detected) as `{ gitRoots: [...] }`, each row carrying a
            // live-read `branch` (monorepo#2053). Missing workspace → -32602.
            let ws = require_ws_note(params)?;
            let r = api.git_root_list(ws).await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn repo_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "repo.list" => {
            // No params; returns `{ repos: KnownRepo[] }` with camelCase keys.
            let r = api.repo_list().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "repo.remove" => {
            // Delete one known-repo registry entry by path; returns
            // `{ removed: bool }` (false when the path was not registered).
            let path = require_str_param(params, "path")?;
            let r = api.repo_remove(path).await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "repo.warmCache" => {
            // Opportunistic background refresh of the repo cache for one
            // GitHub repo; returns `{ started: true, owner, repo }`
            // immediately. A warm already in flight is rejected with the
            // `warm-in-flight` busy error (PROTOCOL §5.6).
            let github_url = require_str_param(params, "githubUrl")?;
            let r = api
                .repo_warm_cache(github_url)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn pr_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "pr.refresh" => {
            let ws = require_ws_note(params)?;
            let automatic = opt_bool_strict(params, "automatic")?.unwrap_or(false);
            let r = if automatic {
                api.pr_refresh_automatic(ws).await
            } else {
                api.pr_refresh(ws).await
            }
            .map_err(workspace_err)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn github_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // `github.*` explicit-addressing surface (PROTOCOL §5.27): every data
        // method takes `(owner, repo[, number])` rather than resolving from the
        // workspace. Optional `workspaceId` is routing metadata and must not
        // change these selectors or leaf credential resolution. `limit` falls back
        // to the FE's `perPage` spelling.
        "github.pulls.create" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let title = require_str_param(params, "title")?;
            let body = require_str_param(params, "body")?;
            let head = require_str_param(params, "head")?;
            let base = require_str_param(params, "base")?;
            let draft = parse_bool(params, "draft");
            let r = api
                .github_pulls_create(owner, repo, title, body, head, base, draft)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        // github.* browse / auth / identity (PROTOCOL §5.27). Repo-addressed
        // GitHub ops backed by the SourceControl engine; the PAT comes from the
        // environment and is never logged or returned. Pagination follows §5.5
        // (`limit` / `nextToken`): reads return a real opaque base64 `nextToken`
        // cursor, which is `null` only on the last page.
        "github.repos.list" => {
            let limit = opt_int(params, "limit").or_else(|| opt_int(params, "perPage"));
            let next_token = opt_str(params, "nextToken");
            let r = api
                .github_repos_list(limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.repos.search" => {
            let query = require_str_param(params, "query")?;
            let limit = opt_int(params, "limit");
            let next_token = opt_str(params, "nextToken");
            let r = api
                .github_repos_search(query, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.repos.get" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let r = api
                .github_repos_get(owner, repo)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        // §5.27 "Creating repositories" (`repoCreate: 1`).
        "github.repos.owners" => api.github_repos_owners().await.map_err(domain_to_rpc),
        "github.repos.create" => {
            let owner = require_str_param(params, "owner")?;
            let name = require_str_param(params, "name")?;
            validate_repo_slug_part("owner", &owner, true)?;
            validate_repo_slug_part("name", &name, false)?;
            let private = opt_bool_strict(params, "private")?.unwrap_or(true);
            let description = match params.get("description") {
                None | Some(Value::Null) => None,
                Some(Value::String(d)) => Some(d.clone()),
                Some(_) => return Err(invalid_params("description must be a string")),
            };
            api.github_repos_create(intent_core::GithubRepoCreate {
                owner,
                name,
                private,
                description,
            })
            .await
            .map_err(domain_to_rpc)
        }
        "github.repoConfig.get" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let git_ref = opt_str(params, "ref");
            let r = api
                .github_repo_config_get(owner, repo, git_ref)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.relatedRepos.list" => {
            let (owner, repo) = require_repo_slug(params)?;
            let git_ref = opt_str(params, "ref");
            let r = api
                .github_related_repos_list(owner, repo, git_ref)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.pulls.checks" => {
            let (owner, repo) = require_repo_slug(params)?;
            let number = require_u64(params, "number")?;
            api.github_pulls_checks(owner, repo, number)
                .await
                .map_err(domain_to_rpc)
        }
        "github.pulls.reviews" => {
            let (owner, repo) = require_repo_slug(params)?;
            let number = require_u64(params, "number")?;
            let limit = opt_int(params, "limit").or_else(|| opt_int(params, "perPage"));
            let next_token = opt_str(params, "nextToken");
            api.github_pulls_reviews(owner, repo, number, limit, next_token)
                .await
                .map_err(domain_to_rpc)
        }
        "github.pulls.files" => {
            let (owner, repo) = require_repo_slug(params)?;
            let number = require_u64(params, "number")?;
            let limit = opt_int(params, "limit").or_else(|| opt_int(params, "perPage"));
            let next_token = opt_str(params, "nextToken");
            api.github_pulls_files(
                owner,
                repo,
                number,
                limit,
                next_token,
                opt_str(params, "expectedHeadSha"),
            )
            .await
            .map_err(domain_to_rpc)
        }
        "github.pulls.get" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let number = require_u64(params, "number")?;
            let r = api
                .github_pulls_get(owner, repo, number)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.issues.get" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let number = require_u64(params, "number")?;
            let r = api
                .github_issues_get(owner, repo, number)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.branches.list" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let prefix = opt_str(params, "prefix");
            let limit = opt_int(params, "limit").or_else(|| opt_int(params, "perPage"));
            let next_token = opt_str(params, "nextToken");
            let r = api
                .github_branches_list(owner, repo, prefix, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.branches.listCached" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let r = api
                .github_branches_list_cached(owner, repo)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.pulls.list" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let state = opt_str(params, "state");
            let head = opt_str(params, "head");
            let base = opt_str(params, "base");
            let limit = opt_int(params, "limit").or_else(|| opt_int(params, "perPage"));
            let next_token = opt_str(params, "nextToken");
            let r = api
                .github_pulls_list(owner, repo, state, head, base, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.pulls.search" => {
            let filter = opt_str(params, "filter");
            let state = opt_str(params, "state");
            let query = opt_str(params, "query");
            let limit = opt_int(params, "limit").or_else(|| opt_int(params, "perPage"));
            let next_token = opt_str(params, "nextToken");
            if params.contains_key("org") {
                let org = require_str_param(params, "org")?;
                validate_repo_slug_part("org", &org, true)?;
                if ["owner", "repo", "repos"]
                    .iter()
                    .any(|key| params.contains_key(*key))
                {
                    return Err(invalid_params(
                        "org cannot be combined with owner, repo, or repos".to_string(),
                    ));
                }
                return api
                    .github_org_pulls_search(org, filter, state, query, limit, next_token)
                    .await
                    .map_err(domain_to_rpc);
            }
            let (owner, repo) = require_repo_slug(params)?;
            let repos = opt_repo_refs(params, "repos")?;
            let r = api
                .github_pulls_search(owner, repo, filter, state, query, repos, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.pulls.merge" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let number = require_u64(params, "number")?;
            let merge_method = opt_str(params, "mergeMethod");
            let commit_title = opt_str(params, "commitTitle");
            let commit_message = opt_str(params, "commitMessage");
            let r = api
                .github_pulls_merge(
                    owner,
                    repo,
                    number,
                    merge_method,
                    commit_title,
                    commit_message,
                )
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.pulls.updateBranch" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let number = require_u64(params, "number")?;
            let expected_head_sha = opt_str(params, "expectedHeadSha");
            let r = api
                .github_pulls_update_branch(owner, repo, number, expected_head_sha)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.issues.list" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let state = opt_str(params, "state");
            let labels = opt_str(params, "labels");
            let limit = opt_int(params, "limit").or_else(|| opt_int(params, "perPage"));
            let next_token = opt_str(params, "nextToken");
            let r = api
                .github_issues_list(owner, repo, state, labels, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.issues.search" => {
            let (owner, repo) = require_repo_slug(params)?;
            let filter = opt_str(params, "filter");
            let state = opt_str(params, "state");
            let query = opt_str(params, "query");
            let repos = opt_repo_refs(params, "repos")?;
            let limit = opt_int(params, "limit").or_else(|| opt_int(params, "perPage"));
            let next_token = opt_str(params, "nextToken");
            let r = api
                .github_issues_search(owner, repo, filter, state, query, repos, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.listReviewComments" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let number = require_u64(params, "number")?;
            let limit = opt_int(params, "limit").or_else(|| opt_int(params, "perPage"));
            let next_token = opt_str(params, "nextToken");
            let r = api
                .github_list_review_comments(owner, repo, number, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.replyReviewComment" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let number = require_u64(params, "number")?;
            let comment_id = require_u64(params, "commentId")?;
            let body = require_str_param(params, "body")?;
            let r = api
                .github_reply_review_comment(owner, repo, number, comment_id, body)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.getReviewThreads" => {
            let owner = require_str_param(params, "owner")?;
            let repo = require_str_param(params, "repo")?;
            let number = require_u64(params, "number")?;
            let limit = opt_int(params, "limit").or_else(|| opt_int(params, "perPage"));
            let next_token = opt_str(params, "nextToken");
            let r = api
                .github_get_review_threads(owner, repo, number, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.resolveThread" => {
            let thread_id = require_str_param(params, "threadId")?;
            let r = api
                .github_resolve_thread(thread_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.unresolveThread" => {
            let thread_id = require_str_param(params, "threadId")?;
            let r = api
                .github_unresolve_thread(thread_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.authStatus" => {
            let r = api.github_auth_status().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.connect" => {
            let r = api.github_connect().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.cancelAuth" => {
            // Strict: only an OMITTED `flowId` is the unscoped cancel. Any
            // present non-string — an explicit `null` included, unlike
            // `opt_str_strict` — is rejected so it can never silently widen
            // the cancel to "whichever flow is pending".
            let flow_id = match params.get("flowId") {
                None => None,
                Some(Value::String(s)) => Some(s.clone()),
                Some(_) => return Err(invalid_params("flowId must be a string")),
            };
            let r = api
                .github_cancel_auth(flow_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.revoke" => {
            let r = api.github_revoke().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.getUser" => {
            let r = api.github_get_user().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.users.search" => {
            let query = require_str_param(params, "query")?;
            let limit = opt_int(params, "limit");
            let r = api
                .github_users_search(query, limit)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        // `github.identityProof.*` (gist identity-proof join flow, guest
        // half): the local daemon publishes a host-issued nonce in a secret
        // gist made with the stored token; owner-client only, the token
        // never crosses the wire.
        "github.identityProof.create" => {
            let nonce = require_str_param(params, "nonce")?;
            let host_label = require_str_param(params, "hostLabel")?;
            let r = api
                .github_identity_proof_create(nonce, host_label)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "github.identityProof.delete" => {
            let gist_id = require_str_param(params, "gistId")?;
            let r = api
                .github_identity_proof_delete(gist_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn identity_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // Provider-generic auth (§5.27 "Provider-generic auth —
        // `sourceControl.*`", v10.5): `provider` is required on every method
        // (`github` | `gitlab`), `host` is optional and gitlab-only; both are
        // validated by the service so the `-32602` messages stay in one place.
        // The optional fields are parsed strictly: absent / `null` ⇒ omitted,
        // but a present non-string is `-32602` before the service runs — a
        // lax `host` would otherwise route `{"host": 123}` as host-omitted
        // and, on `revoke`, act on the bound credential instead of failing.
        "identity.authStatus" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            api.identity_auth_status(provider, host)
                .await
                .map_err(domain_to_rpc)
        }
        "identity.connect" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let method = opt_str_strict(params, "method")?;
            let token = opt_str_strict(params, "token")?;
            api.identity_connect(provider, host, method, token)
                .await
                .map_err(domain_to_rpc)
        }
        "identity.cancelAuth" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let flow_id = require_str_param(params, "flowId")?;
            api.identity_cancel_auth(provider, host, flow_id)
                .await
                .map_err(domain_to_rpc)
        }
        "identity.revoke" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            api.identity_revoke(provider, host)
                .await
                .map_err(domain_to_rpc)
        }
        "identity.getUser" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            api.identity_get_user(provider, host)
                .await
                .map_err(domain_to_rpc)
        }
        "identity.select" => {
            let provider = require_str_param(params, "provider")?;
            let host = opt_str_strict(params, "host")?;
            let external_user_id = require_str_param(params, "externalUserId")?;
            api.identity_select(provider, host, external_user_id)
                .await
                .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn principal_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    _params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // `principal.me` (multiplayer w1): the principal this connection was
        // bound to at admission; no params. Fails when no caller is bound.
        "principal.me" => {
            let r = api.principal_me().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        // Credentialed sharing directory for owner/member callers; no params.
        // The service reads current durable authority; guests are refused.
        "principal.list" => {
            let r = api.principal_list().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        // `principal.revokeSelf` (multiplayer w4): the bound collaborator
        // revokes its own credentials and leaves its workspaces; the
        // transport then closes its connections. The administrator is
        // `-32602`.
        "principal.revokeSelf" => {
            let r = api.principal_revoke_self().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn app_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    // Intent apps (PROTOCOL §5.60, Labs): the router `app.*` methods. The
    // service layer checks the caller of each (administrator, user-only, or
    // app principal); the transport has already applied the guest, member
    // and app allowlists at the inbound chokepoint. `app.session.attach` is
    // a fast path in `conn.rs`, never routed here.
    #[expect(
        clippy::match_like_matches_macro,
        reason = "one `\"method\" =>` arm per line, as the catalog golden extractor reads them"
    )]
    let known = match method {
        "app.approve" => true,
        "app.audit.list" => true,
        "app.complete" => true,
        "app.exec.run" => true,
        "app.fs.delete" => true,
        "app.fs.list" => true,
        "app.fs.mkdir" => true,
        "app.fs.read" => true,
        "app.fs.stat" => true,
        "app.fs.write" => true,
        "app.get" => true,
        "app.install" => true,
        "app.list" => true,
        "app.models.list" => true,
        "app.network.fetch" => true,
        "app.notify" => true,
        "app.pendingPermissions" => true,
        "app.readBundle" => true,
        "app.respondPermission" => true,
        "app.revoke" => true,
        "app.secrets.dismiss" => true,
        "app.secrets.forget" => true,
        "app.secrets.list" => true,
        "app.secrets.provide" => true,
        "app.secrets.request" => true,
        "app.session.close" => true,
        "app.session.grantPath" => true,
        "app.session.open" => true,
        "app.storage.delete" => true,
        "app.storage.get" => true,
        "app.storage.list" => true,
        "app.storage.set" => true,
        "app.uninstall" => true,
        "app.workspaces.get" => true,
        "app.workspaces.list" => true,
        _ => false,
    };
    if !known {
        return Err(rpc(METHOD_NOT_FOUND, "Method not found"));
    }
    api.app_call(method.to_owned(), params.clone())
        .await
        .map_err(domain_to_rpc)
}

async fn push_methods(api: &dyn WorkspaceApi, method: &str) -> Result<Value, RpcErr> {
    // Push relay linking (§5.58): self-directed, no params. Owner and host
    // members only (services refuse guests and agents).
    match method {
        "push.createLink" => match api.push_create_link().await {
            Ok(v) => Ok(v),
            Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
            Err(e) => Err(domain_to_rpc(e)),
        },
        "push.revokeLink" => api.push_revoke_link().await.map_err(domain_to_rpc),
        "push.status" => api.push_status().await.map_err(domain_to_rpc),
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn presence_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // `presence.snapshot` (multiplayer w5): the current `presence:changed`
        // roster of a member workspace, on demand. Member+; a non-member is
        // `-32602 not-found` like any other membership-narrowed read.
        "presence.snapshot" => {
            let id = require_workspace_id(params)?;
            let r = api.presence_snapshot(id).await.map_err(workspace_err)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn linear_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // `linear.*` (§5.28) uses leaf-configured credentials. Optional
        // `workspaceId` is routing metadata only; it never selects credentials.
        // Typed Linear failures carry structured `error.data.code` values
        // (`not-configured`, `rate-limited`, `unauthorized` on `-32603`;
        // `not-found` on `-32602`); an invalid `filter` is `-32602` with
        // `data.code: "invalid-params"`.
        "linear.authStatus" => {
            let r = api.linear_auth_status().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "linear.listIssues" => {
            let filter = opt_str(params, "filter");
            let limit = opt_int(params, "limit");
            let next_token = opt_str(params, "nextToken");
            match api.linear_list_issues(filter, limit, next_token).await {
                Ok(page) => Ok(page),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "linear.searchIssues" => {
            let query = require_str_param(params, "query")?;
            let limit = opt_int(params, "limit");
            let next_token = opt_str(params, "nextToken");
            let r = api
                .linear_search_issues(query, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "linear.getIssue" => {
            let id = opt_str(params, "id")
                .or_else(|| opt_str(params, "identifier"))
                .ok_or_else(|| invalid_params("Missing required parameter: id"))?;
            let r = api.linear_get_issue(id).await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "linear.viewer" => {
            let r = api.linear_viewer().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "linear.listTeams" => {
            let limit = opt_int(params, "limit");
            let r = api.linear_list_teams(limit).await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "linear.listWorkflowStates" => {
            let limit = opt_int(params, "limit");
            let r = api
                .linear_list_workflow_states(limit)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "linear.listProjects" => {
            let limit = opt_int(params, "limit");
            let r = api
                .linear_list_projects(limit)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "linear.listLabels" => {
            let limit = opt_int(params, "limit");
            let r = api.linear_list_labels(limit).await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        // `linear.*` P2 writes (§5.28). Required wire fields are validated here
        // before the request is forwarded; the engine maps any other failure
        // (incl. not-configured) to `-32603` via the services layer.
        "linear.createIssue" => {
            // `title` AND `teamId` are required. Reject missing/empty values
            // up front so we never call the engine with a bogus payload.
            let _title = require_non_empty_str(params, "title")?;
            let _team_id = require_non_empty_str(params, "teamId")?;
            let mut request = params.clone();
            // Routing context belongs to the leaf transport, not the provider body.
            request.remove("workspaceId");
            let request = Value::Object(request);
            match api.linear_create_issue(request).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "linear.updateIssue" => {
            // `issueId` is required; every other field is optional and only
            // forwarded when present.
            let _issue_id = require_non_empty_str(params, "issueId")?;
            let mut request = params.clone();
            // Routing context belongs to the leaf transport, not the provider body.
            request.remove("workspaceId");
            let request = Value::Object(request);
            match api.linear_update_issue(request).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn sentry_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // `sentry.*` (§5.29) accepts optional routing-only `workspaceId`;
        // explicit issue/project selectors and leaf credentials are unchanged. A
        // credential pair that is absent or fails the org probe ("not
        // configured") and any other Sentry failure surface as `-32603`; an
        // invalid `status` is `-32602` with the descriptive message verbatim.
        "sentry.authStatus" => {
            let r = api.sentry_auth_status().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sentry.listIssues" => {
            let project = opt_str(params, "project");
            let status = opt_str(params, "status");
            let query = opt_str(params, "query");
            let limit = opt_int(params, "limit");
            let next_token = opt_str(params, "nextToken");
            match api
                .sentry_list_issues(project, status, query, limit, next_token)
                .await
            {
                Ok(page) => Ok(page),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "sentry.searchIssues" => {
            let query = require_str_param(params, "query")?;
            let project = opt_str(params, "project");
            let limit = opt_int(params, "limit");
            let next_token = opt_str(params, "nextToken");
            let r = api
                .sentry_search_issues(query, project, limit, next_token)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sentry.listProjects" => {
            let limit = opt_int(params, "limit");
            let r = api
                .sentry_list_projects(limit)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sentry.getIssue" => {
            // Either `id` or `shortId` is required; both missing → `-32602`.
            let id = opt_str(params, "id")
                .or_else(|| opt_str(params, "shortId"))
                .ok_or_else(|| invalid_params("Missing required parameter: id"))?;
            let r = api.sentry_get_issue(id).await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sentry.resolveIssue" => {
            let id = require_non_empty_str(params, "id")?;
            let r = api.sentry_resolve_issue(id).await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sentry.ignoreIssue" => {
            let id = require_non_empty_str(params, "id")?;
            let r = api.sentry_ignore_issue(id).await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "sentry.assignIssue" => {
            // `id` is required; `assignedTo` is optional — an absent value
            // unassigns the issue.
            let id = require_non_empty_str(params, "id")?;
            let assigned_to = opt_str(params, "assignedTo");
            let r = api
                .sentry_assign_issue(id, assigned_to)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn file_tracking_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "file-tracking.getChanges" => {
            let ws = require_ws_note(params)?;
            let filter = opt_value(params, "filter");
            let r = api
                .file_tracking_get_changes(ws, filter)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "file-tracking.loadCommits" => {
            let ws = require_ws_note(params)?;
            let limit = opt_int(params, "limit");
            let page_token = opt_str(params, "nextToken");
            let include_older = params.get("includeOlder").and_then(Value::as_bool);
            let r = api
                .file_tracking_load_commits(ws, limit, page_token, include_older)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "file-tracking.getAgentLocks" => {
            let ws = require_ws_note(params)?;
            let r = api
                .file_tracking_get_agent_locks(ws)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "file-tracking.stage" => {
            let ws = require_ws_note(params)?;
            require_present(params, "paths")?;
            let paths = params.get("paths").cloned().unwrap_or(Value::Null);
            let r = api
                .file_tracking_stage(ws, paths)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "file-tracking.unstage" => {
            let ws = require_ws_note(params)?;
            require_present(params, "paths")?;
            let paths = params.get("paths").cloned().unwrap_or(Value::Null);
            let r = api
                .file_tracking_unstage(ws, paths)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn metrics_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "metrics.getAgentStats" => {
            let agent_id = require_str_param(params, "agentId")?;
            let r = api
                .metrics_get_agent_stats(agent_id)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn settings_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "settings.list" => {
            // Daemon-wide storage; optional routing context does not scope settings.
            // Sensitive values are redacted.
            let r = api.settings_list().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "settings.get" => {
            let path = require_str_param(params, "path")?;
            match api.settings_get(path).await {
                Ok(v) => Ok(v),
                // Unknown path → -32602 with the raw message (no prefix).
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "settings.update" => {
            require_present(params, "changes")?;
            let changes = params.get("changes").cloned().unwrap_or(Value::Null);
            match api.settings_update(changes).await {
                Ok(v) => Ok(v),
                // Unknown path / read-only / failed validation → -32602.
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "settings.reset" => {
            let path = require_str_param(params, "path")?;
            match api.settings_reset(path).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn system_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    _params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "system.capabilities" => {
            // Machine-level capabilities; optional workspaceId is routing-only (§5.7).
            // Router method (unlike the system.* control fast-path): the
            // capability map is built by the service layer.
            let r = api.system_capabilities().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn debug_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "debug.sampleStacks" => {
            // Point-in-time sample of the daemon's own thread stacks
            // (PROTOCOL §5.43, monorepo#1755); no workspaceId — the daemon
            // process is global. Both params are optional; out-of-range
            // values are clamped in the service layer, but a present
            // non-numeric value is a caller error.
            for name in ["durationMs", "frequencyHz"] {
                if params
                    .get(name)
                    .is_some_and(|v| !v.is_number() && !v.is_null())
                {
                    return Err(invalid_params(format!(
                        "invalid params: {name} must be a number"
                    )));
                }
            }
            let duration_ms = opt_int(params, "durationMs");
            let frequency_hz = opt_int(params, "frequencyHz");
            let r = api
                .debug_sample_stacks(duration_ms, frequency_hz)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn providers_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "providers.catalog" => {
            // The static provider registry (monorepo#928); no params, no
            // workspaceId — the registry is compiled-in daemon data.
            let r = api.providers_catalog().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "providers.authFlow.start" => api
            .provider_auth_flow_start(Value::Object(params.clone()))
            .await
            .map_err(domain_to_rpc),
        "providers.authFlow.status" => {
            let flow_id = opt_str(params, "flowId");
            api.provider_auth_flow_status(flow_id)
                .await
                .map_err(domain_to_rpc)
        }
        "providers.authFlow.submitCode" => {
            let flow_id = require_str_param(params, "flowId")?;
            let code = require_str_param(params, "code")?;
            api.provider_auth_flow_submit_code(flow_id, code)
                .await
                .map_err(domain_to_rpc)
        }
        "providers.authFlow.deliverCallback" => {
            let flow_id = require_str_param(params, "flowId")?;
            let query = require_str_param(params, "query")?;
            api.provider_auth_flow_deliver_callback(flow_id, query)
                .await
                .map_err(domain_to_rpc)
        }
        "providers.authFlow.cancel" => {
            let flow_id = opt_str(params, "flowId");
            api.provider_auth_flow_cancel(flow_id)
                .await
                .map_err(domain_to_rpc)
        }
        "providers.profiles.list" => {
            // Administrator-only, daemon-global (§5.54).
            let base = opt_str(params, "baseProviderId");
            api.provider_profiles_list(base)
                .await
                .map_err(domain_to_rpc)
        }
        "providers.profiles.create" => api
            .provider_profiles_create(Value::Object(params.clone()))
            .await
            .map_err(domain_to_rpc),
        "providers.profiles.update" => {
            let profile_id = require_str_param(params, "profileId")?;
            api.provider_profiles_update(profile_id, Value::Object(params.clone()))
                .await
                .map_err(domain_to_rpc)
        }
        "providers.profiles.delete" => {
            let profile_id = require_str_param(params, "profileId")?;
            api.provider_profiles_delete(profile_id)
                .await
                .map_err(domain_to_rpc)
        }
        "providers.profiles.reorder" => api
            .provider_profiles_reorder(Value::Object(params.clone()))
            .await
            .map_err(domain_to_rpc),
        "providers.profiles.updateDefault" => api
            .provider_profiles_update_default(Value::Object(params.clone()))
            .await
            .map_err(domain_to_rpc),
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn unsloth_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "unsloth.status" => {
            // Observe the daemon-managed singleton Unsloth server
            // (monorepo#878); no workspaceId — the server is daemon-global.
            let r = api.unsloth_status().await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "unsloth.stop" => {
            // Gracefully terminate one model's server (`repoId`) or all of
            // them; a no-op (`{ stopped: false }`) when none matches. A
            // malformed repoId is rejected so it never widens to stop-all.
            let repo_id = match params.get("repoId") {
                None | Some(Value::Null) => None,
                Some(Value::String(repo_id)) => Some(repo_id.clone()),
                Some(_) => return Err(invalid_params("repoId must be a string")),
            };
            let r = api.unsloth_stop(repo_id).await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn storage_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "storage.status" => {
            let range_hours = match params.get("rangeHours") {
                None | Some(Value::Null) => None,
                Some(v) => {
                    let n = v
                        .as_u64()
                        .and_then(|n| u32::try_from(n).ok())
                        .ok_or_else(|| invalid_params("rangeHours must be a positive integer"))?;
                    Some(n)
                }
            };
            let category = match params.get("category") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => {
                    let trimmed = s.trim();
                    if trimmed.is_empty() || trimmed == "all" {
                        None
                    } else {
                        Some(trimmed.to_string())
                    }
                }
                Some(_) => return Err(invalid_params("category must be a string")),
            };
            let limit = match params.get("limit") {
                None | Some(Value::Null) => None,
                Some(v) => {
                    let n = v
                        .as_u64()
                        .and_then(|n| u32::try_from(n).ok())
                        .ok_or_else(|| invalid_params("limit must be a positive integer"))?;
                    Some(n)
                }
            };
            api.storage_status(range_hours, category, limit)
                .await
                .map_err(domain_to_rpc)
        }
        "storage.scan" => {
            let force = match params.get("force") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => return Err(invalid_params("force must be a boolean")),
            };
            api.storage_scan(force).await.map_err(domain_to_rpc)
        }
        "storage.delete" => {
            let arr = params
                .get("itemIds")
                .and_then(Value::as_array)
                .ok_or_else(|| invalid_params("Missing required parameter: itemIds"))?;
            let mut item_ids = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item
                    .as_str()
                    .ok_or_else(|| invalid_params("itemIds entries must be strings"))?;
                item_ids.push(s.to_string());
            }
            api.storage_delete(item_ids).await.map_err(domain_to_rpc)
        }
        "storage.runCleanup" => {
            let dry_run = match params.get("dryRun") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => return Err(invalid_params("dryRun must be a boolean")),
            };
            let include_archived = match params.get("includeArchivedWorkspaces") {
                None | Some(Value::Null) => None,
                Some(Value::Bool(b)) => Some(*b),
                Some(_) => {
                    return Err(invalid_params(
                        "includeArchivedWorkspaces must be a boolean",
                    ));
                }
            };
            api.storage_run_cleanup(dry_run, include_archived)
                .await
                .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn voice_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "voice.transcribe" => {
            // Daemon-owned and global: no required `workspaceId`. `audio`
            // (base64) is required; the service layer validates shape/size,
            // selects the provider (per-call override else the
            // `voice.provider` setting), and handles the optional
            // `workspaceId?` vocabulary injection (§5.41, v4.6 — an unknown
            // or stale id is tolerated, only a non-string value errors).
            // Missing/oversized/invalid audio → -32602.
            require_str_param(params, "audio")?;
            let request = Value::Object(params.clone());
            match api.voice_transcribe(request).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "voice.getWorkspaceVocabulary" => {
            // The auto-derived workspace vocabulary — derived terms only —
            // for client-side (OS-engine) transcription and Settings
            // previews (§5.41, v4.6). Unlike the tolerant `workspaceId?` on
            // `voice.transcribe`, the param here is required and validated.
            let ws = require_workspace_id(params)?;
            match api.voice_get_workspace_vocabulary(ws).await {
                Ok(v) => Ok(v),
                Err(Error::NotFound(_)) => Err(not_found("Workspace not found")),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        // Local Whisper models (§5.41): the catalog with download state, a
        // background SHA-256-verified download, and delete (which also
        // cancels a running download). Owner-only; an unknown `model` and
        // a missing `model` are -32602; orchestrators refuse with -32003.
        "voice.whisperModels.list" => match api.voice_whisper_models_list().await {
            Ok(v) => Ok(v),
            Err(e) => Err(domain_to_rpc(e)),
        },
        "voice.whisperModels.download" | "voice.whisperModels.delete" => {
            let model = require_str_param(params, "model")?;
            let result = if method == "voice.whisperModels.download" {
                api.voice_whisper_models_download(model).await
            } else {
                api.voice_whisper_models_delete(model).await
            };
            match result {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn input_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "input.autocomplete" => {
            // Daemon-global: no `workspaceId`. `text` (1..=2000 chars) and
            // `context` (0..=4000 chars) are validated in the service layer
            // (bad types/lengths → -32602). Every upstream or configuration
            // failure answers `{ completion: "" }`, never an error.
            match api.input_autocomplete(Value::Object(params.clone())).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn accept_changes_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "accept-changes.getStatus" => {
            let ws = require_ws_note(params)?;
            let r = api
                .accept_changes_get_status(ws)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "accept-changes.prepare" => {
            if params.contains_key("review") {
                let input: intent_core::repository_request::NativeReviewPrepareQuery =
                    serde_json::from_value(Value::Object(params.clone()))
                        .map_err(|_| invalid_params("Invalid native review parameters"))?;
                return api
                    .native_review_prepare(input)
                    .await
                    .map_err(domain_to_rpc);
            }
            let ws = require_ws_note(params)?;
            let action = require_str_param(params, "action")?;
            let files = opt_str_array(params, "files");
            let r = api
                .accept_changes_prepare(ws, action, files)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "accept-changes.execute" => {
            if params.contains_key("review") {
                let input: intent_core::repository_request::NativeReviewExecuteQuery =
                    serde_json::from_value(Value::Object(params.clone()))
                        .map_err(|_| invalid_params("Invalid native review parameters"))?;
                return api
                    .native_review_execute(input)
                    .await
                    .map_err(domain_to_rpc);
            }
            let ws = require_ws_note(params)?;
            require_str_param(params, "action")?;
            let r = api
                .accept_changes_execute(ws, Value::Object(params.clone()))
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "accept-changes.reconcile" => {
            let input: intent_core::repository_request::NativeReviewBoundQuery =
                serde_json::from_value(Value::Object(params.clone()))
                    .map_err(|_| invalid_params("Invalid native review parameters"))?;
            api.native_review_reconcile(input)
                .await
                .map_err(domain_to_rpc)
        }
        "accept-changes.release" => {
            let input: intent_core::repository_request::NativeReviewBoundQuery =
                serde_json::from_value(Value::Object(params.clone()))
                    .map_err(|_| invalid_params("Invalid native review parameters"))?;
            api.native_review_release(input)
                .await
                .map_err(domain_to_rpc)
        }
        "accept-changes.mergePR" => {
            let ws = require_ws_note(params)?;
            let pr_number = params
                .get("prNumber")
                .and_then(Value::as_u64)
                .ok_or_else(|| invalid_params("Missing required parameter: prNumber"))?;
            let merge_method = opt_str(params, "mergeMethod");
            let commit_title = opt_str(params, "commitTitle");
            let commit_message = opt_str(params, "commitMessage");
            let r = api
                .accept_changes_merge_pr(ws, pr_number, merge_method, commit_title, commit_message)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        "accept-changes.addRemote" => {
            let ws = require_ws_note(params)?;
            let remote_url = require_str_param(params, "remoteUrl")?;
            let r = api
                .accept_changes_add_remote(ws, remote_url)
                .await
                .map_err(domain_to_rpc)?;
            Ok(r)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn search_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "search.inFiles" => {
            let ws = require_ws_note(params)?;
            let query = require_str_param(params, "query")?;
            let opts = opt_value(params, "opts");
            let request_id = opt_str(params, "requestId");
            match api.search_in_files(ws, query, opts, request_id).await {
                Ok(v) => Ok(v),
                // Malformed regex / glob → -32602 with the raw message
                // ("Invalid regex"), not the `invalid params:` prefix.
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "search.fileNames" => {
            let ws = require_ws_note(params)?;
            let pattern = require_str_param(params, "pattern")?;
            let limit = opt_int(params, "limit");
            let request_id = opt_str(params, "requestId");
            match api.search_file_names(ws, pattern, limit, request_id).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "search.cancel" => {
            let request_id = require_str_param(params, "requestId")?;
            let r = api.search_cancel(request_id).await.map_err(domain_to_rpc)?;
            Ok(r)
        }
        "search.messages" => {
            // `workspaceId` is optional (absent → global search across all
            // workspaces); `preferWorkspaceId` is a soft ranking boost, and
            // archived-workspace matches get a soft penalty on the same
            // bm25-unit scale, yielding the default tier order preferred →
            // other active → archived.
            let ws = opt_workspace_id(params);
            let query = require_str_param(params, "query")?;
            let agent_id = opt_str(params, "agentId");
            let role = opt_str(params, "role");
            let limit = opt_int(params, "limit");
            let prefer_ws = params
                .get("preferWorkspaceId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(WorkspaceId::from);
            let request_id = opt_str(params, "requestId");
            api.search_messages(ws, query, agent_id, role, limit, prefer_ws, request_id)
                .await
                .map_err(domain_to_rpc)
        }
        "search.events" => {
            let query = require_str_param(params, "query")?;
            let workspace_id = opt_workspace_id(params);
            let limit = opt_int(params, "limit");
            let request_id = opt_str(params, "requestId");
            api.search_events(query, workspace_id, limit, request_id)
                .await
                .map_err(domain_to_rpc)
        }
        "search.notes" => {
            let query = require_str_param(params, "query")?;
            let workspace_id = opt_str_strict(params, "workspaceId")?;
            let prefer_workspace_id = opt_str_strict(params, "preferWorkspaceId")?;
            for (name, id) in [
                ("workspaceId", &workspace_id),
                ("preferWorkspaceId", &prefer_workspace_id),
            ] {
                if id.as_ref().is_some_and(String::is_empty) {
                    return Err(invalid_params(format!("{name} must not be empty")));
                }
            }
            let limit = match params.get("limit") {
                None | Some(Value::Null) => None,
                Some(value) => Some(value.as_i64().filter(|n| *n >= 0).ok_or_else(|| {
                    invalid_params("limit must be a nonnegative signed 64-bit integer")
                })?),
            };
            let include_archived = opt_bool_strict(params, "includeArchived")?.unwrap_or(true);
            let request_id = opt_str_strict(params, "requestId")?;
            let next_token = opt_str_strict(params, "nextToken")?;
            api.search_notes(
                query,
                workspace_id.map(WorkspaceId::from),
                prefer_workspace_id.map(WorkspaceId::from),
                limit,
                include_archived,
                request_id,
                next_token,
            )
            .await
            .map_err(domain_to_rpc)
        }
        "search.codebase" => {
            let ws = require_ws_note(params)?;
            let query = require_str_param(params, "query")?;
            let request_id = opt_str(params, "requestId");
            match api.search_codebase(ws, query, request_id).await {
                Ok(v) => Ok(v),
                // A malformed regex from the content-search reuse surfaces raw.
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn terminal_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "terminal.create" => {
            let ws = require_ws_note(params)?;
            let cols = opt_dim(params, "cols", 80);
            let rows = opt_dim(params, "rows", 24);
            let cwd = opt_str(params, "cwd");
            let command = opt_str(params, "command");
            let env = opt_string_map(params, "env");
            match params.get("target").filter(|target| !target.is_null()) {
                Some(target) => {
                    let target = serde_json::from_value::<
                        intent_core::terminal_targets::TerminalTargetRequest,
                    >(target.clone())
                    .map_err(|error| rpc(INVALID_PARAMS, format!("invalid target: {error}")))?;
                    api.terminal_create_at(ws, cols, rows, cwd, command, env, target)
                        .await
                        .map_err(domain_to_rpc)
                }
                None => api
                    .terminal_create(ws, cols, rows, cwd, command, env)
                    .await
                    .map_err(domain_to_rpc),
            }
        }
        "terminal.write" => {
            let terminal_id = require_str_param(params, "terminalId")?;
            let data = require_str_param(params, "data")?;
            api.terminal_write(terminal_id, data)
                .await
                .map_err(domain_to_rpc)
        }
        "terminal.resize" => {
            let terminal_id = require_str_param(params, "terminalId")?;
            let cols = opt_dim(params, "cols", 80);
            let rows = opt_dim(params, "rows", 24);
            api.terminal_resize(terminal_id, cols, rows)
                .await
                .map_err(domain_to_rpc)
        }
        "terminal.kill" => {
            let terminal_id = require_str_param(params, "terminalId")?;
            api.terminal_kill(terminal_id).await.map_err(domain_to_rpc)
        }
        "terminal.getBuffer" => {
            let terminal_id = require_str_param(params, "terminalId")?;
            let max_bytes = opt_int(params, "maxBytes");
            api.terminal_get_buffer(terminal_id, max_bytes)
                .await
                .map_err(domain_to_rpc)
        }
        "terminal.list" => {
            let ws = require_ws_note(params)?;
            api.terminal_list(ws).await.map_err(domain_to_rpc)
        }
        "terminal.targets" => {
            let ws = require_ws_note(params)?;
            api.terminal_targets(ws).await.map_err(domain_to_rpc)
        }
        "terminal.readOutput" => {
            let ws = require_ws_note(params)?;
            let terminal_id = require_str_param(params, "terminalId")?;
            let max_lines = opt_int(params, "maxLines");
            let paginate = params.get("paginate").and_then(Value::as_bool);
            let page_token = opt_str(params, "nextToken");
            api.terminal_read_output(ws, terminal_id, max_lines, paginate, page_token)
                .await
                .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn media_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "media.mintTicket" => {
            let ws = require_ws_note(params)?;
            let source_val = params
                .get("source")
                .cloned()
                .ok_or_else(|| invalid_params("missing required field 'source'"))?;
            let source: intent_core::media::MediaSource = serde_json::from_value(source_val)
                .map_err(|e| invalid_params(format!("invalid source: {e}")))?;
            let meta = api
                .media_inspect(ws.clone(), source.clone())
                .await
                .map_err(|err| {
                    let msg = err.to_string();
                    if matches!(err, intent_core::Error::InvalidParams(_))
                        && msg.contains(intent_core::media::UNSUPPORTED_MEDIA_TYPE_CODE)
                    {
                        RpcErr {
                            code: INVALID_PARAMS,
                            message: msg,
                            data: Some(
                                json!({ "code": intent_core::media::UNSUPPORTED_MEDIA_TYPE_CODE }),
                            ),
                        }
                    } else {
                        domain_to_rpc(err)
                    }
                })?;
            let (cred, sub) = if crate::context::is_tcp_connection() {
                match intent_core::caller::current_wire_credential() {
                    Some(intent_core::caller::WireCredential::Legacy {
                        principal_id,
                        authority,
                    }) => {
                        let Some(token_hash) = authority.token_hash() else {
                            return Err(rpc(
                                -32603,
                                "cannot bind legacy media ticket without token hash",
                            ));
                        };
                        (
                            crate::media::MediaTicketCred::Legacy { token_hash },
                            principal_id.as_str().to_owned(),
                        )
                    }
                    Some(intent_core::caller::WireCredential::Principal {
                        principal_id,
                        token_hash,
                    }) => (
                        crate::media::MediaTicketCred::Principal { token_hash },
                        principal_id.as_str().to_owned(),
                    ),
                    Some(intent_core::caller::WireCredential::Cloud {
                        principal_id,
                        session,
                    }) => (
                        crate::media::MediaTicketCred::Cloud { session },
                        principal_id.as_str().to_owned(),
                    ),
                    None => {
                        let sub = crate::context::current_caller()
                            .and_then(|c| c.principal_id().map(|p| p.as_str().to_owned()))
                            .unwrap_or_else(|| "dev".to_owned());
                        (crate::media::MediaTicketCred::InsecureDev, sub)
                    }
                }
            } else {
                let sub = crate::context::current_caller()
                    .and_then(|c| c.principal_id().map(|p| p.as_str().to_owned()))
                    .unwrap_or_else(|| "local".to_owned());
                (crate::media::MediaTicketCred::Uds, sub)
            };
            let (kid, key) = api.media_ticket_signing_key();
            let tid = api.media_tenant_id();
            let exp = crate::media::default_ticket_exp();
            let payload = crate::media::MediaTicketPayload {
                v: 1,
                kid,
                jti: uuid::Uuid::new_v4().to_string(),
                tid,
                sub,
                cred,
                wid: ws.as_str().to_owned(),
                source,
                exp,
            };
            let ticket = crate::media::sign_media_ticket(&key, &payload).map_err(domain_to_rpc)?;
            let expires_at =
                time::OffsetDateTime::from_unix_timestamp(i64::try_from(exp).unwrap_or(i64::MAX))
                    .ok()
                    .and_then(|dt| {
                        dt.format(&time::format_description::well_known::Rfc3339)
                            .ok()
                    })
                    .unwrap_or_else(intent_core::now_iso);
            Ok(json!({
                "ticket": ticket,
                "path": format!("{}{}", crate::media::MEDIA_PATH_PREFIX, ticket),
                "expiresAt": expires_at,
                "mimeType": meta.mime_type,
                "size": meta.size,
                "etag": meta.etag,
            }))
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn file_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "file.read" => {
            let ws = require_ws_note(params)?;
            let path = require_str_param(params, "path")?;
            let max_bytes = bounded_read::max_bytes_param(params)?;
            let content = api
                .file_read(ws, path, None, opt_git_root_id(params))
                .await
                .map_err(domain_to_rpc)?;
            match content {
                Value::String(text) => bounded_read::bound_text(
                    "file.read",
                    "file.readChunk",
                    text,
                    max_bytes,
                    Value::String,
                ),
                other => Ok(other),
            }
        }
        "file.readChunk" => {
            let ws = require_ws_note(params)?;
            let path = require_str_param(params, "path")?;
            let offset = require_u64(params, "offset")?;
            let length = require_u64(params, "length")?;
            api.file_read_chunk(ws, path, offset, length, None, opt_git_root_id(params))
                .await
                .map_err(domain_to_rpc)
        }
        "file.write" => {
            let ws = require_ws_note(params)?;
            let path = require_str_param(params, "path")?;
            let content = require_str_param(params, "content")?;
            api.file_write(ws, path, content, None)
                .await
                .map_err(domain_to_rpc)
        }
        "file.list" => {
            // `path` is optional, defaulting to "." (TS builder default).
            let ws = require_ws_note(params)?;
            let path = opt_str(params, "path").unwrap_or_else(|| ".".to_string());
            api.file_list(ws, path, None).await.map_err(domain_to_rpc)
        }
        "file.tree" => {
            // `path` is optional, defaulting to the workspace root ("."). The FE
            // anchors the explorer here and lazy-lists children via `file.list`.
            let ws = require_ws_note(params)?;
            let path = opt_str(params, "path").unwrap_or_else(|| ".".to_string());
            api.file_tree(ws, path).await.map_err(domain_to_rpc)
        }
        "file.delete" => {
            let ws = require_ws_note(params)?;
            let path = require_str_param(params, "path")?;
            api.file_delete(ws, path, None).await.map_err(domain_to_rpc)
        }
        "file.mkdir" => {
            let ws = require_ws_note(params)?;
            let path = require_str_param(params, "path")?;
            api.file_mkdir(ws, path, None).await.map_err(domain_to_rpc)
        }
        "file.rename" => {
            let ws = require_ws_note(params)?;
            let old_path = require_str_param(params, "oldPath")?;
            let new_path = require_str_param(params, "newPath")?;
            api.file_rename(ws, old_path, new_path, None)
                .await
                .map_err(domain_to_rpc)
        }
        "file.exists" => {
            let ws = require_ws_note(params)?;
            let path = require_str_param(params, "path")?;
            api.file_exists(ws, path).await.map_err(domain_to_rpc)
        }
        "file.stat" => {
            let ws = require_ws_note(params)?;
            let path = require_str_param(params, "path")?;
            api.file_stat(ws, path).await.map_err(domain_to_rpc)
        }
        "file.placeAttachment" => {
            // Exactly-one-of `data` / `sourcePath` is validated in the service
            // (→ -32602); the router only enforces the always-required params.
            let ws = require_ws_note(params)?;
            let file_name = require_str_param(params, "fileName")?;
            let data = opt_str(params, "data");
            let source_path = opt_str(params, "sourcePath");
            let mime_type = opt_str(params, "mimeType");
            let idempotency_key = opt_str_strict(params, "idempotencyKey")?;
            api.file_place_attachment(ws, file_name, data, source_path, mime_type, idempotency_key)
                .await
                .map_err(domain_to_rpc)
        }
        "file.getAttachmentInfo" => {
            // Exactly one of `attachmentId` | (`workspaceId` + `idempotencyKey`)
            // (intent-hq/intent#4691). Presence is decided on the raw params
            // so a key arm never silently degrades to the id arm.
            let has_id = params.get("attachmentId").is_some_and(|v| !v.is_null());
            let has_key = params.get("idempotencyKey").is_some_and(|v| !v.is_null());
            match (has_id, has_key) {
                (true, false) => {
                    let attachment_id = require_str_param(params, "attachmentId")?;
                    api.file_get_attachment_info(attachment_id)
                        .await
                        .map_err(domain_to_rpc)
                }
                (false, true) => {
                    let ws = require_ws_note(params)?;
                    let idempotency_key = require_str_param(params, "idempotencyKey")?;
                    api.file_get_attachment_info_by_key(ws, idempotency_key)
                        .await
                        .map_err(domain_to_rpc)
                }
                _ => Err(invalid_params(
                    "exactly one of attachmentId or idempotencyKey (with workspaceId) is required",
                )),
            }
        }
        "file.attachmentUpload.begin" => {
            // `purpose: "app-package"` (PROTOCOL §5.60 "Package upload"):
            // an Intent app package with no workspace, consumed by
            // `app.install { uploadId }` instead of `commit`.
            match params.get("purpose") {
                None | Some(Value::Null) => {}
                Some(Value::String(p)) if p == "attachment" => {}
                Some(Value::String(p)) if p == "app-package" => {
                    if params.contains_key("workspaceId") {
                        return Err(invalid_params("an app-package upload has no workspaceId"));
                    }
                    if params.contains_key("idempotencyKey") {
                        return Err(invalid_params(
                            "an app-package upload takes no idempotencyKey",
                        ));
                    }
                    let file_name = require_str_param(params, "fileName")?;
                    let size_bytes = require_u64(params, "sizeBytes")?;
                    let sha256 = require_str_param(params, "sha256")?;
                    return api
                        .file_app_package_upload_begin(file_name, size_bytes, sha256)
                        .await
                        .map_err(domain_to_rpc);
                }
                Some(Value::String(p)) if p == "workspace-create" => {
                    if params.contains_key("workspaceId") {
                        return Err(invalid_params(
                            "a workspace-create upload has no workspaceId",
                        ));
                    }
                    if params.contains_key("idempotencyKey") {
                        return Err(invalid_params(
                            "a workspace-create upload takes no idempotencyKey",
                        ));
                    }
                    let file_name = require_str_param(params, "fileName")?;
                    let size_bytes = require_u64(params, "sizeBytes")?;
                    let sha256 = require_str_param(params, "sha256")?;
                    let mime_type = opt_str(params, "mimeType");
                    return api
                        .file_workspace_create_upload_begin(
                            file_name, size_bytes, sha256, mime_type,
                        )
                        .await
                        .map_err(domain_to_rpc);
                }
                Some(_) => {
                    return Err(invalid_params(
                        "purpose must be \"attachment\", \"app-package\", or \"workspace-create\"",
                    ));
                }
            }
            let ws = require_ws_note(params)?;
            let file_name = require_str_param(params, "fileName")?;
            let size_bytes = require_u64(params, "sizeBytes")?;
            let sha256 = require_str_param(params, "sha256")?;
            let mime_type = opt_str(params, "mimeType");
            let idempotency_key = opt_str_strict(params, "idempotencyKey")?;
            api.file_attachment_upload_begin(
                ws,
                file_name,
                size_bytes,
                sha256,
                mime_type,
                idempotency_key,
            )
            .await
            .map_err(domain_to_rpc)
        }
        "file.attachmentUpload.chunk" => {
            let upload_id = require_str_param(params, "uploadId")?;
            let seq = require_u64(params, "seq")?;
            let data = require_str_param(params, "data")?;
            api.file_attachment_upload_chunk(upload_id, seq, data)
                .await
                .map_err(domain_to_rpc)
        }
        "file.attachmentUpload.commit" => {
            let upload_id = require_str_param(params, "uploadId")?;
            api.file_attachment_upload_commit(upload_id)
                .await
                .map_err(domain_to_rpc)
        }
        "file.attachmentUpload.abort" => {
            let upload_id = require_str_param(params, "uploadId")?;
            api.file_attachment_upload_abort(upload_id)
                .await
                .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn primitive_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "primitive.addReference" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let semantic_id = require_str_param(params, "semanticId")?;
            let description = require_str_param(params, "description")?;
            let snapshot = opt_str(params, "snapshot");
            api.primitive_add_reference(ws, note_id, semantic_id, description, snapshot)
                .await
                .map_err(domain_to_rpc)
        }
        "primitive.addCli" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let command = require_str_param(params, "command")?;
            let description = require_str_param(params, "description")?;
            let working_directory = opt_str(params, "workingDirectory");
            api.primitive_add_cli(ws, note_id, command, description, working_directory)
                .await
                .map_err(domain_to_rpc)
        }
        "primitive.addPatch" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let file_path = require_str_param(params, "filePath")?;
            let diff = require_str_param(params, "diff")?;
            let description = require_str_param(params, "description")?;
            api.primitive_add_patch(ws, note_id, file_path, diff, description)
                .await
                .map_err(domain_to_rpc)
        }
        "primitive.addAgentAction" => {
            let ws = require_ws_note(params)?;
            let note_id = require_note_id(params)?;
            let agent_id = require_str_param(params, "agentId")?;
            let goal = require_str_param(params, "goal")?;
            let description = require_str_param(params, "description")?;
            api.primitive_add_agent_action(ws, note_id, agent_id, goal, description)
                .await
                .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn cross_workspace_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "crossWorkspace.listSiblings" => {
            let ws = require_ws_note(params)?;
            let include_retired = opt_bool_if_present(params, "includeRetired")?.unwrap_or(false);
            api.cross_workspace_list_siblings(ws, include_retired)
                .await
                .map_err(domain_to_rpc)
        }
        // Boxed off `dispatch`'s debug poll frame (see `crate::stack_frame`).
        "crossWorkspace.readNote" => {
            crate::stack_frame::boxed_await(|| bounded_cross_workspace_read_note(api, params)).await
        }
        "crossWorkspace.listNotes" => {
            let ws = require_ws_note(params)?;
            let target = require_str_param(params, "targetWorkspaceId").map(WorkspaceId::from)?;
            api.cross_workspace_list_notes(ws, target)
                .await
                .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn script_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "script.list" => {
            let ws = require_ws_note(params)?;
            api.script_list_view(ws, Value::Object(params.clone()))
                .await
                .map_err(domain_to_rpc)
        }
        "script.get" => crate::stack_frame::boxed_await(|| bounded_script_get(params, api)).await,
        "script.create" => {
            let ws = require_ws_note(params)?;
            let create = parse_script_create(params)?;
            api.script_create(ws, create).await.map_err(domain_to_rpc)
        }
        "script.archive" | "script.restore" => {
            let ws = require_workspace_id(params)?;
            let ids = params
                .get("scriptIds")
                .ok_or_else(|| invalid_params("scriptIds is required"))?;
            let ids: Vec<String> =
                serde_json::from_value(ids.clone()).map_err(|e| invalid_params(e.to_string()))?;
            if ids.is_empty() || ids.len() > 1000 || ids.iter().any(|id| id.trim().is_empty()) {
                return Err(invalid_params("scriptIds must contain 1–1000 nonempty IDs"));
            }
            if method == "script.archive" {
                api.script_archive(ws, ids).await.map_err(domain_to_rpc)
            } else {
                api.script_restore(ws, ids).await.map_err(domain_to_rpc)
            }
        }
        "script.remove" => {
            let ws = require_ws_note(params)?;
            let script_id = require_str_param(params, "scriptId")?;
            api.script_remove(ws, script_id)
                .await
                .map_err(domain_to_rpc)
        }
        "script.start" | "script.stop" | "script.restart" | "script.output" | "script.status"
        | "script.run"
            if params.contains_key("remoteAgentId") =>
        {
            if params.contains_key("secretEnv") {
                return Err(invalid_params(
                    "Invalid parameter: secretEnv is only available to agents through ws.script.start / ws.script.run",
                ));
            }
            // A remote agent's machine run (`remoteScripts: 1`): status,
            // output, stop and restart of an existing run; start and run
            // are the remote agent's own. Guests keep the home run's narrow
            // parameter set, plus the run's `remoteAgentId`.
            if matches!(
                intent_core::current_caller(),
                Some(intent_core::Caller::Wire {
                    host_role: intent_core::HostRole::Guest,
                    ..
                })
            ) && params.keys().any(|k| {
                !(["workspaceId", "scriptId", "remoteAgentId"].contains(&k.as_str())
                    || (method == "script.output" && k == "maxLines"))
            }) {
                return Err(invalid_params(
                    "saved script operations accept only workspaceId, scriptId and remoteAgentId",
                ));
            }
            let ws = require_ws_note(params)?;
            require_str_param(params, "scriptId")?;
            require_str_param(params, "remoteAgentId")?;
            let method = method.trim_start_matches("script.").to_owned();
            api.script_machine_run(ws, method, Value::Object(params.clone()))
                .await
                .map_err(domain_to_rpc)
        }
        "script.start" => {
            if params.contains_key("secretEnv") {
                return Err(invalid_params(
                    "Invalid parameter: secretEnv is only available to agents through ws.script.start / ws.script.run",
                ));
            }
            if matches!(
                intent_core::current_caller(),
                Some(intent_core::Caller::Wire {
                    host_role: intent_core::HostRole::Guest,
                    ..
                })
            ) && params
                .keys()
                .any(|k| !["workspaceId", "scriptId"].contains(&k.as_str()))
            {
                return Err(invalid_params(
                    "saved script operations accept only workspaceId and scriptId",
                ));
            }
            let ws = require_ws_note(params)?;
            let script_id = require_str_param(params, "scriptId")?;
            api.script_start(ws, script_id).await.map_err(domain_to_rpc)
        }
        "script.stop" => {
            if matches!(
                intent_core::current_caller(),
                Some(intent_core::Caller::Wire {
                    host_role: intent_core::HostRole::Guest,
                    ..
                })
            ) && params
                .keys()
                .any(|k| !["workspaceId", "scriptId"].contains(&k.as_str()))
            {
                return Err(invalid_params(
                    "saved script operations accept only workspaceId and scriptId",
                ));
            }
            let ws = require_ws_note(params)?;
            let script_id = require_str_param(params, "scriptId")?;
            api.script_stop(ws, script_id).await.map_err(domain_to_rpc)
        }
        "script.restart" => {
            if matches!(
                intent_core::current_caller(),
                Some(intent_core::Caller::Wire {
                    host_role: intent_core::HostRole::Guest,
                    ..
                })
            ) && params
                .keys()
                .any(|k| !["workspaceId", "scriptId"].contains(&k.as_str()))
            {
                return Err(invalid_params(
                    "saved script operations accept only workspaceId and scriptId",
                ));
            }
            let ws = require_ws_note(params)?;
            let script_id = require_str_param(params, "scriptId")?;
            api.script_restart(ws, script_id)
                .await
                .map_err(domain_to_rpc)
        }
        "script.output" => {
            let ws = require_ws_note(params)?;
            let script_id = require_str_param(params, "scriptId")?;
            let max_lines = opt_int(params, "maxLines");
            let paginate = params.get("paginate").and_then(Value::as_bool);
            let page_token = opt_str(params, "nextToken");
            if params.get("cursor").and_then(Value::as_bool) == Some(true) {
                if paginate == Some(true) || page_token.is_some() {
                    return Err(invalid_params(
                        "cursor cannot be combined with paginate or nextToken",
                    ));
                }
                return api
                    .script_output_cursor(ws, script_id, max_lines)
                    .await
                    .map_err(domain_to_rpc);
            }
            api.script_output(ws, script_id, max_lines, paginate, page_token)
                .await
                .map_err(domain_to_rpc)
        }
        "script.status" => {
            let ws = require_ws_note(params)?;
            let script_id = require_str_param(params, "scriptId")?;
            api.script_status(ws, script_id)
                .await
                .map_err(domain_to_rpc)
        }
        "script.run" => {
            if matches!(
                intent_core::current_caller(),
                Some(intent_core::Caller::Wire {
                    host_role: intent_core::HostRole::Guest,
                    ..
                })
            ) && params.keys().any(|k| {
                ![
                    "workspaceId",
                    "scriptId",
                    "maxLines",
                    "timeoutSeconds",
                    "timeout",
                ]
                .contains(&k.as_str())
            }) {
                return Err(invalid_params(
                    "saved script run accepts only IDs and output/timeout options",
                ));
            }
            if params.contains_key("secretEnv") {
                return Err(invalid_params(
                    "Invalid parameter: secretEnv is only available to agents through ws.script.start / ws.script.run",
                ));
            }
            let ws = require_ws_note(params)?;
            let script_id = require_str_param(params, "scriptId")?;
            let max_lines = opt_int(params, "maxLines");
            // `timeoutSeconds` with the `timeout` alias (PROTOCOL §5.8).
            let timeout_seconds =
                opt_int(params, "timeoutSeconds").or_else(|| opt_int(params, "timeout"));
            api.script_run(ws, script_id, max_lines, timeout_seconds)
                .await
                .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn script_monitor_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "scriptMonitor.list" => {
            let ws = require_ws_note(params)?;
            let agent = params
                .get("agentId")
                .map(|_| require_str_param(params, "agentId").map(intent_core::AgentId::from))
                .transpose()?;
            api.script_monitor_list_view(ws, agent, Value::Object(params.clone()))
                .await
                .map_err(domain_to_rpc)
        }
        "scriptMonitor.get" => {
            let ws = require_ws_note(params)?;
            api.script_monitor_get(ws, require_str_param(params, "monitorId")?, None)
                .await
                .map_err(domain_to_rpc)
        }
        "scriptMonitor.cancel" | "scriptMonitor.cancelRun" => {
            let ws = require_ws_note(params)?;
            let id = require_str_param(params, "monitorId")?;
            api.script_monitor_cancel(ws, id, None, method == "scriptMonitor.cancelRun")
                .await
                .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn hook_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // Background hooks (§6.8): the FE reads and manages hooks; there is
        // NO wire `hook.schedule` — hooks are agent-authored via the
        // `ws.hook.schedule` MCP binding only. An unknown/foreign `hookId`
        // surfaces as `-32602` (`Error::NotFound` → invalid params).
        "hook.list" => {
            let ws = require_ws_note(params)?;
            // Active hooks only by default; `includeRetired` appends the
            // terminal rows as a light projection (no code/lastState/lastLogs).
            // Paged: `limit?` (1–200, default 100), `cursor?`, plus a byte
            // budget per page; `nextCursor` while more rows follow.
            api.hook_list_page(ws, Value::Object(params.clone()))
                .await
                .map_err(domain_to_rpc)
        }
        "hook.cancel" => {
            let ws = require_ws_note(params)?;
            let hook_id = require_str_param(params, "hookId")?;
            // FE cancel (no agent caller): any hook can be cancelled and the
            // owning agent is woken with a cancellation notice.
            api.hook_cancel(ws, intent_core::HookId::from(hook_id.as_str()), None)
                .await
                .map_err(domain_to_rpc)
        }
        "hook.runNow" => {
            let ws = require_ws_note(params)?;
            let hook_id = require_str_param(params, "hookId")?;
            api.hook_run_now(ws, intent_core::HookId::from(hook_id.as_str()))
                .await
                .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn pr_monitor_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        // Centralized PR monitors (§6.9): the FE reads, cancels and flushes
        // monitors; there is NO wire registration method — monitors are
        // agent-owned via the `ws.pr.monitor` MCP binding only.
        "prMonitor.list" => {
            let ws = require_ws_note(params)?;
            api.pr_monitor_list(ws, None).await.map_err(domain_to_rpc)
        }
        "prMonitor.cancel" => {
            let ws = require_ws_note(params)?;
            let monitor_id = require_str_param(params, "monitorId")?;
            // FE cancel: any monitor can be cancelled and the owning agent is
            // woken with a cancellation notice.
            api.pr_monitor_cancel_by_id(ws, intent_core::PrMonitorId::from(monitor_id.as_str()))
                .await
                .map_err(domain_to_rpc)
        }
        "prMonitor.flush" => {
            let ws = require_ws_note(params)?;
            let monitor_id = require_str_param(params, "monitorId")?;
            let check = opt_bool_strict(params, "check")?.unwrap_or(false);
            api.pr_monitor_flush_pending(
                ws,
                intent_core::PrMonitorId::from(monitor_id.as_str()),
                check,
            )
            .await
            .map_err(domain_to_rpc)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn rules_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "rules.list" => {
            // Optional workspaceId: present → include the workspace's read-only
            // rule files; omitted → global user-override set only.
            let workspace_id = opt_workspace_id(params);
            let listed = api.rules_list(workspace_id).await.map_err(domain_to_rpc)?;
            catalog_lists::page_rules_list(listed, params)
        }
        "rules.get" => {
            let ws = require_ws_note(params)?;
            let rule_type = require_str_param(params, "ruleType")?;
            api.rules_get(ws, rule_type).await.map_err(domain_to_rpc)
        }
        "rules.update" => {
            let ws = require_ws_note(params)?;
            let rule_type = require_str_param(params, "ruleType")?;
            let content = require_str_param(params, "content")?;
            let enabled = opt_bool(params, "enabled");
            match api.rules_update(ws, rule_type, content, enabled).await {
                Ok(v) => Ok(v),
                // Empty ruleType / over-long content → -32602 with the raw message.
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn specialist_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "specialist.list" => {
            let include_project = opt_bool_strict(params, "includeProject")?;
            let project_only = opt_bool_strict(params, "projectOnly")?.unwrap_or(false);
            if project_only && include_project == Some(false) {
                return Err(invalid_params(
                    "projectOnly cannot be combined with includeProject: false",
                ));
            }
            let workspace_path = if project_only || include_project.unwrap_or(false) {
                let workspace = api
                    .get_workspace(require_workspace_id(params)?)
                    .await
                    .map_err(workspace_err)?;
                workspace.effective_path().map(str::to_owned)
            } else {
                None
            };
            let provider = opt_str(params, "provider");
            let listed = if project_only {
                api.specialist_list_project_only(workspace_path, provider)
                    .await
            } else {
                api.specialist_list(workspace_path, provider).await
            };
            match listed {
                Ok(v) => catalog_lists::page_specialist_list(v, params),
                // Unknown provider → -32602 with the raw message.
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "specialist.get" => {
            let id = require_str_param(params, "id")?;
            let workspace_path = opt_str(params, "workspacePath");
            let provider = opt_str(params, "provider");
            match api.specialist_get(id, workspace_path, provider).await {
                Ok(v) => Ok(v),
                // Unknown id / invalid id → -32602 with the raw message.
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "specialist.create" => {
            let id = require_str_param(params, "id")?;
            require_present(params, "spec")?;
            let spec = params.get("spec").cloned().unwrap_or(Value::Null);
            let scope = opt_str(params, "scope");
            let workspace_path = opt_str(params, "workspacePath");
            match api.specialist_create(id, spec, scope, workspace_path).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "specialist.edit" => {
            let id = require_str_param(params, "id")?;
            require_present(params, "spec")?;
            let spec = params.get("spec").cloned().unwrap_or(Value::Null);
            let scope = require_str_param(params, "scope")?;
            let workspace_path = opt_str(params, "workspacePath");
            match api.specialist_edit(id, spec, scope, workspace_path).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "specialist.delete" => {
            let id = require_str_param(params, "id")?;
            let scope = require_str_param(params, "scope")?;
            let workspace_path = opt_str(params, "workspacePath");
            match api.specialist_delete(id, scope, workspace_path).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn skill_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "skill.list" if params.get("agentId").is_some_and(|v| !v.is_null()) => {
            let ws_id = require_workspace_id(params)?;
            let agent_id = require_agent_id(params)?;
            match api
                .skill_list_for_agent(ws_id.clone(), agent_id.clone())
                .await
            {
                Ok(v) => catalog_lists::page_agent_skill_list(v, params, &ws_id, &agent_id),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "skill.list" => {
            let ws_id = require_workspace_id(params)?;
            match api.skill_list(ws_id.clone()).await {
                Ok(v) => catalog_lists::page_skill_list(v, params, &ws_id),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "skill.read" => {
            let ws_id = require_workspace_id(params)?;
            let name = require_str_param(params, "name")?;
            match api.skill_read(ws_id, name).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn mcp_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "mcp.servers.list" => {
            // Global (no required scope); optional workspaceId per PROTOCOL §5.22.
            let workspace_id = opt_workspace_id(params);
            api.mcp_servers_list(workspace_id)
                .await
                .map_err(domain_to_rpc)
        }
        "mcp.servers.create" => {
            require_present(params, "config")?;
            let config = params.get("config").cloned().unwrap_or(Value::Null);
            match api.mcp_servers_create(config).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.servers.update" => {
            let server_id = require_str_param(params, "serverId")?;
            require_present(params, "config")?;
            let config = params.get("config").cloned().unwrap_or(Value::Null);
            match api.mcp_servers_update(server_id, config).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.servers.delete" => {
            let server_id = require_str_param(params, "serverId")?;
            match api.mcp_servers_delete(server_id).await {
                Ok(v) => Ok(v),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.servers.toggle" => {
            let server_id = require_str_param(params, "serverId")?;
            let enabled = params
                .get("enabled")
                .and_then(Value::as_bool)
                .ok_or_else(|| invalid_params("enabled is required"))?;
            // Optional workspaceId scopes the toggle to the per-workspace
            // disabled layer (PROTOCOL §5.22); absent/null → global toggle.
            // Strict on this mutating arm: a present-but-malformed value must
            // NOT silently degrade into a global toggle.
            let workspace_id = match params.get("workspaceId") {
                None | Some(Value::Null) => None,
                Some(v) => Some(
                    v.as_str()
                        .filter(|s| !s.is_empty())
                        .map(WorkspaceId::from)
                        .ok_or_else(|| invalid_params("workspaceId must be a non-empty string"))?,
                ),
            };
            match api
                .mcp_servers_toggle(server_id, enabled, workspace_id)
                .await
            {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.servers.restart" => {
            let server_id = require_str_param(params, "serverId")?;
            match api.mcp_servers_restart(server_id).await {
                Ok(v) => Ok(v),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.servers.getStatus" => {
            let server_id = require_str_param(params, "serverId")?;
            match api.mcp_servers_get_status(server_id).await {
                Ok(v) => Ok(v),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.oauth.list" => api.mcp_oauth_list().await.map_err(domain_to_rpc),
        "mcp.oauth.get" => {
            let server_id = require_str_param(params, "serverId")?;
            match api.mcp_oauth_get(server_id).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.oauth.set" => {
            let server_id = require_str_param(params, "serverId")?;
            require_present(params, "tokenBag")?;
            let token_bag = params.get("tokenBag").cloned().unwrap_or(Value::Null);
            match api.mcp_oauth_set(server_id, token_bag).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.oauth.delete" => {
            let server_id = require_str_param(params, "serverId")?;
            match api.mcp_oauth_delete(server_id).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.testConnection" => {
            let url = require_str_param(params, "url")?;
            if url.trim().is_empty() {
                return Err(invalid_params("url is required"));
            }
            let headers = params.get("headers").cloned().filter(|v| !v.is_null());
            let server_name = opt_str(params, "serverName");
            match api.mcp_test_connection(url, headers, server_name).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.events.list" => {
            let workspace_id = opt_workspace_id(params);
            let agent_id = opt_str(params, "agentId");
            let include_inactive = opt_bool(params, "includeInactive").unwrap_or(false);
            api.mcp_events_list(workspace_id, agent_id, include_inactive)
                .await
                .map_err(domain_to_rpc)
        }
        "mcp.events.cancel" => {
            let subscription_id = require_str_param(params, "subscriptionId")?;
            match api.mcp_events_cancel(subscription_id).await {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        "mcp.elicitation.list" => {
            let workspace_id = opt_workspace_id(params);
            api.mcp_elicitation_list(workspace_id)
                .await
                .map_err(domain_to_rpc)
        }
        "mcp.elicitation.respond" => {
            let workspace_id = require_workspace_id(params)?;
            let request_id = require_str_param(params, "requestId")?;
            let action = require_str_param(params, "action")?;
            let content = params.get("content").cloned();
            match api
                .mcp_elicitation_respond(workspace_id, request_id, action, content)
                .await
            {
                Ok(v) => Ok(v),
                Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
                Err(Error::NotFound(m)) => Err(not_found(m)),
                Err(e) => Err(domain_to_rpc(e)),
            }
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

async fn plugin_methods(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    match method {
        "plugin.list" => api.plugin_list().await.map_err(domain_to_rpc),
        "plugin.install" => {
            let source = require_str_param(params, "source")?;
            plugin_result(api.plugin_install(source).await)
        }
        "plugin.update" => {
            let name = require_str_param(params, "name")?;
            plugin_result(api.plugin_update(name).await)
        }
        "plugin.uninstall" => {
            let name = require_str_param(params, "name")?;
            let keep_data = params
                .get("keepData")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            plugin_result(api.plugin_uninstall(name, keep_data).await)
        }
        "plugin.toggle" => {
            let name = require_str_param(params, "name")?;
            let enabled = params
                .get("enabled")
                .and_then(Value::as_bool)
                .ok_or_else(|| invalid_params("enabled is required"))?;
            plugin_result(api.plugin_toggle(name, enabled).await)
        }
        _ => Err(rpc(METHOD_NOT_FOUND, "Method not found")),
    }
}

/// Extract a required `workspaceId` for `note.*` methods, matching the TS
/// message `workspaceId is required` (distinct from the `workspace.*` wording).
fn require_ws_note(params: &Map<String, Value>) -> Result<WorkspaceId, RpcErr> {
    match params.get("workspaceId").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => Ok(WorkspaceId::from(s)),
        _ => Err(invalid_params("workspaceId is required")),
    }
}

/// Require a `noteId` string param (`requireParam` parity: present & non-null).
fn require_note_id(params: &Map<String, Value>) -> Result<NoteId, RpcErr> {
    require_str_param(params, "noteId").map(NoteId::from)
}

/// The `/goal` statement of an `agent.sendMessage` / `agent.queueMessage`
/// request (§5.5 "Conversation goal"), or `None` for an ordinary delivery.
/// Parsed only with top-level `interpretCommands: true` and
/// `messageMetadata` absent, `null` or an object without `type`. A command
/// with non-empty `imageBlocks` / `fileBlocks` is refused (`-32602`,
/// `goal-attachments-not-allowed`) before any state change.
fn goal_command_statement(
    params: &Map<String, Value>,
    content: &str,
) -> Result<Option<String>, RpcErr> {
    if params.get("interpretCommands") != Some(&Value::Bool(true)) {
        return Ok(None);
    }
    // Agent-origin sends are never commands (§5.5): one agent cannot set
    // another agent's goal. The `ws.rpc` seam already drops the flag; this
    // keeps any other agent-bound route delivering the text.
    if matches!(
        intent_core::caller::current_caller(),
        Some(intent_core::Caller::Agent { .. })
    ) {
        return Ok(None);
    }
    if !intent_core::conversation_goal::metadata_is_plain(params.get("messageMetadata")) {
        return Ok(None);
    }
    let Some(statement) = intent_core::conversation_goal::parse_command(content) else {
        return Ok(None);
    };
    let has_blocks = |name: &str| match params.get(name) {
        None | Some(Value::Null) => false,
        Some(Value::Array(blocks)) => !blocks.is_empty(),
        Some(_) => true,
    };
    if has_blocks("imageBlocks") || has_blocks("fileBlocks") {
        return Err(domain_to_rpc(Error::ConversationGoal(
            intent_core::conversation_goal::GoalError::Attachments,
        )));
    }
    Ok(Some(statement.to_string()))
}

/// Require an `agentId` string param (`requireParam` parity).
fn require_agent_id(params: &Map<String, Value>) -> Result<AgentId, RpcErr> {
    require_str_param(params, "agentId").map(|s| AgentId::from(s.as_str()))
}

/// Optional `workspaceId` for `agent.*` methods where it is a non-required
/// fallback (`agent.get`/`agent.getConversation`/`agent.delete`).
fn opt_workspace_id(params: &Map<String, Value>) -> Option<WorkspaceId> {
    params
        .get("workspaceId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(WorkspaceId::from)
}

/// Optional pass-through JSON param (absent/null → `None`); used for the opaque
/// `imageBlocks` / `noteIds` payloads.
fn opt_value(params: &Map<String, Value>, name: &str) -> Option<Value> {
    match params.get(name) {
        None | Some(Value::Null) => None,
        Some(v) => Some(v.clone()),
    }
}

/// Strip the daemon-only fields (`intent_core::daemon_only_metadata`: the
/// person stamp, the agent sender and the composed sender, PROTOCOL §5.5 and
/// §5.17) and the machine-run wake markers from a caller-supplied
/// `messageMetadata` object. The RPC router is the user/FE front door: the
/// service stamps the sender from the bound caller, so a wire caller must
/// not be able to forge an agent, a person or another workspace (the agent
/// fields also gate the A2A sender header, the single-pending-message guard
/// and `removeQueuedMessage` ownership). All other fields pass through
/// untouched; non-object metadata carries none and is returned as-is.
fn strip_sender_attribution(message_metadata: Option<Value>) -> Option<Value> {
    let mut md = message_metadata?;
    intent_core::daemon_only_metadata::strip(
        &mut md,
        intent_core::daemon_only_metadata::MetadataSource::Caller,
    );
    intent_core::script_monitor::strip_machine_wake_markers(&mut md);
    Some(md)
}

/// Maximum accepted `userAppMessageId` length (bytes) — parity with the
/// service-layer `messageId` cap so neither client-supplied id can bloat the
/// row metadata unbounded.
const MAX_USER_APP_MESSAGE_ID_LEN: usize = 256;

/// Fold an optional top-level `userAppMessageId` param into the request's
/// `messageMetadata` object under [`intent_core::USER_APP_MESSAGE_ID_KEY`]
/// (PROTOCOL §5.5) so the id persists on the user message row without a
/// schema change and round-trips as the wire `appMessageId`. Absent/empty ids
/// leave the metadata untouched (backward compatible). An explicit
/// `messageMetadata` copy of the key is preserved only when no top-level
/// param is supplied (top-level wins). Errors: oversized id, or an id
/// combined with a non-object `messageMetadata` (nowhere to fold it).
fn merge_user_app_message_id(
    params: &Map<String, Value>,
    message_metadata: Option<Value>,
) -> Result<Option<Value>, RpcErr> {
    // Trim before folding (symmetric with `lift_app_message_id`): padding
    // must not persist verbatim or count against the length cap, and a
    // whitespace-only id reads as absent.
    let Some(id) = opt_nonempty_str(params, intent_core::USER_APP_MESSAGE_ID_KEY)
        .map(|s| s.trim().to_string())
    else {
        return Ok(message_metadata);
    };
    if id.len() > MAX_USER_APP_MESSAGE_ID_LEN {
        return Err(invalid_params(format!(
            "userAppMessageId exceeds maximum length of {MAX_USER_APP_MESSAGE_ID_LEN} bytes"
        )));
    }
    let mut obj = match message_metadata {
        None => Map::new(),
        Some(Value::Object(m)) => m,
        Some(_) => {
            return Err(invalid_params(
                "messageMetadata must be an object when userAppMessageId is supplied",
            ))
        }
    };
    obj.insert(
        intent_core::USER_APP_MESSAGE_ID_KEY.to_string(),
        Value::String(id),
    );
    Ok(Some(Value::Object(obj)))
}

/// Require a string param, mirroring TS `requireParam` (undefined/null → error).
/// The §5.5b wire-ID rule: a nonempty string of at most 256 UTF-8 bytes
/// without ASCII control characters.
pub(crate) fn wire_id(params: &Map<String, Value>, name: &str) -> Option<String> {
    match params.get(name) {
        Some(Value::String(s)) if intent_services::is_wire_id(s) => Some(s.clone()),
        _ => None,
    }
}

/// Require a §5.5b wire ID (`-32602` `invalid-params` otherwise).
fn require_wire_id(params: &Map<String, Value>, name: &str) -> Result<String, RpcErr> {
    match wire_id(params, name) {
        Some(s) => Ok(s),
        _ => Err(invalid_params(format!(
            "{name} must be a nonempty string of at most 256 bytes without control characters"
        ))),
    }
}

/// `remoteMachines.<method>` with the request's params object.
async fn remote_machines(
    api: &dyn WorkspaceApi,
    method: &'static str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    api.remote_machines(method, Value::Object(params.clone()))
        .await
        .map_err(domain_to_rpc)
}

/// `cloudMachines.<method>` with the request's params object.
async fn cloud_machines(
    api: &dyn WorkspaceApi,
    method: &'static str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    api.cloud_machines(method, Value::Object(params.clone()))
        .await
        .map_err(domain_to_rpc)
}

async fn saved_hosts(
    api: &dyn WorkspaceApi,
    method: &'static str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    api.saved_hosts(method, Value::Object(params.clone()))
        .await
        .map_err(domain_to_rpc)
}

async fn remote_link_traffic(
    api: &dyn WorkspaceApi,
    method: &'static str,
    params: &Map<String, Value>,
) -> Result<Value, RpcErr> {
    api.remote_link_traffic(method, Value::Object(params.clone()))
        .await
        .map_err(domain_to_rpc)
}

fn plugin_result(result: intent_core::Result<Value>) -> Result<Value, RpcErr> {
    match result {
        Ok(v) => Ok(v),
        Err(Error::InvalidParams(m)) => Err(invalid_params(m)),
        Err(Error::NotFound(m)) => Err(not_found(m)),
        Err(e) => Err(domain_to_rpc(e)),
    }
}

fn require_str_param(params: &Map<String, Value>, name: &str) -> Result<String, RpcErr> {
    match params.get(name) {
        Some(Value::String(s)) => Ok(s.clone()),
        _ => Err(invalid_params(format!(
            "Missing required parameter: {name}"
        ))),
    }
}

/// Require an integer param (e.g. `v` on `note.getVersion`/`restoreVersion`).
fn require_int_param(params: &Map<String, Value>, name: &str) -> Result<i64, RpcErr> {
    match params.get(name).and_then(Value::as_i64) {
        Some(v) => Ok(v),
        None => Err(invalid_params(format!(
            "Missing required parameter: {name}"
        ))),
    }
}

/// Require a non-empty string param (used for `linear.createIssue`/`updateIssue`
/// where the empty string is just as invalid as a missing field).
fn require_non_empty_str(params: &Map<String, Value>, name: &str) -> Result<String, RpcErr> {
    match params.get(name) {
        Some(Value::String(s)) if !s.trim().is_empty() => Ok(s.clone()),
        _ => Err(invalid_params(format!(
            "Missing required parameter: {name}"
        ))),
    }
}

/// Require a `u64` param (used for the explicit `github.*` `number` /
/// `commentId`); absent/non-numeric → `-32602`.
fn require_u64(params: &Map<String, Value>, name: &str) -> Result<u64, RpcErr> {
    params
        .get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_params(format!("Missing required parameter: {name}")))
}

/// Require a param be present and non-null (used for numeric `start`/`end`).
fn require_present(params: &Map<String, Value>, name: &str) -> Result<(), RpcErr> {
    match params.get(name) {
        Some(Value::Null) | None => Err(invalid_params(format!(
            "Missing required parameter: {name}"
        ))),
        Some(_) => Ok(()),
    }
}

/// Optional string param (absent/null/non-string → `None`).
fn opt_str(params: &Map<String, Value>, name: &str) -> Option<String> {
    params.get(name).and_then(Value::as_str).map(str::to_string)
}

/// GitHub's own length ceilings for a login (user / org) and a repository
/// name; anything longer cannot name a real repo and is rejected up front.
const MAX_GITHUB_OWNER_LEN: usize = 39;
const MAX_GITHUB_REPO_LEN: usize = 100;

/// Validate one half of a GitHub `owner/repo` slug against GitHub's naming
/// rules — owner: `[A-Za-z0-9-]`, repo: `[A-Za-z0-9._-]` (never `.` / `..`),
/// both non-empty and length-capped. The slugs are interpolated verbatim
/// into search qualifiers (`repo:{owner}/{repo}`) and REST paths, so a value
/// carrying whitespace, `:` or `/` could smuggle in extra qualifiers or path
/// segments; `label` names the offending param in the `-32602` message.
fn validate_repo_slug_part(label: &str, value: &str, is_owner: bool) -> Result<(), RpcErr> {
    let (what, max_len) = if is_owner {
        ("GitHub owner", MAX_GITHUB_OWNER_LEN)
    } else {
        ("GitHub repository name", MAX_GITHUB_REPO_LEN)
    };
    let allowed =
        |c: char| c.is_ascii_alphanumeric() || c == '-' || (!is_owner && (c == '_' || c == '.'));
    let valid = !value.is_empty()
        && value.len() <= max_len
        && value != "."
        && value != ".."
        && value.chars().all(allowed);
    if valid {
        Ok(())
    } else {
        Err(invalid_params(format!(
            "{label} is not a valid {what}: {value:?}"
        )))
    }
}

/// Require the `(owner, repo)` pair addressing a GitHub repository (§5.27)
/// and validate both halves via [`validate_repo_slug_part`]; missing/non-string
/// → the usual "Missing required parameter" `-32602`.
fn require_repo_slug(params: &Map<String, Value>) -> Result<(String, String), RpcErr> {
    let owner = require_str_param(params, "owner")?;
    let repo = require_str_param(params, "repo")?;
    validate_repo_slug_part("owner", &owner, true)?;
    validate_repo_slug_part("repo", &repo, false)?;
    Ok((owner, repo))
}

/// Optional `[{ owner, repo }]` param (the `github.*.search` `repos` extras,
/// §5.27): absent/null → empty. Anything else must be an array whose every
/// entry is an object with string `owner` and `repo` that pass
/// [`validate_repo_slug_part`] → `-32602` naming the entry index otherwise.
/// Dedup and the total-repo cap are applied downstream by the services layer.
fn opt_repo_refs(params: &Map<String, Value>, name: &str) -> Result<Vec<RepoRef>, RpcErr> {
    let entries = match params.get(name) {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(entries)) => entries,
        Some(_) => {
            return Err(invalid_params(format!(
                "{name} must be an array of {{ owner, repo }} objects"
            )))
        }
    };
    entries
        .iter()
        .enumerate()
        .map(|(idx, entry)| {
            let field = |key: &str, is_owner: bool| {
                let label = format!("{name}[{idx}].{key}");
                let value = entry
                    .get(key)
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| invalid_params(format!("{label} must be a non-empty string")))?;
                validate_repo_slug_part(&label, value, is_owner)?;
                Ok::<_, RpcErr>(value.to_string())
            };
            Ok(RepoRef::new(field("owner", true)?, field("repo", false)?))
        })
        .collect()
}

/// Like [`opt_str`] but treats empty and whitespace-only values as absent, so
/// downstream code cannot distinguish `Some("")` from `None`. Used at the
/// router boundary for optional hints where an empty string would be
/// ambiguous (e.g. `git.clone`'s `requestId` correlator or `agent.create`'s
/// widened `provider`/`agentType`/`workspacePath` fields).
fn opt_nonempty_str(params: &Map<String, Value>, name: &str) -> Option<String> {
    opt_str(params, name).filter(|s| !s.trim().is_empty())
}

/// Optional `gitRootId` param on the `git.*` reads (§5.6 extension,
/// monorepo#2053). Empty/whitespace-only values are treated as absent so a
/// client sending `gitRootId: ""` gets the primary-worktree behavior.
fn opt_git_root_id(params: &Map<String, Value>) -> Option<WorkspaceGitRootId> {
    opt_nonempty_str(params, "gitRootId").map(WorkspaceGitRootId::from)
}

/// Parse the `items` array from `workspace.updateContext` into a
/// `Vec<ContextItem>`. The daemon treats each item as an opaque JSON blob
/// authored by the FE (`ContextItem` union in
/// `packages/cloudlands-fe/src/features/context/types.ts`); the only
/// required field is a non-empty string `id`, and ids must be unique inside
/// a single request (the store keys rows by `(workspaceId, id)`). `items`
/// itself must be an array — absent, non-array, per-item shape errors, and
/// duplicate ids surface as `-32602 Invalid params`.
fn require_context_items(params: &Map<String, Value>) -> Result<Vec<ContextItem>, RpcErr> {
    let raw = params
        .get("items")
        .ok_or_else(|| invalid_params("items is required"))?;
    let arr = raw
        .as_array()
        .ok_or_else(|| invalid_params("items must be an array"))?;
    let mut out = Vec::with_capacity(arr.len());
    let mut seen: std::collections::HashSet<String> =
        std::collections::HashSet::with_capacity(arr.len());
    for (idx, entry) in arr.iter().enumerate() {
        let item: ContextItem = serde_json::from_value(entry.clone())
            .map_err(|e| invalid_params(format!("items[{idx}] is not a valid ContextItem: {e}")))?;
        if item.id.trim().is_empty() {
            return Err(invalid_params(format!(
                "items[{idx}].id must be a non-empty string"
            )));
        }
        if !seen.insert(item.id.clone()) {
            return Err(invalid_params(format!(
                "items[{idx}].id is a duplicate: {:?}",
                item.id
            )));
        }
        out.push(item);
    }
    Ok(out)
}

/// Group a flat list of task↔agent links into the FE-parity
/// `byNoteId → byTaskKey → TaskAgentLink` map (matches
/// `TaskAgentAssociationsState.byNoteId[noteId][taskKey]` so the FE
/// hydration is a mechanical cut-over from
/// `localStorage["task-agent-associations:{wsId}"]`). `TaskAgentLink`'s
/// fields (strings + `i64`) are all trivially serializable — a
/// `serde_json::to_value` failure here would indicate a corrupted process,
/// so an `expect` is preferable to silently emitting a malformed
/// `linksByNoteId` shape.
fn links_by_note_id(links: &[TaskAgentLink]) -> Value {
    let mut by_note: Map<String, Value> = Map::new();
    for link in links {
        let note_id = link.note_id.as_str().to_string();
        let entry = by_note
            .entry(note_id)
            .or_insert_with(|| Value::Object(Map::new()));
        if let Value::Object(inner) = entry {
            let value =
                serde_json::to_value(link).expect("TaskAgentLink is always serializable to JSON");
            inner.insert(link.task_key.clone(), value);
        }
    }
    Value::Object(by_note)
}

/// Optional string-array param (absent/null/non-array → `None`); non-string
/// elements are skipped. Used for the `git.agentCommit` `files` list.
fn opt_str_array(params: &Map<String, Value>, name: &str) -> Option<Vec<String>> {
    params.get(name).and_then(Value::as_array).map(|items| {
        items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect()
    })
}

/// Optional note-id-array param — `opt_str_array` mapped into `NoteId`s. Used
/// for the `task.setRelations` / `task.markAsTask` relation lists.
fn opt_note_id_array(params: &Map<String, Value>, name: &str) -> Option<Vec<NoteId>> {
    opt_str_array(params, name).map(|ids| ids.into_iter().map(NoteId::from).collect())
}

/// Strict optional string-array param: absent/null → `Ok(None)`; an array of
/// strings → `Ok(Some(..))`; anything else (non-array, or an array with a
/// non-string element) → `-32602`. Used for the `git.diffs` `paths` set.
fn strict_opt_str_array(
    params: &Map<String, Value>,
    name: &str,
) -> Result<Option<Vec<String>>, RpcErr> {
    let value = match params.get(name) {
        None | Some(Value::Null) => return Ok(None),
        Some(v) => v,
    };
    let items = value
        .as_array()
        .ok_or_else(|| invalid_params(format!("`{name}` must be an array of strings")))?;
    items
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_string)
                .ok_or_else(|| invalid_params(format!("`{name}` must be an array of strings")))
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

/// Build [`ScriptCreateParams`] from `script.create` params: `name`, `command`,
/// and `mode` (`service`|`command`) are required; the rest are optional.
fn parse_script_create(params: &Map<String, Value>) -> Result<ScriptCreateParams, RpcErr> {
    // `remoteAuthor` is daemon-owned (`remoteScripts: 1`), never a param.
    if params.contains_key("remoteAuthor") {
        return Err(invalid_params(
            "remote-script-author-readonly: remoteAuthor is set by the backend",
        ));
    }
    let name = require_str_param(params, "name")?;
    let command = require_str_param(params, "command")?;
    let mode = match require_str_param(params, "mode")?.as_str() {
        "service" => ScriptMode::Service,
        "command" => ScriptMode::Command,
        other => {
            return Err(invalid_params(format!(
                "Invalid mode: {other} (expected \"service\" or \"command\")"
            )))
        }
    };
    Ok(ScriptCreateParams {
        purpose: params
            .get("purpose")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|e| invalid_params(format!("Invalid purpose: {e}")))?,
        name,
        command,
        mode,
        cwd: opt_str(params, "cwd"),
        env: opt_string_map(params, "env"),
        category: opt_str(params, "category"),
        auto_start: opt_bool(params, "autoStart"),
        script_id: opt_str(params, "scriptId"),
    })
}

/// Optional boolean param (absent/null/non-bool → `None`).
fn opt_bool(params: &Map<String, Value>, name: &str) -> Option<bool> {
    params.get(name).and_then(Value::as_bool)
}

/// Like [`opt_bool`] but strict: absent/null → `None`, a real bool →
/// `Some(..)`, anything else → `-32602`. Used where silently dropping a
/// non-boolean would change a persisted flag's default (e.g. `agent.create`'s
/// `nameExplicitlySet`).
fn opt_bool_strict(params: &Map<String, Value>, name: &str) -> Result<Option<bool>, RpcErr> {
    match params.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(invalid_params(format!("{name} must be a boolean"))),
    }
}

/// Stricter than [`opt_bool_strict`]: only an ABSENT key is `None`; a
/// supplied `null` or any other non-boolean is `-32602`. Used for
/// `includeRetired` (PROTOCOL §5.1), where only omission means `false`.
fn opt_bool_if_present(params: &Map<String, Value>, name: &str) -> Result<Option<bool>, RpcErr> {
    match params.get(name) {
        None => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(invalid_params(format!("{name} must be a boolean"))),
    }
}

/// Like [`opt_str`] but strict: absent/null → `None`, a string →
/// `Some(..)`, anything else → `-32602`. Used where silently dropping a
/// non-string would change semantics (e.g. an attachment `idempotencyKey`,
/// whose absence means "not idempotent").
fn opt_str_strict(params: &Map<String, Value>, name: &str) -> Result<Option<String>, RpcErr> {
    match params.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(invalid_params(format!("{name} must be a string"))),
    }
}

/// Optional string→string map param (absent/non-object → `None`); non-string
/// values are skipped. Used for the `script.create` `env` overrides.
fn opt_string_map(
    params: &Map<String, Value>,
    name: &str,
) -> Option<std::collections::BTreeMap<String, String>> {
    params.get(name).and_then(Value::as_object).map(|obj| {
        obj.iter()
            .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
            .collect()
    })
}

/// Paging params of a bounded list read (`limit?`, `nextToken?`, §5.1 /
/// §5.5): `limit` must be an integer and `nextToken` a string or `null`
/// (`-32602` otherwise); defaults and range clamping are the service's.
fn list_page_params(params: &Map<String, Value>) -> Result<(Option<i64>, Option<String>), RpcErr> {
    let limit = match params.get("limit") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .ok_or_else(|| invalid_params("limit must be an integer"))?,
        ),
    };
    let next_token = match params.get("nextToken") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return Err(invalid_params("nextToken must be a string")),
    };
    Ok((limit, next_token))
}

/// Optional integer param from a JSON number (absent/non-number → `None`).
/// Used by the `event.*` `limit` / `minutesAgo` knobs, whose defaults are
/// applied in the service layer (`value || default`).
// Whole-valued floats from JSON clients; float→int casts saturate.
#[expect(clippy::cast_possible_truncation)]
fn opt_int(params: &Map<String, Value>, name: &str) -> Option<i64> {
    match params.get(name) {
        Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        _ => None,
    }
}

/// Parse the optional `projection` param on conversation reads (§5.5):
/// absent / `null` and the explicit `"slim"` all select the bounded
/// tool/image projection — slim is the wire default since v8.0, so the
/// unbudgeted full read is unreachable over the wire (full blocks are
/// served per-block by `agent.getMessageBlock`); anything else is `-32602`.
fn parse_projection(
    params: &Map<String, Value>,
) -> Result<Option<intent_core::ConversationProjection>, RpcErr> {
    match params.get("projection") {
        None | Some(Value::Null) => Ok(Some(intent_core::ConversationProjection::Slim)),
        Some(Value::String(s)) if s == "slim" => {
            Ok(Some(intent_core::ConversationProjection::Slim))
        }
        Some(_) => Err(invalid_params("projection must be \"slim\"")),
    }
}

/// The [`RPC_REQUEST_SHAPE_FIELD`] value for one `agent.list` read: which
/// variant the parsed params selected. Flags only — a `parentAgentId`
/// narrowing reads as the literal ` parentAgentId` suffix, never the id;
/// an `orphanedOnly` narrowing as ` orphanedOnly`.
fn agent_list_request_shape(
    scope: Option<&intent_core::AgentListRowScope>,
    include_retired: bool,
    retired_only: bool,
) -> String {
    use intent_core::AgentListRowScope;
    match scope {
        Some(AgentListRowScope::Delegated {
            parent_agent_id: Some(_),
            ..
        }) => "scope=delegated parentAgentId".to_string(),
        Some(AgentListRowScope::Delegated {
            orphaned_only: true,
            ..
        }) => "scope=delegated orphanedOnly".to_string(),
        Some(scope) => format!("scope={}", scope.wire_name()),
        None if retired_only => "retiredOnly".to_string(),
        None if include_retired => "includeRetired".to_string(),
        None => "default".to_string(),
    }
}

/// Parse the optional `agent.list` `scope` + `parentAgentId` +
/// `orphanedOnly` params (§5.5). Absent / `null` / `"all"` is `None` —
/// today's read; `"topLevel"` / `"delegated"` / `"background"` select one
/// bin of the non-retired rows. Any other value (unknown string OR
/// non-string) is `-32602`, never coerced. `parentAgentId` (a canonical
/// `agent-{uuid}`) narrows a `delegated` read to that parent's direct
/// sub-agents and is `-32602` with any other scope, including the default.
/// `orphanedOnly: true` (a boolean, else `-32602`) narrows a `delegated`
/// read the other way, to the workspace's orphaned delegated rows; it is
/// `-32602` with any other scope and `-32602` combined with `parentAgentId`
/// (the two sub-filters are mutually exclusive); `false` reads as absent.
/// A bin scope combined with `includeRetired` / `retiredOnly`
/// (`retired_flag`) is `-32602`: retired sessions are their own bin. Every
/// rejection lands before any read.
fn parse_agent_list_scope(
    params: &Map<String, Value>,
    retired_flag: bool,
) -> Result<Option<intent_core::AgentListRowScope>, RpcErr> {
    use intent_core::AgentListRowScope;
    let parent_agent_id = match params.get("parentAgentId") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => {
            let id = AgentId::from(s.as_str());
            if !id.is_canonical() {
                return Err(invalid_params(
                    "parentAgentId must be a canonical agent-{uuid} id",
                ));
            }
            Some(id)
        }
        Some(_) => {
            return Err(invalid_params(
                "parentAgentId must be a canonical agent-{uuid} id",
            ));
        }
    };
    let orphaned_only = match params.get("orphanedOnly") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid_params("orphanedOnly must be a boolean")),
    };
    let scope = match params.get("scope") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s == "all" => None,
        Some(Value::String(s)) if s == "topLevel" => Some(AgentListRowScope::TopLevel),
        Some(Value::String(s)) if s == "delegated" => Some(AgentListRowScope::Delegated {
            parent_agent_id: parent_agent_id.clone(),
            orphaned_only,
        }),
        Some(Value::String(s)) if s == "background" => Some(AgentListRowScope::Background),
        Some(_) => {
            return Err(invalid_params(
                "scope must be \"all\", \"topLevel\", \"delegated\" or \"background\"",
            ));
        }
    };
    if let Some(scope) = &scope {
        if retired_flag {
            return Err(invalid_params(format!(
                "scope \"{}\" cannot be combined with includeRetired or retiredOnly: retired sessions are their own bin",
                scope.wire_name()
            )));
        }
    }
    if parent_agent_id.is_some() && !matches!(scope, Some(AgentListRowScope::Delegated { .. })) {
        return Err(invalid_params("parentAgentId requires scope \"delegated\""));
    }
    if orphaned_only {
        if !matches!(scope, Some(AgentListRowScope::Delegated { .. })) {
            return Err(invalid_params("orphanedOnly requires scope \"delegated\""));
        }
        if parent_agent_id.is_some() {
            return Err(invalid_params(
                "orphanedOnly cannot be combined with parentAgentId: an orphan's direct children are pulled by parent",
            ));
        }
    }
    Ok(scope)
}

/// Parse the optional `projection` param on `note.list` (§5.2): absent /
/// `null` / `"full"` mean full rows (`None` — byte-identical to before, so
/// existing clients are unaffected), `"slim"` selects the bounded listing
/// rows (`content` → `contentPreview` + `contentLength`), anything else is
/// `-32602`. Unlike the conversation reads above, full stays the default —
/// consumers (iOS) still read `content` off list rows (monorepo#3573).
fn parse_note_list_projection(
    params: &Map<String, Value>,
) -> Result<Option<intent_core::NoteListProjection>, RpcErr> {
    match params.get("projection") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s == "full" => Ok(None),
        Some(Value::String(s)) if s == "slim" => Ok(Some(intent_core::NoteListProjection::Slim)),
        Some(_) => Err(invalid_params("projection must be \"slim\" or \"full\"")),
    }
}

/// Optional terminal dimension (`cols`/`rows`) clamped into `u16`, defaulting
/// when absent/non-numeric (mirrors the ancestor's `value || default`).
fn opt_dim(params: &Map<String, Value>, name: &str, default: u16) -> u16 {
    match opt_int(params, name) {
        Some(n) if n > 0 => u16::try_from(n).unwrap_or(default),
        _ => default,
    }
}

/// Normalize a `tags` param (array or comma string) into trimmed, non-empty
/// entries, mirroring the TS `normalizeTags`.
fn opt_tags(params: &Map<String, Value>, name: &str) -> Option<Vec<String>> {
    match params.get(name) {
        Some(Value::Array(items)) => Some(
            items
                .iter()
                .filter_map(Value::as_str)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
        ),
        Some(Value::String(s)) => Some(
            s.split(',')
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
                .collect(),
        ),
        _ => None,
    }
}

/// `confirmReplacement` accepts a boolean or the string `"true"` (TS parity).
fn parse_confirm(params: &Map<String, Value>) -> bool {
    match params.get("confirmReplacement") {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s == "true",
        _ => false,
    }
}

/// Parse the §5.5 paginated-read page params into `(limit, continuation_token)`.
/// The canonical form nests them under `page` ({ continuationToken, limit });
/// for parity with the other paginated reads we fall back to top-level `limit`
/// and `nextToken` when no `page` object is present.
// Whole-valued floats from JSON clients; float→int casts saturate.
#[expect(clippy::cast_possible_truncation)]
fn parse_page_params(params: &Map<String, Value>) -> (Option<i64>, Option<String>) {
    if let Some(Value::Object(page)) = params.get("page") {
        let limit = page
            .get("limit")
            .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)));
        let token = page
            .get("continuationToken")
            .and_then(Value::as_str)
            .map(str::to_string);
        return (limit, token);
    }
    (opt_int(params, "limit"), opt_str(params, "nextToken"))
}

/// Parse a boolean flag param: a real bool, or the string `"true"`.
fn parse_bool(params: &Map<String, Value>, name: &str) -> bool {
    match params.get(name) {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s == "true",
        _ => false,
    }
}

/// Normalize `task.markAsTask` `acceptanceCriteria`: a string array as-is, a
/// JSON-array string parsed, or any other string wrapped as a single entry
/// (mirrors the TS `Array.isArray ? … : JSON.parse(…) ?? [value]` branch).
fn normalize_acceptance_criteria(params: &Map<String, Value>) -> Vec<String> {
    match params.get("acceptanceCriteria") {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        Some(Value::String(s)) => match serde_json::from_str::<Vec<String>>(s) {
            Ok(v) => v,
            Err(_) => vec![s.clone()],
        },
        _ => Vec::new(),
    }
}

/// Loosely parse an integer from a JSON number or leading-int string
/// (`parseInt`-like), returning `None` when no integer is present.
// Whole-valued floats from JSON clients; float→int casts saturate.
#[expect(clippy::cast_possible_truncation)]
fn parse_int_loose(value: Option<&Value>) -> Option<i64> {
    match value {
        Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Some(Value::String(s)) => parse_leading_int(s),
        _ => None,
    }
}

fn parse_leading_int(s: &str) -> Option<i64> {
    let t = s.trim_start();
    let bytes = t.as_bytes();
    let mut i = 0;
    if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
        i += 1;
    }
    let digit_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == digit_start {
        return None;
    }
    t[..i].parse::<i64>().ok()
}

/// Serialize a typed result into a JSON-RPC `result` value.
fn to_result_value<T: serde::Serialize>(value: &T) -> Result<Value, RpcErr> {
    serde_json::to_value(value)
        .map_err(|e| domain_to_rpc(Error::Internal(format!("serialize result failed: {e}"))))
}

/// Extract a required `workspaceId` string param, or `-32602` with the exact
/// message the TS handler emits via `requireParam` (PROTOCOL §5.1).
fn require_workspace_id(params: &Map<String, Value>) -> Result<WorkspaceId, RpcErr> {
    match params.get("workspaceId").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => Ok(WorkspaceId::from(s)),
        _ => Err(invalid_params("Missing required parameter: workspaceId")),
    }
}

/// Map a domain [`Error`] for `workspace.*` methods: a missing workspace surfaces
/// as `-32602 "Workspace not found"`, matching the TS handler (PROTOCOL §5.1).
fn workspace_err(e: Error) -> RpcErr {
    match e {
        Error::NotFound(_) => not_found("Workspace not found"),
        other => domain_to_rpc(other),
    }
}

/// Serialize a success envelope. `result` is always a JSON object (§3.2).
fn success_frame(id: &Value, result: &Value) -> EncodedEnvelope {
    let resp = json!({ "jsonrpc": "2.0", "result": result, "id": id });
    serialize_envelope(&resp)
}

/// Serialize an error envelope, optionally carrying `data`.
fn error_frame(id: &Value, code: i32, message: &str, data: Option<Value>) -> EncodedEnvelope {
    let mut err = Map::new();
    err.insert("code".to_string(), json!(code));
    err.insert("message".to_string(), json!(message));
    if let Some(d) = data {
        err.insert("data".to_string(), d);
    }
    let resp = json!({ "jsonrpc": "2.0", "error": Value::Object(err), "id": id });
    serialize_envelope(&resp)
}

fn error_string(id: &Value, code: i32, message: &str, data: Option<Value>) -> String {
    error_frame(id, code, message, data).frame
}

/// Replace a serialized response that exceeds
/// [`crate::MAX_OUTBOUND_MESSAGE_BYTES`] with an [`OVERSIZED_RESPONSE`] error
/// echoing the request id, so the client fails fast instead of hitting its
/// RPC timeout on a silently dropped frame. The writer-task cap remains as a
/// last-resort backstop for non-response frames (subscription pushes/events).
fn oversized_response_frame(
    id: &Value,
    method: &str,
    response_bytes: usize,
    max_response_bytes: usize,
) -> EncodedEnvelope {
    tracing::error!(
        method,
        response_bytes,
        limit = max_response_bytes,
        "oversized JSON-RPC response replaced with error"
    );
    error_frame(
        id,
        OVERSIZED_RESPONSE,
        &format!(
            "response for {method} exceeds maximum outbound frame size: {response_bytes} bytes > {max_response_bytes} bytes"
        ),
        Some(json!({
            "code": "oversized-response",
            "method": method,
            "responseBytes": response_bytes,
            "limit": max_response_bytes,
        })),
    )
}

struct EncodedEnvelope {
    frame: String,
    encode_failed: bool,
}

fn serialize_envelope(value: &impl Serialize) -> EncodedEnvelope {
    match serde_json::to_string(value) {
        Ok(frame) => EncodedEnvelope {
            frame,
            encode_failed: false,
        },
        Err(_) => EncodedEnvelope {
            frame: internal_fallback(),
            encode_failed: true,
        },
    }
}

/// Last-resort response if serialization itself fails (should never happen).
fn internal_fallback() -> String {
    r#"{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":null}"#.to_string()
}

#[cfg(test)]
mod response_profile_tests {
    use super::*;
    use serde::ser::Error as _;

    struct FailingSerialize;

    impl Serialize for FailingSerialize {
        fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            Err(S::Error::custom("intentional test failure"))
        }
    }

    #[test]
    fn serialization_failure_returns_profiled_fallback() {
        let encoded = serialize_envelope(&FailingSerialize);
        assert!(encoded.encode_failed);
        assert_eq!(encoded.frame, internal_fallback());
    }

    #[test]
    fn response_metrics_cover_success_error_replacement_and_notification() {
        let success = encode_dispatch_result(
            &json!(1),
            "workspace.list",
            false,
            Ok(json!({ "workspaces": [] })),
            usize::MAX,
        );
        assert_eq!(
            success.response_bytes,
            success.frame.as_ref().unwrap().len()
        );
        assert!(!success.oversized_replacement);
        assert!(!success.encode_failed);

        let error = encode_dispatch_result(
            &json!(2),
            "workspace.get",
            false,
            Err(invalid_params("bad params")),
            usize::MAX,
        );
        assert_eq!(error.response_bytes, error.frame.as_ref().unwrap().len());
        assert_eq!(
            serde_json::from_str::<Value>(error.frame.as_ref().unwrap()).unwrap()["error"]["code"],
            INVALID_PARAMS
        );

        let oversized = encode_dispatch_result(
            &json!(3),
            "note.list",
            false,
            Ok(json!({ "content": "x".repeat(256) })),
            64,
        );
        assert!(oversized.response_bytes > 64);
        assert!(oversized.oversized_replacement);
        assert_eq!(
            serde_json::from_str::<Value>(oversized.frame.as_ref().unwrap()).unwrap()["error"]
                ["code"],
            OVERSIZED_RESPONSE
        );

        let notification = encode_dispatch_result(
            &Value::Null,
            "workspace.list",
            true,
            Ok(json!({ "workspaces": [] })),
            usize::MAX,
        );
        assert!(notification.frame.is_none());
        assert_eq!(notification.response_bytes, 0);
        assert!(!notification.oversized_replacement);
        assert!(!notification.encode_failed);
    }

    #[test]
    fn tenant_object_storage_errors_encode_documented_wire_codes() {
        let quota = domain_to_rpc(Error::StorageQuota {
            current: 15,
            max: 20,
        });
        assert_eq!(quota.code, -32602);
        assert_eq!(
            quota.data,
            Some(json!({
                "code": "storage-quota",
                "limit": "bytes",
                "current": 15,
                "max": 20,
            }))
        );

        let busy = domain_to_rpc(Error::StorageBusy("staging budget full".into()));
        assert_eq!(busy.code, -32603);
        assert_eq!(
            busy.data,
            Some(json!({
                "code": "storage-busy",
                "retryable": true,
            }))
        );

        let unavail = domain_to_rpc(Error::StorageUnavailable("s3 unreachable".into()));
        assert_eq!(unavail.code, -32603);
        assert_eq!(
            unavail.data,
            Some(json!({
                "code": "storage-unavailable",
                "retryable": true,
            }))
        );
    }
}

#[cfg(all(test, debug_assertions))]
pub(crate) fn dispatch_future_size(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> usize {
    std::mem::size_of_val(&dispatch(api, method, params))
}

#[cfg(all(test, debug_assertions))]
pub(crate) fn gated_dispatch_future_size(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
    scoped: bool,
) -> usize {
    std::mem::size_of_val(&gated_dispatch(api, method, params, scoped))
}

mod catalog_lists;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod blank_model_tests;

#[cfg(test)]
mod goal_tests;

#[cfg(test)]
mod dispatch_stack_tests;

mod bounded_read;
pub use bounded_read::REFUSE_OVER_CAP_WITHOUT_MAX_BYTES;
