//! Agent secret requests (PROTOCOL §5.56).
//!
//! A top-level agent asks the user for a secret with `ws.secret.request`; the
//! user answers through a masked card that calls `secret.provide` straight to
//! the daemon, so the value never enters the transcript or the model. The
//! value then reaches only that agent's `ws.host.exec` calls through
//! `secretEnv`, with exact matches redacted from their output.
//!
//! **Memory only.** [`SecretVault`] is the single owner of every value and
//! pending request. No value is persisted, logged or put into an event:
//! values live in [`Zeroizing`] buffers and are wiped when dropped (forget,
//! agent delete/retire, workspace archive/delete, daemon restart). Only the
//! answer outcome (`requestId -> "provided" | "declined"`) is persisted, in
//! the agent's `secretRequestResolutions` session metadata.
//!
//! **Owned by the requesting agent.** Entries are keyed by
//! `(workspaceId, agentId)`; another agent — including the owner's own
//! sub-agents — can neither list nor use them, and gets the same
//! `secret-unavailable` error as for a secret that was never provided.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

use intent_core::{AgentId, Error, MessageOrigin, Result, WorkspaceApi, WorkspaceId};
use serde_json::{json, Map, Value};
use zeroize::{Zeroize, Zeroizing};

use crate::feature_ports::{MachineSecretAnswer, MachineSecretOp};
use crate::Services;

/// Most pending (unanswered) requests one agent may hold.
pub(crate) const MAX_PENDING_PER_AGENT: usize = 8;
/// Largest accepted secret value, in UTF-8 bytes.
pub(crate) const MAX_VALUE_BYTES: usize = 16 * 1024;
/// Longest accepted request reason, in characters.
pub(crate) const MAX_REASON_CHARS: usize = 500;
/// Longest accepted secret name.
const MAX_NAME_LEN: usize = 64;
/// Most `secretEnv` entries one `ws.host.exec` call may name.
const MAX_SECRET_ENV_ENTRIES: usize = 32;
/// Answered outcomes remembered per agent for `secret.list` (oldest dropped).
const MAX_ANSWERED_PER_AGENT: usize = 32;
/// Retention cap on the persisted `secretRequestResolutions` map (oldest
/// evicted on insert), bounding the session metadata and `agent.get`.
pub(crate) const MAX_SECRET_REQUEST_RESOLUTIONS: usize = 100;

/// `messageMetadata.type` of the provided notice.
pub(crate) const SECRET_PROVIDED_METADATA_TYPE: &str = "secret_provided";
/// `messageMetadata.type` of the declined notice.
pub(crate) const SECRET_DECLINED_METADATA_TYPE: &str = "secret_declined";

/// `error.data.code` for an unknown, answered, lost or foreign request.
pub(crate) const CODE_REQUEST_UNKNOWN: &str = "secret-request-unknown";
/// `error.data.code` for malformed input.
pub(crate) const CODE_INVALID_PARAMS: &str = "invalid-params";
/// `error.data.code` when a remote agent's machine did not take the value.
pub(crate) const CODE_DELIVERY_FAILED: &str = "secret-delivery-failed";
/// `secretsUnavailable` when a remote agent's machine cannot be asked.
const MACHINE_OFFLINE: &str = "machine-offline";
/// Prefix and code of the agent-facing missing-secret error.
pub const CODE_UNAVAILABLE: &str = "secret-unavailable";

/// Validate a secret name: 1–64 characters of `A`–`Z`, `0`–`9` and `_`,
/// starting with a letter. Never trimmed or case-folded.
///
/// # Errors
///
/// The agent-facing message for an invalid name.
pub fn validate_secret_name(name: &str) -> std::result::Result<(), String> {
    let mut chars = name.chars();
    let valid = name.len() <= MAX_NAME_LEN
        && chars.next().is_some_and(|c| c.is_ascii_uppercase())
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(format!(
            "invalid secret name {name:?}: use 1-{MAX_NAME_LEN} characters of A-Z, 0-9 and _, starting with a letter (for example OPENROUTER_API_KEY)"
        ))
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::SecretRequest {
        code: CODE_INVALID_PARAMS,
        message: message.into(),
    }
}

fn unknown_request(request_id: &str) -> Error {
    Error::SecretRequest {
        code: CODE_REQUEST_UNKNOWN,
        message: format!(
            "secret request {request_id} is not pending: it was already answered, or it was lost when Intent restarted. Ask the agent to request the secret again."
        ),
    }
}

/// The agent-facing error for a secret this agent does not hold. Identical
/// whether the secret was never provided, forgotten, lost on restart, or
/// belongs to another agent.
#[must_use]
pub fn unavailable(name: &str) -> Error {
    Error::SecretRequest {
        code: CODE_UNAVAILABLE,
        message: format!(
            "{CODE_UNAVAILABLE}: secret {name} is not available to this agent. Secrets are held in memory and are lost when Intent restarts. Call ws.secret.request({{ name: \"{name}\", reason }}) and end your turn."
        ),
    }
}

/// How a request was answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Provided,
    Declined,
}

impl Outcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Provided => "provided",
            Self::Declined => "declined",
        }
    }
}

struct Pending {
    request_id: String,
    name: String,
    /// Whether the request's card has reached a persisted assistant message
    /// (the turn-end drain). Only surfaced requests make the workspace need
    /// the user: a card dropped with a cancelled turn never strands it.
    surfaced: bool,
}

struct Answered {
    request_id: String,
    name: String,
    outcome: Outcome,
}

#[derive(Default)]
struct AgentEntry {
    values: BTreeMap<String, Zeroizing<String>>,
    pending: Vec<Pending>,
    answered: VecDeque<Answered>,
}

impl AgentEntry {
    fn is_empty(&self) -> bool {
        self.values.is_empty() && self.pending.is_empty() && self.answered.is_empty()
    }
}

type Key = (WorkspaceId, AgentId);

#[derive(Default)]
struct VaultState {
    agents: HashMap<Key, AgentEntry>,
    /// Pending request id → owner, for `secret.provide` / `secret.dismiss`.
    requests: HashMap<String, Key>,
}

/// Result of [`SecretVault::request`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RequestTicket {
    pub(crate) request_id: String,
    /// `false` when an existing pending request for the same name was reused
    /// (no new card should be shown).
    pub(crate) created: bool,
}

/// Why [`SecretVault::request`] refused.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RequestRefusal {
    TooManyPending,
}

/// The owner of an answered request.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Answer {
    pub(crate) agent_id: AgentId,
    pub(crate) name: String,
}

/// Names-only view of one agent's vault entry.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Listing {
    pub(crate) secrets: Vec<String>,
    pub(crate) pending: Vec<(String, String)>,
    pub(crate) answered: Vec<(String, String, Outcome)>,
}

impl Listing {
    pub(crate) fn to_json(&self) -> Value {
        json!({
            "secrets": self.secrets.iter().map(|name| json!({ "name": name })).collect::<Vec<_>>(),
            "pendingRequests": self
                .pending
                .iter()
                .map(|(request_id, name)| json!({ "requestId": request_id, "name": name }))
                .collect::<Vec<_>>(),
            "answeredRequests": self
                .answered
                .iter()
                .map(|(request_id, name, outcome)| {
                    json!({ "requestId": request_id, "name": name, "outcome": outcome.as_str() })
                })
                .collect::<Vec<_>>(),
        })
    }
}

/// A pending request taken out by [`SecretVault::claim`].
pub(crate) struct Claim {
    key: Key,
    pending: Pending,
}

/// In-memory store of agent-owned secrets and pending requests.
#[derive(Default)]
pub(crate) struct SecretVault {
    state: Mutex<VaultState>,
}

fn mint_request_id() -> String {
    let hex = uuid::Uuid::new_v4().simple().to_string();
    format!("sec-{}", &hex[..16])
}

impl SecretVault {
    fn lock(&self) -> MutexGuard<'_, VaultState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Record a pending request for `name`, or reuse the agent's existing
    /// pending request for the same name. The name must already be valid.
    pub(crate) fn request(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        name: &str,
    ) -> std::result::Result<RequestTicket, RequestRefusal> {
        let mut state = self.lock();
        let key = (workspace_id.clone(), agent_id.clone());
        let entry = state.agents.entry(key.clone()).or_default();
        if let Some(existing) = entry.pending.iter().find(|p| p.name == name) {
            return Ok(RequestTicket {
                request_id: existing.request_id.clone(),
                created: false,
            });
        }
        if entry.pending.len() >= MAX_PENDING_PER_AGENT {
            return Err(RequestRefusal::TooManyPending);
        }
        let request_id = mint_request_id();
        entry.pending.push(Pending {
            request_id: request_id.clone(),
            name: name.to_string(),
            surfaced: false,
        });
        state.requests.insert(request_id.clone(), key);
        Ok(RequestTicket {
            request_id,
            created: true,
        })
    }

    /// Whether the agent has any pending (unanswered) request. Memory only,
    /// so a restart ends the pending state with the requests themselves.
    pub(crate) fn has_pending(&self, workspace_id: &WorkspaceId, agent_id: &AgentId) -> bool {
        self.lock()
            .agents
            .get(&(workspace_id.clone(), agent_id.clone()))
            .is_some_and(|entry| !entry.pending.is_empty())
    }

    /// Mark the agent's pending requests named in `request_ids` as surfaced
    /// (their card was persisted). Returns whether anything changed.
    pub(crate) fn mark_surfaced(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        request_ids: &[String],
    ) -> bool {
        if request_ids.is_empty() {
            return false;
        }
        let mut state = self.lock();
        let Some(entry) = state
            .agents
            .get_mut(&(workspace_id.clone(), agent_id.clone()))
        else {
            return false;
        };
        let mut changed = false;
        for pending in &mut entry.pending {
            if !pending.surfaced && request_ids.contains(&pending.request_id) {
                pending.surfaced = true;
                changed = true;
            }
        }
        changed
    }

    /// The agents in `workspace_id` with at least one surfaced pending
    /// request — one lock for a whole workspace's attention derivation.
    pub(crate) fn agents_awaiting_user(
        &self,
        workspace_id: &WorkspaceId,
    ) -> std::collections::HashSet<AgentId> {
        self.lock()
            .agents
            .iter()
            .filter(|(key, entry)| {
                &key.0 == workspace_id && entry.pending.iter().any(|p| p.surfaced)
            })
            .map(|(key, _)| key.1.clone())
            .collect()
    }

    /// The owner of a pending request in `workspace_id`, without answering it.
    pub(crate) fn pending_owner(
        &self,
        workspace_id: &WorkspaceId,
        request_id: &str,
    ) -> Option<Answer> {
        let state = self.lock();
        let key = state.requests.get(request_id)?;
        if &key.0 != workspace_id {
            return None;
        }
        let entry = state.agents.get(key)?;
        let pending = entry.pending.iter().find(|p| p.request_id == request_id)?;
        Some(Answer {
            agent_id: key.1.clone(),
            name: pending.name.clone(),
        })
    }

    /// Answer a pending request exactly once. `value` is stored for
    /// [`Outcome::Provided`]. A request from another workspace, or one that
    /// is no longer pending, returns `None` and changes nothing.
    pub(crate) fn answer(
        &self,
        workspace_id: &WorkspaceId,
        request_id: &str,
        outcome: Outcome,
        value: Option<Zeroizing<String>>,
    ) -> Option<Answer> {
        let mut state = self.lock();
        let key = state.requests.get(request_id)?.clone();
        if key.0 != *workspace_id {
            return None;
        }
        state.requests.remove(request_id);
        let entry = state.agents.get_mut(&key)?;
        let index = entry
            .pending
            .iter()
            .position(|p| p.request_id == request_id)?;
        let pending = entry.pending.remove(index);
        if let (Outcome::Provided, Some(value)) = (outcome, value) {
            entry.values.insert(pending.name.clone(), value);
        }
        if entry.answered.len() >= MAX_ANSWERED_PER_AGENT {
            entry.answered.pop_front();
        }
        entry.answered.push_back(Answered {
            request_id: pending.request_id,
            name: pending.name.clone(),
            outcome,
        });
        Some(Answer {
            agent_id: key.1,
            name: pending.name,
        })
    }

    /// Take a pending request out while its value travels to the agent's
    /// machine: no other answer can take it meanwhile. [`Self::release`]
    /// puts it back, [`Self::settle`] records it answered.
    pub(crate) fn claim(&self, workspace_id: &WorkspaceId, request_id: &str) -> Option<Claim> {
        let mut state = self.lock();
        let key = state.requests.get(request_id)?.clone();
        if key.0 != *workspace_id {
            return None;
        }
        let entry = state.agents.get_mut(&key)?;
        let index = entry
            .pending
            .iter()
            .position(|p| p.request_id == request_id)?;
        let pending = entry.pending.remove(index);
        state.requests.remove(request_id);
        Some(Claim { key, pending })
    }

    /// Put a claimed request back as pending (its value did not arrive).
    /// Returns `false`, changing nothing, when the agent's entry was
    /// cleared meanwhile (agent deleted or retired, workspace archived or
    /// deleted).
    pub(crate) fn release(&self, claim: Claim) -> bool {
        let mut state = self.lock();
        let Some(entry) = state.agents.get_mut(&claim.key) else {
            return false;
        };
        let request_id = claim.pending.request_id.clone();
        entry.pending.push(claim.pending);
        state.requests.insert(request_id, claim.key);
        true
    }

    /// Record a claimed request as answered with `outcome`; no value is
    /// kept. `None`, changing nothing, when the agent's entry was cleared
    /// meanwhile.
    pub(crate) fn settle(&self, claim: Claim, outcome: Outcome) -> Option<Answer> {
        let mut state = self.lock();
        let entry = state.agents.get_mut(&claim.key)?;
        if entry.answered.len() >= MAX_ANSWERED_PER_AGENT {
            entry.answered.pop_front();
        }
        entry.answered.push_back(Answered {
            request_id: claim.pending.request_id,
            name: claim.pending.name.clone(),
            outcome,
        });
        Some(Answer {
            agent_id: claim.key.1,
            name: claim.pending.name,
        })
    }

    /// Names-only listing of one agent's entry.
    pub(crate) fn list(&self, workspace_id: &WorkspaceId, agent_id: &AgentId) -> Listing {
        let state = self.lock();
        let Some(entry) = state.agents.get(&(workspace_id.clone(), agent_id.clone())) else {
            return Listing::default();
        };
        Listing {
            secrets: entry.values.keys().cloned().collect(),
            pending: entry
                .pending
                .iter()
                .map(|p| (p.request_id.clone(), p.name.clone()))
                .collect(),
            answered: entry
                .answered
                .iter()
                .map(|a| (a.request_id.clone(), a.name.clone(), a.outcome))
                .collect(),
        }
    }

    /// Drop one held secret. Returns whether it existed.
    pub(crate) fn forget(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        name: &str,
    ) -> bool {
        let mut state = self.lock();
        let key = (workspace_id.clone(), agent_id.clone());
        let Some(entry) = state.agents.get_mut(&key) else {
            return false;
        };
        let forgotten = entry.values.remove(name).is_some();
        if entry.is_empty() {
            state.agents.remove(&key);
        }
        forgotten
    }

    /// Resolve every named secret for the agent, or report the first missing
    /// name. Returned values are copies in wiping buffers.
    pub(crate) fn resolve(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        names: &[&str],
    ) -> std::result::Result<Vec<(String, Zeroizing<String>)>, String> {
        let state = self.lock();
        let entry = state.agents.get(&(workspace_id.clone(), agent_id.clone()));
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            match entry.and_then(|e| e.values.get(*name)) {
                Some(value) => out.push(((*name).to_string(), value.clone())),
                None => return Err((*name).to_string()),
            }
        }
        Ok(out)
    }

    /// Drop everything one agent holds, in every workspace.
    pub(crate) fn clear_agent(&self, agent_id: &AgentId) {
        let mut state = self.lock();
        state.agents.retain(|key, _| &key.1 != agent_id);
        state.requests.retain(|_, key| &key.1 != agent_id);
    }

    /// Drop everything held in one workspace.
    pub(crate) fn clear_workspace(&self, workspace_id: &WorkspaceId) {
        let mut state = self.lock();
        state.agents.retain(|key, _| &key.0 != workspace_id);
        state.requests.retain(|_, key| &key.0 != workspace_id);
    }
}

/// The `requestId`s of the secret-request resource blocks in a message's
/// content-block array, in block order. Malformed blocks are skipped.
pub(crate) fn secret_request_ids(content: &Value) -> Vec<String> {
    content
        .as_array()
        .map_or_else(Vec::new, |blocks| secret_request_ids_in(blocks))
}

/// [`secret_request_ids`] over an already-borrowed block slice (the turn-end
/// persist holds the blocks before wrapping them).
pub(crate) fn secret_request_ids_in(blocks: &[Value]) -> Vec<String> {
    blocks
        .iter()
        .filter(|block| {
            block.get("type").and_then(Value::as_str) == Some("resource")
                && block.pointer("/resource/mimeType").and_then(Value::as_str)
                    == Some(intent_acp::mcp_server::SECRET_REQUEST_RESOURCE_MIME_TYPE)
        })
        .filter_map(|block| {
            let text = block.pointer("/resource/text").and_then(Value::as_str)?;
            let payload: Value = serde_json::from_str(text).ok()?;
            payload
                .get("requestId")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .collect()
}

/// Replace every exact occurrence of a secret value with `[secret:NAME]` in
/// one left-to-right pass. At each position the **longest** matching value
/// wins, and replaced text is never scanned again, so a value containing
/// another is hidden whole. Empty values are ignored.
pub(crate) fn redact(text: &str, secrets: &[(String, Zeroizing<String>)]) -> String {
    let (names, values): (Vec<&str>, Vec<&str>) = secrets
        .iter()
        .filter(|(_, value)| !value.is_empty())
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .unzip();
    if values.is_empty() {
        return text.to_string();
    }
    // Leftmost-longest, non-overlapping: at each position the longest value
    // wins and replaced text is never rescanned — one linear pass.
    let Ok(matcher) = aho_corasick::AhoCorasick::builder()
        .match_kind(aho_corasick::MatchKind::LeftmostLongest)
        .build(&values)
    else {
        // Unreachable for these bounded inputs; fail closed rather than
        // return unredacted output.
        return "[secret output withheld: redaction unavailable]".to_string();
    };
    let mut out = String::with_capacity(text.len());
    let mut last = 0;
    for found in matcher.find_iter(text) {
        out.push_str(&text[last..found.start()]);
        out.push_str("[secret:");
        out.push_str(names[found.pattern().as_usize()]);
        out.push(']');
        last = found.end();
    }
    out.push_str(&text[last..]);
    out
}

/// Resolved per-run secrets for one command-mode script execution: environment
/// variables to overlay last on the child process and a streaming PTY output
/// filter that redacts exact secret byte sequences before scrollback, on-disk
/// logs, or bus events observe them.
pub struct ScriptSecretRun {
    /// `(env_var_name, secret_value)` pairs overlaid last on the child env.
    pub env: Vec<(String, Zeroizing<String>)>,
    /// Stateful PTY output redactor applied in the reader thread.
    pub output_filter: intent_pty::OutputFilter,
}

impl std::fmt::Debug for ScriptSecretRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let keys: Vec<&str> = self.env.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("ScriptSecretRun")
            .field("env_keys", &keys)
            .field("output_filter", &self.output_filter)
            .finish()
    }
}

/// Streaming byte redactor matching [`redact`] byte-for-byte across arbitrary
/// chunk boundaries, while flushing non-prefix bytes immediately so live UI
/// output and monitors incur no unnecessary latency.
pub struct StreamingSecretRedactor {
    matcher: Option<aho_corasick::AhoCorasick>,
    fail_closed: bool,
    failed_emitted: bool,
    values: Vec<Zeroizing<Vec<u8>>>,
    placeholders: Vec<Vec<u8>>,
    first_bytes: [bool; 256],
    max_len: usize,
    pending: Zeroizing<Vec<u8>>,
}

/// Byte representations of a secret value that can appear in PTY output:
/// the verbatim bytes, the Unix `ONLCR` expansion (`\n` → `\r\n`), and (when
/// the value contains `\r\n`) LF-normalized and lone-LF→CRLF forms.
fn pty_secret_variants(raw: &[u8]) -> Vec<Zeroizing<Vec<u8>>> {
    let mut out = vec![Zeroizing::new(raw.to_vec())];
    if !raw.contains(&b'\n') {
        return out;
    }
    let mut onlcr = Vec::with_capacity(raw.len() + 8);
    for &b in raw {
        if b == b'\n' {
            onlcr.push(b'\r');
        }
        onlcr.push(b);
    }
    if !out.iter().any(|v| v.as_slice() == onlcr.as_slice()) {
        out.push(Zeroizing::new(onlcr));
    }
    if raw.windows(2).any(|w| w == b"\r\n") {
        let mut lf = Vec::with_capacity(raw.len());
        let mut i = 0;
        while i < raw.len() {
            if raw[i] == b'\r' && raw.get(i + 1) == Some(&b'\n') {
                lf.push(b'\n');
                i += 2;
            } else {
                lf.push(raw[i]);
                i += 1;
            }
        }
        if !out.iter().any(|v| v.as_slice() == lf.as_slice()) {
            out.push(Zeroizing::new(lf));
        }
        let mut crlf = Vec::with_capacity(raw.len() + 8);
        for (idx, &b) in raw.iter().enumerate() {
            if b == b'\n' && (idx == 0 || raw[idx - 1] != b'\r') {
                crlf.push(b'\r');
            }
            crlf.push(b);
        }
        if !out.iter().any(|v| v.as_slice() == crlf.as_slice()) {
            out.push(Zeroizing::new(crlf));
        }
    }
    out
}

impl StreamingSecretRedactor {
    /// Build a streaming redactor from `(secret_name, secret_value)` pairs.
    #[must_use]
    pub fn new(secrets: Vec<(String, Zeroizing<String>)>) -> Self {
        let mut values = Vec::new();
        let mut placeholders = Vec::new();
        let mut first_bytes = [false; 256];
        let mut max_len = 0usize;
        for (name, value) in secrets {
            let bytes = value.as_bytes();
            if bytes.is_empty() {
                continue;
            }
            let placeholder = format!("[secret:{name}]").into_bytes();
            for variant in pty_secret_variants(bytes) {
                first_bytes[variant[0] as usize] = true;
                max_len = max_len.max(variant.len());
                values.push(variant);
                placeholders.push(placeholder.clone());
            }
        }
        if values.is_empty() {
            return Self {
                matcher: None,
                fail_closed: false,
                failed_emitted: false,
                values,
                placeholders,
                first_bytes,
                max_len: 0,
                pending: Zeroizing::new(Vec::new()),
            };
        }
        let patterns: Vec<&[u8]> = values.iter().map(|v| v.as_slice()).collect();
        match aho_corasick::AhoCorasick::builder()
            .match_kind(aho_corasick::MatchKind::LeftmostLongest)
            .build(&patterns)
        {
            Ok(matcher) => Self {
                matcher: Some(matcher),
                fail_closed: false,
                failed_emitted: false,
                values,
                placeholders,
                first_bytes,
                max_len,
                pending: Zeroizing::new(Vec::new()),
            },
            Err(_) => Self {
                matcher: None,
                fail_closed: true,
                failed_emitted: false,
                values,
                placeholders,
                first_bytes,
                max_len,
                pending: Zeroizing::new(Vec::new()),
            },
        }
    }

    /// Earliest index in `cursor..pending.len()` whose suffix is a strict
    /// prefix of at least one secret value, or `pending.len()` if none.
    /// No future byte can start or extend a match at any position `< result`.
    fn hold_from(&self, cursor: usize) -> usize {
        let len = self.pending.len();
        let start_min = cursor.max(len.saturating_sub(self.max_len.saturating_sub(1)));
        for pos in start_min..len {
            let first = self.pending[pos];
            if !self.first_bytes[first as usize] {
                continue;
            }
            let suffix = &self.pending[pos..];
            if self
                .values
                .iter()
                .any(|v| v.len() > suffix.len() && v.starts_with(suffix))
            {
                return pos;
            }
        }
        len
    }
}

impl intent_pty::OutputTransform for StreamingSecretRedactor {
    fn push(&mut self, bytes: &[u8]) -> Vec<u8> {
        if self.fail_closed {
            if self.failed_emitted || bytes.is_empty() {
                return Vec::new();
            }
            self.failed_emitted = true;
            return b"[secret output withheld: redaction unavailable]".to_vec();
        }
        let Some(matcher) = &self.matcher else {
            return bytes.to_vec();
        };
        if bytes.is_empty() {
            return Vec::new();
        }
        self.pending.extend_from_slice(bytes);
        let mut out = Vec::with_capacity(self.pending.len());
        let mut cursor = 0usize;
        loop {
            let hold = self.hold_from(cursor);
            if cursor >= hold {
                break;
            }
            if let Some(found) = matcher.find(&self.pending[cursor..]) {
                let start = cursor + found.start();
                let end = cursor + found.end();
                if start < hold {
                    out.extend_from_slice(&self.pending[cursor..start]);
                    out.extend_from_slice(&self.placeholders[found.pattern().as_usize()]);
                    cursor = end;
                } else {
                    out.extend_from_slice(&self.pending[cursor..hold]);
                    cursor = hold;
                    break;
                }
            } else {
                out.extend_from_slice(&self.pending[cursor..hold]);
                cursor = hold;
                break;
            }
        }
        if cursor > 0 {
            let remaining = Zeroizing::new(self.pending[cursor..].to_vec());
            self.pending.zeroize();
            self.pending = remaining;
        }
        out
    }

    fn finish(&mut self) -> Vec<u8> {
        if self.fail_closed {
            self.pending.zeroize();
            return Vec::new();
        }
        let Some(matcher) = &self.matcher else {
            return std::mem::take(&mut *self.pending);
        };
        if self.pending.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(self.pending.len());
        let mut last = 0usize;
        for found in matcher.find_iter(&*self.pending) {
            out.extend_from_slice(&self.pending[last..found.start()]);
            out.extend_from_slice(&self.placeholders[found.pattern().as_usize()]);
            last = found.end();
        }
        out.extend_from_slice(&self.pending[last..]);
        self.pending.zeroize();
        out
    }
}

/// Wrap `(secret_name, secret_value)` pairs into an [`intent_pty::OutputFilter`].
#[must_use]
pub fn streaming_output_filter(
    secrets: Vec<(String, Zeroizing<String>)>,
) -> intent_pty::OutputFilter {
    intent_pty::OutputFilter::new(StreamingSecretRedactor::new(secrets))
}

/// `ws.host.exec` with an optional `secretEnv`, on `api`'s host: resolve the
/// named secrets with `resolve` (the first missing name fails with
/// `missing`, before anything is spawned), overlay them last on `env`, run,
/// and redact the resolved values from `stdout` / `stderr`. Without
/// `secretEnv` (or with `secretEnv: null`) this is the plain `host.exec`.
/// The backend resolves from its vault; a machine (nodeProtocol 14) from the
/// agent's [`HeldSecrets`]. Wiping is best-effort: the transient copies
/// handed to the child's environment are ordinary strings, freed when the
/// call returns.
///
/// # Errors
///
/// As `host.exec`; `secret-unavailable` (from `missing`) for a missing
/// secret; invalid params for a malformed `secretEnv` or `env`.
pub async fn exec_with_secrets<A: WorkspaceApi + ?Sized>(
    api: &A,
    workspace_id: WorkspaceId,
    params: Value,
    resolve: impl FnOnce(&[&str]) -> std::result::Result<Vec<(String, Zeroizing<String>)>, String>,
    missing: fn(&str) -> Error,
) -> Result<Value> {
    let mut map = match params {
        Value::Object(map) => map,
        Value::Null => Map::new(),
        _ => {
            return Err(Error::InvalidParams(
                "host.exec args must be an object".to_string(),
            ))
        }
    };
    let spec = match map.remove("secretEnv") {
        None | Some(Value::Null) => return api.host_exec(workspace_id, Value::Object(map)).await,
        Some(spec) => spec,
    };
    let pairs = parse_secret_env(&spec)?;
    let names: Vec<&str> = pairs.iter().map(|(_, name)| name.as_str()).collect();
    let resolved = resolve(&names).map_err(|name| missing(&name))?;
    let mut env = match map.remove("env") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(env)) => env,
        Some(_) => {
            return Err(Error::InvalidParams(
                "Invalid parameter: env must be an object of string values".to_string(),
            ))
        }
    };
    let by_name: HashMap<&str, &Zeroizing<String>> = resolved
        .iter()
        .map(|(name, value)| (name.as_str(), value))
        .collect();
    for (variable, name) in &pairs {
        env.insert(
            variable.clone(),
            Value::String(by_name[name.as_str()].as_str().to_string()),
        );
    }
    map.insert("env".to_string(), Value::Object(env));
    let mut result = api.host_exec(workspace_id, Value::Object(map)).await?;
    for stream in ["stdout", "stderr"] {
        if let Some(text) = result.get(stream).and_then(Value::as_str) {
            let redacted = redact(text, &resolved);
            result[stream] = Value::String(redacted);
        }
    }
    Ok(result)
}

/// The secrets a machine holds for one backend's agents (nodeProtocol 14,
/// monorepo `docs/protocol/node-link.md` § Secrets on the machine): memory
/// only, per agent, wiped when dropped. Each agent resolves only its own.
#[derive(Default)]
pub struct HeldSecrets {
    agents: Mutex<HashMap<AgentId, BTreeMap<String, Zeroizing<String>>>>,
}

impl std::fmt::Debug for HeldSecrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldSecrets").finish_non_exhaustive()
    }
}

impl HeldSecrets {
    fn lock(&self) -> MutexGuard<'_, HashMap<AgentId, BTreeMap<String, Zeroizing<String>>>> {
        self.agents.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Check `name` and `value` as `secret.provide` does.
    ///
    /// # Errors
    ///
    /// A fixed message (never containing the value) when either is invalid.
    pub fn validate(name: &str, value: &str) -> std::result::Result<(), String> {
        validate_secret_name(name)?;
        if value.is_empty() || value.len() > MAX_VALUE_BYTES {
            return Err(format!(
                "value must be a non-empty string of at most {MAX_VALUE_BYTES} bytes"
            ));
        }
        Ok(())
    }

    /// Hold `value` as `agent_id`'s secret `name`, replacing a held one.
    pub fn put(&self, agent_id: &AgentId, name: String, value: Zeroizing<String>) {
        self.lock()
            .entry(agent_id.clone())
            .or_default()
            .insert(name, value);
    }

    /// Drop `agent_id`'s secret `name`, or all of them; whether anything
    /// was dropped.
    pub fn forget(&self, agent_id: &AgentId, name: Option<&str>) -> bool {
        let mut agents = self.lock();
        let Some(held) = agents.get_mut(agent_id) else {
            return false;
        };
        let forgotten = match name {
            Some(name) => held.remove(name).is_some(),
            None => !std::mem::take(held).is_empty(),
        };
        if held.is_empty() {
            agents.remove(agent_id);
        }
        forgotten
    }

    /// `agent_id`'s held names, sorted.
    #[must_use]
    pub fn names(&self, agent_id: &AgentId) -> Vec<String> {
        self.lock()
            .get(agent_id)
            .map(|held| held.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// Every named secret of `agent_id`, or the first missing name.
    ///
    /// # Errors
    ///
    /// The first name `agent_id` does not hold.
    pub fn resolve(
        &self,
        agent_id: &AgentId,
        names: &[&str],
    ) -> std::result::Result<Vec<(String, Zeroizing<String>)>, String> {
        let agents = self.lock();
        let held = agents.get(agent_id);
        names
            .iter()
            .map(|name| {
                held.and_then(|held| held.get(*name))
                    .map(|value| ((*name).to_string(), value.clone()))
                    .ok_or_else(|| (*name).to_string())
            })
            .collect()
    }

    /// Drop every agent's secrets.
    pub fn clear(&self) {
        self.lock().clear();
    }
}

/// The agent-facing error for a secret a remote agent does not hold on its
/// machine; the same whatever the reason.
#[must_use]
pub fn remote_unavailable(name: &str) -> Error {
    Error::SecretRequest {
        code: CODE_UNAVAILABLE,
        message: format!(
            "{CODE_UNAVAILABLE}: secret {name} is not available to this agent. Secrets are held in memory on this agent's machine and are lost when Intent restarts there or on the backend. Call ws.secret.request({{ name: \"{name}\", reason }}) and end your turn."
        ),
    }
}

/// Parse a `secretEnv` option: an array of names (each variable is named
/// like its secret) or an object mapping a variable name to a secret name.
/// Returns `(variable, secret name)` pairs.
///
/// # Errors
///
/// Returns `Error::SecretRequest` (`invalid-params`) on malformed input,
/// oversized maps, invalid env variable names, or invalid secret names.
pub fn parse_secret_env(value: &Value) -> Result<Vec<(String, String)>> {
    let pairs: Vec<(String, String)> = match value {
        Value::Array(items) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(|name| (name.to_string(), name.to_string()))
                    .ok_or_else(|| invalid("secretEnv must be an array of secret names or an object mapping variable names to secret names"))
            })
            .collect::<Result<_>>()?,
        Value::Object(map) => map
            .iter()
            .map(|(variable, name)| {
                name.as_str()
                    .map(|name| (variable.clone(), name.to_string()))
                    .ok_or_else(|| invalid(format!("secretEnv.{variable} must be a secret name string")))
            })
            .collect::<Result<_>>()?,
        _ => {
            return Err(invalid(
                "secretEnv must be an array of secret names or an object mapping variable names to secret names",
            ))
        }
    };
    if pairs.len() > MAX_SECRET_ENV_ENTRIES {
        return Err(invalid(format!(
            "secretEnv may name at most {MAX_SECRET_ENV_ENTRIES} secrets"
        )));
    }
    for (variable, name) in &pairs {
        if variable.is_empty() || variable.contains(['=', '\0']) {
            return Err(invalid(format!(
                "secretEnv variable name {variable:?} is not a valid environment variable name"
            )));
        }
        validate_secret_name(name).map_err(invalid)?;
    }
    Ok(pairs)
}

fn validate_reason(reason: &str) -> Result<String> {
    let reason = reason.trim();
    if reason.is_empty() {
        return Err(invalid(
            "reason is required: say why the agent needs the secret",
        ));
    }
    if reason.chars().count() > MAX_REASON_CHARS {
        return Err(invalid(format!(
            "reason must be at most {MAX_REASON_CHARS} characters"
        )));
    }
    Ok(reason.to_string())
}

fn provided_notice(name: &str) -> String {
    format!(
        "The user provided secret {name}. Use it with ws.host.exec (short commands, ≤20s) or ws.script.start / ws.script.run on a command-mode script with secretEnv: [\"{name}\"]; its value is never shown to you."
    )
}

fn declined_notice(name: &str) -> String {
    format!("The user declined to provide secret {name}.")
}

impl Services {
    /// Resolve `agent_id`'s session and require it to live in `workspace_id`.
    async fn secret_agent_session(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
    ) -> Result<intent_store::AgentSessionSummary> {
        let session = self.store.get_agent_session_summary(agent_id).await?;
        if &session.workspace_id != workspace_id {
            return Err(Error::NotFound(format!("agent session {agent_id}")));
        }
        Ok(session)
    }

    /// `ws.secret.request` (MCP-only): validate and record a pending request
    /// for the calling top-level agent. The binding registers the turn-end
    /// card only when `created` is true.
    pub(crate) async fn secret_request_op(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        name: String,
        reason: String,
    ) -> Result<Value> {
        validate_secret_name(&name).map_err(invalid)?;
        let reason = validate_reason(&reason)?;
        let session = self.secret_agent_session(&workspace_id, &agent_id).await?;
        if session.parent_agent_id.is_some() || session.is_background {
            return Err(invalid(
                "only top-level agents can request secrets; report the need to your parent instead",
            ));
        }
        let ticket = self
            .secret_vault
            .request(&workspace_id, &agent_id, &name)
            .map_err(|RequestRefusal::TooManyPending| {
                invalid(format!(
                    "this agent already has {MAX_PENDING_PER_AGENT} unanswered secret requests; end your turn and wait for the user to answer them"
                ))
            })?;
        // A delete or retire that cleared the vault between the session read
        // above and the insert would orphan this request: re-check and drop
        // it so nothing outlives the agent.
        let alive = matches!(
            self.store.get_agent_session_summary(&agent_id).await,
            Ok(session) if session.retired_at.is_none()
        );
        if !alive {
            self.secret_vault.clear_agent(&agent_id);
            return Err(Error::NotFound(format!("agent session {agent_id}")));
        }
        Ok(json!({
            "requestId": ticket.request_id,
            "agentId": agent_id.0,
            "name": name,
            "reason": reason,
            "created": ticket.created,
        }))
    }

    /// `secret.list` / `ws.secret.list`: names only.
    pub(crate) async fn secret_list_op(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> Result<Value> {
        self.secret_agent_session(&workspace_id, &agent_id).await?;
        let mut listing = self.secret_vault.list(&workspace_id, &agent_id).to_json();
        if self.is_remote_agent(&agent_id).await {
            // A remote agent's values are on its machine (§5.56 remote agents).
            let answer = self
                .ports
                .remote_launch()
                .machine_secret(self, &agent_id, MachineSecretOp::List)
                .await;
            listing["secrets"] = if let MachineSecretAnswer::Names(names) = answer {
                json!(names
                    .iter()
                    .map(|name| json!({ "name": name }))
                    .collect::<Vec<_>>())
            } else {
                listing["secretsUnavailable"] = json!(MACHINE_OFFLINE);
                json!([])
            };
        }
        Ok(listing)
    }

    /// Whether `agent_id` runs on a remote machine (its session carries a
    /// placement).
    pub(crate) async fn is_remote_agent(&self, agent_id: &AgentId) -> bool {
        self.store
            .get_agent_session_summary(agent_id)
            .await
            .is_ok_and(|session| {
                intent_core::remote_launch::RemotePlacementView::from_metadata(
                    session.metadata.as_ref(),
                )
                .is_some()
            })
    }

    /// Drop every secret the remote agents of `workspace_id` hold on their
    /// machines (archive): a forget for each, in the background, queued
    /// while a machine is away.
    pub(crate) fn forget_remote_secrets_in(&self, workspace_id: &WorkspaceId) {
        let svc = self.clone();
        let workspace_id = workspace_id.clone();
        intent_core::spawn_daemon(
            async move { svc.forget_remote_secrets_now(&workspace_id).await },
        );
    }

    async fn forget_remote_secrets_now(&self, workspace_id: &WorkspaceId) {
        let sessions = match self.store.list_agent_session_summaries(workspace_id).await {
            Ok(sessions) => sessions,
            Err(error) => {
                tracing::warn!(%error, "secret requests: could not list the workspace's agents");
                return;
            }
        };
        for session in sessions {
            if self.is_remote_agent(&session.id).await {
                self.ports
                    .remote_launch()
                    .machine_secret(self, &session.id, MachineSecretOp::Forget { name: None })
                    .await;
            }
        }
    }

    /// `secret.forget` / `ws.secret.forget`.
    pub(crate) async fn secret_forget_op(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        name: String,
    ) -> Result<Value> {
        validate_secret_name(&name).map_err(invalid)?;
        self.secret_agent_session(&workspace_id, &agent_id).await?;
        if self.is_remote_agent(&agent_id).await {
            let answer = self
                .ports
                .remote_launch()
                .machine_secret(
                    self,
                    &agent_id,
                    MachineSecretOp::Forget { name: Some(name) },
                )
                .await;
            return Ok(match answer {
                MachineSecretAnswer::Queued => {
                    json!({ "ok": true, "forgotten": false, "deferred": true })
                }
                MachineSecretAnswer::Forgotten(forgotten) => {
                    json!({ "ok": true, "forgotten": forgotten })
                }
                _ => json!({ "ok": true, "forgotten": false }),
            });
        }
        let forgotten = self.secret_vault.forget(&workspace_id, &agent_id, &name);
        Ok(json!({ "ok": true, "forgotten": forgotten }))
    }

    /// `secret.provide` / `secret.dismiss`: answer a pending request once,
    /// after checking the caller may message the owning agent, then deliver
    /// the user-origin notice (never the value).
    pub(crate) async fn secret_answer_op(
        &self,
        workspace_id: WorkspaceId,
        request_id: String,
        outcome: Outcome,
        value: Option<Zeroizing<String>>,
    ) -> Result<Value> {
        if let Some(value) = value.as_ref() {
            if value.is_empty() {
                return Err(invalid("value must be a non-empty string"));
            }
            if value.len() > MAX_VALUE_BYTES {
                return Err(invalid(format!(
                    "value must be at most {MAX_VALUE_BYTES} bytes"
                )));
            }
        }
        let owner = self
            .secret_vault
            .pending_owner(&workspace_id, &request_id)
            .ok_or_else(|| unknown_request(&request_id))?;
        self.require_agent_member_in(&owner.agent_id, &workspace_id)
            .await?;
        // Never store a value for an agent that is gone or retired: drop its
        // leftovers and report the request as unknown.
        let alive = matches!(
            self.secret_agent_session(&workspace_id, &owner.agent_id).await,
            Ok(session) if session.retired_at.is_none()
        );
        if !alive {
            self.secret_vault.clear_agent(&owner.agent_id);
            return Err(unknown_request(&request_id));
        }
        let answer = match (outcome, value) {
            (Outcome::Provided, Some(value)) if self.is_remote_agent(&owner.agent_id).await => {
                self.deliver_to_machine(&workspace_id, &request_id, &owner.agent_id, value)
                    .await?
            }
            (outcome, value) => self
                .secret_vault
                .answer(&workspace_id, &request_id, outcome, value)
                .ok_or_else(|| unknown_request(&request_id))?,
        };
        self.record_secret_resolution(&workspace_id, &answer.agent_id, &request_id, outcome)
            .await;
        let (content, metadata_type) = match outcome {
            Outcome::Provided => (provided_notice(&answer.name), SECRET_PROVIDED_METADATA_TYPE),
            Outcome::Declined => (declined_notice(&answer.name), SECRET_DECLINED_METADATA_TYPE),
        };
        let metadata = json!({
            "type": metadata_type,
            "source": "system",
            "requestId": request_id,
            "name": answer.name,
        });
        if let Err(error) = WorkspaceApi::agent_send_message(
            self,
            workspace_id.clone(),
            answer.agent_id.clone(),
            content,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(metadata),
            MessageOrigin::User,
        )
        .await
        {
            tracing::warn!(
                agent = %answer.agent_id,
                request = %request_id,
                error = %error,
                "secret request notice delivery failed"
            );
        }
        // Answering may end the workspace's needs-attention state (§5.56).
        // Recomputed after the notice delivery, which (for an idle agent)
        // already started its turn, so clients never see a transient `idle`.
        self.maybe_emit_display_status_changed(&workspace_id).await;
        Ok(json!({ "ok": true, "requestId": request_id, "name": answer.name }))
    }

    /// Persist `requestId -> outcome` in the agent's
    /// [`intent_core::SECRET_REQUEST_RESOLUTIONS_KEY`] map (oldest entries
    /// evicted past [`MAX_SECRET_REQUEST_RESOLUTIONS`]) and emit
    /// `agent:updated` carrying the map, so every client settles the card
    /// without depending on the notice row. Fail-soft: the request is
    /// already answered in the vault.
    async fn record_secret_resolution(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        request_id: &str,
        outcome: Outcome,
    ) {
        let lock = self.pending_question_mutation_locks.lock_for(agent_id);
        let _guard = lock.lock().await;
        // Read, update and write the map with its event in one store
        // transaction: another process's resolution is never lost.
        let record = |session: &intent_core::AgentSession| {
            let mut resolutions = session.secret_request_resolutions();
            resolutions.shift_remove(request_id);
            resolutions.insert(request_id.to_owned(), json!(outcome.as_str()));
            while resolutions.len() > MAX_SECRET_REQUEST_RESOLUTIONS {
                let Some(oldest) = resolutions.keys().next().cloned() else {
                    break;
                };
                resolutions.shift_remove(&oldest);
            }
            Some((
                crate::agent_ops::MetadataKeys::default().set_metadata_key(
                    intent_core::SECRET_REQUEST_RESOLUTIONS_KEY,
                    Value::Object(resolutions.clone()),
                ),
                json!({ "secretRequestResolutions": resolutions }),
            ))
        };
        if let Err(error) = self
            .edit_agent_metadata_announced(workspace_id, agent_id, record)
            .await
        {
            tracing::warn!(agent = %agent_id, error = %error, "secret resolution: write failed");
        }
    }

    /// `secret.provide` for a remote agent (§5.56 remote agents): the value
    /// goes only to the agent's machine, and the request is answered only
    /// once the machine holds it. Otherwise the request stays pending and
    /// the call fails `secret-delivery-failed`; this side keeps no copy.
    async fn deliver_to_machine(
        &self,
        workspace_id: &WorkspaceId,
        request_id: &str,
        agent_id: &AgentId,
        value: Zeroizing<String>,
    ) -> Result<Answer> {
        let claim = self
            .secret_vault
            .claim(workspace_id, request_id)
            .ok_or_else(|| unknown_request(request_id))?;
        let name = claim.pending.name.clone();
        let answer = self
            .ports
            .remote_launch()
            .machine_secret(
                self,
                agent_id,
                MachineSecretOp::Put {
                    name: name.clone(),
                    value,
                },
            )
            .await;
        if answer == MachineSecretAnswer::Stored {
            if let Some(answer) = self.secret_vault.settle(claim, Outcome::Provided) {
                return Ok(answer);
            }
        } else {
            tracing::info!(agent = %agent_id, request = %request_id, ?answer, "secret request: the value did not reach the agent's machine");
            if self.secret_vault.release(claim) {
                self.forget_on_machine(agent_id, name);
                return Err(Error::SecretRequest {
                    code: CODE_DELIVERY_FAILED,
                    message: "secret-delivery-failed: couldn't deliver the secret to this agent's machine: it is offline or needs an update. Try again when it is online.".into(),
                });
            }
        }
        // The agent or its workspace ended while the value travelled: the
        // request is gone, and the machine must not keep the value.
        self.forget_on_machine(agent_id, name);
        Err(unknown_request(request_id))
    }

    /// Ask `agent_id`'s machine to forget `name`, in the background (an
    /// offline machine must not hold the caller): a value the machine
    /// stored without confirming it, or for a request that ended, is not
    /// kept.
    fn forget_on_machine(&self, agent_id: &AgentId, name: String) {
        let svc = self.clone();
        let agent_id = agent_id.clone();
        intent_core::spawn_daemon(async move {
            svc.ports
                .remote_launch()
                .machine_secret(
                    &svc,
                    &agent_id,
                    MachineSecretOp::Forget { name: Some(name) },
                )
                .await;
        });
    }

    /// Turn-end hook: the persisted assistant message carries these
    /// secret-request cards (`request_ids`, read with
    /// [`secret_request_ids_in`]), so the requests are now in front of the
    /// user. Recomputes the workspace's displayStatus when this surfaces a
    /// pending request — the same point a question-bearing turn end raises
    /// `needs_attention`.
    pub(crate) async fn surface_secret_requests(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        request_ids: &[String],
    ) {
        if self
            .secret_vault
            .mark_surfaced(workspace_id, agent_id, request_ids)
        {
            self.maybe_emit_display_status_changed(workspace_id).await;
        }
    }

    /// `agent.dismissQuestions` on a message also declines that message's
    /// pending secret requests (PROTOCOL §5.56 "Attention"), one declined
    /// notice each. One bounded single-message read; requests already
    /// answered, lost or owned by another agent are skipped.
    pub(crate) async fn decline_secret_requests_on_message(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        message_id: &str,
    ) {
        let message = match self
            .store
            .get_agent_message_by_id(agent_id, message_id)
            .await
        {
            Ok(Some(message)) => message,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(agent = %agent_id, error = %error, "secret request decline: message read failed");
                return;
            }
        };
        for request_id in secret_request_ids(&message.content) {
            let owned = self
                .secret_vault
                .pending_owner(workspace_id, &request_id)
                .is_some_and(|owner| &owner.agent_id == agent_id);
            if !owned {
                continue;
            }
            if let Err(error) = self
                .secret_answer_op(workspace_id.clone(), request_id, Outcome::Declined, None)
                .await
            {
                tracing::warn!(agent = %agent_id, error = %error, "secret request decline failed");
            }
        }
    }

    /// Resolve `secretEnv` from `agent_id`'s memory-only vault into a
    /// [`ScriptSecretRun`] (child env pairs + streaming PTY output redactor).
    ///
    /// # Errors
    ///
    /// `invalid-params` for a malformed `secretEnv`; `secret-unavailable` for
    /// any secret the agent does not hold.
    pub(crate) fn resolve_script_secret_env(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        secret_env: &Value,
    ) -> Result<ScriptSecretRun> {
        let pairs = parse_secret_env(secret_env)?;
        let names: Vec<&str> = pairs.iter().map(|(_, name)| name.as_str()).collect();
        let resolved = self
            .secret_vault
            .resolve(workspace_id, agent_id, &names)
            .map_err(|name| unavailable(&name))?;
        let by_name: HashMap<&str, &Zeroizing<String>> = resolved
            .iter()
            .map(|(name, value)| (name.as_str(), value))
            .collect();
        let env = pairs
            .into_iter()
            .map(|(variable, name)| (variable, by_name[name.as_str()].clone()))
            .collect();
        Ok(ScriptSecretRun {
            env,
            output_filter: streaming_output_filter(resolved),
        })
    }

    /// `ws.script.start` with `secretEnv` from a top-level agent's own turn.
    pub(crate) async fn agent_script_start_op(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        secret_env: Value,
    ) -> Result<Value> {
        let secrets = self.resolve_script_secret_env(&workspace_id, &agent_id, &secret_env)?;
        if secrets.env.is_empty() {
            return self
                .feature_runtime()
                .script_start(self, workspace_id, script_id)
                .await;
        }
        self.feature_runtime()
            .script_start_with_secrets(self, workspace_id, script_id, secrets)
            .await
    }

    /// `ws.script.run` with `secretEnv` from a top-level agent's own turn.
    pub(crate) async fn agent_script_run_op(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        max_lines: Option<i64>,
        timeout_seconds: Option<i64>,
        secret_env: Value,
    ) -> Result<Value> {
        let secrets = self.resolve_script_secret_env(&workspace_id, &agent_id, &secret_env)?;
        if secrets.env.is_empty() {
            return self
                .feature_runtime()
                .script_run(self, workspace_id, script_id, max_lines, timeout_seconds)
                .await;
        }
        self.feature_runtime()
            .script_run_with_secrets(
                self,
                workspace_id,
                script_id,
                max_lines,
                timeout_seconds,
                secrets,
            )
            .await
    }

    /// `ws.host.exec` from an agent's own turn: resolve `secretEnv` from the
    /// caller's own secrets, overlay them last on `env`, run, and redact the
    /// resolved values from `stdout` / `stderr`. Without `secretEnv` (or with
    /// `secretEnv: null`) this is the plain workspace `host.exec`. Wiping is
    /// best-effort: the transient copies handed to the child's environment
    /// are ordinary strings, freed when the call returns.
    pub(crate) async fn agent_host_exec_op(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        params: Value,
    ) -> Result<Value> {
        let vault = &self.secret_vault;
        let ws = workspace_id.clone();
        exec_with_secrets(
            self,
            workspace_id,
            params,
            |names| vault.resolve(&ws, &agent_id, names),
            unavailable,
        )
        .await
    }
}

#[cfg(test)]
mod remote_tests;

#[cfg(test)]
mod resolution_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn ws(id: &str) -> WorkspaceId {
        WorkspaceId::from_string(id)
    }

    fn agent(id: &str) -> AgentId {
        AgentId::from_string(id)
    }

    fn secret(value: &str) -> Zeroizing<String> {
        Zeroizing::new(value.to_string())
    }

    #[test]
    fn names_are_validated_strictly() {
        for good in ["A", "OPENROUTER_API_KEY", "K9", &"A".repeat(64)] {
            assert!(validate_secret_name(good).is_ok(), "{good}");
        }
        for bad in [
            "",
            "lower",
            "9START",
            "_LEADING",
            " KEY",
            "KEY ",
            "KEY-DASH",
            "KÉY",
            &"A".repeat(65),
        ] {
            assert!(validate_secret_name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn request_reuses_pending_name_and_caps_open_requests() {
        let vault = SecretVault::default();
        let (w, a) = (ws("w"), agent("a"));
        let first = vault.request(&w, &a, "KEY").unwrap();
        assert!(first.created);
        assert!(first.request_id.starts_with("sec-"));
        let again = vault.request(&w, &a, "KEY").unwrap();
        assert_eq!(again.request_id, first.request_id);
        assert!(!again.created);
        for i in 1..MAX_PENDING_PER_AGENT {
            assert!(vault.request(&w, &a, &format!("K{i}")).unwrap().created);
        }
        assert_eq!(
            vault.request(&w, &a, "ONE_TOO_MANY"),
            Err(RequestRefusal::TooManyPending)
        );
        assert!(vault.request(&w, &agent("b"), "KEY").unwrap().created);
    }

    #[test]
    fn answer_is_single_use_and_workspace_bound() {
        let vault = SecretVault::default();
        let (w, a) = (ws("w"), agent("a"));
        let ticket = vault.request(&w, &a, "KEY").unwrap();
        assert!(vault
            .answer(
                &ws("other"),
                &ticket.request_id,
                Outcome::Provided,
                Some(secret("v"))
            )
            .is_none());
        assert!(vault
            .pending_owner(&ws("other"), &ticket.request_id)
            .is_none());
        assert_eq!(
            vault.pending_owner(&w, &ticket.request_id),
            Some(Answer {
                agent_id: a.clone(),
                name: "KEY".into()
            })
        );
        let answer = vault
            .answer(&w, &ticket.request_id, Outcome::Provided, Some(secret("v")))
            .unwrap();
        assert_eq!(
            answer,
            Answer {
                agent_id: a.clone(),
                name: "KEY".into()
            }
        );
        assert!(vault
            .answer(
                &w,
                &ticket.request_id,
                Outcome::Provided,
                Some(secret("v2"))
            )
            .is_none());
        let listing = vault.list(&w, &a);
        assert_eq!(listing.secrets, vec!["KEY".to_string()]);
        assert!(listing.pending.is_empty());
        assert_eq!(
            listing.answered,
            vec![(
                ticket.request_id.clone(),
                "KEY".to_string(),
                Outcome::Provided
            )]
        );
        let resolved = vault.resolve(&w, &a, &["KEY"]).unwrap();
        assert_eq!(resolved[0].1.as_str(), "v");
    }

    #[test]
    fn declined_requests_hold_no_value() {
        let vault = SecretVault::default();
        let (w, a) = (ws("w"), agent("a"));
        let ticket = vault.request(&w, &a, "KEY").unwrap();
        vault
            .answer(&w, &ticket.request_id, Outcome::Declined, None)
            .unwrap();
        let listing = vault.list(&w, &a);
        assert!(listing.secrets.is_empty());
        assert_eq!(listing.answered[0].2, Outcome::Declined);
        assert_eq!(vault.resolve(&w, &a, &["KEY"]), Err("KEY".to_string()));
    }

    #[test]
    fn secrets_belong_to_the_requesting_agent_only() {
        let vault = SecretVault::default();
        let (w, a, b) = (ws("w"), agent("a"), agent("b"));
        let ticket = vault.request(&w, &a, "KEY").unwrap();
        vault
            .answer(&w, &ticket.request_id, Outcome::Provided, Some(secret("v")))
            .unwrap();
        assert_eq!(vault.resolve(&w, &b, &["KEY"]), Err("KEY".to_string()));
        assert_eq!(vault.list(&w, &b), Listing::default());
        assert!(!vault.forget(&w, &b, "KEY"));
        assert_eq!(
            vault.resolve(&ws("w2"), &a, &["KEY"]),
            Err("KEY".to_string())
        );
        assert!(vault.resolve(&w, &a, &["KEY"]).is_ok());
    }

    #[test]
    fn forget_and_clears_drop_values_and_requests() {
        let vault = SecretVault::default();
        let (w, a, b) = (ws("w"), agent("a"), agent("b"));
        let ta = vault.request(&w, &a, "KEY").unwrap();
        vault
            .answer(&w, &ta.request_id, Outcome::Provided, Some(secret("v")))
            .unwrap();
        assert!(vault.forget(&w, &a, "KEY"));
        assert!(!vault.forget(&w, &a, "KEY"));
        assert!(vault.resolve(&w, &a, &["KEY"]).is_err());

        let pending_a = vault.request(&w, &a, "OTHER").unwrap();
        let tb = vault.request(&w, &b, "KEY").unwrap();
        vault.clear_agent(&a);
        assert!(vault.pending_owner(&w, &pending_a.request_id).is_none());
        assert_eq!(vault.list(&w, &a), Listing::default());
        assert!(vault.pending_owner(&w, &tb.request_id).is_some());

        vault.clear_workspace(&w);
        assert!(vault.pending_owner(&w, &tb.request_id).is_none());
        assert_eq!(vault.list(&w, &b), Listing::default());
    }

    #[test]
    fn answered_history_is_bounded() {
        let vault = SecretVault::default();
        let (w, a) = (ws("w"), agent("a"));
        for i in 0..(MAX_ANSWERED_PER_AGENT + 5) {
            let ticket = vault.request(&w, &a, &format!("K{i}")).unwrap();
            vault
                .answer(&w, &ticket.request_id, Outcome::Declined, None)
                .unwrap();
        }
        let listing = vault.list(&w, &a);
        assert_eq!(listing.answered.len(), MAX_ANSWERED_PER_AGENT);
        assert_eq!(listing.answered[0].1, "K5");
    }

    #[test]
    fn redaction_hides_exact_values_longest_first_in_one_pass() {
        let secrets = vec![
            ("A".to_string(), secret("abc123")),
            ("B".to_string(), secret("abc123xyz")),
        ];
        assert_eq!(
            redact("x=abc123xyz y=abc123 z=abc12", &secrets),
            "x=[secret:B] y=[secret:A] z=abc12"
        );
        let placeholder_like = vec![
            ("P".to_string(), secret("[secret:A]")),
            ("A".to_string(), secret("tok")),
        ];
        assert_eq!(
            redact("tok [secret:A]", &placeholder_like),
            "[secret:A] [secret:P]"
        );
        assert_eq!(
            redact("héllo wörld", &[("W".to_string(), secret("wö"))]),
            "héllo [secret:W]rld"
        );
        assert_eq!(redact("abc", &[("E".to_string(), secret(""))]), "abc");
        assert_eq!(
            redact("aaaa", &[("A".to_string(), secret("aa"))]),
            "[secret:A][secret:A]"
        );
        assert_eq!(redact("", &secrets), "");
    }

    #[test]
    fn secret_env_accepts_names_or_variable_maps() {
        assert_eq!(
            parse_secret_env(&json!(["KEY", "OTHER"])).unwrap(),
            vec![
                ("KEY".into(), "KEY".into()),
                ("OTHER".into(), "OTHER".into())
            ]
        );
        assert_eq!(
            parse_secret_env(&json!({ "OPENAI_API_KEY": "MY_KEY" })).unwrap(),
            vec![("OPENAI_API_KEY".into(), "MY_KEY".into())]
        );
        for bad in [
            json!("KEY"),
            json!([1]),
            json!(["lower"]),
            json!({ "": "KEY" }),
            json!({ "A=B": "KEY" }),
            json!({ "VAR": 1 }),
        ] {
            let err = parse_secret_env(&bad).unwrap_err();
            assert!(
                matches!(
                    err,
                    Error::SecretRequest {
                        code: CODE_INVALID_PARAMS,
                        ..
                    }
                ),
                "{bad}: {err}"
            );
        }
        let too_many: Vec<String> = (0..=MAX_SECRET_ENV_ENTRIES)
            .map(|i| format!("K{i}"))
            .collect();
        assert!(parse_secret_env(&json!(too_many)).is_err());
    }

    #[test]
    fn reasons_are_trimmed_and_bounded() {
        assert_eq!(
            validate_reason("  needed for tests ").unwrap(),
            "needed for tests"
        );
        assert!(validate_reason("   ").is_err());
        assert!(validate_reason(&"x".repeat(MAX_REASON_CHARS)).is_ok());
        assert!(validate_reason(&"x".repeat(MAX_REASON_CHARS + 1)).is_err());
    }

    #[test]
    fn feature_snapshots_carry_secret_requests_only_when_on() {
        use crate::agent_ops::{agent_features_snapshot, decode_agent_features_snapshot};
        use intent_core::settings_file::AgentFeaturesSettings;
        assert!(AgentFeaturesSettings::default().secret_requests);
        let off = agent_features_snapshot(&AgentFeaturesSettings {
            secret_requests: false,
            ..AgentFeaturesSettings::default()
        })
        .unwrap();
        assert!(off.get("secretRequests").is_none(), "{off}");
        assert!(
            !decode_agent_features_snapshot(&off)
                .unwrap()
                .secret_requests
        );
        let on = agent_features_snapshot(&AgentFeaturesSettings::default()).unwrap();
        assert_eq!(on["secretRequests"], json!(true));
        assert!(decode_agent_features_snapshot(&on).unwrap().secret_requests);
        // A snapshot written before the default flipped still reads as off.
        let legacy = json!({ "hostExec": true });
        assert!(
            !decode_agent_features_snapshot(&legacy)
                .unwrap()
                .secret_requests
        );
    }

    #[test]
    fn only_surfaced_requests_await_the_user() {
        let vault = SecretVault::default();
        let (w, a) = (ws("w"), agent("a"));
        let ticket = vault.request(&w, &a, "KEY").unwrap();
        assert!(vault.agents_awaiting_user(&w).is_empty());
        assert!(!vault.mark_surfaced(&w, &a, &["sec-unknown".to_string()]));
        assert!(vault.mark_surfaced(&w, &a, std::slice::from_ref(&ticket.request_id)));
        assert!(!vault.mark_surfaced(&w, &a, std::slice::from_ref(&ticket.request_id)));
        assert_eq!(
            vault.agents_awaiting_user(&w),
            [a.clone()].into_iter().collect()
        );
        assert!(vault.agents_awaiting_user(&ws("other")).is_empty());
        vault
            .answer(&w, &ticket.request_id, Outcome::Declined, None)
            .unwrap();
        assert!(vault.agents_awaiting_user(&w).is_empty());
    }

    #[test]
    fn has_pending_tracks_open_requests_only() {
        let vault = SecretVault::default();
        let (w, a) = (ws("w"), agent("a"));
        assert!(!vault.has_pending(&w, &a));
        let ticket = vault.request(&w, &a, "KEY").unwrap();
        assert!(vault.has_pending(&w, &a));
        assert!(!vault.has_pending(&ws("other"), &a));
        vault
            .answer(&w, &ticket.request_id, Outcome::Provided, Some(secret("v")))
            .unwrap();
        assert!(!vault.has_pending(&w, &a));
    }

    #[test]
    fn secret_request_ids_reads_only_well_formed_cards() {
        let mime = intent_acp::mcp_server::SECRET_REQUEST_RESOURCE_MIME_TYPE;
        let content = json!([
            { "type": "text", "text": "hi" },
            { "type": "resource", "resource": { "mimeType": mime, "text": "{\"requestId\":\"sec-1\"}" } },
            { "type": "resource", "resource": { "mimeType": "application/vnd.intent.question+json", "text": "{\"requestId\":\"q\"}" } },
            { "type": "resource", "resource": { "mimeType": mime, "text": "not json" } },
            { "type": "resource", "resource": { "mimeType": mime, "text": "{\"requestId\":\"sec-2\"}" } },
        ]);
        assert_eq!(
            secret_request_ids(&content),
            vec!["sec-1".to_string(), "sec-2".to_string()]
        );
        assert!(secret_request_ids(&json!("text")).is_empty());
    }

    #[test]
    fn unavailable_error_names_the_secret_and_the_retry() {
        let err = unavailable("KEY");
        assert!(matches!(
            err,
            Error::SecretRequest {
                code: CODE_UNAVAILABLE,
                ..
            }
        ));
        let text = err.to_string();
        assert!(
            text.starts_with("secret-unavailable: secret KEY "),
            "{text}"
        );
        assert!(
            text.contains("ws.secret.request({ name: \"KEY\", reason })"),
            "{text}"
        );
        assert!(text.contains("end your turn"), "{text}");
    }

    #[test]
    fn streaming_redactor_matches_batch_redact_across_chunk_splits() {
        use intent_pty::OutputTransform as _;

        let pairs = vec![
            ("SHORT".to_string(), secret("abc")),
            ("LONG".to_string(), secret("abcdef")),
            ("OVERLAP".to_string(), secret("bc")),
            ("WIDER".to_string(), secret("abcd")),
            ("TOKEN".to_string(), secret("sk-proj-secret-999")),
        ];
        let inputs = [
            "plain line with no secrets\n",
            "abc",
            "abcdef",
            "XXabc",
            "XXabcdefYY",
            "abcx",
            "abcdx",
            "a=sk-proj-secret-999 b=abc c=abcdef d=abcd e=bc end",
            "sk-proj-secret-999sk-proj-secret-999",
            "partial-prefix-at-eof: sk-proj-sec",
        ];
        for input in inputs {
            let expected = redact(input, &pairs);
            for chunk_size in [1usize, 2, 3, 5, 11, input.len().max(1)] {
                let mut redactor = StreamingSecretRedactor::new(pairs.clone());
                let mut out = Vec::new();
                for chunk in input.as_bytes().chunks(chunk_size) {
                    out.extend_from_slice(&redactor.push(chunk));
                }
                out.extend_from_slice(&redactor.finish());
                let actual = String::from_utf8(out).expect("valid utf8");
                assert_eq!(actual, expected, "chunk_size={chunk_size} input={input:?}");
            }
        }
    }

    #[test]
    fn streaming_redactor_flushes_non_prefix_lines_immediately_and_handles_raw_bytes() {
        use intent_pty::OutputTransform as _;

        let pairs = vec![("API_KEY".to_string(), secret("sk-live-1234567890"))];
        let mut redactor = StreamingSecretRedactor::new(pairs);
        // Unrelated lines flush with zero holdback latency.
        assert_eq!(redactor.push(b"step 1 complete\n"), b"step 1 complete\n");
        // Partial prefix is held until disambiguated.
        assert_eq!(redactor.push(b"key=sk-live-"), b"key=");
        assert_eq!(redactor.push(b"1234567890\n"), b"[secret:API_KEY]\n");
        // Arbitrary non-UTF-8 bytes pass through untouched around a secret.
        let mut raw = vec![0xff, 0xfe];
        raw.extend_from_slice(b"sk-live-1234567890");
        raw.extend_from_slice(&[0x80, 0x81]);
        let mut out = redactor.push(&raw);
        out.extend_from_slice(&redactor.finish());
        let mut expected = vec![0xff, 0xfe];
        expected.extend_from_slice(b"[secret:API_KEY]");
        expected.extend_from_slice(&[0x80, 0x81]);
        assert_eq!(out, expected);
    }

    #[test]
    fn streaming_redactor_redacts_pty_onlcr_multiline_secrets() {
        use intent_pty::OutputTransform as _;

        let pairs = vec![
            (
                "PEM_LF".to_string(),
                secret("-----BEGIN KEY-----\nsecret-line-lf\n-----END KEY-----"),
            ),
            (
                "PEM_CRLF".to_string(),
                secret("line1\r\nsecret-line-crlf\r\nline3"),
            ),
        ];
        let cases = [
            // Raw LF output
            (
                "out=-----BEGIN KEY-----\nsecret-line-lf\n-----END KEY-----\n",
                "out=[secret:PEM_LF]\n",
            ),
            // PTY ONLCR-converted output (\n -> \r\n)
            (
                "out=-----BEGIN KEY-----\r\nsecret-line-lf\r\n-----END KEY-----\r\n",
                "out=[secret:PEM_LF]\r\n",
            ),
            // CRLF secret emitted verbatim through PTY ONLCR (\r\n -> \r\r\n)
            (
                "k=line1\r\r\nsecret-line-crlf\r\r\nline3\r\n",
                "k=[secret:PEM_CRLF]\r\n",
            ),
            // CRLF secret normalized to LF
            (
                "k=line1\nsecret-line-crlf\nline3\n",
                "k=[secret:PEM_CRLF]\n",
            ),
        ];
        for (input, expected) in cases {
            for chunk_size in [1usize, 3, 7, input.len()] {
                let mut redactor = StreamingSecretRedactor::new(pairs.clone());
                let mut out = Vec::new();
                for chunk in input.as_bytes().chunks(chunk_size) {
                    out.extend_from_slice(&redactor.push(chunk));
                }
                out.extend_from_slice(&redactor.finish());
                let actual = String::from_utf8(out).expect("valid utf8");
                assert_eq!(actual, expected, "chunk_size={chunk_size} input={input:?}");
            }
        }
    }
}
