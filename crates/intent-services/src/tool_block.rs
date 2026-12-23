//! Synthesized `tool_use` block factory (§7.1).
//!
//! Both the persisted transcript (`record_tool` in `agent_session`) and the
//! live `chat.subscribe` delta stream (`tool_delta` in `intent-transport`)
//! synthesize `tool_use` blocks from the same `agent:tool:call` signal (§6.6).
//! Keeping the derivation in one place ensures the seq-0 snapshot and every
//! live delta agree byte-for-byte — the invariant `chat.subscribe` depends on.
//!
//! ACP providers (auggie, codex, …) deliver a **human-readable** `title`
//! (e.g. `"sub-agent-explore: Explore the AI agent system…"`) rather than the
//! raw tool name the model actually invoked. The real name is derived once,
//! at `session/update` mapping time, by `intent_acp::session::derive_tool_name`
//! and carried on the `agent:tool:call` payload as `toolName` (with the raw
//! title alongside as `title`, §6.6). The FE classifier needs the raw name in
//! `block.name` to route icons/labels, and the title alongside it as
//! `_acpTitle` on the input for fallback rendering when raw args are missing
//! (auggie frequently sends `raw_input: null`). Mirrors the reference
//! electron behavior at `acp-provider-streaming.ts:917` / `:1821`.
//!
//! The ACP title is always echoed under `input._acpTitle` when non-empty.
//!
//! This module is also home to the slim-projection block bounding (§5.5):
//! [`slim_message_blocks`] / [`slim_tool_block`] are shared by the persisted
//! read path (`agent_ops`) and the live `chat.subscribe` stream
//! (`intent-transport`'s tool deltas and live-turn snapshot merge), so a slim
//! subscriber's accumulated state stays byte-identical to a fresh slim
//! snapshot — the same invariant the factory above upholds for block shape.
//! [`degrade_inline_file_blocks`] (v10.0) is the matching serve-time pass for
//! legacy inline file blocks, applied to every persisted read regardless of
//! projection.

use intent_core::SLIM_PROJECTION_BUDGET_BYTES;
use serde_json::{json, Map, Value};

/// Degrade legacy inline file blocks in place (PROTOCOL §5.5, v10.0). A
/// persisted user-row block of shape `{ type: "file", data, fileName?, … }`
/// with no non-empty `attachmentId` predates the attachment registry; the
/// inline arm is no longer accepted on input, and no surface serves its
/// bytes any more. Such a block is replaced by
/// `{ type: "text", text: "Attached file: <fileName>" }` (`"Attached file"`
/// when `fileName` is missing or blank), carrying over only the block's `id`
/// when it has one so identity is stable across reads. Attachment-reference
/// file blocks and every other block type pass through untouched. Serve-time
/// only — stored rows are never rewritten.
pub fn degrade_inline_file_blocks(blocks: &mut [Value]) {
    for block in blocks.iter_mut() {
        if block.get("type").and_then(Value::as_str) != Some("file") {
            continue;
        }
        let has_ref = block
            .get("attachmentId")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        if has_ref {
            continue;
        }
        let text = match block
            .get("fileName")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|n| !n.is_empty())
        {
            Some(name) => format!("Attached file: {name}"),
            None => "Attached file".to_string(),
        };
        let mut degraded = Map::new();
        if let Some(id) = block
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        {
            degraded.insert("id".to_string(), Value::String(id.to_string()));
        }
        degraded.insert("type".to_string(), Value::String("text".to_string()));
        degraded.insert("text".to_string(), Value::String(text));
        *block = Value::Object(degraded);
    }
}

/// Apply the slim conversation projection (PROTOCOL §5.5, the wire default
/// since v8.0) to one served message's content blocks: oversized
/// `tool_use.input` / `tool_result.output` bodies are replaced by a
/// structure-preserving preview bounded by [`SLIM_PROJECTION_BUDGET_BYTES`]
/// with additive `inputTruncated`/`inputBytes` (resp.
/// `outputTruncated`/`outputBytes`) flags; oversized `image.data` is replaced
/// by the write-time thumbnail from `thumbnails` (keyed by the block's image
/// ordinal) with `dataTruncated`/`dataBytes`/`dataIsThumbnail`, or omitted
/// entirely when no thumbnail was persisted (legacy rows, failed generation,
/// or an in-flight turn — pass `None`). Blocks at or under budget pass
/// through byte-identical with no flags. `name`, block ids, `tool_use_id`
/// pairing, and `is_error` are never touched. Serve-time only — stored rows
/// are untouched.
pub fn slim_message_blocks(blocks: &mut [Value], thumbnails: Option<&Value>) {
    let mut image_ordinal: usize = 0;
    for block in blocks.iter_mut() {
        if block.get("type").and_then(Value::as_str) == Some("image") {
            let ordinal = image_ordinal;
            image_ordinal += 1;
            slim_image(block, ordinal, thumbnails);
        } else {
            slim_tool_block(block);
        }
    }
}

/// Slim one `tool_use` / `tool_result` block in place (no-op for any other
/// block type). Split out of [`slim_message_blocks`] for the live delta
/// stream, which synthesizes tool blocks one at a time from `agent:tool:call`
/// payloads and must bound them identically to the persisted read path.
pub fn slim_tool_block(block: &mut Value) {
    match block.get("type").and_then(Value::as_str) {
        Some("tool_use") => slim_body(block, "input", "inputTruncated", "inputBytes"),
        Some("tool_result") => slim_body(block, "output", "outputTruncated", "outputBytes"),
        _ => {}
    }
}

/// Slim one `tool_use.input` / `tool_result.output` body in place: measured
/// against [`SLIM_PROJECTION_BUDGET_BYTES`] (string bodies by length, JSON
/// bodies by serialized length), an over-budget body is replaced by the
/// bounded preview plus the additive truncation flags. Delegates to
/// [`intent_core::slim_heavy_body`] — the SAME transform the write-time
/// heavy-payload extraction persists (intent-store `message_payload`), so a
/// stored placeholder served without hydration is byte-identical to slimming
/// the full body here; that sharing is also why an already-flagged block
/// (a persisted write-time preview) passes through untouched instead of
/// being re-capped. The extracted original body is dropped (serve side).
fn slim_body(block: &mut Value, field: &str, truncated_flag: &str, bytes_flag: &str) {
    drop(intent_core::slim_heavy_body(
        block,
        field,
        truncated_flag,
        bytes_flag,
        SLIM_PROJECTION_BUDGET_BYTES,
    ));
}

/// Slim one `image` block in place: an over-budget base64 `data` is replaced
/// by the persisted write-time thumbnail (`dataIsThumbnail: true`, `mimeType`
/// switched to the thumbnail's encoding) when one exists for this image
/// ordinal, otherwise `data` is omitted entirely (a truncated base64 fragment
/// is unrenderable). `dataTruncated`/`dataBytes` are stamped in both cases.
fn slim_image(block: &mut Value, ordinal: usize, thumbnails: Option<&Value>) {
    let Some(data_len) = block.get("data").and_then(Value::as_str).map(str::len) else {
        return;
    };
    if data_len <= SLIM_PROJECTION_BUDGET_BYTES {
        return;
    }
    let thumb = thumbnails
        .and_then(|t| t.get(ordinal.to_string()))
        .and_then(|t| {
            let data = t.get("data").and_then(Value::as_str)?;
            let mime = t.get("mimeType").and_then(Value::as_str)?;
            Some((data.to_string(), mime.to_string()))
        });
    let Some(obj) = block.as_object_mut() else {
        return;
    };
    match thumb {
        Some((data, mime)) => {
            obj.insert("data".to_string(), Value::String(data));
            obj.insert("mimeType".to_string(), Value::String(mime));
            obj.insert("dataIsThumbnail".to_string(), json!(true));
        }
        None => {
            obj.remove("data");
        }
    }
    obj.insert("dataTruncated".to_string(), json!(true));
    obj.insert("dataBytes".to_string(), json!(data_len));
}

/// Return `input` augmented with `_acpTitle = title` when `title` is non-empty.
/// A `Null` input is coerced to `{}` so the marker can attach; non-object,
/// non-null inputs (arrays / scalars) pass through verbatim.
pub(crate) fn attach_acp_title(input: Value, title: &str) -> Value {
    if title.is_empty() {
        return match input {
            Value::Null => Value::Object(Map::new()),
            other => other,
        };
    }
    let mut obj = match input {
        Value::Object(m) => m,
        Value::Null => Map::new(),
        other => return other,
    };
    obj.insert("_acpTitle".to_string(), Value::String(title.to_string()));
    Value::Object(obj)
}

/// The §7.1 `mcp` object for an adapter-reported identity.
pub(crate) fn mcp_identity_json(mcp: &intent_acp::session::McpIdentity) -> Value {
    json!({ "server": mcp.server, "tool": mcp.tool })
}

/// The `{ server, tool }` object of §7.1 `mcp`, or `None` when `value` is not
/// one (absent, or missing a non-empty string field).
#[must_use]
pub fn mcp_identity_value(value: Option<&Value>) -> Option<Value> {
    let obj = value?.as_object()?;
    let field = |key: &str| {
        obj.get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    Some(json!({ "server": field("server")?, "tool": field("tool")? }))
}

/// Build the full `tool_use` block matching docs/protocol/07-agent-streaming.md §7.1's persisted shape:
/// `{ type, id, name, input, toolCallId, metadata:{ toolKind, status, mcp? } }`.
/// `name` is the real tool name (already derived, §6.6 `toolName`); `title`
/// is the raw ACP title echoed as `input._acpTitle`; `mcp` is the adapter's
/// `{ server, tool }` identity, stamped as `metadata.mcp` when present.
#[must_use]
#[expect(clippy::too_many_arguments)]
pub fn build_tool_use_block(
    block_id: &str,
    name: &str,
    title: &str,
    input: Value,
    tool_call_id: &str,
    tool_kind: &str,
    status: &str,
    mcp: Option<&Value>,
) -> Value {
    let mut metadata = json!({ "toolKind": tool_kind, "status": status });
    if let Some(mcp) = mcp_identity_value(mcp) {
        metadata["mcp"] = mcp;
    }
    json!({
        "type": "tool_use",
        "id": block_id,
        "name": name,
        "input": attach_acp_title(input, title),
        "toolCallId": tool_call_id,
        "metadata": metadata,
    })
}

/// MIME type identifying a proposal resource content item (§7.1). Aliases the
/// bindings' canonical constant (parity with the FE contract in
/// `cloudlands-fe/src/shared/types/proposal-resource.ts`).
pub(crate) const PROPOSAL_RESOURCE_MIME: &str = intent_acp::mcp_server::PROPOSAL_RESOURCE_MIME_TYPE;

/// Find the first well-formed proposal resource item in a `tool_result` output
/// array: `{ type: "resource", resource: { mimeType: <proposal MIME>, text } }`
/// with `text` a string (the JSON the FE parses into a `Proposal`). Returns
/// `None` for a non-array output, no matching item, or a malformed resource
/// (wrong MIME, missing/non-string `text`).
pub(crate) fn find_proposal_resource(output: &Value) -> Option<&Value> {
    output.as_array()?.iter().find(|item| {
        item.get("type").and_then(Value::as_str) == Some("resource")
            && item.get("resource").is_some_and(|r| {
                r.get("mimeType").and_then(Value::as_str) == Some(PROPOSAL_RESOURCE_MIME)
                    && r.get("text").is_some_and(Value::is_string)
            })
    })
}

/// Build the standalone proposal-resource block (§7.1): the output item echoed
/// verbatim (`{ type: "resource", resource: {…} }`) with the stable block id
/// stamped on. Shared by `record_tool` (persisted) and `tool_delta` (live) so
/// the shapes agree byte-for-byte.
#[must_use]
pub fn build_proposal_resource_block(block_id: &str, item: &Value) -> Value {
    let mut block = item.clone();
    if let Some(obj) = block.as_object_mut() {
        obj.insert("id".to_string(), Value::String(block_id.to_string()));
    }
    block
}

/// Size cap for the collapsed-output fallback parse: a stringified
/// `{ok, proposal}` payload larger than this is never a real proposal echo
/// (proposals are preview+payload sized), so skip the parse entirely.
const COLLAPSED_PROPOSAL_MAX_BYTES: usize = 256 * 1024;

/// Find or reconstruct the proposal resource item for a completed tool's
/// output (§7.1). Tries [`find_proposal_resource`] first (the provider echoed
/// the MCP content-item array intact); when the output is not an array,
/// falls back to recovering the daemon's own `{ok: true, proposal}` text-item
/// payload from a provider-collapsed output — auggie flattens the dual
/// text+resource MCP content items into `{ "output": "<stringified {ok,
/// proposal}>" }`, dropping the resource item entirely
/// (intent-hq/monorepo#511 regression class). The fallback is guarded: the
/// candidate string is size-capped, must parse as JSON carrying `ok: true`
/// plus a proposal passing the bindings' own canonical validation
/// (`intent_acp::mcp_server::is_valid_proposal`), and the resource item is
/// rebuilt with the bindings' own URI builder, so downstream rendering is
/// identical to the array path. Note the guards verify *shape*, not
/// *provenance*: a collapsed output byte-identical to a `ws.app.proposal.show`
/// echo is indistinguishable from one and will be lifted.
#[must_use]
pub fn lift_proposal_resource(output: &Value) -> Option<Value> {
    if let Some(item) = find_proposal_resource(output) {
        return Some(item.clone());
    }
    rebuild_collapsed_proposal_resource(output)
}

/// Extract the candidate stringified payload from a provider-collapsed tool
/// output: `{ "output": "<string>" }` (auggie's shape) or a bare string.
fn collapsed_output_text(output: &Value) -> Option<&str> {
    match output {
        Value::String(s) => Some(s),
        Value::Object(m) => m.get("output")?.as_str(),
        _ => None,
    }
}

/// Parse a collapsed output back into the `{ok: true, proposal}` payload the
/// daemon's own `ws.app.*` bindings emitted as their MCP text item, and
/// rebuild the proposal resource item from it. `None` unless every guard
/// passes: string present, within the size cap, valid JSON object with
/// `ok: true`, and a proposal that passes the bindings' canonical
/// `is_valid_proposal` (the SAME function `ws.app.proposal.show` validated
/// with before emitting it).
///
/// When the initial parse fails, a wrap-repair pass strips raw control
/// characters from inside JSON string literals and re-parses: auggie
/// hard-wraps the collapsed echo at a 1000-char column, injecting raw `\n`
/// mid-string (even mid-word), which strict JSON rejects. See
/// [`repair_wrapped_json`].
fn rebuild_collapsed_proposal_resource(output: &Value) -> Option<Value> {
    let text = collapsed_output_text(output)?;
    if text.len() > COLLAPSED_PROPOSAL_MAX_BYTES || !text.trim_start().starts_with('{') {
        return None;
    }
    let parsed: Value = serde_json::from_str(text)
        .ok()
        .or_else(|| serde_json::from_str(&repair_wrapped_json(text)?).ok())?;
    let obj = parsed.as_object()?;
    if obj.get("ok") != Some(&Value::Bool(true)) {
        return None;
    }
    let proposal = obj.get("proposal")?;
    if !intent_acp::mcp_server::is_valid_proposal(proposal) {
        return None;
    }
    Some(build_proposal_resource_item(proposal))
}

/// Repair a provider-column-wrapped JSON text by removing raw C0 control
/// characters (`< U+0020`; DEL U+007F is kept) occurring **inside string
/// literals**, tracking in/out-of-string state and honoring backslash
/// escapes. Raw control characters in that range are never valid inside JSON
/// strings (RFC 8259 §7) — real newlines in content arrive escaped as `\n` —
/// so the removal is unambiguous. A wrap that splits an escape sequence
/// (`\` + raw newline + `n`) is reassembled by the same removal. Characters
/// outside string literals are left untouched (whitespace there is legal, and
/// structural corruption should still fail the re-parse). Returns `None` when
/// nothing was removed, so the caller skips the pointless re-parse. Parity
/// with the FE mirror's `charCodeAt < 0x20` check
/// (`daemon-events-bridge.client.ts`, cloudlands-fe PR #347).
fn repair_wrapped_json(text: &str) -> Option<String> {
    let mut repaired = String::with_capacity(text.len());
    let mut in_string = false;
    let mut escaped = false;
    let mut removed = false;
    for c in text.chars() {
        if in_string && c < '\u{20}' {
            removed = true;
            continue;
        }
        match c {
            _ if escaped => escaped = false,
            '\\' if in_string => escaped = true,
            '"' => in_string = !in_string,
            _ => {}
        }
        repaired.push(c);
    }
    removed.then_some(repaired)
}

/// The proposal identity of one lifted proposal-resource block:
/// `applyToolCallId ?? preview.title` parsed from the block's embedded
/// proposal JSON (`resource.text`) — the SAME identity
/// `intent_acp::mcp_server::proposal_resource_uri` encodes into the resource
/// URI, so pending-tracking and rendering agree on which proposal is which.
/// `None` for non-proposal blocks (wrong type/MIME), unparseable `text`, or
/// a proposal carrying neither identity field (no fabricated fallback: an
/// identity-less proposal cannot be deduped or resolved, so it is not
/// tracked).
pub(crate) fn proposal_block_id(block: &Value) -> Option<String> {
    if block.get("type").and_then(Value::as_str) != Some("resource") {
        return None;
    }
    let resource = block.get("resource")?;
    if resource.get("mimeType").and_then(Value::as_str) != Some(PROPOSAL_RESOURCE_MIME) {
        return None;
    }
    let proposal: Value = serde_json::from_str(resource.get("text")?.as_str()?).ok()?;
    proposal
        .get("applyToolCallId")
        .and_then(Value::as_str)
        .or_else(|| {
            proposal
                .get("preview")
                .and_then(|p| p.get("title"))
                .and_then(Value::as_str)
        })
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

/// The human-readable `preview.title` of the proposal-resource block whose
/// identity ([`proposal_block_id`]) equals `proposal_id`, scanning `blocks`
/// in order (last match wins, consistent with [`proposal_ids_in`] dedupe).
/// `None` when no block carries the id or the matching proposal has no
/// title — callers fall back to the id itself.
pub(crate) fn proposal_title_in(blocks: &[Value], proposal_id: &str) -> Option<String> {
    proposal_in(blocks, proposal_id)?
        .get("preview")
        .and_then(|p| p.get("title"))
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
        .map(str::to_string)
}

/// The parsed proposal JSON of the proposal-resource block whose identity
/// ([`proposal_block_id`]) equals `proposal_id` (last match wins, like
/// [`proposal_title_in`]). `None` when no block carries the id.
pub(crate) fn proposal_in(blocks: &[Value], proposal_id: &str) -> Option<Value> {
    let block = blocks
        .iter()
        .rfind(|block| proposal_block_id(block).as_deref() == Some(proposal_id))?;
    serde_json::from_str(block.get("resource")?.get("text")?.as_str()?).ok()
}

fn proposal_block_is_auto_approved(block: &Value) -> bool {
    if block.get("type").and_then(Value::as_str) != Some("resource") {
        return false;
    }
    let Some(resource) = block.get("resource") else {
        return false;
    };
    if resource.get("mimeType").and_then(Value::as_str) != Some(PROPOSAL_RESOURCE_MIME) {
        return false;
    }
    let Some(text) = resource.get("text").and_then(Value::as_str) else {
        return false;
    };
    serde_json::from_str::<Value>(text)
        .ok()
        .and_then(|proposal| proposal.get("autoApproved").and_then(Value::as_bool))
        .unwrap_or(false)
}

/// Proposal ids carried by a message's content blocks, in block order,
/// deduped within the slice (a later duplicate wins its position — last
/// occurrence order). Auto-approved proposals (`autoApproved: true`) are
/// skipped so turn-end persistence never records or reopens them as pending.
/// Backs the turn-end pending-proposals recording: both
/// the registry/array path and the wrapped-echo path in `record_tool` land
/// as lifted proposal-resource blocks in the persisted array, so one scan
/// covers both.
pub(crate) fn proposal_ids_in(blocks: &[Value]) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    for block in blocks {
        if proposal_block_is_auto_approved(block) {
            continue;
        }
        if let Some(id) = proposal_block_id(block) {
            ids.retain(|existing| existing != &id);
            ids.push(id);
        }
    }
    ids
}

/// Rebuild the MCP proposal resource item exactly as the `ws.app.*` bindings
/// construct it (`proposal.rs::show`), reusing the bindings' own
/// `proposal_resource_uri`: uri from kind + applyToolCallId (or
/// preview.title), name from preview.title, compact proposal JSON as `text`.
fn build_proposal_resource_item(proposal: &Value) -> Value {
    let name = proposal
        .get("preview")
        .and_then(|p| p.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("Proposal");
    json!({
        "type": "resource",
        "resource": {
            "uri": intent_acp::mcp_server::proposal_resource_uri(proposal),
            "name": name,
            "mimeType": PROPOSAL_RESOURCE_MIME,
            "text": serde_json::to_string(proposal).unwrap_or_else(|_| "{}".to_string()),
        }
    })
}

/// Bound one slim conversation row that alone is larger than `budget`
/// serialized bytes (PROTOCOL §5.5 single-row bound). `row_bytes` is the
/// row's current serialized size; the return value is its size afterwards.
/// A row at or under budget is left byte-identical, so normal rows and old
/// apps never see the markers below.
///
/// Cuts preserve user-visible output and the newest blocks (especially the
/// final answer at the end of a long turn) by prioritizing oldest work
/// blocks first, running each step only while `size > budget`:
///
/// 1. Truncate oversized `thinking` blocks (> [`SLIM_PROJECTION_BUDGET_BYTES`])
///    to char-boundary previews (`textTruncated: true`, `textBytes`).
/// 2. Truncate very large `text` blocks (> `(budget / 4).max(SLIM_PROJECTION_BUDGET_BYTES)`)
///    to previews so one giant text block does not force unrelated tool blocks
///    to be stubbed, while normal-sized final answers stay intact.
/// 3. Stub `tool_use` and `tool_result` blocks **oldest-first** into
///    `{ id, type, bodyOmitted: true }` until the row fits.
/// 4. Truncate any remaining `text` blocks (> [`SLIM_PROJECTION_BUDGET_BYTES`])
///    to previews.
/// 5. Stub `thinking` blocks **oldest-first**.
/// 6. Stub remaining non-`resource` blocks **oldest-first**, then `resource`
///    blocks **oldest-first** as a final fallback, so interactive resources
///    (questions, proposals, secret requests) and the final answer at the tail
///    are the last to be omitted.
///
/// Block ids and order are kept, so every cut body stays reachable through
/// `agent.getMessageBlock` (persisted rows and the in-flight live turn
/// alike). A row made only of stubs can in theory still exceed the budget
/// (tens of thousands of blocks); it then serves as all stubs.
pub fn fit_oversized_slim_row(blocks: &mut [Value], row_bytes: usize, budget: usize) -> usize {
    fn truncate_text_block(block: &mut Value, threshold: usize, size: &mut usize) {
        if block.get("textTruncated").is_some() || block.get("bodyOmitted").is_some() {
            return;
        }
        let Some(text) = block.get("text").and_then(Value::as_str) else {
            return;
        };
        if text.len() <= threshold {
            return;
        }
        let total = text.len();
        let cut = (0..=SLIM_PROJECTION_BUDGET_BYTES)
            .rev()
            .find(|&i| text.is_char_boundary(i))
            .unwrap_or(0);
        let preview = text[..cut].to_string();
        let before = crate::pagination::serialized_size(block);
        if let Some(obj) = block.as_object_mut() {
            obj.insert("text".into(), Value::String(preview));
            obj.insert("textTruncated".into(), Value::Bool(true));
            obj.insert("textBytes".into(), json!(total));
        }
        *size = *size - before + crate::pagination::serialized_size(block);
    }

    fn stub_block(block: &mut Value, size: &mut usize) {
        if block.get("bodyOmitted").and_then(Value::as_bool) == Some(true) {
            return;
        }
        let before = crate::pagination::serialized_size(block);
        let mut stub = Map::new();
        if let Some(id) = block.get("id") {
            stub.insert("id".into(), id.clone());
        }
        if let Some(kind) = block.get("type") {
            stub.insert("type".into(), kind.clone());
        }
        stub.insert("bodyOmitted".into(), Value::Bool(true));
        *block = Value::Object(stub);
        *size = *size - before + crate::pagination::serialized_size(block);
    }

    if row_bytes <= budget {
        return row_bytes;
    }
    let mut size = row_bytes;

    // 1. Cap oversized `thinking` blocks to previews.
    for block in blocks.iter_mut() {
        if size <= budget {
            return size;
        }
        if block.get("type").and_then(Value::as_str) == Some("thinking") {
            truncate_text_block(block, SLIM_PROJECTION_BUDGET_BYTES, &mut size);
        }
    }

    // 2. Cap very large `text` blocks so one giant text body does not force
    //    unrelated tool blocks to be stubbed.
    let large_text_threshold = (budget / 4).max(SLIM_PROJECTION_BUDGET_BYTES);
    for block in blocks.iter_mut() {
        if size <= budget {
            return size;
        }
        if block.get("type").and_then(Value::as_str) == Some("text") {
            truncate_text_block(block, large_text_threshold, &mut size);
        }
    }

    // 3. Omit oldest `tool_use` / `tool_result` blocks first, keeping the
    //    newest tool activity and all text blocks intact. When a `tool_use`
    //    is stubbed (stripping its `toolCallId`), also stub its paired
    //    `tool_result` so condensed mode never sees an orphaned tool result.
    let mut stubbed_tool_call_ids: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    for block in blocks.iter_mut() {
        if size <= budget {
            break;
        }
        match block.get("type").and_then(Value::as_str) {
            Some("tool_use") => {
                if let Some(call_id) = block.get("toolCallId").and_then(Value::as_str) {
                    stubbed_tool_call_ids.insert(call_id.to_string());
                }
                if let Some(id) = block.get("id").and_then(Value::as_str) {
                    stubbed_tool_call_ids.insert(id.to_string());
                }
                stub_block(block, &mut size);
            }
            Some("tool_result") => {
                stub_block(block, &mut size);
            }
            _ => {}
        }
    }
    if !stubbed_tool_call_ids.is_empty() {
        for block in blocks.iter_mut() {
            if block.get("type").and_then(Value::as_str) == Some("tool_result")
                && block.get("bodyOmitted").and_then(Value::as_bool) != Some(true)
            {
                let orphaned = block
                    .get("tool_use_id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| stubbed_tool_call_ids.contains(id))
                    || block
                        .get("toolCallId")
                        .and_then(Value::as_str)
                        .is_some_and(|id| stubbed_tool_call_ids.contains(id));
                if orphaned {
                    stub_block(block, &mut size);
                }
            }
        }
    }
    if size <= budget {
        return size;
    }

    // 4. If still over budget, cap remaining `text` blocks over 2 KiB.
    for block in blocks.iter_mut() {
        if size <= budget {
            return size;
        }
        if block.get("type").and_then(Value::as_str) == Some("text") {
            truncate_text_block(block, SLIM_PROJECTION_BUDGET_BYTES, &mut size);
        }
    }

    // 5. Omit oldest `thinking` blocks.
    for block in blocks.iter_mut() {
        if size <= budget {
            return size;
        }
        if block.get("type").and_then(Value::as_str) == Some("thinking") {
            stub_block(block, &mut size);
        }
    }

    // 6. Omit remaining non-resource blocks oldest-first so interactive
    //    `resource` blocks (questions, proposals, secret requests) and the
    //    final answer at the tail survive longest.
    for block in blocks.iter_mut() {
        if size <= budget {
            return size;
        }
        if block.get("type").and_then(Value::as_str) != Some("resource") {
            stub_block(block, &mut size);
        }
    }

    // 7. Final fallback: omit remaining `resource` blocks oldest-first.
    for block in blocks.iter_mut() {
        if size <= budget {
            break;
        }
        stub_block(block, &mut size);
    }

    size
}

#[cfg(test)]
mod tests {
    use super::*;

    /// v10.0: a legacy inline file block (no `attachmentId`) degrades to a
    /// text block naming the file with the bytes dropped and its id kept;
    /// a nameless one falls back to `"Attached file"`; reference file
    /// blocks and every other block type are untouched.
    #[test]
    fn degrade_inline_file_blocks_projects_legacy_entries_to_text() {
        let mut blocks = vec![
            json!({ "type": "text", "text": "hi" }),
            json!({ "id": "m:1", "type": "file", "data": "QQ==", "mimeType": "text/plain",
                    "fileName": "a.txt" }),
            json!({ "type": "file", "data": "QQ==", "mimeType": "text/plain" }),
            json!({ "type": "file", "data": "QQ==", "fileName": "   " }),
            json!({ "type": "file", "data": "QQ==", "attachmentId": "  ", "fileName": "blank.txt" }),
            json!({ "type": "file", "attachmentId": "att-1", "fileName": "ref.pdf", "size": 3 }),
            json!({ "type": "image", "data": "QQ==", "mimeType": "image/png" }),
        ];
        let before_ref = blocks[5].clone();
        let before_img = blocks[6].clone();
        degrade_inline_file_blocks(&mut blocks);
        assert_eq!(blocks[0], json!({ "type": "text", "text": "hi" }));
        assert_eq!(
            blocks[1],
            json!({ "id": "m:1", "type": "text", "text": "Attached file: a.txt" })
        );
        assert_eq!(
            blocks[2],
            json!({ "type": "text", "text": "Attached file" })
        );
        assert_eq!(
            blocks[3],
            json!({ "type": "text", "text": "Attached file" })
        );
        assert_eq!(
            blocks[4],
            json!({ "type": "text", "text": "Attached file: blank.txt" })
        );
        assert_eq!(blocks[5], before_ref, "reference block untouched");
        assert_eq!(blocks[6], before_img, "image block untouched");
        assert!(blocks[..5].iter().all(|b| b.get("data").is_none()));
    }

    /// The unbounded-keys regression (PR #1304 review): a `tool_use.input`
    /// with thousands of keys must still serialize within a small constant
    /// factor of the budget — entry admission stops when the budget runs out,
    /// it never emits every key.
    #[test]
    fn slim_tool_block_bounds_key_heavy_inputs() {
        let mut input = Map::new();
        for i in 0..10_000 {
            input.insert(format!("key_number_{i:05}"), json!(i));
        }
        let mut block = json!({
            "type": "tool_use",
            "id": "m:1",
            "name": "big",
            "input": Value::Object(input),
            "toolCallId": "tc-1",
        });
        slim_tool_block(&mut block);
        assert_eq!(block["inputTruncated"], true);
        let served = serde_json::to_string(&block["input"]).unwrap();
        assert!(
            served.len() <= SLIM_PROJECTION_BUDGET_BYTES * 2,
            "served input must stay near the budget, got {} bytes",
            served.len()
        );
    }

    /// Small scalar entries (the fields `classifyTool` reads) survive a giant
    /// blob sibling: entries are admitted smallest-value-first, so the blob
    /// burns the budget LAST instead of starving the small keys.
    #[test]
    fn slim_tool_block_keeps_small_keys_over_giant_sibling() {
        let mut block = json!({
            "type": "tool_use",
            "id": "m:1",
            "name": "write_file",
            "input": {
                "path": "/tmp/a.txt",
                "mode": "overwrite",
                "content": "x".repeat(SLIM_PROJECTION_BUDGET_BYTES * 8),
            },
            "toolCallId": "tc-1",
        });
        slim_tool_block(&mut block);
        assert_eq!(block["inputTruncated"], true);
        assert_eq!(block["input"]["path"], "/tmp/a.txt");
        assert_eq!(block["input"]["mode"], "overwrite");
        let content = block["input"]["content"].as_str().unwrap();
        assert!(content.len() < SLIM_PROJECTION_BUDGET_BYTES * 8);
    }

    /// Under-budget tool blocks and non-tool blocks pass through untouched —
    /// no flags, byte-identical.
    #[test]
    fn slim_tool_block_passes_small_and_foreign_blocks_through() {
        let mut small = json!({
            "type": "tool_result",
            "id": "m:2",
            "tool_use_id": "tc-1",
            "output": "12 tests passed",
            "is_error": false,
        });
        let before = small.clone();
        slim_tool_block(&mut small);
        assert_eq!(small, before);

        let mut text = json!({ "type": "text", "id": "m:0", "text": "hi" });
        let before = text.clone();
        slim_tool_block(&mut text);
        assert_eq!(text, before);
    }

    #[test]
    fn name_and_title_land_in_block_and_marker() {
        // The real name goes to `block.name` verbatim; the whole ACP title
        // is echoed as `_acpTitle` alongside the raw input.
        let block = build_tool_use_block(
            "m:1",
            "sub-agent-explore",
            "sub-agent-explore: Explore the AI agent system",
            json!({ "topic": "acp" }),
            "tc-1",
            "other",
            "started",
            None,
        );
        assert_eq!(block["name"], "sub-agent-explore");
        assert_eq!(
            block["input"]["_acpTitle"],
            "sub-agent-explore: Explore the AI agent system"
        );
        assert_eq!(block["input"]["topic"], "acp");
        assert_eq!(block["toolCallId"], "tc-1");
        assert_eq!(block["metadata"]["status"], "started");
    }

    #[test]
    fn mcp_identity_lands_in_metadata_only_when_well_formed() {
        let mcp = json!({ "server": "github", "tool": "list_issues" });
        let block = build_tool_use_block(
            "m:1",
            "github_list_issues",
            "github: list_issues",
            json!({}),
            "tc-7",
            "other",
            "started",
            Some(&mcp),
        );
        assert_eq!(block["metadata"]["mcp"], mcp);
        for bad in [
            json!({ "server": "github" }),
            json!({ "server": "", "tool": "t" }),
            json!("x"),
        ] {
            let block = build_tool_use_block(
                "m:1",
                "n",
                "t",
                json!({}),
                "tc-8",
                "other",
                "started",
                Some(&bad),
            );
            assert!(block["metadata"].get("mcp").is_none(), "{bad}");
        }
    }

    #[test]
    fn title_absent_still_produces_object_input_and_no_marker() {
        // A missing / empty title cannot be echoed as `_acpTitle`, and a
        // `Null` input is coerced to `{}` so downstream renderers see an
        // object regardless of whether the provider sent raw args.
        let block =
            build_tool_use_block("m:1", "", "", Value::Null, "tc-2", "file", "started", None);
        assert_eq!(block["name"], "");
        assert!(block["input"].is_object());
        assert!(block["input"].get("_acpTitle").is_none());
    }

    #[test]
    fn null_input_with_title_gets_marker_only() {
        // Reflects the observed auggie payload: `raw_input: null` + title.
        let block = build_tool_use_block(
            "m:1",
            "sub-agent-explore",
            "sub-agent-explore: go",
            Value::Null,
            "tc-3",
            "other",
            "started",
            None,
        );
        assert_eq!(block["name"], "sub-agent-explore");
        assert_eq!(
            block["input"],
            json!({ "_acpTitle": "sub-agent-explore: go" })
        );
    }

    #[test]
    fn non_object_input_passes_through_verbatim() {
        // Arrays / scalars have no place to attach a marker; the input is
        // preserved as-is (the FE classifier still has `title` in the event).
        let block = build_tool_use_block(
            "m:1",
            "shell",
            "shell: run",
            json!(["ls", "-la"]),
            "tc-6",
            "terminal",
            "started",
            None,
        );
        assert!(block["input"].is_array());
    }

    fn proposal_item() -> Value {
        json!({
            "type": "resource",
            "resource": {
                "uri": "intent-proposal://settings-change/Update",
                "name": "Update",
                "mimeType": PROPOSAL_RESOURCE_MIME,
                "text": "{\"kind\":\"settings-change\"}",
            }
        })
    }

    #[test]
    fn find_proposal_resource_matches_well_formed_item() {
        let output = json!([{ "type": "text", "text": "shown" }, proposal_item()]);
        let found = find_proposal_resource(&output).expect("proposal item found");
        assert_eq!(found["resource"]["mimeType"], PROPOSAL_RESOURCE_MIME);
    }

    #[test]
    fn find_proposal_resource_absent_or_non_array_yields_none() {
        assert!(find_proposal_resource(&json!([{ "type": "text", "text": "hi" }])).is_none());
        assert!(find_proposal_resource(&json!("plain string output")).is_none());
        assert!(find_proposal_resource(&json!({ "summary": "ok" })).is_none());
    }

    #[test]
    fn find_proposal_resource_rejects_malformed_items() {
        // Wrong MIME.
        let mut wrong_mime = proposal_item();
        wrong_mime["resource"]["mimeType"] = json!("text/plain");
        assert!(find_proposal_resource(&json!([wrong_mime])).is_none());
        // Missing `text`.
        let mut no_text = proposal_item();
        no_text["resource"].as_object_mut().unwrap().remove("text");
        assert!(find_proposal_resource(&json!([no_text])).is_none());
        // Non-string `text`.
        let mut bad_text = proposal_item();
        bad_text["resource"]["text"] = json!({ "kind": "settings-change" });
        assert!(find_proposal_resource(&json!([bad_text])).is_none());
        // `resource` not an object with the expected fields.
        assert!(find_proposal_resource(&json!([{ "type": "resource" }])).is_none());
    }

    #[test]
    fn build_proposal_resource_block_echoes_item_and_stamps_id() {
        let block = build_proposal_resource_block("m:3", &proposal_item());
        assert_eq!(block["id"], "m:3");
        assert_eq!(block["type"], "resource");
        assert_eq!(block["resource"], proposal_item()["resource"]);
    }

    fn valid_proposal() -> Value {
        json!({
            "kind": "settings-change",
            "preview": { "title": "Update Test Setting" },
            "payload": { "key": "test.setting", "value": "new-value" },
        })
    }

    /// The auggie-collapsed shape: the daemon's own `{ok, proposal}` text-item
    /// payload pretty-printed into `raw_output.output` (intent-hq/monorepo#511).
    fn collapsed_output(proposal: &Value) -> Value {
        let text = serde_json::to_string_pretty(&json!({ "ok": true, "proposal": proposal }))
            .expect("serialize");
        json!({ "output": text })
    }

    #[test]
    fn lift_proposal_resource_prefers_array_item() {
        let output = json!([{ "type": "text", "text": "shown" }, proposal_item()]);
        let item = lift_proposal_resource(&output).expect("array item lifted");
        assert_eq!(item, proposal_item());
    }

    #[test]
    fn lift_proposal_resource_rebuilds_from_collapsed_object_output() {
        let item =
            lift_proposal_resource(&collapsed_output(&valid_proposal())).expect("fallback lifted");
        assert_eq!(item["type"], "resource");
        let resource = &item["resource"];
        assert_eq!(resource["mimeType"], PROPOSAL_RESOURCE_MIME);
        assert_eq!(resource["name"], "Update Test Setting");
        assert_eq!(
            resource["uri"],
            "intent-proposal://settings-change/Update%20Test%20Setting"
        );
        // The rebuilt `text` round-trips to the original proposal.
        let text = resource["text"].as_str().expect("text is a string");
        let parsed: Value = serde_json::from_str(text).expect("text parses");
        assert_eq!(parsed, valid_proposal());
    }

    #[test]
    fn lift_proposal_resource_rebuilds_from_plain_string_output() {
        let text =
            serde_json::to_string_pretty(&json!({ "ok": true, "proposal": valid_proposal() }))
                .unwrap();
        let item = lift_proposal_resource(&json!(text)).expect("string fallback lifted");
        assert_eq!(item["resource"]["mimeType"], PROPOSAL_RESOURCE_MIME);
    }

    #[test]
    fn lift_proposal_resource_uri_uses_apply_tool_call_id_when_present() {
        let mut proposal = valid_proposal();
        proposal["applyToolCallId"] = json!("tc-apply-1");
        let item = lift_proposal_resource(&collapsed_output(&proposal)).expect("lifted");
        assert_eq!(
            item["resource"]["uri"],
            "intent-proposal://settings-change/tc-apply-1"
        );
    }

    #[test]
    fn lift_proposal_resource_rejects_non_proposal_collapsed_outputs() {
        // `ok: false` — the bindings only echo `ok: true` alongside a proposal.
        let not_ok =
            serde_json::to_string(&json!({ "ok": false, "proposal": valid_proposal() })).unwrap();
        assert!(lift_proposal_resource(&json!({ "output": not_ok })).is_none());
        // No `proposal` field.
        assert!(lift_proposal_resource(&json!({ "output": "{\"ok\": true}" })).is_none());
        // Structurally invalid proposal (unknown kind).
        let mut bad_kind = valid_proposal();
        bad_kind["kind"] = json!("not-a-kind");
        assert!(lift_proposal_resource(&collapsed_output(&bad_kind)).is_none());
        // Missing preview.title.
        let mut no_title = valid_proposal();
        no_title["preview"] = json!({});
        assert!(lift_proposal_resource(&collapsed_output(&no_title)).is_none());
        // Non-object payload.
        let mut bad_payload = valid_proposal();
        bad_payload["payload"] = json!("nope");
        assert!(lift_proposal_resource(&collapsed_output(&bad_payload)).is_none());
        // Non-JSON text and ordinary tool outputs.
        assert!(lift_proposal_resource(&json!({ "output": "12 tests passed" })).is_none());
        assert!(lift_proposal_resource(&json!({ "output": "(no return value)" })).is_none());
        assert!(lift_proposal_resource(&json!({ "summary": "ok" })).is_none());
        assert!(lift_proposal_resource(&json!(42)).is_none());
        assert!(lift_proposal_resource(&Value::Null).is_none());
    }

    #[test]
    fn lift_proposal_resource_rejects_oversized_collapsed_output() {
        let mut proposal = valid_proposal();
        proposal["payload"]["filler"] = json!("x".repeat(COLLAPSED_PROPOSAL_MAX_BYTES));
        assert!(lift_proposal_resource(&collapsed_output(&proposal)).is_none());
    }

    /// Hard-wrap every line of `text` at `col` characters by inserting raw
    /// newlines, reproducing auggie's column-wrapped echo of collapsed tool
    /// output (wraps land mid-word, inside JSON string literals). Chunks by
    /// chars so non-ASCII fixture data can't split a multi-byte sequence.
    fn column_wrap(text: &str, col: usize) -> String {
        text.lines()
            .flat_map(|line| {
                line.chars()
                    .collect::<Vec<_>>()
                    .chunks(col)
                    .map(|c| c.iter().collect::<String>())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// A proposal whose pretty-printed lines exceed the provider's 1000-char
    /// wrap column, mirroring the observed corrupt payload
    /// (`workspace-create` with a long `initialPrompt`).
    fn long_proposal() -> Value {
        let prompt = "Fix these 4 open bugs in parallel. ".repeat(40) + "End of the long prompt.";
        json!({
            "kind": "workspace-create",
            "preview": { "title": "Create workspace: Parallel bug batch" },
            "payload": {
                "operation": "workspace.create",
                "params": { "initialPrompt": prompt },
            },
        })
    }

    /// The provider-wrapped shape observed in the wild: the daemon's
    /// `{ok, proposal}` text-item payload pretty-printed, then hard-wrapped at
    /// a 1000-char column with raw newlines injected inside string literals.
    fn wrapped_collapsed_text(proposal: &Value) -> String {
        let pretty = serde_json::to_string_pretty(&json!({ "ok": true, "proposal": proposal }))
            .expect("serialize");
        let wrapped = column_wrap(&pretty, 1000);
        // The wrap must actually corrupt the payload for the test to mean
        // anything: raw newlines inside string literals break strict JSON.
        assert!(serde_json::from_str::<Value>(&wrapped).is_err());
        wrapped
    }

    #[test]
    fn lift_proposal_resource_repairs_provider_wrapped_object_output() {
        let proposal = long_proposal();
        let output = json!({ "output": wrapped_collapsed_text(&proposal) });
        let item = lift_proposal_resource(&output).expect("wrapped fallback lifted");
        assert_eq!(item["resource"]["mimeType"], PROPOSAL_RESOURCE_MIME);
        assert_eq!(
            item["resource"]["uri"],
            "intent-proposal://workspace-create/Create%20workspace%3A%20Parallel%20bug%20batch"
        );
        // The repaired `text` round-trips to the original proposal — the raw
        // wrap newlines are gone, the content is otherwise untouched.
        let text = item["resource"]["text"].as_str().expect("text is a string");
        let parsed: Value = serde_json::from_str(text).expect("text parses");
        assert_eq!(parsed, proposal);
    }

    #[test]
    fn lift_proposal_resource_repairs_provider_wrapped_string_output() {
        let proposal = long_proposal();
        let item = lift_proposal_resource(&json!(wrapped_collapsed_text(&proposal)))
            .expect("wrapped bare-string fallback lifted");
        let text = item["resource"]["text"].as_str().expect("text is a string");
        let parsed: Value = serde_json::from_str(text).expect("text parses");
        assert_eq!(parsed, proposal);
    }

    #[test]
    fn lift_repair_preserves_escaped_newlines_in_content() {
        // Real newlines in proposal content arrive escaped (`\n` in the JSON
        // text); only the RAW wrap newlines are removed by the repair.
        let mut proposal = long_proposal();
        proposal["payload"]["params"]["initialPrompt"] =
            json!("line one\nline two\n".repeat(60) + "tail");
        let output = json!({ "output": wrapped_collapsed_text(&proposal) });
        let item = lift_proposal_resource(&output).expect("wrapped fallback lifted");
        let text = item["resource"]["text"].as_str().expect("text is a string");
        let parsed: Value = serde_json::from_str(text).expect("text parses");
        assert_eq!(parsed, proposal);
    }

    #[test]
    fn lift_repair_handles_wrap_splitting_an_escape_sequence() {
        // A wrap column can land between the backslash and the letter of an
        // escape sequence (`\` + raw newline + `n`); removing the raw newline
        // must reassemble the escape.
        let text = "{\"ok\": true, \"proposal\": {\"kind\": \"settings-change\", \"preview\": {\"title\": \"T\\\nnT\"}, \"payload\": {}}}";
        assert!(serde_json::from_str::<Value>(text).is_err());
        let item = lift_proposal_resource(&json!({ "output": text })).expect("lifted");
        let lifted: Value =
            serde_json::from_str(item["resource"]["text"].as_str().unwrap()).unwrap();
        assert_eq!(lifted["preview"]["title"], "T\nT");
    }

    #[test]
    fn lift_repair_strips_raw_tab_inside_string_literal() {
        // The repair covers the full C0 control range (< U+0020), not just
        // newlines: a raw TAB inside a string literal is equally invalid JSON
        // and is stripped (parity with the FE mirror's `charCodeAt < 0x20`).
        let text = "{\"ok\": true, \"proposal\": {\"kind\": \"settings-change\", \"preview\": {\"title\": \"Ta\tb\"}, \"payload\": {}}}";
        assert!(serde_json::from_str::<Value>(text).is_err());
        let item = lift_proposal_resource(&json!({ "output": text })).expect("lifted");
        let lifted: Value =
            serde_json::from_str(item["resource"]["text"].as_str().unwrap()).unwrap();
        assert_eq!(lifted["preview"]["title"], "Tab");
    }

    /// A persisted proposal-resource block carrying `proposal_json` as its
    /// embedded `resource.text`, id-stamped like the turn-end drain leaves it.
    fn proposal_block(proposal: &Value) -> Value {
        json!({
            "type": "resource",
            "id": "m:5",
            "resource": {
                "uri": intent_acp::mcp_server::proposal_resource_uri(proposal),
                "name": "P",
                "mimeType": PROPOSAL_RESOURCE_MIME,
                "text": serde_json::to_string(proposal).unwrap(),
            }
        })
    }

    #[test]
    fn proposal_block_id_prefers_apply_tool_call_id() {
        let mut proposal = valid_proposal();
        proposal["applyToolCallId"] = json!("tc-apply-9");
        assert_eq!(
            proposal_block_id(&proposal_block(&proposal)).as_deref(),
            Some("tc-apply-9")
        );
    }

    #[test]
    fn proposal_block_id_falls_back_to_preview_title() {
        assert_eq!(
            proposal_block_id(&proposal_block(&valid_proposal())).as_deref(),
            Some("Update Test Setting")
        );
    }

    #[test]
    fn proposal_block_id_rejects_non_proposal_and_malformed_blocks() {
        // Wrong type / MIME.
        assert!(proposal_block_id(&json!({ "type": "text", "text": "hi" })).is_none());
        let mut wrong_mime = proposal_block(&valid_proposal());
        wrong_mime["resource"]["mimeType"] = json!("text/plain");
        assert!(proposal_block_id(&wrong_mime).is_none());
        // Unparseable embedded text.
        let mut bad_text = proposal_block(&valid_proposal());
        bad_text["resource"]["text"] = json!("not json");
        assert!(proposal_block_id(&bad_text).is_none());
        // No identity: neither applyToolCallId nor preview.title.
        let mut no_identity = valid_proposal();
        no_identity["preview"] = json!({});
        assert!(proposal_block_id(&proposal_block(&no_identity)).is_none());
    }

    #[test]
    fn proposal_ids_in_collects_in_order_and_dedupes_last_wins() {
        let mut a = valid_proposal();
        a["applyToolCallId"] = json!("tc-a");
        let mut b = valid_proposal();
        b["applyToolCallId"] = json!("tc-b");
        let blocks = vec![
            json!({ "type": "text", "text": "two proposals" }),
            proposal_block(&a),
            proposal_block(&b),
            proposal_block(&a),
        ];
        assert_eq!(proposal_ids_in(&blocks), vec!["tc-b", "tc-a"]);
        assert!(proposal_ids_in(&[json!({ "type": "text", "text": "none" })]).is_empty());
    }

    #[test]
    fn proposal_ids_in_skips_auto_approved_proposals() {
        let mut pending = valid_proposal();
        pending["applyToolCallId"] = json!("tc-pending");
        let mut approved = valid_proposal();
        approved["applyToolCallId"] = json!("tc-approved");
        approved["autoApproved"] = json!(true);
        let blocks = vec![proposal_block(&approved), proposal_block(&pending)];
        assert_eq!(proposal_ids_in(&blocks), vec!["tc-pending"]);
        assert_eq!(
            proposal_block_id(&blocks[0]).as_deref(),
            Some("tc-approved"),
            "proposal_block_id still resolves auto-approved blocks by id"
        );
    }

    #[test]
    fn lift_repair_does_not_rescue_genuinely_invalid_json() {
        // Truncated payload: no amount of control-char stripping makes this
        // parse; the lift must still decline.
        let proposal = long_proposal();
        let wrapped = wrapped_collapsed_text(&proposal);
        let cut = wrapped.char_indices().rev().nth(39).map_or(0, |(i, _)| i);
        let truncated = &wrapped[..cut];
        assert!(lift_proposal_resource(&json!({ "output": truncated })).is_none());
        // Structural corruption outside strings (unquoted garbage) as well.
        let garbage = "{\"ok\": true, \"proposal\": not json at\nall}";
        assert!(lift_proposal_resource(&json!({ "output": garbage })).is_none());
    }
}

#[cfg(test)]
mod fit_oversized_slim_row_tests {
    use super::*;
    use crate::pagination::serialized_size;

    fn row(blocks: &[Value]) -> Value {
        json!({ "id": "m1", "role": "assistant", "contentBlocks": blocks })
    }

    fn fit(r: &mut Value, budget: usize) -> usize {
        let bytes = serialized_size(r);
        let blocks = r["contentBlocks"].as_array_mut().unwrap();
        fit_oversized_slim_row(blocks, bytes, budget)
    }

    #[test]
    fn a_row_at_or_under_budget_is_untouched() {
        let mut r = row(&[json!({ "id": "m1:0", "type": "text", "text": "x".repeat(10_000) })]);
        let before = r.clone();
        let size = serialized_size(&r);
        assert_eq!(fit(&mut r, size), size);
        assert_eq!(r, before);
    }

    #[test]
    fn oversized_text_and_thinking_become_previews_with_markers() {
        let text = "é".repeat(300_000);
        let mut r = row(&[
            json!({ "id": "m1:0", "type": "thinking", "text": text }),
            json!({ "id": "m1:1", "type": "text", "text": text }),
            json!({ "id": "m1:2", "type": "text", "text": "short" }),
        ]);
        let size = fit(&mut r, 480_000);
        assert_eq!(size, serialized_size(&r), "returned size is exact");
        assert!(size <= 480_000);
        for b in &r["contentBlocks"].as_array().unwrap()[..2] {
            let preview = b["text"].as_str().unwrap();
            assert!(preview.len() <= SLIM_PROJECTION_BUDGET_BYTES);
            assert!(
                text.starts_with(preview),
                "preview is a prefix on a char boundary"
            );
            assert_eq!(b["textTruncated"], true);
            assert_eq!(b["textBytes"], text.len());
        }
        assert_eq!(
            r["contentBlocks"][2],
            json!({ "id": "m1:2", "type": "text", "text": "short" })
        );
    }

    #[test]
    fn block_count_overflow_stubs_oldest_prefix_and_keeps_newest() {
        let body = "o".repeat(SLIM_PROJECTION_BUDGET_BYTES);
        let blocks: Vec<Value> = (0..400)
            .map(|i| {
                json!({ "id": format!("m1:{i}"), "type": "tool_result",
                "tool_use_id": format!("tc-{i}"), "output": body, "is_error": false })
            })
            .collect();
        let mut r = row(&blocks);
        let size = fit(&mut r, 480_000);
        assert_eq!(size, serialized_size(&r));
        assert!(size <= 480_000, "row fits: {size}");
        let out = r["contentBlocks"].as_array().unwrap();
        assert_eq!(out.len(), 400, "every block keeps its slot");
        let first_kept = out
            .iter()
            .position(|b| b.get("bodyOmitted").is_none())
            .expect("some newest blocks kept");
        assert!(first_kept > 0, "oldest blocks are stubbed");
        assert!(first_kept < 400, "newest blocks keep their bodies");
        for (i, b) in out.iter().enumerate() {
            assert_eq!(b["id"], format!("m1:{i}"), "ids and order kept");
            if i < first_kept {
                assert_eq!(
                    b,
                    &json!({ "id": format!("m1:{i}"), "type": "tool_result", "bodyOmitted": true })
                );
            } else {
                assert_eq!(b["output"], body);
            }
        }
    }

    #[test]
    fn long_turn_with_tool_overflow_preserves_final_answer_text_intact() {
        let tool_body = "o".repeat(SLIM_PROJECTION_BUDGET_BYTES);
        let final_answer = "Final answer paragraph. ".repeat(350); // ~8.4 KiB (> 2 KiB, <= budget/4)
        let mut blocks: Vec<Value> = Vec::new();
        for i in 0..320 {
            if i == 100 {
                blocks.push(json!({
                    "id": "m1:mid",
                    "type": "text",
                    "text": "Continuing the investigation across the codebase.",
                }));
            }
            blocks.push(json!({
                "id": format!("m1:tool-{i}"),
                "type": "tool_result",
                "tool_use_id": format!("tc-{i}"),
                "output": tool_body,
                "is_error": false,
            }));
        }
        blocks.push(json!({
            "id": "m1:answer",
            "type": "text",
            "text": final_answer,
        }));
        let mut r = row(&blocks);
        let size = fit(&mut r, 480_000);
        assert_eq!(size, serialized_size(&r));
        assert!(size <= 480_000);
        let out = r["contentBlocks"].as_array().unwrap();
        let answer = out.last().expect("final answer");
        assert_eq!(answer["id"], "m1:answer");
        assert_eq!(answer["text"], final_answer);
        assert!(answer.get("textTruncated").is_none());
        assert!(answer.get("bodyOmitted").is_none());
        assert_eq!(out[0]["bodyOmitted"], true, "oldest tool stubbed");
        let last_tool = &out[out.len() - 2];
        assert!(
            last_tool.get("bodyOmitted").is_none(),
            "newest tool kept intact"
        );
    }

    #[test]
    fn single_huge_text_block_truncates_without_stubbing_sibling_tool() {
        let huge = "x".repeat(600_000);
        let mut r = row(&[
            json!({ "id": "m1:0", "type": "tool_result", "tool_use_id": "tc-0", "output": "ok" }),
            json!({ "id": "m1:1", "type": "text", "text": huge }),
        ]);
        let size = fit(&mut r, 480_000);
        assert_eq!(size, serialized_size(&r));
        assert!(size <= 480_000);
        let out = r["contentBlocks"].as_array().unwrap();
        assert_eq!(out[0]["output"], "ok");
        assert!(out[0].get("bodyOmitted").is_none());
        assert_eq!(out[1]["textTruncated"], true);
        assert_eq!(out[1]["textBytes"], 600_000);
    }

    #[test]
    fn text_block_count_overflow_stubs_oldest_and_preserves_tail_answer() {
        let chunk = "a".repeat(1_500);
        let mut blocks: Vec<Value> = (0..400)
            .map(|i| json!({ "id": format!("m1:{i}"), "type": "text", "text": chunk }))
            .collect();
        blocks
            .push(json!({ "id": "m1:final", "type": "text", "text": "The actual final answer." }));
        let mut r = row(&blocks);
        let size = fit(&mut r, 480_000);
        assert_eq!(size, serialized_size(&r));
        assert!(size <= 480_000);
        let out = r["contentBlocks"].as_array().unwrap();
        assert_eq!(out[0]["bodyOmitted"], true, "oldest text block stubbed");
        assert_eq!(
            out.last().unwrap(),
            &json!({ "id": "m1:final", "type": "text", "text": "The actual final answer." }),
            "final answer text survives intact"
        );
    }

    #[test]
    fn stubbing_tool_use_also_stubs_its_paired_tool_result() {
        let input_body = "i".repeat(SLIM_PROJECTION_BUDGET_BYTES);
        let output_body = "o".repeat(SLIM_PROJECTION_BUDGET_BYTES);
        let mut blocks: Vec<Value> = Vec::new();
        for i in 0..10 {
            let call_id = format!("tc-{i}");
            blocks.push(json!({
                "id": format!("m1:u-{i}"),
                "type": "tool_use",
                "name": "bash",
                "toolCallId": call_id,
                "input": { "command": input_body },
            }));
            blocks.push(json!({
                "id": format!("m1:r-{i}"),
                "type": "tool_result",
                "tool_use_id": call_id,
                "output": output_body,
                "is_error": false,
            }));
        }
        blocks.push(json!({ "id": "m1:answer", "type": "text", "text": "Done." }));
        let mut r = row(&blocks);
        // Pick a budget that falls just after stubbing the first `tool_use`
        // (before naturally reaching its paired `tool_result`).
        let full_size = serialized_size(&r);
        let first_use_size = serialized_size(&blocks[0]);
        let budget = full_size - first_use_size + 256;

        let size = fit(&mut r, budget);
        assert_eq!(size, serialized_size(&r));
        assert!(size <= budget);
        let out = r["contentBlocks"].as_array().unwrap();
        assert_eq!(out[0]["bodyOmitted"], true, "first tool_use stubbed");
        assert_eq!(
            out[1]["bodyOmitted"], true,
            "paired tool_result also stubbed so it is never orphaned"
        );
        // Every surviving tool_result must still have its matching tool_use unstubbed.
        let live_call_ids: std::collections::HashSet<&str> = out
            .iter()
            .filter(|b| b["type"] == "tool_use" && b.get("bodyOmitted").is_none())
            .filter_map(|b| b.get("toolCallId").and_then(Value::as_str))
            .collect();
        for b in out
            .iter()
            .filter(|b| b["type"] == "tool_result" && b.get("bodyOmitted").is_none())
        {
            let tid = b["tool_use_id"].as_str().expect("tool_use_id");
            assert!(
                live_call_ids.contains(tid),
                "no surviving tool_result may reference a stubbed tool_use: {tid}"
            );
        }
        assert_eq!(out.last().unwrap()["text"], "Done.");
    }

    #[test]
    fn resource_blocks_survive_text_overflow_before_final_fallback() {
        let chunk = "a".repeat(1_500);
        let mut blocks: Vec<Value> = Vec::new();
        blocks.push(json!({
            "id": "m1:proposal",
            "type": "resource",
            "resource": {
                "uri": "intent://proposal/1",
                "mimeType": "application/vnd.intent.proposal+json",
                "text": "{\"kind\":\"workspace-create\"}"
            }
        }));
        for i in 0..400 {
            blocks.push(json!({
                "id": format!("m1:text-{i}"),
                "type": "text",
                "text": chunk,
            }));
        }
        blocks.push(json!({
            "id": "m1:final",
            "type": "text",
            "text": "The actual final answer.",
        }));
        blocks.push(json!({
            "id": "m1:question",
            "type": "resource",
            "resource": {
                "uri": "intent://question/1",
                "mimeType": "application/vnd.intent.question+json",
                "text": "{\"header\":\"Choice\"}"
            }
        }));
        let mut r = row(&blocks);
        let size = fit(&mut r, 480_000);
        assert_eq!(size, serialized_size(&r));
        assert!(size <= 480_000);
        let out = r["contentBlocks"].as_array().unwrap();
        assert!(
            out[0].get("bodyOmitted").is_none(),
            "earlier resource block survives while older text blocks can be stubbed"
        );
        assert_eq!(
            out[1]["bodyOmitted"], true,
            "oldest text block stubbed first"
        );
        assert!(
            out.last().unwrap().get("bodyOmitted").is_none(),
            "trailing question resource survives intact"
        );
        assert_eq!(
            out[out.len() - 2],
            json!({ "id": "m1:final", "type": "text", "text": "The actual final answer." }),
            "final answer text survives intact"
        );
    }
}
