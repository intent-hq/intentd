//! Reusable pagination contract (PROTOCOL §5.5 / R2-10).
//!
//! A single helper backing the paginated reads (`agent.getConversation`,
//! `event.query`, `file-tracking.loadCommits`, terminal/script historical
//! scrollback). The contract is: reverse-chronological backward paging
//! (newest page first, follow the token to older pages), a server-clamped
//! `limit` in `[1, 200]` defaulting to 50, and an **opaque** base64
//! continuation token (never a raw numeric offset on the wire).
//!
//! ## Append-stability
//! The token encodes the *oldest-indexed* boundary of the next (older) page
//! (`{"b": <index-from-oldest>}`). Because new items are always appended at the
//! newest end, an item's index counted from the oldest end never shifts under
//! appends, so following a token returns exactly the same older items
//! regardless of how many items were appended in the meantime (Q13). This holds
//! as long as items are not pruned from the oldest end between calls.
//!
//! The token's internal encoding is a private implementation detail: callers
//! and clients MUST treat it as opaque.

use base64::Engine as _;
use serde_json::{json, Value};

/// Default page size when the client omits `limit`.
pub(crate) const DEFAULT_PAGE_LIMIT: usize = 50;
/// Hard server-side cap on page size.
pub(crate) const MAX_PAGE_LIMIT: usize = 200;

/// Clamp a client-supplied `limit` into the contract range. `None` yields the
/// default (50); zero/negative clamp up to 1; values over the cap clamp down to
/// 200.
#[must_use]
pub fn clamp_limit(limit: Option<i64>) -> usize {
    match limit {
        None => DEFAULT_PAGE_LIMIT,
        Some(l) => usize::try_from(l.clamp(1, i64::try_from(MAX_PAGE_LIMIT).unwrap_or(i64::MAX)))
            .unwrap_or(MAX_PAGE_LIMIT),
    }
}

/// Encode an opaque continuation token from its internal JSON cursor.
fn encode_token(cursor: &Value) -> String {
    base64::engine::general_purpose::STANDARD_NO_PAD
        .encode(serde_json::to_vec(cursor).expect("cursor json is always serializable"))
}

/// Decode an opaque continuation token back into its JSON cursor. A malformed
/// token decodes to `None`, which callers treat as "start from the newest page".
fn decode_token(token: &str) -> Option<Value> {
    let bytes = base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(token)
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Encode an offset continuation token scoped to one list read (method plus
/// resource/filters).
pub(crate) fn encode_offset_token(scope: &Value, offset: usize) -> String {
    json!({ "version": 1, "scope": scope, "offset": offset }).to_string()
}

/// Decode an [`encode_offset_token`] token minted for `scope`; a malformed or
/// differently scoped token is `InvalidParams`.
pub(crate) fn decode_offset_token(token: &str, scope: &Value) -> intent_core::Result<usize> {
    serde_json::from_str::<Value>(token)
        .ok()
        .filter(|c| c.get("version") == Some(&json!(1)) && c.get("scope") == Some(scope))
        .and_then(|c| c.get("offset").and_then(Value::as_u64))
        .and_then(|q| usize::try_from(q).ok())
        .ok_or_else(|| {
            intent_core::Error::InvalidParams("invalid or mismatched nextToken".to_string())
        })
}

/// Page an `agent.getQueue` reply (PROTOCOL §5.5 "Paged queue reads"): keep
/// at most `limit` entries from the token's offset, trimmed to
/// [`intent_core::AGENT_QUEUE_PAGE_BUDGET_BYTES`], and add `queueLength`
/// (the whole queue) and `nextToken` (`null` after the last entry). A
/// refused reply (no `queue` entries visible) passes through with
/// `nextToken: null`. Entries keep their whole-queue `position`.
pub(crate) fn page_queue_reply(
    mut reply: Value,
    agent_id: &str,
    limit: Option<i64>,
    next_token: Option<&str>,
) -> intent_core::Result<Value> {
    let scope = json!(["agent.getQueue", agent_id]);
    let limit = clamp_page_limit(
        limit,
        intent_core::AGENT_QUEUE_DEFAULT_LIMIT,
        intent_core::AGENT_QUEUE_MAX_LIMIT,
    );
    let start = match next_token {
        None => 0,
        Some(token) => decode_offset_token(token, &scope)?,
    };
    let Some(obj) = reply.as_object_mut() else {
        return Ok(reply);
    };
    let entries = match obj.remove("queue") {
        Some(Value::Array(entries)) => entries,
        _ => Vec::new(),
    };
    let total = entries.len();
    if !obj.contains_key("queueLength") {
        obj.insert("queueLength".into(), json!(total));
    }
    let window: Vec<Value> = entries.into_iter().skip(start).take(limit).collect();
    let kept = fit_rows_to_budget(&window, intent_core::AGENT_QUEUE_PAGE_BUDGET_BYTES);
    let end = start.saturating_add(kept);
    let page: Vec<Value> = window.into_iter().take(kept).collect();
    obj.insert("queue".into(), Value::Array(page));
    obj.insert(
        "nextToken".into(),
        if end < total {
            json!(encode_offset_token(&scope, end))
        } else {
            Value::Null
        },
    );
    Ok(reply)
}

/// Clamp a list read's `limit` into `[1, max]`, `default` when absent.
#[must_use]
pub(crate) fn clamp_page_limit(limit: Option<i64>, default: usize, max: usize) -> usize {
    limit.map_or(default, |l| {
        usize::try_from(l.max(1)).unwrap_or(max).min(max)
    })
}

/// Keyset continuation token for lists ordered by `(createdAt, id)`
/// ascending: versioned JSON scoped to the list read (method plus the
/// resource and filters that select its rows, the `script_lists` cursor
/// style). The next page starts strictly after the pair.
pub(crate) fn encode_keyset_token(scope: &Value, created_at: &str, id: &str) -> String {
    json!({ "version": 1, "scope": scope, "created_at": created_at, "id": id }).to_string()
}

/// Decode an [`encode_keyset_token`] token minted for `scope`; a malformed
/// or differently scoped one is `InvalidParams` (a keyset list has no
/// sensible restart point).
pub(crate) fn decode_keyset_token(
    token: &str,
    scope: &Value,
) -> intent_core::Result<(String, String)> {
    let invalid =
        || intent_core::Error::InvalidParams("invalid or mismatched nextToken".to_string());
    let cursor: Value = serde_json::from_str(token).map_err(|_| invalid())?;
    if cursor.get("version") != Some(&json!(1)) || cursor.get("scope") != Some(scope) {
        return Err(invalid());
    }
    let created_at = cursor
        .get("created_at")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    let id = cursor
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    if created_at.is_empty() || id.is_empty() {
        return Err(invalid());
    }
    Ok((created_at.to_string(), id.to_string()))
}

/// How many leading `rows` fit `budget` serialized bytes (array commas
/// included). At least one row is always admitted, so a page never comes
/// back empty while rows remain.
pub(crate) fn fit_rows_to_budget<T: serde::Serialize>(rows: &[T], budget: usize) -> usize {
    let mut total = 2usize;
    for (i, row) in rows.iter().enumerate() {
        let size = serde_json::to_vec(row).map_or(0, |b| b.len()) + 1;
        if i > 0 && total.saturating_add(size) > budget {
            return i;
        }
        total = total.saturating_add(size);
    }
    rows.len()
}

/// The opaque backward continuation token whose next page ends (exclusive)
/// at `boundary`, counted from the oldest item — the same token
/// [`page_window`] mints, so it continues through any reader of that contract.
pub(crate) fn backward_page_token(boundary: usize) -> String {
    encode_token(&json!({ "b": boundary }))
}

/// Decode the oldest-indexed exclusive end carried by a backward page token.
/// Malformed and non-backward tokens return `None`, matching [`page_window`]'s
/// behavior of restarting from the newest page.
pub(crate) fn backward_page_boundary(token: &str) -> Option<usize> {
    usize::try_from(decode_token(token)?.get("b").and_then(Value::as_u64)?).ok()
}

/// The half-open `start..end` slice (in the source's oldest→newest order) that
/// makes up the requested page, plus the token for the next (older) page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageWindow {
    pub start: usize,
    pub end: usize,
    pub next_token: Option<String>,
}

/// Resolve the page window over a chronological (oldest→newest) collection of
/// `len` items. The first page (no token) is the newest `limit` items; each
/// `next_token` walks one `limit`-sized page older. Returns `next_token` only
/// while older items remain.
pub fn page_window(len: usize, limit: Option<i64>, token: Option<&str>) -> PageWindow {
    let limit = clamp_limit(limit);
    // `end` is the exclusive upper bound (oldest-indexed) of this page; absent a
    // token we start at the newest end. Clamp to `len` so a stale token against
    // a shrunk collection degrades gracefully rather than panicking.
    let end = token
        .and_then(backward_page_boundary)
        .map_or(len, |boundary| boundary.min(len));
    let start = end.saturating_sub(limit);
    let next_token = if start > 0 {
        Some(encode_token(&json!({ "b": start })))
    } else {
        None
    };
    PageWindow {
        start,
        end,
        next_token,
    }
}

/// A seek page window (`agent.getConversation` `aroundMessageId` and its
/// forward continuations): the `start..end` slice plus BOTH continuation
/// tokens — `next_token` walks older history using the standard backward
/// cursor (`{"b": ..}`), so the older chain resolves through [`page_window`]
/// exactly like ordinary paging, while `prev_token` walks newer toward the
/// live tail using a forward cursor (`{"f": <start-from-oldest>}`). Both
/// cursors index from the oldest end, so both are append-stable (Q13), and
/// both are opaque base64 on the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SeekPageWindow {
    pub start: usize,
    pub end: usize,
    pub next_token: Option<String>,
    pub prev_token: Option<String>,
}

/// Build a [`SeekPageWindow`] over `start..end`, minting the older token while
/// rows remain below `start` and the newer token while rows remain at/after
/// `end`.
fn seek_window(len: usize, start: usize, end: usize) -> SeekPageWindow {
    SeekPageWindow {
        start,
        end,
        next_token: (start > 0).then(|| encode_token(&json!({ "b": start }))),
        prev_token: (end < len).then(|| encode_token(&json!({ "f": end }))),
    }
}

/// Resolve the page window centered on `index` (0-based, oldest→newest) — the
/// `aroundMessageId` seek. Half the page budget goes to rows older than the
/// target and the rest to the target and newer rows, clamped at either edge so
/// the page stays full whenever `len >= limit`; the target index is always
/// inside `start..end` (given `index < len`).
pub(crate) fn page_window_around(len: usize, limit: Option<i64>, index: usize) -> SeekPageWindow {
    let limit = clamp_limit(limit);
    let start = index.min(len).saturating_sub(limit / 2);
    let end = (start + limit).min(len);
    let start = end.saturating_sub(limit);
    seek_window(len, start, end)
}

/// Try to resolve `token` as a forward continuation cursor (`{"f": ..}`)
/// minted by a seek page's `prev_token`. Returns `None` for backward or
/// malformed tokens, which callers fall through to the [`page_window`]
/// contract — so pre-existing backward tokens keep byte-identical behavior.
pub(crate) fn forward_page_window(
    len: usize,
    limit: Option<i64>,
    token: &str,
) -> Option<SeekPageWindow> {
    let f = usize::try_from(decode_token(token)?.get("f").and_then(Value::as_u64)?)
        .expect("value fits in usize");
    let limit = clamp_limit(limit);
    let start = f.min(len);
    let end = (start + limit).min(len);
    Some(seek_window(len, start, end))
}

/// Admission anchor for [`budget_page`] — which end of a page the byte
/// budget grows from, mirroring the direction its consumer walks:
///
/// - `Newest`: legacy backward pages (client walks newest→oldest), so the
///   newest suffix is kept and the oldest rows are dropped.
/// - `Oldest`: forward (`prevToken`-minted) continuations (client walks
///   oldest→newest toward the live tail), so the oldest prefix is kept.
/// - `Target(pos)`: seek pages (`aroundMessageId` / `aroundIndex`) — `pos`
///   is the target's position WITHIN the page slice; the target is always
///   kept (even alone over budget) and the page grows outward from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetAnchor {
    Newest,
    Oldest,
    Target(usize),
}

/// Trim a page to a byte budget (the §5.5 slim page budget): given each
/// row's serialized size, return the kept contiguous `lo..hi` subrange of
/// the page slice. The anchor row is always admitted — a single row over
/// budget still serves alone (never an empty page, no infinite loop) — and
/// further rows are admitted only while the cumulative size stays within
/// `budget`, stopping at the first row that would exceed it (pages stay
/// contiguous; rows are never skipped over). `Target` grows outward
/// alternating older-first (mirroring the unbudgeted half-older split);
/// each direction stops independently at its first non-fitting row.
#[must_use]
pub fn budget_page(sizes: &[usize], anchor: BudgetAnchor, budget: usize) -> (usize, usize) {
    let n = sizes.len();
    if n == 0 {
        return (0, 0);
    }
    match anchor {
        BudgetAnchor::Newest => {
            let mut lo = n;
            let mut total = 0usize;
            while lo > 0 {
                let s = sizes[lo - 1];
                if lo != n && total.saturating_add(s) > budget {
                    break;
                }
                total = total.saturating_add(s);
                lo -= 1;
            }
            (lo, n)
        }
        BudgetAnchor::Oldest => {
            let mut hi = 0;
            let mut total = 0usize;
            while hi < n {
                let s = sizes[hi];
                if hi != 0 && total.saturating_add(s) > budget {
                    break;
                }
                total = total.saturating_add(s);
                hi += 1;
            }
            (0, hi)
        }
        BudgetAnchor::Target(pos) => {
            let pos = pos.min(n - 1);
            let mut lo = pos;
            let mut hi = pos + 1;
            let mut total = sizes[pos];
            let mut can_older = lo > 0;
            let mut can_newer = hi < n;
            while can_older || can_newer {
                if can_older {
                    let s = sizes[lo - 1];
                    if total.saturating_add(s) <= budget {
                        total = total.saturating_add(s);
                        lo -= 1;
                        can_older = lo > 0;
                    } else {
                        can_older = false;
                    }
                }
                if can_newer {
                    let s = sizes[hi];
                    if total.saturating_add(s) <= budget {
                        total = total.saturating_add(s);
                        hi += 1;
                        can_newer = hi < n;
                    } else {
                        can_newer = false;
                    }
                }
            }
            (lo, hi)
        }
    }
}

/// Re-mint the backward continuation token after a budget trim moved a
/// page's effective start: `{"b": start}` while older rows remain. Same
/// cursor shape as [`page_window`], so the resumed page picks up exactly at
/// the first excluded (older) row.
#[must_use]
pub fn remint_backward_token(start: usize) -> Option<String> {
    (start > 0).then(|| encode_token(&json!({ "b": start })))
}

/// Re-mint the forward continuation token after a budget trim moved a
/// page's effective end: `{"f": end}` while newer rows remain. Same cursor
/// shape as [`seek_window`], so the resumed page picks up exactly at the
/// first excluded (newer) row.
pub(crate) fn remint_forward_token(end: usize, len: usize) -> Option<String> {
    (end < len).then(|| encode_token(&json!({ "f": end })))
}

/// Serialized JSON byte size of one served row, for the §5.5 slim page
/// budget. Counted through a discarding writer so no page-sized string is
/// allocated just to be measured; a row that fails to serialize measures 0
/// and is admitted (fail-open, matching [`intent_core::slim_body_size`]).
/// Shared by the paginated read (`agent_ops`) and the seq-0 chat snapshot's
/// live-turn merge (`intent-transport`), so both sides of the budget agree
/// on what a row weighs.
pub fn serialized_size<T: serde::Serialize>(row: &T) -> usize {
    struct CountingSink(usize);
    impl std::io::Write for CountingSink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut sink = CountingSink(0);
    serde_json::to_writer(&mut sink, row).map_or(0, |()| sink.0)
}

/// A page of items plus the opaque token for the next (older) page.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_token: Option<String>,
}

/// Paginate a chronological (oldest→newest) slice into a newest→oldest page.
/// Items within the returned page are ordered newest-first; `next_token` follows
/// the contract in [`page_window`].
#[cfg(test)]
pub(crate) fn paginate_slice<T: Clone>(
    source: &[T],
    limit: Option<i64>,
    token: Option<&str>,
) -> Page<T> {
    let win = page_window(source.len(), limit, token);
    let items = source[win.start..win.end].iter().rev().cloned().collect();
    Page {
        items,
        next_token: win.next_token,
    }
}

/// Paginate a plaintext scrollback buffer into a newest→oldest page of lines,
/// returning the `{ items, nextToken }` envelope used by the terminal/script
/// historical-output reads. Trailing blank lines are trimmed (mirroring the
/// legacy formatted reads) before paging; the per-page size follows the standard
/// clamp (default 50, max 200) and the token is append-stable per [`page_window`].
#[expect(
    clippy::must_use_candidate,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn paginate_text_lines(text: &str, limit: Option<i64>, token: Option<&str>) -> Value {
    let mut lines: Vec<&str> = text.split('\n').collect();
    while lines.last().is_some_and(|l| l.trim().is_empty()) {
        lines.pop();
    }
    let (win, cut) = text_page_window(lines.len(), limit, token);
    let mut window = lines[win.start..win.end].to_vec();
    if let (Some(cut), Some(last)) = (cut, window.last_mut()) {
        *last = &last[..floor_char_boundary(last, cut)];
    }
    bound_text_page(&window, win.start, win.next_token)
}

/// [`page_window`] for text pages, plus the in-line resume offset a
/// [`bound_text_page`] token may carry: `{"b": end, "c": k}` means the
/// window's newest line (index `end - 1`) still has its first `k` bytes to
/// serve. Callers cut that line to `[..k]` (on a UTF-8 boundary) before
/// budgeting the page.
#[must_use]
pub fn text_page_window(
    len: usize,
    limit: Option<i64>,
    token: Option<&str>,
) -> (PageWindow, Option<usize>) {
    let win = page_window(len, limit, token);
    let cut = token.and_then(decode_token).and_then(|v| {
        let boundary = usize::try_from(v.get("b")?.as_u64()?).ok()?;
        let cut = usize::try_from(v.get("c")?.as_u64()?).ok()?;
        (boundary == win.end && win.end > win.start).then_some(cut)
    });
    (win, cut)
}

/// The largest UTF-8 boundary in `text` at or below `index`.
#[must_use]
pub fn floor_char_boundary(text: &str, index: usize) -> usize {
    let mut i = index.min(text.len());
    while !text.is_char_boundary(i) {
        i -= 1;
    }
    i
}

/// The `{ items, nextToken, lineContinues? }` envelope for one text page
/// window (`window` oldest→newest, starting at line `start`), within
/// [`OUTPUT_TAIL_MAX_JSON_BYTES`] of JSON-escaped line text. Lines are taken
/// newest first; when the budget stops the walk, `nextToken` resumes at the
/// first line left out. A newest line too big on its own is served as its
/// last bytes that fit (split on a UTF-8 boundary) with `lineContinues:
/// true`, and `nextToken` resumes inside that line: the next page's newest
/// item is the line's earlier part. Prepending each continued piece to the
/// previous page's oldest item rebuilds every line exactly; no byte is lost.
#[must_use]
pub fn bound_text_page<S: AsRef<str>>(
    window: &[S],
    start: usize,
    next_token: Option<String>,
) -> Value {
    let mut items: Vec<Value> = Vec::new();
    let mut used = 0usize;
    let mut first_kept = start + window.len();
    let mut resume_in_line = None;
    for line in window.iter().rev() {
        let line = line.as_ref();
        let len = line.chars().map(json_escaped_len).sum::<usize>() + 3;
        if used + len > OUTPUT_TAIL_MAX_JSON_BYTES {
            if items.is_empty() {
                let (tail, _) = tail_within_json_bytes(line, OUTPUT_TAIL_MAX_JSON_BYTES - 3);
                items.push(Value::from(tail));
                resume_in_line = Some((first_kept, line.len() - tail.len()));
            }
            break;
        }
        used += len;
        items.push(Value::from(line));
        first_kept -= 1;
    }
    let next_token = match resume_in_line {
        Some((end, cut)) => Some(encode_token(&json!({ "b": end, "c": cut }))),
        None if first_kept > start => remint_backward_token(first_kept),
        None => next_token,
    };
    let mut page = json!({ "items": items, "nextToken": next_token });
    if resume_in_line.is_some() {
        page["lineContinues"] = Value::Bool(true);
    }
    page
}

/// Fit one list row in `budget` serialized bytes by dropping its largest
/// top-level fields (never the `keep` keys), largest first, each replaced
/// with `<field>Omitted: true` and `<field>Bytes` (a string's UTF-8 length,
/// otherwise its JSON size). Returns whether anything was omitted; rows
/// already within budget are left untouched.
pub fn bound_row(row: &mut Value, budget: usize, keep: &[&str]) -> bool {
    if serialized_size(row) <= budget {
        return false;
    }
    let Some(obj) = row.as_object_mut() else {
        return false;
    };
    let mut fields: Vec<(usize, String)> = obj
        .iter()
        .filter(|(k, _)| !keep.contains(&k.as_str()))
        .map(|(k, v)| (serialized_size(v), k.clone()))
        .collect();
    fields.sort_by(|a, b| b.cmp(a));
    let mut omitted = false;
    for (_, field) in fields {
        let Some(value) = obj.remove(&field) else {
            continue;
        };
        let bytes = value
            .as_str()
            .map_or_else(|| serialized_size(&value), str::len);
        obj.insert(format!("{field}Omitted"), Value::Bool(true));
        obj.insert(format!("{field}Bytes"), Value::from(bytes));
        omitted = true;
        if serialized_size(&Value::Object(obj.clone())) <= budget {
            break;
        }
    }
    omitted
}

/// Budget, in JSON-escaped bytes, for one text tail in a read reply
/// (`script.output`, `script.run`'s `output`, `terminal.readOutput`): the
/// shared 480,000-byte page budget, so the frame stays under 512,000 bytes.
pub const OUTPUT_TAIL_MAX_JSON_BYTES: usize = 480_000;

/// Bytes `c` takes inside a JSON string as `serde_json` writes it.
fn json_escaped_len(c: char) -> usize {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
        c if u32::from(c) < 0x20 => 6,
        c => c.len_utf8(),
    }
}

/// The newest suffix of `text` whose JSON-escaped size fits `budget`, and
/// whether anything was dropped. A cut inside a line moves past that line's
/// newline (when the kept part has one) so the tail begins on a whole line.
#[expect(
    clippy::must_use_candidate,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn tail_within_json_bytes(text: &str, budget: usize) -> (&str, bool) {
    let mut used = 0usize;
    let mut start = text.len();
    for (i, c) in text.char_indices().rev() {
        let len = json_escaped_len(c);
        if used + len > budget {
            let kept = &text[start..];
            if c == '\n' {
                return (kept, true);
            }
            let kept = kept
                .find('\n')
                .filter(|n| n + 1 < kept.len())
                .map_or(kept, |n| &kept[n + 1..]);
            return (kept, true);
        }
        used += len;
        start = i;
    }
    (text, false)
}

/// Encode an opaque continuation token for offset/skip-style backward paging
/// (used by the store-backed `event.query` and git `file-tracking.loadCommits`
/// reads, whose sources are already newest-first and expose a native
/// `LIMIT`/`OFFSET`). The wire form is opaque base64; the internal
/// `{ "o": <offset> }` is a private detail clients MUST NOT depend on.
///
/// Unlike [`page_window`], offset paging anchors on the *newest* end, so it is
/// not append-stable against inserts at the newest end — appropriate for
/// time-windowed event queries and immutable commit history, where the live
/// tail is read separately (Q13).
pub(crate) fn offset_token(next_offset: usize) -> String {
    encode_token(&json!({ "o": next_offset }))
}

/// Decode an offset-style continuation token into its offset. A missing or
/// malformed token starts from offset 0 (the newest page).
pub(crate) fn parse_offset(token: Option<&str>) -> usize {
    token
        .and_then(decode_token)
        .and_then(|v| v.get("o").and_then(Value::as_u64))
        .map_or(0, |n| usize::try_from(n).expect("value fits in usize"))
}

#[cfg(test)]
mod tests;
