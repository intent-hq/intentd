//! Token-usage tallying for the workspace `TokenUsage` snapshot (§5.23 / §19.1),
//! shared by the end-of-turn live update (primary) and the daemon-internal
//! periodic reconciliation scan.
//!
//! **Live-primary / scan-reconciliation split**: the end-of-turn live update
//! (`agent_session.rs`) persists each session's cumulative usage snapshot and
//! re-aggregates immediately, so the workspace tally is fresh at every turn
//! end. The 300 s scan loop (in `lib.rs`, alongside the PR refresh loop) is a
//! reconciliation pass: per-session tallies combine the recreate baseline and
//! the stored snapshot when either is present ([`agent_token_tally`]) and fall
//! back to legacy per-message usage summing only for sessions that never
//! reported end-of-turn usage. The
//! aggregation here is pure and side-effect free so it is unit-testable
//! without a store or bus; only the read + `workspace:tokenUsage-changed` event
//! cross the wire (the scan itself has no RPC, §6.8).

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet};

use intent_acp::session::Usage;
use intent_core::{
    token_usage_reported, TokenUsage, TokenUsageCrossFilterRow, TokenUsageTotals, UsageCost,
    TOKEN_USAGE_MAX_AGENTS, TOKEN_USAGE_OTHER_AGENT_ID,
};
use serde_json::Value;

/// Model key used when an agent session has no recorded model (§5.23 fallback).
pub(crate) const UNKNOWN_MODEL: &str = "unknown";

/// Provider key used when a session's provider is unknowable (§5.36 fallback).
/// Same `"unknown"` sentinel as [`UNKNOWN_MODEL`] — the two usage-stats
/// dimensions share the value, but the alias keeps provider-side call sites
/// readable.
pub(crate) const UNKNOWN_PROVIDER: &str = UNKNOWN_MODEL;

/// One agent's contribution to the workspace tally: its `agent-{uuid}` id, the
/// effective model name, and the summed per-turn counters.
#[derive(Debug, Clone, PartialEq)]
pub struct AgentTokenTally {
    pub agent_id: String,
    pub model: String,
    pub totals: TokenUsageTotals,
}

/// Add `rhs` into `lhs` counter-by-counter (saturating, so a pathological tally
/// can never panic on overflow). The optional `cost` is NOT folded here:
/// bucket-level cost accumulation is currency-aware and lives in
/// [`CostBucket`] (the roll-up) / [`UsageCost::merge`] (the pairwise
/// baseline+snapshot fold). Also the SUM operation for providers whose
/// end-of-turn reports are per-turn/last-request rather than cumulative
/// (see [`crate::usage_semantics`]).
pub(crate) fn add_totals(lhs: &mut TokenUsageTotals, rhs: &TokenUsageTotals) {
    lhs.input_tokens = lhs.input_tokens.saturating_add(rhs.input_tokens);
    lhs.output_tokens = lhs.output_tokens.saturating_add(rhs.output_tokens);
    lhs.cache_read_tokens = lhs.cache_read_tokens.saturating_add(rhs.cache_read_tokens);
    lhs.cache_creation_tokens = lhs
        .cache_creation_tokens
        .saturating_add(rhs.cache_creation_tokens);
    lhs.thought_tokens = lhs.thought_tokens.saturating_add(rhs.thought_tokens);
}

/// Currency-aware cost accumulator for one roll-up bucket (`totals`, one
/// `byAgentId` entry, one `byModel` entry): amounts sum per ISO 4217 code and
/// the bucket resolves to the currency with the largest sum. Mixing
/// currencies inside a bucket is pathological (an agent switching providers
/// mid-workspace) — picking the dominant currency keeps the wire shape a
/// single figure rather than inventing a conversion. A bucket with no
/// reported cost resolves to `None` (never a fabricated zero).
#[derive(Default)]
struct CostBucket(BTreeMap<String, f64>);

impl CostBucket {
    /// Non-finite amounts are ignored: a `NaN` would win `resolve`'s
    /// `total_cmp` (it sorts above every finite value) and then serialize as
    /// `null`, a shape the protocol does not describe.
    fn add(&mut self, cost: Option<&UsageCost>) {
        if let Some(cost) = cost.filter(|c| c.amount.is_finite()) {
            *self.0.entry(cost.currency.clone()).or_insert(0.0) += cost.amount;
        }
    }

    fn resolve(self) -> Option<UsageCost> {
        self.0
            .into_iter()
            .filter(|(_, amount)| amount.is_finite())
            .max_by(|a, b| a.1.total_cmp(&b.1))
            .map(|(currency, amount)| UsageCost { amount, currency })
    }
}

/// Roll per-agent tallies up into the materialized `TokenUsage` snapshot:
/// `byAgentId` keyed by `agent-{uuid}`, `byModel` keyed by the effective model
/// name (`"unknown"` fallback), plus the workspace-wide `totals`. `lastScanAt`
/// is stamped by the caller (the scan job records the RFC-3339 scan time).
/// Provider-reported costs (§5.23) accumulate per bucket via [`CostBucket`];
/// buckets no contributing session reported a cost for stay cost-less.
pub(crate) fn aggregate_token_usage(tallies: &[AgentTokenTally]) -> TokenUsage {
    let mut usage = TokenUsage::default();
    let mut totals_cost = CostBucket::default();
    let mut agent_costs: BTreeMap<String, CostBucket> = BTreeMap::new();
    let mut model_costs: BTreeMap<String, CostBucket> = BTreeMap::new();
    for tally in tallies {
        add_totals(&mut usage.totals, &tally.totals);
        add_totals(
            usage.by_agent_id.entry(tally.agent_id.clone()).or_default(),
            &tally.totals,
        );
        let model = if tally.model.is_empty() {
            UNKNOWN_MODEL.to_string()
        } else {
            tally.model.clone()
        };
        add_totals(
            usage.by_model.entry(model.clone()).or_default(),
            &tally.totals,
        );
        totals_cost.add(tally.totals.cost.as_ref());
        agent_costs
            .entry(tally.agent_id.clone())
            .or_default()
            .add(tally.totals.cost.as_ref());
        model_costs
            .entry(model)
            .or_default()
            .add(tally.totals.cost.as_ref());
    }
    usage.totals.cost = totals_cost.resolve();
    for (agent_id, bucket) in agent_costs {
        if let Some(entry) = usage.by_agent_id.get_mut(&agent_id) {
            entry.cost = bucket.resolve();
        }
    }
    for (model, bucket) in model_costs {
        if let Some(entry) = usage.by_model.get_mut(&model) {
            entry.cost = bucket.resolve();
        }
    }
    usage
}

/// Build `TokenUsage::agent_names` (§5.23): one entry per agent whose
/// `by_agent_id` bucket reports usage (any non-zero counter or a cost) and
/// whose session name is non-empty after trimming. The recompute seeds a
/// (possibly all-zero) bucket for every session, so the usage check — not
/// key presence — keeps names for usage-less sessions off the wire.
pub(crate) fn agent_names<'a>(
    by_agent_id: &BTreeMap<String, TokenUsageTotals>,
    sessions: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> BTreeMap<String, String> {
    sessions
        .into_iter()
        .filter_map(|(agent_id, name)| {
            let name = name.trim();
            let has_usage = by_agent_id
                .get(agent_id)
                .is_some_and(|totals| *totals != TokenUsageTotals::default());
            (!name.is_empty() && has_usage).then(|| (agent_id.to_string(), name.to_string()))
        })
        .collect()
}

/// Bound `usage`'s per-agent projections (`by_agent_id`, `by_agent_model`,
/// `agent_names`) to at most [`TOKEN_USAGE_MAX_AGENTS`] individual agents plus
/// one synthetic [`TOKEN_USAGE_OTHER_AGENT_ID`] rollup bucket (PROTOCOL §5.23).
///
/// Workspaces with `<= TOKEN_USAGE_MAX_AGENTS` distinct non-other agents pass
/// through unchanged, and calling this on an already-bounded snapshot is a
/// no-op (idempotent). `totals` and `by_model` stay exact, and reducing
/// `by_agent_id` or `by_agent_model` still reproduces `totals` and `by_model`.
pub(crate) fn bound_token_usage(usage: &mut TokenUsage) {
    bound_token_usage_to(usage, TOKEN_USAGE_MAX_AGENTS);
}

#[derive(Default)]
struct OtherModelRollup {
    totals: TokenUsageTotals,
    cost: CostBucket,
    human_messages: u64,
    agent_messages: u64,
}

fn other_agents_label(count: usize) -> String {
    if count == 1 {
        "Other (1 agent)".to_string()
    } else {
        format!("Other ({count} agents)")
    }
}

pub(crate) fn bound_token_usage_to(usage: &mut TokenUsage, max_agents: usize) {
    let mut non_other_ids: HashSet<String> = usage
        .by_agent_id
        .keys()
        .filter(|id| id.as_str() != TOKEN_USAGE_OTHER_AGENT_ID)
        .cloned()
        .collect();
    if let Some(rows) = &usage.by_agent_model {
        for row in rows {
            if row.agent_id != TOKEN_USAGE_OTHER_AGENT_ID {
                non_other_ids.insert(row.agent_id.clone());
            }
        }
    }
    if non_other_ids.len() <= max_agents {
        return;
    }

    let mut message_counts: HashMap<String, u64> = HashMap::new();
    let mut has_cell_activity: HashSet<String> = HashSet::new();
    if let Some(rows) = &usage.by_agent_model {
        for row in rows {
            if row.agent_id == TOKEN_USAGE_OTHER_AGENT_ID {
                continue;
            }
            let msgs = row.human_messages.saturating_add(row.agent_messages);
            if msgs > 0 || row.totals != TokenUsageTotals::default() {
                has_cell_activity.insert(row.agent_id.clone());
                let entry = message_counts.entry(row.agent_id.clone()).or_insert(0);
                *entry = entry.saturating_add(msgs);
            }
        }
    }

    let mut active: Vec<(String, u64, u64, u64)> = Vec::new();
    let mut inactive: HashSet<String> = HashSet::new();
    for id in non_other_ids {
        let totals = usage.by_agent_id.get(&id);
        let has_totals = totals.is_some_and(|t| *t != TokenUsageTotals::default());
        let msgs = message_counts.get(&id).copied().unwrap_or(0);
        if has_totals || has_cell_activity.contains(&id) {
            let processed = totals.map_or(0, |t| {
                t.input_tokens
                    .saturating_add(t.output_tokens)
                    .saturating_add(t.thought_tokens)
            });
            let cache = totals.map_or(0, |t| {
                t.cache_read_tokens.saturating_add(t.cache_creation_tokens)
            });
            active.push((id, processed, cache, msgs));
        } else {
            inactive.insert(id);
        }
    }

    if !inactive.is_empty() {
        usage.by_agent_id.retain(|id, _| !inactive.contains(id));
        usage.agent_names.retain(|id, _| !inactive.contains(id));
        if let Some(rows) = &mut usage.by_agent_model {
            rows.retain(|row| !inactive.contains(&row.agent_id));
        }
    }

    if active.len() <= max_agents {
        return;
    }

    active.sort_by(|a, b| {
        (Reverse(a.1), Reverse(a.2), Reverse(a.3), a.0.as_str()).cmp(&(
            Reverse(b.1),
            Reverse(b.2),
            Reverse(b.3),
            b.0.as_str(),
        ))
    });

    let overflow_count = active.len().saturating_sub(max_agents);
    let kept_ids: HashSet<String> = active
        .into_iter()
        .take(max_agents)
        .map(|(id, _, _, _)| id)
        .collect();
    rollup_overflow_agents(usage, &kept_ids, overflow_count, max_agents);
}

fn rollup_overflow_agents(
    usage: &mut TokenUsage,
    kept_ids: &HashSet<String>,
    overflow_count: usize,
    max_agents: usize,
) {
    let mut other_totals = TokenUsageTotals::default();
    let mut other_cost = CostBucket::default();
    let mut next_by_agent = BTreeMap::new();
    for (id, entry) in std::mem::take(&mut usage.by_agent_id) {
        if kept_ids.contains(&id) {
            next_by_agent.insert(id, entry);
        } else {
            add_totals(&mut other_totals, &entry);
            other_cost.add(entry.cost.as_ref());
        }
    }
    other_totals.cost = other_cost.resolve();
    next_by_agent.insert(TOKEN_USAGE_OTHER_AGENT_ID.to_string(), other_totals);
    usage.by_agent_id = next_by_agent;

    if let Some(rows) = &mut usage.by_agent_model {
        let mut kept_rows = Vec::with_capacity(rows.len().min(max_agents.saturating_mul(2) + 8));
        let mut other_by_model: BTreeMap<String, OtherModelRollup> = BTreeMap::new();
        for row in std::mem::take(rows) {
            if kept_ids.contains(&row.agent_id) {
                kept_rows.push(row);
            } else {
                let bucket = other_by_model.entry(row.model).or_default();
                add_totals(&mut bucket.totals, &row.totals);
                bucket.cost.add(row.totals.cost.as_ref());
                bucket.human_messages = bucket.human_messages.saturating_add(row.human_messages);
                bucket.agent_messages = bucket.agent_messages.saturating_add(row.agent_messages);
            }
        }
        for (model, mut bucket) in other_by_model {
            bucket.totals.cost = bucket.cost.resolve();
            kept_rows.push(TokenUsageCrossFilterRow {
                agent_id: TOKEN_USAGE_OTHER_AGENT_ID.to_string(),
                model,
                totals: bucket.totals,
                human_messages: bucket.human_messages,
                agent_messages: bucket.agent_messages,
            });
        }
        kept_rows.sort_by(|a, b| {
            a.agent_id
                .cmp(&b.agent_id)
                .then_with(|| a.model.cmp(&b.model))
        });
        *rows = kept_rows;
    }

    usage.agent_names.retain(|id, _| kept_ids.contains(id));
    usage.agent_names.insert(
        TOKEN_USAGE_OTHER_AGENT_ID.to_string(),
        other_agents_label(overflow_count),
    );
}

/// Map one end-of-turn ACP `Usage` report into [`TokenUsageTotals`].
///
/// **Report semantics are provider-keyed** (intent-hq/intent#3794, #3795):
/// the ACP `unstable_end_turn_token_usage` extension documents its counters
/// as totals "across all turns" of the ACP session — for compliant providers
/// each mapped report REPLACES the session's previous snapshot — but some
/// adapters send per-turn or last-request counters instead, whose reports
/// SUM into the snapshot. The classification lives in
/// [`crate::usage_semantics`]; the replace-vs-sum choice is applied by the
/// callers at the accounting seam (`persist_turn_token_usage` /
/// `record_turn_usage_stats`). Either way the STORED snapshot stays
/// cumulative-per-ACP-session.
///
/// Field mapping: `cachedReadTokens` → `cacheReadTokens`,
/// `cachedWriteTokens` → `cacheCreationTokens` and `thoughtTokens` →
/// `thoughtTokens`; absent optional counters map to zero. `totalTokens` is
/// dropped (it is derivable) — EXCEPT for a totals-only report
/// (`totalTokens > 0` with every breakdown zero), which codex-rs
/// synthesizes on context-limit conditions (`fill_to_context_window()`,
/// intent-hq/intent#3795). Dropping the total there would make the report
/// read as all-zero — i.e. as "no report"
/// ([`intent_core::token_usage_reported`]) —
/// silently losing real consumption from the session tally and the hourly
/// stats delta. The total is preserved as degraded INPUT-attributed usage:
/// the synthesized figure is the context fill-up DELTA —
/// `fill_to_context_window()` sets the forwarded `last_token_usage.
/// total_tokens` to `max(0, context_window − previous_total)`; the full
/// window arrives only via `full_context_window()` on fresh info — which
/// is unaccounted context growth and thus input-dominated, and attributing
/// it to one existing counter keeps the wire/store shape unchanged while
/// the standard all-counter sum still equals the reported total exactly.
/// A delta also composes safely with codex's `LastRequest` SUM semantics
/// (no over-count on repeated context-limit turns; a zero delta stays
/// all-zero, i.e. still "no report"). Should a Cumulative-semantics
/// provider ever emit this shape, the preserved total would REPLACE the
/// snapshot input-attributed and the next report's per-counter clamped
/// delta could misattribute between counters for that one turn — accepted
/// degraded behavior; no known Cumulative provider emits totals-only
/// reports.
///
/// **Recreate baseline** (monorepo#737): the stored snapshot is cumulative
/// per *ACP* session (in every semantics mode), so when the
/// resume-impossible fallback recreates the ACP session, the fresh session
/// restarts from zero. The store banks the outgoing session's snapshot into
/// `token_usage_baseline` atomically with the id swap
/// (`Store::replace_acp_session_id`); the agent's effective total is then
/// `baseline + snapshot` (see [`agent_token_tally`]) — this fold is
/// mode-independent because it operates on the stored snapshot, never on
/// raw reports.
pub(crate) fn snapshot_from_turn_usage(usage: &Usage) -> TokenUsageTotals {
    let mut totals = TokenUsageTotals {
        input_tokens: usage.input_tokens,
        output_tokens: usage.output_tokens,
        cache_read_tokens: usage.cached_read_tokens.unwrap_or(0),
        cache_creation_tokens: usage.cached_write_tokens.unwrap_or(0),
        thought_tokens: usage.thought_tokens.unwrap_or(0),
        // Cost rides on a separate ACP `usage_update` notification, not the
        // end-of-turn report; the caller stamps it onto the snapshot.
        cost: None,
    };
    let breakdowns_zero = totals.input_tokens == 0
        && totals.output_tokens == 0
        && totals.cache_read_tokens == 0
        && totals.cache_creation_tokens == 0
        && totals.thought_tokens == 0;
    if breakdowns_zero && usage.total_tokens > 0 {
        // Totals-only report (#3795): preserve the total as degraded
        // input-attributed usage instead of an all-zero "no report".
        totals.input_tokens = usage.total_tokens;
    }
    totals
}

/// One agent's tally for the workspace roll-up (§5.23): the effective total
/// is `baseline + snapshot`, component-wise, where either part may be absent.
/// The `baseline` banks the cumulative totals of ACP sessions folded away by
/// a recreate (monorepo#737) and the `snapshot` is the current ACP session's
/// cumulative end-of-turn report (see [`snapshot_from_turn_usage`]), so their
/// sum never double-counts. A baseline WITHOUT a snapshot uses the baseline
/// alone — never baseline + message sums, since the pre-recreate snapshot
/// already superseded the message metadata. Only when neither part carries a
/// token report (both absent, or present with all-zero counters — the shape a
/// cost-only `usage_update` persist leaves behind for a provider that never
/// sends an end-of-turn token report) does the tally fall back to summing
/// per-message usage metadata via [`agent_token_tally_from_contents`]; any
/// cost reported on the absent-counter parts still rides along, so a
/// cost-only report never zeroes a fallback session's counters
/// ([`intent_core::token_usage_reported`] keeps the store-side hydration
/// decision in lockstep).
#[must_use]
pub fn agent_token_tally(
    agent_id: &str,
    model: Option<&str>,
    baseline: Option<&TokenUsageTotals>,
    snapshot: Option<&TokenUsageTotals>,
    contents: &[serde_json::Value],
) -> AgentTokenTally {
    // Cost combines with the same never-double-count rule as the counters
    // (§5.23): the baseline banks folded-away ACP sessions, the snapshot is
    // the current one.
    let cost = UsageCost::merge(
        baseline.and_then(|b| b.cost.as_ref()),
        snapshot.and_then(|s| s.cost.as_ref()),
    );
    if !token_usage_reported(baseline, snapshot) {
        let mut tally = agent_token_tally_from_contents(agent_id, model, contents);
        tally.totals.cost = cost;
        return tally;
    }
    let mut totals = baseline.cloned().unwrap_or_default();
    if let Some(snapshot) = snapshot {
        add_totals(&mut totals, snapshot);
    }
    totals.cost = cost;
    AgentTokenTally {
        agent_id: agent_id.to_string(),
        model: model.unwrap_or("").to_string(),
        totals,
    }
}

/// Lightweight token tally from extracted usage data (finding F2: avoid full
/// `AgentSession` hydration). Takes an `agent_id`, model, and the message content
/// JSON list (usage metadata is embedded in each content block).
pub(crate) fn agent_token_tally_from_contents(
    agent_id: &str,
    model: Option<&str>,
    contents: &[serde_json::Value],
) -> AgentTokenTally {
    let mut totals = TokenUsageTotals::default();
    for content in contents {
        if let Some(usage) = extract_message_usage(content) {
            add_totals(&mut totals, &usage);
        }
    }
    AgentTokenTally {
        agent_id: agent_id.to_string(),
        model: model.unwrap_or("").to_string(),
        totals,
    }
}

/// Extract a `TokenUsageTotals` from a message content block's optional `usage`
/// object (top-level or under `_meta`). Returns `None` when neither carries a
/// usage object, so messages without usage metadata contribute nothing.
fn extract_message_usage(content: &Value) -> Option<TokenUsageTotals> {
    let usage = content
        .get("usage")
        .or_else(|| content.get("_meta").and_then(|m| m.get("usage")))?;
    let field = |key: &str| usage.get(key).and_then(Value::as_u64).unwrap_or(0);
    Some(TokenUsageTotals {
        input_tokens: field("inputTokens"),
        output_tokens: field("outputTokens"),
        cache_read_tokens: field("cacheReadTokens"),
        cache_creation_tokens: field("cacheCreationTokens"),
        thought_tokens: field("thoughtTokens"),
        // Legacy per-message metadata never carried a cost figure.
        cost: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn totals(i: u64, o: u64, r: u64, c: u64) -> TokenUsageTotals {
        TokenUsageTotals {
            input_tokens: i,
            output_tokens: o,
            cache_read_tokens: r,
            cache_creation_tokens: c,
            thought_tokens: 0,
            cost: None,
        }
    }

    #[expect(clippy::many_single_char_names)] // params mirror the totals() field initials
    fn totals_with_thoughts(i: u64, o: u64, r: u64, c: u64, t: u64) -> TokenUsageTotals {
        TokenUsageTotals {
            thought_tokens: t,
            ..totals(i, o, r, c)
        }
    }

    fn cost(amount: f64, currency: &str) -> UsageCost {
        UsageCost {
            amount,
            currency: currency.to_string(),
        }
    }

    fn totals_with_cost(i: u64, o: u64, amount: f64, currency: &str) -> TokenUsageTotals {
        TokenUsageTotals {
            cost: Some(cost(amount, currency)),
            ..totals(i, o, 0, 0)
        }
    }

    #[test]
    fn aggregates_per_agent_per_model_and_totals() {
        let tallies = vec![
            AgentTokenTally {
                agent_id: "agent-1".into(),
                model: "opus-4.8".into(),
                totals: totals(100, 20, 8, 1),
            },
            AgentTokenTally {
                agent_id: "agent-2".into(),
                model: "opus-4.8".into(),
                totals: totals(50, 10, 4, 0),
            },
            AgentTokenTally {
                agent_id: "agent-3".into(),
                model: String::new(),
                totals: totals(5, 5, 0, 0),
            },
        ];
        let usage = aggregate_token_usage(&tallies);
        assert_eq!(usage.totals, totals(155, 35, 12, 1));
        assert_eq!(usage.by_agent_id["agent-1"], totals(100, 20, 8, 1));
        assert_eq!(usage.by_model["opus-4.8"], totals(150, 30, 12, 1));
        assert_eq!(usage.by_model[UNKNOWN_MODEL], totals(5, 5, 0, 0));
        assert!(usage.last_scan_at.is_none());
    }

    /// Cost aggregation (§5.23): reporting sessions sum per bucket, sessions
    /// without a cost contribute nothing (never a fabricated 0), and a bucket
    /// no session reported for stays cost-less.
    #[test]
    fn aggregates_cost_only_from_reporting_sessions() {
        let tallies = vec![
            AgentTokenTally {
                agent_id: "agent-1".into(),
                model: "opus-4.8".into(),
                totals: totals_with_cost(100, 20, 1.25, "USD"),
            },
            AgentTokenTally {
                agent_id: "agent-2".into(),
                model: "opus-4.8".into(),
                totals: totals_with_cost(50, 10, 0.75, "USD"),
            },
            AgentTokenTally {
                agent_id: "agent-3".into(),
                model: "sonnet-5".into(),
                totals: totals(5, 5, 0, 0),
            },
        ];
        let usage = aggregate_token_usage(&tallies);
        assert_eq!(usage.totals.cost, Some(cost(2.0, "USD")));
        assert_eq!(usage.by_agent_id["agent-1"].cost, Some(cost(1.25, "USD")));
        assert_eq!(usage.by_model["opus-4.8"].cost, Some(cost(2.0, "USD")));
        assert_eq!(
            usage.by_agent_id["agent-3"].cost, None,
            "a session that reported no cost contributes none"
        );
        assert_eq!(usage.by_model["sonnet-5"].cost, None);
    }

    /// Mixed currencies inside one bucket are pathological; the bucket keeps
    /// the currency with the largest summed amount rather than inventing a
    /// conversion.
    #[test]
    fn mixed_currencies_keep_the_largest_sum() {
        let tallies = vec![
            AgentTokenTally {
                agent_id: "agent-1".into(),
                model: "opus-4.8".into(),
                totals: totals_with_cost(10, 1, 1.0, "USD"),
            },
            AgentTokenTally {
                agent_id: "agent-2".into(),
                model: "opus-4.8".into(),
                totals: totals_with_cost(10, 1, 4.0, "EUR"),
            },
            AgentTokenTally {
                agent_id: "agent-3".into(),
                model: "opus-4.8".into(),
                totals: totals_with_cost(10, 1, 2.0, "EUR"),
            },
        ];
        let usage = aggregate_token_usage(&tallies);
        assert_eq!(usage.totals.cost, Some(cost(6.0, "EUR")));
        assert_eq!(usage.by_model["opus-4.8"].cost, Some(cost(6.0, "EUR")));
    }

    /// The per-agent tally merges the recreate baseline's banked cost with
    /// the current session's snapshot cost, mirroring the counter rule.
    #[test]
    fn agent_token_tally_merges_baseline_and_snapshot_cost() {
        let baseline = totals_with_cost(100, 80, 3.0, "USD");
        let snapshot = totals_with_cost(5, 3, 1.5, "USD");
        let both = agent_token_tally(
            "agent-r",
            Some("opus-4.8"),
            Some(&baseline),
            Some(&snapshot),
            &[],
        );
        assert_eq!(both.totals.cost, Some(cost(4.5, "USD")));
        // Baseline alone keeps its banked cost.
        let baseline_only =
            agent_token_tally("agent-r", Some("opus-4.8"), Some(&baseline), None, &[]);
        assert_eq!(baseline_only.totals.cost, Some(cost(3.0, "USD")));
        // Neither reported cost → none.
        let cost_less = agent_token_tally(
            "agent-r",
            Some("opus-4.8"),
            Some(&totals(1, 1, 0, 0)),
            Some(&totals(1, 1, 0, 0)),
            &[],
        );
        assert_eq!(cost_less.totals.cost, None);
    }

    /// A zero-counter snapshot is what a cost-only `usage_update` persist
    /// leaves behind; it must not suppress the per-message fallback, and its
    /// cost still rides along.
    #[test]
    fn cost_only_snapshot_keeps_the_message_sum_fallback() {
        let snapshot = TokenUsageTotals {
            cost: Some(cost(0.4, "USD")),
            ..TokenUsageTotals::default()
        };
        let contents = vec![serde_json::json!({
            "usage": { "inputTokens": 7, "outputTokens": 3 }
        })];
        let tally = agent_token_tally(
            "agent-f",
            Some("sonnet-5"),
            None,
            Some(&snapshot),
            &contents,
        );
        assert_eq!(tally.totals.input_tokens, 7);
        assert_eq!(tally.totals.output_tokens, 3);
        assert_eq!(tally.totals.cost, Some(cost(0.4, "USD")));
    }

    /// A non-finite amount (a corrupt stored snapshot) is ignored rather than
    /// winning the bucket compare and serializing as `null`.
    #[test]
    fn non_finite_cost_is_ignored_by_the_bucket() {
        let tallies = vec![
            AgentTokenTally {
                agent_id: "agent-1".into(),
                model: "opus-4.8".into(),
                totals: totals_with_cost(10, 1, f64::NAN, "USD"),
            },
            AgentTokenTally {
                agent_id: "agent-2".into(),
                model: "opus-4.8".into(),
                totals: totals_with_cost(10, 1, 2.0, "EUR"),
            },
        ];
        let usage = aggregate_token_usage(&tallies);
        assert_eq!(usage.totals.cost, Some(cost(2.0, "EUR")));
        assert_eq!(usage.by_agent_id["agent-1"].cost, None);
    }

    #[test]
    fn extracts_usage_from_top_level_and_meta() {
        let top = serde_json::json!({ "usage": { "inputTokens": 12, "outputTokens": 3 } });
        assert_eq!(extract_message_usage(&top), Some(totals(12, 3, 0, 0)));
        let meta = serde_json::json!({ "_meta": { "usage": { "cacheReadTokens": 7 } } });
        assert_eq!(extract_message_usage(&meta), Some(totals(0, 0, 7, 0)));
        let thoughts = serde_json::json!({ "usage": { "thoughtTokens": 9 } });
        assert_eq!(
            extract_message_usage(&thoughts),
            Some(totals_with_thoughts(0, 0, 0, 0, 9))
        );
        assert_eq!(
            extract_message_usage(&serde_json::json!({ "content": "hi" })),
            None
        );
    }

    #[test]
    fn snapshot_from_turn_usage_maps_cached_fields() {
        // `Usage` is #[non_exhaustive]; construct via its camelCase wire form.
        let usage: Usage = serde_json::from_value(serde_json::json!({
            "totalTokens": 120,
            "inputTokens": 70,
            "outputTokens": 50,
            "thoughtTokens": 8,
            "cachedReadTokens": 30,
            "cachedWriteTokens": 4
        }))
        .expect("usage deserializes");
        assert_eq!(
            snapshot_from_turn_usage(&usage),
            totals_with_thoughts(70, 50, 30, 4, 8)
        );

        // Absent optional counters map to zero.
        let sparse: Usage = serde_json::from_value(serde_json::json!({
            "totalTokens": 3,
            "inputTokens": 2,
            "outputTokens": 1
        }))
        .expect("sparse usage deserializes");
        assert_eq!(snapshot_from_turn_usage(&sparse), totals(2, 1, 0, 0));
    }

    /// #3795: a totals-only report (`totalTokens > 0`, every breakdown zero —
    /// codex-rs `fill_to_context_window()`) preserves the total as degraded
    /// input-attributed usage instead of mapping to an all-zero "no report".
    #[test]
    fn snapshot_from_turn_usage_preserves_totals_only_report() {
        let totals_only: Usage = serde_json::from_value(serde_json::json!({
            "totalTokens": 258_000,
            "inputTokens": 0,
            "outputTokens": 0
        }))
        .expect("totals-only usage deserializes");
        assert_eq!(
            snapshot_from_turn_usage(&totals_only),
            totals(258_000, 0, 0, 0)
        );
        assert!(intent_core::token_usage_reported(
            None,
            Some(&snapshot_from_turn_usage(&totals_only))
        ));

        // A genuinely all-zero report stays all-zero — still "no report".
        let all_zero: Usage = serde_json::from_value(serde_json::json!({
            "totalTokens": 0,
            "inputTokens": 0,
            "outputTokens": 0
        }))
        .expect("all-zero usage deserializes");
        assert_eq!(snapshot_from_turn_usage(&all_zero), totals(0, 0, 0, 0));

        // Any non-zero breakdown keeps the standard mapping: the total is
        // derivable and never overrides reported counters.
        let with_breakdown: Usage = serde_json::from_value(serde_json::json!({
            "totalTokens": 999,
            "inputTokens": 0,
            "outputTokens": 5
        }))
        .expect("breakdown usage deserializes");
        assert_eq!(
            snapshot_from_turn_usage(&with_breakdown),
            totals(0, 5, 0, 0)
        );
    }

    /// `thoughtTokens` folds through the same baseline+snapshot combine and
    /// per-agent/per-model/workspace roll-up as the other counters (§5.23).
    #[test]
    fn thought_tokens_fold_through_the_tally() {
        let baseline = totals_with_thoughts(100, 80, 10, 2, 40);
        let snapshot = totals_with_thoughts(5, 3, 1, 1, 7);
        let tally = agent_token_tally(
            "agent-t",
            Some("opus-4.8"),
            Some(&baseline),
            Some(&snapshot),
            &[],
        );
        assert_eq!(tally.totals, totals_with_thoughts(105, 83, 11, 3, 47));
        let usage = aggregate_token_usage(&[tally]);
        assert_eq!(usage.totals.thought_tokens, 47);
        assert_eq!(usage.by_agent_id["agent-t"].thought_tokens, 47);
        assert_eq!(usage.by_model["opus-4.8"].thought_tokens, 47);
    }

    /// A snapshot that only reports reasoning tokens is still a token report:
    /// it must not fall back to the per-message usage sum.
    #[test]
    fn thought_only_snapshot_is_a_report() {
        let snapshot = totals_with_thoughts(0, 0, 0, 0, 12);
        let contents = vec![serde_json::json!({ "usage": { "inputTokens": 999 } })];
        let tally = agent_token_tally(
            "agent-t",
            Some("opus-4.8"),
            None,
            Some(&snapshot),
            &contents,
        );
        assert_eq!(tally.totals, snapshot);
    }

    #[test]
    fn agent_token_tally_prefers_snapshot_over_contents() {
        let contents = vec![serde_json::json!({ "usage": { "inputTokens": 999 } })];
        let snapshot = totals(70, 50, 30, 4);
        // Snapshot present → used as-is; message usage is NOT added on top.
        let tally = agent_token_tally(
            "agent-s",
            Some("opus-4.8"),
            None,
            Some(&snapshot),
            &contents,
        );
        assert_eq!(tally.totals, snapshot);
        assert_eq!(tally.model, "opus-4.8");
        // No baseline, no snapshot → falls back to summing message usage.
        let fallback = agent_token_tally("agent-s", None, None, None, &contents);
        assert_eq!(fallback.totals, totals(999, 0, 0, 0));
    }

    #[test]
    fn agent_token_tally_combines_baseline_and_snapshot() {
        let contents = vec![serde_json::json!({ "usage": { "inputTokens": 999 } })];
        let baseline = totals(100, 80, 10, 2);
        let snapshot = totals(5, 3, 1, 1);
        // Baseline + snapshot → component-wise sum; message usage ignored.
        let both = agent_token_tally(
            "agent-r",
            Some("opus-4.8"),
            Some(&baseline),
            Some(&snapshot),
            &contents,
        );
        assert_eq!(both.totals, totals(105, 83, 11, 3));
        // Baseline WITHOUT a snapshot → baseline alone, never baseline +
        // message sums (the pre-recreate snapshot superseded the messages).
        let baseline_only = agent_token_tally(
            "agent-r",
            Some("opus-4.8"),
            Some(&baseline),
            None,
            &contents,
        );
        assert_eq!(baseline_only.totals, baseline);
    }

    #[test]
    fn mixed_snapshot_and_fallback_sessions_aggregate_correctly() {
        // One session with a persisted end-of-turn snapshot (its message
        // usage must be ignored), one snapshot-less session that falls back
        // to per-message summing.
        let snap_contents = vec![serde_json::json!({ "usage": { "inputTokens": 500 } })];
        let snapshot = totals(40, 30, 20, 10);
        let legacy_contents = vec![
            serde_json::json!({ "usage": { "inputTokens": 7, "outputTokens": 3 } }),
            serde_json::json!({ "_meta": { "usage": { "cacheReadTokens": 2 } } }),
        ];
        let tallies = vec![
            agent_token_tally(
                "agent-snap",
                Some("opus-4.8"),
                None,
                Some(&snapshot),
                &snap_contents,
            ),
            agent_token_tally(
                "agent-legacy",
                Some("sonnet-5"),
                None,
                None,
                &legacy_contents,
            ),
        ];
        let usage = aggregate_token_usage(&tallies);
        assert_eq!(usage.by_agent_id["agent-snap"], totals(40, 30, 20, 10));
        assert_eq!(usage.by_agent_id["agent-legacy"], totals(7, 3, 2, 0));
        assert_eq!(usage.totals, totals(47, 33, 22, 10));
        assert_eq!(usage.by_model["opus-4.8"], totals(40, 30, 20, 10));
        assert_eq!(usage.by_model["sonnet-5"], totals(7, 3, 2, 0));
    }

    #[test]
    fn lightweight_tally_from_contents_matches_session_tally() {
        // Fixture: 3 message contents with usage metadata
        let contents = vec![
            serde_json::json!({ "usage": { "inputTokens": 10, "outputTokens": 2 } }),
            serde_json::json!({ "_meta": { "usage": { "cacheReadTokens": 5 } } }),
            serde_json::json!({ "text": "no usage here" }),
        ];
        let tally = agent_token_tally_from_contents("agent-test", Some("sonnet-5"), &contents);
        assert_eq!(tally.agent_id, "agent-test");
        assert_eq!(tally.model, "sonnet-5");
        assert_eq!(tally.totals, totals(10, 2, 5, 0));

        // Empty model fallback
        let tally2 = agent_token_tally_from_contents("agent-2", None, &contents);
        assert_eq!(tally2.model, "");
    }

    #[test]
    fn bound_token_usage_caps_1050_agents_preserving_exact_totals_and_cross_filter_invariants() {
        let mut tallies = Vec::new();
        let mut cross_rows = Vec::new();
        let mut names = Vec::new();
        for i in 0_u64..1_050 {
            let agent_id = format!("agent-{i:04}");
            let model = if i % 3 == 0 {
                "claude-opus-4-6"
            } else if i % 3 == 1 {
                "claude-sonnet-4-6"
            } else {
                "gpt-5.4"
            };
            let mut t = totals((i + 1) * 100, (i + 1) * 20, (i + 1) * 5, i % 7);
            t.cost = Some(cost(0.01, "USD"));
            tallies.push(AgentTokenTally {
                agent_id: agent_id.clone(),
                model: model.to_string(),
                totals: t.clone(),
            });
            cross_rows.push(TokenUsageCrossFilterRow {
                agent_id: agent_id.clone(),
                model: model.to_string(),
                totals: t,
                human_messages: 1,
                agent_messages: 2,
            });
            names.push((agent_id, format!("Agent #{i}")));
        }
        cross_rows.sort_by(|a, b| {
            a.agent_id
                .cmp(&b.agent_id)
                .then_with(|| a.model.cmp(&b.model))
        });
        let mut usage = aggregate_token_usage(&tallies);
        usage.by_agent_model = Some(cross_rows);
        usage.agent_names = agent_names(
            &usage.by_agent_id,
            names.iter().map(|(id, n)| (id.as_str(), n.as_str())),
        );
        let expected_totals = usage.totals.clone();
        let expected_by_model = usage.by_model.clone();
        let unbounded_bytes = serde_json::to_vec(&usage).unwrap().len();
        assert!(
            unbounded_bytes > 250_000,
            "unbounded 1,050-agent snapshot should reproduce the bloat: {unbounded_bytes} B"
        );

        bound_token_usage(&mut usage);

        // Strictly bounded size and cardinality.
        assert_eq!(usage.by_agent_id.len(), TOKEN_USAGE_MAX_AGENTS + 1);
        assert!(usage.by_agent_id.contains_key(TOKEN_USAGE_OTHER_AGENT_ID));
        assert_eq!(
            usage
                .agent_names
                .get(TOKEN_USAGE_OTHER_AGENT_ID)
                .map(String::as_str),
            Some("Other (1000 agents)")
        );
        // Top-ranked agents (highest i) kept individually.
        assert!(usage.by_agent_id.contains_key("agent-1049"));
        assert!(usage.by_agent_id.contains_key("agent-1000"));
        assert!(!usage.by_agent_id.contains_key("agent-0999"));
        let bounded_bytes = serde_json::to_vec(&usage).unwrap().len();
        assert!(
            bounded_bytes < 40_000,
            "bounded snapshot must stay small O(1): {bounded_bytes} B"
        );

        // Totals and per-model aggregates stay exact.
        assert_eq!(usage.totals, expected_totals);
        assert_eq!(usage.by_model, expected_by_model);

        // Reducing byAgentId reproduces totals exactly.
        let mut sum_agents = TokenUsageTotals::default();
        for entry in usage.by_agent_id.values() {
            add_totals(&mut sum_agents, entry);
        }
        assert_eq!(sum_agents.input_tokens, expected_totals.input_tokens);
        assert_eq!(sum_agents.output_tokens, expected_totals.output_tokens);
        assert_eq!(
            sum_agents.cache_read_tokens,
            expected_totals.cache_read_tokens
        );
        assert_eq!(
            sum_agents.cache_creation_tokens,
            expected_totals.cache_creation_tokens
        );
        assert_eq!(sum_agents.thought_tokens, expected_totals.thought_tokens);

        // Reducing byAgentModel reproduces byModel and exact message counts,
        // and rows remain strictly unique and sorted by (agentId, model).
        let rows = usage.by_agent_model.as_ref().unwrap();
        for pair in rows.windows(2) {
            assert!(
                (&pair[0].agent_id, &pair[0].model) < (&pair[1].agent_id, &pair[1].model),
                "byAgentModel must stay unique and sorted"
            );
        }
        let mut sum_by_model: BTreeMap<String, TokenUsageTotals> = BTreeMap::new();
        let mut total_human = 0_u64;
        let mut total_agent = 0_u64;
        for row in rows {
            add_totals(
                sum_by_model.entry(row.model.clone()).or_default(),
                &row.totals,
            );
            total_human += row.human_messages;
            total_agent += row.agent_messages;
        }
        assert_eq!(total_human, 1_050);
        assert_eq!(total_agent, 2_100);
        for (model, expected) in &expected_by_model {
            let actual = &sum_by_model[model];
            assert_eq!(actual.input_tokens, expected.input_tokens, "model {model}");
            assert_eq!(
                actual.output_tokens, expected.output_tokens,
                "model {model}"
            );
            assert_eq!(
                actual.thought_tokens, expected.thought_tokens,
                "model {model}"
            );
        }

        // Idempotent: bounding an already-bounded snapshot changes nothing.
        let snapshot_after_first = usage.clone();
        bound_token_usage(&mut usage);
        assert_eq!(usage, snapshot_after_first);
    }

    #[test]
    fn bound_token_usage_drops_zero_usage_agents_before_rolling_into_other() {
        let mut tallies = Vec::new();
        for i in 0_u64..80 {
            let t = if i < 10 {
                totals(100 + i, 10, 0, 0)
            } else {
                TokenUsageTotals::default()
            };
            tallies.push(AgentTokenTally {
                agent_id: format!("agent-{i:03}"),
                model: "sonnet-4".to_string(),
                totals: t,
            });
        }
        let mut usage = aggregate_token_usage(&tallies);
        usage.by_agent_model = Some(Vec::new());
        bound_token_usage(&mut usage);
        assert_eq!(usage.by_agent_id.len(), 10);
        assert!(!usage.by_agent_id.contains_key(TOKEN_USAGE_OTHER_AGENT_ID));
    }

    #[test]
    fn bound_token_usage_singular_other_label_and_legacy_none_cross_filter() {
        let mut tallies = Vec::new();
        for i in 0_u64..4 {
            tallies.push(AgentTokenTally {
                agent_id: format!("agent-{i}"),
                model: "sonnet-4".to_string(),
                totals: totals((i + 1) * 10, 1, 0, 0),
            });
        }
        let mut usage = aggregate_token_usage(&tallies);
        assert!(usage.by_agent_model.is_none());
        bound_token_usage_to(&mut usage, 3);
        assert_eq!(usage.by_agent_id.len(), 4);
        assert_eq!(
            usage
                .agent_names
                .get(TOKEN_USAGE_OTHER_AGENT_ID)
                .map(String::as_str),
            Some("Other (1 agent)")
        );
        assert!(
            usage.by_agent_model.is_none(),
            "legacy snapshots with absent byAgentModel must keep it absent"
        );
    }
}
