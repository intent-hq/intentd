//! Per-method deadlines for forwarded unary calls (router phase 2).
//!
//! A replica forwards a refused unary call to the resource holder with a
//! deadline (`ForwardEnvelope.deadline_ms`). The default is
//! [`DEFAULT_FORWARD_DEADLINE`]. A method whose holder-side work can run
//! longer gets its budget plus [`FORWARD_DEADLINE_MARGIN`], so the replica
//! never reports `forward-timeout` while the holder is still inside its own
//! bound. Bounded budgets are the holder's source constants
//! (`intent_services::forward_budgets`); a method with no holder-side bound
//! gets a documented cap here instead.
//!
//! On the holder a forwarded unary call behaves like the same call on a
//! direct connection whose client went away: when the replica's deadline
//! fires (`Cancel`), the client disconnects (`ParentConnDropped`), the
//! holder's `deadline_ms` passes or the peer link drops, the handler is
//! detached and runs to completion, and its reply is discarded. A read-only
//! method is dropped instead ([`dropped_when_client_leaves`]): it cannot
//! leave partial state, and dropping frees its RPC permit at once. The client gets `forward-timeout` with
//! `outcome: "unknown"` (or nothing once it has gone). No client RPC cancels
//! a unary call on a direct connection, so none does here.
//!
//! The golden `tests/goldens/replica_forward_deadlines.txt` lists every
//! forwarded method with its deadline.

use std::time::Duration;

use intent_services::forward_budgets as budget;

/// Deadline of a forwarded unary call with no longer holder-side budget.
pub const DEFAULT_FORWARD_DEADLINE: Duration = Duration::from_secs(60);

/// Added to a holder-side budget: process-tree reap grace, holder queueing
/// and credential checks, and the reply's trip back to the replica.
pub const FORWARD_DEADLINE_MARGIN: Duration = Duration::from_secs(30);

/// `cloudMachines.remove`: waits for every cloud start of the entry
/// (`intent-svc-remote` `cloud::start::START_WAIT`). That crate depends on
/// this one, so its own test asserts the wait stays within this value.
pub const CLOUD_START_WAIT: Duration = Duration::from_secs(600);

/// Cap for the other `remoteMachines.*` / `cloudMachines.*` calls: they wait
/// on node links and cloud provider APIs with no single holder-side bound.
pub const REMOTE_MACHINE_CAP: Duration = Duration::from_secs(300);

/// Cap for a call that runs a user command with no `timeoutMs` /
/// `timeoutSeconds` (`host.exec`, `script.run`) or moves a whole workspace
/// archive (`workspace.export.*`, `workspace.import.commit`,
/// `remoteMachines.transfer*`). Equal to the longest explicit `host.exec`
/// timeout.
pub const LONG_UNBOUNDED_CAP: Duration = budget::HOST_EXEC;

/// Cap for an unbounded git network write (`git.push`,
/// `accept-changes.execute`, `accept-changes.mergePR`): a clone's budget.
pub const GIT_WRITE_UNBOUNDED_CAP: Duration = budget::GIT_CLONE;

/// A routed call may first wait for its workspace's cloud home: once while
/// a move to it ends, once while it starts (`intent-svc-remote`
/// `cloud::home::START_WAIT`, 10 s each; its test binds this value).
pub const HOME_READY_WAIT: Duration = Duration::from_secs(20);

/// A routed call the home answers "unknown home" re-opens the home and is
/// sent again (`intent-svc-remote` `homes::OPEN_WAIT`).
pub const HOME_OPEN_WAIT: Duration = Duration::from_secs(5 * 60 + 30);

/// Grace past a routed call's own timeout for its reply
/// (`intent-svc-remote` `home_calls::REPLY_GRACE`).
pub const HOME_REPLY_GRACE: Duration = Duration::from_secs(5);

/// `git.push` on a workspace with a home has the home push first
/// (`intent-svc-remote` `home_calls::PUSH_WAIT`).
pub const HOME_PUSH_WAIT: Duration = Duration::from_secs(120);

/// The holder-side budget of `method` when the workspace has a home on a
/// machine (`intent_services::forward_budgets::home_routed`); `None` for a
/// method that never goes to a home. The replica cannot tell whether a
/// workspace has a home, so the forward deadline covers this case too.
#[must_use]
pub fn home_routed_budget(method: &str) -> Option<HolderBudget> {
    if !budget::home_routed(method) {
        return None;
    }
    if method == "git.push" {
        // The home pushes, then the hub pushes as it does locally.
        return Some(Capped(
            HOME_READY_WAIT + HOME_PUSH_WAIT + GIT_WRITE_UNBOUNDED_CAP,
        ));
    }
    // Ready, send, re-open after "unknown home", send again.
    let call = budget::home_call_timeout(method) + HOME_REPLY_GRACE;
    Some(Bounded(HOME_READY_WAIT + call + HOME_OPEN_WAIT + call))
}

/// Where a method's holder-side budget comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HolderBudget {
    /// The holder bounds the work itself (a source constant).
    Bounded(Duration),
    /// The holder does not bound the work; the replica caps the wait. Past
    /// the cap the client gets `forward-timeout` (`outcome: "unknown"`) while
    /// the holder runs the call to completion.
    Capped(Duration),
}

impl HolderBudget {
    /// The budget's duration.
    #[must_use]
    pub const fn duration(self) -> Duration {
        match self {
            Self::Bounded(d) | Self::Capped(d) => d,
        }
    }
}

use HolderBudget::{Bounded, Capped};

/// Methods whose holder-side budget can exceed [`DEFAULT_FORWARD_DEADLINE`],
/// sorted by name.
const METHOD_BUDGETS: &[(&str, HolderBudget)] = &[
    ("accept-changes.execute", Capped(GIT_WRITE_UNBOUNDED_CAP)),
    ("accept-changes.mergePR", Capped(GIT_WRITE_UNBOUNDED_CAP)),
    ("agent.resolveRpcProposal", Bounded(budget::APPROVAL_RUN)),
    ("cloudMachines.remove", Bounded(CLOUD_START_WAIT)),
    ("git.clone", Bounded(budget::GIT_CLONE)),
    ("git.fetch", Bounded(budget::GIT_FETCH)),
    ("git.pull", Bounded(budget::GIT_PULL)),
    ("git.push", Capped(GIT_WRITE_UNBOUNDED_CAP)),
    ("hook.runNow", Bounded(budget::HOOK_EVAL)),
    // `timeoutMs` is capped at this; a call without one (no default on the
    // direct path either) is capped here too.
    // Bounded by `timeoutMs` (at most 600 s) when set, unbounded without it.
    ("host.exec", Capped(LONG_UNBOUNDED_CAP)),
    (
        "host.providerTestPrompt",
        Bounded(budget::PROVIDER_TEST_PROMPT),
    ),
    ("plugin.install", Bounded(budget::PLUGIN_CLONE)),
    ("plugin.update", Bounded(budget::PLUGIN_CLONE)),
    (
        "providers.authFlow.start",
        Bounded(budget::BUNDLED_CLI_INSTALL),
    ),
    ("remoteMachines.transferExport", Capped(LONG_UNBOUNDED_CAP)),
    ("remoteMachines.transferImport", Capped(LONG_UNBOUNDED_CAP)),
    // `timeoutSeconds` is optional and unbounded.
    ("script.run", Capped(LONG_UNBOUNDED_CAP)),
    (
        "sourceControl.checkout.createProject",
        Bounded(budget::REPO_CACHE_CHECKOUT),
    ),
    ("workspace.create", Bounded(budget::REPO_CACHE_CHECKOUT)),
    ("workspace.export.finalize", Capped(LONG_UNBOUNDED_CAP)),
    ("workspace.export.start", Capped(LONG_UNBOUNDED_CAP)),
    ("workspace.import.commit", Capped(LONG_UNBOUNDED_CAP)),
];

/// Method families whose members may wait on a node link or a cloud API.
const PREFIX_BUDGETS: &[(&str, HolderBudget)] = &[
    ("cloudMachines.", Capped(REMOTE_MACHINE_CAP)),
    ("remoteMachines.", Capped(REMOTE_MACHINE_CAP)),
];

/// The holder-side budget of `method` when it can exceed
/// [`DEFAULT_FORWARD_DEADLINE`]: the longer of its local budget and, for a
/// home-routed method, [`home_routed_budget`]; `None` for every other method.
#[must_use]
pub fn holder_budget(method: &str) -> Option<HolderBudget> {
    let method = crate::catalog::canonical_method(method);
    let local = match METHOD_BUDGETS.binary_search_by(|(name, _)| (*name).cmp(method)) {
        Ok(at) => Some(METHOD_BUDGETS[at].1),
        Err(_) => PREFIX_BUDGETS
            .iter()
            .find(|(prefix, _)| method.starts_with(prefix))
            .map(|(_, budget)| *budget),
    };
    match (local, home_routed_budget(method)) {
        (Some(local), Some(home)) if local.duration() >= home.duration() => Some(local),
        // A method unbounded on the holder stays a cap when the home wait is longer.
        (Some(HolderBudget::Capped(_)), Some(home)) => Some(HolderBudget::Capped(home.duration())),
        (_, Some(home)) => Some(home),
        (local, None) => local,
    }
}

/// The deadline a replica gives a forwarded unary call of `method`: its
/// holder-side budget plus [`FORWARD_DEADLINE_MARGIN`], never below
/// [`DEFAULT_FORWARD_DEADLINE`].
#[must_use]
pub fn forward_deadline(method: &str) -> Duration {
    holder_budget(method).map_or(DEFAULT_FORWARD_DEADLINE, |budget| {
        budget
            .duration()
            .saturating_add(FORWARD_DEADLINE_MARGIN)
            .max(DEFAULT_FORWARD_DEADLINE)
    })
}

/// Whether the holder drops a forwarded call of `method` when its client
/// goes away (see the module docs): only a read-only method
/// (`RequestLabel::ReadOnly`), which opens no store write, so dropping it
/// frees its RPC permit without leaving partial state. Every other method is
/// detached and runs to completion, as on a direct disconnect.
#[must_use]
pub fn dropped_when_client_leaves(method: &str) -> bool {
    crate::request_role::label(crate::catalog::canonical_method(method))
        == Some(crate::request_role::RequestLabel::ReadOnly)
}

#[cfg(test)]
mod tests;
