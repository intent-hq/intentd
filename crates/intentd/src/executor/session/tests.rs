//! Fencing of replaced link sessions: frames an old generation already
//! received, and an old session adopting late, must not touch the runner or
//! the journal once a newer generation has bound.

use std::sync::Arc;
use std::time::Duration;

use intent_acp::PermissionPolicy;
use intent_core::node_link::{JournalBody, JournalRecord, LaunchCommand, LaunchLabels};
use intent_core::{AgentId, WorkspaceId};
use intent_nodes::journal::Journal;

use super::*;
use crate::executor::runner::{
    Admission as SharedLimits, MachineLaunch, ProviderLaunch, RunnerConfig,
};
use intent_core::node_link::MachineCapacity;
use intent_core::placement::CapacityRefusal;

/// Limits that never bind.
struct Unlimited;

impl SharedLimits for Unlimited {
    fn try_admit(&self, _agent_id: &AgentId) -> Result<(), CapacityRefusal> {
        Ok(())
    }
    fn release(&self, _agent_id: &AgentId) {}
    fn capacity(&self) -> MachineCapacity {
        MachineCapacity {
            running_agents: 0,
            agent_cap: 1,
            charged_memory_bytes: 0,
            memory_budget_bytes: None,
            reclaimable_agents: 0,
            host_memory_short: None,
        }
    }
}

/// No provider is available.
struct NoProviders;

impl MachineLaunch for NoProviders {
    fn resolve(&self, _provider: &str) -> Result<ProviderLaunch, String> {
        Err("not installed".into())
    }
    fn policy(&self) -> PermissionPolicy {
        PermissionPolicy::DenyAll
    }
}
use crate::executor::storage::Storage;

struct Harness {
    runner: Runner,
    storage: Arc<Storage>,
    checkouts: Arc<crate::executor::checkout::PlainCheckouts>,
    _dir: tempfile::TempDir,
}

/// A runner with no providers: every launch is refused with one journaled
/// exit, which makes a launch's side effect observable without processes.
fn harness() -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(Storage::open(&dir.path().join("node"), None).unwrap());
    let journal = Journal::open(&storage.journal_dir()).unwrap();
    let checkouts = crate::executor::checkout::PlainCheckouts::new(storage.clone());
    let runner = Runner::new(RunnerConfig {
        one_shot: None,
        node_invite: None,
        home_records: None,
        admission: Arc::new(Unlimited),
        launch: Arc::new(NoProviders),
        checkouts: checkouts.clone(),
        journal,
        home: None,
        mcp_bridge_exe: std::env::current_exe().unwrap(),
        git_socket: None,
        pull_staging: storage.pull_staging_dir(),
        pty_ids_dir: Some(storage.pty_ids_dir()),
        forge_git: None,
        auth_failed: Arc::new(|_: &str| {}),
    });
    Harness {
        runner,
        storage,
        checkouts,
        _dir: dir,
    }
}

fn binding(generation: u64, lease: &str) -> LeaseBinding {
    LeaseBinding {
        head_id: "head-1".into(),
        node_id: "node-1".into(),
        lease_id: lease.into(),
        generation: NodeCounter(generation),
    }
}

fn launch(id: &str) -> LinkFrame {
    LinkFrame::Launch(Box::new(LaunchCommand {
        agent_id: AgentId::from(id),
        workspace_id: WorkspaceId::from("ws-1"),
        provider: "codex".into(),
        model: None,
        reasoning_effort: None,
        base_commit: "base".into(),
        repo_key: "repo".into(),
        profile_env: None,
        agent_features: serde_json::json!({}),
        is_sub_agent: false,
        checkout: None,
        mcp_proxies: Vec::new(),
        compact_tool_descriptions: false,
        checkout_of: None,
        forge: None,
        forge_fetch: None,
        forge_fetch_modules: Vec::new(),
        forge_modules: Vec::new(),
        git_identity: None,
        new_machine: None,
        resumed_from_disk: false,
        load_recorded_session: None,
        harness_version: None,
        session_meta: None,
        warm: None,
        labels: LaunchLabels::default(),
    }))
}

const OPEN: fn() -> bool = || false;

async fn apply_frame(
    runner: &Runner,
    binding: &LeaseBinding,
    closed: bool,
    frame: LinkFrame,
) -> FencedOutcome {
    let IncomingFrame::Fenced(fenced) = classify_frame(frame, NODE_LINK_PROTOCOLS.max) else {
        panic!("expected a fenced frame");
    };
    apply_fenced(runner, binding, SessionLink::Test { closed }, fenced).await
}

async fn apply_reply(
    runner: &Runner,
    binding: &LeaseBinding,
    closed: bool,
    frame: LinkFrame,
) -> Option<LinkFrame> {
    match apply_frame(runner, binding, closed, frame).await {
        FencedOutcome::Reply(reply) => Some(*reply),
        FencedOutcome::AsyncReply(work) => work.await,
        FencedOutcome::Stale => None,
        other => panic!("expected reply or stale outcome, got {other:?}"),
    }
}

async fn records(runner: &Runner) -> Vec<JournalRecord> {
    runner
        .with_journal(|journal| journal.records_after(NodeCounter(0)))
        .await
        .unwrap()
}

/// Wait until the journal holds `count` records.
async fn wait_records(runner: &Runner, count: usize) -> Vec<JournalRecord> {
    let mut appended = runner.appended();
    let deadline =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
    loop {
        let all = records(runner).await;
        if all.len() >= count {
            return all;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            tokio::time::timeout(remaining, appended.changed())
                .await
                .is_ok(),
            "timed out waiting for {count} records: {all:#?}"
        );
    }
}

fn exited_agents(all: &[JournalRecord]) -> Vec<&str> {
    all.iter()
        .filter(|r| matches!(r.body, JournalBody::Exited { .. }))
        .filter_map(|r| r.agent_id().map(|a| a.0.as_str()))
        .collect()
}

#[tokio::test]
async fn queued_frames_of_a_replaced_generation_have_no_effect() {
    let h = harness();
    let old = binding(1, "lease-1");
    let new = binding(2, "lease-2");
    assert_eq!(
        adopt(&h.runner, &old, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    assert_eq!(
        adopt(&h.runner, &new, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    for id in ["a1", "a2", "a3"] {
        assert!(matches!(
            apply_frame(&h.runner, &new, false, launch(id)).await,
            FencedOutcome::Done
        ));
    }
    let all = wait_records(&h.runner, 3).await;
    assert_eq!(exited_agents(&all), ["a1", "a2", "a3"]);

    // Frames the old link had already received when it was replaced. Its
    // Ack names a sequence that exists again under the new lease.
    assert!(matches!(
        apply_frame(
            &h.runner,
            &old,
            false,
            LinkFrame::Ack {
                seq: NodeCounter(3)
            }
        )
        .await,
        FencedOutcome::Stale
    ));
    assert!(matches!(
        apply_frame(&h.runner, &old, false, launch("old")).await,
        FencedOutcome::Stale
    ));
    // A replaced session's stop is dropped unacknowledged: the backend
    // resends it on its current link.
    let stop = LinkFrame::Stop {
        agent_id: AgentId::from("a1"),
        stop_id: intent_core::node_link::StopId::new_v4(),
        final_stop: false,
    };
    assert!(matches!(
        apply_frame(&h.runner, &old, false, stop).await,
        FencedOutcome::Stale
    ));

    let acked = h
        .runner
        .with_journal(|journal| Ok(journal.acked_seq()))
        .await
        .unwrap();
    assert_eq!(acked, NodeCounter(0), "the stale ack deleted nothing");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let all = records(&h.runner).await;
    assert_eq!(exited_agents(&all), ["a1", "a2", "a3"], "no stale launch");

    // The current session's own frames still apply.
    assert!(matches!(
        apply_frame(
            &h.runner,
            &new,
            false,
            LinkFrame::Ack {
                seq: NodeCounter(3)
            }
        )
        .await,
        FencedOutcome::Done
    ));
    assert!(records(&h.runner).await.is_empty());
}

#[tokio::test]
async fn a_closed_link_applies_nothing_even_before_its_successor_adopts() {
    let h = harness();
    let old = binding(1, "lease-1");
    assert_eq!(
        adopt(&h.runner, &old, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    // The listener closed the old link for a newer bind whose session has
    // not adopted yet.
    assert!(matches!(
        apply_frame(&h.runner, &old, true, launch("old")).await,
        FencedOutcome::Stale
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(records(&h.runner).await.is_empty());
}

#[tokio::test]
async fn a_delayed_old_session_cannot_take_the_journal_back_to_its_lease() {
    let h = harness();
    let old = binding(1, "lease-1");
    let new = binding(2, "lease-2");
    assert_eq!(
        adopt(&h.runner, &new, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    assert!(matches!(
        apply_frame(&h.runner, &new, false, launch("a1")).await,
        FencedOutcome::Done
    ));
    wait_records(&h.runner, 1).await;

    // The old session reaches adoption only now, its link still open.
    assert_eq!(
        adopt(&h.runner, &old, NodeCounter(0), OPEN).await,
        Adopted::Replaced
    );
    let lease = h
        .runner
        .with_journal(|journal| Ok(journal.lease_id().map(str::to_owned)))
        .await
        .unwrap();
    assert_eq!(lease.as_deref(), Some("lease-2"));
    assert_eq!(records(&h.runner).await.len(), 1, "new-lease records kept");

    // A closed link never adopts either.
    assert_eq!(
        adopt(&h.runner, &binding(3, "lease-3"), NodeCounter(0), || true).await,
        Adopted::Replaced
    );
}

#[tokio::test]
async fn an_ack_past_the_journal_closes_the_link() {
    let h = harness();
    let current = binding(1, "lease-1");
    assert!(matches!(
        adopt(&h.runner, &current, NodeCounter(4), OPEN).await,
        Adopted::Refused(error) if error.contains("node-journal-ack-ahead")
    ));
    assert_eq!(
        adopt(&h.runner, &current, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    assert!(matches!(
        apply_frame(
            &h.runner,
            &current,
            false,
            LinkFrame::Ack {
                seq: NodeCounter(9)
            }
        )
        .await,
        FencedOutcome::Close
    ));
}

#[test]
fn admission_needs_an_open_link_and_no_newer_generation() {
    let one = binding(1, "lease-1");
    let two = binding(2, "lease-1");
    assert_eq!(admit(None, &one, false), Admission::Current);
    assert_eq!(admit(Some(&one), &one, false), Admission::Current);
    assert_eq!(admit(Some(&one), &two, false), Admission::Current);
    assert_eq!(admit(Some(&two), &one, false), Admission::Replaced);
    assert_eq!(admit(Some(&one), &one, true), Admission::Replaced);
}

/// The current session answers a stop with a pending acknowledgement for
/// that stop id; an agent the machine is not running is acknowledged as
/// not running at once.
#[tokio::test]
async fn a_current_stop_yields_an_acknowledgement_for_its_own_id() {
    use intent_core::node_link::{StopId, StopOutcome};
    let h = harness();
    let current = binding(1, "lease-1");
    assert_eq!(
        adopt(&h.runner, &current, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    let stop_id = StopId::new_v4();
    let frame = LinkFrame::Stop {
        agent_id: AgentId::from("ghost"),
        stop_id,
        final_stop: false,
    };
    let FencedOutcome::AsyncReply(ack) = apply_frame(&h.runner, &current, false, frame).await
    else {
        panic!("a current stop is acknowledged");
    };
    assert_eq!(
        ack.await,
        Some(LinkFrame::StopAck {
            stop_id,
            agent_id: AgentId::from("ghost"),
            outcome: StopOutcome::NotRunning,
            final_push: None,
        })
    );
}

fn put(request: u128, agent: &str, name: &str) -> LinkFrame {
    LinkFrame::SecretPut(intent_core::node_link::SecretPut {
        request_id: intent_core::node_link::LinkId::from_u128(request),
        agent_id: AgentId::from(agent),
        name: name.into(),
        value: intent_core::node_link::SecretValue::from("canary-session-secret"),
    })
}

fn reply(frame: Option<LinkFrame>) -> intent_core::node_link::SecretReply {
    match frame {
        Some(LinkFrame::SecretReply(reply)) => reply,
        other => panic!("expected a secretReply, got {other:?}"),
    }
}

/// nodeProtocol 14 (node-link.md § Secrets on the machine): secret frames
/// hold, list and drop a value only for an agent on the binding's lease; a
/// replaced session changes nothing; a backend restart (a new
/// `headSession`) drops every value, and a final stop the agent's own.
#[tokio::test]
async fn secret_frames_hold_values_for_leased_agents_until_the_backend_restarts() {
    use intent_core::node_link::{SecretForget, SecretList, SecretOutcome};
    let h = harness();
    let b = binding(1, "lease-1");
    let a1 = AgentId::from("a1");
    let held = |agent: &AgentId| h.runner.head_link().secrets().names(agent);
    h.runner.adopt_head(Some("hs-1"), std::slice::from_ref(&a1));

    let stored = reply(apply_reply(&h.runner, &b, false, put(1, "a1", "API_KEY")).await);
    assert_eq!(stored.outcome, SecretOutcome::Ok, "{stored:?}");
    assert_eq!(held(&a1), ["API_KEY"]);

    let stranger = reply(apply_reply(&h.runner, &b, false, put(2, "a-stranger", "API_KEY")).await);
    assert_eq!(stranger.outcome, SecretOutcome::Failed);
    assert_eq!(stranger.error.as_deref(), Some("agent-not-on-lease"));
    assert!(held(&AgentId::from("a-stranger")).is_empty());

    let invalid = reply(apply_reply(&h.runner, &b, false, put(3, "a1", "lower")).await);
    assert_eq!(invalid.error.as_deref(), Some("invalid-params"));
    assert!(!format!("{invalid:?}").contains("canary-session-secret"));

    let listed = reply(
        apply_reply(
            &h.runner,
            &b,
            false,
            LinkFrame::SecretList(SecretList {
                request_id: intent_core::node_link::LinkId::from_u128(4),
                agent_id: a1.clone(),
            }),
        )
        .await,
    );
    assert_eq!(listed.names, Some(vec!["API_KEY".to_owned()]));

    assert!(
        apply_reply(&h.runner, &b, true, put(5, "a1", "OTHER"))
            .await
            .is_none(),
        "a closed session answers and holds nothing"
    );
    assert_eq!(held(&a1), ["API_KEY"]);

    h.runner.adopt_head(Some("hs-1"), std::slice::from_ref(&a1));
    assert_eq!(
        held(&a1),
        ["API_KEY"],
        "a reconnect of the same backend keeps them"
    );
    h.runner.adopt_head(Some("hs-2"), std::slice::from_ref(&a1));
    assert!(held(&a1).is_empty(), "a restarted backend drops them");

    reply(apply_reply(&h.runner, &b, false, put(6, "a1", "API_KEY")).await);
    let forget = |request: u128| {
        LinkFrame::SecretForget(SecretForget {
            request_id: intent_core::node_link::LinkId::from_u128(request),
            agent_id: a1.clone(),
            name: Some("API_KEY".into()),
        })
    };
    assert_eq!(
        reply(apply_reply(&h.runner, &b, false, forget(7)).await).forgotten,
        Some(true)
    );
    assert_eq!(
        reply(apply_reply(&h.runner, &b, false, forget(8)).await).forgotten,
        Some(false)
    );

    reply(apply_reply(&h.runner, &b, false, put(9, "a1", "API_KEY")).await);
    h.runner.final_stop(&a1).await;
    assert!(
        held(&a1).is_empty(),
        "a final stop drops the agent's secrets"
    );
    let late = reply(apply_reply(&h.runner, &b, false, put(10, "a1", "API_KEY")).await);
    assert_eq!(
        late.error.as_deref(),
        Some("agent-not-on-lease"),
        "a put still on its way after the final stop is refused"
    );
    assert!(held(&a1).is_empty());

    // A restored agent keeps its id: its launch lets it hold secrets again.
    h.runner
        .launch(match launch("a1") {
            LinkFrame::Launch(command) => *command,
            _ => unreachable!(),
        })
        .await;
    h.runner.adopt_head(Some("hs-2"), std::slice::from_ref(&a1));
    let again = reply(apply_reply(&h.runner, &b, false, put(11, "a1", "API_KEY")).await);
    assert_eq!(again.outcome, SecretOutcome::Ok, "{again:?}");
}

/// nodeProtocol 15: a `forgeToken` from a closed (replaced) session holds,
/// drops and answers nothing; a hello without a `headSession` drops it.
#[tokio::test]
async fn forge_token_frames_of_a_replaced_session_change_nothing() {
    use intent_core::node_link::{ForgeToken, LinkId, SecretOutcome, SecretValue};
    let h = harness();
    let b = binding(1, "lease-1");
    let frame = |token: Option<&str>| {
        LinkFrame::ForgeToken(ForgeToken {
            request_id: LinkId::new_v4(),
            host: intent_core::node_link::FORGE_HOST_GITHUB.to_owned(),
            token: token.map(SecretValue::from),
        })
    };
    h.runner.adopt_head(Some("hs-1"), &[]);
    let held = || {
        h.runner
            .head_link()
            .forge()
            .get()
            .map(|token| token.to_string())
    };
    let Some(LinkFrame::ForgeTokenReply(reply)) =
        apply_reply(&h.runner, &b, false, frame(Some("ghp_one"))).await
    else {
        panic!("an open session answers");
    };
    assert_eq!(reply.outcome, SecretOutcome::Ok);
    assert_eq!(held().as_deref(), Some("ghp_one"));

    for token in [Some("ghp_two"), None] {
        assert!(apply_reply(&h.runner, &b, true, frame(token))
            .await
            .is_none());
        assert_eq!(held().as_deref(), Some("ghp_one"), "{token:?}");
    }

    h.runner.adopt_head(None, &[]);
    assert_eq!(held(), None, "a hello without a session drops it");
}

/// nodeProtocol 22: a `setupRetry` an old session already received when a
/// newer generation bound starts no retry and answers nothing; the current
/// session's retry is answered.
#[tokio::test]
async fn setup_retry_frames_of_a_replaced_session_start_nothing() {
    use intent_core::node_link::{
        setup_retry_codes, LinkId, SetupCommand, SetupRetry, SetupRetryOutcome,
    };
    let h = harness();
    let old = binding(1, "lease-1");
    let new = binding(2, "lease-2");
    assert_eq!(
        adopt(&h.runner, &old, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    assert_eq!(
        adopt(&h.runner, &new, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    let retry = || {
        LinkFrame::SetupRetry(SetupRetry {
            request_id: LinkId::new_v4(),
            agent_id: AgentId::from("a1"),
            setup: SetupCommand {
                script: "true\n".into(),
                branch_name: "feat/x".into(),
                source_branch: "main".into(),
                timeout_secs: None,
            },
        })
    };
    assert!(apply_reply(&h.runner, &old, false, retry()).await.is_none());
    assert!(apply_reply(&h.runner, &new, true, retry()).await.is_none());
    let Some(LinkFrame::SetupRetryReply(reply)) =
        apply_reply(&h.runner, &new, false, retry()).await
    else {
        panic!("the current session answers");
    };
    assert_eq!(reply.outcome, SetupRetryOutcome::Refused, "{reply:?}");
    assert!(
        reply
            .error
            .as_deref()
            .unwrap()
            .starts_with(setup_retry_codes::NOT_RUNNING),
        "{reply:?}"
    );
}

/// intent-hq/intent#10944: a replaced or closed link's `workerStop` frame is
/// dropped without stopping or replying; the current link's `workerStop` is
/// admitted and answered.
#[tokio::test]
async fn worker_stop_frames_of_a_replaced_session_stop_nothing() {
    use intent_core::node_link::{LinkId, WorkerStop};
    let h = harness();
    let old = binding(1, "lease-1");
    let new = binding(2, "lease-2");
    assert_eq!(
        adopt(&h.runner, &old, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    assert_eq!(
        adopt(&h.runner, &new, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    let stop = || {
        LinkFrame::WorkerStop(WorkerStop {
            request_id: LinkId::new_v4(),
            agent_id: AgentId::from("a1"),
            connection_generation: "gen-1".into(),
            session_id: "sess-1".into(),
            async_task_id: "bg-1".into(),
        })
    };
    assert!(
        apply_reply(&h.runner, &old, false, stop()).await.is_none(),
        "replaced link must drop workerStop"
    );
    assert!(
        apply_reply(&h.runner, &new, true, stop()).await.is_none(),
        "closed link must drop workerStop"
    );
    let Some(LinkFrame::WorkerStopReply(reply)) = apply_reply(&h.runner, &new, false, stop()).await
    else {
        panic!("the current session answers");
    };
    assert!(!reply.stopped);
    assert!(reply.error.is_some(), "{reply:?}");
}

fn sample_fenced_frames() -> Vec<LinkFrame> {
    use intent_core::node_link::{
        CheckoutOwner, HomeCall, HomeCallCancel, HomeOpen, HomePush, HomeStop, HomeStopReason,
        LinkId, NodeInviteRequest, OneShot, OneShotCancel, OneShotCompleteInput, OneShotInput,
        OneShotOperation, PreparedCheckout, PtyAck, PtyInput, PtyKill, PtyMode, PtyOpen, PtyResize,
        PushWipRequest, ScriptProcessRef, ScriptStartCommand,
    };
    use intent_core::HomeId;
    let ws = WorkspaceId::from("ws-1");
    let home = HomeId::from("home-1");
    let agent = AgentId::from("a1");
    vec![
        LinkFrame::Prompt {
            agent_id: agent.clone(),
            turn_id: "t-1".into(),
            prompt: Vec::new(),
        },
        LinkFrame::Cancel {
            agent_id: agent.clone(),
        },
        LinkFrame::PushWip(PushWipRequest {
            request_id: LinkId::new_v4(),
            agent_id: agent.clone(),
        }),
        LinkFrame::NodeInvite(NodeInviteRequest {
            request_id: LinkId::new_v4(),
            label: None,
        }),
        LinkFrame::OneShot(OneShot {
            request_id: LinkId::new_v4(),
            operation: OneShotOperation::Complete,
            input: OneShotInput::Complete(OneShotCompleteInput {
                provider_id: "codex".into(),
                prompt: "hi".into(),
                system_prompt: None,
                model: None,
                effort: None,
            }),
            profile_env: None,
            timeout_ms: 5_000,
        }),
        LinkFrame::OneShotCancel(OneShotCancel {
            request_id: LinkId::new_v4(),
        }),
        LinkFrame::HomeCall(HomeCall {
            request_id: LinkId::new_v4(),
            workspace_id: ws.clone(),
            home_id: home.clone(),
            method: "file.list".into(),
            params: serde_json::Map::new(),
            timeout_ms: 5_000,
        }),
        LinkFrame::HomeCallCancel(HomeCallCancel {
            request_id: LinkId::new_v4(),
        }),
        LinkFrame::HomeOpen(HomeOpen {
            request_id: LinkId::new_v4(),
            workspace_id: ws.clone(),
            home_id: home.clone(),
            base_commit: "base".into(),
            repo_key: "repo".into(),
            checkout: PreparedCheckout::default(),
            restore: None,
        }),
        LinkFrame::HomePush(HomePush {
            request_id: LinkId::new_v4(),
            workspace_id: ws.clone(),
            home_id: home.clone(),
        }),
        LinkFrame::HomeStop(HomeStop {
            stop_id: "stop-1".into(),
            workspace_id: ws.clone(),
            home_id: home.clone(),
            reason: HomeStopReason::Retired,
            orphaned_at: None,
        }),
        LinkFrame::PtyOpen(PtyOpen {
            terminal_id: "term-1".into(),
            workspace_id: ws,
            home_id: Some(home),
            agent_id: None,
            machine: false,
            mode: PtyMode::Terminal,
            cwd: None,
            command: None,
            env: Vec::new(),
            cols: None,
            rows: None,
        }),
        LinkFrame::PtyInput(PtyInput {
            terminal_id: "term-1".into(),
            data: "aGk=".into(),
        }),
        LinkFrame::PtyResize(PtyResize {
            terminal_id: "term-1".into(),
            cols: 80,
            rows: 24,
        }),
        LinkFrame::PtyKill(PtyKill {
            terminal_id: "term-1".into(),
        }),
        LinkFrame::PtyAck(PtyAck {
            terminal_id: "term-1".into(),
            seq: 1,
        }),
        LinkFrame::ScriptStart(ScriptStartCommand {
            owner: CheckoutOwner::Agent(agent.clone()),
            script_id: "s-1".into(),
            spawn_id: "sp-1".into(),
            command: "true".into(),
            mode: intent_core::ScriptMode::Command,
            cwd: None,
            env: Vec::new(),
        }),
        LinkFrame::ScriptStop(ScriptProcessRef {
            owner: CheckoutOwner::Agent(agent),
            script_id: "s-1".into(),
            spawn_id: "sp-1".into(),
        }),
    ]
}

/// Every mutating or session-scoped frame passes through the shared gate and
/// is dropped as `Stale` when received on a replaced generation or closed link.
#[tokio::test]
async fn every_fenced_frame_family_drops_on_replaced_or_closed_link() {
    use intent_core::node_link::{LinkId, NodeInviteOutcome, NodeInviteRequest, PushWipRequest};
    let h = harness();
    let old = binding(1, "lease-1");
    let new = binding(2, "lease-2");
    assert_eq!(
        adopt(&h.runner, &old, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    assert_eq!(
        adopt(&h.runner, &new, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );

    for frame in sample_fenced_frames() {
        let stale_replaced = apply_frame(&h.runner, &old, false, frame.clone()).await;
        assert!(
            matches!(stale_replaced, FencedOutcome::Stale),
            "replaced link must drop {frame:?}, got {stale_replaced:?}"
        );
        let stale_closed = apply_frame(&h.runner, &new, true, frame.clone()).await;
        assert!(
            matches!(stale_closed, FencedOutcome::Stale),
            "closed link must drop {frame:?}, got {stale_closed:?}"
        );
    }

    // Current session still answers admitted PushWip and NodeInvite frames.
    let push_id = LinkId::new_v4();
    let Some(LinkFrame::PushWipReply(push_reply)) = apply_reply(
        &h.runner,
        &new,
        false,
        LinkFrame::PushWip(PushWipRequest {
            request_id: push_id,
            agent_id: AgentId::from("ghost"),
        }),
    )
    .await
    else {
        panic!("current session answers PushWip");
    };
    assert_eq!(push_reply.request_id, push_id);
    assert_eq!(push_reply.outcome, FinalPush::Skipped);

    let invite_id = LinkId::new_v4();
    let Some(LinkFrame::NodeInviteReply(invite_reply)) = apply_reply(
        &h.runner,
        &new,
        false,
        LinkFrame::NodeInvite(NodeInviteRequest {
            request_id: invite_id,
            label: None,
        }),
    )
    .await
    else {
        panic!("current session answers NodeInvite");
    };
    assert_eq!(invite_reply.request_id, invite_id);
    assert_eq!(invite_reply.outcome, NodeInviteOutcome::Refused);
}

/// A replaced or closed link's cancel frames (`oneShotCancel`,
/// `homeCallCancel`) are dropped at the gate and cannot cancel in-flight work
/// owned by the current session.
#[tokio::test]
async fn replaced_link_cancel_frames_do_not_cancel_current_sessions_in_flight_work() {
    use intent_core::node_link::{HomeCallCancel, LinkId, OneShotCancel};
    let h = harness();
    let old = binding(1, "lease-1");
    let new = binding(2, "lease-2");
    assert_eq!(
        adopt(&h.runner, &old, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    assert_eq!(
        adopt(&h.runner, &new, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );

    let one_shot_id = LinkId::new_v4();
    let mut one_shot_rx = h.runner.begin_one_shot(one_shot_id, new.generation);
    let home_call_id = LinkId::new_v4();
    let mut home_call_rx = h
        .runner
        .begin_home_call(
            home_call_id,
            intent_core::HomeId::from("home-test"),
            new.generation,
        )
        .expect("fresh home call id");

    // Stale generation and closed current link are dropped without cancelling.
    for (binding, closed) in [(&old, false), (&new, true)] {
        assert!(matches!(
            apply_frame(
                &h.runner,
                binding,
                closed,
                LinkFrame::OneShotCancel(OneShotCancel {
                    request_id: one_shot_id,
                }),
            )
            .await,
            FencedOutcome::Stale
        ));
        assert!(matches!(
            apply_frame(
                &h.runner,
                binding,
                closed,
                LinkFrame::HomeCallCancel(HomeCallCancel {
                    request_id: home_call_id,
                }),
            )
            .await,
            FencedOutcome::Stale
        ));
    }
    assert!(one_shot_rx.try_recv().is_err(), "stale cancel dropped");
    assert!(home_call_rx.try_recv().is_err(), "stale cancel dropped");

    // Current session's cancel frames succeed and signal both receivers.
    assert!(matches!(
        apply_frame(
            &h.runner,
            &new,
            false,
            LinkFrame::OneShotCancel(OneShotCancel {
                request_id: one_shot_id,
            }),
        )
        .await,
        FencedOutcome::Done
    ));
    assert!(matches!(
        apply_frame(
            &h.runner,
            &new,
            false,
            LinkFrame::HomeCallCancel(HomeCallCancel {
                request_id: home_call_id,
            }),
        )
        .await,
        FencedOutcome::Done
    ));
    assert!(one_shot_rx.try_recv().is_ok(), "current oneShotCancel runs");
    assert!(
        home_call_rx.try_recv().is_ok(),
        "current homeCallCancel runs"
    );
}

/// Read-only queries stay explicitly separated from fenced actions, protocol
/// gates reject frames below their negotiated protocol, and machine → backend
/// replies are ignored.
#[test]
fn classify_frame_separates_read_only_and_fenced_and_enforces_protocols() {
    use intent_core::node_link::{CheckoutRead, LinkId, SkillsQuery, WorkerStop};
    let max = NODE_LINK_PROTOCOLS.max;

    // Read-only queries are classified into ReadOnly (unfenced).
    assert!(matches!(
        classify_frame(LinkFrame::Capabilities, 0),
        IncomingFrame::ReadOnly(ReadOnlyFrame::Capabilities)
    ));
    let skills = LinkFrame::Skills(SkillsQuery {
        query_id: LinkId::new_v4(),
    });
    assert!(matches!(
        classify_frame(skills.clone(), SKILLS_PROTOCOL - 1),
        IncomingFrame::Ignored(_)
    ));
    assert!(matches!(
        classify_frame(skills, SKILLS_PROTOCOL),
        IncomingFrame::ReadOnly(ReadOnlyFrame::Skills(_))
    ));
    let checkout_read = LinkFrame::CheckoutRead(CheckoutRead {
        request_id: LinkId::new_v4(),
        agent_id: AgentId::from("a1"),
        path: "README.md".into(),
        offset: 0,
        length: 64,
        transfer_id: None,
    });
    assert!(matches!(
        classify_frame(checkout_read.clone(), CHECKOUT_FILES_PROTOCOL - 1),
        IncomingFrame::Ignored(_)
    ));
    assert!(matches!(
        classify_frame(checkout_read, CHECKOUT_FILES_PROTOCOL),
        IncomingFrame::ReadOnly(ReadOnlyFrame::CheckoutRead(_))
    ));

    // Protocol-gated fenced frame is ignored below its protocol and fenced at it.
    let worker_stop = LinkFrame::WorkerStop(WorkerStop {
        request_id: LinkId::new_v4(),
        agent_id: AgentId::from("a1"),
        connection_generation: "gen-1".into(),
        session_id: "sess-1".into(),
        async_task_id: "bg-1".into(),
    });
    assert!(matches!(
        classify_frame(worker_stop.clone(), AGENT_WORKERS_PROTOCOL - 1),
        IncomingFrame::Ignored(_)
    ));
    assert!(matches!(
        classify_frame(worker_stop, AGENT_WORKERS_PROTOCOL),
        IncomingFrame::Fenced(FencedFrame::WorkerStop(_))
    ));

    // Every sample fenced frame is classified as Fenced at max protocol.
    for frame in sample_fenced_frames() {
        assert!(
            frame.admitted_from_executor(),
            "expected backend→node frame: {frame:?}"
        );
        assert!(
            matches!(classify_frame(frame.clone(), max), IncomingFrame::Fenced(_)),
            "expected Fenced classification for {frame:?}"
        );
    }

    // Machine → backend replies are ignored on the node session loop.
    assert!(matches!(
        classify_frame(
            LinkFrame::ReplayComplete {
                through_seq: NodeCounter(0)
            },
            max
        ),
        IncomingFrame::Ignored(_)
    ));
}

fn fenced(frame: LinkFrame) -> FencedFrame {
    let IncomingFrame::Fenced(fenced) = classify_frame(frame, NODE_LINK_PROTOCOLS.max) else {
        panic!("expected a fenced frame");
    };
    fenced
}

/// Regression (intent-hq/intent#11807): the link applied its frames one at a
/// time, so a launch waiting for the removal of its agent's checkout held
/// every later frame, for every agent. It now waits on its agent's lane:
/// another agent's launch goes ahead, and its own agent's later frames keep
/// their order behind it.
#[tokio::test]
async fn a_launch_waiting_for_its_checkouts_removal_holds_up_only_its_own_agent() {
    let h = harness();
    let current = binding(1, "lease-1");
    assert_eq!(
        adopt(&h.runner, &current, NodeCounter(0), OPEN).await,
        Adopted::Ready
    );
    h.storage.agent_dir(&AgentId::from("a1")).unwrap();
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_sweep.lock().unwrap() = Some((entered_tx, release_rx));
    let sweeping = {
        let runner = h.runner.clone();
        tokio::spawn(async move { runner.sweep(&[]).await })
    };
    let step = intentd_test_support::test_timeout(Duration::from_secs(10));
    tokio::time::timeout(step, entered).await.unwrap().unwrap();

    let lanes = AgentLanes::default();
    let (reply_tx, mut acks) = tokio::sync::mpsc::unbounded_channel();
    let link = LaneLink::Test(reply_tx);
    // b1 works in a1's checkout: it waits behind a1's launch, and so do
    // b1's own later frames.
    let mut sharer = launch("b1");
    if let LinkFrame::Launch(command) = &mut sharer {
        command.checkout_of = Some(intent_core::node_link::CheckoutOf::Agent(AgentId::from(
            "a1",
        )));
    }
    let stop_b1 = LinkFrame::Stop {
        agent_id: AgentId::from("b1"),
        stop_id: intent_core::node_link::StopId::new_v4(),
        final_stop: false,
    };
    for frame in [launch("a1"), sharer, stop_b1, launch("a2")] {
        tokio::time::timeout(
            step,
            dispatch_fenced(&lanes, &h.runner, &current, &link, fenced(frame)),
        )
        .await
        .expect("a launch waiting for its checkout's removal held the link");
    }
    let all = wait_records(&h.runner, 1).await;
    assert_eq!(exited_agents(&all), ["a2"]);
    assert!(
        acks.try_recv().is_err(),
        "b1's stop waits behind a1's launch"
    );

    release.send(()).unwrap();
    tokio::time::timeout(step, sweeping).await.unwrap().unwrap();
    let ack = tokio::time::timeout(step, acks.recv())
        .await
        .expect("b1's stop is acknowledged once the lane drains")
        .unwrap();
    assert!(
        matches!(&ack, LinkFrame::StopAck { agent_id, .. } if agent_id.0 == "b1"),
        "{ack:?}"
    );
    let all = records(&h.runner).await;
    assert_eq!(exited_agents(&all), ["a2", "a1", "b1"]);
}
