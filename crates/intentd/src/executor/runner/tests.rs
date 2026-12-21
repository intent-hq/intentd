//! Runner behavior against real provider processes: the `node-test-agent.mjs`
//! fixture speaking ACP over stdio. Skips when `node` is not on PATH.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::json;

use intent_core::node_link::LaunchLabels;

use super::*;
use crate::executor::storage::Storage;

mod forge;
#[cfg(unix)]
mod profile_parity;
mod shared;

const PROVIDER: &str = "mock";

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(20))
}

/// The machine's shared limits as a plain counter, standing in for the
/// daemon's process registry.
struct CountAdmission {
    cap: u32,
    running: Mutex<Vec<AgentId>>,
    /// Running local agents that are idle: `reclaim_idle` may take them back.
    idle: Mutex<Vec<AgentId>>,
}

impl CountAdmission {
    fn new(cap: u32) -> Self {
        Self {
            cap,
            running: Mutex::new(Vec::new()),
            idle: Mutex::new(Vec::new()),
        }
    }
}

impl Admission for CountAdmission {
    fn reclaim_idle(&self) -> BoxFuture<'static, ()> {
        let mut running = lock(&self.running);
        let mut idle = lock(&self.idle);
        while u32::try_from(running.len()).unwrap() >= self.cap {
            let Some(id) = idle.pop() else { break };
            running.retain(|r| *r != id);
        }
        Box::pin(async {})
    }
    fn try_admit(&self, agent_id: &AgentId) -> Result<(), CapacityRefusal> {
        let mut running = lock(&self.running);
        let used = u32::try_from(running.len()).unwrap();
        if used >= self.cap {
            return Err(CapacityRefusal::Count {
                running_agents: used,
                agent_cap: self.cap,
            });
        }
        running.push(agent_id.clone());
        Ok(())
    }
    fn release(&self, agent_id: &AgentId) {
        lock(&self.running).retain(|id| id != agent_id);
    }
    fn capacity(&self) -> MachineCapacity {
        MachineCapacity {
            running_agents: u32::try_from(lock(&self.running).len()).unwrap(),
            agent_cap: self.cap,
            charged_memory_bytes: 0,
            memory_budget_bytes: None,
            reclaimable_agents: 0,
            host_memory_short: None,
        }
    }
}

/// Only the fixture provider resolves.
struct FixtureLaunch(ProviderLaunch);

impl MachineLaunch for FixtureLaunch {
    fn resolve(&self, provider: &str) -> Result<ProviderLaunch, String> {
        if provider == PROVIDER {
            Ok(self.0.clone())
        } else {
            Err("not installed".into())
        }
    }
    fn policy(&self) -> PermissionPolicy {
        PermissionPolicy::AllowAll
    }
    fn allows_homes(&self) -> bool {
        true
    }
}

struct Harness {
    runner: Runner,
    admission: Arc<CountAdmission>,
    storage: Arc<Storage>,
    checkouts: Arc<crate::executor::checkout::PlainCheckouts>,
    /// The providers whose default account failed to authenticate, in
    /// report order.
    auth_failures: Arc<Mutex<Vec<String>>>,
    /// The node user's home a profile's `~` expands against.
    home: PathBuf,
    _dir: tempfile::TempDir,
}

/// A runner whose only provider runs the fixture agent with `args`, or
/// `None` (the test then skips) when `node` is unavailable.
fn harness(max_agents: u32, args: &[&str]) -> Option<Harness> {
    let Some(node) = intent_providers::resolve_on_path("node") else {
        eprintln!("skipping node runner test: node not on PATH");
        return None;
    };
    Some(harness_with(node, max_agents, args))
}

/// [`harness`] with the fixture provider's capabilities changed by `tune`.
fn tuned_harness(args: &[&str], tune: impl FnOnce(&mut ProviderConfig)) -> Option<Harness> {
    let Some(node) = intent_providers::resolve_on_path("node") else {
        eprintln!("skipping node runner test: node not on PATH");
        return None;
    };
    Some(harness_tuned(node, 4, args, tune))
}

/// [`harness`] with the fixture provider run by `node`. Tests that never
/// start a provider (profile resolution) pass any path and never skip.
fn harness_with(node: PathBuf, max_agents: u32, args: &[&str]) -> Harness {
    harness_tuned(node, max_agents, args, |_| {})
}

fn harness_tuned(
    node: PathBuf,
    max_agents: u32,
    args: &[&str],
    tune: impl FnOnce(&mut ProviderConfig),
) -> Harness {
    let script = format!(
        "{}/tests/fixtures/node-test-agent.mjs",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut base_args: Vec<&'static str> = vec![Box::leak(script.into_boxed_str())];
    base_args.extend(
        args.iter()
            .map(|a| &*Box::leak((*a).to_owned().into_boxed_str())),
    );
    let mut config = ProviderConfig {
        base_args: Box::leak(base_args.into_boxed_slice()),
        ..*intent_providers::find_provider(PROVIDER).unwrap()
    };
    tune(&mut config);
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(Storage::open(&dir.path().join("node"), None).unwrap());
    let journal = Journal::open(&storage.journal_dir()).unwrap();
    let checkouts = crate::executor::checkout::PlainCheckouts::new(storage.clone());
    let admission = Arc::new(CountAdmission::new(max_agents));
    let auth_failures = Arc::new(Mutex::new(Vec::new()));
    let runner = Runner::new(RunnerConfig {
        one_shot: None,
        node_invite: None,
        home_records: None,
        admission: admission.clone(),
        launch: Arc::new(FixtureLaunch(ProviderLaunch {
            config,
            binary: Some(node),
            npx_fallback_binary: None,
            npx_fallback_package: None,
            extra_env: BTreeMap::new(),
        })),
        checkouts: checkouts.clone(),
        journal,
        mcp_bridge_exe: std::env::current_exe().unwrap(),
        git_socket: None,
        pull_staging: storage.pull_staging_dir(),
        pty_ids_dir: Some(storage.pty_ids_dir()),
        forge_git: None,
        home: Some(dir.path().join("home")),
        auth_failed: {
            let auth_failures = auth_failures.clone();
            Arc::new(move |provider: &str| lock(&auth_failures).push(provider.to_owned()))
        },
    });
    let home = dir.path().join("home");
    Harness {
        runner,
        admission,
        storage,
        checkouts,
        auth_failures,
        home,
        _dir: dir,
    }
}

fn launch(id: &str) -> LaunchCommand {
    LaunchCommand {
        agent_id: AgentId::from(id),
        workspace_id: WorkspaceId::from("ws-1"),
        provider: PROVIDER.into(),
        model: None,
        reasoning_effort: None,
        base_commit: "base".into(),
        repo_key: "repo".into(),
        agent_features: serde_json::json!({}),
        profile_env: None,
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
    }
}

fn text(prompt: &str) -> Vec<Value> {
    vec![json!({ "type": "text", "text": prompt })]
}

async fn records(runner: &Runner) -> Vec<JournalRecord> {
    runner
        .with_journal(|journal| journal.records_after(NodeCounter(0)))
        .await
        .unwrap()
}

/// Wait until the journal holds a record matching `found`; return all.
async fn wait_for(
    runner: &Runner,
    what: &str,
    found: impl Fn(&JournalRecord) -> bool,
) -> Vec<JournalRecord> {
    let mut appended = runner.appended();
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        let all = records(runner).await;
        if all.iter().any(&found) {
            return all;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            tokio::time::timeout(remaining, appended.changed())
                .await
                .is_ok(),
            "timed out waiting for {what}; journal: {all:#?}"
        );
    }
}

/// Wait until `home_id`'s setup task has published `SetupFinished` and cleared
/// its busy state (`setup_done = true`), so `purge_idle_homes` can observe it
/// as idle.
async fn wait_for_home_setup_done(
    runner: &Runner,
    workspace_id: &WorkspaceId,
    home_id: &intent_core::HomeId,
) {
    let opened = runner
        .leased_home(workspace_id, home_id)
        .expect("home must be open while waiting for setup");
    let mut setup_done = opened.setup_done.subscribe();
    tokio::time::timeout(wait(), setup_done.wait_for(|done| *done))
        .await
        .expect("timed out waiting for home setup_done")
        .expect("home setup_done channel closed unexpectedly");
}

fn exited(id: &str) -> impl Fn(&JournalRecord) -> bool + '_ {
    move |r| r.agent_id().is_some_and(|a| a.0 == id) && matches!(r.body, JournalBody::Exited { .. })
}

fn turn_ended<'a>(id: &'a str, turn: &'a str) -> impl Fn(&JournalRecord) -> bool + 'a {
    move |r| {
        r.agent_id().is_some_and(|a| a.0 == id)
            && r.turn_id.as_deref() == Some(turn)
            && matches!(r.body, JournalBody::TurnEnded { .. })
    }
}

fn find(all: &[JournalRecord], found: impl Fn(&JournalRecord) -> bool) -> &JournalRecord {
    all.iter().find(|r| found(r)).expect("record present")
}

fn exit_error(record: &JournalRecord) -> Option<&str> {
    match &record.body {
        JournalBody::Exited { error, .. } => error.as_deref(),
        other => panic!("not an exit: {other:?}"),
    }
}

fn turn_end(record: &JournalRecord) -> (&str, Option<&str>) {
    match &record.body {
        JournalBody::TurnEnded {
            stop_reason, error, ..
        } => (stop_reason, error.as_deref()),
        other => panic!("not a turn end: {other:?}"),
    }
}

/// The fixture's pids, once it has started.
async fn agent_pids(storage: &Storage, id: &str) -> (i32, i32) {
    let path = storage
        .agent_dir(&AgentId::from(id))
        .unwrap()
        .join("agent.pid");
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        if let Ok(bytes) = std::fs::read(&path) {
            if let Ok(pids) = serde_json::from_slice::<Value>(&bytes) {
                let pid = |k: &str| i32::try_from(pids[k].as_i64().unwrap()).unwrap();
                return (pid("agent"), pid("child"));
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "agent never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Whether `pid` has exited (a zombie awaiting its reaper counts).
fn gone(pid: i32) -> bool {
    #[cfg(target_os = "linux")]
    {
        match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            Err(_) => true,
            Ok(stat) => stat
                .rsplit_once(") ")
                .is_some_and(|(_, rest)| rest.starts_with('Z')),
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_err()
    }
}

async fn assert_gone(pid: i32) {
    let deadline = tokio::time::Instant::now() + wait();
    while !gone(pid) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "process {pid} still running"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn node_runner_runs_a_turn_and_stop_kills_the_process_tree() {
    let Some(h) = harness(2, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    let all = wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
    // The turn's output is journaled before its end, tagged with the turn.
    let output = all
        .iter()
        .position(|r| {
            r.turn_id.as_deref() == Some("t1")
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains("echo: hello"))
        })
        .expect("turn output journaled");
    let end = all.iter().position(turn_ended("a1", "t1")).unwrap();
    assert!(output < end, "{all:#?}");
    assert_eq!(turn_end(&all[end]), ("end_turn", None));
    assert_eq!(all[end].workspace_id, WorkspaceId::from("ws-1"));
    assert_eq!(h.runner.running(), vec![AgentId::from("a1")]);

    let (agent, child) = agent_pids(&h.storage, "a1").await;
    h.runner.stop(&AgentId::from("a1"));
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    assert_eq!(exit_error(find(&all, exited("a1"))), None);
    assert!(h.runner.running().is_empty());
    assert_gone(agent).await;
    assert_gone(child).await;
    // Sequences are contiguous from 1.
    let seqs: Vec<u64> = all.iter().map(|r| r.seq.0).collect();
    assert_eq!(seqs, (1..=seqs.len() as u64).collect::<Vec<_>>());
}

/// The wait a stop returns resolves `stopped` only once the agent's whole
/// process tree is gone and its shared slot is free, so a stop
/// acknowledgement sent on it never confirms a still-running agent.
#[tokio::test]
async fn node_runner_stop_wait_resolves_only_once_the_agent_is_gone() {
    use intent_core::node_link::StopOutcome;
    let Some(h) = harness(2, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    let (agent, child) = agent_pids(&h.storage, "a1").await;
    let first = h.runner.stop(&AgentId::from("a1"));
    // A repeated stop while the first is still being applied waits too.
    let repeat = h.runner.stop(&AgentId::from("a1"));
    assert_eq!(
        tokio::time::timeout(wait(), first.wait()).await.unwrap(),
        Some(StopOutcome::Stopped)
    );
    // No polling: everything is already true when the wait resolves.
    assert!(gone(agent), "provider {agent} still running");
    assert!(gone(child), "helper {child} still running");
    assert!(h.runner.running().is_empty());
    assert!(lock(&h.admission.running).is_empty(), "slot not released");
    assert_eq!(
        tokio::time::timeout(wait(), repeat.wait()).await.unwrap(),
        Some(StopOutcome::Stopped)
    );
    // Once gone, a stop for the agent (or for one never launched) reports
    // that it is not running, at once.
    for id in ["a1", "ghost"] {
        assert_eq!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_millis(500)),
                h.runner.stop(&AgentId::from(id)).wait()
            )
            .await
            .unwrap(),
            Some(StopOutcome::NotRunning),
            "{id}"
        );
    }
    wait_for(&h.runner, "exit", exited("a1")).await;
}

/// A `stopped` acknowledgement promises the exit record is journaled, so
/// when that append fails the wait settles without an outcome (no ack; the
/// backend resends). The agent is still torn down, and a later stop finds
/// it not running.
#[cfg(unix)]
#[tokio::test]
async fn node_runner_stop_wait_has_no_outcome_when_the_exit_record_is_not_journaled() {
    use std::os::unix::fs::PermissionsExt as _;

    use intent_core::node_link::StopOutcome;
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "start", started("a1")).await;
    let (agent, child) = agent_pids(&h.storage, "a1").await;
    let journal_dir = h.storage.journal_dir();
    let writable = std::fs::metadata(&journal_dir).unwrap().permissions();
    std::fs::set_permissions(&journal_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let outcome = tokio::time::timeout(wait(), h.runner.stop(&AgentId::from("a1")).wait())
        .await
        .unwrap();
    std::fs::set_permissions(&journal_dir, writable).unwrap();
    assert_eq!(outcome, None, "no exit record, so no stopped ack");
    assert!(gone(agent) && gone(child), "the agent is still torn down");
    assert!(lock(&h.admission.running).is_empty());
    assert_eq!(
        tokio::time::timeout(wait(), h.runner.stop(&AgentId::from("a1")).wait())
            .await
            .unwrap(),
        Some(StopOutcome::NotRunning)
    );
}

/// Only a journaled exit releases a successful stop wait: a lost exit
/// record, or a channel closed before the exit settled, gives no outcome.
#[tokio::test]
async fn a_stop_wait_succeeds_only_on_a_journaled_exit() {
    use intent_core::node_link::StopOutcome;
    let pending = |journaled| StopWait::Pending {
        agent_id: AgentId::from("a1"),
        outcome: StopOutcome::Stopped,
        journaled,
        stop_phases: Arc::new(Mutex::new(StopPhases::default())),
        started_at: tokio::time::Instant::now(),
        slow_warn: SLOW_STOP_WARN_THRESHOLD,
        final_stop: None,
    };
    let (tx, rx) = watch::channel(ExitRecord::Pending);
    let wait = tokio::spawn(pending(rx).wait());
    tx.send_replace(ExitRecord::Lost);
    assert_eq!(wait.await.unwrap(), None, "a lost exit record");

    let (tx, rx) = watch::channel(ExitRecord::Pending);
    let wait = tokio::spawn(pending(rx).wait());
    drop(tx);
    assert_eq!(wait.await.unwrap(), None, "closed before the exit settled");

    let (tx, rx) = watch::channel(ExitRecord::Pending);
    let wait = tokio::spawn(pending(rx).wait());
    tx.send_replace(ExitRecord::Journaled);
    assert_eq!(wait.await.unwrap(), Some(StopOutcome::Stopped));
}

/// A journal pump that ends without an exit record settles the agent's
/// exit as lost (never journaled) and forgets it as exiting, so its stop
/// waits get no outcome and a later stop finds it not running.
#[tokio::test]
async fn a_pump_ending_without_an_exit_record_settles_it_as_lost() {
    use intent_core::node_link::StopOutcome;
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(Storage::open(&dir.path().join("node"), None).unwrap());
    let runner = Runner::new(RunnerConfig {
        one_shot: None,
        node_invite: None,
        home_records: None,
        admission: Arc::new(CountAdmission::new(1)),
        launch: Arc::new(FixtureLaunch(ProviderLaunch {
            config: ProviderConfig {
                ..*intent_providers::find_provider(PROVIDER).unwrap()
            },
            binary: None,
            npx_fallback_binary: None,
            npx_fallback_package: None,
            extra_env: BTreeMap::new(),
        })),
        checkouts: crate::executor::checkout::PlainCheckouts::new(storage.clone()),
        journal: Journal::open(&storage.journal_dir()).unwrap(),
        mcp_bridge_exe: std::env::current_exe().unwrap(),
        git_socket: None,
        pull_staging: storage.pull_staging_dir(),
        pty_ids_dir: Some(storage.pty_ids_dir()),
        forge_git: None,
        home: None,
        auth_failed: Arc::new(|_: &str| {}),
    });
    let id = AgentId::from("a1");
    let (journaled, settled) = watch::channel(ExitRecord::Pending);
    let (_exit_queued_tx, exit_queued_rx) = watch::channel(None);
    let stop_phases = Arc::new(Mutex::new(StopPhases::default()));
    lock(&runner.inner.state)
        .exiting
        .insert(id.clone(), (settled.clone(), stop_phases.clone()));
    let (notes_tx, notes) = mpsc::unbounded_channel();
    let (marks_tx, marks) = mpsc::unbounded_channel();
    drop((notes_tx, marks_tx));
    runner
        .clone()
        .pump(
            (id.clone(), WorkspaceId::from("ws-1")),
            (ActivityTracker::new(), Arc::new(Redactor::default())),
            (notes, marks),
            (journaled, exit_queued_rx, stop_phases),
        )
        .await;
    assert_eq!(*settled.borrow(), ExitRecord::Lost);
    assert!(!lock(&runner.inner.state).exiting.contains_key(&id));
    assert_eq!(runner.stop(&id).wait().await, Some(StopOutcome::NotRunning));
}

/// A stop arriving while the agent is still being set up waits for it to be
/// torn down as well.
#[tokio::test]
async fn node_runner_stop_wait_covers_an_agent_stopped_during_setup() {
    use intent_core::node_link::StopOutcome;
    let Some(h) = harness(1, &["--hang-setup"]) else {
        return;
    };
    h.runner.launch(launch("a1")).await;
    let (agent, child) = agent_pids(&h.storage, "a1").await;
    let outcome = tokio::time::timeout(wait(), h.runner.stop(&AgentId::from("a1")).wait())
        .await
        .unwrap();
    assert_eq!(outcome, Some(StopOutcome::Stopped));
    assert!(gone(agent) && gone(child));
    assert!(lock(&h.admission.running).is_empty());
}

#[tokio::test]
async fn node_runner_enforces_capacity_and_frees_the_slot_on_exit() {
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    h.runner.launch(launch("a2")).await;
    let all = wait_for(&h.runner, "capacity refusal", exited("a2")).await;
    let error = exit_error(find(&all, exited("a2"))).unwrap();
    assert!(error.starts_with(codes::CAPACITY), "{error}");
    assert!(error.contains("1 of 1"), "{error}");
    assert_eq!(h.runner.running(), vec![AgentId::from("a1")]);
    assert_eq!(h.runner.capacity().running_agents, 1);

    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "first exit", exited("a1")).await;
    assert!(
        lock(&h.admission.running).is_empty(),
        "the exit gave the shared slot back"
    );
    h.runner.launch(launch("a3")).await;
    h.runner
        .prompt(&AgentId::from("a3"), "t1".into(), text("hi"))
        .await;
    let all = wait_for(&h.runner, "turn on freed slot", turn_ended("a3", "t1")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a3", "t1"))),
        ("end_turn", None)
    );
    h.runner.shutdown().await;
    assert!(h.runner.running().is_empty());
}

/// A launch the shared limits deny is refused at once with the structured
/// `node-capacity` failure the backend relays as `placement-unavailable`.
#[tokio::test]
async fn node_runner_refuses_over_the_shared_limits_with_the_structured_reason() {
    let Some(h) = harness(1, &[]) else { return };
    h.admission
        .try_admit(&AgentId::from("a-local-agent"))
        .unwrap();
    h.runner.launch(launch("a1")).await;
    let all = wait_for(&h.runner, "capacity refusal", exited("a1")).await;
    match &find(&all, exited("a1")).body {
        JournalBody::Exited {
            error: Some(error),
            failure: Some(failure),
            ..
        } => {
            assert!(error.starts_with(codes::CAPACITY), "{error}");
            assert_eq!(failure.code, codes::CAPACITY);
            assert_eq!(
                failure.data,
                Some(CapacityRefusal::Count {
                    running_agents: 1,
                    agent_cap: 1,
                })
            );
        }
        other => panic!("expected a structured refusal, got {other:?}"),
    }
    assert!(h.runner.running().is_empty(), "the refusal was not queued");
}

/// Before refusing, a launch takes back an idle local agent's slot, as a
/// local spawn would.
#[tokio::test]
async fn node_runner_reclaims_an_idle_local_agent_before_refusing() {
    let Some(h) = harness(1, &[]) else { return };
    let local = AgentId::from("a-idle-local-agent");
    h.admission.try_admit(&local).unwrap();
    lock(&h.admission.idle).push(local.clone());
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hi"))
        .await;
    let all = wait_for(&h.runner, "turn after reclaim", turn_ended("a1", "t1")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a1", "t1"))),
        ("end_turn", None)
    );
    assert!(
        !lock(&h.admission.running).contains(&local),
        "the idle local agent gave its slot back"
    );
    h.runner.shutdown().await;
}

/// A launch refused for its own content (here a malformed profile) never
/// takes back an idle local agent first.
#[tokio::test]
async fn node_runner_reclaims_nothing_for_a_launch_refused_for_another_reason() {
    let Some(h) = harness(1, &[]) else { return };
    let local = AgentId::from("a-idle-local-agent");
    h.admission.try_admit(&local).unwrap();
    lock(&h.admission.idle).push(local.clone());
    let mut command = launch_with_profile("a1", &json!([]));
    command.profile_env = Some(intent_core::node_link::LaunchProfileEnv(json!({
        "providerRef": "codex@work",
        "env": [{ "key": "CODEX_ACCESS_TOKEN", "value": CANARY }],
    })));
    h.runner.launch(command).await;
    let all = wait_for(&h.runner, "profile refusal", exited("a1")).await;
    let error = exit_error(find(&all, exited("a1"))).unwrap();
    assert!(error.starts_with(codes::PROFILE), "{error}");
    assert!(
        lock(&h.admission.running).contains(&local),
        "the idle local agent kept its slot"
    );
}

#[tokio::test]
async fn node_runner_refuses_an_unconfigured_provider_by_name() {
    let Some(h) = harness(2, &[]) else { return };
    let mut command = launch("a1");
    command.provider = "codex".into();
    h.runner.launch(command).await;
    let all = wait_for(&h.runner, "provider refusal", exited("a1")).await;
    let error = exit_error(find(&all, exited("a1"))).unwrap();
    assert!(error.starts_with(codes::PROVIDER), "{error}");
    assert!(error.contains("\"codex\""), "{error}");
    assert!(error.contains("not installed"), "{error}");
    assert!(h.runner.running().is_empty());
    assert!(
        lock(&h.admission.running).is_empty(),
        "a refused provider holds no shared slot"
    );
}

#[tokio::test]
async fn node_runner_journals_a_provider_that_dies_at_start() {
    let Some(h) = harness(1, &["--exit-on-start", "3"]) else {
        return;
    };
    h.runner.launch(launch("a1")).await;
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    let record = find(&all, exited("a1"));
    match &record.body {
        JournalBody::Exited {
            exit_code, error, ..
        } => assert!(
            *exit_code == Some(3)
                || error
                    .as_deref()
                    .is_some_and(|e| e.starts_with(codes::START)),
            "{record:?}"
        ),
        other => panic!("{other:?}"),
    }
    assert_eq!(all.iter().filter(|r| exited("a1")(r)).count(), 1);
    assert!(h.runner.running().is_empty());
}

/// A turn waiting for a provider that never starts, and a turn sent after
/// it exited, say why it exited instead of only "the agent has exited".
#[tokio::test]
async fn node_runner_turn_refusal_carries_the_exit_reason() {
    let Some(h) = harness(1, &["--auth-required-setup"]) else {
        return;
    };
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    let all = wait_for(&h.runner, "waiting turn end", turn_ended("a1", "t1")).await;
    let all = if all.iter().any(exited("a1")) {
        all
    } else {
        wait_for(&h.runner, "exit", exited("a1")).await
    };
    let exit = exit_error(find(&all, exited("a1"))).unwrap().to_owned();
    // A provider without a Default configuration keeps the plain start code.
    assert!(exit.starts_with(codes::START), "{exit}");
    h.runner
        .prompt(&AgentId::from("a1"), "t2".into(), text("late"))
        .await;
    let all = wait_for(&h.runner, "late turn end", turn_ended("a1", "t2")).await;
    for turn in ["t1", "t2"] {
        let (stop_reason, error) = turn_end(find(&all, turn_ended("a1", turn)));
        let error = error.unwrap();
        assert_eq!(stop_reason, "refusal");
        assert!(error.starts_with(codes::NOT_RUNNING), "{turn}: {error}");
        assert!(
            error.contains("the provider did not start"),
            "{turn}: {error}"
        );
        assert!(error.contains(&exit), "{turn}: {error}");
    }
}

/// A provider that exits with a status says so in the late turn's refusal.
#[tokio::test]
async fn node_runner_turn_refusal_names_the_exit_status() {
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("exit"))
        .await;
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    assert_eq!(exit_error(find(&all, exited("a1"))), None);
    h.runner
        .prompt(&AgentId::from("a1"), "t2".into(), text("late"))
        .await;
    let all = wait_for(&h.runner, "late turn end", turn_ended("a1", "t2")).await;
    let (_, error) = turn_end(find(&all, turn_ended("a1", "t2")));
    assert_eq!(
        error,
        Some(format!("{}: the provider exited with status 0", codes::NOT_RUNNING).as_str())
    );
}

fn starts(log: &std::path::Path) -> usize {
    std::fs::read_to_string(log).map_or(0, |log| log.lines().count())
}

/// A provider that exits before it is ready is started once more, and the
/// agent then runs as if its first start had worked.
#[tokio::test]
async fn node_runner_starts_a_provider_once_more_when_its_first_start_fails() {
    let dir = tempfile::tempdir().unwrap();
    let (marker, log) = (dir.path().join("failed-once"), dir.path().join("starts"));
    let Some(h) = harness(
        1,
        &[
            "--exit-on-first-start",
            marker.to_str().unwrap(),
            "--log-start",
            log.to_str().unwrap(),
        ],
    ) else {
        return;
    };
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    let all = wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
    let (stop_reason, error) = turn_end(find(&all, turn_ended("a1", "t1")));
    assert_eq!((stop_reason, error), ("end_turn", None));
    assert_eq!(all.iter().filter(|r| started("a1")(r)).count(), 1);
    assert!(!all.iter().any(exited("a1")), "{all:#?}");
    assert_eq!(starts(&log), 2);
}

/// A provider that times out on both starts exits once, saying why, and a
/// turn sent after it is told the same reason.
#[tokio::test]
async fn node_runner_gives_up_after_the_second_start_and_says_why() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("starts");
    let Some(h) = harness(
        1,
        &[
            "--slow-initialize",
            "15000",
            "--log-start",
            log.to_str().unwrap(),
        ],
    ) else {
        return;
    };
    // Long enough for a loaded machine to boot node and log each start.
    h.runner
        .set_initialize_timeouts(Duration::from_secs(3), Duration::from_secs(60));
    h.runner.launch(launch("a1")).await;
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    let exit = exit_error(find(&all, exited("a1"))).unwrap().to_owned();
    assert_eq!(
        exit,
        format!("{}: request `initialize` timed out", codes::START)
    );
    assert_eq!(all.iter().filter(|r| exited("a1")(r)).count(), 1);
    assert_eq!(starts(&log), 2);
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("late"))
        .await;
    let all = wait_for(&h.runner, "late turn end", turn_ended("a1", "t1")).await;
    let (_, error) = turn_end(find(&all, turn_ended("a1", "t1")));
    let error = error.unwrap();
    assert!(error.starts_with(codes::NOT_RUNNING), "{error}");
    assert!(error.contains(&exit), "{error}");
}

/// The second start after a bind gets the ordinary timeout, not the cold
/// one the first start used.
#[tokio::test]
async fn node_runner_retries_a_cold_start_with_the_ordinary_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let (marker, log) = (dir.path().join("failed-once"), dir.path().join("starts"));
    let Some(h) = harness(
        1,
        &[
            "--exit-on-first-start",
            marker.to_str().unwrap(),
            "--slow-initialize",
            "15000",
            "--log-start",
            log.to_str().unwrap(),
        ],
    ) else {
        return;
    };
    h.runner
        .set_initialize_timeouts(Duration::from_secs(3), Duration::from_secs(60));
    h.runner.adopt_head(Some("hs-1"), &[]);
    h.runner.launch(launch("a1")).await;
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    let exit = exit_error(find(&all, exited("a1"))).unwrap();
    assert!(exit.contains("request `initialize` timed out"), "{exit}");
    assert_eq!(starts(&log), 2);
}

/// A sign-in failure at start is not retried: a second start would fail
/// the same way.
#[tokio::test]
async fn node_runner_does_not_retry_a_sign_in_failure() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("starts");
    let Some(h) = harness(
        1,
        &[
            "--auth-required-setup",
            "--log-start",
            log.to_str().unwrap(),
        ],
    ) else {
        return;
    };
    h.runner.launch(launch("a1")).await;
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    let exit = exit_error(find(&all, exited("a1"))).unwrap();
    assert!(exit.starts_with(codes::START), "{exit}");
    assert_eq!(starts(&log), 1);
}

/// Only the first agent started after a link binds gets the longer cold
/// `initialize` timeout.
#[tokio::test]
async fn node_runner_allows_a_slow_start_only_for_the_first_launch_after_a_bind() {
    let Some(h) = harness(2, &["--slow-initialize", "1000"]) else {
        return;
    };
    h.runner
        .set_initialize_timeouts(Duration::from_millis(300), Duration::from_secs(20));
    h.runner.adopt_head(Some("hs-1"), &[]);
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "cold start", started("a1")).await;
    h.runner.launch(launch("a2")).await;
    let all = wait_for(&h.runner, "warm start timeout", exited("a2")).await;
    let exit = exit_error(find(&all, exited("a2"))).unwrap();
    assert!(exit.contains("request `initialize` timed out"), "{exit}");
    assert!(!all.iter().any(exited("a1")), "{all:#?}");
}

/// Default `initialize` budgets give warm npx launches at least the local
/// npx budget (`NPX_INITIALIZE_TIMEOUT`), on both first start and retry.
#[test]
fn node_runner_default_warm_npx_timeout_matches_local_npx_budget() {
    let dir = tempfile::tempdir().unwrap();
    let h = harness_with(dir.path().join("node"), 1, &[]);
    h.runner.adopt_head(Some("hs-1"), &[]);
    let expected_warm_npx =
        intent_acp::initialize_timeout().max(intent_acp::NPX_INITIALIZE_TIMEOUT);
    assert!(h.runner.initialize_timeout(false, true) >= COLD_INITIALIZE_TIMEOUT);
    assert_eq!(h.runner.initialize_timeout(false, true), expected_warm_npx);
    assert_eq!(h.runner.initialize_timeout(true, true), expected_warm_npx);
    assert_eq!(
        h.runner.initialize_timeout(false, false),
        intent_acp::initialize_timeout()
    );
}

/// A warm remote launch through `npx` must not get a shorter `initialize`
/// budget than a local npx launch: after the first launch consumes the cold
/// allowance, a second npx agent answering slower than the non-npx warm
/// timeout still starts.
#[cfg(unix)]
#[tokio::test]
async fn node_runner_warm_npx_start_gets_at_least_npx_initialize_timeout() {
    let Some(node) = intent_providers::resolve_on_path("node") else {
        eprintln!("skipping node runner test: node not on PATH");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let script = format!(
        "{}/tests/fixtures/node-test-agent.mjs",
        env!("CARGO_MANIFEST_DIR")
    );
    let package = intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE;
    let fake_npx = dir.path().join("fake-npx");
    intent_acp::fake_npx::FakeNpx::new(package)
        .then(&format!(
            "exec {} {} --slow-initialize 1000",
            intent_acp::fake_npx::sh_quote(&node.to_string_lossy()),
            intent_acp::fake_npx::sh_quote(&script),
        ))
        .write(&fake_npx)
        .unwrap();
    let config = ProviderConfig {
        base_args: &[],
        ..*intent_providers::find_provider(PROVIDER).unwrap()
    };
    let storage = Arc::new(Storage::open(&dir.path().join("node"), None).unwrap());
    let journal = Journal::open(&storage.journal_dir()).unwrap();
    let checkouts = crate::executor::checkout::PlainCheckouts::new(storage.clone());
    let runner = Runner::new(RunnerConfig {
        one_shot: None,
        node_invite: None,
        home_records: None,
        admission: Arc::new(CountAdmission::new(2)),
        launch: Arc::new(FixtureLaunch(ProviderLaunch {
            config,
            binary: None,
            npx_fallback_binary: Some(fake_npx),
            npx_fallback_package: Some(package),
            extra_env: BTreeMap::new(),
        })),
        checkouts,
        journal,
        mcp_bridge_exe: std::env::current_exe().unwrap(),
        git_socket: None,
        pull_staging: storage.pull_staging_dir(),
        pty_ids_dir: Some(storage.pty_ids_dir()),
        forge_git: None,
        home: Some(dir.path().join("home")),
        auth_failed: Arc::new(|_| {}),
    });
    // Non-npx warm timeout (300ms) is shorter than the fake npx's 1000ms
    // `initialize` delay; warm npx starts must still keep at least
    // `NPX_INITIALIZE_TIMEOUT`.
    runner.set_initialize_timeouts(Duration::from_millis(300), Duration::from_secs(20));
    runner.adopt_head(Some("hs-1"), &[]);
    runner.launch(launch("a1")).await;
    wait_for(&runner, "cold npx start", started("a1")).await;
    runner.launch(launch("a2")).await;
    let all = wait_for(&runner, "warm npx start", started("a2")).await;
    assert!(!all.iter().any(exited("a1")), "{all:#?}");
    assert!(!all.iter().any(exited("a2")), "{all:#?}");
    runner.shutdown().await;
}

#[tokio::test]
async fn node_runner_stop_during_setup_ends_waiting_turns() {
    let Some(h) = harness(1, &["--hang-setup"]) else {
        return;
    };
    h.runner.launch(launch("a1")).await;
    let (agent, child) = agent_pids(&h.storage, "a1").await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    h.runner.stop(&AgentId::from("a1"));
    let all = wait_for(&h.runner, "waiting turn end", turn_ended("a1", "t1")).await;
    let (stop_reason, error) = turn_end(find(&all, turn_ended("a1", "t1")));
    assert_eq!(stop_reason, "refusal");
    assert!(error.unwrap().starts_with(codes::NOT_RUNNING), "{error:?}");
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    assert_eq!(exit_error(find(&all, exited("a1"))), None);
    assert_gone(agent).await;
    assert_gone(child).await;
}

#[tokio::test]
async fn node_runner_refuses_a_second_turn_and_cancels_the_first() {
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("@block"))
        .await;
    wait_for(&h.runner, "first turn output", |r| {
        r.turn_id.as_deref() == Some("t1") && matches!(r.body, JournalBody::Notification { .. })
    })
    .await;
    h.runner
        .prompt(&AgentId::from("a1"), "t2".into(), text("second"))
        .await;
    let all = wait_for(&h.runner, "busy refusal", turn_ended("a1", "t2")).await;
    let (stop_reason, error) = turn_end(find(&all, turn_ended("a1", "t2")));
    assert_eq!(stop_reason, "refusal");
    assert!(error.unwrap().starts_with(codes::BUSY), "{error:?}");

    h.runner.cancel(&AgentId::from("a1"));
    let all = wait_for(&h.runner, "cancelled turn", turn_ended("a1", "t1")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a1", "t1"))),
        ("cancelled", None)
    );

    // The agent takes turns again after the cancelled one.
    h.runner
        .prompt(&AgentId::from("a1"), "t3".into(), text("again"))
        .await;
    let all = wait_for(&h.runner, "next turn", turn_ended("a1", "t3")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a1", "t3"))),
        ("end_turn", None)
    );
    h.runner.shutdown().await;
}

/// The fixture's directives are whole prompts: a prompt that only mentions
/// one (a stopped "@block" message redelivered with the next, as during
/// intentd#3707) runs as an ordinary turn instead of parking, and a
/// misspelled directive fails at once instead of hanging the test. The
/// first turn's checkout notice block does not hide a directive.
#[tokio::test]
async fn node_fixture_directives_trigger_only_on_the_whole_prompt() {
    let Some(h) = harness(1, &[]) else { return };
    *h.checkouts.notice.lock().unwrap() = Some("wip-not-restored.".into());
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "first".into(), text("@block first"))
        .await;
    wait_for(&h.runner, "first turn output", |r| {
        r.turn_id.as_deref() == Some("first") && matches!(r.body, JournalBody::Notification { .. })
    })
    .await;
    h.runner.cancel(&AgentId::from("a1"));
    let all = wait_for(&h.runner, "cancelled turn", turn_ended("a1", "first")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a1", "first"))),
        ("cancelled", None),
        "a first-turn @block parks behind the checkout notice"
    );
    let prompts = [
        "sixth block\n\nseventh",
        "@block sixth\n\nseventh",
        "a block slow-cancel with many words, slow spawn-exit",
    ];
    for (i, prompt) in prompts.iter().enumerate() {
        let turn = format!("t{i}");
        h.runner
            .prompt(&AgentId::from("a1"), turn.clone(), text(prompt))
            .await;
        let all = wait_for(&h.runner, prompt, turn_ended("a1", &turn)).await;
        assert_eq!(
            turn_end(find(&all, turn_ended("a1", &turn))),
            ("end_turn", None),
            "{prompt:?}"
        );
    }
    h.runner
        .prompt(&AgentId::from("a1"), "typo".into(), text("@blok"))
        .await;
    let all = wait_for(&h.runner, "typo", turn_ended("a1", "typo")).await;
    let (_, error) = turn_end(find(&all, turn_ended("a1", "typo")));
    assert!(error.unwrap().contains("@blok"), "{error:?}");
    assert_eq!(h.runner.running(), vec![AgentId::from("a1")]);
    h.runner.shutdown().await;
}

#[tokio::test]
async fn node_runner_answers_a_prompt_for_an_exited_agent() {
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t9".into(), text("late"))
        .await;
    let all = wait_for(&h.runner, "late turn end", turn_ended("a1", "t9")).await;
    let (_, error) = turn_end(find(&all, turn_ended("a1", "t9")));
    assert!(error.unwrap().starts_with(codes::NOT_RUNNING), "{error:?}");
    // An agent never launched here is not journaled at all.
    let before = records(&h.runner).await.len();
    h.runner
        .prompt(&AgentId::from("ghost"), "t1".into(), text("?"))
        .await;
    h.runner.stop(&AgentId::from("ghost"));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(records(&h.runner).await.len(), before);
}

#[tokio::test]
async fn node_runner_tags_every_chunk_of_a_turn_even_when_the_journal_lags() {
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    // 201 notifications arrive faster than they are fsync'd; the turn ends
    // (and the next one starts) while most are still queued.
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("@many"))
        .await;
    wait_for(&h.runner, "first turn end", turn_ended("a1", "t1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t2".into(), text("next"))
        .await;
    let all = wait_for(&h.runner, "second turn end", turn_ended("a1", "t2")).await;
    let tag = |r: &JournalRecord| match &r.body {
        JournalBody::Notification { notification } => {
            let text = notification.to_string();
            if text.contains("chunk ") || text.contains("echo: @many") {
                Some(("t1", r.turn_id.clone()))
            } else if text.contains("echo: next") {
                Some(("t2", r.turn_id.clone()))
            } else {
                None
            }
        }
        _ => None,
    };
    let tags: Vec<_> = all.iter().filter_map(tag).collect();
    assert_eq!(tags.len(), 202, "{tags:?}");
    for (expected, actual) in &tags {
        assert_eq!(actual.as_deref(), Some(*expected), "{tags:?}");
    }
    // Each turn's output precedes its end.
    let last_t1 = all
        .iter()
        .rposition(|r| {
            r.turn_id.as_deref() == Some("t1") && matches!(r.body, JournalBody::Notification { .. })
        })
        .unwrap();
    assert!(last_t1 < all.iter().position(turn_ended("a1", "t1")).unwrap());
    h.runner.shutdown().await;
}

#[tokio::test]
async fn node_runner_kills_leftover_children_when_the_provider_exits_by_itself() {
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    let (agent, child) = agent_pids(&h.storage, "a1").await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("exit"))
        .await;
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    match &find(&all, exited("a1")).body {
        JournalBody::Exited {
            exit_code, error, ..
        } => {
            assert_eq!((*exit_code, error.as_deref()), (Some(0), None));
        }
        other => panic!("{other:?}"),
    }
    assert_gone(agent).await;
    assert_gone(child).await;
    assert!(h.runner.running().is_empty());
}

#[tokio::test]
async fn node_runner_kills_a_helper_in_its_own_process_group_after_a_natural_exit() {
    let Some(h) = harness(1, &["--detached-helper"]) else {
        return;
    };
    h.runner.launch(launch("a1")).await;
    let (agent, helper) = agent_pids(&h.storage, "a1").await;
    // Once the provider exits, the helper is reparented and no longer its
    // descendant; the runner must already know it.
    let deadline = tokio::time::Instant::now() + wait();
    while !h
        .runner
        .tracked_descendants(&AgentId::from("a1"))
        .contains(&helper)
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "helper never tracked"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("exit"))
        .await;
    wait_for(&h.runner, "exit", exited("a1")).await;
    assert_gone(agent).await;
    assert_gone(helper).await;
}

/// The provider starts a helper in its own process group during startup and
/// exits on its first prompt, before any periodic snapshot can have run.
/// Nothing here waits on the tracker.
#[tokio::test]
async fn node_runner_kills_a_startup_helper_when_the_provider_exits_on_its_first_prompt() {
    let Some(h) = harness(1, &["--detached-helper"]) else {
        return;
    };
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("exit"))
        .await;
    let (agent, helper) = agent_pids(&h.storage, "a1").await;
    wait_for(&h.runner, "exit", exited("a1")).await;
    assert_gone(agent).await;
    assert_gone(helper).await;
}

/// A helper started in its own process group in the middle of a session,
/// immediately before the provider exits, is seen by no snapshot; on Linux
/// the run marker in its inherited environment still identifies it.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn node_runner_kills_a_helper_started_just_before_the_provider_exits() {
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("@spawn-exit"))
        .await;
    wait_for(&h.runner, "exit", exited("a1")).await;
    let path = h
        .storage
        .agent_dir(&AgentId::from("a1"))
        .unwrap()
        .join("late-helper.pid");
    let pid: i32 = std::fs::read_to_string(&path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_gone(pid).await;
}

#[tokio::test]
async fn node_runner_refuses_launches_once_shutdown_began() {
    let Some(h) = harness(2, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    h.runner.shutdown().await;
    h.runner.launch(launch("a2")).await;
    let all = wait_for(&h.runner, "refusal", exited("a2")).await;
    let error = exit_error(find(&all, exited("a2"))).unwrap();
    assert!(error.starts_with(codes::SHUTTING_DOWN), "{error}");
    assert!(h.runner.running().is_empty());
    assert!(
        !h.storage
            .agent_dir(&AgentId::from("a2"))
            .unwrap()
            .join("agent.pid")
            .exists(),
        "no provider was started"
    );
}

#[tokio::test]
async fn node_runner_shutdown_waits_until_queued_output_and_exit_are_journaled() {
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("@many"))
        .await;
    // Stop as soon as the burst starts arriving, with most of it queued.
    wait_for(&h.runner, "first output", |r| {
        matches!(r.body, JournalBody::Notification { .. })
    })
    .await;
    h.runner.shutdown().await;
    let all = records(&h.runner).await;
    assert_eq!(
        all.iter().filter(|r| exited("a1")(r)).count(),
        1,
        "the exit is journaled before shutdown returns: {all:#?}"
    );
    // Nothing is appended after shutdown returned.
    let count = all.len();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(records(&h.runner).await.len(), count);
}

#[test]
fn node_test_agent_fixture_exists() {
    assert!(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/node-test-agent.mjs"
    ))
    .is_file());
}

fn started(id: &str) -> impl Fn(&JournalRecord) -> bool + '_ {
    move |r| {
        r.agent_id().is_some_and(|a| a.0 == id) && matches!(r.body, JournalBody::Started { .. })
    }
}

/// Wait until the runner asked for `count` WIP pushes.
async fn wait_pushes(h: &Harness, count: usize) -> Vec<AgentId> {
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        let pushes = h.checkouts.pushes.lock().unwrap().clone();
        if pushes.len() >= count {
            return pushes;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected {count} WIP pushes, got {pushes:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A launched agent reports `Started` (with the launched commit) once its
/// checkout and session are ready, before any turn output; its work is
/// pushed back after every turn, and a plain stop right after a completed
/// turn-end push skips the redundant exit push.
#[tokio::test]
async fn node_runner_reports_started_and_pushes_wip_after_turns_and_on_exit() {
    let Some(h) = harness(2, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    let all = wait_for(&h.runner, "started", started("a1")).await;
    let record = find(&all, started("a1"));
    assert!(
        matches!(&record.body, JournalBody::Started { base_commit } if base_commit == "base"),
        "{record:#?}"
    );
    assert!(h.checkouts.pushes.lock().unwrap().is_empty());

    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    let all = wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
    let start = all.iter().position(started("a1")).unwrap();
    let first_output = all
        .iter()
        .position(|r| r.turn_id.as_deref() == Some("t1"))
        .unwrap();
    assert!(start < first_output, "{all:#?}");
    assert_eq!(wait_pushes(&h, 1).await, vec![AgentId::from("a1")]);

    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
    assert_eq!(
        h.checkouts.pushes.lock().unwrap().len(),
        1,
        "a plain stop after a completed turn-end push skips the redundant exit push"
    );
}

/// Regression: a plain stop right after a turn ends (such as remote quota
/// failover) must not block `StopWait` / `Exited` behind an in-flight
/// `Push::TurnEnd`, nor queue a second redundant exit push behind it.
#[tokio::test]
async fn node_runner_plain_stop_does_not_block_on_in_flight_turn_end_push() {
    use intent_core::node_link::StopOutcome;
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    h.runner.prompt(&id, "t1".into(), text("hello")).await;
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();

    // Stop while Push::TurnEnd is still holding the push lock.
    let outcome = tokio::time::timeout(wait(), h.runner.stop(&id).wait())
        .await
        .expect("plain stop blocked behind an in-flight turn-end push");
    assert_eq!(outcome, Some(StopOutcome::Stopped));
    assert!(records(&h.runner).await.iter().any(exited("a1")));

    release.send(()).unwrap();
    // timing-guard: short settle window to confirm no second exit push runs
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        h.checkouts.pushes.lock().unwrap().as_slice(),
        &[id],
        "only the in-flight turn-end push ran"
    );
}

/// Regression: when a plain stop delegates the agent's exit backup to an
/// in-flight `Push::TurnEnd` and daemon shutdown then runs before that held
/// push finishes, shutdown cancels the held push, rebounds it to a bounded
/// `FINAL_PUSH_TIMEOUT` backup, and waits for it before returning.
#[tokio::test]
async fn node_runner_shutdown_completes_a_deferred_plain_stop_backup() {
    use crate::executor::checkout::{FINAL_PUSH_TIMEOUT, WIP_PUSH_TIMEOUT};
    use intent_core::node_link::StopOutcome;
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    // Never released: only shutdown can cancel this held turn-end push.
    let (_release, release_rx) = tokio::sync::oneshot::channel::<()>();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    h.runner.prompt(&id, "t1".into(), text("hello")).await;
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();

    // Plain stop completes immediately while delegating backup to TurnEnd.
    let outcome = tokio::time::timeout(wait(), h.runner.stop(&id).wait())
        .await
        .expect("plain stop blocked behind held turn-end push");
    assert_eq!(outcome, Some(StopOutcome::Stopped));
    assert!(h.runner.running().is_empty());

    // Shutdown without releasing the held push must still complete a bounded
    // final backup before returning.
    tokio::time::timeout(wait(), h.runner.shutdown())
        .await
        .expect("shutdown hung on deferred plain-stop backup");
    assert_eq!(
        h.checkouts.pushes.lock().unwrap().as_slice(),
        &[id.clone(), id],
        "shutdown ran the replacement final backup for the deferred turn-end push"
    );
    assert_eq!(
        h.checkouts.push_timeouts.lock().unwrap().as_slice(),
        &[WIP_PUSH_TIMEOUT, FINAL_PUSH_TIMEOUT]
    );
}

/// Regression: when a plain stop delegates the agent's exit backup to a held
/// `Push::TurnEnd` and that turn-end push subsequently fails after `StopAck`
/// has already been sent, the turn-end task performs a bounded replacement
/// backup (`PLAIN_EXIT_PUSH_TIMEOUT`) instead of leaving head's refs stale.
#[tokio::test]
async fn node_runner_failed_held_turn_end_retries_after_plain_stop() {
    use crate::executor::checkout::{PLAIN_EXIT_PUSH_TIMEOUT, WIP_PUSH_TIMEOUT};
    use intent_core::node_link::StopOutcome;
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;

    h.checkouts
        .fail_pushes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (entered1_tx, entered1) = tokio::sync::oneshot::channel();
    let (release1, release1_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered1_tx, release1_rx));
    h.runner.prompt(&id, "t1".into(), text("hello")).await;
    tokio::time::timeout(wait(), entered1)
        .await
        .unwrap()
        .unwrap();

    // Plain stop completes immediately while Push::TurnEnd is still held.
    let outcome = tokio::time::timeout(wait(), h.runner.stop(&id).wait())
        .await
        .expect("plain stop blocked behind held turn-end push");
    assert_eq!(outcome, Some(StopOutcome::Stopped));

    // Arm a second hold so we observe the replacement push deterministically
    // and let it succeed once the first attempt fails.
    let (entered2_tx, entered2) = tokio::sync::oneshot::channel();
    let (release2, release2_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered2_tx, release2_rx));

    // Release attempt 1; it fails because fail_pushes is still true.
    release1.send(()).unwrap();
    tokio::time::timeout(wait(), entered2)
        .await
        .expect("failed deferred turn-end push did not retry a replacement backup")
        .unwrap();

    h.checkouts
        .fail_pushes
        .store(false, std::sync::atomic::Ordering::SeqCst);
    release2.send(()).unwrap();
    let deadline = tokio::time::Instant::now() + wait();
    while lock(&h.runner.inner.pumps)
        .iter()
        .any(|pump| !pump.is_finished())
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "deferred replacement backup never finished"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert_eq!(
        h.checkouts.pushes.lock().unwrap().as_slice(),
        &[id.clone(), id]
    );
    assert_eq!(
        h.checkouts.push_timeouts.lock().unwrap().as_slice(),
        &[WIP_PUSH_TIMEOUT, PLAIN_EXIT_PUSH_TIMEOUT]
    );
}

/// Regression: when a turn-end push fails, a later plain stop still pushes on
/// exit, bounded by `PLAIN_EXIT_PUSH_TIMEOUT`.
#[tokio::test]
async fn node_runner_plain_stop_still_pushes_after_a_failed_turn_end_push() {
    use crate::executor::checkout::{PLAIN_EXIT_PUSH_TIMEOUT, WIP_PUSH_TIMEOUT};
    use intent_core::node_link::StopOutcome;
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;

    h.checkouts
        .fail_pushes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    h.runner.prompt(&id, "t1".into(), text("hello")).await;
    wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
    wait_pushes(&h, 1).await;
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        let settled = lock(&h.runner.inner.state)
            .agents
            .get(&id)
            .is_none_or(|agent| lock(&agent.turn_push).in_flight.is_empty());
        if settled {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "failed turn-end push never finished"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    h.checkouts
        .fail_pushes
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let outcome = tokio::time::timeout(wait(), h.runner.stop(&id).wait())
        .await
        .unwrap();
    assert_eq!(outcome, Some(StopOutcome::Stopped));
    assert_eq!(
        h.checkouts.pushes.lock().unwrap().as_slice(),
        &[id.clone(), id]
    );
    assert_eq!(
        h.checkouts.push_timeouts.lock().unwrap().as_slice(),
        &[WIP_PUSH_TIMEOUT, PLAIN_EXIT_PUSH_TIMEOUT]
    );
}

/// Regression: a plain stop of a home-sharing agent does not block `StopWait`
/// behind the home push lock; it schedules a background backup on the home
/// watcher instead.
#[tokio::test]
async fn node_runner_plain_stop_of_home_agent_skips_blocking_home_push() {
    use intent_core::node_link::{
        CheckoutOf, HomeOpen, HomeOpenOutcome, HomeRef, LinkId, PreparedCheckout, StopOutcome,
    };
    let Some(h) = harness(1, &[]) else { return };
    let ws = WorkspaceId::from("ws-1");
    let home_id = intent_core::HomeId::from("home-1");
    let home_ref = HomeRef {
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
    };
    let reply = h
        .runner
        .home_open(HomeOpen {
            request_id: LinkId::new_v4(),
            workspace_id: ws.clone(),
            home_id: home_id.clone(),
            base_commit: "base".into(),
            repo_key: "repo".into(),
            checkout: PreparedCheckout {
                submodules: Vec::new(),
                setup: None,
            },
            restore: None,
        })
        .await;
    assert_eq!(reply.outcome, HomeOpenOutcome::Ready, "{reply:?}");

    let opened = h
        .runner
        .leased_home(&home_ref.workspace_id, &home_ref.home_id)
        .expect("home opened");
    let mut setup_done = opened.setup_done.subscribe();
    let _ = setup_done.wait_for(|done| *done).await;

    let mut cmd = launch("a1");
    cmd.checkout_of = Some(CheckoutOf::Home(home_ref.clone()));
    h.runner.launch(cmd).await;
    wait_for(&h.runner, "started", started("a1")).await;

    // Hold the home push lock (simulating watch_home or another home push).
    *lock(&opened.wip_due) = None;
    let held = opened.pushed.lock().await;

    let outcome = tokio::time::timeout(wait(), h.runner.stop(&AgentId::from("a1")).wait())
        .await
        .expect("home-sharing agent plain stop blocked on home push lock");
    assert_eq!(outcome, Some(StopOutcome::Stopped));
    assert!(
        lock(&opened.wip_due).is_some(),
        "plain stop scheduled a background backup on the home watcher"
    );
    drop(held);
}

fn home_open_frame(workspace: &str, home: &str) -> intent_core::node_link::HomeOpen {
    intent_core::node_link::HomeOpen {
        request_id: intent_core::node_link::LinkId::new_v4(),
        workspace_id: WorkspaceId::from(workspace),
        home_id: intent_core::HomeId::from(home),
        base_commit: "base".into(),
        repo_key: "repo".into(),
        checkout: intent_core::node_link::PreparedCheckout {
            submodules: Vec::new(),
            setup: None,
        },
        restore: None,
    }
}

/// Open `home` of ws-1, then close it as a restart does: it stays leased
/// with its checkout on disk, and the next launch into it reopens it.
async fn leased_unopened_home(h: &Harness, home: &str) -> intent_core::node_link::HomeRef {
    let reply = h.runner.home_open(home_open_frame("ws-1", home)).await;
    assert_eq!(
        reply.outcome,
        intent_core::node_link::HomeOpenOutcome::Ready,
        "{reply:?}"
    );
    let home = intent_core::node_link::HomeRef {
        workspace_id: WorkspaceId::from("ws-1"),
        home_id: intent_core::HomeId::from(home),
    };
    wait_for_home_setup_done(&h.runner, &home.workspace_id, &home.home_id).await;
    h.runner.close_homes();
    assert!(h.runner.leased_unopened(&home));
    home
}

/// Regression (intent1, 2026-12-20): a fresh home open stalled in its
/// checkout held the one runner-wide open lock, so the bind-time reopen and
/// every launch into a leased home not reopened since the restart waited
/// behind it, and no agent started for ten minutes.
#[tokio::test]
async fn node_runner_stalled_home_open_does_not_block_launch_into_another_home() {
    use intent_core::node_link::{CheckoutOf, HomeOpenOutcome, HomeRef};
    let Some(h) = harness(2, &[]) else { return };
    let home_a = leased_unopened_home(&h, "home-a").await;

    let pause = intentd_test_support::PausePoint::new("home-b checkout");
    *h.checkouts.hold_prepare_home.lock().unwrap() =
        Some((intent_core::HomeId::from("home-b"), pause.clone()));
    let runner = h.runner.clone();
    let mut open_b =
        tokio::spawn(async move { runner.home_open(home_open_frame("ws-2", "home-b")).await });
    pause.reached(&mut open_b).await;

    // The bind-time reopen of the whole lease runs too, as after a restart.
    let home_b = HomeRef {
        workspace_id: WorkspaceId::from("ws-2"),
        home_id: intent_core::HomeId::from("home-b"),
    };
    let runner = h.runner.clone();
    let lease = vec![home_b, home_a.clone()];
    let resume = tokio::spawn(async move { runner.resume_leased_homes(&lease).await });

    let mut cmd = launch("a1");
    cmd.checkout_of = Some(CheckoutOf::Home(home_a));
    h.runner.launch(cmd).await;
    wait_for(
        &h.runner,
        "a1 started while home-b's open is stalled",
        started("a1"),
    )
    .await;

    pause.release();
    let reply = tokio::time::timeout(wait(), open_b)
        .await
        .expect("home-b's open ended once released")
        .unwrap();
    assert_eq!(reply.outcome, HomeOpenOutcome::Ready, "{reply:?}");
    tokio::time::timeout(wait(), resume)
        .await
        .expect("the bind-time reopen ended")
        .unwrap();
}

/// A launch whose own home stays busy past the home wait exits with a
/// journaled checkout failure instead of waiting without end.
#[tokio::test]
async fn node_runner_launch_into_a_home_held_past_the_wait_exits_with_a_checkout_failure() {
    use intent_core::node_link::{CheckoutOf, HomeOpenOutcome};
    let Some(h) = harness(2, &[]) else { return };
    let home_a = leased_unopened_home(&h, "home-a").await;
    h.runner.set_home_wait(Duration::from_millis(200));

    let pause = intentd_test_support::PausePoint::new("home-a reopen");
    *h.checkouts.hold_prepare_home.lock().unwrap() = Some((home_a.home_id.clone(), pause.clone()));
    let runner = h.runner.clone();
    let mut open_a =
        tokio::spawn(async move { runner.home_open(home_open_frame("ws-1", "home-a")).await });
    pause.reached(&mut open_a).await;

    let mut cmd = launch("a1");
    cmd.checkout_of = Some(CheckoutOf::Home(home_a));
    h.runner.launch(cmd).await;
    let all = wait_for(&h.runner, "a1 exited", exited("a1")).await;
    let error = exit_error(find(&all, exited("a1"))).expect("an exit error");
    assert!(
        error.starts_with(codes::CHECKOUT) && error.contains("home-a"),
        "{error}"
    );
    assert!(!all.iter().any(started("a1")), "a1 never started");

    pause.release();
    let reply = tokio::time::timeout(wait(), open_a)
        .await
        .expect("home-a's open ended once released")
        .unwrap();
    assert_eq!(reply.outcome, HomeOpenOutcome::Ready, "{reply:?}");
}

/// The runner's waits name what a launch waits behind: the intent1 hang
/// (2026-12-20) held launches about 15 minutes behind a home lock, and only
/// hours of log reading found the operation holding it.
#[tokio::test]
async fn node_runner_waits_name_the_home_lock_holder_and_the_waiting_launch() {
    use intent_core::node_link::{CheckoutOf, HomeOpenOutcome};
    let Some(h) = harness(2, &[]) else { return };
    let home_a = leased_unopened_home(&h, "home-a").await;

    let pause = intentd_test_support::PausePoint::new("home-a open");
    *h.checkouts.hold_prepare_home.lock().unwrap() = Some((home_a.home_id.clone(), pause.clone()));
    let runner = h.runner.clone();
    let mut open_a =
        tokio::spawn(async move { runner.home_open(home_open_frame("ws-1", "home-a")).await });
    pause.reached(&mut open_a).await;

    let mut cmd = launch("a1");
    cmd.checkout_of = Some(CheckoutOf::Home(home_a));
    h.runner.launch(cmd).await;
    let waits = wait_for_waits(&h.runner, "a1 waiting for home-a's lock", |waits| {
        waits
            .home_locks
            .iter()
            .any(|lock| lock.home_id == "home-a" && !lock.state.waiters.is_empty())
    })
    .await;
    assert_eq!(waits.backend, "backend");
    let [launch] = waits.launches.as_slice() else {
        panic!("one launch waits: {waits:?}");
    };
    assert_eq!(
        (
            launch.agent_id.as_str(),
            launch.stage.as_str(),
            launch.home_id.as_deref()
        ),
        ("a1", "homeLock", Some("home-a")),
        "{waits:?}"
    );
    let [lock] = waits.home_locks.as_slice() else {
        panic!("one home lock is held: {waits:?}");
    };
    assert_eq!(lock.lock, "home");
    assert_eq!(
        lock.state.holder.as_ref().map(|holder| holder.op.as_str()),
        Some("open"),
        "{waits:?}"
    );
    let waiters: Vec<&str> = lock.state.waiters.iter().map(|w| w.op.as_str()).collect();
    assert_eq!(waiters, ["reopen"], "{waits:?}");
    let json = serde_json::to_value(&waits).unwrap();
    assert_eq!(json["homeLocks"][0]["holder"]["op"], "open", "{json}");
    assert_eq!(json["homeLocks"][0]["waiters"][0]["op"], "reopen", "{json}");
    assert_eq!(json["launches"][0]["stage"], "homeLock", "{json}");

    pause.release();
    let reply = tokio::time::timeout(wait(), open_a)
        .await
        .expect("home-a's open ended once released")
        .unwrap();
    assert_eq!(reply.outcome, HomeOpenOutcome::Ready, "{reply:?}");
    wait_for(&h.runner, "a1 started", started("a1")).await;
    wait_for_waits(&h.runner, "nothing in flight", |waits| {
        waits.launches.is_empty() && waits.home_locks.is_empty()
    })
    .await;
}

/// A launch that moves from one pending wait to the next (a checkout
/// removal, then a reclaim) keeps its arrival for `waitedMs`, while
/// `stageMs` counts only the current wait.
#[tokio::test]
async fn node_runner_waits_count_a_pending_stage_from_its_own_start() {
    let Some(h) = harness(2, &[]) else { return };
    let arrived = std::time::Instant::now()
        .checked_sub(Duration::from_secs(300))
        .expect("the clock is past five minutes");
    let _reclaim = h.runner.inner.pending_launches.enter(
        &AgentId::from("a1"),
        &WorkspaceId::from("ws-1"),
        super::waits::LaunchStage::Reclaim,
        arrived,
    );
    let waits = h.runner.waits("backend");
    let [launch] = waits.launches.as_slice() else {
        panic!("one launch waits: {waits:?}");
    };
    assert_eq!(launch.stage, "reclaim");
    assert!(launch.waited_ms >= 300_000, "{launch:?}");
    assert!(launch.stage_ms < launch.waited_ms, "{launch:?}");
}

async fn wait_for_waits(
    runner: &Runner,
    what: &str,
    want: impl Fn(&intent_transport::RunnerWaits) -> bool,
) -> intent_transport::RunnerWaits {
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        let waits = runner.waits("backend");
        if want(&waits) {
            return waits;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}; waits stuck at {waits:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A launch whose agent's checkout stays under removal past the wait exits
/// with a journaled checkout failure instead of waiting without end.
#[tokio::test]
async fn node_runner_a_launch_held_past_the_checkout_removal_wait_exits_with_a_checkout_failure() {
    let Some(h) = harness(2, &[]) else { return };
    let id = AgentId::from("a1");
    h.storage.agent_dir(&id).unwrap();
    h.runner
        .set_checkout_removal_wait(Duration::from_millis(200));
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_sweep.lock().unwrap() = Some((entered_tx, release_rx));
    let sweeping = {
        let runner = h.runner.clone();
        tokio::spawn(async move { runner.sweep(&[]).await })
    };
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();

    tokio::time::timeout(wait(), h.runner.launch(launch("a1")))
        .await
        .expect("the launch gave up waiting for the removal");
    let all = wait_for(&h.runner, "a1 exited", exited("a1")).await;
    let error = exit_error(find(&all, exited("a1"))).expect("an exit error");
    assert!(
        error.starts_with(codes::CHECKOUT) && error.contains("still being removed"),
        "{error}"
    );
    assert!(!all.iter().any(started("a1")), "a1 never started");

    release.send(()).unwrap();
    tokio::time::timeout(wait(), sweeping)
        .await
        .unwrap()
        .unwrap();
}

fn home_stop_frame(workspace: &str, home: &str) -> intent_core::node_link::HomeStop {
    intent_core::node_link::HomeStop {
        stop_id: format!("stop-{home}"),
        workspace_id: WorkspaceId::from(workspace),
        home_id: intent_core::HomeId::from(home),
        reason: intent_core::node_link::HomeStopReason::Retired,
        orphaned_at: None,
    }
}

/// An open home of ws-1 whose setup is done.
async fn open_home(h: &Harness, home: &str) -> intent_core::HomeId {
    let reply = h.runner.home_open(home_open_frame("ws-1", home)).await;
    assert_eq!(
        reply.outcome,
        intent_core::node_link::HomeOpenOutcome::Ready,
        "{reply:?}"
    );
    let home_id = intent_core::HomeId::from(home);
    wait_for_home_setup_done(&h.runner, &WorkspaceId::from("ws-1"), &home_id).await;
    home_id
}

/// A fresh open of ws-2's `home-b` paused in its checkout, and a stop of
/// that home waiting for it.
struct StalledHomeStop {
    pause: Arc<intentd_test_support::PausePoint>,
    open: tokio::task::JoinHandle<intent_core::node_link::HomeOpenReply>,
    stop: tokio::task::JoinHandle<Option<intent_core::node_link::HomeStopAck>>,
}

/// A fresh open of ws-2's `home-b` paused in its checkout.
async fn stalled_home_open(
    h: &Harness,
) -> (
    Arc<intentd_test_support::PausePoint>,
    tokio::task::JoinHandle<intent_core::node_link::HomeOpenReply>,
) {
    let pause = intentd_test_support::PausePoint::new("home-b checkout");
    *h.checkouts.hold_prepare_home.lock().unwrap() =
        Some((intent_core::HomeId::from("home-b"), pause.clone()));
    let runner = h.runner.clone();
    let mut open =
        tokio::spawn(async move { runner.home_open(home_open_frame("ws-2", "home-b")).await });
    pause.reached(&mut open).await;
    (pause, open)
}

async fn stalled_home_stop(h: &Harness) -> StalledHomeStop {
    let (pause, open) = stalled_home_open(h).await;
    let before = h.runner.work().homes;
    let runner = h.runner.clone();
    let stop =
        tokio::spawn(async move { runner.home_stop(home_stop_frame("ws-2", "home-b")).await });
    wait_for_work(&h.runner, "home-b's stop under way", |work| {
        work.homes > before
    })
    .await;
    StalledHomeStop { pause, open, stop }
}

impl StalledHomeStop {
    /// Release the open; the stop then removes the home.
    async fn finish(self) {
        self.pause.release();
        let reply = tokio::time::timeout(wait(), self.open)
            .await
            .expect("home-b's open ended once released")
            .unwrap();
        assert_eq!(
            reply.outcome,
            intent_core::node_link::HomeOpenOutcome::Ready,
            "{reply:?}"
        );
        let ack = tokio::time::timeout(wait(), self.stop)
            .await
            .expect("home-b's stop ended once its open did")
            .unwrap()
            .expect("home-b's stop is acknowledged");
        assert_eq!(
            ack.outcome,
            intent_core::node_link::HomeStopOutcome::Removed,
            "{ack:?}"
        );
    }
}

/// Regression (intent-hq/intent#11807): one runner-wide lock was held for
/// the whole of every home stop, so a stop waiting on a stalled open of its
/// home held up the stops of every other home.
#[tokio::test]
async fn node_runner_a_stalled_home_stop_holds_up_no_stop_of_another_home() {
    let Some(h) = harness(2, &[]) else { return };
    let home_a = open_home(&h, "home-a").await;
    let stalled = stalled_home_stop(&h).await;

    let ack = tokio::time::timeout(
        wait(),
        h.runner.home_stop(home_stop_frame("ws-1", "home-a")),
    )
    .await
    .expect("home-a's stop waited for home-b's")
    .expect("home-a's stop is acknowledged");
    assert_eq!(
        ack.outcome,
        intent_core::node_link::HomeStopOutcome::Removed,
        "{ack:?}"
    );
    assert!(h.checkouts.existing_home(&home_a).is_none());

    stalled.finish().await;
}

/// Regression (intent-hq/intent#11807): an idle purge waited for the same
/// runner-wide lock, and for each home's open lock, so a stalled open or
/// stop of one home held up the purge of every other home.
#[tokio::test]
async fn node_runner_a_stalled_home_stop_holds_up_no_idle_purge_of_another_home() {
    let Some(h) = harness(2, &[]) else { return };
    let home_a = open_home(&h, "home-a").await;
    let stalled = stalled_home_stop(&h).await;

    let old = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    h.checkouts.touch_home(&home_a, old);
    let report = tokio::time::timeout(
        wait(),
        h.runner
            .purge_idle_homes(old + Duration::from_secs(86_400), "2026-12-20T00:00:00Z"),
    )
    .await
    .expect("the idle purge waited for home-b's stop");
    assert_eq!(report.purged_homes, 1, "{report:?}");
    assert!(h.checkouts.existing_home(&home_a).is_none());

    stalled.finish().await;
}

/// A home stop whose sharing agent does not stop within the sharers' wait
/// answers no ack; the resend then removes the home.
#[tokio::test]
async fn node_runner_a_home_stop_whose_sharer_outlasts_the_wait_is_not_acknowledged() {
    use intent_core::node_link::{CheckoutOf, HomeRef, HomeStopOutcome};
    let Some(h) = harness(2, &[]) else { return };
    let home_id = open_home(&h, "home-a").await;
    let mut cmd = launch("a1");
    cmd.checkout_of = Some(CheckoutOf::Home(HomeRef {
        workspace_id: WorkspaceId::from("ws-1"),
        home_id: home_id.clone(),
    }));
    h.runner.launch(cmd).await;
    wait_for(&h.runner, "started", started("a1")).await;

    lock(&h.runner.inner.stop_bounds).home_sharers = Duration::ZERO;
    let ack = tokio::time::timeout(
        wait(),
        h.runner.home_stop(home_stop_frame("ws-1", "home-a")),
    )
    .await
    .expect("the home stop gave up waiting for its sharer");
    assert!(ack.is_none(), "{ack:?}");

    lock(&h.runner.inner.stop_bounds).home_sharers = wait();
    let ack = tokio::time::timeout(
        wait(),
        h.runner.home_stop(home_stop_frame("ws-1", "home-a")),
    )
    .await
    .expect("the resent home stop ended")
    .expect("the resent home stop is acknowledged");
    assert_eq!(ack.outcome, HomeStopOutcome::Removed, "{ack:?}");
    assert!(h.checkouts.existing_home(&home_id).is_none());
}

/// A home stop whose home stays busy past the home wait answers no ack, so
/// the backend resends it, instead of waiting without end.
#[tokio::test]
async fn node_runner_a_home_stop_held_past_the_home_wait_is_not_acknowledged() {
    let Some(h) = harness(2, &[]) else { return };
    h.runner.set_home_wait(Duration::from_millis(200));
    let (pause, open) = stalled_home_open(&h).await;
    let ack = tokio::time::timeout(
        wait(),
        h.runner.home_stop(home_stop_frame("ws-2", "home-b")),
    )
    .await
    .expect("home-b's stop gave up waiting for its open");
    assert!(ack.is_none(), "{ack:?}");

    pause.release();
    let reply = tokio::time::timeout(wait(), open)
        .await
        .expect("home-b's open ended once released")
        .unwrap();
    assert_eq!(
        reply.outcome,
        intent_core::node_link::HomeOpenOutcome::Ready,
        "{reply:?}"
    );
}

/// Regression: plain-stopping a home-sharing agent followed immediately by
/// daemon shutdown (before the home watcher's debounce tick fires) still
/// drains the scheduled home backup before `shutdown()` returns.
#[tokio::test]
async fn node_runner_shutdown_drains_a_scheduled_home_backup_after_plain_stop() {
    use intent_core::node_link::{
        CheckoutOf, HomeOpen, HomeOpenOutcome, HomeRef, LinkId, PreparedCheckout, StopOutcome,
    };
    let Some(h) = harness(1, &[]) else { return };
    let ws = WorkspaceId::from("ws-1");
    let home_id = intent_core::HomeId::from("home-shutdown-1");
    let home_ref = HomeRef {
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
    };
    let reply = h
        .runner
        .home_open(HomeOpen {
            request_id: LinkId::new_v4(),
            workspace_id: ws.clone(),
            home_id: home_id.clone(),
            base_commit: "base".into(),
            repo_key: "repo".into(),
            checkout: PreparedCheckout {
                submodules: Vec::new(),
                setup: None,
            },
            restore: None,
        })
        .await;
    assert_eq!(reply.outcome, HomeOpenOutcome::Ready, "{reply:?}");

    let opened = h
        .runner
        .leased_home(&home_ref.workspace_id, &home_ref.home_id)
        .expect("home opened");
    let mut setup_done = opened.setup_done.subscribe();
    let _ = setup_done.wait_for(|done| *done).await;

    let mut cmd = launch("a1");
    cmd.checkout_of = Some(CheckoutOf::Home(home_ref.clone()));
    h.runner.launch(cmd).await;
    wait_for(&h.runner, "started", started("a1")).await;

    *lock(&opened.wip_due) = None;
    let outcome = tokio::time::timeout(wait(), h.runner.stop(&AgentId::from("a1")).wait())
        .await
        .expect("home-sharing agent plain stop timed out");
    assert_eq!(outcome, Some(StopOutcome::Stopped));
    assert!(
        lock(&opened.wip_due).is_some(),
        "plain stop scheduled a home backup before shutdown"
    );

    // Shut down immediately before watch_home's 2s debounce fires.
    tokio::time::timeout(wait(), h.runner.shutdown())
        .await
        .expect("shutdown hung draining scheduled home backup");

    let all = records(&h.runner).await;
    assert!(
        all.iter()
            .any(|r| matches!(r.body, JournalBody::HomePushed { .. })),
        "shutdown did not drain the scheduled home backup: {all:#?}"
    );
}

/// A checkout head cannot serve ends the launch with `node-checkout-failed`
/// and no `Started`, and frees the slot.
#[tokio::test]
async fn node_runner_reports_a_failed_checkout_as_the_agents_exit() {
    let Some(h) = harness(1, &[]) else { return };
    h.checkouts
        .fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    h.runner.launch(launch("a1")).await;
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    let error = exit_error(find(&all, exited("a1"))).unwrap();
    assert!(error.starts_with(codes::CHECKOUT), "{error}");
    assert!(error.contains("head refused the fetch"), "{error}");
    assert!(!all.iter().any(started("a1")), "{all:#?}");
    assert!(h.runner.running().is_empty());
    assert!(h.checkouts.pushes.lock().unwrap().is_empty());
}

/// A saved wip head would not pin fails the launch with
/// `node-checkout-failed` before the agent can run and overwrite it.
#[tokio::test]
async fn node_runner_fails_the_launch_when_an_unapplied_wip_cannot_be_pinned() {
    let Some(h) = harness(1, &[]) else { return };
    h.checkouts
        .fail_pin
        .store(true, std::sync::atomic::Ordering::SeqCst);
    h.runner.launch(launch("a1")).await;
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    let error = exit_error(find(&all, exited("a1"))).unwrap();
    assert!(error.starts_with(codes::CHECKOUT), "{error}");
    assert!(error.contains("pin the unapplied wip"), "{error}");
    assert!(!all.iter().any(started("a1")), "{all:#?}");
    assert!(h.runner.running().is_empty());
    assert!(h.checkouts.pushes.lock().unwrap().is_empty());
}

/// The text of the turn's `wsapi` line (the fixture's `workspace_api` result).
fn wsapi_line(all: &[JournalRecord], turn: &str) -> String {
    all.iter()
        .filter(|r| r.turn_id.as_deref() == Some(turn))
        .find_map(|r| match &r.body {
            JournalBody::Notification { notification } => notification["update"]["content"]["text"]
                .as_str()
                .filter(|text| text.starts_with("wsapi"))
                .map(str::to_owned),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no wsapi output in turn {turn}: {all:#?}"))
}

/// A launched agent's provider gets the workspace MCP server in
/// `session/new`: its file calls land in its own working directory on the
/// node, and a namespace the node cannot serve fails by name.
#[tokio::test]
async fn node_runner_gives_each_agent_its_workspace_api_on_the_node() {
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("w1");
    h.runner.launch(launch("w1")).await;
    h.runner
        .prompt(
            &id,
            "t1".into(),
            text(r#"wsapi return JSON.stringify(await ws.file.write("made.txt", "on the node"));"#),
        )
        .await;
    let all = wait_for(&h.runner, "first turn end", turn_ended("w1", "t1")).await;
    let line = wsapi_line(&all, "t1");
    assert!(line.starts_with("wsapi: "), "{line}");
    let dir = h.storage.agent_dir(&id).unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.join("made.txt")).unwrap(),
        "on the node"
    );

    h.runner
        .prompt(
            &id,
            "t2".into(),
            text(r#"wsapi return await host({ method: "secret.provide", args: {} });"#),
        )
        .await;
    let all = wait_for(&h.runner, "second turn end", turn_ended("w1", "t2")).await;
    let line = wsapi_line(&all, "t2");
    assert!(line.starts_with("wsapi-error: "), "{line}");
    assert!(
        line.contains("is not supported on remote agents yet"),
        "{line}"
    );
    h.runner.stop(&id);
    wait_for(&h.runner, "exit", exited("w1")).await;
}

/// The provider session `_meta` head sends (nodeProtocol 21) reaches the
/// provider unchanged, as a local session's does: `new` on `session/new`,
/// `load` on `session/load` of the recorded session after a disk resume. A
/// launch without one opens the session with none.
#[tokio::test]
async fn node_runner_opens_the_provider_session_with_heads_session_meta() {
    let sessions = tempfile::tempdir().unwrap();
    let dir = sessions.path().to_str().unwrap().to_owned();
    let Some(h) = harness(2, &["--sessions", &dir]) else {
        return;
    };
    let object = |value: Value| match value {
        Value::Object(map) => map,
        _ => unreachable!(),
    };
    let new = json!({
        "systemPrompt": "INSTRUCTIONS",
        "claudeCode": { "options": { "disallowedTools": ["Task"] } },
    });
    let load = json!({ "systemPrompt": "INSTRUCTIONS", "loaded": true });
    let with_meta = |resumed_from_disk: bool| LaunchCommand {
        session_meta: Some(intent_core::node_link::LaunchSessionMeta {
            new: Some(object(new.clone())),
            load: Some(object(load.clone())),
        }),
        resumed_from_disk,
        ..launch("a1")
    };
    let opened = |id: &str| {
        let path = h
            .storage
            .agent_dir(&AgentId::from(id))
            .unwrap()
            .join("session-meta.json");
        serde_json::from_slice::<Value>(&std::fs::read(&path).unwrap()).unwrap()
    };
    h.runner.launch(with_meta(false)).await;
    h.runner.launch(launch("a2")).await;
    wait_for(&h.runner, "start", started("a1")).await;
    wait_for(&h.runner, "start", started("a2")).await;
    assert_eq!(opened("a1"), new);
    assert_eq!(opened("a2"), Value::Null);

    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
    let before = records(&h.runner)
        .await
        .into_iter()
        .filter(started("a1"))
        .count();
    h.runner.launch(with_meta(true)).await;
    let deadline = tokio::time::Instant::now() + wait();
    while records(&h.runner)
        .await
        .into_iter()
        .filter(started("a1"))
        .count()
        == before
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a1 never started again"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        opened("a1"),
        load,
        "the recorded session was loaded with its meta"
    );
}

/// The machine applies the requested model to the provider session before
/// the agent is ready, as a local spawn does: claude-code (and codex, cursor,
/// antigravity) take it as the `model` config option, grok by
/// `session/set_model`, since none has a CLI model flag
/// (intent-hq/intent#10197). No model or `default` sends nothing.
#[tokio::test]
async fn node_runner_applies_the_launch_model_to_the_provider_session() {
    let applied = |h: &Harness, id: &str| -> Vec<Value> {
        let path = h
            .storage
            .agent_dir(&AgentId::from(id))
            .unwrap()
            .join("session-model.jsonl");
        std::fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    let with_model = |id: &str, model: Option<&str>| LaunchCommand {
        model: model.map(str::to_owned),
        ..launch(id)
    };
    let Some(h) = tuned_harness(&[], |config| {
        config.supports_config_option_model = true;
    }) else {
        return;
    };
    h.runner.launch(with_model("a1", Some("opus"))).await;
    h.runner.launch(with_model("a2", Some("default"))).await;
    wait_for(&h.runner, "start", started("a1")).await;
    wait_for(&h.runner, "start", started("a2")).await;
    assert_eq!(
        applied(&h, "a1"),
        vec![json!({
            "method": "session/set_config_option",
            "sessionId": "node-test-session",
            "configId": "model",
            "value": "opus",
        })]
    );
    assert_eq!(applied(&h, "a2"), Vec::<Value>::new());

    let Some(h) = tuned_harness(&[], |config| config.supports_set_model = true) else {
        return;
    };
    h.runner.launch(with_model("g1", Some("grok-5"))).await;
    wait_for(&h.runner, "start", started("g1")).await;
    assert_eq!(
        applied(&h, "g1"),
        vec![
            json!({ "method": "session/set_model", "sessionId": "node-test-session", "modelId": "grok-5" })
        ]
    );
}

/// The launch's reasoning effort reaches the provider's `thought_level`
/// option after the model, as a local session's does; a level the provider
/// is already on, or does not offer, sends nothing.
#[tokio::test]
async fn node_runner_applies_the_launch_effort_to_the_provider_session() {
    let Some(h) = tuned_harness(&["--thought-level", "medium"], |config| {
        config.supports_config_option_model = true;
    }) else {
        return;
    };
    let applied = |id: &str| -> Vec<Value> {
        let path = h
            .storage
            .agent_dir(&AgentId::from(id))
            .unwrap()
            .join("session-model.jsonl");
        std::fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    let with_effort = |id: &str, effort: &str| LaunchCommand {
        model: Some("opus".into()),
        reasoning_effort: Some(effort.into()),
        ..launch(id)
    };
    let option = |config: &str, value: &str| {
        json!({
            "method": "session/set_config_option",
            "sessionId": "node-test-session",
            "configId": config,
            "value": value,
        })
    };
    for (id, effort) in [("e1", "HIGH"), ("e2", "medium"), ("e3", "ultra")] {
        h.runner.launch(with_effort(id, effort)).await;
        wait_for(&h.runner, "start", started(id)).await;
    }
    assert_eq!(
        applied("e1"),
        vec![option("model", "opus"), option("effort", "high")]
    );
    assert_eq!(applied("e2"), vec![option("model", "opus")]);
    assert_eq!(applied("e3"), vec![option("model", "opus")]);

    // An adapter that acks the model with `{}` keeps the opening options:
    // the effort still goes out.
    let Some(h) = tuned_harness(
        &["--thought-level", "medium", "--bare-model-ack"],
        |config| {
            config.supports_config_option_model = true;
        },
    ) else {
        return;
    };
    h.runner.launch(with_effort("b1", "high")).await;
    wait_for(&h.runner, "start", started("b1")).await;
    let path = h
        .storage
        .agent_dir(&AgentId::from("b1"))
        .unwrap()
        .join("session-model.jsonl");
    let sent: Vec<Value> = std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        sent,
        vec![option("model", "opus"), option("effort", "high")]
    );
}

/// A cleared effort restores the provider's default on a loaded session,
/// not the level the session last ran: run at high, clear, resume from disk.
#[tokio::test]
async fn node_runner_restores_the_default_effort_when_a_cleared_session_loads() {
    let sessions = tempfile::tempdir().unwrap();
    let dir = sessions.path().to_str().unwrap().to_owned();
    let Some(h) = tuned_harness(&["--sessions", &dir, "--thought-level", "medium"], |_| {}) else {
        return;
    };
    let efforts = || -> Vec<String> {
        let path = h
            .storage
            .agent_dir(&AgentId::from("r1"))
            .unwrap()
            .join("session-model.jsonl");
        std::fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|sent| sent["configId"] == "effort")
            .map(|sent| sent["value"].as_str().unwrap().to_owned())
            .collect()
    };
    h.runner
        .launch(LaunchCommand {
            reasoning_effort: Some("high".into()),
            ..launch("r1")
        })
        .await;
    wait_for(&h.runner, "start", started("r1")).await;
    assert_eq!(efforts(), ["high"]);

    h.runner.stop(&AgentId::from("r1"));
    wait_for(&h.runner, "exit", exited("r1")).await;
    let before = records(&h.runner)
        .await
        .into_iter()
        .filter(started("r1"))
        .count();
    h.runner
        .launch(LaunchCommand {
            resumed_from_disk: true,
            ..launch("r1")
        })
        .await;
    let deadline = tokio::time::Instant::now() + wait();
    while records(&h.runner)
        .await
        .into_iter()
        .filter(started("r1"))
        .count()
        == before
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "r1 never started again"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(efforts(), ["high", "medium"]);
}

/// A provider whose model selection must succeed (codex, cursor,
/// antigravity) fails the start when it rejects the model, instead of
/// running on its default; others keep their default and start.
#[tokio::test]
async fn node_runner_fails_the_start_when_a_required_model_is_rejected() {
    let with_model = |id: &str| LaunchCommand {
        model: Some("gpt-unknown".into()),
        ..launch(id)
    };
    let Some(h) = tuned_harness(&["--reject-model"], |config| {
        config.supports_config_option_model = true;
        config.config_option_model_required = true;
    }) else {
        return;
    };
    h.runner.launch(with_model("c1")).await;
    let all = wait_for(&h.runner, "exit", exited("c1")).await;
    assert!(!all.iter().any(started("c1")), "{all:#?}");
    let error = exit_error(find(&all, exited("c1"))).unwrap_or_default();
    assert!(error.contains("gpt-unknown"), "{error}");

    let Some(h) = tuned_harness(&["--reject-model"], |config| {
        config.supports_config_option_model = true;
    }) else {
        return;
    };
    h.runner.launch(with_model("k1")).await;
    wait_for(&h.runner, "start", started("k1")).await;
}

const CANARY: &str = "canary-profile-secret-5b1e";
/// A seven-byte credential: masked because of its variable's name.
const SHORT_SECRET: &str = "s3cr3t!";

/// A launch with the selected profile's overlay, as head sends it.
fn launch_with_profile(id: &str, env: &Value) -> LaunchCommand {
    LaunchCommand {
        profile_env: Some(intent_core::node_link::LaunchProfileEnv(json!({
            "providerRef": "codex@work",
            "fingerprint": "f1",
            "env": env,
        }))),
        ..launch(id)
    }
}

/// The fixture's environment, once it has started with `--dump-env`.
async fn agent_env(storage: &Storage, id: &str) -> serde_json::Map<String, Value> {
    let path = storage
        .agent_dir(&AgentId::from(id))
        .unwrap()
        .join("agent.env.json");
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        if let Ok(bytes) = std::fs::read(&path) {
            if let Ok(Value::Object(env)) = serde_json::from_slice::<Value>(&bytes) {
                return env;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "agent never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Every log line written while the returned guard is held (this thread's
/// runtime only: run the test on a current-thread runtime).
fn capture_logs() -> (Arc<Mutex<Vec<u8>>>, tracing::subscriber::DefaultGuard) {
    #[derive(Clone)]
    struct Sink(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Sink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            lock(&self.0).extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let logs = Arc::new(Mutex::new(Vec::new()));
    let sink = Sink(logs.clone());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    (logs, tracing::subscriber::set_default(subscriber))
}

#[tokio::test]
async fn node_runner_applies_the_profile_with_local_launch_precedence_and_node_home() {
    let Some(h) = harness(1, &["--dump-env"]) else {
        return;
    };
    let home = &h.home;
    std::fs::create_dir_all(home.join(".codex-work")).unwrap();
    let inherited = std::env::vars()
        .map(|(key, _)| key)
        .find(|key| key != "PATH" && key != "HOME")
        .expect("an inherited variable");
    h.runner
        .launch(launch_with_profile(
            "a1",
            &json!([
                { "key": "CODEX_HOME", "value": "~/.codex-work" },
                { "key": "CODEX_ACCESS_TOKEN", "value": CANARY },
                { "key": "EMPTY_VALUE", "value": "" },
                { "key": inherited, "value": null },
                { "key": RUN_MARKER_ENV, "value": "profile-cannot-override-wiring" },
                { "key": "PATH", "value": "/profile/bin" },
            ]),
        ))
        .await;
    let env = agent_env(&h.storage, "a1").await;
    // `~` is the node's home, never head's.
    assert_eq!(
        env["CODEX_HOME"],
        home.join(".codex-work").to_string_lossy().as_ref()
    );
    // The profile's values replace inherited ones, empty values are real
    // values, and `unset` removes an inherited variable.
    assert_eq!(env["CODEX_ACCESS_TOKEN"], CANARY);
    assert_eq!(env["EMPTY_VALUE"], "");
    assert!(!env.contains_key(&inherited), "{inherited} kept");
    // Intent's own wiring wins over the profile, as in a local launch.
    assert_ne!(env[RUN_MARKER_ENV], "profile-cannot-override-wiring");
    assert_ne!(env["PATH"], "/profile/bin");
    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
}

#[tokio::test]
async fn node_runner_signs_a_codex_api_key_profile_in_its_own_home() {
    let Some(h) = harness(1, &["--dump-env"]) else {
        return;
    };
    h.runner
        .launch(launch_with_profile(
            "a1",
            &json!([
                { "key": "CODEX_API_KEY", "value": CANARY },
                { "key": "CODEX_ACCESS_TOKEN", "value": null },
                { "key": "OPENAI_API_KEY", "value": null },
            ]),
        ))
        .await;
    let env = agent_env(&h.storage, "a1").await;
    let codex_home = std::path::PathBuf::from(env["CODEX_HOME"].as_str().unwrap());
    // The node's own home, never the user's ~/.codex.
    assert!(
        codex_home.starts_with(h.home.join(".intent/codex-api-key")),
        "{}",
        codex_home.display()
    );
    assert!(codex_home.is_dir());
    assert_eq!(env["DEFAULT_AUTH_REQUEST"], r#"{"methodId":"api-key"}"#);
    assert_eq!(env["CODEX_API_KEY"], CANARY);
    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
}

#[tokio::test]
async fn node_runner_without_a_profile_keeps_the_node_login_environment() {
    let Some(h) = harness(1, &["--dump-env"]) else {
        return;
    };
    h.runner.launch(launch("a1")).await;
    let env = agent_env(&h.storage, "a1").await;
    // TMPDIR / TMP / TEMP are the agent's own temp folder (set on every Mac).
    // Every agent spawn strips launchd's XPC_FLAGS (set on every Mac).
    for (key, value) in std::env::vars() {
        if key != "PATH"
            && !key.starts_with("NODE_")
            && key != RUN_MARKER_ENV
            && key != intent_acp::spawn::LAUNCHD_XPC_FLAGS_ENV
            && !["TMPDIR", "TMP", "TEMP"].contains(&key.as_str())
        {
            assert_eq!(
                env.get(&key).and_then(Value::as_str),
                Some(value.as_str()),
                "{key}"
            );
        }
    }
    assert!(env.get(intent_acp::spawn::LAUNCHD_XPC_FLAGS_ENV).is_none());
    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
}

#[tokio::test]
async fn node_runner_fails_a_launch_whose_profile_folder_is_missing_without_leaking_it() {
    let Some(h) = harness(1, &["--dump-env"]) else {
        return;
    };
    let (logs, _guard) = capture_logs();
    for (id, key) in [("a1", "CODEX_HOME"), ("a2", "CLAUDE_CONFIG_DIR")] {
        h.runner
            .launch(launch_with_profile(
                id,
                &json!([
                    { "key": key, "value": "~/.missing-account" },
                    { "key": "CODEX_ACCESS_TOKEN", "value": CANARY },
                ]),
            ))
            .await;
        let all = wait_for(&h.runner, "profile refusal", exited(id)).await;
        let error = exit_error(find(&all, exited(id))).unwrap();
        assert!(error.starts_with(codes::PROFILE), "{error}");
        assert!(error.contains(key), "{error}");
        assert!(error.contains("this node"), "{error}");
        assert!(error.contains("no other account was used"), "{error}");
        assert!(!error.contains(".missing-account"), "{error}");
    }
    // Never started: no provider ran on the node's own login instead.
    assert!(h.runner.running().is_empty());
    for id in ["a1", "a2"] {
        let dir = h.storage.agent_dir(&AgentId::from(id)).unwrap();
        assert!(!dir.join("agent.env.json").exists(), "{id} started");
    }
    let journal = serde_json::to_string(&records(&h.runner).await).unwrap();
    assert!(!journal.contains(CANARY), "{journal}");
    let logs = String::from_utf8(lock(&logs).clone()).unwrap();
    assert!(!logs.contains(CANARY), "{logs}");
}

#[tokio::test]
async fn node_runner_refuses_a_malformed_profile_overlay() {
    let Some(h) = harness(1, &["--dump-env"]) else {
        return;
    };
    let mut command = launch_with_profile("a1", &json!([]));
    command.profile_env = Some(intent_core::node_link::LaunchProfileEnv(json!({
        "providerRef": "codex@work",
        "env": [{ "key": "CODEX_ACCESS_TOKEN", "value": CANARY }],
    })));
    h.runner.launch(command).await;
    let all = wait_for(&h.runner, "profile refusal", exited("a1")).await;
    let error = exit_error(find(&all, exited("a1"))).unwrap();
    assert!(error.starts_with(codes::PROFILE), "{error}");
    assert!(!error.contains(CANARY), "{error}");
    assert!(h.runner.running().is_empty());
}

#[tokio::test]
async fn node_runner_keeps_profile_secrets_out_of_logs_and_the_journal() {
    let Some(h) = harness(1, &["--dump-env"]) else {
        return;
    };
    let (logs, _guard) = capture_logs();
    h.runner
        .launch(launch_with_profile(
            "a1",
            &json!([{ "key": "CODEX_ACCESS_TOKEN", "value": CANARY }]),
        ))
        .await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
    assert_eq!(
        agent_env(&h.storage, "a1").await["CODEX_ACCESS_TOKEN"],
        CANARY
    );
    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
    let journal = serde_json::to_string(&records(&h.runner).await).unwrap();
    assert!(!journal.contains(CANARY), "{journal}");
    let logs = String::from_utf8(lock(&logs).clone()).unwrap();
    assert!(!logs.contains(CANARY), "{logs}");
}

/// A provider that echoes a profile credential in its setup error, its
/// streamed output and its turn error: the journal carries none of it, and
/// short values and account folders are left alone.
#[tokio::test]
async fn node_runner_redacts_profile_secrets_a_provider_echoes() {
    for secret in [CANARY, SHORT_SECRET] {
        for (args, prompt) in [
            (&["--fail-setup-echo", "CODEX_ACCESS_TOKEN"][..], None),
            (&[][..], Some("echo-env CODEX_ACCESS_TOKEN")),
        ] {
            let Some(h) = harness(1, args) else {
                return;
            };
            let (logs, _guard) = capture_logs();
            h.runner
                .launch(launch_with_profile(
                    "a1",
                    &json!([
                        { "key": "CODEX_ACCESS_TOKEN", "value": secret },
                        { "key": "SHORT_FLAG", "value": "1" },
                    ]),
                ))
                .await;
            if let Some(prompt) = prompt {
                h.runner
                    .prompt(&AgentId::from("a1"), "t1".into(), text(prompt))
                    .await;
                let all = wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
                let (_, error) = turn_end(find(&all, turn_ended("a1", "t1")));
                let error = error.expect("the turn failed");
                assert!(error.contains("rejected credential [redacted]"), "{error}");
                h.runner.stop(&AgentId::from("a1"));
            }
            let all = wait_for(&h.runner, "exit", exited("a1")).await;
            let journal = serde_json::to_string(&all).unwrap();
            if prompt.is_none() {
                let error = exit_error(find(&all, exited("a1"))).expect("setup failed");
                assert!(error.contains("[redacted]"), "{error}");
            } else {
                assert!(journal.contains("token [redacted]"), "{journal}");
            }
            assert!(!journal.contains(secret), "{secret}: {journal}");
            let logs = String::from_utf8(lock(&logs).clone()).unwrap();
            assert!(!logs.contains(secret), "{secret}: {logs}");
        }
    }
}

#[test]
fn the_redactor_masks_credentials_and_long_values_but_not_short_settings_or_account_folders() {
    let profile = ProfileEnv::new(
        "codex@work",
        "f1",
        vec![
            (
                "CODEX_ACCESS_TOKEN".into(),
                Some("abcdef-secret-long".into()),
            ),
            ("INNER".into(), Some("secret-long".into())),
            ("SHORT_FLAG".into(), Some("1".into())),
            ("SERVICE_PASSWORD".into(), Some("pw1".into())),
            ("CODEX_HOME".into(), Some("/home/node/.codex-work".into())),
            ("REMOVED".into(), None),
        ],
    );
    let redactor = Redactor::new(Some(&profile));
    assert_eq!(
        redactor.text("a abcdef-secret-long b secret-long 1 pw1 /home/node/.codex-work".into()),
        "a [redacted] b [redacted] 1 [redacted] /home/node/.codex-work"
    );
    let mut value = json!({
        "k": ["x secret-long"],
        "secret-long": 1,
        "rawOutput": { "secret-long": "secret-long" },
    });
    redactor.value(&mut value);
    assert_eq!(
        value,
        json!({
            "k": ["x [redacted]"],
            "secret-long": 1,
            "rawOutput": { "[redacted]": "[redacted]" },
        })
    );
    let none = Redactor::new(None);
    assert_eq!(none.text("secret-long".into()), "secret-long");
}

/// A short credential that collides with ACP vocabulary (`text`) masks the
/// provider's prose but never its field names or variant tags, so head can
/// still parse every update.
#[tokio::test]
async fn node_runner_masking_a_schema_word_keeps_updates_parseable() {
    let Some(h) = harness(1, &[]) else {
        return;
    };
    h.runner
        .launch(launch_with_profile(
            "a1",
            &json!([{ "key": "CODEX_ACCESS_TOKEN", "value": "text" }]),
        ))
        .await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello text"))
        .await;
    let all = wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
    let notifications: Vec<&Value> = all
        .iter()
        .filter_map(|r| match &r.body {
            JournalBody::Notification { notification } => Some(notification),
            _ => None,
        })
        .collect();
    assert!(!notifications.is_empty(), "{all:#?}");
    for notification in notifications {
        let mapped = intent_acp::session::map_notification(&intent_acp::IncomingNotification {
            method: "session/update".into(),
            params: notification.clone(),
        });
        assert!(mapped.is_some(), "unparseable update: {notification}");
        assert_eq!(
            notification["update"]["content"],
            json!({ "type": "text", "text": "echo: hello [redacted]" })
        );
    }
    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
}

/// Identifiers stay only at their ACP schema positions: a `status` or `type`
/// inside a tool's raw input or output is data and is masked, while the
/// update itself still parses on head.
#[test]
fn the_redactor_masks_tool_payloads_but_keeps_schema_identifiers() {
    for secret in ["s3cr3t!", "completed", "text"] {
        let profile = ProfileEnv::new(
            "codex@work",
            "f1",
            vec![("CODEX_ACCESS_TOKEN".into(), Some(secret.into()))],
        );
        let redactor = Redactor::new(Some(&profile));
        let mut params = json!({
            "sessionId": "s1",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "call-1",
                "status": "completed",
                "kind": "execute",
                "title": format!("login {secret}"),
                "content": [{
                    "type": "content",
                    "content": { "type": "text", "text": format!("rejected credential {secret}") },
                }],
                "rawInput": { "status": format!("token {secret}"), "type": secret },
                "rawOutput": {
                    "status": format!("rejected credential {secret}"),
                    "nested": [{ "type": secret, secret: 1 }],
                },
            },
        });
        redactor.notification(&mut params);
        let update = &params["update"];
        assert_eq!(update["sessionUpdate"], "tool_call_update", "{secret}");
        assert_eq!(update["status"], "completed", "{secret}");
        assert_eq!(update["content"][0]["type"], "content", "{secret}");
        assert_eq!(update["content"][0]["content"]["type"], "text", "{secret}");
        assert_eq!(
            update["content"][0]["content"]["text"],
            "rejected credential [redacted]"
        );
        assert_eq!(update["title"], "login [redacted]");
        assert_eq!(
            update["rawInput"],
            json!({ "status": "token [redacted]", "type": "[redacted]" })
        );
        assert_eq!(
            update["rawOutput"],
            json!({
                "status": "rejected credential [redacted]",
                "nested": [{ "type": "[redacted]", "[redacted]": 1 }],
            })
        );
        let mapped = intent_acp::session::map_notification(&intent_acp::IncomingNotification {
            method: "session/update".into(),
            params: params.clone(),
        });
        assert!(mapped.is_some(), "{secret}: unparseable update {params}");
    }
}

/// Outside a tool's free-form `rawInput` / `rawOutput` / `_meta`, field names
/// are never rewritten: an embedded resource and a tool call's locations
/// keep their required keys, and the update still parses, even when the
/// credential is the field name itself.
#[test]
fn the_redactor_keeps_resource_and_location_keys() {
    for secret in ["text", "path", "uri"] {
        let profile = ProfileEnv::new(
            "codex@work",
            "f1",
            vec![("CODEX_ACCESS_TOKEN".into(), Some(secret.into()))],
        );
        let redactor = Redactor::new(Some(&profile));
        let mut resource = json!({
            "sessionId": "s1",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {
                    "type": "resource",
                    "resource": {
                        "uri": "file:///notes.md",
                        "mimeType": "text/markdown",
                        "text": format!("leaked {secret}"),
                    },
                },
            },
        });
        redactor.notification(&mut resource);
        let embedded = &resource["update"]["content"]["resource"];
        assert_eq!(
            embedded["text"], "leaked [redacted]",
            "{secret}: {resource}"
        );
        assert!(embedded.get("uri").is_some(), "{secret}: {resource}");
        let mut tool = json!({
            "sessionId": "s1",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "call-1",
                "title": "edit",
                "kind": "edit",
                "status": "pending",
                "locations": [{ "path": format!("/work/{secret}.md"), "line": 3 }],
                "rawInput": { secret: format!("value {secret}") },
                "_meta": { secret: 1 },
            },
        });
        redactor.notification(&mut tool);
        let update = &tool["update"];
        assert_eq!(update["locations"][0]["path"], "/work/[redacted].md");
        assert_eq!(
            update["rawInput"],
            json!({ "[redacted]": "value [redacted]" })
        );
        assert_eq!(update["_meta"], json!({ "[redacted]": 1 }));
        for (what, params) in [("resource", &resource), ("tool", &tool)] {
            let mapped = intent_acp::session::map_notification(&intent_acp::IncomingNotification {
                method: "session/update".into(),
                params: params.clone(),
            });
            assert!(mapped.is_some(), "{secret}: unparseable {what} {params}");
        }
        assert_eq!(
            tool["update"]["locations"].as_array().map(Vec::len),
            Some(1),
            "{secret}"
        );
    }
}

/// A launch without a profile whose provider refuses `session/new` as not
/// signed in reports the provider's default account as failed; a profile
/// launch's failure says nothing about the default account, and neither
/// does a setup failure that is not about authentication.
#[tokio::test]
async fn node_runner_reports_default_account_auth_failures_at_setup() {
    for (args, profile, reported) in [
        (&["--auth-required-setup"][..], false, true),
        (&["--auth-required-setup"][..], true, false),
        (&["--fail-setup-echo", "HOME"][..], false, false),
    ] {
        let Some(h) = harness(1, args) else {
            return;
        };
        let command = if profile {
            launch_with_profile("a1", &json!([{ "key": "SHORT_FLAG", "value": "1" }]))
        } else {
            launch("a1")
        };
        h.runner.launch(command).await;
        let all = wait_for(&h.runner, "exit", exited("a1")).await;
        let exit = exit_error(find(&all, exited("a1"))).expect("exit error");
        assert!(
            !exit.starts_with(codes::SIGNED_OUT),
            "{args:?}: only a Default launch of codex or claude-code is signed out: {exit}"
        );
        let expected: Vec<String> = if reported {
            vec![PROVIDER.to_owned()]
        } else {
            Vec::new()
        };
        assert_eq!(
            *lock(&h.auth_failures),
            expected,
            "{args:?} profile={profile}"
        );
    }
}

/// A turn the provider refuses as not signed in reports the default
/// account as failed, unless the agent runs under a profile.
#[tokio::test]
async fn node_runner_reports_default_account_auth_failures_on_a_turn() {
    for (profile, prompt, reported) in [
        (false, "auth-required", true),
        (true, "auth-required", false),
        (false, "echo-env HOME", false),
    ] {
        let Some(h) = harness(1, &[]) else { return };
        let command = if profile {
            launch_with_profile("a1", &json!([{ "key": "SHORT_FLAG", "value": "1" }]))
        } else {
            launch("a1")
        };
        h.runner.launch(command).await;
        h.runner
            .prompt(&AgentId::from("a1"), "t1".into(), text(prompt))
            .await;
        let all = wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
        let (_, error) = turn_end(find(&all, turn_ended("a1", "t1")));
        assert!(error.is_some(), "{prompt}: the turn failed");
        let expected: Vec<String> = if reported {
            vec![PROVIDER.to_owned()]
        } else {
            Vec::new()
        };
        assert_eq!(
            *lock(&h.auth_failures),
            expected,
            "{prompt} profile={profile}"
        );
        h.runner.stop(&AgentId::from("a1"));
        wait_for(&h.runner, "exit", exited("a1")).await;
    }
}

/// Review of intentd#2910: the periodic tracker and the setup snapshot run
/// concurrently. A snapshot that started earlier must never replace one that
/// started later, so an older periodic scan finishing after the setup scan
/// cannot erase a detached helper the setup scan captured.
#[test]
fn an_older_descendant_snapshot_never_replaces_a_newer_one() {
    let descendants = Descendants::default();
    let periodic = descendants.begin();
    let setup = descendants.begin();
    descendants.publish(setup, vec![10, 11]);
    descendants.publish(periodic, vec![10]);
    assert_eq!(
        descendants.pids(),
        vec![10, 11],
        "the setup snapshot's helper is kept"
    );

    // A later snapshot still replaces it: nothing accumulates.
    let next = descendants.begin();
    descendants.publish(next, vec![12]);
    assert_eq!(descendants.pids(), vec![12]);
}

/// Review of intentd#2910: a credential equal to an ACP enum word must not
/// break the typed parse on head. Enum values at their schema positions (an
/// annotation's `audience` roles, a config option's `type`) are kept as sent;
/// every free-form string around them is still masked.
#[test]
fn the_redactor_keeps_enum_schema_positions_so_the_update_still_parses() {
    let parses = |params: &serde_json::Value| {
        serde_json::from_value::<intent_acp::session::SessionUpdate>(params["update"].clone())
            .is_ok()
    };
    for secret in ["user", "assistant", "select"] {
        let profile = ProfileEnv::new(
            "codex@work",
            "f1",
            vec![("CODEX_ACCESS_TOKEN".into(), Some(secret.into()))],
        );
        let redactor = Redactor::new(Some(&profile));
        let annotations = json!({
            "audience": ["user", "assistant"],
            "priority": 0.5,
            "lastModified": format!("by {secret}"),
        });

        let mut chunk = json!({
            "sessionId": "s1",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {
                    "type": "text",
                    "text": format!("the token is {secret}"),
                    "annotations": annotations.clone(),
                },
            },
        });
        redactor.notification(&mut chunk);
        let content = &chunk["update"]["content"];
        assert_eq!(
            content["annotations"]["audience"],
            json!(["user", "assistant"]),
            "{secret}"
        );
        assert_eq!(
            content["annotations"]["lastModified"], "by [redacted]",
            "{secret}"
        );
        assert_eq!(
            content["text"], "the token is [redacted]",
            "{secret}: a secret in free text is masked"
        );
        assert!(parses(&chunk), "{secret}: unparseable {chunk}");

        let mut tool = json!({
            "sessionId": "s1",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "call-1",
                "title": format!("read {secret}"),
                "kind": "read",
                "status": "completed",
                "content": [{
                    "type": "content",
                    "content": {
                        "type": "resource_link",
                        "uri": format!("file:///{secret}.md"),
                        "name": format!("{secret}.md"),
                        "annotations": annotations.clone(),
                    },
                }],
            },
        });
        redactor.notification(&mut tool);
        let link = &tool["update"]["content"][0]["content"];
        assert_eq!(
            link["annotations"]["audience"],
            json!(["user", "assistant"]),
            "{secret}"
        );
        assert_eq!(link["name"], "[redacted].md", "{secret}");
        assert_eq!(tool["update"]["title"], "read [redacted]", "{secret}");
        assert!(parses(&tool), "{secret}: unparseable {tool}");

        let mut config = json!({
            "sessionId": "s1",
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": [{
                    "id": "model",
                    "name": format!("Model for {secret}"),
                    "type": "select",
                    "currentValue": "fast",
                    "options": [{ "value": "fast", "name": format!("Fast {secret}") }],
                }],
            },
        });
        redactor.notification(&mut config);
        let option = &config["update"]["configOptions"][0];
        assert_eq!(option["type"], "select", "{secret}");
        assert_eq!(option["name"], "Model for [redacted]", "{secret}");
        assert_eq!(option["options"][0]["name"], "Fast [redacted]", "{secret}");
        assert!(parses(&config), "{secret}: unparseable {config}");
    }
}

/// Only an enum's own words pass unmasked at those positions: a secret a
/// provider places there is masked like any other string.
#[test]
fn the_redactor_masks_a_secret_placed_in_an_enum_position() {
    let secret = "zq7w-not-a-role";
    let profile = ProfileEnv::new(
        "codex@work",
        "f1",
        vec![("CODEX_ACCESS_TOKEN".into(), Some(secret.into()))],
    );
    let redactor = Redactor::new(Some(&profile));
    let mut chunk = json!({
        "sessionId": "s1",
        "update": {
            "sessionUpdate": "agent_message_chunk",
            "content": {
                "type": "text",
                "text": "hi",
                "annotations": { "audience": ["user", secret] },
            },
        },
    });
    redactor.notification(&mut chunk);
    assert_eq!(
        chunk["update"]["content"]["annotations"]["audience"],
        json!(["user", "[redacted]"])
    );
    let mut config = json!({
        "sessionId": "s1",
        "update": {
            "sessionUpdate": "config_option_update",
            "configOptions": [{ "id": "model", "name": "Model", "type": secret, "currentValue": "x" }],
        },
    });
    redactor.notification(&mut config);
    assert_eq!(config["update"]["configOptions"][0]["type"], "[redacted]");
}

/// Remote parity S6: each remote agent gets a private, owner-only temp
/// folder beside its checkout as `TMPDIR` / `TMP` / `TEMP`, over the inherited
/// value, and the folder is removed with the checkout.
#[tokio::test]
async fn node_runner_gives_each_agent_a_private_tmpdir_removed_with_its_checkout() {
    use std::os::unix::fs::PermissionsExt as _;
    let Some(h) = harness(2, &["--dump-env"]) else {
        return;
    };
    h.runner.launch(launch("a1")).await;
    h.runner.launch(launch("a2")).await;
    let mut tmps = Vec::new();
    for id in ["a1", "a2"] {
        let env = agent_env(&h.storage, id).await;
        let checkout = h.storage.agent_dir(&AgentId::from(id)).unwrap();
        let expected = checkout.parent().unwrap().join("tmp");
        for key in ["TMPDIR", "TMP", "TEMP"] {
            assert_eq!(
                env.get(key).and_then(Value::as_str),
                Some(expected.to_string_lossy().as_ref()),
                "{id} {key}"
            );
        }
        let mode = std::fs::metadata(&expected).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700, "{id}: {mode:o}");
        tmps.push(expected);
    }
    assert_ne!(tmps[0], tmps[1]);
    std::fs::write(tmps[0].join("scratch.txt"), "x").unwrap();

    let id = AgentId::from("a1");
    wait_for(&h.runner, "started", started("a1")).await;
    tokio::time::timeout(wait(), h.runner.final_stop(&id))
        .await
        .unwrap();
    assert!(!tmps[0].exists(), "the temp folder goes with the checkout");
    assert!(tmps[1].is_dir(), "another agent's folder stays");
    h.runner.stop(&AgentId::from("a2"));
    wait_for(&h.runner, "exit", exited("a2")).await;
}

/// A final stop (nodeProtocol 9) stops the agent, makes its exit push the
/// final one (bounded by the final-push timeout) and only then removes its
/// checkout; its acknowledgement reports the push.
#[tokio::test]
async fn node_runner_final_stop_pushes_within_its_bound_then_removes_the_checkout() {
    use crate::executor::checkout::FINAL_PUSH_TIMEOUT;
    use intent_core::node_link::{FinalPush, StopOutcome};
    let Some(h) = harness(2, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    let checkout = h.storage.existing_agent_dir(&id).expect("a checkout");
    std::fs::write(checkout.join("work.txt"), "unsaved").unwrap();

    let acked = tokio::time::timeout(wait(), h.runner.final_stop(&id))
        .await
        .unwrap();
    assert_eq!(acked, Some((StopOutcome::Stopped, FinalPush::Pushed)));
    assert_eq!(
        h.checkouts.push_timeouts.lock().unwrap().last(),
        Some(&FINAL_PUSH_TIMEOUT)
    );
    assert!(records(&h.runner).await.iter().any(exited("a1")));
    assert!(!checkout.exists(), "the checkout is removed after the push");
    assert!(h.storage.agent_ids().is_empty());

    // A repeated final stop finds nothing to stop or push.
    assert_eq!(
        h.runner.final_stop(&id).await,
        Some((StopOutcome::NotRunning, FinalPush::Skipped))
    );
}

/// A final stop of an agent that already exited pushes its checkout once
/// more when the machine knows its workspace; a failed push is reported and
/// the checkout still goes.
#[tokio::test]
async fn node_runner_final_stop_of_an_exited_agent_pushes_and_reports_a_failed_push() {
    use intent_core::node_link::{FinalPush, StopOutcome};
    let Some(h) = harness(2, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    h.runner.stop(&id).wait().await.unwrap();
    assert!(h.storage.existing_agent_dir(&id).is_some());
    h.checkouts
        .fail_pushes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let pushes = h.checkouts.pushes.lock().unwrap().len();
    assert_eq!(
        h.runner.final_stop(&id).await,
        Some((StopOutcome::NotRunning, FinalPush::Failed))
    );
    assert_eq!(h.checkouts.pushes.lock().unwrap().len(), pushes + 1);
    assert!(h.storage.existing_agent_dir(&id).is_none());
}

/// A final stop delivered again while the first is still pushing joins it:
/// one push, one removal, the same answer for both, and a launch of the
/// agent in the meantime waits for the cleanup instead of losing its new
/// checkout to it.
#[tokio::test]
async fn node_runner_repeated_final_stops_share_one_cleanup_and_fence_launches() {
    use intent_core::node_link::{FinalPush, StopOutcome};
    let Some(h) = harness(2, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    h.runner.stop(&id).wait().await.unwrap();
    assert!(h.storage.existing_agent_dir(&id).is_some());
    let pushes = h.checkouts.pushes.lock().unwrap().len();

    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    let first = tokio::spawn(h.runner.final_stop(&id));
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();
    let second = tokio::spawn(h.runner.final_stop(&id));
    let runner = h.runner.clone();
    let relaunch = tokio::spawn(async move { runner.launch(launch("a1")).await });
    // timing-guard: a short window in which nothing may finish while the push is held
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !second.is_finished(),
        "the repeat finished before the cleanup"
    );
    assert_eq!(h.checkouts.pushes.lock().unwrap().len(), pushes + 1);
    assert!(h.storage.existing_agent_dir(&id).is_some());

    release.send(()).unwrap();
    let expected = Some((StopOutcome::NotRunning, FinalPush::Pushed));
    assert_eq!(
        tokio::time::timeout(wait(), first).await.unwrap().unwrap(),
        expected
    );
    assert_eq!(
        tokio::time::timeout(wait(), second).await.unwrap().unwrap(),
        expected
    );
    assert_eq!(
        h.checkouts.pushes.lock().unwrap().len(),
        pushes + 1,
        "the repeat pushed again"
    );
    // The relaunch ran after the cleanup: its checkout is there and stays.
    tokio::time::timeout(wait(), relaunch)
        .await
        .unwrap()
        .unwrap();
    let deadline = tokio::time::Instant::now() + wait();
    while records(&h.runner)
        .await
        .iter()
        .filter(|r| started("a1")(r))
        .count()
        < 2
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the relaunch never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        h.storage.existing_agent_dir(&id).is_some(),
        "the cleanup removed the relaunch's checkout"
    );
    h.runner.stop(&id).wait().await.unwrap();
}

/// A cleanup that panics leaves nothing behind: its stop and a repeat
/// waiting on it fail (so the backend resends rather than getting an ack),
/// a launch of the agent goes ahead instead of waiting forever, and the
/// next final stop runs the cleanup again.
#[tokio::test]
async fn node_runner_a_panicked_final_stop_cleanup_fails_cleanly() {
    use intent_core::node_link::{FinalPush, StopOutcome};
    let Some(h) = harness(2, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    h.runner.stop(&id).wait().await.unwrap();

    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    h.checkouts
        .panic_push
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let first = tokio::spawn(h.runner.final_stop(&id));
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();
    let repeat = tokio::spawn(h.runner.final_stop(&id));
    release.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(wait(), first).await.unwrap().unwrap(),
        None
    );
    assert_eq!(
        tokio::time::timeout(wait(), repeat).await.unwrap().unwrap(),
        None
    );
    assert!(
        h.storage.existing_agent_dir(&id).is_some(),
        "nothing was removed"
    );

    // A launch is not left waiting on the dead cleanup.
    tokio::time::timeout(wait(), h.runner.launch(launch("a1")))
        .await
        .expect("the launch waited on a panicked cleanup");
    let deadline = tokio::time::Instant::now() + wait();
    while records(&h.runner)
        .await
        .iter()
        .filter(|r| started("a1")(r))
        .count()
        < 2
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the relaunch never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // The next final stop runs the cleanup again, to the end.
    assert_eq!(
        tokio::time::timeout(wait(), h.runner.final_stop(&id))
            .await
            .unwrap(),
        Some((StopOutcome::Stopped, FinalPush::Pushed))
    );
    assert!(h.storage.existing_agent_dir(&id).is_none());
}

/// A final stop whose checkout cannot be removed is not acknowledged, so
/// the backend resends it.
#[tokio::test]
async fn node_runner_final_stop_is_not_acknowledged_while_the_checkout_stays() {
    let Some(h) = harness(2, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    h.checkouts
        .fail_removals
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(h.runner.final_stop(&id).await, None);
    assert!(h.storage.existing_agent_dir(&id).is_some());
    h.checkouts
        .fail_removals
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(h.runner.final_stop(&id).await.is_some());
    assert!(h.storage.existing_agent_dir(&id).is_none());
}

/// The bind sweep removes the checkouts of agents the backend no longer
/// records, and keeps those it lists and those still running.
#[tokio::test]
async fn node_runner_sweep_removes_only_orphaned_checkouts() {
    let Some(h) = harness(2, &[]) else { return };
    h.runner.launch(launch("running")).await;
    wait_for(&h.runner, "started", started("running")).await;
    for orphan in ["kept", "orphan"] {
        h.storage.agent_dir(&AgentId::from(orphan)).unwrap();
    }
    let swept = h.runner.sweep(&[AgentId::from("kept")]).await;
    assert_eq!(swept, vec![AgentId::from("orphan")]);
    assert_eq!(
        h.storage.agent_ids(),
        vec![AgentId::from("kept"), AgentId::from("running")]
    );
}

/// A launch that arrives while the bind sweep is removing its agent's
/// checkout waits for the removal, then starts on a fresh checkout.
#[tokio::test]
async fn node_runner_a_launch_during_the_sweep_waits_for_the_removal() {
    let Some(h) = harness(2, &[]) else { return };
    let id = AgentId::from("a1");
    h.storage.agent_dir(&id).unwrap();
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_sweep.lock().unwrap() = Some((entered_tx, release_rx));
    let sweeping = {
        let runner = h.runner.clone();
        tokio::spawn(async move { runner.sweep(&[]).await })
    };
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();

    let launching = {
        let runner = h.runner.clone();
        tokio::spawn(async move { runner.launch(launch("a1")).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !records(&h.runner).await.iter().any(started("a1")),
        "the launch waits for the removal"
    );
    release.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(wait(), sweeping)
            .await
            .unwrap()
            .unwrap(),
        vec![id.clone()]
    );
    tokio::time::timeout(wait(), launching)
        .await
        .unwrap()
        .unwrap();
    wait_for(&h.runner, "started", started("a1")).await;
    assert!(h.storage.existing_agent_dir(&id).is_some());
}

/// The sweep takes its list before the new link's frames are handled; an
/// agent launched after that keeps its checkout.
#[tokio::test]
async fn node_runner_the_sweep_leaves_an_agent_launched_after_its_list() {
    let Some(h) = harness(2, &[]) else { return };
    let id = AgentId::from("a1");
    h.storage.agent_dir(&id).unwrap();
    let candidates = h.runner.sweep_candidates(&[]);
    assert_eq!(candidates, vec![id.clone()]);
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    h.runner.stop(&id).wait().await;
    assert!(h.runner.sweep_checkouts(candidates).await.is_empty());
    assert!(h.storage.existing_agent_dir(&id).is_some());
}

/// A checkout whose saved wip work could not be restored tells the agent on
/// its first turn, and only then.
#[tokio::test]
async fn node_runner_prepends_the_checkout_notice_to_the_first_turn_only() {
    let Some(h) = harness(1, &[]) else { return };
    *h.checkouts.notice.lock().unwrap() = Some("wip-not-restored.".into());
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    let all = wait_for(&h.runner, "first turn end", turn_ended("a1", "t1")).await;
    let echoed = |all: &[JournalRecord], turn: &str, expected: &str| {
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some(turn)
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains(expected))
        })
    };
    assert!(
        echoed(&all, "t1", "echo: Note from Intent: wip-not-restored.hello"),
        "{all:#?}"
    );
    h.runner
        .prompt(&AgentId::from("a1"), "t2".into(), text("again"))
        .await;
    let all = wait_for(&h.runner, "second turn end", turn_ended("a1", "t2")).await;
    assert!(echoed(&all, "t2", "echo: again"), "{all:#?}");
    assert!(!echoed(&all, "t2", "wip-not-restored"), "{all:#?}");
    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
}

/// A launch after a disk-only resume (Northflank) tells the agent's first
/// turn, in the same notice as an unrestored wip, what the machine kept and
/// lost; later turns and plain launches say nothing about it.
#[tokio::test]
async fn node_runner_tells_the_first_turn_after_a_disk_resume() {
    let Some(h) = harness(2, &[]) else { return };
    *h.checkouts.notice.lock().unwrap() = Some("wip-not-restored.".into());
    let mut resumed = launch("a1");
    resumed.resumed_from_disk = true;
    h.runner.launch(resumed).await;
    h.runner.launch(launch("a2")).await;
    let echoed = |all: &[JournalRecord], turn: &str, expected: &str| {
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some(turn)
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains(expected))
        })
    };
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    let all = wait_for(&h.runner, "first turn end", turn_ended("a1", "t1")).await;
    assert!(
        echoed(&all, "t1", "stopped and started again from its disk"),
        "{all:#?}"
    );
    assert!(echoed(&all, "t1", "wip-not-restored."), "{all:#?}");
    h.runner
        .prompt(&AgentId::from("a1"), "t2".into(), text("again"))
        .await;
    let all = wait_for(&h.runner, "second turn end", turn_ended("a1", "t2")).await;
    assert!(!echoed(&all, "t2", "from its disk"), "{all:#?}");
    h.runner
        .prompt(&AgentId::from("a2"), "t3".into(), text("hello"))
        .await;
    let all = wait_for(&h.runner, "other agent's turn end", turn_ended("a2", "t3")).await;
    assert!(!echoed(&all, "t3", "from its disk"), "{all:#?}");
    for id in ["a1", "a2"] {
        h.runner.stop(&AgentId::from(id));
        wait_for(&h.runner, "exit", exited(id)).await;
    }
}

/// A launch after a disk-only resume (Northflank) loads the provider
/// session the agent last ran with, which its transcript on the disk still
/// holds, so the next turn sees the earlier ones (intent-hq/intent#9236).
/// The history the load replays is never journaled. A session the provider
/// cannot load, or one recorded with another model, starts a new session.
#[tokio::test]
async fn node_runner_loads_the_recorded_session_after_a_disk_resume() {
    let sessions = tempfile::tempdir().unwrap();
    let dir = sessions.path().to_string_lossy().into_owned();
    let Some(h) = harness(1, &["--sessions", &dir]) else {
        return;
    };
    let a1 = AgentId::from("a1");
    let said = |all: &[JournalRecord], turn: &str, expected: &str| {
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some(turn)
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains(expected))
        })
    };
    let stopped = || async {
        tokio::time::timeout(wait(), h.runner.stop(&a1).wait())
            .await
            .unwrap();
    };
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&a1, "t1".into(), text("remember apples"))
        .await;
    wait_for(&h.runner, "first turn end", turn_ended("a1", "t1")).await;
    stopped().await;

    let mut resumed = launch("a1");
    resumed.resumed_from_disk = true;
    h.runner.launch(resumed.clone()).await;
    h.runner
        .prompt(&a1, "t2".into(), text("recall apples"))
        .await;
    let all = wait_for(&h.runner, "resumed turn end", turn_ended("a1", "t2")).await;
    assert!(said(&all, "t2", "recall apples: yes"), "{all:#?}");
    // The replay's straggler lands after the load answered.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let all = records(&h.runner).await;
    assert!(
        !all.iter().any(
            |r| matches!(&r.body, JournalBody::Notification { notification }
            if notification.to_string().contains("replayed:"))
        ),
        "{all:#?}"
    );
    stopped().await;

    // The provider lost the transcript: the load is refused and a new
    // session starts.
    for entry in std::fs::read_dir(sessions.path()).unwrap() {
        std::fs::remove_file(entry.unwrap().path()).unwrap();
    }
    h.runner.launch(resumed.clone()).await;
    h.runner
        .prompt(&a1, "t3".into(), text("recall apples"))
        .await;
    let all = wait_for(&h.runner, "fresh turn end", turn_ended("a1", "t3")).await;
    assert!(said(&all, "t3", "recall apples: no"), "{all:#?}");
    assert_eq!(turn_end(find(&all, turn_ended("a1", "t3"))).1, None);
    stopped().await;

    // A launch with another model than the recorded session's starts a
    // new one.
    let mut other_model = resumed;
    other_model.model = Some("other-model".into());
    h.runner.launch(other_model).await;
    h.runner
        .prompt(&a1, "t4".into(), text("recall apples"))
        .await;
    let all = wait_for(&h.runner, "other model turn end", turn_ended("a1", "t4")).await;
    assert!(said(&all, "t4", "recall apples: no"), "{all:#?}");
    stopped().await;

    stopped().await;
}

/// A provider that dies loading the recorded session (a transcript the
/// pause cut short) is started once more with a new session: the launch
/// still starts instead of failing on the same load twice.
#[tokio::test]
async fn node_runner_starts_a_new_session_when_the_load_kills_the_provider() {
    let sessions = tempfile::tempdir().unwrap();
    let dir = sessions.path().to_string_lossy().into_owned();
    let Some(h) = harness(1, &["--sessions", &dir, "--crash-on-load"]) else {
        return;
    };
    let a1 = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&a1, "t1".into(), text("remember apples"))
        .await;
    wait_for(&h.runner, "first turn end", turn_ended("a1", "t1")).await;
    tokio::time::timeout(wait(), h.runner.stop(&a1).wait())
        .await
        .unwrap();
    let mut resumed = launch("a1");
    resumed.resumed_from_disk = true;
    h.runner.launch(resumed).await;
    h.runner
        .prompt(&a1, "t2".into(), text("recall apples"))
        .await;
    let all = wait_for(&h.runner, "fresh turn end", turn_ended("a1", "t2")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a1", "t2"))).1,
        None,
        "{all:#?}"
    );
    assert!(
        all.iter().any(|r| r.turn_id.as_deref() == Some("t2")
            && matches!(&r.body, JournalBody::Notification { notification }
                if notification.to_string().contains("recall apples: no"))),
        "{all:#?}"
    );
    tokio::time::timeout(wait(), h.runner.stop(&a1).wait())
        .await
        .unwrap();
}

/// Every remote agent's first turn on the machine opens with the
/// long-commands hint, before any checkout notice; later turns do not.
#[tokio::test]
async fn node_runner_opens_the_first_turn_with_the_long_commands_hint() {
    let Some(h) = harness(1, &[]) else { return };
    *h.checkouts.notice.lock().unwrap() = Some("wip-not-restored.".into());
    h.runner.launch(launch("a1")).await;
    let raw = |all: &[JournalRecord], turn: &str| -> String {
        all.iter()
            .filter(|r| r.turn_id.as_deref() == Some(turn))
            .filter_map(|r| match &r.body {
                JournalBody::Notification { notification } => notification["update"]["content"]
                    ["text"]
                    .as_str()
                    .map(str::to_owned),
                _ => None,
            })
            .collect()
    };
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("echo-raw"))
        .await;
    let all = wait_for(&h.runner, "first turn end", turn_ended("a1", "t1")).await;
    let first = raw(&all, "t1");
    let sent: Value = serde_json::from_str(first.strip_prefix("raw: ").unwrap()).unwrap();
    let first = sent["raw"].as_str().unwrap();
    let hint = format!(
        "<system>{}</system>\n\nNote from Intent: wip-not-restored.",
        intent_core::machine_selection::REMOTE_LONG_COMMANDS_HINT
    );
    assert!(first.starts_with(&hint), "{first}");
    h.runner
        .prompt(&AgentId::from("a1"), "t2".into(), text("echo-raw"))
        .await;
    let all = wait_for(&h.runner, "second turn end", turn_ended("a1", "t2")).await;
    let second = raw(&all, "t2");
    assert!(second.starts_with("raw: "), "{second}");
    assert!(!second.contains("ws.script.start"), "{second}");
    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
}

/// A push while the daemon is stopping is the agent's last one, bounded like
/// a final stop's (intent-hq/intent#8437).
#[tokio::test]
async fn node_runner_shutdown_pushes_within_the_final_bound() {
    use crate::executor::checkout::FINAL_PUSH_TIMEOUT;
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    h.runner.shutdown().await;
    assert_eq!(
        h.checkouts.pushes.lock().unwrap().as_slice(),
        &[AgentId::from("a1")]
    );
    assert_eq!(
        h.checkouts.push_timeouts.lock().unwrap().last(),
        Some(&FINAL_PUSH_TIMEOUT)
    );
}

/// A final stop's cleanup already under way when the daemon stops is joined
/// within the shutdown drain: its push and the checkout's removal finish
/// while the backend's links are still up (intent-hq/intent#8437).
#[tokio::test]
async fn node_runner_shutdown_joins_a_final_stop_cleanup_in_flight() {
    use intent_core::node_link::{FinalPush, StopOutcome};
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    h.runner.stop(&id).wait().await.unwrap();
    assert!(h.storage.existing_agent_dir(&id).is_some());

    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    let cleanup = tokio::spawn(h.runner.final_stop(&id));
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();
    let runner = h.runner.clone();
    let shutdown = tokio::spawn(async move { runner.shutdown().await });
    // timing-guard: a short window in which shutdown may not return while the cleanup's push is held
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !shutdown.is_finished(),
        "shutdown returned with a final stop's cleanup still running"
    );

    release.send(()).unwrap();
    tokio::time::timeout(wait(), shutdown)
        .await
        .unwrap()
        .unwrap();
    assert!(
        h.storage.existing_agent_dir(&id).is_none(),
        "the cleanup removed the checkout before shutdown returned"
    );
    assert_eq!(
        tokio::time::timeout(wait(), cleanup)
            .await
            .unwrap()
            .unwrap(),
        Some((StopOutcome::NotRunning, FinalPush::Pushed))
    );
}

/// An ordinary turn-end push still under way when the daemon stops is
/// cancelled, so the agent's last push (bounded by `FINAL_PUSH_TIMEOUT`)
/// starts within the shutdown budget instead of queueing behind it
/// (intent-hq/intent#8437).
#[tokio::test]
async fn node_runner_shutdown_cancels_an_ordinary_push_in_flight() {
    use crate::executor::checkout::{FINAL_PUSH_TIMEOUT, WIP_PUSH_TIMEOUT};
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    // Never released: only the shutdown can end this push.
    let (_release, release_rx) = tokio::sync::oneshot::channel::<()>();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    h.runner.prompt(&id, "t1".into(), text("hello")).await;
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();

    tokio::time::timeout(wait(), h.runner.shutdown())
        .await
        .expect("shutdown waited on the ordinary push in flight");
    assert_eq!(
        h.checkouts.pushes.lock().unwrap().as_slice(),
        &[id.clone(), id],
        "the agent's last push ran after the ordinary one was cancelled"
    );
    assert_eq!(
        h.checkouts.push_timeouts.lock().unwrap().as_slice(),
        &[WIP_PUSH_TIMEOUT, FINAL_PUSH_TIMEOUT]
    );
}

/// Outside a shutdown, a final stop still waits for an ordinary push in
/// flight, then pushes once more: nothing is cancelled.
#[tokio::test]
async fn node_runner_final_stop_waits_for_an_ordinary_push_in_flight() {
    use crate::executor::checkout::{FINAL_PUSH_TIMEOUT, WIP_PUSH_TIMEOUT};
    use intent_core::node_link::FinalPush;
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    h.runner.prompt(&id, "t1".into(), text("hello")).await;
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();

    let stop = tokio::spawn(h.runner.final_stop(&id));
    // timing-guard: a short window in which the final stop may not finish while the ordinary push is held
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !stop.is_finished(),
        "the final stop finished while an ordinary push was held"
    );
    assert_eq!(h.checkouts.pushes.lock().unwrap().len(), 1);

    release.send(()).unwrap();
    let (_, push) = tokio::time::timeout(wait(), stop)
        .await
        .unwrap()
        .unwrap()
        .expect("the final stop is acknowledged");
    assert_eq!(push, FinalPush::Pushed);
    assert_eq!(
        h.checkouts.push_timeouts.lock().unwrap().as_slice(),
        &[WIP_PUSH_TIMEOUT, FINAL_PUSH_TIMEOUT]
    );
}

/// Turn-end pushes queued behind the one in flight when the daemon stops
/// are skipped, not run with the final bound one by one: the agent's exit
/// push is the only bounded push left, so it starts within the shutdown
/// budget and sends everything they would have (intent-hq/intent#8437).
#[tokio::test]
async fn node_runner_shutdown_skips_queued_turn_end_pushes() {
    use crate::executor::checkout::{FINAL_PUSH_TIMEOUT, WIP_PUSH_TIMEOUT};
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    // Never released: only the shutdown can end this push.
    let (_release, release_rx) = tokio::sync::oneshot::channel::<()>();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    h.runner.prompt(&id, "t1".into(), text("one")).await;
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();
    // More turns end while the first push is held; their pushes queue.
    for turn in ["t2", "t3", "t4"] {
        h.runner.prompt(&id, turn.into(), text("more")).await;
        wait_for(&h.runner, "turn end", turn_ended("a1", turn)).await;
    }

    tokio::time::timeout(wait(), h.runner.shutdown())
        .await
        .expect("shutdown waited on queued turn-end pushes");
    assert_eq!(
        h.checkouts.push_timeouts.lock().unwrap().as_slice(),
        &[WIP_PUSH_TIMEOUT, FINAL_PUSH_TIMEOUT],
        "only the held push and the agent's exit push ran"
    );
}

/// An exit push already under way with the plain-exit bound when the daemon
/// stops is cancelled and sent again with the final bound, so it ends
/// within the shutdown budget.
#[tokio::test]
async fn node_runner_shutdown_rebounds_an_exit_push_in_flight() {
    use crate::executor::checkout::{FINAL_PUSH_TIMEOUT, PLAIN_EXIT_PUSH_TIMEOUT};
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (_release, release_rx) = tokio::sync::oneshot::channel::<()>();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    let _stopping = h.runner.stop(&id);
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();

    tokio::time::timeout(wait(), h.runner.shutdown())
        .await
        .expect("shutdown waited on the ordinary exit push");
    assert_eq!(
        h.checkouts.push_timeouts.lock().unwrap().as_slice(),
        &[PLAIN_EXIT_PUSH_TIMEOUT, FINAL_PUSH_TIMEOUT]
    );
}

/// A turn-end push that starts while a final stop is still stopping the
/// agent's scripts (its flag set, the agent still running) gives way when
/// the daemon then stops too: the exit push starts at once instead of
/// queueing behind a bounded turn-end push (intent-hq/intent#8437).
#[tokio::test]
async fn node_runner_shutdown_cancels_a_turn_end_push_during_a_final_stop() {
    use crate::executor::checkout::FINAL_PUSH_TIMEOUT;
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    // The final stop's script-stop phase: its flag is set and the agent
    // still runs.
    // (No reference to the agent is kept: its journal pump ends when the
    // last one is dropped.)
    lock(&h.runner.inner.state)
        .agents
        .get(&id)
        .unwrap()
        .final_stop
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    // Never released: only the shutdown can end this push.
    let (_release, release_rx) = tokio::sync::oneshot::channel::<()>();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));
    h.runner.prompt(&id, "t1".into(), text("hello")).await;
    tokio::time::timeout(wait(), entered)
        .await
        .unwrap()
        .unwrap();

    tokio::time::timeout(wait(), h.runner.shutdown())
        .await
        .expect("shutdown waited on the turn-end push of a final stop");
    assert_eq!(
        h.checkouts.push_timeouts.lock().unwrap().as_slice(),
        &[FINAL_PUSH_TIMEOUT, FINAL_PUSH_TIMEOUT],
        "the turn-end push gave way and the exit push ran"
    );
}

fn setup_finished(id: &str) -> impl Fn(&JournalRecord) -> bool + '_ {
    move |r| {
        r.agent_id().is_some_and(|a| a.0 == id)
            && matches!(r.body, JournalBody::SetupFinished { .. })
    }
}

/// Wait until `id` has journaled `count` exits.
async fn wait_exits(runner: &Runner, id: &str, count: usize) {
    let deadline = tokio::time::Instant::now() + wait();
    while records(runner)
        .await
        .iter()
        .filter(|r| exited(id)(r))
        .count()
        < count
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{id} never exited {count} times"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn setup_started(id: &str) -> impl Fn(&JournalRecord) -> bool + '_ {
    move |r| {
        r.agent_id().is_some_and(|a| a.0 == id)
            && matches!(r.body, JournalBody::SetupStarted { .. })
    }
}

/// A launch of `id` with a prepared checkout and `script` as its setup.
fn launch_with_setup(id: &str, script: Option<&str>, timeout_secs: Option<u64>) -> LaunchCommand {
    use intent_core::node_link::{PreparedCheckout, SetupCommand};
    let mut command = launch(id);
    command.checkout = Some(PreparedCheckout {
        submodules: Vec::new(),
        setup: script.map(|script| SetupCommand {
            script: script.into(),
            branch_name: "feat/x".into(),
            source_branch: "main".into(),
            timeout_secs,
        }),
    });
    command
}

/// `id`'s `setupFinished` state, exit code and error.
fn finished(
    all: &[JournalRecord],
    id: &str,
) -> (
    intent_core::node_link::SetupState,
    Option<i32>,
    Option<String>,
) {
    match &find(all, setup_finished(id)).body {
        JournalBody::SetupFinished {
            state,
            exit_code,
            error,
            ..
        } => (*state, *exit_code, error.clone()),
        _ => unreachable!(),
    }
}

/// Whether `id`'s turn `turn` was told setup failed (the fixture echoes its
/// prompt).
fn told_setup_failed(all: &[JournalRecord], id: &str, turn: &str, needle: &str) -> bool {
    all.iter().any(|r| {
        r.agent_id().is_some_and(|a| a.0 == id)
            && r.turn_id.as_deref() == Some(turn)
            && matches!(&r.body, JournalBody::Notification { notification }
                if notification.to_string().contains("workspace setup failed")
                    && notification.to_string().contains(needle))
    })
}

/// Test 8 (intent-hq/intent#8594): a fresh prepared checkout runs its
/// setup script before the agent starts, journaling `setupStarted` and
/// `setupFinished` before `started`, with the documented environment (and
/// the agent's private `TMPDIR`) and never the profile's values or the agent's git wiring; without a script
/// it records `skipped`. A failing or timed-out script still starts the
/// agent, whose first turn (only) carries the failure notice. A launch
/// without `checkout` records nothing, a relaunch that keeps the checkout
/// does not run setup again, and one without a checkout does.
#[tokio::test]
async fn node_runner_runs_setup_before_the_agent_starts() {
    use intent_core::node_link::SetupState;
    let Some(h) = harness(5, &[]) else { return };
    let env_script =
        "printf '%s|%s|%s|%s|%s|%s|%s|%s\\n' \"$(pwd -P)\" \"$WORKTREE_PATH\" \"$MAIN_CHECKOUT\" \
         \"$BRANCH_NAME\" \"$SOURCE_BRANCH\" \"$INTENT_REMOTE_MACHINE\" \
         \"${CODEX_ACCESS_TOKEN-none}${INTENT_NODE_GIT_SOCKET-}\" \"$TMPDIR\" > setup-env.txt\n\
         echo ran >> setup-runs.txt\n";
    let mut with_profile = launch_with_setup("a1", Some(env_script), None);
    with_profile.profile_env = launch_with_profile(
        "a1",
        &json!([{ "key": "CODEX_ACCESS_TOKEN", "value": CANARY }]),
    )
    .profile_env;
    h.runner.launch(with_profile).await;
    h.runner
        .launch(launch_with_setup(
            "a2",
            Some("echo boom-from-setup\nexit 3\n"),
            None,
        ))
        .await;
    h.runner
        .launch(launch_with_setup("a3", Some("sleep 30\n"), Some(1)))
        .await;
    h.runner.launch(launch_with_setup("a4", None, None)).await;
    h.runner.launch(launch("a5")).await;
    for id in ["a1", "a2", "a3", "a4", "a5"] {
        wait_for(&h.runner, "started", started(id)).await;
    }
    let all = records(&h.runner).await;
    for id in ["a1", "a2", "a3"] {
        let begun = all.iter().position(setup_started(id)).unwrap();
        let ended = all.iter().position(setup_finished(id)).unwrap();
        let start = all.iter().position(started(id)).unwrap();
        assert!(begun < ended && ended < start, "{all:#?}");
    }
    assert_eq!(finished(&all, "a1"), (SetupState::Completed, Some(0), None));
    assert_eq!(finished(&all, "a2"), (SetupState::Failed, Some(3), None));
    let (state, code, error) = finished(&all, "a3");
    assert_eq!((state, code), (SetupState::Failed, None));
    assert!(error.unwrap().starts_with("node-setup-timeout: "));
    assert_eq!(finished(&all, "a4"), (SetupState::Skipped, None, None));
    assert!(!all.iter().any(setup_started("a4")), "{all:#?}");
    assert!(!all.iter().any(setup_finished("a5")), "{all:#?}");

    let worktree = h.storage.existing_agent_dir(&AgentId::from("a1")).unwrap();
    let env = std::fs::read_to_string(worktree.join("setup-env.txt")).unwrap();
    let fields: Vec<&str> = env.trim_end().split('|').collect();
    let here = intent_core::canonicalize(&worktree).unwrap();
    assert_eq!(std::path::Path::new(fields[0]), here, "{env}");
    assert_eq!(std::path::Path::new(fields[1]), worktree, "{env}");
    assert!(fields[2].ends_with("/repos/repo/main"), "{env}");
    assert!(std::path::Path::new(fields[2]).is_dir(), "{env}");
    assert_eq!(fields[3..7], ["feat/x", "main", "1", "none"], "{env}");
    let agent_dir = worktree.parent().unwrap();
    // The script gets the agent's private temp folder (remote parity S6).
    assert_eq!(
        std::path::Path::new(fields[7]),
        agent_dir.join("tmp"),
        "{env}"
    );
    assert!(
        !std::fs::read_dir(agent_dir)
            .unwrap()
            .chain(std::fs::read_dir(&worktree).unwrap())
            .any(|entry| entry
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "sh")),
        "the script file is written outside the checkout and removed"
    );

    for id in ["a1", "a2", "a3"] {
        h.runner
            .prompt(&AgentId::from(id), "t1".into(), text("hello"))
            .await;
        wait_for(&h.runner, "turn end", turn_ended(id, "t1")).await;
        h.runner
            .prompt(&AgentId::from(id), "t2".into(), text("again"))
            .await;
    }
    for id in ["a1", "a2", "a3"] {
        wait_for(&h.runner, "second turn end", turn_ended(id, "t2")).await;
    }
    let all = records(&h.runner).await;
    assert!(!told_setup_failed(&all, "a1", "t1", ""), "{all:#?}");
    assert!(told_setup_failed(&all, "a2", "t1", "exited with code 3"));
    assert!(told_setup_failed(&all, "a2", "t1", "boom-from-setup"));
    assert!(told_setup_failed(&all, "a3", "t1", "timed out"));
    for id in ["a2", "a3"] {
        assert!(!told_setup_failed(&all, id, "t2", ""), "the notice is once");
    }

    // A relaunch that keeps the checkout does not run setup again.
    h.runner.stop(&AgentId::from("a1"));
    wait_for(&h.runner, "exit", exited("a1")).await;
    h.runner
        .launch(launch_with_setup("a1", Some(env_script), None))
        .await;
    h.runner
        .prompt(&AgentId::from("a1"), "t3".into(), text("kept"))
        .await;
    let all = wait_for(&h.runner, "kept turn end", turn_ended("a1", "t3")).await;
    assert_eq!(all.iter().filter(|r| setup_started("a1")(r)).count(), 1);
    assert_eq!(all.iter().filter(|r| setup_finished("a1")(r)).count(), 1);
    // A relaunch without its checkout runs it again.
    h.runner.stop(&AgentId::from("a1"));
    wait_exits(&h.runner, "a1", 2).await;
    h.storage.remove_agent(&AgentId::from("a1")).unwrap();
    h.runner
        .launch(launch_with_setup("a1", Some(env_script), None))
        .await;
    h.runner
        .prompt(&AgentId::from("a1"), "t4".into(), text("fresh"))
        .await;
    let all = wait_for(&h.runner, "fresh turn end", turn_ended("a1", "t4")).await;
    assert_eq!(all.iter().filter(|r| setup_started("a1")(r)).count(), 2);
    for id in ["a1", "a2", "a3", "a4", "a5"] {
        h.runner.stop(&AgentId::from(id));
    }
}

/// A stop during setup kills the script's process group and journals the
/// exit with neither `setupFinished` nor `started`; the next launch keeps
/// that checkout, records `failed` with `node-setup-interrupted` without
/// running the script again, and tells the agent.
#[tokio::test]
async fn node_runner_stop_during_setup_kills_it_and_records_it_interrupted() {
    use intent_core::node_link::SetupState;
    let Some(h) = harness(1, &[]) else { return };
    let script = "echo ran >> setup-runs.txt\nsleep 60 &\necho $! > child.pid\nwait\n";
    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    wait_for(&h.runner, "setup started", setup_started("a1")).await;
    let worktree = h.storage.existing_agent_dir(&AgentId::from("a1")).unwrap();
    let pid_file = worktree.join("child.pid");
    let deadline = tokio::time::Instant::now() + wait();
    let child: i32 = loop {
        if let Some(pid) = std::fs::read_to_string(&pid_file)
            .ok()
            .and_then(|pid| pid.trim().parse().ok())
        {
            break pid;
        }
        assert!(tokio::time::Instant::now() < deadline, "setup never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    h.runner.stop(&AgentId::from("a1"));
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    assert!(!all.iter().any(setup_finished("a1")), "{all:#?}");
    assert!(!all.iter().any(started("a1")), "{all:#?}");
    let deadline = tokio::time::Instant::now() + wait();
    while nix::sys::signal::kill(nix::unistd::Pid::from_raw(child), None).is_ok() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the script's child outlived the stop"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    let all = wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
    let (state, code, error) = finished(&all, "a1");
    assert_eq!((state, code), (SetupState::Failed, None));
    assert!(error.unwrap().starts_with("node-setup-interrupted: "));
    assert_eq!(all.iter().filter(|r| setup_started("a1")(r)).count(), 1);
    assert_eq!(
        std::fs::read_to_string(worktree.join("setup-runs.txt")).unwrap(),
        "ran\n",
        "no re-run"
    );
    assert!(told_setup_failed(
        &all,
        "a1",
        "t1",
        "stopped before it finished"
    ));
    h.runner.stop(&AgentId::from("a1"));
}

/// A `setupRetry` for `id` with `script`.
fn setup_retry(id: &str, script: &str) -> intent_core::node_link::SetupRetry {
    intent_core::node_link::SetupRetry {
        request_id: intent_core::node_link::LinkId::new_v4(),
        agent_id: AgentId::from(id),
        setup: intent_core::node_link::SetupCommand {
            script: script.into(),
            branch_name: "feat/x".into(),
            source_branch: "main".into(),
            timeout_secs: None,
        },
    }
}

/// Wait until `id` has journaled `count` `setupFinished` records; all of them.
async fn wait_setups(runner: &Runner, id: &str, count: usize) -> Vec<JournalRecord> {
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        let all = records(runner).await;
        if all.iter().filter(|r| setup_finished(id)(r)).count() >= count {
            return all;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{id} never finished setup {count} times: {all:#?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The last `setupFinished` of `id`: state, exit code, error.
fn last_finished(
    all: &[JournalRecord],
    id: &str,
) -> (
    intent_core::node_link::SetupState,
    Option<i32>,
    Option<String>,
) {
    match &all
        .iter()
        .rev()
        .find(|r| setup_finished(id)(r))
        .unwrap()
        .body
    {
        JournalBody::SetupFinished {
            state,
            exit_code,
            error,
            ..
        } => (*state, *exit_code, error.clone()),
        _ => unreachable!(),
    }
}

/// Setup retry (node-link.md § Setup retry): a running agent whose setup
/// failed runs the retry's script again in the same kept checkout, with
/// `setupStarted` / `setupFinished` journaled while it runs; the agent's
/// turns go on. Once setup has completed, and for an agent that does not
/// run here, the retry is refused with its code.
#[tokio::test]
async fn node_runner_retries_a_failed_setup_in_the_same_checkout() {
    use intent_core::node_link::{setup_retry_codes, SetupRetryOutcome, SetupState};
    let Some(h) = harness(1, &[]) else { return };
    let script = "echo ran >> setup-runs.txt\n[ -f fixed ] || exit 3\necho fixed-now\n";
    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    wait_for(&h.runner, "started", started("a1")).await;
    let all = records(&h.runner).await;
    assert_eq!(finished(&all, "a1"), (SetupState::Failed, Some(3), None));
    let worktree = h.storage.existing_agent_dir(&AgentId::from("a1")).unwrap();
    std::fs::write(worktree.join("fixed"), "").unwrap();

    let reply = h.runner.setup_retry(setup_retry("a1", script)).await;
    assert_eq!(reply.outcome, SetupRetryOutcome::Started, "{reply:?}");
    assert!(reply.started_at.is_some(), "{reply:?}");
    let all = wait_setups(&h.runner, "a1", 2).await;
    assert_eq!(
        last_finished(&all, "a1"),
        (SetupState::Completed, Some(0), None)
    );
    assert_eq!(all.iter().filter(|r| setup_started("a1")(r)).count(), 2);
    let start = all.iter().position(started("a1")).unwrap();
    let again = all.iter().rposition(setup_started("a1")).unwrap();
    assert!(
        start < again,
        "the retry runs while the agent does: {all:#?}"
    );
    assert_eq!(
        std::fs::read_to_string(worktree.join("setup-runs.txt")).unwrap(),
        "ran\nran\n",
        "the same checkout"
    );

    // The agent still works, and its setup no longer needs a retry.
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
    let done = h.runner.setup_retry(setup_retry("a1", script)).await;
    assert_eq!(done.outcome, SetupRetryOutcome::Refused);
    assert!(
        done.error
            .as_deref()
            .unwrap()
            .starts_with(setup_retry_codes::NOT_FAILED),
        "{done:?}"
    );
    let unknown = h.runner.setup_retry(setup_retry("nobody", script)).await;
    assert!(
        unknown
            .error
            .as_deref()
            .unwrap()
            .starts_with(setup_retry_codes::NOT_RUNNING),
        "{unknown:?}"
    );
    h.runner.stop(&AgentId::from("a1"));
}

/// A retry while one runs joins it (no second run); a stop during a retry
/// kills the script's process group and journals `setupFinished` `failed`
/// with `node-setup-interrupted` before the agent's exit.
#[tokio::test]
async fn node_runner_a_stop_during_a_setup_retry_records_it_interrupted() {
    use intent_core::node_link::{SetupRetryOutcome, SetupState};
    let Some(h) = harness(1, &[]) else { return };
    let script = "echo ran >> setup-runs.txt\n[ -f slow ] || exit 3\nsleep 60 &\necho $! > child.pid\nwait\n";
    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    wait_for(&h.runner, "started", started("a1")).await;
    let worktree = h.storage.existing_agent_dir(&AgentId::from("a1")).unwrap();
    std::fs::write(worktree.join("slow"), "").unwrap();
    let (first, joined) = tokio::join!(
        h.runner.setup_retry(setup_retry("a1", script)),
        h.runner.setup_retry(setup_retry("a1", script)),
    );
    assert_eq!(first.outcome, SetupRetryOutcome::Started, "{first:?}");
    assert_eq!(joined.outcome, SetupRetryOutcome::Started, "{joined:?}");
    assert_eq!(joined.started_at, first.started_at, "the same run");
    let pid_file = worktree.join("child.pid");
    let deadline = tokio::time::Instant::now() + wait();
    let child: i32 = loop {
        if let Some(pid) = std::fs::read_to_string(&pid_file)
            .ok()
            .and_then(|pid| pid.trim().parse().ok())
        {
            break pid;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the retry never ran"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    h.runner.stop(&AgentId::from("a1"));
    let all = wait_for(&h.runner, "exit", exited("a1")).await;
    let (state, code, error) = last_finished(&all, "a1");
    assert_eq!((state, code), (SetupState::Failed, None));
    assert!(error.unwrap().starts_with("node-setup-interrupted: "));
    let interrupted = all.iter().rposition(setup_finished("a1")).unwrap();
    let exit = all.iter().position(exited("a1")).unwrap();
    assert!(interrupted < exit, "{all:#?}");
    assert_eq!(
        std::fs::read_to_string(worktree.join("setup-runs.txt")).unwrap(),
        "ran\nran\n",
        "one retry run"
    );
    assert_gone(child).await;
}

/// A stop while the machine makes a fresh checkout, before its setup
/// starts, leaves a partial checkout. The next launch removes it, makes a
/// fresh one and runs the setup script, instead of recording it
/// `node-setup-interrupted` for a script that never ran.
#[tokio::test]
async fn node_runner_stop_during_checkout_runs_setup_at_the_next_launch() {
    use intent_core::node_link::SetupState;
    let Some(h) = harness(1, &[]) else { return };
    let script = "echo ran >> setup-runs.txt\n";
    let worktree = stop_mid_checkout(&h, "a1", script).await;
    std::fs::write(worktree.join("partial.txt"), "half made\n").unwrap();

    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("hello"))
        .await;
    let all = wait_for(&h.runner, "turn end", turn_ended("a1", "t1")).await;
    assert_eq!(finished(&all, "a1"), (SetupState::Completed, Some(0), None));
    assert_eq!(all.iter().filter(|r| setup_started("a1")(r)).count(), 1);
    assert_eq!(
        std::fs::read_to_string(worktree.join("setup-runs.txt")).unwrap(),
        "ran\n"
    );
    assert!(
        !worktree.join("partial.txt").exists(),
        "the partial checkout is made again"
    );
    assert!(!told_setup_failed(&all, "a1", "t1", ""), "{all:#?}");
    h.runner.stop(&AgentId::from("a1"));
}

/// A stop while the next launch removes a `pending` checkout (its cache
/// prune can wait behind another agent's fetch) ends that launch at once,
/// and the removal still finishes, so a later launch starts fresh.
#[tokio::test]
async fn node_runner_a_stop_during_a_pending_checkouts_removal_is_not_held() {
    use intent_core::node_link::SetupState;
    let Some(h) = harness(1, &[]) else { return };
    let script = "echo ran >> setup-runs.txt\n";
    let worktree = stop_mid_checkout(&h, "a1", script).await;

    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_discard.lock().unwrap() = Some((reached_tx, release_rx));
    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    tokio::time::timeout(wait(), reached)
        .await
        .unwrap()
        .unwrap();
    h.runner.stop(&AgentId::from("a1"));
    wait_exits(&h.runner, "a1", 2).await;
    assert!(worktree.exists(), "the removal is still held");
    release.send(()).unwrap();
    let deadline = tokio::time::Instant::now() + wait();
    while worktree.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the stop cancelled the removal"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    let all = wait_for(&h.runner, "setup recorded", setup_finished("a1")).await;
    assert_eq!(finished(&all, "a1"), (SetupState::Completed, Some(0), None));
    h.runner.stop(&AgentId::from("a1"));
}

/// A relaunch right after a stop that left a `pending` checkout's removal
/// running waits for that removal, so the removal never deletes the
/// relaunch's fresh checkout.
#[tokio::test]
async fn node_runner_a_relaunch_waits_for_the_stopped_launchs_removal() {
    use intent_core::node_link::SetupState;
    let Some(h) = harness(1, &[]) else { return };
    let script = "echo ran >> setup-runs.txt\n";
    let worktree = stop_mid_checkout(&h, "a1", script).await;

    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_discard.lock().unwrap() = Some((reached_tx, release_rx));
    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    tokio::time::timeout(wait(), reached)
        .await
        .unwrap()
        .unwrap();
    h.runner.stop(&AgentId::from("a1"));
    wait_exits(&h.runner, "a1", 2).await;

    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !records(&h.runner).await.iter().any(setup_started("a1")),
        "the relaunch waits for the earlier removal"
    );
    release.send(()).unwrap();
    let all = wait_for(&h.runner, "setup recorded", setup_finished("a1")).await;
    assert_eq!(finished(&all, "a1"), (SetupState::Completed, Some(0), None));
    assert_eq!(
        std::fs::read_to_string(worktree.join("setup-runs.txt")).unwrap(),
        "ran\n",
        "the relaunch's checkout survives"
    );
    h.runner.stop(&AgentId::from("a1"));
}

/// A relaunch without `checkout` (an older backend) also waits for a
/// stopped launch's removal, so it never starts in a checkout that the
/// removal then deletes.
#[tokio::test]
async fn node_runner_a_launch_without_checkout_waits_for_the_removal() {
    let Some(h) = harness(1, &[]) else { return };
    let script = "echo ran >> setup-runs.txt\n";
    let worktree = stop_mid_checkout(&h, "a1", script).await;

    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_discard.lock().unwrap() = Some((reached_tx, release_rx));
    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    tokio::time::timeout(wait(), reached)
        .await
        .unwrap()
        .unwrap();
    h.runner.stop(&AgentId::from("a1"));
    wait_exits(&h.runner, "a1", 2).await;

    h.runner.launch(launch("a1")).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !records(&h.runner).await.iter().any(started("a1")),
        "the launch waits for the earlier removal"
    );
    release.send(()).unwrap();
    wait_for(&h.runner, "started", started("a1")).await;
    assert!(worktree.exists(), "the started agent's checkout survives");
    h.runner.stop(&AgentId::from("a1"));
}

/// Launch `id` with setup `script`, hold its fresh checkout once its
/// directory exists, and stop it there; returns that partial checkout.
async fn stop_mid_checkout(h: &Harness, id: &str, script: &str) -> PathBuf {
    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel::<()>();
    *h.checkouts.hold_prepare.lock().unwrap() = Some((reached_tx, release_rx));
    h.runner
        .launch(launch_with_setup(id, Some(script), None))
        .await;
    tokio::time::timeout(wait(), reached)
        .await
        .unwrap()
        .unwrap();
    let worktree = h.storage.existing_agent_dir(&AgentId::from(id)).unwrap();
    h.runner.stop(&AgentId::from(id));
    let all = wait_for(&h.runner, "exit", exited(id)).await;
    assert!(!all.iter().any(setup_started(id)), "{all:#?}");
    drop(release);
    worktree
}

/// A launch without `checkout` (an older backend) that keeps a partial
/// checkout left `pending` lets its agent work there, so a later prepared
/// launch keeps that work and does not run setup over it.
#[tokio::test]
async fn node_runner_never_removes_a_pending_checkout_an_agent_worked_in() {
    use intent_core::node_link::SetupState;
    let Some(h) = harness(1, &[]) else { return };
    let script = "echo ran >> setup-runs.txt\n";
    let worktree = stop_mid_checkout(&h, "a1", script).await;

    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    std::fs::write(worktree.join("agent.txt"), "agent work\n").unwrap();
    h.runner.stop(&AgentId::from("a1"));
    wait_exits(&h.runner, "a1", 2).await;

    h.runner
        .launch(launch_with_setup("a1", Some(script), None))
        .await;
    let all = wait_for(&h.runner, "setup recorded", setup_finished("a1")).await;
    assert_eq!(
        std::fs::read_to_string(worktree.join("agent.txt")).unwrap(),
        "agent work\n"
    );
    assert!(
        !worktree.join("setup-runs.txt").exists(),
        "no run over the work"
    );
    let (state, _, error) = finished(&all, "a1");
    assert_eq!(state, SetupState::Failed);
    assert!(error.unwrap().starts_with("node-setup-interrupted: "));
    h.runner.stop(&AgentId::from("a1"));
}

/// A kept checkout with no recorded setup (made by a machine without
/// setup, or before it recorded a pending one) records one result, so
/// the backend never waits on a setup that will not come: `failed` without
/// running a script it carries, `skipped` without one.
#[tokio::test]
async fn node_runner_records_setup_for_a_kept_checkout_without_one() {
    use intent_core::node_link::SetupState;
    let Some(h) = harness(2, &[]) else { return };
    for id in ["a1", "a2"] {
        h.storage.agent_dir(&AgentId::from(id)).unwrap();
    }
    h.runner
        .launch(launch_with_setup("a1", Some("echo ran > ran.txt\n"), None))
        .await;
    h.runner.launch(launch_with_setup("a2", None, None)).await;
    for id in ["a1", "a2"] {
        wait_for(&h.runner, "started", started(id)).await;
    }
    let all = records(&h.runner).await;
    let (state, code, error) = finished(&all, "a1");
    assert_eq!((state, code), (SetupState::Failed, None));
    assert!(error.unwrap().starts_with("node-setup-interrupted: "));
    assert!(!all.iter().any(setup_started("a1")), "{all:#?}");
    let worktree = h.storage.existing_agent_dir(&AgentId::from("a1")).unwrap();
    assert!(
        !worktree.join("ran.txt").exists(),
        "no run on a kept checkout"
    );
    assert_eq!(finished(&all, "a2"), (SetupState::Skipped, None, None));
    for id in ["a1", "a2"] {
        h.runner.stop(&AgentId::from(id));
    }
}

/// A Default launch of codex or claude-code refused at setup reports
/// `node-provider-signed-out`, naming the provider and the fix and never
/// the provider's own error text.
#[test]
fn signed_out_applies_only_to_providers_with_a_default_configuration() {
    assert!(signs_in_on_the_machine("claude-code"));
    assert!(signs_in_on_the_machine("codex"));
    assert!(signs_in_on_the_machine("grok"));
    assert!(signs_in_on_the_machine("cursor"));
    assert!(!signs_in_on_the_machine(PROVIDER));
    assert!(signed_out_error("cursor").contains("Cursor isn't signed in on this machine"));
    assert!(!signs_in_on_the_machine("unsloth"));
    let error = signed_out_error("claude-code");
    assert!(error.starts_with(codes::SIGNED_OUT), "{error}");
    assert!(
        error.contains("Claude Code isn't signed in on this machine"),
        "{error}"
    );
    assert!(error.contains("marked for remote machines"), "{error}");
    assert!(exit_detail(None, Some(&error)).starts_with("the provider did not start"));
}

/// A quick action that never finishes, for the cancel tests.
struct Hangs;

impl super::MachineOneShot for Hangs {
    fn run(
        &self,
        _frame: intent_core::node_link::OneShot,
        _profile: Option<intent_acp::ProfileEnv>,
    ) -> intent_core::BoxFuture<'static, intent_core::node_link::OneShotReply> {
        Box::pin(std::future::pending())
    }
}

fn quick_action_runner(dir: &std::path::Path) -> Runner {
    let storage = Arc::new(Storage::open(&dir.join("node"), None).unwrap());
    Runner::new(RunnerConfig {
        one_shot: Some(Arc::new(Hangs)),
        node_invite: None,
        home_records: None,
        admission: Arc::new(CountAdmission::new(1)),
        launch: Arc::new(FixtureLaunch(ProviderLaunch {
            config: ProviderConfig {
                ..*intent_providers::find_provider(PROVIDER).unwrap()
            },
            binary: None,
            npx_fallback_binary: None,
            npx_fallback_package: None,
            extra_env: BTreeMap::new(),
        })),
        checkouts: crate::executor::checkout::PlainCheckouts::new(storage.clone()),
        journal: Journal::open(&storage.journal_dir()).unwrap(),
        mcp_bridge_exe: std::env::current_exe().unwrap(),
        git_socket: None,
        pull_staging: storage.pull_staging_dir(),
        pty_ids_dir: Some(storage.pty_ids_dir()),
        forge_git: None,
        home: None,
        auth_failed: Arc::new(|_: &str| {}),
    })
}

fn quick_action(id: u128) -> intent_core::node_link::OneShot {
    use intent_core::node_link::{OneShotCompleteInput, OneShotInput, OneShotOperation};
    intent_core::node_link::OneShot {
        request_id: uuid::Uuid::from_u128(id),
        operation: OneShotOperation::Complete,
        input: OneShotInput::Complete(OneShotCompleteInput {
            provider_id: "codex".into(),
            prompt: "hi".into(),
            system_prompt: None,
            model: None,
            effort: None,
        }),
        profile_env: None,
        timeout_ms: 1_000,
    }
}

/// `oneShotCancel` ends its quick action as `cancelled`; the end of the
/// link ends every one still running.
#[tokio::test]
async fn quick_actions_end_on_cancel_and_on_link_loss() {
    use intent_core::node_link::OneShotOutcome;
    let dir = tempfile::tempdir().unwrap();
    let runner = quick_action_runner(dir.path());
    let first = tokio::spawn({
        let runner = runner.clone();
        let cancelled = runner.begin_one_shot(uuid::Uuid::from_u128(1), NodeCounter(1));
        async move { runner.one_shot(quick_action(1), cancelled).await }
    });
    let second = tokio::spawn({
        let runner = runner.clone();
        let cancelled = runner.begin_one_shot(uuid::Uuid::from_u128(2), NodeCounter(1));
        async move { runner.one_shot(quick_action(2), cancelled).await }
    });
    let third = tokio::spawn({
        let runner = runner.clone();
        let cancelled = runner.begin_one_shot(uuid::Uuid::from_u128(3), NodeCounter(2));
        async move { runner.one_shot(quick_action(3), cancelled).await }
    });
    let deadline = tokio::time::Instant::now() + wait();
    while lock(&runner.inner.one_shots).len() < 3 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the runs never started"
        );
        tokio::task::yield_now().await;
    }
    runner.cancel_one_shot(uuid::Uuid::from_u128(1));
    let reply = first.await.unwrap();
    assert_eq!(reply.outcome, OneShotOutcome::Cancelled);
    assert_eq!(reply.request_id, uuid::Uuid::from_u128(1));
    runner.cancel_one_shot(uuid::Uuid::from_u128(9));
    // The end of generation 1's link ends its runs only; generation 2's
    // (a newer link of the same backend) keeps running.
    runner.cancel_binding_one_shots(NodeCounter(1));
    assert_eq!(second.await.unwrap().outcome, OneShotOutcome::Cancelled);
    assert!(
        !third.is_finished(),
        "a newer link's quick action was cancelled"
    );
    assert_eq!(lock(&runner.inner.one_shots).len(), 1);
    runner.cancel_binding_one_shots(NodeCounter(2));
    assert_eq!(third.await.unwrap().outcome, OneShotOutcome::Cancelled);
    assert!(lock(&runner.inner.one_shots).is_empty());
}

/// Stopping running agents during node daemon shutdown journals
/// `node-shutting-down`, while an agent already stopped by head keeps `None`.
#[tokio::test]
async fn node_runner_shutdown_journals_shutting_down_for_running_agents() {
    let Some(h) = harness(2, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    h.runner.launch(launch("a2")).await;
    wait_for(&h.runner, "a1 started", started("a1")).await;
    wait_for(&h.runner, "a2 started", started("a2")).await;

    // Head-requested stop before shutdown keeps `error: None`.
    h.runner.stop(&AgentId::from("a2")).wait().await;
    // Shutdown stops `a1`, which must journal `node-shutting-down`.
    h.runner.shutdown().await;

    let all = records(&h.runner).await;
    let a1_err = exit_error(find(&all, exited("a1"))).expect("shutdown stop carries error");
    assert!(a1_err.starts_with(codes::SHUTTING_DOWN), "{a1_err}");
    assert_eq!(
        exit_error(find(&all, exited("a2"))),
        None,
        "head-requested stop keeps error: None"
    );
}

/// A same-node relaunch without `resumed_from_disk` (such as after a node
/// `intentd` update) still loads the recorded provider session via
/// `session/load`, without prepending the cloud disk-resume notice.
#[tokio::test]
async fn node_runner_loads_recorded_session_on_same_node_relaunch() {
    let sessions = tempfile::tempdir().unwrap();
    let dir = sessions.path().to_string_lossy().into_owned();
    let Some(h) = harness(1, &["--sessions", &dir]) else {
        return;
    };
    let a1 = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&a1, "t1".into(), text("remember apples"))
        .await;
    wait_for(&h.runner, "first turn end", turn_ended("a1", "t1")).await;
    tokio::time::timeout(wait(), h.runner.stop(&a1).wait())
        .await
        .unwrap();

    // Relaunch with `resumed_from_disk: false` (normal node restart / update).
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&a1, "t2".into(), text("recall apples"))
        .await;
    let all = wait_for(&h.runner, "relaunch turn end", turn_ended("a1", "t2")).await;
    let said = |expected: &str| {
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some("t2")
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains(expected))
        })
    };
    assert!(said("recall apples: yes"), "{all:#?}");
    assert!(!said("from its disk"), "{all:#?}");
    tokio::time::timeout(wait(), h.runner.stop(&a1).wait())
        .await
        .unwrap();
}

/// Returning to a node from another machine (`new_machine: Some(...)`) must not
/// load the node's stale `provider-session.json` from an earlier run.
#[tokio::test]
async fn node_runner_skips_recorded_session_on_new_machine_launch() {
    let sessions = tempfile::tempdir().unwrap();
    let dir = sessions.path().to_string_lossy().into_owned();
    let Some(h) = harness(1, &["--sessions", &dir]) else {
        return;
    };
    let a1 = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&a1, "t1".into(), text("remember pears"))
        .await;
    wait_for(&h.runner, "first turn end", turn_ended("a1", "t1")).await;
    tokio::time::timeout(wait(), h.runner.stop(&a1).wait())
        .await
        .unwrap();

    let mut migrated = launch("a1");
    migrated.new_machine = Some(intent_core::node_link::MachineName("Node A".into()));
    h.runner.launch(migrated).await;
    h.runner
        .prompt(&a1, "t2".into(), text("recall pears"))
        .await;
    let all = wait_for(&h.runner, "migrated turn end", turn_ended("a1", "t2")).await;
    assert!(
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some("t2")
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains("recall pears: no"))
        }),
        "new_machine launch must not reload stale recorded session: {all:#?}"
    );
    tokio::time::timeout(wait(), h.runner.stop(&a1).wait())
        .await
        .unwrap();
}

/// The node runner honors head's explicit `load_recorded_session` flag across
/// Claude-shaped and non-Claude-shaped session metadata for fresh starts,
/// same-machine relaunches, and disk resumes — without inspecting
/// provider-specific keys.
#[tokio::test]
async fn node_runner_honors_explicit_load_recorded_session_for_claude_and_non_claude() {
    let sessions = tempfile::tempdir().unwrap();
    let dir = sessions.path().to_string_lossy().into_owned();
    let Some(h) = harness(1, &["--sessions", &dir]) else {
        return;
    };
    let obj = |v: Value| match v {
        Value::Object(map) => map,
        _ => unreachable!(),
    };
    let claude_new = json!({
        "systemPrompt": "CLAUDE-PROMPT",
        "claudeCode": { "options": { "disallowedTools": ["Task"] } },
    });
    let claude_load = json!({
        "systemPrompt": "CLAUDE-PROMPT",
        "claudeCode": { "options": { "disallowedTools": ["Task"] } },
        "loaded": true,
    });
    let codex_new = json!({ "sessionTitle": "Codex agent" });
    let future_new = json!({
        "systemPrompt": "FUTURE-PROMPT",
        "futureProvider": { "strict": true },
    });

    let cases: [(
        &str,
        Option<intent_core::node_link::LaunchSessionMeta>,
        Value,
        Value,
    ); 3] = [
        (
            "claude",
            Some(intent_core::node_link::LaunchSessionMeta {
                new: Some(obj(claude_new.clone())),
                load: Some(obj(claude_load.clone())),
            }),
            claude_new,
            claude_load,
        ),
        (
            "codex",
            Some(intent_core::node_link::LaunchSessionMeta {
                new: Some(obj(codex_new.clone())),
                load: None,
            }),
            codex_new,
            Value::Null,
        ),
        (
            "future",
            Some(intent_core::node_link::LaunchSessionMeta {
                new: Some(obj(future_new.clone())),
                load: None,
            }),
            future_new,
            Value::Null,
        ),
    ];

    let said = |all: &[JournalRecord], turn: &str, expected: &str| {
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some(turn)
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains(expected))
        })
    };
    let opened_meta = |id: &str| {
        let path = h
            .storage
            .agent_dir(&AgentId::from(id))
            .unwrap()
            .join("session-meta.json");
        serde_json::from_slice::<Value>(&std::fs::read(&path).unwrap()).unwrap()
    };

    for (label, meta, expected_new, expected_load) in cases {
        let id = format!("explicit-{label}");
        let agent = AgentId::from(id.as_str());

        // 1. Fresh start (`load_recorded_session: Some(false)`).
        let mut fresh = launch(&id);
        fresh.load_recorded_session = Some(false);
        fresh.session_meta = meta
            .as_ref()
            .map(|m| intent_core::node_link::LaunchSessionMeta {
                new: m.new.clone(),
                load: None,
            });
        h.runner.launch(fresh).await;
        h.runner
            .prompt(&agent, format!("{label}-t1"), text("remember mangoes"))
            .await;
        wait_for(
            &h.runner,
            "fresh turn",
            turn_ended(&id, &format!("{label}-t1")),
        )
        .await;
        assert_eq!(opened_meta(&id), expected_new, "{label} fresh meta");
        tokio::time::timeout(wait(), h.runner.stop(&agent).wait())
            .await
            .unwrap();

        // 2. Same-machine relaunch (`load_recorded_session: Some(true), resumed_from_disk: false`).
        let mut relaunch = launch(&id);
        relaunch.load_recorded_session = Some(true);
        relaunch.resumed_from_disk = false;
        relaunch.session_meta = meta.clone();
        h.runner.launch(relaunch).await;
        h.runner
            .prompt(&agent, format!("{label}-t2a"), text("hello"))
            .await;
        let all = wait_for(
            &h.runner,
            "relaunch notice turn",
            turn_ended(&id, &format!("{label}-t2a")),
        )
        .await;
        assert!(
            !said(&all, &format!("{label}-t2a"), "from its disk"),
            "{label} same-machine relaunch must not emit disk-resume notice"
        );
        h.runner
            .prompt(&agent, format!("{label}-t2b"), text("recall mangoes"))
            .await;
        let all = wait_for(
            &h.runner,
            "relaunch recall turn",
            turn_ended(&id, &format!("{label}-t2b")),
        )
        .await;
        assert!(
            said(&all, &format!("{label}-t2b"), "recall mangoes: yes"),
            "{label} same-machine relaunch must reload recorded session: {all:#?}"
        );
        assert_eq!(opened_meta(&id), expected_load, "{label} relaunch meta");
        tokio::time::timeout(wait(), h.runner.stop(&agent).wait())
            .await
            .unwrap();

        // 3. Disk resume (`load_recorded_session: Some(true), resumed_from_disk: true`).
        let mut disk = launch(&id);
        disk.load_recorded_session = Some(true);
        disk.resumed_from_disk = true;
        disk.session_meta = meta.clone();
        h.runner.launch(disk).await;
        h.runner
            .prompt(&agent, format!("{label}-t3a"), text("hello"))
            .await;
        let all = wait_for(
            &h.runner,
            "disk resume notice turn",
            turn_ended(&id, &format!("{label}-t3a")),
        )
        .await;
        assert!(
            said(&all, &format!("{label}-t3a"), "from its disk"),
            "{label} disk resume must emit disk-resume notice"
        );
        h.runner
            .prompt(&agent, format!("{label}-t3b"), text("recall mangoes"))
            .await;
        let all = wait_for(
            &h.runner,
            "disk resume recall turn",
            turn_ended(&id, &format!("{label}-t3b")),
        )
        .await;
        assert!(
            said(&all, &format!("{label}-t3b"), "recall mangoes: yes"),
            "{label} disk resume must reload recorded session: {all:#?}"
        );
        assert_eq!(opened_meta(&id), expected_load, "{label} disk resume meta");
        tokio::time::timeout(wait(), h.runner.stop(&agent).wait())
            .await
            .unwrap();

        // 4. Explicit fresh start (`load_recorded_session: Some(false)`) even
        // while a recorded session exists on disk must NOT reload it.
        let mut forced_fresh = launch(&id);
        forced_fresh.load_recorded_session = Some(false);
        forced_fresh.resumed_from_disk = false;
        forced_fresh.session_meta = meta.clone();
        h.runner.launch(forced_fresh).await;
        h.runner
            .prompt(&agent, format!("{label}-t4"), text("recall mangoes"))
            .await;
        let all = wait_for(
            &h.runner,
            "forced fresh turn",
            turn_ended(&id, &format!("{label}-t4")),
        )
        .await;
        assert!(
            said(&all, &format!("{label}-t4"), "recall mangoes: no"),
            "{label} explicit fresh launch must skip recorded session: {all:#?}"
        );
        assert_eq!(opened_meta(&id), expected_new, "{label} forced fresh meta");
        tokio::time::timeout(wait(), h.runner.stop(&agent).wait())
            .await
            .unwrap();
    }
}

/// Older head daemons omit `load_recorded_session` (`None`): disk resumes still
/// reload for both Claude and non-Claude providers, same-node relaunches reload
/// for non-Claude providers and Claude launches carrying `session_meta.load`,
/// and pre-restart-recovery Claude launches carrying `systemPrompt` without
/// `session_meta.load` start fresh rather than dropping the system prompt.
#[tokio::test]
async fn node_runner_legacy_launch_fallback_covers_claude_and_non_claude() {
    let sessions = tempfile::tempdir().unwrap();
    let dir = sessions.path().to_string_lossy().into_owned();
    let Some(h) = harness(1, &["--sessions", &dir]) else {
        return;
    };
    let obj = |v: Value| match v {
        Value::Object(map) => map,
        _ => unreachable!(),
    };
    let said = |all: &[JournalRecord], turn: &str, expected: &str| {
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some(turn)
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains(expected))
        })
    };

    // Codex-like older head launch (`sessionTitle` only, `load: None`):
    // reloads on both same-node relaunch and disk resume.
    let codex_id = "legacy-codex";
    let codex_agent = AgentId::from(codex_id);
    let codex_meta = Some(intent_core::node_link::LaunchSessionMeta {
        new: Some(obj(json!({ "sessionTitle": "Legacy Codex" }))),
        load: None,
    });
    let mut first = launch(codex_id);
    first.session_meta = codex_meta.clone();
    h.runner.launch(first).await;
    h.runner
        .prompt(&codex_agent, "c1".into(), text("remember figs"))
        .await;
    wait_for(&h.runner, "codex first", turn_ended(codex_id, "c1")).await;
    tokio::time::timeout(wait(), h.runner.stop(&codex_agent).wait())
        .await
        .unwrap();

    let mut same_node = launch(codex_id);
    same_node.session_meta = codex_meta.clone();
    h.runner.launch(same_node).await;
    h.runner
        .prompt(&codex_agent, "c2".into(), text("recall figs"))
        .await;
    let all = wait_for(&h.runner, "codex relaunch", turn_ended(codex_id, "c2")).await;
    assert!(said(&all, "c2", "recall figs: yes"), "{all:#?}");
    tokio::time::timeout(wait(), h.runner.stop(&codex_agent).wait())
        .await
        .unwrap();

    let mut disk_resume = launch(codex_id);
    disk_resume.resumed_from_disk = true;
    disk_resume.session_meta = codex_meta;
    h.runner.launch(disk_resume).await;
    h.runner
        .prompt(&codex_agent, "c3".into(), text("recall figs"))
        .await;
    let all = wait_for(&h.runner, "codex disk", turn_ended(codex_id, "c3")).await;
    assert!(said(&all, "c3", "recall figs: yes"), "{all:#?}");
    tokio::time::timeout(wait(), h.runner.stop(&codex_agent).wait())
        .await
        .unwrap();

    // Claude-like older head launch:
    // - with `meta.load: Some(...)`, same-node relaunch reloads;
    // - without `meta.load` (pre-restart-recovery head) and `!resumed_from_disk`,
    //   starts fresh rather than dropping `systemPrompt`.
    let claude_id = "legacy-claude";
    let claude_agent = AgentId::from(claude_id);
    let claude_new = obj(json!({ "systemPrompt": "LEGACY-PROMPT" }));
    let claude_load = obj(json!({ "systemPrompt": "LEGACY-PROMPT", "loaded": true }));
    let mut first = launch(claude_id);
    first.session_meta = Some(intent_core::node_link::LaunchSessionMeta {
        new: Some(claude_new.clone()),
        load: None,
    });
    h.runner.launch(first).await;
    h.runner
        .prompt(&claude_agent, "l1".into(), text("remember plums"))
        .await;
    wait_for(&h.runner, "claude first", turn_ended(claude_id, "l1")).await;
    tokio::time::timeout(wait(), h.runner.stop(&claude_agent).wait())
        .await
        .unwrap();

    let mut with_load = launch(claude_id);
    with_load.session_meta = Some(intent_core::node_link::LaunchSessionMeta {
        new: Some(claude_new.clone()),
        load: Some(claude_load),
    });
    h.runner.launch(with_load).await;
    h.runner
        .prompt(&claude_agent, "l2".into(), text("recall plums"))
        .await;
    let all = wait_for(&h.runner, "claude with load", turn_ended(claude_id, "l2")).await;
    assert!(said(&all, "l2", "recall plums: yes"), "{all:#?}");
    tokio::time::timeout(wait(), h.runner.stop(&claude_agent).wait())
        .await
        .unwrap();

    let mut without_load = launch(claude_id);
    without_load.session_meta = Some(intent_core::node_link::LaunchSessionMeta {
        new: Some(claude_new),
        load: None,
    });
    h.runner.launch(without_load).await;
    h.runner
        .prompt(&claude_agent, "l3".into(), text("recall plums"))
        .await;
    let all = wait_for(&h.runner, "claude no load", turn_ended(claude_id, "l3")).await;
    assert!(
        said(&all, "l3", "recall plums: no"),
        "pre-restart-recovery launch with systemPrompt and load: None must start fresh: {all:#?}"
    );
    tokio::time::timeout(wait(), h.runner.stop(&claude_agent).wait())
        .await
        .unwrap();
}

/// intent-hq/intent#10942 + #10944: node-side worker state mirrors
/// `Projection::ingest` invariants (session check, trimmed taskType, Codex
/// shell-only, bounded seen tombstones so duplicate/post-terminal spawns never
/// resurrect ended tasks) and `stop_worker` rejects unknown agents or stale
/// generations.
#[tokio::test]
async fn node_runner_worker_state_tracks_running_tasks_and_rejects_stale_stop() {
    let frame = |session_id: Option<&str>, update: Value, received_at_ms: u64| {
        intent_acp::workers::WorkerFrame {
            session_id: session_id.map(str::to_owned),
            update,
            received_at_ms,
        }
    };
    let mut state = AgentWorkerState::default();
    state.begin(
        "claude-code".into(),
        WorkerSessionInfo {
            connection_generation: "gen-1".into(),
            acp_session_id: "sess-1".into(),
            adapter_name: Some("@agentclientprotocol/claude-agent-acp".into()),
            adapter_version: Some("0.95.0".into()),
            negotiated: true,
        },
        Weak::new(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    assert!(state.running.is_empty());

    // Mismatched or missing sessionId is ignored.
    state.note_frame(&frame(
        Some("other-sess"),
        serde_json::json!({
            "sessionUpdate": "async_task_spawned",
            "asyncTaskId": "wrong-sess",
            "taskType": "shell",
        }),
        100,
    ));
    assert!(state.running.is_empty());

    // Subagent and whitespace-only taskTypes never count as background workers.
    state.note_frame(&frame(
        Some("sess-1"),
        serde_json::json!({
            "sessionUpdate": "async_task_spawned",
            "asyncTaskId": "sub-1",
            "taskType": "agent",
        }),
        110,
    ));
    state.note_frame(&frame(
        Some("sess-1"),
        serde_json::json!({
            "sessionUpdate": "async_task_spawned",
            "asyncTaskId": "blank-1",
            "taskType": "   ",
        }),
        120,
    ));
    assert!(state.running.is_empty());

    state.note_frame(&frame(
        Some("sess-1"),
        serde_json::json!({
            "sessionUpdate": "async_task_spawned",
            "asyncTaskId": "bg-1",
            "taskType": " shell ",
        }),
        200,
    ));
    assert_eq!(state.running.len(), 1);
    assert_eq!(state.running[0].async_task_id, "bg-1");

    state.note_frame(&frame(
        Some("sess-1"),
        serde_json::json!({
            "sessionUpdate": "async_task_state_update",
            "asyncTaskId": "bg-1",
            "state": "completed",
        }),
        300,
    ));
    assert!(state.running.is_empty());

    // Duplicate/reordered spawn after terminal update must NOT resurrect bg-1.
    state.note_frame(&frame(
        Some("sess-1"),
        serde_json::json!({
            "sessionUpdate": "async_task_spawned",
            "asyncTaskId": "bg-1",
            "taskType": "shell",
        }),
        350,
    ));
    assert!(
        state.running.is_empty(),
        "tombstoned task must not be resurrected by duplicate spawn"
    );

    // Codex accepts only `shell` tasks.
    state.begin(
        "codex".into(),
        WorkerSessionInfo {
            connection_generation: "gen-2".into(),
            acp_session_id: "sess-2".into(),
            adapter_name: None,
            adapter_version: None,
            negotiated: true,
        },
        Weak::new(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    state.note_frame(&frame(
        Some("sess-2"),
        serde_json::json!({
            "sessionUpdate": "async_task_spawned",
            "asyncTaskId": "codex-mon",
            "taskType": "monitor",
        }),
        400,
    ));
    assert!(state.running.is_empty());
    state.note_frame(&frame(
        Some("sess-2"),
        serde_json::json!({
            "sessionUpdate": "async_task_spawned",
            "asyncTaskId": "codex-sh",
            "taskType": "shell",
        }),
        410,
    ));
    assert_eq!(state.running.len(), 1);
    state.clear();
    assert!(state.running.is_empty());

    let Some(h) = harness(1, &[]) else { return };
    let request_id = intent_core::node_link::LinkId::new_v4();
    let reply = h
        .runner
        .stop_worker(WorkerStop {
            request_id,
            agent_id: AgentId::from("missing"),
            connection_generation: "gen-1".into(),
            session_id: "sess-1".into(),
            async_task_id: "bg-1".into(),
        })
        .await;
    assert_eq!(reply.request_id, request_id);
    assert!(!reply.stopped);
    assert!(reply.error.is_some());
}

/// intent-hq/intent#10944: when a restarted backend connects with a new
/// `headSession` after earlier `WorkerSession`/`WorkerEvent` records were
/// already acknowledged, `adopt_head` reports restart and `reemit_agent_workers`
/// appends `WorkerSession` plus only still-running `async_task_spawned` frames
/// after the acked cursor so the new backend restores its projection.
#[tokio::test]
async fn reemit_agent_workers_restores_surviving_worker_state_after_backend_restart() {
    let Some(h) = harness(1, &[]) else { return };
    let id = "surviving-worker-agent";
    let agent_id = AgentId::from(id);
    assert!(h.runner.adopt_head(Some("backend-boot-1"), &[]));
    assert!(!h.runner.adopt_head(Some("backend-boot-1"), &[]));

    h.runner.launch(launch(id)).await;
    wait_for(&h.runner, "started", |r| {
        r.agent_id().is_some_and(|a| a.0 == id) && matches!(r.body, JournalBody::Started { .. })
    })
    .await;

    // Populate live worker state on the surviving agent: one finished task and
    // one still-running task.
    {
        let state = lock(&h.runner.inner.state);
        let agent = state.agents.get(&agent_id).expect("live agent");
        let mut w = lock(&agent.workers);
        w.begin(
            "claude-code".into(),
            WorkerSessionInfo {
                connection_generation: "gen-survive".into(),
                acp_session_id: "sess-survive".into(),
                adapter_name: Some("@agentclientprotocol/claude-agent-acp".into()),
                adapter_version: Some("0.95.0".into()),
                negotiated: true,
            },
            Weak::new(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        w.note_frame(&intent_acp::workers::WorkerFrame {
            session_id: Some("sess-survive".into()),
            update: serde_json::json!({
                "sessionUpdate": "async_task_spawned",
                "asyncTaskId": "bg-done",
                "taskType": "shell",
                "name": "finished cmd",
                "canStop": true,
            }),
            received_at_ms: 1000,
        });
        w.note_frame(&intent_acp::workers::WorkerFrame {
            session_id: Some("sess-survive".into()),
            update: serde_json::json!({
                "sessionUpdate": "async_task_state_update",
                "asyncTaskId": "bg-done",
                "state": "completed",
            }),
            received_at_ms: 1500,
        });
        w.note_frame(&intent_acp::workers::WorkerFrame {
            session_id: Some("sess-survive".into()),
            update: serde_json::json!({
                "sessionUpdate": "async_task_spawned",
                "asyncTaskId": "bg-live",
                "taskType": "shell",
                "name": "cargo test",
                "canStop": true,
            }),
            received_at_ms: 2000,
        });
    }

    // Record and acknowledge the original WorkerSession before the backend
    // restarts so the journal cursor sits past it.
    let orig_record = h
        .runner
        .append(JournalEntry {
            owner: agent_id.clone().into(),
            workspace_id: WorkspaceId::from("ws-1"),
            turn_id: None,
            recorded_at: intent_core::now_iso(),
            body: JournalBody::WorkerSession {
                connection_generation: "gen-survive".into(),
                acp_session_id: "sess-survive".into(),
                adapter_name: Some("@agentclientprotocol/claude-agent-acp".into()),
                adapter_version: Some("0.95.0".into()),
                negotiated: true,
            },
        })
        .await
        .expect("append initial worker session");
    let orig_seq = orig_record.seq;
    h.runner
        .with_journal(move |journal| journal.acknowledge(orig_seq))
        .await
        .expect("acknowledge initial worker session");
    assert!(
        h.runner
            .with_journal(move |journal| journal.records_after(orig_seq))
            .await
            .expect("records after ack")
            .is_empty(),
        "nothing pending before backend restart"
    );

    // Simulate backend restart with a new head_session claiming the surviving
    // remote agent at cursor `orig_seq`.
    assert!(h
        .runner
        .adopt_head(Some("backend-boot-2"), std::slice::from_ref(&agent_id)));
    h.runner.reemit_agent_workers().await;

    let replayed = h
        .runner
        .with_journal(move |journal| journal.records_after(orig_seq))
        .await
        .expect("records after restart re-emit");
    assert_eq!(
        replayed.len(),
        2,
        "must re-emit WorkerSession + only live bg-live spawn after acked cursor: {replayed:?}"
    );
    assert!(matches!(
        &replayed[0].body,
        JournalBody::WorkerSession {
            connection_generation,
            acp_session_id,
            negotiated: true,
            ..
        } if connection_generation == "gen-survive" && acp_session_id == "sess-survive"
    ));
    assert!(matches!(
        &replayed[1].body,
        JournalBody::WorkerEvent {
            connection_generation,
            session_id: Some(sess),
            update,
            received_at_ms: 2000,
        } if connection_generation == "gen-survive"
            && sess == "sess-survive"
            && update["asyncTaskId"] == "bg-live"
    ));
    let _ = h.runner.stop(&agent_id).wait().await;
}

/// Idle cleanup of a per-agent checkout: skips active or recent checkouts,
/// pushes when online (skipping on push failure), purges when idle and
/// preserves `provider-session.json` + writes `idle-purged`. On resume, the
/// checkout is recreated, setup runs again, and the agent's first turn gets a
/// notice (surviving a pre-prompt stop, cleared once delivered).
#[tokio::test]
async fn idle_purge_recreates_agent_checkout_runs_setup_and_notifies_first_turn() {
    let sessions = tempfile::tempdir().unwrap();
    let sessions_dir = sessions.path().to_string_lossy().into_owned();
    let Some(h) = harness(2, &["--sessions", &sessions_dir]) else {
        return;
    };
    let agent_id = AgentId::from("idle-agent-1");
    let setup_marker = "setup-ran-count";
    let setup_cmd = intent_core::node_link::SetupCommand {
        script: format!("printf '+' >> {setup_marker}"),
        timeout_secs: Some(30),
        branch_name: "main".into(),
        source_branch: "main".into(),
    };
    let make_launch = |load_recorded: bool| {
        let mut cmd = launch(&agent_id.0);
        cmd.load_recorded_session = Some(load_recorded);
        cmd.checkout = Some(intent_core::node_link::PreparedCheckout {
            submodules: Vec::new(),
            setup: Some(setup_cmd.clone()),
        });
        cmd
    };
    let echoed = |all: &[JournalRecord], turn: &str, expected: &str| {
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some(turn)
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains(expected))
        })
    };

    // 1. Initial launch + turn: checkout created and setup runs once.
    h.runner.launch(make_launch(false)).await;
    h.runner
        .prompt(&agent_id, "t1".into(), text("remember cedar"))
        .await;
    let all = wait_for(&h.runner, "t1", turn_ended(&agent_id.0, "t1")).await;
    assert!(!echoed(&all, "t1", "automatically purged"), "{all:#?}");
    let worktree = h.checkouts.existing(&agent_id).expect("checkout exists");
    assert_eq!(
        std::fs::read_to_string(worktree.join(setup_marker)).unwrap(),
        "+"
    );

    // 2. While running, even an old `last-used` must NOT be purged.
    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let cutoff = old + std::time::Duration::from_secs(86_400);
    h.checkouts.touch_agent(&agent_id, old);
    let report = h
        .runner
        .purge_idle_agents(cutoff, "2026-12-10T00:00:00Z")
        .await;
    assert_eq!(report.purged_agents, 0, "running agent must be skipped");
    assert!(h.checkouts.existing(&agent_id).is_some());

    // 3. Stop the agent; `last-used` was refreshed on exit so recent checkout is kept.
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();
    let recent_report = h
        .runner
        .purge_idle_agents(cutoff, "2026-12-10T00:00:00Z")
        .await;
    assert_eq!(recent_report.purged_agents, 0, "recently exited agent kept");

    // 4. Backdate `last-used` past cutoff. Simulate online link with failing push -> skip.
    let link_dir = tempfile::tempdir().unwrap();
    let (link, _dialed, _served) = crate::executor::test_link::bound_link(link_dir.path()).await;
    h.runner.head_link().set(link);
    h.checkouts.touch_agent(&agent_id, old);
    h.checkouts
        .fail_pushes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let failed_push = h
        .runner
        .purge_idle_agents(cutoff, "2026-12-10T00:00:00Z")
        .await;
    assert_eq!(failed_push.purged_agents, 0);
    assert_eq!(failed_push.skipped_push_failed, 1);
    assert!(h.checkouts.existing(&agent_id).is_some());

    // 5. Allow pushes -> online safety push succeeds, checkout is purged,
    //    `provider-session.json` is kept and `idle-purged` marker is written.
    h.checkouts
        .fail_pushes
        .store(false, std::sync::atomic::Ordering::SeqCst);
    h.checkouts.pushes.lock().unwrap().clear();
    let purged = h
        .runner
        .purge_idle_agents(cutoff, "2026-12-10T00:00:00Z")
        .await;
    assert_eq!(purged.purged_agents, 1);
    assert_eq!(purged.skipped_push_failed, 0);
    assert_eq!(
        h.checkouts.pushes.lock().unwrap().as_slice(),
        std::slice::from_ref(&agent_id),
        "online purge must push safety backup first"
    );
    assert!(h.checkouts.existing(&agent_id).is_none());
    assert!(h.checkouts.has_agent_idle_purge(&agent_id));
    assert!(
        h.checkouts.provider_session(&agent_id).is_some(),
        "provider-session.json must be preserved across idle purge"
    );

    // 6. Relaunch and stop BEFORE any prompt: checkout recreates & setup re-runs,
    //    and `idle-purged` marker survives until a prompt actually receives the notice.
    h.runner.launch(make_launch(true)).await;
    let mut appended = h.runner.appended();
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        let all = records(&h.runner).await;
        if all
            .iter()
            .filter(|r| matches!(r.body, JournalBody::Started { .. }))
            .count()
            >= 2
        {
            break;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            tokio::time::timeout(remaining, appended.changed())
                .await
                .is_ok(),
            "timed out waiting for started after purge; journal: {all:#?}"
        );
    }
    let recreated = h.checkouts.existing(&agent_id).expect("checkout recreated");
    assert_eq!(
        std::fs::read_to_string(recreated.join(setup_marker)).unwrap(),
        "+",
        "setup script must run again on recreated checkout"
    );
    assert!(
        h.checkouts.has_agent_idle_purge(&agent_id),
        "marker must stay until first prompt consumes the notice"
    );
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();

    // 7. Relaunch and send a prompt: provider receives the purge-and-recreate notice
    //    (including setup re-run) on its first turn, and a follow-up recall turn
    //    proves the preserved provider session reloaded; marker clears on t2.
    h.runner.launch(make_launch(true)).await;
    h.runner
        .prompt(&agent_id, "t2".into(), text("hello after purge"))
        .await;
    let all = wait_for(&h.runner, "t2", turn_ended(&agent_id.0, "t2")).await;
    assert!(
        echoed(
            &all,
            "t2",
            "automatically purged after being idle and has been recreated"
        ),
        "resuming agent must get idle-purge notice: {all:#?}"
    );
    assert!(
        echoed(&all, "t2", "The workspace setup script ran again here"),
        "notice must mention setup re-run: {all:#?}"
    );
    assert!(
        !h.checkouts.has_agent_idle_purge(&agent_id),
        "marker must clear once delivered"
    );
    h.runner
        .prompt(&agent_id, "t2b".into(), text("recall cedar"))
        .await;
    let all = wait_for(&h.runner, "t2b", turn_ended(&agent_id.0, "t2b")).await;
    assert!(
        echoed(&all, "t2b", "recall cedar: yes"),
        "preserved provider session should reload: {all:#?}"
    );
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();

    // 8. Subsequent relaunch while checkout is intact must NOT repeat the notice.
    h.runner.launch(make_launch(true)).await;
    h.runner
        .prompt(&agent_id, "t3".into(), text("hello again"))
        .await;
    let all = wait_for(&h.runner, "t3", turn_ended(&agent_id.0, "t3")).await;
    assert!(
        !echoed(&all, "t3", "automatically purged"),
        "subsequent relaunch must not repeat purge notice: {all:#?}"
    );
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();
}

/// Idle cleanup of a workspace home: skips homes with running agents or active
/// home calls, purges idle homes (keeping the lease), recreates and re-runs
/// setup on `home_open`, notifies resuming agents once, and does not notify
/// brand-new agents created after the recreation.
#[tokio::test]
async fn idle_purge_recreates_workspace_home_and_notifies_resuming_agents_only() {
    let Some(h) = harness(2, &[]) else { return };
    let ws = WorkspaceId::from("ws-home-idle");
    let home_id = intent_core::HomeId::from("home-idle-test");
    let home_ref = intent_core::node_link::HomeRef {
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
    };
    let setup_marker = "home-setup-ran";
    let make_open = || intent_core::node_link::HomeOpen {
        request_id: intent_core::node_link::LinkId::new_v4(),
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
        base_commit: "0".repeat(40),
        repo_key: "repo".into(),
        checkout: intent_core::node_link::PreparedCheckout {
            submodules: Vec::new(),
            setup: Some(intent_core::node_link::SetupCommand {
                script: format!("printf '+' >> {setup_marker}"),
                timeout_secs: Some(30),
                branch_name: "main".into(),
                source_branch: "main".into(),
            }),
        },
        restore: None,
    };
    let make_home_launch = |id: &str, load_recorded: bool| {
        let mut cmd = launch(id);
        cmd.workspace_id = ws.clone();
        cmd.checkout_of = Some(intent_core::node_link::CheckoutOf::Home(home_ref.clone()));
        cmd.load_recorded_session = Some(load_recorded);
        cmd
    };
    let echoed = |all: &[JournalRecord], turn: &str, expected: &str| {
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some(turn)
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains(expected))
        })
    };

    // 1. Open home and run a first agent inside it.
    let opened = h.runner.home_open(make_open()).await;
    assert_eq!(
        opened.outcome,
        intent_core::node_link::HomeOpenOutcome::Ready
    );
    wait_for_home_setup_done(&h.runner, &ws, &home_id).await;

    let resuming_agent = AgentId::from("home-agent-1");
    h.runner
        .launch(make_home_launch(&resuming_agent.0, false))
        .await;
    h.runner
        .prompt(&resuming_agent, "t1".into(), text("hi"))
        .await;
    wait_for(&h.runner, "t1", turn_ended(&resuming_agent.0, "t1")).await;

    // 2. Active agent blocks idle home purge.
    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let cutoff = old + std::time::Duration::from_secs(86_400);
    h.checkouts.touch_home(&home_id, old);
    let blocked = h
        .runner
        .purge_idle_homes(cutoff, "2026-12-10T00:00:00Z")
        .await;
    assert_eq!(blocked.purged_homes, 0, "busy home with live agent kept");

    tokio::time::timeout(wait(), h.runner.stop(&resuming_agent).wait())
        .await
        .unwrap();

    // 3. In-flight home call also blocks idle home purge.
    h.checkouts.touch_home(&home_id, old);
    let call_id = intent_core::node_link::LinkId::new_v4();
    let _rx = h
        .runner
        .begin_home_call(call_id, home_id.clone(), NodeCounter(1))
        .expect("register home call");
    let blocked_call = h
        .runner
        .purge_idle_homes(cutoff, "2026-12-10T00:00:00Z")
        .await;
    assert_eq!(
        blocked_call.purged_homes, 0,
        "in-flight home call blocks purge"
    );
    lock(&h.runner.inner.home_calls).remove(&call_id);

    // 4. Offline idle purge removes the home checkout and writes `idle-purged`.
    let purged = h
        .runner
        .purge_idle_homes(cutoff, "2026-12-10T00:00:00Z")
        .await;
    assert_eq!(purged.purged_homes, 1);
    assert!(h.checkouts.existing_home(&home_id).is_none());
    assert!(h.checkouts.read_home_idle_purge(&home_id).is_some());

    // 5. Reopen home -> recreates checkout, re-runs setup, records recreation event.
    let reopened = h.runner.home_open(make_open()).await;
    assert_eq!(
        reopened.outcome,
        intent_core::node_link::HomeOpenOutcome::Ready
    );
    wait_for_home_setup_done(&h.runner, &ws, &home_id).await;
    let all = records(&h.runner).await;
    assert_eq!(
        all.iter()
            .filter(|r| matches!(r.body, JournalBody::SetupFinished { .. }))
            .count(),
        2,
        "reopened home must journal a second setupFinished; journal: {all:#?}"
    );
    let wt = h.checkouts.existing_home(&home_id).expect("home recreated");
    assert_eq!(std::fs::read_to_string(wt.join(setup_marker)).unwrap(), "+");
    assert!(h.checkouts.read_home_idle_purge(&home_id).is_none());
    assert!(h.checkouts.home_recreated_from_purge(&home_id).is_some());

    // 6. Resuming agent gets the notice (with setup re-run) on its first turn.
    h.runner
        .launch(make_home_launch(&resuming_agent.0, true))
        .await;
    h.runner
        .prompt(&resuming_agent, "t2".into(), text("resume"))
        .await;
    let all = wait_for(&h.runner, "t2", turn_ended(&resuming_agent.0, "t2")).await;
    assert!(
        echoed(
            &all,
            "t2",
            "automatically purged after being idle and has been recreated"
        ),
        "resuming home agent must receive purge notice: {all:#?}"
    );
    assert!(
        echoed(&all, "t2", "The workspace setup script ran again here"),
        "home agent notice must mention setup re-run: {all:#?}"
    );
    tokio::time::timeout(wait(), h.runner.stop(&resuming_agent).wait())
        .await
        .unwrap();

    // 7. Brand-new agent created after recreation must NOT get the purge notice.
    let fresh_agent = AgentId::from("home-agent-new");
    h.runner
        .launch(make_home_launch(&fresh_agent.0, false))
        .await;
    h.runner
        .prompt(&fresh_agent, "t3".into(), text("new agent"))
        .await;
    let all = wait_for(&h.runner, "t3", turn_ended(&fresh_agent.0, "t3")).await;
    assert!(
        !echoed(&all, "t3", "automatically purged"),
        "brand-new agent in recreated home must not get purge notice: {all:#?}"
    );
    tokio::time::timeout(wait(), h.runner.stop(&fresh_agent).wait())
        .await
        .unwrap();
}

/// Regression: `purge_idle_homes` must hold `home_opens` until the checkout
/// is deleted on disk so a concurrent `home_open` cannot reopen the old
/// checkout and have it deleted out from under it; also verifies `home_push`
/// succeeds cleanly on an idle-purged leased home.
#[tokio::test]
async fn idle_home_purge_holds_home_opens_and_home_push_handles_purged_home() {
    let Some(h) = harness(1, &[]) else { return };
    let ws = WorkspaceId::from("ws-home-race");
    let home_id = intent_core::HomeId::from("home-race-1");
    let make_open = || intent_core::node_link::HomeOpen {
        request_id: intent_core::node_link::LinkId::new_v4(),
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
        base_commit: "0".repeat(40),
        repo_key: "repo".into(),
        checkout: intent_core::node_link::PreparedCheckout {
            submodules: Vec::new(),
            setup: None,
        },
        restore: None,
    };

    let opened = h.runner.home_open(make_open()).await;
    assert_eq!(
        opened.outcome,
        intent_core::node_link::HomeOpenOutcome::Ready
    );
    wait_for_home_setup_done(&h.runner, &ws, &home_id).await;

    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let cutoff = old + std::time::Duration::from_secs(86_400);
    h.checkouts.touch_home(&home_id, old);

    // Pause `purge_idle_homes` right after removing from `homes.open` and
    // before deleting the checkout on disk.
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_home_purge.lock().unwrap() = Some((entered_tx, release_rx));

    let runner_for_purge = h.runner.clone();
    let purge_task = tokio::spawn(async move {
        runner_for_purge
            .purge_idle_homes(cutoff, "2026-12-10T00:00:00Z")
            .await
    });
    tokio::time::timeout(wait(), entered_rx)
        .await
        .expect("purge_idle_homes reached pause point")
        .unwrap();

    // Concurrent `home_open` must block on `home_opens` while purge is paused.
    let runner_for_open = h.runner.clone();
    let open_frame = make_open();
    let mut open_task = tokio::spawn(async move { runner_for_open.home_open(open_frame).await });
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(80)),
            &mut open_task,
        )
        .await
        .is_err(),
        "home_open must wait until disk purge completes"
    );

    // Release purge -> purge finishes first, then `home_open` recreates the
    // checkout cleanly without losing its directory on disk.
    release_tx.send(()).unwrap();
    let report = tokio::time::timeout(wait(), purge_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.purged_homes, 1);

    let reopened = tokio::time::timeout(wait(), open_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        reopened.outcome,
        intent_core::node_link::HomeOpenOutcome::Ready
    );
    let worktree = h
        .checkouts
        .existing_home(&home_id)
        .expect("recreated checkout must remain intact on disk");
    assert!(worktree.is_dir());
    assert!(
        h.checkouts.home_recreated_from_purge(&home_id).is_some(),
        "home_open after purge must record recreation event"
    );

    // Wait for setup to settle, backdate and purge again, then verify
    // `home_push` succeeds on the idle-purged leased home without failing with
    // `node-home-unknown`, while an unleased/other-workspace home still fails.
    wait_for_home_setup_done(&h.runner, &ws, &home_id).await;
    let all = records(&h.runner).await;
    assert_eq!(
        all.iter()
            .filter(|r| matches!(r.body, JournalBody::SetupFinished { .. }))
            .count(),
        2,
        "reopened home must journal a second setupFinished; journal: {all:#?}"
    );
    h.checkouts.touch_home(&home_id, old);
    let purged_again = h
        .runner
        .purge_idle_homes(cutoff, "2026-12-10T01:00:00Z")
        .await;
    assert_eq!(purged_again.purged_homes, 1);
    assert!(h.checkouts.existing_home(&home_id).is_none());

    let push_reply = h
        .runner
        .home_push(intent_core::node_link::HomePush {
            request_id: intent_core::node_link::LinkId::new_v4(),
            workspace_id: ws.clone(),
            home_id: home_id.clone(),
        })
        .await;
    assert_eq!(
        push_reply.outcome,
        intent_core::node_link::HomePushOutcome::Pushed,
        "home_push on idle-purged leased home should succeed: {push_reply:?}"
    );
    assert!(
        h.checkouts.existing_home(&home_id).is_none(),
        "home_push on idle-purged home should not unnecessarily reopen it"
    );

    let wrong_ws_push = h
        .runner
        .home_push(intent_core::node_link::HomePush {
            request_id: intent_core::node_link::LinkId::new_v4(),
            workspace_id: WorkspaceId::from("other-ws"),
            home_id: home_id.clone(),
        })
        .await;
    assert_eq!(
        wrong_ws_push.outcome,
        intent_core::node_link::HomePushOutcome::Failed
    );
}

/// Regression: `sweep_checkouts` must wait while `purge_idle_agents` holds
/// `state.sweeping` for the same agent instead of overlapping and clearing
/// `state.sweeping` prematurely.
#[tokio::test]
async fn idle_agent_purge_and_bind_sweep_do_not_overlap_on_sweeping() {
    let Some(h) = harness(1, &[]) else { return };
    let agent_id = AgentId::from("sweep-race-agent");
    h.runner.launch(launch(&agent_id.0)).await;
    h.runner.prompt(&agent_id, "t1".into(), text("hi")).await;
    wait_for(&h.runner, "t1", turn_ended(&agent_id.0, "t1")).await;
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();

    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let cutoff = old + std::time::Duration::from_secs(86_400);
    h.checkouts.touch_agent(&agent_id, old);
    let candidates = h.runner.sweep_candidates(&[]);
    assert_eq!(candidates, vec![agent_id.clone()]);

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *h.checkouts.hold_agent_purge.lock().unwrap() = Some((entered_tx, release_rx));

    let runner_for_purge = h.runner.clone();
    let purge_task = tokio::spawn(async move {
        runner_for_purge
            .purge_idle_agents(cutoff, "2026-12-10T00:00:00Z")
            .await
    });
    tokio::time::timeout(wait(), entered_rx)
        .await
        .expect("purge_idle_agents reached pause point")
        .unwrap();
    assert!(lock(&h.runner.inner.state).sweeping.contains(&agent_id));

    let runner_for_sweep = h.runner.clone();
    let mut sweep_task =
        tokio::spawn(async move { runner_for_sweep.sweep_checkouts(candidates).await });
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(80)),
            &mut sweep_task,
        )
        .await
        .is_err(),
        "sweep_checkouts must wait while purge_idle_agents holds state.sweeping"
    );
    assert!(
        lock(&h.runner.inner.state).sweeping.contains(&agent_id),
        "state.sweeping must remain held until purge_idle_agents finishes"
    );

    release_tx.send(()).unwrap();
    let report = tokio::time::timeout(wait(), purge_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.purged_agents, 1);
    let swept = tokio::time::timeout(wait(), sweep_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(swept, vec![agent_id.clone()]);
    assert!(!lock(&h.runner.inner.state).sweeping.contains(&agent_id));
}

/// Regression: acknowledging the idle-purge notice must happen only after
/// `intent_acp::session::prompt` succeeds, so a failed first turn preserves
/// the notice across both a subsequent resume and an in-session retry.
#[tokio::test]
async fn idle_purge_notice_survives_failed_first_prompt_for_resume_and_retry() {
    let Some(h) = harness(1, &[]) else { return };
    let agent_id = AgentId::from("fail-prompt-agent");
    let echoed = |all: &[JournalRecord], turn: &str, expected: &str| {
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some(turn)
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains(expected))
        })
    };

    h.runner.launch(launch(&agent_id.0)).await;
    h.runner
        .prompt(&agent_id, "t1".into(), text("initial"))
        .await;
    wait_for(&h.runner, "t1", turn_ended(&agent_id.0, "t1")).await;
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();

    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let cutoff = old + std::time::Duration::from_secs(86_400);
    h.checkouts.touch_agent(&agent_id, old);
    let purged = h
        .runner
        .purge_idle_agents(cutoff, "2026-12-10T00:00:00Z")
        .await;
    assert_eq!(purged.purged_agents, 1);
    assert!(h.checkouts.has_agent_idle_purge(&agent_id));

    // Relaunch and trigger a failed first turn (`@fail-turn` is an unknown directive).
    h.runner.launch(launch(&agent_id.0)).await;
    h.runner
        .prompt(&agent_id, "t2-fail".into(), text("@fail-turn"))
        .await;
    let all = wait_for(&h.runner, "t2-fail", turn_ended(&agent_id.0, "t2-fail")).await;
    assert!(
        all.iter().any(|r| {
            r.turn_id.as_deref() == Some("t2-fail")
                && matches!(
                    &r.body,
                    JournalBody::TurnEnded {
                        error: Some(err),
                        ..
                    } if err.contains("node-turn-failed")
                )
        }),
        "expected failed turn: {all:#?}"
    );
    assert!(
        h.checkouts.has_agent_idle_purge(&agent_id),
        "idle-purged marker must remain after a failed first prompt"
    );

    // Stop and resume: a failed turn in the resumed session also keeps the
    // marker, and a succeeding retry in the same session delivers the notice
    // and clears the marker.
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();
    h.runner.launch(launch(&agent_id.0)).await;
    h.runner
        .prompt(&agent_id, "t3-fail".into(), text("@fail-turn"))
        .await;
    wait_for(&h.runner, "t3-fail", turn_ended(&agent_id.0, "t3-fail")).await;
    assert!(
        h.checkouts.has_agent_idle_purge(&agent_id),
        "idle-purged marker must still remain after a second failed prompt"
    );

    h.runner
        .prompt(&agent_id, "t4-ok".into(), text("hello after failures"))
        .await;
    let all = wait_for(&h.runner, "t4-ok", turn_ended(&agent_id.0, "t4-ok")).await;
    assert!(
        echoed(
            &all,
            "t4-ok",
            "automatically purged after being idle and has been recreated"
        ),
        "notice must be delivered on the first succeeding prompt: {all:#?}"
    );
    assert!(
        !h.checkouts.has_agent_idle_purge(&agent_id),
        "idle-purged marker must clear once prompt delivery succeeds"
    );
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();
}

/// A steer request id is run once: a resend after a link drop waits for and
/// gets the first answer, and the ledger forgets the oldest ids past its
/// bound.
#[tokio::test]
async fn a_resent_steer_gets_the_first_answer_without_running_again() {
    let mut ledger = SteerLedger::default();
    let id = intent_core::node_link::LinkId::new_v4();
    let SteerClaim::First(first) = ledger.claim(id) else {
        panic!("a new request id runs");
    };
    let SteerClaim::Seen(mut resent) = ledger.claim(id) else {
        panic!("a resent request id never runs again");
    };
    let answer = SteerReply {
        request_id: id,
        injected: true,
        error: None,
    };
    let waiter = tokio::spawn(async move {
        resent
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|reply| reply.clone())
    });
    first.send_replace(Some(answer.clone()));
    assert_eq!(waiter.await.unwrap(), Some(answer));

    for _ in 0..REMEMBERED_STEERS {
        let _ = ledger.claim(intent_core::node_link::LinkId::new_v4());
    }
    assert!(
        matches!(ledger.claim(id), SteerClaim::First(_)),
        "the oldest id is forgotten past the bound"
    );
}

#[test]
fn steer_handoffs_arm_and_close_atomically() {
    let handoffs = Mutex::new(SteerHandoffs::default());
    let turn = watch::Sender::new(TurnState::default());
    // Idle: arming fails.
    assert!(lock(&handoffs).arm().is_none());

    // Already cancelled before enter: enter refuses to open the turn.
    turn.send_modify(|state| state.cancels = 1);
    assert!(SteerHandoffGuard::enter(&handoffs, &turn, 0).is_none());
    assert!(lock(&handoffs).active.is_none());

    let mut guard = SteerHandoffGuard::enter(&handoffs, &turn, 1).expect("uncancelled turn opens");
    let (tx1, fence1) = lock(&handoffs).arm().expect("open turn accepts handoff 1");
    let (tx2, fence2) = lock(&handoffs).arm().expect("open turn accepts handoff 2");
    assert!(!fence1.load(std::sync::atomic::Ordering::SeqCst));
    assert!(Arc::ptr_eq(&fence1, &fence2));
    tx1.send(Err(intent_acp::AcpError::Transport("first".into())))
        .unwrap();
    tx2.send(Err(intent_acp::AcpError::Transport("second".into())))
        .unwrap();

    // First two take_or_close calls pop handoffs and keep the turn open.
    assert!(guard.take_or_close().is_some());
    assert!(lock(&handoffs).active.is_some());
    assert!(guard.take_or_close().is_some());
    assert!(lock(&handoffs).active.is_some());

    // Revoking the cancel fence flips the shared fence and blocks further arms.
    lock(&handoffs).revoke_cancel_fence();
    assert!(fence1.load(std::sync::atomic::Ordering::SeqCst));
    assert!(lock(&handoffs).arm().is_none());

    // Queue empty: take_or_close atomically closes the turn so later arms fail.
    assert!(guard.take_or_close().is_none());
    assert!(lock(&handoffs).arm().is_none());

    // Dropping a guard mid-turn clears active and drains unread handoffs.
    {
        let _guard2 = SteerHandoffGuard::enter(&handoffs, &turn, 1).expect("second turn opens");
        let (_tx, _) = lock(&handoffs).arm().expect("second turn accepts handoff");
        assert_eq!(lock(&handoffs).queue.len(), 1);
    }
    assert!(lock(&handoffs).active.is_none());
    assert!(lock(&handoffs).queue.is_empty());
    assert!(lock(&handoffs).arm().is_none());
}

/// Antigravity (`agy acp`) does not advertise `_meta.steering.supported`, so
/// the runner reports `Steering { supported: true }` by provider rule, delivers
/// steers via concurrent `session/prompt` handoffs, chains multiple steers in
/// one turn, dedups resent `requestId`s, and refuses steers while idle.
#[tokio::test]
async fn antigravity_runner_steers_via_concurrent_prompt_and_chains_handoffs() {
    let Some(h) = tuned_harness(&["--concurrent-prompt-steering"], |cfg| {
        cfg.id = intent_acp::steering::ANTIGRAVITY_PROVIDER;
    }) else {
        return;
    };
    let agent_id = AgentId::from("agy-steer");
    h.runner.launch(launch(&agent_id.0)).await;
    // Wait until `agent.ready` is published (which happens after `Started` and
    // `record_provider_session`), so `reemit_agent_steering` always sees it.
    let mut ready_rx = lock(&h.runner.inner.state)
        .agents
        .get(&agent_id)
        .expect("launched agent registered")
        .ready
        .clone();
    tokio::time::timeout(wait(), ready_rx.wait_for(Option::is_some))
        .await
        .expect("agent became ready in time")
        .expect("ready channel open");

    // Re-emitting steering on a ready Antigravity agent reports supported: true.
    h.runner.reemit_agent_steering().await;
    let all = wait_for(&h.runner, "steering report", |r| {
        r.agent_id() == Some(&agent_id)
            && matches!(r.body, JournalBody::Steering { supported: true })
    })
    .await;
    assert!(
        all.iter().any(|r| {
            r.agent_id() == Some(&agent_id)
                && matches!(r.body, JournalBody::Steering { supported: true })
        }),
        "expected Steering {{ supported: true }}: {all:#?}"
    );

    // Steering while idle is refused (`injected: false`).
    let idle_reply = h
        .runner
        .steer(SteerRequest {
            request_id: intent_core::node_link::LinkId::new_v4(),
            agent_id: agent_id.clone(),
            prompt: text("too early"),
        })
        .await;
    assert!(
        !idle_reply.injected,
        "idle steer must be refused: {idle_reply:?}"
    );

    // Start a parked turn, then chain two steers inside the same turn.
    h.runner
        .prompt(&agent_id, "t1".into(), text("@block first"))
        .await;
    wait_for(&h.runner, "first chunk", |r| {
        r.turn_id.as_deref() == Some("t1")
            && matches!(&r.body, JournalBody::Notification { notification }
                if notification.to_string().contains("echo: @block first"))
    })
    .await;

    // Steer #1 parks a second prompt; prompt #1 resolves `end_turn` immediately
    // but the turn must stay open without emitting TurnEnded.
    let steer1_id = intent_core::node_link::LinkId::new_v4();
    let steer1 = h
        .runner
        .steer(SteerRequest {
            request_id: steer1_id,
            agent_id: agent_id.clone(),
            prompt: text("@block second"),
        })
        .await;
    assert!(steer1.injected, "steer 1 must inject: {steer1:?}");

    // Resending the same request_id returns the cached reply without injecting again.
    let steer1_dup = h
        .runner
        .steer(SteerRequest {
            request_id: steer1_id,
            agent_id: agent_id.clone(),
            prompt: text("@block second"),
        })
        .await;
    assert_eq!(steer1_dup, steer1);

    let mid = wait_for(&h.runner, "second parked chunk", |r| {
        r.turn_id.as_deref() == Some("t1")
            && matches!(&r.body, JournalBody::Notification { notification }
                if notification.to_string().contains("echo: @block second"))
    })
    .await;
    assert!(
        !mid.iter().any(turn_ended(&agent_id.0, "t1")),
        "first prompt resolving must not end the turn while steer #1 is parked: {mid:#?}"
    );

    // Steer #2 finishes the turn with delayed output under the same turn_id.
    let steer2 = h
        .runner
        .steer(SteerRequest {
            request_id: intent_core::node_link::LinkId::new_v4(),
            agent_id: agent_id.clone(),
            prompt: text("FINAL_STEER"),
        })
        .await;
    assert!(steer2.injected, "steer 2 must inject: {steer2:?}");

    let done = wait_for(&h.runner, "turn end", turn_ended(&agent_id.0, "t1")).await;
    let ends: Vec<_> = done
        .iter()
        .filter(|r| turn_ended(&agent_id.0, "t1")(r))
        .collect();
    assert_eq!(ends.len(), 1, "expected exactly one TurnEnded: {ends:#?}");
    assert_eq!(turn_end(ends[0]), ("end_turn", None));
    assert!(
        done.iter().any(|r| {
            r.turn_id.as_deref() == Some("t1")
                && matches!(&r.body, JournalBody::Notification { notification }
                    if notification.to_string().contains("CONCURRENT_STEERED:FINAL_STEER"))
        }),
        "expected delayed concurrent steer output in t1: {done:#?}"
    );

    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();
}

/// Cancelling a remote Antigravity agent during a concurrent-prompt steer ends
/// the turn as `cancelled`, and a steer sent after cancel is refused.
#[tokio::test]
async fn antigravity_runner_cancel_during_steer_ends_cancelled() {
    let Some(h) = tuned_harness(&["--concurrent-prompt-steering"], |cfg| {
        cfg.id = intent_acp::steering::ANTIGRAVITY_PROVIDER;
    }) else {
        return;
    };
    let agent_id = AgentId::from("agy-cancel");
    h.runner.launch(launch(&agent_id.0)).await;
    h.runner
        .prompt(&agent_id, "t1".into(), text("@block first"))
        .await;
    wait_for(&h.runner, "first chunk", |r| {
        r.turn_id.as_deref() == Some("t1")
            && matches!(&r.body, JournalBody::Notification { notification }
                if notification.to_string().contains("echo: @block first"))
    })
    .await;

    let steer = h
        .runner
        .steer(SteerRequest {
            request_id: intent_core::node_link::LinkId::new_v4(),
            agent_id: agent_id.clone(),
            prompt: text("@block second"),
        })
        .await;
    assert!(steer.injected, "{steer:?}");
    wait_for(&h.runner, "second chunk", |r| {
        r.turn_id.as_deref() == Some("t1")
            && matches!(&r.body, JournalBody::Notification { notification }
                if notification.to_string().contains("echo: @block second"))
    })
    .await;

    h.runner.cancel(&agent_id);
    let after_cancel = h
        .runner
        .steer(SteerRequest {
            request_id: intent_core::node_link::LinkId::new_v4(),
            agent_id: agent_id.clone(),
            prompt: text("after cancel"),
        })
        .await;
    assert!(
        !after_cancel.injected,
        "steer after cancel must be refused: {after_cancel:?}"
    );

    let done = wait_for(&h.runner, "cancelled end", turn_ended(&agent_id.0, "t1")).await;
    assert_eq!(
        turn_end(find(&done, turn_ended(&agent_id.0, "t1"))),
        ("cancelled", None)
    );
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();
}

/// Regression: if `Runner::cancel` runs after a concurrent-prompt steer armed
/// its handoff but before the spawned task writes `session/prompt` to stdin,
/// the turn's cancel fence withholds the write so the steered prompt never
/// starts work after Stop, and the turn ends cleanly as `cancelled`.
#[tokio::test]
async fn antigravity_runner_cancel_before_concurrent_prompt_write_withholds_steer() {
    let Some(h) = tuned_harness(&["--concurrent-prompt-steering"], |cfg| {
        cfg.id = intent_acp::steering::ANTIGRAVITY_PROVIDER;
    }) else {
        return;
    };
    let agent_id = AgentId::from("agy-cancel-before-write");
    h.runner.launch(launch(&agent_id.0)).await;
    h.runner
        .prompt(&agent_id, "t1".into(), text("@block first"))
        .await;
    wait_for(&h.runner, "first chunk", |r| {
        r.turn_id.as_deref() == Some("t1")
            && matches!(&r.body, JournalBody::Notification { notification }
                if notification.to_string().contains("echo: @block first"))
    })
    .await;

    let pause = intentd_test_support::PausePoint::new("concurrent steer write");
    {
        let agent = lock(&h.runner.inner.state)
            .agents
            .get(&agent_id)
            .expect("agent running")
            .clone();
        *lock(&agent.steer_write_pause) = Some(pause.clone());
    }

    let steer = h
        .runner
        .steer(SteerRequest {
            request_id: intent_core::node_link::LinkId::new_v4(),
            agent_id: agent_id.clone(),
            prompt: text("MUST_NOT_RUN"),
        })
        .await;
    assert!(steer.injected, "{steer:?}");
    pause.wait_reached().await;

    // Cancel while the spawned steer task is parked before writing `session/prompt`.
    h.runner.cancel(&agent_id);
    pause.release();

    let done = wait_for(&h.runner, "cancelled end", turn_ended(&agent_id.0, "t1")).await;
    assert_eq!(
        turn_end(find(&done, turn_ended(&agent_id.0, "t1"))),
        ("cancelled", None)
    );
    assert!(
        !done.iter().any(|r| matches!(
            &r.body,
            JournalBody::Notification { notification }
                if notification.to_string().contains("MUST_NOT_RUN")
                    || notification.to_string().contains("CONCURRENT_STEERED")
        )),
        "withheld steer prompt must never reach the provider: {done:#?}"
    );

    // Clear pause point and verify a follow-up turn runs cleanly on the idle session.
    {
        let agent = lock(&h.runner.inner.state)
            .agents
            .get(&agent_id)
            .expect("agent still alive")
            .clone();
        *lock(&agent.steer_write_pause) = None;
    }
    h.runner
        .prompt(&agent_id, "t2".into(), text("after withheld steer"))
        .await;
    let done2 = wait_for(&h.runner, "t2 end", turn_ended(&agent_id.0, "t2")).await;
    assert_eq!(
        turn_end(find(&done2, turn_ended(&agent_id.0, "t2"))),
        ("end_turn", None)
    );
    assert!(
        done2.iter().any(|r| r.turn_id.as_deref() == Some("t2")
            && matches!(&r.body, JournalBody::Notification { notification }
                if notification.to_string().contains("echo: after withheld steer"))),
        "follow-up turn must run cleanly: {done2:#?}"
    );
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();
}

/// An error on a concurrent-prompt steer ends the turn with an error and leaves
/// the agent idle for the next turn.
#[tokio::test]
async fn antigravity_runner_steer_error_ends_turn_and_recovers() {
    let Some(h) = tuned_harness(&["--concurrent-prompt-steering"], |cfg| {
        cfg.id = intent_acp::steering::ANTIGRAVITY_PROVIDER;
    }) else {
        return;
    };
    let agent_id = AgentId::from("agy-err");
    h.runner.launch(launch(&agent_id.0)).await;
    h.runner
        .prompt(&agent_id, "t1".into(), text("@block first"))
        .await;
    wait_for(&h.runner, "first chunk", |r| {
        r.turn_id.as_deref() == Some("t1")
            && matches!(&r.body, JournalBody::Notification { notification }
                if notification.to_string().contains("echo: @block first"))
    })
    .await;

    let steer = h
        .runner
        .steer(SteerRequest {
            request_id: intent_core::node_link::LinkId::new_v4(),
            agent_id: agent_id.clone(),
            prompt: text("@fail-steer"),
        })
        .await;
    assert!(steer.injected, "{steer:?}");

    let done = wait_for(&h.runner, "errored turn", turn_ended(&agent_id.0, "t1")).await;
    let (reason, err) = turn_end(find(&done, turn_ended(&agent_id.0, "t1")));
    assert_eq!(reason, "refusal");
    assert!(
        err.is_some_and(|e| e.contains("node-turn-failed")),
        "expected turn error: {err:?}"
    );

    // The agent is idle again and can run a normal follow-up turn.
    h.runner
        .prompt(&agent_id, "t2".into(), text("after error"))
        .await;
    let done2 = wait_for(&h.runner, "t2 end", turn_ended(&agent_id.0, "t2")).await;
    assert_eq!(
        turn_end(find(&done2, turn_ended(&agent_id.0, "t2"))),
        ("end_turn", None)
    );
    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();
}

/// Poll `runner.work()` until `want` holds; panics after [`wait`].
async fn wait_for_work(
    runner: &Runner,
    what: &str,
    want: impl Fn(crate::executor::RemoteWork) -> bool,
) {
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        let work = runner.work();
        if want(work) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}; work stuck at {work:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Starting a remote agent counts in `work().starting` until its provider
/// session is ready (or until it exits if stopped during startup).
#[tokio::test]
async fn work_counts_starting_agent_and_clears_once_ready_or_stopped() {
    let Some(h) = harness(2, &[]) else { return };
    let gate_dir = tempfile::tempdir().unwrap();
    let started_file = gate_dir.path().join("started-1");
    let release_file = gate_dir.path().join("release-1");
    let mut cmd = launch("a-starting");
    cmd.checkout = Some(intent_core::node_link::PreparedCheckout {
        submodules: Vec::new(),
        setup: Some(intent_core::node_link::SetupCommand {
            script: format!(
                "touch '{}' && while [ ! -f '{}' ]; do sleep 0.05; done",
                started_file.display(),
                release_file.display()
            ),
            timeout_secs: Some(30),
            branch_name: "main".into(),
            source_branch: "main".into(),
        }),
    });
    h.runner.launch(cmd).await;
    let deadline = tokio::time::Instant::now() + wait();
    while !started_file.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "setup script never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let starting = h.runner.work();
    assert_eq!(
        starting.starting, 1,
        "starting agent must count: {starting:?}"
    );
    assert!(starting.is_busy());

    std::fs::write(&release_file, b"ok").unwrap();
    wait_for(&h.runner, "a-starting started", started("a-starting")).await;
    wait_for_work(&h.runner, "starting agent ready", |work| {
        work == crate::executor::RemoteWork::default()
    })
    .await;

    // Stopping a still-starting agent must also release the starting count.
    let started2 = gate_dir.path().join("started-2");
    let release2 = gate_dir.path().join("release-2");
    let mut cmd2 = launch("a-starting-stop");
    cmd2.checkout = Some(intent_core::node_link::PreparedCheckout {
        submodules: Vec::new(),
        setup: Some(intent_core::node_link::SetupCommand {
            script: format!(
                "touch '{}' && while [ ! -f '{}' ]; do sleep 0.05; done",
                started2.display(),
                release2.display()
            ),
            timeout_secs: Some(30),
            branch_name: "main".into(),
            source_branch: "main".into(),
        }),
    });
    h.runner.launch(cmd2).await;
    let deadline2 = tokio::time::Instant::now() + wait();
    while !started2.exists() {
        assert!(
            tokio::time::Instant::now() < deadline2,
            "second setup script never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(h.runner.work().starting, 1);
    tokio::time::timeout(
        wait(),
        h.runner.stop(&AgentId::from("a-starting-stop")).wait(),
    )
    .await
    .unwrap();
    wait_for_work(&h.runner, "stopped starting agent cleared", |work| {
        work == crate::executor::RemoteWork::default()
    })
    .await;

    tokio::time::timeout(wait(), h.runner.stop(&AgentId::from("a-starting")).wait())
        .await
        .unwrap();
}

/// A turn-end WIP push still counts in `work().turns` after `agent.busy`
/// clears until its `TurnPushGuard` drops.
#[tokio::test]
async fn work_counts_turn_end_wip_push_after_busy_clears() {
    let Some(h) = harness(1, &[]) else { return };
    let agent_id = AgentId::from("a-wip-push");
    h.runner.launch(launch(&agent_id.0)).await;
    wait_for(&h.runner, "started", started(&agent_id.0)).await;
    wait_for_work(&h.runner, "agent ready", |work| {
        work == crate::executor::RemoteWork::default()
    })
    .await;

    let agent = lock(&h.runner.inner.state)
        .agents
        .get(&agent_id)
        .expect("agent live")
        .clone();
    assert!(!agent.turn.borrow().busy);

    let guard = super::TurnPushGuard::enter(&agent, 1);
    let during = h.runner.work();
    assert_eq!(
        during.turns, 1,
        "turn-end WIP push must count as turn work: {during:?}"
    );
    assert!(during.is_busy());

    drop(guard);
    assert_eq!(h.runner.work(), crate::executor::RemoteWork::default());

    tokio::time::timeout(wait(), h.runner.stop(&agent_id).wait())
        .await
        .unwrap();
}

/// Workspace home opens, post-open setup scripts, in-flight home calls,
/// home pushes, and home stops all count in `work().homes` until they finish.
#[tokio::test]
async fn work_counts_home_open_setup_calls_pushes_and_stops() {
    use intent_core::node_link::{
        HomeOpen, HomeOpenOutcome, HomePush, HomeStop, HomeStopOutcome, HomeStopReason, LinkId,
        PreparedCheckout, SetupCommand,
    };
    let Some(h) = harness(2, &[]) else { return };
    let ws = WorkspaceId::from("ws-home-work");
    let home_id = intent_core::HomeId::from("home-work-test");
    let gate_dir = tempfile::tempdir().unwrap();
    let setup_started = gate_dir.path().join("home-setup-started");
    let setup_release = gate_dir.path().join("home-setup-release");

    // 1. Holding the home's lock keeps `home_open` in flight before `insert_home`.
    let hold_open = h.runner.inner.home_opens.lock(&home_id, "test").await;
    let runner_for_open = h.runner.clone();
    let open_frame = HomeOpen {
        request_id: LinkId::new_v4(),
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
        base_commit: "0".repeat(40),
        repo_key: "repo".into(),
        checkout: PreparedCheckout {
            submodules: Vec::new(),
            setup: Some(SetupCommand {
                script: format!(
                    "touch '{}' && while [ ! -f '{}' ]; do sleep 0.05; done",
                    setup_started.display(),
                    setup_release.display()
                ),
                timeout_secs: Some(30),
                branch_name: "main".into(),
                source_branch: "main".into(),
            }),
        },
        restore: None,
    };
    let open_task = tokio::spawn(async move { runner_for_open.home_open(open_frame).await });
    wait_for_work(&h.runner, "home_open in flight", |work| work.homes == 1).await;

    // 2. Release open -> `home_open` replies Ready while setup keeps `homes >= 1`.
    drop(hold_open);
    let reply = tokio::time::timeout(wait(), open_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.outcome, HomeOpenOutcome::Ready, "{reply:?}");

    let deadline = tokio::time::Instant::now() + wait();
    while !setup_started.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "home setup never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        h.runner.work().homes >= 1,
        "running home setup must count in work().homes: {:?}",
        h.runner.work()
    );

    std::fs::write(&setup_release, b"ok").unwrap();
    wait_for_home_setup_done(&h.runner, &ws, &home_id).await;
    wait_for_work(&h.runner, "home setup settled", |work| {
        work == crate::executor::RemoteWork::default()
    })
    .await;

    // 3. In-flight home call counts in `work().homes`.
    let call_id = LinkId::new_v4();
    let _rx = h
        .runner
        .begin_home_call(call_id, home_id.clone(), NodeCounter(1))
        .expect("register home call");
    assert_eq!(h.runner.work().homes, 1);
    lock(&h.runner.inner.home_calls).remove(&call_id);
    assert_eq!(h.runner.work(), crate::executor::RemoteWork::default());

    // 4. In-flight `home_push` counts in `work().homes`.
    let opened = h
        .runner
        .leased_home(&ws, &home_id)
        .expect("home open for push");
    let hold_push = opened.pushed.lock().await;
    let runner_for_push = h.runner.clone();
    let push_frame = HomePush {
        request_id: LinkId::new_v4(),
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
    };
    let push_task = tokio::spawn(async move { runner_for_push.home_push(push_frame).await });
    wait_for_work(&h.runner, "home_push in flight", |work| work.homes == 1).await;
    drop(hold_push);
    let _push_reply = tokio::time::timeout(wait(), push_task)
        .await
        .unwrap()
        .unwrap();
    wait_for_work(&h.runner, "home_push settled", |work| {
        work == crate::executor::RemoteWork::default()
    })
    .await;

    // 5. In-flight `home_stop` counts in `work().homes`.
    let hold_stop = h.runner.inner.home_stops.lock(&home_id, "test").await;
    let runner_for_stop = h.runner.clone();
    let stop_frame = HomeStop {
        stop_id: "stop-1".into(),
        workspace_id: ws.clone(),
        home_id: home_id.clone(),
        reason: HomeStopReason::Retired,
        orphaned_at: None,
    };
    let stop_task = tokio::spawn(async move { runner_for_stop.home_stop(stop_frame).await });
    wait_for_work(&h.runner, "home_stop in flight", |work| work.homes == 1).await;
    drop(hold_stop);
    let ack = tokio::time::timeout(wait(), stop_task)
        .await
        .unwrap()
        .unwrap()
        .expect("home stop ack");
    assert_eq!(ack.outcome, HomeStopOutcome::Removed, "{ack:?}");
    assert_eq!(h.runner.work(), crate::executor::RemoteWork::default());
}

/// Remote quick actions (`oneShot`) count in `work().one_shots` while in
/// flight and drop to zero once cancelled or finished.
#[tokio::test]
async fn work_counts_one_shots_until_cancelled() {
    use intent_core::node_link::OneShotOutcome;
    let dir = tempfile::tempdir().unwrap();
    let runner = quick_action_runner(dir.path());
    assert_eq!(runner.work(), crate::executor::RemoteWork::default());

    let first = tokio::spawn({
        let runner = runner.clone();
        let cancelled = runner.begin_one_shot(uuid::Uuid::from_u128(11), NodeCounter(1));
        async move { runner.one_shot(quick_action(11), cancelled).await }
    });
    let second = tokio::spawn({
        let runner = runner.clone();
        let cancelled = runner.begin_one_shot(uuid::Uuid::from_u128(12), NodeCounter(1));
        async move { runner.one_shot(quick_action(12), cancelled).await }
    });
    wait_for_work(&runner, "both one-shots in flight", |work| {
        work.one_shots == 2 && work.is_busy()
    })
    .await;

    runner.cancel_one_shot(uuid::Uuid::from_u128(11));
    assert_eq!(first.await.unwrap().outcome, OneShotOutcome::Cancelled);
    assert_eq!(runner.work().one_shots, 1);

    runner.cancel_binding_one_shots(NodeCounter(1));
    assert_eq!(second.await.unwrap().outcome, OneShotOutcome::Cancelled);
    assert_eq!(runner.work(), crate::executor::RemoteWork::default());
}

/// Yield until `run_turn` has subscribed to `agent.turn` and parked on its
/// first pending await (startup `ready.wait_for` while starting, or
/// `Mark::TurnStarted`'s `switched` ack when already ready and the pump is
/// blocked).
async fn wait_for_run_turn_parked(runner: &Runner, id: &AgentId) {
    let agent = lock(&runner.inner.state)
        .agents
        .get(id)
        .cloned()
        .expect("agent running");
    let deadline = tokio::time::Instant::now() + wait();
    while agent.turn.receiver_count() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "run_turn never subscribed to turn state"
        );
        tokio::task::yield_now().await;
    }
    tokio::task::yield_now().await;
}

/// Cancelling a turn while the agent is still starting up (before `ready` is
/// `Some`) must wake `run_turn` immediately, release `busy`, preserve
/// first-turn `notice` and `skills_catalog`, and let an interrupting prompt
/// take over without hitting `CANCEL_SETTLE` / `node-agent-busy`
/// (intent-hq/intent#11648).
#[tokio::test]
async fn node_runner_cancels_turn_waiting_for_startup_readiness_immediately() {
    let Some(h) = harness(1, &[]) else { return };
    let skill_dir = h.home.join(".claude/skills/startup-skill");
    std::fs::create_dir_all(&skill_dir).unwrap();
    std::fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: startup-skill\ndescription: preserved across cancelled startup turn\n---\nBody.\n",
    )
    .unwrap();
    *h.checkouts.notice.lock().unwrap() = Some("wip-not-restored.".into());

    let gate_dir = tempfile::tempdir().unwrap();
    let started_file = gate_dir.path().join("setup-started");
    let release_file = gate_dir.path().join("setup-release");
    let mut cmd = launch("a1");
    cmd.checkout = Some(intent_core::node_link::PreparedCheckout {
        submodules: Vec::new(),
        setup: Some(intent_core::node_link::SetupCommand {
            script: format!(
                "touch '{}' && while [ ! -f '{}' ]; do sleep 0.05; done",
                started_file.display(),
                release_file.display()
            ),
            timeout_secs: Some(30),
            branch_name: "main".into(),
            source_branch: "main".into(),
        }),
    });
    h.runner.launch(cmd).await;
    let gate_deadline = tokio::time::Instant::now() + wait();
    while !started_file.exists() {
        assert!(
            tokio::time::Instant::now() < gate_deadline,
            "setup script never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let id = AgentId::from("a1");
    h.runner
        .prompt(&id, "t1".into(), text("should-not-run"))
        .await;
    wait_for_work(&h.runner, "t1 claimed busy", |work| work.turns == 1).await;
    wait_for_run_turn_parked(&h.runner, &id).await;

    // Interrupt t1 while startup is still held (`ready` is still `None`).
    h.runner.cancel(&id);
    h.runner.prompt(&id, "t2".into(), text("echo-raw")).await;

    // t1 must cancel right away without waiting for startup or CANCEL_SETTLE.
    let all = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        wait_for(
            &h.runner,
            "t1 cancelled during startup",
            turn_ended("a1", "t1"),
        ),
    )
    .await
    .expect("t1 did not cancel promptly while waiting for startup readiness");
    assert_eq!(
        turn_end(find(&all, turn_ended("a1", "t1"))),
        ("cancelled", None)
    );
    assert!(
        !all.iter().any(turn_ended("a1", "t2")),
        "t2 must wait for startup rather than failing early: {all:#?}"
    );
    wait_for_work(&h.runner, "t2 claimed busy while starting", |work| {
        work.turns == 1
    })
    .await;

    // Release startup and verify t2 runs with first-turn notice and skills catalog intact.
    std::fs::write(&release_file, b"ok").unwrap();
    let all = wait_for(&h.runner, "t2 completed", turn_ended("a1", "t2")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a1", "t2"))),
        ("end_turn", None)
    );
    assert!(
        !all.iter().any(|r| {
            r.turn_id.as_deref() == Some("t1") && matches!(r.body, JournalBody::Notification { .. })
        }),
        "cancelled startup turn t1 must never reach the provider: {all:#?}"
    );
    let t2_output: String = all
        .iter()
        .filter(|r| r.turn_id.as_deref() == Some("t2"))
        .filter_map(|r| match &r.body {
            JournalBody::Notification { notification } => notification["update"]["content"]["text"]
                .as_str()
                .map(str::to_owned),
            _ => None,
        })
        .collect();
    let sent: Value = serde_json::from_str(
        t2_output
            .strip_prefix("raw: ")
            .unwrap_or_else(|| panic!("expected echo-raw output, got: {t2_output:?}")),
    )
    .unwrap();
    let raw = sent["raw"].as_str().unwrap();
    assert!(
        raw.contains("wip-not-restored."),
        "t2 must receive preserved checkout notice: {raw}"
    );
    assert!(
        raw.contains("startup-skill"),
        "t2 must receive preserved skills catalog: {raw}"
    );
    h.runner.shutdown().await;
}

/// Cancelling a turn while `run_turn` is awaiting `Mark::TurnStarted`'s pump
/// ack must wake immediately and release `busy` without waiting for the pump
/// to drain (intent-hq/intent#11648).
#[tokio::test]
async fn node_runner_cancels_turn_waiting_for_pump_ack_immediately() {
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;

    // Hold the journal mutex on a dedicated thread and push a mark so `pump`
    // blocks in `self.append` before it can ack `Mark::TurnStarted`.
    let journal = h.runner.inner.journal.clone();
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let blocker = std::thread::spawn(move || {
        let _guard = lock(&journal);
        let _ = locked_tx.send(());
        let _ = release_rx.recv();
    });
    locked_rx.recv().unwrap();
    let agent = lock(&h.runner.inner.state)
        .agents
        .get(&id)
        .cloned()
        .expect("agent running");
    agent
        .marks
        .send(Mark::Steering { supported: false })
        .unwrap();

    h.runner
        .prompt(&id, "t1".into(), text("blocked-on-pump"))
        .await;
    wait_for_work(&h.runner, "t1 claimed busy", |work| work.turns == 1).await;
    wait_for_run_turn_parked(&h.runner, &id).await;

    h.runner.cancel(&id);
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        wait_for_work(&h.runner, "t1 released busy while pump blocked", |work| {
            work.turns == 0
        }),
    )
    .await
    .expect("t1 did not release busy promptly while waiting for pump TurnStarted ack");

    let _ = release_tx.send(());
    blocker.join().unwrap();
    let all = wait_for(&h.runner, "t1 cancelled", turn_ended("a1", "t1")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a1", "t1"))),
        ("cancelled", None)
    );
    assert!(
        !all.iter().any(|r| {
            r.turn_id.as_deref() == Some("t1") && matches!(r.body, JournalBody::Notification { .. })
        }),
        "t1 cancelled before pump ack must never reach the provider: {all:#?}"
    );
    h.runner.shutdown().await;
}

/// Rapidly stacking back-to-back interrupts (Cancel 1 + Prompt 2 -> Cancel 2 +
/// Prompt 3) while Turn 1 is still settling must cancel Prompt 2 cleanly and
/// let Prompt 3 run once Turn 1 finishes without `node-agent-busy`, both when
/// Turn 1 is waiting on startup and when Turn 1 is running in the provider.
#[tokio::test]
async fn node_runner_stacked_interrupts_cancel_intermediate_without_busy_refusal() {
    let Some(h) = harness(2, &[]) else { return };

    // Case 1: Stacked interrupts while Turn 1 is still waiting for startup readiness.
    let gate_dir = tempfile::tempdir().unwrap();
    let started_file = gate_dir.path().join("setup-started");
    let release_file = gate_dir.path().join("setup-release");
    let mut cmd = launch("a-start");
    cmd.checkout = Some(intent_core::node_link::PreparedCheckout {
        submodules: Vec::new(),
        setup: Some(intent_core::node_link::SetupCommand {
            script: format!(
                "touch '{}' && while [ ! -f '{}' ]; do sleep 0.05; done",
                started_file.display(),
                release_file.display()
            ),
            timeout_secs: Some(30),
            branch_name: "main".into(),
            source_branch: "main".into(),
        }),
    });
    h.runner.launch(cmd).await;
    let gate_deadline = tokio::time::Instant::now() + wait();
    while !started_file.exists() {
        assert!(
            tokio::time::Instant::now() < gate_deadline,
            "setup script never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let a_start = AgentId::from("a-start");
    h.runner.prompt(&a_start, "s1".into(), text("first")).await;
    wait_for_work(&h.runner, "s1 busy", |work| work.turns == 1).await;
    wait_for_run_turn_parked(&h.runner, &a_start).await;
    h.runner.cancel(&a_start);
    h.runner.prompt(&a_start, "s2".into(), text("second")).await;
    h.runner.cancel(&a_start);
    h.runner.prompt(&a_start, "s3".into(), text("third")).await;

    let all = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        wait_for(&h.runner, "s1 cancelled", turn_ended("a-start", "s1")),
    )
    .await
    .expect("s1 did not cancel promptly");
    assert_eq!(
        turn_end(find(&all, turn_ended("a-start", "s1"))),
        ("cancelled", None)
    );
    let all = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        wait_for(&h.runner, "s2 cancelled", turn_ended("a-start", "s2")),
    )
    .await
    .expect("s2 did not cancel promptly");
    assert_eq!(
        turn_end(find(&all, turn_ended("a-start", "s2"))),
        ("cancelled", None)
    );
    std::fs::write(&release_file, b"ok").unwrap();
    let all = wait_for(&h.runner, "s3 completed", turn_ended("a-start", "s3")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a-start", "s3"))),
        ("end_turn", None)
    );

    // Case 2: Stacked interrupts while Turn 1 is actively cancelling in the provider.
    let a_run = AgentId::from("a-run");
    h.runner.launch(launch("a-run")).await;
    wait_for(&h.runner, "a-run started", started("a-run")).await;
    h.runner
        .prompt(&a_run, "r1".into(), text("@block-slow-cancel"))
        .await;
    wait_for(&h.runner, "r1 active", |r| {
        r.agent_id().is_some_and(|a| a.0 == "a-run")
            && r.turn_id.as_deref() == Some("r1")
            && matches!(r.body, JournalBody::Notification { .. })
    })
    .await;

    h.runner.cancel(&a_run);
    h.runner
        .prompt(&a_run, "r2".into(), text("intermediate"))
        .await;
    h.runner.cancel(&a_run);
    h.runner.prompt(&a_run, "r3".into(), text("final")).await;

    // r2 must cancel right away while r1 is still in its 1.5s slow cancel.
    let all = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        wait_for(
            &h.runner,
            "r2 cancelled immediately",
            turn_ended("a-run", "r2"),
        ),
    )
    .await
    .expect("r2 did not cancel promptly while r1 was still settling");
    assert_eq!(
        turn_end(find(&all, turn_ended("a-run", "r2"))),
        ("cancelled", None)
    );

    let all = wait_for(&h.runner, "r1 cancelled", turn_ended("a-run", "r1")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a-run", "r1"))),
        ("cancelled", None)
    );
    let all = wait_for(&h.runner, "r3 completed", turn_ended("a-run", "r3")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a-run", "r3"))),
        ("end_turn", None)
    );
    assert!(
        !all.iter().any(|r| {
            r.agent_id().is_some_and(|a| a.0 == "a-run")
                && r.turn_id.as_deref() == Some("r2")
                && matches!(r.body, JournalBody::Notification { .. })
        }),
        "r2 must never run on the provider: {all:#?}"
    );
    let r3_output: String = all
        .iter()
        .filter(|r| {
            r.agent_id().is_some_and(|a| a.0 == "a-run") && r.turn_id.as_deref() == Some("r3")
        })
        .filter_map(|r| match &r.body {
            JournalBody::Notification { notification } => notification["update"]["content"]["text"]
                .as_str()
                .map(str::to_owned),
            _ => None,
        })
        .collect();
    assert!(r3_output.contains("echo: final"), "{r3_output:?}");

    h.runner.shutdown().await;
}

/// If a newer cancel arrives between a `CANCEL_SETTLE` waiter waking up and
/// its `begin_prompt` retry, the retry must return `cancelled` without
/// claiming `busy` or swallowing the cancel meant for it.
#[tokio::test]
async fn node_runner_waiter_retry_after_new_cancel_does_not_steal_busy() {
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("a1");
    h.runner.launch(launch("a1")).await;
    wait_for(&h.runner, "started", started("a1")).await;
    let agent = lock(&h.runner.inner.state)
        .agents
        .get(&id)
        .cloned()
        .expect("agent running");

    // Simulate Turn 1 cancelled (cancels = 1) and finished (busy = false),
    // then Cancel 2 arriving (cancels = 2) before Waiter 2 runs its retry.
    h.runner.cancel(&id);
    let waiter_accepted = agent.turn.borrow().cancels;
    h.runner.cancel(&id);
    assert_eq!(agent.turn.borrow().cancels, waiter_accepted + 1);

    let entry = h
        .runner
        .begin_prompt(
            &id,
            "stale-t2".into(),
            text("should-not-steal-busy"),
            Some((&agent, waiter_accepted)),
            false,
        )
        .expect("stale waiter retry must immediately return cancelled");
    assert_eq!(
        entry.body,
        JournalBody::TurnEnded {
            stop_reason: "cancelled".into(),
            error: None,
            usage: None,
            meta: None,
        }
    );
    assert!(
        !agent.turn.borrow().busy,
        "stale waiter must not claim busy"
    );

    // Prompt 3 can immediately claim busy and run cleanly.
    h.runner.prompt(&id, "t3".into(), text("fresh")).await;
    let all = wait_for(&h.runner, "t3 completed", turn_ended("a1", "t3")).await;
    assert_eq!(
        turn_end(find(&all, turn_ended("a1", "t3"))),
        ("end_turn", None)
    );
    h.runner.shutdown().await;
}

/// Regression (#11649): a flooded `notes` channel must not starve `Mark::Exited`
/// behind `pump()`'s `biased;` select and stall `StopAck` past `stop_wait`.
#[tokio::test]
async fn node_runner_pump_exit_not_starved_by_flooded_notes_queue() {
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("flood-exit");
    let ws = WorkspaceId::from("ws-1");
    let (notes_tx, notes_rx) = mpsc::unbounded_channel();
    let (marks_tx, marks_rx) = mpsc::unbounded_channel();
    let (journaled_tx, mut journaled_rx) = watch::channel(ExitRecord::Pending);
    let (exit_queued_tx, exit_queued_rx) = watch::channel(None);
    let stop_phases = Arc::new(Mutex::new(StopPhases::default()));

    // Continuously flood `notes` so `notes.recv()` is always ready (simulating
    // a runaway notification backlog or a leaked child holding stdout open).
    let flooder = tokio::spawn(async move {
        let mut i: u64 = 0;
        loop {
            let note = IncomingNotification {
                method: "session/update".into(),
                params: json!({
                    "sessionId": "s1",
                    "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": format!("chunk-{i}") } }
                }),
            };
            if notes_tx.send(note).is_err() {
                break;
            }
            i += 1;
            if i.is_multiple_of(32) {
                tokio::task::yield_now().await;
            }
        }
    });

    let pump = tokio::spawn(h.runner.clone().pump(
        (id.clone(), ws),
        (ActivityTracker::new(), Arc::new(Redactor::new(None))),
        (notes_rx, marks_rx),
        (journaled_tx, exit_queued_rx, stop_phases.clone()),
    ));

    tokio::time::sleep(Duration::from_millis(50)).await;
    let now = tokio::time::Instant::now();
    lock(&stop_phases).exit_queued_at = Some(now);
    exit_queued_tx.send_replace(Some(now + Duration::from_millis(100)));
    marks_tx
        .send(Mark::Exited {
            exit_code: None,
            error: None,
        })
        .unwrap();

    let settled = tokio::time::timeout(
        wait(),
        journaled_rx.wait_for(|state| *state != ExitRecord::Pending),
    )
    .await;
    flooder.abort();
    drop(marks_tx);
    let _ = tokio::time::timeout(wait(), pump).await;

    let state = settled
        .expect("Mark::Exited was starved behind flooded notes queue")
        .expect("journaled channel closed unexpectedly");
    assert_eq!(*state, ExitRecord::Journaled);
}

/// Regression (#11649): a stuck setup retry (`run.done` never resolves) must
/// not block `Runner::stop().wait()` unboundedly.
#[tokio::test]
async fn node_runner_plain_stop_bounded_when_setup_retry_stalls() {
    use intent_core::node_link::StopOutcome;
    let Some(h) = harness(1, &[]) else { return };
    lock(&h.runner.inner.stop_bounds).setup_close = Duration::from_millis(150);
    let id = AgentId::from("stuck-setup-retry");
    h.runner.launch(launch(&id.0)).await;
    wait_for(&h.runner, "started", started(&id.0)).await;

    // Install a setup retry whose `done` watch never flips to `true` even after
    // its stop oneshot fires (simulating a hung setup retry teardown).
    let (retry_stop_tx, mut retry_stop_rx) = oneshot::channel();
    let (_retry_finished_tx, retry_done_rx) = watch::channel(false);
    {
        let agent = lock(&h.runner.inner.state)
            .agents
            .get(&id)
            .expect("agent running")
            .clone();
        agent
            .setup_view
            .begin_retry(setup::RetryRun {
                started_at: intent_core::now_iso(),
                output: SetupOutput::new(id.clone(), h.runner.inner.head.clone()),
                stop: Some(retry_stop_tx),
                done: retry_done_rx,
            })
            .expect("begin_retry");
    }

    let outcome = tokio::time::timeout(wait(), h.runner.stop(&id).wait())
        .await
        .expect("plain stop stalled unboundedly waiting for hung setup retry");
    assert_eq!(outcome, Some(StopOutcome::Stopped));
    assert!(
        retry_stop_rx.try_recv().is_ok(),
        "stop signal must still be delivered to the setup retry"
    );
}

/// Regression (#11649): `kill_tree` must kill and reap a child even if it is
/// not in process group `pid` (so `killpg(pid, SIGKILL)` misses it), rather
/// than hanging forever in `child.wait().await`.
#[tokio::test]
async fn node_runner_kill_tree_kills_child_outside_its_process_group() {
    let mut cmd = tokio::process::Command::new("sleep");
    cmd.arg("60")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    // Deliberately no `process_group(0)`: child's pgid != child's pid, so
    // `killpg(child_pid, SIGKILL)` returns ESRCH and cannot kill it.
    let child = cmd.spawn().expect("spawn sleep");
    let pid = child.id().expect("child pid");

    let killed = tokio::time::timeout(
        wait(),
        kill_tree_with(
            child,
            Some(pid),
            &[],
            Duration::from_millis(100),
            Duration::from_secs(2),
        ),
    )
    .await;
    if killed.is_err() {
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid.cast_signed()),
            nix::sys::signal::Signal::SIGKILL,
        );
        panic!("kill_tree hung waiting on child outside its process group");
    }
    assert_gone(pid.cast_signed()).await;
}

/// Regression (#11649): `push_wip(Push::Exit)` on a plain stop must enforce
/// `PLAIN_EXIT_PUSH_TIMEOUT` externally even if the underlying push hangs past
/// its requested timeout.
#[tokio::test]
async fn node_runner_plain_stop_enforces_exit_push_deadline() {
    use intent_core::node_link::StopOutcome;
    let Some(h) = harness(1, &[]) else { return };
    lock(&h.runner.inner.stop_bounds).plain_exit_push = Duration::from_millis(150);
    let id = AgentId::from("hung-exit-push");
    h.runner.launch(launch(&id.0)).await;
    wait_for(&h.runner, "started", started(&id.0)).await;

    // Hold the exit push indefinitely (PlainCheckouts ignores its `timeout`
    // arg until `release` fires).
    let (entered_tx, entered) = oneshot::channel();
    let (_release_tx, release_rx) = oneshot::channel();
    *h.checkouts.hold_push.lock().unwrap() = Some((entered_tx, release_rx));

    let stop_wait = h.runner.stop(&id);
    tokio::time::timeout(wait(), entered)
        .await
        .expect("exit push did not start")
        .unwrap();

    let outcome = tokio::time::timeout(wait(), stop_wait.wait())
        .await
        .expect("plain stop hung past exit push bound");
    assert_eq!(outcome, Some(StopOutcome::Stopped));
}

/// Regression (#11649): `Runner::cancel` must not block `serve_link` /
/// `link_gate` when the provider's stdin pipe and writer queue are wedged full,
/// otherwise a subsequent `LinkFrame::Stop` can never be processed.
#[tokio::test]
async fn node_runner_cancel_with_wedged_provider_stdin_does_not_block_stop_ack() {
    use intent_core::node_link::StopOutcome;
    use nix::sys::signal::{kill, Signal};
    use nix::unistd::Pid;
    struct KillOnDrop(Option<u32>);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            if let Some(pid) = self.0 {
                let _ = kill(Pid::from_raw(pid.cast_signed()), Signal::SIGKILL);
            }
        }
    }
    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("wedged-stdin-cancel");
    h.runner.launch(launch(&id.0)).await;
    wait_for(&h.runner, "started", started(&id.0)).await;

    let (pid, ready) = {
        let agent = lock(&h.runner.inner.state)
            .agents
            .get(&id)
            .expect("agent running")
            .clone();
        let pid = lock(&agent.root_pid).expect("provider pid");
        let ready = agent.ready.borrow().clone().expect("provider ready");
        (pid, ready)
    };
    let mut cleanup = KillOnDrop(Some(pid));

    // Freeze the provider process so its stdin pipe fills and backs up the
    // bounded `writer_tx` channel in `Connection`.
    kill(Pid::from_raw(pid.cast_signed()), Signal::SIGSTOP).expect("SIGSTOP provider");
    let pad = json!({ "pad": "x".repeat(16384) });
    let mut wedged = false;
    for _ in 0..1024 {
        match ready.connection.try_notify_if_room("test/pad", &pad) {
            Ok(true) => {}
            Ok(false) => {
                wedged = true;
                break;
            }
            Err(error) => panic!("unexpected notify error while wedging stdin: {error}"),
        }
        tokio::task::yield_now().await;
    }
    assert!(wedged, "failed to wedge provider stdin writer queue");

    // Cancel returns immediately without blocking on the full writer queue, so
    // `Stop` runs right after and kills the frozen provider to settle `StopAck`.
    h.runner.cancel(&id);
    let outcome = tokio::time::timeout(wait(), h.runner.stop(&id).wait())
        .await
        .expect("StopWait timed out after cancel on wedged provider");
    assert_eq!(outcome, Some(StopOutcome::Stopped));
    cleanup.0 = None;
}

/// Regression (#11649 / PR #4539 review): the detached async `session/cancel`
/// fallback when `writer_tx` is full must not fire when the agent is idle or
/// after `busy` transitions (including a fast `true -> false -> true` flip to
/// a new turn), while still delivering `session/cancel` if the same turn stays
/// busy when stdin drains.
#[tokio::test]
async fn node_runner_cancel_fallback_is_scoped_to_active_turn() {
    use tokio::io::{AsyncBufReadExt, BufReader};

    async fn wedge(conn: &Connection) {
        let pad = json!({ "pad": "x".repeat(256) });
        for _ in 0..1024 {
            match conn.try_notify_if_room("test/pad", &pad) {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => panic!("unexpected notify error while wedging duplex stdin: {error}"),
            }
            tokio::task::yield_now().await;
        }
        panic!("failed to wedge duplex writer queue");
    }

    async fn drain_until(
        lines: &mut tokio::io::Lines<BufReader<tokio::io::DuplexStream>>,
        conn: &Arc<Connection>,
        sentinel: &str,
    ) -> Vec<String> {
        let send_conn = Arc::clone(conn);
        let sentinel_method = sentinel.to_owned();
        let sender = tokio::spawn(async move {
            send_conn
                .notify(&sentinel_method, json!({}))
                .await
                .expect("send sentinel");
        });
        let mut seen = Vec::new();
        tokio::time::timeout(wait(), async {
            while let Some(line) = lines.next_line().await.expect("read duplex line") {
                let is_sentinel = line.contains(sentinel);
                seen.push(line);
                if is_sentinel {
                    break;
                }
            }
        })
        .await
        .expect("timed out draining duplex stdin to sentinel");
        sender.await.expect("sentinel task");
        seen
    }

    let Some(h) = harness(1, &[]) else { return };
    let id = AgentId::from("cancel-turn-scope");
    h.runner.launch(launch(&id.0)).await;
    wait_for(&h.runner, "started", started(&id.0)).await;

    let agent = lock(&h.runner.inner.state)
        .agents
        .get(&id)
        .expect("agent running")
        .clone();

    let (stdin_client, stdin_server) = tokio::io::duplex(64);
    let (_stdout_server, stdout_client) = tokio::io::duplex(64);
    let conn = Arc::new(Connection::new(
        stdin_client,
        stdout_client,
        None,
        ConnectionHooks::default(),
    ));
    *lock(&agent.cancel_ready_override) = Some(Arc::new(Ready {
        connection: Arc::clone(&conn),
        session_id: "sess-test".to_owned(),
        steer_method: None,
    }));
    let mut lines = BufReader::new(stdin_server).lines();

    // 1. Agent is idle (`busy == false`): full writer queue skips detached cancel.
    wedge(&conn).await;
    h.runner.cancel(&id);
    let seen = drain_until(&mut lines, &conn, "test/sentinel-idle").await;
    assert!(
        !seen.iter().any(|line| line.contains("session/cancel")),
        "idle cancel must not queue detached session/cancel"
    );

    // 2. Agent is busy during cancel, then transitions `true -> false -> true`
    //    (turn ends and a new turn begins) before stdin drains: detached cancel
    //    must abort and not cancel the new turn.
    wedge(&conn).await;
    agent.turn.send_modify(|state| {
        state.busy = true;
        state.cancelled = false;
    });
    h.runner.cancel(&id);
    agent.turn.send_modify(|state| {
        state.busy = false;
        state.cancelled = false;
    });
    agent.turn.send_modify(|state| {
        state.busy = true;
        state.cancelled = false;
    });
    tokio::task::yield_now().await;
    let seen = drain_until(&mut lines, &conn, "test/sentinel-flipped").await;
    assert!(
        !seen.iter().any(|line| line.contains("session/cancel")),
        "stale detached cancel must abort when turn state transitions"
    );

    // 3. Agent stays busy while stdin drains: detached cancel IS delivered.
    wedge(&conn).await;
    h.runner.cancel(&id);
    let delivered = tokio::time::timeout(wait(), async {
        while let Some(line) = lines.next_line().await.expect("read duplex line") {
            if line.contains("session/cancel") {
                return true;
            }
        }
        false
    })
    .await
    .expect("timed out waiting for active-turn detached session/cancel");
    assert!(
        delivered,
        "active-turn detached cancel must be delivered once stdin drains"
    );

    agent.turn.send_modify(|state| {
        state.busy = false;
        state.cancelled = false;
    });
    *lock(&agent.cancel_ready_override) = None;
    drop(agent);
    h.runner.shutdown().await;
}

/// Orchestrator usage stats: the provider's end-of-turn `usage` and `_meta`
/// ride the turn end to head, which records the turn's tokens from them.
/// A turn without a report carries neither.
#[tokio::test]
async fn turn_end_carries_the_provider_usage_report() {
    let Some(h) = harness(1, &[]) else { return };
    h.runner.launch(launch("a1")).await;
    h.runner
        .prompt(&AgentId::from("a1"), "t1".into(), text("@usage"))
        .await;
    let all = wait_for(&h.runner, "usage turn", turn_ended("a1", "t1")).await;
    match &find(&all, turn_ended("a1", "t1")).body {
        JournalBody::TurnEnded {
            stop_reason,
            error,
            usage,
            meta,
        } => {
            assert_eq!((stop_reason.as_str(), error.as_deref()), ("end_turn", None));
            let usage = usage.as_ref().expect("usage carried");
            assert_eq!(usage["inputTokens"], 100);
            assert_eq!(usage["outputTokens"], 20);
            assert_eq!(usage["cachedReadTokens"], 5);
            assert_eq!(usage["thoughtTokens"], 3);
            assert_eq!(meta.as_ref().expect("meta carried")["probe"], "usage-meta");
        }
        other => panic!("not a turn end: {other:?}"),
    }

    h.runner
        .prompt(&AgentId::from("a1"), "t2".into(), text("plain"))
        .await;
    let all = wait_for(&h.runner, "plain turn", turn_ended("a1", "t2")).await;
    assert!(
        matches!(
            &find(&all, turn_ended("a1", "t2")).body,
            JournalBody::TurnEnded {
                usage: None,
                meta: None,
                ..
            }
        ),
        "a turn without a report carries no usage"
    );
}

#[test]
fn machine_saves_its_terminal_id_floor() {
    let h = harness_with(PathBuf::from("node-unused"), 1, &[]);
    let floor = h.storage.pty_ids_dir().join("pty-id-floor");
    let saved: u64 = std::fs::read_to_string(&floor).unwrap().parse().unwrap();
    assert!(saved > 0, "{} holds {saved}", floor.display());
}
