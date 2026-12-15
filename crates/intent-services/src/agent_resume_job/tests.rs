use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::events::AGENT_UPDATED;
use intent_core::{
    now_iso, AgentId, AgentSession, AgentStatus, Workspace, WorkspaceApi as _, WorkspaceId,
    WorkspaceStatus,
};
use intent_store::{Store, COMPLETION_CHILD_JOB_KIND};
use serde_json::json;
use tokio::time::timeout;

use super::{AgentResumeJob, AGENT_RESUME_JOB};
use crate::agent_ops::RESUME_CONTINUATION_METADATA_TYPE;
use crate::jobs::{JobContext, JobFuture, JobHandler, JobLimits, JobSpec};
use crate::{EventBus, Services, SubscriptionFilter};

struct TempDb {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl TempDb {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("test.db");
        Self { _dir: dir, path }
    }
}

async fn setup() -> (TempDb, Services, WorkspaceId, EventBus) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&Workspace {
            id: ws.clone(),
            title: "Resume Job WS".into(),
            status: WorkspaceStatus::Active,
            created_at: now_iso(),
            updated_at: now_iso(),
            ..Default::default()
        })
        .await
        .expect("insert workspace");
    let svc = Services::new_isolated(store).with_event_bus(bus.clone());
    (tmp, svc, ws, bus)
}

async fn create_interrupted_agent(svc: &Services, ws: &WorkspaceId, name: &str) -> AgentId {
    let id = AgentId::new();
    let now = now_iso();
    svc.store
        .insert_agent_session(&AgentSession {
            id: id.clone(),
            workspace_id: ws.clone(),
            name: name.into(),
            provider: Some("mock".into()),
            status: AgentStatus::RuntimeIdle,
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .expect("insert agent session");
    svc.store
        .insert_interrupted_agent(&id, ws, "active", &now)
        .await
        .expect("insert interrupted agent");
    id
}

async fn wait_job_gone(store: &Store, agent_id: &AgentId) {
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if store
                    .job_rows_exist(AGENT_RESUME_JOB, &[agent_id.0.as_str()])
                    .await
                    .unwrap()
                    .is_empty()
                {
                    return;
                }
                // timing-guard: poll until the `agent.resume` job row disappears
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("agent.resume job row should disappear");
}

#[intent_test_macros::daemon_test]
async fn list_interrupted_hides_seeded_agents() {
    let (_tmp, svc_a, ws, _bus) = setup().await;
    let svc_b = Services::new_isolated(svc_a.store.clone());
    let a1 = create_interrupted_agent(&svc_a, &ws, "Agent 1").await;
    let a2 = create_interrupted_agent(&svc_a, &ws, "Agent 2").await;

    // Before seeding, both handles see both pending interrupted agents.
    assert_eq!(
        svc_a.agent_list_interrupted().await.unwrap()["agents"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        svc_b.agent_list_interrupted().await.unwrap()["agents"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    // After seeding on handle A, BOTH handles hide the seeded agents (no
    // process-local reservation map needed).
    assert_eq!(svc_a.seed_startup_agent_resume_jobs().await.unwrap(), 2);
    assert_eq!(
        svc_a.agent_list_interrupted().await.unwrap()["agents"],
        json!([]),
        "owner handle hides seeded agents"
    );
    assert_eq!(
        svc_b.agent_list_interrupted().await.unwrap()["agents"],
        json!([]),
        "second handle hides seeded agents across processes"
    );

    // Deleting one job row exposes only that agent.
    assert!(svc_a
        .store
        .delete_keyed_job(AGENT_RESUME_JOB, &a1.0)
        .await
        .unwrap());
    let visible = svc_b.agent_list_interrupted().await.unwrap();
    let agents = visible["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0]["agentId"], json!(a1.0));
    assert_ne!(agents[0]["agentId"], json!(a2.0));

    // Clearing all `agent.resume` rows exposes both.
    assert_eq!(svc_a.clear_startup_agent_resume_jobs().await.unwrap(), 1);
    let visible = svc_b.agent_list_interrupted().await.unwrap();
    assert_eq!(visible["agents"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn resume_defers_while_completion_recovery_job_is_pending() {
    let (_tmp, svc, ws, _bus) = setup().await;
    let agent = create_interrupted_agent(&svc, &ws, "Waiting for completion recovery").await;

    // Seed a `completion.child` row with `origin: "recovery"`.
    svc.store
        .ensure_keyed_job(
            COMPLETION_CHILD_JOB_KIND,
            "child-1",
            Duration::ZERO,
            None,
            Some(r#"{"origin":"recovery","watchIds":["w1"]}"#),
        )
        .await
        .unwrap();
    assert_eq!(svc.seed_startup_agent_resume_jobs().await.unwrap(), 1);

    let runner = svc
        .spawn_agent_resume_job_runner_for_test()
        .expect("owner runner");

    // Wait until the runner has attempted the job at least once (and deferred it).
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if let Some(status) = svc
                    .store
                    .job_status(AGENT_RESUME_JOB, &agent.0)
                    .await
                    .unwrap()
                {
                    if status.finished {
                        break;
                    }
                }
                // timing-guard: poll until the `agent.resume` job row disappears
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("agent.resume job should run and defer while completion recovery is pending");

    // The interrupted agent must NOT have been resumed yet.
    assert!(
        svc.store
            .get_interrupted_agent(&agent)
            .await
            .unwrap()
            .is_some(),
        "agent must remain pending while completion recovery row exists"
    );

    // Finish the completion recovery row and age the deferred `agent.resume` row
    // so it runs immediately without sleeping 1 s.
    assert!(svc
        .store
        .delete_keyed_job(COMPLETION_CHILD_JOB_KIND, "child-1")
        .await
        .unwrap());
    assert!(svc
        .store
        .age_job(AGENT_RESUME_JOB, &agent.0, Duration::from_secs(2))
        .await
        .unwrap());
    svc.notify_job_runner();

    wait_job_gone(&svc.store, &agent).await;
    assert!(
        svc.store
            .get_interrupted_agent(&agent)
            .await
            .unwrap()
            .is_none(),
        "agent resumes once completion recovery clears"
    );
    let msgs = svc
        .store
        .get_agent_session_with_transcript(&agent)
        .await
        .unwrap()
        .messages;
    assert_eq!(
        msgs.iter()
            .filter(|m| m
                .metadata
                .as_ref()
                .is_some_and(|v| v["type"] == RESUME_CONTINUATION_METADATA_TYPE))
            .count(),
        1,
        "exactly one continuation delivered"
    );

    runner.abort();
    let _ = runner.await;
}

#[tokio::test]
async fn a_non_host_runner_takes_no_agent_resume_kind() {
    let (_tmp, svc, ws, _bus) = setup().await;
    let agent = create_interrupted_agent(&svc, &ws, "RuntimeHost only").await;
    assert_eq!(svc.seed_startup_agent_resume_jobs().await.unwrap(), 1);

    let non_host = svc.clone().with_runtime_host(false);
    assert!(!non_host.hosts_runtimes());
    let limits = JobLimits {
        poll_min: Duration::from_millis(20),
        poll_max: Duration::from_millis(100),
        ..JobLimits::default()
    };
    if let Some(runner) = non_host.spawn_job_runner(vec![Arc::new(AgentResumeJob)], limits) {
        // timing-guard: observation window proving non-host runner leaves the row untouched
        tokio::time::sleep(Duration::from_millis(150)).await;
        runner.abort();
        let _ = runner.await;
    }

    // The row must remain untouched and the agent must remain pending.
    assert!(svc
        .store
        .job_rows_exist(AGENT_RESUME_JOB, &[agent.0.as_str()])
        .await
        .unwrap()
        .contains(&agent.0));
    assert!(svc
        .store
        .get_interrupted_agent(&agent)
        .await
        .unwrap()
        .is_some());
}

#[intent_test_macros::daemon_test]
async fn a_failed_resume_deletes_row_before_publishing_failure_and_does_not_retry() {
    let (_tmp, svc, ws, bus) = setup().await;
    let agent = create_interrupted_agent(&svc, &ws, "Retired candidate").await;
    // Retiring the agent causes `resume_interrupted_agent` to fail and leave
    // the row pending for manual recovery.
    svc.agent_retire_op(agent.clone(), Some(ws.clone()), None)
        .await
        .unwrap();
    let mut sub = bus.subscribe(SubscriptionFilter {
        event_types: vec![AGENT_UPDATED.to_string()],
        ..Default::default()
    });
    assert_eq!(svc.seed_startup_agent_resume_jobs().await.unwrap(), 1);

    let runner = svc
        .spawn_agent_resume_job_runner_for_test()
        .expect("owner runner");

    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        sub.recv(),
    )
    .await
    .expect("failed resume must publish startupRecoveryFailed")
    .expect("subscription closed");
    assert_eq!(batch[0].data["agentId"], json!(agent.0));
    assert_eq!(batch[0].data["startupRecoveryFailed"], json!(true));

    // Immediately upon receiving `startupRecoveryFailed`, `agent.listInterrupted`
    // must already see the agent (the `agent.resume` row was deleted BEFORE
    // the event was published).
    let listed = svc.agent_list_interrupted().await.unwrap();
    let agents = listed["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0]["agentId"], json!(agent.0));
    assert!(svc
        .store
        .job_rows_exist(AGENT_RESUME_JOB, &[agent.0.as_str()])
        .await
        .unwrap()
        .is_empty());

    // No automatic retry happens.
    // timing-guard: observation window proving failed resume does not re-enqueue
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(svc
        .store
        .job_rows_exist(AGENT_RESUME_JOB, &[agent.0.as_str()])
        .await
        .unwrap()
        .is_empty());

    runner.abort();
    let _ = runner.await;
}

/// Wrapper around [`AgentResumeJob`] that hands its [`intent_store::LeaseLoss`]
/// seam to the test and pauses before delegating to `run_agent_resume_job`.
struct FenceProbeAgentResumeJob {
    loss: Arc<Mutex<Option<Arc<intent_store::LeaseLoss>>>>,
    pause: Arc<intentd_test_support::PausePoint>,
}

impl JobHandler for FenceProbeAgentResumeJob {
    fn spec(&self) -> JobSpec {
        AgentResumeJob.spec()
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let loss = Arc::clone(&self.loss);
        let pause = Arc::clone(&self.pause);
        Box::pin(async move {
            *loss.lock().unwrap() = Some(ctx.lease_loss());
            pause.pause().await;
            ctx.services().run_agent_resume_job(&ctx).await
        })
    }
}

#[tokio::test]
async fn lease_loss_mid_resume_leaves_row_scheduled_for_takeover_and_resumes_once() {
    let (_tmp, svc_a, ws, bus) = setup().await;
    let svc_b = Services::new_isolated(svc_a.store.clone());
    let agent = create_interrupted_agent(&svc_a, &ws, "Takeover candidate").await;
    assert_eq!(svc_a.seed_startup_agent_resume_jobs().await.unwrap(), 1);

    let mut sub = bus.subscribe(SubscriptionFilter {
        event_types: vec![AGENT_UPDATED.to_string()],
        ..Default::default()
    });

    let loss: Arc<Mutex<Option<Arc<intent_store::LeaseLoss>>>> = Arc::default();
    let pause = intentd_test_support::PausePoint::new("agent.resume fence probe");
    let limits = JobLimits {
        poll_min: Duration::from_millis(20),
        poll_max: Duration::from_millis(100),
        ..JobLimits::default()
    };
    let runner_a = svc_a
        .spawn_job_runner(
            vec![Arc::new(FenceProbeAgentResumeJob {
                loss: Arc::clone(&loss),
                pause: Arc::clone(&pause),
            })],
            limits,
        )
        .expect("runner A");

    pause.wait_reached().await;

    // Fire the LeaseLoss seam on runner A before it admits the resume.
    let lease_loss = loss
        .lock()
        .unwrap()
        .take()
        .expect("runner A exposes LeaseLoss");
    let taken = lease_loss.lose().await.expect("lose LeaseLoss");
    pause.release();

    // Give runner A a moment to observe the fired fence and exit the run.
    // timing-guard: allow runner A to observe the fired LeaseLoss fence and exit
    tokio::time::sleep(Duration::from_millis(100)).await;
    runner_a.abort();
    let _ = runner_a.await;
    svc_a.store.release_lease(taken).await.unwrap();

    // Lease loss must NOT delete the `agent.resume` row, must NOT resume the
    // agent, and must NOT emit `startupRecoveryFailed`.
    assert!(
        svc_a
            .store
            .job_rows_exist(AGENT_RESUME_JOB, &[agent.0.as_str()])
            .await
            .unwrap()
            .contains(&agent.0),
        "agent.resume row stays scheduled for takeover after lease loss"
    );
    assert!(
        svc_a
            .store
            .get_interrupted_agent(&agent)
            .await
            .unwrap()
            .is_some(),
        "fenced runner A must not claim the interrupted agent"
    );
    assert!(
        timeout(
            intentd_test_support::test_timeout(Duration::from_millis(50)),
            sub.recv()
        )
        .await
        .is_err(),
        "lease loss must not emit startupRecoveryFailed"
    );

    // Age the row past the retry delay and start runner B to take over.
    assert!(svc_b
        .store
        .age_job(AGENT_RESUME_JOB, &agent.0, Duration::from_secs(60))
        .await
        .unwrap());
    let runner_b = svc_b
        .spawn_agent_resume_job_runner_for_test()
        .expect("runner B");
    wait_job_gone(&svc_b.store, &agent).await;

    assert!(svc_b
        .store
        .get_interrupted_agent(&agent)
        .await
        .unwrap()
        .is_none());
    let msgs = svc_b
        .store
        .get_agent_session_with_transcript(&agent)
        .await
        .unwrap()
        .messages;
    assert_eq!(
        msgs.iter()
            .filter(|m| m
                .metadata
                .as_ref()
                .is_some_and(|v| v["type"] == RESUME_CONTINUATION_METADATA_TYPE))
            .count(),
        1,
        "takeover resumes the agent exactly once"
    );

    runner_b.abort();
    let _ = runner_b.await;
}

#[intent_test_macros::daemon_test]
async fn defers_remote_agent_until_runner_reconnects() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use intent_core::placement::{AgentPlacement, PlatformAvailability};
    use intent_core::remote_launch::{RemoteLaunchNeeds, RemoteLaunchRequest, RemotePlacementView};
    use intent_core::{BoxFuture, Result};

    use crate::feature_ports::{
        RemoteLaunchPort, RemoteResumeReadiness, RemoteRuntime, UnavailableRemoteLaunch,
    };

    struct ReconnectRemotePort {
        ready: Arc<AtomicBool>,
        probes: Arc<AtomicUsize>,
        prepares: Arc<AtomicUsize>,
    }

    impl RemoteLaunchPort for ReconnectRemotePort {
        fn placements<'a>(
            &'a self,
            svc: &'a Services,
        ) -> BoxFuture<'a, Result<PlatformAvailability>> {
            UnavailableRemoteLaunch.placements(svc)
        }

        fn placement_help<'a>(
            &'a self,
            svc: &'a Services,
            workspace_id: &'a WorkspaceId,
            render: intent_core::machine_selection::PlacementHelpRenderer,
        ) -> BoxFuture<'a, Option<String>> {
            UnavailableRemoteLaunch.placement_help(svc, workspace_id, render)
        }

        fn admit<'a>(
            &'a self,
            svc: &'a Services,
            workspace_id: &'a WorkspaceId,
            placement: &'a AgentPlacement,
            needs: &'a RemoteLaunchNeeds,
        ) -> BoxFuture<'a, Result<RemotePlacementView>> {
            UnavailableRemoteLaunch.admit(svc, workspace_id, placement, needs)
        }

        fn launch<'a>(
            &'a self,
            svc: &'a Services,
            request: RemoteLaunchRequest,
        ) -> BoxFuture<'a, Result<()>> {
            UnavailableRemoteLaunch.launch(svc, request)
        }

        fn runtime<'a>(
            &'a self,
            svc: &'a Services,
            agent_id: &'a AgentId,
        ) -> BoxFuture<'a, Result<Arc<RemoteRuntime>>> {
            UnavailableRemoteLaunch.runtime(svc, agent_id)
        }

        fn remote_resume_readiness<'a>(
            &'a self,
            _svc: &'a Services,
            _agent_id: &'a AgentId,
        ) -> BoxFuture<'a, RemoteResumeReadiness> {
            self.probes.fetch_add(1, Ordering::SeqCst);
            let ready = self.ready.load(Ordering::SeqCst);
            Box::pin(async move {
                if ready {
                    RemoteResumeReadiness::Ready
                } else {
                    RemoteResumeReadiness::WaitingForReconnect
                }
            })
        }

        fn prepare_interrupted_resume<'a>(
            &'a self,
            _svc: &'a Services,
            _agent_id: &'a AgentId,
        ) -> BoxFuture<'a, ()> {
            self.prepares.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        }
    }

    let (_tmp, svc, ws, _bus) = setup().await;
    let ready = Arc::new(AtomicBool::new(false));
    let probes = Arc::new(AtomicUsize::new(0));
    let prepares = Arc::new(AtomicUsize::new(0));
    let svc = svc.with_remote_launch_port(Arc::new(ReconnectRemotePort {
        ready: ready.clone(),
        probes: probes.clone(),
        prepares: prepares.clone(),
    }));
    let agent = create_interrupted_agent(&svc, &ws, "Remote Agent").await;
    assert_eq!(svc.seed_startup_agent_resume_jobs().await.unwrap(), 1);

    let limits = JobLimits {
        poll_min: Duration::from_millis(20),
        poll_max: Duration::from_millis(200),
        ..JobLimits::default()
    };
    let runner = svc
        .spawn_job_runner(vec![Arc::new(AgentResumeJob)], limits)
        .expect("runner starts");

    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while probes.load(Ordering::SeqCst) == 0 {
                // timing-guard: poll until agent.resume probes remote readiness
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("agent.resume probes readiness");

    assert!(
        svc.store
            .get_interrupted_agent(&agent)
            .await
            .unwrap()
            .is_some(),
        "interrupted row stays pending while waiting for runner reconnect"
    );
    assert!(
        !svc.store
            .job_rows_exist(AGENT_RESUME_JOB, &[agent.0.as_str()])
            .await
            .unwrap()
            .is_empty(),
        "agent.resume job stays scheduled while waiting for runner reconnect"
    );
    assert_eq!(prepares.load(Ordering::SeqCst), 0);

    ready.store(true, Ordering::SeqCst);
    svc.store
        .age_job(AGENT_RESUME_JOB, &agent.0, Duration::from_secs(2))
        .await
        .unwrap();
    svc.notify_job_runner();

    wait_job_gone(&svc.store, &agent).await;
    assert_eq!(prepares.load(Ordering::SeqCst), 1);
    assert!(
        svc.store
            .get_interrupted_agent(&agent)
            .await
            .unwrap()
            .is_none(),
        "interrupted row is resolved once runner is ready"
    );
    let session = svc
        .store
        .get_agent_session_with_transcript(&agent)
        .await
        .unwrap();
    assert_eq!(
        session
            .messages
            .iter()
            .filter(|m| m
                .metadata
                .as_ref()
                .is_some_and(|v| v["type"] == RESUME_CONTINUATION_METADATA_TYPE))
            .count(),
        1
    );

    runner.abort();
    let _ = runner.await;
}

fn production_text(text: &str) -> &str {
    text.find("#[cfg(test)]\nmod tests")
        .map_or(text, |at| &text[..at])
}

fn collect_src_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n == "tests") {
                continue;
            }
            collect_src_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if !name.starts_with("tests") && name != "keyed_tests.rs" && name != "runtime_tests.rs"
            {
                out.push(path);
            }
        }
    }
}

/// Source lint: symbols deleted by slice 4e must not reappear in production
/// source across the workspace.
#[test]
fn gone_guards_for_slice_4e() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir");
    let mut files = Vec::new();
    for entry in std::fs::read_dir(crates).expect("read crates").flatten() {
        collect_src_files(&entry.path().join("src"), &mut files);
    }

    let forbidden = [
        "startup_resume_candidates",
        "StartupResumeCandidates",
        "prepare_startup_resume",
        "run_startup_resume_sweep",
        "resume_startup_candidates",
        "drain_reconcile",
        "fn resume_interrupted(",
    ];

    let mut violations = Vec::new();
    for file in &files {
        let content = std::fs::read_to_string(file).expect("read source file");
        let prod = production_text(&content);
        for token in forbidden {
            if prod.contains(token) {
                violations.push(format!("{}: contains forbidden `{token}`", file.display()));
            }
        }
        if file.ends_with("intent-app/src/tenant.rs") && prod.contains("struct Recovery") {
            violations.push(format!(
                "{}: contains forbidden `struct Recovery`",
                file.display()
            ));
        }
    }

    assert!(
        violations.is_empty(),
        "slice 4e gone-guard violations:\n{}",
        violations.join("\n")
    );
}
