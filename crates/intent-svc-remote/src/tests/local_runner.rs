//! A starting local runner's quick report, filled from this daemon's own
//! model catalog until the runner's full report is in.

use intent_core::machines::{ExposedMachine, RemoteMachineState};
use intent_core::node_link::{ProviderCapability, ProviderStatus};
use intent_services::feature_api::model_catalog::source_for;

use super::*;
use crate::local_runner::seed_from_own_catalog;

const RUNNER: &str = "runner-1";

/// The runner's row with one `codex` entry, models `stale` or listed.
async fn runner_row(backend: &Backend, stale: bool) {
    let mut caps = capabilities(0);
    caps.providers = vec![ProviderCapability {
        id: "codex".into(),
        visible: true,
        status: ProviderStatus::Unknown,
        models: if stale {
            Vec::new()
        } else {
            vec!["gpt-9".into()]
        },
        model_labels: std::collections::BTreeMap::new(),
        model_effort_levels: std::collections::BTreeMap::new(),
        models_stale: stale,
    }];
    let row = ExposedMachine {
        id: RUNNER.into(),
        name: "This computer (isolated)".into(),
        hosts: vec!["127.0.0.1".into()],
        port: 7443,
        tc_address: None,
        fingerprint: "cd".repeat(32),
        credential_id: ExecutorCredentialId::new(),
        platform: Some(caps.platform),
        observed_at: Some(caps.observed_at.clone()),
        capabilities: Some(caps),
        state: RemoteMachineState::Unreachable,
        added_at: intent_core::now_iso(),
        last_connected_at: None,
        node_protocol: Some(16),
        cloud: None,
    };
    backend
        .store()
        .save_exposed_machine(&row)
        .await
        .expect("saved");
}

fn own_catalog(backend: &Backend, models: &[&str]) {
    let source = source_for("codex").expect("codex has a model source");
    backend.services.models_catalog_for_test().store_for_test(
        "codex",
        &(source.version_key)(),
        models
            .iter()
            .map(|id| json!({ "id": id, "provider": "codex" }))
            .collect(),
    );
}

async fn runner_models(backend: &Backend) -> Vec<String> {
    let row = backend
        .store()
        .get_exposed_machine(RUNNER)
        .await
        .unwrap()
        .unwrap();
    row.capabilities.unwrap().providers[0].models.clone()
}

#[tokio::test]
async fn a_model_this_daemon_lists_is_listed_on_the_starting_runner() {
    let backend = Backend::new().await;
    runner_row(&backend, true).await;
    own_catalog(&backend, &["gemini-4-neon", "gpt-9"]);

    assert!(seed_from_own_catalog(&backend.services, RUNNER, "codex", Some("gemini-4-neon")).await);
    assert_eq!(runner_models(&backend).await, ["gemini-4-neon"]);
}

#[tokio::test]
async fn the_row_is_kept_when_the_own_catalog_cannot_answer() {
    let backend = Backend::new().await;
    runner_row(&backend, true).await;
    own_catalog(&backend, &["gpt-9"]);

    // A model this daemon does not list, or no model asked for.
    assert!(!seed_from_own_catalog(&backend.services, RUNNER, "codex", Some("unknown-1")).await);
    assert!(!seed_from_own_catalog(&backend.services, RUNNER, "codex", None).await);
    // A provider the runner does not offer (switched off there).
    assert!(!seed_from_own_catalog(&backend.services, RUNNER, "claude-code", Some("gpt-9")).await);
    assert!(runner_models(&backend).await.is_empty());
}

#[tokio::test]
async fn a_full_report_answers_for_itself() {
    let backend = Backend::new().await;
    runner_row(&backend, false).await;
    own_catalog(&backend, &["gemini-4-neon"]);

    assert!(
        !seed_from_own_catalog(&backend.services, RUNNER, "codex", Some("gemini-4-neon")).await
    );
    assert_eq!(runner_models(&backend).await, ["gpt-9"]);
}

#[tokio::test]
async fn fills_for_two_models_both_stay() {
    let backend = Backend::new().await;
    runner_row(&backend, true).await;
    own_catalog(&backend, &["gemini-4-neon", "gpt-9"]);

    assert!(seed_from_own_catalog(&backend.services, RUNNER, "codex", Some("gemini-4-neon")).await);
    assert!(seed_from_own_catalog(&backend.services, RUNNER, "codex", Some("gpt-9")).await);
    assert_eq!(runner_models(&backend).await, ["gemini-4-neon", "gpt-9"]);
}

/// The fill's write applies only to the row it read: a report recorded
/// since (here the runner's full one) is kept.
#[tokio::test]
async fn a_conditional_write_keeps_a_report_recorded_since() {
    let backend = Backend::new().await;
    runner_row(&backend, true).await;
    let store = backend.store();
    let read = store.get_exposed_machine(RUNNER).await.unwrap().unwrap();
    let mut full = read.capabilities.clone().unwrap();
    full.providers[0].models = vec!["gpt-9".into()];
    full.providers[0].models_stale = false;
    full.observed_at = "2099-01-01T00:00:00Z".into();
    assert!(store
        .record_exposed_machine_capabilities(RUNNER, &full)
        .await
        .unwrap());

    let mut seeded = read.capabilities.unwrap();
    seeded.providers[0].models = vec!["gemini-4-neon".into()];
    let stale = read.observed_at.unwrap();
    assert!(!store
        .record_exposed_machine_capabilities_if_observed(RUNNER, &seeded, &stale)
        .await
        .unwrap());
    assert_eq!(runner_models(&backend).await, ["gpt-9"]);
}

/// A runner that was already running and stops answering is refused
/// without its log: its warnings date from its own start, not this failure
/// (the intent1 re-test read a stale cgroup warning as the cause). A runner
/// this create started, or one that answers without a port, quotes its log
/// of the current run.
#[tokio::test]
async fn only_a_runner_logs_this_run_is_quoted() {
    use crate::local_runner::{wait_listening, LocalRunner, Start};
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("serve.log"),
        "2026-12-08T20:16:58Z WARN intentd: workload memory containment unavailable\n",
    )
    .unwrap();
    let runner = &LocalRunner::default();
    let path = dir.path();
    let now = tokio::time::Instant::now();
    let refusal = |start| async move {
        wait_listening(runner, path, now, start)
            .await
            .unwrap_err()
            .to_string()
    };

    let silent = refusal(Start::Unresponsive).await;
    assert!(!silent.contains("memory containment"), "{silent}");
    assert!(silent.contains("did not answer"), "{silent}");
    for start in [Start::Spawned, Start::NoPort] {
        let quoted = refusal(start).await;
        assert!(quoted.contains("memory containment"), "{quoted}");
    }
}

/// A runner start failure reads as its cause, without the "internal error:"
/// prefix of the error type (the intent1 re-test read "did not start:
/// internal error: the runner's intentd did not answer within 60s").
#[test]
fn a_start_failure_is_quoted_without_the_internal_error_prefix() {
    use crate::local_runner::{start_refusal, LocalRunner};
    let cause =
        intent_core::Error::Internal("the runner's intentd did not answer within 60s".into());
    let message = start_refusal(&LocalRunner::default(), &cause).to_string();
    assert!(
        message.contains("The local runner did not start: the runner's intentd did not answer"),
        "{message}"
    );
    assert!(!message.contains("internal error"), "{message}");
}

/// Whether process `pid` still exists, as a zombie too.
#[cfg(unix)]
fn exists(pid: u32) -> bool {
    let pid = libc::pid_t::try_from(pid).unwrap();
    // SAFETY: signal 0 only checks that the process exists.
    unsafe { libc::kill(pid, 0) == 0 }
}

/// A runner that exits is reaped at once, not left a zombie until the next
/// start (the intent1 re-test found a killed runner as a zombie).
#[cfg(unix)]
#[tokio::test]
async fn a_runner_that_exits_is_reaped_at_once() {
    use crate::local_runner::RunnerProcess;
    let child = tokio::process::Command::new("sh")
        .args(["-c", "exit 3"])
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    let mut runner = RunnerProcess::watch(child);
    assert!(runner.ended(std::time::Duration::from_secs(10)).await);
    assert!(
        runner.exited().unwrap().contains('3'),
        "{:?}",
        runner.exited()
    );
    assert!(!exists(pid), "the exited runner {pid} is still a process");
}

/// A kill ends the runner and reaps it; one asked to stop with a grace
/// period is killed when it outlasts it.
#[cfg(unix)]
#[tokio::test]
async fn a_killed_runner_is_reaped() {
    use crate::local_runner::RunnerProcess;
    for grace in [
        std::time::Duration::ZERO,
        std::time::Duration::from_millis(200),
    ] {
        let child = tokio::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        let mut runner = RunnerProcess::watch(child);
        runner.kill_after(grace);
        assert!(runner.ended(std::time::Duration::from_secs(10)).await);
        assert!(!exists(pid), "the killed runner {pid} is still a process");
    }
}

/// The runner is where "This computer" runs isolated agents, not a place
/// of its own: the ordered list does not name it, a reorder is whole
/// without it, and it stays an exposed machine for the agents that run on it.
#[tokio::test]
async fn the_paired_runner_is_not_a_row_of_the_ordered_list() {
    let backend = Backend::new().await;
    runner_row(&backend, false).await;
    let mut other = backend
        .store()
        .get_exposed_machine(RUNNER)
        .await
        .unwrap()
        .unwrap();
    other.id = "studio-1".into();
    other.name = "Mac Studio".into();
    other.credential_id = ExecutorCredentialId::new();
    backend.store().save_exposed_machine(&other).await.unwrap();
    let data = tempfile::tempdir().unwrap();
    let runner_dir = data.path().join(crate::local_runner::DIR);
    std::fs::create_dir_all(&runner_dir).unwrap();
    std::fs::write(
        runner_dir.join("runner.json"),
        json!({ "nodeId": RUNNER }).to_string(),
    )
    .unwrap();
    let feature = backend.services.remote_feature().unwrap();
    feature.local_runner.configure(data.path());

    let studio = json!({ "kind": "machine", "nodeId": "studio-1" });
    let runner = json!({ "kind": "machine", "nodeId": RUNNER });
    let local = json!({ "kind": "local" });
    let keys = |list: &Value| -> Vec<Value> {
        list["order"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let mut key = row.clone();
                let obj = key.as_object_mut().unwrap();
                obj.remove("name");
                obj.remove("role");
                key
            })
            .collect()
    };

    let listed = backend.call("order", json!({})).await.unwrap();
    assert_eq!(keys(&listed), [local.clone(), studio.clone()], "{listed}");
    let walk = crate::order::walk_order(&backend.services, false)
        .await
        .unwrap();
    assert_eq!(
        walk.len(),
        2,
        "the walk has no row for the runner: {walk:?}"
    );

    let moved = backend
        .call("setOrder", json!({ "order": [studio, local] }))
        .await
        .unwrap();
    assert_eq!(keys(&moved).len(), 2, "{moved}");
    assert_eq!(moved["order"][0]["nodeId"], "studio-1", "{moved}");

    let stale = backend
        .call(
            "setOrder",
            json!({ "order": [{ "kind": "local" }, { "kind": "machine", "nodeId": "studio-1" }, runner] }),
        )
        .await
        .unwrap_err();
    let intent_core::Error::RemoteMachine(failure) = &stale else {
        panic!("expected order-stale, got {stale:?}");
    };
    assert_eq!(failure.data["code"], "order-stale", "{stale:?}");

    // The runner stays an exposed machine, marked so a client never offers
    // it as a place to start on.
    let machines = backend.call("list", json!({})).await.unwrap();
    let row = |id: &str| {
        machines["machines"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == id)
            .unwrap_or_else(|| panic!("{id} is listed: {machines}"))
    };
    assert_eq!(row(RUNNER)["localRunner"], true, "{machines}");
    assert!(row("studio-1").get("localRunner").is_none(), "{machines}");

    // What agents are told to choose from agrees with the list they can
    // confirm it against.
    let models = backend.call("models", json!({})).await.unwrap();
    let help = backend
        .services
        .feature_remote_launch_port()
        .placement_help(
            &backend.services,
            &WorkspaceId::from("ws-help"),
            intent_core::machine_selection::exposed_machines_help,
        )
        .await
        .expect("the other machine is listed");
    for told in [models.to_string(), help] {
        assert!(told.contains("Mac Studio"), "{told}");
        assert!(!told.contains("This computer (isolated)"), "{told}");
    }
}

/// A transfer copies the runners the user manages, not the runner that
/// "This computer" starts for isolated agents: the export neither lists
/// it nor asks it for an invite.
#[tokio::test]
async fn a_transfer_export_leaves_out_the_paired_runner() {
    let backend = Backend::new().await;
    runner_row(&backend, false).await;
    let mut other = backend
        .store()
        .get_exposed_machine(RUNNER)
        .await
        .unwrap()
        .unwrap();
    other.id = "studio-1".into();
    other.name = "Mac Studio".into();
    other.hosts = vec!["192.0.2.7".into()];
    other.credential_id = ExecutorCredentialId::new();
    backend.store().save_exposed_machine(&other).await.unwrap();
    let data = tempfile::tempdir().unwrap();
    let runner_dir = data.path().join(crate::local_runner::DIR);
    std::fs::create_dir_all(&runner_dir).unwrap();
    std::fs::write(
        runner_dir.join("runner.json"),
        json!({ "nodeId": RUNNER }).to_string(),
    )
    .unwrap();
    backend
        .services
        .remote_feature()
        .unwrap()
        .local_runner
        .configure(data.path());

    for include_invites in [false, true] {
        let exported = backend
            .call(
                "transferExport",
                json!({ "includeInvites": include_invites }),
            )
            .await
            .unwrap();
        let ids: Vec<&str> = exported["runners"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["studio-1"], "{exported}");
        assert!(
            !exported.to_string().contains(RUNNER),
            "no entry, invite or order key names the runner: {exported}"
        );
    }
}

fn runner_params(machine: &Machine) -> crate::methods::AddParams {
    crate::methods::AddParams {
        machine_id: machine.id(),
        name: "This computer (isolated)".into(),
        hosts: vec!["127.0.0.1".into()],
        port: machine.port,
        tc_address: None,
        fingerprint: machine.certificate.fingerprint256.clone(),
        credential_id: machine.credential.id.as_str().to_owned(),
        token: machine.token.clone(),
    }
}

/// The first pairing announces the list as the add saves the runner's row:
/// that list already leaves the runner out, so a client that follows the
/// events never shows it.
#[tokio::test]
async fn the_first_pairing_never_announces_the_runner_as_a_row() {
    let backend = Backend::new().await;
    let mut machine = backend.machine().await;
    let data = tempfile::tempdir().unwrap();
    let dir = data.path().join(crate::local_runner::DIR);
    std::fs::create_dir_all(&dir).unwrap();
    let feature = backend.services.remote_feature().unwrap();
    feature.local_runner.configure(data.path());
    let mut sub = backend
        .bus
        .subscribe(intent_services::feature_api::SubscriptionFilter {
            event_types: vec![intent_core::events::REMOTE_MACHINE_CHANGED.to_owned()],
            ..Default::default()
        });

    let node_id =
        crate::local_runner::adopt(feature, &backend.services, &dir, runner_params(&machine))
            .await
            .unwrap();
    machine.accept().await.closed_by_head().await;
    assert_eq!(feature.local_runner.paired(), Some(node_id));

    let mut added = None;
    let announced = tokio::time::timeout(wait(), async {
        loop {
            for event in sub.recv().await.expect("subscription open") {
                if event.data.get("order").is_some() {
                    return event.data;
                }
                if event.data["machine"]["id"] == machine.id() {
                    added = Some(event.data);
                }
            }
        }
    })
    .await
    .expect("the add announces the list");
    let added = added.expect("the add announces the machine first");
    assert_eq!(added["machine"]["localRunner"], true, "{added}");
    assert_eq!(
        announced["order"].as_array().unwrap().len(),
        1,
        "only \"This computer\": {announced}"
    );
    assert_eq!(announced["order"][0]["kind"], "local", "{announced}");
}

/// A pairing whose add saves no row leaves the saved machine id as it was:
/// none, or the one of the runner paired before.
#[tokio::test]
async fn a_failed_pairing_keeps_the_saved_machine_id() {
    let backend = Backend::new().await;
    let machine = backend.machine().await;
    machine.stop().await;
    let feature = backend.services.remote_feature().unwrap();
    for before in [None, Some(json!({ "nodeId": "runner-0" }).to_string())] {
        let dir = tempfile::tempdir().unwrap();
        let saved = dir.path().join("runner.json");
        if let Some(before) = &before {
            std::fs::write(&saved, before).unwrap();
        }
        crate::local_runner::adopt(
            feature,
            &backend.services,
            dir.path(),
            runner_params(&machine),
        )
        .await
        .unwrap_err();
        assert_eq!(std::fs::read_to_string(&saved).ok(), before);
    }
}
