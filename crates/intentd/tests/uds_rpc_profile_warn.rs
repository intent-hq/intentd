//! Per-RPC profiling WARN integration test (expensive-RPC guardrail).
//!
//! Launches the REAL `intentd serve` daemon over UDS with the profiling
//! thresholds lowered via env (`INTENTD_RPC_STATEMENT_WARN_THRESHOLD=0`,
//! `INTENTD_RPC_DURATION_WARN_MS=0`), drives a normal `workspace.list`
//! dispatch, and asserts the daemon logs exactly one statement-budget WARN
//! and one duration-budget WARN naming the method. A second daemon with the
//! default thresholds proves normal traffic logs neither. Logging only — no
//! wire-contract assertions beyond the standard response envelope.

#![cfg(unix)]

use crate::common;

use intentd_test_support::GuardedChild;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::time::timeout;

struct Daemon {
    child: GuardedChild,
    /// Swept after `Drop` reaps the child (fields drop after `drop()` runs).
    data_dir: tempfile::TempDir,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill_tree();
    }
}

/// Spawn the real daemon with stderr (the tracing stderr layer) captured to
/// `data_dir/daemon.log`, plus the given extra env vars.
fn spawn_daemon(prefix: &str, envs: &[(&str, &str)]) -> (Daemon, PathBuf, PathBuf) {
    // Keep the data dir short so `data_dir/intentd.sock` fits within SUN_LEN.
    let data_dir_guard = common::test_tempdir_in("/tmp", &format!("{prefix}-"));
    let data_dir = data_dir_guard.path().to_path_buf();
    let socket = data_dir.join("intentd.sock");
    let log_path = data_dir.join("daemon.log");
    let log = std::fs::File::create(&log_path).expect("create daemon log");
    let workspaces_dir = data_dir.join("workspaces");
    std::fs::create_dir_all(&workspaces_dir).expect("mkdir hermetic workspaces dir");
    let mut cmd = common::hermetic_serve_command(&data_dir);
    cmd.env("INTENTD_DATA_DIR", &data_dir)
        .env("INTENTD_WORKSPACES_DIR", &workspaces_dir)
        .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::from(log));
    for (k, v) in envs {
        cmd.env(k, v);
    }
    common::hermetic_fixture_identity(&mut cmd, &data_dir);
    let child = GuardedChild::spawn(&mut cmd).expect("spawn intentd serve");
    (
        Daemon {
            child,
            data_dir: data_dir_guard,
        },
        socket,
        log_path,
    )
}

async fn await_socket(socket: &Path) -> bool {
    timeout(common::daemon_startup_timeout(), async {
        loop {
            if common::daemon_is_ready(socket).await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .is_ok()
}

async fn rpc(socket: &PathBuf, method: &str) -> Value {
    rpc_with_params(socket, method, json!({})).await
}

async fn rpc_with_params(socket: &PathBuf, method: &str, params: Value) -> Value {
    let stream = UnixStream::connect(socket).await.expect("connect uds");
    let (read_half, mut write_half) = stream.into_split();
    let frame = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
    let mut line = serde_json::to_string(&frame).unwrap();
    line.push('\n');
    write_half.write_all(line.as_bytes()).await.unwrap();
    write_half.flush().await.unwrap();
    let mut reader = BufReader::new(read_half);
    let mut buf = String::new();
    timeout(common::rpc_read_timeout(), reader.read_line(&mut buf))
        .await
        .expect("rpc timed out")
        .expect("read rpc response");
    serde_json::from_str(buf.trim_end()).expect("invalid JSON frame")
}

/// Strip ANSI escape sequences (the stderr fmt layer colors its output even
/// when redirected to a file) so needles like `method=workspace.list` match.
fn strip_ansi(log: &str) -> String {
    let mut out = String::with_capacity(log.len());
    let mut chars = log.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// Count log lines containing all of `needles` (ANSI codes stripped).
fn count_lines(log: &str, needles: &[&str]) -> usize {
    strip_ansi(log)
        .lines()
        .filter(|line| needles.iter().all(|n| line.contains(n)))
        .count()
}

/// Read the daemon log until `done` holds or the RPC timeout passes. The
/// WARNs are emitted on span close, before the response frame is written, but
/// this absorbs stderr write scheduling.
async fn wait_for_log(log_path: &Path, done: impl Fn(&str) -> bool) -> String {
    let deadline = tokio::time::Instant::now() + common::rpc_read_timeout();
    loop {
        let log = std::fs::read_to_string(log_path).expect("read daemon log");
        if done(&log) || tokio::time::Instant::now() >= deadline {
            return log;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn lowered_thresholds_fire_statement_and_duration_warns() {
    let (_daemon, socket, log_path) = spawn_daemon(
        "itdp-warn",
        &[
            ("INTENTD_RPC_STATEMENT_WARN_THRESHOLD", "0"),
            ("INTENTD_RPC_DURATION_WARN_MS", "0"),
        ],
    );
    assert!(await_socket(&socket).await, "daemon did not start");

    let resp = rpc(&socket, "workspace.list").await;
    assert!(resp["result"]["workspaces"].is_array(), "resp: {resp}");

    let log = wait_for_log(&log_path, |log| {
        count_lines(
            log,
            &["exceeded SQL statement budget", "method=workspace.list"],
        ) >= 1
            && count_lines(log, &["exceeded duration budget", "method=workspace.list"]) >= 1
    })
    .await;

    assert_eq!(
        count_lines(
            &log,
            &["exceeded SQL statement budget", "method=workspace.list"]
        ),
        1,
        "expected exactly one statement-budget WARN, log:\n{log}"
    );
    assert_eq!(
        count_lines(&log, &["exceeded duration budget", "method=workspace.list"]),
        1,
        "expected exactly one duration-budget WARN, log:\n{log}"
    );
}

/// Send `frames` in order on ONE UDS connection, returning each response.
async fn rpc_session(socket: &PathBuf, frames: &[Value]) -> Vec<Value> {
    let stream = UnixStream::connect(socket).await.expect("connect uds");
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut responses = Vec::new();
    for frame in frames {
        let mut line = serde_json::to_string(frame).unwrap();
        line.push('\n');
        write_half.write_all(line.as_bytes()).await.unwrap();
        write_half.flush().await.unwrap();
        let mut buf = String::new();
        timeout(common::rpc_read_timeout(), reader.read_line(&mut buf))
            .await
            .expect("rpc timed out")
            .expect("read rpc response");
        responses.push(serde_json::from_str(buf.trim_end()).expect("invalid JSON frame"));
    }
    responses
}

/// The 2026-12-20 intent1 retry storm logged hundreds of slow
/// `workspace.list` WARNs that did not say who sent them (intent-hq/intent#11812).
/// Every profiling WARN now names the transport, the daemon's connection id
/// and the `client.hello` client id, so a log reader can count calls per client.
#[tokio::test]
async fn profile_warns_name_the_calling_client() {
    let (_daemon, socket, log_path) = spawn_daemon(
        "itdp-who",
        &[
            ("INTENTD_RPC_STATEMENT_WARN_THRESHOLD", "0"),
            ("INTENTD_RPC_DURATION_WARN_MS", "0"),
        ],
    );
    assert!(await_socket(&socket).await, "daemon did not start");

    let responses = rpc_session(
        &socket,
        &[
            json!({ "jsonrpc": "2.0", "id": 1, "method": "client.hello", "params": { "name": "profile-test" } }),
            json!({ "jsonrpc": "2.0", "id": 2, "method": "workspace.list", "params": {} }),
        ],
    )
    .await;
    let client_id = responses[0]["result"]["clientId"]
        .as_str()
        .unwrap_or_else(|| panic!("hello minted no clientId: {}", responses[0]))
        .to_string();
    assert!(
        responses[1]["result"]["workspaces"].is_array(),
        "resp: {}",
        responses[1]
    );

    let client_needle = format!("client_id=\"{client_id}\"");
    let needles = |budget: &'static str| {
        [
            budget,
            "method=workspace.list",
            "transport=\"uds\"",
            "conn_id=",
            client_needle.as_str(),
        ]
    };
    let log = wait_for_log(&log_path, |log| {
        count_lines(log, &needles("exceeded SQL statement budget")) >= 1
            && count_lines(log, &needles("exceeded duration budget")) >= 1
    })
    .await;

    assert_eq!(
        count_lines(&log, &needles("exceeded SQL statement budget")),
        1,
        "statement-budget WARN must name transport, connection and client, log:\n{log}"
    );
    assert_eq!(
        count_lines(&log, &needles("exceeded duration budget")),
        1,
        "duration-budget WARN must name transport, connection and client, log:\n{log}"
    );
}

#[tokio::test]
async fn default_thresholds_stay_quiet_for_normal_traffic() {
    let (_daemon, socket, log_path) = spawn_daemon("itdp-quiet", &[]);
    assert!(await_socket(&socket).await, "daemon did not start");

    let resp = rpc(&socket, "workspace.list").await;
    assert!(resp["result"]["workspaces"].is_array(), "resp: {resp}");

    // The warn (were it wrongly emitted) lands on stderr before the response
    // frame is written, so a single read after the response is sufficient.
    let log = std::fs::read_to_string(&log_path).expect("read daemon log");
    assert_eq!(
        count_lines(&log, &["intentd::rpc_profile"]),
        0,
        "expected no profiling WARNs, log:\n{log}"
    );
}

struct TempRepo(PathBuf, #[expect(dead_code)] tempfile::TempDir);

/// Create a temporary git repo (initial commit on `main`) carrying the given
/// `.intent/config.json` contents.
fn create_repo_with_config(config: &str) -> TempRepo {
    let repo_dir = common::test_tempdir("itdp-repo-");
    let repo_path = repo_dir.path().to_path_buf();
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(&repo_path)
            .output()
            .expect("spawn git");
        assert!(out.status.success(), "git {args:?} failed: {out:?}");
    };
    git(&["init", "--initial-branch=main"]);
    git(&["config", "user.email", "test@example.com"]);
    git(&["config", "user.name", "Test User"]);
    let intent_dir = repo_path.join(".intent");
    std::fs::create_dir_all(&intent_dir).expect("mkdir .intent");
    std::fs::write(intent_dir.join("config.json"), config).expect("write config");
    std::fs::write(repo_path.join("README.md"), "test").expect("write README");
    git(&["add", "."]);
    git(&["commit", "-m", "Initial commit"]);
    TempRepo(repo_path, repo_dir)
}

/// Regression test for intent-hq/monorepo#1778: the first `script.list` for a
/// fresh workspace bootstraps repo-config scripts, and used to persist each
/// one individually (1 × `get_workspace` + N × `upsert_script`), so any repo with
/// ≥ 25 configured scripts tripped the default statement budget on that first
/// call. The bootstrap now persists in chunked batched upserts (2048 rows per
/// statement), keeping the dispatch at ~2 statements for any plausible config
/// size.
#[tokio::test]
async fn script_list_bootstrap_stays_within_statement_budget() {
    // Default thresholds: with 30 configured scripts the pre-fix bootstrap
    // executed 31 statements — over the default budget of 25.
    let (_daemon, socket, log_path) = spawn_daemon("itdp-boot", &[]);
    assert!(await_socket(&socket).await, "daemon did not start");

    let scripts: Vec<Value> = (0..30)
        .map(|i| json!({ "name": format!("script-{i}"), "command": format!("echo {i}"), "mode": "command" }))
        .collect();
    let repo = create_repo_with_config(&json!({ "scripts": scripts }).to_string());

    let resp = rpc_with_params(
        &socket,
        "workspace.create",
        json!({ "repositoryPath": repo.0.to_str().unwrap() }),
    )
    .await;
    let workspace_id = resp["result"]["workspace"]["id"]
        .as_str()
        .expect("workspace id")
        .to_string();

    // Regression test for intent-hq/monorepo#2672: `workspace.create` is a
    // legitimately compound op (39-40 statements) and sits on the compound-op
    // statement tier (budget 50), so at default thresholds it must not trip
    // the statement budget.
    let log = std::fs::read_to_string(&log_path).expect("read daemon log");
    assert_eq!(
        count_lines(
            &log,
            &["exceeded SQL statement budget", "method=workspace.create"]
        ),
        0,
        "workspace.create exceeded the compound statement budget, log:\n{log}"
    );

    // First script.list triggers the repo-config bootstrap.
    let resp = rpc_with_params(
        &socket,
        "script.list",
        json!({ "workspaceId": workspace_id }),
    )
    .await;
    let listed = resp["result"]["scripts"].as_array().expect("scripts array");
    assert_eq!(listed.len(), 30, "all repo-config scripts seeded");

    // The statement-budget WARN (were it wrongly emitted) lands on stderr
    // before the response frame is written, so a single read is sufficient.
    let log = std::fs::read_to_string(&log_path).expect("read daemon log");
    assert_eq!(
        count_lines(
            &log,
            &["exceeded SQL statement budget", "method=script.list"]
        ),
        0,
        "script.list bootstrap exceeded the statement budget, log:\n{log}"
    );
}

/// Regression test for intent-hq/monorepo#3018: `agent.getSubscriptions`
/// used to call `get_agent_session_with_transcript` for every agent present in the payload
/// (caller + watch children + delegation-group members) just to read
/// `status`, hydrating each agent's FULL message log — 2 statements per
/// present agent, with dispatch duration scaling with the watched agents'
/// transcript sizes. The `agentStatuses` map is now built from one batched
/// `SELECT id, status ... WHERE id IN (...)`, so the dispatch executes a
/// single statement regardless of watch fan-out or transcript size. A
/// statement threshold of 1 pins that: the pre-fix shape (≥ 2 statements
/// even for a bare caller with no watches) fires the WARN, the batched
/// shape stays quiet.
#[tokio::test]
async fn get_subscriptions_stays_within_statement_budget() {
    let (_daemon, socket, log_path) = spawn_daemon(
        "itdp-subs",
        &[("INTENTD_RPC_STATEMENT_WARN_THRESHOLD", "1")],
    );
    assert!(await_socket(&socket).await, "daemon did not start");

    let repo = create_repo_with_config("{}");
    let resp = rpc_with_params(
        &socket,
        "workspace.create",
        json!({ "repositoryPath": repo.0.to_str().unwrap() }),
    )
    .await;
    let workspace_id = resp["result"]["workspace"]["id"]
        .as_str()
        .expect("workspace id")
        .to_string();

    let resp = rpc_with_params(
        &socket,
        "agent.create",
        json!({ "workspaceId": workspace_id, "name": "Subs Agent", "model": "sonnet4.5", "provider": "auggie" }),
    )
    .await;
    let agent_id = resp["result"]["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();

    // Give the caller a transcript — the payload the pre-fix per-agent
    // `get_agent_session_with_transcript` loop needlessly hydrated.
    for i in 0..5 {
        let role = if i % 2 == 0 { "user" } else { "assistant" };
        let resp = rpc_with_params(
            &socket,
            "agent.appendMessage",
            json!({
                "workspaceId": workspace_id,
                "agentId": agent_id,
                "role": role,
                "contentBlocks": [{ "type": "text", "text": format!("message {i}") }],
            }),
        )
        .await;
        assert!(resp["error"].is_null(), "append failed: {resp}");
    }

    let resp = rpc_with_params(
        &socket,
        "agent.getSubscriptions",
        json!({ "workspaceId": workspace_id, "agentId": agent_id }),
    )
    .await;
    assert!(resp["result"]["subscriptions"].is_array(), "resp: {resp}");
    assert!(
        resp["result"]["agentStatuses"][agent_id.as_str()].is_string(),
        "caller status present in agentStatuses, resp: {resp}"
    );

    // The WARN (were it wrongly emitted) lands on stderr before the response
    // frame is written, so a single read after the response is sufficient.
    let log = std::fs::read_to_string(&log_path).expect("read daemon log");
    assert_eq!(
        count_lines(
            &log,
            &[
                "exceeded SQL statement budget",
                "method=agent.getSubscriptions"
            ]
        ),
        0,
        "agent.getSubscriptions exceeded the lowered statement budget, log:\n{log}"
    );
}

/// Regression test for intent-hq/monorepo#3540: every queue mutation
/// persists the agent's WHOLE queue write-through, and the persist used to
/// insert one row per statement — so the Nth send/queue against an N-entry
/// queue cost O(N) statements (150 statements / 1.2s observed on a single
/// `agent.sendMessage` at coordinator fan-out scale). The snapshot insert is
/// now a chunked bulk statement, keeping every queue mutation at a flat
/// statement count regardless of queue depth.
///
/// Hermetic shape: the workspace is archived, whose send/drain gates park
/// AUTOMATIC-origin entries (no provider turn ever spawns). Seed 39 durable
/// automatic rows and restart to rehydrate them, then make 40 measured
/// `agent.sendToTask` calls. These UDS calls carry the local human stamp, so
/// they merge into one additional row: every mutation persists 40 real rows.
/// Pre-fix these dispatches ran 40+ statements (DELETE + one INSERT per entry),
/// tripping the default budget of 25 — the batched shape stays at a handful
/// per call. `agent.queueMessage` cannot serve here: its entries are
/// user-origin (PROTOCOL §5.5), which the archived gate exempts, so each
/// call would revive the workspace and drive a (non-hermetic) provider turn.
#[tokio::test]
async fn queue_mutations_stay_within_statement_budget_at_depth() {
    let (mut daemon, socket, log_path) = spawn_daemon("itdp-queue", &[]);
    assert!(await_socket(&socket).await, "daemon did not start");

    let repo = create_repo_with_config("{}");
    let resp = rpc_with_params(
        &socket,
        "workspace.create",
        json!({ "repositoryPath": repo.0.to_str().unwrap() }),
    )
    .await;
    let workspace_id = resp["result"]["workspace"]["id"]
        .as_str()
        .expect("workspace id")
        .to_string();

    let resp = rpc_with_params(
        &socket,
        "agent.create",
        json!({ "workspaceId": workspace_id, "name": "Queue Agent", "model": "sonnet4.5", "provider": "auggie" }),
    )
    .await;
    let agent_id = resp["result"]["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();

    // A task note assigned to the agent so `agent.sendToTask` resolves it
    // as the assignee.
    let resp = rpc_with_params(
        &socket,
        "note.create",
        json!({ "workspaceId": workspace_id, "title": "Queue Task", "content": "Queue depth" }),
    )
    .await;
    let task_note_id = resp["result"]["note"]["id"]
        .as_str()
        .expect("note id")
        .to_string();
    let resp = rpc_with_params(
        &socket,
        "task.markAsTask",
        json!({ "workspaceId": workspace_id, "noteId": task_note_id, "status": "in_progress" }),
    )
    .await;
    assert!(resp["error"].is_null(), "markAsTask failed: {resp}");
    let resp = rpc_with_params(
        &socket,
        "task.assignAgent",
        json!({ "workspaceId": workspace_id, "noteId": task_note_id, "agentId": agent_id }),
    )
    .await;
    assert!(resp["error"].is_null(), "assignAgent failed: {resp}");

    // Archive the workspace so automatic sends park instead of draining
    // into a (non-hermetic) provider turn.
    let resp = rpc_with_params(
        &socket,
        "workspace.archive",
        json!({ "workspaceId": workspace_id }),
    )
    .await;
    assert!(resp["error"].is_null(), "workspace archive failed: {resp}");

    // Seed while stopped so no in-memory snapshot can overwrite the fixture.
    // These are genuine automatic entries, not human metadata masquerading as
    // system messages at an authenticated RPC front door.
    daemon
        .child
        .kill_tree()
        .expect("reap daemon before seeding");
    let data_dir = daemon.data_dir.path();
    let store = intent_store::Store::open(&data_dir.join("intentd.db"))
        .await
        .unwrap();
    let queued_at = intent_core::now_iso();
    let rows: Vec<_> = (0..39)
        .map(|i| {
            let id = format!("automatic-{i}");
            intent_store::AgentQueueRow {
                id: id.clone(),
                agent_id: intent_core::AgentId::from(agent_id.as_str()),
                position: i,
                payload: json!({
                    "id": id, "turnId": id, "content": format!("automatic message {i}"),
                    "queuedAt": queued_at, "messageMetadata": {"source": "system"},
                    "userOrigin": false,
                }),
                created_at: queued_at.clone(),
                turn_id: id,
            }
        })
        .collect();
    store
        .replace_agent_queue(&intent_core::AgentId::from(agent_id.as_str()), &rows)
        .await
        .unwrap();
    store.close().await;
    let log = std::fs::OpenOptions::new()
        .append(true)
        .open(&log_path)
        .unwrap();
    daemon.child = GuardedChild::spawn(
        common::hermetic_serve_command(data_dir)
            .env("INTENTD_DATA_DIR", data_dir)
            .env("INTENTD_WORKSPACES_DIR", data_dir.join("workspaces"))
            .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
            .stdout(Stdio::null())
            .stderr(Stdio::from(log)),
    )
    .expect("restart seeded daemon");
    assert!(
        await_socket(&socket).await,
        "restarted daemon did not start"
    );
    let restored = rpc_with_params(
        &socket,
        "agent.getQueue",
        json!({"workspaceId": workspace_id, "agentId": agent_id}),
    )
    .await;
    assert_eq!(restored["result"]["queue"].as_array().unwrap().len(), 39);

    let mut human_id = None;
    for i in 0..40 {
        let resp = rpc_with_params(
            &socket,
            "agent.sendToTask",
            json!({
                "workspaceId": workspace_id,
                "taskNoteId": task_note_id,
                "message": format!("queued message {i}"),
            }),
        )
        .await;
        assert!(resp["error"].is_null(), "sendToTask {i} failed: {resp}");
        assert_eq!(
            resp["result"]["result"]["archivedParked"],
            json!(true),
            "sendToTask {i} parked behind the archived gate: {resp}"
        );
        let snapshot = rpc_with_params(
            &socket,
            "agent.getQueue",
            json!({"workspaceId": workspace_id, "agentId": agent_id}),
        )
        .await;
        let queue = snapshot["result"]["queue"].as_array().unwrap();
        assert_eq!(
            queue.len(),
            40,
            "mutation {i} must persist real depth40: {snapshot}"
        );
        let id = queue[39]["id"].as_str().expect("human row id");
        assert_eq!(human_id.get_or_insert_with(|| id.to_string()).as_str(), id);
    }

    // All 40 entries are parked (the workspace stays archived).
    let resp = rpc_with_params(
        &socket,
        "agent.getQueue",
        json!({ "workspaceId": workspace_id, "agentId": agent_id }),
    )
    .await;
    assert_eq!(
        resp["result"]["queue"].as_array().map(Vec::len),
        Some(40),
        "resp: {resp}"
    );

    let queue = resp["result"]["queue"].as_array().unwrap();
    for (i, row) in queue.iter().take(39).enumerate() {
        assert_eq!(row["id"], format!("automatic-{i}"));
        assert_eq!(row["turnId"], format!("automatic-{i}"));
        assert_eq!(row["position"], i);
        assert_eq!(row["queuedAt"], queued_at);
        assert_eq!(row["content"], format!("automatic message {i}"));
        assert!(
            row["author"].is_null(),
            "automatic row acquired an author: {row}"
        );
    }
    assert_eq!(queue[39]["position"], 39);
    assert_eq!(
        queue[39]["content"],
        (0..40)
            .map(|i| format!("queued message {i}"))
            .collect::<Vec<_>>()
            .join("\n\n")
    );
    assert!(queue[39]["author"]["principalId"].is_string());
    let workspace = rpc_with_params(
        &socket,
        "workspace.get",
        json!({"workspaceId": workspace_id}),
    )
    .await;
    assert_eq!(workspace["result"]["workspace"]["status"], "Archived");

    // The WARNs (were they wrongly emitted) land on stderr before each
    // response frame is written, so a single read after the calls suffices.
    let log = std::fs::read_to_string(&log_path).expect("read daemon log");
    assert_eq!(
        count_lines(
            &log,
            &["exceeded SQL statement budget", "method=agent.sendToTask"]
        ),
        0,
        "agent.sendToTask exceeded the statement budget at queue depth, log:\n{log}"
    );
}

/// Regression test for intent-hq/monorepo#2994: `workspace.transfer.plan`
/// used to compute its per-table row stats with 2 statements per
/// `TRANSFER_TABLES` entry (PRAGMA `table_info` + per-table aggregate, ~56
/// statements for 28 tables), tripping the default statement budget on every
/// call. The stats read is now batched to exactly two statements (one
/// `pragma_table_info` join, one UNION ALL aggregate), keeping the whole
/// dispatch well within the default budget of 25.
#[tokio::test]
async fn transfer_plan_stays_within_statement_budget() {
    let (_daemon, socket, log_path) = spawn_daemon("itdp-plan", &[]);
    assert!(await_socket(&socket).await, "daemon did not start");

    let repo = create_repo_with_config("{}");
    let resp = rpc_with_params(
        &socket,
        "workspace.create",
        json!({ "repositoryPath": repo.0.to_str().unwrap() }),
    )
    .await;
    let workspace_id = resp["result"]["workspace"]["id"]
        .as_str()
        .expect("workspace id")
        .to_string();

    let resp = rpc_with_params(
        &socket,
        "workspace.transfer.plan",
        json!({ "workspaceId": workspace_id }),
    )
    .await;
    assert!(
        resp["result"]["plan"]["manifest"]["tables"].is_array(),
        "resp: {resp}"
    );

    // The statement-budget WARN (were it wrongly emitted) lands on stderr
    // before the response frame is written, so a single read is sufficient.
    let log = std::fs::read_to_string(&log_path).expect("read daemon log");
    assert_eq!(
        count_lines(
            &log,
            &[
                "exceeded SQL statement budget",
                "method=workspace.transfer.plan"
            ]
        ),
        0,
        "workspace.transfer.plan exceeded the statement budget, log:\n{log}"
    );
}

/// Regression test for intent-hq/monorepo#3058: the `workspace.list` /
/// `workspace.get` enrichment hydrated every note body per workspace just to
/// fold `updated_at` and count task stats, read the agent-session summaries
/// TWICE per workspace (once for `agentSummary`/`lastActivity`, once inside
/// the attention probe), and issued a per-session store probe for the
/// pending questions even when the summary already carried the persisted marker
/// — so dispatch duration scaled with stored note bytes and session count,
/// blowing the 1s duration budget at ~120-agent scale. The enrichment now
/// reads the note MAX aggregate + counting query, passes its one summaries
/// fetch through to the attention probe, and decides written markers inline.
/// With 10 answered-question sessions the pre-fix `workspace.get` shape
/// executed 15+ statements; the fixed shape stays at ~6. A statement
/// threshold of 10 pinned that; the first (cache-seeding) read now executes
/// 12 statements — #1884 folds the secondary git-root PRs into
/// `displayStatus` (10, intermittently 11 on main), and the caller's
/// membership / role enrichment on the workspace payload adds one — so the
/// threshold is the observed maximum, 12. Folding the membership lookup into
/// the `workspace.get` query is a recorded follow-up.
#[tokio::test]
async fn workspace_get_enrichment_stays_within_statement_budget() {
    let (_daemon, socket, log_path) = spawn_daemon(
        "itdp-wsget",
        &[("INTENTD_RPC_STATEMENT_WARN_THRESHOLD", "12")],
    );
    assert!(await_socket(&socket).await, "daemon did not start");

    let repo = create_repo_with_config("{}");
    let resp = rpc_with_params(
        &socket,
        "workspace.create",
        json!({ "repositoryPath": repo.0.to_str().unwrap() }),
    )
    .await;
    let workspace_id = resp["result"]["workspace"]["id"]
        .as_str()
        .expect("workspace id")
        .to_string();

    // 10 sessions, each with an answered structured-question exchange: the
    // question turn arms the pending-questions marker, the tagged answer
    // clears it (written empty). The pre-fix attention probe still issued a
    // per-session summary read for each; the fixed shape decides every
    // marker inline from the single summaries fetch.
    let question_blocks = json!([{
        "type": "resource",
        "resource": {
            "uri": "intent://question/q-1",
            "mimeType": "application/vnd.intent.question+json",
            "text": "{\"questions\":[]}"
        }
    }]);
    for i in 0..10 {
        let resp = rpc_with_params(
            &socket,
            "agent.create",
            json!({ "workspaceId": workspace_id, "name": format!("A{i}"), "model": "sonnet4.5", "provider": "auggie" }),
        )
        .await;
        let agent_id = resp["result"]["agent"]["id"]
            .as_str()
            .expect("agent id")
            .to_string();
        let resp = rpc_with_params(
            &socket,
            "agent.appendMessage",
            json!({
                "workspaceId": workspace_id,
                "agentId": agent_id,
                "role": "assistant",
                "contentBlocks": question_blocks,
            }),
        )
        .await;
        let message_id = resp["result"]["message"]["id"]
            .as_str()
            .expect("message id")
            .to_string();
        let resp = rpc_with_params(
            &socket,
            "agent.appendMessage",
            json!({
                "workspaceId": workspace_id,
                "agentId": agent_id,
                "role": "user",
                "contentBlocks": [{ "type": "text", "text": "answer" }],
                "metadata": {
                    "type": "question_answers",
                    "answeredQuestionsMessageId": message_id,
                },
            }),
        )
        .await;
        assert!(resp["error"].is_null(), "answer append failed: {resp}");
    }

    // Drive the enrichment twice: the first read may seed caches (waiting
    // baseline, CoW probe), the second is the steady-state shape the FE
    // polls. Both must stay within the lowered budget.
    for _ in 0..2 {
        let resp = rpc_with_params(
            &socket,
            "workspace.get",
            json!({ "workspaceId": workspace_id }),
        )
        .await;
        assert_eq!(
            resp["result"]["workspace"]["id"].as_str(),
            Some(workspace_id.as_str()),
            "resp: {resp}"
        );
    }

    // The WARN (were it wrongly emitted) lands on stderr before the response
    // frame is written, so a single read after the responses is sufficient.
    let log = std::fs::read_to_string(&log_path).expect("read daemon log");
    assert_eq!(
        count_lines(
            &log,
            &["exceeded SQL statement budget", "method=workspace.get"]
        ),
        0,
        "workspace.get enrichment exceeded the lowered statement budget, log:\n{log}"
    );
}

/// Regression test for intent-hq/monorepo#4130: `workspace.delete` used to
/// run 4 statements per contained agent on top of its constant sweep —
/// `list_agent_sessions_with_transcripts` hydrated every session's transcript (message +
/// payload SELECTs) just to read `id`/`name`, and the per-agent teardown ran
/// one `agent_stop_redelivery` DELETE plus one `advisory_wake_delivery` DELETE
/// each — 128 statements / 180 ms observed for a 30-agent workspace. Preserve
/// the summary-only read and batched runtime clears, while allowing the
/// intentional per-session cleanup added for intent-hq/intent#5337. For this
/// fixture (histories smaller than one batch), cleanup costs 10 statements
/// per agent plus fixed workspace work: 324 statements observed. A budget of
/// 340 still catches even one extra query per agent; SQL tracing also guards
/// the original hydration and per-agent runtime-clear regressions directly.
/// Larger histories legitimately add batches, covered by the interleaving
/// regressions in intent-store/services and `wss_integration/workspace_delete`.
#[tokio::test]
async fn workspace_delete_stays_within_statement_budget_at_scale() {
    const AGENTS: usize = 30;
    let statement_budget = (10 * AGENTS + 40).to_string();
    let (_daemon, socket, log_path) = spawn_daemon(
        "itdp-wsdel",
        &[
            (
                "INTENTD_RPC_COMPOUND_STATEMENT_WARN_THRESHOLD",
                &statement_budget,
            ),
            (
                "RUST_LOG",
                "warn,sqlx::query=debug,intent_transport::rpc_dispatch=info",
            ),
        ],
    );
    assert!(await_socket(&socket).await, "daemon did not start");

    let repo = create_repo_with_config("{}");
    let resp = rpc_with_params(
        &socket,
        "workspace.create",
        json!({ "repositoryPath": repo.0.to_str().unwrap() }),
    )
    .await;
    let workspace_id = resp["result"]["workspace"]["id"]
        .as_str()
        .expect("workspace id")
        .to_string();

    for a in 0..AGENTS {
        let resp = rpc_with_params(
            &socket,
            "agent.create",
            json!({ "workspaceId": workspace_id, "name": format!("Agent {a}"), "model": "sonnet4.5", "provider": "auggie" }),
        )
        .await;
        let agent_id = resp["result"]["agent"]["id"]
            .as_str()
            .expect("agent id")
            .to_string();
        // A transcript per agent — the rows the pre-fix sweep hydrated.
        for m in 0..3 {
            let resp = rpc_with_params(
                &socket,
                "agent.appendMessage",
                json!({
                    "workspaceId": workspace_id,
                    "agentId": agent_id,
                    "role": "user",
                    "contentBlocks": [{ "type": "text", "text": format!("message {m}") }],
                }),
            )
            .await;
            assert!(resp["error"].is_null(), "append failed: {resp}");
        }
    }
    for n in 0..20 {
        let resp = rpc_with_params(
            &socket,
            "note.create",
            json!({ "workspaceId": workspace_id, "title": format!("Note {n}"), "content": format!("body {n}") }),
        )
        .await;
        assert!(resp["error"].is_null(), "note.create failed: {resp}");
    }

    let resp = rpc_with_params(
        &socket,
        "workspace.delete",
        json!({ "workspaceId": workspace_id }),
    )
    .await;
    assert_eq!(resp["result"]["success"], json!(true), "resp: {resp}");

    // Incremental cleanup removed the workspace and everything under it.
    let resp = rpc_with_params(
        &socket,
        "workspace.get",
        json!({ "workspaceId": workspace_id }),
    )
    .await;
    assert!(
        !resp["error"].is_null(),
        "deleted workspace still readable: {resp}"
    );
    let resp = rpc_with_params(
        &socket,
        "agent.list",
        json!({ "workspaceId": workspace_id }),
    )
    .await;
    assert!(
        resp["result"]["agents"]
            .as_array()
            .is_none_or(Vec::is_empty),
        "deleted workspace still lists agents: {resp}"
    );

    // The WARN (were it wrongly emitted) lands on stderr before the response
    // frame is written, so a single read after the response is sufficient.
    let log = std::fs::read_to_string(&log_path).expect("read daemon log");
    assert_eq!(
        count_lines(
            &log,
            &["exceeded SQL statement budget", "method=workspace.delete"]
        ),
        0,
        "workspace.delete exceeded the batch-aware statement budget, log:\n{log}"
    );

    let plain_log = strip_ansi(&log);
    let deletion_queries: Vec<_> = plain_log
        .lines()
        .filter(|line| {
            line.contains("sqlx::query:") && line.contains("method=\"workspace.delete\"")
        })
        .collect();
    assert!(
        deletion_queries.iter().any(|line| {
            line.contains("summary=\"SELECT") && line.contains("FROM agent_session")
        }),
        "expected session reads in the deletion SQL trace, log:\n{log}"
    );
    assert!(
        !deletion_queries.iter().any(|line| {
            line.contains("summary=\"SELECT") && line.contains("FROM agent_message")
        }),
        "workspace.delete must not hydrate message or payload rows, log:\n{log}"
    );
    for predicate in [
        "DELETE FROM agent_stop_redelivery WHERE agent_id",
        "DELETE FROM advisory_wake_delivery WHERE child_agent_id",
    ] {
        let clears: Vec<_> = deletion_queries
            .iter()
            .filter(|line| line.contains(predicate))
            .collect();
        assert_eq!(
            clears.len(),
            1,
            "runtime clear must run once for all agents ({predicate}), log:\n{log}"
        );
        assert!(
            clears[0].contains(" IN ("),
            "runtime clear must use the batched IN predicate: {}",
            clears[0]
        );
    }
}

/// Regression test for bounded `workspace.get` payload (production incident:
/// `round-squirrel` with 501 agents and 231 PRs returned 518,085 bytes and
/// tripped the 512,000-byte `rpc_profile` soft size budget).
///
/// Seeds one workspace with 500 live agent sessions, a 500-agent `TokenUsage`
/// snapshot, and 250 linked PRs, then verifies:
/// - `workspace.get` stays well below 64 KiB and logs zero size-budget WARNs;
/// - `tokenUsage` is omitted from `workspace.get` and served in full by
///   `workspace.getTokenUsage`;
/// - `agentSummary.count` reports the true 500 total while `agents`/`agentIds`
///   are capped at `WORKSPACE_AGENT_SUMMARY_CAP` (50) preserving live/error
///   agents, their ancestor chain, and top-level agents;
/// - `pullRequests` is capped at `WORKSPACE_LIST_PR_CAP` (5) with
///   `pullRequestsTotal == 250` and detail fields (`headSha`/`author`) intact,
///   while `workspace.listPullRequests` pages through all 250 entries.
#[tokio::test]
async fn workspace_get_stays_within_size_budget_with_many_agents_and_prs() {
    let (mut daemon, socket, log_path) = spawn_daemon("itdp-wsget-sz", &[]);
    assert!(await_socket(&socket).await, "daemon did not start");

    let repo = create_repo_with_config("{}");
    let resp = rpc_with_params(
        &socket,
        "workspace.create",
        json!({ "repositoryPath": repo.0.to_str().unwrap() }),
    )
    .await;
    let workspace_id = resp["result"]["workspace"]["id"]
        .as_str()
        .expect("workspace id")
        .to_string();

    // Seed 500 live sessions, a 500-agent tokenUsage snapshot, and 250 PRs
    // directly into the store while stopped so seeding is fast and exact.
    daemon
        .child
        .kill_tree()
        .expect("reap daemon before seeding");
    let data_dir = daemon.data_dir.path();
    let store = intent_store::Store::open(&data_dir.join("intentd.db"))
        .await
        .unwrap();
    let ws_id = intent_core::WorkspaceId::from(workspace_id.as_str());

    let mut ws = store.get_workspace(&ws_id).await.unwrap();
    let mut by_agent_id = std::collections::BTreeMap::new();
    let mut by_agent_model = Vec::new();
    let mut agent_names = std::collections::BTreeMap::new();
    let mut by_model = std::collections::BTreeMap::new();
    let mut totals = intent_core::TokenUsageTotals::default();

    let root_parent_id = intent_core::AgentId::from("agent-root-parent");
    let active_child_id = intent_core::AgentId::from("agent-active-child");
    let error_top_id = intent_core::AgentId::from("agent-error-top");

    let make_session = |id: intent_core::AgentId,
                        name: String,
                        status: intent_core::AgentStatus,
                        parent: Option<intent_core::AgentId>,
                        specialist: Option<String>,
                        updated_at: String| intent_core::AgentSession {
        id,
        workspace_id: ws_id.clone(),
        parent_agent_id: parent,
        name,
        name_explicitly_set: true,
        model: Some("claude-sonnet-4-5".to_string()),
        provider: Some("claude".to_string()),
        specialist,
        status,
        is_active: matches!(status, intent_core::AgentStatus::Active),
        created_at: "2026-01-01T00:00:00Z".to_string(),
        updated_at,
        ..Default::default()
    };

    // Old idle root parent of an active child (must survive as Tier 1 ancestor).
    store
        .insert_agent_session(&make_session(
            root_parent_id.clone(),
            "Idle Coordinator Parent".to_string(),
            intent_core::AgentStatus::RuntimeIdle,
            None,
            Some("spec-writer".to_string()),
            "2026-01-01T00:00:01Z".to_string(),
        ))
        .await
        .unwrap();
    // Active delegated child (must survive as Tier 0).
    store
        .insert_agent_session(&make_session(
            active_child_id.clone(),
            "Active Worker Child".to_string(),
            intent_core::AgentStatus::Active,
            Some(root_parent_id.clone()),
            None,
            "2026-01-01T00:00:02Z".to_string(),
        ))
        .await
        .unwrap();
    // Old failed top-level agent (must survive as Tier 0).
    store
        .insert_agent_session(&make_session(
            error_top_id.clone(),
            "Failed Top Agent".to_string(),
            intent_core::AgentStatus::Error,
            None,
            None,
            "2026-01-01T00:00:03Z".to_string(),
        ))
        .await
        .unwrap();

    for i in 0..497usize {
        let aid = intent_core::AgentId::from(format!("agent-bulk-{i:04}"));
        let name = format!("Delegated Worker Session Number {i:04}");
        let ts = format!(
            "2026-01-02T{:02}:{:02}:{:02}Z",
            (i / 60) % 24,
            i % 60,
            i % 60
        );
        store
            .insert_agent_session(&make_session(
                aid.clone(),
                name.clone(),
                intent_core::AgentStatus::RuntimeIdle,
                Some(root_parent_id.clone()),
                None,
                ts,
            ))
            .await
            .unwrap();
        let t = intent_core::TokenUsageTotals {
            input_tokens: 1000 + i as u64,
            output_tokens: 500 + i as u64,
            cache_read_tokens: 2000,
            cache_creation_tokens: 300,
            thought_tokens: 100,
            cost: None,
        };
        totals.input_tokens += t.input_tokens;
        totals.output_tokens += t.output_tokens;
        totals.cache_read_tokens += t.cache_read_tokens;
        totals.cache_creation_tokens += t.cache_creation_tokens;
        totals.thought_tokens += t.thought_tokens;
        by_agent_id.insert(aid.0.clone(), t.clone());
        agent_names.insert(aid.0.clone(), name);
        by_agent_model.push(intent_core::TokenUsageCrossFilterRow {
            agent_id: aid.0,
            model: "claude-sonnet-4-5".to_string(),
            totals: t,
            human_messages: 3,
            agent_messages: 6,
        });
    }
    by_model.insert("claude-sonnet-4-5".to_string(), totals.clone());
    ws.token_usage = Some(intent_core::TokenUsage {
        by_agent_id,
        totals,
        by_model,
        by_agent_model: Some(by_agent_model),
        agent_names,
        last_scan_at: Some("2026-01-02T12:00:00Z".to_string()),
    });

    let prs: Vec<intent_core::PullRequestInfo> = (1..=250u64)
        .map(|n| {
            let status = if n == 250 {
                intent_core::PullRequestStatus::Draft
            } else if n == 249 {
                intent_core::PullRequestStatus::Open
            } else {
                intent_core::PullRequestStatus::Merged
            };
            intent_core::PullRequestInfo {
                id: n.to_string(),
                number: n,
                url: format!("https://github.com/intent-hq/intent/pull/{n}"),
                title: format!("Pull request #{n} with a realistic descriptive title"),
                status,
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: format!(
                    "2026-01-{:02}T{:02}:{:02}:00Z",
                    1 + (n / 100),
                    (n / 10) % 24,
                    n % 60
                ),
                base_ref: Some("main".to_string()),
                head_ref: Some(format!("feat/pr-{n}")),
                head_sha: Some(format!("{n:040x}")),
                author: Some("alice".to_string()),
                mergeable: Some(true),
                mergeable_state: Some("clean".to_string()),
                is_draft: Some(n == 250),
                is_in_merge_queue: None,
            }
        })
        .collect();
    ws.active_pull_request = Some(prs[248].clone());
    ws.pr_number = Some(249);
    ws.pr_url = Some(prs[248].url.clone());
    ws.pr_status = Some(intent_core::PullRequestStatus::Open);
    ws.pull_requests = Some(prs);
    store.update_workspace(&ws).await.unwrap();
    store
        .update_workspace_token_usage(&ws_id, |_, _| ws.token_usage.clone())
        .await
        .unwrap();
    store.close().await;

    let log = std::fs::OpenOptions::new()
        .append(true)
        .open(&log_path)
        .unwrap();
    let mut restart_cmd = common::hermetic_serve_command(data_dir);
    restart_cmd
        .env("INTENTD_DATA_DIR", data_dir)
        .env("INTENTD_WORKSPACES_DIR", data_dir.join("workspaces"))
        .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::from(log));
    common::hermetic_fixture_identity(&mut restart_cmd, data_dir);
    daemon.child = GuardedChild::spawn(&mut restart_cmd).expect("restart seeded daemon");
    assert!(
        await_socket(&socket).await,
        "restarted daemon did not start"
    );

    // 1. workspace.get must stay tightly bounded (< 64 KiB, well under 512 KiB).
    let resp = rpc_with_params(
        &socket,
        "workspace.get",
        json!({ "workspaceId": workspace_id }),
    )
    .await;
    assert!(resp["error"].is_null(), "workspace.get failed: {resp}");
    let serialized = serde_json::to_vec(&resp).unwrap();
    assert!(
        serialized.len() < 64 * 1024,
        "workspace.get reply must stay under 64 KiB, got {} bytes",
        serialized.len()
    );

    let got = &resp["result"]["workspace"];
    assert!(
        got.get("tokenUsage").is_none(),
        "workspace.get must omit tokenUsage"
    );
    assert_eq!(got["agentSummary"]["count"], 500);
    let summary_agents = got["agentSummary"]["agents"]
        .as_array()
        .expect("agentSummary.agents");
    let summary_ids = got["agentSummary"]["agentIds"]
        .as_array()
        .expect("agentSummary.agentIds");
    assert_eq!(
        summary_agents.len(),
        intent_core::WORKSPACE_AGENT_SUMMARY_CAP
    );
    assert_eq!(summary_ids.len(), intent_core::WORKSPACE_AGENT_SUMMARY_CAP);
    let id_set: std::collections::HashSet<&str> =
        summary_ids.iter().filter_map(Value::as_str).collect();
    assert!(
        id_set.contains(active_child_id.0.as_str()),
        "active delegated child must be kept in agentSummary"
    );
    assert!(
        id_set.contains(root_parent_id.0.as_str()),
        "ancestor of active child must be kept in agentSummary"
    );
    assert!(
        id_set.contains(error_top_id.0.as_str()),
        "failed top-level agent must be kept in agentSummary"
    );

    let got_prs = got["pullRequests"].as_array().expect("pullRequests");
    assert_eq!(got_prs.len(), intent_core::WORKSPACE_LIST_PR_CAP);
    assert_eq!(got["pullRequestsTotal"], 250);
    assert_eq!(got_prs[0]["number"], 250, "draft PR leads");
    assert_eq!(got_prs[1]["number"], 249, "open active PR follows");
    assert!(
        got_prs[0]["headSha"].is_string() && got_prs[0]["author"].is_string(),
        "workspace.get retains detail PR fields: {}",
        got_prs[0]
    );

    // 2. No soft size-budget WARN logged for workspace.get.
    let log = std::fs::read_to_string(&log_path).expect("read daemon log");
    assert_eq!(
        count_lines(&log, &["exceeded soft size budget", "method=workspace.get"]),
        0,
        "workspace.get exceeded the soft size budget, log:\n{log}"
    );

    // 3. `workspace.getTokenUsage` serves the workspace usage bounded to
    // `TOKEN_USAGE_MAX_AGENTS` individual agents plus the `"other"` rollup
    // (preserving exact totals even for pre-upgrade oversized DB rows).
    let usage_resp = rpc_with_params(
        &socket,
        "workspace.getTokenUsage",
        json!({ "workspaceId": workspace_id }),
    )
    .await;
    let usage_obj = &usage_resp["result"]["tokenUsage"];
    assert_eq!(
        usage_obj["byAgentId"].as_object().map(serde_json::Map::len),
        Some(intent_core::TOKEN_USAGE_MAX_AGENTS + 1)
    );
    assert_eq!(
        usage_obj["agentNames"][intent_core::TOKEN_USAGE_OTHER_AGENT_ID],
        format!(
            "Other ({} agents)",
            497 - intent_core::TOKEN_USAGE_MAX_AGENTS
        )
    );
    assert_eq!(
        usage_obj["totals"]["inputTokens"],
        ws.token_usage.as_ref().unwrap().totals.input_tokens
    );

    // 4. Full 250-entry PR pool is recoverable via paged workspace.listPullRequests.
    let mut collected = Vec::new();
    let mut next_token: Option<String> = None;
    let mut pages = 0usize;
    loop {
        let mut params = json!({ "workspaceId": workspace_id, "limit": 100 });
        if let Some(token) = &next_token {
            params["nextToken"] = json!(token);
        }
        let page = rpc_with_params(&socket, "workspace.listPullRequests", params).await;
        assert!(page["error"].is_null(), "listPullRequests failed: {page}");
        assert_eq!(page["result"]["total"], 250);
        let rows = page["result"]["pullRequests"]
            .as_array()
            .expect("pullRequests page");
        collected.extend(rows.iter().cloned());
        pages += 1;
        next_token = page["result"]["nextToken"].as_str().map(str::to_string);
        if next_token.is_none() {
            break;
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(collected.len(), 250);
    assert_eq!(collected[0]["number"], 250);
    assert_eq!(collected[1]["number"], 249);
    assert!(
        collected[0]["headSha"].is_string() && collected[0]["author"].is_string(),
        "listPullRequests retains detail PR fields"
    );
}
