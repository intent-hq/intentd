//! WSS e2e for `agent.handOff` and retired transcript reads (PROTOCOL §5.5
//! "Resume cost: context usage, compaction and hand-off",
//! intent-hq/intent#10787).
//!
//! Over the real transport, with mock agents whose `ws.*` calls go through
//! the real MCP bridge:
//! - the successor has the source's name and runs the client's kickoff as
//!   its single first turn; the source gets no message and is retired;
//! - the source's PR monitor, its outgoing watch, a watch on it and its task
//!   assignment move to the successor;
//! - a keyed retry after retirement returns the same successor without a
//!   second kickoff;
//! - an agent can still read the retired source's transcript
//!   (`ws.agent.readConversation` / `getMessageBlock`) while `ws.agent.status`
//!   and `ws.agent.getQueue` still reject it;
//! - with a sub-agent still running a turn, the successor is created and
//!   takes the transfers but the source is not retired.
//!
//! The injected transfer failure is covered at the services level
//! (`agent_ops::tests_hand_off`): the daemon binary has no fault seam.
//!
//! Gated on `node` + the mock script; skips cleanly otherwise.

#![cfg(unix)]

use crate::common;

use intentd_test_support::GuardedChild;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::Connection;
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

const TOKEN: &str = "c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1";
const WARMUP: &str = "BUILDER-WARMUP read the repository";
const READER_WATCH: &str = "READER-WATCH arm the watch";
const KICKOFF: &str = "HANDOFF-KICKOFF-10787 continue from this summary";
const READ_RETIRED: &str = "READ-RETIRED check the old transcript";
const LEAD_SPAWN: &str = "LEAD-SPAWN start the kid";
const CHILD_BUSY: &str = "CHILD-BUSY hold the turn";
const SOURCE_NOTE: &str = "HANDOFF-SOURCE";

type Ws = WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>;

struct Daemon {
    child: GuardedChild,
    data_dir: tempfile::TempDir,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill_tree();
        let log_path = self.data_dir.path().join("daemon.log");
        if let Ok(log) = std::fs::read_to_string(&log_path) {
            eprintln!("=== DAEMON LOG ===\n{log}\n=== END LOG ===");
        }
    }
}

fn spawn_serve(data_dir: &Path, env: &[(String, String)]) -> GuardedChild {
    // Appended, so a restarted daemon's log follows the first one's.
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(data_dir.join("daemon.log"))
        .expect("open daemon log");
    let workspaces_dir = data_dir.join("workspaces");
    std::fs::create_dir_all(&workspaces_dir).expect("mkdir hermetic workspaces dir");
    common::enable_ws_api(data_dir);
    let mut cmd = common::hermetic_serve_command(data_dir);
    cmd.env("INTENTD_DATA_DIR", data_dir)
        .env("INTENTD_WORKSPACES_DIR", &workspaces_dir)
        .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::from(log));
    for (k, v) in env {
        cmd.env(k, v);
    }
    common::hermetic_fixture_identity(&mut cmd, data_dir);
    GuardedChild::spawn(&mut cmd).expect("spawn intentd serve")
}

async fn await_uds(socket: &Path) -> bool {
    timeout(common::daemon_startup_timeout(), async {
        loop {
            if UnixStream::connect(socket).await.is_ok() {
                return;
            }
            // timing-guard: poll interval
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .is_ok()
}

#[derive(Debug)]
struct PinnedVerifier {
    fingerprint: String,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for PinnedVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let fp = Sha256::digest(end_entity.as_ref())
            .iter()
            .map(|b| format!("{b:02X}"))
            .collect::<Vec<_>>()
            .join(":");
        if fp == self.fingerprint {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::General("fingerprint mismatch".into()))
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn client_config(fingerprint: &str) -> Arc<ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(PinnedVerifier {
            fingerprint: fingerprint.to_string(),
            provider,
        }))
        .with_no_client_auth();
    Arc::new(config)
}

async fn connect_ws(port: u16, cfg: Arc<ClientConfig>) -> Ws {
    let url = format!("wss://localhost:{port}/ws?token={TOKEN}");
    common::wss_connect_with_retry(port, cfg, &url).await
}

/// One JSON-RPC call; returns the whole response frame (`result` or `error`).
async fn rpc_frame(ws: &mut Ws, id: i64, method: &str, params: Value) -> Value {
    let frame = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .expect("send rpc frame");
    loop {
        let next = timeout(common::rpc_read_timeout(), ws.next())
            .await
            .expect("wss rpc timed out");
        match next {
            Some(Ok(Message::Text(text))) => {
                let v: Value = serde_json::from_str(&text).expect("json frame");
                if v["id"] == json!(id) {
                    return v;
                }
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Some(Ok(_)) => {}
            other => panic!("expected text frame, got {other:?}"),
        }
    }
}

async fn wss_rpc(ws: &mut Ws, id: i64, method: &str, params: Value) -> Value {
    let frame = rpc_frame(ws, id, method, params).await;
    assert!(
        frame.get("error").is_none(),
        "rpc {method} errored: {frame}"
    );
    frame["result"].clone()
}

fn gate(test: &str) -> Option<String> {
    let script = std::env::var("MOCK_AGENT_SCRIPT_PATH").unwrap_or_else(|_| {
        format!(
            "{}/tests/fixtures/mock-acp-agent.mjs",
            env!("CARGO_MANIFEST_DIR")
        )
    });
    if intent_providers::resolve_on_path("node").is_none() {
        eprintln!("skipping {test}: node not on PATH");
        return None;
    }
    if !Path::new(&script).exists() {
        eprintln!("skipping {test}: mock script missing at {script}");
        return None;
    }
    Some(script)
}

async fn seed_workspace_only(data_dir: &Path) -> String {
    use intent_core::{now_iso, Workspace, WorkspaceId};
    let store = intent_store::Store::open(&data_dir.join("intentd.db"))
        .await
        .expect("open store");
    let id = WorkspaceId::new();
    let ts = now_iso();
    store
        .insert_workspace(&Workspace {
            id: id.clone(),
            title: "WSS-HANDOFF-E2E".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
            ..Default::default()
        })
        .await
        .expect("insert ws");
    id.0
}

fn proof(code: &str, proof: &str) -> String {
    format!(
        "{code}\nreturn {{__mcpContentItems:[{{type:'text',text:JSON.stringify({{proof:'{proof}'}})}}]}};"
    )
}

fn ws_rule(marker: &str, code: &str, proof_text: &str) -> Value {
    json!({
        "ifPromptContains": marker,
        "toolCall": { "name": "workspace_api",
            "arguments": { "code": proof(code, proof_text), "summary": marker } },
        "responseFromToolResultField": "proof",
    })
}

/// The mock behavior shared by every agent in the daemon.
fn behavior(release: &Path) -> Value {
    let builder_watch = "const h = (await ws.agent.list()).find(a => a.name === 'Helper');
        if (!h) throw new Error('no Helper');
        await ws.agent.watch(h.id);";
    let reader_watch = "const b = (await ws.agent.list()).find(a => a.name === 'Builder');
        if (!b) throw new Error('no Builder');
        await ws.agent.watch(b.id);";
    let read_retired = format!(
        "const list = await ws.note.list();
        const rows = Array.isArray(list) ? list : (list.notes || []);
        const note = rows.find(n => n.title === '{SOURCE_NOTE}');
        if (!note) throw new Error('no source note');
        const src = (await ws.note.read(note.id)).rawContent.trim();
        const conv = await ws.agent.readConversation(src, {{ lastN: 20 }});
        const msgs = Array.isArray(conv) ? conv : (conv.messages || []);
        const warm = msgs.find(m => JSON.stringify(m).includes('BUILDER-WARMUP'));
        if (!warm) throw new Error('retired transcript unreadable: ' + JSON.stringify(conv).slice(0, 400));
        const mid = warm.id || warm.messageId;
        const block = await ws.agent.getMessageBlock(src, mid, mid + ':0');
        if (!JSON.stringify(block).includes('BUILDER-WARMUP')) throw new Error('block: ' + JSON.stringify(block));
        let statusErr = null;
        try {{ await ws.agent.status(src); }} catch (e) {{ statusErr = String(e); }}
        let queueErr = null;
        try {{ await ws.agent.getQueue(src); }} catch (e) {{ queueErr = String(e); }}
        if (!statusErr || !queueErr) throw new Error('retired agent served: ' + statusErr + ' / ' + queueErr);"
    );
    let lead_spawn = format!(
        "const r = await ws.agent.create('Kid', '{CHILD_BUSY}');
        if (!r.ok) throw new Error('spawn: ' + JSON.stringify(r));"
    );
    json!({
        "response": "ok",
        "rules": [
            ws_rule("BUILDER-WARMUP", builder_watch, "BUILDER-WATCHING"),
            ws_rule("READER-WATCH", reader_watch, "READER-WATCHING"),
            ws_rule("READ-RETIRED", &read_retired, "RETIRED-READS-PASSED"),
            ws_rule("LEAD-SPAWN", &lead_spawn, "KID-STARTED"),
            { "ifPromptContains": "CHILD-BUSY", "releaseFile": release.to_string_lossy(),
              "response": "kid done" },
            { "ifPromptContains": "HANDOFF-KICKOFF", "response": "successor started" },
        ],
    })
}

/// Insert an active PR monitor on `acme/widgets#pr` owned by `agent`, as
/// `ws.pr.monitor` would; the daemon's egress is dead, so its own polls of
/// this row fail and never wake the owner.
async fn seed_pr_monitor(store: &intent_store::Store, ws_id: &str, agent: &str, pr: i64) -> String {
    let now = intent_core::now_iso();
    let monitor = intent_core::PrMonitor {
        monitor_id: intent_core::PrMonitorId::new(),
        workspace_id: intent_core::WorkspaceId::from(ws_id),
        agent_id: intent_core::AgentId::from(agent),
        repo_owner: "acme".into(),
        repo_name: "widgets".into(),
        pr_number: pr,
        state: intent_core::PrMonitorState::Active,
        last_snapshot: None,
        baseline_snapshot: None,
        pending_changes: Vec::new(),
        pending_since: None,
        last_change_at: None,
        last_polled_at: None,
        last_error: None,
        created_at: now.clone(),
        updated_at: now,
    };
    let target = intent_core::ReviewTarget {
        repository: intent_core::RepositoryTarget {
            provider: intent_core::RepositoryProvider::Github,
            instance_base_url: "https://github.com".into(),
            project_path: "acme/widgets".into(),
        },
        kind: intent_core::RepositoryResourceKind::PullRequest,
        number: u64::try_from(pr).expect("pr number"),
    };
    assert!(
        store
            .insert_qualified_pr_monitor(
                &monitor,
                &target,
                intent_store::MonitorTargetProvenance::LegacyGithubWriter,
            )
            .await
            .expect("insert pr monitor"),
        "pr monitor #{pr} inserted"
    );
    monitor.monitor_id.0
}

/// Read-only queries against the daemon's database.
async fn query_rows(
    data_dir: &Path,
    sql: &'static str,
    bind: &str,
) -> Vec<(String, Option<String>)> {
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(data_dir.join("intentd.db"))
        .read_only(true);
    let mut connection = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(sql)
        .bind(bind)
        .fetch_all(&mut connection)
        .await
        .unwrap();
    connection.close().await.unwrap();
    rows
}

/// `(role, content)` of every transcript row of `agent`.
async fn transcript(data_dir: &Path, agent: &str) -> Vec<(String, Option<String>)> {
    query_rows(
        data_dir,
        "SELECT role, content FROM agent_message WHERE agent_id = ? ORDER BY seq",
        agent,
    )
    .await
}

fn prompt_count(data_dir: &Path, needle: &str) -> usize {
    std::fs::read_to_string(data_dir.join("prompts.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter(|line| line.contains(needle))
        .count()
}

struct Fixture {
    _daemon: Daemon,
    data_dir: PathBuf,
    workspace: String,
    rpc: Ws,
    next_id: i64,
}

impl Fixture {
    async fn start(test: &str) -> Option<Self> {
        let script = gate(test)?;
        let guard = common::test_tempdir_in("/tmp", "itd-wss-handoff-");
        let data_dir = guard.path().to_path_buf();
        let workspace = seed_workspace_only(&data_dir).await;
        let behavior = behavior(&data_dir.join("release-kid")).to_string();
        let prompt_log = data_dir
            .join("prompts.jsonl")
            .to_string_lossy()
            .into_owned();
        let env: Vec<(String, String)> = [
            ("INTENTD_AUTH_TOKEN", TOKEN),
            ("MOCK_AGENT_SCRIPT_PATH", script.as_str()),
            ("MOCK_AGENT_BEHAVIOR", behavior.as_str()),
            ("MOCK_AGENT_PROMPT_LOG", prompt_log.as_str()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let child = spawn_serve(&data_dir, &env);
        let daemon = Daemon {
            child,
            data_dir: guard,
        };
        let socket = data_dir.join("intentd.sock");
        assert!(await_uds(&socket).await, "daemon did not start");
        let status = common::await_wss_status(&socket).await;
        let port = u16::try_from(status["result"]["port"].as_u64().expect("port")).unwrap();
        let cfg = client_config(status["result"]["fingerprint"].as_str().expect("fp"));
        let rpc = connect_ws(port, cfg).await;
        Some(Self {
            _daemon: daemon,
            data_dir,
            workspace,
            rpc,
            next_id: 10,
        })
    }

    fn id(&mut self) -> i64 {
        self.next_id += 1;
        self.next_id
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.id();
        wss_rpc(&mut self.rpc, id, method, params).await
    }

    async fn frame(&mut self, method: &str, params: Value) -> Value {
        let id = self.id();
        rpc_frame(&mut self.rpc, id, method, params).await
    }

    async fn create(&mut self, name: &str) -> String {
        let ws = self.workspace.clone();
        let created = self
            .call(
                "agent.create",
                json!({ "workspaceId": ws, "name": name, "model": "default", "provider": "mock" }),
            )
            .await;
        created["agent"]["id"]
            .as_str()
            .expect("agent id")
            .to_string()
    }

    async fn send(&mut self, agent: &str, text: &str) {
        let ws = self.workspace.clone();
        let sent = self
            .call(
                "agent.sendMessage",
                json!({ "workspaceId": ws, "agentId": agent, "content": text }),
            )
            .await;
        assert_eq!(sent["success"], true, "send ok: {sent}");
    }

    /// Wait (bounded) for an assistant row of `agent` containing `needle`.
    async fn reply(&self, agent: &str, needle: &str) {
        let found = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(90)),
            async {
                loop {
                    let rows = transcript(&self.data_dir, agent).await;
                    if rows.iter().any(|(role, content)| {
                        role == "assistant"
                            && content.as_deref().is_some_and(|c| c.contains(needle))
                    }) {
                        return;
                    }
                    // timing-guard: poll interval for a database row
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            },
        )
        .await;
        if found.is_err() {
            let rows = transcript(&self.data_dir, agent).await;
            panic!("{agent} never replied {needle:?}: {rows:?}");
        }
    }

    /// Wait (bounded) until the mock has received a prompt containing `needle`.
    async fn prompted(&self, needle: &str) {
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(90)),
            async {
                while prompt_count(&self.data_dir, needle) == 0 {
                    // timing-guard: poll interval for the mock's prompt log
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            },
        )
        .await
        .unwrap_or_else(|_| panic!("no prompt containing {needle:?}"));
    }

    async fn retired_at(&self, agent: &str) -> Option<String> {
        query_rows(
            &self.data_dir,
            "SELECT id, retired_at FROM agent_session WHERE id = ?",
            agent,
        )
        .await
        .into_iter()
        .next()
        .and_then(|(_, at)| at)
    }

    async fn hand_off(&mut self, params: Value) -> Value {
        let mut params = params;
        params["workspaceId"] = json!(self.workspace);
        self.frame("agent.handOff", params).await
    }
}

/// The full hand-off over WSS: one successor, one kickoff, everything moved,
/// the source retired and silent; a keyed retry replays; the retired
/// transcript stays readable to agents while status and getQueue refuse it.
#[intent_test_macros::daemon_test]
async fn hand_off_moves_work_and_retires_the_source() {
    let Some(mut fx) = Fixture::start("hand_off_moves_work_and_retires_the_source").await else {
        return;
    };
    let ws = fx.workspace.clone();
    let helper = fx.create("Helper").await;
    let source = fx.create("Builder").await;
    let reader = fx.create("Reader").await;

    // The source watches Helper; Reader watches the source.
    fx.send(&source, WARMUP).await;
    fx.reply(&source, "BUILDER-WATCHING").await;
    fx.send(&reader, READER_WATCH).await;
    fx.reply(&reader, "READER-WATCHING").await;
    let note = fx
        .call(
            "note.create",
            json!({ "workspaceId": ws, "title": "Ship it", "parentId": "spec" }),
        )
        .await;
    let task = note["note"]["id"].as_str().expect("note id").to_string();
    fx.call(
        "task.markAsTask",
        json!({ "workspaceId": ws, "noteId": task, "status": "in_progress" }),
    )
    .await;
    fx.call(
        "task.assignAgent",
        json!({ "workspaceId": ws, "noteId": task, "agentId": source }),
    )
    .await;
    fx.call(
        "note.create",
        json!({ "workspaceId": ws, "title": SOURCE_NOTE, "content": source }),
    )
    .await;
    let store = intent_store::Store::open(&fx.data_dir.join("intentd.db"))
        .await
        .expect("open store");
    // live-store-write: allow — a PR monitor row needs a forge no RPC reaches here; the insert is one BEGIN IMMEDIATE transaction, so it waits instead of upgrading
    let monitor = seed_pr_monitor(&store, &ws, &source, 42).await;
    drop(store);
    let source_rows = transcript(&fx.data_dir, &source).await.len();

    // Agents may not hand off (-32003 at the RPC seam is pinned by the
    // catalog goldens); the user's call:
    let frame = fx
        .hand_off(json!({ "fromAgentId": source, "message": KICKOFF, "idempotencyKey": "k-1" }))
        .await;
    assert_eq!(frame["jsonrpc"], "2.0");
    let result = frame["result"].clone();
    assert!(frame.get("error").is_none(), "{frame}");
    let successor = result["agentId"].as_str().expect("agentId").to_string();
    assert_ne!(successor, source);
    assert_eq!(result["agentName"], "Builder");
    assert_eq!(result["retired"], true, "{result}");
    assert!(result.get("retireSkippedReason").is_none(), "{result}");
    assert!(result.get("failedStep").is_none(), "{result}");
    assert_eq!(
        result["transferred"],
        json!({ "prMonitors": 1, "watches": 2, "taskNoteId": task }),
        "{result}"
    );

    // One first turn with the kickoff; the source got nothing.
    fx.reply(&successor, "successor started").await;
    let rows = transcript(&fx.data_dir, &successor).await;
    let users: Vec<_> = rows.iter().filter(|(role, _)| role == "user").collect();
    assert_eq!(users.len(), 1, "one first turn: {rows:?}");
    assert!(users[0].1.as_deref().unwrap_or_default().contains(KICKOFF));
    assert_eq!(prompt_count(&fx.data_dir, "HANDOFF-KICKOFF-10787"), 1);
    assert_eq!(transcript(&fx.data_dir, &source).await.len(), source_rows);
    assert!(fx.retired_at(&source).await.is_some(), "source retired");

    // Moved: the monitor, both watches, the task.
    let monitors = query_rows(
        &fx.data_dir,
        "SELECT monitor_id, agent_id FROM pr_monitor WHERE monitor_id = ?",
        &monitor,
    )
    .await;
    assert_eq!(monitors[0].1.as_deref(), Some(successor.as_str()));
    let held = query_rows(
        &fx.data_dir,
        "SELECT parent_agent_id, child_agent_id FROM completion_watch WHERE parent_agent_id = ?",
        &successor,
    )
    .await;
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0].1.as_deref(), Some(helper.as_str()));
    let on_source = query_rows(
        &fx.data_dir,
        "SELECT id, parent_agent_id FROM completion_watch WHERE child_agent_id = ?",
        &source,
    )
    .await;
    assert!(on_source.is_empty(), "{on_source:?}");
    let meta = query_rows(
        &fx.data_dir,
        "SELECT id, task_json FROM note WHERE id = ?",
        &task,
    )
    .await
    .into_iter()
    .next()
    .and_then(|(_, m)| m)
    .expect("task metadata");
    assert!(
        meta.contains(&successor) && !meta.contains(&source),
        "{meta}"
    );
    let watching = query_rows(
        &fx.data_dir,
        "SELECT parent_agent_id, child_agent_id FROM completion_watch WHERE parent_agent_id = ?",
        &reader,
    )
    .await;
    assert_eq!(watching.len(), 1, "{watching:?}");
    assert_eq!(watching[0].1.as_deref(), Some(successor.as_str()));
    // No wake is expected here: the successor holds the moved PR monitor and
    // its own watch on Helper, so its idles are not completions (as the
    // source's were not); the watch stays armed on the successor.

    // A keyed retry after retirement: the same successor, no second kickoff.
    let replay = fx
        .hand_off(json!({ "fromAgentId": source, "message": KICKOFF, "idempotencyKey": "k-1" }))
        .await;
    assert_eq!(replay["result"], result, "{replay}");
    assert_eq!(prompt_count(&fx.data_dir, "HANDOFF-KICKOFF-10787"), 1);
    // Without the key the retired source is refused.
    let refused = fx
        .hand_off(json!({ "fromAgentId": source, "message": KICKOFF }))
        .await;
    assert!(refused["error"]["code"].is_i64(), "{refused}");

    // Retired transcript reads (agents): readConversation and
    // getMessageBlock serve it, status and getQueue still refuse it.
    fx.send(&reader, READ_RETIRED).await;
    fx.reply(&reader, "RETIRED-READS-PASSED").await;
}

/// A sub-agent still running a turn: the successor is created and takes the
/// source's watch on it, but the source is not retired.
#[intent_test_macros::daemon_test]
async fn hand_off_with_a_running_child_skips_retirement() {
    let Some(mut fx) = Fixture::start("hand_off_with_a_running_child_skips_retirement").await
    else {
        return;
    };
    let lead = fx.create("Lead").await;
    fx.send(&lead, LEAD_SPAWN).await;
    fx.reply(&lead, "KID-STARTED").await;
    fx.prompted("CHILD-BUSY").await;

    let frame = fx
        .hand_off(json!({ "fromAgentId": lead, "message": KICKOFF }))
        .await;
    let result = frame["result"].clone();
    assert!(frame.get("error").is_none(), "{frame}");
    assert_eq!(result["retired"], false, "{result}");
    assert_eq!(result["retireSkippedReason"], "active_children", "{result}");
    assert!(result.get("failedStep").is_none(), "{result}");
    assert_eq!(result["transferred"]["watches"], 1, "{result}");
    let successor = result["agentId"].as_str().expect("agentId").to_string();
    assert_eq!(result["agentName"], "Lead");
    fx.reply(&successor, "successor started").await;
    assert!(fx.retired_at(&lead).await.is_none(), "source kept");

    std::fs::write(fx.data_dir.join("release-kid"), "go").expect("release kid");
}
