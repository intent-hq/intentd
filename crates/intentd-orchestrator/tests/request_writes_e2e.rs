//! The orchestrator binary with `INTENTD_ORCHESTRATOR_REQUEST_WRITES` on and
//! off: the request-safe RPCs (`intent_transport::request_role`) of the
//! workspace row, note, task, comment, primitive and context slices succeed
//! over the local socket and a subscribed client sees their events either
//! way. On, the start says so and no request write reaches a
//! process-local gate (the tripwire stays silent); off, nothing changes.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(feature = "postgres", unix))]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use intent_core::WorkspaceId;
use intent_services::test_support::fixtures;
use intent_store::postgres::{self, PostgresOptions, TenantId};
use intent_store::{OrchestratorOnly, Store};
use intentd_orchestrator::REQUEST_WRITES_ENV;
use intentd_test_support::GuardedChild;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::UnixStream;

/// One step's budget: well under the test's own time limit, so a stuck
/// step fails with the orchestrator's log instead of a bare timeout.
fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(20))
}

/// Prints the orchestrator's log when the test fails.
struct LogOnPanic(PathBuf);

impl Drop for LogOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let log = std::fs::read_to_string(&self.0).unwrap_or_default();
            eprintln!("--- orchestrator log ---\n{log}");
        }
    }
}

#[track_caller]
fn url() -> Option<String> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    Some(url)
}

/// `url` with its database replaced by `name`.
fn with_database(url: &str, name: &str) -> String {
    let (head, query) = url
        .split_once('?')
        .map_or((url, None), |(h, q)| (h, Some(q)));
    let base = head.rsplit_once('/').map_or(head, |(b, _)| b);
    match query {
        Some(q) => format!("{base}/{name}?{q}"),
        None => format!("{base}/{name}"),
    }
}

/// A fresh database of its own: the binary serves client listeners only
/// for the `default` tenant, so each test needs its own `default`.
/// Created as `{DB_PREFIX}<unix secs>_<uuid>`; [`drop_database`] removes it at
/// the end, and a later run drops any left over an hour by a crashed one.
const DB_PREFIX: &str = "request_writes_e2e_";

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs()
}

/// Drop database `name` (one of this test's), closing its connections.
async fn drop_database(server: &postgres::PgPool, name: &str) {
    // The name is this test's own `DB_PREFIX<secs>_<uuid>`.
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
    )))
    .execute(server)
    .await;
}

/// A fresh database; the name to drop it by and its URL.
async fn fresh_database(base: &str, run: &str) -> (String, String) {
    let now = unix_secs();
    let name = format!("{DB_PREFIX}{now}_{run}");
    let server = postgres::connect(base, 1).await.expect("connect to server");
    let leftovers: Vec<String> =
        sqlx::query_scalar("SELECT datname FROM pg_database WHERE datname LIKE $1")
            .bind(format!("{DB_PREFIX}%"))
            .fetch_all(&server)
            .await
            .expect("list leftover test databases");
    for stale in leftovers {
        let created = stale
            .strip_prefix(DB_PREFIX)
            .and_then(|rest| rest.split_once('_'))
            .and_then(|(secs, _)| secs.parse::<u64>().ok());
        if created.is_some_and(|secs| secs + 3600 < now) {
            drop_database(&server, &stale).await;
        }
    }
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&server)
        .await
        .expect("create the test database");
    server.close().await;
    let url = with_database(base, &name);
    (name, url)
}

/// A local-socket client that keeps the event notifications it reads.
struct Client {
    stream: BufReader<UnixStream>,
    next_id: i64,
    events: Vec<Value>,
}

impl Client {
    async fn connect(path: &Path) -> Self {
        let stream = tokio::time::timeout(wait(), async {
            loop {
                if let Ok(stream) = UnixStream::connect(path).await {
                    return stream;
                }
                // timing-guard: poll interval while the orchestrator binds its socket
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the orchestrator listens on its socket");
        Self {
            stream: BufReader::new(stream),
            next_id: 0,
            events: Vec::new(),
        }
    }

    async fn read_frame(&mut self, what: &str) -> Value {
        let mut line = String::new();
        let read = tokio::time::timeout(wait(), self.stream.read_line(&mut line))
            .await
            .unwrap_or_else(|_| panic!("{what} timed out"))
            .unwrap();
        assert_ne!(read, 0, "{what}: the connection ended");
        serde_json::from_str(&line).unwrap()
    }

    /// Call `method`, keeping any event read meanwhile; the result. Events
    /// buffered before the call are dropped, so a later [`Client::saw`]
    /// cannot be satisfied by an earlier call's extra event.
    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.events.clear();
        self.next_id += 1;
        let id = self.next_id;
        let mut frame =
            json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }).to_string();
        frame.push('\n');
        self.stream
            .get_mut()
            .write_all(frame.as_bytes())
            .await
            .unwrap();
        loop {
            let value = self.read_frame(method).await;
            if value["id"] == json!(id) {
                assert!(value.get("error").is_none(), "{method}: {value}");
                return value["result"].clone();
            }
            if value["method"] == "events.event" {
                self.events.push(value["params"]["event"].clone());
            }
        }
    }

    /// Read until an event of `ws` with type `event_type` arrived (or had).
    async fn saw(&mut self, ws: &WorkspaceId, event_type: &str) {
        let matches = |e: &Value| e["type"] == event_type && e["workspaceId"] == ws.as_str();
        // One deadline for the whole wait: other events keep resetting the
        // per-frame one.
        let deadline = tokio::time::Instant::now() + wait();
        while !self.events.iter().any(matches) {
            let value = tokio::time::timeout_at(deadline, self.read_frame(event_type))
                .await
                .unwrap_or_else(|_| panic!("no {event_type} event"));
            if value["method"] == "events.event" {
                self.events.push(value["params"]["event"].clone());
            }
        }
        self.events.retain(|e| !matches(e));
    }
}

/// Seed a workspace of `tenant` before any process claims it, then serve
/// the tenant from the binary; the four request-safe RPCs succeed and the
/// subscribed client sees their events. The orchestrator's log.
async fn exercise(request_writes: bool) -> Option<String> {
    let base = url()?;
    let run = uuid::Uuid::new_v4().simple().to_string();
    let (database, url) = fresh_database(&base, &run).await;
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    // The one tenant with client listeners.
    let tenant = intentd_orchestrator::DEFAULT_TENANT.to_owned();
    let dir = tempfile::tempdir().unwrap();

    let seed = Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(&tenant).unwrap(),
        PostgresOptions::default(),
        "seed",
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant");
    let ws = WorkspaceId::new();
    seed.insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("seed the workspace");

    let socket: PathBuf = dir.path().join("orchestrator.sock");
    let log_path = dir.path().join("orchestrator.log");
    let log_file = std::fs::File::create(&log_path).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_intentd-orchestrator"));
    command
        .env("INTENTD_POSTGRES_URL", &url)
        .env(
            "INTENTD_ORCHESTRATOR_INSTANCE",
            format!("orchestrator-{run}"),
        )
        .env_remove("INTENTD_POSTGRES_TENANTS")
        .env("INTENTD_ORCHESTRATOR_SOCKET", &socket)
        .env("INTENTD_ORCHESTRATOR_WS_PORT", "0")
        .env("INTENTD_DATA_DIR", dir.path())
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        // The orchestrator refuses to start without a tenant secret key.
        .env(
            "INTENTD_SECRETS_KEY",
            "WlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlo=",
        )
        .env("INTENTD_SECRETS_KEY_ID", "test")
        .stdin(Stdio::null())
        .stdout(log_file.try_clone().unwrap())
        .stderr(log_file);
    if request_writes {
        command.env(REQUEST_WRITES_ENV, "1");
    } else {
        command.env_remove(REQUEST_WRITES_ENV);
    }
    // Killed with its process group when this test ends.
    let child = GuardedChild::spawn(&mut command).expect("start the orchestrator");
    let _log = LogOnPanic(log_path.clone());

    let mut client = Client::connect(&socket).await;
    client
        .call("client.hello", json!({ "clientId": format!("e2e-{run}") }))
        .await;
    client
        .call(
            "events.subscribe",
            json!({
                "workspaceId": ws,
                "eventTypes": ["workspace:*", "note:*", "task:*", "comment:*"],
            }),
        )
        .await;

    let updated = client
        .call(
            "workspace.update",
            json!({ "workspaceId": ws, "title": "Renamed", "attention": "unread" }),
        )
        .await;
    assert_eq!(updated["workspace"]["title"], "Renamed", "{updated}");
    client.saw(&ws, "workspace:updated").await;

    let marked = client
        .call("workspace.markSeen", json!({ "workspaceId": ws }))
        .await;
    assert_eq!(marked["workspace"]["attention"], "none", "{marked}");
    client.saw(&ws, "workspace:attention-changed").await;

    client
        .call(
            "workspace.update",
            json!({ "workspaceId": ws, "attention": "review_required" }),
        )
        .await;
    client.saw(&ws, "workspace:updated").await;
    let dismissed = client
        .call("workspace.dismissAttention", json!({ "workspaceId": ws }))
        .await;
    assert_eq!(dismissed["workspace"]["attention"], "none", "{dismissed}");
    client.saw(&ws, "workspace:attention-changed").await;

    let toggled = client
        .call(
            "workspace.setAutoCommit",
            json!({ "workspaceId": ws, "enabled": false }),
        )
        .await;
    assert_eq!(
        toggled["autoCommit"],
        json!({ "enabled": false, "source": "workspace" })
    );
    client.saw(&ws, "workspace:updated").await;
    let read = client
        .call("workspace.getAutoCommit", json!({ "workspaceId": ws }))
        .await;
    assert_eq!(
        read["autoCommit"],
        json!({ "enabled": false, "source": "workspace" })
    );

    notes_tasks_and_comments(&mut client, &ws).await;

    let row = seed.get_workspace(&ws).await.expect("read the row back");
    assert_eq!(row.title, "Renamed");
    assert_eq!(row.attention, intent_core::WorkspaceAttention::None);
    let log = std::fs::read_to_string(&log_path).unwrap();

    drop(child);
    drop(seed);
    pool.close().await;
    let server = postgres::connect(&base, 1)
        .await
        .expect("connect to server");
    drop_database(&server, &database).await;
    server.close().await;
    Some(log)
}

/// The note, task, comment, primitive and context writes (stage C slices 2
/// and 3) over the socket: each succeeds and announces its event.
async fn notes_tasks_and_comments(client: &mut Client, ws: &WorkspaceId) {
    let listed = client.call("note.list", json!({ "workspaceId": ws })).await;
    assert!(
        listed["notes"]
            .as_array()
            .is_some_and(|notes| notes.iter().any(|n| n["id"] == "spec")),
        "the first list seeds the spec: {listed}"
    );
    client.saw(ws, "note:created").await;

    let created = client
        .call(
            "note.create",
            json!({ "workspaceId": ws, "title": "Plan", "content": "alpha beta\nanchor text" }),
        )
        .await;
    let note = created["note"]["id"]
        .as_str()
        .expect("the note id")
        .to_owned();
    client.saw(ws, "note:created").await;
    for (method, params) in [
        ("note.add", json!({ "content": "added line" })),
        ("note.edit", json!({ "old": "beta", "new": "gamma" })),
        (
            "note.editLines",
            json!({ "start": 1, "end": 1, "content": "alpha gamma delta" }),
        ),
        (
            "note.updateMetadata",
            json!({ "title": "Plan 2", "tags": ["e2e"] }),
        ),
        (
            "primitive.addCli",
            json!({ "command": "echo e2e", "description": "a command" }),
        ),
        (
            "primitive.addReference",
            json!({ "semanticId": "src/lib.rs#symbol:E2e", "description": "a reference" }),
        ),
        ("task.markAsTask", json!({ "status": "not_started" })),
    ] {
        let mut params = params;
        params["workspaceId"] = json!(ws);
        params["noteId"] = json!(note);
        client.call(method, params).await;
        client.saw(ws, "note:updated").await;
    }
    client
        .call(
            "task.updateNoteStatus",
            json!({ "workspaceId": ws, "noteId": note, "status": "in_progress" }),
        )
        .await;
    client.saw(ws, "task:status-changed").await;

    let checklist = client
        .call(
            "note.create",
            json!({
                "workspaceId": ws, "title": "Checklist",
                "content": "Steps\n\n- [ ] first step\n- [ ] second step",
            }),
        )
        .await;
    let checklist = checklist["note"]["id"]
        .as_str()
        .expect("the note id")
        .to_owned();
    client.saw(ws, "note:created").await;
    client
        .call(
            "task.updateStatus",
            json!({
                "workspaceId": ws, "noteId": checklist, "taskText": "first step", "status": "done",
            }),
        )
        .await;
    client.saw(ws, "note:updated").await;
    client
        .call(
            "note.setContent",
            json!({
                "workspaceId": ws, "noteId": checklist, "content": "anchor text here",
                "confirmReplacement": true,
            }),
        )
        .await;
    client.saw(ws, "note:updated").await;

    let added = client
        .call(
            "comment.add",
            json!({
                "workspaceId": ws, "noteId": checklist, "searchContext": "anchor text here",
                "commentTarget": "anchor", "comment": "root",
            }),
        )
        .await;
    let comment = added["commentId"]
        .as_str()
        .expect("the comment id")
        .to_owned();
    client.saw(ws, "comment:added").await;
    client
        .call(
            "comment.respond",
            json!({
                "workspaceId": ws, "noteId": checklist, "commentId": comment, "comment": "reply",
            }),
        )
        .await;
    client.saw(ws, "comment:added").await;
    client
        .call(
            "comment.resolveThread",
            json!({ "workspaceId": ws, "noteId": checklist, "commentId": comment }),
        )
        .await;
    client.saw(ws, "comment:resolved").await;

    client
        .call(
            "workspace.updateContext",
            json!({
                "workspaceId": ws, "items": [{ "id": "ctx-1", "kind": "note", "label": "e2e" }],
            }),
        )
        .await;
    client.saw(ws, "workspace:context-changed").await;
    client
        .call(
            "note.delete",
            json!({ "workspaceId": ws, "noteId": checklist }),
        )
        .await;
    client.saw(ws, "note:deleted").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_request_safe_rpcs_succeed_with_request_writes_on() {
    let Some(log) = exercise(true).await else {
        return;
    };
    assert!(
        log.contains(&format!("{REQUEST_WRITES_ENV} is on")),
        "the start reports the switch: {log}"
    );
    assert!(
        !log.contains("reached a process-local gate"),
        "no request write reached a process-local gate: {log}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_request_safe_rpcs_behave_the_same_with_request_writes_off() {
    let Some(log) = exercise(false).await else {
        return;
    };
    assert!(
        !log.contains(REQUEST_WRITES_ENV),
        "off by default, and not reported: {log}"
    );
}
