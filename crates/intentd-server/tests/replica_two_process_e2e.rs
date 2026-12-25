//! Replica mode (stage D) end to end, with real orchestrator binaries on one
//! Postgres tenant: `orch-a` holds the lease, `orch-b` serves the same
//! tenant as a replica (`INTENTD_SERVER_REPLICA=1`).
//!
//! 1. A client of B runs one call of every request-safe family; each row is
//!    read back through A, and B's events reach the shared log in the order
//!    B emitted them.
//! 2. A and B write one note 20 times each, concurrently (content and
//!    metadata): no update is lost and neither client sees an error.
//! 3. B refuses owner-only methods with `owner-required` naming `orch-a`,
//!    and a refused call opens no store write.
//! 4. B holds no lease row, runs no owner work, and its live tasks settle
//!    back after a burst of calls.
//! 5. A crashes (SIGKILL; its lease is lapsed by hand, standing in for the
//!    TTL): B claims the tenant and serves it as its owner, and a third
//!    replica `orch-c` names B. A process with the switch off does not
//!    become a replica. A clean stop of B (the owner) closes the tenant, and
//!    C exits.
//!
//! Events are request-reply only (stage D decision): each process's
//! clients see that process's events, and every event reaches the shared
//! log. The test checks the final rows, the events each writer emitted and
//! their order within each process, not which event is last in the log.
//!
//! Writes a JSON report (steps, timings, counts) to
//! `$INTENTD_REPLICA_E2E_REPORT`, or `replica_two_process_e2e.json` in
//! Cargo's test tmpdir.
//!
//! With `INTENTD_NATS_URL`, the NATS event fabric lifts the request-reply
//! limit: a client of either process sees every event of the tenant
//! ([`nats_events`]).
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(feature = "postgres", unix))]

mod common;
#[path = "replica_two_process_e2e/nats_events.rs"]
mod nats_events;
#[path = "replica_two_process_e2e/phase2_spread.rs"]
mod phase2_spread;
#[path = "replica_two_process_e2e/router_takeover.rs"]
mod router_takeover;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use intent_core::{AgentId, Principal, PrincipalId, WorkspaceId, WorkspaceInvite, WorkspaceRole};
use intent_services::test_support::fixtures;
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId};
use intent_store::{OrchestratorOnly, Store};
use intentd_server::serve::REPLICA_TOTALS_TARGET;
use intentd_server::{CLAIM_WAIT_ENV, DEFAULT_TENANT, REPLICA_ENV, REQUEST_WRITES_ENV};
use intentd_test_support::GuardedChild;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::UnixStream;

/// One step's budget.
fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(30))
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

// ---------------------------------------------------------------------------
// A database of its own: the binary listens for the `default` tenant only.

const DB_PREFIX: &str = "replica_e2e_";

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

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs()
}

async fn drop_database(server: &PgPool, name: &str) {
    // The name is this test's own `DB_PREFIX<secs>_<uuid>`.
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
    )))
    .execute(server)
    .await;
}

/// A fresh database (dropping this test's leftovers older than an hour);
/// its name and URL.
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
    (name.clone(), with_database(base, &name))
}

// ---------------------------------------------------------------------------
// The processes.

/// One orchestrator binary: its instance id, socket, log and child.
struct Orch {
    instance: String,
    socket: PathBuf,
    log: PathBuf,
    child: GuardedChild,
}

impl Orch {
    fn start(url: &str, dir: &Path, instance: &str, extra: &[(&str, &str)]) -> Self {
        let data = dir.join(instance);
        std::fs::create_dir_all(&data).unwrap();
        let socket = data.join("server.sock");
        let log = dir.join(format!("{instance}.log"));
        let out = std::fs::File::create(&log).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_intentd-server"));
        command
            .env("INTENTD_POSTGRES_URL", url)
            .env_remove("INTENTD_POSTGRES_TENANTS")
            .env("INTENTD_SERVER_INSTANCE", instance)
            .env("INTENTD_SERVER_SOCKET", &socket)
            .env("INTENTD_SERVER_WS_PORT", "0")
            .env("INTENTD_DATA_DIR", &data)
            .env("RUST_LOG", format!("info,{REPLICA_TOTALS_TARGET}=trace"))
            .env("NO_COLOR", "1")
            .env(
                "INTENTD_SECRETS_KEY",
                "WlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlo=",
            )
            .env("INTENTD_SECRETS_KEY_ID", "test")
            .env_remove(REPLICA_ENV)
            .env(REQUEST_WRITES_ENV, "1")
            // Multi-process forwarding/spread tests exercise `host.exec`, `host.execStream`,
            // and `/tunnel` across holder/replica hand-offs.
            .env(intentd_server::ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV, "1")
            .stdin(Stdio::null())
            .stdout(out.try_clone().unwrap())
            .stderr(out);
        for (name, value) in extra {
            command.env(name, value);
        }
        let child = GuardedChild::spawn(&mut command).expect("start the orchestrator");
        Self {
            instance: instance.to_owned(),
            socket,
            log,
            child,
        }
    }

    fn text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Wait until the log has `line`; the log.
    async fn logged(&self, line: &str) -> String {
        tokio::time::timeout(wait(), async {
            loop {
                let text = self.text();
                if text.contains(line) {
                    return text;
                }
                // timing-guard: poll interval while waiting for a log line
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} never logged {line:?}:\n{}", self.instance, self.text()))
    }

    /// Wait until the log has `line` after the first `after`; the log.
    async fn logged_after(&self, after: &str, line: &str) -> String {
        tokio::time::timeout(wait(), async {
            loop {
                let text = self.text();
                if text
                    .split_once(after)
                    .is_some_and(|(_, rest)| rest.contains(line))
                {
                    return text;
                }
                // timing-guard: poll interval while waiting for a log line
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{} never logged {line:?} after {after:?}:\n{}",
                self.instance,
                self.text()
            )
        })
    }

    #[track_caller]
    fn signal(&self, signal: &str) {
        let status = Command::new("kill")
            .args([signal, &self.child.id().to_string()])
            .status()
            .expect("send a signal");
        assert!(status.success());
    }

    async fn exit_code(&mut self) -> Option<i32> {
        let child = &mut self.child;
        tokio::time::timeout(wait(), async {
            loop {
                if let Some(status) = child.try_wait().expect("poll the orchestrator") {
                    return status.code();
                }
                // timing-guard: poll interval while waiting for the process to exit
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} did not exit", self.instance))
    }

    /// The replica totals lines logged so far (`REPLICA_TOTALS_TARGET`).
    fn totals(&self) -> Vec<Totals> {
        self.text()
            .lines()
            .filter(|line| line.contains("replica totals"))
            .map(Totals::parse)
            .collect()
    }

    /// The first totals line logged after the `seen` lines already read.
    async fn next_totals(&self, seen: usize) -> Totals {
        tokio::time::timeout(wait(), async {
            loop {
                if let Some(next) = self.totals().into_iter().nth(seen) {
                    return next;
                }
                // timing-guard: poll interval while waiting for the watcher's next poll
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} logged no totals:\n{}", self.instance, self.text()))
    }

    /// Totals read strictly after now: everything done before this call is
    /// in them.
    async fn totals_after_now(&self) -> Totals {
        let seen = self.totals().len();
        // The line being written now may predate the calls: skip it.
        let _ = self.next_totals(seen).await;
        self.next_totals(seen + 1).await
    }
}

/// A replica's totals, as its lease watcher logged them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Totals {
    dispatches: u64,
    writes_opened: u64,
    owner_writes: u64,
    owner_local: u64,
    refused_starts: u64,
    alive_tasks: u64,
}

impl Totals {
    fn json(self) -> Value {
        json!({
            "dispatches": self.dispatches,
            "writesOpened": self.writes_opened,
            "ownerWrites": self.owner_writes,
            "ownerLocal": self.owner_local,
            "refusedStarts": self.refused_starts,
            "aliveTasks": self.alive_tasks,
        })
    }

    fn parse(line: &str) -> Self {
        let field = |name: &str| -> u64 {
            let key = format!("{name}=");
            let at = line
                .find(&key)
                .unwrap_or_else(|| panic!("no {name} in {line}"));
            line[at + key.len()..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse()
                .unwrap_or_else(|_| panic!("{name} in {line}"))
        };
        Self {
            dispatches: field("dispatches"),
            writes_opened: field("writes_opened"),
            owner_writes: field("owner_writes"),
            owner_local: field("owner_local"),
            refused_starts: field("refused_starts"),
            alive_tasks: field("alive_tasks"),
        }
    }
}

// ---------------------------------------------------------------------------
// A local-socket client that keeps the events it reads.

struct Client {
    name: String,
    stream: BufReader<UnixStream>,
    next_id: i64,
    events: Vec<Value>,
    /// Every event read, in arrival order (this process's emission order).
    all: Vec<Value>,
}

impl Client {
    async fn connect(name: &str, path: &Path) -> Self {
        let stream = tokio::time::timeout(wait(), async {
            loop {
                if let Ok(stream) = UnixStream::connect(path).await {
                    return stream;
                }
                // timing-guard: poll interval while the orchestrator binds its socket
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{name}: nothing listens on {}", path.display()));
        let mut client = Self {
            name: name.to_owned(),
            stream: BufReader::new(stream),
            next_id: 0,
            events: Vec::new(),
            all: Vec::new(),
        };
        client
            .ok(
                "client.hello",
                json!({ "clientId": format!("e2e-{name}-{}", uuid::Uuid::new_v4().simple()) }),
            )
            .await;
        client
    }

    fn keep(&mut self, frame: &Value) {
        let event = frame["params"]["event"].clone();
        self.all.push(event.clone());
        self.events.push(event);
    }

    async fn read_frame(&mut self, what: &str) -> Value {
        let mut line = String::new();
        let read = tokio::time::timeout(wait(), self.stream.read_line(&mut line))
            .await
            .unwrap_or_else(|_| panic!("{}: {what} timed out", self.name))
            .unwrap();
        assert_ne!(read, 0, "{}: {what}: the connection ended", self.name);
        serde_json::from_str(&line).unwrap()
    }

    /// Call `method`; the whole response. Events read meanwhile are kept.
    async fn call(&mut self, method: &str, params: Value) -> Value {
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
                return value;
            }
            if value["method"] == "events.event" {
                self.keep(&value);
            }
        }
    }

    /// Call `method`, failing on an error; the result.
    async fn ok(&mut self, method: &str, params: Value) -> Value {
        let reply = self.call(method, params).await;
        assert!(
            reply.get("error").is_none(),
            "{}: {method}: {reply}",
            self.name
        );
        reply["result"].clone()
    }

    /// Read until an event of type `event_type` arrived (or had); it is
    /// taken off the buffer.
    async fn saw(&mut self, event_type: &str) -> Value {
        let deadline = tokio::time::Instant::now() + wait();
        loop {
            if let Some(at) = self.events.iter().position(|e| e["type"] == event_type) {
                return self.events.remove(at);
            }
            let value = tokio::time::timeout_at(deadline, self.read_frame(event_type))
                .await
                .unwrap_or_else(|_| panic!("{}: no {event_type} event", self.name));
            if value["method"] == "events.event" {
                self.keep(&value);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The report.

#[derive(Default)]
struct Report {
    started: Option<Instant>,
    steps: Vec<Value>,
    last: Option<Instant>,
    /// B's replica lines, read before B stops.
    b_log_excerpt: Option<Vec<String>>,
}

impl Report {
    fn begin(&mut self) {
        let now = Instant::now();
        self.started = Some(now);
        self.last = Some(now);
    }

    fn step(&mut self, name: &str, details: Value) {
        let now = Instant::now();
        let ms = |since: Option<Instant>| since.map_or(0, |at| now.duration_since(at).as_millis());
        eprintln!("step {name}: {} ms", ms(self.last));
        let mut step = json!({ "step": name, "ms": ms(self.last), "atMs": ms(self.started) });
        step["details"] = details;
        self.steps.push(step);
        self.last = Some(now);
    }

    fn write(&self, extra: Value) -> PathBuf {
        let path = std::env::var_os("INTENTD_REPLICA_E2E_REPORT").map_or_else(
            || Path::new(env!("CARGO_TARGET_TMPDIR")).join("replica_two_process_e2e.json"),
            PathBuf::from,
        );
        let total = self
            .started
            .map_or(0, |at| Instant::now().duration_since(at).as_millis());
        let mut report = json!({
            "test": "replica_two_process_e2e",
            "totalMs": total,
            "steps": self.steps,
        });
        report["summary"] = extra;
        std::fs::write(&path, serde_json::to_string_pretty(&report).unwrap())
            .expect("write the report");
        eprintln!("report: {}", path.display());
        path
    }
}

// ---------------------------------------------------------------------------
// Fixtures, seeded through the store before A starts (the owner-only
// fixtures: an agent with unseen messages, principals, invites).

struct Seeded {
    ws: WorkspaceId,
    agent: AgentId,
    last_message: String,
    guest: PrincipalId,
    collaborator: PrincipalId,
    invite: String,
    host_invite: String,
}

async fn seed_principal(store: &Store, login: &str) -> PrincipalId {
    let principal = Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: None,
        login: Some(login.into()),
        display_name: Some(login.into()),
        avatar_url: None,
        is_primary: false,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    store
        .upsert_principal(&principal)
        .await
        .expect("seed the principal");
    store
        .insert_principal_credential(&principal.id, &uuid::Uuid::new_v4().simple().to_string())
        .await
        .expect("seed a credential");
    principal.id
}

async fn seed(store: &Store) -> Seeded {
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("seed the workspace");
    let agent = AgentId::from(format!("agent-{}", uuid::Uuid::new_v4().simple()).as_str());
    store
        .insert_agent_session(&fixtures::session(&agent, &ws))
        .await
        .expect("seed the agent");
    for role in ["user", "assistant"] {
        store
            .append_agent_message(&agent, role, &json!("hi"), &intent_core::now_iso())
            .await
            .expect("seed a message");
    }
    let last_message = store
        .get_agent_messages(&agent, Some(1))
        .await
        .expect("read the messages")
        .pop()
        .expect("the last message")
        .id;
    let guest = seed_principal(store, "guest").await;
    let collaborator = seed_principal(store, "collaborator").await;
    store
        .add_workspace_member(&ws, &collaborator, WorkspaceRole::Collaborator)
        .await
        .expect("seat the collaborator");
    let primary = store.get_primary_principal().await.expect("primary").id;
    let invite = WorkspaceInvite {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.clone(),
        secret_hash: uuid::Uuid::new_v4().simple().to_string(),
        secret: None,
        created_by_principal_id: primary.clone(),
        pin_identity: None,
        pin_github_user_id: None,
        pin_login: None,
        created_at: intent_core::now_iso(),
        expires_at: "2999-01-01T00:00:00.000Z".into(),
        redeemed_at: None,
        redeemed_by_principal_id: None,
        revoked_at: None,
        redemption_count: 0,
    };
    store
        .insert_workspace_invite(&invite)
        .await
        .expect("seed the invite");
    let host_invite = intent_core::HostInvite::new(
        uuid::Uuid::new_v4().to_string(),
        primary,
        intent_core::PrincipalIdentity::github(
            i64::try_from(uuid::Uuid::new_v4().as_u128() % 1_000_000_000).unwrap(),
        ),
        "invitee".into(),
        uuid::Uuid::new_v4().simple().to_string(),
        None,
    )
    .expect("a host invite");
    store
        .insert_host_invite(&host_invite)
        .await
        .expect("seed the host invite");
    Seeded {
        ws,
        agent,
        last_message,
        guest,
        collaborator,
        invite: invite.id,
        host_invite: host_invite.id,
    }
}

// ---------------------------------------------------------------------------
// Database reads.

async fn leases_held_by(pool: &PgPool, holder: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM lease WHERE tenant_id = $1 AND holder = $2")
        .bind(DEFAULT_TENANT)
        .bind(holder)
        .fetch_one(pool)
        .await
        .expect("count the lease rows")
}

/// The job leases `holder` still holds live, as (kind, key).
async fn live_job_leases(pool: &PgPool, holder: &str) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT substr(scope, length($3) + 1), lease_key FROM lease \
         WHERE tenant_id = $1 AND holder = $2 AND starts_with(scope, $3) \
         AND expires_at > clock_timestamp() ORDER BY scope, lease_key",
    )
    .bind(DEFAULT_TENANT)
    .bind(holder)
    .bind(intent_store::JOB_LEASE_SCOPE_PREFIX)
    .fetch_all(pool)
    .await
    .expect("read the live job leases")
}

async fn tenant_holder(pool: &PgPool) -> Option<String> {
    sqlx::query_scalar(
        "SELECT COALESCE(holder, '') FROM lease \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(DEFAULT_TENANT)
    .fetch_optional(pool)
    .await
    .expect("read the tenant lease")
}

async fn lease_rows(pool: &PgPool) -> Value {
    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT scope, lease_key, holder FROM lease WHERE tenant_id = $1 ORDER BY scope, lease_key",
    )
    .bind(DEFAULT_TENANT)
    .fetch_all(pool)
    .await
    .expect("read the lease rows");
    json!(rows
        .into_iter()
        .map(|(scope, key, holder)| json!({ "scope": scope, "key": key, "holder": holder }))
        .collect::<Vec<_>>())
}

/// What a refused call could have written: each table's row count, and a
/// digest of the rows the refused calls target (`ws`'s row, the settings,
/// app storage and drafts), so an update fails the comparison as an insert
/// does. Owner background work could touch other rows, so they get counts
/// only.
const REFUSAL_COUNTED: &[&str] = &["event", "agent_session", "agent_message", "note"];
const REFUSAL_DIGESTED: &[&str] = &["intent_app_storage", "draft", "settings", "tenant_config"];

async fn row_fingerprints(pool: &PgPool, ws: &WorkspaceId) -> BTreeMap<String, Value> {
    let mut prints = BTreeMap::new();
    for table in REFUSAL_COUNTED {
        let sql = format!("SELECT count(*) FROM {table} WHERE tenant_id = $1");
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(DEFAULT_TENANT)
            .fetch_one(pool)
            .await
            .unwrap_or_else(|e| panic!("count {table}: {e}"));
        prints.insert((*table).to_owned(), json!(count));
    }
    for table in REFUSAL_DIGESTED {
        let sql = format!(
            "SELECT count(*), md5(string_agg(t::text, ',' ORDER BY t::text)) \
             FROM {table} t WHERE tenant_id = $1"
        );
        let (count, digest): (i64, Option<String>) = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(DEFAULT_TENANT)
            .fetch_one(pool)
            .await
            .unwrap_or_else(|e| panic!("digest {table}: {e}"));
        prints.insert((*table).to_owned(), json!([count, digest]));
    }
    let row: Option<String> =
        sqlx::query_scalar("SELECT md5(t::text) FROM workspace t WHERE tenant_id = $1 AND id = $2")
            .bind(DEFAULT_TENANT)
            .bind(ws.as_str())
            .fetch_optional(pool)
            .await
            .expect("digest the workspace row");
    prints.insert("workspace row".to_owned(), json!(row));
    prints
}

/// The `row_seq` of each event id that has a row.
async fn row_seqs(pool: &PgPool, ids: &[String]) -> BTreeMap<String, i64> {
    let rows: Vec<(String, i64)> =
        sqlx::query_as("SELECT id, row_seq FROM event WHERE tenant_id = $1 AND id = ANY($2)")
            .bind(DEFAULT_TENANT)
            .bind(ids)
            .fetch_all(pool)
            .await
            .expect("read the event rows");
    rows.into_iter().collect()
}

/// Wait until every event in `required` has a row (the event writer
/// appends after the reply). Then the rows of every event `who` streamed
/// (`streamed`, in arrival order; transient events have none) are in the
/// log in that order: one process appends in the order it emits. The
/// `row_seq`s of `required`.
async fn durable_in_order(
    pool: &PgPool,
    who: &str,
    required: &[String],
    streamed: &[Value],
) -> (Vec<i64>, usize) {
    tokio::time::timeout(wait(), async {
        loop {
            if row_seqs(pool, required).await.len() == required.len() {
                return;
            }
            // timing-guard: poll interval while the event writer appends
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{who}: not every event reached the log"));
    let ids: Vec<String> = streamed.iter().map(event_id).collect();
    let seqs = row_seqs(pool, &ids).await;
    let ordered: Vec<(&str, i64)> = streamed
        .iter()
        .zip(&ids)
        .filter_map(|(event, id)| {
            seqs.get(id)
                .map(|seq| (event["type"].as_str().unwrap_or("?"), *seq))
        })
        .collect();
    assert!(
        ordered.windows(2).all(|pair| pair[0].1 < pair[1].1),
        "{who}: its events are in the log in the order it emitted them: {ordered:?}"
    );
    (required.iter().map(|id| seqs[id]).collect(), ordered.len())
}

#[track_caller]
fn assert_owner_required(reply: &Value, method: &str, holder: Option<&str>) {
    assert_eq!(reply["error"]["code"], -32003, "{method}: {reply}");
    assert_eq!(
        reply["error"]["data"],
        json!({ "code": "owner-required", "method": method, "leaseHolder": holder, "retryable": true }),
        "{method}: {reply}"
    );
}

#[track_caller]
fn event_id(event: &Value) -> String {
    event["id"]
        .as_str()
        .unwrap_or_else(|| panic!("an event id: {event}"))
        .to_owned()
}

/// Lines of `text` that start owner work, or serve the tenant as its owner.
fn owner_lines(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|line| {
            line.contains("agent manager ready")
                || line.contains("interrupted-agent resume decision")
                || line.contains("re-armed stored delete deadlines")
                || (line.contains("serving the tenant") && !line.contains("as a replica"))
        })
        .collect()
}

// ---------------------------------------------------------------------------

/// What every step shares: the database, a store handle for seeding and
/// reads no RPC exposes, the processes' scratch folder and the report.
struct Scenario {
    url: String,
    pool: PgPool,
    store: Store,
    dir: tempfile::TempDir,
    seeded: Seeded,
    report: Report,
}

impl Scenario {
    fn ws(&self) -> &WorkspaceId {
        &self.seeded.ws
    }

    fn start(&self, instance: &str, extra: &[(&str, &str)]) -> Orch {
        Orch::start(&self.url, self.dir.path(), instance, extra)
    }
}

const SUBSCRIBED: &[&str] = &[
    "workspace:*",
    "note:*",
    "task:*",
    "comment:*",
    "discussion:*",
    "agent:*",
    "host:*",
];

/// Writes per process in the concurrent step.
const WRITES: usize = 20;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_orchestrators_serve_one_tenant_as_owner_and_replica() {
    let Some(base) = url() else { return };
    let mut report = Report::default();
    report.begin();
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let (database, url) = fresh_database(&base, &run).await;
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    let store = Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(DEFAULT_TENANT).unwrap(),
        PostgresOptions::default(),
        "seed",
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant");
    let seeded = seed(&store).await;
    report.step("seed", json!({ "database": database }));
    let mut s = Scenario {
        url,
        pool,
        store,
        dir: {
            let dir = tempfile::tempdir().unwrap();
            intentd_test_support::record_test_tempdir(dir.path());
            dir
        },
        seeded,
        report,
    };

    let (mut a, b, mut on_a, mut on_b) = start_owner_and_replica(&mut s).await;
    let _logs = LogOnPanic(vec![a.log.clone(), b.log.clone()]);
    let (families, note) = request_safe_families_on_the_replica(&mut s, &mut on_a, &mut on_b).await;
    let (on_a, mut on_b) = concurrent_writes_to_one_note(&mut s, on_a, on_b).await;
    let refused = refusals_open_no_write(&mut s, &b, &mut on_b).await;
    the_replica_runs_no_owner_work(&mut s, &b, &mut on_b, &note).await;
    drop(on_a);
    drop(on_b);
    let mut c = the_replica_takes_over_a_crashed_owner(&mut s, &mut a, &b, &note).await;
    let _logs = LogOnPanic(vec![b.log.clone(), c.log.clone()]);
    the_switch_off_does_not_replicate(&mut s).await;
    a_clean_owner_stop_stops_the_replicas(&mut s, b, &mut c).await;

    let excerpt = s.report.b_log_excerpt.take();
    let path = s.report.write(json!({
        "families": families,
        "refused": refused,
        "concurrentWrites": 2 * WRITES,
        "bLogExcerpt": excerpt,
    }));
    assert!(path.exists());

    let Scenario { pool, store, .. } = s;
    drop(store);
    pool.close().await;
    let server = postgres::connect(&base, 1)
        .await
        .expect("connect to server");
    drop_database(&server, &database).await;
    server.close().await;
}

/// Step 1: A claims the tenant; B, started with the switch on, serves it as a
/// replica naming A. A client of each subscribes to the workspace.
async fn start_owner_and_replica(s: &mut Scenario) -> (Orch, Orch, Client, Client) {
    let a = s.start("orch-a", &[]);
    a.logged("serving the tenant").await;
    let mut on_a = Client::connect("client-a", &a.socket).await;
    let b = s.start("orch-b", &[(REPLICA_ENV, "1"), (CLAIM_WAIT_ENV, "0")]);
    let text = b.logged("serving the tenant as a replica").await;
    assert!(text.contains("orch-a"), "B names the lease holder: {text}");
    let mut on_b = Client::connect("client-b", &b.socket).await;
    for client in [&mut on_a, &mut on_b] {
        client
            .ok(
                "events.subscribe",
                json!({ "workspaceId": s.ws(), "eventTypes": SUBSCRIBED }),
            )
            .await;
    }
    assert_eq!(tenant_holder(&s.pool).await.as_deref(), Some("orch-a"));
    let leases = lease_rows(&s.pool).await;
    s.report.step(
        "start",
        json!({ "owner": "orch-a", "replica": "orch-b", "leases": leases }),
    );
    (a, b, on_a, on_b)
}

/// Step 2: One call of every request-safe family on B, each read back on A;
/// B's events reach the shared log in the order B emitted them. The
/// families run and the note B created.
#[expect(
    clippy::too_many_lines,
    reason = "one call and one read-back per family"
)]
async fn request_safe_families_on_the_replica(
    s: &mut Scenario,
    on_a: &mut Client,
    on_b: &mut Client,
) -> (Vec<&'static str>, String) {
    let ws = s.ws().clone();
    let seeded = &s.seeded;
    // A discussion needs the owner (discussion.send is owner-only).
    let sent = on_a
        .ok(
            "discussion.send",
            json!({
                "workspaceId": ws,
                "messageId": format!("msg-{}", uuid::Uuid::new_v4().simple()),
                "body": "hello",
                "createConversation": true,
            }),
        )
        .await;
    let conversation = sent["conversation"]["id"].as_str().unwrap().to_owned();
    let message = sent["message"]["id"].as_str().unwrap().to_owned();
    on_b.events.clear();
    on_b.all.clear();

    let mut b_events: Vec<Value> = Vec::new();
    let mut families = Vec::new();
    // Call `method` on B, then wait for each of the events it announces.
    macro_rules! on_b {
        ($method:expr, $params:expr, [$($event:expr),*]) => {{
            // An earlier call's extra event must not stand for this one's.
            on_b.events.clear();
            let result = on_b.ok($method, $params).await;
            $( b_events.push(on_b.saw($event).await); )*
            families.push($method);
            result
        }};
    }
    on_b!(
        "workspace.update",
        json!({ "workspaceId": ws, "title": "Renamed on B" }),
        ["workspace:updated"]
    );
    let created = on_b!(
        "note.create",
        json!({ "workspaceId": ws, "title": "From B", "content": "alpha\nanchor text" }),
        ["note:created"]
    );
    let note = created["note"]["id"].as_str().unwrap().to_owned();
    on_b!(
        "note.add",
        json!({ "workspaceId": ws, "noteId": note, "content": "added on B" }),
        ["note:updated"]
    );
    on_b!(
        "primitive.addCli",
        json!({ "workspaceId": ws, "noteId": note, "command": "echo b", "description": "cli" }),
        ["note:updated"]
    );
    on_b!(
        "task.markAsTask",
        json!({ "workspaceId": ws, "noteId": note, "status": "not_started" }),
        ["note:updated"]
    );
    on_b!(
        "task.updateNoteStatus",
        json!({ "workspaceId": ws, "noteId": note, "status": "in_progress" }),
        ["task:status-changed"]
    );
    let comment = on_b!(
        "comment.add",
        json!({
            "workspaceId": ws, "noteId": note, "searchContext": "anchor text",
            "commentTarget": "anchor", "comment": "from B",
        }),
        ["comment:added"]
    );
    let comment = comment["commentId"].as_str().unwrap().to_owned();
    on_b!(
        "workspace.updateContext",
        json!({ "workspaceId": ws, "items": [{ "id": "ctx-b", "kind": "note", "label": "B" }] }),
        ["workspace:context-changed"]
    );
    on_b!(
        "workspace.members.add",
        json!({ "workspaceId": ws, "principalId": seeded.guest }),
        ["workspace:updated"]
    );
    on_b!(
        "workspace.members.setRole",
        json!({ "workspaceId": ws, "principalId": seeded.collaborator, "role": "manager" }),
        ["workspace:updated"]
    );
    on_b!(
        "workspace.invite.revoke",
        json!({ "workspaceId": ws, "inviteId": seeded.invite }),
        ["workspace:updated"]
    );
    on_b!(
        "discussion.rename",
        json!({ "workspaceId": ws, "conversationId": conversation, "name": "Renamed on B" }),
        []
    );
    on_b!(
        "discussion.react",
        json!({
            "workspaceId": ws, "conversationId": conversation, "messageId": message,
            "reaction": "👍", "active": true,
        }),
        []
    );
    on_b!(
        "host.invite.revoke",
        json!({ "inviteId": seeded.host_invite }),
        []
    );
    on_b!(
        "agent.markSeen",
        json!({ "workspaceId": ws, "agentId": seeded.agent, "messageId": seeded.last_message }),
        ["agent:updated"]
    );
    // After agent.markSeen: marking the workspace seen also moves every
    // agent's marker, which would leave agent.markSeen nothing to do.
    on_b!("workspace.markSeen", json!({ "workspaceId": ws }), []);
    on_b!(
        "drafts.set",
        json!({ "workspaceId": ws, "agentId": seeded.agent, "text": "draft on B" }),
        []
    );
    let drafts: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM draft WHERE tenant_id = $1 AND agent_id = $2 AND text = 'draft on B'",
    )
    .bind(DEFAULT_TENANT)
    .bind(seeded.agent.as_str())
    .fetch_one(&s.pool)
    .await
    .expect("read the draft");
    assert_eq!(drafts, 1, "B stored the draft");
    on_b!(
        "drafts.clear",
        json!({ "workspaceId": ws, "agentId": seeded.agent }),
        []
    );

    // Read back on A.
    let row = on_a.ok("workspace.get", json!({ "workspaceId": ws })).await;
    assert_eq!(row["workspace"]["title"], "Renamed on B", "{row}");
    let got = on_a
        .ok("note.get", json!({ "workspaceId": ws, "noteId": note }))
        .await;
    let got_note = got.get("note").unwrap_or(&got).clone();
    assert_eq!(got_note["title"], "From B");
    assert!(
        got_note["content"]
            .as_str()
            .is_some_and(|c| c.contains("added on B") && c.contains("echo b")),
        "{got_note}"
    );
    let task = on_a
        .ok("task.get", json!({ "workspaceId": ws, "taskNoteId": note }))
        .await;
    assert_eq!(task["task"]["status"], "in_progress", "{task}");
    let comments = on_a
        .ok("comment.list", json!({ "workspaceId": ws, "noteId": note }))
        .await;
    assert!(comments.to_string().contains(&comment), "{comments}");
    let ui_context = on_a
        .ok("workspace.getContext", json!({ "workspaceId": ws }))
        .await;
    assert!(ui_context.to_string().contains("ctx-b"), "{ui_context}");
    let members = on_a
        .ok("workspace.members.list", json!({ "workspaceId": ws }))
        .await;
    let role = |principal: &PrincipalId| {
        members["members"]
            .as_array()
            .and_then(|all| all.iter().find(|m| m["principalId"] == principal.as_str()))
            .map(|m| m["role"].clone())
    };
    assert_eq!(
        role(&seeded.guest),
        Some(json!("collaborator")),
        "{members}"
    );
    assert_eq!(
        role(&seeded.collaborator),
        Some(json!("manager")),
        "{members}"
    );
    let invites = on_a
        .ok("workspace.invite.list", json!({ "workspaceId": ws }))
        .await;
    assert!(
        !invites.to_string().contains(&seeded.invite),
        "revoked: {invites}"
    );
    let host_invites = on_a.ok("host.invite.list", json!({})).await;
    assert!(
        !host_invites.to_string().contains(&seeded.host_invite),
        "revoked: {host_invites}"
    );
    let conversations = on_a
        .ok("discussion.conversations", json!({ "workspaceId": ws }))
        .await;
    assert!(
        conversations.to_string().contains("Renamed on B"),
        "{conversations}"
    );
    let messages = on_a
        .ok(
            "discussion.list",
            json!({ "workspaceId": ws, "conversationId": conversation }),
        )
        .await;
    assert!(
        messages.to_string().contains("👍"),
        "B's reaction: {messages}"
    );
    // The seen marker (no read RPC exposes it): read from the store.
    let session = s
        .store
        .get_agent_session_summary(&seeded.agent)
        .await
        .expect("read the session");
    assert_eq!(
        session.last_seen_message_id(),
        Some(seeded.last_message.as_str()),
        "B moved the seen marker"
    );

    let b_ids: Vec<String> = b_events.iter().map(event_id).collect();
    let (_, b_durable) = durable_in_order(&s.pool, "orch-b", &b_ids, &on_b.all).await;
    s.report.step(
        "request-safe families on B, read on A",
        json!({
            "families": families, "bEventsChecked": b_ids.len(),
            "bEventsStreamed": on_b.all.len(), "bEventsDurableInOrder": b_durable,
        }),
    );
    (families, note)
}

/// Write `note` [`WRITES`] times through `client` (a line, then a tag, in
/// turn); the client back and every error reply.
async fn write_note(
    mut client: Client,
    who: &'static str,
    ws: WorkspaceId,
    note: String,
) -> (Client, Vec<Value>) {
    let mut errors = Vec::new();
    for i in 0..WRITES {
        let (method, params) = if i % 2 == 0 {
            (
                "note.add",
                json!({ "workspaceId": ws, "noteId": note, "content": format!("{who}-{i}") }),
            )
        } else {
            (
                "note.updateMetadata",
                json!({ "workspaceId": ws, "noteId": note, "tags": [format!("{who}-{i}")] }),
            )
        };
        let reply = client.call(method, params).await;
        if reply.get("error").is_some() {
            errors.push(reply);
        }
    }
    (client, errors)
}

/// Step 3: A and B write one note [`WRITES`] times each, at once: neither client
/// sees an error, every line is kept, every write gets its own rev, and each
/// process's events reach the log in the order it made them.
async fn concurrent_writes_to_one_note(
    s: &mut Scenario,
    mut on_a: Client,
    on_b: Client,
) -> (Client, Client) {
    let ws = s.ws().clone();
    let created = on_a
        .ok(
            "note.create",
            json!({ "workspaceId": ws, "title": "Shared", "content": "shared" }),
        )
        .await;
    let shared = created["note"]["id"].as_str().unwrap().to_owned();
    let note_rev = || {
        sqlx::query_scalar::<_, i64>("SELECT rev FROM note WHERE tenant_id = $1 AND id = $2")
            .bind(DEFAULT_TENANT)
            .bind(&shared)
            .fetch_one(&s.pool)
    };
    let created_rev = note_rev().await.expect("read the note's rev");
    let mut on_b = on_b;
    for client in [&mut on_a, &mut on_b] {
        client.events.clear();
        client.all.clear();
    }
    let started = Instant::now();
    let (from_a, from_b) = tokio::join!(
        tokio::spawn(write_note(on_a, "A", ws.clone(), shared.clone())),
        tokio::spawn(write_note(on_b, "B", ws.clone(), shared.clone())),
    );
    let concurrent_ms = started.elapsed().as_millis();
    let (mut on_a, a_errors) = from_a.unwrap();
    let (mut on_b, b_errors) = from_b.unwrap();
    assert!(
        a_errors.is_empty(),
        "no error reached A's client: {a_errors:?}"
    );
    assert!(
        b_errors.is_empty(),
        "no error reached B's client: {b_errors:?}"
    );

    let got = on_a
        .ok("note.get", json!({ "workspaceId": ws, "noteId": shared }))
        .await;
    let got = got.get("note").unwrap_or(&got).clone();
    let content = got["content"].as_str().unwrap();
    for who in ["A", "B"] {
        for i in (0..WRITES).step_by(2) {
            assert!(
                content.lines().any(|line| line == format!("{who}-{i}")),
                "{who}-{i} was not lost: {content}"
            );
        }
    }
    let rev = note_rev().await.expect("read the note's rev");
    let writes = 2 * i64::try_from(WRITES).unwrap();
    // One rev per write: nothing was lost or merged.
    assert_eq!(rev, created_rev + writes, "{got}");

    // Each process's clients see that process's own writes' events, in the
    // order it made them; all of them are in the log in that order.
    let mut per_writer = BTreeMap::new();
    let mut revs = Vec::new();
    for (who, client) in [("orch-a", &mut on_a), ("orch-b", &mut on_b)] {
        let mut ids = Vec::new();
        let mut own = Vec::new();
        while ids.len() < WRITES {
            let event = client.saw("note:updated").await;
            if event["data"]["noteId"] == shared.as_str() {
                ids.push(event_id(&event));
                own.push(
                    event["data"]["note"]["rev"]
                        .as_i64()
                        .expect("the event's rev"),
                );
            }
        }
        assert!(
            own.windows(2).all(|pair| pair[0] < pair[1]),
            "{who}: its writes' revs rise in the order it made them: {own:?}"
        );
        revs.extend(own);
        let (seqs, durable) = durable_in_order(&s.pool, who, &ids, &client.all).await;
        per_writer.insert(
            who,
            json!({ "noteUpdated": ids.len(), "rowSeqs": seqs, "streamedDurableInOrder": durable }),
        );
    }
    let durable: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM event WHERE tenant_id = $1 AND event_type = 'note:updated' \
         AND data_json::jsonb ->> 'noteId' = $2",
    )
    .bind(DEFAULT_TENANT)
    .bind(&shared)
    .fetch_one(&s.pool)
    .await
    .expect("count the note's events");
    assert_eq!(durable, writes);
    // An event's `data.note` is the note as read when it is published, not
    // as its write left it: the other process's write can land in between,
    // so two events may name the same rev (06-events.md: concurrent
    // mutations can coalesce to current state; CI run 47944310095 saw
    // [.., 26, 28, 28, ..]). One rev per write is the note's rev above.
    // Events name only revs the writes made, and the last one names the
    // final rev.
    revs.sort_unstable();
    assert!(
        revs.iter()
            .all(|rev| ((created_rev + 1)..=(created_rev + writes)).contains(rev)),
        "every event names a rev of these writes: {revs:?}"
    );
    assert_eq!(
        revs.last(),
        Some(&rev),
        "an event names the final rev: {revs:?}"
    );
    s.report.step(
        "concurrent note writes",
        json!({
            "writesPerProcess": WRITES, "createdRev": created_rev, "finalRev": rev,
            "durableNoteUpdated": durable, "perWriter": per_writer, "wallMs": concurrent_ms,
        }),
    );
    (on_a, on_b)
}

/// Step 4: B refuses owner-only methods with `owner-required` naming A; the
/// refusals write no row and open no store write. The methods refused.
async fn refusals_open_no_write(
    s: &mut Scenario,
    b: &Orch,
    on_b: &mut Client,
) -> Vec<&'static str> {
    let ws = s.ws().clone();
    let before_totals = b.totals_after_now().await;
    let before = row_fingerprints(&s.pool, &ws).await;
    let mut refused = Vec::new();
    for (method, params) in [
        (
            "settings.update",
            json!({ "changes": { "git.autoCommit": false } }),
        ),
        (
            "agent.sendMessage",
            json!({ "workspaceId": ws, "agentId": s.seeded.agent, "message": "hi" }),
        ),
        ("workspace.archive", json!({ "workspaceId": ws })),
        ("workspace.get", json!({ "workspaceId": ws })),
        (
            "file.read",
            json!({ "workspaceId": ws, "path": "README.md" }),
        ),
        ("host.exec", json!({ "command": "true", "args": [] })),
        ("browser.listTabs", json!({ "workspaceId": ws })),
        ("app.storage.set", json!({ "key": "k", "value": 1 })),
    ] {
        let reply = on_b.call(method, params).await;
        assert_owner_required(&reply, method, Some("orch-a"));
        refused.push(method);
    }
    let after_totals = b.totals_after_now().await;
    assert_eq!(
        row_fingerprints(&s.pool, &ws).await,
        before,
        "the refusals wrote nothing"
    );
    assert_eq!(
        after_totals.writes_opened, before_totals.writes_opened,
        "a refused call opens no store write"
    );
    assert_eq!(
        after_totals.dispatches, before_totals.dispatches,
        "a refused call is not dispatched"
    );
    s.report.step(
        "refusals on B",
        json!({
            "refused": refused, "leaseHolder": "orch-a",
            "before": before_totals.json(), "after": after_totals.json(),
        }),
    );
    refused
}

/// Step 5: B holds no lease row and logged no owner work; a burst of calls on
/// it reaches no owner-only store work or process-local gate, and its live
/// tasks settle back to where they were.
async fn the_replica_runs_no_owner_work(s: &mut Scenario, b: &Orch, on_b: &mut Client, note: &str) {
    assert_eq!(leases_held_by(&s.pool, "orch-b").await, 0);
    let text = b.text();
    assert!(
        owner_lines(&text).is_empty(),
        "owner work on B: {:?}",
        owner_lines(&text)
    );
    let baseline = b.totals_after_now().await;
    for i in 0..10 {
        on_b.ok(
            "note.update",
            json!({
                "workspaceId": s.ws(), "noteId": note,
                "content": format!("burst {i}\nanchor text"),
            }),
        )
        .await;
    }
    // From the first line computed after the burst (the line being written
    // now may predate its last call), until the live tasks are back.
    let mut seen = b.totals().len() + 1;
    let mut last = None;
    let settled = tokio::time::timeout(wait(), async {
        loop {
            let now = b.next_totals(seen).await;
            seen += 1;
            if now.alive_tasks <= baseline.alive_tasks {
                return now;
            }
            last = Some(now);
        }
    })
    .await
    .unwrap_or_else(|_| panic!("B's live tasks never settled back to {baseline:?}; last {last:?}"));
    assert!(
        settled.writes_opened > baseline.writes_opened,
        "the burst ran on B: {settled:?}"
    );
    for totals in [baseline, settled] {
        assert_eq!(totals.refused_starts, 0, "{totals:?}");
        assert_eq!(totals.owner_writes, 0, "{totals:?}");
        assert_eq!(totals.owner_local, 0, "{totals:?}");
    }
    let leases = lease_rows(&s.pool).await;
    s.report.step(
        "no lease or owner work on B",
        json!({
            "leasesHeldByB": 0, "leases": leases,
            "baseline": baseline.json(), "afterBurst": settled.json(),
        }),
    );
}

/// Step 6: A crashes (SIGKILL; its lease lapsed by hand in place of the TTL): B
/// claims the tenant and serves it as its owner on the same socket; a third
/// replica C names B, and C's write is visible from B. C, started.
async fn the_replica_takes_over_a_crashed_owner(
    s: &mut Scenario,
    a: &mut Orch,
    b: &Orch,
    note: &str,
) -> Orch {
    const CLAIMED: &str = "the replica claimed the tenant: serving it as its owner";
    let ws = s.ws().clone();
    a.signal("-KILL");
    a.exit_code().await;
    // Stands in for the lease's TTL (30 s): the crash released nothing.
    let lapsed = sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = '' AND holder = 'orch-a'",
    )
    .bind(DEFAULT_TENANT)
    .execute(&s.pool)
    .await
    .expect("lapse A's lease")
    .rows_affected();
    assert_eq!(lapsed, 1);
    let lapsed_at = Instant::now();
    b.logged(CLAIMED).await;
    let claim_ms = lapsed_at.elapsed().as_millis();
    assert_eq!(tenant_holder(&s.pool).await.as_deref(), Some("orch-b"));
    // The claim comes before the handover: B then stops the replica's
    // listeners, closing their connections, and binds the owner's on the
    // same socket. A client that connects between the two is closed (CI run
    // 47944310095 reset one), so wait for the owner's listeners.
    let text = b
        .logged_after(CLAIMED, "serving the default tenant's clients")
        .await;
    assert!(!text.contains(" ERROR "), "{text}");
    // B's clients reconnect; B serves the tenant as its owner now (an
    // owner-only method runs).
    let mut on_b = Client::connect("client-b-owner", &b.socket).await;
    on_b.ok(
        "note.add",
        json!({ "workspaceId": ws, "noteId": note, "content": "after the takeover" }),
    )
    .await;
    on_b.ok("workspace.get", json!({ "workspaceId": ws })).await;

    let c = s.start("orch-c", &[(REPLICA_ENV, "1"), (CLAIM_WAIT_ENV, "0")]);
    let text = c.logged("serving the tenant as a replica").await;
    assert!(text.contains("orch-b"), "C names B: {text}");
    let mut on_c = Client::connect("client-c", &c.socket).await;
    let reply = on_c.call("settings.update", json!({ "changes": {} })).await;
    assert_owner_required(&reply, "settings.update", Some("orch-b"));
    let from_c = on_c
        .ok(
            "note.create",
            json!({ "workspaceId": ws, "title": "From C", "content": "c" }),
        )
        .await["note"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let read = on_b
        .ok("note.get", json!({ "workspaceId": ws, "noteId": from_c }))
        .await;
    assert_eq!(read.get("note").unwrap_or(&read)["title"], "From C");
    assert_eq!(leases_held_by(&s.pool, "orch-c").await, 0);
    let leases = lease_rows(&s.pool).await;
    s.report.step(
        "A crashes: B claims, C names B",
        json!({ "claimMsAfterLapse": claim_ms, "leases": leases }),
    );
    s.report.b_log_excerpt = Some(
        b.text()
            .lines()
            .filter(|l| l.contains("replica") && !l.contains("replica totals"))
            .take(20)
            .map(str::to_owned)
            .collect(),
    );
    c
}

/// Step 7: With the switch off, a process that finds the lease held waits for it
/// and, with no claim wait, exits 1: it never serves as a replica.
async fn the_switch_off_does_not_replicate(s: &mut Scenario) {
    let mut d = s.start("orch-d", &[(CLAIM_WAIT_ENV, "0")]);
    let _log = LogOnPanic(vec![d.log.clone()]);
    assert_eq!(d.exit_code().await, Some(1));
    let text = d.text();
    assert!(text.contains("waiting for the tenant lease"), "{text}");
    assert!(!text.contains("as a replica"), "{text}");
    assert_eq!(leases_held_by(&s.pool, "orch-d").await, 0);
    s.report.step("switch off", json!({ "exit": 1 }));
}

/// Step 8: A clean stop of the owner (B) closes the tenant and releases the
/// lease; replica C stops serving and exits 1, never claiming the closed
/// tenant.
async fn a_clean_owner_stop_stops_the_replicas(s: &mut Scenario, mut b: Orch, c: &mut Orch) {
    b.signal("-TERM");
    assert_eq!(b.exit_code().await, Some(0));
    assert_eq!(c.exit_code().await, Some(1));
    let text = c.text();
    assert!(
        text.contains("stopped serving the tenant as a replica"),
        "{text}"
    );
    assert!(
        !text.contains("claiming it"),
        "C never claims a closed tenant: {text}"
    );
    assert_eq!(
        tenant_holder(&s.pool).await.as_deref(),
        Some(""),
        "B released the lease"
    );
    let state: String = sqlx::query_scalar("SELECT state FROM tenant_writer WHERE tenant_id = $1")
        .bind(DEFAULT_TENANT)
        .fetch_one(&s.pool)
        .await
        .expect("read the tenant state");
    assert_eq!(state, "closed", "B closed the tenant");
    let leases = lease_rows(&s.pool).await;
    s.report.step(
        "clean owner stop",
        json!({ "ownerExit": 0, "replicaExit": 1, "tenantState": state, "leases": leases }),
    );
}

/// Prints the orchestrators' logs when the test fails.
struct LogOnPanic(Vec<PathBuf>);

impl Drop for LogOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            for path in &self.0 {
                let log = std::fs::read_to_string(path).unwrap_or_default();
                eprintln!("--- {} ---\n{log}", path.display());
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Jobs across the two daemons: the owner runs them, the replica runs none,
// and after a handoff the successor runs every pending one, each once.

/// Counter hooks seeded for the job proof.
const HOOKS: usize = 3;

/// Their cadence: short, so each daemon runs several of each.
const HOOK_DELAY_MS: i64 = 1_500;

/// A hook that counts its own runs in its carried state: `state.n` equals
/// the hook's `run_count` exactly when no run was lost or applied twice.
const COUNTER_HOOK: &str =
    "return { dispatch: false, state: { n: ((hookState && hookState.n) || 0) + 1 } };";

/// One `job run started` / `job run ended` line
/// (`intent_services::jobs::RUN_LOG_TARGET`).
#[derive(Debug, Clone, PartialEq, Eq)]
struct RunLine {
    started: bool,
    kind: String,
    key: String,
    token: u64,
    outcome: Option<String>,
}

impl RunLine {
    fn parse(line: &str) -> Option<Self> {
        if !line.contains(intent_services::jobs::RUN_LOG_TARGET) {
            return None;
        }
        let started = line.contains("job run started");
        if !started && !line.contains("job run ended") {
            return None;
        }
        let field = |name: &str| -> Option<String> {
            let key = format!(" {name}=");
            let at = line.find(&key)? + key.len();
            let rest = &line[at..];
            let value = match rest.strip_prefix('"') {
                Some(quoted) => &quoted[..quoted.find('"')?],
                None => rest.split_whitespace().next()?,
            };
            Some(value.to_owned())
        };
        Some(Self {
            started,
            kind: field("kind")?,
            key: field("key").unwrap_or_default(),
            token: field("token")?.parse().ok()?,
            outcome: field("outcome"),
        })
    }
}

/// Every run line `orch` logged so far.
fn run_lines(orch: &Orch) -> Vec<RunLine> {
    orch.text().lines().filter_map(RunLine::parse).collect()
}

/// The started runs of `kind`/`key` in `lines`.
fn started_of<'a>(lines: &'a [RunLine], kind: &str, key: &str) -> Vec<&'a RunLine> {
    lines
        .iter()
        .filter(|l| l.started && l.kind == kind && l.key == key)
        .collect()
}

/// The scheduled job rows that are due (by `slack` or more) and have not
/// started since they fell due.
async fn overdue_jobs(pool: &PgPool, slack_ms: i64) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT kind, job_key FROM job WHERE tenant_id = $1 AND state = 'scheduled' \
         AND due_at < clock_timestamp() - make_interval(secs => $2::double precision / 1000) \
         AND (last_started_at IS NULL OR last_started_at < due_at) ORDER BY kind, job_key",
    )
    .bind(DEFAULT_TENANT)
    .bind(slack_ms)
    .fetch_all(pool)
    .await
    .expect("read the overdue jobs")
}

async fn seed_counter_hooks(store: &Store, seeded: &Seeded) -> Vec<intent_core::HookId> {
    let mut hooks = Vec::new();
    for i in 0..HOOKS {
        let hook = intent_core::Hook {
            hook_id: intent_core::HookId(format!("hook-{}", uuid::Uuid::new_v4().simple())),
            workspace_id: seeded.ws.clone(),
            agent_id: seeded.agent.clone(),
            name: format!("counter {i}"),
            code: COUNTER_HOOK.to_owned(),
            delay_ms: HOOK_DELAY_MS,
            cron: None,
            run_at: None,
            state: intent_core::HookState::Scheduled,
            created_at: intent_core::now_iso(),
            last_run_at: None,
            next_run_at: None,
            run_count: 0,
            last_error: None,
            last_logs: None,
            last_state: None,
            expires_at: Some("2999-01-01T00:00:00.000Z".into()),
            perpetual: false,
            dispatch_count: 0,
        };
        store.insert_hook(&hook).await.expect("seed the hook");
        hooks.push(hook.hook_id);
    }
    hooks
}

/// Wait until `done` holds for the run lines of `orch`.
async fn runs_until(orch: &Orch, what: &str, done: impl Fn(&[RunLine]) -> bool) -> Vec<RunLine> {
    tokio::time::timeout(wait(), async {
        loop {
            let lines = run_lines(orch);
            if done(&lines) {
                return lines;
            }
            // timing-guard: poll interval while waiting for job runs in the log
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} never {what}:\n{}", orch.instance, orch.text()))
}

/// The two-daemon job proof, on real orchestrator binaries and the real job
/// kinds (with [`HOOKS`] counter hooks for keyed runs that repeat):
///
/// 1. A owns the tenant and runs every job that falls due; B, a replica,
///    runs none (no run line, no job runner, no lease) while it serves a
///    write that A reads back.
/// 2. A stops with a handoff and leaves no live job lease (a run it cut
///    short released its lease, so no job waits out a TTL); every job row,
///    and every job A held a lease on, is made due at once (the rows move
///    with the clock, not the test's sleep), and B, which claims the
///    tenant, starts every one of them after it fell due (a lease token
///    above the row's last one at that moment) and runs each counter hook
///    to completion again.
/// 3. No run happens twice: each run's job lease token is unique across
///    both logs, and each job's tokens are all A's, then all B's.
/// 4. Each counter hook's carried state equals its run count, so no hook
///    run was lost or applied twice across the handoff. B keeps running
///    while the checks read: a run records its count and state in one
///    write. B then stops cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[expect(clippy::too_many_lines, reason = "one scenario, four checked steps")]
async fn the_owner_runs_the_jobs_and_its_successor_runs_every_pending_one() {
    let Some(base) = url() else { return };
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let (database, url) = fresh_database(&base, &run).await;
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    let store = Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(DEFAULT_TENANT).unwrap(),
        PostgresOptions::default(),
        "seed",
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant");
    let seeded = seed(&store).await;
    let hooks = seed_counter_hooks(&store, &seeded).await;
    let dir = tempfile::tempdir().unwrap();
    intentd_test_support::record_test_tempdir(dir.path());
    let log_env = format!(
        "info,{REPLICA_TOTALS_TARGET}=trace,{}=debug",
        intent_services::jobs::RUN_LOG_TARGET
    );
    let hook_kind = intent_store::HOOK_JOB_KIND;

    // 1. A runs the jobs; B runs none.
    let mut a = Orch::start(
        &url,
        dir.path(),
        "orch-a",
        &[
            ("RUST_LOG", log_env.as_str()),
            (intentd_server::HANDOFF_ENV, "1"),
        ],
    );
    a.logged("serving the tenant").await;
    let mut b = Orch::start(
        &url,
        dir.path(),
        "orch-b",
        &[
            ("RUST_LOG", log_env.as_str()),
            (REPLICA_ENV, "1"),
            (CLAIM_WAIT_ENV, "0"),
        ],
    );
    b.logged("serving the tenant as a replica").await;
    let _logs = LogOnPanic(vec![a.log.clone(), b.log.clone()]);
    runs_until(&a, "ran every counter hook twice", |lines| {
        hooks.iter().all(|hook| {
            lines
                .iter()
                .filter(|l| {
                    !l.started
                        && l.kind == hook_kind
                        && l.key == hook.0
                        && l.outcome.as_deref() == Some("ok")
                })
                .count()
                >= 2
        })
    })
    .await;
    tokio::time::timeout(wait(), async {
        while !overdue_jobs(&pool, 3_000).await.is_empty() {
            // timing-guard: poll interval while the owner catches up with due jobs
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("A left due jobs unrun:\n{}", a.text());
    });
    let on_b_note = {
        let mut on_b = Client::connect("client-b", &b.socket).await;
        on_b.ok(
            "note.create",
            json!({ "workspaceId": seeded.ws, "title": "Written on B", "content": "b" }),
        )
        .await["note"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    {
        let mut on_a = Client::connect("client-a", &a.socket).await;
        let read = on_a
            .ok(
                "note.get",
                json!({ "workspaceId": seeded.ws, "noteId": on_b_note }),
            )
            .await;
        assert_eq!(read.get("note").unwrap_or(&read)["title"], "Written on B");
    }
    let a_kinds: std::collections::BTreeSet<String> =
        run_lines(&a).into_iter().map(|l| l.kind).collect();
    assert!(
        run_lines(&b).is_empty(),
        "the replica ran jobs: {:?}",
        run_lines(&b)
    );
    assert!(
        !b.text().contains("job runner"),
        "the replica started a job runner:\n{}",
        b.text()
    );
    assert_eq!(leases_held_by(&pool, "orch-b").await, 0);
    assert!(
        !b.text().contains("reached a process-local gate"),
        "the replica reached owner-local state:\n{}",
        b.text()
    );

    // 2. A hands off; every job row falls due; B runs every one.
    a.signal("-TERM");
    assert_eq!(
        a.exit_code().await,
        Some(0),
        "A stops cleanly:\n{}",
        a.text()
    );
    let leased_at_handoff = live_job_leases(&pool, "orch-a").await;
    assert!(
        leased_at_handoff.is_empty(),
        "A stopped cleanly but left live job leases: {leased_at_handoff:?}\n{}",
        a.text()
    );
    b.logged("the replica claimed the tenant: serving it as its owner")
        .await;
    // Every scheduled row falls due now: the rows move, not a sleep. B, a
    // separate process, owns the tenant, so this test's store handle cannot
    // write (`Store::age_all_jobs` is refused with `NotOwner`); the rows move
    // on the database clock, which is the only clock the runner compares.
    // Each row returns the lease token of its last start: a run of the due
    // occurrence the UPDATE made starts after it commits (a start waits on
    // the row lock and then sees the new due time), so its token is above
    // that one, whereas a run B started before the UPDATE is not. Every
    // scheduled row moves, a leased one included (none should be: checked
    // above), so a lease left to lapse would show here as a late run.
    // job-due-at: allow — the tenant is owned by another orchestrator process, so the store helpers refuse this test's handle
    let pending: Vec<(String, String, i64)> = sqlx::query_as(
        "UPDATE job SET due_at = clock_timestamp() WHERE tenant_id = $1 AND state = 'scheduled' \
         RETURNING kind, job_key, COALESCE(last_token, 0)",
    )
    .bind(DEFAULT_TENANT)
    .fetch_all(&pool)
    .await
    .expect("make every job due");
    for hook in &hooks {
        assert!(
            pending
                .iter()
                .any(|(kind, key, _)| kind == hook_kind && *key == hook.0),
            "{} is pending: {pending:?}",
            hook.0
        );
    }
    let ran_since_due = |lines: &[RunLine], kind: &str, key: &str, before: i64| {
        started_of(lines, kind, key)
            .iter()
            .any(|l| i64::try_from(l.token).unwrap_or(i64::MAX) > before)
    };
    runs_until(&b, "ran every pending job and every hook", |lines| {
        pending
            .iter()
            .all(|(kind, key, before)| ran_since_due(lines, kind, key, *before))
            && hooks.iter().all(|hook| {
                let before = pending
                    .iter()
                    .find(|(kind, key, _)| kind == hook_kind && *key == hook.0)
                    .map_or(i64::MAX, |(_, _, before)| *before);
                lines.iter().any(|l| {
                    !l.started
                        && l.kind == hook_kind
                        && l.key == hook.0
                        && l.outcome.as_deref() == Some("ok")
                        && i64::try_from(l.token).unwrap_or(i64::MAX) > before
                })
            })
    })
    .await;
    tokio::time::timeout(wait(), async {
        while !overdue_jobs(&pool, 3_000).await.is_empty() {
            // timing-guard: poll interval while the successor catches up with due jobs
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("B left due jobs unrun:\n{}", b.text()));

    // 3. No run twice: unique tokens, A's runs before B's for every job.
    let a_lines = run_lines(&a);
    let b_lines = run_lines(&b);
    let mut seen = std::collections::BTreeSet::new();
    for line in a_lines.iter().chain(&b_lines).filter(|l| l.started) {
        assert!(
            seen.insert((line.kind.clone(), line.key.clone(), line.token)),
            "a run started twice: {line:?}"
        );
    }
    let jobs: std::collections::BTreeSet<(String, String)> = a_lines
        .iter()
        .chain(&b_lines)
        .map(|l| (l.kind.clone(), l.key.clone()))
        .collect();
    for (kind, key) in &jobs {
        let last_a = started_of(&a_lines, kind, key)
            .iter()
            .map(|l| l.token)
            .max();
        let first_b = started_of(&b_lines, kind, key)
            .iter()
            .map(|l| l.token)
            .min();
        if let (Some(last_a), Some(first_b)) = (last_a, first_b) {
            assert!(
                last_a < first_b,
                "{kind}/{key}: A's run {last_a} after B's run {first_b}"
            );
        }
    }

    // 4. Each counter hook's carried count is its run count.
    let mut hook_runs = Vec::new();
    for hook in &hooks {
        let row = store.get_hook(hook).await.expect("read the hook");
        let state: Value =
            serde_json::from_str(row.last_state.as_deref().expect("a carried state"))
                .expect("the state is JSON");
        assert_eq!(
            state["n"].as_i64(),
            Some(row.run_count),
            "{}: carried count vs run count",
            hook.0
        );
        let ok = |lines: &[RunLine]| {
            lines
                .iter()
                .filter(|l| {
                    !l.started
                        && l.kind == hook_kind
                        && l.key == hook.0
                        && l.outcome.as_deref() == Some("ok")
                })
                .count()
        };
        let (on_a, on_b) = (ok(&a_lines), ok(&b_lines));
        assert!(
            on_a >= 2 && on_b >= 1,
            "{}: runs on A {on_a}, on B {on_b}",
            hook.0
        );
        assert!(
            i64::try_from(on_a + on_b).unwrap() <= row.run_count,
            "{}: {} logged runs, run count {}",
            hook.0,
            on_a + on_b,
            row.run_count
        );
        hook_runs
            .push(json!({ "hook": hook.0, "onA": on_a, "onB": on_b, "runCount": row.run_count }));
    }
    eprintln!(
        "two-daemon jobs: {}",
        json!({
            "kindsRunByA": a_kinds,
            "pendingAtHandoff": pending.len(),
            "runsStartedOnA": a_lines.iter().filter(|l| l.started).count(),
            "runsStartedOnB": b_lines.iter().filter(|l| l.started).count(),
            "hooks": hook_runs,
        })
    );
    assert!(
        !b.text().contains("reached a process-local gate"),
        "the successor reached owner-local state as a replica:\n{}",
        b.text()
    );
    b.signal("-TERM");
    assert_eq!(
        b.exit_code().await,
        Some(0),
        "B stops cleanly:\n{}",
        b.text()
    );
    assert!(
        live_job_leases(&pool, "orch-b").await.is_empty(),
        "B stopped cleanly but left live job leases"
    );

    drop(store);
    pool.close().await;
    let server = postgres::connect(&base, 1)
        .await
        .expect("connect to server");
    drop_database(&server, &database).await;
    server.close().await;
}

// ---------------------------------------------------------------------------
// The caches the replica review fixed, across the two daemons: a write on
// the owner reaches the replica's guest event streams and its legacy token
// check through the store, not process memory.

/// A daemon's TLS listener, as its `system.status` reports it.
async fn wss_endpoint(orch: &Orch) -> (u16, String) {
    let mut uds = Client::connect("status", &orch.socket).await;
    let status = uds.ok("system.status", json!({})).await;
    let port = u16::try_from(status["port"].as_u64().expect("a TCP port")).unwrap();
    let fingerprint = status["fingerprint"]
        .as_str()
        .expect("TLS is on")
        .to_owned();
    (port, fingerprint)
}

/// The `note:created` titles a WSS event stream delivers, until one named
/// `last` arrives.
async fn note_titles_until(conn: &mut common::Wss, last: &str) -> Vec<String> {
    use futures_util::StreamExt as _;
    let mut seen = Vec::new();
    tokio::time::timeout(wait(), async {
        loop {
            match conn.next().await {
                Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text))) => {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    let event = &frame["params"]["event"];
                    if frame["method"] != "events.event" || event["type"] != "note:created" {
                        continue;
                    }
                    let title = event["data"]["note"]["title"]
                        .as_str()
                        .or_else(|| event["data"]["title"].as_str())
                        .unwrap_or_default()
                        .to_owned();
                    let done = title == last;
                    seen.push(title);
                    if done {
                        return;
                    }
                }
                None | Some(Err(_) | Ok(tokio_tungstenite::tungstenite::Message::Close(_))) => {
                    panic!("the stream ended before {last:?}; saw {seen:?}")
                }
                Some(Ok(_)) => {}
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no {last:?} on the stream; saw {seen:?}"));
    seen
}

/// How long the replica may follow a rotated-out legacy token: its 2 s token
/// cache plus its 2 s credential re-check, with room for a slow host.
fn rotation_bound() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(8))
}

/// The replica follows the owner's access changes through the store:
///
/// 1. A guest of two workspaces listens on B (the replica). A (the owner)
///    removes it from one with `workspace.members.remove`; B's next note in
///    that workspace does not reach the guest, while B's next note in the
///    other one does (B re-reads guest visibility per event).
/// 2. A legacy connection listens on B. A rotates the owner token
///    (`server.rotateToken`): B closes the old token's connection and
///    accepts the new token within a few seconds, then refuses the old one
///    (B's token cache lives 2 s).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[expect(clippy::too_many_lines, reason = "one scenario, two checked caches")]
async fn the_replica_follows_the_owners_access_changes() {
    let Some(base) = url() else { return };
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let (database, url) = fresh_database(&base, &run).await;
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    let store = Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(DEFAULT_TENANT).unwrap(),
        PostgresOptions::default(),
        "seed",
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant");
    let removed_from = WorkspaceId::new();
    let kept = WorkspaceId::new();
    for ws in [&removed_from, &kept] {
        store
            .insert_workspace(&fixtures::workspace(ws))
            .await
            .expect("seed the workspace");
    }
    let guest = seed_principal(&store, "guest").await;
    let guest_token = format!("guest-{}", uuid::Uuid::new_v4().simple());
    store
        .insert_principal_credential(&guest, &intent_transport::auth::hash_token(&guest_token))
        .await
        .expect("seed the guest's credential");
    for ws in [&removed_from, &kept] {
        store
            .add_workspace_member(ws, &guest, WorkspaceRole::Collaborator)
            .await
            .expect("seat the guest");
    }
    let dir = tempfile::tempdir().unwrap();
    intentd_test_support::record_test_tempdir(dir.path());
    let mut a = Orch::start(&url, dir.path(), "orch-a", &[]);
    a.logged("serving the tenant").await;
    let mut b = Orch::start(
        &url,
        dir.path(),
        "orch-b",
        &[(REPLICA_ENV, "1"), (CLAIM_WAIT_ENV, "0")],
    );
    b.logged("serving the tenant as a replica").await;
    let _logs = LogOnPanic(vec![a.log.clone(), b.log.clone()]);
    let mut on_a = Client::connect("client-a", &a.socket).await;
    let mut on_b = Client::connect("client-b", &b.socket).await;
    let (b_port, b_fingerprint) = wss_endpoint(&b).await;

    // 1. Guest visibility: removed on A, filtered on B at once.
    let mut guest_conn = common::wss(b_port, &b_fingerprint, Some(&guest_token))
        .await
        .expect("the guest connects to B");
    common::result(
        &common::ws_rpc(
            &mut guest_conn,
            1,
            "events.subscribe",
            json!({ "eventTypes": ["note:*"] }),
        )
        .await,
    );
    let create = |ws: &WorkspaceId, title: &str| json!({ "workspaceId": ws, "title": title, "content": "c" });
    on_b.ok("note.create", create(&removed_from, "before removal"))
        .await;
    assert_eq!(
        note_titles_until(&mut guest_conn, "before removal").await,
        ["before removal"]
    );
    on_a.ok(
        "workspace.members.remove",
        json!({ "workspaceId": removed_from, "principalId": guest }),
    )
    .await;
    on_b.ok("note.create", create(&removed_from, "after removal"))
        .await;
    on_b.ok("note.create", create(&kept, "still shared")).await;
    assert_eq!(
        note_titles_until(&mut guest_conn, "still shared").await,
        ["still shared"],
        "the workspace A removed the guest from must not reach it through B"
    );
    drop(guest_conn);

    // 2. The legacy owner token: rotated on A, followed by B within seconds.
    let old = on_a.ok("server.pairingInfo", json!({})).await["token"]
        .as_str()
        .expect("the owner token")
        .to_owned();
    let mut open = common::wss(b_port, &b_fingerprint, Some(&old))
        .await
        .expect("the owner token connects to B");
    common::result(
        &common::ws_rpc(
            &mut open,
            1,
            "events.subscribe",
            json!({ "eventTypes": ["note:*"], "workspaceId": kept }),
        )
        .await,
    );
    let new = on_a.ok("server.rotateToken", json!({})).await["token"]
        .as_str()
        .expect("the rotated token")
        .to_owned();
    assert_ne!(new, old);
    let rotated_at = Instant::now();
    tokio::time::timeout(rotation_bound(), common::ws_ends(&mut open))
        .await
        .expect("B closes the old token's connection within the bound");
    let closed_after = rotated_at.elapsed();
    let accepted_after = tokio::time::timeout(rotation_bound(), async {
        loop {
            if common::wss(b_port, &b_fingerprint, Some(&new))
                .await
                .is_ok()
            {
                return rotated_at.elapsed();
            }
            // timing-guard: poll interval while B's token cache expires
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("B accepts the new token within the bound");
    let refused = common::wss(b_port, &b_fingerprint, Some(&old))
        .await
        .expect_err("B refuses the old token after the rotation");
    assert_eq!(common::refused_status(&refused), Some(401), "{refused:?}");
    eprintln!(
        "replica access changes: old-token connection closed after {closed_after:?}, new token accepted after {accepted_after:?}"
    );

    assert!(
        !b.text().contains("reached a process-local gate"),
        "the replica reached owner-local state:\n{}",
        b.text()
    );

    drop(on_a);
    drop(on_b);
    b.signal("-TERM");
    a.signal("-TERM");
    assert_eq!(a.exit_code().await, Some(0));
    let _ = b.exit_code().await;
    drop(store);
    pool.close().await;
    let server = postgres::connect(&base, 1)
        .await
        .expect("connect to server");
    drop_database(&server, &database).await;
    server.close().await;
}
