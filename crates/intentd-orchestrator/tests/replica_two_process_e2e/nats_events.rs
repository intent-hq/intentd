//! The NATS event fabric between the owner and a replica, end to end: both
//! orchestrator binaries join one `nats-server` (through a [`FaultProxy`])
//! with `INTENTD_NATS_URL`, so a client of either process sees every event
//! of the tenant.
//!
//! 1. A client of the replica sees the owner's durable events and its
//!    transient ones (discussion messages: the two-binary harness runs no
//!    agent, so they stand in for agent stream deltas).
//! 2. A client of the owner sees the events of the replica's requests.
//! 3. Under concurrent writes on both processes, every client sees the
//!    durable events once each, in the log's `row_seq` order.
//! 4. NATS cut and refused mid-stream: durable events keep arriving (the
//!    log poll), a client that opted into loss recovery gets
//!    `events.lost`, and afterwards every client has every durable event
//!    once, in log order.
//! 5. A settings change on the owner reaches the replica at once: the
//!    owner's `settings:changed` wakes the replica's settings follower,
//!    well before its poll; with NATS cut, within one poll interval.
//! 6. Neither log has a process-local gate line for `event_fanout`, nor the
//!    WARN of a replica without NATS (every test checks it last).
//!
//! One test per case (1 to 5). Without `INTENTD_NATS_URL` (each process's
//! in-process fabric), a client sees only its own process's events, and
//! every one of them fails.
//!
//! Needs `nats-server` too: skipped without one unless
//! `INTENTD_REQUIRE_NATS=1` (CI's store-postgres job sets it).

use std::collections::HashSet;

use intentd_orchestrator::NATS_URL_ENV;
use intentd_test_support::nats::{FaultProxy, NatsServer};

use super::*;

/// Durable writes per process in the concurrent steps.
const BURST: usize = 15;

/// The fabric's log lines when NATS goes away and comes back.
const DISCONNECTED: &str = "NATS disconnected";
const CONNECTED: &str = "NATS connected";

/// The event types the watchers subscribe to.
const WATCHED: &[&str] = &["note:*", "discussion:*"];

/// A tenant served by an owner (`orch-a`) and a replica (`orch-b`), both on
/// one NATS server behind `proxy`.
struct Pair {
    base: String,
    database: String,
    pool: PgPool,
    ws: WorkspaceId,
    a: Orch,
    b: Orch,
    proxy: FaultProxy,
    _nats: NatsServer,
    _dir: tempfile::TempDir,
}

impl Pair {
    /// `None` when Postgres or `nats-server` is missing (and not required).
    async fn start() -> Option<Self> {
        let base = url()?;
        let nats = NatsServer::start().await?;
        let proxy = FaultProxy::start(nats.addr()).await;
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
        let ws = WorkspaceId::new();
        store
            .insert_workspace(&fixtures::workspace(&ws))
            .await
            .expect("seed the workspace");
        drop(store);
        let dir = tempfile::tempdir().unwrap();
        intentd_test_support::record_test_tempdir(dir.path());
        let nats_url = proxy.url();
        let fabric = [(NATS_URL_ENV, nats_url.as_str())];
        let a = Orch::start(&url, dir.path(), "orch-a", &fabric);
        a.logged("serving the tenant").await;
        // Serving starts degraded when NATS takes over 2 s: wait for it, or
        // a transient event sent before the link is up never arrives.
        a.logged(CONNECTED).await;
        let b = Orch::start(
            &url,
            dir.path(),
            "orch-b",
            &[
                (REPLICA_ENV, "1"),
                (CLAIM_WAIT_ENV, "0"),
                (NATS_URL_ENV, nats_url.as_str()),
            ],
        );
        b.logged("serving the tenant as a replica").await;
        b.logged(CONNECTED).await;
        Some(Self {
            base,
            database,
            pool,
            ws,
            a,
            b,
            proxy,
            _nats: nats,
            _dir: dir,
        })
    }

    fn logs(&self) -> LogOnPanic {
        LogOnPanic(vec![self.a.log.clone(), self.b.log.clone()])
    }

    /// The ids of the workspace's `note:*` events in the log, in `row_seq`
    /// order.
    async fn log_order(&self) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT id FROM event WHERE tenant_id = $1 AND workspace_id = $2 \
             AND event_type LIKE 'note:%' ORDER BY row_seq",
        )
        .bind(DEFAULT_TENANT)
        .bind(self.ws.as_str())
        .fetch_all(&self.pool)
        .await
        .expect("read the log")
    }

    /// The log once a sentinel note, created through `client` after every
    /// other write, is in it. A client that has the sentinel has read past
    /// any late repeat of an earlier event, so [`Watcher::has_exactly`]
    /// sees the repeat.
    async fn settled_log(&self, client: &mut Client) -> Vec<String> {
        create_note(client, &self.ws, "sentinel").await;
        self.log_order().await
    }

    /// Case 6: the fabric is on in both processes, and no fan-out went
    /// through a process-local gate.
    #[track_caller]
    fn assert_fabric_logs(&self) {
        for orch in [&self.a, &self.b] {
            let text = orch.text();
            assert!(
                text.contains("tenant events go through NATS"),
                "{} joined NATS:\n{text}",
                orch.instance
            );
            let gate_lines: Vec<&str> = text
                .lines()
                .filter(|line| line.contains("process-local gate") && line.contains("event_fanout"))
                .collect();
            assert!(
                gate_lines.is_empty(),
                "{}: event fan-out reached a process-local gate: {gate_lines:?}",
                orch.instance
            );
            assert!(
                !text.contains("NATS is not reachable yet"),
                "{} started without NATS:\n{text}",
                orch.instance
            );
            assert!(
                !text.contains("see only this process's events"),
                "{} runs without the fabric:\n{text}",
                orch.instance
            );
        }
    }

    async fn stop(self) {
        let Self {
            base,
            database,
            pool,
            a,
            b,
            ..
        } = self;
        drop(b);
        drop(a);
        pool.close().await;
        let server = postgres::connect(&base, 1)
            .await
            .expect("connect to server");
        drop_database(&server, &database).await;
        server.close().await;
    }
}

/// A client that only subscribes and reads: its events, and the
/// `events.lost` notifications it got.
struct Watcher {
    client: Client,
    lost: Vec<Value>,
}

impl Watcher {
    async fn subscribe(name: &str, orch: &Orch, ws: &WorkspaceId, loss_recovery: bool) -> Self {
        let mut client = Client::connect(name, &orch.socket).await;
        let mut params = json!({ "workspaceId": ws, "eventTypes": WATCHED });
        if loss_recovery {
            params["lossRecovery"] = json!(1);
        }
        let ack = client.ok("events.subscribe", params).await;
        if loss_recovery {
            assert_eq!(ack["lossRecovery"], 1, "{name}: {ack}");
        }
        Self {
            client,
            lost: Vec::new(),
        }
    }

    fn name(&self) -> &str {
        &self.client.name
    }

    /// Read until `done` holds for every event read so far.
    async fn until(&mut self, what: &str, done: impl Fn(&[Value], &[Value]) -> bool) {
        let deadline = tokio::time::Instant::now() + wait();
        while !done(&self.client.all, &self.lost) {
            let mut line = String::new();
            let read = tokio::time::timeout_at(deadline, self.client.stream.read_line(&mut line))
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "{}: {what} never came; read {:?}, lost {:?}",
                        self.client.name,
                        self.client
                            .all
                            .iter()
                            .map(|e| (e["type"].clone(), e["id"].clone()))
                            .collect::<Vec<_>>(),
                        self.lost
                    )
                })
                .unwrap();
            assert_ne!(read, 0, "{}: the connection ended", self.client.name);
            let frame: Value = serde_json::from_str(&line).unwrap();
            match frame["method"].as_str() {
                Some("events.event") => self.client.keep(&frame),
                Some("events.lost") => self.lost.push(frame["params"].clone()),
                _ => {}
            }
        }
    }

    /// Read until an event with `id` arrived.
    async fn saw_id(&mut self, id: &str) -> Value {
        self.until(id, |all, _| all.iter().any(|e| e["id"] == id))
            .await;
        self.client
            .all
            .iter()
            .find(|e| e["id"] == id)
            .cloned()
            .unwrap()
    }

    /// Read until an event of `kind` matching `pick` arrived.
    async fn saw(&mut self, kind: &str, pick: impl Fn(&Value) -> bool) -> Value {
        let matches = |e: &Value| e["type"] == kind && pick(e);
        self.until(kind, |all, _| all.iter().any(matches)).await;
        self.client
            .all
            .iter()
            .find(|e| matches(e))
            .cloned()
            .unwrap()
    }

    /// Read until every id of `log` arrived; then this client's `note:*`
    /// events are exactly `log`: none missing, none repeated, in order.
    async fn has_exactly(&mut self, log: &[String]) {
        let want: HashSet<&str> = log.iter().map(String::as_str).collect();
        self.until("every logged event", |all, _| {
            let seen: HashSet<&str> = all.iter().filter_map(|e| e["id"].as_str()).collect();
            want.is_subset(&seen)
        })
        .await;
        let notes: Vec<String> = self
            .client
            .all
            .iter()
            .filter(|e| e["type"].as_str().is_some_and(|t| t.starts_with("note:")))
            .map(event_id)
            .collect();
        assert_eq!(
            notes,
            log,
            "{}: its note events are the log's, once each, in row_seq order",
            self.name()
        );
    }
}

/// The id of the next `kind` event about `note` that `watcher` reads (its
/// earlier events do not count).
async fn note_event(watcher: &mut Watcher, kind: &str, note: &str) -> String {
    let earlier: HashSet<String> = watcher.client.all.iter().map(event_id).collect();
    let event = watcher
        .saw(kind, |e| {
            e["data"]["noteId"] == note && e["id"].as_str().is_some_and(|id| !earlier.contains(id))
        })
        .await;
    event_id(&event)
}

/// Create a note through `client`; its id.
async fn create_note(client: &mut Client, ws: &WorkspaceId, title: &str) -> String {
    let created = client
        .ok(
            "note.create",
            json!({ "workspaceId": ws, "title": title, "content": "c" }),
        )
        .await;
    created["note"]["id"].as_str().unwrap().to_owned()
}

/// `n` lines added to `note` through `client`, one call each, labelled
/// `who`.
async fn add_lines(
    mut client: Client,
    ws: WorkspaceId,
    note: String,
    who: String,
    n: usize,
) -> Client {
    for i in 0..n {
        client
            .ok(
                "note.add",
                json!({ "workspaceId": ws, "noteId": note, "content": format!("{who} {i}") }),
            )
            .await;
    }
    client
}

/// Both processes write `BURST` lines at once, each to its own note.
async fn concurrent_burst(
    ws: &WorkspaceId,
    on_a: Client,
    on_b: Client,
    notes: (&str, &str),
    label: &str,
) -> (Client, Client) {
    let a = tokio::spawn(add_lines(
        on_a,
        ws.clone(),
        notes.0.to_owned(),
        format!("{label}-a"),
        BURST,
    ));
    let b = tokio::spawn(add_lines(
        on_b,
        ws.clone(),
        notes.1.to_owned(),
        format!("{label}-b"),
        BURST,
    ));
    (a.await.unwrap(), b.await.unwrap())
}

/// A pair, a watcher on each process, and a writing client on each.
async fn watched_pair() -> Option<(Pair, Watcher, Watcher, Client, Client)> {
    let pair = Pair::start().await?;
    let watch_a = Watcher::subscribe("watch-a", &pair.a, &pair.ws, false).await;
    let watch_b = Watcher::subscribe("watch-b", &pair.b, &pair.ws, false).await;
    let on_a = Client::connect("client-a", &pair.a.socket).await;
    let on_b = Client::connect("client-b", &pair.b.socket).await;
    Some((pair, watch_a, watch_b, on_a, on_b))
}

/// Send a discussion message through `client` (the owner's: `discussion.send`
/// is owner-only), in a new conversation; the conversation and message ids.
async fn send_message(client: &mut Client, ws: &WorkspaceId, body: &str) -> (String, String) {
    let sent = client
        .ok(
            "discussion.send",
            json!({
                "workspaceId": ws,
                "messageId": format!("msg-{}", uuid::Uuid::new_v4().simple()),
                "body": body,
                "createConversation": true,
            }),
        )
        .await;
    (
        sent["conversation"]["id"].as_str().unwrap().to_owned(),
        sent["message"]["id"].as_str().unwrap().to_owned(),
    )
}

/// Case 1: the owner's events reach the replica's client: a durable note
/// event and a transient discussion message, each the same event the
/// owner's client got.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_client_sees_the_owners_events() {
    let Some((pair, mut watch_a, mut watch_b, mut on_a, on_b)) = watched_pair().await else {
        return;
    };
    let _logs = pair.logs();
    let ws = pair.ws.clone();
    let note = create_note(&mut on_a, &ws, "From A").await;
    let created = note_event(&mut watch_a, "note:created", &note).await;
    let on_replica = watch_b.saw_id(&created).await;
    assert_eq!(on_replica["type"], "note:created", "{on_replica}");
    assert_eq!(on_replica["data"]["noteId"], note.as_str(), "{on_replica}");

    let (_, message) = send_message(&mut on_a, &ws, "hello from A").await;
    let is_message = |e: &Value| e["data"]["message"]["id"] == message;
    let on_owner = watch_a.saw("discussion:message", is_message).await;
    let on_replica = watch_b.saw("discussion:message", is_message).await;
    assert_eq!(on_owner["id"], on_replica["id"], "one event, seen on both");
    assert_eq!(
        on_replica["data"]["message"]["body"], "hello from A",
        "{on_replica}"
    );

    pair.assert_fabric_logs();
    drop((watch_a, watch_b, on_a, on_b));
    pair.stop().await;
}

/// Case 2: the events of the replica's requests reach the owner's client:
/// durable note events and a transient reaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_client_sees_the_replicas_events() {
    let Some((pair, mut watch_a, mut watch_b, mut on_a, mut on_b)) = watched_pair().await else {
        return;
    };
    let _logs = pair.logs();
    let ws = pair.ws.clone();
    let note = create_note(&mut on_b, &ws, "From B").await;
    let created = note_event(&mut watch_b, "note:created", &note).await;
    watch_a.saw_id(&created).await;
    on_b.ok(
        "note.add",
        json!({ "workspaceId": ws, "noteId": note, "content": "added on B" }),
    )
    .await;
    let updated = note_event(&mut watch_b, "note:updated", &note).await;
    let on_owner = watch_a.saw_id(&updated).await;
    assert_eq!(on_owner["type"], "note:updated", "{on_owner}");

    // The message is the owner's; the reaction, the replica's.
    let (conversation, message) = send_message(&mut on_a, &ws, "react to me").await;
    on_b.ok(
        "discussion.react",
        json!({
            "workspaceId": ws, "conversationId": conversation, "messageId": message,
            "reaction": "👍", "active": true,
        }),
    )
    .await;
    let is_reaction = |e: &Value| e["data"]["messageId"] == message;
    let on_replica = watch_b.saw("discussion:reaction", is_reaction).await;
    let on_owner = watch_a.saw("discussion:reaction", is_reaction).await;
    assert_eq!(on_owner["id"], on_replica["id"], "one event, seen on both");

    pair.assert_fabric_logs();
    drop((watch_a, watch_b, on_a, on_b));
    pair.stop().await;
}

/// Case 3: both processes write at once; each client sees every durable
/// event once, in the log's `row_seq` order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_clients_see_the_durable_events_in_log_order() {
    let Some((pair, mut watch_a, mut watch_b, mut on_a, mut on_b)) = watched_pair().await else {
        return;
    };
    let _logs = pair.logs();
    let ws = pair.ws.clone();
    let note_a = create_note(&mut on_a, &ws, "From A").await;
    let note_b = create_note(&mut on_b, &ws, "From B").await;
    let (mut on_a, on_b) = concurrent_burst(&ws, on_a, on_b, (&note_a, &note_b), "burst").await;
    let log = pair.settled_log(&mut on_a).await;
    assert_eq!(log.len(), 2 + 2 * BURST + 1, "{log:?}");
    watch_a.has_exactly(&log).await;
    watch_b.has_exactly(&log).await;

    pair.assert_fabric_logs();
    drop((watch_a, watch_b, on_a, on_b));
    pair.stop().await;
}

/// Case 4: NATS cut mid-stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[expect(
    clippy::too_many_lines,
    reason = "one outage, before, during and after"
)]
async fn a_nats_outage_loses_and_repeats_no_durable_event() {
    let Some(pair) = Pair::start().await else {
        return;
    };
    let _logs = pair.logs();
    let ws = pair.ws.clone();
    let mut watchers = vec![
        Watcher::subscribe("watch-a", &pair.a, &ws, false).await,
        Watcher::subscribe("watch-b", &pair.b, &ws, false).await,
        Watcher::subscribe("recovering-a", &pair.a, &ws, true).await,
        Watcher::subscribe("recovering-b", &pair.b, &ws, true).await,
    ];
    let mut on_a = Client::connect("client-a", &pair.a.socket).await;
    let mut on_b = Client::connect("client-b", &pair.b.socket).await;
    let note_a = create_note(&mut on_a, &ws, "From A").await;
    let note_b = create_note(&mut on_b, &ws, "From B").await;
    let log = pair.log_order().await;
    for watcher in &mut watchers {
        watcher.has_exactly(&log).await;
    }

    // Mid-stream: both processes write while NATS goes away.
    let a_writes = tokio::spawn(add_lines(
        on_a,
        ws.clone(),
        note_a.clone(),
        "cut-a".into(),
        BURST,
    ));
    let b_writes = tokio::spawn(add_lines(
        on_b,
        ws.clone(),
        note_b.clone(),
        "cut-b".into(),
        BURST,
    ));
    pair.proxy.set_down(true);
    pair.proxy.cut();
    let (mut on_a, mut on_b) = (a_writes.await.unwrap(), b_writes.await.unwrap());

    // While NATS is down (both processes saw it go), each process's events
    // still reach the other's clients: read from the log.
    for orch in [&pair.a, &pair.b] {
        orch.logged(DISCONNECTED).await;
    }
    on_a.ok(
        "note.add",
        json!({ "workspaceId": ws, "noteId": note_a, "content": "while down on A" }),
    )
    .await;
    on_b.ok(
        "note.add",
        json!({ "workspaceId": ws, "noteId": note_b, "content": "while down on B" }),
    )
    .await;
    let log = pair.log_order().await;
    for watcher in &mut watchers {
        watcher.has_exactly(&log).await;
    }

    // NATS back: the opted-in clients learn that transient events may be
    // gone, and the fabric carries transient events again.
    for orch in [&pair.a, &pair.b] {
        assert!(
            !orch
                .text()
                .split_once(DISCONNECTED)
                .unwrap()
                .1
                .contains(CONNECTED),
            "{}: the events above came while NATS was down",
            orch.instance
        );
    }
    pair.proxy.set_down(false);
    for orch in [&pair.a, &pair.b] {
        orch.logged_after(DISCONNECTED, CONNECTED).await;
    }
    for watcher in watchers
        .iter_mut()
        .filter(|w| w.name().starts_with("recovering"))
    {
        watcher
            .until("events.lost", |_, lost| !lost.is_empty())
            .await;
        for lost in &watcher.lost {
            assert_eq!(lost["scope"]["workspaceId"], ws.as_str(), "{lost}");
        }
    }
    let sent = on_a
        .ok(
            "discussion.send",
            json!({
                "workspaceId": ws,
                "messageId": format!("msg-{}", uuid::Uuid::new_v4().simple()),
                "body": "after the outage",
                "createConversation": true,
            }),
        )
        .await;
    let message = sent["message"]["id"].as_str().unwrap().to_owned();
    for watcher in &mut watchers {
        watcher
            .saw("discussion:message", |e| {
                e["data"]["message"]["id"] == message
            })
            .await;
    }
    let (on_a, mut on_b) = concurrent_burst(&ws, on_a, on_b, (&note_a, &note_b), "after").await;

    // Every client has every durable event once, in log order (the
    // sentinel, from the replica this time, closes the stream).
    let log = pair.settled_log(&mut on_b).await;
    assert_eq!(log.len(), 2 + 2 * (2 * BURST + 1) + 1, "{log:?}");
    for watcher in &mut watchers {
        watcher.has_exactly(&log).await;
    }
    for watcher in watchers.iter().filter(|w| w.name().starts_with("watch")) {
        assert!(watcher.lost.is_empty(), "{}: not opted in", watcher.name());
    }
    pair.assert_fabric_logs();
    drop((on_a, on_b, watchers));
    pair.stop().await;
}

/// The replica's log line for each settings revision it adopts.
const ADOPTED: &str = "adopting settings another process wrote";

/// The replica's settings follower polls this often
/// (`settings_store_follower::DEFAULT_POLL_INTERVAL`).
const SETTINGS_POLL: Duration = Duration::from_secs(2);

/// How soon a settings change must reach the replica while NATS is up:
/// well under one poll, so only the owner's `settings:changed` gets it
/// there.
const SETTINGS_WAKE_BOUND: Duration = Duration::from_millis(700);

/// Settings changes per phase. Each change follows the replica's last
/// adoption at once, so a follower that only polls takes about a full
/// interval for every one of them.
const SETTINGS_ROUNDS: u32 = 4;

/// Write `sharing.maxGuestsPerWorkspace = value` (never the default 10) through `on_a` (the
/// owner's client: `settings.update` is owner-only) and return how long the
/// replica `b` took to adopt it.
async fn settings_reach_the_replica(on_a: &mut Client, b: &Orch, value: u32) -> Duration {
    let before = b.text().matches(ADOPTED).count();
    let started = Instant::now();
    on_a.ok(
        "settings.update",
        json!({ "changes": [{ "path": "sharing.maxGuestsPerWorkspace", "value": value }] }),
    )
    .await;
    tokio::time::timeout(wait(), async {
        loop {
            if b.text().matches(ADOPTED).count() > before {
                return started.elapsed();
            }
            // timing-guard: poll interval while waiting for the replica's adoption line
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("orch-b never adopted value {value}:\n{}", b.text()))
}

/// Case 5: a settings change on the owner reaches the replica through the
/// owner's `settings:changed` (the follower wakes at once) in well under
/// the follower's poll interval while NATS is up; with NATS cut, the poll
/// (and the fabric's log poll) still bring it within one interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_settings_change_on_the_owner_reaches_the_replica_at_once() {
    let Some(pair) = Pair::start().await else {
        return;
    };
    let _logs = pair.logs();
    let mut on_a = Client::connect("client-a", &pair.a.socket).await;

    let mut up = Vec::new();
    for round in 0..SETTINGS_ROUNDS {
        up.push(settings_reach_the_replica(&mut on_a, &pair.b, 30 + round).await);
    }
    eprintln!("settings reached the replica with NATS up after {up:?}");
    assert!(
        up.iter().all(|took| *took < SETTINGS_WAKE_BOUND),
        "with NATS up every change reaches the replica within {SETTINGS_WAKE_BOUND:?} \
         (the poll is {SETTINGS_POLL:?}): {up:?}"
    );

    pair.proxy.set_down(true);
    pair.proxy.cut();
    for orch in [&pair.a, &pair.b] {
        orch.logged(DISCONNECTED).await;
    }
    let mut down = Vec::new();
    for round in 0..SETTINGS_ROUNDS {
        down.push(settings_reach_the_replica(&mut on_a, &pair.b, 40 + round).await);
    }
    eprintln!("settings reached the replica with NATS cut after {down:?}");
    // One poll interval, plus slack for the adoption itself under load.
    let fallback = SETTINGS_POLL + Duration::from_millis(500);
    assert!(
        down.iter().all(|took| *took < fallback),
        "with NATS cut every change still reaches the replica within {fallback:?}: {down:?}"
    );
    pair.proxy.set_down(false);
    for orch in [&pair.a, &pair.b] {
        orch.logged_after(DISCONNECTED, CONNECTED).await;
    }

    pair.assert_fabric_logs();
    drop(on_a);
    pair.stop().await;
}
