//! Method routing on a replica (stage D), end to end: a client of a
//! replica's own listeners gets the methods the replica serves run there
//! (inside its request scope, as request writes) and every other method
//! refused with `-32003` `owner-required`, naming the process that holds
//! the tenant lease, before anything runs. A per-principal connection whose
//! credential is revoked is closed on its next frame. See
//! `docs/ARCHITECTURE.md` (monorepo), "Replica mode".
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(unix, feature = "postgres"))]

mod common;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use common::{result, until, ws_ends, ws_rpc, wss, Uds};
use intent_core::{AgentId, ClientId, PrincipalId, WorkspaceId};
use intent_services::test_support::fixtures;
use intent_store::postgres::{self, PgPool, PostgresOptions, SecretKeyring, TenantId, TenantLease};
use intent_store::{OrchestratorOnly, Store};
use intentd_orchestrator::listen::{ClientListeners, ListenConfig};
use intentd_orchestrator::serve::{serve_replica_with, ReplicaTiming, ServedReplica};
use serde_json::{json, Value};

const LONG_TTL: Duration = Duration::from_secs(60);

async fn pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let pool = postgres::connect(&url, 8).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    Some(pool)
}

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x44; 32]).unwrap())
}

async fn claim_as(
    pool: &PgPool,
    tenant: &str,
    process: &str,
    ttl: Duration,
) -> (Store, TenantLease) {
    Store::open_postgres_owned_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        process,
        ttl,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim the tenant")
}

async fn replica(pool: &PgPool, tenant: &str, dir: &Path, instance: &str) -> ServedReplica {
    common::request_writes_from_env();
    intent_transport::request_role::enable_request_write_scope();
    serve_replica_with(
        pool.clone(),
        tenant,
        dir,
        instance,
        keyring(),
        OrchestratorOnly::for_tests(),
        ReplicaTiming {
            poll: Duration::from_millis(100),
        },
    )
    .await
    .expect("serve the tenant as a replica")
}

async fn listen(served: &ServedReplica, dir: &Path) -> ClientListeners {
    served
        .listen(&ListenConfig {
            socket_path: dir.join("replica.sock"),
            bind_addresses: vec![std::net::IpAddr::from([127, 0, 0, 1])],
            ws_port: 0,
            tls_dir: dir.join("tls"),
            insecure: false,
        })
        .await
        .expect("the replica listens")
}

async fn seed_workspace(store: &Store) -> WorkspaceId {
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("seed the workspace");
    ws
}

/// A top-level agent session of `ws`, for the drafts.
async fn seed_agent(store: &Store, ws: &WorkspaceId) -> AgentId {
    let agent = AgentId::from(format!("agent-{}", uuid::Uuid::new_v4().simple()).as_str());
    store
        .insert_agent_session(&fixtures::session(&agent, ws))
        .await
        .expect("seed the agent");
    agent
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

/// Durable rows that any of the refused calls below would change.
async fn row_counts(pool: &PgPool, tenant: &str) -> Vec<i64> {
    let mut counts = Vec::new();
    for table in [
        "event",
        "workspace",
        "agent_session",
        "intent_app_storage",
        "note",
        "draft",
    ] {
        let sql = format!("SELECT count(*) FROM {table} WHERE tenant_id = $1");
        counts.push(
            sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .bind(tenant)
                .fetch_one(pool)
                .await
                .unwrap_or_else(|e| panic!("count {table}: {e}")),
        );
    }
    counts
}

/// On a replica's local socket, the refused methods (owner-only, owner
/// reads, machine-routed reads, host and browser fast paths, app storage)
/// each answer `owner-required` naming the owner, write nothing and open
/// no store write; the served ones (a note write, a store read, the
/// client boot, the event stream and the composer draft) run there, inside
/// the replica's scope, and reach no process-local gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_socket_serves_its_methods_and_refuses_the_rest() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-routing-{run}");
    let owner = format!("orch-a-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &owner, LONG_TTL).await;
    let ws = seed_workspace(&owner_store).await;
    let agent = seed_agent(&owner_store, &ws).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let listeners = listen(&served, dir.path()).await;
    let totals = served
        .services()
        .replica()
        .expect("a replica")
        .scope_totals()
        .clone();
    let mut uds = Uds::connect(listeners.socket_path()).await;

    let before = row_counts(&pool, &tenant).await;
    let writes = totals.writes_opened();
    let mut id = 0;
    for (method, params) in [
        (
            "settings.update",
            json!({ "changes": { "git.autoCommit": false } }),
        ),
        (
            "agent.sendMessage",
            json!({ "workspaceId": ws, "agentId": agent, "message": "hi" }),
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
        ("workspace.subscribe", json!({})),
        // The listener wires the control, server and pairing fast paths:
        // refused before their classifiers.
        (
            "system.gitCredential",
            json!({ "operation": "get", "input": "" }),
        ),
        ("system.requestUpdate", json!({})),
        ("server.pairingInfo", json!({})),
        ("pairing.getInfo", json!({})),
    ] {
        id += 1;
        let reply = uds.rpc(id, method, params).await;
        assert_owner_required(&reply, method, Some(&owner));
    }
    assert_eq!(row_counts(&pool, &tenant).await, before, "nothing written");
    assert_eq!(totals.writes_opened(), writes, "no store write opened");

    // Served here: the client boot, the event stream, a note write and a
    // store read, and the composer draft. None reaches a process-local gate.
    let no_gate = |step: &str| {
        assert_eq!(
            totals.owner_local(),
            0,
            "{step} reached a process-local gate"
        );
    };
    id += 1;
    result(
        &uds.rpc(
            id,
            "client.hello",
            json!({ "clientId": format!("replica-client-{run}"), "clientName": "t" }),
        )
        .await,
    );
    no_gate("client.hello");
    // The status panel's poll: a replica hosts no agents, so its counts
    // come from no agent manager.
    id += 1;
    let status = uds.rpc(id, "system.status", json!({})).await;
    assert_eq!(result(&status)["busyAgents"], 0, "{status}");
    no_gate("system.status");
    id += 1;
    result(
        &uds.rpc(
            id,
            "events.subscribe",
            json!({ "eventTypes": ["note:*"], "workspaceId": ws }),
        )
        .await,
    );
    no_gate("events.subscribe");
    id += 1;
    let created = uds
        .rpc(
            id,
            "note.create",
            json!({ "workspaceId": ws, "title": "from a replica client", "content": "c" }),
        )
        .await;
    let note = result(&created)["note"]["id"].as_str().unwrap().to_owned();
    // The replica's write reaches the shared event log (request-reply only:
    // other processes read the durable row).
    let created_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM event WHERE tenant_id = $1 AND event_type = 'note:created'",
    )
    .bind(&tenant)
    .fetch_one(&pool)
    .await
    .expect("count the note:created rows");
    assert_eq!(created_rows, 1, "the replica's note:created is in the log");
    no_gate("note.create");
    id += 1;
    let read = uds
        .rpc(id, "note.get", json!({ "workspaceId": ws, "noteId": note }))
        .await;
    let got = result(&read);
    assert_eq!(
        got.get("note").unwrap_or(got)["title"],
        "from a replica client"
    );
    let writes = totals.writes_opened();
    id += 1;
    let set = uds
        .rpc(
            id,
            "drafts.set",
            json!({ "workspaceId": ws, "agentId": agent, "text": "half a thought" }),
        )
        .await;
    assert_eq!(result(&set)["ok"], true, "{set}");
    no_gate("drafts.set");
    assert!(
        totals.writes_opened() > writes,
        "the draft write ran in the replica's scope"
    );
    let client = ClientId::from(format!("replica-client-{run}"));
    let stored = owner_store
        .get_draft(&ws, &agent, &client)
        .await
        .expect("read the draft")
        .expect("the replica stored the draft");
    assert_eq!(stored.text, "half a thought");
    id += 1;
    let get = uds
        .rpc(
            id,
            "drafts.get",
            json!({ "workspaceId": ws, "agentId": agent }),
        )
        .await;
    assert_eq!(result(&get)["text"], "half a thought", "{get}");
    id += 1;
    result(
        &uds.rpc(
            id,
            "drafts.clear",
            json!({ "workspaceId": ws, "agentId": agent }),
        )
        .await,
    );
    assert!(owner_store
        .get_draft(&ws, &agent, &client)
        .await
        .expect("read the draft")
        .is_none());

    assert_eq!(totals.owner_local(), 0, "no process-local gate reached");
    assert_eq!(totals.owner_writes(), 0, "no owner-only store work reached");
    assert_eq!(served.services().replica().unwrap().refused_starts(), 0);
    served.shutdown().await;
}

/// A refusal names whoever holds the lease now: nobody once the owner
/// released it, then the process that claimed it next.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refusals_follow_the_lease_holder_through_a_takeover() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-holder-{run}");
    let (a, c) = (format!("orch-a-{run}"), format!("orch-c-{run}"));
    let (owner_store, lease) = claim_as(&pool, &tenant, &a, LONG_TTL).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let listeners = listen(&served, dir.path()).await;
    let mut uds = Uds::connect(listeners.socket_path()).await;

    let reply = uds
        .rpc(1, "settings.update", json!({ "changes": {} }))
        .await;
    assert_owner_required(&reply, "settings.update", Some(&a));

    owner_store
        .tenant_fence()
        .expect("claimed")
        .fire("test: the owner stops");
    assert!(owner_store.release_tenant_lease(lease.epoch).await.unwrap());
    until("the replica to see the lease released", || {
        served.lease_holder().is_none()
    })
    .await;
    let reply = uds
        .rpc(2, "settings.update", json!({ "changes": {} }))
        .await;
    assert_owner_required(&reply, "settings.update", None);

    let (_third, _third_lease) = claim_as(&pool, &tenant, &c, LONG_TTL).await;
    until("the replica to see the new holder", || {
        served.lease_holder().as_deref() == Some(c.as_str())
    })
    .await;
    let reply = uds
        .rpc(3, "settings.update", json!({ "changes": {} }))
        .await;
    assert_owner_required(&reply, "settings.update", Some(&c));
    served.shutdown().await;
}

/// A guest connected to a replica with its own credential is closed on its
/// next frame once the credential is revoked in another process (the
/// owner's revocation feed closes only the owner's connections), and the
/// frame runs nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_guest_is_disconnected_from_a_replica() {
    use futures_util::SinkExt as _;
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-revoke-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let ws = seed_workspace(&owner_store).await;
    let agent = seed_agent(&owner_store, &ws).await;
    let principal = intent_core::Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: None,
        login: Some("guest".into()),
        display_name: Some("Guest".into()),
        avatar_url: None,
        is_primary: false,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    owner_store.upsert_principal(&principal).await.unwrap();
    owner_store
        .add_workspace_member(&ws, &principal.id, intent_core::WorkspaceRole::Collaborator)
        .await
        .unwrap();
    let token = format!("guest-token-{run}");
    owner_store
        .insert_principal_credential(&principal.id, &intent_transport::auth::hash_token(&token))
        .await
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let listeners = listen(&served, dir.path()).await;
    let fingerprint = listeners.fingerprint().expect("TLS is on").to_owned();
    let mut ws_conn = wss(listeners.ws_port(), &fingerprint, Some(&token))
        .await
        .expect("the guest connects to the replica");
    let reply = ws_rpc(
        &mut ws_conn,
        1,
        "drafts.get",
        json!({ "workspaceId": ws, "agentId": agent }),
    )
    .await;
    result(&reply);

    let revoked = owner_store
        .revoke_all_principal_credentials(&principal.id)
        .await
        .unwrap();
    assert_eq!(revoked, 1);
    let before = row_counts(&pool, &tenant).await;
    let frame = json!({
        "jsonrpc": "2.0", "id": 2, "method": "drafts.set",
        "params": { "workspaceId": ws, "agentId": agent, "text": "after revocation" },
    });
    ws_conn
        .send(tokio_tungstenite::tungstenite::Message::Text(
            frame.to_string().into(),
        ))
        .await
        .expect("send");
    ws_ends(&mut ws_conn).await;
    assert_eq!(
        row_counts(&pool, &tenant).await,
        before,
        "the frame ran nothing"
    );
    served.shutdown().await;
}

/// The unauthenticated `/invite` endpoint of a replica refuses the invite
/// flow (its challenge nonce and flow caps live in one process, and the
/// join is owner work) with `owner-required`, before any store work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_invite_endpoint_refuses_the_invite_flow() {
    use futures_util::{SinkExt as _, StreamExt as _};
    use tokio_tungstenite::tungstenite::Message;
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-invite-{run}");
    let owner = format!("orch-a-{run}");
    let (_owner_store, _lease) = claim_as(&pool, &tenant, &owner, LONG_TTL).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let listeners = served
        .listen(&ListenConfig {
            socket_path: dir.path().join("replica.sock"),
            bind_addresses: vec![std::net::IpAddr::from([127, 0, 0, 1])],
            ws_port: 0,
            tls_dir: dir.path().join("tls"),
            insecure: true,
        })
        .await
        .expect("the replica listens");
    let (mut invite, _) =
        tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{}/invite", listeners.ws_port()))
            .await
            .expect("the invite endpoint");
    for (id, method) in [(1, "invite.inspect"), (2, "invite.challenge")] {
        let frame = json!({
            "jsonrpc": "2.0", "id": id, "method": method,
            "params": { "inviteId": "i", "secret": "s" },
        });
        invite
            .send(Message::Text(frame.to_string().into()))
            .await
            .expect("send");
        let reply = loop {
            let next = tokio::time::timeout(common::wait(), invite.next())
                .await
                .expect("a reply");
            if let Some(Ok(Message::Text(text))) = next {
                break serde_json::from_str::<Value>(&text).unwrap();
            }
        };
        assert_eq!(reply["id"], id, "{reply}");
        assert_owner_required(&reply, method, Some(&owner));
    }
    served.shutdown().await;
}

/// A principal with its own credential, seated on `ws` as a collaborator,
/// and the token it connects with; a host member too when `member`.
async fn seed_credentialed(
    pool: &PgPool,
    tenant: &str,
    store: &Store,
    ws: &WorkspaceId,
    member: bool,
) -> (PrincipalId, String) {
    let principal = intent_core::Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: None,
        login: Some("someone".into()),
        display_name: Some("Someone".into()),
        avatar_url: None,
        is_primary: false,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    store.upsert_principal(&principal).await.unwrap();
    store
        .add_workspace_member(ws, &principal.id, intent_core::WorkspaceRole::Collaborator)
        .await
        .unwrap();
    if member {
        // Under the tenant writer lock, as every store write takes it.
        let mut tx = pool.begin().await.unwrap();
        let long = Duration::from_secs(60);
        let limits = postgres::WriterLimits {
            wait_budget: long,
            lock_attempt: long,
            statement_timeout: long,
            idle_in_transaction_timeout: long,
        };
        postgres::lock_tenant_writer(&mut tx, tenant, long, &limits)
            .await
            .expect("take the writer lock");
        sqlx::query(
            "INSERT INTO host_member (tenant_id, principal_id, added_at) VALUES ($1, $2, $3)",
        )
        .bind(tenant)
        .bind(&principal.id.0)
        .bind(intent_core::now_iso())
        .execute(&mut *tx)
        .await
        .expect("seat the host member");
        tx.commit().await.unwrap();
    }
    let token = format!("token-{}", uuid::Uuid::new_v4().simple());
    store
        .insert_principal_credential(&principal.id, &intent_transport::auth::hash_token(&token))
        .await
        .unwrap();
    (principal.id, token)
}

/// A connection to a replica that only listens (an event subscription, no
/// further frames) is closed once its credential is revoked in another
/// process, and once its principal is removed from the host there: the
/// replica re-checks each such connection on a timer, as the owner's
/// revocation feed closes its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_connection_is_closed_after_revocation_or_removal() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-silent-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let ws = seed_workspace(&owner_store).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let listeners = listen(&served, dir.path()).await;
    let fingerprint = listeners.fingerprint().expect("TLS is on").to_owned();
    let primary = owner_store.get_primary_principal().await.unwrap().id;

    for change in ["revoke", "remove"] {
        let (principal, token) =
            seed_credentialed(&pool, &tenant, &owner_store, &ws, change == "remove").await;
        let mut conn = wss(listeners.ws_port(), &fingerprint, Some(&token))
            .await
            .expect("connects to the replica");
        result(
            &ws_rpc(
                &mut conn,
                1,
                "events.subscribe",
                json!({ "eventTypes": ["note:*"], "workspaceId": ws }),
            )
            .await,
        );
        match change {
            "revoke" => {
                owner_store
                    .revoke_all_principal_credentials(&principal)
                    .await
                    .unwrap();
            }
            _ => {
                owner_store
                    .remove_host_member_by_owner(&primary, &principal)
                    .await
                    .expect("remove the host member");
            }
        }
        // No frame from the client: only the replica's own re-check can
        // close it.
        ws_ends(&mut conn).await;
    }
    served.shutdown().await;
}

/// A replica refuses the `/tunnel` upgrade: the tunnel reaches loopback
/// ports of the host it runs on, which is the owner's reach only, and its
/// connection is not a frame loop the replica gate sees.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_refuses_the_tunnel() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-tunnel-{run}");
    let (_owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let listeners = served
        .listen(&ListenConfig {
            socket_path: dir.path().join("replica.sock"),
            bind_addresses: vec![std::net::IpAddr::from([127, 0, 0, 1])],
            ws_port: 0,
            tls_dir: dir.path().join("tls"),
            insecure: true,
        })
        .await
        .expect("the replica listens");
    let refused =
        tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{}/tunnel", listeners.ws_port()))
            .await
            .expect_err("a replica opens no tunnel");
    assert_eq!(common::refused_status(&refused), Some(403), "{refused:?}");
    served.shutdown().await;
}

/// A revoked listener is closed even while pushes keep reaching it: another
/// client of the replica writes notes the listener is subscribed to, so its
/// connection always has outbound traffic, and the replica's re-check must
/// still complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_listener_is_closed_while_pushes_keep_coming() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-busy-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let ws = seed_workspace(&owner_store).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let listeners = listen(&served, dir.path()).await;
    let fingerprint = listeners.fingerprint().expect("TLS is on").to_owned();
    let (principal, token) = seed_credentialed(&pool, &tenant, &owner_store, &ws, false).await;
    let mut conn = wss(listeners.ws_port(), &fingerprint, Some(&token))
        .await
        .expect("connects to the replica");
    result(
        &ws_rpc(
            &mut conn,
            1,
            "events.subscribe",
            json!({ "eventTypes": ["note:*"], "workspaceId": ws }),
        )
        .await,
    );
    // Another client keeps writing notes on the replica.
    let socket = listeners.socket_path().to_owned();
    let writer = tokio::spawn({
        let ws = ws.clone();
        async move {
            let mut uds = Uds::connect(&socket).await;
            for id in 1.. {
                let reply = uds
                    .rpc(
                        id,
                        "note.create",
                        json!({ "workspaceId": ws, "title": format!("busy {id}"), "content": "c" }),
                    )
                    .await;
                result(&reply);
            }
        }
    });
    // The listener does receive the pushes (else this is the silent case).
    tokio::time::timeout(common::wait(), async {
        use futures_util::StreamExt as _;
        loop {
            match conn.next().await {
                Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text))) => {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    if frame["method"] == "events.event"
                        && frame.to_string().contains("note:created")
                    {
                        return;
                    }
                }
                // The connection ended before any push: fail now rather than
                // spin on an ended stream.
                None | Some(Err(_) | Ok(tokio_tungstenite::tungstenite::Message::Close(_))) => {
                    panic!("the listener's connection ended before any note:created push")
                }
                Some(Ok(_)) => {}
            }
        }
    })
    .await
    .expect("the listener receives note:created pushes");
    owner_store
        .revoke_all_principal_credentials(&principal)
        .await
        .unwrap();
    // `ws_ends` waits afresh after each frame, and frames keep coming: bound
    // the whole wait so a regression fails instead of hanging.
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(6)) + common::wait(),
        ws_ends(&mut conn),
    )
    .await
    .expect("the revoked listener is closed while pushes keep coming");
    writer.abort();
    served.shutdown().await;
}

/// `note.create` of `title` in `ws` through a replica socket client.
async fn create_note(uds: &mut Uds, id: i64, ws: &WorkspaceId, title: &str) {
    result(
        &uds.rpc(
            id,
            "note.create",
            json!({ "workspaceId": ws, "title": title, "content": "c" }),
        )
        .await,
    );
}

/// The `note:created` titles a WSS event stream delivers, until one named
/// `last` arrives.
async fn note_titles_until<S>(
    conn: &mut tokio_tungstenite::WebSocketStream<S>,
    last: &str,
) -> Vec<String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use futures_util::StreamExt as _;
    let mut seen = Vec::new();
    tokio::time::timeout(common::wait(), async {
        loop {
            match conn.next().await {
                Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text))) => {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    if frame["method"] != "events.event" {
                        continue;
                    }
                    let event = &frame["params"]["event"];
                    if event["type"] != "note:created" {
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

/// A guest removed from a workspace in another process (the owner) stops
/// receiving that workspace's events on its replica stream at once. The
/// owner's unshare event never reaches the replica's bus, so the replica
/// must not answer from a cached visibility verdict: it re-reads the
/// guest's membership through the store for each event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guest_removed_by_the_owner_stops_getting_replica_events_at_once() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-unshare-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let removed_from = seed_workspace(&owner_store).await;
    let kept = seed_workspace(&owner_store).await;
    let (guest, token) =
        seed_credentialed(&pool, &tenant, &owner_store, &removed_from, false).await;
    owner_store
        .add_workspace_member(&kept, &guest, intent_core::WorkspaceRole::Collaborator)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let listeners = listen(&served, dir.path()).await;
    let fingerprint = listeners.fingerprint().expect("TLS is on").to_owned();
    let mut conn = wss(listeners.ws_port(), &fingerprint, Some(&token))
        .await
        .expect("the guest connects to the replica");
    result(
        &ws_rpc(
            &mut conn,
            1,
            "events.subscribe",
            json!({ "eventTypes": ["note:*"] }),
        )
        .await,
    );

    let mut uds = Uds::connect(listeners.socket_path()).await;
    // The guest sees the workspace before the removal.
    create_note(&mut uds, 1, &removed_from, "before removal").await;
    assert_eq!(
        note_titles_until(&mut conn, "before removal").await,
        ["before removal"]
    );

    // The owner removes the guest; only the store says so.
    assert!(owner_store
        .remove_workspace_member(&removed_from, &guest)
        .await
        .unwrap());
    create_note(&mut uds, 2, &removed_from, "after removal").await;
    create_note(&mut uds, 3, &kept, "still shared").await;
    assert_eq!(
        note_titles_until(&mut conn, "still shared").await,
        ["still shared"],
        "the removed workspace's event must not reach the guest"
    );
    served.shutdown().await;
}

/// How long a replica may keep following a rotated legacy token: its 2 s
/// token cache plus its 2 s credential re-check, with room for a slow host.
fn rotation_bound() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(8))
}

/// The tenant's legacy owner token, as every process of the tenant reads it.
async fn tenant_token(store: &Store) -> Option<String> {
    use intent_services::SecretStore as _;
    let secrets = intentd_orchestrator::secrets::TenantSecrets::new(store, keyring()).unwrap();
    tokio::task::spawn_blocking(move || secrets.load(intent_transport::auth::TOKEN_ACCOUNT))
        .await
        .unwrap()
        .unwrap()
}

/// Rotate the tenant's legacy owner token from another process.
async fn rotate_tenant_token(store: &Store, token: String) {
    use intent_services::SecretStore as _;
    let secrets = intentd_orchestrator::secrets::TenantSecrets::new(store, keyring()).unwrap();
    tokio::task::spawn_blocking(move || {
        secrets.store(intent_transport::auth::TOKEN_ACCOUNT, &token)
    })
    .await
    .unwrap()
    .unwrap();
}

/// A random legacy token of the real shape.
fn fresh_token() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

/// A replica never creates the tenant's legacy owner token: on a tenant with
/// none yet it refuses legacy-token connections and writes nothing, so it
/// cannot race the owner's own token. Once the owner writes the token, the
/// replica accepts it within its short cache bound ("absent" is not cached
/// longer than a present token).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_never_creates_the_owner_token() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-no-token-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let listeners = listen(&served, dir.path()).await;
    let fingerprint = listeners.fingerprint().expect("TLS is on").to_owned();
    assert_eq!(
        tenant_token(&owner_store).await,
        None,
        "a replica listening on a tenant with no token must not create one"
    );
    let token = fresh_token();
    let refused = wss(listeners.ws_port(), &fingerprint, Some(&token))
        .await
        .expect_err("no legacy token is accepted before the owner creates one");
    assert_eq!(common::refused_status(&refused), Some(401), "{refused:?}");

    rotate_tenant_token(&owner_store, token.clone()).await;
    let written_at = std::time::Instant::now();
    let accepted_after = tokio::time::timeout(rotation_bound(), async {
        loop {
            if wss(listeners.ws_port(), &fingerprint, Some(&token))
                .await
                .is_ok()
            {
                return written_at.elapsed();
            }
            // timing-guard: poll interval while the replica's token cache expires
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the owner's token connects to the replica within the bound");
    assert_eq!(tenant_token(&owner_store).await.as_deref(), Some(&*token));
    eprintln!("owner token created after the replica started: accepted after {accepted_after:?}");
    served.shutdown().await;
}

/// A legacy owner token rotated in another process (the owner's
/// `server.rotateToken`) takes effect on a replica within a few seconds:
/// the new token connects, the old one is refused, and a connection the old
/// token opened is closed. The owner's rotation watch is process-local, so
/// only the replica's short token cache bounds the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_rotated_by_the_owner_takes_effect_on_a_replica_within_seconds() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-rotate-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let ws = seed_workspace(&owner_store).await;
    // The owner created the tenant's token; a replica never does.
    let old = fresh_token();
    rotate_tenant_token(&owner_store, old.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let listeners = listen(&served, dir.path()).await;
    let fingerprint = listeners.fingerprint().expect("TLS is on").to_owned();
    // The old token connects (and the replica caches it), and listens.
    let mut open = wss(listeners.ws_port(), &fingerprint, Some(&old))
        .await
        .expect("the old token connects before the rotation");
    result(
        &ws_rpc(
            &mut open,
            1,
            "events.subscribe",
            json!({ "eventTypes": ["note:*"], "workspaceId": ws }),
        )
        .await,
    );

    let new = fresh_token();
    rotate_tenant_token(&owner_store, new.clone()).await;
    let rotated_at = std::time::Instant::now();

    // The open connection the old token admitted is closed within the bound.
    tokio::time::timeout(rotation_bound(), ws_ends(&mut open))
        .await
        .expect("the old token's open connection is closed within the bound");
    let closed_after = rotated_at.elapsed();

    // The new token connects within the bound.
    let accepted_after = tokio::time::timeout(rotation_bound(), async {
        loop {
            if wss(listeners.ws_port(), &fingerprint, Some(&new))
                .await
                .is_ok()
            {
                return rotated_at.elapsed();
            }
            // timing-guard: poll interval while the replica's token cache expires
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the new token connects within the bound");

    // From then on the old token is refused.
    let refused = wss(listeners.ws_port(), &fingerprint, Some(&old))
        .await
        .expect_err("the old token is refused after the rotation");
    assert_eq!(common::refused_status(&refused), Some(401), "{refused:?}");
    eprintln!(
        "token rotation on a replica: old connection closed after {closed_after:?}, new token accepted after {accepted_after:?}"
    );
    served.shutdown().await;
}
