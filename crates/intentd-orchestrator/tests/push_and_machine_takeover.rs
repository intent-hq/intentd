//! Push publisher lease and machine redial takeover (jobs slice 4d):
//!
//! 1. `one_push_publisher_per_tenant_across_two_processes`: two processes of
//!    one Postgres tenant start `spawn_push_publisher`; only one acquires the
//!    `push-publisher` lease and publishes while the other sends nothing.
//!    Losing the lease (`LeaseLoss` test seam) stops the active publisher and
//!    hands over to the standby; a graceful stop releases the lease at once.
//! 2. `takeover_redials_each_exposed_machine_once_and_starts_one_publisher`:
//!    an owner serving a tenant with two exposed machines (each holding a
//!    surviving remote agent) and a linked push relay hands over / is fenced;
//!    its machine links close (`on_machine_links`) and its push publisher
//!    releases its lease; the new owner starts `TenantRuntime`, redials each
//!    machine once with a higher link generation, and runs the single push
//!    publisher for the tenant.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(feature = "postgres", unix))]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use intent_app::tenant::{Admission, TenantRuntime};
use intent_app::StartupExt as _;
use intent_core::machines::ExecutorCredential;
use intent_core::node_link::{
    LinkFrame, LinkHello, LinkWelcome, MachineCapabilities, ProviderCapability, ProviderStatus,
};
use intent_core::nodes::{NodeArch, NodeCounter, NodeOs};
use intent_core::placement::AgentPlatform;
use intent_core::remote_launch::RemoteAgentRecord;
use intent_core::tenant_fence::TenantFence;
use intent_core::{
    with_caller, AgentId, AgentSession, AgentStatus, Caller, ExecutorCredentialId, HostRole,
    PrincipalId, Workspace, WorkspaceApi as _, WorkspaceId,
};
use intent_node_connections::LINK_LEASE_SCOPE;
use intent_services::{
    EventBus, Services, SettingsRegistry, PUSH_PUBLISHER_LEASE_KEY, PUSH_PUBLISHER_LEASE_SCOPE,
    PUSH_PUBLISHER_LEASE_TTL,
};
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId};
use intent_store::{OrchestratorOnly, Store};
use intent_transport::node_link::{
    ExecutorHost, ExecutorLinks, GitConnection, LinkEvent, LinkEvents, NodeConnection, NodeLink,
};
use intent_transport::{
    generate_certificate, hash_token, AsyncTokenStore, TlsCertificate, TokenStore, WsApiServer,
    WsOptions,
};
use intentd_orchestrator::secrets::TenantSecrets;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

async fn pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let pool = postgres::connect(&url, 16).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    Some(pool)
}

async fn open(pool: &PgPool, tenant: &str, process: &str) -> Store {
    Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant store")
}

fn tenant_id(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )
}

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(15))
}

async fn lease_holder(pool: &PgPool, tenant: &str, scope: &str, key: &str) -> Option<String> {
    sqlx::query_scalar(
        "SELECT COALESCE(holder, '') FROM lease \
         WHERE tenant_id = $1 AND scope = $2 AND lease_key = $3",
    )
    .bind(tenant)
    .bind(scope)
    .bind(key)
    .fetch_optional(pool)
    .await
    .expect("read lease holder")
}

/// A local stand-in for the push relay: verifies proofs and records requests.
#[derive(Clone, Default)]
struct FakeRelay {
    seen: Arc<Mutex<Vec<(String, String, Value)>>>,
}

impl FakeRelay {
    async fn start() -> (Self, String) {
        let relay = Self::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = relay.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(handle.clone().serve(stream));
            }
        });
        (relay, url)
    }

    async fn serve(self, mut stream: tokio::net::TcpStream) {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let head_end = loop {
            let n = stream.read(&mut chunk).await.unwrap_or(0);
            if n == 0 {
                return;
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
        let header = |name: &str| {
            head.lines()
                .find_map(|l| {
                    l.split_once(':')
                        .filter(|(k, _)| k.eq_ignore_ascii_case(name))
                })
                .map(|(_, v)| v.trim().to_string())
        };
        let length: usize = header("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        while buf.len() < head_end + length {
            let n = stream.read(&mut chunk).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        let mut line = head.lines().next().unwrap_or("").split(' ');
        let method = line.next().unwrap_or("").to_string();
        let path = line.next().unwrap_or("").to_string();
        let body: Value = serde_json::from_slice(&buf[head_end..]).unwrap_or(Value::Null);
        let jws = header("authorization").unwrap_or_default();
        let payload = jws
            .strip_prefix("IntentProof ")
            .and_then(|j| j.split('.').nth(1))
            .and_then(|p| {
                base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(p)
                    .ok()
            })
            .and_then(|p| serde_json::from_slice::<Value>(&p).ok())
            .unwrap_or_default();
        assert_eq!(payload["htm"], method.as_str());
        assert_eq!(payload["htu"], path.as_str());
        self.seen
            .lock()
            .unwrap()
            .push((method.clone(), path.clone(), body));
        let (status, reply) = match method.as_str() {
            "POST" if path == "/v1/daemons" => {
                (200, json!({"daemonId": payload["sub"]}).to_string())
            }
            "POST" => (
                200,
                json!({"linkToken": "token-1", "expiresAt": 1_800_000_600}).to_string(),
            ),
            "PUT" => (
                200,
                json!({"linkedDevices": 1, "pendingLinks": 0}).to_string(),
            ),
            _ => (204, String::new()),
        };
        let response = format!(
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
            reply.len()
        );
        let _ = stream.write_all(response.as_bytes()).await;
    }

    fn take(&self) -> Vec<(String, String, Value)> {
        std::mem::take(&mut *self.seen.lock().unwrap())
    }
}

async fn seed_owner(store: &Store) -> PrincipalId {
    store
        .get_primary_principal()
        .await
        .expect("primary principal")
        .id
}

fn wire_owner(id: &PrincipalId) -> Caller {
    Caller::Wire {
        principal_id: id.clone(),
        host_role: HostRole::Owner,
    }
}

fn push_enabled_settings(dir: &std::path::Path) -> Arc<SettingsRegistry> {
    let config = dir.join("settings.toml");
    std::fs::write(&config, "[push]\nrelayEnabled = true\n").unwrap();
    Arc::new(SettingsRegistry::load(config).unwrap())
}

fn capabilities() -> MachineCapabilities {
    let mut capabilities = MachineCapabilities::new(
        AgentPlatform {
            os: NodeOs::Linux,
            arch: NodeArch::X86_64,
        },
        "machine-takeover-test",
        2,
        intent_core::now_iso(),
    );
    capabilities.providers.push(ProviderCapability {
        id: "mock".into(),
        visible: true,
        status: ProviderStatus::SignedIn,
        models: vec!["mock-model".into()],
        model_labels: std::collections::BTreeMap::new(),
        model_effort_levels: std::collections::BTreeMap::new(),
        models_stale: false,
    });
    capabilities
}

struct OwnerToken;

impl TokenStore for OwnerToken {
    fn load_token(&self) -> Option<String> {
        Some("o".repeat(64))
    }
    fn store_token(&self, _token: &str) -> intent_core::Result<()> {
        Ok(())
    }
}

struct Host {
    node_id: String,
    running: Arc<Mutex<Vec<AgentId>>>,
    accepted: mpsc::UnboundedSender<NodeConnection>,
}

impl ExecutorHost for Host {
    fn ready(&self) -> bool {
        true
    }
    fn node_id(&self) -> String {
        self.node_id.clone()
    }
    fn welcome(&self, _credential: &ExecutorCredential, _hello: &LinkHello) -> LinkWelcome {
        LinkWelcome {
            protocol: 0,
            node_id: String::new(),
            running_agents: self.running.lock().unwrap().clone(),
            capabilities: capabilities(),
            hosts: vec!["127.0.0.1".into()],
            tc_address: None,
        }
    }
    fn accept(&self, _credential: ExecutorCredential, connection: NodeConnection) {
        let _ = self.accepted.send(connection);
    }
}

struct Machine {
    _server: WsApiServer,
    port: u16,
    certificate: TlsCertificate,
    node_id: String,
    credential: ExecutorCredential,
    token: String,
    running: Arc<Mutex<Vec<AgentId>>>,
    accepted: mpsc::UnboundedReceiver<NodeConnection>,
    git: Arc<Mutex<Vec<GitConnection>>>,
    _dir: tempfile::TempDir,
}

struct MachineEnd {
    link: NodeLink,
    events: LinkEvents,
    generation: NodeCounter,
}

impl MachineEnd {
    async fn replay_complete(&self) {
        self.link
            .send(&LinkFrame::ReplayComplete {
                through_seq: NodeCounter(0),
            })
            .await
            .unwrap();
    }

    async fn closed_by_head(&mut self) {
        tokio::time::timeout(wait(), async {
            while let Some(event) = self.events.recv().await {
                if matches!(event, LinkEvent::Frame(LinkFrame::Capabilities)) {
                    let _ = self
                        .link
                        .send(&LinkFrame::CapabilitiesReply {
                            capabilities: capabilities(),
                        })
                        .await;
                }
            }
        })
        .await
        .expect("head closes the link");
    }
}

impl Machine {
    async fn start(backend_id: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("machine.sqlite"))
            .await
            .unwrap();
        let token = "e".repeat(64);
        let credential = ExecutorCredential {
            id: ExecutorCredentialId::new(),
            backend_id: backend_id.into(),
            backend_name: "Orchestrator".into(),
            backend_fingerprint: None,
            created_at: intent_core::now_iso(),
            last_used_at: None,
            revoked_at: None,
        };
        store
            .insert_executor_credential(&credential, &hash_token(&token))
            .await
            .unwrap();
        let node_id = store.daemon_id().await.unwrap();
        let certificate =
            generate_certificate(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
        let (tx, accepted) = mpsc::unbounded_channel();
        let running = Arc::new(Mutex::new(Vec::new()));
        let host = Arc::new(Host {
            node_id: node_id.clone(),
            running: Arc::clone(&running),
            accepted: tx,
        });
        let tokens = Arc::new(AsyncTokenStore::new(Arc::new(OwnerToken)));
        let mut server = WsApiServer::new(
            Arc::new(Services::new(store.clone())),
            EventBus::new(store),
            &certificate,
            &tokens,
            WsOptions {
                bind_addresses: vec![std::net::IpAddr::from([127, 0, 0, 1])],
                base_port: 0,
                ..WsOptions::default()
            },
            None,
        )
        .unwrap();
        server.install_executor_links(ExecutorLinks::new(host));
        let port = server.start_with_port_assignment(|_| Ok(())).await.unwrap();
        Self {
            _server: server,
            port,
            certificate,
            node_id,
            credential,
            token,
            running,
            accepted,
            git: Arc::default(),
            _dir: dir,
        }
    }

    fn add_params(&self, name: &str) -> Value {
        json!({
            "machineId": self.node_id,
            "name": name,
            "hosts": ["127.0.0.1"],
            "port": self.port,
            "fingerprint": self.certificate.fingerprint256,
            "credentialId": self.credential.id,
            "token": self.token,
        })
    }

    async fn accept(&mut self) -> MachineEnd {
        loop {
            match tokio::time::timeout(wait(), self.accepted.recv()).await {
                Ok(Some(NodeConnection::Link {
                    link,
                    events,
                    hello,
                })) => {
                    return MachineEnd {
                        link,
                        events,
                        generation: hello.binding.generation,
                    };
                }
                Ok(Some(NodeConnection::Git(git))) => self.git.lock().unwrap().push(git),
                other => panic!("expected a link on {}, got {other:?}", self.node_id),
            }
        }
    }

    async fn no_extra_link(&mut self, duration: Duration) {
        let deadline = tokio::time::Instant::now() + duration;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return;
            }
            match tokio::time::timeout(remaining, self.accepted.recv()).await {
                Ok(Some(NodeConnection::Git(git))) => self.git.lock().unwrap().push(git),
                Ok(Some(NodeConnection::Link { hello, .. })) => {
                    panic!(
                        "unexpected duplicate link on {} (generation {:?})",
                        self.node_id, hello.binding.generation
                    );
                }
                Ok(None) | Err(_) => return,
            }
        }
    }
}

struct Open;

impl Admission for Open {
    fn allowed(&self) -> bool {
        true
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_push_publisher_per_tenant_across_two_processes() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant_id("push-lease");
    let dir = tempfile::tempdir().unwrap();
    let store_a = open(&pool, &tenant, "process-a").await;
    let store_b = open(&pool, &tenant, "process-b").await;
    let owner = seed_owner(&store_a).await;

    let settings = push_enabled_settings(dir.path());
    let keyring = Arc::new(postgres::SecretKeyring::new("test", &[0x5a; 32]).unwrap());
    let secrets_a: Arc<dyn intent_services::SecretStore> =
        Arc::new(TenantSecrets::new(&store_a, Arc::clone(&keyring)).unwrap());
    let secrets_b: Arc<dyn intent_services::SecretStore> =
        Arc::new(TenantSecrets::new(&store_b, Arc::clone(&keyring)).unwrap());
    let (relay_a, url_a) = FakeRelay::start().await;
    let (relay_b, url_b) = FakeRelay::start().await;

    let svc_a = Services::new_isolated(store_a.clone())
        .with_event_bus(EventBus::new(store_a.clone()))
        .with_settings_registry(Arc::clone(&settings))
        .with_secret_store(secrets_a);
    svc_a.set_push_relay_url_for_test(url_a);
    svc_a.set_push_publisher_lease_timing_for_test(
        PUSH_PUBLISHER_LEASE_TTL,
        Duration::from_millis(50),
    );

    let svc_b = Services::new_isolated(store_b.clone())
        .with_event_bus(EventBus::new(store_b.clone()))
        .with_settings_registry(settings)
        .with_secret_store(secrets_b);
    svc_b.set_push_relay_url_for_test(url_b);
    svc_b.set_push_publisher_lease_timing_for_test(
        PUSH_PUBLISHER_LEASE_TTL,
        Duration::from_millis(50),
    );

    with_caller(wire_owner(&owner), svc_a.push_create_link())
        .await
        .unwrap();
    relay_a.take();

    // Process A acquires the push-publisher lease and publishes.
    let task_a = svc_a.spawn_push_publisher();
    tokio::time::timeout(wait(), async {
        while !svc_a.is_push_publishing_for_test() {
            // timing-guard: poll until process A completes its initial publish
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("process A goes online");
    let holder_a = lease_holder(
        &pool,
        &tenant,
        PUSH_PUBLISHER_LEASE_SCOPE,
        PUSH_PUBLISHER_LEASE_KEY,
    )
    .await
    .expect("push-publisher lease row exists");
    assert!(
        !holder_a.is_empty(),
        "process A holds the push-publisher lease"
    );
    assert!(relay_a
        .take()
        .iter()
        .any(|(m, p, _)| m == "PUT" && p.ends_with("/workspaces")));

    // Process B starts against the same Postgres tenant while A holds the lease:
    // B must stay offline and send nothing.
    let task_b = svc_b.spawn_push_publisher();
    // timing-guard: negative path: give B several retry intervals while A holds the lease
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!svc_b.is_push_publishing_for_test());
    assert!(relay_b.take().is_empty());

    // Lose A's lease via the LeaseLoss test seam: A steps down, and once the
    // test's temporary holder releases the lease, B acquires it and publishes.
    let loss = svc_a
        .push_publisher_lease_loss_for_test()
        .expect("process A exposes LeaseLoss");
    let taken = loss.lose().await.expect("lose process A's lease");
    tokio::time::timeout(wait(), async {
        while svc_a.is_push_publishing_for_test() {
            // timing-guard: poll until process A steps down after lease loss
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("process A steps down");
    // Stop A before releasing the test holder's lease so A cannot reacquire
    // on its retry timer while B takes over.
    svc_a.begin_settings_shutdown();
    task_a.await.unwrap();
    store_a.release_lease(taken).await.unwrap();

    tokio::time::timeout(wait(), async {
        while !svc_b.is_push_publishing_for_test() {
            // timing-guard: poll until process B acquires the lease and publishes
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("process B takes over as push publisher");
    let holder_b = lease_holder(
        &pool,
        &tenant,
        PUSH_PUBLISHER_LEASE_SCOPE,
        PUSH_PUBLISHER_LEASE_KEY,
    )
    .await
    .expect("push-publisher lease row exists");
    assert!(
        !holder_b.is_empty(),
        "process B holds the push-publisher lease"
    );
    assert_ne!(
        holder_b, holder_a,
        "a new holder took the push-publisher lease"
    );
    assert!(relay_b
        .take()
        .iter()
        .any(|(m, p, _)| m == "PUT" && p.ends_with("/workspaces")));
    assert!(relay_a.take().is_empty());

    // Graceful shutdown of B releases the push-publisher lease row at once.
    svc_b.begin_settings_shutdown();
    tokio::time::timeout(wait(), task_b)
        .await
        .expect("process B exits cleanly")
        .unwrap();
    assert_eq!(
        lease_holder(
            &pool,
            &tenant,
            PUSH_PUBLISHER_LEASE_SCOPE,
            PUSH_PUBLISHER_LEASE_KEY
        )
        .await
        .as_deref(),
        Some("")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn takeover_redials_each_exposed_machine_once_and_starts_one_publisher() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant_id("takeover-machines-push");
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let store_a = open(&pool, &tenant, "process-a").await;
    let store_b = open(&pool, &tenant, "process-b").await;
    let owner = seed_owner(&store_a).await;

    let settings = push_enabled_settings(dir_a.path());
    let keyring = Arc::new(postgres::SecretKeyring::new("test", &[0x5a; 32]).unwrap());
    let secrets_a: Arc<dyn intent_services::SecretStore> =
        Arc::new(TenantSecrets::new(&store_a, Arc::clone(&keyring)).unwrap());
    let secrets_b: Arc<dyn intent_services::SecretStore> =
        Arc::new(TenantSecrets::new(&store_b, Arc::clone(&keyring)).unwrap());
    let (relay_a, url_a) = FakeRelay::start().await;
    let (relay_b, url_b) = FakeRelay::start().await;

    let build_services = |store: Store,
                          dir: &std::path::Path,
                          secrets: Arc<dyn intent_services::SecretStore>,
                          relay_url: String| {
        let svc = intent_app::compose(
            Services::new_isolated(store.clone())
                .with_event_bus(EventBus::new(store))
                .with_settings_registry(Arc::clone(&settings))
                .with_secret_store(secrets)
                .with_workspaces_root(dir.join("workspaces"))
                .with_assets_root(dir.join("assets")),
        );
        svc.use_leased_link_ownership();
        svc.set_push_relay_url_for_test(relay_url);
        svc.set_push_publisher_lease_timing_for_test(
            PUSH_PUBLISHER_LEASE_TTL,
            Duration::from_millis(50),
        );
        svc
    };

    let svc_seed = build_services(
        store_a.clone(),
        dir_a.path(),
        Arc::new(TenantSecrets::new(&store_a, Arc::clone(&keyring)).unwrap()),
        url_a.clone(),
    );
    let svc_a = build_services(store_a.clone(), dir_a.path(), secrets_a, url_a);
    let svc_b = build_services(store_b.clone(), dir_b.path(), secrets_b, url_b);

    // Seed push link and two exposed machines with surviving remote agents.
    with_caller(wire_owner(&owner), svc_seed.push_create_link())
        .await
        .unwrap();
    relay_a.take();

    let backend_id = store_a.daemon_id().await.unwrap();
    let mut machine_1 = Machine::start(&backend_id).await;
    let mut machine_2 = Machine::start(&backend_id).await;

    // Add both machines via remoteMachines.add on a short-lived setup Services
    // and accept their probe links, then drop the setup Services so Owner A's
    // TenantRuntime::start performs a fresh startup redial.
    for (machine, name) in [(&mut machine_1, "Machine 1"), (&mut machine_2, "Machine 2")] {
        let params = machine.add_params(name);
        let add = with_caller(Caller::Daemon, svc_seed.remote_machines("add", params));
        let (added, mut probe) = tokio::join!(add, machine.accept());
        added.expect("remoteMachines.add");
        probe.closed_by_head().await;
    }
    drop(svc_seed);

    // Seed a workspace and one surviving remote agent per machine so
    // `resume_exposed_machines` dials both machines on start and takeover.
    let ws_id = WorkspaceId::new();
    let now = intent_core::now_iso();
    store_a
        .insert_workspace(&Workspace {
            id: ws_id.clone(),
            title: "Takeover".into(),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Workspace::default()
        })
        .await
        .unwrap();

    let leases = store_a.list_owned_node_leases(&backend_id).await.unwrap();
    for machine in [&mut machine_1, &mut machine_2] {
        let lease = leases
            .iter()
            .find(|l| l.owner.node_id == machine.node_id)
            .expect("node lease recorded by remoteMachines.add");
        let agent_id = AgentId::new();
        store_a
            .insert_agent_session(&AgentSession {
                id: agent_id.clone(),
                workspace_id: ws_id.clone(),
                name: format!("remote-{}", machine.node_id),
                name_explicitly_set: true,
                status: AgentStatus::Idle,
                provider: Some("mock".into()),
                created_at: now.clone(),
                updated_at: now.clone(),
                ..AgentSession::default()
            })
            .await
            .unwrap();
        store_a
            .record_remote_agent(&RemoteAgentRecord {
                agent_id: agent_id.clone(),
                workspace_id: ws_id.clone(),
                node_id: machine.node_id.clone(),
                lease_id: lease.owner.lease_id.clone(),
                created_at: now.clone(),
            })
            .await
            .unwrap();
        machine.running.lock().unwrap().push(agent_id);
    }

    // Owner A starts: redials both machines once and starts the push publisher.
    let fence_a = TenantFence::new();
    let mut runner_a = intent_services::self_fence::self_fence_with(fence_a.clone(), svc_a.clone());
    let runtime_a = TenantRuntime::start(&svc_a, dir_a.path(), &Open, &Open, &mut runner_a).await;
    let report_a = runner_a.spawn();

    let (mut first_link_a, mut second_link_a) =
        tokio::join!(machine_1.accept(), machine_2.accept());
    first_link_a.replay_complete().await;
    second_link_a.replay_complete().await;

    tokio::time::timeout(wait(), async {
        while !svc_a.is_push_publishing_for_test() {
            // timing-guard: poll until owner A's push publisher completes initial sync
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("owner A push publisher goes online");
    assert!(relay_a
        .take()
        .iter()
        .any(|(m, p, _)| m == "PUT" && p.ends_with("/workspaces")));
    let push_holder_a = lease_holder(
        &pool,
        &tenant,
        PUSH_PUBLISHER_LEASE_SCOPE,
        PUSH_PUBLISHER_LEASE_KEY,
    )
    .await
    .expect("push-publisher lease row exists");
    assert!(!push_holder_a.is_empty());
    let first_holder_a = lease_holder(&pool, &tenant, LINK_LEASE_SCOPE, &machine_1.node_id)
        .await
        .expect("machine 1 link lease row exists");
    let second_holder_a = lease_holder(&pool, &tenant, LINK_LEASE_SCOPE, &machine_2.node_id)
        .await
        .expect("machine 2 link lease row exists");
    assert!(!first_holder_a.is_empty());
    assert!(!second_holder_a.is_empty());

    // Owner A drains and fences: push-publisher lease is released on graceful
    // stop and machine links close via `on_machine_links`.
    svc_a.begin_settings_shutdown();
    runtime_a.stop_job_runner(&svc_a).await;
    runtime_a.stop_loops().await;
    fence_a.fire("owner handoff");
    let report = tokio::time::timeout(wait(), report_a)
        .await
        .expect("owner A self-fence completes")
        .unwrap();
    assert!(report.overran.is_empty(), "{:?}", report.overran);

    tokio::join!(
        first_link_a.closed_by_head(),
        second_link_a.closed_by_head()
    );
    assert_eq!(
        lease_holder(
            &pool,
            &tenant,
            PUSH_PUBLISHER_LEASE_SCOPE,
            PUSH_PUBLISHER_LEASE_KEY
        )
        .await
        .as_deref(),
        Some(""),
        "owner A released push-publisher lease on stop"
    );
    relay_a.take();

    // Owner B takes over: redials each machine exactly once (higher generation)
    // and starts the single push publisher for the tenant.
    let fence_b = TenantFence::new();
    let mut runner_b = intent_services::self_fence::self_fence_with(fence_b.clone(), svc_b.clone());
    let runtime_b = TenantRuntime::start(&svc_b, dir_b.path(), &Open, &Open, &mut runner_b).await;
    let report_b = runner_b.spawn();

    let (first_link_b, second_link_b) = tokio::join!(machine_1.accept(), machine_2.accept());
    first_link_b.replay_complete().await;
    second_link_b.replay_complete().await;
    assert!(
        first_link_b.generation > first_link_a.generation,
        "owner B dials machine 1 with a newer generation"
    );
    assert!(
        second_link_b.generation > second_link_a.generation,
        "owner B dials machine 2 with a newer generation"
    );

    // Prove each machine was redialed once (no duplicate links).
    // timing-guard: negative path: verify no second link arrives on either machine
    tokio::join!(
        machine_1.no_extra_link(Duration::from_millis(300)),
        machine_2.no_extra_link(Duration::from_millis(300)),
    );

    tokio::time::timeout(wait(), async {
        while !svc_b.is_push_publishing_for_test() {
            // timing-guard: poll until owner B's push publisher completes initial sync
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("owner B push publisher goes online");
    assert!(relay_b
        .take()
        .iter()
        .any(|(m, p, _)| m == "PUT" && p.ends_with("/workspaces")));
    assert!(
        relay_a.take().is_empty(),
        "fenced owner A sends nothing after takeover"
    );
    let push_holder_b = lease_holder(
        &pool,
        &tenant,
        PUSH_PUBLISHER_LEASE_SCOPE,
        PUSH_PUBLISHER_LEASE_KEY,
    )
    .await
    .expect("push-publisher lease row exists");
    assert!(!push_holder_b.is_empty());
    assert_ne!(push_holder_b, push_holder_a);
    let first_holder_b = lease_holder(&pool, &tenant, LINK_LEASE_SCOPE, &machine_1.node_id)
        .await
        .expect("machine 1 link lease row exists");
    let second_holder_b = lease_holder(&pool, &tenant, LINK_LEASE_SCOPE, &machine_2.node_id)
        .await
        .expect("machine 2 link lease row exists");
    assert!(!first_holder_b.is_empty());
    assert!(!second_holder_b.is_empty());
    assert_ne!(first_holder_b, first_holder_a);
    assert_ne!(second_holder_b, second_holder_a);

    // Clean teardown of owner B.
    svc_b.begin_settings_shutdown();
    runtime_b.stop_job_runner(&svc_b).await;
    runtime_b.stop_loops().await;
    fence_b.fire("test teardown");
    let _ = tokio::time::timeout(wait(), report_b).await;
    assert_eq!(
        lease_holder(
            &pool,
            &tenant,
            PUSH_PUBLISHER_LEASE_SCOPE,
            PUSH_PUBLISHER_LEASE_KEY
        )
        .await
        .as_deref(),
        Some("")
    );
}
