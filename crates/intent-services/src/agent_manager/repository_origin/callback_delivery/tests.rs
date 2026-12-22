//! Real manager/Store/R, Rust MCP endpoints and the frozen adapter/SDK.
//! Existing control suites use a scripted SDK child. The separately ignored
//! `genuine_native_startup` module requires the fixed isolated native runner.

use super::super::tests::{callback, current, handle, Fixture};
use super::*;
use crate::repository_admission::lifecycle::RepositorySourceLifetime;
use crate::repository_admission::read_request::RepositoryReadRequest;
use crate::repository_admission::request_context::{current_read_request, current_source_lifetime};
use crate::repository_admission::AdmissionError;
use crate::test_support::quota_script;
use intent_acp::callback_registration::CallbackOffer;
use intent_acp::mcp_server::request_context::{McpRequestContext, McpRequestScope};
use intent_acp::{Connection, ConnectionHooks, IncomingNotification};
use intent_core::{BoxFuture, Caller, WorkspaceApi};
use intent_store::{RepositoryLifecycleKey, Store};
use intentd_test_support::PausePoint;
use serde_json::{json, Value};
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use tokio::sync::{mpsc, Mutex as TokioMutex};

fn fixture_wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(15))
}

const METHOD: &str = "_intent/session/register_mcp_callback";

struct ReadObservation {
    phase: String,
    read: AdmissionResult<Arc<RepositoryReadRequest>>,
    source: Option<RepositorySourceLifetime>,
}

struct ProbeApi {
    store: Store,
    caller: Caller,
    observations: Mutex<Vec<(bool, bool)>>,
    phases: Mutex<Vec<(String, bool, bool)>>,
    reads: Mutex<Vec<ReadObservation>>,
    retire_operation: AtomicBool,
    hold: AtomicBool,
    pause: PausePoint,
    block_pending: AtomicBool,
    pending: PausePoint,
    pending_captured: AtomicUsize,
    pending_changed: Notify,
}

impl WorkspaceApi for ProbeApi {
    fn git_root_list(
        &self,
        _: intent_core::WorkspaceId,
    ) -> BoxFuture<'_, intent_core::Result<Value>> {
        Box::pin(async move {
            // A fixture operation observes real source lifetime only. No Git
            // access, NativeRead admission or production entry is supplied.
            let phase = if self.retire_operation.swap(false, Ordering::SeqCst) {
                "operation-retire"
            } else {
                "operation-cleanup"
            };
            self.settings_get(phase.into()).await?;
            Ok(json!({"gitRoots":[]}))
        })
    }

    fn settings_get(&self, path: String) -> BoxFuture<'_, intent_core::Result<Value>> {
        Box::pin(async move {
            let active = current_source_lifetime().ok();
            self.reads.lock().unwrap().push(ReadObservation {
                phase: path.clone(),
                read: current_read_request(),
                source: current_source_lifetime().ok(),
            });
            let admitted = active.as_ref().is_some_and(|source| {
                let Caller::Agent { agent_id } = &self.caller else {
                    return false;
                };
                let Ok(lock) = source.subscribe(
                    &self.store,
                    &self.caller,
                    &[
                        RepositoryLifecycleKey::Database,
                        RepositoryLifecycleKey::Agent(agent_id.clone()),
                    ],
                ) else {
                    return false;
                };
                let child = source.retirement();
                assert!(child.check_current().is_ok());
                drop(lock);
                assert!(child.check_current().is_err());
                true
            });
            let retained = current_source_lifetime().is_ok();
            self.observations.lock().unwrap().push((admitted, retained));
            self.phases
                .lock()
                .unwrap()
                .push((path.clone(), admitted, retained));
            if path == "operation-retire" {
                crate::repository_admission::request_context::retire_current_request_on_denial(
                    crate::repository_admission::AdmissionError::Denied,
                );
            }
            if !admitted && self.block_pending.load(Ordering::SeqCst) {
                self.pending.pause().await;
            }
            if self.hold.swap(false, Ordering::SeqCst) {
                self.pause.pause().await;
            }
            Ok(
                json!({"path":path,"definition":{"path":path},"value":match path.as_str() {
                    "workspaceApi.toonOutput" => json!(false),
                    "workspaceApi.maxOutputChars" => json!(100_000),
                    _ => Value::Null,
                }}),
            )
        })
    }
}

// Observe the original R capture without replacing its scope or granting authority.
struct ObservedPendingContext {
    original: RepositoryCallbackContext,
    probe: Arc<ProbeApi>,
}

impl McpRequestContext for ObservedPendingContext {
    fn capture(&self) -> Arc<dyn McpRequestScope> {
        let captured = McpRequestContext::capture(&self.original);
        self.probe.pending_captured.fetch_add(1, Ordering::SeqCst);
        self.probe.pending_changed.notify_waiters();
        captured
    }
}

async fn wait_count(counter: &AtomicUsize, changed: &Notify, wanted: usize) {
    tokio::time::timeout(fixture_wait(), async {
        loop {
            let notification = changed.notified();
            tokio::pin!(notification);
            notification.as_mut().enable();
            if counter.load(Ordering::SeqCst) >= wanted {
                return;
            }
            notification.await;
        }
    })
    .await
    .unwrap();
}

// An explicitly enabled disposable preparation observer emits no guidance and
// grants no native/read permission. It exercises the real retained ACP scope.
struct PrepareProbe(Arc<ProbeApi>);

impl intent_acp::mcp_server::repository_guidance::RepositoryGuidanceSource for PrepareProbe {
    fn prepare<'a>(
        &'a self,
        _: &'a intent_core::WorkspaceId,
        _: &'a Caller,
        _: &'a intent_acp::mcp_server::repository_guidance::RepositoryGuidanceFence,
    ) -> BoxFuture<'a, Option<intent_acp::mcp_server::repository_guidance::GuidanceCandidate>> {
        Box::pin(async move {
            self.0
                .settings_get("optional-preparation".into())
                .await
                .unwrap();
            None
        })
    }
}

type HeldWrite = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// Holds the peer's stdin writes while blocked: the first blocked write
/// arrives at the pause point and every write waits until `resume`.
struct PeerWriterGate {
    blocked: AtomicBool,
    pause: Arc<PausePoint>,
    held: Mutex<Option<HeldWrite>>,
}
impl Default for PeerWriterGate {
    fn default() -> Self {
        Self {
            blocked: AtomicBool::new(false),
            pause: PausePoint::new("peer stdin write"),
            held: Mutex::new(None),
        }
    }
}
impl PeerWriterGate {
    fn block(&self) {
        self.blocked.store(true, Ordering::SeqCst);
    }
    async fn reached(&self) {
        self.pause.wait_reached().await;
    }
    fn resume(&self) {
        self.blocked.store(false, Ordering::SeqCst);
        self.pause.release();
    }
}
struct PeerWriter {
    stdin: tokio::process::ChildStdin,
    gate: Arc<PeerWriterGate>,
}
impl tokio::io::AsyncWrite for PeerWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        data: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        {
            let mut held = self.gate.held.lock().unwrap();
            if held.is_some() || self.gate.blocked.load(Ordering::SeqCst) {
                let pause = self.gate.pause.clone();
                let write =
                    held.get_or_insert_with(|| Box::pin(async move { pause.pause().await }));
                if std::future::Future::poll(write.as_mut(), cx).is_pending() {
                    return std::task::Poll::Pending;
                }
                *held = None;
            }
        }
        std::pin::Pin::new(&mut self.stdin).poll_write(cx, data)
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stdin).poll_flush(cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stdin).poll_shutdown(cx)
    }
}

/// The frozen da577fff callback adapter. Only the monorepo gate runner
/// (`make test`, `make test-select`) sets the variable, from its verified
/// offline cache; raw `cargo nextest` leaves it unset.
fn callback_adapter_fixture() -> std::path::PathBuf {
    const HINT: &str = "run these tests with make test-select E='<nextest filterset>' (or make \
        test), which set it from the verified offline cache; raw cargo nextest does not. Setup: \
        the monorepo's CONTRIBUTING.md#linux-x64-callback-gates";
    let value = std::env::var_os("INTENT_ACP_CALLBACK_ADAPTER_FIXTURE")
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            panic!("INTENT_ACP_CALLBACK_ADAPTER_FIXTURE (the frozen da577fff adapter fixture) is unset: {HINT}")
        });
    intent_core::canonicalize(&value).unwrap_or_else(|error| {
        panic!(
            "INTENT_ACP_CALLBACK_ADAPTER_FIXTURE={} is not a usable fixture ({error}): {HINT}",
            std::path::Path::new(&value).display()
        )
    })
}

struct NodePeer {
    child: tokio::process::Child,
    connection: Arc<Connection>,
    notes: Arc<TokioMutex<mpsc::UnboundedReceiver<IncomingNotification>>>,
    scratch: tempfile::TempDir,
    writer: Arc<PeerWriterGate>,
}

impl NodePeer {
    fn new() -> Self {
        Self::with_original_repository(None)
    }

    fn with_original_repository(repository: Option<&std::path::Path>) -> Self {
        let adapter = callback_adapter_fixture();
        let dependencies = intent_core::canonicalize(adapter.join("node_modules")).unwrap();
        let scratch = crate::test_support::test_tempdir("manager-callback-node");
        let base =
            include_str!("../../../../../intent-acp/tests/fixtures/claude_callback_peer.mjs");
        // Test controls wrap only the scripted native peer. The original adapter
        // dispatcher, Query, SDK control serialization and MCP connections run unchanged.
        let source = base.replace("const requests = [];", r#"
const requests = [];
const { deferred } = await moduleAt("tests/mcp-peer.mjs");
let next = {};
let capability = "normal";
let promptNotes = [];
let promptFaults = [];
let promptFaultStreams = false;
let failLoad = false;
const initialize = agent.initialize.bind(agent);
agent.initialize = async (params) => {
    const response = await initialize(params);
    if (capability === "unsupported") delete response._meta?.intentCallbackRegistration;
    if (capability === "malformed") response._meta = { ...response._meta, intentCallbackRegistration: {version: "1", method: "_intent/session/register_mcp_callback"} };
    return response;
};
// Prompt notifications model provider output only; callback registration still
// traverses the unmodified adapter, Query and SDK control implementation.
agent.prompt = async (params) => {
    for (const update of promptNotes) process.stdout.write(`${JSON.stringify({jsonrpc:"2.0",method:"session/update",params:{sessionId:params.sessionId,update}})}\n`);
    return { stopReason: "end_turn" };
};
const processWaiters = [];
const waitProcess = (index) => processes[index] ?? (processWaiters[index] ??= deferred()).promise;
"#).replace("processes.push(child);", r#"
const nativeHandle = child.handle.bind(child);
child.setSettled = deferred();
child.handle = async (frame) => {
    try { return await nativeHandle(frame); }
    finally { if (frame.request.subtype === "mcp_set_servers") child.setSettled.resolve(); }
};
if (next.hold) child.hold = deferred();
if (next.error) child.error = next.error;
next = {};
processes.push(child);
processWaiters[processes.length - 1]?.resolve(child);
"#).replace(r#""fixture/inspect": return {"#, r#""fixture/next": next = p; return {};
        case "fixture/capability": capability = p.mode; return {};
        case "fixture/prompt-notes": promptNotes = p.notes; return {};
        case "fixture/prompt-faults": promptFaults = p.errors; promptFaultStreams = p.stream ?? false; return {};
        case "fixture/prompts": return requests.filter(r => r.method === "session/prompt");
        case "fixture/fail-load": failLoad = true; return {};
        case "fixture/ignore": return {};
        case "fixture/hold": {
            const child = processes[p.query ?? 0];
            child.hold = deferred(); child.setEntered = deferred();
            child.error = p.error ?? null; return {};
        }
        case "fixture/entered": return (await waitProcess(p.query ?? 0)).setEntered.promise;
        case "fixture/release": processes[p.query ?? 0].hold?.resolve(); return {};
        case "fixture/settled": await processes[p.query ?? 0].setSettled.promise; return {};
        case "fixture/names": return [...processes[p.query ?? 0].clients.keys()];
        case "fixture/note": process.stdout.write(`${JSON.stringify({jsonrpc:"2.0",method:"session/update",params:p})}\n`); return {};
        case "fixture/inspect": return {"#);
        let source = source.replace(
            "allocated.push(agent.sessions[response.sessionId]);",
            r#"
allocated.push(agent.sessions[response.sessionId]);
if (capability === "missing-receipt") delete response._meta?.intentCallbackRegistration;
"#,
        );
        let source = source.replace(
            "requests.push({ method: frame.method, params: frame.params });",
            r#"requests.push({ id: frame.id, method: frame.method, params: frame.params });
        if (frame.method === "session/load" && failLoad) {
            failLoad = false;
            process.stdout.write(`${JSON.stringify({jsonrpc:"2.0",id:frame.id,error:{code:-32603,message:"scripted lost resumable session"}})}\n`);
            return;
        }
        if (frame.method === "session/prompt" && promptFaults.length) {
            if (promptFaultStreams) process.stdout.write(`${JSON.stringify({jsonrpc:"2.0",method:"session/update",params:{sessionId:frame.params.sessionId,update:{sessionUpdate:"agent_message_chunk",content:{type:"text",text:"completed scripted output"}}}})}\n`);
            process.stdout.write(`${JSON.stringify({jsonrpc:"2.0",id:frame.id,error:{code:-32603,message:promptFaults.shift()}})}\n`);
            return;
        }"#,
        );
        assert_ne!(source, base);
        let script = scratch.path().join("peer.mjs");
        std::fs::write(&script, source).unwrap();
        let mut command = tokio::process::Command::new("node");
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("NODE_OPTIONS", "")
            .env("NODE_DISABLE_COMPILE_CACHE", "1")
            .env("DD_TRACE_ENABLED", "false")
            .env("DD_INJECTION_ENABLED", "false")
            .env("DD_INSTRUMENT_SERVICE_WITH_APM", "false")
            .env("DD_INJECT_NATIVE", "never")
            .env("DD_INSTRUMENTATION_TELEMETRY_ENABLED", "false")
            .env("DO_NOT_TRACK", "1")
            .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
            .env("CALLBACK_TEST_ROOT", scratch.path())
            .env("CLAUDE_CONFIG_DIR", scratch.path().join("claude-config"))
            .env("XDG_CONFIG_HOME", scratch.path().join("xdg"))
            .env("TMPDIR", scratch.path())
            .arg("--permission")
            .arg(format!("--allow-fs-read={}", adapter.display()))
            .arg(format!("--allow-fs-read={}", dependencies.display()))
            .arg(format!("--allow-fs-read={}", scratch.path().display()))
            .arg(format!("--allow-fs-write={}", scratch.path().display()));
        // A replacement connection must see the same original disposable cwd.
        // Native process spawning and all other filesystem paths stay denied.
        if let Some(repository) = repository {
            command.arg(format!("--allow-fs-read={}", repository.display()));
        }
        command
            .arg(script)
            .arg(adapter)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        let mut child = command.spawn().unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let writer = Arc::new(PeerWriterGate::default());
        let connection = Arc::new(Connection::new(
            PeerWriter {
                stdin: child.stdin.take().unwrap(),
                gate: writer.clone(),
            },
            child.stdout.take().unwrap(),
            Some(Box::new(child.stderr.take().unwrap())),
            ConnectionHooks {
                notifications: Some(tx),
                ..ConnectionHooks::default()
            },
        ));
        Self {
            child,
            connection,
            notes: Arc::new(TokioMutex::new(rx)),
            scratch,
            writer,
        }
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        self.connection
            .request_timeout(method, params, fixture_wait())
            .await
            .unwrap_or_else(|error| {
                panic!("{method}: {error}: {:?}", self.connection.recent_stderr())
            })
    }

    async fn finish(mut self) {
        self.child.kill().await.unwrap();
        self.child.wait().await.unwrap();
    }
}

struct Harness {
    f: Arc<Fixture>,
    node: NodePeer,
    origin: Arc<RepositoryOrigin>,
    probe: Arc<ProbeApi>,
    _user: McpBridge,
}

impl Harness {
    async fn new(stamp: &str, opt_in: bool) -> Self {
        Self::with_prepare_probe(stamp, opt_in, false).await
    }

    async fn with_prepare_probe(stamp: &str, opt_in: bool, preparation: bool) -> Self {
        Self::with_anchor(stamp, opt_in, preparation, false).await
    }

    async fn with_anchor(
        stamp: &str,
        opt_in: bool,
        preparation: bool,
        capture_before_install: bool,
    ) -> Self {
        let f = Fixture::with_initial_stamp("claude-code", Some(stamp)).await;
        assert_eq!(f.stored().await.harness_version, stamp);
        f.count_writes().await;
        let node = NodePeer::new();
        let original = Arc::new(f.manager.services.clone());
        let failed = capture_before_install.then(|| RepositoryReadOwner::capture(original.clone()));
        let origin = RepositoryOrigin::allocate(&original, &f.row).await;
        let read_owner = failed.unwrap_or_else(|| RepositoryReadOwner::capture(original));
        let probe = Arc::new(ProbeApi {
            store: f.manager.services.store.clone(),
            caller: f.caller(),
            observations: Mutex::new(Vec::new()),
            phases: Mutex::new(Vec::new()),
            reads: Mutex::new(Vec::new()),
            retire_operation: AtomicBool::new(false),
            hold: AtomicBool::new(false),
            pause: PausePoint::unshared("held settings read"),
            block_pending: AtomicBool::new(false),
            pending: PausePoint::unshared("pending request settings read"),
            pending_captured: AtomicUsize::new(0),
            pending_changed: Notify::new(),
        });
        let blueprint = {
            let api = probe.clone();
            let workspace = f.row.workspace_id.clone();
            let agent = f.row.id.clone();
            let row = f.row.clone();
            // This proxy observes real R ownership; the actual Services allocation
            // above supplies the anchor. It grants no private read permission.
            ServerBlueprint::new(read_owner, move || {
                let server =
                    WorkspaceMcpServer::for_agent_type(api.clone(), workspace.clone(), "default")
                        .with_caller_agent_id(Some(agent.clone()));
                if preparation {
                    server.with_repository_guidance(&row, Arc::new(PrepareProbe(api.clone())))
                } else {
                    server
                }
            })
        };
        let pending = blueprint
            .server()
            .with_request_context(Arc::new(ObservedPendingContext {
                original: origin.pending_callback().unwrap(),
                probe: probe.clone(),
            }));
        let bridge = serve_workspace_mcp_tcp(Arc::new(pending)).await.unwrap();
        let user = serve_workspace_mcp_tcp(Arc::new(blueprint.server()))
            .await
            .unwrap();
        let (mut child, _, _) = handle(origin.clone());
        {
            let mut resources = child
                .execution
                .local
                .as_ref()
                .unwrap()
                .resources
                .lock()
                .unwrap();
            resources.connection = node.connection.clone();
            resources.notifications = node.notes.clone();
        }
        child.session_mcp_servers = serde_json::from_value(json!([
            {"name":"workspace-mcp","command":"fixture-mcp","args":[bridge.connect_addr()],"env":[{"name":intent_acp::BRIDGE_TOKEN_ENV,"value":bridge.auth_token()}]},
            {"name":"user-kept","command":"fixture-mcp","args":[user.connect_addr()],"env":[{"name":intent_acp::BRIDGE_TOKEN_ENV,"value":user.auth_token()}]},
        ])).unwrap();
        #[expect(
            clippy::used_underscore_binding,
            reason = "Install the existing handle-owned RAII bridge in the actual manager fixture"
        )]
        {
            child
                .execution
                .local
                .as_ref()
                .unwrap()
                .resources
                .lock()
                .unwrap()
                ._mcp_bridge = Some(bridge);
        }
        origin.configure_callbacks(EndpointBlueprint {
            server: blueprint,
            command: "fixture-mcp".into(),
            args_before_address: vec![],
            env: BTreeMap::new(),
        });
        origin.state.lock().unwrap().callback_offer = if opt_in {
            CallbackOffer::V1
        } else {
            CallbackOffer::Disabled
        };
        f.manager
            .handles
            .lock()
            .unwrap()
            .insert(f.row.id.clone(), child);
        Self {
            f: Arc::new(f),
            node,
            origin,
            probe,
            _user: user,
        }
    }

    async fn replacement(&self) -> (NodePeer, Arc<RepositoryOrigin>) {
        let row = self.f.stored().await;
        let blueprint = self.origin.state.lock().unwrap().blueprint.clone().unwrap();
        let old = super::super::take(
            &self.f.manager.handles,
            &self.f.row.id,
            &self.origin,
            Some(&self.f.manager.registry),
        )
        .unwrap();
        let mut servers = serde_json::to_value(&old.session_mcp_servers).unwrap();
        drop(old);
        let origin = RepositoryOrigin::allocate(&self.f.manager.services, &row).await;
        let node = NodePeer::new();
        let bridge = serve_workspace_mcp_tcp(Arc::new(
            blueprint
                .server
                .server()
                .with_request_context(Arc::new(origin.pending_callback().unwrap())),
        ))
        .await
        .unwrap();
        servers[0]["args"] = json!([bridge.connect_addr()]);
        servers[0]["env"] =
            json!([{"name": intent_acp::BRIDGE_TOKEN_ENV, "value": bridge.auth_token()}]);
        let (mut child, _, _) = handle(origin.clone());
        {
            let mut resources = child
                .execution
                .local
                .as_ref()
                .unwrap()
                .resources
                .lock()
                .unwrap();
            resources.connection = node.connection.clone();
            resources.notifications = node.notes.clone();
        }
        child.session_mcp_servers = serde_json::from_value(servers).unwrap();
        #[expect(
            clippy::used_underscore_binding,
            reason = "Install the replacement handle-owned bridge"
        )]
        {
            child
                .execution
                .local
                .as_ref()
                .unwrap()
                .resources
                .lock()
                .unwrap()
                ._mcp_bridge = Some(bridge);
        }
        origin.configure_callbacks(EndpointBlueprint {
            server: blueprint.server.clone(),
            command: blueprint.command.clone(),
            args_before_address: blueprint.args_before_address.clone(),
            env: blueprint.env.clone(),
        });
        origin.state.lock().unwrap().callback_offer = CallbackOffer::V1;
        self.f
            .manager
            .handles
            .lock()
            .unwrap()
            .insert(self.f.row.id.clone(), child);
        (node, origin)
    }

    async fn start(&self) -> String {
        self.f
            .manager
            .start_session(
                &self.f.row.id,
                self.node.scratch.path().into(),
                intent_providers::provider_config("claude-code"),
            )
            .await
            .unwrap()
    }

    async fn aliases(&self, query: usize) -> Vec<String> {
        self.node
            .call("fixture/names", json!({"query":query}))
            .await
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .filter(|s| s.starts_with("intent-callback-"))
            .map(str::to_owned)
            .collect()
    }

    async fn mcp(&self, query: usize, name: &str, text: &str) -> Value {
        self.node.call("fixture/call", json!({"query":query,"name":name,"code":format!("return {}", serde_json::to_string(text).unwrap())})).await
    }
}

fn count_requests(inspect: &Value, method: &str) -> usize {
    inspect["requests"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["method"] == method)
        .count()
}

#[tokio::test]
async fn actual_manager_delivers_confirmed_endpoint_and_preserves_pending_and_user_routes() {
    let h = Harness::new("3.0", true).await;
    let pending = h.origin.pending_callback().unwrap().capture();
    let id = h.start().await;
    assert_eq!(
        h.f.stored().await.acp_session_id.as_deref(),
        Some(id.as_str())
    );
    assert_eq!(h.f.writes().await, 1);
    let aliases = h.aliases(0).await;
    assert_eq!(aliases.len(), 1);
    h.probe.observations.lock().unwrap().clear();
    assert!(h
        .mcp(0, &aliases[0], "confirmed result")
        .await
        .to_string()
        .contains("confirmed result"));
    let seen = h.probe.observations.lock().unwrap().clone();
    assert!(!seen.is_empty());
    assert!(
        seen.iter().all(|pair| *pair == (true, true)),
        "actual source leaves: {seen:?}"
    );
    h.probe.observations.lock().unwrap().clear();
    assert!(h
        .mcp(0, "workspace-mcp", "pending ordinary result")
        .await
        .to_string()
        .contains("pending ordinary result"));
    assert!(h
        .probe
        .observations
        .lock()
        .unwrap()
        .iter()
        .all(|pair| *pair == (false, false)));
    assert!(!current(&pending, h.f.caller()).await);
    assert!(h
        .mcp(0, "user-kept", "user result")
        .await
        .to_string()
        .contains("user result"));
    let inspect = h.node.call("fixture/inspect", json!({})).await;
    assert_eq!(count_requests(&inspect, "session/new"), 1);
    assert_eq!(count_requests(&inspect, METHOD), 1);
    assert_eq!(inspect["initializations"], json!([1]));
    assert_eq!(
        h.node.call("fixture/permissions", json!({})).await,
        json!({"filesystem":"denied","native":"denied"})
    );
    h.origin.retire();
    h.node.finish().await;
}

#[tokio::test]
async fn disabled_and_older_stamps_make_no_custom_calls_and_keep_ordinary_results() {
    for (stamp, opt_in) in [("2.9", true), ("2.8", true), ("3.0", false)] {
        let h = Harness::new(stamp, opt_in).await;
        h.start().await;
        assert_eq!(h.f.writes().await, 1);
        assert!(h.aliases(0).await.is_empty());
        assert!(h
            .mcp(0, "workspace-mcp", "ordinary")
            .await
            .to_string()
            .contains("ordinary"));
        let inspect = h.node.call("fixture/inspect", json!({})).await;
        assert_eq!(count_requests(&inspect, METHOD), 0);
        let init = inspect["requests"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["method"] == "initialize")
            .unwrap();
        assert!(init["params"]["clientCapabilities"]["_meta"]
            .get("intentCallbackRegistration")
            .is_none());
        h.origin.retire();
        h.node.finish().await;
    }
}

#[tokio::test]
async fn failed_delivery_preserves_single_committed_session_and_retires_original_owner() {
    let h = Harness::new("3.0", true).await;
    h.node
        .call("fixture/next", json!({"error":"original sdk refusal"}))
        .await;
    let id = h.start().await;
    assert_eq!(
        h.f.stored().await.acp_session_id.as_deref(),
        Some(id.as_str())
    );
    assert_eq!(h.f.writes().await, 1);
    assert!(h.aliases(0).await.is_empty());
    let captured = callback(&h.origin).unwrap().capture();
    assert!(!current(&captured, h.f.caller()).await);
    assert!(h.origin.state.lock().unwrap().endpoint.is_none());
    let inspect = h.node.call("fixture/inspect", json!({})).await;
    assert_eq!(count_requests(&inspect, METHOD), 1);
    assert!(h
        .mcp(0, "workspace-mcp", "completed ordinary")
        .await
        .to_string()
        .contains("completed ordinary"));
    h.node.finish().await;
}

fn start_task(h: &Harness) -> tokio::task::JoinHandle<intent_core::Result<String>> {
    let fixture = h.f.clone();
    let id = h.f.row.id.clone();
    let cwd = h.node.scratch.path().to_path_buf();
    tokio::spawn(async move {
        fixture
            .manager
            .start_session(&id, cwd, intent_providers::provider_config("claude-code"))
            .await
    })
}

#[tokio::test]
async fn cancelled_registration_retires_before_endpoint_drop_without_replaying_persistence() {
    let h = Harness::new("3.0", true).await;
    h.node.call("fixture/next", json!({"hold":true})).await;
    let task = start_task(&h);
    h.node.call("fixture/entered", json!({})).await;
    let captured = callback(&h.origin).unwrap().capture();
    assert!(current(&captured, h.f.caller()).await);
    assert_eq!(h.f.writes().await, 1);
    assert!(h.origin.state.lock().unwrap().endpoint.is_some());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(!current(&captured, h.f.caller()).await);
    assert!(h.origin.state.lock().unwrap().endpoint.is_none());
    h.node.call("fixture/release", json!({})).await;
    h.node.call("fixture/settled", json!({})).await;
    let inspect = h.node.call("fixture/inspect", json!({})).await;
    assert_eq!(count_requests(&inspect, METHOD), 1);
    assert_eq!(count_requests(&inspect, "$/cancel_request"), 1);
    assert_eq!(h.f.writes().await, 1);
    assert!(h.aliases(0).await.is_empty());
    assert!(h
        .mcp(0, "workspace-mcp", "still ordinary")
        .await
        .to_string()
        .contains("still ordinary"));
    h.node.finish().await;
}

#[tokio::test]
async fn uncertain_sdk_completion_keeps_the_committed_response_without_retry_or_late_authority() {
    let h = Harness::new("3.0", true).await;
    h.node.call("fixture/next", json!({"hold":true})).await;
    let task = start_task(&h);
    h.node.call("fixture/entered", json!({})).await;
    let captured = callback(&h.origin).unwrap().capture();
    let id = tokio::time::timeout(fixture_wait(), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        h.f.stored().await.acp_session_id.as_deref(),
        Some(id.as_str())
    );
    assert_eq!(h.f.writes().await, 1);
    assert!(!current(&captured, h.f.caller()).await);
    assert!(h.origin.state.lock().unwrap().endpoint.is_none());
    h.node.call("fixture/release", json!({})).await;
    h.node.call("fixture/settled", json!({})).await;
    assert!(h.aliases(0).await.is_empty());
    assert_eq!(
        count_requests(&h.node.call("fixture/inspect", json!({})).await, METHOD),
        1
    );
    h.node.finish().await;
}

#[tokio::test]
async fn actual_load_and_recreate_keep_one_original_producer_and_accounting_per_attempt() {
    let h = Harness::new("3.0", true).await;
    let first = h.start().await;
    let old = callback(&h.origin).unwrap().capture();
    let loaded = h.start().await;
    assert_eq!(loaded, first);
    assert_eq!(h.f.writes().await, 1, "load never writes the ACP ID");
    assert!(!current(&old, h.f.caller()).await);
    let loaded_owner = callback(&h.origin).unwrap().capture();
    assert!(current(&loaded_owner, h.f.caller()).await);
    h.f.usage(23).await;
    h.f.manager
        .force_recreate
        .lock()
        .unwrap()
        .insert(h.f.row.id.clone());
    let replaced = h.start().await;
    assert_ne!(replaced, first);
    assert_eq!(h.f.writes().await, 2);
    assert!(!current(&loaded_owner, h.f.caller()).await);
    assert!(current(&callback(&h.origin).unwrap().capture(), h.f.caller()).await);
    let (usage, baseline) = h.f.accounting().await;
    assert!(usage.is_none());
    assert_eq!(baseline.unwrap()["inputTokens"], 23);
    let inspect = h.node.call("fixture/inspect", json!({})).await;
    assert_eq!(count_requests(&inspect, "session/new"), 2);
    assert_eq!(count_requests(&inspect, "session/load"), 1);
    assert_eq!(count_requests(&inspect, METHOD), 3);
    let query = usize::try_from(inspect["queries"].as_u64().unwrap()).unwrap() - 1;
    let aliases = h.aliases(query).await;
    assert!(!aliases.is_empty());
    h.probe.observations.lock().unwrap().clear();
    assert!(h
        .mcp(query, aliases.last().unwrap(), "replacement result")
        .await
        .to_string()
        .contains("replacement result"));
    assert!(h
        .probe
        .observations
        .lock()
        .unwrap()
        .iter()
        .all(|pair| *pair == (true, true)));
    h.origin.retire();
    h.node.finish().await;
}

#[tokio::test]
async fn actual_soft_interrupt_and_idle_preserve_endpoint_but_hard_stop_retires_it() {
    let h = Harness::new("3.0", true).await;
    h.start().await;
    let aliases = h.aliases(0).await;
    let before = callback(&h.origin).unwrap().capture();
    let endpoint = h.origin.state.lock().unwrap().endpoint.clone();
    let endpoint = endpoint.expect("confirmed original endpoint installed");
    assert!(h.f.manager.interrupt(&h.f.row.id).await);
    assert!(!current(&before, h.f.caller()).await);
    assert!(current(&callback(&h.origin).unwrap().capture(), h.f.caller()).await);
    assert!(Arc::ptr_eq(
        &endpoint,
        h.origin.state.lock().unwrap().endpoint.as_ref().unwrap()
    ));
    h.probe.observations.lock().unwrap().clear();
    h.mcp(0, &aliases[0], "after soft stop").await;
    assert!(h
        .probe
        .observations
        .lock()
        .unwrap()
        .iter()
        .all(|pair| *pair == (true, true)));
    let captured = callback(&h.origin).unwrap().capture();
    assert!(h.f.manager.stop(&h.f.row.id).await);
    assert!(!current(&captured, h.f.caller()).await);
    assert!(endpoint.bridge.lock().unwrap().is_none());
    // An accepted old socket may still finish ordinary work after the listener closes.
    assert!(h
        .mcp(0, &aliases[0], "completed ordinary after hard stop")
        .await
        .to_string()
        .contains("completed ordinary after hard stop"));
    h.node.finish().await;
}

#[tokio::test]
async fn late_registration_for_the_same_handle_preserves_new_owner_in_both_sdk_completion_orders() {
    for old_first in [true, false] {
        let h = Harness::new("3.0", true).await;
        h.node.call("fixture/next", json!({"hold":true})).await;
        let old = start_task(&h);
        h.node.call("fixture/entered", json!({})).await;
        let old_id = h.f.stored().await.acp_session_id.unwrap();
        let old_capture = callback(&h.origin).unwrap().capture();
        h.node.call("fixture/next", json!({"hold":true})).await;
        h.f.manager
            .force_recreate
            .lock()
            .unwrap()
            .insert(h.f.row.id.clone());
        let replacement = start_task(&h);
        h.node.call("fixture/entered", json!({"query":1})).await;
        let fresh = callback(&h.origin).unwrap().capture();
        assert!(!current(&old_capture, h.f.caller()).await);
        assert!(current(&fresh, h.f.caller()).await);
        assert_eq!(old.await.unwrap().unwrap(), old_id);
        if old_first {
            h.node.call("fixture/release", json!({"query":0})).await;
            h.node.call("fixture/settled", json!({"query":0})).await;
        }
        h.node.call("fixture/release", json!({"query":1})).await;
        let new_id = replacement.await.unwrap().unwrap();
        if !old_first {
            h.node.call("fixture/release", json!({"query":0})).await;
            h.node.call("fixture/settled", json!({"query":0})).await;
        }
        assert_ne!(new_id, old_id);
        assert_eq!(
            h.f.stored().await.acp_session_id.as_deref(),
            Some(new_id.as_str())
        );
        assert_eq!(h.f.writes().await, 2);
        assert!(current(&fresh, h.f.caller()).await);
        assert!(h.aliases(0).await.is_empty());
        assert_eq!(h.aliases(1).await.len(), 1);
        let inspect = h.node.call("fixture/inspect", json!({})).await;
        assert_eq!(count_requests(&inspect, "session/new"), 2);
        assert_eq!(count_requests(&inspect, METHOD), 2);
        h.origin.retire();
        h.node.finish().await;
    }
}

#[tokio::test]
async fn held_old_completed_response_survives_distinct_registration() {
    let h = Harness::new("3.0", true).await;
    h.node.call("fixture/next", json!({"hold":true})).await;
    let start = start_task(&h);
    h.node.call("fixture/entered", json!({})).await;
    h.probe.hold.store(true, Ordering::SeqCst);
    let old_call = h.mcp(0, "workspace-mcp", "original completed value");
    tokio::pin!(old_call);
    tokio::select! {
        result = &mut old_call => panic!("old response bypassed the real settings await: {result}"),
        () = h.probe.pause.wait_reached() => {},
    }
    h.node.call("fixture/release", json!({})).await;
    let id = start.await.unwrap().unwrap();
    assert_eq!(
        h.f.stored().await.acp_session_id.as_deref(),
        Some(id.as_str())
    );
    assert_eq!(h.aliases(0).await.len(), 1);
    h.probe.pause.release();
    assert!(old_call
        .await
        .to_string()
        .contains("original completed value"));
    assert_eq!(h.f.writes().await, 1);
    h.origin.retire();
    // The borrowed original response future is complete before fixture teardown.
}

#[tokio::test]
async fn malformed_unsupported_and_missing_receipts_preserve_session_without_registration() {
    for mode in ["unsupported", "malformed", "missing-receipt"] {
        let h = Harness::new("3.0", true).await;
        h.node
            .call("fixture/capability", json!({"mode":mode}))
            .await;
        let id = h.start().await;
        assert_eq!(
            h.f.stored().await.acp_session_id.as_deref(),
            Some(id.as_str())
        );
        assert_eq!(h.f.writes().await, 1);
        let inspect = h.node.call("fixture/inspect", json!({})).await;
        assert_eq!(count_requests(&inspect, "session/new"), 1);
        assert_eq!(count_requests(&inspect, METHOD), 0, "mode {mode}");
        assert!(h.origin.state.lock().unwrap().endpoint.is_none());
        assert!(h
            .mcp(0, "workspace-mcp", "ordinary unavailable extension")
            .await
            .to_string()
            .contains("ordinary unavailable extension"));
        assert!(h
            .probe
            .observations
            .lock()
            .unwrap()
            .iter()
            .all(|p| *p == (false, false)));
        h.origin.retire();
        h.node.finish().await;
    }
}

#[tokio::test]
async fn pending_request_queued_before_permit_never_adopts_new_endpoint_authority() {
    let h = Harness::new("3.0", true).await;
    h.node.call("fixture/next", json!({"hold":true})).await;
    let start = start_task(&h);
    h.node.call("fixture/entered", json!({})).await;
    h.probe.block_pending.store(true, Ordering::SeqCst);
    let original_captures = h.probe.pending_captured.load(Ordering::SeqCst);
    let mut requests = Vec::new();
    // One actual TCP connection has sixteen permits. Its seventeenth capture
    // is observed synchronously by a delegating observer before the permit wait.
    for i in 0..17 {
        let connection = h.node.connection.clone();
        requests.push(tokio::spawn(async move {
            connection
                .request_timeout(
                    "fixture/call",
                    json!({"name":"workspace-mcp","code":format!("return 'queued-{i}'")}),
                    fixture_wait(),
                )
                .await
                .unwrap()
        }));
    }
    for _ in 0..16 {
        h.probe.pending.wait_reached().await;
    }
    wait_count(
        &h.probe.pending_captured,
        &h.probe.pending_changed,
        original_captures + 17,
    )
    .await;
    assert_eq!(h.probe.pending.arrivals(), 16);
    h.node.call("fixture/release", json!({})).await;
    start.await.unwrap().unwrap();
    let alias = h.aliases(0).await.pop().unwrap();
    h.probe.observations.lock().unwrap().clear();
    h.probe.reads.lock().unwrap().clear();
    h.mcp(0, &alias, "new source").await;
    assert!(h
        .probe
        .observations
        .lock()
        .unwrap()
        .iter()
        .all(|p| *p == (true, true)));
    assert!(h.probe.reads.lock().unwrap().iter().all(|p| p.read.is_ok()));
    h.probe.observations.lock().unwrap().clear();
    h.probe.reads.lock().unwrap().clear();
    h.probe.block_pending.store(false, Ordering::SeqCst);
    for _ in 0..16 {
        h.probe.pending.release();
    }
    for request in requests {
        assert!(request.await.unwrap().to_string().contains("queued-"));
    }
    let observations = h.probe.observations.lock().unwrap().clone();
    assert!(!observations.is_empty());
    assert!(observations.iter().all(|p| *p == (false, false)));
    assert!(h
        .probe
        .reads
        .lock()
        .unwrap()
        .iter()
        .all(|p| matches!(p.read, Err(AdmissionError::Unavailable))));
    assert_eq!(h.f.writes().await, 1);
    h.origin.retire();
    h.node.finish().await;
}

#[tokio::test]
async fn late_registration_on_replaced_handle_leaves_new_connection_and_owner_intact() {
    for old_first in [true, false] {
        let h = Harness::new("3.0", true).await;
        h.node.call("fixture/next", json!({"hold":true})).await;
        let old = start_task(&h);
        h.node.call("fixture/entered", json!({})).await;
        let old_id = h.f.stored().await.acp_session_id.unwrap();
        let old_capture = callback(&h.origin).unwrap().capture();
        let old_endpoint = h.origin.state.lock().unwrap().endpoint.clone().unwrap();
        let (node, origin) = h.replacement().await;
        assert!(!current(&old_capture, h.f.caller()).await);
        assert!(old_endpoint.bridge.lock().unwrap().is_none());
        node.call("fixture/next", json!({"hold":true})).await;
        h.f.manager
            .force_recreate
            .lock()
            .unwrap()
            .insert(h.f.row.id.clone());
        let fixture = h.f.clone();
        let cwd = node.scratch.path().to_path_buf();
        let mut new = tokio::spawn(async move {
            fixture
                .manager
                .start_session(
                    &fixture.row.id,
                    cwd,
                    intent_providers::provider_config("claude-code"),
                )
                .await
        });
        tokio::select! {
            result = &mut new => panic!("replacement ended before SDK registration: {result:?}"),
            _ = node.call("fixture/entered", json!({})) => {},
        }
        let fresh = callback(&origin).unwrap().capture();
        assert_eq!(old.await.unwrap().unwrap(), old_id);
        if old_first {
            h.node.call("fixture/release", json!({})).await;
            h.node.call("fixture/settled", json!({})).await;
        }
        node.call("fixture/release", json!({})).await;
        let new_id = new.await.unwrap().unwrap();
        if !old_first {
            h.node.call("fixture/release", json!({})).await;
            h.node.call("fixture/settled", json!({})).await;
        }
        assert_ne!(new_id, old_id);
        assert_eq!(
            h.f.stored().await.acp_session_id.as_deref(),
            Some(new_id.as_str())
        );
        assert_eq!(h.f.writes().await, 2);
        assert!(current(&fresh, h.f.caller()).await);
        assert!(h.aliases(0).await.is_empty());
        let names = node.call("fixture/names", json!({})).await;
        let name = names
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .find(|name| name.starts_with("intent-callback-"))
            .unwrap();
        h.probe.observations.lock().unwrap().clear();
        let response = node
            .call(
                "fixture/call",
                json!({"name":name,"code":"return 'new physical result'"}),
            )
            .await;
        assert!(response.to_string().contains("new physical result"));
        assert!(h
            .probe
            .observations
            .lock()
            .unwrap()
            .iter()
            .all(|p| *p == (true, true)));
        for peer in [&h.node, &node] {
            let inspect = peer.call("fixture/inspect", json!({})).await;
            assert_eq!(count_requests(&inspect, "session/new"), 1);
            assert_eq!(count_requests(&inspect, METHOD), 1);
        }
        origin.retire();
        node.finish().await;
        h.node.finish().await;
    }
}

async fn metadata_delivery_ordering(replace_handle: bool, install_before_old: bool) {
    use crate::repository_admission::lifecycle::physical_owner::RepositoryCreationIntent;
    let h = Harness::new("3.0", true).await;
    let store = &h.f.manager.services.store;
    store
        .set_agent_effort_levels(
            &h.f.row.workspace_id,
            &h.f.row.id,
            Some(&["previous".into()]),
            "2026-09-28T00:00:00Z",
        )
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE observed_model_metadata (id TEXT)",
        "CREATE TABLE observed_effort_metadata (id TEXT)",
        "CREATE TRIGGER pause_model_metadata AFTER UPDATE OF resolved_model ON agent_session BEGIN INSERT INTO observed_model_metadata VALUES (NEW.id); END",
        "CREATE TRIGGER pause_effort_metadata AFTER UPDATE OF effort_levels ON agent_session BEGIN INSERT INTO observed_effort_metadata VALUES (NEW.id); END",
    ] { sqlx::query(sql).execute(store.write_pool()).await.unwrap(); }
    let (model_entered, model_wait) = tokio::sync::oneshot::channel();
    let (model_release, model_resume) = std::sync::mpsc::channel();
    let (effort_entered, effort_wait) = tokio::sync::oneshot::channel();
    let (effort_release, effort_resume) = std::sync::mpsc::channel();
    let mut model_pause = Some((model_entered, model_resume));
    let mut effort_pause = Some((effort_entered, effort_resume));
    let mut writer = store.write_pool().acquire().await.unwrap();
    writer
        .lock_handle()
        .await
        .unwrap()
        .set_update_hook(move |change| {
            let gate = match change.table {
                "observed_model_metadata" => model_pause.take(),
                "observed_effort_metadata" => effort_pause.take(),
                _ => None,
            };
            if let Some((entered, resume)) = gate {
                let _ = entered.send(());
                let _ = resume.recv_timeout(fixture_wait());
            }
        });
    drop(writer);
    let original = start_task(&h);
    tokio::time::timeout(fixture_wait(), model_wait)
        .await
        .unwrap()
        .unwrap();
    let old_id = h.f.stored().await.acp_session_id.unwrap();
    assert!(
        callback(&h.origin).is_none(),
        "consumed owner remains inside finish metadata await"
    );
    let replacement = if replace_handle {
        Some(h.replacement().await)
    } else {
        None
    };
    let (peer, origin) = replacement
        .as_ref()
        .map_or((&h.node, &h.origin), |(node, origin)| (node, origin));
    let client = intent_acp::handshake::handshake_with_callbacks(
        peer.connection.clone(),
        intent_providers::provider_config("claude-code"),
        CallbackOffer::V1,
    )
    .await
    .unwrap()
    .callbacks
    .unwrap();
    let servers = h.f.manager.handles.lock().unwrap()[&h.f.row.id]
        .session_mcp_servers
        .clone();
    let (creator, attempt) = origin
        .begin_session(RepositoryCreationIntent::Replace {
            expected: Some(old_id.clone()),
        })
        .unwrap();
    let (producer_done, produced) = tokio::sync::oneshot::channel();
    let mut initializing = Box::pin(creator.initialize_compatible(|| async {
        let response = client
            .new_session(peer.scratch.path(), servers, None)
            .await?;
        producer_done.send(()).unwrap();
        Ok::<_, intent_acp::AcpError>((response.response.session_id.0.to_string(), response))
    }));
    tokio::select! {
        biased;
        result = &mut initializing => panic!("Store writer still held: {:?}", result.result),
        produced = produced => produced.unwrap(),
    }
    model_release.send(()).unwrap();
    let result = initializing.await;
    let response = result.producer.unwrap();
    let new_id = response.response.session_id.0.to_string();
    assert_eq!(
        crate::agent_session::compatibility_session_id(result.result.unwrap()),
        new_id
    );
    let owner = result.owner.unwrap();
    let captured = owner.callback().capture();
    let outcome = crate::agent_session::RepositorySessionOutcome {
        response: new_id.clone(),
        owner: Ok(owner),
        query: response.query,
    };
    let mut later = Some((attempt, outcome));
    if install_before_old {
        let (attempt, outcome) = later.take().unwrap();
        let (id, delivery) = origin.accept_session(attempt, &h.node.connection, outcome);
        assert_eq!(id, new_id);
        assert!(delivery.is_some());
        deliver_optional(delivery).await;
    }
    tokio::time::timeout(fixture_wait(), effort_wait)
        .await
        .unwrap()
        .unwrap();
    assert!(current(&captured, h.f.caller()).await);
    effort_release.send(()).unwrap();
    assert_eq!(original.await.unwrap().unwrap(), old_id);
    if let Some((attempt, outcome)) = later {
        assert!(
            callback(origin).is_none(),
            "old completion must not install before its successor"
        );
        let (id, delivery) = origin.accept_session(attempt, &h.node.connection, outcome);
        assert_eq!(id, new_id);
        deliver_optional(delivery).await;
    }
    assert!(current(&captured, h.f.caller()).await);
    assert_eq!(
        h.f.stored().await.acp_session_id.as_deref(),
        Some(new_id.as_str())
    );
    assert_eq!(h.f.writes().await, 2);
    let inspect = h.node.call("fixture/inspect", json!({})).await;
    let (new_calls, registrations) = if let Some((node, _)) = &replacement {
        let second = node.call("fixture/inspect", json!({})).await;
        (
            count_requests(&inspect, "session/new") + count_requests(&second, "session/new"),
            count_requests(&inspect, METHOD) + count_requests(&second, METHOD),
        )
    } else {
        (
            count_requests(&inspect, "session/new"),
            count_requests(&inspect, METHOD),
        )
    };
    assert_eq!(new_calls, 2);
    assert_eq!(
        registrations, 1,
        "obsolete receipt never reaches the custom dispatcher"
    );
    let query = usize::from(!replace_handle);
    let names = peer.call("fixture/names", json!({"query":query})).await;
    let alias = names
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .find(|name| name.starts_with("intent-callback-"))
        .unwrap();
    h.probe.observations.lock().unwrap().clear();
    peer.call(
        "fixture/call",
        json!({"query":query,"name":alias,"code":"return 'latest metadata owner'"}),
    )
    .await;
    assert!(h
        .probe
        .observations
        .lock()
        .unwrap()
        .iter()
        .all(|p| *p == (true, true)));
    let mut writer = store.write_pool().acquire().await.unwrap();
    writer.lock_handle().await.unwrap().remove_update_hook();
    drop(writer);
    origin.retire();
    if let Some((node, _)) = replacement {
        node.finish().await;
    }
    h.node.finish().await;
}

#[tokio::test]
async fn metadata_await_keeps_original_query_and_rejects_old_delivery_in_both_install_orders() {
    for replace_handle in [false, true] {
        for install_before_old in [false, true] {
            metadata_delivery_ordering(replace_handle, install_before_old).await;
        }
    }
}

fn tool_update(id: &str, title: &str) -> Value {
    json!({"sessionUpdate":"tool_call","toolCallId":id,"title":title,"status":"completed",
        "rawInput":{"code":"return 1"},"rawOutput":{"originalResult":id}})
}

async fn transcript_tools(h: &Harness) -> Vec<Value> {
    h.f.manager
        .services
        .store
        .get_agent_messages(&h.f.row.id, None)
        .await
        .unwrap()
        .into_iter()
        .flat_map(|m| m.content.as_array().unwrap().clone())
        .filter(|b| b["type"] == "tool_use")
        .collect()
}

#[tokio::test]
async fn prompt_transcript_uses_only_original_connection_exact_routes_and_preserves_result_names() {
    let h = Harness::new("3.0", true).await;
    let id = h.start().await;
    let alias = h.aliases(0).await.pop().unwrap();
    let title = format!("mcp__{alias}__workspace_api");
    let foreign = "mcp__foreign__workspace_api";
    let nested = format!("{title}__nested");
    h.node.call("fixture/prompt-notes",json!({"notes":[
        {"sessionUpdate":"tool_call","toolCallId":"known","title":title,"status":"in_progress","rawInput":{"code":"return 1"}},
        {"sessionUpdate":"tool_call_update","toolCallId":"known","status":"completed","rawOutput":{"originalResult":"known"}},
        tool_update("foreign",foreign), tool_update("nested",&nested),
    ]})).await;
    {
        let mut notes = h.node.notes.lock().await;
        while notes.try_recv().is_ok() {}
        h.f.manager
            .services
            .run_prompt_turn_captured(
                &crate::agent_manager::runtime::ConnectionRuntime(&h.node.connection),
                &mut notes,
                &h.f.row.id,
                &h.f.row.workspace_id,
                &id,
                crate::provider_images::PreparedPrompt::new(vec![serde_json::from_value(
                    json!({"type":"text","text":"local scripted output"}),
                )
                .unwrap()])
                .await
                .unwrap(),
                None,
                Some(crate::agent_session::LocalPromptInput {
                    connection: &h.node.connection,
                    captured: None,
                    required: None,
                }),
                false,
            )
            .await
            .unwrap();
    }
    let tools = transcript_tools(&h).await;
    assert_eq!(tools.len(), 3);
    let known = tools.iter().find(|b| b["toolCallId"] == "known").unwrap();
    assert_eq!(known["name"], "workspace_api");
    assert_eq!(known["input"]["_acpTitle"], title);
    assert_eq!(
        tools.iter().find(|b| b["toolCallId"] == "foreign").unwrap()["name"],
        "foreign_workspace_api"
    );
    assert_eq!(
        tools.iter().find(|b| b["toolCallId"] == "nested").unwrap()["name"],
        format!("{alias}_workspace_api__nested")
    );
    let messages =
        h.f.manager
            .services
            .store
            .get_agent_messages(&h.f.row.id, None)
            .await
            .unwrap();
    assert!(messages
        .iter()
        .any(|m| m.content.to_string().contains("originalResult")));
    // The same literal alias arriving on another actual ACP connection has no registration.
    let other = NodePeer::new();
    other
        .call(
            "fixture/prompt-notes",
            json!({"notes":[tool_update("other-connection",&title)]}),
        )
        .await;
    {
        let mut notes = other.notes.lock().await;
        h.f.manager
            .services
            .run_prompt_turn_captured(
                &crate::agent_manager::runtime::ConnectionRuntime(&other.connection),
                &mut notes,
                &h.f.row.id,
                &h.f.row.workspace_id,
                &id,
                crate::provider_images::PreparedPrompt::new(vec![serde_json::from_value(
                    json!({"type":"text","text":"foreign connection"}),
                )
                .unwrap()])
                .await
                .unwrap(),
                None,
                Some(crate::agent_session::LocalPromptInput {
                    connection: &other.connection,
                    captured: None,
                    required: None,
                }),
                false,
            )
            .await
            .unwrap();
    }
    let tools = transcript_tools(&h).await;
    assert_eq!(
        tools
            .iter()
            .find(|b| b["toolCallId"] == "other-connection")
            .unwrap()["name"],
        format!("{alias}_workspace_api")
    );
    assert_eq!(h.f.writes().await, 1);
    h.origin.retire();
    other.finish().await;
    h.node.finish().await;
}

#[tokio::test]
async fn idle_wake_and_zero_settle_transcripts_keep_captured_connection_routes() {
    let h = Harness::new("3.0", true).await;
    let id = h.start().await;
    let alias = h.aliases(0).await.pop().unwrap();
    let title = format!("mcp__{alias}__workspace_api");
    {
        let mut notes = h.node.notes.lock().await;
        while notes.try_recv().is_ok() {}
    }
    h.node
        .call(
            "fixture/note",
            json!({"sessionId":id,"update":tool_update("wake",&title)}),
        )
        .await;
    assert!(
        h.f.manager
            .wake_listener_tick(&h.f.row.id, &h.f.row.workspace_id)
            .await
    );
    tokio::time::timeout(fixture_wait(), async {
        loop {
            if !h.f.manager.is_busy(&h.f.row.id) && !transcript_tools(&h).await.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(transcript_tools(&h).await[0]["name"], "workspace_api");
    // Drive the same zero-settle path used by a wake tick which loses its busy
    // claim, with a later notification already buffered for the prompt owner.
    h.node
        .call(
            "fixture/note",
            json!({"sessionId":id,"update":tool_update("zero",&title)}),
        )
        .await;
    h.node.call("fixture/note",json!({"sessionId":id,"update":tool_update("left-buffered","mcp__user__workspace_api")})).await;
    let (notes, routes) = {
        let handles = h.f.manager.handles.lock().unwrap();
        let original = &handles[&h.f.row.id];
        (
            original.execution.runtime.notifications(),
            original
                .execution
                .connection()
                .unwrap()
                .callback_tool_routes(),
        )
    };
    {
        let mut notes = notes.lock().await;
        let first = notes.try_recv().unwrap();
        h.f.manager
            .services
            .run_harness_wake_turn_with_routes(
                &mut notes,
                first,
                &h.f.row.id,
                &h.f.row.workspace_id,
                Duration::ZERO,
                routes,
            )
            .await;
        assert_eq!(
            notes.try_recv().unwrap().params["update"]["toolCallId"],
            "left-buffered"
        );
    }
    let tools = transcript_tools(&h).await;
    assert_eq!(tools.len(), 2);
    assert!(tools.iter().all(|b| b["name"] == "workspace_api"));
    assert!(current(&callback(&h.origin).unwrap().capture(), h.f.caller()).await);
    h.origin.retire();
    h.node.finish().await;
}

#[tokio::test]
async fn actual_endpoint_keeps_original_scope_from_operation_cleanup_into_optional_preparation() {
    let h = Harness::with_prepare_probe("3.0", true, true).await;
    h.start().await;
    let alias = h.aliases(0).await.pop().unwrap();
    for (operation, expected) in [
        ("operation-cleanup", true),
        ("operation-retire", false),
        ("operation-cleanup", true),
    ] {
        h.probe.phases.lock().unwrap().clear();
        h.probe.retire_operation.store(!expected, Ordering::SeqCst);
        let response = h
            .node
            .call(
                "fixture/call",
                json!({"name":alias,
            "code":"await ws.git.listRoots(); return 'completed-original-operation'"}),
            )
            .await;
        assert!(
            response
                .to_string()
                .contains("completed-original-operation"),
            "{response}"
        );
        let phases = h.probe.phases.lock().unwrap().clone();
        assert!(
            phases
                .iter()
                .any(|(p, live, retained)| p == operation && *live && *retained),
            "{phases:?}"
        );
        assert!(
            phases
                .iter()
                .any(|(p, live, retained)| p == "optional-preparation"
                    && *live == expected
                    && *retained == expected),
            "{phases:?}"
        );
        // A denied request remains denied into preparation even though the
        // physical owner is still live and the next request may capture it.
        assert!(current(&callback(&h.origin).unwrap().capture(), h.f.caller()).await);
    }
    assert_eq!(h.f.writes().await, 1);
    h.origin.retire();
    h.node.finish().await;
}

#[tokio::test]
async fn hard_stop_joins_real_source_dispatch_before_dropping_confirmed_bridge() {
    let h = Harness::new("3.0", true).await;
    h.start().await;
    let captured = callback(&h.origin).unwrap().capture();
    let leaf = intent_core::with_caller(h.f.caller(), async {
        captured.source_lifetime().unwrap().retirement()
    })
    .await;
    // This existing injected permission fixture tests only retirement ordering;
    // it does not claim native credential or read authority from the endpoint.
    let (_stage, fence) = super::super::tests::held_stage_fence(&h.f, leaf).await;
    let (entered, inside) = std::sync::mpsc::channel();
    let (release, hold) = std::sync::mpsc::channel();
    let dispatch = std::thread::spawn(move || {
        fence.dispatch(&mut move || {
            entered.send(()).unwrap();
            hold.recv().unwrap();
            Ok(())
        })
    });
    inside.recv_timeout(fixture_wait()).unwrap();
    let endpoint = h.origin.state.lock().unwrap().endpoint.clone().unwrap();
    let fixture = h.f.clone();
    let runtime = tokio::runtime::Handle::current();
    let stopping =
        std::thread::spawn(move || runtime.block_on(fixture.manager.stop(&fixture.row.id)));
    tokio::time::timeout(fixture_wait(), async {
        loop {
            if h.origin.state.lock().unwrap().retired {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        endpoint.bridge.lock().unwrap().is_some(),
        "bridge must outlive the original dispatch drain"
    );
    assert!(
        h.f.manager.handles.try_lock().is_ok(),
        "no handles mutex during retirement drain"
    );
    assert!(!stopping.is_finished());
    release.send(()).unwrap();
    assert_eq!(dispatch.join().unwrap(), Ok(()));
    // The current-thread runtime must keep polling the Store work of stop.
    let stopped = tokio::task::spawn_blocking(move || stopping.join().unwrap())
        .await
        .unwrap();
    assert!(stopped);
    assert!(endpoint.bridge.lock().unwrap().is_none());
    assert!(!current(&captured, h.f.caller()).await);
    h.node.finish().await;
}

#[intent_test_macros::daemon_test]
async fn blueprint_retains_the_same_typed_services_allocation_after_original_install() {
    let f = Fixture::new().await;
    let original = Arc::new(f.manager.services.clone());
    let weak = Arc::downgrade(&original);
    let origin = RepositoryOrigin::allocate(&original, &f.row).await;
    let directory = original.repository_connection_directory();
    let observer = (*original.repository_lifecycle_registry).clone();
    // Capture cannot await either shared gate and must retain this very Arc.
    let credential = original.gitlab_credential_gate.lock().await;
    let read_owner = original
        .worktree_locks
        .with_lock(f.dir.path(), || async {
            RepositoryReadOwner::capture(original.clone())
        })
        .await;
    assert!(read_owner.is_ok());
    drop(credential);
    let api: Arc<dyn WorkspaceApi> = original.clone();
    let same_api: Arc<dyn WorkspaceApi> = original.clone();
    assert!(Arc::ptr_eq(&api, &same_api));
    drop(same_api);
    let workspace = f.row.workspace_id.clone();
    let blueprint = ServerBlueprint::new(read_owner, move || {
        WorkspaceMcpServer::new(api.clone(), workspace.clone())
    });
    let clone = blueprint.clone();
    drop(original);
    drop(blueprint);
    let retained = weak.upgrade().unwrap();
    assert!(Arc::ptr_eq(
        &directory,
        &retained.repository_connection_directory()
    ));
    assert!(Arc::ptr_eq(
        &observer,
        &retained.repository_lifecycle_registry
    ));
    assert!(retained
        .store()
        .shares_repository_lifecycle_domain(f.manager.services.store()));
    // Actual ordinary Services output still uses the same erased allocation.
    let response = clone
        .server()
        .handle_message(&json!({
            "jsonrpc":"2.0", "id":1, "method":"tools/call",
            "params":{"name":"workspace_api","arguments":{"code":"return 'original services body'","summary":"original Services allocation control"}}
        }))
        .await
        .unwrap();
    assert!(
        response.to_string().contains("original services body"),
        "{response}"
    );
    let anchor_only = clone.read_owner.clone();
    drop(retained);
    drop(clone);
    assert!(
        weak.upgrade().is_some(),
        "the retained result owns the same Arc"
    );
    drop(anchor_only);
    assert!(weak.upgrade().is_none());
    origin.retire();
}

#[tokio::test]
async fn confirmed_endpoint_retains_one_read_scope_through_preparation_and_retires_escaped_handles()
{
    let h = Harness::with_prepare_probe("3.0", true, true).await;
    let id = h.start().await;
    let alias = h.aliases(0).await.pop().unwrap();
    h.probe.reads.lock().unwrap().clear();
    h.probe.hold.store(true, Ordering::SeqCst);
    let held = h.mcp(0, &alias, "held ordinary result");
    tokio::pin!(held);
    tokio::select! {
        result = &mut held => panic!("ordinary settings barrier bypassed: {result}"),
        () = h.probe.pause.wait_reached() => {},
    }
    let held_observations = std::mem::take(&mut *h.probe.reads.lock().unwrap());
    let held_read = held_observations[0].read.as_ref().unwrap().clone();
    let completed = h
        .node
        .call(
            "fixture/call",
            json!({
                "name":alias,
                "code":"await ws.git.listRoots(); return 'completed same scope'"
            }),
        )
        .await;
    assert!(completed.to_string().contains("completed same scope"));
    let completed_observations = std::mem::take(&mut *h.probe.reads.lock().unwrap());
    assert!(completed_observations
        .iter()
        .any(|p| p.phase == "operation-cleanup"));
    assert!(completed_observations
        .iter()
        .any(|p| p.phase == "optional-preparation"));
    let completed_read = completed_observations[0].read.as_ref().unwrap().clone();
    assert!(!Arc::ptr_eq(&held_read, &completed_read));
    intent_core::with_caller(h.f.caller(), async {
        assert!(held_read.check_current().is_ok(), "sibling remains live");
        for observation in &completed_observations {
            let read = observation.read.as_ref().unwrap();
            assert!(
                Arc::ptr_eq(&completed_read, read),
                "one physical request through preparation"
            );
            assert_eq!(read.check_current(), Err(AdmissionError::Retired));
            let source = observation.source.as_ref().unwrap();
            assert_eq!(
                source.retirement().check_current(),
                Err(AdmissionError::Retired)
            );
            assert!(matches!(
                source.subscribe(
                    h.f.manager.services.store(),
                    &h.f.caller(),
                    &[RepositoryLifecycleKey::Database]
                ),
                Err(AdmissionError::Retired)
            ));
        }
    })
    .await;
    h.probe.pause.release();
    assert!(held.await.to_string().contains("held ordinary result"));
    intent_core::with_caller(h.f.caller(), async {
        assert_eq!(held_read.check_current(), Err(AdmissionError::Retired));
    })
    .await;
    h.probe.reads.lock().unwrap().clear();
    assert!(h
        .mcp(0, &alias, "fresh ordinary result")
        .await
        .to_string()
        .contains("fresh ordinary result"));
    let fresh = std::mem::take(&mut *h.probe.reads.lock().unwrap());
    assert!(fresh.iter().all(|p| p.read.is_ok()));
    assert!(!Arc::ptr_eq(
        &completed_read,
        fresh[0].read.as_ref().unwrap()
    ));
    assert!(current(&callback(&h.origin).unwrap().capture(), h.f.caller()).await);
    assert_eq!(
        h.f.stored().await.acp_session_id.as_deref(),
        Some(id.as_str())
    );
    assert_eq!(h.f.writes().await, 1);
    let inspect = h.node.call("fixture/inspect", json!({})).await;
    assert_eq!(count_requests(&inspect, "session/new"), 1);
    assert_eq!(count_requests(&inspect, METHOD), 1);
    h.origin.retire();
}

#[tokio::test]
async fn failed_original_anchor_never_upgrades_while_confirmed_and_pending_results_survive() {
    let h = Harness::with_anchor("3.0", true, true, true).await;
    assert!(matches!(
        h.origin
            .state
            .lock()
            .unwrap()
            .blueprint
            .as_ref()
            .unwrap()
            .server
            .read_owner,
        Err(AdmissionError::Unavailable)
    ));
    // The real original installation is now available, but the saved failure
    // is immutable. This control must never become a retry in the blueprint.
    assert!(RepositoryReadOwner::capture(Arc::new(h.f.manager.services.clone())).is_ok());
    let id = h.start().await;
    let alias = h.aliases(0).await.pop().unwrap();
    for (name, source) in [
        (&alias[..], true),
        ("workspace-mcp", false),
        ("user-kept", false),
    ] {
        h.probe.reads.lock().unwrap().clear();
        h.probe.observations.lock().unwrap().clear();
        let result = h.mcp(0, name, "completed without read anchor").await;
        assert!(result.to_string().contains("completed without read anchor"));
        let observations = h.probe.reads.lock().unwrap();
        assert!(!observations.is_empty());
        assert!(observations
            .iter()
            .all(|p| matches!(p.read, Err(AdmissionError::Unavailable))));
        assert!(h
            .probe
            .observations
            .lock()
            .unwrap()
            .iter()
            .all(|p| *p == (source, source)));
    }
    assert_eq!(
        h.f.stored().await.acp_session_id.as_deref(),
        Some(id.as_str())
    );
    assert_eq!(h.f.writes().await, 1);
    let inspect = h.node.call("fixture/inspect", json!({})).await;
    assert_eq!(count_requests(&inspect, "session/new"), 1);
    assert_eq!(count_requests(&inspect, METHOD), 1);
    h.origin.retire();
    h.node.finish().await;
}

// Combined fixture: the manager creates the only physical owner, and the exact
// typed Services allocation supplies both the read anchor and WorkspaceApi.
// Only the native SDK child and local HTTP response producer are scripted.
use intent_acp::mcp_server::private_results::{
    McpHostCall, McpPrivateAdmission, McpPrivateBoundary, McpPrivateBoundaryKind as Boundary,
    McpPrivateHostScope, McpPrivatePolicy, McpReadEvidence, PreparedMcpTransfer,
};
use intent_acp::mcp_server::request_context::McpContextFuture;

/// The test's view of the actual original scopes while they are blocked.
struct ScopePause(PausePoint);

impl Default for ScopePause {
    fn default() -> Self {
        Self(PausePoint::unshared("blocked original scope"))
    }
}

#[derive(Default)]
struct NativeControl {
    hold: Mutex<Option<(Boundary, bool, Arc<PausePoint>)>>,
    events: Mutex<Vec<(Boundary, usize)>>,
    reads: Mutex<Vec<ReadObservation>>,
    records: Mutex<Vec<Arc<crate::repository_read_source::ReadRecord>>>,
    foreign: Mutex<Vec<Arc<crate::repository_read_source::ReadRecord>>>,
    captures: AtomicUsize,
    optional_captures: AtomicUsize,
    optional_events: Mutex<Vec<(Boundary, usize)>>,
    changed: Notify,
    blocked: AtomicBool,
    scopes: ScopePause,
    completed_body: Mutex<Option<Arc<PausePoint>>>,
    budget_hosts: Option<Arc<BudgetHosts>>,
}

// Only the two finite acquisition-budget controls enable these passive counters.
// Host indices count actual original scopes, not an inferred JavaScript wait site.
#[derive(Default)]
struct BudgetHosts {
    started: AtomicUsize,
    returned: AtomicUsize,
    admission: Mutex<Option<(Boundary, &'static str)>>,
}

struct BudgetHostScope {
    original: Box<dyn McpPrivateHostScope>,
    observed: Arc<BudgetHosts>,
}

impl McpPrivateHostScope for BudgetHostScope {
    fn scope<'a>(&'a self, body: McpContextFuture<'a>) -> McpContextFuture<'a> {
        self.original.scope(Box::pin(async move {
            self.observed.started.fetch_add(1, Ordering::SeqCst);
            body.await;
            self.observed.returned.fetch_add(1, Ordering::SeqCst);
        }))
    }
}

struct BudgetRequestTrace<'a> {
    control: &'a NativeControl,
    subcase: &'static str,
    count: usize,
    started: std::time::Instant,
    returned: bool,
}

impl<'a> BudgetRequestTrace<'a> {
    fn new(control: &'a NativeControl, subcase: &'static str, count: usize) -> Self {
        eprintln!(
            "budget-request begin subcase={subcase} iterations={count} fixture_wait_ms={}",
            fixture_wait().as_millis()
        );
        Self {
            control,
            subcase,
            count,
            started: std::time::Instant::now(),
            returned: false,
        }
    }
}

impl Drop for BudgetRequestTrace<'_> {
    fn drop(&mut self) {
        let hosts = self.control.budget_hosts.as_ref().unwrap();
        let events = self.control.events.lock().unwrap();
        let tail = &events[events.len().saturating_sub(6)..];
        eprintln!("budget-request end subcase={} iterations={} elapsed_ms={} returned={} unwinding={} host_scopes_started={} host_scopes_returned={} boundary_count={} last_boundaries={tail:?} last_admission={:?}", self.subcase, self.count, self.started.elapsed().as_millis(), self.returned, std::thread::panicking(), hosts.started.load(Ordering::SeqCst), hosts.returned.load(Ordering::SeqCst), events.len(), *hosts.admission.lock().unwrap());
    }
}

impl NativeControl {
    fn at(&self, boundary: Boundary, after: bool) -> Arc<PausePoint> {
        let gate = PausePoint::new("native hold");
        assert!(self
            .hold
            .lock()
            .unwrap()
            .replace((boundary, after, gate.clone()))
            .is_none());
        gate
    }

    fn wrap(self: &Arc<Self>, original: Arc<dyn McpRequestContext>) -> Arc<dyn McpRequestContext> {
        Arc::new(NativeContext {
            original,
            control: self.clone(),
        })
    }
}

struct NativeContext {
    original: Arc<dyn McpRequestContext>,
    control: Arc<NativeControl>,
}

struct NativeScope {
    original: Arc<dyn McpRequestScope>,
    control: Arc<NativeControl>,
}

struct NativePolicy {
    original: Arc<dyn McpPrivatePolicy>,
    control: Arc<NativeControl>,
}

impl McpRequestContext for NativeContext {
    fn capture(&self) -> Arc<dyn McpRequestScope> {
        let original = self.original.capture();
        self.control.captures.fetch_add(1, Ordering::SeqCst);
        self.control.changed.notify_waiters();
        Arc::new(NativeScope {
            original,
            control: self.control.clone(),
        })
    }
}

impl McpRequestScope for NativeScope {
    fn scope<'a>(&'a self, body: McpContextFuture<'a>) -> McpContextFuture<'a> {
        self.original.scope(Box::pin(async move {
            self.control.reads.lock().unwrap().push(ReadObservation {
                phase: "actual original scope".into(),
                read: current_read_request(),
                source: current_source_lifetime().ok(),
            });
            if self.control.blocked.load(Ordering::SeqCst) {
                self.control.scopes.0.pause().await;
            }
            body.await;
            let held = self.control.completed_body.lock().unwrap().take();
            if let Some(held) = held {
                held.pause().await;
            }
        }))
    }

    fn private_result_policy(&self) -> Option<Arc<dyn McpPrivatePolicy>> {
        self.original.private_result_policy().map(|original| {
            Arc::new(NativePolicy {
                original,
                control: self.control.clone(),
            }) as Arc<dyn McpPrivatePolicy>
        })
    }
}

impl McpPrivatePolicy for NativePolicy {
    fn capture_optional_context(
        &self,
    ) -> Option<Box<dyn intent_acp::mcp_server::private_results::McpOptionalContextScope>> {
        let scope = self.original.capture_optional_context();
        if scope.is_some() {
            self.control
                .optional_captures
                .fetch_add(1, Ordering::SeqCst);
        }
        scope
    }

    fn admit_optional<'a>(
        &'a self,
        boundary: &'a McpPrivateBoundary,
        sealed: intent_acp::mcp_server::private_results::McpSealedReads<'a>,
        evidence: &'a intent_acp::mcp_server::private_results::McpOptionalEvidence,
        packet: intent_acp::mcp_server::private_results::PreparedMcpVariants<'a>,
    ) -> BoxFuture<'a, McpPrivateAdmission> {
        Box::pin(async move {
            self.control
                .optional_events
                .lock()
                .unwrap()
                .push((boundary.kind(), sealed.records().len()));
            self.control
                .events
                .lock()
                .unwrap()
                .push((boundary.kind(), sealed.records().len()));
            let retained =
                crate::repository_read_source::tests::retain_and_check_records(sealed.records())
                    .await;
            *self.control.records.lock().unwrap() = retained;
            let hold = {
                let mut held = self.control.hold.lock().unwrap();
                if held
                    .as_ref()
                    .is_some_and(|(kind, _, _)| *kind == boundary.kind())
                {
                    held.take()
                } else {
                    None
                }
            };
            if let Some((_, false, gate)) = &hold {
                gate.pause().await;
            }
            // Delegate the same successful seal, optional evidence, boundary,
            // one-use packet and resulting receipt. No fixture authority.
            let actual = self
                .original
                .admit_optional(boundary, sealed, evidence, packet)
                .await;
            if let Some(observed) = &self.control.budget_hosts {
                let result = match &actual {
                    McpPrivateAdmission::Transferred(_) => "transferred",
                    McpPrivateAdmission::ConsumerClosed => "consumer-closed",
                    McpPrivateAdmission::ForeignBoundary => "foreign-boundary",
                    McpPrivateAdmission::Refused => "refused",
                };
                *observed.admission.lock().unwrap() = Some((boundary.kind(), result));
            }
            if let Some((_, true, gate)) = &hold {
                gate.pause().await;
            }
            actual
        })
    }

    fn capture_host(&self, call: McpHostCall) -> Box<dyn McpPrivateHostScope> {
        let original = self.original.capture_host(call);
        match &self.control.budget_hosts {
            Some(observed) => Box::new(BudgetHostScope {
                original,
                observed: observed.clone(),
            }),
            None => original,
        }
    }

    fn admit<'a>(
        &'a self,
        boundary: &'a McpPrivateBoundary,
        records: &'a [McpReadEvidence],
        packet: PreparedMcpTransfer<'a>,
    ) -> BoxFuture<'a, McpPrivateAdmission> {
        Box::pin(async move {
            self.control
                .events
                .lock()
                .unwrap()
                .push((boundary.kind(), records.len()));
            let retained =
                crate::repository_read_source::tests::retain_and_check_records(records).await;
            let foreign = self.control.foreign.lock().unwrap().clone();
            if !foreign.is_empty() {
                crate::repository_read_source::tests::refuse_foreign_record_set(
                    &retained, &foreign,
                )
                .await;
            }
            *self.control.records.lock().unwrap() = retained;
            let hold = {
                let mut held = self.control.hold.lock().unwrap();
                if held
                    .as_ref()
                    .is_some_and(|(kind, _, _)| *kind == boundary.kind())
                {
                    held.take()
                } else {
                    None
                }
            };
            if let Some((_, false, gate)) = &hold {
                gate.pause().await;
            }
            let actual = self.original.admit(boundary, records, packet).await;
            if let Some(observed) = &self.control.budget_hosts {
                let result = match &actual {
                    McpPrivateAdmission::Transferred(_) => "transferred",
                    McpPrivateAdmission::ConsumerClosed => "consumer-closed",
                    McpPrivateAdmission::ForeignBoundary => "foreign-boundary",
                    McpPrivateAdmission::Refused => "refused",
                };
                *observed.admission.lock().unwrap() = Some((boundary.kind(), result));
            }
            if let Some((_, true, gate)) = &hold {
                gate.pause().await;
            }
            actual
        })
    }
}

struct NativeHarness {
    f: Arc<Fixture>,
    original: Arc<crate::Services>,
    auth: crate::source_control_auth_ops::repository_owner::secret_reader::tests::Fixture,
    git: crate::repository_admission_source_tests::fixtures::Fixture,
    http: crate::repository_read_source::tests::ReadServer,
    node: NodePeer,
    origin: Arc<RepositoryOrigin>,
    user: McpBridge,
    /// The facts budget of every live context this harness binds: it runs out
    /// only when a test calls `expire`, so asserting facts never races the clock.
    facts_deadline: FactsDeadline,
}

/// The `workspace_api` budget of the confirmed server `origin` actually serves.
fn served_budget(origin: &RepositoryOrigin) -> Duration {
    origin
        .state
        .lock()
        .unwrap()
        .endpoint
        .as_ref()
        .expect("a delivered callback endpoint")
        .served_workspace_api_timeout
        .lock()
        .unwrap()
        .expect("the endpoint served a confirmed server")
}

/// One 63/64 acquisition-budget control script over the fixture peer's
/// `fixture/call`, guarded by the shared quota script budget.
async fn quota_fixture_call(
    subcase: &str,
    origin: &RepositoryOrigin,
    connection: Arc<Connection>,
    query: usize,
    name: &str,
    code: &str,
) -> Value {
    let params = json!({"query":query,"name":name,"code":code});
    quota_script::guard(subcase, served_budget(origin), async move {
        connection
            .request_timeout("fixture/call", params, quota_script::QUOTA_TRANSPORT_WAIT)
            .await
            .unwrap_or_else(|error| {
                panic!("fixture/call: {error}: {:?}", connection.recent_stderr())
            })
    })
    .await
}

impl NativeHarness {
    async fn new(stamp: &str, opt_in: bool, failed_anchor: bool) -> Self {
        Self::observed(stamp, opt_in, failed_anchor, None, None).await
    }

    /// A harness for a 63/64 acquisition control: every server its blueprint
    /// builds carries the shared quota script budget; use [`Self::quota_call`].
    async fn quota(control: Option<Arc<NativeControl>>) -> Self {
        Self::build("3.0", true, false, control, None, true).await
    }

    async fn observed(
        stamp: &str,
        opt_in: bool,
        failed_anchor: bool,
        control: Option<Arc<NativeControl>>,
        pending_control: Option<Arc<NativeControl>>,
    ) -> Self {
        Self::build(
            stamp,
            opt_in,
            failed_anchor,
            control,
            pending_control,
            false,
        )
        .await
    }

    async fn build(
        stamp: &str,
        opt_in: bool,
        failed_anchor: bool,
        control: Option<Arc<NativeControl>>,
        pending_control: Option<Arc<NativeControl>>,
        quota: bool,
    ) -> Self {
        use crate::agent_manager::{AgentManager, BusEventSink};
        use crate::events::EventBus;

        let http = crate::repository_read_source::tests::ReadServer::new().await;
        let mut auth =
            crate::source_control_auth_ops::repository_owner::secret_reader::tests::Fixture::new(
                &http.fixture,
            )
            .await;
        let mut git = crate::repository_admission_source_tests::fixtures::Fixture::new().await;
        let node = NodePeer::new();
        // The actual ACP cwd and original Store root share this real repository.
        // Keep it inside the scripted peer's existing filesystem allowance.
        let path = node.scratch.path().join("repo");
        std::fs::rename(&git.path, &path).unwrap();
        git.path = path;
        git.workspace.repository_path = Some(git.path.to_str().unwrap().into());
        let bus = EventBus::new(auth.service.store.clone());
        let original = Arc::new(
            auth.service
                .as_ref()
                .clone()
                .with_workspaces_root(git.dir.path().join("owned-workspaces"))
                .with_event_bus(bus.clone()),
        );
        auth.service = original.clone();
        original
            .store
            .insert_workspace(&git.workspace)
            .await
            .unwrap();
        git.store = original.store.clone();
        git.git(
            &git.path,
            &[
                "remote",
                "add",
                "origin",
                &format!(
                    "{}/group/project.git",
                    http.fixture.descriptor.instance().as_str()
                ),
            ],
        );
        let row = if stamp == "<created>" {
            // Exercise the real creation path; never assign its harness stamp.
            let created = original
                .agent_create_op(
                    git.workspace.id.clone(),
                    Some("created manager read".into()),
                    Some("fixture-model".into()),
                    None,
                    None,
                    None,
                    false,
                    intent_core::AgentCreateExtra {
                        provider: Some("claude-code".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                created["agent"]["harnessVersion"],
                intent_core::CURRENT_HARNESS_VERSION
            );
            let id = intent_core::AgentId::from(created["agent"]["id"].as_str().unwrap());
            let row = original
                .store
                .get_agent_session_with_transcript(&id)
                .await
                .unwrap();
            assert_eq!(
                row.harness_features.as_ref(),
                Some(&created["agent"]["harnessFeatures"])
            );
            row
        } else {
            let mut row = json!({
                "id":intent_core::AgentId::new(),"workspaceId":git.workspace.id,
                "name":"original manager read","provider":"claude-code","status":"idle",
                "harnessVersion":stamp,"createdAt":"2026-09-28T00:00:00Z",
                "updatedAt":"2026-09-28T00:00:00Z"
            });
            if stamp == "<missing>" {
                row.as_object_mut().unwrap().remove("harnessVersion");
            }
            let row: intent_core::AgentSession = serde_json::from_value(row).unwrap();
            original.store.insert_agent_session(&row).await.unwrap();
            row
        };
        let manager = Arc::new(AgentManager::new(
            original.as_ref().clone(),
            Arc::new(BusEventSink::new(bus)),
            4,
        ));
        original.attach_agent_manager(&manager);
        assert!(Arc::ptr_eq(&original.agent_manager().unwrap(), &manager));
        let f = Arc::new(Fixture {
            dir: crate::test_support::test_tempdir("native-callback-accounting"),
            manager,
            row,
        });
        f.count_writes().await;
        let failed = failed_anchor.then(|| RepositoryReadOwner::capture(original.clone()));
        let origin = RepositoryOrigin::allocate(&original, &f.row).await;
        let read_owner = failed
            .unwrap_or_else(|| RepositoryReadOwner::capture(original.clone()))
            .map(RepositoryReadOwner::with_review_monitoring);
        assert_eq!(read_owner.is_err(), failed_anchor);
        let workspace = f.row.workspace_id.clone();
        let agent = f.row.id.clone();
        let api: Arc<dyn WorkspaceApi> = original.clone();
        let attachments = original.turn_attachments();
        let mut blueprint = ServerBlueprint::new(read_owner, move || {
            WorkspaceMcpServer::for_agent_type(api.clone(), workspace.clone(), "default")
                .with_caller_agent_id(Some(agent.clone()))
                .with_turn_attachments(Some(attachments.clone()))
        })
        .with_original_services(original.clone(), f.row.clone());
        if quota {
            blueprint.workspace_api_timeout = Some(quota_script::QUOTA_SCRIPT_BUDGET);
        }
        if let Some(control) = control {
            blueprint.context_decorator = Some(Arc::new(move |context| control.wrap(context)));
        }
        let facts_deadline = FactsDeadline::default();
        blueprint.facts_deadline = Some(facts_deadline.clone());
        let mut pending_context: Arc<dyn McpRequestContext> =
            Arc::new(origin.pending_callback().unwrap());
        if let Some(control) = pending_control {
            pending_context = control.wrap(pending_context);
        }
        let pending = blueprint.server().with_request_context(pending_context);
        let bridge = serve_workspace_mcp_tcp(Arc::new(pending)).await.unwrap();
        let user = serve_workspace_mcp_tcp(Arc::new(blueprint.server()))
            .await
            .unwrap();
        let (mut child, _, _) = handle(origin.clone());
        {
            let mut resources = child
                .execution
                .local
                .as_ref()
                .unwrap()
                .resources
                .lock()
                .unwrap();
            resources.connection = node.connection.clone();
            resources.notifications = node.notes.clone();
        }
        child.session_mcp_servers = serde_json::from_value(json!([
            {"name":"workspace-mcp","command":"fixture-mcp","args":[bridge.connect_addr()],"env":[{"name":intent_acp::BRIDGE_TOKEN_ENV,"value":bridge.auth_token()}]},
            {"name":"user-kept","command":"fixture-mcp","args":[user.connect_addr()],"env":[{"name":intent_acp::BRIDGE_TOKEN_ENV,"value":user.auth_token()}]}
        ]))
        .unwrap();
        #[expect(
            clippy::used_underscore_binding,
            reason = "The actual handle owns its original pending bridge"
        )]
        {
            child
                .execution
                .local
                .as_ref()
                .unwrap()
                .resources
                .lock()
                .unwrap()
                ._mcp_bridge = Some(bridge);
        }
        origin.configure_callbacks(EndpointBlueprint {
            server: blueprint,
            command: "fixture-mcp".into(),
            args_before_address: vec![],
            env: BTreeMap::new(),
        });
        origin.state.lock().unwrap().callback_offer = if opt_in {
            CallbackOffer::V1
        } else {
            CallbackOffer::Disabled
        };
        f.manager
            .handles
            .lock()
            .unwrap()
            .insert(f.row.id.clone(), child);
        Self {
            f,
            original,
            auth,
            git,
            http,
            node,
            origin,
            user,
            facts_deadline,
        }
    }

    async fn start(&self) -> String {
        self.f
            .manager
            .start_session(
                &self.f.row.id,
                self.git.path.clone(),
                intent_providers::provider_config("claude-code"),
            )
            .await
            .unwrap()
    }

    fn start_task(&self) -> tokio::task::JoinHandle<intent_core::Result<String>> {
        let f = self.f.clone();
        let cwd = self.git.path.clone();
        tokio::spawn(async move {
            f.manager
                .start_session(
                    &f.row.id,
                    cwd,
                    intent_providers::provider_config("claude-code"),
                )
                .await
        })
    }

    fn call_task(&self, query: usize, name: &str, code: &str) -> tokio::task::JoinHandle<Value> {
        let connection = self.node.connection.clone();
        let params = json!({"query":query,"name":name,"code":code});
        tokio::spawn(async move {
            connection
                .request_timeout("fixture/call", params, fixture_wait())
                .await
                .unwrap()
        })
    }

    fn recreate(&self) {
        self.f
            .manager
            .force_recreate
            .lock()
            .unwrap()
            .insert(self.f.row.id.clone());
    }

    async fn replacement(&self) -> (NodePeer, Arc<RepositoryOrigin>) {
        let row = self.f.stored().await;
        let blueprint = self.origin.state.lock().unwrap().blueprint.clone().unwrap();
        let old = super::super::take(
            &self.f.manager.handles,
            &self.f.row.id,
            &self.origin,
            Some(&self.f.manager.registry),
        )
        .unwrap();
        let mut servers = serde_json::to_value(&old.session_mcp_servers).unwrap();
        drop(old);
        let origin = RepositoryOrigin::allocate(&self.original, &row).await;
        let node = NodePeer::with_original_repository(Some(&self.git.path));
        let bridge = serve_workspace_mcp_tcp(Arc::new(
            blueprint
                .server
                .server()
                .with_request_context(Arc::new(origin.pending_callback().unwrap())),
        ))
        .await
        .unwrap();
        servers[0]["args"] = json!([bridge.connect_addr()]);
        servers[0]["env"] =
            json!([{"name": intent_acp::BRIDGE_TOKEN_ENV, "value": bridge.auth_token()}]);
        let (mut child, _, _) = handle(origin.clone());
        {
            let mut resources = child
                .execution
                .local
                .as_ref()
                .unwrap()
                .resources
                .lock()
                .unwrap();
            resources.connection = node.connection.clone();
            resources.notifications = node.notes.clone();
        }
        child.session_mcp_servers = serde_json::from_value(servers).unwrap();
        #[expect(
            clippy::used_underscore_binding,
            reason = "Install the replacement handle-owned bridge"
        )]
        {
            child
                .execution
                .local
                .as_ref()
                .unwrap()
                .resources
                .lock()
                .unwrap()
                ._mcp_bridge = Some(bridge);
        }
        origin.configure_callbacks(EndpointBlueprint {
            server: blueprint.server.clone(),
            command: blueprint.command.clone(),
            args_before_address: blueprint.args_before_address.clone(),
            env: blueprint.env.clone(),
        });
        origin.state.lock().unwrap().callback_offer = CallbackOffer::V1;
        self.f
            .manager
            .handles
            .lock()
            .unwrap()
            .insert(self.f.row.id.clone(), child);
        (node, origin)
    }

    async fn names(&self, query: usize) -> Vec<String> {
        self.node
            .call("fixture/names", json!({"query":query}))
            .await
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_owned())
            .collect()
    }

    async fn confirmed(&self, query: usize) -> String {
        let names = self.names(query).await;
        let confirmed = names
            .into_iter()
            .filter(|name| name.starts_with("intent-callback-"))
            .collect::<Vec<_>>();
        assert_eq!(confirmed.len(), 1, "one immutable registration per Query");
        confirmed.into_iter().next().unwrap()
    }

    async fn call(&self, query: usize, name: &str, code: &str) -> Value {
        self.node
            .call(
                "fixture/call",
                json!({"query":query,"name":name,"code":code}),
            )
            .await
    }

    async fn quota_call(&self, subcase: &str, query: usize, name: &str, code: &str) -> Value {
        let connection = self.node.connection.clone();
        quota_fixture_call(subcase, &self.origin, connection, query, name, code).await
    }

    async fn finish(self) {
        self.origin.retire();
        self.node.finish().await;
    }
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_public_session_uses_original_services_cache_and_registered_endpoint() {
    let h = NativeHarness::new("3.0", true, false).await;
    let before = std::fs::read(h.original.gitlab_secret_store.path()).unwrap();
    let pending = h.origin.pending_callback().unwrap().capture();
    let session = h.start().await;
    assert_eq!(
        h.f.stored().await.acp_session_id.as_deref(),
        Some(session.as_str())
    );
    assert_eq!(h.f.writes().await, 1);
    assert!(Arc::ptr_eq(&h.original, &h.auth.service));
    assert!(h
        .original
        .store
        .shares_repository_lifecycle_domain(&h.git.store));
    assert_ne!(h.user.connect_addr(), String::new());
    let name = h.confirmed(0).await;
    let reply = h
        .call(
            0,
            &name,
            "const a=await ws.pr.snapshot(4); const b=await ws.pr.snapshot(4); return [a,b];",
        )
        .await;
    assert!(reply.to_string().contains("actual review"), "{reply}");
    assert!(!reply.to_string().contains("stored-pat"));
    assert!(h.http.count() > 0);
    assert_eq!(
        before,
        std::fs::read(h.original.gitlab_secret_store.path()).unwrap()
    );
    assert!(!current(&pending, h.f.caller()).await);
    for endpoint in ["workspace-mcp", "user-kept"] {
        let before = h.http.count();
        let denied = h
            .call(
                0,
                endpoint,
                "try { return await ws.pr.snapshot(4); } catch(e) { return e.message; }",
            )
            .await;
        assert!(
            denied
                .to_string()
                .contains("Addressed review monitoring unavailable"),
            "{denied}"
        );
        assert_eq!(h.http.count(), before);
        assert!(h
            .call(0, endpoint, "return 'ordinary original result';")
            .await
            .to_string()
            .contains("ordinary original result"));
    }
    let inspect = h.node.call("fixture/inspect", json!({})).await;
    assert_eq!(count_requests(&inspect, "session/new"), 1);
    assert_eq!(count_requests(&inspect, METHOD), 1);
    assert_eq!(inspect["initializations"], json!([1]));
    assert_eq!(h.f.writes().await, 1);
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_load_recreate_preserves_one_producer_and_original_accounting() {
    let h = NativeHarness::new("3.0", true, false).await;
    let first = h.start().await;
    assert!(h
        .call(0, &h.confirmed(0).await, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    let old = callback(&h.origin).unwrap().capture();
    assert_eq!(h.start().await, first);
    assert!(!current(&old, h.f.caller()).await);
    assert_eq!(h.f.writes().await, 1);
    assert!(h
        .call(1, &h.confirmed(1).await, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    h.f.usage(23).await;
    h.recreate();
    let new = h.start().await;
    assert_ne!(new, first);
    assert_eq!(h.f.writes().await, 2);
    let (usage, baseline) = h.f.accounting().await;
    assert!(usage.is_none());
    assert_eq!(baseline.unwrap()["inputTokens"], 23);
    assert!(h
        .call(2, &h.confirmed(2).await, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    let inspect = h.node.call("fixture/inspect", json!({})).await;
    assert_eq!(count_requests(&inspect, "session/new"), 2);
    assert_eq!(count_requests(&inspect, "session/load"), 1);
    assert_eq!(count_requests(&inspect, METHOD), 3);
    assert_eq!(inspect["initializations"], json!([1, 1, 1]));
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_disabled_older_and_unavailable_receipts_keep_ordinary_results() {
    for (stamp, enabled, capability) in [
        ("3.0", false, "normal"),
        ("2.9", true, "normal"),
        ("3.0", true, "unsupported"),
        ("3.0", true, "malformed"),
        ("3.0", true, "missing-receipt"),
    ] {
        let h = NativeHarness::new(stamp, enabled, false).await;
        if capability != "normal" {
            h.node
                .call("fixture/capability", json!({"mode":capability}))
                .await;
        }
        h.start().await;
        let inspect = h.node.call("fixture/inspect", json!({})).await;
        assert_eq!(
            count_requests(&inspect, METHOD),
            0,
            "{stamp}/{capability}: {inspect}"
        );
        assert_eq!(h.f.writes().await, 1);
        assert!(h
            .names(0)
            .await
            .iter()
            .all(|n| !n.starts_with("intent-callback-")));
        let ordinary = h
            .call(0, "workspace-mcp", "return 'original ordinary result';")
            .await;
        assert!(ordinary.to_string().contains("original ordinary result"));
        let denied = h
            .call(
                0,
                "workspace-mcp",
                "try {return await ws.pr.snapshot(4);} catch(e) {return e.message;}",
            )
            .await;
        assert!(
            denied
                .to_string()
                .contains("Addressed review monitoring unavailable"),
            "{denied}"
        );
        assert_eq!(h.http.count(), 0);
        h.finish().await;
    }
    let h = NativeHarness::new("3.0", true, true).await;
    h.start().await;
    let name = h.confirmed(0).await;
    assert!(h
        .call(
            0,
            &name,
            "try {return await ws.pr.snapshot(4);} catch(e) {return e.message;}"
        )
        .await
        .to_string()
        .contains("Addressed review monitoring unavailable"));
    assert!(RepositoryReadOwner::capture(h.original.clone()).is_ok());
    assert!(h
        .call(
            0,
            &name,
            "try {return await ws.pr.snapshot(4);} catch(e) {return e.message;}"
        )
        .await
        .to_string()
        .contains("Addressed review monitoring unavailable"));
    assert_eq!(h.http.count(), 0, "original failed capture never retries");
    assert_eq!(h.f.writes().await, 1);
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_seventeenth_pending_capture_cannot_upgrade_after_registration() {
    let pending = Arc::new(NativeControl::default());
    let h = NativeHarness::observed("3.0", true, false, None, Some(pending.clone())).await;
    h.node.call("fixture/next", json!({"hold":true})).await;
    let start = h.start_task();
    h.node.call("fixture/entered", json!({})).await;
    pending.blocked.store(true, Ordering::SeqCst);
    let before_capture = pending.captures.load(Ordering::SeqCst);
    let mut tasks = Vec::new();
    for i in 0..17 {
        tasks.push(h.call_task(
            0,
            "workspace-mcp",
            &format!(
                "try {{await ws.pr.snapshot(4);}} catch(e) {{return 'queued-{i}: '+e.message;}}"
            ),
        ));
    }
    for _ in 0..16 {
        pending.scopes.0.wait_reached().await;
    }
    wait_count(&pending.captures, &pending.changed, before_capture + 17).await;
    assert_eq!(pending.scopes.0.arrivals(), 16);
    h.node.call("fixture/release", json!({})).await;
    start.await.unwrap().unwrap();
    let fresh = h
        .call(0, &h.confirmed(0).await, "return await ws.pr.snapshot(4);")
        .await;
    assert!(fresh.to_string().contains("actual review"), "{fresh}");
    let reads = h.http.count();
    pending.blocked.store(false, Ordering::SeqCst);
    for _ in 0..16 {
        pending.scopes.0.release();
    }
    for task in tasks {
        let denied = task.await.unwrap();
        assert!(denied.to_string().contains("queued-"), "{denied}");
        assert!(
            denied
                .to_string()
                .contains("Addressed review monitoring unavailable"),
            "{denied}"
        );
    }
    assert_eq!(h.http.count(), reads);
    assert!(pending
        .reads
        .lock()
        .unwrap()
        .iter()
        .all(|r| r.read.is_err()));
    assert_eq!(h.f.writes().await, 1);
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_escaped_handles_retire_only_after_their_original_scope() {
    let control = Arc::new(NativeControl::default());
    let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
    h.start().await;
    let name = h.confirmed(0).await;
    // Initialization/list scopes have already completed. Observe the original
    // tool invocation below, whose response is held at the real TCP boundary.
    control.reads.lock().unwrap().clear();
    let gate = control.at(Boundary::TcpResponse, false);
    let first = h.call_task(0, &name, "return await ws.pr.snapshot(4);");
    gate.wait_reached().await;
    let (read, source) = {
        let mut observed = control.reads.lock().unwrap();
        let r = observed.iter_mut().find(|r| r.read.is_ok()).unwrap();
        (r.read.as_ref().unwrap().clone(), r.source.take().unwrap())
    };
    let cloned = read.clone();
    intent_core::with_caller(h.f.caller(), async {
        assert!(read.retains(h.original.as_ref()));
        assert!(cloned.check_current().is_ok());
        assert!(source.retirement().check_current().is_ok());
    })
    .await;
    let sibling = h.call(0, &name, "return await ws.pr.snapshot(4);").await;
    assert!(sibling.to_string().contains("actual review"));
    assert!(
        intent_core::with_caller(h.f.caller(), async { read.check_current() })
            .await
            .is_ok()
    );
    drop(cloned);
    gate.release();
    assert!(first.await.unwrap().to_string().contains("actual review"));
    tokio::time::timeout(fixture_wait(), async {
        while source.retirement().check_current().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        intent_core::with_caller(h.f.caller(), async { read.check_current() })
            .await
            .is_err()
    );
    assert!(current(&callback(&h.origin).unwrap().capture(), h.f.caller()).await);
    assert!(h
        .call(0, &name, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_host_and_tcp_boundary_keep_original_transfer_and_soft_interrupt() {
    for (boundary, after) in [
        (Boundary::HostPromise, false),
        (Boundary::HostPromise, true),
        (Boundary::TcpResponse, false),
        (Boundary::TcpResponse, true),
    ] {
        let control = Arc::new(NativeControl::default());
        let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
        h.start().await;
        let name = h.confirmed(0).await;
        let endpoint = h.origin.state.lock().unwrap().endpoint.clone().unwrap();
        let gate = control.at(boundary, after);
        let task = h.call_task(0, &name, "return await ws.pr.snapshot(4);");
        gate.wait_reached().await;
        assert!(h.f.manager.interrupt(&h.f.row.id).await);
        assert!(Arc::ptr_eq(
            &endpoint,
            h.origin.state.lock().unwrap().endpoint.as_ref().unwrap()
        ));
        gate.release();
        let reply = task.await.unwrap();
        // A TCP transfer already consumed the original packet before retirement.
        let committed = boundary == Boundary::TcpResponse && after;
        assert_eq!(
            reply.to_string().contains("actual review"),
            committed,
            "{boundary:?}/{after}: {reply}"
        );
        if !committed {
            assert!(
                reply
                    .to_string()
                    .contains("Private result delivery refused"),
                "{reply}"
            );
        }
        assert!(h
            .call(0, &name, "return await ws.pr.snapshot(4);")
            .await
            .to_string()
            .contains("actual review"));
        assert_eq!(h.f.writes().await, 1);
        h.finish().await;
    }
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_caught_discarded_shared_root_and_budget_bind_every_original_read() {
    for code in [
        "await Promise.all([ws.pr.snapshot(4),ws.pr.snapshot(4)]); return 'constant';",
        "await ws.pr.snapshot(4); try {await ws.pr.snapshot(99);} catch(e) {} return 'caught';",
    ] {
        let control = Arc::new(NativeControl::default());
        let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
        h.start().await;
        let gate = control.at(Boundary::TcpResponse, false);
        let task = h.call_task(0, &h.confirmed(0).await, code);
        gate.wait_reached().await;
        assert!(control
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|(b, n)| *b == Boundary::TcpResponse && *n >= 3));
        assert!(h.f.manager.interrupt(&h.f.row.id).await);
        gate.release();
        assert!(task
            .await
            .unwrap()
            .to_string()
            .contains("Private result delivery refused"));
        h.finish().await;
    }
    for count in [63, 64] {
        let control = Arc::new(NativeControl {
            budget_hosts: Some(Arc::new(BudgetHosts::default())),
            ..NativeControl::default()
        });
        let h = NativeHarness::quota(Some(control.clone())).await;
        h.start().await;
        let code = format!("for(let i=0;i<{count};i++) {{await ws.pr.snapshot(4);}} return 'bounded original success';");
        let name = h.confirmed(0).await;
        let mut trace = BudgetRequestTrace::new(&control, "original-read-budget", count);
        let reply = h.quota_call("original-read-budget", 0, &name, &code).await;
        trace.returned = true;
        drop(trace);
        assert_eq!(
            reply.to_string().contains("bounded original success"),
            count == 63,
            "{reply}"
        );
        if count == 63 {
            assert!(control
                .events
                .lock()
                .unwrap()
                .contains(&(Boundary::TcpResponse, 64)));
        } else {
            assert!(
                reply
                    .to_string()
                    .contains("Private result delivery refused"),
                "{reply}"
            );
        }
        h.finish().await;
    }
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_mixed_live_requests_never_borrow_sibling_evidence() {
    let control = Arc::new(NativeControl::default());
    let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
    h.start().await;
    let name = h.confirmed(0).await;
    let gate = control.at(Boundary::TcpResponse, false);
    let first = h.call_task(0, &name, "return await ws.pr.snapshot(4);");
    gate.wait_reached().await;
    *control.foreign.lock().unwrap() = control.records.lock().unwrap().clone();
    let second = h.call(0, &name, "return await ws.pr.snapshot(4);").await;
    assert!(second.to_string().contains("actual review"), "{second}");
    control.foreign.lock().unwrap().clear();
    gate.release();
    assert!(first.await.unwrap().to_string().contains("actual review"));
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_original_source_and_credential_changes_fence_cached_final_output() {
    for change in ["head", "remote", "secret", "settings"] {
        let control = Arc::new(NativeControl::default());
        let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
        h.start().await;
        let gate = control.at(Boundary::TcpResponse, false);
        let task = h.call_task(
            0,
            &h.confirmed(0).await,
            "await ws.pr.snapshot(4); await ws.pr.snapshot(4); return 'constant';",
        );
        gate.wait_reached().await;
        match change {
            "head" => {
                h.git.git(
                    &h.git.path,
                    &[
                        "-c",
                        "user.name=Fixture",
                        "-c",
                        "user.email=fixture@example.invalid",
                        "commit",
                        "--allow-empty",
                        "-m",
                        "replacement head",
                    ],
                );
            }
            "remote" => {
                h.git.git(
                    &h.git.path,
                    &[
                        "remote",
                        "set-url",
                        "origin",
                        "https://unknown.invalid/changed/repository.git",
                    ],
                );
            }
            _ => {
                let path = if change == "secret" {
                    intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT
                } else {
                    "sourceControl.gitlab.oauthClientId"
                };
                intent_core::with_caller(
                    Caller::Daemon,
                    h.original
                        .settings_update(json!([{"path":path,"value":"new-original-setting"}])),
                )
                .await
                .unwrap();
            }
        }
        gate.release();
        assert!(
            task.await
                .unwrap()
                .to_string()
                .contains("Private result delivery refused"),
            "{change}"
        );
        assert_eq!(h.f.writes().await, 1);
        h.finish().await;
    }
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_provider_completion_reobserves_git_before_cache_application() {
    let h = NativeHarness::new("3.0", true, false).await;
    h.start().await;
    let name = h.confirmed(0).await;
    h.http
        .pause("/api/v4/projects/group%2Fproject/merge_requests/4/discussions");
    let task = h.call_task(0, &name, "return await ws.pr.snapshot(4);");
    h.http.entered().await;
    h.git.git(
        &h.git.path,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "--allow-empty",
            "-m",
            "changed during actual HTTP",
        ],
    );
    h.http.resume();
    let old = task.await.unwrap();
    assert!(!old.to_string().contains("actual review"), "{old}");
    let before = h.http.count();
    let fresh = h.call(0, &name, "return await ws.pr.snapshot(4);").await;
    assert!(fresh.to_string().contains("actual review"), "{fresh}");
    assert!(h.http.count() > before, "old response was not cached");
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_original_deletion_schedule_cancel_preserves_fresh_endpoint() {
    for agent in [false, true] {
        let control = Arc::new(NativeControl::default());
        let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
        h.start().await;
        let name = h.confirmed(0).await;
        let gate = control.at(Boundary::TcpResponse, false);
        let task = h.call_task(0, &name, "await ws.pr.snapshot(4); return 'constant';");
        gate.wait_reached().await;
        intent_core::with_caller(Caller::Daemon, async {
            if agent {
                h.original
                    .agent_schedule_delete(
                        h.f.row.id.clone(),
                        Some(h.git.workspace.id.clone()),
                        60_000,
                    )
                    .await
                    .unwrap();
                assert!(h
                    .original
                    .agent_cancel_delete(h.f.row.id.clone(), Some(h.git.workspace.id.clone()))
                    .await
                    .unwrap());
            } else {
                h.original
                    .schedule_workspace_delete(h.git.workspace.id.clone(), 60_000)
                    .await
                    .unwrap();
                assert!(h
                    .original
                    .cancel_workspace_delete(h.git.workspace.id.clone())
                    .await
                    .unwrap());
            }
        })
        .await;
        gate.release();
        assert!(task
            .await
            .unwrap()
            .to_string()
            .contains("Private result delivery refused"));
        assert!(h
            .call(0, &name, "return await ws.pr.snapshot(4);")
            .await
            .to_string()
            .contains("actual review"));
        assert_eq!(h.f.writes().await, 1);
        h.finish().await;
    }
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_claimed_delete_retires_original_manager_before_late_output() {
    use crate::delete_grace::PendingDeleteSubject;
    let control = Arc::new(NativeControl::default());
    let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
    h.start().await;
    let endpoint = h.origin.state.lock().unwrap().endpoint.clone().unwrap();
    let gate = control.at(Boundary::TcpResponse, false);
    let task = h.call_task(
        0,
        &h.confirmed(0).await,
        "await ws.pr.snapshot(4); return 'constant';",
    );
    gate.wait_reached().await;
    intent_core::with_caller(Caller::Daemon, async {
        h.original
            .schedule_workspace_delete(h.git.workspace.id.clone(), 0)
            .await
            .unwrap();
        tokio::time::timeout(fixture_wait(), async {
            while h
                .original
                .pending_workspace_deletes
                .deadline(&PendingDeleteSubject::Workspace(h.git.workspace.id.clone()))
                .unwrap()
                .is_some()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!h
            .original
            .cancel_workspace_delete(h.git.workspace.id.clone())
            .await
            .unwrap());
    })
    .await;
    // Taking the pending-delete claim precedes manager retirement. Wait for the
    // original endpoint to retire before releasing its held response.
    tokio::time::timeout(fixture_wait(), async {
        while !h.origin.state.lock().unwrap().retired
            || !endpoint.cancelled.load(Ordering::Acquire)
            || endpoint.bridge.lock().unwrap().is_some()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    gate.release();
    let reply = task.await.unwrap();
    assert!(
        reply
            .to_string()
            .contains("Private result delivery refused"),
        "{reply}"
    );
    tokio::time::timeout(fixture_wait(), async {
        while h
            .original
            .store
            .get_workspace(&h.git.workspace.id)
            .await
            .is_ok()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!h
        .f
        .manager
        .handles
        .lock()
        .unwrap()
        .contains_key(&h.f.row.id));
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_artifact_and_attachment_start_preserve_actual_effects() {
    for (boundary, after) in [
        (Boundary::ArtifactStart, false),
        (Boundary::ArtifactStart, true),
        (Boundary::Attachments, false),
        (Boundary::Attachments, true),
    ] {
        let control = Arc::new(NativeControl::default());
        let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
        h.auth
            .registry
            .apply(&[("workspaceApi.maxOutputChars".into(), json!(1000))])
            .unwrap();
        h.start().await;
        let gate = control.at(boundary, after);
        let code = if boundary == Boundary::ArtifactStart {
            "const p=await ws.pr.snapshot(4); return p.title.repeat(300);"
        } else {
            "const p=await ws.pr.snapshot(4); return {__mcpContentItems:[{type:'resource',resource:{uri:'fixture://original',mimeType:'application/json',text:JSON.stringify({title:p.title})}}]};"
        };
        let task = h.call_task(0, &h.confirmed(0).await, code);
        gate.wait_reached().await;
        let folder = h.git.dir.path().join("tool-outputs");
        assert!(!folder.exists());
        assert_eq!(
            h.original
                .turn_attachments()
                .pending_count_by_mime(&h.f.row.id, "application/json"),
            0
        );
        assert!(h.f.manager.interrupt(&h.f.row.id).await);
        gate.release();
        let reply = task.await.unwrap();
        assert!(
            reply
                .to_string()
                .contains("Private result delivery refused"),
            "{boundary:?}/{after}: {reply}"
        );
        if boundary == Boundary::ArtifactStart {
            assert_eq!(folder.exists(), after);
            if after {
                let files = std::fs::read_dir(&folder)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(files.len(), 1);
                assert!(std::fs::read_to_string(files[0].path())
                    .unwrap()
                    .contains("actual review"));
            }
        } else {
            assert_eq!(
                h.original
                    .turn_attachments()
                    .pending_count_by_mime(&h.f.row.id, "application/json"),
                usize::from(after)
            );
        }
        assert!(h
            .call(0, "workspace-mcp", "return 'ordinary completed effect';")
            .await
            .to_string()
            .contains("ordinary completed effect"));
        h.finish().await;
    }
}

async fn native_metadata_delivery_ordering(replace_handle: bool, install_before_old: bool) {
    use crate::repository_admission::lifecycle::physical_owner::RepositoryCreationIntent;
    let h = NativeHarness::new("3.0", true, false).await;
    let store = &h.f.manager.services.store;
    store
        .set_agent_effort_levels(
            &h.f.row.workspace_id,
            &h.f.row.id,
            Some(&["previous".into()]),
            "2026-09-28T00:00:00Z",
        )
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE observed_model_metadata (id TEXT)",
        "CREATE TABLE observed_effort_metadata (id TEXT)",
        "CREATE TRIGGER pause_model_metadata AFTER UPDATE OF resolved_model ON agent_session BEGIN INSERT INTO observed_model_metadata VALUES (NEW.id); END",
        "CREATE TRIGGER pause_effort_metadata AFTER UPDATE OF effort_levels ON agent_session BEGIN INSERT INTO observed_effort_metadata VALUES (NEW.id); END",
    ] { sqlx::query(sql).execute(store.write_pool()).await.unwrap(); }
    let (model_entered, model_wait) = tokio::sync::oneshot::channel();
    let (model_release, model_resume) = std::sync::mpsc::channel();
    let (effort_entered, effort_wait) = tokio::sync::oneshot::channel();
    let (effort_release, effort_resume) = std::sync::mpsc::channel();
    let mut model_pause = Some((model_entered, model_resume));
    let mut effort_pause = Some((effort_entered, effort_resume));
    let mut writer = store.write_pool().acquire().await.unwrap();
    writer
        .lock_handle()
        .await
        .unwrap()
        .set_update_hook(move |change| {
            let gate = match change.table {
                "observed_model_metadata" => model_pause.take(),
                "observed_effort_metadata" => effort_pause.take(),
                _ => None,
            };
            if let Some((entered, resume)) = gate {
                let _ = entered.send(());
                let _ = resume.recv_timeout(fixture_wait());
            }
        });
    drop(writer);
    let original = h.start_task();
    tokio::time::timeout(fixture_wait(), model_wait)
        .await
        .unwrap()
        .unwrap();
    let old_id = h.f.stored().await.acp_session_id.unwrap();
    assert!(
        callback(&h.origin).is_none(),
        "consumed owner remains inside finish metadata await"
    );
    let replacement = if replace_handle {
        Some(h.replacement().await)
    } else {
        None
    };
    let (peer, origin) = replacement
        .as_ref()
        .map_or((&h.node, &h.origin), |(node, origin)| (node, origin));
    let client = intent_acp::handshake::handshake_with_callbacks(
        peer.connection.clone(),
        intent_providers::provider_config("claude-code"),
        CallbackOffer::V1,
    )
    .await
    .unwrap()
    .callbacks
    .unwrap();
    let servers = h.f.manager.handles.lock().unwrap()[&h.f.row.id]
        .session_mcp_servers
        .clone();
    let (creator, attempt) = origin
        .begin_session(RepositoryCreationIntent::Replace {
            expected: Some(old_id.clone()),
        })
        .unwrap();
    let (producer_done, produced) = tokio::sync::oneshot::channel();
    let mut initializing = Box::pin(creator.initialize_compatible(|| async {
        let response = client.new_session(&h.git.path, servers, None).await?;
        producer_done.send(()).unwrap();
        Ok::<_, intent_acp::AcpError>((response.response.session_id.0.to_string(), response))
    }));
    tokio::select! {
        biased;
        result = &mut initializing => panic!("Store writer still held: {:?}", result.result),
        produced = produced => produced.unwrap(),
    }
    model_release.send(()).unwrap();
    let result = initializing.await;
    let response = result.producer.unwrap();
    let new_id = response.response.session_id.0.to_string();
    assert_eq!(
        crate::agent_session::compatibility_session_id(result.result.unwrap()),
        new_id
    );
    let owner = result.owner.unwrap();
    let captured = owner.callback().capture();
    let outcome = crate::agent_session::RepositorySessionOutcome {
        response: new_id.clone(),
        owner: Ok(owner),
        query: response.query,
    };
    let mut later = Some((attempt, outcome));
    if install_before_old {
        let (attempt, outcome) = later.take().unwrap();
        let (id, delivery) = origin.accept_session(attempt, &h.node.connection, outcome);
        assert_eq!(id, new_id);
        assert!(delivery.is_some());
        deliver_optional(delivery).await;
    }
    tokio::time::timeout(fixture_wait(), effort_wait)
        .await
        .unwrap()
        .unwrap();
    assert!(current(&captured, h.f.caller()).await);
    effort_release.send(()).unwrap();
    assert_eq!(original.await.unwrap().unwrap(), old_id);
    if let Some((attempt, outcome)) = later {
        assert!(
            callback(origin).is_none(),
            "old completion must not install before its successor"
        );
        let (id, delivery) = origin.accept_session(attempt, &h.node.connection, outcome);
        assert_eq!(id, new_id);
        deliver_optional(delivery).await;
    }
    assert!(current(&captured, h.f.caller()).await);
    assert_eq!(
        h.f.stored().await.acp_session_id.as_deref(),
        Some(new_id.as_str())
    );
    assert_eq!(h.f.writes().await, 2);
    let inspect = h.node.call("fixture/inspect", json!({})).await;
    let (new_calls, registrations) = if let Some((node, _)) = &replacement {
        let second = node.call("fixture/inspect", json!({})).await;
        (
            count_requests(&inspect, "session/new") + count_requests(&second, "session/new"),
            count_requests(&inspect, METHOD) + count_requests(&second, METHOD),
        )
    } else {
        (
            count_requests(&inspect, "session/new"),
            count_requests(&inspect, METHOD),
        )
    };
    assert_eq!(new_calls, 2);
    assert_eq!(
        registrations, 1,
        "obsolete receipt never reaches the custom dispatcher"
    );
    let query = usize::from(!replace_handle);
    let names = peer.call("fixture/names", json!({"query":query})).await;
    let alias = names
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .find(|name| name.starts_with("intent-callback-"))
        .unwrap();
    let reply = peer
        .call(
            "fixture/call",
            json!({"query":query,"name":alias,"code":"return await ws.pr.snapshot(4);"}),
        )
        .await;
    assert!(reply.to_string().contains("actual review"), "{reply}");
    let mut writer = store.write_pool().acquire().await.unwrap();
    writer.lock_handle().await.unwrap().remove_update_hook();
    drop(writer);
    origin.retire();
    if let Some((node, _)) = replacement {
        node.finish().await;
    }
    h.node.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_metadata_completion_preserves_newer_owner_in_all_four_orders() {
    for replace_handle in [false, true] {
        for install_before_old in [false, true] {
            native_metadata_delivery_ordering(replace_handle, install_before_old).await;
        }
    }
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_late_sdk_completion_keeps_new_original_owner_in_all_four_orders() {
    for replace in [false, true] {
        for old_first in [false, true] {
            let h = NativeHarness::new("3.0", true, false).await;
            h.node.call("fixture/next", json!({"hold":true})).await;
            let old = h.start_task();
            h.node.call("fixture/entered", json!({})).await;
            let old_id = h.f.stored().await.acp_session_id.unwrap();
            let old_capture = callback(&h.origin).unwrap().capture();
            let replacement = if replace {
                Some(h.replacement().await)
            } else {
                None
            };
            let (peer, origin) = replacement
                .as_ref()
                .map_or((&h.node, &h.origin), |(p, o)| (p, o));
            peer.call("fixture/next", json!({"hold":true})).await;
            h.recreate();
            let new = h.start_task();
            let query = usize::from(!replace);
            peer.call("fixture/entered", json!({"query":query})).await;
            let fresh = callback(origin).unwrap().capture();
            assert!(!current(&old_capture, h.f.caller()).await);
            assert!(current(&fresh, h.f.caller()).await);
            assert_eq!(old.await.unwrap().unwrap(), old_id);
            if old_first {
                h.node.call("fixture/release", json!({"query":0})).await;
                h.node.call("fixture/settled", json!({"query":0})).await;
            }
            peer.call("fixture/release", json!({"query":query})).await;
            let new_id = new.await.unwrap().unwrap();
            if !old_first {
                h.node.call("fixture/release", json!({"query":0})).await;
                h.node.call("fixture/settled", json!({"query":0})).await;
            }
            assert_ne!(new_id, old_id);
            assert_eq!(
                h.f.stored().await.acp_session_id.as_deref(),
                Some(new_id.as_str())
            );
            assert_eq!(h.f.writes().await, 2);
            assert!(current(&fresh, h.f.caller()).await);
            assert!(h
                .names(0)
                .await
                .iter()
                .all(|n| !n.starts_with("intent-callback-")));
            let names = peer.call("fixture/names", json!({"query":query})).await;
            let name = names
                .as_array()
                .unwrap()
                .iter()
                .filter_map(Value::as_str)
                .find(|n| n.starts_with("intent-callback-"))
                .unwrap();
            let reply = peer
                .call(
                    "fixture/call",
                    json!({"query":query,"name":name,"code":"return await ws.pr.snapshot(4);"}),
                )
                .await;
            assert!(
                reply.to_string().contains("actual review"),
                "{replace}/{old_first}: {reply}"
            );
            let original = h.node.call("fixture/inspect", json!({})).await;
            let mut new_calls = count_requests(&original, "session/new");
            let mut registrations = count_requests(&original, METHOD);
            if let Some((node, _)) = &replacement {
                let inspect = node.call("fixture/inspect", json!({})).await;
                new_calls += count_requests(&inspect, "session/new");
                registrations += count_requests(&inspect, METHOD);
            }
            assert_eq!(new_calls, 2);
            assert_eq!(registrations, 2);
            origin.retire();
            if let Some((node, _)) = replacement {
                node.finish().await;
            }
            h.finish().await;
        }
    }
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_registration_failure_cancel_and_uncertainty_never_replay_or_upgrade() {
    for mode in ["error", "cancel", "uncertain"] {
        let h = NativeHarness::new("3.0", true, false).await;
        if mode == "error" {
            h.node
                .call("fixture/next", json!({"error":"original control refusal"}))
                .await;
        } else {
            h.node.call("fixture/next", json!({"hold":true})).await;
        }
        let start = h.start_task();
        if mode != "error" {
            h.node.call("fixture/entered", json!({})).await;
        }
        if mode == "cancel" {
            start.abort();
            assert!(start.await.unwrap_err().is_cancelled());
        } else {
            let id = tokio::time::timeout(fixture_wait(), start)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(
                h.f.stored().await.acp_session_id.as_deref(),
                Some(id.as_str())
            );
        }
        assert_eq!(h.f.writes().await, 1);
        let old = callback(&h.origin).unwrap().capture();
        assert!(!current(&old, h.f.caller()).await);
        assert!(h.origin.state.lock().unwrap().endpoint.is_none());
        if mode != "error" {
            h.node.call("fixture/release", json!({})).await;
            h.node.call("fixture/settled", json!({})).await;
        }
        assert!(h
            .names(0)
            .await
            .iter()
            .all(|n| !n.starts_with("intent-callback-")));
        assert!(h
            .call(0, "workspace-mcp", "return 'completed ordinary original';")
            .await
            .to_string()
            .contains("completed ordinary original"));
        assert_eq!(h.http.count(), 0);
        let inspect = h.node.call("fixture/inspect", json!({})).await;
        assert_eq!(count_requests(&inspect, METHOD), 1);
        assert_eq!(count_requests(&inspect, "session/new"), 1);
        // The adapter's own five-second uncertainty response precedes the
        // client's six-second guard. Only an aborted client sends cancellation.
        assert_eq!(
            count_requests(&inspect, "$/cancel_request"),
            usize::from(mode == "cancel")
        );
        h.recreate();
        h.start().await;
        assert!(h
            .call(1, &h.confirmed(1).await, "return await ws.pr.snapshot(4);")
            .await
            .to_string()
            .contains("actual review"));
        assert!(!current(&old, h.f.caller()).await);
        assert_eq!(h.f.writes().await, 2);
        h.finish().await;
    }
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_pending_completed_response_survives_distinct_registration() {
    let pending = Arc::new(NativeControl::default());
    let h = NativeHarness::observed("3.0", true, false, None, Some(pending.clone())).await;
    h.node.call("fixture/next", json!({"hold":true})).await;
    let start = h.start_task();
    h.node.call("fixture/entered", json!({})).await;
    let held = PausePoint::new("native hold");
    *pending.completed_body.lock().unwrap() = Some(held.clone());
    let ordinary = h.call_task(
        0,
        "workspace-mcp",
        "return 'already completed original response';",
    );
    held.wait_reached().await;
    h.node.call("fixture/release", json!({})).await;
    start.await.unwrap().unwrap();
    assert!(h
        .call(0, &h.confirmed(0).await, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    held.release();
    assert!(ordinary
        .await
        .unwrap()
        .to_string()
        .contains("already completed original response"));
    assert!(pending
        .reads
        .lock()
        .unwrap()
        .iter()
        .all(|r| r.read.is_err()));
    assert_eq!(h.f.writes().await, 1);
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_direct_companion_uses_same_original_policy_as_delivered_tcp() {
    for after in [false, true] {
        let control = Arc::new(NativeControl::default());
        let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
        h.start().await;
        assert!(h
            .call(0, &h.confirmed(0).await, "return await ws.pr.snapshot(4);")
            .await
            .to_string()
            .contains("actual review"));
        // Companion in-process boundary on the same original confirmed owner;
        // the positive delivered TCP endpoint above remains the delivery proof.
        let blueprint = h.origin.state.lock().unwrap().blueprint.clone().unwrap();
        let server = blueprint
            .server
            .confirmed_server(callback(&h.origin).unwrap(), None);
        let gate = control.at(Boundary::DirectResponse, after);
        let task = tokio::spawn(async move {
            crate::repository_read_source::tests::run(&server, "return await ws.pr.snapshot(4);")
                .await
        });
        gate.wait_reached().await;
        assert!(h.f.manager.interrupt(&h.f.row.id).await);
        gate.release();
        let reply = task.await.unwrap();
        assert_eq!(
            reply.to_string().contains("actual review"),
            after,
            "{reply}"
        );
        if !after {
            assert!(reply
                .to_string()
                .contains("Private result delivery refused"));
        }
        h.finish().await;
    }
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_actual_file_retirement_and_provider_partial_results_stay_original() {
    let h = NativeHarness::new("3.0", true, false).await;
    h.start().await;
    let name = h.confirmed(0).await;
    let mut file =
        crate::source_control_auth_ops::repository_owner::secret_reader::tests::PausedRead::install(
            &h.auth,
        );
    let task = h.call_task(0, &name, "return await ws.pr.snapshot(4);");
    file.entered().await;
    assert!(h.f.manager.interrupt(&h.f.row.id).await);
    file.resume();
    assert!(!task.await.unwrap().to_string().contains("actual review"));
    assert_eq!(
        h.http.count(),
        0,
        "retired file acquisition never dispatches"
    );
    assert!(h
        .call(0, &name, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    h.finish().await;
    for status in [401, 403, 404, 429] {
        let h = NativeHarness::new("3.0", true, false).await;
        h.start().await;
        h.http
            .status("/api/v4/projects/group%2Fproject/merge_requests/4", status);
        let reply=h.call(0,&h.confirmed(0).await,"try {await ws.pr.snapshot(4);} catch(e) {} return 'constant after original denial';").await;
        assert!(
            !reply.to_string().contains("actual review"),
            "{status}: {reply}"
        );
        assert!(h.http.count() > 0);
        assert_eq!(
            h.original.gitlab_repository_settled_connection().is_ok(),
            status != 401
        );
        h.finish().await;
    }
    let h = NativeHarness::new("3.0", true, false).await;
    h.start().await;
    h.http.status(
        "/api/v4/projects/group%2Fproject/merge_requests/4/approvals",
        429,
    );
    let reply = h
        .call(0, &h.confirmed(0).await, "return await ws.pr.snapshot(4);")
        .await;
    assert!(reply.to_string().contains("actual review"), "{reply}");
    assert!(reply.to_string().contains("rate-limited"), "{reply}");
    assert!(h.original.sweep_rate_limit_paused_until().await.is_none());
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_ambiguous_sources_refuse_without_acquisition_and_github_stays_ordinary() {
    let h = NativeHarness::new("3.0", true, false).await;
    h.start().await;
    let name = h.confirmed(0).await;
    h.git.git(
        &h.git.path,
        &[
            "remote",
            "add",
            "other",
            "https://github.com/Actual/Repository.git",
        ],
    );
    let reply = h
        .call(
            0,
            &name,
            "try {return await ws.pr.snapshot(4);} catch(e) {return e.message;}",
        )
        .await;
    assert!(
        reply
            .to_string()
            .contains(crate::repository_read_source::REFUSAL),
        "{reply}"
    );
    assert_eq!(h.http.count(), 0);
    h.git.git(&h.git.path, &["remote", "remove", "origin"]);
    intent_core::with_caller(Caller::Daemon, async {
        h.original
            .settings_update(
                json!([{"path":intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT,"value":""}]),
            )
            .await
            .unwrap();
        assert!(h.original.gitlab_repository_settled_connection().is_err());
        let captured = crate::repository_read_source::CapturedReview::capture(
            &h.original,
            h.git.workspace.id.clone(),
            4,
        );
        let crate::repository_read_source::ReadOutcome::Github(repo) =
            captured.read(&h.original).await.unwrap()
        else {
            panic!("positive local GitHub discovery")
        };
        assert_eq!(repo.owner, "actual");
        assert_eq!(repo.name, "repository");
    })
    .await;
    // This asserts local ordinary dispatch selection, not a GitHub provider call.
    assert_eq!(h.http.count(), 0);
    h.finish().await;
}

async fn native_transcript_tools(h: &NativeHarness) -> Vec<Value> {
    h.f.manager
        .services
        .store
        .get_agent_messages(&h.f.row.id, None)
        .await
        .unwrap()
        .into_iter()
        .flat_map(|m| m.content.as_array().unwrap().clone())
        .filter(|b| b["type"] == "tool_use")
        .collect()
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_prompt_transcript_uses_only_original_connection_exact_routes_and_preserves_result_names(
) {
    let h = NativeHarness::new("3.0", true, false).await;
    let id = h.start().await;
    let alias = h.confirmed(0).await;
    assert!(h
        .call(0, &alias, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    let title = format!("mcp__{alias}__workspace_api");
    let foreign = "mcp__foreign__workspace_api";
    let nested = format!("{title}__nested");
    h.node.call("fixture/prompt-notes",json!({"notes":[
        {"sessionUpdate":"tool_call","toolCallId":"known","title":title,"status":"in_progress","rawInput":{"code":"return 1"}},
        {"sessionUpdate":"tool_call_update","toolCallId":"known","status":"completed","rawOutput":{"originalResult":"known"}},
        tool_update("foreign",foreign), tool_update("nested",&nested),
    ]})).await;
    {
        let mut notes = h.node.notes.lock().await;
        while notes.try_recv().is_ok() {}
        h.f.manager
            .services
            .run_prompt_turn_captured(
                &crate::agent_manager::runtime::ConnectionRuntime(&h.node.connection),
                &mut notes,
                &h.f.row.id,
                &h.f.row.workspace_id,
                &id,
                crate::provider_images::PreparedPrompt::new(vec![serde_json::from_value(
                    json!({"type":"text","text":"local scripted output"}),
                )
                .unwrap()])
                .await
                .unwrap(),
                None,
                Some(crate::agent_session::LocalPromptInput {
                    connection: &h.node.connection,
                    captured: None,
                    required: None,
                }),
                false,
            )
            .await
            .unwrap();
    }
    let tools = native_transcript_tools(&h).await;
    assert_eq!(tools.len(), 3);
    let known = tools.iter().find(|b| b["toolCallId"] == "known").unwrap();
    assert_eq!(known["name"], "workspace_api");
    assert_eq!(known["input"]["_acpTitle"], title);
    assert_eq!(
        tools.iter().find(|b| b["toolCallId"] == "foreign").unwrap()["name"],
        "foreign_workspace_api"
    );
    assert_eq!(
        tools.iter().find(|b| b["toolCallId"] == "nested").unwrap()["name"],
        format!("{alias}_workspace_api__nested")
    );
    let messages =
        h.f.manager
            .services
            .store
            .get_agent_messages(&h.f.row.id, None)
            .await
            .unwrap();
    assert!(messages
        .iter()
        .any(|m| m.content.to_string().contains("originalResult")));
    // The same literal alias arriving on another actual ACP connection has no registration.
    let other = NodePeer::new();
    other
        .call(
            "fixture/prompt-notes",
            json!({"notes":[tool_update("other-connection",&title)]}),
        )
        .await;
    {
        let mut notes = other.notes.lock().await;
        h.f.manager
            .services
            .run_prompt_turn_captured(
                &crate::agent_manager::runtime::ConnectionRuntime(&other.connection),
                &mut notes,
                &h.f.row.id,
                &h.f.row.workspace_id,
                &id,
                crate::provider_images::PreparedPrompt::new(vec![serde_json::from_value(
                    json!({"type":"text","text":"foreign connection"}),
                )
                .unwrap()])
                .await
                .unwrap(),
                None,
                Some(crate::agent_session::LocalPromptInput {
                    connection: &other.connection,
                    captured: None,
                    required: None,
                }),
                false,
            )
            .await
            .unwrap();
    }
    let tools = native_transcript_tools(&h).await;
    assert_eq!(
        tools
            .iter()
            .find(|b| b["toolCallId"] == "other-connection")
            .unwrap()["name"],
        format!("{alias}_workspace_api")
    );
    assert_eq!(h.f.writes().await, 1);
    assert!(h
        .call(0, &alias, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    h.origin.retire();
    other.finish().await;
    h.node.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_idle_wake_and_zero_settle_transcripts_keep_captured_connection_routes() {
    let h = NativeHarness::new("3.0", true, false).await;
    let id = h.start().await;
    let alias = h.confirmed(0).await;
    assert!(h
        .call(0, &alias, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    let title = format!("mcp__{alias}__workspace_api");
    {
        let mut notes = h.node.notes.lock().await;
        while notes.try_recv().is_ok() {}
    }
    h.node
        .call(
            "fixture/note",
            json!({"sessionId":id,"update":tool_update("wake",&title)}),
        )
        .await;
    assert!(
        h.f.manager
            .wake_listener_tick(&h.f.row.id, &h.f.row.workspace_id)
            .await
    );
    tokio::time::timeout(fixture_wait(), async {
        loop {
            if !h.f.manager.is_busy(&h.f.row.id) && !native_transcript_tools(&h).await.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        native_transcript_tools(&h).await[0]["name"],
        "workspace_api"
    );
    // Drive the same zero-settle path used by a wake tick which loses its busy
    // claim, with a later notification already buffered for the prompt owner.
    h.node
        .call(
            "fixture/note",
            json!({"sessionId":id,"update":tool_update("zero",&title)}),
        )
        .await;
    h.node.call("fixture/note",json!({"sessionId":id,"update":tool_update("left-buffered","mcp__user__workspace_api")})).await;
    let (notes, routes) = {
        let handles = h.f.manager.handles.lock().unwrap();
        let original = &handles[&h.f.row.id];
        (
            original.execution.runtime.notifications(),
            original
                .execution
                .connection()
                .unwrap()
                .callback_tool_routes(),
        )
    };
    {
        let mut notes = notes.lock().await;
        let first = notes.try_recv().unwrap();
        h.f.manager
            .services
            .run_harness_wake_turn_with_routes(
                &mut notes,
                first,
                &h.f.row.id,
                &h.f.row.workspace_id,
                Duration::ZERO,
                routes,
            )
            .await;
        assert_eq!(
            notes.try_recv().unwrap().params["update"]["toolCallId"],
            "left-buffered"
        );
    }
    let tools = native_transcript_tools(&h).await;
    assert_eq!(tools.len(), 2);
    assert!(tools.iter().all(|b| b["name"] == "workspace_api"));
    assert!(current(&callback(&h.origin).unwrap().capture(), h.f.caller()).await);
    assert!(h
        .call(0, &alias, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    h.origin.retire();
    h.node.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_cache_hit_keeps_original_ledger_without_second_provider_read() {
    let control = Arc::new(NativeControl::default());
    let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
    h.start().await;
    let gate = control.at(Boundary::HostPromise, true);
    let task = h.call_task(
        0,
        &h.confirmed(0).await,
        "await ws.pr.snapshot(4); return await ws.pr.snapshot(4);",
    );
    gate.wait_reached().await;
    let first = h.http.count();
    assert!(first > 0);
    gate.release();
    let reply = task.await.unwrap();
    assert!(reply.to_string().contains("actual review"), "{reply}");
    assert_eq!(
        h.http.count(),
        first,
        "same original cache hit must not dispatch a second provider read"
    );
    assert!(
        control
            .events
            .lock()
            .unwrap()
            .contains(&(Boundary::TcpResponse, 3)),
        "lazy read and both original calls remain obligations"
    );
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn confirmed_read_hard_stop_retires_delivery_but_keeps_accepted_ordinary_result_route() {
    let h = NativeHarness::new("3.0", true, false).await;
    h.start().await;
    let name = h.confirmed(0).await;
    assert!(h
        .call(0, &name, "return await ws.pr.snapshot(4);")
        .await
        .to_string()
        .contains("actual review"));
    let original = callback(&h.origin).unwrap().capture();
    let endpoint = h.origin.state.lock().unwrap().endpoint.clone().unwrap();
    assert!(h.f.manager.stop(&h.f.row.id).await);
    assert!(!current(&original, h.f.caller()).await);
    assert!(endpoint.bridge.lock().unwrap().is_none());
    let before = h.http.count();
    let denied = h
        .call(
            0,
            &name,
            "try {return await ws.pr.snapshot(4);} catch(e) {return e.message;}",
        )
        .await;
    assert!(
        denied
            .to_string()
            .contains("Addressed review monitoring unavailable"),
        "{denied}"
    );
    assert_eq!(h.http.count(), before);
    assert!(h
        .call(
            0,
            &name,
            "return 'ordinary completion on accepted old socket';"
        )
        .await
        .to_string()
        .contains("ordinary completion on accepted old socket"));
    assert_eq!(h.f.writes().await, 1);
    h.finish().await;
}

// Combined alias coverage uses the delivered original manager endpoint. All
// helpers above, the production decorator and the imported aliases stay exact.
mod confirmed_aliases {
    use super::*;

    const MR: &str = "/api/v4/projects/group%2Fproject/merge_requests/4";

    fn expression(namespace: &str, raw: bool) -> String {
        if raw {
            format!("host({{method:'{namespace}.snapshot',args:{{prNumber:4}}}})")
        } else {
            format!("ws.{namespace}.snapshot(4)")
        }
    }

    fn json_result(reply: &Value) -> Value {
        // The retained Query's MCP client returns CallToolResult directly.
        assert_eq!(reply["isError"], false, "{reply}");
        let text = reply["content"][0]["text"].as_str().unwrap();
        let encoded: String = serde_json::from_str(text).unwrap();
        serde_json::from_str(&encoded).unwrap()
    }

    fn delivery_refused(reply: &Value) {
        assert_eq!(
            reply,
            &json!({"content":[{"type":"text","text":"Private result delivery refused"}],"isError":true}),
            "{reply}"
        );
    }

    fn no_spill(h: &NativeHarness) {
        h.auth
            .registry
            .apply(&[("workspaceApi.maxOutputChars".into(), json!(0))])
            .unwrap();
    }

    fn original_records(control: &NativeControl, h: &NativeHarness, count: usize) {
        let records = control.records.lock().unwrap();
        assert_eq!(records.len(), count);
        assert!(records
            .iter()
            .all(|record| Arc::ptr_eq(&record.request, &records[0].request)));
        assert!(records[0].request.retains(h.original.as_ref()));
    }

    async fn one_original_session(h: &NativeHarness) {
        let inspect = h.node.call("fixture/inspect", json!({})).await;
        assert_eq!(count_requests(&inspect, "session/new"), 1);
        assert_eq!(count_requests(&inspect, "session/load"), 0);
        assert_eq!(count_requests(&inspect, METHOD), 1);
        assert_eq!(inspect["initializations"], json!([1]));
        assert_eq!(h.f.writes().await, 1);
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_alias_public_raw_parity_reuses_original_cache() {
        for first in ["pr", "mr"] {
            for observed in [false, true] {
                let control = observed.then(|| Arc::new(NativeControl::default()));
                let h = NativeHarness::observed("3.0", true, false, control.clone(), None).await;
                no_spill(&h);
                h.start().await;
                let name = h.confirmed(0).await;
                let other = if first == "pr" { "mr" } else { "pr" };
                let code = format!(
                    "const first=await ws.{first}.snapshot(4);
                    return JSON.stringify({{same:ws.pr===ws.mr,values:[first,
                        await ws.{other}.snapshot(4),await {},await {}]}});",
                    expression("pr", true),
                    expression("mr", true)
                );
                let gate = control
                    .as_ref()
                    .map(|control| control.at(Boundary::HostPromise, true));
                let task = h.call_task(0, &name, &code);
                if let Some(gate) = &gate {
                    gate.wait_reached().await;
                    assert_eq!(h.http.count(), 4, "one complete original fetch");
                    gate.release();
                }
                let reply = task.await.unwrap();
                let value = json_result(&reply);
                assert_eq!(value["same"], true);
                let values = value["values"].as_array().unwrap();
                assert_eq!(values.len(), 4);
                assert!(values.windows(2).all(|pair| pair[0] == pair[1]));
                let snapshot = &values[0];
                assert_eq!(snapshot["repo"], "group/project");
                assert_eq!(snapshot["prNumber"], 4);
                assert_eq!(snapshot["title"], "actual review");
                assert_eq!(snapshot["resource"]["repository"]["provider"], "gitlab");
                assert_eq!(
                    snapshot["resource"]["repository"]["instanceBaseUrl"],
                    "https://gitlab.test/forge"
                );
                assert_eq!(snapshot["details"]["resource"], snapshot["resource"]);
                assert_eq!(snapshot["details"]["source"]["projectId"], "42");
                assert_eq!(snapshot["availability"]["checks"], "available");
                assert!(snapshot["requirements"].is_object());
                assert_eq!(h.http.count(), 4, "all later alias calls reuse the cache");
                assert_eq!(h.original.pr_cache.lock().unwrap().len(), 1);
                assert!(!reply.to_string().contains("stored-pat"));
                if let Some(control) = &control {
                    original_records(control, &h, 5);
                    assert_eq!(
                        control
                            .events
                            .lock()
                            .unwrap()
                            .iter()
                            .filter(|event| **event == (Boundary::TcpResponse, 5))
                            .count(),
                        1
                    );
                }
                one_original_session(&h).await;
                h.finish().await;
            }
        }
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_alias_mixed_names_share_one_acquisition_budget() {
        for count in [63, 64] {
            let control = Arc::new(NativeControl {
                budget_hosts: Some(Arc::new(BudgetHosts::default())),
                ..NativeControl::default()
            });
            let h = NativeHarness::quota(Some(control.clone())).await;
            no_spill(&h);
            h.start().await;
            let code = format!(
                "const calls=[()=>ws.pr.snapshot(4),()=>ws.mr.snapshot(4),
                    ()=>{},()=>{}];
                for(let i=0;i<{count};i++) {{
                    try {{await calls[i%4]();}} catch(e) {{
                        try {{await calls[(i+1)%4]();}} catch(e) {{}}
                    }}
                }}
                return 'bounded mixed original success';",
                expression("pr", true),
                expression("mr", true)
            );
            let name = h.confirmed(0).await;
            let mut trace = BudgetRequestTrace::new(&control, "mixed-alias-budget", count);
            let reply = h.quota_call("mixed-alias-budget", 0, &name, &code).await;
            trace.returned = true;
            drop(trace);
            if count == 63 {
                assert!(reply.to_string().contains("bounded mixed original success"));
                original_records(&control, &h, 64);
                assert!(control
                    .events
                    .lock()
                    .unwrap()
                    .contains(&(Boundary::TcpResponse, 64)));
            } else {
                // Catching the 65th reservation or changing spelling cannot
                // discard the original poisoned ledger or allocate a new one.
                delivery_refused(&reply);
            }
            assert_eq!(
                h.http.count(),
                4,
                "refused reservations never acquire again"
            );
            assert_eq!(h.original.pr_cache.lock().unwrap().len(), 1);
            one_original_session(&h).await;
            h.finish().await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_alias_later_tcp_and_artifact_keep_original_obligations() {
        // Both mutations surround TCP/artifact admission. Attachment controls
        // add the missing mixed-alias effect check without a full cross product.
        let cases = [
            (Boundary::TcpResponse, false, false),
            (Boundary::TcpResponse, true, false),
            (Boundary::TcpResponse, false, true),
            (Boundary::TcpResponse, true, true),
            (Boundary::ArtifactStart, false, false),
            (Boundary::ArtifactStart, true, false),
            (Boundary::ArtifactStart, false, true),
            (Boundary::ArtifactStart, true, true),
            (Boundary::Attachments, false, false),
            (Boundary::Attachments, true, false),
        ];
        for (boundary, after, change_source) in cases {
            let control = Arc::new(NativeControl::default());
            let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
            h.auth
                .registry
                .apply(&[("workspaceApi.maxOutputChars".into(), json!(1000))])
                .unwrap();
            h.http
                .status("/api/v4/projects/group%2Fproject/merge_requests/99", 404);
            h.start().await;
            let name = h.confirmed(0).await;
            let first = if after { "mr" } else { "pr" };
            let other = if after { "pr" } else { "mr" };
            let output = match boundary {
                Boundary::ArtifactStart => "return 'original mixed output'.repeat(300);",
                Boundary::Attachments => "return {__mcpContentItems:[{type:'resource',resource:{uri:'fixture://original',mimeType:'application/json',text:JSON.stringify({title:'original mixed output'})}}]};",
                _ => "return 'original mixed output';",
            };
            let code = format!(
                "await ws.workspace.setStatusMessage('completed ordinary effect');
                await ws.{first}.snapshot(4);
                try {{await host({{method:'{other}.snapshot',args:{{prNumber:99}}}});}}
                catch(e) {{}}
                {output}"
            );
            let gate = control.at(boundary, after);
            let task = h.call_task(0, &name, &code);
            gate.wait_reached().await;
            let requests_before_retirement = h.http.count();
            assert!(
                requests_before_retirement > 4,
                "the caught error reached its original producer"
            );
            original_records(&control, &h, 4);
            let original_records = control.records.lock().unwrap().clone();
            let folder = h.git.dir.path().join("tool-outputs");
            assert!(
                !folder.exists(),
                "START admission precedes the artifact effect"
            );
            assert_eq!(
                h.original
                    .turn_attachments()
                    .pending_count_by_mime(&h.f.row.id, "application/json"),
                0
            );
            if change_source {
                h.git.git(
                    &h.git.path,
                    &[
                        "-c",
                        "user.name=Fixture",
                        "-c",
                        "user.email=fixture@example.invalid",
                        "commit",
                        "--allow-empty",
                        "-m",
                        "replacement head after mixed reads",
                    ],
                );
            } else {
                assert!(h.f.manager.interrupt(&h.f.row.id).await);
            }
            gate.release();
            let reply = task.await.unwrap();
            if boundary == Boundary::TcpResponse && after {
                assert_eq!(reply["isError"], false, "{reply}");
                assert!(reply.to_string().contains("original mixed output"));
            } else {
                delivery_refused(&reply);
            }
            assert_eq!(h.http.count(), requests_before_retirement);
            {
                let final_records = control.records.lock().unwrap();
                assert_eq!(final_records.len(), original_records.len());
                assert!(final_records
                    .iter()
                    .zip(&original_records)
                    .all(|(last, original)| {
                        // The observer allocates wrappers; these are the actual
                        // original objects retained inside each opaque record.
                        Arc::ptr_eq(&last.request, &original.request)
                            && Arc::ptr_eq(&last.operation, &original.operation)
                            && Arc::ptr_eq(&last.eligibility, &original.eligibility)
                    }));
            }
            assert_eq!(
                h.original
                    .store
                    .get_workspace(&h.git.workspace.id)
                    .await
                    .unwrap()
                    .status_message
                    .as_deref(),
                Some("completed ordinary effect")
            );
            assert_eq!(
                folder.exists(),
                boundary == Boundary::ArtifactStart && after
            );
            if folder.exists() {
                let files = std::fs::read_dir(&folder)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(files.len(), 1);
                assert!(std::fs::read_to_string(files[0].path())
                    .unwrap()
                    .contains("original mixed output"));
            }
            assert_eq!(
                h.original
                    .turn_attachments()
                    .pending_count_by_mime(&h.f.row.id, "application/json"),
                usize::from(boundary == Boundary::Attachments && after)
            );
            one_original_session(&h).await;
            h.finish().await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_alias_partial_quota_preserves_original_public_outcome() {
        let mut results = Vec::new();
        for first in ["pr", "mr"] {
            let control = Arc::new(NativeControl::default());
            let h = NativeHarness::observed("3.0", true, false, Some(control.clone()), None).await;
            no_spill(&h);
            h.http.status(&format!("{MR}/approvals"), 429);
            h.start().await;
            let other = if first == "pr" { "mr" } else { "pr" };
            let code = format!(
                "const first=await ws.{first}.snapshot(4);
                const errors=[];
                try {{await ws.{other}.snapshot(4);}} catch(e) {{errors.push(e.message);}}
                try {{await {};}} catch(e) {{errors.push(e.message);}}
                return JSON.stringify({{first,errors}});",
                expression(first, true)
            );
            let gate = control.at(Boundary::HostPromise, true);
            let task = h.call_task(0, &h.confirmed(0).await, &code);
            gate.wait_reached().await;
            // MR, project, approvals; original quota prevents discussions.
            assert_eq!(h.http.count(), 3);
            gate.release();
            let reply = task.await.unwrap();
            let value = json_result(&reply);
            let snapshot = &value["first"];
            assert_eq!(snapshot["title"], "actual review");
            assert_eq!(snapshot["availability"]["approvals"], "rate-limited");
            assert_eq!(snapshot["availability"]["discussions"], "rate-limited");
            assert_eq!(snapshot["reviews"]["approvals"], Value::Null);
            assert_eq!(snapshot["availability"]["checks"], "available");
            assert!(snapshot.get("pausedUntil").is_none());
            assert!(h.original.sweep_rate_limit_paused_until().await.is_none());
            let errors = value["errors"].as_array().unwrap();
            assert_eq!(errors.len(), 2);
            assert_eq!(errors[0], errors[1]);
            assert!(errors[0].as_str().unwrap().contains("Backoff"));
            assert_eq!(h.http.count(), 3, "neither alias retries HTTP");
            assert_eq!(h.original.pr_cache.lock().unwrap().len(), 1);
            original_records(&control, &h, 6);
            assert!(control
                .events
                .lock()
                .unwrap()
                .contains(&(Boundary::TcpResponse, 6)));
            assert!(!reply.to_string().contains("stored-pat"));
            one_original_session(&h).await;
            results.push(value);
            h.finish().await;
        }
        assert_eq!(results[0], results[1]);
        // Numeric raw quota receipts remain separately inherited producer proof;
        // public availability and HTTP counts are not an observation of them.
    }
}

mod live_context {
    use super::*;
    use crate::agent_manager::{OriginalTurn, TurnOptions};
    use intent_store::{RepositorySelectionChange, RepositorySelectionWriteResult};

    const FACTS: &str = "[Repository facts — inert JSON lines]";

    async fn select(h: &NativeHarness, change: RepositorySelectionChange) {
        let old = h
            .original
            .store
            .repository_selection_snapshot(&h.git.root())
            .await
            .unwrap();
        let result = h
            .original
            .store
            .write_repository_selection(&old, change)
            .await;
        assert!(matches!(
            result.result.unwrap(),
            RepositorySelectionWriteResult::Applied(_)
                | RepositorySelectionWriteResult::Unchanged(_)
        ));
    }
    async fn selected(control: Option<Arc<NativeControl>>) -> NativeHarness {
        let h = NativeHarness::observed("3.0", true, false, control, None).await;
        select(&h, RepositorySelectionChange::Automatic).await;
        h
    }
    fn owner(h: &NativeHarness) -> Arc<RepositoryContextOwner> {
        h.origin
            .state
            .lock()
            .unwrap()
            .endpoint
            .as_ref()
            .unwrap()
            .live
            .as_ref()
            .unwrap()
            .owner
            .as_ref()
            .unwrap()
            .clone()
    }
    async fn daemon<T: Send + 'static>(
        h: &NativeHarness,
        body: impl std::future::Future<Output = T> + Send + 'static,
    ) -> T {
        intent_core::spawn_daemon(crate::execution_call::background_execution(
            h.original.as_ref().clone(),
            None,
            body,
        ))
        .await
        .unwrap()
    }
    async fn capture(h: &NativeHarness) -> OriginalTurn {
        let f = h.f.clone();
        daemon(h, async move {
            assert_eq!(intent_core::current_caller(), Some(Caller::Daemon));
            let turn = f.manager.capture_turn(&f.row.id).unwrap();
            assert!(turn
                .prompt
                .as_ref()
                .unwrap()
                .captured
                .as_ref()
                .unwrap()
                .is_ok());
            turn
        })
        .await
    }
    async fn dispatch(
        h: &NativeHarness,
        id: &str,
        turn: OriginalTurn,
        text: &str,
    ) -> intent_core::Result<intent_acp::session::StopReason> {
        let f = h.f.clone();
        let id = id.to_owned();
        let text = text.to_owned();
        daemon(h, async move {
            let prompt = serde_json::from_value(json!([{"type":"text","text":text}])).unwrap();
            let prompt = crate::provider_images::PreparedPrompt::new(prompt).await?;
            f.manager
                .run_turn_owned(&f.row.id, &f.row.workspace_id, &id, prompt, None, turn)
                .await
        })
        .await
    }
    async fn prompts(h: &NativeHarness) -> Vec<Value> {
        serde_json::from_value(h.node.call("fixture/prompts", json!({})).await).unwrap()
    }
    async fn worker(h: &NativeHarness, text: &str) {
        // Real spawn_worker -> spawn_daemon -> retry_spawn_owned -> captured
        // dispatch. The already-running native peer is explicitly scripted.
        let row = h.f.stored().await;
        let settings = h.original.effective_settings();
        let workspace = h
            .original
            .store
            .get_workspace(&row.workspace_id)
            .await
            .unwrap();
        let resolved =
            crate::agent_manager::resolve_spawn(&row, Some(&workspace), &settings, None).unwrap();
        {
            let mut map = h.f.manager.handles.lock().unwrap();
            let handle = map.get_mut(&row.id).unwrap();
            handle.spawned_model = resolved.model;
            handle.spawned_provider = resolved.provider.command.into();
        }
        h.f.manager
            .send_message(
                row.id.clone(),
                row.workspace_id.clone(),
                text.into(),
                None,
                TurnOptions::default(),
            )
            .await
            .unwrap();
        tokio::time::timeout(fixture_wait(), async {
            loop {
                if !h.f.manager.is_busy(&row.id) && !h.f.manager.slots.has_workers() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual manager worker settles");
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_original_manager_mcp_public_cache_and_unresolved_facts() {
        let h = selected(None).await;
        let secrets = std::fs::read(h.original.gitlab_secret_store.path()).unwrap();
        h.start().await;
        let original = owner(&h);
        assert!(Arc::ptr_eq(&original.services, &h.original));
        assert!(h
            .original
            .store
            .shares_repository_lifecycle_domain(&h.git.store));
        let name = h.confirmed(0).await;
        let first = h.call(0, &name, "return await ws.pr.snapshot(4);").await;
        assert!(first.to_string().contains("actual review"), "{first}");
        assert!(first.to_string().contains(FACTS), "{first}");
        let requests = h.http.count();
        assert!(requests > 0);
        // The original cache is request-scoped. Two calls in the next
        // invocation acquire only the same four HTTP responses as the first.
        let cached = h
            .call(
                0,
                &name,
                "await ws.pr.snapshot(4); return await ws.pr.snapshot(4);",
            )
            .await;
        assert!(cached.to_string().contains(FACTS), "{cached}");
        assert_eq!(h.http.count(), requests * 2);
        let requests = h.http.count();
        select(
            &h,
            RepositorySelectionChange::ExplicitRemote {
                remote_name: "missing-real-choice".into(),
            },
        )
        .await;
        let unresolved = h.call(0, &name, "return 'ordinary-unresolved';").await;
        assert!(unresolved.to_string().contains(FACTS), "{unresolved}");
        assert!(
            unresolved.to_string().contains("selectionRequired"),
            "{unresolved}"
        );
        assert_eq!(h.http.count(), requests);
        assert_eq!(
            std::fs::read(h.original.gitlab_secret_store.path()).unwrap(),
            secrets
        );
        assert_eq!(h.f.writes().await, 1);
        h.finish().await;
        original.drain_jobs().await;
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_successful_zero_pending_absent_and_failed_never_conflate() {
        let control = Arc::new(NativeControl::default());
        let h = selected(Some(control.clone())).await;
        h.start().await;
        let reply = h
            .call(0, &h.confirmed(0).await, "return 'sealed-zero-result';")
            .await;
        assert!(reply.to_string().contains(FACTS), "{reply}");
        assert!(reply.to_string().contains("sealed-zero-result"));
        assert!(control
            .optional_events
            .lock()
            .unwrap()
            .contains(&(Boundary::TcpResponse, 0)));
        assert_eq!(h.http.count(), 0);
        let captures = control.optional_captures.load(Ordering::SeqCst);
        for name in ["workspace-mcp", "user-kept"] {
            let ordinary = h.call(0, name, "return 'unqualified-ordinary';").await;
            assert!(ordinary.to_string().contains("unqualified-ordinary"));
            assert!(!ordinary.to_string().contains(FACTS));
        }
        assert_eq!(captures, control.optional_captures.load(Ordering::SeqCst));
        h.finish().await;
        let failed = NativeHarness::new("3.0", true, true).await;
        failed.start().await;
        let reply = failed
            .call(
                0,
                &failed.confirmed(0).await,
                "try { await ws.pr.snapshot(4); } catch(e) {} return 'caught-not-a-zero-proof';",
            )
            .await;
        assert!(!reply.to_string().contains(FACTS));
        // No original read scope was ever installed, so this caught error
        // precedes qualified acquisition. Its ordinary result stays ordinary.
        assert!(
            reply.to_string().contains("caught-not-a-zero-proof"),
            "{reply}"
        );
        assert_eq!(failed.http.count(), 0);
        failed.finish().await;

        let qualified = NativeHarness::quota(None).await;
        select(&qualified, RepositorySelectionChange::Automatic).await;
        qualified.start().await;
        // One lazy read plus 64 calls overflows the real original ledger.
        // Catching the acquisition error cannot manufacture a successful zero.
        let refused = qualified.quota_call("context-failed-seal", 0, &qualified.confirmed(0).await,
            "for(let i=0;i<64;i++){try{await ws.pr.snapshot(4);}catch(e){}} return 'must-not-escape-failed-seal';").await;
        assert!(
            refused
                .to_string()
                .contains("Private result delivery refused"),
            "{refused}"
        );
        assert!(!refused.to_string().contains("must-not-escape-failed-seal"));
        assert!(!refused.to_string().contains(FACTS));
        assert_eq!(qualified.http.count(), 4);
        qualified.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_actual_daemon_worker_and_continuation_retain_original_transport() {
        let h = selected(None).await;
        // The scripted child already exists; actual ensure/start confirms its
        // first session and carries that capture through the real worker.
        worker(&h, "first real manager message").await;
        let id = h.f.stored().await.acp_session_id.unwrap();
        let first = prompts(&h).await;
        assert_eq!(first.len(), 1);
        assert_eq!(first[0]["params"]["sessionId"], id);
        assert!(first[0].to_string().contains(FACTS), "{}", first[0]);
        h.git.git(
            &h.git.path,
            &[
                "remote",
                "add",
                "second",
                "https://github.com/team/continuation.git",
            ],
        );
        select(
            &h,
            RepositorySelectionChange::ExplicitRemote {
                remote_name: "second".into(),
            },
        )
        .await;
        worker(&h, "subsequent actual continuation").await;
        let frames = prompts(&h).await;
        assert_eq!(frames.len(), 2);
        assert_ne!(frames[0]["id"], frames[1]["id"]);
        assert_eq!(frames[1]["params"]["sessionId"], id);
        assert!(frames[1].to_string().contains(FACTS), "{}", frames[1]);
        assert!(
            frames[1].to_string().contains("team/continuation"),
            "{}",
            frames[1]
        );
        assert!(!frames[0].to_string().contains("team/continuation"));
        assert_eq!(h.http.count(), 0);
        assert_eq!(h.f.writes().await, 1);
        let inspect = h.node.call("fixture/inspect", json!({})).await;
        assert_eq!(count_requests(&inspect, "session/new"), 1);
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_actual_created_current_reaches_original_guidance_boundary() {
        let h = NativeHarness::observed("<created>", true, false, None, None).await;
        let created = h.f.stored().await;
        assert_eq!(
            created.harness_version,
            intent_core::CURRENT_HARNESS_VERSION
        );
        assert!(created.harness_features.is_some());
        select(&h, RepositorySelectionChange::Automatic).await;
        let id = h.start().await;
        let name = h.confirmed(0).await;
        let reply = h.call(0, &name, "return await ws.pr.snapshot(4);").await;
        assert!(reply.to_string().contains("actual review"), "{reply}");
        assert!(reply.to_string().contains(FACTS), "{reply}");
        let http = h.http.count();
        assert!(http > 0);
        dispatch(&h, &id, capture(&h).await, "actual created prompt")
            .await
            .unwrap();
        let frames = prompts(&h).await;
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["params"]["sessionId"], id);
        assert!(frames[0].to_string().contains(FACTS));
        assert!(frames[0]
            .to_string()
            .contains("Qualified monitoring is prepared but production-disabled"));
        assert_eq!(
            h.http.count(),
            http,
            "prompt facts acquire no private review"
        );
        let saved = h.f.stored().await;
        assert_eq!(saved.harness_version, created.harness_version);
        assert_eq!(saved.harness_features, created.harness_features);
        let full = h
            .original
            .agent_get_session_op(created.id.clone())
            .await
            .unwrap();
        assert_eq!(full.harness_version, intent_core::CURRENT_HARNESS_VERSION);
        assert_eq!(full.harness_features, created.harness_features);
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_saved_legacy_and_disabled_outbound_messages_remain_ordinary() {
        for (stamp, enabled) in [
            ("2.9", true),
            ("<missing>", true),
            ("future-unknown", true),
            ("3.0", false),
        ] {
            let control = Arc::new(NativeControl::default());
            let h =
                NativeHarness::observed(stamp, enabled, false, Some(control.clone()), None).await;
            let first = h.start().await;
            if stamp == "<missing>" {
                assert_ne!(h.f.stored().await.harness_version, "3.0");
            }
            assert!(h.origin.state.lock().unwrap().endpoint.is_none());
            for id in [first, h.start().await] {
                let f = h.f.clone();
                daemon(&h, async move {
                    let prompt = serde_json::from_value(
                        json!([{"type":"text","text":"unchanged historical prompt"}]),
                    )
                    .unwrap();
                    f.manager
                        .run_turn(&f.row.id, &f.row.workspace_id, &id, prompt, None)
                        .await
                        .unwrap();
                })
                .await;
            }
            h.recreate();
            let id = h.start().await;
            let f = h.f.clone();
            daemon(&h, async move {
                let prompt = serde_json::from_value(
                    json!([{"type":"text","text":"unchanged historical prompt"}]),
                )
                .unwrap();
                f.manager
                    .run_turn(&f.row.id, &f.row.workspace_id, &id, prompt, None)
                    .await
                    .unwrap();
            })
            .await;
            let frames = prompts(&h).await;
            assert_eq!(frames.len(), 3);
            for frame in frames {
                assert_eq!(
                    frame["params"]["prompt"],
                    json!([{"type":"text","text":"unchanged historical prompt"}])
                );
            }
            assert_eq!(control.optional_captures.load(Ordering::SeqCst), 0);
            assert_eq!(h.http.count(), 0);
            assert_eq!(
                count_requests(&h.node.call("fixture/inspect", json!({})).await, METHOD),
                0
            );
            h.finish().await;
        }
    }

    async fn registered(h: &NativeHarness) -> intent_core::WorkspaceGitRoot {
        let path = h.node.scratch.path().join("optional-root");
        let repo = git2::Repository::init_opts(
            &path,
            git2::RepositoryInitOptions::new().initial_head("main"),
        )
        .unwrap();
        let oid = repo.index().unwrap().write_tree().unwrap();
        let tree = repo.find_tree(oid).unwrap();
        let sig = git2::Signature::now("Fixture", "fixture@example.invalid").unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, "registered fixture", &tree, &[])
            .unwrap();
        let row=serde_json::from_value(json!({"id":intent_core::WorkspaceGitRootId::new(),"workspaceId":h.f.row.workspace_id,"path":path,"source":"agent","registeredByAgentIds":[h.f.row.id],"createdAt":"2026-09-28T00:00:00Z","updatedAt":"2026-09-28T00:00:00Z"})).unwrap();
        h.original
            .store
            .upsert_workspace_git_root(&row)
            .await
            .unwrap()
            .0
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_first_failure_and_equal_id_replacement_keep_original_binding() {
        let failed = NativeHarness::new("3.0", true, true).await;
        failed.start().await;
        let endpoint = failed
            .origin
            .state
            .lock()
            .unwrap()
            .endpoint
            .clone()
            .unwrap();
        let live = endpoint.live.as_ref().unwrap();
        assert!(live.owner.is_err());
        assert!(RepositoryReadOwner::capture(failed.original.clone()).is_ok());
        let origin = failed.origin.clone();
        let connection = failed.node.connection.clone();
        let mut original = daemon(&failed, async move {
            origin.capture_prompt(&connection).unwrap()
        })
        .await;
        assert!(original.captured.as_ref().unwrap().is_err());
        assert!(daemon(&failed, async move { original.prepare().await })
            .await
            .is_none());
        failed.finish().await;

        let h = selected(None).await;
        let old_id = h.start().await;
        let old_owner = owner(&h);
        let original = capture(&h).await;
        let (replacement, new_origin) = h.replacement().await;
        let f = h.f.clone();
        let path = h.git.path.clone();
        let started = daemon(&h, async move {
            f.manager
                .start_session_owned(
                    &f.row.id,
                    path,
                    intent_providers::provider_config("claude-code"),
                )
                .await
                .unwrap()
        })
        .await;
        assert_eq!(started.session_id, old_id);
        assert!(!Arc::ptr_eq(&started.turn.origin, &h.origin));
        assert!(Arc::ptr_eq(&started.turn.origin, &new_origin));
        assert!(Arc::ptr_eq(
            started.turn.connection.as_ref().unwrap(),
            &replacement.connection
        ));
        let new_owner = new_origin
            .state
            .lock()
            .unwrap()
            .endpoint
            .as_ref()
            .unwrap()
            .live
            .as_ref()
            .unwrap()
            .owner
            .as_ref()
            .unwrap()
            .clone();
        assert!(!Arc::ptr_eq(&old_owner, &new_owner));
        dispatch(&h, &old_id, original, "old captured transport")
            .await
            .unwrap();
        assert!(!prompts(&h).await[0].to_string().contains(FACTS));
        dispatch(
            &h,
            &started.session_id,
            started.turn,
            "fresh original transport",
        )
        .await
        .unwrap();
        let frames = replacement.call("fixture/prompts", json!({})).await;
        assert_eq!(frames.as_array().unwrap().len(), 1);
        assert!(frames[0].to_string().contains(FACTS), "{frames}");
        assert_eq!(prompts(&h).await.len(), 1);
        old_owner.drain_jobs().await;
        new_origin.retire();
        replacement.finish().await;
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_load_and_failed_load_new_keep_original_producers_and_capture() {
        let h = selected(None).await;
        let first = h.start().await;
        let old = capture(&h).await;
        let old_owner = owner(&h);
        let f = h.f.clone();
        let path = h.git.path.clone();
        let loaded = daemon(&h, async move {
            f.manager
                .start_session_owned(
                    &f.row.id,
                    path,
                    intent_providers::provider_config("claude-code"),
                )
                .await
                .unwrap()
        })
        .await;
        assert_eq!(loaded.session_id, first);
        assert_eq!(h.f.writes().await, 1);
        dispatch(&h, &first, old, "old before load").await.unwrap();
        assert!(!prompts(&h).await[0].to_string().contains(FACTS));
        dispatch(&h, &loaded.session_id, loaded.turn, "loaded original")
            .await
            .unwrap();
        assert!(prompts(&h).await[1].to_string().contains(FACTS));
        // Script an error for the original session/load RPC; the unchanged
        // manager fallback must produce and settle exactly one session/new.
        h.node
            .call("fixture/fail-load", json!({"sessionId":first}))
            .await;
        let f = h.f.clone();
        let path = h.git.path.clone();
        let recreated = daemon(&h, async move {
            f.manager
                .start_session_owned(
                    &f.row.id,
                    path,
                    intent_providers::provider_config("claude-code"),
                )
                .await
                .unwrap()
        })
        .await;
        assert_ne!(recreated.session_id, first);
        assert_eq!(h.f.writes().await, 2);
        dispatch(
            &h,
            &recreated.session_id,
            recreated.turn,
            "fallback new original",
        )
        .await
        .unwrap();
        assert!(prompts(&h).await[2].to_string().contains(FACTS));
        let inspect = h.node.call("fixture/inspect", json!({})).await;
        assert_eq!(count_requests(&inspect, "session/new"), 2);
        assert_eq!(count_requests(&inspect, "session/load"), 2);
        assert_eq!(count_requests(&inspect, METHOD), 3);
        old_owner.drain_jobs().await;
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_optional_root_omits_but_required_selection_refuses_completed_effect()
    {
        for required in [false, true] {
            let c = Arc::new(NativeControl::default());
            let h = selected(Some(c.clone())).await;
            let root = registered(&h).await;
            h.start().await;
            let gate = c.at(Boundary::TcpResponse, false);
            let task=h.call_task(0,&h.confirmed(0).await,"await ws.workspace.setStatusMessage('completed context effect'); await ws.pr.snapshot(4); return 'original context result';");
            gate.wait_reached().await;
            assert!(c
                .optional_events
                .lock()
                .unwrap()
                .contains(&(Boundary::TcpResponse, 2)));
            if required {
                select(
                    &h,
                    RepositorySelectionChange::ExplicitRemote {
                        remote_name: "missing-now".into(),
                    },
                )
                .await;
            } else {
                h.original
                    .store
                    .delete_workspace_git_root(&root.id)
                    .await
                    .unwrap();
            }
            gate.release();
            let reply = task.await.unwrap();
            assert_eq!(
                h.original
                    .store
                    .get_workspace(&h.f.row.workspace_id)
                    .await
                    .unwrap()
                    .status_message
                    .as_deref(),
                Some("completed context effect")
            );
            assert!(!reply.to_string().contains(FACTS), "{reply}");
            assert_eq!(
                reply.to_string().contains("original context result"),
                !required,
                "{reply}"
            );
            if required {
                assert!(
                    reply
                        .to_string()
                        .contains("Private result delivery refused"),
                    "{reply}"
                );
            }
            h.finish().await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_settings_and_provider_changes_distinguish_optional_from_required() {
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT,
        };
        for mode in ["settings", "refresh", "replacement"] {
            let c = Arc::new(NativeControl::default());
            let h = selected(Some(c.clone())).await;
            if mode == "refresh" {
                h.original
                    .gitlab_secret_store
                    .store(REFRESH_SECRET_ACCOUNT, "refresh-old")
                    .unwrap();
                let expiry = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs()
                    + 7200;
                h.original
                    .gitlab_secret_store
                    .store(EXPIRES_AT_SECRET_ACCOUNT, &expiry.to_string())
                    .unwrap();
                h.original
                    .reconcile_gitlab_repository_binding()
                    .await
                    .unwrap();
            }
            h.start().await;
            let initial = h.auth.request();
            let gate = c.at(Boundary::TcpResponse, false);
            let task = h.call_task(
                0,
                &h.confirmed(0).await,
                "await ws.pr.snapshot(4);return 'completed required provider result';",
            );
            gate.wait_reached().await;
            let services = h.original.clone();
            let host = h.http.fixture.host.clone();
            daemon(&h,async move {
                match mode {
                    "settings" => {services.settings_update(json!([{"path":"git.autoCommit","value":false}])).await.unwrap();}
                    "refresh" => {
                        crate::source_control_auth_ops::repository_owner::secret_reader::tests::refresh_original(&services,&host).await;
                    }
                    _ => {services.settings_update(json!([{"path":intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT,"value":"replacement-token"}])).await.unwrap();}
                }
            }).await;
            if mode == "refresh" {
                let now = h.auth.request();
                assert_eq!(initial.binding, now.binding);
                assert!(now.secret_revision > initial.secret_revision);
            }
            gate.release();
            let reply = task.await.unwrap();
            assert!(!reply.to_string().contains(FACTS), "{mode}: {reply}");
            assert_eq!(
                reply
                    .to_string()
                    .contains("completed required provider result"),
                mode != "replacement",
                "{mode}: {reply}"
            );
            if mode == "replacement" {
                assert!(
                    reply
                        .to_string()
                        .contains("Private result delivery refused"),
                    "{reply}"
                );
            }
            h.finish().await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_queued_prompt_and_full_original_writer_keep_original_id() {
        for writer in [false, true] {
            let h = selected(None).await;
            let id = h.start().await;
            let original = capture(&h).await;
            let notes = if writer {
                None
            } else {
                Some(h.node.notes.lock().await)
            };
            if writer {
                h.node.writer.block();
                h.node
                    .connection
                    .notify("fixture/ignore", json!({}))
                    .await
                    .unwrap();
                h.node.writer.reached().await;
                let mut filled = 0;
                loop {
                    let mut notification =
                        Box::pin(h.node.connection.notify("fixture/ignore", json!({})));
                    let queued = std::future::poll_fn(|cx| {
                        std::task::Poll::Ready(
                            match std::future::Future::poll(notification.as_mut(), cx) {
                                std::task::Poll::Ready(result) => {
                                    result.unwrap();
                                    true
                                }
                                std::task::Poll::Pending => false,
                            },
                        )
                    })
                    .await;
                    if !queued {
                        break;
                    }
                    filled += 1;
                    assert!(filled <= 256);
                }
                assert!(filled > 0);
            }
            let f = h.f.clone();
            let session = id.clone();
            let (entered, ready) = tokio::sync::oneshot::channel();
            let task = intent_core::spawn_daemon(crate::execution_call::background_execution(
                h.original.as_ref().clone(),
                None,
                async move {
                    let blocks = serde_json::from_value(
                        json!([{"type":"text","text":"original queued prompt"}]),
                    )
                    .unwrap();
                    if writer {
                        // Direct writer companion: actual manager-owned capture
                        // and original Connection, using only public ACP APIs.
                        let mut original = original;
                        let guidance = original.prompt.as_mut().unwrap().prepare().await;
                        assert!(guidance.is_some());
                        let activity = intent_acp::session::ActivityTracker::new();
                        let mut waiting = Box::pin(intent_acp::session::prompt_with_guidance(
                            original.connection.as_ref().unwrap(),
                            &session,
                            blocks,
                            &activity,
                            guidance,
                        ));
                        std::future::poll_fn(|cx| {
                            assert!(std::future::Future::poll(waiting.as_mut(), cx).is_pending());
                            std::task::Poll::Ready(())
                        })
                        .await;
                        entered.send(()).unwrap();
                        waiting
                            .await
                            .map(|_| ())
                            .map_err(|e| intent_core::Error::Internal(e.to_string()))
                    } else {
                        entered.send(()).unwrap();
                        f.manager
                            .run_turn_owned(
                                &f.row.id,
                                &f.row.workspace_id,
                                &session,
                                crate::provider_images::PreparedPrompt::new(blocks).await?,
                                None,
                                original,
                            )
                            .await
                            .map(|_| ())
                    }
                },
            ));
            ready.await.unwrap();
            h.origin.interrupt_requests();
            drop(notes);
            h.node.writer.resume();
            task.await.unwrap().unwrap();
            let frames = prompts(&h).await;
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0]["params"]["sessionId"], id);
            assert_eq!(
                frames[0]["params"]["prompt"],
                json!([{"type":"text","text":"original queued prompt"}])
            );
            assert!(frames[0]["id"].is_number());
            dispatch(&h, &id, capture(&h).await, "fresh after old wait")
                .await
                .unwrap();
            assert!(prompts(&h).await[1].to_string().contains(FACTS));
            h.finish().await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_optional_contention_budget_and_owned_drain_preserve_base() {
        let h = selected(None).await;
        let id = h.start().await;
        let original_owner = owner(&h);
        let gate = PausePoint::new("native hold");
        let held = gate.clone();
        let path = h.git.path.clone();
        let locks = (*h.original.worktree_locks).clone();
        let holder = tokio::spawn(async move {
            locks
                .with_lock(&path, || async { held.pause().await })
                .await;
        });
        gate.wait_reached().await;
        dispatch(&h, &id, capture(&h).await, "ordinary despite busy Git")
            .await
            .unwrap();
        assert!(!prompts(&h).await[0].to_string().contains(FACTS));
        // Optional Git lock contention omits immediately; no queued read exists.
        original_owner.drain_jobs().await;
        gate.release();
        holder.await.unwrap();

        // The existing settings fixture holds the actual snapshot writer lock.
        // The real context worker blocks on its original snapshot read, even
        // after the bounded original prompt preparation waiter is dropped.
        let mut original = capture(&h).await;
        let held = crate::repository_context_live::tests::BlockingHold::new();
        let registry = h.auth.registry.clone();
        let block = held.clone();
        let holder = tokio::task::spawn_blocking(move || {
            registry.context_hold_snapshot_for_test(|| block.wait());
        });
        held.reached().await;
        let reading = Arc::new(tokio::sync::Notify::new());
        let arrived = reading.clone();
        original_owner.set_snapshot_probe(move || arrived.notify_one());
        let session = id.clone();
        let task = intent_core::spawn_daemon(crate::execution_call::background_execution(
            h.original.as_ref().clone(),
            None,
            async move {
                let guidance = original.prompt.as_mut().unwrap().prepare().await;
                assert!(guidance.is_none());
                let activity = intent_acp::session::ActivityTracker::new();
                let prompt = serde_json::from_value(
                    json!([{"type":"text","text":"base after bounded preparation"}]),
                )
                .unwrap();
                // Direct consuming-boundary companion, using the actual manager
                // capture and its original Connection. Ordinary Service settings
                // reads are intentionally outside this held settings-lock schedule.
                intent_acp::session::prompt_with_guidance(
                    original.connection.as_ref().unwrap(),
                    &session,
                    prompt,
                    &activity,
                    guidance,
                )
                .await
                .unwrap();
            },
        ));
        // Once the real job is reading the held snapshot it can never produce
        // facts. Only then does the budget run out, so the prompt goes without.
        tokio::time::timeout(fixture_wait(), reading.notified())
            .await
            .expect("the real context job reaches the held snapshot");
        h.facts_deadline.expire();
        task.await.unwrap();
        let frames = prompts(&h).await;
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[1]["params"]["sessionId"], id);
        assert!(!frames[1].to_string().contains(FACTS));
        h.origin.interrupt_requests();
        let mut draining = Box::pin(original_owner.drain_jobs());
        std::future::poll_fn(|cx| {
            assert!(
                std::future::Future::poll(draining.as_mut(), cx).is_pending(),
                "the real blocked snapshot job still owns its work"
            );
            std::task::Poll::Ready(())
        })
        .await;
        held.release();
        holder.await.unwrap();
        tokio::time::timeout(fixture_wait(), draining)
            .await
            .unwrap();
        dispatch(&h, &id, capture(&h).await, "fresh after real drain")
            .await
            .unwrap();
        assert!(prompts(&h).await[2].to_string().contains(FACTS));
        assert_eq!(h.http.count(), 0);
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_soft_interrupt_drop_hard_stop_and_fresh_sibling() {
        let h = selected(None).await;
        let id = h.start().await;
        let mut old = capture(&h).await;
        h.origin.interrupt_requests();
        assert!(daemon(
            &h,
            async move { old.prompt.as_mut().unwrap().prepare().await }
        )
        .await
        .is_none());
        let mut fresh = capture(&h).await;
        daemon(&h, async move {
            assert!(fresh.prompt.as_mut().unwrap().prepare().await.is_some());
            assert!(
                fresh.prompt.as_mut().unwrap().prepare().await.is_none(),
                "one consumed original capture"
            );
        })
        .await;
        dispatch(&h, &id, capture(&h).await, "still live after optional drop")
            .await
            .unwrap();
        assert!(prompts(&h).await[0].to_string().contains(FACTS));
        let stopped = capture(&h).await;
        assert!(h.f.manager.stop(&h.f.row.id).await);
        assert!(h.origin.capture_prompt(&h.node.connection).is_none());
        dispatch(&h, &id, stopped, "ordinary captured result after stop")
            .await
            .unwrap();
        assert!(!prompts(&h).await[1].to_string().contains(FACTS));
        let sibling = selected(None).await;
        let sibling_id = sibling.start().await;
        dispatch(
            &sibling,
            &sibling_id,
            capture(&sibling).await,
            "fresh sibling",
        )
        .await
        .unwrap();
        assert!(prompts(&sibling).await[0].to_string().contains(FACTS));
        sibling.finish().await;
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn confirmed_context_output_free_retry_has_new_capture_and_effect_errors_never_replay() {
        for mode in ["retry", "streamed", "consumer"] {
            let h = selected(None).await;
            let id = h.start().await;
            // Complete one ordinary turn to consume original session-start
            // notifications before asserting that the next attempt is output-free.
            dispatch(&h, &id, capture(&h).await, "completed warmup")
                .await
                .unwrap();
            assert_eq!(prompts(&h).await.len(), 1);
            let message = if mode == "consumer" {
                "scripted terminal consumer error"
            } else {
                "Internal error: fetch failed (ECONNRESET)"
            };
            h.node
                .call(
                    "fixture/prompt-faults",
                    json!({"errors":[message],"stream":mode=="streamed"}),
                )
                .await;
            let result = dispatch(
                &h,
                &id,
                capture(&h).await,
                "same prompt through ordinary retry rules",
            )
            .await;
            assert_eq!(result.is_ok(), mode == "retry", "{mode}: {result:?}");
            let frames = prompts(&h).await.into_iter().skip(1).collect::<Vec<_>>();
            assert_eq!(frames.len(), if mode == "retry" { 2 } else { 1 });
            // The warmup delivered the unchanged facts to this session (#10786).
            for frame in &frames {
                assert_eq!(frame["params"]["sessionId"], id);
                assert!(!frame.to_string().contains(FACTS), "{mode}: {frame}");
            }
            if mode == "retry" {
                assert_ne!(frames[0]["id"], frames[1]["id"]);
            }
            assert_eq!(h.f.writes().await, 1);
            h.finish().await;
        }
    }
}

#[cfg(unix)]
mod normal_launch {
    use super::*;

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_busy_worker_handoff_preserves_original_authority() {
        for retire in ["never", "source", "account"] {
            let h = NormalHarness::new(None, json!({})).await;
            h.http.set_monitor_review("head-a", "opened", 0);
            h.start().await.unwrap();
            h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
                .await;
            let id = h
                .original
                .store
                .load_active_qualified_pr_monitors()
                .await
                .unwrap()
                .pop()
                .unwrap()
                .monitor()
                .monitor_id
                .clone();
            h.rpc("fixture/hold-prompt", json!({})).await;
            h.daemon({
                let f = h.f.clone();
                async move {
                    f.manager
                        .send_message(
                            f.row.id.clone(),
                            f.row.workspace_id.clone(),
                            "ordinary work before monitor wake".into(),
                            None,
                            TurnOptions::default(),
                        )
                        .await
                        .unwrap();
                }
            })
            .await;
            h.rpc("fixture/prompt-entered", json!({})).await;
            assert!(h.f.manager.is_busy(&h.f.row.id));
            let start = time::OffsetDateTime::now_utc();
            let due = start
                + time::Duration::seconds(
                    i64::try_from(h.original.pr_monitor_debounce().as_secs()).unwrap(),
                );
            h.http.set_monitor_review("head-b", "opened", 1);
            for at in [start, due, due + time::Duration::seconds(1)] {
                h.daemon({
                    let original = h.original.clone();
                    async move {
                        original.sweep_qualified_pr_monitors_at(false, at).await;
                    }
                })
                .await;
            }
            assert_eq!(
                h.prompts().await.len(),
                1,
                "monitor must wait behind the running turn"
            );
            assert!(h.f.manager.services.has_ready_to_send(&h.f.row.id));
            assert!(h.f.manager.services.queue_snapshot(&h.f.row.id).is_empty());
            assert_eq!(
                h.original.review_monitor_deliveries.lock().unwrap().len(),
                1
            );
            let before = h.original.store.get_pr_monitor(&id).await.unwrap();
            assert!(!before.pending_changes.is_empty());
            match retire {
                "source" => h.origin().retire(),
                "account" => h
                    .original
                    .repository_connection_directory()
                    .retire()
                    .unwrap(),
                _ => {}
            }
            h.rpc("fixture/release-prompt", json!({})).await;
            tokio::time::timeout(fixture_wait(), async {
                while h.f.manager.is_busy(&h.f.row.id)
                    || h.f.manager.services.has_ready_to_send(&h.f.row.id)
                    || h.f.manager.slots.has_workers()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let frames = h.prompts().await;
            assert_eq!(
                frames.len(),
                if retire == "never" { 2 } else { 1 },
                "{retire}"
            );
            let saved = h.original.store.get_pr_monitor(&id).await.unwrap();
            if retire == "never" {
                assert!(frames[1].to_string().contains("head-b"));
                assert!(saved.pending_changes.is_empty());
            } else {
                assert_eq!(saved.pending_changes, before.pending_changes);
                assert_eq!(saved.baseline_snapshot, before.baseline_snapshot);
                let messages = h
                    .original
                    .store
                    .get_agent_messages(&h.f.row.id, None)
                    .await
                    .unwrap();
                assert!(messages.iter().all(|message| !message
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata["type"] == "pr_monitor_wake")));
            }
            assert!(h
                .original
                .review_monitor_deliveries
                .lock()
                .unwrap()
                .is_empty());
            h.finish().await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_retains_exact_message_until_mutation() {
        native_history_until_mutation("conversation", "truncate").await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_batch_retains_original_envelope() {
        native_history_until_mutation("batch", "truncate").await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_block_retains_original_envelope() {
        native_history_until_mutation("block", "truncate").await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_replacement_retires_output() {
        native_history_until_mutation("conversation", "replace").await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_payload_retires_output() {
        native_history_until_mutation("conversation", "payload").await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_account_aba_needs_fresh_admission() {
        native_history_until_mutation("conversation", "account").await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_index_retains_original_envelope() {
        native_history_until_mutation("index", "truncate").await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_index_withholds_block_only_metadata() {
        let h = NormalHarness::new(None, json!({})).await;
        h.start().await.unwrap();
        let imported = h.original.store.append_agent_message(&h.f.row.id,"user",&json!([
            {"type":"text","text":"private imported monitor preview","messageMetadata":{"type":"pr_monitor_wake","resource":{}}},
            {"type":"text","text":"entire sibling block is private"}
        ]),"2026-10-10T06:38:00Z").await.unwrap();
        let ordinary = h
            .original
            .store
            .append_agent_message(
                &h.f.row.id,
                "user",
                &json!([
                    {"type":"text","text":"ordinary retained preview"}
                ]),
                "2026-10-10T06:38:01Z",
            )
            .await
            .unwrap();
        let index = h
            .original
            .agent_list_user_messages_page_op(
                h.f.row.id.clone(),
                Some(h.f.row.workspace_id.clone()),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(
            !index
                .to_string()
                .contains("private imported monitor preview"),
            "whole-envelope index withholding includes block-only metadata"
        );
        assert!(!index["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == imported.id));
        assert!(index["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == ordinary.id));
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_subscription_retires_queued_envelope() {
        native_history_until_mutation("subscription", "unsubscribe").await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_active_subscription_account_aba() {
        native_history_until_mutation("subscription", "account").await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_history_active_subscription_source_replacement() {
        native_history_until_mutation("subscription", "replace").await;
    }

    /// A monitor wake whose prompt admission outlasts one second of wall
    /// time is still delivered. On a starved host the real admission (store
    /// reads and fresh authority checks) can take that long, and the 1 s
    /// production budget then refused the required prompt, so the monitor
    /// tests here saw no prompt at random. The harness's admissions run out
    /// only when a test expires them.
    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_wake_slow_admission_is_still_delivered() {
        let h = NormalHarness::new(None, json!({})).await;
        h.http.set_monitor_review("head-a", "opened", 0);
        h.start().await.unwrap();
        h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
            .await;
        h.http.set_monitor_review("head-b", "merged", 1);
        let held = h.f.manager.hold_monitor_admission();
        h.daemon({
            let original = h.original.clone();
            async move {
                original
                    .sweep_qualified_pr_monitors_at(false, time::OffsetDateTime::now_utc())
                    .await;
            }
        })
        .await;
        held.wait_reached().await;
        // Hold the admission past the production budget: the slow path a
        // starved host takes.
        tokio::time::sleep(intent_acp::transport::PROMPT_ADMISSION_TIMEOUT * 2).await;
        held.release();
        tokio::time::timeout(fixture_wait(), async {
            while h.f.manager.is_busy(&h.f.row.id)
                || h.f.manager.services.has_ready_to_send(&h.f.row.id)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            h.prompts().await.len(),
            1,
            "a slow monitor admission must not lose the wake"
        );
        h.finish().await;
    }

    /// The deadline still fails closed: a monitor admission that runs out
    /// refuses the required prompt, and the monitor keeps its pending changes
    /// for the next poll to deliver.
    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_wake_expired_admission_keeps_pending() {
        let h = NormalHarness::new(None, json!({})).await;
        h.http.set_monitor_review("head-a", "opened", 0);
        h.start().await.unwrap();
        h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
            .await;
        h.http.set_monitor_review("head-b", "merged", 1);
        let held = h.f.manager.hold_monitor_admission();
        h.daemon({
            let original = h.original.clone();
            async move {
                original
                    .sweep_qualified_pr_monitors_at(false, time::OffsetDateTime::now_utc())
                    .await;
            }
        })
        .await;
        held.wait_reached().await;
        h.admission_deadline.expire();
        tokio::time::timeout(fixture_wait(), async {
            while h.f.manager.is_busy(&h.f.row.id)
                || h.f.manager.services.has_ready_to_send(&h.f.row.id)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // The admission future was dropped at expiry; nothing waits on this.
        held.release();
        assert!(h.prompts().await.is_empty());
        let monitor = h
            .original
            .store
            .load_active_qualified_pr_monitors()
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert!(!monitor.monitor().pending_changes.is_empty());
        h.finish().await;
    }

    async fn native_history_until_mutation(method: &str, mutation: &str) {
        use crate::repository_read_source::tests::native_monitor::NativeRecipient;
        let h = NormalHarness::new(None, json!({})).await;
        h.http.set_monitor_review("head-a", "opened", 0);
        h.start().await.unwrap();
        h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
            .await;
        h.http.set_monitor_review("head-b", "merged", 1);
        h.daemon({
            let original = h.original.clone();
            async move {
                original
                    .sweep_qualified_pr_monitors_at(false, time::OffsetDateTime::now_utc())
                    .await;
            }
        })
        .await;
        tokio::time::timeout(fixture_wait(), async {
            while h.f.manager.is_busy(&h.f.row.id)
                || h.f.manager.services.has_ready_to_send(&h.f.row.id)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(h.prompts().await.len(), 1);
        let messages = h
            .original
            .store
            .get_agent_messages(&h.f.row.id, None)
            .await
            .unwrap();
        let message = messages
            .iter()
            .find(|m| crate::agent_ops::is_qualified_monitor_message(m))
            .unwrap();
        assert!(h
            .original
            .store
            .get_monitor_message_provenance(&h.f.row.id, &message.id)
            .await
            .unwrap()
            .is_some());
        if method == "conversation" && mutation == "truncate" {
            if let Some(path) = std::env::var_os("INTENT_MONITOR_HISTORY_DATABASE_FIXTURE") {
                // Capture the real original ACP prepared write, including its
                // private local provenance, for disposable cold-daemon tests.
                // VACUUM takes one consistent snapshot and refuses overwrite.
                let path = std::path::PathBuf::from(path);
                sqlx::query("VACUUM INTO ?")
                    .bind(path.to_str().unwrap())
                    .execute(h.original.store.write_pool())
                    .await
                    .unwrap();
                let manifest = json!({"agentId":h.f.row.id,"workspaceId":h.f.row.workspace_id,
                    "messageId":message.id,"resource":message.metadata.as_ref().unwrap()["resource"],
                    "origin":"actual admitted ACP monitor wake, not a transfer receipt"});
                std::fs::write(path.with_extension("json"), manifest.to_string()).unwrap();
            }
        }
        let native = NativeRecipient::new(h.original.clone()).await;
        if method == "subscription" {
            let (history, output, recipient) = native
                .history_subscription(h.f.row.id.clone(), h.f.row.workspace_id.clone())
                .await;
            for page in ["first", "second"] {
                assert!(history[page]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["id"] == message.id));
            }
            output.with_current(&mut || Ok(())).unwrap();
            match mutation {
                "account" => {
                    h.original
                        .gitlab_connect_pat(h.http.fixture.host.clone(), "pat-second".into())
                        .await
                        .unwrap();
                    assert!(
                        output.with_current(&mut || Ok(())).is_err(),
                        "live subscription loses original account authority"
                    );
                    h.original
                        .gitlab_connect_pat(h.http.fixture.host.clone(), "stored-pat".into())
                        .await
                        .unwrap();
                    let (fresh, fresh_output, fresh_recipient) = native
                        .history_subscription(h.f.row.id.clone(), h.f.row.workspace_id.clone())
                        .await;
                    assert!(fresh["second"]["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|m| m["id"] == message.id));
                    fresh_output.with_current(&mut || Ok(())).unwrap();
                    fresh_recipient.retire();
                    assert_eq!(
                        h.original
                            .store
                            .get_agent_message_by_id(&h.f.row.id, &message.id)
                            .await
                            .unwrap()
                            .as_ref(),
                        Some(message)
                    );
                }
                "replace" => {
                    let replacements = messages
                        .iter()
                        .map(|m| intent_store::ReplaceMessage {
                            role: &m.role,
                            content: &m.content,
                            metadata: m.metadata.as_ref(),
                            created_at: &m.created_at,
                        })
                        .collect::<Vec<_>>();
                    h.original
                        .store
                        .replace_agent_messages(&h.f.row.id, &replacements)
                        .await
                        .unwrap();
                    assert!(
                        output.with_current(&mut || Ok(())).is_err(),
                        "identical-byte replacement retires the original live history source"
                    );
                }
                _ => recipient.retire(),
            }
            let mut wrote = false;
            assert!(output
                .with_current(&mut || {
                    wrote = true;
                    Ok(())
                })
                .is_err());
            assert!(
                !wrote,
                "completed mutation fences the original queued history, including account ABA"
            );
            recipient.retire();
            h.finish().await;
            return;
        }
        let (history, output) = native
            .history_api(
                h.f.row.id.clone(),
                h.f.row.workspace_id.clone(),
                method,
                message.id.clone(),
            )
            .await;
        if method == "block" {
            assert_eq!(history["block"]["text"], message.content[0]["text"]);
        } else if method == "index" {
            let item = history["items"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["id"] == message.id)
                .expect("admitted saved envelope has a user index entry");
            assert_eq!(
                item["preview"],
                message.content[0]["text"]
                    .as_str()
                    .unwrap()
                    .chars()
                    .take(80)
                    .collect::<String>()
            );
            // The index serves the admitted message's own metadata, projected
            // to the classification fields (PROTOCOL §5.5, intent-hq/intent#8278).
            assert_eq!(
                item["metadata"],
                intent_store::project_user_message_index_metadata(
                    message.metadata.as_ref().unwrap()
                )
                .unwrap()
            );
        } else {
            assert!(
                history["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["id"] == message.id),
                "freshly admitted original native history must contain the exact saved envelope"
            );
        }
        let output = output.expect("qualified history must retain whole-response admission");
        output.with_current(&mut || Ok(())).unwrap();
        if mutation == "truncate" {
            let fixture = json!({"method":method,"agentId":h.f.row.id,"workspaceId":h.f.row.workspace_id,
                "messageId":message.id,"response":history,"frame":serde_json::from_str::<Value>(output.frame()).unwrap()});
            for forbidden in [
                "monitorBinding",
                "authorityScopeId",
                "connectionGeneration",
                "stored-pat",
            ] {
                assert!(!fixture.to_string().contains(forbidden));
            }
            println!("NATIVE_HISTORY_PRODUCER_FIXTURE={fixture}");
        }
        match mutation {
            "replace" => {
                h.original
                    .store
                    .replace_agent_messages(&h.f.row.id, &[])
                    .await
                    .unwrap();
            }
            "payload" => {
                let block = json!({"type":"tool_result","tool_use_id":"private-history-test","output":"x".repeat(32_000)});
                assert!(h
                    .original
                    .store
                    .prestage_agent_message_payload(&h.f.row.id, &message.id, 0, &block)
                    .await
                    .unwrap()
                    .is_some());
            }
            "account" => {
                h.original
                    .gitlab_connect_pat(h.http.fixture.host.clone(), "pat-second".into())
                    .await
                    .unwrap();
                assert!(output.with_current(&mut || Ok(())).is_err());
                let (held, _) = native
                    .history_api(
                        h.f.row.id.clone(),
                        h.f.row.workspace_id.clone(),
                        "conversation",
                        message.id.clone(),
                    )
                    .await;
                assert!(!held["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["id"] == message.id));
                assert_eq!(
                    h.original
                        .store
                        .get_agent_message_by_id(&h.f.row.id, &message.id)
                        .await
                        .unwrap()
                        .as_ref(),
                    Some(message)
                );
                h.original
                    .gitlab_connect_pat(h.http.fixture.host.clone(), "stored-pat".into())
                    .await
                    .unwrap();
                let (fresh, fresh_output) = native
                    .history_api(
                        h.f.row.id.clone(),
                        h.f.row.workspace_id.clone(),
                        "conversation",
                        message.id.clone(),
                    )
                    .await;
                assert!(fresh["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["id"] == message.id));
                fresh_output.unwrap().with_current(&mut || Ok(())).unwrap();
            }
            _ => {
                h.original
                    .store
                    .truncate_agent_messages_from(&h.f.row.id, message.seq)
                    .await
                    .unwrap();
            }
        }
        assert!(output.with_current(&mut || Ok(())).is_err(), "completed mutation must retire already queued private history without account ABA revival");
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_flush_uses_original_destination() {
        use crate::repository_read_source::tests::native_monitor::NativeRecipient;
        let h = NormalHarness::new(None, json!({})).await;
        h.http.set_monitor_review("head-a", "opened", 0);
        h.start().await.unwrap();
        h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
            .await;
        let before = h
            .original
            .store
            .load_active_qualified_pr_monitors()
            .await
            .unwrap()
            .pop()
            .unwrap();
        let id = before.monitor().monitor_id.clone();
        h.http.set_monitor_review("head-b", "opened", 1);
        h.daemon({
            let original = h.original.clone();
            async move {
                original
                    .sweep_qualified_pr_monitors_at(false, time::OffsetDateTime::now_utc())
                    .await;
            }
        })
        .await;
        assert!(
            h.prompts().await.is_empty(),
            "ordinary poll is still debounced"
        );
        assert!(!h
            .original
            .store
            .get_pr_monitor(&id)
            .await
            .unwrap()
            .pending_changes
            .is_empty());
        let native = NativeRecipient::new(h.original.clone()).await;
        let result = native
            .flush(h.f.row.workspace_id.clone(), id.clone(), true)
            .await;
        assert!(
            result.is_ok(),
            "freshly admitted native Check and Flush must use the original destination: {result:?}"
        );
        assert_eq!(result.unwrap()["flushed"], true);
        tokio::time::timeout(fixture_wait(), async {
            while h.f.manager.is_busy(&h.f.row.id)
                || h.f.manager.services.has_ready_to_send(&h.f.row.id)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(h.prompts().await.len(), 1);
        let after = h
            .original
            .store
            .get_qualified_pr_monitor(&id)
            .await
            .unwrap();
        assert_eq!(after.target(), before.target());
        assert_eq!(after.monitor().agent_id, before.monitor().agent_id);
        assert!(after.monitor().pending_changes.is_empty());
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_flush_busy_dedup_and_retirement() {
        use crate::repository_read_source::tests::native_monitor::NativeRecipient;
        for retire in [
            "never",
            "recipient",
            "source",
            "account",
            "account-aba",
            "cancel",
        ] {
            let h = NormalHarness::new(None, json!({})).await;
            h.http.set_monitor_review("head-a", "opened", 0);
            h.start().await.unwrap();
            h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
                .await;
            let registered = h
                .original
                .store
                .load_active_qualified_pr_monitors()
                .await
                .unwrap()
                .pop()
                .unwrap();
            let id = registered.monitor().monitor_id.clone();
            let native = NativeRecipient::new(h.original.clone()).await;
            h.rpc("fixture/hold-prompt", json!({})).await;
            h.daemon({
                let f = h.f.clone();
                async move {
                    f.manager
                        .send_message(
                            f.row.id.clone(),
                            f.row.workspace_id.clone(),
                            "ordinary work before native Flush".into(),
                            None,
                            TurnOptions::default(),
                        )
                        .await
                        .unwrap();
                }
            })
            .await;
            h.rpc("fixture/prompt-entered", json!({})).await;
            h.http.set_monitor_review("head-b", "opened", 1);
            let (first, second) = tokio::join!(
                native.flush(h.f.row.workspace_id.clone(), id.clone(), true),
                native.flush(h.f.row.workspace_id.clone(), id.clone(), true),
            );
            let replies = [first.unwrap(), second.unwrap()];
            assert_eq!(
                replies.iter().filter(|r| r["flushed"] == true).count(),
                1,
                "one original queued attempt: {retire}"
            );
            assert_eq!(h.prompts().await.len(), 1);
            assert!(h.f.manager.services.has_ready_to_send(&h.f.row.id));
            assert!(h.f.manager.services.queue_snapshot(&h.f.row.id).is_empty());
            assert_eq!(
                native
                    .flush(h.f.row.workspace_id.clone(), id.clone(), true)
                    .await
                    .unwrap()["flushed"],
                false
            );
            let pending = h.original.store.get_pr_monitor(&id).await.unwrap();
            assert!(!pending.pending_changes.is_empty());
            match retire {
                "recipient" => native.retire(),
                "source" => h.origin().retire(),
                "account" => {
                    h.original
                        .repository_connection_directory()
                        .retire()
                        .unwrap();
                }
                "account-aba" => {
                    h.original
                        .gitlab_connect_pat(h.http.fixture.host.clone(), "pat-second".into())
                        .await
                        .unwrap();
                    h.original
                        .gitlab_connect_pat(h.http.fixture.host.clone(), "stored-pat".into())
                        .await
                        .unwrap();
                }
                "cancel" => {
                    assert_eq!(
                        native
                            .cancel(h.f.row.workspace_id.clone(), id.clone())
                            .await
                            .unwrap()["ok"],
                        true
                    );
                }
                _ => {}
            }
            h.rpc("fixture/release-prompt", json!({})).await;
            tokio::time::timeout(fixture_wait(), async {
                while h.f.manager.is_busy(&h.f.row.id)
                    || h.f.manager.services.has_ready_to_send(&h.f.row.id)
                    || h.f.manager.slots.has_workers()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let frames = h.prompts().await;
            assert_eq!(
                frames.len(),
                if retire == "never" { 2 } else { 1 },
                "{retire}"
            );
            let after = h
                .original
                .store
                .get_qualified_pr_monitor(&id)
                .await
                .unwrap();
            assert_eq!(after.target(), registered.target());
            assert_eq!(after.monitor().agent_id, registered.monitor().agent_id);
            if retire == "never" {
                assert!(frames[1].to_string().contains("head-b"));
                assert!(after.monitor().pending_changes.is_empty());
                assert_eq!(
                    native
                        .flush(h.f.row.workspace_id.clone(), id.clone(), true)
                        .await
                        .unwrap()["flushed"],
                    false
                );
                assert_eq!(h.prompts().await.len(), 2);
            } else {
                assert_eq!(
                    after.monitor().pending_changes,
                    pending.pending_changes,
                    "{retire}"
                );
                assert_eq!(
                    after.monitor().baseline_snapshot,
                    pending.baseline_snapshot,
                    "{retire}"
                );
                assert!(
                    h.original
                        .store
                        .get_agent_messages(&h.f.row.id, None)
                        .await
                        .unwrap()
                        .iter()
                        .all(|m| !crate::agent_ops::is_qualified_monitor_message(m)),
                    "{retire}"
                );
            }
            h.finish().await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_flush_retries_known_transfer_ack_only() {
        use crate::repository_read_source::tests::native_monitor::NativeRecipient;
        let h = NormalHarness::new(None, json!({})).await;
        h.http.set_monitor_review("head-a", "opened", 0);
        h.start().await.unwrap();
        h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
            .await;
        let row = h
            .original
            .store
            .load_active_qualified_pr_monitors()
            .await
            .unwrap()
            .pop()
            .unwrap();
        let id = row.monitor().monitor_id.clone();
        let native = NativeRecipient::new(h.original.clone()).await;
        sqlx::query("CREATE TRIGGER reject_flush_ack BEFORE UPDATE ON pr_monitor WHEN NEW.pending_changes IS NULL BEGIN SELECT RAISE(ABORT, 'flush ack failure'); END")
            .execute(h.original.store.write_pool()).await.unwrap();
        h.http.set_monitor_review("head-b", "opened", 1);
        assert_eq!(
            native
                .flush(h.f.row.workspace_id.clone(), id.clone(), true)
                .await
                .unwrap()["flushed"],
            true
        );
        tokio::time::timeout(fixture_wait(), async {
            while h.f.manager.is_busy(&h.f.row.id)
                || h.f.manager.services.has_ready_to_send(&h.f.row.id)
                || h.f.manager.slots.has_workers()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(h.prompts().await.len(), 1);
        let receipt = h
            .original
            .review_monitor_deliveries
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .unwrap();
        assert!(receipt.transferred());
        assert!(!receipt.active());
        assert!(!receipt.acknowledged());
        let pending = h.original.store.get_pr_monitor(&id).await.unwrap();
        assert!(!pending.pending_changes.is_empty());
        let calls = h.http.count();
        assert_eq!(
            native
                .flush(h.f.row.workspace_id.clone(), id.clone(), true)
                .await
                .unwrap()["flushed"],
            false
        );
        assert_eq!(h.original.store.get_pr_monitor(&id).await.unwrap(), pending);
        sqlx::query("DROP TRIGGER reject_flush_ack")
            .execute(h.original.store.write_pool())
            .await
            .unwrap();
        assert_eq!(
            native
                .flush(h.f.row.workspace_id.clone(), id.clone(), true)
                .await
                .unwrap()["flushed"],
            false
        );
        assert!(receipt.acknowledged());
        assert!(h
            .original
            .store
            .get_pr_monitor(&id)
            .await
            .unwrap()
            .pending_changes
            .is_empty());
        assert_eq!(
            h.http.count(),
            calls,
            "known original transfer retries only acknowledgement"
        );
        assert_eq!(h.prompts().await.len(), 1);
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_native_flush_missing_authority_preserves_raw_pending() {
        use crate::repository_read_source::tests::native_monitor::NativeRecipient;
        for missing in ["runtime", "recipient", "account"] {
            let h = NormalHarness::new(None, json!({})).await;
            h.http.set_monitor_review("head-a", "opened", 0);
            h.start().await.unwrap();
            h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
                .await;
            let id = h
                .original
                .store
                .load_active_qualified_pr_monitors()
                .await
                .unwrap()
                .pop()
                .unwrap()
                .monitor()
                .monitor_id
                .clone();
            h.http.set_monitor_review("head-b", "opened", 1);
            h.daemon({
                let original = h.original.clone();
                async move {
                    original
                        .sweep_qualified_pr_monitors_at(false, time::OffsetDateTime::now_utc())
                        .await;
                }
            })
            .await;
            let native = NativeRecipient::new(h.original.clone()).await;
            match missing {
                "runtime" => h.origin().retire(),
                "recipient" => native.retire(),
                "account" => {
                    h.original
                        .gitlab_connect_pat(h.http.fixture.host.clone(), "pat-second".into())
                        .await
                        .unwrap();
                }
                _ => unreachable!(),
            }
            let before = h.original.store.get_pr_monitor(&id).await.unwrap();
            assert!(!before.pending_changes.is_empty());
            let raw: (Option<String>,Option<String>,Option<String>)=sqlx::query_as(
                "SELECT last_snapshot,baseline_snapshot,pending_changes FROM pr_monitor WHERE monitor_id = ?"
            ).bind(&id.0).fetch_one(h.original.store.read_pool()).await.unwrap();
            let calls = h.http.count();
            for check in [false, true] {
                assert!(
                    native
                        .flush(h.f.row.workspace_id.clone(), id.clone(), check)
                        .await
                        .is_err(),
                    "{missing}"
                );
            }
            let after: (Option<String>,Option<String>,Option<String>)=sqlx::query_as(
                "SELECT last_snapshot,baseline_snapshot,pending_changes FROM pr_monitor WHERE monitor_id = ?"
            ).bind(&id.0).fetch_one(h.original.store.read_pool()).await.unwrap();
            assert_eq!(after, raw, "{missing}");
            assert_eq!(
                h.original.store.get_pr_monitor(&id).await.unwrap(),
                before,
                "{missing}"
            );
            assert_eq!(
                h.http.count(),
                calls,
                "no provider request without original admission: {missing}"
            );
            assert!(h.prompts().await.is_empty());
            h.finish().await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_explicit_recovery_retains_original_target() {
        native_flush_after_authority_loss(false, false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_explicit_recovery_no_net_change_preserves_uncertainty() {
        native_flush_after_authority_loss(true, false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_explicit_recovery_after_account_replacement() {
        native_flush_after_authority_loss(false, true).await;
    }

    async fn native_flush_after_authority_loss(no_net_change: bool, account_replaced: bool) {
        use crate::repository_read_source::tests::native_monitor::NativeRecipient;
        let h = NormalHarness::new(None, json!({})).await;
        h.http.set_monitor_review("head-a", "opened", 0);
        h.start().await.unwrap();
        h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
            .await;
        let id = h
            .original
            .store
            .load_active_qualified_pr_monitors()
            .await
            .unwrap()
            .pop()
            .unwrap()
            .monitor()
            .monitor_id
            .clone();
        h.http.set_monitor_review("head-b", "opened", 1);
        h.daemon({
            let original = h.original.clone();
            async move {
                original
                    .sweep_qualified_pr_monitors_at(false, time::OffsetDateTime::now_utc())
                    .await;
            }
        })
        .await;
        let before = h
            .original
            .store
            .get_qualified_pr_monitor(&id)
            .await
            .unwrap();
        assert!(!before.monitor().pending_changes.is_empty());
        let raw: (Option<String>,Option<String>,Option<String>)=sqlx::query_as(
            "SELECT last_snapshot,baseline_snapshot,pending_changes FROM pr_monitor WHERE monitor_id = ?"
        ).bind(&id.0).fetch_one(h.original.store.read_pool()).await.unwrap();
        // Model loss of the volatile monitor admission. The still-live original
        // runtime is real; this alone is not a full daemon restart test.
        let former_authority = h
            .original
            .review_monitor_authorities
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .unwrap();
        if account_replaced {
            h.original
                .gitlab_connect_pat(h.http.fixture.host.clone(), "pat-second".into())
                .await
                .unwrap();
            let native = NativeRecipient::new(h.original.clone()).await;
            let calls = h.http.count();
            assert!(native
                .flush(h.f.row.workspace_id.clone(), id.clone(), true)
                .await
                .is_err());
            assert_eq!(
                h.http.count(),
                calls,
                "a different account cannot recover this original obligation"
            );
            assert_eq!(
                h.original.store.get_pr_monitor(&id).await.unwrap(),
                *before.monitor()
            );
            h.original
                .gitlab_connect_pat(h.http.fixture.host.clone(), "stored-pat".into())
                .await
                .unwrap();
        } else {
            h.original
                .review_monitor_authorities
                .lock()
                .unwrap()
                .clear();
        }
        h.git.git(
            &h.git.path,
            &[
                "remote",
                "set-url",
                "origin",
                "https://github.com/other/replacement.git",
            ],
        );
        if no_net_change {
            h.http.set_monitor_review("head-a", "opened", 0);
        }
        let calls = h.http.count();
        h.daemon({
            let original = h.original.clone();
            async move {
                original
                    .sweep_qualified_pr_monitors_at(
                        false,
                        time::OffsetDateTime::now_utc() + time::Duration::hours(1),
                    )
                    .await;
            }
        })
        .await;
        assert_eq!(
            h.http.count(),
            calls,
            "automatic recovery cannot read under a guessed original authority"
        );
        assert_eq!(
            h.original.store.get_pr_monitor(&id).await.unwrap(),
            *before.monitor()
        );
        let native = NativeRecipient::new(h.original.clone()).await;
        let result = native
            .flush(h.f.row.workspace_id.clone(), id.clone(), true)
            .await;
        assert!(result.is_ok(),"explicit recovery requires fresh original admission, not the current remote: {result:?}");
        assert_eq!(result.unwrap()["flushed"], !no_net_change);
        tokio::time::timeout(fixture_wait(), async {
            while h.f.manager.is_busy(&h.f.row.id)
                || h.f.manager.services.has_ready_to_send(&h.f.row.id)
                || h.f.manager.slots.has_workers()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let after = h
            .original
            .store
            .get_qualified_pr_monitor(&id)
            .await
            .unwrap();
        if account_replaced {
            assert!(
                former_authority.validate(&h.original).await.is_err(),
                "returning account cannot revive prior admission"
            );
            let recovered = h
                .original
                .review_monitor_authorities
                .lock()
                .unwrap()
                .get(&id)
                .cloned()
                .unwrap();
            assert!(!Arc::ptr_eq(&former_authority, &recovered));
        }
        assert_eq!(after.target(), before.target());
        assert_eq!(after.monitor().agent_id, before.monitor().agent_id);
        if no_net_change {
            let after_raw: (Option<String>,Option<String>,Option<String>)=sqlx::query_as(
                "SELECT last_snapshot,baseline_snapshot,pending_changes FROM pr_monitor WHERE monitor_id = ?"
            ).bind(&id.0).fetch_one(h.original.store.read_pool()).await.unwrap();
            assert_eq!(
                after_raw, raw,
                "a read with no sendable delta does not acknowledge an uncertain old obligation"
            );
            assert_eq!(after.monitor(), before.monitor());
            assert!(h.prompts().await.is_empty());
        } else {
            assert_eq!(h.prompts().await.len(), 1);
            assert!(after.monitor().pending_changes.is_empty());
        }
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_scheduler_delivers_consolidated_and_terminal_wakes() {
        use crate::repository_read_source::tests::native_monitor::{
            next_monitor_event, NativeRecipient,
        };
        for terminal in ["merged", "closed"] {
            let h = NormalHarness::new(None, json!({})).await;
            h.auth
                .registry
                .apply(&[
                    ("workspaceApi.toonOutput".into(), json!(false)),
                    ("workspaceApi.maxOutputChars".into(), json!(0)),
                ])
                .unwrap();
            h.http.set_monitor_review("head-a", "opened", 0);
            h.start().await.unwrap();

            let native = NativeRecipient::new(h.original.clone()).await;
            let bus = h.original.event_bus.as_ref().unwrap();
            let filter = crate::SubscriptionFilter {
                event_types: vec!["prMonitor:*".into()],
                batch_window: None,
                ..Default::default()
            };
            let mut legacy_events = bus.subscribe(filter.clone());
            let mut native_events = bus.subscribe_monitor(
                filter,
                native.events().await,
                "acknowledged-monitor-events".into(),
            );
            let mut actual_events = Vec::new();
            h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
                .await;
            actual_events
                .push(next_monitor_event(&mut native_events, "prMonitor:registered").await);
            let id = h
                .original
                .store
                .load_active_qualified_pr_monitors()
                .await
                .unwrap()
                .pop()
                .unwrap()
                .monitor()
                .monitor_id
                .clone();
            let start = time::OffsetDateTime::now_utc();
            let quiet = time::Duration::seconds(
                i64::try_from(h.original.pr_monitor_debounce().as_secs()).unwrap(),
            );
            for (head, revision, at) in [
                ("head-b", 1, start),
                ("head-c", 2, start + time::Duration::seconds(1)),
            ] {
                h.http.set_monitor_review(head, "opened", revision);
                h.daemon({
                    let original = h.original.clone();
                    async move {
                        original.sweep_qualified_pr_monitors_at(false, at).await;
                    }
                })
                .await;
                assert!(h.prompts().await.is_empty(), "burst must remain debounced");
                actual_events
                    .push(next_monitor_event(&mut native_events, "prMonitor:changed").await);
            }
            let pending_reply = h
                .call(0, &h.confirmed(0).await, "return await ws.mr.monitors();")
                .await;
            assert_eq!(pending_reply["isError"], false, "{pending_reply}");
            let pending_rows: Value =
                serde_json::from_str(pending_reply["content"][0]["text"].as_str().unwrap())
                    .unwrap();
            assert_eq!(
                pending_rows[0]["pendingChanges"],
                json!(["new commits pushed (head is now head-c)"])
            );
            let due = start + quiet + time::Duration::seconds(1);
            h.daemon({
                let original = h.original.clone();
                async move {
                    original.sweep_qualified_pr_monitors_at(false, due).await;
                }
            })
            .await;
            tokio::time::timeout(fixture_wait(), async {
                while h.f.manager.is_busy(&h.f.row.id)
                    || h.f.manager.services.has_ready_to_send(&h.f.row.id)
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                h.prompts().await.len(),
                1,
                "one consolidated scheduler wake is required"
            );
            actual_events.push(next_monitor_event(&mut native_events, "prMonitor:emitted").await);
            assert!(h
                .original
                .store
                .get_pr_monitor(&id)
                .await
                .unwrap()
                .pending_changes
                .is_empty());
            h.daemon({
                let original = h.original.clone();
                async move {
                    original
                        .sweep_qualified_pr_monitors_at(false, due + quiet)
                        .await;
                }
            })
            .await;
            assert_eq!(
                h.prompts().await.len(),
                1,
                "unchanged observation cannot duplicate the wake"
            );
            h.http.set_monitor_review("head-c", terminal, 3);
            h.daemon({
                let original = h.original.clone();
                async move {
                    original
                        .sweep_qualified_pr_monitors_at(
                            false,
                            due + quiet + time::Duration::seconds(1),
                        )
                        .await;
                }
            })
            .await;
            tokio::time::timeout(fixture_wait(), async {
                while h.f.manager.is_busy(&h.f.row.id)
                    || h.f.manager.services.has_ready_to_send(&h.f.row.id)
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                h.prompts().await.len(),
                2,
                "one final {terminal} wake is required"
            );
            actual_events.push(next_monitor_event(&mut native_events, "prMonitor:changed").await);
            actual_events.push(next_monitor_event(&mut native_events, "prMonitor:completed").await);
            let completed = h.original.store.get_pr_monitor(&id).await.unwrap();
            assert_eq!(completed.state, intent_core::PrMonitorState::Completed);
            assert!(completed.pending_changes.is_empty());
            let completed_reply = h
                .call(0, &h.confirmed(0).await, "return await ws.pr.monitors();")
                .await;
            assert_eq!(completed_reply["isError"], false, "{completed_reply}");
            let completed_rows: Value =
                serde_json::from_str(completed_reply["content"][0]["text"].as_str().unwrap())
                    .unwrap();
            assert_eq!(completed_rows[0]["state"], "completed");
            let messages = h
                .original
                .store
                .get_agent_messages(&h.f.row.id, None)
                .await
                .unwrap();
            let wakes = messages
                .iter()
                .filter(|message| {
                    message
                        .metadata
                        .as_ref()
                        .is_some_and(|metadata| metadata["type"] == "pr_monitor_wake")
                })
                .map(|message| json!({"content":message.content,"metadata":message.metadata}))
                .collect::<Vec<_>>();
            assert_eq!(wakes.len(), 2);
            assert_eq!(wakes[0]["metadata"]["reason"], "changed");
            assert_eq!(wakes[1]["metadata"]["reason"], "completed");
            let prompts = h
                .prompts()
                .await
                .into_iter()
                .map(|frame| frame["params"]["prompt"].clone())
                .collect::<Vec<_>>();
            assert!(
                prompts[0]
                    .to_string()
                    .contains("[MR monitor group/project!4]"),
                "{}",
                prompts[0]
            );
            let event_payloads: Vec<String> = sqlx::query_scalar(
                "SELECT data_json FROM event WHERE event_type LIKE 'prMonitor:%' ORDER BY timestamp, id",
            )
            .fetch_all(h.original.store.read_pool())
            .await
            .unwrap();
            assert!(
                event_payloads.is_empty(),
                "no unsupported shared lifecycle event route"
            );
            assert!(legacy_events.try_recv_delivery().is_none());
            let actual_native_events = actual_events
                .iter()
                .map(|output| {
                    output.with_current(&mut || Ok(())).unwrap();
                    serde_json::from_str::<Value>(output.frame()).unwrap()
                })
                .collect::<Vec<_>>();
            let fixture = json!({"actualNativeLifecycleEvents":actual_native_events,
                "terminal":terminal,"pendingRows":pending_rows,
                "completedRows":completed_rows,"wakes":wakes,"prompts":prompts,
                "sharedLifecycleEvents":event_payloads});
            for forbidden in [
                "monitorBinding",
                "authorityScopeId",
                "connectionGeneration",
                "stored-pat",
            ] {
                assert!(
                    !fixture.to_string().contains(forbidden),
                    "private binding in producer fixture"
                );
            }
            println!("POLLING_PRODUCER_FIXTURE={fixture}");
            drop(native);
            for output in actual_events {
                let mut wrote = false;
                assert!(output
                    .with_current(&mut || {
                        wrote = true;
                        Ok(())
                    })
                    .is_err());
                assert!(
                    !wrote,
                    "retired native recipient must withhold the whole queued event"
                );
            }
            h.finish().await;
        }
    }

    async fn monitor_prepared_turn_uses_original_runtime(mode: &'static str) {
        let h = NormalHarness::new(None, json!({})).await;
        let _started = h.start().await.unwrap();
        h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
            .await;
        let authority = h
            .original
            .review_monitor_authorities
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
        let original = authority.original_services().unwrap();
        if mode.starts_with("tracked") {
            sqlx::query("UPDATE pr_monitor SET pending_changes = '[\"new commits pushed\"]' WHERE agent_id = ?")
                .bind(&h.f.row.id.0).execute(original.store.write_pool()).await.unwrap();
        }
        let row = original
            .store
            .load_active_qualified_pr_monitors()
            .await
            .unwrap()
            .pop()
            .unwrap();
        let metadata = serde_json::from_value(json!({
            "type":"pr_monitor_wake", "monitorId":row.monitor().monitor_id,
            "repo":authority.binding.resource.repository.project_path,
            "prNumber":authority.binding.resource.number,
            "reason":"changes", "resource":authority.binding.resource,
        }))
        .unwrap();
        let observation = h
            .daemon({
                let original = original.clone();
                let authority = authority.clone();
                async move {
                    authority
                        .run_poll(Box::pin(authority.read_poll(&original)))
                        .await
                        .unwrap()
                        .unwrap()
                }
            })
            .await;
        let manager = h.f.manager.clone();
        let prepared = h
            .daemon({
                let manager = manager.clone();
                let row = row.clone();
                async move {
                    manager
                        .prepare_monitor_turn(
                            row,
                            authority,
                            observation.delivery,
                            "original queued wake".into(),
                            metadata,
                        )
                        .await
                        .unwrap()
                }
            })
            .await;
        let prepared = if mode.starts_with("tracked") {
            let prepared = prepared.track(&manager.services).unwrap();
            assert!(manager
                .services
                .review_monitor_deliveries
                .lock()
                .unwrap()
                .get(&row.monitor().monitor_id)
                .unwrap()
                .active());
            prepared
        } else {
            prepared
        };
        if mode == "tracked-ack-failure" {
            sqlx::query("CREATE TRIGGER reject_ack BEFORE UPDATE ON pr_monitor BEGIN SELECT RAISE(ABORT, 'acknowledgement failure'); END")
                .execute(original.store.write_pool()).await.unwrap();
        }
        if matches!(mode, "retired" | "refused-queue") {
            h.origin().retire();
        }
        let prepared = if mode.contains("queue") {
            let queued = h
                .daemon({
                    let manager = manager.clone();
                    async move { prepared.enqueue(&manager.services).await }
                })
                .await;
            if mode == "refused-queue" {
                assert!(queued.is_err());
                assert!(manager.services.dequeue_message(&h.f.row.id).is_none());
                h.finish().await;
                return;
            }
            queued.unwrap();
            assert!(manager.services.queue_snapshot(&h.f.row.id).is_empty());
            manager.services.persist_queue_snapshot(&h.f.row.id).await;
            let count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM agent_queue WHERE agent_id = ?")
                    .bind(&h.f.row.id.0)
                    .fetch_one(original.store.read_pool())
                    .await
                    .unwrap();
            assert_eq!(
                count, 0,
                "original authority cannot become a restored plain queue payload"
            );
            assert!(
                manager
                    .services
                    .dequeue_ready_batch(&h.f.row.id, false, 1)
                    .is_none(),
                "private wake cannot join an ordinary prompt batch"
            );
            if matches!(mode, "queue-idle" | "queue-busy" | "queue-drain-retired") {
                if mode == "queue-drain-retired" {
                    h.origin().retire();
                }
                h.daemon({
                    let manager = manager.clone();
                    let agent = h.f.row.id.clone();
                    let workspace = h.f.row.workspace_id.clone();
                    async move {
                        if mode == "queue-busy" {
                            let slot = manager.try_begin_turn(&agent, &workspace).await.unwrap();
                            manager
                                .clone()
                                .try_drain_queue(agent.clone(), workspace.clone())
                                .await;
                            assert!(manager.services.has_ready_to_send(&agent));
                            manager.release_slot(slot).await;
                        }
                        manager
                            .clone()
                            .try_drain_queue(agent.clone(), workspace.clone())
                            .await;
                        tokio::time::timeout(fixture_wait(), async {
                            while manager.is_busy(&agent)
                                || manager.services.has_ready_to_send(&agent)
                            {
                                tokio::task::yield_now().await;
                            }
                        })
                        .await
                        .unwrap();
                        manager.clone().try_drain_queue(agent, workspace).await;
                    }
                })
                .await;
                assert_eq!(
                    h.prompts().await.len(),
                    usize::from(mode != "queue-drain-retired"),
                    "{mode}"
                );
                assert_eq!(
                    original
                        .store
                        .get_pr_monitor(&row.monitor().monitor_id)
                        .await
                        .unwrap()
                        .pending_changes,
                    row.monitor().pending_changes,
                    "queue drain must not consume pending delivery"
                );
                h.finish().await;
                return;
            }
            let entry_id = manager
                .services
                .agent_queues
                .lock()
                .unwrap()
                .get(&h.f.row.id)
                .unwrap()
                .first()
                .unwrap()
                .id
                .clone();
            assert!(manager
                .services
                .take_queued_message_draining_gated(&h.f.row.id, &entry_id, None, None,)
                .is_err());
            assert!(manager
                .services
                .take_queued_messages_draining_gated(&h.f.row.id, &[entry_id], None, true,)
                .is_err());
            let (entry, draining) = manager
                .services
                .dequeue_message_draining(&h.f.row.id)
                .unwrap();
            assert!(entry.to_value(0).is_null());
            let encoded = serde_json::to_string(&entry).unwrap();
            assert!(!encoded.contains("original queued wake"));
            assert!(!encoded.contains("group/project"));
            assert!(!format!("{entry:?}").contains("original queued wake"));
            manager
                .services
                .publish_queue_processing(
                    &h.f.row.id,
                    &h.f.row.workspace_id,
                    std::slice::from_ref(&entry),
                )
                .await;
            let owner = entry.monitor_turn.as_ref().unwrap();
            let prepared = owner.take().unwrap();
            assert!(
                owner.take().is_none(),
                "queue clones cannot duplicate the original owner"
            );
            drop(draining);
            if mode == "queued-retired" {
                h.origin().retire();
            }
            prepared
        } else {
            prepared
        };
        if mode == "stale-row" {
            sqlx::query(
                "UPDATE pr_monitor SET last_error = 'intervening poll' WHERE monitor_id = ?",
            )
            .bind(&row.monitor().monitor_id.0)
            .execute(original.store.write_pool())
            .await
            .unwrap();
        }
        let agent = h.f.row.id.clone();
        let workspace = h.f.row.workspace_id.clone();
        let result = h
            .daemon(async move {
                let slot = manager.try_begin_turn(&agent, &workspace).await.unwrap();
                let admission = slot.admission();
                if mode == "lost-slot" {
                    manager.release_slot(slot).await;
                    return prepared.run(&manager, admission).await;
                }
                let result = prepared.run(&manager, admission).await;
                manager.release_slot(slot).await;
                result
            })
            .await;
        let accepted = matches!(
            mode,
            "accepted" | "queued" | "unsupported-read" | "tracked" | "tracked-ack-failure"
        );
        if mode == "tracked-ack-failure" {
            assert!(result.is_err());
            let record = original
                .review_monitor_deliveries
                .lock()
                .unwrap()
                .get(&row.monitor().monitor_id)
                .cloned()
                .unwrap();
            assert!(!record.active());
            assert!(record.transferred());
            assert!(!record.acknowledged());
            assert_eq!(
                original
                    .store
                    .get_pr_monitor(&row.monitor().monitor_id)
                    .await
                    .unwrap()
                    .pending_changes,
                row.monitor().pending_changes
            );
            sqlx::query("DROP TRIGGER reject_ack")
                .execute(original.store.write_pool())
                .await
                .unwrap();
            h.daemon(async move {
                assert!(record.acknowledge("2026-10-09T23:10:00Z").await.unwrap());
            })
            .await;
            assert_eq!(
                h.prompts().await.len(),
                1,
                "retry acknowledgement without another prompt"
            );
        } else if accepted {
            assert!(result.unwrap());
        } else if mode == "stale-row" {
            assert!(!result.unwrap());
        } else {
            assert!(result.is_err());
        }
        assert_eq!(h.prompts().await.len(), usize::from(accepted));
        if accepted {
            let prompts = h.prompts().await;
            let params = prompts[0]["params"].clone();
            let marker = &params["_meta"]["reviewMonitoringMessage"];
            assert_eq!(
                marker["version"], 1,
                "committed monitor classification: {mode}"
            );
            let proof = original
                .store
                .get_monitor_message_provenance(&h.f.row.id, marker["messageId"].as_str().unwrap())
                .await
                .unwrap()
                .unwrap();
            let digest =
                proof
                    .envelope_sha256
                    .iter()
                    .fold(String::with_capacity(64), |mut output, byte| {
                        std::fmt::Write::write_fmt(&mut output, format_args!("{byte:02x}"))
                            .expect("writing to a String cannot fail");
                        output
                    });
            let mut plain = params.clone();
            plain.as_object_mut().unwrap().remove("_meta");
            assert_eq!(
                params,
                intent_acp::review_monitoring::payload::classify_prompt(
                    plain,
                    &proof.message.id,
                    &digest,
                )
                .unwrap(),
                "actual ACP payload must match exact committed evidence"
            );
            assert_eq!(proof.workspace_id, h.f.row.workspace_id);
        }
        if mode == "unsupported-read" {
            let conversation =
                h.f.manager
                    .services
                    .agent_get_conversation_op(
                        h.f.row.id.clone(),
                        None,
                        Some(h.f.row.workspace_id.clone()),
                        None,
                        None,
                        None,
                        None,
                        false,
                    )
                    .await
                    .unwrap();
            assert!(
                !conversation.to_string().contains("original queued wake"),
                "unsupported transcript reader must withhold the whole private wake"
            );
            let index =
                h.f.manager
                    .services
                    .agent_list_user_messages_page_op(
                        h.f.row.id.clone(),
                        Some(h.f.row.workspace_id.clone()),
                        None,
                        None,
                        None,
                    )
                    .await
                    .unwrap();
            assert!(
                !index.to_string().contains("original queued wake"),
                "unsupported message index must withhold private preview and metadata"
            );
            let services = &h.f.manager.services;
            let slim = services
                .agent_get_conversation_op(
                    h.f.row.id.clone(),
                    None,
                    Some(h.f.row.workspace_id.clone()),
                    None,
                    None,
                    None,
                    Some(intent_core::ConversationProjection::Slim),
                    false,
                )
                .await
                .unwrap();
            let history = services
                .agent_history_batch_op(h.f.row.id.clone(), None, 100)
                .await
                .unwrap();
            let summary = serde_json::to_value(
                services
                    .agent_get_op(h.f.row.id.clone(), Some(h.f.row.workspace_id.clone()))
                    .await
                    .unwrap(),
            )
            .unwrap();
            for value in [&conversation, &index, &slim, &history, &summary] {
                let encoded = value.to_string();
                assert!(!encoded.contains("original queued wake"));
                assert!(!encoded.contains("pr_monitor_wake"));
            }
            let stored = original
                .store
                .get_agent_messages_page(&h.f.row.id, 0, 100)
                .await
                .unwrap()
                .into_iter()
                .find(|message| {
                    message
                        .metadata
                        .as_ref()
                        .is_some_and(|m| m["type"] == "pr_monitor_wake")
                })
                .unwrap();
            assert!(stored.content.to_string().contains("original queued wake"));
            assert!(services
                .agent_get_message_block_op(
                    h.f.row.id.clone(),
                    stored.id.clone(),
                    format!("{}:0", stored.id),
                    Some(h.f.row.workspace_id.clone()),
                )
                .await
                .is_err());
            let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM event")
                .fetch_one(original.store.read_pool())
                .await
                .unwrap();
            services
                .publish_agent_message_events(&h.f.row.workspace_id, &h.f.row.id, &stored, None)
                .await;
            let after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM event")
                .fetch_one(original.store.read_pool())
                .await
                .unwrap();
            assert_eq!(
                before, after,
                "generic message events must withhold the whole envelope"
            );
        }
        let pending = original
            .store
            .get_pr_monitor(&row.monitor().monitor_id)
            .await
            .unwrap();
        if mode.starts_with("tracked") {
            assert!(pending.pending_changes.is_empty());
            assert_eq!(pending.baseline_snapshot, pending.last_snapshot);
            if mode == "tracked" {
                assert!(!original
                    .review_monitor_deliveries
                    .lock()
                    .unwrap()
                    .contains_key(&row.monitor().monitor_id));
            }
        } else {
            assert_eq!(
                pending.pending_changes,
                row.monitor().pending_changes,
                "transfer alone is not acknowledgement"
            );
        }
        h.finish().await;
    }

    // One test per mode: each case builds its own harness, and running them
    // in one loop exceeded the default slow-timeout on loaded hosts.
    mod normal_callback_monitor_prepared_turn_uses_original_runtime {
        use super::monitor_prepared_turn_uses_original_runtime;

        macro_rules! cases {
            ($($name:ident => $mode:literal,)+) => {$(
                #[intent_test_macros::daemon_test]
                async fn $name() {
                    monitor_prepared_turn_uses_original_runtime($mode).await;
                }
            )+};
        }

        cases! {
            accepted => "accepted",
            retired => "retired",
            stale_row => "stale-row",
            lost_slot => "lost-slot",
            queued => "queued",
            queued_retired => "queued-retired",
            refused_queue => "refused-queue",
            queue_idle => "queue-idle",
            queue_busy => "queue-busy",
            queue_drain_retired => "queue-drain-retired",
            unsupported_read => "unsupported-read",
            tracked => "tracked",
            tracked_ack_failure => "tracked-ack-failure",
        }
    }

    async fn monitor_message_commit_boundary(
        drop_caller: bool,
        abort_commit: bool,
        acknowledge: bool,
    ) {
        let h = NormalHarness::new(None, json!({})).await;
        let mut started = h.start().await.unwrap();
        h.call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
            .await;
        let authority = h
            .original
            .review_monitor_authorities
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
        let original = authority.original_services().unwrap();
        let row = original
            .store
            .load_active_qualified_pr_monitors()
            .await
            .unwrap()
            .pop()
            .unwrap();
        let metadata: intent_core::review_monitor::ReviewMonitorWakeMetadata =
            serde_json::from_value(json!({
                "type":"pr_monitor_wake", "monitorId":row.monitor().monitor_id,
                "repo":authority.binding.resource.repository.project_path,
                "prNumber":authority.binding.resource.number,
                "reason":"changes", "resource":authority.binding.resource,
            }))
            .unwrap();
        let observation = h
            .daemon({
                let original = original.clone();
                let authority = authority.clone();
                async move {
                    authority
                        .run_poll(Box::pin(authority.read_poll(&original)))
                        .await
                        .unwrap()
                        .unwrap()
                }
            })
            .await;
        let (prepared, connection, session_id) = h
            .daemon(async move {
                let prepared = started
                    .turn
                    .prompt
                    .as_mut()
                    .unwrap()
                    .prepare_monitor(authority, observation.delivery, "held private wake".into())
                    .await
                    .unwrap();
                (
                    prepared,
                    started.turn.connection.unwrap(),
                    started.session_id,
                )
            })
            .await;
        let row = if acknowledge {
            sqlx::query("UPDATE pr_monitor SET pending_changes = '[\"new commits pushed\"]', baseline_snapshot = '{\"fixture\":\"prior baseline\"}' WHERE monitor_id = ?")
                .bind(&row.monitor().monitor_id.0)
                .execute(original.store.write_pool()).await.unwrap();
            original
                .store
                .get_qualified_pr_monitor(&row.monitor().monitor_id)
                .await
                .unwrap()
        } else {
            row
        };
        let before = row.monitor().clone();
        let completion = Arc::new(prepared.completion(&row));
        let message = if acknowledge {
            let row = row.clone();
            let metadata = metadata.clone();
            h.daemon(async move {
                let message = prepared
                    .commit_message(
                        &row,
                        "ack-original-message",
                        &metadata,
                        "2026-10-09T22:00:00Z",
                    )
                    .await
                    .unwrap()
                    .unwrap();
                prepared.bind_committed(&message).await.unwrap();
                intent_acp::session::prompt_with_required_admission(
                    &connection,
                    &session_id,
                    serde_json::from_value(json!([{"type":"text","text":"held private wake"}]))
                        .unwrap(),
                    &intent_acp::session::ActivityTracker::new(),
                    Box::new(prepared),
                )
                .await
                .unwrap();
            })
            .await;
            assert!(completion.transferred());
            None
        } else {
            Some(prepared)
        };
        let entered = Arc::new(Notify::new());
        let signal = entered.clone();
        let (release, wait) = std::sync::mpsc::channel();
        let mut wait = Some(wait);
        let pool = original.store.write_pool();
        let mut writer = pool.acquire().await.unwrap();
        writer
            .lock_handle()
            .await
            .unwrap()
            .set_commit_hook(move || {
                if let Some(wait) = wait.take() {
                    signal.notify_one();
                    wait.recv_timeout(fixture_wait()).unwrap();
                }
                !abort_commit
            });
        drop(writer);
        let completed = completion.clone();
        let write = intent_core::spawn_daemon(crate::execution_call::background_execution(
            h.original.as_ref().clone(),
            None,
            async move {
                if acknowledge {
                    return completed.acknowledge("2026-10-09T23:00:00Z").await;
                }
                message
                    .unwrap()
                    .commit_message(
                        &row,
                        "held-monitor-message",
                        &metadata,
                        "2026-10-09T22:00:00Z",
                    )
                    .await
                    .map(|message| message.is_some())
            },
        ));
        tokio::time::timeout(fixture_wait(), entered.notified())
            .await
            .expect("actual monitor SQL COMMIT entered");
        if drop_caller {
            write.abort();
        }
        let origin = h.origin();
        let probe = origin.state.lock().unwrap().retirement.clone().unwrap();
        let retired = tokio::task::spawn_blocking(move || origin.retire());
        tokio::time::timeout(fixture_wait(), async {
            while !probe.detached_for_test() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            !retired.is_finished(),
            "retirement must join admitted monitor COMMIT"
        );
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_message WHERE id = 'held-monitor-message'",
        )
        .fetch_one(original.store.read_pool())
        .await
        .unwrap();
        assert_eq!(count, 0, "readers cannot see the uncommitted message");
        assert_eq!(
            original
                .store
                .get_pr_monitor(&before.monitor_id)
                .await
                .unwrap(),
            before
        );
        release.send(()).unwrap();
        tokio::time::timeout(fixture_wait(), retired)
            .await
            .unwrap()
            .unwrap();
        let outcome = tokio::time::timeout(fixture_wait(), write).await.unwrap();
        if drop_caller {
            assert!(outcome.unwrap_err().is_cancelled());
        } else if abort_commit {
            assert!(outcome.unwrap().is_err());
        } else {
            assert!(outcome.unwrap().unwrap());
        }
        let mut writer = tokio::time::timeout(fixture_wait(), pool.acquire())
            .await
            .unwrap()
            .unwrap();
        writer.lock_handle().await.unwrap().remove_commit_hook();
        drop(writer);
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_message WHERE id = 'held-monitor-message'",
        )
        .fetch_one(original.store.read_pool())
        .await
        .unwrap();
        assert_eq!(count, i64::from(!abort_commit && !acknowledge));
        assert_eq!(h.prompts().await.len(), usize::from(acknowledge));
        let saved = original
            .store
            .get_pr_monitor(&before.monitor_id)
            .await
            .unwrap();
        if acknowledge && !abort_commit {
            assert!(saved.pending_changes.is_empty());
            assert_eq!(saved.baseline_snapshot, saved.last_snapshot);
            tokio::time::timeout(fixture_wait(), async {
                while !completion.acknowledged() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(
                completion.acknowledged(),
                "worker retains commit fact after caller cancellation"
            );
        } else {
            assert_eq!(saved, before);
            assert!(!completion.acknowledged());
        }
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_message_retirement_joins_commit() {
        monitor_message_commit_boundary(false, false, false).await;
        monitor_message_commit_boundary(false, true, false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_message_dropped_caller_preserves_commit_fence() {
        monitor_message_commit_boundary(true, false, false).await;
        monitor_message_commit_boundary(true, true, false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_acknowledgement_retirement_joins_commit() {
        monitor_message_commit_boundary(false, false, true).await;
        monitor_message_commit_boundary(false, true, true).await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_acknowledgement_dropped_caller_preserves_commit_fence() {
        monitor_message_commit_boundary(true, false, true).await;
        monitor_message_commit_boundary(true, true, true).await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_monitor_message_requires_original_live_destination() {
        for mode in [
            "accepted",
            "retired",
            "stale-row",
            "wrong-resource",
            "waiting-account",
            "waiting-source",
            "waiting-cancel",
        ] {
            let h = NormalHarness::new(None, json!({})).await;
            let mut started = h.start().await.unwrap();
            let registered = h
                .call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
                .await;
            let authority = {
                let authorities = h.original.review_monitor_authorities.lock().unwrap();
                assert_eq!(authorities.len(), 1, "{registered}");
                authorities.values().next().unwrap().clone()
            };
            let original = authority.original_services().unwrap();
            let row = original
                .store
                .load_active_qualified_pr_monitors()
                .await
                .unwrap()
                .pop()
                .unwrap();
            let mut metadata: intent_core::review_monitor::ReviewMonitorWakeMetadata =
                serde_json::from_value(json!({
                    "type":"pr_monitor_wake", "monitorId":row.monitor().monitor_id,
                    "repo":authority.binding.resource.repository.project_path,
                    "prNumber":authority.binding.resource.number,
                    "reason":"changes", "resource":authority.binding.resource,
                }))
                .unwrap();
            if mode == "wrong-resource" {
                metadata.pr_number += 1;
            }
            let observation = h
                .daemon({
                    let authority = authority.clone();
                    let original = original.clone();
                    async move {
                        authority
                            .run_poll(Box::pin(authority.read_poll(&original)))
                            .await
                            .unwrap()
                            .unwrap()
                    }
                })
                .await;
            let prepared = h
                .daemon(async move {
                    started
                        .turn
                        .prompt
                        .as_mut()
                        .unwrap()
                        .prepare_monitor(
                            authority,
                            observation.delivery,
                            "private current wake".into(),
                        )
                        .await
                        .unwrap()
                })
                .await;
            if mode == "retired" {
                h.origin().retire();
            }
            if mode == "stale-row" {
                sqlx::query(
                    "UPDATE pr_monitor SET last_error = 'intervening update' WHERE monitor_id = ?",
                )
                .bind(&row.monitor().monitor_id.0)
                .execute(original.store.write_pool())
                .await
                .unwrap();
            }
            if mode.starts_with("waiting-") {
                let ready = Arc::new(Notify::new());
                *original.test_review_monitor_write_ready.lock().unwrap() = Some(ready.clone());
                let pool = original.store.write_pool();
                let writer = pool.acquire().await.unwrap();
                let row_for_write = row.clone();
                let write = intent_core::spawn_daemon(crate::execution_call::background_execution(
                    h.original.as_ref().clone(),
                    None,
                    async move {
                        prepared
                            .commit_message(
                                &row_for_write,
                                "current-monitor-message",
                                &metadata,
                                "2026-10-09T22:00:00Z",
                            )
                            .await
                    },
                ));
                tokio::time::timeout(fixture_wait(), ready.notified())
                    .await
                    .unwrap();
                assert!(
                    !write.is_finished(),
                    "original writer reservation is blocked"
                );
                match mode {
                    "waiting-account" => {
                        original.repository_connection_directory().retire().unwrap();
                    }
                    "waiting-source" => h.origin().retire(),
                    "waiting-cancel" => write.abort(),
                    _ => unreachable!(),
                }
                drop(writer);
                let outcome = tokio::time::timeout(fixture_wait(), write).await.unwrap();
                if mode == "waiting-cancel" {
                    assert!(outcome.unwrap_err().is_cancelled());
                } else {
                    assert!(outcome.unwrap().is_err());
                }
                drop(
                    tokio::time::timeout(fixture_wait(), pool.acquire())
                        .await
                        .unwrap()
                        .unwrap(),
                );
                let count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM agent_message WHERE id = 'current-monitor-message'",
                )
                .fetch_one(original.store.read_pool())
                .await
                .unwrap();
                assert_eq!(count, 0, "{mode}");
                let after = original
                    .store
                    .get_pr_monitor(&row.monitor().monitor_id)
                    .await
                    .unwrap();
                assert_eq!(after.pending_changes, row.monitor().pending_changes);
                assert!(h.prompts().await.is_empty());
                h.finish().await;
                continue;
            }
            let committed = h
                .daemon({
                    let row = row.clone();
                    async move {
                        prepared
                            .commit_message(
                                &row,
                                "current-monitor-message",
                                &metadata,
                                "2026-10-09T22:00:00Z",
                            )
                            .await
                    }
                })
                .await;
            match mode {
                "accepted" => assert!(committed.unwrap().is_some()),
                "stale-row" => assert!(committed.unwrap().is_none()),
                _ => assert!(committed.is_err()),
            }
            let count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM agent_message WHERE id = 'current-monitor-message'",
            )
            .fetch_one(original.store.read_pool())
            .await
            .unwrap();
            assert_eq!(count, i64::from(mode == "accepted"), "{mode}");
            let after = original
                .store
                .get_pr_monitor(&row.monitor().monitor_id)
                .await
                .unwrap();
            assert_eq!(after.pending_changes, row.monitor().pending_changes);
            assert!(
                h.prompts().await.is_empty(),
                "persistence is not prompt transfer"
            );
            h.finish().await;
        }
    }

    async fn monitor_prompt_requires_original_live_destination(retire_at: &'static str) {
        let h = NormalHarness::new(None, json!({})).await;
        h.auth
            .registry
            .apply(&[
                ("workspaceApi.toonOutput".into(), json!(false)),
                ("workspaceApi.maxOutputChars".into(), json!(0)),
            ])
            .unwrap();
        let mut started = h.start().await.unwrap();
        let registered = h
            .call(0, &h.confirmed(0).await, "return await ws.mr.monitor(4);")
            .await;
        let authorities = h
            .original
            .review_monitor_authorities
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(authorities.len(), 1, "{registered}");
        let authority = authorities[0].clone();
        let original = authority.original_services().unwrap();
        if retire_at.starts_with("acknowledge") || retire_at.contains("wrong-") {
            sqlx::query("UPDATE pr_monitor SET pending_changes = '[\"new commits pushed\"]', baseline_snapshot = '{\"fixture\":\"older baseline\"}' WHERE agent_id = ?")
                .bind(&h.f.row.id.0).execute(original.store.write_pool()).await.unwrap();
        }
        let row = original
            .store
            .load_active_qualified_pr_monitors()
            .await
            .unwrap()
            .pop()
            .unwrap();
        let metadata = serde_json::from_value(json!({
            "type":"pr_monitor_wake", "monitorId":row.monitor().monitor_id,
            "repo":authority.binding.resource.repository.project_path,
            "prNumber":authority.binding.resource.number,
            "reason":"changes", "resource":authority.binding.resource,
        }))
        .unwrap();
        let observation = h
            .daemon({
                let authority = authority.clone();
                async move {
                    authority
                        .run_poll(Box::pin(authority.read_poll(&original)))
                        .await
                        .unwrap()
                        .unwrap()
                }
            })
            .await;
        if retire_at == "before-prepare" {
            h.origin().retire();
        }
        let origin = h.origin();
        let services = h.original.clone();
        let agent_id = h.f.row.id.clone();
        let workspace_id = h.f.row.workspace_id.clone();
        let outcome = h
            .daemon(async move {
                let prepared = started
                    .turn
                    .prompt
                    .as_mut()
                    .unwrap()
                    .prepare_monitor(authority, observation.delivery, "private monitor wake".into())
                    .await;
                if retire_at == "before-prepare" {
                    assert!(prepared.is_err());
                    return false;
                }
                let prepared = prepared.unwrap();
                let completion = prepared.completion(&row);
                if retire_at.starts_with("acknowledge") {
                    assert!(completion.acknowledge("2026-10-09T23:00:00Z").await.is_err(),
                        "persistence or preparation cannot acknowledge a transfer");
                }
                let message = prepared.commit_message(&row, "original-wake", &metadata, "2026-10-09T22:00:00Z").await.unwrap().unwrap();
                prepared.bind_committed(&message).await.unwrap();
                if retire_at.starts_with("message-") {
                    let saved = services.store.get_agent_message_by_id(&agent_id, "original-wake").await.unwrap().unwrap();
                    if retire_at == "message-payload" {
                        let block = json!({"type":"tool_result","tool_use_id":"modified-monitor","output":"x".repeat(32_000)});
                        assert!(services.store.prestage_agent_message_payload(&agent_id, &saved.id, 0, &block).await.unwrap().is_some());
                    } else {
                        services.store.replace_agent_messages(&agent_id, &[]).await.unwrap();
                        if retire_at == "message-recreated" {
                            services.store.append_agent_message_with_id(
                                &agent_id, &saved.id, &saved.role, &saved.content,
                                saved.metadata.as_ref(), &saved.created_at,
                            ).await.unwrap();
                        }
                    }
                }
                if matches!(retire_at, "before-send" | "stream-retired") {
                    origin.retire();
                }
                let (input, mut foreign_reader) = tokio::io::duplex(4096);
                let (_foreign_writer, output) = tokio::io::duplex(4096);
                let foreign = Connection::new(input, output, None, intent_acp::ConnectionHooks::default());
                let destination: &Connection = if retire_at == "wrong-connection" {
                    &foreign
                } else {
                    started.turn.connection.as_ref().unwrap()
                };
                let mut blocks = json!([{"type":"text","text": if matches!(retire_at, "wrong-content" | "stream-wrong-content") {"substituted private wake"} else {"private monitor wake"}}]);
                if retire_at.ends_with("wrong-attachment") {
                    blocks.as_array_mut().unwrap().push(json!({
                        "type":"resource", "resource":{
                            "uri":"file:///private-monitor-attachment.txt",
                            "mimeType":"text/plain", "text":"substituted attachment"
                        }
                    }));
                }
                if retire_at.ends_with("wrong-metadata") {
                    blocks[0]["_meta"] = json!({"monitorPayload":"substituted metadata"});
                }
                let prompt = serde_json::from_value(blocks.clone()).unwrap();
                assert_eq!(serde_json::to_value(&prompt).unwrap(), blocks,
                    "mutation must survive ACP serialization: {retire_at}");
                if retire_at.starts_with("stream") {
                    let mut notifications = started.turn.notifications.lock().await;
                    let result = services.run_prompt_turn_captured(
                        started.turn.runtime.as_ref(),
                        &mut notifications,
                        &agent_id,
                        &workspace_id,
                        &started.session_id,
                        crate::provider_images::PreparedPrompt::new(prompt).await.unwrap(),
                        None,
                        Some(crate::agent_session::LocalPromptInput {
                            connection: destination,
                            captured: None,
                            required: Some(Box::new(prepared)),
                        }),
                        false,
                    ).await.is_ok();
                    if retire_at.contains("wrong-") {
                        assert!(!result);
                        assert!(completion.acknowledge("2026-10-09T23:00:01Z").await.is_err());
                        let saved = services.store.get_pr_monitor(&row.monitor().monitor_id).await.unwrap();
                        assert_eq!(saved.pending_changes, row.monitor().pending_changes);
                        assert_eq!(saved.baseline_snapshot, row.monitor().baseline_snapshot);
                    }
                    return result;
                }
                let result = intent_acp::session::prompt_with_required_admission(
                    destination,
                    if retire_at == "wrong-session" {
                        "another-session"
                    } else {
                        &started.session_id
                    },
                    prompt,
                    &intent_acp::session::ActivityTracker::new(),
                    Box::new(prepared),
                )
                .await
                .is_ok();
                if retire_at.contains("wrong-") {
                    assert!(!result);
                    assert!(completion.acknowledge("2026-10-09T23:00:01Z").await.is_err());
                    let saved = services.store.get_pr_monitor(&row.monitor().monitor_id).await.unwrap();
                    assert_eq!(saved.pending_changes, row.monitor().pending_changes);
                    assert_eq!(saved.baseline_snapshot, row.monitor().baseline_snapshot);
                }
                if retire_at.starts_with("acknowledge") {
                    assert!(result);
                    if retire_at == "acknowledge-retired" { origin.retire(); }
                    if retire_at == "acknowledge-stale" {
                        sqlx::query("UPDATE pr_monitor SET last_error = 'intervening poll' WHERE monitor_id = ?")
                            .bind(&row.monitor().monitor_id.0).execute(services.store.write_pool()).await.unwrap();
                    }
                    let acknowledged = completion.acknowledge("2026-10-09T23:00:01Z").await;
                    if retire_at == "acknowledge" {
                        assert!(acknowledged.unwrap());
                        assert!(!completion.acknowledge("2026-10-09T23:00:02Z").await.unwrap());
                    } else if retire_at == "acknowledge-stale" {
                        assert!(!acknowledged.unwrap());
                    } else {
                        assert!(acknowledged.is_err());
                    }
                    let saved = services.store.get_pr_monitor(&row.monitor().monitor_id).await.unwrap();
                    if retire_at == "acknowledge" {
                        assert!(saved.pending_changes.is_empty());
                        assert_eq!(saved.baseline_snapshot, saved.last_snapshot);
                    } else {
                        assert_eq!(saved.pending_changes, row.monitor().pending_changes);
                        assert_eq!(saved.baseline_snapshot, row.monitor().baseline_snapshot);
                    }
                }
                if retire_at == "wrong-connection" {
                    let mut byte = [0];
                    assert!(
                        tokio::time::timeout(
                            intentd_test_support::test_timeout(std::time::Duration::from_millis(30)),
                            tokio::io::AsyncReadExt::read(&mut foreign_reader, &mut byte)
                        )
                        .await
                        .is_err(),
                        "private frame reached another connection"
                    );
                }
                result
            })
            .await;
        let accepted =
            matches!(retire_at, "never" | "stream") || retire_at.starts_with("acknowledge");
        assert_eq!(outcome, accepted, "{retire_at}");
        let frames = h.prompts().await;
        assert_eq!(
            frames.len(),
            usize::from(accepted),
            "no substituted frame or base fallback: {retire_at}"
        );
        if retire_at.contains("wrong-") {
            let count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM agent_message WHERE agent_id = ? AND role = 'user'",
            )
            .bind(&h.f.row.id.0)
            .fetch_one(h.original.store.read_pool())
            .await
            .unwrap();
            assert_eq!(
                count, 1,
                "rejection must not duplicate the persisted wake: {retire_at}"
            );
        }
        if accepted {
            assert!(frames[0].to_string().contains("private monitor wake"));
        }
        h.finish().await;
    }

    // One test per mode: each case builds its own harness, and running them
    // in one loop exceeded the default slow-timeout on loaded hosts.
    mod normal_callback_monitor_prompt_requires_original_live_destination {
        use super::monitor_prompt_requires_original_live_destination;

        macro_rules! cases {
            ($($name:ident => $mode:literal,)+) => {$(
                #[intent_test_macros::daemon_test]
                async fn $name() {
                    monitor_prompt_requires_original_live_destination($mode).await;
                }
            )+};
        }

        cases! {
            never => "never",
            before_prepare => "before-prepare",
            before_send => "before-send",
            wrong_session => "wrong-session",
            wrong_connection => "wrong-connection",
            wrong_content => "wrong-content",
            wrong_attachment => "wrong-attachment",
            wrong_metadata => "wrong-metadata",
            stream => "stream",
            stream_retired => "stream-retired",
            stream_wrong_content => "stream-wrong-content",
            stream_wrong_attachment => "stream-wrong-attachment",
            stream_wrong_metadata => "stream-wrong-metadata",
            acknowledge => "acknowledge",
            acknowledge_retired => "acknowledge-retired",
            acknowledge_stale => "acknowledge-stale",
            message_replaced => "message-replaced",
            message_recreated => "message-recreated",
            message_payload => "message-payload",
        }
    }
    use crate::agent_manager::{
        AgentManager, BusEventSink, OriginalTurn, StartedSession, TurnOptions,
    };
    use intent_store::{RepositorySelectionChange, RepositorySelectionWriteResult};
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};

    const FACTS: &str = "[Repository facts — inert JSON lines]";

    // The canonical adapter and SDK stay exact. Only the native-process peer
    // consumes the real manager's bridge tuple directly over its original TCP
    // endpoint; executing the intentd bridge/native CLI is not proved here.
    const CONTROLS: &str = r"
const { connect } = await import('node:net');
const { RpcLines, deferred } = await moduleAt('tests/mcp-peer.mjs');
const { appendFileSync } = await import('node:fs');
const options = JSON.parse(readFileSync(process.env.CALLBACK_TEST_ROOT + '/controls.json', 'utf8'));
appendFileSync(process.env.CALLBACK_TEST_ROOT + '/launches.jsonl', JSON.stringify({argv:process.argv.slice(2),cwd:process.cwd()})+'\n');
let capability = options.capability ?? 'normal';
let heldPrompt = null;
let failLoad = null;
let promptErrors = [];
let streamed = false;
let next = options.registration ?? {};
const waiters = [];
const waitProcess = (i) => processes[i] ?? (waiters[i] ??= deferred()).promise;
class NormalQueryProcess extends ScriptedQueryProcess {
    async add(name, config) {
        if (this.clients.has(name)) {
            assert.deepEqual(this.clients.get(name).config, config);
            return false;
        }
        assert.equal(config.type, 'stdio');
        assert.equal(config.command, process.env.CALLBACK_TEST_ROOT + '/bridge-command');
        assert.deepEqual(config.args.slice(0,2), ['mcp-bridge','--connect']);
        assert.equal(config.args.length,3);
        const match = /^127\.0\.0\.1:(\d+)$/.exec(config.args[2]);
        assert.ok(match, 'only the original loopback endpoint');
        const socket = connect(Number(match[1]), '127.0.0.1');
        await new Promise((resolve,reject)=>{socket.once('connect',resolve);socket.once('error',reject);});
        socket.on('error',()=>{});
        const token = config.env?.INTENTD_MCP_BRIDGE_TOKEN;
        assert.ok(token, 'the bridge secret rides in the server env');
        socket.write(`intentd-mcp-bridge-auth ${token}\n`);
        const rpc = new RpcLines(socket,socket);
        await rpc.request('initialize',{protocolVersion:'2024-11-05',capabilities:{},clientInfo:{name:'normal-launch-scripted-native',version:'1'}});
        const tools = await rpc.request('tools/list');
        this.clients.set(name,{rpc,tools,config,close(){rpc.close();socket.destroy();}});
        return true;
    }
}
const initialize = agent.initialize.bind(agent);
agent.initialize = async p => {
    if (capability === 'initialize-error') throw new Error('original initialize failure');
    const result = await initialize(p);
    if (capability === 'absent') delete result._meta?.intentCallbackRegistration;
    if (capability === 'wrong') result._meta = {intentCallbackRegistration:{version:2,method:'_intent/session/register_mcp_callback'}};
    if (capability === 'malformed') result._meta = {intentCallbackRegistration:{version:'1',method:'_intent/session/register_mcp_callback'}};
    if (capability === 'unsolicited') result._meta = {intentCallbackRegistration:{version:1,method:'_intent/session/register_mcp_callback'}};
    return result;
};
agent.prompt = async () => {
    if (heldPrompt) {
        const hold = heldPrompt;
        hold.entered.resolve();
        await hold.release.promise;
        if (heldPrompt === hold) heldPrompt = null;
    }
    return {stopReason:'end_turn'};
};
";

    struct NormalHarness {
        f: Arc<Fixture>,
        original: Arc<crate::Services>,
        auth: crate::source_control_auth_ops::repository_owner::secret_reader::tests::Fixture,
        git: crate::repository_admission_source_tests::fixtures::Fixture,
        http: crate::repository_read_source::tests::ReadServer,
        scratch: tempfile::TempDir,
        launcher: PathBuf,
        /// Prompt admissions run out only when a test expires this (never
        /// by the 1 s clock a loaded host loses).
        admission_deadline: intent_acp::transport::AdmissionDeadline,
        _environment: crate::agent_manager::tests::EnvGuard,
    }

    fn quoted(path: &Path) -> String {
        format!("'{}'", path.to_str().unwrap().replace('\'', "'\\''"))
    }

    fn launcher(scratch: &Path, adapter: &Path, node: &Path) -> PathBuf {
        let base =
            include_str!("../../../../../intent-acp/tests/fixtures/claude_callback_peer.mjs");
        let script = base
            .replace("const requests = [];", &format!("const requests = [];\n{CONTROLS}"))
            .replace("new ScriptedQueryProcess(options)", "new NormalQueryProcess(options)")
            .replace("processes.push(child);", r"
if(next.hold) child.hold=deferred();
child.error=next.error ?? null;
next={};
processes.push(child); waiters[processes.length-1]?.resolve(child);
")
            .replace(r#"case "fixture/inspect": return {"#, r#"
case "fixture/next": next=p; return {};
case "fixture/hold-prompt": heldPrompt={entered:deferred(),release:deferred()}; return {};
case "fixture/prompt-entered": await heldPrompt.entered.promise; return {};
case "fixture/release-prompt": heldPrompt.release.resolve(); return {};
case "fixture/names": return [...processes[p.query ?? 0].clients.keys()];
case "fixture/configs": return [...processes[p.query ?? 0].clients.values()].map(c=>c.config);
case "fixture/prompts": return requests.filter(r=>r.method==='session/prompt');
case "fixture/fail-load": failLoad=p.error ?? 'lost original session'; return {};
case "fixture/faults": promptErrors=p.errors; streamed=p.stream ?? false; return {};
case "fixture/entered": return (await waitProcess(p.query ?? 0)).setEntered.promise;
case "fixture/release": processes[p.query ?? 0].hold?.resolve(); return {};
case "fixture/inspect": return {"#)
            .replace("requests.push({ method: frame.method, params: frame.params });", r"
requests.push({id:frame.id,method:frame.method,params:frame.params});
if(frame.method==='session/load' && failLoad) {
    const message=failLoad;failLoad=null;
    process.stdout.write(JSON.stringify({jsonrpc:'2.0',id:frame.id,error:{code:-32603,message}})+'\n');return;
}
if(frame.method==='session/prompt' && promptErrors.length) {
    if(streamed) process.stdout.write(JSON.stringify({jsonrpc:'2.0',method:'session/update',params:{sessionId:frame.params.sessionId,update:{sessionUpdate:'agent_message_chunk',content:{type:'text',text:'completed original output'}}}})+'\n');
    process.stdout.write(JSON.stringify({jsonrpc:'2.0',id:frame.id,error:{code:-32603,message:promptErrors.shift()}})+'\n');return;
}
");
        assert_ne!(script, base);
        let peer = scratch.join("peer.mjs");
        std::fs::write(&peer, script).unwrap();
        let path = scratch.join("adapter");
        let text = format!(
            "#!/bin/sh\nexec /usr/bin/env -i PATH=/usr/bin:/bin HOME={root} CLAUDE_CONFIG_DIR={root} XDG_CONFIG_HOME={root} TMPDIR={root} CALLBACK_TEST_ROOT={root} NODE_DISABLE_COMPILE_CACHE=1 DD_TRACE_ENABLED=false DD_INJECTION_ENABLED=false DD_INSTRUMENT_SERVICE_WITH_APM=false DD_INJECT_NATIVE=never DD_INSTRUMENTATION_TELEMETRY_ENABLED=false DO_NOT_TRACK=1 CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 {node} --permission --allow-fs-read={adapter} --allow-fs-read={root} --allow-fs-write={root} {peer} {adapter} \"$@\"\n",
            root=quoted(scratch), adapter=quoted(adapter), peer=quoted(&peer), node=quoted(node),
        );
        std::fs::write(&path, text).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        path
    }

    // Exercise current main's canonical runtime discovery and pinned npx
    // selection. The disposable CLI accepts only --version; the npx peer
    // checks the real prepared launch and runs the already verified adapter
    // fixture. Neither shim loads user credentials or installs a package.
    fn launch_environment(
        scratch: &Path,
        launcher: &Path,
        node: &Path,
    ) -> crate::agent_manager::tests::EnvGuard {
        let bin = scratch.join("bin");
        std::fs::create_dir(&bin).unwrap();
        let executable = |name: &str, source: String| {
            let path = bin.join(name);
            std::fs::write(&path, source).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        };
        executable("node", format!("#!/bin/sh\nexec {} \"$@\"\n", quoted(node)));
        executable("claude", format!(
            "#!/bin/sh\n[ \"$#\" = 1 ] && [ \"$1\" = --version ] || exit 91\nprintf 'version\\n' >> {record}\nprintf '%s\\n' '{current}'\n",
            record = quoted(&scratch.join("cli-versions")),
            current = intent_providers::test_support::current_cli_version(
                intent_providers::installed_cli::InstalledCli::Claude
            ),
        ));
        executable(
            "npx",
            intent_acp::fake_npx::FakeNpx::new(intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE)
                .version("11.19.0")
                .then(&format!(
                    "[ \"$CLAUDE_CODE_EXECUTABLE\" = {runtime} ] || exit 93\nprintf '%s\\n' \"$PWD\" >> {record}\nexec {launcher}",
                    runtime = quoted(&bin.join("claude")),
                    record = quoted(&scratch.join("npx-launches")),
                    launcher = quoted(launcher),
                ))
                .script(),
        );
        let search = std::env::join_paths(
            std::iter::once(bin).chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
        )
        .unwrap();
        crate::agent_manager::tests::EnvGuard::set_all(&[("PATH", search.to_str().unwrap())])
    }

    impl NormalHarness {
        async fn new(stamp: Option<&str>, options: Value) -> Self {
            let scratch = crate::test_support::test_tempdir("normal-callback-launch");
            std::fs::write(scratch.path().join("controls.json"), options.to_string()).unwrap();
            let adapter = super::callback_adapter_fixture();
            let node = intent_core::canonicalize(
                intent_providers::find_node().expect("installed Node fixture prerequisite"),
            )
            .unwrap();
            let launcher = launcher(scratch.path(), &adapter, &node);
            let environment = launch_environment(scratch.path(), &launcher, &node);
            let http = crate::repository_read_source::tests::ReadServer::new().await;
            let mut auth = crate::source_control_auth_ops::repository_owner::secret_reader::tests::Fixture::new(&http.fixture).await;
            auth.registry
                .apply(&[
                    ("providers.paths".into(), json!({"claude-code":launcher})),
                    (
                        "sourceControl.github.exposeGitCredentialToChildren".into(),
                        json!(false),
                    ),
                ])
                .unwrap();
            let mut git = crate::repository_admission_source_tests::fixtures::Fixture::new().await;
            let path = scratch.path().join("repo");
            std::fs::rename(&git.path, &path).unwrap();
            git.path = path;
            git.workspace.repository_path = Some(git.path.to_str().unwrap().into());
            // This fixture qualifies its original recipient explicitly; real
            // runtime session creation and all authority checks remain intact.
            let mut service = auth.service.as_ref().clone();
            service.test_review_monitoring_recipient = true;
            auth.service = Arc::new(service);
            let bus = crate::events::EventBus::new(auth.service.store.clone());
            let original = Arc::new(
                auth.service
                    .as_ref()
                    .clone()
                    .with_workspaces_root(scratch.path().join("workspaces"))
                    .with_event_bus(bus.clone()),
            );
            auth.service = original.clone();
            original
                .store
                .insert_workspace(&git.workspace)
                .await
                .unwrap();
            git.store = original.store.clone();
            git.git(
                &git.path,
                &[
                    "remote",
                    "add",
                    "origin",
                    &format!(
                        "{}/group/project.git",
                        http.fixture.descriptor.instance().as_str()
                    ),
                ],
            );
            let row = if let Some(stamp) = stamp {
                let mut row = json!({"id":intent_core::AgentId::new(),"workspaceId":git.workspace.id,"name":"saved normal launch","provider":"claude-code","model":"fixture-model","status":"idle","createdAt":"2026-09-28T00:00:00Z","updatedAt":"2026-09-28T00:00:00Z"});
                if stamp == "<retired3.0>" {
                    row["harnessVersion"] = json!("3.0");
                    row["retiredAt"] = json!("2026-09-28T00:00:00Z");
                } else if stamp != "<missing>" {
                    row["harnessVersion"] = json!(stamp);
                }
                let row = serde_json::from_value(row).unwrap();
                original.store.insert_agent_session(&row).await.unwrap();
                row
            } else {
                let result = original
                    .agent_create_op(
                        git.workspace.id.clone(),
                        Some("normal launch".into()),
                        Some("fixture-model".into()),
                        None,
                        None,
                        None,
                        false,
                        intent_core::AgentCreateExtra {
                            provider: Some("claude-code".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    result["agent"]["harnessVersion"],
                    intent_core::CURRENT_HARNESS_VERSION
                );
                original
                    .store
                    .get_agent_session_with_transcript(&intent_core::AgentId::from(
                        result["agent"]["id"].as_str().unwrap(),
                    ))
                    .await
                    .unwrap()
            };
            let manager = Arc::new(
                AgentManager::new(
                    original.as_ref().clone(),
                    Arc::new(BusEventSink::new(bus)),
                    4,
                )
                .with_mcp_bridge_exe(scratch.path().join("bridge-command"))
                .with_agent_config_root(scratch.path().join("configs")),
            );
            original.attach_agent_manager(&manager);
            let admission_deadline = intent_acp::transport::AdmissionDeadline::default();
            manager.set_admission_deadline(admission_deadline.clone());
            let f = Arc::new(Fixture {
                dir: crate::test_support::test_tempdir("normal-launch-accounting"),
                manager,
                row,
            });
            f.count_writes().await;
            let h = Self {
                f,
                original,
                auth,
                git,
                http,
                scratch,
                launcher,
                admission_deadline,
                _environment: environment,
            };
            h.select(RepositorySelectionChange::Automatic).await;
            h
        }
        async fn select(&self, change: RepositorySelectionChange) {
            let before = self
                .original
                .store
                .repository_selection_snapshot(&self.git.root())
                .await
                .unwrap();
            assert!(matches!(
                self.original
                    .store
                    .write_repository_selection(&before, change)
                    .await
                    .result
                    .unwrap(),
                RepositorySelectionWriteResult::Applied(_)
                    | RepositorySelectionWriteResult::Unchanged(_)
            ));
        }
        fn connection(&self) -> Arc<Connection> {
            self.f.manager.handles.lock().unwrap()[&self.f.row.id]
                .execution
                .connection()
                .unwrap()
        }
        fn origin(&self) -> Arc<RepositoryOrigin> {
            self.f.manager.handles.lock().unwrap()[&self.f.row.id]
                .repository_origin
                .clone()
        }
        async fn daemon<T: Send + 'static>(
            &self,
            body: impl std::future::Future<Output = T> + Send + 'static,
        ) -> T {
            intent_core::spawn_daemon(crate::execution_call::background_execution(
                self.original.as_ref().clone(),
                None,
                body,
            ))
            .await
            .unwrap()
        }
        async fn start(&self) -> intent_core::Result<StartedSession> {
            let f = self.f.clone();
            let result = self
                .daemon(async move {
                    f.manager
                        .ensure_started_owned(&f.row.id, &f.row.workspace_id)
                        .await
                })
                .await;
            if result.is_err() {
                let stderr = self
                    .f
                    .manager
                    .handles
                    .lock()
                    .unwrap()
                    .get(&self.f.row.id)
                    .map(|h| h.execution.connection().unwrap().recent_stderr());
                eprintln!("normal launch stderr: {stderr:?}");
            }
            result
        }
        async fn create_only(&self) {
            let f = self.f.clone();
            let cwd = self.git.path.clone();
            self.daemon(async move {
                let row = f.stored().await;
                let workspace = f
                    .manager
                    .services
                    .store
                    .get_workspace(&row.workspace_id)
                    .await
                    .unwrap();
                let settings = f.manager.services.effective_settings();
                let r =
                    crate::agent_manager::resolve_spawn(&row, Some(&workspace), &settings, None)
                        .unwrap();
                let mut o = intent_acp::SpawnOptions::new(&r.provider);
                o.cwd = Some(&cwd);
                o.model = r.model.as_deref();
                o.provider_binary = r.provider_binary.as_deref();
                o.npx_fallback_binary = r.npx_fallback_binary.as_deref();
                o.npx_fallback_package = r.npx_fallback_package;
                o.extra_env = r.extra_env.clone();
                f.manager
                    .create_agent(
                        row.id,
                        row.workspace_id,
                        row.name,
                        "default",
                        cwd.clone(),
                        &o,
                    )
                    .await
                    .unwrap();
            })
            .await;
        }
        async fn rpc(&self, method: &str, params: Value) -> Value {
            let c = self.connection();
            c.request_timeout(method, params, fixture_wait())
                .await
                .unwrap_or_else(|e| panic!("{method}: {e}; {:?}", c.recent_stderr()))
        }
        async fn confirmed(&self, query: usize) -> String {
            let names = self.rpc("fixture/names", json!({"query":query})).await;
            let names = names
                .as_array()
                .unwrap()
                .iter()
                .filter_map(Value::as_str)
                .filter(|n| n.starts_with("intent-callback-"))
                .collect::<Vec<_>>();
            assert_eq!(names.len(), 1);
            names[0].into()
        }
        async fn call(&self, query: usize, name: &str, code: &str) -> Value {
            self.rpc(
                "fixture/call",
                json!({"query":query,"name":name,"code":code}),
            )
            .await
        }
        async fn capture(&self) -> OriginalTurn {
            let f = self.f.clone();
            self.daemon(async move { f.manager.capture_turn(&f.row.id).unwrap() })
                .await
        }
        async fn dispatch(
            &self,
            id: &str,
            turn: OriginalTurn,
            text: &str,
        ) -> intent_core::Result<intent_acp::session::StopReason> {
            let f = self.f.clone();
            let id = id.to_owned();
            let text = text.to_owned();
            self.daemon(async move {
                f.manager
                    .run_turn_owned(
                        &f.row.id,
                        &f.row.workspace_id,
                        &id,
                        crate::provider_images::PreparedPrompt::new(
                            serde_json::from_value(json!([{"type":"text","text":text}])).unwrap(),
                        )
                        .await?,
                        None,
                        turn,
                    )
                    .await
            })
            .await
        }
        async fn prompts(&self) -> Vec<Value> {
            serde_json::from_value(self.rpc("fixture/prompts", json!({})).await).unwrap()
        }
        /// Serve this launch's confirmed servers with the shared quota script
        /// budget (before `start`); use [`Self::quota_call`].
        fn quota_budget(&self) {
            let origin = self.origin();
            let mut state = origin.state.lock().unwrap();
            Arc::get_mut(state.blueprint.as_mut().unwrap())
                .unwrap()
                .server
                .workspace_api_timeout = Some(quota_script::QUOTA_SCRIPT_BUDGET);
        }
        async fn quota_call(&self, subcase: &str, query: usize, name: &str, code: &str) -> Value {
            let origin = self.origin();
            quota_fixture_call(subcase, &origin, self.connection(), query, name, code).await
        }
        fn decorate(&self, control: Arc<NativeControl>) {
            let origin = self.origin();
            let mut state = origin.state.lock().unwrap();
            Arc::get_mut(state.blueprint.as_mut().unwrap())
                .unwrap()
                .server
                .context_decorator = Some(Arc::new(move |c| control.wrap(c)));
        }
        async fn finish(self) {
            let owner = self
                .origin()
                .state
                .lock()
                .unwrap()
                .endpoint
                .as_ref()
                .and_then(|e| e.live.as_ref())
                .and_then(|l| l.owner.as_ref().ok())
                .cloned();
            self.f.manager.kill_child_only(&self.f.row.id).await;
            if let Some(owner) = owner {
                owner.drain_jobs().await;
            }
        }
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_launch_created_session_uses_real_settings_spawn_and_worker() {
        let h = NormalHarness::new(None, json!({})).await;
        assert!(h.f.manager.handles.lock().unwrap().is_empty());
        let s = h.start().await.unwrap();
        assert!(s
            .turn
            .prompt
            .as_ref()
            .unwrap()
            .captured
            .as_ref()
            .unwrap()
            .is_ok());
        let c = h.connection();
        assert!(Arc::ptr_eq(&c, s.turn.connection.as_ref().unwrap()));
        assert_eq!(
            h.rpc("fixture/permissions", json!({})).await,
            json!({"filesystem":"denied","native":"denied"})
        );
        let launches = std::fs::read_to_string(h.scratch.path().join("launches.jsonl")).unwrap();
        assert_eq!(launches.lines().count(), 1);
        let launch: Value = serde_json::from_str(launches.lines().next().unwrap()).unwrap();
        assert_eq!(
            launch["argv"].as_array().unwrap().len(),
            1,
            "the checked npx fixture invokes the adapter peer without protocol arguments"
        );
        let launch_cwd = PathBuf::from(launch["cwd"].as_str().unwrap());
        assert!(launch_cwd.starts_with(h.scratch.path().join("configs")));
        assert_ne!(launch_cwd, h.git.path);
        assert_eq!(
            std::fs::read_to_string(h.scratch.path().join("npx-launches"))
                .unwrap()
                .trim(),
            launch_cwd.to_str().unwrap()
        );
        // The launch's identity probe, plus harness 3.10's native repo-rule
        // check (`native_rules::local_executor`), whose process-wide cache
        // probes the CLI once per daemon and CLI build.
        assert_eq!(
            std::fs::read_to_string(h.scratch.path().join("cli-versions")).unwrap(),
            "version\nversion\n"
        );
        let name = h.confirmed(0).await;
        let a = h.call(0, &name, "const a=await ws.mr.snapshot(4); const b=await ws.pr.snapshot(4); if(JSON.stringify(a)!==JSON.stringify(b)) throw Error('alias mismatch'); return a;").await;
        assert!(
            a.to_string().contains("actual review") && a.to_string().contains(FACTS),
            "{a}"
        );
        assert_eq!(
            h.http.count(),
            4,
            "both aliases reuse one request's real fetch"
        );
        let pending = h
            .call(0, "workspace-mcp", "return await ws.pr.snapshot(4);")
            .await;
        assert!(pending
            .to_string()
            .contains("Addressed review monitoring unavailable"));
        h.dispatch(&s.session_id, s.turn, "normal original prompt")
            .await
            .unwrap();
        h.f.manager
            .send_message(
                h.f.row.id.clone(),
                h.f.row.workspace_id.clone(),
                "normal worker continuation".into(),
                None,
                TurnOptions::default(),
            )
            .await
            .unwrap();
        tokio::time::timeout(fixture_wait(), async {
            while h.f.manager.is_busy(&h.f.row.id) || h.f.manager.slots.has_workers() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let prompts = h.prompts().await;
        assert_eq!(prompts.len(), 2);
        assert!(prompts
            .iter()
            .all(|p| p["params"]["sessionId"] == s.session_id));
        // The continuation repeats no unchanged facts (#10786).
        assert!(prompts[0].to_string().contains(FACTS));
        assert!(!prompts[1].to_string().contains(FACTS));
        assert_ne!(prompts[0]["id"], prompts[1]["id"]);
        assert_eq!(h.f.writes().await, 1);
        assert_eq!(
            h.f.stored().await.harness_version,
            intent_core::CURRENT_HARNESS_VERSION
        );
        {
            let origin = h.origin();
            let state = origin.state.lock().unwrap();
            let live = state.endpoint.as_ref().unwrap().live.as_ref().unwrap();
            assert!(Arc::ptr_eq(
                &live.owner.as_ref().unwrap().services,
                &state
                    .blueprint
                    .as_ref()
                    .unwrap()
                    .server
                    .original
                    .as_ref()
                    .unwrap()
                    .0
            ));
        }
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_launch_legacy_and_original_eligibility_stay_ordinary() {
        for stamp in ["<missing>", "1.0", "2.9", "unknown-future", "<retired3.0>"] {
            let h = NormalHarness::new(Some(stamp), json!({"capability":"unsolicited"})).await;
            let before_http = h.http.count();
            let started = h.start().await;
            if stamp == "<retired3.0>" {
                // Current main rejects a retired agent before creating its
                // physical runtime. Callback eligibility cannot revive it.
                assert!(
                    matches!(&started, Err(intent_core::Error::InvalidParams(message)) if message.contains("retired")),
                    "{:?}",
                    started.as_ref().err()
                );
                assert!(h.f.manager.handles.lock().unwrap().is_empty());
                assert!(!h.f.manager.slots.has_workers());
                assert!(!h.scratch.path().join("launches.jsonl").exists());
                assert_eq!(h.f.writes().await, 0);
                assert_eq!(h.http.count(), before_http);
                assert_eq!(h.f.stored().await.retired_at, h.f.row.retired_at);
                continue;
            }
            let s = started.unwrap();
            assert!(s.turn.prompt.is_none());
            assert!(h.origin().state.lock().unwrap().endpoint.is_none());
            h.dispatch(&s.session_id, s.turn, "saved ordinary prompt")
                .await
                .unwrap();
            let observed = h.rpc("fixture/inspect", json!({})).await;
            assert_eq!(count_requests(&observed, METHOD), 0);
            // No callback or monitoring offer; the only client `_meta` is
            // the §5.5b worker request claude-code always makes.
            let meta = &observed["requests"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["method"] == "initialize")
                .unwrap()["params"]["clientCapabilities"]["_meta"];
            assert_eq!(
                meta.as_object()
                    .map(|m| m.keys().cloned().collect::<Vec<_>>()),
                Some(vec!["jetbrains".to_string()]),
                "{meta}"
            );
            assert!(!h.prompts().await[0].to_string().contains(FACTS));
            h.finish().await;
        }
        let h = NormalHarness::new(None, json!({})).await;
        h.create_only().await;
        let origin = h.origin();
        let row = h.f.stored().await;
        let p = intent_providers::provider_config("claude-code");
        assert_eq!(origin.callback_offer(&row, p), CallbackOffer::V1);
        for changed in [0, 1, 2] {
            let mut altered = row.clone();
            match changed {
                0 => altered.retired_at = Some("2026-09-28T00:00:00Z".into()),
                1 => altered.workspace_id = intent_core::WorkspaceId::new(),
                _ => altered.id = intent_core::AgentId::new(),
            }
            assert_eq!(origin.callback_offer(&altered, p), CallbackOffer::Disabled);
        }
        assert_eq!(
            origin.callback_offer(&row, intent_providers::provider_config("codex")),
            CallbackOffer::Disabled
        );
        assert_eq!(
            RepositoryOrigin::unavailable().callback_offer(&row, p),
            CallbackOffer::Disabled
        );
        origin.retire();
        assert_eq!(origin.callback_offer(&row, p), CallbackOffer::Disabled);
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_launch_negotiation_failure_and_timeout_never_acknowledge() {
        for mode in [
            "absent",
            "wrong",
            "malformed",
            "initialize-error",
            "registration-error",
            "registration-timeout",
        ] {
            let options = match mode {
                "registration-error" => json!({"registration":{"error":"original SDK refusal"}}),
                "registration-timeout" => json!({"registration":{"hold":true}}),
                _ => json!({"capability":mode}),
            };
            let h = NormalHarness::new(None, options).await;
            let started = h.start().await;
            if mode == "initialize-error" {
                assert!(started.is_err());
                assert_eq!(h.f.writes().await, 0);
            } else {
                let s = started.unwrap();
                let prompt_only = matches!(mode, "absent" | "wrong" | "malformed");
                if prompt_only {
                    let prompt = s
                        .turn
                        .prompt
                        .as_ref()
                        .expect("original current prompt capture");
                    assert!(!prompt.binding.requires_callback_ack);
                    assert!(!prompt.binding.acknowledged.load(Ordering::SeqCst));
                } else {
                    // A negotiated Query that fails registration cannot fall
                    // back to prompt-only ownership or acknowledge monitoring.
                    assert!(s.turn.prompt.is_none());
                }
                h.dispatch(
                    &s.session_id,
                    s.turn,
                    "ordinary despite missing optional registration",
                )
                .await
                .unwrap();
                assert_eq!(
                    h.prompts().await[0].to_string().matches(FACTS).count(),
                    usize::from(prompt_only),
                    "{mode}: guidance does not acknowledge callback registration"
                );
                let observed = h.rpc("fixture/inspect", json!({})).await;
                assert_eq!(
                    count_requests(&observed, METHOD),
                    usize::from(mode.starts_with("registration-"))
                );
                assert_eq!(h.f.writes().await, 1);
                let denied = h
                    .call(
                        0,
                        "workspace-mcp",
                        "try{return await ws.pr.snapshot(4)}catch(e){return e.message}",
                    )
                    .await;
                assert!(denied
                    .to_string()
                    .contains("Addressed review monitoring unavailable"));
                if mode == "registration-timeout" {
                    h.rpc("fixture/release", json!({})).await;
                }
            }
            assert!(h.origin().state.lock().unwrap().endpoint.is_none());
            h.finish().await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_launch_load_recreate_and_retry_keep_original_capture() {
        let h = NormalHarness::new(None, json!({})).await;
        let first = h.start().await.unwrap();
        h.dispatch(&first.session_id, first.turn, "warmup")
            .await
            .unwrap();
        let f = h.f.clone();
        let cwd = h.git.path.clone();
        let loaded = h
            .daemon(async move {
                f.manager
                    .start_session_owned(
                        &f.row.id,
                        cwd,
                        intent_providers::provider_config("claude-code"),
                    )
                    .await
                    .unwrap()
            })
            .await;
        assert_eq!(loaded.session_id, first.session_id);
        assert_eq!(h.f.writes().await, 1);
        h.dispatch(&loaded.session_id, loaded.turn, "loaded")
            .await
            .unwrap();
        h.rpc(
            "fixture/fail-load",
            json!({"error":"lost original session"}),
        )
        .await;
        let f = h.f.clone();
        let cwd = h.git.path.clone();
        let fresh = h
            .daemon(async move {
                f.manager
                    .start_session_owned(
                        &f.row.id,
                        cwd,
                        intent_providers::provider_config("claude-code"),
                    )
                    .await
                    .unwrap()
            })
            .await;
        assert_ne!(fresh.session_id, first.session_id);
        assert_eq!(h.f.writes().await, 2);
        h.dispatch(&fresh.session_id, fresh.turn, "new warmup")
            .await
            .unwrap();
        h.rpc(
            "fixture/faults",
            json!({"errors":["Internal error: fetch failed (ECONNRESET)"]}),
        )
        .await;
        h.dispatch(&fresh.session_id, h.capture().await, "ordinary retry")
            .await
            .unwrap();
        let prompts = h.prompts().await;
        assert_eq!(prompts.len(), 5);
        assert_ne!(prompts[3]["id"], prompts[4]["id"]);
        // Each new provider session gets the facts once; the retry follows a
        // delivered warmup on the same session (#10786).
        assert!(prompts[..3].iter().all(|p| p.to_string().contains(FACTS)));
        assert!(prompts[3..].iter().all(|p| !p.to_string().contains(FACTS)));
        h.rpc(
            "fixture/fail-load",
            json!({"error":"Authentication required: please run claude auth login"}),
        )
        .await;
        let f = h.f.clone();
        let cwd = h.git.path.clone();
        let denied = h
            .daemon(async move {
                f.manager
                    .start_session_owned(
                        &f.row.id,
                        cwd,
                        intent_providers::provider_config("claude-code"),
                    )
                    .await
            })
            .await;
        assert!(denied.is_err());
        assert_eq!(h.f.writes().await, 2);
        let observed = h.rpc("fixture/inspect", json!({})).await;
        assert_eq!(count_requests(&observed, "session/new"), 2);
        assert_eq!(count_requests(&observed, "session/load"), 3);
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_launch_optional_and_required_keep_completed_effect_truth() {
        for required in [false, true] {
            let h = NormalHarness::new(None, json!({})).await;
            h.create_only().await;
            let control = Arc::new(NativeControl::default());
            h.decorate(control.clone());
            h.quota_budget();
            h.start().await.unwrap();
            let name = h.confirmed(0).await;
            let zero = h.call(0, &name, "return 'authentic zero';").await;
            assert!(
                zero.to_string().contains("authentic zero") && zero.to_string().contains(FACTS)
            );
            let gate = control.at(Boundary::TcpResponse, false);
            let conn = h.connection();
            let task = tokio::spawn(async move {
                conn.request_timeout("fixture/call",json!({"query":0,"name":name,"code":"await ws.workspace.setStatusMessage('completed original effect'); await ws.pr.snapshot(4); return 'completed private result';"}),fixture_wait()).await.unwrap()
            });
            gate.wait_reached().await;
            if required {
                h.select(RepositorySelectionChange::ExplicitRemote {
                    remote_name: "gone-now".into(),
                })
                .await;
            } else {
                h.auth
                    .registry
                    .apply(&[("git.autoCommit".into(), json!(false))])
                    .unwrap();
            }
            gate.release();
            let result = task.await.unwrap();
            assert!(!result.to_string().contains(FACTS), "{result}");
            assert_eq!(
                result.to_string().contains("completed private result"),
                !required,
                "{result}"
            );
            assert_eq!(
                h.original
                    .store
                    .get_workspace(&h.f.row.workspace_id)
                    .await
                    .unwrap()
                    .status_message
                    .as_deref(),
                Some("completed original effect")
            );
            if required {
                assert!(result
                    .to_string()
                    .contains("Private result delivery refused"));
                h.select(RepositorySelectionChange::Automatic).await;
                let failed = h
                    .quota_call(
                        "normal-launch-failed-seal",
                        0,
                        &h.confirmed(0).await,
                        "for(let i=0;i<64;i++){try{await ws.pr.snapshot(4)}catch(e){}} return 'caught is not zero';",
                    )
                    .await;
                assert!(failed
                    .to_string()
                    .contains("Private result delivery refused"));
                assert!(!failed.to_string().contains("caught is not zero"));
                assert!(!failed.to_string().contains(FACTS));
            }
            h.finish().await;
        }
    }

    // Direct bounded-preparation companion on a normally launched owner. The
    // ordinary Services settings reads intentionally precede the held snapshot.
    #[intent_test_macros::daemon_test]
    async fn normal_callback_launch_budget_omits_only_guidance_and_drains_owned_job() {
        let h = NormalHarness::new(None, json!({})).await;
        let mut started = h.start().await.unwrap();
        let owner = h
            .origin()
            .state
            .lock()
            .unwrap()
            .endpoint
            .as_ref()
            .unwrap()
            .live
            .as_ref()
            .unwrap()
            .owner
            .as_ref()
            .unwrap()
            .clone();
        let held = crate::repository_context_live::tests::BlockingHold::new();
        let registry = h.auth.registry.clone();
        let block = held.clone();
        let holder = tokio::task::spawn_blocking(move || {
            registry.context_hold_snapshot_for_test(|| block.wait());
        });
        held.reached().await;
        h.daemon(async move {
            let guidance = started.turn.prompt.as_mut().unwrap().prepare().await;
            assert!(guidance.is_none());
            intent_acp::session::prompt_with_guidance(
                started.turn.connection.as_ref().unwrap(),
                &started.session_id,
                serde_json::from_value(
                    json!([{"type":"text","text":"base after actual H budget"}]),
                )
                .unwrap(),
                &intent_acp::session::ActivityTracker::new(),
                guidance,
            )
            .await
            .unwrap();
        })
        .await;
        assert!(!h.prompts().await[0].to_string().contains(FACTS));
        h.origin().interrupt_requests();
        let mut drain = Box::pin(owner.drain_jobs());
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(drain.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        held.release();
        holder.await.unwrap();
        tokio::time::timeout(fixture_wait(), drain).await.unwrap();
        assert_eq!(h.http.count(), 0);
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_launch_retirement_keeps_original_registration_and_prompt() {
        let h = NormalHarness::new(None, json!({"registration":{"hold":true}})).await;
        h.create_only().await;
        let original = h.origin();
        let f = h.f.clone();
        let start = tokio::spawn(async move {
            f.manager
                .ensure_started_owned(&f.row.id, &f.row.workspace_id)
                .await
        });
        h.rpc("fixture/entered", json!({})).await;
        original.retire();
        h.rpc("fixture/release", json!({})).await;
        let s = start.await.unwrap().unwrap();
        assert!(s.turn.prompt.is_none());
        assert!(original.state.lock().unwrap().endpoint.is_none());
        h.f.manager.kill_child_only(&h.f.row.id).await;
        std::fs::write(h.scratch.path().join("controls.json"), "{}").unwrap();
        let fresh = h.start().await.unwrap();
        assert!(!Arc::ptr_eq(&original, &h.origin()));
        let turn = h.capture().await;
        let notes = turn.notifications.clone();
        let locked = notes.lock().await;
        let f = h.f.clone();
        let id = fresh.session_id.clone();
        let conn = turn.connection.clone();
        let task = intent_core::spawn_daemon(crate::execution_call::background_execution(
            h.original.as_ref().clone(),
            None,
            async move {
                f.manager
                    .run_turn_owned(
                        &f.row.id,
                        &f.row.workspace_id,
                        &id,
                        crate::provider_images::PreparedPrompt::new(
                            serde_json::from_value(
                                json!([{"type":"text","text":"captured before retirement"}]),
                            )
                            .unwrap(),
                        )
                        .await?,
                        None,
                        turn,
                    )
                    .await
            },
        ));
        h.origin().retire();
        drop(locked);
        task.await.unwrap().unwrap();
        assert!(Arc::ptr_eq(conn.as_ref().unwrap(), &h.connection()));
        let prompts = h.prompts().await;
        assert_eq!(prompts.len(), 1);
        assert!(!prompts[0].to_string().contains(FACTS));
        assert_eq!(prompts[0]["params"]["sessionId"], fresh.session_id);
        h.finish().await;
    }

    #[intent_test_macros::daemon_test]
    async fn normal_callback_launch_settings_resolution_preserves_fallback_and_disabled_provider() {
        for supplied in ["valid", "relative-invalid", "absent"] {
            let h = NormalHarness::new(None, json!({})).await;
            let value = match supplied {
                "valid" => json!({"claude-code":h.launcher}),
                "absent" => json!({}),
                _ => json!({"claude-code":supplied}),
            };
            h.auth
                .registry
                .apply(&[("providers.paths".into(), value)])
                .unwrap();
            let row = h.f.stored().await;
            let settings = h.original.effective_settings();
            let r =
                crate::agent_manager::resolve_spawn(&row, Some(&h.git.workspace), &settings, None)
                    .unwrap();
            assert!(
                r.provider_binary.is_none(),
                "legacy overrides never select the adapter"
            );
            assert_eq!(
                r.npx_fallback_binary.as_ref(),
                Some(&h.scratch.path().join("bin/npx"))
            );
            assert_eq!(
                r.npx_fallback_package,
                Some(intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE)
            );
            // Valid, invalid and absent legacy overrides all preserve the
            // canonical installed-CLI check and the reviewed adapter selection.
            let started = h.start().await.unwrap();
            assert!(!started.session_id.is_empty());
            let launches = std::fs::read_to_string(h.scratch.path().join("npx-launches")).unwrap();
            assert_eq!(launches.lines().count(), 1);
            let cwd = PathBuf::from(launches.trim());
            assert!(cwd.starts_with(h.scratch.path().join("configs")));
            assert_ne!(cwd, h.git.path);
            assert_eq!(h.http.count(), 0);
            assert_eq!(h.f.writes().await, 1, "one original session publication");
            h.finish().await;
        }
        let h = NormalHarness::new(None, json!({})).await;
        h.auth.registry.apply(&[("providers.enabled".into(),json!({"claude-code":false,"auggie":false,"codex":false,"opencode":false,"unsloth":false,"pi":false,"droid":false,"grok":false,"antigravity":false}))]).unwrap();
        assert!(h.start().await.is_err());
        assert!(!h.f.manager.contains(&h.f.row.id));
        assert!(!h.scratch.path().join("launches.jsonl").exists());
    }
}

/// Startup only: no prompt dispatch, optional preparation, private read or model turn.
/// These cases are compiled normally but may execute only under the fixed runner.
#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
mod genuine_native_startup {
    use super::*;
    use crate::agent_manager::{AgentManager, BusEventSink, StartedSession};
    use sha2::{Digest, Sha256};
    use std::collections::{BTreeMap, BTreeSet};
    use std::fs;
    use std::io::Read;
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    const RUNTIME_ID: &str = "7380cac4fc2afa570b234326bbfd7a1a416c9c72c6c788b4ea2d1a9e314354d1";
    const MANIFEST_SHA: &str = "e0f2dbba8ea948c8986e60845187bb4dda81eda3fede18ba3ae77bc25768fdb0";
    const BRIDGE_SHA: &str = "1f27c8d949c33878ee43e5d129d817f26cb985383d184be337599a9e9a8aad20";
    const LAUNCHER: &str = "/runtime/bin/claude-agent-acp";
    const BRIDGE: &str = "/bridge/intentd";
    const ELF: &str = "/probe/services-test";
    const PROOF: &str = "/probe/services-contract.json";
    const PREFIX: &str = "agent_manager::repository_origin::callback_delivery::tests::genuine_native_startup::normal_services_native_";

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct RunnerProof {
        format: String,
        case: String,
        test_elf_sha256: String,
        host_namespaces: BTreeMap<String, String>,
    }

    fn digest(path: &Path) -> String {
        let mut file = fs::File::open(path).unwrap();
        let mut hash = Sha256::new();
        let mut buffer = [0_u8; 16_384];
        loop {
            let n = file.read(&mut buffer).unwrap();
            if n == 0 {
                break;
            }
            hash.update(&buffer[..n]);
        }
        hash.finalize()
            .iter()
            .fold(String::new(), |mut text, byte| {
                use std::fmt::Write;
                write!(text, "{byte:02x}").unwrap();
                text
            })
    }

    fn milestone(event: &str, facts: &Value) {
        let line = json!({"nativeServicesStartup":1,"event":event,"facts":facts}).to_string();
        assert!(line.len() <= 16384, "bounded startup milestone");
        println!("{line}");
    }

    fn expected_env() -> BTreeMap<String, String> {
        [
            ("HOME", "/home/probe"),
            ("XDG_CONFIG_HOME", "/home/probe/.config"),
            ("XDG_CACHE_HOME", "/home/probe/.cache"),
            ("TMPDIR", "/tmp"),
            ("CLAUDE_CONFIG_DIR", "/home/probe/.claude"),
            ("INTENTD_DATA_DIR", "/home/probe/intentd"),
            (
                "CLAUDE_CODE_EXECUTABLE",
                "/runtime/runtime/node_modules/@anthropic-ai/claude-agent-sdk-linux-x64/claude",
            ),
            ("PATH", "/runtime/node/bin:/usr/bin:/bin"),
            ("PWD", "/work"),
            ("LANG", "C.UTF-8"),
            ("LC_ALL", "C.UTF-8"),
            ("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1"),
            ("DISABLE_TELEMETRY", "1"),
            ("DISABLE_ERROR_REPORTING", "1"),
            ("INTENT_NATIVE_SERVICES_RUN", "1"),
            // crate::tests::disable_node_compile_cache sets this before test threads.
            ("NODE_DISABLE_COMPILE_CACHE", "1"),
        ]
        .into_iter()
        // crate::tests::block_test_egress sets these before test threads.
        .chain(
            intentd_test_support::TEST_EGRESS_ENV
                .into_iter()
                .filter(|_| !intentd_test_support::test_egress_allowed()),
        )
        .map(|(key, value)| (key.into(), value.into()))
        .collect()
    }

    fn inventory(root: &Path, relative: &Path, found: &mut BTreeSet<String>) {
        for item in fs::read_dir(root.join(relative)).unwrap() {
            let path = relative.join(item.unwrap().file_name());
            if fs::symlink_metadata(root.join(&path)).unwrap().is_dir() {
                inventory(root, &path, found);
            } else {
                found.insert(path.to_str().unwrap().into());
            }
        }
    }

    /// This check precedes even Services construction. An environment flag alone
    /// is insufficient: exact argv, readonly inputs, six isolated namespaces and
    /// the complete accepted runtime manifest are all required. The fixed runner
    /// independently pins this ELF and proves containment before exec; this is
    /// defense in depth, not a general-purpose host execution permission.
    fn require_runner(case: &str) {
        assert_eq!(std::env::vars().collect::<BTreeMap<_, _>>(), expected_env());
        assert_eq!(std::env::current_exe().unwrap(), Path::new(ELF));
        assert_eq!(std::env::current_dir().unwrap(), Path::new("/work"));
        assert_eq!(
            std::env::args().collect::<Vec<_>>(),
            [
                ELF.to_string(),
                format!("{PREFIX}{case}_startup"),
                "--exact".into(),
                "--ignored".into(),
                "--nocapture".into(),
                "--test-threads=1".into()
            ]
        );
        let mounts = fs::read_to_string("/proc/self/mountinfo").unwrap();
        for path in ["/", "/runtime", BRIDGE, ELF, PROOF] {
            assert!(
                mounts.lines().any(|line| {
                    let fields: Vec<_> = line.split_whitespace().collect();
                    fields.get(4) == Some(&path)
                        && fields
                            .get(5)
                            .is_some_and(|flags| flags.split(',').any(|f| f == "ro"))
                }),
                "required readonly mount: {path}"
            );
        }
        for path in ["/etc", "/run", "/sys", "/root", "/home/clement"] {
            assert!(
                !Path::new(path).exists(),
                "unexpected host exposure: {path}"
            );
        }
        let metadata = fs::symlink_metadata(PROOF).unwrap();
        assert!(metadata.is_file() && metadata.len() <= 4096);
        let proof: RunnerProof = serde_json::from_slice(&fs::read(PROOF).unwrap()).unwrap();
        assert_eq!(proof.format, "intent-services-native-startup-v1");
        assert_eq!(proof.case, case);
        assert_eq!(proof.host_namespaces.len(), 6);
        for ns in ["user", "net", "mnt", "pid", "ipc", "uts"] {
            let actual = fs::read_link(format!("/proc/self/ns/{ns}")).unwrap();
            let host = proof
                .host_namespaces
                .get(ns)
                .expect("original host namespace");
            assert!(host.starts_with(&format!("{ns}:[")) && host.ends_with(']'));
            assert_ne!(actual.to_str().unwrap(), host, "unisolated {ns}");
        }
        let status = fs::read_to_string("/proc/self/status").unwrap();
        assert!(status
            .lines()
            .any(|line| line == "CapEff:\t0000000000000000"));
        for line in fs::read_to_string("/proc/net/dev").unwrap().lines().skip(2) {
            assert_eq!(line.split(':').next().unwrap().trim(), "lo");
        }
        for line in fs::read_to_string("/proc/net/route")
            .unwrap()
            .lines()
            .skip(1)
        {
            assert_eq!(line.split_whitespace().next(), Some("lo"));
        }
        assert_eq!(proof.test_elf_sha256.len(), 64);
        assert_eq!(digest(Path::new(ELF)), proof.test_elf_sha256);
        assert_eq!(digest(Path::new(BRIDGE)), BRIDGE_SHA);
        assert_eq!(fs::metadata(BRIDGE).unwrap().len(), 278_795_624);
        let root = Path::new("/runtime");
        assert_eq!(digest(&root.join("manifest.json")), MANIFEST_SHA);
        let manifest: Value =
            serde_json::from_slice(&fs::read(root.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(manifest["identity"], RUNTIME_ID);
        let files = manifest["inventory"]["files"].as_object().unwrap();
        assert_eq!(files.len(), 6366);
        let mut found = BTreeSet::new();
        inventory(root, Path::new(""), &mut found);
        let mut expected: BTreeSet<_> = files.keys().cloned().collect();
        expected.insert("manifest.json".into());
        let marker_name = ".intent-claude-runtime-install.json";
        expected.insert(marker_name.into());
        assert_eq!(found, expected, "exact accepted runtime payload");
        let uid: u32 = status
            .lines()
            .find_map(|line| line.strip_prefix("Uid:\t"))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let marker = root.join(marker_name);
        let marker_metadata = fs::symlink_metadata(&marker).unwrap();
        assert!(marker_metadata.is_file());
        assert_eq!(marker_metadata.mode() & 0o777, 0o600);
        assert_eq!(marker_metadata.uid(), uid);
        assert_eq!(fs::metadata(root).unwrap().uid(), uid);
        assert_eq!(
            fs::read_to_string(marker).unwrap(),
            format!(
                "{{\"format\":\"intent-claude-runtime-owned-v1\",\"identity\":\"{RUNTIME_ID}\",\"uid\":{uid}}}\n"
            )
        );
        for (name, entry) in files {
            let path = root.join(name);
            let metadata = fs::symlink_metadata(&path).unwrap();
            if entry["mode"] == "120000" {
                assert!(metadata.is_symlink());
                assert_eq!(
                    fs::read_link(&path).unwrap().to_str().unwrap(),
                    entry["target"].as_str().unwrap()
                );
                assert!(intent_core::canonicalize(&path).unwrap().starts_with(root));
            } else {
                assert!(metadata.is_file());
                assert_eq!(metadata.len(), entry["bytes"].as_u64().unwrap());
                assert_eq!(
                    metadata.mode() & 0o777,
                    if entry["mode"] == "100755" {
                        0o755
                    } else {
                        0o644
                    }
                );
                assert_eq!(digest(&path), entry["sha256"].as_str().unwrap());
            }
        }
        milestone(
            "runner-verified",
            &json!({"case":case,"runtimeIdentity":RUNTIME_ID,"testElf":proof.test_elf_sha256,"bridge":BRIDGE_SHA}),
        );
    }

    #[derive(Clone, Default)]
    struct Acknowledgments(Arc<Mutex<Vec<String>>>);

    #[derive(Default)]
    struct OutcomeFields {
        retained: bool,
        outcome: Option<String>,
    }
    impl tracing::field::Visit for OutcomeFields {
        fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
            if field.name() == "retained" {
                self.retained = value;
            }
        }
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "outcome" {
                let value = format!("{value:?}");
                assert!(value.len() <= 8192, "bounded original callback receipt");
                self.outcome = Some(value);
            }
        }
    }
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Acknowledgments {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if event.metadata().target()
                != "intent_services::agent_manager::repository_origin::callback_delivery"
            {
                return;
            }
            let mut fields = OutcomeFields::default();
            event.record(&mut fields);
            if fields.retained {
                let mut outcomes = self.0.lock().unwrap();
                assert!(outcomes.len() < 2);
                outcomes.push(fields.outcome.expect("retained original receipt"));
            }
        }
    }

    struct Harness {
        _scratch: tempfile::TempDir,
        services: Arc<Services>,
        manager: Arc<AgentManager>,
        row: intent_core::AgentSession,
        acknowledgments: Acknowledgments,
    }
    impl Harness {
        async fn new(legacy: bool) -> Self {
            let scratch = crate::test_support::test_tempdir("genuine-native-startup");
            let cwd = scratch.path().join("workspace");
            fs::create_dir(&cwd).unwrap();
            let store = Store::open(&scratch.path().join("store.db")).await.unwrap();
            let mut workspace = intent_core::chief_workspace();
            workspace.id = intent_core::WorkspaceId::new();
            workspace.repository_path = Some(cwd.to_str().unwrap().into());
            workspace.path = Some(cwd.to_str().unwrap().into());
            store.insert_workspace(&workspace).await.unwrap();
            let registry = Arc::new(
                crate::SettingsRegistry::load(scratch.path().join("config.toml")).unwrap(),
            );
            registry
                .apply(&[
                    ("providers.paths".into(), json!({"claude-code":LAUNCHER})),
                    (
                        "sourceControl.github.exposeGitCredentialToChildren".into(),
                        json!(false),
                    ),
                ])
                .unwrap();
            let bus = crate::events::EventBus::new(store.clone());
            let services = Arc::new(
                Services::new_isolated(store)
                    .with_settings_registry(registry)
                    .with_event_bus(bus.clone())
                    .with_workspaces_root(scratch.path().join("workspaces")),
            );
            let row = if legacy {
                let row: intent_core::AgentSession = serde_json::from_value(json!({
                    "id":intent_core::AgentId::new(),"workspaceId":workspace.id,"name":"historical native startup",
                    "provider":"claude-code","harnessVersion":"2.9","status":"idle",
                    "createdAt":"2026-09-27T00:00:00Z","updatedAt":"2026-09-27T00:00:00Z"
                })).unwrap();
                services.store.insert_agent_session(&row).await.unwrap();
                row
            } else {
                let created = services
                    .agent_create_op(
                        workspace.id,
                        Some("native startup".into()),
                        Some("default".into()),
                        None,
                        None,
                        None,
                        false,
                        intent_core::AgentCreateExtra {
                            provider: Some("claude-code".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    created["agent"]["harnessVersion"],
                    intent_core::CURRENT_HARNESS_VERSION
                );
                services
                    .store
                    .get_agent_session_with_transcript(&intent_core::AgentId::from(
                        created["agent"]["id"].as_str().unwrap(),
                    ))
                    .await
                    .unwrap()
            };
            let manager = Arc::new(
                AgentManager::new(
                    services.as_ref().clone(),
                    Arc::new(BusEventSink::new(bus)),
                    2,
                )
                .with_mcp_bridge_exe(BRIDGE)
                .with_agent_config_root(scratch.path().join("configs")),
            );
            services.attach_agent_manager(&manager);
            assert!(manager.handles.lock().unwrap().is_empty());
            Self {
                _scratch: scratch,
                services,
                manager,
                row,
                acknowledgments: Acknowledgments::default(),
            }
        }

        async fn start(&self) -> StartedSession {
            let manager = self.manager.clone();
            let row = self.row.clone();
            let execution = self.services.as_ref().clone();
            let subscriber = tracing_subscriber::registry().with(self.acknowledgments.clone());
            intent_core::spawn_daemon(crate::execution_call::background_execution(
                execution,
                None,
                async move {
                    manager
                        .ensure_started_owned(&row.id, &row.workspace_id)
                        .await
                }
                .with_subscriber(subscriber),
            ))
            .await
            .unwrap()
            .unwrap()
        }

        async fn exercise(&self, legacy: bool) {
            let first = self.start().await;
            let stored = self
                .services
                .store
                .get_agent_session_with_transcript(&self.row.id)
                .await
                .unwrap();
            assert_eq!(
                stored.acp_session_id.as_deref(),
                Some(first.session_id.as_str())
            );
            assert_eq!(
                stored.harness_version,
                if legacy {
                    "2.9"
                } else {
                    intent_core::CURRENT_HARNESS_VERSION
                }
            );
            let (origin, pending, pid) = {
                let handles = self.manager.handles.lock().unwrap();
                let handle = &handles[&self.row.id];
                let resources = handle
                    .execution
                    .local
                    .as_ref()
                    .unwrap()
                    .resources
                    .lock()
                    .unwrap();
                assert!(resources.child.is_some());
                assert!(Arc::ptr_eq(
                    &resources.connection,
                    first.turn.connection.as_ref().unwrap()
                ));
                assert!(Arc::ptr_eq(&handle.repository_origin, &first.turn.origin));
                #[expect(
                    clippy::used_underscore_binding,
                    reason = "Observe the actual retained pending bridge without adding a production getter"
                )]
                let pending = resources._mcp_bridge.as_ref().unwrap().connect_addr();
                (
                    handle.repository_origin.clone(),
                    pending,
                    resources.child_pid.unwrap(),
                )
            };
            let (endpoint, attempt) = {
                let state = origin.state.lock().unwrap();
                assert!(!state.retired && state.owner.is_some());
                (state.endpoint.clone(), state.attempt.clone().unwrap())
            };
            let confirmed = endpoint.as_ref().map(|endpoint| {
                endpoint
                    .bridge
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .connect_addr()
            });
            milestone(
                "ordinary-started",
                &json!({"legacy":legacy,"agent":stored.id,"workspace":stored.workspace_id,
                "sessionId":first.session_id,"adapterPid":pid,"pendingEndpoint":pending}),
            );
            if legacy {
                assert!(endpoint.is_none() && first.turn.prompt.is_none());
                assert!(self.acknowledgments.0.lock().unwrap().is_empty());
            } else {
                let endpoint = endpoint.as_ref().expect("confirmed original endpoint");
                let live = endpoint.live.as_ref().unwrap();
                assert!(live.acknowledged.load(Ordering::SeqCst));
                assert!(!live.retired.load(Ordering::SeqCst));
                assert!(Weak::ptr_eq(
                    &live.connection,
                    &Arc::downgrade(first.turn.connection.as_ref().unwrap())
                ));
                let owner = live.owner.as_ref().unwrap();
                {
                    let state = origin.state.lock().unwrap();
                    let blueprint = state.blueprint.as_ref().unwrap();
                    let original = &blueprint.server.original.as_ref().unwrap().0;
                    assert!(Arc::ptr_eq(&owner.services, original));
                    assert!(blueprint
                        .server
                        .read_owner
                        .as_ref()
                        .unwrap()
                        .retains(original.as_ref()));
                }
                let captured = first.turn.prompt.as_ref().unwrap();
                assert!(Arc::ptr_eq(&captured.binding, live));
                let first_capture = captured.captured.as_ref().unwrap().as_ref().unwrap();
                assert_ne!(&pending, confirmed.as_ref().unwrap());
                let receipts = self.acknowledgments.0.lock().unwrap().clone();
                assert_eq!(receipts.len(), 1);
                assert!(
                    receipts[0].contains("Acknowledged") && receipts[0].contains(&first.session_id)
                );
                milestone(
                    "original-acknowledged",
                    &json!({"sessionId":first.session_id,"confirmedEndpoint":confirmed,"receipt":receipts[0],"sameServicesReadAnchorConnection":true}),
                );
                let reused = self.start().await;
                assert_eq!(reused.session_id, first.session_id);
                assert!(Arc::ptr_eq(
                    reused.turn.connection.as_ref().unwrap(),
                    first.turn.connection.as_ref().unwrap()
                ));
                assert!(Arc::ptr_eq(&reused.turn.origin, &origin));
                let second = reused.turn.prompt.as_ref().unwrap();
                assert!(Arc::ptr_eq(&second.binding, live));
                let second_capture = second.captured.as_ref().unwrap().as_ref().unwrap();
                // Both opaque nonclone captures are live simultaneously. The
                // unchanged R constructor owns the distinct original requests.
                assert!(!std::ptr::eq(first_capture, second_capture));
                let state = origin.state.lock().unwrap();
                assert!(Arc::ptr_eq(state.endpoint.as_ref().unwrap(), endpoint));
                assert!(Arc::ptr_eq(state.attempt.as_ref().unwrap(), &attempt));
                assert_eq!(self.acknowledgments.0.lock().unwrap().len(), 1);
                milestone(
                    "original-reused",
                    &json!({"sameConnectionOriginSession":true,"distinctOwnedCaptures":true,"registrationCount":1}),
                );
            }
            // Hold the returned original tuple through actual owned teardown.
            self.manager.kill_child_only(&self.row.id).await;
            assert!(!self.manager.contains(&self.row.id));
            assert!(origin.state.lock().unwrap().retired);
            if let Some(endpoint) = &endpoint {
                assert!(endpoint.cancelled.load(Ordering::SeqCst));
                assert!(endpoint.bridge.lock().unwrap().is_none());
                let live = endpoint.live.as_ref().unwrap();
                assert!(live.retired.load(Ordering::SeqCst));
                assert!(live.capture().is_err());
                live.owner.as_ref().unwrap().drain_jobs().await;
            }
            assert!(origin
                .capture_prompt(first.turn.connection.as_ref().unwrap())
                .is_none());
            let original_connection = Arc::downgrade(first.turn.connection.as_ref().unwrap());
            let original_session_id = first.session_id.clone();
            let mut observation = json!({
                "stage":"original-connection-release", "connection":"retained",
                "pending-listener":{"state":"not-reached","lastResult":null,"lastReset":null},
                "confirmed-listener":{"state":"not-reached","lastResult":null,"lastReset":null}
            });
            // Releasing the caller's tuple permits final Connection Drop. Its
            // lazy writer-channel flag is not a process-exit or retirement fence.
            let started = tokio::time::Instant::now();
            let deadline = started + Duration::from_secs(2);
            drop(first);
            let diagnostic = |event: &str, observation: &Value| {
                let line = json!({"nativeServicesTeardownDiagnostic":1,"event":event,
                    "elapsedMs":started.elapsed().as_millis(),"observation":observation})
                .to_string();
                assert!(line.len() <= 4096, "bounded teardown diagnostic");
                println!("{line}");
            };
            let retired = tokio::time::timeout_at(deadline, async {
                diagnostic("entry", &observation);
                while original_connection.upgrade().is_some() {
                    tokio::task::yield_now().await;
                }
                observation["connection"] = json!("released");
                diagnostic("completion", &observation);
                for (stage, address) in [
                    ("pending-listener", Some(&pending)),
                    ("confirmed-listener", confirmed.as_ref()),
                ] {
                    let Some(address) = address else { continue };
                    observation["stage"] = json!(stage);
                    observation[stage]["state"] = json!("entered");
                    diagnostic("entry", &observation);
                    loop {
                        observation[stage]["state"] = json!("connecting");
                        match tokio::net::TcpStream::connect(address).await {
                            Ok(_) => {
                                observation[stage]["state"] = json!("connected");
                                observation[stage]["lastResult"] = json!({"connected":true});
                                tokio::task::yield_now().await;
                            }
                            Err(error) => {
                                observation[stage]["state"] = json!("error");
                                observation[stage]["lastResult"] = json!({
                                    "errorKind":format!("{:?}", error.kind()),
                                    "rawOsError":error.raw_os_error()
                                });
                                if error.kind() == std::io::ErrorKind::ConnectionReset {
                                    observation[stage]["lastReset"] =
                                        observation[stage]["lastResult"].clone();
                                    tokio::task::yield_now().await;
                                    continue;
                                }
                                if error.kind() != std::io::ErrorKind::ConnectionRefused {
                                    diagnostic("failure", &observation);
                                    panic!("{stage}: expected ConnectionRefused, observed {error}");
                                }
                                diagnostic("completion", &observation);
                                break;
                            }
                        }
                    }
                }
            })
            .await;
            if retired.is_err() {
                diagnostic("timeout", &observation);
            }
            retired.expect("original connection released and original listeners refused");
            assert_eq!(
                self.services
                    .store
                    .get_agent_session_with_transcript(&self.row.id)
                    .await
                    .unwrap()
                    .acp_session_id,
                Some(original_session_id)
            );
            // Allocation release and address refusal are observations, not joins
            // of ACP tasks, accept loops, accepted sockets or a process census.
            milestone(
                "owned-retired",
                &json!({"legacy":legacy,"handleAbsent":true,"originalConnectionReleased":true,
                    "pendingListenerRefused":true,"confirmedListenerRefused":confirmed.as_ref().map(|_| true),
                    "contextJobs":"none prepared; drain completed"}),
            );
        }

        async fn cleanup(&self) {
            let owner = self
                .manager
                .handles
                .lock()
                .unwrap()
                .get(&self.row.id)
                .and_then(|h| h.repository_origin.state.lock().unwrap().endpoint.clone())
                .and_then(|e| e.live.as_ref().and_then(|l| l.owner.as_ref().ok()).cloned());
            self.manager.shutdown().await;
            if let Some(owner) = owner {
                owner.drain_jobs().await;
            }
        }
    }

    async fn run(case: &str, legacy: bool) {
        require_runner(case);
        let harness = Arc::new(Harness::new(legacy).await);
        let original = harness.clone();
        // Joining the owned task captures an assertion panic so shutdown still
        // runs against this original manager before the panic is propagated.
        let outcome = tokio::spawn(async move { original.exercise(legacy).await }).await;
        harness.cleanup().await;
        if let Err(error) = outcome {
            std::panic::resume_unwind(error.into_panic());
        }
        milestone(
            "completed",
            &json!({"case":case,"scope":"native startup and original ownership only; no prompt or model turn"}),
        );
    }

    #[intent_test_macros::daemon_test]
    #[ignore = "requires the fixed, verified OS-isolated native startup runner"]
    async fn normal_services_native_confirmed_startup() {
        run("confirmed", false).await;
    }

    #[intent_test_macros::daemon_test]
    #[ignore = "requires the fixed, verified OS-isolated native startup runner"]
    async fn normal_services_native_legacy_startup() {
        run("legacy", true).await;
    }
}

#[cfg(target_os = "linux")]
#[path = "native_monitor_tests.rs"]
mod native_monitor_tests;
