//! The executor link served on the daemon's own WSS listener: the full
//! admission matrix (path → listener API flag → Origin → executor-only
//! token),
//! per-credential binding, git admission, frame scope and revocation.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use futures_util::{SinkExt as _, StreamExt as _};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{self, http, Message};

use intent_core::link_traffic::{LinkTap, LinkTraffic, PeerKind, TrafficPeer};
use intent_core::machines::ExecutorCredential;
use intent_core::node_link::{BindDecision, JournalBody, JournalRecord};
use intent_core::{BoxFuture, ExecutorCredentialId, HostRole, PrincipalId, WorkspaceApi};
use intent_services::EventBus;

use super::super::pin;
use super::*;
use crate::{AsyncTokenStore, TokenStore, WsApiServer, WsOptions};

const MACHINE: &str = "machine-1";
const BACKEND: &str = "backend-1";
const OTHER_BACKEND: &str = "backend-2";

fn owner_token() -> String {
    "o".repeat(64)
}
fn member_token() -> String {
    "m".repeat(64)
}
fn executor_token() -> String {
    "e".repeat(64)
}
fn other_executor_token() -> String {
    "f".repeat(64)
}
fn revoked_token() -> String {
    "r".repeat(64)
}
/// Resolves as active at the gate but is gone by the bind (a revocation
/// racing the upgrade).
fn racing_token() -> String {
    "g".repeat(64)
}

pub(super) fn credential(backend: &str) -> ExecutorCredential {
    ExecutorCredential {
        id: ExecutorCredentialId::new(),
        backend_id: backend.into(),
        backend_name: "Backend".into(),
        backend_fingerprint: None,
        created_at: "2026-10-30T00:00:00Z".into(),
        last_used_at: None,
        revoked_at: None,
    }
}

pub(super) struct OwnerToken;

impl TokenStore for OwnerToken {
    fn load_token(&self) -> Option<String> {
        Some(owner_token())
    }
    fn store_token(&self, _token: &str) -> intent_core::Result<()> {
        Ok(())
    }
}

/// The daemon's executor seams, in memory, with the store's bind rules.
pub(super) struct MachineApi {
    principal: PrincipalId,
    member_hash: String,
    by_hash: Mutex<HashMap<String, ExecutorCredential>>,
    binds: Mutex<HashMap<ExecutorCredentialId, LeaseBinding>>,
    unbindable: Mutex<Vec<ExecutorCredentialId>>,
    revocations: broadcast::Sender<ExecutorCredentialId>,
    pub(super) lookups: Mutex<Vec<String>>,
    node_mode: AtomicBool,
    /// Serve a cloud tenant (`TenantKind::Cloud`).
    cloud: AtomicBool,
    /// `/node/claim`: never answer a claim (a machine that stalls after
    /// the frame was written).
    pub(super) claim_stalls: AtomicBool,
    pub(super) claims: Mutex<Vec<String>>,
}

impl MachineApi {
    pub(super) fn new() -> Self {
        Self {
            principal: PrincipalId::new(),
            member_hash: crate::auth::hash_token(&member_token()),
            by_hash: Mutex::new(HashMap::new()),
            binds: Mutex::new(HashMap::new()),
            unbindable: Mutex::new(Vec::new()),
            revocations: broadcast::channel(16).0,
            lookups: Mutex::new(Vec::new()),
            node_mode: AtomicBool::new(false),
            cloud: AtomicBool::new(false),
            claim_stalls: AtomicBool::new(false),
            claims: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn add(&self, token: &str, credential: ExecutorCredential) -> ExecutorCredential {
        self.by_hash
            .lock()
            .unwrap()
            .insert(crate::auth::hash_token(token), credential.clone());
        credential
    }

    pub(super) fn revoke(&self, id: &ExecutorCredentialId) {
        for credential in self.by_hash.lock().unwrap().values_mut() {
            if &credential.id == id {
                credential.revoked_at = Some("2026-10-30T01:00:00Z".into());
            }
        }
        let _ = self.revocations.send(id.clone());
    }

    pub(super) fn binding_of(&self, id: &ExecutorCredentialId) -> Option<LeaseBinding> {
        self.binds.lock().unwrap().get(id).cloned()
    }
}

impl WorkspaceApi for MachineApi {
    fn claim_node_invite(
        &self,
        frame: intent_core::node_invite::ClaimFrame,
    ) -> BoxFuture<'_, intent_core::Result<intent_core::node_invite::ClaimReply>> {
        Box::pin(async move {
            self.claims.lock().unwrap().push(frame.invite_id.clone());
            if self.claim_stalls.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            Ok(intent_core::node_invite::ClaimReply::refused(
                intent_core::node_invite::codes::USED,
            ))
        })
    }
    fn node_mode(&self) -> bool {
        self.node_mode.load(Ordering::SeqCst)
    }
    fn tenant_kind(&self) -> intent_core::TenantKind {
        if self.cloud.load(Ordering::SeqCst) {
            intent_core::TenantKind::Cloud
        } else {
            intent_core::TenantKind::SelfHosted
        }
    }
    fn primary_principal_id(&self) -> BoxFuture<'_, intent_core::Result<PrincipalId>> {
        Box::pin(async move { Ok(self.principal.clone()) })
    }

    fn principal_host_role(
        &self,
        _id: PrincipalId,
    ) -> BoxFuture<'_, intent_core::Result<HostRole>> {
        Box::pin(async { Ok(HostRole::Member) })
    }

    fn resolve_principal_credential(
        &self,
        token_hash: String,
    ) -> BoxFuture<'_, intent_core::Result<Option<PrincipalId>>> {
        Box::pin(
            async move { Ok((token_hash == self.member_hash).then(|| self.principal.clone())) },
        )
    }

    fn resolve_executor_credential(
        &self,
        token_hash: String,
    ) -> BoxFuture<'_, intent_core::Result<Option<ExecutorCredential>>> {
        Box::pin(async move {
            self.lookups.lock().unwrap().push(token_hash.clone());
            Ok(self
                .by_hash
                .lock()
                .unwrap()
                .get(&token_hash)
                .filter(|c| c.is_active())
                .cloned())
        })
    }

    fn bind_executor(
        &self,
        credential_id: ExecutorCredentialId,
        node_id: String,
        offered: LeaseBinding,
    ) -> BoxFuture<'_, intent_core::Result<BindDecision>> {
        Box::pin(async move {
            let credential = self
                .by_hash
                .lock()
                .unwrap()
                .values()
                .find(|c| c.id == credential_id && c.is_active())
                .cloned();
            let Some(credential) = credential else {
                return Err(intent_core::Error::NotFound("executor credential".into()));
            };
            if self.unbindable.lock().unwrap().contains(&credential_id) {
                return Err(intent_core::Error::NotFound("executor credential".into()));
            }
            if offered.node_id == node_id && offered.head_id != credential.backend_id {
                return Ok(BindDecision::OtherHead);
            }
            let mut binds = self.binds.lock().unwrap();
            let decision = LeaseBinding::decide(&node_id, binds.get(&credential_id), &offered);
            if decision == BindDecision::Accept {
                binds.insert(credential_id, offered);
            }
            Ok(decision)
        })
    }

    fn subscribe_executor_revocations(&self) -> Option<broadcast::Receiver<ExecutorCredentialId>> {
        Some(self.revocations.subscribe())
    }
}

/// The executor service stand-in.
struct Host {
    ready: AtomicBool,
    accepted: mpsc::UnboundedSender<(ExecutorCredentialId, NodeConnection)>,
    traffic: Arc<LinkTraffic>,
}

impl ExecutorHost for Host {
    fn ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }
    fn node_id(&self) -> String {
        MACHINE.into()
    }
    fn welcome(&self, _credential: &ExecutorCredential, hello: &LinkHello) -> LinkWelcome {
        let _ = hello;
        let mut welcome = welcome();
        welcome.hosts = vec!["10.0.0.7".into()];
        welcome
    }
    fn accept(&self, credential: ExecutorCredential, connection: NodeConnection) {
        let _ = self.accepted.send((credential.id, connection));
    }
    fn link_traffic(&self) -> Option<Arc<LinkTraffic>> {
        Some(self.traffic.clone())
    }
}

enum Mode {
    /// No executor service installed.
    NoHost,
    Secure {
        ws_enabled: bool,
    },
    Insecure,
}

struct Machine {
    server: WsApiServer,
    port: u16,
    certificate: TlsCertificate,
    api: Arc<MachineApi>,
    host: Option<Arc<Host>>,
    accepted: mpsc::UnboundedReceiver<(ExecutorCredentialId, NodeConnection)>,
    executor: ExecutorCredential,
    other: ExecutorCredential,
    racing: ExecutorCredential,
    _dir: tempfile::TempDir,
}

impl Machine {
    async fn start(mode: Mode) -> Self {
        Self::start_with(mode, true).await
    }

    /// `minted`: whether any executor credential exists on this machine.
    async fn start_with(mode: Mode, minted: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let bus = EventBus::new(
            intent_store::Store::open(&dir.path().join("bus.db"))
                .await
                .unwrap(),
        );
        let api = Arc::new(MachineApi::new());
        let (executor, other, racing) = (
            credential(BACKEND),
            credential(OTHER_BACKEND),
            credential(BACKEND),
        );
        if minted {
            api.add(&executor_token(), executor.clone());
            api.add(&other_executor_token(), other.clone());
            api.add(&racing_token(), racing.clone());
            api.unbindable.lock().unwrap().push(racing.id.clone());
            let revoked = api.add(&revoked_token(), credential(BACKEND));
            api.revoke(&revoked.id);
        }
        let certificate = certificate();
        let tokens = Arc::new(AsyncTokenStore::new(Arc::new(OwnerToken)));
        let options = WsOptions {
            base_port: 0,
            enabled: !matches!(mode, Mode::Secure { ws_enabled: false }),
            ..WsOptions::default()
        };
        let mut server = if matches!(mode, Mode::Insecure) {
            WsApiServer::new_insecure(api.clone(), bus, options, None)
        } else {
            WsApiServer::new(api.clone(), bus, &certificate, &tokens, options, None).unwrap()
        };
        let (tx, accepted) = mpsc::unbounded_channel();
        let host = (!matches!(mode, Mode::NoHost)).then(|| {
            Arc::new(Host {
                ready: AtomicBool::new(true),
                accepted: tx,
                traffic: Arc::new(LinkTraffic::new()),
            })
        });
        if let Some(host) = &host {
            server.install_executor_links(ExecutorLinks::new(host.clone()));
        }
        let port = server.start().await.unwrap();
        Self {
            server,
            port,
            certificate,
            api,
            host,
            accepted,
            executor,
            other,
            racing,
            _dir: dir,
        }
    }

    fn endpoint(&self, token: &str) -> NodeEndpoint {
        NodeEndpoint {
            tap: None,
            url: format!("wss://127.0.0.1:{}", self.port),
            pin: CertificatePin::parse(&self.certificate.fingerprint256).unwrap(),
            token: ExecutorToken::new(token).unwrap(),
            tailcat: None,
        }
    }

    fn set_ready(&self, ready: bool) {
        self.host
            .as_ref()
            .unwrap()
            .ready
            .store(ready, Ordering::SeqCst);
    }

    async fn accepted(&mut self) -> (ExecutorCredentialId, NodeConnection) {
        tokio::time::timeout(wait(), self.accepted.recv())
            .await
            .expect("an admitted connection")
            .unwrap()
    }

    async fn accepted_link(&mut self) -> (ExecutorCredentialId, NodeLink, LinkEvents) {
        match self.accepted().await {
            (id, NodeConnection::Link { link, events, .. }) => (id, link, events),
            (_, other) => panic!("expected a link, got {other:?}"),
        }
    }

    async fn nothing_accepted(&mut self) {
        assert!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_millis(300)),
                self.accepted.recv(),
            )
            .await
            .is_err(),
            "no connection may be admitted"
        );
    }

    /// Upgrade `path` with `headers` and report the HTTP status: `101` on
    /// success (with the socket), the refusal status otherwise.
    async fn upgrade(&self, target: &str, headers: &[(&str, &str)]) -> (u16, Option<Socket>) {
        upgrade_tls(self.port, &self.certificate, target, headers).await
    }

    async fn upgrade_plain(&self, target: &str, headers: &[(&str, &str)]) -> u16 {
        let tcp = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        let mut request = format!("ws://127.0.0.1:{}{target}", self.port)
            .into_client_request()
            .unwrap();
        for (name, value) in headers {
            request.headers_mut().insert(
                http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                http::HeaderValue::from_str(value).unwrap(),
            );
        }
        status_of(tokio_tungstenite::client_async(request, MaybeTls::Plain(tcp)).await).0
    }
}

type Socket = tokio_tungstenite::WebSocketStream<MaybeTls>;

/// A client stream that is TLS or (insecure mode) plain TCP.
enum MaybeTls {
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    Plain(TcpStream),
}

impl tokio::io::AsyncRead for MaybeTls {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_read(cx, buf),
            Self::Plain(s) => std::pin::Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for MaybeTls {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_write(cx, buf),
            Self::Plain(s) => std::pin::Pin::new(s).poll_write(cx, buf),
        }
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_flush(cx),
            Self::Plain(s) => std::pin::Pin::new(s).poll_flush(cx),
        }
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_shutdown(cx),
            Self::Plain(s) => std::pin::Pin::new(s).poll_shutdown(cx),
        }
    }
}

fn status_of(
    result: std::result::Result<
        (Socket, tungstenite::handshake::client::Response),
        tungstenite::Error,
    >,
) -> (u16, Option<Socket>) {
    match result {
        Ok((socket, _)) => (101, Some(socket)),
        Err(tungstenite::Error::Http(response)) => (response.status().as_u16(), None),
        Err(other) => panic!("upgrade failed without an HTTP status: {other}"),
    }
}

fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

fn machine_binding(head: &str, generation: u64) -> LeaseBinding {
    LeaseBinding {
        head_id: head.into(),
        node_id: MACHINE.into(),
        lease_id: "lease-1".into(),
        generation: NodeCounter(generation),
    }
}

fn git_headers(binding: &LeaseBinding) -> Vec<(&'static str, String)> {
    vec![
        ("x-intent-head-id", binding.head_id.clone()),
        ("x-intent-node-id", binding.node_id.clone()),
        ("x-intent-lease-id", binding.lease_id.clone()),
        ("x-intent-generation", binding.generation.0.to_string()),
    ]
}

/// Bind `binding` as a raw client and return the socket after the welcome.
/// Upgrade `target` over pinned TLS and report the HTTP status: `101` on
/// success (with the socket), the refusal status otherwise.
async fn upgrade_tls(
    port: u16,
    certificate: &TlsCertificate,
    target: &str,
    headers: &[(&str, &str)],
) -> (u16, Option<Socket>) {
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut request = format!("wss://127.0.0.1:{port}{target}")
        .into_client_request()
        .unwrap();
    for (name, value) in headers {
        request.headers_mut().insert(
            http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            http::HeaderValue::from_str(value).unwrap(),
        );
    }
    let pin = CertificatePin::parse(&certificate.fingerprint256).unwrap();
    let tls = TlsConnector::from(Arc::new(pin::client_config(pin).unwrap()))
        .connect(
            rustls_pki_types::ServerName::try_from("localhost").unwrap(),
            tcp,
        )
        .await
        .unwrap();
    status_of(tokio_tungstenite::client_async(request, MaybeTls::Tls(Box::new(tls))).await)
}

async fn raw_bind(machine: &Machine, token: &str, binding: LeaseBinding) -> Socket {
    raw_bind_at(machine.port, &machine.certificate, token, binding).await
}

/// [`raw_bind`] against any listener.
async fn raw_bind_at(
    port: u16,
    certificate: &TlsCertificate,
    token: &str,
    binding: LeaseBinding,
) -> Socket {
    let auth = bearer(token);
    let (status, socket) = upgrade_tls(
        port,
        certificate,
        LINK_PATH,
        &[("authorization", auth.as_str())],
    )
    .await;
    assert_eq!(status, 101);
    let mut socket = socket.unwrap();
    socket
        .send(Message::Binary(
            LinkFrame::Hello(hello(binding)).encode().unwrap().into(),
        ))
        .await
        .unwrap();
    match tokio::time::timeout(wait(), socket.next()).await.unwrap() {
        Some(Ok(Message::Binary(bytes))) => {
            assert!(matches!(
                LinkFrame::decode(&bytes).unwrap(),
                LinkFrame::Welcome(_)
            ));
        }
        other => panic!("expected a welcome, got {other:?}"),
    }
    socket
}

/// The next close frame on `socket`, skipping heartbeats.
async fn close_frame(socket: &mut Socket) -> Option<(CloseCode, String)> {
    loop {
        match tokio::time::timeout(wait(), socket.next()).await.unwrap() {
            Some(Ok(Message::Close(frame))) => {
                return frame.map(|f| (f.code, f.reason.to_string()))
            }
            Some(Ok(_)) => {}
            _ => return None,
        }
    }
}

const NODE_PATHS: [&str; 2] = [LINK_PATH, GIT_PATH];

#[tokio::test]
async fn node_paths_are_not_found_until_an_executor_service_is_installed() {
    let machine = Machine::start(Mode::NoHost).await;
    let auth = bearer(&executor_token());
    for path in NODE_PATHS {
        let (status, _) = machine
            .upgrade(path, &[("authorization", auth.as_str())])
            .await;
        assert_eq!(status, 404, "{path}");
    }
    assert!(machine.api.lookups.lock().unwrap().is_empty());
}

#[tokio::test]
async fn node_paths_are_forbidden_while_the_listener_api_is_disabled() {
    let machine = Machine::start(Mode::Secure { ws_enabled: false }).await;
    let auth = bearer(&executor_token());
    for path in NODE_PATHS {
        let (status, _) = machine
            .upgrade(path, &[("authorization", auth.as_str())])
            .await;
        assert_eq!(status, 403, "{path}");
    }
    assert!(machine.api.lookups.lock().unwrap().is_empty());
}

/// An executor host whose service is not installed (it failed to start)
/// is no executor host: `404`, and no credential is looked up.
#[tokio::test]
async fn node_paths_are_not_found_while_the_executor_service_is_not_ready() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    machine.set_ready(false);
    let auth = bearer(&executor_token());
    for path in NODE_PATHS {
        let (status, _) = machine
            .upgrade(path, &[("authorization", auth.as_str())])
            .await;
        assert_eq!(status, 404, "{path}");
    }
    assert!(machine.api.lookups.lock().unwrap().is_empty());
    machine.nothing_accepted().await;
    machine.set_ready(true);
    let (status, _) = machine
        .upgrade(LINK_PATH, &[("authorization", auth.as_str())])
        .await;
    assert_eq!(status, 101, "an installed service admits the same token");
}

/// No setting gates the link: a machine that never minted a credential
/// refuses every `/node/*` request, whatever the token.
#[tokio::test]
async fn a_machine_without_minted_credentials_refuses_every_node_request() {
    let mut machine = Machine::start_with(Mode::Secure { ws_enabled: true }, false).await;
    let tokens = [
        executor_token(),
        other_executor_token(),
        revoked_token(),
        owner_token(),
        member_token(),
    ];
    for path in NODE_PATHS {
        let (status, _) = machine.upgrade(path, &[]).await;
        assert_eq!(status, 401, "{path}: no token");
        for token in &tokens {
            let auth = bearer(token);
            let (status, _) = machine
                .upgrade(path, &[("authorization", auth.as_str())])
                .await;
            assert_eq!(status, 401, "{path}");
        }
    }
    assert!(dial_link(
        &machine.endpoint(&executor_token()),
        hello(machine_binding(BACKEND, 1)),
    )
    .await
    .is_err());
    machine.nothing_accepted().await;
}

#[tokio::test]
async fn any_origin_header_is_forbidden_on_node_paths() {
    let machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let auth = bearer(&executor_token());
    for origin in ["https://intent.local", "null", "app://intent", ""] {
        for path in NODE_PATHS {
            let (status, _) = machine
                .upgrade(
                    path,
                    &[("authorization", auth.as_str()), ("origin", origin)],
                )
                .await;
            assert_eq!(status, 403, "{path} origin {origin:?}");
        }
    }
    assert!(machine.api.lookups.lock().unwrap().is_empty());
}

#[tokio::test]
async fn only_executor_credentials_are_admitted_on_node_paths() {
    let machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let refused: Vec<(&str, Vec<(&str, String)>)> = vec![
        ("no token", vec![]),
        (
            "owner token",
            vec![("authorization", bearer(&owner_token()))],
        ),
        (
            "member token",
            vec![("authorization", bearer(&member_token()))],
        ),
        (
            "unknown token",
            vec![("authorization", bearer(&"u".repeat(64)))],
        ),
        (
            "revoked executor",
            vec![("authorization", bearer(&revoked_token()))],
        ),
        (
            "basic scheme",
            vec![("authorization", format!("Basic {}", executor_token()))],
        ),
        ("empty bearer", vec![("authorization", "Bearer ".into())]),
    ];
    for path in NODE_PATHS {
        for (case, headers) in &refused {
            let headers: Vec<(&str, &str)> =
                headers.iter().map(|(n, v)| (*n, v.as_str())).collect();
            let (status, _) = machine.upgrade(path, &headers).await;
            assert_eq!(status, 401, "{path}: {case}");
        }
        let query = format!("{path}?token={}", executor_token());
        let (status, _) = machine.upgrade(&query, &[]).await;
        assert_eq!(
            status, 401,
            "{path}: the token is taken from the header only"
        );
    }
    let auth = bearer(&executor_token());
    let (status, _) = machine
        .upgrade(LINK_PATH, &[("authorization", auth.as_str())])
        .await;
    assert_eq!(status, 101, "an active executor credential is admitted");
}

#[tokio::test]
async fn executor_tokens_are_refused_on_every_other_path() {
    let machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let auth = bearer(&executor_token());
    for path in ["/ws", "/tunnel"] {
        let (status, _) = machine
            .upgrade(path, &[("authorization", auth.as_str())])
            .await;
        assert_eq!(status, 401, "{path}");
        let query = format!("{path}?token={}", executor_token());
        let (status, _) = machine.upgrade(&query, &[]).await;
        assert_eq!(status, 401, "{path} by query");
    }
    for path in ["/node", "/node/", "/node/other", "/nodes/link"] {
        let (status, _) = machine
            .upgrade(path, &[("authorization", auth.as_str())])
            .await;
        assert_eq!(status, 404, "{path}");
    }
    assert!(
        machine.api.lookups.lock().unwrap().is_empty(),
        "executor credentials are never looked up off /node/*"
    );
    // The owner token still opens /ws: the refusal is specific to the
    // executor token.
    let owner = bearer(&owner_token());
    let (status, _) = machine
        .upgrade("/ws", &[("authorization", owner.as_str())])
        .await;
    assert_eq!(status, 101);
}

/// A daemon in node mode keeps serving the executor link (it is on
/// `NODE_MODE_HTTP_PATHS`) and the JSON-RPC socket, and refuses the guest
/// invite endpoint and the preview tunnel with 403 before any credential is
/// read.
#[tokio::test]
async fn node_mode_keeps_the_executor_link_and_refuses_invite_and_tunnel() {
    let machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    machine.api.node_mode.store(true, Ordering::SeqCst);
    let auth = bearer(&executor_token());
    let (status, _) = machine
        .upgrade(LINK_PATH, &[("authorization", auth.as_str())])
        .await;
    assert_eq!(status, 101, "node mode serves /node/link");
    let (status, _) = machine.upgrade(GIT_PATH, &[]).await;
    assert_eq!(status, 401, "/node/git reaches its own credential gate");
    let owner = bearer(&owner_token());
    let (status, _) = machine
        .upgrade("/ws", &[("authorization", owner.as_str())])
        .await;
    assert_eq!(status, 101, "node mode serves /ws");
    let lookups = machine.api.lookups.lock().unwrap().len();
    for path in ["/invite", "/tunnel"] {
        let (status, _) = machine
            .upgrade(path, &[("authorization", owner.as_str())])
            .await;
        assert_eq!(status, 403, "{path} is refused in node mode");
    }
    assert_eq!(
        machine.api.lookups.lock().unwrap().len(),
        lookups,
        "a refused path reads no credential"
    );
}

/// A self-hosted tenant keeps every credential path: the owner token by
/// header and by `?token=`, a member's per-principal credential, the guest
/// invite endpoint and the preview tunnel all open (the control for
/// [`a_cloud_tenant_refuses_every_credential_path_invite_and_tunnel`]).
#[tokio::test]
async fn a_self_hosted_tenant_keeps_every_credential_path() {
    let machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    assert_eq!(
        machine.api.tenant_kind(),
        intent_core::TenantKind::SelfHosted
    );
    let owner = bearer(&owner_token());
    let member = bearer(&member_token());
    let (status, _) = machine
        .upgrade("/ws", &[("authorization", owner.as_str())])
        .await;
    assert_eq!(status, 101, "the legacy owner token by header");
    let (status, _) = machine
        .upgrade(&format!("/ws?token={}", owner_token()), &[])
        .await;
    assert_eq!(status, 101, "the legacy owner token by query");
    let (status, _) = machine
        .upgrade("/ws", &[("authorization", member.as_str())])
        .await;
    assert_eq!(status, 101, "a per-principal credential");
    let (status, _) = machine.upgrade("/invite", &[]).await;
    assert_eq!(status, 101, "the guest invite endpoint");
    let (status, _) = machine
        .upgrade("/tunnel", &[("authorization", owner.as_str())])
        .await;
    assert_eq!(status, 101, "the preview tunnel");
}

/// A cloud tenant (monorepo cloud accounts design §6.8) refuses every `/ws`
/// upgrade that did not come over the router hop with `403`, whatever it
/// offers (the legacy owner token, a per-principal credential, `?token=` or
/// nothing); only the router forwards cloud sign-ins. It answers `/invite`
/// with `404` (invites live in the account API) and refuses `/tunnel` with
/// `403` (it reaches the shared server's loopback), whatever is offered.
#[tokio::test]
async fn a_cloud_tenant_refuses_every_credential_path_invite_and_tunnel() {
    let machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    machine.api.cloud.store(true, Ordering::SeqCst);
    let owner = bearer(&owner_token());
    let member = bearer(&member_token());
    let (status, _) = machine
        .upgrade("/ws", &[("authorization", owner.as_str())])
        .await;
    assert_eq!(status, 403, "the legacy owner token by header");
    let (status, _) = machine
        .upgrade(&format!("/ws?token={}", owner_token()), &[])
        .await;
    assert_eq!(status, 403, "the legacy owner token by query");
    let (status, _) = machine
        .upgrade(&format!("/ws?token={}", member_token()), &[])
        .await;
    assert_eq!(status, 403, "a per-principal credential by query");
    let (status, _) = machine
        .upgrade("/ws", &[("authorization", member.as_str())])
        .await;
    assert_eq!(status, 403, "a per-principal credential by header");
    let (status, _) = machine.upgrade("/ws", &[]).await;
    assert_eq!(status, 403, "no credential");
    for headers in [vec![], vec![("authorization", owner.as_str())]] {
        let (status, _) = machine.upgrade("/invite", &headers).await;
        assert_eq!(status, 404, "/invite is not served for a cloud tenant");
    }
    for headers in [
        vec![("authorization", owner.as_str())],
        vec![("authorization", member.as_str())],
    ] {
        let (status, _) = machine.upgrade("/tunnel", &headers).await;
        assert_eq!(status, 403, "/tunnel is off for a cloud tenant");
    }
    let (status, _) = machine
        .upgrade(&format!("/tunnel?token={}", owner_token()), &[])
        .await;
    assert_eq!(status, 403, "/tunnel by query");
}

/// Before dispatch is ready a cloud tenant's bootstrap seat admits nothing
/// either: the owner token is refused off the router hop, by header and by
/// query.
#[tokio::test]
async fn a_cloud_tenant_bootstrap_seat_refuses_the_owner_token() {
    let dir = tempfile::tempdir().unwrap();
    let bus = EventBus::new(
        intent_store::Store::open(&dir.path().join("bus.db"))
            .await
            .unwrap(),
    );
    let api = Arc::new(MachineApi::new());
    api.cloud.store(true, Ordering::SeqCst);
    let certificate = certificate();
    let tokens = Arc::new(AsyncTokenStore::new(Arc::new(OwnerToken)));
    let dispatch = crate::startup::StartupDispatch::new(intent_core::startup::StartupStatus::new());
    let server = WsApiServer::new_startup(
        dispatch.clone(),
        Some(&certificate),
        Some(&tokens),
        WsOptions {
            base_port: 0,
            tenant_kind: intent_core::TenantKind::Cloud,
            ..WsOptions::default()
        },
    )
    .unwrap();
    let port = server.start().await.unwrap();
    let owner = bearer(&owner_token());
    let (status, _) = upgrade_tls(
        port,
        &certificate,
        "/ws",
        &[("authorization", owner.as_str())],
    )
    .await;
    assert_eq!(status, 403, "the bootstrap seat by header");
    let query = format!("/ws?token={}", owner_token());
    let (status, _) = upgrade_tls(port, &certificate, &query, &[]).await;
    assert_eq!(status, 403, "the bootstrap seat by query");
    for (path, want) in [("/invite", 404), ("/tunnel", 403)] {
        let (status, _) = upgrade_tls(
            port,
            &certificate,
            path,
            &[("authorization", owner.as_str())],
        )
        .await;
        assert_eq!(status, want, "{path} before ready");
    }
    assert!(dispatch.install(crate::startup::ReadyServices {
        api: api.clone(),
        bus,
        rpc_limiter: crate::RpcLimiter::new(0),
        reverse_registry: Arc::new(crate::PrimaryReverseRegistry::default()),
        server_pairing_info: None,
        control: None,
    }));
    let (status, _) = upgrade_tls(
        port,
        &certificate,
        "/ws",
        &[("authorization", owner.as_str())],
    )
    .await;
    assert_eq!(status, 403, "once ready, still off the router hop");
    server.stop().await;
}

/// Startup hand-off: before dispatch is ready `/invite` and `/tunnel` reach
/// only the bootstrap seat (503), and once node-mode services are installed
/// they are refused (403). Readiness is read once per upgrade, so no upgrade
/// sees "not node mode" from one read and "ready" from another.
#[tokio::test]
async fn node_mode_startup_handoff_never_opens_invite_or_tunnel() {
    let dir = tempfile::tempdir().unwrap();
    let bus = EventBus::new(
        intent_store::Store::open(&dir.path().join("bus.db"))
            .await
            .unwrap(),
    );
    let api = Arc::new(MachineApi::new());
    api.node_mode.store(true, Ordering::SeqCst);
    let certificate = certificate();
    let tokens = Arc::new(AsyncTokenStore::new(Arc::new(OwnerToken)));
    let dispatch = crate::startup::StartupDispatch::new(intent_core::startup::StartupStatus::new());
    let server = WsApiServer::new_startup(
        dispatch.clone(),
        Some(&certificate),
        Some(&tokens),
        WsOptions {
            base_port: 0,
            ..WsOptions::default()
        },
    )
    .unwrap();
    let port = server.start().await.unwrap();
    let owner = bearer(&owner_token());
    let headers = [("authorization", owner.as_str())];
    for path in ["/invite", "/tunnel"] {
        let (status, _) = upgrade_tls(port, &certificate, path, &headers).await;
        assert_eq!(
            status, 503,
            "{path} before ready reaches only the bootstrap seat"
        );
    }
    assert!(dispatch.install(crate::startup::ReadyServices {
        api: api.clone(),
        bus,
        rpc_limiter: crate::RpcLimiter::new(0),
        reverse_registry: Arc::new(crate::PrimaryReverseRegistry::default()),
        server_pairing_info: None,
        control: None,
    }));
    for path in ["/invite", "/tunnel"] {
        let (status, _) = upgrade_tls(port, &certificate, path, &headers).await;
        assert_eq!(status, 403, "{path} once ready in node mode");
    }
    let (status, _) = upgrade_tls(port, &certificate, "/ws", &headers).await;
    assert_eq!(status, 101, "/ws still opens once ready");
    server.stop().await;
}

#[tokio::test]
async fn insecure_mode_never_skips_the_executor_token() {
    let machine = Machine::start(Mode::Insecure).await;
    for path in NODE_PATHS {
        assert_eq!(machine.upgrade_plain(path, &[]).await, 401, "{path}");
        let owner = bearer(&owner_token());
        assert_eq!(
            machine
                .upgrade_plain(path, &[("authorization", owner.as_str())])
                .await,
            401,
            "{path}: owner token"
        );
    }
    let auth = bearer(&executor_token());
    assert_eq!(
        machine
            .upgrade_plain(LINK_PATH, &[("authorization", auth.as_str())])
            .await,
        101
    );
}

#[tokio::test]
async fn an_executor_binds_and_reaches_the_host_without_a_guest_seat() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let dialed = dial_link(
        &machine.endpoint(&executor_token()),
        hello(machine_binding(BACKEND, 1)),
    )
    .await
    .unwrap();
    assert_eq!(dialed.welcome.node_id, MACHINE);
    assert_eq!(dialed.welcome.protocol, NODE_LINK_PROTOCOLS.max);
    assert_eq!(dialed.welcome.hosts, vec!["10.0.0.7".to_owned()]);
    let (id, link, _events) = machine.accepted_link().await;
    assert_eq!(id, machine.executor.id);
    assert_eq!(link.binding(), &machine_binding(BACKEND, 1));
    assert_eq!(
        machine.api.binding_of(&machine.executor.id),
        Some(machine_binding(BACKEND, 1)),
        "the binding is persisted per credential"
    );
    assert_eq!(
        machine.server.client_count(),
        0,
        "an executor link is not a JSON-RPC client"
    );
}

#[tokio::test]
async fn a_bind_must_name_the_credentials_backend_and_this_machine() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let endpoint = machine.endpoint(&executor_token());
    let error = dial_link(&endpoint, hello(machine_binding(OTHER_BACKEND, 1)))
        .await
        .unwrap_err();
    assert_eq!(error_code(&error), Some(codes::OTHER_HEAD), "{error}");
    let mut wrong_node = machine_binding(BACKEND, 1);
    wrong_node.node_id = "machine-2".into();
    let error = dial_link(&endpoint, hello(wrong_node)).await.unwrap_err();
    assert_eq!(error_code(&error), Some(codes::WRONG_NODE), "{error}");
    machine.nothing_accepted().await;
    assert_eq!(machine.api.binding_of(&machine.executor.id), None);

    dial_link(&endpoint, hello(machine_binding(BACKEND, 5)))
        .await
        .unwrap();
    let _first = machine.accepted_link().await;
    let error = dial_link(&endpoint, hello(machine_binding(BACKEND, 5)))
        .await
        .unwrap_err();
    assert_eq!(error_code(&error), Some(codes::STALE), "{error}");
}

#[tokio::test]
async fn a_credential_revoked_after_the_gate_cannot_bind() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let error = dial_link(
        &machine.endpoint(&racing_token()),
        hello(machine_binding(BACKEND, 1)),
    )
    .await
    .unwrap_err();
    assert_eq!(error_code(&error), Some(codes::UNAUTHORIZED), "{error}");
    machine.nothing_accepted().await;
    assert_eq!(machine.api.binding_of(&machine.racing.id), None);
}

#[tokio::test]
async fn credentials_bind_independently_and_a_newer_generation_replaces_only_its_own() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let ours = machine.endpoint(&executor_token());
    let theirs = machine.endpoint(&other_executor_token());
    let first = dial_link(&ours, hello(machine_binding(BACKEND, 1)))
        .await
        .unwrap();
    let (_, node_first, _) = machine.accepted_link().await;
    let other = dial_link(&theirs, hello(machine_binding(OTHER_BACKEND, 1)))
        .await
        .unwrap();
    let (other_id, node_other, _) = machine.accepted_link().await;
    assert_eq!(other_id, machine.other.id);

    let _second = dial_link(&ours, hello(machine_binding(BACKEND, 2)))
        .await
        .unwrap();
    let _ = machine.accepted_link().await;
    tokio::time::timeout(wait(), node_first.closed())
        .await
        .unwrap();
    tokio::time::timeout(wait(), first.link.closed())
        .await
        .unwrap();
    assert!(
        !node_other.is_closed(),
        "another backend's link is untouched"
    );
    assert!(!other.link.is_closed());
}

#[tokio::test]
async fn git_is_admitted_only_for_the_credentials_current_binding() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let ours = machine.endpoint(&executor_token());
    let binding = machine_binding(BACKEND, 3);

    let before = dial_git(&ours, &binding).await;
    assert_eq!(
        before.as_ref().err().and_then(error_code),
        Some(codes::STALE),
        "no git before the link binds"
    );

    let _link = dial_link(&ours, hello(binding.clone())).await.unwrap();
    let _ = machine.accepted_link().await;
    let git = dial_git(&ours, &binding).await.unwrap();
    let node_git = match machine.accepted().await {
        (id, NodeConnection::Git(git)) => {
            assert_eq!(id, machine.executor.id);
            git
        }
        (_, other) => panic!("expected git, got {other:?}"),
    };
    assert_eq!(node_git.binding(), &binding);
    assert!(!git.is_closed());

    for (case, offered) in [
        ("older generation", machine_binding(BACKEND, 2)),
        ("other lease", {
            let mut b = binding.clone();
            b.lease_id = "lease-2".into();
            b
        }),
    ] {
        let error = dial_git(&ours, &offered).await.unwrap_err();
        assert_eq!(error_code(&error), Some(codes::STALE), "{case}");
    }
    let error = dial_git(&machine.endpoint(&other_executor_token()), &binding)
        .await
        .unwrap_err();
    assert_eq!(
        error_code(&error),
        Some(codes::STALE),
        "another credential cannot use this credential's binding"
    );
    let headers = git_headers(&binding);
    let mut partial: Vec<(&str, &str)> = headers.iter().map(|(n, v)| (*n, v.as_str())).collect();
    partial.pop();
    let auth = bearer(&executor_token());
    partial.push(("authorization", auth.as_str()));
    let (status, _) = machine.upgrade(GIT_PATH, &partial).await;
    assert_eq!(status, 409, "missing binding headers");
    machine.nothing_accepted().await;

    // A newer bind retires the older binding's git connection.
    let _newer = dial_link(&ours, hello(machine_binding(BACKEND, 4)))
        .await
        .unwrap();
    let _ = machine.accepted_link().await;
    tokio::time::timeout(wait(), node_git.closed())
        .await
        .unwrap();
}

#[tokio::test]
async fn frames_outside_the_executor_list_close_the_link() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let mut socket = raw_bind(&machine, &executor_token(), machine_binding(BACKEND, 1)).await;
    let (_, link, _) = machine.accepted_link().await;
    let journal = LinkFrame::Journal(JournalRecord {
        seq: NodeCounter(1),
        owner: AgentId::new().into(),
        workspace_id: intent_core::WorkspaceId::new(),
        turn_id: None,
        recorded_at: "2026-10-30T00:00:00Z".into(),
        body: JournalBody::Exited {
            exit_code: Some(0),
            error: None,
            failure: None,
        },
    });
    socket
        .send(Message::Binary(journal.encode().unwrap().into()))
        .await
        .unwrap();
    tokio::time::timeout(wait(), link.closed()).await.unwrap();
}

#[tokio::test]
async fn revocation_closes_link_and_git_with_1008_and_refuses_the_token_after() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let binding = machine_binding(BACKEND, 1);
    let mut socket = raw_bind(&machine, &executor_token(), binding.clone()).await;
    let (_, node_link, _) = machine.accepted_link().await;
    let headers = git_headers(&binding);
    let auth = bearer(&executor_token());
    let mut with_auth: Vec<(&str, &str)> = headers.iter().map(|(n, v)| (*n, v.as_str())).collect();
    with_auth.push(("authorization", auth.as_str()));
    let (status, git_socket) = machine.upgrade(GIT_PATH, &with_auth).await;
    assert_eq!(status, 101);
    let mut git_socket = git_socket.unwrap();
    let _node_git = machine.accepted().await;

    let other = dial_link(
        &machine.endpoint(&other_executor_token()),
        hello(machine_binding(OTHER_BACKEND, 1)),
    )
    .await
    .unwrap();
    let _ = machine.accepted_link().await;

    machine.api.revoke(&machine.executor.id);

    let expected = Some((CloseCode::Policy, REVOKED_CLOSE_REASON.to_owned()));
    assert_eq!(close_frame(&mut socket).await, expected, "link");
    assert_eq!(close_frame(&mut git_socket).await, expected, "git");
    assert_eq!(u16::from(CloseCode::Policy), REVOKED_CLOSE_CODE);
    assert!(node_link.is_closed());
    assert!(!other.link.is_closed(), "other backends keep their link");

    for path in NODE_PATHS {
        let (status, _) = machine
            .upgrade(path, &[("authorization", auth.as_str())])
            .await;
        assert_eq!(status, 401, "{path} after revocation");
    }
}

#[tokio::test]
async fn stopping_the_listener_closes_executor_links() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let dialed = dial_link(
        &machine.endpoint(&executor_token()),
        hello(machine_binding(BACKEND, 1)),
    )
    .await
    .unwrap();
    let (_, node_link, _) = machine.accepted_link().await;
    machine.server.stop().await;
    tokio::time::timeout(wait(), node_link.closed())
        .await
        .unwrap();
    tokio::time::timeout(wait(), dialed.link.closed())
        .await
        .unwrap();
}

/// A tailcat stand-in: pipe-client mode bridges stdio to the machine's
/// listener port, and only for the expected address.
#[cfg(unix)]
fn fake_tailcat(dir: &std::path::Path, address: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt as _;
    let path = dir.join("tailcat");
    std::fs::write(
        &path,
        format!(
            "#!/usr/bin/env bash\n[ \"$1\" = \"{address}\" ] || exit 7\n\
             exec 3<>/dev/tcp/127.0.0.1/$2 || exit 8\ncat <&3 &\ncat >&3\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

#[cfg(unix)]
#[tokio::test]
async fn the_dialer_reaches_the_machine_through_a_tailcat_pipe_with_the_same_pin() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let dir = tempfile::tempdir().unwrap();
    let route = TailcatRoute {
        bin: fake_tailcat(dir.path(), "tcmachine1"),
        address: "tcmachine1".into(),
    };
    let pin = CertificatePin::parse(&machine.certificate.fingerprint256).unwrap();
    let token = ExecutorToken::new(executor_token()).unwrap();
    let endpoint = NodeEndpoint::via_tailcat(route.clone(), machine.port, pin, token.clone());
    let binding = machine_binding(BACKEND, 1);
    let dialed = dial_link(&endpoint, hello(binding.clone())).await.unwrap();
    assert_eq!(dialed.welcome.node_id, MACHINE);
    let _ = machine.accepted_link().await;
    let _git = dial_git(&endpoint, &binding).await.unwrap();
    assert!(matches!(machine.accepted().await.1, NodeConnection::Git(_)));

    let wrong_pin = NodeEndpoint::via_tailcat(
        route.clone(),
        machine.port,
        CertificatePin::parse(&certificate().fingerprint256).unwrap(),
        token.clone(),
    );
    let error = dial_link(&wrong_pin, hello(machine_binding(BACKEND, 2)))
        .await
        .unwrap_err();
    assert_eq!(
        error_code(&error),
        Some(codes::CERTIFICATE_MISMATCH),
        "the pin is checked end to end over tailcat"
    );

    let unknown = TailcatRoute {
        address: "tcelsewhere".into(),
        ..route.clone()
    };
    let error = dial_link(
        &NodeEndpoint::via_tailcat(unknown, machine.port, pin, token.clone()),
        hello(machine_binding(BACKEND, 3)),
    )
    .await
    .unwrap_err();
    assert_eq!(error_code(&error), Some(codes::UNAVAILABLE), "{error}");

    let flag = TailcatRoute {
        address: "--help".into(),
        ..route
    };
    let error = dial_link(
        &NodeEndpoint::via_tailcat(flag, machine.port, pin, token),
        hello(machine_binding(BACKEND, 4)),
    )
    .await
    .unwrap_err();
    assert_eq!(error_code(&error), Some(codes::CONFIG), "{error}");
}

#[tokio::test]
async fn a_link_upgraded_before_stop_cannot_bind_after_it() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let auth = bearer(&executor_token());
    let (status, socket) = machine
        .upgrade(LINK_PATH, &[("authorization", auth.as_str())])
        .await;
    assert_eq!(status, 101);
    let mut socket = socket.unwrap();

    machine.server.stop().await;

    let _ = socket
        .send(Message::Binary(
            LinkFrame::Hello(hello(machine_binding(BACKEND, 1)))
                .encode()
                .unwrap()
                .into(),
        ))
        .await;
    loop {
        match tokio::time::timeout(wait(), socket.next()).await.unwrap() {
            Some(Ok(Message::Binary(bytes))) => {
                panic!("no frame after stop, got {:?}", LinkFrame::decode(&bytes))
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            _ => break,
        }
    }
    machine.nothing_accepted().await;
    assert_eq!(
        machine.api.binding_of(&machine.executor.id),
        None,
        "nothing is persisted after stop"
    );

    // A restarted listener admits the backend again.
    let port = machine.server.start().await.unwrap();
    machine.port = port;
    dial_link(
        &machine.endpoint(&executor_token()),
        hello(machine_binding(BACKEND, 2)),
    )
    .await
    .unwrap();
    let _ = machine.accepted_link().await;
}

/// End to end with the real services and store: `executor.revoke` closes a
/// live `/node/link` with `1008`, and the token is refused afterwards.
#[tokio::test]
async fn executor_revoke_closes_a_live_link_with_1008() {
    let dir = tempfile::tempdir().unwrap();
    let store = intent_store::Store::open(&dir.path().join("machine.db"))
        .await
        .unwrap();
    let services = Arc::new(intent_services::Services::new(store.clone()));
    let credential = credential(BACKEND);
    store
        .insert_executor_credential(&credential, &crate::auth::hash_token(&executor_token()))
        .await
        .unwrap();
    let certificate = certificate();
    let tokens = Arc::new(AsyncTokenStore::new(Arc::new(OwnerToken)));
    let mut server = WsApiServer::new(
        services.clone(),
        EventBus::new(store.clone()),
        &certificate,
        &tokens,
        WsOptions {
            base_port: 0,
            ..WsOptions::default()
        },
        None,
    )
    .unwrap();
    let (tx, mut accepted) = mpsc::unbounded_channel();
    server.install_executor_links(ExecutorLinks::new(Arc::new(Host {
        ready: AtomicBool::new(true),
        accepted: tx,
        traffic: Arc::new(LinkTraffic::new()),
    })));
    let port = server.start().await.unwrap();

    let binding = machine_binding(BACKEND, 1);
    let mut socket = raw_bind_at(port, &certificate, &executor_token(), binding.clone()).await;
    let _node_link = tokio::time::timeout(wait(), accepted.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        store.executor_binding(&credential.id).await.unwrap(),
        Some(binding),
        "the bind is persisted in the store"
    );

    intent_core::with_caller(
        intent_core::Caller::Daemon,
        services.executor_revoke(credential.id.to_string()),
    )
    .await
    .unwrap();

    assert_eq!(
        close_frame(&mut socket).await,
        Some((CloseCode::Policy, REVOKED_CLOSE_REASON.to_owned()))
    );
    let auth = bearer(&executor_token());
    let (status, _) = upgrade_tls(
        port,
        &certificate,
        LINK_PATH,
        &[("authorization", auth.as_str())],
    )
    .await;
    assert_eq!(status, 401, "a revoked token is refused");
    server.stop().await;
}

/// Frame types the capture retained, waiting until it holds `count`.
async fn captured(traffic: &LinkTraffic, count: usize) -> Vec<serde_json::Value> {
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        let records = traffic.snapshot(None, None)["records"]
            .as_array()
            .unwrap()
            .clone();
        if records.len() >= count || tokio::time::Instant::now() > deadline {
            return records;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn kinds(records: &[serde_json::Value]) -> Vec<(String, String)> {
    records
        .iter()
        .filter(|r| !r["frameType"].as_str().unwrap().starts_with("heartbeat"))
        .map(|r| {
            (
                r["direction"].as_str().unwrap().to_owned(),
                r["frameType"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

#[tokio::test]
async fn both_ends_capture_link_traffic_only_while_on() {
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let machine_traffic = machine.host.as_ref().unwrap().traffic.clone();
    let backend_traffic = Arc::new(LinkTraffic::new());
    let tap = LinkTap::new(
        backend_traffic.clone(),
        TrafficPeer {
            kind: PeerKind::Machine,
            id: MACHINE.into(),
            name: Some("Machine".into()),
        },
    );

    // Off: a link and its frames record nothing.
    let dialed = dial_link(
        &machine
            .endpoint(&executor_token())
            .with_tap(Some(tap.clone())),
        hello(machine_binding(BACKEND, 1)),
    )
    .await
    .unwrap();
    let (_, node_link, _node_events) = machine.accepted_link().await;
    dialed
        .link
        .send(&LinkFrame::Ack {
            seq: NodeCounter(0),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(backend_traffic.status()["retained"], 0);
    assert_eq!(machine_traffic.status()["retained"], 0);
    dialed.link.close();
    node_link.close();

    // On: the handshake and the frames both ways, on both ends.
    backend_traffic.start(true);
    machine_traffic.start(true);
    let dialed = dial_link(
        &machine.endpoint(&executor_token()).with_tap(Some(tap)),
        hello(machine_binding(BACKEND, 2)),
    )
    .await
    .unwrap();
    let (_, node_link, mut node_events) = machine.accepted_link().await;
    let mut events = dialed.events;
    dialed
        .link
        .send(&LinkFrame::Ack {
            seq: NodeCounter(0),
        })
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(wait(), node_events.recv())
            .await
            .unwrap(),
        Some(LinkEvent::Frame(LinkFrame::Ack { .. }))
    ));
    node_link
        .send(&LinkFrame::ReplayComplete {
            through_seq: NodeCounter(0),
        })
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(wait(), events.recv()).await.unwrap(),
        Some(LinkEvent::Frame(LinkFrame::ReplayComplete { .. }))
    ));

    let backend = captured(&backend_traffic, 4).await;
    assert_eq!(
        kinds(&backend),
        [
            ("out", "hello"),
            ("in", "welcome"),
            ("out", "ack"),
            ("in", "replayComplete"),
        ]
        .map(|(d, t)| (d.to_owned(), t.to_owned()))
    );
    assert_eq!(
        backend[0]["peer"],
        serde_json::json!({ "kind": "machine", "id": MACHINE, "name": "Machine" })
    );
    assert!(backend.iter().all(|r| r["bytes"].as_u64().unwrap() > 0));

    let node = captured(&machine_traffic, 4).await;
    assert_eq!(
        kinds(&node),
        [
            ("in", "hello"),
            ("out", "welcome"),
            ("in", "ack"),
            ("out", "replayComplete"),
        ]
        .map(|(d, t)| (d.to_owned(), t.to_owned()))
    );
    assert_eq!(
        node[0]["peer"],
        serde_json::json!({ "kind": "backend", "id": BACKEND, "name": "Backend" })
    );
}

/// `/node/claim` admission (node-link.md "Node invite claim"): the gate's
/// path, API flag, Origin and readiness steps apply, but no credential is
/// resolved, so an anonymous upgrade is admitted and a token is ignored.
#[tokio::test]
async fn the_claim_path_is_anonymous_but_gated() {
    use intent_core::node_invite::CLAIM_PATH;
    let mut machine = Machine::start(Mode::Secure { ws_enabled: true }).await;
    let (status, _) = machine.upgrade(CLAIM_PATH, &[]).await;
    assert_eq!(status, 101, "no token needed");
    let auth = bearer(&owner_token());
    let (status, _) = machine
        .upgrade(CLAIM_PATH, &[("authorization", auth.as_str())])
        .await;
    assert_eq!(status, 101, "a token is ignored");
    let (status, _) = machine
        .upgrade(CLAIM_PATH, &[("origin", "https://intent.local")])
        .await;
    assert_eq!(status, 403);
    assert!(machine.api.lookups.lock().unwrap().is_empty());
    machine.set_ready(false);
    let (status, _) = machine.upgrade(CLAIM_PATH, &[]).await;
    assert_eq!(status, 404);
    machine.nothing_accepted().await;

    let off = Machine::start(Mode::Secure { ws_enabled: false }).await;
    let (status, _) = off.upgrade(CLAIM_PATH, &[]).await;
    assert_eq!(status, 403);
}
