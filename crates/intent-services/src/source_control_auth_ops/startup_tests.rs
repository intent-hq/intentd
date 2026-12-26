use super::*;
use intent_core::WorkspaceApi;
use intentd_test_support::PausePoint;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::timeout;

struct HeldCommitResult {
    pause: Arc<PausePoint>,
}

impl Drop for HeldCommitResult {
    fn drop(&mut self) {
        self.pause.pause_blocking();
    }
}

#[intent_test_macros::daemon_test]
async fn gitlab_poll_retains_late_commit_result_and_binding() {
    use std::future::{poll_fn, Future};
    use std::task::Poll;
    let (_dir, svc) = services().await;
    let (host, server) = authorized_host().await;
    let pause = PausePoint::new("commit result lease drop");
    svc.gitlab_auth.lock().await.persistence_test_lease = Some(Arc::new(HeldCommitResult {
        pause: pause.clone(),
    }));
    svc.gitlab_connect_device(host).await.unwrap();
    pause.wait_reached().await;
    assert_eq!(
        svc.gitlab_secret_store
            .load(GITLAB_SECRET_ACCOUNT)
            .unwrap()
            .as_deref(),
        Some("controlled-gitlab-token")
    );
    // timing-guard: cross the existing engine's ten-second result wait budget
    // while the blocking closure is deterministically held in its lease drop.
    tokio::time::sleep(Duration::from_secs(11)).await;
    let drain = svc.shutdown_store_writers();
    tokio::pin!(drain);
    let pending = poll_fn(|cx| Poll::Ready(drain.as_mut().poll(cx).is_pending())).await;
    pause.release();
    if pending {
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            drain,
        )
        .await
        .unwrap();
    }
    server.await.unwrap();
    assert!(
        pending,
        "shutdown passed an engine write whose actual Result was still held"
    );
    assert_eq!(
        svc.effective_settings().source_control.gitlab.host,
        "gitlab.result.test"
    );
}

pub(crate) async fn authorized_host() -> (GitlabHost, JoinHandle<()>) {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let host = GitlabHost::parse("gitlab.result.test")
        .unwrap()
        .with_api_origin(&origin)
        .unwrap();
    let server = tokio::spawn(async move {
        // The device grant is verified before the original writer may persist it.
        // Keep the finite producer alive for those two genuine account reads.
        for (request_prefix, body) in [
            (
                "POST /oauth/authorize_device ",
                json!({"device_code":"private-code", "user_code":"TEST", "verification_uri":"https://gitlab.result.test/device", "expires_in":60, "interval":1}),
            ),
            (
                "POST /oauth/token ",
                json!({"access_token":"controlled-gitlab-token", "refresh_token":"controlled-refresh", "expires_in":7200}),
            ),
            (
                "GET /api/v4/user ",
                json!({"id":42,"username":"test-user","name":"Test User"}),
            ),
            (
                "GET /api/v4/personal_access_tokens/self ",
                json!({"scopes":["api"]}),
            ),
        ] {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut request = String::new();
            reader.read_line(&mut request).await.unwrap();
            assert!(request.starts_with(request_prefix), "{request}");
            let mut bearer = None;
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some((key, value)) = line.split_once(':') {
                    if key.eq_ignore_ascii_case("authorization") {
                        bearer = Some(value.trim().to_owned());
                    }
                    if key.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                }
            }
            if request_prefix.starts_with("GET ") {
                assert_eq!(bearer.as_deref(), Some("Bearer controlled-gitlab-token"));
            }
            reader.read_exact(&mut vec![0; length]).await.unwrap();
            let body = body.to_string();
            reader.get_mut().write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await.unwrap();
        }
    });
    (host, server)
}

pub(crate) async fn refresh_host(rejected: bool) -> (GitlabHost, JoinHandle<()>) {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let host = GitlabHost::parse("gitlab.result.test")
        .unwrap()
        .with_api_origin(&origin)
        .unwrap();
    let server = tokio::spawn(async move {
        let mut responses = vec![(
            "POST /oauth/token ",
            if rejected {
                "400 Bad Request"
            } else {
                "200 OK"
            },
            if rejected {
                json!({"error":"invalid_grant"})
            } else {
                json!({"access_token":"refreshed-token", "refresh_token":"rotated-refresh", "expires_in":7200})
            },
        )];
        if !rejected {
            responses.push((
                "GET /api/v4/user ",
                "200 OK",
                json!({"id":42,"username":"test-user","name":"Test User"}),
            ));
            responses.push((
                "GET /api/v4/personal_access_tokens/self ",
                "200 OK",
                json!({"scopes":["api"]}),
            ));
        }
        for (request, status, body) in responses {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            assert!(line.starts_with(request));
            let mut length = 0;
            loop {
                line.clear();
                reader.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some((key, value)) = line.split_once(':') {
                    if key.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                }
            }
            reader.read_exact(&mut vec![0; length]).await.unwrap();
            let body = body.to_string();
            reader.get_mut().write_all(format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await.unwrap();
        }
    });
    (host, server)
}

pub(crate) async fn pat_host() -> (GitlabHost, JoinHandle<()>) {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let host = GitlabHost::parse("gitlab.result.test")
        .unwrap()
        .with_api_origin(&origin)
        .unwrap();
    let server = tokio::spawn(async move {
        for (path, body) in [
            (
                "/api/v4/user",
                json!({"id":42,"username":"test-user","name":"Test User"}),
            ),
            (
                "/api/v4/personal_access_tokens/self",
                json!({"id":7,"scopes":["api"]}),
            ),
        ] {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            assert!(line.starts_with(&format!("GET {path} ")));
            loop {
                line.clear();
                reader.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
            }
            let body = body.to_string();
            reader.get_mut().write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await.unwrap();
        }
    });
    (host, server)
}

const SAVED_PAT: &str = "glpat-startup-saved-canary";

struct DeferredStart {
    host: GitlabHost,
    pause: Arc<PausePoint>,
    task: JoinHandle<()>,
}

impl Drop for DeferredStart {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl DeferredStart {
    async fn new(host: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let pause = PausePoint::new("private device authorization");
        let parked = pause.clone();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 1024];
            loop {
                let n = stream.read(&mut buf).await.unwrap();
                assert_ne!(n, 0);
                request.extend_from_slice(&buf[..n]);
                if let Some(end) = request.windows(4).position(|v| v == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&request[..end]);
                    let length: usize = head
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse().unwrap())
                        })
                        .unwrap_or(0);
                    if request.len() >= end + 4 + length {
                        break;
                    }
                }
            }
            let request = String::from_utf8(request).unwrap();
            assert!(request.starts_with("POST /oauth/authorize_device "));
            assert!(!request.contains(SAVED_PAT));
            parked.pause().await;
            let body = json!({
                "device_code": "private-startup-device-code",
                "user_code": "TEST-CODE",
                "verification_uri": "https://gitlab.test/oauth/device",
                "expires_in": 900,
                "interval": 3600
            })
            .to_string();
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            stream.write_all(response.as_bytes()).await.unwrap();
        });
        Self {
            host: GitlabHost::parse(host)
                .unwrap()
                .with_api_origin(&origin)
                .unwrap(),
            pause,
            task,
        }
    }

    async fn start(&self, svc: &Arc<crate::Services>) -> JoinHandle<Result<Value>> {
        let svc = svc.clone();
        let host = self.host.clone();
        let mut task = tokio::spawn(async move { svc.gitlab_connect_device(host).await });
        self.pause.reached(&mut task).await;
        task
    }

    async fn finish(&self, task: JoinHandle<Result<Value>>) -> Result<Value> {
        self.pause.release();
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            task,
        )
        .await
        .unwrap()
        .unwrap()
    }
}

async fn services() -> (tempfile::TempDir, Arc<crate::Services>) {
    let dir = crate::test_support::test_tempdir("gitlab-startup-");
    let store = intent_store::Store::open(&dir.path().join("store.db"))
        .await
        .unwrap();
    let registry = Arc::new(crate::SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
    registry
        .apply(&[(
            "sourceControl.gitlab.oauthClientId".into(),
            json!("private-client"),
        )])
        .unwrap();
    let secrets = FileSecretStore::with_path(dir.path().join("secrets.json"));
    assert_eq!(secrets.path(), dir.path().join("secrets.json"));
    secrets.store(GITLAB_SECRET_ACCOUNT, SAVED_PAT).unwrap();
    let svc = crate::Services::new_with_file_secrets(store, secrets.clone())
        .with_settings_registry(registry)
        .with_workspaces_root(dir.path().join("workspaces"));
    assert_eq!(svc.gitlab_secret_store.path(), secrets.path());
    assert_eq!(
        svc.secrets
            .load(GITLAB_SECRET_ACCOUNT)
            .await
            .unwrap()
            .as_deref(),
        Some(SAVED_PAT)
    );
    (dir, Arc::new(svc))
}

async fn shutdown_refuses_held_start(early: bool) {
    let (dir, svc) = services().await;
    assert_eq!(
        svc.gitlab_secret_store.path(),
        dir.path().join("secrets.json")
    );
    let upstream = DeferredStart::new("gitlab.shutdown.test").await;
    let request = upstream.start(&svc).await;
    if early {
        svc.begin_settings_shutdown();
        assert!(!svc.store_tasks.is_closed());
    } else {
        svc.shutdown_store_writers().await;
    }
    let result = upstream.finish(request).await;
    assert!(
        result.is_err(),
        "GitLab advertised a flow after shutdown refused its poll owner: {result:?}"
    );
    let state = svc.gitlab_auth.lock().await;
    assert!(state.flow.is_none());
    assert!(state.starting.is_none());
    assert_eq!(
        svc.gitlab_secret_store
            .load(GITLAB_SECRET_ACCOUNT)
            .unwrap()
            .as_deref(),
        Some(SAVED_PAT)
    );
}

#[intent_test_macros::daemon_test]
async fn gitlab_start_refused_after_early_shutdown_fence() {
    shutdown_refuses_held_start(true).await;
}

#[intent_test_macros::daemon_test]
async fn gitlab_start_refused_after_writer_shutdown() {
    shutdown_refuses_held_start(false).await;
}

#[intent_test_macros::daemon_test]
async fn gitlab_shutdown_joins_admitted_idle_poll_without_waiting_for_interval() {
    let (_dir, svc) = services().await;
    let upstream = DeferredStart::new("gitlab.shutdown.test").await;
    let request = upstream.start(&svc).await;
    upstream.finish(request).await.unwrap();
    assert!(svc.gitlab_auth.lock().await.flow.is_some());
    // The upstream cadence is 3600 seconds, with 900 seconds until expiry.
    // Shutdown wakes the idle poll; it does not wait for either deadline.
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        svc.shutdown_store_writers(),
    )
    .await
    .expect("idle GitLab poll must observe shutdown before its next interval");
    assert!(svc.store_tasks.is_closed());
    let state = svc.gitlab_auth.lock().await;
    assert!(state.flow.is_none());
    assert!(state.starting.is_none());
    assert_eq!(
        svc.gitlab_secret_store
            .load(GITLAB_SECRET_ACCOUNT)
            .unwrap()
            .as_deref(),
        Some(SAVED_PAT)
    );
}

#[intent_test_macros::daemon_test]
async fn newer_startup_owns_both_response_orders() {
    for newer_finishes_first in [true, false] {
        let (_dir, svc) = services().await;
        let a = DeferredStart::new("gitlab.old.test").await;
        let b = DeferredStart::new("gitlab.new.test").await;
        let old = a.start(&svc).await;
        let new = b.start(&svc).await;
        let (old_result, new_result) = if newer_finishes_first {
            let new_result = b.finish(new).await;
            (a.finish(old).await, new_result)
        } else {
            let old_result = a.finish(old).await;
            assert!(
                svc.gitlab_auth.lock().await.flow.is_none(),
                "an older response cannot become resident while newer startup is pending"
            );
            (old_result, b.finish(new).await)
        };
        assert!(
            old_result.is_err(),
            "superseded startup must not hand out abandoned codes: {old_result:?}"
        );
        let new_result = new_result.unwrap();
        let reused = svc.gitlab_connect_device(b.host.clone()).await.unwrap();
        assert_eq!(reused["flowId"], new_result["flowId"]);
        let guard = svc.gitlab_auth.lock().await;
        assert_eq!(guard.flow.as_ref().unwrap().host, b.host.logical_base_url());
        assert_eq!(
            svc.gitlab_secret_store
                .load(GITLAB_SECRET_ACCOUNT)
                .unwrap()
                .as_deref(),
            Some(SAVED_PAT)
        );
    }
}

#[intent_test_macros::daemon_test]
async fn cancel_startup_is_host_scoped_and_preserves_saved_credentials() {
    let (_dir, svc) = services().await;
    let a = DeferredStart::new("gitlab.old.test").await;
    let old = a.start(&svc).await;
    let unmatched = svc
        .source_control_cancel_auth("gitlab".into(), Some("gitlab.other.test".into()))
        .await
        .unwrap();
    assert_eq!(unmatched, json!({"ok": true, "cancelled": false}));
    let matched = svc
        .source_control_cancel_auth("gitlab".into(), Some(a.host.host().into()))
        .await
        .unwrap();
    // Release even on the RED path, so the fixture always has a terminal response.
    let result = a.finish(old).await;
    assert_eq!(matched, json!({"ok": true, "cancelled": true}));
    assert!(
        result.is_err(),
        "cancelled startup must not install a flow: {result:?}"
    );
    assert!(svc.gitlab_auth.lock().await.flow.is_none());
    assert_eq!(
        svc.gitlab_secret_store
            .load(GITLAB_SECRET_ACCOUNT)
            .unwrap()
            .as_deref(),
        Some(SAVED_PAT)
    );
}

#[intent_test_macros::daemon_test]
async fn startup_reuse_and_pending_only_cancellation() {
    let (_dir, svc) = services().await;
    let a = DeferredStart::new("gitlab.old.test").await;
    let started = a.start(&svc).await;
    let first = a.finish(started).await.unwrap();
    let reused = svc.gitlab_connect_device(a.host.clone()).await.unwrap();
    assert_eq!(first["flowId"], reused["flowId"]);
    for phase in [FlowPhase::Denied, FlowPhase::Expired, FlowPhase::Error] {
        svc.gitlab_auth
            .lock()
            .await
            .flow
            .as_mut()
            .unwrap()
            .slot
            .phase = phase;
        let result = svc
            .source_control_cancel_auth("gitlab".into(), Some(a.host.host().into()))
            .await
            .unwrap();
        assert_eq!(result, json!({"ok": true, "cancelled": false}));
        assert_eq!(
            svc.gitlab_auth
                .lock()
                .await
                .flow
                .as_ref()
                .unwrap()
                .slot
                .phase,
            phase
        );
    }
    svc.gitlab_auth
        .lock()
        .await
        .flow
        .as_mut()
        .unwrap()
        .slot
        .phase = FlowPhase::Pending;
    let result = svc
        .source_control_cancel_auth("gitlab".into(), Some(a.host.host().into()))
        .await
        .unwrap();
    assert_eq!(result, json!({"ok": true, "cancelled": true}));
    assert_eq!(
        svc.gitlab_secret_store
            .load(GITLAB_SECRET_ACCOUNT)
            .unwrap()
            .as_deref(),
        Some(SAVED_PAT)
    );
}

/// `sourceControl.authStatus`'s GitLab probe reads the stored token first and
/// falls back to `GITLAB_TOKEN` only when host credentials are allowed:
/// desktop yes, an orchestrator tenant never.
#[intent_test_macros::daemon_test]
async fn load_gitlab_token_falls_back_to_env_only_with_host_credentials() {
    let _env =
        crate::test_support::fixtures::EnvGuard::set_all(&[(GITLAB_TOKEN_ENV, "glpat-host-env")]);
    let dir = crate::test_support::test_tempdir("load-gitlab-token-");
    let store = FileSecretStore::with_path(dir.path().join("secrets.json"));
    assert_eq!(
        load_gitlab_token(&store, StoredCredential::None, true)
            .await
            .unwrap(),
        Some(("glpat-host-env".to_string(), "env")),
        "desktop keeps the GITLAB_TOKEN fallback"
    );
    assert_eq!(
        load_gitlab_token(&store, StoredCredential::None, false)
            .await
            .unwrap(),
        None,
        "a tenant borrowed the host's GITLAB_TOKEN"
    );
    store
        .store(
            intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT,
            "glpat-saved",
        )
        .unwrap();
    let credential = intent_sourcecontrol::gitlab_auth::stored_credential(store.clone())
        .await
        .unwrap();
    for host_credentials in [true, false] {
        assert_eq!(
            load_gitlab_token(&store, credential, host_credentials)
                .await
                .unwrap()
                .map(|(token, _)| token)
                .as_deref(),
            Some("glpat-saved"),
            "a saved token wins over the env either way"
        );
    }
}

struct ParkedForgeDeleteStore {
    inner: FileSecretStore,
    park_delete_for: &'static str,
    pause: Arc<PausePoint>,
    done: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
}

impl intent_core::SecretStore for ParkedForgeDeleteStore {
    fn load(&self, account: &str) -> Result<Option<String>> {
        self.inner.load(account)
    }

    fn store(&self, account: &str, value: &str) -> Result<()> {
        self.inner.store(account, value)
    }

    fn delete(&self, account: &str) -> Result<()> {
        if account == self.park_delete_for {
            self.pause.pause_blocking();
            let result = self.inner.delete(account);
            let done = self.done.lock().unwrap().take();
            if let Some(tx) = done {
                let _ = tx.send(());
            }
            return result;
        }
        self.inner.delete(account)
    }

    fn restore_if_unchanged(
        &self,
        guard: &str,
        written: &[&str],
        restore: &[(&str, Option<&str>)],
    ) -> Result<bool> {
        self.inner.restore_if_unchanged(guard, written, restore)
    }
}

async fn counting_gitlab_server(
    hits: Arc<std::sync::atomic::AtomicUsize>,
) -> (GitlabHost, JoinHandle<()>) {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let host = GitlabHost::parse("gitlab.quarantine.test")
        .unwrap()
        .with_api_origin(&origin)
        .unwrap();
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            if reader.read_line(&mut line).await.is_err() {
                continue;
            }
            let body = if line.starts_with("GET /api/v4/personal_access_tokens/self ") {
                json!({"id":7,"scopes":["api"]}).to_string()
            } else {
                json!({"id":42,"username":"quarantine-user","name":"Quarantine User"}).to_string()
            };
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).await.is_err() || header == "\r\n" {
                    break;
                }
            }
            let _ = reader
                .get_mut()
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                    .as_bytes(),
                )
                .await;
        }
    });
    (host, server)
}

/// Regression (#5554): a past-cap timed-out GitLab sibling delete quarantines
/// the GitLab credential group so auth status, `getUser`, `own_gitlab_token`, and
/// identity-proof reads refuse to classify partial stored state or fall back
/// to `GITLAB_TOKEN` until an explicit connect or revoke reconciles it.
#[intent_test_macros::daemon_test]
async fn gitlab_quarantined_credential_refuses_classification_and_clears_on_reconcile() {
    use intent_sourcecontrol::gitlab_token::{
        EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
    };

    let _env =
        crate::test_support::fixtures::EnvGuard::set_all(&[(GITLAB_TOKEN_ENV, "glpat-host-env")]);
    let dir = crate::test_support::test_tempdir("gitlab-quarantine-e2e-");
    let store = intent_store::Store::open(&dir.path().join("store.db"))
        .await
        .unwrap();
    let raw = FileSecretStore::with_path(dir.path().join("secrets.json"));
    raw.store(SECRET_ACCOUNT, "glo_device").unwrap();
    raw.store(REFRESH_SECRET_ACCOUNT, "glr_device").unwrap();
    raw.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();

    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (host, server) = counting_gitlab_server(hits.clone()).await;

    let registry = Arc::new(crate::SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
    registry
        .apply(&[
            ("sourceControl.gitlab.host".into(), json!(host.host())),
            (
                "sourceControl.gitlab.apiBaseUrl".into(),
                json!(host.base_url()),
            ),
            (
                "sourceControl.gitlab.shareTokenWithRemoteMachines".into(),
                json!(true),
            ),
        ])
        .unwrap();

    let pause = PausePoint::new("gitlab quarantine sibling delete");
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let backend: Arc<dyn intent_core::SecretStore> = Arc::new(ParkedForgeDeleteStore {
        inner: raw.clone(),
        park_delete_for: REFRESH_SECRET_ACCOUNT,
        pause: pause.clone(),
        done: std::sync::Mutex::new(Some(done_tx)),
    });
    let descriptor = intent_sourcecontrol::GitlabDescriptor::with_loopback_endpoint(
        intent_sourcecontrol::GitlabInstance::parse(host.logical_base_url()).unwrap(),
        host.base_url(),
    )
    .unwrap();
    let mut svc = crate::Services::new_repository_fixture(store, raw.clone(), Some(descriptor))
        .with_settings_registry(registry)
        .with_workspaces_root(dir.path().join("workspaces"));
    svc.secrets = intent_core::request_scope::ProcessLocal::renew(
        &svc.secrets,
        Arc::new(
            crate::settings::AsyncSecretStore::with_timings(
                backend,
                Duration::from_secs(2),
                Duration::from_secs(1),
                Duration::from_secs(60),
                Duration::from_secs(60),
            )
            .with_settle_timeout(Duration::from_millis(100)),
        ),
    );

    let err = svc
        .settings_update(json!([{ "path": SECRET_ACCOUNT, "value": "glpat-pasted" }]))
        .await
        .expect_err("past-cap sibling delete must fail with unknown credential state");
    pause.wait_reached().await;
    assert!(
        err.to_string().contains("credential state is unknown"),
        "got {err:?}"
    );
    assert!(svc
        .secrets
        .is_forge_quarantined(crate::settings::ForgeCredentialGroup::Gitlab));

    let mut done_rx = Some(done_rx);
    // Check while parked AND after releasing the parked delete (leaving partial
    // `glpat-pasted` + `expiresAt = "1"` + no refresh token on disk).
    for phase in ["while-parked", "after-late-delete"] {
        if phase == "after-late-delete" {
            pause.open();
            let rx = done_rx.take().unwrap();
            tokio::task::spawn_blocking(move || {
                rx.recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            })
            .await
            .unwrap()
            .expect("parked delete must finish once released");
            // Wait for the detached mutation to settle so the store holds the
            // partial `glpat-pasted` + `expiresAt = "1"` pair with no refresh token.
            assert_eq!(
                raw.load(SECRET_ACCOUNT).unwrap().as_deref(),
                Some("glpat-pasted")
            );
            assert_eq!(raw.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
            assert_eq!(
                raw.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap().as_deref(),
                Some("1")
            );
        }

        let status = svc
            .source_control_auth_status("gitlab".into(), None)
            .await
            .unwrap();
        assert_eq!(
            status["isConfigured"], false,
            "{phase}: quarantined GitLab credential must not report isConfigured: true"
        );
        assert!(
            status["method"].is_null(),
            "{phase}: quarantined GitLab credential must not classify as device/pat/env: {status}"
        );
        assert!(
            status["user"].is_null(),
            "{phase}: quarantined GitLab credential must not report a user: {status}"
        );
        assert_eq!(
            hits.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "{phase}: quarantined GitLab credential must not probe or refresh upstream"
        );

        let user_err = svc
            .source_control_get_user("gitlab".into(), None)
            .await
            .expect_err("quarantined GitLab getUser must fail unauthorized");
        assert!(
            matches!(user_err, Error::SourceControlUnauthorized { ref provider, .. } if provider == "gitlab"),
            "{phase}: expected SourceControlUnauthorized, got {user_err:?}"
        );
        assert_eq!(
            svc.own_gitlab_token(&host).await,
            None,
            "{phase}: own_gitlab_token must refuse quarantined credentials and env fallback"
        );
        let resolved = intent_sourcecontrol::gitlab_token::resolve_gitlab_token_detailed(
            intent_sourcecontrol::gitlab_token::GitlabTokenSource::Auto,
            &svc.secret_source(),
        )
        .await;
        assert_eq!(
            resolved.token, None,
            "{phase}: shared GitLab resolver must not fall back to GITLAB_TOKEN while quarantined"
        );
        assert!(
            resolved
                .skipped
                .iter()
                .any(|reason| reason.contains("quarantined")),
            "{phase}: expected quarantine skip reason, got {:?}",
            resolved.skipped
        );
        assert_eq!(
            crate::gitlab_machine_token(svc.settings_registry().as_deref(), &svc.secret_source())
                .await
                .1,
            None,
            "{phase}: gitlab_machine_token must not fall back to GITLAB_TOKEN while quarantined"
        );
        let proof_err = svc
            .stored_proof_token(&Target::Gitlab { host: host.clone() })
            .await
            .expect_err("stored_proof_token must refuse quarantined GitLab credentials");
        assert!(
            matches!(
                proof_err,
                Error::IdentityProof(IdentityProofErrorKind::GitlabNotConnected)
            ),
            "{phase}: expected GitlabNotConnected, got {proof_err:?}"
        );
    }

    // Reconciling via `sourceControl.connect { method: "pat" }` clears quarantine
    // and restores normal authStatus classification.
    svc.source_control_connect(
        "gitlab".into(),
        None,
        Some("pat".into()),
        Some("glpat-reconciled".into()),
    )
    .await
    .expect("PAT connect must reconcile quarantined GitLab credentials");
    assert!(
        !svc.secrets
            .is_forge_quarantined(crate::settings::ForgeCredentialGroup::Gitlab),
        "successful PAT connect must clear GitLab quarantine"
    );
    assert_eq!(raw.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);
    let status = svc
        .source_control_auth_status("gitlab".into(), None)
        .await
        .unwrap();
    assert_eq!(status["isConfigured"], true);
    assert_eq!(status["method"], "pat");
    assert_eq!(status["user"]["login"], "quarantine-user");

    // Re-quarantine with an absent access token + orphaned `expiresAt` sibling
    // and confirm `sourceControl.revoke` does NOT short-circuit as a no-op:
    // it deletes the orphan and clears quarantine.
    raw.delete(SECRET_ACCOUNT).unwrap();
    raw.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
    svc.secrets.quarantine_forge_credential(
        crate::settings::ForgeCredentialGroup::Gitlab,
        "simulated orphaned sibling quarantine",
    );
    svc.source_control_revoke("gitlab".into(), None)
        .await
        .expect("revoke must reconcile quarantined GitLab credentials even when token is absent");
    assert!(
        !svc.secrets
            .is_forge_quarantined(crate::settings::ForgeCredentialGroup::Gitlab),
        "revoke must clear GitLab quarantine"
    );
    assert_eq!(raw.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);

    server.abort();
    let _ = server.await;
}

/// Regression (#5554): a past-cap timed-out GitHub provenance delete
/// quarantines the GitHub credential group so `github.authStatus`,
/// `sourceControl.authStatus`, `github.getUser`, `sourceControl.getUser`,
/// `stored_proof_token`, and `secret_source` refuse it (without affecting
/// non-forge secrets) until an explicit `sourceControl.revoke` reconciles it.
#[intent_test_macros::daemon_test]
async fn github_quarantined_credential_refuses_auth_status_and_clears_on_revoke() {
    use crate::github_auth_ops::SECRET_ACCOUNT;

    let _env =
        crate::test_support::fixtures::EnvGuard::set_all(&[("GITHUB_TOKEN", "ghp-host-env")]);
    let dir = crate::test_support::test_tempdir("github-quarantine-e2e-");
    let store = intent_store::Store::open(&dir.path().join("store.db"))
        .await
        .unwrap();
    let raw = FileSecretStore::with_path(dir.path().join("secrets.json"));
    raw.store(SECRET_ACCOUNT, "gho_device").unwrap();
    raw.store(GITHUB_TOKEN_METHOD_ACCOUNT, "device").unwrap();
    raw.store("linear.token", "lin-unaffected").unwrap();

    let pause = PausePoint::new("github quarantine sibling delete");
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let backend: Arc<dyn intent_core::SecretStore> = Arc::new(ParkedForgeDeleteStore {
        inner: raw.clone(),
        park_delete_for: GITHUB_TOKEN_METHOD_ACCOUNT,
        pause: pause.clone(),
        done: std::sync::Mutex::new(Some(done_tx)),
    });
    let mut svc = crate::Services::new_with_file_secrets(store, raw.clone())
        .with_source_control(Arc::new(crate::tests::pr::StubForge::default()))
        .with_workspaces_root(dir.path().join("workspaces"));
    svc.secrets = intent_core::request_scope::ProcessLocal::renew(
        &svc.secrets,
        Arc::new(
            crate::settings::AsyncSecretStore::with_timings(
                backend,
                Duration::from_secs(2),
                Duration::from_secs(1),
                Duration::from_secs(60),
                Duration::from_secs(60),
            )
            .with_settle_timeout(Duration::from_millis(100)),
        ),
    );

    let err = svc
        .settings_update(json!([{ "path": SECRET_ACCOUNT, "value": "ghp_pasted" }]))
        .await
        .expect_err("past-cap GitHub marker delete must fail with unknown credential state");
    pause.wait_reached().await;
    assert!(
        err.to_string().contains("credential state is unknown"),
        "got {err:?}"
    );
    assert!(svc
        .secrets
        .is_forge_quarantined(crate::settings::ForgeCredentialGroup::Github));

    let mut done_rx = Some(done_rx);
    for phase in ["while-parked", "after-late-delete"] {
        if phase == "after-late-delete" {
            pause.open();
            let rx = done_rx.take().unwrap();
            tokio::task::spawn_blocking(move || {
                rx.recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            })
            .await
            .unwrap()
            .expect("parked GitHub marker delete must finish once released");
        }

        let gh_status = svc.github_auth_status().await.unwrap();
        assert_eq!(gh_status["isConfigured"], false, "{phase}: {gh_status}");
        let sc_status = svc
            .source_control_auth_status("github".into(), None)
            .await
            .unwrap();
        assert_eq!(sc_status["isConfigured"], false, "{phase}: {sc_status}");
        assert!(sc_status["method"].is_null(), "{phase}: {sc_status}");
        assert!(sc_status["user"].is_null(), "{phase}: {sc_status}");

        let gh_user_err = svc
            .github_get_user()
            .await
            .expect_err("quarantined github.getUser must fail unauthorized");
        assert!(
            matches!(gh_user_err, Error::SourceControlUnauthorized { ref provider, .. } if provider == "github"),
            "{phase}: got {gh_user_err:?}"
        );
        let sc_user_err = svc
            .source_control_get_user("github".into(), None)
            .await
            .expect_err("quarantined sourceControl.getUser must fail unauthorized");
        assert!(
            matches!(sc_user_err, Error::SourceControlUnauthorized { ref provider, .. } if provider == "github"),
            "{phase}: got {sc_user_err:?}"
        );
        let proof_err = svc
            .stored_proof_token(&Target::Github)
            .await
            .expect_err("stored_proof_token must refuse quarantined GitHub credentials");
        assert!(
            matches!(
                proof_err,
                Error::IdentityProof(IdentityProofErrorKind::NotConnected)
            ),
            "{phase}: got {proof_err:?}"
        );
        assert!(
            svc.secret_source().load(SECRET_ACCOUNT).is_err(),
            "{phase}: secret_source must refuse quarantined GitHub token"
        );
        assert_eq!(
            svc.secret_source().load("linear.token").unwrap().as_deref(),
            Some("lin-unaffected"),
            "{phase}: non-forge secrets must remain readable"
        );
    }

    svc.source_control_revoke("github".into(), None)
        .await
        .expect("github revoke must reconcile quarantined credentials");
    assert!(
        !svc.secrets
            .is_forge_quarantined(crate::settings::ForgeCredentialGroup::Github),
        "revoke must clear GitHub quarantine"
    );
    assert_eq!(raw.load(SECRET_ACCOUNT).unwrap(), None);
    assert_eq!(raw.load(GITHUB_TOKEN_METHOD_ACCOUNT).unwrap(), None);
    let sc_status = svc
        .source_control_auth_status("github".into(), None)
        .await
        .unwrap();
    assert_eq!(
        sc_status["isConfigured"], true,
        "after clearing quarantine, StubForge resumes normal authStatus"
    );
}

/// Regression (#5554): with no injected forge and `GITHUB_TOKEN` present in the
/// environment, quarantining GitHub must block the shared token resolver,
/// `pr_ops::resolve_source_control`, and `github_backend_token` from falling
/// back to host credentials until reconciliation clears quarantine.
#[intent_test_macros::daemon_test]
async fn github_quarantined_credential_blocks_shared_resolver_env_fallback() {
    use crate::github_auth_ops::SECRET_ACCOUNT;

    let _env = crate::test_support::fixtures::EnvGuard::set_all(&[
        ("GITHUB_TOKEN", "ghp-host-env"),
        ("GH_TOKEN", "ghp-host-env-alt"),
    ]);
    let dir = crate::test_support::test_tempdir("github-quarantine-resolver-");
    let store = intent_store::Store::open(&dir.path().join("store.db"))
        .await
        .unwrap();
    let raw = FileSecretStore::with_path(dir.path().join("secrets.json"));
    raw.store(SECRET_ACCOUNT, "gho_device").unwrap();
    raw.store(GITHUB_TOKEN_METHOD_ACCOUNT, "device").unwrap();
    raw.store("linear.token", "lin-unaffected").unwrap();

    let pause = PausePoint::new("github resolver quarantine sibling delete");
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let backend: Arc<dyn intent_core::SecretStore> = Arc::new(ParkedForgeDeleteStore {
        inner: raw.clone(),
        park_delete_for: GITHUB_TOKEN_METHOD_ACCOUNT,
        pause: pause.clone(),
        done: std::sync::Mutex::new(Some(done_tx)),
    });
    let mut svc = crate::Services::new_with_file_secrets(store, raw.clone())
        .with_workspaces_root(dir.path().join("workspaces"));
    svc.secrets = intent_core::request_scope::ProcessLocal::renew(
        &svc.secrets,
        Arc::new(
            crate::settings::AsyncSecretStore::with_timings(
                backend,
                Duration::from_secs(2),
                Duration::from_secs(1),
                Duration::from_secs(60),
                Duration::from_secs(60),
            )
            .with_settle_timeout(Duration::from_millis(100)),
        ),
    );

    svc.settings_update(json!([{ "path": SECRET_ACCOUNT, "value": "ghp_pasted" }]))
        .await
        .expect_err("past-cap GitHub marker delete must fail");
    pause.wait_reached().await;
    assert!(svc
        .secrets
        .is_forge_quarantined(crate::settings::ForgeCredentialGroup::Github));

    let mut done_rx = Some(done_rx);
    for phase in ["while-parked", "after-late-delete"] {
        if phase == "after-late-delete" {
            pause.open();
            let rx = done_rx.take().unwrap();
            tokio::task::spawn_blocking(move || {
                rx.recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            })
            .await
            .unwrap()
            .expect("parked GitHub marker delete must finish once released");
        }

        let resolved = intent_sourcecontrol::token::resolve_detailed(
            &intent_sourcecontrol::TokenSource::Auto,
            &svc.secret_source(),
        )
        .await;
        assert_eq!(
            resolved.token, None,
            "{phase}: shared GitHub resolver must not fall back to GITHUB_TOKEN/GH_TOKEN/gh while quarantined"
        );
        assert!(
            resolved
                .skipped
                .iter()
                .any(|reason| reason.contains("quarantined")),
            "{phase}: expected quarantine skip reason, got {:?}",
            resolved.skipped
        );
        assert_eq!(
            intent_sourcecontrol::token::resolve_detailed(
                &intent_sourcecontrol::TokenSource::Env,
                &svc.secret_source(),
            )
            .await
            .token
            .as_deref(),
            Some("ghp-host-env"),
            "{phase}: explicit TokenSource::Env does not depend on the quarantined secrets store"
        );
        assert!(
            crate::pr_ops::resolve_source_control(
                None,
                svc.github_api_base_uri.as_deref(),
                &svc.secret_source(),
                &svc.egress_policy(),
            )
            .await
            .is_err(),
            "{phase}: pr_ops::resolve_source_control must refuse quarantined GitHub even with GITHUB_TOKEN set"
        );
        assert_eq!(
            crate::github_backend_token(None, &svc.secret_source()).await,
            None,
            "{phase}: github_backend_token must not fall back to GITHUB_TOKEN while quarantined"
        );
        let gh_status = svc.github_auth_status().await.unwrap();
        assert_eq!(gh_status["isConfigured"], false, "{phase}: {gh_status}");
        let sc_status = svc
            .source_control_auth_status("github".into(), None)
            .await
            .unwrap();
        assert_eq!(sc_status["isConfigured"], false, "{phase}: {sc_status}");
        assert_eq!(
            svc.secret_source().load("linear.token").unwrap().as_deref(),
            Some("lin-unaffected"),
            "{phase}: non-forge secrets must remain readable"
        );
    }

    svc.source_control_revoke("github".into(), None)
        .await
        .expect("github revoke must reconcile quarantined credentials");
    assert!(!svc
        .secrets
        .is_forge_quarantined(crate::settings::ForgeCredentialGroup::Github));
    let resolved_after = intent_sourcecontrol::token::resolve_detailed(
        &intent_sourcecontrol::TokenSource::Auto,
        &svc.secret_source(),
    )
    .await;
    assert_eq!(
        resolved_after.token.as_deref(),
        Some("ghp-host-env"),
        "after clearing quarantine, normal env resolution resumes"
    );
}
