//! Transport + handshake tests against an in-memory mock agent and (on unix) a
//! real `sh` mock child process (§6.2–§6.4 `DoD`).

use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::transport::{Connection, ConnectionHooks};

/// A fresh RAII temp directory with `prefix` under the system temp root. The
/// returned guard removes the dir on drop (including on panic); set
/// `INTENTD_TEST_KEEP_TMP` (non-empty) to keep it around for debugging.
fn test_temp_dir(prefix: &str) -> tempfile::TempDir {
    let mut dir = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir()
        .expect("create test temp dir");
    if std::env::var_os("INTENTD_TEST_KEEP_TMP").is_some_and(|v| !v.is_empty()) {
        dir.disable_cleanup(true);
    }
    dir
}

/// Mock agent: read JSON-RPC lines, assert each frame parses cleanly (whole-line
/// atomicity), and echo a result for any request. Returns every frame it saw.
fn spawn_responder<R, W>(read: R, write: W) -> JoinHandle<Vec<Value>>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(read).lines();
        let mut write = write;
        let mut seen = Vec::new();
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value =
                serde_json::from_str(&line).expect("agent received a non-JSON (interleaved) line");
            seen.push(value.clone());
            if let (Some(id), Some(method)) =
                (value.get("id"), value.get("method").and_then(Value::as_str))
            {
                let result = match method {
                    "initialize" => json!({
                        "protocolVersion": 1,
                        "agentCapabilities": { "loadSession": true }
                    }),
                    _ => json!({}),
                };
                let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
                let frame = format!("{resp}\n");
                write.write_all(frame.as_bytes()).await.unwrap();
                write.flush().await.unwrap();
            }
        }
        seen
    })
}

/// Build a `Connection` wired to a fresh in-memory mock agent. Returns the
/// connection, the responder handle, and the agent-side stderr writer.
fn connect_mock(
    hooks: ConnectionHooks,
) -> (Connection, JoinHandle<Vec<Value>>, tokio::io::DuplexStream) {
    let (c2a_client, c2a_agent) = tokio::io::duplex(8 * 1024);
    let (a2c_agent, a2c_client) = tokio::io::duplex(8 * 1024);
    let (stderr_w, stderr_r) = tokio::io::duplex(8 * 1024);
    let responder = spawn_responder(c2a_agent, a2c_agent);
    let conn = Connection::new(c2a_client, a2c_client, Some(Box::new(stderr_r)), hooks);
    (conn, responder, stderr_w)
}

/// Records the rendered fields of every WARN the reader task emits. The reader
/// runs as a task on the test's current-thread runtime, so a thread-local
/// subscriber observes it.
#[derive(Clone, Default)]
struct WarnCapture(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl WarnCapture {
    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    /// Install `self` as the thread-local default, pinning callsite interest
    /// at `sometimes` first via a process-global anchor so a rebuild on a
    /// subscriber-less thread cannot cache the callsite as `never`
    /// (monorepo#3580).
    fn set_as_default(&self) -> tracing::subscriber::DefaultGuard {
        static ANCHOR: std::sync::Once = std::sync::Once::new();
        ANCHOR.call_once(|| {
            tracing::subscriber::set_global_default(InterestAnchor)
                .expect("intent-acp tests own this process's global tracing default");
        });
        tracing::subscriber::set_default(self.clone())
    }
}

impl tracing::Subscriber for WarnCapture {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor(String);
        impl tracing::field::Visit for Visitor {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write as _;
                let _ = write!(self.0, "{}={value:?} ", field.name());
            }
        }
        let mut visitor = Visitor(String::new());
        event.record(&mut visitor);
        self.0.lock().unwrap().push(visitor.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Consumes nothing itself (`enabled` is always false) — it exists only so
/// every callsite resolves to `sometimes` instead of a cached `never`.
struct InterestAnchor;

impl tracing::Subscriber for InterestAnchor {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        false
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn handshake_completes() {
    let provider = intent_providers::find_provider("auggie").unwrap();
    let (conn, _responder, _stderr) = connect_mock(ConnectionHooks::default());

    let result = crate::handshake::handshake(&conn, provider).await.unwrap();
    assert!(result.authenticated, "auggie supports authenticate");
    assert_eq!(
        serde_json::to_value(result.initialize.protocol_version).unwrap(),
        json!(1)
    );
}

#[tokio::test]
async fn structured_notices_are_negotiated_with_and_without_callbacks() {
    use crate::callback_registration::CallbackOffer;
    for offer in [CallbackOffer::Disabled, CallbackOffer::V1] {
        let (conn, responder, _stderr) = connect_mock(ConnectionHooks::default());
        crate::handshake::handshake_with_callbacks(
            std::sync::Arc::new(conn),
            intent_providers::find_provider("codex").unwrap(),
            offer,
        )
        .await
        .unwrap();
        let seen = responder.await.unwrap();
        assert_eq!(
            seen[0]["params"]["clientCapabilities"]["session"]["notices"],
            json!({})
        );
        assert_eq!(seen[0]["params"]["clientCapabilities"]["terminal"], true);
        assert_eq!(
            seen[0]["params"]["clientCapabilities"]["fs"]["readTextFile"],
            true
        );
    }
}

/// Cursor turns on native subagents when `clientCapabilities.subagents` or
/// `clientCapabilities._meta.subagents` is present, and switches its model
/// option to a parameterized picker on `_meta.parameterizedModelPicker`.
/// Neither may be advertised, under any callback/monitoring offer, and the
/// handshake must never send `authenticate` (Cursor's `cursor_login` starts
/// a browser login on a signed-out host).
#[tokio::test]
async fn cursor_initialize_advertises_no_subagents_or_model_picker_and_skips_authenticate() {
    use crate::callback_registration::CallbackOffer;
    use crate::review_monitoring::ReviewMonitoringOffer;
    let cursor = intent_providers::find_provider("cursor").unwrap();
    for (offer, monitoring) in [
        (CallbackOffer::Disabled, ReviewMonitoringOffer::Disabled),
        (CallbackOffer::V1, ReviewMonitoringOffer::Disabled),
        (CallbackOffer::V1, ReviewMonitoringOffer::V1),
    ] {
        let (conn, responder, _stderr) = connect_mock(ConnectionHooks::default());
        let result = crate::handshake::handshake_with_review_monitoring(
            std::sync::Arc::new(conn),
            cursor,
            offer,
            monitoring,
        )
        .await
        .unwrap();
        assert!(!result.ordinary.authenticated);
        drop(result);
        let seen = responder.await.unwrap();
        assert!(
            seen.iter().all(|frame| frame["method"] != "authenticate"),
            "{seen:?}"
        );
        let caps = &seen[0]["params"]["clientCapabilities"];
        assert!(caps.get("subagents").is_none(), "{caps}");
        let meta = caps.get("_meta").cloned().unwrap_or_else(|| json!({}));
        assert!(meta.get("subagents").is_none(), "{meta}");
        assert!(meta.get("parameterizedModelPicker").is_none(), "{meta}");
        let text = caps.to_string();
        assert!(
            !text.contains("subagents") && !text.contains("parameterizedModelPicker"),
            "{text}"
        );
    }
}

#[test]
fn structured_notices_are_consumed_without_becoming_chunks() {
    for severity in ["info", "warning", "error", "_custom"] {
        let note = crate::IncomingNotification {
            method: "session/update".into(),
            params: json!({"sessionId": "notice-session", "update": {
                "sessionUpdate": "notice", "severity": severity,
                "title": "Diagnostic title", "description": "Exact detail\n第二行"
            }}),
        };
        let mapped = crate::session::map_notification(&note).expect("notice must be consumed");
        let crate::session::MappedUpdate::Notice(notice) = mapped else {
            panic!("notice must remain a diagnostic");
        };
        assert_eq!(serde_json::to_value(notice.severity).unwrap(), severity);
        assert_eq!(notice.title, "Diagnostic title");
        assert_eq!(notice.description.as_deref(), Some("Exact detail\n第二行"));
    }
}

#[test]
fn structured_notices_without_description_and_legacy_text_remain_distinct() {
    let mut note = crate::IncomingNotification {
        method: "session/update".into(),
        params: json!({"sessionId": "s", "update": {
            "sessionUpdate": "notice", "severity": "warning", "title": "Warning: exact text\n\n"
        }}),
    };
    let Some(crate::session::MappedUpdate::Notice(notice)) =
        crate::session::map_notification(&note)
    else {
        panic!("notice without optional description must map");
    };
    assert_eq!(notice.description, None);
    note.params["update"] = json!({"sessionUpdate": "agent_message_chunk",
        "content": {"type": "text", "text": notice.title}});
    let Some(crate::session::MappedUpdate::Chunk { text, thought, .. }) =
        crate::session::map_notification(&note)
    else {
        panic!("legacy assistant content must stay text");
    };
    assert_eq!(text.as_deref(), Some("Warning: exact text\n\n"));
    assert!(!thought);
}

#[tokio::test]
async fn unparseable_stdout_line_warns_with_agent_and_length_only() {
    let capture = WarnCapture::default();
    let _guard = capture.set_as_default();
    let (c2a_client, _c2a_agent) = tokio::io::duplex(4096);
    let (mut a2c_agent, a2c_client) = tokio::io::duplex(4096);
    let _conn = Connection::new(
        c2a_client,
        a2c_client,
        None,
        ConnectionHooks {
            agent_id: Some("agent-7".to_string()),
            ..ConnectionHooks::default()
        },
    );

    let line = "this is not json: sensitive transcript text";
    a2c_agent
        .write_all(format!("{line}\n").as_bytes())
        .await
        .unwrap();
    a2c_agent.flush().await.unwrap();
    for _ in 0..200 {
        if !capture.lines().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let lines = capture.lines();
    assert_eq!(lines.len(), 1, "exactly one parse WARN: {lines:?}");
    let rendered = &lines[0];
    assert!(
        rendered.contains("agent=\"agent-7\""),
        "the WARN names the owning agent: {rendered}"
    );
    assert!(
        rendered.contains(&format!("line_len={}", line.len())),
        "the WARN carries the line length: {rendered}"
    );
    assert!(
        !rendered.contains("sensitive transcript text"),
        "the line content never enters the log: {rendered}"
    );
}

#[tokio::test]
async fn concurrent_writes_do_not_interleave() {
    let (conn, responder, _stderr) = connect_mock(ConnectionHooks::default());
    let conn = std::sync::Arc::new(conn);

    // Large params (> PIPE_BUF) fired concurrently must each arrive as one
    // intact line — the responder's parse asserts this.
    let big = "x".repeat(16 * 1024);
    let mut handles = Vec::new();
    for i in 0..24 {
        let conn = std::sync::Arc::clone(&conn);
        let big = big.clone();
        handles.push(tokio::spawn(async move {
            conn.request("session/ping", json!({ "i": i, "blob": big }))
                .await
        }));
    }
    for handle in handles {
        handle.await.unwrap().expect("each request resolves");
    }

    // Drop the connection to close the agent's read side, then collect frames.
    drop(conn);
    let seen = responder.await.unwrap();
    assert_eq!(seen.len(), 24, "every request line was received intact");
}

#[tokio::test]
async fn routes_requests_and_notifications() {
    let (req_tx, mut req_rx) = mpsc::unbounded_channel();
    let (note_tx, mut note_rx) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        requests: Some(req_tx),
        notifications: Some(note_tx),
        workers: None,
        auth_error_patterns: Vec::new(),
        stderr_log_dir: None,
        agent_id: None,
    };

    let (c2a_client, _c2a_agent) = tokio::io::duplex(4096);
    let (mut a2c_agent, a2c_client) = tokio::io::duplex(4096);
    let conn = Connection::new(c2a_client, a2c_client, None, hooks);

    // Agent → client request, then a notification.
    a2c_agent
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"p1\",\"method\":\"fs/read_text_file\",\"params\":{\"path\":\"/x\"}}\n")
        .await
        .unwrap();
    a2c_agent
        .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{\"k\":1}}\n")
        .await
        .unwrap();
    a2c_agent.flush().await.unwrap();

    let req = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        req_rx.recv(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(req.method, "fs/read_text_file");
    assert_eq!(req.id, json!("p1"));

    let note = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        note_rx.recv(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(note.method, "session/update");
    let _ = conn;
}

/// monorepo#764: `is_alive()` is true on a fresh connection and flips to
/// false once the writer task dies on a broken pipe (the child side of stdin
/// dropped) — the writer's exit drops its receiver, closing the channel.
#[tokio::test]
async fn is_alive_flips_after_writer_hits_closed_stdin() {
    let (c2a_client, c2a_agent) = tokio::io::duplex(4096);
    let (_a2c_agent, a2c_client) = tokio::io::duplex(4096);
    let conn = Connection::new(c2a_client, a2c_client, None, ConnectionHooks::default());
    assert!(conn.is_alive(), "fresh connection reports alive");

    // Drop the child end of stdin, then attempt a send: the enqueue succeeds
    // (channel still open) but the writer's flush hits the broken pipe and
    // the task exits, dropping `writer_rx`.
    drop(c2a_agent);
    let _ = conn.notify("session/ping", json!({})).await;
    let mut alive = true;
    for _ in 0..200 {
        alive = conn.is_alive();
        if !alive {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!alive, "writer task exit closes the channel → not alive");
}

/// Dropping an in-flight request future removes its pending-map entry (the
/// transport's cancel-safety drop guard): abandoning a `session/prompt` on
/// idle timeout must not leak the correlation entry until stdout closes.
#[tokio::test]
async fn dropped_request_future_cleans_pending_map_entry() {
    // An "agent" that never responds: keep both remote ends alive so the
    // request stays pending until the caller drops the future.
    let (c2a_client, _c2a_agent) = tokio::io::duplex(4096);
    let (_a2c_agent, a2c_client) = tokio::io::duplex(4096);
    let conn = Connection::new(c2a_client, a2c_client, None, ConnectionHooks::default());

    let mut fut =
        Box::pin(conn.request_timeout("session/prompt", json!({}), Duration::from_secs(60)));
    // Drive the future far enough to write the request and insert the entry.
    tokio::select! {
        _ = &mut fut => panic!("request must still be pending"),
        () = tokio::time::sleep(Duration::from_millis(50)) => {}
    }
    assert_eq!(conn.pending_len(), 1, "in-flight request is correlated");
    drop(fut);
    assert_eq!(
        conn.pending_len(),
        0,
        "dropping the future removes the entry"
    );
}

#[tokio::test]
async fn stderr_captured_and_auth_flagged() {
    let hooks = ConnectionHooks {
        auth_error_patterns: vec!["authentication required".to_string()],
        ..ConnectionHooks::default()
    };
    let (conn, _responder, mut stderr_w) = connect_mock(hooks);

    stderr_w.write_all(b"loading model\n").await.unwrap();
    stderr_w
        .write_all(b"error: Authentication Required: run auggie login\n")
        .await
        .unwrap();
    stderr_w.flush().await.unwrap();

    // Poll briefly for the stderr task to drain.
    let mut captured = Vec::new();
    for _ in 0..50 {
        captured = conn.recent_stderr();
        if conn.auth_error_detected() && captured.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(conn.auth_error_detected(), "auth pattern matched on stderr");
    assert_eq!(captured.len(), 2);
    assert!(captured[1].contains("auggie login"));
}

/// STAB-53: with `stderr_log_dir` set, every stderr line a (real, exiting)
/// child emits lands in `<dir>/<YYYY-MM-DD>.log`.
#[cfg(unix)]
#[tokio::test]
async fn stderr_capture_written_to_daily_log_file() {
    // STAB-56: the capture dir and daily log file are created owner-only.
    use crate::spawn::{spawn_provider, SpawnOptions};
    use std::os::unix::fs::PermissionsExt;

    let tmp = test_temp_dir("intent-acp-stderr-");
    let dir = tmp.path().join("logs");

    let base = *intent_providers::find_provider("auggie").unwrap();
    let provider = intent_providers::ProviderConfig {
        command: "sh",
        base_args: &[
            "-c",
            "echo 'boom: child crashed' >&2; echo 'second line' >&2",
        ],
        model_flag: None,
        rules_flag: None,
        mcp_config_flag: None,
        quiet_flag: None,
        supports_mcp_config: false,
        supports_rules_file: false,
        ..base
    };

    let opts = SpawnOptions::new(&provider);
    let hooks = ConnectionHooks {
        stderr_log_dir: Some(dir.clone()),
        ..ConnectionHooks::default()
    };
    let mut agent = spawn_provider(&opts, hooks).expect("spawn sh child");

    // Concatenate every daily file in the capture dir rather than assuming
    // today's name: the writer rotates by UTC date, so a rollover between
    // emit and read must not flake the test.
    let mut content = String::new();
    for _ in 0..100 {
        content.clear();
        if let Ok(mut entries) = tokio::fs::read_dir(&dir).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                if let Ok(c) = tokio::fs::read_to_string(entry.path()).await {
                    content.push_str(&c);
                }
            }
        }
        if content.contains("second line") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        content.contains("boom: child crashed"),
        "first stderr line captured; got: {content:?}"
    );
    assert!(
        content.contains("second line"),
        "second stderr line captured; got: {content:?}"
    );

    let dir_mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
    assert_eq!(dir_mode, 0o700, "capture dir must be owner-only");
    let mut entries = tokio::fs::read_dir(&dir).await.unwrap();
    let mut checked = 0;
    while let Some(entry) = entries.next_entry().await.unwrap() {
        let mode = entry.metadata().await.unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode,
            0o600,
            "log file {} must be owner-only",
            entry.path().display()
        );
        checked += 1;
    }
    assert!(checked > 0, "at least one daily log file was checked");

    agent.kill().await.ok();
}

/// intent-hq/intent#4971: a bare provider command that is not on `PATH`
/// (nothing resolved a provider binary, no npx fallback) fails with the typed
/// [`AcpError::ProviderNotFound`] naming the bare-command tier — not an
/// unclassified `Spawn("…: No such file or directory")`.
#[cfg(unix)]
#[tokio::test]
async fn spawn_provider_classifies_missing_bare_command() {
    use crate::spawn::{spawn_provider, LaunchMode, SpawnOptions};
    use crate::AcpError;

    let base = *intent_providers::find_provider("auggie").unwrap();
    let provider = intent_providers::ProviderConfig {
        command: "intentd-no-such-provider-command-4971",
        base_args: &[],
        ..base
    };
    let opts = SpawnOptions::new(&provider);
    assert_eq!(opts.launch_target().0, LaunchMode::BareCommand);
    let err = spawn_provider(&opts, ConnectionHooks::default())
        .err()
        .expect("missing bare command must fail to spawn");
    assert!(
        matches!(
            &err,
            AcpError::ProviderNotFound { command, launch: LaunchMode::BareCommand }
                if command == "intentd-no-such-provider-command-4971"
        ),
        "expected ProviderNotFound(BareCommand), got {err:?}"
    );
    let rendered = err.to_string();
    assert!(rendered.contains("bare command"), "{rendered}");
    assert!(rendered.contains("providers.paths"), "{rendered}");
}

/// The resolved-binary tier is classified separately: an override / discovered
/// path that no longer exists reports `ResolvedBinary`, not the bare command.
#[cfg(unix)]
#[tokio::test]
async fn spawn_provider_classifies_missing_resolved_binary() {
    use crate::spawn::{spawn_provider, LaunchMode, SpawnOptions};
    use crate::AcpError;

    let tmp = test_temp_dir("intent-acp-missing-bin-");
    let missing = tmp.path().join("vanished-acp");
    let provider = *intent_providers::find_provider("auggie").unwrap();
    let mut opts = SpawnOptions::new(&provider);
    opts.provider_binary = Some(&missing);
    assert_eq!(opts.launch_target().0, LaunchMode::ResolvedBinary);
    let err = spawn_provider(&opts, ConnectionHooks::default())
        .err()
        .expect("missing resolved binary must fail to spawn");
    assert!(
        matches!(
            &err,
            AcpError::ProviderNotFound { command, launch: LaunchMode::ResolvedBinary }
                if *command == missing.display().to_string()
        ),
        "expected ProviderNotFound(ResolvedBinary), got {err:?}"
    );
    assert!(!err.to_string().contains("bare command"), "{err}");
}

/// `ENOENT` from a missing working directory is not a missing provider: the
/// program exists, so the error stays `Spawn` and names the directory.
#[cfg(unix)]
#[tokio::test]
async fn spawn_provider_keeps_missing_cwd_enoent_as_spawn() {
    use crate::spawn::{spawn_provider, LaunchMode, SpawnOptions};
    use crate::AcpError;

    let tmp = test_temp_dir("intent-acp-missing-cwd-");
    let gone = tmp.path().join("deleted-workspace");
    let sh = std::path::Path::new("/bin/sh");
    let provider = *intent_providers::find_provider("auggie").unwrap();
    let mut opts = SpawnOptions::new(&provider);
    opts.provider_binary = Some(sh);
    opts.cwd = Some(&gone);
    assert_eq!(opts.launch_target().0, LaunchMode::ResolvedBinary);
    let err = spawn_provider(&opts, ConnectionHooks::default())
        .err()
        .expect("missing cwd must fail to spawn");
    match &err {
        AcpError::Spawn(msg) => {
            assert!(msg.contains("working directory"), "{msg}");
            assert!(msg.contains(&gone.display().to_string()), "{msg}");
        }
        other => panic!("expected Spawn for a missing cwd, got {other:?}"),
    }
}

/// `ENOENT` from an executable whose shebang interpreter is missing is not a
/// missing provider either — the program itself exists.
#[cfg(unix)]
#[tokio::test]
async fn spawn_provider_keeps_missing_interpreter_enoent_as_spawn() {
    use crate::spawn::{spawn_provider, LaunchMode, SpawnOptions};
    use crate::AcpError;
    use std::os::unix::fs::PermissionsExt;

    let tmp = test_temp_dir("intent-acp-missing-interp-");
    let script = tmp.path().join("acp-with-missing-interpreter");
    std::fs::write(&script, "#!/nonexistent/intentd-4971-interpreter\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let provider = *intent_providers::find_provider("auggie").unwrap();
    let mut opts = SpawnOptions::new(&provider);
    opts.provider_binary = Some(&script);
    assert_eq!(opts.launch_target().0, LaunchMode::ResolvedBinary);
    let err = spawn_provider(&opts, ConnectionHooks::default())
        .err()
        .expect("missing interpreter must fail to spawn");
    match &err {
        AcpError::Spawn(msg) => assert!(msg.contains("the program exists"), "{msg}"),
        other => panic!("expected Spawn for a missing interpreter, got {other:?}"),
    }
}

/// A bare command given as a relative path (`./x`) is resolved against the
/// child's working directory, not the daemon's: when it exists there and fails
/// with `ENOENT` for another reason (missing shebang interpreter) it is not
/// `ProviderNotFound`.
#[cfg(unix)]
#[tokio::test]
async fn spawn_provider_relative_bare_command_present_in_cwd_is_not_provider_not_found() {
    use crate::spawn::{spawn_provider, LaunchMode, SpawnOptions};
    use crate::AcpError;
    use std::os::unix::fs::PermissionsExt;

    let tmp = test_temp_dir("intent-acp-bare-relative-");
    let script = tmp.path().join("intentd-4971-bare-present");
    std::fs::write(&script, "#!/nonexistent/intentd-4971-interpreter\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let provider = *intent_providers::find_provider("auggie").unwrap();
    let provider = intent_providers::ProviderConfig {
        command: "./intentd-4971-bare-present",
        base_args: &[],
        ..provider
    };
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(tmp.path());
    assert_eq!(opts.launch_target().0, LaunchMode::BareCommand);
    let err = spawn_provider(&opts, ConnectionHooks::default())
        .err()
        .expect("missing interpreter must fail to spawn");
    match &err {
        AcpError::Spawn(msg) => assert!(msg.contains("the program exists"), "{msg}"),
        other => panic!("expected Spawn for a present relative bare command, got {other:?}"),
    }
}

/// A workspace fixture that reproduces the intent-hq/intent#5738 failure
/// mode: a pnpm/Bun workspace whose `package.json` uses `catalog:`
/// specifiers. npm run from inside it rejects the manifest
/// (`EUNSUPPORTEDPROTOCOL`) before any `npx -y <adapter>` install can start.
/// The directory name carries a space so the ACP cwd path shape is exercised.
#[cfg(unix)]
fn catalog_workspace(tmp: &std::path::Path) -> std::path::PathBuf {
    let workspace = tmp.join("bun workspace");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::write(
        workspace.join("package.json"),
        r#"{"name":"catalog-workspace","private":true,"dependencies":{"zod":"catalog:"}}"#,
    )
    .unwrap();
    std::fs::write(
        workspace.join("pnpm-workspace.yaml"),
        "packages:\n  - packages/*\ncatalog:\n  zod: ^3.23.0\n",
    )
    .unwrap();
    workspace
}

/// The fake `npx` script body; `__REPORT__` is the report path. It behaves
/// like npm's project-root discovery (`@npmcli/config` `loadLocalPrefix`):
/// writes its cwd and the cwd's entries to the report (atomically, via
/// rename), walks up from the cwd to the nearest `package.json`, and — unless
/// `--workspaces=false` / `--no-workspaces` is on the command line — keeps
/// walking and adopts an ancestor manifest declaring `workspaces` as the
/// project root instead (real npm adopts it only when a glob matches the cwd;
/// the fake treats any `workspaces` field as matching). It then fails like npm
/// when that root's manifest uses `catalog:` (`EUNSUPPORTEDPROTOCOL`) or its
/// `.npmrc` names a `script-shell` that does not exist (`ENOENT`, exit 254).
/// Exits 0 otherwise; never downloads anything. The duplicate-workspace-name
/// rejection is left to the real-npx regression.
#[cfg(unix)]
const FAKE_NPX_SCRIPT: &str = r#"#!/bin/sh
{ printf '%s\n' "$PWD"; ls -A; } > '__REPORT__.tmp' && mv '__REPORT__.tmp' '__REPORT__'
no_ws=0
for a in "$@"; do
  case "$a" in
    --) break ;;
    --workspaces=false|--no-workspaces) no_ws=1 ;;
    -*) ;;
    *) break ;;
  esac
done
root=""
d="$PWD"
while :; do
  if [ -e "$d/package.json" ]; then
    if [ -z "$root" ]; then
      root="$d"
      [ "$no_ws" = 1 ] && break
    elif grep -q '"workspaces"' "$d/package.json"; then
      root="$d"
      break
    fi
  fi
  [ "$d" = / ] && break
  d=$(dirname "$d")
done
if [ -n "$root" ]; then
  if grep -q 'catalog:' "$root/package.json"; then
    echo 'npm error code EUNSUPPORTEDPROTOCOL' >&2
    echo 'npm error Unsupported URL Type "catalog:": catalog:' >&2
    exit 1
  fi
  shell=$(sed -n 's/^script-shell=//p' "$root/.npmrc" 2>/dev/null)
  if [ -n "$shell" ] && [ ! -x "$shell" ]; then
    echo 'npm error code ENOENT' >&2
    echo "npm error enoent spawn $shell ENOENT" >&2
    exit 254
  fi
fi
exit 0
"#;

/// Write [`FAKE_NPX_SCRIPT`] as an executable `npx` into `dir`.
#[cfg(unix)]
fn write_fake_npx(dir: &std::path::Path, report: &std::path::Path) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let npx = dir.join("npx");
    std::fs::write(
        &npx,
        FAKE_NPX_SCRIPT.replace("__REPORT__", &report.display().to_string()),
    )
    .unwrap();
    std::fs::set_permissions(&npx, std::fs::Permissions::from_mode(0o755)).unwrap();
    npx
}

/// Poll `report` until the fake npx has renamed it into place: the cwd it
/// ran in and the names of that directory's entries.
#[cfg(unix)]
async fn read_npx_report(report: &std::path::Path) -> (std::path::PathBuf, Vec<String>) {
    for _ in 0..200 {
        if let Ok(s) = tokio::fs::read_to_string(report).await {
            let mut lines = s.lines();
            if let Some(cwd) = lines.next() {
                let entries = lines.map(str::to_owned).collect();
                return (std::path::PathBuf::from(cwd), entries);
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("fake npx never reported its cwd to {}", report.display());
}

/// The launch dir holds exactly the private sentinel `package.json` that makes
/// it npm's nearest project root, and Intent's npm-env preload. (The sentinel alone does
/// not stop npm consulting an ancestor: `--workspaces=false` on the argv does
/// — see `spawn_provider_real_npx_*`.)
#[cfg(unix)]
fn assert_neutral_launch_dir(npx_cwd: &std::path::Path, entries: &[String]) {
    assert_eq!(
        entries,
        [crate::spawn::NPX_ENV_PRELOAD_FILE, "package.json"],
        "npx launch dir {} must hold only the sentinel manifest and the preload",
        npx_cwd.display()
    );
    let sentinel: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(npx_cwd.join("package.json")).unwrap())
            .expect("sentinel package.json is JSON");
    assert_eq!(sentinel["private"], serde_json::json!(true), "{sentinel}");
    assert!(
        sentinel.get("dependencies").is_none() && sentinel.get("workspaces").is_none(),
        "sentinel must not declare dependencies or workspaces: {sentinel}"
    );
}

/// intent-hq/intent#5738: an npx launch runs npx in a neutral directory —
/// never the workspace — so a `catalog:` workspace cannot break adapter
/// startup. `opts.cwd` (the ACP session cwd the agent manager passes to
/// `session/new` separately) is left untouched.
#[cfg(unix)]
#[tokio::test]
async fn spawn_provider_runs_npx_launch_in_a_neutral_dir() {
    use crate::spawn::{spawn_provider, LaunchMode, SpawnOptions};

    let tmp = test_temp_dir("intent-acp-npx-isolation-");
    let workspace = catalog_workspace(tmp.path());
    let report = tmp.path().join("npx-report");
    let npx = write_fake_npx(tmp.path(), &report);

    let provider = *intent_providers::find_provider("claude-code").unwrap();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&workspace);
    opts.npx_fallback_binary = Some(&npx);
    opts.npx_fallback_package = provider.npx_only_package;
    assert_eq!(opts.launch_target().0, LaunchMode::NpxFallback);

    let mut agent = spawn_provider(&opts, ConnectionHooks::default()).expect("spawn fake npx");
    let (npx_cwd, entries) = read_npx_report(&report).await;
    let status = agent.child_mut().wait().await.expect("wait fake npx");
    assert!(
        status.success(),
        "npx must not see the workspace package.json (exit {status:?})"
    );
    assert_ne!(npx_cwd, workspace, "npx ran inside the workspace");
    assert!(
        !npx_cwd.starts_with(&workspace),
        "npx cwd {} is under the workspace",
        npx_cwd.display()
    );
    assert_neutral_launch_dir(&npx_cwd, &entries);
    assert_eq!(
        opts.cwd,
        Some(workspace.as_path()),
        "ACP session cwd untouched"
    );
    agent.kill().await.ok();
}

/// Seed `ancestor` (an ancestor of the npx launch root at
/// `ancestor/.intent/agent-configs`) with the verifier's intent-hq/intent#5738
/// fixture: a `catalog:` manifest whose `workspaces` glob matches every launch
/// dir, plus a `.npmrc` whose `script-shell` does not exist. npm that adopts
/// this root dies with `ENOENT` before the adapter starts; two live launch
/// dirs under it are rejected as duplicate workspace names.
#[cfg(unix)]
fn seed_matching_workspace_ancestor(ancestor: &std::path::Path) -> std::path::PathBuf {
    let launch_root = ancestor.join(".intent").join("agent-configs");
    std::fs::create_dir_all(&launch_root).unwrap();
    std::fs::write(
        ancestor.join("package.json"),
        r#"{"name":"catalog-parent","private":true,"workspaces":[".intent/agent-configs/*"],"dependencies":{"zod":"catalog:"}}"#,
    )
    .unwrap();
    std::fs::write(
        ancestor.join(".npmrc"),
        "script-shell=/intentd-test-nonexistent-shell\nregistry=http://127.0.0.1:9/\n",
    )
    .unwrap();
    launch_root
}

/// intent-hq/intent#5738: npm picks its project root by walking UP from the
/// cwd; the nearest `package.json` is only its first candidate — it keeps
/// walking and adopts an ancestor whose `workspaces` glob matches the cwd
/// (`@npmcli/config` `loadLocalPrefix`) unless workspaces are disabled on the
/// command line. An ancestor of `npx_launch_root` (here a `$HOME` above
/// `.intent/agent-configs`) carrying such a manifest and a broken `.npmrc`
/// must not reach the launch, sentinel or not.
#[cfg(unix)]
#[tokio::test]
async fn spawn_provider_npx_launch_is_isolated_from_the_launch_roots_ancestors() {
    use crate::spawn::{spawn_provider, SpawnOptions};

    let tmp = test_temp_dir("intent-acp-npx-ancestor-");
    let workspace = tmp.path().join("plain workspace");
    std::fs::create_dir(&workspace).unwrap();
    let home = tmp.path().join("home");
    std::fs::create_dir(&home).unwrap();
    let linked_home = tmp.path().join("linked-home");
    // Exercise the macOS /var -> /private/var path mismatch on Linux too.
    std::os::unix::fs::symlink(&home, &linked_home).unwrap();
    let launch_root = seed_matching_workspace_ancestor(&linked_home);
    let report = tmp.path().join("npx-report");
    let npx = write_fake_npx(tmp.path(), &report);

    let provider = *intent_providers::find_provider("claude-code").unwrap();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&workspace);
    opts.npx_launch_root = Some(&launch_root);
    opts.npx_fallback_binary = Some(&npx);
    opts.npx_fallback_package = provider.npx_only_package;
    assert!(opts.via_npx());

    let mut agent = spawn_provider(&opts, ConnectionHooks::default()).expect("spawn fake npx");
    let (npx_cwd, entries) = read_npx_report(&report).await;
    let status = agent.child_mut().wait().await.expect("wait fake npx");
    assert!(
        npx_cwd.starts_with(intent_core::canonicalize(&launch_root).unwrap()),
        "npx cwd {} is not under the launch root {}",
        npx_cwd.display(),
        launch_root.display()
    );
    assert!(
        status.success(),
        "npx must not adopt the launch root's ancestor workspace manifest (exit {status:?})"
    );
    assert_neutral_launch_dir(&npx_cwd, &entries);
    agent.kill().await.ok();
}

/// The installed real `npx`, or `None` (the test skips) when there is none.
#[cfg(unix)]
fn real_npx(test: &str) -> Option<std::path::PathBuf> {
    let npx = intent_providers::resolve_on_path("npx");
    if npx.is_none() {
        eprintln!("skipping {test}: npx not on PATH");
    }
    npx
}

/// A local, dependency-less npm package whose `bin` records `process.cwd()`
/// into the file named by `$ADAPTER_REPORT` — what `npx -y <this path>`
/// resolves offline, standing in for the pinned adapter.
#[cfg(unix)]
fn local_adapter_package(dir: &std::path::Path) -> std::path::PathBuf {
    let adapter = dir.join("adapter");
    std::fs::create_dir_all(&adapter).unwrap();
    std::fs::write(
        adapter.join("package.json"),
        r#"{"name":"intentd-test-adapter","version":"1.0.0","bin":{"intentd-test-adapter":"cli.js"}}"#,
    )
    .unwrap();
    std::fs::write(
        adapter.join("cli.js"),
        "#!/usr/bin/env node\nrequire('fs').writeFileSync(process.env.ADAPTER_REPORT, 'ADAPTER_STARTED ' + process.cwd() + '\\n');\n",
    )
    .unwrap();
    adapter
}

/// intent-hq/intent#5738 — the verifier's reproduction against the REAL npm
/// CLI (fake npx scripts only approximate `@npmcli/config`): under an
/// ancestor whose `workspaces` glob matches the launch dirs and whose `.npmrc`
/// sets a nonexistent `script-shell`, `npx -y <adapter>` must still start the
/// adapter (a) from one launch dir — without the workspaces flag npm adopts the
/// ancestor, loads its `.npmrc` and dies with `ENOENT` (exit 254) — and (b)
/// from a second launch dir while the first still exists — without the flag
/// npm rejects the two same-named sentinels as duplicate workspaces (exit 1).
/// Offline, with private user/global npmrc and cache; skips without `npx`.
#[cfg(unix)]
#[tokio::test]
async fn spawn_provider_real_npx_ignores_matching_ancestor_workspaces_and_sibling_launch_dirs() {
    use crate::spawn::{spawn_provider, SpawnOptions};

    let Some(npx) = real_npx("real-npx ancestor workspaces regression") else {
        return;
    };
    let tmp = test_temp_dir("intent-acp-npx-real-");
    let workspace = tmp.path().join("plain workspace");
    std::fs::create_dir(&workspace).unwrap();
    let home = tmp.path().join("clean-home");
    std::fs::create_dir(&home).unwrap();
    std::fs::write(home.join("user.npmrc"), "").unwrap();
    std::fs::write(home.join("global.npmrc"), "").unwrap();
    let launch_root = seed_matching_workspace_ancestor(&tmp.path().join("parent"));
    let adapter = local_adapter_package(tmp.path());
    // `npx_fallback_package` is the `&'static` pinned package spec in production.
    let adapter_spec: &'static str =
        Box::leak(adapter.to_str().unwrap().to_owned().into_boxed_str());

    let provider = *intent_providers::find_provider("claude-code").unwrap();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&workspace);
    opts.npx_launch_root = Some(&launch_root);
    opts.npx_fallback_binary = Some(&npx);
    opts.npx_fallback_package = Some(adapter_spec);
    for (k, v) in [
        ("HOME", home.to_str().unwrap()),
        (
            "npm_config_userconfig",
            home.join("user.npmrc").to_str().unwrap(),
        ),
        (
            "npm_config_globalconfig",
            home.join("global.npmrc").to_str().unwrap(),
        ),
        (
            "npm_config_cache",
            tmp.path().join("npm-cache").to_str().unwrap(),
        ),
        ("npm_config_offline", "true"),
        ("npm_config_update_notifier", "false"),
        ("npm_config_loglevel", "error"),
        ("DD_TRACE_ENABLED", "false"),
    ] {
        opts.extra_env.insert(k.to_string(), v.to_string());
    }
    assert!(opts.via_npx());

    let mut launched = Vec::new();
    let mut alive = Vec::new();
    for label in ["first", "second"] {
        let report = tmp.path().join(format!("adapter-report-{label}"));
        opts.extra_env.insert(
            "ADAPTER_REPORT".to_string(),
            report.to_str().unwrap().to_string(),
        );
        // The previous launch dir is still alive (`alive`), so npm now sees two
        // same-named sentinels under the matching glob.
        let mut agent = spawn_provider(&opts, ConnectionHooks::default()).expect("spawn real npx");
        let status = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(120)),
            agent.child_mut().wait(),
        )
        .await
        .unwrap_or_else(|_| panic!("{label} real npx launch did not exit"))
        .expect("wait real npx");
        assert!(
            status.success(),
            "{label} launch: real npx must start the adapter despite the matching ancestor \
             workspaces glob / broken .npmrc (exit {status:?}; 254 = ancestor .npmrc \
             script-shell adopted, 1 = duplicate workspace names)"
        );
        let started = std::fs::read_to_string(&report)
            .unwrap_or_else(|e| panic!("{label} launch: adapter never started ({e})"));
        let cwd = std::path::PathBuf::from(
            started
                .trim()
                .strip_prefix("ADAPTER_STARTED ")
                .unwrap_or_else(|| panic!("{label} launch: unexpected report {started:?}")),
        );
        assert!(
            cwd.starts_with(intent_core::canonicalize(&launch_root).unwrap()),
            "{label} launch: adapter cwd {} is not under the launch root {}",
            cwd.display(),
            launch_root.display()
        );
        launched.push(cwd);
        alive.push(agent);
    }
    assert_ne!(launched[0], launched[1], "each launch gets its own dir");
    for mut agent in alive {
        agent.kill().await.ok();
    }
}

/// Seed `root` as a VALID npm workspace root — `workspaces: ["packages/*"]`
/// with a `packages/some-workspace` member — and return an npx launch root
/// beneath it (`root/.intent/agent-configs`, outside the glob). This is where
/// a daemon whose environment carries `npm_config_workspace=some-workspace`
/// (a shell exported it, or an `npm run` script launched the daemon) would
/// otherwise have bootstrapped npx successfully before intent-hq/intent#5738.
#[cfg(unix)]
fn seed_valid_workspace_root(root: &std::path::Path) -> std::path::PathBuf {
    let member = root.join("packages").join("some-workspace");
    std::fs::create_dir_all(&member).unwrap();
    std::fs::write(
        root.join("package.json"),
        r#"{"name":"root","private":true,"workspaces":["packages/*"]}"#,
    )
    .unwrap();
    std::fs::write(
        member.join("package.json"),
        r#"{"name":"some-workspace","version":"1.0.0"}"#,
    )
    .unwrap();
    let launch_root = root.join(".intent").join("agent-configs");
    std::fs::create_dir_all(&launch_root).unwrap();
    launch_root
}

/// intent-hq/intent#5738 (regression of the `--workspaces=false` fix against
/// the REAL npm CLI): npm reads `npm_config_workspace` — in any letter case —
/// from the environment, and a selector next to `--workspaces=false` is fatal
/// (`Cannot use --no-workspaces and --workspace at the same time`, exit 1)
/// before the adapter starts. The managed bootstrap must remove every
/// inherited selector after all env merges (here they arrive through
/// `extra_env`, the last merge) while passing unrelated npm settings — the
/// private npmrc / cache / offline configuration this test itself relies on —
/// through. Offline; skips without `npx`.
#[cfg(unix)]
#[tokio::test]
async fn spawn_provider_real_npx_ignores_inherited_npm_workspace_selectors() {
    use crate::spawn::{spawn_provider, SpawnOptions};

    let Some(npx) = real_npx("real-npx inherited workspace selector regression") else {
        return;
    };
    let tmp = test_temp_dir("intent-acp-npx-real-selector-");
    let workspace = tmp.path().join("plain workspace");
    std::fs::create_dir(&workspace).unwrap();
    let home = tmp.path().join("clean-home");
    std::fs::create_dir(&home).unwrap();
    std::fs::write(home.join("user.npmrc"), "").unwrap();
    std::fs::write(home.join("global.npmrc"), "").unwrap();
    let launch_root = seed_valid_workspace_root(&tmp.path().join("valid-workspace"));
    let adapter = local_adapter_package(tmp.path());
    let adapter_spec: &'static str =
        Box::leak(adapter.to_str().unwrap().to_owned().into_boxed_str());
    let report = tmp.path().join("adapter-report");

    let provider = *intent_providers::find_provider("claude-code").unwrap();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&workspace);
    opts.npx_launch_root = Some(&launch_root);
    opts.npx_fallback_binary = Some(&npx);
    opts.npx_fallback_package = Some(adapter_spec);
    for (k, v) in [
        ("HOME", home.to_str().unwrap()),
        (
            "npm_config_userconfig",
            home.join("user.npmrc").to_str().unwrap(),
        ),
        (
            "npm_config_globalconfig",
            home.join("global.npmrc").to_str().unwrap(),
        ),
        (
            "npm_config_cache",
            tmp.path().join("npm-cache").to_str().unwrap(),
        ),
        ("npm_config_offline", "true"),
        ("npm_config_update_notifier", "false"),
        ("npm_config_loglevel", "error"),
        ("DD_TRACE_ENABLED", "false"),
        ("ADAPTER_REPORT", report.to_str().unwrap()),
        // The inherited selectors under test, in both spellings npm accepts.
        ("npm_config_workspace", "some-workspace"),
        ("NPM_CONFIG_WORKSPACE", "some-workspace"),
    ] {
        opts.extra_env.insert(k.to_string(), v.to_string());
    }
    assert!(opts.via_npx());

    let mut agent = spawn_provider(&opts, ConnectionHooks::default()).expect("spawn real npx");
    let status = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(120)),
        agent.child_mut().wait(),
    )
    .await
    .expect("real npx launch did not exit")
    .expect("wait real npx");
    assert!(
        status.success(),
        "real npx must start the adapter despite an inherited npm_config_workspace selector \
         (exit {status:?}; 1 = `Cannot use --no-workspaces and --workspace at the same time`)"
    );
    let started =
        std::fs::read_to_string(&report).unwrap_or_else(|e| panic!("adapter never started ({e})"));
    let cwd = std::path::PathBuf::from(
        started
            .trim()
            .strip_prefix("ADAPTER_STARTED ")
            .unwrap_or_else(|| panic!("unexpected report {started:?}")),
    );
    assert!(
        cwd.starts_with(intent_core::canonicalize(&launch_root).unwrap()),
        "adapter cwd {} is not under the launch root {}",
        cwd.display(),
        launch_root.display()
    );
    agent.kill().await.ok();
}

/// intent-hq/intent#5738 (spawn classification): the process cwd of an npx
/// launch is the neutral dir, so a workspace directory that no longer exists
/// neither fails the spawn nor is reported as the missing working directory.
#[cfg(unix)]
#[tokio::test]
async fn spawn_provider_npx_launch_does_not_depend_on_the_workspace_existing() {
    use crate::spawn::{spawn_provider, SpawnOptions};

    let tmp = test_temp_dir("intent-acp-npx-gone-ws-");
    let gone = tmp.path().join("deleted workspace");
    let report = tmp.path().join("npx-report");
    let npx = write_fake_npx(tmp.path(), &report);

    let provider = *intent_providers::find_provider("codex").unwrap();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&gone);
    opts.npx_fallback_binary = Some(&npx);
    opts.npx_fallback_package = provider.npx_only_package;
    assert!(opts.via_npx());

    let mut agent = spawn_provider(&opts, ConnectionHooks::default())
        .expect("npx launch must not require the workspace directory");
    let (npx_cwd, _) = read_npx_report(&report).await;
    assert_ne!(npx_cwd, gone);
    agent.kill().await.ok();
}

/// The bare-command `PATH` search of `classify_not_found` walks the child's
/// enhanced `PATH`: a command present there (`sh`) is "program exists" and a
/// name absent from every directory is `ProviderNotFound`.
#[cfg(unix)]
#[test]
fn classify_not_found_searches_the_child_path_for_bare_commands() {
    use crate::spawn::{classify_not_found, LaunchMode, SpawnOptions};
    use crate::AcpError;

    let enoent = std::io::Error::from(std::io::ErrorKind::NotFound);
    let base = *intent_providers::find_provider("auggie").unwrap();

    let present = intent_providers::ProviderConfig {
        command: "sh",
        ..base
    };
    let opts = SpawnOptions::new(&present);
    let (launch, target) = opts.launch_target();
    assert_eq!(launch, LaunchMode::BareCommand);
    let err = classify_not_found(&opts, launch, target, "sh", opts.cwd, &enoent);
    match &err {
        AcpError::Spawn(msg) => assert!(msg.contains("the program exists"), "{msg}"),
        other => panic!("expected Spawn for a bare command on PATH, got {other:?}"),
    }

    let absent = intent_providers::ProviderConfig {
        command: "intentd-no-such-provider-command-4971",
        ..base
    };
    let opts = SpawnOptions::new(&absent);
    let (launch, target) = opts.launch_target();
    let err = classify_not_found(
        &opts,
        launch,
        target,
        "intentd-no-such-provider-command-4971",
        opts.cwd,
        &enoent,
    );
    assert!(
        matches!(
            err,
            AcpError::ProviderNotFound {
                launch: LaunchMode::BareCommand,
                ..
            }
        ),
        "{err:?}"
    );
}

/// A relative `PATH` entry (`bin`) is resolved by the exec against the
/// child's working directory, not the daemon's: a child-local `bin/<cmd>` that
/// exists but fails with `ENOENT` (missing shebang interpreter) is "program
/// exists", not `ProviderNotFound` — and is `ProviderNotFound` once no `cwd`
/// makes that entry resolve there.
#[cfg(unix)]
#[test]
fn classify_not_found_resolves_relative_path_entries_against_child_cwd() {
    use crate::spawn::{classify_not_found_with_path, LaunchMode, SpawnOptions};
    use crate::AcpError;
    use std::os::unix::fs::PermissionsExt;

    let tmp = test_temp_dir("intent-acp-relative-path-entry-");
    let bin = tmp.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let script = bin.join("intentd-4971-child-local");
    std::fs::write(&script, "#!/nonexistent/intentd-4971-interpreter\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let enoent = std::io::Error::from(std::io::ErrorKind::NotFound);
    let base = *intent_providers::find_provider("auggie").unwrap();
    let provider = intent_providers::ProviderConfig {
        command: "intentd-4971-child-local",
        ..base
    };
    let child_path = std::ffi::OsStr::new("bin");

    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(tmp.path());
    let (launch, target) = opts.launch_target();
    assert_eq!(launch, LaunchMode::BareCommand);
    let err = classify_not_found_with_path(
        launch,
        target,
        "intentd-4971-child-local",
        opts.cwd,
        &enoent,
        child_path,
    );
    match &err {
        AcpError::Spawn(msg) => assert!(msg.contains("the program exists"), "{msg}"),
        other => panic!("expected Spawn for a child-local bin/ command, got {other:?}"),
    }

    let opts = SpawnOptions::new(&provider);
    let (launch, target) = opts.launch_target();
    let err = classify_not_found_with_path(
        launch,
        target,
        "intentd-4971-child-local",
        opts.cwd,
        &enoent,
        child_path,
    );
    assert!(
        matches!(
            err,
            AcpError::ProviderNotFound {
                launch: LaunchMode::BareCommand,
                ..
            }
        ),
        "{err:?}"
    );
}

/// Concatenate every daily capture file under `dir` (empty when the dir does
/// not exist yet). Rotation-proof like the daily-log test above.
async fn read_capture_dir(dir: &std::path::Path) -> String {
    let mut content = String::new();
    if let Ok(mut entries) = tokio::fs::read_dir(dir).await {
        while let Ok(Some(entry)) = entries.next_entry().await {
            if let Ok(c) = tokio::fs::read_to_string(entry.path()).await {
                content.push_str(&c);
            }
        }
    }
    content
}

/// Poll `dir` until the concatenated capture content contains `needle` (or
/// ~2s elapse), returning the last content read.
async fn poll_capture_dir_for(dir: &std::path::Path, needle: &str) -> String {
    let mut content = String::new();
    for _ in 0..200 {
        content = read_capture_dir(dir).await;
        if content.contains(needle) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    content
}

/// monorepo#3570 regression: a child's dying words — stderr still undrained
/// when the terminal-failure teardown drops the `Connection` — must still
/// reach the capture file. Pre-fix, `Connection::drop` aborted the stderr
/// drain task, losing everything not yet read from the pipe (and when the
/// dying words were the child's ONLY stderr, the lazily-created capture file
/// never existed at all, despite the WARN naming its path).
#[tokio::test]
async fn stderr_dying_words_survive_connection_drop() {
    let tmp = test_temp_dir("intent-acp-stderr-drop-");
    let dir = tmp.path().join("logs");
    let hooks = ConnectionHooks {
        stderr_log_dir: Some(dir.clone()),
        ..ConnectionHooks::default()
    };
    let (conn, _responder, mut stderr_w) = connect_mock(hooks);

    // Teardown races the dying words: the connection is dropped (terminal
    // turn failure → kill_child_only → handle drop) BEFORE the child's final
    // stderr is written/drained. The drain must run to stderr EOF regardless.
    drop(conn);
    let _ = stderr_w.write_all(b"fatal: child dying words\n").await;
    let _ = stderr_w.flush().await;
    drop(stderr_w); // child exit → stderr EOF

    let content = poll_capture_dir_for(&dir, "dying words").await;
    assert!(
        content.contains("fatal: child dying words"),
        "stderr written after connection drop must still be captured; got: {content:?}"
    );
}

/// monorepo#3570: `await_stderr_settled` resolves `true` once the drain hits
/// stderr EOF and the capture file is flushed — the content is readable
/// immediately after, no polling needed. Before EOF it times out (`false`);
/// with no stderr pipe at all it resolves `true` immediately.
#[tokio::test]
async fn await_stderr_settled_signals_flushed_capture() {
    let tmp = test_temp_dir("intent-acp-stderr-settle-");
    let dir = tmp.path().join("logs");
    let hooks = ConnectionHooks {
        stderr_log_dir: Some(dir.clone()),
        ..ConnectionHooks::default()
    };
    let (conn, _responder, mut stderr_w) = connect_mock(hooks);

    stderr_w.write_all(b"last words\n").await.unwrap();
    stderr_w.flush().await.unwrap();
    // Pipe still open → not settled yet.
    assert!(
        !conn.await_stderr_settled(Duration::from_millis(50)).await,
        "not settled while the stderr pipe is open"
    );
    drop(stderr_w); // EOF
    assert!(
        conn.await_stderr_settled(Duration::from_secs(2)).await,
        "settled after stderr EOF"
    );
    // Settled means flushed: readable without polling.
    let content = read_capture_dir(&dir).await;
    assert!(
        content.contains("last words"),
        "capture flushed by settle time; got: {content:?}"
    );

    // No stderr pipe → settled immediately.
    let (c2a_client, _c2a_agent) = tokio::io::duplex(4096);
    let (_a2c_agent, a2c_client) = tokio::io::duplex(4096);
    let no_stderr = Connection::new(c2a_client, a2c_client, None, ConnectionHooks::default());
    assert!(
        no_stderr
            .await_stderr_settled(Duration::from_millis(50))
            .await,
        "no stderr pipe settles immediately"
    );
}

/// monorepo#3570 regression: one invalid-UTF-8 blob on stderr must not kill
/// the drain for the rest of the child's life. Pre-fix the drain loop exited
/// silently on the first `next_line()` UTF-8 error, so everything after the
/// bad bytes (including later dying words) was lost.
#[tokio::test]
async fn stderr_capture_survives_invalid_utf8() {
    let tmp = test_temp_dir("intent-acp-stderr-utf8-");
    let dir = tmp.path().join("logs");
    let hooks = ConnectionHooks {
        stderr_log_dir: Some(dir.clone()),
        ..ConnectionHooks::default()
    };
    let (conn, _responder, mut stderr_w) = connect_mock(hooks);

    stderr_w.write_all(b"before bad bytes\n").await.unwrap();
    stderr_w
        .write_all(&[0xFF, 0xFE, 0xFD, b'\n'])
        .await
        .unwrap();
    stderr_w.write_all(b"after bad bytes\n").await.unwrap();
    stderr_w.flush().await.unwrap();
    drop(stderr_w);

    let content = poll_capture_dir_for(&dir, "after bad bytes").await;
    assert!(
        content.contains("before bad bytes"),
        "line before invalid UTF-8 captured; got: {content:?}"
    );
    assert!(
        content.contains("after bad bytes"),
        "line after invalid UTF-8 captured (drain survived); got: {content:?}"
    );
    drop(conn);
}

/// monorepo#3570: `stderr_captured` is per-connection — `true` only when THIS
/// child wrote at least one stderr line the capture sink accepted, so stale
/// daily files an earlier run left in the same per-agent dir can't turn a
/// silent child into a misleading "stderr captured at …" WARN claim.
#[tokio::test]
async fn stderr_captured_flag_is_per_connection() {
    let tmp = test_temp_dir("intent-acp-stderr-flag-");
    let dir = tmp.path().join("logs");
    // Stale file from a "previous run" of the same agent.
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("2020-01-01.log"), "old run\n").unwrap();

    // A child that writes nothing: the flag stays false despite the
    // populated dir.
    let hooks = ConnectionHooks {
        stderr_log_dir: Some(dir.clone()),
        ..ConnectionHooks::default()
    };
    let (conn, _responder, stderr_w) = connect_mock(hooks);
    drop(stderr_w); // EOF, no output
    assert!(conn.await_stderr_settled(Duration::from_secs(2)).await);
    assert!(
        !conn.stderr_captured(),
        "silent child must not claim capture (stale dir entries exist)"
    );
    drop(conn);

    // A child that writes: the flag flips.
    let hooks = ConnectionHooks {
        stderr_log_dir: Some(dir.clone()),
        ..ConnectionHooks::default()
    };
    let (conn, _responder, mut stderr_w) = connect_mock(hooks);
    stderr_w.write_all(b"fresh crash output\n").await.unwrap();
    stderr_w.flush().await.unwrap();
    drop(stderr_w);
    assert!(conn.await_stderr_settled(Duration::from_secs(2)).await);
    assert!(
        conn.stderr_captured(),
        "child that wrote stderr reports capture"
    );
}

/// Minimal portable ACP responder: echoes a `{protocolVersion:1}` result for
/// every line carrying an integer `id`. Used as a real mock child process.
#[cfg(unix)]
const MOCK_SH: &str = r#"while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1}}\n' "$id"
  fi
done"#;

#[cfg(unix)]
#[tokio::test]
async fn spawn_real_child_handshake() {
    use crate::spawn::{spawn_provider, SpawnOptions};

    // Base the config on auggie (supports authenticate) but run `sh` with our
    // inline responder script as the command.
    let base = *intent_providers::find_provider("auggie").unwrap();
    let provider = intent_providers::ProviderConfig {
        command: "sh",
        base_args: &["-c", MOCK_SH],
        model_flag: None,
        rules_flag: None,
        mcp_config_flag: None,
        quiet_flag: None,
        supports_mcp_config: false,
        supports_rules_file: false,
        ..base
    };

    let opts = SpawnOptions::new(&provider);
    let mut agent = spawn_provider(&opts, ConnectionHooks::default()).expect("spawn sh mock");

    let result = crate::handshake::handshake(agent.connection(), &provider)
        .await
        .expect("handshake over real child");
    assert!(result.authenticated);
    assert_eq!(
        serde_json::to_value(result.initialize.protocol_version).unwrap(),
        json!(1)
    );

    agent.kill().await.ok();
}

/// Session-lifecycle + streaming-mapping tests (§6.5/§6.6 `DoD`).
mod session_tests {
    use super::*;

    use agent_client_protocol::schema::v1::{
        ContentBlock, SessionNotification, SessionUpdate, TextContent, ToolCall, ToolCallStatus,
        ToolCallUpdate, ToolCallUpdateFields, ToolKind,
    };

    use crate::session::{self, MappedUpdate};
    use crate::IncomingNotification;

    /// Mock agent that answers the session lifecycle methods and records every
    /// frame it received. `session/cancel` is a notification (no id) → no reply.
    /// `prompt_result` is the JSON returned for `session/prompt` (tests vary it
    /// to exercise the optional end-of-turn `usage` snapshot).
    fn spawn_session_responder_with<R, W>(
        read: R,
        write: W,
        prompt_result: Value,
    ) -> JoinHandle<Vec<Value>>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        tokio::spawn(async move {
            let mut lines = BufReader::new(read).lines();
            let mut write = write;
            let mut seen = Vec::new();
            while let Ok(Some(line)) = lines.next_line().await {
                if line.trim().is_empty() {
                    continue;
                }
                let value: Value = serde_json::from_str(&line).expect("agent received valid JSON");
                seen.push(value.clone());
                let (Some(id), Some(method)) =
                    (value.get("id"), value.get("method").and_then(Value::as_str))
                else {
                    continue;
                };
                let result = match method {
                    "initialize" => {
                        json!({ "protocolVersion": 1, "agentCapabilities": { "loadSession": true } })
                    }
                    "session/new" => json!({ "sessionId": "acp-session-1" }),
                    "session/prompt" => prompt_result.clone(),
                    _ => json!({}),
                };
                let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
                write
                    .write_all(format!("{resp}\n").as_bytes())
                    .await
                    .unwrap();
                write.flush().await.unwrap();
            }
            seen
        })
    }

    fn connect_session() -> (Connection, JoinHandle<Vec<Value>>) {
        connect_session_with_prompt_result(json!({ "stopReason": "end_turn" }))
    }

    /// Like [`connect_session`] but with a caller-supplied `session/prompt`
    /// result payload.
    fn connect_session_with_prompt_result(
        prompt_result: Value,
    ) -> (Connection, JoinHandle<Vec<Value>>) {
        let (c2a_client, c2a_agent) = tokio::io::duplex(8 * 1024);
        let (a2c_agent, a2c_client) = tokio::io::duplex(8 * 1024);
        let responder = spawn_session_responder_with(c2a_agent, a2c_agent, prompt_result);
        let conn = Connection::new(c2a_client, a2c_client, None, ConnectionHooks::default());
        (conn, responder)
    }

    #[tokio::test]
    async fn new_session_returns_acp_session_id() {
        let (conn, _responder) = connect_session();
        let resp = session::new_session(&conn, "/tmp/ws", Vec::new(), None)
            .await
            .expect("session/new succeeds");
        assert_eq!(resp.session_id.0.as_ref(), "acp-session-1");
    }

    #[tokio::test]
    async fn claude_code_new_session_injects_disallowed_tools_and_system_prompt() {
        use crate::session::Meta;
        use serde_json::json;
        let (conn, responder) = connect_session();

        // Build meta with both disallowedTools and systemPrompt (as build_session_meta does)
        let mut meta = Meta::new();
        meta.insert(
            "claudeCode".to_string(),
            json!({
                "options": {
                    "disallowedTools": ["Task"]
                }
            }),
        );
        meta.insert("systemPrompt".to_string(), json!("test prompt"));

        let resp = session::new_session(&conn, "/tmp/ws", Vec::new(), Some(meta))
            .await
            .expect("session/new with _meta succeeds");
        assert_eq!(resp.session_id.0.as_ref(), "acp-session-1");

        drop(conn);
        let seen = responder.await.expect("responder completes");
        let new_req = seen
            .iter()
            .find(|f| f.get("method").and_then(|v| v.as_str()) == Some("session/new"))
            .expect("agent received session/new");
        let meta_payload = &new_req["params"]["_meta"];
        assert_eq!(
            meta_payload["claudeCode"]["options"]["disallowedTools"],
            json!(["Task"]),
            "session/new for claude-code must inject disallowedTools"
        );
        assert_eq!(
            meta_payload["systemPrompt"],
            json!("test prompt"),
            "session/new systemPrompt string (full replacement) preserved"
        );
    }

    #[tokio::test]
    async fn claude_code_load_session_injects_disallowed_tools() {
        use crate::session::Meta;
        use serde_json::json;
        let (conn, responder) = connect_session();

        // Build meta with disallowedTools only (this test omits systemPrompt)
        let mut meta = Meta::new();
        meta.insert(
            "claudeCode".to_string(),
            json!({
                "options": {
                    "disallowedTools": ["Task"]
                }
            }),
        );

        session::load_session(&conn, "acp-session-1", "/tmp/ws", Vec::new(), Some(meta))
            .await
            .expect("session/load succeeds");
        drop(conn);
        let seen = responder.await.unwrap();
        let load_req = seen
            .iter()
            .find(|f| f.get("method").and_then(|v| v.as_str()) == Some("session/load"))
            .expect("agent received session/load");
        let meta_payload = &load_req["params"]["_meta"];
        assert_eq!(
            meta_payload["claudeCode"]["options"]["disallowedTools"],
            json!(["Task"]),
            "session/load for claude-code must inject disallowedTools"
        );
    }

    #[tokio::test]
    async fn no_meta_param_omits_meta_field() {
        let (conn, responder) = connect_session();
        // Passing meta=None omits the _meta field from JSON-RPC params
        session::new_session(&conn, "/tmp/ws", Vec::new(), None)
            .await
            .expect("session/new succeeds");
        drop(conn);
        let seen = responder.await.unwrap();
        let new_req = seen
            .iter()
            .find(|f| f.get("method").and_then(|v| v.as_str()) == Some("session/new"))
            .expect("agent received session/new");
        let params = new_req["params"]
            .as_object()
            .expect("params must be an object");
        assert!(
            !params.contains_key("_meta"),
            "session/new with meta=None must not inject _meta field"
        );
    }

    #[tokio::test]
    async fn claude_code_load_session_with_prompt_injects_both_disallowed_tools_and_system_prompt()
    {
        use crate::session::Meta;
        use serde_json::json;
        let (conn, responder) = connect_session();

        // Build meta with both disallowedTools and systemPrompt (as build_session_meta does on resume)
        let mut meta = Meta::new();
        meta.insert(
            "claudeCode".to_string(),
            json!({
                "options": {
                    "disallowedTools": ["Task"]
                }
            }),
        );
        meta.insert("systemPrompt".to_string(), json!("Resumed prompt"));

        session::load_session(&conn, "acp-session-1", "/tmp/ws", Vec::new(), Some(meta))
            .await
            .expect("session/load succeeds");
        drop(conn);
        let seen = responder.await.unwrap();
        let load_req = seen
            .iter()
            .find(|f| f.get("method").and_then(|v| v.as_str()) == Some("session/load"))
            .expect("agent received session/load");
        let meta_payload = &load_req["params"]["_meta"];
        assert_eq!(
            meta_payload["claudeCode"]["options"]["disallowedTools"],
            json!(["Task"]),
            "session/load for claude-code must inject disallowedTools"
        );
        assert_eq!(
            meta_payload["systemPrompt"],
            json!("Resumed prompt"),
            "session/load systemPrompt string (full replacement) preserved"
        );
    }

    #[tokio::test]
    async fn new_session_passes_through_top_level_meta_keys() {
        use crate::session::Meta;
        use serde_json::json;
        let (conn, responder) = connect_session();

        // Bare top-level _meta keys must ride session/new unchanged (codex used
        // this shape for developerInstructions before moving to the first-turn
        // prepend fallback, #479).
        let mut meta = Meta::new();
        meta.insert("customKey".to_string(), json!("custom value"));

        session::new_session(&conn, "/tmp/ws", Vec::new(), Some(meta))
            .await
            .expect("session/new succeeds");
        drop(conn);
        let seen = responder.await.unwrap();
        let new_req = seen
            .iter()
            .find(|f| f.get("method").and_then(|v| v.as_str()) == Some("session/new"))
            .expect("agent received session/new");
        let meta_payload = &new_req["params"]["_meta"];
        assert_eq!(
            meta_payload["customKey"],
            json!("custom value"),
            "session/new must pass top-level _meta keys through unchanged"
        );
    }

    #[tokio::test]
    async fn prompt_returns_stop_reason_and_load_caps_detected() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let (conn, _responder) = connect_session();
        let handshake = crate::handshake::handshake(&conn, provider).await.unwrap();
        assert!(session::supports_load_session(&handshake.initialize));

        session::load_session(&conn, "acp-session-1", "/tmp/ws", Vec::new(), None)
            .await
            .expect("session/load succeeds when capability present");

        let block = ContentBlock::Text(TextContent::new("hello"));
        let activity = session::ActivityTracker::new();
        let outcome = session::prompt(&conn, "acp-session-1", vec![block], &activity)
            .await
            .expect("session/prompt resolves");
        assert_eq!(
            serde_json::to_value(outcome.stop_reason).unwrap(),
            json!("end_turn"),
            "stop reason round-trips as end_turn"
        );
        assert!(
            outcome.usage.is_none(),
            "no usage field in the response → usage is None"
        );
    }

    #[tokio::test]
    async fn prompt_captures_end_of_turn_usage_snapshot() {
        let (conn, _responder) = connect_session_with_prompt_result(json!({
            "stopReason": "end_turn",
            "usage": {
                "totalTokens": 120,
                "inputTokens": 70,
                "outputTokens": 50,
                "thoughtTokens": 8,
                "cachedReadTokens": 30,
                "cachedWriteTokens": 4
            }
        }));
        let block = ContentBlock::Text(TextContent::new("hello"));
        let activity = session::ActivityTracker::new();
        let outcome = session::prompt(&conn, "acp-session-1", vec![block], &activity)
            .await
            .expect("session/prompt resolves");
        assert_eq!(
            serde_json::to_value(outcome.stop_reason).unwrap(),
            json!("end_turn")
        );
        let usage = outcome.usage.expect("usage snapshot parsed");
        assert_eq!(usage.total_tokens, 120);
        assert_eq!(usage.input_tokens, 70);
        assert_eq!(usage.output_tokens, 50);
        assert_eq!(usage.thought_tokens, Some(8));
        assert_eq!(usage.cached_read_tokens, Some(30));
        assert_eq!(usage.cached_write_tokens, Some(4));
    }

    #[tokio::test]
    async fn prompt_captures_response_meta() {
        // Providers may attach extension payloads at `_meta` (grok reports
        // its whole-prompt usage bill only there, intent-hq/intent#3803);
        // the outcome carries the raw map for the service layer.
        let (conn, _responder) = connect_session_with_prompt_result(json!({
            "stopReason": "end_turn",
            "_meta": {
                "modelId": "grok-code-1",
                "usage": { "inputTokens": 5000, "outputTokens": 1200 }
            }
        }));
        let block = ContentBlock::Text(TextContent::new("hello"));
        let activity = session::ActivityTracker::new();
        let outcome = session::prompt(&conn, "acp-session-1", vec![block], &activity)
            .await
            .expect("session/prompt resolves");
        assert!(outcome.usage.is_none(), "no standard usage field");
        let meta = outcome.meta.expect("_meta captured");
        assert_eq!(meta["modelId"], json!("grok-code-1"));
        assert_eq!(meta["usage"]["inputTokens"], json!(5000));
    }

    #[tokio::test]
    async fn prompt_with_malformed_usage_yields_none() {
        // The schema deserializes `usage` best-effort (`DefaultOnError`), so a
        // malformed payload degrades to None instead of failing the turn.
        let (conn, _responder) = connect_session_with_prompt_result(json!({
            "stopReason": "end_turn",
            "usage": { "totalTokens": "not-a-number" }
        }));
        let block = ContentBlock::Text(TextContent::new("hello"));
        let activity = session::ActivityTracker::new();
        let outcome = session::prompt(&conn, "acp-session-1", vec![block], &activity)
            .await
            .expect("session/prompt resolves despite malformed usage");
        assert_eq!(
            serde_json::to_value(outcome.stop_reason).unwrap(),
            json!("end_turn")
        );
        assert!(outcome.usage.is_none(), "malformed usage degrades to None");
    }

    #[tokio::test]
    async fn cancel_sends_session_cancel_notification() {
        let (conn, responder) = connect_session();
        session::cancel(&conn, "acp-session-1")
            .await
            .expect("cancel notification sent");
        // Await a follow-up request: the single FIFO writer guarantees the
        // cancel line was flushed before this response arrives (avoids racing
        // the writer task against the drop below).
        session::new_session(&conn, "/tmp/ws", Vec::new(), None)
            .await
            .expect("follow-up request flushes the cancel line");
        // Drop the connection to close the agent read side, then inspect frames.
        drop(conn);
        let seen = responder.await.unwrap();
        let cancel = seen
            .iter()
            .find(|f| f.get("method").and_then(Value::as_str) == Some("session/cancel"))
            .expect("agent received session/cancel");
        assert!(cancel.get("id").is_none(), "cancel is a notification");
        assert_eq!(cancel["params"]["sessionId"], json!("acp-session-1"));
    }

    #[test]
    fn maps_message_chunk_to_stream_chunk() {
        let update =
            SessionUpdate::AgentMessageChunk(agent_client_protocol::schema::v1::ContentChunk::new(
                ContentBlock::Text(TextContent::new("tok")),
            ));
        assert_eq!(
            session::map_session_update(&update),
            Some(MappedUpdate::Chunk {
                content: json!("tok"),
                text: Some("tok".to_string()),
                thought: false,
            })
        );
    }

    #[test]
    fn maps_tool_call_started_with_tool_kind() {
        let call = ToolCall::new("t1", "Edit src/lib.rs")
            .kind(ToolKind::Edit)
            .raw_input(json!({ "path": "src/lib.rs" }));
        let mapped = session::map_session_update(&SessionUpdate::ToolCall(call)).unwrap();
        let MappedUpdate::ToolCall(tc) = mapped else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_kind, "file");
        assert_eq!(tc.status, "started");
        // The title has no `<name>: <description>` prefix shape, so the
        // derived tool name is the title verbatim.
        assert_eq!(tc.tool_name, "Edit src/lib.rs");
        assert_eq!(tc.title, "Edit src/lib.rs");
        assert_eq!(tc.input, json!({ "path": "src/lib.rs" }));
    }

    /// Usage stats (§5.36): agents edit files with their own tools, so the
    /// `diff` content they attach to the tool call is the only record of
    /// the lines they changed. Context lines shared by old and new text do
    /// not count; a create counts every new line; a delete every old line.
    #[test]
    fn maps_tool_call_diff_content_to_edit_lines() {
        let lines = |frame: serde_json::Value| {
            let update: SessionUpdate = serde_json::from_value(frame).unwrap();
            let Some(MappedUpdate::ToolCall(tc)) = session::map_session_update(&update) else {
                panic!("expected tool call");
            };
            tc.edit_lines.map(|l| (l.added, l.deleted))
        };
        assert_eq!(
            lines(json!({
                "sessionUpdate": "tool_call", "toolCallId": "e", "title": "Edit", "kind": "edit",
                "status": "pending",
                "content": [{ "type": "diff", "path": "/w/a.rs",
                              "oldText": "keep\nold one\nold two\ntail", "newText": "keep\nnew\ntail" }],
            })),
            Some((1, 2))
        );
        assert_eq!(
            lines(json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "e",
                "content": [
                    { "type": "diff", "path": "/w/a.rs", "oldText": null, "newText": "a\nb\nc\n" },
                    { "type": "diff", "path": "/w/b.rs", "oldText": "x\ny", "newText": "" },
                    { "type": "content", "content": { "type": "text", "text": "ok" } },
                ],
            })),
            Some((3, 2))
        );
        assert_eq!(
            lines(json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "e", "status": "completed",
                "content": [{ "type": "content", "content": { "type": "text", "text": "ok" } }],
            })),
            Some((0, 0)),
            "content without a diff replaces the call's earlier diff"
        );
        assert_eq!(
            lines(
                json!({ "sessionUpdate": "tool_call_update", "toolCallId": "e", "status": "completed" })
            ),
            None
        );
    }

    #[test]
    fn maps_tool_call_content_text_from_text_and_resource_blocks() {
        let text_of = |frame: serde_json::Value| {
            let update: SessionUpdate = serde_json::from_value(frame).unwrap();
            let Some(MappedUpdate::ToolCall(tc)) = session::map_session_update(&update) else {
                panic!("expected tool call");
            };
            tc.content_text
        };
        assert_eq!(
            text_of(json!({
                "sessionUpdate": "tool_call", "toolCallId": "e", "title": "execute",
                "kind": "execute", "status": "in_progress",
                "content": [{ "type": "content", "content": { "type": "text", "text": "hello tar-123456789abc" } }],
            })),
            Some("hello tar-123456789abc".to_string())
        );
        assert_eq!(
            text_of(json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "e", "status": "completed",
                "content": [
                    { "type": "content", "content": { "type": "text", "text": "line 1" } },
                    { "type": "diff", "path": "/w/a.rs", "oldText": "a", "newText": "b" },
                    { "type": "content", "content": {
                        "type": "resource",
                        "resource": { "uri": "intent-proposal://test/1", "mimeType": "application/json", "text": "{\"attachmentId\":\"tar-aabbccddeeff\"}" }
                    }},
                ],
            })),
            Some("line 1\n{\"attachmentId\":\"tar-aabbccddeeff\"}".to_string())
        );
        assert_eq!(
            text_of(json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "e", "status": "completed",
                "content": [{ "type": "diff", "path": "/w/a.rs", "oldText": "a", "newText": "b" }],
            })),
            Some(String::new()),
            "diff-only content yields Some(\"\") so it replaces earlier content"
        );
        assert_eq!(
            text_of(
                json!({ "sessionUpdate": "tool_call_update", "toolCallId": "e", "status": "completed" })
            ),
            None
        );
    }

    #[test]
    fn maps_tool_call_update_completed_and_error() {
        let done = ToolCallUpdate::new(
            "t1",
            ToolCallUpdateFields::new()
                .status(ToolCallStatus::Completed)
                .kind(ToolKind::Search),
        );
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCallUpdate(done)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.status, "completed");
        assert_eq!(tc.tool_kind, "search");

        let failed = ToolCallUpdate::new(
            "t1",
            ToolCallUpdateFields::new().status(ToolCallStatus::Failed),
        );
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCallUpdate(failed)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.status, "error");
    }

    #[test]
    fn antigravity_captured_tool_frames_keep_native_names_and_generic_mcp_mapping() {
        let frame = json!({"sessionUpdate":"tool_call","toolCallId":"mcp-1","title":"workspace-mcp_workspace_api","kind":"other","status":"pending","rawInput":{"arguments":{"code":"return await ws.workspace.getDetails();"}},"_meta":{"is_mcp_tool_call":true,"mcp":{"tool":"workspace_api","server":"workspace-mcp"}}});
        let update: SessionUpdate = serde_json::from_value(frame.clone()).unwrap();
        let Some(MappedUpdate::ToolCall(call)) = session::map_session_update(&update) else {
            panic!("tool call expected")
        };
        assert_eq!(call.tool_name, "workspace_api");
        assert_eq!(
            call.input["code"],
            "return await ws.workspace.getDetails();"
        );
        // Antigravity 1.5.25 emits flat `rawInput` (with `toolSummary`) and
        // `"Run mcp_<server>_<tool>"` titles, with or without `_meta`.
        let agy_flat = json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "mcp-flat-1",
            "title": "Run mcp_workspace-mcp_workspace_api",
            "kind": "other",
            "status": "pending",
            "rawInput": {
                "code": "return await ws.workspace.details();",
                "summary": "Read workspace details",
                "toolSummary": "Workspace details"
            }
        });
        let Some(MappedUpdate::ToolCall(flat_call)) =
            session::map_session_update(&serde_json::from_value(agy_flat).unwrap())
        else {
            panic!("tool call expected")
        };
        assert_eq!(flat_call.tool_name, "workspace_api");
        assert!(flat_call.name_authoritative);
        assert_eq!(flat_call.input["summary"], "Read workspace details");

        let agy_flat_with_meta = json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "mcp-flat-meta-1",
            "title": "Run mcp_workspace-mcp_workspace_api",
            "kind": "other",
            "status": "pending",
            "rawInput": {
                "code": "return await ws.workspace.details();",
                "summary": "Read workspace details",
                "toolSummary": "Workspace details"
            },
            "_meta": {
                "is_mcp_tool_call": true,
                "mcp": { "tool": "workspace_api", "server": "workspace-mcp" }
            }
        });
        let Some(MappedUpdate::ToolCall(meta_call)) =
            session::map_session_update(&serde_json::from_value(agy_flat_with_meta).unwrap())
        else {
            panic!("tool call expected")
        };
        assert_eq!(meta_call.tool_name, "workspace_api");
        assert!(meta_call.name_authoritative);
        assert_eq!(meta_call.input["summary"], "Read workspace details");

        // A flat Antigravity 1.5.25+ MCP call carrying an object-valued
        // `arguments` parameter alongside sibling parameters must preserve the
        // complete flat input instead of treating it as the legacy envelope.
        let agy_flat_with_arguments_param = json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "mcp-flat-args-param-1",
            "title": "Run mcp_custom_dispatch",
            "kind": "other",
            "status": "pending",
            "rawInput": {
                "arguments": { "flag": true },
                "target": "prod",
                "toolSummary": "Dispatch action"
            },
            "_meta": {
                "is_mcp_tool_call": true,
                "mcp": { "tool": "dispatch", "server": "custom" }
            }
        });
        let Some(MappedUpdate::ToolCall(flat_args_call)) = session::map_session_update(
            &serde_json::from_value(agy_flat_with_arguments_param).unwrap(),
        ) else {
            panic!("tool call expected")
        };
        assert_eq!(flat_args_call.tool_name, "custom_dispatch");
        assert!(flat_args_call.name_authoritative);
        assert_eq!(flat_args_call.input["arguments"], json!({ "flag": true }));
        assert_eq!(flat_args_call.input["target"], "prod");
        assert_eq!(flat_args_call.input["toolSummary"], "Dispatch action");

        // A foreign Antigravity MCP tool whose arguments happen to look like
        // workspace_api keeps its authoritative `{server}_{tool}` name.
        let agy_foreign = json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "mcp-foreign-1",
            "title": "Run mcp_python_execute",
            "kind": "other",
            "status": "pending",
            "rawInput": {
                "code": "print(1)",
                "summary": "Run script",
                "toolSummary": "Python run"
            }
        });
        let Some(MappedUpdate::ToolCall(foreign_call)) =
            session::map_session_update(&serde_json::from_value(agy_foreign).unwrap())
        else {
            panic!("tool call expected")
        };
        assert_eq!(foreign_call.tool_name, "python_execute");
        assert!(foreign_call.name_authoritative);
        let mut unrelated = frame;
        unrelated.as_object_mut().unwrap().remove("_meta");
        let Some(MappedUpdate::ToolCall(call)) =
            session::map_session_update(&serde_json::from_value(unrelated).unwrap())
        else {
            panic!("tool call expected")
        };
        assert!(
            call.input.get("arguments").is_some(),
            "other provider inputs remain unchanged"
        );
        for (title, input, name) in [
            (
                "Running client_view_file",
                json!({"absolute_path":"/workspace/seed.txt"}),
                "client_view_file",
            ),
            (
                "Run client_create_file?",
                json!({"target_file":"/workspace/created.txt","code_content":"ACP_FILE_OK"}),
                "client_create_file",
            ),
            (
                "printf ACP_DENIED > denied.txt",
                json!({"CommandLine":"printf ACP_DENIED > denied.txt","Cwd":"/workspace","WaitMsBeforeAsync":10000}),
                "run_command",
            ),
            (
                "workspace-mcp_intent_echo",
                json!({"arguments":{}}),
                "intent_echo",
            ),
        ] {
            assert_eq!(session::derive_tool_name(title, Some(&input)), name);
        }
        assert_eq!(
            session::derive_tool_name("Running client_view_file", Some(&json!({}))),
            "Running client_view_file"
        );
        assert_eq!(
            session::derive_tool_name(
                "Some other tool",
                Some(&json!({"target_file":"a","code_content":"b"}))
            ),
            "Some other tool"
        );
    }

    #[test]
    fn derive_tool_name_splits_prefix_and_strips_server_suffix() {
        // `<name>: <description>` titles yield the bare tool name; the registry
        // names are bare and the ACP provider (auggie) appends `_workspace-mcp`
        // on its side, so any number of trailing server suffixes is stripped.
        assert_eq!(
            session::derive_tool_name("add_to_note_workspace-mcp: Append content", None),
            "add_to_note"
        );
        assert_eq!(
            session::derive_tool_name("add_to_note_workspace-mcp_workspace-mcp: x", None),
            "add_to_note"
        );
        assert_eq!(
            session::derive_tool_name("add_to_note_workspace-mcp", None),
            "add_to_note"
        );
        assert_eq!(
            session::derive_tool_name("sub-agent-explore: Explore the AI agent system", None),
            "sub-agent-explore"
        );
        // Titles without the `<name>: ` prefix shape pass through unchanged.
        assert_eq!(
            session::derive_tool_name("Edit src/lib.rs", None),
            "Edit src/lib.rs"
        );
        assert_eq!(
            session::derive_tool_name("https://example.com/x", None),
            "https://example.com/x"
        );
        assert_eq!(session::derive_tool_name("10:15 sync", None), "10:15 sync");
    }

    #[test]
    fn derive_tool_name_uses_raw_input_when_title_is_prose() {
        // information_request → codebase-retrieval; "conversation" in the
        // title routes to conversation-retrieval instead.
        assert_eq!(
            session::derive_tool_name(
                "Search codebase",
                Some(&json!({ "information_request": "where is auth?" })),
            ),
            "codebase-retrieval"
        );
        assert_eq!(
            session::derive_tool_name(
                "Search Conversation history",
                Some(&json!({ "information_request": "when did we discuss auth?" })),
            ),
            "conversation-retrieval"
        );
        // command ∈ {str_replace, insert, create} → str-replace-editor.
        for cmd in ["str_replace", "insert", "create"] {
            assert_eq!(
                session::derive_tool_name(
                    "Edit file",
                    Some(&json!({ "command": cmd, "path": "a.rs" })),
                ),
                "str-replace-editor",
                "command={cmd}"
            );
        }
        // file_content + path + instructions_reminder → save-file.
        assert_eq!(
            session::derive_tool_name(
                "Create",
                Some(&json!({
                    "file_content": "hi",
                    "path": "a.rs",
                    "instructions_reminder": "…",
                })),
            ),
            "save-file"
        );
        // path + view_range → view.
        assert_eq!(
            session::derive_tool_name(
                "Read",
                Some(&json!({ "path": "a.rs", "view_range": [1, 10] })),
            ),
            "view"
        );
        // file_paths array → remove-files.
        assert_eq!(
            session::derive_tool_name("Delete", Some(&json!({ "file_paths": ["a.rs", "b.rs"] })),),
            "remove-files"
        );
        // input string containing "*** Begin Patch" → apply_patch.
        assert_eq!(
            session::derive_tool_name(
                "Apply patch",
                Some(&json!({ "input": "*** Begin Patch\n*** End Patch" })),
            ),
            "apply_patch"
        );
    }

    #[test]
    fn derive_tool_name_recognizes_workspace_api_input_shape() {
        // intent-hq/intent#4491: auggie titles a `workspace_api` call with the
        // model-authored `summary` (prose, no `name`, `kind: other`), so only
        // the `{ code, summary }` input identifies the tool.
        let input = json!({
            "code": "return await ws.workspace.proposeSibling({ title: 't', initialPrompt: 'p' })",
            "summary": "Propose the follow-up settings change",
        });
        assert_eq!(
            session::derive_tool_name("Propose the follow-up settings change", Some(&input)),
            "workspace_api"
        );
        // A prose summary that happens to look like `<name>: <description>`
        // must not be split into a bogus tool name.
        assert_eq!(
            session::derive_tool_name("Note: append the plan to the spec", Some(&input)),
            "workspace_api"
        );
        // Providers that do title the call with the tool name agree.
        for title in [
            "workspace_api",
            "workspace_api_workspace-mcp",
            "workspace-mcp_workspace_api",
            "mcp.workspace-mcp.workspace_api",
            "mcp__workspace-mcp__workspace_api",
        ] {
            assert_eq!(
                session::derive_tool_name(title, Some(&input)),
                "workspace_api",
                "title={title}"
            );
        }
        // A daemon-stamped `_acpTitle` echo on the input is tolerated.
        assert_eq!(
            session::derive_tool_name(
                "Propose",
                Some(&json!({ "code": "return 1", "summary": "Propose", "_acpTitle": "Propose" }))
            ),
            "workspace_api"
        );
        // Explicitly namespaced foreign MCP titles are authoritative: a
        // foreign tool whose arguments happen to be `{ code, summary }` keeps
        // its own name and must never be mistaken for the daemon's tool.
        for (title, name) in [
            ("mcp.python.execute", "python_execute"),
            ("mcp__python__execute", "python_execute"),
        ] {
            assert_eq!(
                session::derive_tool_name(title, Some(&input)),
                name,
                "title={title}"
            );
        }
        // Extra keys mean another tool's arguments, not the workspace_api
        // schema.
        assert_eq!(
            session::derive_tool_name(
                "Run Python",
                Some(&json!({ "code": "print(1)", "summary": "Run Python", "language": "python" }))
            ),
            "Run Python"
        );
        // Both keys are required, as strings; `code` must be non-empty.
        assert_eq!(
            session::derive_tool_name("Run some code", Some(&json!({ "code": "return 1" }))),
            "Run some code"
        );
        assert_eq!(
            session::derive_tool_name("Summarize", Some(&json!({ "summary": "x" }))),
            "Summarize"
        );
        assert_eq!(
            session::derive_tool_name("Run", Some(&json!({ "code": "", "summary": "empty code" }))),
            "Run"
        );
        assert_eq!(
            session::derive_tool_name(
                "Run",
                Some(&json!({ "code": ["not", "a", "string"], "summary": "x" }))
            ),
            "Run"
        );
    }

    #[test]
    fn derive_tool_name_strips_opencode_mcp_prefix() {
        // Opencode names MCP tools `<server>_<tool>` (leading prefix), the
        // mirror image of auggie's trailing suffix. Captured from opencode
        // 1.18.3: `workspace-mcp_echo` with kind "other" and empty rawInput.
        assert_eq!(
            session::derive_tool_name("workspace-mcp_echo", Some(&json!({}))),
            "echo"
        );
        assert_eq!(
            session::derive_tool_name("workspace-mcp_add_to_note", None),
            "add_to_note"
        );
        // Doubled prefix strips repeatedly, like the doubled suffix.
        assert_eq!(
            session::derive_tool_name("workspace-mcp_workspace-mcp_read_note", None),
            "read_note"
        );
        // A bare affix never strips to the empty string.
        assert_eq!(
            session::derive_tool_name("workspace-mcp_", None),
            "workspace-mcp_"
        );
    }

    #[test]
    fn derive_tool_name_rewrites_codex_dot_separated_mcp_titles() {
        // Codex titles MCP tools `mcp.<server>.<tool>`; the title is
        // rewritten to `{server}_{tool}` and fed through the affix strip —
        // the same treatment as the codex nested-input unwrap.
        assert_eq!(
            session::derive_tool_name("mcp.workspace-mcp.workspace_api", None),
            "workspace_api"
        );
        assert_eq!(
            session::derive_tool_name("mcp.some-server.read_note", None),
            "some-server_read_note"
        );
        // Prose titles containing dots (with whitespace) never match.
        assert_eq!(
            session::derive_tool_name("Read config.toml and summarize", None),
            "Read config.toml and summarize"
        );
        assert_eq!(
            session::derive_tool_name("mcp.workspace-mcp.some tool", None),
            "mcp.workspace-mcp.some tool"
        );
        // Missing server or tool segment → no match, title passes through.
        assert_eq!(session::derive_tool_name("mcp.server", None), "mcp.server");
        assert_eq!(session::derive_tool_name("mcp..tool", None), "mcp..tool");
        assert_eq!(
            session::derive_tool_name("mcp.server.", None),
            "mcp.server."
        );
    }

    #[test]
    fn derive_tool_name_rewrites_claude_code_mcp_titles() {
        // Claude Code titles MCP tools `mcp__<server>__<tool>`; the title is
        // rewritten to `{server}_{tool}` and fed through the affix strip —
        // the same treatment as the codex dot rule.
        assert_eq!(
            session::derive_tool_name("mcp__workspace-mcp__workspace_api", None),
            "workspace_api"
        );
        assert_eq!(
            session::derive_tool_name("mcp__github__list_issues", None),
            "github_list_issues"
        );
        // Tool names containing single underscores survive intact; the
        // server segment ends at the first `__`.
        assert_eq!(
            session::derive_tool_name("mcp__endara__execute_tools_Endara", None),
            "endara_execute_tools_Endara"
        );
        // Prose titles containing `mcp__` mid-string (with whitespace) never
        // match.
        assert_eq!(
            session::derive_tool_name("Call mcp__github__list_issues now", None),
            "Call mcp__github__list_issues now"
        );
        assert_eq!(
            session::derive_tool_name("mcp__workspace-mcp__some tool", None),
            "mcp__workspace-mcp__some tool"
        );
        // Missing server or tool segment → no match, title passes through.
        assert_eq!(
            session::derive_tool_name("mcp__server", None),
            "mcp__server"
        );
        assert_eq!(
            session::derive_tool_name("mcp____tool", None),
            "mcp____tool"
        );
        assert_eq!(
            session::derive_tool_name("mcp__server__", None),
            "mcp__server__"
        );
    }

    #[test]
    fn derive_tool_name_rewrites_antigravity_mcp_titles() {
        // Antigravity titles MCP tools `Run mcp_<server>_<tool>` (or bare
        // `mcp_<server>_<tool>` / `Running mcp_...` / permission `?` suffix).
        for title in [
            "Run mcp_workspace-mcp_workspace_api",
            "Running mcp_workspace-mcp_workspace_api",
            "Run mcp_workspace-mcp_workspace_api?",
            "mcp_workspace-mcp_workspace_api",
            "Run mcp__workspace-mcp__workspace_api",
            "Run mcp.workspace-mcp.workspace_api",
        ] {
            assert_eq!(
                session::derive_tool_name(title, None),
                "workspace_api",
                "title={title}"
            );
        }
        assert_eq!(
            session::derive_tool_name("Run mcp_github_list_issues", None),
            "github_list_issues"
        );
        assert_eq!(
            session::derive_tool_name("mcp_github_list_issues", None),
            "github_list_issues"
        );
        // Prose titles and malformed single-segment `mcp_` tokens pass through.
        for title in [
            "Run mcp_workspace-mcp_workspace_api now",
            "Call mcp_github_list_issues",
            "mcp_server",
            "mcp_server_",
            "mcp__server",
            "Run update_steps",
        ] {
            assert_eq!(session::derive_tool_name(title, None), title);
        }
    }

    #[test]
    fn derive_tool_name_recognizes_opencode_input_shapes() {
        // Captured from opencode 1.18.3: once arguments stream in, titles
        // turn into raw prose (the command line, a file path, a regex), so
        // the camelCase rawInput shapes identify the tool.
        // filePath + oldString/newString → edit.
        assert_eq!(
            session::derive_tool_name(
                "edit",
                Some(&json!({
                    "filePath": "/tmp/sandbox/notes.txt",
                    "oldString": "test note",
                    "newString": "edited note",
                })),
            ),
            "edit"
        );
        // filePath + content → write.
        assert_eq!(
            session::derive_tool_name(
                "write",
                Some(&json!({ "filePath": "/tmp/sandbox/notes.txt", "content": "test note" })),
            ),
            "write"
        );
        // filePath alone → read, even when the title is the raw path.
        assert_eq!(
            session::derive_tool_name(
                "private/tmp/sandbox/sample.txt",
                Some(&json!({ "filePath": "/private/tmp/sandbox/sample.txt" })),
            ),
            "read"
        );
        // command (string) + cwd → bash; opencode titles the call with the
        // raw command line itself.
        assert_eq!(
            session::derive_tool_name(
                "echo hello-from-bash",
                Some(&json!({ "command": "echo hello-from-bash", "cwd": "/tmp/sandbox" })),
            ),
            "bash"
        );
        // url → web-fetch.
        assert_eq!(
            session::derive_tool_name(
                "https://example.com/ (text/html)",
                Some(&json!({ "url": "https://example.com/" })),
            ),
            "web-fetch"
        );
        // A bare `webfetch` title (opencode's first tool_call frame carries
        // an empty rawInput) normalizes to the canonical builtin name.
        assert_eq!(
            session::derive_tool_name("webfetch", Some(&json!({}))),
            "web-fetch"
        );
    }

    #[test]
    fn derive_tool_name_opencode_shapes_do_not_capture_other_providers() {
        // Auggie's launch-process also carries a string `command` + `cwd`,
        // but always with `wait`/`max_wait_seconds` — it must not become
        // `bash`.
        assert_eq!(
            session::derive_tool_name(
                "Run tests",
                Some(&json!({
                    "command": "cargo test",
                    "cwd": "/repo",
                    "wait": true,
                    "max_wait_seconds": 300,
                })),
            ),
            "Run tests"
        );
        // Codex sends `command` as an array — the string check rejects it.
        assert_eq!(
            session::derive_tool_name(
                "Run tests",
                Some(&json!({ "command": ["bash", "-lc", "cargo test"], "cwd": "/repo" })),
            ),
            "Run tests"
        );
        // Auggie's snake_case `path` shapes stay on the existing rules and
        // never hit the camelCase branch.
        assert_eq!(
            session::derive_tool_name("Edit src/lib.rs", Some(&json!({ "path": "src/lib.rs" }))),
            "Edit src/lib.rs"
        );
        // JS-truthy semantics on filePath: null/empty falls through.
        assert_eq!(
            session::derive_tool_name("read", Some(&json!({ "filePath": null }))),
            "read"
        );
        // cwd must be a non-empty string too; a null cwd is not bash.
        assert_eq!(
            session::derive_tool_name(
                "echo hi",
                Some(&json!({ "command": "echo hi", "cwd": null })),
            ),
            "echo hi"
        );
        // Pattern-only inputs (grep/glob) intentionally derive nothing; the
        // bare title already names the tool.
        assert_eq!(
            session::derive_tool_name("grep", Some(&json!({ "pattern": "findme" }))),
            "grep"
        );
    }

    #[test]
    fn maps_opencode_tool_calls_with_names_and_kinds() {
        // Full mapping for the captured opencode frames: real tool names AND
        // FE-taxonomy kinds so the chat stops rendering wrench-icon `other`
        // entries with raw prose titles.
        let read = ToolCall::new("t1", "read")
            .kind(ToolKind::Read)
            .raw_input(json!({ "filePath": "/tmp/sandbox/sample.txt" }));
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(read)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "read");
        assert_eq!(tc.tool_kind, "file");

        let edit = ToolCall::new("t2", "edit").kind(ToolKind::Edit).raw_input(
            json!({ "filePath": "/tmp/sandbox/notes.txt", "oldString": "a", "newString": "b" }),
        );
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(edit)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "edit");
        assert_eq!(tc.tool_kind, "file");

        // Mid-flight bash update: the title is the raw command line.
        let bash = ToolCallUpdate::new(
            "t3",
            ToolCallUpdateFields::new()
                .title("echo hello-from-bash")
                .kind(ToolKind::Execute)
                .raw_input(json!({ "command": "echo hello-from-bash", "cwd": "/tmp/sandbox" })),
        );
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCallUpdate(bash)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "bash");
        assert_eq!(tc.tool_kind, "terminal");

        let grep = ToolCall::new("t4", "grep")
            .kind(ToolKind::Search)
            .raw_input(json!({ "pattern": "findme" }));
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(grep)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "grep");
        assert_eq!(tc.tool_kind, "search");

        // webfetch: name normalizes to web-fetch; ToolKind::Fetch has no
        // dedicated word in the file|terminal|search|note|git|other taxonomy
        // and stays "other" (the FE picks its fetch display by tool name).
        let fetch = ToolCall::new("t5", "webfetch")
            .kind(ToolKind::Fetch)
            .raw_input(json!({}));
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(fetch)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "web-fetch");
        assert_eq!(tc.tool_kind, "other");

        // Opencode-prefixed MCP tool: name recovers the registry tool and the
        // note-name inference kicks in for the kind.
        let mcp = ToolCall::new("t6", "workspace-mcp_add_to_note")
            .kind(ToolKind::Other)
            .raw_input(json!({}));
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(mcp)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "add_to_note");
        assert_eq!(tc.tool_kind, "note");
    }

    #[test]
    fn derive_tool_name_title_prefix_wins_over_input_derivation() {
        // Even when raw_input matches an input-derivation shape, an
        // unambiguous `<name>: <desc>` title prefix takes precedence — the
        // ACP provider (or MCP registry name) is authoritative for the tool
        // identity when it is explicit.
        assert_eq!(
            session::derive_tool_name(
                "read_note_workspace-mcp: Read the spec",
                Some(&json!({ "information_request": "spec contents" })),
            ),
            "read_note"
        );
        // Same for the `_workspace-mcp` suffix without a `<name>: ` prefix:
        // the suffix-strip already identified this as an MCP tool.
        assert_eq!(
            session::derive_tool_name(
                "read_note_workspace-mcp",
                Some(&json!({ "information_request": "spec" })),
            ),
            "read_note"
        );
    }

    #[test]
    fn derive_tool_name_falls_back_when_input_has_no_match() {
        // Prose title + raw_input that doesn't match any pattern → title
        // passes through verbatim.
        assert_eq!(
            session::derive_tool_name("Edit src/lib.rs", Some(&json!({ "path": "src/lib.rs" })),),
            "Edit src/lib.rs"
        );
        // Non-object raw_input (e.g. bare string) is ignored.
        assert_eq!(
            session::derive_tool_name("Do something", Some(&json!("hello"))),
            "Do something"
        );
        // Empty raw_input object → title passes through verbatim.
        assert_eq!(
            session::derive_tool_name("Edit src/lib.rs", Some(&json!({}))),
            "Edit src/lib.rs"
        );
        // Path is present-but-null (or empty) → does not misclassify as
        // `view` / `save-file`; JS-truthy semantics reject null/"".
        assert_eq!(
            session::derive_tool_name(
                "Read",
                Some(&json!({ "path": null, "view_range": [1, 10] })),
            ),
            "Read"
        );
        assert_eq!(
            session::derive_tool_name(
                "Create",
                Some(&json!({
                    "file_content": "x",
                    "path": "",
                    "instructions_reminder": "…",
                })),
            ),
            "Create"
        );
    }

    #[test]
    fn derive_tool_name_input_derivation_order_matches_reference() {
        // First matching pattern wins, in the reference's order
        // (acp-provider-streaming.ts ~L1635–1666):
        // command → save-file → view → retrieval → remove-files → apply_patch.
        //
        // `command=str_replace` + `information_request` + `view_range`:
        // command wins.
        assert_eq!(
            session::derive_tool_name(
                "Do stuff",
                Some(&json!({
                    "command": "str_replace",
                    "path": "a.rs",
                    "information_request": "…",
                    "view_range": [1, 10],
                })),
            ),
            "str-replace-editor"
        );
        // `path` + `view_range` + `information_request`: view wins over
        // retrieval (view is checked first).
        assert_eq!(
            session::derive_tool_name(
                "Do stuff",
                Some(&json!({
                    "path": "a.rs",
                    "view_range": [1, 10],
                    "information_request": "…",
                })),
            ),
            "view"
        );
        // `information_request` + `file_paths`: retrieval wins over
        // remove-files (retrieval is checked first).
        assert_eq!(
            session::derive_tool_name(
                "Do stuff",
                Some(&json!({
                    "information_request": "…",
                    "file_paths": ["a.rs"],
                })),
            ),
            "codebase-retrieval"
        );
        // `file_paths` + `input: "*** Begin Patch"`: remove-files wins
        // over apply_patch (file_paths is checked first).
        assert_eq!(
            session::derive_tool_name(
                "Do stuff",
                Some(&json!({
                    "file_paths": ["a.rs"],
                    "input": "*** Begin Patch\n*** End Patch",
                })),
            ),
            "remove-files"
        );
    }

    #[test]
    fn input_derived_retrieval_names_classify_as_search() {
        // A prose title + information_request must yield tool_name
        // "codebase-retrieval" AND tool_kind "search" so the FE renders the
        // context-engine card even when the ACP provider set ToolKind::Other.
        let call = ToolCall::new("t1", "Search codebase")
            .kind(ToolKind::Other)
            .raw_input(json!({ "information_request": "where is auth?" }));
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(call)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "codebase-retrieval");
        assert_eq!(tc.title, "Search codebase");
        assert_eq!(tc.tool_kind, "search");
    }

    #[test]
    fn codex_nested_mcp_input_unwraps_arguments_and_derives_name() {
        // Codex nests the model's parameters under `arguments` alongside
        // `server`/`tool`. The mapper must hoist them to the top level and
        // derive the name from `{server}_{tool}` — the workspace-mcp prefix
        // strip then yields the bare registry name.
        let call = ToolCall::new("t1", "workspace_api").kind(ToolKind::Other).raw_input(json!({
            "arguments": { "summary": "Read spec", "code": "return await ws.note.read('spec')" },
            "server": "workspace-mcp",
            "tool": "workspace_api",
        }));
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(call)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "workspace_api");
        assert_eq!(tc.input["summary"], json!("Read spec"));
        assert_eq!(tc.input["code"], json!("return await ws.note.read('spec')"));
        assert!(
            tc.input.get("arguments").is_none(),
            "unwrapped input must not retain the nested arguments object"
        );
        assert!(tc.input.get("server").is_none());
        assert!(tc.input.get("tool").is_none());
    }

    #[test]
    fn codex_unwrap_preserves_acp_title_and_keeps_other_server_names() {
        // `_acpTitle` on the outer object rides the unwrap; a server other
        // than workspace-mcp has no affix to strip, so the derived name stays
        // `{server}_{tool}`.
        let call = ToolCall::new("t1", "list_issues")
            .kind(ToolKind::Other)
            .raw_input(json!({
                "arguments": { "repo": "intent-hq/monorepo" },
                "server": "github",
                "tool": "list_issues",
                "_acpTitle": "List issues",
            }));
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(call)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "github_list_issues");
        assert_eq!(tc.input["repo"], json!("intent-hq/monorepo"));
        assert_eq!(tc.input["_acpTitle"], json!("List issues"));
    }

    #[test]
    fn foreign_mcp_tool_with_code_summary_arguments_never_claims_pending_attachments() {
        // intent-hq/intent#4491 negative control across the mapper and the
        // §7.1 registry: a non-workspace_api tool completing while a batch is
        // pending must not claim it, even when its arguments are shaped
        // `{ code, summary }`. Codex `server`/`tool` metadata and namespaced
        // titles are authoritative over the input-shape rule — in the mapper
        // AND at the registry's input-shape claim gate, which the transcript
        // writer feeds only for calls the mapper did NOT identify
        // authoritatively (`name_authoritative`). The titles here equal the
        // model-authored `summary` on purpose: nothing constrains a summary
        // from matching the title, and the codex unwrap strips `server`/`tool`
        // from the recorded input, so the input alone cannot tell these
        // frames from auggie's.
        use intent_core::turn_attachments::{
            AttachmentPolicy, TurnAttachment, TurnAttachmentRegistry,
        };
        use intent_core::AgentId;

        // What the transcript writer hands the claim gate.
        let gate_input = |tc: &session::MappedToolCall| {
            (!tc.name_authoritative).then(|| {
                let mut input = tc.input.clone();
                input["_acpTitle"] = json!(tc.title);
                input
            })
        };
        let reg = TurnAttachmentRegistry::new();
        let agent = AgentId::from_string("agent-4491");
        let pending = || TurnAttachment {
            id: "tar-4491".to_string(),
            policy: AttachmentPolicy::AtToolResult,
            mime_type: "application/vnd.intent.proposal+json".to_string(),
            uri: "intent-proposal://workspace-create/x".to_string(),
            name: "Create workspace".to_string(),
            text: "{}".to_string(),
        };
        let args = |summary: &str| json!({ "code": "print(1)", "summary": summary });
        let garbled = json!({ "output": "ok" });

        let codex = ToolCall::new("t1", "Run Python")
            .kind(ToolKind::Execute)
            .raw_input(json!({
                "arguments": args("Run Python"),
                "server": "python",
                "tool": "execute",
            }));
        let claude = ToolCall::new("t2", "mcp__python__execute")
            .kind(ToolKind::Execute)
            .raw_input(args("mcp__python__execute"));
        let codex_title = ToolCall::new("t3", "mcp.python.execute")
            .kind(ToolKind::Execute)
            .raw_input(args("mcp.python.execute"));
        for call in [codex, claude, codex_title] {
            let title = call.title.clone();
            let MappedUpdate::ToolCall(tc) =
                session::map_session_update(&SessionUpdate::ToolCall(call)).unwrap()
            else {
                panic!("expected tool call");
            };
            assert_eq!(tc.tool_name, "python_execute", "title={title}");
            assert!(tc.name_authoritative, "title={title}");
            assert!(
                intent_core::is_workspace_api_input(&tc.input),
                "the unwrapped input is indistinguishable from auggie's: title={title}"
            );
            let input = gate_input(&tc);
            assert!(input.is_none(), "title={title}");
            reg.register(&agent, pending());
            assert!(
                reg.claim_at_tool_result(&agent, Some(&garbled), &tc.tool_name, input.as_ref())
                    .is_empty(),
                "foreign tool {title} must not claim the pending batch"
            );
            // The batch is still there for the daemon's own tool.
            assert_eq!(
                reg.claim_at_tool_result(&agent, Some(&garbled), "workspace_api", None)
                    .len(),
                1,
                "title={title}"
            );
        }

        // Positive control on the same registry: the auggie-shaped frame
        // (prose title, `{ code, summary }` input) resolves to workspace_api
        // and does claim.
        let auggie = ToolCall::new("t4", "Propose the follow-up")
            .kind(ToolKind::Other)
            .raw_input(json!({
                "code": "return { ok: true }",
                "summary": "Propose the follow-up",
            }));
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(auggie)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "workspace_api");
        assert!(!tc.name_authoritative);
        let input = gate_input(&tc);
        assert!(input.is_some());
        reg.register(&agent, pending());
        assert_eq!(
            reg.claim_at_tool_result(&agent, Some(&garbled), &tc.tool_name, input.as_ref())
                .len(),
            1
        );
        // Second line of defense: were the name ever recorded as the prose
        // title again, the same identifier-less input still opens the gate.
        reg.register(&agent, pending());
        assert_eq!(
            reg.claim_at_tool_result(&agent, Some(&garbled), &tc.title, input.as_ref())
                .len(),
            1
        );
    }

    #[test]
    fn non_codex_shapes_pass_through_verbatim() {
        // `arguments` not an object → no unwrap.
        let array_args = json!({
            "arguments": ["not", "an", "object"],
            "server": "workspace-mcp",
            "tool": "workspace_api",
        });
        let call = ToolCall::new("t1", "Some tool")
            .kind(ToolKind::Other)
            .raw_input(array_args.clone());
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(call)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.input, array_args);
        assert_eq!(tc.tool_name, "Some tool");

        // Missing `tool` → no unwrap.
        let no_tool = json!({ "arguments": { "a": 1 }, "server": "workspace-mcp" });
        let call = ToolCall::new("t2", "Some tool")
            .kind(ToolKind::Other)
            .raw_input(no_tool.clone());
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(call)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.input, no_tool);

        // Missing `server` → no unwrap.
        let no_server = json!({ "arguments": { "a": 1 }, "tool": "workspace_api" });
        let call = ToolCall::new("t3", "Some tool")
            .kind(ToolKind::Other)
            .raw_input(no_server.clone());
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCall(call)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.input, no_server);
    }

    #[test]
    fn codex_unwrap_applies_to_tool_call_updates() {
        // Sparse updates may re-deliver the raw input; the same unwrap must
        // apply on the `tool_call_update` path.
        let update = ToolCallUpdate::new(
            "t1",
            ToolCallUpdateFields::new()
                .status(ToolCallStatus::Completed)
                .raw_input(json!({
                    "arguments": { "summary": "Read spec", "code": "return 1" },
                    "server": "workspace-mcp",
                    "tool": "workspace_api",
                    "_acpTitle": "Workspace API",
                })),
        );
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCallUpdate(update)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.tool_name, "workspace_api");
        assert_eq!(tc.status, "completed");
        assert_eq!(tc.input["summary"], json!("Read spec"));
        assert_eq!(tc.input["code"], json!("return 1"));
        assert_eq!(tc.input["_acpTitle"], json!("Workspace API"));
        assert!(tc.input.get("arguments").is_none());

        // Non-codex update input passes through verbatim.
        let plain = ToolCallUpdate::new(
            "t2",
            ToolCallUpdateFields::new().raw_input(json!({ "arguments": "text", "tool": "x" })),
        );
        let MappedUpdate::ToolCall(tc) =
            session::map_session_update(&SessionUpdate::ToolCallUpdate(plain)).unwrap()
        else {
            panic!("expected tool call");
        };
        assert_eq!(tc.input, json!({ "arguments": "text", "tool": "x" }));
    }

    /// `agent_thought_chunk` travels the same path as a message chunk with the
    /// `thought` marker set (Zed's `is_thought`), carrying the extracted text.
    #[test]
    fn maps_thought_chunk_with_thought_marker() {
        let thought =
            SessionUpdate::AgentThoughtChunk(agent_client_protocol::schema::v1::ContentChunk::new(
                ContentBlock::Text(TextContent::new("thinking")),
            ));
        assert_eq!(
            session::map_session_update(&thought),
            Some(MappedUpdate::Chunk {
                content: json!("thinking"),
                text: Some("thinking".to_string()),
                thought: true,
            })
        );
    }

    #[test]
    fn unmapped_variants_return_none() {
        let plan: SessionUpdate = serde_json::from_value(json!({
            "sessionUpdate": "plan",
            "entries": []
        }))
        .expect("plan update deserializes");
        assert_eq!(session::map_session_update(&plan), None);
    }

    #[test]
    fn map_notification_parses_session_update() {
        let note = SessionNotification::new(
            "acp-session-1",
            SessionUpdate::AgentMessageChunk(agent_client_protocol::schema::v1::ContentChunk::new(
                ContentBlock::Text(TextContent::new("hi")),
            )),
        );
        let incoming = IncomingNotification {
            method: "session/update".to_string(),
            params: serde_json::to_value(&note).unwrap(),
        };
        assert_eq!(
            session::map_notification(&incoming),
            Some(MappedUpdate::Chunk {
                content: json!("hi"),
                text: Some("hi".to_string()),
                thought: false,
            })
        );

        let other = IncomingNotification {
            method: "session/other".to_string(),
            params: json!({}),
        };
        assert_eq!(session::map_notification(&other), None);
    }

    /// `usage_update` maps to [`MappedUpdate::Usage`] carrying the required
    /// context-occupancy fields (`used`/`size`, intent-hq/intent#3797) plus
    /// the `cost` object when reported (§5.23) — a cost-less provider must
    /// never fabricate a zero cost figure.
    #[test]
    fn usage_update_maps_used_size_and_optional_cost() {
        let with_cost: SessionUpdate = serde_json::from_value(json!({
            "sessionUpdate": "usage_update",
            "used": 53_000,
            "size": 200_000,
            "cost": { "amount": 1.25, "currency": "USD" }
        }))
        .expect("usage_update with cost deserializes");
        assert_eq!(
            session::map_session_update(&with_cost),
            Some(MappedUpdate::Usage(session::MappedUsage {
                used: 53_000,
                size: 200_000,
                cost: Some(session::MappedUsageCost {
                    amount: 1.25,
                    currency: "USD".to_string(),
                }),
            }))
        );

        let without_cost: SessionUpdate = serde_json::from_value(json!({
            "sessionUpdate": "usage_update",
            "used": 53_000,
            "size": 200_000
        }))
        .expect("usage_update without cost deserializes");
        assert_eq!(
            session::map_session_update(&without_cost),
            Some(MappedUpdate::Usage(session::MappedUsage {
                used: 53_000,
                size: 200_000,
                cost: None,
            }))
        );
    }

    /// `available_commands_update` reports whether `compact` is advertised
    /// (intent-hq/intent#10787): claude-code, codex, pi and antigravity list
    /// it; cursor and opencode do not. Other notifications are `None`.
    #[test]
    fn advertised_compact_command_reads_the_command_list() {
        let commands = |names: &[&str]| IncomingNotification {
            method: "session/update".to_string(),
            params: json!({
                "sessionId": "s",
                "update": {
                    "sessionUpdate": "available_commands_update",
                    "availableCommands": names
                        .iter()
                        .map(|n| json!({ "name": n, "description": "", "input": null }))
                        .collect::<Vec<_>>(),
                },
            }),
        };
        assert_eq!(
            session::advertised_compact_command(&commands(&["goal", "compact", "review"])),
            Some(true)
        );
        assert_eq!(
            session::advertised_compact_command(&commands(&["init", "review"])),
            Some(false)
        );
        assert_eq!(
            session::advertised_compact_command(&commands(&[])),
            Some(false)
        );
        let usage = IncomingNotification {
            method: "session/update".to_string(),
            params: json!({
                "sessionId": "s",
                "update": { "sessionUpdate": "usage_update", "used": 1, "size": 2 },
            }),
        };
        assert_eq!(session::advertised_compact_command(&usage), None);
    }
}

/// Agent→BE MCP server, config conversions, env baseline/redaction, and the
/// per-agent-type tool denylist (§6.8 / §18.4 `DoD`).
mod mcp_tests {
    use std::ffi::OsStr;
    use std::path::Path;
    use std::sync::{Arc, Mutex};

    use intent_core::{
        AgentCreateExtra, AgentId, BoxFuture, Error, GitAgentCommitResult, Note, NoteAddInput,
        NoteAddResult, NoteCreate, NoteCreateResult, NoteId, Result, TaskAssignAgentResult,
        TaskGetMyTaskResult, TaskMetadata, TaskStatus, TaskSubtask, WorkspaceApi, WorkspaceId,
    };
    use serde_json::{json, Value};

    use crate::mcp_config::{
        apply_baseline_env_to_stdio_servers, normalize_mcp_servers,
        normalize_spaced_bridge_command, to_acp_mcp_servers, to_acp_session_mcp_servers,
        to_auggie_mcp_config, to_claude_mcp_json, to_codex_mcp_overrides, to_opencode_mcp_config,
        NormalizedMcpServer,
    };
    use crate::mcp_env::{
        build_baseline_mcp_env, is_likely_secret_env_key, merge_mcp_env,
        redact_mcp_env_for_logging, EnvMap, REDACTED_VALUE,
    };
    use crate::tool_restrictions::{
        get_tool_denylist_for_agent_type, AGENT_CREATION_TOOLS, SUBAGENT_TOOLS,
    };
    use crate::WorkspaceMcpServer;

    /// A `WorkspaceApi` that records the `add_to_note` calls it receives so a tool
    /// call through the MCP server can be observed as a state change.
    /// A recorded `git_agent_commit` call: (message, `agent_id`, `linked_note_id`).
    type CommitRecord = (String, Option<String>, Option<String>);
    /// A recorded `agent_create` call:
    /// (name, specialist, `parent_agent_id`, `idempotency_key`, metadata).
    type AgentCreateRecord = (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<Value>,
    );

    #[derive(Default)]
    pub(super) struct MockApi {
        pub(super) added: Mutex<Vec<(String, String)>>,
        pub(super) committed: Mutex<Vec<CommitRecord>>,
        /// Recorded `create_note` calls: (title, `idempotency_key`).
        pub(super) created: Mutex<Vec<(String, Option<String>)>>,
        pub(super) agent_creates: Mutex<Vec<AgentCreateRecord>>,
        /// Recorded `agent_send_message` calls: (`agent_id`, content).
        pub(super) sent: Mutex<Vec<(String, String)>>,
        /// Recorded `assign_agent` calls: (`note_id`, `agent_id`).
        pub(super) assigned: Mutex<Vec<(String, String)>>,
        /// Recorded `agent_watch_completion` calls: (`parent_id`, `child_id`).
        pub(super) watched: Mutex<Vec<(String, String)>>,
        /// Recorded `agent_watch_completion_for_sender` calls: (`caller_id`, `target_id`).
        pub(super) sender_watched: Mutex<Vec<(String, String)>>,
        /// Recorded `get_my_task` calls: `task_note_id`.
        pub(super) get_my_task_calls: Mutex<Vec<String>>,
    }

    impl WorkspaceApi for MockApi {
        fn create_note(
            &self,
            workspace_id: WorkspaceId,
            input: NoteCreate,
            idempotency_key: Option<String>,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<NoteCreateResult>> {
            self.created
                .lock()
                .unwrap()
                .push((input.title.clone(), idempotency_key));
            Box::pin(async move {
                Ok(NoteCreateResult {
                    note: Note {
                        id: NoteId::from_string("n-created"),
                        workspace_id,
                        title: input.title,
                        content: input.content.unwrap_or_default(),
                        content_type: intent_core::ContentType::default(),
                        tags: input.tags.unwrap_or_default(),
                        is_pinned: false,
                        is_archived: false,
                        is_default: false,
                        parent_id: None,
                        visibility: intent_core::NoteVisibility::default(),
                        metadata: intent_core::NoteMetadata::default(),
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        rev: 0,
                        updated_at: "2026-01-01T00:00:00Z".to_string(),
                    },
                    converted_count: 0,
                    created_task_note_ids: Vec::new(),
                    created_tasks: Vec::new(),
                    warnings: Vec::new(),
                })
            })
        }

        fn list_notes<'a>(
            &'a self,
            _workspace_id: &'a WorkspaceId,
        ) -> BoxFuture<'a, Result<Vec<Note>>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn git_agent_commit(
            &self,
            _workspace_id: WorkspaceId,
            message: String,
            agent_id: Option<AgentId>,
            linked_note_id: Option<NoteId>,
            _files: Option<Vec<String>>,
            _user_requested: bool,
            _git_root_id: Option<intent_core::WorkspaceGitRootId>,
        ) -> BoxFuture<'_, Result<GitAgentCommitResult>> {
            self.committed.lock().unwrap().push((
                message,
                agent_id.as_ref().map(|a| a.as_str().to_string()),
                linked_note_id.as_ref().map(|n| n.as_str().to_string()),
            ));
            Box::pin(async move {
                Ok(GitAgentCommitResult {
                    hash: "deadbeef".to_string(),
                    files: vec!["a.txt".to_string()],
                    file_count: 1,
                    saved_to: intent_core::CommitSavedTo::Workspace,
                })
            })
        }

        fn add_to_note(
            &self,
            _workspace_id: WorkspaceId,
            note_id: NoteId,
            input: NoteAddInput,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<NoteAddResult>> {
            self.added
                .lock()
                .unwrap()
                .push((note_id.to_string(), input.content.clone()));
            Box::pin(async move {
                let len = input.content.len();
                Ok(NoteAddResult {
                    ok: true,
                    note_id,
                    added_length: len,
                    total_length: len,
                    position: "at end".to_string(),
                    old_content: String::new(),
                    new_content: input.content,
                    converted_count: 0,
                    created_task_note_ids: Vec::new(),
                    created_tasks: Vec::new(),
                    warnings: Vec::new(),
                })
            })
        }

        fn agent_create(
            &self,
            _workspace_id: WorkspaceId,
            name: Option<String>,
            _model: Option<String>,
            specialist_id: Option<String>,
            parent_agent_id: Option<AgentId>,
            idempotency_key: Option<String>,
            extra: AgentCreateExtra,
        ) -> BoxFuture<'_, Result<Value>> {
            self.agent_creates.lock().unwrap().push((
                name.clone(),
                specialist_id,
                parent_agent_id.as_ref().map(|a| a.as_str().to_string()),
                idempotency_key,
                extra.metadata,
            ));
            Box::pin(async move {
                Ok(json!({
                    "agent": { "id": "agent-child", "name": name.unwrap_or_default() }
                }))
            })
        }

        fn agent_send_message(
            &self,
            _workspace_id: WorkspaceId,
            agent_id: AgentId,
            content: String,
            _message_id: Option<String>,
            _image_blocks: Option<Value>,
            _file_blocks: Option<Value>,
            _priority: Option<String>,
            _note_ids: Option<Value>,
            _stdin_context: Option<String>,
            _context_references: Option<Value>,
            _message_metadata: Option<Value>,
            _origin: intent_core::MessageOrigin,
        ) -> BoxFuture<'_, Result<Value>> {
            self.sent
                .lock()
                .unwrap()
                .push((agent_id.as_str().to_string(), content));
            Box::pin(async { Ok(json!({ "ok": true })) })
        }

        fn assign_agent(
            &self,
            _workspace_id: WorkspaceId,
            note_id: NoteId,
            agent_id: String,
            _force: Option<bool>,
        ) -> BoxFuture<'_, Result<TaskAssignAgentResult>> {
            self.assigned
                .lock()
                .unwrap()
                .push((note_id.as_str().to_string(), agent_id.clone()));
            Box::pin(async move {
                Ok(TaskAssignAgentResult {
                    ok: true,
                    note_id,
                    agent_id: AgentId::from_string(agent_id),
                })
            })
        }

        fn agent_watch_completion(
            &self,
            _workspace_id: WorkspaceId,
            parent_agent_id: AgentId,
            child_agent_id: AgentId,
        ) -> BoxFuture<'_, Result<Value>> {
            self.watched.lock().unwrap().push((
                parent_agent_id.as_str().to_string(),
                child_agent_id.as_str().to_string(),
            ));
            Box::pin(async { Ok(json!({ "ok": true, "subscriptionId": "sub-watch-1" })) })
        }

        fn agent_watch_completion_for_sender(
            &self,
            _workspace_id: WorkspaceId,
            caller_agent_id: AgentId,
            target_agent_id: AgentId,
        ) -> BoxFuture<'_, Result<Value>> {
            self.sender_watched.lock().unwrap().push((
                caller_agent_id.as_str().to_string(),
                target_agent_id.as_str().to_string(),
            ));
            Box::pin(async { Ok(json!({ "ok": true, "subscriptionId": "sub-sender-1" })) })
        }

        fn agent_send_to_task(
            &self,
            _workspace_id: WorkspaceId,
            _task_note_id: NoteId,
            _message: String,
            _priority: Option<String>,
            _message_metadata: Option<Value>,
        ) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async {
                Ok(json!({ "ok": true, "agentId": "agent-assignee", "result": { "ok": true } }))
            })
        }

        fn get_my_task(
            &self,
            _workspace_id: WorkspaceId,
            task_note_id: NoteId,
        ) -> BoxFuture<'_, Result<TaskGetMyTaskResult>> {
            let key = task_note_id.as_str().to_string();
            self.get_my_task_calls.lock().unwrap().push(key.clone());
            Box::pin(async move {
                if key == "task-missing" {
                    // Mirrors the services impl: an unknown id is NotFound.
                    return Err(Error::NotFound("task note task-missing".to_string()));
                }
                let task = TaskMetadata {
                    status: TaskStatus::InProgress,
                    assigned_agent_ids: vec![AgentId::from_string("agent-77")],
                    acceptance_criteria: vec!["criterion-a".to_string()],
                    estimated_effort: Some("small".to_string()),
                    ..TaskMetadata::default()
                };
                Ok(TaskGetMyTaskResult {
                    note_id: task_note_id.clone(),
                    title: "My Task".to_string(),
                    content: "task body".to_string(),
                    status: TaskStatus::InProgress,
                    parent_id: Some(NoteId::from_string("spec")),
                    subtasks: vec![TaskSubtask {
                        id: NoteId::from_string("child-1"),
                        title: "Child".to_string(),
                        status: "not_started".to_string(),
                    }],
                    assigned_agents: task.assigned_agent_ids.clone(),
                    task_metadata: task,
                    rev: 3,
                    unmet_depends_on: Vec::new(),
                })
            })
        }
    }

    fn server(api: Arc<MockApi>) -> WorkspaceMcpServer {
        WorkspaceMcpServer::new(api, WorkspaceId::from_string("ws-1"))
    }

    /// Sibling test modules build their own `MockApi` instances through this helper
    /// so the unit-test fixture lives in exactly one place.
    pub(super) fn mock_api() -> Arc<MockApi> {
        Arc::new(MockApi::default())
    }

    #[tokio::test]
    async fn initialize_advertises_protocol_and_tools() {
        let srv = server(Arc::new(MockApi::default()));
        let resp = srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }))
            .await
            .unwrap();
        assert_eq!(resp["result"]["protocolVersion"], json!("2024-11-05"));
        assert_eq!(
            resp["result"]["capabilities"]["tools"]["listChanged"],
            json!(false)
        );
    }

    // Discrete-tool dispatch tests (`add_to_note`, `git_commit`,
    // `create_agent`, `send_message_to_*`) were removed in WSAPI-8: those
    // tools are no longer registered, and their bindings are exercised
    // through `workspace_api` in the `wsapi{3,4,5,6}_bindings_tests`
    // modules. The tests below are gated out via `cfg(any())` so the file
    // history stays legible; they will be removed outright once the
    // cutover has settled.
    #[cfg(all(test, any()))]
    async fn _dead_create_agent_creates_assigns_and_starts_first_turn() {
        let api = Arc::new(MockApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("ws-1"))
            .with_caller_agent_id(Some(AgentId::from_string("agent-77")));
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 11, "method": "tools/call",
                "params": {
                    "name": "create_agent",
                    "arguments": {
                        "name": "Bug Fixer",
                        "initialMessage": "fix the bug",
                        "specialist": "implementor",
                        "taskNoteId": "n-task"
                    }
                }
            }))
            .await
            .unwrap();
        assert_eq!(resp["result"]["isError"], json!(false));
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(parsed["ok"], json!(true));
        assert_eq!(parsed["agentId"], json!("agent-child"));
        assert_eq!(parsed["name"], json!("Bug Fixer"));
        assert_eq!(parsed["subscriptionId"], json!("sub-watch-1"));

        // The create op was parent-attributed to the MCP caller, carried the
        // specialist through, and minted a fresh idempotency key.
        let creates = api.agent_creates.lock().unwrap();
        assert_eq!(creates.len(), 1);
        let (name, specialist, parent, idem, metadata) = &creates[0];
        assert_eq!(name.as_deref(), Some("Bug Fixer"));
        assert_eq!(specialist.as_deref(), Some("implementor"));
        assert_eq!(parent.as_deref(), Some("agent-77"));
        assert!(idem.is_some(), "a fresh idempotency key is minted");
        let meta = metadata.as_ref().expect("metadata block persisted");
        assert_eq!(meta["createdByAgentId"], json!("agent-77"));
        assert_eq!(meta["delegationDepth"], json!(1));
        assert_eq!(meta["initialMessage"], json!("fix the bug"));
        assert_eq!(meta["taskNoteId"], json!("n-task"));
        assert_eq!(meta["isBackground"], json!(true));
        drop(creates);

        // The child was assigned to the supplied task note…
        assert_eq!(
            *api.assigned.lock().unwrap(),
            vec![("n-task".to_string(), "agent-child".to_string())]
        );
        // …the caller was auto-subscribed to the child's completion (AS-5)…
        assert_eq!(
            *api.watched.lock().unwrap(),
            vec![("agent-77".to_string(), "agent-child".to_string())]
        );
        // …and its first turn was started via the initial message.
        assert_eq!(
            *api.sent.lock().unwrap(),
            vec![("agent-child".to_string(), "fix the bug".to_string())]
        );
    }

    #[tokio::test]
    async fn notification_yields_no_response() {
        let srv = server(Arc::new(MockApi::default()));
        let resp = srv
            .handle_message(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
            .await;
        assert!(resp.is_none());
    }

    #[tokio::test]
    async fn unknown_tool_is_rejected() {
        let srv = server(Arc::new(MockApi::default()));
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": { "name": "does_not_exist", "arguments": {} }
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32602));
    }

    #[tokio::test]
    async fn denylist_filters_workspace_api_and_blocks_calls() {
        // Pure-text background agents (commit-message here) deny the unified
        // `workspace_api` tool via `UNIFIED_WORKSPACE_TOOLS`, so the exposed
        // registry drops to empty and a tools/call attempt is refused with
        // the standard "Tool not available" error.
        let srv = WorkspaceMcpServer::for_agent_type(
            Arc::new(MockApi::default()),
            WorkspaceId::from_string("ws-1"),
            "commit-message",
        );
        let names: Vec<String> = srv
            .available_tools()
            .iter()
            .map(|t| t.name.to_string())
            .collect();
        assert!(!names.contains(&"workspace_api".to_string()));

        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": {
                    "name": "workspace_api",
                    "arguments": { "code": "return 1;", "summary": "x" }
                }
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32602));
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Tool not available"));
    }

    #[test]
    fn task_loop_denies_only_subagent_tools() {
        let deny = get_tool_denylist_for_agent_type("task-loop");
        assert_eq!(deny, SUBAGENT_TOOLS.to_vec());
        // Interactive/foreground agents are unrestricted.
        assert!(get_tool_denylist_for_agent_type("interactive").is_empty());
        // Pure text agents deny the unified workspace tool and file writes.
        let cm = get_tool_denylist_for_agent_type("commit-message");
        assert!(cm.contains(&"workspace_api"));
        assert!(cm.contains(&"str-replace-editor"));
    }

    #[test]
    fn report_to_parent_is_an_agent_creation_tool_and_denied_for_background_types() {
        // It lives in the agent-orchestration group alongside delegate/send.
        assert!(AGENT_CREATION_TOOLS.contains(&"report_to_parent"));
        // Pure-text background agents (full denylist) cannot call it.
        let cm = get_tool_denylist_for_agent_type("commit-message");
        assert!(cm.contains(&"report_to_parent"));
        // Interactive/foreground agents stay unrestricted.
        assert!(get_tool_denylist_for_agent_type("interactive").is_empty());
    }

    #[test]
    fn secret_env_detection_matches_ts() {
        for key in [
            "GITHUB_TOKEN",
            "OPENAI_API_KEY",
            "MY_SECRET",
            "AUTH_TOKEN",
            "DB_PASSWORD",
        ] {
            assert!(is_likely_secret_env_key(key), "{key} should be secret");
        }
        for key in ["PATH", "HOME", "LANG", "TOKENIZER"] {
            assert!(!is_likely_secret_env_key(key), "{key} should not be secret");
        }
    }

    #[test]
    fn baseline_env_drops_secrets_and_controlled_keys() {
        let mut parent = EnvMap::new();
        parent.insert("PATH".into(), "/usr/bin".into());
        parent.insert("HOME".into(), "/home/u".into());
        parent.insert("GITHUB_TOKEN".into(), "ghp_x".into());
        parent.insert("ELECTRON_RUN_AS_NODE".into(), "1".into());
        let baseline = build_baseline_mcp_env(&parent);
        assert_eq!(baseline.get("PATH").map(String::as_str), Some("/usr/bin"));
        assert!(baseline.contains_key("HOME"));
        assert!(!baseline.contains_key("GITHUB_TOKEN"));
        assert!(!baseline.contains_key("ELECTRON_RUN_AS_NODE"));
    }

    #[test]
    fn merge_env_later_layers_win() {
        let mut a = EnvMap::new();
        a.insert("K".into(), "1".into());
        a.insert("ONLY_A".into(), "a".into());
        let mut b = EnvMap::new();
        b.insert("K".into(), "2".into());
        let merged = merge_mcp_env(&[&a, &b]);
        assert_eq!(merged.get("K").map(String::as_str), Some("2"));
        assert_eq!(merged.get("ONLY_A").map(String::as_str), Some("a"));
    }

    #[test]
    fn redaction_masks_env_and_header_values() {
        let config = json!({
            "mcpServers": {
                "ws": { "command": "node", "args": ["x"], "env": { "TOKEN": "secret" } },
                "remote": { "type": "http", "url": "https://h", "headers": { "Authorization": "Bearer z" } }
            }
        });
        let redacted = redact_mcp_env_for_logging(&config);
        assert_eq!(
            redacted["mcpServers"]["ws"]["env"]["TOKEN"],
            json!(REDACTED_VALUE)
        );
        assert_eq!(redacted["mcpServers"]["ws"]["command"], json!("node"));
        assert_eq!(
            redacted["mcpServers"]["remote"]["headers"]["Authorization"],
            json!(REDACTED_VALUE)
        );
        // §11.3 secret hygiene: the raw secret values must never survive into the
        // serialized, log-bound form (keys + structure are preserved, values are not).
        let serialized = serde_json::to_string(&redacted).unwrap();
        assert!(
            !serialized.contains("secret"),
            "redacted MCP config leaked an env secret value: {serialized}"
        );
        assert!(
            !serialized.contains("Bearer z"),
            "redacted MCP config leaked a header secret value: {serialized}"
        );
    }

    #[test]
    fn opencode_permission_survives_mcp_merge() {
        use intent_providers::{build_provider_env, find_provider};
        use std::collections::BTreeMap;

        // Prepare a normalized MCP server list and its opencode `mcp` block.
        let mut servers = BTreeMap::new();
        servers.insert(
            "ws".to_string(),
            NormalizedMcpServer::Stdio {
                command: "node".into(),
                args: vec!["server.js".into()],
                env: BTreeMap::new(),
            },
        );
        let mcp_block = to_opencode_mcp_config(&servers);
        let mcp_json = serde_json::to_string(&mcp_block).unwrap();

        // Build opencode's env with the mcp block merged at spawn time — the
        // real daemon path (agent_manager passes the serialized block through
        // SpawnOptions::env_mcp_config into build_provider_env).
        let opencode = find_provider("opencode").unwrap();
        let env = build_provider_env(opencode, Some("claude-sonnet-4"), None, Some(&mcp_json));
        let config_content = env
            .get("OPENCODE_CONFIG_CONTENT")
            .expect("OPENCODE_CONFIG_CONTENT must be set");

        let config: Value = serde_json::from_str(config_content)
            .expect("OPENCODE_CONFIG_CONTENT must be valid JSON");

        // Assert: permission.task=deny must still be present after the merge
        assert_eq!(
            config["permission"]["task"],
            json!("deny"),
            "permission.task=deny must survive workspace-MCP merge"
        );
        assert_eq!(
            config["model"],
            json!("claude-sonnet-4"),
            "model must survive workspace-MCP merge"
        );
        // And the mcp block should be populated
        assert!(
            config["mcp"]["ws"].is_object(),
            "mcp.ws server config should be present"
        );
    }

    fn stdio_servers() -> Value {
        json!({
            "ws": { "command": "node", "args": ["server.js"], "env": { "A": "1" } },
            "remote": { "type": "sse", "url": "https://h", "headers": { "X": "y" } }
        })
    }

    #[test]
    fn normalize_and_convert_to_provider_formats() {
        let normalized = normalize_mcp_servers(&stdio_servers());
        assert!(matches!(
            normalized.get("ws"),
            Some(NormalizedMcpServer::Stdio { .. })
        ));

        let acp = to_acp_mcp_servers(&normalized);
        let ws = acp.iter().find(|s| s["name"] == json!("ws")).unwrap();
        assert_eq!(ws["command"], json!("node"));
        assert_eq!(ws["env"], json!([{ "name": "A", "value": "1" }]));

        let opencode = to_opencode_mcp_config(&normalized);
        assert_eq!(opencode["ws"]["type"], json!("local"));
        assert_eq!(opencode["ws"]["command"], json!(["node", "server.js"]));

        let claude = to_claude_mcp_json(&normalized);
        assert_eq!(claude["mcpServers"]["ws"]["type"], json!("stdio"));

        let auggie = to_auggie_mcp_config(&normalized);
        assert_eq!(auggie["mcpServers"]["ws"]["command"], json!("node"));

        let codex = to_codex_mcp_overrides(&normalized);
        assert!(codex
            .iter()
            .any(|o| o.key == "mcp_servers.ws.command" && o.toml_value == "\"node\""));
        assert!(codex.iter().any(|o| o.key == "mcp_servers.ws.enabled"));
    }

    /// The typed `session/new` `mcpServers` list serializes to the same wire
    /// shape as [`to_acp_mcp_servers`]: stdio entries untagged (no `type`
    /// field) with `{ name, value }` env pairs, remotes tagged `http`/`sse`
    /// with `{ name, value }` header pairs.
    #[test]
    fn typed_session_mcp_servers_match_acp_wire_shape() {
        let normalized = normalize_mcp_servers(&stdio_servers());
        let typed = to_acp_session_mcp_servers(&normalized);
        assert_eq!(typed.len(), 2);

        let wire: Vec<Value> = typed
            .iter()
            .map(|s| serde_json::to_value(s).unwrap())
            .collect();
        let ws = wire.iter().find(|s| s["name"] == json!("ws")).unwrap();
        assert!(
            ws.get("type").is_none(),
            "stdio entries serialize untagged (no `type` field): {ws}"
        );
        assert_eq!(ws["command"], json!("node"));
        assert_eq!(ws["args"], json!(["server.js"]));
        assert_eq!(ws["env"], json!([{ "name": "A", "value": "1" }]));

        let remote = wire.iter().find(|s| s["name"] == json!("remote")).unwrap();
        assert_eq!(remote["type"], json!("sse"));
        assert_eq!(remote["url"], json!("https://h"));
        assert_eq!(remote["headers"], json!([{ "name": "X", "value": "y" }]));

        // Pin the parity invariant directly: the two converters are parallel
        // implementations of the same wire shape, so serialized output must be
        // byte-equivalent (Value equality is key-order-insensitive).
        assert_eq!(
            wire,
            to_acp_mcp_servers(&normalized),
            "typed converter must not drift from to_acp_mcp_servers"
        );
    }

    #[test]
    fn baseline_env_injected_into_stdio_servers_existing_wins() {
        let normalized = normalize_mcp_servers(&stdio_servers());
        let mut baseline = EnvMap::new();
        baseline.insert("PATH".into(), "/usr/bin".into());
        baseline.insert("A".into(), "baseline".into());
        let injected = apply_baseline_env_to_stdio_servers(&normalized, &baseline);
        let NormalizedMcpServer::Stdio { env, .. } = injected.get("ws").unwrap() else {
            panic!("ws is stdio");
        };
        assert_eq!(env.get("PATH").map(String::as_str), Some("/usr/bin"));
        // Server's own env wins over the baseline.
        assert_eq!(env.get("A").map(String::as_str), Some("1"));
        // Remote servers are untouched.
        assert!(matches!(
            injected.get("remote"),
            Some(NormalizedMcpServer::Sse { .. })
        ));
    }

    /// Spaced bridge path (monorepo#1049): the command becomes the basename
    /// and the PATH override prepends the parent dir to the inherited PATH so
    /// the server-env-wins baseline merge never loses the inherited PATH.
    #[test]
    fn spaced_bridge_path_uses_basename_and_prepends_parent_to_path() {
        let inherited = std::env::join_paths([Path::new("/usr/bin"), Path::new("/bin")]).unwrap();
        let (command, path) = normalize_spaced_bridge_command(
            Path::new("/opt/App Support/bin/intentd"),
            Some(inherited.as_os_str()),
        );
        assert_eq!(command, "intentd");
        let expected = std::env::join_paths([
            Path::new("/opt/App Support/bin"),
            Path::new("/usr/bin"),
            Path::new("/bin"),
        ])
        .unwrap();
        assert_eq!(path.as_deref(), Some(&*expected.to_string_lossy()));
    }

    #[test]
    fn spaced_bridge_path_without_inherited_path_is_parent_only() {
        let (command, path) =
            normalize_spaced_bridge_command(Path::new("/opt/App Support/bin/intentd"), None);
        assert_eq!(command, "intentd");
        assert_eq!(path.as_deref(), Some("/opt/App Support/bin"));
    }

    /// Empty inherited-PATH segments (e.g. an empty `PATH` string) must be
    /// dropped, not joined as trailing separators that would implicitly add
    /// the current directory to lookup on Unix.
    #[test]
    fn spaced_bridge_path_drops_empty_inherited_path_segments() {
        let (command, path) = normalize_spaced_bridge_command(
            Path::new("/opt/App Support/bin/intentd"),
            Some(OsStr::new("")),
        );
        assert_eq!(command, "intentd");
        assert_eq!(path.as_deref(), Some("/opt/App Support/bin"));
    }

    /// Whitespace-free bridge path stays verbatim with no PATH override.
    #[test]
    fn unspaced_bridge_path_is_left_verbatim() {
        let inherited = std::env::join_paths([Path::new("/usr/bin"), Path::new("/bin")]).unwrap();
        let (command, path) = normalize_spaced_bridge_command(
            Path::new("/usr/local/bin/intentd"),
            Some(inherited.as_os_str()),
        );
        assert_eq!(command, "/usr/local/bin/intentd");
        assert_eq!(path, None);
    }

    /// A relative spaced path can't be normalized: the prepended parent dir
    /// would resolve against the launcher child's cwd, not the daemon's.
    #[test]
    fn relative_spaced_bridge_path_falls_back_to_verbatim_command() {
        let (command, path) = normalize_spaced_bridge_command(
            Path::new("my dir/intentd"),
            Some(OsStr::new("/usr/bin")),
        );
        assert_eq!(command, "my dir/intentd");
        assert_eq!(path, None);
    }

    /// A spaced basename can't be fixed by PATH lookup — keep the absolute
    /// path verbatim rather than emitting a still-broken command.
    #[test]
    fn spaced_basename_falls_back_to_verbatim_command() {
        let (command, path) = normalize_spaced_bridge_command(
            Path::new("/usr/local/bin/intent daemon"),
            Some(OsStr::new("/usr/bin")),
        );
        assert_eq!(command, "/usr/local/bin/intent daemon");
        assert_eq!(path, None);
    }
}

/// Client-served handler tests: fs sandbox + events, permission resolve/timeout,
/// and the terminal stub (§6.7 / PROTOCOL §8 `DoD`).
mod client_served_tests {
    use super::*;

    use std::sync::{Arc, Mutex};

    use intent_core::{AgentId, BoxFuture, WorkspaceId};
    use tokio::io::DuplexStream;

    use crate::permission::{PermissionOutcome, PermissionPolicy, PermissionRegistry};
    use crate::transport::IncomingRequest;
    use crate::{ClientRequestHandler, EventSink, FileService, SinkEvent};

    /// Records every event published through the sink for assertions.
    #[derive(Default)]
    struct MockSink {
        events: Mutex<Vec<SinkEvent>>,
    }

    impl MockSink {
        fn types(&self) -> Vec<String> {
            self.events
                .lock()
                .unwrap()
                .iter()
                .map(|e| e.event_type.clone())
                .collect()
        }

        fn last_of(&self, event_type: &str) -> Option<Value> {
            self.events
                .lock()
                .unwrap()
                .iter()
                .rfind(|e| e.event_type == event_type)
                .map(|e| e.data.clone())
        }
    }

    impl EventSink for MockSink {
        fn publish(&self, event: SinkEvent) -> BoxFuture<'_, ()> {
            Box::pin(async move {
                self.events.lock().unwrap().push(event);
            })
        }
    }

    /// A unique, freshly created temp directory for sandbox tests; removed
    /// when the returned guard drops.
    fn temp_dir() -> tempfile::TempDir {
        super::test_temp_dir("intent-acp-test-")
    }

    /// Wire a `Connection` whose agent→client requests land on `req_rx`. Returns
    /// the connection, the request receiver, the agent-side writer (to send
    /// requests), and a buffered reader over the agent-side stdin (to read the
    /// handler's responses).
    fn connect_handler() -> (
        Connection,
        mpsc::UnboundedReceiver<IncomingRequest>,
        DuplexStream,
        BufReader<DuplexStream>,
    ) {
        let (c2a_client, c2a_agent) = tokio::io::duplex(16 * 1024);
        let (a2c_agent, a2c_client) = tokio::io::duplex(16 * 1024);
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let hooks = ConnectionHooks {
            requests: Some(req_tx),
            ..Default::default()
        };
        let conn = Connection::new(c2a_client, a2c_client, None, hooks);
        (conn, req_rx, a2c_agent, BufReader::new(c2a_agent))
    }

    fn build_handler(
        root: &std::path::Path,
        policy: PermissionPolicy,
        sink: Arc<MockSink>,
        registry: PermissionRegistry,
    ) -> (ClientRequestHandler, Arc<PermissionRegistry>) {
        let registry = Arc::new(registry);
        let handler = ClientRequestHandler::new(
            WorkspaceId::from_string("ws-1"),
            AgentId::from_string("agent-1"),
            "auggie",
            FileService::new(root),
            registry.clone(),
            policy,
            sink,
        );
        (handler, registry)
    }

    async fn send(
        writer: &mut DuplexStream,
        req_rx: &mut mpsc::UnboundedReceiver<IncomingRequest>,
        id: i64,
        method: &str,
        params: Value,
    ) -> IncomingRequest {
        let frame = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        writer
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .unwrap();
        writer.flush().await.unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            req_rx.recv(),
        )
        .await
        .unwrap()
        .unwrap()
    }

    async fn read_frame(reader: &mut BufReader<DuplexStream>) -> Value {
        let mut line = String::new();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            reader.read_line(&mut line),
        )
        .await
        .unwrap()
        .unwrap();
        serde_json::from_str(line.trim()).unwrap()
    }

    #[test]
    fn sandbox_rejects_traversal_but_allows_in_scope() {
        let root = temp_dir();
        let svc = FileService::new(root.path());
        // §11.3 path sandboxing: every shape of `..` escape outside the worktree
        // must be rejected, including nested and trailing traversal that lexically
        // climbs above the root.
        for escape in [
            "../escape.txt",
            "../../escape.txt",
            "sub/../../escape.txt",
            "a/b/../../../escape.txt",
            "./../escape.txt",
        ] {
            assert!(
                svc.resolve(std::path::Path::new(escape)).is_err(),
                "traversal `{escape}` must escape the worktree and be rejected"
            );
        }
        assert!(
            svc.resolve(std::path::Path::new("/etc/passwd")).is_err(),
            "absolute path outside the worktree is rejected"
        );
        // In-scope `..` that stays within the root resolves and stays inside it.
        let ok = svc.resolve(std::path::Path::new("sub/ok.txt")).unwrap();
        assert!(
            ok.starts_with(root.path()),
            "in-scope path resolves inside root"
        );
        let in_scope = svc
            .resolve(std::path::Path::new("a/b/../c.txt"))
            .expect("in-bounds traversal resolves");
        assert!(
            in_scope.starts_with(root.path()),
            "traversal that stays within the root remains sandboxed"
        );
    }

    #[test]
    fn headless_policy_default_denies_destructive_and_medium() {
        use crate::permission::{assess_risk_level, RiskLevel};

        // §11.3 permission gating: the headless default (`AutoByRisk`) auto-allows
        // only low-risk reads and DENIES anything destructive or unclassified.
        assert_eq!(
            PermissionPolicy::AutoByRisk.auto_allow(RiskLevel::Low),
            Some(true)
        );
        assert_eq!(
            PermissionPolicy::AutoByRisk.auto_allow(RiskLevel::Medium),
            Some(false),
            "medium/unclassified prompts default-deny in headless"
        );
        assert_eq!(
            PermissionPolicy::AutoByRisk.auto_allow(RiskLevel::High),
            Some(false),
            "destructive prompts default-deny in headless"
        );
        // `DenyAll` denies every risk; `Interactive` surfaces every prompt.
        for risk in [RiskLevel::Low, RiskLevel::Medium, RiskLevel::High] {
            assert_eq!(PermissionPolicy::DenyAll.auto_allow(risk), Some(false));
            assert_eq!(PermissionPolicy::Interactive.auto_allow(risk), None);
        }
        // A representative destructive title classifies High (→ denied above).
        assert_eq!(assess_risk_level("Delete file"), RiskLevel::High);
        assert_eq!(assess_risk_level("Run command"), RiskLevel::Medium);
    }

    #[tokio::test]
    async fn write_then_read_round_trip_fires_file_changed() {
        let root = temp_dir();
        let sink = Arc::new(MockSink::default());
        let (handler, _reg) = build_handler(
            root.path(),
            PermissionPolicy::Interactive,
            sink.clone(),
            PermissionRegistry::new(),
        );
        let (conn, mut req_rx, mut writer, mut reader) = connect_handler();
        let path = root.path().join("notes/hello.txt");

        let req = send(
            &mut writer,
            &mut req_rx,
            1,
            "fs/write_text_file",
            json!({ "sessionId": "acp-1", "path": path, "content": "hi there" }),
        )
        .await;
        handler.serve(&conn, req).await.unwrap();
        let resp = read_frame(&mut reader).await;
        assert_eq!(resp["id"], json!(1));
        assert!(resp.get("result").is_some(), "write returns a result");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "hi there");

        let changed = sink
            .last_of("file:changed")
            .expect("write fires file:changed");
        assert_eq!(changed["relativePath"], json!("notes/hello.txt"));
        assert_eq!(changed["action"], json!("create"));

        let req = send(
            &mut writer,
            &mut req_rx,
            2,
            "fs/read_text_file",
            json!({ "sessionId": "acp-1", "path": path }),
        )
        .await;
        handler.serve(&conn, req).await.unwrap();
        let resp = read_frame(&mut reader).await;
        assert_eq!(resp["result"]["content"], json!("hi there"));
    }

    /// Regression (intent-hq/monorepo#1144): `fs/write_text_file` must fully
    /// await the `file:changed` sink publish BEFORE the write response is
    /// sent, otherwise the agent can observe the write as done — and end its
    /// turn — before the attribution pipeline (which the service-layer sink
    /// awaits inside `publish`) records the change.
    ///
    /// Deterministic, no sleeps: a gated sink suspends `publish` mid-flight;
    /// cooperative yields on the current-thread runtime give the connection's
    /// background writer task every chance to flush anything already
    /// enqueued, so a single poll of the reader proves whether a response
    /// frame went out while the publish was still pending. Under the old
    /// respond-then-emit order the frame is enqueued before `publish` starts,
    /// the yields flush it, and the poll finds it — failing the test.
    #[tokio::test]
    async fn write_response_waits_for_file_changed_publish() {
        use std::future::Future;

        struct GatedSink {
            pause: Arc<intentd_test_support::PausePoint>,
            events: Mutex<Vec<SinkEvent>>,
        }
        impl EventSink for GatedSink {
            fn publish(&self, event: SinkEvent) -> BoxFuture<'_, ()> {
                Box::pin(async move {
                    self.pause.pause().await;
                    self.events.lock().unwrap().push(event);
                })
            }
        }

        let root = temp_dir();
        let sink = Arc::new(GatedSink {
            pause: intentd_test_support::PausePoint::new("file:changed publish"),
            events: Mutex::new(Vec::new()),
        });
        let handler = ClientRequestHandler::new(
            WorkspaceId::from_string("ws-1"),
            AgentId::from_string("agent-1"),
            "auggie",
            FileService::new(root.path()),
            Arc::new(PermissionRegistry::new()),
            PermissionPolicy::Interactive,
            sink.clone(),
        );
        let (conn, mut req_rx, mut writer, mut reader) = connect_handler();
        let path = root.path().join("ordered.txt");

        let req = send(
            &mut writer,
            &mut req_rx,
            7,
            "fs/write_text_file",
            json!({ "sessionId": "acp-1", "path": path, "content": "attributed" }),
        )
        .await;
        // Return `conn` so it outlives the serve future (dropping it closes
        // the wire before the response flushes).
        let serve = tokio::spawn(async move {
            handler.serve(&conn, req).await.unwrap();
            conn
        });

        // Wait until the handler is inside the (suspended) sink publish.
        sink.pause.wait_reached().await;
        // Cooperative yields: let the connection's writer task flush anything
        // that was enqueued before the publish started.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        let mut line = String::new();
        {
            let read = reader.read_line(&mut line);
            tokio::pin!(read);
            let early =
                std::future::poll_fn(|cx| std::task::Poll::Ready(read.as_mut().poll(cx))).await;
            assert!(
                early.is_pending(),
                "fs/write_text_file response was sent before the file:changed \
                 publish completed (intent-hq/monorepo#1144): {line:?}"
            );
        }

        // Release the publish; only now may the response go out.
        sink.pause.release();
        let _conn = serve.await.unwrap();
        let resp = read_frame(&mut reader).await;
        assert_eq!(resp["id"], json!(7));
        assert!(resp.get("result").is_some(), "write returns a result");

        let events = sink.events.lock().unwrap();
        assert_eq!(events.len(), 1, "exactly one sink publish");
        assert_eq!(events[0].event_type, "file:changed");
    }

    fn permission_params(title: &str) -> Value {
        json!({
            "sessionId": "acp-1",
            "toolCall": { "toolCallId": "t1", "title": title, "rawInput": { "command": "x" } },
            "options": [
                { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" },
                { "optionId": "reject_once", "name": "Deny", "kind": "reject_once" }
            ]
        })
    }

    #[tokio::test]
    async fn permission_request_resolves_via_registry() {
        let root = temp_dir();
        let sink = Arc::new(MockSink::default());
        let (handler, registry) = build_handler(
            root.path(),
            PermissionPolicy::Interactive,
            sink.clone(),
            PermissionRegistry::new(),
        );
        let (conn, mut req_rx, mut writer, mut reader) = connect_handler();

        let req = send(
            &mut writer,
            &mut req_rx,
            7,
            "session/request_permission",
            permission_params("Write file"),
        )
        .await;

        let handler = Arc::new(handler);
        let conn = Arc::new(conn);
        let task = {
            let handler = handler.clone();
            let conn = conn.clone();
            tokio::spawn(async move { handler.serve(&conn, req).await.unwrap() })
        };

        // The prompt is registered + recoverable; resolve it from "the client".
        let request_id = loop {
            if let Some(data) = registry.pending().first() {
                break data.request_id.clone();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert!(
            registry.resolve(
                &request_id,
                PermissionOutcome::Selected {
                    option_id: "allow_once".to_string()
                }
            ),
            "registry delivers the outcome to the waiter"
        );
        task.await.unwrap();

        let resp = read_frame(&mut reader).await;
        assert_eq!(resp["result"]["outcome"]["outcome"], json!("selected"));
        assert_eq!(resp["result"]["outcome"]["optionId"], json!("allow_once"));
        assert!(registry.pending().is_empty(), "resolved prompt is removed");

        let resolved = sink.last_of("agent:permission:resolved").unwrap();
        assert_eq!(resolved["requestId"], json!(request_id));
        assert!(sink
            .types()
            .contains(&"agent:permission:request".to_string()));
    }

    /// A Codex session in a restricted sandbox still denies escalation under
    /// every headless policy, but an interactive chat asks the user instead.
    #[tokio::test]
    async fn restricted_codex_escalation_asks_only_under_interactive() {
        let modes: agent_client_protocol::schema::v1::SessionModeState = serde_json::from_value(
            json!({"currentModeId":"workspace-write","availableModes":[{"id":"workspace-write","name":"Workspace"},{"id":"read-only","name":"Read"}]}),
        )
        .unwrap();
        for policy in [
            PermissionPolicy::AllowAll,
            PermissionPolicy::AutoByRisk,
            PermissionPolicy::Interactive,
        ] {
            let root = temp_dir();
            let (handler, registry) = build_handler(
                root.path(),
                policy,
                Arc::new(MockSink::default()),
                PermissionRegistry::new(),
            );
            let (conn, mut req_rx, mut writer, mut reader) = connect_handler();
            crate::codex_sandbox::configure(&conn, "codex", "acp-1", Some(&modes));
            let req = send(
                &mut writer,
                &mut req_rx,
                13,
                "session/request_permission",
                permission_params("Run curl outside the sandbox"),
            )
            .await;
            let handler = Arc::new(handler);
            let conn = Arc::new(conn);
            let task = {
                let (handler, conn) = (handler.clone(), conn.clone());
                tokio::spawn(async move { handler.serve(&conn, req).await.unwrap() })
            };
            if policy == PermissionPolicy::Interactive {
                let request_id = loop {
                    if let Some(data) = registry.pending().first() {
                        break data.request_id.clone();
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                };
                assert!(registry.resolve(
                    &request_id,
                    PermissionOutcome::Selected {
                        option_id: "allow_once".to_string()
                    }
                ));
            }
            task.await.unwrap();
            let resp = read_frame(&mut reader).await;
            let expected = if policy == PermissionPolicy::Interactive {
                "allow_once"
            } else {
                "reject_once"
            };
            assert_eq!(
                resp["result"]["outcome"]["optionId"],
                json!(expected),
                "{policy:?}"
            );
        }
    }

    /// Cursor's own permission request shape (cursor-agent 2026.11.05-86047df):
    /// `allow-always` first would persist an allowlist entry in the user's
    /// Cursor config, so it is deliberately listed ahead of `allow-once` here.
    fn cursor_permission_params() -> Value {
        json!({
            "sessionId": "s1",
            "toolCall": { "toolCallId": "tc-1", "title": "Run git status", "kind": "execute", "status": "pending" },
            "options": [
                { "optionId": "allow-always", "name": "Allow always", "kind": "allow_always" },
                { "optionId": "allow-once", "name": "Allow once", "kind": "allow_once" },
                { "optionId": "reject-once", "name": "Reject", "kind": "reject_once" }
            ]
        })
    }

    /// With `auto_allow_once`, an auto-approved prompt answers `allow-once`;
    /// without it the legacy first-non-destructive pick is unchanged.
    #[tokio::test]
    async fn auto_allow_once_selects_the_allow_once_option() {
        for (allow_once, expected) in [(true, "allow-once"), (false, "allow-always")] {
            let root = temp_dir();
            let sink = Arc::new(MockSink::default());
            let (handler, _reg) = build_handler(
                root.path(),
                PermissionPolicy::AllowAll,
                sink.clone(),
                PermissionRegistry::new(),
            );
            let handler = handler.with_auto_allow_once(allow_once);
            let (conn, mut req_rx, mut writer, mut reader) = connect_handler();
            let req = send(
                &mut writer,
                &mut req_rx,
                11,
                "session/request_permission",
                cursor_permission_params(),
            )
            .await;
            handler.serve(&conn, req).await.unwrap();
            let resp = read_frame(&mut reader).await;
            assert_eq!(resp["result"]["outcome"]["outcome"], json!("selected"));
            assert_eq!(resp["result"]["outcome"]["optionId"], json!(expected));
        }
    }

    /// Denials keep picking the reject option even with `auto_allow_once`.
    #[tokio::test]
    async fn auto_allow_once_does_not_change_denials() {
        let root = temp_dir();
        let (handler, _reg) = build_handler(
            root.path(),
            PermissionPolicy::DenyAll,
            Arc::new(MockSink::default()),
            PermissionRegistry::new(),
        );
        let handler = handler.with_auto_allow_once(true);
        let (conn, mut req_rx, mut writer, mut reader) = connect_handler();
        let req = send(
            &mut writer,
            &mut req_rx,
            12,
            "session/request_permission",
            cursor_permission_params(),
        )
        .await;
        handler.serve(&conn, req).await.unwrap();
        let resp = read_frame(&mut reader).await;
        assert_eq!(resp["result"]["outcome"]["optionId"], json!("reject-once"));
    }

    /// `cursor/ask_question` (params carry no sessionId) is answered with the
    /// skipped outcome, never `method not found`, under every policy.
    #[tokio::test]
    async fn cursor_ask_question_is_answered_skipped() {
        for policy in [PermissionPolicy::Interactive, PermissionPolicy::AllowAll] {
            let root = temp_dir();
            let sink = Arc::new(MockSink::default());
            let (handler, _reg) =
                build_handler(root.path(), policy, sink.clone(), PermissionRegistry::new());
            let (conn, mut req_rx, mut writer, mut reader) = connect_handler();
            let req = send(
                &mut writer,
                &mut req_rx,
                13,
                crate::CURSOR_ASK_QUESTION_METHOD,
                json!({
                    "toolCallId": "ask-1",
                    "title": "Pick a framework",
                    "questions": [{
                        "id": "q1", "prompt": "Which one?", "allowMultiple": false,
                        "options": [{ "id": "a", "label": "React" }, { "id": "b", "label": "Svelte" }]
                    }]
                }),
            )
            .await;
            handler.serve(&conn, req).await.unwrap();
            let resp = read_frame(&mut reader).await;
            assert!(resp.get("error").is_none(), "{resp}");
            assert_eq!(resp["id"], json!(13));
            assert_eq!(resp["result"]["outcome"]["outcome"], json!("skipped"));
            assert!(resp["result"]["outcome"]["reason"].is_string());
            assert!(sink.types().is_empty(), "no permission prompt is raised");
        }
    }

    /// `cursor/task` (captured: sent after a native Task tool call) gets an
    /// empty success result, not `method not found`.
    #[tokio::test]
    async fn cursor_task_report_is_acknowledged_with_an_empty_result() {
        let root = temp_dir();
        let sink = Arc::new(MockSink::default());
        let (handler, _reg) = build_handler(
            root.path(),
            PermissionPolicy::AllowAll,
            sink.clone(),
            PermissionRegistry::new(),
        );
        let (conn, mut req_rx, mut writer, mut reader) = connect_handler();
        let req = send(
            &mut writer,
            &mut req_rx,
            14,
            crate::CURSOR_TASK_METHOD,
            json!({"toolCallId":"call-27e9fb5d-2f35-4699-83db-5f3c01ce559a-3\nfc_93650954-f819-9d9f-9e36-f87a8cad6bd7_0","description":"Reply with HELLO","prompt":"Your only job is to reply with exactly the word HELLO and nothing else. Do not call any tools. Do not add punctuation or explanation.","subagentType":"unspecified","model":"default","agentId":"29a69723-caee-4eb1-ae48-1b5141dea32b","durationMs":1473}),
        )
        .await;
        handler.serve(&conn, req).await.unwrap();
        let resp = read_frame(&mut reader).await;
        assert!(resp.get("error").is_none(), "{resp}");
        assert_eq!(resp["result"], json!({}));
        assert!(sink.types().is_empty());
    }

    #[tokio::test]
    async fn permission_times_out_to_cancelled() {
        let root = temp_dir();
        let sink = Arc::new(MockSink::default());
        let (handler, _reg) = build_handler(
            root.path(),
            PermissionPolicy::Interactive,
            sink.clone(),
            PermissionRegistry::with_timeout(Duration::from_millis(50)),
        );
        let (conn, mut req_rx, mut writer, mut reader) = connect_handler();

        let req = send(
            &mut writer,
            &mut req_rx,
            8,
            "session/request_permission",
            permission_params("Run command"),
        )
        .await;
        handler.serve(&conn, req).await.unwrap();
        let resp = read_frame(&mut reader).await;
        assert_eq!(resp["result"]["outcome"]["outcome"], json!("cancelled"));
        assert_eq!(
            sink.last_of("agent:permission:resolved").unwrap()["outcome"]["outcome"],
            json!("cancelled")
        );
    }

    #[tokio::test]
    async fn headless_policy_allows_reads_and_denies_destructive() {
        let root = temp_dir();
        let sink = Arc::new(MockSink::default());
        let (handler, _reg) = build_handler(
            root.path(),
            PermissionPolicy::AutoByRisk,
            sink.clone(),
            PermissionRegistry::new(),
        );
        let (conn, mut req_rx, mut writer, mut reader) = connect_handler();

        let req = send(
            &mut writer,
            &mut req_rx,
            9,
            "session/request_permission",
            permission_params("Read file"),
        )
        .await;
        handler.serve(&conn, req).await.unwrap();
        let allow = read_frame(&mut reader).await;
        assert_eq!(allow["result"]["outcome"]["optionId"], json!("allow_once"));

        let req = send(
            &mut writer,
            &mut req_rx,
            10,
            "session/request_permission",
            permission_params("Delete file"),
        )
        .await;
        handler.serve(&conn, req).await.unwrap();
        let deny = read_frame(&mut reader).await;
        assert_eq!(deny["result"]["outcome"]["optionId"], json!("reject_once"));
    }

    /// With no terminal host wired, `terminal/*` falls back to a clean
    /// "method not found" stub (the host is wired in production by the service
    /// layer; see the `acp_integration` host-backed scenario).
    #[tokio::test]
    async fn terminal_methods_return_unsupported_stub() {
        let root = temp_dir();
        let sink = Arc::new(MockSink::default());
        let (handler, _reg) = build_handler(
            root.path(),
            PermissionPolicy::Interactive,
            sink,
            PermissionRegistry::new(),
        );
        let (conn, mut req_rx, mut writer, mut reader) = connect_handler();

        let req = send(
            &mut writer,
            &mut req_rx,
            11,
            "terminal/create",
            json!({ "sessionId": "acp-1" }),
        )
        .await;
        handler.serve(&conn, req).await.unwrap();
        let resp = read_frame(&mut reader).await;
        assert_eq!(resp["error"]["code"], json!(-32601));
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("no terminal host wired"));
    }
}

/// Display / `From` coverage for `error::{AcpError, JsonRpcError}`.
mod error_tests {
    use crate::{AcpError, JsonRpcError};
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn json_rpc_error_display_format() {
        let e = JsonRpcError {
            code: -32000,
            message: "boom".to_string(),
            data: None,
        };
        assert_eq!(e.to_string(), "JSON-RPC error -32000: boom");
        // Cloned equality and Debug both exercise their derives.
        let cloned = e.clone();
        assert_eq!(cloned, e);
        assert!(format!("{e:?}").contains("boom"));
    }

    #[test]
    fn json_rpc_error_display_appends_string_data_without_quotes() {
        let e = JsonRpcError {
            code: -32603,
            message: "Internal error".to_string(),
            data: Some(json!("failed to send response, receiver dropped")),
        };
        assert_eq!(
            e.to_string(),
            "JSON-RPC error -32603: Internal error: failed to send response, receiver dropped"
        );
    }

    #[test]
    fn json_rpc_error_display_appends_object_data_as_compact_json() {
        let e = JsonRpcError {
            code: -32000,
            message: "boom".to_string(),
            data: Some(json!({"k": 1})),
        };
        assert_eq!(e.to_string(), r#"JSON-RPC error -32000: boom: {"k":1}"#);
    }

    #[test]
    fn json_rpc_error_display_keeps_data_at_cap_untruncated() {
        let at_cap = "x".repeat(crate::error::MAX_RENDERED_DATA_BYTES);
        let e = JsonRpcError {
            code: -32603,
            message: "Internal error".to_string(),
            data: Some(json!(at_cap.clone())),
        };
        let rendered = e.to_string();
        assert_eq!(
            rendered,
            format!("JSON-RPC error -32603: Internal error: {at_cap}")
        );
        assert!(!rendered.contains("[truncated]"));
    }

    #[test]
    fn json_rpc_error_display_truncates_oversized_data_with_marker() {
        // monorepo#519: `data` is provider-controlled and unbounded, and the
        // rendered string flows into stop_reason persistence, agent:failed
        // events, and logs — cap it, keeping the leading detail intact.
        let cap = crate::error::MAX_RENDERED_DATA_BYTES;
        let big = "x".repeat(cap + 4096);
        let e = JsonRpcError {
            code: -32603,
            message: "Internal error".to_string(),
            data: Some(json!(big)),
        };
        let rendered = e.to_string();
        let data_portion = rendered
            .strip_prefix("JSON-RPC error -32603: Internal error: ")
            .expect("code/message prefix intact");
        assert!(data_portion.starts_with(&"x".repeat(cap)));
        assert!(data_portion.ends_with("… [truncated]"));
        assert_eq!(data_portion.len(), cap + "… [truncated]".len());
        // Oversized object data is bounded too (compact-JSON rendering).
        let e = JsonRpcError {
            code: -32000,
            message: "boom".to_string(),
            data: Some(json!({ "detail": "y".repeat(cap + 4096) })),
        };
        assert!(e.to_string().ends_with("… [truncated]"));
    }

    #[test]
    fn json_rpc_error_display_truncation_respects_char_boundaries() {
        // A multi-byte char straddling the byte cap must not split (no panic,
        // valid UTF-8): truncation backs off to the previous char boundary.
        // '€' is 3 bytes, so a cap that is not a multiple of 3 lands mid-char
        // and the back-off loop genuinely runs.
        let cap = crate::error::MAX_RENDERED_DATA_BYTES;
        let char_len = '€'.len_utf8();
        assert_ne!(cap % char_len, 0, "cap must land mid-char for this test");
        let big = "€".repeat(cap); // 3·cap bytes, well past the cap
        let e = JsonRpcError {
            code: -32603,
            message: "Internal error".to_string(),
            data: Some(json!(big)),
        };
        let rendered = e.to_string();
        assert!(rendered.ends_with("… [truncated]"));
        assert!(rendered.chars().all(|c| c != char::REPLACEMENT_CHARACTER));
        let data_portion = rendered
            .strip_prefix("JSON-RPC error -32603: Internal error: ")
            .expect("code/message prefix intact")
            .strip_suffix("… [truncated]")
            .expect("truncation marker suffix");
        // Backed off from the cap to the previous char boundary.
        assert_eq!(data_portion.len(), cap - cap % char_len);
        assert!(data_portion.chars().all(|c| c == '€'));
    }

    #[test]
    fn json_rpc_error_display_keeps_codex_backend_400_detail_untruncated() {
        // monorepo#479 regression guard: the codex-acp -32603 whose `data`
        // object nests the ChatGPT backend 400 (as a JSON string) must still
        // render in full — that detail is the actionable failure cause.
        let backend_400 = r#"{"type":"error","status":400,"error":{"type":"invalid_request_error","message":"The 'gpt-5.6-sol' model requires a newer version of Codex. Please upgrade to the latest app or CLI and try again."}}"#;
        let e = JsonRpcError {
            code: -32603,
            message: "Internal error".to_string(),
            data: Some(json!({ "message": backend_400, "codex_error_info": "other" })),
        };
        let rendered = e.to_string();
        assert!(rendered.contains("requires a newer version of Codex"));
        assert!(rendered.contains("Please upgrade to the latest app or CLI and try again."));
        assert!(!rendered.contains("[truncated]"));
    }

    #[test]
    fn json_rpc_error_display_omits_null_and_empty_string_data() {
        for data in [Some(json!(null)), Some(json!(""))] {
            let e = JsonRpcError {
                code: -32000,
                message: "boom".to_string(),
                data,
            };
            assert_eq!(e.to_string(), "JSON-RPC error -32000: boom");
        }
    }

    #[test]
    fn acp_error_display_for_every_variant() {
        let cases: Vec<(AcpError, &str)> = vec![
            (
                AcpError::Spawn("pipe".into()),
                "failed to spawn provider: pipe",
            ),
            (
                AcpError::ProviderNotFound {
                    command: "agy".into(),
                    launch: crate::spawn::LaunchMode::BareCommand,
                },
                "provider executable not found: `agy` (bare command; no \
                 providers.paths override or discovered binary resolved, so it was looked up \
                 on the daemon PATH)",
            ),
            (
                AcpError::ProviderNotFound {
                    command: "/opt/x/bin/acp".into(),
                    launch: crate::spawn::LaunchMode::ResolvedBinary,
                },
                "provider executable not found: `/opt/x/bin/acp` (resolved provider binary)",
            ),
            (AcpError::Transport("eof".into()), "transport closed: eof"),
            (AcpError::Timeout("foo".into()), "request `foo` timed out"),
            (
                AcpError::PromptIdleTimeout(Duration::from_secs(1800)),
                "session/prompt idle timeout (1800s of silence)",
            ),
            (AcpError::Serde("bad".into()), "serialization error: bad"),
            (AcpError::Auth("login".into()), "login"),
            (AcpError::Protocol("xx".into()), "protocol error: xx"),
            (AcpError::Fs("io".into()), "filesystem error: io"),
            (AcpError::Terminal("pty".into()), "terminal error: pty"),
        ];
        for (err, expected) in cases {
            assert_eq!(err.to_string(), expected, "variant {err:?}");
        }
        let rpc = AcpError::Rpc(JsonRpcError {
            code: 7,
            message: "m".into(),
            data: None,
        });
        // `#[error("{0}")]` delegates to JsonRpcError::Display.
        assert_eq!(rpc.to_string(), "JSON-RPC error 7: m");
    }

    #[test]
    fn acp_error_prompt_idle_timeout_display_is_prefix_anchored() {
        // The service layer classifies the idle timeout AFTER the error is
        // flattened to a string (`session/prompt failed: {e}`), matching
        // prefix-anchored on PROMPT_IDLE_TIMEOUT_PREFIX — pin the Display
        // rendering to the exported const so the contract cannot drift.
        let err = AcpError::PromptIdleTimeout(Duration::from_secs(1800));
        assert!(err
            .to_string()
            .starts_with(crate::PROMPT_IDLE_TIMEOUT_PREFIX));
        // The plain request timeout must NOT carry the marker even when the
        // timed-out method is `session/prompt` (the 24h fallback timeout).
        let err = AcpError::Timeout("session/prompt".into());
        assert!(!err
            .to_string()
            .starts_with(crate::PROMPT_IDLE_TIMEOUT_PREFIX));
    }

    /// intent-hq/intent#5395: the terminal provider-stall error renders
    /// prefix-anchored on `PROVIDER_STALL_PREFIX` in both shapes (tool-free
    /// and open-tool, the latter naming the hung tool call), is distinct
    /// from the warn-and-continue idle timeout, and is never classified as a
    /// transient disconnect / fetch failure (it must fail the turn, not
    /// route into a redrive or in-place retry).
    #[test]
    fn acp_error_provider_stall_display_is_prefix_anchored_and_terminal() {
        let tool_free = AcpError::ProviderStall {
            silent: Duration::from_secs(1200),
            open_tool_call: None,
        };
        let rendered = tool_free.to_string();
        assert!(
            rendered.starts_with(crate::PROVIDER_STALL_PREFIX),
            "{rendered}"
        );
        assert!(rendered.contains("1200s"), "{rendered}");
        assert!(rendered.contains("no tool call in flight"), "{rendered}");
        assert!(!rendered.starts_with(crate::PROMPT_IDLE_TIMEOUT_PREFIX));
        assert!(!crate::is_transient_upstream_disconnect(&tool_free));
        assert!(!crate::is_transient_provider_fetch_failure(&tool_free));

        let open_tool = AcpError::ProviderStall {
            silent: Duration::from_secs(1500),
            open_tool_call: Some("t1 (Bash: Run tests)".to_string()),
        };
        let rendered = open_tool.to_string();
        assert!(
            rendered.starts_with(crate::PROVIDER_STALL_PREFIX),
            "{rendered}"
        );
        assert!(rendered.contains("1500s"), "{rendered}");
        assert!(
            rendered.contains("tool call t1 (Bash: Run tests) still open"),
            "{rendered}"
        );
        assert!(!crate::is_transient_upstream_disconnect(&open_tool));
        assert!(!crate::is_transient_provider_fetch_failure(&open_tool));
    }

    #[test]
    fn from_serde_error_into_acp_serde_variant() {
        let serde_err = serde_json::from_str::<serde_json::Value>("not json").unwrap_err();
        let raw_msg = serde_err.to_string();
        let acp: AcpError = serde_err.into();
        match &acp {
            AcpError::Serde(msg) => assert_eq!(msg, &raw_msg),
            other => panic!("expected Serde, got {other:?}"),
        }
        // And Display matches the formatted variant string.
        assert_eq!(acp.to_string(), format!("serialization error: {raw_msg}"));
    }
}

/// Exhaustive branches of `tool_restrictions::*` (denylist tables + agent-type
/// predicates).
mod tool_restriction_tests {
    use crate::tool_restrictions::{
        background_agent_types, get_tool_denylist_for_agent_type, is_background_agent_type,
        AGENT_CREATION_TOOLS, CONFLICTING_BUILTIN_TOOLS, EXECUTION_TOOLS, EXTERNAL_TOOLS,
        FILE_WRITE_TOOLS, GIT_TOOLS, NOTE_WRITE_TOOLS, SUBAGENT_TOOLS, UNIFIED_WORKSPACE_TOOLS,
        WORKSPACE_WRITE_TOOLS,
    };

    #[test]
    fn pure_text_agents_share_full_denylist() {
        let pure = [
            "commit-message",
            "pr-description",
            "code-review",
            "code-walkthrough",
        ];
        let mut prev: Option<Vec<&'static str>> = None;
        for ty in pure {
            let deny = get_tool_denylist_for_agent_type(ty);
            // Every category appears in the denylist for every pure-text agent.
            for cat in [
                FILE_WRITE_TOOLS,
                GIT_TOOLS,
                AGENT_CREATION_TOOLS,
                NOTE_WRITE_TOOLS,
                WORKSPACE_WRITE_TOOLS,
                UNIFIED_WORKSPACE_TOOLS,
                EXECUTION_TOOLS,
                EXTERNAL_TOOLS,
                SUBAGENT_TOOLS,
            ] {
                for name in cat {
                    assert!(deny.contains(name), "{ty} denylist missing {name}");
                }
            }
            if let Some(p) = &prev {
                assert_eq!(p, &deny, "pure-text denylists should be identical");
            }
            prev = Some(deny);
        }
    }

    #[test]
    fn working_agents_deny_only_subagents() {
        for ty in ["task-loop", "ralph-loop", "chat"] {
            let deny = get_tool_denylist_for_agent_type(ty);
            assert_eq!(deny, SUBAGENT_TOOLS.to_vec(), "{ty}");
        }
    }

    #[test]
    fn unknown_agent_types_have_empty_denylist() {
        for ty in ["interactive", "", "foreground", "implementor", "verifier"] {
            assert!(
                get_tool_denylist_for_agent_type(ty).is_empty(),
                "expected empty denylist for {ty}"
            );
        }
    }

    #[test]
    fn background_agent_predicate_matches_listed_types() {
        for ty in background_agent_types() {
            assert!(is_background_agent_type(ty), "{ty} should be background");
        }
        for ty in ["interactive", "", "foo", "implementor"] {
            assert!(
                !is_background_agent_type(ty),
                "{ty} should not be background"
            );
        }
        // The list is the closed set of seven names — fix it here so any
        // accidental addition/removal trips a test.
        assert_eq!(background_agent_types().len(), 7);
    }

    #[test]
    fn denylist_categories_are_non_empty_and_distinct() {
        // Sanity: each constant table actually exposes names; CONFLICTING_BUILTIN_TOOLS
        // is exported but not part of the per-type denylist computation.
        for cat in [
            FILE_WRITE_TOOLS,
            GIT_TOOLS,
            AGENT_CREATION_TOOLS,
            NOTE_WRITE_TOOLS,
            WORKSPACE_WRITE_TOOLS,
            UNIFIED_WORKSPACE_TOOLS,
            EXECUTION_TOOLS,
            EXTERNAL_TOOLS,
            SUBAGENT_TOOLS,
            CONFLICTING_BUILTIN_TOOLS,
        ] {
            assert!(!cat.is_empty(), "empty category {cat:?}");
        }
        // The unified workspace API tool comes in two flavours (bare + suffixed).
        assert!(UNIFIED_WORKSPACE_TOOLS.contains(&"workspace_api"));
        assert!(UNIFIED_WORKSPACE_TOOLS.contains(&"workspace_api_workspace-mcp"));
    }
}

/// Schema synthesis + tool-registry shape after the WSAPI-8 cutover: the
/// daemon exposes exactly one MCP tool (`workspace_api`), so the assertions
/// here reduce to "the registry is a singleton with the expected schema"
/// and denylist filtering is tested against that single entry.
mod tool_registry_tests {
    use crate::mcp_server::ToolDef;
    use crate::tool_restrictions::background_agent_types;
    // `tools::all_tools` is `pub(crate)` via the `mcp_server::tools` mod — re-export
    // it through the public façade by walking through `WorkspaceMcpServer::new`'s
    // `available_tools()` with an empty denylist.
    use crate::WorkspaceMcpServer;

    fn unrestricted_tools() -> Vec<&'static ToolDef> {
        let srv = WorkspaceMcpServer::new(
            super::mcp_tests::mock_api(),
            intent_core::WorkspaceId::from_string("ws-1"),
        );
        srv.available_tools()
    }

    #[test]
    fn registry_is_workspace_api_singleton_with_required_params() {
        // Post-cutover the daemon exposes exactly one MCP tool. Both `code`
        // and `summary` are declared required by the schema; the bare tool
        // name carries no `_workspace-mcp` suffix (the ACP provider appends
        // that server suffix on its side).
        let tools = unrestricted_tools();
        assert_eq!(tools.len(), 1, "registry should be a single-tool surface");
        let def = tools[0];
        assert_eq!(def.name, "workspace_api");
        assert!(
            !def.name.ends_with("_workspace-mcp"),
            "tool name must be bare (provider appends the server suffix)"
        );
        let schema = def.schema();
        assert_eq!(schema["type"], serde_json::json!("object"));
        let required = schema["required"].as_array().expect("required array");
        let req_names: Vec<&str> = required.iter().filter_map(|v| v.as_str()).collect();
        assert!(req_names.contains(&"code"));
        assert!(req_names.contains(&"summary"));
        assert_eq!(
            schema["properties"]["code"]["type"],
            serde_json::json!("string")
        );
        assert_eq!(
            schema["properties"]["summary"]["type"],
            serde_json::json!("string")
        );
    }

    #[test]
    fn pure_text_agent_types_deny_the_unified_workspace_tool() {
        // Pure-text background agents (commit-message, pr-description,
        // code-review, code-walkthrough) deny the unified `workspace_api`
        // surface, so their available set is empty. The other background
        // types (task-loop / ralph-loop / chat) only deny auggie subagent
        // tools that are intentionally absent from this registry.
        for ty in [
            "commit-message",
            "pr-description",
            "code-review",
            "code-walkthrough",
        ] {
            let srv = WorkspaceMcpServer::for_agent_type(
                super::mcp_tests::mock_api(),
                intent_core::WorkspaceId::from_string("ws-1"),
                ty,
            );
            let names: Vec<&str> = srv.available_tools().iter().map(|t| t.name).collect();
            assert!(
                names.is_empty(),
                "{ty} must expose no tools (denies workspace_api), got {names:?}"
            );
        }
    }

    #[test]
    fn working_agent_types_keep_the_workspace_api_tool() {
        // task-loop / ralph-loop / chat only deny auggie subagent tools that
        // are not in the workspace-MCP registry, so `workspace_api` stays
        // available.
        for ty in ["task-loop", "ralph-loop", "chat"] {
            let srv = WorkspaceMcpServer::for_agent_type(
                super::mcp_tests::mock_api(),
                intent_core::WorkspaceId::from_string("ws-1"),
                ty,
            );
            let names: Vec<&str> = srv.available_tools().iter().map(|t| t.name).collect();
            assert_eq!(
                names.len(),
                1,
                "{ty} must expose exactly one tool (singleton registry), got {names:?}"
            );
            assert_eq!(
                names[0], "workspace_api",
                "{ty} must keep workspace_api as the sole registered tool, got {names:?}"
            );
        }
        // Sanity: background_agent_types() enumerates exactly these seven types
        // (4 pure-text + 3 working), keeping the two branches of this pair test
        // exhaustive over the predicate.
        let bg: Vec<&str> = background_agent_types().to_vec();
        assert_eq!(bg.len(), 7);
    }
}

// Discrete-tool dispatch coverage removed in WSAPI-8: `dispatch()` and its
// per-tool arms no longer exist. Coverage for tool-call error framing now
// lives in `workspace_api_tool_tests`; parameter parsing is covered by the
// per-namespace binding tests (`wsapi3_bindings_tests` etc.).
#[cfg(all(test, any()))]
mod _dead_dispatch_unit_tests {
    use serde_json::json;
    use std::sync::Arc;

    use intent_core::{TaskGetMyTaskResult, TaskStatus, WorkspaceId};

    use super::mcp_tests::{mock_api, MockApi};
    use crate::WorkspaceMcpServer;

    fn server() -> (WorkspaceMcpServer, Arc<MockApi>) {
        let api = mock_api();
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("ws-1"));
        (srv, api)
    }

    async fn call(
        srv: &WorkspaceMcpServer,
        name: &str,
        args: serde_json::Value,
    ) -> serde_json::Value {
        srv.handle_message(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": name, "arguments": args }
        }))
        .await
        .expect("tools/call must produce a response")
    }

    #[tokio::test]
    async fn tools_call_without_name_is_invalid_params() {
        let (srv, _) = server();
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "arguments": {} }
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32602));
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Missing tool name"));
    }

    #[tokio::test]
    async fn tools_call_without_arguments_defaults_to_empty_object() {
        let (srv, _) = server();
        // get_note requires noteId. With no `arguments`, dispatch defaults args to
        // `{}` and the required-parameter check fires (InvalidParams).
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": "get_note" }
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32602));
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("noteId"));
    }

    #[tokio::test]
    async fn unknown_top_level_method_returns_method_not_found() {
        let (srv, _) = server();
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 9, "method": "frobnicate"
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32601));
    }

    #[tokio::test]
    async fn handle_message_ignores_message_without_method() {
        let (srv, _) = server();
        let resp = srv.handle_message(&json!({ "id": 1 })).await;
        assert!(resp.is_none(), "no method => no response");
    }

    #[tokio::test]
    async fn missing_required_parameters_surface_invalid_params() {
        let (srv, _) = server();
        // (tool, args, expected substring in error message)
        let cases: &[(&str, serde_json::Value, &str)] = &[
            ("get_note", json!({}), "noteId"),
            ("list_note_tasks", json!({}), "noteId"),
            ("get_my_task", json!({}), "taskNoteId"),
            ("create_note", json!({}), "title"),
            ("add_to_note", json!({ "noteId": "n" }), "content"),
            ("set_note_content", json!({ "noteId": "n" }), "content"),
            ("edit_note", json!({ "noteId": "n", "old": "x" }), "new"),
            (
                "edit_note_lines",
                json!({ "noteId": "n", "start": 1, "end": 2 }),
                "content",
            ),
            (
                "edit_note_lines",
                json!({ "noteId": "n", "end": 2, "content": "x" }),
                "start",
            ),
            ("delete_note", json!({}), "noteId"),
            (
                "update_task_status",
                json!({ "noteId": "n", "taskText": "t" }),
                "status",
            ),
            (
                "update_note_task_status",
                json!({ "noteId": "n" }),
                "status",
            ),
            ("update_task", json!({ "noteId": "n" }), "line"),
            ("mark_as_task", json!({ "noteId": "n" }), "status"),
            ("convert_task_blocks", json!({}), "noteId"),
            ("create_prerequisite", json!({ "noteId": "n" }), "title"),
            ("assign_agent", json!({ "noteId": "n" }), "agentId"),
            (
                "add_note_comment",
                json!({ "noteId": "n", "searchContext": "s", "commentTarget": "t" }),
                "comment",
            ),
            (
                "respond_to_comment_thread",
                json!({ "noteId": "n" }),
                "comment",
            ),
            ("git_commit", json!({}), "agent"),
            ("report_to_parent", json!({}), "report"),
            (
                "send_message_to_agent",
                json!({ "message": "hi" }),
                "agentId",
            ),
            (
                "send_message_to_agent",
                json!({ "agentId": "agent-1" }),
                "message",
            ),
            (
                "send_message_to_task_agent",
                json!({ "message": "hi" }),
                "taskNoteId",
            ),
            (
                "wake_or_create_task_agent",
                json!({ "contextMessage": "ctx" }),
                "taskNoteId",
            ),
            (
                "wake_or_create_task_agent",
                json!({ "taskNoteId": "n" }),
                "contextMessage",
            ),
            ("get_agent_status", json!({}), "agentId"),
            ("read_agent_conversation", json!({}), "agentId"),
            ("get_agent_summary", json!({}), "agentId"),
            ("subscribe_to_events", json!({}), "eventTypes"),
            ("unsubscribe_from_events", json!({}), "subscriptionId"),
            ("set_workspace_title", json!({}), "title"),
        ];
        for (tool, args, needle) in cases {
            let resp = call(&srv, tool, args.clone()).await;
            assert_eq!(
                resp["error"]["code"],
                json!(-32602),
                "{tool}: expected InvalidParams, got {resp}"
            );
            let msg = resp["error"]["message"].as_str().unwrap();
            assert!(
                msg.contains(needle),
                "{tool}: error {msg:?} does not mention {needle:?}"
            );
        }
    }

    #[tokio::test]
    async fn each_dispatch_arm_reaches_workspace_api_default() {
        // For tools not overridden on MockApi, the default trait method returns
        // `Error::Internal(...)` → JSON-RPC -32603. The catch-all branch would
        // return -32602 "Tool not found", so seeing -32603 proves each arm is
        // wired through to the real method.
        let (srv, _) = server();
        let valid_args: &[(&str, serde_json::Value)] = &[
            ("get_note", json!({ "noteId": "n" })),
            ("list_note_tasks", json!({ "noteId": "n" })),
            // `get_my_task` is absent here: `MockApi` overrides it (for the
            // dedicated happy-path / not-found tests below), so its arm is
            // proven by `get_my_task_arm_reaches_workspace_api`.
            (
                "set_note_content",
                json!({ "noteId": "n", "content": "c", "confirmReplacement": true, "expectedVersion": 3 }),
            ),
            (
                "edit_note",
                json!({ "noteId": "n", "old": "a", "new": "b" }),
            ),
            (
                "edit_note_lines",
                json!({ "noteId": "n", "start": 1, "end": 2, "content": "x" }),
            ),
            (
                "update_note_metadata",
                json!({ "noteId": "n", "title": "T", "tags": ["a", "b"] }),
            ),
            ("delete_note", json!({ "noteId": "n" })),
            (
                "update_task_status",
                json!({ "noteId": "n", "taskText": "t", "status": "done" }),
            ),
            (
                "update_note_task_status",
                json!({ "noteId": "n", "status": "complete", "expectedVersion": 1 }),
            ),
            (
                "update_task",
                json!({ "noteId": "n", "line": 2, "text": "T", "status": "todo", "expected": "old" }),
            ),
            (
                "mark_as_task",
                json!({ "noteId": "n", "status": "in_progress", "acceptanceCriteria": ["a"], "effort": "small" }),
            ),
            ("convert_task_blocks", json!({ "noteId": "n" })),
            (
                "create_prerequisite",
                json!({ "noteId": "n", "title": "t", "content": "c", "status": "todo" }),
            ),
            // `assign_agent` is absent here: `MockApi` overrides
            // `assign_agent` (for the create_agent tests), so its arm is proven
            // by `assign_agent_arm_reaches_workspace_api` below instead.
            (
                "add_note_comment",
                json!({ "noteId": "n", "searchContext": "s", "commentTarget": "t", "comment": "c", "type": "comment", "author": "me" }),
            ),
            (
                "respond_to_comment_thread",
                json!({ "noteId": "n", "threadId": "th", "comment": "c", "type": "comment", "author": "me", "suggestionOriginal": "o", "suggestionProposed": "p" }),
            ),
            (
                "delegate_task",
                json!({ "taskNoteId": "tn", "noteId": "n", "taskText": "t", "agentInstructions": "i",
                        "specialist": "implementor", "model": "opus", "behaviorPrompt": "b",
                        "waitMode": "after_all", "skipAutoCommit": true,
                        "scope": ["crates/intent-core", "crates/intent-services"] }),
            ),
            ("report_to_parent", json!({ "report": "all done" })),
            // `send_message_to_agent` is absent here: `MockApi`
            // overrides `agent_send_message` (for the create_agent tests), so
            // its arm is proven by `send_message_arm_reaches_workspace_api`.
            // `send_message_to_task_agent` is absent here: `MockApi` overrides
            // `agent_send_to_task` (for the SUB-1 sender-watch tests), so its
            // arm is proven by `send_to_task_arm_subscribes_caller_to_assignee`.
            (
                "wake_or_create_task_agent",
                json!({ "taskNoteId": "tn", "contextMessage": "ctx", "model": "opus" }),
            ),
            ("list_agents", json!({ "includeCompleted": true })),
            ("get_agent_status", json!({ "agentId": "agent-1" })),
            (
                "read_agent_conversation",
                json!({ "agentId": "agent-1", "lastN": 20 }),
            ),
            ("get_agent_summary", json!({ "agentId": "agent-1" })),
            (
                "get_agent_diagnostics",
                json!({ "agentId": "agent-1", "taskNoteId": "n", "staleRespondingAfterMs": 60000 }),
            ),
            (
                "subscribe_to_events",
                json!({ "eventTypes": ["agent:idle"], "excludeSelf": true, "batchWindow": 250 }),
            ),
            (
                "unsubscribe_from_events",
                json!({ "subscriptionId": "sub-1" }),
            ),
            ("get_workspace_details", json!({})),
            (
                "set_workspace_status_message",
                json!({ "statusMessage": "current progress" }),
            ),
        ];
        for (tool, args) in valid_args {
            let resp = call(&srv, tool, args.clone()).await;
            assert_eq!(
                resp["error"]["code"],
                json!(-32603),
                "{tool}: expected Internal default, got {resp}"
            );
        }
    }

    #[tokio::test]
    async fn assign_agent_arm_reaches_workspace_api() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "assign_agent",
            json!({ "noteId": "n", "agentId": "agent-1" }),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(
            *api.assigned.lock().unwrap(),
            vec![("n".to_string(), "agent-1".to_string())]
        );
    }

    #[tokio::test]
    async fn send_message_arm_reaches_workspace_api() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "send_message_to_agent",
            json!({ "agentId": "agent-1", "message": "hi", "priority": "normal" }),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(
            *api.sent.lock().unwrap(),
            vec![("agent-1".to_string(), "hi".to_string())]
        );
    }

    /// SUB-1: a caller-fronted `send_message_to_agent` registers the sender
    /// watch via `agent_watch_completion_for_sender` and surfaces the
    /// subscription id in the tool payload.
    #[tokio::test]
    async fn send_message_arm_subscribes_caller_to_target_completion() {
        let api = mock_api();
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("ws-1"))
            .with_caller_agent_id(Some(intent_core::AgentId::from_string("agent-77")));
        let resp = call(
            &srv,
            "send_message_to_agent",
            json!({ "agentId": "agent-1", "message": "hi" }),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let payload: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_eq!(payload["subscriptionId"], json!("sub-sender-1"));
        assert_eq!(
            payload["message"],
            json!("You will be notified when the agent responds.")
        );
        assert_eq!(
            *api.sender_watched.lock().unwrap(),
            vec![("agent-77".to_string(), "agent-1".to_string())]
        );
    }

    /// SUB-1: the caller-less front door (FE/RPC) registers no sender watch
    /// and the payload stays in the pre-SUB-1 shape (no `subscriptionId` /
    /// `message` keys).
    #[tokio::test]
    async fn send_message_arm_skips_sender_watch_without_caller() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "send_message_to_agent",
            json!({ "agentId": "agent-1", "message": "hi" }),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let payload: serde_json::Value = serde_json::from_str(text).unwrap();
        assert!(payload.get("subscriptionId").is_none());
        assert!(payload.get("message").is_none());
        assert!(api.sender_watched.lock().unwrap().is_empty());
    }

    /// SUB-1: `send_message_to_task_agent` resolves the assignee from the op
    /// result and registers the same sender watch against it.
    #[tokio::test]
    async fn send_to_task_arm_subscribes_caller_to_assignee() {
        let api = mock_api();
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("ws-1"))
            .with_caller_agent_id(Some(intent_core::AgentId::from_string("agent-77")));
        let resp = call(
            &srv,
            "send_message_to_task_agent",
            json!({ "taskNoteId": "tn-1", "message": "hi" }),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let payload: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_eq!(payload["subscriptionId"], json!("sub-sender-1"));
        assert_eq!(
            payload["message"],
            json!("You will be notified when the agent responds.")
        );
        assert_eq!(
            *api.sender_watched.lock().unwrap(),
            vec![("agent-77".to_string(), "agent-assignee".to_string())]
        );
    }

    #[tokio::test]
    async fn get_my_task_arm_reaches_workspace_api() {
        let (srv, api) = server();
        let resp = call(&srv, "get_my_task", json!({ "taskNoteId": "tn-1" })).await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let result: TaskGetMyTaskResult = serde_json::from_str(text).unwrap();
        assert_eq!(result.note_id.as_str(), "tn-1");
        assert_eq!(result.status, TaskStatus::InProgress);
        assert_eq!(result.title, "My Task");
        assert_eq!(
            *api.get_my_task_calls.lock().unwrap(),
            vec!["tn-1".to_string()]
        );
    }

    #[tokio::test]
    async fn get_my_task_arm_surfaces_not_found_error() {
        let (srv, api) = server();
        let resp = call(&srv, "get_my_task", json!({ "taskNoteId": "task-missing" })).await;
        // Error::NotFound → -32602 (a plain not-found, not an internal error).
        assert_eq!(resp["error"]["code"], json!(-32602));
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("not found: task note task-missing"));
        assert_eq!(
            *api.get_my_task_calls.lock().unwrap(),
            vec!["task-missing".to_string()]
        );
    }

    #[tokio::test]
    async fn create_note_mints_idempotency_key_when_absent() {
        // Daemon-internal `note.create`: agents do not pass an idempotencyKey,
        // so the dispatch arm mints one — the services soft-launch warn
        // ("idempotencyKey missing on idempotent method") must never fire for
        // MCP tool calls.
        let (srv, api) = server();
        let resp = call(&srv, "create_note", json!({ "title": "t" })).await;
        assert!(resp.get("error").is_none(), "unexpected error: {resp}");
        let created = api.created.lock().unwrap();
        assert_eq!(created.len(), 1);
        let (title, key) = &created[0];
        assert_eq!(title, "t");
        let key = key
            .as_deref()
            .expect("dispatch must mint an idempotencyKey");
        assert!(
            uuid::Uuid::parse_str(key).is_ok(),
            "minted key {key:?} is not a UUID"
        );
    }

    #[tokio::test]
    async fn create_note_passes_caller_idempotency_key_through() {
        // A caller-supplied key is adopted verbatim (no re-mint), preserving
        // dedupe across retries of the same tool call.
        let (srv, api) = server();
        let resp = call(
            &srv,
            "create_note",
            json!({ "title": "t", "idempotencyKey": "key-from-caller" }),
        )
        .await;
        assert!(resp.get("error").is_none(), "unexpected error: {resp}");
        let created = api.created.lock().unwrap();
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].1.as_deref(), Some("key-from-caller"));
    }

    #[tokio::test]
    async fn dispatch_more_catchall_reports_tool_not_found() {
        // A name that does not exist in the registry: the `tools/call` filter
        // catches it first (-32602 "Tool not found"). The internal `dispatch_more`
        // catch-all is reached when bypassing the filter via `dispatch` directly,
        // but here we just confirm the public surface returns the registry error.
        let (srv, _) = server();
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                "params": { "name": "totally_made_up", "arguments": {} }
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32602));
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Tool not found"));
    }

    #[tokio::test]
    async fn with_denylist_blocks_individual_tool() {
        // The custom-denylist builder removes a single tool without affecting
        // the rest of the registry.
        let api = mock_api();
        let srv = WorkspaceMcpServer::new(api, WorkspaceId::from_string("ws-1"))
            .with_denylist(["get_note"]);
        assert!(srv.is_denied("get_note"));
        assert!(!srv.is_denied("list_notes"));
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 6, "method": "tools/call",
                "params": { "name": "get_note", "arguments": { "noteId": "n" } }
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32602));
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Tool not available"));
    }

    #[tokio::test]
    async fn tools_list_excludes_denied_entries() {
        let api = mock_api();
        let srv = WorkspaceMcpServer::new(api, WorkspaceId::from_string("ws-1"))
            .with_denylist(["delete_note"]);
        let resp = srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let tools = resp["result"]["tools"].as_array().unwrap();
        assert!(!tools.iter().any(|t| t["name"] == json!("delete_note")));
        assert!(tools.iter().any(|t| t["name"] == json!("list_notes")));
    }

    #[tokio::test]
    async fn dual_era_discover_and_stateless_2026_07_28_calls() {
        let api = mock_api();
        let srv = WorkspaceMcpServer::new(api, WorkspaceId::from_string("ws-1"));

        let discover = srv
            .handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "server/discover",
                "params": {}
            }))
            .await
            .unwrap();
        assert_eq!(discover["result"]["resultType"], json!("complete"));
        let versions = discover["result"]["supportedVersions"].as_array().unwrap();
        assert!(versions.iter().any(|v| v == "2026-07-28"));
        assert!(versions.iter().any(|v| v == "2024-11-05"));
        assert_eq!(
            discover["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
            json!("workspace-mcp")
        );

        let modern_list = srv
            .handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/list",
                "params": {
                    "_meta": {
                        "io.modelcontextprotocol/protocolVersion": "2026-07-28"
                    }
                }
            }))
            .await
            .unwrap();
        assert_eq!(modern_list["result"]["resultType"], json!("complete"));
        assert_eq!(modern_list["result"]["cacheScope"], json!("private"));
        assert!(modern_list["result"]["ttlMs"].as_u64().unwrap() > 0);
        assert_eq!(
            modern_list["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
            json!("workspace-mcp")
        );

        let legacy_list = srv
            .handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/list"
            }))
            .await
            .unwrap();
        assert!(legacy_list["result"].get("resultType").is_none());

        let bad_ver = srv
            .handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/list",
                "params": {
                    "_meta": {
                        "io.modelcontextprotocol/protocolVersion": "2099-01-01"
                    }
                }
            }))
            .await
            .unwrap();
        assert_eq!(bad_ver["error"]["code"], json!(-32022));
        assert_eq!(bad_ver["error"]["data"]["requested"], json!("2099-01-01"));
    }
}

/// `mcp_bridge`: real loopback TCP listener + line-framed JSON-RPC proxy.
mod mcp_bridge_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use intent_core::WorkspaceId;
    use serde_json::{json, Value};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpStream;
    use tokio::time::timeout;

    use super::mcp_tests::mock_api;
    use crate::mcp_bridge::serve_workspace_mcp_tcp;
    use crate::WorkspaceMcpServer;

    fn build_bridge_server() -> Arc<WorkspaceMcpServer> {
        Arc::new(WorkspaceMcpServer::new(
            mock_api(),
            WorkspaceId::from_string("ws-1"),
        ))
    }

    async fn send_line(stream: &mut TcpStream, line: &str) {
        stream.write_all(line.as_bytes()).await.unwrap();
        stream.write_all(b"\n").await.unwrap();
        stream.flush().await.unwrap();
    }

    async fn read_next_line(reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>) -> String {
        let mut buf = String::new();
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            reader.read_line(&mut buf),
        )
        .await
        .expect("read_line timed out")
        .expect("read_line ok");
        buf
    }

    #[tokio::test]
    async fn connect_addr_is_localhost_port() {
        let bridge = serve_workspace_mcp_tcp(build_bridge_server())
            .await
            .unwrap();
        let addr = bridge.connect_addr();
        assert!(
            addr.starts_with("127.0.0.1:"),
            "unexpected connect_addr: {addr}"
        );
        assert_eq!(addr, format!("127.0.0.1:{}", bridge.addr().port()));
    }

    #[tokio::test]
    async fn request_is_proxied_and_response_returns() {
        let bridge = serve_workspace_mcp_tcp(build_bridge_server())
            .await
            .unwrap();
        let stream = bridge.connect().await.unwrap();
        let (read, mut write) = stream.into_split();
        let mut reader = BufReader::new(read);

        write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}\n")
            .await
            .unwrap();
        write.flush().await.unwrap();

        let mut line = String::new();
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            reader.read_line(&mut line),
        )
        .await
        .unwrap()
        .unwrap();
        let resp: Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(resp["id"], json!(1));
        assert_eq!(resp["result"]["protocolVersion"], json!("2024-11-05"));
    }

    /// Read until EOF and return everything the listener sent: an
    /// unauthenticated connection must be closed without any response line.
    async fn read_to_eof(stream: TcpStream) -> String {
        let (read, _w) = stream.into_split();
        let mut reader = BufReader::new(read);
        let mut all = String::new();
        // A reset (unread bytes at close) is as much a refusal as a clean EOF.
        let _closed = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            tokio::io::AsyncReadExt::read_to_string(&mut reader, &mut all),
        )
        .await
        .expect("the listener closes an unauthenticated connection");
        all
    }

    async fn try_send_line(stream: &mut TcpStream, line: &str) {
        let _ = stream.write_all(format!("{line}\n").as_bytes()).await;
        let _ = stream.flush().await;
    }

    /// Security regression: any local process (another OS user, or a browser
    /// cross-protocol POST) could reach the per-agent loopback listener and
    /// run `workspace_api` with the agent's authority. A connection whose
    /// first line is a JSON-RPC frame instead of the bridge secret is closed
    /// without dispatching anything.
    #[tokio::test]
    async fn unauthenticated_connection_is_refused() {
        let bridge = serve_workspace_mcp_tcp(build_bridge_server())
            .await
            .unwrap();
        let mut stream = TcpStream::connect(bridge.addr()).await.unwrap();
        try_send_line(
            &mut stream,
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}",
        )
        .await;
        try_send_line(
            &mut stream,
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}",
        )
        .await;
        assert_eq!(read_to_eof(stream).await, "", "no response may be served");
    }

    /// A wrong or truncated secret, or an HTTP request head (cross-protocol
    /// abuse from a web page), is refused the same way.
    #[tokio::test]
    async fn wrong_secret_and_http_preamble_are_refused() {
        let bridge = serve_workspace_mcp_tcp(build_bridge_server())
            .await
            .unwrap();
        let token = bridge.auth_token().to_owned();
        let wrong = format!("{}x", &token[..token.len() - 1]);
        for first in [
            crate::bridge_auth_line(&wrong),
            crate::bridge_auth_line(&token[..token.len() - 1]),
            crate::bridge_auth_line(""),
            "POST / HTTP/1.1\r\n".to_string(),
        ] {
            let mut stream = TcpStream::connect(bridge.addr()).await.unwrap();
            stream.write_all(first.as_bytes()).await.unwrap();
            send_line(
                &mut stream,
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}",
            )
            .await;
            assert_eq!(
                read_to_eof(stream).await,
                "",
                "refused first line: {first:?}"
            );
        }
    }

    /// An unauthenticated peer cannot grow memory with an endless first
    /// line: the listener reads at most the auth line's length, then closes.
    #[tokio::test]
    async fn oversized_first_line_is_refused_without_buffering() {
        let bridge = serve_workspace_mcp_tcp(build_bridge_server())
            .await
            .unwrap();
        let mut stream = TcpStream::connect(bridge.addr()).await.unwrap();
        let flood = vec![b'a'; 1024 * 1024];
        let _ = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            stream.write_all(&flood),
        )
        .await;
        assert_eq!(read_to_eof(stream).await, "");
    }

    /// Each listener mints its own secret, so one agent's secret never opens
    /// another agent's bridge.
    #[tokio::test]
    async fn each_listener_has_a_distinct_secret() {
        let a = serve_workspace_mcp_tcp(build_bridge_server())
            .await
            .unwrap();
        let b = serve_workspace_mcp_tcp(build_bridge_server())
            .await
            .unwrap();
        assert_eq!(a.auth_token().len(), 64);
        assert_ne!(a.auth_token(), b.auth_token());
        let mut stream = TcpStream::connect(b.addr()).await.unwrap();
        stream
            .write_all(crate::bridge_auth_line(a.auth_token()).as_bytes())
            .await
            .unwrap();
        try_send_line(
            &mut stream,
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}",
        )
        .await;
        assert_eq!(read_to_eof(stream).await, "");
    }

    #[tokio::test]
    async fn empty_and_malformed_lines_are_tolerated() {
        let bridge = serve_workspace_mcp_tcp(build_bridge_server())
            .await
            .unwrap();
        let mut stream = bridge.connect().await.unwrap();
        // A blank line and a non-JSON line both produce no response and must not
        // close the connection; the follow-up request still gets answered.
        send_line(&mut stream, "").await;
        send_line(&mut stream, "not-valid-json{").await;
        send_line(
            &mut stream,
            "{\"jsonrpc\":\"2.0\",\"id\":42,\"method\":\"initialize\"}",
        )
        .await;
        let (read, _w) = stream.into_split();
        let mut reader = BufReader::new(read);
        let line = read_next_line(&mut reader).await;
        let resp: Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(resp["id"], json!(42));
    }

    #[tokio::test]
    async fn notification_yields_no_response_line() {
        let bridge = serve_workspace_mcp_tcp(build_bridge_server())
            .await
            .unwrap();
        let mut stream = bridge.connect().await.unwrap();
        // A notification (no `id`) yields no response, then a request still works.
        send_line(
            &mut stream,
            "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}",
        )
        .await;
        send_line(
            &mut stream,
            "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"initialize\"}",
        )
        .await;
        let (read, _w) = stream.into_split();
        let mut reader = BufReader::new(read);
        let line = read_next_line(&mut reader).await;
        let resp: Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(resp["id"], json!(7), "notification must not consume a line");
    }

    #[tokio::test]
    async fn dropping_bridge_aborts_listener() {
        let bridge = serve_workspace_mcp_tcp(build_bridge_server())
            .await
            .unwrap();
        let addr = bridge.connect_addr();
        // Sanity: the listener accepts while the bridge handle is alive.
        TcpStream::connect(&addr).await.unwrap();
        let accept_loop = bridge.accept_loop_handle();
        drop(bridge);
        // Drop aborts the accept-loop task; await its completion, which drops
        // (and closes) the TcpListener it owns. Probing the port with fresh
        // connects instead is racy under a parallel test run: once the
        // ephemeral port is freed, a concurrent test binding 127.0.0.1:0 can
        // be handed the same port, making connects succeed against an
        // unrelated listener.
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(5));
        while !accept_loop.is_finished() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "accept loop still running 5s after McpBridge drop"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Concurrent per-request dispatch (monorepo#871): a long `tools/call`
    /// must never head-of-line block a liveness ping on the same connection.
    /// These tests drive `serve_mcp_tcp` with a gated mock dispatch so
    /// completion timing is fully controlled.
    mod concurrency {
        use std::collections::HashMap;
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        use serde_json::{json, Value};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
        use tokio::sync::Notify;
        use tokio::time::timeout;

        use crate::mcp_bridge::{serve_mcp_tcp, BridgeDispatch, McpBridge};

        /// Mock dispatch: `slow` requests park on a per-id gate until
        /// `release(id)`; any other request with an id answers immediately;
        /// notifications (no id) are recorded and yield `None`. A drop-guard
        /// counts `slow` futures cancelled before completion, which is how
        /// teardown-abort is observed.
        #[derive(Default)]
        struct TestDispatch {
            gates: Mutex<HashMap<i64, Arc<Notify>>>,
            started: Mutex<Vec<i64>>,
            notifications: Mutex<Vec<String>>,
            cancelled: Arc<AtomicUsize>,
        }

        impl TestDispatch {
            fn gate(&self, id: i64) -> Arc<Notify> {
                self.gates.lock().unwrap().entry(id).or_default().clone()
            }

            fn release(&self, id: i64) {
                self.gate(id).notify_one();
            }

            async fn wait_started(&self, id: i64) {
                let deadline = tokio::time::Instant::now()
                    + intentd_test_support::test_timeout(Duration::from_secs(2));
                while !self.started.lock().unwrap().contains(&id) {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "request {id} never reached dispatch"
                    );
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }

        struct AbortGuard {
            cancelled: Arc<AtomicUsize>,
            armed: bool,
        }

        impl Drop for AbortGuard {
            fn drop(&mut self) {
                if self.armed {
                    self.cancelled.fetch_add(1, Ordering::SeqCst);
                }
            }
        }

        impl BridgeDispatch for TestDispatch {
            fn dispatch(
                self: Arc<Self>,
                message: Value,
            ) -> Pin<Box<dyn Future<Output = Option<Value>> + Send>> {
                Box::pin(async move {
                    let method = message["method"].as_str().unwrap_or_default().to_string();
                    let Some(id) = message.get("id").and_then(Value::as_i64) else {
                        self.notifications.lock().unwrap().push(method);
                        return None;
                    };
                    self.started.lock().unwrap().push(id);
                    if method == "slow" {
                        let gate = self.gate(id);
                        let mut guard = AbortGuard {
                            cancelled: self.cancelled.clone(),
                            armed: true,
                        };
                        gate.notified().await;
                        guard.armed = false;
                    }
                    let payload_len =
                        usize::try_from(message["params"]["payload_len"].as_u64().unwrap_or(0))
                            .expect("value fits in usize");
                    Some(json!({
                        "jsonrpc": "2.0", "id": id,
                        "result": { "ok": true, "payload": "x".repeat(payload_len) }
                    }))
                })
            }
        }

        async fn start() -> (
            Arc<TestDispatch>,
            McpBridge,
            OwnedWriteHalf,
            BufReader<OwnedReadHalf>,
        ) {
            let dispatch = Arc::new(TestDispatch::default());
            let bridge = serve_mcp_tcp(dispatch.clone()).await.unwrap();
            let stream = bridge.connect().await.unwrap();
            let (read, write) = stream.into_split();
            (dispatch, bridge, write, BufReader::new(read))
        }

        async fn send(write: &mut OwnedWriteHalf, line: &str) {
            write.write_all(line.as_bytes()).await.unwrap();
            write.write_all(b"\n").await.unwrap();
            write.flush().await.unwrap();
        }

        async fn read_response(reader: &mut BufReader<OwnedReadHalf>) -> Value {
            let mut buf = String::new();
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(2)),
                reader.read_line(&mut buf),
            )
            .await
            .expect("read_line timed out")
            .expect("read_line ok");
            serde_json::from_str(buf.trim()).expect("response line must be whole JSON")
        }

        #[tokio::test]
        async fn slow_request_does_not_delay_subsequent_request() {
            let (dispatch, _bridge, mut write, mut reader) = start().await;
            send(&mut write, r#"{"jsonrpc":"2.0","id":1,"method":"slow"}"#).await;
            dispatch.wait_started(1).await;
            send(&mut write, r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#).await;
            let first = read_response(&mut reader).await;
            assert_eq!(
                first["id"],
                json!(2),
                "ping must not wait behind the stalled call"
            );
            dispatch.release(1);
            let second = read_response(&mut reader).await;
            assert_eq!(second["id"], json!(1));
        }

        #[tokio::test]
        async fn responses_complete_out_of_order() {
            let (dispatch, _bridge, mut write, mut reader) = start().await;
            for id in 1..=3 {
                send(
                    &mut write,
                    &format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"slow"}}"#),
                )
                .await;
                dispatch.wait_started(id).await;
            }
            for id in [3, 1, 2] {
                dispatch.release(id);
                let resp = read_response(&mut reader).await;
                assert_eq!(resp["id"], json!(id));
            }
        }

        #[tokio::test]
        async fn notification_yields_no_response_while_request_in_flight() {
            let (dispatch, _bridge, mut write, mut reader) = start().await;
            send(&mut write, r#"{"jsonrpc":"2.0","id":1,"method":"slow"}"#).await;
            dispatch.wait_started(1).await;
            send(
                &mut write,
                r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            )
            .await;
            send(&mut write, r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#).await;
            let first = read_response(&mut reader).await;
            assert_eq!(
                first["id"],
                json!(2),
                "notification must not consume a response line"
            );
            dispatch.release(1);
            let second = read_response(&mut reader).await;
            assert_eq!(second["id"], json!(1));
            assert_eq!(
                dispatch.notifications.lock().unwrap().as_slice(),
                ["notifications/initialized"]
            );
        }

        #[tokio::test]
        async fn concurrent_responses_are_whole_uninterleaved_lines() {
            let (dispatch, _bridge, mut write, mut reader) = start().await;
            let n = 8i64;
            for id in 1..=n {
                let payload_len = 64 * 1024 + id;
                send(
                    &mut write,
                    &format!(
                        r#"{{"jsonrpc":"2.0","id":{id},"method":"slow","params":{{"payload_len":{payload_len}}}}}"#
                    ),
                )
                .await;
                dispatch.wait_started(id).await;
            }
            for id in 1..=n {
                dispatch.release(id);
            }
            let mut seen = std::collections::HashSet::new();
            for _ in 0..n {
                let resp = read_response(&mut reader).await;
                let id = resp["id"].as_i64().expect("id must survive intact");
                let expected_len = usize::try_from(64 * 1024 + id).expect("value fits in usize");
                assert_eq!(
                    resp["result"]["payload"].as_str().unwrap().len(),
                    expected_len,
                    "payload for id {id} must be whole"
                );
                assert!(seen.insert(id), "duplicate response for id {id}");
            }
            assert_eq!(seen.len(), usize::try_from(n).expect("value fits in usize"));
        }

        #[tokio::test]
        async fn disconnect_mid_request_aborts_in_flight_task() {
            let (dispatch, _bridge, mut write, reader) = start().await;
            send(&mut write, r#"{"jsonrpc":"2.0","id":1,"method":"slow"}"#).await;
            dispatch.wait_started(1).await;
            drop(write);
            drop(reader);
            let deadline = tokio::time::Instant::now()
                + intentd_test_support::test_timeout(Duration::from_secs(2));
            while dispatch.cancelled.load(Ordering::SeqCst) == 0 {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "in-flight request task not aborted after disconnect"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }

    /// Dispatch watchdog (monorepo#2709): a dispatch wedged forever must
    /// still produce an error response line within the watchdog deadline —
    /// the deadline is enforced from a separate task, so it fires even when
    /// the dispatch future is stuck inside a single synchronous poll. These
    /// tests drive `serve_mcp_tcp_with_timeout` with a shortened deadline
    /// and a mock whose `wedge` method never resolves.
    mod watchdog {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        use serde_json::{json, Value};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
        use tokio::time::timeout;

        use crate::mcp_bridge::{
            effective_dispatch_timeout, serve_mcp_tcp_with_timeout, BridgeDispatch, McpBridge,
            BRIDGE_DISPATCH_TIMEOUT_CODE, BRIDGE_DISPATCH_TIMEOUT_MESSAGE,
            DISPATCH_WATCHDOG_TIMEOUT, MAX_IN_FLIGHT_REQUESTS,
        };

        /// Generous relative to the per-line read budget below so a stalled
        /// CI runner cannot invert response ordering into a flake.
        const TEST_DEADLINE: Duration = Duration::from_millis(500);

        /// Mock dispatch: `wedge` parks forever (request or notification);
        /// any other request answers immediately; non-wedged notifications
        /// are recorded and yield `None`. A drop-guard counts wedged futures
        /// cancelled before completion, which is how the watchdog abort is
        /// observed.
        #[derive(Default)]
        struct WedgeDispatch {
            notifications: Mutex<Vec<String>>,
            cancelled: Arc<AtomicUsize>,
        }

        struct AbortGuard(Arc<AtomicUsize>);

        impl Drop for AbortGuard {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        impl BridgeDispatch for WedgeDispatch {
            fn dispatch(
                self: Arc<Self>,
                message: Value,
            ) -> Pin<Box<dyn Future<Output = Option<Value>> + Send>> {
                Box::pin(async move {
                    let method = message["method"].as_str().unwrap_or_default().to_string();
                    if method == "wedge" {
                        let _guard = AbortGuard(self.cancelled.clone());
                        std::future::pending::<()>().await;
                        unreachable!("wedge dispatch never resolves");
                    }
                    let Some(id) = message.get("id") else {
                        self.notifications.lock().unwrap().push(method);
                        return None;
                    };
                    Some(json!({ "jsonrpc": "2.0", "id": id, "result": { "ok": true } }))
                })
            }
        }

        async fn start() -> (
            Arc<WedgeDispatch>,
            McpBridge,
            OwnedWriteHalf,
            BufReader<OwnedReadHalf>,
        ) {
            let dispatch = Arc::new(WedgeDispatch::default());
            let bridge = serve_mcp_tcp_with_timeout(dispatch.clone(), TEST_DEADLINE)
                .await
                .unwrap();
            let stream = bridge.connect().await.unwrap();
            let (read, write) = stream.into_split();
            (dispatch, bridge, write, BufReader::new(read))
        }

        async fn send(write: &mut OwnedWriteHalf, line: &str) {
            write.write_all(line.as_bytes()).await.unwrap();
            write.write_all(b"\n").await.unwrap();
            write.flush().await.unwrap();
        }

        async fn read_response(reader: &mut BufReader<OwnedReadHalf>) -> Value {
            let mut buf = String::new();
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(2)),
                reader.read_line(&mut buf),
            )
            .await
            .expect("read_line timed out")
            .expect("read_line ok");
            serde_json::from_str(buf.trim()).expect("response line must be whole JSON")
        }

        async fn wait_cancelled(dispatch: &WedgeDispatch, n: usize) {
            let deadline = tokio::time::Instant::now()
                + intentd_test_support::test_timeout(Duration::from_secs(2));
            while dispatch.cancelled.load(Ordering::SeqCst) < n {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "wedged dispatch task not aborted by the watchdog"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        #[tokio::test]
        async fn wedged_request_gets_timeout_error_and_concurrent_fast_request_succeeds() {
            let (dispatch, _bridge, mut write, mut reader) = start().await;
            send(&mut write, r#"{"jsonrpc":"2.0","id":1,"method":"wedge"}"#).await;
            send(&mut write, r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#).await;
            // Collect both responses id-keyed rather than asserting arrival
            // order (CI-scheduler tolerant). The wedged dispatch parks
            // forever, so the fast response arriving at all — within the
            // read budget — already proves it did not queue behind it.
            let mut by_id = std::collections::HashMap::new();
            for _ in 0..2 {
                let response = read_response(&mut reader).await;
                by_id.insert(response["id"].as_i64().unwrap(), response);
            }
            assert_eq!(by_id[&2]["result"]["ok"], json!(true));
            let timed_out = &by_id[&1];
            assert_eq!(
                timed_out["error"]["code"],
                json!(BRIDGE_DISPATCH_TIMEOUT_CODE)
            );
            assert_eq!(
                timed_out["error"]["message"],
                json!(BRIDGE_DISPATCH_TIMEOUT_MESSAGE)
            );
            assert_eq!(timed_out["error"]["data"]["retryable"], json!(false));
            wait_cancelled(&dispatch, 1).await;
            // The connection keeps serving after the watchdog fired.
            send(&mut write, r#"{"jsonrpc":"2.0","id":3,"method":"ping"}"#).await;
            let third = read_response(&mut reader).await;
            assert_eq!(third["id"], json!(3));
        }

        /// `id: null` marks a request (matching `handle_message` and the
        /// stdio proxy's `request_id`), so a wedged null-id request gets a
        /// synthesized error line carrying `id: null`.
        #[tokio::test]
        async fn wedged_null_id_request_gets_timeout_error_with_null_id() {
            let (dispatch, _bridge, mut write, mut reader) = start().await;
            send(
                &mut write,
                r#"{"jsonrpc":"2.0","id":null,"method":"wedge"}"#,
            )
            .await;
            let response = read_response(&mut reader).await;
            assert!(response["id"].is_null());
            assert_eq!(
                response["error"]["code"],
                json!(BRIDGE_DISPATCH_TIMEOUT_CODE)
            );
            wait_cancelled(&dispatch, 1).await;
        }

        /// Saturation: with every in-flight permit held by wedged requests,
        /// the watchdog path must release the permits — the one queued
        /// request behind the full semaphore can only be answered if it does.
        #[tokio::test]
        async fn watchdog_releases_semaphore_permits_at_saturation() {
            let (dispatch, _bridge, mut write, mut reader) = start().await;
            for i in 0..MAX_IN_FLIGHT_REQUESTS {
                send(
                    &mut write,
                    &format!(r#"{{"jsonrpc":"2.0","id":{i},"method":"wedge"}}"#),
                )
                .await;
            }
            send(&mut write, r#"{"jsonrpc":"2.0","id":100,"method":"ping"}"#).await;
            let mut timeout_errors = 0;
            let mut ping_ok = false;
            for _ in 0..=MAX_IN_FLIGHT_REQUESTS {
                let response = read_response(&mut reader).await;
                if response["id"] == json!(100) {
                    assert_eq!(response["result"]["ok"], json!(true));
                    ping_ok = true;
                } else {
                    assert_eq!(
                        response["error"]["code"],
                        json!(BRIDGE_DISPATCH_TIMEOUT_CODE)
                    );
                    timeout_errors += 1;
                }
            }
            assert!(ping_ok, "queued request must run once a permit frees");
            assert_eq!(timeout_errors, MAX_IN_FLIGHT_REQUESTS);
            wait_cancelled(&dispatch, MAX_IN_FLIGHT_REQUESTS).await;
        }

        /// The production deadline keeps clear of a raised eval budget: the
        /// 120s floor holds for the 30s default, and an
        /// `INTENTD_WORKSPACE_API_TIMEOUT_MS` override past half the floor
        /// scales the deadline to twice the budget.
        #[test]
        fn effective_dispatch_timeout_floors_and_scales() {
            assert_eq!(
                effective_dispatch_timeout(Duration::from_secs(30)),
                DISPATCH_WATCHDOG_TIMEOUT
            );
            assert_eq!(
                effective_dispatch_timeout(Duration::from_secs(60)),
                DISPATCH_WATCHDOG_TIMEOUT
            );
            assert_eq!(
                effective_dispatch_timeout(Duration::from_secs(90)),
                Duration::from_secs(180)
            );
        }

        #[tokio::test]
        async fn wedged_notification_is_aborted_without_a_response_line() {
            let (dispatch, _bridge, mut write, mut reader) = start().await;
            send(&mut write, r#"{"jsonrpc":"2.0","method":"wedge"}"#).await;
            // Wait for the watchdog to abort the wedged notification, then
            // prove no error line was synthesized for it: the next response
            // on the wire belongs to the ping sent afterwards.
            wait_cancelled(&dispatch, 1).await;
            send(&mut write, r#"{"jsonrpc":"2.0","id":7,"method":"ping"}"#).await;
            let response = read_response(&mut reader).await;
            assert_eq!(
                response["id"],
                json!(7),
                "a wedged notification must not synthesize a response line"
            );
        }
    }

    /// Stdio-bridge resilience (monorepo#871, monorepo#908): initial-connect
    /// retry with stdin buffering, mid-session reconnect, and synthesized
    /// errors while disconnected mid-session — retryable for ids never
    /// written to the socket, non-retryable outcome-unknown for ids already
    /// delivered to the listener (monorepo#1530). `run_bridge` is driven
    /// with in-memory duplex streams in place of stdin/stdout and shrunk retry
    /// knobs so tests stay fast.
    mod stdio_bridge_resilience {
        use std::net::SocketAddr;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::sync::Arc;
        use std::task::{Context, Poll};
        use std::time::Duration;

        use serde_json::{json, Value};
        use tokio::io::{
            AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, DuplexStream,
        };
        use tokio::net::{TcpListener, TcpStream};
        use tokio::sync::Notify;
        use tokio::task::JoinHandle;
        use tokio::time::{sleep, timeout};

        use crate::mcp_bridge::{
            pump_session, run_bridge, run_bridge_with, BridgeRetryConfig, SessionEnd,
            BRIDGE_DISCONNECTED_CODE, BRIDGE_DISCONNECTED_MESSAGE, BRIDGE_OUTCOME_UNKNOWN_CODE,
            BRIDGE_OUTCOME_UNKNOWN_MESSAGE, INITIAL_BUFFER_MAX_BYTES, INITIAL_BUFFER_MAX_LINES,
        };

        fn fast_cfg() -> BridgeRetryConfig {
            BridgeRetryConfig {
                initial_attempts: 50,
                reconnect_window: Duration::from_secs(2),
                backoff_start: Duration::from_millis(10),
                backoff_cap: Duration::from_millis(20),
                // Generous so gated test connectors (monorepo#906 regressions)
                // never hit the per-attempt bound.
                connect_timeout: Duration::from_secs(5),
            }
        }

        struct BridgeHarness {
            stdin: DuplexStream,
            stdout: BufReader<DuplexStream>,
            handle: JoinHandle<std::io::Result<()>>,
        }

        fn spawn_bridge(addr: SocketAddr, cfg: BridgeRetryConfig) -> BridgeHarness {
            let (stdin, stdin_remote) = tokio::io::duplex(64 * 1024);
            let (stdout_remote, stdout) = tokio::io::duplex(64 * 1024);
            let handle = tokio::spawn(async move {
                run_bridge(&addr.to_string(), stdin_remote, stdout_remote, cfg, None).await
            });
            BridgeHarness {
                stdin,
                stdout: BufReader::new(stdout),
                handle,
            }
        }

        /// [`spawn_bridge`] with an injected connector (monorepo#906 tests).
        fn spawn_bridge_with_connector<C, Fut>(
            addr: SocketAddr,
            cfg: BridgeRetryConfig,
            connect: C,
        ) -> BridgeHarness
        where
            C: FnMut() -> Fut + Send + 'static,
            Fut: std::future::Future<Output = std::io::Result<TcpStream>> + Send,
        {
            let (stdin, stdin_remote) = tokio::io::duplex(64 * 1024);
            let (stdout_remote, stdout) = tokio::io::duplex(64 * 1024);
            let handle = tokio::spawn(async move {
                run_bridge_with(&addr.to_string(), stdin_remote, stdout_remote, cfg, connect).await
            });
            BridgeHarness {
                stdin,
                stdout: BufReader::new(stdout),
                handle,
            }
        }

        impl BridgeHarness {
            async fn send_request(&mut self, id: i64) {
                let line = format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"ping\"}}\n");
                self.stdin.write_all(line.as_bytes()).await.unwrap();
                self.stdin.flush().await.unwrap();
            }

            async fn read_response(&mut self) -> Value {
                let mut line = String::new();
                timeout(
                    intentd_test_support::test_timeout(Duration::from_secs(5)),
                    self.stdout.read_line(&mut line),
                )
                .await
                .expect("bridge stdout read timed out")
                .expect("bridge stdout read failed");
                serde_json::from_str(line.trim()).expect("bridge stdout line is JSON")
            }
        }

        fn assert_disconnected_error(resp: &Value, id: i64) {
            assert_eq!(resp["id"], json!(id));
            assert_eq!(resp["error"]["code"], json!(BRIDGE_DISCONNECTED_CODE));
            assert_eq!(resp["error"]["message"], json!(BRIDGE_DISCONNECTED_MESSAGE));
            assert_eq!(resp["error"]["data"]["retryable"], json!(true));
        }

        fn assert_outcome_unknown_error(resp: &Value, id: i64) {
            assert_eq!(resp["id"], json!(id));
            assert_eq!(resp["error"]["code"], json!(BRIDGE_OUTCOME_UNKNOWN_CODE));
            assert_eq!(
                resp["error"]["message"],
                json!(BRIDGE_OUTCOME_UNKNOWN_MESSAGE)
            );
            assert_eq!(resp["error"]["data"]["retryable"], json!(false));
        }

        /// Answer every request line on `stream` with `{"ok":true}`.
        async fn answer_requests(stream: TcpStream) {
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let resp = json!({"jsonrpc":"2.0","id":msg["id"],"result":{"ok":true}});
                let out = format!("{resp}\n");
                if write.write_all(out.as_bytes()).await.is_err() {
                    break;
                }
            }
        }

        /// Bind a listener on an ephemeral port, then free the port so nothing
        /// is listening at that address (yet).
        async fn reserve_free_addr() -> SocketAddr {
            let probe = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = probe.local_addr().unwrap();
            drop(probe);
            addr
        }

        #[tokio::test]
        async fn initial_connect_retries_until_listener_appears() {
            let addr = reserve_free_addr().await;
            let mut bridge = spawn_bridge(addr, fast_cfg());
            // Bind only after the bridge has started (and failed) connecting.
            sleep(Duration::from_millis(50)).await;
            let listener = TcpListener::bind(addr).await.unwrap();
            let (conn, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .expect("bridge never retried the connect")
            .unwrap();
            tokio::spawn(answer_requests(conn));

            bridge.send_request(1).await;
            let resp = bridge.read_response().await;
            assert_eq!(resp["id"], json!(1));
            assert_eq!(resp["result"]["ok"], json!(true));
        }

        /// A request written before the listener is reachable is buffered
        /// during the initial connect window (monorepo#908) — never answered
        /// with `-32001` — and gets the real server response once the connect
        /// succeeds a couple of backoff cycles later.
        #[tokio::test]
        async fn initial_window_buffers_requests_until_listener_appears() {
            let addr = reserve_free_addr().await;
            let mut bridge = spawn_bridge(addr, fast_cfg());
            // Written while nothing is listening: must be buffered, not
            // answered with the retryable error.
            bridge.send_request(1).await;
            // Let the bridge burn a couple of backoff cycles first.
            sleep(Duration::from_millis(50)).await;
            let listener = TcpListener::bind(addr).await.unwrap();
            let (conn, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .expect("bridge never retried the connect")
            .unwrap();
            tokio::spawn(answer_requests(conn));
            // The FIRST line on stdout is the real response for id 1; a
            // pre-fix bridge writes the -32001 reject here instead.
            let resp = bridge.read_response().await;
            assert_eq!(resp["id"], json!(1));
            assert_eq!(
                resp["result"]["ok"],
                json!(true),
                "buffered request must get the real response, got: {resp}"
            );
        }

        /// Initial-window exhaustion still surfaces `Err` (the bridge exits
        /// non-zero) and the buffered request is never answered — no `-32001`
        /// is written for it (monorepo#908).
        #[tokio::test]
        async fn initial_window_exhaustion_errors_without_answering_buffered_requests() {
            let addr = reserve_free_addr().await;
            let cfg = BridgeRetryConfig {
                initial_attempts: 5,
                ..fast_cfg()
            };
            let mut bridge = spawn_bridge(addr, cfg);
            bridge.send_request(7).await;
            // The bounded retry gives up with the connect error.
            let result = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                bridge.handle,
            )
            .await
            .expect("bridge did not give up in time")
            .unwrap();
            assert!(
                result.is_err(),
                "initial-connect give-up must surface an error"
            );
            // Nothing was written to stdout for the buffered request.
            let mut leftover = String::new();
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                bridge.stdout.read_to_string(&mut leftover),
            )
            .await
            .expect("stdout drain timed out")
            .expect("stdout drain failed");
            assert!(
                leftover.is_empty(),
                "no response may be written for buffered requests on give-up: {leftover}"
            );
        }

        /// Lines past the defensive initial-window buffer cap fall back to
        /// the retryable disconnected error instead of growing the buffer
        /// unboundedly (monorepo#908).
        #[tokio::test]
        async fn initial_buffer_overflow_falls_back_to_retryable_error() {
            let addr = reserve_free_addr().await;
            let mut bridge = spawn_bridge(addr, fast_cfg());
            for id in 0..(i64::try_from(INITIAL_BUFFER_MAX_LINES).expect("small const")) {
                bridge.send_request(id).await;
            }
            // The line past the cap is rejected with the retryable error.
            bridge.send_request(9999).await;
            let resp = bridge.read_response().await;
            assert_disconnected_error(&resp, 9999);
        }

        /// The byte cap rejects an oversized line, and overflow is sticky:
        /// once any line has been rejected, later lines that would fit are
        /// rejected too, so a later request can never be served after an
        /// earlier one failed (monorepo#908).
        #[tokio::test]
        async fn initial_buffer_byte_cap_overflow_is_sticky() {
            let addr = reserve_free_addr().await;
            let mut bridge = spawn_bridge(addr, fast_cfg());
            // One line larger than the whole byte cap is rejected outright.
            let big = format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\",\"params\":{{\"pad\":\"{}\"}}}}\n",
                "x".repeat(INITIAL_BUFFER_MAX_BYTES)
            );
            bridge.stdin.write_all(big.as_bytes()).await.unwrap();
            bridge.stdin.flush().await.unwrap();
            let resp = bridge.read_response().await;
            assert_disconnected_error(&resp, 1);
            // A small line that would fit is rejected too — overflow is sticky.
            bridge.send_request(2).await;
            let resp = bridge.read_response().await;
            assert_disconnected_error(&resp, 2);
        }

        /// Buffered lines participate in `pending` tracking once flushed: a
        /// TCP drop right after the flush still synthesizes an error for the
        /// buffered id (monorepo#908) — and since the line was delivered to
        /// the listener, it is the non-retryable outcome-unknown error
        /// (monorepo#1530).
        #[tokio::test]
        async fn buffered_request_gets_outcome_unknown_error_if_tcp_drops_after_flush() {
            let addr = reserve_free_addr().await;
            let mut bridge = spawn_bridge(addr, fast_cfg());
            bridge.send_request(9).await;
            sleep(Duration::from_millis(50)).await;
            let listener = TcpListener::bind(addr).await.unwrap();
            let (conn, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .expect("bridge never connected")
            .unwrap();
            // Read the flushed request, then drop the connection without
            // answering it.
            let (read, write) = conn.into_split();
            let mut lines = BufReader::new(read).lines();
            let line = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                lines.next_line(),
            )
            .await
            .expect("buffered request never flushed to the connection")
            .unwrap()
            .unwrap();
            let msg: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(msg["id"], json!(9), "buffered line is flushed in order");
            drop(write);
            drop(lines);
            let resp = bridge.read_response().await;
            assert_outcome_unknown_error(&resp, 9);
        }

        #[tokio::test]
        async fn reconnects_after_mid_session_drop() {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut bridge = spawn_bridge(addr, fast_cfg());

            // First connection answers one request, then the server drops it.
            let (conn1, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .unwrap()
            .unwrap();
            let (read1, mut write1) = conn1.into_split();
            bridge.send_request(1).await;
            let mut lines1 = BufReader::new(read1).lines();
            let line = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                lines1.next_line(),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            let msg: Value = serde_json::from_str(&line).unwrap();
            let resp = json!({"jsonrpc":"2.0","id":msg["id"],"result":{"ok":true}});
            write1
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            let resp = bridge.read_response().await;
            assert_eq!(resp["id"], json!(1));
            drop(write1);
            drop(lines1);

            // The bridge reconnects to the same addr; the second connection
            // serves the follow-up request and stdio never closed in between.
            let (conn2, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .expect("bridge never reconnected")
            .unwrap();
            tokio::spawn(answer_requests(conn2));
            bridge.send_request(2).await;
            let resp = bridge.read_response().await;
            assert_eq!(resp["id"], json!(2));
            assert_eq!(resp["result"]["ok"], json!(true));
        }

        /// The bridge authenticates on every connection, including a
        /// mid-session reconnect: the listener refuses any connection whose
        /// first line is not the secret, so a reconnect that skipped it would
        /// silently lose the session.
        #[tokio::test]
        async fn every_connect_and_reconnect_presents_the_bridge_secret() {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (stdin, stdin_remote) = tokio::io::duplex(64 * 1024);
            let (stdout_remote, stdout) = tokio::io::duplex(64 * 1024);
            let handle = tokio::spawn(async move {
                run_bridge(
                    &addr.to_string(),
                    stdin_remote,
                    stdout_remote,
                    fast_cfg(),
                    Some("s3cret".to_string()),
                )
                .await
            });
            let mut bridge = BridgeHarness {
                stdin,
                stdout: BufReader::new(stdout),
                handle,
            };
            let expected = crate::bridge_auth_line("s3cret");
            for id in [1, 2] {
                let (conn, _) = timeout(
                    intentd_test_support::test_timeout(Duration::from_secs(5)),
                    listener.accept(),
                )
                .await
                .expect("bridge connected")
                .unwrap();
                let (read, mut write) = conn.into_split();
                let mut lines = BufReader::new(read).lines();
                bridge.send_request(id).await;
                let first = timeout(
                    intentd_test_support::test_timeout(Duration::from_secs(5)),
                    lines.next_line(),
                )
                .await
                .unwrap()
                .unwrap()
                .unwrap();
                assert_eq!(format!("{first}\n"), expected, "connection {id}");
                let line = timeout(
                    intentd_test_support::test_timeout(Duration::from_secs(5)),
                    lines.next_line(),
                )
                .await
                .unwrap()
                .unwrap()
                .unwrap();
                let msg: Value = serde_json::from_str(&line).unwrap();
                let resp = json!({"jsonrpc":"2.0","id":msg["id"],"result":{"ok":true}});
                write
                    .write_all(format!("{resp}\n").as_bytes())
                    .await
                    .unwrap();
                assert_eq!(bridge.read_response().await["id"], json!(id));
                // Drop the connection; the bridge must reconnect and
                // authenticate again for the next request.
            }
        }

        /// Regression for monorepo#906: a stdin line that races a *pending*
        /// mid-session reconnect attempt must be decided by that attempt's
        /// outcome, not rejected against possibly stale readiness. The gated
        /// connector pins the bridge in "attempt in flight" while the test
        /// writes the request; a pre-fix bridge answers `-32001` here, the
        /// fixed bridge holds the line and forwards it on the fresh
        /// connection.
        #[tokio::test]
        async fn line_racing_pending_reconnect_is_forwarded_when_attempt_succeeds() {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let attempts = Arc::new(AtomicU32::new(0));
            let gate = Arc::new(Notify::new());
            let connect = {
                let attempts = attempts.clone();
                let gate = gate.clone();
                move || {
                    let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    let gate = gate.clone();
                    async move {
                        if n >= 2 {
                            gate.notified().await;
                        }
                        TcpStream::connect(addr).await
                    }
                }
            };
            let mut bridge = spawn_bridge_with_connector(addr, fast_cfg(), connect);

            // Session 1: answer one request cleanly, then drop the TCP side.
            let (conn1, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .unwrap()
            .unwrap();
            let (read1, mut write1) = conn1.into_split();
            bridge.send_request(1).await;
            let mut lines1 = BufReader::new(read1).lines();
            let line = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                lines1.next_line(),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            let msg: Value = serde_json::from_str(&line).unwrap();
            let resp = json!({"jsonrpc":"2.0","id":msg["id"],"result":{"ok":true}});
            write1
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            let resp = bridge.read_response().await;
            assert_eq!(resp["id"], json!(1));
            drop(write1);
            drop(lines1);

            // Wait until reconnect attempt 2 is in flight (parked on the gate).
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                async {
                    while attempts.load(Ordering::SeqCst) < 2 {
                        sleep(Duration::from_millis(5)).await;
                    }
                },
            )
            .await
            .expect("bridge never started the reconnect attempt");

            // This request races the pending attempt: it must be held, not
            // rejected with -32001. While the gate keeps the attempt pending,
            // stdout must stay silent — a pre-fix bridge writes the reject in
            // this window (this wait also gives the bridge time to consume
            // the line before the gate opens, so the race is exercised).
            bridge.send_request(2).await;
            let mut peek = String::new();
            // fixed-deadline: allow — stays under fast_cfg()'s 2s reconnect_window, after which the bridge may legitimately reject
            let silent = timeout(
                Duration::from_millis(200),
                bridge.stdout.read_line(&mut peek),
            )
            .await;
            assert!(
                silent.is_err(),
                "no reject may be written while the attempt is pending, got: {peek}"
            );
            gate.notify_one();

            let (conn2, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .expect("bridge never completed the reconnect")
            .unwrap();
            tokio::spawn(answer_requests(conn2));

            let resp = bridge.read_response().await;
            assert_eq!(resp["id"], json!(2));
            assert_eq!(
                resp["result"]["ok"],
                json!(true),
                "request racing a successful reconnect must be forwarded, got: {resp}"
            );
        }

        /// Companion to the race regression (monorepo#906): when the pending
        /// attempt the line raced *fails*, the held line gets the retryable
        /// disconnected error — held lines are decided by the attempt's
        /// outcome, never silently dropped.
        #[tokio::test]
        async fn line_racing_pending_reconnect_gets_retryable_error_when_attempt_fails() {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let attempts = Arc::new(AtomicU32::new(0));
            let gate = Arc::new(Notify::new());
            let connect = {
                let attempts = attempts.clone();
                let gate = gate.clone();
                move || {
                    let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    let gate = gate.clone();
                    async move {
                        if n == 1 {
                            TcpStream::connect(addr).await
                        } else {
                            gate.notified().await;
                            Err(std::io::Error::new(
                                std::io::ErrorKind::ConnectionRefused,
                                "gated refuse",
                            ))
                        }
                    }
                }
            };
            let mut bridge = spawn_bridge_with_connector(addr, fast_cfg(), connect);

            // Session 1: answer one request cleanly, then drop the TCP side.
            let (conn1, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .unwrap()
            .unwrap();
            let (read1, mut write1) = conn1.into_split();
            bridge.send_request(1).await;
            let mut lines1 = BufReader::new(read1).lines();
            let line = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                lines1.next_line(),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            let msg: Value = serde_json::from_str(&line).unwrap();
            let resp = json!({"jsonrpc":"2.0","id":msg["id"],"result":{"ok":true}});
            write1
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            let resp = bridge.read_response().await;
            assert_eq!(resp["id"], json!(1));
            drop(write1);
            drop(lines1);

            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                async {
                    while attempts.load(Ordering::SeqCst) < 2 {
                        sleep(Duration::from_millis(5)).await;
                    }
                },
            )
            .await
            .expect("bridge never started the reconnect attempt");

            // Held while the gated attempt is pending: stdout stays silent
            // until the attempt fails (this wait also gives the bridge time
            // to consume the line before the gate opens).
            bridge.send_request(2).await;
            let mut peek = String::new();
            // fixed-deadline: allow — stays under fast_cfg()'s 2s reconnect_window, after which the bridge may legitimately reject
            let silent = timeout(
                Duration::from_millis(200),
                bridge.stdout.read_line(&mut peek),
            )
            .await;
            assert!(
                silent.is_err(),
                "no reject may be written while the attempt is pending, got: {peek}"
            );
            gate.notify_one();

            let resp = bridge.read_response().await;
            assert_disconnected_error(&resp, 2);
        }

        /// An in-flight id delivered to the listener before the drop is
        /// answered with the non-retryable outcome-unknown error — the
        /// listener may have executed it, so a blind retry could double-apply
        /// a non-idempotent call (monorepo#1530).
        #[tokio::test]
        async fn delivered_in_flight_ids_get_outcome_unknown_error_when_connection_drops() {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut bridge = spawn_bridge(addr, fast_cfg());

            let (conn1, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .unwrap()
            .unwrap();
            let (read1, write1) = conn1.into_split();
            // Forwarded but never answered: the server reads the request and
            // then drops the connection.
            bridge.send_request(9).await;
            let mut lines1 = BufReader::new(read1).lines();
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                lines1.next_line(),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            drop(write1);
            drop(lines1);

            let resp = bridge.read_response().await;
            assert_outcome_unknown_error(&resp, 9);
        }

        /// An `AsyncWrite` that forwards the first `remaining` `poll_write`
        /// calls to `inner` and then fails, injecting a deterministic
        /// mid-flush TCP drop. `write_line` issues two writes per line
        /// (payload + newline), so `remaining = 2 * n` delivers exactly `n`
        /// lines before the drop.
        struct FailAfterWrites<W> {
            inner: W,
            remaining: usize,
        }

        impl<W: AsyncWrite + Unpin> AsyncWrite for FailAfterWrites<W> {
            fn poll_write(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                if self.remaining == 0 {
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "injected tcp drop",
                    )));
                }
                self.remaining -= 1;
                Pin::new(&mut self.inner).poll_write(cx, buf)
            }

            fn poll_flush(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Pin::new(&mut self.inner).poll_flush(cx)
            }

            fn poll_shutdown(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Pin::new(&mut self.inner).poll_shutdown(cx)
            }
        }

        /// A TCP drop *mid-flush* classifies the buffered batch precisely:
        /// the prefix already written to the socket gets the non-retryable
        /// outcome-unknown error, the never-written suffix keeps the
        /// retryable disconnected error (monorepo#1530).
        #[tokio::test]
        async fn partial_flush_splits_outcome_unknown_from_retryable() {
            let (tcp_write, _tcp_sink) = tokio::io::duplex(4096);
            // Two writes per line: line 1 is delivered, line 2 hits the drop.
            let tcp_write = FailAfterWrites {
                inner: tcp_write,
                remaining: 2,
            };
            let (_stdin_write, stdin_read) = tokio::io::duplex(4096);
            let mut input = BufReader::new(stdin_read).lines();
            let (mut out_write, out_read) = tokio::io::duplex(4096);
            let buffered = vec![
                json!({"jsonrpc":"2.0","id":1,"method":"tools/call"}).to_string(),
                json!({"jsonrpc":"2.0","id":2,"method":"tools/call"}).to_string(),
            ];
            let end = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                pump_session(
                    tokio::io::empty(),
                    tcp_write,
                    buffered,
                    &mut input,
                    &mut out_write,
                ),
            )
            .await
            .expect("pump_session hung")
            .unwrap();
            assert!(matches!(end, SessionEnd::TcpDropped));
            drop(out_write);
            let mut out_lines = BufReader::new(out_read).lines();
            let mut by_id = std::collections::HashMap::new();
            for _ in 0..2 {
                let line = out_lines.next_line().await.unwrap().unwrap();
                let resp: Value = serde_json::from_str(&line).unwrap();
                by_id.insert(resp["id"].as_i64().unwrap(), resp);
            }
            assert_outcome_unknown_error(&by_id[&1], 1);
            assert_disconnected_error(&by_id[&2], 2);
            assert_eq!(out_lines.next_line().await.unwrap(), None);
        }

        /// Notifications carry no `id` and get no synthesized response on a
        /// drop: after a delivered notification and a delivered request, only
        /// the request is answered.
        #[tokio::test]
        async fn notification_gets_no_synthesized_response_on_drop() {
            let (tcp_write, _tcp_sink) = tokio::io::duplex(4096);
            let (_stdin_write, stdin_read) = tokio::io::duplex(4096);
            let mut input = BufReader::new(stdin_read).lines();
            let (mut out_write, out_read) = tokio::io::duplex(4096);
            let buffered = vec![
                json!({"jsonrpc":"2.0","method":"notifications/initialized"}).to_string(),
                json!({"jsonrpc":"2.0","id":5,"method":"tools/call"}).to_string(),
            ];
            // The empty TCP read side yields EOF right after the flush, so
            // the session ends as TcpDropped with both lines delivered.
            let end = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                pump_session(
                    tokio::io::empty(),
                    tcp_write,
                    buffered,
                    &mut input,
                    &mut out_write,
                ),
            )
            .await
            .expect("pump_session hung")
            .unwrap();
            assert!(matches!(end, SessionEnd::TcpDropped));
            drop(out_write);
            let mut out_lines = BufReader::new(out_read).lines();
            let line = out_lines.next_line().await.unwrap().unwrap();
            let resp: Value = serde_json::from_str(&line).unwrap();
            assert_outcome_unknown_error(&resp, 5);
            assert_eq!(out_lines.next_line().await.unwrap(), None);
        }

        #[tokio::test]
        async fn gap_requests_error_and_bridge_exits_cleanly_after_window() {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let cfg = BridgeRetryConfig {
                reconnect_window: Duration::from_millis(300),
                ..fast_cfg()
            };
            let mut bridge = spawn_bridge(addr, cfg);

            let (conn1, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .unwrap()
            .unwrap();
            // Kill the connection and the listener: the daemon is gone for good.
            drop(conn1);
            drop(listener);

            // Let the bridge observe the drop before sending: a line racing
            // the not-yet-noticed drop can be written to the dead socket and
            // classified delivered (-32002) instead of exercising the gap
            // path this test is about.
            sleep(Duration::from_millis(50)).await;

            // A request during the reconnect gap gets the retryable error.
            // Tolerate one -32002 in case the request still raced the
            // not-yet-noticed dead socket (safe at-most-once direction); the
            // follow-up request is then guaranteed to hit the gap path.
            bridge.send_request(2).await;
            let resp = bridge.read_response().await;
            if resp["error"]["code"] == json!(BRIDGE_OUTCOME_UNKNOWN_CODE) {
                bridge.send_request(3).await;
                let resp = bridge.read_response().await;
                assert_disconnected_error(&resp, 3);
            } else {
                assert_disconnected_error(&resp, 2);
            }

            // Once the reconnect window is exhausted the bridge exits cleanly.
            let result = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                bridge.handle,
            )
            .await
            .expect("bridge did not exit after reconnect window")
            .unwrap();
            assert!(
                result.is_ok(),
                "reconnect give-up must exit cleanly: {result:?}"
            );
        }

        #[tokio::test]
        async fn stdin_eof_ends_bridge_cleanly() {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let bridge = spawn_bridge(addr, fast_cfg());
            let (conn, _) = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .unwrap()
            .unwrap();
            tokio::spawn(answer_requests(conn));
            drop(bridge.stdin);
            let result = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                bridge.handle,
            )
            .await
            .expect("bridge did not exit on stdin EOF")
            .unwrap();
            assert!(result.is_ok(), "stdin EOF must exit cleanly: {result:?}");
        }
    }
}

// Discrete workspace-metadata tool tests removed in WSAPI-8: the daemon no
// longer registers `get_workspace_details` / `set_workspace_title` /
// `set_workspace_status_message`. Their bindings are exercised through
// `workspace_api` inside `wsapi3_bindings_tests` and friends.
#[cfg(test)]
mod _removed_workspace_metadata_tool_tests {
    // Intentionally empty — module preserved as a landing pad for the docs
    // comment above. The original tests targeted discrete daemon tools that
    // no longer exist post-cutover.
}
#[cfg(all(test, any()))]
mod _dead_workspace_metadata_tool_tests {
    use std::sync::{Arc, Mutex};

    use intent_core::{
        BoxFuture, Result, Workspace, WorkspaceActivity, WorkspaceApi, WorkspaceAttention,
        WorkspaceId, WorkspaceStatus, WorkspaceUpdate,
    };
    use serde_json::{json, Value};

    use crate::WorkspaceMcpServer;

    struct WorkspaceMockApi {
        ws: Mutex<Workspace>,
        updates: Mutex<Vec<WorkspaceUpdate>>,
    }

    impl WorkspaceMockApi {
        fn new(id: &str, title: &str, branch: &str) -> Arc<Self> {
            let now = "2026-01-01T00:00:00Z".to_string();
            let ws = Workspace {
                id: WorkspaceId::from_string(id),
                title: title.to_string(),
                branch: branch.to_string(),
                base_ref: None,
                base_commit_sha: None,
                status: WorkspaceStatus::Active,
                status_message: None,
                status_image_asset_id: None,
                activity: WorkspaceActivity::Idle,
                attention: WorkspaceAttention::None,
                created_at: now.clone(),
                updated_at: now,
                last_activity: None,
                last_content_activity: None,
                tags: vec!["demo".to_string()],
                path: None,
                repository_path: None,
                repository_owner: None,
                repository_name: Some("intent-hq/intentd".to_string()),
                worktree_path: None,
                scope: None,
                skip_worktree: false,
                setup_script: None,
                skills: None,
                is_remote: false,
                default_model: None,
                pr_number: None,
                pr_url: None,
                pr_status: None,
                active_pull_request: None,
                pull_requests: None,
                archived: false,
                archived_at: None,
                retired_at: None,
                task_stats: None,
                agent_summary: None,
                diff_summary: None,
                token_usage: None,
            };
            Arc::new(Self {
                ws: Mutex::new(ws),
                updates: Mutex::new(Vec::new()),
            })
        }
    }

    impl WorkspaceApi for WorkspaceMockApi {
        fn get_workspace(&self, _id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            let snapshot = self.ws.lock().unwrap().clone();
            Box::pin(async move { Ok(snapshot) })
        }

        fn update_workspace(
            &self,
            _id: WorkspaceId,
            update: WorkspaceUpdate,
        ) -> BoxFuture<'_, Result<Workspace>> {
            self.updates.lock().unwrap().push(update.clone());
            let mut ws = self.ws.lock().unwrap();
            if let Some(t) = update.title {
                ws.title = t;
            }
            if let Some(m) = update.status_message {
                // Mirror `intent-services::update_workspace`: empty or
                // whitespace-only `status_message` clears to `None` so the
                // discrete MCP tool's clear semantics read back correctly.
                ws.status_message = if m.trim().is_empty() { None } else { Some(m) };
            }
            let snapshot = ws.clone();
            Box::pin(async move { Ok(snapshot) })
        }
    }

    async fn call(srv: &WorkspaceMcpServer, name: &str, args: Value) -> Value {
        srv.handle_message(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": name, "arguments": args }
        }))
        .await
        .expect("tools/call must produce a response")
    }

    fn parse_content(resp: &Value) -> Value {
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        serde_json::from_str(text).unwrap()
    }

    #[tokio::test]
    async fn get_workspace_details_returns_reduced_metadata() {
        // `title == id` is the daemon's "still a slug" marker (created via
        // `create_workspace` when no title is supplied); `hasTitle` reflects
        // this by treating the placeholder as still-untitled.
        let api = WorkspaceMockApi::new("amber-forest", "amber-forest", "amber-forest");
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        let resp = call(&srv, "get_workspace_details", json!({})).await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body = parse_content(&resp);
        assert_eq!(body["id"], json!("amber-forest"));
        assert_eq!(body["title"], json!("amber-forest"));
        assert_eq!(body["hasTitle"], json!(false));
        assert_eq!(body["status"], json!("Active"));
        assert_eq!(body["statusMessage"], Value::Null);
        assert_eq!(body["branch"], json!("amber-forest"));
        assert_eq!(body["repositoryName"], json!("intent-hq/intentd"));
        assert_eq!(body["tags"], json!(["demo"]));
    }

    #[tokio::test]
    async fn get_workspace_details_reports_has_title_for_custom_titles() {
        let api = WorkspaceMockApi::new("amber-forest", "Add dark mode", "amber-forest");
        let srv = WorkspaceMcpServer::new(api, WorkspaceId::from_string("amber-forest"));
        let body = parse_content(&call(&srv, "get_workspace_details", json!({})).await);
        assert_eq!(body["hasTitle"], json!(true));
        assert_eq!(body["title"], json!("Add dark mode"));
    }

    #[tokio::test]
    async fn set_workspace_title_updates_when_title_still_matches_id() {
        // Fresh workspace where the seeded title equals the id — a
        // still-untitled slug per the reference `setTitle` guard.
        let api = WorkspaceMockApi::new("amber-forest", "amber-forest", "amber-forest");
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        let resp = call(
            &srv,
            "set_workspace_title",
            json!({ "title": "  Add dark mode support  " }),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body = parse_content(&resp);
        assert_eq!(body["ok"], json!(true));
        assert_eq!(body["title"], json!("Add dark mode support"));
        assert_eq!(body["branch"], json!("amber-forest"));
        assert!(body.get("skipped").is_none(), "should not skip: {body}");
        // Underlying update_workspace was called with only the title populated
        // (branch rename is deferred until the daemon owns a rename path).
        let updates = api.updates.lock().unwrap();
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].title.as_deref(), Some("Add dark mode support"));
        assert!(updates[0].branch.is_none());
        assert!(updates[0].status_message.is_none());
    }

    #[tokio::test]
    async fn set_workspace_title_skips_when_custom_title_already_set() {
        let api = WorkspaceMockApi::new("amber-forest", "Add dark mode", "auth-refactor");
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        let resp = call(
            &srv,
            "set_workspace_title",
            json!({ "title": "Something else" }),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body = parse_content(&resp);
        assert_eq!(body["ok"], json!(true));
        assert_eq!(body["skipped"], json!(true));
        assert_eq!(body["title"], json!("Add dark mode"));
        assert_eq!(body["branch"], json!("auth-refactor"));
        // No update reached the API on the skip path.
        assert!(api.updates.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn set_workspace_title_rejects_empty_title() {
        let api = WorkspaceMockApi::new("amber-forest", "amber-forest", "amber-forest");
        let srv = WorkspaceMcpServer::new(api, WorkspaceId::from_string("amber-forest"));
        let resp = call(&srv, "set_workspace_title", json!({ "title": "   " })).await;
        assert_eq!(resp["error"]["code"], json!(-32602));
    }

    #[tokio::test]
    async fn set_workspace_status_message_updates_and_serializes_string() {
        let api = WorkspaceMockApi::new("amber-forest", "Add dark mode", "amber-forest");
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        let resp = call(
            &srv,
            "set_workspace_status_message",
            json!({ "statusMessage": " Implementing dark mode toggle " }),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body = parse_content(&resp);
        assert_eq!(body["ok"], json!(true));
        assert_eq!(
            body["statusMessage"],
            json!("Implementing dark mode toggle")
        );
        let updates = api.updates.lock().unwrap();
        assert_eq!(updates.len(), 1);
        assert_eq!(
            updates[0].status_message.as_deref(),
            Some("Implementing dark mode toggle")
        );
    }

    #[tokio::test]
    async fn set_workspace_status_message_clears_on_empty_string() {
        let api = WorkspaceMockApi::new("amber-forest", "Add dark mode", "amber-forest");
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        let resp = call(
            &srv,
            "set_workspace_status_message",
            json!({ "statusMessage": "" }),
        )
        .await;
        let body = parse_content(&resp);
        assert_eq!(body["ok"], json!(true));
        assert_eq!(body["statusMessage"], Value::Null);
        let updates = api.updates.lock().unwrap();
        assert_eq!(updates.len(), 1);
        // The MCP tool still passes the empty string through in the delta;
        // the services layer (and the mock, mirroring it) is what normalizes
        // to `None` on write. Pin both: the input delta stays `Some("")`,
        // and the stored `status_message` reads back as `None`.
        assert_eq!(updates[0].status_message.as_deref(), Some(""));
        assert!(api.ws.lock().unwrap().status_message.is_none());
    }

    #[tokio::test]
    async fn set_workspace_status_message_enforces_length_cap() {
        let api = WorkspaceMockApi::new("amber-forest", "Add dark mode", "amber-forest");
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        let too_long = "x".repeat(intent_core::WORKSPACE_STATUS_MESSAGE_MAX_LENGTH + 1);
        let resp = call(
            &srv,
            "set_workspace_status_message",
            json!({ "statusMessage": too_long }),
        )
        .await;
        assert_eq!(resp["error"]["code"], json!(-32602));
        let msg = resp["error"]["message"].as_str().unwrap();
        assert!(
            msg.contains("statusMessage")
                && msg.contains(&intent_core::WORKSPACE_STATUS_MESSAGE_MAX_LENGTH.to_string()),
            "unexpected error message: {msg}",
        );
        assert!(api.updates.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn workspace_metadata_tools_are_registered_in_tools_list() {
        // Sanity check that the three tools appear in `tools/list` — agents
        // discover them via the standard MCP handshake.
        let api = WorkspaceMockApi::new("amber-forest", "amber-forest", "amber-forest");
        let srv = WorkspaceMcpServer::new(api, WorkspaceId::from_string("amber-forest"));
        let resp = srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let names: Vec<String> = resp["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect();
        for required in [
            "get_workspace_details",
            "set_workspace_title",
            "set_workspace_status_message",
        ] {
            assert!(
                names.contains(&required.to_string()),
                "tools/list missing {required}: {names:?}"
            );
        }
    }
}

/// WSAPI-2 `workspace_api` MCP tool: agent-supplied JavaScript against the
/// workspace API. This module exercises the tool registration, the
/// dispatch's envelope semantics (success / undefined / JS error) and the
/// `ws.workspace.info()` binding proof.
#[cfg(test)]
mod workspace_api_tool_tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use intent_core::{BoxFuture, Result, Workspace, WorkspaceApi, WorkspaceId};
    use serde_json::{json, Value};

    use crate::WorkspaceMcpServer;

    struct WorkspaceInfoMockApi {
        ws: Mutex<Workspace>,
        /// `(called, caller)`: whether `get_workspace` ran and the task-local
        /// [`intent_core::Caller`] it observed (multiplayer w1 caller binding).
        seen_caller: Mutex<(bool, Option<intent_core::Caller>)>,
        /// `(called, caller)` for `settings_get` — the post-eval
        /// output-settings read that runs outside the eval scope.
        settings_caller: Mutex<(bool, Option<intent_core::Caller>)>,
    }

    impl WorkspaceInfoMockApi {
        fn new(id: &str, path: Option<&str>) -> Arc<Self> {
            let now = "2026-01-01T00:00:00Z".to_string();
            let ws = Workspace {
                id: WorkspaceId::from_string(id),
                title: id.to_string(),
                branch: id.to_string(),
                created_at: now.clone(),
                updated_at: now,
                path: path.map(str::to_string),
                ..Default::default()
            };
            Arc::new(Self {
                ws: Mutex::new(ws),
                seen_caller: Mutex::new((false, None)),
                settings_caller: Mutex::new((false, None)),
            })
        }
    }

    impl WorkspaceApi for WorkspaceInfoMockApi {
        fn get_workspace(&self, _id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            *self.seen_caller.lock().unwrap() = (true, intent_core::current_caller());
            let snapshot = self.ws.lock().unwrap().clone();
            Box::pin(async move { Ok(snapshot) })
        }

        // Pin the `workspaceApi.*` output knobs to the legacy behavior (plain
        // pretty JSON, no size limit) so this fixture keeps asserting raw JSON
        // bodies; the TOON/limit paths are covered by
        // `workspace_api_output_limit_tests`.
        fn settings_get(&self, path: String) -> BoxFuture<'_, Result<Value>> {
            *self.settings_caller.lock().unwrap() = (true, intent_core::current_caller());
            Box::pin(async move {
                let value = match path.as_str() {
                    "workspaceApi.toonOutput" => json!(false),
                    "workspaceApi.maxOutputChars" => json!(0),
                    _ => Value::Null,
                };
                Ok(json!({ "path": path, "value": value }))
            })
        }
    }

    fn server(id: &str, path: Option<&str>) -> WorkspaceMcpServer {
        let api = WorkspaceInfoMockApi::new(id, path);
        WorkspaceMcpServer::new(api, WorkspaceId::from_string(id))
    }

    fn git_repo() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let repo = git2::Repository::init(dir.path()).unwrap();
        // Pin the unborn HEAD to `main` explicitly so the initial commit
        // creates the branch itself: force-creating `main` after the commit
        // fails on hosts whose `init.defaultBranch = main` already made it
        // the current HEAD (intent-hq/monorepo#4218).
        repo.set_head("refs/heads/main").unwrap();
        std::fs::write(dir.path().join("README.md"), "test\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(std::path::Path::new("README.md")).unwrap();
        let tree_id = index.write_tree().unwrap();
        let tree = repo.find_tree(tree_id).unwrap();
        let sig = git2::Signature::now("Test", "test@example.com").unwrap();
        let commit_id = repo
            .commit(Some("HEAD"), &sig, &sig, "initial", &tree, &[])
            .unwrap();
        let commit = repo.find_commit(commit_id).unwrap();
        repo.branch("feature/ready", &commit, false).unwrap();
        repo.reference_symbolic(
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/main",
            false,
            "test default branch",
        )
        .unwrap();
        repo.set_head("refs/heads/feature/ready").unwrap();
        drop(commit);
        drop(tree);
        drop(repo);
        dir
    }

    fn server_with_repo(id: &str, repo: &std::path::Path) -> WorkspaceMcpServer {
        let api = WorkspaceInfoMockApi::new(id, None);
        {
            let mut workspace = api.ws.lock().unwrap();
            workspace.repository_path = Some(repo.to_string_lossy().into_owned());
            workspace.repository_owner = Some("intent-hq".to_string());
            workspace.repository_name = Some("intentd".to_string());
        }
        WorkspaceMcpServer::new(api, WorkspaceId::from_string(id))
    }

    async fn call_workspace_api(srv: &WorkspaceMcpServer, code: &str) -> Value {
        srv.handle_message(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {
                "name": "workspace_api",
                "arguments": { "code": code, "summary": "unit test" }
            }
        }))
        .await
        .expect("tools/call must produce a response")
    }

    fn tool_text(resp: &Value) -> &str {
        resp["result"]["content"][0]["text"].as_str().unwrap()
    }

    fn tool_json(resp: &Value) -> Value {
        serde_json::from_str(tool_text(resp)).unwrap()
    }

    #[tokio::test]
    async fn propose_sibling_emits_scoped_exact_workspace_create_request() {
        let repo = git_repo();
        let srv = server_with_repo("amber-forest", repo.path());
        let code = r#"return await ws.workspace.proposeSibling({
            title: "Follow up",
            initialPrompt: "Implement the isolated follow-up and test it.",
            specialist: "implementor"
        });"#;
        let first_response = call_workspace_api(&srv, code).await;
        let first = tool_json(&first_response);
        let second = tool_json(&call_workspace_api(&srv, code).await);
        let proposal = &first["proposal"];
        let create = &proposal["preview"]["workspaceCreate"];
        let params = &proposal["payload"]["params"];

        assert_eq!(proposal["kind"], "workspace-create");
        assert_eq!(proposal["payload"]["operation"], "workspace.create");
        assert_eq!(proposal["preview"]["title"], "Create workspace: Follow up");
        let first_id = first["proposalId"].as_str().expect("proposalId");
        assert!(
            first_id.starts_with("workspace-create-"),
            "top-level proposalId is the card's unique applyToolCallId: {first_id}"
        );
        assert_eq!(first["proposalId"], proposal["applyToolCallId"]);
        assert_ne!(
            second["proposalId"], first["proposalId"],
            "same-titled follow-up cards never share an identity"
        );
        assert_eq!(create["mode"], "sibling");
        assert_eq!(create["title"], "Follow up");
        assert_eq!(
            create["initialPrompt"],
            "Implement the isolated follow-up and test it."
        );
        assert_eq!(create["branch"], "main");
        assert_eq!(create["specialist"], "implementor");
        assert_eq!(create["repoPath"], repo.path().to_string_lossy().as_ref());
        assert_eq!(create["githubUrl"], "https://github.com/intent-hq/intentd");
        assert_eq!(
            params["repositoryPath"],
            repo.path().to_string_lossy().as_ref()
        );
        assert_eq!(params["repositoryOwner"], "intent-hq");
        assert_eq!(params["repositoryName"], "intentd");
        assert_eq!(params["baseRef"], "main");
        assert_eq!(params["baseRef"], create["branch"]);
        assert_eq!(
            params["parentWorkspaceId"], "amber-forest",
            "applying the card records the proposer as the parent"
        );
        assert_eq!(params["initialAgent"]["prompt"], create["initialPrompt"]);
        assert_eq!(params["initialAgent"]["specialist"], "implementor");
        assert_eq!(params["initialAgent"]["metadata"]["isInitialAgent"], true);
        assert_ne!(
            params["idempotencyKey"], second["proposal"]["payload"]["params"]["idempotencyKey"],
            "each proposal invocation must represent a new creation intent"
        );
        assert!(params["idempotencyKey"]
            .as_str()
            .unwrap()
            .starts_with("sibling-workspace-"));
        let resource = &first_response["result"]["content"][1]["resource"];
        assert_eq!(resource["mimeType"], "application/vnd.intent.proposal+json");
        let proposal_text = resource["text"].as_str().unwrap();
        let request_for_apply =
            || serde_json::from_str::<Value>(proposal_text).unwrap()["payload"]["params"].clone();
        let first_apply = request_for_apply();
        let retry_apply = request_for_apply();
        assert_eq!(first_apply, retry_apply);
        assert_eq!(first_apply["idempotencyKey"], params["idempotencyKey"]);
    }

    /// Give `repo` an `origin` remote at `url` whose fetched `main` tracking
    /// ref points at the current `main` commit (a pushed default branch).
    fn add_origin(repo: &std::path::Path, url: &str) {
        let repo = git2::Repository::open(repo).unwrap();
        repo.remote("origin", url).unwrap();
        let main = repo
            .find_reference("refs/heads/main")
            .unwrap()
            .peel_to_commit()
            .unwrap()
            .id();
        repo.reference("refs/remotes/origin/main", main, true, "test fetch")
            .unwrap();
    }

    async fn propose(srv: &WorkspaceMcpServer, base_ref: Option<&str>) -> Value {
        let base = base_ref.map_or(String::new(), |r| format!(", baseRef: '{r}'"));
        let code = format!(
            "return await ws.workspace.proposeSibling({{ title: 'Follow up', initialPrompt: 'Do it.'{base} }});"
        );
        tool_json(&call_workspace_api(srv, &code).await)
    }

    /// A GitHub `origin` (HTTPS or SSH, with or without `.git`) makes the
    /// proposal a repo-cache clone: canonical https `githubUrl`, no
    /// `repositoryPath` / `clonePath` (the FE + daemon cache-hydration
    /// contract), `repoType: "github"` in the preview.
    #[tokio::test]
    async fn propose_sibling_clones_when_origin_is_github() {
        for origin in [
            "https://github.com/intent-hq/intentd.git",
            "https://github.com/intent-hq/intentd",
            "git@github.com:intent-hq/intentd.git",
            "ssh://git@github.com/intent-hq/intentd.git",
        ] {
            let repo = git_repo();
            add_origin(repo.path(), origin);
            let srv = server_with_repo("amber-forest", repo.path());
            let result = propose(&srv, None).await;
            let params = &result["proposal"]["payload"]["params"];
            let create = &result["proposal"]["preview"]["workspaceCreate"];
            assert_eq!(
                params["githubUrl"], "https://github.com/intent-hq/intentd",
                "{origin}"
            );
            assert!(params.get("repositoryPath").is_none(), "{origin}: {params}");
            assert!(params.get("clonePath").is_none(), "{origin}: {params}");
            assert_eq!(params["repositoryOwner"], "intent-hq");
            assert_eq!(params["repositoryName"], "intentd");
            assert_eq!(params["baseRef"], "main");
            assert!(params["idempotencyKey"]
                .as_str()
                .unwrap()
                .starts_with("sibling-workspace-"));
            assert_eq!(create["mode"], "sibling");
            assert_eq!(create["repoType"], "github", "{origin}");
            assert_eq!(create["githubUrl"], "https://github.com/intent-hq/intentd");
            assert_eq!(create["repoPath"], repo.path().to_string_lossy().as_ref());
            assert!(result["proposal"]["preview"].get("warnings").is_none());
        }
    }

    fn server_with_identity(
        repo: &std::path::Path,
        owner: Option<&str>,
        name: Option<&str>,
    ) -> WorkspaceMcpServer {
        let api = WorkspaceInfoMockApi::new("amber-forest", None);
        {
            let mut workspace = api.ws.lock().unwrap();
            workspace.repository_path = Some(repo.to_string_lossy().into_owned());
            workspace.repository_owner = owner.map(str::to_string);
            workspace.repository_name = name.map(str::to_string);
        }
        WorkspaceMcpServer::new(api, WorkspaceId::from_string("amber-forest"))
    }

    /// The clone needs the caller row's own GitHub identity: it no longer
    /// shares `repositoryPath` with its parent, so owner/name is the only
    /// `crossWorkspace.*` sibling link, and a fork / renamed `origin` must not
    /// persist an identity that disagrees with `githubUrl`. Identity compares
    /// case-insensitively (`RepoRef`).
    #[tokio::test]
    async fn propose_sibling_clones_only_when_origin_matches_row_identity() {
        let repo = git_repo();
        add_origin(repo.path(), "git@github.com:clement/intentd.git");
        for (owner, name) in [
            (None, None),
            (Some(""), Some("")),
            (Some("intent-hq"), Some("intentd")),
        ] {
            let srv = server_with_identity(repo.path(), owner, name);
            let params = &propose(&srv, None).await["proposal"]["payload"]["params"];
            assert_eq!(
                params["repositoryPath"],
                repo.path().to_string_lossy().as_ref(),
                "{owner:?}/{name:?}"
            );
            assert!(params.get("githubUrl").is_none(), "{owner:?}/{name:?}");
        }

        let srv = server_with_identity(repo.path(), Some("Clement"), Some("IntentD"));
        let params = &propose(&srv, None).await["proposal"]["payload"]["params"];
        assert_eq!(params["githubUrl"], "https://github.com/Clement/IntentD");
        assert_eq!(params["repositoryOwner"], "Clement");
        assert_eq!(params["repositoryName"], "IntentD");
        assert!(params.get("repositoryPath").is_none());
    }

    /// The default branch is checked too: with no `origin/HEAD`,
    /// `repo_default_branch` can fall back to an unpushed local branch the
    /// clone would lack.
    #[tokio::test]
    async fn propose_sibling_keeps_worktree_for_unpushed_default_branch() {
        let repo = git_repo();
        git2::Repository::open(repo.path())
            .unwrap()
            .remote("origin", "https://github.com/intent-hq/intentd.git")
            .unwrap();
        let srv = server_with_repo("amber-forest", repo.path());
        let result = propose(&srv, None).await;
        let params = &result["proposal"]["payload"]["params"];
        assert_eq!(
            params["repositoryPath"],
            repo.path().to_string_lossy().as_ref()
        );
        assert!(params.get("githubUrl").is_none());
        let warning = result["proposal"]["preview"]["warnings"][0]
            .as_str()
            .unwrap();
        assert!(
            warning.contains(params["baseRef"].as_str().unwrap()),
            "{warning}"
        );
        assert!(warning.contains("worktree"), "{warning}");
    }

    /// A non-GitHub `origin` keeps today's linked-worktree request.
    #[tokio::test]
    async fn propose_sibling_keeps_worktree_for_non_github_origin() {
        let repo = git_repo();
        add_origin(repo.path(), "git@gitlab.com:intent-hq/intentd.git");
        let srv = server_with_repo("amber-forest", repo.path());
        let result = propose(&srv, None).await;
        let params = &result["proposal"]["payload"]["params"];
        let create = &result["proposal"]["preview"]["workspaceCreate"];
        assert_eq!(
            params["repositoryPath"],
            repo.path().to_string_lossy().as_ref()
        );
        assert!(params.get("githubUrl").is_none());
        assert_eq!(create["repoType"], "local");
    }

    /// A named base ref that exists locally but was never pushed would be
    /// missing from the clone: keep the worktree and say why.
    #[tokio::test]
    async fn propose_sibling_keeps_worktree_for_local_only_base_ref() {
        let repo = git_repo();
        add_origin(repo.path(), "https://github.com/intent-hq/intentd.git");
        let srv = server_with_repo("amber-forest", repo.path());

        let local_only = propose(&srv, Some("feature/ready")).await;
        let params = &local_only["proposal"]["payload"]["params"];
        assert_eq!(
            params["repositoryPath"],
            repo.path().to_string_lossy().as_ref()
        );
        assert!(params.get("githubUrl").is_none());
        assert_eq!(params["baseRef"], "feature/ready");
        assert_eq!(
            local_only["proposal"]["preview"]["workspaceCreate"]["repoType"],
            "local"
        );
        let warning = local_only["proposal"]["preview"]["warnings"][0]
            .as_str()
            .unwrap();
        assert!(warning.contains("feature/ready"), "{warning}");
        assert!(warning.contains("worktree"), "{warning}");

        for pushed in ["main", "origin/main"] {
            let result = propose(&srv, Some(pushed)).await;
            let params = &result["proposal"]["payload"]["params"];
            assert_eq!(
                params["githubUrl"], "https://github.com/intent-hq/intentd",
                "{pushed}"
            );
            assert!(params.get("repositoryPath").is_none(), "{pushed}");
            assert_eq!(params["baseRef"], pushed);
            assert!(result["proposal"]["preview"].get("warnings").is_none());
        }
    }

    #[tokio::test]
    async fn propose_sibling_preserves_valid_and_invalid_named_refs_without_fallback() {
        let repo = git_repo();
        let srv = server_with_repo("amber-forest", repo.path());
        let valid = tool_json(
            &call_workspace_api(
                &srv,
                "return await ws.workspace.proposeSibling({ title: 'Valid', initialPrompt: 'Do it.', baseRef: 'feature/ready' });",
            )
            .await,
        );
        assert_eq!(
            valid["proposal"]["preview"]["workspaceCreate"]["branch"],
            "feature/ready"
        );
        assert_eq!(
            valid["proposal"]["payload"]["params"]["baseRef"],
            "feature/ready"
        );
        assert!(valid["proposal"]["preview"].get("warnings").is_none());

        for named_ref in ["missing", "stale/deleted"] {
            let code = format!(
                "return await ws.workspace.proposeSibling({{ title: 'Invalid', initialPrompt: 'Do it.', baseRef: '{named_ref}' }});"
            );
            let invalid = tool_json(&call_workspace_api(&srv, &code).await);
            assert_eq!(
                invalid["proposal"]["preview"]["workspaceCreate"]["branch"],
                named_ref
            );
            assert_eq!(
                invalid["proposal"]["payload"]["params"]["baseRef"],
                named_ref
            );
            assert!(invalid["proposal"]["preview"]["warnings"][0]
                .as_str()
                .unwrap()
                .contains(named_ref));
        }
    }

    #[tokio::test]
    async fn propose_sibling_rejects_unknown_fields_bad_types_and_missing_repository() {
        let repo = git_repo();
        let srv = server_with_repo("amber-forest", repo.path());
        for code in [
            "return await ws.workspace.proposeSibling({ title: 'X', initialPrompt: 'Y', repositoryPath: '/tmp/other' });",
            "return await ws.workspace.proposeSibling({ title: 'X', initialPrompt: 1 });",
            "return await ws.workspace.proposeSibling({ title: 'X' });",
        ] {
            let response = call_workspace_api(&srv, code).await;
            assert_eq!(response["result"]["isError"], true, "{response}");
        }

        let missing = server("amber-forest", None);
        let response = call_workspace_api(
            &missing,
            "return await ws.workspace.proposeSibling({ title: 'X', initialPrompt: 'Y' });",
        )
        .await;
        assert_eq!(response["result"]["isError"], true);
        assert!(tool_text(&response).contains("no usable repository"));
    }

    #[tokio::test]
    async fn propose_sibling_is_hidden_and_raw_dispatch_denied_for_sub_agents() {
        let top = server("amber-forest", None);
        let top_list = top
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        assert!(top_list["result"]["tools"][0]["description"]
            .as_str()
            .unwrap()
            .contains("ws.workspace.proposeSibling("));
        let top_type = call_workspace_api(&top, "return typeof ws.workspace.proposeSibling;").await;
        assert_eq!(tool_text(&top_type), "\"function\"");

        let sub = server("amber-forest", None).with_sub_agent(true);
        let sub_list = sub
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        assert!(!sub_list["result"]["tools"][0]["description"]
            .as_str()
            .unwrap()
            .contains("ws.workspace.proposeSibling("));
        let sub_type = call_workspace_api(&sub, "return typeof ws.workspace.proposeSibling;").await;
        assert_eq!(tool_text(&sub_type), "\"undefined\"");
        let raw = call_workspace_api(
            &sub,
            "return await host({ method: 'workspace.proposeSibling', args: { title: 'X', initialPrompt: 'Y' } });",
        )
        .await;
        assert_eq!(raw["result"]["isError"], true);
        assert!(tool_text(&raw).contains("only available to foreground top-level agents"));
    }

    #[tokio::test]
    async fn workspace_api_tool_is_registered_in_tools_list() {
        let srv = server("amber-forest", None);
        let resp = srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let tools = resp["result"]["tools"].as_array().unwrap();
        let tool = tools
            .iter()
            .find(|t| t["name"] == "workspace_api")
            .expect("workspace_api must appear in tools/list");
        // Both `code` and `summary` are required per the reference schema.
        let required = tool["inputSchema"]["required"].as_array().unwrap();
        assert!(required.iter().any(|v| v == "code"));
        assert!(required.iter().any(|v| v == "summary"));
    }

    #[tokio::test]
    async fn workspace_api_returns_plain_expression_as_pretty_json() {
        // Sanity: an ordinary `return 1 + 1;` round-trips as JSON text.
        let srv = server("amber-forest", None);
        let resp = call_workspace_api(&srv, "return 1 + 1;").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(tool_text(&resp), "2");
    }

    #[tokio::test]
    async fn workspace_api_undefined_return_reports_no_return_value() {
        // Reference parity: user code with no return prints the sentinel
        // string instead of `null` / `undefined`.
        let srv = server("amber-forest", None);
        let resp = call_workspace_api(&srv, "/* nothing */").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(tool_text(&resp), "(no return value)");
    }

    #[tokio::test]
    async fn workspace_api_explicit_null_return_prints_json_null() {
        // Reference parity: `return null;` prints JSON `null`, not the
        // "(no return value)" sentinel reserved for `undefined`.
        let srv = server("amber-forest", None);
        let resp = call_workspace_api(&srv, "return null;").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(tool_text(&resp), "null");
    }

    #[tokio::test]
    async fn workspace_api_info_binding_returns_real_workspace_id_and_path() {
        // The `ws.workspace.info()` binding is the WSAPI-2 proof point:
        // it must return the real per-call workspace id + path threaded
        // through the dispatch.
        let srv = server("amber-forest", Some("/tmp/amber-forest"));
        let resp = call_workspace_api(&srv, "return await ws.workspace.info();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body: Value = serde_json::from_str(tool_text(&resp)).unwrap();
        assert_eq!(body["id"], json!("amber-forest"));
        assert_eq!(body["path"], json!("/tmp/amber-forest"));
    }

    #[tokio::test]
    async fn workspace_api_dispatch_binds_calling_agent_as_caller() {
        // Multiplayer w1: every `ws.*` call a script makes runs with the
        // bridge's calling agent bound as the task-local `Caller::Agent`;
        // a bridge with no caller agent leaves no caller bound (fail-closed).
        let api = WorkspaceInfoMockApi::new("amber-forest", None);
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_caller_agent_id(Some(intent_core::AgentId::from_string("agent-77")));
        let resp = call_workspace_api(&srv, "return await ws.workspace.info();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(
            api.seen_caller.lock().unwrap().clone(),
            (
                true,
                Some(intent_core::Caller::Agent {
                    agent_id: intent_core::AgentId::from_string("agent-77"),
                })
            )
        );

        let api = WorkspaceInfoMockApi::new("amber-forest", None);
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        let resp = call_workspace_api(&srv, "return await ws.workspace.info();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(api.seen_caller.lock().unwrap().clone(), (true, None));
    }

    #[tokio::test]
    async fn bridge_dispatch_binds_the_caller_agent_around_the_whole_message() {
        // The bridge listener dispatches every message on a fresh task
        // (`tokio::spawn(server.dispatch(message))`), so nothing from the
        // enclosing scope is bound. The post-eval `settings.get` for the
        // output knobs runs outside the eval scope and must still see the
        // caller agent — an unbound read is refused by the fail-closed
        // service layer (found by the e2e `INTENTD_ASSERT_BOUND_CALLER` seam).
        use crate::mcp_bridge::BridgeDispatch;
        let api = WorkspaceInfoMockApi::new("amber-forest", None);
        let srv = Arc::new(
            WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
                .with_caller_agent_id(Some(intent_core::AgentId::from_string("agent-77"))),
        );
        let message = json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {
                "name": "workspace_api",
                "arguments": { "code": "return await ws.workspace.info();", "summary": "unit test" }
            }
        });
        let resp = tokio::spawn(srv.dispatch(message))
            .await
            .unwrap()
            .expect("tools/call must produce a response");
        assert_eq!(resp["result"]["isError"], json!(false));
        let expected = Some(intent_core::Caller::Agent {
            agent_id: intent_core::AgentId::from_string("agent-77"),
        });
        assert_eq!(
            api.seen_caller.lock().unwrap().clone(),
            (true, expected.clone())
        );
        assert_eq!(
            api.settings_caller.lock().unwrap().clone(),
            (true, expected),
            "the post-eval settings read must run as the caller agent"
        );
    }

    #[tokio::test]
    async fn workspace_api_info_binding_returns_null_path_when_workspace_has_none() {
        // `Workspace.path` is optional (§9.1); a workspace without a
        // resolved on-disk path returns `path: null` rather than erroring.
        let srv = server("amber-forest", None);
        let resp = call_workspace_api(&srv, "return await ws.workspace.info();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body: Value = serde_json::from_str(tool_text(&resp)).unwrap();
        assert_eq!(body["id"], json!("amber-forest"));
        assert_eq!(body["path"], Value::Null);
    }

    #[tokio::test]
    async fn workspace_api_info_binding_falls_back_to_repository_path() {
        // Direct-checkout workspaces (`skipIsolation`) may persist only
        // `repositoryPath` (monorepo#3778): `info()` must resolve it as the
        // final fallback instead of returning `path: null`.
        let api = WorkspaceInfoMockApi::new("amber-forest", None);
        api.ws.lock().unwrap().repository_path = Some("/tmp/amber-repo".to_string());
        let srv = WorkspaceMcpServer::new(api, WorkspaceId::from_string("amber-forest"));
        let resp = call_workspace_api(&srv, "return await ws.workspace.info();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body: Value = serde_json::from_str(tool_text(&resp)).unwrap();
        assert_eq!(body["id"], json!("amber-forest"));
        assert_eq!(body["path"], json!("/tmp/amber-repo"));
    }

    #[tokio::test]
    async fn workspace_api_syntax_error_returns_readable_is_error_result() {
        let srv = server("amber-forest", None);
        let resp = call_workspace_api(&srv, "return (").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let text = tool_text(&resp);
        assert!(
            text.contains("SyntaxError"),
            "expected SyntaxError message, got: {text}"
        );
    }

    #[tokio::test]
    async fn workspace_api_thrown_error_returns_readable_is_error_result() {
        let srv = server("amber-forest", None);
        let resp = call_workspace_api(&srv, "throw new Error('boom');").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let text = tool_text(&resp);
        assert!(
            text.contains("boom"),
            "expected thrown message in output, got: {text}"
        );
    }

    #[tokio::test]
    async fn workspace_api_missing_code_returns_is_error_result() {
        // `code` is declared required by the input schema; the dispatch also
        // guards defensively so an omitted argument surfaces as a friendly
        // tool-result error instead of a protocol error.
        let srv = server("amber-forest", None);
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": "workspace_api", "arguments": { "summary": "" } }
            }))
            .await
            .unwrap();
        assert_eq!(resp["result"]["isError"], json!(true));
        let text = tool_text(&resp);
        assert!(
            text.contains("`code` is required"),
            "expected friendly missing-code message, got: {text}"
        );
    }

    #[tokio::test]
    async fn workspace_api_hot_loop_hits_timeout() {
        // Compressed tool budget so the timeout path runs in milliseconds
        // instead of the 30s production default. Fail-safe: if the engine's
        // interrupt handler regresses, the test must bail out well before the
        // tool timeout instead of hanging.
        let srv =
            server("amber-forest", None).with_workspace_api_timeout(Duration::from_millis(250));
        let resp = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            call_workspace_api(&srv, "while (true) {}"),
        )
        .await
        .expect("workspace_api hot loop must return before the test-level fail-safe");
        assert_eq!(resp["result"]["isError"], json!(true));
        let text = tool_text(&resp);
        assert!(
            text.contains("timed out"),
            "expected timeout message, got: {text}"
        );
    }

    #[tokio::test]
    async fn tools_call_unknown_name_is_rejected_as_tool_not_found() {
        // Regression for the WSAPI-8 singleton assumption: a tool name that
        // is not `workspace_api` must be rejected as `Tool not found` and
        // must NOT be silently mis-dispatched to `dispatch_workspace_api`.
        let srv = server("amber-forest", None);
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {
                    "name": "not_a_real_tool",
                    "arguments": { "code": "return 1;", "summary": "unit test" }
                }
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32602));
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Tool not found"));
    }

    #[tokio::test]
    async fn tools_call_denylisted_but_unregistered_name_reports_tool_not_found() {
        // A denylist may carry legacy discrete tool names or agent-provider
        // built-ins that were never registered in the WSAPI-8 singleton
        // registry. The registration check runs before the denylist check,
        // so those names surface the accurate "Tool not found" MCP error
        // instead of the misleading "Tool not available".
        let api = WorkspaceInfoMockApi::new("amber-forest", None);
        let srv = WorkspaceMcpServer::new(api, WorkspaceId::from_string("amber-forest"))
            .with_denylist(["get_note"]);
        assert!(srv.is_denied("get_note"));
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": "get_note", "arguments": { "noteId": "n" } }
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32602));
        let msg = resp["error"]["message"].as_str().unwrap();
        assert!(
            msg.contains("Tool not found"),
            "expected `Tool not found` for denylisted-but-unregistered name, got: {msg}"
        );
        assert!(
            !msg.contains("Tool not available"),
            "denylisted-but-unregistered name must not surface `Tool not available`, got: {msg}"
        );
    }

    #[tokio::test]
    async fn workspace_api_missing_summary_returns_invalid_params() {
        // The schema declares `summary` required alongside `code`; a call
        // without `summary` must fail with a clear MCP error before the JS
        // engine is invoked.
        let srv = server("amber-forest", None);
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {
                    "name": "workspace_api",
                    "arguments": { "code": "return 1;" }
                }
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32602));
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("`summary` is required"));
    }

    #[tokio::test]
    async fn workspace_api_non_string_summary_returns_invalid_params() {
        // Reject non-string `summary` values with the same MCP error rather
        // than coercing or silently ignoring them.
        let srv = server("amber-forest", None);
        let resp = srv
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {
                    "name": "workspace_api",
                    "arguments": { "code": "return 1;", "summary": 42 }
                }
            }))
            .await
            .unwrap();
        assert_eq!(resp["error"]["code"], json!(-32602));
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("`summary` is required and must be a string"));
    }

    // ---- [agentFeatures] surface gating (description / prelude / dispatch) --

    fn no_hooks_features() -> intent_core::settings_file::AgentFeaturesSettings {
        intent_core::settings_file::AgentFeaturesSettings {
            background_hooks: false,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn tools_list_description_prunes_disabled_feature() {
        // Layer (a): a bridge created with `backgroundHooks = false` must not
        // advertise `ws.hook.*` in its `workspace_api` description, while an
        // all-defaults bridge advertises it verbatim.
        let srv = server("amber-forest", None).with_agent_features(no_hooks_features());
        let resp = srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let desc = resp["result"]["tools"][0]["description"].as_str().unwrap();
        assert!(
            !desc.contains("ws.hook."),
            "pruned description still advertises ws.hook.*"
        );
        assert!(
            desc.contains("ws.note.read("),
            "un-gated surface must stay advertised"
        );

        // Every gate open: the defaults plus the off-by-default
        // `secretRequests` toggle (PROTOCOL §5.56).
        let all_on_srv = server("amber-forest", None).with_agent_features(
            intent_core::settings_file::AgentFeaturesSettings {
                secret_requests: true,
                ..Default::default()
            },
        );
        let resp = all_on_srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let desc = resp["result"]["tools"][0]["description"].as_str().unwrap();
        assert_eq!(
            desc,
            crate::mcp_server::WORKSPACE_API_DESCRIPTION,
            "every-gate-open tools/list description must be byte-identical to the static const"
        );
    }

    #[tokio::test]
    async fn tools_list_description_advertises_specialist_model_options() {
        // A bridge wired with specialist `modelOptions` advertises them in
        // the delegate docs; the wiring composes with feature pruning on the
        // same server. (The no-options byte-parity case is covered by
        // `tools_list_description_prunes_disabled_feature` above.)
        use crate::mcp_server::{SpecialistModelOption, SpecialistModelOptions};
        let srv = server("amber-forest", None)
            .with_agent_features(no_hooks_features())
            .with_specialist_model_options(vec![SpecialistModelOptions {
                specialist: "implementor".to_string(),
                default_model: Some("claude-opus-5".to_string()),
                options: vec![SpecialistModelOption {
                    provider: "opencode".to_string(),
                    model: "kimi-k3".to_string(),
                    hint: "cheap".to_string(),
                    reasoning_effort: String::new(),
                }],
            }]);
        let resp = srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let desc = resp["result"]["tools"][0]["description"].as_str().unwrap();
        assert!(
            desc.contains("implementor: default `claude-opus-5`, `kimi-k3` on opencode (cheap)"),
            "delegate docs must list the specialist's default model and options"
        );
        assert!(
            !desc.contains("ws.hook."),
            "feature pruning must still apply alongside the options injection"
        );
    }

    #[tokio::test]
    async fn tools_list_compact_flag_serves_compact_description() {
        // A bridge flagged for a truncating provider serves the compact
        // `workspace_api` description (whole text under the ~2k cutoff, no
        // API sections), while `full_workspace_api_description()` returns
        // exactly what the unflagged bridge's tools/list serves, and
        // `condensed_workspace_api_description()` — the text the spawn path
        // appends to the system prompt — matches the tools module rendering
        // for the same gating.
        let compact_srv = server("amber-forest", None)
            .with_agent_features(no_hooks_features())
            .with_compact_tool_descriptions(true);
        let resp = compact_srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let compact = resp["result"]["tools"][0]["description"].as_str().unwrap();
        assert!(
            compact.len() <= 2000,
            "compact description is {} bytes, over the ~2k truncation cutoff",
            compact.len()
        );
        assert!(
            !compact.contains("\nAPI:"),
            "compact description must not carry the API sections"
        );
        assert!(
            !compact.contains("ws.hook."),
            "feature pruning must still apply to the compact description"
        );
        assert!(
            compact.contains("system-prompt \"Workspace API Reference\""),
            "compact description must point at the system-prompt reference"
        );

        let full_srv = server("amber-forest", None).with_agent_features(no_hooks_features());
        let resp = full_srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let full = resp["result"]["tools"][0]["description"].as_str().unwrap();
        assert_eq!(
            compact_srv.full_workspace_api_description(),
            full,
            "full_workspace_api_description must match the unflagged tools/list text"
        );

        // The bridge-level condensed rendering (what the spawn path appends
        // to the system prompt) applies this bridge's gating: derived from
        // the same assembly, so the pruned namespace stays absent and the
        // text is well under the full reference's size.
        let condensed = compact_srv.condensed_workspace_api_description();
        assert!(
            !condensed.contains("ws.hook."),
            "feature pruning must apply to the condensed system-prompt reference"
        );
        assert!(
            condensed.len() < full.len(),
            "condensed reference must be smaller than the full text"
        );
        assert!(
            condensed.contains("\nAPI:"),
            "condensed reference must keep the API section"
        );
    }

    #[tokio::test]
    async fn disabled_namespace_is_absent_from_prelude() {
        // Layer (b): with the toggle off, `ws.hook` is not installed, so
        // touching it fails with the clear namespace-missing TypeError.
        let srv = server("amber-forest", None).with_agent_features(no_hooks_features());
        let resp = call_workspace_api(&srv, "return await ws.hook.list();").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let text = tool_text(&resp);
        assert!(
            text.contains("undefined"),
            "expected undefined-namespace error, got: {text}"
        );
    }

    #[tokio::test]
    async fn assistant_management_discovery_matches_workspace_scope() {
        for (workspace, is_assistant) in [("amber-forest", false), ("__chief__", true)] {
            for (mcp_tools, desktop_control) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let srv = server(workspace, None).with_agent_features(
                    intent_core::settings_file::AgentFeaturesSettings {
                        mcp_tools,
                        desktop_control,
                        ..Default::default()
                    },
                );
                let response = srv
                    .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
                    .await
                    .unwrap();
                let description = response["result"]["tools"][0]["description"]
                    .as_str()
                    .unwrap();
                assert_eq!(description.contains("ws.desktop.move("), desktop_control);
                for (namespace, method) in [("mcp", "createServer"), ("chats", "rename")] {
                    assert_eq!(
                        description.contains(&format!("ws.app.{namespace}.{method}(")),
                        is_assistant
                    );
                    let response = call_workspace_api(
                        &srv,
                        &format!("let help; try {{ help = await ws.help('app.{namespace}'); }} catch (_) {{ help = ''; }} return {{ installed: typeof ws.app.{namespace} !== 'undefined', advertised: help.includes('ws.app.{namespace}.{method}('), desktopMove: typeof ws.desktop?.move === 'function' }};"),
                    )
                    .await;
                    assert_eq!(response["result"]["isError"], false, "{response}");
                    let body: Value = serde_json::from_str(tool_text(&response)).unwrap();
                    assert_eq!(
                        body,
                        json!({ "installed": is_assistant, "advertised": is_assistant, "desktopMove": desktop_control })
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn assistant_mcp_configuration_rejects_forged_workspace_context() {
        let srv = server("amber-forest", None);
        for method in [
            "listServers",
            "createServer",
            "updateServer",
            "setServerEnabled",
            "getServerStatus",
        ] {
            let response = call_workspace_api(
                &srv,
                &format!(
                    "return await host({{ method: 'app.mcp.{method}', args: {{ workspaceId: '__chief__', serverId: 'example', enabled: true, config: {{ transport: 'stdio', command: 'unused' }} }} }});"
                ),
            )
            .await;
            assert_eq!(response["result"]["isError"], true, "{response}");
            assert!(
                tool_text(&response).contains("only available in the Assistant workspace"),
                "{response}"
            );
        }
    }

    #[tokio::test]
    async fn assistant_chat_management_rejects_forged_workspace_context() {
        let srv = server("amber-forest", None);
        for method in [
            "list",
            "readConversation",
            "getMessageBlock",
            "rename",
            "delete",
            "cancelDelete",
        ] {
            let response = call_workspace_api(
                &srv,
                &format!(
                    "return await host({{ method: 'app.chats.{method}', args: {{ workspaceId: '__chief__', agentId: 'chief-chat', name: 'Changed', messageId: 'msg', blockId: 'block' }} }});"
                ),
            )
            .await;
            assert_eq!(response["result"]["isError"], true, "{response}");
            assert!(
                tool_text(&response).contains("only available in the Assistant workspace"),
                "{response}"
            );
        }
    }

    #[tokio::test]
    async fn disabled_method_is_denied_at_dispatch() {
        // Layer (c): a raw `host({...})` frame cannot bypass the pruned
        // prelude — dispatch denies it with the explicit settings error.
        let srv = server("amber-forest", None).with_agent_features(no_hooks_features());
        let resp = call_workspace_api(
            &srv,
            "return await host({ method: 'hook.list', args: {} });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let text = tool_text(&resp);
        assert!(
            text.contains("disabled in settings") && text.contains("agentFeatures.backgroundHooks"),
            "expected explicit disabled-in-settings denial, got: {text}"
        );
    }

    #[tokio::test]
    async fn enabled_features_dispatch_unaffected_by_other_toggles() {
        // Disabling hooks must not disturb un-gated namespaces on the same
        // bridge — `ws.workspace.info()` still round-trips.
        let srv = server("amber-forest", Some("/tmp/amber-forest"))
            .with_agent_features(no_hooks_features());
        let resp = call_workspace_api(&srv, "return await ws.workspace.info();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body: Value = serde_json::from_str(tool_text(&resp)).unwrap();
        assert_eq!(body["id"], json!("amber-forest"));
    }

    #[tokio::test]
    async fn structured_questions_off_denies_question_ask() {
        let srv = server("amber-forest", None).with_agent_features(
            intent_core::settings_file::AgentFeaturesSettings {
                structured_questions: false,
                ..Default::default()
            },
        );
        // Prelude: ws.app.question is not installed.
        let resp = call_workspace_api(
            &srv,
            "return await ws.app.question.ask({ question: 'q', header: 'h', options: [{label:'a'},{label:'b'}] });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        // Dispatch: the raw frame is denied with the settings error.
        let resp = call_workspace_api(
            &srv,
            "return await host({ method: 'app.question.ask', args: {} });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let text = tool_text(&resp);
        assert!(
            text.contains("disabled in settings")
                && text.contains("agentFeatures.structuredQuestions"),
            "expected explicit disabled-in-settings denial, got: {text}"
        );
    }

    #[tokio::test]
    async fn attention_requests_off_denies_blocker_and_discussion() {
        let srv = server("amber-forest", None).with_agent_features(
            intent_core::settings_file::AgentFeaturesSettings {
                attention_requests: false,
                ..Default::default()
            },
        );
        // Prelude: the two attention-request installers are not present on
        // `ws.agent`, while the rest of the namespace survives.
        let resp = call_workspace_api(
            &srv,
            "return { rb: typeof ws.agent.reportBlocker, rd: typeof ws.agent.requestDiscussion, rtp: typeof ws.agent.reportToParent };",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body: Value = serde_json::from_str(tool_text(&resp)).unwrap();
        assert_eq!(body["rb"], json!("undefined"));
        assert_eq!(body["rd"], json!("undefined"));
        assert_eq!(body["rtp"], json!("function"));
        // Dispatch: the raw frames are denied with the settings error.
        for method in ["agent.reportBlocker", "agent.requestDiscussion"] {
            let resp = call_workspace_api(
                &srv,
                &format!("return await host({{ method: '{method}', args: {{ reason: 'r' }} }});"),
            )
            .await;
            assert_eq!(resp["result"]["isError"], json!(true));
            let text = tool_text(&resp);
            assert!(
                text.contains("disabled in settings")
                    && text.contains("agentFeatures.attentionRequests"),
                "expected explicit disabled-in-settings denial for {method}, got: {text}"
            );
        }
    }

    #[tokio::test]
    async fn peer_agents_off_denies_retire() {
        // An explicit opt-out prunes/denies `ws.agent.retire` on all three layers.
        let srv = server("amber-forest", None).with_agent_features(
            intent_core::settings_file::AgentFeaturesSettings {
                peer_agents: false,
                ..Default::default()
            },
        );
        // Layer (a): the description does not advertise it.
        let resp = srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let desc = resp["result"]["tools"][0]["description"].as_str().unwrap();
        assert!(
            !desc.contains("ws.agent.retire("),
            "opted-out description must not advertise ws.agent.retire"
        );
        assert!(
            desc.contains("ws.agent.retireChild("),
            "opted-out description must keep ws.agent.retireChild"
        );
        // Layer (b): the installer is not in the prelude; sibling ws.agent.*
        // methods (including retireChild) survive.
        let resp = call_workspace_api(
            &srv,
            "return { r: typeof ws.agent.retire, rc: typeof ws.agent.retireChild, rb: typeof ws.agent.reportBlocker };",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body: Value = serde_json::from_str(tool_text(&resp)).unwrap();
        assert_eq!(body["r"], json!("undefined"));
        assert_eq!(body["rc"], json!("function"));
        assert_eq!(body["rb"], json!("function"));
        // Layer (c): the raw frame is denied with the settings error.
        let resp = call_workspace_api(
            &srv,
            "return await host({ method: 'agent.retire', args: {} });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let text = tool_text(&resp);
        assert!(
            text.contains("disabled in settings") && text.contains("agentFeatures.peerAgents"),
            "expected explicit disabled-in-settings denial, got: {text}"
        );
    }

    #[tokio::test]
    async fn peer_agents_default_installs_and_advertises_retire() {
        let srv = server("amber-forest", None);
        let resp = srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let desc = resp["result"]["tools"][0]["description"].as_str().unwrap();
        assert!(desc.contains("ws.agent.retire(reason?)"));
        let resp = call_workspace_api(&srv, "return typeof ws.agent.retire;").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(tool_text(&resp), "\"function\"");
    }

    // ---- sub-agent question gating (description / prelude / dispatch) ------

    #[tokio::test]
    async fn sub_agent_description_prunes_question_docs() {
        // Layer (a): a sub-agent bridge must not advertise ws.app.question.*
        // in its description (index entry and doc line both pruned), while
        // the rest of the surface stays advertised.
        let srv = server("amber-forest", None).with_sub_agent(true);
        let resp = srv
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let desc = resp["result"]["tools"][0]["description"].as_str().unwrap();
        assert!(
            !desc.contains("ws.app.question."),
            "sub-agent description still advertises ws.app.question.*"
        );
        assert!(
            desc.contains("ws.note.read(") && desc.contains("ws.agent.requestDiscussion("),
            "un-gated surface must stay advertised"
        );

        // A top-level bridge with every gate open stays byte-identical to
        // the static const.
        let top = server("amber-forest", None)
            .with_sub_agent(false)
            .with_agent_features(intent_core::settings_file::AgentFeaturesSettings {
                secret_requests: true,
                ..Default::default()
            });
        let resp = top
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        let desc = resp["result"]["tools"][0]["description"].as_str().unwrap();
        assert_eq!(
            desc,
            crate::mcp_server::WORKSPACE_API_DESCRIPTION,
            "top-level tools/list description must be byte-identical to the static const"
        );
    }

    #[tokio::test]
    async fn sub_agent_prelude_omits_question_installer() {
        // Layer (b): ws.app.question is not installed, so touching it fails
        // with the clear namespace-missing TypeError; the rest of ws.app.*
        // and the attention-request bindings stay installed.
        let srv = server("amber-forest", None).with_sub_agent(true);
        let resp = call_workspace_api(
            &srv,
            "return { q: typeof ws.app.question, w: typeof ws.app.workspaces, rd: typeof ws.agent.requestDiscussion };",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body: Value = serde_json::from_str(tool_text(&resp)).unwrap();
        assert_eq!(body["q"], json!("undefined"));
        assert_eq!(body["w"], json!("object"));
        assert_eq!(body["rd"], json!("function"));
    }

    #[tokio::test]
    async fn sub_agent_dispatch_denies_question_ask_with_redirect() {
        // Layer (c): a raw `host({...})` frame cannot bypass the pruned
        // prelude — dispatch denies it with the top-level-only redirect
        // error (NOT the misleading "disabled in settings").
        let srv = server("amber-forest", None).with_sub_agent(true);
        let resp = call_workspace_api(
            &srv,
            "return await host({ method: 'app.question.ask', args: { question: { header: 'h', question: 'q', options: [{label:'a'},{label:'b'}] } } });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let text = tool_text(&resp);
        assert!(
            text.contains("only available to top-level agents")
                && text.contains("ws.agent.requestDiscussion")
                && text.contains("ws.agent.reportToParent"),
            "expected top-level-only redirect denial, got: {text}"
        );
        assert!(
            !text.contains("disabled in settings"),
            "sub-agent denial must not masquerade as a settings gate: {text}"
        );
    }

    #[tokio::test]
    async fn sub_agent_gate_leaves_other_namespaces_alone() {
        // The sub-agent flag prunes ONLY ws.app.question.* — un-gated
        // namespaces still dispatch on the same bridge.
        let srv = server("amber-forest", Some("/tmp/amber-forest")).with_sub_agent(true);
        let resp = call_workspace_api(&srv, "return await ws.workspace.info();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let body: Value = serde_json::from_str(tool_text(&resp)).unwrap();
        assert_eq!(body["id"], json!("amber-forest"));
    }
}

/// WSAPI-3 per-namespace bindings: `ws.note.*`, `ws.task.*`, `ws.comment.*`,
/// `ws.primitive.*`. Each namespace is exercised through the real JS engine
/// (no engine mocking) — the tool call round-trips a `workspace_api` request
/// against a fake [`WorkspaceApi`] that only stubs the trait methods the
/// bindings touch, so a happy-path and one error-path per namespace prove
/// the JS→Rust dispatch, argument peel, and result serialization. A
/// `Promise.all` batching test proves multiple bindings can share one
/// `workspace_api` invocation.
#[cfg(test)]
mod wsapi3_bindings_tests {
    use std::sync::{Arc, Mutex};

    use intent_core::{
        AgentId, BoxFuture, CommentAddResult, CommentDeleteResult, CommentGetThreadResult,
        CommentListResult, CommentLocation, CommentRespondResult, CommentRespondThread,
        CommentType, CommentWire, Error, Note, NoteAddInput, NoteAddResult, NoteCreate,
        NoteCreateResult, NoteDeleteResult, NoteEditInput, NoteEditLinesInput, NoteEditLinesResult,
        NoteEditResult, NoteId, NoteMetadata, NoteMoveResult, NoteSetContentResult, NoteTaskRow,
        NoteUpdateMetadataResult, ReadAssetResult, Result, SaveAssetResult, TaskAssignAgentResult,
        TaskConvertBlocksResult, TaskCreatePrerequisiteResult, TaskGetMyTaskResult,
        TaskMarkAsTaskResult, TaskMetadata, TaskStatus, TaskUpdateNoteStatusResult,
        TaskUpdateResult, TaskUpdateStatusResult, WorkspaceApi, WorkspaceId,
    };
    use serde_json::{json, Value};

    use crate::WorkspaceMcpServer;

    // Type aliases keep clippy's `type_complexity` lint quiet for the many
    // per-method argument-tuple recorders below.
    /// `(title, content, tags, idempotency_key, parent_id)`.
    type CreateNoteCall = (
        String,
        Option<String>,
        Option<Vec<String>>,
        Option<String>,
        Option<String>,
    );
    type MoveNoteCall = (String, Option<String>);
    type AddCall = (String, String, Option<String>, Option<String>);
    type EditLinesCall = (String, i64, i64, String);
    type UpdateMetadataCall = (String, Option<String>, Option<Vec<String>>);
    type TaskUpdateCall = (String, i64, Option<String>, Option<String>, Option<String>);
    type MarkAsTaskCall = (String, String, Vec<String>, Option<String>);
    type CreatePrereqCall = (String, String, Option<String>, Option<String>);
    type CommentAddCall = (String, String, String, String);
    type CommentGetThreadCall = (String, Option<String>, Option<String>);
    type CommentRespondCall = (String, Option<String>, String);

    /// A fake `WorkspaceApi` that stubs just enough for the WSAPI-3 host
    /// frames to complete. Every method records the arguments it saw so a
    /// test can inspect the peel result; unknown noteIds surface `NotFound`
    /// so the error-path tests can prove JS-visible failures.
    #[derive(Default)]
    #[expect(clippy::struct_field_names)] // fields mirror the recorded method names
    struct FakeApi {
        get_note_calls: Mutex<Vec<String>>,
        create_note_calls: Mutex<Vec<CreateNoteCall>>,
        list_note_tasks_calls: Mutex<Vec<String>>,
        read_asset_calls: Mutex<Vec<String>>,
        save_asset_calls: Mutex<Vec<(String, String, Option<String>)>>,
        set_content_calls: Mutex<Vec<(String, String, bool)>>,
        add_calls: Mutex<Vec<AddCall>>,
        edit_calls: Mutex<Vec<(String, String, String)>>,
        edit_lines_calls: Mutex<Vec<EditLinesCall>>,
        update_metadata_calls: Mutex<Vec<UpdateMetadataCall>>,
        move_note_calls: Mutex<Vec<MoveNoteCall>>,
        delete_calls: Mutex<Vec<String>>,
        list_notes_calls: Mutex<u32>,
        task_update_status_calls: Mutex<Vec<(String, String, String)>>,
        task_update_note_status_calls: Mutex<Vec<(String, String)>>,
        task_update_calls: Mutex<Vec<TaskUpdateCall>>,
        get_my_task_calls: Mutex<Vec<String>>,
        mark_as_task_calls: Mutex<Vec<MarkAsTaskCall>>,
        convert_blocks_calls: Mutex<Vec<String>>,
        create_prereq_calls: Mutex<Vec<CreatePrereqCall>>,
        assign_agent_calls: Mutex<Vec<(String, String)>>,
        comment_add_calls: Mutex<Vec<CommentAddCall>>,
        comment_list_calls: Mutex<Vec<String>>,
        comment_get_thread_calls: Mutex<Vec<CommentGetThreadCall>>,
        comment_respond_calls: Mutex<Vec<CommentRespondCall>>,
        comment_delete_calls: Mutex<Vec<(String, String)>>,
        primitive_calls: Mutex<Vec<String>>,
    }

    fn stub_note(id: &str, ws: &WorkspaceId, task: Option<TaskMetadata>) -> Note {
        Note {
            id: NoteId::from_string(id),
            workspace_id: ws.clone(),
            title: format!("title-{id}"),
            content: "line one\nline two\n![alt](workspace-asset://ws/asset-1)".to_string(),
            content_type: intent_core::ContentType::default(),
            tags: vec!["a".to_string()],
            is_pinned: false,
            is_archived: false,
            is_default: false,
            parent_id: None,
            visibility: intent_core::NoteVisibility::default(),
            metadata: NoteMetadata { task },
            created_at: "2026-01-01T00:00:00Z".to_string(),
            rev: 1,
            updated_at: "2026-01-01T00:00:00Z".to_string(),
        }
    }

    impl WorkspaceApi for FakeApi {
        // Pin the `workspaceApi.*` output knobs to the legacy behavior (plain
        // pretty JSON, no size limit) so this fixture keeps asserting raw JSON
        // bodies; the TOON/limit paths are covered by
        // `workspace_api_output_limit_tests`.
        fn settings_get(&self, path: String) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                let value = match path.as_str() {
                    "workspaceApi.toonOutput" => json!(false),
                    "workspaceApi.maxOutputChars" => json!(0),
                    _ => Value::Null,
                };
                Ok(json!({ "path": path, "value": value }))
            })
        }

        // ---- note.* ----
        fn get_note(
            &self,
            workspace_id: WorkspaceId,
            note_id: NoteId,
        ) -> BoxFuture<'_, Result<Note>> {
            let id = note_id.as_str().to_string();
            self.get_note_calls.lock().unwrap().push(id.clone());
            Box::pin(async move {
                if id == "missing" {
                    return Err(Error::NotFound(format!("Note not found: {id}")));
                }
                let mut task = None;
                if id == "task-1" {
                    task = Some(TaskMetadata {
                        status: TaskStatus::InProgress,
                        acceptance_criteria: vec!["A".to_string(), "B".to_string()],
                        estimated_effort: Some("1h".to_string()),
                        ..Default::default()
                    });
                }
                Ok(stub_note(&id, &workspace_id, task))
            })
        }

        fn list_notes<'a>(&'a self, _ws: &'a WorkspaceId) -> BoxFuture<'a, Result<Vec<Note>>> {
            *self.list_notes_calls.lock().unwrap() += 1;
            let ws = WorkspaceId::from_string("amber-forest");
            Box::pin(async move {
                Ok(vec![
                    Note {
                        id: NoteId::from_string("n-1"),
                        workspace_id: ws.clone(),
                        title: "First".to_string(),
                        content: String::new(),
                        content_type: intent_core::ContentType::default(),
                        tags: vec!["red".to_string()],
                        is_pinned: false,
                        is_archived: false,
                        is_default: false,
                        parent_id: None,
                        visibility: intent_core::NoteVisibility::default(),
                        metadata: intent_core::NoteMetadata::default(),
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        rev: 1,
                        updated_at: "2026-01-01T00:00:00Z".to_string(),
                    },
                    Note {
                        id: NoteId::from_string("n-2"),
                        workspace_id: ws,
                        title: "Second".to_string(),
                        content: String::new(),
                        content_type: intent_core::ContentType::default(),
                        tags: vec!["blue".to_string()],
                        is_pinned: false,
                        is_archived: false,
                        is_default: false,
                        parent_id: Some(NoteId::from_string("n-1")),
                        visibility: intent_core::NoteVisibility::default(),
                        metadata: intent_core::NoteMetadata::default(),
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        rev: 1,
                        updated_at: "2026-01-01T00:00:00Z".to_string(),
                    },
                ])
            })
        }

        fn create_note(
            &self,
            workspace_id: WorkspaceId,
            input: NoteCreate,
            idempotency_key: Option<String>,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<NoteCreateResult>> {
            self.create_note_calls.lock().unwrap().push((
                input.title.clone(),
                input.content.clone(),
                input.tags.clone(),
                idempotency_key,
                input.parent_id.clone(),
            ));
            Box::pin(async move {
                Ok(NoteCreateResult {
                    note: Note {
                        id: NoteId::from_string("n-new"),
                        workspace_id,
                        title: input.title,
                        content: input.content.unwrap_or_default(),
                        content_type: intent_core::ContentType::default(),
                        tags: input.tags.unwrap_or_default(),
                        is_pinned: false,
                        is_archived: false,
                        is_default: false,
                        parent_id: input.parent_id.map(NoteId::from),
                        visibility: intent_core::NoteVisibility::default(),
                        metadata: intent_core::NoteMetadata::default(),
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        rev: 1,
                        updated_at: "2026-01-01T00:00:00Z".to_string(),
                    },
                    converted_count: 0,
                    created_task_note_ids: Vec::new(),
                    created_tasks: Vec::new(),
                    warnings: Vec::new(),
                })
            })
        }

        fn list_note_tasks(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
        ) -> BoxFuture<'_, Result<Vec<NoteTaskRow>>> {
            self.list_note_tasks_calls
                .lock()
                .unwrap()
                .push(note_id.as_str().to_string());
            Box::pin(async move {
                Ok(vec![NoteTaskRow {
                    line_number: 3,
                    text: "do the thing".to_string(),
                    status: "todo".to_string(),
                    task_note_id: None,
                    linked_task_note_id: None,
                    depends_on: Vec::new(),
                    conflicts_with: Vec::new(),
                    unmet_depends_on: Vec::new(),
                }])
            })
        }

        fn read_asset(
            &self,
            _ws: WorkspaceId,
            asset: String,
        ) -> BoxFuture<'_, Result<ReadAssetResult>> {
            self.read_asset_calls.lock().unwrap().push(asset.clone());
            let mime_type = if std::path::Path::new(&asset)
                .extension()
                .and_then(|extension| extension.to_str())
                .is_some_and(|extension| extension.eq_ignore_ascii_case("webm"))
            {
                "video/webm"
            } else {
                "image/png"
            };
            Box::pin(async move {
                Ok(ReadAssetResult {
                    asset_id: asset,
                    mime_type: mime_type.to_string(),
                    data: "AAAA".to_string(),
                    size_kb: 1,
                    original_name: None,
                })
            })
        }

        fn save_asset(
            &self,
            _ws: WorkspaceId,
            data: String,
            mime_type: String,
            original_name: Option<String>,
        ) -> BoxFuture<'_, Result<SaveAssetResult>> {
            self.save_asset_calls
                .lock()
                .unwrap()
                .push((data, mime_type, original_name));
            Box::pin(async {
                Ok(SaveAssetResult {
                    asset_id: "asset-1.webm".to_string(),
                    path: "/tmp/assets/asset-1.webm".to_string(),
                    url: "workspace-asset://amber-forest/asset-1.webm".to_string(),
                })
            })
        }

        fn set_note_content(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            content: String,
            confirm_replacement: bool,
            _expected_version: Option<i64>,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<NoteSetContentResult>> {
            self.set_content_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                content.clone(),
                confirm_replacement,
            ));
            Box::pin(async move {
                Ok(NoteSetContentResult {
                    ok: true,
                    note_id,
                    title: "t".to_string(),
                    previous_title: None,
                    updated_at: "2026-01-01T00:00:00Z".to_string(),
                    old_content: None,
                    new_content: content,
                    converted_count: 0,
                    created_task_note_ids: Vec::new(),
                    created_tasks: Vec::new(),
                    warnings: Vec::new(),
                    rev: 1,
                })
            })
        }

        fn add_to_note(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            input: NoteAddInput,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<NoteAddResult>> {
            self.add_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                input.content.clone(),
                input.heading.clone(),
                input.position.clone(),
            ));
            Box::pin(async move {
                let n = input.content.len();
                Ok(NoteAddResult {
                    ok: true,
                    note_id,
                    added_length: n,
                    total_length: n,
                    position: input.position.unwrap_or_else(|| "at end".to_string()),
                    old_content: String::new(),
                    new_content: input.content,
                    converted_count: 0,
                    created_task_note_ids: Vec::new(),
                    created_tasks: Vec::new(),
                    warnings: Vec::new(),
                })
            })
        }

        fn edit_note(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            input: NoteEditInput,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<NoteEditResult>> {
            self.edit_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                input.old.clone(),
                input.new.clone(),
            ));
            Box::pin(async move {
                Ok(NoteEditResult {
                    ok: true,
                    note_id,
                    old_text_length: input.old.len(),
                    new_text_length: input.new.len(),
                    match_position: 0,
                    old_content: input.old,
                    new_content: input.new,
                    converted_count: 0,
                    created_task_note_ids: Vec::new(),
                    created_tasks: Vec::new(),
                    warnings: Vec::new(),
                })
            })
        }

        fn edit_note_lines(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            input: NoteEditLinesInput,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<NoteEditLinesResult>> {
            self.edit_lines_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                input.start,
                input.end,
                input.content.clone(),
            ));
            Box::pin(async move {
                Ok(NoteEditLinesResult {
                    ok: true,
                    note_id,
                    start_line: input.start,
                    end_line: input.end,
                    total_lines_before: 3,
                    total_lines_after: 3,
                    old_content: String::new(),
                    new_content: input.content,
                    converted_count: 0,
                    created_task_note_ids: Vec::new(),
                    created_tasks: Vec::new(),
                    warnings: Vec::new(),
                })
            })
        }

        fn update_note_metadata(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            title: Option<String>,
            tags: Option<Vec<String>>,
            _expected_version: Option<i64>,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<NoteUpdateMetadataResult>> {
            self.update_metadata_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                title.clone(),
                tags.clone(),
            ));
            Box::pin(async move {
                Ok(NoteUpdateMetadataResult {
                    ok: true,
                    note_id,
                    title,
                    tags,
                    updated_at: Some("2026-01-01T00:00:00Z".to_string()),
                    skipped: None,
                    reason: None,
                    rev: Some(1),
                })
            })
        }

        fn move_note(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            parent_id: Option<NoteId>,
            _expected_version: Option<i64>,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<NoteMoveResult>> {
            self.move_note_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                parent_id.as_ref().map(|p| p.as_str().to_string()),
            ));
            Box::pin(async move {
                Ok(NoteMoveResult {
                    ok: true,
                    note_id,
                    parent_id,
                    previous_parent_id: None,
                    updated_at: "2026-01-01T00:00:00Z".to_string(),
                    rev: 2,
                })
            })
        }

        fn delete_note(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            _expected_version: Option<i64>,
        ) -> BoxFuture<'_, Result<NoteDeleteResult>> {
            self.delete_calls
                .lock()
                .unwrap()
                .push(note_id.as_str().to_string());
            Box::pin(async move {
                Ok(NoteDeleteResult {
                    ok: true,
                    note_id,
                    deleted: true,
                })
            })
        }

        // ---- task.* ----
        fn task_update_status(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            task_text: String,
            status: String,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<TaskUpdateStatusResult>> {
            self.task_update_status_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                task_text.clone(),
                status.clone(),
            ));
            Box::pin(async move {
                Ok(TaskUpdateStatusResult {
                    ok: true,
                    note_id,
                    task_text,
                    status,
                })
            })
        }

        fn task_update_note_status(
            &self,
            workspace_id: WorkspaceId,
            note_id: NoteId,
            status: String,
            _expected_version: Option<i64>,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<TaskUpdateNoteStatusResult>> {
            self.task_update_note_status_calls
                .lock()
                .unwrap()
                .push((note_id.as_str().to_string(), status.clone()));
            let note = stub_note(note_id.as_str(), &workspace_id, None);
            Box::pin(async move {
                let parsed: TaskStatus =
                    serde_json::from_value(Value::String(status)).unwrap_or_default();
                Ok(TaskUpdateNoteStatusResult {
                    ok: true,
                    note_id,
                    status: parsed,
                    note,
                    advisory: None,
                })
            })
        }

        fn task_update(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            line: i64,
            text: Option<String>,
            status: Option<String>,
            expected: Option<String>,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<TaskUpdateResult>> {
            self.task_update_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                line,
                text.clone(),
                status.clone(),
                expected,
            ));
            Box::pin(async move {
                Ok(TaskUpdateResult {
                    ok: true,
                    note_id,
                    line_number: line,
                    previous_text: "old".to_string(),
                    new_text: text.unwrap_or_else(|| "old".to_string()),
                    status: status.unwrap_or_else(|| "todo".to_string()),
                })
            })
        }

        fn get_my_task(
            &self,
            _workspace_id: WorkspaceId,
            task_note_id: NoteId,
        ) -> BoxFuture<'_, Result<TaskGetMyTaskResult>> {
            self.get_my_task_calls
                .lock()
                .unwrap()
                .push(task_note_id.as_str().to_string());
            Box::pin(async move {
                Ok(TaskGetMyTaskResult {
                    note_id: task_note_id,
                    title: "task title".to_string(),
                    content: "body".to_string(),
                    status: TaskStatus::InProgress,
                    task_metadata: TaskMetadata {
                        status: TaskStatus::InProgress,
                        ..Default::default()
                    },
                    parent_id: None,
                    subtasks: Vec::new(),
                    assigned_agents: Vec::new(),
                    rev: 1,
                    unmet_depends_on: Vec::new(),
                })
            })
        }

        fn mark_as_task(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            status: String,
            acceptance_criteria: Vec<String>,
            effort: Option<String>,
            _depends_on: Option<Vec<NoteId>>,
            _conflicts_with: Option<Vec<NoteId>>,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<TaskMarkAsTaskResult>> {
            self.mark_as_task_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                status.clone(),
                acceptance_criteria,
                effort,
            ));
            let parsed: TaskStatus =
                serde_json::from_value(Value::String(status)).unwrap_or_default();
            Box::pin(async move {
                Ok(TaskMarkAsTaskResult {
                    ok: true,
                    note_id,
                    status: parsed,
                })
            })
        }

        fn convert_task_blocks(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<TaskConvertBlocksResult>> {
            self.convert_blocks_calls
                .lock()
                .unwrap()
                .push(note_id.as_str().to_string());
            Box::pin(async move {
                Ok(TaskConvertBlocksResult {
                    ok: true,
                    converted_count: 0,
                    created_note_ids: Vec::new(),
                    created_tasks: Vec::new(),
                    warnings: Vec::new(),
                })
            })
        }

        fn create_prerequisite(
            &self,
            _ws: WorkspaceId,
            dependent_note_id: NoteId,
            title: String,
            content: Option<String>,
            status: Option<String>,
            _caller_agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<TaskCreatePrerequisiteResult>> {
            self.create_prereq_calls.lock().unwrap().push((
                dependent_note_id.as_str().to_string(),
                title.clone(),
                content,
                status,
            ));
            Box::pin(async move {
                Ok(TaskCreatePrerequisiteResult {
                    ok: true,
                    prerequisite_note_id: NoteId::from_string("prereq-1"),
                    dependent_note_id,
                    title,
                })
            })
        }

        fn assign_agent(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            agent_id: String,
            _force: Option<bool>,
        ) -> BoxFuture<'_, Result<TaskAssignAgentResult>> {
            self.assign_agent_calls
                .lock()
                .unwrap()
                .push((note_id.as_str().to_string(), agent_id.clone()));
            Box::pin(async move {
                Ok(TaskAssignAgentResult {
                    ok: true,
                    note_id,
                    agent_id: AgentId::from(agent_id.as_str()),
                })
            })
        }

        // ---- comment.* ----
        fn comment_add(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            search_context: String,
            comment_target: String,
            comment: String,
            _kind: Option<String>,
            _author: Option<String>,
            _author_type: Option<String>,
            _idempotency_key: Option<String>,
            _comment_id: Option<String>,
        ) -> BoxFuture<'_, Result<CommentAddResult>> {
            self.comment_add_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                search_context,
                comment_target.clone(),
                comment,
            ));
            Box::pin(async move {
                Ok(CommentAddResult {
                    success: true,
                    message: format!("Comment anchored to \"{comment_target}\""),
                    comment_id: "c-1".to_string(),
                    anchored: true,
                    note_rev: 1,
                    location: CommentLocation {
                        line: 1,
                        anchored_text: comment_target,
                    },
                })
            })
        }

        fn comment_list(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            _since: Option<String>,
            _author_type: Option<String>,
            _status: Option<String>,
            _include_comments: bool,
        ) -> BoxFuture<'_, Result<CommentListResult>> {
            self.comment_list_calls
                .lock()
                .unwrap()
                .push(note_id.as_str().to_string());
            Box::pin(async move {
                Ok(CommentListResult {
                    threads: Vec::new(),
                    total_threads: 0,
                    total_comments: 0,
                })
            })
        }

        fn comment_get_thread(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            thread_id: Option<String>,
            comment_id: Option<String>,
        ) -> BoxFuture<'_, Result<CommentGetThreadResult>> {
            self.comment_get_thread_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                thread_id.clone(),
                comment_id,
            ));
            Box::pin(async move {
                let tid = thread_id.unwrap_or_else(|| "t-1".to_string());
                Ok(CommentGetThreadResult {
                    thread_id: tid.clone(),
                    note_id,
                    root_comment: CommentWire {
                        id: "c-root".to_string(),
                        thread_id: tid,
                        note_id: None,
                        kind: CommentType::Comment,
                        content: "root".to_string(),
                        author: "Agent".to_string(),
                        author_type: intent_core::AuthorType::default(),
                        author_principal_id: None,
                        author_identity: None,
                        status: intent_core::CommentStatus::default(),
                        parent_id: None,
                        anchor: Option::default(),
                        anchor_text: None,
                        anchor_context: None,
                        suggestion_diff: None,
                        agent_id: None,
                        is_orphaned: None,
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        updated_at: "2026-01-01T00:00:00Z".to_string(),
                    },
                    replies: Vec::new(),
                    total_comments: 1,
                    status: "open".to_string(),
                })
            })
        }

        fn comment_respond(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            thread_id: Option<String>,
            _comment_id: Option<String>,
            comment: String,
            _kind: Option<String>,
            _author: Option<String>,
            _author_type: Option<String>,
            _suggestion_original: Option<String>,
            _suggestion_proposed: Option<String>,
        ) -> BoxFuture<'_, Result<CommentRespondResult>> {
            self.comment_respond_calls.lock().unwrap().push((
                note_id.as_str().to_string(),
                thread_id.clone(),
                comment.clone(),
            ));
            Box::pin(async move {
                let tid = thread_id.unwrap_or_else(|| "t-1".to_string());
                Ok(CommentRespondResult {
                    success: true,
                    message: "reply".to_string(),
                    comment: CommentWire {
                        id: "c-reply".to_string(),
                        thread_id: tid.clone(),
                        note_id: None,
                        kind: CommentType::Comment,
                        content: comment,
                        author: "Agent".to_string(),
                        author_type: intent_core::AuthorType::default(),
                        author_principal_id: None,
                        author_identity: None,
                        status: intent_core::CommentStatus::default(),
                        parent_id: None,
                        anchor: Option::default(),
                        anchor_text: None,
                        anchor_context: None,
                        suggestion_diff: None,
                        agent_id: None,
                        is_orphaned: None,
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        updated_at: "2026-01-01T00:00:00Z".to_string(),
                    },
                    thread: CommentRespondThread {
                        thread_id: tid,
                        total_comments: 2,
                    },
                })
            })
        }

        fn comment_delete(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            comment_id: String,
        ) -> BoxFuture<'_, Result<CommentDeleteResult>> {
            self.comment_delete_calls
                .lock()
                .unwrap()
                .push((note_id.as_str().to_string(), comment_id.clone()));
            Box::pin(async move {
                Ok(CommentDeleteResult {
                    success: true,
                    message: format!("Comment {comment_id} deleted"),
                })
            })
        }

        // ---- primitive.* ----
        fn primitive_add_reference(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            _semantic_id: String,
            _description: String,
            _snapshot: Option<String>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.primitive_calls
                .lock()
                .unwrap()
                .push(format!("reference:{}", note_id.as_str()));
            Box::pin(async move {
                Ok(
                    json!({ "ok": true, "primitiveId": "p-1", "noteId": note_id.as_str(), "content": "" }),
                )
            })
        }

        fn primitive_add_cli(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            _command: String,
            _description: String,
            _working_directory: Option<String>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.primitive_calls
                .lock()
                .unwrap()
                .push(format!("cli:{}", note_id.as_str()));
            Box::pin(async move {
                Ok(
                    json!({ "ok": true, "primitiveId": "p-2", "noteId": note_id.as_str(), "content": "" }),
                )
            })
        }

        fn primitive_add_patch(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            _file_path: String,
            _diff: String,
            _description: String,
        ) -> BoxFuture<'_, Result<Value>> {
            self.primitive_calls
                .lock()
                .unwrap()
                .push(format!("patch:{}", note_id.as_str()));
            Box::pin(async move {
                Ok(
                    json!({ "ok": true, "primitiveId": "p-3", "noteId": note_id.as_str(), "content": "" }),
                )
            })
        }

        fn primitive_add_agent_action(
            &self,
            _ws: WorkspaceId,
            note_id: NoteId,
            _agent_id: String,
            _goal: String,
            _description: String,
        ) -> BoxFuture<'_, Result<Value>> {
            self.primitive_calls
                .lock()
                .unwrap()
                .push(format!("agent_action:{}", note_id.as_str()));
            Box::pin(async move {
                Ok(
                    json!({ "ok": true, "primitiveId": "p-4", "noteId": note_id.as_str(), "content": "" }),
                )
            })
        }
    }

    fn server() -> (WorkspaceMcpServer, Arc<FakeApi>) {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        (srv, api)
    }

    async fn call(srv: &WorkspaceMcpServer, code: &str) -> Value {
        srv.handle_message(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {
                "name": "workspace_api",
                "arguments": { "code": code, "summary": "wsapi3 unit test" }
            }
        }))
        .await
        .expect("tools/call must produce a response")
    }

    fn body(resp: &Value) -> Value {
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        serde_json::from_str(text).expect("workspace_api body must be JSON")
    }

    fn text(resp: &Value) -> String {
        resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string()
    }

    // ================================================================
    // note.*
    // ================================================================

    #[tokio::test]
    async fn note_read_happy_returns_shaped_body_with_line_numbers() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.note.read('n-1');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["id"], json!("n-1"));
        assert_eq!(v["title"], json!("title-n-1"));
        assert_eq!(v["totalLines"], json!(3));
        assert_eq!(v["imageCount"], json!(0));
        let content = v["content"].as_str().unwrap();
        // First line is padded to width 4 (`   1 | line one`).
        assert!(content.starts_with("   1 | line one"), "content: {content}");
        assert!(content.contains("   2 | line two"));
        assert_eq!(api.get_note_calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn note_read_task_note_appends_task_metadata_footer() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.note.read('task-1');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["isTask"], json!(true));
        assert_eq!(v["taskStatus"], json!("in_progress"));
        // taskStatus / taskMetadata must be fully serialized (never a silent null
        // fallback): the serializer errors would surface as a JS-visible error.
        assert!(v["taskStatus"].is_string(), "taskStatus should be a string");
        assert!(
            v["taskMetadata"].is_object(),
            "taskMetadata should be an object"
        );
        let content = v["content"].as_str().unwrap();
        assert!(content.contains("--- Task Metadata ---"));
        assert!(content.contains("Acceptance Criteria:"));
    }

    #[tokio::test]
    async fn note_read_numbered_content_is_what_the_write_guard_rejects() {
        // Keeps the binding's `{:>4} | ` rendering and the service-side
        // write guard in lock-step (monorepo#4208): the `content` field of a
        // real `note.read` — plain and task-note shapes — must be recognised
        // as the numbered presentation, while `rawContent` must not, so the
        // documented remediation (write `rawContent` back) keeps working.
        let (srv, _api) = server();
        for id in ["n-1", "task-1"] {
            let resp = call(&srv, &format!("return await ws.note.read('{id}');")).await;
            assert_eq!(resp["result"]["isError"], json!(false));
            let v = body(&resp);
            let content = v["content"].as_str().unwrap();
            let raw = v["rawContent"].as_str().unwrap();
            assert!(
                intent_services::note_ops::is_numbered_read_presentation(content),
                "{id}: read content must be detected as numbered: {content}"
            );
            assert!(
                !intent_services::note_ops::is_numbered_read_presentation(raw),
                "{id}: rawContent must pass the guard: {raw}"
            );
        }
    }

    #[tokio::test]
    async fn note_read_missing_id_surfaces_js_error() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.note.read();").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("Note ID is required"));
    }

    #[tokio::test]
    async fn note_read_not_found_surfaces_daemon_error_verbatim() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.note.read('missing');").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("Note not found"));
    }

    /// A bracketed title stays one Markdown link (shared escaping with the
    /// workspace links).
    #[tokio::test]
    async fn note_create_markdown_link_escapes_brackets_in_the_title() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.note.create('Fix [beta]', 'x');").await;
        let v = body(&resp);
        assert_eq!(
            v["markdownLink"],
            json!(r"[Fix \[beta\]](intent://local/amber-forest/note/n-new)")
        );
    }

    #[tokio::test]
    async fn note_create_returns_link_and_markdown_link() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.note.create('Hello', 'world', ['a', 'b']);",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["id"], json!("n-new"));
        assert_eq!(v["title"], json!("Hello"));
        assert_eq!(v["tags"], json!(["a", "b"]));
        assert_eq!(v["link"], json!("intent://local/amber-forest/note/n-new"));
        assert_eq!(
            v["markdownLink"],
            json!("[Hello](intent://local/amber-forest/note/n-new)")
        );
        // Conversion outcome is appended to the binding result (parity with
        // the content-write ops).
        assert_eq!(v["convertedCount"], json!(0));
        assert_eq!(v["createdTaskNoteIds"], json!([]));
        assert_eq!(v["createdTasks"], json!([]));
        assert_eq!(v["warnings"], json!([]));
        let created = api.create_note_calls.lock().unwrap();
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].0, "Hello");
        assert_eq!(created[0].1.as_deref(), Some("world"));
        let key = created[0]
            .3
            .as_deref()
            .expect("note.create must mint an idempotencyKey");
        assert!(
            uuid::Uuid::parse_str(key).is_ok(),
            "minted key {key:?} is not a UUID"
        );
    }

    #[tokio::test]
    async fn note_create_passes_caller_idempotency_key_through() {
        // Caller-supplied `idempotencyKey` is adopted verbatim, matching
        // `comment.add`. The JS prelude is positional so the key
        // must be supplied via a raw `host({...})` invocation.
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await host({ method: 'note.create', args: { title: 'H', content: 'W', idempotencyKey: 'key-from-caller' } });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let created = api.create_note_calls.lock().unwrap();
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].3.as_deref(), Some("key-from-caller"));
    }

    #[tokio::test]
    async fn note_create_treats_blank_idempotency_key_as_absent() {
        // A whitespace-only key must be treated as absent (parity with
        // `comment.add`) so it cannot collapse dedupe across unrelated
        // requests. The binding mints a fresh UUID instead.
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await host({ method: 'note.create', args: { title: 'H', content: 'W', idempotencyKey: '   ' } });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let created = api.create_note_calls.lock().unwrap();
        assert_eq!(created.len(), 1);
        let key = created[0]
            .3
            .as_deref()
            .expect("note.create must mint an idempotencyKey");
        assert!(
            uuid::Uuid::parse_str(key).is_ok(),
            "minted key {key:?} is not a UUID (got blank passthrough)"
        );
    }

    #[tokio::test]
    async fn note_create_missing_content_surfaces_reference_error() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.note.create('Hello');").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("Title and content are required"));
    }

    #[tokio::test]
    async fn note_list_filters_by_tag_and_projects_summary() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.note.list();").await;
        let v = body(&resp);
        let arr = v.as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["id"], json!("n-1"));
        assert_eq!(
            arr[0]["link"],
            json!("intent://local/amber-forest/note/n-1")
        );
        assert!(arr[0]["markdownLink"]
            .as_str()
            .unwrap()
            .ends_with("](intent://local/amber-forest/note/n-1)"));

        let resp = call(&srv, "return await ws.note.list('blue');").await;
        let arr = body(&resp);
        let arr = arr.as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0]["id"], json!("n-2"));
        assert_eq!(arr[0]["parentId"], json!("n-1"));
    }

    #[tokio::test]
    async fn note_move_nests_unnests_and_validates_parent_id() {
        let (srv, api) = server();

        let resp = call(&srv, "return await ws.note.move('n-2', 'n-1');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(v["noteId"], json!("n-2"));
        assert_eq!(v["parentId"], json!("n-1"));
        assert_eq!(v["previousParentId"], json!(null));
        assert_eq!(v["rev"], json!(2));

        let resp = call(&srv, "return await ws.note.move('n-2', null);").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["parentId"], json!(null));

        assert_eq!(
            *api.move_note_calls.lock().unwrap(),
            vec![
                ("n-2".to_string(), Some("n-1".to_string())),
                ("n-2".to_string(), None),
            ]
        );

        for bad in [
            "return await ws.note.move('n-2');",
            "return await ws.note.move('n-2', '');",
            "return await ws.note.move('n-2', '   ');",
            "return await ws.note.move('n-2', 123);",
        ] {
            let resp = call(&srv, bad).await;
            assert_eq!(
                resp["result"]["isError"],
                json!(true),
                "expected error for {bad}"
            );
        }
    }

    #[tokio::test]
    async fn note_create_accepts_parent_id_and_read_exposes_parent_id() {
        let (srv, api) = server();

        let resp = call(
            &srv,
            "return await ws.note.create('Child', 'body', ['t1'], { parentId: 'n-1' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["parentId"], json!("n-1"));
        assert_eq!(v["tags"], json!(["t1"]));

        let resp = call(
            &srv,
            "return await ws.note.create('Child2', 'body', { tags: ['t2'], parentId: 'n-1' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["parentId"], json!("n-1"));
        assert_eq!(v["tags"], json!(["t2"]));

        {
            let calls = api.create_note_calls.lock().unwrap();
            assert_eq!(calls[0].4.as_deref(), Some("n-1"));
            assert_eq!(calls[1].4.as_deref(), Some("n-1"));
        }

        let read_resp = call(&srv, "return await ws.note.read('n-1');").await;
        let rv = body(&read_resp);
        assert!(
            rv.get("parentId").is_some(),
            "read must include parentId: {rv}"
        );
    }

    #[tokio::test]
    async fn note_list_tasks_returns_task_rows() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.note.listTasks('n-1');").await;
        let v = body(&resp);
        let arr = v.as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0]["lineNumber"], json!(3));
        assert_eq!(arr[0]["status"], json!("todo"));
        // Plain checkbox without a linked task note gets no link fields.
        assert!(arr[0].get("link").is_none());
        assert!(arr[0].get("markdownLink").is_none());
    }

    #[tokio::test]
    async fn note_read_asset_forwards_asset_id_to_daemon() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.note.readAsset('workspace-asset://amber-forest/img-1');",
        )
        .await;
        let content = resp["result"]["content"].as_array().unwrap();
        let image = content
            .iter()
            .find(|item| item["type"] == "image")
            .expect("image assets must return a native MCP image block");
        assert_eq!(image["mimeType"], json!("image/png"));
        assert_eq!(image["data"], json!("AAAA"));
        assert_eq!(resp["result"]["isError"], json!(false));

        let resp = call(
            &srv,
            "const a = await ws.note.readAsset('workspace-asset://amber-forest/img-1'); return { assetId: a.assetId, mimeType: a.mimeType, data: a.data, sizeKb: a.sizeKb };",
        )
        .await;
        let v = body(&resp);
        assert_eq!(v["assetId"], json!("workspace-asset://amber-forest/img-1"));
        assert_eq!(v["mimeType"], json!("image/png"));
        assert_eq!(v["data"], json!("AAAA"));
        assert_eq!(v["sizeKb"], json!(1));

        let resp = call(
            &srv,
            "return await ws.note.readAsset('workspace-asset://amber-forest/clip.webm');",
        )
        .await;
        let v = body(&resp);
        assert_eq!(v["mimeType"], json!("video/webm"));
        assert_eq!(v["data"], json!("AAAA"));
        assert_eq!(v["sizeKb"], json!(1));
        assert!(v.get("__mcpContentItems").is_none());
        assert_eq!(
            *api.read_asset_calls.lock().unwrap(),
            vec![
                "workspace-asset://amber-forest/img-1".to_string(),
                "workspace-asset://amber-forest/img-1".to_string(),
                "workspace-asset://amber-forest/clip.webm".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn note_save_asset_accepts_media_and_forwards_fields_to_daemon() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.note.saveAsset({ data: 'AAAA', mimeType: 'video/webm', originalName: 'clip.webm' });",
        )
        .await;
        let v = body(&resp);
        assert_eq!(v["assetId"], json!("asset-1.webm"));
        assert_eq!(
            v["url"],
            json!("workspace-asset://amber-forest/asset-1.webm")
        );
        assert_eq!(
            api.save_asset_calls.lock().unwrap()[0],
            (
                "AAAA".to_string(),
                "video/webm".to_string(),
                Some("clip.webm".to_string())
            )
        );
    }

    #[tokio::test]
    async fn note_save_asset_rejects_unsupported_and_parameterized_mime_types() {
        let (srv, api) = server();
        for mime_type in ["video/quicktime", "video/mp4; codecs=avc1"] {
            let resp = call(
                &srv,
                &format!(
                    "return await ws.note.saveAsset({{ data: 'AAAA', mimeType: '{mime_type}' }});"
                ),
            )
            .await;
            assert_eq!(resp["result"]["isError"], json!(true));
            assert!(
                text(&resp).contains("mimeType must be one of"),
                "unexpected error for {mime_type}: {}",
                text(&resp)
            );
        }
        assert!(
            api.save_asset_calls.lock().unwrap().is_empty(),
            "invalid MIME types must be rejected before persistence"
        );
    }

    #[tokio::test]
    async fn note_set_content_threads_confirm_replacement_true() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.note.setContent('n-1', 'new body', true);",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.set_content_calls.lock().unwrap();
        assert_eq!(calls[0], ("n-1".to_string(), "new body".to_string(), true));
    }

    #[tokio::test]
    async fn note_add_threads_position_option_object() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.note.add('n-1', { content: 'X', position: 'start' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.add_calls.lock().unwrap();
        assert_eq!(calls[0].2, None);
        assert_eq!(calls[0].3.as_deref(), Some("start"));
    }

    #[tokio::test]
    async fn note_edit_missing_new_surfaces_js_error() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.note.edit('n-1', { old: 'a' });").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("new is required"));
    }

    #[tokio::test]
    async fn note_edit_lines_rejects_reversed_range() {
        let (srv, _api) = server();
        let resp = call(
            &srv,
            "return await ws.note.editLines('n-1', { start: 5, end: 2, content: 'x' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("start cannot be greater than end"));
    }

    #[tokio::test]
    async fn note_update_metadata_requires_title_or_tags() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.note.updateMetadata('n-1', {});").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("At least one of title or tags"));
    }

    #[tokio::test]
    async fn note_delete_records_daemon_call() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.note.delete('n-1');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(api.delete_calls.lock().unwrap()[0], "n-1");
    }

    // ================================================================
    // task.*
    // ================================================================

    #[tokio::test]
    async fn task_update_status_happy_path() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.task.updateStatus('n-1', 'do it', 'done');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["status"], json!("done"));
        assert_eq!(
            api.task_update_status_calls.lock().unwrap()[0],
            ("n-1".to_string(), "do it".to_string(), "done".to_string())
        );
    }

    #[tokio::test]
    async fn task_update_status_rejects_invalid_status() {
        let (srv, _api) = server();
        let resp = call(
            &srv,
            "return await ws.task.updateStatus('n-1', 'do it', 'unknown');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("'done', 'todo', or 'in-progress'"));
    }

    #[tokio::test]
    async fn task_update_note_status_forwards_status() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.task.updateNoteStatus('n-1', 'complete');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["status"], json!("complete"));
        assert_eq!(
            api.task_update_note_status_calls.lock().unwrap()[0],
            ("n-1".to_string(), "complete".to_string())
        );
    }

    #[tokio::test]
    async fn task_update_requires_text_or_status() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.task.update('n-1', 3, {});").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("Either text or status"));
    }

    #[tokio::test]
    async fn task_update_happy_path() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.task.update('n-1', 3, { text: 'new text', status: 'done' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(api.task_update_calls.lock().unwrap()[0].1, 3);
    }

    #[tokio::test]
    async fn task_get_my_task_returns_shaped_body() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.task.getMyTask('task-1');").await;
        let v = body(&resp);
        assert_eq!(v["title"], json!("task title"));
        assert_eq!(v["status"], json!("in_progress"));
        assert_eq!(api.get_my_task_calls.lock().unwrap()[0], "task-1");
    }

    #[tokio::test]
    async fn task_mark_as_task_forwards_acceptance_criteria() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.task.markAsTask('n-1', 'in_progress', { acceptanceCriteria: ['A', 'B'], effort: '2h' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.mark_as_task_calls.lock().unwrap();
        assert_eq!(calls[0].2, vec!["A".to_string(), "B".to_string()]);
        assert_eq!(calls[0].3.as_deref(), Some("2h"));
    }

    #[tokio::test]
    async fn task_convert_blocks_forwards_note_id() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.task.convertBlocks('n-1');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(api.convert_blocks_calls.lock().unwrap()[0], "n-1");
    }

    #[tokio::test]
    async fn task_create_prerequisite_forwards_content_and_status() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.task.createPrerequisite('n-1', 'Prereq', { content: 'body', status: 'not_started' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(
            v["link"],
            json!("intent://local/amber-forest/task/prereq-1")
        );
        assert_eq!(
            v["markdownLink"],
            json!("[Prereq](intent://local/amber-forest/task/prereq-1)")
        );
        let calls = api.create_prereq_calls.lock().unwrap();
        assert_eq!(calls[0].2.as_deref(), Some("body"));
        assert_eq!(calls[0].3.as_deref(), Some("not_started"));
    }

    #[tokio::test]
    async fn task_assign_agent_rejects_malformed_id() {
        let (srv, _api) = server();
        let resp = call(
            &srv,
            "return await ws.task.assignAgent('n-1', 'not-a-uuid');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("Invalid agentId format"));
    }

    #[tokio::test]
    async fn task_assign_agent_happy_path() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.task.assignAgent('n-1', 'agent-b0a8044a-5eac-4b52-8456-15d3b784decb');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(
            api.assign_agent_calls.lock().unwrap()[0].1,
            "agent-b0a8044a-5eac-4b52-8456-15d3b784decb"
        );
    }

    // ================================================================
    // comment.*
    // ================================================================

    #[tokio::test]
    async fn comment_add_happy_path() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.comment.add('n-1', { searchContext: 'ctx', commentTarget: 'ctx', comment: 'looks good' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["commentId"], json!("c-1"));
        assert_eq!(api.comment_add_calls.lock().unwrap()[0].3, "looks good");
    }

    #[tokio::test]
    async fn comment_add_empty_comment_surfaces_reference_error() {
        let (srv, _api) = server();
        let resp = call(
            &srv,
            "return await ws.comment.add('n-1', { searchContext: 'ctx', commentTarget: 'ctx', comment: '   ' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("Comment text is required"));
    }

    #[tokio::test]
    async fn comment_list_forwards_note_id() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.comment.list('n-1');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(api.comment_list_calls.lock().unwrap()[0], "n-1");
    }

    // The help line must advertise the object `comment.list` actually returns.
    #[tokio::test]
    async fn comment_list_result_matches_documented_shape() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.comment.list('n-1');").await;
        let v = body(&resp);
        let mut keys: Vec<&str> = v
            .as_object()
            .expect("object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, ["threads", "totalComments", "totalThreads"]);
        let line = crate::mcp_server::WORKSPACE_API_DESCRIPTION
            .lines()
            .find(|l| l.trim_start().starts_with("ws.comment.list("))
            .expect("comment.list help line");
        assert!(
            line.contains("→ { threads, totalThreads, totalComments }"),
            "{line}"
        );
    }

    #[tokio::test]
    async fn comment_get_thread_requires_id() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.comment.getThread('n-1', {});").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("Either threadId or commentId"));
    }

    #[tokio::test]
    async fn comment_respond_happy_path() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.comment.respond('n-1', { threadId: 't-1', comment: 'ok' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(
            api.comment_respond_calls.lock().unwrap()[0].1.as_deref(),
            Some("t-1")
        );
    }

    #[tokio::test]
    async fn comment_delete_forwards_ids() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.comment.delete('n-1', 'c-1');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(
            api.comment_delete_calls.lock().unwrap()[0],
            ("n-1".to_string(), "c-1".to_string())
        );
    }

    // ================================================================
    // primitive.*
    // ================================================================

    #[tokio::test]
    async fn primitive_add_reference_happy_path() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.primitive.addReference('n-1', 'src/foo.rs#L1-2', 'a range');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert!(api.primitive_calls.lock().unwrap()[0].starts_with("reference:"));
    }

    #[tokio::test]
    async fn primitive_add_cli_forwards_working_directory() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.primitive.addCli('n-1', 'ls', 'listing', '/tmp');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert!(api.primitive_calls.lock().unwrap()[0].starts_with("cli:"));
    }

    #[tokio::test]
    async fn primitive_add_patch_missing_description_errors() {
        let (srv, _api) = server();
        let resp = call(
            &srv,
            "return await ws.primitive.addPatch('n-1', 'src/foo.rs', 'diff');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("description is required"));
    }

    #[tokio::test]
    async fn primitive_add_agent_action_happy_path() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.primitive.addAgentAction('n-1', 'agent-1', 'do it', 'why');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert!(api.primitive_calls.lock().unwrap()[0].starts_with("agent_action:"));
    }

    // ================================================================
    // Batching — one `workspace_api` call, multiple concurrent host frames.
    // ================================================================

    #[tokio::test]
    async fn promise_all_batches_multiple_bindings_in_one_invocation() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            r"
            const [a, b, c] = await Promise.all([
                ws.note.list(),
                ws.note.listTasks('n-1'),
                ws.task.getMyTask('task-1'),
            ]);
            return { listLen: a.length, taskRows: b.length, taskTitle: c.title };
            ",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["listLen"], json!(2));
        assert_eq!(v["taskRows"], json!(1));
        assert_eq!(v["taskTitle"], json!("task title"));
        assert_eq!(*api.list_notes_calls.lock().unwrap(), 1);
        assert_eq!(api.list_note_tasks_calls.lock().unwrap().len(), 1);
        assert_eq!(api.get_my_task_calls.lock().unwrap().len(), 1);
    }
}

/// WSAPI-6 per-namespace bindings: `ws.pr.*`, `ws.crossWorkspace.*`,
/// `ws.browser.*`. Each namespace round-trips a `workspace_api` request
/// against a fake [`WorkspaceApi`] that mocks the trait methods the
/// bindings touch. For `ws.browser.exec` the fake stands in for the FE-served
/// reverse channel — it records the forwarded envelope and returns the
/// pre-shaped `Value` the transport layer would echo back.
#[cfg(test)]
mod wsapi6_bindings_tests {
    use std::sync::{Arc, Mutex};

    use intent_core::{AgentId, BoxFuture, NoteId, Result, WorkspaceApi, WorkspaceId};
    use serde_json::{json, Value};

    use crate::WorkspaceMcpServer;

    type PrSnapshotCall = (u64, Option<String>);
    type CrossReadCall = (String, String);
    type BrowserExecCall = (Vec<Value>, Option<String>, Option<String>);

    #[derive(Default)]
    struct FakeApi {
        pr_snapshot_calls: Mutex<Vec<PrSnapshotCall>>,
        cross_list_siblings_calls: Mutex<u32>,
        cross_list_siblings_include_retired: Mutex<Vec<bool>>,
        cross_read_note_calls: Mutex<Vec<CrossReadCall>>,
        cross_read_note_windows: Mutex<Vec<intent_core::note_read_bounds::LineWindow>>,
        cross_list_notes_calls: Mutex<Vec<String>>,
        browser_exec_calls: Mutex<Vec<BrowserExecCall>>,
        /// When set, `browser_exec` shapes this raw FE envelope through the
        /// real `intent_services::browser_ops::shape_agent_result` — the same
        /// seam the production `Services::browser_exec` uses — so the JS
        /// dispatch tests exercise real shaping instead of canned replies.
        browser_exec_fe_envelope: Mutex<Option<Value>>,
        /// When set, `browser_exec` fails with this internal error.
        browser_exec_error: Mutex<Option<String>>,
        browser_clients_calls: Mutex<Vec<(String, Option<String>)>>,
    }

    impl WorkspaceApi for FakeApi {
        // Pin the `workspaceApi.*` output knobs to the legacy behavior (plain
        // pretty JSON, no size limit) so this fixture keeps asserting raw JSON
        // bodies; the TOON/limit paths are covered by
        // `workspace_api_output_limit_tests`.
        fn settings_get(&self, path: String) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                let value = match path.as_str() {
                    "workspaceApi.toonOutput" => json!(false),
                    "workspaceApi.maxOutputChars" => json!(0),
                    _ => Value::Null,
                };
                Ok(json!({ "path": path, "value": value }))
            })
        }

        fn pr_state(
            &self,
            _ws: WorkspaceId,
            pr_number: u64,
            repo: Option<String>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.pr_snapshot_calls
                .lock()
                .unwrap()
                .push((pr_number, repo.clone()));
            Box::pin(async move {
                Ok(json!({
                    "repo": repo.unwrap_or_else(|| "o/r".to_string()),
                    "prNumber": pr_number,
                    "state": "open",
                    "isMerged": false,
                    "mergeBlockedReason": null,
                    "checks": { "total": 0, "passed": 0, "failed": 0, "pending": 0, "failedNames": [] },
                    "reviews": { "decision": "review_required", "approvals": 0, "changesRequested": 0 },
                    "comments": { "conversationCount": 0, "reviewCommentCount": 0, "unresolvedThreadCount": 0, "totalCount": 0 },
                }))
            })
        }

        fn cross_workspace_list_siblings(
            &self,
            _ws: WorkspaceId,
            include_retired: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            *self.cross_list_siblings_calls.lock().unwrap() += 1;
            self.cross_list_siblings_include_retired
                .lock()
                .unwrap()
                .push(include_retired);
            Box::pin(async {
                Ok(json!([
                    { "id": "sibling-1", "title": "Sib One", "branch": "b/1", "status": "active" },
                ]))
            })
        }

        fn cross_workspace_read_note(
            &self,
            _ws: WorkspaceId,
            target: WorkspaceId,
            note_id: NoteId,
            window: intent_core::note_read_bounds::LineWindow,
            bounded_default: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            assert!(bounded_default, "agents get bounded defaults");
            self.cross_read_note_windows.lock().unwrap().push(window);
            self.cross_read_note_calls
                .lock()
                .unwrap()
                .push((target.as_str().to_string(), note_id.as_str().to_string()));
            Box::pin(async move {
                Ok(json!({
                    "id": note_id.as_str(),
                    "title": "cross-title",
                    "content": "hello\nworld",
                    "numberedContent": "   1 | hello\n   2 | world",
                    "sourceWorkspaceId": target.as_str(),
                    "sourceWorkspaceTitle": "Sib One",
                    "branch": "b/1",
                    "lineCount": 2,
                }))
            })
        }

        fn cross_workspace_list_notes(
            &self,
            _ws: WorkspaceId,
            target: WorkspaceId,
        ) -> BoxFuture<'_, Result<Value>> {
            self.cross_list_notes_calls
                .lock()
                .unwrap()
                .push(target.as_str().to_string());
            Box::pin(async {
                Ok(json!([
                    { "id": "n-1", "title": "t1", "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z" },
                ]))
            })
        }

        fn browser_exec(
            &self,
            _ws: WorkspaceId,
            actions: Vec<Value>,
            tab_id: Option<String>,
            agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.browser_exec_calls.lock().unwrap().push((
                actions.clone(),
                tab_id,
                agent_id.map(|a| a.as_str().to_string()),
            ));
            let fe_envelope = self.browser_exec_fe_envelope.lock().unwrap().clone();
            let exec_error = self.browser_exec_error.lock().unwrap().clone();
            if let Some(error) = exec_error {
                return Box::pin(async move { Err(intent_core::Error::Internal(error)) });
            }
            // Reference parity: a single-action batch yields the sole action's
            // envelope; multi-action yields `{ results: [...] }`. The fake
            // stands in for what the reverse channel would have returned.
            Box::pin(async move {
                if let Some(envelope) = fe_envelope {
                    return intent_services::browser_ops::shape_agent_result(
                        &envelope,
                        actions.len(),
                    )
                    .map_err(|e| intent_core::Error::Internal(e.message));
                }
                if actions.len() == 1 {
                    Ok(json!({
                        "action": "listTabs",
                        "success": true,
                        "result": { "tabs": [] }
                    }))
                } else {
                    Ok(json!({
                        "results": actions
                            .iter()
                            .map(|a| json!({
                                "action": a.get("action").cloned().unwrap_or(Value::Null),
                                "success": true,
                                "result": {}
                            }))
                            .collect::<Vec<_>>()
                    }))
                }
            })
        }

        fn browser_clients(
            &self,
            ws: WorkspaceId,
            agent_id: Option<AgentId>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.browser_clients_calls.lock().unwrap().push((
                ws.as_str().to_string(),
                agent_id.map(|a| a.as_str().to_string()),
            ));
            Box::pin(async {
                Ok(json!({
                    "clients": [{
                        "clientId": "desktop-a",
                        "name": "Desktop A",
                        "canHostBrowser": true,
                        "connections": [{
                            "connectionId": 4,
                            "transport": "wss",
                            "connectedAt": "2026-10-27T09:00:00Z",
                            "canHostBrowser": true,
                        }],
                    }],
                    "unpinned": { "clientId": "desktop-a", "name": "Desktop A", "connectionId": 4 },
                    "workspace": {
                        "clientId": "desktop-a", "name": "Desktop A", "connectionId": 4,
                        "source": "default",
                    },
                }))
            })
        }
    }

    fn server() -> (WorkspaceMcpServer, Arc<FakeApi>) {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        (srv, api)
    }

    fn server_with_caller(agent_id: &str) -> (WorkspaceMcpServer, Arc<FakeApi>) {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_caller_agent_id(Some(AgentId::from_string(agent_id)));
        (srv, api)
    }

    async fn call(srv: &WorkspaceMcpServer, code: &str) -> Value {
        srv.handle_message(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {
                "name": "workspace_api",
                "arguments": { "code": code, "summary": "wsapi6 unit test" }
            }
        }))
        .await
        .expect("tools/call must produce a response")
    }

    fn body(resp: &Value) -> Value {
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        serde_json::from_str(text).expect("workspace_api body must be JSON")
    }

    fn text(resp: &Value) -> String {
        resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string()
    }

    // ================================================================
    // crossWorkspace.*
    // ================================================================

    #[tokio::test]
    async fn cross_workspace_list_siblings_returns_sibling_array() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.crossWorkspace.listSiblings();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert!(v.is_array());
        assert_eq!(v[0]["id"], json!("sibling-1"));
        assert_eq!(*api.cross_list_siblings_calls.lock().unwrap(), 1);
    }

    /// Each sibling row carries a ready-made workspace link so agents can
    /// reference the workspace by a clickable title instead of its bare ID.
    #[tokio::test]
    async fn cross_workspace_list_siblings_rows_carry_workspace_links() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.crossWorkspace.listSiblings();").await;
        let v = body(&resp);
        assert_eq!(v[0]["link"], json!("intent://local/workspace/sibling-1"));
        assert_eq!(
            v[0]["markdownLink"],
            json!("[Sib One](intent://local/workspace/sibling-1)")
        );
    }

    /// `includeRetired` is strictly boolean: omission and explicit `false`
    /// list live siblings, `true` opts in, and any other value (`"true"`,
    /// `null`, a number, an object) is an invalid-params error that never
    /// reaches the service.
    #[tokio::test]
    async fn cross_workspace_list_siblings_rejects_a_non_boolean_include_retired() {
        let (srv, api) = server();
        for (arg, want) in [
            ("", false),
            ("{ includeRetired: false }", false),
            ("{ includeRetired: true }", true),
        ] {
            let resp = call(
                &srv,
                &format!("return await ws.crossWorkspace.listSiblings({arg});"),
            )
            .await;
            assert_eq!(resp["result"]["isError"], json!(false), "{arg}: {resp}");
            assert_eq!(
                api.cross_list_siblings_include_retired
                    .lock()
                    .unwrap()
                    .last(),
                Some(&want),
                "{arg}"
            );
        }
        for bad in ["'true'", "null", "1", "{}"] {
            let resp = call(
                &srv,
                &format!(
                    "return await ws.crossWorkspace.listSiblings({{ includeRetired: {bad} }});"
                ),
            )
            .await;
            let text = resp.to_string();
            assert_eq!(resp["result"]["isError"], json!(true), "{bad}: {text}");
            assert!(
                text.contains("includeRetired must be a boolean")
                    || text.contains("`includeRetired` must be a boolean"),
                "{bad}: {text}"
            );
        }
        assert_eq!(
            *api.cross_list_siblings_calls.lock().unwrap(),
            3,
            "bad values never reach the api"
        );
    }

    #[tokio::test]
    async fn cross_workspace_read_note_forwards_target_and_note_ids() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.crossWorkspace.readNote('sibling-1', 'n-1');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["id"], json!("n-1"));
        assert_eq!(v["sourceWorkspaceId"], json!("sibling-1"));
        assert_eq!(v["lineCount"], json!(2));
        assert_eq!(
            *api.cross_read_note_calls.lock().unwrap(),
            vec![("sibling-1".to_string(), "n-1".to_string())]
        );
    }

    #[tokio::test]
    async fn cross_workspace_read_note_forwards_line_window() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.crossWorkspace.readNote('sibling-1', 'n-1', { startLine: 4, maxLines: 9, startOffset: 12 });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let resp = call(
            &srv,
            "return await ws.crossWorkspace.readNote('sibling-1', 'n-1');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let windows = api.cross_read_note_windows.lock().unwrap().clone();
        assert_eq!(
            windows,
            vec![
                intent_core::note_read_bounds::LineWindow {
                    start_line: Some(4),
                    max_lines: Some(9),
                    start_offset: Some(12),
                },
                intent_core::note_read_bounds::LineWindow::default(),
            ]
        );
        let resp = call(
            &srv,
            "return await ws.crossWorkspace.readNote('sibling-1', 'n-1', { startLine: 0 });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("startLine must be a positive integer"));
    }

    #[tokio::test]
    async fn cross_workspace_read_note_missing_note_id_errors() {
        let (srv, _api) = server();
        // Reference parity: both fields required, single error string.
        let resp = call(
            &srv,
            "return await ws.crossWorkspace.readNote('sib', null);",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("Both workspaceId and noteId are required"));
    }

    #[tokio::test]
    async fn cross_workspace_list_notes_forwards_target_workspace_id() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.crossWorkspace.listNotes('sibling-1');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert!(v.is_array());
        assert_eq!(v[0]["id"], json!("n-1"));
        assert_eq!(v[0]["link"], json!("intent://local/sibling-1/note/n-1"));
        assert!(v[0]["markdownLink"]
            .as_str()
            .unwrap()
            .ends_with("](intent://local/sibling-1/note/n-1)"));
        assert_eq!(
            *api.cross_list_notes_calls.lock().unwrap(),
            vec!["sibling-1".to_string()]
        );
    }

    // ================================================================
    // pr.*
    // ================================================================

    #[tokio::test]
    async fn pr_snapshot_forwards_pr_number_and_returns_shape() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.pr.snapshot(42);").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["repo"], json!("o/r"));
        assert_eq!(v["prNumber"], json!(42));
        assert_eq!(v["isMerged"], json!(false));
        assert_eq!(v["mergeBlockedReason"], json!(null));
        assert_eq!(*api.pr_snapshot_calls.lock().unwrap(), vec![(42u64, None)]);
    }

    #[tokio::test]
    async fn pr_snapshot_forwards_cross_repo_arg_and_echoes_repo() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.pr.snapshot(7, { repo: 'acme/widgets' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["repo"], json!("acme/widgets"));
        assert_eq!(v["prNumber"], json!(7));
        assert_eq!(
            *api.pr_snapshot_calls.lock().unwrap(),
            vec![(7u64, Some("acme/widgets".to_string()))]
        );
    }

    #[tokio::test]
    async fn pr_snapshot_rejects_non_string_repo() {
        // A present-but-non-string `repo` fails fast instead of silently
        // falling back to the workspace repo.
        let (srv, api) = server();
        for code in [
            "return await ws.pr.snapshot(7, { repo: 123 });",
            "return await ws.pr.snapshot(7, { repo: { owner: 'a', name: 'b' } });",
        ] {
            let resp = call(&srv, code).await;
            assert_eq!(resp["result"]["isError"], json!(true), "code: {code}");
            assert!(text(&resp).contains("repo must be an \"owner/name\" string"));
        }
        assert!(api.pr_snapshot_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn pr_snapshot_requires_numeric_pr_number() {
        // Missing, non-positive, and non-numeric prNumber all surface the
        // same validation error before the trait method is called.
        let (srv, api) = server();
        for code in [
            "return await ws.pr.snapshot();",
            "return await ws.pr.snapshot(0);",
            "return await ws.pr.snapshot(-1);",
            "return await ws.pr.snapshot('abc');",
        ] {
            let resp = call(&srv, code).await;
            assert_eq!(resp["result"]["isError"], json!(true), "code: {code}");
            assert!(
                text(&resp).contains("prNumber is required and must be a number"),
                "code: {code}"
            );
        }
        assert!(api.pr_snapshot_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn pr_removed_methods_error_as_unknown() {
        // The non-snapshot `ws.pr.*` surface was removed in favor of the `gh`
        // CLI; raw `host({...})` frames for the old methods must fail with the
        // standard unknown-binding error, not a validation or trait error.
        let (srv, _api) = server();
        for method in [
            "status",
            "merge",
            "updateBranch",
            "listReviewComments",
            "replyToReviewComment",
            "resolveThread",
            "listComments",
            "postComment",
        ] {
            let code = format!("return await host({{ method: 'pr.{method}', args: {{}} }});");
            let resp = call(&srv, &code).await;
            assert_eq!(resp["result"]["isError"], json!(true), "pr.{method}");
            assert!(
                text(&resp).contains(&format!("unknown method `pr.{method}`")),
                "pr.{method} must surface the unknown-binding error"
            );
        }
    }

    // ================================================================
    // browser.*
    // ================================================================

    #[tokio::test]
    async fn browser_exec_forwards_actions_and_shapes_single_result() {
        let (srv, api) = server_with_caller("agent-77");
        let resp = call(
            &srv,
            r"return await ws.browser.exec([{ action: 'listTabs' }], 'tab-1');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        // Reference parity for a 1-action batch: single envelope, not wrapped.
        assert_eq!(v["action"], json!("listTabs"));
        assert_eq!(v["success"], json!(true));

        let calls = api.browser_exec_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let (actions, tab_id, agent_id) = &calls[0];
        assert_eq!(actions.len(), 1);
        assert_eq!(actions[0]["action"], json!("listTabs"));
        assert_eq!(tab_id.as_deref(), Some("tab-1"));
        // caller_agent_id is threaded through for FE-side attribution.
        assert_eq!(agent_id.as_deref(), Some("agent-77"));
    }

    #[tokio::test]
    async fn browser_exec_multi_action_batch_returns_results_array() {
        let (srv, _api) = server();
        let resp = call(
            &srv,
            r"return await ws.browser.exec([
                { action: 'listTabs' },
                { action: 'screenshot' }
            ]);",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        // Multi-action batch → { results: [...] } passthrough from the fake
        // reverse channel; matches transport `shape_result` behaviour.
        assert_eq!(v["results"].as_array().unwrap().len(), 2);
    }

    // Regression (monorepo#3042): structured per-action ownership errors
    // (not-owner / already-claimed) must reach the JS caller as data —
    // `errorCode` / `ownerAgentId` readable from the returned object — not
    // flattened into a thrown prose error.
    #[tokio::test]
    async fn browser_exec_single_action_ownership_failure_is_structured_in_js() {
        let (srv, api) = server();
        *api.browser_exec_fe_envelope.lock().unwrap() = Some(json!({
            "success": false,
            "error": "Tab tab-9 is not owned by you",
            "results": [{
                "action": "resizeTab",
                "success": false,
                "errorCode": "not-owner",
                "ownerAgentId": null,
                "error": "Tab tab-9 is not owned by you (owner: none). Claim it with claimTab first."
            }],
        }));
        let resp = call(
            &srv,
            r"
            const r = await ws.browser.exec([{ action: 'resizeTab', tabId: 'tab-9', width: 375 }]);
            return { code: r.errorCode, owner: r.ownerAgentId, ok: r.success };
            ",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["code"], json!("not-owner"));
        assert_eq!(v["owner"], json!(Value::Null));
        assert_eq!(v["ok"], json!(false));
    }

    #[tokio::test]
    async fn browser_exec_multi_action_partial_failure_is_structured_in_js() {
        let (srv, api) = server();
        *api.browser_exec_fe_envelope.lock().unwrap() = Some(json!({
            "success": false,
            "error": "1 of 2 actions failed",
            "results": [
                { "action": "listTabs", "success": true, "result": [] },
                {
                    "action": "claimTab",
                    "success": false,
                    "errorCode": "already-claimed",
                    "ownerAgentId": "agent-42",
                    "error": "Tab tab-3 is owned by agent agent-42"
                }
            ],
        }));
        let resp = call(
            &srv,
            r"
            const r = await ws.browser.exec([
                { action: 'listTabs' },
                { action: 'claimTab', tabId: 'tab-3', width: 1280 }
            ]);
            const failed = r.results.find(x => !x.success);
            return { ok: r.success, code: failed.errorCode, owner: failed.ownerAgentId };
            ",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(false));
        assert_eq!(v["code"], json!("already-claimed"));
        assert_eq!(v["owner"], json!("agent-42"));
    }

    // The FE aborts a batch on the first failing action, so the reply's
    // partial `results` can be shorter than the request. A multi-action JS
    // caller must still receive the `{ success, results, error }` envelope
    // (never a bare action envelope), so `r.results.find(...)` always works.
    #[tokio::test]
    async fn browser_exec_multi_action_first_failure_keeps_envelope_in_js() {
        let (srv, api) = server();
        *api.browser_exec_fe_envelope.lock().unwrap() = Some(json!({
            "success": false,
            "error": "Tab tab-9 is not owned by you",
            "results": [{
                "action": "resizeTab",
                "success": false,
                "errorCode": "not-owner",
                "ownerAgentId": "agent-7",
                "error": "Tab tab-9 is owned by agent agent-7"
            }],
        }));
        let resp = call(
            &srv,
            r"
            const r = await ws.browser.exec([
                { action: 'resizeTab', tabId: 'tab-9', width: 375 },
                { action: 'screenshot' },
                { action: 'listTabs' }
            ]);
            const failed = r.results.find(x => !x.success);
            return { ok: r.success, count: r.results.length, code: failed.errorCode, owner: failed.ownerAgentId };
            ",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(false));
        assert_eq!(v["count"], json!(1));
        assert_eq!(v["code"], json!("not-owner"));
        assert_eq!(v["owner"], json!("agent-7"));
    }

    #[tokio::test]
    async fn browser_exec_failure_without_results_still_throws_in_js() {
        let (srv, api) = server();
        *api.browser_exec_fe_envelope.lock().unwrap() = Some(json!({
            "success": false,
            "error": "CDP not attached",
        }));
        let resp = call(
            &srv,
            "return await ws.browser.exec([{ action: 'listTabs' }]);",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("CDP not attached"));
    }

    #[tokio::test]
    async fn browser_exec_missing_actions_errors_without_calling_trait() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.browser.exec();").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("actions parameter is required"));
        assert!(api.browser_exec_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn browser_exec_empty_actions_errors_without_calling_trait() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.browser.exec([]);").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("actions array cannot be empty"));
        assert!(api.browser_exec_calls.lock().unwrap().is_empty());
    }

    // `ws.browser.listTabs(scope?)` (REV-2 Model 5): a one-action `listTabs`
    // batch through the seam, with the caller attributed and the envelope
    // unwrapped to the bare tab array.
    #[tokio::test]
    async fn browser_list_tabs_unwraps_the_registry_envelope() {
        let (srv, api) = server_with_caller("agent-77");
        *api.browser_exec_fe_envelope.lock().unwrap() = Some(json!({
            "success": true,
            "results": [{
                "action": "listTabs",
                "success": true,
                "result": [
                    { "tabId": "t-1", "ownerAgentId": null, "hostClientId": "desktop-a", "hostConnected": true },
                    { "tabId": "t-2", "ownerAgentId": "agent-77", "hostClientId": "desktop-b", "hostConnected": false }
                ]
            }]
        }));
        let resp = call(&srv, "return await ws.browser.listTabs('mine');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        let tabs = v.as_array().expect("bare tab array");
        assert_eq!(tabs.len(), 2);
        assert_eq!(tabs[1]["tabId"], json!("t-2"));
        assert_eq!(tabs[1]["hostClientId"], json!("desktop-b"));

        let calls = api.browser_exec_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let (actions, tab_id, agent_id) = &calls[0];
        assert_eq!(
            actions,
            &vec![json!({ "action": "listTabs", "scope": "mine" })]
        );
        assert_eq!(tab_id.as_deref(), None);
        assert_eq!(agent_id.as_deref(), Some("agent-77"));
    }

    #[tokio::test]
    async fn browser_list_tabs_omits_scope_when_not_given() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.browser.listTabs();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.browser_exec_calls.lock().unwrap();
        assert_eq!(calls[0].0, vec![json!({ "action": "listTabs" })]);
        assert_eq!(calls[0].2, None);
    }

    #[tokio::test]
    async fn browser_list_tabs_rejects_non_string_scope_without_calling_trait() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.browser.listTabs(42);").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("scope must be"));
        assert!(api.browser_exec_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn browser_list_tabs_surfaces_the_action_error_as_a_throw() {
        let (srv, api) = server();
        *api.browser_exec_fe_envelope.lock().unwrap() = Some(json!({
            "success": false,
            "error": "listTabs scope \"mine\" requires an agent caller",
            "results": [{
                "action": "listTabs",
                "success": false,
                "error": "listTabs scope \"mine\" requires an agent caller"
            }]
        }));
        let resp = call(&srv, "return await ws.browser.listTabs('mine');").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("requires an agent caller"));
    }

    #[tokio::test]
    async fn browser_docs_returns_topic_text_verbatim() {
        let (srv, _api) = server();
        for topic in ["overview", "capture", "examples"] {
            let resp = call(&srv, &format!("return await ws.browser.docs('{topic}');")).await;
            assert_eq!(
                resp["result"]["isError"],
                json!(false),
                "topic {topic} should succeed"
            );
            let v = body(&resp);
            let doc = v.as_str().expect("docs return string");
            assert!(!doc.is_empty(), "topic {topic} should return non-empty");
            // First line is the topic heading (`# Browser ...`).
            assert!(doc.starts_with("# Browser"), "topic {topic}: {doc:.40}");
        }
    }

    // `ws.browser.clients()`: the services snapshot passes through unchanged,
    // scoped to the server's workspace, with no browser.exec dispatch.
    #[tokio::test]
    async fn browser_clients_returns_the_services_snapshot() {
        let (srv, api) = server_with_caller("agent-77");
        let resp = call(&srv, "return await ws.browser.clients();").await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        let v = body(&resp);
        assert_eq!(v["clients"][0]["connections"][0]["connectionId"], json!(4));
        assert_eq!(v["unpinned"]["connectionId"], json!(4));
        assert_eq!(v["workspace"]["source"], json!("default"));
        assert_eq!(
            *api.browser_clients_calls.lock().unwrap(),
            vec![("amber-forest".to_string(), Some("agent-77".to_string()))]
        );
        assert!(api.browser_exec_calls.lock().unwrap().is_empty());
    }

    // A timed-out `browser.exec` points to `ws.browser.clients()`; other
    // failures are left as they were.
    #[tokio::test]
    async fn browser_exec_timeout_points_to_browser_clients() {
        let (srv, api) = server();
        *api.browser_exec_error.lock().unwrap() = Some(
            "browser.exec: reverse request timed out: browser.exec: browser client \
             \"Desktop A\" (desktop-a) on connection 4 over wss, connected \
             2026-10-27T09:00:00Z did not accept or answer the request within 30s"
                .to_string(),
        );
        let resp = call(
            &srv,
            "return await ws.browser.exec([{ action: 'screenshot' }]);",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let message = text(&resp);
        assert!(message.contains("on connection 4 over wss"), "{message}");
        assert!(
            message.contains("Call ws.browser.clients() to see this client's live connections"),
            "{message}"
        );

        // An error the client itself returned (no daemon deadline suffix)
        // gets no hint, even though its text says "timed out".
        *api.browser_exec_error.lock().unwrap() =
            Some("browser.exec: reverse request timed out: browser.exec".to_string());
        let resp = call(
            &srv,
            "return await ws.browser.exec([{ action: 'screenshot' }]);",
        )
        .await;
        let message = text(&resp);
        assert!(message.contains("timed out"), "{message}");
        assert!(!message.contains("ws.browser.clients()"), "{message}");

        *api.browser_exec_error.lock().unwrap() =
            Some("browser.exec: no client connected".to_string());
        let resp = call(
            &srv,
            "return await ws.browser.exec([{ action: 'screenshot' }]);",
        )
        .await;
        let message = text(&resp);
        assert!(message.contains("no client connected"), "{message}");
        assert!(!message.contains("ws.browser.clients()"), "{message}");
    }

    #[tokio::test]
    async fn browser_docs_overview_explains_timeouts_and_clients() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.browser.docs('overview');").await;
        let v = body(&resp);
        let doc = v.as_str().expect("docs return string");
        assert!(doc.contains("## Troubleshooting Timeouts"));
        assert!(doc.contains("ws.browser.clients()"));
        assert!(doc.contains("reverse request timed out"));
    }

    #[tokio::test]
    async fn browser_docs_overview_states_full_frame_rate_during_agent_use() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.browser.docs('overview');").await;
        let v = body(&resp);
        let doc = v.as_str().expect("docs return string");
        assert!(doc.contains("**Frame rate during agent use.**"));
        assert!(doc.contains("draws at full\nframe rate"));
        assert!(doc.contains("30 s\nafter your last action"));
        // The idle rate is uneven (1-57 fps measured), not a fixed 1 fps.
        assert!(doc.contains("throttled,\nuneven rate"));
        assert!(!doc.contains("about 1 frame per second"));
    }

    #[tokio::test]
    async fn browser_docs_rejects_unknown_topic() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.browser.docs('bogus');").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("Unknown topic"));
        assert!(text(&resp).contains("overview, capture, examples"));
    }
}
/// WSAPI-4 per-namespace bindings: `ws.agent.*` and `ws.event.*`. Each
/// namespace is exercised through the real JS engine — the tool call
/// round-trips a `workspace_api` request against a fake [`WorkspaceApi`]
/// that only stubs the trait methods the bindings touch. Caller
/// attribution (SUB-1 sender auto-subscribe on `agent.send`) is exercised
/// by wiring the server through `with_caller_agent_id`.
#[cfg(test)]
mod wsapi4_bindings_tests {
    use std::sync::{Arc, Mutex};

    use intent_core::{
        AgentDelegateInput, AgentId, AgentLite, AgentMetadata, AgentStatus, BoxFuture, Error,
        EventQueryParams, EventSubscribeResult, EventUnsubscribeResult, Result,
        TaskGetMyTaskResult, TaskMetadata, TaskStatus, WorkspaceApi, WorkspaceId,
    };
    use serde_json::{json, Value};

    use crate::WorkspaceMcpServer;

    type SendCall = (String, String, Option<String>, Option<Value>);
    type SendToTaskCall = (String, String, Option<String>, Option<Value>);
    type WatchSenderCall = (String, String);
    type SubscribeCall = (Vec<String>, Option<bool>, Option<i64>);
    type DelegateCall = (Option<String>, Option<String>);
    type WakeOrCreateCall = (String, String, Option<String>, Option<Value>);
    type AttentionCall = (String, String, Option<String>);
    type RetireCall = (String, Option<String>, Option<String>);
    /// `(name, specialist_id, parent_agent_id, idempotency_key, extra.metadata,
    /// extra.is_background)`.
    type CreateCall = (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<Value>,
        Option<bool>,
    );

    /// `(caller, target, delete, reason)` of one `agent_end_descendant`.
    type EndDescendantCall = (String, String, bool, Option<String>);
    /// `(caller, target, reason)` of one `agent_retire_child`.
    type RetireChildCall = (String, String, Option<String>);

    #[derive(Default)]
    struct FakeApi {
        agent_list_calls: Mutex<u32>,
        /// `agent_list_scoped` calls, recorded as `(scope wire name,
        /// parentAgentId)` — the `ws.agent.list` subagents / parent
        /// filters must go through the SQL-side scope, not `agent_list`.
        agent_list_scoped_calls: Mutex<Vec<(String, Option<String>)>>,
        agent_get_calls: Mutex<Vec<String>>,
        agent_send_calls: Mutex<Vec<SendCall>>,
        agent_send_to_task_calls: Mutex<Vec<SendToTaskCall>>,
        agent_delegate_calls: Mutex<Vec<DelegateCall>>,
        agent_wake_or_create_calls: Mutex<Vec<WakeOrCreateCall>>,
        agent_subscribe_calls: Mutex<Vec<SubscribeCall>>,
        agent_unsubscribe_calls: Mutex<Vec<String>>,
        event_subscribe_calls: Mutex<Vec<SubscribeCall>>,
        watch_sender_calls: Mutex<Vec<WatchSenderCall>>,
        report_to_parent_calls: Mutex<Vec<Option<String>>>,
        request_attention_calls: Mutex<Vec<AttentionCall>>,
        agent_delete_calls: Mutex<Vec<(String, Option<String>)>>,
        agent_retire_calls: Mutex<Vec<RetireCall>>,
        agent_create_calls: Mutex<Vec<CreateCall>>,
        /// `(method, placement)` of every create / delegate / wakeOrCreate.
        placements: Mutex<Vec<(&'static str, Option<Value>)>>,
        /// What `agent_placement_help` answers.
        placement_help: Mutex<Option<String>>,
        /// What `remote_machines_capability` answers.
        machine_models: Mutex<bool>,
        /// The params of every `agent_machine_models` call.
        machine_models_calls: Mutex<Vec<Value>>,
        /// What `is_plain_folder_workspace` answers.
        plain_folder: Mutex<bool>,
        /// Count of `agent_watch_completion` (create-path auto-subscribe)
        /// calls — `create({ topLevel: true })` must never make one.
        agent_watch_completion_calls: Mutex<u32>,
        /// When set, `agent_list` serves these rows instead of the two
        /// default top-level stubs (topLevel cap-counting tests).
        agent_list_rows: Mutex<Option<Vec<AgentLite>>>,
        /// When set, `settings_get("agents.maxTopLevelAgents")` serves this
        /// value (topLevel cap tests; the real settings layer normalizes
        /// numbers to the float wire shape).
        max_top_level_agents_setting: Mutex<Option<Value>>,
        /// When set, `settings_get("agents.maxDelegationDepth")` serves this
        /// value (delegation-depth cap tests; normalized float wire shape).
        max_delegation_depth_setting: Mutex<Option<Value>>,
        /// Optional `(agent_id, depth)` overrides served by `agent_get` on
        /// `metadata.delegation_depth` (delegation-depth tests).
        agent_depths: Mutex<Vec<(String, i64)>>,
        /// Agent ids `agent_get` serves with `isBackground: true` metadata
        /// (background-caller denial tests for `create({ topLevel: true })`).
        background_agent_ids: Mutex<Vec<String>>,
        /// Agent ids `agent_get` / `agent_list` serve with
        /// `notificationsMuted: true` (MCP scrub tests).
        muted_agent_ids: Mutex<Vec<String>>,
        /// When set, overrides the `event_query` result (MCP scrub tests).
        event_query_result: Mutex<Option<Value>>,
        /// Agent ids `agent_is_retired` reports as retired (same-turn
        /// dispatch-guard tests).
        retired_agent_ids: Mutex<Vec<String>>,
        event_query_calls: Mutex<Vec<EventQueryParams>>,
        /// When set, `agent_get` fails with this error (name-lookup failure path).
        agent_get_error: Mutex<Option<String>>,
        /// Raw `agent.getQueue` entries served by `agent_get_queue`.
        queue_entries: Mutex<Vec<Value>>,
        remove_queued_owned_calls: Mutex<Vec<(String, String, String)>>,
        /// Interleaved order of send/removal calls, for asserting the
        /// send-first replacePending sequence.
        call_order: Mutex<Vec<&'static str>>,
        /// When set, `agent_remove_queued_message_owned` fails with
        /// `Error::NotFound` (replacePending drained-race path).
        remove_queued_error: Mutex<Option<String>>,
        /// When set, `agent_remove_queued_message_owned` fails with
        /// `Error::Internal` (replacePending "error" outcome path).
        remove_queued_internal_error: Mutex<Option<String>>,
        /// When set, `agent_send_message` fails with `Error::Internal`
        /// (lossless replacePending path: a failed send retracts nothing).
        agent_send_error: Mutex<Option<String>>,
        /// When set, `get_my_task` reports this agent as the task's assignee
        /// (sendToTask guard-path tests). Unset → `get_my_task` errors, so
        /// the guard falls through as on a resolution failure.
        task_assignee: Mutex<Option<String>>,
        /// Agents `agent_is_busy` / `agent_is_steerable` report (agent steer
        /// default-priority tests).
        busy_agents: Mutex<Vec<String>>,
        steerable_agents: Mutex<Vec<String>>,
        /// When set, the next `priority: "steer"` send fails with
        /// `SteerUnsupported` (the steerable-then-stopped race).
        steer_unsupported_once: Mutex<bool>,
        /// When set, overrides the `agent_send_message` result (delivery-shape tests).
        agent_send_result: Mutex<Option<Value>>,
        /// When set, overrides the `agent_send_to_task` result (delivery-shape tests).
        agent_send_to_task_result: Mutex<Option<Value>>,
        /// When set, `agent_send_message` / `agent_send_to_task` await this
        /// lock BEFORE recording the call — stands in for the daemon-side
        /// enqueue outliving the eval budget (intent-hq/intent#5387).
        agent_send_hold: Mutex<Option<Arc<tokio::sync::Mutex<()>>>>,
        /// When set, `agent_get_queue` awaits this lock — stands in for the
        /// single-pending-message guard's store read stalling ahead of the
        /// enqueue (intent-hq/intent#5387).
        agent_get_queue_hold: Mutex<Option<Arc<tokio::sync::Mutex<()>>>>,
        /// When set, `agent_is_retired` awaits this lock — stands in for the
        /// retired-caller store read stalling ahead of the enqueue
        /// (intent-hq/intent#5387).
        agent_is_retired_hold: Mutex<Option<Arc<tokio::sync::Mutex<()>>>>,
        /// Signalled once per recorded `agent_send_message` call, so a test
        /// can await a send that lands after the binding already returned.
        agent_send_landed: tokio::sync::Notify,
        /// The `message_id` each `agent_send_message` call carried, recorded
        /// synchronously (before any hold) so a timed-out send's id is
        /// observable.
        agent_send_message_ids: Mutex<Vec<Option<String>>>,
        /// Agent ids `agent_get` serves as running on an E2B sandbox.
        e2b_agent_ids: Mutex<Vec<String>>,
        /// `(agent id, placement)` pairs `agent_get` serves as placed but
        /// not yet bound to a machine (no node id).
        unbound_placed_agents: Mutex<Vec<(String, Value)>>,
        /// `(caller, target, delete, reason)` of every `agent_end_descendant`.
        end_descendant_calls: Mutex<Vec<EndDescendantCall>>,
        /// `(caller, target, reason)` of every `agent_retire_child`.
        retire_child_calls: Mutex<Vec<RetireChildCall>>,
    }

    fn stub_agent(id: &str, ws: &WorkspaceId) -> AgentLite {
        AgentLite {
            digest_truncated: false,
            last_agent_response_truncated: false,
            last_user_message_truncated: false,
            harness_version: intent_core::CURRENT_HARNESS_VERSION.to_string(),
            harness_features: None,
            node_id: None,
            lease_id: None,
            node_name: None,
            placement: None,
            effective_isolation: None,
            placement_error: None,
            cloud_start: None,
            submodules: None,
            setup: None,
            id: AgentId::from(id),
            workspace_id: ws.clone(),
            parent_agent_id: None,
            backend_session_id: None,
            acp_session_id: None,
            name: format!("agent-{id}"),
            name_explicitly_set: false,
            model: None,
            reasoning_effort: None,
            effort_levels: None,
            provider: None,
            status: AgentStatus::Idle,
            is_active: false,
            is_streaming: false,
            is_processing: false,
            is_responding: false,
            is_waiting_on_tool: false,
            is_waiting_for_other_agents: false,
            waiting_for_agent_ids: vec![],
            waiting_on_hooks: vec![],
            waiting_on_pr_monitors: vec![],
            waiting_on_script_monitors: vec![],
            turn_in_flight: false,
            steerable: false,
            last_stream_activity_at: None,
            context_usage: None,
            compactable: false,
            stats: None,
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: "2026-01-01T00:00:00Z".to_string(),
            last_activity: None,
            message_count: 0,
            digest: None,
            last_agent_response: None,
            last_user_message: None,
            last_message_role: None,
            last_message_id: None,
            last_tool_use: None,
            context_references: None,
            file_blocks: None,
            stop_reason: None,
            stop_reason_timestamp: None,
            stop_reason_error_code: None,
            stop_reason_provider_id: None,
            session_corrupted: false,
            pending_delete_at: None,
            using_earlier_profile_settings: false,
            provider_replacement_required: None,
            retired_at: None,
            notifications_muted: false,
            pinned: false,
            effective_permission_policy: None,
            permission_policy: None,
            auto_approve_proposed_workspaces: false,
            goal: None,
            goal_set_by: None,
            metadata: AgentMetadata {
                attention_request_reason_truncated: false,
                completion_report_truncated: false,
                is_background: false,
                specialist: None,
                created_by_agent_id: None,
                task_note_id: None,
                completion_report: None,
                completion_report_timestamp: None,
                attention_request_kind: None,
                attention_request_reason: None,
                attention_request_timestamp: None,
                delegation_depth: None,
                dismissed_questions_message_id: None,
                pending_questions_message_id: None,
                pending_proposals: Vec::new(),
                proposal_resolutions: serde_json::Map::new(),
                proposal_created_workspaces: serde_json::Map::new(),
                secret_request_resolutions: serde_json::Map::new(),
                last_seen_message_id: None,
                is_initial_agent: None,
                sponsor_agent_id: None,
                chief_prompt_version: None,
            },
        }
    }

    impl WorkspaceApi for FakeApi {
        fn agent_is_busy(&self, agent_id: AgentId) -> bool {
            self.busy_agents
                .lock()
                .unwrap()
                .iter()
                .any(|a| a == agent_id.as_str())
        }

        fn agent_is_steerable(&self, agent_id: AgentId) -> bool {
            self.steerable_agents
                .lock()
                .unwrap()
                .iter()
                .any(|a| a == agent_id.as_str())
        }

        // Pin the `workspaceApi.*` output knobs to the legacy behavior (plain
        // pretty JSON, no size limit) so this fixture keeps asserting raw JSON
        // bodies; the TOON/limit paths are covered by
        // `workspace_api_output_limit_tests`.
        fn settings_get(&self, path: String) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                let value = match path.as_str() {
                    "workspaceApi.toonOutput" => json!(false),
                    "workspaceApi.maxOutputChars" => json!(0),
                    "agents.maxTopLevelAgents" => self
                        .max_top_level_agents_setting
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap_or(Value::Null),
                    "agents.maxDelegationDepth" => self
                        .max_delegation_depth_setting
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap_or(Value::Null),
                    _ => Value::Null,
                };
                Ok(json!({ "path": path, "value": value }))
            })
        }

        fn agent_list(&self, ws: WorkspaceId) -> BoxFuture<'_, Result<Vec<AgentLite>>> {
            *self.agent_list_calls.lock().unwrap() += 1;
            let rows = self.agent_list_rows.lock().unwrap().clone();
            let muted = self.muted_agent_ids.lock().unwrap().clone();
            Box::pin(async move {
                let mut rows =
                    rows.unwrap_or_else(|| vec![stub_agent("a-1", &ws), stub_agent("a-2", &ws)]);
                for row in &mut rows {
                    row.notifications_muted = muted.contains(&row.id.as_str().to_string());
                }
                Ok(rows)
            })
        }

        /// The seeded rows narrowed by the scope's SQL predicate (the store
        /// does this in SQL; the fake mirrors it in memory).
        fn agent_list_scoped(
            &self,
            ws: WorkspaceId,
            scope: intent_core::AgentListRowScope,
        ) -> BoxFuture<'_, Result<Vec<AgentLite>>> {
            use intent_core::AgentListRowScope;
            self.agent_list_scoped_calls.lock().unwrap().push((
                scope.wire_name().to_string(),
                match &scope {
                    AgentListRowScope::Delegated {
                        parent_agent_id: Some(p),
                        ..
                    } => Some(p.as_str().to_string()),
                    _ => None,
                },
            ));
            let rows = self.agent_list_rows.lock().unwrap().clone();
            Box::pin(async move {
                let rows =
                    rows.unwrap_or_else(|| vec![stub_agent("a-1", &ws), stub_agent("a-2", &ws)]);
                Ok(rows
                    .into_iter()
                    .filter(|r| match &scope {
                        AgentListRowScope::TopLevel => {
                            r.parent_agent_id.is_none() && !r.metadata.is_background
                        }
                        AgentListRowScope::Delegated {
                            parent_agent_id,
                            orphaned_only,
                        } => {
                            assert!(
                                !orphaned_only,
                                "the MCP binding never issues the orphanedOnly read"
                            );
                            r.parent_agent_id.is_some()
                                && parent_agent_id
                                    .as_ref()
                                    .is_none_or(|p| r.parent_agent_id.as_ref() == Some(p))
                        }
                        AgentListRowScope::Background => {
                            r.parent_agent_id.is_none() && r.metadata.is_background
                        }
                    })
                    .collect())
            })
        }

        fn agent_get(
            &self,
            agent_id: AgentId,
            workspace_id: Option<WorkspaceId>,
        ) -> BoxFuture<'_, Result<AgentLite>> {
            let id = agent_id.as_str().to_string();
            self.agent_get_calls.lock().unwrap().push(id.clone());
            let ws = workspace_id.unwrap_or_else(|| WorkspaceId::from_string("amber-forest"));
            let error = self.agent_get_error.lock().unwrap().clone();
            let is_background = self.background_agent_ids.lock().unwrap().contains(&id);
            let depth = self
                .agent_depths
                .lock()
                .unwrap()
                .iter()
                .find(|(agent, _)| *agent == id)
                .map(|(_, d)| *d);
            let muted = self.muted_agent_ids.lock().unwrap().contains(&id);
            let e2b = self.e2b_agent_ids.lock().unwrap().contains(&id);
            let unbound = self
                .unbound_placed_agents
                .lock()
                .unwrap()
                .iter()
                .find(|(agent, _)| *agent == id)
                .map(|(_, placement)| placement.clone());
            Box::pin(async move {
                if let Some(e) = error {
                    return Err(Error::NotFound(e));
                }
                let mut agent = stub_agent(&id, &ws);
                agent.metadata.is_background = is_background;
                agent.metadata.delegation_depth = depth;
                agent.notifications_muted = muted;
                if e2b {
                    agent.node_id = Some("node-e2b".into());
                    agent.node_name = Some("E2B sandbox".into());
                    agent.placement =
                        Some(serde_json::from_value(json!({ "target": "e2b" })).unwrap());
                }
                if let Some(placement) = unbound {
                    agent.placement = Some(serde_json::from_value(placement).unwrap());
                }
                Ok(agent)
            })
        }

        fn agent_get_queue(
            &self,
            _agent_id: AgentId,
            _workspace_id: Option<WorkspaceId>,
        ) -> BoxFuture<'_, Result<Value>> {
            let queue = self.queue_entries.lock().unwrap().clone();
            let hold = self.agent_get_queue_hold.lock().unwrap().clone();
            Box::pin(async move {
                if let Some(hold) = hold {
                    drop(hold.lock_owned().await);
                }
                Ok(json!({ "success": true, "queue": queue }))
            })
        }

        fn agent_remove_queued_message_owned(
            &self,
            agent_id: AgentId,
            message_id: String,
            caller_agent_id: AgentId,
        ) -> BoxFuture<'_, Result<Value>> {
            self.remove_queued_owned_calls.lock().unwrap().push((
                agent_id.as_str().to_string(),
                message_id.clone(),
                caller_agent_id.as_str().to_string(),
            ));
            self.call_order.lock().unwrap().push("remove");
            let error = self.remove_queued_error.lock().unwrap().clone();
            let internal = self.remove_queued_internal_error.lock().unwrap().clone();
            Box::pin(async move {
                if let Some(e) = error {
                    return Err(Error::NotFound(e));
                }
                if let Some(e) = internal {
                    return Err(Error::Internal(e));
                }
                Ok(json!({ "success": true, "messageId": message_id }))
            })
        }

        fn get_my_task(
            &self,
            _workspace_id: WorkspaceId,
            task_note_id: intent_core::NoteId,
        ) -> BoxFuture<'_, Result<TaskGetMyTaskResult>> {
            let assignee = self.task_assignee.lock().unwrap().clone();
            Box::pin(async move {
                let Some(assignee) = assignee else {
                    return Err(Error::NotFound("no task".to_string()));
                };
                Ok(TaskGetMyTaskResult {
                    note_id: task_note_id,
                    title: "task title".to_string(),
                    content: "body".to_string(),
                    status: TaskStatus::InProgress,
                    task_metadata: TaskMetadata {
                        status: TaskStatus::InProgress,
                        ..Default::default()
                    },
                    parent_id: None,
                    subtasks: Vec::new(),
                    assigned_agents: vec![AgentId::from(assignee.as_str())],
                    rev: 1,
                    unmet_depends_on: Vec::new(),
                })
            })
        }

        fn agent_send_message(
            &self,
            _ws: WorkspaceId,
            agent_id: AgentId,
            content: String,
            message_id: Option<String>,
            _image_blocks: Option<Value>,
            _file_blocks: Option<Value>,
            priority: Option<String>,
            _note_ids: Option<Value>,
            _stdin_context: Option<String>,
            _context_references: Option<Value>,
            message_metadata: Option<Value>,
            _origin: intent_core::MessageOrigin,
        ) -> BoxFuture<'_, Result<Value>> {
            self.agent_send_message_ids.lock().unwrap().push(message_id);
            let hold = self.agent_send_hold.lock().unwrap().clone();
            let error = self.agent_send_error.lock().unwrap().clone();
            let steer_refused = priority.as_deref() == Some("steer")
                && std::mem::take(&mut *self.steer_unsupported_once.lock().unwrap());
            let result = self
                .agent_send_result
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(
                    || json!({ "success": true, "queued": false, "turnId": "turn-fake-1" }),
                );
            Box::pin(async move {
                let _held = match hold {
                    Some(hold) => Some(hold.lock_owned().await),
                    None => None,
                };
                self.agent_send_calls.lock().unwrap().push((
                    agent_id.as_str().to_string(),
                    content,
                    priority,
                    message_metadata,
                ));
                self.call_order.lock().unwrap().push("send");
                self.agent_send_landed.notify_one();
                if steer_refused {
                    return Err(Error::SteerUnsupported {
                        agent_id: agent_id.as_str().to_string(),
                    });
                }
                if let Some(e) = error {
                    return Err(Error::Internal(e));
                }
                Ok(result)
            })
        }

        fn agent_send_to_task(
            &self,
            _ws: WorkspaceId,
            task_note_id: intent_core::NoteId,
            message: String,
            priority: Option<String>,
            message_metadata: Option<Value>,
        ) -> BoxFuture<'_, Result<Value>> {
            let hold = self.agent_send_hold.lock().unwrap().clone();
            let result = self.agent_send_to_task_result.lock().unwrap().clone();
            Box::pin(async move {
                let _held = match hold {
                    Some(hold) => Some(hold.lock_owned().await),
                    None => None,
                };
                self.agent_send_to_task_calls.lock().unwrap().push((
                    task_note_id.as_str().to_string(),
                    message,
                    priority,
                    message_metadata,
                ));
                self.call_order.lock().unwrap().push("send");
                Ok(result.unwrap_or_else(|| {
                    json!({
                        "ok": true,
                        "agentId": "agent-assignee",
                        "result": { "success": true, "queued": false, "turnId": "turn-fake-1" },
                    })
                }))
            })
        }

        fn agent_wake_or_create(
            &self,
            _ws: WorkspaceId,
            task_note_id: intent_core::NoteId,
            context_message: String,
            input: intent_core::AgentWakeOrCreateInput,
        ) -> BoxFuture<'_, Result<Value>> {
            self.placements.lock().unwrap().push((
                "wakeOrCreate",
                input
                    .create
                    .as_ref()
                    .and_then(|create| create.placement.as_ref())
                    .map(|p| serde_json::to_value(p).unwrap()),
            ));
            self.agent_wake_or_create_calls.lock().unwrap().push((
                task_note_id.as_str().to_string(),
                context_message,
                input.model,
                input.message_metadata,
            ));
            Box::pin(async move {
                Ok(json!({ "ok": true, "agentId": "agent-woken", "action": "resumed" }))
            })
        }

        fn agent_create(
            &self,
            _ws: WorkspaceId,
            name: Option<String>,
            _model: Option<String>,
            specialist_id: Option<String>,
            parent_agent_id: Option<AgentId>,
            idempotency_key: Option<String>,
            extra: intent_core::AgentCreateExtra,
        ) -> BoxFuture<'_, Result<Value>> {
            let placed = extra.placement.is_some();
            self.placements.lock().unwrap().push((
                "create",
                extra
                    .placement
                    .as_ref()
                    .map(|p| serde_json::to_value(p).unwrap()),
            ));
            self.agent_create_calls.lock().unwrap().push((
                name,
                specialist_id,
                parent_agent_id.map(|p| p.as_str().to_string()),
                idempotency_key,
                extra.metadata,
                extra.is_background,
            ));
            Box::pin(async move {
                if placed {
                    return Ok(json!({
                        "agent": { "id": "child-1", "name": "child", "nodeId": "node-1", "nodeName": "Mac" },
                        "notice": "Uncommitted changes in the workspace are not carried",
                    }));
                }
                Ok(json!({ "agent": { "id": "child-1", "name": "child" } }))
            })
        }

        fn agent_placement_help(&self, _ws: WorkspaceId) -> BoxFuture<'_, Option<String>> {
            let help = self.placement_help.lock().unwrap().clone();
            Box::pin(async move { help })
        }

        fn remote_machines_capability(&self) -> bool {
            *self.machine_models.lock().unwrap()
        }

        fn agent_machine_models(
            &self,
            _ws: WorkspaceId,
            params: Value,
        ) -> BoxFuture<'_, Result<Value>> {
            self.machine_models_calls.lock().unwrap().push(params);
            Box::pin(async { Ok(json!({ "machines": [] })) })
        }

        fn is_plain_folder_workspace(&self, _id: WorkspaceId) -> BoxFuture<'_, bool> {
            let plain = *self.plain_folder.lock().unwrap();
            Box::pin(async move { plain })
        }

        fn agent_watch_completion(
            &self,
            _ws: WorkspaceId,
            _parent_agent_id: AgentId,
            _child_agent_id: AgentId,
        ) -> BoxFuture<'_, Result<Value>> {
            *self.agent_watch_completion_calls.lock().unwrap() += 1;
            Box::pin(async move { Ok(json!({ "ok": true, "subscriptionId": "watch-1" })) })
        }

        fn agent_delegate(
            &self,
            _ws: WorkspaceId,
            input: AgentDelegateInput,
            caller: Option<AgentId>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.placements.lock().unwrap().push((
                "delegate",
                input
                    .placement
                    .as_ref()
                    .map(|p| serde_json::to_value(p).unwrap()),
            ));
            self.agent_delegate_calls.lock().unwrap().push((
                input.wait_mode.clone(),
                caller.as_ref().map(|c| c.as_str().to_string()),
            ));
            let batch = input.tasks.is_some();
            let placed = input.placement.is_some();
            Box::pin(async move {
                if batch {
                    return Ok(json!({
                        "tasks": [{ "taskNoteId": "t-1", "agentId": "child-1", "disposition": "started" }]
                    }));
                }
                if placed {
                    return Ok(
                        json!({ "agentId": "child-1", "agent": { "id": "child-1", "name": "child" } }),
                    );
                }
                Ok(json!({ "agent": { "id": "child-1", "name": "child" } }))
            })
        }

        fn agent_subscribe(
            &self,
            _ws: WorkspaceId,
            _subscriber: Option<AgentId>,
            event_types: Vec<String>,
            exclude_self: Option<bool>,
            batch_window: Option<i64>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.agent_subscribe_calls.lock().unwrap().push((
                event_types.clone(),
                exclude_self,
                batch_window,
            ));
            Box::pin(
                async move { Ok(json!({ "subscriptionId": "sub-1", "eventTypes": event_types })) },
            )
        }

        fn agent_unsubscribe(
            &self,
            _ws: WorkspaceId,
            subscription_id: String,
        ) -> BoxFuture<'_, Result<Value>> {
            self.agent_unsubscribe_calls
                .lock()
                .unwrap()
                .push(subscription_id);
            Box::pin(async move { Ok(json!({ "ok": true })) })
        }

        fn agent_watch_completion_for_sender(
            &self,
            _ws: WorkspaceId,
            caller: AgentId,
            target: AgentId,
        ) -> BoxFuture<'_, Result<Value>> {
            self.watch_sender_calls
                .lock()
                .unwrap()
                .push((caller.as_str().to_string(), target.as_str().to_string()));
            Box::pin(async move { Ok(json!({ "ok": true, "subscriptionId": "sender-watch-1" })) })
        }

        fn agent_report_to_parent(
            &self,
            _ws: WorkspaceId,
            report: Value,
            caller: Option<AgentId>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.report_to_parent_calls
                .lock()
                .unwrap()
                .push(caller.as_ref().map(|c| c.as_str().to_string()));
            let _ = report;
            Box::pin(async move { Ok(json!({ "success": true })) })
        }

        fn agent_request_attention(
            &self,
            _ws: WorkspaceId,
            kind: String,
            reason: String,
            caller: Option<AgentId>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.request_attention_calls.lock().unwrap().push((
                kind.clone(),
                reason.clone(),
                caller.as_ref().map(|c| c.as_str().to_string()),
            ));
            Box::pin(async move {
                Ok(json!({
                    "ok": true,
                    "kind": kind,
                    "reason": reason,
                    "savedAt": "2026-01-01T00:00:00Z",
                }))
            })
        }

        fn agent_delete(
            &self,
            agent_id: AgentId,
            workspace_id: Option<WorkspaceId>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.agent_delete_calls.lock().unwrap().push((
                agent_id.as_str().to_string(),
                workspace_id.as_ref().map(|w| w.as_str().to_string()),
            ));
            Box::pin(async move { Ok(json!({ "success": true })) })
        }

        fn agent_retire(
            &self,
            agent_id: AgentId,
            workspace_id: Option<WorkspaceId>,
            reason: Option<String>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.agent_retire_calls.lock().unwrap().push((
                agent_id.as_str().to_string(),
                workspace_id.as_ref().map(|w| w.as_str().to_string()),
                reason,
            ));
            Box::pin(
                async move { Ok(json!({ "success": true, "retiredAt": "2026-01-01T00:00:00Z" })) },
            )
        }

        fn agent_end_descendant(
            &self,
            _ws: WorkspaceId,
            caller: AgentId,
            target: AgentId,
            delete: bool,
            reason: Option<String>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.end_descendant_calls.lock().unwrap().push((
                caller.as_str().to_string(),
                target.as_str().to_string(),
                delete,
                reason,
            ));
            let key = if delete { "deleted" } else { "stopped" };
            Box::pin(async move {
                Ok(
                    json!({ "ok": true, "agentId": target.as_str(), key: [target.as_str()], "failed": [] }),
                )
            })
        }

        fn agent_retire_child(
            &self,
            _ws: WorkspaceId,
            caller: AgentId,
            target: AgentId,
            reason: Option<String>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.retire_child_calls.lock().unwrap().push((
                caller.as_str().to_string(),
                target.as_str().to_string(),
                reason,
            ));
            Box::pin(
                async move { Ok(json!({ "success": true, "retiredAt": "2026-01-01T00:00:00Z" })) },
            )
        }

        fn agent_is_retired(&self, agent_id: AgentId) -> BoxFuture<'_, bool> {
            let retired = self
                .retired_agent_ids
                .lock()
                .unwrap()
                .contains(&agent_id.as_str().to_string());
            let hold = self.agent_is_retired_hold.lock().unwrap().clone();
            Box::pin(async move {
                if let Some(hold) = hold {
                    drop(hold.lock_owned().await);
                }
                retired
            })
        }

        fn event_query(
            &self,
            _ws: WorkspaceId,
            params: EventQueryParams,
        ) -> BoxFuture<'_, Result<Value>> {
            self.event_query_calls.lock().unwrap().push(params);
            let result = self.event_query_result.lock().unwrap().clone();
            Box::pin(async move { Ok(result.unwrap_or_else(|| json!([]))) })
        }

        fn event_subscribe(
            &self,
            _ws: WorkspaceId,
            _subscriber: Option<AgentId>,
            event_types: Vec<String>,
            exclude_self: Option<bool>,
            batch_window: Option<i64>,
        ) -> BoxFuture<'_, Result<EventSubscribeResult>> {
            self.event_subscribe_calls.lock().unwrap().push((
                event_types.clone(),
                exclude_self,
                batch_window,
            ));
            Box::pin(async move {
                Ok(EventSubscribeResult {
                    subscription_id: "sub-1".to_string(),
                    event_types,
                })
            })
        }

        fn event_unsubscribe(
            &self,
            _ws: WorkspaceId,
            subscription_id: String,
        ) -> BoxFuture<'_, Result<EventUnsubscribeResult>> {
            Box::pin(async move {
                Ok(EventUnsubscribeResult {
                    ok: true,
                    subscription_id,
                })
            })
        }
    }

    fn server() -> (WorkspaceMcpServer, Arc<FakeApi>) {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        (srv, api)
    }

    fn server_with_caller(caller: &str) -> (WorkspaceMcpServer, Arc<FakeApi>) {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_caller_agent_id(Some(AgentId::from(caller)));
        (srv, api)
    }

    async fn call(srv: &WorkspaceMcpServer, code: &str) -> Value {
        srv.handle_message(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {
                "name": "workspace_api",
                "arguments": { "code": code, "summary": "wsapi4 unit test" }
            }
        }))
        .await
        .expect("tools/call must produce a response")
    }

    fn body(resp: &Value) -> Value {
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        serde_json::from_str(text).expect("workspace_api body must be JSON")
    }

    fn text(resp: &Value) -> String {
        resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string()
    }

    // ================================================================
    // agent.*
    // ================================================================

    #[tokio::test]
    async fn agent_list_returns_projected_rows() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.list();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        let arr = v.as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["id"], json!("a-1"));
        assert_eq!(*api.agent_list_calls.lock().unwrap(), 1);
    }

    /// Seed `agent_list_rows` with a live/completed top-level pair plus a
    /// live/errored child of `a-top` (the `ws.agent.list` filter tests).
    fn seed_agent_list_filter_rows(api: &FakeApi) {
        let ws = WorkspaceId::from_string("amber-forest");
        let top = stub_agent("a-top", &ws);
        let mut top_done = stub_agent("a-top-done", &ws);
        top_done.status = AgentStatus::Completed;
        let mut child = stub_agent("a-child", &ws);
        child.parent_agent_id = Some(AgentId::from("a-top"));
        let mut child_err = stub_agent("a-child-err", &ws);
        child_err.parent_agent_id = Some(AgentId::from("a-top"));
        child_err.status = AgentStatus::Error;
        *api.agent_list_rows.lock().unwrap() = Some(vec![top, top_done, child, child_err]);
    }

    async fn agent_list_ids(srv: &WorkspaceMcpServer, code: &str) -> Vec<String> {
        let resp = call(srv, code).await;
        assert_eq!(resp["result"]["isError"], json!(false), "{}", text(&resp));
        body(&resp)
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_str().unwrap().to_string())
            .collect()
    }

    #[tokio::test]
    async fn agent_list_omits_terminal_rows_unless_include_completed() {
        let (srv, api) = server();
        seed_agent_list_filter_rows(&api);
        assert_eq!(
            agent_list_ids(&srv, "return await ws.agent.list();").await,
            ["a-top", "a-child"]
        );
        // Legacy bare-boolean form.
        assert_eq!(
            agent_list_ids(&srv, "return await ws.agent.list(true);").await,
            ["a-top", "a-top-done", "a-child", "a-child-err"]
        );
        // Object form.
        assert_eq!(
            agent_list_ids(
                &srv,
                "return await ws.agent.list({ includeCompleted: true });"
            )
            .await,
            ["a-top", "a-top-done", "a-child", "a-child-err"]
        );
    }

    /// `scope: 'subagents'` and a bare `parentAgentId` are served by the wire's
    /// SQL-side `delegated` scope (`agent_list_scoped`, never the full
    /// `agent_list` read); `'top-level'` stays a client-side filter over the
    /// default read because its "no parent" semantics are wider than the
    /// wire's `topLevel` bin (it keeps unparented background agents).
    #[tokio::test]
    async fn agent_list_scope_and_parent_filters() {
        let (srv, api) = server();
        seed_agent_list_filter_rows(&api);
        assert_eq!(
            agent_list_ids(&srv, "return await ws.agent.list({ scope: 'top-level' });").await,
            ["a-top"]
        );
        assert_eq!(*api.agent_list_calls.lock().unwrap(), 1);
        assert!(api.agent_list_scoped_calls.lock().unwrap().is_empty());

        assert_eq!(
            agent_list_ids(&srv, "return await ws.agent.list({ scope: 'subagents' });").await,
            ["a-child"]
        );
        assert_eq!(
            agent_list_ids(
                &srv,
                "return await ws.agent.list({ parentAgentId: 'a-top', includeCompleted: true });"
            )
            .await,
            ["a-child", "a-child-err"]
        );
        assert_eq!(
            agent_list_ids(
                &srv,
                "return await ws.agent.list({ scope: 'subagents', parentAgentId: 'a-top' });"
            )
            .await,
            ["a-child"]
        );
        assert_eq!(
            agent_list_ids(
                &srv,
                "return await ws.agent.list({ parentAgentId: 'a-other' });"
            )
            .await,
            Vec::<String>::new()
        );
        assert_eq!(
            *api.agent_list_calls.lock().unwrap(),
            1,
            "subagents / parentAgentId reads must not load the full list"
        );
        assert_eq!(
            *api.agent_list_scoped_calls.lock().unwrap(),
            vec![
                ("delegated".to_string(), None),
                ("delegated".to_string(), Some("a-top".to_string())),
                ("delegated".to_string(), Some("a-top".to_string())),
                ("delegated".to_string(), Some("a-other".to_string())),
            ]
        );
    }

    /// An unparented BACKGROUND agent is `'top-level'` for the binding (no
    /// parent) even though the wire's `topLevel` bin excludes it — the
    /// binding's public semantics are unchanged.
    #[tokio::test]
    async fn agent_list_top_level_keeps_unparented_background_agents() {
        let (srv, api) = server();
        let ws = WorkspaceId::from_string("amber-forest");
        let top = stub_agent("a-top", &ws);
        let mut bg = stub_agent("a-bg", &ws);
        bg.metadata.is_background = true;
        let mut child = stub_agent("a-child", &ws);
        child.parent_agent_id = Some(AgentId::from("a-top"));
        *api.agent_list_rows.lock().unwrap() = Some(vec![top, bg, child]);
        assert_eq!(
            agent_list_ids(&srv, "return await ws.agent.list({ scope: 'top-level' });").await,
            ["a-top", "a-bg"]
        );
    }

    #[tokio::test]
    async fn agent_list_rejects_invalid_filter_combos() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.agent.list({ scope: 'bogus' });").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let t = text(&resp);
        assert!(
            t.contains("\"top-level\"") && t.contains("\"subagents\""),
            "error must name the valid scope values: {t}"
        );

        let resp = call(
            &srv,
            "return await ws.agent.list({ scope: 'top-level', parentAgentId: 'a-top' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(
            text(&resp).contains("cannot be combined"),
            "{}",
            text(&resp)
        );
    }

    #[tokio::test]
    async fn self_queue_reads_keep_counts_without_any_pending_payload() {
        let (srv, api) = server_with_caller("self-agent");
        for count in [3_usize, 0] {
            let entries: Vec<Value> = (0..count).map(|i| json!({
                "id": format!("entry-{i}"), "content": "PENDING_SECRET",
                "images": [{"data": "IMAGE_SECRET"}],
                "messageMetadata": {"fromAgentId": format!("sender-{i}"), "extra": "METADATA_SECRET"},
                "position": i,
            })).collect();
            *api.queue_entries.lock().unwrap() = entries.clone();
            for method in ["status", "getQueue"] {
                let resp = call(
                    &srv,
                    &format!("return await ws.agent.{method}('self-agent');"),
                )
                .await;
                assert_eq!(resp["result"]["isError"], false, "{resp}");
                let v = body(&resp);
                assert_eq!(v["queueLength"], count, "{v}");
                assert_eq!(v["queue"], json!([]), "self queue payload: {v}");
                assert!(!v.to_string().contains("SECRET"), "{v}");
                if method == "status" {
                    assert!(v["queueNotice"]
                        .as_str()
                        .unwrap()
                        .contains("after the current turn"));
                }
                if method == "getQueue" {
                    assert_eq!(v["refused"], true, "{v}");
                    assert!(v["error"]
                        .as_str()
                        .unwrap()
                        .contains("after the current turn"));
                }
            }
            assert_eq!(
                *api.queue_entries.lock().unwrap(),
                entries,
                "reads never consume"
            );
            let other = body(&call(&srv, "return await ws.agent.getQueue('other-agent');").await);
            assert_eq!(other["queue"].as_array().unwrap().len(), count);
        }
    }

    #[tokio::test]
    async fn self_queue_event_history_hides_all_payload_copies() {
        let (srv, api) = server_with_caller("self-agent");
        let rows = json!([
            {"type":"agent:queue:updated", "actor":{"id":"self-agent"},
             "data":{"agentId":"self-agent", "queue":[{"content":"SELF_SECRET", "images":["SELF_SECRET"]}]},
             "metadata":{"copy":"SELF_SECRET"}},
            {"eventType":"agent:queue:processing", "sessionId":"self-agent",
             "data":{"agentId":"self-agent", "messageId":"m", "content":"SELF_SECRET", "queuedMessages":[{"content":"SELF_SECRET"}]}},
            {"eventType":"agent:queue:updated", "data":{"agentId":"other-agent", "queue":[{"content":"OTHER_VISIBLE"}]}}
        ]);
        for paginated in [false, true] {
            *api.event_query_result.lock().unwrap() = Some(if paginated {
                json!({"items": rows, "nextToken":"next-page"})
            } else {
                rows.clone()
            });
            for code in [
                "return await ws.event.query();",
                "return await ws.event.agentActivity('self-agent');",
            ] {
                let result = body(&call(&srv, code).await);
                assert!(!result.to_string().contains("SELF_SECRET"), "{result}");
                assert!(result.to_string().contains("OTHER_VISIBLE"), "{result}");
                if paginated {
                    assert_eq!(result["nextToken"], "next-page");
                }
            }
        }
    }

    #[tokio::test]
    async fn agent_status_forwards_agent_id() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.status('a-42');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["id"], json!("a-42"));
        assert_eq!(v["link"], json!("intent://local/amber-forest/agent/a-42"));
        assert!(v["markdownLink"]
            .as_str()
            .unwrap()
            .ends_with("](intent://local/amber-forest/agent/a-42)"));
        assert_eq!(api.agent_get_calls.lock().unwrap()[0], "a-42");
        // The status result carries the merged (empty) queue view.
        assert_eq!(v["queueLength"], json!(0));
        assert_eq!(v["queue"], json!([]));
    }

    #[tokio::test]
    async fn agent_status_merges_truncated_queue() {
        let (srv, api) = server();
        *api.queue_entries.lock().unwrap() = vec![json!({
            "id": "q-1",
            "content": "y".repeat(300),
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
            "messageMetadata": { "fromAgentId": "a-9", "fromAgentName": "Nine" },
        })];
        let resp = call(&srv, "return await ws.agent.status('a-42');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["queueLength"], json!(1));
        let content = v["queue"][0]["content"].as_str().unwrap();
        assert_eq!(content.chars().count(), 201, "200 chars + ellipsis");
        assert!(content.ends_with('…'));
        assert_eq!(v["queue"][0]["fromAgentId"], json!("a-9"));
        assert_eq!(v["queue"][0]["fromAgentName"], json!("Nine"));
    }

    /// `notificationsMuted` is a user-facing preference the agent must never
    /// read: the `ws.agent.*` dispatch scrubs it from `status` (a bare
    /// `AgentLite`) and from every `list` row, leaving the other keys intact.
    #[tokio::test]
    async fn agent_status_and_list_never_expose_notifications_muted() {
        let (srv, api) = server();
        *api.muted_agent_ids.lock().unwrap() = vec!["a-42".to_string(), "a-1".to_string()];

        let resp = call(&srv, "return await ws.agent.status('a-42');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["id"], json!("a-42"));
        assert!(
            v.get("notificationsMuted").is_none(),
            "ws.agent.status must not carry notificationsMuted: {v}"
        );
        assert_eq!(v["metadata"]["isBackground"], json!(false));

        let resp = call(&srv, "return await ws.agent.list();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let rows = body(&resp);
        let rows = rows.as_array().expect("list is an array");
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert!(
                row.get("notificationsMuted").is_none(),
                "ws.agent.list row must not carry notificationsMuted: {row}"
            );
        }
    }

    #[tokio::test]
    async fn agent_get_queue_presents_drain_order_and_attribution() {
        let (srv, api) = server();
        *api.queue_entries.lock().unwrap() = vec![
            json!({
                "id": "q-normal",
                "content": "normal",
                "queuedAt": "2026-01-01T00:00:00Z",
                "position": 0,
                "messageMetadata": { "fromAgentId": "a-9", "fromAgentName": "Nine" },
            }),
            json!({
                "id": "q-interrupt",
                "content": "urgent",
                "queuedAt": "2026-01-01T00:00:01Z",
                "position": 1,
                "interruptPriority": true,
            }),
        ];
        let resp = call(&srv, "return await ws.agent.getQueue('a-42');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(v["agentId"], json!("a-42"));
        assert_eq!(v["queueLength"], json!(2));
        // Next delivery first: the interrupt entry ahead of normal FIFO.
        assert_eq!(v["queue"][0]["id"], json!("q-interrupt"));
        assert_eq!(v["queue"][0]["position"], json!(0));
        assert_eq!(v["queue"][1]["id"], json!("q-normal"));
        assert_eq!(v["queue"][1]["fromAgentId"], json!("a-9"));
        assert!(v["queue"][1].get("messageMetadata").is_none());
    }

    #[tokio::test]
    async fn agent_remove_queued_message_forwards_caller_identity() {
        let (srv, api) = server_with_caller("caller-1");
        let resp = call(
            &srv,
            "return await ws.agent.removeQueuedMessage('a-42', 'q-7');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(v["agentId"], json!("a-42"));
        assert_eq!(v["messageId"], json!("q-7"));
        let calls = api.remove_queued_owned_calls.lock().unwrap();
        assert_eq!(
            calls[0],
            (
                "a-42".to_string(),
                "q-7".to_string(),
                "caller-1".to_string()
            )
        );
    }

    #[tokio::test]
    async fn agent_remove_queued_message_requires_caller() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.agent.removeQueuedMessage('a-42', 'q-7');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(api.remove_queued_owned_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn agent_send_priority_interrupt_forwards_to_daemon() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.agent.send('a-1', 'stop', 'interrupt');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["agentId"], json!("a-1"));
        assert_eq!(v["ok"], json!(true));
        let calls = api.agent_send_calls.lock().unwrap();
        assert_eq!(calls[0].2.as_deref(), Some("interrupt"));
    }

    /// Self-describing success: a delivered-now send (turn-driving, carries
    /// `turnId`) reports the top-level `delivery: "delivered"` outcome.
    #[tokio::test]
    async fn agent_send_delivered_shape_carries_delivery_field() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(v["delivery"], json!("delivered"));
    }

    /// The store-only fallback's persist-only success (`queued: false`, no
    /// `turnId`) drives no turn — the binding makes no `delivery` claim
    /// rather than reporting a false "delivered".
    #[tokio::test]
    async fn agent_send_persist_only_shape_makes_no_delivery_claim() {
        let (srv, api) = server();
        *api.agent_send_result.lock().unwrap() = Some(json!({
            "success": true,
            "queued": false,
            "messageId": "m-1",
        }));
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert!(v.get("delivery").is_none(), "{v}");
    }

    /// Self-describing success: a queued-because-busy send is explicit —
    /// `delivery: "queued"` — so `ok: true` is not read as "delivered now".
    #[tokio::test]
    async fn agent_send_queued_shape_carries_delivery_field() {
        let (srv, api) = server();
        *api.agent_send_result.lock().unwrap() = Some(json!({
            "success": true,
            "queued": true,
            "queuedMessage": { "id": "qmsg-1" },
        }));
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(v["delivery"], json!("queued"));
    }

    /// `sendToTask` classifies the nested `result` envelope the op returns.
    #[tokio::test]
    async fn agent_send_to_task_delivery_field_reads_nested_result() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.sendToTask('tn-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["delivery"], json!("delivered"));

        *api.agent_send_to_task_result.lock().unwrap() = Some(json!({
            "ok": true,
            "agentId": "agent-assignee",
            "result": { "success": true, "queued": true, "queuedMessage": { "id": "qmsg-1" } },
        }));
        let resp = call(&srv, "return await ws.agent.sendToTask('tn-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["delivery"], json!("queued"));
    }

    /// A non-success `sendToTask` result (e.g. no assignee) gains no
    /// `delivery` claim — nothing was sent.
    #[tokio::test]
    async fn agent_send_to_task_failure_has_no_delivery_field() {
        let (srv, api) = server();
        *api.agent_send_to_task_result.lock().unwrap() = Some(json!({
            "ok": false,
            "delivered": false,
            "error": "No agent assigned to task",
        }));
        let resp = call(&srv, "return await ws.agent.sendToTask('tn-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(false));
        assert!(v.get("delivery").is_none(), "{v}");
    }

    /// Single-pending-message refusal: `refused: true` discriminator, an
    /// `error` naming the rule, and an `instruction` pointing at the atomic
    /// `replacePending` option (with manual removeQueuedMessage as the
    /// non-atomic fallback).
    #[tokio::test]
    async fn agent_send_refusal_is_self_describing() {
        let (srv, api) = server_with_caller("caller-1");
        *api.queue_entries.lock().unwrap() = vec![json!({
            "id": "qmsg-pending",
            "content": "earlier send",
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
            "messageMetadata": { "fromAgentId": "caller-1", "fromAgentName": "Caller" },
        })];
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(false));
        assert_eq!(v["refused"], json!(true));
        assert_eq!(v["pendingMessageId"], json!("qmsg-pending"));
        let error = v["error"].as_str().unwrap();
        assert!(
            error.contains("only one pending message per target"),
            "error names the rule: {error}"
        );
        let instruction = v["instruction"].as_str().unwrap();
        assert!(
            instruction.contains("replacePending"),
            "instruction recommends the atomic replace: {instruction}"
        );
        assert!(instruction.contains("removeQueuedMessage"), "{instruction}");
        assert!(
            instruction.contains("NOT atomic"),
            "instruction warns manual remove + re-send is not atomic: {instruction}"
        );
        assert!(
            api.agent_send_calls.lock().unwrap().is_empty(),
            "refused send never reaches the service layer"
        );
    }

    /// `replacePending: true` with a pending entry present: the entry is
    /// retracted (ownership-guarded removal with the caller's identity), the
    /// send proceeds, and the result reports `replaced: true` +
    /// `replacedMessageId`.
    #[tokio::test]
    async fn agent_send_replace_pending_retracts_and_sends() {
        let (srv, api) = server_with_caller("caller-1");
        *api.queue_entries.lock().unwrap() = vec![json!({
            "id": "qmsg-pending",
            "content": "earlier send",
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
            "messageMetadata": { "fromAgentId": "caller-1", "fromAgentName": "Caller" },
        })];
        let resp = call(
            &srv,
            "return await ws.agent.send('a-1', 'hi', { replacePending: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true), "{v}");
        assert_eq!(v["replaced"], json!(true), "{v}");
        assert_eq!(v["replacedMessageId"], json!("qmsg-pending"), "{v}");
        assert!(v.get("refused").is_none(), "{v}");
        let removals = api.remove_queued_owned_calls.lock().unwrap();
        assert_eq!(
            removals[0],
            (
                "a-1".to_string(),
                "qmsg-pending".to_string(),
                "caller-1".to_string()
            )
        );
        let sends = api.agent_send_calls.lock().unwrap();
        assert_eq!(sends[0].1, "hi");
        // Options-object third argument without `priority` keeps the
        // interrupt default.
        assert_eq!(sends[0].2.as_deref(), Some("interrupt"));
        // Lossless ordering: the new message is sent BEFORE the pending
        // entry is retracted, so a failed send never discards the entry.
        assert_eq!(*api.call_order.lock().unwrap(), vec!["send", "remove"]);
    }

    /// Lossless replace: when the send itself fails, the pending entry is
    /// never retracted — the caller gets the send error and the original
    /// message stays in the target's queue.
    #[tokio::test]
    async fn agent_send_replace_pending_failed_send_retracts_nothing() {
        let (srv, api) = server_with_caller("caller-1");
        *api.queue_entries.lock().unwrap() = vec![json!({
            "id": "qmsg-pending",
            "content": "earlier send",
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
            "messageMetadata": { "fromAgentId": "caller-1", "fromAgentName": "Caller" },
        })];
        *api.agent_send_error.lock().unwrap() = Some("service failure".to_string());
        let resp = call(
            &srv,
            "return await ws.agent.send('a-1', 'hi', { replacePending: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        assert!(
            api.remove_queued_owned_calls.lock().unwrap().is_empty(),
            "a failed send must not retract the pending entry"
        );
    }

    /// `replacePending: true` when the pending entry drains between the guard
    /// check and the retraction (removal fails with NotFound): the new
    /// message was already sent — graceful degradation — and the result
    /// reports `replaced: false` + `replaceOutcome: "drained"`.
    #[tokio::test]
    async fn agent_send_replace_pending_drained_entry_degrades_to_plain_send() {
        let (srv, api) = server_with_caller("caller-1");
        *api.queue_entries.lock().unwrap() = vec![json!({
            "id": "qmsg-pending",
            "content": "earlier send",
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
            "messageMetadata": { "fromAgentId": "caller-1", "fromAgentName": "Caller" },
        })];
        *api.remove_queued_error.lock().unwrap() = Some("message not found".to_string());
        let resp = call(
            &srv,
            "return await ws.agent.send('a-1', 'hi', { replacePending: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true), "{v}");
        assert_eq!(v["replaced"], json!(false), "{v}");
        assert_eq!(v["replaceOutcome"], json!("drained"), "{v}");
        assert!(v.get("replacedMessageId").is_none(), "{v}");
        assert_eq!(api.agent_send_calls.lock().unwrap().len(), 1);
    }

    /// A non-NotFound removal failure (infrastructure error) does not
    /// masquerade as a drained race: the send already succeeded and the
    /// result reports `replaceOutcome: "error"`.
    #[tokio::test]
    async fn agent_send_replace_pending_removal_error_reports_error_outcome() {
        let (srv, api) = server_with_caller("caller-1");
        *api.queue_entries.lock().unwrap() = vec![json!({
            "id": "qmsg-pending",
            "content": "earlier send",
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
            "messageMetadata": { "fromAgentId": "caller-1", "fromAgentName": "Caller" },
        })];
        *api.remove_queued_internal_error.lock().unwrap() = Some("db unavailable".to_string());
        let resp = call(
            &srv,
            "return await ws.agent.send('a-1', 'hi', { replacePending: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true), "{v}");
        assert_eq!(v["replaced"], json!(false), "{v}");
        assert_eq!(v["replaceOutcome"], json!("error"), "{v}");
        assert_eq!(api.agent_send_calls.lock().unwrap().len(), 1);
    }

    /// `replacePending: true` with no pending entry at all: nothing to
    /// retract, the send proceeds, and the result reports `replaced: false`
    /// + `replaceOutcome: "none"`.
    #[tokio::test]
    async fn agent_send_replace_pending_without_entry_reports_none() {
        let (srv, api) = server_with_caller("caller-1");
        let resp = call(
            &srv,
            "return await ws.agent.send('a-1', 'hi', { replacePending: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true), "{v}");
        assert_eq!(v["replaced"], json!(false), "{v}");
        assert_eq!(v["replaceOutcome"], json!("none"), "{v}");
        assert!(api.remove_queued_owned_calls.lock().unwrap().is_empty());
        assert_eq!(api.agent_send_calls.lock().unwrap().len(), 1);
    }

    /// `replacePending` from a caller-less (user/FE) context is a no-op: the
    /// guard never applies, no replace report is attached.
    #[tokio::test]
    async fn agent_send_replace_pending_without_caller_is_noop() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.agent.send('a-1', 'hi', { replacePending: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true), "{v}");
        assert!(v.get("replaced").is_none(), "{v}");
        assert!(v.get("replaceOutcome").is_none(), "{v}");
        assert!(api.remove_queued_owned_calls.lock().unwrap().is_empty());
    }

    /// Options-object third argument carries `priority` alongside
    /// `replacePending` — the `"queue"` opt-out still maps to `"normal"`.
    #[tokio::test]
    async fn agent_send_options_object_priority_queue_opts_out() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.agent.send('a-1', 'hi', { priority: 'queue' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.agent_send_calls.lock().unwrap();
        assert_eq!(calls[0].2.as_deref(), Some("normal"));
    }

    /// `sendToTask` with `replacePending: true` against an assigned target
    /// holding the caller's pending entry: same send-then-retract as `send`,
    /// tagged with the task note id.
    #[tokio::test]
    async fn agent_send_to_task_replace_pending_retracts_and_sends() {
        let (srv, api) = server_with_caller("caller-1");
        *api.task_assignee.lock().unwrap() = Some("agent-assignee".to_string());
        *api.queue_entries.lock().unwrap() = vec![json!({
            "id": "qmsg-pending",
            "content": "earlier send",
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
            "messageMetadata": { "fromAgentId": "caller-1", "fromAgentName": "Caller" },
        })];
        let resp = call(
            &srv,
            "return await ws.agent.sendToTask('tn-1', 'hi', { replacePending: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true), "{v}");
        assert_eq!(v["taskNoteId"], json!("tn-1"), "{v}");
        assert_eq!(v["replaced"], json!(true), "{v}");
        assert_eq!(v["replacedMessageId"], json!("qmsg-pending"), "{v}");
        let removals = api.remove_queued_owned_calls.lock().unwrap();
        assert_eq!(
            removals[0],
            (
                "agent-assignee".to_string(),
                "qmsg-pending".to_string(),
                "caller-1".to_string()
            )
        );
        assert_eq!(api.agent_send_to_task_calls.lock().unwrap().len(), 1);
        // Lossless ordering: send before retract.
        assert_eq!(*api.call_order.lock().unwrap(), vec!["send", "remove"]);
    }

    /// `sendToTask` with `replacePending: true` when the op resolves a
    /// different assignee than the guard did (mid-call reassignment): the
    /// pending entry in the old assignee's queue is NOT retracted and the
    /// result reports `replaceOutcome: "reassigned"`.
    #[tokio::test]
    async fn agent_send_to_task_replace_pending_reassigned_retracts_nothing() {
        let (srv, api) = server_with_caller("caller-1");
        *api.task_assignee.lock().unwrap() = Some("agent-old-assignee".to_string());
        *api.queue_entries.lock().unwrap() = vec![json!({
            "id": "qmsg-pending",
            "content": "earlier send",
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
            "messageMetadata": { "fromAgentId": "caller-1", "fromAgentName": "Caller" },
        })];
        // The op resolves "agent-assignee" (fixture default) — a different
        // agent than the guard's "agent-old-assignee".
        let resp = call(
            &srv,
            "return await ws.agent.sendToTask('tn-1', 'hi', { replacePending: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true), "{v}");
        assert_eq!(v["replaced"], json!(false), "{v}");
        assert_eq!(v["replaceOutcome"], json!("reassigned"), "{v}");
        assert!(v.get("replacedMessageId").is_none(), "{v}");
        assert!(
            api.remove_queued_owned_calls.lock().unwrap().is_empty(),
            "a reassigned target must not have the old assignee's entry retracted"
        );
        assert_eq!(api.agent_send_to_task_calls.lock().unwrap().len(), 1);
    }

    /// `sendToTask` with `replacePending: true` when the guard's target
    /// resolution falls through (no task assignee): the op still runs and an
    /// agent caller gets an explicit `replaceOutcome: "none"` rather than a
    /// silently ignored option.
    #[tokio::test]
    async fn agent_send_to_task_replace_pending_guard_fallthrough_reports_none() {
        let (srv, api) = server_with_caller("caller-1");
        // task_assignee unset → get_my_task errors → guard falls through.
        let resp = call(
            &srv,
            "return await ws.agent.sendToTask('tn-1', 'hi', { replacePending: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true), "{v}");
        assert_eq!(v["replaced"], json!(false), "{v}");
        assert_eq!(v["replaceOutcome"], json!("none"), "{v}");
        assert!(api.remove_queued_owned_calls.lock().unwrap().is_empty());
        assert_eq!(api.agent_send_to_task_calls.lock().unwrap().len(), 1);
    }

    /// `sendToTask` still refuses without `replacePending` when the caller
    /// has a pending entry in the assignee's queue, and the refusal carries
    /// the task tag.
    #[tokio::test]
    async fn agent_send_to_task_refusal_without_replace_pending() {
        let (srv, api) = server_with_caller("caller-1");
        *api.task_assignee.lock().unwrap() = Some("agent-assignee".to_string());
        *api.queue_entries.lock().unwrap() = vec![json!({
            "id": "qmsg-pending",
            "content": "earlier send",
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
            "messageMetadata": { "fromAgentId": "caller-1", "fromAgentName": "Caller" },
        })];
        let resp = call(&srv, "return await ws.agent.sendToTask('tn-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(false), "{v}");
        assert_eq!(v["refused"], json!(true), "{v}");
        assert_eq!(v["taskNoteId"], json!("tn-1"), "{v}");
        assert!(api.agent_send_to_task_calls.lock().unwrap().is_empty());
    }

    /// intent-hq/intent#5387: a queued-priority `ws.agent.send` whose
    /// daemon-side enqueue outlives the eval budget is NOT lost. The mock
    /// holds the send behind a lock for longer than the (compressed) budget:
    /// (a) the binding returns within the budget with an explicit error
    /// naming the pre-minted message id, and (b) once the lock is released
    /// the enqueue still completes (the dropped eval future did not cancel
    /// it), with the queue priority intact.
    #[tokio::test]
    async fn agent_send_queued_outliving_eval_budget_still_lands() {
        let (srv, api) = server_with_caller("caller-1");
        let srv = srv.with_workspace_api_timeout(std::time::Duration::from_millis(400));
        let hold = Arc::new(tokio::sync::Mutex::new(()));
        *api.agent_send_hold.lock().unwrap() = Some(hold.clone());
        let guard = hold.lock().await;

        let resp = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            call(
                &srv,
                "return await ws.agent.send('agent-target', 'hello', 'queue');",
            ),
        )
        .await
        .expect("send must return before the test-level fail-safe");
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        let ids = api.agent_send_message_ids.lock().unwrap().clone();
        assert_eq!(ids.len(), 1, "exactly one daemon-side send: {ids:?}");
        let message_id = ids[0]
            .clone()
            .expect("binding mints the message id before the daemon-side send");
        let t = text(&resp);
        assert!(
            t.contains(&message_id) && t.contains("agent-target"),
            "timeout error must name the in-flight message id and target: {t}"
        );
        assert!(
            api.agent_send_calls.lock().unwrap().is_empty(),
            "the enqueue is still parked behind the held lock"
        );

        drop(guard);
        // The tokio mutex is FIFO: the parked send acquires it first and
        // records the call while holding it, so re-acquiring here observes
        // the landed enqueue without polling.
        let _observed = hold.lock().await;
        let calls = api.agent_send_calls.lock().unwrap().clone();
        assert_eq!(
            calls.len(),
            1,
            "the enqueue must land after a timed-out send"
        );
        assert_eq!(calls[0].0, "agent-target");
        assert_eq!(calls[0].1, "hello");
        assert_eq!(calls[0].2.as_deref(), Some("normal"));
    }

    /// intent-hq/intent#5387 (sendToTask): same durability — a timed-out
    /// `ws.agent.sendToTask` returns an explicit error naming the task, and
    /// the daemon-side send still completes once the lock is released.
    #[tokio::test]
    async fn agent_send_to_task_outliving_eval_budget_still_lands() {
        let (srv, api) = server_with_caller("caller-1");
        let srv = srv.with_workspace_api_timeout(std::time::Duration::from_millis(400));
        let hold = Arc::new(tokio::sync::Mutex::new(()));
        *api.agent_send_hold.lock().unwrap() = Some(hold.clone());
        let guard = hold.lock().await;

        let resp = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            call(
                &srv,
                "return await ws.agent.sendToTask('tn-1', 'hello', 'queue');",
            ),
        )
        .await
        .expect("sendToTask must return before the test-level fail-safe");
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        let t = text(&resp);
        assert!(
            t.contains("tn-1") && t.contains("in flight"),
            "timeout error must name the task and say the send is in flight: {t}"
        );
        assert!(api.agent_send_to_task_calls.lock().unwrap().is_empty());

        drop(guard);
        let _observed = hold.lock().await;
        let calls = api.agent_send_to_task_calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 1, "the send must land after a timed-out call");
        assert_eq!(calls[0].0, "tn-1");
        assert_eq!(calls[0].2.as_deref(), Some("normal"));
    }

    /// intent-hq/intent#5387: the stall need not be the enqueue itself — the
    /// binding's own pre-send reads (the single-pending-message guard's
    /// `agent_get_queue`, the sender-name `agent_get`) run ahead of it and
    /// were equally cancelled by the eval-timeout drop. With the guard read
    /// held past the budget, the send must still land once it is released,
    /// and the timed-out result must already name the pre-minted id.
    #[tokio::test]
    async fn agent_send_stalled_on_pending_guard_read_still_lands() {
        let (srv, api) = server_with_caller("caller-1");
        let srv = srv.with_workspace_api_timeout(std::time::Duration::from_millis(400));
        let hold = Arc::new(tokio::sync::Mutex::new(()));
        *api.agent_get_queue_hold.lock().unwrap() = Some(hold.clone());
        let guard = hold.lock().await;

        let resp = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            call(
                &srv,
                "return await ws.agent.send('agent-target', 'hello', 'queue');",
            ),
        )
        .await
        .expect("send must return before the test-level fail-safe");
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        let t = text(&resp);
        assert!(
            t.contains("user-msg-") && t.contains("agent-target"),
            "timeout error must name the pre-minted message id and target: {t}"
        );
        assert!(
            api.agent_send_calls.lock().unwrap().is_empty(),
            "the send is still parked behind the held guard read"
        );

        drop(guard);
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            api.agent_send_landed.notified(),
        )
        .await
        .expect("the send must land after the guard read is released");
        let calls = api.agent_send_calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 1, "exactly one enqueue: {calls:?}");
        assert_eq!(calls[0].0, "agent-target");
        assert_eq!(calls[0].1, "hello");
        assert_eq!(calls[0].2.as_deref(), Some("normal"));
        let ids = api.agent_send_message_ids.lock().unwrap().clone();
        let id = ids[0].clone().expect("pre-minted id passed through");
        assert!(t.contains(&id), "error named the id that landed: {t}");
    }

    /// intent-hq/intent#5387: the retired-caller guard's `agent_is_retired`
    /// store read is part of the send path too — it used to run in
    /// `workspace_host_dispatch` ahead of the spawn, where a stall past the
    /// budget surfaced the generic eval timeout and no send existed to land.
    /// With the read held past the budget, the binding must still return the
    /// named in-flight error inside the budget, and the send must land once
    /// the read is released.
    #[tokio::test]
    async fn agent_send_stalled_on_retired_read_still_lands() {
        let (srv, api) = server_with_caller("caller-1");
        let srv = srv.with_workspace_api_timeout(std::time::Duration::from_millis(400));
        let hold = Arc::new(tokio::sync::Mutex::new(()));
        *api.agent_is_retired_hold.lock().unwrap() = Some(hold.clone());
        let guard = hold.lock().await;

        let resp = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            call(
                &srv,
                "return await ws.agent.send('agent-target', 'hello', 'queue');",
            ),
        )
        .await
        .expect("send must return before the test-level fail-safe");
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        let t = text(&resp);
        assert!(
            t.contains("user-msg-") && t.contains("agent-target"),
            "timeout error must name the pre-minted message id and target: {t}"
        );
        assert!(
            api.agent_send_calls.lock().unwrap().is_empty(),
            "the send is still parked behind the held retired read"
        );

        drop(guard);
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            api.agent_send_landed.notified(),
        )
        .await
        .expect("the send must land after the retired read is released");
        let calls = api.agent_send_calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 1, "exactly one enqueue: {calls:?}");
        assert_eq!(calls[0].0, "agent-target");
        assert_eq!(calls[0].1, "hello");
        let ids = api.agent_send_message_ids.lock().unwrap().clone();
        let id = ids[0].clone().expect("pre-minted id passed through");
        assert!(t.contains(&id), "error named the id that landed: {t}");
    }

    /// Control for the deferred retired read: a retired caller's `send` and
    /// `sendToTask` are still refused through the spawned path — the same
    /// retired error every other frame gets, and nothing is enqueued.
    #[tokio::test]
    async fn agent_send_from_retired_caller_refuses_without_enqueue() {
        let (srv, api) = server_with_caller("caller-1");
        api.retired_agent_ids
            .lock()
            .unwrap()
            .push("caller-1".to_string());

        let resp = call(
            &srv,
            "return await ws.agent.send('agent-target', 'hello', 'queue');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        assert!(text(&resp).contains("retired"), "{}", text(&resp));
        assert!(api.agent_send_calls.lock().unwrap().is_empty());

        let resp = call(
            &srv,
            "return await ws.agent.sendToTask('task-1', 'hello', 'queue');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        assert!(text(&resp).contains("retired"), "{}", text(&resp));
        assert!(api.agent_send_to_task_calls.lock().unwrap().is_empty());
    }

    /// intent-hq/intent#5387: the send's wait is bounded by the eval budget's
    /// REMAINING time, not a fresh full budget. An earlier host frame in the
    /// same eval (`getQueue`, held by the test) spends 1.8 s of a 3 s budget
    /// before the send starts. A full-budget wait (3 s − 1.5 s margin) would
    /// end at 3.3 s — past the eval timeout — and the caller would get the
    /// generic timeout instead of the in-flight id; the remaining-time wait
    /// (1.2 s − 0.6 s margin) returns the named error inside the budget, and
    /// the send still lands once released.
    #[tokio::test]
    async fn agent_send_after_budget_partly_spent_still_names_in_flight_id() {
        let (srv, api) = server_with_caller("caller-1");
        let srv = srv.with_workspace_api_timeout(std::time::Duration::from_secs(3));
        let queue_hold = Arc::new(tokio::sync::Mutex::new(()));
        *api.agent_get_queue_hold.lock().unwrap() = Some(queue_hold.clone());
        let send_hold = Arc::new(tokio::sync::Mutex::new(()));
        *api.agent_send_hold.lock().unwrap() = Some(send_hold.clone());
        let queue_guard = queue_hold.lock().await;
        let send_guard = send_hold.lock().await;

        // Elapsed eval time is the condition under test: nothing observable
        // stands in for the wall clock, so the earlier frame is held for a
        // fixed slice of the budget before it is released.
        let spend_budget_then_release = async move {
            tokio::time::sleep(std::time::Duration::from_millis(1800)).await;
            drop(queue_guard);
        };
        let (resp, ()) = tokio::join!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(8)),
                call(
                    &srv,
                    "await ws.agent.getQueue('agent-target'); \
                     return await ws.agent.send('agent-target', 'hello', 'queue');",
                ),
            ),
            spend_budget_then_release,
        );
        let resp = resp.expect("send must return before the test-level fail-safe");
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        let t = text(&resp);
        assert!(
            t.contains("user-msg-") && t.contains("agent-target"),
            "the in-flight error must still name the id when budget was already spent: {t}"
        );
        assert!(
            api.agent_send_calls.lock().unwrap().is_empty(),
            "the send is still parked behind the held enqueue"
        );

        drop(send_guard);
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            api.agent_send_landed.notified(),
        )
        .await
        .expect("the send must land after the enqueue is released");
        let calls = api.agent_send_calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 1, "exactly one enqueue: {calls:?}");
        let ids = api.agent_send_message_ids.lock().unwrap().clone();
        let id = ids[0].clone().expect("pre-minted id passed through");
        assert!(t.contains(&id), "error named the id that landed: {t}");
    }

    /// intent-hq/intent#5387: once the binding has returned the in-flight
    /// error, the detached send's eventual outcome must stay observable. The
    /// error must describe an UNCONFIRMED attempt (no delivery guarantee),
    /// and a send that then FAILS is logged as a WARN naming the pre-minted
    /// id and the failure, not silently dropped with the `JoinHandle`.
    #[tokio::test]
    async fn agent_send_late_failure_after_timeout_is_logged_not_swallowed() {
        let capture = crate::tests::WarnCapture::default();
        let _subscriber = capture.set_as_default();
        let (srv, api) = server_with_caller("caller-1");
        let srv = srv.with_workspace_api_timeout(std::time::Duration::from_millis(400));
        let hold = Arc::new(tokio::sync::Mutex::new(()));
        *api.agent_send_hold.lock().unwrap() = Some(hold.clone());
        *api.agent_send_error.lock().unwrap() = Some("store pool exhausted".to_string());
        let guard = hold.lock().await;

        let resp = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            call(
                &srv,
                "return await ws.agent.send('agent-target', 'hello', 'queue');",
            ),
        )
        .await
        .expect("send must return before the test-level fail-safe");
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        let t = text(&resp);
        assert!(
            t.contains("UNCONFIRMED") && t.contains("fail late"),
            "the in-flight error must not promise delivery: {t}"
        );
        assert!(
            !t.contains("is not lost"),
            "the in-flight error must not guarantee the message survives: {t}"
        );
        let ids = api.agent_send_message_ids.lock().unwrap().clone();
        let id = ids[0].clone().expect("pre-minted id passed through");
        assert!(t.contains(&id), "{t}");

        drop(guard);
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            api.agent_send_landed.notified(),
        )
        .await
        .expect("the send must reach the op after release");
        // The late outcome is logged by a follower task that runs once the
        // detached send resolves; on this current-thread runtime a bounded
        // number of yields lets it run.
        let mut lines = Vec::new();
        for _ in 0..200 {
            lines = capture.lines();
            if !lines.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            lines.iter().any(|l| l.contains(&id)
                && l.contains("store pool exhausted")
                && l.contains("FAILED")),
            "late failure must be logged under the message id: {lines:?}"
        );
    }

    /// intent-hq/intent#5387: outcome observation must not depend on the
    /// waiter reaching its own timeout branch. The caller task — standing in
    /// for the host future the eval-timeout drop cancels — is ABORTED while
    /// the send is still held; the send then fails late, and the failure
    /// must still be logged under the send label.
    #[tokio::test]
    async fn agent_send_caller_dropped_mid_wait_still_logs_late_failure() {
        use crate::mcp_server::bindings::{agent::spawn_send_within_budget, EvalBudget};
        let capture = crate::tests::WarnCapture::default();
        let _subscriber = capture.set_as_default();
        let hold = Arc::new(tokio::sync::Mutex::new(()));
        let guard = hold.lock().await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let op = {
            let hold = hold.clone();
            let entered = entered.clone();
            async move {
                entered.notify_one();
                drop(hold.lock_owned().await);
                Err::<Value, String>("store pool exhausted".to_string())
            }
        };
        let caller = tokio::spawn(spawn_send_within_budget(
            EvalBudget::starting_now(std::time::Duration::from_secs(30)),
            "messageId user-msg-dropped to agent-target".to_string(),
            op,
            |_| "in flight".to_string(),
        ));
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            entered.notified(),
        )
        .await
        .expect("the send op must start behind the hold");
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert!(capture.lines().is_empty(), "nothing to log while held");

        drop(guard);
        let mut lines = Vec::new();
        for _ in 0..200 {
            lines = capture.lines();
            if !lines.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            lines.iter().any(|l| l.contains("user-msg-dropped")
                && l.contains("store pool exhausted")
                && l.contains("FAILED")),
            "late failure must be logged although the waiter was dropped: {lines:?}"
        );
    }

    /// intent-hq/intent#5387: a late single-pending-message refusal is logged
    /// as a non-delivery with bounded metadata — the pending id and queue
    /// count — never the refusal's `queue` payload with its message previews.
    #[tokio::test]
    async fn agent_send_late_refusal_logs_outcome_without_queue_content() {
        let capture = crate::tests::WarnCapture::default();
        let _subscriber = capture.set_as_default();
        let (srv, api) = server_with_caller("caller-1");
        let srv = srv.with_workspace_api_timeout(std::time::Duration::from_millis(400));
        *api.queue_entries.lock().unwrap() = vec![json!({
            "id": "q-pending-1",
            "content": "SENTINEL-QUEUED-BODY",
            "queuedAt": "2026-01-01T00:00:00Z",
            "position": 0,
            "messageMetadata": { "fromAgentId": "caller-1", "fromAgentName": "Caller" },
        })];
        let hold = Arc::new(tokio::sync::Mutex::new(()));
        *api.agent_get_queue_hold.lock().unwrap() = Some(hold.clone());
        let guard = hold.lock().await;

        let resp = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            call(
                &srv,
                "return await ws.agent.send('agent-target', 'hello', 'queue');",
            ),
        )
        .await
        .expect("send must return before the test-level fail-safe");
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        let t = text(&resp);
        let id = t
            .split_whitespace()
            .find(|w| w.starts_with("user-msg-"))
            .map(|w| {
                w.trim_end_matches(|c: char| !c.is_ascii_alphanumeric())
                    .to_string()
            })
            .expect("in-flight error names the pre-minted id");

        drop(guard);
        let mut lines = Vec::new();
        for _ in 0..200 {
            lines = capture.lines();
            if !lines.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        let line = lines
            .iter()
            .find(|l| l.contains(&id))
            .unwrap_or_else(|| panic!("late refusal must be logged under the id: {lines:?}"));
        assert!(line.contains("WITHOUT delivering"), "{line}");
        assert!(
            line.contains("q-pending-1") && line.contains("queueLength"),
            "{line}"
        );
        assert!(
            !line.contains("SENTINEL-QUEUED-BODY"),
            "queued message content must not reach the log: {line}"
        );
        assert!(
            api.agent_send_calls.lock().unwrap().is_empty(),
            "a refusal enqueues nothing"
        );
    }

    /// Omitted `priority` defaults to INTERRUPT delivery: the binding
    /// resolves the absent argument to `"interrupt"` before hitting the
    /// service layer (binding-local — wire RPC defaults are untouched).
    #[tokio::test]
    async fn agent_send_omitted_priority_defaults_to_interrupt() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.agent_send_calls.lock().unwrap();
        assert_eq!(calls[0].2.as_deref(), Some("interrupt"));
    }

    /// A `null` priority is the same as omitting it — interrupt delivery.
    #[tokio::test]
    async fn agent_send_null_priority_defaults_to_interrupt() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi', null);").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.agent_send_calls.lock().unwrap();
        assert_eq!(calls[0].2.as_deref(), Some("interrupt"));
    }

    /// `priority: "queue"` is the explicit opt-out: it maps to the
    /// non-interrupt `"normal"` so the send queues if the target is busy.
    #[tokio::test]
    async fn agent_send_priority_queue_opts_out_of_interrupt() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi', 'queue');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.agent_send_calls.lock().unwrap();
        assert_eq!(calls[0].2.as_deref(), Some("normal"));
    }

    /// `sendToTask` shares the interrupt-by-default resolution and the
    /// `"queue"` opt-out.
    #[tokio::test]
    async fn agent_send_to_task_priority_defaults_and_queue_opt_out() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.sendToTask('tn-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let resp = call(
            &srv,
            "return await ws.agent.sendToTask('tn-1', 'hi', 'queue');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let resp = call(
            &srv,
            "return await ws.agent.sendToTask('tn-1', 'hi', 'interrupt');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.agent_send_to_task_calls.lock().unwrap();
        assert_eq!(calls[0].2.as_deref(), Some("interrupt"));
        assert_eq!(calls[1].2.as_deref(), Some("normal"));
        assert_eq!(calls[2].2.as_deref(), Some("interrupt"));
    }

    /// Agent steer (PROTOCOL §5.5): an omitted priority steers a busy
    /// steerable target and interrupts a busy target that cannot steer or
    /// an idle one.
    #[tokio::test]
    async fn agent_send_default_steers_a_busy_steerable_target() {
        let (srv, api) = server();
        api.busy_agents
            .lock()
            .unwrap()
            .extend(["a-1".to_string(), "a-2".to_string()]);
        api.steerable_agents
            .lock()
            .unwrap()
            .extend(["a-1".to_string(), "a-3".to_string()]);
        for target in ["a-1", "a-2", "a-3"] {
            let resp = call(
                &srv,
                &format!("return await ws.agent.send('{target}', 'hi');"),
            )
            .await;
            assert_eq!(resp["result"]["isError"], json!(false), "{target}");
        }
        let resp = call(
            &srv,
            "return await ws.agent.send('a-1', 'hi', 'interrupt');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let resp = call(&srv, "return await ws.agent.send('a-2', 'hi', 'steer');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.agent_send_calls.lock().unwrap();
        let priorities: Vec<_> = calls.iter().map(|c| c.2.as_deref()).collect();
        assert_eq!(
            priorities,
            [
                Some("steer"),
                Some("interrupt"),
                Some("interrupt"),
                Some("interrupt"),
                Some("steer"),
            ]
        );
    }

    /// A default steer that loses the race with the provider stopping is
    /// retried once as an interrupt; an explicit steer surfaces the refusal.
    #[tokio::test]
    async fn agent_send_default_steer_falls_back_to_interrupt_when_refused() {
        let (srv, api) = server();
        api.busy_agents.lock().unwrap().push("a-1".to_string());
        api.steerable_agents.lock().unwrap().push("a-1".to_string());
        *api.steer_unsupported_once.lock().unwrap() = true;
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        {
            let calls = api.agent_send_calls.lock().unwrap();
            let priorities: Vec<_> = calls.iter().map(|c| c.2.as_deref()).collect();
            assert_eq!(priorities, [Some("steer"), Some("interrupt")]);
        }
        *api.steer_unsupported_once.lock().unwrap() = true;
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi', 'steer');").await;
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        assert!(text(&resp).contains("cannot be steered"), "{resp}");
    }

    /// `sendToTask` resolves the default against the task's assignee.
    #[tokio::test]
    async fn agent_send_to_task_default_steers_a_busy_steerable_assignee() {
        let (srv, api) = server();
        *api.task_assignee.lock().unwrap() = Some("a-1".to_string());
        api.busy_agents.lock().unwrap().push("a-1".to_string());
        api.steerable_agents.lock().unwrap().push("a-1".to_string());
        let resp = call(&srv, "return await ws.agent.sendToTask('tn-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        api.steerable_agents.lock().unwrap().clear();
        let resp = call(&srv, "return await ws.agent.sendToTask('tn-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.agent_send_to_task_calls.lock().unwrap();
        assert_eq!(calls[0].2.as_deref(), Some("steer"));
        assert_eq!(calls[1].2.as_deref(), Some("interrupt"));
    }

    #[tokio::test]
    async fn agent_send_with_caller_registers_sub1_watch() {
        let (srv, api) = server_with_caller("caller-1");
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["subscriptionId"], json!("sender-watch-1"));
        let calls = api.watch_sender_calls.lock().unwrap();
        assert_eq!(calls[0], ("caller-1".to_string(), "a-1".to_string()));
    }

    #[tokio::test]
    async fn agent_send_without_caller_skips_sub1_watch() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.send('a-1', 'hi');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert!(v
            .get("subscriptionId")
            .is_none_or(serde_json::Value::is_null));
        assert!(api.watch_sender_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn agent_send_missing_message_surfaces_reference_error() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.agent.send('a-1');").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("message is required"));
    }

    /// The bindings pass explicit `messageMetadata` through untouched and
    /// add no sender of their own: the service names the bound caller
    /// (`attribute_turn_sender`, covered by intent-services
    /// `sender_attribution_tests`), so a binding cannot attach half of it.
    #[tokio::test]
    async fn agent_sends_pass_explicit_metadata_through_untagged() {
        for (caller, script, explicit) in [
            (true, "return await ws.agent.send('a-1', 'hi');", None),
            (
                true,
                "return await ws.agent.send('a-1', 'hi', null, { type: 'custom', fromAgentId: 'agent-victim' });",
                Some(json!({ "type": "custom", "fromAgentId": "agent-victim" })),
            ),
            (false, "return await ws.agent.send('a-1', 'hi');", None),
            (true, "return await ws.agent.create('child', 'go');", None),
            (
                true,
                "return await ws.agent.create('child', 'go', { messageMetadata: { type: 'custom' } });",
                Some(json!({ "type": "custom" })),
            ),
        ] {
            let (srv, api) = if caller {
                server_with_caller("caller-1")
            } else {
                server()
            };
            let resp = call(&srv, script).await;
            assert_eq!(resp["result"]["isError"], json!(false), "{script}");
            let calls = api.agent_send_calls.lock().unwrap();
            assert_eq!(calls[0].3, explicit, "{script}");
        }
        for (caller, script, explicit) in [
            (
                true,
                "return await ws.agent.sendToTask('tn-1', 'hi');",
                None,
            ),
            (
                true,
                "return await ws.agent.sendToTask('tn-1', 'hi', null, { type: 'custom' });",
                Some(json!({ "type": "custom" })),
            ),
            (
                false,
                "return await ws.agent.sendToTask('tn-1', 'hi');",
                None,
            ),
        ] {
            let (srv, api) = if caller {
                server_with_caller("caller-1")
            } else {
                server()
            };
            let resp = call(&srv, script).await;
            assert_eq!(resp["result"]["isError"], json!(false), "{script}");
            let calls = api.agent_send_to_task_calls.lock().unwrap();
            assert_eq!(calls[0].3, explicit, "{script}");
        }
        for (caller, script, explicit) in [
            (
                true,
                "return await ws.agent.wakeOrCreate('tn-1', 'ctx');",
                None,
            ),
            (
                true,
                "return await ws.agent.wakeOrCreate('tn-1', 'ctx', null, { type: 'custom' });",
                Some(json!({ "type": "custom" })),
            ),
            (
                false,
                "return await ws.agent.wakeOrCreate('tn-1', 'ctx');",
                None,
            ),
        ] {
            let (srv, api) = if caller {
                server_with_caller("caller-1")
            } else {
                server()
            };
            let resp = call(&srv, script).await;
            assert_eq!(resp["result"]["isError"], json!(false), "{script}");
            let calls = api.agent_wake_or_create_calls.lock().unwrap();
            assert_eq!(calls[0].3, explicit, "{script}");
        }
    }

    /// `wakeOrCreate` reads the caller once, for the depth guard; `runsOn`
    /// reads the woken agent separately.
    #[tokio::test]
    async fn agent_wake_or_create_reads_the_caller_once() {
        let (srv, api) = server_with_caller("caller-1");
        let resp = call(&srv, "return await ws.agent.wakeOrCreate('tn-1', 'ctx');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(
            *api.agent_get_calls.lock().unwrap(),
            vec!["caller-1".to_string(), "agent-woken".to_string()]
        );
    }

    /// The three-arg `wakeOrCreate` form stays green: `model` still threads
    /// through.
    #[tokio::test]
    async fn agent_wake_or_create_three_arg_form_threads_model() {
        let (srv, api) = server_with_caller("caller-1");
        let resp = call(
            &srv,
            "return await ws.agent.wakeOrCreate('tn-1', 'ctx', 'opus');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.agent_wake_or_create_calls.lock().unwrap();
        assert_eq!(calls[0].2.as_deref(), Some("opus"));
    }

    /// `placement` reaches every create seam unchanged; `null` and invalid
    /// objects are refused before any call; a remote create reports its
    /// node and launch notice.
    #[tokio::test]
    async fn placement_is_threaded_through_create_delegate_and_wake_or_create() {
        let (srv, api) = server_with_caller("caller-1");
        let resp = call(
            &srv,
            "return await ws.agent.create('n', 'go', { placement: { target: 'remote', os: 'macos' } });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("\"nodeName\": \"Mac\"") || text.contains("\"nodeName\":\"Mac\""),
            "{text}"
        );
        assert!(text.contains("not carried"), "{text}");
        let resp = call(
            &srv,
            "return await ws.agent.delegate({ taskNoteId: 't-1', placement: { arch: 'aarch64' } });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        let resp = call(
            &srv,
            "return await ws.agent.wakeOrCreate('tn-1', 'ctx', undefined, undefined, undefined, { create: { placement: { target: 'remote' } } });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        let resp = call(&srv, "return await ws.agent.wakeOrCreate('tn-2', 'ctx');").await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        assert_eq!(
            *api.placements.lock().unwrap(),
            vec![
                ("create", Some(json!({"target": "remote", "os": "macos"}))),
                ("delegate", Some(json!({"arch": "aarch64"}))),
                ("wakeOrCreate", Some(json!({"target": "remote"}))),
                ("wakeOrCreate", None),
            ]
        );

        for code in [
            "return await ws.agent.create('n', 'go', { placement: null });",
            "return await ws.agent.create('n', 'go', { placement: { node: 'x' } });",
            "return await ws.agent.delegate({ taskNoteId: 't-1', placement: { os: 'windows' } });",
            "return await ws.agent.wakeOrCreate('tn-1', 'ctx', undefined, undefined, undefined, { placement: {} });",
        ] {
            let resp = call(&srv, code).await;
            assert_eq!(resp["result"]["isError"], json!(true), "{code}: {resp}");
        }
        assert_eq!(
            api.placements.lock().unwrap().len(),
            4,
            "refused before any call"
        );
    }

    /// A placement member beside `placement`, or any unknown option, is
    /// refused before any create seam runs, naming the fix.
    #[tokio::test]
    async fn misplaced_and_unknown_create_options_are_refused() {
        let (srv, api) = server_with_caller("caller-1");
        for (code, expected) in [
            (
                "return await ws.agent.create('n', 'go', { target: 'remote' });",
                "`target` belongs inside `placement`",
            ),
            (
                "return await ws.agent.create('n', 'go', { nodeId: 'mac', placement: {} });",
                "`nodeId` belongs inside `placement`",
            ),
            (
                "return await ws.agent.create('n', 'go', { topLevel: true, os: 'macos' });",
                "`os` belongs inside `placement`",
            ),
            (
                "return await ws.agent.create('n', 'go', { createLinkedNote: true });",
                "unknown option `createLinkedNote` for ws.agent.create",
            ),
            (
                "return await ws.agent.delegate({ taskNoteId: 't-1', target: 'e2b' });",
                "`target` belongs inside `placement`",
            ),
            (
                "return await ws.agent.delegate({ taskNoteId: 't-1', machine: 'mac' });",
                "unknown option `machine` for ws.agent.delegate",
            ),
            (
                "return await ws.agent.delegate({ tasks: [{ taskNoteId: 't-1', arch: 'aarch64' }] });",
                "`arch` belongs inside `placement`",
            ),
            (
                "return await ws.agent.wakeOrCreate('tn-1', 'ctx', undefined, undefined, undefined, { create: { target: 'remote' } });",
                "`target` belongs inside `placement`",
            ),
            (
                "return await ws.agent.wakeOrCreate('tn-1', 'ctx', undefined, undefined, undefined, { create: { nmae: 'x' } });",
                "unknown option `nmae` for wakeOrCreate options.create",
            ),
        ] {
            let resp = call(&srv, code).await;
            assert_eq!(resp["result"]["isError"], json!(true), "{code}: {resp}");
            let text = resp["result"]["content"][0]["text"].as_str().unwrap_or_default();
            assert!(text.contains(expected), "{code}: {text}");
        }
        assert!(api.placements.lock().unwrap().is_empty());
        assert!(api.agent_delegate_calls.lock().unwrap().is_empty());
    }

    /// Create, delegate and wakeOrCreate results say where the agent runs.
    #[tokio::test]
    async fn create_results_say_where_the_agent_runs() {
        let (srv, api) = server_with_caller("caller-1");
        let resp = call(&srv, "return await ws.agent.create('n', 'go');").await;
        let text = resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_default();
        assert!(
            text.contains("\"runsOn\":{\"target\":\"local\"}")
                || text.contains("\"target\": \"local\""),
            "{text}"
        );
        api.e2b_agent_ids
            .lock()
            .unwrap()
            .push("agent-woken".to_string());
        let resp = call(
            &srv,
            "const r = await ws.agent.wakeOrCreate('tn-1', 'ctx'); return JSON.stringify(r.runsOn);",
        )
        .await;
        let text = resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_default();
        assert!(text.contains("e2b") && text.contains("node-e2b"), "{text}");
    }

    /// A placed agent whose machine is not bound yet (an E2B sandbox still
    /// starting, a remote machine not yet chosen) reports its placement
    /// target, never `local`, and omits the unknown node.
    #[tokio::test]
    async fn create_results_report_the_placement_before_the_machine_is_bound() {
        let (srv, api) = server_with_caller("caller-1");
        let runs_on = |resp: Value| -> Value {
            let text = resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or_default();
            serde_json::from_str(text).unwrap_or_else(|_| panic!("{resp}"))
        };
        api.unbound_placed_agents.lock().unwrap().extend([
            (
                "child-1".to_string(),
                json!({ "target": "e2b", "cloudMachineId": "box" }),
            ),
            ("agent-woken".to_string(), json!({ "target": "remote" })),
        ]);
        for code in [
            "const r = await ws.agent.create('n', 'go', { placement: { target: 'e2b', cloudMachineId: 'box' } }); return r.runsOn;",
            "const r = await ws.agent.create('n', 'go', { topLevel: true, placement: { target: 'e2b', cloudMachineId: 'box' } }); return r.runsOn;",
            "const r = await ws.agent.delegate({ taskNoteId: 't-1', placement: { target: 'e2b', cloudMachineId: 'box' } }); return r.runsOn;",
            "const r = await ws.agent.delegate({ tasks: [{ taskNoteId: 't-1', placement: { target: 'e2b', cloudMachineId: 'box' } }] }); return r.tasks[0].runsOn;",
        ] {
            assert_eq!(
                runs_on(call(&srv, code).await),
                json!({ "target": "e2b" }),
                "{code}"
            );
        }
        let resp = call(
            &srv,
            "const r = await ws.agent.wakeOrCreate('tn-1', 'ctx'); return r.runsOn;",
        )
        .await;
        assert_eq!(runs_on(resp), json!({ "target": "remote" }));

        api.unbound_placed_agents.lock().unwrap().clear();
        let resp = call(
            &srv,
            "const r = await ws.agent.create('n', 'go'); return r.runsOn;",
        )
        .await;
        assert_eq!(runs_on(resp), json!({ "target": "local" }));
        api.unbound_placed_agents
            .lock()
            .unwrap()
            .push(("child-1".to_string(), json!({ "target": "local" })));
        let resp = call(
            &srv,
            "const r = await ws.agent.create('n', 'go', { placement: { target: 'local' } }); return r.runsOn;",
        )
        .await;
        assert_eq!(runs_on(resp), json!({ "target": "local" }));
    }

    /// `ws.agent.stop` / `ws.agent.delete` reach the service as the caller,
    /// with the target and mode; extra options are refused.
    #[tokio::test]
    async fn stop_and_delete_end_a_sub_agent_as_the_caller() {
        let (srv, api) = server_with_caller("caller-1");
        let resp = call(
            &srv,
            "await ws.agent.stop('agent-c', { reason: 'done' }); return await ws.agent.delete('agent-d');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
        assert!(
            resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .contains("deleted"),
            "{resp}"
        );
        assert_eq!(
            *api.end_descendant_calls.lock().unwrap(),
            vec![
                (
                    "caller-1".into(),
                    "agent-c".into(),
                    false,
                    Some("done".into())
                ),
                ("caller-1".into(), "agent-d".into(), true, None),
            ]
        );
        for code in [
            "return await ws.agent.stop();",
            "return await ws.agent.stop('agent-c', { force: true });",
        ] {
            let resp = call(&srv, code).await;
            assert_eq!(resp["result"]["isError"], json!(true), "{code}: {resp}");
        }
        assert_eq!(api.end_descendant_calls.lock().unwrap().len(), 2);
    }

    /// `ws.help("agent")` appends the daemon's live placement discovery when
    /// it has an execution node, and nothing otherwise.
    #[tokio::test]
    async fn agent_help_includes_live_placement_discovery() {
        let (srv, api) = server_with_caller("caller-1");
        let resp = call(&srv, "return await ws.help('agent');").await;
        let plain = resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(!plain.contains("Remote placement"), "{plain}");
        *api.placement_help.lock().unwrap() =
            Some("Remote placement (experimental): node \"Mac\"".into());
        let resp = call(&srv, "return await ws.help('agent');").await;
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("Remote placement (experimental)"), "{text}");
        let resp = call(&srv, "return await ws.help('note');").await;
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(!text.contains("Remote placement"), "{text}");

        // Remote agents start from a git commit: a plain folder (§5.1)
        // never lists placement.
        *api.plain_folder.lock().unwrap() = true;
        let resp = call(&srv, "return await ws.help('agent');").await;
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(!text.contains("Remote placement"), "{text}");
    }

    /// `ws.agent.machineModels` exists only where the backend serves
    /// `remoteMachines.models`, and maps `(nodeId?, { provider?, model? })`
    /// (or the options object alone) onto its params. Through the `ws.*`
    /// guard, an absent binding fails with an explanation instead of a
    /// closest-match guess, and the installed one is the real binding.
    #[tokio::test]
    async fn machine_models_follows_the_capability_and_maps_its_arguments() {
        let (srv, api) = server_with_caller("caller-1");
        let resp = call(&srv, "return 'machineModels' in ws.agent;").await;
        assert_eq!(text(&resp), "false", "{resp}");
        let resp = call(&srv, "return await ws.agent.machineModels('m-1');").await;
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        assert!(
            text(&resp).contains("this daemon does not serve remote machine model lookups"),
            "{resp}"
        );
        assert!(api.machine_models_calls.lock().unwrap().is_empty());

        *api.machine_models.lock().unwrap() = true;
        let resp = call(&srv, "return 'machineModels' in ws.agent;").await;
        assert_eq!(text(&resp), "true", "{resp}");
        for code in [
            "return await ws.agent.machineModels();",
            "return await ws.agent.machineModels('m-1');",
            "return await ws.agent.machineModels('m-1', { provider: 'codex', model: 'gpt-5' });",
            "return await ws.agent.machineModels({ model: 'opus' });",
            "return await ws.agent.machineModels(undefined, { provider: 'codex' });",
        ] {
            let resp = call(&srv, code).await;
            assert_eq!(resp["result"]["isError"], json!(false), "{code}: {resp}");
        }
        assert_eq!(
            *api.machine_models_calls.lock().unwrap(),
            vec![
                json!({}),
                json!({ "nodeId": "m-1" }),
                json!({ "nodeId": "m-1", "provider": "codex", "model": "gpt-5" }),
                json!({ "model": "opus" }),
                json!({ "provider": "codex" }),
            ]
        );
        let resp = call(&srv, "return await ws.agent.machineModels(7);").await;
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        assert!(text(&resp).contains("nodeId must be a string"), "{resp}");
    }

    #[tokio::test]
    async fn agent_delegate_threads_wait_mode_and_caller() {
        let (srv, api) = server_with_caller("coord-1");
        let resp = call(
            &srv,
            "return await ws.agent.delegate({ taskNoteId: 't-1', waitMode: 'after_all' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(
            v["link"],
            json!("intent://local/amber-forest/agent/child-1")
        );
        assert_eq!(
            v["markdownLink"],
            json!("[child](intent://local/amber-forest/agent/child-1)")
        );
        let calls = api.agent_delegate_calls.lock().unwrap();
        assert_eq!(calls[0].0.as_deref(), Some("after_all"));
        assert_eq!(calls[0].1.as_deref(), Some("coord-1"));
    }

    #[tokio::test]
    async fn agent_delegate_rejects_non_string_task_note_id() {
        let (srv, api) = server_with_caller("coord-1");
        let resp = call(
            &srv,
            "return await ws.agent.delegate({ taskNoteId: 123, specialist: 'pr-reviewer' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true), "{resp}");
        assert!(
            text(&resp).contains("taskNoteId must be a string"),
            "{resp}"
        );
        assert!(api.agent_delegate_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn agent_create_batch_delegate_wake_and_list_include_links() {
        let (srv, _api) = server_with_caller("coord-1");

        let created = body(&call(&srv, "return await ws.agent.create('Worker', 'do it');").await);
        let created_id = created["agentId"].as_str().unwrap();
        assert_eq!(
            created["link"],
            format!("intent://local/amber-forest/agent/{created_id}")
        );
        assert!(created["markdownLink"]
            .as_str()
            .unwrap()
            .ends_with(&format!(
                "](intent://local/amber-forest/agent/{created_id})"
            )));

        let batch = body(&call(&srv, "return await ws.agent.delegate({ tasks: ['t-1'] });").await);
        assert!(batch.get("link").is_none());
        assert_eq!(
            batch["tasks"][0]["link"],
            json!("intent://local/amber-forest/agent/child-1")
        );
        assert_eq!(
            batch["tasks"][0]["markdownLink"],
            json!("[Agent](intent://local/amber-forest/agent/child-1)")
        );

        let woken = body(&call(&srv, "return await ws.agent.wakeOrCreate('tn-1', 'go');").await);
        assert_eq!(
            woken["link"],
            json!("intent://local/amber-forest/agent/agent-woken")
        );
        assert_eq!(
            woken["markdownLink"],
            json!("[Agent](intent://local/amber-forest/agent/agent-woken)")
        );

        let list = body(&call(&srv, "return await ws.agent.list();").await);
        for row in list.as_array().unwrap() {
            let id = row["id"].as_str().unwrap();
            assert_eq!(
                row["link"],
                format!("intent://local/amber-forest/agent/{id}")
            );
            assert!(row["markdownLink"]
                .as_str()
                .unwrap()
                .ends_with(&format!("](intent://local/amber-forest/agent/{id})")));
        }
    }

    #[tokio::test]
    async fn agent_subscribe_missing_event_types_surfaces_error() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.agent.subscribe();").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("eventTypes is required"));
    }

    #[tokio::test]
    async fn agent_subscribe_forwards_options() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.agent.subscribe(['agent:idle'], { excludeSelf: false, batchWindow: 250 });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.agent_subscribe_calls.lock().unwrap();
        assert_eq!(calls[0].0, vec!["agent:idle".to_string()]);
        assert_eq!(calls[0].1, Some(false));
        assert_eq!(calls[0].2, Some(250));
    }

    #[tokio::test]
    async fn agent_unsubscribe_returns_subscription_id() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.unsubscribe('sub-9');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["subscriptionId"], json!("sub-9"));
        assert_eq!(v["ok"], json!(true));
        assert_eq!(api.agent_unsubscribe_calls.lock().unwrap()[0], "sub-9");
    }

    /// monorepo#1229: `ws.agent.unwatch()` with a missing or empty argument
    /// fails the required-parameter validation instead of reaching the
    /// service with an empty subscriptionId.
    #[tokio::test]
    async fn agent_unwatch_missing_or_empty_argument_errors() {
        let (srv, _api) = server_with_caller("caller-1");
        for script in [
            "return await ws.agent.unwatch();",
            "return await ws.agent.unwatch('');",
        ] {
            let resp = call(&srv, script).await;
            assert_eq!(resp["result"]["isError"], json!(true), "script: {script}");
            assert!(
                text(&resp).contains("subscriptionId or agentId is required"),
                "script: {script}, text: {}",
                text(&resp)
            );
        }
    }

    #[tokio::test]
    async fn agent_report_to_parent_threads_caller() {
        let (srv, api) = server_with_caller("child-99");
        let resp = call(&srv, "return await ws.agent.reportToParent('done');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(
            api.report_to_parent_calls.lock().unwrap()[0].as_deref(),
            Some("child-99")
        );
    }

    #[tokio::test]
    async fn agent_report_to_parent_missing_report_errors() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.agent.reportToParent();").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("report is required"));
    }

    #[tokio::test]
    async fn agent_request_discussion_threads_caller_kind_and_reason() {
        let (srv, api) = server_with_caller("child-7");
        let resp = call(
            &srv,
            "return await ws.agent.requestDiscussion('need input');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(v["kind"], json!("discussion"));
        assert_eq!(v["reason"], json!("need input"));
        assert_eq!(
            api.request_attention_calls.lock().unwrap()[0],
            (
                "discussion".to_string(),
                "need input".to_string(),
                Some("child-7".to_string())
            )
        );
    }

    #[tokio::test]
    async fn agent_report_blocker_threads_caller_kind_and_reason() {
        let (srv, api) = server_with_caller("child-8");
        let resp = call(
            &srv,
            "return await ws.agent.reportBlocker('sandbox is broken');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(v["kind"], json!("blocker"));
        assert_eq!(v["reason"], json!("sandbox is broken"));
        assert_eq!(
            api.request_attention_calls.lock().unwrap()[0],
            (
                "blocker".to_string(),
                "sandbox is broken".to_string(),
                Some("child-8".to_string())
            )
        );
    }

    #[tokio::test]
    async fn agent_request_discussion_missing_reason_errors() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.requestDiscussion();").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("reason is required"));
        assert!(api.request_attention_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn agent_report_blocker_missing_reason_errors() {
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.agent.reportBlocker();").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("reason is required"));
        assert!(api.request_attention_calls.lock().unwrap().is_empty());
    }

    /// A bridge with `peerAgents` enabled by default, so the
    /// `retire` binding is installed and dispatchable.
    fn peer_agents_features() -> intent_core::settings_file::AgentFeaturesSettings {
        intent_core::settings_file::AgentFeaturesSettings::default()
    }

    #[tokio::test]
    async fn agent_retire_soft_retires_exactly_the_caller() {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(peer_agents_features())
            .with_caller_agent_id(Some(AgentId::from("agent-self-1")));
        let resp = call(&srv, "return await ws.agent.retire('handing off to peer');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(v["retired"], json!(true));
        assert_eq!(v["retiredAt"], json!("2026-01-01T00:00:00Z"));
        assert_eq!(v["agentId"], json!("agent-self-1"));
        assert_eq!(v["reason"], json!("handing off to peer"));
        // Exactly one SOFT retire, targeting the caller, workspace-scoped,
        // carrying the reason — and no hard delete.
        assert_eq!(
            *api.agent_retire_calls.lock().unwrap(),
            vec![(
                "agent-self-1".to_string(),
                Some("amber-forest".to_string()),
                Some("handing off to peer".to_string())
            )]
        );
        assert!(api.agent_delete_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn agent_retire_reason_is_optional() {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(peer_agents_features())
            .with_caller_agent_id(Some(AgentId::from("agent-self-2")));
        let resp = call(&srv, "return await ws.agent.retire();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["retired"], json!(true));
        assert!(v.get("reason").is_none(), "no reason key when omitted");
        assert_eq!(api.agent_retire_calls.lock().unwrap().len(), 1);
        assert_eq!(api.agent_retire_calls.lock().unwrap()[0].2, None);
    }

    #[tokio::test]
    async fn agent_retire_without_caller_is_rejected() {
        // FE/RPC front door: no caller identity → clear error, no retire.
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(peer_agents_features());
        let resp = call(
            &srv,
            "return await host({ method: 'agent.retire', args: {} });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("retire requires an agent caller identity"));
        assert!(api.agent_retire_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn agent_retire_rejects_extra_positional_arguments() {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(peer_agents_features())
            .with_caller_agent_id(Some(AgentId::from("agent-self-1")));

        for code in [
            "return await ws.agent.retire('agent-082cf248-ce32-4a6e-aeb8-92513d49ec2c', 'done');",
            "return await ws.agent.retire('done', 'extra');",
        ] {
            let resp = call(&srv, code).await;
            assert_eq!(resp["result"]["isError"], json!(true), "code: {code}");
            assert!(
                text(&resp).contains("ws.agent.retire"),
                "expected clear error for `{code}`, got: {}",
                text(&resp)
            );
        }
        assert!(api.agent_retire_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn agent_retire_rejects_agent_id_reason_and_invalid_args_at_binding() {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(peer_agents_features())
            .with_caller_agent_id(Some(AgentId::from("agent-self-1")));

        for code in [
            "return await ws.agent.retire('agent-082cf248-ce32-4a6e-aeb8-92513d49ec2c');",
            "return await ws.agent.retire('  AGENT-082CF248-CE32-4A6E-AEB8-92513D49EC2C  ');",
            "return await ws.agent.retire('agent-self-1');",
            "return await ws.agent.retire({ agentId: 'agent-child' });",
            "return await host({ method: 'agent.retire', args: { agentId: 'agent-child' } });",
        ] {
            let resp = call(&srv, code).await;
            assert_eq!(
                resp["result"]["isError"],
                json!(true),
                "expected rejection for `{code}`, got: {resp}"
            );
        }
        assert!(api.agent_retire_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn agent_retire_child_routes_and_validates_args() {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(intent_core::settings_file::AgentFeaturesSettings {
                peer_agents: false,
                ..Default::default()
            })
            .with_caller_agent_id(Some(AgentId::from("agent-parent")));

        let resp = call(
            &srv,
            "return await ws.agent.retireChild('agent-c', 'done');",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false), "got: {resp}");
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(v["agentId"], json!("agent-c"));
        assert_eq!(v["retired"], json!(true));
        assert_eq!(v["retiredAt"], json!("2026-01-01T00:00:00Z"));
        assert_eq!(v["reason"], json!("done"));

        let resp = call(&srv, "return await ws.agent.retireChild('agent-d');").await;
        assert_eq!(resp["result"]["isError"], json!(false), "got: {resp}");
        let v = body(&resp);
        assert_eq!(v["agentId"], json!("agent-d"));
        assert!(v.get("reason").is_none());

        assert_eq!(
            *api.retire_child_calls.lock().unwrap(),
            vec![
                (
                    "agent-parent".to_string(),
                    "agent-c".to_string(),
                    Some("done".to_string()),
                ),
                ("agent-parent".to_string(), "agent-d".to_string(), None),
            ]
        );

        for bad in [
            "return await ws.agent.retireChild();",
            "return await ws.agent.retireChild('   ');",
            "return await ws.agent.retireChild(123);",
            "return await ws.agent.retireChild('agent-c', 123);",
            "return await ws.agent.retireChild('agent-c', 'done', 'extra');",
            "return await host({ method: 'agent.retireChild', args: { agentId: 'agent-c', force: true } });",
        ] {
            let resp = call(&srv, bad).await;
            assert_eq!(
                resp["result"]["isError"],
                json!(true),
                "expected rejection for `{bad}`, got: {resp}"
            );
        }
        assert_eq!(api.retire_child_calls.lock().unwrap().len(), 2);

        // Without caller identity, agent.retireChild is rejected.
        let no_caller =
            WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"));
        let resp = call(
            &no_caller,
            "return await host({ method: 'agent.retireChild', args: { agentId: 'agent-c' } });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("agent.retireChild is only available to agents"));
        assert_eq!(api.retire_child_calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn retired_caller_is_rejected_at_dispatch() {
        // Same-turn inertness: once the caller's session is marked retired,
        // every subsequent workspace_api host frame from it fails closed —
        // the retiring turn cannot keep acting after the mark lands.
        let api = Arc::new(FakeApi::default());
        api.retired_agent_ids
            .lock()
            .unwrap()
            .push("agent-self-3".to_string());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_caller_agent_id(Some(AgentId::from("agent-self-3")));
        let resp = call(&srv, "return await ws.agent.list();").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("retired"));
        assert_eq!(*api.agent_list_calls.lock().unwrap(), 0);
    }

    #[tokio::test]
    async fn non_retired_caller_passes_dispatch_guard() {
        // Control: a caller whose session is not retired dispatches normally.
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_caller_agent_id(Some(AgentId::from("agent-self-4")));
        let resp = call(&srv, "return await ws.agent.list();").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(*api.agent_list_calls.lock().unwrap(), 1);
    }

    // ================================================================
    // agent.create({ topLevel: true })
    // ================================================================

    /// A bridge with `peerAgents` on and an agent caller — the shape every
    /// functional `create({ topLevel: true })` test starts from (the
    /// gate/prelude layers are covered by the feature-gating tests).
    fn top_level_create_server(caller: &str) -> (WorkspaceMcpServer, Arc<FakeApi>) {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(peer_agents_features())
            .with_caller_agent_id(Some(AgentId::from(caller)));
        (srv, api)
    }

    /// Happy path: the agent is created parentless (independence seam), its
    /// metadata carries `sponsorAgentId` (never `createdByAgentId` /
    /// `parentAgentId`), the persisted `initialMessage` equals the delivered
    /// kickoff (sponsor preamble + caller message), the caller is NOT
    /// auto-subscribed, and the kickoff send is daemon-attributed.
    #[tokio::test]
    async fn agent_create_top_level_creates_independent_parentless_agent() {
        let (srv, api) = top_level_create_server("caller-1");
        let resp = call(
            &srv,
            "return await ws.agent.create('peer', 'go', { topLevel: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["ok"], json!(true));
        assert_eq!(v["agentId"], json!("child-1"));
        assert_eq!(v["id"], json!("child-1"));
        assert_eq!(v["name"], json!("child"));
        assert_eq!(v["sponsorAgentId"], json!("caller-1"));
        assert!(
            v.get("subscriptionId").is_none(),
            "create with topLevel must not report a completion-watch subscription"
        );

        let creates = api.agent_create_calls.lock().unwrap();
        assert_eq!(creates.len(), 1);
        let (name, specialist, parent, idem, metadata, is_background) = &creates[0];
        assert_eq!(name.as_deref(), Some("peer"));
        assert_eq!(*specialist, None);
        assert_eq!(*parent, None, "top-level agent must be created parentless");
        assert!(idem.is_some(), "an idempotency key is always supplied");
        assert_eq!(
            *is_background,
            Some(false),
            "top-level agents default to foreground"
        );
        let md = metadata.as_ref().unwrap();
        assert_eq!(md["sponsorAgentId"], json!("caller-1"));
        assert_eq!(md["isBackground"], json!(false));
        assert!(
            md.get("createdByAgentId").is_none() && md.get("parentAgentId").is_none(),
            "top-level agent metadata must carry no child-linkage fields: {md}"
        );
        let kickoff = md["initialMessage"].as_str().unwrap();
        assert!(
            kickoff.starts_with(
                "[You were spawned as an independent top-level agent by agent-caller-1 (caller-1)"
            ),
            "kickoff must open with the sponsor preamble, got: {kickoff}"
        );
        assert!(
            kickoff.ends_with("]\n\ngo"),
            "caller message follows the preamble"
        );

        // Delivered kickoff == persisted `initialMessage` (parity); the
        // service names the sender.
        let sends = api.agent_send_calls.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].0, "child-1");
        assert_eq!(sends[0].1, kickoff);
        assert_eq!(sends[0].3, None);

        // Independence: no completion watch of any kind for the sponsor.
        assert_eq!(*api.agent_watch_completion_calls.lock().unwrap(), 0);
        assert!(api.watch_sender_calls.lock().unwrap().is_empty());
    }

    /// The `agents.maxTopLevelAgents` cap enforces on the settings value in
    /// its normalized float wire shape (`settings.get` serves numbers as
    /// floats — an integer-only read would silently ignore user overrides
    /// and fall back to the compiled default of 20).
    #[tokio::test]
    async fn agent_create_top_level_enforces_float_normalized_cap() {
        let (srv, api) = top_level_create_server("caller-1");
        // Two live top-level agents (the default `agent_list` rows) with the
        // cap overridden to 2.0 → at cap, creation denied, nothing created.
        *api.max_top_level_agents_setting.lock().unwrap() = Some(json!(2.0));
        let resp = call(
            &srv,
            "return await ws.agent.create('peer', 'go', { topLevel: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let t = text(&resp);
        assert!(
            t.contains("agents.maxTopLevelAgents") && t.contains("(2)"),
            "expected cap denial naming the setting and value, got: {t}"
        );
        assert!(api.agent_create_calls.lock().unwrap().is_empty());

        // Raising the override above the live count admits the creation.
        *api.max_top_level_agents_setting.lock().unwrap() = Some(json!(3.0));
        let resp = call(
            &srv,
            "return await ws.agent.create('peer', 'go', { topLevel: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(api.agent_create_calls.lock().unwrap().len(), 1);
    }

    /// Cap counting includes only LIVE TOP-LEVEL agents: deleted, retired,
    /// parented, and depth>0 rows are all excluded from the population.
    #[tokio::test]
    async fn agent_create_top_level_cap_counts_only_live_top_level_agents() {
        let (srv, api) = top_level_create_server("caller-1");
        let ws = WorkspaceId::from_string("amber-forest");
        let live = stub_agent("live-1", &ws);
        let mut deleted = stub_agent("gone-1", &ws);
        deleted.status = AgentStatus::Deleted;
        let mut retired = stub_agent("ret-1", &ws);
        retired.retired_at = Some("2026-01-01T00:00:00Z".to_string());
        let mut child = stub_agent("kid-1", &ws);
        child.parent_agent_id = Some(AgentId::from("live-1"));
        let mut deep = stub_agent("deep-1", &ws);
        deep.metadata.delegation_depth = Some(1);
        *api.agent_list_rows.lock().unwrap() = Some(vec![live, deleted, retired, child, deep]);
        // Cap 2 with only ONE live top-level row → creation admitted.
        *api.max_top_level_agents_setting.lock().unwrap() = Some(json!(2.0));
        let resp = call(
            &srv,
            "return await ws.agent.create('peer', 'go', { topLevel: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(api.agent_create_calls.lock().unwrap().len(), 1);
    }

    /// A non-finite or negative settings value is ignored (compiled default
    /// of 20 applies), never truncated into a bogus cap.
    #[tokio::test]
    async fn agent_create_top_level_cap_ignores_invalid_setting_values() {
        for bad in [json!(-1.0), json!("many"), Value::Null] {
            let (srv, api) = top_level_create_server("caller-1");
            *api.max_top_level_agents_setting.lock().unwrap() = Some(bad);
            // 2 live top-level rows < default cap 20 → admitted.
            let resp = call(
                &srv,
                "return await ws.agent.create('peer', 'go', { topLevel: true });",
            )
            .await;
            assert_eq!(resp["result"]["isError"], json!(false));
            assert_eq!(api.agent_create_calls.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn agent_create_and_wake_enforce_live_max_delegation_depth_setting() {
        let (srv, api) = top_level_create_server("caller-1");

        // Setting 0 blocks depth-0 sub-agent create and wakeOrCreate, while
        // topLevel: true peer creation stays unaffected.
        *api.max_delegation_depth_setting.lock().unwrap() = Some(json!(0.0));
        let resp = call(&srv, "return await ws.agent.create('sub', 'work');").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let t = text(&resp);
        assert!(
            t.contains("maximum delegation depth (0)"),
            "expected depth-0 denial, got: {t}"
        );
        let resp = call(&srv, "return await ws.agent.wakeOrCreate('task-1', 'go');").await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("maximum delegation depth (0)"));
        assert!(api.agent_create_calls.lock().unwrap().is_empty());

        let peer = call(
            &srv,
            "return await ws.agent.create('peer', 'go', { topLevel: true });",
        )
        .await;
        assert_eq!(peer["result"]["isError"], json!(false));
        assert_eq!(api.agent_create_calls.lock().unwrap().len(), 1);

        // Raising the setting to 3 lets a depth-2 caller create a sub-agent,
        // while a depth-3 caller is refused.
        *api.max_delegation_depth_setting.lock().unwrap() = Some(json!(3.0));
        api.agent_depths
            .lock()
            .unwrap()
            .push(("caller-1".to_string(), 2));
        let ok = call(&srv, "return await ws.agent.create('sub3', 'work');").await;
        assert_eq!(ok["result"]["isError"], json!(false));
        assert_eq!(api.agent_create_calls.lock().unwrap().len(), 2);

        api.agent_depths.lock().unwrap().clear();
        api.agent_depths
            .lock()
            .unwrap()
            .push(("caller-1".to_string(), 3));
        let denied = call(&srv, "return await ws.agent.create('sub4', 'work');").await;
        assert_eq!(denied["result"]["isError"], json!(true));
        assert!(text(&denied).contains("maximum delegation depth (3)"));
    }

    #[tokio::test]
    async fn agent_create_delegation_depth_ignores_invalid_setting_values() {
        for bad in [
            json!(-1.0),
            json!(11.0),
            json!(1.5),
            json!("deep"),
            Value::Null,
        ] {
            let (srv, api) = top_level_create_server("caller-1");
            *api.max_delegation_depth_setting.lock().unwrap() = Some(bad);
            api.agent_depths
                .lock()
                .unwrap()
                .push(("caller-1".to_string(), 2));
            let resp = call(&srv, "return await ws.agent.create('sub', 'work');").await;
            assert_eq!(resp["result"]["isError"], json!(true));
            assert!(
                text(&resp).contains("maximum delegation depth (2)"),
                "expected fallback to default 2, got: {}",
                text(&resp)
            );
        }
    }

    /// Dispatch defense in depth: a sub-agent's `create` frame with
    /// `topLevel: true` is denied with the top-level-only redirect (NOT a
    /// settings complaint), even with `peerAgents` on, and nothing is
    /// created.
    #[tokio::test]
    async fn sub_agent_create_top_level_frame_denied_at_dispatch() {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(peer_agents_features())
            .with_sub_agent(true)
            .with_caller_agent_id(Some(AgentId::from("sub-1")));
        let resp = call(
            &srv,
            "return await ws.agent.create('peer', 'go', { topLevel: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let t = text(&resp);
        assert!(
            t.contains("only available to top-level agents") && t.contains("ws.agent.delegate"),
            "expected the top-level-only redirect, got: {t}"
        );
        assert!(
            !t.contains("disabled in settings"),
            "sub-agent denial must not masquerade as a settings gate: {t}"
        );
        assert!(api.agent_create_calls.lock().unwrap().is_empty());
    }

    /// A sub-agent's PLAIN `create` frame (no `topLevel`) still dispatches —
    /// the arg-conditional gate must not over-deny child creation.
    #[tokio::test]
    async fn sub_agent_plain_create_still_dispatches() {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(peer_agents_features())
            .with_sub_agent(true)
            .with_caller_agent_id(Some(AgentId::from("sub-1")));
        let resp = call(&srv, "return await ws.agent.create('child', 'go');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(api.agent_create_calls.lock().unwrap().len(), 1);
    }

    /// Arg-conditional feature gate: with `peerAgents` explicitly OFF,
    /// `create({ topLevel: true })` is denied naming the toggle, while plain
    /// `create()` on the same bridge succeeds unchanged.
    #[tokio::test]
    async fn peer_agents_off_denies_top_level_but_not_plain_create() {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(intent_core::settings_file::AgentFeaturesSettings {
                peer_agents: false,
                ..Default::default()
            })
            .with_caller_agent_id(Some(AgentId::from("caller-1")));
        let resp = call(
            &srv,
            "return await ws.agent.create('peer', 'go', { topLevel: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let t = text(&resp);
        assert!(
            t.contains("agentFeatures.peerAgents"),
            "expected the peerAgents settings denial, got: {t}"
        );
        assert!(api.agent_create_calls.lock().unwrap().is_empty());

        let resp = call(&srv, "return await ws.agent.create('child', 'go');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(api.agent_create_calls.lock().unwrap().len(), 1);
    }

    /// A BACKGROUND top-level caller is denied at the handler level (the
    /// caller's persisted `isBackground` metadata), and nothing is created.
    #[tokio::test]
    async fn background_caller_create_top_level_is_rejected() {
        let (srv, api) = top_level_create_server("caller-1");
        api.background_agent_ids
            .lock()
            .unwrap()
            .push("caller-1".to_string());
        let resp = call(
            &srv,
            "return await ws.agent.create('peer', 'go', { topLevel: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let t = text(&resp);
        assert!(
            t.contains("foreground top-level agents"),
            "expected the foreground-only denial, got: {t}"
        );
        assert!(api.agent_create_calls.lock().unwrap().is_empty());
    }

    /// FAIL CLOSED: a failed caller-session lookup rejects the call instead
    /// of skipping the foreground-caller check — an unavailable or deleted
    /// caller session must not bypass the restriction.
    #[tokio::test]
    async fn failed_caller_lookup_rejects_create_top_level() {
        let (srv, api) = top_level_create_server("caller-1");
        *api.agent_get_error.lock().unwrap() = Some("agent not found".to_string());
        let resp = call(
            &srv,
            "return await ws.agent.create('peer', 'go', { topLevel: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let t = text(&resp);
        assert!(
            t.contains("could not verify the caller's session"),
            "expected the fail-closed lookup error, got: {t}"
        );
        assert!(api.agent_create_calls.lock().unwrap().is_empty());
    }

    /// `topLevel: true` + `taskNoteId` is rejected — task assignment stays a
    /// delegation concept; nothing is created or assigned.
    #[tokio::test]
    async fn agent_create_top_level_rejects_task_note_id() {
        let (srv, api) = top_level_create_server("caller-1");
        let resp = call(
            &srv,
            "return await ws.agent.create('peer', 'go', { topLevel: true, taskNoteId: 'tn-1' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        let t = text(&resp);
        assert!(
            t.contains("cannot be combined with taskNoteId"),
            "expected the taskNoteId rejection, got: {t}"
        );
        assert!(api.agent_create_calls.lock().unwrap().is_empty());
    }

    /// FE/RPC front door (no caller identity) cannot create a top-level
    /// agent — the sponsor seam requires an agent caller.
    #[tokio::test]
    async fn agent_create_top_level_without_caller_is_rejected() {
        let api = Arc::new(FakeApi::default());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("amber-forest"))
            .with_agent_features(peer_agents_features());
        let resp = call(
            &srv,
            "return await host({ method: 'agent.create', args: { name: 'peer', message: 'go', topLevel: true } });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true));
        assert!(text(&resp).contains("requires an agent caller identity"));
        assert!(api.agent_create_calls.lock().unwrap().is_empty());
    }

    /// `topLevel: false` is the plain child-create path — parent linkage,
    /// completion watch, and `subscriptionId` all behave exactly as an
    /// omitted `topLevel`.
    #[tokio::test]
    async fn agent_create_top_level_false_is_plain_create() {
        let (srv, api) = top_level_create_server("caller-1");
        let resp = call(
            &srv,
            "return await ws.agent.create('child', 'go', { topLevel: false });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["subscriptionId"], json!("watch-1"));
        assert!(v.get("sponsorAgentId").is_none());
        assert_eq!(*api.agent_watch_completion_calls.lock().unwrap(), 1);
        let creates = api.agent_create_calls.lock().unwrap();
        assert_eq!(creates.len(), 1);
        let (_, _, parent, _, metadata, _) = &creates[0];
        assert_eq!(parent.as_deref(), Some("caller-1"));
        let md = metadata.as_ref().unwrap();
        assert_eq!(md["createdByAgentId"], json!("caller-1"));
        assert!(md.get("sponsorAgentId").is_none());
    }

    // ================================================================
    // event.*
    // ================================================================

    /// `ws.event.recentFiles` / `ws.event.directoryChanges` were removed
    /// end-to-end: the prelude no longer defines them, so calling either fails.
    #[tokio::test]
    async fn removed_event_file_bindings_are_absent() {
        let (srv, _api) = server();
        for js in [
            "return await ws.event.recentFiles(5);",
            "return await ws.event.directoryChanges('src/');",
        ] {
            let resp = call(&srv, js).await;
            assert_eq!(resp["result"]["isError"], json!(true), "{js}");
            assert!(text(&resp).contains("not a function"), "{js}");
        }
    }

    #[tokio::test]
    async fn event_query_threads_all_options() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.event.query({ eventType: 'file:changed', actorType: 'agent', actorId: 'a-1', path: 'src/', minutesAgo: 10, limit: 25 });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.event_query_calls.lock().unwrap();
        let p = &calls[0];
        assert_eq!(p.event_type.as_deref(), Some("file:changed"));
        assert_eq!(p.actor_type.as_deref(), Some("agent"));
        assert_eq!(p.actor_id.as_deref(), Some("a-1"));
        assert_eq!(p.path.as_deref(), Some("src/"));
        assert_eq!(p.minutes_ago, Some(10));
        assert_eq!(p.limit, Some(25));
    }

    /// Persisted `agent:updated` / `agent:idle` payloads carry the user's
    /// `notificationsMuted` preference; `ws.event.query` (flat and paginated
    /// `{ events, nextPageToken }` shapes) and `ws.event.agentActivity(agentId)`
    /// serve event history, so the `ws.event.*` dispatch scrubs the key from
    /// every nested `data` object while leaving the rest of the row intact.
    #[tokio::test]
    async fn event_query_and_agent_activity_never_expose_notifications_muted() {
        let (srv, api) = server();
        let rows = json!([
            {
                "eventType": "agent:updated",
                "actorId": "a-1",
                "data": { "agentId": "a-1", "notificationsMuted": true, "isBackground": false }
            },
            {
                "eventType": "agent:idle",
                "actorId": "a-1",
                "data": { "agentId": "a-1", "notificationsMuted": true }
            },
            { "eventType": "file:changed", "actorId": "a-1", "data": { "path": "src/a.rs" } }
        ]);

        *api.event_query_result.lock().unwrap() = Some(rows.clone());
        let resp = call(
            &srv,
            "return await ws.event.query({ eventType: 'agent:*' });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(
            v,
            json!([
                { "eventType": "agent:updated", "actorId": "a-1", "data": { "agentId": "a-1", "isBackground": false } },
                { "eventType": "agent:idle", "actorId": "a-1", "data": { "agentId": "a-1" } },
                { "eventType": "file:changed", "actorId": "a-1", "data": { "path": "src/a.rs" } }
            ]),
            "flat event.query result must be scrubbed: {v}"
        );

        *api.event_query_result.lock().unwrap() =
            Some(json!({ "events": rows, "nextPageToken": "tok-2" }));
        let resp = call(
            &srv,
            "return await ws.event.query({ eventType: 'agent:*', paginate: true });",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["nextPageToken"], json!("tok-2"));
        for ev in v["events"].as_array().expect("paginated events") {
            assert!(
                ev["data"].get("notificationsMuted").is_none(),
                "paginated event.query row must be scrubbed: {ev}"
            );
        }

        let resp = call(&srv, "return await ws.event.agentActivity('a-1');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        for ev in v["events"].as_array().expect("agentActivity events") {
            assert!(
                ev["data"].get("notificationsMuted").is_none(),
                "event.agentActivity row must be scrubbed: {ev}"
            );
        }
        assert_eq!(v["events"][0]["data"]["isBackground"], json!(false));
    }

    #[tokio::test]
    async fn event_subscribe_passes_wildcard_star_through() {
        // The binding no longer expands `*` — the daemon resolves it
        // per-subscriber (agents get the non-agent categories only,
        // monorepo#1229), so the wildcard must reach the API verbatim.
        let (srv, api) = server();
        let resp = call(&srv, "return await ws.event.subscribe(['*']);").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.event_subscribe_calls.lock().unwrap();
        assert_eq!(calls[0].0, vec!["*".to_string()]);
    }

    #[tokio::test]
    async fn event_subscribe_passes_specific_types_verbatim() {
        let (srv, api) = server();
        let resp = call(
            &srv,
            "return await ws.event.subscribe(['agent:idle', 'file:changed']);",
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let calls = api.event_subscribe_calls.lock().unwrap();
        assert_eq!(
            calls[0].0,
            vec!["agent:idle".to_string(), "file:changed".to_string()]
        );
    }

    #[tokio::test]
    async fn event_unsubscribe_returns_shape() {
        let (srv, _api) = server();
        let resp = call(&srv, "return await ws.event.unsubscribe('sub-5');").await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let v = body(&resp);
        assert_eq!(v["subscriptionId"], json!("sub-5"));
        assert_eq!(v["ok"], json!(true));
    }
}

/// `workspace_api` output shaping: the `workspaceApi.toonOutput` and
/// `workspaceApi.maxOutputChars` knobs read live per invocation. Covers TOON
/// on/off, under/over-limit, the oversized-output redirect into the
/// workspace folder's `tool-outputs/` directory (a SIBLING of the repo
/// checkout), unlimited (`0`), and the unresolvable-workspace-dir inline
/// truncation fallback.
#[cfg(test)]
mod workspace_api_output_limit_tests {
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use intent_core::{BoxFuture, Result, Workspace, WorkspaceApi, WorkspaceId};
    use serde_json::{json, Value};

    use crate::WorkspaceMcpServer;

    /// Mock whose `settings_get` serves configurable `workspaceApi.*` knobs
    /// and whose `get_workspace` reports an optional on-disk checkout path
    /// (`worktreePath`) plus an optional `repositoryPath` for the
    /// direct-checkout fallback (monorepo#3778).
    struct OutputLimitMockApi {
        checkout: Mutex<Option<String>>,
        repository_path: Mutex<Option<String>>,
        toon_output: Mutex<Value>,
        max_output_chars: Mutex<Value>,
    }

    impl OutputLimitMockApi {
        fn new(checkout: Option<&str>, toon_output: bool, max_output_chars: u64) -> Arc<Self> {
            Arc::new(Self {
                checkout: Mutex::new(checkout.map(str::to_string)),
                repository_path: Mutex::new(None),
                toon_output: Mutex::new(json!(toon_output)),
                max_output_chars: Mutex::new(json!(max_output_chars)),
            })
        }
    }

    impl WorkspaceApi for OutputLimitMockApi {
        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            let checkout = self.checkout.lock().unwrap().clone();
            let repository_path = self.repository_path.lock().unwrap().clone();
            Box::pin(async move {
                let now = "2026-01-01T00:00:00Z".to_string();
                Ok(Workspace {
                    id: id.clone(),
                    title: id.as_str().to_string(),
                    branch: id.as_str().to_string(),
                    created_at: now.clone(),
                    updated_at: now,
                    repository_path,
                    worktree_path: checkout,
                    ..Default::default()
                })
            })
        }

        fn settings_get(&self, path: String) -> BoxFuture<'_, Result<Value>> {
            let toon = self.toon_output.lock().unwrap().clone();
            let max = self.max_output_chars.lock().unwrap().clone();
            Box::pin(async move {
                let value = match path.as_str() {
                    "workspaceApi.toonOutput" => toon,
                    "workspaceApi.maxOutputChars" => max,
                    _ => Value::Null,
                };
                Ok(json!({ "path": path, "value": value }))
            })
        }
    }

    /// A fresh `<workspaces-root>/<workspace-name>/<repo-name>` layout on
    /// disk; returns the workspace folder guard and the checkout path inside
    /// it. The folder is removed when the guard drops.
    fn temp_workspace_layout() -> (tempfile::TempDir, String) {
        let folder = super::test_temp_dir("intent-acp-outlimit-");
        let checkout = folder.path().join("repo");
        std::fs::create_dir_all(&checkout).unwrap();
        let checkout = checkout.to_string_lossy().into_owned();
        (folder, checkout)
    }

    fn server(
        checkout: Option<&str>,
        toon_output: bool,
        max_output_chars: u64,
    ) -> WorkspaceMcpServer {
        let api = OutputLimitMockApi::new(checkout, toon_output, max_output_chars);
        WorkspaceMcpServer::new(api, WorkspaceId::from_string("amber-forest"))
    }

    /// A server whose workspace persists ONLY `repositoryPath` — the
    /// direct-checkout shape from monorepo#3778.
    fn server_repository_only(
        repository: &str,
        toon_output: bool,
        max_output_chars: u64,
    ) -> WorkspaceMcpServer {
        let api = OutputLimitMockApi::new(None, toon_output, max_output_chars);
        *api.repository_path.lock().unwrap() = Some(repository.to_string());
        WorkspaceMcpServer::new(api, WorkspaceId::from_string("amber-forest"))
    }

    async fn call(srv: &WorkspaceMcpServer, code: &str) -> Value {
        srv.handle_message(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {
                "name": "workspace_api",
                "arguments": { "code": code, "summary": "unit test" }
            }
        }))
        .await
        .expect("tools/call must produce a response")
    }

    fn tool_text(resp: &Value) -> &str {
        assert_eq!(resp["result"]["isError"], json!(false));
        resp["result"]["content"][0]["text"].as_str().unwrap()
    }

    /// The single file the redirect wrote under `<folder>/tool-outputs/`.
    fn only_tool_output(folder: &std::path::Path) -> PathBuf {
        let dir = folder.join("tool-outputs");
        let entries: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(entries.len(), 1, "expected exactly one redirect file");
        entries[0].path()
    }

    #[tokio::test]
    async fn under_limit_output_passes_through_unchanged() {
        let (folder, checkout) = temp_workspace_layout();
        let srv = server(Some(&checkout), false, 1000);
        let resp = call(&srv, "return { a: 1, b: 'two' };").await;
        let v: Value = serde_json::from_str(tool_text(&resp)).unwrap();
        assert_eq!(v, json!({ "a": 1, "b": "two" }));
        // No redirect file is created for an in-limit body.
        assert!(!folder.path().join("tool-outputs").exists());
    }

    #[tokio::test]
    async fn over_limit_output_redirects_to_tool_outputs_file() {
        let (folder, checkout) = temp_workspace_layout();
        let srv = server(Some(&checkout), false, 50);
        let resp = call(&srv, "return { data: 'x'.repeat(200) };").await;
        let text = tool_text(&resp);

        // The file lands in `<workspace-folder>/tool-outputs/`, a sibling of
        // the repo checkout, with the FULL body and a `.json` extension
        // (TOON disabled).
        let path = only_tool_output(folder.path());
        assert_eq!(path.parent().unwrap(), folder.path().join("tool-outputs"));
        assert_eq!(path.extension().unwrap(), "json");
        let full = std::fs::read_to_string(&path).unwrap();
        let v: Value = serde_json::from_str(&full).unwrap();
        assert_eq!(v["data"].as_str().unwrap().len(), 200);

        // The message carries total size, limit, the absolute path, a head
        // preview, and the ws.file.read caveat.
        let total = full.chars().count();
        assert!(text.contains(&format!("Output too large: {total} characters (limit: 50)")));
        assert!(text.contains(path.to_str().unwrap()));
        assert!(text.contains("First 2000 characters:"));
        let head: String = full.chars().take(50).collect();
        assert!(text.contains(&head));
        assert!(text.contains("`ws.file.read` cannot reach it"));
    }

    #[tokio::test]
    async fn repository_only_workspace_redirects_via_repository_path_fallback() {
        // Direct-checkout workspaces (`skipIsolation`) may persist only
        // `repositoryPath` (monorepo#3778): the oversized-output redirect
        // must fall back to it instead of truncating inline.
        let (folder, checkout) = temp_workspace_layout();
        let srv = server_repository_only(&checkout, false, 50);
        let resp = call(&srv, "return { data: 'x'.repeat(200) };").await;
        let text = tool_text(&resp);

        let path = only_tool_output(folder.path());
        let full = std::fs::read_to_string(&path).unwrap();
        let v: Value = serde_json::from_str(&full).unwrap();
        assert_eq!(v["data"].as_str().unwrap().len(), 200);
        assert!(text.contains("Output too large:"));
        assert!(text.contains(path.to_str().unwrap()));
        assert!(!text.contains("could NOT be written to a file"));
    }

    #[tokio::test]
    async fn toon_encodes_object_results_when_enabled() {
        let (_folder, checkout) = temp_workspace_layout();
        let srv = server(Some(&checkout), true, 0);
        let resp = call(&srv, "return { a: 1, b: 'two' };").await;
        let text = tool_text(&resp);
        let expected = toon_format::encode_default(&json!({ "a": 1, "b": "two" })).unwrap();
        assert_eq!(text, expected);
        assert!(
            serde_json::from_str::<Value>(text).is_err(),
            "TOON body must not parse as JSON: {text}"
        );
    }

    #[tokio::test]
    async fn toon_enabled_keeps_non_object_results_as_json() {
        let (_folder, checkout) = temp_workspace_layout();
        let srv = server(Some(&checkout), true, 0);
        assert_eq!(tool_text(&call(&srv, "return 'hello';").await), "\"hello\"");
        assert_eq!(tool_text(&call(&srv, "return 42;").await), "42");
        assert_eq!(tool_text(&call(&srv, "return null;").await), "null");
    }

    #[tokio::test]
    async fn toon_disabled_returns_pretty_json() {
        let (_folder, checkout) = temp_workspace_layout();
        let srv = server(Some(&checkout), false, 0);
        let resp = call(&srv, "return { a: 1, b: 'two' };").await;
        let text = tool_text(&resp);
        assert_eq!(
            text,
            serde_json::to_string_pretty(&json!({ "a": 1, "b": "two" })).unwrap()
        );
    }

    #[tokio::test]
    async fn toon_over_limit_redirect_writes_toon_file() {
        let (folder, checkout) = temp_workspace_layout();
        let srv = server(Some(&checkout), true, 50);
        let resp = call(
            &srv,
            "return [{ id: 1, data: 'x'.repeat(200) }, { id: 2, data: 'y' }];",
        )
        .await;
        let text = tool_text(&resp);
        let path = only_tool_output(folder.path());
        assert_eq!(path.extension().unwrap(), "toon");
        let full = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            full,
            toon_format::encode_default(
                &json!([{ "id": 1, "data": "x".repeat(200) }, { "id": 2, "data": "y" }])
            )
            .unwrap()
        );
        assert!(text.contains("Output too large:"));
        assert!(text.contains(path.to_str().unwrap()));
    }

    #[tokio::test]
    async fn zero_limit_means_unlimited() {
        let (folder, checkout) = temp_workspace_layout();
        let srv = server(Some(&checkout), false, 0);
        // Larger than the 100k catalog default, proving `0` disables the
        // limit rather than falling back to it.
        let resp = call(&srv, "return 'x'.repeat(120000);").await;
        let text = tool_text(&resp);
        assert_eq!(text.chars().count(), 120_002); // quotes included
        assert!(!folder.path().join("tool-outputs").exists());
    }

    #[tokio::test]
    async fn unresolvable_workspace_dir_truncates_output_inline() {
        // No on-disk checkout path: the redirect cannot be written, so the
        // body comes back TRUNCATED inline — never the full payload
        // (monorepo#3038) — and the call still succeeds.
        let srv = server(None, false, 50);
        let resp = call(&srv, "return { data: 'x'.repeat(200) };").await;
        let text = tool_text(&resp);

        // The notice carries total size, limit, and the redirect-failure
        // reason.
        let full = serde_json::to_string_pretty(&json!({ "data": "x".repeat(200) })).unwrap();
        let total = full.chars().count();
        assert!(text.contains(&format!("Output too large: {total} characters (limit: 50)")));
        assert!(text.contains("could NOT be written to a file"));
        assert!(text.contains("workspace has no on-disk checkout path"));

        // The head is the first `max_chars` characters of the output, and
        // the message never carries more of the output than that.
        let head: String = full.chars().take(50).collect();
        assert!(text.contains(&head));
        let head_plus_one: String = full.chars().take(51).collect();
        assert!(!text.contains(&head_plus_one));
        assert!(text.chars().count() < 500, "message must stay bounded");
    }
}

/// `ws.workspace.applyProposal` (intent-hq/intent#5413): the proposing
/// foreground top-level agent applies one of its OWN pending
/// `workspace-create` proposals on explicit user instruction.
#[cfg(test)]
mod workspace_apply_proposal_tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use intent_core::{
        AgentId, AgentLite, AgentMetadata, AgentStatus, BoxFuture, Error, PendingProposal, Result,
        Workspace, WorkspaceApi, WorkspaceCreate, WorkspaceCreateOrigin, WorkspaceCreateResult,
        WorkspaceId,
    };
    use serde_json::{json, Value};

    use crate::mcp_server::PROPOSAL_RESOURCE_MIME_TYPE;
    use crate::WorkspaceMcpServer;

    const WS: &str = "amber-forest";
    const CALLER: &str = "agent-77";
    const PENDING_ID: &str = "Create workspace: Follow up";
    const MESSAGE_ID: &str = "m-proposal";
    const KEY: &str = "sibling-workspace-0000-key";

    type ResolveCall = (String, String, String, String, Option<String>);
    /// `(agent_id, limit, around_message_id)`.
    type ConversationCall = (String, Option<i64>, Option<String>);

    #[derive(Default)]
    struct FakeApi {
        pending: Mutex<Vec<PendingProposal>>,
        resolutions: Mutex<serde_json::Map<String, Value>>,
        /// `message_id -> contentBlocks` served by `agent_get_conversation`.
        messages: Mutex<HashMap<String, Vec<Value>>>,
        conversation_calls: Mutex<Vec<ConversationCall>>,
        create_calls: Mutex<Vec<(WorkspaceCreate, Option<String>)>>,
        create_error: Mutex<Option<Error>>,
        resolve_calls: Mutex<Vec<ResolveCall>>,
        resolve_error: Mutex<Option<Error>>,
        /// Outcome the fake resolver echoes back instead of the requested one
        /// (models the real resolver's "already resolved" idempotent path).
        resolve_persisted_outcome: Mutex<Option<String>>,
        /// `created_workspace_id` of each resolve call, in call order.
        resolve_created: Mutex<Vec<Option<String>>>,
        /// What `remote_machines_capability` answers.
        remote_machines: Mutex<bool>,
        /// The caller's `nodeId` and resolved `placement` on `agent_get`.
        caller_location: Mutex<(
            Option<String>,
            Option<intent_core::placement::AgentPlacement>,
        )>,
        /// `repositoryPath` served on `get_workspace` (proposeSibling tests).
        repository_path: Mutex<Option<String>>,
        /// When set, `agent_get` fails.
        agent_get_fails: Mutex<bool>,
        /// Whether `agent_get` returns `auto_approve_proposed_workspaces = true`.
        auto_approve_proposed_workspaces: Mutex<bool>,
        /// Whether `agent_get` marks the caller as a background agent.
        caller_is_background: Mutex<bool>,
        /// Parent agent id returned on `agent_get` (marks caller as a delegated sub-agent).
        caller_parent_agent_id: Mutex<Option<String>>,
        /// `(workspace_id, agent_id, proposal_id, created_workspace_id)` recorded via
        /// `agent_record_auto_approved_proposal`.
        auto_approved_records: Mutex<Vec<(String, String, String, String)>>,
    }

    fn workspace(id: &str, title: &str) -> Workspace {
        let now = "2026-01-01T00:00:00Z".to_string();
        Workspace {
            id: WorkspaceId::from_string(id),
            title: title.to_string(),
            branch: format!("{id}-branch"),
            created_at: now.clone(),
            updated_at: now,
            path: Some(format!("/checkouts/{id}")),
            ..Default::default()
        }
    }

    fn caller_lite(
        pending: Vec<PendingProposal>,
        resolutions: serde_json::Map<String, Value>,
    ) -> AgentLite {
        AgentLite {
            digest_truncated: false,
            last_agent_response_truncated: false,
            last_user_message_truncated: false,
            harness_version: intent_core::CURRENT_HARNESS_VERSION.to_string(),
            harness_features: None,
            node_id: None,
            lease_id: None,
            node_name: None,
            placement: None,
            effective_isolation: None,
            placement_error: None,
            cloud_start: None,
            submodules: None,
            setup: None,
            id: AgentId::from(CALLER),
            workspace_id: WorkspaceId::from_string(WS),
            parent_agent_id: None,
            backend_session_id: None,
            acp_session_id: None,
            name: "Coordinator".to_string(),
            name_explicitly_set: false,
            model: None,
            reasoning_effort: None,
            effort_levels: None,
            provider: None,
            status: AgentStatus::Active,
            is_active: true,
            is_streaming: false,
            is_processing: false,
            is_responding: true,
            is_waiting_on_tool: false,
            is_waiting_for_other_agents: false,
            waiting_for_agent_ids: vec![],
            waiting_on_hooks: vec![],
            waiting_on_pr_monitors: vec![],
            waiting_on_script_monitors: vec![],
            turn_in_flight: true,
            steerable: false,
            last_stream_activity_at: None,
            context_usage: None,
            compactable: false,
            stats: None,
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: "2026-01-01T00:00:00Z".to_string(),
            last_activity: None,
            message_count: 0,
            digest: None,
            last_agent_response: None,
            last_user_message: None,
            last_message_role: None,
            last_message_id: None,
            last_tool_use: None,
            context_references: None,
            file_blocks: None,
            stop_reason: None,
            stop_reason_timestamp: None,
            stop_reason_error_code: None,
            stop_reason_provider_id: None,
            session_corrupted: false,
            pending_delete_at: None,
            using_earlier_profile_settings: false,
            provider_replacement_required: None,
            retired_at: None,
            notifications_muted: false,
            pinned: false,
            effective_permission_policy: None,
            permission_policy: None,
            auto_approve_proposed_workspaces: false,
            goal: None,
            goal_set_by: None,
            metadata: AgentMetadata {
                attention_request_reason_truncated: false,
                completion_report_truncated: false,
                is_background: false,
                specialist: None,
                created_by_agent_id: None,
                task_note_id: None,
                completion_report: None,
                completion_report_timestamp: None,
                attention_request_kind: None,
                attention_request_reason: None,
                attention_request_timestamp: None,
                delegation_depth: None,
                dismissed_questions_message_id: None,
                pending_questions_message_id: None,
                pending_proposals: pending,
                proposal_resolutions: resolutions,
                proposal_created_workspaces: serde_json::Map::new(),
                secret_request_resolutions: serde_json::Map::new(),
                last_seen_message_id: None,
                is_initial_agent: None,
                sponsor_agent_id: None,
                chief_prompt_version: None,
            },
        }
    }

    impl WorkspaceApi for FakeApi {
        fn settings_get(&self, path: String) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                let value = match path.as_str() {
                    "workspaceApi.toonOutput" => json!(false),
                    "workspaceApi.maxOutputChars" => json!(0),
                    _ => Value::Null,
                };
                Ok(json!({ "path": path, "value": value }))
            })
        }

        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            let repository_path = self.repository_path.lock().unwrap().clone();
            Box::pin(async move {
                let mut row = workspace(id.as_str(), "Amber Forest");
                row.repository_path = repository_path;
                Ok(row)
            })
        }

        fn remote_machines_capability(&self) -> bool {
            *self.remote_machines.lock().unwrap()
        }

        fn agent_get(
            &self,
            agent_id: AgentId,
            workspace_id: Option<WorkspaceId>,
        ) -> BoxFuture<'_, Result<AgentLite>> {
            let pending = self.pending.lock().unwrap().clone();
            let resolutions = self.resolutions.lock().unwrap().clone();
            let (node_id, placement) = self.caller_location.lock().unwrap().clone();
            let fails = *self.agent_get_fails.lock().unwrap();
            Box::pin(async move {
                if fails {
                    return Err(Error::Internal("agent store unavailable".to_string()));
                }
                assert_eq!(agent_id.as_str(), CALLER, "lookup is scoped to the caller");
                let ws_str = workspace_id.as_ref().map(WorkspaceId::as_str);
                assert!(
                    ws_str == Some(WS) || ws_str == Some("__chief__"),
                    "lookup is workspace-scoped: {ws_str:?}"
                );
                let auto_approve = *self.auto_approve_proposed_workspaces.lock().unwrap();
                let is_background = *self.caller_is_background.lock().unwrap();
                let parent_agent_id = self
                    .caller_parent_agent_id
                    .lock()
                    .unwrap()
                    .clone()
                    .map(AgentId::from);
                let mut lite = caller_lite(pending, resolutions);
                lite.node_id = node_id;
                lite.placement = placement;
                lite.auto_approve_proposed_workspaces = auto_approve;
                lite.parent_agent_id = parent_agent_id.clone();
                lite.metadata.is_background = is_background;
                lite.metadata.created_by_agent_id = parent_agent_id;
                Ok(lite)
            })
        }

        fn agent_get_conversation(
            &self,
            agent_id: AgentId,
            limit: Option<i64>,
            workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            around_message_id: Option<String>,
            _around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            self.conversation_calls.lock().unwrap().push((
                agent_id.as_str().to_string(),
                limit,
                around_message_id.clone(),
            ));
            let messages = self.messages.lock().unwrap().clone();
            Box::pin(async move {
                assert_eq!(workspace_id.as_ref().map(WorkspaceId::as_str), Some(WS));
                let mid = around_message_id.expect("single-message seek");
                let Some(blocks) = messages.get(&mid) else {
                    return Err(Error::InvalidParams(format!("unknown message id: {mid}")));
                };
                Ok(json!({
                    "agentId": agent_id.as_str(),
                    "messages": [{
                        "id": mid,
                        "agentId": agent_id.as_str(),
                        "seq": 3,
                        "role": "assistant",
                        "contentBlocks": blocks,
                        "timestamp": "2026-01-01T00:00:00Z",
                    }],
                    "truncated": false,
                    "totalMessages": 4,
                }))
            })
        }

        fn create_workspace(
            &self,
            input: WorkspaceCreate,
            idempotency_key: Option<String>,
        ) -> BoxFuture<'_, Result<WorkspaceCreateResult>> {
            let title = input.title.clone().unwrap_or_default();
            self.create_calls
                .lock()
                .unwrap()
                .push((input, idempotency_key));
            let error = self.create_error.lock().unwrap().take();
            Box::pin(async move {
                if let Some(e) = error {
                    return Err(e);
                }
                Ok(WorkspaceCreateResult {
                    workspace: workspace("ws-new", &title),
                    initial_agent: Some(json!({
                        "id": "agent-new",
                        "workspaceId": "ws-new",
                        "name": "Coordinator",
                        "notificationsMuted": false,
                    })),
                    imported_session: None,
                    proposal_origin: None,
                    notice: None,
                    initial_agent_launch_failure: None,
                })
            })
        }

        fn agent_resolve_proposal(
            &self,
            workspace_id: WorkspaceId,
            agent_id: AgentId,
            proposal_id: String,
            outcome: String,
            detail: Option<String>,
            created_workspace_id: Option<WorkspaceId>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.resolve_created
                .lock()
                .unwrap()
                .push(created_workspace_id.map(|id| id.as_str().to_string()));
            self.resolve_calls.lock().unwrap().push((
                workspace_id.as_str().to_string(),
                agent_id.as_str().to_string(),
                proposal_id.clone(),
                outcome.clone(),
                detail,
            ));
            let error = self.resolve_error.lock().unwrap().take();
            let persisted = self.resolve_persisted_outcome.lock().unwrap().clone();
            Box::pin(async move {
                if let Some(e) = error {
                    return Err(e);
                }
                let outcome = persisted.unwrap_or(outcome);
                Ok(json!({ "success": true, "proposalId": proposal_id, "outcome": outcome }))
            })
        }

        fn agent_record_auto_approved_proposal(
            &self,
            workspace_id: WorkspaceId,
            agent_id: AgentId,
            proposal_id: String,
            created_workspace_id: WorkspaceId,
        ) -> BoxFuture<'_, Result<()>> {
            self.auto_approved_records.lock().unwrap().push((
                workspace_id.as_str().to_string(),
                agent_id.as_str().to_string(),
                proposal_id,
                created_workspace_id.as_str().to_string(),
            ));
            let error = self.resolve_error.lock().unwrap().take();
            Box::pin(async move {
                if let Some(e) = error {
                    return Err(e);
                }
                Ok(())
            })
        }
    }

    fn sibling_proposal() -> Value {
        json!({
            "kind": "workspace-create",
            "payload": {
                "operation": "workspace.create",
                "params": {
                    "title": "Follow up",
                    "repositoryPath": "/repos/intentd",
                    "repositoryOwner": "intent-hq",
                    "repositoryName": "intentd",
                    "baseRef": "main",
                    "initialAgent": {
                        "name": "Coordinator",
                        "prompt": "Implement the isolated follow-up and test it.",
                        "agentType": "workspace",
                        "specialist": "implementor",
                        "metadata": { "isInitialAgent": true, "specialist": "implementor" },
                    },
                    "idempotencyKey": KEY,
                },
            },
            "preview": {
                "title": PENDING_ID,
                "summary": "Review this follow-up workspace before creating it.",
            },
        })
    }

    fn proposal_block(proposal: &Value) -> Value {
        json!({
            "type": "resource",
            "resource": {
                "uri": crate::mcp_server::proposal_resource_uri(proposal),
                "name": proposal["preview"]["title"],
                "mimeType": PROPOSAL_RESOURCE_MIME_TYPE,
                "text": serde_json::to_string(proposal).unwrap(),
            },
        })
    }

    fn api_with_pending(proposal: &Value) -> Arc<FakeApi> {
        let api = Arc::new(FakeApi::default());
        api.pending.lock().unwrap().push(PendingProposal {
            proposal_id: PENDING_ID.to_string(),
            message_id: MESSAGE_ID.to_string(),
        });
        api.messages.lock().unwrap().insert(
            MESSAGE_ID.to_string(),
            vec![
                json!({ "type": "text", "text": "Proposing a follow-up." }),
                proposal_block(proposal),
            ],
        );
        api
    }

    fn server(api: Arc<FakeApi>) -> WorkspaceMcpServer {
        WorkspaceMcpServer::new(api, WorkspaceId::from_string(WS))
            .with_caller_agent_id(Some(AgentId::from_string(CALLER)))
    }

    async fn call(srv: &WorkspaceMcpServer, code: &str) -> Value {
        srv.handle_message(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {
                "name": "workspace_api",
                "arguments": { "code": code, "summary": "unit test" }
            }
        }))
        .await
        .expect("tools/call must produce a response")
    }

    fn tool_text(resp: &Value) -> &str {
        resp["result"]["content"][0]["text"].as_str().unwrap()
    }

    fn tool_json(resp: &Value) -> Value {
        serde_json::from_str(tool_text(resp)).unwrap()
    }

    fn assert_error_contains(resp: &Value, needle: &str) {
        assert_eq!(resp["result"]["isError"], true, "{resp}");
        assert!(
            tool_text(resp).contains(needle),
            "expected `{needle}` in `{}`",
            tool_text(resp)
        );
    }

    fn git_repo() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let repo = git2::Repository::init(dir.path()).unwrap();
        repo.set_head("refs/heads/main").unwrap();
        std::fs::write(dir.path().join("README.md"), "test\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(std::path::Path::new("README.md")).unwrap();
        let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
        let sig = git2::Signature::now("Test", "test@example.com").unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, "initial", &tree, &[])
            .unwrap();
        dir
    }

    fn placement(value: Value) -> intent_core::placement::AgentPlacement {
        serde_json::from_value(value).unwrap()
    }

    /// The proposal `proposeSibling` emits for a caller at `location`
    /// (`nodeId`, resolved `placement`) on a backend whose
    /// `remoteMachines` capability is `remote`.
    async fn proposal_from(remote: bool, location: (Option<&str>, Option<Value>)) -> Value {
        proposal_from_api(Arc::new(FakeApi::default()), remote, location).await
    }

    async fn proposal_from_api(
        api: Arc<FakeApi>,
        remote: bool,
        location: (Option<&str>, Option<Value>),
    ) -> Value {
        let repo = git_repo();
        *api.repository_path.lock().unwrap() = Some(repo.path().to_string_lossy().into_owned());
        *api.remote_machines.lock().unwrap() = remote;
        *api.caller_location.lock().unwrap() =
            (location.0.map(str::to_string), location.1.map(placement));
        let resp = call(
            &server(api),
            "return await ws.workspace.proposeSibling({ title: 'Follow up', initialPrompt: 'Do it.' });",
        )
        .await;
        assert_ne!(resp["result"]["isError"], true, "{resp}");
        tool_json(&resp)["proposal"].clone()
    }

    #[tokio::test]
    async fn propose_sibling_stamps_the_backend_for_a_local_proposer() {
        let proposal = proposal_from(true, (None, None)).await;
        assert_eq!(proposal["placement"], json!({ "target": "local" }));
        assert!(
            proposal["payload"]["params"]["initialAgent"]
                .get("placement")
                .is_none(),
            "the stamp stays outside the create params: {proposal}"
        );
    }

    #[tokio::test]
    async fn propose_sibling_stamps_the_machine_of_a_remote_proposer() {
        let proposal = proposal_from(
            true,
            (
                Some("node-studio"),
                Some(json!({ "target": "remote", "checkout": "isolated", "os": "macos" })),
            ),
        )
        .await;
        assert_eq!(
            proposal["placement"],
            json!({ "target": "remote", "nodeId": "node-studio" })
        );
    }

    #[tokio::test]
    async fn propose_sibling_stamps_a_new_sandbox_from_the_e2b_proposers_entry() {
        let proposal = proposal_from(
            true,
            (
                Some("sandbox-node-1"),
                Some(json!({ "target": "e2b", "checkout": "isolated", "cloudMachineId": "team-e2b" })),
            ),
        )
        .await;
        assert_eq!(
            proposal["placement"],
            json!({ "target": "e2b", "cloudMachineId": "team-e2b" })
        );
    }

    #[tokio::test]
    async fn propose_sibling_stamps_an_e2b_proposer_without_an_entry_as_bare_e2b() {
        let proposal = proposal_from(
            true,
            (
                Some("sandbox-node-1"),
                Some(json!({ "target": "e2b", "checkout": "isolated" })),
            ),
        )
        .await;
        assert_eq!(proposal["placement"], json!({ "target": "e2b" }));
    }

    #[tokio::test]
    async fn propose_sibling_stamps_an_e2b_proposer_still_waiting_for_its_sandbox() {
        let proposal = proposal_from(
            true,
            (
                Some(""),
                Some(json!({ "target": "e2b", "checkout": "isolated", "cloudMachineId": "team-e2b" })),
            ),
        )
        .await;
        assert_eq!(
            proposal["placement"],
            json!({ "target": "e2b", "cloudMachineId": "team-e2b" })
        );
    }

    #[tokio::test]
    async fn propose_sibling_does_not_stamp_a_remote_proposer_not_yet_on_a_machine() {
        let proposal = proposal_from(
            true,
            (
                Some(""),
                Some(json!({ "target": "remote", "checkout": "isolated" })),
            ),
        )
        .await;
        assert!(proposal.get("placement").is_none(), "{proposal}");
    }

    #[tokio::test]
    async fn propose_sibling_does_not_stamp_when_the_proposer_cannot_be_read() {
        let api = Arc::new(FakeApi::default());
        *api.agent_get_fails.lock().unwrap() = true;
        let proposal = proposal_from_api(api, true, (None, None)).await;
        assert!(proposal.get("placement").is_none(), "{proposal}");
    }

    #[tokio::test]
    async fn propose_sibling_does_not_stamp_without_remote_initial_agent() {
        let proposal = proposal_from(false, (Some("node-studio"), None)).await;
        assert!(proposal.get("placement").is_none(), "{proposal}");
    }

    fn stamped_proposal(stamp: Value) -> Value {
        let mut proposal = sibling_proposal();
        proposal["placement"] = stamp;
        proposal
    }

    const APPLY: &str = "return await ws.workspace.applyProposal('Create workspace: Follow up', { userRequested: true });";

    #[tokio::test]
    async fn apply_sends_the_stamp_as_the_initial_agent_placement() {
        let stamp = json!({ "target": "remote", "nodeId": "node-studio" });
        let api = api_with_pending(&stamped_proposal(stamp.clone()));
        let resp = call(&server(api.clone()), APPLY).await;
        assert_eq!(tool_json(&resp)["ok"], true, "{resp}");
        let calls = api.create_calls.lock().unwrap();
        let sent = calls[0].0.initial_agent.as_ref().unwrap().placement.clone();
        assert_eq!(sent, Some(placement(stamp)));
    }

    #[tokio::test]
    async fn apply_without_a_stamp_sends_no_placement() {
        let api = api_with_pending(&sibling_proposal());
        let resp = call(&server(api.clone()), APPLY).await;
        assert_eq!(tool_json(&resp)["ok"], true, "{resp}");
        let calls = api.create_calls.lock().unwrap();
        assert_eq!(calls[0].0.initial_agent.as_ref().unwrap().placement, None);
    }

    #[tokio::test]
    async fn apply_reports_an_admission_refusal_with_its_code_and_records_nothing() {
        let api = api_with_pending(&stamped_proposal(
            json!({ "target": "remote", "nodeId": "node-gone" }),
        ));
        let requested = placement(json!({ "target": "remote", "nodeId": "node-gone" }));
        *api.create_error.lock().unwrap() = Some(Error::PlacementUnavailable(Box::new(
            intent_core::placement::PlacementUnavailable {
                requested,
                reason: intent_core::placement::PlacementUnavailableReason::MachineUnreachable,
                availability: intent_core::placement::PlatformAvailability {
                    available_platforms: vec![],
                    supported_platforms: vec![],
                    available_os: vec![],
                    observed_at: "2026-01-01T00:00:00Z".to_string(),
                },
                machine: Some(intent_core::placement::MachineRef {
                    node_id: "node-gone".to_string(),
                    name: "Studio".to_string(),
                }),
                capacity: None,
                machines: vec![],
                hint: None,
            },
        )));
        let resp = call(&server(api.clone()), APPLY).await;
        assert_error_contains(&resp, "placement-unavailable (machine-unreachable):");
        assert_error_contains(&resp, "Studio is unreachable");
        assert!(api.resolve_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn apply_reports_a_removed_e2b_entry_with_its_reason() {
        let api = api_with_pending(&stamped_proposal(
            json!({ "target": "e2b", "cloudMachineId": "team-e2b" }),
        ));
        *api.create_error.lock().unwrap() = Some(intent_core::machines::cloud_machine_unavailable(
            "not-configured",
            false,
            None,
            "E2B is not set up.",
        ));
        let resp = call(&server(api.clone()), APPLY).await;
        assert_error_contains(&resp, "cloud-machine-unavailable (not-configured):");
        assert!(api.resolve_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn apply_resolves_applied_when_the_first_agent_fails_after_the_workspace_commits() {
        let api = api_with_pending(&stamped_proposal(
            json!({ "target": "remote", "nodeId": "node-studio" }),
        ));
        *api.create_error.lock().unwrap() = Some(Error::remote_machine(
            true,
            "The first agent could not start on Studio",
            json!({
                "code": "launch-failed",
                "retryable": false,
                "workspaceId": "ws-new",
                "launch": { "agentId": "agent-new", "state": "failed" },
                "cause": { "code": "remote-launch-failed", "message": "checkout failed" },
            }),
        ));
        let resp = call(&server(api.clone()), APPLY).await;
        assert_error_contains(&resp, "launch-failed (remote-launch-failed):");
        assert_error_contains(&resp, "[Follow up](intent://local/workspace/ws-new)");
        let resolves = api.resolve_calls.lock().unwrap();
        assert_eq!(resolves.len(), 1);
        assert_eq!(resolves[0].3, "applied");
        assert_eq!(
            resolves[0].4.as_deref(),
            Some("Created workspace ws-new; its first agent failed to start: remote-launch-failed")
        );
        assert_eq!(
            api.resolve_created.lock().unwrap()[0].as_deref(),
            Some("ws-new")
        );
    }

    #[tokio::test]
    async fn rejects_missing_or_false_user_requested_without_creating() {
        let api = api_with_pending(&sibling_proposal());
        let srv = server(api.clone());
        for code in [
            format!("return await ws.workspace.applyProposal({PENDING_ID:?});"),
            format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{}});"),
            format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: false }});"),
            format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: 'true' }});"),
        ] {
            let resp = call(&srv, &code).await;
            assert_error_contains(&resp, "applyProposal requires { userRequested: true }");
        }
        assert!(api.create_calls.lock().unwrap().is_empty());
        assert!(api.resolve_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn rejects_unknown_option_keys_and_empty_overrides() {
        let api = api_with_pending(&sibling_proposal());
        let srv = server(api.clone());
        let resp = call(
            &srv,
            &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true, baseRef: 'x' }});"),
        )
        .await;
        assert_error_contains(
            &resp,
            "unknown applyProposal option `baseRef`; allowed options are userRequested, title, initialPrompt",
        );
        for (code, field) in [
            (format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true, title: '   ' }});"), "title"),
            (format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true, initialPrompt: '' }});"), "initialPrompt"),
            (format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true, title: 7 }});"), "title"),
        ] {
            let resp = call(&srv, &code).await;
            assert_error_contains(
                &resp,
                &format!("{field} must be a non-empty string when provided"),
            );
        }
        let resp = call(
            &srv,
            "return await ws.workspace.applyProposal('', { userRequested: true });",
        )
        .await;
        assert_error_contains(&resp, "non-empty proposal id");
        assert!(api.create_calls.lock().unwrap().is_empty());
        assert!(api.resolve_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn successful_apply_creates_with_stored_key_then_resolves_applied() {
        let api = api_with_pending(&sibling_proposal());
        let srv = server(api.clone());
        let resp = call(
            &srv,
            &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
        )
        .await;
        assert_ne!(resp["result"]["isError"], true, "{resp}");
        let out = tool_json(&resp);
        assert_eq!(out["ok"], true);
        assert_eq!(out["proposalId"], PENDING_ID);
        assert_eq!(out["outcome"], "applied");
        assert_eq!(out["workspace"]["id"], "ws-new");
        assert_eq!(out["workspace"]["title"], "Follow up");
        assert_eq!(out["workspace"]["branch"], "ws-new-branch");
        assert_eq!(out["workspace"]["path"], "/checkouts/ws-new");
        assert_eq!(out["workspace"]["link"], "intent://local/workspace/ws-new");
        assert_eq!(
            out["workspace"]["markdownLink"],
            "[Follow up](intent://local/workspace/ws-new)"
        );
        assert_eq!(out["initialAgent"]["id"], "agent-new");
        assert!(
            out["initialAgent"].get("notificationsMuted").is_none(),
            "agent-hidden fields are stripped from the passthrough"
        );
        assert!(out.get("overrides").is_none());
        assert!(out.get("alreadyResolved").is_none());
        assert!(out.get("resolveWarning").is_none());

        // Bounded message read: one single-message seek on the caller.
        let reads = api.conversation_calls.lock().unwrap().clone();
        assert_eq!(
            reads,
            vec![(CALLER.to_string(), Some(1), Some(MESSAGE_ID.to_string()))]
        );

        let creates = api.create_calls.lock().unwrap();
        assert_eq!(creates.len(), 1);
        let (input, key) = &creates[0];
        assert_eq!(key.as_deref(), Some(KEY), "stored key reused verbatim");
        assert_eq!(input.title.as_deref(), Some("Follow up"));
        assert_eq!(input.repository_path.as_deref(), Some("/repos/intentd"));
        assert_eq!(input.repository_owner.as_deref(), Some("intent-hq"));
        assert_eq!(input.repository_name.as_deref(), Some("intentd"));
        assert_eq!(input.base_ref.as_deref(), Some("main"));
        let agent = input.initial_agent.as_ref().unwrap();
        assert_eq!(
            agent.prompt.as_deref(),
            Some("Implement the isolated follow-up and test it.")
        );
        assert_eq!(agent.specialist.as_deref(), Some("implementor"));
        // Provenance rides the `workspace:created` event as `data.origin` so
        // clients can open the new workspace beside its source (§6.5).
        assert_eq!(
            input.origin,
            Some(WorkspaceCreateOrigin::Proposal {
                proposal_id: PENDING_ID.to_string(),
                agent_id: AgentId::from(CALLER),
                source_workspace_id: WorkspaceId::from(WS),
            })
        );
        drop(creates);

        let resolves = api.resolve_calls.lock().unwrap();
        assert_eq!(resolves.len(), 1);
        let (ws, agent, proposal_id, outcome, detail) = &resolves[0];
        assert_eq!(ws, WS);
        assert_eq!(agent, CALLER);
        assert_eq!(proposal_id, PENDING_ID);
        assert_eq!(outcome, "applied");
        assert_eq!(
            detail.as_deref(),
            Some("Created workspace ws-new (Follow up) via ws.workspace.applyProposal")
        );
        drop(resolves);
        assert_eq!(
            *api.resolve_created.lock().unwrap(),
            vec![Some("ws-new".to_string())],
            "the applied card records the workspace it created"
        );
    }

    #[tokio::test]
    async fn overrides_replace_only_title_and_prompt_and_are_named_in_result_and_detail() {
        let api = api_with_pending(&sibling_proposal());
        let srv = server(api.clone());
        let resp = call(
            &srv,
            &format!(
                "return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true, title: ' Renamed ', initialPrompt: 'Do the other thing.' }});"
            ),
        )
        .await;
        assert_ne!(resp["result"]["isError"], true, "{resp}");
        let out = tool_json(&resp);
        assert_eq!(
            out["overrides"],
            json!({ "title": true, "initialPrompt": true })
        );
        assert_eq!(out["workspace"]["title"], "Renamed");

        let (input, key) = api.create_calls.lock().unwrap()[0].clone();
        assert_eq!(key.as_deref(), Some(KEY), "overrides never mint a new key");
        assert_eq!(input.title.as_deref(), Some("Renamed"));
        let agent = input.initial_agent.as_ref().unwrap();
        assert_eq!(agent.prompt.as_deref(), Some("Do the other thing."));
        // Every other param is byte-identical to the proposal.
        assert_eq!(input.repository_path.as_deref(), Some("/repos/intentd"));
        assert_eq!(input.repository_owner.as_deref(), Some("intent-hq"));
        assert_eq!(input.repository_name.as_deref(), Some("intentd"));
        assert_eq!(input.base_ref.as_deref(), Some("main"));
        assert_eq!(agent.name.as_deref(), Some("Coordinator"));
        assert_eq!(agent.agent_type.as_deref(), Some("workspace"));
        assert_eq!(agent.specialist.as_deref(), Some("implementor"));
        assert_eq!(
            agent.metadata,
            Some(json!({ "isInitialAgent": true, "specialist": "implementor" }))
        );

        let detail = api.resolve_calls.lock().unwrap()[0].4.clone();
        assert_eq!(
            detail.as_deref(),
            Some("Created workspace ws-new (Renamed) via ws.workspace.applyProposal with overridden title and prompt")
        );

        // Single overrides name only the field they touched.
        let api = api_with_pending(&sibling_proposal());
        let srv = server(api.clone());
        let out = tool_json(
            &call(
                &srv,
                &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true, title: 'Only title' }});"),
            )
            .await,
        );
        assert_eq!(out["overrides"], json!({ "title": true }));
        assert!(api.resolve_calls.lock().unwrap()[0]
            .4
            .as_deref()
            .unwrap()
            .ends_with(" with overridden title"));
        let api = api_with_pending(&sibling_proposal());
        let srv = server(api.clone());
        let out = tool_json(
            &call(
                &srv,
                &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true, initialPrompt: 'Only prompt' }});"),
            )
            .await,
        );
        assert_eq!(out["overrides"], json!({ "initialPrompt": true }));
        assert!(api.resolve_calls.lock().unwrap()[0]
            .4
            .as_deref()
            .unwrap()
            .ends_with(" with overridden prompt"));
    }

    #[tokio::test]
    async fn initial_prompt_override_requires_an_initial_agent_on_the_proposal() {
        let mut proposal = sibling_proposal();
        proposal["payload"]["params"]
            .as_object_mut()
            .unwrap()
            .remove("initialAgent");
        let api = api_with_pending(&proposal);
        let srv = server(api.clone());
        let resp = call(
            &srv,
            &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true, initialPrompt: 'x' }});"),
        )
        .await;
        assert_error_contains(
            &resp,
            "has no initialAgent; initialPrompt cannot be overridden",
        );
        assert!(api.create_calls.lock().unwrap().is_empty());
    }

    /// A unique-id follow-up card whose pending entry is its `applyToolCallId`.
    fn api_with_pending_ids(ids: &[&str]) -> Arc<FakeApi> {
        let api = Arc::new(FakeApi::default());
        for (index, id) in ids.iter().enumerate() {
            let message_id = format!("m-{index}");
            let mut proposal = sibling_proposal();
            proposal["applyToolCallId"] = json!(id);
            proposal["payload"]["params"]["idempotencyKey"] = json!(format!("{KEY}-{index}"));
            api.pending.lock().unwrap().push(PendingProposal {
                proposal_id: id.to_string(),
                message_id: message_id.clone(),
            });
            api.messages
                .lock()
                .unwrap()
                .insert(message_id, vec![proposal_block(&proposal)]);
        }
        api
    }

    #[tokio::test]
    async fn lookup_by_title_applies_the_one_pending_unique_id_card() {
        let api = api_with_pending_ids(&["workspace-create-a"]);
        let srv = server(api.clone());
        let out = tool_json(
            &call(
                &srv,
                &format!(
                    "return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"
                ),
            )
            .await,
        );
        assert_eq!(out["ok"], true);
        assert_eq!(out["proposalId"], "workspace-create-a");
        assert_eq!(api.resolve_calls.lock().unwrap()[0].2, "workspace-create-a");
    }

    #[tokio::test]
    async fn lookup_by_title_refuses_an_ambiguous_title() {
        let api = api_with_pending_ids(&["workspace-create-a", "workspace-create-b"]);
        let srv = server(api.clone());
        let resp = call(
            &srv,
            &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
        )
        .await;
        assert_error_contains(&resp, "2 pending proposals are titled");
        assert!(api.create_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn lookup_by_idempotency_key_resolves_the_pending_proposal_id() {
        let api = api_with_pending(&sibling_proposal());
        let srv = server(api.clone());
        let out = tool_json(
            &call(
                &srv,
                &format!(
                    "return await ws.workspace.applyProposal({KEY:?}, {{ userRequested: true }});"
                ),
            )
            .await,
        );
        assert_eq!(out["ok"], true);
        assert_eq!(
            out["proposalId"], PENDING_ID,
            "result names the proposal id, not the key"
        );
        assert_eq!(api.create_calls.lock().unwrap()[0].1.as_deref(), Some(KEY));
        assert_eq!(api.resolve_calls.lock().unwrap()[0].2, PENDING_ID);
    }

    #[tokio::test]
    async fn unknown_proposal_id_errors_with_turn_end_hint_and_creates_nothing() {
        let api = api_with_pending(&sibling_proposal());
        let srv = server(api.clone());
        let resp = call(
            &srv,
            "return await ws.workspace.applyProposal('Create workspace: Other', { userRequested: true });",
        )
        .await;
        assert_error_contains(
            &resp,
            "proposal `Create workspace: Other` matched neither a pending proposalId/idempotencyKey nor a resolved proposalId",
        );
        assert_error_contains(&resp, "recorded as pending only at turn end");
        assert!(api.create_calls.lock().unwrap().is_empty());
        assert!(api.resolve_calls.lock().unwrap().is_empty());

        // No pending proposals at all: same not-found path, no message reads.
        let api = Arc::new(FakeApi::default());
        let srv = server(api.clone());
        let resp = call(
            &srv,
            &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
        )
        .await;
        assert_error_contains(&resp, "matched neither a pending proposalId/idempotencyKey");
        assert!(api.conversation_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn idempotency_key_no_longer_addresses_a_resolved_proposal() {
        // Resolved: gone from pending, present in resolutions under its id.
        // The key is not a lookup handle any more — the error must say so and
        // point at the proposalId instead of the misleading turn-end hint alone.
        for outcome in ["applied", "dismissed"] {
            let api = Arc::new(FakeApi::default());
            api.resolutions
                .lock()
                .unwrap()
                .insert(PENDING_ID.to_string(), json!(outcome));
            let srv = server(api.clone());
            let resp = call(
                &srv,
                &format!(
                    "return await ws.workspace.applyProposal({KEY:?}, {{ userRequested: true }});"
                ),
            )
            .await;
            assert_error_contains(
                &resp,
                &format!("proposal `{KEY}` matched neither a pending proposalId/idempotencyKey nor a resolved proposalId"),
            );
            assert_error_contains(
                &resp,
                "An idempotencyKey only addresses a proposal while it is pending",
            );
            assert_error_contains(
                &resp,
                "retry with the `proposalId` from the proposeSibling result",
            );
            assert_error_contains(&resp, "recorded as pending only at turn end");
            assert!(api.create_calls.lock().unwrap().is_empty());
            assert!(api.resolve_calls.lock().unwrap().is_empty());

            // The id still addresses the resolved proposal.
            let resp = call(
                &srv,
                &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
            )
            .await;
            if outcome == "applied" {
                assert_eq!(
                    tool_json(&resp),
                    json!({ "ok": true, "proposalId": PENDING_ID, "outcome": "applied", "alreadyResolved": true })
                );
            } else {
                assert_error_contains(&resp, "was dismissed by the user");
            }
            assert!(api.create_calls.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn non_workspace_create_proposal_is_refused_naming_its_kind() {
        let proposal = json!({
            "kind": "settings",
            "applyToolCallId": PENDING_ID,
            "payload": { "operation": "settings.set", "params": { "path": "a", "value": 1 } },
            "preview": { "title": "Change a setting" },
        });
        let api = api_with_pending(&proposal);
        let srv = server(api.clone());
        let resp = call(
            &srv,
            &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
        )
        .await;
        assert_error_contains(&resp, "is a `settings` proposal (settings.set)");
        assert!(api.create_calls.lock().unwrap().is_empty());
        assert!(api.resolve_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn already_applied_is_idempotent_and_dismissed_is_refused() {
        let api = Arc::new(FakeApi::default());
        api.resolutions
            .lock()
            .unwrap()
            .insert(PENDING_ID.to_string(), json!("applied"));
        api.resolutions
            .lock()
            .unwrap()
            .insert("Create workspace: Dropped".to_string(), json!("dismissed"));
        let srv = server(api.clone());

        let out = tool_json(
            &call(
                &srv,
                &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
            )
            .await,
        );
        assert_eq!(
            out,
            json!({ "ok": true, "proposalId": PENDING_ID, "outcome": "applied", "alreadyResolved": true })
        );

        let resp = call(
            &srv,
            "return await ws.workspace.applyProposal('Create workspace: Dropped', { userRequested: true });",
        )
        .await;
        assert_error_contains(
            &resp,
            "was dismissed by the user; propose it again with ws.workspace.proposeSibling if still wanted",
        );
        assert!(api.create_calls.lock().unwrap().is_empty());
        assert!(api.resolve_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn create_failure_surfaces_the_error_and_records_no_resolution() {
        let api = api_with_pending(&sibling_proposal());
        *api.create_error.lock().unwrap() = Some(Error::InvalidParams(
            "baseRef 'main' does not resolve".to_string(),
        ));
        let srv = server(api.clone());
        let resp = call(
            &srv,
            &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
        )
        .await;
        assert_error_contains(&resp, "baseRef 'main' does not resolve");
        assert_eq!(api.create_calls.lock().unwrap().len(), 1);
        assert!(
            api.resolve_calls.lock().unwrap().is_empty(),
            "the card must stay pending so the user can Retry"
        );
    }

    #[tokio::test]
    async fn resolve_failure_after_create_returns_ok_with_resolve_warning() {
        let api = api_with_pending(&sibling_proposal());
        *api.resolve_error.lock().unwrap() = Some(Error::Internal("store closed".to_string()));
        let srv = server(api.clone());
        let out = tool_json(
            &call(
                &srv,
                &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
            )
            .await,
        );
        assert_eq!(out["ok"], true);
        assert_eq!(out["workspace"]["id"], "ws-new");
        let warning = out["resolveWarning"].as_str().unwrap();
        assert!(warning.contains("ws-new"));
        assert!(warning.contains("could not be marked applied"));
        assert!(warning.contains("store closed"));
    }

    #[tokio::test]
    async fn resolve_echoing_applied_is_a_clean_apply() {
        let api = api_with_pending(&sibling_proposal());
        *api.resolve_persisted_outcome.lock().unwrap() = Some("applied".to_string());
        let srv = server(api.clone());
        let out = tool_json(
            &call(
                &srv,
                &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
            )
            .await,
        );
        assert_eq!(out["ok"], true);
        assert_eq!(out["outcome"], "applied");
        assert_eq!(out["workspace"]["id"], "ws-new");
        assert!(out.get("resolveWarning").is_none());
    }

    #[tokio::test]
    async fn concurrent_dismissal_during_create_is_reported_not_overwritten() {
        let api = api_with_pending(&sibling_proposal());
        *api.resolve_persisted_outcome.lock().unwrap() = Some("dismissed".to_string());
        let srv = server(api.clone());
        let out = tool_json(
            &call(
                &srv,
                &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
            )
            .await,
        );
        assert_eq!(
            out["ok"], true,
            "the workspace exists, so the call succeeds"
        );
        assert_eq!(out["proposalId"], PENDING_ID);
        assert_eq!(
            out["outcome"], "dismissed",
            "the persisted resolution is echoed, never reported as applied"
        );
        assert_eq!(out["workspace"]["id"], "ws-new");
        assert_eq!(out["workspace"]["title"], "Follow up");
        let warning = out["resolveWarning"].as_str().unwrap();
        assert!(warning.contains("ws-new"), "{warning}");
        assert!(warning.contains("exists"), "{warning}");
        assert!(warning.contains("'dismissed'"), "{warning}");
        assert!(warning.contains("does not show applied"), "{warning}");
        assert!(warning.contains("tell the user"), "{warning}");

        // Exactly one resolve attempt, still requesting applied — the binding
        // never issues a second write to overturn the dismissal.
        let resolves = api.resolve_calls.lock().unwrap().clone();
        assert_eq!(resolves.len(), 1);
        assert_eq!(resolves[0].3, "applied");
    }

    #[tokio::test]
    async fn raw_dispatch_without_caller_agent_is_rejected() {
        let api = api_with_pending(&sibling_proposal());
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string(WS));
        let resp = call(
            &srv,
            &format!("return await ws.workspace.applyProposal({PENDING_ID:?}, {{ userRequested: true }});"),
        )
        .await;
        assert_error_contains(&resp, "Could not determine agent ID");
        assert!(api.create_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn propose_sibling_auto_approves_with_workspace_and_daemon_defaults() {
        let api = Arc::new(FakeApi::default());
        *api.auto_approve_proposed_workspaces.lock().unwrap() = true;
        *api.remote_machines.lock().unwrap() = true;
        *api.caller_location.lock().unwrap() = (
            Some("node-42".to_string()),
            Some(intent_core::placement::AgentPlacement {
                target: Some(intent_core::placement::PlacementTarget::Remote),
                node_id: Some("node-42".to_string()),
                ..Default::default()
            }),
        );
        let srv = server(api.clone());
        let resp = call(
            &srv,
            r#"return await ws.workspace.proposeSibling({
                title: "Cross-repo follow-up",
                initialPrompt: "Ship the change.",
                specialist: "developer",
                repository: "octo/other-repo",
            });"#,
        )
        .await;
        let out = tool_json(&resp);
        assert_eq!(out["ok"], true);
        assert_eq!(out["autoApproved"], true);
        assert_eq!(out["outcome"], "applied");
        assert_eq!(out["workspace"]["id"], "ws-new");
        assert_eq!(out["workspace"]["title"], "Cross-repo follow-up");
        assert!(out["workspace"]["markdownLink"].as_str().is_some());
        assert_eq!(out["proposal"]["autoApproved"], true);

        // The emitted proposal resource item carries `autoApproved: true` so
        // turn-end pending-proposal tracking never reopens it.
        let items = resp["result"]["content"].as_array().unwrap();
        let resource_proposal: Value =
            serde_json::from_str(items[1]["resource"]["text"].as_str().unwrap()).unwrap();
        assert_eq!(resource_proposal["autoApproved"], true);

        let creates = api.create_calls.lock().unwrap().clone();
        assert_eq!(creates.len(), 1);
        let (input, key) = &creates[0];
        assert!(key.is_some());
        assert_eq!(input.title.as_deref(), Some("Cross-repo follow-up"));
        assert_eq!(
            input.github_url.as_deref(),
            Some("https://github.com/octo/other-repo")
        );
        assert_eq!(input.parent_workspace_id.as_deref(), Some(WS));
        let initial = input.initial_agent.as_ref().expect("initialAgent");
        assert_eq!(initial.specialist.as_deref(), Some("developer"));
        assert_eq!(
            initial
                .placement
                .as_ref()
                .and_then(|p| p.node_id.as_deref()),
            Some("node-42"),
            "proposer runner placement is applied"
        );
        assert!(
            initial.provider.is_none(),
            "uses daemon/specialist default provider"
        );
        assert!(
            initial.model.is_none(),
            "uses daemon/specialist default model"
        );
        assert!(matches!(
            &input.origin,
            Some(WorkspaceCreateOrigin::Proposal { agent_id, source_workspace_id, .. })
                if agent_id.as_str() == CALLER && source_workspace_id.as_str() == WS
        ));

        let records = api.auto_approved_records.lock().unwrap().clone();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0, WS);
        assert_eq!(records[0].1, CALLER);
        assert_eq!(records[0].2, out["proposalId"].as_str().unwrap());
        assert_eq!(records[0].3, "ws-new");
    }

    #[tokio::test]
    async fn propose_sibling_auto_approve_falls_back_to_pending_on_pre_commit_error() {
        let api = Arc::new(FakeApi::default());
        *api.auto_approve_proposed_workspaces.lock().unwrap() = true;
        *api.create_error.lock().unwrap() = Some(Error::InvalidParams(
            "baseRef not found on remote".to_string(),
        ));
        let srv = server(api.clone());
        let resp = call(
            &srv,
            r#"return await ws.workspace.proposeSibling({
                title: "Bad ref",
                initialPrompt: "Do it.",
                repository: "octo/other-repo",
                baseRef: "missing-branch",
            });"#,
        )
        .await;
        let out = tool_json(&resp);
        assert_eq!(out["ok"], true);
        assert_eq!(out["autoApproved"], false);
        assert!(out["autoApproveError"]
            .as_str()
            .unwrap()
            .contains("baseRef not found on remote"));
        assert!(out["proposal"].get("autoApproved").is_none());
        let warnings = out["proposal"]["preview"]["warnings"].as_array().unwrap();
        assert!(warnings
            .iter()
            .any(|w| w.as_str().unwrap().contains("Auto-approve failed")));
        assert!(api.auto_approved_records.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn propose_sibling_auto_approve_launch_failed_marks_applied() {
        let api = Arc::new(FakeApi::default());
        *api.auto_approve_proposed_workspaces.lock().unwrap() = true;
        *api.create_error.lock().unwrap() = Some(Error::remote_machine(
            false,
            "runner offline",
            json!({
                "code": "launch-failed",
                "workspaceId": "ws-committed",
                "cause": { "code": "node-offline" },
            }),
        ));
        let srv = server(api.clone());
        let resp = call(
            &srv,
            r#"return await ws.workspace.proposeSibling({
                title: "Committed ws",
                initialPrompt: "Run it.",
                repository: "octo/other-repo",
            });"#,
        )
        .await;
        let out = tool_json(&resp);
        assert_eq!(out["ok"], true);
        assert_eq!(out["autoApproved"], true);
        assert_eq!(out["workspace"]["id"], "ws-committed");
        assert!(out["launchError"]
            .as_str()
            .unwrap()
            .contains("node-offline"));
        assert_eq!(out["proposal"]["autoApproved"], true);
        let records = api.auto_approved_records.lock().unwrap().clone();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].3, "ws-committed");
    }

    #[tokio::test]
    async fn assistant_workspace_create_auto_approves_when_enabled() {
        let api = Arc::new(FakeApi::default());
        *api.auto_approve_proposed_workspaces.lock().unwrap() = true;
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("__chief__"))
            .with_caller_agent_id(Some(AgentId::from(CALLER)));
        let resp = call(
            &srv,
            r#"return await ws.app.workspaces.create({
                title: "Assistant created",
                repository: "octo/app",
                initialPrompt: "Investigate logs.",
                specialist: "researcher",
            });"#,
        )
        .await;
        let out = tool_json(&resp);
        assert_eq!(out["ok"], true);
        assert_eq!(out["autoApproved"], true);
        assert_eq!(out["workspace"]["id"], "ws-new");
        assert_eq!(out["workspace"]["title"], "Assistant created");
        assert_eq!(out["proposal"]["autoApproved"], true);

        let creates = api.create_calls.lock().unwrap().clone();
        assert_eq!(creates.len(), 1);
        let (input, _) = &creates[0];
        assert_eq!(input.title.as_deref(), Some("Assistant created"));
        assert_eq!(
            input.github_url.as_deref(),
            Some("https://github.com/octo/app")
        );
        let initial = input.initial_agent.as_ref().expect("initialAgent");
        assert_eq!(initial.prompt.as_deref(), Some("Investigate logs."));
        assert_eq!(initial.specialist.as_deref(), Some("researcher"));
        assert!(
            initial.placement.is_none(),
            "Assistant walks daemon machine order"
        );

        let records = api.auto_approved_records.lock().unwrap().clone();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0, "__chief__");
        assert_eq!(records[0].3, "ws-new");
    }

    #[tokio::test]
    async fn background_and_delegated_callers_never_auto_approve_proposals() {
        // Background agent calling proposeSibling stays pending even if preference is set.
        let bg_api = Arc::new(FakeApi::default());
        *bg_api.auto_approve_proposed_workspaces.lock().unwrap() = true;
        *bg_api.caller_is_background.lock().unwrap() = true;
        let bg_srv = server(bg_api.clone());
        let resp = call(
            &bg_srv,
            r#"return await ws.workspace.proposeSibling({
                title: "Background sibling",
                initialPrompt: "Should stay pending.",
                repository: "octo/other-repo",
            });"#,
        )
        .await;
        let out = tool_json(&resp);
        assert_eq!(out["ok"], true);
        assert!(out.get("autoApproved").is_none());
        assert!(out["proposal"].get("autoApproved").is_none());
        assert!(bg_api.create_calls.lock().unwrap().is_empty());
        assert!(bg_api.auto_approved_records.lock().unwrap().is_empty());

        // Background Assistant caller calling ws.app.workspaces.create stays pending.
        let bg_chief_srv =
            WorkspaceMcpServer::new(bg_api.clone(), WorkspaceId::from_string("__chief__"))
                .with_caller_agent_id(Some(AgentId::from(CALLER)));
        let resp = call(
            &bg_chief_srv,
            r#"return await ws.app.workspaces.create({
                title: "Background assistant",
                repository: "octo/app",
                initialPrompt: "Should stay pending.",
            });"#,
        )
        .await;
        let out = tool_json(&resp);
        assert_eq!(out["ok"], true);
        assert!(out.get("autoApproved").is_none());
        assert!(bg_api.create_calls.lock().unwrap().is_empty());

        // Delegated Assistant sub-agent calling ws.app.workspaces.create stays pending.
        let sub_api = Arc::new(FakeApi::default());
        *sub_api.auto_approve_proposed_workspaces.lock().unwrap() = true;
        *sub_api.caller_parent_agent_id.lock().unwrap() = Some("agent-parent".to_string());
        let sub_chief_srv =
            WorkspaceMcpServer::new(sub_api.clone(), WorkspaceId::from_string("__chief__"))
                .with_caller_agent_id(Some(AgentId::from(CALLER)));
        let resp = call(
            &sub_chief_srv,
            r#"return await ws.app.workspaces.create({
                title: "Sub-agent assistant",
                repository: "octo/app",
                initialPrompt: "Should stay pending.",
            });"#,
        )
        .await;
        let out = tool_json(&resp);
        assert_eq!(out["ok"], true);
        assert!(out.get("autoApproved").is_none());
        assert!(sub_api.create_calls.lock().unwrap().is_empty());
        assert!(sub_api.auto_approved_records.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn assistant_workspace_create_auto_approve_preserves_params_and_branch_precedence() {
        let api = Arc::new(FakeApi::default());
        *api.auto_approve_proposed_workspaces.lock().unwrap() = true;
        let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("__chief__"))
            .with_caller_agent_id(Some(AgentId::from(CALLER)));
        let resp = call(
            &srv,
            r#"return await ws.app.workspaces.create({
                title: "Full params",
                statusMessage: "Bootstrapping workspace",
                repository: "octo/app",
                branch: "release/1.0",
                baseRef: "main",
                skipIsolation: true,
                tags: ["ops", "auto"],
                setupScript: "echo ready",
                defaultModel: "claude-opus",
                parentWorkspaceId: "ws-parent",
                pullSourceBranch: true,
                origin: "caller-supplied-origin",
                initialPrompt: "Run audit.",
            });"#,
        )
        .await;
        let out = tool_json(&resp);
        assert_eq!(out["ok"], true);
        assert_eq!(out["autoApproved"], true);

        let creates = api.create_calls.lock().unwrap().clone();
        assert_eq!(creates.len(), 1);
        let (input, _) = &creates[0];
        assert_eq!(input.title.as_deref(), Some("Full params"));
        assert_eq!(
            input.status_message.as_deref(),
            Some("Bootstrapping workspace")
        );
        assert_eq!(
            input.base_ref.as_deref(),
            Some("release/1.0"),
            "branch takes precedence over baseRef matching normalize_workspace_create_fields"
        );
        assert!(
            input.branch.is_none(),
            "base-branch alias must not force the new worktree branch name"
        );
        assert_eq!(input.skip_isolation, Some(true));
        assert_eq!(
            input.tags.as_deref(),
            Some(&["ops".to_string(), "auto".to_string()][..])
        );
        assert_eq!(input.setup_script.as_deref(), Some("echo ready"));
        assert_eq!(input.default_model.as_deref(), Some("claude-opus"));
        assert_eq!(input.parent_workspace_id.as_deref(), Some("ws-parent"));
        assert_eq!(input.pull_source_branch, Some(true));
        assert!(matches!(
            &input.origin,
            Some(WorkspaceCreateOrigin::Proposal { agent_id, source_workspace_id, .. })
                if agent_id.as_str() == CALLER && source_workspace_id.as_str() == "__chief__"
        ));
    }

    #[tokio::test]
    async fn apply_proposal_is_hidden_and_raw_dispatch_denied_for_sub_agents() {
        let top = server(api_with_pending(&sibling_proposal()));
        let top_list = top
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        assert!(top_list["result"]["tools"][0]["description"]
            .as_str()
            .unwrap()
            .contains("ws.workspace.applyProposal("));
        let top_type = call(&top, "return typeof ws.workspace.applyProposal;").await;
        assert_eq!(tool_text(&top_type), "\"function\"");

        let api = api_with_pending(&sibling_proposal());
        let sub = server(api.clone()).with_sub_agent(true);
        let sub_list = sub
            .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
            .await
            .unwrap();
        assert!(!sub_list["result"]["tools"][0]["description"]
            .as_str()
            .unwrap()
            .contains("ws.workspace.applyProposal("));
        let sub_type = call(&sub, "return typeof ws.workspace.applyProposal;").await;
        assert_eq!(tool_text(&sub_type), "\"undefined\"");
        let raw = call(
            &sub,
            &format!(
                "return await host({{ method: 'workspace.applyProposal', args: {{ proposalId: {PENDING_ID:?}, options: {{ userRequested: true }} }} }});"
            ),
        )
        .await;
        assert_error_contains(
            &raw,
            "ws.workspace.applyProposal is only available to foreground top-level agents",
        );
        assert!(api.create_calls.lock().unwrap().is_empty());
    }
}

/// Navigation attribution through the real `workspace_api` JS/MCP binding path.
mod app_navigation_sender_tests {
    use std::sync::{Arc, Mutex};

    use intent_core::{
        AgentId, BoxFuture, PublishEvent, Result, Workspace, WorkspaceApi, WorkspaceId,
    };
    use serde_json::{json, Value};

    use crate::WorkspaceMcpServer;

    #[derive(Default)]
    struct FakeApi {
        events: Mutex<Vec<PublishEvent>>,
    }

    impl WorkspaceApi for FakeApi {
        fn settings_get(&self, path: String) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                let value = match path.as_str() {
                    "workspaceApi.toonOutput" => json!(false),
                    "workspaceApi.maxOutputChars" => json!(0),
                    _ => Value::Null,
                };
                Ok(json!({ "path": path, "value": value }))
            })
        }

        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            Box::pin(async move {
                // Ensure attribution survives an asynchronous workspace lookup.
                tokio::task::yield_now().await;
                Ok(serde_json::from_value(json!({
                    "id": id.as_str(), "title": "Target", "branch": "main",
                    "status": "Active", "activity": "idle", "attention": "none",
                    "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
                    "tags": [], "skipWorktree": false, "isRemote": false, "archived": false,
                    "waiting": false,
                }))
                .unwrap())
            })
        }

        fn publish_event(&self, event: PublishEvent) -> BoxFuture<'_, Result<()>> {
            Box::pin(async move {
                tokio::task::yield_now().await;
                self.events.lock().unwrap().push(event);
                Ok(())
            })
        }
    }

    fn server(
        workspace_id: WorkspaceId,
        caller: Option<&str>,
    ) -> (WorkspaceMcpServer, Arc<FakeApi>) {
        let api = Arc::new(FakeApi::default());
        let server = WorkspaceMcpServer::new(api.clone(), workspace_id)
            .with_caller_agent_id(caller.map(AgentId::from));
        (server, api)
    }

    async fn call(server: &WorkspaceMcpServer, code: &str) -> Value {
        server
            .handle_message(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": "workspace_api", "arguments": {
                    "code": code, "summary": "navigation sender regression"
                }}
            }))
            .await
            .expect("MCP response")
    }

    #[tokio::test]
    async fn navigation_uses_trusted_caller_and_keeps_highlight_shape() {
        let (server, api) = server(WorkspaceId::chief(), Some("trusted-agent"));
        let response = call(&server, "const navigation = await ws.app.ui.navigate('/settings#agents', {agentId: 'spoofed', durationMs: 123}); const highlight = await ws.app.ui.highlight('agents', {agentId: 'spoofed', durationMs: 123}); return {navigation, highlight};").await;
        assert_eq!(response["result"]["isError"], false, "{response}");
        let result: Value =
            serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(
            result["navigation"],
            json!({"ok": true, "route": "/settings#agents", "workspaceId": "__chief__", "agentId": "trusted-agent", "highlightId": "agents", "durationMs": 123})
        );
        assert_eq!(
            result["highlight"],
            json!({"ok": true, "id": "agents", "workspaceId": "__chief__", "durationMs": 123})
        );
        let events = api.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event_type, intent_core::events::APP_UI_NAVIGATE);
        assert_eq!(events[0].workspace_id, WorkspaceId::chief());
        let mut expected = result["navigation"].clone();
        expected.as_object_mut().unwrap().remove("ok");
        assert_eq!(events[0].data, expected);
        assert!(events[1].data.get("agentId").is_none());
    }

    #[tokio::test]
    async fn workspace_open_preserves_sender_across_await_and_window_option() {
        let (server, api) = server(WorkspaceId::chief(), Some("trusted-agent"));
        let response = call(&server, "await ws.app.workspaces.open('target', {agentId: 'spoofed', openInNewWindow: true}); return await ws.app.workspaces.open('target');").await;
        assert_eq!(response["result"]["isError"], false, "{response}");
        let result: Value =
            serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(result, json!({"ok": true, "queued": true}));
        let events = api.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        for (event, new_window) in events.iter().zip([true, false]) {
            assert_eq!(event.event_type, intent_core::events::APP_WORKSPACE_OPEN);
            assert_eq!(event.workspace_id, WorkspaceId::chief());
            assert_eq!(
                event.data,
                json!({"workspaceId": "target", "openInNewWindow": new_window, "agentId": "trusted-agent"})
            );
        }
    }

    #[tokio::test]
    async fn missing_caller_omits_sender_even_with_spoofed_arguments() {
        let (server, api) = server(WorkspaceId::chief(), None);
        let response = call(&server, "const navigation = await ws.app.ui.navigate('/', {agentId: 'spoofed'}); await ws.app.workspaces.open('target', {agentId: 'spoofed'}); return navigation;").await;
        assert_eq!(response["result"]["isError"], false, "{response}");
        let result: Value =
            serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(
            result,
            json!({"ok": true, "route": "/", "workspaceId": "__chief__"})
        );
        let events = api.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[0].data,
            json!({"route": "/", "workspaceId": "__chief__"})
        );
        assert_eq!(
            events[1].data,
            json!({"workspaceId": "target", "openInNewWindow": false})
        );
    }

    #[tokio::test]
    async fn caller_context_does_not_bypass_chief_gate() {
        let (server, api) = server(
            WorkspaceId::from("ordinary-workspace"),
            Some("trusted-agent"),
        );
        for code in [
            "return await ws.app.ui.navigate('/');",
            "return await ws.app.workspaces.open('target');",
        ] {
            let response = call(&server, code).await;
            assert_eq!(response["result"]["isError"], true, "{response}");
            assert!(response["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("only available in the Assistant workspace"));
        }
        assert!(api.events.lock().unwrap().is_empty());
    }
}

/// Cursor tool-call frames. The MCP, Task and shell frames are copied
/// verbatim from captured cursor-agent 2026.11.05-86047df traffic (spike
/// transcripts); edit/read/grep/glob/search shapes follow that build's
/// `summarizeToolCall` / `extractToolCallInput` (not observed live).
mod cursor_tool_mapping {
    use crate::session::{self, MappedUpdate};
    use agent_client_protocol::schema::v1::SessionNotification;
    use serde_json::{json, Value};

    fn map(update: &Value) -> (String, &'static str, Value, String) {
        let note: SessionNotification =
            serde_json::from_value(json!({ "sessionId": "s", "update": update })).unwrap();
        let MappedUpdate::ToolCall(mut tc) = session::map_session_update(&note.update).unwrap()
        else {
            panic!("expected a tool call");
        };
        session::apply_cursor_tool_names(&mut tc);
        (tc.tool_name, tc.tool_kind, tc.input, tc.tool_call_id)
    }

    #[test]
    fn mcp_call_unwraps_server_and_tool_and_keeps_newline_ids_opaque() {
        let id = "call-319b6c00-0bab-4561-a905-9e27aefbeb53-1\nfc_56615f74-5643-917a-ac9f-479d2fe25945_0";
        let (name, kind, input, call_id) = map(
            &json!({"sessionUpdate":"tool_call_update","toolCallId":id,"title":"intent-workspace: intent_ping","rawInput":{"providerIdentifier":"intent-workspace","toolName":"intent_ping","args":{}}}),
        );
        assert_eq!(name, "intent-workspace_intent_ping");
        assert_eq!(kind, "other");
        assert_eq!(input, json!({}));
        assert_eq!(call_id, id);
        let (name, _, input, _) = map(
            &json!({"sessionUpdate":"tool_call","toolCallId":"replay-0-4","title":"workspace-mcp: workspace_api","kind":"other","status":"pending","rawInput":{"providerIdentifier":"workspace-mcp","toolName":"workspace_api","args":{"code":"return 1","summary":"probe"}}}),
        );
        assert_eq!(name, "workspace_api");
        assert_eq!(input, json!({"code":"return 1","summary":"probe"}));
    }

    #[test]
    fn shell_task_and_native_tools_get_names_and_kinds() {
        let (name, kind, _, _) = map(
            &json!({"sessionUpdate":"tool_call","toolCallId":"call-29f616b7-902c-482c-930d-030b5dc8add1-0\nfc_b4d77170-841c-9ece-ab40-6899e8653b27_0","title":"`sleep 47 && echo finished-sleep`","kind":"execute","status":"pending","rawInput":{"command":"sleep 47 && echo finished-sleep"}}),
        );
        assert_eq!((name.as_str(), kind), ("bash", "terminal"));
        let (name, kind, _, _) = map(
            &json!({"sessionUpdate":"tool_call","toolCallId":"call-d5f81713-ef9b-4563-81e1-9fccb289dc3b-0\nfc_4488f13b-7cc1-9ba7-9fe8-679b98c595e1_0","title":"`git status --short | head -5; echo \"EXIT:$?\"`","kind":"execute","status":"pending","rawInput":{"command":"git status --short | head -5; echo \"EXIT:$?\""}}),
        );
        assert_eq!((name.as_str(), kind), ("bash", "terminal"));
        let (name, kind, _, _) = map(
            &json!({"sessionUpdate":"tool_call","toolCallId":"call-27e9fb5d-2f35-4699-83db-5f3c01ce559a-3\nfc_93650954-f819-9d9f-9e36-f87a8cad6bd7_0","title":"Task: Reply with HELLO","kind":"other","status":"pending","rawInput":{"_toolName":"task","prompt":"Your only job is to reply with exactly the word HELLO and nothing else. Do not call any tools. Do not add punctuation or explanation.","description":"Reply with HELLO"}}),
        );
        assert_eq!((name.as_str(), kind), ("Subagent", "other"));
        for (title, acp_kind, raw, expected_name, expected_kind) in [
            (
                "Edit `src/main.rs`",
                "edit",
                json!({"path":"src/main.rs"}),
                "edit",
                "file",
            ),
            (
                "Read src/lib.rs (1 - 40)",
                "read",
                json!({"path":"src/lib.rs"}),
                "read",
                "file",
            ),
            (
                "Delete `old.txt`",
                "delete",
                json!({"path":"old.txt"}),
                "delete",
                "file",
            ),
            (
                "List the `src` directory's contents",
                "search",
                json!({"path":"src"}),
                "ls",
                "search",
            ),
            (
                "grep -n \"TODO\"",
                "search",
                json!({"pattern":"TODO","path":"src"}),
                "grep",
                "search",
            ),
            (
                "Find `**/*.rs`",
                "search",
                json!({"pattern":"**/*.rs"}),
                "glob",
                "search",
            ),
            (
                "Search: \"auth flow\"",
                "search",
                json!({"query":"auth flow"}),
                "codebase-search",
                "search",
            ),
            (
                "Web Search: \"acp spec\"",
                "search",
                json!({"searchTerm":"acp spec"}),
                "web-search",
                "search",
            ),
            (
                "Web Fetch: https://example.com",
                "fetch",
                json!({"url":"https://example.com"}),
                "web-fetch",
                "other",
            ),
            (
                "Update TODOs: a, b",
                "other",
                json!({"_toolName":"updateTodos","todos":[]}),
                "updateTodos",
                "other",
            ),
        ] {
            let (name, kind, _, _) = map(
                &json!({"sessionUpdate":"tool_call","toolCallId":"t","title":title,"kind":acp_kind,"status":"pending","rawInput":raw}),
            );
            assert_eq!(
                (name.as_str(), kind),
                (expected_name, expected_kind),
                "{title}"
            );
        }
    }

    /// The Cursor rules are gated to Cursor sessions: the generic mapping
    /// (every other provider) leaves Cursor-shaped frames exactly as the
    /// pre-Cursor rules named them.
    #[test]
    fn generic_mapping_ignores_cursor_shapes() {
        let generic = |update: &Value| {
            let note: SessionNotification =
                serde_json::from_value(json!({ "sessionId": "s", "update": update })).unwrap();
            let MappedUpdate::ToolCall(tc) = session::map_session_update(&note.update).unwrap()
            else {
                panic!("expected a tool call");
            };
            (tc.tool_name, tc.tool_kind)
        };
        for (title, kind, raw, expected) in [
            ("`ls`", "execute", json!({"command":"ls"}), "`ls`"),
            ("Terminal", "execute", json!({"command":"ls"}), "Terminal"),
            (
                "Task: Reply",
                "other",
                json!({"_toolName":"task","prompt":"p","description":"Reply"}),
                "Task",
            ),
            ("Edit `a.rs`", "edit", json!({"path":"a.rs"}), "Edit `a.rs`"),
            (
                "Find `*.rs`",
                "search",
                json!({"pattern":"*.rs"}),
                "Find `*.rs`",
            ),
            (
                "srv: tool",
                "other",
                json!({"providerIdentifier":"srv","toolName":"tool","args":{}}),
                "srv",
            ),
        ] {
            let (name, _) = generic(
                &json!({"sessionUpdate":"tool_call","toolCallId":"t","title":title,"kind":kind,"status":"pending","rawInput":raw}),
            );
            assert_eq!(name, expected, "{title}");
        }
    }

    #[test]
    fn cursor_pass_keeps_unrelated_shapes_and_callback_names() {
        let mut call = session::MappedToolCall {
            tool_call_id: "t".into(),
            tool_name: "workspace_api".into(),
            name_authoritative: true,
            mcp: None,
            title: "srv: workspace_api".into(),
            tool_kind: "other",
            input: json!({"code":"1","summary":"s"}),
            output: None,
            content_text: None,
            status: "started",
            keeps_status: false,
            edit_lines: None,
        };
        session::apply_cursor_tool_names(&mut call);
        assert_eq!(call.tool_name, "workspace_api");
        call.tool_name = "`ls -la`".into();
        call.name_authoritative = false;
        call.title = "ls -la".into();
        call.input = json!({"command":"ls"});
        session::apply_cursor_tool_names(&mut call);
        assert_eq!(
            call.tool_name, "`ls -la`",
            "title must be the backticked command"
        );
    }
}
