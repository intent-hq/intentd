//! Unit and PTY integration tests for `providers.authFlow.*` (PROTOCOL §5.62).

#[cfg(unix)]
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(unix)]
use std::time::Duration;

use intent_core::{Error, WorkspaceApi as _};
use intent_store::Store;
use serde_json::json;
#[cfg(unix)]
use serde_json::Value;

use super::*;
use crate::events::EventBus;
#[cfg(unix)]
use crate::events::{Subscription, SubscriptionFilter};
use crate::settings::InMemorySecretStore;
use crate::test_support::test_tempdir;
use crate::tests::TempDb;
use crate::{Services, SettingsRegistry};

const FAKE_SETUP_TOKEN: &str = "sk-ant-oat01-TESTSECRETTOKEN1234567890abcdef";

struct Fixture {
    _db: TempDb,
    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "TempDir kept alive; only unix tests read path")
    )]
    root: tempfile::TempDir,
    svc: Services,
    #[cfg(unix)]
    bus: EventBus,
}

impl Fixture {
    async fn new() -> Self {
        let root = test_tempdir("claude-auth-flow-");
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open store");
        let bus = EventBus::new(store.clone());
        let data = root.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let registry =
            Arc::new(SettingsRegistry::load(data.join("config.toml")).expect("load registry"));
        let secrets = Arc::new(InMemorySecretStore::default());
        let svc = Services::new_isolated(store)
            .with_event_bus(bus.clone())
            .with_settings_registry(registry)
            .with_secret_store(secrets)
            .with_provider_profiles_dir(&data);
        svc.provider_auth_flow.set_skip_post_auth_probe(true);
        Self {
            _db: db,
            root,
            svc,
            #[cfg(unix)]
            bus,
        }
    }

    #[cfg(unix)]
    fn subscribe(&self) -> Subscription {
        self.bus.subscribe(SubscriptionFilter {
            event_types: vec![PROVIDERS_AUTH_FLOW_CHANGED.to_string()],
            ..Default::default()
        })
    }

    #[cfg(unix)]
    fn write_fake_cli(&self, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = self.root.path().join(name);
        std::fs::write(&path, body).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }
}

#[cfg(unix)]
async fn recv_flow_events_until(
    sub: &mut Subscription,
    mut pred: impl FnMut(&Value) -> bool,
) -> (Value, Vec<Value>) {
    let mut seen = Vec::new();
    let deadline =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for auth-flow event; seen={seen:?}"
        );
        let batch = tokio::time::timeout(remaining, sub.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for auth-flow event; seen={seen:?}"))
            .expect("subscription open");
        for event in batch {
            let ev = serde_json::to_value(&event).unwrap();
            if ev["type"] == PROVIDERS_AUTH_FLOW_CHANGED {
                let data = ev["data"].clone();
                let matched = pred(&data);
                seen.push(data.clone());
                if matched {
                    return (data, seen);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Pure parser, URL, callback, and redaction tests
// ---------------------------------------------------------------------------

#[test]
fn validate_auth_url_accepts_only_allowlisted_oauth_https_urls() {
    let parsed = validate_auth_url(
        "https://claude.com/cai/oauth/authorize?code=true&redirect_uri=http%3A%2F%2Flocalhost%3A43905%2Fcallback&state=abc",
    )
    .expect("claude.com oauth url");
    assert_eq!(parsed.callback_port, Some(43905));

    let manual = validate_auth_url("https://claude.ai/oauth/authorize?z-abc123")
        .expect("claude.ai manual url");
    assert_eq!(manual.callback_port, None);

    let ipv4 = validate_auth_url(
        "https://platform.claude.com/oauth/authorize?redirect_uri=http%3A%2F%2F127.0.0.1%3A9001%2Fcallback",
    )
    .expect("platform.claude.com");
    assert_eq!(ipv4.callback_port, Some(9001));

    // Rejected: non-https, phishing host, non-oauth path.
    assert!(validate_auth_url("http://claude.ai/oauth/authorize?x=1").is_none());
    assert!(validate_auth_url("https://evil.example/oauth/authorize?x=1").is_none());
    assert!(validate_auth_url("https://claude.ai/settings/billing").is_none());

    // Non-loopback redirect_uri yields no callback_port.
    let remote = validate_auth_url(
        "https://claude.ai/oauth/authorize?redirect_uri=https%3A%2F%2Fevil.example%2Fcb",
    )
    .expect("valid host");
    assert_eq!(remote.callback_port, None);
}

#[test]
fn validate_callback_query_requires_code_and_state_without_injection() {
    assert_eq!(
        validate_callback_query("?code=abc&state=xyz").unwrap(),
        "code=abc&state=xyz"
    );
    assert_eq!(
        validate_callback_query("code=abc&state=xyz").unwrap(),
        "code=abc&state=xyz"
    );
    for bad in [
        "",
        "code=abc",
        "state=xyz",
        "code=&state=xyz",
        "code=abc&state=xyz#frag",
        "code=abc&state=xyz/../../etc",
        "code=abc&state=x y",
        "code=abc\nstate=xyz",
    ] {
        assert!(
            validate_callback_query(bad).is_err(),
            "should reject {bad:?}"
        );
    }
}

#[test]
fn parse_submitted_code_distinguishes_callback_url_from_raw_code() {
    assert_eq!(
        parse_submitted_code("  abc123#state456  ").unwrap(),
        SubmittedInput::RawCode("abc123#state456".to_owned())
    );
    assert_eq!(
        parse_submitted_code("http://localhost:43905/callback?code=abc123&state=state456").unwrap(),
        SubmittedInput::CallbackUrl {
            query: "code=abc123&state=state456".to_owned(),
            code_hash_state: "abc123#state456".to_owned(),
        }
    );
    assert!(parse_submitted_code("").is_err());
    assert!(parse_submitted_code("line1\nline2").is_err());
}

#[test]
fn redact_diagnostic_strips_tokens_bearers_and_oauth_query_params() {
    let raw = format!(
        "Token {FAKE_SETUP_TOKEN} and sk-ant-api03-SECRETKEY1234567890 \n\
         Authorization: Bearer my-secret-jwt \n\
         callback?code=secretcode&state=secretstate"
    );
    let redacted = redact_diagnostic(&raw).expect("non-empty");
    assert!(!redacted.contains("TESTSECRETTOKEN"), "{redacted}");
    assert!(!redacted.contains("SECRETKEY"), "{redacted}");
    assert!(!redacted.contains("my-secret-jwt"), "{redacted}");
    assert!(!redacted.contains("secretcode"), "{redacted}");
    assert!(!redacted.contains("secretstate"), "{redacted}");
    assert!(redacted.contains("[REDACTED]"));
}

#[test]
fn parser_handles_ink_csi_cursor_forward_osc8_links_and_split_tokens() {
    let mut parser = ClaudeOutputParser::new(AuthFlowMode::SetupToken);

    // Ink encodes spaces with \x1b[1C and wraps URLs in OSC-8 hyperlinks.
    let chunk1 = b"Opening\x1b[1Cbrowser\x1b[1Cto\x1b[1Csign\x1b[1Cin...\r\n\
        \x1b]8;;https://claude.ai/oauth/authorize?Iabc123\x07\x1b[94mhttps://claude.ai/oauth/authorize?Iabc123\x1b[39m\x1b]8;;\x07\r\n\
        Paste\x1b[1Ccode\x1b[1Chere\x1b[1Cif\x1b[1Cprompted > ";
    let d1 = parser.push_bytes(chunk1);
    assert!(d1.snapshot_changed);
    assert!(!d1.token_captured);
    assert_eq!(
        parser.manual_auth_url.as_deref(),
        Some("https://claude.ai/oauth/authorize?Iabc123")
    );
    assert!(parser.accepts_code);

    // Token split right after an internal hyphen past the 16-char minimum must
    // NOT capture prematurely, and neither fragment may leak into diagnostics.
    let hyphen_token = "sk-ant-oat01-FIRSTHALF12345678-SECONDHALF987654";
    let part1 = format!("Your token is:\r\n{}", &hyphen_token[..31]); // ends right on '-'
    let part2 = format!("{}\r\nDone.\r\n", &hyphen_token[31..]);
    let d2 = parser.push_bytes(part1.as_bytes());
    assert!(!d2.token_captured, "must not capture prematurely at hyphen");
    // Even while incomplete, the partial token must already be redacted.
    let mid_diag = parser.redacted_diagnostic().unwrap_or_default();
    assert!(
        !mid_diag.contains("FIRSTHALF"),
        "prefix leaked mid-stream: {mid_diag}"
    );
    let d3 = parser.push_bytes(part2.as_bytes());
    assert!(d3.token_captured);
    assert_eq!(
        parser.setup_token.as_deref().map(String::as_str),
        Some(hyphen_token)
    );
    let diag = parser.redacted_diagnostic().unwrap_or_default();
    assert!(
        !diag.contains("FIRSTHALF") && !diag.contains("SECONDHALF"),
        "split token fragment leaked into diagnostic: {diag}"
    );
}

#[test]
fn parser_waits_for_delimiter_before_locking_in_split_manual_url() {
    let mut parser = ClaudeOutputParser::new(AuthFlowMode::AuthLogin);
    let d1 = parser.push_bytes(b"Open: https://claude.ai/oauth/authorize?z-first");
    assert!(
        parser.manual_auth_url.is_none(),
        "must not capture truncated URL before delimiter"
    );
    assert!(!d1.snapshot_changed);
    let d2 = parser.push_bytes(b"SecondPart\r\n");
    assert!(d2.snapshot_changed);
    assert_eq!(
        parser.manual_auth_url.as_deref(),
        Some("https://claude.ai/oauth/authorize?z-firstSecondPart")
    );
}

#[test]
fn parser_trims_multibyte_utf8_and_unicode_whitespace_without_panicking() {
    let mut parser = ClaudeOutputParser::new(AuthFlowMode::SetupToken);
    // Feed > 8 KiB of multibyte UTF-8 text separated by multibyte Unicode
    // whitespace (U+00A0 NBSP and U+2003 EM SPACE) with no ASCII newlines so
    // both `ingest_diagnostic_text` (> 4 KiB) and `scan_buf` (> 8 KiB) trim
    // across multibyte char boundaries.
    let unit = "é—日本語\u{00A0}サインイン\u{2003}";
    let mut payload = String::new();
    while payload.len() <= 9000 {
        payload.push_str(unit);
    }
    let d1 = parser.push_bytes(payload.as_bytes());
    assert!(!d1.token_captured);

    // A token following the multibyte flood must still be captured and redacted.
    let after = format!(" {FAKE_SETUP_TOKEN}\r\n");
    let d2 = parser.push_bytes(after.as_bytes());
    assert!(d2.token_captured);
    assert_eq!(
        parser.setup_token.as_deref().map(String::as_str),
        Some(FAKE_SETUP_TOKEN)
    );
    let diag = parser.redacted_diagnostic().unwrap_or_default();
    assert!(!diag.contains("TESTSECRETTOKEN"));
}

// ---------------------------------------------------------------------------
// Service & PTY integration tests
// ---------------------------------------------------------------------------

#[intent_test_macros::daemon_test]
async fn start_refuses_orchestrator_mode_and_unsupported_providers() {
    let fx = Fixture::new().await;

    let err = fx
        .svc
        .provider_auth_flow_start(json!({ "providerId": "codex", "mode": "authLogin" }))
        .await
        .unwrap_err();
    match err {
        Error::ProviderProfile(f) => assert_eq!(f.data["code"], "provider-unsupported"),
        other => panic!("expected provider-unsupported, got {other:?}"),
    }

    let orch = fx.svc.clone().with_orchestrator_mode(true);
    let err = orch
        .provider_auth_flow_start(json!({ "providerId": "claude-code", "mode": "authLogin" }))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::OrchestratorMode(_)), "got {err:?}");

    // system.capabilities advertises providerAuthFlow: 1 only on regular daemons.
    let reg_caps = fx.svc.system_capabilities().await.unwrap();
    assert_eq!(reg_caps["providerAuthFlow"], json!(1));
    let orch_caps = orch.system_capabilities().await.unwrap();
    assert!(orch_caps.get("providerAuthFlow").is_none());
    let node_caps = fx
        .svc
        .clone()
        .with_node_mode(true)
        .system_capabilities()
        .await
        .unwrap();
    assert!(node_caps.get("providerAuthFlow").is_none());
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn auth_login_captures_dual_urls_and_completes_via_deliver_callback() {
    let fx = Fixture::new().await;
    let script = fx.write_fake_cli(
        "fake-claude-login",
        r#"#!/usr/bin/env python3
import http.server, os, socketserver, subprocess, sys, urllib.parse

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        if parsed.path == "/callback" and qs.get("code") == ["cbcode"] and qs.get("state") == ["cbstate"]:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
            self.server.got_callback = True
        else:
            self.send_response(400)
            self.end_headers()
    def log_message(self, *args):
        pass

# HTTPServer.server_bind resolves getfqdn("127.0.0.1"), which stalls for seconds on macOS runners.
class Server(http.server.HTTPServer):
    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]

srv = Server(("127.0.0.1", 0), Handler)
srv.got_callback = False
port = srv.server_address[1]
browser = os.environ["BROWSER"]
url = f"https://claude.com/cai/oauth/authorize?code=true&redirect_uri=http%3A%2F%2Flocalhost%3A{port}%2Fcallback&state=cbstate"
subprocess.check_call([browser, url])
print("Opening browser to sign in...", flush=True)
print("https://claude.ai/oauth/authorize?z-manualtest", flush=True)
print("Paste code here if prompted > ", end="", flush=True)
srv.timeout = 8.0
srv.handle_request()
sys.exit(0 if srv.got_callback else 2)
"#,
    );
    fx.svc.provider_auth_flow.set_cli_override(Some(script));

    let mut sub = fx.subscribe();
    let started = fx
        .svc
        .provider_auth_flow_start(json!({
            "providerId": "claude-code",
            "mode": "authLogin"
        }))
        .await
        .expect("start authLogin");
    let flow_id = started["flowId"].as_str().unwrap().to_owned();
    assert_eq!(started["phase"], "preparing");

    let (waiting, _) = recv_flow_events_until(&mut sub, |d| {
        d["flowId"] == flow_id
            && d["phase"] == "awaiting_browser"
            && d.get("browserAuthUrl").and_then(Value::as_str).is_some()
            && d.get("manualAuthUrl").and_then(Value::as_str).is_some()
            && d["acceptsCode"] == json!(true)
    })
    .await;
    assert!(waiting["callbackPort"].as_u64().unwrap() > 0);
    assert_eq!(
        waiting["manualAuthUrl"],
        "https://claude.ai/oauth/authorize?z-manualtest"
    );

    let delivered = fx
        .svc
        .provider_auth_flow_deliver_callback(flow_id.clone(), "code=cbcode&state=cbstate".into())
        .await
        .expect("deliverCallback");
    assert_eq!(delivered, json!({ "ok": true, "delivered": true }));

    let (done, all_events) = recv_flow_events_until(&mut sub, |d| {
        d["flowId"] == flow_id && d["phase"] == "succeeded"
    })
    .await;
    assert_eq!(done["providerRef"], "claude-code");
    for ev in &all_events {
        let serialized = ev.to_string();
        assert!(
            !serialized.contains("cbcode"),
            "callback code leaked: {serialized}"
        );
    }
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn setup_token_persists_profile_directly_and_never_leaks_secret_on_wire() {
    let fx = Fixture::new().await;
    let script = fx.write_fake_cli(
        "fake-claude-setup-token",
        &format!(
            r#"#!/usr/bin/env python3
import os, subprocess, sys

# Must run in an isolated temp CLAUDE_CONFIG_DIR with API/OAuth vars unset.
assert "CLAUDE_CONFIG_DIR" in os.environ and "intent-claude-auth-" in os.environ["CLAUDE_CONFIG_DIR"]
for forbidden in ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"):
    assert forbidden not in os.environ, f"{{forbidden}} should be unset"

browser = os.environ["BROWSER"]
subprocess.check_call([browser, "https://claude.com/cai/oauth/authorize?code=true&redirect_uri=http%3A%2F%2Flocalhost%3A45123%2Fcallback&scope=user%3Ainference"])
sys.stdout.write("Browser didn't open?\r\nhttps://claude.ai/oauth/authorize?Imanualsetup\r\nPaste\x1b[1Ccode\x1b[1Chere\x1b[1Cif\x1b[1Cprompted > ")
sys.stdout.flush()
line = sys.stdin.readline().strip()
assert line == "usercode#userstate", f"unexpected stdin: {{line!r}}"
print("\nLong-lived token created:", flush=True)
print("{FAKE_SETUP_TOKEN}", flush=True)
sys.exit(0)
"#
        ),
    );
    fx.svc.provider_auth_flow.set_cli_override(Some(script));

    let mut sub = fx.subscribe();
    let started = fx
        .svc
        .provider_auth_flow_start(json!({
            "providerId": "claude-code",
            "mode": "setupToken",
            "profileName": "My Claude Sub",
            "backup": true,
            "remoteCompatible": true
        }))
        .await
        .expect("start setupToken");
    let flow_id = started["flowId"].as_str().unwrap().to_owned();

    let (_waiting, _) = recv_flow_events_until(&mut sub, |d| {
        d["flowId"] == flow_id
            && d["phase"] == "awaiting_browser"
            && d["acceptsCode"] == json!(true)
    })
    .await;

    let submitted = fx
        .svc
        .provider_auth_flow_submit_code(flow_id.clone(), "usercode#userstate".into())
        .await
        .expect("submitCode");
    assert_eq!(submitted, json!({ "ok": true, "accepted": true }));

    let (done, all_events) = recv_flow_events_until(&mut sub, |d| {
        d["flowId"] == flow_id && d["phase"] == "succeeded"
    })
    .await;
    let profile_id = done["profileId"].as_str().expect("profileId").to_owned();
    let provider_ref = done["providerRef"]
        .as_str()
        .expect("providerRef")
        .to_owned();
    assert_eq!(provider_ref, format!("claude-code@{profile_id}"));

    // Secret must NEVER appear in events or status responses.
    let status = fx
        .svc
        .provider_auth_flow_status(Some(flow_id))
        .await
        .expect("status");
    assert!(!status.to_string().contains("TESTSECRETTOKEN"));
    for ev in &all_events {
        assert!(!ev.to_string().contains("TESTSECRETTOKEN"));
    }

    // Profile must exist in ProviderProfileStore with the captured token and unsets.
    let listed = fx
        .svc
        .provider_profiles_list(Some("claude-code".into()))
        .await
        .expect("list profiles");
    let profile = listed["profiles"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == profile_id)
        .expect("saved profile");
    assert_eq!(profile["name"], "My Claude Sub");
    assert_eq!(profile["backup"], json!(true));
    assert_eq!(profile["remoteCompatible"], json!(true));

    let resolved = fx
        .svc
        .resolve_profile_env(&provider_ref)
        .await
        .expect("resolve env")
        .expect("overlay present");
    let entries: Vec<_> = resolved.entries().collect();
    assert!(entries.contains(&("CLAUDE_CODE_OAUTH_TOKEN", Some(FAKE_SETUP_TOKEN))));
    assert!(entries.contains(&("ANTHROPIC_API_KEY", None)));
    assert!(entries.contains(&("ANTHROPIC_AUTH_TOKEN", None)));
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn cancel_is_flow_scoped_and_reaps_pty() {
    let fx = Fixture::new().await;
    let script = fx.write_fake_cli(
        "fake-claude-hang",
        r#"#!/usr/bin/env python3
import sys, time
print("https://claude.ai/oauth/authorize?z-hangtest", flush=True)
print("Paste code here if prompted > ", end="", flush=True)
time.sleep(60)
"#,
    );
    fx.svc.provider_auth_flow.set_cli_override(Some(script));

    let mut sub = fx.subscribe();
    let started = fx
        .svc
        .provider_auth_flow_start(json!({
            "providerId": "claude-code",
            "mode": "authLogin"
        }))
        .await
        .expect("start");
    let flow_id = started["flowId"].as_str().unwrap().to_owned();

    let _ = recv_flow_events_until(&mut sub, |d| {
        d["flowId"] == flow_id && d["phase"] == "awaiting_browser"
    })
    .await;

    // Stale flowId is a safe no-op.
    let stale = fx
        .svc
        .provider_auth_flow_cancel(Some("auth-flow-stale".into()))
        .await
        .unwrap();
    assert_eq!(stale, json!({ "ok": true, "cancelled": false }));

    // Matching flowId cancels and transitions to cancelled.
    let cancelled = fx
        .svc
        .provider_auth_flow_cancel(Some(flow_id.clone()))
        .await
        .unwrap();
    assert_eq!(cancelled, json!({ "ok": true, "cancelled": true }));

    let (ev, _) = recv_flow_events_until(&mut sub, |d| {
        d["flowId"] == flow_id && d["phase"] == "cancelled"
    })
    .await;
    assert_eq!(ev["phase"], "cancelled");
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn failed_flow_redacts_echoed_submitted_code_and_oauth_urls_from_diagnostic() {
    let fx = Fixture::new().await;
    let script = fx.write_fake_cli(
        "fake-claude-echo-fail",
        r#"#!/usr/bin/env python3
import sys
print("Open https://claude.ai/oauth/authorize?z-secret-outbound&state=outboundstate123", flush=True)
print("Paste code here if prompted > ", end="", flush=True)
line = sys.stdin.readline().strip()
print(f"OAuth exchange rejected for input {line}", flush=True)
sys.exit(1)
"#,
    );
    fx.svc.provider_auth_flow.set_cli_override(Some(script));

    let mut sub = fx.subscribe();
    let started = fx
        .svc
        .provider_auth_flow_start(json!({
            "providerId": "claude-code",
            "mode": "authLogin"
        }))
        .await
        .expect("start");
    let flow_id = started["flowId"].as_str().unwrap().to_owned();

    let _ = recv_flow_events_until(&mut sub, |d| {
        d["flowId"] == flow_id
            && d["phase"] == "awaiting_browser"
            && d["acceptsCode"] == json!(true)
    })
    .await;

    fx.svc
        .provider_auth_flow_submit_code(flow_id.clone(), "rawcode999#rawstate888".into())
        .await
        .expect("submitCode");

    let (failed, _) = recv_flow_events_until(&mut sub, |d| {
        d["flowId"] == flow_id && d["phase"] == "failed"
    })
    .await;
    let diag = failed["error"]["diagnostic"].as_str().unwrap_or_default();
    assert!(
        !diag.contains("rawcode999") && !diag.contains("rawstate888"),
        "echoed submitCode leaked into diagnostic: {diag}"
    );
    assert!(
        !diag.contains("outboundstate123") && !diag.contains("z-secret-outbound"),
        "outbound /oauth/ URL leaked into diagnostic: {diag}"
    );
    assert!(
        diag.contains("[REDACTED]"),
        "expected redaction marker: {diag}"
    );
}
