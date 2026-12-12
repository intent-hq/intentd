//! Unit tests for the provider-model parsers (canned adapter payloads only,
//! no network) and the codex probe's isolated-`CODEX_HOME` construction.

use serde_json::json;

use super::finish;
use super::parse::{
    build_unsloth_rows, estimate_model_bytes, fits_within_ram, gguf_bytes_fit_within_ram,
    parse_hf_unsloth_response, parse_param_count_billions,
};
use super::parse::{
    is_auth_required_error, parse_acp_config_option_models, parse_acp_models,
    parse_codex_acp_models, parse_opencode_models,
};
#[cfg(unix)]
use super::probe::exit_attribution;
use super::probe::ProbeError;

const GIB: u64 = 1024 * 1024 * 1024;

#[test]
fn dsh_catalog_flattens_grouped_model_options() {
    let payload = serde_json::from_str(include_str!("dsh-session-new.json")).unwrap();
    let rows = parse_acp_config_option_models(&payload, "dsh");
    assert_eq!(
        rows.iter()
            .map(|row| (row["id"].as_str().unwrap(), row["name"].as_str().unwrap()))
            .collect::<Vec<_>>(),
        [
            (
                "[\"deepseek-official\",\"deepseek-v4-flash\"]",
                "deepseek-v4-flash"
            ),
            (
                "[\"deepseek-official\",\"deepseek-v4-pro\"]",
                "deepseek-v4-pro"
            ),
            ("[\"anthropic\",\"claude-sonnet-4-5\"]", "claude-sonnet-4-5"),
        ]
    );
    for row in &rows {
        assert_eq!(row["provider"], "dsh");
        assert_eq!(row["effortLevels"], json!(["off", "low", "high", "max"]));
    }
    assert_eq!(
        rows.iter()
            .filter(|row| row["isDefault"] == true)
            .map(|row| row["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["deepseek-v4-flash"]
    );
}

#[test]
fn antigravity_catalog_lists_base_models_with_thought_levels() {
    let payload = serde_json::from_str(include_str!("antigravity-session-new.json")).unwrap();
    let rows = parse_acp_config_option_models(&payload, "antigravity");
    assert_eq!(
        rows.iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "gemini-4-carbon",
            "gemini-4-argon",
            "gemini-3.8-flash",
            "claude-opus-5-5",
            "claude-sonnet-5-5",
            "gpt-oss-120b-medium",
        ]
    );
    for row in &rows {
        assert_eq!(row["provider"], "antigravity");
        assert_eq!(row["effortLevels"], json!(["low", "medium", "high"]));
    }
    assert_eq!(
        rows.iter()
            .filter(|row| row["isDefault"] == true)
            .map(|row| row["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["gemini-4-carbon"]
    );
    // Without a model select, the effort-variant rows remain usable.
    let variants_only = json!({"models": payload["models"]});
    assert_eq!(
        parse_acp_config_option_models(&variants_only, "antigravity").len(),
        payload["models"]["availableModels"]
            .as_array()
            .unwrap()
            .len()
    );
}

#[test]
fn antigravity_auth_maps_required_unknown_timeout_and_empty_outcomes() {
    use super::antigravity_auth_outcome;
    assert_eq!(antigravity_auth_outcome(Ok(vec![json!(true)])), Some(true));
    assert_eq!(
        antigravity_auth_outcome(Err(ProbeError::Rpc(intent_acp::JsonRpcError {
            code: -32000,
            message: "Authentication required".into(),
            data: None,
        }))),
        Some(false)
    );
    for error in [
        ProbeError::Timeout,
        ProbeError::Empty,
        ProbeError::Spawn("missing executable".into()),
        ProbeError::Transport("malformed response".into()),
    ] {
        assert_eq!(antigravity_auth_outcome(Err(error)), None);
    }
}

/// A fake `agy` that records its argv and requests. A third request
/// (`authenticate` or a prompt) fails this discovery-only fixture.
#[cfg(unix)]
fn antigravity_mock_adapter(dir: &std::path::Path, session_result: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let bin = dir.join("agy");
    let requests = dir.join("requests.jsonl");
    let script = format!(
        r#"#!/bin/sh
if [ "$1" = --version ]; then echo 1.5.6; exit 0; fi
printf '%s\n' "$*" > '{}'
IFS= read -r init
printf '%s\n' "$init" >> '{}'
printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{}},"authMethods":[{{"id":"oauth-personal"}}]}}}}'
IFS= read -r session
printf '%s\n' "$session" >> '{}'
printf '%s\n' '{}'
if IFS= read -r unexpected; then exit 44; fi
"#,
        dir.join("argv.txt").display(),
        requests.display(),
        requests.display(),
        session_result.replace('\'', "'\"'\"'")
    );
    std::fs::write(&bin, script).unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    bin
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_probe_runs_agy_acp_in_a_separate_gemini_dir() {
    let dir = tempfile::tempdir().unwrap();
    let payload: serde_json::Value =
        serde_json::from_str(include_str!("antigravity-session-new.json")).unwrap();
    let response = json!({"jsonrpc": "2.0", "id": 2, "result": payload}).to_string();
    let bin = antigravity_mock_adapter(dir.path(), &response);
    let fetched = super::fetch_antigravity_models_in(Some(bin), None, None).await;
    assert_eq!(fetched.models.unwrap().len(), 6, "{:?}", fetched.warning);
    let argv = std::fs::read_to_string(dir.path().join("argv.txt")).unwrap();
    let parts: Vec<&str> = argv.split_whitespace().collect();
    assert_eq!(parts.len(), 3, "unexpected argv: {argv}");
    assert_eq!(parts[0], "acp");
    assert_eq!(parts[1], "--gemini-dir");
    assert!(
        parts[2].contains("intentd-antigravity-probe-"),
        "expected isolated temp gemini dir: {argv}"
    );
    assert!(
        !std::path::Path::new(parts[2]).exists(),
        "ephemeral probe dir must be removed after probe completes"
    );
    let requests: Vec<serde_json::Value> =
        std::fs::read_to_string(dir.path().join("requests.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
    assert_eq!(
        requests
            .iter()
            .map(|r| r["method"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["initialize", "session/new"]
    );
    assert_eq!(requests[1]["params"]["mcpServers"], json!([]));
}

#[cfg(unix)]
#[test]
fn isolated_antigravity_gemini_dir_seeds_only_private_auth_files() {
    use std::os::unix::fs::PermissionsExt;
    let user = tempfile::tempdir().unwrap();
    std::fs::write(user.path().join("antigravity-oauth-token"), "oauth-secret").unwrap();
    std::fs::create_dir_all(user.path().join("cache")).unwrap();
    std::fs::write(
        user.path().join("cache/acp-auth-state.json"),
        r#"{"methodId":"oauth-personal"}"#,
    )
    .unwrap();
    // Unrelated user files must not be copied into the probe dir.
    std::fs::create_dir_all(user.path().join("conversations")).unwrap();
    std::fs::write(user.path().join("conversations/chat.pb"), "history").unwrap();
    std::fs::write(user.path().join("settings.json"), "{}").unwrap();
    std::fs::write(user.path().join("mcp_config.json"), "{}").unwrap();
    std::fs::write(user.path().join("hooks.json"), "{}").unwrap();

    let probe = super::isolated_antigravity_gemini_dir(Some(user.path())).unwrap();
    let app_data = probe.path().join("antigravity-cli");
    let token = app_data.join("antigravity-oauth-token");
    let state = app_data.join("cache/acp-auth-state.json");

    assert_eq!(std::fs::read_to_string(&token).unwrap(), "oauth-secret");
    assert_eq!(
        std::fs::read_to_string(&state).unwrap(),
        r#"{"methodId":"oauth-personal"}"#
    );
    assert_eq!(
        std::fs::metadata(probe.path())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(&app_data).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(app_data.join("cache"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(&token).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::metadata(&state).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert!(!app_data.join("conversations").exists());
    assert!(!app_data.join("settings.json").exists());
    assert!(!app_data.join("mcp_config.json").exists());
    assert!(!app_data.join("hooks.json").exists());
}

/// Regression for headless Linux file-backed tokens: standard login writes
/// `~/.gemini/antigravity-cli/antigravity-oauth-token` (and
/// `cache/acp-auth-state.json`). The probe must recognize that login, keep
/// probe conversation writes out of the user's app-data dir, and immediately
/// report signed-out once the token is absent.
#[cfg(unix)]
#[tokio::test]
async fn antigravity_probe_recognizes_file_backed_login_and_isolates_history() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let user_app_data = dir.path().join("user-home/.gemini/antigravity-cli");
    std::fs::create_dir_all(user_app_data.join("cache")).unwrap();
    let payload: serde_json::Value =
        serde_json::from_str(include_str!("antigravity-session-new.json")).unwrap();
    let session_ok = json!({"jsonrpc": "2.0", "id": 2, "result": payload}).to_string();
    let session_unauth =
        json!({"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"Authentication required"}})
            .to_string();

    // Fake agy that checks `<--gemini-dir>/antigravity-cli/antigravity-oauth-token`
    // and writes a probe conversation file under that gemini dir.
    let bin = dir.path().join("agy");
    let script = format!(
        r#"#!/bin/sh
if [ "$1" = --version ]; then echo 1.5.14; exit 0; fi
gemini_dir=""
shift
while [ "$#" -gt 0 ]; do
  if [ "$1" = --gemini-dir ]; then gemini_dir="$2"; shift 2; continue; fi
  shift
done
app_dir="$gemini_dir/antigravity-cli"
mkdir -p "$app_dir/conversations"
printf 'probe-session\n' > "$app_dir/conversations/probe.pb"
IFS= read -r _init
printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{}}}}}}'
IFS= read -r _session
if [ -f "$app_dir/antigravity-oauth-token" ] && [ -f "$app_dir/cache/acp-auth-state.json" ]; then
  printf '%s\n' '{}'
else
  printf '%s\n' '{}'
fi
"#,
        session_ok.replace('\'', "'\"'\"'"),
        session_unauth.replace('\'', "'\"'\"'"),
    );
    std::fs::write(&bin, script).unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Signed out before login.
    assert_eq!(
        super::probe_antigravity_auth_in(bin.clone(), Some(&user_app_data), None).await,
        Some(false)
    );

    // Standard `agy acp --login` writes token + auth state in default app-data dir.
    std::fs::write(user_app_data.join("antigravity-oauth-token"), "token-bytes").unwrap();
    std::fs::write(
        user_app_data.join("cache/acp-auth-state.json"),
        r#"{"methodId":"oauth-personal"}"#,
    )
    .unwrap();

    assert_eq!(
        super::probe_antigravity_auth_in(bin.clone(), Some(&user_app_data), None).await,
        Some(true)
    );
    let fetched =
        super::fetch_antigravity_models_in(Some(bin.clone()), Some(&user_app_data), None).await;
    assert_eq!(fetched.models.unwrap().len(), 6, "{:?}", fetched.warning);
    assert!(
        !user_app_data.join("conversations").exists(),
        "probe must not write conversations into the user's app-data dir"
    );

    // Signing out removes the token; the next probe must immediately report signed-out.
    std::fs::remove_file(user_app_data.join("antigravity-oauth-token")).unwrap();
    assert_eq!(
        super::probe_antigravity_auth_in(bin.clone(), Some(&user_app_data), None).await,
        Some(false)
    );
    let fetched = super::fetch_antigravity_models_in(Some(bin), Some(&user_app_data), None).await;
    assert!(fetched.models.is_none());
    assert_eq!(
        fetched.warning.as_deref(),
        Some("antigravity: authentication required")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_auth_accepts_valid_empty_catalog_and_detects_sign_out() {
    let dir = tempfile::tempdir().unwrap();
    let bin = antigravity_mock_adapter(
        dir.path(),
        r#"{"jsonrpc":"2.0","id":2,"result":{"sessionId":"authenticated","models":{"availableModels":[]}}}"#,
    );
    assert_eq!(
        super::probe_antigravity_auth_in(bin, None, None).await,
        Some(true)
    );
    let notification_then_error = format!(
        "{}\n{}",
        json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"not-yet-ready","update":{}}}),
        json!({"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"Authentication required"}})
    );
    let bin = antigravity_mock_adapter(dir.path(), &notification_then_error);
    assert_eq!(
        super::probe_antigravity_auth_in(bin.clone(), None, None).await,
        Some(false)
    );
    let fetched = super::fetch_antigravity_models_in(Some(bin), None, None).await;
    assert!(fetched.models.is_none());
    assert_eq!(
        fetched.warning.as_deref(),
        Some("antigravity: authentication required")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_api_key_profile_probe_seeds_gemini_settings_and_excludes_oauth() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let user_app_data = dir.path().join("user-home/.gemini/antigravity-cli");
    std::fs::create_dir_all(&user_app_data).unwrap();
    std::fs::write(user_app_data.join("antigravity-oauth-token"), "user-oauth").unwrap();
    let payload: serde_json::Value =
        serde_json::from_str(include_str!("antigravity-session-new.json")).unwrap();
    let session_ok = json!({"jsonrpc": "2.0", "id": 2, "result": payload}).to_string();
    let session_unauth =
        json!({"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"Authentication required"}})
            .to_string();

    let bin = dir.path().join("agy");
    let script = format!(
        r#"#!/bin/sh
if [ "$1" = --version ]; then echo 1.5.25; exit 0; fi
gemini_dir=""
shift
while [ "$#" -gt 0 ]; do
  if [ "$1" = --gemini-dir ]; then gemini_dir="$2"; shift 2; continue; fi
  shift
done
app_dir="$gemini_dir/antigravity-cli"
IFS= read -r _init
printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{}}}}}}'
IFS= read -r _session
if [ ! -f "$app_dir/antigravity-oauth-token" ] \
  && grep -q '"modelProvider":"gemini"' "$app_dir/settings.json" 2>/dev/null \
  && [ "$GEMINI_API_KEY" = "AIzaProbeKey123" ] \
  && [ "$GOOGLE_GEMINI_BASE_URL" = "https://gemini.probe.invalid" ] \
  && [ -z "${{INTENTD_ANTIGRAVITY_GEMINI_DIR:-}}" ]; then
  printf '%s\n' '{}'
else
  printf '%s\n' '{}'
fi
"#,
        session_ok.replace('\'', "'\"'\"'"),
        session_unauth.replace('\'', "'\"'\"'"),
    );
    std::fs::write(&bin, script).unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    let home = dir.path().join("profile-home");
    let profile = intent_acp::ProfileEnv::new(
        "antigravity@p1",
        "f1",
        vec![
            ("GEMINI_API_KEY".into(), Some("AIzaProbeKey123".into())),
            (
                "GOOGLE_GEMINI_BASE_URL".into(),
                Some("https://gemini.probe.invalid".into()),
            ),
        ],
    )
    .with_api_key_home(Some(&home));

    assert_eq!(
        super::probe_antigravity_auth_in(bin.clone(), Some(&user_app_data), Some(profile.clone()))
            .await,
        Some(true)
    );
    let fetched =
        super::fetch_antigravity_models_in(Some(bin.clone()), Some(&user_app_data), Some(profile))
            .await;
    assert_eq!(fetched.models.unwrap().len(), 6, "{:?}", fetched.warning);

    // Regression: even when `with_api_key_home(None)` left `antigravity_gemini_dir()`
    // unset (e.g. HOME unset), probes must still detect API-key mode directly from
    // GEMINI_API_KEY and exclude the user's OAuth files.
    let raw_profile = intent_acp::ProfileEnv::new(
        "antigravity@p1",
        "f1",
        vec![
            ("GEMINI_API_KEY".into(), Some("AIzaProbeKey123".into())),
            (
                "GOOGLE_GEMINI_BASE_URL".into(),
                Some("https://gemini.probe.invalid".into()),
            ),
        ],
    )
    .with_api_key_home(None);
    assert_eq!(raw_profile.antigravity_gemini_dir(), None);
    assert_eq!(
        super::probe_antigravity_auth_in(
            bin.clone(),
            Some(&user_app_data),
            Some(raw_profile.clone())
        )
        .await,
        Some(true)
    );
    let raw_fetched =
        super::fetch_antigravity_models_in(Some(bin), Some(&user_app_data), Some(raw_profile))
            .await;
    assert_eq!(
        raw_fetched.models.unwrap().len(),
        6,
        "{:?}",
        raw_fetched.warning
    );
}

/// Serializes the child-spawning timeout/PID tests against each other and the
/// rest of the parallel suite. These tests exec a real fake CLI and depend on
/// the child being scheduled promptly (to write its PID file / hit the injected
/// timeout); under full-suite parallel load an unserialized child can be
/// starved past its budget, flaking the probe. `unwrap_or_else(into_inner)`
/// recovers from a poisoned lock so one panicking test does not cascade.
#[cfg(unix)]
static CHILD_SPAWN_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Recorded (trimmed) response from
/// `https://huggingface.co/api/models?author=unsloth&filter=gguf&limit=1000`
/// (captured 2026-07-27), covering: a dense model (`Ornith-1.0-35B-GGUF`), an
/// `MoE` model whose name carries both total and active param counts
/// (`Qwen3.6-35B-A3B-GGUF`), a huge dense model that must be filtered out on
/// a typical machine (`Ornith-1.0-397B-GGUF`), a small dense model
/// (`gpt-oss-20b-GGUF`), a repo with no parseable size in its name
/// (`grok-2-GGUF`), and a `private: true` entry that must never surface.
const UNSLOTH_HF_FIXTURE: &str = r#"[
  {"id":"unsloth/Ornith-1.0-35B-GGUF","downloads":99353,"trendingScore":65,"private":false},
  {"id":"unsloth/Qwen3.6-35B-A3B-GGUF","downloads":811019,"trendingScore":48,"private":false},
  {"id":"unsloth/Ornith-1.0-397B-GGUF","downloads":5227,"trendingScore":12,"private":false},
  {"id":"unsloth/gpt-oss-20b-GGUF","downloads":522935,"trendingScore":6,"private":false},
  {"id":"unsloth/grok-2-GGUF","downloads":17569,"trendingScore":2,"private":false},
  {"id":"unsloth/secret-model-GGUF","downloads":1,"trendingScore":0,"private":true},
  {"id":"","downloads":1,"trendingScore":0,"private":false}
]"#;

/// Recorded (trimmed) rows from the expanded catalog request
/// (`expand[]=gguf,downloads,trendingScore,private,pipeline_tag`, captured
/// 2026-11-22). Covers names with no size token whose `gguf.total` is known
/// (`Inkling-2-Mini`, `gemma-4-E4B-it-qat`, `Qwen3-Coder-Next`) and models
/// that do not output text (`MiniMax-H3` video, `FLUX.2-klein-4B` image).
const UNSLOTH_HF_EXPANDED_FIXTURE: &str = r#"[
  {"id":"unsloth/Inkling-2-Mini-GGUF","downloads":238152,"trendingScore":585,"private":false,"pipeline_tag":"image-text-to-text","gguf":{"total":26070390272}},
  {"id":"unsloth/Qwen3.6-35B-A3B-GGUF","downloads":1774171,"trendingScore":24,"private":false,"pipeline_tag":"image-text-to-text","gguf":{"total":34660610688}},
  {"id":"unsloth/MiniMax-H3-GGUF","downloads":3482113,"trendingScore":16,"private":false,"pipeline_tag":"image-text-to-video","gguf":{"total":20111438744}},
  {"id":"unsloth/gpt-oss-20b-GGUF","downloads":601166,"trendingScore":6,"private":false,"pipeline_tag":"text-generation","gguf":{"total":20914757184}},
  {"id":"unsloth/gemma-4-E4B-it-qat-GGUF","downloads":96385,"trendingScore":2,"private":false,"pipeline_tag":"any-to-any","gguf":{"total":7463013674}},
  {"id":"unsloth/FLUX.2-klein-4B-GGUF","downloads":517982,"trendingScore":1,"private":false,"pipeline_tag":"image-to-image","gguf":{"total":3875544576}},
  {"id":"unsloth/Qwen3-Coder-Next-GGUF","downloads":212640,"trendingScore":1,"private":false,"pipeline_tag":"text-generation","gguf":{"total":79674391296}}
]"#;

#[test]
fn parse_acp_models_from_session_new_result() {
    // claude-code / droid shape: models.availableModels in the session/new result.
    let payload = json!({
        "sessionId": "sess_1",
        "models": {
            "availableModels": [
                { "modelId": "claude-sonnet-4-5", "name": "Claude Sonnet 4.5",
                  "description": "Balanced" },
                { "modelId": "claude-opus-4-1", "name": "Claude Opus 4.1" }
            ],
            "currentModelId": "claude-sonnet-4-5"
        }
    });
    let rows = parse_acp_models(&payload, "claude-code");
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0],
        json!({ "id": "claude-sonnet-4-5", "name": "Claude Sonnet 4.5",
                "provider": "claude-code", "description": "Balanced" })
    );
    // description omitted (not null) when the adapter doesn't report one
    assert_eq!(
        rows[1],
        json!({ "id": "claude-opus-4-1", "name": "Claude Opus 4.1",
                "provider": "claude-code" })
    );
}

#[test]
fn parse_acp_models_normalizes_pi_payload_shapes() {
    // pi shape 1: bare availableModels
    let bare = json!({ "availableModels": [ { "modelId": "m1", "name": "M1" } ] });
    assert_eq!(parse_acp_models(&bare, "pi").len(), 1);

    // pi shape 2: models.available
    let available = json!({ "models": { "available": [ { "modelId": "m2" } ] } });
    let rows = parse_acp_models(&available, "pi");
    assert_eq!(rows.len(), 1);
    // name falls back to the id
    assert_eq!(
        rows[0],
        json!({ "id": "m2", "name": "m2", "provider": "pi" })
    );

    // pi shape 3: wrapped under `update` (session/update notification)
    let wrapped = json!({
        "update": { "models": { "availableModels": [ { "modelId": "m3", "name": "M3" } ] } }
    });
    assert_eq!(parse_acp_models(&wrapped, "pi").len(), 1);

    // wrapped under `sessionUpdate`
    let wrapped2 = json!({
        "sessionUpdate": { "availableModels": [ { "modelId": "m4" } ] }
    });
    assert_eq!(parse_acp_models(&wrapped2, "pi").len(), 1);
}

#[test]
fn parse_acp_models_tolerates_field_aliases_and_skips_bad_entries() {
    let payload = json!({
        "models": {
            "availableModels": [
                { "id": "a", "displayName": "A" },
                { "value": "b", "label": "B" },
                { "name": "no-id-entry" },
                { "modelId": "   " },
                42
            ]
        }
    });
    let rows = parse_acp_models(&payload, "droid");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], "a");
    assert_eq!(rows[0]["name"], "A");
    assert_eq!(rows[1]["id"], "b");
    assert_eq!(rows[1]["name"], "B");
}

#[test]
fn parse_acp_models_empty_payloads_yield_no_rows() {
    assert!(parse_acp_models(&json!({}), "pi").is_empty());
    assert!(parse_acp_models(&json!(null), "pi").is_empty());
    assert!(parse_acp_models(&json!({ "models": { "availableModels": [] } }), "pi").is_empty());
}

#[test]
fn parse_acp_models_from_claude_code_config_options() {
    // Canned from a live claude-agent-acp@0.60.0 session/new result
    // (2026-07-21): models live in configOptions[id="model"].options; the
    // sibling mode/fast select options are ignored; the effort select supplies
    // the catalog-wide fallback. Model values remain verbatim (including
    // effort-suffixed ids like "opus[1m]"). The select's currentValue names a
    // real row, so it is marked isDefault and the "default" pseudo-row drops.
    let payload = json!({
        "sessionId": "sess_1",
        "modes": { "currentModeId": "acceptEdits", "availableModes": [] },
        "configOptions": [
            { "id": "mode", "name": "Mode", "category": "mode", "type": "select",
              "currentValue": "acceptEdits",
              "options": [ { "value": "auto", "name": "Auto" },
                           { "value": "acceptEdits", "name": "Accept Edits" } ] },
            { "id": "model", "name": "Model", "description": "AI model to use",
              "category": "model", "type": "select", "currentValue": "opus[1m]",
              "options": [
                { "value": "default", "name": "Default (recommended)",
                  "description": "Opus 4.8 with 1M context · Best for everyday, complex tasks" },
                { "value": "opus[1m]", "name": "Opus",
                  "description": "Opus 4.8 with 1M context · Best for everyday, complex tasks" },
                { "value": "claude-fable-5[1m]", "name": "Fable",
                  "description": "Fable 5 · Most capable for your hardest and longest-running tasks" },
                { "value": "sonnet", "name": "Sonnet",
                  "description": "Sonnet 5 · Efficient for routine tasks" },
                { "value": "haiku", "name": "Haiku",
                  "description": "Haiku 4.5 · Fastest for quick answers" }
              ] },
            { "id": "effort", "name": "Effort", "category": "thought_level", "type": "select",
              "currentValue": "default",
              "options": [ { "value": "default", "name": "Default" },
                           { "value": "low", "name": "Low" } ] },
            { "id": "fast", "name": "Fast mode", "category": "model_config", "type": "select",
              "currentValue": "off",
              "options": [ { "value": "on", "name": "On" }, { "value": "off", "name": "Off" } ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    let ids: Vec<&str> = rows.iter().map(|r| r["id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["opus[1m]", "claude-fable-5[1m]", "sonnet", "haiku"]);
    assert_eq!(
        rows[0],
        json!({ "id": "opus[1m]", "name": "Opus", "provider": "claude-code",
                "description": "Opus 4.8 with 1M context · Best for everyday, complex tasks",
                "effortLevels": ["low"], "isDefault": true })
    );
    assert_eq!(rows[1]["name"], "Fable");
    assert!(rows.iter().all(|r| r["provider"] == "claude-code"));
}

#[test]
fn parse_acp_models_resolves_default_pseudo_row_via_family_match() {
    // currentValue is the pseudo-row itself, so the default resolves by
    // matching the pseudo-row's version-bearing family ("Opus 4.8") against
    // the sibling rows: the pseudo-row drops, the sibling gains isDefault.
    let payload = json!({
        "configOptions": [
            { "id": "model", "category": "model", "type": "select",
              "currentValue": "default",
              "options": [
                { "value": "default", "name": "Default (recommended)",
                  "description": "Opus 4.8 with 1M context · Best for everyday, complex tasks" },
                { "value": "opus[1m]", "name": "Opus",
                  "description": "Opus 4.8 with 1M context · Best for everyday, complex tasks" },
                { "value": "sonnet", "name": "Sonnet",
                  "description": "Sonnet 5 · Efficient for routine tasks" }
              ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    let ids: Vec<&str> = rows.iter().map(|r| r["id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["opus[1m]", "sonnet"]);
    assert_eq!(rows[0]["isDefault"], json!(true));
    assert!(!rows[1].as_object().unwrap().contains_key("isDefault"));
}

#[test]
fn parse_acp_models_drops_pseudo_row_for_live_opus_5_payload() {
    // Repro of the live claude-agent-acp payload observed on intentd v0.7.42
    // (2026-08, monorepo model-picker screenshot): the pseudo-row and the
    // "Opus (1M context)" sibling share the same description, the model
    // select's currentValue is "default". The pseudo-row must never reach the
    // wire catalog while real rows exist.
    let payload = json!({
        "configOptions": [
            { "id": "model", "name": "Model", "category": "model", "type": "select",
              "currentValue": "default",
              "options": [
                { "value": "default", "name": "Default (recommended)",
                  "description": "Opus 5 with 1M context · Best for everyday, complex tasks" },
                { "value": "opus[1m]", "name": "Opus (1M context)",
                  "description": "Opus 5 with 1M context · Best for everyday, complex tasks" },
                { "value": "claude-fable-5", "name": "Fable",
                  "description": "Fable 5 · Most capable for your hardest and longest tasks" },
                { "value": "sonnet", "name": "Sonnet",
                  "description": "Sonnet 5 · Efficient for routine tasks" }
              ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    let ids: Vec<&str> = rows.iter().map(|r| r["id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["opus[1m]", "claude-fable-5", "sonnet"]);
    assert_eq!(rows[0]["isDefault"], json!(true));
}

#[test]
fn parse_acp_models_drops_unresolvable_default_pseudo_row() {
    // An unresolvable pseudo-row — no version-bearing family in its
    // name/description, or a family matching zero or several siblings — is
    // still dropped when real rows exist; nothing is marked isDefault (no
    // guessing).
    let no_family = json!({
        "configOptions": [
            { "id": "model", "currentValue": "default",
              "options": [
                { "value": "default", "name": "Default (recommended)" },
                { "value": "opus", "name": "Opus 4.8" },
                { "value": "sonnet", "name": "Sonnet 5" }
              ] }
        ]
    });
    let ambiguous = json!({
        "configOptions": [
            { "id": "model", "currentValue": "default",
              "options": [
                { "value": "default", "name": "Default", "description": "Opus 4.8" },
                { "value": "opus", "name": "Opus 4.8" },
                { "value": "opus[1m]", "name": "Opus 4.8 (1M context)" }
              ] }
        ]
    });
    for payload in [no_family, ambiguous] {
        let rows = parse_acp_models(&payload, "claude-code");
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r["id"] != "default"));
        assert!(rows
            .iter()
            .all(|r| !r.as_object().unwrap().contains_key("isDefault")));
    }

    // A catalog whose ONLY row is the pseudo-row keeps it — the catalog must
    // not come back empty (D1).
    let only_default = json!({
        "configOptions": [
            { "id": "model", "currentValue": "default",
              "options": [ { "value": "default", "name": "Default (recommended)" } ] }
        ]
    });
    let rows = parse_acp_models(&only_default, "claude-code");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "default");

    // The drop requires a real (non-pseudo) row: a pathological catalog of
    // only duplicate pseudo-rows is served unchanged and nothing is marked
    // isDefault.
    let all_pseudo = json!({
        "configOptions": [
            { "id": "model", "currentValue": "default",
              "options": [
                { "value": "default", "name": "Default (recommended)" },
                { "value": "DEFAULT", "name": "Default (dup)" }
              ] }
        ]
    });
    let rows = parse_acp_models(&all_pseudo, "claude-code");
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .all(|r| !r.as_object().unwrap().contains_key("isDefault")));
}

#[test]
fn parse_acp_models_drops_every_pseudo_row_when_a_real_row_exists() {
    // EVERY pseudo-row is dropped once a real row exists — not just the
    // first — matching the cache-load sanitization: a `default` id must
    // never ship next to a real model row.
    let payload = json!({
        "configOptions": [
            { "id": "model", "currentValue": "sonnet",
              "options": [
                { "value": "default", "name": "Default (recommended)" },
                { "value": "DEFAULT", "name": "Default (dup)" },
                { "value": "sonnet", "name": "Sonnet" }
              ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "sonnet");
    assert_eq!(rows[0]["isDefault"], json!(true));
}

#[test]
fn parse_acp_models_current_value_marks_default_without_pseudo_row() {
    // A real (non-"default") currentValue marks its row isDefault even when
    // the catalog carries no pseudo-row at all.
    let payload = json!({
        "configOptions": [
            { "id": "model", "currentValue": "sonnet",
              "options": [
                { "value": "opus", "name": "Opus" },
                { "value": "sonnet", "name": "Sonnet" }
              ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    assert_eq!(rows.len(), 2);
    assert!(!rows[0].as_object().unwrap().contains_key("isDefault"));
    assert_eq!(rows[1]["isDefault"], json!(true));
}

#[test]
fn parse_acp_models_current_value_wins_over_unresolvable_pseudo_row() {
    // The currentValue resolution is authoritative: it marks its row and
    // drops the pseudo-row even when the family match alone could not have
    // resolved it (family-less pseudo-row description).
    let payload = json!({
        "configOptions": [
            { "id": "model", "currentValue": "haiku",
              "options": [
                { "value": "Default", "name": "Default (recommended)" },
                { "value": "opus", "name": "Opus" },
                { "value": "haiku", "name": "Haiku" }
              ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    let ids: Vec<&str> = rows.iter().map(|r| r["id"].as_str().unwrap()).collect();
    // The pseudo-row id matches case-insensitively.
    assert_eq!(ids, ["opus", "haiku"]);
    assert_eq!(rows[1]["isDefault"], json!(true));
}

#[test]
fn parse_acp_models_family_less_default_row_drops_without_config_options() {
    // Catalogs from the models.availableModels shapes have no model select to
    // read a currentValue from, so only the family-match fallback applies.
    // This family-less "default" row cannot resolve — it is still dropped
    // (a real sibling exists) and no row is marked isDefault. (A legacy
    // default row whose name/description DOES carry a version-bearing family
    // shared with exactly one sibling would still resolve via the fallback.)
    let payload = json!({
        "models": {
            "availableModels": [
                { "modelId": "default", "name": "Default" },
                { "modelId": "opus", "name": "Opus" }
            ],
            "currentModelId": "opus"
        }
    });
    let rows = parse_acp_models(&payload, "claude-code");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "opus");
    assert!(rows
        .iter()
        .all(|r| !r.as_object().unwrap().contains_key("isDefault")));
}

#[test]
fn parse_config_options_wrapped_in_session_update() {
    let wrapped = json!({
        "update": {
            "configOptions": [
                { "id": "model", "options": [ { "value": "sonnet", "name": "Sonnet" } ] }
            ]
        }
    });
    let rows = parse_acp_models(&wrapped, "claude-code");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "sonnet");
}

#[test]
fn parse_config_options_falls_back_to_model_category() {
    let payload = json!({
        "configOptions": [
            { "id": "primary-model", "category": "model",
              "options": [ { "value": "m1", "name": "M1" } ] }
        ]
    });
    assert_eq!(parse_acp_models(&payload, "claude-code").len(), 1);
}

#[test]
fn parse_config_options_without_model_entry_yields_no_rows() {
    // Only non-model select options: extraction must not grab mode values.
    let no_model = json!({
        "configOptions": [
            { "id": "mode", "category": "mode",
              "options": [ { "value": "auto", "name": "Auto" } ] }
        ]
    });
    assert!(parse_acp_models(&no_model, "claude-code").is_empty());

    let empty_options = json!({
        "configOptions": [ { "id": "model", "options": [] } ]
    });
    assert!(parse_acp_models(&empty_options, "claude-code").is_empty());
}

#[test]
fn parse_config_options_id_match_wins_over_category() {
    // When one option matches by id and a different one by category, the id
    // match takes precedence.
    let payload = json!({
        "configOptions": [
            { "category": "model", "options": [ { "value": "by-category", "name": "C" } ] },
            { "id": "model", "options": [ { "value": "by-id", "name": "I" } ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "by-id");
}

#[test]
fn parse_config_options_id_without_options_falls_back_to_category_sibling() {
    // An id == "model" entry without a usable options array must not abort
    // the extraction; a category == "model" sibling with options still wins.
    let payload = json!({
        "configOptions": [
            { "id": "model" },
            { "id": "primary", "category": "model",
              "options": [ { "value": "m1", "name": "M1" } ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "m1");
}

#[test]
fn parse_empty_available_models_still_reads_config_options() {
    // A transitional adapter emitting an empty availableModels alongside a
    // populated configOptions catalog must not short-circuit to zero models.
    let payload = json!({
        "models": { "availableModels": [] },
        "configOptions": [
            { "id": "model", "options": [ { "value": "sonnet", "name": "Sonnet" } ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "sonnet");
}

#[test]
fn parse_acp_models_carry_adapter_advertised_effort_levels() {
    // claude-agent-acp advertises per-model effort support as
    // `supportedEffortLevels`; it surfaces as `effortLevels` (PROTOCOL §5.30).
    let payload = json!({
        "models": { "availableModels": [
            { "modelId": "opus", "name": "Opus",
              "supportedEffortLevels": ["low", "medium", "high", "max"] },
            { "modelId": "haiku", "name": "Haiku" },
            { "modelId": "sonnet", "name": "Sonnet", "supportedEffortLevels": [] }
        ] }
    });
    let rows = parse_acp_models(&payload, "claude-code");
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[0]["effortLevels"],
        json!(["low", "medium", "high", "max"])
    );
    assert!(!rows[1].as_object().unwrap().contains_key("effortLevels"));
    assert!(!rows[2].as_object().unwrap().contains_key("effortLevels"));
}

#[test]
fn parse_acp_models_fall_back_to_session_thought_levels() {
    let payload = json!({
        "configOptions": [
            { "id": "model", "category": "model", "type": "select",
              "options": [
                  { "value": "opus", "name": "Opus" },
                  { "value": "haiku", "name": "Haiku" }
              ] },
            { "id": "effort", "category": "thought_level", "type": "select",
              "currentValue": "default", "options": [
                  { "value": "default", "name": "Default" },
                  { "value": "low", "name": "Low" },
                  { "value": "medium", "name": "Medium" },
                  { "value": "high", "name": "High" },
                  { "value": "max", "name": "Max" }
              ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .all(|row| row["effortLevels"] == json!(["low", "medium", "high", "max"])));
}

#[test]
fn parse_acp_models_preserve_per_model_effort_levels_over_session_fallback() {
    let payload = json!({
        "models": { "availableModels": [
            { "modelId": "opus", "supportedEffortLevels": ["low", "high"] },
            { "modelId": "sonnet", "effortLevels": ["medium", "max"] },
            { "modelId": "haiku" }
        ] },
        "configOptions": [
            { "id": "effort", "category": "thought_level", "type": "select",
              "options": [
                  { "value": "default", "name": "Default" },
                  { "value": "low", "name": "Low" },
                  { "value": "medium", "name": "Medium" },
                  { "value": "high", "name": "High" }
              ] }
        ]
    });
    let rows = parse_acp_models(&payload, "claude-code");
    assert_eq!(rows[0]["effortLevels"], json!(["low", "high"]));
    assert_eq!(rows[1]["effortLevels"], json!(["medium", "max"]));
    assert_eq!(rows[2]["effortLevels"], json!(["low", "medium", "high"]));
}

#[test]
fn parse_acp_models_ignore_non_levels_and_empty_thought_level_selects() {
    for payload in [
        json!({
            "models": { "availableModels": [{ "modelId": "sonnet" }] },
            "configOptions": [{
                "id": "effort", "category": "thought_level", "type": "select",
                "options": [{ "value": "DEFAULT" }, { "value": "  " }, { "name": "Missing" }]
            }]
        }),
        json!({
            "models": { "availableModels": [{ "modelId": "sonnet" }] },
            "configOptions": [{
                "id": "effort", "category": "thought_level", "type": "boolean",
                "options": [{ "value": "high" }]
            }]
        }),
    ] {
        let rows = parse_acp_models(&payload, "claude-code");
        assert!(!rows[0].as_object().unwrap().contains_key("effortLevels"));
    }
}

#[test]
fn parse_codex_models_collapse_effort_capable_models_to_one_row() {
    let payload = json!({
        "models": {
            "available": [
                { "modelId": "gpt-5.3-codex", "name": "GPT-5.3 Codex",
                  "description": "Flagship coding model" },
                { "modelId": "gpt-5.4", "name": "GPT-5.4" }
            ]
        }
    });
    let rows = parse_codex_acp_models(&payload);
    // One base row per model — no `{model}/{effort}` expansion.
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0],
        json!({ "id": "gpt-5.3-codex", "name": "GPT-5.3 Codex", "provider": "codex",
                "description": "Flagship coding model" })
    );
    assert_eq!(
        rows[1],
        json!({ "id": "gpt-5.4", "name": "GPT-5.4", "provider": "codex" })
    );
}

#[test]
fn parse_codex_models_bare_id_without_description() {
    let payload = json!({ "models": { "availableModels": [ { "modelId": "gpt-5.2-codex" } ] } });
    let rows = parse_codex_acp_models(&payload);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0],
        json!({ "id": "gpt-5.2-codex", "name": "gpt-5.2-codex", "provider": "codex" })
    );
}

#[test]
fn parse_codex_models_bare_ids_do_not_invent_effort_levels() {
    for model_id in [
        "gpt-5.6-sol",
        "gpt-5.3-codex",
        "gpt-5.2-codex",
        "gpt-5.1-codex-max",
    ] {
        let payload = json!({ "models": { "availableModels": [{ "modelId": model_id }] } });
        let rows = parse_codex_acp_models(&payload);
        assert!(
            !rows[0].as_object().unwrap().contains_key("effortLevels"),
            "unexpected invented levels for {model_id}"
        );
    }
}

#[test]
fn parse_codex_models_prefer_adapter_advertised_effort_levels() {
    let payload = json!({
        "models": { "availableModels": [
            { "modelId": "gpt-5.3-codex", "name": "GPT-5.3 Codex",
              "supportedEffortLevels": ["low", "high"] }
        ] }
    });
    let rows = parse_codex_acp_models(&payload);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["effortLevels"], json!(["low", "high"]));
}

#[test]
fn parse_codex_models_collapse_parenthesized_variants_for_unknown_family() {
    let payload = json!({
        "models": { "availableModels": [
            { "modelId": "gpt-6-nova", "name": "GPT-6 Nova (low)" },
            { "modelId": "gpt-6-nova", "name": "GPT-6 Nova (medium)" },
            { "modelId": "gpt-6-nova", "name": "GPT-6 Nova (max)" }
        ] }
    });
    let rows = parse_codex_acp_models(&payload);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0],
        json!({ "id": "gpt-6-nova", "name": "GPT-6 Nova", "provider": "codex",
                "effortLevels": ["low", "medium", "max"] })
    );
}

#[test]
fn parse_codex_models_collapse_effort_suffixed_ids() {
    let payload = json!({
        "configOptions": [
            { "id": "model", "options": [
                { "value": "gpt-5.6-sol/low", "name": "GPT-5.6-Sol (low)" },
                { "value": "gpt-5.6-sol/medium", "name": "GPT-5.6-Sol (medium)" },
                { "value": "gpt-5.6-sol/high", "name": "GPT-5.6-Sol (high)" },
                { "value": "gpt-5.6-sol/xhigh", "name": "GPT-5.6-Sol (xhigh)" },
                { "value": "gpt-5.6-sol/max", "name": "GPT-5.6-Sol (max)" }
            ] }
        ]
    });
    let rows = parse_codex_acp_models(&payload);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "gpt-5.6-sol");
    assert_eq!(rows[0]["name"], "GPT-5.6-Sol");
    assert_eq!(
        rows[0]["effortLevels"],
        json!(["low", "medium", "high", "xhigh", "max"])
    );
}

#[test]
fn parse_codex_models_collapse_live_bracket_effort_ids() {
    let payload = json!({
        "models": { "availableModels": [
            { "modelId": "gpt-5.6-sol[LOW]", "name": "GPT-5.6-Sol",
              "description": "Low effort", "effortLevels": ["medium"] },
            { "modelId": "gpt-5.6-sol[medium]", "name": "GPT-5.6-Sol",
              "description": "Medium effort", "effortLevels": ["medium"] },
            { "modelId": "gpt-5.6-sol[high]", "name": "GPT-5.6-Sol",
              "effortLevels": ["medium"] },
            { "modelId": "gpt-5.6-sol[xhigh]", "name": "GPT-5.6-Sol",
              "effortLevels": ["medium"] },
            { "modelId": "gpt-5.6-sol[max]", "name": "GPT-5.6-Sol",
              "effortLevels": ["medium"] },
            { "modelId": "gpt-5.6-sol[ultra]", "name": "GPT-5.6-Sol (ultra)",
              "effortLevels": ["medium"] },
            { "modelId": "gpt-5.6-sol[none]", "name": "GPT-5.6-Sol",
              "effortLevels": ["medium"] }
        ] }
    });
    let rows = parse_codex_acp_models(&payload);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0],
        json!({ "id": "gpt-5.6-sol", "name": "GPT-5.6-Sol", "provider": "codex",
                "effortLevels": ["low", "medium", "high", "xhigh", "max", "ultra"] })
    );
}

#[test]
fn parse_codex_models_collapse_live_1_9_0_new_model_catalog() {
    // Canned from a live codex-acp@1.9.0 session/new result (2026-09-04).
    let payload = json!({
        "models": { "availableModels": [
            { "modelId": "vega-alpha[low]", "name": "vega-alpha (low)",
              "description": "Latest frontier agentic coding model. Fast responses with lighter reasoning" },
            { "modelId": "vega-alpha[medium]", "name": "vega-alpha (medium)",
              "description": "Latest frontier agentic coding model. Balances speed and reasoning depth for everyday tasks" },
            { "modelId": "vega-alpha[high]", "name": "vega-alpha (high)",
              "description": "Latest frontier agentic coding model. Greater reasoning depth for complex problems" },
            { "modelId": "vega-alpha[xhigh]", "name": "vega-alpha (xhigh)",
              "description": "Latest frontier agentic coding model. Extra high reasoning depth for complex problems" },
            { "modelId": "vega-alpha[max]", "name": "vega-alpha (max)",
              "description": "Latest frontier agentic coding model. Maximum reasoning depth for the hardest problems" },
            { "modelId": "vega-alpha[ultra]", "name": "vega-alpha (ultra)",
              "description": "Latest frontier agentic coding model. Maximum reasoning with automatic task delegation" },
            { "modelId": "gpt-6-astra[low]", "name": "GPT-6-Astra (low)",
              "description": "Our most capable model for complex, demanding work. Fast responses with lighter reasoning" },
            { "modelId": "gpt-6-astra[medium]", "name": "GPT-6-Astra (medium)",
              "description": "Our most capable model for complex, demanding work. Balances speed and reasoning depth for everyday tasks" },
            { "modelId": "gpt-6-astra[high]", "name": "GPT-6-Astra (high)",
              "description": "Our most capable model for complex, demanding work. Greater reasoning depth for complex problems" },
            { "modelId": "gpt-6-astra[xhigh]", "name": "GPT-6-Astra (xhigh)",
              "description": "Our most capable model for complex, demanding work. Extra high reasoning depth for complex problems" },
            { "modelId": "gpt-6-astra[max]", "name": "GPT-6-Astra (max)",
              "description": "Our most capable model for complex, demanding work. Maximum reasoning depth for the hardest problems" },
            { "modelId": "gpt-6-astra[ultra]", "name": "GPT-6-Astra (ultra)",
              "description": "Our most capable model for complex, demanding work. Maximum reasoning with automatic task delegation" }
        ] },
        "configOptions": [
            { "id": "model", "options": [
                { "value": "vega-alpha", "name": "vega-alpha",
                  "description": "Latest frontier agentic coding model." },
                { "value": "gpt-6-astra", "name": "GPT-6-Astra",
                  "description": "Our most capable model for complex, demanding work." }
            ] }
        ]
    });
    let rows = parse_codex_acp_models(&payload);
    let ids: Vec<&str> = rows.iter().map(|row| row["id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["vega-alpha", "gpt-6-astra"]);
    for row in rows {
        assert_eq!(
            row["effortLevels"],
            json!(["low", "medium", "high", "xhigh", "max", "ultra"])
        );
    }
}

#[test]
fn codex_sol_and_luna_catalog_preserves_model_specific_effort_selection() {
    use crate::agent_ops::{ensure_bare_model_matches_provider, ensure_effort_supported_by_model};
    use crate::model_catalog::{source_for, ModelCatalogCache};

    // The 1.13.1 ACP shape was captured with an authenticated account on
    // 2026-09-24 (GPT-5.6 Sol/Luna). GPT-6 rows are fixtures: their IDs and
    // effort sets come from Codex rust-v0.156.1 models-manager/models.json,
    // not a claim that the test account can execute those models.
    let payload = json!({
        "models": { "availableModels": [
            { "modelId": "gpt-6-sol[low]", "name": "6 Sol (low)" },
            { "modelId": "gpt-6-sol[medium]", "name": "6 Sol (medium)" },
            { "modelId": "gpt-6-sol[high]", "name": "6 Sol (high)" },
            { "modelId": "gpt-6-sol[xhigh]", "name": "6 Sol (xhigh)" },
            { "modelId": "gpt-6-sol[max]", "name": "6 Sol (max)" },
            { "modelId": "gpt-6-sol[ultra]", "name": "6 Sol (ultra)" },
            { "modelId": "gpt-6-luna[low]", "name": "6 Luna (low)" },
            { "modelId": "gpt-6-luna[medium]", "name": "6 Luna (medium)" },
            { "modelId": "gpt-6-luna[high]", "name": "6 Luna (high)" },
            { "modelId": "gpt-6-luna[xhigh]", "name": "6 Luna (xhigh)" },
            { "modelId": "gpt-6-luna[max]", "name": "6 Luna (max)" }
        ] },
        "configOptions": [
            { "id": "model", "category": "model", "type": "select", "options": [
                { "value": "gpt-6-sol", "name": "6 Sol" },
                { "value": "gpt-6-luna", "name": "6 Luna" }
            ] }
        ]
    });
    let levels = ["low", "medium", "high", "xhigh", "max", "ultra"];
    let rows = parse_codex_acp_models(&payload);
    assert_eq!(
        rows,
        vec![
            json!({ "id": "gpt-6-sol", "name": "6 Sol", "provider": "codex",
                    "effortLevels": levels }),
            json!({ "id": "gpt-6-luna", "name": "6 Luna", "provider": "codex",
                    "effortLevels": levels[..5] }),
        ]
    );

    // Drive the same catalog-backed guards used by agent creation and
    // delegation. Sol's ultra must not leak into Luna's allowed efforts.
    let cache = ModelCatalogCache::new(None);
    let version = (source_for("codex").unwrap().version_key)();
    cache.store_for_test("codex", &version, rows);
    let reader = cache.reader(None);
    for (model, supported) in [("gpt-6-sol", &levels[..]), ("gpt-6-luna", &levels[..5])] {
        ensure_bare_model_matches_provider("agent.create", &reader, "codex", model).unwrap();
        let scoped = format!("codex:{model}");
        for effort in supported {
            ensure_effort_supported_by_model("agent.create", &reader, Some(&scoped), effort)
                .unwrap();
        }
    }
    assert!(ensure_effort_supported_by_model(
        "agent.create",
        &reader,
        Some("codex:gpt-6-luna"),
        "ultra",
    )
    .is_err());
}

#[test]
fn parse_codex_models_none_only_variant_has_no_effort_evidence() {
    let payload = json!({
        "models": { "availableModels": [
            { "modelId": "gpt-5.6-sol[none]", "name": "GPT-5.6-Sol" }
        ] }
    });
    let rows = parse_codex_acp_models(&payload);
    assert!(
        !rows[0].as_object().unwrap().contains_key("effortLevels"),
        "none is not usable effort evidence"
    );
}

#[test]
fn parse_codex_collapsed_variants_merge_adapter_levels() {
    let payload = json!({
        "models": { "availableModels": [
            { "modelId": "future-model/low", "name": "Future Model (low)",
              "supportedEffortLevels": ["medium", "max"] },
            { "modelId": "future-model/high", "name": "Future Model (high)" }
        ] }
    });
    let rows = parse_codex_acp_models(&payload);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0]["effortLevels"],
        json!(["low", "medium", "high", "max"])
    );
}

#[test]
fn parse_codex_models_from_config_options() {
    // Canned from a live codex-acp@0.16.0 session/new result (2026-07-21):
    // same configOptions[id="model"].options shape as claude-code. Bare rows
    // carry no `effortLevels` without adapter evidence.
    let payload = json!({
        "sessionId": "sess_2",
        "modes": { "currentModeId": "auto", "availableModes": [] },
        "configOptions": [
            { "id": "mode", "name": "Approval Preset", "category": "mode", "type": "select",
              "currentValue": "auto",
              "options": [ { "value": "read-only", "name": "Read Only" },
                           { "value": "auto", "name": "Default" } ] },
            { "id": "model", "name": "Model",
              "description": "Choose which model Codex should use",
              "category": "model", "type": "select", "currentValue": "gpt-5.6-sol",
              "options": [
                { "value": "gpt-5.6-sol", "name": "gpt-5.6-sol" },
                { "value": "gpt-5.5", "name": "GPT-5.5",
                  "description": "Frontier model for complex coding, research, and real-world work." },
                { "value": "gpt-5.4", "name": "GPT-5.4",
                  "description": "Strong model for everyday coding." },
                { "value": "gpt-5.4-mini", "name": "GPT-5.4-Mini",
                  "description": "Small, fast, and cost-efficient model for simpler coding tasks." },
                { "value": "gpt-5.3-codex-spark", "name": "GPT-5.3-Codex-Spark",
                  "description": "Ultra-fast coding model." }
              ] }
        ]
    });
    let rows = parse_codex_acp_models(&payload);
    let ids: Vec<&str> = rows.iter().map(|r| r["id"].as_str().unwrap()).collect();
    assert_eq!(
        ids,
        [
            "gpt-5.6-sol",
            "gpt-5.5",
            "gpt-5.4",
            "gpt-5.4-mini",
            "gpt-5.3-codex-spark"
        ]
    );
    assert!(
        !rows[0].as_object().unwrap().contains_key("effortLevels"),
        "bare model rows must not invent effort levels"
    );
    assert_eq!(
        rows[1],
        json!({ "id": "gpt-5.5", "name": "GPT-5.5", "provider": "codex",
                "description": "Frontier model for complex coding, research, and real-world work." })
    );
}

#[test]
fn parse_codex_config_options_bare_id_has_no_effort_levels() {
    let payload = json!({
        "configOptions": [
            { "id": "model",
              "options": [ { "value": "gpt-5.3-codex", "name": "GPT-5.3 Codex" } ] }
        ]
    });
    let rows = parse_codex_acp_models(&payload);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0],
        json!({ "id": "gpt-5.3-codex", "name": "GPT-5.3 Codex", "provider": "codex" })
    );
}

#[test]
fn parse_codex_models_merge_standard_and_configured_catalogs() {
    let payload = json!({
        "models": { "availableModels": [
            { "modelId": "gpt-5.6-sol", "name": "GPT-5.6-Sol",
              "description": "Standard catalog metadata",
              "supportedEffortLevels": ["medium"] },
            { "modelId": "gpt-5.6-sol[high]", "name": "GPT-5.6-Sol" },
            { "modelId": "gpt-5.5", "name": "GPT-5.5" }
        ] },
        "configOptions": [
            { "id": "model", "options": [
                { "value": "GPT-5.6-SOL/max", "name": "Configured duplicate",
                  "description": "Must not replace standard metadata" },
                { "value": "gpt-5.7-pro[ultra]", "name": "GPT-5.7 Pro (ultra)",
                  "description": "Configured only" },
                { "value": "gpt-5.4", "name": "GPT-5.4" }
            ] }
        ]
    });

    let rows = parse_codex_acp_models(&payload);
    assert_eq!(
        rows,
        vec![
            json!({ "id": "gpt-5.6-sol", "name": "GPT-5.6-Sol", "provider": "codex",
                    "description": "Standard catalog metadata",
                    "effortLevels": ["medium", "high"] }),
            json!({ "id": "gpt-5.5", "name": "GPT-5.5", "provider": "codex" }),
            json!({ "id": "gpt-5.7-pro", "name": "GPT-5.7 Pro", "provider": "codex",
                    "description": "Configured only" }),
            json!({ "id": "gpt-5.4", "name": "GPT-5.4", "provider": "codex" }),
        ]
    );
}

#[test]
fn parse_opencode_models_one_provider_model_per_line() {
    let stdout = "\
INFO loading providers
anthropic/claude-sonnet-4
openai/gpt-5.2
openai/o4-mini
not-a-model-line
/leading-slash
trailing-slash/
";
    let rows = parse_opencode_models(stdout);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[0],
        json!({ "id": "anthropic/claude-sonnet-4", "name": "Anthropic Claude Sonnet 4",
                "provider": "opencode" })
    );
    assert_eq!(rows[1]["id"], "openai/gpt-5.2");
    assert_eq!(rows[1]["name"], "Openai Gpt 5.2");
    assert_eq!(rows[2]["id"], "openai/o4-mini");
    assert_eq!(rows[2]["name"], "Openai O4 Mini");
}

#[test]
fn parse_opencode_models_nested_model_ids_keep_full_value() {
    // Model ids may themselves contain '/'; only the first '/' splits provider.
    let rows = parse_opencode_models("bedrock/anthropic/claude-3\n");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "bedrock/anthropic/claude-3");
    assert_eq!(rows[0]["name"], "Bedrock Anthropic/claude 3");
}

fn opencode_default(stdout: &str) -> Option<String> {
    let rows = parse_opencode_models(stdout);
    let defaults: Vec<_> = rows
        .iter()
        .filter(|row| row.get("isDefault") == Some(&json!(true)))
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect();
    assert!(defaults.len() <= 1, "at most one default: {defaults:?}");
    defaults.into_iter().next()
}

#[test]
fn opencode_free_catalog_defaults_to_a_no_retention_model() {
    // The anonymous Zen roster (opencode 1.19.6, no account): the default is a
    // free model whose provider keeps no prompts, not the first row.
    let anonymous = "\
opencode/beam-free
opencode/big-pickle
opencode/deepseek-v4.1-flash-free
opencode/hy4-flash-free
opencode/mimo-v2.6-flash-free
opencode/nemotron-3.5-lightning-free
";
    assert_eq!(
        opencode_default(anonymous).as_deref(),
        Some("opencode/deepseek-v4.1-flash-free")
    );
    // The free roster changes: the next no-retention model takes over.
    assert_eq!(
        opencode_default("opencode/big-pickle\nopencode/hy4-flash-free\n").as_deref(),
        Some("opencode/hy4-flash-free")
    );
    // No known no-retention model: no default, so the first row applies.
    assert_eq!(
        opencode_default("opencode/big-pickle\nopencode/beam-free\n"),
        None
    );
}

#[test]
fn opencode_catalog_with_other_models_keeps_no_default() {
    // A user with their own provider or paid models keeps the CLI's order.
    assert_eq!(
        opencode_default("anthropic/claude-sonnet-4\nopencode/deepseek-v4.1-flash-free\n"),
        None
    );
    assert_eq!(
        opencode_default("opencode/claude-sonnet-4-6\nopencode/deepseek-v4.1-flash-free\n"),
        None
    );
}

#[test]
fn parse_opencode_models_empty_output() {
    assert!(parse_opencode_models("").is_empty());
    assert!(parse_opencode_models("no models\n").is_empty());
}

/// A successful [`std::process::ExitStatus`] for the pure grok outcome seam.
fn exit_ok() -> std::process::ExitStatus {
    std::process::ExitStatus::default()
}

#[test]
fn grok_outcome_maps_text_rows_to_wire_shape() {
    // Canned `grok models` text output: the shared intent-providers parser
    // extracts the rows; this seam maps them onto §5.30 wire rows.
    let fetch = super::grok_fetch_outcome(
        "You are logged in with grok.com.\ngrok-build  Grok Build  Default model\nopus-4-8  Opus 4.8",
        exit_ok(),
        "",
    );
    let rows = fetch.models.expect("models present");
    assert!(fetch.warning.is_none());
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0],
        json!({ "id": "grok-build", "name": "Grok Build", "provider": "grok",
                "description": "Default model" })
    );
    // description omitted (not null) when the CLI doesn't report one
    assert_eq!(
        rows[1],
        json!({ "id": "opus-4-8", "name": "Opus 4.8", "provider": "grok" })
    );
}

#[test]
fn grok_outcome_json_payload_wins_over_text_rows() {
    let fetch = super::grok_fetch_outcome(
        r#"{"models":{"availableModels":[{"modelId":"grok-4.5","name":"Grok 4.5","description":"Flagship"}]}}"#,
        exit_ok(),
        "",
    );
    let rows = fetch.models.expect("models present");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0],
        json!({ "id": "grok-4.5", "name": "Grok 4.5", "provider": "grok",
                "description": "Flagship" })
    );
}

#[test]
fn grok_outcome_logged_out_degrades_to_auth_required() {
    // An explicit logged-out marker wins even on exit 0 — the grok CLI exits
    // 0 in both auth states, so the exit code is never trusted.
    let fetch = super::grok_fetch_outcome(
        "You are not authenticated. Please log in with `grok login`.",
        exit_ok(),
        "",
    );
    assert!(fetch.models.is_none());
    assert_eq!(
        fetch.warning.as_deref(),
        Some("grok: authentication required")
    );
}

#[test]
fn grok_outcome_empty_success_degrades_to_no_models() {
    let fetch = super::grok_fetch_outcome("", exit_ok(), "");
    assert!(fetch.models.is_none());
    assert_eq!(fetch.warning.as_deref(), Some("grok: no models reported"));
}

#[cfg(unix)]
#[test]
fn grok_outcome_failed_exit_without_rows_is_attributed() {
    // The warning must carry the actual exit status (parity with the
    // opencode warning) plus the stderr tail.
    let fetch = super::grok_fetch_outcome("", exit_status(1), "grok: command crashed\n");
    assert!(fetch.models.is_none());
    let warning = fetch.warning.expect("warning present");
    assert!(
        warning.starts_with("grok: grok models exited with exit status: 1"),
        "{warning}"
    );
    assert!(warning.contains("command crashed"), "{warning}");
}

#[test]
fn stderr_tail_keeps_last_200_chars() {
    assert_eq!(super::stderr_tail("  boom \n"), "boom");
    let long = format!("{}{}", "x".repeat(500), "y".repeat(200));
    let tail = super::stderr_tail(&long);
    assert_eq!(tail.chars().count(), 200);
    assert_eq!(tail, "y".repeat(200));
    // Multi-byte chars: the boundary walk must never split a char.
    let unicode = "é".repeat(300);
    let tail = super::stderr_tail(&unicode);
    assert_eq!(tail.chars().count(), 200);
}

#[cfg(unix)]
#[test]
fn grok_outcome_rows_win_over_failed_exit() {
    // Parsed rows with a non-zero exit still serve the catalog — stdout is
    // the contract, not the exit code.
    let fetch = super::grok_fetch_outcome("grok-build  Grok Build", exit_status(1), "noise");
    let rows = fetch.models.expect("models present");
    assert_eq!(rows[0]["id"], "grok-build");
}

#[cfg(unix)]
#[tokio::test]
// Holds CHILD_SPAWN_SERIAL across the spawn/await on purpose: the guard must
// cover the whole child-spawning body so these fake-CLI execs never run
// concurrently and starve one another.
#[expect(clippy::await_holding_lock)]
async fn opencode_models_cli_child_path_includes_binary_dir() {
    use std::os::unix::fs::PermissionsExt;
    // A fake opencode whose success is gated on its own parent dir being on
    // the child's $PATH — the enhanced-path contract shared with the ACP
    // probe spawns. The temp dir is not on the process PATH, so the run only
    // succeeds when the spawn sets the child's PATH explicitly.
    //
    // The timeout is deliberately generous (not the 10s production
    // `OPENCODE_CLI_TIMEOUT`): this test asserts PATH composition, not the
    // timeout path, and under full parallel-suite load (plus a first-exec
    // Gatekeeper scan on macOS) the spawn alone can take seconds
    // (monorepo#921).
    let _serial = CHILD_SPAWN_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("opencode");
    let script = format!(
        "#!/bin/sh\ncase \":$PATH:\" in\n  *\":{dir}:\"*) printf '%s\\n' 'anthropic/claude-3' ;;\n  *) exit 1 ;;\nesac\n",
        dir = dir.path().display(),
    );
    std::fs::write(&bin, script).unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let stdout = super::run_opencode_models_cli(
        crate::provider_cli_launch::ProviderCli::Installed(bin).command(&["models"]),
        std::time::Duration::from_secs(60),
    )
    .await
    .expect("exit 0 when the child PATH carries the binary dir");
    assert!(stdout.contains("anthropic/claude-3"));
}

#[cfg(unix)]
#[tokio::test]
#[expect(clippy::await_holding_lock)] // deliberate: serialize the whole child spawn (see above)
async fn grok_models_cli_child_path_includes_binary_dir() {
    use std::os::unix::fs::PermissionsExt;
    // Same enhanced-path contract as the opencode CLI spawn: the fake grok
    // only succeeds when its own parent dir is on the child's $PATH. Same
    // generous timeout rationale as the opencode analog above (monorepo#921).
    let _serial = CHILD_SPAWN_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("grok");
    let script = format!(
        "#!/bin/sh\ncase \":$PATH:\" in\n  *\":{dir}:\"*) printf '%s\\n' 'grok-build  Grok Build' ;;\n  *) exit 1 ;;\nesac\n",
        dir = dir.path().display(),
    );
    std::fs::write(&bin, script).unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let output = super::run_grok_models_cli(
        crate::provider_cli_launch::ProviderCli::Installed(bin).command(&["models"]),
        std::time::Duration::from_secs(60),
    )
    .await
    .expect("spawn succeeds");
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("grok-build"));
}

#[cfg(unix)]
#[tokio::test]
#[expect(clippy::await_holding_lock)] // deliberate: serialize the whole child spawn (see above)
async fn grok_cli_timeout_flows_into_attributed_warning() {
    use std::os::unix::fs::PermissionsExt;
    // A wedged `grok models` must be cut short and the timeout reason must
    // surface through the fetch attribution (`grok: ...`). No wall-clock
    // bound (parity with the opencode analog): a first-exec Gatekeeper scan
    // on macOS can delay the spawn itself by seconds, and the attributed
    // warning already proves the timeout path fired.
    let _serial = CHILD_SPAWN_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("grok");
    std::fs::write(&bin, "#!/bin/sh\nsleep 30\n").unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let fetch = super::ProviderModelsFetch::unavailable(
        "grok",
        super::run_grok_models_cli(
            crate::provider_cli_launch::ProviderCli::Installed(bin).command(&["models"]),
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap_err(),
    );
    assert!(fetch.models.is_none());
    assert_eq!(
        fetch.warning.as_deref(),
        Some("grok: grok models timed out")
    );
}

#[test]
fn isolated_codex_home_seeds_auth_but_never_mcp_servers() {
    let user = tempfile::tempdir().unwrap();
    std::fs::write(
        user.path().join("config.toml"),
        "[mcp_servers.codebase-retrieval]\ncommand = \"auggie\"\n",
    )
    .unwrap();
    std::fs::write(user.path().join("auth.json"), "{\"tokens\":{}}").unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    assert!(home.path().is_dir());
    assert_ne!(home.path(), user.path());
    assert!(home.path().join("auth.json").is_file());
    // No allowlisted scalar keys ⇒ no config.toml at all; mcp_servers never
    // reaches the probe home.
    assert!(!home.path().join("config.toml").exists());

    let probe_home = home.path().to_path_buf();
    drop(home);
    assert!(!probe_home.exists());
}

#[test]
fn isolated_codex_home_syncs_renewed_auth_when_user_file_is_unchanged() {
    let user = tempfile::tempdir().unwrap();
    let user_auth = user.path().join("auth.json");
    std::fs::write(&user_auth, r#"{"tokens":{"access_token":"expired"}}"#).unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    let renewed = r#"{"tokens":{"access_token":"fresh-token"}}"#;
    std::fs::write(home.path().join("auth.json"), renewed).unwrap();

    assert!(home.sync_renewed_auth());
    assert_eq!(std::fs::read_to_string(&user_auth).unwrap(), renewed);
    // Repeated sync with no further change is a no-op.
    assert!(!home.sync_renewed_auth());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::symlink_metadata(&user_auth)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
}

#[test]
fn isolated_codex_home_skips_sync_when_user_auth_changed_concurrently() {
    let user = tempfile::tempdir().unwrap();
    let user_auth = user.path().join("auth.json");
    std::fs::write(&user_auth, r#"{"tokens":{"access_token":"expired"}}"#).unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    std::fs::write(
        home.path().join("auth.json"),
        r#"{"tokens":{"access_token":"probe-renewed"}}"#,
    )
    .unwrap();
    // Simulate a concurrent `codex login` updating the user's real auth.json.
    let concurrent = r#"{"tokens":{"access_token":"from-codex-login"}}"#;
    std::fs::write(&user_auth, concurrent).unwrap();

    assert!(!home.sync_renewed_auth());
    assert_eq!(std::fs::read_to_string(&user_auth).unwrap(), concurrent);
}

#[test]
fn isolated_codex_home_skips_sync_when_renewed_auth_is_not_valid_json_object() {
    let user = tempfile::tempdir().unwrap();
    let user_auth = user.path().join("auth.json");
    let original = r#"{"tokens":{"access_token":"original"}}"#;
    std::fs::write(&user_auth, original).unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    for bad in ["", "{truncated", "[]", "null", "{}"] {
        std::fs::write(home.path().join("auth.json"), bad).unwrap();
        assert!(!home.sync_renewed_auth(), "must reject {bad:?}");
        assert_eq!(std::fs::read_to_string(&user_auth).unwrap(), original);
    }
}

#[test]
fn isolated_codex_home_skips_sync_when_user_auth_changes_during_staging() {
    let user = tempfile::tempdir().unwrap();
    let user_auth = user.path().join("auth.json");
    std::fs::write(&user_auth, r#"{"tokens":{"access_token":"expired"}}"#).unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    std::fs::write(
        home.path().join("auth.json"),
        r#"{"tokens":{"access_token":"probe-renewed"}}"#,
    )
    .unwrap();

    // Simulate an external `codex login` completing after temp write+fsync
    // but immediately before final atomic persist.
    let external = r#"{"tokens":{"access_token":"external-during-stage"}}"#;
    let synced = home.sync_renewed_auth_inner(|| {
        std::fs::write(&user_auth, external).unwrap();
    });
    assert!(!synced);
    assert_eq!(std::fs::read_to_string(&user_auth).unwrap(), external);
}

#[test]
fn isolated_codex_home_serializes_concurrent_homes_targeting_same_auth() {
    let user = tempfile::tempdir().unwrap();
    let user_auth = user.path().join("auth.json");
    std::fs::write(&user_auth, r#"{"tokens":{"access_token":"expired"}}"#).unwrap();

    let home_a = std::sync::Arc::new(super::isolated_codex_home(Some(user.path())).unwrap());
    let home_b = std::sync::Arc::new(super::isolated_codex_home(Some(user.path())).unwrap());
    std::fs::write(
        home_a.path().join("auth.json"),
        r#"{"tokens":{"access_token":"renewed-a"}}"#,
    )
    .unwrap();
    std::fs::write(
        home_b.path().join("auth.json"),
        r#"{"tokens":{"access_token":"renewed-b"}}"#,
    )
    .unwrap();

    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let a = std::thread::spawn({
        let home_a = home_a.clone();
        let barrier = barrier.clone();
        move || {
            barrier.wait();
            home_a.sync_renewed_auth()
        }
    });
    let b = std::thread::spawn({
        let home_b = home_b.clone();
        let barrier = barrier.clone();
        move || {
            barrier.wait();
            home_b.sync_renewed_auth()
        }
    });
    let (ra, rb) = (a.join().unwrap(), b.join().unwrap());
    // Exactly one wins; the loser observes the winner's persisted file and declines.
    assert_ne!(ra, rb);
    let final_contents = std::fs::read_to_string(&user_auth).unwrap();
    if ra {
        assert_eq!(final_contents, r#"{"tokens":{"access_token":"renewed-a"}}"#);
    } else {
        assert_eq!(final_contents, r#"{"tokens":{"access_token":"renewed-b"}}"#);
    }
}

#[cfg(unix)]
#[test]
fn isolated_codex_home_never_replaces_symlinked_auth() {
    let target_dir = tempfile::tempdir().unwrap();
    let target_auth = target_dir.path().join("real-auth.json");
    let original = r#"{"tokens":{"access_token":"symlink-original"}}"#;
    std::fs::write(&target_auth, original).unwrap();

    let user = tempfile::tempdir().unwrap();
    let link = user.path().join("auth.json");
    std::os::unix::fs::symlink(&target_auth, &link).unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    // Seed still copied the symlink target so the probe stayed logged in.
    assert_eq!(
        std::fs::read_to_string(home.path().join("auth.json")).unwrap(),
        original
    );
    std::fs::write(
        home.path().join("auth.json"),
        r#"{"tokens":{"access_token":"renewed"}}"#,
    )
    .unwrap();
    assert!(!home.sync_renewed_auth());
    assert!(std::fs::symlink_metadata(&link)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(std::fs::read_to_string(&target_auth).unwrap(), original);
}

#[test]
fn isolated_codex_home_skips_sync_when_no_user_auth_existed() {
    let user = tempfile::tempdir().unwrap();
    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    std::fs::write(
        home.path().join("auth.json"),
        r#"{"tokens":{"access_token":"probe-created"}}"#,
    )
    .unwrap();

    assert!(!home.sync_renewed_auth());
    assert!(!user.path().join("auth.json").exists());
}

#[test]
fn isolated_codex_home_seeds_only_allowlisted_config_scalars() {
    let user = tempfile::tempdir().unwrap();
    std::fs::write(
        user.path().join("config.toml"),
        concat!(
            "model = \"gpt-5.6-sol\"\n",
            "model_reasoning_effort = \"high\"\n",
            "sandbox_mode = \"danger-full-access\"\n",
            "[mcp_servers.codebase-retrieval]\n",
            "command = \"auggie\"\n",
        ),
    )
    .unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    let seeded = std::fs::read_to_string(home.path().join("config.toml")).unwrap();
    let doc: toml_edit::DocumentMut = seeded.parse().unwrap();
    assert_eq!(doc["model"].as_str(), Some("gpt-5.6-sol"));
    assert_eq!(doc["model_reasoning_effort"].as_str(), Some("high"));
    assert_eq!(doc.as_table().len(), 2);
    assert!(doc.get("mcp_servers").is_none());
    assert!(doc.get("sandbox_mode").is_none());
}

#[test]
fn isolated_codex_home_seeds_model_without_effort() {
    let user = tempfile::tempdir().unwrap();
    std::fs::write(user.path().join("config.toml"), "model = \"gpt-5.6-sol\"\n").unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    let seeded = std::fs::read_to_string(home.path().join("config.toml")).unwrap();
    let doc: toml_edit::DocumentMut = seeded.parse().unwrap();
    assert_eq!(doc["model"].as_str(), Some("gpt-5.6-sol"));
    assert_eq!(doc.as_table().len(), 1);
}

#[test]
fn isolated_codex_home_seeds_effort_without_model() {
    let user = tempfile::tempdir().unwrap();
    std::fs::write(
        user.path().join("config.toml"),
        "model_reasoning_effort = \"high\"\n",
    )
    .unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    let seeded = std::fs::read_to_string(home.path().join("config.toml")).unwrap();
    let doc: toml_edit::DocumentMut = seeded.parse().unwrap();
    assert_eq!(doc["model_reasoning_effort"].as_str(), Some("high"));
    assert_eq!(doc.as_table().len(), 1);
}

#[test]
fn isolated_codex_home_skips_non_string_allowlisted_keys() {
    let user = tempfile::tempdir().unwrap();
    std::fs::write(
        user.path().join("config.toml"),
        "[model]\nnested = \"not-a-scalar\"\n",
    )
    .unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    assert!(!home.path().join("config.toml").exists());
}

#[test]
fn isolated_codex_home_tolerates_malformed_config() {
    let user = tempfile::tempdir().unwrap();
    std::fs::write(user.path().join("config.toml"), "model = [unclosed\n").unwrap();
    std::fs::write(user.path().join("auth.json"), "{\"tokens\":{}}").unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    assert!(home.path().join("auth.json").is_file());
    assert!(!home.path().join("config.toml").exists());
}

#[test]
fn isolated_codex_home_tolerates_absent_config() {
    let user = tempfile::tempdir().unwrap();
    std::fs::write(user.path().join("auth.json"), "{\"tokens\":{}}").unwrap();

    let home = super::isolated_codex_home(Some(user.path())).unwrap();
    assert!(home.path().join("auth.json").is_file());
    assert!(!home.path().join("config.toml").exists());
}

#[test]
fn isolated_codex_home_without_user_dir_is_empty() {
    let home = super::isolated_codex_home(None).unwrap();
    assert!(home.path().is_dir());
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn codex_probe_command_env_carries_isolated_codex_home() {
    let cmd = super::probe::AcpProbeCommand::binary(std::path::PathBuf::from("codex-acp"), vec![]);
    let (cmd, home) = super::with_isolated_codex_home(cmd).unwrap();
    let envs = cmd.env_vars();
    assert_eq!(envs.len(), 1);
    assert_eq!(envs[0].0, "CODEX_HOME");
    assert_eq!(std::path::PathBuf::from(&envs[0].1), home.path());
    if let Some(user_dir) = super::user_codex_dir() {
        assert_ne!(std::path::PathBuf::from(&envs[0].1), user_dir);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn acp_probe_child_receives_env_overrides() {
    let out = tempfile::tempdir().unwrap();
    let out_file = out.path().join("codex_home.txt");
    let script = format!("printf %s \"$CODEX_HOME\" > '{}'", out_file.display());
    let cmd = super::probe::AcpProbeCommand::binary(
        std::path::PathBuf::from("/bin/sh"),
        vec!["-c".to_string(), script],
    )
    .env("CODEX_HOME", "/tmp/intentd-test-isolated-codex-home");

    // The shell exits immediately, so the handshake fails — the assertion is
    // only that the env override reached the child.
    let _ = super::probe::run_acp_probe(cmd, |_| Vec::new()).await;

    let recorded = std::fs::read_to_string(&out_file).unwrap();
    assert_eq!(recorded, "/tmp/intentd-test-isolated-codex-home");
}

#[test]
fn codex_probe_launch_enforces_both_subagent_settings() {
    let cmd = super::codex_probe_launch(Some(std::path::PathBuf::from("/usr/local/bin/npx")))
        .expect("npx must produce a probe command");
    let removed = cmd.removed_env_vars();
    assert!(!removed.iter().any(|k| k == "CODEX_PATH"));
    assert!(!removed.iter().any(|k| k == "CODEX_CONFIG"));
    let config = cmd
        .env_vars()
        .iter()
        .rev()
        .find(|(key, _)| key == "CODEX_CONFIG");
    let value = config.map(|(_, value)| {
        serde_json::from_str::<serde_json::Value>(value.to_str().unwrap()).unwrap()
    });
    assert_eq!(
        value,
        Some(
            json!({"agents": {"enabled": false}, "features": {"multi_agent": false, "multi_agent_v2": false}})
        )
    );
}

#[test]
fn codex_probe_launch_uses_selected_npx() {
    let npx = std::path::PathBuf::from("/usr/local/bin/npx");
    let cmd =
        super::codex_probe_launch(Some(npx.clone())).expect("npx must produce a probe command");
    assert_eq!(cmd.program(), npx.as_path());
}

#[test]
fn codex_probe_launch_without_npx_is_none() {
    assert!(super::codex_probe_launch(None).is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn acp_probe_child_env_removals_reach_child() {
    // `env_remove` must win even over an explicit `env` set, proving the
    // removal reaches the spawned child's environment.
    let out = tempfile::tempdir().unwrap();
    let out_file = out.path().join("codex_path.txt");
    let script = format!(
        "printf %s \"${{CODEX_PATH-UNSET}}\" > '{}'",
        out_file.display()
    );
    let cmd = super::probe::AcpProbeCommand::binary(
        std::path::PathBuf::from("/bin/sh"),
        vec!["-c".to_string(), script],
    )
    .env("CODEX_PATH", "/nonexistent/bogus")
    .env_remove("CODEX_PATH");

    let _ = super::probe::run_acp_probe(cmd, |_| Vec::new()).await;

    let recorded = std::fs::read_to_string(&out_file).unwrap();
    assert_eq!(recorded, "UNSET");
}

/// intent-hq/intent#3941: the claude-code ACP auth fallback's outcome →
/// tri-state mapping (no adapter spawn). Only the adapter's explicit
/// auth-required RPC error (intent-hq/intent#3178) may demote to a hard
/// false; everything else stays unknown — including a NON-EMPTY model
/// list, because claude-agent-acp serves its catalog uncredentialed (the
/// auth error only fires at prompt time), so a model list alone is never
/// proof of auth.
#[test]
fn claude_code_acp_auth_verdict_mapping() {
    use super::claude_code_acp_auth_verdict;
    let rpc = |code: i64, message: &str| {
        ProbeError::Rpc(intent_acp::JsonRpcError {
            code,
            message: message.to_string(),
            data: None,
        })
    };
    // Regression: a non-empty model list must NOT harden into Some(true) —
    // the adapter returns the full catalog even when logged out.
    assert_eq!(
        claude_code_acp_auth_verdict(Ok(vec![json!({"id": "claude-opus-4"})])),
        None
    );
    assert_eq!(
        claude_code_acp_auth_verdict(Err(rpc(-32000, "Authentication required"))),
        Some(false)
    );
    // is_auth_required_error also matches on a bare 401 code, message aside.
    assert_eq!(
        claude_code_acp_auth_verdict(Err(rpc(401, "nope"))),
        Some(false)
    );
    // Inconclusive outcomes must stay unknown — never a hard false.
    assert_eq!(claude_code_acp_auth_verdict(Ok(Vec::new())), None);
    assert_eq!(claude_code_acp_auth_verdict(Err(ProbeError::Empty)), None);
    assert_eq!(claude_code_acp_auth_verdict(Err(ProbeError::Timeout)), None);
    assert_eq!(
        claude_code_acp_auth_verdict(Err(ProbeError::Spawn("nope".to_string()))),
        None
    );
    assert_eq!(
        claude_code_acp_auth_verdict(Err(rpc(-32603, "internal error"))),
        None
    );
}

#[test]
fn probe_ok_but_zero_models_degrades_with_warning() {
    // A successful handshake that reports zero models must still degrade to
    // an unavailable fetch with a provider-attributed warning.
    let fetch = finish("claude-code", Err(ProbeError::Empty));
    assert!(fetch.models.is_none());
    assert_eq!(
        fetch.warning.as_deref(),
        Some("claude-code: no models reported")
    );
}

#[test]
fn only_a_probe_timeout_carries_the_timeout_kind() {
    use crate::model_catalog::ModelWarningKind;
    for error in [
        ProbeError::Timeout,
        ProbeError::QueueTimeout {
            waited_ms: 30_000,
            limit: 4,
        },
    ] {
        let fetch = finish("claude-code", Err(error));
        assert!(fetch.models.is_none());
        assert_eq!(fetch.warning_kind, Some(ModelWarningKind::Timeout));
    }
    for error in [
        ProbeError::Empty,
        ProbeError::Exited("exit status: 1".into()),
        ProbeError::Spawn("missing executable".into()),
    ] {
        assert_eq!(finish("claude-code", Err(error)).warning_kind, None);
    }
}

#[test]
fn early_adapter_exit_is_surfaced_in_warning() {
    // A dead adapter (e.g. corrupt npx cache → ENOENT) must be attributed in
    // the warning text instead of a generic "no models reported".
    let fetch = finish(
        "codex",
        Err(ProbeError::Exited(
            "exit status: 1; stderr: npm error enoent ENOENT: no such file or directory"
                .to_string(),
        )),
    );
    assert!(fetch.models.is_none());
    let warning = fetch.warning.expect("warning present");
    assert!(warning.starts_with("codex: adapter exited before reporting models"));
    assert!(warning.contains("enoent"));
}

#[cfg(unix)]
fn exit_status(code: i32) -> std::process::ExitStatus {
    use std::os::unix::process::ExitStatusExt;
    std::process::ExitStatus::from_raw(code << 8)
}

#[cfg(unix)]
#[test]
fn exit_attribution_rewrites_generic_errors_on_unsuccessful_exit() {
    let err = exit_attribution(
        ProbeError::Timeout,
        Some(exit_status(1)),
        &[
            "npm error enoent ENOENT: no such file or directory".to_string(),
            "npm error A complete log of this run can be found in: /tmp/log".to_string(),
        ],
    );
    let ProbeError::Exited(detail) = err else {
        panic!("expected Exited, got {err}");
    };
    // The tail must include the actual cause, not just npm's final log-path line.
    assert!(detail.contains("ENOENT"), "detail: {detail}");
    assert!(detail.contains("complete log"), "detail: {detail}");
}

#[cfg(unix)]
#[tokio::test]
async fn probe_preserves_npm_missing_package_cause_before_boilerplate() {
    use super::probe::{run_acp_probe, AcpProbeCommand};
    // Reproduce the captured npm output without invoking npm or touching a cache.
    let script = r"cat >&2 <<'STDERR'
npm error code ENOENT
npm error syscall open
npm error path /Users/clement/.npm/_npx/39d488c67d3fe4d0/package.json
npm error errno -2
npm error enoent Could not read package.json: Error: ENOENT: no such file or directory, open '/Users/clement/.npm/_npx/39d488c67d3fe4d0/package.json'
npm error enoent This is related to npm not being able to find a file.
npm error enoent
npm error A complete log of this run can be found in: /Users/clement/.npm/_logs/2026-10-04T23_21_43_314Z-debug-0.log
STDERR
exit 254";
    let cmd = AcpProbeCommand::binary("/bin/sh".into(), vec!["-c".into(), script.into()]);
    let fetch = finish("codex", run_acp_probe(cmd, |_| Vec::new()).await);
    assert!(fetch.models.is_none());
    let warning = fetch.warning.expect("failed probe must have a warning");
    assert!(warning.starts_with("codex: adapter exited before reporting models"));
    assert!(warning.contains("254"), "{warning}");
    assert!(warning.contains("ENOENT"), "{warning}");
    assert!(warning.contains("open"), "{warning}");
    assert!(
        warning.contains("/Users/clement/.npm/_npx/39d488c67d3fe4d0/package.json"),
        "{warning}"
    );
}

#[cfg(unix)]
#[test]
fn exit_attribution_passes_through_spawn_rpc_clean_exit_and_live_child() {
    // Rpc must survive a dead child: auth detection keys off it.
    let rpc = ProbeError::Rpc(intent_acp::JsonRpcError {
        code: -32000,
        message: "auth required".to_string(),
        data: None,
    });
    assert!(matches!(
        exit_attribution(rpc, Some(exit_status(1)), &[]),
        ProbeError::Rpc(_)
    ));
    assert!(matches!(
        exit_attribution(
            ProbeError::Spawn("nope".to_string()),
            Some(exit_status(1)),
            &[]
        ),
        ProbeError::Spawn(_)
    ));
    // A clean exit after an empty handshake is genuinely "no models reported".
    assert!(matches!(
        exit_attribution(ProbeError::Empty, Some(exit_status(0)), &[]),
        ProbeError::Empty
    ));
    // A still-running (slow) child must not be reported as exited.
    assert!(matches!(
        exit_attribution(ProbeError::Timeout, None, &[]),
        ProbeError::Timeout
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn probe_reports_exit_status_and_stderr_for_crashing_adapter() {
    use super::probe::{run_acp_probe, AcpProbeCommand};
    let cmd = AcpProbeCommand::binary(
        "/bin/sh".into(),
        vec!["-c".to_string(), "echo boom >&2; exit 7".to_string()],
    );
    let err = run_acp_probe(cmd, |_| Vec::new()).await.unwrap_err();
    let ProbeError::Exited(detail) = err else {
        panic!("expected Exited, got {err}");
    };
    assert!(detail.contains("boom"), "detail: {detail}");
}

#[cfg(unix)]
#[tokio::test]
async fn probe_rpc_error_survives_dead_child() {
    use super::probe::{run_acp_probe, AcpProbeCommand};
    // Respond to the initialize request (id 1) with a JSON-RPC error, then
    // exit non-zero: the Rpc error must pass through exit attribution so
    // auth detection still sees it.
    let script = r#"read line; printf '{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"Authentication required"}}\n'; exit 1"#;
    let cmd = AcpProbeCommand::binary("/bin/sh".into(), vec!["-c".to_string(), script.to_string()]);
    let err = run_acp_probe(cmd, |_| Vec::new()).await.unwrap_err();
    let ProbeError::Rpc(rpc) = err else {
        panic!("expected Rpc, got {err}");
    };
    assert_eq!(rpc.message, "Authentication required");
}

#[cfg(unix)]
#[tokio::test]
#[expect(clippy::await_holding_lock)] // deliberate: serialize the whole child spawn (see above)
async fn opencode_cli_timeout_kills_child_and_reports_timeout() {
    use std::os::unix::fs::PermissionsExt;
    // A wedged `opencode models` must be reaped when the timeout elapses and
    // the failure must be attributable as a timeout. The fake CLI records its
    // PID first thing, then sleeps far past the injected timeout — a ~5s
    // budget leaves slow runners ample time to write the PID file before the
    // deadline even under full-suite parallel load.
    let _serial = CHILD_SPAWN_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let pid_file = dir.path().join("pid");
    let bin = dir.path().join("opencode");
    std::fs::write(
        &bin,
        format!("#!/bin/sh\necho $$ > '{}'\nsleep 30\n", pid_file.display()),
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Left alone, the CLI would exit 0 with no output after its sleep, so
    // the timeout error alone says the timeout cut it short.
    let err = super::run_opencode_models_cli(
        crate::provider_cli_launch::ProviderCli::Installed(bin).command(&["models"]),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap_err();
    assert_eq!(err, "opencode models timed out");

    // kill_on_drop reaps the child when the timed-out output future drops:
    // signal `None` (sig 0) probes liveness without touching the process.
    // (A recycled PID within the 5s window would false-positive the probe;
    // accepted as vanishingly unlikely.)
    let pid: i32 = std::fs::read_to_string(&pid_file)
        .expect("fake CLI must have started")
        .trim()
        .parse()
        .expect("pid");
    let pid = nix::unistd::Pid::from_raw(pid);
    let deadline = std::time::Instant::now()
        + intentd_test_support::test_timeout(std::time::Duration::from_secs(5));
    while nix::sys::signal::kill(pid, None).is_ok() {
        assert!(
            std::time::Instant::now() < deadline,
            "child {pid} must be killed after the timeout"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
#[expect(clippy::await_holding_lock)] // deliberate: serialize the whole child spawn (see above)
async fn opencode_timeout_flows_into_attributed_warning() {
    use std::os::unix::fs::PermissionsExt;
    // The timeout reason must surface through the fetch result attribution
    // (`opencode: ...`), matching what models.list callers see.
    let _serial = CHILD_SPAWN_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("opencode");
    std::fs::write(&bin, "#!/bin/sh\nsleep 30\n").unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let fetch = super::ProviderModelsFetch::unavailable(
        "opencode",
        super::run_opencode_models_cli(
            crate::provider_cli_launch::ProviderCli::Installed(bin).command(&["models"]),
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap_err(),
    );
    assert!(fetch.models.is_none());
    assert_eq!(
        fetch.warning.as_deref(),
        Some("opencode: opencode models timed out")
    );
}

#[test]
fn parse_param_count_billions_handles_dense_and_moe_names() {
    // Dense: bare "<N>B" size token.
    assert_eq!(
        parse_param_count_billions("unsloth/Ornith-1.0-35B-GGUF"),
        Some(35.0)
    );
    // MoE: total ("35B") wins over the active-parameter marker ("A3B").
    assert_eq!(
        parse_param_count_billions("unsloth/Qwen3.6-35B-A3B-GGUF"),
        Some(35.0)
    );
    // Small dense model in lowercase ("20b").
    assert_eq!(
        parse_param_count_billions("unsloth/gpt-oss-20b-GGUF"),
        Some(20.0)
    );
    // Sub-billion size in millions.
    assert_eq!(
        parse_param_count_billions("unsloth/functiongemma-270m-it-GGUF"),
        Some(0.27)
    );
    // Fractional size.
    assert_eq!(
        parse_param_count_billions("unsloth/Qwen3.5-0.8B-MTP-GGUF"),
        Some(0.8)
    );
    // No size token anywhere in the name.
    assert_eq!(parse_param_count_billions("unsloth/grok-2-GGUF"), None);
    assert_eq!(
        parse_param_count_billions("unsloth/Qwen3-Coder-Next-GGUF"),
        None
    );
}

#[test]
// Small test constants: float→int casts are exact and saturating.
#[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn fits_within_ram_applies_the_seventy_percent_threshold() {
    // A 20B dense model: ~20e9 * 0.6 + 1GiB headroom ≈ 12.99 GB. Comfortably
    // under 70% of 32 GiB (~22.4 GB).
    assert!(fits_within_ram(20.0, 32 * GIB));
    // A 397B dense model: ~397e9 * 0.6 + 1GiB ≈ 239 GB, far over 70% of a
    // typical 64 GiB machine (~44.8 GB).
    assert!(!fits_within_ram(397.0, 64 * GIB));
    // Boundary: exactly at the threshold must fit (<=, not <).
    let exact = estimate_model_bytes(10.0);
    let total_ram = (exact / 0.7).ceil() as u64;
    assert!(fits_within_ram(10.0, total_ram));
}

#[test]
// Small test constants: float↔int casts are exact and saturating.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss
)]
fn gguf_bytes_fit_within_ram_shares_the_catalog_budget() {
    // 15 GB of weights + 1 GiB headroom ≈ 16.07 GB, under 70% of 32 GiB
    // (~24.05 GB) but over 70% of 16 GiB (~12.03 GB).
    assert!(gguf_bytes_fit_within_ram(15_000_000_000, 32 * GIB));
    assert!(!gguf_bytes_fit_within_ram(15_000_000_000, 16 * GIB));
    // Boundary: exactly at the threshold must fit (<=, not <).
    let model_bytes = 10 * GIB;
    let total_ram = (((model_bytes + GIB) as f64) / 0.7).ceil() as u64;
    assert!(gguf_bytes_fit_within_ram(model_bytes, total_ram));
}

#[test]
fn parse_hf_unsloth_response_drops_private_and_empty_id_rows() {
    let repos = parse_hf_unsloth_response(UNSLOTH_HF_FIXTURE);
    // 7 entries in the fixture minus 1 private minus 1 empty-id = 5.
    assert_eq!(repos.len(), 5);
    assert!(repos.iter().all(|r| r.id != "unsloth/secret-model-GGUF"));
    assert!(repos.iter().any(|r| r.id == "unsloth/Ornith-1.0-35B-GGUF"));
}

#[test]
fn parse_hf_unsloth_response_malformed_json_yields_empty() {
    assert!(parse_hf_unsloth_response("not json").is_empty());
    assert!(parse_hf_unsloth_response(r#"{"not":"an array"}"#).is_empty());
    assert!(parse_hf_unsloth_response("").is_empty());
}

#[test]
fn build_unsloth_rows_one_row_per_repo_sorted_by_downloads() {
    let repos = parse_hf_unsloth_response(UNSLOTH_HF_FIXTURE);
    // No RAM info: every parsed repo becomes a row, unfiltered.
    let (rows, hidden) = build_unsloth_rows(&repos, None);
    assert_eq!(rows.len(), 5);
    assert_eq!(hidden, 0);
    // Sorted by downloads descending: Qwen3.6-35B-A3B (811019) first.
    assert_eq!(rows[0]["id"], "unsloth/Qwen3.6-35B-A3B-GGUF");
    assert_eq!(rows[0]["name"], "Qwen3.6-35B-A3B");
    assert_eq!(rows[0]["provider"], "unsloth");
    assert_eq!(rows[0]["description"], "811,019 downloads");
    assert_eq!(rows[1]["id"], "unsloth/gpt-oss-20b-GGUF");
}

#[test]
fn build_unsloth_rows_filters_by_ram_fit_and_counts_hidden() {
    let repos = parse_hf_unsloth_response(UNSLOTH_HF_FIXTURE);
    // 24 GiB machine: the 35B models (~2 rows, ≈22 GB estimated) and the
    // 397B model (≈239 GB) don't fit within 70% (≈16.8 GB); grok-2 has no
    // parseable size and is also excluded (unknown ⇒ hidden); only the 20B
    // gpt-oss model (≈13 GB) fits.
    let (rows, hidden) = build_unsloth_rows(&repos, Some(24 * GIB));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "unsloth/gpt-oss-20b-GGUF");
    assert_eq!(hidden, 4);
}

fn row_ids(rows: &[serde_json::Value]) -> Vec<&str> {
    rows.iter().map(|r| r["id"].as_str().unwrap()).collect()
}

#[test]
fn build_unsloth_rows_uses_gguf_total_when_the_name_has_no_size() {
    let repos = parse_hf_unsloth_response(UNSLOTH_HF_EXPANDED_FIXTURE);
    // 32 GiB budget ≈ 24.05 GB. Inkling-2-Mini (26.07B ≈ 16.7 GB) and
    // gemma-4-E4B (7.46B ≈ 5.5 GB) fit by their real size; Qwen3-Coder-Next
    // (79.7B ≈ 48.9 GB) is too large.
    let (rows, hidden) = build_unsloth_rows(&repos, Some(32 * GIB));
    assert_eq!(
        row_ids(&rows),
        [
            "unsloth/Qwen3.6-35B-A3B-GGUF",
            "unsloth/gpt-oss-20b-GGUF",
            "unsloth/Inkling-2-Mini-GGUF",
            "unsloth/gemma-4-E4B-it-qat-GGUF",
        ]
    );
    assert_eq!(rows[2]["name"], "Inkling-2-Mini");
    assert_eq!(hidden, 1);

    // 16 GiB budget ≈ 12.03 GB: only gemma-4-E4B fits.
    let (rows, hidden) = build_unsloth_rows(&repos, Some(16 * GIB));
    assert_eq!(row_ids(&rows), ["unsloth/gemma-4-E4B-it-qat-GGUF"]);
    assert_eq!(hidden, 4);
}

#[test]
fn build_unsloth_rows_drops_models_that_do_not_output_text() {
    let repos = parse_hf_unsloth_response(UNSLOTH_HF_EXPANDED_FIXTURE);
    for ram in [None, Some(512 * GIB)] {
        let (rows, _hidden) = build_unsloth_rows(&repos, ram);
        let ids = row_ids(&rows);
        assert!(
            !ids.contains(&"unsloth/MiniMax-H3-GGUF"),
            "{ram:?}: {ids:?}"
        );
        assert!(
            !ids.contains(&"unsloth/FLUX.2-klein-4B-GGUF"),
            "{ram:?}: {ids:?}"
        );
    }
    let legacy = parse_hf_unsloth_response(
        r#"[{"id":"unsloth/flan-t5-1B-GGUF","pipeline_tag":"text2text-generation"}]"#,
    );
    assert_eq!(build_unsloth_rows(&legacy, None).0.len(), 1);
}

#[test]
fn build_unsloth_rows_uses_the_larger_of_gguf_total_and_the_name() {
    // Live row (2026-11-22): HF sampled the repo's 1.63B `dflash` draft
    // file, but the name's 120B is the real model: hidden.
    // The name claims 1B but the weights hold 400B parameters: hidden.
    // A zero or missing total falls back to the name's 20B: shown.
    let repos = parse_hf_unsloth_response(
        r#"[
          {"id":"unsloth/NVIDIA-Nemotron-3.5-Super-VL-120B-A12B-GGUF","downloads":54847,"pipeline_tag":"image-text-to-text","gguf":{"total":1632922404}},
          {"id":"unsloth/Tiny-1B-GGUF","downloads":3,"gguf":{"total":400000000000}},
          {"id":"unsloth/Zero-20B-GGUF","downloads":2,"gguf":{"total":0}},
          {"id":"unsloth/Bare-20B-GGUF","downloads":1,"gguf":null}
        ]"#,
    );
    let (rows, hidden) = build_unsloth_rows(&repos, Some(32 * GIB));
    assert_eq!(
        row_ids(&rows),
        ["unsloth/Zero-20B-GGUF", "unsloth/Bare-20B-GGUF"]
    );
    assert_eq!(hidden, 2);
}

#[test]
fn unsloth_fetch_outcome_does_not_count_non_text_models_as_hidden() {
    let fetch = super::unsloth_fetch_outcome(UNSLOTH_HF_EXPANDED_FIXTURE, Some(512 * GIB));
    assert_eq!(fetch.models.expect("models present").len(), 5);
    assert!(fetch.warning.is_none(), "{:?}", fetch.warning);
}

#[test]
fn build_unsloth_rows_empty_input_yields_no_rows() {
    let (rows, hidden) = build_unsloth_rows(&[], Some(32 * GIB));
    assert!(rows.is_empty());
    assert_eq!(hidden, 0);
}

#[test]
fn build_unsloth_rows_tolerates_non_ascii_repo_names() {
    // Regression: a multi-byte name whose len-5 offset is not a char
    // boundary must not panic in the `-GGUF` suffix strip.
    let repos = parse_hf_unsloth_response(r#"[{"id": "unsloth/ééé", "downloads": 1}]"#);
    let (rows, _hidden) = build_unsloth_rows(&repos, None);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["name"], "ééé");
}

#[test]
fn unsloth_fetch_outcome_unknown_size_repo_hidden_even_with_abundant_ram() {
    // On a generous 512 GiB machine every parseable model fits, but grok-2
    // (unparseable size) is still hidden and still surfaces a warning.
    let fetch = super::unsloth_fetch_outcome(UNSLOTH_HF_FIXTURE, Some(512 * GIB));
    let rows = fetch.models.expect("models present");
    assert_eq!(rows.len(), 4);
    assert!(fetch.warning.is_some());
    assert!(fetch.warning.unwrap().contains("1 repo(s) hidden"));
}

#[test]
fn unsloth_fetch_outcome_all_parseable_and_fitting_has_no_warning() {
    let body = r#"[
        {"id": "unsloth/gpt-oss-20b-GGUF", "downloads": 5, "trendingScore": 1.0},
        {"id": "unsloth/Qwen3.6-35B-A3B-GGUF", "downloads": 9, "trendingScore": 2.0}
    ]"#;
    let fetch = super::unsloth_fetch_outcome(body, Some(512 * GIB));
    let rows = fetch.models.expect("models present");
    assert_eq!(rows.len(), 2);
    assert!(fetch.warning.is_none());
}

#[test]
fn unsloth_fetch_outcome_notes_hidden_count_in_warning() {
    let fetch = super::unsloth_fetch_outcome(UNSLOTH_HF_FIXTURE, Some(24 * GIB));
    let rows = fetch.models.expect("models present");
    assert_eq!(rows.len(), 1);
    let warning = fetch.warning.expect("warning present");
    assert!(warning.contains("unsloth:"), "{warning}");
    assert!(warning.contains("4 repo(s) hidden"), "{warning}");
}

#[test]
fn unsloth_fetch_outcome_all_hidden_degrades_to_unavailable() {
    // A tiny RAM budget filters out every parseable repo.
    let fetch = super::unsloth_fetch_outcome(UNSLOTH_HF_FIXTURE, Some(1024));
    assert!(fetch.models.is_none());
    let warning = fetch.warning.expect("warning present");
    assert!(
        warning.starts_with("unsloth: no models reported"),
        "{warning}"
    );
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

#[test]
fn decode_hf_body_inflates_gzip_in_any_case() {
    let compressed = gzip(UNSLOTH_HF_EXPANDED_FIXTURE.as_bytes());
    for encoding in ["gzip", "GZIP", " gzip ", "x-gzip"] {
        assert_eq!(
            super::decode_hf_body(Some(encoding), &compressed, 1 << 20).as_deref(),
            Ok(UNSLOTH_HF_EXPANDED_FIXTURE),
            "{encoding:?}"
        );
    }
}

#[test]
fn decode_hf_body_inflates_every_gzip_member() {
    let (head, tail) = UNSLOTH_HF_EXPANDED_FIXTURE.split_at(UNSLOTH_HF_EXPANDED_FIXTURE.len() / 2);
    let mut compressed = gzip(head.as_bytes());
    compressed.extend(gzip(tail.as_bytes()));
    assert_eq!(
        super::decode_hf_body(Some("gzip"), &compressed, 1 << 20).as_deref(),
        Ok(UNSLOTH_HF_EXPANDED_FIXTURE)
    );
}

#[test]
fn decode_hf_body_passes_uncompressed_bodies_through() {
    let body = UNSLOTH_HF_EXPANDED_FIXTURE.as_bytes();
    for encoding in [None, Some(""), Some("identity")] {
        assert_eq!(
            super::decode_hf_body(encoding, body, 1 << 20).as_deref(),
            Ok(UNSLOTH_HF_EXPANDED_FIXTURE),
            "{encoding:?}"
        );
    }
}

#[test]
fn decode_hf_body_rejects_corrupt_gzip() {
    let mut compressed = gzip(UNSLOTH_HF_EXPANDED_FIXTURE.as_bytes());
    compressed.truncate(compressed.len() / 2);
    let err = super::decode_hf_body(Some("gzip"), &compressed, 1 << 20).unwrap_err();
    assert!(err.contains("decompress"), "{err}");
    let err = super::decode_hf_body(Some("gzip"), b"not gzip", 1 << 20).unwrap_err();
    assert!(err.contains("decompress"), "{err}");
}

#[test]
fn decode_hf_body_caps_the_decoded_size() {
    // 1 MiB of zeros compresses to about 1 KiB: the cap applies to the
    // inflated size, not the download.
    let bomb = gzip(&vec![0u8; 1 << 20]);
    assert!(bomb.len() < 4096);
    let err = super::decode_hf_body(Some("gzip"), &bomb, 64 * 1024).unwrap_err();
    assert!(err.contains("exceeds"), "{err}");
    let err = super::decode_hf_body(None, &[b' '; 2048], 1024).unwrap_err();
    assert!(err.contains("exceeds"), "{err}");
    assert!(super::decode_hf_body(None, &[b' '; 1024], 1024).is_ok());
}

#[test]
fn decode_hf_body_rejects_unrequested_encodings() {
    let err = super::decode_hf_body(Some("br"), b"x", 1 << 20).unwrap_err();
    assert!(err.contains("br"), "{err}");
}

/// Live end-to-end check of the real request against huggingface.co: the
/// download (gzip or plain), bounded decoding and catalog parsing. The
/// Inkling assertion tracks a repo HF hosts today. Run with
/// `cargo test -p intent-services --lib unsloth_live_catalog -- --ignored`.
#[tokio::test]
#[ignore = "requires network access to huggingface.co"]
async fn unsloth_live_catalog_downloads_and_lists_inkling() {
    let body = super::fetch_unsloth_hf_catalog(super::UNSLOTH_HF_TIMEOUT)
        .await
        .expect("catalog fetched");
    let fetch = super::unsloth_fetch_outcome(&body, Some(64 * GIB));
    let rows = fetch.models.expect("models present");
    let ids = row_ids(&rows);
    assert!(rows.len() > 100, "{} rows", rows.len());
    assert!(ids.contains(&"unsloth/Inkling-2-Mini-GGUF"), "{ids:?}");
}

#[test]
fn unsloth_fetch_outcome_empty_catalog_degrades_to_unavailable() {
    let fetch = super::unsloth_fetch_outcome("[]", Some(32 * GIB));
    assert!(fetch.models.is_none());
    assert_eq!(
        fetch.warning.as_deref(),
        Some("unsloth: no models reported")
    );
}

#[test]
fn unsloth_fetch_outcome_malformed_response_degrades_to_unavailable() {
    let fetch = super::unsloth_fetch_outcome("not json", Some(32 * GIB));
    assert!(fetch.models.is_none());
    assert_eq!(
        fetch.warning.as_deref(),
        Some("unsloth: no models reported")
    );
}

#[test]
fn auth_required_detection() {
    assert!(is_auth_required_error(401, "whatever"));
    assert!(is_auth_required_error(-32000, "Authentication required"));
    assert!(is_auth_required_error(-32000, "auth_required"));
    assert!(is_auth_required_error(-32000, "you are not logged in"));
    assert!(is_auth_required_error(-32000, "Not authenticated"));
    assert!(is_auth_required_error(-32000, "Unauthorized"));
    assert!(is_auth_required_error(-32000, "Please log in to continue"));
    assert!(is_auth_required_error(-32000, "please sign in first"));
    assert!(!is_auth_required_error(-32000, "internal error"));
    assert!(!is_auth_required_error(0, "model not found"));
}

#[test]
fn auth_required_detection_recognizes_claude_expired_oauth() {
    for message in [
        "Internal error: Failed to authenticate: OAuth session expired and could not be refreshed",
        "Failed to authenticate: OAuth session expired and could not be refreshed",
        "FAILED TO AUTHENTICATE: OAUTH SESSION EXPIRED AND COULD NOT BE REFRESHED",
    ] {
        assert!(is_auth_required_error(-32603, message), "{message}");
    }
}

#[test]
fn auth_required_detection_recognizes_codex_workspace_config_401() {
    let message = r#"Internal error: {"details":"failed to load workspace requirements: cloud config: authentication failed (HTTP 401)"}"#;
    assert!(is_auth_required_error(-32603, message));
}

#[test]
fn finish_sets_auth_required_warning_kind_for_auth_rpc_errors() {
    use crate::model_catalog::ModelWarningKind;
    let codex_401 = finish(
        "codex",
        Err(ProbeError::Rpc(intent_acp::JsonRpcError {
            code: -32603,
            message: r#"Internal error: {"details":"failed to load workspace requirements: cloud config: authentication failed (HTTP 401)"}"#.into(),
            data: None,
        })),
    );
    assert!(codex_401.models.is_none());
    assert_eq!(codex_401.warning_kind, Some(ModelWarningKind::AuthRequired));

    let non_auth = finish(
        "codex",
        Err(ProbeError::Rpc(intent_acp::JsonRpcError {
            code: -32603,
            message: "Internal error: unexpected EOF".into(),
            data: None,
        })),
    );
    assert_eq!(non_auth.warning_kind, None);
}

#[test]
fn auth_required_detection_rejects_unrelated_expiry() {
    for message in [
        "Internal error",
        "session expired",
        "tool execution deadline expired",
        "Failed to refresh model catalog",
        "OAuth callback listener failed to start",
    ] {
        assert!(!is_auth_required_error(-32603, message), "{message}");
    }
}

#[test]
fn installed_cli_probe_copies_routing_credentials_but_not_tools_or_hooks() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("config.toml");
    std::fs::write(
        &path,
        r#"
profile = "gateway"
[profiles.gateway]
model = "new-model"
model_provider = "gateway"
model_reasoning_effort = "high"
[model_providers.gateway]
name = "Gateway"
base_url = "https://gateway.example/v1"
env_key = "GATEWAY_TOKEN"
wire_api = "responses"
[model_providers.gateway.env_http_headers]
X-Token = "HEADER_TOKEN"
[mcp_servers.untrusted]
command = "must-not-run"
[hooks]
command = "must-not-run"
"#,
    )
    .unwrap();
    let seed = super::minimal_codex_config_seed(&path).unwrap();
    let parsed: toml_edit::DocumentMut = seed.parse().unwrap();
    assert_eq!(parsed["model"].as_str(), Some("new-model"));
    assert_eq!(parsed["model_reasoning_effort"].as_str(), Some("high"));
    assert_eq!(parsed["model_provider"].as_str(), Some("gateway"));
    assert_eq!(
        parsed["model_providers"]["gateway"]["env_key"].as_str(),
        Some("GATEWAY_TOKEN")
    );
    assert_eq!(
        parsed["model_providers"]["gateway"]["env_http_headers"]["X-Token"].as_str(),
        Some("HEADER_TOKEN")
    );
    assert!(parsed.get("mcp_servers").is_none());
    assert!(parsed.get("hooks").is_none());
}

#[test]
fn unresolvable_adapter_is_a_prerequisite_failure_with_unchanged_text() {
    for provider in ["codex", "claude-code"] {
        let err = super::adapter_unavailable(provider);
        assert_eq!(
            err.kind,
            Some(crate::model_catalog::ModelWarningKind::PrerequisiteMissing),
            "{provider}"
        );
        assert_eq!(
            err.reason,
            crate::complete_ops::missing_one_shot_adapter_message(provider)
        );
    }
}

#[test]
fn catalog_unavailable_from_plain_text_has_no_kind() {
    let err = super::CatalogUnavailable::from("model probe timed out");
    assert_eq!(err.kind, None);
    let fetch = super::ProviderModelsFetch::from_unavailable("codex", err);
    assert_eq!(
        fetch.warning.as_deref(),
        Some("codex: model probe timed out")
    );
    assert_eq!(fetch.warning_kind, None);
    let fetch = super::ProviderModelsFetch::from_unavailable(
        "codex",
        super::CatalogUnavailable {
            reason: "Install codex".into(),
            kind: Some(crate::model_catalog::ModelWarningKind::CliMissing),
        },
    );
    assert_eq!(fetch.warning.as_deref(), Some("codex: Install codex"));
    assert_eq!(
        fetch.warning_kind,
        Some(crate::model_catalog::ModelWarningKind::CliMissing)
    );
}

/// `cursor/list_available_models` result shape (captured from cursor-agent
/// 2026.11.05-86047df, cut to three models; `Fast\u{200b}\u{200b}` padding
/// as emitted).
#[test]
fn cursor_available_models_map_base_ids_and_clean_names() {
    let result = json!({"models":[
        {"value":"default","name":"Auto","configOptions":[]},
        {"value":"grok-4.7","name":"Grok 4.7  Low Fast\u{200b}\u{200b}","configOptions":[
            {"id":"fast","name":"Fast","category":"model_config","type":"select","currentValue":"true",
             "options":[{"value":"false","name":"Off"},{"value":"true","name":"Fast\u{200b}\u{200b}"}]}]},
        {"value":"claude-sonnet-4","name":"Claude Sonnet 4","configOptions":[]},
        {"name":"no value"}
    ]});
    let rows = super::parse::parse_cursor_available_models(&result);
    assert_eq!(
        rows,
        vec![
            json!({ "id": "default", "name": "Auto", "provider": "cursor", "isDefault": true }),
            json!({ "id": "grok-4.7", "name": "Grok 4.7 Low Fast", "provider": "cursor" }),
            json!({ "id": "claude-sonnet-4", "name": "Claude Sonnet 4", "provider": "cursor" }),
        ]
    );
}

#[test]
fn cursor_outcome_maps_auth_required_and_empty() {
    let auth = super::cursor_fetch_outcome(Err(super::ProbeError::Rpc(intent_acp::JsonRpcError {
        code: -32000,
        message: "Authentication required".into(),
        data: None,
    })));
    assert!(auth.models.is_none());
    assert_eq!(
        auth.warning.as_deref(),
        Some("cursor: authentication required")
    );
    assert_eq!(
        auth.warning_kind,
        Some(crate::model_catalog::ModelWarningKind::AuthRequired)
    );
    let empty = super::cursor_fetch_outcome(Err(super::ProbeError::Empty));
    assert_eq!(empty.warning.as_deref(), Some("cursor: no models reported"));
    let ok = super::cursor_fetch_outcome(Ok(vec![json!({"id":"default"})]));
    assert_eq!(ok.models.unwrap().len(), 1);
}
