//! Per-provider model discovery (ACP probe + CLI).
//!
//! Ports the reference FE's per-provider model listing
//! (`cloudlands-fe/src/features/{claude-code,codex,pi,droid,opencode}/main`)
//! daemon-side, so the daemon can discover each provider's model catalog
//! itself instead of only auggie's. Each source is a pure async fetch that
//! returns a [`ProviderModelsFetch`]: model rows in the PROTOCOL §5.30 wire
//! shape `{ id, name, provider, description? }`, or `None` plus a
//! machine-readable warning when the catalog is unavailable.
//!
//! Sources:
//! - `claude-code` — ACP probe via the pinned npx adapter
//!   ([`intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE`]).
//! - `codex` — ACP probe via the pinned npx package. Base models with
//!   reasoning-effort support carry
//!   their levels as `effortLevels` (parity with the FE). The FE
//!   additionally tries a `codex app-server` transport first, but that path
//!   exists to reuse its Electron-managed codex runtime; daemon-side the
//!   codex-acp probe reaches the same catalog (codex-acp itself queries the
//!   codex CLI), so probe-only is sufficient here.
//! - `pi` — ACP probe via the pinned npx adapter
//!   ([`intent_providers::PI_ACP_NPX_PACKAGE`]).
//! - `droid` — ACP probe via a resolved `droid` binary
//!   (`droid exec --output-format acp`), with auth-required detection.
//! - `opencode` — native CLI: `opencode models`, one `provider/model` per
//!   line.
//! - `grok` — native CLI: `grok models` parsed via
//!   [`intent_providers::parse_grok_models_command_output`] (auth markers +
//!   JSON payload + text rows; the exit code is never trusted).
//! - `unsloth` — HTTP fetch of the Hugging Face `unsloth` org's GGUF repos
//!   ([`UNSLOTH_HF_API_URL`]), one wire row per repo (never per-quant),
//!   limited to repos that output text and are estimated to fit within ~70%
//!   of total system RAM (the larger of the GGUF parameter count and the
//!   size in the repo name, × a Q4-class bytes/param estimate). See
//!   [`parse::build_unsloth_rows`].
//!
//! auggie (existing CLI path in `agent_ops`) and cortex (open-gate empty
//! list — the provider CLI owns model selection) are deliberately NOT
//! implemented here — they live in [`crate::model_catalog`], whose
//! provider→source registry wires these sources into `models.list`
//! alongside them.

use std::path::{Path, PathBuf};
use std::time::Duration;

use intent_providers::{find_npx, find_provider_binary};
use serde_json::Value;

mod parse;
mod probe;

pub(crate) use parse::{
    gguf_bytes_fit_within_ram, is_auth_required_error, is_default_pseudo_row, ram_budget_bytes,
};
use probe::{run_acp_probe, AcpProbeCommand, ProbeError};

/// Timeout for the one-shot `opencode models` CLI invocation.
const OPENCODE_CLI_TIMEOUT: Duration = Duration::from_secs(10);

/// Timeout for the one-shot `grok models` CLI invocation.
const GROK_CLI_TIMEOUT: Duration = Duration::from_secs(10);

/// Timeout for the Hugging Face `unsloth` catalog HTTP fetch.
const UNSLOTH_HF_TIMEOUT: Duration = Duration::from_secs(10);

/// Upper bound on the Hugging Face catalog body, both as downloaded and once
/// decompressed (~2.3 MB uncompressed as of 2026-11, ~0.5 MB gzipped).
const UNSLOTH_HF_MAX_BODY_BYTES: usize = 32 * 1024 * 1024;

/// Hugging Face `models` list API, scoped to the `unsloth` org's GGUF repos.
/// `limit=1000` covers the org's full catalog (~400 repos as of 2026-11) in
/// one request — HF's default page size (~50) would otherwise require
/// pagination we don't need. With any `expand[]` HF returns only the
/// expanded fields, so every field the parser reads is listed; `gguf`
/// carries the real parameter count (`gguf.total`).
const UNSLOTH_HF_API_URL: &str = concat!(
    "https://huggingface.co/api/models?author=unsloth&filter=gguf&limit=1000",
    "&expand%5B%5D=downloads&expand%5B%5D=trendingScore&expand%5B%5D=private",
    "&expand%5B%5D=pipeline_tag&expand%5B%5D=gguf",
);

/// Result of a provider model-catalog fetch.
///
/// `models` is `Some(non-empty rows)` on success — rows use the PROTOCOL
/// §5.30 wire shape `{ id, name, provider, description? }`. On any failure
/// (adapter missing, npx missing, probe timeout, auth required, empty
/// response) `models` is `None` and `warning` carries the reason.
#[derive(Debug)]
pub(crate) struct ProviderModelsFetch {
    /// Wire-shaped model rows, or `None` when the catalog is unavailable.
    pub models: Option<Vec<Value>>,
    /// Machine-readable reason when `models` is `None`.
    pub warning: Option<String>,
    /// Structured cause of the failure, when known (PROTOCOL §5.30
    /// `warningKind`).
    pub warning_kind: Option<crate::model_catalog::ModelWarningKind>,
}

/// Why an installed-CLI catalog command could not be prepared: the
/// human-readable `reason` (served verbatim as `warning`) plus the
/// structured cause when it is one a client can act on.
#[derive(Debug, Clone)]
pub(crate) struct CatalogUnavailable {
    pub reason: String,
    pub kind: Option<crate::model_catalog::ModelWarningKind>,
}

impl From<String> for CatalogUnavailable {
    fn from(reason: String) -> Self {
        Self { reason, kind: None }
    }
}

impl From<&str> for CatalogUnavailable {
    fn from(reason: &str) -> Self {
        reason.to_owned().into()
    }
}

impl From<crate::installed_cli::DiscoveryError> for CatalogUnavailable {
    fn from(err: crate::installed_cli::DiscoveryError) -> Self {
        Self {
            kind: err
                .cli_missing
                .then_some(crate::model_catalog::ModelWarningKind::CliMissing),
            reason: err.message,
        }
    }
}

/// The failure when no adapter launch can be built for `provider_id`: the
/// pinned adapter runs through `npx`, so Node.js with `npx` is missing.
pub(crate) fn adapter_unavailable(provider_id: &str) -> CatalogUnavailable {
    CatalogUnavailable {
        reason: crate::complete_ops::missing_one_shot_adapter_message(provider_id),
        kind: Some(crate::model_catalog::ModelWarningKind::PrerequisiteMissing),
    }
}

impl ProviderModelsFetch {
    fn ok(models: Vec<Value>) -> Self {
        Self {
            models: Some(models),
            warning: None,
            warning_kind: None,
        }
    }

    fn unavailable(provider_id: &str, reason: impl std::fmt::Display) -> Self {
        Self {
            models: None,
            warning: Some(format!("{provider_id}: {reason}")),
            warning_kind: None,
        }
    }

    fn auth_required(provider_id: &str, reason: impl std::fmt::Display) -> Self {
        Self {
            warning_kind: Some(crate::model_catalog::ModelWarningKind::AuthRequired),
            ..Self::unavailable(provider_id, reason)
        }
    }

    /// [`Self::unavailable`] keeping the failure's structured cause.
    pub(crate) fn from_unavailable(provider_id: &str, err: CatalogUnavailable) -> Self {
        Self {
            warning_kind: err.kind,
            ..Self::unavailable(provider_id, err.reason)
        }
    }
}

/// Convert a probe outcome into the fetch result, attributing warnings to the
/// provider.
fn finish(provider_id: &str, outcome: Result<Vec<Value>, ProbeError>) -> ProviderModelsFetch {
    match outcome {
        Ok(models) => ProviderModelsFetch::ok(models),
        Err(err) => {
            let warning_kind = match &err {
                ProbeError::Timeout | ProbeError::QueueTimeout { .. } => {
                    Some(crate::model_catalog::ModelWarningKind::Timeout)
                }
                ProbeError::Rpc(rpc) if parse::is_auth_required_error(rpc.code, &rpc.message) => {
                    Some(crate::model_catalog::ModelWarningKind::AuthRequired)
                }
                _ => None,
            };
            ProviderModelsFetch {
                warning_kind,
                ..ProviderModelsFetch::unavailable(provider_id, err)
            }
        }
    }
}

/// The model catalog of a named profile of a provider without an installed
/// context (PROTOCOL §5.54): the base provider's own probe, run with the
/// profile's overlay and launch-only API key home, so the list is the one
/// the profile's account sees. Installed CLIs (Codex, Claude Code) use
/// [`installed_model_command`] instead.
pub(crate) async fn fetch_profile_models(
    base: &str,
    profile: std::sync::Arc<intent_acp::ProfileEnv>,
    override_path: Option<String>,
) -> ProviderModelsFetch {
    match base {
        "grok" => {
            fetch_grok_models_for(Some(crate::agent_manager::local_launch_overlay(&profile))).await
        }
        "droid" => fetch_droid_models_for(Some(profile)).await,
        "cursor" => {
            fetch_cursor_models_for(cursor_binary(override_path.as_deref()), Some(profile)).await
        }
        intent_providers::dsh::PROVIDER_ID => {
            fetch_dsh_models_for(
                dsh_binary(override_path.as_deref()),
                Some(crate::agent_manager::local_launch_overlay(&profile)),
            )
            .await
        }
        intent_providers::antigravity::PROVIDER_ID => {
            fetch_antigravity_models_for(
                antigravity_binary(override_path.as_deref()),
                Some(crate::agent_manager::local_launch_overlay(&profile)),
            )
            .await
        }
        "auggie" => match crate::agent_ops::fetch_auggie_models_for(None, Some(&profile)).await {
            Some(models) => ProviderModelsFetch::ok(models),
            None => ProviderModelsFetch::unavailable(
                "auggie",
                "auggie CLI unavailable or returned no models",
            ),
        },
        other => ProviderModelsFetch::unavailable(other, "no model source for this profile"),
    }
}

/// Dispatch a model-catalog fetch by provider id. Providers without a
/// daemon-side source here (auggie's CLI path and cortex's open-gate empty
/// list are wired elsewhere) return `None` with a warning.
pub(crate) async fn fetch_provider_models(provider_id: &str) -> ProviderModelsFetch {
    match provider_id {
        "claude-code" => fetch_claude_code_models().await,
        "codex" => fetch_codex_models().await,
        "antigravity" => {
            fetch_antigravity_models_at(find_provider_binary(
                "antigravity",
                intent_providers::antigravity::COMMAND,
                None,
            ))
            .await
        }
        "pi" => fetch_pi_models().await,
        "droid" => fetch_droid_models().await,
        "opencode" => fetch_opencode_models().await,
        "grok" => fetch_grok_models().await,
        "cursor" => fetch_cursor_models_at(cursor_binary(None)).await,
        intent_providers::dsh::PROVIDER_ID => fetch_dsh_models_at(dsh_binary(None)).await,
        "unsloth" => fetch_unsloth_models().await,
        other => ProviderModelsFetch::unavailable(other, "no dynamic model source"),
    }
}

/// The `dsh` a launch would exec: `providers.paths.dsh`, else PATH.
pub(crate) fn dsh_binary(explicit_path: Option<&str>) -> Option<PathBuf> {
    find_provider_binary(
        intent_providers::dsh::PROVIDER_ID,
        intent_providers::dsh::COMMAND,
        explicit_path,
    )
}

/// `dsh --profile acp` catalog: the grouped `configOptions[id="model"]`
/// select (one group per DSH model provider) with the `thought_level`
/// efforts. Runs only after the upload guard passes, under the same launch
/// environment the guard judged (overlay, telemetry opt-out, login-shell
/// `DEEPSEEK_API_KEY` and `DSH_HOME` gap-fill; the list depends on the key).
/// Never prompts; DSH keeps an empty session folder per probe.
pub(crate) async fn fetch_dsh_models_at(binary: Option<PathBuf>) -> ProviderModelsFetch {
    fetch_dsh_models_for(binary, None).await
}

/// [`fetch_dsh_models_at`] under a named profile's launch overlay (its key
/// and own DSH home); `None` = Default. The guard judges the same overlay.
pub(crate) async fn fetch_dsh_models_for(
    binary: Option<PathBuf>,
    profile: Option<intent_acp::ProfileEnv>,
) -> ProviderModelsFetch {
    let provider_id = intent_providers::dsh::PROVIDER_ID;
    let Some(bin) = binary else {
        return ProviderModelsFetch::unavailable(provider_id, "dsh binary not found");
    };
    let Some(config) = intent_providers::find_provider(provider_id) else {
        return ProviderModelsFetch::unavailable(provider_id, "dsh provider not registered");
    };
    let probe_bin = bin.clone();
    let probe_profile = profile.clone();
    let status = match tokio::task::spawn_blocking(move || {
        crate::dsh_cli::probe_dsh_cli_at(Some(probe_bin), probe_profile.as_ref())
    })
    .await
    {
        Ok(status) => status,
        Err(e) => {
            return ProviderModelsFetch::unavailable(
                provider_id,
                format!("dsh probe task failed: {e}"),
            );
        }
    };
    if let Some(reason) = status.unavailable_reason() {
        return ProviderModelsFetch::unavailable(provider_id, reason);
    }
    let args =
        intent_providers::build_provider_args(config, &intent_providers::ArgInputs::default());
    // DSH's first `--profile acp` run downloads its runtime before the ACP
    // server answers, so the probe gets the extended cold-start budget rather
    // than the short resolved-binary budget.
    let mut cmd = AcpProbeCommand::binary(bin, args).cold_start();
    let env = crate::dsh_cli::launch_env(profile.as_ref());
    for key in env.removes() {
        cmd = cmd.env_remove(key);
    }
    for (key, value) in env.sets() {
        cmd = cmd.env(key, value);
    }
    finish(
        provider_id,
        run_acp_probe(cmd, |value| {
            parse::parse_acp_config_option_models(value, provider_id)
        })
        .await,
    )
}

/// The `agy` a launch would exec: `providers.paths.antigravity`, else PATH.
pub(crate) fn antigravity_binary(explicit_path: Option<&str>) -> Option<PathBuf> {
    find_provider_binary(
        intent_providers::antigravity::PROVIDER_ID,
        intent_providers::antigravity::COMMAND,
        explicit_path,
    )
}

/// `agy acp` catalog: the base models of `configOptions[id="model"]` with the
/// `thought_level` efforts. The probe never sends `authenticate` or a prompt.
pub(crate) async fn fetch_antigravity_models_at(binary: Option<PathBuf>) -> ProviderModelsFetch {
    fetch_antigravity_models_for(binary, None).await
}

/// [`fetch_antigravity_models_at`] under a profile's launch overlay (`None` = Default).
pub(crate) async fn fetch_antigravity_models_for(
    binary: Option<PathBuf>,
    profile: Option<intent_acp::ProfileEnv>,
) -> ProviderModelsFetch {
    fetch_antigravity_models_in(binary, user_antigravity_app_data_dir().as_deref(), profile).await
}

async fn fetch_antigravity_models_in(
    binary: Option<PathBuf>,
    user_app_data_dir: Option<&Path>,
    profile: Option<intent_acp::ProfileEnv>,
) -> ProviderModelsFetch {
    let Some(bin) = binary else {
        return ProviderModelsFetch::unavailable("antigravity", "agy binary not found");
    };
    match antigravity_probe_in(bin, user_app_data_dir, profile, false, |value| {
        parse::parse_acp_config_option_models(value, "antigravity")
    })
    .await
    {
        Err(ProbeError::Rpc(err)) if parse::is_auth_required_error(err.code, &err.message) => {
            ProviderModelsFetch::auth_required("antigravity", "authentication required")
        }
        other => finish("antigravity", other),
    }
}

/// A valid `session/new` proves authentication, even with an empty catalog,
/// under a profile's launch overlay (`None` = Default).
pub(crate) async fn probe_antigravity_auth_for(
    bin: PathBuf,
    profile: Option<intent_acp::ProfileEnv>,
) -> Option<bool> {
    probe_antigravity_auth_in(bin, user_antigravity_app_data_dir().as_deref(), profile).await
}

async fn probe_antigravity_auth_in(
    bin: PathBuf,
    user_app_data_dir: Option<&Path>,
    profile: Option<intent_acp::ProfileEnv>,
) -> Option<bool> {
    antigravity_auth_outcome(
        antigravity_probe_in(bin, user_app_data_dir, profile, true, |value| {
            value
                .get("sessionId")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .map(|_| vec![Value::Bool(true)])
                .unwrap_or_default()
        })
        .await,
    )
}

fn antigravity_auth_outcome(outcome: Result<Vec<Value>, ProbeError>) -> Option<bool> {
    match outcome {
        Ok(rows) if !rows.is_empty() => Some(true),
        Err(ProbeError::Rpc(err)) if parse::is_auth_required_error(err.code, &err.message) => {
            Some(false)
        }
        _ => None,
    }
}

/// The user's default `agy` app-data directory: `~/.gemini/antigravity-cli`.
fn user_antigravity_app_data_dir() -> Option<PathBuf> {
    let non_empty = |key: &str| std::env::var_os(key).filter(|v| !v.is_empty());
    let home = non_empty("HOME").or_else(|| non_empty("USERPROFILE"))?;
    Some(
        PathBuf::from(home)
            .join(intent_providers::antigravity::DEFAULT_GEMINI_DIR)
            .join(intent_providers::antigravity::DEFAULT_APP_DATA_DIR),
    )
}

/// Auth files copied from the user's default `agy` app-data directory into an
/// ephemeral probe `--gemini-dir`. Keeps file-backed headless-Linux logins
/// visible while deliberately excluding conversation history, settings, hooks,
/// plugins, and MCP servers.
const ANTIGRAVITY_AUTH_SEED_FILES: &[&str] = &[
    intent_providers::antigravity::OAUTH_TOKEN_FILE,
    intent_providers::antigravity::ACP_AUTH_STATE_REL_PATH,
];

/// Copy a credential file into a private (`0700`) directory with `0600`
/// permissions from creation (never world-readable, never logged).
fn copy_private_file(src: &Path, dst: &Path) -> std::io::Result<()> {
    if let Some(parent) = dst.parent() {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(parent)?;
    }
    let mut reader = std::fs::File::open(src)?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut writer = options.open(dst)?;
    let _ = std::io::copy(&mut reader, &mut writer)?;
    Ok(())
}

/// Create a fresh ephemeral `--gemini-dir` for one Antigravity probe. Seeds
/// only the file-backed auth files from `user_app_data_dir` into
/// `<tempdir>/antigravity-cli/` so headless Linux (no OS keyring) recognizes
/// standard `agy acp --login` credentials while probe sessions stay out of the
/// user's conversation history and vanish when the returned `TempDir` drops.
fn isolated_antigravity_gemini_dir(
    user_app_data_dir: Option<&Path>,
) -> std::io::Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    builder.prefix("intentd-antigravity-probe-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let dir = builder.tempdir()?;
    if let Some(user_dir) = user_app_data_dir {
        let probe_app_data = dir
            .path()
            .join(intent_providers::antigravity::DEFAULT_APP_DATA_DIR);
        for rel in ANTIGRAVITY_AUTH_SEED_FILES {
            let src = user_dir.join(rel);
            if src.is_file() {
                if let Err(e) = copy_private_file(&src, &probe_app_data.join(rel)) {
                    tracing::warn!(
                        file = *rel,
                        error = %e,
                        "failed to seed antigravity auth file into isolated probe dir"
                    );
                }
            }
        }
    }
    Ok(dir)
}

/// Create a fresh ephemeral `--gemini-dir` for one Antigravity Gemini API key
/// probe, seeding only `antigravity-cli/settings.json` (`modelProvider: "gemini"`)
/// so the probe never reads the user's OAuth files and never writes probe
/// sessions into the profile's persistent directory.
fn isolated_antigravity_api_key_dir() -> std::io::Result<tempfile::TempDir> {
    use std::io::Write as _;
    let dir = isolated_antigravity_gemini_dir(None)?;
    let app_data = dir
        .path()
        .join(intent_providers::antigravity::DEFAULT_APP_DATA_DIR);
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&app_data)?;
    let settings = app_data.join(intent_providers::antigravity::SETTINGS_FILE);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(&settings)?
        .write_all(intent_providers::antigravity::GEMINI_API_SETTINGS_JSON.as_bytes())?;
    Ok(dir)
}

async fn antigravity_probe_in<F>(
    bin: PathBuf,
    user_app_data_dir: Option<&Path>,
    profile: Option<intent_acp::ProfileEnv>,
    session_only: bool,
    extract: F,
) -> Result<Vec<Value>, ProbeError>
where
    F: Fn(&Value) -> Vec<Value>,
{
    let api_key_mode = profile
        .as_ref()
        .is_some_and(intent_acp::ProfileEnv::uses_antigravity_api_key);
    let probe_dir = if api_key_mode {
        isolated_antigravity_api_key_dir()
    } else {
        isolated_antigravity_gemini_dir(user_app_data_dir)
    }
    .map_err(|e| {
        ProbeError::Spawn(format!(
            "failed to create isolated antigravity probe dir: {e}"
        ))
    })?;
    let Some(gemini_dir) = probe_dir.path().to_str() else {
        return Err(ProbeError::Spawn(
            "isolated antigravity probe dir path is not valid UTF-8".to_string(),
        ));
    };
    let args = vec![
        "acp".to_string(),
        "--gemini-dir".to_string(),
        gemini_dir.to_string(),
    ];
    if !session_only {
        crate::agy_cli::ensure_current(&bin)
            .await
            .map_err(ProbeError::Spawn)?;
    }
    let cmd = AcpProbeCommand::binary(bin, args).with_profile(profile.map(std::sync::Arc::new));
    let outcome = if session_only {
        probe::run_acp_session_probe(cmd, extract).await
    } else {
        run_acp_probe(cmd, extract).await
    };
    drop(probe_dir);
    outcome
}

/// claude-code: ACP probe via the pinned npx adapter. Models arrive in the
/// `session/new` result — `configOptions[id="model"].options` on current
/// adapters (≥ 0.60), `models.availableModels` on older ones — or a
/// `session/update` notification. The adapter's `default` pseudo-row is
/// resolved to the real model it stands for (marked `isDefault: true`) and
/// dropped whenever a real row exists; it is kept only as a sole row.
pub(crate) async fn fetch_claude_code_models() -> ProviderModelsFetch {
    fetch_installed_models("claude-code").await
}

/// Resolve the installed runtime once, then use that launch for the catalog.
pub(crate) async fn installed_model_command(
    provider_id: &str,
    profile: Option<std::sync::Arc<intent_acp::ProfileEnv>>,
) -> Result<AcpProbeCommand, CatalogUnavailable> {
    let provider = intent_providers::find_provider(provider_id).ok_or("unknown provider")?;
    let codex = provider_id == "codex";
    let npx = tokio::task::spawn_blocking(move || {
        if codex {
            intent_providers::find_codex_npx()
        } else {
            find_npx()
        }
    })
    .await
    .map_err(|_| "adapter discovery failed")?;
    let cmd = crate::complete_ops::one_shot_launch(provider, None, npx, None)
        .ok_or_else(|| adapter_unavailable(provider_id))?;
    cmd.check_npx_version().await.map_err(|e| e.to_string())?;
    Ok(cmd
        .with_profile(profile)
        .prepare_installed_catalog()
        .await?)
}

async fn fetch_installed_models(provider_id: &str) -> ProviderModelsFetch {
    match installed_model_command(provider_id, None).await {
        Ok(cmd) => fetch_installed_models_at(provider_id, cmd).await,
        Err(err) => ProviderModelsFetch::from_unavailable(provider_id, err),
    }
}

pub(crate) const INSTALLED_SOURCE_CHANGED: &str =
    "installed CLI or authentication/configuration changed during model discovery; refresh again";

pub(crate) async fn fetch_installed_models_at(
    provider_id: &str,
    cmd: AcpProbeCommand,
) -> ProviderModelsFetch {
    let outcome = if provider_id == "codex" {
        run_acp_probe(cmd.clone(), parse::parse_codex_acp_models).await
    } else {
        run_acp_probe(cmd.clone(), |v| parse::parse_acp_models(v, "claude-code")).await
    };
    if !cmd.installed_still_current().await {
        return ProviderModelsFetch::unavailable(provider_id, INSTALLED_SOURCE_CHANGED);
    }
    let auth_renewed = cmd.sync_renewed_codex_auth().await;
    let outcome = if provider_id == "codex" && outcome.is_err() && auth_renewed {
        tracing::info!(
            "Codex renewed auth.json during a failed model probe; retrying once with refreshed auth"
        );
        let Ok(retry_cmd) = cmd.with_refreshed_catalog_fingerprint().await else {
            return ProviderModelsFetch::unavailable(provider_id, INSTALLED_SOURCE_CHANGED);
        };
        let retry = run_acp_probe(retry_cmd.clone(), parse::parse_codex_acp_models).await;
        if !retry_cmd.installed_still_current().await {
            return ProviderModelsFetch::unavailable(provider_id, INSTALLED_SOURCE_CHANGED);
        }
        retry_cmd.sync_renewed_codex_auth().await;
        retry
    } else {
        outcome
    };
    finish(provider_id, outcome)
}

pub(crate) async fn fetch_codex_models() -> ProviderModelsFetch {
    fetch_installed_models("codex").await
}

/// The same pinned launch and policy used by one-shot completions. No native
/// or configured adapter path is accepted by a Codex model probe.
#[cfg(test)]
fn codex_probe_launch(npx: Option<PathBuf>) -> Option<AcpProbeCommand> {
    let provider = intent_providers::find_provider("codex")?;
    crate::complete_ops::one_shot_launch(provider, None, npx, None)
}

/// Attach a freshly created isolated `CODEX_HOME` to an ephemeral codex
/// launch. Shared by the model probe and the one-shot completion runner
/// ([`crate::complete_ops`]): both spawn throwaway codex-acp children that
/// must never load the user's real `~/.codex/config.toml` (and the
/// `mcp_servers` it can register). The returned [`tempfile::TempDir`] must
/// outlive the run; dropping it removes the throwaway home.
#[cfg(test)]
pub(crate) fn with_isolated_codex_home(
    cmd: AcpProbeCommand,
) -> std::io::Result<(AcpProbeCommand, IsolatedCodexHome)> {
    let home = isolated_codex_home(user_codex_dir().as_deref())?;
    let cmd = cmd.env("CODEX_HOME", home.path().as_os_str());
    Ok((cmd, home))
}

/// The user's real codex home: `$CODEX_HOME` when set, else `~/.codex`.
/// Env vars that are set but empty are treated as unset.
#[cfg(test)]
fn user_codex_dir() -> Option<PathBuf> {
    let non_empty = |key: &str| std::env::var_os(key).filter(|v| !v.is_empty());
    if let Some(home) = non_empty("CODEX_HOME") {
        return Some(PathBuf::from(home));
    }
    let home = non_empty("HOME").or_else(|| non_empty("USERPROFILE"))?;
    Some(PathBuf::from(home).join(".codex"))
}

/// Model/effort/provider routing copied into an isolated probe home. Selected
/// profiles and provider transport/auth fields are preserved below; MCP servers,
/// hooks and unrelated user policy are deliberately excluded.
const CODEX_CONFIG_SEED_KEYS: &[&str] = &["model", "model_reasoning_effort", "model_provider"];

const MAX_CODEX_AUTH_BYTES: usize = 1024 * 1024;

/// Serializes daemon-side Codex `auth.json` write-backs across separate
/// [`IsolatedCodexHome`] instances so concurrent model probes / one-shot runs
/// targeting the same user `auth.json` cannot race on compare-and-replace.
static CODEX_AUTH_SYNC_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Snapshot of a regular file's identity and contents used to detect
/// concurrent external edits between seeding and final replacement.
#[derive(Clone, PartialEq, Eq)]
struct AuthFileSnapshot {
    bytes: Vec<u8>,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

/// Isolated temporary `CODEX_HOME` seeded with `auth.json` and minimal routing
/// config. When Codex renews `auth.json` inside this directory,
/// [`Self::sync_renewed_auth`] safely writes it back to the user's real
/// `auth.json` only if the real file is still unchanged from the pre-run copy.
pub(crate) struct IsolatedCodexHome {
    dir: tempfile::TempDir,
    source_auth: Option<PathBuf>,
    original_auth: std::sync::Mutex<Option<AuthFileSnapshot>>,
}

impl IsolatedCodexHome {
    pub(crate) fn path(&self) -> &Path {
        self.dir.path()
    }

    pub(crate) fn sync_renewed_auth(&self) -> bool {
        self.sync_renewed_auth_inner(|| {})
    }

    /// Coordinate read-compare-replace across isolated homes via
    /// [`CODEX_AUTH_SYNC_LOCK`]. Temp-file creation, write, and `sync_data()`
    /// finish *before* the final on-disk snapshot recheck immediately prior to
    /// `persist()`, so external sign-ins (e.g. `codex login`) completing while
    /// staging the replacement are detected and never overwritten.
    fn sync_renewed_auth_inner(&self, before_final_check: impl FnOnce()) -> bool {
        let Some(source_auth) = &self.source_auth else {
            return false;
        };
        let _global_guard = CODEX_AUTH_SYNC_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut original_guard = self
            .original_auth
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(original) = original_guard.as_ref() else {
            return false;
        };
        let temp_auth = self.dir.path().join("auth.json");
        let Some(updated) = read_bounded_regular_file(&temp_auth, MAX_CODEX_AUTH_BYTES) else {
            return false;
        };
        if updated.bytes == original.bytes {
            return false;
        }
        if !matches!(
            serde_json::from_slice::<serde_json::Value>(&updated.bytes),
            Ok(serde_json::Value::Object(ref map)) if !map.is_empty()
        ) {
            tracing::warn!(
                "isolated CODEX_HOME auth.json is not a non-empty JSON object; skipping write-back"
            );
            return false;
        }
        let Some(current_before_stage) =
            read_bounded_regular_file(source_auth, MAX_CODEX_AUTH_BYTES)
        else {
            tracing::debug!(
                "user codex auth.json disappeared or is unreadable; skipping write-back"
            );
            return false;
        };
        if current_before_stage != *original {
            tracing::debug!("user codex auth.json changed during run; skipping write-back");
            return false;
        }
        let Some(parent) = source_auth.parent() else {
            return false;
        };
        let mut tmp = match tempfile::NamedTempFile::new_in(parent) {
            Ok(tmp) => tmp,
            Err(e) => {
                tracing::warn!("failed to create temp file for renewed codex auth.json: {e}");
                return false;
            }
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::symlink_metadata(source_auth)
                .map_or(0o600, |m| m.permissions().mode() & 0o600);
            let mode = if mode == 0 { 0o600 } else { mode };
            if let Err(e) = tmp
                .as_file()
                .set_permissions(std::fs::Permissions::from_mode(mode))
            {
                tracing::warn!("failed to set permissions on renewed codex auth.json: {e}");
                return false;
            }
        }
        if let Err(e) = std::io::Write::write_all(tmp.as_file_mut(), &updated.bytes)
            .and_then(|()| tmp.as_file().sync_data())
        {
            tracing::warn!("failed to write renewed codex auth.json: {e}");
            return false;
        }
        before_final_check();
        // Re-verify the real file *after* temp write + fsync and immediately
        // before atomic rename so an external `codex login` completing during
        // staging is never clobbered.
        let Some(current_before_persist) =
            read_bounded_regular_file(source_auth, MAX_CODEX_AUTH_BYTES)
        else {
            tracing::debug!(
                "user codex auth.json disappeared while staging renewal; skipping write-back"
            );
            return false;
        };
        if current_before_persist != *original {
            tracing::debug!(
                "user codex auth.json changed while staging renewal; skipping write-back"
            );
            return false;
        }
        if let Err(e) = tmp.persist(source_auth) {
            tracing::warn!("failed to persist renewed codex auth.json: {e}");
            return false;
        }
        let persisted =
            read_bounded_regular_file(source_auth, MAX_CODEX_AUTH_BYTES).unwrap_or(updated);
        *original_guard = Some(persisted);
        true
    }
}

fn read_bounded_regular_file(path: &Path, max_bytes: usize) -> Option<AuthFileSnapshot> {
    use std::io::Read;
    let meta = std::fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() {
        return None;
    }
    let file = std::fs::File::open(path).ok()?;
    #[cfg(unix)]
    let (dev, ino) = {
        use std::os::unix::fs::MetadataExt;
        let open_meta = file.metadata().ok()?;
        if open_meta.dev() != meta.dev() || open_meta.ino() != meta.ino() {
            return None;
        }
        (open_meta.dev(), open_meta.ino())
    };
    let mut data = Vec::new();
    file.take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut data)
        .ok()?;
    (data.len() <= max_bytes).then_some(AuthFileSnapshot {
        bytes: data,
        #[cfg(unix)]
        dev,
        #[cfg(unix)]
        ino,
    })
}

fn write_private_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path)?;
    file.write_all(bytes)
}

/// Create a fresh temp dir to serve as a probe's `CODEX_HOME` (codex requires
/// the directory to exist). `auth.json` is copied from `user_codex_dir` so a
/// logged-in codex stays logged in, and a minimal `config.toml` holding only
/// the [`CODEX_CONFIG_SEED_KEYS`] scalars is seeded so the user's configured
/// model shows up in the probe's catalog. The user's full `config.toml` is
/// deliberately NOT copied so user-configured `mcp_servers` never start under
/// the probe.
pub(crate) fn isolated_codex_home(
    user_codex_dir: Option<&Path>,
) -> std::io::Result<IsolatedCodexHome> {
    let dir = tempfile::Builder::new()
        .prefix("intentd-codex-home-")
        .tempdir()?;
    let mut source_auth = None;
    let mut original_auth = None;
    if let Some(user_dir) = user_codex_dir {
        let auth = user_dir.join("auth.json");
        if let Some(snapshot) = read_bounded_regular_file(&auth, MAX_CODEX_AUTH_BYTES) {
            let dest = dir.path().join("auth.json");
            match write_private_file(&dest, &snapshot.bytes) {
                Ok(()) => {
                    source_auth = Some(auth);
                    original_auth = Some(snapshot);
                }
                Err(e) => {
                    tracing::warn!(
                        "failed to seed auth.json into isolated CODEX_HOME (probe will run logged-out): {e}"
                    );
                }
            }
        } else if auth.is_file() {
            if let Err(e) = std::fs::copy(&auth, dir.path().join("auth.json")) {
                tracing::warn!(
                    "failed to seed auth.json into isolated CODEX_HOME (probe will run logged-out): {e}"
                );
            }
        }
        if let Some(seed) = minimal_codex_config_seed(&user_dir.join("config.toml")) {
            if let Err(e) = std::fs::write(dir.path().join("config.toml"), seed) {
                tracing::warn!(
                    "failed to seed minimal config.toml into isolated CODEX_HOME (probe will use adapter presets): {e}"
                );
            }
        }
    }
    Ok(IsolatedCodexHome {
        dir,
        source_auth,
        original_auth: std::sync::Mutex::new(original_auth),
    })
}

/// Seed model routing and credentials without importing executable tools or
/// MCP configuration. User config is read before the isolated home is applied.
pub(crate) fn minimal_codex_config_seed(path: &Path) -> Option<String> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => {
            tracing::warn!("could not read user codex config.toml; seeding nothing: {e}");
            return None;
        }
    };
    let Ok(doc) = text.parse::<toml_edit::DocumentMut>() else {
        tracing::warn!("user codex config.toml is malformed; seeding nothing");
        return None;
    };
    let mut seed = toml_edit::DocumentMut::new();
    for key in CODEX_CONFIG_SEED_KEYS {
        if let Some(value) = doc.get(key).and_then(|item| item.as_str()) {
            seed[key] = toml_edit::value(value);
        }
    }
    if let Some(profile) = doc
        .get("profile")
        .and_then(|v| v.as_str())
        .and_then(|name| doc.get("profiles")?.get(name))
    {
        for key in CODEX_CONFIG_SEED_KEYS {
            if let Some(value) = profile.get(key).and_then(|v| v.as_str()) {
                seed[key] = toml_edit::value(value);
            }
        }
    }
    if let Some(providers) = doc.get("model_providers").and_then(|v| v.as_table_like()) {
        for (name, provider) in providers.iter() {
            for key in [
                "name",
                "base_url",
                "env_key",
                "env_key_instructions",
                "wire_api",
                "http_headers",
                "env_http_headers",
                "requires_openai_auth",
                "request_max_retries",
                "stream_max_retries",
                "stream_idle_timeout_ms",
            ] {
                if let Some(value) = provider.get(key) {
                    seed["model_providers"][name][key] = value.clone();
                }
            }
        }
    }
    if seed.as_table().is_empty() {
        return None;
    }
    Some(seed.to_string())
}

/// pi: ACP probe via the pinned npx adapter. Models may arrive under
/// `models.availableModels`, `availableModels`, `models.available`, or
/// `configOptions[id="model"].options`.
pub(crate) async fn fetch_pi_models() -> ProviderModelsFetch {
    let Some(npx) = find_npx() else {
        return ProviderModelsFetch::unavailable(
            "pi",
            "npx not found; cannot run the pinned pi-acp adapter",
        );
    };
    let cmd = AcpProbeCommand::npx(npx, intent_providers::PI_ACP_NPX_PACKAGE);
    finish(
        "pi",
        run_acp_probe(cmd, |v| parse::parse_acp_models(v, "pi")).await,
    )
}

/// droid: ACP probe via a resolved `droid` binary
/// (`droid exec --output-format acp`). An explicit ACP auth-required error is
/// surfaced as a distinct warning (parity with the FE `droid-acp-probe.ts`).
pub(crate) async fn fetch_droid_models() -> ProviderModelsFetch {
    fetch_droid_models_for(None).await
}

/// [`fetch_droid_models`] under a named profile's overlay (`None` = Default).
async fn fetch_droid_models_for(
    profile: Option<std::sync::Arc<intent_acp::ProfileEnv>>,
) -> ProviderModelsFetch {
    let Some(bin) = find_provider_binary("droid", "droid", None) else {
        return ProviderModelsFetch::unavailable("droid", "droid binary not found");
    };
    let args = vec![
        "exec".to_string(),
        "--output-format".to_string(),
        "acp".to_string(),
    ];
    let cmd = AcpProbeCommand::binary(bin, args).with_profile(profile);
    let outcome = run_acp_probe(cmd, |v| parse::parse_acp_models(v, "droid")).await;
    match outcome {
        Err(ProbeError::Rpc(err)) if parse::is_auth_required_error(err.code, &err.message) => {
            ProviderModelsFetch::auth_required("droid", "authentication required")
        }
        other => finish("droid", other),
    }
}

/// droid auth probe (`host.providerAuthStatus`): the same ACP probe as
/// [`fetch_droid_models`], mapped to auth semantics (parity with the FE
/// `checkDroidReady`) — a non-empty model list ⇒ authenticated, an explicit
/// auth-required error ⇒ not authenticated, anything else (timeout, spawn
/// failure, empty catalog) ⇒ unknown. `bin` is the caller-resolved `droid`
/// binary (the caller's install gate).
pub(crate) async fn probe_droid_auth(
    bin: PathBuf,
    profile: Option<std::sync::Arc<intent_acp::ProfileEnv>>,
) -> Option<bool> {
    let args = vec![
        "exec".to_string(),
        "--output-format".to_string(),
        "acp".to_string(),
    ];
    let cmd = AcpProbeCommand::binary(bin, args).with_profile(profile);
    let outcome = run_acp_probe(cmd, |v| parse::parse_acp_models(v, "droid")).await;
    match outcome {
        Ok(models) if !models.is_empty() => Some(true),
        Err(ProbeError::Rpc(err)) if parse::is_auth_required_error(err.code, &err.message) => {
            Some(false)
        }
        Ok(_) | Err(_) => None,
    }
}

/// pi auth probe (`host.providerAuthStatus`): the same pinned-adapter ACP
/// probe as [`fetch_pi_models`], mapped to auth semantics — a non-empty
/// model list ⇒ authenticated; an empty list or an explicit auth-required
/// error ⇒ not authenticated (pi's adapter serves only credentialed models);
/// spawn failure / timeout / transport error ⇒ unknown. The caller gates on
/// the `pi` CLI being installed; the probe itself runs the pinned npx
/// adapter.
pub(crate) async fn probe_pi_auth() -> Option<bool> {
    let npx = find_npx()?;
    let cmd = AcpProbeCommand::npx(npx, intent_providers::PI_ACP_NPX_PACKAGE);
    let outcome = run_acp_probe(cmd, |v| parse::parse_acp_models(v, "pi")).await;
    match outcome {
        Ok(models) if !models.is_empty() => Some(true),
        Ok(_) | Err(ProbeError::Empty) => Some(false),
        Err(ProbeError::Rpc(err)) if parse::is_auth_required_error(err.code, &err.message) => {
            Some(false)
        }
        Err(_) => None,
    }
}

/// claude-code auth fallback probe (`host.providerAuthStatus`): the same
/// ACP probe as [`fetch_claude_code_models`], mapped to auth semantics by
/// [`claude_code_acp_auth_verdict`]. Consulted only when the cheap
/// `claude auth status` CLI probe is inconclusive; an explicit `loggedIn`
/// boolean skips this fallback, including a reported logout. The fallback
/// can only demote to `Some(false)` (explicit auth-required error) or stay
/// unknown — it can never confirm `Some(true)`, because the adapter serves
/// its model catalog without credentials (see
/// [`claude_code_acp_auth_verdict`]). The caller gates on the `claude` CLI
/// being installed. The probe runs the pinned adapter with that canonical CLI,
/// matching session launches. The legacy `adapter_override` argument is ignored;
/// it cannot replace the reviewed package or satisfy the installed-CLI gate.
pub(crate) async fn probe_claude_code_auth(
    adapter_override: Option<PathBuf>,
    profile: Option<std::sync::Arc<intent_acp::ProfileEnv>>,
) -> Option<bool> {
    let provider = intent_providers::find_provider("claude-code")?;
    let _ = intent_providers::discover::resolve_npx_only_override(
        provider,
        adapter_override.as_deref().and_then(Path::to_str),
    );
    let cmd = installed_model_command("claude-code", profile).await.ok()?;
    let outcome = run_acp_probe(cmd, |v| parse::parse_acp_models(v, "claude-code")).await;
    claude_code_acp_auth_verdict(outcome)
}

/// Map a claude-code ACP probe outcome to the auth tri-state (the pure seam
/// unit tests drive without spawning the adapter). Only the adapter's
/// explicit auth-required RPC error (`-32000 Authentication required` —
/// intent-hq/intent#3178) is conclusive, demoting to `Some(false)`.
/// Everything else — INCLUDING a non-empty model list — stays unknown:
/// claude-agent-acp serves its model catalog uncredentialed (verified
/// empirically against v0.66.0 with a scratch HOME — `initialize` and
/// `session/new` succeed and return the full catalog in config options
/// while logged out, with `authMethods` empty either way; the auth error
/// only fires at `session/prompt` time, which a probe cannot afford to
/// send), so a served catalog proves the adapter spawned, not that the
/// user is logged in. Unlike pi — whose adapter serves only credentialed
/// models, so a non-empty list confirms `Some(true)` and an empty list
/// demotes to `Some(false)` — neither claude-code list shape is
/// conclusive. On the current pin the demotion arm is expected to be a
/// no-op signal-wise (the auth error never fires during the probe's
/// initialize + session/new handshake); it is kept as a hedge for other
/// adapter versions and credential-failure shapes.
fn claude_code_acp_auth_verdict(outcome: Result<Vec<Value>, ProbeError>) -> Option<bool> {
    match outcome {
        Err(ProbeError::Rpc(err)) if parse::is_auth_required_error(err.code, &err.message) => {
            Some(false)
        }
        _ => None,
    }
}

/// opencode: run `opencode models` (the installed CLI, else the pinned npm
/// package through npx, [`crate::provider_cli_launch`]) and parse one
/// `provider/model` per line.
pub(crate) async fn fetch_opencode_models() -> ProviderModelsFetch {
    let Some(cli) = crate::provider_cli_launch::ProviderCli::resolve("opencode", None) else {
        return ProviderModelsFetch::unavailable("opencode", "opencode binary not found");
    };
    cli.remove_unfinished_install(
        "opencode",
        crate::provider_cli_launch::UNFINISHED_INSTALL_GRACE,
    )
    .await;
    let timeout = cli.timeout(OPENCODE_CLI_TIMEOUT);
    match run_opencode_models_cli(cli.command(&["models"]), timeout).await {
        Ok(stdout) => {
            let models = parse::parse_opencode_models(&stdout);
            if models.is_empty() {
                ProviderModelsFetch::unavailable("opencode", "no models reported")
            } else {
                ProviderModelsFetch::ok(models)
            }
        }
        Err(reason) => ProviderModelsFetch::unavailable("opencode", reason),
    }
}

/// Run an `opencode models` command with a hard timeout, returning stdout on
/// exit 0. On timeout the `output()` future is dropped, and `kill_on_drop`
/// reaps the child so a wedged CLI does not leak past the failed probe.
async fn run_opencode_models_cli(
    mut cmd: tokio::process::Command,
    timeout: Duration,
) -> Result<String, String> {
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let fut = cmd.output();
    let output = match tokio::time::timeout(timeout, fut).await {
        Ok(Ok(output)) => output,
        Ok(Err(e)) => return Err(format!("failed to run opencode models: {e}")),
        Err(_) => return Err("opencode models timed out".to_string()),
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!(
            "opencode models exited with {}: {}",
            output.status,
            stderr_tail(&stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// The last ~200 chars of a trimmed stderr, for warning attribution. Walks
/// backwards from the end so the cost is bounded by the tail length, not the
/// full stderr size.
fn stderr_tail(stderr: &str) -> String {
    let trimmed = stderr.trim();
    let start = trimmed.char_indices().rev().nth(199).map_or(0, |(i, _)| i);
    trimmed[start..].to_string()
}

/// grok: native CLI — run `grok models` and parse stdout via
/// [`intent_providers::parse_grok_models_command_output`] (auth markers, then
/// a JSON payload, then text rows — parity with the FE grok probe).
pub(crate) async fn fetch_grok_models() -> ProviderModelsFetch {
    fetch_grok_models_for(None).await
}

/// [`fetch_grok_models`] under a named profile's launch overlay (its own
/// Grok home for an API key profile); `None` = Default.
async fn fetch_grok_models_for(overlay: Option<intent_acp::ProfileEnv>) -> ProviderModelsFetch {
    let Some(cli) = crate::provider_cli_launch::ProviderCli::resolve("grok", None) else {
        return ProviderModelsFetch::unavailable("grok", "grok binary not found");
    };
    cli.remove_unfinished_install("grok", crate::provider_cli_launch::UNFINISHED_INSTALL_GRACE)
        .await;
    let timeout = cli.timeout(GROK_CLI_TIMEOUT);
    let mut command = cli.command(&["models"]);
    if let Some(overlay) = &overlay {
        overlay.apply_to_command(&mut command);
    }
    match run_grok_models_cli(command, timeout).await {
        Ok(output) => grok_fetch_outcome(
            &String::from_utf8_lossy(&output.stdout),
            output.status,
            &String::from_utf8_lossy(&output.stderr),
        ),
        Err(reason) => ProviderModelsFetch::unavailable("grok", reason),
    }
}

/// The `cursor-agent` a launch would exec, honouring `providers.paths.cursor`.
pub(crate) fn cursor_binary(explicit_path: Option<&str>) -> Option<PathBuf> {
    find_provider_binary(
        "cursor",
        intent_providers::cursor::CURSOR_COMMAND,
        explicit_path,
    )
}

/// cursor: session-free ACP probe — `cursor-agent acp`, `initialize`, then
/// `cursor/list_available_models` (no `session/new`, so no chat lands in the
/// user's Cursor history). Signed out, the extension answers the
/// auth-required error. Auth itself stays on `cursor-agent models`
/// (`provider_auth`).
pub(crate) async fn fetch_cursor_models_at(binary: Option<PathBuf>) -> ProviderModelsFetch {
    fetch_cursor_models_for(binary, None).await
}

/// [`fetch_cursor_models_at`] under a named profile's overlay (`None` =
/// Default).
async fn fetch_cursor_models_for(
    binary: Option<PathBuf>,
    profile: Option<std::sync::Arc<intent_acp::ProfileEnv>>,
) -> ProviderModelsFetch {
    let Some(bin) = binary else {
        return ProviderModelsFetch::unavailable("cursor", "cursor-agent binary not found");
    };
    let mut cmd = AcpProbeCommand::binary(bin, vec!["acp".to_string()]).with_profile(profile);
    for (key, value) in intent_providers::cursor::CURSOR_PLAIN_OUTPUT_ENV {
        cmd = cmd.env(*key, *value);
    }
    let outcome = probe::run_acp_method_probe(
        cmd,
        CURSOR_LIST_MODELS_METHOD,
        parse::parse_cursor_available_models,
    )
    .await;
    cursor_fetch_outcome(outcome)
}

/// Cursor's session-free model listing extension method.
const CURSOR_LIST_MODELS_METHOD: &str = "cursor/list_available_models";

/// Map the Cursor probe onto the fetch contract (pure seam).
fn cursor_fetch_outcome(outcome: Result<Vec<Value>, ProbeError>) -> ProviderModelsFetch {
    match outcome {
        Err(ProbeError::Rpc(err)) if parse::is_auth_required_error(err.code, &err.message) => {
            ProviderModelsFetch::auth_required("cursor", "authentication required")
        }
        other => finish("cursor", other),
    }
}

/// Map one `grok models` run onto the fetch contract (the pure seam unit
/// tests drive without a real CLI). The exit code is never trusted for auth —
/// the CLI exits 0 in both auth states — so stdout is parsed regardless: an
/// explicit logged-out marker degrades to "authentication required", parsed
/// rows win otherwise, and only a run that produced neither is attributed to
/// its exit state (status + stderr tail, matching the opencode warning).
fn grok_fetch_outcome(
    stdout: &str,
    status: std::process::ExitStatus,
    stderr: &str,
) -> ProviderModelsFetch {
    let parsed = intent_providers::parse_grok_models_command_output(stdout);
    if parsed.authenticated == Some(false) {
        return ProviderModelsFetch::auth_required("grok", "authentication required");
    }
    let rows = parse::grok_wire_rows(&parsed.models);
    if !rows.is_empty() {
        ProviderModelsFetch::ok(rows)
    } else if status.success() {
        ProviderModelsFetch::unavailable("grok", "no models reported")
    } else {
        ProviderModelsFetch::unavailable(
            "grok",
            format!("grok models exited with {status}: {}", stderr_tail(stderr)),
        )
    }
}

/// Run `grok models` with a hard timeout, returning the raw output (stdout is
/// parsed by the caller — the exit code alone is never a failure signal). On
/// timeout the `output()` future is dropped and `kill_on_drop` reaps the
/// child. The timeout is injectable for tests; production passes
/// [`GROK_CLI_TIMEOUT`]. The child runs with the enhanced PATH (binary's
/// parent dir prepended, matching the opencode CLI and ACP probe spawns).
async fn run_grok_models_cli(
    mut cmd: tokio::process::Command,
    timeout: Duration,
) -> Result<std::process::Output, String> {
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    match tokio::time::timeout(timeout, cmd.output()).await {
        Ok(Ok(output)) => Ok(output),
        Ok(Err(e)) => Err(format!("failed to run grok models: {e}")),
        Err(_) => Err("grok models timed out".to_string()),
    }
}

/// unsloth: fetch the Hugging Face `unsloth` org's GGUF repos and build one
/// wire row per repo, filtered to repos estimated to fit within ~70% of
/// total system RAM. On a platform where RAM detection is unsupported
/// ([`crate::agent_manager::total_memory_bytes`] returns `None`), the fit
/// filter is skipped and every repo is returned — never mis-filtered.
pub(crate) async fn fetch_unsloth_models() -> ProviderModelsFetch {
    let body = match fetch_unsloth_hf_catalog(UNSLOTH_HF_TIMEOUT).await {
        Ok(body) => body,
        Err(reason) => return ProviderModelsFetch::unavailable("unsloth", reason),
    };
    unsloth_fetch_outcome(&body, crate::agent_manager::total_memory_bytes())
}

/// GET [`UNSLOTH_HF_API_URL`] with a hard timeout, returning the JSON
/// response body. The request asks for gzip, which shrinks the catalog about
/// 4x; this crate's reqwest build has no automatic decompression (enabling
/// it would apply to every client in the workspace), so
/// [`decode_hf_body`] inflates it. Not unit-tested against the network; see
/// [`decode_hf_body`] and [`unsloth_fetch_outcome`] for the pure logic.
async fn fetch_unsloth_hf_catalog(timeout: Duration) -> Result<String, String> {
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|e| format!("failed to build http client: {e}"))?;
    let mut resp = client
        .get(UNSLOTH_HF_API_URL)
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::ACCEPT_ENCODING, "gzip")
        .send()
        .await
        .map_err(|e| format!("huggingface request failed: {e}"))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("huggingface returned {status}"));
    }
    let encoding = resp
        .headers()
        .get(reqwest::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let mut body = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| format!("failed to read huggingface response: {e}"))?
    {
        if body.len() + chunk.len() > UNSLOTH_HF_MAX_BODY_BYTES {
            return Err(format!(
                "huggingface response exceeds {UNSLOTH_HF_MAX_BODY_BYTES} bytes"
            ));
        }
        body.extend_from_slice(&chunk);
    }
    decode_hf_body(encoding.as_deref(), &body, UNSLOTH_HF_MAX_BODY_BYTES)
}

/// Decode a Hugging Face response body by its `Content-Encoding`: gzip (or
/// its `x-gzip` alias, every member) is inflated, an absent or `identity` encoding passes through, and any other
/// encoding (never requested) is an error. The decoded body may not exceed
/// `max_bytes`, so a small compressed body cannot expand without bound.
fn decode_hf_body(
    content_encoding: Option<&str>,
    body: &[u8],
    max_bytes: usize,
) -> Result<String, String> {
    use std::io::Read as _;
    let decoded = match content_encoding.map(str::trim) {
        None | Some("") => body.to_vec(),
        Some(enc) if enc.eq_ignore_ascii_case("identity") => body.to_vec(),
        Some(enc) if enc.eq_ignore_ascii_case("gzip") || enc.eq_ignore_ascii_case("x-gzip") => {
            let mut out = Vec::new();
            flate2::read::MultiGzDecoder::new(body)
                .take(
                    u64::try_from(max_bytes)
                        .unwrap_or(u64::MAX)
                        .saturating_add(1),
                )
                .read_to_end(&mut out)
                .map_err(|e| format!("failed to decompress huggingface response: {e}"))?;
            out
        }
        Some(other) => {
            return Err(format!(
                "huggingface returned unsupported content-encoding {other}"
            ))
        }
    };
    if decoded.len() > max_bytes {
        return Err(format!("huggingface response exceeds {max_bytes} bytes"));
    }
    Ok(String::from_utf8_lossy(&decoded).into_owned())
}

/// Map one fetched HF catalog response onto the fetch contract (the pure
/// seam unit tests drive with a recorded fixture, no network). A response
/// that parses to zero repos, or whose fit filter hides every repo, degrades
/// to "no models reported" rather than an empty success — matching the
/// opencode/grok "no models reported" convention so an empty catalog is
/// never silently cached as valid.
fn unsloth_fetch_outcome(body: &str, total_ram_bytes: Option<u64>) -> ProviderModelsFetch {
    let repos = parse::parse_hf_unsloth_response(body);
    if repos.is_empty() {
        return ProviderModelsFetch::unavailable("unsloth", "no models reported");
    }
    let (rows, hidden) = parse::build_unsloth_rows(&repos, total_ram_bytes);
    if rows.is_empty() {
        return ProviderModelsFetch::unavailable(
            "unsloth",
            format!(
                "no models reported (all {hidden} repos too large for available memory or of unknown size)"
            ),
        );
    }
    if hidden > 0 {
        ProviderModelsFetch {
            models: Some(rows),
            warning: Some(format!(
                "unsloth: {hidden} repo(s) hidden (estimated to exceed available memory, or size unknown)"
            )),
            warning_kind: None,
        }
    } else {
        ProviderModelsFetch::ok(rows)
    }
}

#[cfg(test)]
mod tests;
