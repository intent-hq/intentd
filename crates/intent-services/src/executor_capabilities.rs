//! The provider half of this machine's executor capabilities report: which
//! providers a remote agent could launch here, their models and their
//! default account's sign-in, from the same launch resolution, `models.list`
//! catalog and sign-in probes local agents use.

use std::collections::HashMap;
use std::time::Instant;

use intent_core::node_link::{ProviderCapability, ProviderStatus};
use intent_core::Error;
use serde_json::Value;

use crate::agent_manager::{resolve_provider_launch, ProviderLaunchSpec};
use crate::provider_auth::DefaultSignIn;
use crate::Services;

/// A provider's status from its launch resolution alone: `cli-missing`
/// when nothing would launch it, `prerequisite-missing` when its runtime
/// (npx) is missing, else `unknown` until a sign-in probe or a launch says
/// more.
pub(crate) fn launch_status(resolved: &crate::Result<ProviderLaunchSpec>) -> ProviderStatus {
    match resolved {
        Ok(spec)
            if spec.provider_binary.is_none()
                && spec.npx_fallback_binary.is_none()
                && spec.provider.id != "mock" =>
        {
            ProviderStatus::CliMissing
        }
        Ok(_) => ProviderStatus::Unknown,
        Err(Error::InvalidInput(_)) => ProviderStatus::PrerequisiteMissing,
        Err(_) => ProviderStatus::CliMissing,
    }
}

/// A launchable provider's reported status: its default account's sign-in,
/// except that a launch without a profile that failed to authenticate at
/// `auth_failed_at` reports `auth-failed` until a conclusive probe observed
/// after it. A provider that cannot launch keeps its launch status.
pub(crate) fn provider_status(
    launch: ProviderStatus,
    sign_in: DefaultSignIn,
    auth_failed_at: Option<Instant>,
) -> ProviderStatus {
    if launch != ProviderStatus::Unknown {
        return launch;
    }
    let current = match (auth_failed_at, sign_in.probed_at) {
        (None, _) => true,
        (Some(failed), Some(probed)) => probed > failed,
        (Some(_), None) => false,
    };
    match sign_in.signed_in {
        Some(true) if current => ProviderStatus::SignedIn,
        Some(false) if current => ProviderStatus::SignedOut,
        _ if auth_failed_at.is_some() => ProviderStatus::AuthFailed,
        _ => ProviderStatus::Unknown,
    }
}

/// The display names of a `models.list` response by model id, leaving out
/// a model whose name is empty or just its id.
pub(crate) fn model_labels(response: &Value) -> std::collections::BTreeMap<String, String> {
    response
        .get("models")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|model| {
            let id = ["id", "modelId", "value"]
                .iter()
                .find_map(|key| model.get(*key).and_then(Value::as_str))?;
            let name = model.get("name").and_then(Value::as_str)?.trim();
            (!name.is_empty() && name != id).then(|| (id.to_owned(), name.to_owned()))
        })
        .collect()
}

/// The model ids of a `models.list` response.
pub(crate) fn model_ids(response: &Value) -> Vec<String> {
    response
        .get("models")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|model| {
            ["id", "modelId", "value"]
                .iter()
                .find_map(|key| model.get(*key).and_then(Value::as_str))
                .map(str::to_owned)
        })
        .collect()
}

/// The supported reasoning effort levels of a `models.list` response by model
/// id, keeping trimmed non-empty unique values in order and leaving out models
/// with no levels.
pub(crate) fn model_effort_levels(
    response: &Value,
) -> std::collections::BTreeMap<String, Vec<String>> {
    response
        .get("models")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|model| {
            let id = ["id", "modelId", "value"]
                .iter()
                .find_map(|key| model.get(*key).and_then(Value::as_str))?;
            let raw = model.get("effortLevels").and_then(Value::as_array)?;
            let mut levels = Vec::new();
            for item in raw {
                if let Some(level) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    if !levels.iter().any(|existing: &String| existing == level) {
                        levels.push(level.to_owned());
                    }
                }
            }
            (!levels.is_empty()).then(|| (id.to_owned(), levels))
        })
        .collect()
}

pub(crate) struct ReportedModels {
    pub(crate) models: Vec<String>,
    pub(crate) labels: std::collections::BTreeMap<String, String>,
    pub(crate) effort_levels: std::collections::BTreeMap<String, Vec<String>>,
    pub(crate) stale: bool,
}

impl ReportedModels {
    fn empty(stale: bool) -> Self {
        Self {
            models: Vec::new(),
            labels: std::collections::BTreeMap::new(),
            effort_levels: std::collections::BTreeMap::new(),
            stale,
        }
    }
}

/// The models, labels, effort levels and `modelsStale` a report sends from a
/// `models.list` response. An empty list from a listing that timed out
/// (`warningKind: "timeout"`) is not final: it is sent stale, so the backend
/// shows the provider as not listed yet instead of dropping it, and the
/// background refresh lists it again. Every other failure is final until it
/// changes.
pub(crate) fn reported_models(response: &Value) -> ReportedModels {
    let models = model_ids(response);
    let timed_out = models.is_empty()
        && response.get("warningKind").and_then(Value::as_str)
            == Some(crate::model_catalog::ModelWarningKind::Timeout.as_wire());
    let stale = timed_out || response.get("stale").and_then(Value::as_bool) == Some(true);
    ReportedModels {
        models,
        labels: model_labels(response),
        effort_levels: model_effort_levels(response),
        stale,
    }
}

impl Services {
    /// Every enabled provider this build knows with its status from launch
    /// resolution alone: no sign-in probe and no model listing, so it is
    /// cheap. Models are empty and marked stale until a full report
    /// ([`Self::executor_provider_capabilities`]) replaces it.
    #[must_use]
    pub fn executor_provider_launch_statuses(&self) -> Vec<ProviderCapability> {
        if !self.may_spawn_provider_locally() {
            // An orchestrator runs no agent for anyone.
            return Vec::new();
        }
        let settings = self.effective_settings();
        intent_providers::ACP_PROVIDERS
            .iter()
            .filter(|provider| {
                !crate::agent_ops::provider_is_disabled(
                    provider.id,
                    crate::provider_enablement::ProviderEnablement::of(&settings),
                )
            })
            .map(|provider| ProviderCapability {
                id: provider.id.to_owned(),
                visible: intent_providers::gated_reason_with_env(provider, &|var| {
                    std::env::var_os(var).is_some()
                })
                .is_none(),
                status: launch_status(&resolve_provider_launch(provider.id, &settings)),
                models: Vec::new(),
                model_labels: std::collections::BTreeMap::new(),
                model_effort_levels: std::collections::BTreeMap::new(),
                models_stale: true,
            })
            .collect()
    }

    /// The providers this build knows that this machine's own settings turn
    /// off, in registry order: the `disabledProviders` of its capabilities
    /// report.
    #[must_use]
    pub fn executor_disabled_providers(&self) -> Vec<String> {
        crate::provider_enablement::ProviderEnablement::of(&self.effective_settings())
            .disabled_provider_ids()
    }

    /// Every enabled provider this build knows, with its status and (for a
    /// launchable one) its models from `models.list`. A launchable
    /// provider's status is its default account's cached sign-in probe, or
    /// `auth-failed` when `auth_failures` holds a launch without a profile
    /// that failed to authenticate since (see [`provider_status`]). Model
    /// discovery and sign-in probes may run provider CLIs, so callers cache
    /// the result.
    pub async fn executor_provider_capabilities(
        &self,
        auth_failures: &HashMap<String, Instant>,
    ) -> Vec<ProviderCapability> {
        if !self.may_spawn_provider_locally() {
            return Vec::new();
        }
        let settings = self.effective_settings();
        let mut launchable = Vec::new();
        for provider in intent_providers::ACP_PROVIDERS {
            if crate::agent_ops::provider_is_disabled(
                provider.id,
                crate::provider_enablement::ProviderEnablement::of(&settings),
            ) {
                continue;
            }
            let status = launch_status(&resolve_provider_launch(provider.id, &settings));
            launchable.push((provider, status));
        }
        // Sign-in probes and model listings run in parallel across providers
        // and abort with this future, so slow or npx-fallback providers do not
        // stack sequentially inside a single report refresh.
        // request-scope: allow — joined in place; per-provider sign-in and model discovery probes
        let mut probes = tokio::task::JoinSet::new();
        for (index, (provider, status)) in launchable.iter().enumerate() {
            if *status == ProviderStatus::Unknown {
                let id = provider.id;
                let override_path = settings.providers.paths.get(id).cloned();
                let svc = self.clone();
                probes.spawn(async move {
                    let sign_in = crate::provider_auth::default_sign_in(id, override_path).await;
                    let models = match svc.models_list_op(Some(id.to_owned()), false).await {
                        Ok(response) => reported_models(&response),
                        Err(_) => ReportedModels::empty(true),
                    };
                    (index, sign_in, models)
                });
            }
        }
        let mut sign_ins = vec![DefaultSignIn::default(); launchable.len()];
        let mut discovered: Vec<_> = launchable
            .iter()
            .map(|(_, launch)| ReportedModels::empty(*launch == ProviderStatus::Unknown))
            .collect();
        while let Some(joined) = probes.join_next().await {
            if let Ok((index, sign_in, models)) = joined {
                sign_ins[index] = sign_in;
                discovered[index] = models;
            }
        }
        let mut providers = Vec::new();
        for (((provider, launch), sign_in), reported) in
            launchable.into_iter().zip(sign_ins).zip(discovered)
        {
            let visible = intent_providers::gated_reason_with_env(provider, &|var| {
                std::env::var_os(var).is_some()
            })
            .is_none();
            let status = provider_status(launch, sign_in, auth_failures.get(provider.id).copied());
            providers.push(ProviderCapability {
                id: provider.id.to_owned(),
                visible,
                status,
                models: reported.models,
                model_labels: reported.labels,
                model_effort_levels: reported.effort_levels,
                models_stale: reported.stale,
            });
        }
        providers
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;

    use super::*;

    fn spec(binary: bool, npx: bool) -> ProviderLaunchSpec {
        ProviderLaunchSpec {
            provider: *intent_providers::find_provider("opencode").unwrap(),
            provider_binary: binary.then(|| "/bin/opencode".into()),
            npx_fallback_binary: npx.then(|| "/bin/npx".into()),
            npx_fallback_package: npx.then_some("pkg"),
            extra_env: BTreeMap::new(),
        }
    }

    #[test]
    fn only_a_timed_out_model_listing_is_reported_as_not_ready() {
        let failed = |kind: Option<&str>| {
            let mut response = json!({
                "providerId": "claude-code",
                "models": [],
                "source": "static",
                "warning": "claude-code: model probe timed out",
            });
            if let Some(kind) = kind {
                response["warningKind"] = json!(kind);
            }
            response
        };
        let reported = reported_models(&failed(Some("timeout")));
        assert!(reported.models.is_empty());
        assert!(reported.stale, "a timed-out listing is not final");

        // Failures a retry does not fix stay final: an empty catalog, an auth
        // error, a missing CLI, or a missing runtime.
        for kind in [
            None,
            Some("cli-missing"),
            Some("prerequisite-missing"),
            Some("auth-required"),
        ] {
            assert!(!reported_models(&failed(kind)).stale, "{kind:?}");
        }

        let listed =
            json!({ "models": [{ "id": "opus", "name": "Opus" }], "source": "claude-code" });
        let reported = reported_models(&listed);
        assert_eq!(reported.models, ["opus"]);
        assert_eq!(reported.labels["opus"], "Opus");
        assert!(reported.effort_levels.is_empty());
        assert!(!reported.stale);

        let cached =
            json!({ "models": [{ "id": "opus" }], "source": "claude-code", "stale": true });
        assert!(reported_models(&cached).stale);
    }

    #[test]
    fn model_labels_keep_only_real_names() {
        let response = json!({ "models": [
            { "id": "opus[1m]", "name": "Opus (1M context)" },
            { "modelId": "plain", "name": "plain" },
            { "id": "blank", "name": "  " },
            { "id": "nameless" },
        ]});
        let labels = model_labels(&response);
        assert_eq!(labels.len(), 1);
        assert_eq!(labels["opus[1m]"], "Opus (1M context)");
        assert_eq!(model_ids(&response).len(), 4);
    }

    #[test]
    fn model_effort_levels_keep_only_nonempty_trimmed_unique_levels() {
        let response = json!({ "models": [
            { "id": "gemini-4-neon", "name": "Gemini 4 Neon", "effortLevels": ["low", " medium ", "high", "low", "", "  ", 42] },
            { "modelId": "opus", "effortLevels": ["medium", "high", "max"] },
            { "id": "empty", "effortLevels": [] },
            { "id": "blanks", "effortLevels": [" ", ""] },
            { "id": "none" },
        ]});
        let levels = model_effort_levels(&response);
        assert_eq!(levels.len(), 2);
        assert_eq!(levels["gemini-4-neon"], vec!["low", "medium", "high"]);
        assert_eq!(levels["opus"], vec!["medium", "high", "max"]);
        let reported = reported_models(&response);
        assert_eq!(reported.effort_levels, levels);
    }

    #[test]
    fn launch_status_follows_what_a_launch_would_spawn() {
        assert_eq!(
            launch_status(&Ok(spec(true, false))),
            ProviderStatus::Unknown
        );
        assert_eq!(
            launch_status(&Ok(spec(false, true))),
            ProviderStatus::Unknown
        );
        assert_eq!(
            launch_status(&Ok(spec(false, false))),
            ProviderStatus::CliMissing
        );
        assert_eq!(
            launch_status(&Err(Error::InvalidInput("npx not found".into()))),
            ProviderStatus::PrerequisiteMissing
        );
        assert_eq!(
            launch_status(&Err(Error::NotFound("provider".into()))),
            ProviderStatus::CliMissing
        );
    }

    fn probed(signed_in: Option<bool>, at: Instant) -> DefaultSignIn {
        DefaultSignIn {
            signed_in,
            probed_at: Some(at),
        }
    }

    #[test]
    fn provider_status_reports_the_default_accounts_sign_in() {
        let now = Instant::now();
        for (sign_in, expected) in [
            (probed(Some(true), now), ProviderStatus::SignedIn),
            (probed(Some(false), now), ProviderStatus::SignedOut),
            (probed(None, now), ProviderStatus::Unknown),
            (DefaultSignIn::default(), ProviderStatus::Unknown),
        ] {
            assert_eq!(
                provider_status(ProviderStatus::Unknown, sign_in, None),
                expected,
                "{sign_in:?}"
            );
        }
    }

    /// A launch auth failure wins until a conclusive probe observed after
    /// it; an older probe, an inconclusive one or an uncached one keeps it.
    #[test]
    fn a_launch_auth_failure_holds_until_a_newer_conclusive_probe() {
        let before = Instant::now();
        let failed = before + std::time::Duration::from_secs(1);
        let after = failed + std::time::Duration::from_secs(1);
        for (sign_in, expected) in [
            (probed(Some(true), before), ProviderStatus::AuthFailed),
            (probed(Some(false), before), ProviderStatus::AuthFailed),
            (probed(Some(true), failed), ProviderStatus::AuthFailed),
            (probed(None, after), ProviderStatus::AuthFailed),
            (
                DefaultSignIn {
                    signed_in: Some(true),
                    probed_at: None,
                },
                ProviderStatus::AuthFailed,
            ),
            (DefaultSignIn::default(), ProviderStatus::AuthFailed),
            (probed(Some(true), after), ProviderStatus::SignedIn),
            (probed(Some(false), after), ProviderStatus::SignedOut),
        ] {
            assert_eq!(
                provider_status(ProviderStatus::Unknown, sign_in, Some(failed)),
                expected,
                "{sign_in:?}"
            );
        }
    }

    /// The cheap provider list names every enabled provider with its launch
    /// status only: no models yet, marked stale.
    #[tokio::test]
    async fn launch_statuses_list_every_enabled_provider_without_models() {
        let dir = crate::test_support::test_tempdir("launch-statuses");
        let store = intent_store::Store::open(&dir.path().join("state.db"))
            .await
            .unwrap();
        let svc = Services::new(store);
        let providers = svc.executor_provider_launch_statuses();
        assert!(
            providers.iter().any(|p| p.id == "claude-code"),
            "{providers:?}"
        );
        for provider in &providers {
            assert!(provider.models.is_empty(), "{provider:?}");
            assert!(provider.models_stale, "{provider:?}");
            assert!(
                !matches!(
                    provider.status,
                    ProviderStatus::SignedIn
                        | ProviderStatus::SignedOut
                        | ProviderStatus::AuthFailed
                ),
                "no sign-in is probed: {provider:?}"
            );
        }
    }

    /// A provider disabled in this machine's own `providers.enabled` is left
    /// out of its report, so a backend never offers it here.
    #[tokio::test]
    async fn launch_statuses_leave_out_a_provider_disabled_on_this_machine() {
        let dir = crate::test_support::test_tempdir("launch-statuses-disabled");
        let store = intent_store::Store::open(&dir.path().join("state.db"))
            .await
            .unwrap();
        let settings = std::sync::Arc::new(
            crate::SettingsRegistry::load(dir.path().join("config.toml")).unwrap(),
        );
        settings
            .apply(&[(
                "providers.enabled".into(),
                json!({ "codex": false, "claude-code": true }),
            )])
            .unwrap();
        let svc = Services::new(store).with_settings_registry(settings);
        let ids: Vec<_> = svc
            .executor_provider_launch_statuses()
            .into_iter()
            .map(|p| p.id)
            .collect();
        assert!(!ids.iter().any(|id| id == "codex"), "{ids:?}");
        assert!(ids.iter().any(|id| id == "claude-code"), "{ids:?}");
    }

    /// The providers this machine's own settings turn off are named, in
    /// registry order, so a backend can report them as `disabled` rather than
    /// not installed (PROTOCOL §5.12): none without a saved map; with one,
    /// explicit `false` entries and unset providers other than the default.
    #[tokio::test]
    async fn disabled_providers_name_those_switched_off_and_follow_the_setting() {
        let dir = crate::test_support::test_tempdir("disabled-providers");
        let store = intent_store::Store::open(&dir.path().join("state.db"))
            .await
            .unwrap();
        let settings = std::sync::Arc::new(
            crate::SettingsRegistry::load(dir.path().join("config.toml")).unwrap(),
        );
        let svc = Services::new(store).with_settings_registry(settings.clone());
        assert!(
            svc.executor_disabled_providers().is_empty(),
            "every provider is enabled without a saved map"
        );

        settings
            .apply(&[
                ("model.defaultProvider".into(), json!("claude-code")),
                ("providers.enabled".into(), json!({ "codex": false })),
            ])
            .unwrap();
        let disabled = svc.executor_disabled_providers();
        assert!(disabled.iter().any(|id| id == "codex"), "{disabled:?}");
        assert!(
            disabled.iter().any(|id| id == "cursor"),
            "unset: {disabled:?}"
        );
        assert!(
            !disabled.iter().any(|id| id == "claude-code"),
            "default: {disabled:?}"
        );
        let listed: Vec<_> = svc
            .executor_provider_launch_statuses()
            .into_iter()
            .map(|p| p.id)
            .collect();
        assert!(!listed.iter().any(|id| id == "codex"), "{listed:?}");

        settings
            .apply(&[("providers.enabled".into(), json!({ "codex": true }))])
            .unwrap();
        assert!(!svc
            .executor_disabled_providers()
            .iter()
            .any(|id| id == "codex"));
    }

    /// What the installation says applies to every launch, signed in or not.
    #[test]
    fn a_provider_that_cannot_launch_keeps_its_launch_status() {
        let now = Instant::now();
        for launch in [
            ProviderStatus::CliMissing,
            ProviderStatus::PrerequisiteMissing,
        ] {
            assert_eq!(
                provider_status(launch, probed(Some(true), now), Some(now)),
                launch
            );
        }
    }

    /// Each probe-able CLI's real output, run through its sign-in probe and
    /// reported as the provider's status.
    #[cfg(unix)]
    #[tokio::test]
    async fn sign_in_probe_fixtures_map_to_provider_status() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let fixtures: &[(&str, &str, i32, ProviderStatus)] = &[
            (
                "claude-code",
                r#"{"loggedIn":true,"authMethod":"claude.ai","email":"a@example.com"}"#,
                0,
                ProviderStatus::SignedIn,
            ),
            (
                "claude-code",
                r#"{"loggedIn":false,"authMethod":"none"}"#,
                1,
                ProviderStatus::SignedOut,
            ),
            ("claude-code", "not json", 0, ProviderStatus::Unknown),
            (
                "codex",
                "Logged in using ChatGPT",
                0,
                ProviderStatus::SignedIn,
            ),
            ("codex", "Not logged in", 1, ProviderStatus::SignedOut),
            (
                "opencode",
                "anthropic/claude-sonnet-4-5",
                0,
                ProviderStatus::SignedIn,
            ),
            ("opencode", "", 0, ProviderStatus::SignedOut),
            (
                "opencode",
                "Error: no providers",
                1,
                ProviderStatus::SignedOut,
            ),
            ("auggie", "", 0, ProviderStatus::SignedIn),
            ("auggie", "", 1, ProviderStatus::SignedOut),
        ];
        for (index, (provider, stdout, exit, expected)) in fixtures.iter().enumerate() {
            let args = intent_providers::find_provider(provider)
                .unwrap()
                .auth_check_args
                .unwrap();
            let stub = dir.path().join(format!("{provider}-{index}"));
            std::fs::write(
                &stub,
                format!(
                    "#!/bin/sh\n[ \"$*\" = '{}' ] || exit 127\nprintf '%s\\n' '{stdout}'\nexit {exit}\n",
                    args.join(" ")
                ),
            )
            .unwrap();
            std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
            let probe =
                crate::provider_auth::check_provider_auth_cli(provider, stub.as_os_str(), args)
                    .await;
            let sign_in = DefaultSignIn {
                signed_in: probe.auth_status(),
                probed_at: Some(Instant::now()),
            };
            assert_eq!(
                provider_status(ProviderStatus::Unknown, sign_in, None),
                *expected,
                "{provider} {stdout:?} exit {exit}"
            );
        }
    }

    #[test]
    fn model_ids_reads_every_catalog_row_shape() {
        let response = json!({
            "models": [{ "id": "a" }, { "modelId": "b" }, { "value": "c" }, { "name": "no id" }]
        });
        assert_eq!(model_ids(&response), ["a", "b", "c"]);
        assert!(model_ids(&json!({ "models": [] })).is_empty());
        assert!(model_ids(&json!({})).is_empty());
    }
}
