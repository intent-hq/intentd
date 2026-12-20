//! `host.*` capability probe fast-path: `host.status` (§5.14, §12.3).
//!
//! `host.status` is a transport/host concern — its result depends on the
//! serving transport's locality and on host-level probes (OS/arch, display
//! availability) rather than on the domain [`crate::router`]/`WorkspaceApi`. So,
//! like the `system.*` (§5.7) and `events.` fast-paths, every listener
//! intercepts it before the JSON-RPC dispatcher. Unlike `system.*` (UDS-only
//! control), `host.status` is answered on BOTH transports so a remote WSS client
//! can probe the daemon host's nature and gate GUI/forwarding UI accordingly.

use std::fmt;
use std::fmt::Write as _;

use base64::Engine as _;
use intent_core::WorkspaceApi;
use intent_services::EventBus;
use serde_json::{json, Map, Value};

use crate::events::{error_frame, error_frame_with_data, success_frame};
use crate::host_env::{
    detect_display_server, detect_has_display, local_hostname, pretty_hostname, HostEnvironment,
};
use crate::host_ops;
use crate::reverse::{ReverseChannel, DEFAULT_REVERSE_TIMEOUT};

/// Resolve the effective locality for a connection (§5.14): the transport
/// default (`true`/local for UDS, `false`/remote for TCP/WSS) unless forced by
/// `--mode local|remote` / the `server.locality` setting. Pure so the
/// per-transport + override matrix is unit-testable.
pub(crate) fn resolve_is_local(transport_local: bool, override_local: Option<bool>) -> bool {
    override_local.unwrap_or(transport_local)
}

/// The `host.*` capability-probe methods, once classified. `Status` is the
/// original host probe (§5.14); `CheckGit`/`CheckNode`/`CheckGh`/
/// `ListDirectory`/`CreateDirectory`/
/// `DirectoryStatus`/`CheckAuggie`/`FindBinary`/`ToolAvailability`/`Env`/
/// `FindApp`/`ListInstalledEditors` are additive host-services that let the FE
/// delegate Git/Node/gh detection, repo-folder browsing/creation, auggie-binary
/// discovery, generic binary
/// resolution, a batch tool-availability probe, the daemon's PATH/environment,
/// macOS `.app` bundle lookup, and the cross-platform editor catalog to the
/// daemon host (cross-transport, like the rest of `host.*`).
pub(crate) enum HostMethod {
    Status,
    CheckGit,
    CheckNode,
    CheckGh,
    ListDirectory,
    CreateDirectory,
    DirectoryStatus,
    CheckAuggie,
    FindBinary,
    ToolAvailability,
    Env,
    FindApp,
    ListInstalledEditors,
    ProviderDiscovery,
    PrepareProviderAdapters,
    /// Daemon-owned provider auth probes (`host.providerAuthStatus`, §5.14):
    /// `{ providerId?, force? }` → `{ providers: [{ id, authenticated,
    /// identity? }] }` with `authenticated: true | false | null` and the
    /// additive optional `identity` object `{ email?, orgName?,
    /// subscriptionType? }` (v9.4) present only when the provider's probe
    /// captured identity metadata (today: claude-code's logged-in JSON).
    ProviderAuthStatus,
    /// Live end-to-end provider test prompt (`host.providerTestPrompt`,
    /// §5.14): `{ providerId, model? }` → `{ ok: true }` or `{ ok: false,
    /// reason, message }` — one ephemeral ACP prompt proving the provider
    /// actually answers, coupled to the auth-verdict cache.
    ProviderTestPrompt,
    /// Client-callable editor-open trigger (`host.openInEditor`, §5.14):
    /// dispatched to [`open_in_editor`], which short-circuits locally on a
    /// local connection and re-dispatches to the connected FE as the
    /// FE-served reverse RPC on a remote one.
    OpenInEditor,
    Exec,
    /// Streaming/interactive exec surface (`host.execStream`, §5.14): returns
    /// `{ requestId }` immediately, then streams `host:exec:*` bus frames.
    ExecStream,
    /// Follow-up stdin write to a live `host.execStream` (`{ requestId, stdin?,
    /// stdinBase64?, eof? }` → `{ ok: true }`).
    ExecStreamWrite,
    /// Cancellation for a live `host.execStream` (`{ requestId }` →
    /// `{ ok: true, cancelled: bool }`); idempotent on unknown ids.
    ExecStreamCancel,
}

/// A classified `host.*` request awaiting handling by the connection task.
/// `params` is the raw params object (already coerced to an empty map when the
/// frame had no params or non-object params), consumed by the methods that
/// take input (`ListDirectory`/`CreateDirectory`/`DirectoryStatus`).
/// Approved host/tool and provider-readiness reads accept optional `workspaceId`
/// as routing metadata. It does not scope host results, change authorization,
/// or suppress provider discovery's existing default-settings self-heal.
pub(crate) struct HostRequest {
    pub method: HostMethod,
    pub id_present: bool,
    pub id_echo: Value,
    pub params: Map<String, Value>,
}

/// Classify a parsed frame as a `host.*` request, or `None` to fall through to
/// the next fast-path / JSON-RPC dispatcher. Mirrors `control::classify`: a
/// JSON-RPC 2.0 object with a string `method` and an `id` (if present) that is
/// a string, number, or null.
pub(crate) fn classify(value: &Value) -> Option<HostRequest> {
    let obj = value.as_object()?;
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return None;
    }
    let method = obj.get("method").and_then(Value::as_str)?;
    let id_member = obj.get("id");
    if let Some(v) = id_member {
        if !v.is_null() && !v.is_string() && !v.is_number() {
            return None;
        }
    }
    let method = match method {
        "host.status" => HostMethod::Status,
        "host.checkGit" => HostMethod::CheckGit,
        "host.checkNode" => HostMethod::CheckNode,
        "host.checkGh" => HostMethod::CheckGh,
        "host.listDirectory" => HostMethod::ListDirectory,
        "host.createDirectory" => HostMethod::CreateDirectory,
        "host.directoryStatus" => HostMethod::DirectoryStatus,
        "host.checkAuggie" => HostMethod::CheckAuggie,
        "host.findBinary" => HostMethod::FindBinary,
        "host.toolAvailability" => HostMethod::ToolAvailability,
        "host.env" => HostMethod::Env,
        "host.findApp" => HostMethod::FindApp,
        "host.listInstalledEditors" => HostMethod::ListInstalledEditors,
        "host.providerDiscovery" => HostMethod::ProviderDiscovery,
        "host.prepareProviderAdapters" => HostMethod::PrepareProviderAdapters,
        "host.providerAuthStatus" => HostMethod::ProviderAuthStatus,
        "host.providerTestPrompt" => HostMethod::ProviderTestPrompt,
        "host.openInEditor" => HostMethod::OpenInEditor,
        "host.exec" => HostMethod::Exec,
        "host.execStream" => HostMethod::ExecStream,
        "host.execStream.write" => HostMethod::ExecStreamWrite,
        "host.execStream.cancel" => HostMethod::ExecStreamCancel,
        _ => return None,
    };
    // `parsed.params || {}`: a non-object (absent/null/array/scalar) yields `{}`,
    // matching the events fast-path classifier so handlers run the same
    // required-param checks regardless of the wire shape.
    let params = obj
        .get("params")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    Some(HostRequest {
        method,
        id_present: id_member.is_some(),
        id_echo: id_member.cloned().unwrap_or(Value::Null),
        params,
    })
}

/// Build the `host.status` result JSON (§5.14): `{ os, arch, hostname,
/// prettyHostname, hasDisplay, locality, displayServer? }`. `displayServer` is
/// omitted when no display server is detected. Pure (inputs injected) so it is
/// unit-testable.
#[expect(clippy::too_many_arguments)]
pub(crate) fn host_status_json(
    os: &str,
    arch: &str,
    hostname: &str,
    pretty_hostname: &str,
    has_display: bool,
    display_server: Option<&str>,
    device_kind: Option<&str>,
    hardware_model: Option<&str>,
    is_local: bool,
) -> Value {
    let mut result = json!({
        "os": os,
        "arch": arch,
        "hostname": hostname,
        "prettyHostname": pretty_hostname,
        "hasDisplay": has_display,
        "locality": if is_local { "local" } else { "remote" },
    });
    if let Some(ds) = display_server {
        result["displayServer"] = json!(ds);
    }
    if let Some(kind) = device_kind {
        result["deviceKind"] = json!(kind);
    }
    if let Some(model) = hardware_model {
        result["hardwareModel"] = json!(model);
    }
    result
}

/// Handle a classified `host.*` request: build the response frame (or `None`
/// for a notification, which gets no reply). `is_local` is the resolved
/// locality of the serving connection (§5.14). The host-services methods
/// (`checkGit`/`checkNode`/`checkGh`/`listDirectory`/`createDirectory`/
/// `directoryStatus`/
/// `checkAuggie`/`findBinary`/`toolAvailability`/`env`/`findApp`/
/// `listInstalledEditors`) run their
/// filesystem / subprocess work on a blocking thread so the async runtime stays
/// free; `checkAuggie` consults `api.settings_get` for `context.auggiePath` and
/// `providers.paths.auggie` before falling back to the canonical resolver in
/// `intent_services::auggie_discovery`, and is resolution-only (`{ available,
/// path? }` — no `--version` spawn). `findBinary` / `findApp` require a
/// `name` param (`-32602` when absent); `env` is secret-safe (names only, no
/// values); `findApp` / `listInstalledEditors` return only app names + paths.
/// `reverse` is the connection's reverse-RPC channel, consumed by the
/// client-called `openInEditor` trigger on a remote connection.
#[cfg(test)]
pub(crate) async fn handle(
    req: HostRequest,
    api: &dyn WorkspaceApi,
    bus: Option<&EventBus>,
    is_local: bool,
    reverse: &ReverseChannel,
) -> Option<String> {
    handle_with_host_environment(
        req,
        api,
        bus,
        None,
        is_local,
        reverse,
        &intent_services::host_exec::HostExecRuntime::default(),
    )
    .await
}

pub(crate) async fn handle_with_host_environment(
    req: HostRequest,
    api: &dyn WorkspaceApi,
    bus: Option<&EventBus>,
    host_environment: Option<HostEnvironment>,
    is_local: bool,
    reverse: &ReverseChannel,
    exec_runtime: &intent_services::host_exec::HostExecRuntime,
) -> Option<String> {
    let HostRequest {
        method,
        id_present,
        id_echo,
        params,
    } = req;
    // Preserve the guest display probes and owner host controls. The two
    // shared provider reads additionally admit current durable host members;
    // cached admission roles never grant this exception after revocation.
    if crate::context::is_non_administrator_caller()
        && !matches!(method, HostMethod::Status | HostMethod::ToolAvailability)
    {
        let member_read = matches!(
            method,
            HostMethod::ProviderDiscovery | HostMethod::ProviderAuthStatus
        ) && match crate::context::current_caller()
            .and_then(|caller| caller.principal_id().cloned())
        {
            Some(id) => api.principal_host_role(id).await.is_ok_and(|role| {
                matches!(
                    role,
                    intent_core::HostRole::Owner | intent_core::HostRole::Member
                )
            }),
            None => false,
        };
        if !member_read {
            return id_present.then(|| {
                error_frame(
                    &id_echo,
                    crate::catalog::FORBIDDEN_ERROR_CODE,
                    crate::catalog::FORBIDDEN_ERROR_MESSAGE,
                )
            });
        }
    }
    let frame = match method {
        HostMethod::Status => {
            let hostname = host_environment
                .as_ref()
                .map_or_else(local_hostname, |host| host.hostname.clone());
            let pretty_hostname = host_environment
                .as_ref()
                .map_or_else(pretty_hostname, |host| host.pretty_hostname.clone());
            let mut result = host_status_json(
                std::env::consts::OS,
                std::env::consts::ARCH,
                &hostname,
                &pretty_hostname,
                detect_has_display(),
                detect_display_server().as_deref(),
                host_environment
                    .as_ref()
                    .and_then(|host| host.device_kind.as_deref()),
                host_environment
                    .as_ref()
                    .and_then(|host| host.hardware_model.as_deref()),
                is_local,
            );
            result["daemonMode"] = json!(crate::catalog::daemon_mode(api.daemon_mode()));
            success_frame(&id_echo, &result)
        }
        HostMethod::CheckGit => {
            let result = tokio::task::spawn_blocking(host_ops::check_git)
                .await
                .unwrap_or_else(|_| json!({ "available": false }));
            success_frame(&id_echo, &result)
        }
        HostMethod::CheckNode => {
            let result = tokio::task::spawn_blocking(host_ops::check_node)
                .await
                .unwrap_or_else(|_| json!({ "available": false }));
            success_frame(&id_echo, &result)
        }
        HostMethod::CheckGh => {
            let result = tokio::task::spawn_blocking(host_ops::check_gh)
                .await
                .unwrap_or_else(|_| json!({ "available": false }));
            success_frame(&id_echo, &result)
        }
        HostMethod::ListDirectory => {
            let path = params
                .get("path")
                .and_then(Value::as_str)
                .map(str::to_string);
            let join =
                tokio::task::spawn_blocking(move || host_ops::list_directory(path.as_deref()))
                    .await;
            match join {
                Ok(Ok(v)) => success_frame(&id_echo, &v),
                Ok(Err(msg)) => error_frame(&id_echo, -32603, &msg),
                Err(e) => error_frame(&id_echo, -32603, &format!("listDirectory join error: {e}")),
            }
        }
        HostMethod::CreateDirectory => {
            let path = match params.get("path").and_then(Value::as_str) {
                Some(p) if !p.is_empty() => p.to_string(),
                _ => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Missing required parameter: path",
                    ));
                }
            };
            let join = tokio::task::spawn_blocking(move || host_ops::create_directory(&path)).await;
            match join {
                Ok(Ok(v)) => success_frame(&id_echo, &v),
                Ok(Err(msg)) => error_frame(&id_echo, -32603, &msg),
                Err(e) => error_frame(
                    &id_echo,
                    -32603,
                    &format!("createDirectory join error: {e}"),
                ),
            }
        }
        HostMethod::DirectoryStatus => {
            let path = match params.get("path").and_then(Value::as_str) {
                Some(p) if !p.is_empty() => p.to_string(),
                _ => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Missing required parameter: path",
                    ));
                }
            };
            let join = tokio::task::spawn_blocking(move || host_ops::directory_status(&path)).await;
            match join {
                Ok(v) => success_frame(&id_echo, &v),
                Err(e) => error_frame(
                    &id_echo,
                    -32603,
                    &format!("directoryStatus join error: {e}"),
                ),
            }
        }
        HostMethod::CheckAuggie => {
            let configured = configured_auggie_path(api).await;
            let join =
                tokio::task::spawn_blocking(move || host_ops::check_auggie(configured.as_deref()))
                    .await;
            let result = join.unwrap_or_else(|_| json!({ "available": false }));
            success_frame(&id_echo, &result)
        }
        HostMethod::FindBinary => {
            let name = match params.get("name").and_then(Value::as_str) {
                Some(n) if !n.is_empty() => n.to_string(),
                _ => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Missing required parameter: name",
                    ));
                }
            };
            let common_paths: Vec<String> = params
                .get("commonPaths")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let result =
                tokio::task::spawn_blocking(move || host_ops::find_binary_op(&name, &common_paths))
                    .await
                    .unwrap_or_else(|_| json!({ "available": false }));
            success_frame(&id_echo, &result)
        }
        HostMethod::ToolAvailability => {
            let tools: Option<Vec<String>> =
                params.get("tools").and_then(Value::as_array).map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                });
            let result = tokio::task::spawn_blocking(move || host_ops::tool_availability_op(tools))
                .await
                .unwrap_or_else(|_| json!({ "tools": {} }));
            success_frame(&id_echo, &result)
        }
        HostMethod::PrepareProviderAdapters => {
            let ids = params.get("providerIds").and_then(Value::as_array);
            let valid = params.len() == 1
                && ids.is_some_and(|ids| {
                    ids.len() <= 32
                        && ids.iter().all(|id| {
                            id.as_str()
                                .is_some_and(|id| !id.is_empty() && id.len() <= 64)
                        })
                });
            if !valid {
                return id_present.then(|| error_frame(&id_echo, -32602, "Expected only providerIds: at most 32 non-empty strings of at most 64 bytes"));
            }
            api.prepare_provider_adapters(
                ids.unwrap()
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect(),
            );
            success_frame(&id_echo, &json!({"accepted": true}))
        }
        HostMethod::ProviderDiscovery
            if api.daemon_mode() == intent_core::settings_file::DaemonMode::Orchestrator =>
        {
            // An orchestrator checks no CLI (provider-profiles.md "Profiles
            // on an orchestrator").
            success_frame(
                &id_echo,
                &json!({ "providers": [], "npx": { "resolvedPath": null, "version": null, "versionOk": false } }),
            )
        }
        HostMethod::ProviderDiscovery => {
            // `providers.paths` overrides live in settings, above the
            // discovery seam — read them here so `installed` /
            // `secondaryResolved` match what the spawn path would actually
            // resolve (monorepo#1065). resolvedPath/secondaryResolvedPath
            // stay auto-detected.
            let provider_paths = read_provider_paths(api).await;
            let result = host_ops::provider_discovery_op(provider_paths).await;
            // Default-provider self-heal (monorepo#3044): with the discovery
            // verdicts in hand, backfill unset default provider/model
            // settings from the installed set. Idempotent and no-overwrite;
            // best-effort — a heal failure never fails the discovery RPC.
            let installed: Vec<String> = result["providers"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter(|p| p["installed"].as_bool() == Some(true))
                        .filter_map(|p| p["id"].as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            if !installed.is_empty() && !crate::context::is_non_administrator_caller() {
                if let Err(e) = api.settings_heal_default_provider(installed).await {
                    tracing::warn!(error = %e, "default-provider settings self-heal failed");
                }
            }
            success_frame(&id_echo, &result)
        }
        HostMethod::ProviderAuthStatus => {
            let provider_id = match params.get("providerId") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
                Some(_) => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Invalid parameter: providerId must be a non-empty string",
                    ));
                }
            };
            let force = match params.get("force") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Invalid parameter: force must be a boolean",
                    ));
                }
            };
            // Same settings seam as `ProviderDiscovery` (monorepo#1065): the
            // install gate must honor `providers.paths` overrides so a
            // provider reachable only via a valid override is still probed
            // (monorepo#1086). auggie follows the `host.checkAuggie`
            // precedence: `context.auggiePath` wins over
            // `providers.paths.auggie`.
            let include_profiles = match params.get("includeProfiles") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Invalid parameter: includeProfiles must be a boolean",
                    ));
                }
            };
            // A named profile reference (PROTOCOL §5.54) is probed with that
            // profile's saved environment and never touches the base
            // provider's Default verdict or readiness.
            if let Some(reference) = provider_id.as_deref().filter(|p| p.contains('@')) {
                return Some(
                    match api
                        .provider_profiles_auth_status(Some(reference.to_string()), force)
                        .await
                    {
                        Ok(entries) => success_frame(&id_echo, &json!({ "providers": entries })),
                        Err(e) => crate::router::delivery_error(&id_echo, e),
                    },
                );
            }
            if api.daemon_mode() == intent_core::settings_file::DaemonMode::Orchestrator {
                // Configured, never probed: no sign-in check runs here.
                return Some(
                    match intent_services::provider_auth::unverified_auth_status(
                        provider_id.as_deref(),
                    ) {
                        Ok(mut result) => {
                            if include_profiles && provider_id.is_none() {
                                if let Ok(Value::Array(entries)) =
                                    api.provider_profiles_auth_status(None, false).await
                                {
                                    if let Some(rows) = result["providers"].as_array_mut() {
                                        rows.extend(entries);
                                    }
                                }
                            }
                            success_frame(&id_echo, &result)
                        }
                        Err(msg) => error_frame(&id_echo, -32602, &msg),
                    },
                );
            }
            let provider_paths = read_provider_paths(api).await;
            match intent_services::provider_auth::provider_auth_status(
                provider_id.as_deref(),
                force,
                &provider_paths,
            )
            .await
            {
                Ok(mut result) => {
                    // A Default configuration with saved environment
                    // overrides (§5.54) reports the verdict of those
                    // settings, not of the bare installation.
                    match api
                        .provider_default_auth_status(provider_id.clone(), force)
                        .await
                    {
                        Ok(Value::Array(entries)) => {
                            if let Some(rows) = result["providers"].as_array_mut() {
                                for entry in entries {
                                    if let Some(row) =
                                        rows.iter_mut().find(|row| row["id"] == entry["id"])
                                    {
                                        *row = entry;
                                    }
                                }
                            }
                        }
                        Ok(_) => {}
                        Err(e) => {
                            tracing::warn!(error = %e, "Default configuration auth check failed");
                        }
                    }
                    let _ = api.observe_execution_readiness(result.clone()).await;
                    if include_profiles && provider_id.is_none() {
                        match api.provider_profiles_auth_status(None, force).await {
                            Ok(Value::Array(entries)) => {
                                if let Some(rows) = result["providers"].as_array_mut() {
                                    rows.extend(entries);
                                }
                            }
                            Ok(_) => {}
                            Err(e) => {
                                tracing::warn!(error = %e, "provider profile auth sweep failed");
                            }
                        }
                    }
                    success_frame(&id_echo, &result)
                }
                Err(msg) => error_frame(&id_echo, -32602, &msg),
            }
        }
        HostMethod::ProviderTestPrompt
            if api.daemon_mode() == intent_core::settings_file::DaemonMode::Orchestrator =>
        {
            crate::router::delivery_error(
                &id_echo,
                intent_core::Error::OrchestratorMode("the provider test prompt".into()),
            )
        }
        HostMethod::ProviderTestPrompt => {
            let provider_id = match params.get("providerId").and_then(Value::as_str) {
                Some(p) if !p.is_empty() => p.to_string(),
                _ => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Missing required parameter: providerId",
                    ));
                }
            };
            let model = match params.get("model") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
                Some(_) => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Invalid parameter: model must be a non-empty string",
                    ));
                }
            };
            // Same settings seam as `ProviderAuthStatus` / `ProviderDiscovery`
            // (monorepo#1065): binary resolution must honor `providers.paths`
            // overrides, with `context.auggiePath` winning for auggie.
            let mut provider_paths = read_provider_paths(api).await;
            if let Some(p) = read_setting_string(api, "context.auggiePath").await {
                provider_paths.insert("auggie".to_string(), p);
            }
            // Live `agents.acpNodeMaxOldSpaceMb` so the probe child carries the
            // same V8 heap cap a real ACP spawn gets (intent-hq/intent#4330).
            let node_max_old_space_mb = read_setting_u32(api, "agents.acpNodeMaxOldSpaceMb").await;
            // A named profile reference (PROTOCOL §5.54) runs under that
            // profile's saved environment and touches only its verdict.
            // So does a Default configuration that can carry saved
            // environment overrides (it runs bare when none is saved).
            if provider_id.contains('@')
                || intent_services::provider_auth::supports_default_overrides(&provider_id)
            {
                return Some(
                    match api
                        .provider_profiles_test_prompt(provider_id, model, node_max_old_space_mb)
                        .await
                    {
                        Ok(result) => success_frame(&id_echo, &result),
                        Err(e) => crate::router::delivery_error(&id_echo, e),
                    },
                );
            }
            match intent_services::provider_test_prompt::provider_test_prompt(
                Some(api),
                &provider_id,
                model.as_deref(),
                &provider_paths,
                node_max_old_space_mb,
            )
            .await
            {
                Ok(result) => success_frame(&id_echo, &result),
                Err(msg) => error_frame(&id_echo, -32602, &msg),
            }
        }
        HostMethod::Env => {
            let result = tokio::task::spawn_blocking(host_ops::env_probe)
                .await
                .unwrap_or_else(|_| json!({ "path": "", "pathEntries": [], "varNames": [] }));
            success_frame(&id_echo, &result)
        }
        HostMethod::FindApp => {
            let name = match params.get("name").and_then(Value::as_str) {
                Some(n) if !n.is_empty() => n.to_string(),
                _ => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Missing required parameter: name",
                    ));
                }
            };
            let result = tokio::task::spawn_blocking(move || host_ops::find_app_op(&name))
                .await
                .unwrap_or_else(|_| json!({ "installed": false }));
            success_frame(&id_echo, &result)
        }
        HostMethod::ListInstalledEditors => {
            let result = tokio::task::spawn_blocking(host_ops::list_installed_editors_op)
                .await
                .unwrap_or_else(|_| json!({ "editors": [] }));
            success_frame(&id_echo, &result)
        }
        HostMethod::OpenInEditor => {
            let editor_id = params
                .get("editorId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let path = params
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let line = params
                .get("line")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok());
            let column = params
                .get("column")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok());
            // The platform editor catalog only backs the local short-circuit;
            // the remote path forwards the intent to the FE untouched.
            let editors = if is_local {
                tokio::task::spawn_blocking(host_ops::list_installed_editors_op)
                    .await
                    .unwrap_or_else(|_| json!({ "editors": [] }))
            } else {
                json!({ "editors": [] })
            };
            match open_in_editor(
                &editor_id,
                &path,
                line,
                column,
                is_local,
                detect_has_display(),
                &editors,
                &OsEditorLauncher,
                reverse,
            )
            .await
            {
                Ok(()) => success_frame(&id_echo, &json!({ "ok": true })),
                Err(e) => error_frame(&id_echo, e.code(), &e.to_string()),
            }
        }
        HostMethod::Exec => {
            let parsed = match intent_services::host_exec::parse_args(&params) {
                Ok(a) => a,
                Err(e) => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(&id_echo, e.code, &e.message));
                }
            };
            // A workspace whose home is on a machine runs it there.
            match api.home_route("host.exec", &params).await {
                Some(Ok(v)) => success_frame(&id_echo, &v),
                Some(Err(failure)) => crate::router::home_failure_frame(&id_echo, failure),
                None => match exec_runtime.run(api, parsed).await {
                    Ok(v) => success_frame(&id_echo, &v),
                    Err(e) => match &e.data {
                        Some(data) => error_frame_with_data(&id_echo, e.code, &e.message, data),
                        None => error_frame(&id_echo, e.code, &e.message),
                    },
                },
            }
        }
        HostMethod::ExecStream => {
            let bus = if let Some(b) = bus {
                b.clone()
            } else {
                if !id_present {
                    return None;
                }
                return Some(error_frame(
                    &id_echo,
                    -32603,
                    "host.execStream requires an event bus",
                ));
            };
            let parsed = match intent_services::host_exec_stream::parse_args(&params) {
                Ok(a) => a,
                Err(e) => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(&id_echo, e.code, &e.message));
                }
            };
            // A workspace whose home is on a machine runs it there, as an
            // exec-mode `ptyOpen`.
            match api.home_route("host.execStream", &params).await {
                Some(Ok(started)) => success_frame(&id_echo, &started),
                Some(Err(failure)) => crate::router::home_failure_frame(&id_echo, failure),
                None => {
                    match intent_services::host_exec_stream::start_stream(api, bus, parsed).await {
                        Ok(request_id) => {
                            success_frame(&id_echo, &json!({ "requestId": request_id }))
                        }
                        Err(e) => match &e.data {
                            Some(data) => error_frame_with_data(&id_echo, e.code, &e.message, data),
                            None => error_frame(&id_echo, e.code, &e.message),
                        },
                    }
                }
            }
        }
        HostMethod::ExecStreamWrite => {
            let request_id = match params.get("requestId").and_then(Value::as_str) {
                Some(s) if !s.is_empty() => s.to_string(),
                _ => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Missing required parameter: requestId",
                    ));
                }
            };
            let data = match parse_write_stdin(&params) {
                Ok(v) => v,
                Err(msg) => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(&id_echo, -32602, &msg));
                }
            };
            let eof = params.get("eof").and_then(Value::as_bool).unwrap_or(false);
            match intent_services::host_exec_stream::registry()
                .write(&request_id, data, eof)
                .await
            {
                Ok(()) => success_frame(&id_echo, &json!({ "ok": true })),
                Err(e) => match &e.data {
                    Some(data) => error_frame_with_data(&id_echo, e.code, &e.message, data),
                    None => error_frame(&id_echo, e.code, &e.message),
                },
            }
        }
        HostMethod::ExecStreamCancel => {
            let request_id = match params.get("requestId").and_then(Value::as_str) {
                Some(s) if !s.is_empty() => s.to_string(),
                _ => {
                    if !id_present {
                        return None;
                    }
                    return Some(error_frame(
                        &id_echo,
                        -32602,
                        "Missing required parameter: requestId",
                    ));
                }
            };
            let cancelled = intent_services::host_exec_stream::registry().cancel(&request_id);
            success_frame(&id_echo, &json!({ "ok": true, "cancelled": cancelled }))
        }
    };
    if !id_present {
        return None;
    }
    Some(frame)
}

/// Extract the optional stdin payload from a `host.execStream.write` request.
/// Accepts either a plain UTF-8 `stdin` string or a base64 `stdinBase64` blob;
/// returns `None` when neither is supplied, `Err(message)` on a type error or
/// invalid base64 (mapped to `-32602` by the caller).
fn parse_write_stdin(params: &Map<String, Value>) -> Result<Option<Vec<u8>>, String> {
    match (params.get("stdin"), params.get("stdinBase64")) {
        (None | Some(Value::Null), None | Some(Value::Null)) => Ok(None),
        (Some(text), None | Some(Value::Null)) => match text {
            Value::String(s) => Ok(Some(s.as_bytes().to_vec())),
            _ => Err("Invalid parameter: stdin must be a string".to_string()),
        },
        (None | Some(Value::Null), Some(b64)) => match b64 {
            Value::String(s) => base64::engine::general_purpose::STANDARD
                .decode(s.as_bytes())
                .map(Some)
                .map_err(|_| "Invalid parameter: stdinBase64 is not valid base64".to_string()),
            _ => Err("Invalid parameter: stdinBase64 must be a string".to_string()),
        },
        (Some(_), Some(_)) => {
            Err("Invalid parameter: pass either stdin or stdinBase64, not both".to_string())
        }
    }
}

/// Read the user-configured auggie path from settings, preferring the explicit
/// `context.auggiePath` and falling back to `providers.paths.auggie`. Returns
/// `None` when neither is set (the caller then uses
/// `intent_services::auggie_discovery::find_auggie`).
async fn configured_auggie_path(api: &dyn WorkspaceApi) -> Option<String> {
    api.execution_provider_paths().await.ok()?.remove("auggie")
}

/// Read the full `providers.paths` settings map (provider key → configured
/// binary path), skipping blank values. Empty when unset or when the lookup
/// fails — discovery then behaves exactly as before (auto-detection only).
async fn read_provider_paths(api: &dyn WorkspaceApi) -> std::collections::HashMap<String, String> {
    api.execution_provider_paths().await.unwrap_or_default()
}

/// Read a single string-valued setting; returns `None` for missing / null /
/// non-string / blank values, or when the lookup itself fails.
async fn read_setting_string(api: &dyn WorkspaceApi, path: &str) -> Option<String> {
    let payload = api.settings_get(path.to_string()).await.ok()?;
    let s = payload.get("value")?.as_str()?;
    if s.trim().is_empty() {
        None
    } else {
        Some(s.to_string())
    }
}

/// Read a single `u32`-valued setting; returns `None` for missing / null /
/// non-whole / out-of-`u32`-range values, or when the lookup itself fails.
/// `settings.get` reports `Number` settings as floats (`8192.0`), so the value
/// is read via `as_f64` — `as_u64` would always be `None` on the wire shape.
#[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
async fn read_setting_u32(api: &dyn WorkspaceApi, path: &str) -> Option<u32> {
    let payload = api.settings_get(path.to_string()).await.ok()?;
    let n = payload.get("value")?.as_f64()?;
    if n.is_finite() && n.fract() == 0.0 && n >= 0.0 && n <= f64::from(u32::MAX) {
        Some(n as u32)
    } else {
        None
    }
}

/// Opens a URL/file on the daemon host's GUI. Injected so the local path is
/// unit-testable without launching a real browser.
#[cfg(test)]
pub(crate) trait ExternalOpener: Send + Sync {
    /// Open `url` with the host's default handler. Returns a descriptive error
    /// when the platform opener cannot be spawned.
    fn open(&self, url: &str) -> Result<(), String>;
}

/// Why a [`open_external`] call could not be satisfied. `code()` maps each to a
/// standard JSON-RPC error code (PROTOCOL §9: no custom codes — server-side
/// conditions are `-32602`/`-32603` with a descriptive message).
#[cfg(test)]
#[derive(Debug)]
pub(crate) enum OpenExternalError {
    /// `hasDisplay=false` on the daemon host and the op needs a display (§12.4).
    Headless(String),
    /// The host OS opener failed (the local path).
    Opener(String),
    /// The FE-served reverse RPC failed/timed out (the remote path).
    Proxy(String),
    /// The `url` parameter was missing or empty.
    InvalidUrl(String),
}

#[cfg(test)]
impl OpenExternalError {
    /// JSON-RPC 2.0 numeric error code for this condition (PROTOCOL §9).
    pub fn code(&self) -> i32 {
        match self {
            OpenExternalError::InvalidUrl(_) => -32602,
            OpenExternalError::Headless(_)
            | OpenExternalError::Opener(_)
            | OpenExternalError::Proxy(_) => -32603,
        }
    }
}

#[cfg(test)]
impl fmt::Display for OpenExternalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OpenExternalError::Headless(m)
            | OpenExternalError::Opener(m)
            | OpenExternalError::Proxy(m)
            | OpenExternalError::InvalidUrl(m) => f.write_str(m),
        }
    }
}

#[cfg(test)]
impl std::error::Error for OpenExternalError {}

/// Open `url` on the *user's* machine (§5.14; the daemon→client reverse RPC
/// itself is `host.openExternal`, §12.4 — see `reverse.rs`). When the
/// connection is local the daemon resolves it directly via `opener`; if the
/// local host is headless (`has_display=false`) this is a clear headless
/// warning instead of a silent failure. When the connection is remote the
/// intent is dispatched to the connected frontend as an FE-served reverse RPC
/// (`host.openExternal`) so it opens on the user's machine (mirroring the
/// ACP client-served pattern, §6.7).
#[cfg(test)]
pub(crate) async fn open_external(
    url: &str,
    is_local: bool,
    has_display: bool,
    opener: &dyn ExternalOpener,
    reverse: &ReverseChannel,
) -> Result<(), OpenExternalError> {
    if url.is_empty() {
        return Err(OpenExternalError::InvalidUrl(
            "Missing required parameter: url".to_string(),
        ));
    }
    if is_local {
        if !has_display {
            return Err(OpenExternalError::Headless(format!(
                "host is headless (hasDisplay=false); cannot open {url} on the daemon host — connect a client with a display"
            )));
        }
        return opener.open(url).map_err(OpenExternalError::Opener);
    }
    reverse
        .request(
            "host.openExternal",
            json!({ "url": url }),
            DEFAULT_REVERSE_TIMEOUT,
        )
        .await
        .map(|_| ())
        .map_err(|e| OpenExternalError::Proxy(e.message))
}

/// Where the editor should open. Line/column are 1-based hints (best-effort in
/// the local launch path; forwarded verbatim on the reverse RPC).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EditorTarget {
    pub path: String,
    pub line: Option<u32>,
    pub column: Option<u32>,
}

/// Resolved detection metadata for a known editor entry, mirroring the
/// per-entry payload emitted by `host.listInstalledEditors`. Consumed by
/// [`EditorLauncher::launch`] so the launcher can pick the right spawn strategy
/// (native binary vs macOS `.app` bundle vs flatpak) without re-doing the
/// resolution work.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedEditor {
    pub id: String,
    pub installed: bool,
    pub path: Option<String>,
    pub source: Option<String>,
    pub flatpak_id: Option<String>,
}

impl ResolvedEditor {
    /// Locate `editor_id` in the `host.listInstalledEditors` payload. Returns
    /// `None` when the id is unknown to the current platform's catalog.
    pub(crate) fn from_editors_payload(editor_id: &str, payload: &Value) -> Option<Self> {
        let entries = payload.get("editors")?.as_array()?;
        entries
            .iter()
            .find(|e| e.get("id").and_then(Value::as_str) == Some(editor_id))
            .map(|e| ResolvedEditor {
                id: editor_id.to_string(),
                installed: e.get("installed").and_then(Value::as_bool).unwrap_or(false),
                path: e.get("path").and_then(Value::as_str).map(str::to_string),
                source: e.get("source").and_then(Value::as_str).map(str::to_string),
                flatpak_id: e
                    .get("flatpakId")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            })
    }
}

/// Launch a resolved editor on the daemon host with the requested target.
/// Injected so the local path is unit-testable without spawning a real editor.
pub(crate) trait EditorLauncher: Send + Sync {
    /// Launch `editor` on `target`. Returns a descriptive error when the
    /// platform launch cannot be spawned.
    fn launch(&self, editor: &ResolvedEditor, target: &EditorTarget) -> Result<(), String>;
}

/// Default editor launcher: mirrors [`OsOpener`], spawning the resolved editor
/// detached from this process's stdio. The launcher picks the right invocation
/// per `source`: a native binary path, a macOS `.app` bundle via `open -a`, or
/// a flatpak application id via `flatpak run`. Line/column are best-effort and
/// only honored for editors that accept a `--goto <file>:<line>[:<col>]` arg;
/// unknown editors receive just the target path.
pub(crate) struct OsEditorLauncher;

impl EditorLauncher for OsEditorLauncher {
    fn launch(&self, editor: &ResolvedEditor, target: &EditorTarget) -> Result<(), String> {
        if !editor.installed {
            return Err(format!("editor '{}' is not installed", editor.id));
        }
        let goto_id = matches!(editor.id.as_str(), "vscode" | "cursor");
        let mut cmd = if let Some(flatpak_id) = editor.flatpak_id.as_deref() {
            let mut c = std::process::Command::new("flatpak");
            c.args(["run", flatpak_id]);
            append_editor_args(&mut c, goto_id, target);
            c
        } else if editor.source.as_deref() == Some("macAppBundle") {
            let app_path = editor
                .path
                .as_deref()
                .ok_or_else(|| format!("editor '{}' is missing an app bundle path", editor.id))?;
            let mut c = std::process::Command::new("open");
            c.args(["-a", app_path, &target.path]);
            c
        } else {
            let bin = editor
                .path
                .as_deref()
                .ok_or_else(|| format!("editor '{}' is missing a launch path", editor.id))?;
            let mut c = std::process::Command::new(bin);
            append_editor_args(&mut c, goto_id, target);
            c
        };
        cmd.stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        cmd.spawn()
            .map(|_| ())
            .map_err(|e| format!("open in editor failed: {e}"))
    }
}

/// Append editor-specific target args. When `goto` is set (VS Code / Cursor)
/// and a line hint is present, use `--goto path:line[:col]`; otherwise pass the
/// target path verbatim.
fn append_editor_args(cmd: &mut std::process::Command, goto: bool, target: &EditorTarget) {
    if goto {
        if let Some(line) = target.line {
            let mut spec = format!("{}:{}", target.path, line);
            if let Some(col) = target.column {
                let _ = write!(spec, ":{col}");
            }
            cmd.args(["--goto", &spec]);
            return;
        }
    }
    cmd.arg(&target.path);
}

/// Why an [`open_in_editor`] call could not be satisfied. `code()` maps each to
/// a standard JSON-RPC error code (PROTOCOL §9: no custom codes — server-side
/// conditions are `-32602`/`-32603` with a descriptive message).
#[derive(Debug)]
pub(crate) enum OpenInEditorError {
    /// `editorId` / `path` was missing or empty, or the editor id is unknown to
    /// the current platform's `host.listInstalledEditors` catalog.
    InvalidParams(String),
    /// The editor is known but not installed on the daemon host (`installed:false`).
    NotInstalled(String),
    /// `hasDisplay=false` on the daemon host and the launch needs a display.
    Headless(String),
    /// The host launcher failed (the local path).
    Launcher(String),
    /// The FE-served reverse RPC failed / timed out (the remote path).
    Proxy(String),
}

impl OpenInEditorError {
    /// JSON-RPC 2.0 numeric error code for this condition (PROTOCOL §9).
    pub fn code(&self) -> i32 {
        match self {
            OpenInEditorError::InvalidParams(_) => -32602,
            OpenInEditorError::NotInstalled(_)
            | OpenInEditorError::Headless(_)
            | OpenInEditorError::Launcher(_)
            | OpenInEditorError::Proxy(_) => -32603,
        }
    }
}

impl fmt::Display for OpenInEditorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OpenInEditorError::InvalidParams(m)
            | OpenInEditorError::NotInstalled(m)
            | OpenInEditorError::Headless(m)
            | OpenInEditorError::Launcher(m)
            | OpenInEditorError::Proxy(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for OpenInEditorError {}

/// Open `path` in `editor_id` on the *user's* machine (§5.14). On a local
/// connection the daemon resolves the editor against the current platform's
/// `host.listInstalledEditors` catalog (`editors` — the raw payload from
/// [`host_ops::list_installed_editors_op`]) and launches it directly via
/// `launcher`; a headless local host returns a clear warning instead of a
/// silent failure. On a remote connection the intent is dispatched to the
/// connected frontend as an FE-served reverse RPC (`host.openInEditor`) so the
/// editor opens on the user's laptop (mirroring `host.openExternal`).
#[expect(clippy::too_many_arguments)]
pub(crate) async fn open_in_editor(
    editor_id: &str,
    path: &str,
    line: Option<u32>,
    column: Option<u32>,
    is_local: bool,
    has_display: bool,
    editors: &Value,
    launcher: &dyn EditorLauncher,
    reverse: &ReverseChannel,
) -> Result<(), OpenInEditorError> {
    if editor_id.is_empty() {
        return Err(OpenInEditorError::InvalidParams(
            "Missing required parameter: editorId".to_string(),
        ));
    }
    if path.is_empty() {
        return Err(OpenInEditorError::InvalidParams(
            "Missing required parameter: path".to_string(),
        ));
    }
    if is_local {
        if !has_display {
            return Err(OpenInEditorError::Headless(format!(
                "host is headless (hasDisplay=false); cannot launch '{editor_id}' on the daemon host — connect a client with a display"
            )));
        }
        let resolved =
            ResolvedEditor::from_editors_payload(editor_id, editors).ok_or_else(|| {
                OpenInEditorError::InvalidParams(format!("unknown editorId: {editor_id}"))
            })?;
        if !resolved.installed {
            return Err(OpenInEditorError::NotInstalled(format!(
                "editor '{editor_id}' is not installed on the daemon host"
            )));
        }
        let target = EditorTarget {
            path: path.to_string(),
            line,
            column,
        };
        return launcher
            .launch(&resolved, &target)
            .map_err(OpenInEditorError::Launcher);
    }
    let mut params = Map::new();
    params.insert("editorId".to_string(), json!(editor_id));
    params.insert("path".to_string(), json!(path));
    if let Some(l) = line {
        params.insert("line".to_string(), json!(l));
    }
    if let Some(c) = column {
        params.insert("column".to_string(), json!(c));
    }
    reverse
        .request(
            "host.openInEditor",
            Value::Object(params),
            DEFAULT_REVERSE_TIMEOUT,
        )
        .await
        .map(|_| ())
        .map_err(|e| OpenInEditorError::Proxy(e.message))
}

/// Present an "open with…" application chooser for `path` to the user.
/// Injected so the local path is unit-testable without launching a real OS
/// chooser dialog.
#[cfg(test)]
pub(crate) trait AppPicker: Send + Sync {
    /// Prompt the user for the application to open `path` with. Returns
    /// `Ok(Some(applicationId))` on selection, `Ok(None)` when the user
    /// cancelled / the daemon host has no local chooser, or `Err(message)`
    /// when the picker itself failed.
    fn pick(&self, path: &str) -> Result<Option<String>, String>;
}

/// Default local app picker: returns `Ok(None)` because the daemon has no
/// display-less way to present an "open with…" dialog. On a local connection
/// with a display, callers can inject a native picker; otherwise clients
/// gate the UI on `host.status.hasDisplay` and let the FE-served reverse RPC
/// (`host.pickApplication`) present the chooser on the user's machine.
#[cfg(test)]
pub(crate) struct NoopAppPicker;

#[cfg(test)]
impl AppPicker for NoopAppPicker {
    fn pick(&self, _path: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
}

/// Why a [`pick_application`] call could not be satisfied. `code()` maps each
/// to a standard JSON-RPC error code (PROTOCOL §9).
#[cfg(test)]
#[derive(Debug)]
pub(crate) enum PickApplicationError {
    /// `path` was missing or empty.
    InvalidPath(String),
    /// The host picker failed (the local path).
    Picker(String),
    /// The FE-served reverse RPC failed / timed out (the remote path).
    Proxy(String),
}

#[cfg(test)]
impl PickApplicationError {
    /// JSON-RPC 2.0 numeric error code for this condition (PROTOCOL §9).
    pub fn code(&self) -> i32 {
        match self {
            PickApplicationError::InvalidPath(_) => -32602,
            PickApplicationError::Picker(_) | PickApplicationError::Proxy(_) => -32603,
        }
    }
}

#[cfg(test)]
impl fmt::Display for PickApplicationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PickApplicationError::InvalidPath(m)
            | PickApplicationError::Picker(m)
            | PickApplicationError::Proxy(m) => f.write_str(m),
        }
    }
}

#[cfg(test)]
impl std::error::Error for PickApplicationError {}

/// Present the "open with…" chooser for `path` on the *user's* machine
/// (§5.14). On a local connection the daemon invokes `picker` directly; the
/// default [`NoopAppPicker`] returns `Ok(None)` because a display-less daemon
/// cannot show a native chooser. On a remote connection the intent is
/// dispatched to the connected frontend as an FE-served reverse RPC
/// (`host.pickApplication`) so the chooser appears on the user's laptop; the
/// client's `{ applicationId? }` reply is echoed back verbatim.
#[cfg(test)]
pub(crate) async fn pick_application(
    path: &str,
    is_local: bool,
    picker: &dyn AppPicker,
    reverse: &ReverseChannel,
) -> Result<Option<String>, PickApplicationError> {
    if path.is_empty() {
        return Err(PickApplicationError::InvalidPath(
            "Missing required parameter: path".to_string(),
        ));
    }
    if is_local {
        return picker.pick(path).map_err(PickApplicationError::Picker);
    }
    let result = reverse
        .request(
            "host.pickApplication",
            json!({ "path": path }),
            DEFAULT_REVERSE_TIMEOUT,
        )
        .await
        .map_err(|e| PickApplicationError::Proxy(e.message))?;
    let app_id = result
        .get("applicationId")
        .and_then(Value::as_str)
        .map(str::to_string);
    Ok(app_id)
}

#[cfg(test)]
mod tests;
