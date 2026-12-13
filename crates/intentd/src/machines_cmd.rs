//! `intentd machines`: list and copy-transfer all runners (exposed machines,
//! cloud entries, runner order/strategy) and saved hosts to another connected
//! machine.

use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use clap::Subcommand;
use serde_json::{json, Value};

use intent_transport::node_link::{
    CertificatePin, ExecutorToken, NodeEndpoint, TailcatRoute, WssRpcClient,
};

const RPC_TIMEOUT: Duration = Duration::from_secs(60);
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(180);

#[derive(Debug, Subcommand)]
pub(crate) enum MachinesAction {
    /// List this host's saved hosts, exposed runners, cloud entries, and runner order.
    List {
        /// Print raw JSON instead of tables.
        #[arg(long)]
        json: bool,
    },
    /// Copy all runners (exposed machines, cloud entries, order/strategy) and saved
    /// hosts to another connected machine. Source keeps everything unchanged.
    Transfer {
        /// Target machine: a saved host name or id, or an `intent://pair?v=1&...` URI.
        target: String,
        /// Show what would be transferred without minting invites or writing to target.
        #[arg(long)]
        dry_run: bool,
        /// Transfer runners, cloud entries, and runner order only (skip saved hosts).
        #[arg(long, conflicts_with = "hosts_only")]
        runners_only: bool,
        /// Transfer saved hosts only (skip runners, cloud entries, and runner order).
        #[arg(long, conflicts_with = "runners_only")]
        hosts_only: bool,
        /// Print JSON output.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Clone)]
struct TargetConnection {
    id: Option<String>,
    label: String,
    hosts: Vec<String>,
    port: u16,
    fingerprint: String,
    tc_address: Option<String>,
    token: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TransferScope {
    All,
    RunnersOnly,
    HostsOnly,
}

struct TransferOpts {
    dry_run: bool,
    scope: TransferScope,
    as_json: bool,
}

pub(crate) async fn run(socket: &Path, action: MachinesAction) -> ExitCode {
    match action {
        MachinesAction::List { json } => run_list(socket, json).await,
        MachinesAction::Transfer {
            target,
            dry_run,
            runners_only,
            hosts_only,
            json,
        } => {
            let scope = if runners_only {
                TransferScope::RunnersOnly
            } else if hosts_only {
                TransferScope::HostsOnly
            } else {
                TransferScope::All
            };
            run_transfer(
                socket,
                &target,
                TransferOpts {
                    dry_run,
                    scope,
                    as_json: json,
                },
            )
            .await
        }
    }
}

async fn local_call(socket: &Path, method: &str, params: Value) -> Result<Value, String> {
    let response = crate::rpc_call(socket, method, params)
        .await
        .map_err(|_| format!("intentd is not reachable at {}", socket.display()))?;
    if let Some(error) = response.get("error") {
        let message = error["message"].as_str().unwrap_or("unknown error");
        return Err(format!("{method} failed: {message}"));
    }
    Ok(response.get("result").cloned().unwrap_or(Value::Null))
}

async fn run_list(socket: &Path, as_json: bool) -> ExitCode {
    let saved_hosts = match local_call(socket, "savedHosts.list", json!({})).await {
        Ok(res) => res["hosts"].as_array().cloned().unwrap_or_default(),
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };
    let runners = local_call(socket, "remoteMachines.list", json!({}))
        .await
        .ok()
        .and_then(|res| res["machines"].as_array().cloned())
        .unwrap_or_default();
    let cloud = local_call(socket, "cloudMachines.list", json!({}))
        .await
        .ok()
        .and_then(|res| res["providers"].as_array().cloned())
        .unwrap_or_default();
    let order = local_call(socket, "remoteMachines.order", json!({}))
        .await
        .ok()
        .unwrap_or_else(|| json!({}));

    if as_json {
        let payload = json!({
            "savedHosts": saved_hosts,
            "runners": runners,
            "cloudEntries": cloud,
            "order": order.get("order").cloned().unwrap_or_else(|| json!([])),
            "strategy": order.get("strategy").cloned().unwrap_or_else(|| json!("order")),
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".into())
        );
        return ExitCode::SUCCESS;
    }

    println!("Saved hosts ({}):", saved_hosts.len());
    if saved_hosts.is_empty() {
        println!("  (none)");
    } else {
        for host in &saved_hosts {
            let label = host["label"].as_str().unwrap_or("");
            let id = host["id"].as_str().unwrap_or("");
            let addr = host["host"].as_str().unwrap_or("");
            let port = host["port"].as_u64().unwrap_or(0);
            let tc = host["tcAddress"].as_str();
            let route = if addr.is_empty() {
                tc.unwrap_or("tunnel").to_owned()
            } else {
                format!("{addr}:{port}")
            };
            println!("  - {label} [{id}] ({route})");
        }
    }

    println!("\nRunners ({}):", runners.len());
    if runners.is_empty() {
        println!("  (none)");
    } else {
        for runner in &runners {
            let name = runner["name"].as_str().unwrap_or("");
            let id = runner["id"].as_str().unwrap_or("");
            let state = runner["state"].as_str().unwrap_or("unknown");
            println!("  - {name} [{id}] ({state})");
        }
    }

    println!("\nCloud entries ({}):", cloud.len());
    if cloud.is_empty() {
        println!("  (none)");
    } else {
        for entry in &cloud {
            let name = entry["name"].as_str().unwrap_or("");
            let provider = entry["provider"].as_str().unwrap_or("e2b");
            let state = entry["state"].as_str().unwrap_or("ready");
            println!("  - {name} ({provider}, {state})");
        }
    }

    if let Some(strategy) = order["strategy"].as_str() {
        println!("\nRunner strategy: {strategy}");
    }
    ExitCode::SUCCESS
}

fn normalized_fp_hex(fp: &str) -> Option<String> {
    let hex: String = fp
        .chars()
        .filter(char::is_ascii_hexdigit)
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if hex.is_empty() {
        None
    } else {
        Some(hex)
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            ) {
                if let Ok(byte) = u8::try_from(hi * 16 + lo) {
                    out.push(byte);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_pair_uri(uri: &str) -> Result<TargetConnection, String> {
    let query = uri
        .trim()
        .strip_prefix("intent://pair?")
        .ok_or_else(|| "not a valid intent://pair?v=1&... URI".to_owned())?;
    let mut version = None;
    let mut hosts = Vec::new();
    let mut port: Option<u16> = None;
    let mut fp = String::new();
    let mut token = String::new();
    let mut tc = None;

    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        let val = percent_decode(v);
        match k {
            "v" => version = Some(val),
            "host" => {
                for h in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    hosts.push(h.to_owned());
                }
            }
            "port" => port = val.parse::<u16>().ok().filter(|p| *p > 0),
            "fp" => fp = val,
            "token" => token = val,
            "tc" if !val.trim().is_empty() => tc = Some(val.trim().to_owned()),
            _ => {}
        }
    }
    if version.as_deref() != Some("1") {
        return Err("unsupported intent://pair version (expected v=1)".into());
    }
    let port = port.ok_or_else(|| "intent://pair URI is missing a valid port".to_owned())?;
    if fp.trim().is_empty() {
        return Err("intent://pair URI is missing certificate fingerprint (fp)".into());
    }
    if token.is_empty() {
        return Err("intent://pair URI is missing bearer token".into());
    }
    if hosts.is_empty() && tc.is_none() {
        return Err("intent://pair URI has neither host nor tc route".into());
    }
    let label = hosts
        .first()
        .cloned()
        .or_else(|| tc.clone())
        .unwrap_or_else(|| "target".into());
    Ok(TargetConnection {
        id: None,
        label,
        hosts,
        port,
        fingerprint: fp,
        tc_address: tc,
        token,
    })
}

async fn resolve_target(
    socket: &Path,
    target: &str,
    include_hosts: bool,
) -> Result<(TargetConnection, Vec<Value>), String> {
    let is_pair_uri = target.trim().starts_with("intent://pair?");
    if is_pair_uri && !include_hosts {
        let conn = parse_pair_uri(target)?;
        return Ok((conn, Vec::new()));
    }

    let exported = local_call(socket, "savedHosts.exportSecrets", json!({})).await?;
    let saved_with_tokens = exported
        .get("hosts")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| "savedHosts.exportSecrets returned an unexpected payload".to_owned())?;

    if is_pair_uri {
        let conn = parse_pair_uri(target)?;
        return Ok((conn, saved_with_tokens));
    }

    let needle = target.trim();
    let matched = saved_with_tokens.iter().find(|row| {
        row["id"].as_str() == Some(needle)
            || row["label"]
                .as_str()
                .is_some_and(|l| l.eq_ignore_ascii_case(needle))
    });
    let Some(row) = matched else {
        return Err(format!(
            "No saved host matches \"{needle}\". Run `intentd machines list` to see saved hosts, or pass an `intent://pair?v=1&...` URI."
        ));
    };

    let mut hosts: Vec<String> = row["hosts"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    if let Some(primary) = row["host"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !hosts.iter().any(|h| h.eq_ignore_ascii_case(primary)) {
            hosts.insert(0, primary.to_owned());
        }
    }
    let port = row["port"]
        .as_u64()
        .and_then(|p| u16::try_from(p).ok())
        .filter(|p| *p > 0)
        .ok_or_else(|| format!("Saved host \"{needle}\" has no valid port."))?;
    let fingerprint = row["fingerprint"].as_str().unwrap_or("").to_owned();
    if fingerprint.trim().is_empty() {
        return Err(format!(
            "Saved host \"{needle}\" has no pinned certificate fingerprint."
        ));
    }
    let token = row["token"].as_str().unwrap_or("").to_owned();
    if token.is_empty() {
        return Err(format!(
            "Saved host \"{needle}\" has no stored bearer token."
        ));
    }
    let tc_address = row["tcAddress"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    Ok((
        TargetConnection {
            id: row["id"].as_str().map(str::to_owned),
            label: row["label"].as_str().unwrap_or(needle).to_owned(),
            hosts,
            port,
            fingerprint,
            tc_address,
            token,
        },
        saved_with_tokens,
    ))
}

async fn connect_target(target: &TargetConnection) -> Result<WssRpcClient, String> {
    let pin = CertificatePin::parse(&target.fingerprint)
        .map_err(|e| format!("Invalid target certificate fingerprint: {e}"))?;
    let token = ExecutorToken::new(target.token.clone())
        .map_err(|e| format!("Invalid target bearer token: {e}"))?;
    let mut last_error = None;

    for host in &target.hosts {
        let formatted_host = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]")
        } else {
            host.clone()
        };
        let url = format!("wss://{formatted_host}:{}", target.port);
        let endpoint = NodeEndpoint::direct(url, pin, token.clone());
        match WssRpcClient::connect(&endpoint).await {
            Ok(client) => return Ok(client),
            Err(err) => last_error = Some(format!("{host}:{}: {err}", target.port)),
        }
    }

    if let Some(tc) = &target.tc_address {
        let bin = intent_core::tailcat::resolve_tailcat_bin();
        let endpoint = NodeEndpoint::via_tailcat(
            TailcatRoute {
                bin,
                address: tc.clone(),
            },
            target.port,
            pin,
            token,
        );
        match WssRpcClient::connect(&endpoint).await {
            Ok(client) => return Ok(client),
            Err(err) => last_error = Some(format!("tailcat({tc}): {err}")),
        }
    }

    Err(format!(
        "Could not connect to target machine \"{}\": {}",
        target.label,
        last_error.unwrap_or_else(|| "no reachable route".into())
    ))
}

async fn remote_call(
    client: &mut WssRpcClient,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Value, String> {
    let response = client
        .call(method, params, timeout)
        .await
        .map_err(|e| format!("remote {method} failed: {e}"))?;
    if let Some(error) = response.get("error") {
        let message = error["message"].as_str().unwrap_or("unknown error");
        return Err(format!("remote {method} failed: {message}"));
    }
    Ok(response.get("result").cloned().unwrap_or(Value::Null))
}

async fn run_transfer(socket: &Path, target_arg: &str, opts: TransferOpts) -> ExitCode {
    let TransferOpts {
        dry_run,
        scope,
        as_json,
    } = opts;
    let runners_only = scope == TransferScope::RunnersOnly;
    let hosts_only = scope == TransferScope::HostsOnly;
    let (target, all_saved_hosts) = match resolve_target(socket, target_arg, !runners_only).await {
        Ok(res) => res,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let mut client = match connect_target(&target).await {
        Ok(c) => c,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let hello = match remote_call(
        &mut client,
        "client.hello",
        json!({
            "clientName": "intentd-cli",
            "clientVersion": env!("CARGO_PKG_VERSION"),
            "protocolVersion": intent_transport::PROTOCOL_VERSION,
        }),
        RPC_TIMEOUT,
    )
    .await
    {
        Ok(res) => res,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let supports_transfer = hello["server"]["capabilities"]["machineTransfer"].as_u64() == Some(1);
    if !supports_transfer {
        eprintln!(
            "error: Target machine \"{}\" does not support machine transfer yet. Update Intent on that machine first.",
            target.label
        );
        return ExitCode::FAILURE;
    }

    let backend_info = match remote_call(
        &mut client,
        "remoteMachines.backendInfo",
        json!({}),
        RPC_TIMEOUT,
    )
    .await
    {
        Ok(res) => res,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };
    let target_backend_id = backend_info["backendId"].as_str().unwrap_or("").to_owned();
    let target_backend_name = backend_info["backendName"]
        .as_str()
        .unwrap_or(&target.label)
        .to_owned();
    let target_fp = backend_info["fingerprint"]
        .as_str()
        .and_then(normalized_fp_hex)
        .or_else(|| normalized_fp_hex(&target.fingerprint));

    let hosts_to_send: Vec<Value> = if runners_only {
        Vec::new()
    } else {
        all_saved_hosts
            .into_iter()
            .filter(|row| {
                if target.id.is_some() && row["id"].as_str() == target.id.as_deref() {
                    return false;
                }
                if let (Some(tfp), Some(rfp)) = (
                    target_fp.as_deref(),
                    row["fingerprint"].as_str().and_then(normalized_fp_hex),
                ) {
                    if tfp == rfp {
                        return false;
                    }
                }
                true
            })
            .collect()
    };

    if dry_run {
        let export = if hosts_only {
            json!({ "runners": [], "cloudEntries": [], "order": [], "strategy": "order" })
        } else {
            match local_call(
                socket,
                "remoteMachines.transferExport",
                json!({
                    "targetBackendId": target_backend_id,
                    "targetBackendName": target_backend_name,
                    "includeInvites": false,
                }),
            )
            .await
            {
                Ok(res) => res,
                Err(err) => {
                    eprintln!("error: {err}");
                    return ExitCode::FAILURE;
                }
            }
        };
        let sanitized_hosts: Vec<Value> = hosts_to_send
            .iter()
            .map(|h| {
                let mut cloned = h.clone();
                if let Some(obj) = cloned.as_object_mut() {
                    obj.remove("token");
                }
                cloned
            })
            .collect();
        let preview = json!({
            "dryRun": true,
            "target": { "id": target_backend_id, "name": target_backend_name },
            "runners": export["runners"],
            "cloudEntries": export["cloudEntries"],
            "order": export["order"],
            "strategy": export["strategy"],
            "roles": export["roles"],
            "savedHosts": sanitized_hosts,
        });
        if as_json {
            println!(
                "{}",
                serde_json::to_string_pretty(&preview).unwrap_or_else(|_| "{}".into())
            );
        } else {
            println!("Dry run — would copy to \"{target_backend_name}\":");
            println!(
                "  Runners:       {}",
                export["runners"].as_array().map_or(0, Vec::len)
            );
            println!(
                "  Cloud entries: {}",
                export["cloudEntries"].as_array().map_or(0, Vec::len)
            );
            println!("  Saved hosts:   {}", sanitized_hosts.len());
            if let Some(s) = export["strategy"].as_str() {
                println!("  Strategy:      {s}");
            }
            if let Some(count) = export["roles"].as_array().map(Vec::len).filter(|n| *n > 0) {
                println!("  Roles:         {count}");
            }
        }
        return ExitCode::SUCCESS;
    }

    let mut pre_failed_runners = Vec::new();
    let mut ready_runners = Vec::new();
    let mut cloud_entries = Vec::new();
    let mut order = Value::Null;
    let mut strategy = Value::Null;
    let mut roles = Value::Null;

    if !hosts_only {
        let export = match local_call(
            socket,
            "remoteMachines.transferExport",
            json!({
                "targetBackendId": target_backend_id,
                "targetBackendName": target_backend_name,
                "includeInvites": true,
            }),
        )
        .await
        {
            Ok(res) => res,
            Err(err) => {
                eprintln!("error: {err}");
                return ExitCode::FAILURE;
            }
        };
        for runner in export["runners"].as_array().into_iter().flatten() {
            if runner["status"].as_str() == Some("ready") {
                ready_runners.push(json!({
                    "id": runner["id"],
                    "name": runner["name"],
                    "inviteUri": runner["inviteUri"],
                }));
            } else {
                pre_failed_runners.push(json!({
                    "id": runner["id"],
                    "name": runner["name"],
                    "status": runner["status"],
                    "error": runner.get("error").cloned().unwrap_or(Value::Null),
                }));
            }
        }
        cloud_entries = export["cloudEntries"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        order = export.get("order").cloned().unwrap_or(Value::Null);
        strategy = export.get("strategy").cloned().unwrap_or(Value::Null);
        roles = export.get("roles").cloned().unwrap_or(Value::Null);
    }

    let mut import_params = serde_json::Map::new();
    if !hosts_only {
        import_params.insert("runners".into(), Value::Array(ready_runners));
        import_params.insert("cloudEntries".into(), Value::Array(cloud_entries));
        if order.is_array() {
            import_params.insert("order".into(), order);
        }
        if strategy.is_string() {
            import_params.insert("strategy".into(), strategy);
        }
        if roles.is_array() {
            import_params.insert("roles".into(), roles);
        }
    }
    if !runners_only {
        import_params.insert("savedHosts".into(), Value::Array(hosts_to_send));
    }

    let import_result = match remote_call(
        &mut client,
        "remoteMachines.transferImport",
        Value::Object(import_params),
        TRANSFER_TIMEOUT,
    )
    .await
    {
        Ok(res) => res,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let mut all_runner_outcomes = pre_failed_runners;
    if let Some(imported) = import_result["runners"].as_array() {
        all_runner_outcomes.extend(imported.iter().cloned());
    }
    let cloud_outcomes = import_result["cloudEntries"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let saved_host_outcomes = import_result["savedHosts"]["items"]
        .as_array()
        .cloned()
        .unwrap_or_default();

    let summary = json!({
        "target": { "id": target_backend_id, "name": target_backend_name },
        "runners": all_runner_outcomes,
        "cloudEntries": cloud_outcomes,
        "orderApplied": import_result["orderApplied"].as_bool().unwrap_or(false),
        "strategyApplied": import_result["strategyApplied"].as_bool().unwrap_or(false),
        "rolesApplied": import_result["rolesApplied"].as_bool().unwrap_or(false),
        "savedHosts": saved_host_outcomes,
    });

    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&summary).unwrap_or_else(|_| "{}".into())
        );
    } else {
        println!("Transferred machines to \"{target_backend_name}\":");
        if !hosts_only {
            println!("\nRunners:");
            if all_runner_outcomes.is_empty() {
                println!("  (none)");
            } else {
                for item in &all_runner_outcomes {
                    let name = item["name"].as_str().unwrap_or("");
                    let status = item["status"].as_str().unwrap_or("unknown");
                    if let Some(err) = item["error"].as_str().filter(|s| !s.is_empty()) {
                        println!("  - {name}: {status} ({err})");
                    } else {
                        println!("  - {name}: {status}");
                    }
                }
            }
            println!("\nCloud entries:");
            if cloud_outcomes.is_empty() {
                println!("  (none)");
            } else {
                for item in &cloud_outcomes {
                    let name = item["name"].as_str().unwrap_or("");
                    let provider = item["provider"].as_str().unwrap_or("");
                    let status = item["status"].as_str().unwrap_or("unknown");
                    if let Some(err) = item["error"].as_str().filter(|s| !s.is_empty()) {
                        println!("  - {name} ({provider}): {status} ({err})");
                    } else {
                        println!("  - {name} ({provider}): {status}");
                    }
                }
            }
            if import_result["orderApplied"].as_bool() == Some(true)
                || import_result["strategyApplied"].as_bool() == Some(true)
                || import_result["rolesApplied"].as_bool() == Some(true)
            {
                println!("\nRunner order, strategy, and roles copied.");
            }
        }
        if !runners_only {
            println!("\nSaved hosts:");
            if saved_host_outcomes.is_empty() {
                println!("  (none)");
            } else {
                for item in &saved_host_outcomes {
                    let label = item["label"].as_str().unwrap_or("");
                    let status = item["status"].as_str().unwrap_or("unknown");
                    if let Some(err) = item["error"].as_str().filter(|s| !s.is_empty()) {
                        println!("  - {label}: {status} ({err})");
                    } else {
                        println!("  - {label}: {status}");
                    }
                }
            }
        }
    }

    let any_failed = all_runner_outcomes
        .iter()
        .chain(cloud_outcomes.iter())
        .chain(saved_host_outcomes.iter())
        .any(|item| {
            matches!(
                item["status"].as_str(),
                Some("failed" | "unreachable" | "revoked" | "update-required")
            )
        });
    if any_failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
