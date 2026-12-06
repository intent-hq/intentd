//! The local runner (nodes.md "Local runners"): a second intentd on this
//! computer, with its own data folder under the backend's, listening on
//! loopback only and paired once as an ordinary exposed machine. An agent
//! that asks for its own checkout (`isolated: true`) where it would run on
//! "This computer" runs there: as on any machine, each agent gets its own
//! checkout. It runs as this computer's user, so the providers' sign-ins
//! work there too.
//!
//! The backend starts it on first use and at its own start when one is
//! paired, and stops it when it closes its links. A runner that still
//! answers (left by a backend that did not stop cleanly) is reused.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use intent_core::placement::{
    AgentPlacement, MachineRef, PlacementUnavailable, PlacementUnavailableReason,
    PlatformAvailability,
};
use intent_core::{Error, Result};
use intent_services::feature_api::Services;

use crate::methods::AddParams;
use crate::RemoteFeature;

/// The runner's folder under the backend's data dir.
pub(crate) const DIR: &str = "local-runner";
/// The runner's name in the machine list.
pub(crate) const NAME: &str = "This computer (isolated)";
/// The runner's machine id, once paired.
const SAVED: &str = "runner.json";
/// Longest wait for a started runner to listen.
const START_WAIT: Duration = Duration::from_secs(60);
/// Test seam: a shorter start wait, in seconds.
const START_WAIT_ENV: &str = "INTENTD_LOCAL_RUNNER_WAIT_SECS";
/// This daemon's own files, port and credentials: the runner must not
/// inherit them.
const OWN_ENV: &[&str] = &[
    "INTENTD_CONFIG",
    "INTENTD_TCP_PORT",
    "INTENTD_SECRETS_FILE",
    "INTENTD_UPDATE_RESTART",
    "INTENTD_SITTER_IDLE_RESTART",
    "INTENTD_AUTH_TOKEN",
    "INTENTD_SPECIALISTS_DIR",
];

/// The runner of one backend: its folder (set at daemon start, regular
/// mode only) and its process, when this backend started it.
#[derive(Default)]
pub(crate) struct LocalRunner {
    dir: std::sync::Mutex<Option<PathBuf>>,
    process: tokio::sync::Mutex<Option<tokio::process::Child>>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Saved {
    node_id: String,
}

impl LocalRunner {
    pub(crate) fn configure(&self, data_dir: &Path) {
        *crate::lock(&self.dir) = Some(data_dir.join(DIR));
    }

    fn dir(&self) -> Option<PathBuf> {
        crate::lock(&self.dir).clone()
    }

    /// The paired runner's machine id, without starting it.
    pub(crate) fn paired(&self) -> Option<String> {
        read_saved(&self.dir()?).map(|saved| saved.node_id)
    }

    /// Stop the runner this backend started, without waiting.
    pub(crate) fn stop(&self) {
        if let Ok(mut process) = self.process.try_lock() {
            if let Some(child) = process.as_mut() {
                let _ = child.start_kill();
            }
            *process = None;
        }
    }
}

/// Start the runner unless it answers, and pair it unless it is already one
/// of this backend's machines (on its current port). Returns its machine
/// id, or `None` where this backend has no runner (an orchestrator, a node).
///
/// # Errors
///
/// `placement-unavailable` `machine-unreachable` naming the runner when it
/// does not start or pair, so a walk tries the next row.
pub(crate) async fn ensure(feature: &RemoteFeature, svc: &Services) -> Result<Option<String>> {
    let Some(dir) = feature.local_runner.dir() else {
        return Ok(None);
    };
    let mut process = feature.local_runner.process.lock().await;
    let ready = async {
        // `intentd call` on a folder with no runner writes default settings
        // (listener off), which `prepare` would then keep: ask only a runner
        // that has a socket.
        let running = if dir.join("intentd.sock").exists() {
            call(&dir, "system.status", None).await
        } else {
            Err(Error::Internal("the runner is not running".into()))
        };
        let status = match running {
            Ok(status) if port_of(&status).is_some() => status,
            _ => {
                prepare(&dir)?;
                *process = Some(spawn(&dir)?);
                wait_listening(&dir, process.as_mut()).await?
            }
        };
        pair(feature, svc, &dir, &status).await
    };
    ready.await.map(Some).map_err(|error| {
        tracing::warn!(%error, "local runner: could not start or pair it");
        unavailable(&error)
    })
}

/// The runner's folder, workspaces folder and first settings: a loopback
/// listener on a free port. Existing settings are kept.
fn prepare(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir.join("workspaces")).map_err(io("create its folder"))?;
    let config = dir.join("config.toml");
    if config.exists() {
        return Ok(());
    }
    let port = std::net::TcpListener::bind(("127.0.0.1", 0))
        .and_then(|listener| listener.local_addr())
        .map_err(io("choose a port"))?
        .port();
    std::fs::write(
        &config,
        format!(
            "[server]\nbindAddress = \"127.0.0.1\"\n\n[server.wsApi]\nenabled = true\nport = {port}\n"
        ),
    )
    .map_err(io("write its settings"))
}

fn spawn(dir: &Path) -> Result<tokio::process::Child> {
    let exe = std::env::current_exe().map_err(io("find intentd"))?;
    let log = std::fs::File::create(dir.join("serve.log")).map_err(io("open its log"))?;
    let mut command = tokio::process::Command::new(exe);
    command
        .arg("serve")
        .env("INTENTD_DATA_DIR", dir)
        .env("INTENTD_WORKSPACES_DIR", dir.join("workspaces"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(log)
        .kill_on_drop(true);
    for name in OWN_ENV {
        command.env_remove(name);
    }
    command.spawn().map_err(io("start intentd serve"))
}

/// Poll the runner's `system.status` until its listener has a port.
async fn wait_listening(
    dir: &Path,
    mut process: Option<&mut tokio::process::Child>,
) -> Result<Value> {
    let wait = std::env::var(START_WAIT_ENV)
        .ok()
        .and_then(|secs| secs.parse::<u64>().ok())
        .map_or(START_WAIT, Duration::from_secs);
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        if dir.join("intentd.sock").exists() {
            if let Ok(status) = call(dir, "system.status", None).await {
                if port_of(&status).is_some() {
                    return Ok(status);
                }
            }
        }
        if let Some(Ok(Some(exit))) = process.as_mut().map(|child| child.try_wait()) {
            return Err(Error::Internal(format!(
                "the runner's intentd exited ({exit}): {}",
                log_tail(dir)
            )));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::Internal(format!(
                "the runner's intentd did not listen within {}s: {}",
                wait.as_secs(),
                log_tail(dir)
            )));
        }
        // timing-guard: poll interval while the runner starts; it reports
        // readiness only on its own socket.
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Make the runner one of this backend's machines, on the port it listens
/// on now: kept as it is, its route refreshed with the saved credential,
/// or minted and added.
async fn pair(
    feature: &RemoteFeature,
    svc: &Services,
    dir: &Path,
    status: &Value,
) -> Result<String> {
    let port = port_of(status)
        .ok_or_else(|| Error::Internal("the runner reports no port".into()))?;
    let fingerprint = status["fingerprint"].as_str().unwrap_or_default().to_owned();
    if let Some(saved) = read_saved(dir) {
        if let Some(row) = svc.store().get_exposed_machine(&saved.node_id).await? {
            if row.port == port && row.fingerprint == fingerprint {
                return Ok(saved.node_id);
            }
            if let Some(token) = svc.load_remote_machine_token(&row.id).await? {
                crate::methods::add_machine(
                    feature,
                    svc,
                    AddParams {
                        machine_id: row.id.clone(),
                        name: row.name.clone(),
                        hosts: vec!["127.0.0.1".into()],
                        port,
                        tc_address: None,
                        fingerprint,
                        credential_id: row.credential_id.as_str().to_owned(),
                        token,
                    },
                    None,
                )
                .await?;
                return Ok(saved.node_id);
            }
        }
    }
    let backend_id = svc.store().daemon_id().await?;
    let backend_name = crate::methods::backend_name(svc).await;
    let minted = call(
        dir,
        "executor.mint",
        Some(json!({ "backendId": backend_id, "backendName": backend_name })),
    )
    .await?;
    let text = |value: &Value| value.as_str().filter(|s| !s.is_empty()).map(str::to_owned);
    let (Some(machine_id), Some(credential_id), Some(token)) = (
        text(&minted["machine"]["daemonId"]),
        text(&minted["credentialId"]),
        text(&minted["token"]),
    ) else {
        return Err(Error::Internal("the runner's mint result is incomplete".into()));
    };
    let fingerprint = text(&minted["machine"]["fingerprint"]).unwrap_or(fingerprint);
    crate::methods::add_machine(
        feature,
        svc,
        AddParams {
            machine_id: machine_id.clone(),
            name: NAME.into(),
            hosts: vec!["127.0.0.1".into()],
            port,
            tc_address: None,
            fingerprint,
            credential_id,
            token,
        },
        None,
    )
    .await?;
    let saved = serde_json::to_vec(&Saved {
        node_id: machine_id.clone(),
    })
    .map_err(|e| Error::Internal(e.to_string()))?;
    std::fs::write(dir.join(SAVED), saved).map_err(io("save its machine id"))?;
    Ok(machine_id)
}

/// `intentd call <method>` on the runner's own socket (its owner seat):
/// the result, or the error it printed.
async fn call(dir: &Path, method: &str, params: Option<Value>) -> Result<Value> {
    let exe = std::env::current_exe().map_err(io("find intentd"))?;
    let mut command = tokio::process::Command::new(exe);
    command
        .arg("call")
        .arg(method)
        .env("INTENTD_DATA_DIR", dir)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    for name in OWN_ENV {
        command.env_remove(name);
    }
    if let Some(params) = params {
        command.arg("--params").arg(params.to_string());
    }
    let output = tokio::time::timeout(Duration::from_secs(30), command.output())
        .await
        .map_err(|_| Error::Internal(format!("the runner's {method} timed out")))?
        .map_err(io("call it"))?;
    if !output.status.success() {
        return Err(Error::Internal(format!(
            "the runner's {method} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    serde_json::from_slice(&output.stdout)
        .map_err(|_| Error::Internal(format!("the runner's {method} printed no JSON")))
}

fn port_of(status: &Value) -> Option<u16> {
    status["port"]
        .as_u64()
        .and_then(|port| u16::try_from(port).ok())
        .filter(|port| *port != 0)
}

fn read_saved(dir: &Path) -> Option<Saved> {
    serde_json::from_slice(&std::fs::read(dir.join(SAVED)).ok()?).ok()
}

/// The runner log's last warnings and errors, for a start failure.
fn log_tail(dir: &Path) -> String {
    let log = std::fs::read_to_string(dir.join("serve.log")).unwrap_or_default();
    let lines: Vec<&str> = log
        .lines()
        .filter(|line| line.contains(" WARN ") || line.contains(" ERROR "))
        .collect();
    let tail = lines[lines.len().saturating_sub(3)..].join(" | ");
    if tail.is_empty() {
        "no warnings logged".into()
    } else {
        tail.chars().take(600).collect()
    }
}

fn io(what: &'static str) -> impl Fn(std::io::Error) -> Error {
    move |error| Error::Internal(format!("local runner: could not {what}: {error}"))
}

/// The refusal of the "This computer" row of an isolated walk whose runner
/// could not start: a walk tries the next row.
fn unavailable(error: &Error) -> Error {
    let failure = PlatformAvailability::none(intent_core::now_iso()).machine_unavailable(
        AgentPlacement::default(),
        PlacementUnavailableReason::MachineUnreachable,
        MachineRef {
            node_id: DIR.into(),
            name: NAME.into(),
        },
        None,
    );
    Error::PlacementUnavailable(Box::new(PlacementUnavailable {
        hint: Some(format!("The local runner did not start: {error}")),
        ..failure
    }))
}
