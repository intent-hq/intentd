//! The local runner (nodes.md "Local runners"): a second intentd on this
//! computer in node mode, with its own data folder under the backend's, listening on
//! loopback only and paired once as an exposed machine that has no row in
//! the ordered machine list (it is part of "This computer"). An agent
//! that asks for its own checkout (`isolated: true`) where it would run on
//! "This computer" runs there: as on any machine, each agent gets its own
//! checkout. It runs as this computer's user, so sign-ins kept in the
//! user's home work there too; a provider profile's credentials travel with
//! each launch, as on any machine.
//!
//! The backend starts it on first use and at its own start when one is
//! paired, each time on a free port, and asks it to shut down when it closes
//! its links (killing it only if it has not stopped after [`STOP_WAIT`]). A
//! runner that still answers (left by a backend that did not stop cleanly)
//! is reused. A start that fails is not retried for [`RETRY_AFTER`], so the
//! creates in that time are refused at once.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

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
/// Longest wait for a runner asked to shut down before it is killed.
const STOP_WAIT: Duration = Duration::from_secs(20);
/// Longest wait of one create for a starting runner's report of its
/// provider, counted from the create's call (any start and pairing
/// included), so a create from an agent's script stays inside its 30 s call
/// budget.
const REPORT_WAIT: Duration = Duration::from_secs(20);
/// How long a failed start is reported again instead of retried.
const RETRY_AFTER: Duration = Duration::from_secs(30);
/// The runner's socket in its folder.
const SOCKET: &str = "intentd.sock";
/// This daemon's own files, socket, port, credentials and supervisor: the
/// runner must not inherit them. `INTENTD_SECRETS_FILE` stays: without it
/// the runner reads the user's default store, not this backend's.
const OWN_ENV: &[&str] = &[
    "INTENTD_CONFIG",
    "INTENTD_SOCKET",
    "INTENTD_TCP_PORT",
    "INTENTD_UPDATE_RESTART",
    "INTENTD_SITTER_IDLE_RESTART",
    "INTENTD_SHUTDOWN_EXPECTED_PID",
    "INTENTD_AUTH_TOKEN",
    "INTENTD_MCP_BRIDGE_TOKEN",
    "INTENTD_POSTGRES_URL",
    "INTENTD_SPECIALISTS_DIR",
    "INTENTD_TEST_PANIC_METHOD",
    "INTENTD_PRIVATE_TEST_PROFILE",
];

/// The runner of one backend: its folder (set at daemon start, regular
/// mode only), its process when this backend started it, and its last
/// failed start.
#[derive(Default)]
pub(crate) struct LocalRunner {
    dir: std::sync::Mutex<Option<PathBuf>>,
    /// Held while a start is checked or made, so one runs at a time.
    starting: tokio::sync::Mutex<()>,
    /// Kept apart from `starting`, so [`LocalRunner::stop`] never waits.
    child: std::sync::Mutex<Option<RunnerProcess>>,
    failed: std::sync::Mutex<Option<(Instant, String)>>,
    /// Set by [`LocalRunner::stop`]: no runner starts after it.
    stopping: std::sync::atomic::AtomicBool,
    /// When this backend started the runner, or first found it starting:
    /// for [`START_WAIT`] after, a create waits for its report.
    started: std::sync::Mutex<Option<tokio::time::Instant>>,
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

    /// Ask the runner to shut down, without waiting: its agents stop as on
    /// any daemon shutdown. One this backend started is killed if it is
    /// still running after [`STOP_WAIT`].
    pub(crate) fn stop(&self) {
        let Some(dir) = self.dir() else {
            return;
        };
        if self
            .stopping
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        let child = crate::lock(&self.child).take();
        if child.is_none() && !dir.join(SOCKET).exists() {
            return;
        }
        let asked = call_command(&dir, "system.shutdown", None)
            .and_then(|mut command| command.spawn().map_err(io("ask it to shut down")));
        if let Err(error) = &asked {
            tracing::warn!(%error, "local runner: could not ask it to shut down");
        }
        if let Some(child) = child {
            child.kill_after(STOP_WAIT);
        }
    }

    fn stopping(&self) -> bool {
        self.stopping.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn mark_started(&self) {
        crate::lock(&self.started).get_or_insert_with(tokio::time::Instant::now);
    }

    /// Until when a create called at `called` waits for the runner's
    /// report: within [`START_WAIT`] of its start, at most [`REPORT_WAIT`]
    /// after the call.
    fn report_deadline(&self, called: tokio::time::Instant) -> Option<tokio::time::Instant> {
        let started = (*crate::lock(&self.started))?;
        let deadline = (started + start_wait()).min(called + REPORT_WAIT);
        (tokio::time::Instant::now() < deadline).then_some(deadline)
    }

    fn recent_failure(&self) -> Option<String> {
        let failed = crate::lock(&self.failed);
        failed
            .as_ref()
            .filter(|(at, _)| at.elapsed() < RETRY_AFTER)
            .map(|(_, error)| error.clone())
    }
}

/// Start the runner unless it answers, and pair it unless it is already one
/// of this backend's machines (on its current port). For an agent of
/// `request`'s provider (a base id) and model, a runner still starting is
/// waited for until its report can place it (see [`await_report`]). Returns its machine id, or
/// `None` where this backend has no runner (an orchestrator, a node).
///
/// # Errors
///
/// `placement-unavailable` `machine-unreachable` naming the runner when it
/// does not start or pair, so a walk tries the next row.
pub(crate) async fn ensure(
    feature: &RemoteFeature,
    svc: &Services,
    request: Option<(&str, Option<&str>)>,
) -> Result<Option<String>> {
    let called = tokio::time::Instant::now();
    let runner = &feature.local_runner;
    let Some(dir) = runner.dir() else {
        return Ok(None);
    };
    if let Some(error) = runner.recent_failure() {
        return Err(unavailable(runner, &error));
    }
    let node_id = ready(feature, svc, runner, &dir).await?;
    // Outside the start lock: parallel creates wait side by side, each
    // within its own budget. One whose report is not in by then is refused
    // at once, never asked again by admission past that budget.
    if let (Some((provider, model)), Some(until)) = (request, runner.report_deadline(called)) {
        if !await_report(feature, svc, &node_id, (provider, model), until).await {
            return Err(still_starting(&node_id, provider));
        }
    }
    Ok(Some(node_id))
}

/// [`ensure`]'s start and pairing, one at a time: the runner's machine id.
async fn ready(
    feature: &RemoteFeature,
    svc: &Services,
    runner: &LocalRunner,
    dir: &Path,
) -> Result<String> {
    let _starting = runner.starting.lock().await;
    if let Some(error) = runner.recent_failure() {
        return Err(unavailable(runner, &error));
    }
    let deadline = tokio::time::Instant::now() + start_wait();
    let ready = async {
        // `intentd call` on a folder with no runner writes default settings
        // (listener off), which `prepare` would then keep: ask only a runner
        // that has a socket.
        let running = if dir.join(SOCKET).exists() {
            call(dir, "system.status", None).await
        } else {
            Err(Error::Internal("the runner is not running".into()))
        };
        let status = match running {
            Ok(status) if port_of(&status).is_some() => status,
            // A runner that answers without a port is still starting, and
            // one whose socket accepts but did not answer is busy: a second
            // runner in its folder would only fight it.
            Ok(_) => {
                runner.mark_started();
                wait_listening(runner, dir, deadline, Start::NoPort).await?
            }
            Err(_) if socket_accepts(dir) => {
                runner.mark_started();
                wait_listening(runner, dir, deadline, Start::Unresponsive).await?
            }
            Err(_) => {
                if feature.links_closed() || runner.stopping() {
                    return Err(Error::Internal("this backend is shutting down".into()));
                }
                // A runner this backend started that no longer answers ends
                // before the next one starts in its folder.
                let stale = crate::lock(&runner.child).take();
                if let Some(mut stale) = stale {
                    stale.kill_after(Duration::ZERO);
                    stale.ended(STOP_WAIT).await;
                }
                prepare(dir)?;
                let spawned = spawn(dir)?;
                *crate::lock(&runner.started) = Some(tokio::time::Instant::now());
                *crate::lock(&runner.child) = Some(RunnerProcess::watch(spawned));
                // A stop that ran meanwhile did not see this child.
                if runner.stopping() {
                    let child = crate::lock(&runner.child).take();
                    if let Some(child) = child {
                        child.kill_after(Duration::ZERO);
                    }
                    return Err(Error::Internal("this backend is shutting down".into()));
                }
                wait_listening(runner, dir, deadline, Start::Spawned).await?
            }
        };
        pair(feature, svc, dir, &status).await
    };
    match ready.await {
        Ok(node_id) => {
            *crate::lock(&runner.failed) = None;
            Ok(node_id)
        }
        Err(error) => {
            tracing::warn!(%error, "local runner: could not start or pair it");
            *crate::lock(&runner.failed) = Some((Instant::now(), failure_text(&error)));
            Err(start_refusal(runner, &error))
        }
    }
}

/// A runner process this backend started. A task owns it and waits on it,
/// so it is reaped as soon as it exits (the intent1 re-test found a killed
/// runner left a zombie until the next start); kills go through that task.
/// The task is not one of the feature's tracked background tasks: a backend
/// that closes its links does not wait for the runner's exit. The process is
/// not killed on drop, so a backend that exits before the grace ends leaves
/// the runner to finish the shutdown it was asked for.
pub(crate) struct RunnerProcess {
    exit: tokio::sync::watch::Receiver<Option<String>>,
    kill: tokio::sync::watch::Sender<Option<Duration>>,
}

impl RunnerProcess {
    pub(crate) fn watch(mut child: tokio::process::Child) -> Self {
        let (exited, exit) = tokio::sync::watch::channel(None);
        let (kill, mut asked) = tokio::sync::watch::channel(None::<Duration>);
        tokio::spawn(async move {
            let killed = async {
                let asked = asked
                    .wait_for(Option::is_some)
                    .await
                    .map(|grace| (*grace).unwrap_or_default());
                // Never asked: it ends on its own.
                let Ok(grace) = asked else {
                    return std::future::pending().await;
                };
                tokio::time::sleep(grace).await;
                grace
            };
            let status = tokio::select! {
                status = child.wait() => status,
                grace = killed => {
                    if !grace.is_zero() {
                        tracing::warn!(
                            "local runner: still running after a shutdown request; killing it"
                        );
                    }
                    let _ = child.start_kill();
                    child.wait().await
                }
            };
            exited.send_replace(Some(match status {
                Ok(status) => status.to_string(),
                Err(error) => format!("not waited for: {error}"),
            }));
        });
        Self { exit, kill }
    }

    /// How it exited, once it has.
    pub(crate) fn exited(&self) -> Option<String> {
        self.exit.borrow().clone()
    }

    /// Kill it unless it exits within `grace`. Only the first request
    /// counts: a later one does not shorten a grace already started.
    pub(crate) fn kill_after(&self, grace: Duration) {
        self.kill.send_replace(Some(grace));
    }

    /// Wait up to `within` for it to exit. Whether it did.
    pub(crate) async fn ended(&mut self, within: Duration) -> bool {
        tokio::time::timeout(within, self.exit.wait_for(Option::is_some))
            .await
            .is_ok_and(|exited| exited.is_ok())
    }
}

/// The runner's folder, workspaces folder and first settings: a loopback
/// listener. Existing settings are kept; the port is chosen at each start.
fn prepare(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir.join("workspaces")).map_err(io("create its folder"))?;
    let config = dir.join("config.toml");
    if config.exists() {
        return Ok(());
    }
    std::fs::write(
        &config,
        "[server]\nbindAddress = \"127.0.0.1\"\n\n[server.wsApi]\nenabled = true\n",
    )
    .map_err(io("write its settings"))
}

/// Start the runner on a port free now, so one taken since its last start
/// never blocks it.
fn spawn(dir: &Path) -> Result<tokio::process::Child> {
    let exe = std::env::current_exe().map_err(io("find intentd"))?;
    let port = std::net::TcpListener::bind(("127.0.0.1", 0))
        .and_then(|listener| listener.local_addr())
        .map_err(io("choose a port"))?
        .port();
    // The last run's log is kept beside the new one, for its crash.
    let _ = std::fs::rename(dir.join("serve.log"), dir.join("serve.log.1"));
    let log = std::fs::File::create(dir.join("serve.log")).map_err(io("open its log"))?;
    let mut command = tokio::process::Command::new(exe);
    own_env_removed(&mut command);
    command
        .arg("serve")
        .arg("--node")
        .env("INTENTD_DATA_DIR", dir)
        .env("INTENTD_WORKSPACES_DIR", dir.join("workspaces"))
        .env("INTENTD_TCP_PORT", port.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(log);
    command.spawn().map_err(io("start intentd serve"))
}

/// Remove [`OWN_ENV`] and the test-only gates, which would hold the runner's
/// start where they hold this daemon's.
fn own_env_removed(command: &mut tokio::process::Command) {
    for name in OWN_ENV {
        command.env_remove(name);
    }
    for (name, _) in std::env::vars_os() {
        let name = name.to_string_lossy();
        if name.starts_with("INTENTD_TEST_") && name.ends_with("_GATE") {
            command.env_remove(name.as_ref());
        }
    }
}

fn start_wait() -> Duration {
    std::env::var(START_WAIT_ENV)
        .ok()
        .and_then(|secs| secs.parse::<u64>().ok())
        .map_or(START_WAIT, Duration::from_secs)
}

/// How [`wait_listening`] found the runner, which decides whether its log
/// explains a timeout.
#[derive(Clone, Copy)]
pub(crate) enum Start {
    /// This call started it: its log holds this start's warnings.
    Spawned,
    /// It answers without a port: its current run logged why.
    NoPort,
    /// Its socket accepts but it does not answer: its log dates from its
    /// own start, not this failure.
    Unresponsive,
}

/// Poll the runner's `system.status` until its listener has a port.
pub(crate) async fn wait_listening(
    runner: &LocalRunner,
    dir: &Path,
    deadline: tokio::time::Instant,
    start: Start,
) -> Result<Value> {
    loop {
        if dir.join(SOCKET).exists() {
            if let Ok(status) = call(dir, "system.status", None).await {
                if port_of(&status).is_some() {
                    return Ok(status);
                }
            }
        }
        let exited = crate::lock(&runner.child)
            .as_ref()
            .and_then(RunnerProcess::exited);
        if let Some(exit) = exited {
            return Err(Error::Internal(format!(
                "the runner's intentd exited ({exit}): {}",
                log_tail(dir)
            )));
        }
        if tokio::time::Instant::now() >= deadline {
            if let Some(child) = crate::lock(&runner.child).as_ref() {
                child.kill_after(Duration::ZERO);
            }
            let secs = start_wait().as_secs();
            return Err(Error::Internal(match start {
                Start::Spawned => format!(
                    "the runner's intentd did not listen within {secs}s: {}",
                    log_tail(dir)
                ),
                Start::NoPort => format!(
                    "the runner's intentd answered but had no listener port within {secs}s: {}",
                    log_tail(dir)
                ),
                Start::Unresponsive => {
                    format!("the runner's intentd did not answer within {secs}s")
                }
            }));
        }
        // timing-guard: poll interval while the runner starts; it reports
        // readiness only on its own socket.
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Wait, until `deadline`, for a starting runner's report to place an
/// agent of `provider` and `model`:
/// until its first full report it lists its providers without models (a
/// real provider's sign-in probe and model listing can outlast a
/// capabilities request), and placement would pass it over for the next
/// row. One request starts that report; it is recorded when it lands, even
/// after the request timed out. Whether it is in by then.
async fn await_report(
    feature: &RemoteFeature,
    svc: &Services,
    node_id: &str,
    (provider, model): (&str, Option<&str>),
    deadline: tokio::time::Instant,
) -> bool {
    let reported = || async {
        svc.store()
            .get_exposed_machine(node_id)
            .await
            .ok()
            .flatten()
            .and_then(|row| row.capabilities)
            .is_some_and(|report| reports(&report, provider, model))
    };
    if reported().await {
        return true;
    }
    let Ok(node) = feature.node(svc, node_id).await else {
        return false;
    };
    // The bind records the runner's welcome report.
    if !matches!(
        tokio::time::timeout_at(deadline, node.connect()).await,
        Ok(Ok(()))
    ) {
        return false;
    }
    if reported().await || seed_from_own_catalog(svc, node_id, provider, model).await {
        return true;
    }
    let _ = tokio::time::timeout_at(deadline, node.refresh_capabilities()).await;
    loop {
        if reported().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            tracing::info!(
                provider,
                "local runner: still starting; its report of the provider is not in yet"
            );
            return false;
        }
        // timing-guard: the report lands on the store when the runner
        // pushes it; nothing signals it here.
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Until the runner's first full report, list `model` of `provider` on its
/// row when this daemon's own catalog lists it: the runner runs on this
/// computer, with its home and provider CLIs, so it offers the same models,
/// and a provider whose model listing outlasts a create's budget still
/// places there. Cache-only: no provider starts. Each write is conditional
/// on the row it read, so a report recorded meanwhile (a full one, or
/// another create's model) is kept and the row read again. Whether the row
/// lists it now.
pub(crate) async fn seed_from_own_catalog(
    svc: &Services,
    node_id: &str,
    provider: &str,
    model: Option<&str>,
) -> bool {
    let Some(model) = model else {
        return false;
    };
    if svc.cached_models().cached_catalog_claims(provider, model) != Some(true) {
        return false;
    }
    let store = svc.store();
    for _ in 0..SEED_TRIES {
        let Some((Some(mut report), Some(observed))) = store
            .get_exposed_machine(node_id)
            .await
            .ok()
            .flatten()
            .map(|row| (row.capabilities, row.observed_at))
        else {
            return false;
        };
        let Some(listed) = report
            .providers
            .iter_mut()
            .find(|listed| listed.id == provider)
        else {
            return false;
        };
        if listed
            .models
            .iter()
            .any(|id| intent_core::machine_selection::model_listed(id, model))
        {
            return true;
        }
        if !listed.models_stale {
            return false;
        }
        listed.models.push(model.to_owned());
        // A new stamp, so a parallel fill read before this write misses.
        report.observed_at = intent_core::now_iso();
        match store
            .record_exposed_machine_capabilities_if_observed(node_id, &report, &observed)
            .await
        {
            Ok(true) => return true,
            Ok(false) => {}
            Err(_) => return false,
        }
    }
    false
}

/// How often [`seed_from_own_catalog`] reads the row again after another
/// write won.
const SEED_TRIES: usize = 4;

/// Whether `report` says what the runner offers of `provider`: with no
/// `model` asked for, that it lists it; else that model, or its settled
/// model list; past the runner's first look at its providers, that it
/// lacks it.
fn reports(
    report: &intent_core::node_link::MachineCapabilities,
    provider: &str,
    model: Option<&str>,
) -> bool {
    match report.providers.iter().find(|listed| listed.id == provider) {
        Some(listed) => model.is_none_or(|model| {
            !listed.models_stale
                || listed
                    .models
                    .iter()
                    .any(|id| intent_core::machine_selection::model_listed(id, model))
        }),
        None => !(report.providers.is_empty() && report.disabled_providers.is_empty()),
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
    let port =
        port_of(status).ok_or_else(|| Error::Internal("the runner reports no port".into()))?;
    let fingerprint = status["fingerprint"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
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
            // A row whose credential is gone cannot bind: it is replaced,
            // not kept beside the new one.
            if let Some(node) = feature.take_node(&row.id) {
                node.shutdown();
            }
            crate::methods::forget(svc, &row.id, None).await?;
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
        return Err(Error::Internal(
            "the runner's mint result is incomplete".into(),
        ));
    };
    let fingerprint = text(&minted["machine"]["fingerprint"]).unwrap_or(fingerprint);
    adopt(
        feature,
        svc,
        dir,
        AddParams {
            machine_id,
            name: NAME.into(),
            hosts: vec!["127.0.0.1".into()],
            port,
            tc_address: None,
            fingerprint,
            credential_id,
            token,
        },
    )
    .await
}

/// Add the minted runner as a machine. Its id is saved first, so the list
/// the add announces already leaves the runner out; an add that saved no
/// row puts the saved id back as it was.
pub(crate) async fn adopt(
    feature: &RemoteFeature,
    svc: &Services,
    dir: &Path,
    params: AddParams,
) -> Result<String> {
    let machine_id = params.machine_id.clone();
    let saved = dir.join(SAVED);
    let before = std::fs::read(&saved).ok();
    let now = serde_json::to_vec(&Saved {
        node_id: machine_id.clone(),
    })
    .map_err(|e| Error::Internal(e.to_string()))?;
    std::fs::write(&saved, now).map_err(io("save its machine id"))?;
    if let Err(error) = crate::methods::add_machine(feature, svc, params, None).await {
        if matches!(svc.store().get_exposed_machine(&machine_id).await, Ok(None)) {
            let _ = match before {
                Some(before) => std::fs::write(&saved, before),
                None => std::fs::remove_file(&saved),
            };
        }
        return Err(error);
    }
    Ok(machine_id)
}

/// `intentd call <method>` on the runner's own socket (its owner seat):
/// the result, or the error it printed.
async fn call(dir: &Path, method: &str, params: Option<Value>) -> Result<Value> {
    let mut command = call_command(dir, method, params)?;
    command.kill_on_drop(true);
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

fn call_command(
    dir: &Path,
    method: &str,
    params: Option<Value>,
) -> Result<tokio::process::Command> {
    let exe = std::env::current_exe().map_err(io("find intentd"))?;
    let mut command = tokio::process::Command::new(exe);
    own_env_removed(&mut command);
    command
        .arg("call")
        .arg(method)
        .env("INTENTD_DATA_DIR", dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(params) = params {
        command.arg("--params").arg(params.to_string());
    }
    Ok(command)
}

/// Whether something accepts connections on the runner's socket.
#[cfg(unix)]
fn socket_accepts(dir: &Path) -> bool {
    std::os::unix::net::UnixStream::connect(dir.join(SOCKET)).is_ok()
}

#[cfg(not(unix))]
fn socket_accepts(_dir: &Path) -> bool {
    false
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

/// The refusal of a create the starting runner could not take in time:
/// retryable, and a walk tries the next row.
fn still_starting(node_id: &str, provider: &str) -> Error {
    let failure = PlatformAvailability::none(intent_core::now_iso()).machine_unavailable(
        AgentPlacement::default(),
        PlacementUnavailableReason::MachineUnreachable,
        MachineRef {
            node_id: node_id.to_owned(),
            name: NAME.into(),
        },
        None,
    );
    Error::PlacementUnavailable(Box::new(PlacementUnavailable {
        hint: Some(format!(
            "The local runner is still starting: it has not reported {provider} yet. Retry in a moment."
        )),
        ..failure
    }))
}

/// What a start failure says to the user: an internal failure's own text,
/// without the error type's "internal error:" prefix.
fn failure_text(error: &Error) -> String {
    match error {
        Error::Internal(text) => text.clone(),
        other => other.to_string(),
    }
}

/// [`unavailable`] for the start failure `error`.
pub(crate) fn start_refusal(runner: &LocalRunner, error: &Error) -> Error {
    unavailable(runner, &failure_text(error))
}

/// The refusal of the "This computer" row of an isolated walk whose runner
/// could not start: a walk tries the next row. It names the runner's
/// machine once paired; before that it has no machine id.
fn unavailable(runner: &LocalRunner, error: &str) -> Error {
    let failure = PlatformAvailability::none(intent_core::now_iso()).machine_unavailable(
        AgentPlacement::default(),
        PlacementUnavailableReason::MachineUnreachable,
        MachineRef {
            node_id: runner.paired().unwrap_or_default(),
            name: NAME.into(),
        },
        None,
    );
    Error::PlacementUnavailable(Box::new(PlacementUnavailable {
        hint: Some(format!("The local runner did not start: {error}")),
        ..failure
    }))
}
