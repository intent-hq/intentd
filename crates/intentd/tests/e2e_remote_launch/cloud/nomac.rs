//! NoMac cloud Macs end to end, against the shared fake NoMac
//! (`intent_nodes::nomac::fake_api`) behind its HTTP server. Each drive is
//! a real folder (the Mac's home), and each job runs for real in it, so a
//! "Mac" is a real `intentd serve` that the backend's own start script
//! starts. A stop ends every process of the Mac and keeps the folder, as
//! NoMac's stop (the drive saves) does; a new Mac on the drive starts with
//! none. The jobs' `zsh -lc` runs as `sh -c`: the wrapper is POSIX. The
//! backend dials the daemon directly (`INTENTD_E2B_DIRECT_HOST`).
//!
//! Proves: `configure` refuses a wrong key, an intentd version with no
//! macOS release, and members and sizes NoMac entries do not take, before
//! any save; `target: "cloud"` starts an agent on a new Mac with a new
//! drive named for the backend and entry, and skips the install when the
//! Mac's intentd is already this version; an account with no credit fails
//! the start with `cloud-quota` `plan` and leaves no drive; the backend
//! extends a running Mac before its time limit; it stops the Mac when
//! idle, and a new message starts a Mac on the same drive with the
//! conversation kept and the disk notice once; a Mac NoMac stopped while
//! the backend was away is marked paused and resumed on demand; removing
//! the entry with `stopAgents` stops the Mac and deletes the drive; the
//! key never reaches the backend's log, a URL or a command.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use intent_nodes::nomac::fake_api::{Event, JobStart, NomacApi};
use intent_nodes::nomac::fake_server::{FakeServer, Host, Ran};
use intentd_test_support::ProcessGroup;

use super::*;

const NOMAC_KEY: &str = "nmk_e2e0000000000000000000000000000";
/// The words of the notice a launch after a resume carries.
const DISK_NOTICE: &str = "stopped and started again from its disk";

/// One drive's folder, environment and current processes.
struct Machine {
    home: std::path::PathBuf,
    env: Vec<(String, String)>,
    group: Arc<ProcessGroup>,
}

#[derive(Default)]
struct Machines {
    by_name: HashMap<String, Machine>,
    /// Every group ever made, ended when the fake drops.
    groups: Vec<Arc<ProcessGroup>>,
    /// Every job, by drive.
    jobs: Vec<JobStart>,
    /// Every stdout, to look for the executor token.
    outputs: Vec<String>,
    /// Macs started on an existing drive.
    resumes: usize,
}

/// Runs each Mac's jobs in its drive's folder, and its lifecycle on its
/// processes.
struct LocalHost {
    root: std::path::PathBuf,
    shim_dir: std::path::PathBuf,
    fixture: String,
    machines: Mutex<Machines>,
}

impl LocalHost {
    fn machines(&self) -> std::sync::MutexGuard<'_, Machines> {
        self.machines.lock().unwrap()
    }

    /// The Mac's environment: a hermetic daemon fixture, the codex
    /// toolchain that runs the node fixture, this test's intentd on PATH
    /// (so the install finds this version), and `HOME` on its folder.
    fn machine_env(&self, home: &Path) -> Vec<(String, String)> {
        let dir = home.join("drive/.intent");
        std::fs::create_dir_all(dir.join("workspaces")).unwrap();
        let reference = common::hermetic_serve_command(&dir);
        let mut env: Vec<(String, String)> = reference
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_str()?.to_owned())))
            .filter(|(key, _)| key != "INTENTD_DATA_DIR" && key != "HOME")
            .collect();
        let toolchain = common::codex_npx::install(home, &self.fixture);
        let intentd_dir = Path::new(env!("CARGO_BIN_EXE_intentd"))
            .parent()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let shim_dir = self.shim_dir.to_string_lossy().into_owned();
        for (key, value) in toolchain {
            let value = if key == "PATH" {
                format!("{shim_dir}:{intentd_dir}:{value}")
            } else {
                value
            };
            env.push((key, value));
        }
        env.push(("HOME".into(), home.to_string_lossy().into_owned()));
        env.push((
            "INTENTD_WORKSPACES_DIR".into(),
            dir.join("workspaces").to_string_lossy().into_owned(),
        ));
        env.push(("INTENTD_AUTH_TOKEN".into(), TOKEN.into()));
        env.push((
            "NODE_TEST_AGENT_SESSIONS".into(),
            home.join(".node-test-agent").to_string_lossy().into_owned(),
        ));
        // One port for the drive's life: a restarted daemon must listen
        // where the machine row dials.
        env.retain(|(key, _)| key != "INTENTD_TCP_PORT");
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        env.push(("INTENTD_TCP_PORT".into(), port.to_string()));
        env
    }
}

impl Host for LocalHost {
    fn run(&self, start: JobStart) -> Pin<Box<dyn Future<Output = Ran> + Send + '_>> {
        Box::pin(async move {
            let Some((home, env, pgid)) = self
                .machines()
                .by_name
                .get(&start.drive)
                .map(|m| (m.home.clone(), m.env.clone(), m.group.pgid()))
            else {
                return (127, String::new(), "no such drive".into());
            };
            self.machines().jobs.push(start.clone());
            let mut argv = start.argv.clone();
            if argv.len() > 2 && argv[0] == "/bin/zsh" && argv[1] == "-lc" {
                argv.splice(..2, ["/bin/sh".to_owned(), "-c".to_owned()]);
            }
            let output = tokio::process::Command::new(&argv[0])
                .args(&argv[1..])
                .current_dir(start.cwd.as_deref().map_or(home.clone(), Into::into))
                .env_clear()
                .envs(env)
                .envs(start.env.clone())
                .process_group(pgid)
                .stdin(Stdio::null())
                .output()
                .await
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
            self.machines().outputs.push(stdout.clone());
            (
                output.status.code().unwrap_or(-1),
                stdout,
                String::from_utf8_lossy(&output.stderr).into_owned(),
            )
        })
    }

    fn events(&self, events: Vec<Event>) {
        for event in events {
            match event {
                Event::Created(name) => {
                    let home = self.root.join(&name);
                    std::fs::create_dir_all(&home).unwrap();
                    let env = self.machine_env(&home);
                    let group = Arc::new(ProcessGroup::new().unwrap());
                    let mut machines = self.machines();
                    machines.groups.push(group.clone());
                    machines.by_name.insert(name, Machine { home, env, group });
                }
                Event::Started(name) => {
                    let fresh = Arc::new(ProcessGroup::new().unwrap());
                    let mut machines = self.machines();
                    let Some(machine) = machines.by_name.get_mut(&name) else {
                        continue;
                    };
                    machine.group = fresh.clone();
                    machines.groups.push(fresh);
                    machines.resumes += 1;
                }
                // The Mac stops: every process with it; the drive stays.
                Event::Stopped(name) => {
                    if let Some(machine) = self.machines().by_name.get(&name) {
                        machine.group.kill();
                    }
                }
                Event::Deleted(name) => {
                    let machine = self.machines().by_name.remove(&name);
                    if let Some(machine) = machine {
                        machine.group.terminate(stop_grace());
                    }
                }
            }
        }
    }
}

/// The fake NoMac and the scratch dir it owns; its `Drop` ends every
/// Mac's processes before that dir goes.
struct FakeNomac {
    server: FakeServer,
    host: Arc<LocalHost>,
    scratch: tempfile::TempDir,
}

impl Drop for FakeNomac {
    fn drop(&mut self) {
        for group in &self.host.machines().groups {
            group.terminate(stop_grace());
        }
    }
}

impl FakeNomac {
    async fn start_in(scratch: tempfile::TempDir, fixture: &str) -> Self {
        let root = scratch.path().join("nomac");
        let shim_dir = scratch.path().join("nm-bin");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&shim_dir).unwrap();
        let shim = shim_dir.join("setsid");
        std::fs::write(&shim, SETSID_SHIM).unwrap();
        std::fs::set_permissions(&shim, std::os::unix::fs::PermissionsExt::from_mode(0o755))
            .unwrap();
        intentd_test_support::install_timeout_shim(&shim_dir);
        let host = Arc::new(LocalHost {
            root,
            shim_dir,
            fixture: fixture.to_owned(),
            machines: Mutex::default(),
        });
        let server = FakeServer::start(NomacApi::new(NOMAC_KEY), host.clone()).await;
        Self {
            server,
            host,
            scratch,
        }
    }

    fn api(&self) -> std::sync::MutexGuard<'_, NomacApi> {
        self.server.state()
    }

    fn only_drive(&self) -> Option<String> {
        self.api().drives.first().map(|d| d.name.clone())
    }

    /// The id of the Mac drive `name` is on, if any.
    fn mac_of(&self, name: &str) -> Option<String> {
        self.api().session_of(name).map(|s| s.id.clone())
    }

    fn executor_tokens(&self) -> Vec<String> {
        self.host
            .machines()
            .outputs
            .iter()
            .filter_map(|out| serde_json::from_str::<Value>(out).ok())
            .filter_map(|v| v["token"].as_str().map(str::to_owned))
            .collect()
    }

    fn count(&self, suffix: &str) -> usize {
        self.server
            .lines()
            .iter()
            .filter(|l| l.ends_with(suffix))
            .count()
    }
}

fn nomac_params(extra: &Value) -> Value {
    let mut params = json!({ "provider": "nomac", "name": "NoMac", "apiKey": NOMAC_KEY });
    for (k, v) in extra.as_object().unwrap() {
        params[k] = v.clone();
    }
    params
}

async fn refused(rpc_ws: &mut common::TlsWs, id: i64, method: &str, params: Value) -> Value {
    let reply = rpc(rpc_ws, id, method, params).await;
    assert!(reply.get("error").is_some(), "{reply}");
    reply["error"].clone()
}

/// A backend against a fake NoMac, with one settings minute of 100 ms, an
/// API-key profile (`keyed_ref`) and one connection for calls.
///
/// Its `Drop` stops the backend before any field drops, so the backend is
/// gone before the fake (which owns the scratch dir holding the backend's
/// data dir).
struct NomacBackend {
    head: common::DaemonGuard,
    ws_id: String,
    keyed_ref: String,
    rpc_ws: common::TlsWs,
    fake: FakeNomac,
}

impl Drop for NomacBackend {
    fn drop(&mut self) {
        let _ = self.head.kill_tree();
    }
}

/// `None` (the test skips) without node or git on PATH.
async fn backend(prefix: &str) -> Option<NomacBackend> {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping NoMac e2e: node or git not on PATH");
        return None;
    }
    let fixture = format!(
        "{}/tests/fixtures/node-test-agent.mjs",
        env!("CARGO_MANIFEST_DIR")
    );
    let scratch = common::test_tempdir_in("/tmp", prefix);
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);
    let fake = FakeNomac::start_in(scratch, &fixture).await;
    let head_dir = fake.scratch.path().join("head");
    let api_url = fake.server.api_url.clone();
    let release_url = fake.server.release_url.clone();
    let (head, port, cfg, ws_id) = start_backend_with(
        &head_dir,
        &repo,
        &[
            ("INTENTD_NOMAC_API_URL", &api_url),
            ("INTENTD_NOMAC_RELEASE_URL", &release_url),
            ("INTENTD_E2B_DIRECT_HOST", "127.0.0.1"),
            ("INTENTD_E2B_DAEMON_WAIT_SECS", "30"),
            ("INTENTD_E2B_MINUTE_MS", "100"),
        ],
    )
    .await;
    let mut rpc_ws = connect(port, cfg).await;
    ok(
        &mut rpc_ws,
        1,
        "client.hello",
        json!({ "clientId": "nomac-life", "name": "NoMac lifecycle" }),
    )
    .await;
    let keyed = ok(
        &mut rpc_ws,
        2,
        "providers.profiles.create",
        json!({ "baseProviderId": "codex", "name": "Cloud", "env": [
            { "key": "OPENAI_API_KEY", "kind": "set", "value": PROFILE_SECRET },
        ] }),
    )
    .await;
    let keyed_ref = format!("codex@{}", keyed["profile"]["id"].as_str().unwrap());
    Some(NomacBackend {
        head,
        ws_id,
        keyed_ref,
        rpc_ws,
        fake,
    })
}

/// Configure refusals, before anything is saved.
async fn configure_refusals(fake: &FakeNomac, rpc_ws: &mut common::TlsWs) {
    let rejected = refused(
        rpc_ws,
        10,
        "cloudMachines.configure",
        nomac_params(&json!({ "apiKey": "nmk_wrong" })),
    )
    .await;
    assert_eq!(rejected["data"]["reason"], "key-rejected", "{rejected}");
    assert_eq!(rejected["data"]["provider"], "nomac", "{rejected}");
    let releases = std::mem::take(&mut fake.api().releases);
    let missing = refused(
        rpc_ws,
        11,
        "cloudMachines.configure",
        nomac_params(&json!({})),
    )
    .await;
    assert_eq!(missing["data"]["reason"], "template-missing", "{missing}");
    fake.api().releases = releases;
    for (n, extra) in [
        json!({ "teamId": "team_x" }),
        json!({ "projectId": "prj_x" }),
        json!({ "image": "intent-node" }),
        json!({ "size": "2x4" }),
        json!({ "size": "8x16" }),
        json!({ "diskGiB": 20 }),
        json!({ "instanceType": "vm" }),
        json!({ "plans": {} }),
        json!({ "templateProject": "intent" }),
    ]
    .into_iter()
    .enumerate()
    {
        let invalid = refused(
            rpc_ws,
            20 + i64::try_from(n).unwrap(),
            "cloudMachines.configure",
            nomac_params(&extra),
        )
        .await;
        assert_eq!(invalid["code"], -32602, "{extra}: {invalid}");
    }
    let checked = ok(
        rpc_ws,
        40,
        "cloudMachines.configure",
        nomac_params(&json!({ "validateOnly": true })),
    )
    .await;
    assert_eq!(checked["provider"]["id"], "", "{checked}");
    let listed = ok(rpc_ws, 41, "cloudMachines.list", json!({})).await;
    assert_eq!(
        listed["providers"],
        json!([]),
        "nothing was saved: {listed}"
    );
    assert_eq!(
        listed["providerKinds"],
        json!(["e2b", "northflank", "agent37", "vercel", "nomac"])
    );
    assert!(fake.api().drives.is_empty());
}

/// The life of one agent on a NoMac Mac.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_on_a_nomac_mac_stops_resumes_from_its_drive_and_is_removed() {
    let Some(mut backend) = backend("itd-nm-").await else {
        return;
    };
    let NomacBackend {
        ws_id,
        keyed_ref,
        rpc_ws,
        fake,
        ..
    } = &mut backend;
    let head_dir = fake.scratch.path().join("head");
    let version = env!("CARGO_PKG_VERSION");
    configure_refusals(fake, rpc_ws).await;

    let saved = ok(
        rpc_ws,
        50,
        "cloudMachines.configure",
        nomac_params(&json!({ "idlePauseMinutes": 1440 })),
    )
    .await;
    let provider = &saved["provider"];
    let entry = provider["id"].as_str().unwrap().to_owned();
    assert!(entry.starts_with("nomac-"), "{provider}");
    assert_eq!(provider["provider"], "nomac");
    assert_eq!(provider["template"], version);
    assert_eq!(provider["size"], "6x10");
    assert!(provider.get("templateProject").is_none(), "{provider}");
    assert_eq!(
        provider["sizes"],
        json!([{ "id": "6x10", "vcpu": 6, "memoryMiB": 10240 }])
    );

    // No credit: cloud-quota plan, and no drive left behind.
    fake.api().credit = false;
    let created = ok(
        rpc_ws,
        60,
        "agent.create",
        json!({
            "workspaceId": ws_id, "name": "No credit", "model": "default", "provider": keyed_ref,
            "placement": { "target": "cloud" },
        }),
    )
    .await;
    let broke = created["agent"]["id"].as_str().unwrap().to_owned();
    let failed = agent_until(rpc_ws, (ws_id.as_str(), broke.as_str()), 61, |a| {
        a.get("placementError").is_some()
    })
    .await;
    let error = &failed["placementError"];
    assert_eq!(error["code"], "cloud-quota", "{failed}");
    assert_eq!(error["data"]["limit"], "plan", "{failed}");
    assert!(fake.api().drives.is_empty());
    fake.api().credit = true;

    // An agent starts on a new Mac with a new drive.
    let created = ok(
        rpc_ws,
        70,
        "agent.create",
        json!({
            "workspaceId": ws_id, "name": "Life", "model": "default", "provider": keyed_ref,
            "placement": { "target": "cloud" },
        }),
    )
    .await;
    let agent_id = created["agent"]["id"].as_str().unwrap().to_owned();
    let agent = (ws_id.as_str(), agent_id.as_str());
    let first = echoed(rpc_ws, agent, "first turn", 71).await;
    assert!(!first.contains(DISK_NOTICE), "{first}");
    let name = fake.only_drive().unwrap();
    let backend_info = ok(rpc_ws, 72, "remoteMachines.backendInfo", json!({})).await;
    let (backend_id, drive_entry) = intent_nodes::nomac::parse_drive_name(&name).unwrap();
    assert_eq!(backend_id, backend_info["backendId"].as_str().unwrap());
    assert_eq!(drive_entry, entry);
    let machine = machine_until(rpc_ws, 80, &name, |m| m.is_some())
        .await
        .unwrap();
    let machine_id = machine["id"].as_str().unwrap().to_owned();
    assert_eq!(machine["cloud"]["provider"], "nomac", "{machine}");
    assert_eq!(machine["cloud"]["template"], version, "{machine}");
    {
        let api = fake.api();
        let mac = api.session_of(&name).unwrap();
        assert_eq!(mac.limits["idle_timeout_seconds"], 3600, "{:?}", mac.limits);
        assert!(mac.limits["spend_cap_microunits"].is_string());
    }
    {
        let machines = fake.host.machines();
        let install = &machines.jobs[0];
        assert_eq!(install.argv[..2], ["/bin/zsh", "-lc"]);
        assert!(
            install
                .env
                .iter()
                .any(|(k, v)| k == "INTENT_VERSION" && v == version),
            "{install:?}"
        );
        assert!(
            machines
                .jobs
                .iter()
                .all(|job| job.argv[..2] == ["/bin/zsh", "-lc"]),
            "every job runs in the login wrapper"
        );
    }
    assert!(
        fake.server
            .requests()
            .iter()
            .all(|r| !(r.method == "GET" && r.path.starts_with("/releases"))),
        "the Mac's intentd is this version: nothing downloaded"
    );

    // While it runs, the Mac is extended before its time limit.
    let mac = fake.mac_of(&name).unwrap();
    fake.api().session_mut(&mac).unwrap().hard_deadline_at = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
        + 60_000;
    timeout(step(Duration::from_secs(30)), async {
        while fake.count("/extend") == 0 {
            keep_alive(rpc_ws).await;
            // timing-guard: poll interval for the renewal (every 10 minutes = 1 s)
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the backend extends the Mac");

    // Idle: the Mac stops; a message starts one on the drive, the
    // conversation kept, and the agent told once.
    ok(
        rpc_ws,
        100,
        "cloudMachines.configure",
        json!({ "cloudMachineId": entry, "idlePauseMinutes": 1 }),
    )
    .await;
    machine_until(rpc_ws, 101, &name, |m| {
        m.is_some_and(|m| m["cloud"]["state"] == "paused")
    })
    .await;
    assert!(fake.mac_of(&name).is_none(), "the Mac stopped");
    assert!(
        fake.api().drive(&name).unwrap().version >= 1,
        "the drive saved"
    );
    ok(
        rpc_ws,
        110,
        "cloudMachines.configure",
        json!({ "cloudMachineId": entry, "idlePauseMinutes": 1440 }),
    )
    .await;
    let resumed = echoed(rpc_ws, agent, "after the stop", 111).await;
    assert!(resumed.contains(DISK_NOTICE), "{resumed}");
    assert_eq!(resumed.matches("Note from Intent").count(), 1, "{resumed}");
    let recalled = echoed(rpc_ws, agent, "recall first turn", 115).await;
    assert!(recalled.contains("recall first turn: yes"), "{recalled}");
    let same = machine_until(rpc_ws, 120, &name, |m| m.is_some())
        .await
        .unwrap();
    assert_eq!(
        same["id"],
        machine_id.as_str(),
        "the identity is kept on the drive"
    );
    assert_eq!(fake.api().drives.len(), 1, "the same drive");

    // NoMac stopped the Mac while the backend was away: marked paused,
    // resumed on demand.
    let before = fake.host.machines().resumes;
    fake.api().time_out(&name);
    machine_until(rpc_ws, 130, &name, |m| {
        m.is_some_and(|m| m["cloud"]["state"] == "paused") || fake.host.machines().resumes != before
    })
    .await;
    let back = echoed(rpc_ws, agent, "after the timeout", 140).await;
    assert!(back.contains(DISK_NOTICE), "{back}");

    // Removing the entry with its agents stops the Mac and deletes the
    // drive.
    let removed = ok(
        rpc_ws,
        150,
        "cloudMachines.remove",
        json!({ "cloudMachineId": entry, "stopAgents": true }),
    )
    .await;
    assert_eq!(removed["ok"], true, "{removed}");
    machine_until(rpc_ws, 151, &name, |m| m.is_none()).await;
    assert!(fake.api().drives.is_empty());
    assert!(fake.api().sessions.iter().all(|s| s.state == "stopped"));

    for request in fake.server.requests() {
        assert!(!request.path.contains(NOMAC_KEY), "{}", request.line());
        if request.path.contains("/jobs") {
            assert!(
                !request
                    .body
                    .windows(NOMAC_KEY.len())
                    .any(|w| w == NOMAC_KEY.as_bytes()),
                "the key never reaches a command"
            );
        }
    }
    let log = std::fs::read_to_string(head_dir.join("head.log")).unwrap_or_default();
    let mut secrets = vec![NOMAC_KEY.to_owned(), PROFILE_SECRET.to_owned()];
    secrets.extend(fake.executor_tokens());
    for secret in &secrets {
        assert!(!log.contains(secret.as_str()), "a secret reached the log");
    }
}

/// The reaper, with one settings minute of 100 ms, deletes a drive named
/// for this backend that no machine knows, and leaves another backend's
/// alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_reaper_deletes_this_backends_leftover_nomac_drives() {
    let Some(mut backend) = backend("itd-nm-reap-").await else {
        return;
    };
    let NomacBackend { rpc_ws, fake, .. } = &mut backend;
    let backend_info = ok(rpc_ws, 3, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend_info["backendId"].as_str().unwrap().to_owned();
    let saved = ok(
        rpc_ws,
        4,
        "cloudMachines.configure",
        nomac_params(&json!({})),
    )
    .await;
    let entry = saved["provider"]["id"].as_str().unwrap().to_owned();
    let ours = intent_nodes::nomac::drive_name(&backend_id, &entry, "0000beef").unwrap();
    let theirs =
        intent_nodes::nomac::drive_name("00000000-0000-4000-8000-000000000001", &entry, "0000beef")
            .unwrap();
    for name in [&ours, &theirs] {
        fake.api()
            .drives
            .push(intent_nodes::nomac::fake_api::Drive {
                name: name.clone(),
                // Made long ago, past the reap grace; no Mac holds it.
                created_at: "2023-11-14T22:13:20Z".into(),
                in_use: None,
                version: 1,
            });
    }
    timeout(step(Duration::from_secs(60)), async {
        while fake.api().drive(&ours).is_some() {
            keep_alive(rpc_ws).await;
            // timing-guard: poll interval for the reaper (every 10 minutes = 1 s)
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("this backend's leftover is reaped");
    assert!(fake.api().drive(&theirs).is_some());
}
