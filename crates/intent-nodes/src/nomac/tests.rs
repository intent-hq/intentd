use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::client::WRAPPER;
use super::fake_api::{JobStart, NomacApi, FIXTURE_KEY};
use super::fake_server::{FakeServer, Host, Ran};
use super::*;
use crate::cloud::{
    CloudErrorKind, CloudProvider, CreateInstance, InstanceState, ListInstances, ProcessSpec,
    QuotaLimit,
};

const BACKEND: &str = "6f1c2a3b-4d5e-4f60-8a9b-0c1d2e3f4a5b";
const ENTRY: &str = "nomac-0123456789ab";
const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Records every command; the install exits with `install_exit`.
#[derive(Default)]
struct Recorder {
    jobs: Mutex<Vec<JobStart>>,
    install_exit: Mutex<i32>,
}

impl Recorder {
    fn jobs(&self) -> Vec<JobStart> {
        self.jobs.lock().unwrap().clone()
    }
}

impl Host for Recorder {
    fn run(&self, start: JobStart) -> Pin<Box<dyn Future<Output = Ran> + Send + '_>> {
        let install = start.env.iter().any(|(k, _)| k == "INTENT_VERSION");
        self.jobs.lock().unwrap().push(start);
        let exit = if install {
            *self.install_exit.lock().unwrap()
        } else {
            0
        };
        Box::pin(async move { (exit, "out".into(), "no curl".into()) })
    }
}

async fn fake() -> (FakeServer, Arc<Recorder>, NomacClient) {
    let host = Arc::new(Recorder::default());
    let server = FakeServer::start(NomacApi::new(FIXTURE_KEY), host.clone()).await;
    let client = client_for(&server, FIXTURE_KEY);
    (server, host, client)
}

fn client_for(server: &FakeServer, key: &str) -> NomacClient {
    NomacClient::new(
        SecretString::new(key),
        NomacConfig {
            api_url: server.api_url.clone(),
            release_url: server.release_url.clone(),
            retry_window: Duration::from_millis(200),
            retry_interval: Duration::from_millis(10),
            ready_timeout: Duration::from_secs(5),
            poll_wait: Duration::from_secs(0),
            ..NomacConfig::default()
        },
    )
    .unwrap()
}

fn request(key: &str) -> CreateInstance {
    CreateInstance {
        image: VERSION.into(),
        timeout_secs: Some(1800),
        tags: BTreeMap::from([
            (BACKEND_ID_TAG.into(), BACKEND.into()),
            (ENTRY_ID_TAG.into(), ENTRY.into()),
            ("agentId".into(), "agent-1".into()),
        ]),
        idempotency_key: Some(key.into()),
        ..CreateInstance::default()
    }
}

#[test]
fn a_drive_name_holds_the_backend_and_entry_ids() {
    let name = drive_name(BACKEND, ENTRY, "0a1b2c3d").unwrap();
    assert!(name.len() <= 64, "{name}");
    assert!(name.starts_with(DRIVE_PREFIX), "{name}");
    assert_eq!(
        parse_drive_name(&name),
        Some((BACKEND.to_owned(), ENTRY.to_owned()))
    );
    assert_eq!(drive_name("not-a-uuid", ENTRY, "0a1b2c3d"), None);
    assert_eq!(drive_name(BACKEND, "vercel-0123456789ab", "0a1b2c3d"), None);
    assert_eq!(drive_name(BACKEND, "nomac-0123", "0a1b2c3d"), None);
    assert_eq!(drive_name(BACKEND, ENTRY, "ABCDEF12"), None);
    for other in [
        "drive-2",
        "intent.x.y.z",
        "intent.AAAA.0123456789ab.0a1b2c3d.e",
    ] {
        assert_eq!(parse_drive_name(other), None, "{other}");
    }
}

#[tokio::test]
async fn create_starts_a_mac_on_a_new_drive_and_installs_intentd_there() {
    let (server, host, client) = fake().await;
    let made = client.create(&request("start-1")).await.unwrap();
    assert_eq!(
        parse_drive_name(&made.id),
        Some((BACKEND.to_owned(), ENTRY.to_owned()))
    );
    assert_eq!(made.image, VERSION);
    let start = server
        .requests()
        .into_iter()
        .find(|r| r.line() == "POST /api/v1/mac/sessions")
        .unwrap();
    assert_eq!(start.header("idempotency-key"), Some("start-1"));
    let body = start.json();
    assert_eq!(body["access"]["drive"], made.id.as_str());
    assert_eq!(body["limits"]["max_duration_seconds"], 1800);
    assert_eq!(body["limits"]["idle_timeout_seconds"], 3600);
    assert!(body["limits"]["spend_cap_microunits"].is_string(), "{body}");
    assert!(body["queue_seconds"].as_u64().unwrap() >= 300, "{body}");
    assert!(body.get("reuse").is_none(), "{body}");

    let jobs = host.jobs();
    assert_eq!(jobs.len(), 1, "one install");
    let install = &jobs[0];
    assert_eq!(install.drive, made.id);
    assert_eq!(&install.argv[..4], ["/bin/zsh", "-lc", WRAPPER, "/bin/sh"]);
    let env: BTreeMap<_, _> = install.env.iter().cloned().collect();
    assert_eq!(env["INTENT_VERSION"], VERSION);
    assert_eq!(
        env["INTENT_RELEASE_URL"],
        release_asset_url(&server.release_url, VERSION)
    );

    // A retry with the same key answers the first Mac and drive.
    let again = client.create(&request("start-1")).await.unwrap();
    assert_eq!(again.id, made.id);
    assert_eq!(server.state().drives.len(), 1);
}

#[tokio::test]
async fn a_failed_install_leaves_no_drive_and_may_be_retried() {
    let (server, host, client) = fake().await;
    *host.install_exit.lock().unwrap() = 22;
    let error = client.create(&request("start-1")).await.unwrap_err();
    assert_eq!(error.kind(), CloudErrorKind::Other, "{error}");
    assert!(error.is_retryable(), "a download failure may pass: {error}");
    assert!(error.to_string().contains("no curl"), "{error}");
    assert!(server.state().drives.is_empty());
}

#[tokio::test]
async fn an_install_without_a_release_is_a_missing_template() {
    let (server, host, client) = fake().await;
    server.state().releases.clear();
    *host.install_exit.lock().unwrap() = 22;
    let error = client.create(&request("start-1")).await.unwrap_err();
    assert_eq!(error.kind(), CloudErrorKind::NotFound, "{error}");
    assert!(!error.is_retryable(), "{error}");
    assert!(server.state().drives.is_empty());
}

#[tokio::test]
async fn a_mac_that_stops_during_a_resume_keeps_its_drive() {
    let (server, _host, client) = fake().await;
    let made = client.create(&request("start-1")).await.unwrap();
    client.pause(&made.id).await.unwrap();
    // NoMac stops the new Mac (spend cap, its own failure) before the
    // first command: the drive is still there, so this is no lost machine.
    server.push_override(
        "POST /api/v1/mac/sessions/*/jobs",
        super::fake_api::Reply::error(404, "session_not_found", "Session not found"),
    );
    let error = client.connect(&made.id, 1800).await.unwrap_err();
    assert_ne!(error.kind(), CloudErrorKind::NotFound, "{error}");
    assert!(error.is_retryable(), "{error}");
    assert!(server.state().drive(&made.id).is_some());
}

#[tokio::test]
async fn create_needs_the_backend_and_entry_tags() {
    let (server, _host, client) = fake().await;
    let mut bare = request("start-1");
    bare.tags.remove(ENTRY_ID_TAG);
    let error = client.create(&bare).await.unwrap_err();
    assert_eq!(error.kind(), CloudErrorKind::InvalidArgument, "{error}");
    let mut foreign = request("start-1");
    foreign
        .tags
        .insert(ENTRY_ID_TAG.into(), "e2b-0123456789ab".into());
    let error = client.create(&foreign).await.unwrap_err();
    assert_eq!(error.kind(), CloudErrorKind::InvalidArgument, "{error}");
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn commands_run_with_intentd_on_the_drive_as_the_macs_user() {
    let (_server, host, client) = fake().await;
    let made = client.create(&request("start-1")).await.unwrap();
    let mut spec = ProcessSpec::new("/bin/sh");
    spec.args = vec!["-c".into(), "intentd call system.status".into()];
    spec.envs
        .insert("INTENT_MINT_PARAMS".into(), SecretString::new("{}"));
    let out = client.run_command(&made, &spec).await.unwrap();
    assert!(out.success(), "{out:?}");
    assert_eq!(out.stdout, b"out");
    let ran = host.jobs().pop().unwrap();
    assert_eq!(
        ran.argv,
        [
            "/bin/zsh",
            "-lc",
            WRAPPER,
            "/bin/sh",
            "-c",
            "intentd call system.status"
        ]
    );
    assert!(WRAPPER.contains("$HOME/drive/bin"));
    assert!(WRAPPER.contains("$HOME/drive/.intent"));
    assert_eq!(ran.env, [("INTENT_MINT_PARAMS".into(), "{}".into())]);

    spec.user = Some("root".into());
    let error = client.run_command(&made, &spec).await.unwrap_err();
    assert_eq!(error.kind(), CloudErrorKind::InvalidArgument, "{error}");
}

#[tokio::test]
async fn pause_stops_the_mac_and_connect_starts_one_on_the_same_drive() {
    let (server, host, client) = fake().await;
    let made = client.create(&request("start-1")).await.unwrap();
    let first = server.state().session_of(&made.id).unwrap().id.clone();

    client.pause(&made.id).await.unwrap();
    assert!(server.state().drive(&made.id).unwrap().in_use.is_none());
    client.pause(&made.id).await.unwrap();
    let error = client
        .run_command(&made, &ProcessSpec::new("true"))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), CloudErrorKind::NotFound, "{error}");
    let listed = client.list(&ListInstances::default()).await.unwrap();
    assert_eq!(listed[0].state, InstanceState::Paused);

    let connected = client.connect(&made.id, 1800).await.unwrap();
    assert!(connected.resumed);
    assert_eq!(connected.instance.id, made.id);
    let second = server.state().session_of(&made.id).unwrap().id.clone();
    assert_ne!(first, second);
    let resume = server
        .requests()
        .into_iter()
        .rfind(|r| r.line() == "POST /api/v1/mac/sessions")
        .unwrap();
    assert_eq!(resume.json()["reuse"], true);
    assert_eq!(resume.json()["access"]["drive"], made.id.as_str());

    // Already running: no new Mac, and the connect marks it used.
    let before = host.jobs().len();
    let again = client.connect(&made.id, 1800).await.unwrap();
    assert!(!again.resumed);
    assert_eq!(server.state().session_of(&made.id).unwrap().id, second);
    assert_eq!(host.jobs().len(), before + 1);
}

#[tokio::test]
async fn a_deleted_drive_is_not_made_again_by_a_connect() {
    let (server, _host, client) = fake().await;
    let made = client.create(&request("start-1")).await.unwrap();
    assert!(client.delete(&made.id).await.unwrap());
    assert!(server.state().drives.is_empty());
    assert!(!client.delete(&made.id).await.unwrap());
    let error = client.connect(&made.id, 1800).await.unwrap_err();
    assert_eq!(error.kind(), CloudErrorKind::NotFound, "{error}");
    assert!(server.state().drives.is_empty(), "no empty drive made");
}

#[tokio::test]
async fn keep_alive_runs_a_command_and_extends_only_a_close_time_limit() {
    let (server, host, client) = fake().await;
    let made = client.create(&request("start-1")).await.unwrap();
    let jobs = host.jobs().len();
    client.keep_alive(&made.id, 600).await.unwrap();
    assert_eq!(host.jobs().len(), jobs + 1);
    assert_eq!(host.jobs().last().unwrap().argv[3], "true");
    assert!(!server.lines().iter().any(|l| l.ends_with("/extend")));

    let id = server.state().session_of(&made.id).unwrap().id.clone();
    let now = super::client::now_ms();
    server.state().session_mut(&id).unwrap().hard_deadline_at = now + 60_000;
    client.keep_alive(&made.id, 600).await.unwrap();
    let extend = server
        .requests()
        .into_iter()
        .find(|r| r.line().ends_with("/extend"))
        .unwrap();
    // 9 minutes short, plus the milliseconds since the deadline was set.
    let minutes = extend.json()["minutes"].as_u64().unwrap();
    assert!(matches!(minutes, 9 | 10), "{minutes}");
    assert!(server.state().session(&id).unwrap().hard_deadline_at >= now + 600_000);

    server.state().time_out(&made.id);
    let error = client.keep_alive(&made.id, 600).await.unwrap_err();
    assert_eq!(error.kind(), CloudErrorKind::NotFound, "{error}");
}

#[tokio::test]
async fn list_reads_the_ids_from_drive_names_and_skips_other_drives() {
    let (server, _host, client) = fake().await;
    let made = client.create(&request("start-1")).await.unwrap();
    server.state().drives.push(super::fake_api::Drive {
        name: "drive-2".into(),
        created_at: String::new(),
        in_use: None,
        version: 0,
    });
    let mine = ListInstances {
        tags: BTreeMap::from([(BACKEND_ID_TAG.into(), BACKEND.into())]),
        states: vec![InstanceState::Running, InstanceState::Paused],
    };
    let listed = client.list(&mine).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, made.id);
    assert_eq!(listed[0].state, InstanceState::Running);
    assert_eq!(listed[0].tags[ENTRY_ID_TAG], ENTRY);
    assert!(!listed[0].started_at.is_empty());
    let other = ListInstances {
        tags: BTreeMap::from([(
            BACKEND_ID_TAG.into(),
            "00000000-0000-4000-8000-000000000000".into(),
        )]),
        states: Vec::new(),
    };
    assert!(client.list(&other).await.unwrap().is_empty());
    let paused_only = ListInstances {
        states: vec![InstanceState::Paused],
        ..mine
    };
    assert!(client.list(&paused_only).await.unwrap().is_empty());
    // The backend's state lookup also names the agent, which a drive name
    // cannot hold: the drive still matches, or a live machine reads as lost.
    let lookup = ListInstances {
        tags: BTreeMap::from([
            (BACKEND_ID_TAG.into(), BACKEND.into()),
            ("agentId".into(), "agent-1".into()),
        ]),
        states: vec![InstanceState::Running, InstanceState::Paused],
    };
    let found = client.list(&lookup).await.unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id, made.id);
}

#[tokio::test]
async fn refusals_map_to_the_backends_kinds() {
    let (server, _host, client) = fake().await;
    let wrong = client_for(&server, "nmk_wrong");
    let error = wrong.check_key().await.unwrap_err();
    assert_eq!(error.kind(), CloudErrorKind::Unauthorized, "{error}");
    assert!(!error.to_string().contains("nmk_wrong"), "{error}");
    client.check_key().await.unwrap();
    assert_eq!(server.state().key_checks, 1);

    server.state().credit = false;
    let error = client.create(&request("start-1")).await.unwrap_err();
    assert_eq!(
        error.kind(),
        CloudErrorKind::Quota(QuotaLimit::Plan),
        "{error}"
    );
    server.state().credit = true;
    server.state().max_macs = 0;
    let error = client.create(&request("start-2")).await.unwrap_err();
    assert_eq!(
        error.kind(),
        CloudErrorKind::Quota(QuotaLimit::Concurrency),
        "{error}"
    );
}

#[tokio::test]
async fn image_ready_checks_the_release_download() {
    let (_server, _host, client) = fake().await;
    assert!(client.image_ready(VERSION).await.unwrap());
    assert!(!client.image_ready("0.0.1").await.unwrap());
}
