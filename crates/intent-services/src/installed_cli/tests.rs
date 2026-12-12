use super::*;
use std::os::unix::{ffi::OsStringExt, fs::PermissionsExt};

fn executable(path: &Path, body: &str) {
    std::fs::write(path, body).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// `--version` output of a current `cli` (see
/// [`intent_providers::test_support::current_cli_version`]).
fn current(cli: InstalledCli) -> String {
    intent_providers::test_support::current_cli_version(cli)
}

/// A fake `cli` that answers only `--version`, with its current version.
fn current_script(cli: InstalledCli) -> String {
    intent_providers::test_support::current_cli_script(cli)
}

fn fixture(cli: InstalledCli, body: &str) -> (tempfile::TempDir, InstalledContext) {
    let root = tempfile::tempdir().unwrap();
    executable(&root.path().join(cli.command()), body);
    let runtime = cli
        .resolve_in_dirs(&[root.path().to_owned()], false)
        .unwrap();
    let inherited = BTreeMap::from([
        (OsString::from("HOME"), root.path().as_os_str().to_owned()),
        ("PATH".into(), "/bin:/usr/bin".into()),
    ]);
    let context = InstalledContext::from_inputs(
        runtime,
        &BTreeMap::new(),
        inherited,
        &intent_core::cli_env::CodexEnvNames::default(),
    )
    .unwrap();
    (root, context)
}

fn launch(context: &InstalledContext, cwd: &Path) -> Command {
    let mut cmd = Command::new("unused-adapter");
    cmd.current_dir(cwd);
    context.apply(&mut cmd);
    cmd
}

fn env(command: &Command, key: &str) -> Option<OsString> {
    command
        .as_std()
        .get_envs()
        .find(|(k, _)| *k == key)
        .and_then(|(_, v)| v.map(OsString::from))
}

async fn assert_ordinary_launch(context: InstalledContext, root: &Path) {
    use crate::acp_adapter::{spawn_adapter_in, AcpAdapterCommand, AdapterSlots};
    let selected = context.runtime.path().to_owned();
    let path_env = context.runtime.cli().path_env();
    let command = launch(&context, root);
    assert_eq!(env(&command, path_env), Some(selected.into_os_string()));
    context.observe(&command).await.unwrap();
    let cmd = AcpAdapterCommand::binary(
        "/bin/sh".into(),
        vec!["-c".into(), "printf launched > launch-marker".into()],
    )
    .cwd(root.to_owned())
    .prepare_with_context(context)
    .await
    .unwrap();
    assert!(
        cmd.installed_key().is_none(),
        "ordinary launches have no catalog identity"
    );
    let mut child = spawn_adapter_in(&AdapterSlots::new(1), &cmd, Duration::from_secs(1))
        .await
        .unwrap()
        .child;
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(3)),
        async {
            while !root.join("launch-marker").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .unwrap();
    child.reap().await;
}

#[tokio::test]
async fn installed_cli_launch_accepts_oversized_claude_config() {
    let (root, context) = fixture(InstalledCli::Claude, &current_script(InstalledCli::Claude));
    let config = serde_json::json!({"history": "x".repeat(1024 * 1024)});
    std::fs::write(root.path().join(".claude.json"), config.to_string()).unwrap();
    let context = InstalledContext::from_inputs(
        context.runtime,
        &BTreeMap::new(),
        context.env,
        &context.names,
    )
    .unwrap_or_else(|error| panic!("catalog inspection must not block launch: {error}"));
    let error = context
        .clone()
        .with_catalog_fingerprint()
        .await
        .err()
        .unwrap();
    assert!(error.contains("inspection limit"));
    assert_ordinary_launch(context, root.path()).await;
}

#[tokio::test]
async fn installed_cli_launch_ignores_unreadable_other_provider_file() {
    let (root, context) = fixture(InstalledCli::Codex, &current_script(InstalledCli::Codex));
    // A directory is deterministically unreadable as a credential file, even
    // when tests run with privileges that bypass ordinary file permissions.
    let mut inherited = context.env;
    inherited.insert(
        "CLAUDE_CODE_CLIENT_KEY".into(),
        root.path().as_os_str().to_owned(),
    );
    let context =
        InstalledContext::from_inputs(context.runtime, &BTreeMap::new(), inherited, &context.names)
            .unwrap_or_else(|error| panic!("unrelated credentials must not block launch: {error}"));
    context.clone().with_catalog_fingerprint().await.unwrap();
    assert_ordinary_launch(context, root.path()).await;
}

#[tokio::test]
async fn installed_cli_catalog_retains_explicit_custom_credential_file_inputs() {
    let (root, context) = fixture(InstalledCli::Codex, &current_script(InstalledCli::Codex));
    let mut inherited = context.env;
    inherited.insert(
        "AWS_SHARED_CREDENTIALS_FILE".into(),
        root.path().as_os_str().to_owned(),
    );
    let names = intent_core::cli_env::CodexEnvNames::from_config(
        "[model_providers.gateway]\nenv_key='AWS_SHARED_CREDENTIALS_FILE'\n",
    )
    .unwrap();
    let context =
        InstalledContext::from_inputs(context.runtime, &BTreeMap::new(), inherited, &names)
            .unwrap();
    let command = launch(&context, root.path());
    assert_eq!(
        env(&command, "AWS_SHARED_CREDENTIALS_FILE"),
        Some(root.path().as_os_str().to_owned())
    );
    assert!(context.clone().with_catalog_fingerprint().await.is_err());
    assert_ordinary_launch(context, root.path()).await;
}

#[tokio::test]
async fn installed_cli_wrapper_upgrade_changes_catalog_identity_without_adapter_change() {
    let (root, context) = fixture(InstalledCli::Codex, "#!/bin/sh\ncat \"$HOME/version\"\n");
    let context = context.with_catalog_fingerprint().await.unwrap();
    std::fs::write(root.path().join("version"), current(InstalledCli::Codex)).unwrap();
    let cmd = launch(&context, root.path());
    let (first, _) = context.observe(&cmd).await.unwrap();
    // cli-fixture-version: allow — the upgraded wrapper must differ from the current version
    std::fs::write(root.path().join("version"), "codex-cli 99.0.0").unwrap();
    let (second, _) = context.observe(&cmd).await.unwrap();
    assert_ne!(context.key(&first).unwrap(), context.key(&second).unwrap());
}

#[tokio::test]
async fn installed_cli_version_uses_final_environment_and_cwd() {
    let version = current(InstalledCli::Claude);
    let (root,context)=fixture(InstalledCli::Claude,&format!("#!/bin/sh\n[ \"$CLAUDE_CODE_EXECUTABLE\" = \"$0\" ] || exit 8\n[ \"$CLAUDE_CODE_OAUTH_TOKEN\" = trusted ] || exit 9\n[ -f ./cwd-marker ] || exit 10\nprintf '{version}\\n'\n"));
    std::fs::write(root.path().join("cwd-marker"), "").unwrap();
    let mut cmd = Command::new("adapter");
    cmd.current_dir(root.path())
        .env("CLAUDE_CODE_OAUTH_TOKEN", "trusted")
        .env("CLAUDE_CODE_EXECUTABLE", "/untrusted/claude");
    context.apply(&mut cmd);
    assert_eq!(context.observe(&cmd).await.unwrap().1, version);
}

/// The installed-CLI `--version` check stays at the daemon's priority: a
/// demoted 3s check can time out on a busy machine, and a failed check
/// blocks the agent launch.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn installed_cli_version_check_runs_at_daemon_priority() {
    let version = current(InstalledCli::Claude);
    let record = tempfile::tempdir().unwrap();
    let nice_file = record.path().join("cli.nice");
    let (root, context) = fixture(
        InstalledCli::Claude,
        &format!(
            "#!/bin/sh\ncut -d' ' -f19 /proc/$$/stat > '{}'\nprintf '{version}\\n'\n",
            nice_file.display()
        ),
    );
    assert_eq!(
        context
            .observe(&launch(&context, root.path()))
            .await
            .unwrap()
            .1,
        version
    );
    let nice: i32 = std::fs::read_to_string(&nice_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    // The daemon's own nice: the expectation with no increment.
    let own = intent_acp::AgentPriority {
        nice_increment: 0,
        ..intent_acp::AgentPriority::from_env()
    }
    .expected_nice()
    .unwrap();
    assert_eq!(nice, own, "CLI version check must not be demoted");
}

#[test]
fn installed_cli_env_namespace_custom_credentials_os_values_and_policy_precedence() {
    let (root, context) = fixture(InstalledCli::Codex, "#!/bin/sh\nexit 0\n");
    let captured = BTreeMap::from([
        ("CODEX_CUSTOM_TOKEN".into(), "shell".into()),
        ("GATEWAY_TOKEN".into(), "custom".into()),
        ("HTTPS_PROXY".into(), "shell-proxy".into()),
    ]);
    let mut inherited = context.env.clone();
    let opaque = OsString::from_vec(vec![b'p', 0xff]);
    inherited.insert("HTTPS_PROXY".into(), opaque.clone());
    let names = intent_core::cli_env::CodexEnvNames::from_config(
        "[model_providers.gateway]\nenv_key='GATEWAY_TOKEN'\n",
    )
    .unwrap();
    let context =
        InstalledContext::from_inputs(context.runtime, &captured, inherited, &names).unwrap();
    let mut cmd = Command::new("adapter");
    cmd.env("CODEX_CUSTOM_TOKEN", "trusted")
        .env("CODEX_HOME", root.path().join("isolated"))
        .env("CoDeX_PaTh", "/wrong")
        .env("CODEX_CONFIG", "bad");
    context.apply(&mut cmd);
    assert_eq!(env(&cmd, "CODEX_CUSTOM_TOKEN"), Some("trusted".into()));
    assert_eq!(env(&cmd, "GATEWAY_TOKEN"), Some("custom".into()));
    assert_eq!(env(&cmd, "HTTPS_PROXY"), Some(opaque));
    assert_eq!(
        env(&cmd, "CODEX_HOME"),
        Some(root.path().join("isolated").into_os_string())
    );
    assert_eq!(env(&cmd, "CoDeX_PaTh"), None);
    assert_eq!(
        env(&cmd, "CODEX_PATH"),
        Some(context.runtime.path().as_os_str().into())
    );
    assert_eq!(
        env(&cmd, "CODEX_CONFIG"),
        Some(intent_providers::CODEX_SUBAGENT_POLICY_CONFIG.into())
    );
}

#[tokio::test]
async fn installed_cli_auth_and_config_changes_do_not_reuse_last_good_identity() {
    let (root, context) = fixture(InstalledCli::Codex, &current_script(InstalledCli::Codex));
    let context = context.with_catalog_fingerprint().await.unwrap();
    let cmd = launch(&context, root.path());
    let (identity, _) = context.observe(&cmd).await.unwrap();
    let before = context.key(&identity).unwrap();
    std::fs::create_dir(root.path().join(".codex")).unwrap();
    std::fs::write(
        root.path().join(".codex/auth.json"),
        r#"{"token":"new-private-token"}"#,
    )
    .unwrap();
    let after = InstalledContext::from_inputs(
        context.runtime.clone(),
        &BTreeMap::new(),
        context.env.clone(),
        &intent_core::cli_env::CodexEnvNames::default(),
    )
    .unwrap()
    .with_catalog_fingerprint()
    .await
    .unwrap();
    assert_ne!(before, after.key(&identity).unwrap());
    assert!(!after.key(&identity).unwrap().contains("token"));
}

async fn claude_catalog_key(
    context: &InstalledContext,
    identity: &InstalledCliIdentity,
    state: &str,
) -> String {
    std::fs::write(
        PathBuf::from(context.env.get(std::ffi::OsStr::new("HOME")).unwrap()).join(".claude.json"),
        state,
    )
    .unwrap();
    InstalledContext::from_inputs(
        context.runtime.clone(),
        &BTreeMap::new(),
        context.env.clone(),
        &context.names,
    )
    .unwrap()
    .with_catalog_fingerprint()
    .await
    .unwrap()
    .key(identity)
    .unwrap()
}

#[tokio::test]
async fn installed_cli_claude_state_churn_keeps_catalog_identity() {
    let (root, context) = fixture(InstalledCli::Claude, &current_script(InstalledCli::Claude));
    let context = context.with_catalog_fingerprint().await.unwrap();
    let (identity, _) = context
        .observe(&launch(&context, root.path()))
        .await
        .unwrap();
    let base = claude_catalog_key(
        &context,
        &identity,
        r#"{"numStartups":1,"cachedGrowthBookFeaturesAt":1,"oauthAccount":{"accountUuid":"a","organizationUuid":"o","profileFetchedAt":1},"modelAccessCache":[]}"#,
    )
    .await;
    // Claude Code rewrites these during ordinary runs, including model discovery.
    let churned = claude_catalog_key(
        &context,
        &identity,
        r#"{"oauthAccount":{"profileFetchedAt":2,"organizationUuid":"o","accountUuid":"a"},"cachedGrowthBookFeaturesAt":2,"numStartups":2,"modelAccessCache":["x"],"tipsHistory":{"t":3}}"#,
    )
    .await;
    assert_eq!(base, churned);

    for meaningful in [
        r#"{"oauthAccount":{"accountUuid":"b","organizationUuid":"o"}}"#,
        r#"{"oauthAccount":{"accountUuid":"a","organizationUuid":"p"}}"#,
        r#"{"oauthAccount":{"accountUuid":"a","organizationUuid":"o"},"primaryApiKey":"k"}"#,
        r#"{"oauthAccount":{"accountUuid":"a","organizationUuid":"o"},"customApiKeyResponses":{"approved":["k"]}}"#,
        "{}",
        "not json",
    ] {
        let changed = claude_catalog_key(&context, &identity, meaningful).await;
        assert_ne!(base, changed, "{meaningful} must invalidate the catalog");
    }
    let unparseable = claude_catalog_key(&context, &identity, "not json").await;
    assert_ne!(
        unparseable,
        claude_catalog_key(&context, &identity, "not json either").await
    );

    let before_settings = claude_catalog_key(
        &context,
        &identity,
        r#"{"oauthAccount":{"accountUuid":"a","organizationUuid":"o"}}"#,
    )
    .await;
    assert_eq!(base, before_settings);
    std::fs::create_dir(root.path().join(".claude")).unwrap();
    std::fs::write(
        root.path().join(".claude/settings.json"),
        r#"{"model":"opus"}"#,
    )
    .unwrap();
    let after_settings = claude_catalog_key(
        &context,
        &identity,
        r#"{"oauthAccount":{"accountUuid":"a","organizationUuid":"o"}}"#,
    )
    .await;
    assert_ne!(base, after_settings);

    // Explicit credential-file inputs keep raw bytes even when named `.claude.json`.
    let credential = root.path().join("credentials/.claude.json");
    std::fs::create_dir(credential.parent().unwrap()).unwrap();
    let mut env = context.env.clone();
    env.insert(
        "GOOGLE_APPLICATION_CREDENTIALS".into(),
        credential.clone().into_os_string(),
    );
    let credential_key = |json: &'static str| {
        std::fs::write(&credential, json).unwrap();
        let (runtime, env, names) = (context.runtime.clone(), env.clone(), &context.names);
        let identity = &identity;
        async move {
            InstalledContext::from_inputs(runtime, &BTreeMap::new(), env, names)
                .unwrap()
                .with_catalog_fingerprint()
                .await
                .unwrap()
                .key(identity)
                .unwrap()
        }
    };
    let first = credential_key(r#"{"client_email":"a@example.com"}"#).await;
    let second = credential_key(r#"{"client_email":"b@example.com"}"#).await;
    assert_ne!(first, second);
}

#[tokio::test]
async fn installed_cli_disappearing_never_runs_adapter_or_bundled_cli() {
    let (root, context) = fixture(InstalledCli::Codex, &current_script(InstalledCli::Codex));
    std::fs::remove_file(context.runtime.path()).unwrap();
    let adapter = root.path().join("adapter");
    executable(&adapter, "#!/bin/sh\ntouch unexpected-adapter\n");
    let cmd =
        crate::acp_adapter::AcpAdapterCommand::binary(adapter, vec![]).cwd(root.path().to_owned());
    assert!(cmd.prepare_with_context(context).await.is_err());
    assert!(!root.path().join("unexpected-adapter").exists());
}

#[tokio::test]
async fn installed_cli_version_output_is_bounded_and_errors_do_not_echo_output() {
    let (root, context) = fixture(
        InstalledCli::Codex,
        "#!/bin/sh\nyes secret-runtime-output\n",
    );
    let error = context
        .observe(&launch(&context, root.path()))
        .await
        .err()
        .unwrap();
    assert!(error.contains("limit"));
    assert!(!error.contains("secret"));
}

#[tokio::test]
async fn installed_cli_ephemeral_isolation_uses_effective_home_before_env_override() {
    let (root, context) = fixture(
        InstalledCli::Codex,
        &format!(
            "#!/bin/sh\n[ -f \"$CODEX_HOME/auth.json\" ] || exit 5\nprintf '%s\\n' '{}'\n",
            current(InstalledCli::Codex)
        ),
    );
    std::fs::create_dir(root.path().join(".codex")).unwrap();
    std::fs::write(root.path().join(".codex/auth.json"), "{}").unwrap();
    std::fs::write(
        root.path().join(".codex/config.toml"),
        "model='test-model'\n[mcp_servers.bad]\ncommand='bad'\n",
    )
    .unwrap();
    let cmd = crate::acp_adapter::AcpAdapterCommand::binary(PathBuf::from("/bin/true"), vec![])
        .env("CODEX_HOME", "/untrusted/home")
        .prepare_with_context(context.with_catalog_fingerprint().await.unwrap())
        .await
        .unwrap();
    assert!(cmd.installed_key().unwrap().starts_with("installed-v1:"));
}

/// Paired with fake ACP adapters: unit tests must never invoke host credentials
/// or require a developer's installed CLI. The caller owns the fixture home.
pub(crate) fn context_in(cli: InstalledCli, root: &Path) -> InstalledContext {
    std::fs::create_dir_all(root).unwrap();
    // Current for both CLIs, so ordinary fixtures never select a bundled copy.
    executable(&root.join(cli.command()), &current_script(cli));
    let runtime = cli.resolve_in_dirs(&[root.to_owned()], false).unwrap();
    InstalledContext::from_inputs(
        runtime,
        &BTreeMap::new(),
        BTreeMap::from([
            ("HOME".into(), root.as_os_str().to_owned()),
            (
                "PATH".into(),
                std::env::join_paths(intent_core::path_utils::enhanced_path_dirs()).unwrap(),
            ),
        ]),
        &intent_core::cli_env::CodexEnvNames::default(),
    )
    .unwrap()
}

/// The shared ordinary fixtures must stay current as adapter bumps raise the
/// CLI minimum (intent-hq/intentd#2567): a stale one would make unrelated
/// tests select a bundled copy or fail the launch gate. Each fixture is
/// launched through the production selection, which judges its version
/// against the adapter requirement independently of the helper.
#[tokio::test]
async fn ordinary_cli_fixtures_report_a_current_version() {
    for cli in [InstalledCli::Codex, InstalledCli::Claude] {
        let required = intent_providers::adapter_cli::requirement(cli.provider_id()).unwrap();
        let root = tempfile::tempdir().unwrap();
        // `installed_cli_env` publishes its fake through PATH; resolve it there.
        let from_env = {
            let _path = crate::test_support::installed_cli_env(root.path(), cli);
            let dirs: Vec<PathBuf> =
                std::env::split_paths(&std::env::var_os("PATH").unwrap()).collect();
            cli.resolve_in_dirs(&dirs, false).unwrap()
        };
        assert!(from_env.path().starts_with(root.path()), "{from_env:?}");
        let env_context = InstalledContext::from_inputs(
            from_env,
            &BTreeMap::new(),
            BTreeMap::from([
                (OsString::from("HOME"), root.path().as_os_str().to_owned()),
                ("PATH".into(), "/bin:/usr/bin".into()),
            ]),
            &intent_core::cli_env::CodexEnvNames::default(),
        )
        .unwrap();
        for (fixture, mut context) in [
            ("installed_cli_env", env_context),
            (
                "context_in",
                context_in(cli, &root.path().join("context-in")),
            ),
            ("current_script", fixture(cli, &current_script(cli)).1),
        ] {
            let host = context.runtime.clone();
            let command = launch(&context, root.path());
            let (_, version) = context.select_launch(&command, None).await.unwrap();
            assert_eq!(
                required.version_ok(&version),
                Some(true),
                "{fixture}: {version}"
            );
            assert_eq!(
                context.runtime, host,
                "{fixture} must keep the installed CLI"
            );
            assert!(context.replaced_host().is_none(), "{fixture}");
        }
    }
}

#[tokio::test]
async fn installed_cli_isolated_profile_outlives_launch_command_and_child_cleanup() {
    use crate::acp_adapter::{spawn_adapter_in, AcpAdapterCommand, AdapterSlots};
    let (root, context) = fixture(
        InstalledCli::Codex,
        &format!(
            "#!/bin/sh\nprintf '%s' \"$CODEX_HOME\" > \"$HOME/profile-location\"\nprintf '%s\\n' '{}'\n",
            current(InstalledCli::Codex)
        ),
    );
    let cmd = AcpAdapterCommand::binary("/bin/sh".into(), vec!["-c".into(), "sleep 30".into()])
        .prepare_with_context(context)
        .await
        .unwrap();
    let profile =
        PathBuf::from(std::fs::read_to_string(root.path().join("profile-location")).unwrap());
    let slots = AdapterSlots::new(1);
    let mut child = spawn_adapter_in(&slots, &cmd, Duration::from_secs(1))
        .await
        .unwrap()
        .child;
    drop(cmd);
    assert!(profile.is_dir());
    assert_eq!(slots.available(), 0);
    child.reap().await;
    assert!(!profile.exists());
    assert_eq!(slots.available(), 1);
}

#[tokio::test]
async fn installed_cli_version_timeout_reaps_process_group() {
    let (root, context) = fixture(
        InstalledCli::Codex,
        "#!/bin/sh\nsleep 30 &\necho $! > \"$HOME/child-pid\"\nwait\n",
    );
    let error = context
        .observe(&launch(&context, root.path()))
        .await
        .err()
        .unwrap();
    assert!(error.contains("timed out"));
    let pid: i32 = std::fs::read_to_string(root.path().join("child-pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    // A killed descendant can briefly be a zombie until its new parent reaps it.
    #[cfg(target_os = "linux")]
    {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
        assert!(
            stat.is_empty()
                || stat
                    .split_once(") ")
                    .is_some_and(|(_, s)| s.starts_with('Z'))
        );
    }
    #[cfg(not(target_os = "linux"))]
    assert_ne!(unsafe { libc::kill(pid, 0) }, 0);
}

#[tokio::test]
async fn installed_cli_prepared_catalog_rechecks_wrapper_before_launch() {
    use crate::acp_adapter::{spawn_adapter_in, AcpAdapterCommand, AdapterSlots};
    let (root, context) = fixture(InstalledCli::Claude, "#!/bin/sh\ncat \"$HOME/version\"\n");
    std::fs::write(root.path().join("version"), current(InstalledCli::Claude)).unwrap();
    let cmd = AcpAdapterCommand::binary("/bin/true".into(), vec![])
        .prepare_with_context(context)
        .await
        .unwrap();
    // cli-fixture-version: allow — the changed wrapper must differ from the prepared version
    std::fs::write(root.path().join("version"), "99.0.0 (Claude Code)").unwrap();
    let error = spawn_adapter_in(&AdapterSlots::new(1), &cmd, Duration::from_secs(1))
        .await
        .err()
        .unwrap();
    assert!(
        matches!(error, crate::acp_adapter::SpawnError::Spawn(message)
        if message == crate::provider_models::INSTALLED_SOURCE_CHANGED)
    );
}

#[cfg(target_os = "linux")]
const DETACHED_VERSION_TEMPLATE: &str = r"#!/usr/bin/python3
import subprocess,os,pathlib,time,json
child=subprocess.Popen(['/bin/sleep','120'],start_new_session=True,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
root=pathlib.Path(os.environ['HOME'])
controlled=(root/'observe-publication').exists()
staging=root/'detached-pid.staging'
with staging.open('w') as output:
    if controlled:
        try:
            (root/'detached-pid').stat()
            published=True
        except FileNotFoundError:
            published=False
        (root/'publication-observed').write_text(json.dumps(dict(home=str(root),pid=child.pid,published=published)))
    output.write(str(child.pid))
os.replace(staging,root/'detached-pid')
if controlled: (root/'publication-finished').touch()
if os.environ['VERSION_MODE']!='success':time.sleep(120)
print('@CURRENT@')
";

#[cfg(target_os = "linux")]
fn detached_version_fixture() -> String {
    DETACHED_VERSION_TEMPLATE.replace("@CURRENT@", &current(InstalledCli::Claude))
}

// A pidfd can only signal the process we inspected, even if its numeric PID
// has since been reused. The unique fixture HOME excludes unrelated processes.
#[cfg(target_os = "linux")]
struct DetachedCleanup(Option<std::os::fd::OwnedFd>);

#[cfg(target_os = "linux")]
impl DetachedCleanup {
    fn capture(pid: i32, root: &Path) -> Result<Self, String> {
        Self::capture_with(pid, root, |pid| {
            std::fs::read(format!("/proc/{pid}/environ"))
        })
    }

    fn capture_with(
        pid: i32,
        root: &Path,
        read_identity: impl FnOnce(i32) -> std::io::Result<Vec<u8>>,
    ) -> Result<Self, String> {
        Self::capture_with_poll(pid, root, read_identity, Self::poll_pidfd)
    }

    fn capture_with_poll(
        pid: i32,
        root: &Path,
        read_identity: impl FnOnce(i32) -> std::io::Result<Vec<u8>>,
        mut poll: impl FnMut(&std::os::fd::OwnedFd, i32) -> Result<bool, String>,
    ) -> Result<Self, String> {
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;
        if pid <= 1 {
            return Err(format!("invalid detached PID: {pid}"));
        }
        // SAFETY: pidfd_open has no pointer arguments and returns an owned fd.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
        if fd < 0 {
            let error = std::io::Error::last_os_error();
            return if error.raw_os_error() == Some(libc::ESRCH) {
                Ok(Self(None))
            } else {
                Err(format!("open detached pidfd: {error}"))
            };
        }
        // Linux returns descriptors in the C int range; reject an invalid
        // syscall result before assigning ownership rather than truncating it.
        let fd = i32::try_from(fd).map_err(|error| format!("invalid detached pidfd: {error}"))?;
        // SAFETY: a successful pidfd_open returned a new descriptor.
        let fd = unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) };
        let identity = read_identity(pid);
        // An unreaped zombie can deny environ access even though it is ours.
        // Only the pinned process's terminal state proves there is no target;
        // EACCES, ENOENT and an empty environment alone prove nothing. Check
        // after reading so an exit/PID reuse during that read cannot grant
        // signal authority from another process's environment.
        let retired = poll(&fd, 0)?
            || (identity
                .as_ref()
                .is_err_and(|error| error.kind() == std::io::ErrorKind::PermissionDenied)
                // Exit can deny environ access before the pidfd becomes readable.
                // Bound that observation on this same handle; a timeout grants
                // no identity or signal authority. Other read errors do not wait.
                && poll(&fd, 100)?);
        match identity {
            Err(error)
                if !matches!(
                    error.kind(),
                    std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::NotFound
                ) =>
            {
                Err(format!("inspect detached child identity: {error}"))
            }
            _ if retired => Ok(Self(None)),
            Ok(bytes) => {
                let mut home = b"HOME=".to_vec();
                home.extend_from_slice(root.as_os_str().as_bytes());
                if bytes.split(|byte| *byte == 0).any(|entry| entry == home) {
                    Ok(Self(Some(fd)))
                } else {
                    Err(format!(
                        "PID {pid} does not belong to fixture {}",
                        root.display()
                    ))
                }
            }
            Err(error) => Err(format!("inspect detached child identity: {error}")),
        }
    }

    fn pidfd_retired(fd: &std::os::fd::OwnedFd) -> Result<bool, String> {
        Self::poll_pidfd(fd, 0)
    }

    fn poll_pidfd(fd: &std::os::fd::OwnedFd, timeout_ms: i32) -> Result<bool, String> {
        use std::os::fd::AsRawFd;
        let mut poll = libc::pollfd {
            fd: fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: poll points to one initialized descriptor; the caller bounds its wait.
        let result = if unsafe { libc::poll(&raw mut poll, 1, timeout_ms) } < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(poll.revents)
        };
        Self::polled_retirement(result)
    }

    fn polled_retirement(result: std::io::Result<i16>) -> Result<bool, String> {
        let events = result.map_err(|error| format!("poll detached pidfd: {error}"))?;
        if events & !(libc::POLLIN | libc::POLLHUP) != 0 {
            return Err(format!("unexpected detached pidfd events: {events}"));
        }
        Ok(events & (libc::POLLIN | libc::POLLHUP) != 0)
    }

    fn retired(&self) -> Result<bool, String> {
        self.0.as_ref().map_or(Ok(true), Self::pidfd_retired)
    }
}

#[cfg(target_os = "linux")]
impl Drop for DetachedCleanup {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd;
        if let Some(fd) = &self.0 {
            // SAFETY: the fd owns the verified child identity; null siginfo
            // requests ordinary signal delivery, including if the PID changed.
            unsafe {
                libc::syscall(
                    libc::SYS_pidfd_send_signal,
                    fd.as_raw_fd(),
                    libc::SIGKILL,
                    std::ptr::null::<libc::siginfo_t>(),
                    0,
                );
            }
        }
    }
}

/// One readiness observation of the owned fixture child.
#[cfg(target_os = "linux")]
#[derive(Clone, Debug, PartialEq, Eq)]
enum FixtureIdentity {
    /// The child exited before identity readiness.
    Exited,
    /// `/proc/<pid>/exe` (carried for diagnostics) does not name the fixture
    /// binary yet. `posix_spawn` is vfork-based, and Linux wakes the parent
    /// before exec swaps in the child's new address space, so until then
    /// environ is the spawning test process's own environment and proves
    /// nothing about the child.
    Starting(PathBuf),
    /// The fixture image is installed, so environ is the child's own (it is
    /// empty until exec has copied the environment into place).
    Started(Vec<u8>),
}

/// The canonical fixture binary: what `/proc/<pid>/exe` reports once exec
/// has installed it. Spawning by this path keeps spawn and gate in agreement.
#[cfg(target_os = "linux")]
fn fixture_sleep_exe() -> &'static Path {
    static EXE: std::sync::LazyLock<PathBuf> =
        std::sync::LazyLock::new(|| intent_core::canonicalize("/bin/sleep").unwrap());
    &EXE
}

/// Observe the child's exec state before its environment. Exec never
/// reinstalls the old image, so once exe names the fixture binary every later
/// environ read belongs to the fixture image.
#[cfg(target_os = "linux")]
fn observe_fixture_identity(pid: u32, fixture_exe: &Path) -> Result<FixtureIdentity, String> {
    let exe = std::fs::read_link(format!("/proc/{pid}/exe"))
        .map_err(|e| format!("read owned fixture executable: {e}"))?;
    if exe != fixture_exe {
        return Ok(FixtureIdentity::Starting(exe));
    }
    std::fs::read(format!("/proc/{pid}/environ"))
        .map(FixtureIdentity::Started)
        .map_err(|e| format!("read owned fixture identity: {e}"))
}

#[cfg(target_os = "linux")]
fn wait_detached_identity_ready(
    root: &Path,
    timeout: Duration,
    observe: impl FnMut() -> Result<FixtureIdentity, String>,
) -> Result<(), String> {
    let deadline = std::time::Instant::now() + timeout;
    wait_detached_identity_ready_until(root, || std::time::Instant::now() >= deadline, observe)
}

/// Readiness with the deadline injected as `expired`, consulted once after
/// each pending observation, so controls never depend on the scheduler.
#[cfg(target_os = "linux")]
fn wait_detached_identity_ready_until(
    root: &Path,
    mut expired: impl FnMut() -> bool,
    mut observe: impl FnMut() -> Result<FixtureIdentity, String>,
) -> Result<(), String> {
    use std::os::unix::ffi::OsStrExt;
    let mut home = b"HOME=".to_vec();
    home.extend_from_slice(root.as_os_str().as_bytes());
    // Name the startup phase only if exec was never observed, so a late
    // empty environ cannot hide a child that spent the deadline before exec.
    let mut pre_exec_image = None;
    let mut exec_observed = false;
    loop {
        match observe()? {
            FixtureIdentity::Exited => {
                return Err("owned fixture child exited before identity readiness".into());
            }
            // Pre-exec reads show the parent's environment: retry, never judge.
            FixtureIdentity::Starting(exe) => pre_exec_image = Some(exe),
            FixtureIdentity::Started(bytes) => {
                if bytes.split(|byte| *byte == 0).any(|entry| entry == home) {
                    return Ok(());
                }
                if !bytes.is_empty() {
                    return Err("owned fixture child has an unexpected HOME".into());
                }
                exec_observed = true;
            }
        }
        if expired() {
            return Err(match pre_exec_image {
                Some(exe) if !exec_observed => format!(
                    "owned fixture child startup timed out before exec; image still {}",
                    exe.display()
                ),
                _ => "owned fixture child identity readiness timed out".into(),
            });
        }
        // timing-guard: bounded fixture readiness polling, not capture retries.
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[cfg(target_os = "linux")]
fn observe_owned_fixture(
    child: &mut intentd_test_support::GuardedChild,
) -> Result<FixtureIdentity, String> {
    observe_owned_fixture_with(child, |child| {
        observe_fixture_identity(child.id(), fixture_sleep_exe())
    })
}

/// Bracket one observation with exit checks. A child that exits mid-read
/// loses `/proc/<pid>/exe`, so an exit observed afterwards takes precedence
/// over the read's error; a live child's read error is still reported.
#[cfg(target_os = "linux")]
fn observe_owned_fixture_with(
    child: &mut intentd_test_support::GuardedChild,
    observe: impl FnOnce(&mut intentd_test_support::GuardedChild) -> Result<FixtureIdentity, String>,
) -> Result<FixtureIdentity, String> {
    if child.try_wait().map_err(|e| e.to_string())?.is_some() {
        return Ok(FixtureIdentity::Exited);
    }
    let identity = observe(child);
    if child.try_wait().map_err(|e| e.to_string())?.is_some() {
        Ok(FixtureIdentity::Exited)
    } else {
        identity
    }
}

#[cfg(target_os = "linux")]
fn detached_identity_child(root: &Path) -> intentd_test_support::GuardedChild {
    let mut child = intentd_test_support::GuardedChild::spawn(
        std::process::Command::new(fixture_sleep_exe())
            .arg("120")
            .env("HOME", root),
    )
    .unwrap();
    // spawn() can return before exec has installed the fixture image, and a
    // freshly exec'd fixture can transiently expose an empty environ.
    // Establish fixture readiness before testing the strict capture operation.
    let ready = wait_detached_identity_ready(root, Duration::from_secs(3), || {
        observe_owned_fixture(&mut child)
    });
    if let Err(error) = ready {
        let kill = child.kill();
        let wait = child.wait();
        panic!("fixture identity not ready: {error}; cleanup kill={kill:?}, wait={wait:?}");
    }
    child
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_readiness_accepts_only_settled_home() {
    let root = Path::new("/owned-fixture");
    let mut observations = [
        FixtureIdentity::Started(Vec::new()),
        FixtureIdentity::Started(b"HOME=/owned-fixture\0".to_vec()),
    ]
    .into_iter();
    wait_detached_identity_ready_until(root, || false, || Ok(observations.next().unwrap()))
        .unwrap();
    assert!(observations.next().is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_readiness_retries_reads_before_exec() {
    let root = Path::new("/owned-fixture");
    let mut observations = [
        FixtureIdentity::Starting(PathBuf::from("/parent-test-binary")),
        FixtureIdentity::Starting(PathBuf::from("/parent-test-binary")),
        FixtureIdentity::Started(Vec::new()),
        FixtureIdentity::Started(b"HOME=/owned-fixture\0".to_vec()),
    ]
    .into_iter();
    let mut expiry_checks = 0;
    wait_detached_identity_ready_until(
        root,
        || {
            expiry_checks += 1;
            false
        },
        || Ok(observations.next().unwrap()),
    )
    .unwrap();
    assert!(observations.next().is_none());
    assert_eq!(
        expiry_checks, 3,
        "each pending observation consults the deadline"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_readiness_times_out_when_empty() {
    let mut calls = 0;
    let error = wait_detached_identity_ready(Path::new("/owned-fixture"), Duration::ZERO, || {
        calls += 1;
        Ok(FixtureIdentity::Started(Vec::new()))
    })
    .unwrap_err();
    assert_eq!(error, "owned fixture child identity readiness timed out");
    assert_eq!(calls, 1);
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_readiness_times_out_before_exec() {
    let mut calls = 0;
    let error = wait_detached_identity_ready_until(
        Path::new("/owned-fixture"),
        || true,
        || {
            calls += 1;
            Ok(FixtureIdentity::Starting(PathBuf::from(
                "/parent-test-binary",
            )))
        },
    )
    .unwrap_err();
    assert_eq!(
        error,
        "owned fixture child startup timed out before exec; image still /parent-test-binary"
    );
    assert_eq!(calls, 1);
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_readiness_timeout_names_environ_after_exec() {
    let mut observations = [
        FixtureIdentity::Starting(PathBuf::from("/parent-test-binary")),
        FixtureIdentity::Started(Vec::new()),
    ]
    .into_iter();
    let mut expiry_checks = 0;
    let error = wait_detached_identity_ready_until(
        Path::new("/owned-fixture"),
        || {
            expiry_checks += 1;
            expiry_checks == 2
        },
        || Ok(observations.next().unwrap()),
    );
    assert_eq!(
        error.unwrap_err(),
        "owned fixture child identity readiness timed out"
    );
    assert!(observations.next().is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_readiness_rejects_exit_wrong_home_and_errors() {
    for observation in [
        Ok(FixtureIdentity::Exited),
        Ok(FixtureIdentity::Started(b"HOME=/other-fixture\0".to_vec())),
        Ok(FixtureIdentity::Started(
            b"NOT_HOME=/owned-fixture\0".to_vec(),
        )),
        Err("permission denied".to_owned()),
    ] {
        let mut calls = 0;
        assert!(wait_detached_identity_ready_until(
            Path::new("/owned-fixture"),
            || false,
            || {
                calls += 1;
                observation.clone()
            }
        )
        .is_err());
        assert_eq!(calls, 1);
    }
}

// The test process stands in for a child caught before exec: its image is
// not the fixture binary and its environ is non-empty without the fixture
// HOME. Only the exe gate keeps that read from being judged a wrong HOME.
#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_observation_defers_pre_exec_environ() {
    let pid = std::process::id();
    let own_exe = std::fs::read_link("/proc/self/exe").unwrap();
    assert_eq!(
        observe_fixture_identity(pid, fixture_sleep_exe()),
        Ok(FixtureIdentity::Starting(own_exe.clone()))
    );
    let ungated = observe_fixture_identity(pid, &own_exe).unwrap();
    assert!(matches!(&ungated, FixtureIdentity::Started(bytes) if !bytes.is_empty()));
    let error = wait_detached_identity_ready_until(
        Path::new("/owned-fixture"),
        || false,
        || Ok(ungated.clone()),
    )
    .unwrap_err();
    assert_eq!(error, "owned fixture child has an unexpected HOME");
}

// Drives the composed observation the fixture uses on a real child: a
// settled child reports its own HOME, and an exit during the read (which
// makes /proc/<pid>/exe unreadable) is reported as an exit, not an error.
#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_owned_observation_settles_and_reports_exit() {
    use std::os::unix::ffi::OsStrExt;
    let root = tempfile::tempdir().unwrap();
    let mut child = detached_identity_child(root.path());
    let mut home = b"HOME=".to_vec();
    home.extend_from_slice(root.path().as_os_str().as_bytes());
    let settled = observe_owned_fixture(&mut child).unwrap();
    assert!(
        matches!(&settled, FixtureIdentity::Started(bytes)
            if bytes.split(|byte| *byte == 0).any(|entry| entry == home)),
        "settled fixture did not report its own HOME: {settled:?}"
    );
    let mut read = None;
    let exited = observe_owned_fixture_with(&mut child, |child| {
        detached_identity_zombie(child);
        let identity = observe_fixture_identity(child.id(), fixture_sleep_exe());
        read = Some(identity.clone());
        identity
    });
    child.wait().unwrap();
    assert!(
        read.unwrap().is_err(),
        "an exited child's executable should be unreadable"
    );
    assert_eq!(exited, Ok(FixtureIdentity::Exited));
}

#[cfg(target_os = "linux")]
fn detached_identity_zombie(child: &mut intentd_test_support::GuardedChild) {
    child.kill().unwrap();
    let mut info = std::mem::MaybeUninit::<libc::siginfo_t>::uninit();
    // SAFETY: info is writable; WNOWAIT leaves our owned child unreaped so
    // its PID cannot be reused while the regression inspects the zombie.
    assert_eq!(
        unsafe {
            libc::waitid(
                libc::P_PID,
                child.id(),
                info.as_mut_ptr(),
                libc::WEXITED | libc::WNOWAIT,
            )
        },
        0
    );
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_observes_unreaped_child_exit() {
    let root = tempfile::tempdir().unwrap();
    let mut child = detached_identity_child(root.path());
    let pid = i32::try_from(child.id()).unwrap();
    let live = DetachedCleanup::capture(pid, root.path()).unwrap();
    assert!(live.0.is_some());
    detached_identity_zombie(&mut child);
    let identity_errno = std::fs::read(format!("/proc/{pid}/environ"))
        .err()
        .and_then(|error| error.raw_os_error());
    let retired = DetachedCleanup::capture(pid, root.path());
    child.wait().unwrap();
    drop(live);
    eprintln!("owned zombie identity errno: {identity_errno:?}");
    assert!(
        retired
            .unwrap_or_else(|error| panic!("confirmed exited child: {error}"))
            .0
            .is_none(),
        "a retired child must never become a signal target"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_observes_exit_during_inspection() {
    let root = tempfile::tempdir().unwrap();
    let mut child = detached_identity_child(root.path());
    let pid = i32::try_from(child.id()).unwrap();
    let retired = DetachedCleanup::capture_with(pid, root.path(), |pid| {
        detached_identity_zombie(&mut child);
        std::fs::read(format!("/proc/{pid}/environ"))
    });
    child.wait().unwrap();
    assert!(retired.unwrap().0.is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_observes_exit_after_nonterminal_poll() {
    use std::os::fd::AsRawFd;
    let root = tempfile::tempdir().unwrap();
    let mut child = detached_identity_child(root.path());
    let pid = i32::try_from(child.id()).unwrap();
    let mut polls = Vec::new();
    let captured = DetachedCleanup::capture_with_poll(
        pid,
        root.path(),
        |_| Err(std::io::Error::from_raw_os_error(libc::EACCES)),
        |fd, timeout| {
            polls.push((fd.as_raw_fd(), timeout));
            if timeout > 0 {
                // Deterministically complete the owned child's exit only after
                // the initial nonterminal observation, without reusing its PID.
                detached_identity_zombie(&mut child);
            }
            DetachedCleanup::poll_pidfd(fd, timeout)
        },
    );
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(
        captured.unwrap().0.is_none(),
        "retired child became a signal target"
    );
    assert_eq!(polls.len(), 2);
    assert_eq!(
        polls[0].0, polls[1].0,
        "exit observation must pin the same process"
    );
    assert_eq!(polls[0].1, 0);
    assert_eq!(polls[1].1, 100);
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_bounds_denied_exit_observation() {
    use std::os::fd::AsRawFd;
    let root = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let mut child = detached_identity_child(root.path());
    let mut unrelated = detached_identity_child(other.path());
    let pid = i32::try_from(child.id()).unwrap();
    let mut polls = Vec::new();
    let captured = DetachedCleanup::capture_with_poll(
        pid,
        root.path(),
        |_| Err(std::io::Error::from_raw_os_error(libc::EACCES)),
        |fd, timeout| {
            polls.push((fd.as_raw_fd(), timeout));
            DetachedCleanup::poll_pidfd(fd, timeout)
        },
    );
    let rejected = captured.is_err();
    drop(captured);
    let child_alive = child.try_wait().unwrap().is_none();
    let unrelated_alive = unrelated.try_wait().unwrap().is_none();
    child.kill().unwrap();
    child.wait().unwrap();
    unrelated.kill().unwrap();
    unrelated.wait().unwrap();
    assert!(rejected, "unverified live child acquired signal authority");
    assert!(
        child_alive && unrelated_alive,
        "observation signaled a live child"
    );
    assert_eq!(polls.len(), 2);
    assert_eq!(polls[0].0, polls[1].0);
    assert_eq!([polls[0].1, polls[1].1], [0, 100]);
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_propagates_exit_observation_errors() {
    let root = tempfile::tempdir().unwrap();
    let mut child = detached_identity_child(root.path());
    let pid = i32::try_from(child.id()).unwrap();
    let mut outcomes = Vec::new();
    for result in [
        Err(std::io::Error::from_raw_os_error(libc::EINTR)),
        Err(std::io::Error::from_raw_os_error(libc::EIO)),
        Ok(libc::POLLERR),
        Ok(libc::POLLNVAL),
        Ok(libc::POLLIN | libc::POLLERR),
    ] {
        let mut result = Some(result);
        let mut timeouts = Vec::new();
        let captured = DetachedCleanup::capture_with_poll(
            pid,
            root.path(),
            |_| Err(std::io::Error::from_raw_os_error(libc::EACCES)),
            |_, timeout| {
                timeouts.push(timeout);
                if timeout == 0 {
                    Ok(false)
                } else {
                    DetachedCleanup::polled_retirement(result.take().unwrap())
                }
            },
        );
        outcomes.push((captured.is_err(), timeouts));
        drop(captured);
    }
    let alive = child.try_wait().unwrap().is_none();
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(alive, "poll errors must not grant signal authority");
    for (rejected, timeouts) in outcomes {
        assert!(rejected, "terminal observation hid a poll error");
        assert_eq!(timeouts, [0, 100]);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_does_not_wait_on_other_read_errors() {
    let root = tempfile::tempdir().unwrap();
    let mut child = detached_identity_child(root.path());
    let pid = i32::try_from(child.id()).unwrap();
    let mut outcomes = Vec::new();
    for errno in [libc::EIO, libc::ENOENT] {
        let mut timeouts = Vec::new();
        let captured = DetachedCleanup::capture_with_poll(
            pid,
            root.path(),
            |_| Err(std::io::Error::from_raw_os_error(errno)),
            |fd, timeout| {
                timeouts.push(timeout);
                DetachedCleanup::poll_pidfd(fd, timeout)
            },
        );
        outcomes.push((captured.err(), timeouts));
    }
    let alive = child.try_wait().unwrap().is_none();
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(alive);
    for (error, timeouts) in outcomes {
        assert!(error
            .unwrap()
            .starts_with("inspect detached child identity:"));
        assert_eq!(timeouts, [0]);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_rejects_live_unverified_children() {
    let root = tempfile::tempdir().unwrap();
    let mut child = detached_identity_child(root.path());
    let pid = i32::try_from(child.id()).unwrap();
    for identity in [
        Err(std::io::Error::from_raw_os_error(libc::EACCES)),
        Err(std::io::Error::from_raw_os_error(libc::ENOENT)),
        Err(std::io::Error::from_raw_os_error(libc::EIO)),
        Ok(Vec::new()),
        Ok(b"HOME=/unrelated-fixture\0".to_vec()),
    ] {
        let captured = DetachedCleanup::capture_with(pid, root.path(), |_| identity);
        assert!(captured.is_err(), "unverified live child accepted");
        drop(captured);
        assert!(child.try_wait().unwrap().is_none());
    }
    child.kill().unwrap();
    child.wait().unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_preserves_unknown_errors_after_exit() {
    let root = tempfile::tempdir().unwrap();
    let mut child = detached_identity_child(root.path());
    let pid = i32::try_from(child.id()).unwrap();
    let captured = DetachedCleanup::capture_with(pid, root.path(), |_| {
        detached_identity_zombie(&mut child);
        Err(std::io::Error::from_raw_os_error(libc::EIO))
    });
    child.wait().unwrap();
    assert!(
        captured.is_err(),
        "exit must not hide an unknown read error"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_requires_positive_terminal_evidence() {
    assert_eq!(DetachedCleanup::polled_retirement(Ok(0)), Ok(false));
    for events in [libc::POLLIN, libc::POLLHUP, libc::POLLIN | libc::POLLHUP] {
        assert_eq!(DetachedCleanup::polled_retirement(Ok(events)), Ok(true));
    }
    for events in [libc::POLLERR, libc::POLLNVAL, libc::POLLIN | libc::POLLERR] {
        assert!(DetachedCleanup::polled_retirement(Ok(events)).is_err());
    }
    for errno in [libc::EINTR, libc::EIO] {
        assert!(
            DetachedCleanup::polled_retirement(Err(std::io::Error::from_raw_os_error(errno)))
                .is_err()
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_identity_cleanup_signals_only_verified_child() {
    let root = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let mut child = detached_identity_child(root.path());
    let mut unrelated = detached_identity_child(other.path());
    let pid = i32::try_from(child.id()).unwrap();
    let guard = DetachedCleanup::capture(pid, root.path()).unwrap();
    assert!(!guard.retired().unwrap());
    drop(guard);
    let retired = child
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(3)))
        .unwrap();
    let unrelated_alive = unrelated.try_wait().unwrap().is_none();
    unrelated.kill().unwrap();
    unrelated.wait().unwrap();
    assert!(
        retired.is_some(),
        "verified child survived emergency cleanup"
    );
    assert!(unrelated_alive, "unrelated child was killed");
}

#[cfg(target_os = "linux")]
fn read_detached_publication(root: &Path, pid: i32) -> Result<bool, String> {
    let bytes = std::fs::read(root.join("publication-observed")).map_err(|e| e.to_string())?;
    let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    let published = value["published"]
        .as_bool()
        .ok_or("publication observation has no boolean result")?;
    if value != serde_json::json!({"home": root, "pid": pid, "published": published}) {
        return Err("publication observation does not match this fixture invocation".into());
    }
    Ok(published)
}

#[cfg(target_os = "linux")]
#[test]
fn installed_cli_detached_publication_requires_complete_owned_observation() {
    let root = tempfile::tempdir().unwrap();
    let pid = 123;
    assert!(read_detached_publication(root.path(), pid).is_err());
    for invalid in [
        "not json".to_owned(),
        "{}".to_owned(),
        serde_json::json!({"home": "/other", "pid": pid, "published": false}).to_string(),
        serde_json::json!({"home": root.path(), "pid": pid + 1, "published": false}).to_string(),
        serde_json::json!({"home": root.path(), "pid": pid, "published": "false"}).to_string(),
    ] {
        std::fs::write(root.path().join("publication-observed"), invalid).unwrap();
        assert!(read_detached_publication(root.path(), pid).is_err());
    }
    for published in [false, true] {
        std::fs::write(
            root.path().join("publication-observed"),
            serde_json::json!({"home": root.path(), "pid": pid, "published": published})
                .to_string(),
        )
        .unwrap();
        assert_eq!(read_detached_publication(root.path(), pid), Ok(published));
    }
}

#[cfg(target_os = "linux")]
async fn detached_version_children(mode: &str, controlled: bool) {
    detached_version_children_from(mode, controlled, &detached_version_fixture()).await;
}

#[cfg(target_os = "linux")]
async fn detached_version_children_from(mode: &str, controlled: bool, body: &str) {
    let (root, context) = fixture(InstalledCli::Claude, body);
    if controlled {
        std::fs::write(root.path().join("observe-publication"), "").unwrap();
    }
    let mut unrelated = Command::new("/bin/sleep")
        .arg("120")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut command = launch(&context, root.path());
    command.env("VERSION_MODE", mode);
    let mut operation = tokio::spawn(async move { context.observe(&command).await.map(|_| ()) });
    let file = root.path().join("detached-pid");
    let ready = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !file.exists()
                || (controlled && !root.path().join("publication-finished").exists())
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await;
    let child = ready.map_err(|e| e.to_string()).and_then(|()| {
        let text = std::fs::read_to_string(&file).map_err(|e| e.to_string())?;
        let pid = text
            .parse::<i32>()
            .map_err(|e| format!("PID {text:?}: {e}"))?;
        DetachedCleanup::capture(pid, root.path()).map(|guard| (pid, guard))
    });
    // Readiness/read/parse failures still join observe, which owns bounded
    // descendant cleanup. Aborting the caller alone would detach that owner.
    let cancelled = mode == "cancel" && child.is_ok();
    if cancelled {
        operation.abort();
    }
    let result = (&mut operation).await;
    // Observe at the open-before-write point inside the fixture, then read the
    // retained result after joining its owner. No scheduler-dependent hold has
    // to fit inside the production version deadline. Opening the final file
    // instead of staging still deterministically records published=true and fails.
    let publication = controlled.then(|| {
        child
            .as_ref()
            .map_err(Clone::clone)
            .and_then(|(pid, _)| read_detached_publication(root.path(), *pid))
    });
    let cleaned = if let Ok((_, guard)) = &child {
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(7)),
            async {
                while !guard.retired()? {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok::<_, String>(())
            },
        )
        .await
        .map_err(|error| error.to_string())
        .and_then(|result| result)
    } else {
        Err("child identity was not captured; retirement not observed".into())
    };
    let unrelated_alive = unrelated.try_wait().map(|status| status.is_none());
    let unrelated_reaped = unrelated.kill().await;
    let identity = child.map(|(pid, emergency)| {
        drop(emergency);
        pid
    });
    eprintln!(
        "detached fixture: mode={mode} controlled={controlled} pid={identity:?} publication={publication:?} owner={result:?} retired={cleaned:?} unrelated_alive={unrelated_alive:?} unrelated_reaped={unrelated_reaped:?}"
    );
    // All assertions are after owner completion, emergency cleanup,
    // and unrelated kill/reap, including the original pre-parse failure path.
    let _pid = identity.expect("detached child PID readiness and identity");
    if cancelled {
        assert!(result.unwrap_err().is_cancelled());
    } else {
        let result = result.unwrap();
        if mode == "success" {
            assert!(result.is_ok(), "{result:?}");
        } else {
            assert!(result.unwrap_err().contains("timed out"));
        }
    }
    assert!(unrelated_alive.unwrap(), "unrelated process was killed");
    unrelated_reaped.unwrap();
    cleaned.unwrap_or_else(|error| panic!("{mode} detached child retirement: {error}"));
    if let Some(publication) = publication {
        assert!(
            !publication.expect("publication observation"),
            "detached PID was published before its contents were complete"
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn installed_cli_successful_version_reaps_detached_children() {
    detached_version_children("success", false).await;
}
#[cfg(target_os = "linux")]
#[tokio::test]
async fn installed_cli_timed_out_version_reaps_detached_children() {
    detached_version_children("timeout", false).await;
}
#[cfg(target_os = "linux")]
#[tokio::test]
async fn installed_cli_cancelled_version_reaps_detached_children() {
    detached_version_children("cancel", false).await;
}
#[cfg(target_os = "linux")]
#[tokio::test]
async fn installed_cli_detached_pid_is_published_only_when_complete() {
    detached_version_children("success", true).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[should_panic(expected = "detached PID was published before its contents were complete")]
async fn installed_cli_detached_publication_observer_rejects_early_exposure() {
    let early = detached_version_fixture().replace(
        "staging=root/'detached-pid.staging'",
        "staging=root/'detached-pid'",
    );
    detached_version_children_from("success", true, &early).await;
}

// Exercise the macOS fallback on Unix CI too. This only promises ownership of
// the direct child and its process group, not detached descendant containment.
async fn ordinary_version_children(mode: &str) {
    let root = tempfile::tempdir().unwrap();
    let pid_file = root.path().join("pid");
    let mut command = Command::new("/bin/sh");
    command.args(["-c", "sleep 120 </dev/null >/dev/null 2>&1 & echo $! > \"$PID_FILE\"; if [ \"$VERSION_MODE\" = success ]; then printf '1.2.3\\n'; else wait; fi"])
        .env("PID_FILE", &pid_file).env("VERSION_MODE", mode);
    let operation = tokio::spawn(version_output_uncontained(command));
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !pid_file.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .unwrap();
    let pid: i32 = std::fs::read_to_string(pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    if mode == "cancel" {
        operation.abort();
        assert!(operation.await.unwrap_err().is_cancelled());
    } else {
        let result = operation.await.unwrap();
        if mode == "success" {
            assert_eq!(result.unwrap(), b"1.2.3\n");
        } else {
            assert!(result.unwrap_err().contains("timed out"));
        }
    }
    let result = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(7)),
        async {
            loop {
                #[cfg(target_os = "linux")]
                let live = std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| {
                    !s.rsplit_once(") ")
                        .is_some_and(|(_, rest)| rest.starts_with('Z'))
                });
                #[cfg(not(target_os = "linux"))]
                let live = unsafe { libc::kill(pid, 0) } == 0;
                if !live {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await;
    if result.is_err() {
        unsafe {
            libc::kill(pid, libc::SIGKILL);
        }
    }
    assert!(result.is_ok(), "{mode}: ordinary child survived cleanup");
}

#[tokio::test]
async fn installed_cli_macos_fallback_success_reaps_process_group() {
    ordinary_version_children("success").await;
}
#[tokio::test]
async fn installed_cli_macos_fallback_timeout_reaps_process_group() {
    ordinary_version_children("timeout").await;
}
#[tokio::test]
async fn installed_cli_macos_fallback_cancellation_reaps_process_group() {
    ordinary_version_children("cancel").await;
}

#[cfg(target_os = "linux")]
pub(crate) fn owner_failure_context(root: &Path) -> InstalledContext {
    let context = context_in(InstalledCli::Codex, root);
    executable(
        &root.join("codex"),
        &r"#!/usr/bin/python3
import pathlib,os,signal,time
root=pathlib.Path(os.environ['HOME'])
(root/'version-profile').write_text(os.environ['CODEX_HOME'])
(root/'version-cwd').write_text(os.getcwd())
if (root/'hang-owner').exists(): time.sleep(30)
if (root/'fail-owner').exists():
    parent=os.getppid()
    assert b'intentd-codex-diagnostic' in pathlib.Path(f'/proc/{parent}/cmdline').read_bytes()
    os.kill(parent,signal.SIGKILL)
print('@CURRENT@')
"
        .replace("@CURRENT@", &current(InstalledCli::Codex)),
    );
    context
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn installed_cli_preparation_retains_actual_directories_on_owner_failure() {
    for fail in [false, true] {
        let root = crate::test_support::test_tempdir("installed-version-profile");
        let context = owner_failure_context(root.path());
        if fail {
            std::fs::write(root.path().join("fail-owner"), "").unwrap();
        }
        let result = crate::acp_adapter::AcpAdapterCommand::npx(
            root.path().join("npx"),
            intent_providers::CODEX_ACP_NPX_PACKAGE,
        )
        .prepare_with_context(context)
        .await;
        assert_eq!(
            result.is_err(),
            fail,
            "owner failure={fail}: {:?}",
            result.as_ref().err()
        );
        let profile =
            PathBuf::from(std::fs::read_to_string(root.path().join("version-profile")).unwrap());
        let cwd = PathBuf::from(std::fs::read_to_string(root.path().join("version-cwd")).unwrap());
        drop(result);
        let retained = (profile.exists(), cwd.exists());
        if fail {
            let _ = std::fs::remove_dir_all(&profile);
            let _ = std::fs::remove_dir_all(&cwd);
        }
        assert_eq!(
            retained,
            (fail, fail),
            "retain the actual profile and launch directory only when cleanup is unconfirmed"
        );
    }
}

// Kernels without /proc/<pid>/task/<tid>/children (e.g. NVIDIA Jetson L4T)
// cannot confirm teardown. A version the CLI already reported must survive.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn installed_cli_version_survives_unconfirmed_cleanup() {
    use crate::codex_diagnostics::process::test_control::{Control, Stage};
    let root = crate::test_support::test_tempdir("installed-version-cleanup");
    let context = owner_failure_context(root.path());
    let mut command = Command::new(context.runtime.path());
    command
        .arg("--version")
        .env_clear()
        .env("HOME", root.path())
        .env("CODEX_HOME", root.path())
        .current_dir(root.path());
    let (control, mut events) = Control::new(Stage::AdapterVersion, true);
    control.release();
    let bytes = control
        .scope(version_output(command, None))
        .await
        .expect("a reported version is kept when only cleanup is unconfirmed");
    assert_eq!(
        std::str::from_utf8(&bytes).unwrap().trim(),
        current(InstalledCli::Codex)
    );
    let injected = crate::codex_diagnostics::process::test_control::next(
        &mut events,
        Stage::AdapterVersion,
        true,
    )
    .await;
    assert!(
        injected.home.is_dir(),
        "unconfirmed cleanup still retains the probe directory"
    );
    std::fs::remove_dir_all(&injected.home).unwrap();
}

#[cfg(target_os = "linux")]
pub(crate) async fn cancel_version_owner(operation: tokio::task::JoinHandle<()>, root: &Path) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(3)),
        async {
            while !root.join("version-cwd").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .unwrap();
    let profile = PathBuf::from(std::fs::read_to_string(root.join("version-profile")).unwrap());
    let cwd = PathBuf::from(std::fs::read_to_string(root.join("version-cwd")).unwrap());
    operation.abort();
    assert!(operation.await.unwrap_err().is_cancelled());
    assert!(profile.is_dir());
    assert!(cwd.is_dir());
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(8)),
        async {
            while profile.exists() || cwd.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("actual profile and launch directory released after confirmed cleanup");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn installed_cli_cancelled_preparation_releases_actual_directories_after_cleanup() {
    let root = crate::test_support::test_tempdir("installed-version-cancel");
    let context = owner_failure_context(root.path());
    std::fs::write(root.path().join("hang-owner"), "").unwrap();
    let npx = root.path().join("npx");
    let operation = tokio::spawn(async move {
        let _ = crate::acp_adapter::AcpAdapterCommand::npx(
            npx,
            intent_providers::CODEX_ACP_NPX_PACKAGE,
        )
        .prepare_with_context(context)
        .await;
    });
    cancel_version_owner(operation, root.path()).await;
}

/// Seed a complete Intent-managed bundled CLI under `home` that reports
/// `version`, so selection never runs npm or touches the developer's home.
fn seed_bundled(home: &Path, cli: InstalledCli, version: &str) -> PathBuf {
    let bundled = intent_providers::adapter_cli::requirement(cli.provider_id())
        .unwrap()
        .bundled
        .unwrap();
    let dir =
        crate::bundled_cli::version_dir(&crate::bundled_cli::root_in(home).unwrap(), &bundled);
    let bin = dir.join("node_modules/.bin");
    std::fs::create_dir_all(&bin).unwrap();
    let path = bin.join(cli.command());
    executable(
        &path,
        &format!(
            "#!/bin/sh\n[ \"$1\" = --version ] || exit 97\n[ \"${}\" = \"$0\" ] || exit 98\nprintf '%s\\n' '{version}'\n",
            cli.path_env()
        ),
    );
    std::fs::write(dir.join(".intent-bundled-ready"), bundled.spec()).unwrap();
    path
}

fn bundled_version(provider: &str) -> String {
    intent_providers::adapter_cli::requirement(provider)
        .unwrap()
        .bundled
        .unwrap()
        .version
        .to_string()
}

#[tokio::test]
async fn confirmed_old_codex_and_claude_launch_the_bundled_cli_instead() {
    let codex = bundled_version("codex");
    let claude = bundled_version("claude-code");
    for (cli, old, bundled_output) in [
        (
            InstalledCli::Codex,
            // cli-fixture-version: allow — confirmed-old CLIs launch the bundled copy
            "codex-cli 0.114.0",
            format!("codex-cli {codex}"),
        ),
        (
            InstalledCli::Claude,
            // cli-fixture-version: allow — confirmed-old CLIs launch the bundled copy
            "1.0.128 (Claude Code)",
            format!("{claude} (Claude Code)"),
        ),
    ] {
        let (root, mut context) = fixture(cli, &format!("#!/bin/sh\nprintf '%s' '{old}'\n"));
        let host = context.runtime.clone();
        let bundled = seed_bundled(root.path(), cli, &bundled_output);
        let mut command = launch(&context, root.path());
        let (_, version) = context.select_launch(&command, None).await.unwrap();
        assert_eq!(version, bundled_output);
        assert_eq!(context.runtime.path(), bundled);
        assert_eq!(context.replaced_host(), Some(&host));
        // Before the selection is applied the launch still names the host CLI.
        assert_eq!(env(&command, cli.path_env()), Some(host.path().into()));
        context.apply_selection(&mut command);
        assert_eq!(env(&command, cli.path_env()), Some(bundled.clone().into()));
        assert_eq!(
            env(&command, "HOME"),
            Some(root.path().into()),
            "env is preserved"
        );

        // The production launch preparation takes the same path.
        let (root, context) = fixture(cli, &format!("#!/bin/sh\nprintf '%s' '{old}'\n"));
        seed_bundled(root.path(), cli, &bundled_output);
        let prepared = crate::acp_adapter::AcpAdapterCommand::binary(
            "/must-not-launch-adapter".into(),
            vec![],
        )
        .cwd(root.path().to_owned())
        .prepare_with_context(context)
        .await;
        assert!(
            prepared.is_ok(),
            "{old}: {}",
            prepared.err().unwrap_or_default()
        );
    }
}

#[tokio::test]
async fn current_newer_and_unknown_versions_keep_the_installed_cli() {
    let minimum = intent_providers::adapter_cli::requirement("codex")
        .unwrap()
        .minimum
        .to_string();
    let claude = bundled_version("claude-code");
    let patch_lag = format!("{}.0 (Claude Code)", claude.rsplit_once('.').unwrap().0);
    for (cli, version) in [
        (InstalledCli::Codex, minimum.as_str()),
        // cli-fixture-version: allow — a far-newer Codex keeps the installed CLI
        (InstalledCli::Codex, "codex-cli 99.0.0"),
        (InstalledCli::Codex, "unknown"),
        (InstalledCli::Claude, patch_lag.as_str()),
        (InstalledCli::Claude, "unknown"),
    ] {
        let (root, mut context) = fixture(cli, &format!("#!/bin/sh\nprintf '%s' '{version}'\n"));
        let host = context.runtime.clone();
        // Even a ready bundled copy is not used for a CLI that is not old.
        seed_bundled(root.path(), cli, "99.0.0");
        let command = launch(&context, root.path());
        let (_, observed) = context.select_launch(&command, None).await.unwrap();
        assert_eq!(observed, version);
        assert_eq!(context.runtime, host);
        assert!(context.replaced_host().is_none());
    }
}

#[tokio::test]
async fn failed_or_old_bundled_cli_reports_both_versions_and_the_reason() {
    let minimum = intent_providers::adapter_cli::requirement("codex")
        .unwrap()
        .minimum
        .to_string();
    let spec = intent_providers::adapter_cli::requirement("codex")
        .unwrap()
        .bundled
        .unwrap()
        .spec();
    // No usable home: the install cannot be attempted, and nothing launches.
    let root = tempfile::tempdir().unwrap();
    executable(
        &root.path().join("codex"),
        // cli-fixture-version: allow — an old Codex with no usable bundled copy
        "#!/bin/sh\nprintf 'codex-cli 0.114.0'\n",
    );
    let runtime = InstalledCli::Codex
        .resolve_in_dirs(&[root.path().to_owned()], false)
        .unwrap();
    let mut context = InstalledContext::from_inputs(
        runtime,
        &BTreeMap::new(),
        BTreeMap::from([("PATH".into(), "/bin:/usr/bin".into())]),
        &intent_core::cli_env::CodexEnvNames::default(),
    )
    .unwrap();
    let command = launch(&context, root.path());
    let error = context
        .select_launch(&command, None)
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("0.114.0") && error.contains(&minimum),
        "{error}"
    );
    assert!(error.contains("Upgrade Codex"), "{error}");
    assert!(
        error.contains(&spec) && error.contains("home directory"),
        "{error}"
    );

    // A bundled copy that itself reports an old version is never launched.
    let (root, mut context) = fixture(
        InstalledCli::Codex,
        // cli-fixture-version: allow — an old Codex with an old bundled copy
        "#!/bin/sh\nprintf 'codex-cli 0.114.0'\n",
    );
    // cli-fixture-version: allow — a bundled copy that is itself old is never launched
    seed_bundled(root.path(), InstalledCli::Codex, "codex-cli 0.1.0");
    let command = launch(&context, root.path());
    let error = context
        .select_launch(&command, None)
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("0.1.0") && error.contains(&minimum),
        "{error}"
    );
}

#[tokio::test]
async fn old_claude_keeps_the_installed_cli_when_the_bundled_copy_is_unavailable() {
    // Claude had no launch minimum before the bundled fallback: an install
    // failure (unit tests never install) must not block Claude launches.
    let (root, mut context) = fixture(
        InstalledCli::Claude,
        // cli-fixture-version: allow — old Claude keeps the installed CLI without a bundled copy
        "#!/bin/sh\nprintf '1.0.128 (Claude Code)'\n",
    );
    let host = context.runtime.clone();
    let command = launch(&context, root.path());
    let (_, version) = context.select_launch(&command, None).await.unwrap();
    // cli-fixture-version: allow — old Claude keeps the installed CLI without a bundled copy
    assert_eq!(version, "1.0.128 (Claude Code)");
    assert_eq!(context.runtime, host);
    assert!(context.replaced_host().is_none());

    // Codex keeps its hard minimum and reports the install failure distinctly.
    let (root, mut context) = fixture(
        InstalledCli::Codex,
        // cli-fixture-version: allow — old Codex keeps its hard minimum
        "#!/bin/sh\nprintf 'codex-cli 0.114.0'\n",
    );
    let command = launch(&context, root.path());
    let error = context.select_launch(&command, None).await.err().unwrap();
    assert!(
        matches!(error, LaunchSelectionError::BundledUnavailable(_)),
        "{error}"
    );
}

#[tokio::test]
async fn bundled_catalog_key_differs_from_the_installed_cli_key() {
    let codex = bundled_version("codex");
    let (root, context) = fixture(
        InstalledCli::Codex,
        // cli-fixture-version: allow — the bundled catalog key replaces an old installed Codex
        "#!/bin/sh\nprintf 'codex-cli 0.114.0'\n",
    );
    seed_bundled(
        root.path(),
        InstalledCli::Codex,
        &format!("codex-cli {codex}"),
    );
    let host = context.with_catalog_fingerprint().await.unwrap();
    let command = launch(&host, root.path());
    let (host_identity, _) = host.observe(&command).await.unwrap();
    let mut selected = host.clone();
    let (identity, _) = selected.select_launch(&command, None).await.unwrap();
    let (host_key, bundled_key) = (host.key(&host_identity), selected.key(&identity));
    assert!(
        host_key.is_some() && bundled_key.is_some(),
        "fingerprint survives the switch"
    );
    assert_ne!(host_key, bundled_key);
}

#[tokio::test]
#[ignore = "requires INTENT_CODEX_OLD_TEST_BINARY pointing to a real below-minimum Codex CLI"]
async fn codex_real_old_runtime_is_rejected_before_adapter_start() {
    let binary = std::env::var_os("INTENT_CODEX_OLD_TEST_BINARY").expect("set old Codex path");
    let (root, context) = fixture(InstalledCli::Codex, "#!/bin/sh\nexit 99\n");
    std::fs::remove_file(root.path().join("codex")).unwrap();
    std::os::unix::fs::symlink(binary, root.path().join("codex")).unwrap();
    let result =
        crate::acp_adapter::AcpAdapterCommand::binary("/must-not-launch-adapter".into(), vec![])
            .cwd(root.path().to_owned())
            .prepare_with_context(context)
            .await;
    let Err(error) = result else {
        panic!("old runtime reached adapter preparation");
    };
    let requirement = intent_providers::adapter_cli::requirement("codex").unwrap();
    assert!(error.contains("0.114.0"), "{error}");
    assert!(error.contains(&requirement.minimum.to_string()), "{error}");
    println!("{error}");
}

// ---------------------------------------------------------------------------
// Named provider profiles (PROTOCOL §5.54): the overlay resolves before
// account/home lookup, isolation and catalog fingerprinting.
// ---------------------------------------------------------------------------

fn profile(
    reference: &str,
    fingerprint: &str,
    entries: &[(&str, Option<&str>)],
) -> std::sync::Arc<intent_acp::ProfileEnv> {
    std::sync::Arc::new(intent_acp::ProfileEnv::new(
        reference,
        fingerprint,
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.map(str::to_owned)))
            .collect(),
    ))
}

/// A context whose inherited env and captured shell credentials name the
/// "personal" account, conflicting with every profile below.
fn conflicting_context(cli: InstalledCli, root: &Path, body: &str) -> InstalledContext {
    executable(&root.join(cli.command()), body);
    let runtime = cli.resolve_in_dirs(&[root.to_owned()], false).unwrap();
    let personal = root.join("personal");
    let inherited = BTreeMap::from([
        (OsString::from("HOME"), root.as_os_str().to_owned()),
        ("PATH".into(), "/bin:/usr/bin".into()),
        ("CODEX_HOME".into(), personal.as_os_str().to_owned()),
        ("CLAUDE_CONFIG_DIR".into(), personal.as_os_str().to_owned()),
        ("OPENAI_BASE_URL".into(), "https://personal.invalid".into()),
    ]);
    let captured = BTreeMap::from([
        ("OPENAI_API_KEY".to_owned(), "personal-captured".to_owned()),
        (
            "ANTHROPIC_API_KEY".to_owned(),
            "personal-captured".to_owned(),
        ),
    ]);
    InstalledContext::from_inputs(
        runtime,
        &captured,
        inherited,
        &intent_core::cli_env::CodexEnvNames::default(),
    )
    .unwrap()
}

#[test]
fn profile_overlay_beats_inherited_and_captured_before_home_lookup() {
    let root = tempfile::tempdir().unwrap();
    let base = conflicting_context(InstalledCli::Codex, root.path(), "#!/bin/sh\n");
    let work = root.path().join("work");
    assert_eq!(base.codex_home(), Some(root.path().join("personal")));
    let context = base.with_profile(Some(profile(
        "codex@work",
        "f1",
        &[
            ("CODEX_HOME", Some(work.to_str().unwrap())),
            ("OPENAI_API_KEY", Some("work-key")),
            ("OPENAI_BASE_URL", None),
            ("EMPTY_SETTING", Some("")),
        ],
    )));
    assert_eq!(context.codex_home(), Some(work.clone()));
    let command = launch(&context, root.path());
    assert_eq!(env(&command, "CODEX_HOME"), Some(work.into_os_string()));
    assert_eq!(env(&command, "OPENAI_API_KEY"), Some("work-key".into()));
    assert_eq!(env(&command, "EMPTY_SETTING"), Some(OsString::new()));
    assert!(env(&command, "OPENAI_BASE_URL").is_none());
    assert_eq!(
        env(&command, "CODEX_PATH"),
        Some(context.runtime.path().as_os_str().to_owned())
    );
    assert_eq!(
        env(&command, "CODEX_CONFIG"),
        Some(intent_providers::CODEX_SUBAGENT_POLICY_CONFIG.into())
    );
    assert!(context.secret_values().contains(&"work-key".to_owned()));
    assert!(std::env::var_os("EMPTY_SETTING").is_none());
}

#[test]
fn mcp_config_file_follows_the_profile_overlay() {
    let root = tempfile::tempdir().unwrap();
    let personal = root.path().join("personal");
    let work = root.path().join("work");
    let codex = conflicting_context(InstalledCli::Codex, root.path(), "#!/bin/sh\n");
    assert_eq!(codex.mcp_config_file(), Some(personal.join("config.toml")));
    let codex = codex.with_profile(Some(profile(
        "codex@work",
        "f1",
        &[("CODEX_HOME", Some(work.to_str().unwrap()))],
    )));
    assert_eq!(codex.mcp_config_file(), Some(work.join("config.toml")));

    let claude = conflicting_context(InstalledCli::Claude, root.path(), "#!/bin/sh\n");
    assert_eq!(
        claude.mcp_config_file(),
        Some(personal.join(".claude.json"))
    );
    let claude_work = claude.clone().with_profile(Some(profile(
        "claude-code@work",
        "f1",
        &[("CLAUDE_CONFIG_DIR", Some(work.to_str().unwrap()))],
    )));
    assert_eq!(
        claude_work.mcp_config_file(),
        Some(work.join(".claude.json"))
    );
    let claude_unset = claude.with_profile(Some(profile(
        "claude-code@default-home",
        "f1",
        &[("CLAUDE_CONFIG_DIR", None)],
    )));
    assert_eq!(
        claude_unset.mcp_config_file(),
        Some(root.path().join(".claude.json"))
    );
}

#[test]
fn profile_cannot_override_enforced_executable_or_policy() {
    let root = tempfile::tempdir().unwrap();
    let context = conflicting_context(InstalledCli::Codex, root.path(), "#!/bin/sh\n")
        .with_profile(Some(profile(
            "codex@work",
            "f1",
            &[
                ("CODEX_PATH", Some("/profile/codex")),
                ("CODEX_CONFIG", Some("profile-policy")),
            ],
        )));
    let command = launch(&context, root.path());
    assert_eq!(
        env(&command, "CODEX_PATH"),
        Some(context.runtime.path().as_os_str().to_owned())
    );
    assert_eq!(
        env(&command, "CODEX_CONFIG"),
        Some(intent_providers::CODEX_SUBAGENT_POLICY_CONFIG.into())
    );
}

#[test]
fn profile_custom_keys_survive_isolated_application() {
    let root = tempfile::tempdir().unwrap();
    let context = conflicting_context(InstalledCli::Codex, root.path(), "#!/bin/sh\n")
        .with_profile(Some(profile(
            "codex@work",
            "f1",
            &[("WORK_GATEWAY_TOKEN", Some("gateway"))],
        )));
    let mut command = Command::new("unused");
    context.apply_isolated(&mut command);
    assert_eq!(env(&command, "WORK_GATEWAY_TOKEN"), Some("gateway".into()));
}

#[tokio::test]
async fn profile_catalog_keys_never_cross_profiles_or_settings_changes() {
    let root = tempfile::tempdir().unwrap();
    let base = conflicting_context(InstalledCli::Codex, root.path(), "#!/bin/sh\n");
    let identity = {
        let (_dir, fixture) = fixture(InstalledCli::Codex, &current_script(InstalledCli::Codex));
        let command = launch(&fixture, root.path());
        fixture.observe(&command).await.unwrap().0
    };
    let key = |p: Option<std::sync::Arc<intent_acp::ProfileEnv>>| {
        let context = base.clone().with_profile(p);
        let identity = identity.clone();
        async move {
            context
                .with_catalog_fingerprint()
                .await
                .unwrap()
                .key(&identity)
                .unwrap()
        }
    };
    let entries = [("OPENAI_API_KEY", Some("same"))];
    let default = key(None).await;
    let work = key(Some(profile("codex@work", "f1", &entries))).await;
    let work_edited = key(Some(profile("codex@work", "f2", &entries))).await;
    let personal = key(Some(profile("codex@personal", "f1", &entries))).await;
    let all = [&default, &work, &work_edited, &personal];
    for (i, a) in all.iter().enumerate() {
        for b in &all[i + 1..] {
            assert_ne!(a, b);
        }
    }
    assert_eq!(work, key(Some(profile("codex@work", "f1", &entries))).await);
}

#[tokio::test]
async fn claude_profile_config_dir_selects_fingerprinted_credentials() {
    let root = tempfile::tempdir().unwrap();
    let base = conflicting_context(InstalledCli::Claude, root.path(), "#!/bin/sh\n");
    let work = root.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::create_dir_all(root.path().join("personal")).unwrap();
    let context = base.with_profile(Some(profile(
        "claude-code@work",
        "f1",
        &[
            ("CLAUDE_CONFIG_DIR", Some(work.to_str().unwrap())),
            ("ANTHROPIC_API_KEY", None),
        ],
    )));
    let command = launch(&context, root.path());
    assert!(env(&command, "ANTHROPIC_API_KEY").is_none());
    assert_eq!(
        env(&command, "CLAUDE_CONFIG_DIR"),
        Some(work.clone().into())
    );
    let fingerprint = |c: InstalledContext| async move {
        c.with_catalog_fingerprint().await.unwrap().context_key
    };
    let before = fingerprint(context.clone()).await;
    std::fs::write(root.path().join("personal/.credentials.json"), "{}").unwrap();
    assert_eq!(before, fingerprint(context.clone()).await);
    std::fs::write(work.join(".credentials.json"), "{}").unwrap();
    assert_ne!(before, fingerprint(context).await);
}

#[tokio::test]
async fn profile_isolated_codex_home_is_seeded_from_the_profile_account() {
    let root = tempfile::tempdir().unwrap();
    for (account, auth) in [("personal", "personal-auth"), ("work", "work-auth")] {
        std::fs::create_dir_all(root.path().join(account)).unwrap();
        std::fs::write(root.path().join(account).join("auth.json"), auth).unwrap();
    }
    let work = root.path().join("work");
    let context = conflicting_context(
        InstalledCli::Codex,
        root.path(),
        &format!(
            "#!/bin/sh\ncat \"$CODEX_HOME/auth.json\" > \"$HOME/seeded\"\nprintf '%s' \"$OPENAI_API_KEY\" > \"$HOME/key\"\nprintf '%s\\n' '{}'\n",
            current(InstalledCli::Codex)
        ),
    )
    .with_profile(Some(profile(
        "codex@work",
        "f1",
        &[
            ("CODEX_HOME", Some(work.to_str().unwrap())),
            ("OPENAI_API_KEY", Some("work-key")),
        ],
    )));
    let _cmd = crate::acp_adapter::AcpAdapterCommand::binary("/bin/true".into(), vec![])
        .prepare_with_context(context)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(root.path().join("seeded")).unwrap(),
        "work-auth"
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("key")).unwrap(),
        "work-key"
    );
}

#[tokio::test]
async fn refreshed_catalog_fingerprint_tracks_synced_codex_auth_for_retry() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let user_auth = work.join("auth.json");
    std::fs::write(&user_auth, r#"{"tokens":{"access_token":"expired"}}"#).unwrap();

    let body = format!(
        "#!/bin/sh\nprintf '%s\\n' '{}'\n",
        current(InstalledCli::Codex)
    );
    let base_context =
        conflicting_context(InstalledCli::Codex, root.path(), &body).with_profile(Some(profile(
            "codex@work",
            "f1",
            &[("CODEX_HOME", Some(work.to_str().unwrap()))],
        )));

    let cmd = crate::acp_adapter::AcpAdapterCommand::binary("/bin/true".into(), vec![])
        .prepare_with_context(
            base_context
                .clone()
                .with_catalog_fingerprint()
                .await
                .unwrap(),
        )
        .await
        .unwrap();
    let before_key = cmd.installed_key().unwrap();

    let isolated_home = std::path::PathBuf::from(cmd.installed_env_var("CODEX_HOME").unwrap());
    let renewed = r#"{"tokens":{"access_token":"renewed"}}"#;
    std::fs::write(isolated_home.join("auth.json"), renewed).unwrap();
    assert!(cmd.sync_renewed_codex_auth().await);
    assert_eq!(std::fs::read_to_string(&user_auth).unwrap(), renewed);

    let refreshed = cmd.with_refreshed_catalog_fingerprint().await.unwrap();
    let refreshed_key = refreshed.installed_key().unwrap();
    assert_ne!(refreshed_key, before_key);

    let fresh_cmd = crate::acp_adapter::AcpAdapterCommand::binary("/bin/true".into(), vec![])
        .prepare_with_context(
            base_context
                .clone()
                .with_catalog_fingerprint()
                .await
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(refreshed_key, fresh_cmd.installed_key().unwrap());

    // Any subsequent external change invalidates the refreshed fingerprint.
    std::fs::write(&user_auth, r#"{"tokens":{"access_token":"external"}}"#).unwrap();
    let external_cmd = crate::acp_adapter::AcpAdapterCommand::binary("/bin/true".into(), vec![])
        .prepare_with_context(base_context.with_catalog_fingerprint().await.unwrap())
        .await
        .unwrap();
    assert_ne!(refreshed_key, external_cmd.installed_key().unwrap());
}

#[tokio::test]
async fn concurrent_profiles_launch_with_their_own_environment() {
    let root = tempfile::tempdir().unwrap();
    let var = format!(
        "PROFILE_TEST_{}",
        uuid::Uuid::new_v4().simple().to_string().to_uppercase()
    );
    let body = format!(
        "#!/bin/sh\nprintf '%s' \"${var}\" > \"$HOME/seen-${var}\"\nprintf '%s\\n' '{}'\n",
        current(InstalledCli::Codex)
    );
    let base = conflicting_context(InstalledCli::Codex, root.path(), &body);
    let run = |who: &'static str| {
        let context = base.clone().with_profile(Some(profile(
            &format!("codex@{who}"),
            "f1",
            &[(var.as_str(), Some(who))],
        )));
        let root = root.path().to_owned();
        async move {
            let command = launch(&context, &root);
            context.observe(&command).await.unwrap();
        }
    };
    tokio::join!(run("work"), run("personal"));
    for who in ["work", "personal"] {
        assert_eq!(
            std::fs::read_to_string(root.path().join(format!("seen-{who}"))).unwrap(),
            who
        );
    }
    assert!(std::env::var_os(&var).is_none());
}

#[test]
fn profile_codex_home_config_names_select_inherited_credentials() {
    let root = tempfile::tempdir().unwrap();
    executable(&root.path().join("codex"), "#!/bin/sh\n");
    let runtime = InstalledCli::Codex
        .resolve_in_dirs(&[root.path().to_owned()], false)
        .unwrap();
    let work = root.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::write(
        work.join("config.toml"),
        "[model_providers.corp]\nenv_key='CORP_API_KEY'\n",
    )
    .unwrap();
    let inherited = BTreeMap::from([
        (OsString::from("HOME"), root.path().as_os_str().to_owned()),
        ("PATH".into(), "/bin:/usr/bin".into()),
        ("CORP_API_KEY".into(), "corp-secret".into()),
    ]);
    let base = InstalledContext::from_inputs(
        runtime,
        &BTreeMap::new(),
        inherited,
        &intent_core::cli_env::CodexEnvNames::default(),
    )
    .unwrap();
    // The Default home declares nothing: its isolated probe drops the key.
    let mut default_probe = Command::new("unused");
    base.apply_isolated(&mut default_probe);
    assert!(env(&default_probe, "CORP_API_KEY").is_none());
    assert!(!base.secret_values().contains(&"corp-secret".to_owned()));

    let context = base.with_profile(Some(profile(
        "codex@work",
        "f1",
        &[("CODEX_HOME", Some(work.to_str().unwrap()))],
    )));
    let mut probe = Command::new("unused");
    context.apply_isolated(&mut probe);
    assert_eq!(env(&probe, "CORP_API_KEY"), Some("corp-secret".into()));
    assert!(context.secret_values().contains(&"corp-secret".to_owned()));
    // Runs keep it too, so checks and runs agree.
    assert_eq!(
        env(&launch(&context, root.path()), "CORP_API_KEY"),
        Some("corp-secret".into())
    );
}

#[test]
fn profile_codex_home_with_unreadable_config_keeps_existing_names() {
    let root = tempfile::tempdir().unwrap();
    let base = conflicting_context(InstalledCli::Codex, root.path(), "#!/bin/sh\n");
    let work = root.path().join("work");
    std::fs::create_dir_all(work.join("config.toml")).unwrap();
    let context = base.with_profile(Some(profile(
        "codex@work",
        "f1",
        &[("CODEX_HOME", Some(work.to_str().unwrap()))],
    )));
    assert_eq!(context.codex_home(), Some(work));
}

#[test]
fn profile_path_consumes_captured_shell_credentials_like_default() {
    let root = tempfile::tempdir().unwrap();
    let base = conflicting_context(InstalledCli::Claude, root.path(), "#!/bin/sh\n");
    let context = base.clone().with_profile(Some(profile(
        "claude-code@work",
        "f1",
        &[("ANTHROPIC_BASE_URL", Some("https://work.invalid"))],
    )));
    // ANTHROPIC_API_KEY exists only in the captured login shell: the profile
    // leaves it alone, so launches and probes see it exactly as Default does.
    for command in [launch(&base, root.path()), launch(&context, root.path())] {
        assert_eq!(
            env(&command, "ANTHROPIC_API_KEY"),
            Some("personal-captured".into())
        );
    }
    let mut probe = Command::new("unused");
    context.apply_isolated(&mut probe);
    assert_eq!(
        env(&probe, "ANTHROPIC_API_KEY"),
        Some("personal-captured".into())
    );
}

#[tokio::test]
async fn a_missing_cli_uses_an_existing_bundled_copy_without_installing() {
    for cli in [InstalledCli::Codex, InstalledCli::Claude] {
        let home = tempfile::tempdir().unwrap();
        // Nothing bundled yet: discovery-only callers never install.
        let err = bundled_for_missing(cli, Some(home.path()), false)
            .await
            .unwrap_err();
        assert!(err.contains("bundled"), "{err}");
        let seeded = seed_bundled(home.path(), cli, &bundled_version(cli.provider_id()));
        let runtime = bundled_for_missing(cli, Some(home.path()), false)
            .await
            .unwrap();
        assert_eq!(runtime.path(), seeded, "{cli:?}");
        // A launch reuses the complete copy instead of running npm.
        let launch = bundled_for_missing(cli, Some(home.path()), true)
            .await
            .unwrap();
        assert_eq!(launch.path(), seeded, "{cli:?}");
    }
}

#[tokio::test]
async fn a_missing_cli_without_a_home_has_no_bundled_fallback() {
    assert!(bundled_for_missing(InstalledCli::Codex, None, true)
        .await
        .is_err());
}

#[test]
fn missing_cli_discovery_is_classified_as_cli_missing() {
    use intent_providers::installed_cli::InstalledCli;
    for cli in [InstalledCli::Codex, InstalledCli::Claude] {
        let Err(err) = InstalledContext::classify(cli.resolve_in_dirs(&[], false)) else {
            panic!("no search dirs ⇒ missing CLI");
        };
        assert!(err.cli_missing, "{cli:?}");
        let expected = cli.resolve_in_dirs(&[], false).unwrap_err().to_string();
        assert_eq!(err.message, expected, "warning text is unchanged");
        assert_eq!(String::from(err), expected);
    }
}

#[test]
fn codex_api_key_profile_runs_in_its_own_home_and_signs_in_with_the_key() {
    let root = tempfile::tempdir().unwrap();
    let base = conflicting_context(InstalledCli::Codex, root.path(), "#!/bin/sh\n");
    let personal = root.path().join("personal");
    std::fs::create_dir_all(&personal).unwrap();
    std::fs::write(personal.join("auth.json"), "personal-login").unwrap();
    let context = base.with_profile(Some(profile(
        "codex@work",
        "f1",
        &[
            ("CODEX_API_KEY", Some("sk-work")),
            ("CODEX_ACCESS_TOKEN", None),
            ("OPENAI_API_KEY", None),
        ],
    )));
    assert!(context.signs_in_with_codex_api_key());
    let home = context.codex_home().unwrap();
    assert!(home.starts_with(root.path().join(".intent/codex-api-key")));
    assert!(home.is_dir());
    let command = launch(&context, root.path());
    assert_eq!(env(&command, "CODEX_HOME"), Some(home.into_os_string()));
    assert_eq!(
        env(&command, "DEFAULT_AUTH_REQUEST"),
        Some(r#"{"methodId":"api-key"}"#.into())
    );
    assert_eq!(env(&command, "CODEX_API_KEY"), Some("sk-work".into()));
    let mut isolated = Command::new("unused-adapter");
    context.apply_isolated(&mut isolated);
    assert_eq!(
        env(&isolated, "DEFAULT_AUTH_REQUEST"),
        Some(r#"{"methodId":"api-key"}"#.into())
    );
    assert_eq!(
        std::fs::read_to_string(personal.join("auth.json")).unwrap(),
        "personal-login"
    );
}

#[test]
fn codex_profiles_without_an_api_key_keep_their_account_home() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    for entries in [
        vec![("CODEX_ACCESS_TOKEN", Some("a.b.c"))],
        vec![
            ("CODEX_HOME", Some(work.to_str().unwrap())),
            ("CODEX_API_KEY", Some("sk-work")),
        ],
        vec![("CODEX_API_KEY", Some(""))],
    ] {
        let context = conflicting_context(InstalledCli::Codex, root.path(), "#!/bin/sh\n")
            .with_profile(Some(profile("codex@work", "f1", &entries)));
        let command = launch(&context, root.path());
        assert_eq!(env(&command, "DEFAULT_AUTH_REQUEST"), None, "{entries:?}");
        assert!(!context.signs_in_with_codex_api_key(), "{entries:?}");
    }
    assert!(!root.path().join(".intent").exists());
}
