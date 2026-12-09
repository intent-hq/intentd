//! Exercise the real doctor CLI with isolated, prompt-free ACP/npm fixtures.
//! Linux execution is evidence for Linux only; native ownership has its own tests.

#![cfg(any(target_os = "linux", target_os = "macos"))]

use crate::common;

use std::fmt::Write;
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use intent_acp::fake_npx::{sh_quote, FakeNpx};
use intent_core::settings_file::SettingsFile;
use intent_providers::discover::ProviderLaunch;
use intent_services::codex_diagnostics::CodexLaunch;
use intentd_test_support::GuardedChild;
use serde_json::{json, Value};

const SELECTION: &str = "INTENTD_DOCTOR_FIXTURE_SELECTION";
const CANARIES: &[&str] = &[
    "credential-canary",
    "account-canary",
    "user@example.invalid",
    "sk-fixture-key",
    "session-canary",
    "private-cursor",
];

fn executable(path: &Path, contents: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, contents).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

struct Fixture {
    root: tempfile::TempDir,
    adapter: PathBuf,
    runtime: PathBuf,
    selection: &'static str,
}

impl Fixture {
    fn new(selection: &'static str, config: &Value) -> Self {
        let root = common::test_tempdir("doctor-codex");
        let bin = root.path().join("bin");
        fs::create_dir(&bin).unwrap();
        #[cfg(target_os = "linux")]
        {
            let node =
                intent_core::canonicalize(intent_providers::find_node().expect("Node required"))
                    .unwrap();
            // Keep toolchain selection beside the fixture npx. Only synthetic
            // launchers disable host tracing; production probe bounds stay intact.
            symlink(&node, bin.join("node-real")).unwrap();
            executable(
                &bin.join("node"),
                &format!(
                    "#!/bin/sh\nexport DD_INSTRUMENT_SERVICE_WITH_APM=false\nexec '{}' \"$@\"\n",
                    bin.join("node-real").display()
                ),
            );
        }
        #[cfg(target_os = "macos")]
        executable(&bin.join("node"), &format!("#!/bin/sh\nprintf invoked > '{}'\nprintf 'credential-canary'\nprintf 'account-canary' >&2\nexit 93\n", root.path().join("node-ran").display()));
        let adapter = root
            .path()
            .join("node_modules/@agentclientprotocol/codex-acp/dist/index.js");
        let runtime = root.path().join("node_modules/@openai/codex/bin/codex.js");
        for (path, role) in [(&adapter, "acp"), (&runtime, "raw")] {
            executable(
                path,
                &format!(
                    "#!/usr/bin/env node\nconst role={};const fixture={};\n{}\n{}",
                    json!(role),
                    json!(root.path()),
                    include_str!("fixtures/codex-doctor-version.cjs"),
                    include_str!("../../intent-services/src/codex_diagnostics/catalog_fixture.cjs")
                ),
            );
        }
        let pin = intent_providers::config::CODEX_ACP_NPX_PACKAGE
            .rsplit_once('@')
            .unwrap()
            .1;
        for (path, name, version, bin_name, entry) in [
            (
                &adapter,
                "@agentclientprotocol/codex-acp",
                pin,
                "codex-acp",
                "dist/index.js",
            ),
            (
                &runtime,
                "@openai/codex",
                "0.333.4",
                "codex",
                "bin/codex.js",
            ),
        ] {
            fs::write(
                path.parent()
                    .unwrap()
                    .parent()
                    .unwrap()
                    .join("package.json"),
                json!({"name":name,"version":version,"bin":{bin_name:entry}}).to_string(),
            )
            .unwrap();
        }
        let npx_fixture = root.path().join("npx.cjs");
        fs::write(
            &npx_fixture,
            format!(
                "const fixture={};\n{}",
                json!(root.path()),
                include_str!("fixtures/codex-doctor-npx.cjs")
            ),
        )
        .unwrap();
        FakeNpx::new(intent_providers::config::CODEX_ACP_NPX_PACKAGE)
            .then(&format!(
                "shift \"$npx_prefix_len\"\nexec node {} \"$@\"",
                sh_quote(npx_fixture.to_str().unwrap())
            ))
            .write(&bin.join("npx"))
            .unwrap();
        // Canonical CLI is independent of the package dependency. The latter
        // remains present but must never be executed as a fallback.
        #[cfg(target_os = "linux")]
        fs::copy(&runtime, bin.join("codex")).unwrap();
        #[cfg(target_os = "macos")]
        executable(&bin.join("codex"), &format!(
            // cli-fixture-version: allow — doctor reports this exact measured version
            "#!/bin/sh\n[ \"$1\" = --version ] || exit 91\nprintf '%s\\n' '{{\"role\":\"raw\",\"version\":true}}' >> '{}'\nprintf 'codex-cli 0.333.4\\n'\n",
            root.path().join("events.jsonl").display()
        ));
        executable(
            &runtime,
            &format!(
                "#!/bin/sh\nprintf invoked > '{}'\nexit 93\n",
                root.path().join("bundled-runtime-ran").display()
            ),
        );
        let mut settings = SettingsFile::default();
        // Keep the pre-existing non-Codex provider probes off installed accounts.
        for provider in intent_providers::ACP_PROVIDERS {
            // The mock provider's command is Node itself; it is gated off by
            // env_clear and must not replace the fixture's Node executable.
            if provider.id != "codex" && provider.id != "mock" {
                let stub = bin.join(provider.command);
                executable(&stub, "#!/bin/sh\nexit 1\n");
                settings
                    .providers
                    .paths
                    .insert(provider.id.into(), stub.display().to_string());
            }
        }
        executable(&bin.join("pi"), "#!/bin/sh\nexit 1\n");
        executable(&bin.join("gh"), "#!/bin/sh\nexit 1\n");
        match selection {
            "override" => {
                settings
                    .providers
                    .paths
                    .insert("codex".into(), adapter.display().to_string());
            }
            "discovered" => symlink(&adapter, bin.join("codex-acp")).unwrap(),
            "managed" => {}
            _ => panic!("unknown fixture selection"),
        }
        let mut config_text = String::from("[providers.paths]\n");
        for (key, value) in &settings.providers.paths {
            writeln!(config_text, "{} = {}", json!(key), json!(value)).unwrap();
        }
        fs::write(root.path().join("config.toml"), config_text).unwrap();
        fs::create_dir(root.path().join("user")).unwrap();
        fs::write(
            root.path().join("user/auth.json"),
            r#"{"tokens":{"access_token":"credential-canary","account_id":"account-canary"}}"#,
        )
        .unwrap();
        fs::write(
            root.path().join("user/config.toml"),
            "[mcp_servers.bad]\ncommand = 'must-not-run'\n",
        )
        .unwrap();
        fs::write(
            root.path().join("user/models_cache.json"),
            "unchanged-cache",
        )
        .unwrap();
        let mut config = config.clone();
        config["installed"] = json!(true);
        fs::write(root.path().join("fixture.json"), config.to_string()).unwrap();
        fs::write(root.path().join("events.jsonl"), "").unwrap();
        // Doctor now inspects only existing databases; fixture setup owns schema creation.
        fs::create_dir(root.path().join("data")).unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let store = intent_store::Store::open(&root.path().join("data/intentd.db"))
                    .await
                    .unwrap();
                store.close().await;
            });
        Self {
            root,
            adapter,
            runtime: bin.join("codex"),
            selection,
        }
    }

    fn command(&self, program: &Path) -> Command {
        let mut command = Command::new(program);
        command
            .env_clear()
            .env("PATH", self.root.path().join("bin"))
            .env("HOME", self.root.path())
            .env("SHELL", "/nonexistent-doctor-fixture-shell")
            .env("CODEX_HOME", self.root.path().join("user"))
            .env("OPENAI_API_KEY", "sk-fixture-key")
            .env("INTENTD_CONFIG", self.root.path().join("config.toml"))
            .env("INTENTD_DATA_DIR", self.root.path().join("data"))
            .env(
                "INTENTD_WORKSPACES_DIR",
                self.root.path().join("workspaces"),
            )
            .env(
                "INTENTD_SECRETS_FILE",
                self.root.path().join("secrets.json"),
            )
            .env("INTENTD_TCP_PORT", "0")
            .env("NODE_DISABLE_COMPILE_CACHE", "1")
            .env("TMPDIR", self.root.path())
            .current_dir(self.root.path());
        command
    }

    fn run_command(&self, mut command: Command) -> (bool, String) {
        let stdout_path = self.root.path().join("stdout.log");
        let stderr_path = self.root.path().join("stderr.log");
        command
            .stdin(Stdio::null())
            .stdout(fs::File::create(&stdout_path).unwrap())
            .stderr(fs::File::create(&stderr_path).unwrap());
        let mut child = GuardedChild::spawn(&mut command).unwrap();
        let status = child
            .wait_with_timeout(common::test_timeout(Duration::from_secs(150)))
            .unwrap()
            .expect("doctor command exceeded its functional-test deadline");
        let stdout = fs::read_to_string(stdout_path).unwrap();
        let stderr = fs::read_to_string(stderr_path).unwrap();
        for canary in CANARIES {
            assert!(
                !stdout.contains(canary),
                "stdout leaked a private fixture value"
            );
            assert!(
                !stderr.contains(canary),
                "stderr leaked a private fixture value"
            );
        }
        assert!(!stdout.contains('\u{1b}'));
        assert!(!stderr.contains('\u{1b}'));
        (status.success(), stdout)
    }

    #[track_caller]
    fn doctor_command(&self, live: bool) -> Command {
        // Check production discovery before any adapter could execute. If a host
        // install outranks a fixture, fail rather than touching that installation.
        let mut preflight = self.command(&std::env::current_exe().unwrap());
        preflight
            .args([
                "--exact",
                &common::exact_test_name(module_path!(), "fixture_launch_is_selected"),
                "--nocapture",
            ])
            .env(SELECTION, self.selection);
        assert!(
            self.run_command(preflight).0,
            "fixture selection preflight failed"
        );
        let mut command = self.command(Path::new(env!("CARGO_BIN_EXE_intentd")));
        command.arg("doctor");
        if live {
            command.arg("--codex-models");
        }
        command
    }

    #[track_caller]
    fn run(&self, live: bool) -> String {
        let (success, stdout) = self.run_command(self.doctor_command(live));
        assert!(
            success,
            "provider diagnostics must remain advisory: {stdout}"
        );
        self.assert_clean();
        println!("{stdout}");
        stdout
    }

    fn events(&self) -> Vec<Value> {
        fs::read_to_string(self.root.path().join("events.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    #[track_caller]
    fn assert_version_only(&self) {
        let events = self.events();
        assert!(!events.is_empty(), "installed CLI version must be measured");
        assert!(
            events
                .iter()
                .all(|event| event["role"] == "raw" && event["version"] == true),
            "ordinary diagnostics must not launch npm, adapters, or catalogs: {events:?}"
        );
    }

    fn assert_clean(&self) {
        assert!(!self.root.path().join("bundled-runtime-ran").exists());
        assert!(!self.root.path().join("mcp-launched").exists());
        assert!(!self.root.path().join("opaque-adapter-ran").exists());
        assert!(!self.root.path().join("node-ran").exists());
        assert!(fs::read_dir(self.root.path()).unwrap().all(|entry| !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("intentd-codex-")));
        for event in self.events() {
            assert!(event.get("isolationFailure").is_none());
            assert!(event.get("unexpectedMethod").is_none());
            if let Some(home) = event.get("home").and_then(Value::as_str) {
                assert!(!Path::new(home).exists(), "probe home must be removed");
            }
            if let Some(method) = event.get("method").and_then(Value::as_str) {
                assert!([
                    "initialize",
                    "session/new",
                    "initialized",
                    "account/read",
                    "model/list"
                ]
                .contains(&method));
            }
        }
        assert_eq!(
            fs::read_to_string(self.root.path().join("user/models_cache.json")).unwrap(),
            "unchanged-cache"
        );
        assert!(
            fs::read_to_string(self.root.path().join("user/config.toml"))
                .unwrap()
                .contains("mcp_servers")
        );
    }
}

#[test]
fn fixture_launch_is_selected() {
    let Ok(expected) = std::env::var(SELECTION) else {
        return;
    };
    let config = PathBuf::from(std::env::var_os("INTENTD_CONFIG").unwrap());
    let settings = SettingsFile::load_or_init(&config).unwrap();
    let launch = CodexLaunch::discover(&settings);
    // macOS temporary roots can be aliases such as /var -> /private/var.
    // Compare file identity after resolution, while still requiring the exact
    // fixture executable before doctor can run any provider check.
    let root = intent_core::canonicalize(config.parent().unwrap()).unwrap();
    match (expected.as_str(), launch.selection()) {
        ("managed" | "override" | "discovered", ProviderLaunch::Managed { npx, .. }) => {
            assert_eq!(
                intent_core::canonicalize(npx).unwrap(),
                root.join("bin/npx")
            );
        }
        _ => panic!("host provider resolution escaped the doctor fixture"),
    }
}

#[test]
fn default_managed_reports_configuration_without_materializing_or_querying() {
    let fixture = Fixture::new("managed", &json!({}));
    let stdout = fixture.run(false);
    assert!(stdout.contains("selected adapter: managed npm package"));
    assert!(stdout.contains(intent_providers::config::CODEX_ACP_NPX_PACKAGE));
    assert!(stdout.contains("configured managed package (not a measured version)"));
    assert!(stdout.contains("no package was installed"));
    if cfg!(target_os = "macos") {
        assert!(stdout.contains("adapter version and fresh catalog probes are unsupported"));
    } else {
        assert!(stdout.contains("--codex-models"));
    }
    fixture.assert_version_only();
}

fn ordinary_warning_fixture() -> Fixture {
    let fixture = Fixture::new("managed", &json!({}));
    let config_path = fixture.root.path().join("config.toml");
    let config = fs::read_to_string(&config_path).unwrap();
    // A relative override deterministically emits an ordinary tracing warning;
    // discovery falls back to the fixture's stub, without a slow SQL query.
    let config = config.replace(
        &json!(fixture.root.path().join("bin/grok")).to_string(),
        "\"relative-grok-warning-fixture\"",
    );
    fs::write(config_path, config).unwrap();
    fixture
}

#[track_caller]
fn assert_ordinary_warning(stderr: &str) {
    assert!(stderr.contains("WARN"));
    assert!(stderr.contains("must be absolute and executable"));
    assert!(stderr.contains("relative-grok-warning-fixture"));
}

#[test]
fn redirected_stderr_keeps_ordinary_warnings_plain() {
    let fixture = ordinary_warning_fixture();
    let stdout = fixture.run(false);
    assert!(stdout.contains("[ok] sqlite openable:"));
    assert!(stdout.contains("no package was installed"));
    let stderr = fs::read_to_string(fixture.root.path().join("stderr.log")).unwrap();
    assert_ordinary_warning(&stderr);
    fixture.assert_version_only();
}

fn run_with_terminal_stderr(fixture: &Fixture, no_color: Option<&str>) -> (String, String) {
    use std::io::{self, Read};
    use std::os::fd::FromRawFd;
    use std::time::Instant;

    use nix::fcntl::{fcntl, FcntlArg, FdFlag, OFlag};

    let (mut master_fd, mut slave_fd) = (-1, -1);
    // SAFETY: openpty writes two owned descriptors into valid pointers. Null
    // optional arguments request the default terminal settings and size.
    let result = unsafe {
        libc::openpty(
            &raw mut master_fd,
            &raw mut slave_fd,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    assert_eq!(result, 0, "openpty: {}", io::Error::last_os_error());
    // SAFETY: openpty succeeded, and each descriptor is transferred once.
    let (mut master, slave) = unsafe {
        (
            fs::File::from_raw_fd(master_fd),
            fs::File::from_raw_fd(slave_fd),
        )
    };
    // Only the child's stderr should inherit a PTY descriptor, even if another
    // test spawns a process concurrently in this test binary.
    fcntl(&master, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC)).unwrap();
    fcntl(&slave, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC)).unwrap();
    fcntl(&master, FcntlArg::F_SETFL(OFlag::O_NONBLOCK)).unwrap();
    let stdout_path = fixture.root.path().join("terminal-stdout.log");
    let mut command = fixture.doctor_command(false);
    command
        .stdin(Stdio::null())
        .stdout(fs::File::create(&stdout_path).unwrap())
        .stderr(slave)
        .env("TERM", "xterm-256color");
    if let Some(value) = no_color {
        command.env("NO_COLOR", value);
    }
    let mut child = GuardedChild::spawn(&mut command).unwrap();
    drop(command);
    let deadline = Instant::now() + common::test_timeout(Duration::from_secs(150));
    let mut stderr = Vec::new();
    let mut exited = false;
    loop {
        match master.read_to_end(&mut stderr) {
            Ok(_) => {}
            // Linux reports EIO after the last slave closes; macOS returns EOF.
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock || e.raw_os_error() == Some(libc::EIO) => {
            }
            Err(e) => panic!("read terminal stderr: {e}"),
        }
        if exited {
            break;
        }
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "doctor failed: {status}");
            // Drain once more after exit to capture the final writes.
            exited = true;
            continue;
        }
        assert!(Instant::now() < deadline, "doctor exceeded its deadline");
        // timing-guard: poll interval
        std::thread::sleep(Duration::from_millis(20));
    }
    (
        fs::read_to_string(stdout_path).unwrap(),
        String::from_utf8(stderr).unwrap(),
    )
}

#[test]
fn terminal_stderr_honors_no_color_and_file_logs_stay_plain() {
    for (no_color, expect_ansi) in [
        (None, true),
        (Some(""), true),
        (Some("1"), false),
        (Some("0"), false),
    ] {
        let fixture = ordinary_warning_fixture();
        let (stdout, stderr) = run_with_terminal_stderr(&fixture, no_color);
        assert_ordinary_warning(&stderr);
        assert_eq!(
            stderr.contains('\u{1b}'),
            expect_ansi,
            "NO_COLOR={no_color:?}"
        );
        assert!(stdout.contains("[ok] sqlite openable:"));
        assert!(stdout.contains("no package was installed"));
        assert!(!stdout.contains('\u{1b}'));
        for canary in CANARIES {
            assert!(
                !stdout.contains(canary),
                "stdout leaked a private fixture value"
            );
            assert!(
                !stderr.contains(canary),
                "stderr leaked a private fixture value"
            );
        }
        let file_logs: String = fs::read_dir(fixture.root.path().join("data"))
            .unwrap()
            .map(Result::unwrap)
            .filter(|entry| {
                entry.file_name().to_string_lossy().starts_with("intentd.")
                    && entry.path().extension().is_some_and(|ext| ext == "log")
            })
            .map(|entry| fs::read_to_string(entry.path()).unwrap())
            .collect();
        assert_ordinary_warning(&file_logs);
        assert!(!file_logs.contains('\u{1b}'));
        fixture.assert_clean();
        fixture.assert_version_only();
    }
}

#[test]
fn default_ignores_configured_adapter_without_measuring_its_dependency() {
    let fixture = Fixture::new("override", &json!({}));
    let stdout = fixture.run(false);
    assert!(stdout.contains("selected adapter: managed npm package"));
    assert!(stdout.contains("runtime source: installed CLI on the execution host (CODEX_PATH)"));
    assert!(stdout.contains("no package was installed"));
    assert!(!stdout.contains("[ok] measured adapter"));
    assert!(stdout.contains("measured runtime version: 0.333.4"));
    assert!(!stdout.contains("99.99.99"));
    fixture.assert_version_only();
}

#[test]
fn default_ignores_path_adapter_without_materializing_or_querying() {
    let fixture = Fixture::new("discovered", &json!({}));
    assert!(fixture
        .run(false)
        .contains("selected adapter: managed npm package"));
    fixture.assert_version_only();
}

#[cfg(target_os = "linux")]
#[test]
fn live_ignores_runtime_override_and_uses_the_installed_cli() {
    let fixture = Fixture::new("override", &json!({}));
    let selected = fixture.root.path().join("override/bin/codex.js");
    executable(
        &selected,
        // cli-fixture-version: allow — doctor must not report the unselected runtime version
        "#!/usr/bin/env node\nconsole.log('codex-cli 0.444.5');\n",
    );
    fs::write(
        fixture.root.path().join("override/package.json"),
        r#"{"name":"@openai/codex","version":"0.444.5","bin":{"codex":"bin/codex.js"}}"#,
    )
    .unwrap();
    let mut command = fixture.doctor_command(true);
    command.env("CODEX_PATH", &selected);
    command.env("CODEX_CONFIG", "credential-canary");
    let (success, stdout) = fixture.run_command(command);
    assert!(success);
    assert!(stdout.contains("runtime source: installed CLI on the execution host (CODEX_PATH)"));
    assert!(!stdout.contains("0.444.5"));
    assert!(stdout.contains("measured runtime version: 0.333.5"));
    assert!(stdout.contains("ACP catalog: advertised"));
    assert!(stdout.contains("raw runtime catalog: advertised"));
    assert!(fixture
        .events()
        .iter()
        .filter(|event| event["started"] == true)
        .all(|event| event["codexPath"] == json!(fixture.runtime)));
    fixture.assert_clean();
}

#[test]
fn default_ignores_opaque_local_adapter_without_execution() {
    let fixture = Fixture::new("override", &json!({}));
    let marker = fixture.root.path().join("opaque-adapter-ran");
    executable(
        &fixture.adapter,
        &format!(
            "#!/bin/sh\nprintf invoked > '{}'\nexit 93\n",
            marker.to_str().unwrap().replace('\'', "'\\''")
        ),
    );
    let stdout = fixture.run(false);
    assert!(stdout.contains("selected adapter: managed npm package"));
    assert!(stdout.contains("no package was installed"));
    fixture.assert_version_only();
}

#[cfg(target_os = "linux")]
#[test]
fn live_managed_uses_resolved_package_and_reports_original_catalog_fields() {
    let fixture = Fixture::new("managed", &json!({}));
    let mut command = fixture.doctor_command(true);
    command.env("CODEX_PATH", fixture.root.path().join("bin/codex"));
    command.env("CODEX_CONFIG", "credential-canary");
    let (success, stdout) = fixture.run_command(command);
    assert!(success);
    fixture.assert_clean();
    assert!(stdout.contains("measured runtime version: 0.333.5"));
    assert!(stdout.contains("ACP catalog: advertised"));
    assert!(stdout.contains("raw runtime catalog: advertised"));
    assert!(stdout.contains("fixture-model-high"));
    assert!(stdout.contains("model alias: fixture-alias"));
    assert!(stdout.contains("hidden: true"));
    assert!(stdout.contains("may be synthesized by the adapter"));
    assert!(stdout.contains("not an entitlement check"));
    assert!(stdout.contains("fixture-model: ID observed in both catalogs"));
    assert!(stdout.contains("fixture-model-high: ID observed only in ACP"));
    assert!(stdout.contains("hidden-model: ID observed only in the selected runtime catalog"));
    assert!(fixture.events().iter().any(|event| event["role"] == "npx"));
    println!("{stdout}");
}

#[cfg(target_os = "linux")]
#[test]
fn missing_installed_runtime_rejects_both_catalogs_without_bundled_fallback() {
    let fixture = Fixture::new("override", &json!({}));
    fs::remove_file(&fixture.runtime).unwrap();
    let stdout = fixture.run(true);
    assert_eq!(
        stdout
            .matches("catalog: unavailable (selected adapter's runtime could not be verified)")
            .count(),
        2
    );
    assert!(!stdout.contains("catalog: advertised"));
    assert!(
        fixture.events().is_empty(),
        "no version, npm, or catalog launch without canonical CLI"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn raw_error_preserves_acp_observations_and_withholds_child_errors() {
    let fixture = Fixture::new("override", &json!({"raw":"rpcError"}));
    let stdout = fixture.run(true);
    assert!(stdout.contains("ACP catalog: advertised"));
    assert!(stdout
        .contains("raw runtime catalog: unavailable (provider rejected the diagnostic request)"));
    assert!(stdout.contains("comparison unavailable"));
}

#[cfg(target_os = "linux")]
#[test]
fn acp_error_preserves_raw_observations() {
    let fixture = Fixture::new("override", &json!({"acp":"unsupported"}));
    let stdout = fixture.run(true);
    assert!(stdout.contains(
        "ACP catalog: unavailable (provider does not support this diagnostic conversation)"
    ));
    assert!(stdout.contains("raw runtime catalog: advertised"));
}

#[cfg(target_os = "linux")]
#[test]
fn unavailable_authentication_is_separate_from_an_empty_catalog() {
    let fixture = Fixture::new("override", &json!({"acp":"auth","raw":"auth"}));
    let stdout = fixture.run(true);
    assert_eq!(
        stdout
            .matches("authentication is unavailable for this probe")
            .count(),
        2
    );
    assert!(!stdout.contains("catalog: advertised"));
}

#[cfg(target_os = "linux")]
#[test]
fn unreadable_authentication_does_not_start_live_probes() {
    let fixture = Fixture::new("managed", &json!({}));
    fs::write(
        fixture.root.path().join("user/auth.json"),
        "credential-canary",
    )
    .unwrap();
    let stdout = fixture.run(true);
    assert_eq!(
        stdout
            .matches("authentication is unavailable for this probe")
            .count(),
        2
    );
    fixture.assert_version_only();
}

#[cfg(target_os = "linux")]
#[test]
fn advertised_empty_catalogs_are_observations_not_account_restrictions() {
    let fixture = Fixture::new(
        "override",
        &json!({
            "session":{"sessionId":"session-canary","models":{"availableModels":[]}},
            "pages":[{"data":[],"nextCursor":null}]
        }),
    );
    let stdout = fixture.run(true);
    assert_eq!(
        stdout.matches("catalog: advertised, 0 model rows").count(),
        2
    );
    assert!(stdout.contains("Absence does not establish an account restriction"));
    assert!(!stdout.contains("authentication is unavailable"));
}

#[cfg(target_os = "linux")]
#[test]
fn missing_acp_advertisement_cannot_claim_raw_only_membership() {
    let fixture = Fixture::new(
        "override",
        &json!({"session":{"sessionId":"session-canary"}}),
    );
    let stdout = fixture.run(true);
    assert!(stdout.contains("ACP catalog: not advertised"));
    assert!(stdout.contains("comparison unavailable"));
    assert!(!stdout.contains("ID observed only in the selected runtime catalog"));
}

#[cfg(target_os = "linux")]
#[test]
fn sensitive_ids_and_metadata_are_withheld_from_both_output_streams() {
    let fixture = Fixture::new(
        "override",
        &json!({
            "session":{"sessionId":"session-canary","models":{"availableModels":[
                {"modelId":"credential-canary"},{"modelId":"user@example.invalid"},
                {"modelId":"fixture-model","name":"account-canary"}]}},
            "pages":[{"data":[{"id":"account-canary"},{"id":"fixture-model","model":"sk-fixture-key"}],"nextCursor":null}]
        }),
    );
    let stdout = fixture.run(true);
    assert!(stdout.contains("withheld model IDs"));
    assert!(stdout.contains("comparison unavailable"));
}

#[cfg(target_os = "linux")]
#[test]
fn materialized_adapter_invalid_version_is_a_safe_unknown() {
    let fixture = Fixture::new("override", &json!({"versionAcp":"invalid"}));
    let stdout = fixture.run(true);
    assert!(stdout.contains("adapter version: unknown (local output was not a recognized version)"));
    assert!(stdout.contains("measured runtime version: 0.333.5"));
    assert!(fixture
        .events()
        .iter()
        .any(|event| event["version"] == true));
    assert!(stdout.contains("ACP catalog: advertised"));
    assert!(stdout.contains("raw runtime catalog: advertised"));
}

#[cfg(target_os = "linux")]
#[test]
fn installed_version_timeout_prevents_both_catalog_launches() {
    let fixture = Fixture::new("managed", &json!({"versionRaw":"timeout"}));
    let stdout = fixture.run(true);
    assert!(stdout.contains("runtime version: unknown (local package inspection failed)"));
    assert_eq!(
        stdout
            .matches("catalog: unavailable (selected adapter's runtime could not be verified)")
            .count(),
        2
    );
    fixture.assert_version_only();
}

#[cfg(target_os = "linux")]
#[test]
fn live_catalog_deadline_is_advisory_and_preserves_the_other_catalog() {
    let fixture = Fixture::new("override", &json!({"raw":"timeout"}));
    let stdout = fixture.run(true);
    assert!(stdout.contains("ACP catalog: advertised"));
    assert!(
        stdout.contains("raw runtime catalog: unavailable (catalog probe exceeded its deadline)")
    );
}

#[test]
fn daemon_health_failure_still_fails_with_catalog_diagnostics_enabled() {
    let fixture = Fixture::new("managed", &json!({}));
    // Reserve the exact wildcard endpoint that doctor's health check probes.
    let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    assert_eq!(
        std::net::TcpListener::bind(address)
            .expect_err("the fixture must make doctor's endpoint unbindable")
            .kind(),
        std::io::ErrorKind::AddrInUse
    );
    let mut command = fixture.doctor_command(true);
    command.env("INTENTD_TCP_PORT", address.port().to_string());
    let (success, stdout) = fixture.run_command(command);
    assert!(
        !success,
        "daemon health failure must remain fatal: {stdout}"
    );
    assert!(stdout.contains(&format!("[FAIL] WSS port {} not bindable", address.port())));
    assert!(stdout.contains("codex effective runtime:"));
    assert!(stdout.contains("ACP catalog:"));
    assert!(stdout.contains("raw runtime catalog:"));
    fixture.assert_clean();
}

#[test]
fn doctor_help_discloses_opt_in_and_its_limits() {
    let output = Command::new(env!("CARGO_BIN_EXE_intentd"))
        .args(["doctor", "--help"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    for expected in [
        "--codex-models",
        "download",
        "30",
        "authentication",
        "prompts",
        "advisory",
        "macOS",
        "metadata",
        "unsupported",
    ] {
        assert!(stdout.contains(expected), "missing help text: {expected}");
    }
}

#[cfg(target_os = "macos")]
#[test]
fn macos_ignored_local_adapters_never_execute_or_supply_metadata() {
    for selection in ["override", "discovered"] {
        let fixture = Fixture::new(selection, &json!({}));
        let stdout = fixture.run(false);
        assert!(stdout.contains("selected adapter: managed npm package"));
        assert!(!stdout.contains("adapter package version"));
        assert!(stdout.contains("adapter version and fresh catalog probes are unsupported"));
        assert!(stdout.contains("runtime source: installed CLI on the execution host (CODEX_PATH)"));
        assert!(!stdout.contains("[ok] measured adapter"));
        assert!(stdout.contains("measured runtime version: 0.333.4"));
        assert!(!stdout.contains("99.99.99"));
        fixture.assert_version_only();
    }
}

#[cfg(target_os = "macos")]
#[test]
fn macos_catalog_rejection_precedes_npm_authentication_and_probe_state() {
    for selection in ["managed", "override"] {
        let fixture = Fixture::new(selection, &json!({}));
        // A FIFO is invalid auth material. Capability rejection must take
        // precedence over authentication failure without provider/home setup.
        let auth = fixture.root.path().join("user/auth.json");
        fs::remove_file(&auth).unwrap();
        nix::unistd::mkfifo(
            &auth,
            nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
        )
        .unwrap();
        let mut command = fixture.doctor_command(true);
        command.env("CODEX_PATH", &fixture.runtime);
        let (success, stdout) = fixture.run_command(command);
        assert!(success);
        assert_eq!(
            stdout
                .matches("catalog: unavailable (process probes are unsupported on macOS")
                .count(),
            2
        );
        assert!(stdout.contains("Catalog comparison is inconclusive."));
        assert!(!stdout.contains("catalog: advertised"));
        assert!(!stdout.contains("authentication is unavailable"));
        assert!(!stdout.contains("fresh catalogs: checking"));
        // Unsupported catalogs reject before reading auth or setting up probes.
        // Ordinary installed-runtime version measurement remains available.
        fixture.assert_version_only();
        fixture.assert_clean();
        println!("{stdout}");
    }
}

#[cfg(target_os = "macos")]
#[test]
fn macos_ignored_adapter_metadata_is_not_reported_as_a_version_or_error_payload() {
    let fixture = Fixture::new("override", &json!({}));
    fs::write(fixture.adapter.parent().unwrap().parent().unwrap().join("package.json"),
        json!({"name":"@agentclientprotocol/codex-acp", "version":"credential-canary", "bin":{"codex-acp":"dist/index.js"}}).to_string()).unwrap();
    let stdout = fixture.run(false);
    assert!(!stdout.contains("adapter package version"));
    assert!(!stdout.contains("[ok] measured adapter"));
    assert!(stdout.contains("measured runtime version: 0.333.4"));
    assert!(stdout.contains("adapter version and fresh catalog probes are unsupported"));
    fixture.assert_version_only();
}
