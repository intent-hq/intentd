//! End-to-end tests for `intentd uninstall` on the compiled `intentd-sitter`
//! binary (copied into a tempdir so real binary self-removal is exercised
//! safely without touching the Cargo target output).

#![cfg(target_os = "linux")]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

fn write_executable(path: &Path, body: &str) {
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

struct Fixture {
    dir: tempfile::TempDir,
    home: PathBuf,
    data_dir: PathBuf,
    workspaces_dir: PathBuf,
    runner_dir: PathBuf,
    bin_path: PathBuf,
    unit_path: PathBuf,
    stubs_dir: PathBuf,
    systemctl_log: PathBuf,
}

impl Fixture {
    fn new(config_toml: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let home = root.join("home");
        let data_dir = root.join("data");
        let workspaces_dir = home.join("intent").join("workspaces");
        let runner_dir = home.join(".intentd").join("w");
        let bin_dir = root.join("bin");
        let unit_dir = home.join(".config").join("systemd").join("user");
        let stubs_dir = root.join("stubs");
        for d in [
            &home,
            &data_dir,
            &workspaces_dir,
            &runner_dir,
            &bin_dir,
            &unit_dir,
            &stubs_dir,
        ] {
            fs::create_dir_all(d).unwrap();
        }
        fs::write(data_dir.join("intentd.db"), "db-contents").unwrap();
        if let Some(toml) = config_toml {
            fs::write(data_dir.join("config.toml"), toml).unwrap();
        }
        fs::write(workspaces_dir.join("my-repo.txt"), "keep-me").unwrap();
        fs::write(runner_dir.join("checkout.txt"), "keep-runner").unwrap();

        let unit_path = unit_dir.join("intentd-uninstall-test.service");
        fs::write(&unit_path, "[Unit]\nDescription=Test\n").unwrap();

        let systemctl_log = root.join("systemctl.log");
        write_executable(
            &stubs_dir.join("systemctl"),
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
                systemctl_log.display()
            ),
        );

        // Copy the real sitter binary so self-deletion is tested end-to-end.
        let bin_path = bin_dir.join("intentd");
        fs::copy(env!("CARGO_BIN_EXE_intentd-sitter"), &bin_path).unwrap();
        fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o755)).unwrap();

        Self {
            dir,
            home,
            data_dir,
            workspaces_dir,
            runner_dir,
            bin_path,
            unit_path,
            stubs_dir,
            systemctl_log,
        }
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let path = format!(
            "{}:{}",
            self.stubs_dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let mut cmd = Command::new(&self.bin_path);
        cmd.args(args)
            .env_clear()
            .env("PATH", path)
            .env("HOME", &self.home)
            .env("INTENTD_DATA_DIR", &self.data_dir)
            .env("INTENTD_SERVICE_NAME", "intentd-uninstall-test")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd
    }
}

#[test]
fn non_interactive_without_yes_refuses_and_changes_nothing() {
    let fx = Fixture::new(None);
    let output = fx.cmd(&["uninstall"]).output().unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--yes"), "{stderr}");
    assert!(fx.unit_path.exists());
    assert!(fx.data_dir.exists());
    assert!(fx.bin_path.exists());
    assert!(fx.workspaces_dir.join("my-repo.txt").exists());
}

#[test]
fn dry_run_previews_plan_and_workspaces_without_touching_anything() {
    let fx = Fixture::new(None);
    let output = fx.cmd(&["uninstall", "--dry-run"]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("dry run"), "{stdout}");
    assert!(
        stdout.contains(&fx.unit_path.display().to_string()),
        "{stdout}"
    );
    assert!(
        stdout.contains(&fx.data_dir.display().to_string()),
        "{stdout}"
    );
    assert!(
        stdout.contains(&fx.bin_path.display().to_string()),
        "{stdout}"
    );
    assert!(
        stdout.contains(&fx.workspaces_dir.display().to_string()),
        "{stdout}"
    );
    assert!(
        stdout.contains(&fx.runner_dir.display().to_string()),
        "{stdout}"
    );
    assert!(fx.unit_path.exists());
    assert!(fx.data_dir.exists());
    assert!(fx.bin_path.exists());
    assert!(!fx.systemctl_log.exists());
}

#[test]
fn yes_removes_service_data_and_binary_while_keeping_workspaces_and_reporting_custom_path() {
    let custom_ws_dir = tempfile::tempdir().unwrap();
    let custom_ws = custom_ws_dir.path().join("custom-workspaces");
    fs::create_dir_all(&custom_ws).unwrap();
    fs::write(custom_ws.join("repo.txt"), "precious-work").unwrap();

    let cfg = format!(
        "[workspace]\nworktreesLocation = \"{}\"\n",
        custom_ws.display()
    );
    let fx = Fixture::new(Some(&cfg));
    let output = fx.cmd(&["uninstall", "--yes"]).output().unwrap();
    assert!(output.status.success(), "{output:?}");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("intentd has been uninstalled."), "{stdout}");
    assert!(
        stdout.contains("Workspaces are kept (NOT deleted):"),
        "{stdout}"
    );
    assert!(
        stdout.contains(&custom_ws.display().to_string()),
        "must report custom workspace.worktreesLocation: {stdout}"
    );
    assert!(
        stdout.contains(&fx.runner_dir.display().to_string()),
        "must report preserved runner checkouts: {stdout}"
    );

    assert!(!fx.unit_path.exists(), "systemd unit must be removed");
    assert!(!fx.data_dir.exists(), "data dir must be removed");
    assert!(!fx.bin_path.exists(), "standalone binary must be removed");
    assert_eq!(
        fs::read_to_string(custom_ws.join("repo.txt")).unwrap(),
        "precious-work",
        "workspaces must be untouched"
    );
    assert_eq!(
        fs::read_to_string(fx.runner_dir.join("checkout.txt")).unwrap(),
        "keep-runner",
        "runner checkouts must be untouched"
    );

    let systemctl = fs::read_to_string(&fx.systemctl_log).unwrap();
    assert!(
        systemctl.contains("--user disable --now intentd-uninstall-test.service"),
        "{systemctl}"
    );
    assert!(systemctl.contains("--user daemon-reload"), "{systemctl}");
}

#[test]
fn keep_data_preserves_data_dir_and_workspaces_while_removing_service_and_binary() {
    let fx = Fixture::new(None);
    let output = fx
        .cmd(&["uninstall", "--yes", "--keep-data"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("Kept data directory (--keep-data):"),
        "{stdout}"
    );
    assert!(
        stdout.contains(&fx.workspaces_dir.display().to_string()),
        "{stdout}"
    );
    assert!(!fx.unit_path.exists());
    assert!(!fx.bin_path.exists());
    assert!(fx.data_dir.join("intentd.db").exists());
    assert!(fx.workspaces_dir.join("my-repo.txt").exists());
}

#[test]
fn homebrew_cellar_binary_is_not_deleted_directly() {
    let fx = Fixture::new(None);
    let cellar_bin = fx
        .dir
        .path()
        .join("opt/homebrew/Cellar/intentd/0.1.0/bin/intentd");
    fs::create_dir_all(cellar_bin.parent().unwrap()).unwrap();
    fs::copy(env!("CARGO_BIN_EXE_intentd-sitter"), &cellar_bin).unwrap();
    fs::set_permissions(&cellar_bin, fs::Permissions::from_mode(0o755)).unwrap();

    let path = format!(
        "{}:{}",
        fx.stubs_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let output = Command::new(&cellar_bin)
        .args(["uninstall", "--yes"])
        .env_clear()
        .env("PATH", path)
        .env("HOME", &fx.home)
        .env("INTENTD_DATA_DIR", &fx.data_dir)
        .env("INTENTD_SERVICE_NAME", "intentd-uninstall-test")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("brew uninstall intentd"), "{stdout}");
    assert!(cellar_bin.exists(), "Homebrew binary must not be unlinked");
    assert!(!fx.data_dir.exists(), "user data dir is still removed");
    assert!(fx.workspaces_dir.join("my-repo.txt").exists());
}

#[test]
fn nested_workspaces_and_runner_dirs_inside_data_dir_are_preserved() {
    let fx = Fixture::new(None);
    let nested_ws = fx.data_dir.join("nested").join("workspaces");
    let nested_runner = fx.data_dir.join("runner-work");
    let sitter_dir = fx.data_dir.join("sitter");
    fs::create_dir_all(&nested_ws).unwrap();
    fs::create_dir_all(&nested_runner).unwrap();
    fs::create_dir_all(&sitter_dir).unwrap();
    fs::write(nested_ws.join("keep.txt"), "precious-nested").unwrap();
    fs::write(nested_runner.join("runner.txt"), "keep-nested-runner").unwrap();
    fs::write(sitter_dir.join("state.json"), "{}").unwrap();
    fs::write(
        fx.data_dir.join("config.toml"),
        format!(
            "[workspace]\nworktreesLocation = \"{}\"\n[remoteAgents]\nworkDir = \"{}\"\n",
            nested_ws.display(),
            nested_runner.display(),
        ),
    )
    .unwrap();

    let output = fx.cmd(&["uninstall", "--yes"]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Cleaned data directory"), "{stdout}");
    assert!(
        stdout.contains(&nested_ws.display().to_string()),
        "{stdout}"
    );
    assert!(
        stdout.contains(&nested_runner.display().to_string()),
        "{stdout}"
    );

    // Daemon files inside data_dir are gone, while nested protected paths survive.
    assert!(!fx.data_dir.join("intentd.db").exists());
    assert!(!fx.data_dir.join("config.toml").exists());
    assert!(!sitter_dir.exists());
    assert!(!fx.unit_path.exists());
    assert!(!fx.bin_path.exists());
    assert_eq!(
        fs::read_to_string(nested_ws.join("keep.txt")).unwrap(),
        "precious-nested"
    );
    assert_eq!(
        fs::read_to_string(nested_runner.join("runner.txt")).unwrap(),
        "keep-nested-runner"
    );
}

#[test]
fn derived_worktrees_location_runner_dir_inside_data_dir_is_preserved_even_with_workspaces_env() {
    let fx = Fixture::new(None);
    let nested_wt = fx.data_dir.join("nested").join("worktrees");
    let derived_runner = nested_wt.join("w");
    fs::create_dir_all(derived_runner.join("deadbeef")).unwrap();
    fs::write(
        derived_runner.join("deadbeef").join("checkout.txt"),
        "keep-derived-runner",
    )
    .unwrap();
    fs::write(
        fx.data_dir.join("config.toml"),
        format!(
            "[workspace]\nworktreesLocation = \"{}\"\n",
            nested_wt.display()
        ),
    )
    .unwrap();

    // `INTENTD_WORKSPACES_DIR` overrides `workspaces_dir` to an external path,
    // so only `runner_work_dir` (`<worktreesLocation>/w`) protects the nested
    // runner checkouts inside `data_dir`.
    let output = fx
        .cmd(&["uninstall", "--yes"])
        .env("INTENTD_WORKSPACES_DIR", &fx.workspaces_dir)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Cleaned data directory"), "{stdout}");
    assert!(
        stdout.contains(&derived_runner.display().to_string()),
        "uninstall notice must report preserved <worktreesLocation>/w: {stdout}"
    );
    assert!(
        stdout.contains(&fx.runner_dir.display().to_string()),
        "uninstall notice must also report existing legacy ~/.intentd/w: {stdout}"
    );
    assert!(!fx.data_dir.join("intentd.db").exists());
    assert!(!fx.data_dir.join("config.toml").exists());
    assert_eq!(
        fs::read_to_string(derived_runner.join("deadbeef").join("checkout.txt")).unwrap(),
        "keep-derived-runner"
    );
    assert_eq!(
        fs::read_to_string(fx.runner_dir.join("checkout.txt")).unwrap(),
        "keep-runner"
    );
}

#[test]
fn refuses_before_any_changes_when_data_dir_overlaps_workspaces_dir() {
    let fx = Fixture::new(None);
    let output = fx
        .cmd(&["uninstall", "--yes"])
        .env("INTENTD_WORKSPACES_DIR", &fx.data_dir)
        .output()
        .unwrap();
    assert!(!output.status.success(), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("overlaps protected path"), "{stderr}");
    // Nothing was touched: service, data_dir, and binary all survive.
    assert!(fx.unit_path.exists());
    assert!(fx.data_dir.join("intentd.db").exists());
    assert!(fx.bin_path.exists());
}

#[test]
fn aborts_before_deleting_data_or_binary_when_live_daemon_cannot_be_stopped() {
    let fx = Fixture::new(None);
    let mut child = Command::new("sleep")
        .arg("60")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    fs::write(fx.data_dir.join("intentd.pid"), format!("{}\n", child.id())).unwrap();

    let output = fx.cmd(&["uninstall", "--yes"]).output().unwrap();
    let _ = child.kill();
    let _ = child.wait();

    assert!(!output.status.success(), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("still running"), "{stderr}");
    assert!(
        stderr.contains("Aborting before deleting data or binaries"),
        "{stderr}"
    );
    assert!(
        fx.data_dir.join("intentd.db").exists(),
        "live daemon data dir must not be deleted"
    );
    assert!(
        fx.bin_path.exists(),
        "binary must not be deleted when telling user to re-run intentd uninstall"
    );
}
