//! The tailcat tunnel sidecar must not outlive a daemon killed with SIGKILL
//! (intent-hq/intent#11804): the sitter force-kills a daemon that is slow to
//! stop, and each such kill used to leave one more `tailcat serve` holding the
//! same tunnel key.

#![cfg(target_os = "linux")]

use crate::common;

use intentd_test_support::{is_running, test_timeout, GuardedChild};
use nix::sys::signal::Signal;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

/// A fake tailcat whose `serve` stays a shell (so its command line keeps
/// `serve --key=...`) and writes its pid next to itself.
fn write_fake_tailcat(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join("fake-tailcat.sh");
    let script = r#"#!/bin/sh
key=""
for arg in "$@"; do
  case "$arg" in
    --key=*) key="${arg#--key=}" ;;
  esac
done
case "$1" in
  genkey)
    printf 'key-%s' $$ > "$key"
    ;;
  serve)
    d=$(dirname "$0")
    printf '%s' $$ > "$d/tailcat-serve.pid.tmp" && mv "$d/tailcat-serve.pid.tmp" "$d/tailcat-serve.pid"
    printf '{"listenAddr":"tc-%s"}\n' "$(cat "$key")"
    # // timing-guard: stands in for a tailcat that never exits by itself
    while :; do sleep 0.1 </dev/null >/dev/null 2>&1; done
    ;;
esac
"#;
    std::fs::write(&path, script).expect("write fake tailcat");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
        .expect("chmod fake tailcat");
    path
}

fn spawn_tunneled_daemon(data_dir: &Path) -> GuardedChild {
    let config = data_dir.join("config.toml");
    let mut text = std::fs::read_to_string(&config).unwrap_or_default();
    text.push_str("[server.tunnel]\nenabled = true\n");
    std::fs::write(&config, text).expect("seed config.toml with server.tunnel.enabled");
    let tailcat_bin = write_fake_tailcat(data_dir);
    let log = std::fs::File::create(data_dir.join("daemon.log")).expect("create daemon log");
    let workspaces_dir = data_dir.join("workspaces");
    std::fs::create_dir_all(&workspaces_dir).expect("mkdir hermetic workspaces dir");
    common::enable_ws_api(data_dir);
    let mut cmd = common::hermetic_serve_command(data_dir);
    cmd.env("INTENTD_DATA_DIR", data_dir)
        .env("INTENTD_WORKSPACES_DIR", &workspaces_dir)
        .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
        .env("INTENTD_TAILCAT_BIN", &tailcat_bin)
        .env_remove("INTENTD_AUTH_TOKEN")
        .stdout(Stdio::null())
        .stderr(Stdio::from(log));
    GuardedChild::spawn(&mut cmd).expect("spawn intentd serve with the tunnel on")
}

/// Wait until `check` holds, up to `budget`; returns whether it did.
fn wait_until(budget: Duration, mut check: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + budget;
    loop {
        if check() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50)); // timing-guard: polls a process table nothing signals
    }
}

#[test]
fn tailcat_exits_when_the_daemon_is_sigkilled() {
    let dir = common::test_tempdir("tunnel-orphan");
    let data_dir = dir.path().to_path_buf();
    let mut daemon = spawn_tunneled_daemon(&data_dir);

    let pid_file = data_dir.join("tailcat-serve.pid");
    let mut tailcat_pid = None;
    let started = wait_until(common::daemon_startup_timeout(), || {
        tailcat_pid = std::fs::read_to_string(&pid_file)
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok());
        tailcat_pid.is_some_and(is_running)
    });
    let log = || std::fs::read_to_string(data_dir.join("daemon.log")).unwrap_or_default();
    assert!(
        started,
        "tailcat serve never started; daemon log:\n{}",
        log()
    );
    let tailcat_pid = tailcat_pid.expect("tailcat pid");

    daemon.signal(Signal::SIGKILL).expect("SIGKILL the daemon");
    daemon
        .wait_with_timeout(test_timeout(Duration::from_secs(10)))
        .expect("reap the daemon")
        .expect("the SIGKILLed daemon exits");

    let gone = wait_until(test_timeout(Duration::from_secs(10)), || {
        !is_running(tailcat_pid)
    });
    if !gone {
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(tailcat_pid.cast_signed()),
            Signal::SIGKILL,
        );
    }
    assert!(
        gone,
        "tailcat serve (pid {tailcat_pid}) outlived its SIGKILLed daemon"
    );
}
