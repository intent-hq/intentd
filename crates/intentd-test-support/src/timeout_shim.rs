//! A GNU `timeout` stand-in for hosts without coreutils (stock macOS).
//!
//! Cloud clients wrap sandbox commands in `timeout --foreground -k <grace>
//! <secs> <cmd>...`; real sandboxes are Linux, but the e2e fakes run those
//! commands on the test host. [`install_timeout_shim`] puts this shim first
//! on a fake sandbox's PATH where the host has no `timeout`.

use std::path::Path;

/// The subset the cloud clients use: `[--foreground] [-k GRACE] SECS CMD...`.
/// Exits with the command's status, 124 when the timeout's TERM ended it,
/// 137 when the grace KILL did, and 126/127 when the command cannot run.
/// The command stays in the caller's process group, as with `--foreground`.
pub const TIMEOUT_SHIM: &str = r#"#!/usr/bin/env perl
use strict;
use warnings;
use POSIX ();
my $grace;
while (@ARGV) {
    if ($ARGV[0] eq '--foreground') { shift @ARGV }
    elsif ($ARGV[0] eq '-k') { shift @ARGV; $grace = shift @ARGV }
    else { last }
}
my $secs = shift @ARGV;
die "timeout: missing operand\n" unless defined $secs && @ARGV;
my $pid = fork;
die "timeout: fork: $!\n" unless defined $pid;
if ($pid == 0) {
    exec { $ARGV[0] } @ARGV;
    exit($!{ENOENT} ? 127 : 126);
}
my $fired = 0;
$SIG{ALRM} = sub {
    if ($fired++) { kill 'KILL', $pid }
    else { kill 'TERM', $pid; alarm $grace if defined $grace }
};
$SIG{$_} = sub { kill $_[0], $pid } for qw(TERM INT HUP);
alarm $secs;
while (waitpid($pid, 0) != $pid) { die "timeout: wait: $!\n" unless $!{EINTR} }
my $status = $?;
alarm 0;
exit 137 if $fired > 1;
exit 124 if $fired;
exit(POSIX::WIFEXITED($status) ? POSIX::WEXITSTATUS($status) : 128 + POSIX::WTERMSIG($status));
"#;

/// Write [`TIMEOUT_SHIM`] as an executable `dir/timeout`.
///
/// # Panics
///
/// When the shim cannot be written or made executable.
pub fn write_timeout_shim(dir: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let shim = dir.join("timeout");
    std::fs::write(&shim, TIMEOUT_SHIM).unwrap();
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// [`write_timeout_shim`] on macOS, which ships no `timeout`; a no-op where
/// the host's own GNU `timeout` should run.
///
/// # Panics
///
/// When the shim cannot be written or made executable.
pub fn install_timeout_shim(dir: &Path) {
    if cfg!(target_os = "macos") {
        write_timeout_shim(dir);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    fn run(dir: &Path, args: &[&str]) -> (Option<i32>, String) {
        let out = Command::new(dir.join("timeout"))
            .args(args)
            .output()
            .unwrap();
        (
            out.status.code(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
        )
    }

    fn shim() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        write_timeout_shim(dir.path());
        dir
    }

    #[test]
    fn passes_args_output_and_status_through() {
        let dir = shim();
        let (code, out) = run(
            dir.path(),
            &[
                "--foreground",
                "-k",
                "5",
                "30",
                "sh",
                "-c",
                "printf '%s|' \"$@\"; exit 3",
                "sh",
                "a b",
                "c",
            ],
        );
        assert_eq!(code, Some(3));
        assert_eq!(out, "a b|c|");
    }

    #[test]
    fn a_missing_command_exits_127() {
        let dir = shim();
        let (code, _) = run(dir.path(), &["5", "/nonexistent/intent-timeout-shim"]);
        assert_eq!(code, Some(127));
    }

    #[test]
    fn an_expired_command_is_terminated_with_124() {
        let dir = shim();
        let (code, _) = run(dir.path(), &["-k", "5", "1", "sleep", "30"]);
        assert_eq!(code, Some(124));
    }

    #[test]
    fn a_command_ignoring_term_is_killed_after_the_grace() {
        let dir = shim();
        let (code, _) = run(
            dir.path(),
            &["-k", "1", "1", "sh", "-c", "trap '' TERM; exec sleep 30"],
        );
        assert_eq!(code, Some(137));
    }

    #[test]
    fn foreground_keeps_the_command_in_the_callers_process_group() {
        let dir = shim();
        let (code, out) = run(
            dir.path(),
            &[
                "--foreground",
                "5",
                "sh",
                "-c",
                "ps -o pgid= -p $$ -p $PPID",
            ],
        );
        assert_eq!(code, Some(0));
        let groups: Vec<&str> = out.split_whitespace().collect();
        assert_eq!(groups.len(), 2, "{out}");
        assert_eq!(groups[0], groups[1], "{out}");
    }
}
