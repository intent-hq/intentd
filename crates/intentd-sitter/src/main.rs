//! intentd-sitter binary entry point.
//!
//! Parses the sitter-owned `--sitter-*` flags, resolves the data-dir/state
//! layout, and hands off to [`intentd_sitter::supervisor`]. For `serve`:
//! startup update check, spawn the installed daemon with all forwarded args
//! verbatim, keep it updated on the randomized 12–24h cadence, and babysit
//! crashes. One-shot subcommands run the installed daemon exactly once with
//! no updater activity. The intercepted `intentd sitter channel`,
//! `intentd start`, `intentd restart`, and `intentd update` commands are handled
//! here. Start and restart-from-stopped launch a detached supervisor.

use intentd_sitter::cli::{self, SitterArgs, SitterCommand};
use intentd_sitter::config;
use intentd_sitter::manifest;
use intentd_sitter::paths::SitterPaths;
#[cfg(unix)]
use intentd_sitter::readiness;
use intentd_sitter::supervisor::{self, SupervisorConfig, MANIFEST_BASE_URL_ENV};
use intentd_sitter::telemetry::{CheckTrigger, UpdateEndpoint};
use intentd_sitter::updater::{UpdateCheck, UpdateOutcome, Updater};

fn main() {
    std::process::exit(run());
}

fn run() -> i32 {
    let args = match SitterArgs::parse_from(
        std::env::args_os().skip(1),
        std::env::var_os(cli::CHANNEL_ENV),
    ) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("intentd-sitter: {e}");
            return 2;
        }
    };

    if args.print_version {
        println!("intentd-sitter {}", env!("CARGO_PKG_VERSION"));
        return 0;
    }

    if let Some(help) = args.help() {
        println!("{help}");
        return 0;
    }

    let paths = match SitterPaths::resolve() {
        Ok(paths) => paths,
        Err(e) => {
            eprintln!("intentd-sitter: {e}");
            return 1;
        }
    };

    // The env override pins exactly one base (no fallback, no update-check
    // endpoint) so tests and overrides stay deterministic; the default is the
    // update-check endpoint, then the ordered GitHub fallback list.
    let (base_urls, endpoint) = match std::env::var(MANIFEST_BASE_URL_ENV)
        .ok()
        .filter(|url| !url.is_empty())
    {
        Some(url) => (vec![url], None),
        None => (
            manifest::DEFAULT_MANIFEST_BASE_URLS
                .iter()
                .map(std::string::ToString::to_string)
                .collect(),
            Some(UpdateEndpoint::production()),
        ),
    };
    let sources = ManifestSources {
        base_urls,
        endpoint,
    };

    // Let the daemon parser handle help and invalid options before any effect.
    if args.passthrough.len() == 1 && args.passthrough[0] == "stop" {
        if let Some(code) = intentd_sitter::startup::stop(&paths) {
            return code;
        }
    }

    match args.sitter_command() {
        Some(Ok(command)) => return run_sitter_command(command, &args, &paths, &sources),
        Some(Err(e)) => {
            eprintln!("intentd-sitter: {e}");
            return 2;
        }
        None => {}
    }

    let channel = config::resolve_channel(args.channel, config::load_channel(&paths.config_path));

    supervisor::run(
        paths,
        channel,
        args.passthrough,
        SupervisorConfig::from_env(),
        sources.base_urls,
        sources.endpoint,
    )
}

/// Where manifests come from: the optional update-check endpoint, then the
/// GitHub bases.
struct ManifestSources {
    base_urls: Vec<String>,
    endpoint: Option<UpdateEndpoint>,
}

impl ManifestSources {
    fn updater(
        &self,
        paths: &SitterPaths,
    ) -> Result<Updater, intentd_sitter::updater::UpdateError> {
        Ok(
            Updater::with_base_urls(paths.clone(), self.base_urls.iter().cloned())?
                .with_update_endpoint(self.endpoint.clone()),
        )
    }
}

/// How to apply a new channel pin / freshly installed binary right away.
const RESTART_HINT: &str = "apply it now with `intentd restart` (fallback: \
     `brew services restart intentd` / `systemctl --user restart intentd`)";

/// Execute an intercepted sitter-owned command; returns the exit code.
/// Start (and restart when stopped) launch the supervised daemon.
fn run_sitter_command(
    command: SitterCommand,
    args: &SitterArgs,
    paths: &SitterPaths,
    sources: &ManifestSources,
) -> i32 {
    match command {
        SitterCommand::Channel { set, redownload } => {
            run_channel_command(set, redownload, args, paths, sources)
        }
        SitterCommand::Restart => run_restart(args, paths),
        SitterCommand::Start => intentd_sitter::startup::run(args, paths),
        SitterCommand::Update { check } => run_update_command(check, args, paths, sources),
        SitterCommand::Uninstall {
            yes,
            keep_data,
            dry_run,
        } => intentd_sitter::uninstall::run(
            paths,
            intentd_sitter::uninstall::UninstallOptions {
                yes,
                keep_data,
                dry_run,
            },
        ),
    }
}

/// `intentd sitter channel [stable|beta|alpha] [--redownload]` — never
/// touches a running daemon.
fn run_channel_command(
    set: Option<cli::Channel>,
    redownload: bool,
    args: &SitterArgs,
    paths: &SitterPaths,
    sources: &ManifestSources,
) -> i32 {
    let Some(channel) = set else {
        let resolved =
            config::resolve_channel(args.channel, config::load_channel(&paths.config_path));
        println!("{} (from {})", resolved.channel, resolved.origin);
        return 0;
    };

    if let Err(e) = config::save_channel(&paths.config_path, channel) {
        eprintln!(
            "intentd-sitter: failed to write {}: {e}",
            paths.config_path.display()
        );
        return 1;
    }
    println!(
        "channel {channel} pinned in {}",
        paths.config_path.display()
    );

    if redownload {
        let updater = match sources.updater(paths) {
            Ok(updater) => updater,
            Err(e) => {
                eprintln!("intentd-sitter: {e} (the channel pin was still written)");
                return 1;
            }
        };
        match updater.force_install(channel, CheckTrigger::Manual) {
            // `AlreadyCurrent` is defensive/unreachable here: force_install
            // bypasses the newer-only comparison and always reinstalls, but
            // the arm keeps the match exhaustive (and prints something
            // sensible) if updater internals ever change.
            Ok(
                UpdateOutcome::Installed { version, .. }
                | UpdateOutcome::AlreadyCurrent { version },
            ) => {
                println!(
                    "installed intentd {version} from channel {channel}; \
                     the new binary becomes active after a restart"
                );
                println!("{RESTART_HINT}");
            }
            Err(e) => {
                eprintln!(
                    "intentd-sitter: failed to install from channel {channel}: {e} \
                     (the channel pin was still written)"
                );
                return 1;
            }
        }
    } else {
        println!(
            "{RESTART_HINT}; a running service otherwise picks it up \
             at its next periodic update check"
        );
    }
    0
}

/// `intentd update [--check]` — force an update check on the effective
/// channel now instead of waiting for the periodic serve-mode check.
/// `--check` only reports installed vs latest and exits 0 whenever the
/// check itself succeeded, update available or not (scripts parse stdout
/// to tell the two apart); the full form installs a
/// newer version (newer-only, never a downgrade) and, when a supervised
/// serve-mode sitter is running, restarts its daemon via SIGHUP so the new
/// binary takes effect immediately. The automatic restart is skipped when
/// the channel came from this invocation's flag/env override and differs
/// from the channel the running service follows (config pin > stable
/// default — service definitions pass no flag or env): silently restarting
/// a stable-pinned service onto a beta binary would put it on the wrong
/// channel. After a restart the command blocks until the new daemon answers
/// on the socket (see [`wait_for_restarted_daemon`]) and exits nonzero if it
/// does not within the readiness budget — the install itself has already
/// succeeded at that point, so scripts must read a nonzero exit as "not
/// confirmed up", not "not installed".
fn run_update_command(
    check: bool,
    args: &SitterArgs,
    paths: &SitterPaths,
    sources: &ManifestSources,
) -> i32 {
    let resolved = config::resolve_channel(args.channel, config::load_channel(&paths.config_path));
    let channel = resolved.channel;
    let updater = match sources.updater(paths) {
        Ok(updater) => updater,
        Err(e) => {
            eprintln!("intentd-sitter: {e}");
            return 1;
        }
    };

    if check {
        return match updater.check_only(channel, CheckTrigger::Manual) {
            Ok(UpdateCheck {
                installed,
                latest,
                update_available,
            }) => {
                if update_available && installed.as_deref() == Some(latest.as_str()) {
                    println!("installed release is incomplete; `intentd update` will repair it");
                }
                match installed {
                    Some(installed) => println!("installed: intentd {installed}"),
                    None => println!("installed: none"),
                }
                println!("latest on channel {channel}: intentd {latest}");
                if update_available {
                    println!("update available; run `intentd update` to install it");
                } else {
                    println!("already up to date");
                }
                0
            }
            Err(e) => {
                eprintln!("intentd-sitter: update check on channel {channel} failed: {e}");
                1
            }
        };
    }

    intentd_sitter::self_update::check_and_log(&updater);
    match updater.check_and_install(channel, CheckTrigger::Manual) {
        Ok(UpdateOutcome::AlreadyCurrent { version }) => {
            println!("already up to date: intentd {version} (channel {channel})");
            0
        }
        Ok(UpdateOutcome::Installed { version, previous }) => {
            match previous {
                Some(previous) if previous == version => {
                    println!("repaired intentd {version} payload");
                }
                Some(previous) => println!(
                    "installed intentd {version} from channel {channel} \
                     (was {previous})"
                ),
                None => println!("installed intentd {version} from channel {channel}"),
            }
            let service = config::resolve_channel(None, config::load_channel(&paths.config_path));
            if channel != service.channel {
                println!(
                    "not restarting the running service: it follows channel {} \
                     (from {}), not {channel}; to switch it, pin the channel with \
                     `intentd sitter channel {channel}` and run `intentd restart`",
                    service.channel, service.origin
                );
                return 0;
            }
            apply_installed_update(paths, &version)
        }
        Err(e) => {
            eprintln!("intentd-sitter: update on channel {channel} failed: {e}");
            1
        }
    }
}

/// Restart the supervised daemon: SIGHUP the serve-mode sitter so it
/// gracefully stops the daemon and respawns it on the currently installed
/// version. Shared by `intentd restart` and `intentd update`.
#[cfg(unix)]
fn send_sighup_to_sitter(pid: nix::unistd::Pid) -> i32 {
    if let Err(e) = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGHUP) {
        eprintln!("intentd-sitter: failed to signal the supervised sitter (pid {pid}): {e}");
        return 1;
    }
    println!("restarting intentd: sent SIGHUP to the supervised sitter (pid {pid})");
    0
}

/// Activate a freshly installed daemon: when a supervised serve-mode sitter
/// is running, SIGHUP it so it respawns on the new version now — then wait
/// for the restarted daemon to answer on the socket before returning, so a
/// chained command (`intentd update && intentd pair`) doesn't race the
/// restart window (intent-hq/intent#4276). No running daemon means nothing
/// was restarted, so nothing to wait for.
#[cfg(unix)]
fn apply_installed_update(paths: &SitterPaths, version: &str) -> i32 {
    let Some(pid) = supervisor::read_live_pid(&paths.pid_path) else {
        println!(
            "no running supervised intentd found; the new version takes \
             effect on the next start"
        );
        return 0;
    };
    let code = send_sighup_to_sitter(pid);
    if code != 0 {
        return code;
    }
    wait_for_restarted_daemon(paths, version)
}

/// Block until the daemon restarted by [`apply_installed_update`] reports
/// `version` via `system.status` (probed through the freshly installed
/// binary, distinguishing the new daemon from the old one still shutting
/// down). Nonzero with guidance on timeout.
#[cfg(unix)]
fn wait_for_restarted_daemon(paths: &SitterPaths, version: &str) -> i32 {
    let timeout = readiness::timeout_from_env();
    println!(
        "waiting for the daemon to respond ({}s without startup liveness)...",
        timeout.as_secs()
    );
    let binary = paths.daemon_binary(version);
    match readiness::wait_for_startup_version(
        version,
        timeout,
        readiness::DEFAULT_POLL_INTERVAL,
        |budget| readiness::probe_status(&binary, budget),
    ) {
        readiness::WaitOutcome::Ready => {
            println!("daemon is up — intentd {version} is responding");
            0
        }
        readiness::WaitOutcome::Failed => {
            eprintln!("intentd-sitter: replacement daemon startup failed; check daemon logs");
            1
        }
        readiness::WaitOutcome::TimedOut { last_seen } => {
            let still = match last_seen {
                Some(last) => format!(" (a daemon still answers as intentd {last})"),
                None => String::new(),
            };
            eprintln!(
                "intentd-sitter: intentd {version} was installed and the restart \
                 was requested, but the daemon has not come back as intentd \
                 {version} within {}s{still}; the install is done — re-running \
                 `intentd update` will not help. Check `intentd status` and the \
                 service (`systemctl --user status intentd` / \
                 `brew services info intentd`)",
                timeout.as_secs()
            );
            1
        }
    }
}

/// Windows update installation does not automatically request a restart.
#[cfg(not(unix))]
fn apply_installed_update(_paths: &SitterPaths, _version: &str) -> i32 {
    println!("run `intentd restart` to start using the new version");
    0
}

/// `intentd restart` — restart the supervised daemon in place by sending
/// SIGHUP to the serve-mode sitter found via its pidfile. Stale pidfiles
/// (dead pid) are treated as no running service.
#[cfg(unix)]
fn run_restart(args: &SitterArgs, paths: &SitterPaths) -> i32 {
    let Some(pid) = supervisor::read_live_pid(&paths.pid_path) else {
        println!("no running supervisor; starting intentd");
        return intentd_sitter::startup::run(args, paths);
    };
    send_sighup_to_sitter(pid)
}

#[cfg(windows)]
fn run_restart(args: &SitterArgs, paths: &SitterPaths) -> i32 {
    intentd_sitter::startup::restart(args, paths)
}
