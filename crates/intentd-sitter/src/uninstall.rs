//! `intentd uninstall` — stop and remove intentd, its login service, and its
//! data directory while keeping all workspaces on disk and informing the user
//! where they live.

use std::io::{self, IsTerminal, Write};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};

use crate::paths::SitterPaths;
use crate::{startup, state, supervisor};

/// Environment variable overriding the login service name / launchd label /
/// Windows Scheduled Task name (mirrors `install.sh` and `install.ps1`).
pub const SERVICE_NAME_ENV: &str = "INTENTD_SERVICE_NAME";

/// Environment variable overriding the workspaces root directory.
pub const WORKSPACES_DIR_ENV: &str = "INTENTD_WORKSPACES_DIR";

/// Environment variable overriding the runner checkouts work directory.
pub const EXECUTOR_WORK_DIR_ENV: &str = "INTENTD_EXECUTOR_WORK_DIR";

/// Environment variable overriding `config.toml`'s path.
pub const CONFIG_PATH_ENV: &str = "INTENTD_CONFIG";

/// Options for [`run`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UninstallOptions {
    pub yes: bool,
    pub keep_data: bool,
    pub dry_run: bool,
}

/// How the running `intentd` binary was installed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum BinaryOrigin {
    /// Installed by `install.sh` / `install.ps1` (or copied standalone); safe
    /// for `intentd uninstall` to delete.
    Standalone(PathBuf),
    /// Installed by Homebrew; leave binary removal to `brew uninstall intentd`.
    Homebrew(PathBuf),
    /// Installed by a Debian/Ubuntu `.deb` package; leave binary removal to
    /// `sudo apt remove intentd`.
    #[cfg(target_os = "linux")]
    DebPackage(PathBuf),
    /// Could not determine the executable path.
    Unknown,
}

/// Resolved directories that `intentd uninstall` intentionally preserves.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PreservedPaths {
    workspaces_dir: Option<PathBuf>,
    workspaces_source: &'static str,
    runner_work_dirs: Vec<PathBuf>,
    external_config: Option<PathBuf>,
}

impl PreservedPaths {
    /// All paths that must never be deleted during uninstall.
    fn all_protected(&self) -> Vec<&Path> {
        let mut out = Vec::new();
        if let Some(p) = self.workspaces_dir.as_deref() {
            out.push(p);
        }
        for p in &self.runner_work_dirs {
            out.push(p.as_path());
        }
        if let Some(p) = self.external_config.as_deref() {
            out.push(p);
        }
        out
    }
}

/// How `<data_dir>` should be handled so preserved paths are never deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DataDirPlan {
    KeepFlag,
    NotPresent,
    RefuseUnsafe,
    /// `<data_dir>` equals or lies inside a preserved path; refuse before any
    /// destructive step.
    RefuseContainedInPreserved(PathBuf),
    /// One or more preserved paths lie strictly inside `<data_dir>`; remove
    /// every entry in `<data_dir>` except those paths and their ancestors.
    RemoveSelective(Vec<PathBuf>),
    /// No preserved path overlaps `<data_dir>`; safe to remove recursively.
    RemoveAll,
}

/// Platform service artifacts discovered ahead of uninstall.
#[derive(Debug, Clone, Default)]
struct ServicePlan {
    /// Human-readable description of the registered service (if detected).
    description: Option<String>,
    /// Platform-specific service name / label / task name.
    name: String,
    /// User-owned service file to delete (systemd unit or `LaunchAgent` plist).
    #[cfg(unix)]
    unit_file: Option<PathBuf>,
    /// Whether a system-installed `.deb` user unit exists on Linux.
    #[cfg(target_os = "linux")]
    system_unit_present: bool,
    /// Whether a Homebrew `LaunchAgent` plist exists on macOS.
    #[cfg(target_os = "macos")]
    homebrew_plist_present: bool,
    /// Service log files owned by the installer service.
    log_files: Vec<PathBuf>,
}

/// Execute `intentd uninstall`. Returns the process exit code.
#[must_use]
pub fn run(paths: &SitterPaths, options: UninstallOptions) -> i32 {
    let home = home_dir();
    let preserved = resolve_preserved_paths(paths, home.as_deref());
    let data_plan = plan_data_dir_removal(&paths.data_dir, &preserved, home.as_deref(), options);

    // Refuse unsafe or overlapping data_dir paths BEFORE any destructive
    // action (even before touching services or prompting).
    match &data_plan {
        DataDirPlan::RefuseUnsafe => {
            eprintln!(
                "intentd uninstall: refusing to remove unsafe data directory path: {}",
                paths.data_dir.display()
            );
            return 1;
        }
        DataDirPlan::RefuseContainedInPreserved(protected) => {
            eprintln!(
                "intentd uninstall: refusing to remove data directory {} because it overlaps \
                 protected path {}; move your workspaces/runner directory or re-run with \
                 `--keep-data`",
                paths.data_dir.display(),
                protected.display()
            );
            return 1;
        }
        _ => {}
    }

    let service = detect_service(home.as_deref());
    let binary = detect_binary_origin();

    let supervisor_running = supervisor::read_live_pid(&paths.pid_path).is_some();
    let daemon_running = read_live_daemon_pid(&paths.data_dir.join("intentd.pid")).is_some();

    if options.dry_run {
        print_plan(
            paths,
            &data_plan,
            &service,
            &binary,
            &preserved,
            supervisor_running || daemon_running,
            true,
        );
        println!();
        println!("Dry run complete; nothing was modified.");
        return 0;
    }

    if !options.yes {
        if !io::stdin().is_terminal() {
            eprintln!(
                "intentd uninstall: refusing to uninstall without confirmation on a \
                 non-interactive terminal; re-run with --yes to confirm (or --dry-run to preview)"
            );
            return 2;
        }
        print_plan(
            paths,
            &data_plan,
            &service,
            &binary,
            &preserved,
            supervisor_running || daemon_running,
            false,
        );
        println!();
        if !confirm("Proceed with uninstall? [y/N] ") {
            println!("Uninstall cancelled; nothing was changed.");
            return 0;
        }
    }

    // 1. Unregister and stop background service first so the service manager
    //    does not respawn the sitter while we stop it or remove data_dir.
    //    Treat teardown failure as a barrier: never delete data/binary if the
    //    service could not be cleanly unregistered.
    if let Err(err) = remove_service(&service) {
        eprintln!(
            "intentd uninstall: failed to remove login service: {err}\n\
             Aborting before deleting data or binaries; fix the service error and re-run `intentd uninstall`."
        );
        return 1;
    }

    // 2. Stop any remaining running supervisor or standalone daemon owning data_dir.
    //    Treat shutdown failure as a barrier: never unlink open DB/socket files
    //    under a live daemon or remove the binary the user needs to re-run.
    if let Err(err) = stop_running_instances(paths) {
        eprintln!(
            "intentd uninstall: {err}\n\
             Aborting before deleting data or binaries so the running instance is not corrupted."
        );
        return 1;
    }

    let mut had_error = false;

    // 3. Remove the data directory according to the precomputed plan.
    match &data_plan {
        DataDirPlan::KeepFlag => {
            println!(
                "Kept data directory (--keep-data): {}",
                paths.data_dir.display()
            );
        }
        DataDirPlan::NotPresent => {}
        DataDirPlan::RemoveAll => {
            if paths.data_dir.exists() {
                if let Err(err) = std::fs::remove_dir_all(&paths.data_dir) {
                    eprintln!(
                        "intentd uninstall: failed to remove data directory {}: {err}",
                        paths.data_dir.display()
                    );
                    had_error = true;
                } else {
                    println!("Removed data directory: {}", paths.data_dir.display());
                    cleanup_empty_windows_data_parent(&paths.data_dir);
                }
            }
        }
        DataDirPlan::RemoveSelective(keep_paths) => {
            if paths.data_dir.exists() {
                if let Err(err) = remove_dir_preserving(&paths.data_dir, keep_paths) {
                    eprintln!(
                        "intentd uninstall: failed to clean data directory {}: {err}",
                        paths.data_dir.display()
                    );
                    had_error = true;
                } else {
                    println!(
                        "Cleaned data directory {} (preserved nested workspace/runner paths)",
                        paths.data_dir.display()
                    );
                }
            }
        }
        DataDirPlan::RefuseUnsafe | DataDirPlan::RefuseContainedInPreserved(_) => unreachable!(),
    }

    // 4. Remove service log files created by the installer (best-effort).
    for log_file in &service.log_files {
        if log_file.exists() {
            match std::fs::remove_file(log_file) {
                Ok(()) => println!("Removed log file: {}", log_file.display()),
                Err(err) => {
                    eprintln!(
                        "intentd uninstall: warning: could not remove {}: {err}",
                        log_file.display()
                    );
                }
            }
        }
    }

    // 5. Remove the standalone binary, or tell the user which package manager owns it.
    match &binary {
        BinaryOrigin::Standalone(exe) => match remove_standalone_binary(exe) {
            Ok(()) => println!("Removed binary: {}", exe.display()),
            Err(err) => {
                eprintln!("intentd uninstall: {err}");
                had_error = true;
            }
        },
        BinaryOrigin::Homebrew(exe) => {
            println!(
                "Binary {} is managed by Homebrew; finish removing it with:\n  brew uninstall intentd",
                exe.display()
            );
        }
        #[cfg(target_os = "linux")]
        BinaryOrigin::DebPackage(exe) => {
            println!(
                "Binary {} is managed by apt/dpkg; finish removing it with:\n  sudo apt remove intentd",
                exe.display()
            );
        }
        BinaryOrigin::Unknown => {
            eprintln!(
                "intentd uninstall: warning: could not determine the intentd binary path to remove it"
            );
        }
    }

    println!();
    if had_error {
        println!("intentd uninstall finished with warnings or errors (see above).");
    } else {
        println!("intentd has been uninstalled.");
    }
    print_preserved_notice(&preserved);

    i32::from(had_error)
}

fn plan_data_dir_removal(
    data_dir: &Path,
    preserved: &PreservedPaths,
    home: Option<&Path>,
    options: UninstallOptions,
) -> DataDirPlan {
    if options.keep_data {
        return DataDirPlan::KeepFlag;
    }
    if !data_dir.exists() {
        return DataDirPlan::NotPresent;
    }
    if !is_safe_to_remove_dir(data_dir, home) {
        return DataDirPlan::RefuseUnsafe;
    }
    let norm_data = normalize_path(data_dir);
    let mut nested_keep = Vec::new();
    for protected in preserved.all_protected() {
        let norm_protected = normalize_path(protected);
        if norm_data == norm_protected || norm_data.starts_with(&norm_protected) {
            return DataDirPlan::RefuseContainedInPreserved(protected.to_path_buf());
        }
        if norm_protected.starts_with(&norm_data) {
            nested_keep.push(norm_protected);
        }
    }
    if nested_keep.is_empty() {
        DataDirPlan::RemoveAll
    } else {
        DataDirPlan::RemoveSelective(nested_keep)
    }
}

/// Normalize `path` for containment checks: canonicalize the longest existing
/// ancestor (resolving symlinks) and lexically resolve `.` / `..` on any
/// remaining non-existent tail.
fn normalize_path(path: &Path) -> PathBuf {
    let mut existing = path;
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        match existing.parent() {
            Some(parent) => existing = parent,
            None => break,
        }
    }
    let base = dunce::canonicalize(existing).unwrap_or_else(|_| existing.to_path_buf());
    let mut full = base;
    for seg in tail.into_iter().rev() {
        full.push(seg);
    }
    lexical_normalize(&full)
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Remove every entry under `dir` except normalized paths in `keep` and their
/// ancestor directories, never deleting or traversing into any kept path.
fn remove_dir_preserving(dir: &Path, keep: &[PathBuf]) -> io::Result<()> {
    remove_dir_preserving_inner(dir, keep)
}

fn remove_dir_preserving_inner(dir: &Path, keep: &[PathBuf]) -> io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let meta = std::fs::symlink_metadata(&path)?;
        let norm = normalize_path(&path);

        // Exact match or inside a protected path: leave untouched.
        if keep.iter().any(|k| norm == *k || norm.starts_with(k)) {
            continue;
        }
        // Real directory that is an ancestor of a protected path: recurse and
        // keep this container directory.
        if meta.is_dir() && keep.iter().any(|k| k.starts_with(&norm)) {
            remove_dir_preserving_inner(&path, keep)?;
            continue;
        }
        if meta.is_dir() {
            std::fs::remove_dir_all(&path)?;
        } else {
            std::fs::remove_file(&path)?;
        }
    }
    Ok(())
}

fn print_plan(
    paths: &SitterPaths,
    data_plan: &DataDirPlan,
    service: &ServicePlan,
    binary: &BinaryOrigin,
    preserved: &PreservedPaths,
    running: bool,
    dry_run: bool,
) {
    let header = if dry_run {
        "intentd uninstall (dry run) — would perform:"
    } else {
        "intentd uninstall will:"
    };
    println!("{header}");
    if let Some(desc) = &service.description {
        println!("  - Stop and remove login service: {desc}");
    }
    if running {
        println!("  - Stop the running intentd daemon/supervisor");
    }
    match data_plan {
        DataDirPlan::KeepFlag => {
            println!(
                "  - Keep data directory (--keep-data): {}",
                paths.data_dir.display()
            );
        }
        DataDirPlan::NotPresent => {
            println!(
                "  - Data directory not found (nothing to remove): {}",
                paths.data_dir.display()
            );
        }
        DataDirPlan::RemoveAll => {
            println!(
                "  - Remove data directory (database, settings, downloaded daemons, logs): {}",
                paths.data_dir.display()
            );
        }
        DataDirPlan::RemoveSelective(keep_paths) => {
            let kept = keep_paths
                .iter()
                .map(|p| p.display().to_string())
                .collect::<Vec<_>>()
                .join(", ");
            println!(
                "  - Clean data directory {} (preserving nested: {kept})",
                paths.data_dir.display()
            );
        }
        DataDirPlan::RefuseUnsafe | DataDirPlan::RefuseContainedInPreserved(_) => {}
    }
    for log in &service.log_files {
        if log.exists() {
            println!("  - Remove service log: {}", log.display());
        }
    }
    match binary {
        BinaryOrigin::Standalone(exe) => {
            println!("  - Remove intentd binary: {}", exe.display());
        }
        BinaryOrigin::Homebrew(exe) => {
            println!(
                "  - Leave Homebrew-managed binary {} (finish with `brew uninstall intentd`)",
                exe.display()
            );
        }
        #[cfg(target_os = "linux")]
        BinaryOrigin::DebPackage(exe) => {
            println!(
                "  - Leave apt/dpkg-managed binary {} (finish with `sudo apt remove intentd`)",
                exe.display()
            );
        }
        BinaryOrigin::Unknown => {}
    }
    print_preserved_notice(preserved);
}

fn print_preserved_notice(preserved: &PreservedPaths) {
    println!();
    println!("Workspaces are kept (NOT deleted):");
    if let Some(dir) = &preserved.workspaces_dir {
        let state = if dir.exists() {
            "exists on disk"
        } else {
            "not created yet"
        };
        println!(
            "  {} ({}, {})",
            dir.display(),
            preserved.workspaces_source,
            state
        );
    } else {
        println!("  ~/intent/workspaces (default location)");
    }
    println!(
        "  Any local repositories or folders you opened directly in Intent are also untouched."
    );

    let existing_runner_dirs: Vec<&PathBuf> = preserved
        .runner_work_dirs
        .iter()
        .filter(|dir| dir.exists())
        .collect();
    if !existing_runner_dirs.is_empty() {
        println!();
        println!("Runner checkouts are kept (NOT deleted):");
        for runner_dir in existing_runner_dirs {
            println!("  {}", runner_dir.display());
        }
        println!("  Remove that folder manually if you want to reclaim its disk space.");
    }

    if let Some(ext_cfg) = &preserved.external_config {
        println!();
        println!("External config file kept (NOT deleted):");
        println!("  {}", ext_cfg.display());
    }
}

fn confirm(prompt: &str) -> bool {
    print!("{prompt}");
    let _ = io::stdout().flush();
    let mut line = String::new();
    if io::stdin().read_line(&mut line).is_err() {
        return false;
    }
    matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

fn home_dir() -> Option<PathBuf> {
    #[cfg(unix)]
    {
        std::env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(|| directories::UserDirs::new().map(|u| u.home_dir().to_path_buf()))
    }
    #[cfg(windows)]
    {
        std::env::var_os("USERPROFILE")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(|| directories::UserDirs::new().map(|u| u.home_dir().to_path_buf()))
    }
}

fn expand_tilde(raw: &str, home: Option<&Path>) -> PathBuf {
    let trimmed = raw.trim();
    if trimmed == "~" {
        if let Some(home) = home {
            return home.to_path_buf();
        }
    } else if let Some(rest) = trimmed
        .strip_prefix("~/")
        .or_else(|| trimmed.strip_prefix("~\\"))
    {
        if let Some(home) = home {
            return home.join(rest);
        }
    }
    PathBuf::from(trimmed)
}

/// Resolve the preserved workspaces and runner checkout paths BEFORE deleting
/// `<data_dir>` (so `workspace.worktreesLocation` and `remoteAgents.workDir`
/// from `config.toml` are honored).
fn resolve_preserved_paths(paths: &SitterPaths, home: Option<&Path>) -> PreservedPaths {
    let config_override = std::env::var_os(CONFIG_PATH_ENV)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let config_path = config_override
        .clone()
        .unwrap_or_else(|| paths.data_dir.join("config.toml"));
    let external_config = config_override.filter(|p| p.exists() && !p.starts_with(&paths.data_dir));

    let parsed = std::fs::read_to_string(&config_path)
        .ok()
        .and_then(|text| text.parse::<toml::Table>().ok());

    let raw_worktrees = parsed
        .as_ref()
        .and_then(|t| t.get("workspace"))
        .and_then(toml::Value::as_table)
        .and_then(|w| w.get("worktreesLocation"))
        .and_then(toml::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let configured_worktrees = raw_worktrees
        .map(|s| expand_tilde(s, home))
        .filter(|p| p.is_absolute());

    let derived_runner_from_worktrees = raw_worktrees.and_then(|raw| {
        if raw.contains('\0') {
            return None;
        }
        let expanded = expand_tilde(raw, home);
        if !expanded.is_absolute() {
            return None;
        }
        let mut clean = PathBuf::new();
        for comp in expanded.components() {
            match comp {
                std::path::Component::ParentDir => return None,
                std::path::Component::CurDir => {}
                other => clean.push(other.as_os_str()),
            }
        }
        Some(clean.join("w"))
    });

    let (workspaces_dir, workspaces_source) =
        if let Some(env_dir) = std::env::var_os(WORKSPACES_DIR_ENV).filter(|v| !v.is_empty()) {
            (Some(PathBuf::from(env_dir)), "from INTENTD_WORKSPACES_DIR")
        } else if let Some(dir) = configured_worktrees {
            (Some(dir), "from workspace.worktreesLocation")
        } else {
            (
                home.map(|h| h.join("intent").join("workspaces")),
                "default workspaces directory",
            )
        };

    let configured_runner_dir = parsed
        .as_ref()
        .and_then(|t| t.get("remoteAgents"))
        .and_then(toml::Value::as_table)
        .and_then(|r| r.get("workDir"))
        .and_then(toml::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| expand_tilde(s, home))
        .filter(|p| p.is_absolute());

    let legacy_runner_dir = home.map(|h| h.join(".intentd").join("w"));
    let active_runner_dir =
        if let Some(env_dir) = std::env::var_os(EXECUTOR_WORK_DIR_ENV).filter(|v| !v.is_empty()) {
            Some(PathBuf::from(env_dir))
        } else if let Some(dir) = configured_runner_dir {
            Some(dir)
        } else if let Some(dir) = derived_runner_from_worktrees {
            Some(dir)
        } else {
            legacy_runner_dir.clone()
        };
    let mut runner_work_dirs = Vec::new();
    if let Some(dir) = active_runner_dir {
        runner_work_dirs.push(dir);
    }
    if let Some(legacy) = legacy_runner_dir {
        if legacy.exists() && !runner_work_dirs.contains(&legacy) {
            runner_work_dirs.push(legacy);
        }
    }

    PreservedPaths {
        workspaces_dir,
        workspaces_source,
        runner_work_dirs,
        external_config,
    }
}

fn is_safe_to_remove_dir(dir: &Path, home: Option<&Path>) -> bool {
    if dir.as_os_str().is_empty() || dir.parent().is_none() {
        return false;
    }
    let resolved = dunce::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    if resolved.parent().is_none() {
        return false;
    }
    if let Some(home) = home {
        let resolved_home = dunce::canonicalize(home).unwrap_or_else(|_| home.to_path_buf());
        if resolved == resolved_home {
            return false;
        }
    }
    true
}

fn classify_binary_path(exe: &Path, canonical: Option<&Path>) -> BinaryOrigin {
    let check = canonical.unwrap_or(exe);
    let text = check.to_string_lossy();
    if text.contains("/Cellar/intentd/") || text.contains("\\Cellar\\intentd\\") {
        return BinaryOrigin::Homebrew(exe.to_path_buf());
    }
    #[cfg(target_os = "linux")]
    if check == Path::new("/usr/bin/intentd") {
        let deb_owned = Path::new("/usr/lib/systemd/user/intentd.service").exists()
            || Command::new("dpkg-query")
                .args(["-S", "/usr/bin/intentd"])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success());
        if deb_owned {
            return BinaryOrigin::DebPackage(exe.to_path_buf());
        }
    }
    BinaryOrigin::Standalone(exe.to_path_buf())
}

fn detect_binary_origin() -> BinaryOrigin {
    let Ok(exe) = std::env::current_exe() else {
        return BinaryOrigin::Unknown;
    };
    let canonical = dunce::canonicalize(&exe).ok();
    classify_binary_path(&exe, canonical.as_deref())
}

#[cfg(target_os = "linux")]
fn detect_service(home: Option<&Path>) -> ServicePlan {
    let name = std::env::var(SERVICE_NAME_ENV)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "intentd".to_string());
    let unit_file = home.map(|h| {
        h.join(".config")
            .join("systemd")
            .join("user")
            .join(format!("{name}.service"))
    });
    let user_unit_exists = unit_file.as_ref().is_some_and(|p| p.exists());
    let system_unit = PathBuf::from(format!("/usr/lib/systemd/user/{name}.service"));
    let system_unit_present = system_unit.exists();
    let description = if user_unit_exists {
        unit_file.as_ref().map(|p| p.display().to_string())
    } else if system_unit_present {
        Some(format!("systemd user unit {name}.service"))
    } else {
        None
    };
    ServicePlan {
        description,
        name,
        unit_file: user_unit_exists.then_some(unit_file).flatten(),
        system_unit_present,
        log_files: Vec::new(),
    }
}

#[cfg(target_os = "macos")]
fn detect_service(home: Option<&Path>) -> ServicePlan {
    let custom_name = std::env::var(SERVICE_NAME_ENV)
        .ok()
        .filter(|s| !s.is_empty());
    let is_default = custom_name.is_none();
    let name = custom_name.unwrap_or_else(|| "com.intenthq.intentd".to_string());
    let plist = home.map(|h| {
        h.join("Library")
            .join("LaunchAgents")
            .join(format!("{name}.plist"))
    });
    let plist_exists = plist.as_ref().is_some_and(|p| p.exists());
    let homebrew_plist_present = is_default
        && home.is_some_and(|h| {
            h.join("Library")
                .join("LaunchAgents")
                .join("homebrew.mxcl.intentd.plist")
                .exists()
        });
    let log_files = if is_default {
        home.map(|h| {
            vec![
                h.join("Library").join("Logs").join("intentd.log"),
                h.join("Library").join("Logs").join("intentd.err.log"),
            ]
        })
        .unwrap_or_default()
    } else {
        Vec::new()
    };
    let description = if plist_exists {
        plist.as_ref().map(|p| p.display().to_string())
    } else if homebrew_plist_present {
        Some("LaunchAgent homebrew.mxcl.intentd".to_string())
    } else {
        None
    };
    ServicePlan {
        description,
        name,
        unit_file: plist_exists.then_some(plist).flatten(),
        homebrew_plist_present,
        log_files,
    }
}

#[cfg(windows)]
fn detect_service(_home: Option<&Path>) -> ServicePlan {
    let custom_name = std::env::var(SERVICE_NAME_ENV)
        .ok()
        .filter(|s| !s.is_empty());
    let is_default = custom_name.is_none();
    let name = custom_name.unwrap_or_else(|| "intentd".to_string());
    let task_exists = Command::new("schtasks")
        .args(["/Query", "/TN", &name])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    let log_files = if is_default {
        std::env::var_os("LOCALAPPDATA")
            .filter(|v| !v.is_empty())
            .map(|d| vec![PathBuf::from(d).join("intentd").join("intentd.err.log")])
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    ServicePlan {
        description: task_exists.then(|| format!("Scheduled Task '{name}'")),
        name,
        log_files,
    }
}

#[cfg(target_os = "linux")]
fn remove_service(service: &ServicePlan) -> Result<(), String> {
    let unit_arg = format!("{}.service", service.name);
    let has_systemctl = Command::new("systemctl")
        .args(["--user", "show-environment"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());

    if has_systemctl && (service.unit_file.is_some() || service.system_unit_present) {
        let _ = Command::new("systemctl")
            .args(["--user", "disable", "--now", &unit_arg])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }

    if let Some(unit_file) = &service.unit_file {
        if unit_file.exists() {
            std::fs::remove_file(unit_file)
                .map_err(|e| format!("could not remove {}: {e}", unit_file.display()))?;
            println!("Removed systemd user unit: {}", unit_file.display());
        }
    }

    if has_systemctl && (service.unit_file.is_some() || service.system_unit_present) {
        let _ = Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn remove_service(service: &ServicePlan) -> Result<(), String> {
    // SAFETY: POSIX `geteuid` has no preconditions and always succeeds.
    // Calling `nix::libc::geteuid` avoids requiring `nix`'s `user` feature in
    // standalone `-p intentd-sitter` builds.
    let uid = unsafe { nix::libc::geteuid() };
    let domain_target = format!("gui/{uid}/{}", service.name);
    let booted_out = Command::new("launchctl")
        .args(["bootout", &domain_target])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    if booted_out {
        for _ in 0..20 {
            let still_loaded = Command::new("launchctl")
                .args(["print", &domain_target])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success());
            if !still_loaded {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
    }
    if service.homebrew_plist_present {
        let brew_target = format!("gui/{uid}/homebrew.mxcl.intentd");
        let _ = Command::new("launchctl")
            .args(["bootout", &brew_target])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    if let Some(plist) = &service.unit_file {
        if plist.exists() {
            std::fs::remove_file(plist)
                .map_err(|e| format!("could not remove {}: {e}", plist.display()))?;
            println!("Removed LaunchAgent: {}", plist.display());
        }
    }
    Ok(())
}

#[cfg(windows)]
fn remove_service(service: &ServicePlan) -> Result<(), String> {
    if service.description.is_none() {
        return Ok(());
    }
    let _ = Command::new("schtasks")
        .args(["/End", "/TN", &service.name])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let status = Command::new("schtasks")
        .args(["/Delete", "/TN", &service.name, "/F"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map_err(|e| format!("failed to run schtasks: {e}"))?;
    if !status.success() {
        return Err(format!(
            "schtasks /Delete /TN {} failed (exit {:?})",
            service.name,
            status.code()
        ));
    }
    println!("Removed Scheduled Task: {}", service.name);
    Ok(())
}

fn stop_running_instances(paths: &SitterPaths) -> Result<(), String> {
    if supervisor::read_live_pid(&paths.pid_path).is_some() {
        if let Some(code) = startup::stop(paths) {
            if code != 0 {
                return Err("failed to stop the running intentd supervisor".to_string());
            }
        }
    }

    let daemon_pid_path = paths.data_dir.join("intentd.pid");
    if read_live_daemon_pid(&daemon_pid_path).is_some() {
        if let Some(version) = state::load(&paths.state_path).current_version {
            let bin = paths.daemon_binary(&version);
            if bin.is_file() {
                let _ = Command::new(&bin)
                    .arg("stop")
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
        }
        // Wait briefly for the daemon to release its pidfile/lock.
        for _ in 0..20 {
            if read_live_daemon_pid(&daemon_pid_path).is_none() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(250));
        }
        if let Some(pid) = read_live_daemon_pid(&daemon_pid_path) {
            return Err(format!(
                "an intentd daemon (pid {pid}) is still running and owns {}; stop it first and re-run `intentd uninstall`",
                paths.data_dir.display()
            ));
        }
    }
    Ok(())
}

fn read_live_daemon_pid(pid_path: &Path) -> Option<u32> {
    let text = std::fs::read_to_string(pid_path).ok()?;
    let pid: u32 = text.trim().parse().ok()?;
    if pid == 0 {
        return None;
    }
    #[cfg(unix)]
    {
        let raw = i32::try_from(pid).ok()?;
        let alive = matches!(
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(raw), None),
            Ok(()) | Err(nix::errno::Errno::EPERM)
        );
        alive.then_some(pid)
    }
    #[cfg(windows)]
    {
        crate::windows::Process::open(pid, false)
            .ok()
            .and_then(|p| p.exited().ok().map(|exited| !exited))
            .unwrap_or(false)
            .then_some(pid)
    }
}

#[cfg(unix)]
fn remove_standalone_binary(exe: &Path) -> Result<(), String> {
    std::fs::remove_file(exe).map_err(|err| {
        if err.kind() == io::ErrorKind::PermissionDenied {
            format!(
                "could not remove {} (permission denied) — remove it manually with:\n  sudo rm -f \"{}\"",
                exe.display(),
                exe.display()
            )
        } else {
            format!("could not remove {}: {err}", exe.display())
        }
    })
}

#[cfg(windows)]
fn remove_standalone_binary(exe: &Path) -> Result<(), String> {
    use std::os::windows::process::CommandExt;

    if let Some(parent) = exe.parent() {
        if let Ok(entries) = std::fs::read_dir(parent) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name.starts_with("intentd.exe.") && name.ends_with(".old") {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
    }
    let renamed = exe.with_file_name(format!("intentd.exe.{}.uninstall.old", std::process::id()));
    std::fs::rename(exe, &renamed)
        .map_err(|err| format!("could not schedule removal of {}: {err}", exe.display()))?;
    // Use raw_arg with `/s /c "<payload>"` so Rust's MSVC argv escaping does
    // not turn inner quotes into `\"` (which cmd.exe does not unescape).
    let cmd = format!(
        "ping -n 2 127.0.0.1 >NUL & del /f /q \"{}\"",
        renamed.display()
    );
    let _ = Command::new(std::env::var_os("ComSpec").unwrap_or_else(|| "cmd.exe".into()))
        .args(["/d", "/s", "/c"])
        .raw_arg(format!("\"{cmd}\""))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    Ok(())
}

#[cfg(windows)]
fn cleanup_empty_windows_data_parent(data_dir: &Path) {
    if data_dir.file_name().is_some_and(|n| n == "data") {
        if let Some(parent) = data_dir.parent() {
            if parent.file_name().is_some_and(|n| n == "intentd") {
                let _ = std::fs::remove_dir(parent);
            }
        }
    }
}

#[cfg(unix)]
fn cleanup_empty_windows_data_parent(_data_dir: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_dir_guard_rejects_root_and_home() {
        let home = PathBuf::from("/home/tester");
        assert!(!is_safe_to_remove_dir(Path::new(""), Some(&home)));
        assert!(!is_safe_to_remove_dir(Path::new("/"), Some(&home)));
        assert!(!is_safe_to_remove_dir(&home, Some(&home)));
        assert!(is_safe_to_remove_dir(
            &home.join(".local/share/intentd"),
            Some(&home)
        ));
    }

    #[test]
    fn classify_binary_detects_homebrew_and_standalone() {
        assert_eq!(
            classify_binary_path(
                Path::new("/opt/homebrew/bin/intentd"),
                Some(Path::new("/opt/homebrew/Cellar/intentd/0.1.0/bin/intentd")),
            ),
            BinaryOrigin::Homebrew(PathBuf::from("/opt/homebrew/bin/intentd"))
        );
        assert_eq!(
            classify_binary_path(Path::new("/home/dev/.local/bin/intentd"), None),
            BinaryOrigin::Standalone(PathBuf::from("/home/dev/.local/bin/intentd"))
        );
    }

    #[test]
    fn expand_tilde_handles_home_prefix() {
        let home = PathBuf::from("/home/tester");
        assert_eq!(expand_tilde("~", Some(&home)), home);
        assert_eq!(
            expand_tilde("~/custom/ws", Some(&home)),
            PathBuf::from("/home/tester/custom/ws")
        );
        assert_eq!(
            expand_tilde("/abs/ws", Some(&home)),
            PathBuf::from("/abs/ws")
        );
    }

    #[test]
    fn plan_data_dir_detects_nested_and_overlapping_workspaces() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let nested_ws = data.join("nested").join("workspaces");
        std::fs::create_dir_all(&nested_ws).unwrap();
        let opts = UninstallOptions {
            yes: true,
            keep_data: false,
            dry_run: false,
        };

        let nested = PreservedPaths {
            workspaces_dir: Some(nested_ws.clone()),
            workspaces_source: "test",
            runner_work_dirs: Vec::new(),
            external_config: None,
        };
        assert_eq!(
            plan_data_dir_removal(&data, &nested, None, opts),
            DataDirPlan::RemoveSelective(vec![normalize_path(&nested_ws)])
        );

        let same = PreservedPaths {
            workspaces_dir: Some(data.clone()),
            workspaces_source: "test",
            runner_work_dirs: Vec::new(),
            external_config: None,
        };
        assert_eq!(
            plan_data_dir_removal(&data, &same, None, opts),
            DataDirPlan::RefuseContainedInPreserved(data)
        );
    }
}
