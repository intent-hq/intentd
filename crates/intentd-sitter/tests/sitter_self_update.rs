//! Sitter self-update against a local HTTP fixture server (127.0.0.1 only).
//!
//! The target "binary" is a file in a temp dir standing in for the running
//! sitter; the real executable is never touched.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime};

use sha2::{Digest, Sha256};

use intentd_sitter::manifest::TARGET_TRIPLE;
use intentd_sitter::paths::{SitterPaths, DAEMON_BIN_NAME};
use intentd_sitter::self_update::{
    classify, opted_out, InstallKind, SelfUpdateOutcome, SkipReason, STAGING_PREFIX,
};
use intentd_sitter::updater::{UpdateError, Updater};

struct Server {
    base_url: String,
    archive_hits: Arc<AtomicUsize>,
}

fn handle(mut stream: TcpStream, routes: &HashMap<String, Vec<u8>>, hits: &AtomicUsize) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).is_err() {
        return;
    }
    loop {
        let mut header = String::new();
        match reader.read_line(&mut header) {
            Ok(_) if header != "\r\n" && !header.is_empty() => {}
            _ => break,
        }
    }
    let path = request_line.split_whitespace().nth(1).unwrap_or("/");
    if path.ends_with(".tar.xz") {
        hits.fetch_add(1, Ordering::SeqCst);
    }
    let (status, body) = match routes.get(path) {
        Some(body) => ("200 OK", body.clone()),
        None => ("404 Not Found", b"not found".to_vec()),
    };
    let _ = write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(&body);
}

/// The sitter archive layout: `intentd-<triple>/intentd[.exe]`, no payload.
fn make_tar_xz(bin_contents: &[u8]) -> Vec<u8> {
    let mut header = tar::Header::new_gnu();
    header.set_size(bin_contents.len() as u64);
    header.set_mode(0o755);
    header.set_cksum();
    let encoder = liblzma::write::XzEncoder::new(Vec::new(), 6);
    let mut builder = tar::Builder::new(encoder);
    builder
        .append_data(
            &mut header,
            format!("intentd-{TARGET_TRIPLE}/{DAEMON_BIN_NAME}"),
            bin_contents,
        )
        .unwrap();
    builder.into_inner().unwrap().finish().unwrap()
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// Serve `sitter-latest/sitter.json` for `version` plus its archive.
fn serve_sitter(version: &str, bin_contents: &[u8], tamper_sha: bool) -> Server {
    serve_manifest(version, bin_contents, tamper_sha, "sitter", TARGET_TRIPLE)
}

/// [`serve_sitter`] with the manifest's channel and platform key chosen.
fn serve_manifest(
    version: &str,
    bin_contents: &[u8],
    tamper_sha: bool,
    channel: &str,
    triple: &str,
) -> Server {
    let asset = format!("intentd-{triple}.tar.xz");
    let archive = make_tar_xz(bin_contents);
    let sha = if tamper_sha {
        sha256_hex(b"something else")
    } else {
        sha256_hex(&archive)
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let manifest = serde_json::json!({
        "schema": 1,
        "channel": channel,
        "version": version,
        "tag": format!("sitter-v{version}"),
        "published_at": "2026-12-06T00:00:00Z",
        "platforms": {
            triple: {
                "asset": asset,
                "url": format!("{base_url}/sitter-v{version}/{asset}"),
                "sha256": sha,
            }
        }
    });
    let mut routes = HashMap::new();
    routes.insert(
        "/sitter-latest/sitter.json".to_string(),
        manifest.to_string().into_bytes(),
    );
    routes.insert(format!("/sitter-v{version}/{asset}"), archive);
    let routes = Arc::new(routes);
    let hits = Arc::new(AtomicUsize::new(0));
    let server_hits = Arc::clone(&hits);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let routes = Arc::clone(&routes);
            let hits = Arc::clone(&server_hits);
            thread::spawn(move || handle(stream, &routes, &hits));
        }
    });
    Server {
        base_url,
        archive_hits: hits,
    }
}

struct Fixture {
    _dir: tempfile::TempDir,
    paths: SitterPaths,
    exe: PathBuf,
}

/// A data dir plus a fake running sitter at `<dir>/bin/intentd`.
fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(&dir.path().join("data"));
    let bin_dir = dir.path().join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let exe = bin_dir.join(DAEMON_BIN_NAME);
    fs::write(&exe, b"old sitter").unwrap();
    Fixture {
        _dir: dir,
        paths,
        exe,
    }
}

fn updater(paths: &SitterPaths, server: &Server) -> Updater {
    Updater::with_base_url(paths.clone(), &server.base_url).unwrap()
}

fn dir_entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter_map(|e| e.file_name().to_str().map(String::from))
        .collect();
    names.sort();
    names
}

#[test]
fn newer_release_replaces_the_binary_for_the_next_restart() {
    let f = fixture();
    let server = serve_sitter("0.1.60", b"new sitter 0.1.60", false);
    let outcome = updater(&f.paths, &server)
        .self_update(&f.exe, "0.1.51")
        .unwrap();
    assert_eq!(
        outcome,
        SelfUpdateOutcome::Installed {
            version: "0.1.60".into(),
            path: f.exe.clone(),
        }
    );
    assert_eq!(fs::read(&f.exe).unwrap(), b"new sitter 0.1.60");
    // Only the binary plus its self-update record and lock.
    assert_eq!(
        dir_entries(f.exe.parent().unwrap()),
        vec![
            format!(".{DAEMON_BIN_NAME}.self-update.json"),
            format!(".{DAEMON_BIN_NAME}.self-update.lock"),
            DAEMON_BIN_NAME.to_string(),
        ]
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&f.exe).unwrap().permissions().mode();
        assert_eq!(mode & 0o111, 0o111, "installed sitter must be executable");
    }
}

#[test]
fn an_installed_but_not_yet_running_version_is_not_downloaded_again() {
    let f = fixture();
    let server = serve_sitter("0.1.60", b"new sitter 0.1.60", false);
    let updater = updater(&f.paths, &server);
    updater.self_update(&f.exe, "0.1.51").unwrap();
    // The running process is still 0.1.51 until the next restart.
    let outcome = updater.self_update(&f.exe, "0.1.51").unwrap();
    assert_eq!(
        outcome,
        SelfUpdateOutcome::AlreadyCurrent {
            version: "0.1.60".into()
        }
    );
    assert_eq!(server.archive_hits.load(Ordering::SeqCst), 1);
}

#[test]
fn sitters_with_other_data_dirs_see_the_shared_binarys_record() {
    let f = fixture();
    let newer = serve_sitter("0.1.70", b"new sitter 0.1.70", false);
    updater(&f.paths, &newer)
        .self_update(&f.exe, "0.1.51")
        .unwrap();
    // A second supervisor with its own data dir, still running 0.1.51 and
    // reading an older manifest, must not put 0.1.60 over 0.1.70.
    let other = tempfile::tempdir().unwrap();
    let other_paths = SitterPaths::from_data_dir(other.path());
    let older = serve_sitter("0.1.60", b"new sitter 0.1.60", false);
    let outcome = updater(&other_paths, &older)
        .self_update(&f.exe, "0.1.51")
        .unwrap();
    assert_eq!(
        outcome,
        SelfUpdateOutcome::AlreadyCurrent {
            version: "0.1.70".into()
        }
    );
    assert_eq!(fs::read(&f.exe).unwrap(), b"new sitter 0.1.70");
    assert_eq!(older.archive_hits.load(Ordering::SeqCst), 0);
}

#[test]
fn a_binary_replaced_by_hand_is_judged_by_the_running_version_again() {
    let f = fixture();
    let server = serve_sitter("0.1.60", b"new sitter 0.1.60", false);
    let updater = updater(&f.paths, &server);
    updater.self_update(&f.exe, "0.1.51").unwrap();
    fs::write(&f.exe, b"reinstalled by install.sh").unwrap();
    let outcome = updater.self_update(&f.exe, "0.1.51").unwrap();
    assert!(matches!(outcome, SelfUpdateOutcome::Installed { .. }));
    assert_eq!(fs::read(&f.exe).unwrap(), b"new sitter 0.1.60");
}

#[test]
fn same_or_older_release_is_a_noop() {
    for (published, running) in [("0.1.51", "0.1.51"), ("0.1.40", "0.1.51")] {
        let f = fixture();
        let server = serve_sitter(published, b"other", false);
        let outcome = updater(&f.paths, &server)
            .self_update(&f.exe, running)
            .unwrap();
        assert_eq!(
            outcome,
            SelfUpdateOutcome::AlreadyCurrent {
                version: running.into()
            }
        );
        assert_eq!(fs::read(&f.exe).unwrap(), b"old sitter");
        assert_eq!(server.archive_hits.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn checksum_mismatch_leaves_the_binary_untouched() {
    let f = fixture();
    let server = serve_sitter("0.1.60", b"new sitter 0.1.60", true);
    let err = updater(&f.paths, &server)
        .self_update(&f.exe, "0.1.51")
        .unwrap_err();
    assert!(matches!(err, UpdateError::Sha256Mismatch { .. }), "{err}");
    assert_eq!(fs::read(&f.exe).unwrap(), b"old sitter");
    assert_eq!(dir_entries(f.exe.parent().unwrap()), vec![DAEMON_BIN_NAME]);
}

#[test]
fn missing_manifest_is_a_soft_error() {
    let f = fixture();
    let server = serve_sitter("0.1.60", b"x", false);
    let updater =
        Updater::with_base_url(f.paths.clone(), format!("{}/nowhere", server.base_url)).unwrap();
    let err = updater.self_update(&f.exe, "0.1.51").unwrap_err();
    assert!(matches!(err, UpdateError::HttpStatus { .. }), "{err}");
    assert_eq!(fs::read(&f.exe).unwrap(), b"old sitter");
}

#[test]
fn a_manifest_for_another_channel_is_refused() {
    let f = fixture();
    let server = serve_manifest("0.12.0", b"a daemon", false, "stable", TARGET_TRIPLE);
    let err = updater(&f.paths, &server)
        .self_update(&f.exe, "0.1.51")
        .unwrap_err();
    assert!(err.to_string().contains("not \"sitter\""), "{err}");
    assert_eq!(fs::read(&f.exe).unwrap(), b"old sitter");
    assert_eq!(server.archive_hits.load(Ordering::SeqCst), 0);
}

#[test]
fn a_release_without_this_platform_is_skipped_quietly() {
    let f = fixture();
    let server = serve_manifest("0.1.60", b"new", false, "sitter", "x86_64-other-platform");
    let outcome = updater(&f.paths, &server)
        .self_update(&f.exe, "0.1.51")
        .unwrap();
    assert_eq!(
        outcome,
        SelfUpdateOutcome::Skipped(SkipReason::NoPlatformBuild)
    );
    assert_eq!(fs::read(&f.exe).unwrap(), b"old sitter");
}

#[test]
fn staged_files_a_crash_left_behind_are_removed_once_stale() {
    let f = fixture();
    let dir = f.exe.parent().unwrap();
    let stale = dir.join(format!("{STAGING_PREFIX}1"));
    let fresh = dir.join(format!("{STAGING_PREFIX}2"));
    fs::write(&stale, b"half").unwrap();
    fs::write(&fresh, b"in progress").unwrap();
    let two_hours_ago = SystemTime::now() - Duration::from_secs(2 * 60 * 60);
    fs::File::options()
        .write(true)
        .open(&stale)
        .unwrap()
        .set_modified(two_hours_ago)
        .unwrap();
    let server = serve_sitter("0.1.51", b"same", false);
    updater(&f.paths, &server)
        .self_update(&f.exe, "0.1.51")
        .unwrap();
    assert!(!stale.exists());
    assert!(fresh.exists());
}

#[test]
fn config_opt_out_skips_without_network() {
    let f = fixture();
    fs::create_dir_all(f.paths.config_path.parent().unwrap()).unwrap();
    fs::write(&f.paths.config_path, "self_update = false\n").unwrap();
    let server = serve_sitter("0.1.60", b"new", false);
    let outcome = updater(&f.paths, &server)
        .self_update(&f.exe, "0.1.51")
        .unwrap();
    assert_eq!(outcome, SelfUpdateOutcome::Skipped(SkipReason::OptedOut));
    assert_eq!(fs::read(&f.exe).unwrap(), b"old sitter");
}

#[cfg(unix)]
#[test]
fn unwritable_directory_skips() {
    use std::os::unix::fs::PermissionsExt;
    let f = fixture();
    let bin_dir = f.exe.parent().unwrap().to_path_buf();
    fs::set_permissions(&bin_dir, fs::Permissions::from_mode(0o555)).unwrap();
    // Root ignores directory permissions; nothing to prove then.
    if fs::write(bin_dir.join("probe"), b"").is_ok() {
        fs::set_permissions(&bin_dir, fs::Permissions::from_mode(0o755)).unwrap();
        return;
    }
    let server = serve_sitter("0.1.60", b"new", false);
    let outcome = updater(&f.paths, &server)
        .self_update(&f.exe, "0.1.51")
        .unwrap();
    fs::set_permissions(&bin_dir, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(outcome, SelfUpdateOutcome::Skipped(SkipReason::NotWritable));
    assert_eq!(fs::read(&f.exe).unwrap(), b"old sitter");
    assert_eq!(server.archive_hits.load(Ordering::SeqCst), 0);
}

#[test]
fn package_managed_installs_only_report_a_newer_release() {
    for kind in [InstallKind::Homebrew, InstallKind::SystemPackage] {
        let f = fixture();
        let server = serve_sitter("0.1.60", b"new", false);
        let updater = updater(&f.paths, &server);
        let outcome = updater.self_update_as(&f.exe, "0.1.51", kind).unwrap();
        assert_eq!(
            outcome,
            SelfUpdateOutcome::ManagedUpdateAvailable {
                version: "0.1.60".into(),
                kind,
            }
        );
        let outcome = updater.self_update_as(&f.exe, "0.1.60", kind).unwrap();
        assert_eq!(
            outcome,
            SelfUpdateOutcome::AlreadyCurrent {
                version: "0.1.60".into()
            }
        );
        assert_eq!(fs::read(&f.exe).unwrap(), b"old sitter");
        assert_eq!(server.archive_hits.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn dev_builds_skip_without_network() {
    let f = fixture();
    let updater = Updater::with_base_url(f.paths.clone(), "http://127.0.0.1:9").unwrap();
    let outcome = updater
        .self_update_as(&f.exe, "0.1.51", InstallKind::DevBuild)
        .unwrap();
    assert_eq!(outcome, SelfUpdateOutcome::Skipped(SkipReason::DevBuild));
}

#[test]
fn install_kinds() {
    for (path, kind) in [
        (
            "/opt/homebrew/Cellar/intentd/0.1.51/bin/intentd",
            InstallKind::Homebrew,
        ),
        (
            "/usr/local/Cellar/intentd/0.1.51/bin/intentd",
            InstallKind::Homebrew,
        ),
        (
            "/home/linuxbrew/.linuxbrew/Cellar/intentd/0.1.51/bin/intentd",
            InstallKind::Homebrew,
        ),
        ("/usr/bin/intentd", InstallKind::SystemPackage),
        ("/usr/local/bin/intentd", InstallKind::SelfManaged),
        ("/home/u/.local/bin/intentd", InstallKind::SelfManaged),
        (
            "/home/u/src/intentd/target/release/intentd",
            InstallKind::DevBuild,
        ),
        (
            "/home/u/src/intentd/target/x86_64-unknown-linux-musl/debug/intentd",
            InstallKind::DevBuild,
        ),
        (
            "/home/u/src/intentd/target/debug/deps/intentd-0123abcd",
            InstallKind::DevBuild,
        ),
        (
            "/home/u/src/intentd/target/release/examples/intentd",
            InstallKind::DevBuild,
        ),
        ("/home/u/target/intentd", InstallKind::SelfManaged),
        ("/home/u/deps/intentd", InstallKind::SelfManaged),
    ] {
        assert_eq!(classify(Path::new(path)), kind, "{path}");
    }
}

#[test]
fn env_opt_out_values() {
    for (value, out) in [
        (None, false),
        (Some("1"), false),
        (Some("true"), false),
        (Some("0"), true),
        (Some("false"), true),
        (Some("off"), true),
        (Some("no"), true),
    ] {
        assert_eq!(opted_out(value), out, "{value:?}");
    }
}
