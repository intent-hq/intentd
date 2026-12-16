//! Integration tests for the update engine against a local HTTP fixture
//! server (127.0.0.1 only — no real network access).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::thread;

use sha2::{Digest, Sha256};

use intentd_sitter::cli::Channel;
use intentd_sitter::manifest::TARGET_TRIPLE;
use intentd_sitter::paths::{SitterPaths, DAEMON_BIN_NAME};
use intentd_sitter::state::{self, SitterState};
use intentd_sitter::telemetry::{CheckTrigger, InstallSource, UpdateEndpoint};
use intentd_sitter::updater::{UpdateError, UpdateOutcome, Updater};

/// Minimal single-purpose HTTP/1.1 fixture server: serves a fixed
/// path → body map, closing each connection after one response.
fn serve(routes: HashMap<String, Vec<u8>>) -> String {
    serve_on(TcpListener::bind("127.0.0.1:0").unwrap(), routes)
}

fn handle(mut stream: TcpStream, routes: &HashMap<String, Vec<u8>>) {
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

/// A `.tar.xz` archive holding `intentd-<triple>/intentd[.exe]` — the same
/// layout cargo-dist produces for unix targets.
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
    // Modern release fixtures include the sidecar required before activation.
    for (name, contents) in [
        (
            if cfg!(windows) {
                "tailcat.exe"
            } else {
                "tailcat"
            },
            b"sidecar".as_slice(),
        ),
        ("tailcat.LICENSE", b"license".as_slice()),
    ] {
        let mut header = tar::Header::new_gnu();
        header.set_size(contents.len() as u64);
        header.set_mode(0o755);
        header.set_cksum();
        builder
            .append_data(
                &mut header,
                format!("intentd-{TARGET_TRIPLE}/libexec/{name}"),
                contents,
            )
            .unwrap();
    }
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

/// Schema-v1 manifest with a single platform entry for this build's triple.
fn manifest_json(version: &str, base_url: &str, asset: &str, sha256: &str) -> Vec<u8> {
    serde_json::json!({
        "schema": 1,
        "channel": "stable",
        "version": version,
        "tag": format!("v{version}"),
        "published_at": "2026-07-21T00:00:00Z",
        "platforms": {
            TARGET_TRIPLE: {
                "asset": asset,
                "url": format!("{base_url}/{asset}"),
                "sha256": sha256,
            }
        }
    })
    .to_string()
    .into_bytes()
}

/// Serve a manifest for `version` (on the stable channel) plus its archive.
/// Returns the base URL. `tamper_sha` swaps in a wrong digest.
fn serve_release(version: &str, bin_contents: &[u8], tamper_sha: bool) -> String {
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let archive = make_tar_xz(bin_contents);
    let sha = if tamper_sha {
        sha256_hex(b"something else entirely")
    } else {
        sha256_hex(&archive)
    };

    // The manifest embeds absolute archive URLs, so learn the bound address
    // first, then register routes against it. The same listener is handed to
    // the server thread — dropping and rebinding by address (the previous
    // approach) left a window where a parallel test could bind the port
    // (intent-hq/monorepo#1211).
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let mut routes = HashMap::new();
    routes.insert(
        "/channel-stable/stable.json".to_string(),
        manifest_json(version, &base_url, &asset, &sha),
    );
    routes.insert(format!("/{asset}"), archive);
    serve_on(listener, routes)
}

/// Serve `routes` on an already-bound listener; returns its base URL.
fn serve_on(listener: TcpListener, routes: HashMap<String, Vec<u8>>) -> String {
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let routes = Arc::new(routes);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let routes = Arc::clone(&routes);
            thread::spawn(move || handle(stream, &routes));
        }
    });
    base_url
}

fn paths_in(dir: &Path) -> SitterPaths {
    SitterPaths::from_data_dir(dir)
}

fn preinstall_complete(paths: &SitterPaths, version: &str, channel: Channel) {
    preinstall(paths, version, channel);
    let libexec = paths.versions_dir.join(version).join("libexec");
    fs::create_dir_all(&libexec).unwrap();
    let tailcat = libexec.join(if cfg!(windows) {
        "tailcat.exe"
    } else {
        "tailcat"
    });
    fs::write(&tailcat, b"sidecar").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&tailcat, fs::Permissions::from_mode(0o755)).unwrap();
    }
    fs::write(libexec.join("tailcat.LICENSE"), b"license").unwrap();
}

fn preinstall(paths: &SitterPaths, version: &str, channel: Channel) {
    let bin = paths.daemon_binary(version);
    fs::create_dir_all(bin.parent().unwrap()).unwrap();
    fs::write(&bin, format!("fake daemon {version}")).unwrap();
    let state = SitterState {
        channel,
        current_version: Some(version.to_string()),
        ..SitterState::default()
    };
    state::save(&paths.state_path, &state).unwrap();
}

fn installed_versions(paths: &SitterPaths) -> Vec<String> {
    let mut versions: Vec<String> = fs::read_dir(&paths.versions_dir)
        .map(|entries| {
            entries
                .flatten()
                .filter_map(|e| e.file_name().to_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    versions.sort();
    versions
}

#[test]
fn happy_path_downloads_verifies_installs_and_updates_state() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let base_url = serve_release("0.2.0", b"#!/bin/sh\necho fake daemon 0.2.0\n", false);

    let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
    let outcome = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap();
    assert_eq!(
        outcome,
        UpdateOutcome::Installed {
            version: "0.2.0".to_string(),
            previous: None,
        }
    );

    let bin = paths.daemon_binary("0.2.0");
    assert_eq!(
        fs::read(&bin).unwrap(),
        b"#!/bin/sh\necho fake daemon 0.2.0\n"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&bin).unwrap().permissions().mode();
        assert_eq!(mode & 0o111, 0o111, "expected exec bits, got {mode:o}");
    }

    let state = state::load(&paths.state_path);
    assert_eq!(state.current_version.as_deref(), Some("0.2.0"));
    assert_eq!(state.channel, Channel::Stable);

    // In-flight download dirs are cleaned up.
    let leftovers = fs::read_dir(&paths.tmp_dir)
        .map(std::iter::Iterator::count)
        .unwrap_or_default();
    assert_eq!(leftovers, 0);
}

#[test]
fn sha256_mismatch_is_rejected_and_nothing_installed() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let base_url = serve_release("0.2.0", b"evil bytes", true);

    let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
    let err = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap_err();
    assert!(
        matches!(err, UpdateError::Sha256Mismatch { .. }),
        "expected Sha256Mismatch, got {err:?}"
    );

    assert!(installed_versions(&paths).is_empty());
    assert_eq!(state::load(&paths.state_path).current_version, None);
}

#[test]
fn invalid_manifest_version_is_rejected_and_nothing_installed() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    // Fresh install (no current version): a non-semver manifest version must
    // be rejected before it becomes a `versions/` directory name.
    let base_url = serve_release("../not-semver", b"evil bytes", false);

    let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
    let err = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap_err();
    assert!(
        matches!(err, UpdateError::InvalidManifestVersion { .. }),
        "expected InvalidManifestVersion, got {err:?}"
    );

    assert!(installed_versions(&paths).is_empty());
    assert_eq!(state::load(&paths.state_path).current_version, None);
}

#[test]
fn network_down_is_a_soft_failure() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let base_url = unreachable_base();

    let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
    let err = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap_err();
    assert!(
        matches!(err, UpdateError::Network { .. }),
        "expected Network, got {err:?}"
    );
    assert_eq!(state::load(&paths.state_path).current_version, None);
}

#[test]
fn http_error_status_is_a_soft_failure() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let base_url = serve(HashMap::new()); // every path 404s

    let updater = Updater::with_base_url(paths, &base_url).unwrap();
    let err = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap_err();
    assert!(
        matches!(err, UpdateError::HttpStatus { status, .. } if status.as_u16() == 404),
        "expected HttpStatus 404, got {err:?}"
    );
}

#[test]
fn noop_when_manifest_is_equal_or_older() {
    for manifest_version in ["0.2.0", "0.1.0"] {
        let dir = tempfile::tempdir().unwrap();
        let paths = paths_in(dir.path());
        preinstall(&paths, "0.2.0", Channel::Stable);
        let base_url = serve_release(manifest_version, b"newer bytes", false);

        let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
        let outcome = updater
            .check_and_install(Channel::Stable, CheckTrigger::Manual)
            .unwrap();
        assert_eq!(
            outcome,
            UpdateOutcome::AlreadyCurrent {
                version: "0.2.0".to_string()
            },
            "manifest {manifest_version} should be a no-op"
        );
        // The preinstalled binary is untouched.
        assert_eq!(
            fs::read(paths.daemon_binary("0.2.0")).unwrap(),
            b"fake daemon 0.2.0"
        );
    }
}

#[test]
fn reinstalls_when_state_points_at_a_missing_binary() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    // state.json says 0.2.0 but versions/ was wiped.
    let state = SitterState {
        current_version: Some("0.2.0".to_string()),
        ..SitterState::default()
    };
    state::save(&paths.state_path, &state).unwrap();
    let base_url = serve_release("0.2.0", b"restored daemon", false);

    let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
    let outcome = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap();
    assert_eq!(
        outcome,
        UpdateOutcome::Installed {
            version: "0.2.0".to_string(),
            previous: Some("0.2.0".to_string()),
        }
    );
    assert!(paths.daemon_binary("0.2.0").exists());
}

#[test]
fn channel_recovers_missing_newer_binary_from_older_release() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "1.3.0", Channel::Stable);
    fs::remove_file(paths.daemon_binary("1.3.0")).unwrap();
    let base = serve_release("1.2.0", b"recovered daemon", false);
    let updater = Updater::with_base_url(paths.clone(), base).unwrap();

    assert_eq!(
        updater
            .check_and_install(Channel::Stable, CheckTrigger::Manual)
            .unwrap(),
        UpdateOutcome::Installed {
            version: "1.2.0".into(),
            previous: Some("1.3.0".into()),
        }
    );
    let current = state::load(&paths.state_path).current_version.unwrap();
    assert_eq!(current, "1.2.0");
    assert_eq!(
        fs::read(paths.daemon_binary(&current)).unwrap(),
        b"recovered daemon"
    );
}

#[test]
fn unknown_manifest_schema_is_a_soft_failure() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let mut routes = HashMap::new();
    routes.insert(
        "/channel-stable/stable.json".to_string(),
        br#"{"schema": 2, "shape": "of things to come"}"#.to_vec(),
    );
    let base_url = serve(routes);

    let updater = Updater::with_base_url(paths, &base_url).unwrap();
    let err = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap_err();
    assert!(
        matches!(err, UpdateError::Manifest(_)),
        "expected Manifest, got {err:?}"
    );
}

#[test]
fn missing_platform_entry_is_a_soft_failure() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let mut routes = HashMap::new();
    routes.insert(
        "/channel-stable/stable.json".to_string(),
        br#"{"schema": 1, "version": "0.2.0", "platforms": {}}"#.to_vec(),
    );
    let base_url = serve(routes);

    let updater = Updater::with_base_url(paths, &base_url).unwrap();
    let err = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap_err();
    assert!(
        matches!(err, UpdateError::NoPlatformEntry { .. }),
        "expected NoPlatformEntry, got {err:?}"
    );
}

#[test]
fn omitted_platform_keeps_installed_daemon_and_state_without_architecture_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "0.1.0", Channel::Stable);
    let previous_state = fs::read(&paths.state_path).unwrap();
    let previous_binary = fs::read(paths.daemon_binary("0.1.0")).unwrap();
    // A release for another architecture must never be installed for this one.
    // This runs on every CI host, including Intel Mac when available.
    let other_target = if TARGET_TRIPLE == "aarch64-apple-darwin" {
        "x86_64-apple-darwin"
    } else {
        "aarch64-apple-darwin"
    };
    let manifest = serde_json::json!({
        "schema": 1,
        "version": "0.2.0",
        "platforms": {
            other_target: {
                "asset": format!("intentd-{other_target}.tar.xz"),
                "url": "http://127.0.0.1:1/must-not-download",
                "sha256": "0".repeat(64),
            }
        }
    });
    let base_url = serve(HashMap::from([(
        "/channel-stable/stable.json".to_string(),
        manifest.to_string().into_bytes(),
    )]));
    let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
    assert!(matches!(
        updater.check_and_install(Channel::Stable, CheckTrigger::Manual),
        Err(UpdateError::NoPlatformEntry { .. })
    ));
    assert_eq!(fs::read(&paths.state_path).unwrap(), previous_state);
    assert_eq!(
        fs::read(paths.daemon_binary("0.1.0")).unwrap(),
        previous_binary
    );
    assert!(!paths.daemon_binary("0.2.0").exists());
}

#[test]
fn prune_keeps_current_and_one_previous_version() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    // Two older versions on disk; 0.2.0 is current.
    preinstall(&paths, "0.1.0", Channel::Stable);
    preinstall(&paths, "0.2.0", Channel::Stable);
    let base_url = serve_release("0.3.0", b"daemon 0.3.0", false);

    let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
    let outcome = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap();
    assert_eq!(
        outcome,
        UpdateOutcome::Installed {
            version: "0.3.0".to_string(),
            previous: Some("0.2.0".to_string()),
        }
    );

    assert_eq!(installed_versions(&paths), vec!["0.2.0", "0.3.0"]);
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.3.0")
    );
}

/// A base URL whose port refuses requests (network down).
///
/// The listener stays bound for the life of the process and a detached
/// thread accepts each connection and immediately drops it, so the updater's
/// fetch deterministically fails. Binding and then dropping the listener
/// (the previous approach) released the ephemeral port back to the OS, which
/// could reassign it to a sibling test's fixture server before the updater
/// connected — turning the "dead" URL into a live one under parallel test
/// load (intent-hq/monorepo#1211).
fn unreachable_base() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        for stream in listener.incoming() {
            drop(stream);
        }
    });
    base_url
}

#[test]
fn primary_base_is_preferred_when_both_bases_serve() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let primary = serve_release("0.3.0", b"daemon from primary", false);
    let fallback = serve_release("0.2.0", b"daemon from fallback", false);

    let updater = Updater::with_base_urls(paths.clone(), [primary, fallback]).unwrap();
    let outcome = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap();
    assert_eq!(
        outcome,
        UpdateOutcome::Installed {
            version: "0.3.0".to_string(),
            previous: None,
        }
    );
    assert_eq!(
        fs::read(paths.daemon_binary("0.3.0")).unwrap(),
        b"daemon from primary"
    );
}

#[test]
fn falls_back_to_second_base_when_primary_manifest_fetch_fails() {
    let unparseable = HashMap::from([(
        "/channel-stable/stable.json".to_string(),
        b"not json".to_vec(),
    )]);
    let cases = [
        ("404", serve(HashMap::new())),
        ("connection reset", unreachable_base()),
        ("unparseable manifest", serve(unparseable)),
    ];
    for (case, primary) in cases {
        let dir = tempfile::tempdir().unwrap();
        let paths = paths_in(dir.path());
        let fallback = serve_release("0.2.0", b"daemon from fallback", false);

        let updater = Updater::with_base_urls(paths.clone(), [primary, fallback]).unwrap();
        let outcome = updater
            .check_and_install(Channel::Stable, CheckTrigger::Manual)
            .unwrap();
        assert_eq!(
            outcome,
            UpdateOutcome::Installed {
                version: "0.2.0".to_string(),
                previous: None,
            },
            "case: {case}"
        );
        assert_eq!(
            fs::read(paths.daemon_binary("0.2.0")).unwrap(),
            b"daemon from fallback",
            "case: {case}"
        );
    }
}

#[test]
fn all_bases_failing_reports_the_last_error() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let primary = serve(HashMap::new());
    let fallback = serve(HashMap::new());

    let updater = Updater::with_base_urls(paths.clone(), [primary, fallback.clone()]).unwrap();
    let err = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap_err();
    match err {
        UpdateError::HttpStatus { url, status } => {
            assert_eq!(status.as_u16(), 404);
            assert!(
                url.starts_with(&fallback),
                "expected the last error to come from the fallback base, got {url}"
            );
        }
        other => panic!("expected HttpStatus, got {other:?}"),
    }
    assert!(installed_versions(&paths).is_empty());
    assert_eq!(state::load(&paths.state_path).current_version, None);
}

#[test]
fn empty_base_url_list_is_a_soft_error() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let Err(err) = Updater::with_base_urls(paths, Vec::<String>::new()) else {
        panic!("expected an error for an empty base URL list")
    };
    assert!(
        matches!(err, UpdateError::NoBaseUrls),
        "expected NoBaseUrls, got {err:?}"
    );
}

/// Serve a release for `version` whose archive download triggers
/// `on_archive_request` (once, before the response bytes are sent) — used to
/// interleave a concurrent install mid-download deterministically.
fn serve_release_with_archive_hook(
    version: &str,
    bin_contents: &[u8],
    on_archive_request: impl FnOnce() + Send + 'static,
) -> String {
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let archive = make_tar_xz(bin_contents);
    let sha = sha256_hex(&archive);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let manifest = manifest_json(version, &base_url, &asset, &sha);
    let archive_path = format!("/{asset}");
    let exact_archive_path = format!("/v{version}/{asset}");
    let exact_checksum_path = format!("{exact_archive_path}.sha256");
    let checksum = format!("{sha}  {asset}\n").into_bytes();

    let hook = std::sync::Mutex::new(Some(on_archive_request));
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).is_err() {
                continue;
            }
            loop {
                let mut header = String::new();
                match reader.read_line(&mut header) {
                    Ok(_) if header != "\r\n" && !header.is_empty() => {}
                    _ => break,
                }
            }
            let path = request_line.split_whitespace().nth(1).unwrap_or("/");
            let (status, body) = if path == "/channel-stable/stable.json" {
                ("200 OK", manifest.clone())
            } else if path == exact_checksum_path {
                ("200 OK", checksum.clone())
            } else if path == archive_path || path == exact_archive_path {
                let hook = hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
                ("200 OK", archive.clone())
            } else {
                ("404 Not Found", b"not found".to_vec())
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(&body);
        }
    });
    base_url
}

#[test]
fn losing_an_install_race_keeps_the_concurrent_winners_state() {
    // A concurrent updater (the serve-mode sitter's periodic check) installs
    // 0.3.0 while this check_and_install of 0.2.0 is mid-download: the state
    // write must yield to the newer winner instead of activating a downgrade.
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "0.1.0", Channel::Stable);

    let winner_paths = paths.clone();
    let base_url = serve_release_with_archive_hook("0.2.0", b"slow daemon 0.2.0", move || {
        preinstall(&winner_paths, "0.3.0", Channel::Stable);
    });

    let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
    let outcome = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap();
    assert_eq!(
        outcome,
        UpdateOutcome::AlreadyCurrent {
            version: "0.3.0".to_string()
        },
        "the older invocation must lose the race, not overwrite the winner"
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.3.0"),
        "state.json must keep the concurrent winner's version"
    );
}

#[test]
fn force_install_still_overwrites_a_concurrent_newer_install() {
    // force_install is the explicit downgrade path (`sitter channel
    // <value> --redownload`): the race guard must not apply to it.
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "0.1.0", Channel::Stable);

    let winner_paths = paths.clone();
    let base_url = serve_release_with_archive_hook("0.2.0", b"forced daemon 0.2.0", move || {
        preinstall(&winner_paths, "0.3.0", Channel::Stable);
    });

    let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
    let outcome = updater
        .force_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap();
    assert_eq!(
        outcome,
        UpdateOutcome::Installed {
            version: "0.2.0".to_string(),
            previous: Some("0.3.0".to_string()),
        }
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );
}

#[test]
fn with_base_url_means_exactly_one_base_and_never_falls_back() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let base_url = serve(HashMap::new());

    let updater = Updater::with_base_url(paths.clone(), &base_url).unwrap();
    let err = updater
        .check_and_install(Channel::Stable, CheckTrigger::Manual)
        .unwrap_err();
    match err {
        UpdateError::HttpStatus { url, status } => {
            assert_eq!(status.as_u16(), 404);
            assert!(
                url.starts_with(&base_url),
                "expected the error to come from the single configured base, got {url}"
            );
        }
        other => panic!("expected HttpStatus, got {other:?}"),
    }
    assert!(installed_versions(&paths).is_empty());
}

fn serve_exact_release(target: &str, tamper: bool) -> String {
    let archive = make_tar_xz(b"fixed release daemon");
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let hash = if tamper {
        "0".repeat(64)
    } else {
        sha256_hex(&archive)
    };
    serve(HashMap::from([
        (format!("/v{target}/{asset}"), archive),
        (
            format!("/v{target}/{asset}.sha256"),
            format!("{hash}  {asset}\n").into_bytes(),
        ),
    ]))
}

#[test]
fn exact_install_uses_fixed_release_and_preserves_channel() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "1.0.0", Channel::Beta);
    let base = serve_exact_release("1.2.0", false);
    let updater = Updater::with_base_url(paths.clone(), base).unwrap();
    assert_eq!(
        updater.install_exact("1.2.0", "1.0.0").unwrap(),
        UpdateOutcome::Installed {
            version: "1.2.0".into(),
            previous: Some("1.0.0".into())
        }
    );
    assert_eq!(state::load(&paths.state_path).channel, Channel::Beta);
    assert_eq!(
        fs::read(paths.daemon_binary("1.2.0")).unwrap(),
        b"fixed release daemon"
    );
    assert_eq!(
        updater.install_exact("1.1.0", "1.0.0").unwrap(),
        UpdateOutcome::AlreadyCurrent {
            version: "1.2.0".into(),
        }
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("1.2.0")
    );
    assert!(!paths.daemon_binary("1.1.0").exists());
}

#[test]
fn exact_hash_failure_and_invalid_targets_leave_install_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "1.0.0", Channel::Alpha);
    let before = fs::read(&paths.state_path).unwrap();
    let updater =
        Updater::with_base_url(paths.clone(), serve_exact_release("1.2.0", true)).unwrap();
    assert!(matches!(
        updater.install_exact("1.2.0", "1.0.0"),
        Err(UpdateError::Sha256Mismatch { .. })
    ));
    for target in [
        "../1.2.0",
        "v1.2.0",
        "1.2.0+build",
        "1.2.0;id",
        "01.2.0",
        "1.2.0-01",
        "0.9.0",
    ] {
        assert!(updater.install_exact(target, "1.0.0").is_err(), "{target}");
    }
    assert_eq!(fs::read(&paths.state_path).unwrap(), before);
    assert!(!paths.daemon_binary("1.2.0").exists());
}

#[test]
fn exact_install_accepts_comparison_versions_with_build_metadata() {
    for installed in ["1.0.0+channel.build", "1.2.0+channel.build"] {
        let dir = tempfile::tempdir().unwrap();
        let paths = paths_in(dir.path());
        preinstall(&paths, installed, Channel::Beta);
        let updater =
            Updater::with_base_url(paths.clone(), serve_exact_release("1.2.0", false)).unwrap();

        assert!(matches!(
            updater
                .install_exact("1.2.0", "1.0.0+running.build")
                .unwrap(),
            UpdateOutcome::Installed { .. }
        ));
        assert_eq!(
            state::load(&paths.state_path).current_version.as_deref(),
            Some("1.2.0")
        );
        assert!(paths.daemon_binary("1.2.0").exists());
        assert!(updater
            .install_exact("1.3.0+target.build", "1.2.0")
            .is_err());
        assert!(updater
            .install_exact("1.1.0", "1.2.0+running.build")
            .is_err());
        assert_eq!(
            updater
                .install_exact("1.1.0", "1.0.0+running.build")
                .unwrap(),
            UpdateOutcome::AlreadyCurrent {
                version: "1.2.0".into(),
            }
        );
    }
}

#[test]
fn exact_install_preserves_a_concurrent_channel_selection() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "1.0.0", Channel::Stable);
    let concurrent = paths.clone();
    let base = serve_release_with_archive_hook("1.2.0", b"exact daemon", move || {
        let _lock = state::lock(&concurrent.state_path).unwrap();
        preinstall(&concurrent, "1.1.0", Channel::Beta);
    });
    let updater = Updater::with_base_url(paths.clone(), base).unwrap();

    assert!(matches!(
        updater.install_exact("1.2.0", "1.0.0").unwrap(),
        UpdateOutcome::Installed { .. }
    ));
    let state = state::load(&paths.state_path);
    assert_eq!(state.channel, Channel::Beta);
    assert_eq!(state.current_version.as_deref(), Some("1.2.0"));
    assert_eq!(
        fs::read(paths.daemon_binary("1.2.0")).unwrap(),
        b"exact daemon"
    );
}

#[test]
fn exact_install_rejects_missing_newer_recorded_version() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "1.3.0", Channel::Stable);
    fs::remove_file(paths.daemon_binary("1.3.0")).unwrap();
    let before = fs::read(&paths.state_path).unwrap();
    let updater =
        Updater::with_base_url(paths.clone(), serve_exact_release("1.2.0", false)).unwrap();

    assert!(matches!(
        updater.install_exact("1.2.0", "1.0.0"),
        Err(UpdateError::ExactVersion(_))
    ));
    assert_eq!(fs::read(&paths.state_path).unwrap(), before);
    assert!(!paths.daemon_binary("1.2.0").exists());
}

#[test]
fn exact_install_rejects_concurrent_newer_state_even_with_missing_binary() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "1.0.0", Channel::Stable);
    let winner = paths.clone();
    let base = serve_release_with_archive_hook("1.2.0", b"losing exact version", move || {
        let _lock = state::lock(&winner.state_path).unwrap();
        preinstall(&winner, "1.3.0", Channel::Stable);
        fs::remove_file(winner.daemon_binary("1.3.0")).unwrap();
    });
    let updater = Updater::with_base_url(paths.clone(), base).unwrap();

    assert!(matches!(
        updater.install_exact("1.2.0", "1.0.0"),
        Err(UpdateError::ExactVersion(_))
    ));
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("1.3.0")
    );
    assert!(!paths.daemon_binary("1.2.0").exists());
}

#[test]
fn exact_install_preserves_a_complete_concurrent_newer_winner_without_downgrading() {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "1.0.0", Channel::Stable);
    let winner = paths.clone();
    let base = serve_release_with_archive_hook("1.2.0", b"losing exact version", move || {
        let _lock = state::lock(&winner.state_path).unwrap();
        preinstall_complete(&winner, "1.3.0", Channel::Stable);
    });
    let updater = Updater::with_base_url(paths.clone(), base).unwrap();
    assert_eq!(
        updater.install_exact("1.2.0", "1.0.0").unwrap(),
        UpdateOutcome::AlreadyCurrent {
            version: "1.3.0".into(),
        }
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("1.3.0")
    );
    assert!(paths.daemon_binary("1.3.0").exists());
    assert!(!paths.daemon_binary("1.2.0").exists());
}

// ---- update-check endpoint (updates.intentapp.dev) → GitHub fallback ----

/// How the stub update-check endpoint answers.
#[derive(Clone)]
enum Endpoint {
    NotFound,
    /// Never answers: holds the connection until the client gives up and
    /// closes it, so only the client's own timeout can end the request.
    Slow,
    /// 302 to `Location`.
    Redirect(String),
    /// 200 with a manifest body: a proxying (compromised) endpoint.
    Serve(Vec<u8>),
}

/// `(request target, User-Agent)` per request the stub endpoint received.
type RequestLog = Arc<std::sync::Mutex<Vec<(String, String)>>>;

/// Stub endpoint recording each request's target and `User-Agent`.
fn serve_endpoint(behaviour: Endpoint) -> (String, RequestLog) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let behaviour = behaviour.clone();
            let log = Arc::clone(&log);
            thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                if reader.read_line(&mut request_line).is_err() {
                    return;
                }
                let mut user_agent = String::new();
                loop {
                    let mut header = String::new();
                    match reader.read_line(&mut header) {
                        Ok(_) if header != "\r\n" && !header.is_empty() => {
                            if let Some((name, value)) = header.split_once(':') {
                                if name.eq_ignore_ascii_case("user-agent") {
                                    user_agent = value.trim().to_string();
                                }
                            }
                        }
                        _ => break,
                    }
                }
                let target = request_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .to_string();
                log.lock().unwrap().push((target, user_agent));
                let (head, body) = match behaviour {
                    Endpoint::NotFound => ("404 Not Found".to_string(), b"nope".to_vec()),
                    Endpoint::Slow => {
                        let _ = std::io::copy(&mut reader, &mut std::io::sink());
                        return;
                    }
                    Endpoint::Redirect(location) => {
                        (format!("302 Found\r\nLocation: {location}"), Vec::new())
                    }
                    Endpoint::Serve(body) => ("200 OK".to_string(), body),
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 {head}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(&body);
            });
        }
    });
    (base_url, seen)
}

fn endpoint(base_url: &str) -> UpdateEndpoint {
    UpdateEndpoint {
        base_url: base_url.to_string(),
        install_source: InstallSource::Script,
        timeout: std::time::Duration::from_millis(500),
    }
}

/// Run one check with `endpoint_url` in front of a local GitHub stand-in
/// serving 0.2.0.
fn install_with_endpoint(
    endpoint_url: &str,
    trigger: CheckTrigger,
) -> (tempfile::TempDir, SitterPaths, UpdateOutcome) {
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let github = serve_release("0.2.0", b"fake daemon 0.2.0", false);
    let updater = Updater::with_base_url(paths.clone(), &github)
        .unwrap()
        .with_update_endpoint(Some(endpoint(endpoint_url)));
    let outcome = updater.check_and_install(Channel::Stable, trigger).unwrap();
    (dir, paths, outcome)
}

#[track_caller]
fn assert_installed_from_github(outcome: &UpdateOutcome, paths: &SitterPaths) {
    assert_eq!(
        *outcome,
        UpdateOutcome::Installed {
            version: "0.2.0".to_string(),
            previous: None,
        }
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );
}

#[test]
fn endpoint_down_installs_from_github_fallback() {
    let (_dir, paths, outcome) = install_with_endpoint("http://127.0.0.1:1", CheckTrigger::Daily);
    assert_installed_from_github(&outcome, &paths);
    // A failed endpoint check is not recorded as today's check.
    assert_eq!(state::load(&paths.state_path).last_check_day, None);
}

#[test]
fn endpoint_404_installs_from_github_fallback() {
    let (url, seen) = serve_endpoint(Endpoint::NotFound);
    let (_dir, paths, outcome) = install_with_endpoint(&url, CheckTrigger::Idle);
    assert_installed_from_github(&outcome, &paths);
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[test]
fn slow_endpoint_installs_from_github_fallback() {
    let (url, seen) = serve_endpoint(Endpoint::Slow);
    // The endpoint never answers, so the check can only reach the GitHub
    // fallback through the endpoint timeout; without one it hangs here.
    let (done, installed) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(install_with_endpoint(&url, CheckTrigger::Daily));
    });
    let (_dir, paths, outcome) = installed
        .recv_timeout(intentd_test_support::test_timeout(
            std::time::Duration::from_secs(30),
        ))
        .expect("the endpoint timeout never cut the stalled request short");
    assert_installed_from_github(&outcome, &paths);
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[test]
fn endpoint_request_carries_only_allowlisted_params_and_user_agent() {
    let (url, seen) = serve_endpoint(Endpoint::NotFound);
    let (_dir, paths, _) = install_with_endpoint(&url, CheckTrigger::Manual);
    let seen = seen.lock().unwrap();
    let (target, user_agent) = &seen[0];
    assert_eq!(
        *target,
        format!(
            "/channel/stable.json?p={TARGET_TRIPLE}&v={}&src=script&k=manual&d=1&w=1&m=1&i=1&a=0d",
            env!("CARGO_PKG_VERSION")
        )
    );
    assert_eq!(
        *user_agent,
        format!(
            "intentd-sitter/{} ({TARGET_TRIPLE})",
            env!("CARGO_PKG_VERSION")
        )
    );
    let state = state::load(&paths.state_path);
    assert_eq!(state.last_check_day, None);
    assert_eq!(state.last_week, None);
    assert_eq!(state.last_month, None);
}

/// The query of the `n`th request the stub endpoint received.
fn query_of(seen: &RequestLog, n: usize) -> String {
    let seen = seen.lock().unwrap();
    seen[n].0.split_once('?').unwrap().1.to_string()
}

#[test]
fn fresh_install_keeps_install_flag_until_a_check_succeeds() {
    let (url, seen) = serve_endpoint(Endpoint::NotFound);
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    let github = serve_release("0.2.0", b"fake daemon 0.2.0", false);
    let updater = Updater::with_base_url(paths.clone(), &github)
        .unwrap()
        .with_update_endpoint(Some(endpoint(&url)));
    updater
        .check_and_install(Channel::Stable, CheckTrigger::Startup)
        .unwrap();
    // The first-seen date is recorded up front as a fresh install, so the
    // GitHub fallback installing a daemon does not turn it into an upgrade.
    let state = state::load(&paths.state_path);
    assert!(state.first_seen_day.is_some());
    assert!(!state.first_seen_estimated);
    assert_eq!(state.current_version.as_deref(), Some("0.2.0"));
    updater
        .check_and_install(Channel::Stable, CheckTrigger::Daily)
        .unwrap();
    // The failed endpoint check advanced nothing: the retry carries the
    // same flags.
    assert!(query_of(&seen, 0).ends_with("&d=1&w=1&m=1&i=1&a=0d"));
    assert!(query_of(&seen, 1).ends_with("&d=1&w=1&m=1&i=1&a=0d"));
    let state = state::load(&paths.state_path);
    assert_eq!(state.last_week, None);
    assert_eq!(state.last_month, None);
}

#[test]
fn upgraded_install_is_estimated_and_never_sends_install() {
    let (url, seen) = serve_endpoint(Endpoint::NotFound);
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    preinstall(&paths, "0.1.0", Channel::Stable);
    let github = serve_release("0.2.0", b"fake daemon 0.2.0", false);
    let updater = Updater::with_base_url(paths.clone(), &github)
        .unwrap()
        .with_update_endpoint(Some(endpoint(&url)));
    updater
        .check_and_install(Channel::Stable, CheckTrigger::Daily)
        .unwrap();
    // The sitter dir was created just now, so the estimate is today.
    assert!(query_of(&seen, 0).ends_with("&d=1&w=1&m=1&i=0&a=0d"));
    let state = state::load(&paths.state_path);
    assert!(state.first_seen_estimated);
    assert!(state.first_seen_day.is_some());
}

#[test]
fn endpoint_redirect_to_another_host_falls_back_to_github() {
    // Even a redirect to a server that serves a valid manifest is refused
    // unless it is the official GitHub channel asset.
    let decoy = serve_release("9.9.9", b"decoy daemon", false);
    let (url, seen) = serve_endpoint(Endpoint::Redirect(format!(
        "{decoy}/channel-stable/stable.json"
    )));
    let (_dir, paths, outcome) = install_with_endpoint(&url, CheckTrigger::Daily);
    assert_installed_from_github(&outcome, &paths);
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[test]
fn endpoint_redirect_to_another_repo_or_channel_falls_back_to_github() {
    for location in [
        "https://github.com/intent-hq/cloudlands-releases/releases/download/channel-stable/stable.json",
        "https://github.com/intent-hq/intentd-releases/releases/download/channel-alpha/alpha.json",
        "https://evil.example/channel-stable/stable.json",
    ] {
        let (url, seen) = serve_endpoint(Endpoint::Redirect(location.to_string()));
        let (_dir, paths, outcome) = install_with_endpoint(&url, CheckTrigger::Daily);
        assert_installed_from_github(&outcome, &paths);
        assert_eq!(seen.lock().unwrap().len(), 1, "{location}");
    }
}

#[test]
fn endpoint_serving_a_manifest_itself_is_refused() {
    // A compromised endpoint answering 200 with its own manifest (pointing
    // at its own archive) must never be installed from.
    let decoy = serve_release("9.9.9", b"decoy daemon", false);
    let body = http_get(&format!("{decoy}/channel-stable/stable.json"));
    let (url, _) = serve_endpoint(Endpoint::Serve(body));
    let (_dir, paths, outcome) = install_with_endpoint(&url, CheckTrigger::Daily);
    assert_installed_from_github(&outcome, &paths);
}

#[test]
fn config_opt_out_skips_the_endpoint() {
    let (url, seen) = serve_endpoint(Endpoint::NotFound);
    let dir = tempfile::tempdir().unwrap();
    let paths = paths_in(dir.path());
    fs::create_dir_all(paths.config_path.parent().unwrap()).unwrap();
    fs::write(&paths.config_path, "telemetry = false\n").unwrap();
    let github = serve_release("0.2.0", b"fake daemon 0.2.0", false);
    let updater = Updater::with_base_url(paths.clone(), &github)
        .unwrap()
        .with_update_endpoint(Some(endpoint(&url)));
    let outcome = updater
        .check_and_install(Channel::Stable, CheckTrigger::Daily)
        .unwrap();
    assert_installed_from_github(&outcome, &paths);
    assert!(seen.lock().unwrap().is_empty());
}

/// Plain HTTP GET of a local fixture URL (body only).
fn http_get(url: &str) -> Vec<u8> {
    let rest = url.strip_prefix("http://").unwrap();
    let (host, path) = rest.split_once('/').unwrap();
    let mut stream = TcpStream::connect(host).unwrap();
    write!(
        stream,
        "GET /{path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = Vec::new();
    std::io::Read::read_to_end(&mut stream, &mut response).unwrap();
    let split = response.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    response[split + 4..].to_vec()
}
