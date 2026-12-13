//! Shared cached version prerequisite for npx-backed adapter launches.

use std::path::Path;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use intent_core::{Error, Result};

use crate::discovery_cache::BinaryProbeCache;

/// Check the selected npx before spawning, keeping the bounded subprocess
/// probe off the async runtime. Persistent callers skip this for live children.
pub(crate) async fn check_npx_version(npx: &Path) -> Result<()> {
    let npx = npx.to_path_buf();
    tokio::task::spawn_blocking(move || {
        guard_npx_version(&npx, intent_providers::find_node().as_deref())
    })
    .await
    .map_err(|e| Error::Internal(format!("npx version probe task failed: {e}")))?
}

/// Spawn-time npx version guard (intent-hq/intent#5725): reject an `npx`
/// whose npm is older than [`intent_providers::NPX_MIN_NPM_VERSION`] with a
/// user-facing `InvalidInput` naming the stale npx, the detected `node`, and
/// the remedy — npm 6's npx rejects `npx -y <pkg>` outright, so the spawn
/// would otherwise retry three times and surface only "agent stdout closed".
/// Permissive when the probe fails or its output does not parse (same policy
/// as the pi/auggie gates). Blocking (subprocess), so async callers use
/// [`check_npx_version`] to run it off the runtime.
pub(crate) fn guard_npx_version(npx: &Path, node: Option<&Path>) -> Result<()> {
    let gate = intent_providers::npx_gate(&probe_npx_version_cached(npx));
    match intent_providers::stale_npx_reason(&gate, npx, node) {
        Some(reason) => {
            tracing::warn!(
                npx_path = ?npx,
                node_path = ?node,
                gate = ?gate,
                "rejecting stale npx before spawn"
            );
            Err(Error::InvalidInput(reason))
        }
        None => Ok(()),
    }
}

/// How long a memoized `npx --version` verdict stays valid without a
/// re-probe. A replacement that preserves every fingerprint field is
/// re-checked after this at the latest, so a repaired installation is never
/// rejected for the rest of the daemon's lifetime.
const NPX_PROBE_TTL: Duration = Duration::from_secs(5 * 60);

fn cache() -> &'static BinaryProbeCache<intent_providers::PiCliProbe> {
    static CACHE: OnceLock<BinaryProbeCache<intent_providers::PiCliProbe>> = OnceLock::new();
    CACHE.get_or_init(BinaryProbeCache::new)
}

/// Cached `npx --version` output shared by `host.providerDiscovery` and the
/// spawn-time npx guard.
pub(crate) fn probe_npx_version(npx: &Path) -> Option<String> {
    match probe_npx_version_cached(npx) {
        intent_providers::PiCliProbe::Output(v) => Some(v),
        intent_providers::PiCliProbe::Missing | intent_providers::PiCliProbe::Failed => None,
    }
}

/// `npx --version` probe result memoized per npx path, single-flighted and
/// keyed on [`crate::discovery_cache::BinaryFingerprint`] with
/// [`NPX_PROBE_TTL`], so discovery and spawn share one short subprocess per
/// distinct npx binary per TTL window and a repointed/upgraded npx is
/// re-probed immediately. A failed probe is cached too — that outcome is
/// permissive, so caching it only preserves the pre-guard behaviour.
fn probe_npx_version_cached(npx: &Path) -> intent_providers::PiCliProbe {
    use intent_providers::PiCliProbe;
    cache().get_or_probe(
        npx,
        Some(NPX_PROBE_TTL),
        NPX_PROBE_TTL,
        |probe| matches!(probe, PiCliProbe::Output(_)),
        || run_npx_version_probe(npx).map_or(PiCliProbe::Failed, PiCliProbe::Output),
    )
}

/// Run `<npx> --version` with a 3s budget and return the trimmed first
/// stdout line, or `None` on spawn failure, nonzero exit, timeout, or empty
/// output (same shape as the `auggie_cli` / `pi_cli` probes). Probes with
/// the same enhanced PATH the real spawn uses so npx's `#!/usr/bin/env node`
/// shebang resolves the sibling `node`.
fn run_npx_version_probe(npx: &Path) -> Option<String> {
    use std::io::Read;
    use std::process::{Command, Stdio};

    if crate::discovery_cache::is_discovery_shutting_down() {
        return None;
    }
    let mut command = Command::new(npx);
    command
        .arg("--version")
        .env("PATH", intent_providers::enhanced_path(Some(npx)))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    // Deliberately NOT demoted like agents: a tiny probe on a 3s budget gains
    // the daemon nothing by yielding, and a CPU-starved probe would time out
    // and mark a working npx unavailable.
    let mut child = command.spawn().ok()?;

    let timeout = Duration::from_secs(3);
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    return None;
                }
                let mut output = Vec::new();
                child.stdout.take()?.read_to_end(&mut output).ok()?;
                let stdout = String::from_utf8_lossy(&output);
                let first_line = stdout.lines().next()?.trim();
                if first_line.is_empty() {
                    return None;
                }
                return Some(first_line.to_string());
            }
            Ok(None) => {
                if start.elapsed() >= timeout
                    || crate::discovery_cache::is_discovery_shutting_down()
                {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(_) => return None,
        }
    }
}

#[cfg(all(test, unix))]
mod tests;
