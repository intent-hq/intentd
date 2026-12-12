//! Pure version-gate decisions for provider CLIs (`pi`, `auggie`).
//!
//! The pinned pi-acp adapter ([`crate::config::PI_ACP_NPX_PACKAGE`]) requires
//! the `pi` CLI at [`crate::config::PI_CLI_MIN_VERSION`] or newer, and the ACP
//! agent-spawn path requires `auggie` at
//! [`crate::config::AUGGIE_CLI_MIN_VERSION`] or newer (its launch flags landed
//! in 0.7.0). The gate decisions here are pure and injectable — callers probe
//! `<cli> --version` themselves (subprocess/PATH work stays at the call site)
//! and feed the result in as a [`PiCliProbe`].
//!
//! Policy: only a confirmed-old or missing CLI gates the provider off.
//! [`PiCliGate::Unknown`] (probe failed or output unparseable) is permissive
//! so a changed `--version` format never false-negatives the provider;
//! callers log a warning instead. The auggie gate
//! ([`auggie_cli_gate`]) reuses the same probe/gate shapes so the
//! skip-and-continue spawn resolver treats an unparseable version as usable.

use std::path::Path;

use crate::config::{
    AUGGIE_CLI_MIN_VERSION, AUGGIE_CLI_REQUIREMENT, NPX_MIN_NPM_VERSION, NPX_NPM_REQUIREMENT,
    PI_ACP_NPX_PACKAGE, PI_CLI_MIN_VERSION, PI_CLI_REQUIREMENT,
};

/// A provider CLI's launch version gate: the minimum [`cli_version_gate`]
/// feeds [`pi_cli_gate`] / [`auggie_cli_gate`], and the requirement their
/// user-facing reasons name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CliVersionGate {
    /// The CLI whose `--version` is probed.
    pub command: &'static str,
    /// Lowest accepted version.
    pub min_version: &'static str,
    /// Requirement text for user-facing messages; names `min_version`.
    pub requirement: &'static str,
}

const PI_CLI_GATE: CliVersionGate = CliVersionGate {
    command: "pi",
    min_version: PI_CLI_MIN_VERSION,
    requirement: PI_CLI_REQUIREMENT,
};

const AUGGIE_CLI_GATE: CliVersionGate = CliVersionGate {
    command: "auggie",
    min_version: AUGGIE_CLI_MIN_VERSION,
    requirement: AUGGIE_CLI_REQUIREMENT,
};

/// The CLI version gate a provider's launch applies, if any (pi and auggie).
#[must_use]
pub fn cli_version_gate(provider_id: &str) -> Option<CliVersionGate> {
    match provider_id {
        "pi" => Some(PI_CLI_GATE),
        "auggie" => Some(AUGGIE_CLI_GATE),
        _ => None,
    }
}

/// Result of probing the `pi` CLI, as fed to [`pi_cli_gate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PiCliProbe {
    /// The `pi` binary was not found at all.
    Missing,
    /// The probe ran and produced this raw `pi --version` output.
    Output(String),
    /// The binary was found but the probe itself failed (spawn error,
    /// timeout, nonzero exit with no usable output).
    Failed,
}

/// Version-gate decision for the pi provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PiCliGate {
    /// CLI found at [`PI_CLI_MIN_VERSION`] or newer — do not gate.
    Ok,
    /// CLI found but confirmed older than the minimum — gate off. Carries
    /// the version string found, for user-facing messages.
    TooOld(String),
    /// CLI not found — gate off.
    Missing,
    /// Probe failed or output unparseable — permissive: do NOT gate, callers
    /// log a warning.
    Unknown,
}

impl PiCliGate {
    /// Whether this decision gates the pi provider off. Only [`Self::TooOld`]
    /// and [`Self::Missing`] gate; [`Self::Unknown`] is permissive.
    #[must_use]
    pub fn gates(&self) -> bool {
        matches!(self, Self::TooOld(_) | Self::Missing)
    }
}

/// Human-readable, actionable reason the pi provider is unavailable, or
/// `None` when the gate is permissive ([`PiCliGate::Ok`] /
/// [`PiCliGate::Unknown`]). Shared by discovery (`unavailableReason`),
/// doctor, and the spawn fail-fast so every surface names the same found
/// version, requirement, and adapter pin.
#[must_use]
pub fn pi_gate_reason(gate: &PiCliGate) -> Option<String> {
    match gate {
        PiCliGate::TooOld(found) => Some(format!(
            "pi CLI {found} is too old — {} is required by {PI_ACP_NPX_PACKAGE}",
            PI_CLI_GATE.requirement
        )),
        PiCliGate::Missing => Some(format!(
            "pi CLI not found — {} is required by {PI_ACP_NPX_PACKAGE}",
            PI_CLI_GATE.requirement
        )),
        PiCliGate::Ok | PiCliGate::Unknown => None,
    }
}

/// Decide the pi version gate from a probe result. Pure — no filesystem,
/// PATH, or subprocess access.
#[must_use]
pub fn pi_cli_gate(probe: &PiCliProbe) -> PiCliGate {
    gate_at_least(probe, PI_CLI_GATE.min_version)
}

/// Shared pure decision: missing gates, a failed or unparseable probe is
/// permissive, and a parsed version below `min_version` is too old.
fn gate_at_least(probe: &PiCliProbe, min_version: &str) -> PiCliGate {
    match probe {
        PiCliProbe::Missing => PiCliGate::Missing,
        PiCliProbe::Failed => PiCliGate::Unknown,
        PiCliProbe::Output(output) => {
            match (parse_cli_version(output), parse_cli_version(min_version)) {
                (Some(found), Some(min)) if found < min => PiCliGate::TooOld(format_version(found)),
                (Some(_), Some(_)) => PiCliGate::Ok,
                _ => PiCliGate::Unknown,
            }
        }
    }
}

/// Human-readable, actionable reason the resolved `auggie` binary cannot be
/// launched, or `None` when the gate is permissive ([`PiCliGate::Ok`] /
/// [`PiCliGate::Unknown`]). Names the found version, the requirement, and the
/// remedy (record the newer install in `~/.augment/auggie-path` or set
/// `context.auggiePath`) so the spawn fail-fast and doctor share one message.
#[must_use]
pub fn auggie_gate_reason(gate: &PiCliGate) -> Option<String> {
    match gate {
        PiCliGate::TooOld(found) => Some(format!(
            "auggie {found} is too old — {} is required to launch an agent \
             (the daemon passes --acp/--allow-indexing/--model/--remove-tool). Update auggie, or \
             point the daemon at a newer install via ~/.augment/auggie-path or the \
             context.auggiePath setting.",
            AUGGIE_CLI_GATE.requirement
        )),
        PiCliGate::Missing => Some(format!(
            "auggie not found — {} is required to launch an agent",
            AUGGIE_CLI_GATE.requirement
        )),
        PiCliGate::Ok | PiCliGate::Unknown => None,
    }
}

/// Decide the auggie version gate from a probe result. Pure — no filesystem,
/// PATH, or subprocess access. Shares the [`PiCliProbe`]/[`PiCliGate`] shapes
/// and tolerant parser with the pi gate; only the minimum version differs
/// ([`AUGGIE_CLI_MIN_VERSION`]).
#[must_use]
pub fn auggie_cli_gate(probe: &PiCliProbe) -> PiCliGate {
    gate_at_least(probe, AUGGIE_CLI_GATE.min_version)
}

/// Decide the spawn-time npx gate from an `npx --version` probe (npx prints
/// its npm version). Pure — no filesystem, PATH, or subprocess access. Same
/// permissive policy as the pi/auggie gates: only a confirmed npm older than
/// [`NPX_MIN_NPM_VERSION`] gates; an unparseable or failed probe is
/// [`PiCliGate::Unknown`] and the spawn proceeds as before.
#[must_use]
pub fn npx_gate(probe: &PiCliProbe) -> PiCliGate {
    gate_at_least(probe, NPX_MIN_NPM_VERSION)
}

/// User-facing rejection for a stale `npx` (intent-hq/intent#5725), or `None`
/// unless the gate is [`PiCliGate::TooOld`]. Names the stale npx path, the
/// `node` the daemon detected (when known — the two drifted apart), and the
/// remedy, so the spawn error explains itself instead of surfacing as an
/// opaque handshake failure. `Missing` is not this gate's concern: the
/// caller already reports a missing npx with its own Node.js message.
#[must_use]
pub fn stale_npx_reason(gate: &PiCliGate, npx: &Path, node: Option<&Path>) -> Option<String> {
    let PiCliGate::TooOld(found) = gate else {
        return None;
    };
    let node_clause = node.map_or_else(String::new, |node| {
        format!(" while the detected node is {}", node.display())
    });
    Some(format!(
        "npx at {} is npm {found}, which cannot run the pinned adapter — {NPX_NPM_REQUIREMENT} \
         is required{node_clause}. Remove the stale global npm/npx, or put the Node installation's \
         bin directory ahead of it on PATH, so npx comes from the same Node as node.",
        npx.display()
    ))
}

/// Tolerantly extract a `major.minor.patch` triple from `--version` output:
/// the first whitespace-separated token that looks like a version wins, an
/// optional leading `v` is accepted, and a missing patch defaults to 0
/// (`0.80.4`, `pi 0.80.4`, `v0.80.4`, `pi version 0.80` all parse). At least
/// `major.minor` is required so bare integers are never mistaken for versions.
/// Public so candidate selection can compare versions numerically (lexical
/// string order ranks 0.6.9 above 0.6.10).
pub fn parse_cli_version(output: &str) -> Option<(u64, u64, u64)> {
    output.split_whitespace().find_map(parse_version_token)
}

fn parse_version_token(token: &str) -> Option<(u64, u64, u64)> {
    let token = token.strip_prefix('v').unwrap_or(token);
    // Cut pre-release/build suffixes ("0.80.4-beta.1", "0.80.4+abc").
    let token = token.split(['-', '+']).next().unwrap_or(token);
    let mut parts = token.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next().map_or(Some(0), |p| p.parse().ok())?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

fn format_version((major, minor, patch): (u64, u64, u64)) -> String {
    format!("{major}.{minor}.{patch}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gate_output(output: &str) -> PiCliGate {
        pi_cli_gate(&PiCliProbe::Output(output.to_string()))
    }

    /// Every gate's minimum parses (an unparseable one would make the gate
    /// permanently permissive) and its requirement text names that minimum.
    /// The values themselves are the registry golden's facts.
    #[test]
    fn cli_version_gates_parse_and_name_their_minimum() {
        let gated: Vec<_> = crate::all_provider_ids()
            .into_iter()
            .filter_map(cli_version_gate)
            .collect();
        assert!(!gated.is_empty());
        for gate in gated {
            assert!(parse_cli_version(gate.min_version).is_some(), "{gate:?}");
            assert!(gate.requirement.contains(gate.min_version), "{gate:?}");
            assert!(
                gate.requirement.to_lowercase().contains(gate.command),
                "{gate:?}"
            );
        }
    }

    #[test]
    fn older_version_gates_as_too_old() {
        let gate = gate_output("0.98.3");
        assert_eq!(gate, PiCliGate::TooOld("0.98.3".to_string()));
        assert!(gate.gates());
        assert_eq!(gate_output("0.81.0"), PiCliGate::TooOld("0.81.0".into()));
        // Missing patch defaults to 0: 0.98 < 0.99.0.
        assert_eq!(gate_output("pi 0.98"), PiCliGate::TooOld("0.98.0".into()));
    }

    #[test]
    fn previous_minimum_lacks_extension_prompt_disposition() {
        for version in ["0.81.0", "0.98.0", "0.98.99"] {
            let gate = gate_output(version);
            assert_eq!(gate, PiCliGate::TooOld(version.into()));
            let reason = pi_gate_reason(&gate).expect("old Pi must explain how to upgrade");
            assert!(reason.contains(version), "{reason}");
            assert!(reason.contains("Pi CLI 0.99.0+"), "{reason}");
        }
    }

    #[test]
    fn exact_minimum_version_is_ok() {
        let gate = gate_output("0.99.0");
        assert_eq!(gate, PiCliGate::Ok);
        assert!(!gate.gates());
    }

    #[test]
    fn newer_versions_are_ok() {
        assert_eq!(gate_output("0.99.1"), PiCliGate::Ok);
        assert_eq!(gate_output("0.100.0"), PiCliGate::Ok);
        assert_eq!(gate_output("1.0.0"), PiCliGate::Ok);
    }

    #[test]
    fn tolerant_parsing_accepts_common_version_formats() {
        assert_eq!(gate_output("v0.99.0"), PiCliGate::Ok);
        assert_eq!(gate_output("pi 0.99.0"), PiCliGate::Ok);
        assert_eq!(gate_output("pi version v1.2.3"), PiCliGate::Ok);
        assert_eq!(gate_output("0.99.0-beta.1"), PiCliGate::Ok);
        assert_eq!(gate_output("  0.99.0\n"), PiCliGate::Ok);
    }

    #[test]
    fn unparseable_output_is_permissive_unknown() {
        for output in ["", "garbage", "pi build 20260101", "a.b.c", "1.2.3.4"] {
            let gate = gate_output(output);
            assert_eq!(gate, PiCliGate::Unknown, "output: {output:?}");
            assert!(!gate.gates(), "output: {output:?}");
        }
    }

    #[test]
    fn failed_probe_is_permissive_unknown() {
        let gate = pi_cli_gate(&PiCliProbe::Failed);
        assert_eq!(gate, PiCliGate::Unknown);
        assert!(!gate.gates());
    }

    #[test]
    fn missing_binary_gates() {
        let gate = pi_cli_gate(&PiCliProbe::Missing);
        assert_eq!(gate, PiCliGate::Missing);
        assert!(gate.gates());
    }

    #[test]
    fn gate_reasons_name_version_requirement_and_pin() {
        let too_old = pi_gate_reason(&PiCliGate::TooOld("0.79.0".into())).unwrap();
        assert!(too_old.contains("0.79.0"));
        assert!(too_old.contains(PI_CLI_REQUIREMENT));
        assert!(too_old.contains(PI_ACP_NPX_PACKAGE));
        let missing = pi_gate_reason(&PiCliGate::Missing).unwrap();
        assert!(missing.contains(PI_CLI_REQUIREMENT));
        assert!(missing.contains(PI_ACP_NPX_PACKAGE));
        assert_eq!(pi_gate_reason(&PiCliGate::Ok), None);
        assert_eq!(pi_gate_reason(&PiCliGate::Unknown), None);
    }

    fn auggie_gate_output(output: &str) -> PiCliGate {
        auggie_cli_gate(&PiCliProbe::Output(output.to_string()))
    }

    #[test]
    fn auggie_older_versions_gate_as_too_old() {
        // The exact stale binaries from the incident (0.1.0 / 0.4.0) gate off.
        assert_eq!(
            auggie_gate_output("0.1.0"),
            PiCliGate::TooOld("0.1.0".into())
        );
        assert_eq!(
            auggie_gate_output("auggie 0.4.0 (commit abc)"),
            PiCliGate::TooOld("0.4.0".into())
        );
        assert_eq!(
            auggie_gate_output("0.6.9"),
            PiCliGate::TooOld("0.6.9".into())
        );
    }

    #[test]
    fn auggie_minimum_and_newer_are_ok() {
        assert_eq!(auggie_gate_output("0.7.0"), PiCliGate::Ok);
        // The known-good binary from the incident.
        assert_eq!(
            auggie_gate_output("0.35.0 (commit 9a7f3836)"),
            PiCliGate::Ok
        );
        assert_eq!(auggie_gate_output("v1.0.0"), PiCliGate::Ok);
    }

    #[test]
    fn auggie_unparseable_and_failed_are_permissive() {
        assert_eq!(auggie_gate_output("garbage"), PiCliGate::Unknown);
        assert_eq!(auggie_gate_output(""), PiCliGate::Unknown);
        assert_eq!(auggie_cli_gate(&PiCliProbe::Failed), PiCliGate::Unknown);
    }

    #[test]
    fn auggie_missing_gates() {
        assert_eq!(auggie_cli_gate(&PiCliProbe::Missing), PiCliGate::Missing);
    }

    fn npx_gate_output(output: &str) -> PiCliGate {
        npx_gate(&PiCliProbe::Output(output.to_string()))
    }

    #[test]
    fn npx_min_version_constant_parses() {
        assert_eq!(parse_cli_version(NPX_MIN_NPM_VERSION), Some((7, 7, 0)));
    }

    #[test]
    fn npx_npm6_gates_as_too_old_and_npm_7_7_plus_is_ok() {
        // The exact stale shim from intent-hq/intent#5725.
        assert_eq!(
            npx_gate_output("6.14.15"),
            PiCliGate::TooOld("6.14.15".into())
        );
        assert_eq!(
            npx_gate_output("6.14.18\n"),
            PiCliGate::TooOld("6.14.18".into())
        );
        assert_eq!(npx_gate_output("7.7.0"), PiCliGate::Ok);
        assert_eq!(npx_gate_output("11.13.0"), PiCliGate::Ok);
        assert_eq!(npx_gate_output("garbage"), PiCliGate::Unknown);
        assert_eq!(npx_gate(&PiCliProbe::Failed), PiCliGate::Unknown);
        assert_eq!(npx_gate(&PiCliProbe::Missing), PiCliGate::Missing);
    }

    /// npm 7.0–7.6's npx parses flags after the package as its own: `npx -y
    /// @xai-official/grok@1.0.89 --version` prints `7.6.0` and every
    /// provider launched with flags fails. npm 7.7.0 passes them through.
    #[test]
    fn npx_before_npm_7_7_gates_as_too_old() {
        for old in ["7.0.0", "7.6.0"] {
            assert_eq!(npx_gate_output(old), PiCliGate::TooOld(old.into()), "{old}");
        }
        assert_eq!(npx_gate_output("7.7.0"), PiCliGate::Ok);
    }

    #[test]
    fn stale_npx_reason_names_both_paths_and_the_remedy() {
        let npx = std::path::Path::new("/usr/local/bin/npx");
        let node = std::path::Path::new("/Users/me/.nvm/versions/node/v24.16.0/bin/node");
        let reason = stale_npx_reason(&PiCliGate::TooOld("6.14.18".into()), npx, Some(node))
            .expect("too-old npx is rejected");
        assert!(reason.contains("/usr/local/bin/npx"), "{reason}");
        assert!(reason.contains("6.14.18"), "{reason}");
        assert!(
            reason.contains("/Users/me/.nvm/versions/node/v24.16.0/bin/node"),
            "{reason}"
        );
        assert!(reason.contains(NPX_NPM_REQUIREMENT), "{reason}");
        assert!(reason.contains("PATH"), "{reason}");

        let without_node =
            stale_npx_reason(&PiCliGate::TooOld("6.14.18".into()), npx, None).unwrap();
        assert!(
            without_node.contains("/usr/local/bin/npx"),
            "{without_node}"
        );
        assert!(without_node.contains("6.14.18"), "{without_node}");

        assert_eq!(stale_npx_reason(&PiCliGate::Ok, npx, Some(node)), None);
        assert_eq!(stale_npx_reason(&PiCliGate::Unknown, npx, Some(node)), None);
        assert_eq!(stale_npx_reason(&PiCliGate::Missing, npx, Some(node)), None);
    }

    #[test]
    fn auggie_gate_reason_names_version_requirement_and_remedy() {
        let too_old = auggie_gate_reason(&PiCliGate::TooOld("0.1.0".into())).unwrap();
        assert!(too_old.contains("0.1.0"), "{too_old}");
        assert!(too_old.contains(AUGGIE_CLI_REQUIREMENT), "{too_old}");
        assert!(too_old.contains("auggie-path"), "{too_old}");
        assert!(too_old.contains("context.auggiePath"), "{too_old}");
        let missing = auggie_gate_reason(&PiCliGate::Missing).unwrap();
        assert!(missing.contains(AUGGIE_CLI_REQUIREMENT), "{missing}");
        assert_eq!(auggie_gate_reason(&PiCliGate::Ok), None);
        assert_eq!(auggie_gate_reason(&PiCliGate::Unknown), None);
    }
}
