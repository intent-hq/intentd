//! The NoMac adapter of [`crate::cloud::CloudProvider`].
//!
//! A machine is one named NoMac drive (`~/drive` on a NoMac cloud Mac,
//! kept between sessions); the Mac that holds it is a session, which a
//! pause stops and a resume starts again on the same drive. Only the drive
//! survives a stop, so intentd lives in `~/drive/bin` and its data dir in
//! `~/drive/.intent`; a resume starts it again without memory or
//! processes. NoMac stops an idle Mac and one past its time limit, so the
//! backend's renewal runs a no-op command and extends the time limit.
//!
//! NoMac has no tags: the drive's name carries the backend id and the
//! entry id ([`drive_name`]), and [`crate::cloud::CloudProvider::list`]
//! reads them back. A create's other tags are not kept.
//!
//! GUARDRAIL: the API key is a [`SecretString`]. It goes in the
//! `Authorization` header, never in a URL, a body, a log, an error or a
//! `Debug` output.

mod client;
mod provider;

use base64::Engine as _;

pub use crate::cloud::SecretString;
pub use client::{NomacClient, NomacConfig, DEFAULT_API_URL, DEFAULT_RELEASE_URL};

/// The provider id of a NoMac entry (`CloudMachine.provider`).
pub const CLOUD_PROVIDER_NOMAC: &str = "nomac";

/// The tag key the backend's id is stored under.
pub const BACKEND_ID_TAG: &str = "intentBackendId";
/// The tag key the entry's id is stored under.
pub const ENTRY_ID_TAG: &str = "intentEntryId";

/// The first part of every drive this adapter makes.
pub const DRIVE_PREFIX: &str = "intent.";

/// The prefix of a NoMac entry id: `nomac-<12 lowercase hex>`.
const ENTRY_PREFIX: &str = "nomac-";

/// The release asset with the macOS intentd for Apple silicon.
pub const RELEASE_ASSET: &str = "intentd-aarch64-apple-darwin.tar.xz";

/// Where a machine's intentd and tailcat live, under the Mac's home.
pub const BIN_DIR: &str = "drive/bin";
/// The machine's intentd data dir, under the Mac's home.
pub const DATA_DIR: &str = "drive/.intent";

fn hex12(text: &str) -> bool {
    text.len() == 12
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The drive name of a new machine of backend `backend_id` (a UUID) and
/// entry `entry_id` (`nomac-<12 hex>`), with `random` (8 lowercase hex)
/// to tell its machines apart: `intent.<backend, base64url>.<entry
/// hex>.<random>`, 51 characters of NoMac's 64. `None` for ids of another
/// form.
#[must_use]
pub fn drive_name(backend_id: &str, entry_id: &str, random: &str) -> Option<String> {
    let backend = uuid::Uuid::parse_str(backend_id).ok()?;
    let entry = entry_id
        .strip_prefix(ENTRY_PREFIX)
        .filter(|hex| hex12(hex))?;
    let random_ok = random.len() == 8
        && random
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase());
    if !random_ok {
        return None;
    }
    let backend = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(backend.as_bytes());
    Some(format!("{DRIVE_PREFIX}{backend}.{entry}.{random}"))
}

/// The backend id and entry id a drive name made by [`drive_name`] holds;
/// `None` for any other drive.
#[must_use]
pub fn parse_drive_name(name: &str) -> Option<(String, String)> {
    let rest = name.strip_prefix(DRIVE_PREFIX)?;
    let mut parts = rest.split('.');
    let (backend, entry, random) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || random.len() != 8 || !hex12(entry) {
        return None;
    }
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(backend)
        .ok()?;
    let backend = uuid::Uuid::from_slice(&bytes).ok()?;
    Some((backend.to_string(), format!("{ENTRY_PREFIX}{entry}")))
}

/// The release download URL of intentd `version` under `base`.
#[must_use]
pub fn release_asset_url(base: &str, version: &str) -> String {
    format!("{}/v{version}/{RELEASE_ASSET}", base.trim_end_matches('/'))
}

#[cfg(any(test, feature = "nomac-fake"))]
pub mod fake_api;
#[cfg(any(test, feature = "nomac-fake"))]
pub mod fake_server;
#[cfg(test)]
mod live_tests;
#[cfg(test)]
mod tests;
