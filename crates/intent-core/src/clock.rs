//! Timestamp helper (§9.6).
//!
//! All timestamps are RFC-3339 / ISO-8601 UTC strings to match the existing
//! wire format (TS `Date.toISOString()`). Always format timestamps through
//! [`now_iso`]; never format them ad hoc.

use time::format_description::well_known::Rfc3339;
use time::{Duration, OffsetDateTime};

fn format_utc_fixed9(dt: OffsetDateTime) -> String {
    let utc = dt.to_offset(time::UtcOffset::UTC);
    let year = utc.year();
    if !(0..=9999).contains(&year) {
        return utc.format(&Rfc3339).unwrap_or_default();
    }
    format!(
        "{year:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:09}Z",
        u8::from(utc.month()),
        utc.day(),
        utc.hour(),
        utc.minute(),
        utc.second(),
        utc.nanosecond(),
    )
}

/// Current UTC time as an RFC-3339 string with fixed 9-digit fractional seconds
/// so lexicographic string ordering matches chronological order.
#[must_use]
pub fn now_iso() -> String {
    format_utc_fixed9(OffsetDateTime::now_utc())
}

/// Current UTC time as whole milliseconds since the Unix epoch. Backs the
/// `SetupScript.updatedAt` epoch-ms field (§5.25), mirroring TS `Date.now()`.
#[must_use]
pub fn now_epoch_ms() -> u64 {
    let ns = OffsetDateTime::now_utc().unix_timestamp_nanos();
    if ns <= 0 {
        0
    } else {
        u64::try_from(ns / 1_000_000).unwrap_or(u64::MAX)
    }
}

/// Parse an RFC-3339 / ISO-8601 timestamp, returning `None` when malformed.
/// Used by `comment.list` `since` filtering (the TS `new Date(since)` guard).
#[must_use]
pub fn parse_iso(s: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(s, &Rfc3339).ok()
}

/// Format a Unix timestamp (whole seconds since the epoch) as an RFC-3339 UTC
/// string. Used to render git commit times (`git log %aI`) for the
/// `file-tracking.loadCommits` wire shape. Returns an empty string when the
/// value is out of range.
#[must_use]
pub fn iso_from_unix_secs(secs: i64) -> String {
    OffsetDateTime::from_unix_timestamp(secs)
        .ok()
        .and_then(|dt| dt.format(&Rfc3339).ok())
        .unwrap_or_default()
}

/// UTC timestamp `minutes` minutes in the past, as an RFC-3339 string. Backs the
/// `event.*` time-window queries (`inLast` / `minutesAgo`), mirroring the TS
/// `new Date(Date.now() - minutesAgo * 60 * 1000).toISOString()`.
#[must_use]
pub fn iso_minutes_ago(minutes: i64) -> String {
    format_utc_fixed9(OffsetDateTime::now_utc() - Duration::minutes(minutes))
}

/// `iso` plus `ms` milliseconds, as an RFC-3339 string; `None` when `iso`
/// is malformed. Backs `contextUsage.cacheExpiresAt` (intent-hq/intent#10787).
#[must_use]
pub fn iso_plus_ms(iso: &str, ms: u64) -> Option<String> {
    let at = parse_iso(iso)?;
    Some(format_utc_fixed9(
        at + Duration::milliseconds(ms.cast_signed()),
    ))
}

/// `iso` minus `ms` milliseconds, as a fixed-width RFC-3339 string (so it
/// compares lexicographically with stored event timestamps); `None` when
/// `iso` is malformed. Backs the completion loop's lag replay window.
#[must_use]
pub fn iso_minus_ms(iso: &str, ms: u64) -> Option<String> {
    let at = parse_iso(iso)?;
    Some(format_utc_fixed9(
        at - Duration::milliseconds(ms.cast_signed()),
    ))
}

/// UTC timestamp `ms` milliseconds in the future, as an RFC-3339 string. Backs
/// the delete grace window's `deleteAt` deadline (`now + undoDelayMs`, §5.1).
#[must_use]
pub fn iso_ms_from_now(ms: u64) -> String {
    format_utc_fixed9(OffsetDateTime::now_utc() + Duration::milliseconds(ms.cast_signed()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iso_minus_ms_keeps_the_fixed_width_sortable_format() {
        assert_eq!(
            iso_minus_ms("2026-01-01T00:00:10.000000000Z", 30_000).as_deref(),
            Some("2025-12-31T23:59:40.000000000Z")
        );
        assert_eq!(
            iso_minus_ms("2026-01-01T00:00:00.5Z", 1).as_deref(),
            Some("2026-01-01T00:00:00.499000000Z")
        );
        assert_eq!(iso_minus_ms("not a time", 1), None);
    }
}
