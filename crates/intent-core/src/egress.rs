//! Shared SSRF egress policy for clone URLs, HTTP redirects, and `app.network.fetch`.
//!
//! By default, orchestrators (`TenantKind::Cloud` and `TenantKind::SelfHosted`)
//! block outbound requests to loopback, private, link-local, CGNAT, special-use,
//! and cloud metadata IP addresses (`169.254.169.254`, `169.254.170.2`,
//! `fd00:ec2::254`, `100.100.100.200`, plus IPv4-mapped/compatible, NAT64, 6to4,
//! and Teredo encodings).
//!
//! Self-hosted orchestrator operators may configure [`EGRESS_ALLOWLIST_ENV`]
//! with comma-separated hostnames, wildcard domain suffixes (`*.corp.internal`),
//! or IPv4/IPv6 CIDRs/addresses to permit private GitHub Enterprise, GitLab, or
//! internal endpoints. Cloud metadata addresses are **never** allow-listed, and
//! [`TenantKind::Cloud`] always runs with an empty allow-list.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use crate::TenantKind;

/// Environment variable listing comma-separated operator-permitted egress hosts
/// and CIDRs for self-hosted orchestrators (e.g.
/// `ghe.corp.internal,*.git.corp.net,10.20.0.0/16,fd12:3456::/32`).
///
/// Unset or blank: all private, loopback, link-local, and metadata addresses
/// are blocked by default. Ignored for [`TenantKind::Cloud`].
pub const EGRESS_ALLOWLIST_ENV: &str = "INTENTD_EGRESS_ALLOWLIST";

/// One parsed entry in [`EgressAllowlist`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EgressAllowEntry {
    /// Exact lowercased hostname (trailing dot stripped), e.g. `ghe.corp.internal`.
    Host(String),
    /// Wildcard domain suffix (`*.corp.internal` stored as `.corp.internal`).
    /// Matches subdomains like `a.corp.internal` and `a.b.corp.internal`, not
    /// bare `corp.internal`.
    HostSuffix(String),
    /// IPv4 network prefix (`network` already masked to `prefix` bits).
    CidrV4 { network: u32, prefix: u8 },
    /// IPv6 network prefix (`network` already masked to `prefix` bits).
    CidrV6 { network: u128, prefix: u8 },
}

impl EgressAllowEntry {
    fn parse(raw: &str) -> Result<Self, String> {
        let token = raw.trim();
        if token.is_empty() {
            return Err("empty allowlist entry".into());
        }
        if token.contains("://")
            || token.chars().any(|c| c.is_whitespace() || c.is_control())
            || token.contains('?')
            || token.contains('#')
            || token.contains('@')
        {
            return Err(format!(
                "invalid entry {token:?}: expected hostname, *.domain, or IP/CIDR (no scheme, path, or whitespace)"
            ));
        }
        if let Some((ip_part, prefix_part)) = token.split_once('/') {
            if prefix_part.contains('/') {
                return Err(format!(
                    "invalid entry {token:?}: expected CIDR ip/prefix, not a path"
                ));
            }
            let ip_clean = ip_part
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(ip_part);
            let ip: IpAddr = ip_clean.parse().map_err(|_| {
                format!("invalid CIDR {token:?}: {ip_clean:?} is not a valid IP address")
            })?;
            let prefix: u8 = prefix_part.parse().map_err(|_| {
                format!("invalid CIDR {token:?}: {prefix_part:?} is not a valid prefix length")
            })?;
            return match ip {
                IpAddr::V4(v4) => {
                    if prefix > 32 {
                        return Err(format!(
                            "invalid IPv4 CIDR {token:?}: prefix {prefix} exceeds 32"
                        ));
                    }
                    let mask = ipv4_mask(prefix);
                    Ok(Self::CidrV4 {
                        network: u32::from(v4) & mask,
                        prefix,
                    })
                }
                IpAddr::V6(v6) => {
                    if prefix > 128 {
                        return Err(format!(
                            "invalid IPv6 CIDR {token:?}: prefix {prefix} exceeds 128"
                        ));
                    }
                    let mask = ipv6_mask(prefix);
                    Ok(Self::CidrV6 {
                        network: u128::from(v6) & mask,
                        prefix,
                    })
                }
            };
        }

        // Bare IP address (IPv4 or IPv6, optional brackets for IPv6).
        let unbracketed = token
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(token);
        if let Ok(ip) = unbracketed.parse::<IpAddr>() {
            return Ok(match ip {
                IpAddr::V4(v4) => Self::CidrV4 {
                    network: u32::from(v4),
                    prefix: 32,
                },
                IpAddr::V6(v6) => Self::CidrV6 {
                    network: u128::from(v6),
                    prefix: 128,
                },
            });
        }

        // Reject host:port or stray brackets / colons on hostnames.
        if token.contains(':') || token.contains('[') || token.contains(']') {
            return Err(format!(
                "invalid host entry {token:?}: ports and brackets are not permitted (use bare host or IP/CIDR)"
            ));
        }

        let lower = token.trim_end_matches('.').to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("*.") {
            validate_hostname(rest, token)?;
            return Ok(Self::HostSuffix(format!(".{rest}")));
        }
        if lower.contains('*') {
            return Err(format!(
                "invalid host wildcard {token:?}: only leading `*.domain` wildcards are supported"
            ));
        }
        validate_hostname(&lower, token)?;
        Ok(Self::Host(lower))
    }

    fn matches_host(&self, host_lower: &str) -> bool {
        match self {
            Self::Host(h) => host_lower == h,
            Self::HostSuffix(suffix) => {
                host_lower.len() > suffix.len() && host_lower.ends_with(suffix)
            }
            Self::CidrV4 { .. } | Self::CidrV6 { .. } => false,
        }
    }

    fn matches_ip(&self, ip: IpAddr) -> bool {
        match (self, ip) {
            (Self::CidrV4 { network, prefix }, IpAddr::V4(v4)) => {
                (u32::from(v4) & ipv4_mask(*prefix)) == *network
            }
            (Self::CidrV4 { network, prefix }, IpAddr::V6(v6)) => {
                // Match IPv4-mapped IPv6 (`::ffff:a.b.c.d`) against IPv4 CIDRs.
                v6.to_ipv4_mapped()
                    .is_some_and(|v4| (u32::from(v4) & ipv4_mask(*prefix)) == *network)
            }
            (Self::CidrV6 { network, prefix }, IpAddr::V6(v6)) => {
                (u128::from(v6) & ipv6_mask(*prefix)) == *network
            }
            _ => false,
        }
    }
}

fn ipv4_mask(prefix: u8) -> u32 {
    if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    }
}

fn ipv6_mask(prefix: u8) -> u128 {
    if prefix == 0 {
        0
    } else {
        u128::MAX << (128 - prefix)
    }
}

fn validate_hostname(host: &str, raw: &str) -> Result<(), String> {
    if host.is_empty() || host.len() > 253 {
        return Err(format!("invalid hostname {raw:?}"));
    }
    for label in host.split('.') {
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(format!("invalid hostname {raw:?}"));
        }
    }
    Ok(())
}

/// Operator-configured allow-list of private-network hosts and CIDRs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EgressAllowlist {
    entries: Vec<EgressAllowEntry>,
}

impl EgressAllowlist {
    /// Parse a comma-separated [`EGRESS_ALLOWLIST_ENV`] value. Unset or blank
    /// produces an empty allow-list.
    ///
    /// # Errors
    /// Returns a human-readable error naming [`EGRESS_ALLOWLIST_ENV`] when any
    /// entry is malformed (fail-closed startup validation).
    pub fn parse(raw: Option<&str>) -> Result<Self, String> {
        let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::default());
        };
        let mut entries = Vec::new();
        for part in raw.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            let entry = EgressAllowEntry::parse(trimmed)
                .map_err(|e| format!("{EGRESS_ALLOWLIST_ENV}: {e}"))?;
            entries.push(entry);
        }
        Ok(Self { entries })
    }

    /// Construct an allow-list directly from parsed entries.
    #[must_use]
    pub fn from_entries(entries: Vec<EgressAllowEntry>) -> Self {
        Self { entries }
    }

    /// Whether the allow-list has no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Number of configured entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether `host` matches an exact or `*.domain` host entry.
    #[must_use]
    pub fn allows_host(&self, host: &str) -> bool {
        let normalized = host
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .trim_end_matches('.')
            .to_ascii_lowercase();
        if normalized.is_empty() {
            return false;
        }
        self.entries.iter().any(|e| e.matches_host(&normalized))
    }

    /// Whether `ip` matches a configured IPv4 or IPv6 CIDR/address entry.
    #[must_use]
    pub fn allows_ip(&self, ip: IpAddr) -> bool {
        self.entries.iter().any(|e| e.matches_ip(ip))
    }
}

/// Why [`EgressPolicy::check_ip`] refused an IP address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EgressBlockReason {
    /// Cloud instance metadata service address (`169.254.169.254`, `fd00:ec2::254`,
    /// `169.254.170.2`, `100.100.100.200`, etc.) — unconditionally blocked.
    CloudMetadata(IpAddr),
    /// Unspecified (`0.0.0.0`, `::`), multicast, or broadcast address.
    UnspecifiedOrSpecial(IpAddr),
    /// Loopback, private, link-local, CGNAT, or other non-public network address
    /// not permitted by [`EGRESS_ALLOWLIST_ENV`].
    PrivateNetwork(IpAddr),
}

impl EgressBlockReason {
    /// The offending IP address.
    #[must_use]
    pub const fn ip(self) -> IpAddr {
        match self {
            Self::CloudMetadata(ip) | Self::UnspecifiedOrSpecial(ip) | Self::PrivateNetwork(ip) => {
                ip
            }
        }
    }
}

impl fmt::Display for EgressBlockReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CloudMetadata(ip) => {
                write!(f, "the address {ip} is a blocked cloud metadata endpoint")
            }
            Self::UnspecifiedOrSpecial(ip) => {
                write!(f, "the address {ip} is on a blocked special-use network")
            }
            Self::PrivateNetwork(ip) => {
                write!(f, "the address {ip} is on a blocked network")
            }
        }
    }
}

/// Outbound SSRF egress policy for a daemon or server tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EgressPolicy {
    /// Desktop `intentd` (non-orchestrator): local/private git remotes work as
    /// configured by the user; `app.network.fetch` follows each app's own grant.
    Unrestricted,
    /// Orchestrator or cloud tenant: blocks private, loopback, link-local,
    /// special-use, and cloud metadata addresses by default. Private targets
    /// matching `allowlist` (hosts/CIDRs) are allowed on self-hosted
    /// orchestrators, except cloud metadata addresses which are always blocked.
    Restricted { allowlist: EgressAllowlist },
}

impl EgressPolicy {
    /// Default restricted policy with an empty allow-list.
    #[must_use]
    pub fn restricted_default() -> Self {
        Self::Restricted {
            allowlist: EgressAllowlist::default(),
        }
    }

    /// Restricted policy with an explicit operator allow-list.
    #[must_use]
    pub fn restricted_with_allowlist(allowlist: EgressAllowlist) -> Self {
        Self::Restricted { allowlist }
    }

    /// Compute the egress policy for a daemon/tenant from its kind, mode, and
    /// operator allow-list.
    ///
    /// - [`TenantKind::Cloud`]: always [`Self::Restricted`] with an **empty**
    ///   allow-list (the operator allow-list never weakens cloud isolation).
    /// - [`TenantKind::SelfHosted`] in orchestrator mode: [`Self::Restricted`]
    ///   with `operator_allowlist`.
    /// - Desktop (`TenantKind::SelfHosted`, `orchestrator_mode == false`):
    ///   [`Self::Unrestricted`].
    #[must_use]
    pub fn for_daemon(
        kind: TenantKind,
        orchestrator_mode: bool,
        operator_allowlist: &EgressAllowlist,
    ) -> Self {
        match kind {
            TenantKind::Cloud => Self::restricted_default(),
            TenantKind::SelfHosted if orchestrator_mode => Self::Restricted {
                allowlist: operator_allowlist.clone(),
            },
            TenantKind::SelfHosted => Self::Unrestricted,
        }
    }

    /// Whether outbound SSRF restrictions are enforced.
    #[must_use]
    pub const fn is_restricted(&self) -> bool {
        matches!(self, Self::Restricted { .. })
    }

    /// The active allow-list, or `None` when unrestricted.
    #[must_use]
    pub const fn allowlist(&self) -> Option<&EgressAllowlist> {
        match self {
            Self::Unrestricted => None,
            Self::Restricted { allowlist } => Some(allowlist),
        }
    }

    /// Check whether `ip` (optionally resolved from `host`) is permitted under
    /// this egress policy.
    ///
    /// # Errors
    /// Returns [`EgressBlockReason`] when the address is disallowed.
    pub fn check_ip(&self, host: Option<&str>, ip: IpAddr) -> Result<(), EgressBlockReason> {
        let Self::Restricted { allowlist } = self else {
            return Ok(());
        };
        // Cloud metadata endpoints are NEVER allow-listable.
        if is_cloud_metadata_ip(ip) {
            return Err(EgressBlockReason::CloudMetadata(ip));
        }
        if !is_blocked_ip(ip) {
            return Ok(());
        }
        if is_unallowlistable_special_ip(ip) {
            return Err(EgressBlockReason::UnspecifiedOrSpecial(ip));
        }
        if allowlist.allows_ip(ip) || host.is_some_and(|h| allowlist.allows_host(h)) {
            return Ok(());
        }
        Err(EgressBlockReason::PrivateNetwork(ip))
    }
}

/// Extract an IPv4 address embedded inside an IPv6 transition representation:
/// - IPv4-mapped `::ffff:a.b.c.d`
/// - IPv4-compatible `::a.b.c.d` (excluding `::` and `::1`)
/// - NAT64 well-known prefix `64:ff9b::/96` (RFC 6052)
/// - 6to4 `2002::/16` (RFC 3056)
/// - Teredo `2001:0000::/32` (RFC 4380 — client IPv4 is low 32 bits inverted)
fn embedded_ipv4(v6: Ipv6Addr) -> Option<Ipv4Addr> {
    let seg = v6.segments();
    let o = v6.octets();
    // IPv4-mapped ::ffff:a.b.c.d
    if seg[..5] == [0, 0, 0, 0, 0] && seg[5] == 0xffff {
        return Some(Ipv4Addr::new(o[12], o[13], o[14], o[15]));
    }
    // IPv4-compatible ::a.b.c.d (excluding :: and ::1)
    if seg[..6] == [0, 0, 0, 0, 0, 0] && v6 != Ipv6Addr::UNSPECIFIED && v6 != Ipv6Addr::LOCALHOST {
        return Some(Ipv4Addr::new(o[12], o[13], o[14], o[15]));
    }
    // NAT64 well-known prefix 64:ff9b::/96
    if seg[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        return Some(Ipv4Addr::new(o[12], o[13], o[14], o[15]));
    }
    // 6to4 2002::/16 (bits 16..48)
    if seg[0] == 0x2002 {
        return Some(Ipv4Addr::new(o[2], o[3], o[4], o[5]));
    }
    // Teredo 2001:0000::/32 (server IPv4 in bytes 4..8, obfuscated client IPv4 in bytes 12..16)
    if seg[0] == 0x2001 && seg[1] == 0x0000 {
        return Some(Ipv4Addr::new(!o[12], !o[13], !o[14], !o[15]));
    }
    None
}

/// For Teredo (`2001:0000::/32`), the Teredo server IPv4 sits in bytes 4..8.
fn teredo_server_ipv4(v6: Ipv6Addr) -> Option<Ipv4Addr> {
    let seg = v6.segments();
    if seg[0] == 0x2001 && seg[1] == 0x0000 {
        let o = v6.octets();
        return Some(Ipv4Addr::new(o[4], o[5], o[6], o[7]));
    }
    None
}

fn is_cloud_metadata_v4(v4: Ipv4Addr) -> bool {
    matches!(
        v4.octets(),
        // AWS / GCP / Azure / DigitalOcean / Oracle Cloud IMDS + EC2 DNS / Time Sync
        [169, 254, 169, 254 | 253 | 123]
        // AWS ECS task metadata endpoint
        | [169, 254, 170, 2]
        // Alibaba Cloud IMDS
        | [100, 100, 100, 200]
    )
}

/// Whether `ip` is a known cloud instance metadata endpoint (IPv4, IPv6, or
/// embedded inside an IPv6 transition address).
#[must_use]
pub fn is_cloud_metadata_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_cloud_metadata_v4(v4),
        IpAddr::V6(v6) => {
            // AWS EC2 IPv6 IMDS: fd00:ec2::254
            if v6 == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254) {
                return true;
            }
            if embedded_ipv4(v6).is_some_and(is_cloud_metadata_v4) {
                return true;
            }
            if teredo_server_ipv4(v6).is_some_and(is_cloud_metadata_v4) {
                return true;
            }
            false
        }
    }
}

fn is_unallowlistable_special_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_unspecified() || v4.is_multicast() || v4.is_broadcast(),
        IpAddr::V6(v6) => {
            v6.is_unspecified()
                || v6.is_multicast()
                || embedded_ipv4(v6)
                    .is_some_and(|v4| v4.is_unspecified() || v4.is_multicast() || v4.is_broadcast())
        }
    }
}

/// Whether `ip` is loopback, unspecified, private, shared/CGNAT, link-local,
/// special-use, documentation, multicast, broadcast, or an IPv6 transition
/// encoding of one (IPv4-mapped, IPv4-compatible, NAT64, 6to4, Teredo).
#[must_use]
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_v4(v4),
        IpAddr::V6(v6) => {
            let seg = v6.segments();
            if let Some(v4) = embedded_ipv4(v6) {
                // Teredo (2001:0000::/32): check both client and server IPv4,
                // and treat Teredo itself as blocked because it tunnels through
                // arbitrary relays.
                if seg[0] == 0x2001 && seg[1] == 0x0000 {
                    return true;
                }
                return is_blocked_v4(v4);
            }
            // Local-use NAT64 64:ff9b:1::/48 (RFC 8215): layout is operator-defined.
            if seg[0] == 0x64 && seg[1] == 0xff9b && seg[2] == 1 {
                return true;
            }
            // Discard-only 100::/64 (RFC 6666).
            if seg[0] == 0x0100 && seg[1] == 0 && seg[2] == 0 && seg[3] == 0 {
                return true;
            }
            // Documentation 2001:db8::/32 (RFC 3849).
            if seg[0] == 0x2001 && seg[1] == 0x0db8 {
                return true;
            }
            v6.is_loopback()
                || v6.is_unspecified()
                // Unique local fc00::/7 (includes fd00:ec2::254).
                || (seg[0] & 0xfe00) == 0xfc00
                // Link-local fe80::/10.
                || (seg[0] & 0xffc0) == 0xfe80
                // Deprecated site-local fec0::/10.
                || (seg[0] & 0xffc0) == 0xfec0
                || v6.is_multicast()
        }
    }
}

fn is_blocked_v4(v4: Ipv4Addr) -> bool {
    let o = v4.octets();
    // 0.0.0.0/8 ("this" network)
    o[0] == 0
        // 10.0.0.0/8 (RFC 1918)
        || o[0] == 10
        // 127.0.0.0/8 (loopback)
        || o[0] == 127
        // 100.64.0.0/10 (CGNAT + Alibaba IMDS 100.100.100.200)
        || (o[0] == 100 && (o[1] & 0xc0) == 64)
        // 169.254.0.0/16 (link-local + AWS/GCP/Azure IMDS 169.254.169.254)
        || (o[0] == 169 && o[1] == 254)
        // 172.16.0.0/12 (RFC 1918)
        || (o[0] == 172 && (o[1] & 0xf0) == 16)
        // 192.0.0.0/24 (IETF protocol assignments)
        || (o[0] == 192 && o[1] == 0 && o[2] == 0)
        // 192.0.2.0/24 (TEST-NET-1)
        || (o[0] == 192 && o[1] == 0 && o[2] == 2)
        // 192.168.0.0/16 (RFC 1918)
        || (o[0] == 192 && o[1] == 168)
        // 198.18.0.0/15 (benchmarking)
        || (o[0] == 198 && (o[1] & 0xfe) == 18)
        // 198.51.100.0/24 (TEST-NET-2)
        || (o[0] == 198 && o[1] == 51 && o[2] == 100)
        // 203.0.113.0/24 (TEST-NET-3)
        || (o[0] == 203 && o[1] == 0 && o[2] == 113)
        // 224.0.0.0/4 (multicast)
        || v4.is_multicast()
        // 240.0.0.0/4 (reserved + 255.255.255.255 broadcast)
        || o[0] >= 240
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocked_and_public_ips_cover_v4_v6_transitions_and_metadata() {
        for addr in [
            "127.0.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "100.64.0.1",
            "100.100.100.200",
            "169.254.169.254",
            "169.254.170.2",
            "0.0.0.0",
            "192.0.0.1",
            "192.0.2.1",
            "198.18.0.1",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "240.0.0.1",
            "255.255.255.255",
            "::1",
            "::",
            "fc00::1",
            "fd00:ec2::254",
            "fd12::1",
            "fe80::1",
            "fec0::1",
            "ff02::1",
            "100::1",
            "2001:db8::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::ffff:10.0.0.1",
            "::127.0.0.1",
            "::169.254.169.254",
            "64:ff9b::7f00:1",
            "64:ff9b::a9fe:a9fe",
            "64:ff9b:1::808:808",
            "2002:a00:1::",
            "2002:a9fe:a9fe::",
            "2001::1:2:3:4",
        ] {
            let ip: IpAddr = addr.parse().unwrap();
            assert!(is_blocked_ip(ip), "{addr} must be blocked");
        }

        for addr in [
            "8.8.8.8",
            "140.82.112.3",
            "172.32.0.1",
            "100.128.0.1",
            "2606:4700::1111",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
            "2002:808:808::",
        ] {
            let ip: IpAddr = addr.parse().unwrap();
            assert!(!is_blocked_ip(ip), "{addr} must be allowed");
            assert!(!is_cloud_metadata_ip(ip), "{addr} is not metadata");
        }
    }

    #[test]
    fn cloud_metadata_ips_are_never_allowlistable() {
        let wide = EgressAllowlist::parse(Some(
            "169.254.0.0/16,100.64.0.0/10,fc00::/7,imds.corp.internal",
        ))
        .unwrap();
        let policy = EgressPolicy::restricted_with_allowlist(wide);
        // Teredo encoding of 169.254.169.254: inverted bytes are 0x56, 0x01, 0x56, 0x01.
        let teredo_imds = "2001:0000:4136:e378:8000:63bf:5601:5601";
        for meta in [
            "169.254.169.254",
            "169.254.170.2",
            "169.254.169.253",
            "169.254.169.123",
            "100.100.100.200",
            "fd00:ec2::254",
            "::ffff:169.254.169.254",
            "::169.254.169.254",
            "64:ff9b::a9fe:a9fe",
            "2002:a9fe:a9fe::",
            teredo_imds,
        ] {
            let ip: IpAddr = meta.parse().unwrap();
            assert!(
                is_cloud_metadata_ip(ip),
                "{meta} must be detected as metadata"
            );
            assert!(
                matches!(
                    policy.check_ip(Some("imds.corp.internal"), ip),
                    Err(EgressBlockReason::CloudMetadata(_))
                ),
                "{meta} must be refused even with overlapping allowlist"
            );
        }
    }

    #[test]
    fn allowlist_parsing_and_matching_hosts_suffixes_and_cidrs() {
        assert!(EgressAllowlist::parse(None).unwrap().is_empty());
        assert!(EgressAllowlist::parse(Some("  ")).unwrap().is_empty());

        let allow = EgressAllowlist::parse(Some(
            "GHE.Corp.Internal., *.gitlab.corp.net, 10.20.0.0/16, 192.168.50.10, fd12:3456::/32",
        ))
        .unwrap();
        assert_eq!(allow.len(), 5);

        assert!(allow.allows_host("ghe.corp.internal"));
        assert!(allow.allows_host("GHE.CORP.INTERNAL."));
        assert!(!allow.allows_host("other.corp.internal"));
        assert!(allow.allows_host("team.gitlab.corp.net"));
        assert!(allow.allows_host("a.b.gitlab.corp.net"));
        assert!(!allow.allows_host("gitlab.corp.net"));

        assert!(allow.allows_ip("10.20.1.5".parse().unwrap()));
        assert!(allow.allows_ip("::ffff:10.20.1.5".parse().unwrap()));
        assert!(!allow.allows_ip("10.21.1.5".parse().unwrap()));
        assert!(allow.allows_ip("192.168.50.10".parse().unwrap()));
        assert!(!allow.allows_ip("192.168.50.11".parse().unwrap()));
        assert!(allow.allows_ip("fd12:3456::1".parse().unwrap()));
        assert!(!allow.allows_ip("fd12:9999::1".parse().unwrap()));

        for bad in [
            "https://ghe.corp.internal",
            "ghe.corp.internal:8443",
            "ghe.corp.internal/org/repo",
            "10.0.0.0/33",
            "fd00::/129",
            "not-an-ip/16",
            "*",
            "*.",
            "a.*.corp.net",
            "-bad.corp.net",
        ] {
            let err = EgressAllowlist::parse(Some(bad)).unwrap_err();
            assert!(err.contains(EGRESS_ALLOWLIST_ENV), "{bad}: {err}");
        }
    }

    #[test]
    fn policy_for_daemon_keeps_desktop_unrestricted_and_cloud_locked() {
        let allow = EgressAllowlist::parse(Some("ghe.corp.internal,10.20.0.0/16")).unwrap();

        let desktop = EgressPolicy::for_daemon(TenantKind::SelfHosted, false, &allow);
        assert!(!desktop.is_restricted());
        assert!(desktop
            .check_ip(Some("127.0.0.1"), "127.0.0.1".parse().unwrap())
            .is_ok());

        let sh_orch = EgressPolicy::for_daemon(TenantKind::SelfHosted, true, &allow);
        assert!(sh_orch.is_restricted());
        assert!(sh_orch
            .check_ip(Some("ghe.corp.internal"), "10.99.0.1".parse().unwrap())
            .is_ok());
        assert!(sh_orch
            .check_ip(Some("other.internal"), "10.20.5.6".parse().unwrap())
            .is_ok());
        assert!(sh_orch
            .check_ip(Some("other.internal"), "10.99.0.1".parse().unwrap())
            .is_err());

        // Cloud ignores operator allowlist completely.
        let cloud = EgressPolicy::for_daemon(TenantKind::Cloud, true, &allow);
        assert!(cloud.is_restricted());
        assert!(cloud.allowlist().unwrap().is_empty());
        assert!(cloud
            .check_ip(Some("ghe.corp.internal"), "10.20.5.6".parse().unwrap())
            .is_err());
        assert!(cloud
            .check_ip(Some("github.com"), "140.82.112.3".parse().unwrap())
            .is_ok());
    }
}
