//! Clone-URL admission for a cloud tenant's server-side checkout.
//!
//! A cloud tenant's `workspace.create` with a `githubUrl` needs a machine
//! or sandbox home, but the server still clones the hub repository the
//! home pushes to. The URL is the tenant's input, so that clone must not
//! reach the server's own network: only `https` is accepted, and a host that is, or resolves to,
//! a loopback, private, link-local or otherwise blocked address is
//! refused, with the same address rules as `app.network.fetch`
//! ([`crate::app_ops::network::is_blocked_ip`]). Self-hosted tenants are
//! not checked: their server is their own host.

use std::net::IpAddr;

use intent_core::{Error, Result, TenantKind};

use crate::app_ops::network::is_blocked_ip;

fn refused(detail: impl std::fmt::Display) -> Error {
    Error::CloudManaged(format!(
        "workspace.create: this clone URL is not allowed for an Intent cloud tenant: {detail}"
    ))
}

/// Refuse `url` as a server-side clone source for a `kind` tenant.
///
/// # Errors
///
/// [`Error::CloudManaged`] for a cloud tenant when `url` is not `https`,
/// has no host, carries credentials, or its host is or resolves to a
/// blocked address (or does not resolve).
pub(crate) async fn check(kind: TenantKind, url: &str) -> Result<()> {
    if !kind.is_cloud() {
        return Ok(());
    }
    let parsed = url::Url::parse(url.trim()).map_err(|_| refused("not an https URL"))?;
    if parsed.scheme() != "https" {
        return Err(refused(format!(
            "scheme `{}` (only https)",
            parsed.scheme()
        )));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(refused("credentials in the URL"));
    }
    let port = parsed.port_or_known_default().unwrap_or(443);
    let addrs: Vec<IpAddr> = match parsed.host() {
        Some(url::Host::Ipv4(a)) => vec![IpAddr::V4(a)],
        Some(url::Host::Ipv6(a)) => vec![IpAddr::V6(a)],
        Some(url::Host::Domain(d)) => tokio::net::lookup_host((d, port))
            .await
            .map_err(|_| refused(format!("host `{d}` does not resolve")))?
            .map(|a| a.ip())
            .collect(),
        None => return Err(refused("no host")),
    };
    if addrs.is_empty() {
        return Err(refused("host does not resolve"));
    }
    if let Some(bad) = addrs.into_iter().find(|ip| is_blocked_ip(*ip)) {
        return Err(refused(format!(
            "the address {bad} is on a blocked network"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn cloud(url: &str) -> Result<()> {
        check(TenantKind::Cloud, url).await
    }

    fn is_cloud_managed(r: &Result<()>) -> bool {
        matches!(r, Err(Error::CloudManaged(_)))
    }

    #[tokio::test]
    async fn a_cloud_tenant_clone_url_must_be_https() {
        for url in [
            "http://github.com/o/r.git",
            "ssh://git@github.com/o/r.git",
            "git://github.com/o/r.git",
            "file:///etc",
            "git@github.com:o/r.git",
            "/srv/repos/r",
        ] {
            assert!(is_cloud_managed(&cloud(url).await), "{url} must be refused");
        }
    }

    #[tokio::test]
    async fn a_cloud_tenant_clone_url_refuses_private_and_loopback_hosts() {
        for url in [
            "https://127.0.0.1/o/r.git",
            "https://localhost/o/r.git",
            "https://10.0.0.5/o/r.git",
            "https://192.168.1.2:8443/o/r.git",
            "https://169.254.169.254/latest/meta-data",
            "https://[::1]/o/r.git",
            "https://[::ffff:10.0.0.1]/o/r.git",
            "https://[fd00::1]/o/r.git",
        ] {
            assert!(is_cloud_managed(&cloud(url).await), "{url} must be refused");
        }
    }

    #[tokio::test]
    async fn a_cloud_tenant_clone_url_refuses_embedded_credentials() {
        assert!(is_cloud_managed(
            &cloud("https://x:tok@140.82.112.3/o/r.git").await
        ));
    }

    #[tokio::test]
    async fn a_cloud_tenant_clone_url_accepts_a_public_https_address() {
        cloud("https://140.82.112.3/o/r.git").await.unwrap();
    }

    #[tokio::test]
    async fn a_self_hosted_tenant_clone_url_is_not_checked() {
        for url in [
            "http://127.0.0.1/o/r.git",
            "git@github.com:o/r.git",
            "/srv/r",
        ] {
            check(TenantKind::SelfHosted, url).await.unwrap();
        }
    }
}
