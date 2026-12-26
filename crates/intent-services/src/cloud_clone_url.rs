//! Clone-URL admission for server-side checkouts on cloud tenants and
//! self-hosted orchestrators.
//!
//! When an orchestrator (`TenantKind::Cloud` or `TenantKind::SelfHosted` in
//! orchestrator mode) clones a repository from tenant input, the URL must not
//! reach the server's private network or cloud instance metadata endpoints:
//! only `https` is accepted, embedded credentials are rejected, and every
//! literal or DNS-resolved IP is checked against [`intent_core::EgressPolicy`].
//!
//! Desktop `intentd` (`EgressPolicy::Unrestricted`) is not restricted.
//! Self-hosted orchestrators may permit private GitHub Enterprise / GitLab
//! endpoints via `INTENTD_EGRESS_ALLOWLIST` (cloud metadata endpoints remain
//! unconditionally blocked, and `TenantKind::Cloud` always uses an empty
//! allow-list).

use intent_core::{EgressPolicy, Error, Result, TenantKind, EGRESS_ALLOWLIST_ENV};
use intent_git::egress_proxy::validate_https_url_with_dns;

fn refused(kind: TenantKind, detail: impl std::fmt::Display) -> Error {
    match kind {
        TenantKind::Cloud => Error::CloudManaged(format!(
            "workspace.create: this clone URL is not allowed for an Intent cloud tenant: {detail}"
        )),
        TenantKind::SelfHosted => Error::OrchestratorMode(format!(
            "clone URL refused by orchestrator SSRF policy: {detail}; \
             add the host or CIDR to {EGRESS_ALLOWLIST_ENV} to allow a private forge"
        )),
    }
}

/// Refuse `url` as a server-side clone source under `policy`.
///
/// # Errors
///
/// [`Error::CloudManaged`] for a cloud tenant or [`Error::OrchestratorMode`]
/// for a self-hosted orchestrator when `policy` is restricted and `url` is not
/// `https`, carries credentials, has no host, fails to resolve, or resolves to
/// a blocked address.
pub(crate) async fn check_for_policy(
    kind: TenantKind,
    policy: &EgressPolicy,
    url: &str,
) -> Result<()> {
    if !policy.is_restricted() {
        return Ok(());
    }
    validate_https_url_with_dns(url, policy)
        .await
        .map(|_| ())
        .map_err(|err| refused(kind, err))
}

#[cfg(test)]
mod tests {
    use intent_core::EgressAllowlist;

    use super::*;

    async fn cloud(url: &str) -> Result<()> {
        check_for_policy(TenantKind::Cloud, &EgressPolicy::restricted_default(), url).await
    }

    async fn self_hosted_orch(url: &str, allow: Option<&str>) -> Result<()> {
        let allowlist = EgressAllowlist::parse(allow).unwrap();
        let policy = EgressPolicy::for_daemon(TenantKind::SelfHosted, true, &allowlist);
        check_for_policy(TenantKind::SelfHosted, &policy, url).await
    }

    fn is_cloud_managed(r: &Result<()>) -> bool {
        matches!(r, Err(Error::CloudManaged(_)))
    }

    fn is_orchestrator_mode(r: &Result<()>) -> bool {
        matches!(r, Err(Error::OrchestratorMode(_)))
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
            assert!(
                is_orchestrator_mode(&self_hosted_orch(url, None).await),
                "{url} must be refused on self-hosted orchestrator"
            );
        }
    }

    #[tokio::test]
    async fn cloud_and_self_hosted_orchestrators_refuse_private_loopback_and_metadata_hosts() {
        for url in [
            "https://127.0.0.1/o/r.git",
            "https://localhost/o/r.git",
            "https://10.0.0.5/o/r.git",
            "https://192.168.1.2:8443/o/r.git",
            "https://169.254.169.254/latest/meta-data",
            "https://[fd00:ec2::254]/latest/meta-data",
            "https://[::1]/o/r.git",
            "https://[::ffff:10.0.0.1]/o/r.git",
            "https://[fd00::1]/o/r.git",
        ] {
            assert!(is_cloud_managed(&cloud(url).await), "{url} must be refused");
            let sh = self_hosted_orch(url, None).await;
            assert!(
                is_orchestrator_mode(&sh),
                "{url} must be refused on self-hosted orchestrator, got {sh:?}"
            );
            assert!(
                sh.unwrap_err().to_string().contains(EGRESS_ALLOWLIST_ENV),
                "{url} refusal must mention {EGRESS_ALLOWLIST_ENV}"
            );
        }
    }

    #[tokio::test]
    async fn self_hosted_allowlist_permits_private_forge_cidr_while_blocking_metadata_and_cloud() {
        self_hosted_orch("https://10.20.1.5/o/r.git", Some("10.20.0.0/16"))
            .await
            .expect("allowlisted CIDR must succeed on self-hosted orchestrator");

        // Non-allowlisted private IP still blocked.
        assert!(is_orchestrator_mode(
            &self_hosted_orch("https://10.99.1.5/o/r.git", Some("10.20.0.0/16")).await
        ));

        // Cloud metadata stays blocked even with wide overlapping CIDR.
        assert!(is_orchestrator_mode(
            &self_hosted_orch(
                "https://169.254.169.254/latest/meta-data",
                Some("169.254.0.0/16")
            )
            .await
        ));
        assert!(is_orchestrator_mode(
            &self_hosted_orch("https://[fd00:ec2::254]/latest/meta-data", Some("fc00::/7")).await
        ));

        // Cloud ignores operator allowlist.
        let allow = EgressAllowlist::parse(Some("10.20.0.0/16")).unwrap();
        let cloud_policy = EgressPolicy::for_daemon(TenantKind::Cloud, true, &allow);
        assert!(is_cloud_managed(
            &check_for_policy(
                TenantKind::Cloud,
                &cloud_policy,
                "https://10.20.1.5/o/r.git"
            )
            .await
        ));
    }

    #[tokio::test]
    async fn a_cloud_tenant_clone_url_refuses_embedded_credentials() {
        assert!(is_cloud_managed(
            &cloud("https://x:tok@140.82.112.3/o/r.git").await
        ));
        assert!(is_orchestrator_mode(
            &self_hosted_orch("https://x:tok@140.82.112.3/o/r.git", None).await
        ));
    }

    #[tokio::test]
    async fn a_cloud_tenant_clone_url_accepts_a_public_https_address() {
        cloud("https://140.82.112.3/o/r.git").await.unwrap();
        self_hosted_orch("https://140.82.112.3/o/r.git", None)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_desktop_daemon_clone_url_is_not_checked() {
        let desktop =
            EgressPolicy::for_daemon(TenantKind::SelfHosted, false, &EgressAllowlist::default());
        for url in [
            "http://127.0.0.1/o/r.git",
            "git@github.com:o/r.git",
            "/srv/r",
        ] {
            check_for_policy(TenantKind::SelfHosted, &desktop, url)
                .await
                .unwrap();
        }
    }
}
