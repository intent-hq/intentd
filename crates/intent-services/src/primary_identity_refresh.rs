//! The primary principal's forge identity refresh at startup, as the
//! one-shot job [`PRIMARY_IDENTITY_REFRESH_JOB`]
//! ([`PrimaryIdentityRefreshJob`]) on the job runner of both daemons
//! (`crate::jobs`; node mode too, as backend upkeep).
//!
//! A primary row that predates the forge connection stays `login: null`
//! until something refreshes it (intent-hq/intent#5534). Each runner start
//! seeds the job when the daemon holds a forge credential: a GitHub token
//! that resolves, or a GitLab token for the bound instance (local lookups,
//! no network; a daemon with neither seeds nothing). One run reads the
//! primary row: a linked row needs nothing and the run succeeds; an
//! unlinked one gets one bounded refresh from the forge the
//! `identity.provider` setting selects (`GET /user`;
//! [`Services::refresh_primary_identity_if_connected`], at most
//! `IDENTITY_REFRESH_TIMEOUT` on the network). A refresh is safe to
//! repeat: it writes the profile the forge returns.
//!
//! On success the row is deleted; a forge that answers that the credential
//! is not connected (rejected, or not the selected forge) is a success too,
//! with nothing to retry. An unreachable forge or a timeout fails the run:
//! it takes the runner's backoff (30 s, doubling) and the job goes `dead`
//! after [`crate::jobs::DEFAULT_MAX_ATTEMPTS`] attempts, kept for
//! diagnostics. A start while the row is pending keeps it (its due
//! time and attempts); a start while it is dead revives it
//! ([`crate::jobs::JobSpec::revive_dead`]) with fresh attempts, as the old
//! startup call tried once per start. `principal.me` and the roster reads
//! still refresh on their own, at most once per `IDENTITY_REFRESH_INTERVAL`
//! across those sites. Each attempt of the job stamps that instant, so they
//! wait out the interval after it; the job itself does not wait for them
//! (its retries would otherwise skip), so a roster read just before the
//! job's first run can cost one more `GET /user`.

use intent_core::{with_caller, Caller};

use crate::jobs::{JobContext, JobFuture, JobHandler, JobNext, JobSpec, WantedFuture};
use crate::Services;

/// The job kind of the startup identity refresh
/// ([`PrimaryIdentityRefreshJob`]).
pub const PRIMARY_IDENTITY_REFRESH_JOB: &str = "identity.primary-refresh";

/// The startup identity refresh as a one-shot job, due at once, revived
/// when dead. See the [module docs](self).
#[derive(Debug, Clone, Copy, Default)]
pub struct PrimaryIdentityRefreshJob;

impl JobHandler for PrimaryIdentityRefreshJob {
    fn spec(&self) -> JobSpec {
        JobSpec::one_shot(PRIMARY_IDENTITY_REFRESH_JOB, "").with_revive_dead()
    }

    /// Only while the daemon holds a forge credential (no network).
    fn wanted(&self, services: &Services) -> WantedFuture {
        let services = services.clone();
        Box::pin(async move { services.holds_forge_credential().await })
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let services = ctx.services().clone();
        Box::pin(async move {
            with_caller(Caller::Daemon, services.refresh_unlinked_primary_identity()).await?;
            Ok(JobNext::Period)
        })
    }
}

impl Services {
    /// One run of [`PrimaryIdentityRefreshJob`]: refreshes the primary
    /// principal's forge identity when its row is still unlinked, awaiting
    /// the bounded refresh; a linked row is left alone.
    pub(crate) async fn refresh_unlinked_primary_identity(&self) -> intent_core::Result<()> {
        let primary = self.store.get_primary_principal().await?;
        if !primary.is_primary || primary.login.is_some() {
            return Ok(());
        }
        self.stamp_primary_identity_refresh().await;
        // The run is a task of the settings task group (the runner's), as
        // the detached refresh's owner is.
        let mut this = self.clone();
        this.primary_auth_admitted = true;
        if this
            .refresh_primary_identity_if_connected(primary)
            .await?
            .is_none()
        {
            tracing::debug!("primary identity refresh: no forge identity is connected");
        }
        Ok(())
    }

    /// Whether the daemon holds a forge credential, by local lookups only:
    /// a GitHub token that resolves ([`Self::identity_source_control`]), or
    /// a GitLab token for the bound instance ([`Self::own_gitlab_token`]).
    async fn holds_forge_credential(&self) -> bool {
        if self.identity_source_control().await.is_ok() {
            return true;
        }
        match self.bound_gitlab_host() {
            Some(host) => self.own_gitlab_token(&host).await.is_some(),
            None => false,
        }
    }
}

#[cfg(test)]
mod tests;
