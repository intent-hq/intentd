//! `cloud.membership.reconcile` (monorepo cloud accounts design §6.6): a
//! cloud tenant's host members follow the account API. A sign-in mirrors
//! its user ([`Services::cloud_admit_op`]); this job removes the mirrored
//! members the account API no longer lists, and moves the role of those it
//! lists with another. It runs when the tenant opens, every
//! [`CLOUD_MEMBERSHIP_RECONCILE_PERIOD`], and at once when a revocation for
//! one of the tenant's users arrives ([`Services::wake_cloud_membership`]),
//! so a removal NATS missed is still applied.
//!
//! Members the account API lists that never signed in are not mirrored:
//! they get a principal on their first sign-in.

use std::collections::HashMap;
use std::time::Duration;

use intent_core::{Caller, Error, HostMemberRole, Result};

use crate::jobs::{JobContext, JobFuture, JobHandler, JobNext, JobSpec, WantedFuture};
use crate::Services;

/// The job's kind (key `""`: one per tenant).
pub const CLOUD_MEMBERSHIP_RECONCILE_JOB: &str = "cloud.membership.reconcile";

/// Time between two reconciles when nothing wakes the job.
pub const CLOUD_MEMBERSHIP_RECONCILE_PERIOD: Duration = Duration::from_secs(10 * 60);

/// What one reconcile changed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CloudMembershipReconcile {
    /// Mirrored members removed: the account API no longer lists them.
    pub removed: Vec<String>,
    /// Mirrored members whose role moved to the account API's.
    pub role_changed: Vec<String>,
}

/// The periodic [`CLOUD_MEMBERSHIP_RECONCILE_JOB`], wanted only on a cloud
/// tenant with a cloud authority.
pub struct CloudMembershipReconcileJob {
    period: Duration,
}

impl CloudMembershipReconcileJob {
    #[must_use]
    pub const fn new(period: Duration) -> Self {
        Self { period }
    }
}

impl JobHandler for CloudMembershipReconcileJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(CLOUD_MEMBERSHIP_RECONCILE_JOB, self.period)
    }

    fn wanted(&self, services: &Services) -> WantedFuture {
        let wanted = services.tenant_kind().is_cloud() && services.cloud_authority.is_some();
        Box::pin(std::future::ready(wanted))
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let services = ctx.services().clone();
        Box::pin(async move {
            let changed = services.reconcile_cloud_members().await?;
            if !changed.removed.is_empty() || !changed.role_changed.is_empty() {
                tracing::info!(
                    removed = changed.removed.len(),
                    role_changed = changed.role_changed.len(),
                    "cloud membership reconciled with the account API"
                );
            }
            Ok(JobNext::Period)
        })
    }
}

impl Services {
    /// Bring the mirrored host members in line with the account API's
    /// member list: remove the unlisted ones (as the daemon, through the
    /// same path as `host.members.remove`, which closes their connections)
    /// and move changed roles. A tenant the account API does not know is
    /// left as it is.
    ///
    /// # Errors
    /// When the account API cannot answer, or a store read or write fails;
    /// the job retries.
    pub async fn reconcile_cloud_members(&self) -> Result<CloudMembershipReconcile> {
        let mut changed = CloudMembershipReconcile::default();
        let Some(cloud) = self.cloud_authority.clone() else {
            return Ok(changed);
        };
        if !self.tenant_kind.is_cloud() {
            return Ok(changed);
        }
        let listed = match cloud.authority.tenant_members(&cloud.tenant).await {
            Ok(Some(members)) => members,
            Ok(None) => {
                tracing::warn!(
                    tenant = %cloud.tenant,
                    "the account API does not know this tenant: its members are left as they are"
                );
                return Ok(changed);
            }
            Err(_) => {
                return Err(Error::Internal(
                    "the account API's member list is unavailable".into(),
                ))
            }
        };
        let listed: HashMap<&str, HostMemberRole> = listed
            .iter()
            .map(|member| (member.user.as_str(), member.role))
            .collect();
        let mirrored = self
            .store
            .list_mirrored_host_members(
                intent_core::cloud_session::CLOUD_IDENTITY_PROVIDER,
                intent_core::cloud_session::CLOUD_IDENTITY_HOST,
            )
            .await?;
        for row in mirrored {
            match listed.get(row.external_user_id.as_str()) {
                None => {
                    let services = self.clone();
                    let principal = row.principal_id.clone();
                    intent_core::with_caller(Caller::Daemon, async move {
                        services.host_members_remove_op(&principal).await
                    })
                    .await?;
                    changed.removed.push(row.external_user_id);
                }
                Some(role) if *role != row.role => {
                    let principal = self.store.get_principal(&row.principal_id).await?;
                    let mirrored = self.store.mirror_host_member(&principal, *role).await?;
                    if mirrored.role_changed {
                        self.cloud_member_changed(&mirrored.principal, mirrored.role, false)
                            .await;
                        changed.role_changed.push(row.external_user_id);
                    }
                }
                Some(_) => {}
            }
        }
        Ok(changed)
    }

    /// On the tenant's owner, wake the reconcile each time the cloud
    /// authority reports a revocation that may change this tenant's
    /// membership, until the tenant stops. Nothing on a replica (it runs no
    /// jobs) or off a cloud tenant.
    pub fn follow_cloud_membership_changes(&self) {
        let Some(cloud) = self.cloud_authority.clone() else {
            return;
        };
        if !self.tenant_kind.is_cloud() || self.is_replica() {
            return;
        }
        let Some(mut feed) = cloud.authority.membership_changes() else {
            return;
        };
        let services = self.clone();
        let _ = self.settings_tasks.spawn(async move {
            loop {
                let notice = tokio::select! {
                    () = services.settings_tasks.closed() => return,
                    notice = feed.recv() => notice,
                };
                match notice {
                    // An empty name stands for every tenant.
                    Ok(tenant) if !tenant.is_empty() && tenant != cloud.tenant => {}
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        services.wake_cloud_membership().await;
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
            }
        });
    }

    /// Make [`CLOUD_MEMBERSHIP_RECONCILE_JOB`] due at once (a revocation
    /// for one of the tenant's users arrived). Best effort: the periodic
    /// run catches anything this misses.
    pub async fn wake_cloud_membership(&self) {
        if let Err(error) = self
            .pull_job_due(CLOUD_MEMBERSHIP_RECONCILE_JOB, "", Duration::ZERO)
            .await
        {
            tracing::debug!(%error, "the cloud membership reconcile could not be woken");
        }
    }
}
