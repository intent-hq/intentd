//! Intent cloud sign-ins on a cloud tenant (monorepo cloud accounts design
//! §6.2, §6.3): admission mirrors the account API's user as a host member
//! with the token's role, and later checks re-read that mirror and the
//! revocation set.

use std::sync::Arc;

use intent_core::cloud_session::{
    CloudAdmission, CloudAuthority, CloudRefusal, CloudSession, CLOUD_IDENTITY_HOST,
    CLOUD_IDENTITY_PROVIDER,
};
use intent_core::{now_iso, HostMemberRole, HostRole, Principal, PrincipalId, PrincipalIdentity};
use serde_json::json;

use crate::Services;

/// The principal an Intent cloud user is mirrored as.
pub(crate) fn cloud_identity(user: &str) -> PrincipalIdentity {
    PrincipalIdentity {
        provider: CLOUD_IDENTITY_PROVIDER.to_owned(),
        host: CLOUD_IDENTITY_HOST.to_owned(),
        external_user_id: user.to_owned(),
    }
}

/// The process's cloud authority, bound to the tenant these services
/// serve.
#[derive(Clone)]
pub(crate) struct CloudTenant {
    pub(crate) authority: Arc<dyn CloudAuthority>,
    pub(crate) tenant: String,
}

impl Services {
    pub(crate) async fn cloud_admit_op(
        &self,
        token: String,
        tenant: String,
    ) -> Result<CloudAdmission, CloudRefusal> {
        if !self.tenant_kind.is_cloud() {
            return Err(CloudRefusal::Unauthorized);
        }
        let Some(cloud) = self.cloud_authority.clone() else {
            return Err(CloudRefusal::Unavailable);
        };
        // The routed tenant is these services' tenant: a listener that
        // mounted them under another name must not widen the audience.
        if cloud.tenant != tenant {
            return Err(CloudRefusal::WrongTenant);
        }
        let identity = cloud.authority.verify(&token, &tenant).await?;
        if identity.tenant != tenant {
            return Err(CloudRefusal::WrongTenant);
        }
        let now = now_iso();
        let principal = Principal {
            id: PrincipalId::new(),
            github_user_id: None,
            identity: Some(cloud_identity(&identity.user)),
            login: None,
            display_name: identity.name.clone(),
            avatar_url: identity.avatar.clone(),
            is_primary: false,
            created_at: now.clone(),
            updated_at: now,
        };
        let mirrored = self
            .store
            .mirror_host_member_at(&principal, identity.role, identity.generation)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "cloud sign-in: the member could not be mirrored");
                CloudRefusal::Unavailable
            })?;
        // The member was written at a newer generation than the token's
        // with another role: the token's role is out of date, and a fresh
        // token carries the current one.
        if mirrored.role != identity.role {
            tracing::debug!("cloud sign-in refused: the token's role is older than the member's");
            return Err(CloudRefusal::Unauthorized);
        }
        let principal = mirrored.principal;
        if mirrored.membership_added || mirrored.role_changed {
            self.cloud_member_changed(&principal, mirrored.role, mirrored.membership_added)
                .await;
        } else {
            self.presence_profile_changed(&principal).await;
        }
        Ok(CloudAdmission {
            host_role: HostMemberRole::host_role(false, Some(mirrored.role)),
            principal_id: principal.id,
            session: identity.session(),
        })
    }

    /// Publish a mirrored member's arrival or role change, as an invite
    /// join does.
    pub(crate) async fn cloud_member_changed(
        &self,
        principal: &Principal,
        role: HostMemberRole,
        added: bool,
    ) {
        self.presence_profile_changed(principal).await;
        let revision = self
            .store
            .host_membership_state()
            .await
            .map(|state| state.revision)
            .unwrap_or_default();
        let host_role = HostMemberRole::host_role(false, Some(role));
        let _ = self
            .host_membership_event(
                intent_core::events::HOST_MEMBERS_CHANGED,
                json!({
                    "revision": revision,
                    "principalId": principal.id,
                    "hostRole": host_role,
                    "action": if added { "added" } else { "roleChanged" },
                }),
            )
            .await;
        if added {
            self.emit_presence_for_memberships(&principal.id).await;
        }
    }

    pub(crate) async fn cloud_credential_current_op(
        &self,
        principal_id: PrincipalId,
        session: CloudSession,
        admitted_role: HostRole,
    ) -> intent_core::Result<bool> {
        let Some(cloud) = self.cloud_authority.as_ref() else {
            return Ok(false);
        };
        if !self.tenant_kind.is_cloud()
            || session.tenant != cloud.tenant
            || cloud.authority.is_revoked(&session)
        {
            return Ok(false);
        }
        // The principal is the one mirrored for the session's user.
        let principal = match self.store.get_principal(&principal_id).await {
            Ok(principal) => principal,
            Err(intent_core::Error::NotFound(_)) => return Ok(false),
            Err(error) => return Err(error),
        };
        if principal.identity != Some(cloud_identity(&session.user)) {
            return Ok(false);
        }
        Ok(self.store.get_host_role(&principal_id).await? == admitted_role)
    }
}
