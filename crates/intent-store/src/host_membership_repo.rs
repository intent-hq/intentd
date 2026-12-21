//! Host authority storage. Each join/removal takes the `SQLite` write lock
//! before checking authority and keeps it until every related row commits.
//! Services must verify link secrets/proofs before calling, and invalidate
//! caches/egress after commit. No workspace grant is synthesized for members.

use intent_core::{
    now_iso, EventDeliveryAccess, HostInvite, HostMember, HostMemberRole, HostMembershipState,
    HostRole, Principal, PrincipalId, PrincipalIdentity, WorkspaceId, WorkspaceRole,
};
use sqlx::{sqlite::SqliteRow, Row, SqliteConnection};

use crate::principal_repo::{
    bind_identity, bind_principal, map_principal_row, principal_authority_changes, INVITE_OPEN,
    PRINCIPAL_BY_IDENTITY, PRINCIPAL_COLUMNS, PRINCIPAL_UPSERT_SET,
};
use crate::{enum_from_db, Error, Result, Store};

const HOST_INVITE_COLUMNS: &str = "id, secret_hash, secret, created_by_principal_id, \
    pin_identity_provider, pin_instance_host, pin_external_user_id, pin_login, \
    created_at, expires_at, redeemed_at, redeemed_by_principal_id, revoked_at, redemption_count";

// SQLite date arithmetic rounds fractional seconds. Include the rounded
// boundary and apply HostInvite::is_open_at to those candidates in Rust.
const HOST_INVITE_CANDIDATE: &str = "revoked_at IS NULL AND redeemed_at IS NULL \
    AND redemption_count = 0 AND julianday(expires_at) >= julianday(?)";

/// A validated current owner, held through a synchronous queue pop. The open
/// write transaction (`SQLite` `BEGIN IMMEDIATE`, or the Postgres tenant
/// writer lock) excludes changes to both role and the exact personal
/// credential. Dropping it rolls back; it never writes.
pub struct OwnerQueuePermit {
    _transaction: PermitTransaction,
}

enum PermitTransaction {
    Sqlite(
        #[expect(dead_code, reason = "held only for its lock")]
        sqlx::Transaction<'static, sqlx::Sqlite>,
    ),
    #[cfg(feature = "postgres")]
    Postgres(#[expect(dead_code, reason = "held only for its lock")] crate::postgres::WriteTx),
}

impl OwnerQueuePermit {
    #[cfg(feature = "postgres")]
    pub(crate) fn postgres(transaction: crate::postgres::WriteTx) -> Self {
        Self {
            _transaction: PermitTransaction::Postgres(transaction),
        }
    }
}

/// A roster and its revision read from one `SQLite` snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostMembersSnapshot {
    pub members: Vec<HostMember>,
    pub revision: u64,
}

/// A verified proof may mint a credential. A returning bearer is validated
/// again in the transaction and reused without rotation or a replacement row.
#[derive(Debug, Clone, Copy)]
pub enum HostJoinCredential<'a> {
    Proof {
        token_hash: &'a str,
        authorization_generation: u64,
    },
    Existing {
        token_hash: &'a str,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostInviteJoinOutcome {
    Joined {
        principal: Box<Principal>,
        membership_added: bool,
        revision: u64,
    },
    NotFound,
    Redeemed,
    Revoked,
    Expired,
    PinMismatch,
    OwnerSelfJoin,
    CredentialInvalid,
    AccessRevoked,
}

/// Durable part of a member removal. The service still owns queued-message
/// admission, cache invalidation, events and live connection closure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostMemberRemoval {
    pub removed: bool,
    pub revision: u64,
    pub credentials: u64,
    pub workspaces: Vec<WorkspaceId>,
    pub revoked_invites: Vec<String>,
    pub affected_workspaces: Vec<WorkspaceId>,
}

/// The result of [`Store::mirror_host_member`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MirroredHostMember {
    /// The principal as stored, resolved by its identity.
    pub principal: Principal,
    /// The role now stored.
    pub role: HostMemberRole,
    /// The principal was not a host member before.
    pub membership_added: bool,
    /// The principal was a host member with another role.
    pub role_changed: bool,
}

/// One host member of a directory, as [`Store::list_mirrored_host_members`]
/// returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MirroredMemberRow {
    pub principal_id: PrincipalId,
    /// The directory's user id (`principal.external_user_id`).
    pub external_user_id: String,
    pub role: HostMemberRole,
    /// The directory generation the member was last written at
    /// ([`Store::mirror_host_member_at`]); `None` when never given.
    pub generation: Option<i64>,
}

/// What a directory write does to a stored host member: a member last
/// written at a newer directory generation keeps its role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MirrorDecision {
    /// The role the member ends with.
    pub(crate) role: HostMemberRole,
    /// An existing member's role changes.
    pub(crate) role_changed: bool,
    /// An existing member records the write's generation.
    pub(crate) record_generation: bool,
}

impl MirrorDecision {
    /// `current` / `stored` are the member's role and generation (`None`
    /// when not a member); `role` / `at` are what the directory says and
    /// the generation it says it at.
    pub(crate) fn new(
        current: Option<HostMemberRole>,
        stored: Option<i64>,
        role: HostMemberRole,
        at: Option<i64>,
    ) -> Self {
        let Some(current) = current else {
            return Self {
                role,
                role_changed: false,
                record_generation: false,
            };
        };
        if let (Some(at), Some(stored)) = (at, stored) {
            if stored > at {
                return Self {
                    role: current,
                    role_changed: false,
                    record_generation: false,
                };
            }
        }
        Self {
            role,
            role_changed: current != role,
            record_generation: at.is_some() && at != stored,
        }
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Result::map_err passes its owned database error"
)]
fn db_error(error: sqlx::Error) -> Error {
    Error::Internal(format!("host membership storage failed: {error}"))
}

/// The host role from `principal.is_primary` and a `host_member.role`
/// column (`NULL` when the principal is not a host member).
pub(crate) fn host_role_of(row: &SqliteRow, is_primary: bool, column: &str) -> Result<HostRole> {
    let member = row
        .get::<Option<String>, _>(column)
        .as_deref()
        .map(HostMemberRole::from_db)
        .transpose()?;
    Ok(HostMemberRole::host_role(is_primary, member))
}

fn unsigned(row: &SqliteRow, column: &str) -> u64 {
    u64::try_from(row.get::<i64, _>(column)).unwrap_or(0)
}

async fn state_in_tx(conn: &mut SqliteConnection) -> Result<HostMembershipState> {
    let row = sqlx::query(
        "SELECT revision, member_count, authorization_generation FROM host_membership_state WHERE id = 1",
    )
    .fetch_one(conn)
    .await
    .map_err(db_error)?;
    Ok(HostMembershipState {
        revision: unsigned(&row, "revision"),
        member_count: unsigned(&row, "member_count"),
        authorization_generation: unsigned(&row, "authorization_generation"),
    })
}

impl Store {
    /// Whether a revoked principal still lacks a replacement authorization.
    /// Used at human queue drain, never for agent/automation continuations.
    ///
    /// # Errors
    /// Returns `Internal` on a database failure.
    pub async fn principal_instructions_revoked(&self, principal: &PrincipalId) -> Result<bool> {
        dispatch!(self, backend => backend.principal_instructions_revoked(principal).await)
    }

    /// Read durable counters, also suitable for taking a proof challenge's
    /// authorization-generation snapshot before its identity is known.
    ///
    /// # Errors
    /// Returns `Internal` for a database failure.
    pub async fn host_membership_state(&self) -> Result<HostMembershipState> {
        dispatch!(self, backend => backend.host_membership_state().await)
    }

    /// Resolve host authority without inspecting any workspace membership.
    ///
    /// # Errors
    /// Returns `NotFound` for an unknown principal, `Internal` on DB failure.
    pub async fn get_host_role(&self, principal_id: &PrincipalId) -> Result<HostRole> {
        dispatch!(self, backend => backend.get_host_role(principal_id).await)
    }

    /// Resolve host role, workspace access, and optional active-saved script
    /// status in one narrow query for `MembershipGate::allows`.
    ///
    /// # Errors
    /// Returns `Internal` on database or decoding failure.
    pub async fn event_delivery_access(
        &self,
        principal_id: &PrincipalId,
        workspace_id: Option<&WorkspaceId>,
        script_id: Option<&str>,
    ) -> Result<EventDeliveryAccess> {
        dispatch!(self, backend => backend.event_delivery_access(principal_id, workspace_id, script_id).await)
    }

    /// Owner first, then members by grant time and ID. Profiles and revision
    /// are read in the same statement, including on a no-repository host.
    ///
    /// # Errors
    /// Returns `Internal` for a database failure.
    pub async fn list_host_members(&self) -> Result<HostMembersSnapshot> {
        dispatch!(self, backend => backend.list_host_members().await)
    }

    /// Insert a new pinned invite; the creator must still be the primary.
    /// No linked owner profile or repository credential is consulted.
    ///
    /// # Errors
    /// Returns `InvalidInput` for an invalid invite/non-owner issuer, or
    /// `Internal` on database failure (including a duplicate invitation).
    pub async fn insert_host_invite(&self, invite: &HostInvite) -> Result<()> {
        dispatch!(self, backend => backend.insert_host_invite(invite).await)
    }

    /// Read only the host scope, retaining closed history.
    ///
    /// # Errors
    /// Returns `Internal` for a database failure.
    pub async fn get_host_invite(&self, id: &str) -> Result<Option<HostInvite>> {
        dispatch!(self, backend => backend.get_host_invite(id).await)
    }

    /// List open host invitations by creation time, then ID.
    ///
    /// # Errors
    /// Returns `Internal` for a database failure.
    pub async fn list_open_host_invites(&self) -> Result<Vec<HostInvite>> {
        dispatch!(self, backend => backend.list_open_host_invites().await)
    }

    /// Revoke only a usable host invitation. Unknown/wrong-scope IDs are
    /// `NotFound`; already closed invitations are an unchanged `false`.
    ///
    /// # Errors
    /// Returns `NotFound` for an unknown host invite, `Internal` on DB failure.
    pub async fn revoke_host_invite(&self, id: &str) -> Result<bool> {
        dispatch!(self, backend => backend.revoke_host_invite(id).await)
    }

    /// Redeem one verified host invite, resolving the full stable identity
    /// and atomically stamping the invite, granting membership, and minting
    /// (proof) or rechecking/reusing (accept) a credential. All refusals write
    /// nothing, even profile fields. Concurrent single-use losers are Redeemed.
    ///
    /// # Errors
    /// Returns `InvalidInput` for a missing identity/empty hash, `Internal`
    /// on database failure. A failed mint rolls back the entire join.
    pub async fn join_host_by_invite(
        &self,
        invite_id: &str,
        identity: &Principal,
        credential: HostJoinCredential<'_>,
    ) -> Result<HostInviteJoinOutcome> {
        dispatch!(self, backend => backend.join_host_by_invite(invite_id, identity, credential).await)
    }

    /// Remove an active host member and their direct collaborator grants,
    /// revoke all their bearer credentials and every usable workspace invite
    /// they issued (including previously used reusable links). Closed history,
    /// other people and workspace ownership remain intact. A no-op neither
    /// revokes a workspace guest nor advances any clock.
    ///
    /// # Errors
    /// Returns `InvalidInput` for the primary, `Internal` for a DB failure.
    pub async fn remove_host_member(
        &self,
        principal_id: &PrincipalId,
    ) -> Result<HostMemberRemoval> {
        dispatch!(self, backend => backend.remove_host_member(principal_id).await)
    }

    /// Owner removal, with authority checked under the same write transaction.
    ///
    /// # Errors
    /// Returns `Forbidden` for a non-primary actor, `InvalidInput` for the
    /// primary target, or `Internal` for a database failure.
    pub async fn remove_host_member_by_owner(
        &self,
        actor: &PrincipalId,
        principal_id: &PrincipalId,
    ) -> Result<HostMemberRemoval> {
        dispatch!(self, backend => backend.remove_host_member_by_owner(actor, principal_id).await)
    }

    /// Make `identity` a host member with `role`, as an external directory
    /// (the Intent cloud account API) says it is: resolve the principal by
    /// its identity (creating it with `identity`'s id when new), take the
    /// profile from `identity`, then add the membership or change its role.
    /// Adding a principal that was removed before clears its instruction
    /// revocation. A role change bumps the roster revision, the
    /// authorization generation and the member's repository authority
    /// revision. Nothing is written when nothing differs.
    ///
    /// The store does not close live connections: a caller that gets
    /// `role_changed` must make connections admitted under the old role
    /// re-check theirs (the server's cloud credential check compares the
    /// admitted role with this one).
    ///
    /// `admin` only changes [`HostRole`]. The store's other owner checks
    /// stay primary-only on purpose, failing closed for an admin: host
    /// invites, owner removal, the owner queue permit and native checkout
    /// all act for the host machine's owner, which a cloud tenant has none of.
    ///
    /// # Errors
    /// Returns `InvalidInput` for an identity-less or primary principal and
    /// `Internal` on a database failure.
    pub async fn mirror_host_member(
        &self,
        identity: &Principal,
        role: HostMemberRole,
    ) -> Result<MirroredHostMember> {
        dispatch!(self, backend => backend.mirror_host_member(identity, role, None).await)
    }

    /// [`Store::mirror_host_member`] with what the directory said at its
    /// member `generation`. A member last written at a newer generation
    /// keeps its role (the returned role is the stored one); otherwise the
    /// role is written and the member records `generation`.
    ///
    /// # Errors
    /// As [`Store::mirror_host_member`].
    pub async fn mirror_host_member_at(
        &self,
        identity: &Principal,
        role: HostMemberRole,
        generation: i64,
    ) -> Result<MirroredHostMember> {
        dispatch!(self, backend => backend.mirror_host_member(identity, role, Some(generation)).await)
    }

    /// [`Store::remove_host_member`] for a directory's member list at
    /// `generation`: a member last written at a newer generation (a sign-in
    /// after the list was read) is left in place, checked in the same
    /// transaction as the removal.
    ///
    /// # Errors
    /// As [`Store::remove_host_member`].
    pub async fn remove_host_member_unless_newer(
        &self,
        principal_id: &PrincipalId,
        generation: i64,
    ) -> Result<HostMemberRemoval> {
        dispatch!(self, backend => backend.remove_host_member_unless_newer(principal_id, generation).await)
    }

    /// The host members whose identity is on `(provider, host)`, by
    /// principal id: the mirror the membership reconcile compares with the
    /// directory.
    ///
    /// # Errors
    /// Returns `Internal` on a database failure.
    pub async fn list_mirrored_host_members(
        &self,
        provider: &str,
        host: &str,
    ) -> Result<Vec<MirroredMemberRow>> {
        dispatch!(self, backend => backend.list_mirrored_host_members(provider, host).await)
    }

    /// Revoke the caller's own access, whether a guest or an active member.
    /// The membership decision and credentials share one transaction.
    ///
    /// # Errors
    /// Returns `InvalidInput` for the primary or `Internal` on a DB failure.
    pub async fn revoke_principal_access(
        &self,
        principal_id: &PrincipalId,
    ) -> Result<HostMemberRemoval> {
        dispatch!(self, backend => backend.revoke_principal_access(principal_id).await)
    }
}

impl crate::SqliteStore {
    pub async fn principal_instructions_revoked(&self, principal: &PrincipalId) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM principal_revocation WHERE principal_id = ?) AND NOT EXISTS(SELECT 1 FROM principal_credential WHERE principal_id = ? AND revoked_at IS NULL)")
            .bind(&principal.0).bind(&principal.0).fetch_one(self.read_pool()).await.map_err(db_error)
    }
    pub async fn host_membership_state(&self) -> Result<HostMembershipState> {
        state_in_tx(&mut *self.read_pool().acquire().await.map_err(db_error)?).await
    }

    pub async fn get_host_role(&self, principal_id: &PrincipalId) -> Result<HostRole> {
        let row = sqlx::query(
            "SELECT p.is_primary, h.role AS member_role \
             FROM principal p LEFT JOIN host_member h ON h.principal_id = p.id WHERE p.id = ?",
        )
        .bind(&principal_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(db_error)?
        .ok_or_else(|| Error::NotFound(format!("principal {principal_id}")))?;
        host_role_of(&row, row.get::<bool, _>("is_primary"), "member_role")
    }

    pub async fn event_delivery_access(
        &self,
        principal_id: &PrincipalId,
        workspace_id: Option<&WorkspaceId>,
        script_id: Option<&str>,
    ) -> Result<EventDeliveryAccess> {
        let ws_str = workspace_id.map(WorkspaceId::as_str);
        let row = sqlx::query(
            "SELECT p.is_primary, \
                    h.role AS member_role, \
                    w.id IS NOT NULL AS workspace_exists, \
                    m.role AS direct_role, \
                    s.id IS NOT NULL AS script_is_active_saved \
             FROM principal p \
             LEFT JOIN host_member h ON h.principal_id = p.id \
             LEFT JOIN workspace w ON ? IS NOT NULL AND w.id = ? \
             LEFT JOIN workspace_member m ON m.workspace_id = w.id AND m.principal_id = p.id \
             LEFT JOIN script s ON ? IS NOT NULL AND s.workspace_id = w.id AND s.id = ? \
                  AND s.archived_at IS NULL AND s.purpose = 'saved' \
             WHERE p.id = ?",
        )
        .bind(ws_str)
        .bind(ws_str)
        .bind(script_id)
        .bind(script_id)
        .bind(&principal_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(db_error)?;
        let Some(row) = row else {
            return Ok(EventDeliveryAccess::denied());
        };
        let direct_role = row
            .get::<Option<String>, _>("direct_role")
            .map(|r| enum_from_db::<WorkspaceRole>(&r))
            .transpose()?;
        let host_role = host_role_of(&row, row.get::<bool, _>("is_primary"), "member_role")?;
        Ok(build_event_delivery_access(
            host_role,
            row.get::<bool, _>("workspace_exists"),
            workspace_id,
            direct_role,
            row.get::<bool, _>("script_is_active_saved"),
        ))
    }

    pub async fn list_host_members(&self) -> Result<HostMembersSnapshot> {
        let rows = sqlx::query(
            "SELECT p.id, p.is_primary, p.login, p.display_name, p.avatar_url, \
                    p.identity_provider, p.instance_host, p.external_user_id, \
                    COALESCE(h.role, 'member') AS member_role, \
                    CASE WHEN p.is_primary = 1 THEN p.created_at ELSE h.added_at END AS added_at, \
                    s.revision \
             FROM principal p LEFT JOIN host_member h ON h.principal_id = p.id \
             CROSS JOIN host_membership_state s \
             WHERE s.id = 1 AND (p.is_primary = 1 OR h.principal_id IS NOT NULL) \
             ORDER BY p.is_primary DESC, added_at, p.id",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(db_error)?;
        let revision = rows.first().map_or(0, |row| unsigned(row, "revision"));
        let members = rows
            .iter()
            .map(|row| {
                Ok(HostMember {
                    principal_id: PrincipalId(row.get("id")),
                    host_role: host_role_of(row, row.get::<bool, _>("is_primary"), "member_role")?,
                    login: row.get("login"),
                    display_name: row.get("display_name"),
                    avatar_url: row.get("avatar_url"),
                    identity: row
                        .get::<Option<String>, _>("identity_provider")
                        .map(|provider| PrincipalIdentity {
                            provider,
                            host: row.get("instance_host"),
                            external_user_id: row.get("external_user_id"),
                        }),
                    added_at: row.get("added_at"),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(HostMembersSnapshot { members, revision })
    }

    pub async fn insert_host_invite(&self, invite: &HostInvite) -> Result<()> {
        invite.validate_new()?;
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_error)?;
        let owner: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM principal WHERE id = ? AND is_primary = 1)",
        )
        .bind(&invite.created_by_principal_id.0)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        if !owner {
            return Err(Error::InvalidInput(
                "only the host owner may issue host invitations".into(),
            ));
        }
        let sql = format!("INSERT INTO host_invite ({HOST_INVITE_COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?,NULL,NULL,NULL,0)");
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&invite.id)
            .bind(&invite.secret_hash)
            .bind(&invite.secret)
            .bind(&invite.created_by_principal_id.0)
            .bind(&invite.pin_identity.provider)
            .bind(&invite.pin_identity.host)
            .bind(&invite.pin_identity.external_user_id)
            .bind(&invite.pin_login)
            .bind(&invite.created_at)
            .bind(&invite.expires_at)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }

    pub async fn get_host_invite(&self, id: &str) -> Result<Option<HostInvite>> {
        let sql = format!("SELECT {HOST_INVITE_COLUMNS} FROM host_invite WHERE id = ?");
        Ok(sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(id)
            .fetch_optional(self.read_pool())
            .await
            .map_err(db_error)?
            .as_ref()
            .map(map_invite))
    }

    pub async fn list_open_host_invites(&self) -> Result<Vec<HostInvite>> {
        self.list_open_host_invites_at(&now_iso()).await
    }

    pub(crate) async fn list_open_host_invites_at(&self, now: &str) -> Result<Vec<HostInvite>> {
        let sql = format!("SELECT {HOST_INVITE_COLUMNS} FROM host_invite WHERE {HOST_INVITE_CANDIDATE} ORDER BY created_at, id");
        Ok(sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(now)
            .fetch_all(self.read_pool())
            .await
            .map_err(db_error)?
            .iter()
            .map(map_invite)
            .filter(|invite| invite.is_open_at(now))
            .collect())
    }

    pub async fn revoke_host_invite(&self, id: &str) -> Result<bool> {
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_error)?;
        let sql = format!("SELECT {HOST_INVITE_COLUMNS} FROM host_invite WHERE id = ?");
        let Some(row) = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?
        else {
            return Err(Error::NotFound(format!("host invite {id}")));
        };
        let now = now_iso();
        if !map_invite(&row).is_open_at(&now) {
            return Ok(false);
        }
        sqlx::query("UPDATE host_invite SET revoked_at = ? WHERE id = ?")
            .bind(&now)
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    pub async fn join_host_by_invite(
        &self,
        invite_id: &str,
        identity: &Principal,
        credential: HostJoinCredential<'_>,
    ) -> Result<HostInviteJoinOutcome> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let key = identity
            .identity_key()
            .ok_or_else(|| Error::InvalidInput("host join requires a verified identity".into()))?;
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_error)?;
        let sql = format!("SELECT {HOST_INVITE_COLUMNS} FROM host_invite WHERE id = ?");
        let Some(row) = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(invite_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?
        else {
            return Ok(HostInviteJoinOutcome::NotFound);
        };
        let invite = map_invite(&row);
        if invite.revoked_at.is_some() {
            return Ok(HostInviteJoinOutcome::Revoked);
        }
        if invite.redeemed_at.is_some() {
            return Ok(HostInviteJoinOutcome::Redeemed);
        }
        let now = now_iso();
        if !invite.is_open_at(&now) {
            return Ok(HostInviteJoinOutcome::Expired);
        }
        if invite.pin_identity != key {
            return Ok(HostInviteJoinOutcome::PinMismatch);
        }
        let lookup =
            format!("SELECT {PRINCIPAL_COLUMNS} FROM principal WHERE {PRINCIPAL_BY_IDENTITY}");
        let existing = bind_identity(sqlx::query(sqlx::AssertSqlSafe(lookup.as_str())), &key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?
            .as_ref()
            .map(map_principal_row);
        if existing.as_ref().is_some_and(|p| p.is_primary) || identity.is_primary {
            return Ok(HostInviteJoinOutcome::OwnerSelfJoin);
        }
        let state = state_in_tx(&mut tx).await?;
        let token_hash = match credential {
            HostJoinCredential::Proof {
                token_hash,
                authorization_generation,
            } => {
                let revoked: Option<i64> = if let Some(principal) = &existing {
                    sqlx::query_scalar(
                        "SELECT generation FROM principal_revocation WHERE principal_id = ?",
                    )
                    .bind(&principal.id.0)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_error)?
                } else {
                    None
                };
                if authorization_generation > state.authorization_generation
                    || revoked.is_some_and(|generation| {
                        u64::try_from(generation).unwrap_or(u64::MAX) > authorization_generation
                    })
                {
                    return Ok(HostInviteJoinOutcome::AccessRevoked);
                }
                token_hash
            }
            HostJoinCredential::Existing { token_hash } => {
                let Some(principal) = &existing else {
                    return Ok(HostInviteJoinOutcome::CredentialInvalid);
                };
                let active: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM principal_credential WHERE token_hash = ? AND principal_id = ? AND revoked_at IS NULL)")
                    .bind(token_hash).bind(&principal.id.0).fetch_one(&mut *tx).await.map_err(db_error)?;
                if !active {
                    return Ok(HostInviteJoinOutcome::CredentialInvalid);
                }
                token_hash
            }
        };
        if token_hash.is_empty() {
            return Err(Error::InvalidInput("empty credential hash".into()));
        }
        let was_existing = existing.is_some();
        let mut principal = existing.unwrap_or_else(|| identity.clone());
        principal.set_identity(key);
        principal.login.clone_from(&identity.login);
        principal.display_name.clone_from(&identity.display_name);
        principal.avatar_url.clone_from(&identity.avatar_url);
        principal.updated_at.clone_from(&now);
        let already_member: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM host_member WHERE principal_id = ?)")
                .bind(&principal.id.0)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_error)?;
        if principal_authority_changes(&mut tx, &principal).await?
            || !already_member
            || matches!(credential, HostJoinCredential::Proof { .. })
        {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
        }
        // A new identity may not overwrite an unrelated existing ID. Only a
        // principal resolved by its stable key can take the upsert path.
        let upsert = format!(
            "INSERT INTO principal ({PRINCIPAL_COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?,?){}",
            if was_existing {
                format!(" ON CONFLICT(id) DO UPDATE SET {PRINCIPAL_UPSERT_SET}")
            } else {
                String::new()
            }
        );
        bind_principal(
            sqlx::query(sqlx::AssertSqlSafe(upsert.as_str())),
            &principal,
        )
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        let membership_added = sqlx::query("INSERT INTO host_member (principal_id, added_at) VALUES (?,?) ON CONFLICT(principal_id) DO NOTHING")
            .bind(&principal.id.0).bind(&now).execute(&mut *tx).await.map_err(db_error)?.rows_affected() != 0;
        sqlx::query("UPDATE host_invite SET redeemed_at = ?, redeemed_by_principal_id = ?, redemption_count = 1 WHERE id = ?")
            .bind(&now).bind(&principal.id.0).bind(invite_id).execute(&mut *tx).await.map_err(db_error)?;
        if matches!(credential, HostJoinCredential::Proof { .. }) {
            sqlx::query("INSERT INTO principal_credential (token_hash, principal_id, created_at) VALUES (?,?,?)")
                .bind(token_hash).bind(&principal.id.0).bind(&now).execute(&mut *tx).await.map_err(db_error)?;
        }
        let revision = state_in_tx(&mut tx).await?.revision;
        tx.commit().await.map_err(db_error)?;
        self.bump_auth_epoch();
        lifecycle.settle_after_retirement().await?;
        Ok(HostInviteJoinOutcome::Joined {
            principal: Box::new(principal),
            membership_added,
            revision,
        })
    }

    pub async fn mirror_host_member(
        &self,
        identity: &Principal,
        role: HostMemberRole,
        generation: Option<i64>,
    ) -> Result<MirroredHostMember> {
        let key = identity.identity_key().ok_or_else(|| {
            Error::InvalidInput("a mirrored host member needs an identity".into())
        })?;
        if identity.is_primary {
            return Err(Error::InvalidInput(
                "the primary principal is already the host owner".into(),
            ));
        }
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_error)?;
        let lookup =
            format!("SELECT {PRINCIPAL_COLUMNS} FROM principal WHERE {PRINCIPAL_BY_IDENTITY}");
        let existing = bind_identity(sqlx::query(sqlx::AssertSqlSafe(lookup.as_str())), &key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?
            .as_ref()
            .map(map_principal_row);
        if existing.as_ref().is_some_and(|p| p.is_primary) {
            return Err(Error::InvalidInput(
                "the primary principal is already the host owner".into(),
            ));
        }
        let now = now_iso();
        let was_existing = existing.is_some();
        let mut principal = existing.clone().unwrap_or_else(|| identity.clone());
        principal.set_identity(key);
        principal.login.clone_from(&identity.login);
        principal.display_name.clone_from(&identity.display_name);
        principal.avatar_url.clone_from(&identity.avatar_url);
        let profile_changed = existing.as_ref().is_none_or(|e| {
            e.login != principal.login
                || e.display_name != principal.display_name
                || e.avatar_url != principal.avatar_url
        });
        if profile_changed && was_existing {
            principal.updated_at.clone_from(&now);
        }
        let current: Option<(String, Option<i64>)> = sqlx::query_as(
            "SELECT role, directory_generation FROM host_member WHERE principal_id = ?",
        )
        .bind(&principal.id.0)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        let stored_generation = current.as_ref().and_then(|(_, g)| *g);
        let current = current
            .as_ref()
            .map(|(role, _)| HostMemberRole::from_db(role))
            .transpose()?;
        let decision = MirrorDecision::new(current, stored_generation, role, generation);
        let role = decision.role;
        let membership_added = current.is_none();
        let role_changed = decision.role_changed;
        if principal_authority_changes(&mut tx, &principal).await?
            || membership_added
            || role_changed
        {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
        }
        if profile_changed {
            let upsert = format!(
                "INSERT INTO principal ({PRINCIPAL_COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?,?){}",
                if was_existing {
                    format!(" ON CONFLICT(id) DO UPDATE SET {PRINCIPAL_UPSERT_SET}")
                } else {
                    String::new()
                }
            );
            bind_principal(
                sqlx::query(sqlx::AssertSqlSafe(upsert.as_str())),
                &principal,
            )
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        }
        if membership_added {
            sqlx::query(
                "INSERT INTO host_member (principal_id, added_at, role, directory_generation) \
                 VALUES (?,?,?,?)",
            )
            .bind(&principal.id.0)
            .bind(&now)
            .bind(role.as_str())
            .bind(generation)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            sqlx::query("DELETE FROM principal_revocation WHERE principal_id = ?")
                .bind(&principal.id.0)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
        } else if role_changed {
            sqlx::query("UPDATE host_member SET role = ? WHERE principal_id = ?")
                .bind(role.as_str())
                .bind(&principal.id.0)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            sqlx::query(
                "UPDATE host_membership_state SET revision = revision + 1, \
                 authorization_generation = authorization_generation + 1 WHERE id = 1",
            )
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        }
        if !membership_added && decision.record_generation {
            sqlx::query("UPDATE host_member SET directory_generation = ? WHERE principal_id = ?")
                .bind(generation)
                .bind(&principal.id.0)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
        }
        tx.commit().await.map_err(db_error)?;
        if profile_changed || membership_added || role_changed {
            self.bump_auth_epoch();
        }
        lifecycle.settle_after_retirement().await?;
        Ok(MirroredHostMember {
            principal,
            role,
            membership_added,
            role_changed,
        })
    }

    pub async fn list_mirrored_host_members(
        &self,
        provider: &str,
        host: &str,
    ) -> Result<Vec<MirroredMemberRow>> {
        let rows = sqlx::query(
            "SELECT p.id, p.external_user_id, h.role, h.directory_generation FROM host_member h \
             JOIN principal p ON p.id = h.principal_id \
             WHERE p.identity_provider = ? AND p.instance_host = ? ORDER BY p.id",
        )
        .bind(provider)
        .bind(host)
        .fetch_all(self.read_pool())
        .await
        .map_err(db_error)?;
        rows.iter()
            .map(|row| {
                Ok(MirroredMemberRow {
                    principal_id: PrincipalId(row.get("id")),
                    external_user_id: row.get("external_user_id"),
                    role: HostMemberRole::from_db(&row.get::<String, _>("role"))?,
                    generation: row.get("directory_generation"),
                })
            })
            .collect()
    }

    pub async fn remove_host_member(
        &self,
        principal_id: &PrincipalId,
    ) -> Result<HostMemberRemoval> {
        self.remove_host_member_inner(principal_id, None, false, None)
            .await
    }

    pub async fn remove_host_member_unless_newer(
        &self,
        principal_id: &PrincipalId,
        generation: i64,
    ) -> Result<HostMemberRemoval> {
        self.remove_host_member_inner(principal_id, None, false, Some(generation))
            .await
    }

    pub async fn remove_host_member_by_owner(
        &self,
        actor: &PrincipalId,
        principal_id: &PrincipalId,
    ) -> Result<HostMemberRemoval> {
        self.remove_host_member_inner(principal_id, Some(actor), false, None)
            .await
    }

    pub async fn revoke_principal_access(
        &self,
        principal_id: &PrincipalId,
    ) -> Result<HostMemberRemoval> {
        self.remove_host_member_inner(principal_id, None, true, None)
            .await
    }

    async fn remove_host_member_inner(
        &self,
        principal_id: &PrincipalId,
        owner: Option<&PrincipalId>,
        revoke_guest: bool,
        unless_newer_than: Option<i64>,
    ) -> Result<HostMemberRemoval> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_error)?;
        if let Some(owner) = owner {
            let authorized: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM principal WHERE id = ? AND is_primary = 1)",
            )
            .bind(&owner.0)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_error)?;
            if !authorized {
                return Err(Error::Forbidden(
                    "host.members.remove requires the host owner".into(),
                ));
            }
        }
        let primary: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM principal WHERE id = ? AND is_primary = 1)",
        )
        .bind(&principal_id.0)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        if primary {
            return Err(Error::InvalidInput(
                "the host owner cannot be removed".into(),
            ));
        }
        // A directory removal leaves a member written at a newer directory
        // generation (signed in after the list was read) in place.
        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM host_member WHERE principal_id = ? \
             AND (?2 IS NULL OR directory_generation IS NULL OR directory_generation <= ?2))",
        )
        .bind(&principal_id.0)
        .bind(unless_newer_than)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        // Self-revocation advances durable authorization even with no rows to
        // delete. A missing ordinary host member remains a genuine no-op.
        if active || revoke_guest {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
        }
        let removed = active
            && sqlx::query("DELETE FROM host_member WHERE principal_id = ?")
                .bind(&principal_id.0)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?
                .rows_affected()
                != 0;
        let mut result = HostMemberRemoval {
            removed,
            revision: state_in_tx(&mut tx).await?.revision,
            credentials: 0,
            workspaces: Vec::new(),
            revoked_invites: Vec::new(),
            affected_workspaces: Vec::new(),
        };
        if removed || revoke_guest {
            if removed {
                result.affected_workspaces = sqlx::query_scalar::<_, String>(
                    "SELECT id FROM workspace WHERE id != '__chief__' \
                     AND substr(id, 1, 9) <> '__home__:' ORDER BY id",
                )
                .fetch_all(&mut *tx)
                .await
                .map_err(db_error)?
                .into_iter()
                .map(WorkspaceId)
                .collect();
            }
            let now = now_iso();
            sqlx::query("UPDATE host_membership_state SET authorization_generation = authorization_generation + 1 WHERE id = 1")
                .execute(&mut *tx).await.map_err(db_error)?;
            sqlx::query("INSERT INTO principal_revocation (principal_id, generation) SELECT ?, authorization_generation FROM host_membership_state WHERE id = 1 ON CONFLICT(principal_id) DO UPDATE SET generation = excluded.generation")
                .bind(&principal_id.0).execute(&mut *tx).await.map_err(db_error)?;
            result.credentials = sqlx::query("UPDATE principal_credential SET revoked_at = ? WHERE principal_id = ? AND revoked_at IS NULL")
                .bind(&now).bind(&principal_id.0).execute(&mut *tx).await.map_err(db_error)?.rows_affected();
            result.workspaces = sqlx::query_scalar::<_, String>("DELETE FROM workspace_member WHERE principal_id = ? AND (role IN ('collaborator', 'manager') OR ?) RETURNING workspace_id")
                .bind(&principal_id.0).bind(removed).fetch_all(&mut *tx).await.map_err(db_error)?.into_iter().map(WorkspaceId).collect();
            result.workspaces.sort_by(|a, b| a.0.cmp(&b.0));
            if removed {
                let revoke = format!("UPDATE workspace_invite AS i SET revoked_at = ? WHERE i.created_by_principal_id = ? AND {INVITE_OPEN} RETURNING id");
                result.revoked_invites = sqlx::query_scalar(sqlx::AssertSqlSafe(revoke.as_str()))
                    .bind(&now)
                    .bind(&principal_id.0)
                    .bind(&now)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(db_error)?;
                result.revoked_invites.sort();
            }
            // Human attribution is stamped by the daemon before admission.
            // Automatic and agent-origin messages strip this stamp.
            sqlx::query("DELETE FROM agent_queue WHERE CASE WHEN json_valid(payload) THEN json_extract(payload, '$.messageMetadata.fromPrincipalId') END = ?")
                .bind(&principal_id.0).execute(&mut *tx).await.map_err(db_error)?;
        }
        tx.commit().await.map_err(db_error)?;
        self.bump_auth_epoch();
        lifecycle.settle_after_retirement().await?;
        Ok(result)
    }
}

pub(crate) fn build_event_delivery_access(
    host_role: HostRole,
    workspace_exists: bool,
    workspace_id: Option<&WorkspaceId>,
    direct_role: Option<WorkspaceRole>,
    script_row_matched: bool,
) -> EventDeliveryAccess {
    let is_chief = workspace_id.is_some_and(WorkspaceId::is_chief);
    let workspace_accessible = match host_role {
        HostRole::Owner => workspace_exists,
        HostRole::Member => workspace_exists && !is_chief,
        HostRole::Guest => workspace_exists && direct_role.is_some(),
    };
    let can_manage = workspace_accessible
        && matches!(
            (host_role, direct_role),
            (HostRole::Owner | HostRole::Member, _) | (HostRole::Guest, Some(WorkspaceRole::Owner))
        );
    let my_role = if workspace_accessible {
        direct_role.or_else(|| {
            (host_role == HostRole::Member && !is_chief).then_some(WorkspaceRole::Collaborator)
        })
    } else {
        None
    };
    EventDeliveryAccess {
        host_role: Some(host_role),
        workspace_accessible,
        can_manage,
        my_role,
        script_is_active_saved: workspace_accessible && script_row_matched,
    }
}

fn map_invite(row: &SqliteRow) -> HostInvite {
    HostInvite {
        id: row.get("id"),
        secret_hash: row.get("secret_hash"),
        secret: row.get("secret"),
        created_by_principal_id: PrincipalId(row.get("created_by_principal_id")),
        pin_identity: PrincipalIdentity {
            provider: row.get("pin_identity_provider"),
            host: row.get("pin_instance_host"),
            external_user_id: row.get("pin_external_user_id"),
        },
        pin_login: row.get("pin_login"),
        created_at: row.get("created_at"),
        expires_at: row.get("expires_at"),
        redeemed_at: row.get("redeemed_at"),
        redeemed_by_principal_id: row
            .get::<Option<String>, _>("redeemed_by_principal_id")
            .map(PrincipalId),
        revoked_at: row.get("revoked_at"),
        redemption_count: unsigned(row, "redemption_count"),
    }
}

impl Store {
    /// Validate owner and optional exact personal credential under the write
    /// lock. Dropping the permit releases the read-only transaction; no queue
    /// or authority row is changed. Keep it only through the atomic queue pop.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` when acquiring or querying the database fails.
    pub async fn owner_queue_permit(
        &self,
        principal_id: &PrincipalId,
        token_hash: Option<&str>,
    ) -> Result<Option<OwnerQueuePermit>> {
        dispatch!(self, backend => backend.owner_queue_permit(principal_id, token_hash).await)
    }
}

impl crate::SqliteStore {
    pub async fn owner_queue_permit(
        &self,
        principal_id: &PrincipalId,
        token_hash: Option<&str>,
    ) -> Result<Option<OwnerQueuePermit>> {
        let mut transaction = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_error)?;
        let authorized: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM principal p WHERE p.id = ? AND p.is_primary = 1 \
             AND (? IS NULL OR EXISTS(SELECT 1 FROM principal_credential c WHERE c.principal_id = p.id AND c.token_hash = ? AND c.revoked_at IS NULL)))"
        ).bind(principal_id.as_str()).bind(token_hash).bind(token_hash).fetch_one(&mut *transaction).await.map_err(db_error)?;
        Ok(authorized.then_some(OwnerQueuePermit {
            _transaction: PermitTransaction::Sqlite(transaction),
        }))
    }
}
