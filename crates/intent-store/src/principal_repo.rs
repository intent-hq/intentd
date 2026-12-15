//! Principal, workspace membership and bearer-credential repository
//! (multiplayer w1, migration `0125_principals`). Principals are people,
//! keyed by the provider-neutral identity triple `(identity_provider,
//! instance_host, external_user_id)` (migration `0130`; `github_user_id` is
//! its github.com projection, dual-written); the primary principal is minted
//! by the migration and owns every pre-existing workspace. Credentials are
//! keyed by the hex SHA-256 of the presented token — the service layer
//! hashes, this module never sees plaintext.

use std::collections::HashMap;

use intent_core::{
    now_iso, Error, Principal, PrincipalCredential, PrincipalId, PrincipalIdentity, Result,
    WorkspaceId, WorkspaceInvite, WorkspaceMember, WorkspaceMembership, WorkspaceRole,
    WorkspaceStatus,
};
use sqlx::sqlite::SqliteRow;
use sqlx::Row;

use crate::{enum_from_db, enum_to_db, HostJoinCredential, Store};

pub(crate) const PRINCIPAL_COLUMNS: &str = "id, github_user_id, login, display_name, avatar_url, \
     is_primary, created_at, updated_at, identity_provider, instance_host, external_user_id";

/// The `ON CONFLICT(id)` clause shared by every principal upsert: identity
/// (triple and github projection) and cached profile fields are overwritten
/// and `updated_at` bumped; `is_primary` / `created_at` are never touched.
pub(crate) const PRINCIPAL_UPSERT_SET: &str = "github_user_id = excluded.github_user_id, \
     login = excluded.login, \
     display_name = excluded.display_name, \
     avatar_url = excluded.avatar_url, \
     updated_at = excluded.updated_at, \
     identity_provider = excluded.identity_provider, \
     instance_host = excluded.instance_host, \
     external_user_id = excluded.external_user_id";

pub(crate) const MEMBER_COLUMNS: &str = "workspace_id, principal_id, role, added_at";

pub(crate) const CREDENTIAL_COLUMNS: &str =
    "token_hash, principal_id, created_at, last_used_at, revoked_at";

pub(crate) const INVITE_COLUMNS: &str =
    "id, workspace_id, secret_hash, secret, created_by_principal_id, \
     pin_github_user_id, pin_login, created_at, expires_at, redeemed_at, \
     redeemed_by_principal_id, revoked_at, redemption_count, \
     pin_identity_provider, pin_instance_host, pin_external_user_id";

/// The SQL form of [`WorkspaceInvite::is_open_at`] on a `workspace_invite`
/// row aliased `i`: not revoked, not expired (one `?` bound to now), and —
/// for a pinned, single-use invite — not yet redeemed. An unpinned invite is
/// reusable and stays open across redemptions (migration `0129`).
pub(crate) const INVITE_OPEN: &str = "i.revoked_at IS NULL AND i.expires_at > ? \
     AND ((i.pin_identity_provider IS NULL AND i.pin_github_user_id IS NULL) \
          OR i.redeemed_at IS NULL)";

/// The identity columns a principal row is written with: the triple the row
/// resolves by ([`Principal::identity_key`]) and its github.com projection —
/// `github_user_id` as given, else parsed back out of a github triple — so a
/// caller that set either field alone still dual-writes both.
pub(crate) fn principal_identity_columns(
    p: &Principal,
) -> (Option<PrincipalIdentity>, Option<i64>) {
    let identity = p.identity_key();
    let github_user_id = p.github_user_id.or_else(|| {
        identity
            .as_ref()
            .and_then(PrincipalIdentity::github_user_id)
    });
    (identity, github_user_id)
}

/// Compare the columns actually written by the shared upsert, under the
/// original managed writer. Cached profile fields and the ignored incoming
/// primary flag do not change authority. A missing row is a new incarnation.
pub(crate) async fn principal_authority_changes(
    conn: &mut sqlx::SqliteConnection,
    principal: &Principal,
) -> Result<bool> {
    let row = sqlx::query(
        "SELECT github_user_id, identity_provider, instance_host, external_user_id \
         FROM principal WHERE id = ?",
    )
    .bind(&principal.id.0)
    .fetch_optional(conn)
    .await
    .map_err(|e| Error::Internal(format!("read principal authority failed: {e}")))?;
    let Some(row) = row else { return Ok(true) };
    let (identity, github_user_id) = principal_identity_columns(principal);
    Ok(
        row.get::<Option<i64>, _>("github_user_id") != github_user_id
            || row.get::<Option<String>, _>("identity_provider").as_deref()
                != identity.as_ref().map(|i| i.provider.as_str())
            || row.get::<Option<String>, _>("instance_host").as_deref()
                != identity.as_ref().map(|i| i.host.as_str())
            || row.get::<Option<String>, _>("external_user_id").as_deref()
                != identity.as_ref().map(|i| i.external_user_id.as_str()),
    )
}

async fn member_role_in_txn(
    conn: &mut sqlx::SqliteConnection,
    workspace_id: &WorkspaceId,
    principal_id: &PrincipalId,
) -> Result<Option<String>> {
    sqlx::query_scalar(
        "SELECT role FROM workspace_member WHERE workspace_id = ? AND principal_id = ?",
    )
    .bind(&workspace_id.0)
    .bind(&principal_id.0)
    .fetch_optional(conn)
    .await
    .map_err(|e| Error::Internal(format!("read member authority failed: {e}")))
}

/// The same owner expression as `sync_workspace_owner`, before any mutation.
/// Even an unchanged membership can repair a stale owner column.
async fn workspace_owner_needs_sync(
    conn: &mut sqlx::SqliteConnection,
    workspace_id: &WorkspaceId,
) -> Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM workspace WHERE id = ? \
         AND owner_principal_id IS NOT COALESCE(\
            (SELECT m.principal_id FROM workspace_member m \
             WHERE m.workspace_id = workspace.id AND m.role = 'owner' \
               AND m.principal_id = workspace.owner_principal_id), \
            (SELECT m.principal_id FROM workspace_member m \
             WHERE m.workspace_id = workspace.id AND m.role = 'owner' \
             ORDER BY m.added_at, m.principal_id LIMIT 1)))",
    )
    .bind(&workspace_id.0)
    .fetch_one(conn)
    .await
    .map_err(|e| Error::Internal(format!("read owner synchronization failed: {e}")))
}

/// The workspace columns an unstamped user message's author is resolved
/// from (see [`Store::get_workspace_author_fallback`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceAuthorFallback {
    /// The principal pre-multiplayer content is credited to; `None` for a
    /// workspace created after migration `0125`.
    pub legacy_author_principal_id: Option<PrincipalId>,
    /// The current owner; `None` only for a transfer-imported row whose
    /// principal columns were not yet re-derived.
    pub owner_principal_id: Option<PrincipalId>,
}

/// What a workspace's guest cap (`sharing.maxGuestsPerWorkspace`) is spent
/// on (see [`Store::count_workspace_guests`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WorkspaceGuestCount {
    /// Direct collaborators who are not active host members.
    pub collaborators: u64,
    /// Unexpired, unrevoked invitations (reusable links may be redeemed).
    pub open_invites: u64,
}

/// One person in the effective workspace roster. Profiles and role come
/// from the same database snapshot; retained guest rows never duplicate a member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveWorkspaceMember {
    pub principal: Principal,
    pub role: WorkspaceRole,
    pub host_role: intent_core::HostRole,
    pub added_at: String,
}

impl WorkspaceGuestCount {
    /// Collaborators plus open invites — the number an invite mint compares
    /// against the cap.
    #[must_use]
    pub fn committed(self) -> u64 {
        self.collaborators.saturating_add(self.open_invites)
    }
}

/// What [`Store::archive_workspace_detaching_guests`] committed alongside
/// the archive flip.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ArchivedGuestSweep {
    /// The `collaborator` memberships deleted, in `added_at` order.
    pub removed_collaborators: Vec<PrincipalId>,
    /// Open invites flipped to revoked.
    pub revoked_invites: u64,
    /// Membership rows left after the sweep (the owner, when seated).
    pub member_count: u64,
}

/// Result of [`Store::add_workspace_collaborator_within_cap`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollaboratorAddOutcome {
    /// A `collaborator` row was inserted.
    Added,
    /// The principal was already a member (any role); nothing was written.
    AlreadyMember,
    /// The principal has no active (unrevoked) credential; nothing was
    /// written.
    NoActiveCredential,
    /// The workspace's committed seats (collaborators plus open invites)
    /// already reach the cap; nothing was written.
    WorkspaceFull,
    /// The workspace is archived (checked inside the write transaction, so
    /// an archive that committed first is always seen); nothing was written.
    WorkspaceArchived,
}

/// How [`Store::add_workspace_collaborator_reading_cap`] learns the guest
/// cap (`sharing.maxGuestsPerWorkspace`): from the tenant's stored settings
/// document, read inside the add's write. `cap` maps the document's text
/// (`None` before the tenant's first settings write) to the cap. Only a
/// store that keeps the document ([`Store::keeps_tenant_settings`]) has it.
pub type GuestCapFromSettings<'a> = &'a (dyn Fn(Option<&str>) -> Result<u32> + Send + Sync);

/// Result of [`Store::insert_workspace_invite`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InviteInsertOutcome {
    /// The invite row was inserted.
    Inserted,
    /// The workspace is archived (checked inside the write transaction);
    /// nothing was written.
    WorkspaceArchived,
    /// The issuer no longer has workspace management authority.
    IssuerForbidden,
    /// Committed guest seats already reach the requested cap.
    WorkspaceFull,
}

/// Result of [`Store::join_workspace_by_invite`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InviteJoinOutcome {
    /// The join committed and added a membership; the principal is the
    /// joined one (existing row refreshed, or the minted one).
    Joined(Principal),
    /// The join committed for an account that was already a member of the
    /// workspace: the principal row was refreshed, the credential was reused
    /// (or minted for a new proof) and the last-redemption stamp moved, but no
    /// membership was added and the redemption was not counted.
    Rejoined(Principal),
    /// The invite was no longer open at redemption; nothing was written.
    Closed,
    /// The workspace's collaborators already reach the guest cap; nothing
    /// was written and the invite stays open.
    WorkspaceFull,
    /// The presented bearer was not an active credential of the joining
    /// principal at the moment of the join (unknown, revoked, or another
    /// principal's); nothing was written and the invite stays open.
    CredentialInvalid,
    /// The full identity triple is the primary principal's own account: the
    /// host owner cannot join its own host as a guest, and no per-principal
    /// credential is minted for the primary row. Nothing was written and the
    /// invite stays open.
    OwnerSelfJoin,
    /// The workspace is archived (checked inside the write transaction, so
    /// an archive that committed first is always seen — its sweep also
    /// closed the invite, so this is the guard behind the open check);
    /// nothing was written.
    WorkspaceArchived,
    /// The stable pin changed or does not identify the joining person.
    PinMismatch,
    /// Revocation happened after the proof challenge.
    AccessRevoked,
}

/// Whether `workspace_id` is archived, read on the transaction's own
/// connection so the answer is the one the surrounding write commits
/// against. `None` when the workspace does not exist (the caller's FK or
/// scoped write reports that as before).
async fn workspace_archived_in_txn(
    conn: &mut sqlx::SqliteConnection,
    workspace_id: &WorkspaceId,
    what: &str,
) -> Result<Option<bool>> {
    let archived: Option<i64> = sqlx::query_scalar("SELECT archived FROM workspace WHERE id = ?")
        .bind(&workspace_id.0)
        .fetch_optional(conn)
        .await
        .map_err(|e| Error::Internal(format!("{what} archived check failed: {e}")))?;
    Ok(archived.map(|a| a != 0))
}

impl Store {
    /// Fetch a principal by id.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` when no such principal exists and
    /// `Error::Internal` if the database operation fails.
    pub async fn get_principal(&self, id: &PrincipalId) -> Result<Principal> {
        dispatch!(self, backend => backend.get_principal(id).await)
    }

    /// Fetch the principals in `ids` that exist, in one `IN (...)` statement
    /// per chunk of `IDS_PER_STATEMENT` (below the `SQLite` bound-variable
    /// limit). Unknown ids are simply absent from the result; order is
    /// unspecified.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_principals(&self, ids: &[PrincipalId]) -> Result<Vec<Principal>> {
        dispatch!(self, backend => backend.get_principals(ids).await)
    }

    /// Cached device profiles and effective roles from the same `SQLite` snapshot,
    /// batched by returned principals rather than scanning the host directory.
    ///
    /// # Errors
    /// Returns an internal error if the database read fails.
    pub async fn get_device_principals(
        &self,
        ids: &[PrincipalId],
        viewer: Option<&PrincipalId>,
    ) -> Result<Vec<(Principal, intent_core::HostRole)>> {
        dispatch!(self, backend => backend.get_device_principals(ids, viewer).await)
    }

    /// The daemon's primary principal (the original single user, minted by
    /// migration `0125_principals`).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the row is missing (a broken database —
    /// the migration guarantees exactly one) or the database operation fails.
    pub async fn get_primary_principal(&self) -> Result<Principal> {
        dispatch!(self, backend => backend.get_primary_principal().await)
    }

    /// Look up a principal by its identity triple; `None` when no principal
    /// has linked that account on that provider / host.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn find_principal_by_identity(
        &self,
        identity: &PrincipalIdentity,
    ) -> Result<Option<Principal>> {
        dispatch!(self, backend => backend.find_principal_by_identity(identity).await)
    }

    /// Look up a principal by linked github.com account id — the
    /// [`PrincipalIdentity::github`] case of
    /// [`Self::find_principal_by_identity`].
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn find_principal_by_github_user_id(
        &self,
        github_user_id: i64,
    ) -> Result<Option<Principal>> {
        dispatch!(self, backend => backend.find_principal_by_github_user_id(github_user_id).await)
    }

    /// List every principal, primary first then by `created_at`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_principals(&self) -> Result<Vec<Principal>> {
        dispatch!(self, backend => backend.list_principals().await)
    }

    /// The credentialed guests (`principal.list`): every non-primary
    /// principal holding at least one active (`revoked_at IS NULL`)
    /// credential, by `created_at`. A guest whose credentials were all
    /// revoked (`principal.revokeSelf`) is omitted — it cannot connect.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_credentialed_guest_principals(&self) -> Result<Vec<Principal>> {
        dispatch!(self, backend => backend.list_credentialed_guest_principals().await)
    }

    /// The safe sharing directory, excluding the primary and revoked people.
    /// Role and profile are selected together without credential material.
    ///
    /// # Errors
    /// Returns `Internal` on database failure.
    pub async fn list_sharing_principals(&self) -> Result<Vec<(Principal, intent_core::HostRole)>> {
        dispatch!(self, backend => backend.list_sharing_principals().await)
    }

    /// Insert or update a principal by id. On conflict the identity (triple
    /// and github projection, see [`principal_identity_columns`]) and cached
    /// profile fields are overwritten and `updated_at` bumped; `is_primary`
    /// and `created_at` are never changed by an upsert (the primary flag is
    /// owned by the migration).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails (including
    /// an identity already linked to another principal).
    pub async fn upsert_principal(&self, p: &Principal) -> Result<()> {
        dispatch!(self, backend => backend.upsert_principal(p).await)
    }

    /// The workspace's `owner_principal_id` column; `None` only for a
    /// workspace that does not exist (the insert trigger always fills it).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_workspace_owner_principal_id(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<PrincipalId>> {
        dispatch!(self, backend => backend.get_workspace_owner_principal_id(workspace_id).await)
    }

    /// The principals an unstamped (pre-multiplayer) user message in
    /// `workspace_id` resolves to at serve time, in fallback order:
    /// `legacy_author_principal_id`, then `owner_principal_id`. `None` when
    /// the workspace does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_workspace_author_fallback(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<WorkspaceAuthorFallback>> {
        dispatch!(self, backend => backend.get_workspace_author_fallback(workspace_id).await)
    }

    /// Set (or clear) the workspace's `legacy_author_principal_id` — the
    /// principal its unstamped user messages are credited to.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` when the workspace does not exist and
    /// `Error::Internal` if the database operation fails.
    pub async fn set_workspace_legacy_author_principal_id(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: Option<&PrincipalId>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_workspace_legacy_author_principal_id(workspace_id, principal_id).await)
    }

    /// Membership summaries for `workspace.get` / `workspace.list`
    /// (multiplayer w1): owner, member count and `viewer`'s role, computed
    /// in one scalar projection scoped to exactly `workspace_ids` (the rows the
    /// caller is about to return — never the whole table, so archived or
    /// filtered-out workspaces cost nothing), keyed by workspace id. An empty
    /// `workspace_ids` short-circuits without touching the database.
    /// `viewer = None` yields no `my_role`. `open_invite_count` is `0` until
    /// invitations exist (a reusable invite counts as open while unexpired
    /// and unrevoked, however often it was redeemed). A separate indexed
    /// deadline probe reconciles due reservations before that same snapshot.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn workspace_membership_summaries(
        &self,
        viewer: Option<&PrincipalId>,
        workspace_ids: &[WorkspaceId],
    ) -> Result<HashMap<WorkspaceId, WorkspaceMembership>> {
        dispatch!(self, backend => backend.workspace_membership_summaries(viewer, workspace_ids).await)
    }

    /// List a workspace's members, owners first then by `added_at`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_workspace_members(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<WorkspaceMember>> {
        dispatch!(self, backend => backend.list_workspace_members(workspace_id).await)
    }

    /// Effective members of an existing workspace, owner first. The union
    /// deduplicates by principal, never by a forge handle or numeric account ID.
    /// Chief retains only its direct membership. Explicit roster reads load
    /// profiles in this one query, not all host principals or per-person reads.
    ///
    /// # Errors
    /// Returns `Internal` on database failure.
    pub async fn list_effective_workspace_members(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<EffectiveWorkspaceMember>> {
        dispatch!(self, backend => backend.list_effective_workspace_members(workspace_id).await)
    }

    /// IDs for presence fan-out. Members inherit ordinary workspaces; direct
    /// guest grants remain scoped. This runs on presence changes, never lists.
    ///
    /// # Errors
    /// Returns `Internal` on database failure.
    pub async fn effective_principal_workspace_ids(
        &self,
        principal: &PrincipalId,
    ) -> Result<Vec<WorkspaceId>> {
        dispatch!(self, backend => backend.effective_principal_workspace_ids(principal).await)
    }

    /// List every workspace id a principal is a member of, with the role.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_principal_memberships(
        &self,
        principal_id: &PrincipalId,
    ) -> Result<Vec<WorkspaceMember>> {
        dispatch!(self, backend => backend.list_principal_memberships(principal_id).await)
    }

    /// Whether a principal retains any workspace grant, without loading the roster.
    ///
    /// # Errors
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn has_workspace_membership(&self, principal_id: &PrincipalId) -> Result<bool> {
        dispatch!(self, backend => backend.has_workspace_membership(principal_id).await)
    }

    /// A principal's role in a workspace; `None` when not a member.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_workspace_member_role(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
    ) -> Result<Option<WorkspaceRole>> {
        dispatch!(self, backend => backend.get_workspace_member_role(workspace_id, principal_id).await)
    }

    /// Add a principal to a workspace with `role`. Idempotent: an existing
    /// membership is left untouched (use
    /// [`Store::set_workspace_member_role`] to change its role). Returns
    /// whether a row was inserted. `workspace.owner_principal_id` is
    /// re-derived from the owner membership in the same transaction.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidInput` when `role` is `Owner` and the workspace
    /// already has one (exactly one owner per workspace, migration `0126`)
    /// and `Error::Internal` if the database operation fails (including an
    /// unknown workspace or principal, rejected by the FKs).
    pub async fn add_workspace_member(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        role: WorkspaceRole,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.add_workspace_member(workspace_id, principal_id, role).await)
    }

    /// Seat a `collaborator` only while the workspace's committed guest
    /// seats (collaborators plus open invites, the count
    /// [`Store::count_workspace_guests`] reports and an invite mint spends)
    /// stay under `max_guests` and the principal holds an active
    /// credential: the membership check, the credential check, the count
    /// and the insert run in one `BEGIN IMMEDIATE` transaction, so two
    /// concurrent adds — or an add racing an invite join, whose cap check
    /// is inside its own write transaction — cannot both take the last
    /// seat, and a `revoke_all_principal_credentials` that committed
    /// before the transaction began is always observed (no seat for a
    /// principal that can no longer authenticate). Active host members are
    /// already effective members and bypass guest admission. For guests the
    /// credential predicate is evaluated first, so a seated principal whose credentials are all
    /// revoked is `NoActiveCredential`, not `AlreadyMember`; an already
    /// seated credentialed principal takes no new seat and is reported
    /// without a write. An archived workspace is `WorkspaceArchived` (read
    /// under the same lock, so an archive whose sweep committed first is
    /// never followed by a fresh seat).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails (including
    /// an unknown workspace or principal, rejected by the FKs).
    pub async fn add_workspace_collaborator_within_cap(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        max_guests: u32,
    ) -> Result<CollaboratorAddOutcome> {
        dispatch!(self, backend => backend.add_workspace_collaborator_within_cap(workspace_id, principal_id, max_guests).await)
    }

    /// [`Self::add_workspace_collaborator_within_cap`] with the cap read
    /// from the tenant's stored settings document in the same write, under
    /// the tenant writer lock that every settings write also takes: a cap
    /// another process changed is enforced from the add that commits after
    /// it, with no follower lag.
    ///
    /// # Errors
    ///
    /// As [`Self::add_workspace_collaborator_within_cap`], plus what `cap`
    /// returns; `Error::Internal` on a store without a tenant settings
    /// document (`SQLite`: its settings are the daemon's `config.toml`).
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, reason = "awaits only on the Postgres backend")
    )]
    pub async fn add_workspace_collaborator_reading_cap(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        cap: GuestCapFromSettings<'_>,
    ) -> Result<CollaboratorAddOutcome> {
        match &self.backend {
            crate::Backend::Sqlite(_) => {
                let _ = (workspace_id, principal_id, cap);
                Err(Error::Internal(
                    "the SQLite store keeps no tenant settings document".into(),
                ))
            }
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(pg) => {
                crate::postgres::boxed_call(|| {
                    pg.add_workspace_collaborator_reading_cap(workspace_id, principal_id, cap)
                })
                .await
            }
        }
    }

    /// Whether this store keeps the tenant's settings document (an
    /// orchestrator tenant's Postgres row), so a write can read a setting
    /// from it ([`Self::add_workspace_collaborator_reading_cap`]).
    #[must_use]
    pub fn keeps_tenant_settings(&self) -> bool {
        match &self.backend {
            crate::Backend::Sqlite(_) => false,
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(_) => true,
        }
    }

    /// Change an existing member's role. `workspace.owner_principal_id` is
    /// re-derived from the owner membership in the same transaction, so
    /// demoting the owner clears it and promoting a member sets it.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` when the principal is not a member of the
    /// workspace, `Error::InvalidInput` when promoting to `Owner` while the
    /// workspace already has one, and `Error::Internal` if the database
    /// operation fails.
    pub async fn set_workspace_member_role(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        role: WorkspaceRole,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_workspace_member_role(workspace_id, principal_id, role).await)
    }

    /// Change only a direct guest role, preserving ownership and inherited host
    /// authority. Check the actor and target under the same write transaction.
    ///
    /// # Errors
    /// Returns `Forbidden` for a non-owner actor, `InvalidParams` for immutable
    /// roles or inherited membership, and `NotFound` for an absent member.
    pub async fn set_workspace_guest_role(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        role: WorkspaceRole,
        actor: Option<&PrincipalId>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_workspace_guest_role(workspace_id, principal_id, role, actor).await)
    }

    /// Remove a principal from a workspace. Returns whether a row was
    /// removed; removing a non-member is not an error. Removing the owner
    /// clears `workspace.owner_principal_id` in the same transaction.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn remove_workspace_member(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.remove_workspace_member(workspace_id, principal_id).await)
    }

    /// Remove a direct guest grant, refusing inherited access under the same
    /// write lock as deletion. An upgrade racing removal cannot lose its
    /// retained collaborator row. Host-wide revocation uses its own transaction.
    ///
    /// # Errors
    /// Returns `HostMembershipRequired` for active members, `InvalidParams`
    /// for an owner, and `Internal` on database failure.
    pub async fn remove_workspace_guest(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.remove_workspace_guest(workspace_id, principal_id).await)
    }

    /// Record a bearer credential for a principal, keyed by `token_hash`
    /// (hex SHA-256 of the token — never the token itself).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails (including
    /// a duplicate hash).
    pub async fn insert_principal_credential(
        &self,
        principal_id: &PrincipalId,
        token_hash: &str,
    ) -> Result<PrincipalCredential> {
        dispatch!(self, backend => backend.insert_principal_credential(principal_id, token_hash).await)
    }

    /// Look up a credential by token hash, revoked or not (`None` when the
    /// hash is unknown). Callers gate on
    /// [`PrincipalCredential::is_active`].
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn lookup_principal_credential(
        &self,
        token_hash: &str,
    ) -> Result<Option<PrincipalCredential>> {
        dispatch!(self, backend => backend.lookup_principal_credential(token_hash).await)
    }

    /// List a principal's credentials, newest first.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_principal_credentials(
        &self,
        principal_id: &PrincipalId,
    ) -> Result<Vec<PrincipalCredential>> {
        dispatch!(self, backend => backend.list_principal_credentials(principal_id).await)
    }

    /// Bump `last_used_at` on an active credential. Returns whether a row was
    /// touched (`false` for an unknown or revoked hash).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn touch_principal_credential(&self, token_hash: &str) -> Result<bool> {
        dispatch!(self, backend => backend.touch_principal_credential(token_hash).await)
    }

    /// Resolve an **active** credential to its principal and bump
    /// `last_used_at` in one statement. `None` for an unknown or revoked
    /// hash. The single `UPDATE … WHERE revoked_at IS NULL RETURNING` closes
    /// the lookup-then-touch window in which a concurrent revoke would
    /// otherwise still admit the credential (intent-hq/intentd#1868).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn resolve_active_principal_credential(
        &self,
        token_hash: &str,
    ) -> Result<Option<PrincipalId>> {
        dispatch!(self, backend => backend.resolve_active_principal_credential(token_hash).await)
    }

    /// Revoke a credential by token hash. Idempotent: returns whether the
    /// row flipped from active to revoked (`false` for an unknown or
    /// already-revoked hash).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn revoke_principal_credential(&self, token_hash: &str) -> Result<bool> {
        dispatch!(self, backend => backend.revoke_principal_credential(token_hash).await)
    }

    /// Revoke every active credential of a principal. Returns how many rows
    /// flipped from active to revoked.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn revoke_all_principal_credentials(
        &self,
        principal_id: &PrincipalId,
    ) -> Result<u64> {
        dispatch!(self, backend => backend.revoke_all_principal_credentials(principal_id).await)
    }

    /// Number of `principal` rows (primary included). Used by the primary
    /// identity reconnect guard (multiplayer w4).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_principals(&self) -> Result<u64> {
        dispatch!(self, backend => backend.count_principals().await)
    }

    /// Number of open invites (see [`INVITE_OPEN`]) across every workspace
    /// (multiplayer w4).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_open_workspace_invites(&self) -> Result<u64> {
        dispatch!(self, backend => backend.count_open_workspace_invites().await)
    }

    /// The guest-cap usage of one workspace: direct non-host collaborators
    /// and open invites, from maintained scalars after indexed expiry reconciliation.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_workspace_guests(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<WorkspaceGuestCount> {
        dispatch!(self, backend => backend.count_workspace_guests(workspace_id).await)
    }

    /// Persist a freshly minted invite (multiplayer w4). `secret_hash` is the
    /// hex SHA-256 of the link secret — the service layer hashes; the
    /// plaintext `secret` is kept alongside so the link can be rebuilt on
    /// `workspace.invite.list`. The insert runs in a `BEGIN IMMEDIATE`
    /// transaction behind an archived check on the same connection: an
    /// archived workspace is `WorkspaceArchived` and nothing is written, so
    /// no open invite can be minted after an archive's sweep committed.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_workspace_invite(
        &self,
        invite: &WorkspaceInvite,
    ) -> Result<InviteInsertOutcome> {
        dispatch!(self, backend => backend.insert_workspace_invite(invite).await)
    }

    /// Mint a workspace invitation only if a guest seat remains. The limit,
    /// expiry reconciliation, issuer and archive checks share the insert's
    /// write transaction with direct guest admissions and invite joins.
    ///
    /// # Errors
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_workspace_invite_within_cap(
        &self,
        invite: &WorkspaceInvite,
        max_guests: u32,
    ) -> Result<InviteInsertOutcome> {
        dispatch!(self, backend => backend.insert_workspace_invite_within_cap(invite, max_guests).await)
    }

    /// Fetch an invite by id, open or closed (`None` when unknown).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_workspace_invite(&self, id: &str) -> Result<Option<WorkspaceInvite>> {
        dispatch!(self, backend => backend.get_workspace_invite(id).await)
    }

    /// List a workspace's open invites (see [`INVITE_OPEN`]), oldest first.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_open_workspace_invites(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<WorkspaceInvite>> {
        dispatch!(self, backend => backend.list_open_workspace_invites(workspace_id).await)
    }

    /// Revoke an invite. Idempotent: returns whether the row flipped from
    /// open to revoked (`false` when unknown, expired, already revoked, or
    /// — for a pinned invite — redeemed; a closed invite keeps its terminal
    /// state).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn revoke_workspace_invite(&self, id: &str) -> Result<bool> {
        dispatch!(self, backend => backend.revoke_workspace_invite(id).await)
    }

    /// `workspace.archive`'s durable write: flip the row to Archived
    /// (scoped `status`/`archived`/`archived_at`/`updated_at` write), delete
    /// every direct guest membership, revoke every open invite and count the
    /// surviving members — in ONE `BEGIN IMMEDIATE` transaction, so the
    /// archive and the access revocation commit together or not at all.
    /// Under IMMEDIATE an `invite.accept` / capped member add (both write
    /// transactions of their own) serializes entirely before or entirely
    /// after this sweep: a join that committed first is swept here, one that
    /// commits later finds its invite closed. A failed statement rolls the
    /// whole transaction back and the workspace stays active.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist;
    /// `Error::Internal` if the database operation fails.
    pub async fn archive_workspace_detaching_guests(
        &self,
        id: &WorkspaceId,
        archived_at: &str,
    ) -> Result<ArchivedGuestSweep> {
        dispatch!(self, backend => backend.archive_workspace_detaching_guests(id, archived_at).await)
    }

    /// The automatic-sweep variant of [`Self::archive_workspace_detaching_guests`]:
    /// reads `auto_archive_disabled` inside the same `BEGIN IMMEDIATE`
    /// transaction as the flip and returns `Ok(None)` (nothing written) when
    /// the workspace opted out, so an opt-out committed after the sweep's
    /// last read can never be overtaken by the archive.
    ///
    /// # Errors
    ///
    /// As [`Self::archive_workspace_detaching_guests`].
    pub async fn archive_workspace_detaching_guests_unless_auto_archive_disabled(
        &self,
        id: &WorkspaceId,
        archived_at: &str,
    ) -> Result<Option<ArchivedGuestSweep>> {
        dispatch!(self, backend => backend.archive_workspace_detaching_guests_unless_auto_archive_disabled(id, archived_at).await)
    }

    /// Record a redemption of an **open** invite by `principal_id`: stamps
    /// the last redemption and counts one more membership. The conditional
    /// `UPDATE` returns `false` when the invite was revoked or expired
    /// meanwhile — or, for a pinned invite, already redeemed, which is what
    /// keeps a single-use link from being redeemed twice concurrently. A
    /// reusable (unpinned) invite stays open afterwards.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn redeem_workspace_invite(
        &self,
        id: &str,
        principal_id: &PrincipalId,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.redeem_workspace_invite(id, principal_id).await)
    }

    /// Admit a verified identity through one open workspace invitation transaction.
    /// Resolve the full identity triple before inserting: an existing person keeps
    /// its principal ID. Redeem the link, apply the profile and grant access together;
    /// every refusal writes nothing and any failure rolls all changes back.
    ///
    /// Existing credentials are rechecked and reused; proofs mint a credential only
    /// if the challenge's authorization generation still permits the person.
    /// Effective host members never spend a guest seat or gain a direct grant.
    /// Pinned invitations remain single-use, including an existing member's join.
    /// Rejoining a reusable invitation does not increase its redemption count.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` on storage failure or a missing identity key, and
    /// `Error::InvalidInput` for an empty credential hash or a one-owner violation.
    pub async fn join_workspace_by_invite(
        &self,
        invite_id: &str,
        workspace_id: &WorkspaceId,
        identity: &Principal,
        credential: HostJoinCredential<'_>,
        max_guests: u32,
    ) -> Result<InviteJoinOutcome> {
        dispatch!(self, backend => backend.join_workspace_by_invite(invite_id, workspace_id, identity, credential, max_guests).await)
    }
}

impl crate::SqliteStore {
    pub async fn get_principal(&self, id: &PrincipalId) -> Result<Principal> {
        let sql = format!("SELECT {PRINCIPAL_COLUMNS} FROM principal WHERE id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get principal failed: {e}")))?;
        row.as_ref()
            .map(map_principal_row)
            .ok_or_else(|| Error::NotFound(format!("principal {id}")))
    }

    pub async fn get_principals(&self, ids: &[PrincipalId]) -> Result<Vec<Principal>> {
        const IDS_PER_STATEMENT: usize = 32_000;
        let mut out = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(IDS_PER_STATEMENT) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql =
                format!("SELECT {PRINCIPAL_COLUMNS} FROM principal WHERE id IN ({placeholders})");
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
            for id in chunk {
                query = query.bind(&id.0);
            }
            let rows = query
                .fetch_all(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("get principals failed: {e}")))?;
            out.extend(rows.iter().map(map_principal_row));
        }
        Ok(out)
    }

    pub async fn get_device_principals(
        &self,
        ids: &[PrincipalId],
        viewer: Option<&PrincipalId>,
    ) -> Result<Vec<(Principal, intent_core::HostRole)>> {
        let mut out = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(32_000) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let mut sql = format!("SELECT {PRINCIPAL_COLUMNS}, EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = principal.id) AS is_member FROM principal WHERE id IN ({placeholders})");
            if viewer.is_some() {
                sql.push_str(" AND (id = ? OR EXISTS(SELECT 1 FROM principal v WHERE v.id = ? AND (v.is_primary = 1 OR EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = v.id))))");
            }
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
            for id in chunk {
                query = query.bind(id.as_str());
            }
            if let Some(viewer) = viewer {
                query = query.bind(viewer.as_str()).bind(viewer.as_str());
            }
            let rows = query
                .fetch_all(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("read device principals: {e}")))?;
            for row in rows {
                let person = map_principal_row(&row);
                let role = if person.is_primary {
                    intent_core::HostRole::Owner
                } else if row.get::<bool, _>("is_member") {
                    intent_core::HostRole::Member
                } else {
                    intent_core::HostRole::Guest
                };
                out.push((person, role));
            }
        }
        Ok(out)
    }

    pub async fn get_primary_principal(&self) -> Result<Principal> {
        let sql = format!("SELECT {PRINCIPAL_COLUMNS} FROM principal WHERE is_primary = 1");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get primary principal failed: {e}")))?;
        row.as_ref()
            .map(map_principal_row)
            .ok_or_else(|| Error::Internal("primary principal missing".to_string()))
    }

    pub async fn find_principal_by_identity(
        &self,
        identity: &PrincipalIdentity,
    ) -> Result<Option<Principal>> {
        let sql =
            format!("SELECT {PRINCIPAL_COLUMNS} FROM principal WHERE {PRINCIPAL_BY_IDENTITY}");
        let row = bind_identity(sqlx::query(sqlx::AssertSqlSafe(sql.as_str())), identity)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("find principal by identity failed: {e}")))?;
        Ok(row.as_ref().map(map_principal_row))
    }

    pub async fn find_principal_by_github_user_id(
        &self,
        github_user_id: i64,
    ) -> Result<Option<Principal>> {
        self.find_principal_by_identity(&PrincipalIdentity::github(github_user_id))
            .await
    }

    pub async fn list_principals(&self) -> Result<Vec<Principal>> {
        let sql = format!(
            "SELECT {PRINCIPAL_COLUMNS} FROM principal ORDER BY is_primary DESC, created_at, id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list principals failed: {e}")))?;
        Ok(rows.iter().map(map_principal_row).collect())
    }

    pub async fn list_credentialed_guest_principals(&self) -> Result<Vec<Principal>> {
        let sql = format!(
            "SELECT {PRINCIPAL_COLUMNS} FROM principal p \
             WHERE p.is_primary = 0 AND EXISTS (\
                 SELECT 1 FROM principal_credential c \
                 WHERE c.principal_id = p.id AND c.revoked_at IS NULL) \
             ORDER BY p.created_at, p.id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list credentialed guests failed: {e}")))?;
        Ok(rows.iter().map(map_principal_row).collect())
    }

    pub async fn list_sharing_principals(&self) -> Result<Vec<(Principal, intent_core::HostRole)>> {
        let rows = sqlx::query(
            "SELECT p.*, h.principal_id IS NOT NULL AS is_host_member \
             FROM principal p LEFT JOIN host_member h ON h.principal_id = p.id \
             WHERE p.is_primary = 0 AND EXISTS (SELECT 1 FROM principal_credential c \
                 WHERE c.principal_id = p.id AND c.revoked_at IS NULL) \
             ORDER BY p.created_at, p.id",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("sharing directory failed: {e}")))?;
        Ok(rows
            .iter()
            .map(|r| {
                (
                    map_principal_row(r),
                    if r.get::<bool, _>("is_host_member") {
                        intent_core::HostRole::Member
                    } else {
                        intent_core::HostRole::Guest
                    },
                )
            })
            .collect())
    }

    pub async fn upsert_principal(&self, p: &Principal) -> Result<()> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut conn = self
            .write_pool()
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("upsert principal acquire failed: {e}")))?;
        if principal_authority_changes(&mut conn, p).await? {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
        }
        let sql = format!(
            "INSERT INTO principal ({PRINCIPAL_COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?,?) \
             ON CONFLICT(id) DO UPDATE SET {PRINCIPAL_UPSERT_SET}"
        );
        bind_principal(sqlx::query(sqlx::AssertSqlSafe(sql.as_str())), p)
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("upsert principal failed: {e}")))?;
        self.bump_auth_epoch();
        drop(conn);
        lifecycle.settle_after_retirement().await?;
        Ok(())
    }

    pub async fn get_workspace_owner_principal_id(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<PrincipalId>> {
        let row = sqlx::query("SELECT owner_principal_id FROM workspace WHERE id = ?")
            .bind(&workspace_id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get workspace owner failed: {e}")))?;
        Ok(row
            .and_then(|r| r.get::<Option<String>, _>("owner_principal_id"))
            .map(PrincipalId))
    }

    pub async fn get_workspace_author_fallback(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<WorkspaceAuthorFallback>> {
        let row = sqlx::query(
            "SELECT legacy_author_principal_id, owner_principal_id FROM workspace WHERE id = ?",
        )
        .bind(&workspace_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get workspace author fallback failed: {e}")))?;
        Ok(row.map(|r| WorkspaceAuthorFallback {
            legacy_author_principal_id: r
                .get::<Option<String>, _>("legacy_author_principal_id")
                .map(PrincipalId),
            owner_principal_id: r
                .get::<Option<String>, _>("owner_principal_id")
                .map(PrincipalId),
        }))
    }

    pub async fn set_workspace_legacy_author_principal_id(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: Option<&PrincipalId>,
    ) -> Result<()> {
        let result =
            sqlx::query("UPDATE workspace SET legacy_author_principal_id = ? WHERE id = ?")
                .bind(principal_id.map(|p| p.0.as_str()))
                .bind(&workspace_id.0)
                .execute(self.write_pool())
                .await
                .map_err(|e| Error::Internal(format!("set workspace legacy author failed: {e}")))?;
        if result.rows_affected() == 0 {
            return Err(Error::NotFound(format!("workspace {workspace_id}")));
        }
        Ok(())
    }

    pub async fn workspace_membership_summaries(
        &self,
        viewer: Option<&PrincipalId>,
        workspace_ids: &[WorkspaceId],
    ) -> Result<HashMap<WorkspaceId, WorkspaceMembership>> {
        if workspace_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut tx = self.sharing_snapshot(workspace_ids, None).await?;
        let placeholders = vec!["?"; workspace_ids.len()].join(",");
        let sql = format!(
            "WITH viewer AS (SELECT p.id, p.is_primary, h.principal_id IS NOT NULL AS is_host_member \
                FROM principal p LEFT JOIN host_member h ON h.principal_id = p.id WHERE p.id = ?) \
             SELECT w.id AS workspace_id, w.owner_principal_id, \
                COALESCE(v.is_primary OR CASE WHEN v.is_host_member THEN w.id <> ? \
                    ELSE m.role = 'owner' END, 0) AS can_manage, \
                CASE WHEN w.id = ? THEN s.direct_count ELSE s.non_host_count + h.member_count END AS member_count, \
                s.open_invite_count, \
                COALESCE(m.role, CASE WHEN v.is_host_member AND w.id <> ? THEN 'collaborator' END) AS my_role \
             FROM workspace w JOIN workspace_sharing_summary s ON s.workspace_id = w.id \
             CROSS JOIN host_membership_state h LEFT JOIN viewer v ON 1 = 1 \
             LEFT JOIN workspace_member m ON m.workspace_id = w.id AND m.principal_id = v.id \
             WHERE h.id = 1 AND w.id IN ({placeholders})"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .persistent(false)
            .bind(viewer.map(|p| p.0.as_str()))
            .bind(intent_core::CHIEF_WORKSPACE_ID)
            .bind(intent_core::CHIEF_WORKSPACE_ID)
            .bind(intent_core::CHIEF_WORKSPACE_ID);
        for id in workspace_ids {
            query = query.bind(&id.0);
        }
        let rows = query
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("workspace membership summaries failed: {e}")))?;
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("sharing snapshot commit failed: {e}")))?;
        rows.iter()
            .map(|r| {
                let my_role = r
                    .get::<Option<String>, _>("my_role")
                    .map(|role| enum_from_db::<WorkspaceRole>(&role))
                    .transpose()?;
                Ok((
                    WorkspaceId(r.get("workspace_id")),
                    WorkspaceMembership {
                        can_manage: r.get("can_manage"),
                        owner_principal_id: r
                            .get::<Option<String>, _>("owner_principal_id")
                            .map(PrincipalId),
                        my_role,
                        member_count: u64::try_from(r.get::<i64, _>("member_count")).unwrap_or(0),
                        open_invite_count: u64::try_from(r.get::<i64, _>("open_invite_count"))
                            .unwrap_or(0),
                    },
                ))
            })
            .collect()
    }

    pub async fn list_workspace_members(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<WorkspaceMember>> {
        let sql = format!(
            "SELECT {MEMBER_COLUMNS} FROM workspace_member WHERE workspace_id = ? \
             ORDER BY CASE role WHEN 'owner' THEN 0 ELSE 1 END, added_at, principal_id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list workspace members failed: {e}")))?;
        rows.iter().map(map_member_row).collect()
    }

    pub async fn list_effective_workspace_members(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<EffectiveWorkspaceMember>> {
        let rows = sqlx::query(
            "WITH people AS (SELECT principal_id FROM workspace_member WHERE workspace_id = ? \
                 UNION SELECT principal_id FROM host_member WHERE ? <> ?) \
             SELECT p.*, m.role AS direct_role, h.principal_id IS NOT NULL AS is_host_member, \
                 CASE WHEN h.principal_id IS NOT NULL AND w.id <> ? THEN h.added_at \
                      ELSE m.added_at END AS member_added_at \
             FROM people x JOIN principal p ON p.id = x.principal_id \
             JOIN workspace w ON w.id = ? \
             LEFT JOIN workspace_member m ON m.workspace_id = w.id AND m.principal_id = p.id \
             LEFT JOIN host_member h ON h.principal_id = p.id \
             ORDER BY p.is_primary DESC, member_added_at, p.id",
        )
        .bind(workspace_id.as_str())
        .bind(workspace_id.as_str())
        .bind(intent_core::CHIEF_WORKSPACE_ID)
        .bind(intent_core::CHIEF_WORKSPACE_ID)
        .bind(workspace_id.as_str())
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("effective workspace roster failed: {e}")))?;
        rows.iter()
            .map(|r| {
                let principal = map_principal_row(r);
                Ok(EffectiveWorkspaceMember {
                    role: if principal.is_primary {
                        WorkspaceRole::Owner
                    } else if r.get::<bool, _>("is_host_member") {
                        WorkspaceRole::Collaborator
                    } else {
                        enum_from_db(r.get::<String, _>("direct_role").as_str())?
                    },
                    host_role: if principal.is_primary {
                        intent_core::HostRole::Owner
                    } else if r.get::<bool, _>("is_host_member") {
                        intent_core::HostRole::Member
                    } else {
                        intent_core::HostRole::Guest
                    },
                    principal,
                    added_at: r.get("member_added_at"),
                })
            })
            .collect()
    }

    pub async fn effective_principal_workspace_ids(
        &self,
        principal: &PrincipalId,
    ) -> Result<Vec<WorkspaceId>> {
        sqlx::query_scalar::<_, String>(
            "SELECT workspace_id FROM workspace_member WHERE principal_id = ? \
             UNION SELECT w.id FROM workspace w WHERE w.id <> ? \
             AND substr(w.id, 1, 9) <> '__home__:' \
             AND EXISTS(SELECT 1 FROM host_member WHERE principal_id = ?)",
        )
        .bind(principal.as_str())
        .bind(intent_core::CHIEF_WORKSPACE_ID)
        .bind(principal.as_str())
        .fetch_all(self.read_pool())
        .await
        .map(|ids| ids.into_iter().map(WorkspaceId).collect())
        .map_err(|e| Error::Internal(format!("effective presence workspaces failed: {e}")))
    }

    pub async fn list_principal_memberships(
        &self,
        principal_id: &PrincipalId,
    ) -> Result<Vec<WorkspaceMember>> {
        let sql = format!(
            "SELECT {MEMBER_COLUMNS} FROM workspace_member WHERE principal_id = ? \
             ORDER BY added_at, workspace_id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&principal_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list principal memberships failed: {e}")))?;
        rows.iter().map(map_member_row).collect()
    }

    pub async fn has_workspace_membership(&self, principal_id: &PrincipalId) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workspace_member WHERE principal_id = ?)")
            .bind(&principal_id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("check principal membership failed: {e}")))
    }

    pub async fn get_workspace_member_role(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
    ) -> Result<Option<WorkspaceRole>> {
        let row = sqlx::query(
            "SELECT role FROM workspace_member WHERE workspace_id = ? AND principal_id = ?",
        )
        .bind(&workspace_id.0)
        .bind(&principal_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get workspace member role failed: {e}")))?;
        row.map(|r| enum_from_db::<WorkspaceRole>(&r.get::<String, _>("role")))
            .transpose()
    }

    pub async fn add_workspace_member(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        role: WorkspaceRole,
    ) -> Result<bool> {
        let pool = self.write_pool();
        crate::with_write_txn_retry(|| async {
            // Each attempt owns its own ticket. A later retry never confirms
            // an earlier failed/indeterminate transaction's barrier.
            let mut lifecycle = self.repository_lifecycle_write().await?;
            let mut tx = pool
                .begin()
                .await
                .map_err(|e| Error::Internal(format!("add workspace member begin failed: {e}")))?;
            if member_role_in_txn(&mut tx, workspace_id, principal_id)
                .await?
                .is_none()
                || workspace_owner_needs_sync(&mut tx, workspace_id).await?
            {
                lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
            }
            let sql = format!(
                "INSERT INTO workspace_member ({MEMBER_COLUMNS}) VALUES (?,?,?,?) \
                 ON CONFLICT(workspace_id, principal_id) DO NOTHING"
            );
            let res = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&workspace_id.0)
                .bind(&principal_id.0)
                .bind(role.as_str())
                .bind(now_iso())
                .execute(&mut *tx)
                .await
                .map_err(|e| map_owner_violation(&e, workspace_id, "add workspace member"))?;
            sync_workspace_owner(&mut tx, workspace_id).await?;
            tx.commit()
                .await
                .map_err(|e| Error::Internal(format!("add workspace member commit failed: {e}")))?;
            self.bump_auth_epoch();
            lifecycle.settle_after_retirement().await?;
            Ok(res.rows_affected() > 0)
        })
        .await
    }

    pub async fn add_workspace_collaborator_within_cap(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        max_guests: u32,
    ) -> Result<CollaboratorAddOutcome> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut conn = self
            .write_pool()
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("capped member add acquire failed: {e}")))?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("capped member add begin failed: {e}")))?;

        let body_result: Result<CollaboratorAddOutcome> = async {
            let inherited: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM host_member WHERE principal_id = ?) AND ? <> ?",
            ).bind(principal_id.as_str()).bind(workspace_id.as_str()).bind(intent_core::CHIEF_WORKSPACE_ID)
                .fetch_one(&mut *conn).await
                .map_err(|e|Error::Internal(format!("capped member add host role failed: {e}")))?;
            if inherited { return Ok(CollaboratorAddOutcome::AlreadyMember); }
            if workspace_archived_in_txn(&mut conn, workspace_id, "capped member add").await?
                == Some(true)
            {
                return Ok(CollaboratorAddOutcome::WorkspaceArchived);
            }
            let active_credential: Option<i64> = sqlx::query_scalar(
                "SELECT 1 FROM principal_credential \
                    WHERE principal_id = ? AND revoked_at IS NULL LIMIT 1",
            )
            .bind(&principal_id.0)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| {
                Error::Internal(format!("capped member add credential check failed: {e}"))
            })?;
            if active_credential.is_none() {
                return Ok(CollaboratorAddOutcome::NoActiveCredential);
            }
            let already_member: Option<i64> = sqlx::query_scalar(
                "SELECT 1 FROM workspace_member WHERE workspace_id = ? AND principal_id = ?",
            )
            .bind(&workspace_id.0)
            .bind(&principal_id.0)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("capped member add member check failed: {e}")))?;
            if already_member.is_some() {
                return Ok(CollaboratorAddOutcome::AlreadyMember);
            }
            crate::sharing_projection::reconcile_invite_expiry(&mut conn, std::slice::from_ref(workspace_id), &now_iso()).await?;
            let committed: i64 = sqlx::query_scalar("SELECT guest_count + open_invite_count FROM workspace_sharing_summary WHERE workspace_id = ?")
                .bind(workspace_id.as_str()).fetch_one(&mut *conn).await
                .map_err(|e| Error::Internal(format!("capped member add guest count failed: {e}")))?;
            if u64::try_from(committed).unwrap_or(u64::MAX) >= u64::from(max_guests) {
                return Ok(CollaboratorAddOutcome::WorkspaceFull);
            }
            let insert =
                format!("INSERT INTO workspace_member ({MEMBER_COLUMNS}) VALUES (?,?,?,?)");
            lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
            sqlx::query(sqlx::AssertSqlSafe(insert.as_str()))
                .bind(&workspace_id.0)
                .bind(&principal_id.0)
                .bind(WorkspaceRole::Collaborator.as_str())
                .bind(now_iso())
                .execute(&mut *conn)
                .await
                .map_err(|e| map_owner_violation(&e, workspace_id, "capped member add"))?;
            Ok(CollaboratorAddOutcome::Added)
        }
        .await;

        let result =
            crate::commit_with_rollback_guard(conn, body_result, "capped member add commit failed")
                .await;
        if matches!(result, Ok(CollaboratorAddOutcome::Added)) {
            self.bump_auth_epoch();
        }
        lifecycle.finish(result).await
    }

    pub async fn set_workspace_member_role(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        role: WorkspaceRole,
    ) -> Result<()> {
        let pool = self.write_pool();
        crate::with_write_txn_retry(|| async {
            let mut lifecycle = self.repository_lifecycle_write().await?;
            let mut tx = pool.begin().await.map_err(|e| {
                Error::Internal(format!("set workspace member role begin failed: {e}"))
            })?;
            let previous = member_role_in_txn(&mut tx, workspace_id, principal_id).await?;
            if previous.is_some()
                && (previous.as_deref() != Some(role.as_str())
                    || workspace_owner_needs_sync(&mut tx, workspace_id).await?)
            {
                lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
            }
            let res = sqlx::query(
                "UPDATE workspace_member SET role = ? WHERE workspace_id = ? AND principal_id = ?",
            )
            .bind(role.as_str())
            .bind(&workspace_id.0)
            .bind(&principal_id.0)
            .execute(&mut *tx)
            .await
            .map_err(|e| map_owner_violation(&e, workspace_id, "set workspace member role"))?;
            if res.rows_affected() == 0 {
                return Err(Error::NotFound(format!(
                    "principal {principal_id} is not a member of workspace {workspace_id}"
                )));
            }
            sync_workspace_owner(&mut tx, workspace_id).await?;
            tx.commit().await.map_err(|e| {
                Error::Internal(format!("set workspace member role commit failed: {e}"))
            })?;
            self.bump_auth_epoch();
            lifecycle.settle_after_retirement().await?;
            Ok(())
        })
        .await
    }

    pub async fn set_workspace_guest_role(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        role: WorkspaceRole,
        actor: Option<&PrincipalId>,
    ) -> Result<bool> {
        if role == WorkspaceRole::Owner {
            return Err(Error::InvalidParams("the owner role is immutable".into()));
        }
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| Error::Internal(format!("set guest role begin failed: {e}")))?;
        if let Some(actor) = actor {
            let allowed: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM principal WHERE id = ? AND is_primary = 1) OR EXISTS(SELECT 1 FROM workspace_member WHERE workspace_id = ? AND principal_id = ? AND role = 'owner')"
            ).bind(actor.as_str()).bind(workspace_id.as_str()).bind(actor.as_str())
                .fetch_one(&mut *tx).await
                .map_err(|e| Error::Internal(format!("set guest role actor failed: {e}")))?;
            if !allowed {
                return Err(Error::Forbidden(
                    "workspace.members.setRole requires the workspace owner".into(),
                ));
            }
        }
        let previous = member_role_in_txn(&mut tx, workspace_id, principal_id)
            .await?
            .ok_or_else(|| Error::NotFound(format!("workspace member {principal_id}")))?;
        if previous == "owner" {
            return Err(Error::InvalidParams("the owner role is immutable".into()));
        }
        let inherited: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM host_member WHERE principal_id = ?) OR EXISTS(SELECT 1 FROM principal WHERE id = ? AND is_primary = 1)")
            .bind(principal_id.as_str()).bind(principal_id.as_str()).fetch_one(&mut *tx).await
            .map_err(|e| Error::Internal(format!("set guest role target failed: {e}")))?;
        if inherited {
            return Err(Error::HostMembershipRequired);
        }
        let changed = previous != role.as_str();
        if changed {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
            sqlx::query(
                "UPDATE workspace_member SET role = ? WHERE workspace_id = ? AND principal_id = ?",
            )
            .bind(role.as_str())
            .bind(workspace_id.as_str())
            .bind(principal_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("set guest role failed: {e}")))?;
        }
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("set guest role commit failed: {e}")))?;
        if changed {
            self.bump_auth_epoch();
        }
        lifecycle.settle_after_retirement().await?;
        Ok(changed)
    }

    pub async fn remove_workspace_member(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
    ) -> Result<bool> {
        let pool = self.write_pool();
        crate::with_write_txn_retry(|| async {
            let mut lifecycle = self.repository_lifecycle_write().await?;
            let mut tx = pool.begin().await.map_err(|e| {
                Error::Internal(format!("remove workspace member begin failed: {e}"))
            })?;
            if member_role_in_txn(&mut tx, workspace_id, principal_id)
                .await?
                .is_some()
                || workspace_owner_needs_sync(&mut tx, workspace_id).await?
            {
                lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
            }
            let res = sqlx::query(
                "DELETE FROM workspace_member WHERE workspace_id = ? AND principal_id = ?",
            )
            .bind(&workspace_id.0)
            .bind(&principal_id.0)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("remove workspace member failed: {e}")))?;
            sync_workspace_owner(&mut tx, workspace_id).await?;
            tx.commit().await.map_err(|e| {
                Error::Internal(format!("remove workspace member commit failed: {e}"))
            })?;
            self.bump_auth_epoch();
            lifecycle.settle_after_retirement().await?;
            Ok(res.rows_affected() > 0)
        })
        .await
    }

    pub async fn remove_workspace_guest(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
    ) -> Result<bool> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| Error::Internal(format!("remove guest begin failed: {e}")))?;
        let inherited: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM host_member WHERE principal_id = ?)")
                .bind(principal_id.as_str())
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("remove guest role failed: {e}")))?;
        if inherited {
            return Err(Error::HostMembershipRequired);
        }
        let owner:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workspace_member WHERE workspace_id = ? AND principal_id = ? AND role = 'owner')")
            .bind(workspace_id.as_str()).bind(principal_id.as_str()).fetch_one(&mut *tx).await
            .map_err(|e|Error::Internal(format!("remove guest owner check failed: {e}")))?;
        if owner {
            return Err(Error::InvalidParams(
                "the workspace owner cannot leave or be removed".into(),
            ));
        }
        if member_role_in_txn(&mut tx, workspace_id, principal_id)
            .await?
            .is_some()
        {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
        }
        let deleted =
            sqlx::query("DELETE FROM workspace_member WHERE workspace_id = ? AND principal_id = ?")
                .bind(workspace_id.as_str())
                .bind(principal_id.as_str())
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("remove guest failed: {e}")))?;
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("remove guest commit failed: {e}")))?;
        self.bump_auth_epoch();
        lifecycle.settle_after_retirement().await?;
        Ok(deleted.rows_affected() > 0)
    }

    pub async fn insert_principal_credential(
        &self,
        principal_id: &PrincipalId,
        token_hash: &str,
    ) -> Result<PrincipalCredential> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let now = now_iso();
        lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
        sqlx::query(
            "INSERT INTO principal_credential (token_hash, principal_id, created_at) \
             VALUES (?,?,?)",
        )
        .bind(token_hash)
        .bind(&principal_id.0)
        .bind(&now)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("insert principal credential failed: {e}")))?;
        self.bump_auth_epoch();
        lifecycle.settle_after_retirement().await?;
        Ok(PrincipalCredential {
            token_hash: token_hash.to_string(),
            principal_id: principal_id.clone(),
            created_at: now,
            last_used_at: None,
            revoked_at: None,
        })
    }

    pub async fn lookup_principal_credential(
        &self,
        token_hash: &str,
    ) -> Result<Option<PrincipalCredential>> {
        let sql =
            format!("SELECT {CREDENTIAL_COLUMNS} FROM principal_credential WHERE token_hash = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(token_hash)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("lookup principal credential failed: {e}")))?;
        Ok(row.as_ref().map(map_credential_row))
    }

    pub async fn list_principal_credentials(
        &self,
        principal_id: &PrincipalId,
    ) -> Result<Vec<PrincipalCredential>> {
        let sql = format!(
            "SELECT {CREDENTIAL_COLUMNS} FROM principal_credential WHERE principal_id = ? \
             ORDER BY created_at DESC, token_hash"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&principal_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list principal credentials failed: {e}")))?;
        Ok(rows.iter().map(map_credential_row).collect())
    }

    pub async fn touch_principal_credential(&self, token_hash: &str) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE principal_credential SET last_used_at = ? \
             WHERE token_hash = ? AND revoked_at IS NULL",
        )
        .bind(now_iso())
        .bind(token_hash)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("touch principal credential failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn resolve_active_principal_credential(
        &self,
        token_hash: &str,
    ) -> Result<Option<PrincipalId>> {
        let row = sqlx::query(
            "UPDATE principal_credential SET last_used_at = ? \
             WHERE token_hash = ? AND revoked_at IS NULL \
             RETURNING principal_id",
        )
        .bind(now_iso())
        .bind(token_hash)
        .fetch_optional(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("resolve principal credential failed: {e}")))?;
        Ok(row.map(|r| PrincipalId(r.get::<String, _>("principal_id"))))
    }

    pub async fn revoke_principal_credential(&self, token_hash: &str) -> Result<bool> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut conn = self.write_pool().acquire().await.map_err(|e| {
            Error::Internal(format!("revoke principal credential acquire failed: {e}"))
        })?;
        let active: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM principal_credential WHERE token_hash = ? AND revoked_at IS NULL)")
            .bind(token_hash).fetch_one(&mut *conn).await
            .map_err(|e| Error::Internal(format!("read credential authority failed: {e}")))?;
        if active {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
        }
        let res = sqlx::query(
            "UPDATE principal_credential SET revoked_at = ? \
             WHERE token_hash = ? AND revoked_at IS NULL",
        )
        .bind(now_iso())
        .bind(token_hash)
        .execute(&mut *conn)
        .await
        .map_err(|e| Error::Internal(format!("revoke principal credential failed: {e}")))?;
        self.bump_auth_epoch();
        drop(conn);
        lifecycle.settle_after_retirement().await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn revoke_all_principal_credentials(
        &self,
        principal_id: &PrincipalId,
    ) -> Result<u64> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut conn = self.write_pool().acquire().await.map_err(|e| {
            Error::Internal(format!("revoke principal credentials acquire failed: {e}"))
        })?;
        let active: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM principal_credential WHERE principal_id = ? AND revoked_at IS NULL)")
            .bind(&principal_id.0).fetch_one(&mut *conn).await
            .map_err(|e| Error::Internal(format!("read principal credentials authority failed: {e}")))?;
        if active {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
        }
        let res = sqlx::query(
            "UPDATE principal_credential SET revoked_at = ? \
             WHERE principal_id = ? AND revoked_at IS NULL",
        )
        .bind(now_iso())
        .bind(&principal_id.0)
        .execute(&mut *conn)
        .await
        .map_err(|e| Error::Internal(format!("revoke principal credentials failed: {e}")))?;
        self.bump_auth_epoch();
        drop(conn);
        lifecycle.settle_after_retirement().await?;
        Ok(res.rows_affected())
    }

    pub async fn count_principals(&self) -> Result<u64> {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM principal")
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("count principals failed: {e}")))?;
        Ok(u64::try_from(n).unwrap_or(0))
    }

    pub async fn count_open_workspace_invites(&self) -> Result<u64> {
        let sql = format!("SELECT COUNT(*) FROM workspace_invite i WHERE {INVITE_OPEN}");
        let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(now_iso())
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("count open workspace invites failed: {e}")))?;
        Ok(u64::try_from(n).unwrap_or(0))
    }

    pub async fn count_workspace_guests(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<WorkspaceGuestCount> {
        let mut tx = self
            .sharing_snapshot(std::slice::from_ref(workspace_id), None)
            .await?;
        let row = sqlx::query("SELECT guest_count AS collaborators, open_invite_count AS open_invites FROM workspace_sharing_summary WHERE workspace_id = ?")
            .bind(workspace_id.as_str()).fetch_optional(&mut *tx).await
            .map_err(|e| Error::Internal(format!("count workspace guests failed: {e}")))?;
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("guest snapshot commit failed: {e}")))?;
        let Some(row) = row else {
            return Ok(WorkspaceGuestCount::default());
        };
        Ok(WorkspaceGuestCount {
            collaborators: u64::try_from(row.get::<i64, _>("collaborators")).unwrap_or(0),
            open_invites: u64::try_from(row.get::<i64, _>("open_invites")).unwrap_or(0),
        })
    }

    pub async fn insert_workspace_invite(
        &self,
        invite: &WorkspaceInvite,
    ) -> Result<InviteInsertOutcome> {
        self.insert_workspace_invite_with_limit(invite, None).await
    }

    pub async fn insert_workspace_invite_within_cap(
        &self,
        invite: &WorkspaceInvite,
        max_guests: u32,
    ) -> Result<InviteInsertOutcome> {
        self.insert_workspace_invite_with_limit(invite, Some(max_guests))
            .await
    }

    async fn insert_workspace_invite_with_limit(
        &self,
        invite: &WorkspaceInvite,
        max_guests: Option<u32>,
    ) -> Result<InviteInsertOutcome> {
        let mut conn =
            self.write_pool().acquire().await.map_err(|e| {
                Error::Internal(format!("insert workspace invite acquire failed: {e}"))
            })?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("insert workspace invite begin failed: {e}")))?;

        let body_result: Result<InviteInsertOutcome> = async {
            if workspace_archived_in_txn(&mut conn, &invite.workspace_id, "insert workspace invite")
                .await?
                == Some(true)
            {
                return Ok(InviteInsertOutcome::WorkspaceArchived);
            }
            let authorized: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM principal p WHERE p.id = ? AND (p.is_primary = 1 \
                 OR EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = p.id) \
                 OR EXISTS(SELECT 1 FROM workspace_member m WHERE m.principal_id = p.id AND m.workspace_id = ? AND m.role = 'owner')))"
            ).bind(&invite.created_by_principal_id.0).bind(&invite.workspace_id.0)
                .fetch_one(&mut *conn).await.map_err(|e| Error::Internal(format!("invite issuer check failed: {e}")))?;
            if !authorized { return Ok(InviteInsertOutcome::IssuerForbidden); }
            if let Some(max_guests) = max_guests {
                crate::sharing_projection::reconcile_invite_expiry(&mut conn, std::slice::from_ref(&invite.workspace_id), &now_iso()).await?;
                let committed: i64 = sqlx::query_scalar("SELECT guest_count + open_invite_count FROM workspace_sharing_summary WHERE workspace_id = ?")
                    .bind(invite.workspace_id.as_str()).fetch_one(&mut *conn).await
                    .map_err(|e| Error::Internal(format!("invite seat check failed: {e}")))?;
                if u64::try_from(committed).unwrap_or(u64::MAX) >= u64::from(max_guests) {
                    return Ok(InviteInsertOutcome::WorkspaceFull);
                }
            }
            let sql = format!(
                "INSERT INTO workspace_invite ({INVITE_COLUMNS}) \
                 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
            );
            // The pin is dual-written like a principal's identity: the triple
            // the row resolves by, plus its github.com projection.
            let pin_identity = invite.pin_identity_key();
            let pin_github_user_id = invite.pin_github_user_id.or_else(|| {
                pin_identity
                    .as_ref()
                    .and_then(PrincipalIdentity::github_user_id)
            });
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&invite.id)
                .bind(&invite.workspace_id.0)
                .bind(&invite.secret_hash)
                .bind(&invite.secret)
                .bind(&invite.created_by_principal_id.0)
                .bind(pin_github_user_id)
                .bind(&invite.pin_login)
                .bind(&invite.created_at)
                .bind(&invite.expires_at)
                .bind(&invite.redeemed_at)
                .bind(
                    invite
                        .redeemed_by_principal_id
                        .as_ref()
                        .map(|p| p.0.as_str()),
                )
                .bind(&invite.revoked_at)
                .bind(i64::try_from(invite.redemption_count).unwrap_or(i64::MAX))
                .bind(pin_identity.as_ref().map(|i| i.provider.as_str()))
                .bind(pin_identity.as_ref().map(|i| i.host.as_str()))
                .bind(pin_identity.as_ref().map(|i| i.external_user_id.as_str()))
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("insert workspace invite failed: {e}")))?;
            Ok(InviteInsertOutcome::Inserted)
        }
        .await;

        crate::commit_with_rollback_guard(
            conn,
            body_result,
            "insert workspace invite commit failed",
        )
        .await
    }

    pub async fn get_workspace_invite(&self, id: &str) -> Result<Option<WorkspaceInvite>> {
        let sql = format!("SELECT {INVITE_COLUMNS} FROM workspace_invite WHERE id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(id)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get workspace invite failed: {e}")))?;
        Ok(row.as_ref().map(map_invite_row))
    }

    pub async fn list_open_workspace_invites(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<WorkspaceInvite>> {
        let sql = format!(
            "SELECT {INVITE_COLUMNS} FROM workspace_invite i \
             WHERE i.workspace_id = ? AND {INVITE_OPEN} \
             ORDER BY i.created_at, i.id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .bind(now_iso())
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list workspace invites failed: {e}")))?;
        Ok(rows.iter().map(map_invite_row).collect())
    }

    pub async fn revoke_workspace_invite(&self, id: &str) -> Result<bool> {
        let now = now_iso();
        let sql = format!(
            "UPDATE workspace_invite AS i SET revoked_at = ? WHERE i.id = ? AND {INVITE_OPEN}"
        );
        let res = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&now)
            .bind(id)
            .bind(&now)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("revoke workspace invite failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn archive_workspace_detaching_guests(
        &self,
        id: &WorkspaceId,
        archived_at: &str,
    ) -> Result<ArchivedGuestSweep> {
        self.archive_workspace_detaching_guests_inner(id, archived_at, false)
            .await?
            .ok_or_else(|| Error::Internal("manual archive refused".into()))
    }

    pub async fn archive_workspace_detaching_guests_unless_auto_archive_disabled(
        &self,
        id: &WorkspaceId,
        archived_at: &str,
    ) -> Result<Option<ArchivedGuestSweep>> {
        self.archive_workspace_detaching_guests_inner(id, archived_at, true)
            .await
    }

    async fn archive_workspace_detaching_guests_inner(
        &self,
        id: &WorkspaceId,
        archived_at: &str,
        respect_auto_archive_opt_out: bool,
    ) -> Result<Option<ArchivedGuestSweep>> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut conn = self
            .write_pool()
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("archive workspace acquire failed: {e}")))?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("archive workspace begin failed: {e}")))?;

        let body_result: Result<Option<ArchivedGuestSweep>> = async {
            let archived: Option<bool> = sqlx::query_scalar("SELECT archived FROM workspace WHERE id=?")
                .bind(&id.0).fetch_optional(&mut *conn).await
                .map_err(|e| Error::Internal(format!("read archive binding failed: {e}")))?;
            // Read under the same IMMEDIATE transaction as the flip below, so a
            // concurrent `workspace.retire` cannot land between this check and
            // the write: a retired row is never flipped back to Archived.
            let retired: Option<bool> = sqlx::query_scalar("SELECT status = ? FROM workspace WHERE id=?")
                .bind(enum_to_db(&WorkspaceStatus::Retired)?)
                .bind(&id.0).fetch_optional(&mut *conn).await
                .map_err(|e| Error::Internal(format!("read archive status failed: {e}")))?;
            if retired == Some(true) {
                return Err(Error::WorkspaceRetired { workspace_id: id.0.clone() });
            }
            if respect_auto_archive_opt_out {
                let opted_out: Option<bool> =
                    sqlx::query_scalar("SELECT auto_archive_disabled <> 0 FROM workspace WHERE id=?")
                        .bind(&id.0)
                        .fetch_optional(&mut *conn)
                        .await
                        .map_err(|e| {
                            Error::Internal(format!("read auto-archive opt-out failed: {e}"))
                        })?;
                if opted_out == Some(true) {
                    return Ok(None);
                }
            }
            if archived == Some(false) {
                lifecycle.begin(&[crate::RepositoryLifecycleKey::Workspace(id.clone())])?;
            }
            let flipped = sqlx::query(
                "UPDATE workspace SET status=?, archived=1, archived_at=?, updated_at=? \
                 WHERE id=?",
            )
            .bind(enum_to_db(&WorkspaceStatus::Archived)?)
            .bind(archived_at)
            .bind(archived_at)
            .bind(&id.0)
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("archive workspace failed: {e}")))?;
            if flipped.rows_affected() == 0 {
                return Err(Error::NotFound(format!("workspace {id}")));
            }
            // The workspace's home ends with the archive (node-link.md
            // "Home final stop"): its stop is recorded in this write.
            crate::home_stop_repo::retire_workspace_home(&mut conn, id, archived_at, false).await?;
            let removed_collaborators: Vec<PrincipalId> = sqlx::query_scalar::<_, String>(
                "SELECT principal_id FROM workspace_member m \
                 WHERE workspace_id = ? AND role <> 'owner' \
                 AND NOT EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = m.principal_id) \
                 ORDER BY added_at, principal_id",
            )
            .bind(&id.0)
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("archive guest listing failed: {e}")))?
            .into_iter()
            .map(PrincipalId)
            .collect();
            if archived != Some(false) && !removed_collaborators.is_empty() {
                lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
            }
            let deleted = sqlx::query(
                "DELETE FROM workspace_member AS m WHERE workspace_id = ? AND role <> 'owner' \
                 AND NOT EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = m.principal_id)",
            )
            .bind(&id.0)
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("archive guest detach failed: {e}")))?;
            if usize::try_from(deleted.rows_affected()).ok() != Some(removed_collaborators.len()) {
                return Err(Error::Internal(format!(
                    "archive guest detach removed {} rows, expected {}",
                    deleted.rows_affected(),
                    removed_collaborators.len()
                )));
            }
            let revoke_sql = format!(
                "UPDATE workspace_invite AS i SET revoked_at = ? \
                 WHERE i.workspace_id = ? AND {INVITE_OPEN}"
            );
            let revoked = sqlx::query(sqlx::AssertSqlSafe(revoke_sql.as_str()))
                .bind(archived_at)
                .bind(&id.0)
                .bind(archived_at)
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("archive invite revoke failed: {e}")))?;
            let remaining: i64 =
                sqlx::query_scalar("SELECT CASE WHEN s.workspace_id = ? THEN s.direct_count ELSE s.non_host_count + h.member_count END FROM workspace_sharing_summary s CROSS JOIN host_membership_state h WHERE s.workspace_id = ? AND h.id = 1")
                    .bind(intent_core::CHIEF_WORKSPACE_ID)
                    .bind(&id.0)
                    .fetch_one(&mut *conn)
                    .await
                    .map_err(|e| Error::Internal(format!("archive member count failed: {e}")))?;
            Ok(Some(ArchivedGuestSweep {
                removed_collaborators,
                revoked_invites: revoked.rows_affected(),
                member_count: u64::try_from(remaining).unwrap_or(0),
            }))
        }
        .await;

        let result =
            crate::commit_with_rollback_guard(conn, body_result, "archive workspace commit failed")
                .await;
        if matches!(result, Ok(Some(_))) {
            self.bump_auth_epoch();
        }
        lifecycle.finish(result).await
    }

    pub async fn redeem_workspace_invite(
        &self,
        id: &str,
        principal_id: &PrincipalId,
    ) -> Result<bool> {
        let now = now_iso();
        let sql = format!(
            "UPDATE workspace_invite AS i SET redeemed_at = ?, redeemed_by_principal_id = ?, \
                 redemption_count = redemption_count + 1 \
             WHERE i.id = ? AND {INVITE_OPEN}"
        );
        let res = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&now)
            .bind(&principal_id.0)
            .bind(id)
            .bind(&now)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("redeem workspace invite failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn join_workspace_by_invite(
        &self,
        invite_id: &str,
        workspace_id: &WorkspaceId,
        identity: &Principal,
        credential: HostJoinCredential<'_>,
        max_guests: u32,
    ) -> Result<InviteJoinOutcome> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let identity_key = identity
            .identity_key()
            .ok_or_else(|| Error::Internal("invite join requires an identity key".to_string()))?;
        let mut conn = self
            .write_pool()
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("invite join acquire failed: {e}")))?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("invite join begin failed: {e}")))?;

        let body_result: Result<InviteJoinOutcome> = async {
            let now = now_iso();
            if workspace_archived_in_txn(&mut conn, workspace_id, "invite join").await?
                == Some(true)
            {
                return Ok(InviteJoinOutcome::WorkspaceArchived);
            }
            // Open-invite check before any write: under IMMEDIATE no other
            // writer can close it between here and the UPDATE below, so a
            // refused join commits a read-only transaction (no-op).
            let open_sql = format!(
                "SELECT {INVITE_COLUMNS} FROM workspace_invite i \
                 WHERE i.id = ? AND i.workspace_id = ? AND {INVITE_OPEN}"
            );
            let open = sqlx::query(sqlx::AssertSqlSafe(open_sql.as_str()))
                .bind(invite_id)
                .bind(&workspace_id.0)
                .bind(&now)
                .fetch_optional(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("invite join open check failed: {e}")))?;
            let Some(open) = open else { return Ok(InviteJoinOutcome::Closed); };
            let issuer: String = open.get("created_by_principal_id");
            let authorized: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM principal p WHERE p.id = ? AND (p.is_primary = 1 \
                 OR EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = p.id) \
                 OR EXISTS(SELECT 1 FROM workspace_member m WHERE m.principal_id = p.id AND m.workspace_id = ? AND m.role = 'owner')))"
            ).bind(&issuer).bind(&workspace_id.0).fetch_one(&mut *conn).await
                .map_err(|e| Error::Internal(format!("invite issuer check failed: {e}")))?;
            if !authorized { return Ok(InviteJoinOutcome::Closed); }
            if map_invite_row(&open).pin_identity_key().is_some_and(|pin| pin != identity_key) {
                return Ok(InviteJoinOutcome::PinMismatch);
            }
            let lookup =
                format!("SELECT {PRINCIPAL_COLUMNS} FROM principal WHERE {PRINCIPAL_BY_IDENTITY}");
            let existing = bind_identity(sqlx::query(sqlx::AssertSqlSafe(lookup.as_str())), &identity_key)
                .fetch_optional(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("invite join principal lookup failed: {e}")))?
                .as_ref()
                .map(map_principal_row);
            // The owner's own account resolves to the primary row: refuse
            // before any write, so the primary principal never gains a
            // per-principal credential or a redeemed invite.
            if identity.is_primary || existing.as_ref().is_some_and(|p| p.is_primary) {
                return Ok(InviteJoinOutcome::OwnerSelfJoin);
            }
            let effective_member = match &existing {
                Some(p) => sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM host_member WHERE principal_id = ?)")
                    .bind(&p.id.0).fetch_one(&mut *conn).await.map_err(|e| Error::Internal(format!("invite host role check failed: {e}")))?,
                None => false,
            };
            // Guest-cap check, same transaction as the membership insert: a
            // seat is only needed when the account is not already a member.
            let already_member = effective_member || match &existing {
                Some(p) => sqlx::query_scalar::<_, i64>(
                    "SELECT 1 FROM workspace_member WHERE workspace_id = ? AND principal_id = ?",
                )
                .bind(&workspace_id.0)
                .bind(&p.id.0)
                .fetch_optional(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("invite join member check failed: {e}")))?
                .is_some(),
                None => false,
            };
            if !already_member {
                let collaborators: i64 = sqlx::query_scalar("SELECT guest_count FROM workspace_sharing_summary WHERE workspace_id = ?")
                    .bind(workspace_id.as_str()).fetch_one(&mut *conn).await
                    .map_err(|e| Error::Internal(format!("invite join guest count failed: {e}")))?;
                if u64::try_from(collaborators).unwrap_or(u64::MAX) >= u64::from(max_guests) {
                    return Ok(InviteJoinOutcome::WorkspaceFull);
                }
            }
            let credential_hash = match credential {
                HostJoinCredential::Existing { token_hash } => {
                    let Some(holder) = &existing else { return Ok(InviteJoinOutcome::CredentialInvalid); };
                    let active: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM principal_credential WHERE token_hash = ? AND principal_id = ? AND revoked_at IS NULL)")
                        .bind(token_hash).bind(&holder.id.0).fetch_one(&mut *conn).await
                        .map_err(|e| Error::Internal(format!("invite credential check failed: {e}")))?;
                    if !active { return Ok(InviteJoinOutcome::CredentialInvalid); }
                    token_hash
                }
                HostJoinCredential::Proof { token_hash, authorization_generation } => {
                    let current: i64 = sqlx::query_scalar("SELECT authorization_generation FROM host_membership_state WHERE id = 1")
                        .fetch_one(&mut *conn).await.map_err(|e| Error::Internal(format!("invite generation failed: {e}")))?;
                    let revoked: Option<i64> = if let Some(person) = &existing {
                        sqlx::query_scalar("SELECT generation FROM principal_revocation WHERE principal_id = ?")
                            .bind(&person.id.0).fetch_optional(&mut *conn).await.map_err(|e| Error::Internal(format!("invite revocation failed: {e}")))?
                    } else { None };
                    if authorization_generation > u64::try_from(current).unwrap_or(0)
                        || revoked.is_some_and(|r| u64::try_from(r).unwrap_or(u64::MAX) > authorization_generation) {
                        return Ok(InviteJoinOutcome::AccessRevoked);
                    }
                    token_hash
                }
            };
            if credential_hash.is_empty() { return Err(Error::InvalidInput("empty credential hash".into())); }
            let was_existing = existing.is_some();
            let mut principal = existing.unwrap_or_else(|| identity.clone());
            principal.github_user_id = identity_key.github_user_id();
            principal.identity = Some(identity_key.clone());
            principal.login.clone_from(&identity.login);
            principal.display_name.clone_from(&identity.display_name);
            principal.avatar_url.clone_from(&identity.avatar_url);
            principal.updated_at.clone_from(&now);

            if principal_authority_changes(&mut conn, &principal).await?
                || !already_member
                || matches!(credential, HostJoinCredential::Proof { .. })
            {
                lifecycle.begin(&[crate::RepositoryLifecycleKey::WireAuthority])?;
            }

            let upsert = format!(
                "INSERT INTO principal ({PRINCIPAL_COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?,?){}",
                if was_existing { format!(" ON CONFLICT(id) DO UPDATE SET {PRINCIPAL_UPSERT_SET}") } else { String::new() }
            );
            bind_principal(sqlx::query(sqlx::AssertSqlSafe(upsert.as_str())), &principal)
                .execute(&mut *conn)
                .await
                .map_err(|e| {
                    Error::Internal(format!("invite join upsert principal failed: {e}"))
                })?;

            // A returning member's re-join is idempotent: the last-redemption
            // stamp moves, but only a new membership counts as a redemption.
            let redeem_sql = format!(
                "UPDATE workspace_invite AS i SET redeemed_at = ?, redeemed_by_principal_id = ?, \
                     redemption_count = redemption_count + ? \
                 WHERE i.id = ? AND i.workspace_id = ? AND {INVITE_OPEN}"
            );
            let redeemed = sqlx::query(sqlx::AssertSqlSafe(redeem_sql.as_str()))
                .bind(&now)
                .bind(&principal.id.0)
                .bind(i64::from(!already_member))
                .bind(invite_id)
                .bind(&workspace_id.0)
                .bind(&now)
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("invite join redeem failed: {e}")))?;
            if redeemed.rows_affected() == 0 {
                return Err(Error::Internal(format!(
                    "invite {invite_id} closed inside its own join transaction"
                )));
            }

            if !effective_member {
                let member = format!(
                    "INSERT INTO workspace_member ({MEMBER_COLUMNS}) VALUES (?,?,?,?) \
                     ON CONFLICT(workspace_id, principal_id) DO NOTHING"
                );
                sqlx::query(sqlx::AssertSqlSafe(member.as_str()))
                    .bind(&workspace_id.0)
                    .bind(&principal.id.0)
                    .bind(WorkspaceRole::Collaborator.as_str())
                    .bind(&now)
                    .execute(&mut *conn)
                    .await
                    .map_err(|e| map_owner_violation(&e, workspace_id, "invite join add member"))?;
            }
            if matches!(credential, HostJoinCredential::Proof { .. }) {
                sqlx::query(
                    "INSERT INTO principal_credential (token_hash, principal_id, created_at) \
                     VALUES (?,?,?)",
                )
                .bind(credential_hash)
                .bind(&principal.id.0)
                .bind(&now)
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("invite join insert credential failed: {e}")))?;
            }
            Ok(if already_member {
                InviteJoinOutcome::Rejoined(principal)
            } else {
                InviteJoinOutcome::Joined(principal)
            })
        }
        .await;

        let result =
            crate::commit_with_rollback_guard(conn, body_result, "invite join commit failed").await;
        if matches!(
            result,
            Ok(InviteJoinOutcome::Joined(_) | InviteJoinOutcome::Rejoined(_))
        ) {
            self.bump_auth_epoch();
        }
        lifecycle.finish(result).await
    }
}

fn map_invite_row(r: &SqliteRow) -> WorkspaceInvite {
    WorkspaceInvite {
        id: r.get("id"),
        workspace_id: WorkspaceId(r.get("workspace_id")),
        secret_hash: r.get("secret_hash"),
        secret: r.get("secret"),
        created_by_principal_id: PrincipalId(r.get("created_by_principal_id")),
        pin_identity: map_identity_columns(
            r,
            "pin_identity_provider",
            "pin_instance_host",
            "pin_external_user_id",
        ),
        pin_github_user_id: r.get("pin_github_user_id"),
        pin_login: r.get("pin_login"),
        created_at: r.get("created_at"),
        expires_at: r.get("expires_at"),
        redeemed_at: r.get("redeemed_at"),
        redeemed_by_principal_id: r
            .get::<Option<String>, _>("redeemed_by_principal_id")
            .map(PrincipalId),
        revoked_at: r.get("revoked_at"),
        redemption_count: u64::try_from(r.get::<i64, _>("redemption_count")).unwrap_or(0),
    }
}

/// Re-derive `workspace.owner_principal_id` from the `owner` membership rows
/// so the column stays a faithful mirror of the membership table after every
/// membership write: the current value is kept while it still names an
/// owner; otherwise the earliest-added owner wins, and `NULL` when there is
/// none. Keeping the current owner matters because `added_at` mixes the
/// migration trigger's millisecond stamps with `now_iso()`'s nanosecond ones,
/// so ordering two rows written in the same millisecond is not meaningful.
/// Runs inside the caller's write transaction.
async fn sync_workspace_owner(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    workspace_id: &WorkspaceId,
) -> Result<()> {
    sqlx::query(
        "UPDATE workspace SET owner_principal_id = COALESCE(\
            (SELECT m.principal_id FROM workspace_member m \
             WHERE m.workspace_id = workspace.id AND m.role = 'owner' \
               AND m.principal_id = workspace.owner_principal_id), \
            (SELECT m.principal_id FROM workspace_member m \
             WHERE m.workspace_id = workspace.id AND m.role = 'owner' \
             ORDER BY m.added_at, m.principal_id LIMIT 1)) \
         WHERE id = ?",
    )
    .bind(&workspace_id.0)
    .execute(&mut **tx)
    .await
    .map_err(|e| Error::Internal(format!("sync workspace owner failed: {e}")))?;
    Ok(())
}

/// `WHERE` body selecting a principal by its identity triple; bind the three
/// parts with [`bind_identity`].
pub(crate) const PRINCIPAL_BY_IDENTITY: &str =
    "identity_provider = ? AND instance_host = ? AND external_user_id = ?";

type SqliteQuery<'q> = sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>;

pub(crate) fn bind_identity<'q>(
    query: SqliteQuery<'q>,
    identity: &'q PrincipalIdentity,
) -> SqliteQuery<'q> {
    query
        .bind(identity.provider.as_str())
        .bind(identity.host.as_str())
        .bind(identity.external_user_id.as_str())
}

/// Bind a principal's values in `PRINCIPAL_COLUMNS` order for an insert /
/// upsert, with the identity columns dual-written
/// ([`principal_identity_columns`]).
pub(crate) fn bind_principal<'q>(query: SqliteQuery<'q>, p: &'q Principal) -> SqliteQuery<'q> {
    let (identity, github_user_id) = principal_identity_columns(p);
    query
        .bind(&p.id.0)
        .bind(github_user_id)
        .bind(&p.login)
        .bind(&p.display_name)
        .bind(&p.avatar_url)
        .bind(i64::from(p.is_primary))
        .bind(&p.created_at)
        .bind(&p.updated_at)
        .bind(identity.as_ref().map(|i| i.provider.clone()))
        .bind(identity.as_ref().map(|i| i.host.clone()))
        .bind(identity.map(|i| i.external_user_id))
}

/// The identity triple stored in three nullable columns; `Some` only when
/// the provider column is set (the partial unique index's predicate).
fn map_identity_columns(
    r: &SqliteRow,
    provider: &str,
    host: &str,
    external_user_id: &str,
) -> Option<PrincipalIdentity> {
    Some(PrincipalIdentity {
        provider: r.get::<Option<String>, _>(provider)?,
        host: r.get::<Option<String>, _>(host).unwrap_or_default(),
        external_user_id: r
            .get::<Option<String>, _>(external_user_id)
            .unwrap_or_default(),
    })
}

pub(crate) fn map_principal_row(r: &SqliteRow) -> Principal {
    Principal {
        id: PrincipalId(r.get("id")),
        identity: map_identity_columns(r, "identity_provider", "instance_host", "external_user_id"),
        github_user_id: r.get("github_user_id"),
        login: r.get("login"),
        display_name: r.get("display_name"),
        avatar_url: r.get("avatar_url"),
        is_primary: r.get::<i64, _>("is_primary") != 0,
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
    }
}

/// Map a membership write failure: a UNIQUE violation is the one-owner index
/// (`workspace_member_owner_uq`, migration `0126`) — the `(workspace_id,
/// principal_id)` primary key is handled by `ON CONFLICT` / the `UPDATE`
/// shape and never reaches here — and surfaces as a client-facing
/// `InvalidInput`; anything else is `Internal`.
pub(crate) fn map_owner_violation(
    e: &sqlx::Error,
    workspace_id: &WorkspaceId,
    what: &str,
) -> Error {
    if e.as_database_error()
        .is_some_and(sqlx::error::DatabaseError::is_unique_violation)
    {
        Error::InvalidInput(format!(
            "workspace {workspace_id} already has an owner; exactly one owner per workspace"
        ))
    } else {
        Error::Internal(format!("{what} failed: {e}"))
    }
}

fn map_member_row(r: &SqliteRow) -> Result<WorkspaceMember> {
    Ok(WorkspaceMember {
        workspace_id: WorkspaceId(r.get("workspace_id")),
        principal_id: PrincipalId(r.get("principal_id")),
        role: enum_from_db::<WorkspaceRole>(r.get::<String, _>("role").as_str())?,
        added_at: r.get("added_at"),
    })
}

fn map_credential_row(r: &SqliteRow) -> PrincipalCredential {
    PrincipalCredential {
        token_hash: r.get("token_hash"),
        principal_id: PrincipalId(r.get("principal_id")),
        created_at: r.get("created_at"),
        last_used_at: r.get("last_used_at"),
        revoked_at: r.get("revoked_at"),
    }
}
