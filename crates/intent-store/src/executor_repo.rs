//! Daemon-to-daemon remote agents persistence (migration 0177).
//!
//! Machine side: the executor credentials this daemon minted for backends
//! (`executor_credential`, token stored only as a SHA-256 hash) and one link
//! binding per credential (`executor_binding`). Backend side: the machines
//! exposed to this daemon (`exposed_machine`); their tokens live in the
//! secret store, never here.
//!
//! This is not a wire authorization boundary: callers enforce the owner-only
//! method rules and the `/node/*` admission order.
use crate::Store;
use intent_core::{
    machines::{ExecutorCredential, ExposedMachine, RemoteMachineState},
    node_link::{BindDecision, LeaseBinding, MachineCapabilities},
    nodes::NodeCounter,
    now_iso,
    placement::AgentPlatform,
    Error, ExecutorCredentialId, Result,
};
use sqlx::{sqlite::SqliteRow, Row};

const CREDENTIAL_COLUMNS: &str =
    "id, backend_id, backend_name, backend_fingerprint, created_at, last_used_at, revoked_at";
const MACHINE_COLUMNS: &str = "id, name, hosts_json, port, tc_address, fingerprint, \
     credential_id, platform_json, capabilities_json, observed_at, state, added_at, \
     last_connected_at, node_protocol, cloud_json";

fn db(error: impl std::fmt::Display) -> Error {
    Error::Internal(format!("remote machine persistence: {error}"))
}
fn invalid(message: &str) -> Error {
    Error::InvalidParams(message.into())
}
/// Whether an exposed machine can be dialed at all: a direct host, or a
/// tailcat address (all a loopback-only listener advertises).
pub(crate) fn has_route(hosts: &[String], tc_address: Option<&str>) -> bool {
    !hosts.is_empty() || tc_address.is_some_and(|address| !address.is_empty())
}

fn encode(value: &impl serde::Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(db)
}

/// What [`Store::revoke_executor_credential`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutorRevocation {
    /// The credential was active and is now revoked.
    Revoked,
    /// The credential was already revoked; nothing changed.
    AlreadyRevoked,
    /// No credential has this id.
    NotFound,
}

fn credential_row(row: &SqliteRow) -> ExecutorCredential {
    ExecutorCredential {
        id: ExecutorCredentialId::from(row.get::<String, _>("id")),
        backend_id: row.get("backend_id"),
        backend_name: row.get("backend_name"),
        backend_fingerprint: row.get("backend_fingerprint"),
        created_at: row.get("created_at"),
        last_used_at: row.get("last_used_at"),
        revoked_at: row.get("revoked_at"),
    }
}

fn machine_row(row: &SqliteRow) -> Result<ExposedMachine> {
    let hosts: Vec<String> = serde_json::from_str(row.get("hosts_json")).map_err(db)?;
    let platform: Option<AgentPlatform> = row
        .get::<Option<String>, _>("platform_json")
        .map(|json| serde_json::from_str(&json))
        .transpose()
        .map_err(db)?;
    let capabilities: Option<MachineCapabilities> = row
        .get::<Option<String>, _>("capabilities_json")
        .map(|json| serde_json::from_str(&json))
        .transpose()
        .map_err(db)?;
    let state = RemoteMachineState::parse(row.get("state"))
        .ok_or_else(|| db("unknown exposed machine state"))?;
    let port = u16::try_from(row.get::<i64, _>("port")).map_err(db)?;
    Ok(ExposedMachine {
        id: row.get("id"),
        name: row.get("name"),
        hosts,
        port,
        tc_address: row.get("tc_address"),
        fingerprint: row.get("fingerprint"),
        credential_id: ExecutorCredentialId::from(row.get::<String, _>("credential_id")),
        platform,
        capabilities,
        observed_at: row.get("observed_at"),
        state,
        added_at: row.get("added_at"),
        last_connected_at: row.get("last_connected_at"),
        node_protocol: row
            .get::<Option<i64>, _>("node_protocol")
            .map(u32::try_from)
            .transpose()
            .map_err(db)?,
        cloud: row
            .get::<Option<String>, _>("cloud_json")
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .map_err(db)?,
    })
}

pub(crate) fn resting(state: RemoteMachineState) -> Result<()> {
    if state == RemoteMachineState::Connected {
        return Err(invalid("a connected state is live and never persisted"));
    }
    Ok(())
}

/// Internal state key of [`Store::daemon_id`]; never a public setting.
const DAEMON_ID_KEY: &str = "executor.daemonId";

impl Store {
    /// This daemon's stable id for daemon-to-daemon remote agents: the
    /// machine's `daemonId` in `executor.mint` (the `nodeId` a backend binds
    /// to). Minted on first use and kept in the `settings` state table, so
    /// it survives restarts; concurrent first reads agree.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure or a corrupt stored value.
    pub async fn daemon_id(&self) -> Result<String> {
        dispatch!(self, backend => backend.daemon_id().await)
    }
}

impl crate::SqliteStore {
    pub async fn daemon_id(&self) -> Result<String> {
        let candidate = serde_json::Value::String(uuid::Uuid::new_v4().to_string()).to_string();
        sqlx::query("INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING")
            .bind(DAEMON_ID_KEY)
            .bind(&candidate)
            .execute(self.write_pool())
            .await
            .map_err(db)?;
        let raw: String = sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
            .bind(DAEMON_ID_KEY)
            .fetch_one(self.write_pool())
            .await
            .map_err(db)?;
        match serde_json::from_str::<serde_json::Value>(&raw) {
            Ok(serde_json::Value::String(id)) if !id.is_empty() => Ok(id),
            _ => Err(db("corrupt daemon id")),
        }
    }
}

impl Store {
    /// Record a newly minted executor credential, keyed by `token_hash`
    /// (hex SHA-256 of the token, never the token itself). Minting again for
    /// the same backend adds another credential.
    ///
    /// # Errors
    ///
    /// `InvalidParams` for an empty id, hash, backend id or name, or a
    /// credential that is already revoked; `Internal` on database failure
    /// (including a duplicate id or hash).
    pub async fn insert_executor_credential(
        &self,
        credential: &ExecutorCredential,
        token_hash: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.insert_executor_credential(credential, token_hash).await)
    }

    /// Resolve an **active** credential by token hash and bump its
    /// `last_used_at` in one statement, so a concurrent revoke can never
    /// still admit it. `None` for an unknown or revoked hash.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn resolve_active_executor_credential(
        &self,
        token_hash: &str,
    ) -> Result<Option<ExecutorCredential>> {
        dispatch!(self, backend => backend.resolve_active_executor_credential(token_hash).await)
    }

    /// One credential by id, revoked or not.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn get_executor_credential(
        &self,
        id: &ExecutorCredentialId,
    ) -> Result<Option<ExecutorCredential>> {
        dispatch!(self, backend => backend.get_executor_credential(id).await)
    }

    /// The unrevoked credentials, oldest first (`executor.list`).
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn list_active_executor_credentials(&self) -> Result<Vec<ExecutorCredential>> {
        dispatch!(self, backend => backend.list_active_executor_credentials().await)
    }

    /// Revoke a credential. Idempotent; its binding stays so the revoked
    /// backend can never bind again with an older generation.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn revoke_executor_credential(
        &self,
        id: &ExecutorCredentialId,
    ) -> Result<ExecutorRevocation> {
        dispatch!(self, backend => backend.revoke_executor_credential(id).await)
    }

    /// The current link binding of a credential, `None` before its first
    /// accepted bind.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure or a corrupt row.
    pub async fn executor_binding(
        &self,
        credential_id: &ExecutorCredentialId,
    ) -> Result<Option<LeaseBinding>> {
        dispatch!(self, backend => backend.executor_binding(credential_id).await)
    }

    /// Decide a bind offer on the machine `node_id` for one credential and,
    /// when accepted, durably replace that credential's binding before
    /// returning. The offer's `headId` must be the backend the credential was
    /// minted for ([`BindDecision::OtherHead`] otherwise), then the
    /// single-node rule applies per credential: only a strictly higher
    /// generation replaces the current binding.
    ///
    /// # Errors
    ///
    /// `NotFound` when the credential is unknown or revoked (the caller
    /// refuses the link as unauthenticated); `Internal` on database failure.
    pub async fn bind_executor(
        &self,
        credential_id: &ExecutorCredentialId,
        node_id: &str,
        offered: &LeaseBinding,
    ) -> Result<BindDecision> {
        dispatch!(self, backend => backend.bind_executor(credential_id, node_id, offered).await)
    }

    /// Save an exposed machine after a successful probe, replacing any row
    /// with the same id. Returns the replaced row's credential when it
    /// differs from the new one, for the caller to revoke on the machine.
    ///
    /// # Errors
    ///
    /// `InvalidParams` for an empty id, name, fingerprint or credential, no
    /// route (neither a host nor a tailcat address), port 0 or a `connected`
    /// state; `Internal` on database failure.
    pub async fn save_exposed_machine(
        &self,
        machine: &ExposedMachine,
    ) -> Result<Option<ExecutorCredentialId>> {
        dispatch!(self, backend => backend.save_exposed_machine(machine).await)
    }

    /// One exposed machine by id.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure or a corrupt row.
    pub async fn get_exposed_machine(&self, id: &str) -> Result<Option<ExposedMachine>> {
        dispatch!(self, backend => backend.get_exposed_machine(id).await)
    }

    /// Every machine the owner exposed, oldest first. Cloud machine rows
    /// are left out: see [`Self::list_cloud_machines`].
    ///
    /// # Errors
    ///
    /// `Internal` on database failure or a corrupt row.
    pub async fn list_exposed_machines(&self) -> Result<Vec<ExposedMachine>> {
        dispatch!(self, backend => backend.list_exposed_machines().await)
    }

    /// Every cloud machine row (a machine the backend started in a cloud
    /// sandbox), oldest first.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure or a corrupt row.
    pub async fn list_cloud_machines(&self) -> Result<Vec<ExposedMachine>> {
        dispatch!(self, backend => backend.list_cloud_machines().await)
    }

    /// Remove an exposed machine. Returns its credential for the caller to
    /// revoke on the machine; `None` for an unknown id (a no-op).
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn remove_exposed_machine(&self, id: &str) -> Result<Option<ExecutorCredentialId>> {
        dispatch!(self, backend => backend.remove_exposed_machine(id).await)
    }

    /// The first step of removing exposed machine `id` because it is now an
    /// orchestrator (nodes.md "An orchestrator leaves its backends"), before
    /// its token, leases and stop records go: each attached home on it
    /// becomes `detached` since `now`, and a move away from one of its homes
    /// gets `detached` since `now` as the state its rollback restores. A
    /// restart after it leaves no home attached to the machine.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn detach_orchestrator_homes(&self, id: &str, now: &str) -> Result<()> {
        dispatch!(self, backend => backend.detach_orchestrator_homes(id, now).await)
    }

    /// Remove exposed machine `id` because it is now an orchestrator, as
    /// [`Self::remove_exposed_machine`], detaching its homes again in the
    /// same transaction as [`Self::detach_orchestrator_homes`] does.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn remove_orchestrator_machine(
        &self,
        id: &str,
        now: &str,
    ) -> Result<Option<ExecutorCredentialId>> {
        dispatch!(self, backend => backend.remove_orchestrator_machine(id, now).await)
    }

    /// Replace a cloud machine row's sandbox state. Returns whether the row
    /// exists and is a cloud machine.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn update_cloud_machine(
        &self,
        id: &str,
        cloud: &intent_core::machines::CloudMachine,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.update_cloud_machine(id, cloud).await)
    }

    /// The saved settings of cloud machine provider `id` (a JSON document),
    /// `None` when it is not configured.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn get_cloud_machine_provider(&self, id: &str) -> Result<Option<String>> {
        dispatch!(self, backend => backend.get_cloud_machine_provider(id).await)
    }

    /// Every saved cloud machine provider entry as `(id, config_json)`, in
    /// the order they were first saved.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn list_cloud_machine_providers(&self) -> Result<Vec<(String, String)>> {
        dispatch!(self, backend => backend.list_cloud_machine_providers().await)
    }

    /// Rename cloud machine `id`. Returns whether it exists.
    ///
    /// # Errors
    ///
    /// `InvalidParams` for an empty name; `Internal` on database failure.
    pub async fn rename_cloud_machine(&self, id: &str, name: &str) -> Result<bool> {
        dispatch!(self, backend => backend.rename_cloud_machine(id, name).await)
    }

    /// The agents placed on E2B (`remotePlacement.placement.target` is
    /// `"e2b"`) as `(workspace id, agent id)`, deleted ones included.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn list_cloud_placed_agents(
        &self,
    ) -> Result<Vec<(intent_core::WorkspaceId, intent_core::AgentId)>> {
        dispatch!(self, backend => backend.list_cloud_placed_agents().await)
    }

    /// Save the settings of cloud machine provider `id`.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn save_cloud_machine_provider(&self, id: &str, config_json: &str) -> Result<()> {
        dispatch!(self, backend => backend.save_cloud_machine_provider(id, config_json).await)
    }

    /// Forget cloud machine provider `id`. Returns whether it was saved.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn delete_cloud_machine_provider(&self, id: &str) -> Result<bool> {
        dispatch!(self, backend => backend.delete_cloud_machine_provider(id).await)
    }

    /// Persist a machine's resting state. Returns whether the machine exists.
    ///
    /// # Errors
    ///
    /// `InvalidParams` for `connected`; `Internal` on database failure.
    pub async fn set_exposed_machine_state(
        &self,
        id: &str,
        state: RemoteMachineState,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_exposed_machine_state(id, state).await)
    }

    /// After an accepted bind: replace the stored routes with the ones the
    /// machine reported, and stamp `last_connected_at`. The state is not
    /// touched; `connected` is a live overlay. Returns whether the machine
    /// exists.
    ///
    /// # Errors
    ///
    /// `InvalidParams` for no route (neither a host nor a tailcat address);
    /// `Internal` on database failure.
    pub async fn record_exposed_machine_connection(
        &self,
        id: &str,
        hosts: &[String],
        tc_address: Option<&str>,
        connected_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.record_exposed_machine_connection(id, hosts, tc_address, connected_at).await)
    }

    /// Record the node-link protocol a bind negotiated with the machine; it
    /// is kept while the machine is disconnected. Returns whether the
    /// machine exists.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn record_exposed_machine_protocol(&self, id: &str, protocol: u32) -> Result<bool> {
        dispatch!(self, backend => backend.record_exposed_machine_protocol(id, protocol).await)
    }

    /// Cache a machine's capabilities report, its platform and `observedAt`,
    /// so a disconnected machine still shows what it had. Returns whether the
    /// machine exists.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn record_exposed_machine_capabilities(
        &self,
        id: &str,
        capabilities: &MachineCapabilities,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.record_exposed_machine_capabilities(id, capabilities).await)
    }

    /// [`Self::record_exposed_machine_capabilities`] only while the stored
    /// report is still the one observed at `observed_at`, so a report
    /// recorded meanwhile is kept. Returns whether it was written.
    ///
    /// # Errors
    ///
    /// `Internal` on database failure.
    pub async fn record_exposed_machine_capabilities_if_observed(
        &self,
        id: &str,
        capabilities: &MachineCapabilities,
        observed_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.record_exposed_machine_capabilities_if_observed(id, capabilities, observed_at).await)
    }
}

impl crate::SqliteStore {
    pub async fn insert_executor_credential(
        &self,
        credential: &ExecutorCredential,
        token_hash: &str,
    ) -> Result<()> {
        if credential.id.as_str().is_empty()
            || token_hash.is_empty()
            || credential.backend_id.is_empty()
            || credential.backend_name.is_empty()
            || credential.revoked_at.is_some()
        {
            return Err(invalid("invalid executor credential"));
        }
        sqlx::query(
            "INSERT INTO executor_credential (id, token_hash, backend_id, backend_name, \
             backend_fingerprint, created_at, last_used_at, revoked_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, NULL)",
        )
        .bind(credential.id.as_str())
        .bind(token_hash)
        .bind(&credential.backend_id)
        .bind(&credential.backend_name)
        .bind(&credential.backend_fingerprint)
        .bind(&credential.created_at)
        .bind(&credential.last_used_at)
        .execute(self.write_pool())
        .await
        .map_err(db)?;
        Ok(())
    }

    pub async fn resolve_active_executor_credential(
        &self,
        token_hash: &str,
    ) -> Result<Option<ExecutorCredential>> {
        let sql = format!(
            "UPDATE executor_credential SET last_used_at = ? \
             WHERE token_hash = ? AND revoked_at IS NULL RETURNING {CREDENTIAL_COLUMNS}"
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(now_iso())
            .bind(token_hash)
            .fetch_optional(self.write_pool())
            .await
            .map_err(db)?;
        Ok(row.as_ref().map(credential_row))
    }

    pub async fn get_executor_credential(
        &self,
        id: &ExecutorCredentialId,
    ) -> Result<Option<ExecutorCredential>> {
        let sql = format!("SELECT {CREDENTIAL_COLUMNS} FROM executor_credential WHERE id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(id.as_str())
            .fetch_optional(self.read_pool())
            .await
            .map_err(db)?;
        Ok(row.as_ref().map(credential_row))
    }

    pub async fn list_active_executor_credentials(&self) -> Result<Vec<ExecutorCredential>> {
        let sql = format!(
            "SELECT {CREDENTIAL_COLUMNS} FROM executor_credential WHERE revoked_at IS NULL \
             ORDER BY created_at, id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(db)?;
        Ok(rows.iter().map(credential_row).collect())
    }

    pub async fn revoke_executor_credential(
        &self,
        id: &ExecutorCredentialId,
    ) -> Result<ExecutorRevocation> {
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db)?;
        let revoked: Option<Option<String>> =
            sqlx::query_scalar("SELECT revoked_at FROM executor_credential WHERE id = ?")
                .bind(id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
        let outcome = match revoked {
            None => ExecutorRevocation::NotFound,
            Some(Some(_)) => ExecutorRevocation::AlreadyRevoked,
            Some(None) => {
                sqlx::query("UPDATE executor_credential SET revoked_at = ? WHERE id = ?")
                    .bind(now_iso())
                    .bind(id.as_str())
                    .execute(&mut *tx)
                    .await
                    .map_err(db)?;
                ExecutorRevocation::Revoked
            }
        };
        tx.commit().await.map_err(db)?;
        Ok(outcome)
    }

    pub async fn executor_binding(
        &self,
        credential_id: &ExecutorCredentialId,
    ) -> Result<Option<LeaseBinding>> {
        let row = sqlx::query(
            "SELECT head_id, node_id, lease_id, generation FROM executor_binding \
             WHERE credential_id = ?",
        )
        .bind(credential_id.as_str())
        .fetch_optional(self.read_pool())
        .await
        .map_err(db)?;
        row.map(|row| {
            Ok(LeaseBinding {
                head_id: row.get("head_id"),
                node_id: row.get("node_id"),
                lease_id: row.get("lease_id"),
                generation: NodeCounter(row.get::<String, _>("generation").parse().map_err(db)?),
            })
        })
        .transpose()
    }

    pub async fn bind_executor(
        &self,
        credential_id: &ExecutorCredentialId,
        node_id: &str,
        offered: &LeaseBinding,
    ) -> Result<BindDecision> {
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db)?;
        let backend_id: Option<String> = sqlx::query_scalar(
            "SELECT backend_id FROM executor_credential WHERE id = ? AND revoked_at IS NULL",
        )
        .bind(credential_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        let backend_id = backend_id.ok_or_else(|| Error::NotFound("executor credential".into()))?;
        if offered.node_id == node_id && offered.head_id != backend_id {
            return Ok(BindDecision::OtherHead);
        }
        let current = sqlx::query(
            "SELECT head_id, node_id, lease_id, generation FROM executor_binding \
             WHERE credential_id = ?",
        )
        .bind(credential_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?
        .map(|row| {
            Ok::<_, Error>(LeaseBinding {
                head_id: row.get("head_id"),
                node_id: row.get("node_id"),
                lease_id: row.get("lease_id"),
                generation: NodeCounter(row.get::<String, _>("generation").parse().map_err(db)?),
            })
        })
        .transpose()?;
        let decision = LeaseBinding::decide(node_id, current.as_ref(), offered);
        if decision == BindDecision::Accept {
            sqlx::query(
                "INSERT INTO executor_binding (credential_id, head_id, node_id, lease_id, \
                 generation, bound_at) VALUES (?, ?, ?, ?, ?, ?) \
                 ON CONFLICT(credential_id) DO UPDATE SET head_id = excluded.head_id, \
                 node_id = excluded.node_id, lease_id = excluded.lease_id, \
                 generation = excluded.generation, bound_at = excluded.bound_at",
            )
            .bind(credential_id.as_str())
            .bind(&offered.head_id)
            .bind(&offered.node_id)
            .bind(&offered.lease_id)
            .bind(offered.generation.0.to_string())
            .bind(now_iso())
            .execute(&mut *tx)
            .await
            .map_err(db)?;
            tx.commit().await.map_err(db)?;
        }
        Ok(decision)
    }

    pub async fn save_exposed_machine(
        &self,
        machine: &ExposedMachine,
    ) -> Result<Option<ExecutorCredentialId>> {
        if machine.id.is_empty()
            || machine.name.is_empty()
            || machine.fingerprint.is_empty()
            || machine.credential_id.as_str().is_empty()
            || !has_route(&machine.hosts, machine.tc_address.as_deref())
            || machine.port == 0
        {
            return Err(invalid("invalid exposed machine"));
        }
        resting(machine.state)?;
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db)?;
        let previous: Option<String> =
            sqlx::query_scalar("SELECT credential_id FROM exposed_machine WHERE id = ?")
                .bind(&machine.id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
        sqlx::query(
            "INSERT OR REPLACE INTO exposed_machine (id, name, hosts_json, port, tc_address, \
             fingerprint, credential_id, platform_json, capabilities_json, observed_at, state, \
             added_at, last_connected_at, node_protocol, cloud_json) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&machine.id)
        .bind(&machine.name)
        .bind(encode(&machine.hosts)?)
        .bind(i64::from(machine.port))
        .bind(&machine.tc_address)
        .bind(&machine.fingerprint)
        .bind(machine.credential_id.as_str())
        .bind(machine.platform.as_ref().map(encode).transpose()?)
        .bind(machine.capabilities.as_ref().map(encode).transpose()?)
        .bind(&machine.observed_at)
        .bind(machine.state.db_str())
        .bind(&machine.added_at)
        .bind(&machine.last_connected_at)
        .bind(machine.node_protocol.map(i64::from))
        .bind(machine.cloud.as_ref().map(encode).transpose()?)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(previous
            .filter(|previous| previous != machine.credential_id.as_str())
            .map(ExecutorCredentialId::from))
    }

    pub async fn get_exposed_machine(&self, id: &str) -> Result<Option<ExposedMachine>> {
        let sql = format!("SELECT {MACHINE_COLUMNS} FROM exposed_machine WHERE id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(id)
            .fetch_optional(self.read_pool())
            .await
            .map_err(db)?;
        row.as_ref().map(machine_row).transpose()
    }

    pub async fn list_exposed_machines(&self) -> Result<Vec<ExposedMachine>> {
        let sql = format!(
            "SELECT {MACHINE_COLUMNS} FROM exposed_machine WHERE cloud_json IS NULL \
             ORDER BY added_at, id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(db)?;
        rows.iter().map(machine_row).collect()
    }

    pub async fn list_cloud_machines(&self) -> Result<Vec<ExposedMachine>> {
        let sql = format!(
            "SELECT {MACHINE_COLUMNS} FROM exposed_machine WHERE cloud_json IS NOT NULL \
             ORDER BY added_at, id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(db)?;
        rows.iter().map(machine_row).collect()
    }

    pub async fn remove_exposed_machine(&self, id: &str) -> Result<Option<ExecutorCredentialId>> {
        let credential: Option<String> =
            sqlx::query_scalar("DELETE FROM exposed_machine WHERE id = ? RETURNING credential_id")
                .bind(id)
                .fetch_optional(self.write_pool())
                .await
                .map_err(db)?;
        Ok(credential.map(ExecutorCredentialId::from))
    }

    pub async fn detach_orchestrator_homes(&self, id: &str, now: &str) -> Result<()> {
        let mut tx = self.write_pool().begin().await.map_err(db)?;
        detach_machine_homes(&mut tx, id, now).await?;
        tx.commit().await.map_err(db)?;
        Ok(())
    }

    pub async fn remove_orchestrator_machine(
        &self,
        id: &str,
        now: &str,
    ) -> Result<Option<ExecutorCredentialId>> {
        let mut tx = self.write_pool().begin().await.map_err(db)?;
        let credential: Option<String> =
            sqlx::query_scalar("DELETE FROM exposed_machine WHERE id = ? RETURNING credential_id")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
        if credential.is_some() {
            detach_machine_homes(&mut tx, id, now).await?;
        }
        tx.commit().await.map_err(db)?;
        Ok(credential.map(ExecutorCredentialId::from))
    }

    pub async fn update_cloud_machine(
        &self,
        id: &str,
        cloud: &intent_core::machines::CloudMachine,
    ) -> Result<bool> {
        let done = sqlx::query(
            "UPDATE exposed_machine SET cloud_json = ? WHERE id = ? AND cloud_json IS NOT NULL",
        )
        .bind(encode(cloud)?)
        .bind(id)
        .execute(self.write_pool())
        .await
        .map_err(db)?;
        Ok(done.rows_affected() > 0)
    }

    pub async fn get_cloud_machine_provider(&self, id: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT config_json FROM cloud_machine_provider WHERE id = ?")
            .bind(id)
            .fetch_optional(self.read_pool())
            .await
            .map_err(db)
    }

    pub async fn list_cloud_machine_providers(&self) -> Result<Vec<(String, String)>> {
        sqlx::query_as("SELECT id, config_json FROM cloud_machine_provider ORDER BY rowid")
            .fetch_all(self.read_pool())
            .await
            .map_err(db)
    }

    pub async fn rename_cloud_machine(&self, id: &str, name: &str) -> Result<bool> {
        if name.is_empty() {
            return Err(invalid("invalid exposed machine"));
        }
        let done = sqlx::query(
            "UPDATE exposed_machine SET name = ? WHERE id = ? AND cloud_json IS NOT NULL",
        )
        .bind(name)
        .bind(id)
        .execute(self.write_pool())
        .await
        .map_err(db)?;
        Ok(done.rows_affected() > 0)
    }

    pub async fn list_cloud_placed_agents(
        &self,
    ) -> Result<Vec<(intent_core::WorkspaceId, intent_core::AgentId)>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT workspace_id, id FROM agent_session \
             WHERE json_extract(metadata, '$.remotePlacement.placement.target') = 'e2b'",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(db)?;
        Ok(rows
            .into_iter()
            .map(|(workspace, agent)| {
                (
                    intent_core::WorkspaceId::from(workspace),
                    intent_core::AgentId::from(agent),
                )
            })
            .collect())
    }

    pub async fn save_cloud_machine_provider(&self, id: &str, config_json: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO cloud_machine_provider (id, config_json, updated_at) VALUES (?, ?, ?) \
             ON CONFLICT(id) DO UPDATE SET config_json = excluded.config_json, \
             updated_at = excluded.updated_at",
        )
        .bind(id)
        .bind(config_json)
        .bind(now_iso())
        .execute(self.write_pool())
        .await
        .map_err(db)?;
        Ok(())
    }

    pub async fn delete_cloud_machine_provider(&self, id: &str) -> Result<bool> {
        let done = sqlx::query("DELETE FROM cloud_machine_provider WHERE id = ?")
            .bind(id)
            .execute(self.write_pool())
            .await
            .map_err(db)?;
        Ok(done.rows_affected() > 0)
    }

    pub async fn set_exposed_machine_state(
        &self,
        id: &str,
        state: RemoteMachineState,
    ) -> Result<bool> {
        resting(state)?;
        let done = sqlx::query("UPDATE exposed_machine SET state = ? WHERE id = ?")
            .bind(state.db_str())
            .bind(id)
            .execute(self.write_pool())
            .await
            .map_err(db)?;
        Ok(done.rows_affected() > 0)
    }

    pub async fn record_exposed_machine_connection(
        &self,
        id: &str,
        hosts: &[String],
        tc_address: Option<&str>,
        connected_at: &str,
    ) -> Result<bool> {
        if !has_route(hosts, tc_address) {
            return Err(invalid(
                "an exposed machine needs a host or a tailcat address",
            ));
        }
        let done = sqlx::query(
            "UPDATE exposed_machine SET hosts_json = ?, tc_address = ?, last_connected_at = ? \
             WHERE id = ?",
        )
        .bind(encode(&hosts)?)
        .bind(tc_address)
        .bind(connected_at)
        .bind(id)
        .execute(self.write_pool())
        .await
        .map_err(db)?;
        Ok(done.rows_affected() > 0)
    }

    pub async fn record_exposed_machine_protocol(&self, id: &str, protocol: u32) -> Result<bool> {
        let done = sqlx::query("UPDATE exposed_machine SET node_protocol = ? WHERE id = ?")
            .bind(i64::from(protocol))
            .bind(id)
            .execute(self.write_pool())
            .await
            .map_err(db)?;
        Ok(done.rows_affected() > 0)
    }

    pub async fn record_exposed_machine_capabilities(
        &self,
        id: &str,
        capabilities: &MachineCapabilities,
    ) -> Result<bool> {
        let done = sqlx::query(
            "UPDATE exposed_machine SET capabilities_json = ?, platform_json = ?, \
             observed_at = ? WHERE id = ?",
        )
        .bind(encode(capabilities)?)
        .bind(encode(&capabilities.platform)?)
        .bind(&capabilities.observed_at)
        .bind(id)
        .execute(self.write_pool())
        .await
        .map_err(db)?;
        Ok(done.rows_affected() > 0)
    }

    pub async fn record_exposed_machine_capabilities_if_observed(
        &self,
        id: &str,
        capabilities: &MachineCapabilities,
        observed_at: &str,
    ) -> Result<bool> {
        let done = sqlx::query(
            "UPDATE exposed_machine SET capabilities_json = ?, platform_json = ?, \
             observed_at = ? WHERE id = ? AND observed_at = ?",
        )
        .bind(encode(capabilities)?)
        .bind(encode(&capabilities.platform)?)
        .bind(&capabilities.observed_at)
        .bind(id)
        .bind(observed_at)
        .execute(self.write_pool())
        .await
        .map_err(db)?;
        Ok(done.rows_affected() > 0)
    }
}

#[cfg(test)]
mod tests;

/// Each attached home on machine `id` becomes `detached` since `now`, and a
/// move away from one of its homes gets `detached` since `now` as the state
/// its rollback restores (nodes.md "An orchestrator leaves its backends").
async fn detach_machine_homes(
    conn: &mut sqlx::SqliteConnection,
    id: &str,
    now: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE workspace_home SET state = 'detached', since = ? \
         WHERE node_id = ? AND cloud_machine_id IS NULL AND state = 'attached'",
    )
    .bind(now)
    .bind(id)
    .execute(&mut *conn)
    .await
    .map_err(db)?;
    sqlx::query(
        "UPDATE home_move SET from_state = 'detached', from_since = ? \
         WHERE from_state = 'attached' AND EXISTS (SELECT 1 FROM workspace_home h \
         WHERE h.workspace_id = home_move.workspace_id \
         AND h.home_id = home_move.from_home_id AND h.node_id = ? \
         AND h.cloud_machine_id IS NULL)",
    )
    .bind(now)
    .bind(id)
    .execute(&mut *conn)
    .await
    .map_err(db)?;
    Ok(())
}
