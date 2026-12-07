//! Owner-only saved hosts registry (`savedHosts.*`, monorepo
//! `docs/protocol/methods/nodes.md` → "Machine transfer").
//!
//! Persists host metadata in the store's `settings` table under
//! [`SAVED_HOSTS_STATE_KEY`] and each host's bearer token exclusively in the
//! secret store under `savedHosts.<id>.token` (never in `SQLite` rows, events,
//! or logs). Every method requires the machine owner.

use std::collections::HashSet;

use intent_core::{now_iso, Error, Result, WorkspaceId};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::Services;

/// Settings key holding the JSON array of [`SavedHostRecord`] (never tokens).
const SAVED_HOSTS_STATE_KEY: &str = "savedHosts.records";
const MAX_SAVED_HOSTS: usize = 256;
const MAX_LABEL_BYTES: usize = 128;
const MAX_HOST_BYTES: usize = 256;
const MAX_HOSTS_LEN: usize = 32;
const MAX_TOKEN_BYTES: usize = 4096;

/// Serializes read-modify-write cycles on `savedHosts.records`.
static SAVED_HOSTS_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Secret-store account name for a saved host's bearer token.
#[must_use]
pub fn saved_host_token_account(id: &str) -> String {
    format!("savedHosts.{id}.token")
}

/// Canonical hex-only uppercase fingerprint for equality checks.
fn normalized_fp_hex(fp: &str) -> Option<String> {
    let hex: String = fp
        .chars()
        .filter(char::is_ascii_hexdigit)
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if hex.is_empty() {
        None
    } else {
        Some(hex)
    }
}

/// Stable deduplication identity matching `docs/protocol/backend-keychain.md`.
pub(crate) fn saved_host_identity(
    fingerprint: &str,
    host: &str,
    port: u16,
    tc_address: Option<&str>,
) -> String {
    if let Some(fp) = normalized_fp_hex(fingerprint) {
        return format!("fp:{fp}");
    }
    let host_key = host.trim().to_ascii_lowercase();
    if !host_key.is_empty() {
        return format!("addr:{host_key}:{port}");
    }
    format!("tc:{}", tc_address.unwrap_or("").trim())
}

/// One persisted saved host (metadata only; token stays in the secret store).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavedHostRecord {
    pub id: String,
    pub label: String,
    pub host: String,
    #[serde(default)]
    pub hosts: Vec<String>,
    pub port: u16,
    #[serde(default)]
    pub fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tc_address: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    #[serde(default = "default_true")]
    pub detect_hosts: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detected_device_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_mode: Option<String>,
    #[serde(default)]
    pub updated_at: i64,
}

fn default_true() -> bool {
    true
}

impl SavedHostRecord {
    fn identity(&self) -> String {
        saved_host_identity(
            &self.fingerprint,
            &self.host,
            self.port,
            self.tc_address.as_deref(),
        )
    }
}

/// Incoming host payload for `savedHosts.upsert`.
struct ParsedHostInput {
    id: Option<String>,
    label: String,
    host: String,
    hosts: Vec<String>,
    port: u16,
    fingerprint: String,
    tc_address: Option<String>,
    hostname: Option<String>,
    detect_hosts: bool,
    accent: Option<String>,
    device_icon: Option<String>,
    detected_device_kind: Option<String>,
    daemon_mode: Option<String>,
    updated_at: i64,
    token: Option<String>,
}

fn now_epoch_ms() -> i64 {
    let dur = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
}

fn optional_str(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    max: usize,
) -> Result<Option<String>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else if trimmed.len() > max || trimmed.chars().any(char::is_control) {
                Err(Error::InvalidParams(format!(
                    "{key} must be at most {max} bytes with no control characters"
                )))
            } else {
                Ok(Some(trimmed.to_owned()))
            }
        }
        Some(_) => Err(Error::InvalidParams(format!("{key} must be a string"))),
    }
}

fn parse_host_input(raw: &Value) -> Result<ParsedHostInput> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::InvalidParams("each host entry must be an object".into()))?;
    let id = optional_str(obj, "id", MAX_LABEL_BYTES)?;
    let label = optional_str(obj, "label", MAX_LABEL_BYTES)?
        .ok_or_else(|| Error::InvalidParams("host label is required".into()))?;
    let host = optional_str(obj, "host", MAX_HOST_BYTES)?.unwrap_or_default();
    let tc_address = optional_str(obj, "tcAddress", MAX_HOST_BYTES)?;
    if host.is_empty() && tc_address.is_none() {
        return Err(Error::InvalidParams(
            "host entry requires a non-empty host or tcAddress".into(),
        ));
    }
    let port_u64 = obj
        .get("port")
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::InvalidParams("port must be an integer 1..=65535".into()))?;
    let port = u16::try_from(port_u64)
        .ok()
        .filter(|p| *p > 0)
        .ok_or_else(|| Error::InvalidParams("port must be an integer 1..=65535".into()))?;
    let fingerprint = optional_str(obj, "fingerprint", MAX_HOST_BYTES)?.unwrap_or_default();
    let hosts = match obj.get("hosts") {
        None | Some(Value::Null) => {
            if host.is_empty() {
                Vec::new()
            } else {
                vec![host.clone()]
            }
        }
        Some(Value::Array(items)) => {
            if items.len() > MAX_HOSTS_LEN {
                return Err(Error::InvalidParams(format!(
                    "hosts may contain at most {MAX_HOSTS_LEN} entries"
                )));
            }
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let s = item
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && s.len() <= MAX_HOST_BYTES)
                    .ok_or_else(|| {
                        Error::InvalidParams(
                            "each entry in hosts must be a non-empty string".into(),
                        )
                    })?;
                if !out
                    .iter()
                    .any(|existing: &String| existing.eq_ignore_ascii_case(s))
                {
                    out.push(s.to_owned());
                }
            }
            out
        }
        Some(_) => {
            return Err(Error::InvalidParams(
                "hosts must be an array of strings".into(),
            ))
        }
    };
    let hostname = optional_str(obj, "hostname", MAX_HOST_BYTES)?;
    let detect_hosts = match obj.get("detectHosts") {
        None | Some(Value::Null) => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(Error::InvalidParams("detectHosts must be a boolean".into())),
    };
    let accent = optional_str(obj, "accent", MAX_LABEL_BYTES)?;
    let device_icon = optional_str(obj, "deviceIcon", MAX_LABEL_BYTES)?;
    let detected_device_kind = optional_str(obj, "detectedDeviceKind", MAX_LABEL_BYTES)?;
    let daemon_mode = match optional_str(obj, "daemonMode", MAX_LABEL_BYTES)? {
        None => None,
        Some(mode) if matches!(mode.as_str(), "regular" | "node" | "orchestrator") => Some(mode),
        Some(_) => {
            return Err(Error::InvalidParams(
                "daemonMode must be \"regular\", \"node\", or \"orchestrator\"".into(),
            ));
        }
    };
    let updated_at = match obj.get("updatedAt") {
        None | Some(Value::Null) => now_epoch_ms(),
        Some(Value::Number(n)) => n.as_i64().unwrap_or_else(now_epoch_ms),
        Some(_) => return Err(Error::InvalidParams("updatedAt must be a number".into())),
    };
    let token = match obj.get("token") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => {
            if s.is_empty() {
                None
            } else if s.len() > MAX_TOKEN_BYTES {
                return Err(Error::InvalidParams(format!(
                    "token must be at most {MAX_TOKEN_BYTES} bytes"
                )));
            } else {
                Some(s.clone())
            }
        }
        Some(_) => return Err(Error::InvalidParams("token must be a string".into())),
    };
    Ok(ParsedHostInput {
        id,
        label,
        host,
        hosts,
        port,
        fingerprint,
        tc_address,
        hostname,
        detect_hosts,
        accent,
        device_icon,
        detected_device_kind,
        daemon_mode,
        updated_at,
        token,
    })
}

fn parse_stored_records(raw: Option<&str>) -> Vec<SavedHostRecord> {
    raw.and_then(|text| serde_json::from_str::<Vec<SavedHostRecord>>(text).ok())
        .unwrap_or_default()
}

impl Services {
    /// Dispatch `savedHosts.<method>` after owner check.
    pub(crate) async fn saved_hosts_op(
        &self,
        method: &'static str,
        params: Value,
    ) -> Result<Value> {
        let what = format!("savedHosts.{method}");
        self.require_machine_owner(&what).await?;
        match method {
            "list" => self.saved_hosts_list_op().await,
            "upsert" => self.saved_hosts_upsert_op(params).await,
            "remove" => self.saved_hosts_remove_op(params).await,
            "exportSecrets" => self.saved_hosts_export_secrets_op().await,
            other => Err(Error::InvalidParams(format!(
                "unknown method savedHosts.{other}"
            ))),
        }
    }

    async fn load_saved_hosts(&self) -> Result<Vec<SavedHostRecord>> {
        let raw = self.store.get_setting(SAVED_HOSTS_STATE_KEY).await?;
        Ok(parse_stored_records(raw.as_deref()))
    }

    async fn save_saved_hosts(&self, hosts: &[SavedHostRecord]) -> Result<()> {
        let encoded = serde_json::to_string(hosts)
            .map_err(|error| Error::Internal(format!("savedHosts encode: {error}")))?;
        self.store
            .set_setting(SAVED_HOSTS_STATE_KEY, &encoded)
            .await
    }

    async fn publish_saved_hosts_changed(
        &self,
        action: &str,
        count: usize,
        hosts: &[SavedHostRecord],
    ) {
        let event = intent_store::NewEvent {
            workspace_id: WorkspaceId::from_string(String::new()),
            timestamp: now_iso(),
            event_type: intent_core::events::SAVED_HOSTS_CHANGED.to_owned(),
            actor: crate::system_actor(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({
                "action": action,
                "count": count,
                "hosts": hosts,
            }),
        };
        crate::publish_event(self.event_bus.as_ref(), event).await;
    }

    async fn saved_hosts_list_op(&self) -> Result<Value> {
        let hosts = self.load_saved_hosts().await?;
        Ok(json!({ "hosts": hosts }))
    }

    async fn saved_hosts_export_secrets_op(&self) -> Result<Value> {
        let hosts = self.load_saved_hosts().await?;
        let mut out = Vec::with_capacity(hosts.len());
        for host in hosts {
            let token = self
                .secrets
                .load(&saved_host_token_account(&host.id))
                .await?
                .unwrap_or_default();
            let mut val = serde_json::to_value(&host)
                .map_err(|error| Error::Internal(format!("savedHosts serialize: {error}")))?;
            if let Some(obj) = val.as_object_mut() {
                obj.insert("token".into(), json!(token));
            }
            out.push(val);
        }
        Ok(json!({ "hosts": out }))
    }

    /// Upsert or import saved hosts (owner check already performed by caller).
    ///
    /// # Errors
    ///
    /// Returns an error if `params` is malformed or persisting metadata or
    /// secret tokens fails.
    pub async fn saved_hosts_upsert_inner(&self, params: Value) -> Result<Value> {
        let raw_hosts = params
            .get("hosts")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::InvalidParams("hosts must be an array".into()))?;
        if raw_hosts.len() > MAX_SAVED_HOSTS {
            return Err(Error::InvalidParams(format!(
                "hosts may contain at most {MAX_SAVED_HOSTS} entries"
            )));
        }
        let mode = match params.get("mode") {
            None | Some(Value::Null) => "sync",
            Some(Value::String(m)) if m == "import" || m == "sync" => m.as_str(),
            Some(_) => {
                return Err(Error::InvalidParams(
                    "mode must be \"import\" or \"sync\"".into(),
                ));
            }
        };
        let replace_all = params
            .get("replaceAll")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        let own_fp = self
            .own_machine_routes()
            .await
            .and_then(|routes| normalized_fp_hex(&routes.fingerprint));

        let _guard = SAVED_HOSTS_LOCK.lock().await;
        let mut stored = self.load_saved_hosts().await?;
        let mut items = Vec::with_capacity(raw_hosts.len());
        let mut kept_ids = HashSet::new();
        let mut added_count = 0usize;
        let mut any_failed = false;

        for raw in raw_hosts {
            let input = match parse_host_input(raw) {
                Ok(parsed) => parsed,
                Err(error) => {
                    any_failed = true;
                    let label = raw
                        .get("label")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    items.push(json!({
                        "identity": "",
                        "label": label,
                        "status": "failed",
                        "code": "invalid-host",
                        "error": error.to_string(),
                    }));
                    continue;
                }
            };
            let identity = saved_host_identity(
                &input.fingerprint,
                &input.host,
                input.port,
                input.tc_address.as_deref(),
            );
            if let (Some(own), Some(incoming_fp)) =
                (own_fp.as_deref(), normalized_fp_hex(&input.fingerprint))
            {
                if own == incoming_fp {
                    items.push(json!({
                        "identity": identity,
                        "label": input.label,
                        "status": "skipped-self",
                    }));
                    continue;
                }
            }

            let existing_idx = stored.iter().position(|record| {
                input.id.as_deref().is_some_and(|id| record.id == id)
                    || record.identity() == identity
            });

            if mode == "import" {
                if let Some(idx) = existing_idx {
                    let id = stored[idx].id.clone();
                    kept_ids.insert(id.clone());
                    items.push(json!({
                        "id": id,
                        "identity": identity,
                        "label": input.label,
                        "status": "already-present",
                    }));
                    continue;
                }
                let Some(token) = input.token else {
                    items.push(json!({
                        "identity": identity,
                        "label": input.label,
                        "status": "failed",
                        "code": "missing-token",
                        "error": "missing bearer token",
                    }));
                    continue;
                };
                if stored.len() >= MAX_SAVED_HOSTS {
                    items.push(json!({
                        "identity": identity,
                        "label": input.label,
                        "status": "failed",
                        "code": "limit-reached",
                        "error": format!("saved hosts limit ({MAX_SAVED_HOSTS}) reached"),
                    }));
                    continue;
                }
                let id = input
                    .id
                    .filter(|candidate| !stored.iter().any(|r| r.id == *candidate))
                    .unwrap_or_else(|| format!("sh-{}", uuid::Uuid::new_v4()));
                self.secrets
                    .store(&saved_host_token_account(&id), &token)
                    .await?;
                let record = SavedHostRecord {
                    id: id.clone(),
                    label: input.label.clone(),
                    host: input.host,
                    hosts: input.hosts,
                    port: input.port,
                    fingerprint: input.fingerprint,
                    tc_address: input.tc_address,
                    hostname: input.hostname,
                    detect_hosts: input.detect_hosts,
                    accent: input.accent,
                    device_icon: input.device_icon,
                    detected_device_kind: input.detected_device_kind,
                    daemon_mode: input.daemon_mode,
                    updated_at: input.updated_at,
                };
                stored.push(record);
                kept_ids.insert(id.clone());
                added_count += 1;
                items.push(json!({
                    "id": id,
                    "identity": identity,
                    "label": input.label,
                    "status": "copied",
                }));
            } else {
                // mode == "sync"
                if let Some(idx) = existing_idx {
                    let id = stored[idx].id.clone();
                    if let Some(token) = input.token {
                        self.secrets
                            .store(&saved_host_token_account(&id), &token)
                            .await?;
                    }
                    stored[idx] = SavedHostRecord {
                        id: id.clone(),
                        label: input.label.clone(),
                        host: input.host,
                        hosts: input.hosts,
                        port: input.port,
                        fingerprint: input.fingerprint,
                        tc_address: input.tc_address,
                        hostname: input.hostname,
                        detect_hosts: input.detect_hosts,
                        accent: input.accent,
                        device_icon: input.device_icon,
                        detected_device_kind: input.detected_device_kind,
                        daemon_mode: input.daemon_mode,
                        updated_at: input.updated_at,
                    };
                    kept_ids.insert(id.clone());
                    items.push(json!({
                        "id": id,
                        "identity": identity,
                        "label": input.label,
                        "status": "updated",
                    }));
                } else {
                    let Some(token) = input.token else {
                        any_failed = true;
                        items.push(json!({
                            "identity": identity,
                            "label": input.label,
                            "status": "failed",
                            "code": "missing-token",
                            "error": "missing bearer token",
                        }));
                        continue;
                    };
                    if stored.len() >= MAX_SAVED_HOSTS {
                        any_failed = true;
                        items.push(json!({
                            "identity": identity,
                            "label": input.label,
                            "status": "failed",
                            "code": "limit-reached",
                            "error": format!("saved hosts limit ({MAX_SAVED_HOSTS}) reached"),
                        }));
                        continue;
                    }
                    let id = input
                        .id
                        .filter(|candidate| !stored.iter().any(|r| r.id == *candidate))
                        .unwrap_or_else(|| format!("sh-{}", uuid::Uuid::new_v4()));
                    self.secrets
                        .store(&saved_host_token_account(&id), &token)
                        .await?;
                    stored.push(SavedHostRecord {
                        id: id.clone(),
                        label: input.label.clone(),
                        host: input.host,
                        hosts: input.hosts,
                        port: input.port,
                        fingerprint: input.fingerprint,
                        tc_address: input.tc_address,
                        hostname: input.hostname,
                        detect_hosts: input.detect_hosts,
                        accent: input.accent,
                        device_icon: input.device_icon,
                        detected_device_kind: input.detected_device_kind,
                        daemon_mode: input.daemon_mode,
                        updated_at: input.updated_at,
                    });
                    kept_ids.insert(id.clone());
                    added_count += 1;
                    items.push(json!({
                        "id": id,
                        "identity": identity,
                        "label": input.label,
                        "status": "copied",
                    }));
                }
            }
        }

        if mode == "sync" && replace_all && !any_failed {
            let mut removed = Vec::new();
            stored.retain(|record| {
                let keep = kept_ids.contains(&record.id);
                if !keep {
                    removed.push(record.id.clone());
                }
                keep
            });
            for id in removed {
                let _ = self.secrets.delete(&saved_host_token_account(&id)).await;
            }
        }

        self.save_saved_hosts(&stored).await?;
        if mode == "import" {
            if added_count > 0 {
                self.publish_saved_hosts_changed("imported", added_count, &stored)
                    .await;
            }
        } else {
            self.publish_saved_hosts_changed("updated", stored.len(), &stored)
                .await;
        }
        Ok(json!({ "items": items, "hosts": stored }))
    }

    async fn saved_hosts_upsert_op(&self, params: Value) -> Result<Value> {
        self.saved_hosts_upsert_inner(params).await
    }

    async fn saved_hosts_remove_op(&self, params: Value) -> Result<Value> {
        let id = params
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::InvalidParams("id is required".into()))?;
        let _guard = SAVED_HOSTS_LOCK.lock().await;
        let mut stored = self.load_saved_hosts().await?;
        let before = stored.len();
        stored.retain(|record| record.id != id);
        if stored.len() != before {
            self.save_saved_hosts(&stored).await?;
            let _ = self.secrets.delete(&saved_host_token_account(id)).await;
            self.publish_saved_hosts_changed("removed", stored.len(), &stored)
                .await;
        }
        Ok(json!({ "ok": true }))
    }
}
