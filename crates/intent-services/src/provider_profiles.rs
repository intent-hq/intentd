//! Named provider profiles (PROTOCOL §5.54): storage, validation and the
//! administrator-only `providers.profiles.*` surface.
//!
//! - **Metadata** (`id`, `baseProvider`, `name`, timestamps) lives in the
//!   daemon-owned `<data_dir>/provider-profiles.json`, written atomically
//!   (temp file, fsync, rename; mode `0600`) and read only at startup and after
//!   the daemon's own writes. It is not a `settings.*` path and not in
//!   `config.toml` (whose `SettingsFile` denies unknown fields, so an older
//!   daemon would refuse to start). The array order is the saved profile
//!   order (`providers.profiles.reorder`), and `backup` marks the profiles
//!   quota failover may switch to.
//! - **Environment entries** live in the existing secret store under
//!   `providerProfiles.<id>.env`, one JSON document per profile, and are only
//!   ever returned masked. They never enter events, logs, catalogs or the
//!   metadata file.
//!
//! Mutations are serialized by one async lock and validate fully before any
//! write. Create writes the secret before the metadata and removes it if the
//! metadata write fails; delete removes the metadata before the secret.
//!
//! **Orphan cleanup.** The secret store is a single file shared by every
//! daemon of the user (dev sandboxes included) while the metadata file is per
//! data dir, so a blind startup sweep of `providerProfiles.*` accounts could
//! delete another daemon's profiles. Instead each create and delete first
//! journals the profile id in the metadata file's `pendingEnvCleanup` list
//! (omitted when empty, so the steady-state file is exactly the documented
//! shape); startup removes the secrets of journaled ids that have no metadata.
//!
//! [`Services::resolve_profile_env`] turns a qualified reference into the
//! overlay every execution path applies (see `intent_acp::ProfileEnv`).
//! [`Services::ensure_provider_ref_selectable`] gates every selection front
//! door and turn start: a qualified reference whose profile is missing or
//! whose base provider is disabled needs an explicit replacement and never
//! falls back to another account. `activation.runningProcesses` and an
//! agent's `usingEarlierProfileSettings` come from the live-process registry
//! in [`crate::profile_activation`].

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use intent_core::{Error, Result};
use intent_store::NewEvent;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::profile_activation::SettingsRead;
use crate::settings::AsyncSecretStore;
use crate::Services;

mod remote;
pub(crate) use remote::REMOTE_CHOICES_FILE;
use remote::{adds_credential, classify, migration_rule, resolve_choice, ChoiceKey, RemoteChoices};
pub use remote::{
    RemoteLaunchPlan, RemoteTarget, REMOTE_INCOMPATIBLE_NOT_MARKED, REMOTE_INCOMPATIBLE_NO_ENV,
};

/// File name of the metadata document inside the daemon data dir.
pub(crate) const PROFILES_FILE: &str = "provider-profiles.json";
/// The only metadata file version this daemon reads or writes.
const FILE_VERSION: u32 = 1;
/// Canonical base provider ids that advertise `supportsProfiles: true`.
pub(crate) use intent_providers::PROFILE_BASE_PROVIDERS;
/// Separator between a base provider id and a profile id in a reference.
pub(crate) const REF_SEPARATOR: char = intent_providers::PROFILE_REF_SEPARATOR;
/// `agent_session.metadata` key holding the profile `settingsFingerprint`
/// the stored native session was opened under (an opaque token, never env
/// keys or values; not part of the `AgentLite` metadata projection).
pub(crate) const NATIVE_SESSION_SETTINGS_KEY: &str = "nativeSessionSettings";
/// Masked read value of a saved non-empty `set` entry.
pub(crate) const MASK: &str = "********";

const MAX_PROFILES_PER_BASE: usize = 32;
const MAX_ENV_ENTRIES: usize = 64;
const MAX_NAME_CHARS: usize = 64;
const MAX_KEY_CHARS: usize = 128;
const MAX_VALUE_BYTES: usize = 32 * 1024;
/// Crockford-style lowercase base-32 alphabet for minted ids/fingerprints.
const ID_ALPHABET: &[u8; 32] = b"0123456789abcdefghjkmnpqrstvwxyz";

/// Secret-store account holding one profile's environment document.
pub(crate) fn env_account(profile_id: &str) -> String {
    format!("providerProfiles.{profile_id}.env")
}

/// Whether `id` matches `^[a-z0-9][a-z0-9-]{0,31}$`.
pub(crate) fn is_valid_profile_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 32
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Split a qualified reference `<base>@<profileId>` into its parts. Returns
/// `None` for a bare id or any malformed reference (non-profile base, case
/// variants, whitespace, extra `@`, invalid id).
pub(crate) fn parse_profile_ref(reference: &str) -> Option<(&'static str, &str)> {
    intent_providers::split_profile_ref(reference)
}

/// Whether `reference` is meant as a profile reference (contains `@`).
pub(crate) fn is_qualified_ref(reference: &str) -> bool {
    reference.contains(REF_SEPARATOR)
}

/// Whether `reference` names the Default configuration of a profile-capable
/// base provider (bare canonical `codex` / `claude-code`), which may carry
/// saved environment overrides.
pub(crate) fn is_default_config_ref(reference: &str) -> bool {
    PROFILE_BASE_PROVIDERS.contains(&reference)
}

/// Whether a process for `reference` may run with a saved overlay: a profile
/// reference, or the Default configuration of a profile-capable base.
pub(crate) fn may_have_overlay(reference: &str) -> bool {
    is_qualified_ref(reference) || is_default_config_ref(reference)
}

/// The selection identity of a provider id: a qualified reference is its own
/// identity (two profiles, or a profile and Default, never compare equal);
/// a bare id or legacy alias canonicalizes through the registry.
pub(crate) fn canonical_selection(provider_id: &str) -> String {
    if is_qualified_ref(provider_id) {
        provider_id.to_owned()
    } else {
        intent_providers::provider_config(provider_id).id.to_owned()
    }
}

/// What [`Services::resolve_selected_profile`] read for a new process.
#[derive(Debug)]
pub(crate) struct SelectedProfile {
    /// The saved overlay to run with (`None`: no overrides).
    pub(crate) overlay: Option<Arc<intent_acp::ProfileEnv>>,
    /// The settings read, for the shared quota cache.
    pub(crate) read: SettingsRead,
}

/// A human-readable label for a selection in daemon-written text: a bare id
/// unchanged, a saved profile as `<base> (<name>)`, a reference whose
/// profile no longer exists as `<base> (removed profile)`, and any reference
/// as just `<base>` when the profile list is unreadable (`None`), since the
/// profile may still exist. Never the internal reference.
pub(crate) fn readable_selection(selection: &str, profiles: Option<&[ProfileMeta]>) -> String {
    if !is_qualified_ref(selection) {
        return selection.to_owned();
    }
    let (base, id) = selection
        .split_once(REF_SEPARATOR)
        .unwrap_or((selection, ""));
    let Some(profiles) = profiles else {
        return base.to_owned();
    };
    profiles
        .iter()
        .find(|p| p.id == id && p.base_provider == base)
        .map_or_else(
            || format!("{base} (removed profile)"),
            |p| format!("{base} ({})", p.name),
        )
}

fn provider_ref(base: &str, id: &str) -> String {
    format!("{base}{REF_SEPARATOR}{id}")
}

fn random_token(len: usize) -> String {
    let mut out = String::with_capacity(len);
    while out.len() < len {
        for byte in uuid::Uuid::new_v4().as_bytes() {
            if out.len() == len {
                break;
            }
            out.push(char::from(ID_ALPHABET[usize::from(byte & 0x1f)]));
        }
    }
    out
}

fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

// ---------------------------------------------------------------------------
// Persisted shapes
// ---------------------------------------------------------------------------

/// One profile's metadata row (no secrets).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ProfileMeta {
    pub(crate) id: String,
    pub(crate) base_provider: String,
    pub(crate) name: String,
    pub(crate) created_at: String,
    pub(crate) updated_at: String,
    /// Whether quota failover may switch to this profile. Omitted from the
    /// file while false, so files without backups keep the original shape
    /// and files written before the field existed load as `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) backup: bool,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde `skip_serializing_if` passes `&bool`"
)]
fn is_false(value: &bool) -> bool {
    !*value
}

impl ProfileMeta {
    pub(crate) fn provider_ref(&self) -> String {
        provider_ref(&self.base_provider, &self.id)
    }

    fn summary_json(&self) -> Value {
        json!({
            "id": self.id,
            "providerRef": self.provider_ref(),
            "baseProviderId": self.base_provider,
            "name": self.name,
            "backup": self.backup,
        })
    }
}

/// One base provider's Default configuration overrides (PROTOCOL §5.54
/// "Default configuration overrides"). `name` is present only for a renamed
/// Default; `env_id` only while environment entries are saved. It names the
/// secret-store document (`providerProfiles.<envId>.env`), minted like a
/// profile id so a daemon sharing the secret store never reads or overwrites
/// another daemon's Default environment.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DefaultMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) env_id: Option<String>,
}

impl DefaultMeta {
    fn is_empty(&self) -> bool {
        self.name.is_none() && self.env_id.is_none()
    }
}

/// Default overrides keyed by base provider id (only non-empty entries).
pub(crate) type Defaults = std::collections::BTreeMap<String, DefaultMeta>;

/// The display name of an unrenamed Default configuration.
pub(crate) const DEFAULT_NAME: &str = "Default";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProfilesFile {
    version: u32,
    /// Raw rows: a base this daemon does not know is kept as written.
    profiles: Vec<Value>,
    /// Default configuration overrides; omitted when none is saved, so the
    /// steady-state file keeps its original shape. An older daemon ignores
    /// it and drops it on its next write.
    #[serde(default, skip_serializing_if = "Defaults::is_empty")]
    defaults: Defaults,
    /// Ids whose secret may exist without metadata (see module docs).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending_env_cleanup: Vec<String>,
}

/// A profile whose base this daemon does not know (a newer daemon's). It is
/// never loaded, but every write keeps it unchanged and its id stays taken,
/// so it is back after an upgrade.
#[derive(Debug, Clone)]
struct SkippedProfile {
    id: String,
    raw: Value,
}

/// [`ProfilesFile`] split into loaded and skipped profiles.
struct ParsedFile {
    profiles: Vec<ProfileMeta>,
    skipped: Vec<SkippedProfile>,
    defaults: Defaults,
    pending: Vec<String>,
}

/// One saved environment entry. Deliberately not `Debug`: it carries values.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub(crate) enum StoredEnv {
    Set { key: String, value: String },
    Unset { key: String },
}

impl StoredEnv {
    pub(crate) fn key(&self) -> &str {
        match self {
            Self::Set { key, .. } | Self::Unset { key } => key,
        }
    }

    /// The wire read form: a non-empty `set` value is [`MASK`] except for
    /// the account-folder variables ([`is_folder_path_key`]), whose saved
    /// value is returned as stored (a leading `~` is not expanded).
    fn masked_json(&self) -> Value {
        match self {
            Self::Set { key, value } => json!({
                "key": key,
                "kind": "set",
                "value": if value.is_empty() || is_folder_path_key(key) { value.as_str() } else { MASK },
            }),
            Self::Unset { key } => json!({ "key": key, "kind": "unset" }),
        }
    }
}

/// The secret-store document for one profile. Not `Debug` (carries values).
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct EnvDoc {
    /// Opaque token regenerated whenever the saved entries change.
    pub(crate) fingerprint: String,
    pub(crate) entries: Vec<StoredEnv>,
}

impl EnvDoc {
    fn fresh(entries: Vec<StoredEnv>) -> Self {
        Self {
            fingerprint: format!("f{}", random_token(16)),
            entries,
        }
    }

    fn encode(&self) -> Result<String> {
        serde_json::to_string(self)
            .map_err(|e| Error::Internal(format!("encode provider profile env failed: {e}")))
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// One `fieldErrors` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FieldError {
    pub(crate) field: String,
    pub(crate) code: &'static str,
    pub(crate) message: String,
}

impl FieldError {
    fn new(field: impl Into<String>, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            code,
            message: message.into(),
        }
    }
}

fn field_errors(errors: &[FieldError]) -> Error {
    let rows: Vec<Value> = errors
        .iter()
        .map(|e| json!({ "field": e.field, "code": e.code, "message": e.message }))
        .collect();
    Error::provider_profile(
        false,
        "invalid params: provider profile validation failed",
        json!({ "code": "invalid-params", "fieldErrors": rows }),
    )
}

fn unreadable() -> Error {
    Error::provider_profile(
        true,
        "provider profiles file is unreadable; fix or remove it and restart intentd",
        json!({ "code": "provider-profiles-unreadable" }),
    )
}

fn profile_not_found(profile_id: &str) -> Error {
    Error::provider_profile(
        false,
        format!("not found: provider profile {profile_id}"),
        json!({ "code": "not-found" }),
    )
}

/// A qualified reference names no usable saved profile. Execution never falls
/// back to the base provider's Default configuration.
pub(crate) fn replacement_required(reference: &str, reason: &str) -> Error {
    Error::provider_profile(
        false,
        // The reference is in `data.providerRef`; the prose stays readable.
        format!(
            "invalid params: {}; choose another model to continue",
            if reason == "provider-disabled" {
                "the selected profile's provider is disabled"
            } else {
                "the selected provider profile is no longer available"
            }
        ),
        json!({
            "code": "provider-profile-replacement-required",
            "providerRef": reference,
            "reason": reason,
        }),
    )
}

/// `settings.update` named a profile reference with no saved profile.
pub(crate) fn reference_not_found(path: &str, reference: &str) -> Error {
    Error::provider_profile(
        false,
        format!("invalid params: {path} names no saved provider profile: {reference}"),
        json!({ "code": "provider-profile-not-found", "path": path, "providerRef": reference }),
    )
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

/// A parsed `EnvEntryWrite`. Not `Debug` (carries values).
#[derive(Clone)]
pub(crate) enum EnvWrite {
    Set { key: String, value: String },
    Unset { key: String },
    Keep { key: String },
}

impl EnvWrite {
    fn key(&self) -> &str {
        match self {
            Self::Set { key, .. } | Self::Unset { key } | Self::Keep { key } => key,
        }
    }
}

/// Parse the wire `env` array. Structural problems (not an array, an entry
/// that is not an object, missing/non-string `key`, unknown `kind`, a `set`
/// without a string `value`) are malformed requests → plain `-32602`.
pub(crate) fn parse_env_writes(env: &Value) -> Result<Vec<EnvWrite>> {
    let entries = env
        .as_array()
        .ok_or_else(|| Error::InvalidParams("env must be an array".into()))?;
    entries
        .iter()
        .enumerate()
        .map(|(i, entry)| {
            let obj = entry
                .as_object()
                .ok_or_else(|| Error::InvalidParams(format!("env[{i}] must be an object")))?;
            let key = obj
                .get("key")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::InvalidParams(format!("env[{i}].key must be a string")))?
                .to_string();
            match obj.get("kind").and_then(Value::as_str) {
                Some("set") => {
                    let value = obj.get("value").and_then(Value::as_str).ok_or_else(|| {
                        Error::InvalidParams(format!("env[{i}].value must be a string"))
                    })?;
                    Ok(EnvWrite::Set {
                        key,
                        value: value.to_string(),
                    })
                }
                Some("unset") => Ok(EnvWrite::Unset { key }),
                Some("keep") => Ok(EnvWrite::Keep { key }),
                _ => Err(Error::InvalidParams(format!(
                    "env[{i}].kind must be \"set\", \"unset\" or \"keep\""
                ))),
            }
        })
        .collect()
}

/// Keys Intent writes into every provider launch as session wiring, built from
/// the same constants the launch code injects with: git commit identity and
/// the credential-helper `GIT_CONFIG_PARAMETERS`. A profile cannot set or unset
/// them. A key one base alone writes belongs in its `ProfileSpec::reserved_keys`.
fn launch_wired_keys() -> impl Iterator<Item = &'static str> {
    intent_git::identity::GIT_IDENTITY_ENV_VARS
        .into_iter()
        .chain([intent_git::auth::GIT_CONFIG_PARAMETERS_ENV])
}

/// Why a key is reserved, or `None` when the key may be saved.
pub(crate) fn reserved_key_reason(key: &str, base_provider: &str) -> Option<String> {
    let upper = key.to_ascii_uppercase();
    let lower = key.to_ascii_lowercase();
    let spec = intent_providers::profile_spec(base_provider);
    let account_hint = spec
        .and_then(|spec| spec.account_dir_keys.first())
        .map_or_else(
            || "a profile does not select an account through it".to_owned(),
            |var| format!("use {var} to select an account"),
        );
    if let Some((_, why)) = spec
        .into_iter()
        .flat_map(|spec| spec.reserved_keys.iter())
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
    {
        return Some(format!("{key} is reserved: {why}"));
    }
    let reason = match upper.as_str() {
        "PATH" => "Intent rewrites PATH at launch with the enhanced executable path".to_string(),
        "CODEX_PATH" | "CLAUDE_CODE_EXECUTABLE" => {
            "Intent selects the installed executable through this variable".to_string()
        }
        "CODEX_CONFIG" => "Intent sets the enforced Codex policy after every env merge".to_string(),
        "NODE_OPTIONS" => "Intent composes the adapter memory cap in NODE_OPTIONS".to_string(),
        "HOME" | "USERPROFILE" => {
            format!("Intent reads {upper} to find the shared installation; {account_hint}")
        }
        _ if launch_wired_keys().any(|k| k.eq_ignore_ascii_case(key)) => {
            "Intent sets this at launch (session wiring and commit identity)".to_string()
        }
        _ if upper.starts_with("INTENT_") || upper.starts_with("INTENTD_") => {
            "Intent owns its session and bootstrap variables".to_string()
        }
        _ if lower.starts_with("npm_config_workspace")
            || lower.starts_with("npm_workspace")
            || lower == "npm_config_include_workspace_root" =>
        {
            "Intent removes npm workspace variables from adapter launches".to_string()
        }
        _ => return None,
    };
    Some(format!("{key} is reserved: {reason}"))
}

fn is_valid_key(key: &str) -> bool {
    let bytes = key.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_KEY_CHARS
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

/// Whether `key` names an account folder of any profile base (its
/// `ProfileSpec::account_dir_keys`, ignoring ASCII case). Reads return these values unmasked:
/// a folder path is not a credential. Launch-log redaction still covers
/// them through `ProfileEnv::secret_values`.
fn is_folder_path_key(key: &str) -> bool {
    intent_acp::profile_env::ACCOUNT_DIR_KEYS
        .iter()
        .any(|k| k.eq_ignore_ascii_case(key))
}

/// Whether a provider reference can run on a machine other than this
/// backend (a remote agent's execution node). The one classifier for this
/// question: remote quota failover asks it today, and agent placement and
/// the provider picker are meant to share it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemoteCompatibility {
    /// Runs anywhere: the machine's own sign-in (no overrides) or an
    /// environment that only carries values such as API keys.
    Compatible,
    /// Tied to this backend.
    NotRemoteCompatible {
        /// Why: [`REMOTE_INCOMPATIBLE_ACCOUNT_FOLDER`],
        /// [`REMOTE_INCOMPATIBLE_NO_ENV`], or
        /// [`REMOTE_INCOMPATIBLE_NOT_MARKED`].
        reason: &'static str,
        /// The variables that tie it here, as saved.
        keys: Vec<String>,
    },
}

/// [`RemoteCompatibility::NotRemoteCompatible`] reason: the configuration
/// sets an account folder (`CLAUDE_CONFIG_DIR`, `CODEX_HOME`). The folder is
/// signed in on this backend; another machine may lack it or hold a
/// different account under the same path, so such a configuration never
/// runs remotely, whether or not the folder exists there.
pub const REMOTE_INCOMPATIBLE_ACCOUNT_FOLDER: &str = "account-folder";

impl RemoteCompatibility {
    /// The wire `RemoteIncompatibility` (§5.54 "Remote compatibility"):
    /// `{ reason, keys }`, `None` when compatible. Names only, never values.
    #[must_use]
    pub fn incompatibility_json(&self) -> Option<Value> {
        match self {
            Self::Compatible => None,
            Self::NotRemoteCompatible { reason, keys } => {
                Some(json!({ "reason": reason, "keys": keys }))
            }
        }
    }

    /// Add `remoteCompatible` and, when false, `remoteIncompatibility` to a
    /// read row.
    fn annotate(&self, row: &mut Value) {
        row["remoteCompatible"] = json!(matches!(self, Self::Compatible));
        if let Some(incompatibility) = self.incompatibility_json() {
            row["remoteIncompatibility"] = incompatibility;
        }
    }
}

/// `data.code` of [`not_remote_compatible_error`].
pub const PROFILE_NOT_REMOTE_COMPATIBLE: &str = "profile-not-remote-compatible";

/// Expand a leading `~` in an account-directory value at resolution time
/// against the daemon user's home ([`intent_acp::profile_env::expand_account_dir`]).
/// The saved value is never rewritten.
pub(crate) fn expand_account_dir(key: &str, value: &str, home: Option<&Path>) -> String {
    intent_acp::profile_env::expand_account_dir(key, value, home)
}

/// The daemon user's home directory, as the installed-CLI context resolves
/// it for the Default configuration (`HOME`, else `USERPROFILE`, ignoring empty values).
pub(crate) fn daemon_home() -> Option<PathBuf> {
    daemon_home_from(|key| std::env::var_os(key))
}

fn daemon_home_from(lookup: impl Fn(&str) -> Option<std::ffi::OsString>) -> Option<PathBuf> {
    ["HOME", "USERPROFILE"]
        .into_iter()
        .find_map(|key| lookup(key).filter(|h| !h.is_empty()))
        .map(PathBuf::from)
}

/// Case-insensitive name comparison key (per-char lowercase, an approximation
/// of Unicode simple case folding).
fn fold_name(name: &str) -> String {
    name.chars().flat_map(char::to_lowercase).collect()
}

/// Whether a Default configuration name is not a rename: blank, or
/// `Default` ignoring case (after trimming).
pub(crate) fn is_unrenamed_default_name(name: &str) -> bool {
    let name = name.trim();
    name.is_empty() || fold_name(name) == fold_name(DEFAULT_NAME)
}

/// The shared shape rule for every display name: no control characters and
/// at most [`MAX_NAME_CHARS`] after trimming.
fn check_name_shape(name: &str, errors: &mut Vec<FieldError>) {
    if name.chars().any(char::is_control) || name.chars().count() > MAX_NAME_CHARS {
        errors.push(FieldError::new(
            "name",
            "name-invalid",
            format!("Use at most {MAX_NAME_CHARS} characters and no control characters."),
        ));
    }
}

/// Whether another profile of `base_provider` (not `self_id`) uses `name`,
/// ignoring case.
fn profile_name_taken(
    name: &str,
    base_provider: &str,
    existing: &[ProfileMeta],
    self_id: Option<&str>,
) -> bool {
    let folded = fold_name(name);
    existing.iter().any(|p| {
        p.base_provider == base_provider
            && Some(p.id.as_str()) != self_id
            && fold_name(&p.name) == folded
    })
}

/// Validate a display name; returns the trimmed name.
pub(crate) fn validate_name(
    raw: &str,
    base_provider: &str,
    existing: &[ProfileMeta],
    self_id: Option<&str>,
    errors: &mut Vec<FieldError>,
) -> String {
    let name = raw.trim().to_string();
    if name.is_empty() {
        errors.push(FieldError::new(
            "name",
            "name-blank",
            "Enter a profile name.",
        ));
        return name;
    }
    check_name_shape(&name, errors);
    if fold_name(&name) == fold_name(DEFAULT_NAME) {
        errors.push(FieldError::new(
            "name",
            "name-reserved",
            "Default names the original configuration; choose another name.",
        ));
    } else if profile_name_taken(&name, base_provider, existing, self_id) {
        errors.push(FieldError::new(
            "name",
            "name-duplicate",
            "Another profile for this provider already uses this name.",
        ));
    }
    name
}

/// A profile name that collides with its base provider's renamed Default
/// (ignoring case) is a duplicate: both label configurations of one provider.
pub(crate) fn check_default_name_conflict(
    name: &str,
    default_name: Option<&str>,
    errors: &mut Vec<FieldError>,
) {
    if default_name.is_some_and(|d| fold_name(d) == fold_name(name))
        && !errors.iter().any(|e| e.field == "name")
    {
        errors.push(FieldError::new(
            "name",
            "name-duplicate",
            "The Default configuration of this provider already uses this name.",
        ));
    }
}

/// Validate a Default configuration name (`updateDefault`). Returns `None`
/// for a name that is not a rename (blank, or `Default` ignoring case),
/// otherwise the trimmed name.
pub(crate) fn validate_default_name(
    raw: &str,
    base_provider: &str,
    existing: &[ProfileMeta],
    errors: &mut Vec<FieldError>,
) -> Option<String> {
    if is_unrenamed_default_name(raw) {
        return None;
    }
    let name = raw.trim().to_string();
    check_name_shape(&name, errors);
    if profile_name_taken(&name, base_provider, existing, None) {
        errors.push(FieldError::new(
            "name",
            "name-duplicate",
            "A profile for this provider already uses this name.",
        ));
    }
    Some(name)
}

/// Validate env writes against the saved entries (`None` on create) and
/// resolve them into the new stored list.
pub(crate) fn validate_env(
    writes: &[EnvWrite],
    base_provider: &str,
    saved: Option<&[StoredEnv]>,
    errors: &mut Vec<FieldError>,
) -> Vec<StoredEnv> {
    if writes.len() > MAX_ENV_ENTRIES {
        errors.push(FieldError::new(
            "env",
            "env-limit",
            format!("A profile can have at most {MAX_ENV_ENTRIES} environment entries."),
        ));
    }
    let mut seen: Vec<String> = Vec::with_capacity(writes.len());
    let mut resolved = Vec::with_capacity(writes.len());
    for (i, write) in writes.iter().enumerate() {
        let key = write.key();
        let key_field = format!("env[{i}].key");
        if is_valid_key(key) {
            let folded = key.to_ascii_uppercase();
            if seen.contains(&folded) {
                errors.push(FieldError::new(
                    &key_field,
                    "env-key-duplicate",
                    format!("{key} appears more than once (keys ignore case)."),
                ));
            }
            seen.push(folded);
            if let Some(reason) = reserved_key_reason(key, base_provider) {
                errors.push(FieldError::new(&key_field, "env-key-reserved", reason));
            }
        } else {
            errors.push(FieldError::new(
                &key_field,
                "env-key-invalid",
                "Use letters, digits and underscores, starting with a letter or underscore (at most 128).",
            ));
        }
        match write {
            EnvWrite::Set { key, value } => {
                if value.contains('\0') || value.len() > MAX_VALUE_BYTES {
                    errors.push(FieldError::new(
                        format!("env[{i}].value"),
                        "env-value-invalid",
                        "Values cannot contain NUL characters or exceed 32 KiB.",
                    ));
                } else if value == MASK {
                    errors.push(FieldError::new(
                        format!("env[{i}].value"),
                        "env-value-placeholder",
                        "The masked placeholder cannot be saved; keep the saved value instead.",
                    ));
                }
                resolved.push(StoredEnv::Set {
                    key: key.clone(),
                    value: value.clone(),
                });
            }
            EnvWrite::Unset { key } => resolved.push(StoredEnv::Unset { key: key.clone() }),
            EnvWrite::Keep { key } => {
                let previous = saved
                    .and_then(|entries| entries.iter().find(|e| e.key().eq_ignore_ascii_case(key)));
                match previous {
                    Some(StoredEnv::Set { value, .. }) => resolved.push(StoredEnv::Set {
                        key: key.clone(),
                        value: value.clone(),
                    }),
                    Some(StoredEnv::Unset { .. }) => {
                        resolved.push(StoredEnv::Unset { key: key.clone() });
                    }
                    None => errors.push(FieldError::new(
                        format!("env[{i}].kind"),
                        "env-keep-missing",
                        if saved.is_some() {
                            format!("{key} has no saved entry to keep.")
                        } else {
                            "keep is only valid when updating a saved entry.".to_string()
                        },
                    )),
                }
            }
        }
    }
    resolved
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Loaded {
    /// `None` when the file is malformed or has an unknown version.
    profiles: Option<Arc<Vec<ProfileMeta>>>,
    /// Default configuration overrides (meaningful only while readable).
    defaults: Arc<Defaults>,
    pending: Vec<String>,
    /// Profiles of unknown bases, written back as read.
    skipped: Arc<Vec<SkippedProfile>>,
}

/// Persistence backend for provider profile metadata and remote-compatibility
/// choices (PROTOCOL §5.54).
///
/// The desktop daemon uses local files (`provider-profiles.json` and
/// `provider-remote-compatible.json`); `intentd-server` supplies a Postgres
/// backend so profiles and choices follow the tenant across restarts and
/// takeovers and every write is fenced by the tenant lease.
pub trait ProviderProfilesDocumentStore: Send + Sync + 'static {
    /// Load the raw JSON profiles document (`None` when not yet written).
    ///
    /// # Errors
    /// Returns an error if the backing store cannot be read.
    fn load_profiles(&self) -> Result<Option<Vec<u8>>>;

    /// Persist the raw JSON profiles document atomically.
    ///
    /// # Errors
    /// Returns an error if the write fails or is fenced.
    fn save_profiles(&self, bytes: &[u8]) -> Result<()>;

    /// Load the raw JSON remote-compatibility choices document (`None` when
    /// not yet written).
    ///
    /// # Errors
    /// Returns an error if the backing store cannot be read.
    fn load_remote_choices(&self) -> Result<Option<Vec<u8>>>;

    /// Persist the raw JSON remote-compatibility choices document atomically.
    ///
    /// # Errors
    /// Returns an error if the write fails or is fenced.
    fn save_remote_choices(&self, bytes: &[u8]) -> Result<()>;

    /// Whether the remote-compatibility choices document currently exists in
    /// the backing store (used by [`Services::migrate_remote_choices`] to
    /// persist the initial migrated state once).
    fn has_remote_choices(&self) -> bool;

    /// Human-readable label for diagnostics and logs.
    fn label(&self) -> String;
}

/// Desktop local-file backend for [`ProviderProfilesDocumentStore`].
struct LocalProviderProfilesStore {
    profiles_path: PathBuf,
    choices_path: PathBuf,
}

impl LocalProviderProfilesStore {
    fn new(data_dir: &Path) -> Self {
        Self {
            profiles_path: data_dir.join(PROFILES_FILE),
            choices_path: data_dir.join(REMOTE_CHOICES_FILE),
        }
    }
}

impl ProviderProfilesDocumentStore for LocalProviderProfilesStore {
    fn load_profiles(&self) -> Result<Option<Vec<u8>>> {
        match std::fs::read(&self.profiles_path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Internal(format!(
                "read {}: {e}",
                self.profiles_path.display()
            ))),
        }
    }

    fn save_profiles(&self, bytes: &[u8]) -> Result<()> {
        write_atomic(&self.profiles_path, bytes)
    }

    fn load_remote_choices(&self) -> Result<Option<Vec<u8>>> {
        match std::fs::read(&self.choices_path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Internal(format!(
                "read {}: {e}",
                self.choices_path.display()
            ))),
        }
    }

    fn save_remote_choices(&self, bytes: &[u8]) -> Result<()> {
        write_atomic(&self.choices_path, bytes)
    }

    fn has_remote_choices(&self) -> bool {
        self.choices_path.exists()
    }

    fn label(&self) -> String {
        self.profiles_path.display().to_string()
    }
}

/// Metadata store + mutation lock + process-local revision watermark.
pub struct ProviderProfileStore {
    /// `None` keeps metadata and remote choices in memory only (unit/read-only wiring).
    backend: Option<Arc<dyn ProviderProfilesDocumentStore>>,
    loaded: RwLock<Loaded>,
    /// The saved remote-compatible choices (`None` while unreadable).
    choices: RwLock<Option<RemoteChoices>>,
    mutation: tokio::sync::Mutex<()>,
    revision: AtomicU64,
}

impl Default for ProviderProfileStore {
    fn default() -> Self {
        Self::in_memory()
    }
}

impl ProviderProfileStore {
    pub(crate) fn in_memory() -> Self {
        Self {
            backend: None,
            loaded: RwLock::new(Loaded {
                profiles: Some(Arc::new(Vec::new())),
                defaults: Arc::default(),
                pending: Vec::new(),
                skipped: Arc::default(),
            }),
            choices: RwLock::new(Some(RemoteChoices::default())),
            mutation: tokio::sync::Mutex::new(()),
            revision: AtomicU64::new(0),
        }
    }

    /// Read `<data_dir>/provider-profiles.json`. A missing file is an empty
    /// store; a malformed or unreadable one leaves the file untouched and the
    /// store unreadable (the daemon still starts).
    pub(crate) fn load(data_dir: &Path) -> Self {
        let backend = Arc::new(LocalProviderProfilesStore::new(data_dir));
        let label = backend.label();
        let loaded = match backend.load_profiles() {
            Ok(bytes) => decode_loaded(bytes.as_deref(), &label),
            Err(e) => {
                tracing::warn!(source = %label, error = %e, "provider profiles file is unreadable");
                unreadable_loaded()
            }
        };
        let choices_label = backend.choices_path.display().to_string();
        let choices = match backend.load_remote_choices() {
            Ok(bytes) => remote::decode_choices(bytes.as_deref(), &choices_label),
            Err(e) => {
                tracing::warn!(source = %choices_label, error = %e, "remote-compatible choices file is unreadable");
                None
            }
        };
        Self {
            backend: Some(backend),
            loaded: RwLock::new(loaded),
            choices: RwLock::new(choices),
            mutation: tokio::sync::Mutex::new(()),
            revision: AtomicU64::new(0),
        }
    }

    /// Load provider profile metadata and remote-compatibility choices from a
    /// custom [`ProviderProfilesDocumentStore`] (e.g. Postgres on
    /// `intentd-server`). Storage read errors propagate so opening a tenant
    /// fails closed instead of silently starting empty; malformed stored JSON
    /// leaves the store unreadable as on desktop.
    ///
    /// # Errors
    /// Returns an error if the backing store fails to read either document.
    pub fn load_from_store(backend: Arc<dyn ProviderProfilesDocumentStore>) -> Result<Self> {
        let label = backend.label();
        let profiles_bytes = backend.load_profiles()?;
        let choices_bytes = backend.load_remote_choices()?;
        let loaded = decode_loaded(profiles_bytes.as_deref(), &label);
        let choices = remote::decode_choices(choices_bytes.as_deref(), &label);
        Ok(Self {
            backend: Some(backend),
            loaded: RwLock::new(loaded),
            choices: RwLock::new(choices),
            mutation: tokio::sync::Mutex::new(()),
            revision: AtomicU64::new(0),
        })
    }

    /// Current revision watermark.
    pub(crate) fn revision(&self) -> u64 {
        self.revision.load(Ordering::SeqCst)
    }

    pub(crate) fn bump_revision(&self) -> u64 {
        self.revision.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Saved profiles, or the unreadable error.
    pub(crate) fn profiles(&self) -> Result<Arc<Vec<ProfileMeta>>> {
        self.loaded
            .read()
            .unwrap()
            .profiles
            .clone()
            .ok_or_else(unreadable)
    }

    /// Whether `reference` names a saved profile (false while unreadable).
    pub(crate) fn has_reference(&self, reference: &str) -> bool {
        let Some((base, id)) = parse_profile_ref(reference) else {
            return false;
        };
        self.loaded
            .read()
            .unwrap()
            .profiles
            .as_ref()
            .is_some_and(|p| p.iter().any(|m| m.id == id && m.base_provider == base))
    }

    /// Saved Default configuration overrides, or the unreadable error.
    pub(crate) fn defaults(&self) -> Result<Arc<Defaults>> {
        let loaded = self.loaded.read().unwrap();
        loaded.profiles.as_ref().ok_or_else(unreadable)?;
        Ok(loaded.defaults.clone())
    }

    /// The renamed Default of `base`, if any (`None` while unreadable).
    pub(crate) fn default_name(&self, base: &str) -> Option<String> {
        let loaded = self.loaded.read().unwrap();
        loaded.profiles.as_ref()?;
        loaded.defaults.get(base).and_then(|d| d.name.clone())
    }

    pub(crate) async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.mutation.lock().await
    }

    fn pending(&self) -> Vec<String> {
        self.loaded.read().unwrap().pending.clone()
    }

    /// Whether `id` belongs to a skipped profile of an unknown base.
    fn is_skipped_id(&self, id: &str) -> bool {
        self.loaded
            .read()
            .unwrap()
            .skipped
            .iter()
            .any(|s| s.id == id)
    }

    /// Atomically persist `profiles` + `pending`, then publish the snapshot.
    /// Callers hold the mutation lock.
    fn persist(&self, profiles: Vec<ProfileMeta>, pending: Vec<String>) -> Result<()> {
        let defaults = self.loaded.read().unwrap().defaults.as_ref().clone();
        self.persist_with_defaults(profiles, defaults, pending)
    }

    /// [`Self::persist`] that also replaces the Default overrides. Empty
    /// entries are dropped so the file only records real overrides.
    fn persist_with_defaults(
        &self,
        profiles: Vec<ProfileMeta>,
        mut defaults: Defaults,
        pending: Vec<String>,
    ) -> Result<()> {
        defaults.retain(|_, d| !d.is_empty());
        let skipped = self.loaded.read().unwrap().skipped.clone();
        if let Some(backend) = &self.backend {
            let encode = |e: serde_json::Error| {
                Error::Internal(format!("encode provider profiles failed: {e}"))
            };
            let rows = profiles
                .iter()
                .map(|p| serde_json::to_value(p).map_err(encode))
                .chain(skipped.iter().map(|s| Ok(s.raw.clone())))
                .collect::<Result<Vec<_>>>()?;
            let file = ProfilesFile {
                version: FILE_VERSION,
                profiles: rows,
                defaults: defaults.clone(),
                pending_env_cleanup: pending.clone(),
            };
            let bytes = serde_json::to_vec_pretty(&file).map_err(encode)?;
            backend.save_profiles(&bytes)?;
        }
        *self.loaded.write().unwrap() = Loaded {
            profiles: Some(Arc::new(profiles)),
            defaults: Arc::new(defaults),
            pending,
            skipped,
        };
        Ok(())
    }
}

fn unreadable_loaded() -> Loaded {
    Loaded {
        profiles: None,
        defaults: Arc::default(),
        pending: Vec::new(),
        skipped: Arc::default(),
    }
}

fn decode_loaded(bytes: Option<&[u8]>, source: &str) -> Loaded {
    let Some(bytes) = bytes else {
        return Loaded {
            profiles: Some(Arc::new(Vec::new())),
            defaults: Arc::default(),
            pending: Vec::new(),
            skipped: Arc::default(),
        };
    };
    if let Some(file) = parse_file(bytes) {
        if !file.skipped.is_empty() {
            tracing::info!(source = %source, skipped = file.skipped.len(), "provider profiles of unknown base providers are kept but not loaded");
        }
        Loaded {
            profiles: Some(Arc::new(file.profiles)),
            defaults: Arc::new(file.defaults),
            pending: file.pending,
            skipped: Arc::new(file.skipped),
        }
    } else {
        tracing::warn!(source = %source, "provider profiles document is malformed or has an unknown version; profiles are unavailable until it is fixed");
        unreadable_loaded()
    }
}

fn parse_file(bytes: &[u8]) -> Option<ParsedFile> {
    let mut file: ProfilesFile = serde_json::from_slice(bytes).ok()?;
    // A blank or `Default` name is not a rename (hand edits included).
    for default in file.defaults.values_mut() {
        default.name = default
            .name
            .take()
            .filter(|n| !is_unrenamed_default_name(n))
            .map(|n| n.trim().to_owned());
    }
    // An entry for a base this daemon does not know (a newer daemon's) is
    // ignored rather than making every profile unreadable.
    file.defaults
        .retain(|base, d| !d.is_empty() && PROFILE_BASE_PROVIDERS.contains(&base.as_str()));
    if file.version != FILE_VERSION {
        return None;
    }
    let mut profiles = Vec::new();
    let mut skipped = Vec::new();
    for raw in file.profiles {
        let known = PROFILE_BASE_PROVIDERS.contains(&raw.get("baseProvider")?.as_str()?);
        if known {
            profiles.push(serde_json::from_value::<ProfileMeta>(raw).ok()?);
        } else {
            // Like an unknown Default entry, a profile of a newer daemon's
            // base must not make every other profile unreadable.
            let id = raw.get("id")?.as_str()?.to_owned();
            skipped.push(SkippedProfile { id, raw });
        }
    }
    let mut ids = std::collections::HashSet::new();
    let well_formed = profiles
        .iter()
        .map(|p| &p.id)
        .chain(skipped.iter().map(|s| &s.id))
        .all(|id| is_valid_profile_id(id) && ids.insert(id.clone()))
        && file
            .pending_env_cleanup
            .iter()
            .all(|id| is_valid_profile_id(id))
        && file.defaults.values().all(|d| {
            d.env_id
                .as_ref()
                .is_none_or(|id| is_valid_profile_id(id) && ids.insert(id.clone()))
        });
    well_formed.then_some(ParsedFile {
        profiles,
        skipped,
        defaults: file.defaults,
        pending: file.pending_env_cleanup,
    })
}

/// Temp file in the same directory (mode `0600`, fsynced), then rename.
fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|e| Error::Internal(format!("create provider profiles dir failed: {e}")))?;
    let tmp = parent.join(format!(
        ".{PROFILES_FILE}.tmp-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    intent_core::write_private(&tmp, bytes).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        Error::Internal(format!("write provider profiles failed: {e}"))
    })?;
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        Error::Internal(format!("persist provider profiles failed: {e}"))
    })?;
    #[cfg(unix)]
    if let Ok(dir) = std::fs::File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

async fn load_env(secrets: &AsyncSecretStore, profile_id: &str) -> Result<Option<EnvDoc>> {
    match secrets.load_fresh(&env_account(profile_id)).await? {
        None => Ok(None),
        Some(raw) => serde_json::from_str(&raw).map(Some).map_err(|_| {
            Error::Internal(format!(
                "provider profile {profile_id} environment is unreadable"
            ))
        }),
    }
}

fn profile_json(
    meta: &ProfileMeta,
    env: &EnvDoc,
    running_processes: usize,
    choice: Option<bool>,
) -> Value {
    let mut row = json!({
        "id": meta.id,
        "providerRef": meta.provider_ref(),
        "baseProviderId": meta.base_provider,
        "name": meta.name,
        "backup": meta.backup,
        "env": env.entries.iter().map(StoredEnv::masked_json).collect::<Vec<_>>(),
        "settingsFingerprint": env.fingerprint,
        "createdAt": meta.created_at,
        "updatedAt": meta.updated_at,
        "activation": { "runningProcesses": running_processes },
    });
    classify(choice, &env.entries, false).annotate(&mut row);
    row
}

/// The wire `DefaultConfig` of one base provider (masked except folder paths).
impl Services {
    /// The wire `DefaultConfig` with its remote-compatible choice and
    /// `remoteLaunch`.
    fn default_row(&self, base: &str, name: Option<&str>, env: &EnvDoc, running: usize) -> Value {
        let mut row = default_config_json(base, name, env, running);
        self.annotate_default(&mut row, base, &env.entries);
        row
    }
}

fn default_config_json(base: &str, name: Option<&str>, env: &EnvDoc, running: usize) -> Value {
    json!({
        "baseProviderId": base,
        "providerRef": base,
        "name": name.unwrap_or(DEFAULT_NAME),
        "env": env.entries.iter().map(StoredEnv::masked_json).collect::<Vec<_>>(),
        "settingsFingerprint": env.fingerprint,
        "activation": { "runningProcesses": running },
    })
}

/// Prefix of a Default configuration's activation-registry key. The `:`
/// keeps it disjoint from every profile id.
const DEFAULT_ACTIVATION_PREFIX: &str = "default:";

/// The activation-registry key of a base provider's Default configuration.
pub(crate) fn default_activation_key(base: &str) -> String {
    format!("{DEFAULT_ACTIVATION_PREFIX}{base}")
}

/// The base provider of a Default configuration's activation key, or `None`
/// for a profile id.
pub(crate) fn parse_default_activation_key(key: &str) -> Option<&str> {
    key.strip_prefix(DEFAULT_ACTIVATION_PREFIX)
}

/// `change: "default-updated"` / `"default-activation"`: carries the base
/// provider, never a profile id, summary or environment.
fn default_changed_event(
    revision: u64,
    change: &str,
    base_provider: &str,
    env_changed: Option<bool>,
) -> NewEvent {
    profiles_changed_event_with(
        json!({ "revision": revision, "change": change, "baseProviderId": base_provider }),
        None,
        env_changed,
    )
}

fn profiles_changed_event(
    revision: u64,
    change: &str,
    profile_id: &str,
    summary: Option<Value>,
    env_changed: Option<bool>,
) -> NewEvent {
    profiles_changed_event_with(
        json!({ "revision": revision, "change": change, "profileId": profile_id }),
        summary,
        env_changed,
    )
}

/// `change: "reordered"`: the order of one base provider's profiles moved.
/// No single profile changed, so there is no `profileId` or `profile`.
fn profiles_reordered_event(revision: u64, base_provider: &str) -> NewEvent {
    profiles_changed_event_with(
        json!({ "revision": revision, "change": "reordered", "baseProviderId": base_provider }),
        None,
        None,
    )
}

fn profiles_changed_event_with(
    mut data: Value,
    summary: Option<Value>,
    env_changed: Option<bool>,
) -> NewEvent {
    if let Some(summary) = summary {
        data["profile"] = summary;
    }
    if let Some(env_changed) = env_changed {
        data["envChanged"] = json!(env_changed);
    }
    NewEvent {
        workspace_id: intent_core::WorkspaceId::from_string(String::new()),
        timestamp: intent_core::now_iso(),
        event_type: intent_core::events::PROVIDERS_PROFILES_CHANGED.to_string(),
        actor: crate::system_actor(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    }
}

fn opt_string(params: &Value, key: &str) -> Result<Option<String>> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(Error::InvalidParams(format!("{key} must be a string"))),
    }
}

/// An optional boolean member: absent is `None`; any other non-boolean,
/// explicit `null` included, is a malformed request (§5.54).
fn opt_bool(params: &Value, key: &str) -> Result<Option<bool>> {
    match params.get(key) {
        None => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(Error::InvalidParams(format!("{key} must be a boolean"))),
    }
}

/// Parse `providers.profiles.reorder` `profileIds`: an array of strings.
/// Anything else is a malformed request → plain `-32602`.
fn parse_profile_ids(params: &Value) -> Result<Vec<String>> {
    let ids = params
        .get("profileIds")
        .ok_or_else(|| Error::InvalidParams("missing required param: profileIds".into()))?
        .as_array()
        .ok_or_else(|| Error::InvalidParams("profileIds must be an array".into()))?;
    ids.iter()
        .enumerate()
        .map(|(i, id)| {
            id.as_str()
                .map(str::to_owned)
                .ok_or_else(|| Error::InvalidParams(format!("profileIds[{i}] must be a string")))
        })
        .collect()
}

/// Validate a reorder request against the saved profiles: `profile_ids`
/// must list every saved profile of `base` exactly once and nothing else.
/// Returns the new saved list, with `base`'s profiles placed in the
/// requested order into the slots they already occupy (other bases' rows
/// keep their positions).
pub(crate) fn reorder_profiles(
    profiles: &[ProfileMeta],
    base: &str,
    profile_ids: &[String],
) -> std::result::Result<Vec<ProfileMeta>, Vec<FieldError>> {
    let mut errors = Vec::new();
    if !PROFILE_BASE_PROVIDERS.contains(&base) {
        errors.push(FieldError::new(
            "baseProviderId",
            "base-provider-unsupported",
            format!("{base} does not support profiles."),
        ));
        return Err(errors);
    }
    let mut seen = std::collections::HashSet::new();
    for (i, id) in profile_ids.iter().enumerate() {
        let field = format!("profileIds[{i}]");
        if !seen.insert(id.as_str()) {
            errors.push(FieldError::new(
                field,
                "profile-order-duplicate",
                format!("{id} appears more than once."),
            ));
        } else if !profiles
            .iter()
            .any(|p| p.id == *id && p.base_provider == base)
        {
            errors.push(FieldError::new(
                field,
                "profile-order-unknown",
                format!("{id} is not a saved {base} profile."),
            ));
        }
    }
    let missing = profiles
        .iter()
        .filter(|p| p.base_provider == base && !seen.contains(p.id.as_str()))
        .count();
    if missing > 0 {
        errors.push(FieldError::new(
            "profileIds",
            "profile-order-incomplete",
            format!("List every saved {base} profile exactly once ({missing} missing)."),
        ));
    }
    if !errors.is_empty() {
        return Err(errors);
    }
    let mut ordered = profile_ids.iter().map(|id| {
        profiles
            .iter()
            .find(|p| p.id == *id)
            .cloned()
            .expect("validated id")
    });
    Ok(profiles
        .iter()
        .map(|p| {
            if p.base_provider == base {
                ordered.next().expect("validated permutation")
            } else {
                p.clone()
            }
        })
        .collect())
}

fn opt_env(params: &Value) -> Result<Option<Vec<EnvWrite>>> {
    match params.get("env") {
        None | Some(Value::Null) => Ok(None),
        Some(env) => parse_env_writes(env).map(Some),
    }
}

/// Saved settings that explicitly select `reference` (delete blocking).
pub(crate) fn in_use_reasons(
    reference: &str,
    default_provider: Option<&str>,
    specialists: &[Value],
) -> Vec<Value> {
    let mut reasons = Vec::new();
    if default_provider.map(str::trim) == Some(reference) {
        reasons.push(json!({ "kind": "defaultProvider" }));
    }
    for def in specialists {
        let id = def.get("id").and_then(Value::as_str).unwrap_or_default();
        let source = def
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if def
            .get("codingAgent")
            .and_then(Value::as_str)
            .map(str::trim)
            == Some(reference)
        {
            reasons.push(
                json!({ "kind": "specialistProvider", "specialistId": id, "source": source }),
            );
        }
        if let Some(options) = def.get("modelOptions").and_then(Value::as_array) {
            for (index, option) in options.iter().enumerate() {
                if option
                    .get("provider")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    == Some(reference)
                {
                    reasons.push(json!({
                        "kind": "specialistModelOption",
                        "specialistId": id,
                        "source": source,
                        "index": index,
                    }));
                }
            }
        }
    }
    reasons
}

/// Reject `settings.update` references to missing profiles (§5.54
/// "References in settings"): `model.defaultProvider`, and
/// `model.providerDefaults` / `providers.fastMode` keys that are new or whose
/// value changed versus `stored_defaults` / `stored_fast_mode`.
pub(crate) fn validate_settings_references(
    store: &ProviderProfileStore,
    changes: &Value,
    stored_defaults: &std::collections::BTreeMap<String, String>,
    stored_fast_mode: &std::collections::BTreeMap<String, bool>,
) -> Result<()> {
    let Some(entries) = changes.as_array() else {
        return Ok(());
    };
    for entry in entries {
        match entry.get("path").and_then(Value::as_str) {
            Some(path @ "model.defaultProvider") => {
                if let Some(reference) = entry.get("value").and_then(Value::as_str).map(str::trim) {
                    if is_qualified_ref(reference) && !store.has_reference(reference) {
                        return Err(reference_not_found(path, reference));
                    }
                }
            }
            Some(path @ "model.providerDefaults") => {
                let Some(map) = entry.get("value").and_then(Value::as_object) else {
                    continue;
                };
                for (key, value) in map {
                    if !is_qualified_ref(key) {
                        continue;
                    }
                    let unchanged = stored_defaults
                        .get(key)
                        .is_some_and(|stored| Some(stored.as_str()) == value.as_str());
                    if !unchanged && !store.has_reference(key) {
                        return Err(reference_not_found(path, key));
                    }
                }
            }
            Some(path @ "providers.fastMode") => {
                let Some(map) = entry.get("value").and_then(Value::as_object) else {
                    continue;
                };
                for (key, value) in map {
                    if !is_qualified_ref(key) {
                        continue;
                    }
                    let unchanged = stored_fast_mode
                        .get(key)
                        .is_some_and(|stored| Some(*stored) == value.as_bool());
                    if !unchanged && !store.has_reference(key) {
                        return Err(reference_not_found(path, key));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Whether a settings batch may carry a profile reference (and therefore
/// must serialize with profile mutations).
pub(crate) fn batch_has_references(changes: &Value) -> bool {
    changes.as_array().into_iter().flatten().any(|entry| {
        match entry.get("path").and_then(Value::as_str) {
            Some("model.defaultProvider") => entry
                .get("value")
                .and_then(Value::as_str)
                .is_some_and(is_qualified_ref),
            Some("model.providerDefaults" | "providers.fastMode") => entry
                .get("value")
                .and_then(Value::as_object)
                .is_some_and(|m| m.keys().any(|k| is_qualified_ref(k))),
            _ => false,
        }
    })
}

/// Whether a recorded native-session binding (`None` = never recorded)
/// matches `fingerprint`: an absent binding counts as `""`, the fingerprint
/// of a Default configuration with no saved overrides.
pub(crate) fn binding_matches(binding: Option<&str>, fingerprint: &str) -> bool {
    binding.unwrap_or("") == fingerprint
}

/// The recorded native-session settings binding of `stored`, if any.
fn native_session_binding(stored: &intent_core::AgentSession) -> Option<&str> {
    stored
        .metadata
        .as_ref()
        .and_then(|m| m.get(NATIVE_SESSION_SETTINGS_KEY))
        .and_then(Value::as_str)
}

/// Build the launch overlay of a saved environment document. Reserved keys
/// are dropped even if the stored document was edited outside the daemon,
/// and `~` in an account directory expands against `home` here, before
/// account-home lookup, isolation and fingerprinting, so every path agrees.
/// `None` keeps values as typed (a remote node expands against its own home).
pub(crate) fn overlay_from(
    reference: &str,
    base: &str,
    doc: EnvDoc,
    home: Option<&Path>,
) -> intent_acp::ProfileEnv {
    let entries = doc
        .entries
        .into_iter()
        .filter(|e| reserved_key_reason(e.key(), base).is_none())
        .map(|e| match e {
            StoredEnv::Set { key, value } => {
                let value = expand_account_dir(&key, &value, home);
                (key, Some(value))
            }
            StoredEnv::Unset { key } => (key, None),
        })
        .collect();
    intent_acp::ProfileEnv::new(reference, doc.fingerprint, entries)
}

// ---------------------------------------------------------------------------
// Service surface
// ---------------------------------------------------------------------------

impl Services {
    /// Remove secrets journaled by an interrupted create/delete whose
    /// metadata never landed (or was removed). Called once at startup.
    pub async fn sweep_provider_profile_secrets(&self) {
        let store = &self.provider_profiles;
        let _guard = store.lock().await;
        let pending = store.pending();
        if pending.is_empty() {
            return;
        }
        let Ok(profiles) = store.profiles() else {
            return;
        };
        let defaults = store.defaults().unwrap_or_default();
        let mut remaining = Vec::new();
        for id in pending {
            if profiles.iter().any(|p| p.id == id)
                || store.is_skipped_id(&id)
                || defaults
                    .values()
                    .any(|d| d.env_id.as_deref() == Some(id.as_str()))
            {
                continue;
            }
            if let Err(e) = self.secrets.delete(&env_account(&id)).await {
                tracing::warn!(profile_id = %id, error = %e, "provider profile secret cleanup failed; will retry at next start");
                remaining.push(id);
            }
        }
        if let Err(e) = store.persist(profiles.as_ref().clone(), remaining) {
            tracing::warn!(error = %e, "provider profile cleanup journal update failed");
        }
    }

    /// Resolve the provider reference a process or probe is about to use into
    /// its saved overlay. A bare id is the Default configuration (`None`). A
    /// qualified reference that is malformed, unknown, deleted or unreadable
    /// fails with `provider-profile-replacement-required`; an unreadable
    /// environment document fails closed. Reserved keys are dropped even if
    /// the stored document was edited outside the daemon. Values are read
    /// fresh, so a newly started process always uses the saved settings.
    pub(crate) async fn resolve_profile_env(
        &self,
        reference: &str,
    ) -> Result<Option<intent_acp::ProfileEnv>> {
        self.resolve_profile_env_for(reference, daemon_home().as_deref())
            .await
    }

    /// The overlay a remote node launch for `reference` must run with, under
    /// the same selection gate as a local launch (a missing profile or a
    /// disabled base fails with `provider-profile-replacement-required` and
    /// never falls back). `None` means no overrides: the node uses its own
    /// login. Account directories are returned as typed; the node expands a
    /// leading `~` against its own home ([`intent_acp::ProfileEnv::for_node`]).
    ///
    /// # Errors
    /// Replacement-required for an unselectable reference; an unreadable
    /// environment document fails closed.
    pub async fn resolve_remote_profile_env(
        &self,
        reference: &str,
    ) -> Result<Option<intent_acp::ProfileEnv>> {
        self.ensure_provider_ref_selectable(reference)?;
        self.resolve_profile_env_for(reference, None).await
    }

    async fn resolve_profile_env_for(
        &self,
        reference: &str,
        home: Option<&Path>,
    ) -> Result<Option<intent_acp::ProfileEnv>> {
        if !is_qualified_ref(reference) {
            return self.resolve_default_env(reference, home).await;
        }
        let missing = || replacement_required(reference, "profile-missing");
        let (base, id) = parse_profile_ref(reference).ok_or_else(missing)?;
        let known = self
            .provider_profiles
            .profiles()
            .map_err(|_| missing())?
            .iter()
            .any(|p| p.id == id && p.base_provider == base);
        if !known {
            return Err(missing());
        }
        let doc = load_env(&self.secrets, id).await?.ok_or_else(|| {
            Error::Internal(format!(
                "provider profile {reference} environment is unavailable"
            ))
        })?;
        Ok(Some(overlay_from(reference, base, doc, home)))
    }

    /// The Default configuration's saved overlay (PROTOCOL §5.54 "Default
    /// configuration overrides"), keyed by the bare reference. `None` when
    /// the reference is not a profile-capable base, nothing is saved, or the
    /// profile file is unreadable (bare references keep today's behavior
    /// then). A recorded environment whose secret cannot be read fails
    /// closed: the Default never silently runs without its overrides.
    async fn resolve_default_env(
        &self,
        reference: &str,
        home: Option<&Path>,
    ) -> Result<Option<intent_acp::ProfileEnv>> {
        let Some(base) = PROFILE_BASE_PROVIDERS
            .iter()
            .copied()
            .find(|base| *base == reference)
        else {
            return Ok(None);
        };
        let Some(env_id) = self
            .provider_profiles
            .defaults()
            .ok()
            .and_then(|d| d.get(base).and_then(|d| d.env_id.clone()))
        else {
            return Ok(None);
        };
        let doc = load_env(&self.secrets, &env_id).await?.ok_or_else(|| {
            Error::Internal(format!(
                "the {base} Default configuration environment is unavailable"
            ))
        })?;
        Ok(Some(overlay_from(reference, base, doc, home)))
    }

    /// Selection gate for a provider reference about to be persisted or
    /// started (create, setModel, delegate, quick actions, turn start). A
    /// bare id passes untouched — legacy selections keep today's behavior,
    /// including the disabled-provider re-home. A qualified reference must
    /// name a saved profile (`profile-missing`) whose base provider is
    /// enabled (`provider-disabled`); either failure is
    /// `provider-profile-replacement-required` and never falls back to the
    /// base's Default configuration or the app default.
    pub(crate) fn ensure_provider_ref_selectable(&self, reference: &str) -> Result<()> {
        self.ensure_provider_ref_selectable_in(reference, &self.effective_settings())
    }

    /// [`Self::ensure_provider_ref_selectable`] against an already-read
    /// providers snapshot (turn start gates on the settings it spawns with).
    pub(crate) fn ensure_provider_ref_selectable_in(
        &self,
        reference: &str,
        settings: &intent_core::settings_file::SettingsFile,
    ) -> Result<()> {
        match self.provider_replacement_reason_in(reference, settings) {
            Some(reason) => Err(replacement_required(reference, reason)),
            None => Ok(()),
        }
    }

    /// Why the next turn on `reference` would be refused
    /// (`profile-missing` / `provider-disabled`), or `None` when it may run.
    /// Always `None` for a bare id.
    fn provider_replacement_reason_in(
        &self,
        reference: &str,
        settings: &intent_core::settings_file::SettingsFile,
    ) -> Option<&'static str> {
        if !is_qualified_ref(reference) {
            return None;
        }
        let Some((base, _)) = parse_profile_ref(reference) else {
            return Some("profile-missing");
        };
        if !self.provider_profiles.has_reference(reference) {
            return Some("profile-missing");
        }
        if crate::agent_ops::provider_is_disabled(
            base,
            crate::provider_enablement::ProviderEnablement::of(settings),
        ) {
            return Some("provider-disabled");
        }
        None
    }

    /// `AgentLite` `providerReplacementRequired` for a session's saved
    /// provider: `{ providerRef, reason }` when its next turn would be
    /// refused. Bare (legacy) selections never carry it.
    pub(crate) fn provider_replacement_required(&self, provider: Option<&str>) -> Option<Value> {
        let reference = provider.filter(|p| is_qualified_ref(p))?;
        let reason = self.provider_replacement_reason_in(reference, &self.effective_settings())?;
        Some(json!({ "providerRef": reference, "reason": reason }))
    }

    /// The live-process activation registry (PROTOCOL §5.54 activation).
    pub(crate) fn profile_activation(&self) -> &crate::profile_activation::ProfileActivation {
        &self.profile_activation
    }

    /// Record a newly started provider process for `agent_id` running
    /// `profile`'s saved overlay. The returned lease lives with the process
    /// and unregisters it when the process is torn down.
    pub(crate) async fn register_profile_process(
        &self,
        workspace_id: &intent_core::WorkspaceId,
        agent_id: &intent_core::AgentId,
        profile: &intent_acp::ProfileEnv,
    ) -> Option<crate::profile_activation::ActivationLease> {
        self.register_overlay_process(
            workspace_id,
            agent_id,
            profile.provider_ref(),
            profile.fingerprint(),
        )
        .await
    }

    /// Record a newly started Default-configuration process that runs with
    /// no saved overrides (fingerprint `""`), so a later edit can report it
    /// as running on earlier settings.
    pub(crate) async fn register_default_process(
        &self,
        workspace_id: &intent_core::WorkspaceId,
        agent_id: &intent_core::AgentId,
        base: &str,
    ) -> Option<crate::profile_activation::ActivationLease> {
        self.register_overlay_process(workspace_id, agent_id, base, "")
            .await
    }

    async fn register_overlay_process(
        &self,
        workspace_id: &intent_core::WorkspaceId,
        agent_id: &intent_core::AgentId,
        reference: &str,
        fingerprint: &str,
    ) -> Option<crate::profile_activation::ActivationLease> {
        let (token, changes) =
            self.profile_activation
                .register(workspace_id, agent_id, reference, fingerprint)?;
        self.publish_activation_changes(changes).await;
        Some(crate::profile_activation::ActivationLease::new(
            self.clone(),
            agent_id.clone(),
            token,
        ))
    }

    /// Emit the events an activation change calls for: one
    /// `providers:profiles-changed` (`change: "activation"`, no count) per
    /// saved profile whose `runningProcesses` moved, and one `agent:updated`
    /// per agent whose `usingEarlierProfileSettings` flipped.
    pub(crate) async fn publish_activation_changes(
        &self,
        changes: crate::profile_activation::ActivationChanges,
    ) {
        if changes.is_empty() {
            return;
        }
        let saved = self.provider_profiles.profiles().ok();
        for profile_id in &changes.profiles {
            if let Some(base) = parse_default_activation_key(profile_id) {
                let revision = self.provider_profiles.bump_revision();
                crate::publish_event(
                    self.event_bus.as_ref(),
                    default_changed_event(revision, "default-activation", base, None),
                )
                .await;
                continue;
            }
            if !saved
                .as_ref()
                .is_some_and(|all| all.iter().any(|p| p.id == *profile_id))
            {
                continue;
            }
            let revision = self.provider_profiles.bump_revision();
            crate::publish_event(
                self.event_bus.as_ref(),
                profiles_changed_event(revision, "activation", profile_id, None, None),
            )
            .await;
        }
        for (workspace_id, agent_id, using_earlier) in changes.agents {
            self.publish_agent_mutation_event(
                &workspace_id,
                &agent_id,
                intent_core::events::AGENT_UPDATED,
                json!({ "agentId": agent_id.0, "usingEarlierProfileSettings": using_earlier }),
            )
            .await;
        }
    }

    /// The settings fingerprint the process serving `agent_id` under
    /// `selection` runs with: the live registration when present, else the
    /// saved one (the fingerprint a process started now would read). `None`
    /// for a bare selection without Default overrides support or an
    /// unresolvable profile. A Default configuration with no saved entries
    /// (or an unreadable one) reads `""`.
    pub(crate) async fn profile_process_fingerprint(
        &self,
        agent_id: &intent_core::AgentId,
        selection: &str,
    ) -> Option<String> {
        if !may_have_overlay(selection) {
            return None;
        }
        if is_default_config_ref(selection) {
            if let Some(live) = self
                .profile_activation
                .live_fingerprint(agent_id, selection)
            {
                return Some(live);
            }
            return Some(
                Box::pin(self.resolve_profile_env(selection))
                    .await
                    .ok()
                    .flatten()
                    .map(|overlay| overlay.fingerprint().to_owned())
                    .unwrap_or_default(),
            );
        }
        if let Some(live) = self
            .profile_activation
            .live_fingerprint(agent_id, selection)
        {
            return Some(live);
        }
        Box::pin(self.resolve_profile_env(selection))
            .await
            .ok()
            .flatten()
            .map(|profile| profile.fingerprint().to_owned())
    }

    /// Whether the stored native session of `stored` was opened under the
    /// settings `fingerprint` (PROTOCOL §5.54: a native session id never
    /// crosses an account-relevant settings change). A session with no
    /// recorded binding counts as bound to `""`, the fingerprint of a
    /// Default configuration with no saved overrides; profile fingerprints
    /// are never empty, so an unbound session is foreign to every profile
    /// and is recreated with Intent history rather than loaded on possibly
    /// another account.
    pub(crate) fn native_session_bound_to(
        stored: &intent_core::AgentSession,
        fingerprint: &str,
    ) -> bool {
        binding_matches(native_session_binding(stored), fingerprint)
    }

    /// Whether recording `fingerprint` for `stored` would change what
    /// [`Self::native_session_bound_to`] reads (an absent binding already
    /// reads as `""`).
    pub(crate) fn native_session_binding_differs(
        stored: &intent_core::AgentSession,
        fingerprint: &str,
    ) -> bool {
        !binding_matches(native_session_binding(stored), fingerprint)
    }

    /// Record that `agent_id`'s current native session was opened under the
    /// profile settings `fingerprint`. Best-effort: a failed write only
    /// costs a recreate (with history) on the next resume.
    pub(crate) async fn bind_native_session_settings(
        &self,
        workspace_id: &intent_core::WorkspaceId,
        agent_id: &intent_core::AgentId,
        fingerprint: &str,
    ) {
        if let Err(e) = self
            .store
            .set_agent_session_metadata_key(
                workspace_id,
                agent_id,
                NATIVE_SESSION_SETTINGS_KEY,
                fingerprint,
                None,
                None,
            )
            .await
        {
            tracing::warn!(agent = %agent_id, error = %e, "recording the native session's profile settings failed");
        }
    }

    /// Turn admission (`agent.sendMessage`): refuse a message whose next turn
    /// would be refused at spawn, before anything is persisted, with the
    /// structured `provider-profile-replacement-required` error. Resolves the
    /// session's selection like the spawn path (saved provider, then the app
    /// default). Bare legacy selections pass untouched.
    pub(crate) async fn ensure_turn_provider_selectable(
        &self,
        agent_id: &intent_core::AgentId,
    ) -> Result<()> {
        let session = self.store.get_agent_session_summary(agent_id).await?;
        let settings = self.effective_settings();
        let Some(selection) = crate::agent_session::resolve_provider_id(
            session.provider.as_deref(),
            crate::agent_session::derived_default_provider(&settings).as_deref(),
        ) else {
            return Ok(());
        };
        self.ensure_provider_ref_selectable_in(&selection, &settings)
    }

    /// [`Self::ensure_provider_ref_selectable`] then
    /// [`Self::resolve_profile_env`]: the overlay a new process for
    /// `reference` must run with, and the [`SettingsRead`] its quota
    /// observations are recorded with.
    pub(crate) async fn resolve_selected_profile(
        &self,
        reference: &str,
    ) -> Result<SelectedProfile> {
        self.ensure_provider_ref_selectable(reference)?;
        let overlay = self.resolve_profile_env(reference).await?.map(Arc::new);
        let read = SettingsRead::resolved(reference, overlay.as_deref());
        Ok(SelectedProfile { overlay, read })
    }

    /// `providers.catalog` `profiles`: one summary per saved profile (no env
    /// values and no counts; an unreadable profile file yields an empty
    /// list) with its remote compatibility, plus `defaultRemoteLaunch` and
    /// `defaultRemoteIncompatibility` (only the Defaults that cannot run on
    /// another machine; §5.54 "Remote compatibility in the catalog"). A row
    /// whose saved environment cannot be read carries neither field (clients
    /// then treat it as compatible and placement decides).
    pub(crate) async fn provider_profile_catalog(
        &self,
    ) -> (Vec<Value>, Option<Value>, Option<Value>) {
        let store = &self.provider_profiles;
        let profiles = store.profiles().unwrap_or_default();
        let mut rows = Vec::with_capacity(profiles.len());
        for meta in profiles.iter() {
            let mut row = meta.summary_json();
            match load_env(&self.secrets, &meta.id).await {
                Ok(env) => classify(
                    self.effective_profile_choice(&meta.id),
                    &env.unwrap_or_default().entries,
                    false,
                )
                .annotate(&mut row),
                Err(e) => {
                    tracing::warn!(profile = %meta.id, error = %e, "catalog: profile environment unreadable; remote compatibility omitted");
                }
            }
            rows.push(row);
        }
        (rows, self.default_remote_catalog().await, None)
    }

    /// The backend's part of the remote-placement text for `workspace_id`:
    /// each saved profile (reference, name, backup flag, remote
    /// compatibility; never a value), the Default configurations that set an
    /// account folder or cannot be read, and the providers turned off in
    /// Settings → Providers. Profile and Default names are host settings: as
    /// in `providers.catalog` (§5.54 "Guest reads"), no profile is listed for
    /// a guest caller or a workspace shared with guests (or with open
    /// invites), nor when sharing cannot be read. Only key names are read, so
    /// the cached environment is enough.
    #[doc(hidden)]
    pub async fn placement_backend_facts(
        &self,
        workspace_id: &intent_core::WorkspaceId,
    ) -> intent_core::machine_selection::PlacementBackendFacts {
        use intent_core::machine_selection::{PlacementProfile, ProfileRemote};
        let remote = |compat: RemoteCompatibility| match compat {
            RemoteCompatibility::Compatible => ProfileRemote::Compatible,
            RemoteCompatibility::NotRemoteCompatible { reason, keys }
                if reason == REMOTE_INCOMPATIBLE_ACCOUNT_FOLDER =>
            {
                ProfileRemote::Incompatible { keys }
            }
            RemoteCompatibility::NotRemoteCompatible { reason, .. }
                if reason == REMOTE_INCOMPATIBLE_NO_ENV =>
            {
                ProfileRemote::NoEnv
            }
            RemoteCompatibility::NotRemoteCompatible { .. } => ProfileRemote::NotMarked,
        };
        let store = &self.provider_profiles;
        let cached = |id: String| async move {
            let raw = self.secrets.load(&env_account(&id)).await.ok()?;
            match raw {
                None => Some(EnvDoc::default()),
                Some(raw) => serde_json::from_str::<EnvDoc>(&raw).ok(),
            }
        };
        let mut facts = intent_core::machine_selection::PlacementBackendFacts::default();
        let guest = match intent_core::current_caller() {
            Some(intent_core::Caller::Wire { principal_id, .. }) => !matches!(
                self.store.get_host_role(&principal_id).await,
                Ok(intent_core::HostRole::Owner | intent_core::HostRole::Member)
            ),
            Some(intent_core::Caller::Executor { .. } | intent_core::Caller::App(_)) => true,
            Some(intent_core::Caller::Agent { .. } | intent_core::Caller::Daemon) | None => false,
        };
        let shared = self
            .store
            .count_workspace_guests(workspace_id)
            .await
            .map_or(true, |count| count.committed() > 0);
        if !guest && !shared {
            for meta in self.provider_profiles.profiles().unwrap_or_default().iter() {
                let compat = match cached(meta.id.clone()).await {
                    Some(env) => remote(classify(
                        self.effective_profile_choice(&meta.id),
                        &env.entries,
                        false,
                    )),
                    None => ProfileRemote::Unknown,
                };
                facts.profiles.push(PlacementProfile {
                    provider_ref: meta.provider_ref(),
                    base_provider: meta.base_provider.clone(),
                    name: meta.name.clone(),
                    backup: meta.backup,
                    remote: compat,
                });
            }
        }
        let saved_defaults = store.defaults().unwrap_or_default();
        for base in PROFILE_BASE_PROVIDERS.iter() {
            let saved = saved_defaults.get(*base).cloned().unwrap_or_default();
            let env = match &saved.env_id {
                None => Some(EnvDoc::default()),
                Some(env_id) => cached(env_id.clone()).await,
            };
            // On a machine every Default runs (machine sign-in when it is not
            // marked); only one whose settings cannot be read is listed.
            let compat = if env.is_some() {
                ProfileRemote::Compatible
            } else {
                ProfileRemote::Unknown
            };
            let base = (*base).to_owned();
            if compat != ProfileRemote::Compatible {
                facts.incompatible_defaults.push((base.clone(), compat));
            }
        }
        facts.remote_profile_bases = self.remote_profile_bases().await;
        let settings = self.effective_settings();
        facts.disabled_providers = intent_providers::ACP_PROVIDERS
            .iter()
            .filter(|provider| {
                crate::agent_ops::provider_is_disabled(
                    provider.id,
                    crate::provider_enablement::ProviderEnablement::of(&settings),
                )
            })
            .map(|provider| provider.id.to_owned())
            .collect();
        facts
    }

    /// `host.providerAuthStatus` for profile references (PROTOCOL §5.54).
    /// Each profile is probed with its own saved overlay and cached under
    /// its reference plus settings fingerprint, so a verdict never crosses
    /// profiles, the Default configuration or a saved edit. One profile:
    /// a missing reference fails with `provider-profile-replacement-required`
    /// (a disabled base still reports its saved profile's status). Sweep: an
    /// unresolvable profile reports `authenticated: null`.
    pub(crate) async fn provider_profiles_auth_status_impl(
        &self,
        provider_ref: Option<String>,
        force: bool,
    ) -> Result<Value> {
        let single = provider_ref.is_some();
        let refs = provider_ref.map_or_else(|| self.provider_profile_refs(), |r| vec![r]);
        if !self.may_spawn_provider_locally() {
            // An orchestrator never probes: every profile is *configured*.
            for reference in &refs {
                if single && self.resolve_profile_env(reference).await?.is_none() {
                    return Err(Error::InvalidParams(format!(
                        "invalid params: not a provider profile reference: {reference}"
                    )));
                }
            }
            return Ok(Value::Array(
                refs.iter()
                    .map(|r| json!({ "id": r, "authenticated": null }))
                    .collect(),
            ));
        }
        let paths = self.effective_settings().providers.paths;
        // Unknown until its probe reports; a panicked probe stays unknown.
        let mut entries: Vec<Value> = refs
            .iter()
            .map(|r| json!({ "id": r, "authenticated": null }))
            .collect();
        // Probes run in parallel and abort with this future (JoinSet), like
        // the base sweep; response order follows the saved profile order.
        // request-scope: allow — joined in place; provider sign-in probes, no store access
        let mut probes = tokio::task::JoinSet::new();
        for (index, reference) in refs.into_iter().enumerate() {
            let profile = match self.resolve_profile_env(&reference).await {
                Ok(Some(profile)) => profile,
                Ok(None) => {
                    return Err(Error::InvalidParams(format!(
                        "invalid params: not a provider profile reference: {reference}"
                    )))
                }
                Err(e) if single => return Err(e),
                Err(e) => {
                    tracing::warn!(provider_ref = %reference, error = %e, "provider profile auth check skipped");
                    continue;
                }
            };
            let override_path = paths
                .get(intent_providers::base_provider_id(&reference))
                .cloned();
            probes.spawn(async move {
                let entry = crate::provider_auth::profile_auth_status(
                    Arc::new(profile),
                    force,
                    override_path,
                )
                .await;
                (index, entry)
            });
        }
        while let Some(joined) = probes.join_next().await {
            if let Ok((index, entry)) = joined {
                entries[index] = entry;
            }
        }
        Ok(Value::Array(entries))
    }

    /// Whether `provider_id`'s Default configuration has saved environment
    /// overrides (in-memory; `false` while the profile file is unreadable).
    pub(crate) fn default_has_overrides(&self, provider_id: &str) -> bool {
        is_default_config_ref(provider_id)
            && self
                .provider_profiles
                .defaults()
                .ok()
                .is_some_and(|d| d.get(provider_id).is_some_and(|d| d.env_id.is_some()))
    }

    /// [`crate::agent_ops::ensure_provider_available`] for a selection: a
    /// Default configuration with saved overrides is not refused on the bare
    /// installation's verdict (its own verdict is keyed by its overlay).
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn ensure_provider_available_for(
        &self,
        method: &str,
        provider_id: &str,
        settings: &intent_core::settings_file::SettingsFile,
    ) -> Result<()> {
        crate::agent_ops::ensure_provider_available_checked(
            method,
            provider_id,
            settings,
            !self.default_has_overrides(provider_id),
        )
    }

    /// The fresh cached auth verdict of a selection's saved settings: a
    /// profile's or an overridden Default's overlay verdict, else the bare
    /// verdict. An unresolvable overlay is an error (fail closed).
    pub(crate) async fn selection_auth_verdict(&self, selection: &str) -> Result<Option<bool>> {
        if !may_have_overlay(selection) {
            return Ok(crate::provider_auth::cached_auth_verdict(selection));
        }
        Ok(match Box::pin(self.resolve_profile_env(selection)).await? {
            Some(overlay) => crate::provider_auth::cached_profile_auth_verdict(&overlay),
            None => crate::provider_auth::cached_auth_verdict(selection),
        })
    }

    /// The sign-in of a selection's saved settings, probing when no fresh
    /// verdict is cached (the [`Self::selection_auth_verdict`] counterpart
    /// for callers that must decide right after a restart, when the cache is
    /// empty). `Some(false)` only on an explicit signed-out probe outcome;
    /// `None` when the provider has no probe, is not installed, the probe is
    /// inconclusive, or the overlay cannot be resolved. A probe-less
    /// provider is never reported signed out.
    #[cfg_attr(
        test,
        expect(dead_code, reason = "unit tests read the auth cache only")
    )]
    pub(crate) async fn probe_selection_sign_in(&self, selection: &str) -> Option<bool> {
        let base = intent_providers::find_provider_or_legacy_alias(
            intent_providers::base_provider_id(selection),
        )?
        .id;
        let override_path = self.effective_settings().providers.paths.get(base).cloned();
        if may_have_overlay(selection) {
            match Box::pin(self.resolve_profile_env(selection)).await {
                Ok(Some(overlay)) => {
                    let entry = crate::provider_auth::profile_auth_status(
                        Arc::new(overlay),
                        false,
                        override_path,
                    )
                    .await;
                    return entry.get("authenticated").and_then(Value::as_bool);
                }
                Ok(None) => {}
                Err(_) => return None,
            }
        }
        crate::provider_auth::default_sign_in(base, override_path)
            .await
            .signed_in
    }

    /// `host.providerAuthStatus` rows for Default configurations with saved
    /// overrides: each is probed with its overlay and cached under its
    /// reference plus fingerprint (never the base verdict). An unresolvable
    /// Default reports `authenticated: null`.
    pub(crate) async fn provider_default_auth_status_impl(
        &self,
        provider_id: Option<String>,
        force: bool,
    ) -> Result<Value> {
        let paths = self.effective_settings().providers.paths;
        let bases: Vec<&'static str> = PROFILE_BASE_PROVIDERS
            .iter()
            .copied()
            .filter(|base| provider_id.as_deref().is_none_or(|wanted| wanted == *base))
            .filter(|base| self.default_has_overrides(base))
            .collect();
        let mut entries: Vec<Value> = bases
            .iter()
            .map(|base| json!({ "id": base, "authenticated": null }))
            .collect();
        // Probes run in parallel, like the base and profile sweeps.
        // request-scope: allow — joined in place; provider sign-in probes, no store access
        let mut probes = tokio::task::JoinSet::new();
        for (index, base) in bases.into_iter().enumerate() {
            match self.resolve_profile_env(base).await {
                Ok(Some(overlay)) => {
                    let override_path = paths.get(base).cloned();
                    probes.spawn(async move {
                        let entry = crate::provider_auth::profile_auth_status(
                            Arc::new(overlay),
                            force,
                            override_path,
                        )
                        .await;
                        (index, entry)
                    });
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(provider = %base, error = %e, "Default configuration auth check skipped");
                }
            }
        }
        while let Some(joined) = probes.join_next().await {
            if let Ok((index, entry)) = joined {
                entries[index] = entry;
            }
        }
        Ok(Value::Array(entries))
    }

    /// `host.providerTestPrompt { providerId: providerRef }` (PROTOCOL
    /// §5.54): the live probe on the base installation under the profile's
    /// saved overlay. A missing profile needs a replacement.
    pub(crate) async fn provider_profiles_test_prompt_impl(
        &self,
        provider_ref: String,
        model: Option<String>,
        node_max_old_space_mb: Option<u32>,
    ) -> Result<Value> {
        // A Default configuration runs under its saved overrides, when any
        // (the bare base otherwise, exactly as before).
        let profile = self.resolve_profile_env(&provider_ref).await?;
        if profile.is_none() && !is_default_config_ref(&provider_ref) {
            return Err(Error::InvalidParams(format!(
                "invalid params: not a provider profile reference: {provider_ref}"
            )));
        }
        let paths: std::collections::HashMap<String, String> = self
            .effective_settings()
            .providers
            .paths
            .into_iter()
            .collect();
        crate::provider_test_prompt::provider_test_prompt_for(
            Some(self),
            intent_providers::base_provider_id(&provider_ref),
            model.as_deref(),
            &paths,
            node_max_old_space_mb,
            profile.map(Arc::new),
        )
        .await
        .map_err(Error::InvalidParams)
    }

    /// Saved profile references, for the opt-in auth sweep.
    pub(crate) fn provider_profile_refs(&self) -> Vec<String> {
        self.provider_profiles
            .profiles()
            .map(|profiles| profiles.iter().map(ProfileMeta::provider_ref).collect())
            .unwrap_or_default()
    }

    pub(crate) async fn provider_profiles_list_impl(
        &self,
        base_provider_id: Option<String>,
    ) -> Result<Value> {
        Self::require_administrator("providers.profiles.list")?;
        let store = &self.provider_profiles;
        let _guard = store.lock().await;
        let profiles = store.profiles()?;
        let mut rows = Vec::new();
        for meta in profiles.iter().filter(|p| {
            base_provider_id
                .as_deref()
                .is_none_or(|base| p.base_provider == base)
        }) {
            let env = load_env(&self.secrets, &meta.id).await?.unwrap_or_default();
            let running = self.profile_activation.running_processes(&meta.id);
            rows.push(profile_json(
                meta,
                &env,
                running,
                store.profile_choice(&meta.id),
            ));
        }
        let saved_defaults = store.defaults()?;
        let mut defaults = Vec::new();
        for base in PROFILE_BASE_PROVIDERS.iter().filter(|base| {
            base_provider_id
                .as_deref()
                .is_none_or(|wanted| wanted == **base)
        }) {
            let saved = saved_defaults.get(*base).cloned().unwrap_or_default();
            let env = self.load_default_env(&saved).await?;
            let running = self
                .profile_activation
                .running_processes(&default_activation_key(base));
            defaults.push(self.default_row(base, saved.name.as_deref(), &env, running));
        }
        Ok(json!({ "profiles": rows, "defaults": defaults, "revision": store.revision() }))
    }

    /// The saved environment of one Default configuration for reads and
    /// edits: empty (with the `""` fingerprint) when none is recorded or the
    /// recorded document is missing, as for profiles, so a save can replace
    /// it; an undecodable document is an error. Launches never use this:
    /// they fail closed on a missing document ([`Self::resolve_profile_env`]).
    async fn load_default_env(&self, saved: &DefaultMeta) -> Result<EnvDoc> {
        let Some(env_id) = &saved.env_id else {
            return Ok(EnvDoc::default());
        };
        let doc = load_env(&self.secrets, env_id).await?;
        if doc.is_none() {
            tracing::warn!("a Default configuration environment is missing; launches fail until it is saved again");
        }
        Ok(doc.unwrap_or_default())
    }

    /// Whether `providers.catalog` is read by a workspace guest of this host,
    /// who must not learn the host's profile or Default names. The durable
    /// role decides, re-read per call like [`Self::require_host_execution`],
    /// so a removed member is a guest from the next read. Fails closed: an
    /// unknown principal or a failed lookup counts as a guest.
    pub(crate) async fn catalog_caller_is_guest(&self) -> Result<bool> {
        let Some(principal_id) = crate::capability::gated_collaborator_caller("providers.catalog")?
        else {
            return Ok(false);
        };
        Ok(!matches!(
            self.store.get_host_role(&principal_id).await,
            Ok(intent_core::HostRole::Owner | intent_core::HostRole::Member)
        ))
    }

    /// `providers.catalog` `defaultNames`: the renamed Default of each base
    /// provider, or `None` when none is renamed (or the file is unreadable).
    pub(crate) fn provider_default_names(&self) -> Option<Value> {
        let defaults = self.provider_profiles.defaults().ok()?;
        let names: serde_json::Map<String, Value> = defaults
            .iter()
            .filter_map(|(base, d)| Some((base.clone(), json!(d.name.as_ref()?))))
            .collect();
        (!names.is_empty()).then_some(Value::Object(names))
    }

    pub(crate) async fn provider_profiles_update_default_impl(
        &self,
        params: Value,
    ) -> Result<Value> {
        Self::require_administrator("providers.profiles.updateDefault")?;
        self.owned_profile_mutation(move |svc| async move {
            svc.provider_profiles_update_default_owned(params).await
        })
        .await
    }

    /// `providers.profiles.updateDefault` (PROTOCOL §5.54 "Default
    /// configuration overrides"). An environment change writes the new
    /// document under a freshly minted `envId`, journals the new and the
    /// previous id, then commits name and `envId` together through the
    /// profile file's atomic rename; the previous secret is removed after
    /// the commit. A failed file write removes the new secret, so the saved
    /// name and environment are unchanged.
    async fn provider_profiles_update_default_owned(&self, params: Value) -> Result<Value> {
        let base = opt_string(&params, "baseProviderId")?
            .ok_or_else(|| Error::InvalidParams("missing required param: baseProviderId".into()))?;
        let raw_name = opt_string(&params, "name")?;
        let writes = opt_env(&params)?;
        let remote_requested = opt_bool(&params, "remoteCompatible")?;

        let store = &self.provider_profiles;
        let _guard = store.lock().await;
        let profiles = store.profiles()?;
        let mut defaults = store.defaults()?.as_ref().clone();
        let Some(base) = PROFILE_BASE_PROVIDERS
            .iter()
            .copied()
            .find(|candidate| *candidate == base)
        else {
            return Err(field_errors(&[FieldError::new(
                "baseProviderId",
                "base-provider-unsupported",
                format!("{base} does not support profiles."),
            )]));
        };
        let current = defaults.get(base).cloned().unwrap_or_default();
        let saved_doc = self.load_default_env(&current).await?;

        let mut errors = Vec::new();
        let name = raw_name.map(|raw| validate_default_name(&raw, base, &profiles, &mut errors));
        let entries = writes
            .as_ref()
            .map(|writes| validate_env(writes, base, Some(&saved_doc.entries), &mut errors));
        // An explicit choice needs a readable choices file (§5.54).
        if remote_requested.is_some() {
            store.choices()?;
        }
        let current_marked = classify(store.default_choice(base), &saved_doc.entries, true)
            == RemoteCompatibility::Compatible;
        // Adding an API key or token marks the Default unless the write
        // says otherwise or the Default sets an account folder (§5.54
        // "Credential auto-mark").
        let next_entries = entries.as_deref().unwrap_or(&saved_doc.entries);
        let auto_mark = remote_requested.is_none()
            && adds_credential(&saved_doc.entries, next_entries)
            && classify(Some(true), next_entries, true) == RemoteCompatibility::Compatible
            && store.choices().is_ok();
        let marked = resolve_choice(
            remote_requested.or(auto_mark.then_some(true)),
            Some(current_marked),
            entries.as_deref().unwrap_or(&saved_doc.entries),
            true,
            &mut errors,
        );
        if !errors.is_empty() {
            return Err(field_errors(&errors));
        }
        // A missing entry is saved only when the migration rule would now
        // read otherwise, so a write that changes nothing saves nothing.
        let final_entries = entries.as_deref().unwrap_or(&saved_doc.entries);
        let remote_changed = store
            .default_choice(base)
            .unwrap_or_else(|| migration_rule(final_entries, true))
            != marked;

        // A recorded environment whose document is missing reads empty
        // (with no fingerprint); any env write replaces or clears it.
        let saved_missing = current.env_id.is_some() && saved_doc.fingerprint.is_empty();
        let env_changed = entries
            .as_ref()
            .is_some_and(|entries| *entries != saved_doc.entries || saved_missing);
        let name_changed = name.as_ref().is_some_and(|n| *n != current.name);
        let key = default_activation_key(base);
        if !env_changed && !name_changed && !remote_changed {
            let running = self.profile_activation.running_processes(&key);
            return Ok(json!({
                "defaultConfig": self.default_row(base, current.name.as_deref(), &saved_doc, running),
                "revision": store.revision(),
                "activation": { "envChanged": false, "runningProcesses": running },
            }));
        }

        let mut next = current.clone();
        if let Some(name) = name {
            next.name = name;
        }
        let mut env = saved_doc;
        let pending = store.pending();
        let mut new_secret: Option<String> = None;
        if env_changed {
            let entries = entries.unwrap_or_default();
            if entries.is_empty() {
                next.env_id = None;
                env = EnvDoc::default();
            } else {
                let doc = EnvDoc::fresh(entries);
                let id = loop {
                    let candidate = format!("d{}", random_token(12));
                    if !profiles.iter().any(|p| p.id == candidate)
                        && !pending.contains(&candidate)
                        && !store.is_skipped_id(&candidate)
                        && !defaults
                            .values()
                            .any(|d| d.env_id.as_deref() == Some(candidate.as_str()))
                    {
                        break candidate;
                    }
                };
                let mut journaled = pending.clone();
                journaled.push(id.clone());
                if let Some(previous) = &current.env_id {
                    journaled.push(previous.clone());
                }
                store.persist(profiles.as_ref().clone(), journaled)?;
                if let Err(e) = self.secrets.store(&env_account(&id), &doc.encode()?).await {
                    if let Err(journal) = store.persist(profiles.as_ref().clone(), pending.clone())
                    {
                        tracing::warn!(error = %journal, "provider default journal rollback failed");
                    }
                    return Err(e);
                }
                new_secret = Some(id.clone());
                next.env_id = Some(id);
                env = doc;
            }
        }

        // Commit point: name and envId land together. A removed environment
        // journals its previous secret here; a replaced one already did.
        let mut journal = store.pending();
        if env_changed && new_secret.is_none() {
            if let Some(previous) = &current.env_id {
                journal.push(previous.clone());
            }
        }
        defaults.insert(base.to_owned(), next.clone());
        let previous_choices = if remote_changed {
            match store.save_choice(ChoiceKey::Default(base), marked) {
                Ok(previous) => previous,
                Err(e) => {
                    if let Some(id) = &new_secret {
                        if let Err(cleanup) = self.secrets.delete(&env_account(id)).await {
                            tracing::warn!(error = %cleanup, "provider default secret rollback failed; it is removed at next start");
                        }
                    }
                    return Err(e);
                }
            }
        } else {
            None
        };
        if let Err(e) = store.persist_with_defaults(
            profiles.as_ref().clone(),
            defaults.clone(),
            journal.clone(),
        ) {
            store.restore_choices(previous_choices);
            if let Some(id) = &new_secret {
                if let Err(cleanup) = self.secrets.delete(&env_account(id)).await {
                    tracing::warn!(error = %cleanup, "provider default secret rollback failed; it is removed at next start");
                }
            }
            return Err(e);
        }
        if env_changed {
            let mut remaining = journal;
            if let Some(id) = &new_secret {
                remaining.retain(|p| p != id);
            }
            if let Some(previous) = &current.env_id {
                match self.secrets.delete(&env_account(previous)).await {
                    Ok(()) => remaining.retain(|p| p != previous),
                    Err(e) => {
                        tracing::warn!(error = %e, "previous provider default secret delete failed; it is removed at next start");
                    }
                }
            }
            if let Err(e) =
                store.persist_with_defaults(profiles.as_ref().clone(), defaults, remaining)
            {
                tracing::warn!(error = %e, "provider default cleanup journal update failed");
            }
        }

        // Every saved edit resets the Default's shared quota state before
        // anyone reads the new revision. The saved fingerprint moves first,
        // so a process still on the earlier settings cannot mark it again
        // (see `crate::provider_quota_cache`).
        let activation = env_changed.then(|| {
            self.profile_activation
                .saved_changed(&key, Some(&env.fingerprint))
        });
        self.provider_quota_cache.forget(base);
        let revision = store.bump_revision();
        crate::publish_event(
            self.event_bus.as_ref(),
            default_changed_event(revision, "default-updated", base, Some(env_changed)),
        )
        .await;
        if let Some(changes) = activation {
            self.publish_activation_changes(changes).await;
        }
        let running = self.profile_activation.running_processes(&key);
        Ok(json!({
            "defaultConfig": self.default_row(base, next.name.as_deref(), &env, running),
            "revision": revision,
            "activation": { "envChanged": env_changed, "runningProcesses": running },
        }))
    }

    /// Run one profile mutation as an owned daemon task over a settled
    /// secret-store operation: a write that outlives its budget is awaited to
    /// its actual outcome (never reported failed while it may still land),
    /// caller cancellation cannot abandon the journal/secret/metadata
    /// sequence half-way, and the operation's receipts are acknowledged.
    async fn owned_profile_mutation<F, Fut>(&self, mutation: F) -> Result<Value>
    where
        F: FnOnce(Services) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<Value>> + Send + 'static,
    {
        let caller = intent_core::current_caller()
            .ok_or_else(|| Error::Internal("provider profile caller missing".into()))?;
        let credential = intent_core::caller::current_wire_credential();
        let mut operation = self.clone();
        operation.secrets = intent_core::request_scope::ProcessLocal::renew(
            &operation.secrets,
            Arc::new(
                self.secrets
                    .settled_operation(Arc::new(tokio::sync::Notify::new())),
            ),
        );
        intent_core::spawn_daemon(intent_core::with_caller(
            caller,
            intent_core::caller::with_wire_credential(credential, async move {
                let result = mutation(operation.clone()).await;
                operation.secrets.finish_operation().await;
                result
            }),
        ))
        .await
        .map_err(|e| {
            Error::Internal(format!(
                "provider profile operation failed: {e}; state may be unknown"
            ))
        })?
    }

    /// Look up the expanded `CLAUDE_CONFIG_DIR` for an existing `claude-code`
    /// profile (PROTOCOL §5.62 `authLogin`). Rejects unknown profiles, profiles
    /// of other bases, and profiles without a non-empty `CLAUDE_CONFIG_DIR`.
    pub(crate) async fn claude_profile_config_dir(
        &self,
        profile_id: &str,
    ) -> Result<(String, PathBuf)> {
        let meta = {
            let profiles = self.provider_profiles.profiles()?;
            profiles
                .iter()
                .find(|p| p.id == profile_id)
                .cloned()
                .ok_or_else(|| profile_not_found(profile_id))?
        };
        if meta.base_provider != "claude-code" {
            return Err(Error::InvalidParams(format!(
                "invalid params: profile {profile_id} belongs to {}, not claude-code",
                meta.base_provider
            )));
        }
        let provider_ref = meta.provider_ref();
        let env = self
            .resolve_profile_env(&provider_ref)
            .await?
            .ok_or_else(|| profile_not_found(profile_id))?;
        let raw_dir = env
            .entries()
            .filter(|(k, _)| k.eq_ignore_ascii_case("CLAUDE_CONFIG_DIR"))
            .last()
            .and_then(|(_, v)| v.map(str::trim))
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                Error::InvalidParams(format!(
                    "invalid params: profile {profile_id} does not configure CLAUDE_CONFIG_DIR"
                ))
            })?;
        let expanded = expand_profile_tilde(raw_dir);
        Ok((provider_ref, expanded))
    }

    /// Validate that `profile_id` names an existing `claude-code` profile
    /// before launching `claude setup-token` to update it.
    pub(crate) fn validate_claude_profile_exists(&self, profile_id: &str) -> Result<String> {
        let profiles = self.provider_profiles.profiles()?;
        let meta = profiles
            .iter()
            .find(|p| p.id == profile_id)
            .ok_or_else(|| profile_not_found(profile_id))?;
        if meta.base_provider != "claude-code" {
            return Err(Error::InvalidParams(format!(
                "invalid params: profile {profile_id} belongs to {}, not claude-code",
                meta.base_provider
            )));
        }
        Ok(meta.provider_ref())
    }

    /// Persist a `CLAUDE_CODE_OAUTH_TOKEN` captured internally by
    /// `providers.authFlow.start { mode: "setupToken" }` (§5.62). Runs on the
    /// daemon's owned profile mutation path (no caller context required on the
    /// background task) and never returns or logs the token.
    pub(crate) async fn persist_claude_setup_token_profile(
        &self,
        profile_id: Option<String>,
        requested_name: Option<String>,
        backup: bool,
        remote_compatible: Option<bool>,
        token: zeroize::Zeroizing<String>,
    ) -> Result<(String, String)> {
        let env_writes = json!([
            { "key": "CLAUDE_CODE_OAUTH_TOKEN", "kind": "set", "value": token.as_str() },
            { "key": "ANTHROPIC_API_KEY", "kind": "unset" },
            { "key": "ANTHROPIC_AUTH_TOKEN", "kind": "unset" },
        ]);
        if let Some(id) = profile_id {
            let mut params = serde_json::Map::new();
            params.insert("env".into(), env_writes);
            if let Some(rc) = remote_compatible {
                params.insert("remoteCompatible".into(), json!(rc));
            }
            let result = self
                .owned_profile_mutation(move |svc| async move {
                    svc.provider_profiles_update_owned(id, Value::Object(params))
                        .await
                })
                .await?;
            let saved_id = result["profile"]["id"]
                .as_str()
                .ok_or_else(|| Error::Internal("missing saved profile id".into()))?
                .to_owned();
            let provider_ref = result["profile"]["providerRef"]
                .as_str()
                .ok_or_else(|| Error::Internal("missing saved providerRef".into()))?
                .to_owned();
            return Ok((saved_id, provider_ref));
        }

        let base_name = requested_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Claude subscription")
            .to_owned();
        let result = self
            .owned_profile_mutation(move |svc| async move {
                let unique_name = svc.pick_unique_claude_profile_name(&base_name)?;
                let mut params = serde_json::Map::new();
                params.insert("baseProviderId".into(), json!("claude-code"));
                params.insert("name".into(), json!(unique_name));
                params.insert("backup".into(), json!(backup));
                params.insert("env".into(), env_writes);
                if let Some(rc) = remote_compatible {
                    params.insert("remoteCompatible".into(), json!(rc));
                }
                svc.provider_profiles_create_owned(Value::Object(params))
                    .await
            })
            .await?;
        let saved_id = result["profile"]["id"]
            .as_str()
            .ok_or_else(|| Error::Internal("missing created profile id".into()))?
            .to_owned();
        let provider_ref = result["profile"]["providerRef"]
            .as_str()
            .ok_or_else(|| Error::Internal("missing created providerRef".into()))?
            .to_owned();
        Ok((saved_id, provider_ref))
    }

    fn pick_unique_claude_profile_name(&self, preferred: &str) -> Result<String> {
        let profiles = self.provider_profiles.profiles()?;
        let default_name = self.provider_profiles.default_name("claude-code");
        let is_taken = |candidate: &str| {
            profiles
                .iter()
                .any(|p| p.base_provider == "claude-code" && p.name.eq_ignore_ascii_case(candidate))
                || default_name
                    .as_deref()
                    .is_some_and(|d| d.eq_ignore_ascii_case(candidate))
        };
        if !is_taken(preferred) {
            return Ok(preferred.to_owned());
        }
        for n in 2..=128 {
            let candidate = format!("{preferred} {n}");
            if !is_taken(&candidate) {
                return Ok(candidate);
            }
        }
        Err(Error::Internal(
            "could not allocate a unique provider profile name".into(),
        ))
    }

    pub(crate) async fn provider_profiles_create_impl(&self, params: Value) -> Result<Value> {
        Self::require_administrator("providers.profiles.create")?;
        self.owned_profile_mutation(move |svc| async move {
            svc.provider_profiles_create_owned(params).await
        })
        .await
    }

    pub(crate) async fn provider_profiles_update_impl(
        &self,
        profile_id: String,
        params: Value,
    ) -> Result<Value> {
        Self::require_administrator("providers.profiles.update")?;
        self.owned_profile_mutation(move |svc| async move {
            svc.provider_profiles_update_owned(profile_id, params).await
        })
        .await
    }

    pub(crate) async fn provider_profiles_delete_impl(&self, profile_id: String) -> Result<Value> {
        Self::require_administrator("providers.profiles.delete")?;
        self.owned_profile_mutation(move |svc| async move {
            svc.provider_profiles_delete_owned(profile_id).await
        })
        .await
    }

    pub(crate) async fn provider_profiles_reorder_impl(&self, params: Value) -> Result<Value> {
        Self::require_administrator("providers.profiles.reorder")?;
        self.owned_profile_mutation(move |svc| async move {
            svc.provider_profiles_reorder_owned(params).await
        })
        .await
    }

    /// Persist a new order for one base provider's profiles (failover tries
    /// backups in this order): one atomic metadata write. The response rows
    /// (which read each profile's masked env) are built first, so a failed
    /// read changes nothing (§5.54). Every successful call commits, bumps
    /// the revision and emits one `reordered` event, even when the order is
    /// unchanged.
    async fn provider_profiles_reorder_owned(&self, params: Value) -> Result<Value> {
        let base = opt_string(&params, "baseProviderId")?
            .ok_or_else(|| Error::InvalidParams("missing required param: baseProviderId".into()))?;
        let profile_ids = parse_profile_ids(&params)?;

        let store = &self.provider_profiles;
        let _guard = store.lock().await;
        let profiles = store.profiles()?;
        let after = reorder_profiles(&profiles, &base, &profile_ids)
            .map_err(|errors| field_errors(&errors))?;
        let mut rows = Vec::new();
        for meta in after.iter().filter(|p| p.base_provider == base) {
            let env = load_env(&self.secrets, &meta.id).await?.unwrap_or_default();
            let running = self.profile_activation.running_processes(&meta.id);
            rows.push(profile_json(
                meta,
                &env,
                running,
                store.profile_choice(&meta.id),
            ));
        }
        store.persist(after, store.pending())?;
        let revision = store.bump_revision();
        crate::publish_event(
            self.event_bus.as_ref(),
            profiles_reordered_event(revision, &base),
        )
        .await;
        Ok(json!({ "profiles": rows, "revision": revision }))
    }

    async fn provider_profiles_create_owned(&self, params: Value) -> Result<Value> {
        let base = opt_string(&params, "baseProviderId")?
            .ok_or_else(|| Error::InvalidParams("missing required param: baseProviderId".into()))?;
        let raw_name = opt_string(&params, "name")?
            .ok_or_else(|| Error::InvalidParams("missing required param: name".into()))?;
        let writes = opt_env(&params)?.unwrap_or_default();
        let backup = opt_bool(&params, "backup")?.unwrap_or(false);
        let remote_requested = opt_bool(&params, "remoteCompatible")?;

        let store = &self.provider_profiles;
        let _guard = store.lock().await;
        let profiles = store.profiles()?;
        let mut errors = Vec::new();
        if !PROFILE_BASE_PROVIDERS.contains(&base.as_str()) {
            errors.push(FieldError::new(
                "baseProviderId",
                "base-provider-unsupported",
                format!("{base} does not support profiles."),
            ));
        } else if profiles.iter().filter(|p| p.base_provider == base).count()
            >= MAX_PROFILES_PER_BASE
        {
            errors.push(FieldError::new(
                "baseProviderId",
                "profile-limit",
                format!("A provider can have at most {MAX_PROFILES_PER_BASE} profiles."),
            ));
        }
        let name = validate_name(&raw_name, &base, &profiles, None, &mut errors);
        check_default_name_conflict(&name, store.default_name(&base).as_deref(), &mut errors);
        let entries = validate_env(&writes, &base, None, &mut errors);
        let marked = resolve_choice(remote_requested, None, &entries, false, &mut errors);
        if !errors.is_empty() {
            return Err(field_errors(&errors));
        }

        let pending = store.pending();
        let id = loop {
            let candidate = format!("p{}", random_token(12));
            if !profiles.iter().any(|p| p.id == candidate)
                && !pending.contains(&candidate)
                && !store.is_skipped_id(&candidate)
            {
                break candidate;
            }
        };
        let now = now_rfc3339();
        let meta = ProfileMeta {
            id: id.clone(),
            base_provider: base,
            name,
            created_at: now.clone(),
            updated_at: now,
            backup,
        };
        let env = EnvDoc::fresh(entries);
        let account = env_account(&id);

        // The choice first: an entry with no metadata is inert and pruned.
        // While the choices file is unreadable, only an explicit choice fails.
        if let Err(e) = store.save_choice(ChoiceKey::Profile(&id), marked) {
            if remote_requested.is_some() {
                return Err(e);
            }
        }

        // Journal → secret → metadata (see module docs).
        let before = profiles.as_ref().clone();
        let mut journaled = pending.clone();
        journaled.push(id.clone());
        store.persist(before.clone(), journaled)?;
        if let Err(e) = self.secrets.store(&account, &env.encode()?).await {
            if let Err(journal) = store.persist(before, pending) {
                tracing::warn!(error = %journal, "provider profile journal rollback failed");
            }
            return Err(e);
        }
        let mut after = before;
        after.push(meta.clone());
        if let Err(e) = store.persist(after, pending) {
            // The journaled id stays on disk, so a failed delete here is
            // still removed at the next start.
            if let Err(cleanup) = self.secrets.delete(&account).await {
                tracing::warn!(profile_id = %id, error = %cleanup, "provider profile secret rollback failed; it is removed at next start");
            }
            return Err(e);
        }

        let revision = store.bump_revision();
        crate::publish_event(
            self.event_bus.as_ref(),
            profiles_changed_event(revision, "created", &id, Some(meta.summary_json()), None),
        )
        .await;
        let running = self.profile_activation.running_processes(&meta.id);
        Ok(
            json!({ "profile": profile_json(&meta, &env, running, store.profile_choice(&id)), "revision": revision }),
        )
    }

    async fn provider_profiles_update_owned(
        &self,
        profile_id: String,
        params: Value,
    ) -> Result<Value> {
        let raw_name = opt_string(&params, "name")?;
        let writes = opt_env(&params)?;
        let backup = opt_bool(&params, "backup")?;
        let remote_requested = opt_bool(&params, "remoteCompatible")?;

        let store = &self.provider_profiles;
        let _guard = store.lock().await;
        let profiles = store.profiles()?;
        let index = profiles
            .iter()
            .position(|p| p.id == profile_id)
            .ok_or_else(|| profile_not_found(&profile_id))?;
        let current = profiles[index].clone();
        let saved = load_env(&self.secrets, &profile_id).await?;
        let saved_doc = saved.clone().unwrap_or_default();

        let mut errors = Vec::new();
        let name = raw_name.map(|raw| {
            let name = validate_name(
                &raw,
                &current.base_provider,
                &profiles,
                Some(&profile_id),
                &mut errors,
            );
            check_default_name_conflict(
                &name,
                store.default_name(&current.base_provider).as_deref(),
                &mut errors,
            );
            name
        });
        let entries = writes.as_ref().map(|writes| {
            validate_env(
                writes,
                &current.base_provider,
                Some(&saved_doc.entries),
                &mut errors,
            )
        });
        // An explicit choice needs a readable choices file (§5.54).
        if remote_requested.is_some() {
            store.choices()?;
        }
        let current_marked = classify(store.profile_choice(&profile_id), &saved_doc.entries, false)
            == RemoteCompatibility::Compatible;
        let marked = resolve_choice(
            remote_requested,
            Some(current_marked),
            entries.as_deref().unwrap_or(&saved_doc.entries),
            false,
            &mut errors,
        );
        if !errors.is_empty() {
            return Err(field_errors(&errors));
        }
        let final_entries = entries.as_deref().unwrap_or(&saved_doc.entries);
        let remote_changed = store
            .profile_choice(&profile_id)
            .unwrap_or_else(|| migration_rule(final_entries, false))
            != marked;

        let env_changed = entries
            .as_ref()
            .is_some_and(|entries| *entries != saved_doc.entries || saved.is_none());
        let name_changed = name.as_ref().is_some_and(|n| *n != current.name);
        let backup_changed = backup.is_some_and(|b| b != current.backup);
        if !env_changed && !name_changed && !backup_changed && !remote_changed {
            let running = self.profile_activation.running_processes(&profile_id);
            return Ok(json!({
                "profile": profile_json(&current, &saved_doc, running, store.profile_choice(&profile_id)),
                "revision": store.revision(),
                "activation": { "envChanged": false, "runningProcesses": running },
            }));
        }

        let account = env_account(&profile_id);
        let previous_choices = if remote_changed {
            store.save_choice(ChoiceKey::Profile(&profile_id), marked)?
        } else {
            None
        };
        let env = if env_changed {
            let next = EnvDoc::fresh(entries.unwrap_or_default());
            if let Err(e) = async { self.secrets.store(&account, &next.encode()?).await }.await {
                store.restore_choices(previous_choices);
                return Err(e);
            }
            next
        } else {
            saved_doc
        };
        let mut meta = current;
        if let Some(name) = name {
            meta.name = name;
        }
        if let Some(backup) = backup {
            meta.backup = backup;
        }
        meta.updated_at = now_rfc3339();
        let mut after = profiles.as_ref().clone();
        after[index] = meta.clone();
        if let Err(e) = store.persist(after, store.pending()) {
            store.restore_choices(previous_choices);
            if env_changed {
                let restored = match &saved {
                    Some(previous) => match previous.encode() {
                        Ok(raw) => self.secrets.store(&account, &raw).await,
                        Err(err) => Err(err),
                    },
                    None => self.secrets.delete(&account).await,
                };
                if let Err(restore) = restored {
                    tracing::warn!(profile_id = %profile_id, error = %restore, "provider profile env rollback failed");
                }
            }
            return Err(e);
        }

        // Running processes keep the settings they started with; only the
        // saved fingerprint moves. Nothing is interrupted or restarted. It
        // moves before the profile's shared quota state is reset, so a
        // process still on the earlier settings cannot mark it again (see
        // `crate::provider_quota_cache`); every saved edit resets the state
        // before anyone reads the new revision.
        let activation = env_changed.then(|| {
            self.profile_activation
                .saved_changed(&profile_id, Some(&env.fingerprint))
        });
        self.provider_quota_cache.forget(&meta.provider_ref());
        let revision = store.bump_revision();
        crate::publish_event(
            self.event_bus.as_ref(),
            profiles_changed_event(
                revision,
                "updated",
                &profile_id,
                Some(meta.summary_json()),
                Some(env_changed),
            ),
        )
        .await;
        if let Some(changes) = activation {
            self.publish_activation_changes(changes).await;
        }
        let running = self.profile_activation.running_processes(&profile_id);
        Ok(json!({
            "profile": profile_json(&meta, &env, running, store.profile_choice(&profile_id)),
            "revision": revision,
            "activation": { "envChanged": env_changed, "runningProcesses": running },
        }))
    }

    async fn provider_profiles_delete_owned(&self, profile_id: String) -> Result<Value> {
        let store = &self.provider_profiles;
        let _guard = store.lock().await;
        let profiles = store.profiles()?;
        let meta = profiles
            .iter()
            .find(|p| p.id == profile_id)
            .cloned()
            .ok_or_else(|| profile_not_found(&profile_id))?;
        let reference = meta.provider_ref();

        let settings = self.effective_settings();
        let services = self.clone();
        let specialists = tokio::task::spawn_blocking(move || {
            services
                .specialists_service()
                .list(None)
                .map(|v| v["specialists"].as_array().cloned().unwrap_or_default())
        })
        .await
        .map_err(|e| Error::Internal(format!("specialist scan failed: {e}")))??;
        let reasons = in_use_reasons(
            &reference,
            settings.model.default_provider.as_deref(),
            &specialists,
        );
        if !reasons.is_empty() {
            return Err(Error::provider_profile(
                false,
                format!(
                    "invalid params: provider profile {} is still selected by saved settings",
                    meta.name
                ),
                json!({ "code": "provider-profile-in-use", "inUse": reasons }),
            ));
        }

        // Metadata (journaling the id) → secret → clear the journal entry.
        let remaining: Vec<ProfileMeta> = profiles
            .iter()
            .filter(|p| p.id != profile_id)
            .cloned()
            .collect();
        let mut pending = store.pending();
        pending.push(profile_id.clone());
        store.persist(remaining.clone(), pending.clone())?;
        match self.secrets.delete(&env_account(&profile_id)).await {
            Ok(()) => {
                pending.retain(|p| p != &profile_id);
                if let Err(e) = store.persist(remaining, pending) {
                    tracing::warn!(error = %e, "provider profile cleanup journal update failed");
                }
            }
            Err(e) => {
                tracing::warn!(profile_id = %profile_id, error = %e, "provider profile secret delete failed; it is removed at next start");
            }
        }
        store.forget_choice(&profile_id);

        // An in-progress turn finishes on its process; later turns need a
        // replacement (`providerReplacementRequired`), not earlier settings.
        // The saved fingerprint goes before the quota state, so that
        // process cannot mark the deleted reference again.
        let changes = self.profile_activation.saved_changed(&profile_id, None);
        self.provider_quota_cache.forget(&reference);
        let revision = store.bump_revision();
        crate::publish_event(
            self.event_bus.as_ref(),
            profiles_changed_event(revision, "deleted", &profile_id, None, None),
        )
        .await;
        self.publish_activation_changes(changes).await;

        // Prune the profile's `model.providerDefaults` and
        // `providers.fastMode` keys in one batch (emits `settings:changed`).
        // A failure leaves inert keys behind. Re-read now: the snapshot above
        // predates the secret I/O, and a concurrent writer may have replaced
        // the maps since.
        let current = self.effective_settings();
        let mut changes = Vec::new();
        let mut defaults = current.model.provider_defaults;
        if defaults.remove(&reference).is_some() {
            changes.push(json!({ "path": "model.providerDefaults", "value": defaults }));
        }
        let mut fast_mode = current.providers.fast_mode;
        if fast_mode.remove(&reference).is_some() {
            changes.push(json!({ "path": "providers.fastMode", "value": fast_mode }));
        }
        if !changes.is_empty() {
            if let Err(e) = self
                .owned_settings_mutation(Value::Array(changes), None)
                .await
            {
                tracing::warn!(profile_id = %profile_id, error = %e, "pruning the deleted profile's settings keys failed");
            }
        }
        Ok(json!({ "profileId": profile_id, "revision": revision }))
    }

    /// `settings.update` front half: serialize with profile mutations when the
    /// batch carries a profile reference and reject references to missing
    /// profiles before anything is written.
    pub(crate) async fn settings_update_checking_profiles(&self, changes: Value) -> Result<Value> {
        if !batch_has_references(&changes) {
            return self.owned_settings_mutation(changes, None).await;
        }
        Self::require_administrator("settings.update")?;
        let _guard = self.provider_profiles.lock().await;
        let settings = self.effective_settings();
        validate_settings_references(
            &self.provider_profiles,
            &changes,
            &settings.model.provider_defaults,
            &settings.providers.fast_mode,
        )?;
        self.owned_settings_mutation(changes, None).await
    }
}

fn expand_profile_tilde(raw: &str) -> PathBuf {
    if raw == "~" {
        if let Some(dirs) = directories::BaseDirs::new() {
            return dirs.home_dir().to_path_buf();
        }
    } else if let Some(rest) = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\")) {
        if let Some(dirs) = directories::BaseDirs::new() {
            return dirs.home_dir().join(rest);
        }
    }
    PathBuf::from(raw)
}

#[cfg(test)]
#[path = "provider_profiles_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "provider_profiles_routing_tests.rs"]
mod routing_tests;

#[cfg(test)]
#[path = "provider_profiles_activation_tests.rs"]
mod activation_tests;
