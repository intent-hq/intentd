//! Stale account-model warning for Claude Code catalogs.
//!
//! Claude Code lists account models (such as Fable) from a server answer it
//! saves in `.claude.json` (`additionalModelOptionsCache`, stamped
//! `additionalModelOptionsAnsweredAt`). It refreshes that answer only under a
//! full sign-in: a `CLAUDE_CODE_OAUTH_TOKEN` token lacks the profile scope and
//! the refresh is skipped with a 403, so the saved list never changes and the
//! catalog keeps offering superseded models. Without a saved answer Claude Code
//! falls back to its built-in list, which tracks the installed CLI, so an
//! explicit catalog refresh drops a stale answer.

use std::ffi::OsString;
use std::path::PathBuf;

/// How old the saved answer may get before the catalog warns.
pub(crate) const STALE_AFTER_MS: u64 = 14 * 24 * 60 * 60 * 1000;

const DAY_MS: u64 = 24 * 60 * 60 * 1000;

const OPTIONS_KEY: &str = "additionalModelOptionsCache";
const ANSWERED_AT_KEY: &str = "additionalModelOptionsAnsweredAt";

/// Credentials that let Claude Code refresh, or that do not use account models.
const OTHER_AUTH: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
    "CLAUDE_CODE_USE_FOUNDRY",
];

/// A Claude launch that authenticates only with `CLAUDE_CODE_OAUTH_TOKEN`,
/// and the config file whose saved account models it cannot refresh.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AccountModelsCheck {
    pub(crate) config_file: PathBuf,
}

impl AccountModelsCheck {
    /// `None` unless the launch environment `get` is token-only.
    pub(crate) fn from_env(get: impl Fn(&str) -> Option<OsString>) -> Option<Self> {
        let set = |key: &str| get(key).filter(|v| !v.is_empty());
        if set("CLAUDE_CODE_OAUTH_TOKEN").is_none() || OTHER_AUTH.iter().any(|k| set(k).is_some()) {
            return None;
        }
        let dir = set("CLAUDE_CONFIG_DIR")
            .or_else(|| set("HOME"))
            .or_else(|| set("USERPROFILE"))?;
        Some(Self {
            config_file: PathBuf::from(dir).join(".claude.json"),
        })
    }

    /// The warning to serve with the catalog, when the saved answer is stale.
    pub(crate) async fn warning(&self, now_ms: u64) -> Option<String> {
        let config = tokio::fs::read_to_string(&self.config_file).await.ok()?;
        stale_days(&config, now_ms).map(warning_text)
    }

    /// Remove a stale saved answer, keeping every other key, its order and the
    /// file mode. `Ok(false)` when there is nothing stale to remove. A recent
    /// answer came from a full sign-in and may list models the built-in list
    /// lacks, so it stays.
    pub(crate) async fn clear_stale(&self, now_ms: u64) -> std::io::Result<bool> {
        let path = self.config_file.clone();
        tokio::task::spawn_blocking(move || clear_stale_at(&path, now_ms))
            .await
            .map_err(std::io::Error::other)?
    }
}

fn clear_stale_at(path: &std::path::Path, now_ms: u64) -> std::io::Result<bool> {
    let path = match std::fs::canonicalize(path) {
        Ok(path) => path,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    let text = std::fs::read_to_string(&path)?;
    if stale_days(&text, now_ms).is_none() {
        return Ok(false);
    }
    let Ok(serde_json::Value::Object(mut config)) = serde_json::from_str(&text) else {
        return Ok(false);
    };
    config.shift_remove(OPTIONS_KEY);
    config.shift_remove(ANSWERED_AT_KEY);
    let mut out = serde_json::to_string_pretty(&serde_json::Value::Object(config))?;
    out.push('\n');
    let dir = path.parent().unwrap_or_else(|| std::path::Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    std::io::Write::write_all(&mut tmp, out.as_bytes())?;
    tmp.as_file()
        .set_permissions(std::fs::metadata(&path)?.permissions())?;
    tmp.persist(&path).map_err(|e| e.error)?;
    Ok(true)
}

/// Whole days since a non-empty saved answer, when at least [`STALE_AFTER_MS`].
pub(crate) fn stale_days(config: &str, now_ms: u64) -> Option<u64> {
    let config: serde_json::Value = serde_json::from_str(config).ok()?;
    let has_options = config
        .get(OPTIONS_KEY)
        .and_then(serde_json::Value::as_array)
        .is_some_and(|options| !options.is_empty());
    let answered = config
        .get(ANSWERED_AT_KEY)
        .and_then(serde_json::Value::as_u64)?;
    let age = now_ms.checked_sub(answered)?;
    (has_options && age >= STALE_AFTER_MS).then_some(age / DAY_MS)
}

/// Kept under 160 characters so the model picker shows it inline.
pub(crate) fn warning_text(days: u64) -> String {
    format!(
        "Saved account models (like Fable) are {days} days old and \
         CLAUDE_CODE_OAUTH_TOKEN can't update them. Refresh the model list to reset them."
    )
}

#[cfg(test)]
mod tests;
