//! Stale account-model warning for Claude Code catalogs.
//!
//! Claude Code lists account models (such as Fable) from a server answer it
//! saves in `.claude.json` (`additionalModelOptionsCache`, stamped
//! `additionalModelOptionsAnsweredAt`). It refreshes that answer only under a
//! full sign-in: a `CLAUDE_CODE_OAUTH_TOKEN` token lacks the profile scope and
//! the refresh is skipped with a 403, so the saved list never changes and the
//! catalog keeps offering superseded models.

use std::ffi::OsString;
use std::path::PathBuf;

/// How old the saved answer may get before the catalog warns.
pub(crate) const STALE_AFTER_MS: u64 = 14 * 24 * 60 * 60 * 1000;

const DAY_MS: u64 = 24 * 60 * 60 * 1000;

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
}

/// Whole days since a non-empty saved answer, when at least [`STALE_AFTER_MS`].
pub(crate) fn stale_days(config: &str, now_ms: u64) -> Option<u64> {
    let config: serde_json::Value = serde_json::from_str(config).ok()?;
    let has_options = config
        .get("additionalModelOptionsCache")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|options| !options.is_empty());
    let answered = config
        .get("additionalModelOptionsAnsweredAt")
        .and_then(serde_json::Value::as_u64)?;
    let age = now_ms.checked_sub(answered)?;
    (has_options && age >= STALE_AFTER_MS).then_some(age / DAY_MS)
}

/// Kept under 160 characters so the model picker shows it inline.
pub(crate) fn warning_text(days: u64) -> String {
    format!(
        "Account models (like Fable) last updated {days} days ago; \
         CLAUDE_CODE_OAUTH_TOKEN can't refresh them. Run claude without it and /login."
    )
}

#[cfg(test)]
mod tests;
