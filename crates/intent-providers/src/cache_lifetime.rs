//! Prompt-cache lifetime per provider and model family
//! (intent-hq/intent#10787). The daemon serves
//! `contextUsage.cacheExpiresAt = updatedAt + lifetime`; clients warn before a
//! user send re-sends a large context whose cache has expired, and
//! auto-compaction only runs where the lifetime is at least
//! [`AUTO_COMPACT_MIN_LIFETIME`]. The values are estimates from the provider
//! audit in the intent-hq/intent#10787 workspace notes.

use std::time::Duration;

use crate::config::base_provider_id;

/// Lifetime for a provider or model with no table entry.
pub const DEFAULT_CACHE_LIFETIME: Duration = Duration::from_secs(5 * 60);

/// A model id for the E2E-only `mock` provider that gets a 60-minute cache,
/// so end-to-end tests cover auto-compaction; every other mock model keeps
/// the 5-minute default.
pub const MOCK_LONG_CACHE_MODEL: &str = "long-cache";

/// Auto-compaction runs only for lifetimes of at least this long: with a
/// short cache, "shortly before expiry" means right after every turn.
pub const AUTO_COMPACT_MIN_LIFETIME: Duration = Duration::from_secs(30 * 60);

/// One table row: a base provider id and a model-id prefix (`""` matches
/// any model).
struct Entry {
    provider: &'static str,
    model_prefix: &'static str,
    lifetime: Duration,
}

const fn minutes(m: u64) -> Duration {
    Duration::from_secs(m * 60)
}

/// The first matching row wins, so list specific prefixes before `""`.
/// Rows at the default value are kept so a measured value replaces one row.
const TABLE: &[Entry] = &[
    // Claude Code writes 1-hour cache entries (API-key users can get 5 min).
    Entry {
        provider: "claude-code",
        model_prefix: "",
        lifetime: minutes(60),
    },
    // OpenAI in-memory retention is minutes; codex does not report 24 h use.
    Entry {
        provider: "codex",
        model_prefix: "gpt-",
        lifetime: minutes(5),
    },
    // Gemini implicit caching has no guaranteed lifetime.
    Entry {
        provider: "antigravity",
        model_prefix: "gemini-",
        lifetime: minutes(5),
    },
    // xAI documents no lifetime.
    Entry {
        provider: "grok",
        model_prefix: "grok-",
        lifetime: minutes(5),
    },
    // DeepSeek's disk cache has no documented lifetime.
    Entry {
        provider: "dsh",
        model_prefix: "deepseek-",
        lifetime: minutes(5),
    },
    // Routers do not report which vendor rule applied.
    Entry {
        provider: "pi",
        model_prefix: "",
        lifetime: minutes(5),
    },
    Entry {
        provider: "opencode",
        model_prefix: "",
        lifetime: minutes(5),
    },
    Entry {
        provider: "unsloth",
        model_prefix: "",
        lifetime: minutes(5),
    },
    Entry {
        provider: "droid",
        model_prefix: "",
        lifetime: minutes(5),
    },
    Entry {
        provider: "cursor",
        model_prefix: "",
        lifetime: minutes(5),
    },
    Entry {
        provider: "auggie",
        model_prefix: "",
        lifetime: minutes(5),
    },
    // The E2E-only mock provider (needs MOCK_AGENT_SCRIPT_PATH).
    Entry {
        provider: "mock",
        model_prefix: MOCK_LONG_CACHE_MODEL,
        lifetime: minutes(60),
    },
    // Hidden provider; its adapter was not available to audit.
    Entry {
        provider: "cortex",
        model_prefix: "",
        lifetime: minutes(5),
    },
];

/// The prompt-cache lifetime for `provider` (a registered id or a profile
/// reference) running `model` (the effective model id, if known).
#[must_use]
pub fn cache_lifetime(provider: &str, model: Option<&str>) -> Duration {
    let base = base_provider_id(provider);
    let model = model.unwrap_or("").to_ascii_lowercase();
    TABLE
        .iter()
        .find(|e| e.provider == base && model.starts_with(e.model_prefix))
        .map_or(DEFAULT_CACHE_LIFETIME, |e| e.lifetime)
}

/// Whether auto-compaction may run for this provider and model.
#[must_use]
pub fn auto_compact_eligible(provider: &str, model: Option<&str>) -> bool {
    cache_lifetime(provider, model) >= AUTO_COMPACT_MIN_LIFETIME
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_table_entry_resolves() {
        let cases: &[(&str, Option<&str>, u64)] = &[
            ("claude-code", Some("claude-opus-5-5[1m]"), 60),
            ("claude-code", None, 60),
            ("codex", Some("gpt-5.5"), 5),
            ("antigravity", Some("gemini-3.8-flash"), 5),
            ("grok", Some("grok-code-2"), 5),
            ("dsh", Some("deepseek-v4"), 5),
            ("pi", Some("claude-sonnet-5"), 5),
            ("opencode", Some("anthropic/claude-sonnet-5"), 5),
            ("unsloth", Some("qwen3"), 5),
            ("droid", Some("claude-opus-5"), 5),
            ("cursor", Some("auto"), 5),
            ("auggie", Some("sonnet5"), 5),
            ("cortex", Some("claude-sonnet-5"), 5),
            ("mock", Some(MOCK_LONG_CACHE_MODEL), 60),
        ];
        for (provider, model, want) in cases {
            assert_eq!(
                cache_lifetime(provider, *model),
                minutes(*want),
                "{provider} {model:?}"
            );
        }
        assert_eq!(TABLE.len(), cases.len() - 1, "a table row has no case");
    }

    #[test]
    fn unknown_provider_or_model_family_uses_the_default() {
        assert_eq!(cache_lifetime("mock", Some("x")), DEFAULT_CACHE_LIFETIME);
        assert_eq!(
            cache_lifetime("future-provider", None),
            DEFAULT_CACHE_LIFETIME
        );
        assert_eq!(cache_lifetime("codex", Some("o9")), DEFAULT_CACHE_LIFETIME);
    }

    #[test]
    fn profile_references_use_the_base_provider_row() {
        assert_eq!(cache_lifetime("claude-code@work", None), minutes(60));
    }

    #[test]
    fn only_claude_code_is_auto_compact_eligible() {
        assert!(auto_compact_eligible(
            "claude-code",
            Some("claude-opus-5-5")
        ));
        for p in ["codex", "antigravity", "pi", "opencode", "droid", "mock"] {
            assert!(!auto_compact_eligible(p, None), "{p}");
        }
        assert!(!auto_compact_eligible("mock", Some("default")));
        assert!(auto_compact_eligible("mock", Some(MOCK_LONG_CACHE_MODEL)));
    }
}
