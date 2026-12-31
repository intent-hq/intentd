//! Prompt-cache lifetime per provider and model family
//! (intent-hq/intent#10787). The daemon serves
//! `contextUsage.cacheExpiresAt = updatedAt + lifetime` only when a provider's
//! exact cache TTL is known; providers with best-effort, undocumented, local,
//! or routed caches omit `cacheExpiresAt` / `cacheLifetimeMs` so clients show
//! no warm/countdown/expired state. Auto-compaction only runs where the known
//! lifetime is at least [`AUTO_COMPACT_MIN_LIFETIME`].

use std::time::Duration;

use crate::config::base_provider_id;

/// A model id for the E2E-only `mock` provider that gets a 60-minute cache,
/// so end-to-end tests cover auto-compaction; every other mock model gets a
/// 5-minute test cache.
pub const MOCK_LONG_CACHE_MODEL: &str = "long-cache";

/// Mock models (end-to-end tests only) compacted between turns with the
/// Claude and the Codex threshold; no other mock model is.
pub const MOCK_TURN_COMPACT_CLAUDE_MODEL: &str = "turn-compact-claude";
pub const MOCK_TURN_COMPACT_CODEX_MODEL: &str = "turn-compact-codex";

/// Which between-turn compaction threshold a provider uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnCompactFamily {
    Claude,
    Codex,
}

/// The between-turn compaction family of `provider` / `model`, or `None` for
/// a provider the daemon does not compact between turns.
#[must_use]
pub fn turn_compact_family(provider: &str, model: Option<&str>) -> Option<TurnCompactFamily> {
    match (base_provider_id(provider), model) {
        ("claude-code", _) | ("mock", Some(MOCK_TURN_COMPACT_CLAUDE_MODEL)) => {
            Some(TurnCompactFamily::Claude)
        }
        ("codex", _) | ("mock", Some(MOCK_TURN_COMPACT_CODEX_MODEL)) => {
            Some(TurnCompactFamily::Codex)
        }
        _ => None,
    }
}

/// Auto-compaction runs only for known lifetimes of at least this long: with a
/// short cache, "shortly before expiry" means right after every turn.
pub const AUTO_COMPACT_MIN_LIFETIME: Duration = Duration::from_secs(30 * 60);

/// One table row: a base provider id and a model-id prefix (`""` matches
/// any model). `None` means the provider has no guaranteed/known exact TTL.
struct Entry {
    provider: &'static str,
    model_prefix: &'static str,
    lifetime: Option<Duration>,
}

const fn minutes(m: u64) -> Duration {
    Duration::from_secs(m * 60)
}

/// The first matching row wins, so list specific prefixes before `""`.
/// Providers without a known exact TTL resolve to `None` so the daemon omits
/// `cacheExpiresAt` / `cacheLifetimeMs` on the wire.
const TABLE: &[Entry] = &[
    // Claude Code writes 1-hour cache entries (API-key users can get 5 min).
    Entry {
        provider: "claude-code",
        model_prefix: "",
        lifetime: Some(minutes(60)),
    },
    // OpenAI in-memory retention is best-effort (5-10 min, up to 1 h off-peak);
    // Codex CLI does not report whether 30m/12h/24h extended retention applies.
    Entry {
        provider: "codex",
        model_prefix: "gpt-",
        lifetime: None,
    },
    // Gemini implicit caching is best-effort (RAM + up to 12h SSD / 24h cap)
    // with no guaranteed countdown.
    Entry {
        provider: "antigravity",
        model_prefix: "gemini-",
        lifetime: None,
    },
    // xAI documents no fixed TTL (automatic best-effort in memory).
    Entry {
        provider: "grok",
        model_prefix: "grok-",
        lifetime: None,
    },
    // DeepSeek's distributed disk cache is best-effort ("hours to days").
    Entry {
        provider: "dsh",
        model_prefix: "deepseek-",
        lifetime: None,
    },
    // Local KV cache is memory-evicted, not time-based.
    Entry {
        provider: "unsloth",
        model_prefix: "",
        lifetime: None,
    },
    // Routers do not report which upstream vendor rule applied.
    Entry {
        provider: "pi",
        model_prefix: "",
        lifetime: None,
    },
    Entry {
        provider: "opencode",
        model_prefix: "",
        lifetime: None,
    },
    Entry {
        provider: "droid",
        model_prefix: "",
        lifetime: None,
    },
    Entry {
        provider: "cursor",
        model_prefix: "",
        lifetime: None,
    },
    Entry {
        provider: "auggie",
        model_prefix: "",
        lifetime: None,
    },
    // The E2E-only mock provider (needs MOCK_AGENT_SCRIPT_PATH).
    Entry {
        provider: "mock",
        model_prefix: MOCK_LONG_CACHE_MODEL,
        lifetime: Some(minutes(60)),
    },
    Entry {
        provider: "mock",
        model_prefix: "",
        lifetime: Some(minutes(5)),
    },
    // Hidden provider; its adapter was not available to audit.
    Entry {
        provider: "cortex",
        model_prefix: "",
        lifetime: None,
    },
];

/// The known prompt-cache lifetime for `provider` (a registered id or a profile
/// reference) running `model` (the effective model id, if known), or `None`
/// when the provider's exact TTL is unknown or best-effort.
#[must_use]
pub fn cache_lifetime(provider: &str, model: Option<&str>) -> Option<Duration> {
    let base = base_provider_id(provider);
    let model = model.unwrap_or("").to_ascii_lowercase();
    TABLE
        .iter()
        .find(|e| e.provider == base && model.starts_with(e.model_prefix))
        .and_then(|e| e.lifetime)
}

/// Whether auto-compaction may run for this provider and model.
#[must_use]
pub fn auto_compact_eligible(provider: &str, model: Option<&str>) -> bool {
    cache_lifetime(provider, model).is_some_and(|lifetime| lifetime >= AUTO_COMPACT_MIN_LIFETIME)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_table_entry_resolves() {
        let cases: &[(&str, Option<&str>, Option<u64>)] = &[
            ("claude-code", Some("claude-opus-5-5[1m]"), Some(60)),
            ("claude-code", None, Some(60)),
            ("codex", Some("gpt-5.5"), None),
            ("antigravity", Some("gemini-3.8-flash"), None),
            ("grok", Some("grok-code-2"), None),
            ("dsh", Some("deepseek-v4"), None),
            ("unsloth", Some("qwen3"), None),
            ("pi", Some("claude-sonnet-5"), None),
            ("opencode", Some("anthropic/claude-sonnet-5"), None),
            ("droid", Some("claude-opus-5"), None),
            ("cursor", Some("auto"), None),
            ("auggie", Some("sonnet5"), None),
            ("cortex", Some("claude-sonnet-5"), None),
            ("mock", Some(MOCK_LONG_CACHE_MODEL), Some(60)),
            ("mock", Some("default"), Some(5)),
        ];
        for (provider, model, want) in cases {
            assert_eq!(
                cache_lifetime(provider, *model),
                want.map(minutes),
                "{provider} {model:?}"
            );
        }
        assert_eq!(TABLE.len(), cases.len() - 1, "a table row has no case");
    }

    #[test]
    fn unknown_provider_or_model_family_returns_none() {
        assert_eq!(cache_lifetime("future-provider", None), None);
        assert_eq!(cache_lifetime("codex", Some("o9")), None);
        assert_eq!(cache_lifetime("antigravity", None), None);
    }

    #[test]
    fn profile_references_use_the_base_provider_row() {
        assert_eq!(cache_lifetime("claude-code@work", None), Some(minutes(60)));
        assert_eq!(
            cache_lifetime("antigravity@work", Some("gemini-4-neon")),
            None
        );
    }

    #[test]
    fn only_known_long_caches_are_auto_compact_eligible() {
        assert!(auto_compact_eligible(
            "claude-code",
            Some("claude-opus-5-5")
        ));
        for p in ["codex", "antigravity", "pi", "opencode", "droid", "unsloth"] {
            assert!(!auto_compact_eligible(p, None), "{p}");
        }
        assert!(!auto_compact_eligible("mock", Some("default")));
        assert!(auto_compact_eligible("mock", Some(MOCK_LONG_CACHE_MODEL)));
    }
}
