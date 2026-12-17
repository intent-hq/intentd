//! Port of the Claude Code ACP adapter's model-name resolution
//! (`resolveModelPreference` in `@agentclientprotocol/claude-agent-acp`
//! `dist/session-model.js`, mirrored at 0.118.1; a drift test fails when the
//! adapter pin moves), used by the unknown-model guard (intent-hq/intent#7121).
//! The adapter applies a caller's model through `session/set_config_option`
//! and resolves it against its picker rows with these tiers: `best` → `opus`
//! redirect (unless an entry's value is literally the preference), exact /
//! canonical id or display name, whole-word containment (version- and
//! context-lane compatible), then gateway-normalized whole-word token coverage
//! (`opusplan` → `opus`, `claude`/`best`/`default` ignored, preferring the
//! matching context lane). For preferences without a family version, the fuzzy
//! tiers pick the row with the newest family version rather than the first.
//! intentd's cached catalog rows are the picker options and never carry the
//! adapter's private `resolvedModel` metadata, so the `resolvedModel` tier is
//! omitted — the adapter's own fallback pass over its option list works the
//! same way.

use std::cmp::Ordering;
use std::collections::HashSet;

/// One picker row: the option value (catalog `id`), display name and
/// description.
pub(crate) struct ModelOption<'a> {
    pub(crate) value: &'a str,
    pub(crate) display_name: &'a str,
    pub(crate) description: &'a str,
}

fn is_word(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// Byte offset where a trailing `-(\d+m)` suffix starts, if present.
///
/// Every index is guarded before use: an all-digit id such as `123m` walks
/// the digit scan down to offset 0, which must return `None`, never compute
/// `0 - 1` (intent-hq/intent#7121 review).
fn trailing_dash_hint(s: &str) -> Option<usize> {
    let b = s.as_bytes();
    let (&last, rest) = b.split_last()?;
    if !last.eq_ignore_ascii_case(&b'm') {
        return None;
    }
    let digits = rest.iter().rev().take_while(|c| c.is_ascii_digit()).count();
    if digits == 0 {
        return None;
    }
    let dash = rest.len().checked_sub(digits + 1)?;
    (rest[dash] == b'-').then_some(dash)
}

/// `canonicalizeModelId`: trim, lowercase, `-1m` suffix → `[1m]`.
fn canonicalize(value: &str) -> String {
    let lower = value.trim().to_lowercase();
    match trailing_dash_hint(&lower) {
        Some(at) => format!("{}[{}]", &lower[..at], &lower[at + 1..]),
        None => lower,
    }
}

/// Trailing `[\d+m]` hint of an already-lowercased string.
fn trailing_bracket_hint(lower: &str) -> Option<&str> {
    let inner = lower.strip_suffix(']')?;
    let open = inner.rfind('[')?;
    let hint = &inner[open + 1..];
    let digits = hint.strip_suffix('m')?;
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then_some(hint)
}

/// `contextHintOf`.
fn context_hint_of(value: &str) -> Option<String> {
    trailing_bracket_hint(&canonicalize(value)).map(str::to_string)
}

/// `stripContextHints`: drop every `[\d+m]` and a trailing `-\d+m`.
fn strip_context_hints(value: &str) -> String {
    let b = value.as_bytes();
    let mut out = String::with_capacity(value.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'[' {
            let mut j = i + 1;
            while j < b.len() && b[j].is_ascii_digit() {
                j += 1;
            }
            if j > i + 1 && j + 1 < b.len() && b[j].eq_ignore_ascii_case(&b'm') && b[j + 1] == b']'
            {
                i = j + 2;
                continue;
            }
        }
        let ch = value[i..].chars().next().expect("char boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    match trailing_dash_hint(&out) {
        Some(at) => out[..at].to_string(),
        None => out,
    }
}

/// `extractModelFamilyVersion`: first `\b(\d+)(?:[-.](\d+))?\b` → `a` / `a.b`.
fn family_version(value: &str) -> Option<String> {
    let s = strip_context_hints(value);
    let b = s.as_bytes();
    let digits_end = |mut k: usize| {
        while k < b.len() && b[k].is_ascii_digit() {
            k += 1;
        }
        k
    };
    for i in 0..b.len() {
        if !b[i].is_ascii_digit() || (i > 0 && is_word(b[i - 1])) {
            continue;
        }
        let j = digits_end(i);
        if j + 1 < b.len() && (b[j] == b'-' || b[j] == b'.') && b[j + 1].is_ascii_digit() {
            let k = digits_end(j + 1);
            if k == b.len() || !is_word(b[k]) {
                return Some(format!("{}.{}", &s[i..j], &s[j + 1..k]));
            }
        }
        if j == b.len() || !is_word(b[j]) {
            return Some(s[i..j].to_string());
        }
    }
    None
}

/// `modelVersionsCompatible`.
fn versions_compatible(preference: &str, candidate: &ModelOption<'_>) -> bool {
    let Some(preferred) = family_version(preference) else {
        return true;
    };
    family_version(candidate.value)
        .or_else(|| family_version(candidate.display_name))
        .or_else(|| family_version(candidate.description))
        .is_none_or(|v| v == preferred)
}

/// `modelWords`: lowercase split on `[^a-z0-9]+`, dropping empties.
fn model_words(value: &str) -> Vec<String> {
    value
        .to_lowercase()
        .split(|c: char| !(c.is_ascii_lowercase() || c.is_ascii_digit()))
        .filter(|w| !w.is_empty())
        .map(str::to_string)
        .collect()
}

/// `containsWords`: whether `needle`'s words appear contiguously in `haystack`'s words.
fn contains_words(haystack: &str, needle: &str) -> bool {
    let words = model_words(haystack);
    let wanted = model_words(needle);
    !wanted.is_empty() && words.windows(wanted.len()).any(|w| w == wanted.as_slice())
}

/// Strip a trailing `:[a-z][a-z0-9-]*$` variant suffix (`:batch`, `:free`).
fn strip_variant_suffix(s: &str) -> &str {
    let Some(colon) = s.rfind(':') else {
        return s;
    };
    let Some((&first, rest)) = s.as_bytes()[colon + 1..].split_first() else {
        return s;
    };
    if first.is_ascii_lowercase()
        && rest
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
    {
        &s[..colon]
    } else {
        s
    }
}

/// Replace `(?<=\d)\.(?=\d)` with `-`.
fn replace_digit_dots(s: &str) -> String {
    let mut bytes = s.as_bytes().to_vec();
    for i in 1..bytes.len().saturating_sub(1) {
        if bytes[i] == b'.' && bytes[i - 1].is_ascii_digit() && bytes[i + 1].is_ascii_digit() {
            bytes[i] = b'-';
        }
    }
    String::from_utf8(bytes).expect("ASCII dot-to-dash preserves valid UTF-8")
}

/// Strip a trailing `/@.*$/` suffix (JS `.` does not match line terminators).
fn strip_at_suffix(s: &str) -> &str {
    let line_start = s
        .rfind(['\n', '\r', '\u{2028}', '\u{2029}'])
        .map_or(0, |i| {
            i + s[i..].chars().next().expect("char boundary").len_utf8()
        });
    match s[line_start..].find('@') {
        Some(rel) => &s[..line_start + rel],
        None => s,
    }
}

/// Strip a trailing `-v\d+(?::\d+)?$` suffix (`-v1:0`, `-v2`).
fn strip_bedrock_version_suffix(s: &str) -> &str {
    let b = s.as_bytes();
    let tail_digits = b.iter().rev().take_while(|c| c.is_ascii_digit()).count();
    if tail_digits == 0 {
        return s;
    }
    let before_tail = b.len() - tail_digits;
    if before_tail >= 2 && b[before_tail - 2] == b'-' && b[before_tail - 1] == b'v' {
        return &s[..before_tail - 2];
    }
    if before_tail >= 1 && b[before_tail - 1] == b':' {
        let prefix = &b[..before_tail - 1];
        let major_digits = prefix
            .iter()
            .rev()
            .take_while(|c| c.is_ascii_digit())
            .count();
        if major_digits > 0 {
            let before_major = prefix.len() - major_digits;
            if before_major >= 2
                && prefix[before_major - 2] == b'-'
                && prefix[before_major - 1] == b'v'
            {
                return &s[..before_major - 2];
            }
        }
    }
    s
}

/// Strip a trailing `-\d{8}$` date suffix.
fn strip_date_suffix(s: &str) -> &str {
    let b = s.as_bytes();
    if b.len() >= 9 && b[b.len() - 9] == b'-' && b[b.len() - 8..].iter().all(u8::is_ascii_digit) {
        &s[..b.len() - 9]
    } else {
        s
    }
}

/// `normalizeModelId`: strip provider prefixes, `:variant`, dotted versions,
/// `@...`, `-vN[:M]`, `-fast`, 8-digit dates, and context hints.
fn normalize_model_id(value: &str) -> String {
    let lower = strip_context_hints(&value.trim().to_lowercase());
    let s = match lower.rfind("anthropic.") {
        Some(pos) => &lower[pos + "anthropic.".len()..],
        None => lower.as_str(),
    };
    let s = s.strip_prefix("anthropic/").unwrap_or(s);
    let s = strip_variant_suffix(s);
    let dotted = replace_digit_dots(s);
    let s = strip_at_suffix(&dotted);
    let s = strip_bedrock_version_suffix(s);
    let s = s.strip_suffix("-fast").unwrap_or(s);
    strip_date_suffix(s).to_string()
}

/// `withoutGatewaySpelling`: strip `/^(?:[^/]+\/)+(?=claude-)/` and `/-latest$/`.
fn without_gateway_spelling(id: &str) -> &str {
    let mut pos = 0;
    let mut best = None;
    while let Some(rel) = id[pos..].find('/') {
        if rel == 0 {
            break;
        }
        pos += rel + 1;
        if id[pos..].starts_with("claude-") {
            best = Some(pos);
        }
    }
    let stripped = best.map_or(id, |cut| &id[cut..]);
    stripped.strip_suffix("-latest").unwrap_or(stripped)
}

/// `modelPreferenceTokens`.
fn model_preference_tokens(preference: &str) -> Vec<String> {
    let normalized = normalize_model_id(preference);
    model_words(without_gateway_spelling(&normalized))
        .into_iter()
        .map(|t| {
            if t == "opusplan" {
                "opus".to_string()
            } else {
                t
            }
        })
        .filter(|t| {
            t.bytes().any(|b| b.is_ascii_lowercase())
                && !matches!(t.as_str(), "claude" | "best" | "default")
        })
        .collect()
}

/// `modelCoversTokens`: every token appears as a whole word of value or display name.
fn model_covers_tokens(model: &ModelOption<'_>, tokens: &[String]) -> bool {
    if tokens.is_empty() {
        return false;
    }
    let words: HashSet<String> = model_words(&format!("{} {}", model.value, model.display_name))
        .into_iter()
        .collect();
    tokens.iter().all(|t| words.contains(t))
}

/// `familyVersionOf`: `/^claude-([a-z]+)-(\d+)(?:-(\d{1,2}))?(?![\d.])/` → `(major, minor)`.
///
/// `major` uses `f64` to match JS `Number(...)` without overflowing on
/// adversarial digit strings.
fn family_version_of(id: &str) -> Option<(f64, u8)> {
    let lower = id.to_lowercase();
    let rest = lower.strip_prefix("claude-")?;
    let b = rest.as_bytes();
    let family_len = b.iter().take_while(|c| c.is_ascii_lowercase()).count();
    if family_len == 0 || b.get(family_len) != Some(&b'-') {
        return None;
    }
    let major_start = family_len + 1;
    let major_len = b[major_start..]
        .iter()
        .take_while(|c| c.is_ascii_digit())
        .count();
    if major_len == 0 {
        return None;
    }
    let after_major = major_start + major_len;
    let major: f64 = rest[major_start..after_major].parse().ok()?;
    let mut minor = 0u8;
    let mut end = after_major;
    if b.get(after_major) == Some(&b'-') {
        let minor_start = after_major + 1;
        let minor_len = b[minor_start..]
            .iter()
            .take_while(|c| c.is_ascii_digit())
            .count();
        if (1..=2).contains(&minor_len) && !matches!(b.get(minor_start + minor_len), Some(b'.')) {
            minor = rest[minor_start..minor_start + minor_len].parse().ok()?;
            end = minor_start + minor_len;
        }
    }
    if matches!(b.get(end), Some(c) if c.is_ascii_digit() || *c == b'.') {
        return None;
    }
    Some((major, minor))
}

/// `newestModel`: row running the highest `(major, minor)` version, keeping the
/// first on ties and ranking unknown versions below any known one.
fn newest_model(models: &[ModelOption<'_>], indices: &[usize]) -> Option<usize> {
    let mut newest: Option<usize> = None;
    let mut newest_version: Option<(f64, u8)> = None;
    for &idx in indices {
        let version = family_version_of(&normalize_model_id(models[idx].value));
        let newer = newest.is_none()
            || match (version, newest_version) {
                (Some(_), None) => true,
                (Some((maj, min)), Some((nmaj, nmin))) => match maj.total_cmp(&nmaj) {
                    Ordering::Greater => true,
                    Ordering::Equal => min > nmin,
                    Ordering::Less => false,
                },
                (None, _) => false,
            };
        if newer {
            newest = Some(idx);
            newest_version = version;
        }
    }
    newest
}

/// `resolveModelPreference`: the index of the row the adapter would select
/// for `preference`, or `None` when it would reject the value.
pub(crate) fn resolve_model_preference(
    models: &[ModelOption<'_>],
    preference: &str,
) -> Option<usize> {
    let trimmed = preference.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lower = trimmed.to_lowercase();
    if strip_context_hints(&lower) == "best" && !models.iter().any(|m| m.value == trimmed) {
        return resolve_model_preference(models, "opus");
    }
    let canonical = canonicalize(trimmed);
    if let Some(i) = models.iter().position(|m| {
        m.value == trimmed
            || canonicalize(m.value) == canonical
            || m.display_name.to_lowercase() == lower
    }) {
        return Some(i);
    }
    let preference_hint = context_hint_of(trimmed);
    let tokens = model_preference_tokens(trimmed);
    let unversioned = family_version(trimmed).is_none();
    let pick = |rows: &[usize]| -> Option<usize> {
        if unversioned {
            newest_model(models, rows)
        } else {
            rows.first().copied()
        }
    };
    let includes_matches: Vec<usize> = models
        .iter()
        .enumerate()
        .filter(|(_, m)| {
            versions_compatible(trimmed, m)
                && context_hint_of(m.value) == preference_hint
                && (contains_words(m.value, trimmed)
                    || contains_words(m.display_name, trimmed)
                    || (contains_words(trimmed, m.value) && model_covers_tokens(m, &tokens)))
        })
        .map(|(i, _)| i)
        .collect();
    if let Some(i) = pick(&includes_matches) {
        return Some(i);
    }
    let candidates: Vec<usize> = models
        .iter()
        .enumerate()
        .filter(|(_, m)| versions_compatible(trimmed, m) && model_covers_tokens(m, &tokens))
        .map(|(i, _)| i)
        .collect();
    let hint_candidates: Vec<usize> = candidates
        .iter()
        .copied()
        .filter(|&i| context_hint_of(models[i].value) == preference_hint)
        .collect();
    pick(&hint_candidates).or_else(|| pick(&candidates))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opt<'a>(value: &'a str, name: &'a str, description: &'a str) -> ModelOption<'a> {
        ModelOption {
            value,
            display_name: name,
            description,
        }
    }

    fn picker() -> Vec<ModelOption<'static>> {
        vec![
            opt("opus[1m]", "Opus", "Opus 4.8 with 1M context"),
            opt("claude-fable-5[1m]", "Fable", "Fable 5 · Most capable"),
            opt("sonnet", "Sonnet", "Sonnet 5 · Efficient for routine tasks"),
            opt("haiku", "Haiku", "Haiku 4.5 · Fastest for quick answers"),
        ]
    }

    fn resolved(models: &[ModelOption<'_>], pref: &str) -> Option<String> {
        resolve_model_preference(models, pref).map(|i| models[i].value.to_string())
    }

    /// The claude-agent-acp release whose `resolveModelPreference` this
    /// module mirrors.
    const MIRRORED_CLAUDE_AGENT_ACP_VERSION: &str = "0.118.1";

    /// Drift guard: the port mirrors one adapter release. When the
    /// claude-agent-acp pin moves, re-read the new adapter's
    /// `dist/session-model.js` `resolveModelPreference` (and its helpers),
    /// port any change here, re-run the cross-check against the adapter, then
    /// bump [`MIRRORED_CLAUDE_AGENT_ACP_VERSION`].
    #[test]
    fn port_tracks_the_pinned_adapter_version() {
        assert_eq!(
            intent_providers::CLAUDE_AGENT_ACP_VERSION,
            MIRRORED_CLAUDE_AGENT_ACP_VERSION,
            "the claude-agent-acp pin moved: re-check model_preference.rs against the new \
             adapter's resolveModelPreference before bumping MIRRORED_CLAUDE_AGENT_ACP_VERSION"
        );
    }

    // Expected values below were cross-checked by running the pinned
    // adapter's own `resolveModelPreference` (claude-agent-acp 0.118.1) via
    // Node on the same inputs.
    #[test]
    fn helpers_match_the_adapter_regexes() {
        assert_eq!(canonicalize(" Opus-1M "), "opus[1m]");
        assert_eq!(canonicalize("sonnet"), "sonnet");
        assert_eq!(context_hint_of("claude-opus-4-6-1m").as_deref(), Some("1m"));
        assert_eq!(context_hint_of("opus[1m]").as_deref(), Some("1m"));
        assert_eq!(context_hint_of("opus"), None);
        assert_eq!(strip_context_hints("opus[1M] x-1m"), "opus x");
        assert_eq!(family_version("claude-sonnet-4-5").as_deref(), Some("4.5"));
        assert_eq!(
            family_version("claude-haiku-4-5-20251001").as_deref(),
            Some("4.5")
        );
        assert_eq!(family_version("sonnet4.5").as_deref(), Some("5"));
        assert_eq!(
            family_version("Opus 4.8 with 1M context").as_deref(),
            Some("4.8")
        );
        assert_eq!(family_version("opus[1m]"), None);
        assert_eq!(
            normalize_model_id("anthropic/claude-opus-5.5:batch[1m]"),
            "claude-opus-5-5"
        );
        assert_eq!(
            normalize_model_id("us.anthropic.claude-sonnet-4-5-20250929-v1:0"),
            "claude-sonnet-4-5"
        );
        assert_eq!(normalize_model_id("anthropic/openai/gpt-5"), "openai/gpt-5");
        assert_eq!(
            without_gateway_spelling("vertex_ai/claude-3-5-haiku-latest"),
            "claude-3-5-haiku"
        );
        assert_eq!(
            without_gateway_spelling("publishers/anthropic/models/claude-opus-4-5"),
            "claude-opus-4-5"
        );
        assert_eq!(
            without_gateway_spelling("a/claude-1/claude-sonnet-5"),
            "claude-sonnet-5"
        );
        assert_eq!(
            without_gateway_spelling("/claude-sonnet-5"),
            "/claude-sonnet-5"
        );
        assert_eq!(
            without_gateway_spelling("a//claude-sonnet-5"),
            "a//claude-sonnet-5"
        );
        assert_eq!(model_preference_tokens("Claude-Opusplan[1m]"), ["opus"]);
        assert_eq!(
            model_preference_tokens("us.anthropic.claude-sonnet-4-5-v1:0"),
            ["sonnet"]
        );
        assert_eq!(family_version_of("claude-fable-5-1"), Some((5.0, 1)));
        assert_eq!(
            family_version_of("claude-haiku-4-5-20251001"),
            Some((4.0, 5))
        );
        assert_eq!(family_version_of("claude-opus-4-20251001"), Some((4.0, 0)));
        assert_eq!(family_version_of("claude-opus-4-12"), Some((4.0, 12)));
        assert_eq!(family_version_of("claude-opus-4-5.1"), Some((4.0, 0)));
        assert_eq!(family_version_of("claude-opus-4.5"), None);
    }

    #[test]
    fn resolves_aliases_full_ids_and_family_names() {
        let aliases = [
            opt("opus[1m]", "Opus", ""),
            opt("sonnet", "Sonnet", ""),
            opt("haiku", "Haiku", ""),
        ];
        for (pref, want) in [
            ("sonnet", "sonnet"),
            ("Sonnet", "sonnet"),
            ("opus[1m]", "opus[1m]"),
            ("opus-1m", "opus[1m]"),
            ("opus", "opus[1m]"),
            ("opusplan", "opus[1m]"),
            ("best", "opus[1m]"),
            ("best[1m]", "opus[1m]"),
            ("best-1m", "opus[1m]"),
            ("BEST", "opus[1m]"),
            ("claude-sonnet-4-5", "sonnet"),
            ("claude-opus-4-1", "opus[1m]"),
            ("claude-haiku-4-5-20251001", "haiku"),
            ("Claude-Opusplan[1m]", "opus[1m]"),
            ("us.anthropic.claude-sonnet-4-5-v1:0", "sonnet"),
            ("eu.anthropic.claude-opus-4-6-20251101-v2", "opus[1m]"),
            ("vertex_ai/claude-haiku-4-5@20251001", "haiku"),
            ("openrouter/anthropic/claude-sonnet-5-latest", "sonnet"),
            ("publishers/anthropic/models/claude-opus-4-5", "opus[1m]"),
            ("anthropic/claude-opus-5.5:batch[1m]", "opus[1m]"),
            ("claude-sonnet-5-fast", "sonnet"),
            ("claude-3-5-haiku-latest", "haiku"),
            ("a/claude-1/claude-sonnet-5", "sonnet"),
            ("/claude-sonnet-5", "sonnet"),
        ] {
            assert_eq!(resolved(&aliases, pref).as_deref(), Some(want), "{pref}");
        }
        assert_eq!(
            resolved(&picker(), "claude-haiku-4-5").as_deref(),
            Some("haiku")
        );
        assert_eq!(
            resolved(&picker(), "fable").as_deref(),
            Some("claude-fable-5[1m]")
        );
        assert_eq!(
            resolved(&picker(), "claude-opus-4.8:free[1m]").as_deref(),
            Some("opus[1m]")
        );
        assert_eq!(
            resolved(&picker(), "us.anthropic.claude-sonnet-5-v1:0").as_deref(),
            Some("sonnet")
        );
    }

    #[test]
    fn best_redirect_and_newest_version_selection() {
        let with_best = [opt("best", "Best", ""), opt("opus[1m]", "Opus", "")];
        assert_eq!(resolved(&with_best, "best").as_deref(), Some("best"));
        assert_eq!(resolved(&with_best, "BEST").as_deref(), Some("opus[1m]"));
        assert_eq!(
            resolved(&with_best, "best[1m]").as_deref(),
            Some("opus[1m]")
        );
        assert_eq!(resolved(&with_best, "best-1m").as_deref(), Some("opus[1m]"));

        let allowlist = [
            opt("claude-opus-4-5-20251101", "Opus 4.5", ""),
            opt("claude-opus-5-5", "Opus 5.5", ""),
            opt("claude-opus-5-1", "Opus 5.1", ""),
            opt("claude-sonnet-4-5-20250929", "Sonnet 4.5", ""),
            opt("claude-sonnet-5[1m]", "Sonnet 5 (1M)", ""),
            opt("claude-sonnet-5", "Sonnet 5", ""),
        ];
        for (pref, want) in [
            ("opus", "claude-opus-5-5"),
            ("opus[1m]", "claude-opus-5-5"),
            ("best", "claude-opus-5-5"),
            ("best[1m]", "claude-opus-5-5"),
            ("opusplan", "claude-opus-5-5"),
            ("claude-opus-4-5", "claude-opus-4-5-20251101"),
            ("claude-opus-5-1", "claude-opus-5-1"),
            ("sonnet", "claude-sonnet-5"),
            ("sonnet[1m]", "claude-sonnet-5[1m]"),
            ("sonnet-1m", "claude-sonnet-5[1m]"),
            ("claude-sonnet-5-1m", "claude-sonnet-5[1m]"),
            ("claude-sonnet-5", "claude-sonnet-5"),
            ("us.anthropic.claude-sonnet-5-v1:0", "claude-sonnet-5"),
        ] {
            assert_eq!(resolved(&allowlist, pref).as_deref(), Some(want), "{pref}");
        }

        // Unknown-version rows rank below known-version rows.
        let mixed = [
            opt("my-opus-model", "Opus Custom", ""),
            opt("claude-opus-4-5", "Opus 4.5", ""),
        ];
        assert_eq!(resolved(&mixed, "opus").as_deref(), Some("claude-opus-4-5"));
    }

    /// Adversarial ids must resolve or reject, never panic
    /// (intent-hq/intent#7121 review: `123m` underflowed the suffix scan).
    #[test]
    fn adversarial_inputs_never_panic() {
        let aliases = [
            opt("opus[1m]", "Opus", ""),
            opt("sonnet", "Sonnet", ""),
            opt("haiku", "Haiku", ""),
        ];
        for pref in [
            "123m",
            "123M",
            "1m",
            "m",
            "M",
            "",
            "-",
            "-m",
            "-1m",
            "1-m",
            "12345",
            "[1m]",
            "[]",
            "[m]",
            "[1m",
            "1m]",
            "a[1m]]",
            "é",
            "é1m",
            "ü-1m",
            "日本語",
            "sonnet-日本",
            "4-5",
            "4.5",
            "4-",
            ".5",
            "1.2.3",
            "claude-",
            "opus[1m]-1m",
            "x-0m",
            "--1m",
            "claude-opus-4-5@20250101\nextra",
            ":",
            ":a",
            "@",
            "/",
            "//claude-",
            "-v1:0",
            "-v:0",
            "-v1:",
        ] {
            let _ = resolve_model_preference(&aliases, pref);
            let _ = canonicalize(pref);
            let _ = context_hint_of(pref);
            let _ = strip_context_hints(pref);
            let _ = family_version(pref);
            let _ = normalize_model_id(pref);
            let _ = model_preference_tokens(pref);
            let _ = family_version_of(pref);
        }
        let long = "9".repeat(10_000) + "m";
        assert_eq!(resolve_model_preference(&aliases, &long), None);
        let huge_version = format!("claude-opus-{}", "9".repeat(400));
        assert!(family_version_of(&huge_version).is_some());
        assert_eq!(resolve_model_preference(&aliases, "123m"), None);
        assert_eq!(resolve_model_preference(&aliases, "123M"), None);
        // `1m` is a whole word of `opus[1m]` so it still resolves; `m` is no
        // longer a whole word in 0.118.1 so it is rejected.
        assert_eq!(resolved(&aliases, "1m").as_deref(), Some("opus[1m]"));
        assert_eq!(resolved(&aliases, "m"), None);
    }

    /// Deterministic property sweep: every string up to length 4 over an
    /// alphabet of the characters the parser branches on (digits, `m`, `-`,
    /// `.`, brackets, a letter, a multibyte char) resolves without panicking,
    /// both as a preference and as a catalog row.
    #[test]
    fn resolver_never_panics_on_short_strings() {
        let alphabet = ['1', '0', 'm', 'M', '-', '.', '[', ']', 'o', 'é'];
        let mut inputs = vec![String::new()];
        let mut frontier = vec![String::new()];
        for _ in 0..4 {
            let mut next = Vec::new();
            for prefix in &frontier {
                for c in alphabet {
                    let mut s = prefix.clone();
                    s.push(c);
                    next.push(s);
                }
            }
            inputs.extend(next.iter().cloned());
            frontier = next;
        }
        for input in &inputs {
            let rows = [opt(input, input, input), opt("sonnet", "Sonnet", "")];
            let _ = resolve_model_preference(&rows, input);
            let _ = resolve_model_preference(&rows, "sonnet");
        }
    }

    #[test]
    fn rejects_what_the_adapter_rejects() {
        let aliases = [
            opt("opus[1m]", "Opus", ""),
            opt("sonnet", "Sonnet", ""),
            opt("haiku", "Haiku", ""),
        ];
        for pref in [
            "no-such-model-xyz",
            "gpt-5",
            "",
            "  ",
            "default",
            "claude",
            "4-5",
            "legacy-model-q",
            "profile-only-model",
            // Whole-word matching and full token coverage (0.118.1).
            "son",
            "foo-sonnet",
            "opusplan-xyz",
            "not-a-model",
            "anthropic/openai/gpt-5",
            "a//claude-sonnet-5",
            "claude-sonnet-5@20250101\nextra",
        ] {
            assert_eq!(resolved(&aliases, pref), None, "{pref}");
        }
        let with_default = [
            opt("default", "Default (recommended)", ""),
            opt("opus[1m]", "Opus", ""),
            opt("sonnet", "Sonnet", ""),
        ];
        assert_eq!(resolved(&with_default, "a"), None);
        assert_eq!(resolved(&with_default, "son"), None);
        assert_eq!(
            resolved(&with_default, "recommended").as_deref(),
            Some("default")
        );
        // Version metadata disqualifies a different generation.
        assert_eq!(resolved(&picker(), "claude-sonnet-4-5"), None);
    }
}
