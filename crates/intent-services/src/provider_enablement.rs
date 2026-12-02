//! Whether a provider is turned on: the one rule every launch gate, a
//! machine's capabilities report and `host.executionContext.enabledProviderIds`
//! share (PROTOCOL §5.12 "Effective provider enablement").

use std::collections::BTreeMap;

use intent_core::settings_file::SettingsFile;
use intent_providers::ProviderConfig;

/// The settings that decide provider enablement. Built only from a whole
/// [`SettingsFile`], so no caller can judge the map without the default
/// provider that turns an unset entry on.
#[derive(Debug, Clone, Copy)]
pub struct ProviderEnablement<'a> {
    saved: Option<&'a BTreeMap<String, bool>>,
    default_provider: Option<&'a str>,
}

impl<'a> ProviderEnablement<'a> {
    #[must_use]
    pub fn of(settings: &'a SettingsFile) -> Self {
        Self {
            saved: settings.providers.enabled.as_ref(),
            default_provider: settings.model.default_provider.as_deref(),
        }
    }

    /// No saved map: every provider on.
    #[cfg(test)]
    pub(crate) const ALL_ON: ProviderEnablement<'static> = ProviderEnablement {
        saved: None,
        default_provider: None,
    };

    #[cfg(test)]
    pub(crate) fn saved_for_test(
        saved: &'a BTreeMap<String, bool>,
        default_provider: Option<&'a str>,
    ) -> Self {
        Self {
            saved: Some(saved),
            default_provider,
        }
    }

    /// Whether a registered provider that can be disabled is turned off.
    /// Unregistered ids are never disabled here; other gates reject them. A
    /// profile reference is judged by its base provider.
    #[must_use]
    pub fn is_disabled(&self, provider_id: &str) -> bool {
        intent_providers::find_provider(intent_providers::base_provider_id(provider_id))
            .is_some_and(|provider| !self.config_is_enabled(provider))
    }

    /// Every registered provider that is turned on, sorted and unique.
    #[must_use]
    pub fn enabled_provider_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = intent_providers::all_provider_ids()
            .into_iter()
            .filter(|id| !self.is_disabled(id))
            .map(str::to_owned)
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// The registered providers that are turned off, in registry order.
    #[must_use]
    pub fn disabled_provider_ids(&self) -> Vec<String> {
        intent_providers::all_provider_ids()
            .into_iter()
            .filter(|id| self.is_disabled(id))
            .map(str::to_owned)
            .collect()
    }

    pub(crate) fn config_is_enabled(&self, provider: &ProviderConfig) -> bool {
        if !provider.can_be_disabled {
            return true;
        }
        let Some(saved) = self.saved else {
            return true;
        };
        match saved.get(provider.id) {
            Some(&enabled) => enabled,
            None => self.default_provider.is_some_and(|default| {
                intent_providers::base_provider_id(default.trim()) == provider.id
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(enabled: Option<&[(&str, bool)]>, default: Option<&str>) -> SettingsFile {
        let mut s = SettingsFile::default();
        s.providers.enabled =
            enabled.map(|e| e.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect());
        s.model.default_provider = default.map(str::to_owned);
        s
    }

    #[test]
    fn no_saved_map_turns_every_provider_on() {
        let s = settings(None, None);
        let e = ProviderEnablement::of(&s);
        assert!(!e.is_disabled("codex"));
        assert!(!e.is_disabled("cursor"));
        assert_eq!(
            e.enabled_provider_ids().len(),
            intent_providers::all_provider_ids().len()
        );
        assert!(e.disabled_provider_ids().is_empty());
    }

    #[test]
    fn saved_map_turns_unset_providers_off_except_the_default() {
        let s = settings(Some(&[("claude-code", true)]), Some("codex"));
        let e = ProviderEnablement::of(&s);
        assert!(!e.is_disabled("claude-code"), "explicit true");
        assert!(!e.is_disabled("codex"), "unset default provider");
        assert!(e.is_disabled("cursor"), "unset, not the default");
        assert_eq!(e.enabled_provider_ids(), ["claude-code", "codex"]);
    }

    #[test]
    fn empty_saved_map_keeps_only_the_default() {
        let s = settings(Some(&[]), Some("codex"));
        assert_eq!(ProviderEnablement::of(&s).enabled_provider_ids(), ["codex"]);
        let s = settings(Some(&[]), None);
        assert!(ProviderEnablement::of(&s).enabled_provider_ids().is_empty());
    }

    #[test]
    fn explicit_false_turns_the_default_provider_off() {
        let s = settings(Some(&[("codex", false)]), Some("codex"));
        assert!(ProviderEnablement::of(&s).is_disabled("codex"));
    }

    #[test]
    fn a_profile_default_turns_its_base_provider_on() {
        let s = settings(Some(&[]), Some("claude-code@work"));
        let e = ProviderEnablement::of(&s);
        assert!(!e.is_disabled("claude-code"));
        assert!(
            !e.is_disabled("claude-code@other"),
            "profiles follow their base"
        );
        assert!(e.is_disabled("codex"));
    }

    #[test]
    fn unknown_ids_are_never_disabled_or_listed() {
        let s = settings(
            Some(&[("no-such-provider", true)]),
            Some("no-such-provider"),
        );
        let e = ProviderEnablement::of(&s);
        assert!(!e.is_disabled("no-such-provider"));
        assert!(e.enabled_provider_ids().is_empty());
    }

    #[test]
    fn providers_that_cannot_be_disabled_stay_on() {
        let mut provider = *intent_providers::find_provider("codex").unwrap();
        provider.can_be_disabled = false;
        let s = settings(Some(&[("codex", false)]), None);
        assert!(ProviderEnablement::of(&s).config_is_enabled(&provider));
    }
}
