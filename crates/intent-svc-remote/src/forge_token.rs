//! The backend's forge tokens on its machines, domain side: the daemon's own
//! GitHub credential behind its gate, its GitLab token for the bound
//! instance behind its own (nodeProtocol 24), and the settings whose change
//! calls for a fresh resolution. The tokens themselves are the link's
//! ([`crate::link::forge_token`]).

use std::sync::Arc;
use std::time::Duration;

use intent_services::feature_api::Services;
use zeroize::Zeroizing;

use crate::link::forge_token::{ForgeTokens, GitlabValue};

/// The daemon's own GitHub credential, behind its gate.
pub(crate) fn for_services(svc: &Services) -> ForgeTokens {
    let registry = svc.settings_registry();
    let secrets = svc.secret_source();
    let github = {
        let registry = registry.clone();
        let secrets = secrets.clone();
        Arc::new(move || -> intent_core::BoxFuture<'static, _> {
            let registry = registry.clone();
            let secrets = secrets.clone();
            Box::pin(async move {
                intent_services::github_git_credential(registry.as_deref(), &secrets)
                    .await
                    .map(|(_, token)| Zeroizing::new(token))
            })
        })
    };
    ForgeTokens::new(github).with_gitlab(Arc::new(move || {
        let registry = registry.clone();
        let secrets = secrets.clone();
        Box::pin(async move {
            let (root, token) =
                intent_services::gitlab_machine_token(registry.as_deref(), &secrets).await;
            GitlabValue {
                root,
                token: token.map(Zeroizing::new),
            }
        })
    }))
}

/// Start `tokens`' rotation watcher once: while any machine is linked, it
/// resolves again every `every`, and at once (within `check`) after a
/// GitHub connect, revoke or token edit, or a change of the gate.
pub(crate) fn watch(tokens: &Arc<ForgeTokens>, svc: &Services, every: Duration, check: Duration) {
    let svc = svc.clone();
    tokens.watch_with(
        move || {
            let registry = svc.settings_registry();
            let gate = intent_services::feature_api::execution_call::expose_git_credential(
                registry.as_deref(),
            );
            // A GitLab connect writes the bound host; the gate and the
            // instance are settings. A refreshed token shows within `every`.
            let gitlab = registry.map(|r| {
                let gitlab = r.snapshot().effective.source_control.gitlab.clone();
                (
                    gitlab.host,
                    gitlab.instance_base_url,
                    gitlab.share_token_with_remote_machines,
                )
            });
            (
                intent_services::github_credential_generation(),
                gate,
                gitlab,
            )
        },
        every,
        check,
    );
}
