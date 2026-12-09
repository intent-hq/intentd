//! Unattended resumes (the startup sweep, forced after an update restart, and
//! the wake sweep) leave an agent on a disabled or signed-out provider
//! pending instead of re-running it (intent-hq/intent#8478): re-running it
//! can only fail again, and that failure wakes the parent with a stale alert.
//! The harness's default provider is `auggie`, the provider in the report.

use std::time::Duration;

use intent_core::events::AGENT_UPDATED;
use intent_core::{now_iso, AgentId, WorkspaceId};
use intent_store::Store;
use serde_json::json;
use tokio::time::timeout;

use super::tests::{
    create_agent, setup, setup_with_bus, test_registry_with_default_provider, workspace, TempDb,
};
use crate::test_support::fixtures::EnvGuard;
use crate::{Services, SubscriptionFilter};

/// Restores the seeded verdict to cached-unknown on drop, so a panicking test
/// cannot leave a hard-false verdict in the process-wide cache.
struct AuthSeedReset(&'static str);
impl Drop for AuthSeedReset {
    fn drop(&mut self) {
        crate::provider_auth::seed_auth_verdict_for_tests(self.0, None);
    }
}

async fn interrupted_agent(svc: &Services, ws: &WorkspaceId) -> AgentId {
    let id = create_agent(svc, ws, "Interrupted on auggie").await;
    svc.store
        .insert_interrupted_agent(&id, ws, "active", &now_iso())
        .await
        .unwrap();
    id
}

async fn user_messages(svc: &Services, id: &AgentId) -> usize {
    svc.store
        .get_agent_messages(id, None)
        .await
        .unwrap()
        .iter()
        .filter(|m| m.role == "user")
        .count()
}

#[intent_test_macros::daemon_test]
async fn startup_resume_leaves_signed_out_provider_pending() {
    let _env = EnvGuard::apply(&[]);
    let _reset = AuthSeedReset("auggie");
    let (_t, svc, ws, bus) = setup_with_bus().await;
    let id = interrupted_agent(&svc, &ws).await;
    crate::provider_auth::seed_auth_verdict_for_tests("auggie", Some(false));
    let mut sub = bus.subscribe(SubscriptionFilter {
        event_types: vec![AGENT_UPDATED.to_string()],
        ..Default::default()
    });

    assert_eq!(svc.seed_startup_agent_resume_jobs().await.unwrap(), 1);
    let hold_reason = svc
        .unattended_resume_hold(&id)
        .await
        .expect("a signed-out provider must be held");
    assert!(
        hold_reason.contains(&intent_providers::login_command("auggie")),
        "names the login remedy: {hold_reason}"
    );
    let runner = svc
        .spawn_agent_resume_job_runner_for_test()
        .expect("owner runner");
    // The reservation hid the row from `agent.listInterrupted`; this update is
    // what makes a window that listed during the sweep show it again.
    let batch = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        sub.recv(),
    )
    .await
    .expect("the held agent must publish a recovery-failed update")
    .expect("subscription closed");
    assert_eq!(batch[0].workspace_id, ws);
    assert_eq!(batch[0].data["agentId"].as_str(), Some(id.0.as_str()));
    assert_eq!(batch[0].data["startupRecoveryFailed"], json!(true));
    assert!(
        svc.store
            .job_rows_exist(crate::agent_resume_job::AGENT_RESUME_JOB, &[id.0.as_str()])
            .await
            .unwrap()
            .is_empty(),
        "the agent.resume row is cleared before startupRecoveryFailed"
    );
    assert!(
        svc.store
            .get_interrupted_agent(&id)
            .await
            .unwrap()
            .is_some(),
        "the row stays pending for a manual retry"
    );
    assert_eq!(
        user_messages(&svc, &id).await,
        0,
        "no continuation is delivered to the held agent"
    );
    runner.abort();
    let _ = runner.await;
}

#[intent_test_macros::daemon_test]
async fn startup_resume_leaves_disabled_provider_pending() {
    let _env = EnvGuard::apply(&[]);
    let _reset = AuthSeedReset("auggie");
    let (_t, svc, ws) = setup().await;
    let id = interrupted_agent(&svc, &ws).await;
    crate::provider_auth::seed_auth_verdict_for_tests("auggie", Some(true));
    svc.settings_registry()
        .expect("registry")
        .apply(&[("providers.enabled".into(), json!({ "auggie": false }))])
        .expect("disable auggie");

    assert_eq!(svc.seed_startup_agent_resume_jobs().await.unwrap(), 1);
    let hold_reason = svc
        .unattended_resume_hold(&id)
        .await
        .expect("a disabled provider must not be resumed unattended");
    assert!(
        hold_reason.contains("is not enabled"),
        "names the disabled provider: {hold_reason}"
    );
    let runner = svc
        .spawn_agent_resume_job_runner_for_test()
        .expect("owner runner");
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if svc
                    .store
                    .job_rows_exist(crate::agent_resume_job::AGENT_RESUME_JOB, &[id.0.as_str()])
                    .await
                    .unwrap()
                    .is_empty()
                {
                    break;
                }
                // timing-guard: poll until the `agent.resume` job finishes
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("agent.resume job finishes");
    assert!(svc
        .store
        .get_interrupted_agent(&id)
        .await
        .unwrap()
        .is_some());
    runner.abort();
    let _ = runner.await;
}

/// Only an explicit signed-out verdict holds: signed in and unknown (an
/// inconclusive probe) both let the unattended resume proceed.
#[intent_test_macros::daemon_test]
async fn unattended_resume_hold_is_permissive_unless_signed_out() {
    let _env = EnvGuard::apply(&[]);
    let _reset = AuthSeedReset("auggie");
    let (_t, svc, ws) = setup().await;
    let id = interrupted_agent(&svc, &ws).await;

    crate::provider_auth::seed_auth_verdict_for_tests("auggie", Some(true));
    assert_eq!(svc.unattended_resume_hold(&id).await, None, "signed in");
    crate::provider_auth::seed_auth_verdict_for_tests("auggie", None);
    assert_eq!(svc.unattended_resume_hold(&id).await, None, "unknown");
    crate::provider_auth::seed_auth_verdict_for_tests("auggie", Some(false));
    assert!(
        svc.unattended_resume_hold(&id).await.is_some(),
        "signed out holds"
    );
    assert_eq!(
        svc.unattended_resume_hold(&AgentId::from("agent-missing"))
            .await,
        None,
        "an unreadable session never holds"
    );
}

#[intent_test_macros::daemon_test]
async fn wake_resume_skips_signed_out_provider() {
    let _env = EnvGuard::apply(&[]);
    let _reset = AuthSeedReset("auggie");
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.unwrap();
    let svc = Services::new_isolated(store)
        .with_settings_registry(test_registry_with_default_provider(&tmp));
    let id = create_agent(&svc, &ws, "Suspended on auggie").await;
    svc.store
        .set_acp_session_id(&ws, &id, "suspend-session")
        .await
        .unwrap();
    svc.store
        .insert_interrupted_agent_with_reason(
            &id,
            &ws,
            "active",
            &now_iso(),
            Some("system_suspend"),
        )
        .await
        .unwrap();
    crate::provider_auth::seed_auth_verdict_for_tests("auggie", Some(false));

    assert_eq!(svc.resume_suspend_interrupted_agents().await, 0);
    assert!(
        svc.store
            .get_interrupted_agent(&id)
            .await
            .unwrap()
            .is_some(),
        "the row stays pending for a manual retry"
    );
    assert_eq!(user_messages(&svc, &id).await, 0);
}

/// A legacy row (NULL provider) is checked on the provider its resume will
/// actually spawn: `pin_legacy_session_provider` repairs it onto its last
/// committed turn's provider, not today's default.
async fn legacy_interrupted_agent(
    svc: &Services,
    ws: &WorkspaceId,
    id: &str,
    last_turn: &str,
) -> AgentId {
    let id = AgentId::from(id);
    let mut session = crate::test_support::fixtures::session(&id, ws);
    session.provider = None;
    svc.store.insert_agent_session(&session).await.unwrap();
    svc.store
        .set_agent_session_last_turn_model(ws, &id, None, last_turn)
        .await
        .unwrap();
    svc.store
        .insert_interrupted_agent(&id, ws, "active", &now_iso())
        .await
        .unwrap();
    id
}

#[intent_test_macros::daemon_test]
async fn legacy_row_is_held_on_its_last_turn_provider_not_the_default() {
    let _env = EnvGuard::apply(&[]);
    let _reset = (AuthSeedReset("auggie"), AuthSeedReset("codex"));
    let (_t, svc, ws) = setup().await;
    svc.settings_registry()
        .expect("registry")
        .apply(&[("model.defaultProvider".into(), json!("codex"))])
        .expect("default to codex");
    let id = legacy_interrupted_agent(&svc, &ws, "agent-legacy-auggie", "auggie").await;
    crate::provider_auth::seed_auth_verdict_for_tests("auggie", Some(false));
    crate::provider_auth::seed_auth_verdict_for_tests("codex", Some(true));

    let reason = svc
        .unattended_resume_hold(&id)
        .await
        .expect("the last-turn provider (auggie) is signed out");
    assert!(
        reason.contains("auggie"),
        "names the last-turn provider: {reason}"
    );
}

#[intent_test_macros::daemon_test]
async fn legacy_row_is_not_held_by_an_unrelated_signed_out_default() {
    let _env = EnvGuard::apply(&[]);
    let _reset = (AuthSeedReset("auggie"), AuthSeedReset("codex"));
    let (_t, svc, ws) = setup().await;
    let id = legacy_interrupted_agent(&svc, &ws, "agent-legacy-codex", "codex").await;
    crate::provider_auth::seed_auth_verdict_for_tests("auggie", Some(false));
    crate::provider_auth::seed_auth_verdict_for_tests("codex", Some(true));

    assert_eq!(
        svc.unattended_resume_hold(&id).await,
        None,
        "the signed-out default (auggie) is not the provider this row resumes on"
    );
}
