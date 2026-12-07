//! The backend's GitHub token on its machines (nodeProtocol 15): sent right
//! after every bind, before any launch on it; sent again on each change and
//! as `null` once there is none; never sent again once the machine confirmed
//! it, and again at the next check when it did not.

use std::sync::atomic::{AtomicU64, Ordering};

use intent_core::node_link::{
    ForgeTokenReply, LinkId, SecretOutcome, FORGE_HOST_GITHUB, FORGE_TOKEN_INVALID,
};
use zeroize::Zeroizing;

use super::*;
use crate::link::forge_token::{ForgeTokens, GitlabValue};

/// Tokens resolved from `value`, as the daemon's credential would be.
fn tokens(value: &Arc<Mutex<Option<String>>>) -> Arc<ForgeTokens> {
    let value = value.clone();
    Arc::new(ForgeTokens::new(Arc::new(move || {
        let token = value.lock().unwrap().clone().map(Zeroizing::new);
        Box::pin(async move { token })
    })))
}

fn set(value: &Arc<Mutex<Option<String>>>, token: Option<&str>) {
    *value.lock().unwrap() = token.map(str::to_owned);
}

/// The next `forgeToken` frame's request id and token; a launch before it
/// fails.
async fn next_token(link: &mut NodeEnd) -> (LinkId, Option<String>) {
    link.expect(|frame| match frame {
        LinkFrame::ForgeToken(forge) => {
            assert_eq!(forge.host, FORGE_HOST_GITHUB);
            Some((
                forge.request_id,
                forge.token.map(|token| token.expose().to_owned()),
            ))
        }
        LinkFrame::Launch(_) => panic!("a launch went out before the token"),
        _ => None,
    })
    .await
}

/// Answer frame `request_id` as the machine.
async fn answer(link: &NodeEnd, request_id: LinkId, outcome: SecretOutcome) {
    link.link
        .send(&LinkFrame::ForgeTokenReply(ForgeTokenReply {
            request_id,
            outcome,
            error: (outcome == SecretOutcome::Failed).then(|| FORGE_TOKEN_INVALID.to_owned()),
        }))
        .await
        .unwrap();
}

/// The next token sent, confirmed by the machine.
async fn confirmed_token(link: &mut NodeEnd, node: &RemoteNode) -> Option<String> {
    let (request_id, token) = next_token(link).await;
    answer(link, request_id, SecretOutcome::Ok).await;
    let want = token.is_some();
    tokio::time::timeout(wait(), async {
        while node.shared_ref().forge_token_confirmed() != want {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the answer is recorded");
    token
}

#[tokio::test]
async fn a_refresh_reports_only_a_changed_value() {
    let value = Arc::new(Mutex::new(None));
    let tokens = tokens(&value);
    assert!(!tokens.refresh().await, "nothing to nothing");
    set(&value, Some("t-1"));
    assert!(tokens.refresh().await);
    assert!(!tokens.refresh().await, "the same value again");
    set(&value, Some("t-2"));
    assert!(tokens.refresh().await);
    set(&value, None);
    assert!(tokens.refresh().await, "removal");
    assert!(!tokens.refresh().await);
    assert!(!format!("{:?}", *tokens.subscribe().borrow()).contains("t-"));
}

#[tokio::test]
async fn the_token_goes_out_after_every_bind_before_a_launch_and_on_each_change() {
    let backend = Backend::new().await;
    let mut machine = backend.machine().await;
    backend.expose(&mut machine).await.shutdown();
    let value = Arc::new(Mutex::new(Some("t-1".to_owned())));
    let forge = tokens(&value);
    let node = RemoteNode::start(
        backend.store().clone(),
        backend.target(&machine).await,
        tuning(),
        None,
        Some(forge.clone()),
    )
    .await
    .unwrap();
    let agent = AgentId::new();
    let launching = {
        let node = node.clone();
        let command = stop_acks::launch_of(&agent);
        tokio::spawn(async move { node.launch(command).await.map(|_| ()) })
    };
    let mut link = machine.accept().await;
    assert_eq!(
        confirmed_token(&mut link, &node).await.as_deref(),
        Some("t-1")
    );
    link.expect(|frame| matches!(frame, LinkFrame::Launch(_)).then_some(()))
        .await;
    launching.await.unwrap().unwrap();

    // A confirmed value is never sent again: the next frame is the change.
    assert!(!forge.refresh().await);
    set(&value, Some("t-2"));
    assert!(forge.refresh().await);
    let (request_id, token) = next_token(&mut link).await;
    assert_eq!(token.as_deref(), Some("t-2"));
    // A refused value stays unconfirmed: the next check sends it again.
    answer(&link, request_id, SecretOutcome::Failed).await;
    assert!(!forge.refresh().await);
    assert_eq!(
        confirmed_token(&mut link, &node).await.as_deref(),
        Some("t-2")
    );
    // A removal goes out as `null`.
    set(&value, None);
    assert!(forge.refresh().await);
    assert_eq!(confirmed_token(&mut link, &node).await, None);

    // A new bind starts unconfirmed, resolves afresh and sends the value
    // first.
    set(&value, Some("t-3"));
    machine.stop().await;
    machine.restart().await;
    node.connect().await.unwrap();
    let mut again = machine.accept().await;
    assert!(again.hello.binding.generation > link.hello.binding.generation);
    assert!(!node.shared_ref().forge_token_confirmed());
    assert_eq!(
        confirmed_token(&mut again, &node).await.as_deref(),
        Some("t-3")
    );
    node.shutdown();
}

/// The watcher resolves again on a change of its state (a GitHub connect,
/// revoke or gate change) and on its period, only while a machine is
/// linked.
#[tokio::test]
async fn the_watcher_follows_credential_changes_while_a_machine_is_linked() {
    let value = Arc::new(Mutex::new(Some("t-1".to_owned())));
    let forge = tokens(&value);
    let generation = Arc::new(AtomicU64::new(0));
    let state = {
        let generation = generation.clone();
        move || generation.load(Ordering::SeqCst)
    };
    forge.watch_with(state, Duration::from_secs(3600), Duration::from_millis(10));
    let mut linked = forge.subscribe();
    // Bump the state until the watcher resolves again (its first look may
    // already have seen a bump).
    let bump_until_changed = |rx: &tokio::sync::watch::Receiver<crate::link::forge_token::Held>| {
        let mut rx = rx.clone();
        let generation = generation.clone();
        async move {
            tokio::time::timeout(wait(), async {
                loop {
                    generation.fetch_add(1, Ordering::SeqCst);
                    // fixed-deadline: allow — a retry step; the outer wait() is the hang guard
                    if tokio::time::timeout(Duration::from_millis(200), rx.changed())
                        .await
                        .is_ok()
                    {
                        return;
                    }
                }
            })
            .await
            .expect("the watcher resolved again");
        }
    };
    bump_until_changed(&linked).await;
    linked.borrow_and_update();

    // An unchanged state leaves an external change for the period.
    set(&value, Some("t-2"));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!linked.has_changed().unwrap());
    bump_until_changed(&linked).await;
}

/// The gate off (`sourceControl.github.exposeGitCredentialToChildren =
/// false`) resolves no token, whatever the host has, so machines get
/// `null`.
#[tokio::test]
async fn the_gate_off_hands_out_no_token() {
    let config = tempfile::TempDir::new().unwrap();
    let path = config.path().join("config.toml");
    std::fs::write(
        &path,
        "[sourceControl.github]\nexposeGitCredentialToChildren = false\n",
    )
    .unwrap();
    let registry = Arc::new(SettingsRegistry::load(path).unwrap());
    let tmp = TempDb::new();
    let services =
        Services::new(Store::open(&tmp.path).await.unwrap()).with_settings_registry(registry);
    let forge = Arc::new(crate::forge_token::for_services(&services));
    let held = forge.subscribe();
    forge.refresh().await;
    assert!(held.borrow().frame_token().is_none());
}

/// With `sourceControl.gitlab.shareTokenWithRemoteMachines = false` the
/// GitLab side is `null` for the configured root, even with a token stored.
#[tokio::test]
async fn the_gitlab_gate_off_hands_out_no_gitlab_token() {
    use intent_core::SecretStore as _;
    let config = tempfile::TempDir::new().unwrap();
    let path = config.path().join("config.toml");
    std::fs::write(
        &path,
        "[sourceControl.gitlab]\nhost = \"GitLab.Acme.Test\"\nshareTokenWithRemoteMachines = false\n",
    )
    .unwrap();
    let registry = SettingsRegistry::load(path).unwrap();
    let store = intent_core::InMemorySecretStore::default();
    store
        .store("sourceControl.gitlab.token", "glpat-gateOffFixture")
        .unwrap();
    let secrets: intent_core::SharedSecretStore = Arc::new(store);
    let (root, token) = intent_services::gitlab_machine_token(Some(&registry), &secrets).await;
    assert_eq!(root, "gitlab.acme.test");
    assert!(token.is_none());
}

/// Tokens with a GitLab side resolved from `gitlab` (root, token).
fn with_gitlab(
    github: &Arc<Mutex<Option<String>>>,
    gitlab: &Arc<Mutex<(String, Option<String>)>>,
) -> Arc<ForgeTokens> {
    let github = github.clone();
    let gitlab = gitlab.clone();
    Arc::new(
        ForgeTokens::new(Arc::new(move || {
            let token = github.lock().unwrap().clone().map(Zeroizing::new);
            Box::pin(async move { token })
        }))
        .with_gitlab(Arc::new(move || {
            let (root, token) = gitlab.lock().unwrap().clone();
            Box::pin(async move {
                GitlabValue {
                    root,
                    token: token.map(Zeroizing::new),
                }
            })
        })),
    )
}

/// The GitLab value (nodeProtocol 24) changes with its token and with its
/// root, and is never rendered.
#[tokio::test]
async fn a_gitlab_refresh_reports_a_new_token_or_root() {
    let github = Arc::new(Mutex::new(None));
    let gitlab = Arc::new(Mutex::new(("gitlab.com".to_owned(), None)));
    let tokens = with_gitlab(&github, &gitlab);
    // The first resolution learns the root, so a `null` for it can go out.
    assert!(tokens.refresh().await, "the root is new");
    assert!(!tokens.refresh().await, "nothing to nothing");
    gitlab.lock().unwrap().1 = Some("glpat-1".into());
    assert!(tokens.refresh().await);
    assert!(!tokens.refresh().await);
    gitlab.lock().unwrap().0 = "gitlab.acme.test".into();
    assert!(tokens.refresh().await, "a new root");
    let held = tokens.subscribe().borrow().clone();
    assert_eq!(
        held.gitlab_value()
            .map(|(root, token)| (root.to_owned(), token.map(|t| t.expose().to_owned()))),
        Some(("gitlab.acme.test".to_owned(), Some("glpat-1".to_owned())))
    );
    assert!(!format!("{held:?}").contains("glpat"));
    gitlab.lock().unwrap().1 = None;
    assert!(tokens.refresh().await, "removal");
}

/// On a protocol 24 bind the GitLab frame follows the GitHub one, and its
/// confirmation is per root.
#[tokio::test]
async fn the_gitlab_token_goes_out_after_the_github_one_and_is_confirmed_per_root() {
    let backend = Backend::new().await;
    let mut machine = backend.machine().await;
    backend.expose(&mut machine).await.shutdown();
    let github = Arc::new(Mutex::new(Some("t-1".to_owned())));
    let gitlab = Arc::new(Mutex::new((
        "gitlab.com".to_owned(),
        Some("glpat-1".to_owned()),
    )));
    let forge = with_gitlab(&github, &gitlab);
    let node = RemoteNode::start(
        backend.store().clone(),
        backend.target(&machine).await,
        tuning(),
        None,
        Some(forge.clone()),
    )
    .await
    .unwrap();
    node.connect().await.unwrap();
    let mut link = machine.accept().await;
    assert!(link.link.protocol() >= intent_core::node_link::GITLAB_FORGE_PROTOCOL);
    let mut frames = Vec::new();
    while frames.len() < 2 {
        let frame = link
            .expect(|frame| match frame {
                LinkFrame::ForgeToken(forge) => Some(forge),
                _ => None,
            })
            .await;
        frames.push(frame);
    }
    assert_eq!(frames[0].host, FORGE_HOST_GITHUB);
    assert_eq!(frames[1].host, "gitlab.com");
    assert_eq!(
        frames[1]
            .token
            .as_ref()
            .map(|t| t.expose().to_owned())
            .as_deref(),
        Some("glpat-1")
    );
    answer(&link, frames[1].request_id, SecretOutcome::Ok).await;
    tokio::time::timeout(wait(), async {
        while !node.shared_ref().gitlab_token_confirmed("gitlab.com") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the GitLab answer is recorded");
    assert!(!node.shared_ref().gitlab_token_confirmed("gitlab.acme.test"));
    assert!(
        !node.shared_ref().forge_token_confirmed(),
        "GitHub's is unanswered"
    );

    // A new root goes out on its own.
    gitlab.lock().unwrap().0 = "gitlab.acme.test".into();
    assert!(forge.refresh().await);
    let next = link
        .expect(|frame| match frame {
            LinkFrame::ForgeToken(forge) if forge.host != FORGE_HOST_GITHUB => Some(forge),
            _ => None,
        })
        .await;
    assert_eq!(next.host, "gitlab.acme.test");
    node.shutdown();
}
