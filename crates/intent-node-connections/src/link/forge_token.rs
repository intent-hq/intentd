//! The backend's GitHub token on its machines (nodeProtocol 15, monorepo
//! `docs/protocol/node-link.md` § Forge token on the machine).
//!
//! One resolved value serves every linked machine. Each connector sends it
//! in a `forgeToken` frame right after a bind, before anything else can
//! launch on that link, and again whenever [`ForgeTokens::refresh`] sees a
//! different value. Only a SHA-256 digest is compared, and nothing here logs
//! or renders the value.
//!
//! Where the value comes from is the domain's (`intent_svc_remote::forge_token`): a
//! [`Resolver`] and the state whose change calls for a fresh resolution.
//!
//! On a nodeProtocol 24 link it also hands over the backend's GitLab token
//! for its bound instance root (§ GitLab on the machine), from a
//! [`GitlabResolver`], with its own digest and confirmation.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::node_link::{
    ForgeToken, LinkFrame, LinkId, SecretValue, FORGE_HOST_GITHUB, GITLAB_FORGE_PROTOCOL,
};
use intent_core::BoxFuture;
use intent_node_link::NodeLink;
use sha2::Digest as _;
use tokio::sync::watch;
use tokio::time::Instant;
use zeroize::Zeroizing;

/// Resolves the token to hand out now: `None` when there is none or the
/// `sourceControl.github.exposeGitCredentialToChildren` gate is off.
pub type Resolver = Arc<dyn Fn() -> BoxFuture<'static, Option<Zeroizing<String>>> + Send + Sync>;

/// What the backend's GitLab side resolves: its bound instance root (as
/// [`ForgeToken::host`] carries it) and the token for it, `None` when there
/// is none or the `sourceControl.gitlab.shareTokenWithRemoteMachines` gate
/// is off.
pub struct GitlabValue {
    pub root: String,
    pub token: Option<Zeroizing<String>>,
}

/// Resolves the GitLab value to hand out now (nodeProtocol 24).
pub type GitlabResolver = Arc<dyn Fn() -> BoxFuture<'static, GitlabValue> + Send + Sync>;

/// The SHA-256 of a token, or of its absence (`None`).
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Digest(Option<[u8; 32]>);

/// The value the machines hold, with its digest.
#[derive(Clone, Default)]
pub struct Held {
    token: Option<SecretValue>,
    digest: Digest,
    /// The GitLab root and token, when a GitLab resolver is configured.
    gitlab: Option<HeldGitlab>,
}

/// [`Held::gitlab`]: the digest covers the root and the token.
#[derive(Clone)]
struct HeldGitlab {
    root: String,
    token: Option<SecretValue>,
    digest: Digest,
}

impl Held {
    /// The frame that hands this value (or its absence) to a machine.
    #[must_use]
    pub fn frame(&self) -> LinkFrame {
        LinkFrame::ForgeToken(ForgeToken {
            request_id: LinkId::new_v4(),
            host: FORGE_HOST_GITHUB.to_owned(),
            token: self.token.clone(),
        })
    }

    /// The frame that hands the GitLab value (or its absence) to a
    /// machine on a nodeProtocol 24 link; `None` without a GitLab resolver.
    #[must_use]
    pub fn gitlab_frame(&self) -> Option<LinkFrame> {
        self.gitlab.as_ref().map(|gitlab| {
            LinkFrame::ForgeToken(ForgeToken {
                request_id: LinkId::new_v4(),
                host: gitlab.root.clone(),
                token: gitlab.token.clone(),
            })
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Held {
    /// The held token.
    #[must_use]
    pub fn frame_token(&self) -> Option<&SecretValue> {
        self.token.as_ref()
    }

    /// The held GitLab root and token.
    #[must_use]
    pub fn gitlab_value(&self) -> Option<(&str, Option<&SecretValue>)> {
        self.gitlab
            .as_ref()
            .map(|gitlab| (gitlab.root.as_str(), gitlab.token.as_ref()))
    }
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Held")
            .field("held", &self.token.is_some())
            .field(
                "gitlab",
                &self.gitlab.as_ref().map(|gitlab| gitlab.token.is_some()),
            )
            .finish_non_exhaustive()
    }
}

/// See the module docs.
pub struct ForgeTokens {
    resolver: Resolver,
    gitlab: Option<GitlabResolver>,
    held: watch::Sender<Held>,
    /// One resolution at a time, so an older one never overwrites a newer.
    refreshing: tokio::sync::Mutex<()>,
    watching: AtomicBool,
}

impl ForgeTokens {
    pub fn new(resolver: Resolver) -> Self {
        Self {
            resolver,
            gitlab: None,
            held: watch::channel(Held::default()).0,
            refreshing: tokio::sync::Mutex::new(()),
            watching: AtomicBool::new(false),
        }
    }

    /// Also hand out the backend's GitLab token (nodeProtocol 24).
    #[must_use]
    pub fn with_gitlab(mut self, resolver: GitlabResolver) -> Self {
        self.gitlab = Some(resolver);
        self
    }

    /// Follow the held value: a connector's serving loop sends each change.
    pub fn subscribe(&self) -> watch::Receiver<Held> {
        self.held.subscribe()
    }

    /// Resolve the token again; `true` when the held value changed. Every
    /// resolution wakes the linked connectors, so one whose machine has not
    /// confirmed the value sends it again.
    pub async fn refresh(&self) -> bool {
        let _one = self.refreshing.lock().await;
        let token = (self.resolver)().await;
        let digest = Digest(
            token
                .as_ref()
                .map(|token| sha2::Sha256::digest(token.as_bytes()).into()),
        );
        let gitlab = match &self.gitlab {
            Some(resolver) => {
                let value = resolver().await;
                let digest = Digest(value.token.as_ref().map(|token| {
                    let mut hash = sha2::Sha256::new();
                    hash.update(value.root.as_bytes());
                    hash.update([0]);
                    hash.update(token.as_bytes());
                    hash.finalize().into()
                }));
                Some(HeldGitlab {
                    root: value.root,
                    token: value.token.map(SecretValue::from),
                    digest,
                })
            }
            None => None,
        };
        let mut changed = false;
        self.held.send_modify(|held| {
            if held.digest != digest {
                changed = true;
                held.token = token.map(SecretValue::from);
                held.digest = digest;
            }
            let gitlab_digest = |gitlab: &Option<HeldGitlab>| gitlab.as_ref().map(|g| g.digest);
            if gitlab_digest(&held.gitlab) != gitlab_digest(&gitlab) {
                changed = true;
                held.gitlab = gitlab;
            }
        });
        changed
    }

    /// [`Self::refresh`] on its own task, so a caller that stops waiting
    /// does not cancel it: its result still reaches every linked machine.
    pub fn refresh_in_background(self: &Arc<Self>) -> tokio::task::JoinHandle<bool> {
        let tokens = self.clone();
        intent_core::spawn_daemon(async move { tokens.refresh().await })
    }

    /// Start the rotation watcher once: while any machine is linked, it
    /// resolves again every `every`, and at once (within `check`) after
    /// `state` changes.
    pub fn watch_with<S: PartialEq + Send + 'static>(
        self: &Arc<Self>,
        state: impl Fn() -> S + Send + 'static,
        every: Duration,
        check: Duration,
    ) {
        if self.watching.swap(true, Ordering::SeqCst) {
            return;
        }
        let tokens = Arc::downgrade(self);
        intent_core::spawn_daemon(async move {
            let mut seen = state();
            let mut last = Instant::now();
            loop {
                tokio::time::sleep(check).await;
                let Some(tokens) = tokens.upgrade() else {
                    return;
                };
                if tokens.held.receiver_count() == 0 {
                    // No linked machine: each bind resolves afresh, and the
                    // period starts again at the next link.
                    seen = state();
                    last = Instant::now();
                    continue;
                }
                let now = state();
                if now != seen || last.elapsed() >= every {
                    seen = now;
                    last = Instant::now();
                    if tokens.refresh().await {
                        tracing::info!("remote machines: a forge token changed; sending it again");
                    }
                }
            }
        });
    }
}

/// The most frames a link waits for answers to.
const MAX_PENDING: usize = 8;

/// What one link's machine confirmed of one forge's value.
#[derive(Default)]
struct Slot {
    /// The digest the machine last answered `ok` for (`Some(None)`: the
    /// confirmed absence of a token).
    value: Option<Digest>,
    /// The newest frames sent and not yet answered, with the digest each
    /// carried; at most [`MAX_PENDING`], so a machine that never answers
    /// holds nothing.
    pending: VecDeque<(LinkId, Digest)>,
    /// The first frame sent on this bind, and whether it was answered.
    bind: Option<(LinkId, bool)>,
}

impl Slot {
    fn token(&self) -> bool {
        matches!(self.value, Some(Digest(Some(_))))
    }

    fn settled(&self) -> bool {
        self.value.is_some() || self.bind.is_some_and(|(_, answered)| answered)
    }

    fn answer(&mut self, request_id: LinkId, ok: bool) {
        if let Some((id, answered)) = &mut self.bind {
            if *id == request_id {
                *answered = true;
            }
        }
        if let Some(at) = self.pending.iter().position(|(id, _)| *id == request_id) {
            if let Some((_, digest)) = self.pending.remove(at) {
                if ok {
                    self.value = Some(digest);
                }
            }
        }
    }

    /// Record `frame` (carrying `digest`) as sent, unless the machine
    /// already confirmed that digest; `false` then.
    fn sending(&mut self, request_id: LinkId, digest: Digest) -> bool {
        if self.value == Some(digest) {
            return false;
        }
        if self.pending.len() == MAX_PENDING {
            self.pending.pop_front();
        }
        self.pending.push_back((request_id, digest));
        if self.bind.is_none() {
            self.bind = Some((request_id, false));
        }
        true
    }
}

/// What one link's machine confirmed (node-link.md § Forge token on the
/// machine, rule 3): a bind starts with nothing confirmed.
#[derive(Default)]
pub struct Confirmed {
    github: Slot,
    gitlab: Slot,
    /// The GitLab root each sent GitLab digest was for, newest last.
    gitlab_roots: VecDeque<(Digest, String)>,
}

impl Confirmed {
    /// Whether the machine confirmed a GitHub token (not `null`) on this
    /// link.
    #[must_use]
    pub fn token(&self) -> bool {
        self.github.token()
    }

    /// Whether this bind's first GitHub frame was answered, or the machine
    /// confirmed a value since: a launch that would carry `forge` stops
    /// waiting.
    #[must_use]
    pub fn settled(&self) -> bool {
        self.github.settled()
    }

    /// Whether the machine confirmed a GitLab token for instance `root` on
    /// this link (nodeProtocol 24).
    #[must_use]
    pub fn gitlab_token(&self, root: &str) -> bool {
        self.gitlab.token()
            && self.gitlab.value.is_some_and(|digest| {
                self.gitlab_roots
                    .iter()
                    .any(|(sent, sent_root)| *sent == digest && sent_root == root)
            })
    }

    /// [`Self::settled`] for the GitLab value.
    #[must_use]
    pub fn gitlab_settled(&self) -> bool {
        self.gitlab.settled()
    }

    /// Record the machine's answer to frame `request_id`.
    pub fn answer(&mut self, request_id: LinkId, ok: bool) {
        self.github.answer(request_id, ok);
        self.gitlab.answer(request_id, ok);
    }
}

/// Send `held` to the machine on `link` unless it already confirmed that
/// value; on a nodeProtocol 24 link, the GitLab value too. Never logs the
/// value.
pub async fn send(link: &NodeLink, held: &Held, confirmed: &Mutex<Confirmed>) {
    let mut frames = Vec::new();
    {
        let mut confirmed = crate::lock(confirmed);
        let frame = held.frame();
        if let LinkFrame::ForgeToken(forge) = &frame {
            if confirmed.github.sending(forge.request_id, held.digest) {
                frames.push(frame);
            }
        }
        if link.protocol() >= GITLAB_FORGE_PROTOCOL {
            if let (Some(gitlab), Some(frame)) = (&held.gitlab, held.gitlab_frame()) {
                if let LinkFrame::ForgeToken(forge) = &frame {
                    if confirmed.gitlab.sending(forge.request_id, gitlab.digest) {
                        if confirmed.gitlab_roots.len() == MAX_PENDING + 1 {
                            confirmed.gitlab_roots.pop_front();
                        }
                        confirmed
                            .gitlab_roots
                            .push_back((gitlab.digest, gitlab.root.clone()));
                        frames.push(frame);
                    }
                }
            }
        }
    }
    for frame in frames {
        if let Err(error) = link.send(&frame).await {
            tracing::warn!(%error, "remote machine: a forge token was not sent");
        }
    }
}

/// The next resolution of `forge`; never resolves without one (`None`, or
/// its sender gone).
pub async fn changed(forge: &mut Option<watch::Receiver<Held>>) -> Held {
    loop {
        match forge {
            Some(rx) => {
                if rx.changed().await.is_ok() {
                    return rx.borrow_and_update().clone();
                }
                *forge = None;
            }
            None => std::future::pending::<()>().await,
        }
    }
}
