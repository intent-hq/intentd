//! The backend's GitHub token on this machine (nodeProtocol 15, node-link.md
//! § Forge token on the machine), and its GitLab token with the instance
//! root it is for (nodeProtocol 24, § GitLab on the machine): held in memory
//! only, never written to disk, and dropped on a new `headSession`, a
//! revoked credential, a machine restart or a `forgeToken` without a value.
//!
//! It also keeps the values the agents' journals mask (rule 10): the held
//! value and every value a live agent was spawned with. A value leaves that
//! set only when no live agent holds it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use zeroize::Zeroizing;

/// The longest token held.
const MAX_TOKEN_BYTES: usize = 16 * 1024;

/// See the module docs.
#[derive(Default)]
pub(super) struct ForgeToken {
    held: Mutex<Option<Zeroizing<String>>>,
    /// The GitLab instance root and its token (nodeProtocol 24).
    gitlab: Mutex<Option<(String, Zeroizing<String>)>>,
    /// Values live agents were spawned with, each with its count of agents.
    spawned: Mutex<Vec<(Zeroizing<String>, usize)>>,
    /// Bumped on every change of the masked values.
    version: AtomicU64,
}

impl ForgeToken {
    /// Hold `token`, or drop the held one with `None`.
    pub(super) fn set(&self, token: Option<Zeroizing<String>>) {
        *lock(&self.held) = token;
        self.version.fetch_add(1, Ordering::SeqCst);
    }

    /// Hold the GitLab token for instance `root`, replacing any held one
    /// (also another root's), or drop it with `None`.
    pub(super) fn set_gitlab(&self, held: Option<(String, Zeroizing<String>)>) {
        *lock(&self.gitlab) = held;
        self.version.fetch_add(1, Ordering::SeqCst);
    }

    /// Drop both tokens.
    pub(super) fn clear(&self) {
        *lock(&self.gitlab) = None;
        self.set(None);
    }

    /// The held GitLab instance root and a copy of its token.
    pub(super) fn gitlab(&self) -> Option<(String, Zeroizing<String>)> {
        lock(&self.gitlab).clone()
    }

    /// The token git's credential helper gets for HTTPS `host` (git's
    /// `host[:port]`): the GitHub one for `github.com`, the GitLab one for
    /// the authority of the held GitLab root, with the username to send.
    pub(super) fn credential(&self, host: &str) -> Option<(&'static str, Zeroizing<String>)> {
        if host.eq_ignore_ascii_case(intent_core::node_link::FORGE_HOST_GITHUB) {
            return self
                .get()
                .map(|token| (intent_git::auth::TOKEN_USERNAME, token));
        }
        let (root, token) = self.gitlab()?;
        intent_core::node_link::gitlab_root_authority(&root)
            .eq_ignore_ascii_case(host)
            .then_some((GITLAB_USERNAME, token))
    }

    /// A copy of the held token, wiped when dropped.
    pub(super) fn get(&self) -> Option<Zeroizing<String>> {
        lock(&self.held).clone()
    }

    /// The held tokens for an agent's spawn, each counted as held by that
    /// agent until the returned lease is dropped.
    pub(super) fn spawn(self: &Arc<Self>) -> Option<Spawned> {
        let github = self.get();
        let gitlab = self.gitlab();
        let tokens: Vec<Zeroizing<String>> = github
            .iter()
            .cloned()
            .chain(gitlab.iter().map(|(_, token)| token.clone()))
            .collect();
        if tokens.is_empty() {
            return None;
        }
        {
            let mut spawned = lock(&self.spawned);
            for token in &tokens {
                match spawned.iter_mut().find(|(held, _)| held == token) {
                    Some((_, count)) => *count += 1,
                    None => spawned.push((token.clone(), 1)),
                }
            }
        }
        self.version.fetch_add(1, Ordering::SeqCst);
        Some(Spawned {
            github,
            gitlab,
            lease: SpawnLease {
                owner: Arc::downgrade(self),
                tokens,
            },
        })
    }

    /// Changes whenever the masked values do.
    pub(super) fn version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    /// The values to mask now: the held one and every live agent's.
    pub(super) fn masked(&self) -> Vec<Zeroizing<String>> {
        let mut values: Vec<Zeroizing<String>> = lock(&self.spawned)
            .iter()
            .map(|(token, _)| token.clone())
            .collect();
        let held = self.get();
        let gitlab = self.gitlab().map(|(_, token)| token);
        for held in held.into_iter().chain(gitlab) {
            if !values.contains(&held) {
                values.push(held);
            }
        }
        values
    }

    /// Whether `token` may be held: not empty, at most 16 KiB, and no
    /// whitespace or control character (node-link.md § Forge token on the
    /// machine, rule 6).
    pub(super) fn usable(token: &str) -> bool {
        !token.is_empty()
            && token.len() <= MAX_TOKEN_BYTES
            && !token.chars().any(|c| c.is_whitespace() || c.is_control())
    }
}

impl std::fmt::Debug for ForgeToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForgeToken")
            .field("held", &lock(&self.held).is_some())
            .field("gitlab", &lock(&self.gitlab).is_some())
            .field("spawned", &lock(&self.spawned).len())
            .finish_non_exhaustive()
    }
}

/// The username git sends with the GitLab token.
pub(super) const GITLAB_USERNAME: &str = "oauth2";

/// What an agent's spawn gets: the GitHub token, the GitLab root and token,
/// and the lease that keeps them masked.
pub(super) struct Spawned {
    pub(super) github: Option<Zeroizing<String>>,
    pub(super) gitlab: Option<(String, Zeroizing<String>)>,
    pub(super) lease: SpawnLease,
}

/// One agent's hold on the values it was spawned with, released when its
/// process is replaced or the agent is gone.
pub(super) struct SpawnLease {
    owner: std::sync::Weak<ForgeToken>,
    tokens: Vec<Zeroizing<String>>,
}

impl Drop for SpawnLease {
    fn drop(&mut self) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        {
            let mut spawned = lock(&owner.spawned);
            for token in &self.tokens {
                if let Some(at) = spawned.iter().position(|(held, _)| held == token) {
                    spawned[at].1 -= 1;
                    if spawned[at].1 == 0 {
                        spawned.remove(at);
                    }
                }
            }
        }
        owner.version.fetch_add(1, Ordering::SeqCst);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
