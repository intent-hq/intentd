//! Head side of a sub-agent's forge remote (nodeProtocol 17, monorepo
//! `docs/protocol/node-link.md` § Sub-agent fetch through the backend).
//!
//! Head fetches the workspace's GitHub repository into the private git
//! namespace [`NAMESPACE`] of the workspace repository
//! (`refs/namespaces/intent-forge/refs/{heads,tags}/*` and its `HEAD`), never
//! touching the user's own refs. `git upload-pack` run in that namespace
//! then advertises exactly those refs as `refs/heads/*`, `refs/tags/*` and
//! `HEAD`, so a sub-agent's `origin/<branch>` is the branch on GitHub.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use intent_core::node_link::{ForgeFetchLaunch, ForgeFetchModule, SubmodulePin};
use intent_core::{Error, Result};
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;

use super::{run, sanitized_git, ModuleRefusal};

/// The git namespace holding head's copy of the GitHub refs.
pub const NAMESPACE: &str = "intent-forge";

const PREFIX: &str = "refs/namespaces/intent-forge/";

/// How long one refresh from GitHub may run.
pub const REFRESH_TIMEOUT: Duration = Duration::from_secs(30);

/// [`git_in`] for a GitLab instance `root`: the token goes only to
/// `https://<root>`, as user `oauth2`, and no other helper for it is asked.
fn gitlab_git_in(repository: &Path, root: &str, token: Option<&str>) -> Command {
    let mut command = sanitized_git();
    command.arg("-C").arg(repository);
    if let Some(token) = crate::auth::usable_token(token) {
        let (reset, helper) = crate::auth::gitlab_token_helper_config(root);
        command
            .arg("-c")
            .arg(reset)
            .arg("-c")
            .arg(helper)
            .env(crate::auth::TOKEN_ENV, token);
    }
    command
}

fn git_in(repository: &Path, token: Option<&str>) -> Command {
    let mut command = sanitized_git();
    command.arg("-C").arg(repository);
    if let Some(token) = crate::auth::usable_token(token) {
        command
            .args(["-c", "credential.https://github.com.helper="])
            .arg("-c")
            .arg(crate::auth::token_helper_config())
            .env(crate::auth::TOKEN_ENV, token);
    }
    command
}

/// Fetch `url` into the namespace, pruning what GitHub no longer has, and
/// record GitHub's default branch as the namespace's `HEAD`. Bounded by
/// [`REFRESH_TIMEOUT`]. The token reaches git only through the child's
/// environment.
///
/// # Errors
///
/// `node-git-failed` when the fetch fails or times out; the namespace then
/// keeps the refs of the last successful refresh.
pub async fn refresh(repository: &Path, url: &str, token: Option<&str>) -> Result<()> {
    refresh_with_egress(
        repository,
        url,
        token,
        &intent_core::EgressPolicy::Unrestricted,
    )
    .await
}

/// [`refresh`] with an explicit [`intent_core::EgressPolicy`]: when restricted,
/// validates `url` with DNS and routes `git fetch` and `git ls-remote` through
/// an ephemeral [`crate::egress_proxy::EgressProxy`] with full git config/LFS
/// isolation and redirects disabled.
///
/// # Errors
///
/// As [`refresh`], plus egress policy or proxy bind errors.
pub async fn refresh_with_egress(
    repository: &Path,
    url: &str,
    token: Option<&str>,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<()> {
    let proxy = if egress_policy.is_restricted() {
        crate::egress_proxy::validate_https_url_with_dns(url, egress_policy)
            .await
            .map_err(|e| Error::Internal(format!("node-git-failed: egress blocked: {e}")))?;
        Some(
            crate::egress_proxy::EgressProxy::start(egress_policy.clone())
                .await
                .map_err(|e| Error::Internal(format!("node-git-failed: egress proxy: {e}")))?,
        )
    } else {
        None
    };
    let deadline = tokio::time::Instant::now() + REFRESH_TIMEOUT;
    let mut fetch = git_in(repository, token);
    if let Some(proxy) = &proxy {
        proxy.configure_tokio_command(&mut fetch);
    }
    fetch
        .args([
            "fetch",
            "--quiet",
            "--prune",
            "--no-tags",
            "--no-write-fetch-head",
            "--no-recurse-submodules",
            "--no-auto-gc",
            "--",
        ])
        .arg(url)
        .arg(format!("+refs/heads/*:{PREFIX}refs/heads/*"))
        .arg(format!("+refs/tags/*:{PREFIX}refs/tags/*"));
    tokio::time::timeout_at(deadline, run(fetch))
        .await
        .map_err(|_| Error::Internal("node-git-failed: the GitHub refresh timed out".into()))??;
    let mut symref = git_in(repository, token);
    if let Some(proxy) = &proxy {
        proxy.configure_tokio_command(&mut symref);
    }
    symref.args(["ls-remote", "--symref", "--", url, "HEAD"]);
    // A failed `ls-remote` keeps the default branch recorded before.
    let Ok(Ok(listed)) = tokio::time::timeout_at(deadline, run(symref)).await else {
        return Ok(());
    };
    drop(proxy);
    let mut head = sanitized_git();
    head.arg("-C").arg(repository);
    match default_branch(&listed) {
        Some(branch) => head.args([
            "symbolic-ref".to_owned(),
            format!("{PREFIX}HEAD"),
            format!("{PREFIX}{branch}"),
        ]),
        None => head.args([
            "update-ref".to_owned(),
            "--no-deref".to_owned(),
            "-d".to_owned(),
            format!("{PREFIX}HEAD"),
        ]),
    };
    let _ = run(head).await;
    Ok(())
}

/// The `refs/heads/<branch>` that `git ls-remote --symref <url> HEAD`
/// names.
fn default_branch(ls_remote: &str) -> Option<&str> {
    ls_remote.lines().find_map(|line| {
        let (target, name) = line.strip_prefix("ref: ")?.split_once('\t')?;
        (name == "HEAD" && target.starts_with("refs/heads/")).then_some(target)
    })
}

/// `repository`'s git common directory, shared by all its worktrees.
pub async fn common_dir(repository: &Path) -> Option<PathBuf> {
    let mut command = sanitized_git();
    command.arg("-C").arg(repository).args([
        "rev-parse",
        "--path-format=absolute",
        "--git-common-dir",
    ]);
    run(command).await.ok().map(PathBuf::from)
}

/// Whether the namespace holds any ref.
pub async fn has_refs(repository: &Path) -> bool {
    let mut command = sanitized_git();
    command.arg("-C").arg(repository).args([
        "for-each-ref",
        "--count=1",
        "--format=%(refname)",
        PREFIX,
    ]);
    run(command).await.is_ok_and(|out| !out.is_empty())
}

/// Fill an empty namespace from the repository's `origin` refs and tags,
/// for a first refresh that failed. `false` when there was nothing to copy.
///
/// # Errors
///
/// When git cannot list or write the refs.
pub async fn seed_from_origin(repository: &Path) -> Result<bool> {
    let mut list = sanitized_git();
    list.arg("-C").arg(repository).args([
        "for-each-ref",
        "--format=%(objectname) %(refname) %(symref)",
        "refs/remotes/origin/",
        "refs/tags/",
    ]);
    let listed = run(list).await?;
    let mut updates = String::new();
    let mut head = None;
    for line in listed.lines() {
        let mut parts = line.splitn(3, ' ');
        let (Some(oid), Some(name)) = (parts.next(), parts.next()) else {
            continue;
        };
        let symref = parts.next().unwrap_or_default();
        if let Some(branch) = name.strip_prefix("refs/remotes/origin/") {
            if branch == "HEAD" {
                head = symref
                    .strip_prefix("refs/remotes/origin/")
                    .map(|target| format!("refs/heads/{target}"));
                continue;
            }
            let _ = writeln!(updates, "update {PREFIX}refs/heads/{branch} {oid}");
        } else if name.starts_with("refs/tags/") {
            let _ = writeln!(updates, "update {PREFIX}{name} {oid}");
        }
    }
    if updates.is_empty() {
        return Ok(false);
    }
    let mut update = sanitized_git();
    update
        .arg("-C")
        .arg(repository)
        .args(["update-ref", "--stdin"])
        .stdin(Stdio::piped());
    let mut child = update.spawn().map_err(super::io)?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(updates.as_bytes())
            .await
            .map_err(super::io)?;
    }
    let output = child.wait_with_output().await.map_err(super::io)?;
    if !output.status.success() {
        return Err(Error::Internal(
            "node-git-failed: could not copy the origin refs".into(),
        ));
    }
    if let Some(head) = head {
        let mut symref = sanitized_git();
        symref.arg("-C").arg(repository).args([
            "symbolic-ref".to_owned(),
            format!("{PREFIX}HEAD"),
            format!("{PREFIX}{head}"),
        ]);
        let _ = run(symref).await;
    }
    Ok(true)
}

/// Head side: the `forgeFetchModules` of a sub-agent launch whose
/// `forgeFetch` URL is `root_url`, from `pins`, the pins of the agent's
/// checkout. One entry per pin that is still a submodule of `checkout`
/// (checked as for a module session) whose own `origin` is on GitHub,
/// leaving out a URL that is the root's or an earlier entry's.
#[must_use]
pub fn modules(checkout: &Path, root_url: &str, pins: &[SubmodulePin]) -> Vec<ForgeFetchModule> {
    modules_on(checkout, root_url, None, pins)
}

/// [`modules`], or with `gitlab` those of `pins` whose submodule's `origin`
/// is a project under that GitLab instance root (nodeProtocol 24).
#[must_use]
pub fn modules_on(
    checkout: &Path,
    root_url: &str,
    gitlab: Option<&str>,
    pins: &[SubmodulePin],
) -> Vec<ForgeFetchModule> {
    let mut urls = std::collections::HashSet::from([root_url.to_owned()]);
    let mut keys = std::collections::HashSet::new();
    pins.iter()
        .filter(|pin| keys.insert(pin.module_key.as_str()))
        .filter_map(|pin| {
            let url = match gitlab {
                None => github_module(checkout, &pin.path, &pin.module_key).ok()?.1,
                Some(root) => {
                    let module =
                        super::module_repository(checkout, &pin.path, &pin.module_key).ok()?;
                    let origin = crate::remote::origin_url(&module.worktree).ok()??;
                    intent_core::node_link::gitlab_remote_url(&origin, root)?
                }
            };
            urls.insert(url.clone()).then(|| ForgeFetchModule {
                path: pin.path.clone(),
                module_key: pin.module_key.clone(),
                remote_url: url,
            })
        })
        .collect()
}

/// Head side: the work tree a module forge session for `module_key` serves
/// from, and the GitHub URL it refreshes from: the submodule's `origin`
/// now. `module_key` must name one of `pins`, the pins of the agent's
/// checkout, still a submodule of `checkout` (checked as for a module
/// session) whose own `origin` is on GitHub.
///
/// # Errors
///
/// [`ModuleRefusal::Denied`] for any other key, or a submodule whose
/// `origin` is not on GitHub; [`ModuleRefusal::Unavailable`] when it is not
/// populated any more.
pub fn module(
    checkout: &Path,
    pins: &[SubmodulePin],
    module_key: &str,
) -> std::result::Result<(PathBuf, String), ModuleRefusal> {
    let pin = pins
        .iter()
        .find(|pin| pin.module_key == module_key)
        .ok_or(ModuleRefusal::Denied)?;
    github_module(checkout, &pin.path, module_key)
}

fn github_module(
    checkout: &Path,
    path: &str,
    module_key: &str,
) -> std::result::Result<(PathBuf, String), ModuleRefusal> {
    let module = super::module_repository(checkout, path, module_key)?;
    let origin = crate::remote::origin_url(&module.worktree)
        .ok()
        .flatten()
        .ok_or(ModuleRefusal::Denied)?;
    let launch = ForgeFetchLaunch::for_github(&origin).ok_or(ModuleRefusal::Denied)?;
    Ok((module.worktree, launch.remote_url))
}

/// `git upload-pack` serving the namespace: only its refs are advertised,
/// and only advertised tips may be wanted.
#[must_use]
pub fn upload_pack_command(repository: &Path) -> Command {
    let mut command = sanitized_git();
    command
        .env("GIT_NAMESPACE", NAMESPACE)
        .args([
            "-c",
            "uploadpack.allowTipSHA1InWant=false",
            "-c",
            "uploadpack.allowReachableSHA1InWant=false",
            "-c",
            "uploadpack.allowAnySHA1InWant=false",
            "upload-pack",
        ])
        .arg(repository)
        .stdin(Stdio::piped())
        .stderr(Stdio::null());
    command
}

/// Where a machine cache keeps GitHub's default branch
/// ([`seed`]): outside every agent's prefix, so head never sees it, while
/// git still offers its history as `have`s when it fetches from head.
pub const SEED_REF: &str = "refs/intent/forge-seed/HEAD";

/// How long one [`seed`] may run before the machine fetches everything
/// from head instead.
pub const SEED_TIMEOUT: Duration = Duration::from_secs(300);

/// Points [`seed`] at another host than `https://github.com/`, like head's
/// forge refresh: the e2e tests use a local stand-in. The token is then
/// not offered.
pub const GIT_BASE_ENV: &str = "INTENTD_GITHUB_GIT_BASE_URL";

/// [`GIT_BASE_ENV`] for a GitLab seed: it replaces `https://<root>/`.
pub const GITLAB_GIT_BASE_ENV: &str = "INTENTD_GITLAB_GIT_BASE_URL";

/// Machine side: fetch the forge's default branch of `url` into the bare
/// `cache` under [`SEED_REF`], with `token` offered to github.com only, or,
/// with `gitlab`, to that GitLab instance root only. Bounded by
/// [`SEED_TIMEOUT`]; a killed fetch leaves the cache as it was.
///
/// # Errors
///
/// `node-git-failed` when the fetch fails or times out.
pub async fn seed(
    cache: &Path,
    url: &str,
    token: Option<&str>,
    gitlab: Option<&str>,
) -> Result<()> {
    let (env, prefix) = match gitlab {
        Some(root) => (GITLAB_GIT_BASE_ENV, format!("https://{root}/")),
        None => (GIT_BASE_ENV, "https://github.com/".to_owned()),
    };
    let (url, token) = match std::env::var(env) {
        Ok(base) if !base.is_empty() => (url.replacen(&prefix, &base, 1), None),
        _ => (url.to_owned(), token),
    };
    let mut fetch = match gitlab {
        Some(root) => gitlab_git_in(cache, root, token),
        None => git_in(cache, token),
    };
    // A transfer slower than 1 KiB/s for 30 s is stalled: give up and let
    // head send it, instead of waiting for the full timeout.
    fetch
        .args([
            "-c",
            "http.lowSpeedLimit=1024",
            "-c",
            "http.lowSpeedTime=30",
        ])
        .args([
            "fetch",
            "--quiet",
            "--no-tags",
            "--no-write-fetch-head",
            "--no-recurse-submodules",
            "--no-auto-gc",
        ])
        .arg(&url)
        .arg(format!("+HEAD:{SEED_REF}"));
    tokio::time::timeout(SEED_TIMEOUT, run(fetch))
        .await
        .map_err(|_| Error::Internal("node-git-failed: the forge fetch timed out".into()))?
        .map(drop)
}

#[cfg(test)]
mod tests {
    use super::default_branch;

    #[test]
    fn the_default_branch_comes_from_the_head_symref_line() {
        assert_eq!(
            default_branch("ref: refs/heads/trunk\tHEAD\nabc\tHEAD\n"),
            Some("refs/heads/trunk")
        );
        assert_eq!(default_branch("abc\tHEAD\n"), None);
    }
}
