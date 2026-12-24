//! Head services are driven through git's `ext::` transport with the same
//! scope arguments head uses, so these tests cover the ref confinement and
//! the node's cache, worktree and WIP steps without the link. The full path
//! through `git-remote-intent` and the link is covered by intentd's
//! `e2e_node_git` tests.

use std::path::Path;
use std::process::Command as StdCommand;

use super::*;
use crate::testutil::{commit_file, init_repo, write_file};
use intent_core::node_link::ForgeFetchModule;

const WS: &str = "ws-1";
const AGENT: &str = "agent-1";
const OTHER: &str = "agent-2";

fn remote(agent: &str) -> AgentRemote {
    AgentRemote::new(WS, agent).unwrap()
}

fn git(dir: &Path, args: &[&str]) -> String {
    let output = StdCommand::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn try_ref(dir: &Path, name: &str) -> Option<String> {
    let output = StdCommand::new("git")
        .arg("-C")
        .arg(dir)
        .args(["rev-parse", "--verify", "--quiet", name])
        .output()
        .unwrap();
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// A head workspace repository with `base` set for AGENT and OTHER, and a
/// node checkout cache that reaches it through `ext::`.
struct Fixture {
    head: crate::testutil::TempDir,
    node: tempfile::TempDir,
    cache: CheckoutCache,
    base: String,
}

impl Fixture {
    fn new() -> Self {
        let head = init_repo("node-git-head");
        commit_file(head.path(), "README.md", "base\n");
        let base = git(head.path(), &["rev-parse", "HEAD"]);
        let oid = git2::Oid::from_str(&base).unwrap();
        write_base_ref(
            &crate::ref_storage::LocalGitStorage,
            head.path(),
            &remote(AGENT),
            oid,
        )
        .unwrap();
        write_base_ref(
            &crate::ref_storage::LocalGitStorage,
            head.path(),
            &remote(OTHER),
            oid,
        )
        .unwrap();
        let node = tempfile::tempdir().unwrap();
        configure_receive_hooks(&node.path().join("data")).unwrap();
        let mut node_git = NodeGit::new(node.path().join("bin"), node.path().join("git.sock"));
        node_git.test_head = Some(head.path().to_path_buf());
        let cache = CheckoutCache::new(node.path().join("cache"), node_git);
        Self {
            head,
            node,
            cache,
            base,
        }
    }

    fn worktree(&self, name: &str) -> std::path::PathBuf {
        self.node.path().join("worktrees").join(name)
    }

    async fn checkout(&self, name: &str) -> std::path::PathBuf {
        let worktree = self.worktree(name);
        let checkout = self
            .cache
            .checkout("repo-1", &remote(AGENT), &worktree)
            .await
            .unwrap();
        assert_eq!(checkout.base, self.base);
        worktree
    }
}

#[test]
fn remote_url_round_trips_and_rejects_other_spellings() {
    let remote = remote(AGENT);
    assert_eq!(remote.url(), "intent://ws/ws-1/agents/agent-1");
    assert_eq!(AgentRemote::parse(&remote.url()).unwrap(), remote);
    assert_eq!(
        remote.ref_name(AgentRef::Wip),
        "refs/intent/ws/ws-1/agents/agent-1/wip"
    );
    for url in [
        "intent://ws/ws-1/agents/agent-1/",
        "intent://ws/ws-1/agents/../agent-1",
        "intent://ws/ws-1/agents/a/b",
        "intent://ws//agents/agent-1",
        "intent://ws/ws-1/agents/.agent",
        "intent://ws/ws-1/agents/agent-1?x",
        "intent://hub/ws-1/agents/agent-1",
        "intent://user@ws/ws-1/agents/agent-1",
        "ext::sh -c id",
        "intent://ws/ws-1/agents/agent-1/modules/",
        "intent://ws/ws-1/agents/agent-1/modules/a/b",
        "intent://ws/ws-1/agents/agent-1/modules/../repo-1",
        "intent://ws/ws-1/agents/agent-1/modules/.repo",
        "intent://ws/ws-1/agents/agent-1/module/repo-1",
        "intent://ws/ws-1/agents/modules/repo-1",
    ] {
        assert!(AgentRemote::parse(url).is_err(), "{url}");
    }
    let module = remote.with_module("repo-1").unwrap();
    assert_eq!(
        module.url(),
        "intent://ws/ws-1/agents/agent-1/modules/repo-1"
    );
    assert_eq!(AgentRemote::parse(&module.url()).unwrap(), module);
    assert_eq!(module.module_key(), Some("repo-1"));
    assert_eq!(remote.module_key(), None);
    assert_eq!(
        module.ref_name(AgentRef::Base),
        remote.ref_name(AgentRef::Base)
    );
    assert!(remote.with_module("a/b").is_err());
    assert!(GitService::parse("git-upload-archive").is_err());
}

#[tokio::test]
async fn node_fetches_base_and_creates_a_worktree() {
    let fixture = Fixture::new();
    let worktree = fixture.checkout("a").await;
    assert_eq!(git(&worktree, &["rev-parse", "HEAD"]), fixture.base);
    assert_eq!(
        std::fs::read_to_string(worktree.join("README.md")).unwrap(),
        "base\n"
    );
    // A second agent of the same repository reuses the cache.
    let second = fixture.checkout("b").await;
    assert_eq!(git(&second, &["rev-parse", "HEAD"]), fixture.base);
    fixture.cache.remove("repo-1", &second).await.unwrap();
    assert!(!second.exists());
}

/// A stop that cancels a launch kills its `git init --bare` (the commands
/// are `kill_on_drop`), which can leave `HEAD` without `objects`: git then
/// calls the directory no repository. Removing a stopped agent's checkout
/// must not fail on it (the machine would never acknowledge the stop), and
/// the next checkout rebuilds it.
#[tokio::test]
async fn a_cache_left_by_a_killed_init_is_skipped_then_rebuilt() {
    let fixture = Fixture::new();
    let cache = fixture.node.path().join("cache").join("repo-1.git");
    std::fs::create_dir_all(cache.parent().unwrap()).unwrap();
    git(
        cache.parent().unwrap(),
        &["init", "--quiet", "--bare", "repo-1.git"],
    );
    std::fs::remove_dir_all(cache.join("objects")).unwrap();

    fixture.cache.prune().await.unwrap();
    fixture.cache.delete_branch("intent/a").await;

    let worktree = fixture.checkout("a").await;
    assert_eq!(git(&worktree, &["rev-parse", "HEAD"]), fixture.base);
    fixture.cache.prune().await.unwrap();
}

#[tokio::test]
async fn upload_pack_advertises_only_the_agents_refs() {
    let fixture = Fixture::new();
    git(
        fixture.head.path(),
        &["update-ref", "refs/heads/secret", "HEAD"],
    );
    let mut command =
        service_command(GitService::UploadPack, fixture.head.path(), &remote(AGENT)).unwrap();
    command.stdin(Stdio::piped());
    let mut child = command.spawn().unwrap();
    {
        use tokio::io::AsyncWriteExt as _;
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(b"0000").await.unwrap();
    }
    let output = child.wait_with_output().await.unwrap();
    let advertised = String::from_utf8_lossy(&output.stdout);
    // Each ref line is `<len><oid> <name>`, the first with `\0<capabilities>`.
    let names: Vec<&str> = advertised
        .lines()
        .filter_map(|line| {
            line.split('\0')
                .next()?
                .split_once(' ')
                .map(|(_, name)| name)
        })
        .collect();
    assert_eq!(
        names,
        ["refs/intent/ws/ws-1/agents/agent-1/base"],
        "{advertised}"
    );
}

#[tokio::test]
async fn fetching_another_agents_refs_is_refused() {
    let fixture = Fixture::new();
    std::fs::create_dir_all(fixture.node.path().join("cache")).unwrap();
    let cache = fixture.node.path().join("cache").join("repo-1.git");
    git(
        fixture.node.path(),
        &["init", "--quiet", "--bare", cache.to_str().unwrap()],
    );
    let url = fixture.cache.git().remote_url(&remote(AGENT));
    let other_base = remote(OTHER).ref_name(AgentRef::Base);
    commit_file(fixture.head.path(), "secret.txt", "secret\n");
    let secret = git(fixture.head.path(), &["rev-parse", "HEAD"]);
    for refspec in [
        format!("{other_base}:refs/stolen"),
        "refs/heads/master:refs/stolen".to_owned(),
        // A want for an unadvertised object is refused even when it exists.
        format!("{secret}:refs/stolen"),
    ] {
        let mut fetch = fixture.cache.git().command(&cache);
        fetch.args(["fetch", "--quiet", &url, &refspec]);
        assert!(run(fetch).await.is_err(), "{refspec}");
    }
    assert_eq!(try_ref(&cache, "refs/stolen"), None);
}

#[tokio::test]
async fn wip_push_lands_under_the_agents_refs() {
    let fixture = Fixture::new();
    let worktree = fixture.checkout("a").await;
    git(
        &worktree,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "--quiet",
            "--allow-empty",
            "-m",
            "agent work",
        ],
    );
    write_file(&worktree, "README.md", "dirty\n");
    write_file(&worktree, "new.txt", "untracked\n");
    let pushed = fixture
        .cache
        .git()
        .push_wip(&worktree, &remote(AGENT))
        .await
        .unwrap();

    let head = fixture.head.path();
    assert_eq!(pushed.head, git(&worktree, &["rev-parse", "HEAD"]));
    assert_ne!(pushed.wip, pushed.head);
    assert_eq!(
        try_ref(head, &remote(AGENT).ref_name(AgentRef::Head)),
        Some(pushed.head.clone())
    );
    assert_eq!(
        try_ref(head, &remote(AGENT).ref_name(AgentRef::Wip)),
        Some(pushed.wip.clone())
    );
    assert_eq!(
        git(head, &["rev-parse", &format!("{}^", pushed.wip)]),
        pushed.head
    );
    assert_eq!(
        git(head, &["show", &format!("{}:new.txt", pushed.wip)]),
        "untracked"
    );
    assert_eq!(
        git(head, &["show", &format!("{}:README.md", pushed.wip)]),
        "dirty"
    );
    // The worktree's own index and HEAD are untouched.
    assert_eq!(
        git(&worktree, &["status", "--porcelain"]),
        "M README.md\n?? new.txt".to_owned()
    );

    // A clean tree pushes wip == head, replacing the earlier wip.
    git(&worktree, &["checkout", "--quiet", "--", "README.md"]);
    std::fs::remove_file(worktree.join("new.txt")).unwrap();
    let clean = fixture
        .cache
        .git()
        .push_wip(&worktree, &remote(AGENT))
        .await
        .unwrap();
    assert_eq!(clean.wip, clean.head);
    assert_eq!(
        try_ref(head, &remote(AGENT).ref_name(AgentRef::Wip)),
        Some(clean.head)
    );
}

/// A sub-agent's push also leaves its `head` and `wip` in the machine's
/// cache, so a parent on the same machine can merge its `head` ref (the
/// intent1 re-test found a cloud parent with no ref to merge).
#[tokio::test]
async fn a_push_leaves_the_agents_refs_for_a_parent_on_the_same_machine() {
    let fixture = Fixture::new();
    let child = fixture.checkout("child").await;
    let parent = fixture.worktree("parent");
    fixture
        .cache
        .checkout("repo-1", &remote(OTHER), &parent)
        .await
        .unwrap();
    write_file(&child, "child.txt", "from the child\n");
    commit_all(&child, "child work");
    write_file(&child, "dirty.txt", "not committed\n");
    let pushed = fixture
        .cache
        .git()
        .push_wip(&child, &remote(AGENT))
        .await
        .unwrap();

    let head_ref = remote(AGENT).ref_name(AgentRef::Head);
    assert_eq!(try_ref(&parent, &head_ref), Some(pushed.head.clone()));
    assert_eq!(
        try_ref(&parent, &remote(AGENT).ref_name(AgentRef::Wip)),
        Some(pushed.wip)
    );
    git(
        &parent,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "merge",
            "--quiet",
            &head_ref,
        ],
    );
    assert_eq!(git(&parent, &["rev-parse", "HEAD"]), pushed.head);
    assert_eq!(
        std::fs::read_to_string(parent.join("child.txt")).unwrap(),
        "from the child\n"
    );
}

#[tokio::test]
async fn pushes_outside_the_agents_prefix_are_rejected() {
    let fixture = Fixture::new();
    let worktree = fixture.checkout("a").await;
    let head = fixture.head.path();
    let url = fixture.cache.git().remote_url(&remote(AGENT));
    for target in [
        "refs/heads/master".to_owned(),
        "refs/heads/evil".to_owned(),
        "refs/tags/evil".to_owned(),
        remote(OTHER).ref_name(AgentRef::Head),
        "refs/intent/ws/ws-2/agents/agent-1/head".to_owned(),
    ] {
        let before = try_ref(head, &target);
        let mut push = fixture.cache.git().command(&worktree);
        push.args(["push", "--force", &url, &format!("HEAD:{target}")]);
        let error = run(push).await.unwrap_err().to_string();
        // The kept stderr tail can cut the start of git's message.
        assert!(error.contains("a hidden ref"), "{target}: {error}");
        assert_eq!(try_ref(head, &target), before, "{target} changed");
    }
}

#[test]
fn head_commit_and_repo_key_name_the_shared_repository() {
    let repo = init_repo("node-git-head");
    commit_file(repo.path(), "a.txt", "a\n");
    let head = git(repo.path(), &["rev-parse", "HEAD"]);
    assert_eq!(head_commit(repo.path()).unwrap(), head);

    // A linked worktree of the same repository shares its cache key.
    let linked = repo.path().join("linked");
    git(
        repo.path(),
        &[
            "worktree",
            "add",
            "--quiet",
            "--detach",
            linked.to_str().unwrap(),
        ],
    );
    let key = repo_key(repo.path()).unwrap();
    assert_eq!(repo_key(&linked).unwrap(), key);
    assert!(key.starts_with("repo-") && key.len() == 5 + 32, "{key}");
    assert!(hub::component(&key).is_ok());

    let other = init_repo("node-git-other");
    commit_file(other.path(), "b.txt", "b\n");
    assert_ne!(repo_key(other.path()).unwrap(), key);
}

#[test]
fn head_commit_fails_without_a_commit() {
    let empty = tempfile::tempdir().unwrap();
    git(empty.path(), &["init", "--quiet"]);
    assert!(head_commit(empty.path()).is_err());
}

fn commit_all(worktree: &Path, message: &str) {
    git(worktree, &["add", "--all"]);
    git(
        worktree,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "--quiet",
            "-m",
            message,
        ],
    );
}

#[tokio::test]
async fn relaunch_without_a_checkout_restores_head_and_wip() {
    let fixture = Fixture::new();
    let worktree = fixture.checkout("a").await;
    write_file(&worktree, "committed.txt", "agent commit\n");
    commit_all(&worktree, "agent work");
    write_file(&worktree, "README.md", "dirty\n");
    write_file(&worktree, "new.txt", "untracked\n");
    let pushed = fixture
        .cache
        .git()
        .push_wip(&worktree, &remote(AGENT))
        .await
        .unwrap();
    assert_ne!(pushed.wip, pushed.head);
    // The final stop (or the bind sweep) removes the checkout.
    fixture.cache.remove("repo-1", &worktree).await.unwrap();

    let restored = fixture.worktree("a-restored");
    let checkout = fixture
        .cache
        .checkout("repo-1", &remote(AGENT), &restored)
        .await
        .unwrap();
    assert_eq!(checkout.base, fixture.base);
    assert_eq!(checkout.at, pushed.head);
    assert_eq!(checkout.unrestored_wip, None);
    assert_eq!(git(&restored, &["rev-parse", "HEAD"]), pushed.head);
    assert_eq!(
        std::fs::read_to_string(restored.join("committed.txt")).unwrap(),
        "agent commit\n"
    );
    assert_eq!(
        std::fs::read_to_string(restored.join("README.md")).unwrap(),
        "dirty\n"
    );
    assert_eq!(
        std::fs::read_to_string(restored.join("new.txt")).unwrap(),
        "untracked\n"
    );
    // The wip changes are uncommitted, as they were when pushed.
    assert_eq!(
        git(&restored, &["status", "--porcelain"]),
        "M README.md\n?? new.txt".to_owned()
    );
    // Head's refs are untouched.
    let head = fixture.head.path();
    assert_eq!(
        try_ref(head, &remote(AGENT).ref_name(AgentRef::Head)),
        Some(pushed.head)
    );
    assert_eq!(
        try_ref(head, &remote(AGENT).ref_name(AgentRef::Wip)),
        Some(pushed.wip)
    );
}

#[tokio::test]
async fn relaunch_with_a_clean_wip_checks_out_head_only() {
    let fixture = Fixture::new();
    let worktree = fixture.checkout("a").await;
    write_file(&worktree, "committed.txt", "agent commit\n");
    commit_all(&worktree, "agent work");
    let pushed = fixture
        .cache
        .git()
        .push_wip(&worktree, &remote(AGENT))
        .await
        .unwrap();
    assert_eq!(pushed.wip, pushed.head);
    fixture.cache.remove("repo-1", &worktree).await.unwrap();

    let restored = fixture.worktree("a-restored");
    let checkout = fixture
        .cache
        .checkout("repo-1", &remote(AGENT), &restored)
        .await
        .unwrap();
    assert_eq!(checkout.at, pushed.head);
    assert_eq!(checkout.unrestored_wip, None);
    assert_eq!(git(&restored, &["status", "--porcelain"]), "");
}

/// Point the agent's refs on head at a `wip` that changes README on top of
/// `on` and a saved head that changes it differently, so the wip does not
/// apply. Returns `(wip, saved_head)`; head's own `HEAD` ends at `on`.
fn conflicting_refs(head: &Path, on: &str, wip_text: &str, head_text: &str) -> (String, String) {
    git(head, &["reset", "--quiet", "--hard", on]);
    commit_file(head, "README.md", wip_text);
    let wip = git(head, &["rev-parse", "HEAD"]);
    git(head, &["reset", "--quiet", "--hard", on]);
    commit_file(head, "README.md", head_text);
    let saved_head = git(head, &["rev-parse", "HEAD"]);
    git(head, &["reset", "--quiet", "--hard", on]);
    git(
        head,
        &["update-ref", &remote(AGENT).ref_name(AgentRef::Wip), &wip],
    );
    git(
        head,
        &[
            "update-ref",
            &remote(AGENT).ref_name(AgentRef::Head),
            &saved_head,
        ],
    );
    (wip, saved_head)
}

/// Push `refspec` from `dir` to the agent's refs on head; whether head
/// accepted it.
async fn push_raw(cache: &CheckoutCache, dir: &Path, refspec: &str) -> bool {
    let url = cache.git.remote_url(&remote(AGENT));
    cache
        .git
        .git(dir, &["push", "--quiet", &url, refspec])
        .await
        .is_ok()
}

#[tokio::test]
async fn a_wip_that_does_not_apply_is_pinned_under_unapplied_and_reported() {
    let fixture = Fixture::new();
    let head = fixture.head.path();
    let (wip, saved_head) = conflicting_refs(head, &fixture.base, "wip\n", "head\n");
    let wip_ref = remote(AGENT).ref_name(AgentRef::Wip);
    let head_ref = remote(AGENT).ref_name(AgentRef::Head);
    let pinned = remote(AGENT).unapplied_ref(&wip);
    assert_eq!(
        pinned,
        format!("refs/intent/ws/ws-1/agents/agent-1/unapplied/{wip}")
    );

    let restored = fixture.worktree("a");
    let checkout = fixture
        .cache
        .checkout("repo-1", &remote(AGENT), &restored)
        .await
        .unwrap();
    assert_eq!(checkout.at, saved_head);
    assert_eq!(checkout.unrestored_wip, Some(wip.clone()));
    assert_eq!(git(&restored, &["rev-parse", "HEAD"]), saved_head);
    assert_eq!(
        std::fs::read_to_string(restored.join("README.md")).unwrap(),
        "head\n"
    );
    assert_eq!(git(&restored, &["status", "--porcelain"]), "");
    // The wip is pinned on head before the agent runs, and readable here.
    assert_eq!(try_ref(head, &pinned), Some(wip.clone()));
    assert_eq!(git(&restored, &["rev-parse", &pinned]), wip);
    assert_eq!(try_ref(head, &head_ref), Some(saved_head.clone()));

    // The agent's first push replaces wip; the pinned ref keeps the work.
    write_file(&restored, "README.md", "second\n");
    let pushed = fixture
        .cache
        .git()
        .push_wip(&restored, &remote(AGENT))
        .await
        .unwrap();
    assert_ne!(pushed.wip, wip);
    assert_eq!(try_ref(head, &wip_ref), Some(pushed.wip.clone()));
    assert_eq!(try_ref(head, &pinned), Some(wip.clone()));

    // A second failure pins its own wip without touching the first.
    commit_file(head, "README.md", "head2\n");
    let head2 = git(head, &["rev-parse", "HEAD"]);
    git(head, &["update-ref", &head_ref, &head2]);
    fixture.cache.remove("repo-1", &restored).await.unwrap();
    let again = fixture.worktree("a-again");
    let checkout = fixture
        .cache
        .checkout("repo-1", &remote(AGENT), &again)
        .await
        .unwrap();
    assert_eq!(checkout.at, head2);
    assert_eq!(checkout.unrestored_wip, Some(pushed.wip.clone()));
    let second = remote(AGENT).unapplied_ref(&pushed.wip);
    assert_eq!(try_ref(head, &second), Some(pushed.wip.clone()));
    assert_eq!(try_ref(head, &pinned), Some(wip));
}

#[tokio::test]
async fn unapplied_refs_are_create_only_and_named_by_their_commit() {
    let fixture = Fixture::new();
    let head = fixture.head.path();
    let (wip, _) = conflicting_refs(head, &fixture.base, "wip\n", "head\n");
    let worktree = fixture.worktree("a");
    fixture
        .cache
        .checkout("repo-1", &remote(AGENT), &worktree)
        .await
        .unwrap();
    let pinned = remote(AGENT).unapplied_ref(&wip);
    assert_eq!(try_ref(head, &pinned), Some(wip.clone()));
    let at = git(&worktree, &["rev-parse", "HEAD"]);

    // No update, forced or not, and no delete.
    assert!(!push_raw(&fixture.cache, &worktree, &format!("+HEAD:{pinned}")).await);
    assert!(!push_raw(&fixture.cache, &worktree, &format!(":{pinned}")).await);
    assert_eq!(try_ref(head, &pinned), Some(wip.clone()));
    // A new ref must be named by the commit it holds.
    let misnamed = remote(AGENT).unapplied_ref(&fixture.base);
    assert!(!push_raw(&fixture.cache, &worktree, &format!("HEAD:{misnamed}")).await);
    assert_eq!(try_ref(head, &misnamed), None);
    let other = format!("{}unapplied/other", remote(AGENT).ref_prefix());
    assert!(!push_raw(&fixture.cache, &worktree, &format!("HEAD:{other}")).await);
    assert_eq!(try_ref(head, &other), None);
    // Creating one named by its commit is allowed; head and wip still
    // update as before.
    let own = remote(AGENT).unapplied_ref(&at);
    assert!(push_raw(&fixture.cache, &worktree, &format!("HEAD:{own}")).await);
    assert_eq!(try_ref(head, &own), Some(at));
    let wip_ref = remote(AGENT).ref_name(AgentRef::Wip);
    assert!(push_raw(&fixture.cache, &worktree, &format!("+HEAD:{wip_ref}")).await);
}

/// A saved wip head will not pin fails the checkout, so the agent never
/// starts over it.
#[cfg(unix)]
#[tokio::test]
async fn a_wip_head_will_not_pin_fails_the_checkout() {
    use std::os::unix::fs::PermissionsExt as _;
    let fixture = Fixture::new();
    let head = fixture.head.path();
    conflicting_refs(head, &fixture.base, "wip\n", "head\n");
    // Head cannot create refs under the agent's prefix.
    let refs = head.join(".git/refs/intent/ws/ws-1/agents/agent-1");
    assert!(refs.is_dir(), "the agent's refs are loose");
    std::fs::set_permissions(&refs, std::fs::Permissions::from_mode(0o555)).unwrap();
    if std::fs::write(refs.join("probe"), "").is_ok() {
        // Permissions do not bind this user (root): nothing to test.
        std::fs::remove_file(refs.join("probe")).unwrap();
        std::fs::set_permissions(&refs, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping: the refs directory stays writable");
        return;
    }
    let result = fixture
        .cache
        .checkout("repo-1", &remote(AGENT), &fixture.worktree("a"))
        .await;
    std::fs::set_permissions(&refs, std::fs::Permissions::from_mode(0o755)).unwrap();
    let error = result.unwrap_err().to_string();
    assert!(error.contains("pin the unapplied wip"), "{error}");
    assert!(!fixture.worktree("a").exists());
}

/// A pin that landed but whose answer was lost: the relaunch pins the same
/// commit again, which succeeds, and the checkout proceeds.
#[tokio::test]
async fn repinning_the_same_commit_succeeds() {
    let fixture = Fixture::new();
    let head = fixture.head.path();
    let (wip, saved_head) = conflicting_refs(head, &fixture.base, "wip\n", "head\n");
    let pinned = remote(AGENT).unapplied_ref(&wip);
    git(head, &["update-ref", &pinned, &wip]);
    let checkout = fixture
        .cache
        .checkout("repo-1", &remote(AGENT), &fixture.worktree("a"))
        .await
        .unwrap();
    assert_eq!(checkout.at, saved_head);
    assert_eq!(checkout.unrestored_wip, Some(wip.clone()));
    assert_eq!(try_ref(head, &pinned), Some(wip.clone()));
    // An explicit same-value push is accepted too.
    let worktree = fixture.worktree("a");
    assert!(push_raw(&fixture.cache, &worktree, &format!("{wip}:{pinned}")).await);
    assert_eq!(try_ref(head, &pinned), Some(wip));
}

/// An existing unapplied ref holding another commit is never moved: the
/// pin is refused and the checkout fails.
#[tokio::test]
async fn a_pin_over_a_different_commit_is_refused() {
    let fixture = Fixture::new();
    let head = fixture.head.path();
    let (wip, _) = conflicting_refs(head, &fixture.base, "wip\n", "head\n");
    let pinned = remote(AGENT).unapplied_ref(&wip);
    // Hand-made: the ref holds wip's parent (base), so the pin would be a
    // fast-forward.
    git(head, &["update-ref", &pinned, &fixture.base]);
    let error = fixture
        .cache
        .checkout("repo-1", &remote(AGENT), &fixture.worktree("a"))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("pin the unapplied wip"), "{error}");
    assert_eq!(try_ref(head, &pinned), Some(fixture.base.clone()));
    // No checkout is left for a later launch to reuse unpinned.
    assert!(!fixture.worktree("a").exists());
}

#[test]
fn only_receive_pack_runs_heads_update_hook() {
    let data = tempfile::tempdir().unwrap();
    configure_receive_hooks(data.path()).unwrap();
    let hooks_path = |service| {
        let command = service_command(service, Path::new("/repo"), &remote(AGENT)).unwrap();
        command
            .as_std()
            .get_args()
            .filter_map(|arg| {
                arg.to_str()?
                    .strip_prefix("core.hooksPath=")
                    .map(str::to_owned)
            })
            .last()
    };
    let receive = hooks_path(GitService::ReceivePack).unwrap();
    assert!(Path::new(&receive).join("update").is_file(), "{receive}");
    assert_eq!(
        hooks_path(GitService::UploadPack).as_deref(),
        Some("/dev/null")
    );
}

/// Inside the agent's prefix only `head`, `wip` and
/// `unapplied/<full lowercase sha>` may be pushed.
#[tokio::test]
async fn the_hook_allows_only_head_wip_and_well_formed_unapplied_refs() {
    let fixture = Fixture::new();
    let worktree = fixture.checkout("a").await;
    let head = fixture.head.path();
    // A commit no agent ref holds yet, so every push below moves a ref.
    write_file(&worktree, "work.txt", "work\n");
    commit_all(&worktree, "work");
    let at = git(&worktree, &["rev-parse", "HEAD"]);
    let prefix = remote(AGENT).ref_prefix();
    for name in [
        format!("UNAPPLIED/{at}"),
        format!("unapplied/{}", at.to_uppercase()),
        format!("unapplied/x/{at}"),
        format!("unapplied/{}", &at[..12]),
        "unknown".to_owned(),
        "base".to_owned(),
        "head/extra".to_owned(),
    ] {
        let target = format!("{prefix}{name}");
        let before = try_ref(head, &target);
        assert!(
            !push_raw(&fixture.cache, &worktree, &format!("+HEAD:{target}")).await,
            "{name} accepted"
        );
        assert_eq!(try_ref(head, &target), before, "{name} changed");
    }
    assert!(push_raw(&fixture.cache, &worktree, &format!("+HEAD:{prefix}head")).await);
    assert!(push_raw(&fixture.cache, &worktree, &format!("+HEAD:{prefix}wip")).await);
    assert!(
        push_raw(
            &fixture.cache,
            &worktree,
            &format!("HEAD:{prefix}unapplied/{at}")
        )
        .await
    );
}

/// A hook removed or altered between pushes is reinstalled before the next
/// one, which is still checked; one that cannot be reinstalled refuses the
/// push.
#[tokio::test]
async fn a_removed_or_altered_hook_is_reinstalled_or_the_push_refused() {
    let fixture = Fixture::new();
    let head = fixture.head.path();
    let (wip, _) = conflicting_refs(head, &fixture.base, "wip\n", "head\n");
    let worktree = fixture.worktree("a");
    fixture
        .cache
        .checkout("repo-1", &remote(AGENT), &worktree)
        .await
        .unwrap();
    let pinned = remote(AGENT).unapplied_ref(&wip);
    let hooks = fixture.node.path().join("data").join("node-git-hooks");

    std::fs::remove_dir_all(&hooks).unwrap();
    assert!(!push_raw(&fixture.cache, &worktree, &format!("+HEAD:{pinned}")).await);
    assert_eq!(try_ref(head, &pinned), Some(wip.clone()));
    assert!(hooks.join("update").is_file(), "reinstalled");

    std::fs::write(hooks.join("update"), "#!/bin/sh\nexit 0\n").unwrap();
    assert!(!push_raw(&fixture.cache, &worktree, &format!("+HEAD:{pinned}")).await);
    assert_eq!(try_ref(head, &pinned), Some(wip.clone()));
    assert_eq!(
        std::fs::read_to_string(hooks.join("update")).unwrap(),
        UPDATE_HOOK
    );

    // The hooks directory cannot be made: no command, so no push.
    std::fs::remove_dir_all(&hooks).unwrap();
    std::fs::remove_dir_all(fixture.node.path().join("data")).unwrap();
    std::fs::write(fixture.node.path().join("data"), "not a directory").unwrap();
    assert!(service_command(GitService::ReceivePack, head, &remote(AGENT)).is_err());
    assert!(service_command(GitService::UploadPack, head, &remote(AGENT)).is_ok());
}

/// Startup clears whatever an earlier run left in the hooks directory.
#[test]
fn configuring_the_hooks_removes_stale_files() {
    let data = tempfile::tempdir().unwrap();
    let hooks = data.path().join("node-git-hooks");
    std::fs::create_dir_all(&hooks).unwrap();
    std::fs::write(hooks.join("stale"), "x").unwrap();
    std::fs::write(hooks.join("update"), "#!/bin/sh\nexit 0\n").unwrap();
    configure_receive_hooks(data.path()).unwrap();
    assert!(!hooks.join("stale").exists());
    assert_eq!(
        std::fs::read_to_string(hooks.join("update")).unwrap(),
        UPDATE_HOOK
    );
}

/// The machine's unpinned submodules: populated ones not among the pins,
/// top-most only, searched for under pinned parents; unpopulated ones are
/// skipped, and a checkout that is not a repository is an error.
#[test]
fn unpinned_submodules_are_the_populated_ones_outside_the_pins() {
    let root = tempfile::tempdir().unwrap();
    let run = |dir: &Path, args: &[&str]| {
        let mut all = vec![
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "protocol.file.allow=always",
        ];
        all.extend_from_slice(args);
        git(dir, &all)
    };
    let repo = |name: &str| {
        let dir = root.path().join("src").join(name);
        std::fs::create_dir_all(&dir).unwrap();
        run(&dir, &["init", "--quiet"]);
        std::fs::write(dir.join("f.txt"), name).unwrap();
        run(&dir, &["add", "f.txt"]);
        run(&dir, &["commit", "--quiet", "-m", name]);
        dir
    };
    let add = |dir: &Path, url: &Path, path: &str| {
        run(
            dir,
            &["submodule", "add", "--quiet", url.to_str().unwrap(), path],
        );
        run(dir, &["commit", "--quiet", "-m", path]);
    };
    let (inner, deep, absent) = (repo("q"), repo("v"), repo("d"));
    let pinned = repo("p");
    add(&pinned, &inner, "q");
    let unpinned = repo("u");
    add(&unpinned, &deep, "v");
    let work = root.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    run(&work, &["init", "--quiet"]);
    for (url, path) in [(&pinned, "p"), (&unpinned, "u"), (&absent, "d")] {
        add(&work, url, path);
    }
    run(
        &work,
        &["submodule", "update", "--quiet", "--init", "--recursive"],
    );
    run(&work, &["submodule", "deinit", "--quiet", "-f", "d"]);
    let pin = |path: &str| SubmodulePin {
        path: path.into(),
        name: path.into(),
        commit: String::new(),
        module_key: String::new(),
    };

    assert_eq!(
        unpinned_submodules(&work, &[pin("p")]).unwrap(),
        ["p/q", "u"]
    );
    assert_eq!(
        unpinned_submodules(&work, &[pin("p"), pin("p/q"), pin("u")]).unwrap(),
        ["u/v"]
    );
    assert!(unpinned_submodules(&root.path().join("missing"), &[]).is_err());
}

/// Forge remotes: the agent's, `…/modules/<key>/forge` for a submodule's,
/// and a module key that happens to be `forge` stays a module remote.
#[test]
fn forge_remote_urls_round_trip_and_reject_other_spellings() {
    let remote = remote(AGENT);
    let forge = remote.forge();
    assert_eq!(forge.url(), "intent://ws/ws-1/agents/agent-1/forge");
    let module = remote.forge_module("repo-1").unwrap();
    assert_eq!(
        module.url(),
        "intent://ws/ws-1/agents/agent-1/modules/repo-1/forge"
    );
    for parsed in [&forge, &module] {
        assert_eq!(&AgentRemote::parse(&parsed.url()).unwrap(), parsed);
        assert!(parsed.is_forge());
    }
    assert_eq!(module.module_key(), Some("repo-1"));
    assert_eq!(forge.module_key(), None);
    let named_forge = AgentRemote::parse("intent://ws/ws-1/agents/agent-1/modules/forge").unwrap();
    assert!(!named_forge.is_forge());
    assert_eq!(named_forge.module_key(), Some("forge"));
    for url in [
        "intent://ws/ws-1/agents/agent-1/forge/x",
        "intent://ws/ws-1/agents/agent-1/forge/forge",
        "intent://ws/ws-1/agents/agent-1/modules/repo-1/forge/x",
        "intent://ws/ws-1/agents/agent-1/modules//forge",
        "intent://ws/ws-1/agents/agent-1/modules/a/b/forge",
        "intent://ws/ws-1/homes/home-1/forge",
    ] {
        assert!(AgentRemote::parse(url).is_err(), "{url}");
    }
    assert!(remote.forge_module("a/b").is_err());
}

/// Head lists, and serves, a module forge remote only for a pin of the
/// agent's checkout that is still a submodule there with a GitHub
/// `origin`; a URL that repeats the root's or an earlier pin's is left out.
#[test]
fn forge_modules_follow_the_pins_and_github_origins() {
    let root = tempfile::tempdir().unwrap();
    let run = |dir: &Path, args: &[&str]| {
        let mut all = vec![
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "protocol.file.allow=always",
        ];
        all.extend_from_slice(args);
        git(dir, &all)
    };
    let repo = |name: &str| {
        let dir = root.path().join("src").join(name);
        std::fs::create_dir_all(&dir).unwrap();
        run(&dir, &["init", "--quiet"]);
        std::fs::write(dir.join("f.txt"), name).unwrap();
        run(&dir, &["add", "f.txt"]);
        run(&dir, &["commit", "--quiet", "-m", name]);
        dir
    };
    let work = root.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    run(&work, &["init", "--quiet"]);
    for path in ["gh", "local", "same", "root", "unpinned"] {
        let url = repo(path);
        run(
            &work,
            &["submodule", "add", "--quiet", url.to_str().unwrap(), path],
        );
    }
    run(&work, &["commit", "--quiet", "-m", "submodules"]);
    let origin = |path: &str, url: &str| {
        run(&work.join(path), &["remote", "set-url", "origin", url]);
    };
    origin("gh", "git@github.com:acme/gh.git");
    origin("same", "https://github.com/acme/gh.git");
    origin("root", FORGE_URL);
    origin("unpinned", "https://github.com/acme/unpinned.git");
    let pins: Vec<SubmodulePin> = submodule_pins(&work)
        .unwrap()
        .into_iter()
        .filter(|pin| pin.path != "unpinned")
        .collect();
    let key = |path: &str| {
        submodule_pins(&work)
            .unwrap()
            .into_iter()
            .find(|pin| pin.path == path)
            .unwrap()
            .module_key
    };

    let modules = forge::modules(&work, FORGE_URL, &pins);
    assert_eq!(
        modules,
        [ForgeFetchModule {
            path: "gh".into(),
            module_key: key("gh"),
            remote_url: "https://github.com/acme/gh.git".into(),
        }]
    );
    let (worktree, url) = forge::module(&work, &pins, &key("gh")).unwrap();
    assert_eq!(
        worktree,
        intent_core::canonicalize(&work).unwrap().join("gh")
    );
    assert_eq!(url, "https://github.com/acme/gh.git");
    // Not on GitHub, not pinned, or no such key: denied.
    for denied in [key("local"), key("unpinned"), "nope".to_owned()] {
        assert_eq!(
            forge::module(&work, &pins, &denied),
            Err(ModuleRefusal::Denied),
            "{denied}"
        );
    }
    // No longer populated: unavailable.
    run(&work, &["submodule", "deinit", "--quiet", "-f", "gh"]);
    assert!(matches!(
        forge::module(&work, &pins, &key("same")).map(|(_, url)| url),
        Ok(url) if url == "https://github.com/acme/gh.git"
    ));
    assert!(matches!(
        forge::module(
            &work,
            &pins,
            &pins.iter().find(|p| p.path == "gh").unwrap().module_key
        ),
        Err(ModuleRefusal::Unavailable(_))
    ));
}

const FORGE_URL: &str = "https://github.com/acme/widget.git";

fn try_config(dir: &Path, key: &str) -> Option<String> {
    let output = StdCommand::new("git")
        .arg("-C")
        .arg(dir)
        .args(["config", "--get", key])
        .output()
        .unwrap();
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn config_all(dir: &Path, scope_args: &[&str], key: &str) -> Vec<String> {
    let output = StdCommand::new("git")
        .arg("-C")
        .arg(dir)
        .arg("config")
        .args(scope_args)
        .args(["--get-all", key])
        .output()
        .unwrap();
    if !output.status.success() {
        return Vec::new();
    }
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(ToOwned::to_owned)
        .collect()
}

fn common_config(dir: &Path) -> String {
    Path::new(&git(
        dir,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    ))
    .join("config")
    .to_string_lossy()
    .into_owned()
}

fn commit_empty(dir: &Path, message: &str) {
    git(
        dir,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "--quiet",
            "--allow-empty",
            "-m",
            message,
        ],
    );
}

/// The forge branch and `origin` belong to one checkout of the shared
/// cache, keep the agent's uncommitted work, survive a relaunch (also one
/// stopped mid-rebase), go with a launch without `forge`, and the branch
/// goes with the checkout.
#[tokio::test]
async fn a_forge_checkout_gets_its_own_branch_and_origin() {
    let fixture = Fixture::new();
    let a = fixture.checkout("a").await;
    let b = fixture.checkout("b").await;
    std::fs::write(a.join("wip.txt"), "wip\n").unwrap();
    fixture
        .cache
        .set_forge(&a, "intent/a", FORGE_URL, "main")
        .await
        .unwrap();
    assert_eq!(git(&a, &["symbolic-ref", "HEAD"]), "refs/heads/intent/a");
    assert_eq!(git(&a, &["rev-parse", "HEAD"]), fixture.base);
    assert_eq!(std::fs::read_to_string(a.join("wip.txt")).unwrap(), "wip\n");
    assert_eq!(
        try_config(&a, "remote.origin.url").as_deref(),
        Some(FORGE_URL)
    );
    assert_eq!(
        try_config(&a, "branch.intent/a.merge").as_deref(),
        Some("refs/heads/main")
    );
    assert_eq!(try_config(&a, "push.default").as_deref(), Some("upstream"));
    assert_eq!(
        try_config(&b, "remote.origin.url"),
        None,
        "b sees no origin"
    );
    assert_eq!(try_config(&b, "push.default"), None);

    // A relaunch keeps the branch and the agent's commits on it.
    std::fs::write(a.join("wip.txt"), "more\n").unwrap();
    git(&a, &["add", "wip.txt"]);
    git(
        &a,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-qm",
            "x",
        ],
    );
    let moved = git(&a, &["rev-parse", "HEAD"]);
    fixture
        .cache
        .set_forge(&a, "intent/a", FORGE_URL, "main")
        .await
        .unwrap();
    assert_eq!(git(&a, &["rev-parse", "intent/a"]), moved);

    // Stopped mid-rebase (detached, rebase state present): no switch.
    git(&a, &["checkout", "-q", "--detach"]);
    let rebase = git(
        &a,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--git-path",
            "rebase-merge",
        ],
    );
    std::fs::create_dir_all(&rebase).unwrap();
    fixture
        .cache
        .set_forge(&a, "intent/a", FORGE_URL, "main")
        .await
        .unwrap();
    assert_eq!(git(&a, &["rev-parse", "--abbrev-ref", "HEAD"]), "HEAD");
    std::fs::remove_dir_all(&rebase).unwrap();

    // A launch without forge: no origin or branch tracking.
    fixture.cache.clear_forge(&a, "intent/a").await;
    assert_eq!(try_config(&a, "remote.origin.url"), None);
    assert_eq!(try_config(&a, "push.default"), None);
    assert_eq!(try_config(&a, "branch.intent/a.remote"), None);
    assert_eq!(try_config(&a, "branch.intent/a.merge"), None);

    // The branch goes with the checkout.
    fixture.cache.remove("repo-1", &a).await.unwrap();
    fixture.cache.delete_branch("intent/a").await;
    assert_eq!(try_ref(&b, "refs/heads/intent/a"), None);
}

/// A home checkout, shared by its agents, goes from a detached `HEAD` to
/// the home branch (keeping uncommitted work); one already on a branch,
/// one detached away from an existing home branch, and one mid-rebase stay
/// where they are. The home branch tracks the workspace branch every time.
#[tokio::test]
async fn a_home_forge_moves_only_a_fresh_detached_checkout_to_the_home_branch() {
    let fixture = Fixture::new();
    let home = fixture.checkout("home").await;
    let other = fixture.checkout("other").await;
    std::fs::write(home.join("wip.txt"), "wip\n").unwrap();
    assert!(
        fixture
            .cache
            .set_home_forge(&home, "intent/home/h", FORGE_URL, "main")
            .await
            .unwrap(),
        "on the home branch"
    );
    assert_eq!(
        git(&home, &["symbolic-ref", "HEAD"]),
        "refs/heads/intent/home/h"
    );
    assert_eq!(git(&home, &["rev-parse", "HEAD"]), fixture.base);
    assert_eq!(
        std::fs::read_to_string(home.join("wip.txt")).unwrap(),
        "wip\n"
    );
    assert_eq!(
        try_config(&home, "remote.origin.url").as_deref(),
        Some(FORGE_URL)
    );
    assert_eq!(
        try_config(&home, "branch.intent/home/h.merge").as_deref(),
        Some("refs/heads/main")
    );
    assert_eq!(
        try_config(&home, "push.default").as_deref(),
        Some("upstream")
    );
    assert_eq!(try_config(&other, "remote.origin.url"), None);

    // An agent's own branch in the home stays checked out.
    git(&home, &["switch", "-q", "-c", "bugfix/x"]);
    assert!(
        !fixture
            .cache
            .set_home_forge(&home, "intent/home/h", FORGE_URL, "main")
            .await
            .unwrap(),
        "not on the home branch"
    );
    assert_eq!(git(&home, &["symbolic-ref", "HEAD"]), "refs/heads/bugfix/x");
    assert_eq!(
        try_config(&home, "branch.intent/home/h.merge").as_deref(),
        Some("refs/heads/main")
    );

    // Detached on purpose while the home branch exists: neither moves.
    git(
        &home,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "on bugfix",
        ],
    );
    git(&home, &["checkout", "-q", "--detach"]);
    assert!(
        !fixture
            .cache
            .set_home_forge(&home, "intent/home/h", FORGE_URL, "main")
            .await
            .unwrap(),
        "not on the home branch"
    );
    assert_eq!(git(&home, &["rev-parse", "--abbrev-ref", "HEAD"]), "HEAD");
    assert_eq!(git(&home, &["rev-parse", "intent/home/h"]), fixture.base);

    // Mid-rebase with no home branch yet: no switch.
    git(&home, &["branch", "-q", "-D", "intent/home/h"]);
    let rebase = git(
        &home,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--git-path",
            "rebase-merge",
        ],
    );
    std::fs::create_dir_all(&rebase).unwrap();
    assert!(
        !fixture
            .cache
            .set_home_forge(&home, "intent/home/h", FORGE_URL, "main")
            .await
            .unwrap(),
        "not on the home branch"
    );
    assert_eq!(git(&home, &["rev-parse", "--abbrev-ref", "HEAD"]), "HEAD");
    assert_eq!(try_ref(&home, "refs/heads/intent/home/h"), None);
    std::fs::remove_dir_all(&rebase).unwrap();
}

/// Branch upstream tracking lives in the local repository config while
/// `origin` and `push.default` stay worktree-scoped: setting upstream via
/// Git (`branch --set-upstream-to` or `push -u`) before or after forge
/// setup, or repeating `set_forge`, leaves one upstream entry and keeps
/// plain `git push` working without leaking `origin` to sibling checkouts.
#[tokio::test]
async fn forge_upstream_survives_git_tracking_before_and_after_setup() {
    let fixture = Fixture::new();
    let remote_a = fixture.node.path().join("forge-a.git");
    let remote_b = fixture.node.path().join("forge-b.git");
    for bare in [&remote_a, &remote_b] {
        std::fs::create_dir_all(bare).unwrap();
        git(bare, &["init", "--quiet", "--bare"]);
    }
    let url_a = remote_a.to_str().unwrap().to_owned();
    let url_b = remote_b.to_str().unwrap().to_owned();

    let a = fixture.checkout("a").await;
    let b = fixture.checkout("b").await;
    let common = common_config(&a);

    fixture
        .cache
        .set_forge(&a, "intent/a", &url_a, "main")
        .await
        .unwrap();

    // `origin` and `push.default` stay worktree-scoped; branch tracking is local.
    assert_eq!(
        config_all(&a, &["--worktree"], "remote.origin.url"),
        vec![url_a.clone()]
    );
    assert_eq!(
        config_all(&a, &["--worktree"], "remote.origin.fetch"),
        vec!["+refs/heads/*:refs/remotes/origin/*".to_owned()]
    );
    assert_eq!(
        config_all(&a, &["--worktree"], "push.default"),
        vec!["upstream".to_owned()]
    );
    assert!(config_all(&a, &["--file", &common], "remote.origin.url").is_empty());
    assert!(config_all(&a, &["--file", &common], "remote.origin.fetch").is_empty());
    assert!(config_all(&a, &["--file", &common], "push.default").is_empty());
    assert_eq!(
        config_all(&a, &["--file", &common], "branch.intent/a.remote"),
        vec!["origin".to_owned()]
    );
    assert_eq!(
        config_all(&a, &["--file", &common], "branch.intent/a.merge"),
        vec!["refs/heads/main".to_owned()]
    );
    assert!(config_all(&a, &["--worktree"], "branch.intent/a.remote").is_empty());
    assert!(config_all(&a, &["--worktree"], "branch.intent/a.merge").is_empty());
    assert_eq!(try_config(&b, "remote.origin.url"), None);
    assert_eq!(try_config(&b, "remote.origin.fetch"), None);
    assert_eq!(try_config(&b, "push.default"), None);

    // Initial plain `git push` lands on `main`.
    commit_empty(&a, "initial push");
    git(&a, &["push", "--quiet"]);
    assert_eq!(
        git(&remote_a, &["log", "-1", "--format=%s", "main"]),
        "initial push"
    );

    // Git setting upstream AFTER `set_forge` updates the same config entry.
    git(&a, &["fetch", "--quiet", "origin"]);
    git(&a, &["branch", "--set-upstream-to=origin/main"]);
    assert_eq!(
        config_all(&a, &[], "branch.intent/a.remote"),
        vec!["origin".to_owned()]
    );
    assert_eq!(
        config_all(&a, &[], "branch.intent/a.merge"),
        vec!["refs/heads/main".to_owned()]
    );
    assert!(config_all(&a, &["--worktree"], "branch.intent/a.merge").is_empty());
    commit_empty(&a, "after set-upstream-to");
    git(&a, &["push", "--quiet"]);
    assert_eq!(
        git(&remote_a, &["log", "-1", "--format=%s", "main"]),
        "after set-upstream-to"
    );

    // `git push -u` and repeated `set_forge` relaunches keep a single upstream.
    commit_empty(&a, "via push -u");
    git(
        &a,
        &["push", "--quiet", "-u", "origin", "HEAD:refs/heads/main"],
    );
    for _ in 0..2 {
        fixture
            .cache
            .set_forge(&a, "intent/a", &url_a, "main")
            .await
            .unwrap();
    }
    assert_eq!(
        config_all(&a, &[], "branch.intent/a.remote"),
        vec!["origin".to_owned()]
    );
    assert_eq!(
        config_all(&a, &[], "branch.intent/a.merge"),
        vec!["refs/heads/main".to_owned()]
    );
    commit_empty(&a, "after relaunch");
    git(&a, &["push", "--quiet"]);
    assert_eq!(
        git(&remote_a, &["log", "-1", "--format=%s", "main"]),
        "after relaunch"
    );

    // Upstream tracking set via Git BEFORE `set_forge` is replaced cleanly,
    // and sibling `b` stays isolated on its own remote URL.
    git(&b, &["switch", "--quiet", "-c", "intent/b"]);
    git(
        &b,
        &["config", "--local", "branch.intent/b.remote", "origin"],
    );
    git(
        &b,
        &[
            "config",
            "--local",
            "branch.intent/b.merge",
            "refs/heads/stale",
        ],
    );
    fixture
        .cache
        .set_forge(&b, "intent/b", &url_b, "feature")
        .await
        .unwrap();
    assert_eq!(
        config_all(&b, &[], "branch.intent/b.remote"),
        vec!["origin".to_owned()]
    );
    assert_eq!(
        config_all(&b, &[], "branch.intent/b.merge"),
        vec!["refs/heads/feature".to_owned()]
    );
    assert!(config_all(&b, &["--worktree"], "branch.intent/b.merge").is_empty());
    commit_empty(&b, "sibling feature push");
    git(&b, &["push", "--quiet"]);
    assert_eq!(
        git(&remote_b, &["log", "-1", "--format=%s", "feature"]),
        "sibling feature push"
    );
    assert_eq!(try_ref(&remote_a, "refs/heads/feature"), None);
}

/// Existing checkouts that already have worktree-scoped `branch.<local>`
/// entries self-heal on relaunch (`set_forge` and `set_home_forge`), and
/// `delete_branch` drops the branch's local tracking section from the cache.
#[tokio::test]
async fn forge_config_self_heals_legacy_worktree_upstream_and_home_relaunch() {
    let fixture = Fixture::new();
    let remote = fixture.node.path().join("forge-home.git");
    std::fs::create_dir_all(&remote).unwrap();
    git(&remote, &["init", "--quiet", "--bare"]);
    let url = remote.to_str().unwrap().to_owned();

    let home = fixture.checkout("home").await;
    let other = fixture.checkout("other").await;

    assert!(fixture
        .cache
        .set_home_forge(&home, "intent/home/h", &url, "feat")
        .await
        .unwrap());
    commit_empty(&home, "home initial");
    git(&home, &["push", "--quiet"]);

    // Reproduce a pre-fix checkout where `branch.<local>.{remote,merge}` exist
    // in both `config` and `config.worktree`, breaking plain `git push`.
    git(
        &home,
        &[
            "config",
            "--worktree",
            "--replace-all",
            "branch.intent/home/h.remote",
            "origin",
        ],
    );
    git(
        &home,
        &[
            "config",
            "--worktree",
            "--replace-all",
            "branch.intent/home/h.merge",
            "refs/heads/feat",
        ],
    );
    assert_eq!(
        config_all(&home, &[], "branch.intent/home/h.merge").len(),
        2
    );
    let broken_push = StdCommand::new("git")
        .arg("-C")
        .arg(&home)
        .arg("push")
        .output()
        .unwrap();
    assert!(!broken_push.status.success());
    let stderr = String::from_utf8_lossy(&broken_push.stderr);
    assert!(stderr.contains("multiple upstream"), "stderr: {stderr}");

    // Relaunching `set_home_forge` removes the worktree-scoped copy and heals push.
    assert!(fixture
        .cache
        .set_home_forge(&home, "intent/home/h", &url, "feat")
        .await
        .unwrap());
    assert!(config_all(&home, &["--worktree"], "branch.intent/home/h.remote").is_empty());
    assert!(config_all(&home, &["--worktree"], "branch.intent/home/h.merge").is_empty());
    assert_eq!(
        config_all(&home, &[], "branch.intent/home/h.remote"),
        vec!["origin".to_owned()]
    );
    assert_eq!(
        config_all(&home, &[], "branch.intent/home/h.merge"),
        vec!["refs/heads/feat".to_owned()]
    );
    assert_eq!(try_config(&other, "remote.origin.url"), None);
    assert_eq!(try_config(&other, "push.default"), None);
    commit_empty(&home, "after self-heal");
    git(&home, &["push", "--quiet"]);
    assert_eq!(
        git(&remote, &["log", "-1", "--format=%s", "feat"]),
        "after self-heal"
    );

    // Git tracking updates (`branch --set-upstream-to` and `push -u`) followed
    // by repeated `set_home_forge` calls leave a single upstream and allow push.
    git(&home, &["fetch", "--quiet", "origin"]);
    git(&home, &["branch", "--set-upstream-to=origin/feat"]);
    commit_empty(&home, "home push -u");
    git(
        &home,
        &["push", "--quiet", "-u", "origin", "HEAD:refs/heads/feat"],
    );
    assert!(fixture
        .cache
        .set_home_forge(&home, "intent/home/h", &url, "feat")
        .await
        .unwrap());
    assert_eq!(
        config_all(&home, &[], "branch.intent/home/h.merge"),
        vec!["refs/heads/feat".to_owned()]
    );
    commit_empty(&home, "home final push");
    git(&home, &["push", "--quiet"]);
    assert_eq!(
        git(&remote, &["log", "-1", "--format=%s", "feat"]),
        "home final push"
    );

    // Removing the home worktree and deleting its branch clears the cache's
    // local `branch.<local>` tracking section.
    fixture.cache.remove("repo-1", &home).await.unwrap();
    fixture.cache.delete_branch("intent/home/h").await;
    assert_eq!(try_ref(&other, "refs/heads/intent/home/h"), None);
    assert_eq!(try_config(&other, "branch.intent/home/h.remote"), None);
    assert_eq!(try_config(&other, "branch.intent/home/h.merge"), None);
}

/// The hook takes only refs under the receiving session's own prefix: a
/// home session cannot write a ref that merely contains its names
/// (`home/rewritten/agents/x/head`), a pin of its own, or an agent's ref;
/// an agent session cannot write another agent's; no prefix, no push.
#[cfg(unix)]
#[test]
fn the_hook_stays_inside_the_sessions_prefix() {
    // Its own copy: the installed hooks directory is process-wide state
    // the other tests' pushes use.
    let data = tempfile::tempdir().unwrap();
    let hook = data.path().join("update");
    std::fs::write(&hook, UPDATE_HOOK).unwrap();
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let zero = "0".repeat(40);
    let sha = "a".repeat(40);
    let allowed = |prefix: Option<&str>, name: &str| {
        let mut command = std::process::Command::new(&hook);
        command
            .args([name, zero.as_str(), sha.as_str()])
            .env_remove(PREFIX_ENV);
        if let Some(prefix) = prefix {
            command.env(PREFIX_ENV, prefix);
        }
        command.output().unwrap().status.success()
    };
    let home = "refs/intent/ws/w1/home/";
    let agent = "refs/intent/ws/w1/agents/a1/";
    for name in ["head", "wip"] {
        assert!(allowed(Some(home), &format!("{home}{name}")), "home {name}");
        assert!(
            allowed(Some(agent), &format!("{agent}{name}")),
            "agent {name}"
        );
    }
    for refused in [
        format!("{home}rewritten/agents/x/head"),
        format!("{home}orphaned/agents/x/wip"),
        format!("{home}rewritten/{sha}"),
        format!("{home}head/extra"),
        format!("{agent}head"),
        "refs/intent/ws/w2/home/head".to_owned(),
    ] {
        assert!(
            !allowed(Some(home), &refused),
            "home session wrote {refused}"
        );
    }
    assert!(!allowed(Some(agent), "refs/intent/ws/w1/agents/a2/head"));
    assert!(!allowed(Some(agent), &format!("{home}head")));
    assert!(
        !allowed(None, &format!("{agent}head")),
        "no prefix, no push"
    );
    assert!(
        !allowed(Some("refs/"), "refs/heads/main"),
        "a prefix outside refs/intent/ws"
    );
}

/// A moved home's last push lands only in `home/orphaned/<orphanedAt>/`,
/// create-only: its `wip` commit is the same for the same tree, so a retry
/// (an ack lost after the push) lands again, while another commit or any
/// other ref, `home/head` and `home/wip` included, is refused.
#[tokio::test]
async fn a_moved_homes_last_push_creates_only_its_orphaned_refs() {
    let fixture = Fixture::new();
    let worktree = fixture.checkout("a").await;
    let head = fixture.head.path();
    write_file(&worktree, "dirty.txt", "left behind\n");
    let home = AgentRemote::home(WS, "home-1").unwrap();
    assert!(remote(AGENT).orphaned("20261114T140107Z").is_err());
    assert!(home.orphaned("2026-11-14T14:01:07Z").is_err());
    let orphaned = home.orphaned("20261114T140107Z").unwrap();
    assert_eq!(
        orphaned.ref_name(AgentRef::Head),
        "refs/intent/ws/ws-1/home/orphaned/20261114T140107Z/head"
    );
    let first = fixture
        .cache
        .git
        .push_wip(&worktree, &orphaned)
        .await
        .unwrap();
    assert_eq!(
        try_ref(head, &orphaned.ref_name(AgentRef::Head)),
        Some(first.head.clone())
    );
    assert_eq!(
        try_ref(head, &orphaned.ref_name(AgentRef::Wip)),
        Some(first.wip.clone())
    );
    assert_ne!(first.head, first.wip);
    // Only the backend keeps them: nothing would ever prune them here.
    assert_eq!(try_ref(&worktree, &orphaned.ref_name(AgentRef::Head)), None);
    let again = fixture
        .cache
        .git
        .push_wip(&worktree, &orphaned)
        .await
        .unwrap();
    assert_eq!(again, first, "a retried push is the same push");
    // Another tree is another wip: the refs are create-only.
    write_file(&worktree, "dirty.txt", "changed since\n");
    assert!(fixture
        .cache
        .git
        .push_wip(&worktree, &orphaned)
        .await
        .is_err());
    assert_eq!(
        try_ref(head, &orphaned.ref_name(AgentRef::Wip)),
        Some(first.wip.clone())
    );
    // Only those two refs: not the home's own, nor another move's.
    let url = fixture.cache.git.remote_url(&orphaned);
    for target in [
        home.ref_name(AgentRef::Head),
        home.ref_name(AgentRef::Wip),
        format!("{}orphaned/20200101T000000Z/head", home.ref_prefix()),
        format!("{}orphaned/20261114T140107Z/other", home.ref_prefix()),
    ] {
        let pushed = fixture
            .cache
            .git
            .git(
                &worktree,
                &["push", "--quiet", &url, &format!("+HEAD:{target}")],
            )
            .await;
        assert!(pushed.is_err(), "{target} accepted");
        assert_eq!(try_ref(head, &target), None, "{target} written");
    }
    // Without the stop's authority the orphaned refs are never a push's.
    let url = fixture.cache.git.remote_url(&home);
    let target = format!("{}orphaned/20261114T150000Z/head", home.ref_prefix());
    let pushed = fixture
        .cache
        .git
        .git(
            &worktree,
            &["push", "--quiet", &url, &format!("HEAD:{target}")],
        )
        .await;
    assert!(pushed.is_err());
    assert_eq!(try_ref(head, &target), None);
}

#[test]
fn an_orphaned_receive_session_names_its_refs_to_the_hook() {
    let data = tempfile::tempdir().unwrap();
    configure_receive_hooks(data.path()).unwrap();
    let home = AgentRemote::home(WS, "home-1").unwrap();
    let env = |remote: &AgentRemote, service| {
        service_command(service, Path::new("/repo"), remote)
            .unwrap()
            .as_std()
            .get_envs()
            .find(|(key, _)| *key == ORPHANED_ENV)
            .and_then(|(_, value)| value.map(|v| v.to_string_lossy().into_owned()))
    };
    let orphaned = home.orphaned("20261114T140107Z").unwrap();
    assert_eq!(
        env(&orphaned, GitService::ReceivePack).as_deref(),
        Some("20261114T140107Z")
    );
    assert_eq!(env(&home, GitService::ReceivePack), None);
    assert_eq!(env(&orphaned, GitService::UploadPack), None);
}

/// Copies fall back to bytes where this disk cannot copy on write.
fn allow_warm_byte_copy() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| std::env::set_var(super::WARM_BYTE_COPY_ENV, "1"));
}

const WARM: &str = "warm script";

/// `worktree`, ignoring `rules` as its own `.gitignore` would.
fn ignoring(worktree: std::path::PathBuf, rules: &str) -> std::path::PathBuf {
    let exclude = git(&worktree, &["rev-parse", "--git-path", "info/exclude"]);
    let exclude = worktree.join(exclude);
    std::fs::create_dir_all(exclude.parent().unwrap()).unwrap();
    std::fs::write(exclude, rules).unwrap();
    worktree
}

/// A warm template whose script left an ignored directory, an ignored
/// file and an untracked directory that is not ignored.
async fn warm_template(fixture: &Fixture) {
    let built = fixture
        .cache
        .warm_build("repo-1", &fixture.base, &[], WARM, async |dir| {
            std::fs::write(dir.join(".gitignore"), "node_modules/\n*.log\n").unwrap();
            std::fs::create_dir_all(dir.join("node_modules/pkg")).unwrap();
            std::fs::write(dir.join("node_modules/pkg/index.js"), "warm\n").unwrap();
            std::fs::write(dir.join("build.log"), "log\n").unwrap();
            std::fs::create_dir_all(dir.join("scratch")).unwrap();
            std::fs::write(dir.join("scratch/notes"), "untracked\n").unwrap();
            true
        })
        .await
        .unwrap();
    assert!(built);
}

#[tokio::test]
async fn a_new_checkout_gets_only_the_warm_templates_ignored_directories() {
    allow_warm_byte_copy();
    let fixture = Fixture::new();
    assert_eq!(
        fixture
            .cache
            .warm_copy("repo-1", &fixture.worktree("none"), &[])
            .await
            .unwrap(),
        None,
        "no template yet"
    );
    fixture.checkout("first").await;
    warm_template(&fixture).await;

    let worktree = ignoring(fixture.checkout("second").await, "node_modules/\n");
    let copied = fixture
        .cache
        .warm_copy("repo-1", &worktree, &[])
        .await
        .unwrap();
    assert_eq!(copied, Some(WarmCopied { dirs: 1 }));
    assert_eq!(
        std::fs::read_to_string(worktree.join("node_modules/pkg/index.js")).unwrap(),
        "warm\n"
    );
    assert!(!worktree.join("build.log").exists(), "an ignored file");
    assert!(!worktree.join("scratch").exists(), "not ignored");
}

#[tokio::test]
async fn a_warm_copy_skips_what_the_checkout_does_not_ignore() {
    allow_warm_byte_copy();
    let fixture = Fixture::new();
    fixture.checkout("first").await;
    warm_template(&fixture).await;
    let worktree = fixture.checkout("second").await;

    let copied = fixture
        .cache
        .warm_copy("repo-1", &worktree, &[])
        .await
        .unwrap();
    assert_eq!(copied, Some(WarmCopied { dirs: 0 }));
    assert!(!worktree.join("node_modules").exists());
    assert_eq!(git(&worktree, &["status", "--porcelain"]), "");
}

#[tokio::test]
async fn a_warm_copy_never_replaces_what_the_checkout_has() {
    allow_warm_byte_copy();
    let fixture = Fixture::new();
    fixture.checkout("first").await;
    warm_template(&fixture).await;
    let worktree = ignoring(fixture.checkout("second").await, "node_modules/\n");
    std::fs::create_dir_all(worktree.join("node_modules")).unwrap();
    std::fs::write(worktree.join("node_modules/own"), "mine\n").unwrap();

    let copied = fixture
        .cache
        .warm_copy("repo-1", &worktree, &[])
        .await
        .unwrap();
    assert_eq!(copied, Some(WarmCopied { dirs: 0 }));
    assert_eq!(
        std::fs::read_to_string(worktree.join("node_modules/own")).unwrap(),
        "mine\n"
    );
    assert!(!worktree.join("node_modules/pkg").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn a_warm_copy_never_writes_through_a_symlink_in_the_checkout() {
    allow_warm_byte_copy();
    let fixture = Fixture::new();
    fixture.checkout("first").await;
    let built = fixture
        .cache
        .warm_build("repo-1", &fixture.base, &[], WARM, async |dir| {
            std::fs::write(dir.join(".gitignore"), "node_modules/\n").unwrap();
            std::fs::create_dir_all(dir.join("app/node_modules")).unwrap();
            std::fs::write(dir.join("app/node_modules/x"), "warm\n").unwrap();
            true
        })
        .await
        .unwrap();
    assert!(built);
    let worktree = ignoring(fixture.checkout("second").await, "node_modules/\n");
    let outside = fixture.node.path().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::os::unix::fs::symlink(&outside, worktree.join("app")).unwrap();

    assert!(fixture
        .cache
        .warm_copy("repo-1", &worktree, &[])
        .await
        .is_err());
    assert!(!outside.join("node_modules").exists());
}

#[tokio::test]
async fn a_failed_warm_script_keeps_the_previous_template() {
    allow_warm_byte_copy();
    let fixture = Fixture::new();
    fixture.checkout("first").await;
    warm_template(&fixture).await;
    let failed = fixture
        .cache
        .warm_build(
            "repo-1",
            &fixture.base,
            &[],
            "another script",
            async |dir| {
                std::fs::create_dir_all(dir.join("node_modules/broken")).unwrap();
                false
            },
        )
        .await
        .unwrap();
    assert!(!failed);
    let builds: Vec<_> = std::fs::read_dir(fixture.node.path().join("cache/repo-1.warm"))
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().is_dir())
        .collect();
    assert_eq!(builds.len(), 1, "the failed build was deleted");
    // Only the worktrees of the template and the first checkout are left.
    let worktrees = git(
        &fixture.node.path().join("cache/repo-1.git"),
        &["worktree", "list", "--porcelain"],
    );
    assert_eq!(worktrees.matches("worktree ").count(), 3, "{worktrees}");

    let worktree = ignoring(fixture.checkout("second").await, "node_modules/\n");
    fixture
        .cache
        .warm_copy("repo-1", &worktree, &[])
        .await
        .unwrap();
    assert!(worktree.join("node_modules/pkg/index.js").exists());
    assert!(!worktree.join("node_modules/broken").exists());
}

#[tokio::test]
async fn a_warm_template_is_due_when_missing_old_or_built_by_another_script() {
    allow_warm_byte_copy();
    let fixture = Fixture::new();
    assert!(fixture.cache.warm_build_due("repo-1", WARM, 24));
    fixture.checkout("first").await;
    warm_template(&fixture).await;
    assert!(!fixture.cache.warm_build_due("repo-1", WARM, 24));
    assert!(fixture.cache.warm_build_due("repo-1", "changed", 24));
    let state = fixture.node.path().join("cache/repo-1.warm/state.json");
    let mut body: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&state).unwrap()).unwrap();
    body["builtAt"] = serde_json::json!(body["builtAt"].as_u64().unwrap() - 24 * 3600);
    std::fs::write(&state, body.to_string()).unwrap();
    assert!(fixture.cache.warm_build_due("repo-1", WARM, 24));
    assert!(!fixture.cache.warm_build_due("repo-1", WARM, 48));
}

#[tokio::test]
async fn a_failed_warm_script_is_not_run_again_until_the_refresh_interval() {
    allow_warm_byte_copy();
    let fixture = Fixture::new();
    fixture.checkout("first").await;
    let failed = fixture
        .cache
        .warm_build("repo-1", &fixture.base, &[], WARM, async |_| false)
        .await
        .unwrap();
    assert!(!failed);
    assert!(!fixture.cache.warm_build_due("repo-1", WARM, 24));
    assert!(fixture.cache.warm_build_due("repo-1", "fixed script", 24));
    let marker = fixture.node.path().join("cache/repo-1.warm/failed.json");
    let mut body: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&marker).unwrap()).unwrap();
    body["failedAt"] = serde_json::json!(body["failedAt"].as_u64().unwrap() - 24 * 3600);
    std::fs::write(&marker, body.to_string()).unwrap();
    assert!(fixture.cache.warm_build_due("repo-1", WARM, 24));

    warm_template(&fixture).await;
    assert!(!marker.exists(), "a published build clears the failure");
}

#[tokio::test]
async fn a_warm_copy_checks_more_ignored_directories_than_a_pipe_holds() {
    allow_warm_byte_copy();
    let fixture = Fixture::new();
    fixture.checkout("first").await;
    // Each name is about 100 bytes: 2,000 of them overflow a 64 KiB pipe
    // both ways.
    let pad = "x".repeat(90);
    let names: Vec<String> = (0..2000).map(|i| format!("gen-{i:05}-{pad}")).collect();
    let built = fixture
        .cache
        .warm_build("repo-1", &fixture.base, &[], WARM, async |dir| {
            std::fs::write(dir.join(".gitignore"), "gen-*/\n").unwrap();
            for name in &names {
                std::fs::create_dir_all(dir.join(name)).unwrap();
                std::fs::write(dir.join(name).join("out"), "").unwrap();
            }
            true
        })
        .await
        .unwrap();
    assert!(built);
    let worktree = ignoring(fixture.checkout("second").await, "gen-*/\n");

    let copied = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(60)),
        fixture.cache.warm_copy("repo-1", &worktree, &[]),
    )
    .await
    .expect("the ignore check stalled")
    .unwrap();
    assert_eq!(copied, Some(WarmCopied { dirs: names.len() }));
}

#[test]
fn delete_workspace_refs_prunes_superproject_and_submodules_only_for_that_workspace() {
    let repo_dir = init_repo("del-ws-refs");
    commit_file(repo_dir.path(), "a.txt", "one\n");
    let head = git(repo_dir.path(), &["rev-parse", "HEAD"]);

    // Seed real bare-style submodule git dirs under .git/modules/sub and nested
    // .git/modules/sub/modules/deep (matching git's actual module layout).
    let sub_git = repo_dir.path().join(".git/modules/sub");
    std::fs::create_dir_all(&sub_git).unwrap();
    git(&sub_git, &["init", "--bare", "-b", "main"]);
    let sub_src = init_repo("del-ws-sub-src");
    commit_file(sub_src.path(), "s.txt", "sub\n");
    let sub_head = git(sub_src.path(), &["rev-parse", "HEAD"]);
    git(
        sub_src.path(),
        &["push", sub_git.to_str().unwrap(), "HEAD:refs/heads/main"],
    );

    let deep_git = sub_git.join("modules/deep");
    std::fs::create_dir_all(&deep_git).unwrap();
    git(&deep_git, &["init", "--bare", "-b", "main"]);
    git(
        sub_src.path(),
        &["push", deep_git.to_str().unwrap(), "HEAD:refs/heads/main"],
    );

    // An external bare repo linked via a symlink under .git/modules must NEVER
    // be traversed or modified.
    let outside = tempfile::tempdir().unwrap();
    let outside_git = outside.path().join("outside.git");
    std::fs::create_dir_all(&outside_git).unwrap();
    git(&outside_git, &["init", "--bare", "-b", "main"]);
    git(
        sub_src.path(),
        &[
            "push",
            outside_git.to_str().unwrap(),
            "HEAD:refs/heads/main",
        ],
    );
    git(
        &outside_git,
        &[
            "update-ref",
            "refs/intent/ws/ws-del/agents/a1/head",
            &sub_head,
        ],
    );
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside_git, repo_dir.path().join(".git/modules/escaped")).unwrap();

    for r in [
        "refs/intent/ws/ws-del/agents/a1/base",
        "refs/intent/ws/ws-del/agents/a1/head",
        "refs/intent/ws/ws-del/agents/a1/wip",
        "refs/intent/ws/ws-del/agents/a1/unapplied/deadbeef",
        "refs/intent/ws/ws-del/home/head",
        "refs/intent/ws/ws-keep/agents/a1/head",
    ] {
        git(repo_dir.path(), &["update-ref", r, &head]);
    }
    for r in [
        "refs/intent/ws/ws-del/agents/a1/base",
        "refs/intent/ws/ws-del/agents/a1/head",
        "refs/intent/ws/ws-keep/agents/a1/head",
    ] {
        git(&sub_git, &["update-ref", r, &sub_head]);
        git(&deep_git, &["update-ref", r, &sub_head]);
    }

    let deleted = delete_workspace_refs(repo_dir.path(), "ws-del").unwrap();
    assert_eq!(deleted, 9);
    for r in [
        "refs/intent/ws/ws-del/agents/a1/base",
        "refs/intent/ws/ws-del/agents/a1/head",
        "refs/intent/ws/ws-del/agents/a1/wip",
        "refs/intent/ws/ws-del/agents/a1/unapplied/deadbeef",
        "refs/intent/ws/ws-del/home/head",
    ] {
        assert_eq!(try_ref(repo_dir.path(), r), None, "expected {r} deleted");
    }
    assert_eq!(
        try_ref(repo_dir.path(), "refs/intent/ws/ws-keep/agents/a1/head"),
        Some(head.clone()),
        "other workspace refs stay"
    );
    for module_git in [&sub_git, &deep_git] {
        assert_eq!(
            try_ref(module_git, "refs/intent/ws/ws-del/agents/a1/base"),
            None
        );
        assert_eq!(
            try_ref(module_git, "refs/intent/ws/ws-del/agents/a1/head"),
            None
        );
        assert_eq!(
            try_ref(module_git, "refs/intent/ws/ws-keep/agents/a1/head"),
            Some(sub_head.clone())
        );
    }
    assert_eq!(
        try_ref(&outside_git, "refs/intent/ws/ws-del/agents/a1/head"),
        Some(sub_head),
        "symlinked modules/ entry outside repo must never be traversed"
    );
    assert!(delete_workspace_refs(repo_dir.path(), "../bad").is_err());
}

#[test]
fn delete_agent_work_refs_drops_head_wip_unapplied_and_keeps_base() {
    let repo_dir = init_repo("del-agent-refs");
    commit_file(repo_dir.path(), "a.txt", "one\n");
    let head = git(repo_dir.path(), &["rev-parse", "HEAD"]);

    let target = AgentRemote::new("ws-1", "agent-1").unwrap();
    let other = AgentRemote::new("ws-1", "agent-2").unwrap();
    for r in [
        target.ref_name(AgentRef::Base),
        target.ref_name(AgentRef::Head),
        target.ref_name(AgentRef::Wip),
        target.unapplied_ref(&head),
        other.ref_name(AgentRef::Head),
    ] {
        git(repo_dir.path(), &["update-ref", &r, &head]);
    }

    let deleted = delete_agent_work_refs(repo_dir.path(), &target).unwrap();
    assert_eq!(deleted, 3);
    assert_eq!(
        try_ref(repo_dir.path(), &target.ref_name(AgentRef::Base)),
        Some(head.clone())
    );
    assert_eq!(
        try_ref(repo_dir.path(), &target.ref_name(AgentRef::Head)),
        None
    );
    assert_eq!(
        try_ref(repo_dir.path(), &target.ref_name(AgentRef::Wip)),
        None
    );
    assert_eq!(try_ref(repo_dir.path(), &target.unapplied_ref(&head)), None);
    assert_eq!(
        try_ref(repo_dir.path(), &other.ref_name(AgentRef::Head)),
        Some(head)
    );
}

/// The caches' lock names its holder and its waiters for a live runner's
/// status, and forgets a waiter whose wait was cancelled.
#[tokio::test]
async fn the_cache_lock_status_names_its_holder_and_waiters() {
    let lock = SerialLock::default();
    assert_eq!(lock.status(), LockStatus::default());

    let held = lock.lock("checkout").await;
    let seed = lock.lock("seed");
    tokio::pin!(seed);
    tokio::select! {
        biased;
        _ = &mut seed => panic!("the seed waits behind the checkout"),
        () = tokio::task::yield_now() => {}
    }
    {
        let prune = lock.lock("prune");
        tokio::pin!(prune);
        tokio::select! {
            biased;
            _ = &mut prune => panic!("the prune waits behind the checkout"),
            () = tokio::task::yield_now() => {}
        }
    }

    let status = lock.status();
    assert_eq!(status.holder.map(|(op, _)| op), Some("checkout"));
    let waiters: Vec<_> = status.waiters.iter().map(|(op, _)| *op).collect();
    assert_eq!(waiters, ["seed"], "the cancelled prune is not listed");

    drop(held);
    let seeding = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        seed,
    )
    .await
    .expect("the seed takes the lock once the checkout ends");
    let status = lock.status();
    assert_eq!(status.holder.map(|(op, _)| op), Some("seed"));
    assert!(status.waiters.is_empty());
    drop(seeding);
    assert_eq!(lock.status(), LockStatus::default());
}

/// A prune spawns git only in a cache with a registration git would drop:
/// one prune per agent removal across hundreds of caches held the caches'
/// lock for minutes on a loaded runner.
#[tokio::test]
async fn only_a_missing_or_unreadable_worktree_registration_is_stale() {
    let fixture = Fixture::new();
    let cache = fixture.node.path().join("cache").join("repo-1.git");
    assert!(!has_stale_worktree(&fixture.node.path().join("none.git")));

    let live = fixture.checkout("live").await;
    assert!(!has_stale_worktree(&cache), "a live worktree");

    let gone = fixture.checkout("gone").await;
    std::fs::remove_dir_all(&gone).unwrap();
    assert!(has_stale_worktree(&cache), "a removed worktree");
    let gone_admin = cache.join("worktrees").join("gone");
    std::fs::write(gone_admin.join("locked"), "").unwrap();
    assert!(
        !has_stale_worktree(&cache),
        "git keeps a locked registration"
    );
    std::fs::remove_file(gone_admin.join("locked")).unwrap();
    fixture.cache.prune().await.unwrap();
    assert!(
        !gone_admin.exists(),
        "the prune forgets the removed worktree"
    );
    assert!(!has_stale_worktree(&cache));

    let live_admin = cache.join("worktrees").join("live");
    std::fs::write(
        live_admin.join("gitdir"),
        "../../../../worktrees/live/.git\n",
    )
    .unwrap();
    assert!(
        !has_stale_worktree(&cache),
        "a relative path to the worktree"
    );
    std::fs::write(live_admin.join("gitdir"), "").unwrap();
    assert!(has_stale_worktree(&cache), "an empty gitdir");
    std::fs::write(
        live_admin.join("gitdir"),
        format!("{}\n", live.join(".git").display()),
    )
    .unwrap();
    std::fs::write(cache.join("worktrees").join("stray"), "").unwrap();
    assert!(
        has_stale_worktree(&cache),
        "a file where git expects a directory"
    );
}

/// A launch queued behind a prune takes the caches' lock after one cache,
/// not after every cache on the machine.
#[tokio::test]
async fn a_queued_op_takes_the_cache_lock_between_two_caches_of_one_prune() {
    let fixture = Fixture::new();
    for repo in ["repo-1", "repo-2"] {
        let worktree = fixture.worktree(repo);
        fixture
            .cache
            .checkout(repo, &remote(AGENT), &worktree)
            .await
            .unwrap();
        std::fs::remove_dir_all(&worktree).unwrap();
    }
    let waiting = |op: &str| {
        fixture
            .cache
            .lock_status()
            .waiters
            .iter()
            .any(|(waiter, _)| *waiter == op)
    };

    let held = fixture.cache.lock.lock("checkout").await;
    let prune = fixture.cache.prune();
    tokio::pin!(prune);
    while !waiting("prune") {
        tokio::select! {
            biased;
            _ = &mut prune => panic!("the prune waits behind the checkout"),
            () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
        }
    }
    let seed = fixture.cache.lock.lock("seed");
    tokio::pin!(seed);
    tokio::select! {
        biased;
        _ = &mut seed => panic!("the seed waits behind the checkout"),
        () = tokio::task::yield_now() => {}
    }
    drop(held);

    let first = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
        async {
            tokio::select! {
                serial = &mut seed => {
                    drop(serial);
                    "seed"
                }
                pruned = &mut prune => {
                    pruned.unwrap();
                    "prune"
                }
            }
        },
    )
    .await
    .expect("the seed or the prune ends");
    assert_eq!(first, "seed", "the seed runs between the prune's caches");
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
        prune,
    )
    .await
    .expect("the prune ends")
    .unwrap();
    for repo in ["repo-1", "repo-2"] {
        let cache = fixture
            .node
            .path()
            .join("cache")
            .join(format!("{repo}.git"));
        assert!(!has_stale_worktree(&cache), "{repo} is pruned");
    }
}

#[test]
fn receive_ref_policy_matches_update_hook_rules() {
    let zero = "0".repeat(40);
    let sha_a = "a".repeat(40);
    let sha_b = "b".repeat(40);
    let sha256 = "c".repeat(64);

    // Standard agent session: head, wip, and create-only unapplied/<sha>.
    let agent = AgentRemote::new("ws-1", "a-1").unwrap();
    let policy = agent.receive_policy();
    assert_eq!(policy.prefix, "refs/intent/ws/ws-1/agents/a-1/");
    assert_eq!(policy.allow, ReceiveRefAllow::Standard);
    assert!(!policy.pin_rewritten);
    assert_eq!(policy.max_receive_bytes, MAX_RECEIVE_BYTES);

    assert!(policy
        .check_update("refs/intent/ws/ws-1/agents/a-1/head", &zero, &sha_a)
        .is_ok());
    assert!(policy
        .check_update("refs/intent/ws/ws-1/agents/a-1/wip", &sha_a, &sha_b)
        .is_ok());
    assert!(policy
        .check_update(
            &format!("refs/intent/ws/ws-1/agents/a-1/unapplied/{sha_a}"),
            &zero,
            &sha_a,
        )
        .is_ok());
    assert!(policy
        .check_update(
            &format!("refs/intent/ws/ws-1/agents/a-1/unapplied/{sha256}"),
            &zero,
            &sha256,
        )
        .is_ok());
    // Idempotent retry of same commit on unapplied pin succeeds.
    assert!(policy
        .check_update(
            &format!("refs/intent/ws/ws-1/agents/a-1/unapplied/{sha_a}"),
            &sha_a,
            &sha_a,
        )
        .is_ok());
    // Refusals: outside prefix, base, mismatched unapplied sha, uppercase/short sha, overwrite.
    assert!(policy
        .check_update("refs/intent/ws/ws-1/agents/a-2/head", &zero, &sha_a)
        .is_err());
    assert!(policy
        .check_update("refs/intent/ws/ws-1/agents/a-1/base", &zero, &sha_a)
        .is_err());
    assert!(policy
        .check_update(
            &format!("refs/intent/ws/ws-1/agents/a-1/unapplied/{sha_a}"),
            &zero,
            &sha_b,
        )
        .is_err());
    assert!(policy
        .check_update(
            &format!(
                "refs/intent/ws/ws-1/agents/a-1/unapplied/{}",
                "A".repeat(40)
            ),
            &zero,
            &"A".repeat(40),
        )
        .is_err());
    assert!(policy
        .check_update(
            &format!("refs/intent/ws/ws-1/agents/a-1/unapplied/{sha_a}"),
            &sha_b,
            &sha_a,
        )
        .is_err());

    // Home superproject pins rewritten head; submodule home does not.
    let home = AgentRemote::home("ws-1", "h-1").unwrap();
    let home_policy = home.receive_policy();
    assert!(home_policy.pin_rewritten);
    assert!(
        !home
            .with_module("sub-1")
            .unwrap()
            .receive_policy()
            .pin_rewritten
    );

    // Pins-only home refuses head/wip and allows unapplied pins.
    let pins_only = home.pins_only().receive_policy();
    assert_eq!(pins_only.allow, ReceiveRefAllow::PinsOnly);
    assert!(!pins_only.pin_rewritten);
    assert!(pins_only
        .check_update("refs/intent/ws/ws-1/home/head", &zero, &sha_a)
        .is_err());
    assert!(pins_only
        .check_update(
            &format!("refs/intent/ws/ws-1/home/unapplied/{sha_a}"),
            &zero,
            &sha_a,
        )
        .is_ok());

    // Orphaned home allows only create-only orphaned/<ts>/{head,wip}.
    let orphaned = home.orphaned("20261114T140107Z").unwrap().receive_policy();
    assert!(!orphaned.pin_rewritten);
    assert!(orphaned
        .check_update(
            "refs/intent/ws/ws-1/home/orphaned/20261114T140107Z/head",
            &zero,
            &sha_a,
        )
        .is_ok());
    assert!(orphaned
        .check_update(
            "refs/intent/ws/ws-1/home/orphaned/20261114T140107Z/wip",
            &sha_a,
            &sha_a,
        )
        .is_ok());
    assert!(orphaned
        .check_update(
            "refs/intent/ws/ws-1/home/orphaned/20261114T140107Z/head",
            &sha_a,
            &sha_b,
        )
        .is_err());
    assert!(orphaned
        .check_update("refs/intent/ws/ws-1/home/head", &zero, &sha_a)
        .is_err());

    // Bare "refs/intent/ws/" prefix (no workspace segment) and empty orphaned_at are refused.
    let bare_prefix = ReceiveRefPolicy {
        prefix: "refs/intent/ws/".to_owned(),
        allow: ReceiveRefAllow::Standard,
        pin_rewritten: false,
        max_receive_bytes: MAX_RECEIVE_BYTES,
    };
    assert_eq!(
        bare_prefix.check_update("refs/intent/ws/head", &zero, &sha_a),
        Err("no session prefix")
    );
    let empty_orphaned = ReceiveRefPolicy {
        prefix: "refs/intent/ws/ws-1/home/".to_owned(),
        allow: ReceiveRefAllow::Orphaned {
            orphaned_at: String::new(),
        },
        pin_rewritten: false,
        max_receive_bytes: MAX_RECEIVE_BYTES,
    };
    assert!(empty_orphaned
        .check_update("refs/intent/ws/ws-1/home/orphaned//head", &zero, &sha_a)
        .is_err());
}
