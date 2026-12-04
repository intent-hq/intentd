//! A remote agent's new checkout is seeded from GitHub (monorepo
//! `docs/protocol/node-link.md` § Checkout on the machine, cache seeding):
//! the machine fetches the default branch from GitHub into its cache first,
//! so head sends only the commits that branch lacks. When GitHub cannot be
//! reached, head sends everything, as before. "GitHub" is a local bare
//! repository the machine is pointed at.

use super::forge_push::sh_ok;
use super::forge_token::{TOKEN, TOKEN_ACCOUNT};
use super::*;

const ORIGIN: &str = "https://github.com/acme/widget.git";

/// Incompressible, so its size shows in what head sends: sent whole, it
/// is more than 1800 KiB.
const BIG_BYTES: usize = 2 << 20;

fn noise(len: usize) -> Vec<u8> {
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

/// The setup output of a top-level remote agent of a workspace whose big
/// commit is on "GitHub" and whose last commit is not, on a machine that
/// reaches "GitHub" when `github_reachable`.
async fn launch_output(github_reachable: bool) -> String {
    let scratch = common::test_tempdir_in("/tmp", "itd-seed-");
    let github_root = scratch.path().join("github");
    let github = github_root.join("acme/widget.git");
    std::fs::create_dir_all(&github).unwrap();
    git(
        &github,
        &["init", "--quiet", "--bare", "--initial-branch=main"],
    );
    let github_url = format!("file://{}", github.display());
    // The workspace has its own worktree, so its setup script applies.
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(repo.join(".intent")).unwrap();
    git(&repo, &["init", "--quiet", "--initial-branch=main"]);
    git(&repo, &["remote", "add", "origin", ORIGIN]);
    std::fs::write(
        repo.join(".intent/config.json"),
        json!({ "setupScript": "echo seeded-setup-done" }).to_string(),
    )
    .unwrap();
    std::fs::write(repo.join("big.bin"), noise(BIG_BYTES)).unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "--quiet", "-m", "big"]);
    git(&repo, &["push", "--quiet", &github_url, "main"]);
    std::fs::write(repo.join("local.txt"), "not on GitHub\n").unwrap();
    git(&repo, &["add", "local.txt"]);
    git(&repo, &["commit", "--quiet", "-m", "local"]);
    let head_dir = scratch.path().join("head");
    std::fs::create_dir_all(&head_dir).unwrap();
    intent_core::FileSecretStore::with_path(head_dir.join("secrets.json"))
        .store(TOKEN_ACCOUNT, TOKEN)
        .unwrap();
    // A closed loopback port: a GitHub origin must not reach github.com.
    let (_head, port, cfg, ws_id) = start_backend_seeded(
        &head_dir,
        &repo,
        &[("INTENTD_GITHUB_API_BASE_URI", "http://127.0.0.1:1")],
        true,
        async |_, _| {},
    )
    .await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    let backend = ok(&mut rpc_ws, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        2,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let base = if github_reachable {
        format!("file://{}/", github_root.display())
    } else {
        format!("file://{}/", scratch.path().join("no-github").display())
    };
    let node_dir = scratch.path().join("node");
    std::fs::create_dir_all(&node_dir).unwrap();
    let machine = start_machine_with(
        &node_dir,
        &backend_id,
        &[("INTENTD_GITHUB_GIT_BASE_URL", &base)],
    )
    .await;
    ok(
        &mut rpc_ws,
        3,
        "remoteMachines.add",
        add_params(&machine, "E2E node"),
    )
    .await;
    let agent_id = super::secrets::create_agent(&mut rpc_ws, &ws_id, "Seeded", 10).await;
    // The first turn launches the agent. Either way the checkout is the
    // backend's: GitHub's commit and the one only the backend has.
    let out = sh_ok(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &agent_id),
        "git log -1 --format=%s && cat local.txt && wc -c < big.bin",
        500,
    )
    .await;
    assert_eq!(
        out.lines().map(str::trim).collect::<Vec<_>>(),
        ["local", "not on GitHub", BIG_BYTES.to_string().as_str()],
        "{out}"
    );
    let setup = setup_until(&mut rpc_ws, (&ws_id, &agent_id), 100, |setup| {
        setup["state"] == "completed"
    })
    .await;
    let output = setup["output"].as_str().unwrap().to_owned();
    assert!(output.contains("seeded-setup-done"), "{output}");
    output
}

/// The amount in the "Fetched … from the backend" line, in KiB.
fn from_backend_kib(output: &str) -> f64 {
    let line = output
        .lines()
        .find(|line| line.contains(" from the backend in "))
        .unwrap_or_else(|| panic!("no backend fetch line: {output}"));
    let amount = line
        .trim_start_matches("Fetched ")
        .split(" from the backend")
        .next()
        .unwrap();
    let (number, unit) = amount.split_once(' ').unwrap();
    let number: f64 = number.parse().unwrap();
    match unit {
        "KiB" => number,
        "MiB" => number * 1024.0,
        other => panic!("unit {other}: {output}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_remote_checkout_is_seeded_from_github_and_head_sends_only_the_rest() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping forge seed e2e: node or git not on PATH");
        return;
    }
    let output = launch_output(true).await;
    eprintln!("seeded checkout output:\n{output}");
    let github = output.find("Fetching from GitHub…").expect(&output);
    let fetched = output.find("Fetched from GitHub in").expect(&output);
    let backend = output.find("Fetching the checkout…").expect(&output);
    assert!(github < fetched && fetched < backend, "{output}");
    assert!(!output.contains("Could not fetch from GitHub"), "{output}");
    let kib = from_backend_kib(&output);
    assert!(
        kib < 64.0,
        "head sent {kib} KiB, not just the commit the branch lacks: {output}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_github_head_sends_the_whole_checkout() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping forge seed e2e: node or git not on PATH");
        return;
    }
    let output = launch_output(false).await;
    eprintln!("unseeded checkout output:\n{output}");
    assert!(output.contains("Could not fetch from GitHub"), "{output}");
    assert!(!output.contains("Fetched from GitHub in"), "{output}");
    let kib = from_backend_kib(&output);
    assert!(kib > 1800.0, "head sent only {kib} KiB: {output}");
}

/// The machine's submodule caches under `root`: each `<moduleKey>.git`
/// in a `<repoKey>.modules` folder.
fn module_caches(root: &Path) -> Vec<std::path::PathBuf> {
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let in_modules = root
            .file_name()
            .is_some_and(|name| name.to_string_lossy().ends_with(".modules"));
        if in_modules && path.extension().is_some_and(|ext| ext == "git") {
            found.push(path);
        } else {
            found.extend(module_caches(&path));
        }
    }
    found
}

/// A pinned submodule whose `origin` is on GitHub is seeded too: its cache
/// holds GitHub's default branch, and the module commit only the backend
/// has still reaches the checkout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_submodule_on_github_is_seeded_from_github() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping forge seed e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-seed-mod-");
    let github_root = scratch.path().join("github");
    let github_repo = |name: &str| {
        let dir = github_root.join("acme").join(name);
        std::fs::create_dir_all(&dir).unwrap();
        git(
            &dir,
            &["init", "--quiet", "--bare", "--initial-branch=main"],
        );
        dir
    };
    let github_lib = github_repo("lib.git");
    let github_widget = github_repo("widget.git");

    // The library: a big commit on "GitHub", then one only upstream has.
    let upstream = scratch.path().join("upstream").join("lib");
    std::fs::create_dir_all(&upstream).unwrap();
    git(&upstream, &["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(upstream.join("big.bin"), noise(BIG_BYTES)).unwrap();
    git(&upstream, &["add", "big.bin"]);
    git(&upstream, &["commit", "--quiet", "-m", "lib-big"]);
    let lib_github_url = format!("file://{}", github_lib.display());
    git(&upstream, &["push", "--quiet", &lib_github_url, "main"]);
    std::fs::write(upstream.join("local.txt"), "lib not on GitHub\n").unwrap();
    git(&upstream, &["add", "local.txt"]);
    git(&upstream, &["commit", "--quiet", "-m", "lib-local"]);

    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(repo.join(".intent")).unwrap();
    git(&repo, &["init", "--quiet", "--initial-branch=main"]);
    git(&repo, &["remote", "add", "origin", ORIGIN]);
    git(
        &repo,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "--quiet",
            upstream.to_str().unwrap(),
            "lib",
        ],
    );
    // The backend reads a submodule's GitHub URL from its own `origin`.
    git(
        &repo.join("lib"),
        &[
            "remote",
            "set-url",
            "origin",
            "https://github.com/acme/lib.git",
        ],
    );
    std::fs::write(
        repo.join(".intent/config.json"),
        json!({ "setupScript": "echo seeded-setup-done" }).to_string(),
    )
    .unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "--quiet", "-m", "with lib"]);
    let widget_url = format!("file://{}", github_widget.display());
    git(&repo, &["push", "--quiet", &widget_url, "main"]);

    let head_dir = scratch.path().join("head");
    std::fs::create_dir_all(&head_dir).unwrap();
    intent_core::FileSecretStore::with_path(head_dir.join("secrets.json"))
        .store(TOKEN_ACCOUNT, TOKEN)
        .unwrap();
    let (_head, port, cfg, ws_id) = start_backend_seeded(
        &head_dir,
        &repo,
        &[("INTENTD_GITHUB_API_BASE_URI", "http://127.0.0.1:1")],
        true,
        async |_, _| {},
    )
    .await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    let backend = ok(&mut rpc_ws, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let mut events = connect(port, cfg.clone()).await;
    ok(
        &mut events,
        2,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;
    let node_dir = scratch.path().join("node");
    std::fs::create_dir_all(&node_dir).unwrap();
    let base = format!("file://{}/", github_root.display());
    let machine = start_machine_with(
        &node_dir,
        &backend_id,
        &[("INTENTD_GITHUB_GIT_BASE_URL", &base)],
    )
    .await;
    ok(
        &mut rpc_ws,
        3,
        "remoteMachines.add",
        add_params(&machine, "E2E node"),
    )
    .await;
    let agent_id = super::secrets::create_agent(&mut rpc_ws, &ws_id, "Seeded", 10).await;

    let out = sh_ok(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &agent_id),
        "git -C lib log -1 --format=%s && cat lib/local.txt && wc -c < lib/big.bin",
        500,
    )
    .await;
    assert_eq!(
        out.lines().map(str::trim).collect::<Vec<_>>(),
        [
            "lib-local",
            "lib not on GitHub",
            BIG_BYTES.to_string().as_str()
        ],
        "{out}"
    );
    let setup = setup_until(&mut rpc_ws, (&ws_id, &agent_id), 100, |setup| {
        setup["state"] == "completed"
    })
    .await;
    let output = setup["output"].as_str().unwrap();
    assert!(output.contains("Fetched from GitHub in"), "{output}");
    assert!(!output.contains("Could not fetch from GitHub"), "{output}");

    // The module's cache was seeded from "GitHub", not only filled by head.
    let caches = module_caches(&node_dir);
    assert_eq!(caches.len(), 1, "{caches:?}");
    let lib_tip = git(&github_lib, &["rev-parse", "main"]);
    assert_eq!(
        try_rev(&caches[0], "refs/intent/forge-seed/HEAD").as_deref(),
        Some(lib_tip.trim()),
        "the submodule cache was not seeded from GitHub"
    );
}
