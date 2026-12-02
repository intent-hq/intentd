//! A top-level agent in a workspace home pushes to GitHub (nodeProtocol 23,
//! monorepo `docs/protocol/node-link.md` § Forge token on the machine, rule
//! 8, and § Workspace homes): the home checkout goes from its detached
//! `HEAD` to `intent/home/<homeId>`, which tracks the workspace branch on
//! `origin`; a plain `git push` lands there with the machine's token; its
//! GitHub submodule has an `origin` it can push to. A sub-agent in the same
//! home gets no credential helper. "GitHub" is local bare repositories that
//! the GitHub URLs are redirected to.

use super::forge_push::{child_named, sh, sh_ok};
use super::forge_token::{sha_hex, TOKEN, TOKEN_ACCOUNT};
use super::homes::until;
use super::secrets::agent_turn;
use super::*;

const ORIGIN: &str = "https://github.com/acme/widget.git";

const GADGET: &str = "https://github.com/acme/gadget.git";

/// As in `forge_push`: the SHA-256 of the github.com password the agent's
/// git gets, with the host's own git configuration left out.
const CREDENTIAL_DIGEST: &str = "printf 'protocol=https\\nhost=github.com\\n\\n' | env -u XDG_CONFIG_HOME HOME=/nonexistent GIT_CONFIG_NOSYSTEM=1 git credential fill 2>/dev/null | sed -n 's/^password=//p' | tr -d '\\n' | sha256sum | cut -c1-64";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_top_level_agent_in_a_home_pushes_the_workspace_branch_and_its_submodule() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
        || intent_providers::resolve_on_path("sha256sum").is_none()
    {
        eprintln!("skipping home forge e2e: node, git or sha256sum not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-home-forge-");
    let github = scratch.path().join("github.git");
    let gadget_hub = scratch.path().join("gadget.git");
    for bare in [&github, &gadget_hub] {
        git(
            scratch.path(),
            &[
                "init",
                "--quiet",
                "--bare",
                "--initial-branch=main",
                bare.to_str().unwrap(),
            ],
        );
    }
    let gadget = scratch.path().join("upstream").join("gadget");
    std::fs::create_dir_all(&gadget).unwrap();
    git(&gadget, &["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(gadget.join("gadget.txt"), "gadget\n").unwrap();
    git(&gadget, &["add", "gadget.txt"]);
    git(&gadget, &["commit", "--quiet", "-m", "gadget"]);
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(repo.join("README.md"), "base\n").unwrap();
    git(&repo, &["add", "README.md"]);
    git(
        &repo,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "--quiet",
            gadget.to_str().unwrap(),
            "gadget",
        ],
    );
    git(&repo, &["commit", "--quiet", "-m", "base with gadget"]);

    let head_dir = scratch.path().join("head");
    let (head, _, _, _) = start_backend(&head_dir, &repo).await;
    drop(head);
    super::orchestrator::orchestrator_config(&head_dir);
    intent_core::FileSecretStore::with_path(head_dir.join("secrets.json"))
        .store(TOKEN_ACCOUNT, TOKEN)
        .unwrap();
    let (_head, port, cfg) = serve_backend(
        &head_dir,
        &[
            ("GIT_CONFIG_PARAMETERS", "'protocol.file.allow=always'"),
            ("INTENTD_GITHUB_API_BASE_URI", "http://127.0.0.1:1"),
        ],
    )
    .await;
    let mut rpc_ws = connect(port, cfg.clone()).await;
    let mut events = connect(port, cfg.clone()).await;
    let backend = ok(&mut rpc_ws, 1, "remoteMachines.backendInfo", json!({})).await;
    let backend_id = backend["backendId"].as_str().unwrap().to_owned();
    let node_dir = scratch.path().join("node-0");
    std::fs::create_dir_all(&node_dir).unwrap();
    // The machine's own git configuration has a `store` helper (and none
    // from the test's environment), as in `forge_push`.
    let store = format!(
        "'credential.helper=store --file={}'",
        node_dir.join("git-credentials").display()
    );
    let machine =
        start_machine_with(&node_dir, &backend_id, &[("GIT_CONFIG_PARAMETERS", &store)]).await;
    ok(
        &mut rpc_ws,
        2,
        "remoteMachines.add",
        add_params(&machine, "Machine A"),
    )
    .await;

    // A create from a URL populates the submodule on the orchestrator.
    let deadline = tokio::time::Instant::now() + wait();
    let mut id = 10;
    let created = loop {
        id += 1;
        let response = rpc(
            &mut rpc_ws,
            id,
            "workspace.create",
            json!({ "githubUrl": format!("file://{}", repo.display()), "baseRef": "main" }),
        )
        .await;
        if response.get("error").is_none() {
            break response["result"]["workspace"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the machine never became a home: {response}"
        );
        // timing-guard: retry while the new machine finishes its first bind
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let ws_id = created["id"].as_str().unwrap().to_owned();
    let home_id = created["home"]["homeId"].as_str().unwrap().to_owned();
    let branch = created["branch"].as_str().unwrap().to_owned();
    let mirror = PathBuf::from(created["worktreePath"].as_str().unwrap());
    // The workspace and its submodule are on GitHub.
    git(&mirror, &["remote", "set-url", "origin", ORIGIN]);
    git(
        &mirror.join("gadget"),
        &["remote", "set-url", "origin", GADGET],
    );
    until("the home checkout with its submodule", || {
        super::homes::home_checkout(&node_dir, &home_id)
            .filter(|work| work.join("gadget").join("gadget.txt").exists())
    })
    .await;
    ok(
        &mut events,
        3,
        "events.subscribe",
        json!({ "eventTypes": ["agent:*"], "workspaceId": ws_id }),
    )
    .await;

    // An agent placed on the home's machine works in the home checkout.
    id += 1;
    let agent = ok(
        &mut rpc_ws,
        id,
        "agent.create",
        json!({ "workspaceId": ws_id, "name": "Pusher", "model": "default", "provider": "mock" }),
    )
    .await;
    let agent_id = agent["agent"]["id"].as_str().unwrap().to_owned();
    let pusher = (ws_id.as_str(), agent_id.as_str());

    // The first turn names the home branch and how to open a PR.
    ok(
        &mut rpc_ws,
        100,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "echo-raw" }),
    )
    .await;
    let raw = reply_containing(&mut rpc_ws, pusher, "raw: ", 101).await;
    let local = format!("intent/home/{home_id}");
    assert!(raw.contains(&format!("`{local}`")), "{raw}");
    assert!(
        raw.contains(&format!("gh pr create --head {branch}")),
        "{raw}"
    );
    assert!(raw.contains("`gadget`"), "{raw}");
    assert!(!raw.contains("your parent agent"), "{raw}");

    // The home checkout is on its branch, tracking the workspace branch.
    let out = sh_ok(
        &mut rpc_ws,
        &mut events,
        pusher,
        "b=$(git rev-parse --abbrev-ref HEAD) && echo $b && git config branch.$b.remote && git config branch.$b.merge && git config remote.origin.url && git config push.default",
        200,
    )
    .await;
    let merge = format!("refs/heads/{branch}");
    assert_eq!(
        out.lines().collect::<Vec<_>>(),
        [local.as_str(), "origin", merge.as_str(), ORIGIN, "upstream"],
        "{out}"
    );

    // A plain `git push` lands on the workspace branch at "GitHub", with
    // the machine's token from its credential helper.
    let redirect = format!("url.file://{}.insteadOf={ORIGIN}", github.display());
    sh_ok(
        &mut rpc_ws,
        &mut events,
        pusher,
        &format!(
            "git -c user.name=E2E -c user.email=e2e@example.invalid commit --quiet --allow-empty -m pushed-from-home && git -c '{redirect}' push --quiet"
        ),
        300,
    )
    .await;
    assert_eq!(
        git(&github, &["log", "-1", "--format=%s", &branch]).trim(),
        "pushed-from-home"
    );
    let digest = sh_ok(&mut rpc_ws, &mut events, pusher, CREDENTIAL_DIGEST, 400).await;
    assert_eq!(digest, sha_hex(TOKEN));

    // The submodule has its GitHub `origin`, and a push there lands.
    let redirect = format!("url.file://{}.insteadOf={GADGET}", gadget_hub.display());
    let out = sh_ok(
        &mut rpc_ws,
        &mut events,
        pusher,
        &format!(
            "cd gadget && git config remote.origin.url && git -c user.name=E2E -c user.email=e2e@example.invalid commit --quiet --allow-empty -m gadget-from-home && git -c '{redirect}' push --quiet origin HEAD:refs/heads/fix"
        ),
        500,
    )
    .await;
    assert_eq!(out, GADGET);
    assert_eq!(
        git(&gadget_hub, &["log", "-1", "--format=%s", "fix"]).trim(),
        "gadget-from-home"
    );

    // A sub-agent in the same home: no credential helper, told to read only.
    let code = r#"wsapi const c = await ws.agent.create("Reader", "echo-raw", { provider: "mock", model: "default" }); return JSON.stringify({ marker: "made-1", c });"#;
    agent_turn(&mut rpc_ws, &mut events, pusher, code, "made-1", 600).await;
    let child = child_named(&mut rpc_ws, &ws_id, "Reader", 700).await;
    let reader = (ws_id.as_str(), child.as_str());
    let raw = reply_containing(&mut rpc_ws, reader, "raw: ", 800).await;
    assert!(!raw.contains("gh pr create --head"), "{raw}");
    let ran = sh(&mut rpc_ws, &mut events, reader, CREDENTIAL_DIGEST, 900).await;
    assert_eq!(ran["out"], sha_hex("").as_str(), "{ran}");
    drop(machine);
}
