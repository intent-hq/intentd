//! A remote agent of a GitLab workspace gets the backend's GitLab token
//! (nodeProtocol 24, monorepo `docs/protocol/node-link.md` § GitLab on the
//! machine): `GITLAB_TOKEN` in its environment, its checkout seeded from
//! GitLab's default branch, `origin` and the workspace branch as upstream, a
//! plain `git push` that lands on "GitLab", and a credential helper that
//! answers for the GitLab instance only. "GitLab" is a local bare repository
//! the machine is pointed at; `origin` is a nested group path.

use super::forge_push::{sh, sh_ok};
use super::forge_token::sha_hex;
use super::*;

const ORIGIN: &str = "https://gitlab.com/acme/tools/widget.git";

/// Distinctive, so a scan cannot match anything by accident.
const GITLAB_TOKEN: &str = "glpat-forgeE2eCanary4Hq8Ws2Kd";

/// Where the backend resolves its GitLab token first.
const GITLAB_TOKEN_ACCOUNT: &str = "sourceControl.gitlab.token";

/// The SHA-256 of the password `git credential fill` gets for `host` in the
/// agent's checkout (that of the empty string without a helper). The host's
/// own git configuration is left out, so only the agent's environment can
/// supply a helper.
fn credential_digest(host: &str) -> String {
    format!(
        "printf 'protocol=https\\nhost={host}\\n\\n' | env -u XDG_CONFIG_HOME HOME=/nonexistent GIT_CONFIG_NOSYSTEM=1 git credential fill 2>/dev/null | sed -n 's/^password=//p' | tr -d '\\n' | sha256sum | cut -c1-64"
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_agent_of_a_gitlab_workspace_gets_the_token_seeds_and_pushes() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
        || intent_providers::resolve_on_path("sha256sum").is_none()
    {
        eprintln!("skipping gitlab forge e2e: node, git or sha256sum not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-gl-");
    let gitlab_root = scratch.path().join("gitlab");
    let gitlab = gitlab_root.join("acme/tools/widget.git");
    std::fs::create_dir_all(&gitlab).unwrap();
    git(
        &gitlab,
        &["init", "--quiet", "--bare", "--initial-branch=main"],
    );
    let gitlab_url = format!("file://{}", gitlab.display());
    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--quiet", "--initial-branch=main"]);
    git(&repo, &["remote", "add", "origin", ORIGIN]);
    std::fs::write(repo.join("README.md"), "on GitLab\n").unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "--quiet", "-m", "base"]);
    git(&repo, &["push", "--quiet", &gitlab_url, "main"]);
    std::fs::write(repo.join("local.txt"), "not on GitLab\n").unwrap();
    git(&repo, &["add", "local.txt"]);
    git(&repo, &["commit", "--quiet", "-m", "local"]);
    let head_dir = scratch.path().join("head");
    std::fs::create_dir_all(&head_dir).unwrap();
    intent_core::FileSecretStore::with_path(head_dir.join("secrets.json"))
        .store(GITLAB_TOKEN_ACCOUNT, GITLAB_TOKEN)
        .unwrap();
    // Closed loopback ports: nothing may reach github.com or gitlab.com.
    let (_head, port, cfg, ws_id) = start_backend_seeded(
        &head_dir,
        &repo,
        &[
            ("INTENTD_GITHUB_API_BASE_URI", "http://127.0.0.1:1"),
            ("INTENTD_GITLAB_API_BASE_URI", "http://127.0.0.1:1"),
        ],
        false,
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
    // The machine's own git configuration has a `store` helper: the agents'
    // git must never hand it the backend's token.
    let store = format!(
        "'credential.helper=store --file={}'",
        node_dir.join("git-credentials").display()
    );
    let base = format!("file://{}/", gitlab_root.display());
    let machine = start_machine_with(
        &node_dir,
        &backend_id,
        &[
            ("GIT_CONFIG_PARAMETERS", &store),
            ("INTENTD_GITLAB_GIT_BASE_URL", &base),
        ],
    )
    .await;
    ok(
        &mut rpc_ws,
        3,
        "remoteMachines.add",
        add_params(&machine, "E2E node"),
    )
    .await;
    let agent_id = super::secrets::create_agent(&mut rpc_ws, &ws_id, "GitLab", 10).await;
    let agent = (ws_id.as_str(), agent_id.as_str());

    // The first turn names the merge request command.
    ok(
        &mut rpc_ws,
        50,
        "agent.sendMessage",
        json!({ "workspaceId": ws_id, "agentId": agent_id, "content": "echo-raw" }),
    )
    .await;
    let first = reply_containing(&mut rpc_ws, agent, "raw: ", 51).await;
    assert!(
        first.contains("glab mr create --source-branch main"),
        "{first}"
    );
    assert!(!first.contains("To open a pull request"), "{first}");
    assert!(first.contains("updates `main` on GitLab"), "{first}");

    // The checkout is the backend's: GitLab's commit and the one only the
    // backend has.
    let out = sh_ok(
        &mut rpc_ws,
        &mut events,
        agent,
        "git log -1 --format=%s && cat local.txt",
        100,
    )
    .await;
    assert_eq!(
        out.lines().map(str::trim).collect::<Vec<_>>(),
        ["local", "not on GitLab"],
        "{out}"
    );

    // The cache was seeded from GitLab first.
    let setup = setup_until(&mut rpc_ws, agent, 150, |setup| {
        // No setup script: the checkout's output still records the fetches.
        setup["state"] == "completed" || setup["state"] == "skipped"
    })
    .await;
    let output = setup["output"].as_str().unwrap().to_owned();
    let seeding = output.find("Fetching from GitLab…").expect(&output);
    let seeded = output.find("Fetched from GitLab in").expect(&output);
    assert!(seeding < seeded, "{output}");

    // GITLAB_TOKEN is the backend's, GITLAB_HOST names its instance, and
    // there is no GitHub token to hand out.
    let env = sh_ok(
        &mut rpc_ws,
        &mut events,
        agent,
        "printf %s \"$GITLAB_TOKEN\" | sha256sum | cut -c1-64; echo \"host=${GITLAB_HOST-unset} gh=${GH_TOKEN-unset}\"",
        200,
    )
    .await;
    assert_eq!(
        env.lines().collect::<Vec<_>>(),
        [
            sha_hex(GITLAB_TOKEN).as_str(),
            "host=https://gitlab.com gh=unset"
        ],
        "{env}"
    );

    // On its own branch, with `main` on GitLab's origin as upstream.
    let local = format!("intent/{agent_id}");
    let out = sh_ok(
        &mut rpc_ws,
        &mut events,
        agent,
        "b=$(git rev-parse --abbrev-ref HEAD) && echo $b && git config branch.$b.remote && git config branch.$b.merge && git config remote.origin.url && git config push.default",
        300,
    )
    .await;
    assert_eq!(
        out.lines().collect::<Vec<_>>(),
        [
            local.as_str(),
            "origin",
            "refs/heads/main",
            ORIGIN,
            "upstream"
        ],
        "{out}"
    );

    // A plain `git push` lands on `main` at "GitLab".
    let redirect = format!("url.{gitlab_url}.insteadOf={ORIGIN}");
    sh_ok(
        &mut rpc_ws,
        &mut events,
        agent,
        &format!(
            "git -c user.name=E2E -c user.email=e2e@example.invalid commit --quiet --allow-empty -m pushed-to-gitlab && git -c '{redirect}' push --quiet"
        ),
        400,
    )
    .await;
    assert_eq!(
        git(&gitlab, &["log", "-1", "--format=%s", "main"]).trim(),
        "pushed-to-gitlab"
    );

    // Its credential helper answers for the GitLab instance with the
    // machine's live token, and for no other host.
    let digest = sh_ok(
        &mut rpc_ws,
        &mut events,
        agent,
        &credential_digest("gitlab.com"),
        500,
    )
    .await;
    assert_eq!(digest, sha_hex(GITLAB_TOKEN));
    let other = sh(
        &mut rpc_ws,
        &mut events,
        agent,
        &credential_digest("gitlab.example.invalid"),
        550,
    )
    .await;
    assert_eq!(other["out"].as_str().unwrap(), sha_hex(""), "{other}");
    sh_ok(
        &mut rpc_ws,
        &mut events,
        agent,
        "printf 'protocol=https\\nhost=gitlab.com\\n\\n' | git credential fill | git credential approve",
        600,
    )
    .await;
    assert!(
        !node_dir.join("git-credentials").exists(),
        "the machine's store helper got the token"
    );

    // The value never reaches a file of either daemon.
    let leaked = super::secrets::files_containing(scratch.path(), GITLAB_TOKEN);
    assert!(
        leaked
            .iter()
            .all(|path| path.ends_with("head/secrets.json")),
        "the GitLab token leaked into {leaked:?}"
    );
}
