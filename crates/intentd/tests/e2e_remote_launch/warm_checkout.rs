//! Warm checkouts on a machine (monorepo `docs/protocol/node-link.md`
//! § Warm checkouts): with `cacheWarmScript` set, the machine builds a warm
//! template for the repository in the background, and each later new
//! checkout gets the template's ignored build output, in the superproject
//! and in each submodule, before its setup script runs.

use super::forge_push::sh_ok;
use super::*;

/// Where the warm script leaves its output: ignored in the superproject
/// and in the `lib` submodule.
const WARM_SCRIPT: &str = "mkdir -p node_modules lib/build && echo root-built > node_modules/marker && echo lib-built > lib/build/out";

/// Prints the warm output it finds, so the setup output shows whether the
/// checkout started warm.
const SETUP_SCRIPT: &str = "cat node_modules/marker lib/build/out 2>/dev/null || echo warm-miss";

/// The current template build's marker under the machine's `node_dir`, once
/// one is published.
fn published_marker(root: &Path) -> Option<std::path::PathBuf> {
    let entries = std::fs::read_dir(root).ok()?;
    for entry in entries.flatten() {
        let path = entry.path();
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let is_warm = path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().ends_with(".warm"));
        if is_warm {
            let state = std::fs::read_to_string(path.join("state.json")).ok()?;
            let state: Value = serde_json::from_str(&state).ok()?;
            let build = state["build"].as_str()?;
            let marker = path.join(build).join("node_modules/marker");
            return marker.exists().then_some(marker);
        }
        if let Some(found) = published_marker(&path) {
            return Some(found);
        }
    }
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_checkout_starts_with_the_warm_build_output() {
    if intent_providers::resolve_on_path("node").is_none()
        || intent_providers::resolve_on_path("git").is_none()
    {
        eprintln!("skipping warm checkout e2e: node or git not on PATH");
        return;
    }
    let scratch = common::test_tempdir_in("/tmp", "itd-warm-");
    let upstream = scratch.path().join("upstream").join("lib");
    std::fs::create_dir_all(&upstream).unwrap();
    git(&upstream, &["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(upstream.join(".gitignore"), "build/\n").unwrap();
    std::fs::write(upstream.join("lib.txt"), "lib\n").unwrap();
    git(&upstream, &["add", "."]);
    git(&upstream, &["commit", "--quiet", "-m", "lib"]);

    let repo = scratch.path().join("repo");
    std::fs::create_dir_all(repo.join(".intent")).unwrap();
    git(&repo, &["init", "--quiet", "--initial-branch=main"]);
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
    std::fs::write(repo.join(".gitignore"), "node_modules/\n").unwrap();
    std::fs::write(
        repo.join(".intent/config.json"),
        json!({ "setupScript": SETUP_SCRIPT, "cacheWarmScript": WARM_SCRIPT }).to_string(),
    )
    .unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "--quiet", "-m", "with lib"]);

    let head_dir = scratch.path().join("head");
    std::fs::create_dir_all(&head_dir).unwrap();
    let (_head, port, cfg, ws_id) =
        start_backend_seeded(&head_dir, &repo, &[], true, async |_, _| {}).await;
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
    // CI disks (ext4) cannot copy on write: let the machine copy bytes.
    let machine = start_machine_with(
        &node_dir,
        &backend_id,
        &[("INTENTD_NODE_WARM_BYTE_COPY", "1")],
    )
    .await;
    ok(
        &mut rpc_ws,
        3,
        "remoteMachines.add",
        add_params(&machine, "E2E node"),
    )
    .await;

    // The first checkout starts cold and has the template built.
    let first = super::secrets::create_agent(&mut rpc_ws, &ws_id, "First", 10).await;
    sh_ok(&mut rpc_ws, &mut events, (&ws_id, &first), "true", 500).await;
    let setup = setup_until(&mut rpc_ws, (&ws_id, &first), 100, |setup| {
        setup["state"] == "completed"
    })
    .await;
    let output = setup["output"].as_str().unwrap();
    assert!(output.contains("warm-miss"), "{output}");
    assert!(!output.contains("Copied the warm build output"), "{output}");
    let deadline =
        std::time::Instant::now() + common::test_timeout(std::time::Duration::from_secs(60));
    while published_marker(&node_dir).is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "no warm template was published"
        );
        // timing-guard: poll interval while the machine builds the template in the background (no event exposes it)
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }

    // The next one starts with the output, in the superproject and the
    // submodule, and its own git state is clean of it.
    let second = super::secrets::create_agent(&mut rpc_ws, &ws_id, "Second", 20).await;
    let out = sh_ok(
        &mut rpc_ws,
        &mut events,
        (&ws_id, &second),
        "cat node_modules/marker lib/build/out && git status --porcelain --ignore-submodules=none -- node_modules lib",
        500,
    )
    .await;
    assert_eq!(
        out.lines().map(str::trim).collect::<Vec<_>>(),
        ["root-built", "lib-built"],
        "{out}"
    );
    let setup = setup_until(&mut rpc_ws, (&ws_id, &second), 100, |setup| {
        setup["state"] == "completed"
    })
    .await;
    let output = setup["output"].as_str().unwrap();
    assert!(
        output.contains("Copied the warm build output in"),
        "{output}"
    );
    assert!(!output.contains("warm-miss"), "{output}");
    let copied = output.find("Copied the warm build output").unwrap();
    let ran = output.find("root-built").unwrap();
    assert!(copied < ran, "the copy came after setup started: {output}");
}
