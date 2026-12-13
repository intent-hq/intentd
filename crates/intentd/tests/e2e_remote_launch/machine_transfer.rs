//! Machine transfer end to end: three real `intentd serve` daemons (Source A,
//! Target B, and Runner R). Runner R is attached to Source A via an invite-only
//! `intent://node` link (Source A holds no owner token for R). Source A also
//! holds a cloud machine entry, a custom runner order and `leastBusy` strategy,
//! and saved hosts (Target B + another host H). Running
//! `intentd machines transfer` from Source A to Target B copies:
//! - Runner R (via `nodeProtocol 25` delegated invite + `/node/claim`),
//! - the cloud entry and its API key,
//! - the runner order and `leastBusy` strategy, and
//! - saved host H (with its bearer token in Target B's secret store), while
//!   skipping Target B itself.
//!
//! Source A keeps all of its machines untouched (copy-only), and a second
//! transfer reports every item as `already-present`.

use super::*;

fn node_link(stdout: &str) -> String {
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("URL:"))
        .map_or_else(
            || panic!("no URL line: {stdout}"),
            |rest| rest.trim().to_owned(),
        )
}

async fn pair_node(data_dir: &Path, args: &[&str]) -> std::process::Output {
    let deadline = tokio::time::Instant::now() + wait();
    loop {
        let output = Command::new(env!("CARGO_BIN_EXE_intentd"))
            .args(["pair", "--node"])
            .args(args)
            .env("INTENTD_DATA_DIR", data_dir)
            .stdin(Stdio::null())
            .output()
            .expect("run intentd pair --node");
        if output.status.success() || tokio::time::Instant::now() >= deadline {
            return output;
        }
        // timing-guard: poll remoteMachines.list until the newly claimed runner finishes its WSS link handshake
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_transfers_invite_only_runner_cloud_order_and_saved_hosts_copy_only() {
    let scratch = common::test_tempdir_in("/tmp", "itd-mxf-");
    let source_dir = scratch.path().join("source");
    let target_dir = scratch.path().join("target");
    let runner_dir = scratch.path().join("runner");
    std::fs::create_dir_all(&source_dir).unwrap();
    std::fs::create_dir_all(&target_dir).unwrap();
    std::fs::create_dir_all(&runner_dir).unwrap();

    // Give Runner R a routable listener bind so its delegated `nodeProtocol 25`
    // invite advertises a non-loopback address (fresh configs default to
    // loopback-only, which `pairing_hosts` intentionally refuses to advertise).
    std::fs::write(
        runner_dir.join("config.toml"),
        "[server]\nbindAddress = \"0.0.0.0\"\n",
    )
    .expect("seed runner config.toml with wide bindAddress");

    let (_source, source_port, source_fp) = spawn_machine(&source_dir, &[]).await;
    let (_target, target_port, target_fp) = spawn_machine(&target_dir, &[]).await;
    let (_runner, runner_port, runner_fp) = spawn_machine(&runner_dir, &[]).await;

    let mut source_ws = connect(source_port, client_config(&source_fp)).await;
    let mut target_ws = connect(target_port, client_config(&target_fp)).await;
    let mut runner_ws = connect(runner_port, client_config(&runner_fp)).await;

    let source_hello = ok(
        &mut source_ws,
        1,
        "client.hello",
        json!({ "clientId": "mxf-source", "name": "Source" }),
    )
    .await;
    assert_eq!(
        source_hello["server"]["capabilities"]["machineTransfer"],
        json!(1),
        "{source_hello}"
    );
    let target_hello = ok(
        &mut target_ws,
        1,
        "client.hello",
        json!({ "clientId": "mxf-target", "name": "Target" }),
    )
    .await;
    assert_eq!(
        target_hello["server"]["capabilities"]["machineTransfer"],
        json!(1),
        "{target_hello}"
    );
    let _ = ok(
        &mut runner_ws,
        1,
        "client.hello",
        json!({ "clientId": "mxf-runner", "name": "Runner" }),
    )
    .await;

    // 1. Attach Runner R to Source A via an invite-only `intent://node` link.
    let pair_out = pair_node(&runner_dir, &["--yes", "--host", "127.0.0.1"]).await;
    assert!(
        pair_out.status.success(),
        "pair --node failed: {}",
        String::from_utf8_lossy(&pair_out.stderr)
    );
    let invite_uri = node_link(&String::from_utf8_lossy(&pair_out.stdout));
    let claimed = ok(
        &mut source_ws,
        2,
        "remoteMachines.claim",
        json!({ "uri": invite_uri }),
    )
    .await;
    let runner_id = claimed["machine"]["id"].as_str().unwrap().to_owned();

    // 2. Seed a cloud entry on Source A via transferImport (no external network call needed)
    //    plus runner order (runner first, then cloud, then local) and `leastBusy` strategy.
    let seed = ok(
        &mut source_ws,
        3,
        "remoteMachines.transferImport",
        json!({
            "cloudEntries": [{
                "id": "cm-e2b-prod",
                "provider": "e2b",
                "name": "E2B Prod",
                "templateProject": "intent",
                "size": "4x8",
                "idlePauseMinutes": 20,
                "pausedDeleteDays": 5,
                "apiKey": "e2b-transfer-secret-key"
            }],
            "order": [
                { "kind": "machine", "nodeId": runner_id },
                { "kind": "cloud", "cloudMachineId": "cm-e2b-prod" },
                { "kind": "local" }
            ],
            "strategy": "leastBusy",
            "roles": [
                { "row": { "kind": "machine", "nodeId": runner_id }, "role": "onRequest" },
                { "row": { "kind": "cloud", "cloudMachineId": "cm-e2b-prod" }, "role": "auto" }
            ]
        }),
    )
    .await;
    assert_eq!(seed["cloudEntries"][0]["status"], "copied", "{seed}");
    assert_eq!(seed["orderApplied"], json!(true), "{seed}");
    assert_eq!(seed["strategyApplied"], json!(true), "{seed}");
    assert_eq!(seed["rolesApplied"], json!(true), "{seed}");

    // 3. Seed saved hosts on Source A: Target B itself + another host H.
    let upsert = ok(
        &mut source_ws,
        4,
        "savedHosts.upsert",
        json!({
            "mode": "sync",
            "replaceAll": true,
            "hosts": [
                {
                    "id": "conn-target",
                    "label": "Target Box",
                    "host": "127.0.0.1",
                    "hosts": ["127.0.0.1"],
                    "port": target_port,
                    "fingerprint": target_fp,
                    "token": TOKEN,
                    "detectHosts": true,
                    "daemonMode": "regular"
                },
                {
                    "id": "conn-other",
                    "label": "Build Server",
                    "host": "10.0.0.42",
                    "hosts": ["10.0.0.42"],
                    "port": 5181,
                    "fingerprint": "AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99",
                    "token": "other-host-owner-token",
                    "detectHosts": true,
                    "accent": "emerald",
                    "daemonMode": "regular"
                }
            ]
        }),
    )
    .await;
    assert_eq!(upsert["hosts"].as_array().unwrap().len(), 2, "{upsert}");

    // 4a. Dry-run includes the exported runner roles so users can preview them.
    let dry_out = Command::new(env!("CARGO_BIN_EXE_intentd"))
        .args(["machines", "transfer", "Target Box", "--dry-run", "--json"])
        .env("INTENTD_DATA_DIR", &source_dir)
        .stdin(Stdio::null())
        .output()
        .expect("run intentd machines transfer --dry-run");
    assert!(
        dry_out.status.success(),
        "dry-run failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&dry_out.stdout),
        String::from_utf8_lossy(&dry_out.stderr)
    );
    let dry_json: Value = serde_json::from_slice(&dry_out.stdout).expect("valid dry-run json");
    let dry_roles = dry_json["roles"].as_array().expect("dry-run roles array");
    assert_eq!(dry_roles.len(), 3, "{dry_json}");
    assert!(
        dry_roles.iter().any(|r| {
            r["row"]["kind"] == "machine"
                && r["row"]["nodeId"] == runner_id
                && r["role"] == "onRequest"
        }),
        "{dry_json}"
    );
    assert!(
        dry_roles.iter().any(|r| {
            r["row"]["kind"] == "cloud"
                && r["row"]["cloudMachineId"] == "cm-e2b-prod"
                && r["role"] == "auto"
        }),
        "{dry_json}"
    );

    // 4b. Run `intentd machines transfer "Target Box" --json` against Source A.
    let xfer_out = Command::new(env!("CARGO_BIN_EXE_intentd"))
        .args(["machines", "transfer", "Target Box", "--json"])
        .env("INTENTD_DATA_DIR", &source_dir)
        .stdin(Stdio::null())
        .output()
        .expect("run intentd machines transfer");
    assert!(
        xfer_out.status.success(),
        "transfer failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&xfer_out.stdout),
        String::from_utf8_lossy(&xfer_out.stderr)
    );
    let xfer_json: Value = serde_json::from_slice(&xfer_out.stdout).expect("valid transfer json");
    assert_eq!(xfer_json["runners"][0]["status"], "copied", "{xfer_json}");
    assert_eq!(
        xfer_json["cloudEntries"][0]["status"], "copied",
        "{xfer_json}"
    );
    assert_eq!(xfer_json["orderApplied"], json!(true), "{xfer_json}");
    assert_eq!(xfer_json["strategyApplied"], json!(true), "{xfer_json}");
    assert_eq!(xfer_json["rolesApplied"], json!(true), "{xfer_json}");
    assert_eq!(
        xfer_json["savedHosts"][0]["label"], "Build Server",
        "{xfer_json}"
    );
    assert_eq!(
        xfer_json["savedHosts"][0]["status"], "copied",
        "{xfer_json}"
    );

    // 5. Verify Target B received Runner R, Cloud entry, Order/Strategy, and Build Server (not itself).
    let target_runners = ok(&mut target_ws, 2, "remoteMachines.list", json!({})).await;
    assert_eq!(
        target_runners["machines"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["id"].as_str() == Some(runner_id.as_str()))
            .count(),
        1,
        "{target_runners}"
    );
    let target_cloud = ok(&mut target_ws, 3, "cloudMachines.list", json!({})).await;
    assert_eq!(
        target_cloud["providers"][0]["name"],
        json!("E2B Prod"),
        "{target_cloud}"
    );
    let target_order = ok(&mut target_ws, 4, "remoteMachines.order", json!({})).await;
    assert_eq!(
        target_order["strategy"],
        json!("leastBusy"),
        "{target_order}"
    );
    assert_eq!(
        target_order["order"][0]["nodeId"],
        json!(runner_id),
        "{target_order}"
    );
    assert_eq!(
        target_order["order"][0]["role"],
        json!("onRequest"),
        "{target_order}"
    );
    assert_eq!(
        target_order["order"][1]["cloudMachineId"],
        json!("cm-e2b-prod"),
        "{target_order}"
    );
    assert_eq!(
        target_order["order"][1]["role"],
        json!("auto"),
        "{target_order}"
    );
    let target_hosts = ok(&mut target_ws, 5, "savedHosts.exportSecrets", json!({})).await;
    let hosts_arr = target_hosts["hosts"].as_array().unwrap();
    assert_eq!(hosts_arr.len(), 1, "{target_hosts}");
    assert_eq!(hosts_arr[0]["label"], json!("Build Server"));
    assert_eq!(hosts_arr[0]["token"], json!("other-host-owner-token"));

    // 6. Verify Runner R now has 2 separate credentials (Source A AND Target B).
    let runner_execs = ok(&mut runner_ws, 2, "executor.list", json!({})).await;
    assert_eq!(
        runner_execs["backends"].as_array().unwrap().len(),
        2,
        "{runner_execs}"
    );

    // 7. Verify Source A kept everything intact (copy-only).
    let source_runners = ok(&mut source_ws, 5, "remoteMachines.list", json!({})).await;
    assert_eq!(source_runners["machines"].as_array().unwrap().len(), 1);
    let source_hosts = ok(&mut source_ws, 6, "savedHosts.list", json!({})).await;
    assert_eq!(source_hosts["hosts"].as_array().unwrap().len(), 2);

    // 8. Re-running transfer is idempotent (every item reports `already-present`).
    let repeat_out = Command::new(env!("CARGO_BIN_EXE_intentd"))
        .args(["machines", "transfer", "Target Box", "--json"])
        .env("INTENTD_DATA_DIR", &source_dir)
        .stdin(Stdio::null())
        .output()
        .expect("repeat intentd machines transfer");
    assert!(repeat_out.status.success());
    let repeat_json: Value = serde_json::from_slice(&repeat_out.stdout).expect("repeat json");
    assert_eq!(
        repeat_json["runners"][0]["status"], "already-present",
        "{repeat_json}"
    );
    assert_eq!(
        repeat_json["cloudEntries"][0]["status"], "already-present",
        "{repeat_json}"
    );
    assert_eq!(
        repeat_json["savedHosts"][0]["status"], "already-present",
        "{repeat_json}"
    );
}
