//! Unit tests for the `system.*` control fast-path (§5.7).

use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::{json, Value};

use super::*;

// `credential_pid` recorder is `Option<Option<_>>`: never-called vs called-with-None.
#[expect(clippy::option_option)]
struct FakeControl {
    status: SystemStatus,
    shutdown_called: AtomicBool,
    credential: Option<(String, String)>,
    credential_pid: std::sync::Mutex<Option<Option<u64>>>,
    update_error: Option<String>,
    update_called: AtomicBool,
    exact_target: std::sync::Mutex<Option<String>>,
}

impl FakeControl {
    fn new() -> Self {
        Self {
            exact_target: std::sync::Mutex::new(None),
            status: SystemStatus {
                listen_mode: "both".to_string(),
                uds: true,
                tcp: true,
                port: Some(5180),
                clients: 2,
                agents: 1,
                fingerprint: Some("AB:CD".to_string()),
                os: "macos".to_string(),
                arch: "aarch64".to_string(),
                has_display: true,
                max_agents: 20,
                version: "0.1.0".to_string(),
                build_commit: Some("0123456789abcdef".to_string()),
                uptime_seconds: 123,
                local_ips: vec!["192.168.1.10".to_string(), "10.0.0.5".to_string()],
                tc_address: Some("tc7f2a91.tailcat.net".to_string()),
                hostname: "studio.local".to_string(),
                pretty_hostname: "Clement's Mac Studio".to_string(),
                device_kind: Some("macStudio".to_string()),
                hardware_model: Some("Mac Studio".to_string()),
                cpu_percent: 12.5,
                host_cpu_percent: Some(64.5),
                load_average: Some(LoadAverage {
                    one: 1.42,
                    five: 1.18,
                    fifteen: 0.95,
                }),
                memory_bytes: 104_857_600,
                child_processes: Some(4),
                child_memory_bytes: Some(2_684_354_560),
                child_memory_peak_bytes: Some(5_368_709_120),
                agent_memory_bytes: Some(2_147_483_648),
                agent_process_count: Some(3),
                agent_memory_budget_bytes: Some(21_474_836_480),
                agent_memory_charged_bytes: Some(3_221_225_472),
                queued_spawns: Some(1),
                workspaces_disk_available_bytes: Some(250_000_000_000),
                workspaces_disk_total_bytes: Some(1_000_000_000_000),
                file_watch: Some(FileWatchStatus {
                    active_streams: 2,
                    total_roots: 5,
                    failed_roots: 0,
                }),
                fd_count: Some(312),
                fd_limit: Some(10240),
                update_supported: true,
                busy_agents: 1,
                idle_update_check: IdleUpdateCheckStatus {
                    enabled: true,
                    supported: true,
                    last_requested_at: Some("2026-09-15T14:00:00Z".to_string()),
                    next_eligible_at: Some("2026-09-15T15:00:00Z".to_string()),
                    restart_pending: true,
                    running_scripts: 2,
                    restart_deferred_until: Some("2026-09-15T16:30:00Z".to_string()),
                },
                remote_links: Some(crate::RemoteLinks {
                    backends: 1,
                    machines: 2,
                }),
                workload_containment: None,
                runner_waits: None,
            },
            shutdown_called: AtomicBool::new(false),
            credential: None,
            credential_pid: std::sync::Mutex::new(None),
            update_error: None,
            update_called: AtomicBool::new(false),
        }
    }

    fn with_credential(username: &str, password: &str) -> Self {
        Self {
            credential: Some((username.to_string(), password.to_string())),
            ..Self::new()
        }
    }

    fn with_update_error(message: &str) -> Self {
        Self {
            update_error: Some(message.to_string()),
            ..Self::new()
        }
    }
}

impl SystemControl for FakeControl {
    fn daemon_version(&self) -> &str {
        &self.status.version
    }
    fn exact_update_supported(&self) -> bool {
        self.update_error.is_none()
    }
    fn request_exact_update(&self, target: &str) -> Result<(), String> {
        *self.exact_target.lock().unwrap() = Some(target.into());
        Ok(())
    }
    fn status(&self) -> SystemStatus {
        self.status.clone()
    }
    fn host_environment(&self) -> crate::host_env::HostEnvironment {
        crate::host_env::HostEnvironment {
            hostname: self.status.hostname.clone(),
            pretty_hostname: self.status.pretty_hostname.clone(),
            device_kind: self.status.device_kind.clone(),
            hardware_model: self.status.hardware_model.clone(),
        }
    }
    fn request_shutdown(&self) {
        self.shutdown_called.store(true, Ordering::SeqCst);
    }
    fn request_update(&self) -> Result<(), String> {
        self.update_called.store(true, Ordering::SeqCst);
        match &self.update_error {
            Some(message) => Err(message.clone()),
            None => Ok(()),
        }
    }
    fn git_credential(
        &self,
        client_pid: Option<u64>,
    ) -> Pin<Box<dyn Future<Output = Option<(String, String)>> + Send + '_>> {
        Box::pin(async move {
            *self.credential_pid.lock().unwrap() = Some(client_pid);
            self.credential.clone()
        })
    }
}

#[test]
fn classify_only_matches_system_methods() {
    assert!(classify(&json!({ "jsonrpc": "2.0", "id": 1, "method": "system.status" })).is_some());
    assert!(classify(&json!({ "jsonrpc": "2.0", "id": 1, "method": "system.shutdown" })).is_some());
    assert!(
        classify(&json!({ "jsonrpc": "2.0", "id": 1, "method": "system.gitCredential" })).is_some()
    );
    assert!(
        classify(&json!({ "jsonrpc": "2.0", "id": 1, "method": "system.requestUpdate" })).is_some()
    );
    // Non-system methods fall through.
    assert!(classify(&json!({ "jsonrpc": "2.0", "id": 1, "method": "workspace.list" })).is_none());
    // Wrong jsonrpc version falls through.
    assert!(classify(&json!({ "jsonrpc": "1.0", "id": 1, "method": "system.status" })).is_none());
    // A bad id type falls through (the dispatcher returns -32600).
    assert!(classify(&json!({ "jsonrpc": "2.0", "id": [1], "method": "system.status" })).is_none());
}

#[test]
fn status_json_local_vs_remote_locality() {
    let status = FakeControl::new().status;
    let local = status_json(&status, true);
    assert_eq!(local["host"]["locality"], "local");
    assert_eq!(local["running"], true);
    assert_eq!(local["listenMode"], "both");
    assert_eq!(local["transports"], json!(["uds", "tcp"]));
    assert_eq!(local["port"], 5180);
    assert_eq!(local["clients"], 2);
    assert_eq!(local["agents"], 1);
    assert_eq!(local["maxAgents"], 20);
    assert_eq!(local["version"], "0.1.0");
    assert_eq!(local["buildCommit"], "0123456789abcdef");
    assert_eq!(local["uptimeSeconds"], 123);
    assert_eq!(local["cpuPercent"], 12.5);
    assert_eq!(local["hostCpuPercent"], 64.5);
    assert_eq!(
        local["loadAverage"],
        json!({ "one": 1.42, "five": 1.18, "fifteen": 0.95 })
    );
    assert_eq!(local["memoryBytes"], 104_857_600u64);
    assert_eq!(local["fingerprint"], "AB:CD");
    assert_eq!(local["localIps"], json!(["192.168.1.10", "10.0.0.5"]));
    assert_eq!(local["tcAddress"], "tc7f2a91.tailcat.net");
    assert_eq!(local["hostname"], "studio.local");
    assert_eq!(local["prettyHostname"], "Clement's Mac Studio");
    assert_eq!(local["protocolVersion"], crate::protocol::PROTOCOL_VERSION);
    assert_eq!(local["host"]["os"], "macos");
    assert_eq!(local["host"]["arch"], "aarch64");
    assert_eq!(local["host"]["hasDisplay"], true);
    assert_eq!(local["host"]["deviceKind"], "macStudio");
    assert_eq!(local["host"]["hardwareModel"], "Mac Studio");
    // Supervision probe (intent-hq/intent#3875): a plain boolean, always
    // present, so a client can gate its update affordance without probing
    // system.requestUpdate.
    assert_eq!(local["updateSupported"], true);
    // Idle-update handshake visibility: busy-turn count plus the requester /
    // staged-restart state, RFC 3339 timestamps as plain strings.
    assert_eq!(local["busyAgents"], 1);
    assert_eq!(
        local["idleUpdateCheck"],
        json!({
            "enabled": true,
            "supported": true,
            "lastRequestedAt": "2026-09-15T14:00:00Z",
            "nextEligibleAt": "2026-09-15T15:00:00Z",
            "restartPending": true,
            "runningScripts": 2,
            "restartDeferredUntil": "2026-09-15T16:30:00Z",
        })
    );

    let remote = status_json(&status, false);
    assert_eq!(remote["host"]["locality"], "remote");
    assert_eq!(remote["protocolVersion"], crate::protocol::PROTOCOL_VERSION);
    // The routing fields are served to remote callers too — that is the point:
    // an authenticated WSS client refreshes its host list from system.status.
    assert_eq!(remote["localIps"], json!(["192.168.1.10", "10.0.0.5"]));
    assert_eq!(remote["tcAddress"], "tc7f2a91.tailcat.net");
    assert_eq!(remote["hostname"], "studio.local");
    assert_eq!(remote["prettyHostname"], "Clement's Mac Studio");
}

#[test]
fn status_json_uds_only_has_no_port_or_fingerprint() {
    let status = SystemStatus {
        listen_mode: "uds".to_string(),
        uds: true,
        tcp: false,
        port: None,
        clients: 0,
        agents: 0,
        fingerprint: None,
        os: "linux".to_string(),
        arch: "x86_64".to_string(),
        has_display: false,
        max_agents: 8,
        version: "0.1.0".to_string(),
        build_commit: None,
        uptime_seconds: 456,
        local_ips: Vec::new(),
        tc_address: None,
        hostname: "intent".to_string(),
        pretty_hostname: "intent".to_string(),
        device_kind: None,
        hardware_model: None,
        cpu_percent: 0.0,
        host_cpu_percent: None,
        load_average: None,
        memory_bytes: 0,
        child_processes: None,
        child_memory_bytes: None,
        child_memory_peak_bytes: None,
        agent_memory_bytes: None,
        agent_process_count: None,
        agent_memory_budget_bytes: None,
        agent_memory_charged_bytes: None,
        queued_spawns: None,
        workspaces_disk_available_bytes: None,
        workspaces_disk_total_bytes: None,
        file_watch: None,
        fd_count: None,
        fd_limit: None,
        update_supported: false,
        busy_agents: 0,
        idle_update_check: IdleUpdateCheckStatus::default(),
        remote_links: None,
        workload_containment: None,
        runner_waits: None,
    };
    let v = status_json(&status, true);
    assert_eq!(v["transports"], json!(["uds"]));
    assert_eq!(v["port"], Value::Null);
    assert_eq!(v["fingerprint"], Value::Null);
    // No routable interfaces still yields an (empty) array, never null.
    assert_eq!(v["localIps"], json!([]));
    assert_eq!(v["hostname"], "intent");
    assert_eq!(
        v["prettyHostname"], "intent",
        "falls back to hostname when no pretty name exists"
    );
    // An unsampled child tree is explicitly null — never a misleading 0, which
    // a bundle would read as "the daemon has no child processes".
    assert_eq!(v["childProcesses"], Value::Null);
    assert_eq!(v["childMemoryBytes"], Value::Null);
    assert_eq!(v["childMemoryPeakBytes"], Value::Null);
    // The agent-attributed share rides the same sample: null alongside it.
    assert_eq!(v["agentMemoryBytes"], Value::Null);
    assert_eq!(v["agentProcessCount"], Value::Null);
    // Budget off ⇒ the budget fields are ABSENT (presence-detected), not null.
    let obj = v.as_object().unwrap();
    // Builds without source metadata omit the additive identity field.
    assert!(!obj.contains_key("buildCommit"));
    assert!(!obj.contains_key("agentMemoryBudgetBytes"));
    assert!(!obj.contains_key("agentMemoryChargedBytes"));
    assert!(!obj.contains_key("queuedSpawns"));
    // No disk sample ⇒ the disk fields are ABSENT (presence-detected), not null.
    assert!(!obj.contains_key("workspacesDiskAvailableBytes"));
    assert!(!obj.contains_key("workspacesDiskTotalBytes"));
    // Watcher registry not started yet ⇒ fileWatch is ABSENT, not null.
    assert!(!obj.contains_key("fileWatch"));
    // A daemon that does not report link counts ⇒ remoteLinks is ABSENT.
    assert!(!obj.contains_key("remoteLinks"));
    // Unsampled host CPU ⇒ hostCpuPercent is ABSENT, not null.
    assert!(!obj.contains_key("hostCpuPercent"));
    // No load average (e.g. Windows) ⇒ loadAverage is ABSENT, not null.
    assert!(!obj.contains_key("loadAverage"));
    // No descriptor sample / unreadable limit ⇒ fd fields are ABSENT, not null.
    assert!(!obj.contains_key("fdCount"));
    assert!(!obj.contains_key("fdLimit"));
    // Tunnel disabled/down ⇒ tcAddress is ABSENT (presence-detected), not null.
    assert!(!obj.contains_key("tcAddress"));
    // Unsupervised daemon ⇒ updateSupported is PRESENT and false — a plain
    // boolean, never absent or null.
    assert_eq!(v["updateSupported"], false);
    // Idle-update handshake off ⇒ the object is still PRESENT with the
    // booleans false and the timestamps explicitly null — never absent.
    assert_eq!(v["busyAgents"], 0);
    assert_eq!(
        v["idleUpdateCheck"],
        json!({
            "enabled": false,
            "supported": false,
            "lastRequestedAt": Value::Null,
            "nextEligibleAt": Value::Null,
            "restartPending": false,
            "runningScripts": 0,
            "restartDeferredUntil": Value::Null,
        })
    );
    assert!(v["host"].get("deviceKind").is_none());
    assert!(v["host"].get("hardwareModel").is_none());
}

/// The descendant-tree fields ride `system.status` so a debug
/// bundle can attribute system memory pressure to agent child processes: the
/// daemon's own `memoryBytes` is a small fraction of what its tree costs.
#[test]
fn status_json_carries_the_child_process_tree_sample() {
    let control = FakeControl::new();
    let v = status_json(&control.status, true);
    assert_eq!(v["childProcesses"], 4);
    assert_eq!(v["childMemoryBytes"], 2_684_354_560u64);
    // The peak is a separate field, not a copy of the instantaneous value: a
    // bundle captured after a burst drains sees baseline in `childMemoryBytes`
    // and the overshoot only in `childMemoryPeakBytes`.
    assert_eq!(v["childMemoryPeakBytes"], 5_368_709_120u64);
    // The agent-attributed share of the tree and the number of spawned
    // agents with a live root pid, from the same sweep.
    assert_eq!(v["agentMemoryBytes"], 2_147_483_648u64);
    assert_eq!(v["agentProcessCount"], 3);
    // Own-RSS and tree-RSS are distinct fields; the tree dwarfs the daemon.
    assert_eq!(v["memoryBytes"], 104_857_600u64);
}

/// With the aggregate budget installed (monorepo#2063) the three budget
/// fields ride `system.status`, so a client can render "why is my agent
/// queued" truthfully: the configured ceiling, the bytes admission actually
/// compares, and the spawns currently waiting.
#[test]
fn status_json_carries_the_budget_fields_when_installed() {
    let v = status_json(&FakeControl::new().status, true);
    assert_eq!(v["agentMemoryBudgetBytes"], 21_474_836_480u64);
    assert_eq!(v["agentMemoryChargedBytes"], 3_221_225_472u64);
    assert_eq!(v["queuedSpawns"], 1);

    // Budget installed but no tree sample yet: the budget is inert, so the
    // charged bytes are absent while the ceiling and queue depth still serve.
    let mut status = FakeControl::new().status;
    status.agent_memory_charged_bytes = None;
    status.queued_spawns = Some(0);
    let v = status_json(&status, true);
    assert_eq!(v["agentMemoryBudgetBytes"], 21_474_836_480u64);
    assert!(!v
        .as_object()
        .unwrap()
        .contains_key("agentMemoryChargedBytes"));
    assert_eq!(v["queuedSpawns"], 0);
}

/// The workspaces-root disk fields ride `system.status` so a client can warn
/// when the volume hosting workspace checkouts is running out of space.
#[test]
fn status_json_carries_the_workspaces_disk_fields_when_sampled() {
    let v = status_json(&FakeControl::new().status, true);
    assert_eq!(v["workspacesDiskAvailableBytes"], 250_000_000_000u64);
    assert_eq!(v["workspacesDiskTotalBytes"], 1_000_000_000_000u64);
}

/// `remoteLinks` carries the live daemon-to-daemon link counts: the
/// backends linked in to this machine and the exposed machines it is linked
/// out to, zero when none, and is administrator-only.
#[test]
fn status_json_carries_host_cpu_percent_and_omits_invalid_values() {
    let mut status = FakeControl::new().status;
    let v = status_json(&status, true);
    assert_eq!(v["hostCpuPercent"], 64.5);
    assert!(
        !super::COLLABORATOR_STATUS_FIELDS.contains(&"hostCpuPercent"),
        "whole-host CPU stays administrator-only"
    );

    status.host_cpu_percent = Some(104.0);
    let v = status_json(&status, true);
    assert_eq!(v["hostCpuPercent"], 100.0);

    status.host_cpu_percent = Some(-0.0);
    let v = status_json(&status, true);
    assert_eq!(v["hostCpuPercent"], 0.0);

    for invalid in [None, Some(-0.1), Some(f32::NAN), Some(f32::INFINITY)] {
        status.host_cpu_percent = invalid;
        let v = status_json(&status, true);
        assert!(
            !v.as_object().unwrap().contains_key("hostCpuPercent"),
            "invalid host_cpu_percent {invalid:?} must be omitted"
        );
    }
}

#[test]
fn status_json_carries_load_average_and_omits_invalid_values() {
    let mut status = FakeControl::new().status;
    let v = status_json(&status, true);
    assert_eq!(
        v["loadAverage"],
        json!({ "one": 1.42, "five": 1.18, "fifteen": 0.95 })
    );
    assert!(
        !super::COLLABORATOR_STATUS_FIELDS.contains(&"loadAverage"),
        "host load averages stay administrator-only"
    );

    assert_eq!(
        LoadAverage::new(0.0, 0.0, 0.0),
        Some(LoadAverage {
            one: 0.0,
            five: 0.0,
            fifteen: 0.0
        })
    );
    assert_eq!(LoadAverage::new(-0.1, 1.0, 1.0), None);
    assert_eq!(LoadAverage::new(1.0, f64::NAN, 1.0), None);
    assert_eq!(LoadAverage::new(1.0, 1.0, f64::INFINITY), None);

    // Even a manually constructed invalid LoadAverage is omitted instead of emitting null.
    status.load_average = Some(LoadAverage {
        one: f64::NAN,
        five: 1.0,
        fifteen: 0.5,
    });
    let v = status_json(&status, true);
    assert!(!v.as_object().unwrap().contains_key("loadAverage"));
}

#[test]
fn status_json_carries_the_remote_link_counts() {
    let mut status = FakeControl::new().status;
    let v = status_json(&status, true);
    assert_eq!(v["remoteLinks"], json!({ "backends": 1, "machines": 2 }));
    status.remote_links = Some(crate::RemoteLinks::default());
    let v = status_json(&status, true);
    assert_eq!(v["remoteLinks"], json!({ "backends": 0, "machines": 0 }));
    assert!(
        !super::COLLABORATOR_STATUS_FIELDS.contains(&"remoteLinks"),
        "link counts stay administrator-only"
    );
}

/// `runnerWaits` keeps the documented wire shape (monorepo §5.7 "runner
/// waits"): lock state flattened into each home lock, `holder` and
/// `cacheLock` omitted when absent, and administrator-only.
#[test]
fn status_json_carries_the_runner_waits_in_the_documented_shape() {
    use crate::{HomeLockWait, LaunchWait, LockHolder, LockWait, LockWaiter, RunnerWaits};
    let mut status = FakeControl::new().status;
    assert!(!status_json(&status, true)
        .as_object()
        .unwrap()
        .contains_key("runnerWaits"));
    let waiter = |op: &str, waited_ms| LockWaiter {
        op: op.to_owned(),
        waited_ms,
    };
    status.runner_waits = Some(vec![
        RunnerWaits {
            backend: "Studio".to_owned(),
            launches: vec![LaunchWait {
                agent_id: "agent-1".to_owned(),
                workspace_id: "ws-1".to_owned(),
                stage: "homeLock".to_owned(),
                home_id: Some("home-1".to_owned()),
                waited_ms: 840_000,
                stage_ms: 830_000,
            }],
            home_locks: vec![
                HomeLockWait {
                    home_id: "home-1".to_owned(),
                    lock: "home".to_owned(),
                    state: LockWait {
                        holder: Some(LockHolder {
                            op: "open".to_owned(),
                            held_ms: 842_000,
                        }),
                        waiters: vec![waiter("reopen", 830_000)],
                    },
                },
                HomeLockWait {
                    home_id: "home-2".to_owned(),
                    lock: "stop".to_owned(),
                    state: LockWait {
                        holder: None,
                        waiters: vec![waiter("stop", 5)],
                    },
                },
            ],
            cache_lock: None,
        },
        RunnerWaits {
            backend: "Work".to_owned(),
            cache_lock: Some(LockWait {
                holder: Some(LockHolder {
                    op: "seed".to_owned(),
                    held_ms: 1_200,
                }),
                waiters: Vec::new(),
            }),
            ..RunnerWaits::default()
        },
    ]);
    let v = status_json(&status, true);
    assert_eq!(
        v["runnerWaits"],
        json!([
            {
                "backend": "Studio",
                "launches": [{
                    "agentId": "agent-1",
                    "workspaceId": "ws-1",
                    "stage": "homeLock",
                    "homeId": "home-1",
                    "waitedMs": 840_000,
                    "stageMs": 830_000
                }],
                "homeLocks": [
                    {
                        "homeId": "home-1",
                        "lock": "home",
                        "holder": { "op": "open", "heldMs": 842_000 },
                        "waiters": [{ "op": "reopen", "waitedMs": 830_000 }]
                    },
                    {
                        "homeId": "home-2",
                        "lock": "stop",
                        "waiters": [{ "op": "stop", "waitedMs": 5 }]
                    }
                ]
            },
            {
                "backend": "Work",
                "launches": [],
                "homeLocks": [],
                "cacheLock": { "holder": { "op": "seed", "heldMs": 1_200 }, "waiters": [] }
            }
        ])
    );
    assert!(
        !collaborator_status_json(&status, true)
            .as_object()
            .unwrap()
            .contains_key("runnerWaits"),
        "runner waits stay administrator-only"
    );
}

/// The fileWatch object rides `system.status` once the watcher registry is
/// live (intent-hq/intent#3708), so a client — and a debug bundle — can see
/// whether the daemon's watch coverage is degraded (`failedRoots > 0` means
/// file events under those roots are silently missed) rather than digging
/// WARN lines out of the daemon log.
#[test]
fn status_json_carries_the_file_watch_coverage_when_available() {
    let v = status_json(&FakeControl::new().status, true);
    assert_eq!(v["fileWatch"]["activeStreams"], 2);
    assert_eq!(v["fileWatch"]["totalRoots"], 5);
    assert_eq!(v["fileWatch"]["failedRoots"], 0);

    // Degraded coverage renders the failed count verbatim.
    let mut status = FakeControl::new().status;
    status.file_watch = Some(FileWatchStatus {
        active_streams: 1,
        total_roots: 5,
        failed_roots: 3,
    });
    let v = status_json(&status, true);
    assert_eq!(v["fileWatch"]["failedRoots"], 3);
}

/// The descriptor gauge rides `system.status` (intent-hq/intent#4390) so a
/// debug bundle can attribute EMFILE symptoms to descriptor pressure: the
/// daemon's open count next to the soft limit it runs under.
#[test]
fn status_json_carries_the_fd_count_and_limit_when_sampled() {
    let v = status_json(&FakeControl::new().status, true);
    assert_eq!(v["fdCount"], 312);
    assert_eq!(v["fdLimit"], 10240);

    // The two are independent: a readable limit with no count sample yet (or
    // a platform without a countable fd table) still serves the limit alone.
    let mut status = FakeControl::new().status;
    status.fd_count = None;
    let v = status_json(&status, true);
    assert!(!v.as_object().unwrap().contains_key("fdCount"));
    assert_eq!(v["fdLimit"], 10240);
}

/// The collaborator projection keeps exactly the boot / routing /
/// host-identity subset, byte-identical in value to the administrator's
/// snapshot, and drops every daemon-global count and telemetry field.
#[test]
fn collaborator_status_json_projects_to_guest_safe_fields() {
    let status = FakeControl::new().status;
    let full = status_json(&status, false);
    let guest = collaborator_status_json(&status, false);

    let mut keys: Vec<&str> = guest
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "buildCommit",
            "fingerprint",
            "host",
            "hostname",
            "listenMode",
            "localIps",
            "port",
            "prettyHostname",
            "protocolVersion",
            "running",
            "tcAddress",
            "version",
        ]
    );
    let mut host_keys: Vec<&str> = guest["host"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    host_keys.sort_unstable();
    assert_eq!(
        host_keys,
        ["arch", "deviceKind", "hardwareModel", "locality", "os"]
    );

    // Retained values are the administrator's, unmodified.
    for key in COLLABORATOR_STATUS_FIELDS.iter().filter(|k| **k != "host") {
        assert_eq!(guest[*key], full[*key], "{key}");
    }
    for key in COLLABORATOR_STATUS_HOST_FIELDS {
        assert_eq!(guest["host"][*key], full["host"][*key], "host.{key}");
    }
    assert_eq!(guest["host"]["locality"], "remote");

    // The fields the guest must not see are present on the full snapshot
    // (so the projection is what removed them) and absent here.
    for key in [
        "transports",
        "clients",
        "agents",
        "busyAgents",
        "maxAgents",
        "uptimeSeconds",
        "cpuPercent",
        "memoryBytes",
        "childProcesses",
        "childMemoryBytes",
        "childMemoryPeakBytes",
        "agentMemoryBudgetBytes",
        "agentMemoryChargedBytes",
        "queuedSpawns",
        "workspacesDiskAvailableBytes",
        "workspacesDiskTotalBytes",
        "fileWatch",
        "fdCount",
        "fdLimit",
        "updateSupported",
        "idleUpdateCheck",
    ] {
        assert!(full.get(key).is_some(), "{key} missing from full snapshot");
        assert!(guest.get(key).is_none(), "{key} leaked to collaborator");
    }
    assert!(full["host"].get("hasDisplay").is_some());
    assert!(guest["host"].get("hasDisplay").is_none());
}

/// Presence-detected fields stay presence-detected under the projection:
/// a daemon without a tunnel / build commit / device identity omits them for
/// the collaborator too, never `null`.
#[test]
fn collaborator_status_json_keeps_presence_detection() {
    let mut status = FakeControl::new().status;
    status.tc_address = None;
    status.build_commit = None;
    status.device_kind = None;
    status.hardware_model = None;
    let guest = collaborator_status_json(&status, true);
    let obj = guest.as_object().unwrap();
    assert!(!obj.contains_key("tcAddress"));
    assert!(!obj.contains_key("buildCommit"));
    let host = guest["host"].as_object().unwrap();
    assert!(!host.contains_key("deviceKind"));
    assert!(!host.contains_key("hardwareModel"));
    assert_eq!(guest["host"]["locality"], "local");
    assert_eq!(guest["localIps"], json!(["192.168.1.10", "10.0.0.5"]));
}

#[tokio::test]
async fn handle_status_returns_a_response_frame() {
    let control = FakeControl::new();
    let req = classify(&json!({ "jsonrpc": "2.0", "id": 7, "method": "system.status" })).unwrap();
    let frame = handle(req, &control, true, true, true)
        .await
        .expect("status has a response");
    let parsed: Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(parsed["id"], 7);
    assert_eq!(parsed["result"]["running"], true);
    // Administrator: the full snapshot, counts included.
    assert_eq!(parsed["result"]["agents"], 1);
    assert_eq!(parsed["result"]["clients"], 2);
    assert_eq!(
        parsed["result"].get("collaborationName"),
        Some(&Value::Null)
    );
    assert!(!control.shutdown_called.load(Ordering::SeqCst));
}

/// A non-administrator `system.status` is answered with the collaborator
/// projection: same envelope, no daemon-global counts or telemetry.
#[tokio::test]
async fn handle_status_projects_for_non_administrator() {
    let control = FakeControl::new();
    let req = classify(&json!({ "jsonrpc": "2.0", "id": 8, "method": "system.status" })).unwrap();
    let frame = handle(req, &control, false, false, false)
        .await
        .expect("status has a response");
    let parsed: Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(parsed["id"], 8);
    assert_eq!(parsed["jsonrpc"], "2.0");
    let mut expected = collaborator_status_json(&control.status, false);
    expected["collaborationName"] = Value::Null;
    assert_eq!(parsed["result"], expected);
    assert_eq!(parsed["result"]["running"], true);
    assert_eq!(parsed["result"]["hostname"], "studio.local");
    assert_eq!(parsed["result"]["host"]["locality"], "remote");
    assert!(parsed["result"].get("agents").is_none());
    assert!(parsed["result"].get("busyAgents").is_none());
    assert!(parsed["result"].get("clients").is_none());
    assert!(!control.shutdown_called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn handle_shutdown_triggers_request_and_acks() {
    let control = FakeControl::new();
    let req = classify(&json!({ "jsonrpc": "2.0", "id": 9, "method": "system.shutdown" })).unwrap();
    let frame = handle(req, &control, true, true, true)
        .await
        .expect("shutdown acks the request");
    let parsed: Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(parsed["id"], 9);
    assert_eq!(parsed["result"]["stopping"], true);
    assert!(control.shutdown_called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn handle_notification_gets_no_response() {
    let control = FakeControl::new();
    // No `id` member ⇒ a notification; shutdown still fires but no frame returns.
    let req = classify(&json!({ "jsonrpc": "2.0", "method": "system.shutdown" })).unwrap();
    assert!(handle(req, &control, true, true, true).await.is_none());
    assert!(control.shutdown_called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn handle_shutdown_remote_rejects_with_uds_only_error() {
    let control = FakeControl::new();
    let req =
        classify(&json!({ "jsonrpc": "2.0", "id": 11, "method": "system.shutdown" })).unwrap();
    let frame = handle(req, &control, false, false, true)
        .await
        .expect("remote shutdown gets an error response");
    let parsed: Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(parsed["id"], 11);
    assert_eq!(parsed["error"]["code"], -32001);
    assert_eq!(
        parsed["error"]["message"],
        "system.shutdown is available over UDS only"
    );
    assert!(!control.shutdown_called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn handle_shutdown_remote_notification_is_ignored() {
    let control = FakeControl::new();
    // A remote notification gets no frame back AND must not trigger shutdown.
    let req = classify(&json!({ "jsonrpc": "2.0", "method": "system.shutdown" })).unwrap();
    assert!(handle(req, &control, false, false, true).await.is_none());
    assert!(!control.shutdown_called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn request_update_supervised_returns_ok() {
    let control = FakeControl::new();
    let req =
        classify(&json!({ "jsonrpc": "2.0", "id": 31, "method": "system.requestUpdate" })).unwrap();
    let frame = handle(req, &control, true, true, true)
        .await
        .expect("requestUpdate has a response");
    let parsed: Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(parsed["id"], 31);
    assert_eq!(parsed["result"], json!({ "ok": true }));
    assert!(control.update_called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn request_update_unsupervised_maps_to_internal_error() {
    let control = FakeControl::with_update_error("daemon is not supervised by intentd-sitter");
    let req =
        classify(&json!({ "jsonrpc": "2.0", "id": 32, "method": "system.requestUpdate" })).unwrap();
    let parsed: Value =
        serde_json::from_str(&handle(req, &control, true, true, true).await.unwrap()).unwrap();
    assert_eq!(parsed["id"], 32);
    assert_eq!(parsed["error"]["code"], -32603);
    assert_eq!(
        parsed["error"]["message"],
        "daemon is not supervised by intentd-sitter"
    );
}

#[tokio::test]
async fn request_update_is_served_to_remote_callers() {
    // Unlike system.shutdown, remote (TCP/WSS) callers may trigger an update
    // check — that is the point of the method (a remote FE's update button).
    let control = FakeControl::new();
    let req =
        classify(&json!({ "jsonrpc": "2.0", "id": 33, "method": "system.requestUpdate" })).unwrap();
    let parsed: Value =
        serde_json::from_str(&handle(req, &control, false, false, true).await.unwrap()).unwrap();
    assert_eq!(parsed["result"], json!({ "ok": true }));
    assert!(control.update_called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn request_update_notification_fires_without_response() {
    let control = FakeControl::new();
    let req = classify(&json!({ "jsonrpc": "2.0", "method": "system.requestUpdate" })).unwrap();
    assert!(handle(req, &control, true, true, true).await.is_none());
    assert!(control.update_called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn git_credential_returns_credential_and_forwards_pid() {
    let control = FakeControl::with_credential("x-access-token", "gho_secret");
    let req = classify(&json!({
        "jsonrpc": "2.0", "id": 21, "method": "system.gitCredential",
        "params": { "pid": 4242, "protocol": "https", "host": "github.com" }
    }))
    .unwrap();
    let parsed: Value =
        serde_json::from_str(&handle(req, &control, true, true, true).await.unwrap()).unwrap();
    assert_eq!(parsed["id"], 21);
    assert_eq!(parsed["result"]["credential"]["username"], "x-access-token");
    assert_eq!(parsed["result"]["credential"]["password"], "gho_secret");
    assert_eq!(*control.credential_pid.lock().unwrap(), Some(Some(4242)));
}

#[tokio::test]
async fn git_credential_none_yields_null_and_pid_is_lenient() {
    let control = FakeControl::new();
    // In-scope request but no credential available → `credential: null`.
    let req = classify(&json!({
        "jsonrpc": "2.0", "id": 22, "method": "system.gitCredential",
        "params": { "protocol": "https", "host": "GitHub.COM" }
    }))
    .unwrap();
    let parsed: Value =
        serde_json::from_str(&handle(req, &control, true, true, true).await.unwrap()).unwrap();
    assert_eq!(parsed["result"]["credential"], Value::Null);
    assert_eq!(*control.credential_pid.lock().unwrap(), Some(None));

    // A non-numeric pid degrades to None instead of erroring (audit-only).
    let req = classify(&json!({
        "jsonrpc": "2.0", "id": 23, "method": "system.gitCredential",
        "params": { "pid": "nope", "protocol": "https", "host": "github.com" }
    }))
    .unwrap();
    let parsed: Value =
        serde_json::from_str(&handle(req, &control, true, true, true).await.unwrap()).unwrap();
    assert_eq!(parsed["result"]["credential"], Value::Null);
}

#[tokio::test]
async fn git_credential_out_of_scope_yields_null_without_resolver() {
    // The daemon-side gate: anything but https://github.com gets
    // `credential: null` and the resolver never runs — even when a
    // credential would have been available.
    let control = FakeControl::with_credential("x-access-token", "gho_secret");
    for params in [
        json!(null),
        json!({}),
        json!({ "pid": 1 }),
        json!({ "protocol": "https", "host": "gitlab.com" }),
        json!({ "protocol": "https", "host": "api.github.com" }),
        json!({ "protocol": "http", "host": "github.com" }),
        json!({ "protocol": "https" }),
        json!({ "host": "github.com" }),
        json!({ "protocol": 1, "host": "github.com" }),
    ] {
        let req = classify(&json!({
            "jsonrpc": "2.0", "id": 25, "method": "system.gitCredential", "params": params
        }))
        .unwrap();
        let parsed: Value =
            serde_json::from_str(&handle(req, &control, true, true, true).await.unwrap()).unwrap();
        assert_eq!(parsed["result"]["credential"], Value::Null);
        assert_eq!(*control.credential_pid.lock().unwrap(), None);
    }
}

#[tokio::test]
async fn git_credential_remote_rejects_with_uds_only_error() {
    let control = FakeControl::with_credential("x-access-token", "gho_secret");
    let req = classify(&json!({
        "jsonrpc": "2.0", "id": 24, "method": "system.gitCredential", "params": {}
    }))
    .unwrap();
    let parsed: Value =
        serde_json::from_str(&handle(req, &control, false, false, true).await.unwrap()).unwrap();
    assert_eq!(parsed["error"]["code"], -32001);
    assert_eq!(
        parsed["error"]["message"],
        "system.gitCredential is available over UDS only"
    );
    // The resolver must never run for a remote caller.
    assert_eq!(*control.credential_pid.lock().unwrap(), None);
}

#[tokio::test]
async fn exact_update_validates_and_never_falls_back_to_channel() {
    let control = FakeControl::new();
    for target in [
        json!(null),
        json!(42),
        json!(""),
        json!("v1.2.3"),
        json!("../1.2.3"),
        json!("https://host/1.2.3"),
        json!("1.2.3+build"),
        json!("01.2.3"),
        json!("1.2.3;id"),
        json!("1.2.3-01"),
        json!(format!("1.2.3-{}", "a".repeat(129))),
    ] {
        let req = classify(&json!({"jsonrpc":"2.0","id":71,"method":"system.requestUpdate","params":{"targetVersion":target}})).unwrap();
        let response: Value =
            serde_json::from_str(&handle(req, &control, false, false, true).await.unwrap())
                .unwrap();
        assert_eq!(response["error"]["code"], -32602, "{response}");
    }
    assert!(!control.update_called.load(Ordering::SeqCst));
    assert_eq!(*control.exact_target.lock().unwrap(), None);
    let req = classify(&json!({"jsonrpc":"2.0","id":72,"method":"system.requestUpdate","params":{"targetVersion":"1.2.3-beta.1"}})).unwrap();
    let response: Value =
        serde_json::from_str(&handle(req, &control, false, false, true).await.unwrap()).unwrap();
    assert_eq!(
        response,
        json!({"jsonrpc":"2.0","id":72,"result":{"ok":true,"targetVersion":"1.2.3-beta.1"}})
    );
    assert_eq!(
        *control.exact_target.lock().unwrap(),
        Some("1.2.3-beta.1".into())
    );
    assert!(!control.update_called.load(Ordering::SeqCst));

    let unsupported = FakeControl::with_update_error("old sitter");
    let req = classify(&json!({"jsonrpc":"2.0","id":73,"method":"system.requestUpdate","params":{"targetVersion":"1.2.3"}})).unwrap();
    let response: Value =
        serde_json::from_str(&handle(req, &unsupported, false, false, true).await.unwrap())
            .unwrap();
    assert_eq!(response["error"]["code"], -32603);
    assert!(!unsupported.update_called.load(Ordering::SeqCst));
}

#[test]
fn retired_import_method_is_not_a_system_control() {
    assert!(classify(&json!({
        "jsonrpc": "2.0", "id": 1, "method": "system.importLegacy"
    }))
    .is_none());
}
