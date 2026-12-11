//! Guest service preview (`guestServicePreview: 1`) over the real WSS wire:
//! a workspace guest reaches, through `/tunnel?workspaceId=<id>`, only the
//! ports a running service script of that workspace serves (`servedPorts`),
//! each `OPEN` checked fresh, and loses an established stream when the port
//! stops being served. Linux only (declared under `cfg(target_os = "linux")`):
//! the test reads a detached server's survival through `/proc`-backed tools.
use super::*;
use intent_core::WorkspaceRole;
use intent_transport::tunnel::{Frame, NOT_SHARED};
use serde_json::json;

/// The preview server. Run with `<port> <pidfile>`: the parent starts a
/// detached (new session) echo server on `127.0.0.1:<port>` that writes its
/// pid to `<pidfile>`, then idles. Stopping the script kills the parent's
/// process group only, so the detached server outlives it and leaves the
/// service's process tree: a stream that closes then was revoked, not ended
/// by its server.
const SERVER_JS: &str = r"
const [port, pidfile] = process.argv.slice(2);
if (process.env.PREVIEW_CHILD) {
  require('net')
    .createServer((s) => s.pipe(s))
    .listen(Number(port), '127.0.0.1', () => require('fs').writeFileSync(pidfile, String(process.pid)));
} else {
  require('child_process').spawn(process.execPath, [__filename, port, pidfile], {
    detached: true,
    stdio: 'ignore',
    env: { ...process.env, PREVIEW_CHILD: '1' },
  });
  setInterval(() => {}, 1000);
}
";

async fn owner(srv: &Server, method: &str, params: Value) -> Value {
    let reply = wss_call(
        srv.port,
        srv.cfg.clone(),
        &json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}).to_string(),
    )
    .await;
    assert!(reply.get("error").is_none(), "{method}: {reply}");
    reply
}

async fn tunnel_frame(ws: &mut common::TlsWs) -> Frame {
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        async {
            loop {
                match ws.next().await {
                    Some(Ok(Message::Binary(bytes))) => return Frame::decode(&bytes).unwrap(),
                    Some(Ok(Message::Ping(bytes))) => ws.send(Message::Pong(bytes)).await.unwrap(),
                    other => panic!("expected tunnel frame: {other:?}"),
                }
            }
        },
    )
    .await
    .expect("tunnel frame")
}

async fn send_tunnel(ws: &mut common::TlsWs, frame: Frame) {
    ws.send(Message::Binary(frame.encode().into()))
        .await
        .unwrap();
}

pub(super) fn free_port() -> u16 {
    std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Kills the detached preview server (pid read from its pidfile) on drop,
/// including when an assertion fails first.
struct DetachedServer(std::path::PathBuf);

impl DetachedServer {
    fn pid(&self) -> Option<i32> {
        std::fs::read_to_string(&self.0).ok()?.trim().parse().ok()
    }
}

impl Drop for DetachedServer {
    fn drop(&mut self) {
        if let Some(pid) = self.pid() {
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(pid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
    }
}

/// Poll `script.status` until `servedPorts` equals `want` (`None`: absent).
pub(super) async fn await_served_ports(
    srv: &Server,
    ws: &WorkspaceId,
    id: &str,
    want: Option<Vec<u16>>,
) {
    let want = want.map(|ports| json!(ports));
    let mut last = Value::Null;
    let deadline =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(30));
    while tokio::time::Instant::now() < deadline {
        let status = owner(
            srv,
            "script.status",
            json!({"workspaceId":ws,"scriptId":id}),
        )
        .await;
        let runtime = status["result"]["runtime"].clone();
        let runtime = if runtime.is_null() {
            status["result"].clone()
        } else {
            runtime
        };
        if runtime.get("servedPorts").cloned() == want {
            return;
        }
        last = status;
        tokio::time::sleep(Duration::from_millis(100)).await; // timing-guard: polling an RPC with no push for this field
    }
    panic!("servedPorts never became {want:?}: {last}");
}

#[intent_test_macros::daemon_test]
async fn guest_service_preview_tunnel_reaches_only_served_ports() {
    let Some(node) = intent_providers::resolve_on_path("node") else {
        eprintln!("skipping: node is not on PATH");
        return;
    };
    let srv = start(WsOptions::default()).await;
    let guest_token = "e1".repeat(32);
    let mut guest = Guest::connect(&srv, &guest_token).await;
    let outsider_token = "e2".repeat(32);
    let _outsider = Guest::connect(&srv, &outsider_token).await;
    let created = owner(&srv, "workspace.create", json!({"title":"Guest preview"})).await;
    let ws = WorkspaceId::from(created["result"]["workspace"]["id"].as_str().unwrap());
    srv.store
        .add_workspace_member(&ws, &guest.principal.id, WorkspaceRole::Collaborator)
        .await
        .unwrap();

    // Support discovery: `client.hello` and `system.capabilities`.
    let hello = guest
        .call("client.hello", json!({"name":"Guest preview"}))
        .await;
    assert_eq!(
        hello["result"]["server"]["capabilities"]["guestServicePreview"], 1,
        "{hello}"
    );
    let caps = owner(&srv, "system.capabilities", json!({})).await;
    assert_eq!(caps["result"]["guestServicePreview"], 1, "{caps}");

    // Upgrade: a guest without `workspaceId`, and a non-member with it, stay 403.
    let tunnel_target = format!("/tunnel?workspaceId={ws}");
    for (target, token) in [
        ("/tunnel", &guest_token),
        (tunnel_target.as_str(), &outsider_token),
    ] {
        assert_eq!(
            status_code(
                &https_request(
                    srv.port,
                    srv.cfg.clone(),
                    &upgrade_req(target, None, Some(token))
                )
                .await
            ),
            403,
            "{target}"
        );
    }

    // A running service serves `port`.
    let dir = test_tempdir("guest-preview-");
    let script_path = dir.path().join("server.js");
    std::fs::write(&script_path, SERVER_JS).unwrap();
    let pidfile = dir.path().join("server.pid");
    let detached = DetachedServer(pidfile.clone());
    let port = free_port();
    let command = format!(
        "'{}' '{}' {port} '{}'",
        node.display(),
        script_path.display(),
        pidfile.display()
    );
    let script = owner(
        &srv,
        "script.create",
        json!({"workspaceId":ws,"name":"preview","command":command,"mode":"service"}),
    )
    .await;
    let script_id = script["result"]["id"].as_str().unwrap().to_string();
    owner(
        &srv,
        "script.start",
        json!({"workspaceId":ws,"scriptId":script_id}),
    )
    .await;
    await_served_ports(&srv, &ws, &script_id, Some(vec![port])).await;

    // An unrelated process (outside the service's tree) serves `other`.
    let other = free_port();
    let mut unrelated = intentd_test_support::GuardedChild::spawn(
        std::process::Command::new(&node)
            .arg(&script_path)
            .arg(other.to_string())
            .arg(dir.path().join("unrelated.pid"))
            .env("PREVIEW_CHILD", "1"),
    )
    .unwrap();
    let listening =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(15));
    while !dir.path().join("unrelated.pid").exists() {
        assert!(
            tokio::time::Instant::now() < listening,
            "unrelated server never listened"
        );
        tokio::time::sleep(Duration::from_millis(50)).await; // timing-guard: waiting for a child process's pidfile
    }

    let url = format!(
        "wss://localhost:{}/tunnel?token={guest_token}&workspaceId={ws}",
        srv.port
    );
    let mut tunnel = common::wss_connect_with_retry(srv.port, srv.cfg.clone(), &url).await;

    // The served port opens and relays.
    send_tunnel(&mut tunnel, Frame::Open { stream_id: 1, port }).await;
    assert_eq!(
        tunnel_frame(&mut tunnel).await,
        Frame::OpenOk { stream_id: 1 }
    );
    send_tunnel(
        &mut tunnel,
        Frame::Data {
            stream_id: 1,
            payload: b"ping".to_vec(),
        },
    )
    .await;
    assert_eq!(
        tunnel_frame(&mut tunnel).await,
        Frame::Data {
            stream_id: 1,
            payload: b"ping".to_vec()
        }
    );

    // A service whose process runs with the dev daemon bridge on (it would
    // proxy to the daemon socket with full authority) is never shared, though
    // its own process tree owns the listener.
    let bridge_port = free_port();
    let bridge_pid = dir.path().join("bridge.pid");
    let bridge_command = format!(
        "'{}' '{}' {bridge_port} '{}'",
        node.display(),
        script_path.display(),
        bridge_pid.display()
    );
    let bridge = owner(
        &srv,
        "script.create",
        json!({
            "workspaceId": ws,
            "name": "bridged preview",
            "command": bridge_command,
            "mode": "service",
            "env": {"PREVIEW_CHILD": "1", "INTENT_DEV_DAEMON_BRIDGE": "1"},
        }),
    )
    .await;
    let bridge_id = bridge["result"]["id"].as_str().unwrap().to_string();
    owner(
        &srv,
        "script.start",
        json!({"workspaceId":ws,"scriptId":bridge_id}),
    )
    .await;
    let listening =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(15));
    while !bridge_pid.exists() {
        assert!(
            tokio::time::Instant::now() < listening,
            "bridged server never listened"
        );
        tokio::time::sleep(Duration::from_millis(50)).await; // timing-guard: waiting for a child process's pidfile
    }
    send_tunnel(
        &mut tunnel,
        Frame::Open {
            stream_id: 5,
            port: bridge_port,
        },
    )
    .await;
    assert_eq!(
        tunnel_frame(&mut tunnel).await,
        Frame::OpenErr {
            stream_id: 5,
            message: NOT_SHARED.to_string()
        }
    );
    owner(
        &srv,
        "script.stop",
        json!({"workspaceId":ws,"scriptId":bridge_id}),
    )
    .await;

    // Another process's port is refused, and the connection stays open.
    send_tunnel(
        &mut tunnel,
        Frame::Open {
            stream_id: 2,
            port: other,
        },
    )
    .await;
    assert_eq!(
        tunnel_frame(&mut tunnel).await,
        Frame::OpenErr {
            stream_id: 2,
            message: NOT_SHARED.to_string()
        }
    );
    // So is the daemon's own listener.
    send_tunnel(
        &mut tunnel,
        Frame::Open {
            stream_id: 3,
            port: srv.port,
        },
    )
    .await;
    assert_eq!(
        tunnel_frame(&mut tunnel).await,
        Frame::OpenErr {
            stream_id: 3,
            message: NOT_SHARED.to_string()
        }
    );

    // Stopping the service revokes the established stream, although its
    // detached server is still alive and still holds the connection.
    owner(
        &srv,
        "script.stop",
        json!({"workspaceId":ws,"scriptId":script_id}),
    )
    .await;
    assert_eq!(
        tunnel_frame(&mut tunnel).await,
        Frame::Close { stream_id: 1 }
    );
    let pid = detached.pid().expect("detached server pid");
    assert!(
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok(),
        "the server must outlive the stop, so the CLOSE came from revocation"
    );
    await_served_ports(&srv, &ws, &script_id, None).await;
    send_tunnel(&mut tunnel, Frame::Open { stream_id: 4, port }).await;
    assert_eq!(
        tunnel_frame(&mut tunnel).await,
        Frame::OpenErr {
            stream_id: 4,
            message: NOT_SHARED.to_string()
        }
    );

    unrelated.kill_tree().unwrap();
    drop(detached);
    drop(guest);
    srv.ws.stop().await;
}
