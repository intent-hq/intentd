//! `/internal/tunnel` server-to-server binary WebSocket bridge (P3b).
//!
//! Server-only (`intentd-server`; never linked into desktop `intentd`).
//!
//! When a replica accepts a `/tunnel` upgrade with `INTENTD_SERVER_FORWARDING=1`,
//! it authenticates the client locally, then dials `/internal/tunnel` on the
//! tenant holder over `HopKind::ServerPeerMtls`, sends a [`TunnelOpenRequest`]
//! JSON handshake frame, awaits [`TunnelOpenResponse::Ok`], and proxies binary
//! tunnel mux frames verbatim. The holder re-verifies the caller against its
//! store, re-checks guest preview admission, and drives the exact same
//! `intent_transport::WsApiServer::run_forwarded_tunnel` loop as direct `/tunnel`.

use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use intent_core::{HostRole, WorkspaceId};
use intent_transport::http_head::ParsedUpgradeHead;
use intent_transport::tunnel::MAX_TUNNEL_MESSAGE_BYTES;
use intent_transport::{
    ForwardChannelClose, ForwardChannelDropGuard, ForwardTunnelHandle, PEER_PROTOCOL_VERSION,
};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::http::header::HeaderName;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message, Role, WebSocketConfig};
use tokio_tungstenite::{client_async_with_config, WebSocketStream};

use super::channel::AccessWatch;
use super::client::{PeerPoolConfig, PeerTarget};
use super::envelope::{
    ForwardEnvelope, ForwardKind, ForwardReply, TunnelOpenRequest, TunnelOpenResponse,
};
use super::server::{verify_forwarded_caller, ForwardTargetLookup};
use super::INTERNAL_TUNNEL_PATH;

const TUNNEL_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const TUNNEL_BRIDGE_QUEUE_CAPACITY: usize = 64;

/// Handle an authenticated `HopKind::ServerPeerMtls` `/internal/tunnel` upgrade
/// on the holder.
///
/// # Errors
/// Returns an I/O error if writing the HTTP upgrade response fails.
pub async fn handle_internal_tunnel_ws<S>(
    mut stream: S,
    head: ParsedUpgradeHead,
    peer_instance: String,
    lookup: std::sync::Arc<dyn ForwardTargetLookup>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let Some(ws_key) = head.ws_key.as_deref() else {
        let resp = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        stream.write_all(resp.as_bytes()).await?;
        stream.flush().await?;
        return Ok(());
    };

    let accept = derive_accept_key(ws_key.as_bytes());
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.flush().await?;

    let ws_cfg = WebSocketConfig::default()
        .max_message_size(Some(MAX_TUNNEL_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_TUNNEL_MESSAGE_BYTES));
    let mut ws = WebSocketStream::from_raw_socket(stream, Role::Server, Some(ws_cfg)).await;

    let Ok(Some(Ok(Message::Text(text)))) =
        tokio::time::timeout(TUNNEL_HANDSHAKE_TIMEOUT, ws.next()).await
    else {
        let _ = ws.close(None).await;
        return Ok(());
    };
    let open_req: TunnelOpenRequest = match serde_json::from_str(&text) {
        Ok(req) => req,
        Err(err) => {
            tracing::debug!(peer = %peer_instance, error = %err, "malformed TunnelOpenRequest");
            let _ = ws.close(None).await;
            return Ok(());
        }
    };

    // Pre-dispatch fenced holdership + caller/membership verification (one-hop-only).
    let probe_env = ForwardEnvelope {
        tenant_id: open_req.tenant_id.clone(),
        source_instance_id: open_req.source_instance_id.clone(),
        stream_id: 0,
        parent_conn_id: 0,
        kind: ForwardKind::Unary,
        caller: open_req.caller.clone(),
        client_id: None,
        device_name: None,
        hello: None,
        is_tcp: true,
        desktop: None,
        client_ip: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        rpc_id: None,
        method: String::new(),
        params: serde_json::Value::Null,
        deadline_ms: 0,
    };
    let verified = match verify_forwarded_caller(&probe_env, lookup.as_ref()).await {
        Ok(v) => v,
        Err(ForwardReply::AuthRevoked { reason }) => {
            send_tunnel_response(&mut ws, &TunnelOpenResponse::AuthRevoked { reason }).await;
            return Ok(());
        }
        Err(_) => {
            send_tunnel_response(&mut ws, &TunnelOpenResponse::NotHolder).await;
            return Ok(());
        }
    };

    // Enforce the holder's own head-execution / tunnel policy so a replica
    // cannot bypass a holder whose `/tunnel` is disabled.
    if !verified.api.host_isolation_policy().allow_head_execution {
        let reason = if verified.api.tenant_kind().is_cloud() {
            "/tunnel is not available for Intent cloud tenants".to_owned()
        } else {
            intent_core::TUNNEL_ORCHESTRATOR_REFUSAL_BODY
                .trim()
                .to_owned()
        };
        send_tunnel_response(&mut ws, &TunnelOpenResponse::AuthRevoked { reason }).await;
        return Ok(());
    }

    // Re-verify guest preview workspace binding on the holder.
    let guest_workspace = match &verified.caller {
        intent_transport::Caller::Wire {
            principal_id,
            host_role: HostRole::Guest,
        } => {
            let Some(ws_id) = open_req
                .guest_workspace_id
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(|s| WorkspaceId::from_string(s.to_owned()))
            else {
                send_tunnel_response(
                    &mut ws,
                    &TunnelOpenResponse::AuthRevoked {
                        reason: "guest tunnel requires workspaceId".to_owned(),
                    },
                )
                .await;
                return Ok(());
            };
            if verified
                .api
                .guest_preview_admit(principal_id.clone(), ws_id.clone())
                .await
                .is_err()
            {
                send_tunnel_response(
                    &mut ws,
                    &TunnelOpenResponse::AuthRevoked {
                        reason: "guest preview forbidden".to_owned(),
                    },
                )
                .await;
                return Ok(());
            }
            Some(ws_id)
        }
        _ => None,
    };

    // Subscribe to live revocation / membership / legacy token changes BEFORE
    // sending `Ok`, then re-check once to close the subscribe window.
    let mut access_watch = AccessWatch::new(
        &verified,
        &open_req.caller,
        verified.target.ws.token_store(),
        verified.target.ws.bus(),
    );
    if !access_watch
        .recheck_current(verified.target.fence.as_ref())
        .await
    {
        let resp = if verified
            .target
            .fence
            .as_ref()
            .is_some_and(intent_core::tenant_fence::TenantFence::is_fenced)
        {
            TunnelOpenResponse::NotHolder
        } else {
            TunnelOpenResponse::AuthRevoked {
                reason: "credential revoked before tunnel open".to_owned(),
            }
        };
        send_tunnel_response(&mut ws, &resp).await;
        return Ok(());
    }

    if !send_tunnel_response(&mut ws, &TunnelOpenResponse::Ok).await {
        return Ok(());
    }

    let fence = verified.target.fence.clone();
    let ws_api = verified.target.ws.clone();
    let caller = verified.caller.clone();
    let (policy_close_tx, policy_close_rx) = tokio::sync::oneshot::channel();
    let tunnel_fut = ws_api.run_forwarded_tunnel(ws, caller, guest_workspace, policy_close_rx);
    tokio::pin!(tunnel_fut);

    let revoked = tokio::select! {
        biased;
        () = &mut tunnel_fut => false,
        () = async {
            match &fence {
                Some(f) => f.fenced().await,
                None => std::future::pending::<()>().await,
            }
        } => {
            tracing::debug!(
                tenant = %open_req.tenant_id,
                peer = %peer_instance,
                "closing /internal/tunnel after holder fence"
            );
            false
        }
        () = access_watch.wait_revoked(fence.as_ref()) => {
            tracing::debug!(
                tenant = %open_req.tenant_id,
                peer = %peer_instance,
                "closing /internal/tunnel after live credential revocation"
            );
            !fence
                .as_ref()
                .is_some_and(intent_core::tenant_fence::TenantFence::is_fenced)
        }
    };

    if revoked {
        let _ = policy_close_tx.send("credential revoked");
        let _ = tokio::time::timeout(Duration::from_secs(2), &mut tunnel_fut).await;
    }

    Ok(())
}

async fn send_tunnel_response<S>(ws: &mut WebSocketStream<S>, resp: &TunnelOpenResponse) -> bool
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Ok(text) = serde_json::to_string(resp) else {
        return false;
    };
    if ws.send(Message::Text(text.into())).await.is_err() {
        return false;
    }
    if !matches!(resp, TunnelOpenResponse::Ok) {
        let _ = ws.close(None).await;
        return false;
    }
    true
}

/// Result of one replica-to-holder `/internal/tunnel` dial attempt.
pub(crate) enum DialTunnelResult {
    Opened(ForwardTunnelHandle),
    NotHolder,
    AuthRevoked,
    ConnectError(String),
}

/// Dial `/internal/tunnel` on `target` over `HopKind::ServerPeerMtls`, complete
/// the [`TunnelOpenRequest`] / [`TunnelOpenResponse`] handshake, and spawn the
/// bidirectional binary frame pump.
pub(crate) async fn dial_internal_tunnel(
    cfg: &PeerPoolConfig,
    target: &PeerTarget,
    req: TunnelOpenRequest,
    deadline: tokio::time::Instant,
) -> DialTunnelResult {
    let tcp =
        match tokio::time::timeout_at(deadline, TcpStream::connect(&target.internal_addr)).await {
            Ok(Ok(tcp)) => tcp,
            Ok(Err(err)) => return DialTunnelResult::ConnectError(format!("tcp connect: {err}")),
            Err(_) => return DialTunnelResult::ConnectError("tcp connect timeout".to_owned()),
        };
    let _ = tcp.set_nodelay(true);

    let host_only = cfg.server_name_override.clone().unwrap_or_else(|| {
        target
            .internal_addr
            .rsplit_once(':')
            .map_or_else(|| target.internal_addr.clone(), |(h, _)| h.to_owned())
            .trim_matches(['[', ']'])
            .to_owned()
    });
    let server_name = match ServerName::try_from(host_only) {
        Ok(sn) => sn,
        Err(err) => return DialTunnelResult::ConnectError(format!("invalid server name: {err}")),
    };
    let connector = TlsConnector::from(cfg.client_tls.clone());
    let tls = match tokio::time::timeout_at(deadline, connector.connect(server_name, tcp)).await {
        Ok(Ok(tls)) => tls,
        Ok(Err(err)) => return DialTunnelResult::ConnectError(format!("mtls handshake: {err}")),
        Err(_) => return DialTunnelResult::ConnectError("mtls handshake timeout".to_owned()),
    };

    let uri = format!("ws://{}{INTERNAL_TUNNEL_PATH}", target.internal_addr);
    let mut http_req = match uri.into_client_request() {
        Ok(r) => r,
        Err(err) => return DialTunnelResult::ConnectError(format!("invalid uri: {err}")),
    };
    let Ok(proto_val) = HeaderValue::from_str(&PEER_PROTOCOL_VERSION.to_string()) else {
        return DialTunnelResult::ConnectError("invalid proto header".to_owned());
    };
    let Ok(inst_val) = HeaderValue::from_str(&cfg.source_instance_id) else {
        return DialTunnelResult::ConnectError("invalid instance header".to_owned());
    };
    http_req
        .headers_mut()
        .insert(HeaderName::from_static("x-intent-peer-protocol"), proto_val);
    http_req
        .headers_mut()
        .insert(HeaderName::from_static("x-intent-peer-instance"), inst_val);

    let ws_cfg = WebSocketConfig::default()
        .max_message_size(Some(MAX_TUNNEL_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_TUNNEL_MESSAGE_BYTES));
    let (mut ws, _) = match tokio::time::timeout_at(
        deadline,
        client_async_with_config(http_req, tls, Some(ws_cfg)),
    )
    .await
    {
        Ok(Ok(pair)) => pair,
        Ok(Err(err)) => return DialTunnelResult::ConnectError(format!("ws upgrade: {err}")),
        Err(_) => return DialTunnelResult::ConnectError("ws upgrade timeout".to_owned()),
    };

    let Ok(req_text) = serde_json::to_string(&req) else {
        return DialTunnelResult::ConnectError("serialize TunnelOpenRequest".to_owned());
    };
    if tokio::time::timeout_at(deadline, ws.send(Message::Text(req_text.into())))
        .await
        .map_err(|_| ())
        .and_then(|r| r.map_err(|_| ()))
        .is_err()
    {
        return DialTunnelResult::ConnectError("send TunnelOpenRequest".to_owned());
    }

    let reply: TunnelOpenResponse = match tokio::time::timeout_at(deadline, ws.next()).await {
        Ok(Some(Ok(Message::Text(text)))) => match serde_json::from_str(&text) {
            Ok(r) => r,
            Err(err) => {
                return DialTunnelResult::ConnectError(format!("decode TunnelOpenResponse: {err}"));
            }
        },
        Ok(Some(Ok(_) | Err(_)) | None) => {
            return DialTunnelResult::ConnectError("upstream closed during handshake".to_owned());
        }
        Err(_) => return DialTunnelResult::ConnectError("handshake reply timeout".to_owned()),
    };

    match reply {
        TunnelOpenResponse::Ok => {}
        TunnelOpenResponse::NotHolder => return DialTunnelResult::NotHolder,
        TunnelOpenResponse::AuthRevoked { .. } => return DialTunnelResult::AuthRevoked,
    }

    let (to_holder_tx, mut to_holder_rx) = mpsc::channel::<Vec<u8>>(TUNNEL_BRIDGE_QUEUE_CAPACITY);
    let (from_holder_tx, from_holder_rx) = mpsc::channel::<Vec<u8>>(TUNNEL_BRIDGE_QUEUE_CAPACITY);
    let (closed_tx, closed_rx) = watch::channel(None);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        let (mut sink, mut stream) = ws.split();
        let reason = loop {
            tokio::select! {
                biased;
                _ = &mut stop_rx => {
                    let _ = sink.send(Message::Close(Some(CloseFrame {
                        code: CloseCode::Normal,
                        reason: "client closed".into(),
                    }))).await;
                    let _ = sink.close().await;
                    break ForwardChannelClose::Ended;
                }
                to_h = to_holder_rx.recv() => if let Some(bytes) = to_h {
                    if sink.send(Message::Binary(bytes.into())).await.is_err() {
                        break ForwardChannelClose::HolderChanged;
                    }
                } else {
                    let _ = sink.close().await;
                    break ForwardChannelClose::Ended;
                },
                from_h = stream.next() => match from_h {
                    Some(Ok(Message::Binary(bytes))) => {
                        if from_holder_tx.send(bytes.to_vec()).await.is_err() {
                            let _ = sink.close().await;
                            break ForwardChannelClose::Ended;
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        if sink.send(Message::Pong(p)).await.is_err() {
                            break ForwardChannelClose::HolderChanged;
                        }
                    }
                    Some(Ok(Message::Pong(_) | Message::Text(_) | Message::Frame(_))) => {}
                    Some(Ok(Message::Close(Some(cf)))) if cf.code == CloseCode::Policy => {
                        break ForwardChannelClose::AuthRevoked;
                    }
                    Some(Ok(Message::Close(_)) | Err(_)) | None => {
                        break ForwardChannelClose::HolderChanged;
                    }
                }
            }
        };
        closed_tx.send_replace(Some(reason));
    });

    let stop_cell = std::sync::Mutex::new(Some(stop_tx));
    let drop_guard = ForwardChannelDropGuard::new(move || {
        let pending = stop_cell
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(tx) = pending {
            let _ = tx.send(());
        }
    });

    DialTunnelResult::Opened(ForwardTunnelHandle {
        to_holder: to_holder_tx,
        from_holder: from_holder_rx,
        closed: closed_rx,
        drop_guard,
    })
}
