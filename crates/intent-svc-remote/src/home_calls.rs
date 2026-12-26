//! Files and git on the home, orchestrator side (monorepo
//! `docs/protocol/node-link.md`, "Files and git on the home",
//! nodeProtocol 19): send one routed wire method to the workspace's home
//! machine as a `homeCall` and hand back its reply, and push the home to
//! the hub before a hub operation needs its commits.

use std::time::Duration;

use intent_core::media::{
    has_active_content_signature, is_allowed_media_mime, media_mime_from_extension, MediaOpen,
    MediaStreamMeta, MediaStreamRange, MAX_MEDIA_STREAM_BYTES, UNSUPPORTED_MEDIA_TYPE_CODE,
};
use intent_core::node_link::{
    HomeCall, HomeCallError, HomeCallOutcome, HomePush, HomePushOutcome, LinkFrame, LinkId,
    HOMES_PROTOCOL, NODE_HOME_UNKNOWN,
};
use intent_core::{Error, Result, WorkspaceHome, WorkspaceId};
use intent_node_connections::{dial_media_http, NodeMediaError};
use intent_services::feature_api::Services;
use serde_json::{Map, Value};
use tokio::io::AsyncReadExt as _;
use tokio::sync::mpsc;

use crate::terminals::home_unavailable;
use crate::RemoteServicesExt as _;

/// How long a `homePush` may take before a hub operation gives up.
const PUSH_WAIT: Duration = Duration::from_secs(120);

/// The extra time a call's reply may take past its `timeoutMs` to arrive.
const REPLY_GRACE: Duration = Duration::from_secs(5);

/// `home-unavailable` for a call: `git.agentCommit`'s is not retryable,
/// as its commit may have landed.
fn call_unavailable(home: &WorkspaceHome, method: &str, detail: &str) -> Error {
    let error = home_unavailable(home, detail);
    if method != "git.agentCommit" {
        return error;
    }
    match error {
        Error::RemoteMachine(mut failure) => {
            if let Some(data) = failure.data.as_object_mut() {
                data.insert("retryable".into(), Value::Bool(false));
            }
            Error::RemoteMachine(failure)
        }
        other => other,
    }
}

/// The error of a call that could not reach `home`'s machine: `starting`
/// when its cloud sandbox is gone and the home is rebuilt
/// ([`crate::cloud::home::sandbox_gone`]).
async fn unreached(
    svc: &Services,
    workspace_id: &WorkspaceId,
    home: &WorkspaceHome,
    method: &str,
    error: &Error,
) -> Error {
    if crate::cloud::home::sandbox_gone(svc, workspace_id, home).await {
        return crate::terminals::home_starting(home);
    }
    call_unavailable(home, method, &error.to_string())
}

/// A use of the home's machine, held while a call runs ([`MachineLink::begin_use`]).
type Use = intent_node_connections::UseGuard;

/// The home's machine, connected and speaking nodeProtocol 19. With
/// `gated`, the call is a use of the machine: it waits out an idle pause
/// before it connects (a pause's own pushes are not gated).
///
/// [`MachineLink::begin_use`]: intent_node_connections::MachineLink::begin_use
async fn home_node(
    svc: &Services,
    workspace_id: &WorkspaceId,
    home: &WorkspaceHome,
    method: &str,
    gated: bool,
) -> Result<(crate::Node, Option<Use>)> {
    // Detached: the call never reached the home, so it may be retried.
    crate::terminals::ensure_attached(svc, home)?;
    let node_id = home
        .node_id
        .as_deref()
        .ok_or_else(|| call_unavailable(home, method, "it is not on a machine"))?;
    let feature = svc
        .remote_feature()
        .ok_or_else(|| call_unavailable(home, method, "no remote machine feature"))?;
    let node = match feature.node(svc, node_id).await {
        Ok(node) => node,
        Err(error) => return Err(unreached(svc, workspace_id, home, method, &error).await),
    };
    let gate = if gated {
        Some(node.begin_use().await)
    } else {
        None
    };
    if let Err(error) = node.connect().await {
        return Err(unreached(svc, workspace_id, home, method, &error).await);
    }
    if node.protocol() < HOMES_PROTOCOL {
        return Err(call_unavailable(
            home,
            method,
            "its machine needs an intentd update for workspace homes",
        ));
    }
    Ok((node, gate))
}

/// Whether a `HomeCallError` indicates the machine no longer holds the home
/// open (for example, after idle runner workspace cleanup purged it).
fn is_home_unknown(error: &HomeCallError) -> bool {
    error
        .data
        .as_ref()
        .and_then(|data| data.get("code"))
        .and_then(Value::as_str)
        == Some(NODE_HOME_UNKNOWN)
        || error.message.starts_with(NODE_HOME_UNKNOWN)
}

/// See [`intent_services::feature_api::feature_ports::RemoteLaunchPort::home_call`].
pub(crate) async fn home_call(
    svc: &Services,
    home: &WorkspaceHome,
    workspace_id: &WorkspaceId,
    method: &str,
    params: Map<String, Value>,
    timeout: Duration,
) -> Result<std::result::Result<Value, HomeCallError>> {
    let home = &crate::cloud::home::ready(svc, workspace_id, home.clone()).await?;
    let (node, _use) = home_node(svc, workspace_id, home, method, true).await?;
    let timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
    let send = |params: Map<String, Value>| {
        let frame = HomeCall {
            request_id: LinkId::new_v4(),
            workspace_id: workspace_id.clone(),
            home_id: home.home_id.clone(),
            method: method.to_owned(),
            params,
            timeout_ms,
        };
        let node = node.clone();
        async move {
            node.home_call(frame, timeout + REPLY_GRACE)
                .await
                .map_err(|error| match error {
                    // A request that cannot fit one frame never will: not a
                    // reachability problem, and not worth a retry.
                    Error::InvalidParams(message) if message.contains("node-link-frame-too-large") => {
                        Error::InvalidParams(format!(
                            "home-request-too-large: the request does not fit one frame to the home ({message})"
                        ))
                    }
                    error => call_unavailable(home, method, &error.to_string()),
                })
        }
    };
    let mut reply = send(params.clone()).await?;
    if reply.outcome == HomeCallOutcome::Err
        && reply.error.as_ref().is_some_and(is_home_unknown)
        && crate::homes::open_home_on_node(svc, &node, workspace_id, &home.home_id)
            .await
            .is_ok()
    {
        reply = send(params).await?;
    }
    Ok(match reply.outcome {
        HomeCallOutcome::Ok => Ok(reply.result.unwrap_or(Value::Null)),
        HomeCallOutcome::Err => Err(reply.error.unwrap_or_else(|| HomeCallError {
            code: -32603,
            message: "the home answered an error without detail".to_owned(),
            data: None,
        })),
    })
}

/// See [`intent_services::feature_api::feature_ports::RemoteLaunchPort::home_media_open`].
/// Tries binary `/node/media` first (zero base64), falling back to bounded
/// `homeCall("file.readChunk")` when talking to an older executor that returns `404`.
pub(crate) async fn home_media_open(
    svc: &Services,
    home: &WorkspaceHome,
    workspace_id: &WorkspaceId,
    rel_path: &str,
    git_root_rel: Option<&str>,
    range: Option<MediaStreamRange>,
    include_body: bool,
) -> Result<MediaOpen> {
    const FALLBACK_CHUNK: u64 = 512 * 1024;
    let fallback_mime = media_mime_from_extension(rel_path).ok_or_else(|| {
        Error::InvalidParams(format!(
            "{UNSUPPORTED_MEDIA_TYPE_CODE}: unsupported media type for {rel_path}"
        ))
    })?;
    let home = &crate::cloud::home::ready(svc, workspace_id, home.clone()).await?;
    let (node, use_guard) = home_node(svc, workspace_id, home, "file.readChunk", true).await?;

    if let Some(endpoint) = node.active_media_endpoint() {
        let method = if include_body { "GET" } else { "HEAD" };
        let range_header = range.map(|r| format!("bytes={}-{}", r.start, r.end_inclusive));
        let mut attempt = dial_media_http(
            &endpoint,
            method,
            home.home_id.as_str(),
            rel_path,
            git_root_rel,
            range_header.as_deref(),
            None,
        )
        .await;
        if matches!(attempt, Err(NodeMediaError::NotFound))
            && crate::homes::open_home_on_node(svc, &node, workspace_id, &home.home_id)
                .await
                .is_ok()
        {
            attempt = dial_media_http(
                &endpoint,
                method,
                home.home_id.as_str(),
                rel_path,
                git_root_rel,
                range_header.as_deref(),
                None,
            )
            .await;
        }
        match attempt {
            Ok(resp) => {
                if !is_allowed_media_mime(&resp.mime_type) {
                    return Err(Error::InvalidParams(format!(
                        "{UNSUPPORTED_MEDIA_TYPE_CODE}: unsupported media type {}",
                        resp.mime_type
                    )));
                }
                if resp.total_size > MAX_MEDIA_STREAM_BYTES {
                    return Err(Error::InvalidParams(format!(
                        "media file exceeds {MAX_MEDIA_STREAM_BYTES} byte streaming limit"
                    )));
                }
                let meta = MediaStreamMeta {
                    mime_type: resp.mime_type,
                    size: resp.total_size,
                    etag: if resp.etag.is_empty() {
                        format!("\"home-{}-{:x}\"", home.home_id.as_str(), resp.total_size)
                    } else {
                        resp.etag
                    },
                    immutable: false,
                    canonical_resource: rel_path.to_owned(),
                };
                let stream = resp.body.map(|mut body| {
                    let (tx, rx) = mpsc::channel(4);
                    let remaining_limit = resp.content_length;
                    let keep_use = use_guard;
                    // caller-binding: allow — streams bytes for an already-authorized media request
                    tokio::spawn(async move {
                        let _use = keep_use;
                        let mut sent = 0u64;
                        let mut buf = vec![0u8; 64 * 1024];
                        while sent < remaining_limit {
                            let want =
                                usize::try_from((remaining_limit - sent).min(buf.len() as u64))
                                    .unwrap_or(buf.len());
                            match body.read(&mut buf[..want]).await {
                                Ok(0) => break,
                                Ok(n) => {
                                    sent += n as u64;
                                    if tx.send(Ok(buf[..n].to_vec())).await.is_err() {
                                        return;
                                    }
                                }
                                Err(e) => {
                                    let _ = tx
                                        .send(Err(Error::Internal(format!(
                                            "node media stream read failed: {e}"
                                        ))))
                                        .await;
                                    return;
                                }
                            }
                        }
                    });
                    rx
                });
                return Ok(MediaOpen::Stream { meta, stream });
            }
            Err(NodeMediaError::UnsupportedMediaType) => {
                return Err(Error::InvalidParams(format!(
                    "{UNSUPPORTED_MEDIA_TYPE_CODE}: unsupported media type for {rel_path}"
                )));
            }
            Err(NodeMediaError::PayloadTooLarge) => {
                return Err(Error::InvalidParams(format!(
                    "media file exceeds {MAX_MEDIA_STREAM_BYTES} byte streaming limit"
                )));
            }
            Err(NodeMediaError::RangeNotSatisfiable { .. }) => {
                return Err(Error::InvalidParams("range not satisfiable".to_owned()));
            }
            // Older executor without `/node/media`, or transient HTTP mismatch:
            // fall through to `homeCall("file.readChunk")` compatibility path.
            Err(NodeMediaError::NotFound | NodeMediaError::Transport(_)) => {}
        }
    }

    // Compatibility fallback: bounded `homeCall("file.readChunk")` streaming
    // (decodes base64 on head so the client still receives raw binary HTTP).
    let probe_len = 64u64;
    let mut probe_params = Map::new();
    probe_params.insert("path".into(), Value::String(rel_path.to_owned()));
    probe_params.insert("offset".into(), Value::from(0u64));
    probe_params.insert("length".into(), Value::from(probe_len));
    if let Some(root) = git_root_rel {
        probe_params.insert("gitRootPath".into(), Value::String(root.to_owned()));
    }
    let probe_val = match home_call(
        svc,
        home,
        workspace_id,
        "file.readChunk",
        probe_params,
        Duration::from_secs(30),
    )
    .await?
    {
        Ok(val) => val,
        Err(err) => return Err(Error::Internal(err.message)),
    };
    let total_size = probe_val
        .get("size")
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::Internal("invalid file.readChunk size".to_owned()))?;
    if total_size > MAX_MEDIA_STREAM_BYTES {
        return Err(Error::InvalidParams(format!(
            "media file exceeds {MAX_MEDIA_STREAM_BYTES} byte streaming limit"
        )));
    }
    if let Some(prefix_b64) = probe_val.get("content").and_then(Value::as_str) {
        use base64::Engine as _;
        if let Ok(prefix) = base64::engine::general_purpose::STANDARD.decode(prefix_b64) {
            if has_active_content_signature(&prefix) {
                return Err(Error::InvalidParams(format!(
                    "{UNSUPPORTED_MEDIA_TYPE_CODE}: active content signature rejected"
                )));
            }
        }
    }
    let meta = MediaStreamMeta {
        mime_type: fallback_mime.to_owned(),
        size: total_size,
        etag: format!("\"home-{}-{total_size:x}\"", home.home_id.as_str()),
        immutable: false,
        canonical_resource: rel_path.to_owned(),
    };
    if !include_body || total_size == 0 {
        return Ok(MediaOpen::Stream { meta, stream: None });
    }
    let (start, end_inclusive) = match range {
        Some(r) => (r.start, r.end_inclusive.min(total_size - 1)),
        None => (0, total_size - 1),
    };
    if start > end_inclusive {
        return Ok(MediaOpen::Stream { meta, stream: None });
    }
    let (tx, rx) = mpsc::channel(4);
    let svc_clone = svc.clone();
    let home_clone = home.clone();
    let ws_clone = workspace_id.clone();
    let path_owned = rel_path.to_owned();
    let root_owned = git_root_rel.map(str::to_owned);
    // caller-binding: allow — streams bounded chunks for an already-authorized media request
    tokio::spawn(async move {
        use base64::Engine as _;
        let mut offset = start;
        while offset <= end_inclusive {
            if tx.is_closed() {
                return;
            }
            let len = (end_inclusive - offset + 1).min(FALLBACK_CHUNK);
            let mut params = Map::new();
            params.insert("path".into(), Value::String(path_owned.clone()));
            params.insert("offset".into(), Value::from(offset));
            params.insert("length".into(), Value::from(len));
            if let Some(root) = &root_owned {
                params.insert("gitRootPath".into(), Value::String(root.clone()));
            }
            let chunk_res = home_call(
                &svc_clone,
                &home_clone,
                &ws_clone,
                "file.readChunk",
                params,
                Duration::from_secs(30),
            )
            .await;
            let val = match chunk_res {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => {
                    let _ = tx.send(Err(Error::Internal(e.message))).await;
                    return;
                }
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    return;
                }
            };
            let b64 = val.get("content").and_then(Value::as_str).unwrap_or("");
            let bytes = match base64::engine::general_purpose::STANDARD.decode(b64) {
                Ok(b) => b,
                Err(e) => {
                    let _ = tx
                        .send(Err(Error::Internal(format!(
                            "invalid base64 from home file.readChunk: {e}"
                        ))))
                        .await;
                    return;
                }
            };
            if bytes.is_empty() {
                return;
            }
            offset += bytes.len() as u64;
            if tx.send(Ok(bytes)).await.is_err() {
                return;
            }
        }
    });
    Ok(MediaOpen::Stream {
        meta,
        stream: Some(rx),
    })
}

/// See [`intent_services::feature_api::feature_ports::RemoteLaunchPort::push_home`].
/// A failure counts toward the home's `backupWarning`.
pub(crate) async fn push_home(
    svc: &Services,
    home: &WorkspaceHome,
    workspace_id: &WorkspaceId,
) -> Result<()> {
    // A cloud home no sandbox holds has no work beyond the hub's refs:
    // nothing to push, and no reason to start one.
    if home.cloud_machine_id.is_some() && home.node_id.is_none() {
        return Ok(());
    }
    let pushed = push_once(svc, home, workspace_id).await;
    match &pushed {
        Ok(()) => crate::home_state::backup_succeeded(svc, workspace_id, home).await,
        Err(_) => crate::home_state::backup_failed(svc, workspace_id, home).await,
    }
    pushed
}

/// Ask the home for one synchronous push.
async fn push_once(svc: &Services, home: &WorkspaceHome, workspace_id: &WorkspaceId) -> Result<()> {
    // A moving home still pushes from where it is, without waiting for
    // the move's new home.
    let home = &if home.state == intent_core::HomeState::Moving {
        home.clone()
    } else {
        crate::cloud::home::ready(svc, workspace_id, home.clone()).await?
    };
    let (node, _) = home_node(svc, workspace_id, home, "homePush", false).await?;
    let request_id = LinkId::new_v4();
    let frame = LinkFrame::HomePush(HomePush {
        request_id,
        workspace_id: workspace_id.clone(),
        home_id: home.home_id.clone(),
    });
    let reply = node
        .home_request(request_id, frame, PUSH_WAIT)
        .await
        .map_err(|error| home_unavailable(home, &error.to_string()))?;
    let crate::homes::HomeReply::Push(reply) = reply else {
        return Err(Error::Internal(
            "the machine answered a homePush with another reply".into(),
        ));
    };
    match reply.outcome {
        HomePushOutcome::Pushed => Ok(()),
        HomePushOutcome::Failed => Err(home_unavailable(
            home,
            &format!(
                "the home could not push its commits: {}",
                reply.error.unwrap_or_default()
            ),
        )),
    }
}

#[cfg(test)]
mod forward_deadline_tests {
    /// A replica forwarding a home-routed call budgets the reply grace; raise
    /// `intent_transport::forward_deadline::HOME_REPLY_GRACE` with this wait.
    #[test]
    fn forward_deadline_covers_reply_grace() {
        assert!(
            super::REPLY_GRACE <= intent_transport::forward_deadline::HOME_REPLY_GRACE,
            "raise forward_deadline::HOME_REPLY_GRACE to at least {:?}",
            super::REPLY_GRACE
        );
    }
}

#[cfg(test)]
mod forward_push_deadline_tests {
    /// A forwarded `git.push` on a workspace with a home budgets the home's
    /// push first.
    #[test]
    fn forward_deadline_covers_push_wait() {
        assert!(super::PUSH_WAIT <= intent_transport::forward_deadline::HOME_PUSH_WAIT);
    }
}
