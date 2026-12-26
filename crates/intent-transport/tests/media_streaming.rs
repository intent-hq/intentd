//! End-to-end integration tests for native binary HTTP `Range` media streaming
//! (PROTOCOL §1.5, §2.8, §5.9; `mediaStream: 1`).

#![cfg(unix)]

use std::fmt::Write as _;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use futures_util::{SinkExt as _, StreamExt as _};
use intent_core::WorkspaceApi;
use intent_services::{EventBus, Services};
use intent_store::Store;
use intent_transport::{
    bind_uds, generate_certificate, serve_bound_uds_with_connections, AsyncTokenStore,
    PrimaryReverseRegistry, RpcLimiter, TokenStore, WsApiServer, WsOptions,
};
use serde_json::{json, Value};
use tokio::io::{
    AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufReader,
};
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::oneshot;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::Message;

struct MemTokenStore(Mutex<String>);

impl MemTokenStore {
    fn new(token: &str) -> Self {
        Self(Mutex::new(token.to_owned()))
    }
}

impl TokenStore for MemTokenStore {
    fn load_token(&self) -> Option<String> {
        Some(self.0.lock().unwrap().clone())
    }

    fn store_token(&self, token: &str) -> intent_core::Result<()> {
        token.clone_into(&mut self.0.lock().unwrap());
        Ok(())
    }
}

async fn setup_fixture() -> (
    tempfile::TempDir,
    Arc<Services>,
    EventBus,
    String,
    std::path::PathBuf,
) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("db.sqlite")).await.unwrap();
    let bus = EventBus::new(store.clone());
    let worktree = dir.path().join("wt");
    std::fs::create_dir_all(&worktree).unwrap();
    let services = Arc::new(
        Services::new_isolated(store)
            .with_event_bus(bus.clone())
            .with_workspaces_root(dir.path().join("workspaces"))
            .with_assets_root(dir.path().join("assets")),
    );
    let mut ws = intent_core::chief_workspace();
    ws.id = intent_core::WorkspaceId::new();
    "media-test".clone_into(&mut ws.title);
    ws.worktree_path = Some(worktree.to_string_lossy().into_owned());
    ws.repository_path = Some(worktree.to_string_lossy().into_owned());
    services.store().insert_workspace(&ws).await.unwrap();
    (dir, services, bus, ws.id.as_str().to_owned(), worktree)
}

async fn uds_rpc(sock: &std::path::Path, method: &str, params: Value) -> Value {
    let mut stream = UnixStream::connect(sock).await.unwrap();
    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params,
    });
    stream
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    stream.flush().await.unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    serde_json::from_str(&line).unwrap()
}

struct HttpResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

async fn send_http<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    keep_alive: bool,
) -> HttpResponse {
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: {conn}\r\n");
    for (k, v) in extra_headers {
        let _ = write!(req, "{k}: {v}\r\n");
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();

    let mut raw = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0, "EOF before response headers completed");
        raw.extend_from_slice(&tmp[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head_str = std::str::from_utf8(&raw[..header_end - 4]).unwrap();
    let mut lines = head_str.split("\r\n");
    let status_line = lines.next().unwrap();
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut headers = Vec::new();
    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let k = k.trim().to_owned();
            let v = v.trim().to_owned();
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.parse().ok();
            }
            headers.push((k, v));
        }
    }
    let mut body = raw[header_end..].to_vec();
    if method != "HEAD" {
        if let Some(expected) = content_length {
            while body.len() < expected {
                let n = stream.read(&mut tmp).await.unwrap();
                assert!(n > 0, "EOF before Content-Length bytes received");
                body.extend_from_slice(&tmp[..n]);
            }
            body.truncate(expected);
        } else if !keep_alive {
            let _ = stream.read_to_end(&mut body).await;
        }
    }
    HttpResponse {
        status,
        headers,
        body,
    }
}

fn insecure_tls_connector() -> TlsConnector {
    #[derive(Debug)]
    struct AcceptAny;

    impl rustls::client::danger::ServerCertVerifier for AcceptAny {
        fn verify_server_cert(
            &self,
            _end_entity: &rustls_pki_types::CertificateDer<'_>,
            _intermediates: &[rustls_pki_types::CertificateDer<'_>],
            _server_name: &rustls_pki_types::ServerName<'_>,
            _ocsp_response: &[u8],
            _now: rustls_pki_types::UnixTime,
        ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error>
        {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &rustls_pki_types::CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
        {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &rustls_pki_types::CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
        {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            intent_transport::ring_crypto_provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }

    let cfg = rustls::ClientConfig::builder_with_provider(
        intent_transport::ring_crypto_provider().into(),
    )
    .with_safe_default_protocol_versions()
    .unwrap()
    .dangerous()
    .with_custom_certificate_verifier(Arc::new(AcceptAny))
    .with_no_client_auth();
    TlsConnector::from(Arc::new(cfg))
}

#[tokio::test]
async fn uds_http_range_keepalive_security_and_assets() {
    let (dir, services, bus, ws_id, worktree) = setup_fixture().await;
    let payload: Vec<u8> = (0u8..=255).cycle().take(4096).collect();
    std::fs::write(worktree.join("clip.mp4"), &payload).unwrap();
    std::fs::write(
        worktree.join("vector.svg"),
        b"<svg xmlns='http://www.w3.org/2000/svg'/>",
    )
    .unwrap();
    std::fs::write(
        worktree.join("disguised.png"),
        b"  <svg><script>alert(1)</script></svg>",
    )
    .unwrap();

    let sock = dir.path().join("intentd.sock");
    let listener = bind_uds(&sock).unwrap();
    let (stop_tx, stop_rx) = oneshot::channel();
    let api: Arc<dyn WorkspaceApi> = services.clone();
    let server_task = tokio::spawn({
        let sock = sock.clone();
        async move {
            let _ = serve_bound_uds_with_connections(
                listener,
                api,
                bus,
                &sock,
                None,
                None,
                Arc::new(PrimaryReverseRegistry::new()),
                RpcLimiter::new(32),
                None,
                async {
                    let _ = stop_rx.await;
                },
            )
            .await;
        }
    });

    // 1. client.hello advertises capabilities.mediaStream = 1.
    let hello = uds_rpc(
        &sock,
        "client.hello",
        json!({ "clientId": "test-client", "clientType": "desktop" }),
    )
    .await;
    assert_eq!(
        hello["result"]["server"]["capabilities"]["mediaStream"],
        json!(1)
    );

    // 2. Mint ticket for clip.mp4.
    let minted = uds_rpc(
        &sock,
        "media.mintTicket",
        json!({
            "workspaceId": ws_id,
            "source": { "kind": "file", "path": "clip.mp4" }
        }),
    )
    .await;
    let res = &minted["result"];
    let path = res["path"].as_str().unwrap().to_owned();
    let etag = res["etag"].as_str().unwrap().to_owned();
    assert!(path.starts_with("/media/"));
    assert_eq!(res["mimeType"], json!("video/mp4"));
    assert_eq!(res["size"], json!(payload.len()));

    // 3. Full GET + security headers + Range + HEAD + 304 + If-Range mismatch + 416 over keep-alive UDS!
    let mut http = UnixStream::connect(&sock).await.unwrap();
    let full = send_http(&mut http, "GET", &path, &[], true).await;
    assert_eq!(full.status, 200);
    assert_eq!(full.body, payload);
    assert_eq!(full.header("content-type"), Some("video/mp4"));
    assert_eq!(full.header("accept-ranges"), Some("bytes"));
    assert_eq!(full.header("etag"), Some(etag.as_str()));
    assert_eq!(full.header("x-content-type-options"), Some("nosniff"));
    assert_eq!(
        full.header("content-security-policy"),
        Some("default-src 'none'; sandbox")
    );
    assert_eq!(full.header("referrer-policy"), Some("no-referrer"));
    assert_eq!(
        full.header("cross-origin-resource-policy"),
        Some("same-origin")
    );

    // Second request on the SAME keep-alive UDS socket: Range bytes=10-29.
    let partial = send_http(&mut http, "GET", &path, &[("Range", "bytes=10-29")], true).await;
    assert_eq!(partial.status, 206);
    assert_eq!(partial.body, payload[10..=29]);
    assert_eq!(partial.header("content-range"), Some("bytes 10-29/4096"));

    // Suffix range bytes=-16.
    let suffix = send_http(&mut http, "GET", &path, &[("Range", "bytes=-16")], true).await;
    assert_eq!(suffix.status, 206);
    assert_eq!(suffix.body, payload[4080..]);
    assert_eq!(suffix.header("content-range"), Some("bytes 4080-4095/4096"));

    // HEAD returns metadata without body.
    let head_resp = send_http(&mut http, "HEAD", &path, &[], true).await;
    assert_eq!(head_resp.status, 200);
    assert!(head_resp.body.is_empty());
    assert_eq!(head_resp.header("content-length"), Some("4096"));

    // If-None-Match -> 304.
    let not_mod = send_http(&mut http, "GET", &path, &[("If-None-Match", &etag)], true).await;
    assert_eq!(not_mod.status, 304);
    assert!(not_mod.body.is_empty());

    // If-Range mismatch -> full 200.
    let if_range_miss = send_http(
        &mut http,
        "GET",
        &path,
        &[("Range", "bytes=0-15"), ("If-Range", "\"stale\"")],
        true,
    )
    .await;
    assert_eq!(if_range_miss.status, 200);
    assert_eq!(if_range_miss.body, payload);

    // Unsatisfiable range -> 416.
    let bad_range = send_http(&mut http, "GET", &path, &[("Range", "bytes=99999-")], false).await;
    assert_eq!(bad_range.status, 416);
    assert_eq!(bad_range.header("content-range"), Some("bytes */4096"));

    // 4. Active content / SVG / path traversal rejected at mint time.
    let svg_err = uds_rpc(
        &sock,
        "media.mintTicket",
        json!({
            "workspaceId": ws_id,
            "source": { "kind": "file", "path": "vector.svg" }
        }),
    )
    .await;
    assert_eq!(svg_err["error"]["code"], json!(-32602));
    assert_eq!(
        svg_err["error"]["data"]["code"],
        json!("unsupported-media-type")
    );

    let disguised_err = uds_rpc(
        &sock,
        "media.mintTicket",
        json!({
            "workspaceId": ws_id,
            "source": { "kind": "file", "path": "disguised.png" }
        }),
    )
    .await;
    assert_eq!(disguised_err["error"]["code"], json!(-32602));
    assert_eq!(
        disguised_err["error"]["data"]["code"],
        json!("unsupported-media-type")
    );

    let traversal_err = uds_rpc(
        &sock,
        "media.mintTicket",
        json!({
            "workspaceId": ws_id,
            "source": { "kind": "file", "path": "../db.sqlite" }
        }),
    )
    .await;
    assert!(traversal_err["error"].is_object());

    // 5. Note asset streaming sets immutable Cache-Control.
    let png_bytes = b"\x89PNG\r\n\x1a\nfake-png-payload-1234567890";
    let saved = uds_rpc(
        &sock,
        "note.saveAsset",
        json!({
            "workspaceId": ws_id,
            "data": base64::engine::general_purpose::STANDARD.encode(png_bytes),
            "mimeType": "image/png",
            "originalName": "shot.png"
        }),
    )
    .await;
    let asset_url = saved["result"]["url"].as_str().unwrap().to_owned();
    let asset_ticket = uds_rpc(
        &sock,
        "media.mintTicket",
        json!({
            "workspaceId": ws_id,
            "source": { "kind": "asset", "assetId": asset_url }
        }),
    )
    .await;
    let asset_path = asset_ticket["result"]["path"].as_str().unwrap();
    let mut asset_http = UnixStream::connect(&sock).await.unwrap();
    let asset_resp = send_http(&mut asset_http, "GET", asset_path, &[], false).await;
    assert_eq!(asset_resp.status, 200);
    assert_eq!(asset_resp.body, png_bytes);
    assert_eq!(
        asset_resp.header("cache-control"),
        Some("private, max-age=31536000, immutable")
    );

    let _ = stop_tx.send(());
    let _ = server_task.await;
}

#[tokio::test]
async fn wss_media_streaming_binds_token_rotation_and_blocks_uds_tickets() {
    let (dir, services, bus, ws_id, worktree) = setup_fixture().await;
    let payload: Vec<u8> = (0u8..200).cycle().take(1024).collect();
    std::fs::write(worktree.join("demo.webm"), &payload).unwrap();

    let tls = generate_certificate(Vec::new()).unwrap();
    let initial_token = "a".repeat(64);
    let mem_tokens = Arc::new(MemTokenStore::new(&initial_token));
    let async_tokens = Arc::new(AsyncTokenStore::new(mem_tokens.clone()));

    let api: Arc<dyn WorkspaceApi> = services.clone();
    let ws_server = WsApiServer::new(
        api.clone(),
        bus.clone(),
        &tls,
        &async_tokens,
        WsOptions {
            bind_addresses: vec![IpAddr::from([127, 0, 0, 1])],
            base_port: 0,
            ..WsOptions::default()
        },
        None,
    )
    .unwrap();
    let port = ws_server.start().await.unwrap();

    // Also start UDS to test cross-transport isolation (UDS ticket rejected on WSS).
    let sock = dir.path().join("intentd.sock");
    let listener = bind_uds(&sock).unwrap();
    let (stop_tx, stop_rx) = oneshot::channel();
    let uds_task = tokio::spawn({
        let sock = sock.clone();
        async move {
            let _ = serve_bound_uds_with_connections(
                listener,
                api,
                bus,
                &sock,
                None,
                None,
                Arc::new(PrimaryReverseRegistry::new()),
                RpcLimiter::new(32),
                None,
                async {
                    let _ = stop_rx.await;
                },
            )
            .await;
        }
    });

    // Mint a UDS ticket and verify WSS rejects it with 401.
    let uds_minted = uds_rpc(
        &sock,
        "media.mintTicket",
        json!({
            "workspaceId": ws_id,
            "source": { "kind": "file", "path": "demo.webm" }
        }),
    )
    .await;
    let uds_path = uds_minted["result"]["path"].as_str().unwrap();

    let connector = insecure_tls_connector();
    let server_name = rustls_pki_types::ServerName::try_from("localhost").unwrap();
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut tls_stream = connector.connect(server_name.clone(), tcp).await.unwrap();
    let uds_on_wss = send_http(&mut tls_stream, "GET", uds_path, &[], false).await;
    assert_eq!(uds_on_wss.status, 401);

    // Connect over WSS with legacy bearer token and mint a WSS ticket.
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let tls_ws = connector.connect(server_name.clone(), tcp).await.unwrap();
    let mut ws_req = format!("wss://127.0.0.1:{port}/ws")
        .into_client_request()
        .unwrap();
    ws_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {initial_token}").parse().unwrap(),
    );
    let (mut ws_stream, _) = tokio_tungstenite::client_async(ws_req, tls_ws)
        .await
        .unwrap();
    let mint_msg = json!({
        "jsonrpc": "2.0",
        "id": 7,
        "method": "media.mintTicket",
        "params": {
            "workspaceId": ws_id,
            "source": { "kind": "file", "path": "demo.webm" }
        }
    });
    ws_stream
        .send(Message::Text(mint_msg.to_string().into()))
        .await
        .unwrap();
    let reply_text = loop {
        if let Message::Text(t) = ws_stream.next().await.unwrap().unwrap() {
            break t.to_string();
        }
    };
    let wss_minted: Value = serde_json::from_str(&reply_text).unwrap();
    let wss_path = wss_minted["result"]["path"].as_str().unwrap().to_owned();

    // Fetch range over HTTPS with the WSS ticket -> 206.
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut tls_http = connector.connect(server_name.clone(), tcp).await.unwrap();
    let resp = send_http(
        &mut tls_http,
        "GET",
        &wss_path,
        &[("Range", "bytes=0-127")],
        false,
    )
    .await;
    assert_eq!(resp.status, 206);
    assert_eq!(resp.body, payload[..128]);
    assert_eq!(resp.header("content-type"), Some("video/webm"));

    // Rotate legacy bearer token -> previously minted ticket immediately returns 401!
    async_tokens.store_token(&"b".repeat(64)).await.unwrap();
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut tls_after_rot = connector.connect(server_name.clone(), tcp).await.unwrap();
    let rotated = send_http(&mut tls_after_rot, "GET", &wss_path, &[], false).await;
    assert_eq!(rotated.status, 401);

    // Forged ticket -> 401.
    let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut tls_forged = connector.connect(server_name, tcp).await.unwrap();
    let forged = send_http(
        &mut tls_forged,
        "GET",
        "/media/not-a-valid.ticket",
        &[],
        false,
    )
    .await;
    assert_eq!(forged.status, 401);

    let _ = stop_tx.send(());
    let _ = uds_task.await;
    ws_server.stop().await;
}
