//! Minimal loopback HTTPS smart-HTTP git server (`git http-backend` over
//! rustls) for orchestrator E2E tests that clone repositories and submodules
//! under the real SSRF egress guard (`INTENTD_EGRESS_ALLOWLIST=127.0.0.1`).

use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use intentd_test_support::GuardedChild;
use rustls_pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

use super::{git, wait};

pub(super) struct LocalHttpsGitServer {
    root: PathBuf,
    ca_path: PathBuf,
    port: u16,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for LocalHttpsGitServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl LocalHttpsGitServer {
    pub(super) async fn start(scratch: &Path) -> Self {
        let root = scratch.join("https-git-root");
        std::fs::create_dir_all(&root).unwrap();

        let (ca_path, tls_cfg) = generate_ca_and_server_tls(&root);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let serve_root = root.clone();

        let task = tokio::spawn(async move {
            let acceptor = TlsAcceptor::from(tls_cfg);
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                let serve_root = serve_root.clone();
                tokio::spawn(async move {
                    let Ok(mut stream) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let _ = tokio::time::timeout(
                        intentd_test_support::test_timeout(Duration::from_secs(30)),
                        handle_http_request(&mut stream, &serve_root),
                    )
                    .await;
                });
            }
        });

        Self {
            root,
            ca_path,
            port,
            task,
        }
    }

    pub(super) fn ca_path_str(&self) -> String {
        self.ca_path.to_string_lossy().into_owned()
    }

    /// Clone `src_repo` into a bare repository under the server root and return
    /// its `https://127.0.0.1:<port>/<rel_name>` URL.
    #[track_caller]
    pub(super) fn publish_bare(&self, src_repo: &Path, rel_name: &str) -> String {
        let bare = self.root.join(rel_name);
        if let Some(parent) = bare.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        git(
            &self.root,
            &[
                "clone",
                "--quiet",
                "--bare",
                src_repo.to_str().unwrap(),
                bare.to_str().unwrap(),
            ],
        );
        git(&bare, &["config", "http.uploadpack", "true"]);
        format!("https://127.0.0.1:{}/{rel_name}", self.port)
    }

    /// Run `git` in `dir` trusting this server's ephemeral CA certificate.
    #[track_caller]
    pub(super) fn git_with_ca(&self, dir: &Path, args: &[&str]) {
        let mut cmd = Command::new("git");
        cmd.current_dir(dir)
            .env("GIT_SSL_CAINFO", &self.ca_path)
            .args([
                "-c",
                "user.name=Test User",
                "-c",
                "user.email=test@example.com",
            ])
            .args(args)
            .stdin(Stdio::null());
        let out = cmd.output().expect("run git");
        assert!(
            out.status.success(),
            "git {:?} failed: stdout={} stderr={}",
            args,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
    }
}

async fn read_chunked_body<S: tokio::io::AsyncRead + Unpin>(
    stream: &mut S,
) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let mut line = Vec::new();
        let mut b = [0u8; 1];
        while !line.ends_with(b"\r\n") {
            if stream.read(&mut b).await? == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "eof in chunk size",
                ));
            }
            line.push(b[0]);
        }
        let size_str = std::str::from_utf8(&line[..line.len() - 2])
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "chunk utf8"))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let size = usize::from_str_radix(size_str, 16)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "chunk hex"))?;
        if size == 0 {
            let mut crlf = [0u8; 2];
            let _ = stream.read_exact(&mut crlf).await;
            break;
        }
        let start = out.len();
        out.resize(start + size, 0);
        stream.read_exact(&mut out[start..]).await?;
        let mut crlf = [0u8; 2];
        stream.read_exact(&mut crlf).await?;
    }
    Ok(out)
}

async fn handle_http_request(
    stream: &mut tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    root: &Path,
) {
    let mut header = Vec::new();
    let mut byte = [0u8; 1];
    while !header.ends_with(b"\r\n\r\n") {
        let Ok(n) = stream.read(&mut byte).await else {
            return;
        };
        if n == 0 {
            return;
        }
        header.push(byte[0]);
        if header.len() > 16_384 {
            return;
        }
    }
    let Ok(head_str) = String::from_utf8(header) else {
        return;
    };
    let Some(req_line) = head_str.lines().next() else {
        return;
    };
    let mut words = req_line.split_whitespace();
    let (Some(method), Some(target)) = (words.next(), words.next()) else {
        return;
    };
    let method = method.to_owned();
    let target = target.to_owned();

    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    let mut content_type = String::new();
    let mut git_protocol = None::<String>;
    for line in head_str.lines().skip(1) {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let v = v.trim();
        if k.eq_ignore_ascii_case("content-length") {
            content_length = v.parse().ok();
        } else if k.eq_ignore_ascii_case("transfer-encoding")
            && v.to_ascii_lowercase().contains("chunked")
        {
            chunked = true;
        } else if k.eq_ignore_ascii_case("content-type") {
            v.clone_into(&mut content_type);
        } else if k.eq_ignore_ascii_case("git-protocol") {
            git_protocol = Some(v.to_owned());
        }
    }

    let body = if chunked {
        let Ok(b) = read_chunked_body(stream).await else {
            return;
        };
        b
    } else if let Some(len) = content_length {
        let mut b = vec![0u8; len];
        if stream.read_exact(&mut b).await.is_err() {
            return;
        }
        b
    } else {
        Vec::new()
    };

    let root = root.to_path_buf();
    let Ok(response) = tokio::task::spawn_blocking(move || {
        run_git_http_backend(
            &root,
            &method,
            &target,
            &content_type,
            git_protocol.as_deref(),
            &body,
        )
    })
    .await
    else {
        return;
    };
    let _ = stream.write_all(&response).await;
    let _ = stream.shutdown().await;
}

fn run_git_http_backend(
    root: &Path,
    method: &str,
    target: &str,
    content_type: &str,
    git_protocol: Option<&str>,
    body: &[u8],
) -> Vec<u8> {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut command = Command::new("git");
    command
        .arg("http-backend")
        .env("GIT_PROJECT_ROOT", root)
        .env("GIT_HTTP_EXPORT_ALL", "1")
        .env("REMOTE_USER", "orchestrator-fixture")
        .env("REQUEST_METHOD", method)
        .env("PATH_INFO", path)
        .env("QUERY_STRING", query)
        .env(
            "CONTENT_TYPE",
            if content_type.is_empty() {
                if path.ends_with("git-receive-pack") {
                    "application/x-git-receive-pack-request"
                } else {
                    "application/x-git-upload-pack-request"
                }
            } else {
                content_type
            },
        )
        .env("CONTENT_LENGTH", body.len().to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    if let Some(proto) = git_protocol {
        command.env("HTTP_GIT_PROTOCOL", proto);
    }
    let mut child = GuardedChild::spawn(&mut command).expect("spawn git http-backend");
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(body);
    }
    let mut output = Vec::new();
    if let Some(mut stdout) = child.stdout.take() {
        let _ = stdout.read_to_end(&mut output);
    }
    let _ = child.wait_with_timeout(wait());
    let Some(split) = output.windows(4).position(|s| s == b"\r\n\r\n") else {
        return b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_vec();
    };
    let head = String::from_utf8_lossy(&output[..split]);
    let mut status_line = "HTTP/1.1 200 OK".to_owned();
    let mut filtered_headers = Vec::new();
    for line in head.lines() {
        if let Some(rest) = line.strip_prefix("Status:") {
            status_line = format!("HTTP/1.1 {}", rest.trim());
        } else if !line.trim().is_empty() {
            filtered_headers.push(line.trim_end());
        }
    }
    let resp_body = &output[split + 4..];
    let mut response = format!(
        "{status_line}\r\n{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        filtered_headers.join("\r\n"),
        resp_body.len()
    )
    .into_bytes();
    response.extend_from_slice(resp_body);
    response
}

#[track_caller]
fn run_openssl(mut cmd: Command) {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = GuardedChild::spawn(&mut cmd).expect("spawn openssl");
    let status = child
        .wait_with_timeout(wait())
        .expect("wait openssl")
        .expect("openssl timed out");
    assert!(status.success(), "openssl failed: {status}");
}

fn generate_ca_and_server_tls(root: &Path) -> (PathBuf, Arc<rustls::ServerConfig>) {
    let ca_key = root.join("ca-key.pem");
    let ca_pem = root.join("ca.pem");
    let srv_key = root.join("srv-key.pem");
    let srv_csr = root.join("srv.csr");
    let srv_ext = root.join("srv.ext");
    let srv_pem = root.join("srv.pem");
    let srv_cert_der = root.join("srv-cert.der");
    let srv_key_der = root.join("srv-key.der");

    let mut req = Command::new("openssl");
    req.args([
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=orchestrator-fixture-ca",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout",
    ])
    .arg(&ca_key)
    .arg("-out")
    .arg(&ca_pem);
    run_openssl(req);

    let mut leaf = Command::new("openssl");
    leaf.args([
        "req",
        "-new",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        "/CN=127.0.0.1",
        "-keyout",
    ])
    .arg(&srv_key)
    .arg("-out")
    .arg(&srv_csr);
    run_openssl(leaf);

    std::fs::write(
        &srv_ext,
        "basicConstraints=critical,CA:FALSE\n\
         keyUsage=critical,digitalSignature,keyEncipherment\n\
         extendedKeyUsage=serverAuth\n\
         subjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();

    let mut sign = Command::new("openssl");
    sign.args(["x509", "-req", "-in"])
        .arg(&srv_csr)
        .arg("-CA")
        .arg(&ca_pem)
        .arg("-CAkey")
        .arg(&ca_key)
        .args(["-CAcreateserial", "-days", "1", "-extfile"])
        .arg(&srv_ext)
        .arg("-out")
        .arg(&srv_pem);
    run_openssl(sign);

    let mut cert_der = Command::new("openssl");
    cert_der
        .args(["x509", "-in"])
        .arg(&srv_pem)
        .args(["-outform", "DER", "-out"])
        .arg(&srv_cert_der);
    run_openssl(cert_der);

    let mut key_der = Command::new("openssl");
    key_der
        .args(["pkcs8", "-topk8", "-nocrypt", "-in"])
        .arg(&srv_key)
        .args(["-outform", "DER", "-out"])
        .arg(&srv_key_der);
    run_openssl(key_der);

    let cfg = Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            intent_transport::ring_crypto_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(std::fs::read(&srv_cert_der).unwrap())],
            PrivatePkcs8KeyDer::from(std::fs::read(&srv_key_der).unwrap()).into(),
        )
        .unwrap(),
    );
    (ca_pem, cfg)
}
