#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::sync::Arc;

use intent_object_store::{FsObjectStore, TenantId, TenantStore};
use intent_repo_engine::{
    EngineConfig, EnsureRequest, EnsureResponse, InMemoryRefStore, ReceivePackRequest,
    ReceivePackResult, RepoEngine, UploadPackRequest, ValidatedRemoteUrl,
};
use tokio::net::TcpListener;
use tokio::process::Command as TokioCommand;

pub const TENANT: &str = "tenant-test";
pub const LEASE_EPOCH: i64 = 7;

/// Inline Python3 stdio↔TCP bridge so real `git push` / `git fetch` / `git ls-remote`
/// processes can speak the git pack wire protocol directly to `RepoEngine::upload_pack`
/// and `RepoEngine::receive_pack` over a loopback `TcpStream`.
const STDIO_TCP_BRIDGE_PY: &str = r#"
import os, selectors, socket, sys

port = int(os.environ["INTENT_TEST_GIT_PORT"])
sock = socket.create_connection(("127.0.0.1", port))
sock.setblocking(False)
stdin_fd = sys.stdin.fileno()
stdout_fd = sys.stdout.fileno()
os.set_blocking(stdin_fd, False)

sel = selectors.DefaultSelector()
sel.register(stdin_fd, selectors.EVENT_READ, "stdin")
sel.register(sock, selectors.EVENT_READ, "sock")

stdin_open = True
sock_open = True

def write_all_blocking(fd, data):
    view = memoryview(data)
    while view:
        try:
            n = os.write(fd, view)
            view = view[n:]
        except BlockingIOError:
            pass

while sock_open:
    for key, _ in sel.select():
        if key.data == "stdin":
            try:
                chunk = os.read(stdin_fd, 65536)
            except BlockingIOError:
                continue
            if not chunk:
                sel.unregister(stdin_fd)
                stdin_open = False
                try:
                    sock.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
            else:
                sock.setblocking(True)
                try:
                    sock.sendall(chunk)
                except OSError:
                    sock_open = False
                finally:
                    sock.setblocking(False)
        else:
            try:
                chunk = sock.recv(65536)
            except BlockingIOError:
                continue
            if not chunk:
                sel.unregister(sock)
                sock_open = False
            else:
                write_all_blocking(stdout_fd, chunk)
"#;

#[track_caller]
pub fn write_stdio_tcp_bridge(dir: &Path) -> PathBuf {
    let bridge_script = dir.join("stdio_tcp_bridge.py");
    std::fs::write(&bridge_script, STDIO_TCP_BRIDGE_PY).unwrap();
    bridge_script
}

#[track_caller]
pub fn git(dir: &Path, args: &[&str]) -> String {
    let output = StdCommand::new("git")
        .arg("-C")
        .arg(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args(args)
        .output()
        .expect("spawn git");
    assert!(
        output.status.success(),
        "git {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

pub fn init_bare_forge_repo(dir: &Path) -> (PathBuf, String) {
    let bare = dir.join("forge.git");
    std::fs::create_dir_all(&bare).unwrap();
    git(&bare, &["init", "--bare", "--quiet", "-b", "main"]);

    let work = dir.join("seed-work");
    std::fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "--quiet", "-b", "main"]);
    std::fs::write(work.join("README.md"), "initial\n").unwrap();
    git(&work, &["add", "README.md"]);
    git(
        &work,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "initial commit",
        ],
    );
    let initial_sha = git(&work, &["rev-parse", "HEAD"]);
    git(
        &work,
        &[
            "push",
            "--quiet",
            bare.to_str().unwrap(),
            "HEAD:refs/heads/main",
        ],
    );
    (bare, initial_sha)
}

pub fn commit_in_worktree(work: &Path, file: &str, content: &str, msg: &str) -> String {
    std::fs::write(work.join(file), content).unwrap();
    git(work, &["add", file]);
    git(
        work,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "--quiet",
            "-m",
            msg,
        ],
    );
    git(work, &["rev-parse", "HEAD"])
}

#[track_caller]
pub fn clone_worktree(bare: &Path, dest: &Path) {
    let output = StdCommand::new("git")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args([
            "clone",
            "--quiet",
            bare.to_str().unwrap(),
            dest.to_str().unwrap(),
        ])
        .output()
        .expect("clone worktree");
    assert!(
        output.status.success(),
        "clone failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

pub struct TestHarness {
    pub root: tempfile::TempDir,
    pub forge_bare: PathBuf,
    pub initial_sha: String,
    pub tenant: TenantStore,
    pub ref_store: Arc<InMemoryRefStore>,
    pub engine: Arc<RepoEngine<InMemoryRefStore>>,
    bridge_script: PathBuf,
}

impl TestHarness {
    pub fn new() -> Self {
        Self::with_budget(50 * 1024 * 1024)
    }

    pub fn with_budget(cache_budget_bytes: u64) -> Self {
        let root = tempfile::tempdir().unwrap();
        let (forge_bare, initial_sha) = init_bare_forge_repo(root.path());
        let obj_dir = root.path().join("objects");
        let cache_dir = root.path().join("cache");
        let bridge_script = write_stdio_tcp_bridge(root.path());

        let backend = Arc::new(FsObjectStore::new(obj_dir));
        let tenant_id = TenantId::new(TENANT).unwrap();
        let tenant = TenantStore::new(backend, tenant_id.clone());

        let ref_store = Arc::new(InMemoryRefStore::new());
        ref_store.set_tenant_lease_epoch(&tenant_id, LEASE_EPOCH);

        let pre_receive_bin = PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive"));
        let mut cfg = EngineConfig::new(cache_dir, pre_receive_bin);
        cfg.cache_budget_bytes = cache_budget_bytes;
        cfg.allow_file_protocol_for_tests = true;

        let engine = Arc::new(RepoEngine::new(Arc::clone(&ref_store), cfg).unwrap());
        Self {
            root,
            forge_bare,
            initial_sha,
            tenant,
            ref_store,
            engine,
            bridge_script,
        }
    }

    pub async fn ensure_default_repo(&self) -> EnsureResponse {
        self.engine
            .ensure(
                &self.tenant,
                EnsureRequest {
                    provider: "github".into(),
                    host: "github.com".into(),
                    owner: "acme".into(),
                    name: "demo".into(),
                    hub_key: "hub-acme-demo".into(),
                    remote_url: ValidatedRemoteUrl::parse_file_for_tests(&format!(
                        "file://{}",
                        self.forge_bare.display()
                    ))
                    .unwrap(),
                    tenant_lease_epoch: LEASE_EPOCH,
                },
                None,
            )
            .await
            .expect("ensure default repo")
    }

    /// Run a real `git push` from `worktree` through `RepoEngine::receive_pack`.
    pub async fn run_git_push(
        &self,
        worktree: &Path,
        req: ReceivePackRequest,
        refspecs: &[&str],
    ) -> (bool, String, intent_repo_engine::Result<ReceivePackResult>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let engine = Arc::clone(&self.engine);
        let tenant = self.tenant.clone();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            engine.receive_pack(&tenant, req, stream).await
        });

        let mut cmd = TokioCommand::new("git");
        cmd.arg("-C")
            .arg(worktree)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("INTENT_TEST_GIT_PORT", port.to_string())
            .env("GIT_SSH_VARIANT", "simple")
            .env(
                "GIT_SSH_COMMAND",
                format!("python3 {}", self.bridge_script.display()),
            )
            .args(["push", "ssh://dummy/repo"]);
        for spec in refspecs {
            cmd.arg(spec);
        }

        let output = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
            cmd.output(),
        )
        .await
        .expect("git push timed out")
        .expect("spawn git push");

        let server_res = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
            server,
        )
        .await
        .expect("receive_pack task timed out")
        .expect("receive_pack task panicked");

        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        (output.status.success(), stderr, server_res)
    }

    /// Run a real `git <subcommand>` (e.g. `fetch` or `ls-remote`) through `RepoEngine::upload_pack`.
    pub async fn run_git_upload_client(
        &self,
        cwd: &Path,
        req: UploadPackRequest,
        args: &[&str],
    ) -> (bool, String, String, intent_repo_engine::Result<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let engine = Arc::clone(&self.engine);
        let tenant = self.tenant.clone();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            engine.upload_pack(&tenant, req, stream).await
        });

        let mut cmd = TokioCommand::new("git");
        cmd.arg("-C")
            .arg(cwd)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("INTENT_TEST_GIT_PORT", port.to_string())
            .env("GIT_SSH_VARIANT", "simple")
            .env(
                "GIT_SSH_COMMAND",
                format!("python3 {}", self.bridge_script.display()),
            )
            .args(args);

        let output = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
            cmd.output(),
        )
        .await
        .expect("git upload client timed out")
        .expect("spawn git upload client");

        let server_res = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
            server,
        )
        .await
        .expect("upload_pack task timed out")
        .expect("upload_pack task panicked");

        (
            output.status.success(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
            server_res,
        )
    }

    pub async fn get_ref(&self, repo_id: &str, name: &str) -> Option<String> {
        use intent_repo_engine::RefStore as _;
        let refs = self
            .ref_store
            .list_refs_by_prefix(self.tenant.tenant(), repo_id, name)
            .await
            .unwrap();
        refs.into_iter().find(|r| r.name == name).map(|r| r.target)
    }
}
