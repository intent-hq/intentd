//! `file.readAttachment` and the workspace-bound `file.getAttachmentInfo`
//! (§5.9 "Attachment reads"): a read is bound to the attachment's own
//! workspace and the caller's current membership, stays within its bounds,
//! sniffs the image type from bytes only, and changes nothing on disk.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use intent_core::{
    now_iso, with_caller, Caller, HostRole, Principal, PrincipalId, WorkspaceApi, WorkspaceId,
    WorkspaceRole,
};
use intent_store::Store;
use serde_json::Value;

use crate::test_support::fixtures::{workspace, TempDb};
use crate::test_support::test_tempdir;
use crate::{Error, Services};

const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR";

struct Fixture {
    _tmp: TempDb,
    _dirs: Vec<tempfile::TempDir>,
    svc: Services,
    store: Store,
    a: WorkspaceId,
    a_root: PathBuf,
    b: WorkspaceId,
}

async fn fixture() -> Fixture {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let mut dirs = Vec::new();
    let add = |dirs: &mut Vec<tempfile::TempDir>| {
        let dir = test_tempdir("intentd-attread-");
        let root = std::fs::canonicalize(dir.path()).unwrap();
        dirs.push(dir);
        let id = WorkspaceId::new();
        let mut w = workspace(&id);
        w.worktree_path = Some(root.to_string_lossy().into_owned());
        (id, w, root)
    };
    let (a, wa, a_root) = add(&mut dirs);
    let (b, wb, _) = add(&mut dirs);
    store.insert_workspace(&wa).await.unwrap();
    store.insert_workspace(&wb).await.unwrap();
    Fixture {
        _tmp: tmp,
        _dirs: dirs,
        svc: Services::new_isolated(store.clone()),
        store,
        a,
        a_root,
        b,
    }
}

impl Fixture {
    async fn place(
        &self,
        ws: &WorkspaceId,
        name: &str,
        bytes: &[u8],
        mime: Option<&str>,
    ) -> String {
        let placed = self
            .svc
            .file_place_attachment(
                ws.clone(),
                name.to_string(),
                Some(base64::engine::general_purpose::STANDARD.encode(bytes)),
                None,
                mime.map(str::to_string),
                None,
            )
            .await
            .unwrap();
        placed["attachmentId"].as_str().unwrap().to_string()
    }

    async fn read(
        &self,
        ws: &WorkspaceId,
        id: &str,
        offset: u64,
        length: u64,
    ) -> intent_core::Result<Value> {
        self.svc
            .file_read_attachment(ws.clone(), id.to_string(), offset, length)
            .await
    }

    async fn guest(&self) -> PrincipalId {
        let p = Principal {
            id: PrincipalId::new(),
            identity: None,
            github_user_id: None,
            login: Some("guest".into()),
            display_name: None,
            avatar_url: None,
            is_primary: false,
            created_at: now_iso(),
            updated_at: now_iso(),
        };
        self.store.upsert_principal(&p).await.unwrap();
        self.store
            .add_workspace_member(&self.a, &p.id, WorkspaceRole::Collaborator)
            .await
            .unwrap();
        p.id
    }
}

fn decoded(reply: &Value) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(reply["data"].as_str().unwrap())
        .unwrap()
}

fn assert_unknown(result: intent_core::Result<Value>, id: &str) {
    match result {
        Err(Error::NotFound(msg)) => assert_eq!(msg, format!("unknown attachment id: {id}")),
        other => panic!("expected unknown attachment, got {other:?}"),
    }
}

/// Every file under `root` with its length and modification time.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, (u64, std::time::SystemTime)> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let md = std::fs::symlink_metadata(&path).unwrap();
            if md.is_dir() {
                stack.push(path.clone());
            }
            out.insert(path, (md.len(), md.modified().unwrap()));
        }
    }
    out
}

#[intent_test_macros::daemon_test]
async fn a_real_attachment_id_of_another_workspace_is_unknown() {
    let f = fixture().await;
    let id = f.place(&f.a, "a.png", PNG, Some("image/png")).await;

    assert_unknown(f.read(&f.b, &id, 0, 16).await, &id);
    assert_unknown(
        f.svc
            .file_get_attachment_info(id.clone(), Some(f.b.clone()))
            .await,
        &id,
    );
    assert_unknown(f.read(&f.a, "missing-id", 0, 16).await, "missing-id");

    let info = f
        .svc
        .file_get_attachment_info(id.clone(), Some(f.a.clone()))
        .await
        .unwrap();
    assert_eq!(info["workspaceId"], f.a.as_str());
    // Without a workspace the lookup is unchanged.
    let unbound = f
        .svc
        .file_get_attachment_info(id.clone(), None)
        .await
        .unwrap();
    assert_eq!(unbound["workspaceId"], f.a.as_str());

    let reply = f.read(&f.a, &id, 0, 196_608).await.unwrap();
    assert_eq!(reply["workspaceId"], f.a.as_str());
    assert_eq!(reply["attachmentId"], id.as_str());
    assert_eq!(reply["size"], PNG.len());
    assert_eq!(reply["offset"], 0);
    assert_eq!(reply["bytesRead"], PNG.len());
    assert_eq!(decoded(&reply), PNG);
    assert_eq!(reply["imageType"], "png");
    let text = serde_json::to_string(&reply).unwrap();
    assert!(!text.contains(&*f.a_root.to_string_lossy()), "{text}");
}

#[intent_test_macros::daemon_test]
async fn windows_and_size_stay_within_bounds() {
    let f = fixture().await;
    let bytes: Vec<u8> = (0..=255u8).cycle().take(200_000).collect();
    let id = f.place(&f.a, "big.bin", &bytes, None).await;

    for length in [0, 196_609, u64::MAX] {
        assert!(
            matches!(
                f.read(&f.a, &id, 0, length).await,
                Err(Error::InvalidParams(_))
            ),
            "length {length}"
        );
    }
    for offset in [200_000, 200_001, u64::MAX] {
        assert!(
            matches!(
                f.read(&f.a, &id, offset, 1).await,
                Err(Error::InvalidParams(_))
            ),
            "offset {offset}"
        );
    }

    let first = f.read(&f.a, &id, 0, 196_608).await.unwrap();
    assert_eq!(first["bytesRead"], 196_608);
    let tail = f.read(&f.a, &id, 196_608, 196_608).await.unwrap();
    assert_eq!(tail["bytesRead"], 200_000 - 196_608);
    assert_eq!(tail["offset"], 196_608);
    let mut joined = decoded(&first);
    joined.extend(decoded(&tail));
    assert_eq!(joined, bytes);
    assert!(first.get("imageType").is_none());

    // The size on disk decides the cap, not the registry row.
    let stored = f.a_root.join(".intent/attachments/big.bin");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&stored)
        .unwrap()
        .set_len(25 * 1024 * 1024 + 1)
        .unwrap();
    assert!(matches!(
        f.read(&f.a, &id, 0, 1).await,
        Err(Error::InvalidParams(_))
    ));
    std::fs::OpenOptions::new()
        .write(true)
        .open(&stored)
        .unwrap()
        .set_len(25 * 1024 * 1024)
        .unwrap();
    let at_cap = f.read(&f.a, &id, 25 * 1024 * 1024 - 1, 16).await.unwrap();
    assert_eq!(at_cap["size"], 25 * 1024 * 1024);
    assert_eq!(at_cap["bytesRead"], 1);

    let empty = f.place(&f.a, "empty.txt", b"x", None).await;
    std::fs::OpenOptions::new()
        .write(true)
        .open(f.a_root.join(".intent/attachments/empty.txt"))
        .unwrap()
        .set_len(0)
        .unwrap();
    assert!(matches!(
        f.read(&f.a, &empty, 0, 1).await,
        Err(Error::InvalidParams(_))
    ));
}

#[intent_test_macros::daemon_test]
async fn a_member_removed_mid_read_is_refused_from_the_next_window() {
    let f = fixture().await;
    let id = f.place(&f.a, "a.png", PNG, Some("image/png")).await;
    let guest = f.guest().await;
    let caller = || Caller::Wire {
        principal_id: guest.clone(),
        host_role: HostRole::Guest,
    };

    let first = with_caller(caller(), f.read(&f.a, &id, 0, 8))
        .await
        .unwrap();
    assert_eq!(decoded(&first), &PNG[..8]);
    let info = with_caller(
        caller(),
        f.svc
            .file_get_attachment_info(id.clone(), Some(f.a.clone())),
    )
    .await;
    assert!(info.is_ok(), "{info:?}");

    assert!(f.store.remove_workspace_member(&f.a, &guest).await.unwrap());

    assert_unknown(with_caller(caller(), f.read(&f.a, &id, 8, 8)).await, &id);
    assert_unknown(
        with_caller(
            caller(),
            f.svc
                .file_get_attachment_info(id.clone(), Some(f.a.clone())),
        )
        .await,
        &id,
    );
}

#[intent_test_macros::daemon_test]
async fn image_type_comes_from_bytes_only() {
    let f = fixture().await;
    let cases: [(&str, &[u8], Option<&str>, Option<&str>); 7] = [
        ("a.png", PNG, None, Some("png")),
        ("a.jpg", b"\xFF\xD8\xFF\xE0\0\x10JFIF", None, Some("jpeg")),
        ("a.gif", b"GIF89a\x01\0\x01\0", None, Some("gif")),
        ("a.webp", b"RIFF\x10\0\0\0WEBPVP8 ", None, Some("webp")),
        (
            "a.svg",
            b"<svg xmlns='http://www.w3.org/2000/svg'><script/></svg>",
            Some("image/svg+xml"),
            None,
        ),
        (
            "fake.png",
            b"<html><script>alert(1)</script></html>",
            Some("image/png"),
            None,
        ),
        ("riff.wav", b"RIFF\x10\0\0\0WAVEfmt ", None, None),
    ];
    for (name, bytes, mime, expected) in cases {
        let id = f.place(&f.a, name, bytes, mime).await;
        // A later window still reports the type of the file's first bytes.
        let reply = f.read(&f.a, &id, 3, 4).await.unwrap();
        assert_eq!(reply["imageType"].as_str(), expected, "{name}");
    }
}

#[intent_test_macros::daemon_test]
async fn an_unreachable_file_is_unavailable_without_a_path() {
    let f = fixture().await;
    let gone = f.place(&f.a, "gone.txt", b"bye", None).await;
    std::fs::remove_file(f.a_root.join(".intent/attachments/gone.txt")).unwrap();

    let outside = test_tempdir("intentd-attread-outside-");
    let secret = outside.path().join("secret.txt");
    std::fs::write(&secret, b"secret").unwrap();
    let linked = f.place(&f.a, "linked.txt", b"x", None).await;
    let stored = f.a_root.join(".intent/attachments/linked.txt");
    std::fs::remove_file(&stored).unwrap();
    std::os::unix::fs::symlink(&secret, &stored).unwrap();

    let dir = f.place(&f.a, "dir.txt", b"x", None).await;
    let stored = f.a_root.join(".intent/attachments/dir.txt");
    std::fs::remove_file(&stored).unwrap();
    std::fs::create_dir(&stored).unwrap();

    let fifo = f.place(&f.a, "fifo.txt", b"x", None).await;
    let stored = f.a_root.join(".intent/attachments/fifo.txt");
    std::fs::remove_file(&stored).unwrap();
    let made = std::process::Command::new("mkfifo")
        .arg(&stored)
        .status()
        .unwrap();
    assert!(made.success());

    for id in [gone, linked, dir, fifo] {
        // A FIFO must be refused at once, never block until a writer appears.
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(10), f.read(&f.a, &id, 0, 8))
                .await
                .expect("read must not block");
        match result {
            Err(Error::NotFound(msg)) => assert_eq!(msg, "attachment file is unavailable"),
            other => panic!("expected unavailable, got {other:?}"),
        }
    }
}

#[intent_test_macros::daemon_test]
async fn reads_change_nothing_on_disk() {
    let f = fixture().await;
    let id = f.place(&f.a, "a.png", PNG, Some("image/png")).await;
    let before = snapshot(&f.a_root);

    f.read(&f.a, &id, 0, 8).await.unwrap();
    f.read(&f.a, &id, 8, 196_608).await.unwrap();
    f.svc
        .file_get_attachment_info(id.clone(), Some(f.a.clone()))
        .await
        .unwrap();
    let _ = f.read(&f.b, &id, 0, 8).await;
    let _ = f.read(&f.a, &id, 999, 8).await;

    assert_eq!(snapshot(&f.a_root), before);
}
