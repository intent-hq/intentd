//! Single-RPC `workspace.create` tests (`workspaceCreateAtomic: 1`):
//! creation-time attachments (`data`, `sourcePath`, pre-uploaded `uploadId`),
//! `prNumber`, `pullSourceBranch`, `importSession`, `launch-failed` inline
//! `workspace` / `initialAgent`, and local + remote runner + orchestrator
//! (machine home and starting cloud home) coverage.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use intent_core::placement::{AgentPlacement, PlatformAvailability};
use intent_core::remote_launch::{
    EffectiveIsolation, RemoteLaunchNeeds, RemoteLaunchRequest, RemotePlacementView,
};
use intent_core::{
    with_caller, AgentId, BoxFuture, Caller, Error, HostRole, PrincipalId, WorkspaceApi,
    WorkspaceCreate, WorkspaceCreateAttachment, WorkspaceCreateAttachmentKind,
    WorkspaceCreateImportSession, WorkspaceCreateInitialAgent, WorkspaceHome, WorkspaceId,
    WorkspaceListFilter,
};
use intent_store::Store;
use serde_json::{json, Map, Value};
use sha2::Digest as _;

use crate::feature_ports::{RemoteLaunchPort, RemoteRuntime};
use crate::Services;

use super::{TempDb, WorkspacesRoot};

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn sha256_hex(bytes: &[u8]) -> String {
    sha2::Sha256::digest(bytes)
        .iter()
        .fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// Minimal valid 1x1 PNG bytes for image attachment tests.
const TINY_PNG: &[u8] = &[
    0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, b'I', b'H', b'D', b'R',
    0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
    0xDE, 0x00, 0x00, 0x00, 0x0C, b'I', b'D', b'A', b'T', 0x08, 0xD7, 0x63, 0xF8, 0xCF, 0xC0, 0x00,
    0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xDD, 0x8D, 0xB4, 0x00, 0x00, 0x00, 0x00, b'I', b'E', b'N',
    b'D', 0xAE, 0x42, 0x60, 0x82,
];

fn seed_repo(dir: &Path) -> String {
    let repo = git2::Repository::init(dir).expect("git init");
    std::fs::write(dir.join("README.md"), "init\n").expect("write readme");
    let mut index = repo.index().expect("index");
    index
        .add_all(["*"].iter(), git2::IndexAddOption::DEFAULT, None)
        .expect("add");
    index.write().expect("write index");
    let tree = repo
        .find_tree(index.write_tree().expect("write tree"))
        .expect("find tree");
    let sig = git2::Signature::now("Tester", "tester@example.com").expect("sig");
    repo.commit(Some("HEAD"), &sig, &sig, "chore: init", &tree, &[])
        .expect("commit");
    let branch = repo
        .head()
        .expect("head")
        .shorthand()
        .expect("shorthand")
        .to_owned();
    branch
}

struct Fixture {
    _db: TempDb,
    _repo: tempfile::TempDir,
    root: WorkspacesRoot,
    repo_path: PathBuf,
    branch: String,
    store: Store,
    svc: Services,
}

async fn make_fixture(remote: Option<Arc<dyn RemoteLaunchPort>>, orchestrator: bool) -> Fixture {
    let db = TempDb::new();
    let store = Store::open(&db.path).await.expect("open store");
    let repo = crate::test_support::test_tempdir("intentd-atomic-create-repo-");
    let branch = seed_repo(repo.path());
    let root = WorkspacesRoot::new();
    let cfg = PathBuf::from(format!("{}.config.toml", db.path.display()));
    let registry = Arc::new(crate::SettingsRegistry::load(cfg).expect("load registry"));
    registry
        .apply(&[
            ("model.defaultProvider".into(), json!("auggie")),
            ("providers.paths".into(), json!({ "auggie": "/bin/sh" })),
            ("agents.reportToParentDebounceSeconds".into(), json!(0)),
        ])
        .expect("seed default provider");
    let mut svc = Services::new_isolated(store.clone())
        .with_workspaces_root(root.path().to_path_buf())
        .with_settings_registry(registry);
    if let Some(remote) = remote {
        svc = svc.with_remote_launch_port(remote);
    }
    if orchestrator {
        svc = svc.with_orchestrator_mode(true);
    }
    Fixture {
        repo_path: repo.path().to_path_buf(),
        _db: db,
        _repo: repo,
        root,
        branch,
        store,
        svc,
    }
}

async fn assert_nothing_created(fx: &Fixture) {
    let list = fx
        .store
        .list_workspaces(WorkspaceListFilter::ALL)
        .await
        .expect("list workspaces");
    assert!(list.is_empty(), "expected no workspaces, found {list:?}");
    let entries: Vec<_> = std::fs::read_dir(fx.root.path())
        .expect("read workspaces root")
        .filter_map(std::result::Result::ok)
        .filter(|e| !e.file_name().to_string_lossy().starts_with('.'))
        .collect();
    assert!(
        entries.is_empty(),
        "expected no workspace dirs, found {entries:?}"
    );
}

#[derive(Default)]
struct FakeRemote {
    fail_launch: bool,
    cloud_home: bool,
    home_calls: Mutex<Vec<String>>,
}

const BASE_SHA: &str = "0123456789abcdef0123456789abcdef01234567";

impl RemoteLaunchPort for FakeRemote {
    fn placements<'a>(
        &'a self,
        _svc: &'a Services,
    ) -> BoxFuture<'a, intent_core::Result<PlatformAvailability>> {
        Box::pin(async { Ok(PlatformAvailability::none(intent_core::now_iso())) })
    }

    fn placement_help<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _render: intent_core::machine_selection::PlacementHelpRenderer,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { None })
    }

    fn admit<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _placement: &'a AgentPlacement,
        _needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, intent_core::Result<RemotePlacementView>> {
        Box::pin(async { panic!("workspace.create admits before workspace exists") })
    }

    fn admit_new_workspace<'a>(
        &'a self,
        _svc: &'a Services,
        placement: &'a AgentPlacement,
        _needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, intent_core::Result<RemotePlacementView>> {
        let mut resolved = placement.clone();
        if self.cloud_home {
            resolved.cloud_machine_id = Some("cloud-1".into());
        } else {
            resolved.node_id = Some("node-1".into());
        }
        let cloud = self.cloud_home;
        Box::pin(async move {
            Ok(RemotePlacementView {
                node_id: if cloud {
                    "cloud-1".into()
                } else {
                    "node-1".into()
                },
                lease_id: "lease-1".into(),
                node_name: if cloud {
                    "Cloud Sandbox".into()
                } else {
                    "Mac Studio".into()
                },
                placement: resolved,
                effective_isolation: EffectiveIsolation::Pending,
                placement_error: None,
                base_commit: String::new(),
                submodules: None,
                setup: None,
                setup_script: None,
                skills: None,
                shared_checkout_of: None,
                parent_work: None,
                launched_on: None,
                launched_machine_sign_in: None,
                cloud_start: None,
                home_checkout: None,
            })
        })
    }

    fn choose_home<'a>(
        &'a self,
        _svc: &'a Services,
        _initial: Option<&'a RemotePlacementView>,
    ) -> BoxFuture<'a, intent_core::Result<WorkspaceHome>> {
        let cloud = self.cloud_home;
        Box::pin(async move {
            Ok(WorkspaceHome {
                home_id: intent_core::HomeId::new(),
                node_id: (!cloud).then(|| "node-1".into()),
                cloud_machine_id: cloud.then(|| "cloud-1".into()),
                name: if cloud {
                    "Cloud Sandbox".into()
                } else {
                    "Mac Studio".into()
                },
                state: intent_core::HomeState::Attached,
                since: intent_core::now_iso(),
                last_backup_at: None,
                backup_warning: false,
                setup: None,
            })
        })
    }

    fn checkout_base<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, intent_core::Result<intent_core::remote_launch::RemoteCheckoutBase>> {
        Box::pin(async {
            Ok(intent_core::remote_launch::RemoteCheckoutBase {
                commit: BASE_SHA.to_owned(),
                submodules: Vec::new(),
            })
        })
    }

    fn launch<'a>(
        &'a self,
        _svc: &'a Services,
        _request: RemoteLaunchRequest,
    ) -> BoxFuture<'a, intent_core::Result<()>> {
        let fail = self.fail_launch;
        Box::pin(async move {
            if fail {
                return Err(Error::Internal("remote runner unreachable".into()));
            }
            Ok(())
        })
    }

    fn home_call<'a>(
        &'a self,
        _svc: &'a Services,
        _home: &'a WorkspaceHome,
        _workspace_id: &'a WorkspaceId,
        method: &'a str,
        _params: Map<String, Value>,
        _timeout: std::time::Duration,
    ) -> BoxFuture<
        'a,
        intent_core::Result<std::result::Result<Value, intent_core::node_link::HomeCallError>>,
    > {
        self.home_calls.lock().unwrap().push(method.to_owned());
        let method = method.to_owned();
        Box::pin(async move {
            match method.as_str() {
                "file.read" | "file.readChunk" | "file.stat" => {
                    Ok(Err(intent_core::node_link::HomeCallError {
                        code: -32603,
                        message: "path not found".into(),
                        data: None,
                    }))
                }
                "file.exists" => Ok(Ok(json!({ "exists": false }))),
                _ => Ok(Err(intent_core::node_link::HomeCallError {
                    code: -32602,
                    message: "unknown attachment id".into(),
                    data: None,
                })),
            }
        })
    }

    fn runtime<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, intent_core::Result<Arc<RemoteRuntime>>> {
        Box::pin(async { Err(Error::InvalidParams("node-unavailable: test".into())) })
    }
}

#[intent_test_macros::daemon_test]
async fn workspace_create_places_inline_file_and_image_attachments_and_delivers_first_turn() {
    let fx = make_fixture(None, false).await;
    let file_bytes = b"hello from atomic workspace create\n";
    let res = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                title: Some("Atomic attachments".into()),
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                base_ref: Some(fx.branch.clone()),
                pr_number: Some(42),
                initial_agent: Some(WorkspaceCreateInitialAgent {
                    prompt: Some("Inspect these attachments".into()),
                    attachments: Some(vec![
                        WorkspaceCreateAttachment {
                            kind: WorkspaceCreateAttachmentKind::File,
                            file_name: "notes.txt".into(),
                            mime_type: Some("text/plain".into()),
                            data: Some(b64(file_bytes)),
                            ..Default::default()
                        },
                        WorkspaceCreateAttachment {
                            kind: WorkspaceCreateAttachmentKind::Image,
                            file_name: "shot.png".into(),
                            mime_type: Some("image/png".into()),
                            data: Some(b64(TINY_PNG)),
                            ..Default::default()
                        },
                    ]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("workspace.create with attachments");

    assert_eq!(res.workspace.pr_number, Some(42));
    let agent = res.initial_agent.expect("initial agent");
    let agent_id = AgentId::from(agent["id"].as_str().expect("agent id"));
    let file_blocks = agent["fileBlocks"].as_array().expect("fileBlocks");
    assert_eq!(file_blocks.len(), 1);
    let file_att_id = file_blocks[0]["attachmentId"]
        .as_str()
        .expect("file attachmentId");
    assert_eq!(file_blocks[0]["fileName"], "notes.txt");
    assert_eq!(file_blocks[0]["size"], file_bytes.len() as u64);

    // Both file and image live in the workspace attachment registry and on disk.
    let info = fx
        .svc
        .file_get_attachment_info(file_att_id.to_owned())
        .await
        .expect("file attachment info");
    assert_eq!(info["exists"], true);
    assert_eq!(info["fileName"], "notes.txt");

    // Persisted first user message carries canonical attachmentId blocks, NOT raw base64.
    let conv = fx
        .svc
        .agent_get_conversation(
            agent_id,
            None,
            Some(res.workspace.id.clone()),
            None,
            None,
            None,
            None,
            false,
        )
        .await
        .expect("get conversation");
    let messages = conv["messages"].as_array().expect("messages");
    assert_eq!(messages.len(), 1);
    let blocks = messages[0]["contentBlocks"]
        .as_array()
        .expect("content blocks");
    let img_block = blocks
        .iter()
        .find(|b| b["type"] == "image")
        .expect("image block in transcript");
    assert!(
        img_block.get("data").is_none(),
        "transcript must store image reference, not raw base64: {img_block}"
    );
    let img_att_id = img_block["attachmentId"]
        .as_str()
        .expect("image attachmentId");
    let img_info = fx
        .svc
        .file_get_attachment_info(img_att_id.to_owned())
        .await
        .expect("image attachment info");
    assert_eq!(img_info["exists"], true);
    assert_eq!(img_info["mimeType"], "image/png");
}

#[intent_test_macros::daemon_test]
async fn workspace_create_source_path_attachment_works_locally_and_is_refused_on_orchestrator() {
    let fx = make_fixture(None, false).await;
    let src_dir = crate::test_support::test_tempdir("intentd-atomic-src-");
    let src_file = src_dir.path().join("local-doc.md");
    std::fs::write(&src_file, b"# Local file\n").expect("write src");

    let res = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                base_ref: Some(fx.branch.clone()),
                initial_agent: Some(WorkspaceCreateInitialAgent {
                    prompt: Some("Read local-doc".into()),
                    attachments: Some(vec![WorkspaceCreateAttachment {
                        kind: WorkspaceCreateAttachmentKind::File,
                        file_name: "local-doc.md".into(),
                        source_path: Some(src_file.to_string_lossy().into_owned()),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("local create with sourcePath");

    let wt = PathBuf::from(res.workspace.worktree_path.as_deref().expect("worktree"));
    assert_eq!(
        std::fs::read(wt.join(".intent/attachments/local-doc.md")).expect("placed copy"),
        b"# Local file\n"
    );

    // Orchestrator refuses sourcePath before any side effect.
    let orch_fx = make_fixture(Some(Arc::new(FakeRemote::default())), true).await;
    let err = orch_fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                initial_agent: Some(WorkspaceCreateInitialAgent {
                    prompt: Some("Try local path".into()),
                    placement: Some(AgentPlacement {
                        target: Some(intent_core::placement::PlacementTarget::Remote),
                        ..Default::default()
                    }),
                    attachments: Some(vec![WorkspaceCreateAttachment {
                        kind: WorkspaceCreateAttachmentKind::File,
                        file_name: "local-doc.md".into(),
                        source_path: Some(src_file.to_string_lossy().into_owned()),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("orchestrator must refuse sourcePath");
    assert!(matches!(err, Error::OrchestratorLocalFolder), "{err:?}");
    assert_nothing_created(&orch_fx).await;
}

#[intent_test_macros::daemon_test]
async fn workspace_create_consumes_pre_uploaded_upload_id_with_owner_isolation_and_idempotency() {
    let fx = make_fixture(None, false).await;
    let payload = b"large-ish payload uploaded before workspace.create";
    let sha = sha256_hex(payload);

    let owner_a = Caller::Wire {
        principal_id: PrincipalId("principal-a".into()),
        host_role: HostRole::Owner,
    };
    let owner_b = Caller::Wire {
        principal_id: PrincipalId("principal-b".into()),
        host_role: HostRole::Member,
    };

    let begun = with_caller(
        owner_a.clone(),
        fx.svc.file_workspace_create_upload_begin(
            "big.bin".into(),
            payload.len() as u64,
            sha,
            Some("application/octet-stream".into()),
        ),
    )
    .await
    .expect("begin workspace-create upload");
    let upload_id = begun["uploadId"].as_str().expect("uploadId").to_owned();

    // Another principal cannot chunk or commit the upload.
    let foreign_chunk = with_caller(
        owner_b.clone(),
        fx.svc
            .file_attachment_upload_chunk(upload_id.clone(), 0, b64(payload)),
    )
    .await;
    assert!(foreign_chunk.is_err(), "foreign principal must not chunk");

    with_caller(
        owner_a.clone(),
        fx.svc
            .file_attachment_upload_chunk(upload_id.clone(), 0, b64(payload)),
    )
    .await
    .expect("owner chunk");

    // Direct file.attachmentUpload.commit is refused for workspace-create uploads.
    let commit_err = with_caller(
        owner_a.clone(),
        fx.svc.file_attachment_upload_commit(upload_id.clone()),
    )
    .await
    .expect_err("commit must reject workspace-create upload");
    assert!(
        commit_err.to_string().contains("workspace.create"),
        "{commit_err}"
    );

    // Another principal cannot claim the upload in workspace.create.
    let foreign_create = with_caller(
        owner_b,
        fx.svc.create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                base_ref: Some(fx.branch.clone()),
                initial_agent: Some(WorkspaceCreateInitialAgent {
                    prompt: Some("steal upload".into()),
                    attachments: Some(vec![WorkspaceCreateAttachment {
                        kind: WorkspaceCreateAttachmentKind::File,
                        file_name: "big.bin".into(),
                        upload_id: Some(upload_id.clone()),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        ),
    )
    .await;
    assert!(foreign_create.is_err(), "foreign principal must not claim");
    assert_nothing_created(&fx).await;

    // Owner creates workspace with idempotencyKey consuming upload_id.
    let make_req = || WorkspaceCreate {
        repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
        base_ref: Some(fx.branch.clone()),
        initial_agent: Some(WorkspaceCreateInitialAgent {
            prompt: Some("Process big.bin".into()),
            attachments: Some(vec![WorkspaceCreateAttachment {
                kind: WorkspaceCreateAttachmentKind::File,
                file_name: "big.bin".into(),
                upload_id: Some(upload_id.clone()),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    };

    let created = with_caller(
        owner_a.clone(),
        fx.svc
            .create_workspace(make_req(), Some("atomic-key-1".into())),
    )
    .await
    .expect("create consuming uploadId");
    let wt = PathBuf::from(created.workspace.worktree_path.as_deref().expect("wt"));
    assert_eq!(
        std::fs::read(wt.join(".intent/attachments/big.bin")).expect("placed bytes"),
        payload
    );

    // Same-key replay succeeds cleanly even though upload_id was retired.
    let replayed = with_caller(
        owner_a,
        fx.svc
            .create_workspace(make_req(), Some("atomic-key-1".into())),
    )
    .await
    .expect("idempotent replay");
    assert_eq!(replayed.workspace.id, created.workspace.id);
    assert_eq!(replayed.initial_agent, created.initial_agent);
}

#[intent_test_macros::daemon_test]
async fn workspace_create_rejects_invalid_attachments_pr_number_and_import_conflicts_pre_side_effect(
) {
    let fx = make_fixture(None, false).await;

    let bad_requests = vec![
        // Missing source on attachment
        WorkspaceCreate {
            repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
            base_ref: Some(fx.branch.clone()),
            initial_agent: Some(WorkspaceCreateInitialAgent {
                attachments: Some(vec![WorkspaceCreateAttachment {
                    file_name: "a.txt".into(),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        },
        // Multiple sources on attachment
        WorkspaceCreate {
            repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
            base_ref: Some(fx.branch.clone()),
            initial_agent: Some(WorkspaceCreateInitialAgent {
                attachments: Some(vec![WorkspaceCreateAttachment {
                    file_name: "a.txt".into(),
                    data: Some(b64(b"x")),
                    source_path: Some("/tmp/x".into()),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        },
        // Invalid base64
        WorkspaceCreate {
            repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
            base_ref: Some(fx.branch.clone()),
            initial_agent: Some(WorkspaceCreateInitialAgent {
                attachments: Some(vec![WorkspaceCreateAttachment {
                    file_name: "a.txt".into(),
                    data: Some("!!!not-base64!!!".into()),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        },
        // prNumber == 0
        WorkspaceCreate {
            repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
            base_ref: Some(fx.branch.clone()),
            pr_number: Some(0),
            ..Default::default()
        },
        // plainFolder + prNumber
        WorkspaceCreate {
            repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
            plain_folder: Some(true),
            pr_number: Some(7),
            ..Default::default()
        },
        // Both initialAgent and importSession
        WorkspaceCreate {
            repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
            base_ref: Some(fx.branch.clone()),
            initial_agent: Some(WorkspaceCreateInitialAgent::default()),
            import_session: Some(Box::new(WorkspaceCreateImportSession {
                provider: "mock".into(),
                session_id: "sess-1".into(),
                ..Default::default()
            })),
            ..Default::default()
        },
        // Attachments without any workspace filesystem root
        WorkspaceCreate {
            initial_agent: Some(WorkspaceCreateInitialAgent {
                attachments: Some(vec![WorkspaceCreateAttachment {
                    file_name: "orphan.txt".into(),
                    data: Some(b64(b"data")),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        },
    ];

    for req in bad_requests {
        let err = fx
            .svc
            .create_workspace(req, None)
            .await
            .expect_err("invalid request must fail");
        assert_eq!(err.code(), -32602, "expected -32602, got {err:?}");
    }
    assert_nothing_created(&fx).await;
}

#[intent_test_macros::daemon_test]
async fn workspace_create_remote_runner_attachments_and_launch_failed_inline_workspace() {
    // 1. Remote runner succeeds with file + image attachments and serves remote_attachment_data.
    let remote = Arc::new(FakeRemote::default());
    let fx = make_fixture(Some(remote), false).await;
    let file_bytes = b"remote runner payload";
    let res = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                base_ref: Some(fx.branch.clone()),
                initial_agent: Some(WorkspaceCreateInitialAgent {
                    prompt: Some("Work on remote runner".into()),
                    placement: Some(AgentPlacement {
                        target: Some(intent_core::placement::PlacementTarget::Remote),
                        ..Default::default()
                    }),
                    attachments: Some(vec![
                        WorkspaceCreateAttachment {
                            kind: WorkspaceCreateAttachmentKind::File,
                            file_name: "remote.txt".into(),
                            mime_type: Some("text/plain".into()),
                            data: Some(b64(file_bytes)),
                            ..Default::default()
                        },
                        WorkspaceCreateAttachment {
                            kind: WorkspaceCreateAttachmentKind::Image,
                            file_name: "ui.png".into(),
                            mime_type: Some("image/png".into()),
                            data: Some(b64(TINY_PNG)),
                            ..Default::default()
                        },
                    ]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("remote runner create");
    let agent = res.initial_agent.expect("remote initial agent");
    assert_eq!(agent["nodeId"], "node-1");
    let att_id = agent["fileBlocks"][0]["attachmentId"]
        .as_str()
        .expect("attachmentId");
    let fetched = fx
        .svc
        .remote_attachment_data(&res.workspace.id, att_id, 1024 * 1024, None)
        .await
        .expect("remote runner fetches attachment via head");
    assert_eq!(fetched["fileName"], "remote.txt");
    assert_eq!(fetched["data"], b64(file_bytes));

    // 2. launch-failed carries full workspace + initialAgent in error.data so FE skips workspace.get.
    let failing = Arc::new(FakeRemote {
        fail_launch: true,
        ..Default::default()
    });
    let fail_fx = make_fixture(Some(failing), false).await;
    let err = fail_fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                title: Some("Kept Workspace".into()),
                repository_path: Some(fail_fx.repo_path.to_string_lossy().into_owned()),
                base_ref: Some(fail_fx.branch.clone()),
                initial_agent: Some(WorkspaceCreateInitialAgent {
                    prompt: Some("Start remotely".into()),
                    placement: Some(AgentPlacement {
                        target: Some(intent_core::placement::PlacementTarget::Remote),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            Some("launch-fail-key".into()),
        )
        .await
        .expect_err("launch failure");
    let Error::RemoteMachine(remote_err) = err else {
        panic!("expected Error::RemoteMachine, got {err:?}");
    };
    let data = &remote_err.data;
    assert_eq!(data["code"], "launch-failed");
    assert_eq!(data["workspace"]["id"], data["workspaceId"]);
    assert_eq!(data["workspace"]["title"], "Kept Workspace");
    assert_eq!(data["initialAgent"]["id"], data["launch"]["agentId"]);
}

#[intent_test_macros::daemon_test]
async fn workspace_create_orchestrator_cloud_home_attachments_resolve_without_blocking() {
    let remote = Arc::new(FakeRemote {
        cloud_home: true,
        ..Default::default()
    });
    let fx = make_fixture(Some(remote.clone()), true).await;
    // Pre-seed a workspace whose repositoryPath matches the repo cache so the
    // orchestrator accepts the existing path without cloning over the network.
    let cache_repo =
        intent_git::repo_cache::cache_root_for(fx.root.path()).join("owner/cloud-demo");
    std::fs::create_dir_all(&cache_repo).expect("mkdir cache");
    let branch = seed_repo(&cache_repo);

    let res = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(cache_repo.to_string_lossy().into_owned()),
                base_ref: Some(branch),
                initial_agent: Some(WorkspaceCreateInitialAgent {
                    prompt: Some("Cloud home with attachment".into()),
                    placement: Some(AgentPlacement {
                        target: Some(intent_core::placement::PlacementTarget::Remote),
                        ..Default::default()
                    }),
                    attachments: Some(vec![WorkspaceCreateAttachment {
                        kind: WorkspaceCreateAttachmentKind::File,
                        file_name: "spec.txt".into(),
                        mime_type: Some("text/plain".into()),
                        data: Some(b64(b"cloud attachment")),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("orchestrator cloud home create");

    let agent = res.initial_agent.expect("cloud initial agent");
    let att_id = agent["fileBlocks"][0]["attachmentId"]
        .as_str()
        .expect("attachmentId");

    // Cloud home has node_id == None (still starting), so home_route returns
    // None immediately without issuing a home_call for attachment reads.
    let mut info_params = Map::new();
    info_params.insert("workspaceId".into(), json!(res.workspace.id.0));
    info_params.insert("attachmentId".into(), json!(att_id));
    assert!(
        fx.svc
            .home_route("file.getAttachmentInfo", &info_params)
            .await
            .is_none(),
        "cloud home without node must fall back to orchestrator attachment registry"
    );

    let mut read_params = Map::new();
    read_params.insert("workspaceId".into(), json!(res.workspace.id.0));
    read_params.insert("path".into(), json!(".intent/attachments/spec.txt"));
    assert!(
        fx.svc.home_route("file.read", &read_params).await.is_none(),
        "cloud home without node must fall back to orchestrator attachment file"
    );
    assert!(
        remote.home_calls.lock().unwrap().is_empty(),
        "must not block on cloud home boot"
    );

    // Orchestrator answers file.getAttachmentInfo locally with exists: true.
    let info = fx
        .svc
        .file_get_attachment_info(att_id.to_owned())
        .await
        .expect("orchestrator local attachment info");
    assert_eq!(info["exists"], true);
}

#[intent_test_macros::daemon_test]
async fn workspace_create_pull_source_branch_updates_in_place_repo_and_reports_pull_failed() {
    let fx = make_fixture(None, false).await;
    // Create a bare origin remote and push initial commit.
    let bare_dir = crate::test_support::test_tempdir("intentd-atomic-bare-");
    let _bare = git2::Repository::init_bare(bare_dir.path()).expect("init bare");
    let local_repo = git2::Repository::open(&fx.repo_path).expect("open local");
    local_repo
        .remote("origin", &bare_dir.path().to_string_lossy())
        .expect("add origin");
    let push_status = std::process::Command::new("git")
        .args(["push", "-u", "origin", &fx.branch])
        .current_dir(&fx.repo_path)
        .status()
        .expect("git push");
    assert!(push_status.success());

    // Push a new commit from a second clone so local_repo is 1 commit behind.
    let other_dir = crate::test_support::test_tempdir("intentd-atomic-other-");
    let clone_status = std::process::Command::new("git")
        .args([
            "clone",
            &bare_dir.path().to_string_lossy(),
            &other_dir.path().to_string_lossy(),
        ])
        .status()
        .expect("git clone");
    assert!(clone_status.success());
    std::fs::write(other_dir.path().join("pulled.txt"), "from-remote\n").expect("write");
    for args in [
        vec!["config", "user.name", "Tester"],
        vec!["config", "user.email", "tester@example.com"],
        vec!["add", "pulled.txt"],
        vec!["commit", "-m", "feat: upstream commit"],
        vec!["push", "origin", &fx.branch],
    ] {
        let st = std::process::Command::new("git")
            .args(&args)
            .current_dir(other_dir.path())
            .status()
            .expect("git cmd");
        assert!(st.success(), "cmd failed: {args:?}");
    }
    assert!(!fx.repo_path.join("pulled.txt").exists());

    // workspace.create { skipIsolation: true, pullSourceBranch: true } pulls before creating.
    let res = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                branch: Some(fx.branch.clone()),
                skip_isolation: Some(true),
                pull_source_branch: Some(true),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("in-place create with pullSourceBranch");
    assert!(fx.repo_path.join("pulled.txt").exists());
    assert_eq!(res.workspace.branch, fx.branch);

    // A broken remote fails pre-insert with data.code == "pull-failed" and leaves no new workspace.
    let before_count = fx
        .svc
        .store
        .list_workspaces(WorkspaceListFilter::ALL)
        .await
        .expect("list before")
        .len();
    let bad_remote_st = std::process::Command::new("git")
        .args([
            "remote",
            "set-url",
            "origin",
            "/nonexistent/intentd-pull-fail.git",
        ])
        .current_dir(&fx.repo_path)
        .status()
        .expect("set-url");
    assert!(bad_remote_st.success());
    let pull_err = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                branch: Some(fx.branch.clone()),
                skip_isolation: Some(true),
                pull_source_branch: Some(true),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("broken remote must fail pullSourceBranch");
    let Error::RemoteMachine(remote_err) = pull_err else {
        panic!("expected Error::RemoteMachine, got {pull_err:?}");
    };
    let data = &remote_err.data;
    assert_eq!(data["code"], "pull-failed");
    assert!(
        data["detail"].as_str().is_some_and(|s| !s.is_empty()),
        "pull-failed must include detail: {data}"
    );
    let after_count = fx
        .svc
        .store
        .list_workspaces(WorkspaceListFilter::ALL)
        .await
        .expect("list after")
        .len();
    assert_eq!(
        after_count, before_count,
        "pull-failed must not persist a workspace row"
    );

    // Blank/whitespace branch falls back to baseRef when pulling.
    let fix_remote_st = std::process::Command::new("git")
        .args([
            "remote",
            "set-url",
            "origin",
            &bare_dir.path().to_string_lossy(),
        ])
        .current_dir(&fx.repo_path)
        .status()
        .expect("restore origin");
    assert!(fix_remote_st.success());
    std::fs::write(other_dir.path().join("pulled-2.txt"), "from-base-ref\n").expect("write");
    for args in [
        vec!["add", "pulled-2.txt"],
        vec!["commit", "-m", "feat: second upstream commit"],
        vec!["push", "origin", &fx.branch],
    ] {
        let st = std::process::Command::new("git")
            .args(&args)
            .current_dir(other_dir.path())
            .status()
            .expect("git cmd");
        assert!(st.success(), "cmd failed: {args:?}");
    }
    let _res2 = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                branch: Some("   ".into()),
                base_ref: Some(fx.branch.clone()),
                skip_isolation: Some(true),
                pull_source_branch: Some(true),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("blank branch falls back to baseRef for pullSourceBranch");
    assert!(fx.repo_path.join("pulled-2.txt").exists());
}

#[intent_test_macros::daemon_test]
async fn workspace_create_orchestrator_machine_home_short_circuits_local_attachments() {
    let remote = Arc::new(FakeRemote {
        cloud_home: false,
        ..Default::default()
    });
    let fx = make_fixture(Some(remote.clone()), true).await;
    let cache_repo =
        intent_git::repo_cache::cache_root_for(fx.root.path()).join("owner/machine-demo");
    std::fs::create_dir_all(&cache_repo).expect("mkdir cache");
    let branch = seed_repo(&cache_repo);

    let res = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(cache_repo.to_string_lossy().into_owned()),
                base_ref: Some(branch),
                initial_agent: Some(WorkspaceCreateInitialAgent {
                    prompt: Some("Machine home with attachment".into()),
                    placement: Some(AgentPlacement {
                        target: Some(intent_core::placement::PlacementTarget::Remote),
                        ..Default::default()
                    }),
                    attachments: Some(vec![WorkspaceCreateAttachment {
                        kind: WorkspaceCreateAttachmentKind::File,
                        file_name: "spec.txt".into(),
                        mime_type: Some("text/plain".into()),
                        data: Some(b64(b"machine attachment")),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("orchestrator machine home create");

    let agent = res.initial_agent.expect("initial agent");
    let att_id = agent["fileBlocks"][0]["attachmentId"]
        .as_str()
        .expect("attachmentId");
    let home = fx
        .svc
        .store()
        .get_workspace_home(&res.workspace.id)
        .await
        .expect("load workspace home")
        .expect("machine home");
    let node_id = home.node_id.as_deref().expect("attached node_id");

    // Before reconciliation, an attached machine home fails closed and routes
    // attachment reads to the home.
    let mut pre_params = Map::new();
    pre_params.insert("workspaceId".into(), json!(res.workspace.id.0));
    pre_params.insert("path".into(), json!(".intent/attachments/spec.txt"));
    assert!(
        fx.svc.home_route("file.read", &pre_params).await.is_some(),
        "attached machine home must route to home before attachment reconciliation"
    );
    assert_eq!(remote.home_calls.lock().unwrap().len(), 1);
    remote.home_calls.lock().unwrap().clear();

    // Once the attached runner publishes a matching attachmentSnapshot, all
    // read-only attachment calls short-circuit directly to None (local
    // orchestrator copy) with zero home calls.
    fx.svc
        .publish_home_events(
            node_id,
            intent_core::node_link::HomeEvents {
                workspace_id: res.workspace.id.clone(),
                home_id: home.home_id,
                events: vec![intent_core::node_link::HomeEvent {
                    event_type: "file:changed".into(),
                    data: json!({
                        "path": ".intent/attachments",
                        "relativePath": ".intent/attachments",
                        "action": "modify",
                        "attachmentSnapshot": true,
                        "files": {
                            "spec.txt": sha256_hex(b"machine attachment"),
                        },
                    }),
                }],
            },
        )
        .await;

    for method in ["file.read", "file.readChunk", "file.stat", "file.exists"] {
        let mut params = Map::new();
        params.insert("workspaceId".into(), json!(res.workspace.id.0));
        params.insert("path".into(), json!(".intent/attachments/spec.txt"));
        assert!(
            fx.svc.home_route(method, &params).await.is_none(),
            "{method} on reconciled machine home with local attachment must short-circuit to orchestrator"
        );
    }
    let mut info_params = Map::new();
    info_params.insert("workspaceId".into(), json!(res.workspace.id.0));
    info_params.insert("attachmentId".into(), json!(att_id));
    assert!(
        fx.svc
            .home_route("file.getAttachmentInfo", &info_params)
            .await
            .is_none(),
        "file.getAttachmentInfo on reconciled machine home with local attachment must short-circuit to orchestrator"
    );
    assert!(
        remote.home_calls.lock().unwrap().is_empty(),
        "expected zero home calls after reconciliation, got {:?}",
        remote.home_calls.lock().unwrap()
    );
}

#[intent_test_macros::daemon_test]
async fn workspace_create_foreign_principal_cannot_reclaim_or_probe_expired_upload() {
    let fx = make_fixture(None, false).await;
    let payload = b"secret-owner-bytes";
    let sha = sha256_hex(payload);
    let owner_a = Caller::Wire {
        principal_id: PrincipalId("principal-a".into()),
        host_role: HostRole::Owner,
    };
    let owner_b = Caller::Wire {
        principal_id: PrincipalId("principal-b".into()),
        host_role: HostRole::Member,
    };

    let begun = with_caller(
        owner_a.clone(),
        fx.svc.file_workspace_create_upload_begin(
            "secret.bin".into(),
            payload.len() as u64,
            sha,
            None,
        ),
    )
    .await
    .expect("begin upload");
    let upload_id = begun["uploadId"].as_str().expect("uploadId").to_owned();

    // Force the session to look expired by pushing last_activity far in the past.
    if let Some(session) = fx
        .svc
        .attachment_uploads
        .lock()
        .unwrap()
        .get_mut(&upload_id)
    {
        session.last_activity = tokio::time::Instant::now()
            .checked_sub(std::time::Duration::from_secs(3600))
            .unwrap_or_else(tokio::time::Instant::now);
    }

    // Foreign principal must get generic "no workspace-create upload in progress"
    // rather than "expired" and must not reclaim owner_a's session.
    let Err(err) = with_caller(owner_b, fx.svc.workspace_create_upload_claim(&upload_id)).await
    else {
        panic!("foreign principal must not probe expired upload");
    };
    let msg = err.to_string();
    assert!(
        msg.contains("no workspace-create upload in progress"),
        "expected generic unknown-upload error, got: {msg}"
    );
    assert!(
        !msg.contains("expired"),
        "must not leak expiry to foreign principal: {msg}"
    );
}

fn attach_test_manager(svc: &Services) -> Arc<crate::AgentManager> {
    let bus = crate::EventBus::new(svc.store.clone());
    let mgr = Arc::new(crate::AgentManager::new(
        svc.clone(),
        Arc::new(crate::BusEventSink::new(bus)),
        2,
    ));
    svc.attach_agent_manager(&mgr);
    mgr
}

#[intent_test_macros::daemon_test]
async fn workspace_create_failed_import_session_cleans_up_provisioned_worktree_and_branch() {
    let fx = make_fixture(None, false).await;
    let _mgr = attach_test_manager(&fx.svc);
    let branches_before: Vec<String> = {
        let repo = git2::Repository::open(&fx.repo_path).expect("open");
        repo.branches(Some(git2::BranchType::Local))
            .expect("branches")
            .filter_map(|b| {
                b.ok()
                    .and_then(|(br, _)| br.name().ok().flatten().map(str::to_owned))
            })
            .collect()
    };

    // Preflight passes (`auggie` points to `/bin/sh` and AgentManager is
    // attached), so git worktree + auto-generated branch are provisioned before
    // `run_import_session_adapter` fails — cleanup must leave zero orphans.
    let err = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                base_ref: Some(fx.branch.clone()),
                import_session: Some(Box::new(WorkspaceCreateImportSession {
                    provider: "auggie".into(),
                    session_id: "00000000-0000-0000-0000-000000000000".into(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("failed adapter import must fail workspace.create");
    let _ = err;

    assert_nothing_created(&fx).await;

    // No worktree registration or auto-generated branch left behind in source repo.
    let repo = git2::Repository::open(&fx.repo_path).expect("open");
    assert!(
        repo.worktrees().expect("worktrees").is_empty(),
        "failed importSession must prune provisioned worktree registration"
    );
    let branches_after: Vec<String> = repo
        .branches(Some(git2::BranchType::Local))
        .expect("branches")
        .filter_map(|b| {
            b.ok()
                .and_then(|(br, _)| br.name().ok().flatten().map(str::to_owned))
        })
        .collect();
    assert_eq!(
        branches_after, branches_before,
        "failed importSession must delete auto-generated branch"
    );

    // No leftover workspace directories under workspaces_root.
    let entries: Vec<_> = std::fs::read_dir(fx.root.path())
        .expect("read_dir")
        .filter_map(std::result::Result::ok)
        .collect();
    assert!(
        entries.is_empty(),
        "failed importSession must remove provisioned workspace dir, found: {entries:?}"
    );
}

#[intent_test_macros::daemon_test]
async fn workspace_create_failed_import_session_preserves_caller_supplied_worktree_path() {
    let fx = make_fixture(None, false).await;
    let _mgr = attach_test_manager(&fx.svc);

    // Caller supplies a pre-existing checkout directory with uncommitted work.
    let existing_dir = crate::test_support::test_tempdir("intentd-atomic-existing-wt-");
    let _branch = seed_repo(existing_dir.path());
    let uncommitted = existing_dir.path().join("UNCOMMITTED.txt");
    std::fs::write(&uncommitted, b"do not delete my uncommitted edits\n")
        .expect("write uncommitted file");

    let err = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                worktree_path: Some(existing_dir.path().to_string_lossy().into_owned()),
                base_ref: Some(fx.branch.clone()),
                import_session: Some(Box::new(WorkspaceCreateImportSession {
                    provider: "auggie".into(),
                    session_id: "00000000-0000-0000-0000-000000000000".into(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("failed adapter import must fail workspace.create");
    let _ = err;

    assert_nothing_created(&fx).await;
    assert!(
        existing_dir.path().is_dir(),
        "caller-supplied worktreePath must never be deleted on failed importSession"
    );
    assert_eq!(
        std::fs::read(&uncommitted).expect("uncommitted file must remain intact"),
        b"do not delete my uncommitted edits\n"
    );
}

#[intent_test_macros::daemon_test]
async fn workspace_create_rejects_mixed_existing_image_refs_and_new_image_attachments_over_cap() {
    let fx = make_fixture(None, false).await;

    // Seed an existing workspace with a 20 MiB registered image attachment.
    let existing = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                base_ref: Some(fx.branch.clone()),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("seed workspace");

    let twenty_mib = 20 * 1024 * 1024_usize;
    let fifteen_mib = 15 * 1024 * 1024_usize;
    let tmp = crate::test_support::test_tempdir("intentd-atomic-img-cap-");
    let existing_img = tmp.path().join("existing.png");
    let new_img = tmp.path().join("new.png");
    std::fs::File::create(&existing_img)
        .expect("create 20MiB")
        .set_len(twenty_mib as u64)
        .expect("set_len 20MiB");
    std::fs::File::create(&new_img)
        .expect("create 15MiB")
        .set_len(fifteen_mib as u64)
        .expect("set_len 15MiB");

    let placed = fx
        .svc
        .file_place_attachment(
            existing.workspace.id.clone(),
            "existing.png".into(),
            None,
            Some(existing_img.to_string_lossy().into_owned()),
            Some("image/png".into()),
            None,
        )
        .await
        .expect("place 20MiB image");
    let existing_att_id = placed["attachmentId"].as_str().expect("attachmentId");
    let existing_blocks = json!([{
        "type": "image",
        "attachmentId": existing_att_id,
        "mimeType": "image/png",
    }]);

    let before_count = fx
        .store
        .list_workspaces(WorkspaceListFilter::ALL)
        .await
        .expect("list before")
        .len();

    // 1. initialAgent: 20 MiB ref + 15 MiB attachment = 35 MiB > 30 MiB cap -> -32602 pre-side-effect.
    let err_initial = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                base_ref: Some(fx.branch.clone()),
                initial_agent: Some(WorkspaceCreateInitialAgent {
                    prompt: Some("Mixed images".into()),
                    image_blocks: Some(existing_blocks.clone()),
                    attachments: Some(vec![WorkspaceCreateAttachment {
                        kind: WorkspaceCreateAttachmentKind::Image,
                        file_name: "new.png".into(),
                        mime_type: Some("image/png".into()),
                        source_path: Some(new_img.to_string_lossy().into_owned()),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("mixed initialAgent images exceeding 30 MiB must fail");
    assert_eq!(err_initial.code(), -32602, "{err_initial:?}");

    // 2. importSession: same 20 MiB ref + 15 MiB attachment -> -32602 pre-side-effect.
    let _mgr = attach_test_manager(&fx.svc);
    let err_import = fx
        .svc
        .create_workspace(
            WorkspaceCreate {
                repository_path: Some(fx.repo_path.to_string_lossy().into_owned()),
                base_ref: Some(fx.branch.clone()),
                import_session: Some(Box::new(WorkspaceCreateImportSession {
                    provider: "auggie".into(),
                    session_id: "00000000-0000-0000-0000-000000000000".into(),
                    image_blocks: Some(existing_blocks),
                    attachments: Some(vec![WorkspaceCreateAttachment {
                        kind: WorkspaceCreateAttachmentKind::Image,
                        file_name: "new.png".into(),
                        mime_type: Some("image/png".into()),
                        source_path: Some(new_img.to_string_lossy().into_owned()),
                        ..Default::default()
                    }]),
                    ..Default::default()
                })),
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("mixed importSession images exceeding 30 MiB must fail");
    assert_eq!(err_import.code(), -32602, "{err_import:?}");

    let after_count = fx
        .store
        .list_workspaces(WorkspaceListFilter::ALL)
        .await
        .expect("list after")
        .len();
    assert_eq!(
        after_count, before_count,
        "mixed image cap rejection must not persist any workspace"
    );
}
