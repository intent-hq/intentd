use super::*;

#[test]
fn file_git_and_search_calls_are_routed_but_hub_and_upload_calls_are_not() {
    for method in [
        "file.write",
        "file.read",
        "git.status",
        "git.agentCommit",
        "git.pull",
        "git.fetch",
        "file-tracking.getChanges",
        "search.inFiles",
        "file.getAttachmentInfo",
        "host.exec",
    ] {
        assert!(routed(method), "{method}");
    }
    for method in [
        "git.push",
        "git.clone",
        "git.getConfig",
        "git.getRemoteUrl",
        "git.removeLockFile",
        "file.placeAttachment",
        "file.attachmentUpload.begin",
        "file.attachmentUpload.chunk",
        "file.attachmentUpload.commit",
        "file.attachmentUpload.abort",
        "host.execStream",
        "terminal.create",
    ] {
        assert!(!routed(method), "{method}");
    }
}

#[test]
fn absolute_paths_under_the_worktree_become_checkout_paths() {
    let dir = tempfile::tempdir().unwrap();
    let worktree = dir.path().join("work");
    std::fs::create_dir_all(worktree.join("src")).unwrap();
    let abs = |rel: &str| worktree.join(rel).to_string_lossy().into_owned();
    assert_eq!(
        checkout_relative(&worktree, "src/a.rs").as_deref(),
        Some("src/a.rs")
    );
    assert_eq!(
        checkout_relative(&worktree, &abs("src/a.rs")).as_deref(),
        Some("src/a.rs")
    );
    // A file that does not exist yet (a write makes it).
    assert_eq!(
        checkout_relative(&worktree, &abs("new/deeper/b.txt")).as_deref(),
        Some("new/deeper/b.txt")
    );
    assert_eq!(
        checkout_relative(&worktree, &worktree.to_string_lossy()).as_deref(),
        Some("")
    );
    // Elsewhere, a sibling sharing the prefix, or climbing out.
    assert_eq!(checkout_relative(&worktree, "/etc/passwd"), None);
    let sibling = dir.path().join("work2").join("x");
    assert_eq!(
        checkout_relative(&worktree, &sibling.to_string_lossy()),
        None
    );
    assert_eq!(checkout_relative(&worktree, &abs("src/../../x")), None);
}

#[cfg(unix)]
#[test]
fn a_worktree_reached_through_a_link_maps_too() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    std::fs::create_dir_all(real.join("src")).unwrap();
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let through_link = link.join("src").join("a.rs");
    assert_eq!(
        checkout_relative(&real, &through_link.to_string_lossy()).as_deref(),
        Some("src/a.rs")
    );
    let real_path = real.join("src").join("a.rs");
    assert_eq!(
        checkout_relative(&link, &real_path.to_string_lossy()).as_deref(),
        Some("src/a.rs")
    );
}

#[test]
fn params_are_mapped_and_outside_paths_refused() {
    let dir = tempfile::tempdir().unwrap();
    let worktree = dir.path().join("work");
    std::fs::create_dir_all(&worktree).unwrap();
    let abs = |rel: &str| worktree.join(rel).to_string_lossy().into_owned();
    let params = json!({
        "workspaceId": "ws",
        "path": abs("a.txt"),
        "oldPath": "b.txt",
        "paths": [abs("c.txt"), "d.txt"],
        "files": format!("{}, e.txt", abs("f.txt")),
        "repoPath": abs(""),
        "content": abs("not/a/path/param"),
    });
    let Value::Object(params) = params else {
        unreachable!()
    };
    let mapped = home_params(&worktree, params).unwrap();
    assert_eq!(mapped["path"], "a.txt");
    assert_eq!(mapped["oldPath"], "b.txt");
    assert_eq!(mapped["paths"], json!(["c.txt", "d.txt"]));
    assert_eq!(mapped["files"], "f.txt,e.txt");
    assert_eq!(mapped["repoPath"], "");
    assert_eq!(
        mapped["content"],
        abs("not/a/path/param"),
        "contents are left alone"
    );
    assert_eq!(mapped["workspaceId"], "ws");

    for (param, value) in [
        ("path", json!("/etc/passwd")),
        ("paths", json!(["ok.txt", "/etc/passwd"])),
        ("files", json!("ok.txt,/etc/passwd")),
        ("filePath", json!("/tmp/elsewhere")),
    ] {
        let mut params = Map::new();
        params.insert(param.to_owned(), value);
        let error = home_params(&worktree, params).unwrap_err();
        assert!(
            matches!(&error, Error::InvalidParams(message) if message.contains("outside the workspace's checkout")),
            "{param}: {error:?}"
        );
    }
}

#[test]
fn a_path_based_call_for_another_repository_runs_here() {
    let dir = tempfile::tempdir().unwrap();
    let worktree = dir.path().join("work");
    std::fs::create_dir_all(&worktree).unwrap();
    let with = |repo: Option<&str>| {
        let mut params = Map::new();
        if let Some(repo) = repo {
            params.insert("repoPath".into(), json!(repo));
        }
        params
    };
    assert!(names_checkout(
        &worktree,
        &with(Some(&worktree.to_string_lossy()))
    ));
    assert!(names_checkout(&worktree, &with(None)));
    assert!(!names_checkout(&worktree, &with(Some("/some/other/repo"))));
    assert!(!names_checkout(&worktree, &with(Some("relative"))));
}

#[tokio::test]
async fn payload_pieces_cover_the_bytes_in_order() {
    let bytes: Vec<u8> = (0..(HOME_PIECE_BYTES * 2 + 17))
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("payload.bin");
    std::fs::write(&file, &bytes).unwrap();
    let expected = sha2::Sha256::digest(&bytes)
        .iter()
        .fold(String::new(), |mut hex, b| {
            use std::fmt::Write as _;
            let _ = write!(hex, "{b:02x}");
            hex
        });
    for source in [
        crate::file_ops::AttachmentSource::Bytes(&bytes),
        crate::file_ops::AttachmentSource::CopyFrom(&file),
    ] {
        let payload = Payload::open(&source).await.unwrap();
        assert_eq!(payload.size, bytes.len() as u64);
        let mut joined = Vec::new();
        for seq in 0..3 {
            let piece = payload.piece(seq).await.unwrap();
            assert!(piece.len() <= HOME_PIECE_BYTES);
            joined.extend(piece);
        }
        assert_eq!(joined, bytes);
        assert_eq!(payload.sha256().await.unwrap(), expected);
    }
    let missing = dir.path().join("missing.bin");
    let source = crate::file_ops::AttachmentSource::CopyFrom(&missing);
    assert!(matches!(
        Payload::open(&source).await,
        Err(Error::InvalidParams(message)) if message.contains("does not exist")
    ));
}

/// A home whose searches run until they are dropped (the connector then
/// sends `homeCallCancel`), or that answers every call with `reply`.
struct SearchingHome {
    reply: Option<Value>,
    sent: std::sync::Mutex<Vec<(String, Map<String, Value>)>>,
    started: tokio::sync::Notify,
    dropped: std::sync::atomic::AtomicUsize,
}

/// Counts a home call dropped before it answered.
struct Dropped<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for Dropped<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Lets [`SearchingHome`] be the services' port while the test keeps it.
struct Port(std::sync::Arc<SearchingHome>);

impl crate::feature_ports::RemoteLaunchPort for Port {
    fn placements<'a>(
        &'a self,
        svc: &'a Services,
    ) -> intent_core::BoxFuture<'a, Result<intent_core::placement::PlatformAvailability>> {
        crate::feature_ports::UnavailableRemoteLaunch.placements(svc)
    }
    fn placement_help<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        render: intent_core::machine_selection::PlacementHelpRenderer,
    ) -> intent_core::BoxFuture<'a, Option<String>> {
        crate::feature_ports::UnavailableRemoteLaunch.placement_help(svc, workspace_id, render)
    }
    fn admit<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        placement: &'a intent_core::placement::AgentPlacement,
        needs: &'a intent_core::remote_launch::RemoteLaunchNeeds,
    ) -> intent_core::BoxFuture<'a, Result<intent_core::remote_launch::RemotePlacementView>> {
        crate::feature_ports::UnavailableRemoteLaunch.admit(svc, workspace_id, placement, needs)
    }
    fn launch<'a>(
        &'a self,
        svc: &'a Services,
        request: intent_core::remote_launch::RemoteLaunchRequest,
    ) -> intent_core::BoxFuture<'a, Result<()>> {
        crate::feature_ports::UnavailableRemoteLaunch.launch(svc, request)
    }
    fn runtime<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a intent_core::AgentId,
    ) -> intent_core::BoxFuture<'a, Result<std::sync::Arc<crate::feature_ports::RemoteRuntime>>>
    {
        crate::feature_ports::UnavailableRemoteLaunch.runtime(svc, agent_id)
    }
    fn home_call<'a>(
        &'a self,
        _svc: &'a Services,
        _home: &'a WorkspaceHome,
        _workspace_id: &'a WorkspaceId,
        method: &'a str,
        params: Map<String, Value>,
        _timeout: Duration,
    ) -> intent_core::BoxFuture<
        'a,
        Result<std::result::Result<Value, intent_core::node_link::HomeCallError>>,
    > {
        let home = &self.0;
        lock_sent(home).push((method.to_owned(), params));
        Box::pin(async move {
            if let Some(reply) = home.reply.clone() {
                return Ok(Ok(reply));
            }
            let _dropped = Dropped(&home.dropped);
            home.started.notify_one();
            std::future::pending().await
        })
    }
}

fn lock_sent(home: &SearchingHome) -> std::sync::MutexGuard<'_, Vec<(String, Map<String, Value>)>> {
    home.sent.lock().unwrap()
}

struct HomeHarness {
    dir: tempfile::TempDir,
    services: Services,
    bus: crate::EventBus,
    home: std::sync::Arc<SearchingHome>,
    ws: WorkspaceId,
    home_id: intent_core::HomeId,
}

/// An orchestrator with one workspace whose home is on a machine.
async fn home_harness(reply: Option<Value>) -> HomeHarness {
    let dir = crate::test_support::test_tempdir("home-search-cancel");
    let worktree = dir.path().join("work");
    std::fs::create_dir_all(&worktree).unwrap();
    let store = intent_store::Store::open(&dir.path().join("state.db"))
        .await
        .unwrap();
    let ws = WorkspaceId::new();
    let home_id = intent_core::HomeId::new();
    let now = intent_core::now_iso();
    store
        .insert_workspace(&intent_core::Workspace {
            id: ws.clone(),
            title: "WS".into(),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now.clone(),
            worktree_path: Some(worktree.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .await
        .unwrap();
    store
        .set_workspace_home(
            &ws,
            &WorkspaceHome {
                home_id: home_id.clone(),
                node_id: Some("node-1".into()),
                cloud_machine_id: None,
                name: "Machine".into(),
                state: intent_core::HomeState::Attached,
                since: now,
                last_backup_at: None,
                backup_warning: false,
                setup: None,
            },
        )
        .await
        .unwrap();
    let home = std::sync::Arc::new(SearchingHome {
        reply,
        sent: std::sync::Mutex::default(),
        started: tokio::sync::Notify::new(),
        dropped: std::sync::atomic::AtomicUsize::new(0),
    });
    let bus = crate::EventBus::new(store.clone());
    let services = Services::new_isolated(store)
        .with_event_bus(bus.clone())
        .with_orchestrator_mode(true)
        .with_remote_launch_port(std::sync::Arc::new(Port(home.clone())));
    assert!(services.workspace_homes());
    HomeHarness {
        dir,
        services,
        bus,
        home,
        ws,
        home_id,
    }
}

/// `search.cancel` ends a search running on the home: the call to the home
/// is dropped (the connector then sends `homeCallCancel`), and the client
/// gets an empty result at once, as a local search cancelled early does.
#[intent_test_macros::daemon_test]
async fn search_cancel_ends_a_search_running_on_the_home() {
    use intent_core::WorkspaceApi as _;
    let h = home_harness(None).await;
    for (n, (method, query, results)) in [
        ("search.inFiles", "query", "matches"),
        ("search.fileNames", "pattern", "files"),
        ("search.codebase", "query", "matches"),
    ]
    .into_iter()
    .enumerate()
    {
        let request_id = format!("srch-home-{n}");
        let params = json!({
            "workspaceId": h.ws.as_str(),
            query: "needle",
            "requestId": request_id,
        });
        let services = h.services.clone();
        let started = h.home.started.notified();
        let search = tokio::spawn(intent_core::with_caller(
            intent_core::Caller::Daemon,
            async move {
                services
                    .home_route(method, params.as_object().unwrap())
                    .await
            },
        ));
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            started,
        )
        .await
        .expect("the search reached the home");
        assert_eq!(
            lock_sent(&h.home).last().unwrap().1["requestId"],
            json!(request_id),
            "{method}: the home searches under the client's id"
        );
        h.services.search_cancel(request_id.clone()).await.unwrap();
        let ended = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            search,
        )
        .await
        .unwrap_or_else(|_| panic!("{method}: search.cancel did not end the home search"))
        .unwrap()
        .expect("routed")
        .expect("an empty result");
        assert_eq!(ended["requestId"], json!(request_id), "{method}: {ended}");
        assert_eq!(ended[results], json!([]), "{method}: {ended}");
        assert_eq!(
            h.home.dropped.load(std::sync::atomic::Ordering::SeqCst),
            n + 1,
            "{method}: the home call was cancelled"
        );
    }
}

#[test]
fn an_exec_stream_cwd_maps_like_a_terminal_cwd() {
    let dir = tempfile::tempdir().unwrap();
    let worktree = dir.path().join("work");
    std::fs::create_dir_all(worktree.join("sub")).unwrap();
    let under = worktree.join("sub");
    assert_eq!(
        exec_cwd(&worktree, &under.to_string_lossy()).unwrap(),
        Some("sub".to_owned())
    );
    assert_eq!(exec_cwd(&worktree, "sub").unwrap(), Some("sub".to_owned()));
    assert_eq!(exec_cwd(&worktree, ".").unwrap(), None);
    assert_eq!(
        exec_cwd(&worktree, &worktree.to_string_lossy()).unwrap(),
        None
    );
    for refused in ["/etc", "../elsewhere", "sub/../../x"] {
        assert!(
            matches!(exec_cwd(&worktree, refused), Err(Error::InvalidParams(_))),
            "{refused}"
        );
    }
}

/// A search without a `requestId` gets one here, so the home searches
/// under the id the reply names.
#[intent_test_macros::daemon_test]
async fn a_home_search_without_an_id_gets_one() {
    let h = home_harness(Some(json!({ "matches": [], "truncated": false }))).await;
    let params = json!({ "workspaceId": h.ws.as_str(), "query": "needle" });
    h.services
        .home_route("search.inFiles", params.as_object().unwrap())
        .await
        .expect("routed")
        .expect("found");
    let sent = lock_sent(&h.home).last().unwrap().1.clone();
    assert!(
        sent["requestId"]
            .as_str()
            .is_some_and(|id| id.starts_with("srch-")),
        "{sent:?}"
    );
}

/// More matches than a reply carries stream from here; `search.cancel`
/// stops that stream too.
#[intent_test_macros::daemon_test]
async fn search_cancel_stops_a_home_search_streaming_from_here() {
    use intent_core::WorkspaceApi as _;
    // Enough matches that the stream (a batch every 20 ms) outlasts the
    // cancel by seconds, also on a slow runner.
    let matches: Vec<Value> = (0..3000)
        .map(|i| json!({ "file": format!("n{i}.txt"), "line": 1, "preview": "needle" }))
        .collect();
    let h = home_harness(Some(
        json!({ "requestId": "srch-home-stream", "matches": matches }),
    ))
    .await;
    let mut sub = h.bus.subscribe(crate::SubscriptionFilter {
        event_types: vec!["search:*".to_string()],
        workspace_id: Some(h.ws.as_str().to_owned()),
        ..Default::default()
    });
    let params = json!({
        "workspaceId": h.ws.as_str(),
        "query": "needle",
        "requestId": "srch-home-stream",
    });
    let ack = h
        .services
        .home_route("search.codebase", params.as_object().unwrap())
        .await
        .expect("routed")
        .expect("found");
    assert_eq!(ack["matches"], json!([]), "{ack}");
    assert_eq!(next_event(&mut sub).await["type"], "search:result");
    h.services
        .search_cancel("srch-home-stream".into())
        .await
        .unwrap();
    let done = loop {
        let event = next_event(&mut sub).await;
        if event["type"] == "search:done" {
            break event;
        }
    };
    assert_eq!(done["data"]["truncated"], true, "{done}");
    assert!(done["data"]["total"].as_u64().unwrap() < 3000, "{done}");
}

async fn next_event(sub: &mut crate::Subscription) -> Value {
    let batch = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("event delivered")
    .expect("subscription open");
    serde_json::to_value(&batch[0]).unwrap()
}

#[test]
fn a_routed_exec_waits_past_its_own_timeout() {
    let params = |value: Value| value.as_object().cloned().unwrap();
    assert_eq!(
        call_timeout("host.exec", &params(json!({ "timeoutMs": 2_000 }))),
        Duration::from_secs(2) + EXEC_REPLY_MARGIN
    );
    // Capped as a local exec caps it.
    assert_eq!(
        call_timeout("host.exec", &params(json!({ "timeoutMs": u64::MAX }))),
        Duration::from_millis(crate::host_exec::MAX_TIMEOUT_MS) + EXEC_REPLY_MARGIN
    );
    assert_eq!(call_timeout("host.exec", &Map::new()), EXEC_UNBOUNDED);
    assert_eq!(
        call_timeout("file.read", &Map::new()),
        Duration::from_secs(60)
    );
}

#[test]
fn a_home_error_keeps_its_data_code() {
    use intent_core::node_link::HomeCallError;
    let unknown = home_error_with_data(HomeCallError {
        code: -32603,
        message: "node-home-unknown: gone".into(),
        data: Some(json!({ "code": "node-home-unknown" })),
    });
    assert_eq!(unknown.code(), -32603);
    match unknown {
        Error::RemoteMachine(failure) => assert_eq!(failure.data["code"], "node-home-unknown"),
        other => panic!("{other:?}"),
    }
    let invalid = home_error_with_data(HomeCallError {
        code: -32602,
        message: "bad".into(),
        data: Some(json!({ "code": "invalid-params" })),
    });
    assert_eq!(invalid.code(), -32602);
    assert!(matches!(
        home_error_with_data(HomeCallError {
            code: -32603,
            message: "plain".into(),
            data: None,
        }),
        Error::Internal(_)
    ));
}

#[test]
fn an_older_machine_refusing_the_root_id_reads_as_home_root_unsupported() {
    let unknown = || HomeCallError {
        code: -32602,
        message: "Invalid params: Unknown git root: root-1".to_owned(),
        data: None,
    };
    let mapped = older_machine_root(unknown(), true);
    assert_eq!(mapped.code, -32602);
    assert!(
        mapped.message.starts_with(HOME_ROOT_UNSUPPORTED),
        "{mapped:?}"
    );
    assert_eq!(mapped.data, Some(json!({ "code": HOME_ROOT_UNSUPPORTED })));
    // Without a root in the call, or for another error, the home's stands.
    assert_eq!(older_machine_root(unknown(), false), unknown());
    let other = HomeCallError {
        code: -32603,
        message: "Unknown git root".to_owned(),
        data: None,
    };
    assert_eq!(older_machine_root(other.clone(), true), other);
}

fn obj_params(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(map) => map,
        _ => Map::new(),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    sha2::Sha256::digest(bytes)
        .iter()
        .fold(String::with_capacity(64), |mut hex, b| {
            use std::fmt::Write as _;
            let _ = write!(hex, "{b:02x}");
            hex
        })
}

async fn send_attachment_snapshot(h: &HomeHarness, files: &[(&str, &[u8])]) {
    use intent_core::node_link::{HomeEvent, HomeEvents};

    let mut map = Map::new();
    for (name, bytes) in files {
        map.insert((*name).to_owned(), Value::String(sha256_hex(bytes)));
    }
    h.services
        .publish_home_events(
            "node-1",
            HomeEvents {
                workspace_id: h.ws.clone(),
                home_id: h.home_id.clone(),
                events: vec![HomeEvent {
                    event_type: "file:changed".into(),
                    data: json!({
                        "path": crate::file_ops::ATTACHMENTS_DIR,
                        "relativePath": crate::file_ops::ATTACHMENTS_DIR,
                        "action": "modify",
                        "attachmentSnapshot": true,
                        "files": Value::Object(map),
                    }),
                }],
            },
        )
        .await;
}

#[intent_test_macros::daemon_test]
async fn attached_machine_home_short_circuits_local_attachment_reads_without_home_calls() {
    let h = home_harness(Some(json!({ "from": "home" }))).await;
    let worktree = h.dir.path().join("work");
    let att_dir = worktree.join(crate::file_ops::ATTACHMENTS_DIR);
    std::fs::create_dir_all(&att_dir).unwrap();
    std::fs::write(att_dir.join("shot.png"), b"png-bytes").unwrap();
    h.services
        .store()
        .insert_attachment(&intent_store::AttachmentRecord {
            id: "att-1".into(),
            workspace_id: h.ws.clone(),
            file_name: "shot.png".into(),
            mime_type: Some("image/png".into()),
            size: 9,
            uploaded_at: intent_core::now_iso(),
            stored_path: ".intent/attachments/shot.png".into(),
            object_key: None,
            sha256: None,
        })
        .await
        .unwrap();

    // Default-closed before runner reconciliation: attached home reads route to home.
    let pre_check = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/shot.png",
    }));
    assert!(
        h.services
            .home_route("file.readChunk", &pre_check)
            .await
            .is_some(),
        "attached home must fail closed before attachment reconciliation"
    );
    assert_eq!(lock_sent(&h.home).len(), 1);
    lock_sent(&h.home).clear();

    // Once the runner reconciles its matching inventory, all read-only lookups short-circuit.
    send_attachment_snapshot(&h, &[("shot.png", b"png-bytes")]).await;

    for method in ["file.read", "file.readChunk", "file.stat", "file.exists"] {
        let p = obj_params(json!({
            "workspaceId": h.ws.as_str(),
            "path": ".intent/attachments/shot.png",
        }));
        assert!(
            h.services.home_route(method, &p).await.is_none(),
            "{method} should short-circuit to orchestrator's local attachment copy"
        );
    }
    let info_params = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "attachmentId": "att-1",
    }));
    assert!(
        h.services
            .home_route("file.getAttachmentInfo", &info_params)
            .await
            .is_none(),
        "file.getAttachmentInfo should short-circuit when DB row and reconciled local file exist"
    );
    assert!(
        lock_sent(&h.home).is_empty(),
        "expected no home_calls for reconciled locally held attachments"
    );

    // Non-attachment files still route to the attached runner.
    let regular = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": "src/shot.png",
    }));
    let routed = h.services.home_route("file.readChunk", &regular).await;
    assert!(
        routed.is_some(),
        "regular workspace file must route to home"
    );
    assert_eq!(lock_sent(&h.home).len(), 1);
}

#[intent_test_macros::daemon_test]
async fn attachment_short_circuit_respects_git_root_id_and_missing_local_file() {
    let h = home_harness(Some(json!({ "from": "home" }))).await;
    let worktree = h.dir.path().join("work");
    let att_dir = worktree.join(crate::file_ops::ATTACHMENTS_DIR);
    std::fs::create_dir_all(&att_dir).unwrap();
    std::fs::write(att_dir.join("shot.png"), b"png-bytes").unwrap();
    send_attachment_snapshot(&h, &[("shot.png", b"png-bytes")]).await;

    // Register a secondary git root inside the worktree.
    let sub_root = worktree.join("sub");
    std::fs::create_dir_all(&sub_root).unwrap();
    let git_root_id = intent_core::WorkspaceGitRootId::from("root-sub");
    h.services
        .store()
        .upsert_workspace_git_root(&intent_core::WorkspaceGitRoot {
            id: git_root_id.clone(),
            workspace_id: h.ws.clone(),
            path: sub_root.to_string_lossy().into_owned(),
            source: intent_core::WorkspaceGitRootSource::Agent,
            repo_owner: None,
            repo_name: None,
            registered_by_agent_ids: Vec::new(),
            registered_commit_sha: None,
            pr_number: None,
            pr_url: None,
            pr_status: None,
            pull_requests: None,
            created_at: intent_core::now_iso(),
            updated_at: intent_core::now_iso(),
        })
        .await
        .unwrap();

    // A read targeting a secondary gitRootId must NOT read the primary checkout's copy.
    let scoped = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/shot.png",
        "gitRootId": git_root_id.0,
    }));
    assert!(
        h.services
            .home_route("file.readChunk", &scoped)
            .await
            .is_some(),
        "gitRootId read must route to home"
    );
    assert_eq!(lock_sent(&h.home).len(), 1);

    // An attachment DB row whose local disk copy is absent must route to home
    // so we never falsely answer `exists: false` when the runner still holds it.
    h.services
        .store()
        .insert_attachment(&intent_store::AttachmentRecord {
            id: "att-missing-disk".into(),
            workspace_id: h.ws.clone(),
            file_name: "ghost.png".into(),
            mime_type: Some("image/png".into()),
            size: 12,
            uploaded_at: intent_core::now_iso(),
            stored_path: ".intent/attachments/ghost.png".into(),
            object_key: None,
            sha256: None,
        })
        .await
        .unwrap();
    let info_missing = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "attachmentId": "att-missing-disk",
    }));
    assert!(
        h.services
            .home_route("file.getAttachmentInfo", &info_missing)
            .await
            .is_some(),
        "file.getAttachmentInfo must route to home when local disk copy is absent"
    );
    assert_eq!(lock_sent(&h.home).len(), 2);
}

#[intent_test_macros::daemon_test]
async fn home_attachment_mutations_evict_orchestrator_local_copy() {
    let h = home_harness(Some(json!({ "ok": true }))).await;
    let worktree = h.dir.path().join("work");
    let att_dir = worktree.join(crate::file_ops::ATTACHMENTS_DIR);
    std::fs::create_dir_all(&att_dir).unwrap();

    // 1. file.delete evicts the orchestrator's local copy.
    let deleted_path = att_dir.join("deleted.png");
    std::fs::write(&deleted_path, b"old-bytes").unwrap();
    let del_params = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/deleted.png",
    }));
    assert!(h
        .services
        .home_route("file.delete", &del_params)
        .await
        .expect("routed")
        .is_ok());
    assert!(
        !deleted_path.exists(),
        "local copy must be removed after home delete"
    );
    assert!(
        h.services
            .home_route("file.readChunk", &del_params)
            .await
            .is_some(),
        "read after home delete must not short-circuit to removed local copy"
    );

    // 2. file.write evicts the orchestrator's stale local copy.
    let written_path = att_dir.join("overwritten.png");
    std::fs::write(&written_path, b"stale-bytes").unwrap();
    let write_params = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/overwritten.png",
        "content": "new-bytes",
    }));
    assert!(h
        .services
        .home_route("file.write", &write_params)
        .await
        .expect("routed")
        .is_ok());
    assert!(
        !written_path.exists(),
        "stale local copy must be removed after home write"
    );

    // 3. file.rename evicts both oldPath and newPath local copies.
    let old_path = att_dir.join("before.png");
    let new_path = att_dir.join("after.png");
    std::fs::write(&old_path, b"before").unwrap();
    std::fs::write(&new_path, b"after").unwrap();
    let rename_params = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "oldPath": ".intent/attachments/before.png",
        "newPath": ".intent/attachments/after.png",
    }));
    assert!(h
        .services
        .home_route("file.rename", &rename_params)
        .await
        .expect("routed")
        .is_ok());
    assert!(
        !old_path.exists(),
        "oldPath local copy must be removed after home rename"
    );
    assert!(
        !new_path.exists(),
        "newPath local copy must be removed after home rename"
    );

    // 4. Leading `./` normalizes for both short-circuit reads and mutation eviction.
    let dot_path = att_dir.join("dot.png");
    std::fs::write(&dot_path, b"dot-bytes").unwrap();
    send_attachment_snapshot(&h, &[("dot.png", b"dot-bytes")]).await;
    let dot_read = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": "./.intent/attachments/dot.png",
    }));
    assert!(
        h.services
            .home_route("file.readChunk", &dot_read)
            .await
            .is_none(),
        "leading ./ attachment path should short-circuit"
    );
    assert!(h
        .services
        .home_route("file.delete", &dot_read)
        .await
        .expect("routed")
        .is_ok());
    assert!(
        !dot_path.exists(),
        "leading ./ attachment path must evict local copy on delete"
    );

    // 5. file.delete/write/rename ignore gitRootId on the home, so eviction must
    // still run even when gitRootId is passed.
    let sub_root = worktree.join("sub");
    std::fs::create_dir_all(&sub_root).unwrap();
    let git_root_id = intent_core::WorkspaceGitRootId::from("root-sub-evict");
    h.services
        .store()
        .upsert_workspace_git_root(&intent_core::WorkspaceGitRoot {
            id: git_root_id.clone(),
            workspace_id: h.ws.clone(),
            path: sub_root.to_string_lossy().into_owned(),
            source: intent_core::WorkspaceGitRootSource::Agent,
            repo_owner: None,
            repo_name: None,
            registered_by_agent_ids: Vec::new(),
            registered_commit_sha: None,
            pr_number: None,
            pr_url: None,
            pr_status: None,
            pull_requests: None,
            created_at: intent_core::now_iso(),
            updated_at: intent_core::now_iso(),
        })
        .await
        .unwrap();
    let rooted_path = att_dir.join("with-root.png");
    std::fs::write(&rooted_path, b"bytes").unwrap();
    let rooted_del = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/with-root.png",
        "gitRootId": git_root_id.0,
    }));
    assert!(h
        .services
        .home_route("file.delete", &rooted_del)
        .await
        .expect("routed")
        .is_ok());
    assert!(
        !rooted_path.exists(),
        "eviction must still run when gitRootId is present on file.delete"
    );

    // 6. Directory rename of `.intent/attachments` (or `.intent`) evicts all mirrored attachments.
    std::fs::write(att_dir.join("dir-a.png"), b"a").unwrap();
    std::fs::write(att_dir.join("dir-b.png"), b"b").unwrap();
    let dir_rename = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "oldPath": ".intent/attachments",
        "newPath": ".intent/attachments-backup",
    }));
    assert!(h
        .services
        .home_route("file.rename", &dir_rename)
        .await
        .expect("routed")
        .is_ok());
    assert!(
        !att_dir.exists(),
        "renaming .intent/attachments must evict the local mirror directory"
    );
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn attachment_short_circuit_rejects_symlinks() {
    use std::os::unix::fs::symlink;

    let h = home_harness(Some(json!({ "from": "home" }))).await;
    let worktree = h.dir.path().join("work");
    let att_dir = worktree.join(crate::file_ops::ATTACHMENTS_DIR);
    std::fs::create_dir_all(&att_dir).unwrap();
    let real_file = worktree.join("secret.txt");
    std::fs::write(&real_file, b"secret").unwrap();
    // Reconcile while a regular file is present, then swap it for a symlink
    // to prove the read path itself rejects symlinks even when marked fresh.
    std::fs::write(att_dir.join("link.png"), b"secret").unwrap();
    send_attachment_snapshot(&h, &[("link.png", b"secret")]).await;
    std::fs::remove_file(att_dir.join("link.png")).unwrap();
    symlink(&real_file, att_dir.join("link.png")).unwrap();

    // Symlinked attachment file must never short-circuit.
    let link_params = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/link.png",
    }));
    assert!(
        h.services
            .home_route("file.readChunk", &link_params)
            .await
            .is_some(),
        "symlink inside .intent/attachments must route to home"
    );

    // Symlinked `.intent/attachments` directory must never short-circuit even
    // when previously reconciled.
    std::fs::remove_file(att_dir.join("link.png")).unwrap();
    std::fs::write(att_dir.join("img.png"), b"img").unwrap();
    send_attachment_snapshot(&h, &[("img.png", b"img")]).await;
    std::fs::remove_dir_all(&att_dir).unwrap();
    let target_dir = worktree.join("real-att");
    std::fs::create_dir_all(&target_dir).unwrap();
    std::fs::write(target_dir.join("img.png"), b"img").unwrap();
    symlink(&target_dir, &att_dir).unwrap();
    let dir_link_params = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/img.png",
    }));
    assert!(
        h.services
            .home_route("file.readChunk", &dir_link_params)
            .await
            .is_some(),
        "symlinked .intent/attachments directory must route to home"
    );
}

#[intent_test_macros::daemon_test]
async fn host_exec_and_home_events_invalidate_attached_attachment_mirror() {
    use intent_core::node_link::{HomeEvent, HomeEvents};

    let h = home_harness(Some(json!({ "ok": true }))).await;
    let worktree = h.dir.path().join("work");
    let att_dir = worktree.join(crate::file_ops::ATTACHMENTS_DIR);
    std::fs::create_dir_all(&att_dir).unwrap();

    let shot_bytes = b"original-png";
    let shot_path = att_dir.join("shot.png");
    std::fs::write(&shot_path, shot_bytes).unwrap();
    let shot_sha =
        sha2::Sha256::digest(shot_bytes)
            .iter()
            .fold(String::with_capacity(64), |mut hex, b| {
                use std::fmt::Write as _;
                let _ = write!(hex, "{b:02x}");
                hex
            });

    let mut sub = h
        .bus
        .subscribe(crate::events::SubscriptionFilter::default());

    // 1. A matching-sha256 `file:created` echo from the runner keeps the local mirror
    // and is not forwarded to client subscribers.
    h.services
        .publish_home_events(
            "node-1",
            HomeEvents {
                workspace_id: h.ws.clone(),
                home_id: h.home_id.clone(),
                events: vec![HomeEvent {
                    event_type: "file:created".into(),
                    data: json!({
                        "path": ".intent/attachments/shot.png",
                        "relativePath": ".intent/attachments/shot.png",
                        "action": "create",
                        "sha256": shot_sha,
                    }),
                }],
            },
        )
        .await;
    assert!(
        shot_path.exists(),
        "matching sha256 echo must keep local mirror"
    );
    let read_shot = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/shot.png",
    }));
    assert!(
        h.services
            .home_route("file.readChunk", &read_shot)
            .await
            .is_none(),
        "unmodified attachment should still short-circuit"
    );

    // 2. A `file:changed` with a different sha256 evicts the local mirror.
    h.services
        .publish_home_events(
            "node-1",
            HomeEvents {
                workspace_id: h.ws.clone(),
                home_id: h.home_id.clone(),
                events: vec![HomeEvent {
                    event_type: "file:changed".into(),
                    data: json!({
                        "path": ".intent/attachments/shot.png",
                        "relativePath": ".intent/attachments/shot.png",
                        "action": "modify",
                        "sha256": "0000000000000000000000000000000000000000000000000000000000000000",
                    }),
                }],
            },
        )
        .await;
    assert!(
        !shot_path.exists(),
        "mismatched sha256 must evict local mirror"
    );
    assert!(
        h.services
            .home_route("file.readChunk", &read_shot)
            .await
            .is_some(),
        "read after runner-side edit must route to home"
    );

    // 3. `host.exec` immediately clears verified attached-home entries without
    // deleting local files on disk, while newly placed files stay fresh.
    let kept_path = att_dir.join("kept.png");
    std::fs::write(&kept_path, b"kept").unwrap();
    send_attachment_snapshot(&h, &[("kept.png", b"kept")]).await;
    let read_kept = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/kept.png",
    }));
    assert!(h
        .services
        .home_route("file.readChunk", &read_kept)
        .await
        .is_none());

    let exec_params = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "command": "echo",
        "args": ["hi"],
    }));
    assert!(h
        .services
        .home_route("host.exec", &exec_params)
        .await
        .expect("routed")
        .is_ok());
    assert!(
        kept_path.exists(),
        "host.exec should preserve local disk mirror for offline/cold fallback"
    );
    assert!(
        h.services
            .home_route("file.readChunk", &read_kept)
            .await
            .is_some(),
        "read after host.exec must route to attached home"
    );

    // A fresh placement after host.exec is eligible to short-circuit again.
    let placed = json!({
        "ok": true,
        "attachmentId": "att-fresh",
        "path": ".intent/attachments/fresh.png",
        "fileName": "fresh.png",
        "size": 5,
        "uploadedAt": intent_core::now_iso(),
    });
    let _ = h
        .services
        .keep_home_placement(
            &h.ws,
            &h.home_id,
            Some("node-1"),
            &placed,
            &crate::file_ops::AttachmentSource::Bytes(b"fresh"),
            Some("image/png"),
            None,
        )
        .await;
    let read_fresh = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/fresh.png",
    }));
    assert!(
        h.services
            .home_route("file.readChunk", &read_fresh)
            .await
            .is_none(),
        "newly placed attachment after host.exec should short-circuit"
    );

    // 4. A burst summary invalidates the attached-home shortcut AND still
    // publishes to client subscribers (whereas `.intent/attachments/*` did not).
    h.services
        .publish_home_events(
            "node-1",
            HomeEvents {
                workspace_id: h.ws.clone(),
                home_id: h.home_id.clone(),
                events: vec![HomeEvent {
                    event_type: "file:changed".into(),
                    data: json!({
                        "path": ".",
                        "relativePath": ".",
                        "action": "modify",
                        "burst": true,
                        "affectedCount": 300,
                    }),
                }],
            },
        )
        .await;
    assert!(
        h.services
            .home_route("file.readChunk", &read_fresh)
            .await
            .is_some(),
        "burst home event must invalidate attached-home shortcut"
    );
    let received = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        sub.recv(),
    )
    .await
    .expect("burst event should be published")
    .expect("subscription open");
    assert_eq!(received.len(), 1, "{received:?}");
    assert_eq!(received[0].data["burst"], json!(true));
}

#[intent_test_macros::daemon_test]
async fn reconnect_reconciliation_evicts_offline_edits_and_deletes_without_further_mutations() {
    let h = home_harness(Some(json!({ "from": "home" }))).await;
    let worktree = h.dir.path().join("work");
    let att_dir = worktree.join(crate::file_ops::ATTACHMENTS_DIR);
    std::fs::create_dir_all(&att_dir).unwrap();

    let same_path = att_dir.join("same.png");
    let edited_path = att_dir.join("edited.png");
    let deleted_path = att_dir.join("deleted.png");
    std::fs::write(&same_path, b"same-v1").unwrap();
    std::fs::write(&edited_path, b"edit-v1").unwrap();
    std::fs::write(&deleted_path, b"gone-v1").unwrap();

    // Initial reconciliation verifies all three mirrors.
    send_attachment_snapshot(
        &h,
        &[
            ("same.png", b"same-v1"),
            ("edited.png", b"edit-v1"),
            ("deleted.png", b"gone-v1"),
        ],
    )
    .await;
    let read_same = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/same.png",
    }));
    let read_edited = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/edited.png",
    }));
    let read_deleted = obj_params(json!({
        "workspaceId": h.ws.as_str(),
        "path": ".intent/attachments/deleted.png",
    }));
    assert!(h
        .services
        .home_route("file.readChunk", &read_same)
        .await
        .is_none());
    assert!(h
        .services
        .home_route("file.readChunk", &read_edited)
        .await
        .is_none());
    assert!(h
        .services
        .home_route("file.readChunk", &read_deleted)
        .await
        .is_none());

    // Runner link drops: orchestrator fails closed immediately until reconnect reconciliation.
    h.services
        .invalidate_attached_attachments_for_node("node-1");
    assert!(
        h.services
            .home_route("file.readChunk", &read_same)
            .await
            .is_some(),
        "reads during disconnect/before reconnect reconciliation must fail closed to home"
    );

    // Runner reconnects and sends its refreshed attachmentSnapshot reflecting an
    // offline edit (`edited.png` -> `edit-v2`) and offline delete (`deleted.png`
    // absent), with NO further file mutations.
    send_attachment_snapshot(&h, &[("same.png", b"same-v1"), ("edited.png", b"edit-v2")]).await;

    assert!(same_path.exists(), "unchanged mirror should be kept");
    assert!(
        !edited_path.exists(),
        "offline-edited mirror must be evicted on reconnect reconciliation"
    );
    assert!(
        !deleted_path.exists(),
        "offline-deleted mirror must be evicted on reconnect reconciliation"
    );

    assert!(
        h.services
            .home_route("file.readChunk", &read_same)
            .await
            .is_none(),
        "unchanged mirror should short-circuit again after reconnect reconciliation"
    );
    assert!(
        h.services
            .home_route("file.readChunk", &read_edited)
            .await
            .is_some(),
        "offline-edited attachment must route to home after reconnect"
    );
    assert!(
        h.services
            .home_route("file.readChunk", &read_deleted)
            .await
            .is_some(),
        "offline-deleted attachment must route to home after reconnect"
    );
}

#[intent_test_macros::daemon_test]
async fn early_file_created_before_keep_home_placement_does_not_delete_mirror() {
    use intent_core::node_link::{HomeEvent, HomeEvents};

    let h = home_harness(Some(json!({ "from": "home" }))).await;
    let worktree = h.dir.path().join("work");
    let att_dir = worktree.join(crate::file_ops::ATTACHMENTS_DIR);
    std::fs::create_dir_all(&att_dir).unwrap();
    send_attachment_snapshot(&h, &[]).await;

    // `file:created` arrives before `keep_home_placement` writes the local mirror
    // (for example, an early watch echo or an older runner's empty-file create).
    h.services
        .publish_home_events(
            "node-1",
            HomeEvents {
                workspace_id: h.ws.clone(),
                home_id: h.home_id.clone(),
                events: vec![HomeEvent {
                    event_type: "file:created".into(),
                    data: json!({
                        "path": ".intent/attachments/raced.png",
                        "relativePath": ".intent/attachments/raced.png",
                        "action": "create",
                        "sha256": sha256_hex(b""),
                    }),
                }],
            },
        )
        .await;

    let placed = json!({
        "ok": true,
        "attachmentId": "att-raced",
        "path": ".intent/attachments/raced.png",
        "fileName": "raced.png",
        "size": 9,
        "uploadedAt": intent_core::now_iso(),
    });
    h.services
        .keep_home_placement(
            &h.ws,
            &h.home_id,
            Some("node-1"),
            &placed,
            &crate::file_ops::AttachmentSource::Bytes(b"png-bytes"),
            Some("image/png"),
            None,
        )
        .await
        .unwrap();

    let mirror_path = att_dir.join("raced.png");
    assert_eq!(std::fs::read(&mirror_path).unwrap(), b"png-bytes");

    let resolved = h
        .services
        .resolve_image_block_refs(Some(
            json!([{ "type": "image", "attachmentId": "att-raced" }]),
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        resolved[0]["data"],
        json!(base64::engine::general_purpose::STANDARD.encode(b"png-bytes"))
    );
}

/// A mock home port that serves `file.readChunk` from an in-memory map of
/// workspace-relative paths to bytes, optional synthetic declared sizes (to test
/// over-200-MiB caps without allocating 200 MiB), and optional one-shot truncation
/// after the first chunk (to test premature EOF / mid-read file changes).
struct ChunkHomePort {
    files: std::sync::Mutex<HashMap<String, Vec<u8>>>,
    declared_sizes: std::sync::Mutex<HashMap<String, u64>>,
    truncate_after_first_read: std::sync::Mutex<HashMap<String, usize>>,
    calls: std::sync::Mutex<Vec<(String, Map<String, Value>)>>,
}

impl ChunkHomePort {
    fn new(entries: &[(&str, Vec<u8>)]) -> Arc<Self> {
        let mut files = HashMap::new();
        for (path, bytes) in entries {
            files.insert((*path).to_owned(), bytes.clone());
        }
        Arc::new(Self {
            files: std::sync::Mutex::new(files),
            declared_sizes: std::sync::Mutex::new(HashMap::new()),
            truncate_after_first_read: std::sync::Mutex::new(HashMap::new()),
            calls: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn set_declared_size(&self, path: &str, size: u64) {
        self.declared_sizes
            .lock()
            .unwrap()
            .insert(path.to_owned(), size);
    }

    fn truncate_after_first_chunk(&self, path: &str, new_len: usize) {
        self.truncate_after_first_read
            .lock()
            .unwrap()
            .insert(path.to_owned(), new_len);
    }
}

impl crate::feature_ports::RemoteLaunchPort for ChunkHomePort {
    fn placements<'a>(
        &'a self,
        svc: &'a Services,
    ) -> intent_core::BoxFuture<'a, Result<intent_core::placement::PlatformAvailability>> {
        crate::feature_ports::UnavailableRemoteLaunch.placements(svc)
    }
    fn placement_help<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        render: intent_core::machine_selection::PlacementHelpRenderer,
    ) -> intent_core::BoxFuture<'a, Option<String>> {
        crate::feature_ports::UnavailableRemoteLaunch.placement_help(svc, workspace_id, render)
    }
    fn admit<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        placement: &'a intent_core::placement::AgentPlacement,
        needs: &'a intent_core::remote_launch::RemoteLaunchNeeds,
    ) -> intent_core::BoxFuture<'a, Result<intent_core::remote_launch::RemotePlacementView>> {
        crate::feature_ports::UnavailableRemoteLaunch.admit(svc, workspace_id, placement, needs)
    }
    fn launch<'a>(
        &'a self,
        svc: &'a Services,
        request: intent_core::remote_launch::RemoteLaunchRequest,
    ) -> intent_core::BoxFuture<'a, Result<()>> {
        crate::feature_ports::UnavailableRemoteLaunch.launch(svc, request)
    }
    fn runtime<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a intent_core::AgentId,
    ) -> intent_core::BoxFuture<'a, Result<Arc<crate::feature_ports::RemoteRuntime>>> {
        crate::feature_ports::UnavailableRemoteLaunch.runtime(svc, agent_id)
    }
    fn home_call<'a>(
        &'a self,
        _svc: &'a Services,
        _home: &'a WorkspaceHome,
        _workspace_id: &'a WorkspaceId,
        method: &'a str,
        params: Map<String, Value>,
        _timeout: Duration,
    ) -> intent_core::BoxFuture<
        'a,
        Result<std::result::Result<Value, intent_core::node_link::HomeCallError>>,
    > {
        self.calls
            .lock()
            .unwrap()
            .push((method.to_owned(), params.clone()));
        let res = if method == "file.readChunk" {
            let path = params
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let offset = params.get("offset").and_then(Value::as_u64).unwrap_or(0);
            let length = params.get("length").and_then(Value::as_u64).unwrap_or(0);
            let mut guard = self.files.lock().unwrap();
            let override_size = self.declared_sizes.lock().unwrap().get(path).copied();
            match guard.get_mut(path) {
                Some(bytes) => {
                    let size = override_size.unwrap_or(bytes.len() as u64);
                    let start = usize::try_from(offset)
                        .unwrap_or(usize::MAX)
                        .min(bytes.len());
                    let take = usize::try_from(length)
                        .unwrap_or(usize::MAX)
                        .min(bytes.len() - start);
                    let slice = bytes[start..start + take].to_vec();
                    let truncate_to = self.truncate_after_first_read.lock().unwrap().remove(path);
                    if let Some(new_len) = truncate_to {
                        bytes.truncate(new_len);
                    }
                    Ok(json!({
                        "content": base64::engine::general_purpose::STANDARD.encode(&slice),
                        "bytesRead": take,
                        "size": size,
                    }))
                }
                // Match `router::domain_to_rpc`'s real wire encoding for `Error::PathNotFound`:
                // generic `"Internal error"` message with the detail string in `data`.
                None => Err(intent_core::node_link::HomeCallError {
                    code: -32603,
                    message: "Internal error".into(),
                    data: Some(json!(format!("file not found: {path} (os error 2)"))),
                }),
            }
        } else {
            Err(intent_core::node_link::HomeCallError {
                code: -32601,
                message: format!("unexpected method: {method}"),
                data: None,
            })
        };
        Box::pin(async move { Ok(res) })
    }
}

#[intent_test_macros::daemon_test]
async fn resolve_image_block_refs_and_remote_attachment_data_fall_back_to_home_when_mirror_missing()
{
    let dir = crate::test_support::test_tempdir("home-fallback-image");
    let worktree = dir.path().join("work");
    std::fs::create_dir_all(&worktree).unwrap();
    let store = intent_store::Store::open(&dir.path().join("state.db"))
        .await
        .unwrap();
    let ws = WorkspaceId::new();
    let home_id = intent_core::HomeId::new();
    let now = intent_core::now_iso();
    store
        .insert_workspace(&intent_core::Workspace {
            id: ws.clone(),
            title: "WS".into(),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now.clone(),
            worktree_path: Some(worktree.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .await
        .unwrap();
    store
        .set_workspace_home(
            &ws,
            &WorkspaceHome {
                home_id: home_id.clone(),
                node_id: Some("node-1".into()),
                cloud_machine_id: None,
                name: "intent1".into(),
                state: intent_core::HomeState::Attached,
                since: now.clone(),
                last_backup_at: None,
                backup_warning: false,
                setup: None,
            },
        )
        .await
        .unwrap();

    // Multi-chunk (> HOME_PIECE_BYTES = 4 MiB) payload held only on the home
    // machine (local orchestrator mirror evicted / missing).
    let big_bytes: Vec<u8> = (0..(HOME_PIECE_BYTES + 1234))
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let port = ChunkHomePort::new(&[
        (".intent/attachments/evicted.png", big_bytes.clone()),
        (".intent/attachments/small.png", b"small-img".to_vec()),
        (".intent/attachments/huge.png", b"x".to_vec()),
        (".intent/attachments/shrinking-full.png", big_bytes.clone()),
        (
            ".intent/attachments/shrinking-ranged.png",
            big_bytes.clone(),
        ),
        (".intent/attachments/shrinking-hash.png", big_bytes.clone()),
    ]);
    port.set_declared_size(
        ".intent/attachments/huge.png",
        crate::file_ops::ATTACHMENT_COPY_MAX_BYTES + 1,
    );
    let services = Services::new_isolated(store.clone())
        .with_orchestrator_mode(true)
        .with_remote_launch_port(port.clone());

    for (id, name, size) in [
        (
            "att-evicted",
            "evicted.png",
            i64::try_from(big_bytes.len()).unwrap(),
        ),
        ("att-small", "small.png", 9),
        ("att-gone-everywhere", "gone.png", 5),
        ("att-huge", "huge.png", 10),
        (
            "att-shrinking-full",
            "shrinking-full.png",
            i64::try_from(big_bytes.len()).unwrap(),
        ),
        (
            "att-shrinking-ranged",
            "shrinking-ranged.png",
            i64::try_from(big_bytes.len()).unwrap(),
        ),
        (
            "att-shrinking-hash",
            "shrinking-hash.png",
            i64::try_from(big_bytes.len()).unwrap(),
        ),
    ] {
        store
            .insert_attachment(&intent_store::AttachmentRecord {
                id: id.into(),
                workspace_id: ws.clone(),
                file_name: name.into(),
                mime_type: Some("image/png".into()),
                size,
                uploaded_at: now.clone(),
                stored_path: format!(".intent/attachments/{name}"),
                object_key: None,
                sha256: None,
            })
            .await
            .unwrap();
    }

    // 1. Multi-chunk image reference resolves from the home machine when the
    // local mirror file is missing.
    let resolved = services
        .resolve_image_block_refs(Some(json!([
            { "type": "image", "attachmentId": "att-evicted" }
        ])))
        .await
        .expect("should fall back to home")
        .unwrap();
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(resolved[0]["data"].as_str().unwrap())
        .unwrap();
    assert_eq!(decoded, big_bytes);
    assert_eq!(resolved[0]["mimeType"], json!("image/png"));
    assert!(
        port.calls.lock().unwrap().len() >= 2,
        "multi-chunk read should issue >= 2 file.readChunk calls"
    );

    // 2. When missing on BOTH orchestrator and home (real router wire shape:
    // message="Internal error", data="file not found: ..."), resolve_image_block_refs
    // surfaces the real detail and remote_attachment_data returns deleted_attachment.
    let err = services
        .resolve_image_block_refs(Some(json!([
            { "type": "image", "attachmentId": "att-gone-everywhere" }
        ])))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidParams(_)), "{err}");
    let text = err.to_string();
    assert!(
        text.contains("imageBlocks[0]")
            && text.contains("att-gone-everywhere")
            && text.contains("cannot access attachment file")
            && text.contains("file not found")
            && text.contains("Reattach"),
        "{text}"
    );
    let gone_data_err = services
        .remote_attachment_data(&ws, "att-gone-everywhere", 1024 * 1024, None)
        .await
        .unwrap_err();
    assert!(
        gone_data_err
            .to_string()
            .contains("attachment file was deleted from the workspace store"),
        "{gone_data_err}"
    );

    // 3. `remote_attachment_data` falls back to home for both full and ranged
    // reads (producing whole-file sha256 on offset == 0).
    let full = services
        .remote_attachment_data(&ws, "att-small", 1024 * 1024, None)
        .await
        .expect("full home fallback");
    assert_eq!(
        full["data"],
        json!(base64::engine::general_purpose::STANDARD.encode(b"small-img"))
    );

    let ranged = services
        .remote_attachment_data(&ws, "att-evicted", 1024 * 1024, Some((0, 64)))
        .await
        .expect("ranged home fallback");
    assert_eq!(ranged["size"], json!(big_bytes.len()));
    assert_eq!(ranged["offset"], json!(0));
    assert_eq!(ranged["sha256"], json!(sha256_hex(&big_bytes)));
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(ranged["data"].as_str().unwrap())
            .unwrap(),
        big_bytes[..64]
    );

    // 4. Over-200-MiB file reports `attachment-exceeds-cap` ahead of `max_bytes`
    // in `remote_attachment_data`, and preserves the image-cap message in
    // `resolve_image_block_refs`.
    let huge_data_err = services
        .remote_attachment_data(&ws, "att-huge", 5 * 1024 * 1024, None)
        .await
        .unwrap_err();
    assert!(
        matches!(huge_data_err, Error::InvalidParams(ref m) if m.contains("attachment-exceeds-cap")),
        "{huge_data_err}"
    );
    let huge_img_err = services
        .resolve_image_block_refs(Some(
            json!([{ "type": "image", "attachmentId": "att-huge" }]),
        ))
        .await
        .unwrap_err();
    assert!(
        matches!(huge_img_err, Error::InvalidParams(ref m) if m.contains("byte cap for image references")),
        "{huge_img_err}"
    );

    // 5. Mid-transfer truncation (premature EOF / size change between chunks)
    // must fail closed rather than returning partial bytes or a mismatched size.
    port.truncate_after_first_chunk(".intent/attachments/shrinking-full.png", HOME_PIECE_BYTES);
    let trunc_full = services
        .resolve_image_block_refs(Some(json!([
            { "type": "image", "attachmentId": "att-shrinking-full" }
        ])))
        .await
        .unwrap_err();
    assert!(
        trunc_full
            .to_string()
            .contains("cannot access attachment file"),
        "{trunc_full}"
    );

    port.truncate_after_first_chunk(".intent/attachments/shrinking-ranged.png", HOME_PIECE_BYTES);
    let trunc_ranged = services
        .remote_attachment_data(
            &ws,
            "att-shrinking-ranged",
            10 * 1024 * 1024,
            Some((0, (HOME_PIECE_BYTES + 100) as u64)),
        )
        .await
        .unwrap_err();
    assert!(
        trunc_ranged.to_string().contains("changed during read")
            || trunc_ranged.to_string().contains("ended early"),
        "{trunc_ranged}"
    );

    port.truncate_after_first_chunk(".intent/attachments/shrinking-hash.png", 1024);
    let trunc_hash = services
        .remote_attachment_data(&ws, "att-shrinking-hash", 1024 * 1024, Some((0, 64)))
        .await
        .unwrap_err();
    assert!(
        trunc_hash.to_string().contains("changed during read")
            || trunc_hash.to_string().contains("ended early"),
        "{trunc_hash}"
    );
}
