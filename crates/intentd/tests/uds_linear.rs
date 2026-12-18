//! Over-the-wire `linear.*` slice (§5.28): drive authStatus / listIssues /
//! searchIssues against the daemon over a temp UDS. A stub `LinearEngine` is
//! injected so the slice never touches the network (no `LINEAR_API_KEY`, no
//! GraphQL call) and the filter/param plumbing is asserted deterministically.

#![cfg(unix)]

mod common;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Serializes `INTENTD_DATA_DIR` set + `Config::resolve()` (process-global env).
static ENV_LOCK: Mutex<()> = Mutex::new(());

use async_trait::async_trait;
use intent_core::{Config, WorkspaceApi};
use intent_linear::{
    AuthStatus, CreateIssueRequest, Error as LinearError, IssueFilter, LinearEngine,
    LinearIssuePage, LinearIssueResult, LinearLabel, LinearProject, LinearTeam, LinearUser,
    LinearWorkflowState, UpdateIssueRequest,
};
use intent_services::{EventBus, Services};
use intent_store::Store;
use intent_transport::serve_uds;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

/// Canned issue with a given identifier; only fields needed for assertions.
fn issue(identifier: &str) -> LinearIssueResult {
    LinearIssueResult {
        id: format!("uuid-{identifier}"),
        identifier: identifier.to_string(),
        title: "Issue".to_string(),
        description: None,
        url: None,
        team_name: None,
        team_key: None,
        state: None,
        priority: None,
        assignee: None,
        labels: None,
        project: None,
        creator: None,
        created_at: None,
        updated_at: None,
    }
}

/// In-process [`LinearEngine`] stub. When `fail_with` is `Some`, every method
/// returns the configured [`LinearError`]; otherwise it records the typed
/// `filter`/`query` it was called with and returns canned data.
// Token recorders are `Option<Option<_>>`: never-called vs called-with-None.
#[expect(clippy::option_option)]
struct StubEngine {
    fail_with: Option<fn() -> LinearError>,
    seen_filter: Arc<Mutex<Option<IssueFilter>>>,
    seen_query: Arc<Mutex<Option<String>>>,
    seen_list_token: Arc<Mutex<Option<Option<String>>>>,
    seen_search_token: Arc<Mutex<Option<Option<String>>>>,
    seen_id: Arc<Mutex<Option<String>>>,
    seen_create: Arc<Mutex<Option<CreateIssueRequest>>>,
    seen_update: Arc<Mutex<Option<UpdateIssueRequest>>>,
}

impl StubEngine {
    fn failing(fail_with: fn() -> LinearError) -> Self {
        Self {
            fail_with: Some(fail_with),
            seen_filter: Arc::new(Mutex::new(None)),
            seen_query: Arc::new(Mutex::new(None)),
            seen_list_token: Arc::new(Mutex::new(None)),
            seen_search_token: Arc::new(Mutex::new(None)),
            seen_id: Arc::new(Mutex::new(None)),
            seen_create: Arc::new(Mutex::new(None)),
            seen_update: Arc::new(Mutex::new(None)),
        }
    }

    fn check_failure(&self) -> intent_linear::Result<()> {
        if let Some(make_err) = self.fail_with {
            return Err(make_err());
        }
        Ok(())
    }
}

#[async_trait]
impl LinearEngine for StubEngine {
    async fn auth_status(&self) -> intent_linear::Result<AuthStatus> {
        self.check_failure()?;
        Ok(AuthStatus {
            authenticated: true,
            login: Some("Ada Lovelace".into()),
            scopes: vec![],
        })
    }

    async fn list_issues(
        &self,
        filter: IssueFilter,
        _limit: Option<u32>,
        next_token: Option<&str>,
    ) -> intent_linear::Result<LinearIssuePage> {
        self.check_failure()?;
        *self.seen_filter.lock().unwrap() = Some(filter);
        *self.seen_list_token.lock().unwrap() = Some(next_token.map(str::to_string));
        // Report a next page only on the first page (no cursor).
        Ok(LinearIssuePage {
            issues: vec![issue("ENG-1")],
            next_token: match next_token {
                None => Some("cursor-2".into()),
                Some(_) => None,
            },
        })
    }

    async fn search_issues(
        &self,
        query: &str,
        _limit: Option<u32>,
        next_token: Option<&str>,
    ) -> intent_linear::Result<LinearIssuePage> {
        self.check_failure()?;
        *self.seen_query.lock().unwrap() = Some(query.to_string());
        *self.seen_search_token.lock().unwrap() = Some(next_token.map(str::to_string));
        Ok(LinearIssuePage {
            issues: vec![issue("ENG-2")],
            next_token: match next_token {
                None => Some("cursor-2".into()),
                Some(_) => None,
            },
        })
    }

    async fn get_issue(&self, id_or_identifier: &str) -> intent_linear::Result<LinearIssueResult> {
        self.check_failure()?;
        *self.seen_id.lock().unwrap() = Some(id_or_identifier.to_string());
        Ok(issue("ENG-3"))
    }

    async fn viewer(&self) -> intent_linear::Result<LinearUser> {
        self.check_failure()?;
        Ok(LinearUser {
            id: "u1".into(),
            name: "Ada Lovelace".into(),
            display_name: None,
            email: None,
            avatar_url: None,
        })
    }

    async fn list_teams(&self, _limit: Option<u32>) -> intent_linear::Result<Vec<LinearTeam>> {
        self.check_failure()?;
        Ok(vec![LinearTeam {
            id: "t1".into(),
            key: "ENG".into(),
            name: "Engineering".into(),
            description: None,
        }])
    }

    async fn list_workflow_states(
        &self,
        _limit: Option<u32>,
    ) -> intent_linear::Result<Vec<LinearWorkflowState>> {
        self.check_failure()?;
        Ok(vec![LinearWorkflowState {
            id: "s1".into(),
            name: "Todo".into(),
            r#type: "unstarted".into(),
            description: None,
            color: None,
        }])
    }

    async fn list_projects(
        &self,
        _limit: Option<u32>,
    ) -> intent_linear::Result<Vec<LinearProject>> {
        self.check_failure()?;
        Ok(vec![LinearProject {
            id: "p1".into(),
            name: "Apollo".into(),
            description: None,
            state: "started".into(),
            url: None,
        }])
    }

    async fn list_labels(&self, _limit: Option<u32>) -> intent_linear::Result<Vec<LinearLabel>> {
        self.check_failure()?;
        Ok(vec![LinearLabel {
            id: "l1".into(),
            name: "bug".into(),
            description: None,
            color: None,
        }])
    }

    async fn create_issue(
        &self,
        req: CreateIssueRequest,
    ) -> intent_linear::Result<LinearIssueResult> {
        self.check_failure()?;
        *self.seen_create.lock().unwrap() = Some(req.clone());
        Ok(issue("ENG-100"))
    }

    async fn update_issue(
        &self,
        req: UpdateIssueRequest,
    ) -> intent_linear::Result<LinearIssueResult> {
        self.check_failure()?;
        *self.seen_update.lock().unwrap() = Some(req.clone());
        Ok(issue("ENG-101"))
    }
}

/// The opaque wire `nextToken` for an engine page cursor: no-pad base64 of
/// `{"c":"<cursor>"}` (mirrors the services-layer §5.5 encoding).
fn wire_next_token(cursor: &str) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD_NO_PAD
        .encode(serde_json::to_vec(&json!({ "c": cursor })).unwrap())
}

async fn send(socket: &Path, frame: &str) -> Value {
    let stream = UnixStream::connect(socket).await.expect("connect");
    let (read_half, mut write_half) = stream.into_split();
    write_half.write_all(frame.as_bytes()).await.expect("write");
    write_half.write_all(b"\n").await.expect("write nl");
    write_half.flush().await.expect("flush");
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    reader.read_line(&mut line).await.expect("read");
    serde_json::from_str(line.trim()).expect("valid json")
}

/// Boot a daemon over a temp UDS with `engine` injected; returns the socket and
/// a shutdown sender (drop/send to stop the server).
async fn start(
    engine: Arc<dyn LinearEngine>,
    tag: &str,
) -> (
    PathBuf,
    tokio::sync::oneshot::Sender<()>,
    tempfile::TempDir,
    tempfile::TempDir,
) {
    // Short prefix under /tmp: the daemon's UDS socket lives inside this base
    // and macOS caps UDS paths at ~104 bytes (SUN_LEN).
    let base = common::test_tempdir_in("/tmp", &format!("itd-lin-{tag}-"));
    let data_dir = base.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let config = {
        let _g = ENV_LOCK.lock().unwrap();
        std::env::set_var("INTENTD_DATA_DIR", &data_dir);
        Config::resolve().expect("resolve config")
    };
    let store = Store::open(&config.db_path).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services: Arc<dyn WorkspaceApi> = Arc::new(
        Services::new_isolated(store)
            .with_workspaces_root(ws_root.path().to_path_buf())
            .with_linear_engine(engine),
    );
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let socket = config.socket_path.clone();
    let serve_socket = socket.clone();
    intent_core::spawn_daemon(async move {
        serve_uds(services, bus, &serve_socket, None, async move {
            let _ = rx.await;
        })
        .await
        .expect("serve");
    });
    for _ in 0..50 {
        if socket.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (socket, tx, base, ws_root)
}

#[intent_test_macros::daemon_test]
async fn uds_linear_read_surface_round_trip() {
    let seen_filter = Arc::new(Mutex::new(None));
    let seen_query = Arc::new(Mutex::new(None));
    let seen_list_token = Arc::new(Mutex::new(None));
    let seen_search_token = Arc::new(Mutex::new(None));
    let seen_id = Arc::new(Mutex::new(None));
    let seen_create = Arc::new(Mutex::new(None));
    let seen_update = Arc::new(Mutex::new(None));
    let engine = Arc::new(StubEngine {
        fail_with: None,
        seen_filter: seen_filter.clone(),
        seen_query: seen_query.clone(),
        seen_list_token: seen_list_token.clone(),
        seen_search_token: seen_search_token.clone(),
        seen_id: seen_id.clone(),
        seen_create: seen_create.clone(),
        seen_update: seen_update.clone(),
    });
    let (socket, _tx, _base, _ws_root) = start(engine, "ok").await;

    // (a) authStatus returns derived identity — never the key.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":1,"method":"linear.authStatus","params":{}}"#,
    )
    .await;
    assert_eq!(resp["result"]["authenticated"], json!(true));
    assert_eq!(resp["result"]["login"], json!("Ada Lovelace"));
    assert_eq!(resp["result"]["scopes"], json!([]));

    // (b) listIssues with no filter → `{ issues, nextToken }` envelope; engine
    // sees the `assigned` default and no cursor, and reports a next page whose
    // cursor comes back as the opaque base64 wire token (§5.5).
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":2,"method":"linear.listIssues","params":{}}"#,
    )
    .await;
    let issues = resp["result"]["issues"].as_array().expect("issues array");
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0]["identifier"], json!("ENG-1"));
    assert_eq!(
        resp["result"]["nextToken"],
        json!(wire_next_token("cursor-2"))
    );
    assert_eq!(*seen_filter.lock().unwrap(), Some(IssueFilter::Assigned));
    assert_eq!(*seen_list_token.lock().unwrap(), Some(None));

    // (c) an explicit typed filter maps through server-side, and the wire
    // `nextToken` decodes onto the engine cursor; the last page carries an
    // explicit `nextToken: null`.
    let frame = format!(
        r#"{{"jsonrpc":"2.0","id":3,"method":"linear.listIssues","params":{{"filter":"created","limit":5,"nextToken":"{}"}}}}"#,
        wire_next_token("cursor-2")
    );
    let resp = send(&socket, &frame).await;
    assert!(resp["result"]["issues"].is_array());
    assert_eq!(resp["result"]["nextToken"], json!(null));
    assert_eq!(*seen_filter.lock().unwrap(), Some(IssueFilter::Created));
    assert_eq!(
        *seen_list_token.lock().unwrap(),
        Some(Some("cursor-2".to_string()))
    );

    // (d) an invalid filter is rejected with -32602 before the engine is touched.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":4,"method":"linear.listIssues","params":{"filter":"bogus"}}"#,
    )
    .await;
    assert_eq!(resp["error"]["code"], json!(-32602));

    // (e) searchIssues forwards the query and returns the paginated envelope;
    // a follow-up call decodes the wire `nextToken` onto the engine cursor.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":5,"method":"linear.searchIssues","params":{"query":"login bug"}}"#,
    )
    .await;
    let issues = resp["result"]["issues"].as_array().expect("issues array");
    assert_eq!(issues[0]["identifier"], json!("ENG-2"));
    assert_eq!(
        resp["result"]["nextToken"],
        json!(wire_next_token("cursor-2"))
    );
    assert_eq!(*seen_query.lock().unwrap(), Some("login bug".to_string()));
    assert_eq!(*seen_search_token.lock().unwrap(), Some(None));

    let frame = format!(
        r#"{{"jsonrpc":"2.0","id":15,"method":"linear.searchIssues","params":{{"query":"login bug","nextToken":"{}"}}}}"#,
        wire_next_token("cursor-2")
    );
    let resp = send(&socket, &frame).await;
    assert_eq!(resp["result"]["nextToken"], json!(null));
    assert_eq!(
        *seen_search_token.lock().unwrap(),
        Some(Some("cursor-2".to_string()))
    );

    // (f) a missing required `query` is -32602.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":6,"method":"linear.searchIssues","params":{}}"#,
    )
    .await;
    assert_eq!(resp["error"]["code"], json!(-32602));

    // (g) getIssue forwards `id` (or `identifier`) and returns a bare object.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":7,"method":"linear.getIssue","params":{"id":"uuid-ENG-3"}}"#,
    )
    .await;
    assert!(resp["result"].is_object());
    assert_eq!(resp["result"]["identifier"], json!("ENG-3"));
    assert_eq!(*seen_id.lock().unwrap(), Some("uuid-ENG-3".to_string()));
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":8,"method":"linear.getIssue","params":{"identifier":"ENG-9"}}"#,
    )
    .await;
    assert_eq!(resp["result"]["identifier"], json!("ENG-3"));
    assert_eq!(*seen_id.lock().unwrap(), Some("ENG-9".to_string()));

    // (h) getIssue with neither `id` nor `identifier` is -32602.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":9,"method":"linear.getIssue","params":{}}"#,
    )
    .await;
    assert_eq!(resp["error"]["code"], json!(-32602));

    // (i) viewer returns a bare object (never the key).
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":10,"method":"linear.viewer","params":{}}"#,
    )
    .await;
    assert!(resp["result"].is_object());
    assert_eq!(resp["result"]["name"], json!("Ada Lovelace"));

    // (j) the list reads each return a bare array.
    for (id, method, key) in [
        (11, "linear.listTeams", "ENG"),
        (12, "linear.listWorkflowStates", "Todo"),
        (13, "linear.listProjects", "Apollo"),
        (14, "linear.listLabels", "bug"),
    ] {
        let frame = format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"{method}","params":{{}}}}"#);
        let resp = send(&socket, &frame).await;
        let arr = resp["result"].as_array().expect("bare array");
        assert_eq!(arr.len(), 1, "{method}");
        let names: Vec<&str> = arr[0]
            .as_object()
            .unwrap()
            .values()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(names.contains(&key), "{method} missing {key}");
    }

    // (k) createIssue forwards the typed request and returns a bare object.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":15,"method":"linear.createIssue","params":{"title":"New issue","teamId":"team-uuid","priority":2,"labelIds":["l1"]}}"#,
    )
    .await;
    assert!(resp["result"].is_object());
    assert_eq!(resp["result"]["identifier"], json!("ENG-100"));
    let recorded = seen_create.lock().unwrap().clone().expect("create seen");
    assert_eq!(recorded.title, "New issue");
    assert_eq!(recorded.team_id, "team-uuid");
    assert_eq!(recorded.priority, Some(2.0));
    assert_eq!(recorded.label_ids.as_deref(), Some(&["l1".to_string()][..]));

    // (l) createIssue rejects a missing `title` with `-32602`.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":16,"method":"linear.createIssue","params":{"teamId":"t1"}}"#,
    )
    .await;
    assert_eq!(resp["error"]["code"], json!(-32602));

    // (m) createIssue rejects a missing `teamId` with `-32602`.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":17,"method":"linear.createIssue","params":{"title":"X"}}"#,
    )
    .await;
    assert_eq!(resp["error"]["code"], json!(-32602));

    // (n) updateIssue forwards the typed request and returns a bare object.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":18,"method":"linear.updateIssue","params":{"issueId":"uuid-1","title":"Updated","stateId":"s1"}}"#,
    )
    .await;
    assert!(resp["result"].is_object());
    assert_eq!(resp["result"]["identifier"], json!("ENG-101"));
    let recorded = seen_update.lock().unwrap().clone().expect("update seen");
    assert_eq!(recorded.issue_id, "uuid-1");
    assert_eq!(recorded.title.as_deref(), Some("Updated"));
    assert_eq!(recorded.state_id.as_deref(), Some("s1"));
    assert!(recorded.description.is_none());

    // (o) updateIssue rejects a missing `issueId` with `-32602`.
    let resp = send(
        &socket,
        r#"{"jsonrpc":"2.0","id":19,"method":"linear.updateIssue","params":{"title":"X"}}"#,
    )
    .await;
    assert_eq!(resp["error"]["code"], json!(-32602));
}

#[intent_test_macros::daemon_test]
async fn uds_linear_not_configured_carries_structured_error_code() {
    let engine = Arc::new(StubEngine::failing(|| {
        LinearError::NotConfigured("no key".into())
    }));
    let (socket, _tx, _base, _ws_root) = start(engine, "unconfigured").await;

    // A missing key surfaces as -32603 with structured `error.data.code: "not-configured"`
    // across every `linear.*` method once param validation passes (§5.28, §9).
    for (id, frame) in [
        (
            1,
            r#"{"jsonrpc":"2.0","id":1,"method":"linear.authStatus","params":{}}"#,
        ),
        (
            2,
            r#"{"jsonrpc":"2.0","id":2,"method":"linear.listIssues","params":{}}"#,
        ),
        (
            3,
            r#"{"jsonrpc":"2.0","id":3,"method":"linear.searchIssues","params":{"query":"bug"}}"#,
        ),
        (
            4,
            r#"{"jsonrpc":"2.0","id":4,"method":"linear.getIssue","params":{"id":"uuid-1"}}"#,
        ),
        (
            5,
            r#"{"jsonrpc":"2.0","id":5,"method":"linear.viewer","params":{}}"#,
        ),
        (
            6,
            r#"{"jsonrpc":"2.0","id":6,"method":"linear.listTeams","params":{}}"#,
        ),
        (
            7,
            r#"{"jsonrpc":"2.0","id":7,"method":"linear.listWorkflowStates","params":{}}"#,
        ),
        (
            8,
            r#"{"jsonrpc":"2.0","id":8,"method":"linear.listProjects","params":{}}"#,
        ),
        (
            9,
            r#"{"jsonrpc":"2.0","id":9,"method":"linear.listLabels","params":{}}"#,
        ),
        (
            10,
            r#"{"jsonrpc":"2.0","id":10,"method":"linear.createIssue","params":{"title":"X","teamId":"t1"}}"#,
        ),
        (
            11,
            r#"{"jsonrpc":"2.0","id":11,"method":"linear.updateIssue","params":{"issueId":"uuid-1"}}"#,
        ),
    ] {
        let resp = send(&socket, frame).await;
        assert_eq!(
            resp["error"]["code"],
            json!(-32603),
            "frame id {id}: {resp}"
        );
        assert_eq!(
            resp["error"]["data"],
            json!({ "code": "not-configured" }),
            "frame id {id}: {resp}"
        );
        assert_eq!(
            resp["error"]["message"],
            json!("linear not configured: no key"),
            "frame id {id}: {resp}"
        );
    }
}

#[intent_test_macros::daemon_test]
async fn uds_linear_typed_error_variants_carry_structured_error_codes() {
    struct ErrorCase {
        tag: &'static str,
        make_err: fn() -> LinearError,
        rpc_code: i32,
        data: Value,
        message: &'static str,
    }

    let cases = [
        ErrorCase {
            tag: "ratelim",
            make_err: || LinearError::RateLimited("linear returned 429 Too Many Requests".into()),
            rpc_code: -32603,
            data: json!({ "code": "rate-limited" }),
            message: "linear rate limited: linear returned 429 Too Many Requests",
        },
        ErrorCase {
            tag: "unauth",
            make_err: || LinearError::Auth("linear returned 401 Unauthorized".into()),
            rpc_code: -32603,
            data: json!({ "code": "unauthorized" }),
            message: "linear auth error: linear returned 401 Unauthorized",
        },
        ErrorCase {
            tag: "notfnd",
            make_err: || LinearError::NotFound("issue ENG-999 not found".into()),
            rpc_code: -32602,
            data: json!({ "code": "not-found" }),
            message: "not found: issue ENG-999 not found",
        },
        ErrorCase {
            tag: "apierr",
            make_err: || LinearError::Api("upstream 502".into()),
            rpc_code: -32603,
            data: json!("linear api error: upstream 502"),
            message: "Internal error",
        },
    ];

    for case in cases {
        let engine = Arc::new(StubEngine::failing(case.make_err));
        let (socket, _tx, _base, _ws_root) = start(engine, case.tag).await;
        let resp = send(
            &socket,
            r#"{"jsonrpc":"2.0","id":1,"method":"linear.getIssue","params":{"identifier":"ENG-999"}}"#,
        )
        .await;
        assert_eq!(
            resp["error"]["code"],
            json!(case.rpc_code),
            "{}: {resp}",
            case.tag
        );
        assert_eq!(resp["error"]["data"], case.data, "{}: {resp}", case.tag);
        assert_eq!(
            resp["error"]["message"],
            json!(case.message),
            "{}: {resp}",
            case.tag
        );
    }
}
