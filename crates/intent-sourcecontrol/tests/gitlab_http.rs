//! GitLab provider contracts against a local HTTP fixture. No real credentials or CLI.
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use base64::Engine as _;
use intent_sourcecontrol::{
    error::{ProviderFailure, ProviderFailureKind},
    ConfirmedReviewState, Error, GitLabSourceControl, GitlabDescriptor, GitlabInstance,
    GitlabRequestCredentials, IssueQuery, NewPullRequest, PageParams, PrInvolvement, PrQuery,
    PrState, ProviderAvailability, RepoRef, ReviewBranchIdentity, ReviewCreateOutcome,
    ReviewDetails, SourceControl,
};
use secrecy::SecretString;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Dead local proxy for this test binary: see
/// [`intentd_test_support::block_test_egress`].
#[ctor::ctor(unsafe)]
fn block_test_egress() {
    intentd_test_support::block_test_egress();
}

const INSTANCE: &str = "https://git.example:8443/forge";
#[derive(Clone)]
struct Request {
    method: String,
    path: String,
    headers: String,
    body: Value,
}
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}
#[expect(
    clippy::needless_pass_by_value,
    reason = "fixtures pass disposable JSON response values"
)]
fn reply(status: u16, body: Value) -> Reply {
    Reply {
        status,
        headers: vec![],
        body: body.to_string(),
    }
}
type Responder = Arc<dyn Fn(&Request) -> Reply + Send + Sync>;

struct Credentials {
    token: Mutex<Option<String>>,
    calls: Mutex<Vec<String>>,
}
#[async_trait]
impl GitlabRequestCredentials for Credentials {
    async fn token_for(
        &self,
        instance: &GitlabInstance,
    ) -> intent_sourcecontrol::Result<SecretString> {
        self.calls.lock().unwrap().push(instance.as_str().into());
        self.token
            .lock()
            .unwrap()
            .as_ref()
            .map(|s| SecretString::from(s.clone()))
            .ok_or_else(|| Error::NotConfigured("retired scope".into()))
    }
}
struct Fixture {
    endpoint: String,
    requests: Arc<Mutex<Vec<Request>>>,
    credentials: Arc<Credentials>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    async fn new(respond: impl Fn(&Request) -> Reply + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/fixture", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(vec![]));
        let seen = requests.clone();
        let respond: Responder = Arc::new(respond);
        let server = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let seen = seen.clone();
                let respond = respond.clone();
                tokio::spawn(async move {
                    serve(socket, &seen, &respond).await;
                });
            }
        });
        Self {
            endpoint,
            requests,
            credentials: Arc::new(Credentials {
                token: Mutex::new(Some("fixture-token".into())),
                calls: Mutex::new(vec![]),
            }),
            server,
        }
    }
    fn provider(&self) -> GitLabSourceControl {
        GitLabSourceControl::new(
            GitlabDescriptor::with_loopback_endpoint(
                GitlabInstance::parse(INSTANCE).unwrap(),
                &self.endpoint,
            )
            .unwrap(),
            self.credentials.clone(),
        )
        .unwrap()
    }
    fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }
}
async fn serve(mut socket: TcpStream, seen: &Mutex<Vec<Request>>, respond: &Responder) {
    let mut buffer = Vec::new();
    let mut chunk = [0; 4096];
    let (head_end, size) = loop {
        let n = socket.read(&mut chunk).await.unwrap();
        if n == 0 {
            return;
        }
        buffer.extend_from_slice(&chunk[..n]);
        if let Some(i) = buffer.windows(4).position(|v| v == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&buffer[..i]);
            let size = headers
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .and_then(|s| s.trim().parse::<usize>().ok())
                })
                .unwrap_or(0);
            break (i + 4, size);
        }
    };
    while buffer.len() < head_end + size {
        let n = socket.read(&mut chunk).await.unwrap();
        if n == 0 {
            return;
        }
        buffer.extend_from_slice(&chunk[..n]);
    }
    let headers = String::from_utf8_lossy(&buffer[..head_end]).to_string();
    let mut first = headers.lines().next().unwrap().split_whitespace();
    let request = Request {
        method: first.next().unwrap().into(),
        path: first.next().unwrap().into(),
        headers: headers.clone(),
        body: serde_json::from_slice(&buffer[head_end..]).unwrap_or(Value::Null),
    };
    seen.lock().unwrap().push(request.clone());
    let response = respond(&request);
    let extras = response
        .headers
        .iter()
        .fold(String::new(), |mut output, (key, value)| {
            use std::fmt::Write as _;
            write!(output, "{key}: {value}\r\n").unwrap();
            output
        });
    let wire=format!("HTTP/1.1 {} Test\r\ncontent-type: application/json\r\ncontent-length: {}\r\n{extras}connection: close\r\n\r\n{}",response.status,response.body.len(),response.body);
    let _ = socket.write_all(wire.as_bytes()).await;
}
fn repo() -> RepoRef {
    RepoRef::new("Team/Sub", "Project")
}
fn project() -> Value {
    json!({"id":73,"path_with_namespace":"Team/Sub/Project","web_url":format!("{INSTANCE}/Team/Sub/Project"),"default_branch":"main"})
}
fn mr() -> Value {
    json!({"iid":7,"web_url":format!("{INSTANCE}/Team/Sub/Project/-/merge_requests/7"),"title":"Actual existing title","description":"Actual body","state":"opened","draft":false,"source_project_id":73,"target_project_id":73,"source_branch":"feature","target_branch":"main","author":{"username":"alice"},"sha":"remote-A","detailed_merge_status":"checking","created_at":"2026-09-27T00:00:00Z","updated_at":"2026-09-27T00:00:00Z"})
}
fn identity(branch: &str) -> ReviewBranchIdentity {
    ReviewBranchIdentity {
        instance_base_url: INSTANCE.into(),
        project_id: 73,
        project_path: Some("Team/Sub/Project".into()),
        branch: branch.into(),
    }
}
fn input() -> NewPullRequest {
    NewPullRequest {
        title: "Requested new title".into(),
        body: Some("Requested body".into()),
        source_branch: "feature".into(),
        target_branch: "main".into(),
        draft: false,
    }
}

#[test]
fn instance_canonicalization_and_boundaries_are_independent_of_transport() {
    assert_eq!(
        GitlabInstance::parse("GitLab.COM:443/").unwrap().as_str(),
        "https://gitlab.com"
    );
    let i = GitlabInstance::parse("https://Git.Example:8443/forge/").unwrap();
    assert_eq!(i.as_str(), INSTANCE);
    assert!(i.contains_url(&format!("{INSTANCE}/Team/Sub/Project")));
    for bad in [
        "https://git.example:8443/forge2/project",
        "https://git.example/forge/project",
        "https://git.example:8443/forge/../escape",
        "https://git.example:8443/forge/%2e%2e/escape",
        "https://alice@git.example:8443/forge/project",
    ] {
        assert!(!i.contains_url(bad), "{bad}");
    }
    for bad in [
        "http://git.example/forge",
        "https://git.example/forge?x=1",
        "https://git.example/forge#frag",
        "https://git.example/a/../forge",
        "https://git.example/a%2fforge",
        "https://git.example/for\\ge",
        "https://git.exa\nmple/forge",
        "https://*.example/forge",
    ] {
        assert!(GitlabInstance::parse(bad).is_err(), "{bad}");
    }
    assert!(GitlabDescriptor::with_loopback_endpoint(i, "https://other.example/forge").is_err());
}

#[tokio::test]
async fn nested_projects_branches_and_credentials_use_the_right_endpoint() {
    let f = Fixture::new(|r| {
        if r.path.contains("repository/branches") {
            reply(
                200,
                json!([{"name":"feature/a","commit":{"id":"sha-A"},"protected":false}]),
            )
        } else {
            reply(200, project())
        }
    })
    .await;
    let sc = f.provider();
    let p = sc.get_repo("Team/Sub", "Project").await.unwrap();
    assert_eq!(p.owner, "Team/Sub");
    assert_eq!(p.default_branch.as_deref(), Some("main"));
    let branches = sc
        .list_remote_branches(
            "Team/Sub",
            "Project",
            Some("feature/"),
            PageParams::first(20),
        )
        .await
        .unwrap();
    assert_eq!(branches.items[0].commit_sha.as_deref(), Some("sha-A"));
    *f.credentials.token.lock().unwrap() = Some("rotated-token".into());
    sc.get_repo("Team/Sub", "Project").await.unwrap();
    let requests = f.requests();
    assert_eq!(
        requests[0].path,
        "/fixture/api/v4/projects/Team%2FSub%2FProject"
    );
    assert!(requests[1].path.contains("search=%5Efeature%2F"));
    assert!(requests[0].headers.contains("Bearer fixture-token"));
    assert!(requests[2].headers.contains("Bearer rotated-token"));
    assert!(f
        .credentials
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|s| s == INSTANCE));
    *f.credentials.token.lock().unwrap() = None;
    assert!(matches!(
        sc.get_repo("Team/Sub", "Project").await,
        Err(Error::NotConfigured(_))
    ));
    assert_eq!(f.requests().len(), 3);
}

#[tokio::test]
async fn primary_denial_is_typed_and_never_includes_response_secrets() {
    for (status, kind) in [
        (401, ProviderFailureKind::CredentialRejected),
        (403, ProviderFailureKind::ResourceDenied),
        (404, ProviderFailureKind::ResourceDenied),
    ] {
        let f = Fixture::new(move |_| {
            reply(status, json!({"message":"echo fixture-token private-body"}))
        })
        .await;
        let error = f.provider().get_pr(&repo(), 7).await.unwrap_err();
        assert!(
            matches!(error,Error::Provider(ProviderFailure {kind:k,status:Some(s)}) if s==status && k==kind)
        );
        assert!(!format!("{error:?}").contains("fixture-token"));
        assert!(!error.to_string().contains("private-body"));
    }
}

#[tokio::test]
async fn redirects_are_refused_before_credentials_can_cross_an_instance() {
    let receiver = Fixture::new(|_| reply(200, mr())).await;
    let location = format!("{}/api/v4/leak", receiver.endpoint);
    let origin = Fixture::new(move |_| Reply {
        status: 302,
        headers: vec![("location".into(), location.clone())],
        body: String::new(),
    })
    .await;
    assert!(origin.provider().get_pr(&repo(), 7).await.is_err());
    assert!(receiver.requests().is_empty());
}

#[tokio::test]
async fn pagination_cursors_are_bound_to_query_and_logical_request() {
    let f = Fixture::new(|r| {
        let mut res = reply(200, json!([project()]));
        res.headers.push((
            "x-next-page".into(),
            if r.path.contains("page=2") { "" } else { "2" }.into(),
        ));
        res
    })
    .await;
    let sc = f.provider();
    let first = sc
        .search_repos("first", PageParams::first(1))
        .await
        .unwrap();
    let cursor = first.next_cursor.unwrap();
    assert!(matches!(
        sc.search_repos(
            "other",
            PageParams {
                limit: 1,
                cursor: Some(cursor.clone())
            }
        )
        .await,
        Err(Error::Config(_))
    ));
    assert_eq!(f.requests().len(), 1);
    let second = sc
        .search_repos(
            "first",
            PageParams {
                limit: 1,
                cursor: Some(cursor),
            },
        )
        .await
        .unwrap();
    assert!(second.next_cursor.is_none());
}

#[tokio::test]
async fn pagination_cannot_follow_foreign_links_or_loop() {
    for header in [
        (
            "link",
            "<https://other.example/api/v4/projects?page=2>; rel=\"next\"",
        ),
        ("x-next-page", "1"),
    ] {
        let f = Fixture::new(move |_| Reply {
            status: 200,
            headers: vec![(header.0.into(), header.1.into())],
            body: json!([project()]).to_string(),
        })
        .await;
        assert!(f.provider().list_repos(PageParams::first(1)).await.is_err());
        assert_eq!(f.requests().len(), 1);
    }
}

#[tokio::test]
async fn fork_and_missing_project_metadata_remain_readable_but_not_reusable() {
    for source in [json!(91), Value::Null] {
        let f = Fixture::new(move |_| {
            let mut v = mr();
            v["source_project_id"] = source.clone();
            reply(200, v)
        })
        .await;
        let detail = f.provider().review_details(&repo(), 7).await.unwrap();
        assert!(!detail.matches_open(&identity("feature"), &identity("main")));
        assert_eq!(detail.review.head_sha.as_deref(), Some("remote-A"));
    }
}

#[tokio::test]
async fn unknown_merge_status_is_unknown_not_passing_or_known_blocked() {
    let f = Fixture::new(|_| {
        let mut v = mr();
        v["detailed_merge_status"] = json!("future-status");
        reply(200, v)
    })
    .await;
    let detail = f.provider().get_pr(&repo(), 7).await.unwrap();
    assert_eq!(detail.mergeable, None);
    assert_eq!(detail.mergeable_state.as_deref(), Some("unknown"));
}

fn observation_reply(r: &Request) -> Reply {
    if r.path.contains("/discussions") {
        return reply(
            200,
            json!([{ "notes":[{"id":1,"body":"Comment","author":{"username":"alice"},"system":false,"created_at":"now","resolvable":true,"resolved":false},{"id":2,"body":"Reply","author":{"username":"bob"},"system":false,"created_at":"now","resolvable":false}] }]),
        );
    }
    if r.path.ends_with("/approvals") {
        return reply(
            200,
            json!({"approved":false,"approvals_required":2,"approvals_left":1,"approved_by":[{"user":{"username":"alice"}}]}),
        );
    }
    if r.path.contains("/pipelines/") {
        return reply(
            200,
            json!([{"name":"optional","status":"failed","allow_failure":true},{"name":"required","status":"manual","allow_failure":false}]),
        );
    }
    if r.path.ends_with("/merge_requests/7") {
        let mut v = mr();
        v["head_pipeline"] = json!({"id":19,"project_id":91,"sha":"remote-A","status":"running"});
        return reply(200, v);
    }
    let mut p = project();
    p["only_allow_merge_if_pipeline_succeeds"] = json!(true);
    p["only_allow_merge_if_all_discussions_are_resolved"] = json!(true);
    reply(200, p)
}

#[tokio::test]
async fn observation_never_attributes_an_old_pipeline_to_the_current_mr_head() {
    for pipeline_sha in [Some("old-head"), Some("merged-result"), None, Some("")] {
        let fixture = Fixture::new(move |request| {
            if request.path.ends_with("/merge_requests/7") {
                let mut body = mr();
                body["head_pipeline"] =
                    json!({"id":19,"project_id":73,"sha":pipeline_sha,"status":"success"});
                return reply(200, body);
            }
            if request.path.contains("/pipelines/") {
                return reply(200, json!([]));
            }
            observation_reply(request)
        })
        .await;
        let observed = fixture.provider().observe_review(&repo(), 7).await.unwrap();
        assert!(
            !observed.signals.checks_known,
            "pipeline {pipeline_sha:?} cannot establish current-head success"
        );
        assert_eq!(observed.availability.checks, ProviderAvailability::Unknown);
        assert_ne!(
            observed.signals.checks_head_sha.as_deref(),
            Some("remote-A")
        );
        assert_eq!(
            observed.signals.checks_head_sha.as_deref(),
            pipeline_sha.filter(|sha| !sha.is_empty())
        );
        assert!(
            !fixture
                .provider()
                .mergeability(&repo(), 7)
                .await
                .unwrap()
                .required_checks_passed
        );
        assert!(fixture
            .requests()
            .iter()
            .all(|request| !request.path.contains("/pipelines/")));
    }
}

#[tokio::test]
async fn observation_uses_the_mr_pipeline_project_and_head_with_honest_checks_and_threads() {
    let f = Fixture::new(observation_reply).await;
    let o = f.provider().observe_review(&repo(), 7).await.unwrap();
    assert_eq!(o.signals.checks_head_sha.as_deref(), Some("remote-A"));
    assert!(o.signals.checks_known);
    assert_eq!(
        o.signals.checks[1].state,
        intent_sourcecontrol::CheckState::Neutral
    );
    assert!(!o.signals.checks[1].is_required);
    assert_eq!(
        o.signals.checks[2].state,
        intent_sourcecontrol::CheckState::Pending
    );
    assert!(o.signals.checks[2].is_required);
    assert_eq!(o.threads.unwrap().unresolved, 1);
    assert_eq!(o.conversation_count, Some(0));
    assert_eq!(
        o.signals
            .branch_rules
            .unwrap()
            .required_approving_review_count,
        Some(2)
    );
    assert!(f.requests().iter().any(|r| r
        .path
        .starts_with("/fixture/api/v4/projects/91/pipelines/19/jobs")));
}

#[tokio::test]
async fn optional_denials_transients_and_rate_limits_remain_local_and_explicit() {
    for (status, expected) in [
        (403, ProviderAvailability::Restricted),
        (404, ProviderAvailability::Unavailable),
        (503, ProviderAvailability::Transient),
        (429, ProviderAvailability::RateLimited),
    ] {
        let f = Fixture::new(move |r| {
            if r.path.ends_with("/approvals") {
                reply(status, Value::Null)
            } else {
                observation_reply(r)
            }
        })
        .await;
        let sc = f.provider();
        let o = sc.observe_review(&repo(), 7).await.unwrap();
        assert_eq!(o.availability.approvals, expected);
        assert_eq!(o.details.review.number, 7);
        assert_eq!(o.reviews, None);
        assert_eq!(o.signals.review_decision, None);
        if status == 429 {
            assert!(matches!(
                sc.merge_requirements(&repo(), 7).await,
                Err(Error::RateLimited(_))
            ));
            assert_eq!(sc.rate_limit_status().await.unwrap().remaining, Some(0));
        }
    }
}

#[tokio::test]
async fn unreadable_discussions_are_not_reported_as_zero_and_missing_ci_is_not_green() {
    let f = Fixture::new(|r| {
        if r.path.contains("/discussions") {
            return reply(403, Value::Null);
        }
        if r.path.ends_with("/merge_requests/7") {
            return reply(200, mr());
        }
        observation_reply(r)
    })
    .await;
    let sc = f.provider();
    let o = sc.observe_review(&repo(), 7).await.unwrap();
    assert_eq!(o.conversation_count, None);
    assert_eq!(o.availability.discussions, ProviderAvailability::Restricted);
    assert!(!o.signals.checks_known);
    assert_eq!(
        o.signals.checks[0].state,
        intent_sourcecontrol::CheckState::Pending
    );
    assert!(
        !sc.mergeability(&repo(), 7)
            .await
            .unwrap()
            .required_checks_passed
    );
    assert!(sc.pr_observation(&repo(), 7).await.is_err());
}

#[tokio::test]
async fn unknown_project_pair_is_rejected_before_any_request() {
    let f = Fixture::new(|_| reply(500, Value::Null)).await;
    let sc = f.provider();
    for (id, instance) in [(0, INSTANCE), (91, INSTANCE), (73, "https://other.example")] {
        let mut source = identity("feature");
        source.project_id = id;
        source.instance_base_url = instance.into();
        assert!(sc
            .create_same_project(&repo(), input(), &source, &identity("main"))
            .await
            .is_err());
    }
    assert!(f.requests().is_empty());
}

fn create_reply(r: &Request) -> Reply {
    if r.method == "POST" {
        return reply(201, mr());
    }
    if r.path.contains("/repository/branches/") {
        let branch = r.path.rsplit('/').next().unwrap();
        return reply(200, json!({"name":branch,"commit":{"id":"remote-A"}}));
    }
    if r.path.contains("/merge_requests?") {
        return reply(200, json!([]));
    }
    reply(200, project())
}

#[tokio::test]
async fn create_uses_only_confirmed_same_project_remote_branches_and_reports_actual_sha() {
    let f = Fixture::new(create_reply).await;
    let result = f
        .provider()
        .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
        .await
        .unwrap();
    assert_eq!(result.outcome, ReviewCreateOutcome::Created);
    assert_eq!(
        result.details.confirmed_state,
        Some(ConfirmedReviewState::Open)
    );
    assert_eq!(result.details.confirmed_draft, Some(false));
    assert_eq!(result.details.review.head_sha.as_deref(), Some("remote-A"));
    let requests = f.requests();
    let writes: Vec<_> = requests.iter().filter(|r| r.method != "GET").collect();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].path, "/fixture/api/v4/projects/73/merge_requests");
    assert_eq!(writes[0].body["source_branch"], "feature");
    assert_eq!(writes[0].body["title"], "Requested new title");
    assert!(writes[0].body.get("target_project_id").is_none());
}

#[tokio::test]
async fn matching_open_review_is_reused_without_modifying_actual_title_body_or_draft() {
    let f = Fixture::new(|r| {
        if r.path.contains("/merge_requests?") {
            let mut v = mr();
            v["draft"] = json!(true);
            reply(200, json!([v]))
        } else {
            create_reply(r)
        }
    })
    .await;
    let result = f
        .provider()
        .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
        .await
        .unwrap();
    assert_eq!(result.outcome, ReviewCreateOutcome::Reused);
    assert_eq!(
        result.details.confirmed_state,
        Some(ConfirmedReviewState::Open)
    );
    assert_eq!(result.details.confirmed_draft, Some(true));
    assert!(result.details.review.draft);
    assert_eq!(result.details.review.title, "Actual existing title");
    assert_eq!(result.details.review.body.as_deref(), Some("Actual body"));
    assert!(f.requests().iter().all(|r| r.method == "GET"));
}

#[tokio::test]
async fn incomplete_matching_open_metadata_blocks_duplicate_post() {
    for missing in [
        "source_project_id",
        "target_project_id",
        "source_branch",
        "target_branch",
    ] {
        let f = Fixture::new(move |r| {
            if r.path.contains("/merge_requests?") {
                let mut v = mr();
                v.as_object_mut().unwrap().remove(missing);
                reply(200, json!([v]))
            } else {
                create_reply(r)
            }
        })
        .await;
        assert!(
            f.provider()
                .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
                .await
                .is_err(),
            "missing {missing}"
        );
        assert!(f.requests().iter().all(|r| r.method == "GET"));
    }
}

#[tokio::test]
async fn changed_project_or_missing_remote_branch_prevents_post() {
    for changed_project in [true, false] {
        let f = Fixture::new(move |r| {
            if changed_project && !r.path.contains("merge_requests") {
                let mut p = project();
                p["id"] = json!(99);
                return reply(200, p);
            }
            if r.path.contains("/repository/branches/") {
                return reply(404, Value::Null);
            }
            create_reply(r)
        })
        .await;
        assert!(f
            .provider()
            .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
            .await
            .is_err());
        assert!(f.requests().iter().all(|r| r.method == "GET"));
    }
}

#[tokio::test]
async fn uncertain_write_is_never_replayed_and_partial_response_is_not_a_full_review() {
    for status in [200, 408, 503] {
        let f = Fixture::new(move |r| {
            if r.method == "POST" {
                reply(status, json!({"iid":7,"web_url":"hidden"}))
            } else {
                create_reply(r)
            }
        })
        .await;
        let err = f
            .provider()
            .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Provider(ProviderFailure {
                kind: ProviderFailureKind::WriteUncertain,
                ..
            })
        ));
        assert_eq!(
            f.requests().iter().filter(|r| r.method == "POST").count(),
            1
        );
    }
}

#[tokio::test]
async fn malformed_optional_signals_never_claim_complete_or_passing_evidence() {
    for broken in [
        "pipeline",
        "job-status",
        "job-policy",
        "policy",
        "approvals",
        "discussion",
    ] {
        let f = Fixture::new(move |r| {
            let mut response = observation_reply(r);
            let mut body: Value = serde_json::from_str(&response.body).unwrap();
            match broken {
                "pipeline" if r.path.ends_with("/merge_requests/7") => {
                    body["head_pipeline"]["status"] = json!("future-status");
                }
                "job-status" if r.path.contains("/pipelines/") => {
                    body[0]["status"] = json!("future-status");
                }
                "job-policy" if r.path.contains("/pipelines/") => {
                    body[0].as_object_mut().unwrap().remove("allow_failure");
                }
                "policy" if r.path.ends_with("Team%2FSub%2FProject") => {
                    body.as_object_mut()
                        .unwrap()
                        .remove("only_allow_merge_if_pipeline_succeeds");
                }
                "approvals" if r.path.ends_with("/approvals") => {
                    body = json!({"approved":true});
                }
                "discussion" if r.path.contains("/discussions") => {
                    body[0]["notes"][0]
                        .as_object_mut()
                        .unwrap()
                        .remove("resolved");
                }
                _ => {}
            }
            response.body = body.to_string();
            response
        })
        .await;
        let o = f.provider().observe_review(&repo(), 7).await.unwrap();
        match broken {
            "policy" => {
                assert_eq!(o.availability.policy, ProviderAvailability::Unknown);
                assert!(!o.signals.checks_known);
            }
            "approvals" => {
                assert_eq!(o.availability.approvals, ProviderAvailability::Unknown);
                assert_eq!(o.signals.review_decision, None);
                assert_eq!(o.reviews, None);
            }
            "discussion" => {
                assert_eq!(o.availability.discussions, ProviderAvailability::Unknown);
                assert_eq!(o.threads, None);
                assert_eq!(o.conversation_count, None);
            }
            _ => {
                assert_eq!(
                    o.availability.checks,
                    ProviderAvailability::Unknown,
                    "{broken}"
                );
                assert!(!o.signals.checks_known, "{broken}");
            }
        }
    }
}

#[tokio::test]
async fn review_lists_reject_foreign_logical_urls() {
    let f = Fixture::new(|_| {
        let mut v = mr();
        v["web_url"] = json!("https://another.example/Team/Sub/Project/-/merge_requests/7");
        reply(200, json!([v]))
    })
    .await;
    assert!(f
        .provider()
        .list_prs(&repo(), PrQuery::default())
        .await
        .is_err());
}

#[tokio::test]
async fn closed_review_list_includes_merged_and_unmerged_closed() {
    let f = Fixture::new(|request| {
        let state = |name, number| {
            let mut value = mr();
            value["state"] = json!(name);
            value["iid"] = json!(number);
            value["web_url"] = json!(format!(
                "{INSTANCE}/Team/Sub/Project/-/merge_requests/{number}"
            ));
            value
        };
        // Respect the actual server state filter: `closed` excludes merged MRs.
        let items = if request.path.contains("state=closed") {
            vec![state("closed", 8)]
        } else {
            vec![state("opened", 7), state("closed", 8), state("merged", 9)]
        };
        reply(200, json!(items))
    })
    .await;
    let page = f
        .provider()
        .list_prs(
            &repo(),
            PrQuery {
                state: Some(PrState::Closed),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        page.items
            .iter()
            .map(|item| item.number)
            .collect::<Vec<_>>(),
        vec![8, 9]
    );
    assert_eq!(page.items[0].state, PrState::Closed);
    assert_eq!(page.items[1].state, PrState::Merged);
    assert_eq!(f.requests().len(), 1);
}

#[tokio::test]
async fn closed_review_list_keeps_an_empty_page_continuation() {
    let f = Fixture::new(|request| {
        let query = reqwest::Url::parse(&format!("http://fixture{}", request.path)).unwrap();
        let page = query.query_pairs().find(|(key, _)| key == "page");
        if page.is_some_and(|(_, value)| value == "2") {
            let mut value = mr();
            value["state"] = json!("merged");
            let mut response = reply(200, json!([value]));
            response.headers.push(("x-next-page".into(), String::new()));
            response
        } else if request.path.contains("state=closed") {
            reply(200, json!([]))
        } else {
            let mut response = reply(200, json!([mr()]));
            response.headers.push(("x-next-page".into(), "2".into()));
            response
        }
    })
    .await;
    let provider = f.provider();
    let query = PrQuery {
        state: Some(PrState::Closed),
        limit: Some(1),
        ..Default::default()
    };
    let first = provider.list_prs(&repo(), query.clone()).await.unwrap();
    assert!(first.items.is_empty());
    assert!(
        first.next_cursor.is_some(),
        "an empty filtered page is not exhaustion"
    );
    let second = provider
        .list_prs(
            &repo(),
            PrQuery {
                cursor: first.next_cursor,
                ..query
            },
        )
        .await
        .unwrap();
    assert_eq!(second.items.len(), 1);
    assert_eq!(second.items[0].state, PrState::Merged);
    assert!(second.next_cursor.is_none());
    assert_eq!(f.requests().len(), 2);
}

#[tokio::test]
async fn retiring_the_injected_scope_between_branch_reads_prevents_create() {
    let retired = Arc::new(Mutex::new(None::<Arc<Credentials>>));
    let seen = retired.clone();
    let f = Fixture::new(move |r| {
        if r.path.ends_with("/repository/branches/main") {
            *seen.lock().unwrap().as_ref().unwrap().token.lock().unwrap() = None;
        }
        create_reply(r)
    })
    .await;
    *retired.lock().unwrap() = Some(f.credentials.clone());
    assert!(matches!(
        f.provider()
            .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
            .await,
        Err(Error::NotConfigured(_))
    ));
    assert!(f.requests().iter().all(|r| r.method == "GET"));
}

#[tokio::test]
async fn unsupported_write_capabilities_do_not_send_requests() {
    let f = Fixture::new(|_| reply(500, Value::Null)).await;
    let sc = f.provider();
    let cap = sc.capabilities();
    assert!(!cap.squash_merge);
    assert!(!cap.rebase_merge);
    assert!(!cap.review_required_changes);
    assert!(!cap.draft_prs);
    assert!(cap.issues && cap.check_runs);
    assert!(matches!(
        sc.update_branch(&repo(), 7).await,
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(
        sc.create_issue(&repo(), "title", None).await,
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(
        sc.resolve_thread("id").await,
        Err(Error::Unsupported(_))
    ));
    assert!(f.requests().is_empty());
}

#[tokio::test]
async fn project_issue_and_mr_search_keep_distinct_paths_and_pagination() {
    let f=Fixture::new(|r| if r.path.contains("/issues") {reply(200,json!([{"iid":7,"title":"Issue","description":null,"state":"opened","web_url":format!("{INSTANCE}/Team/Sub/Project/-/issues/7"),"author":{"username":"alice"},"created_at":"now","updated_at":"now"}]))} else {reply(200,json!([mr()]))}).await;
    let sc = f.provider();
    let issues = sc
        .list_issues(
            &repo(),
            IssueQuery {
                search: Some("needle".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let prs = sc
        .list_prs(
            &repo(),
            PrQuery {
                search: Some("needle".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(issues.items[0].number, prs.items[0].number);
    assert_ne!(issues.items[0].url, prs.items[0].url);
}

#[tokio::test]
async fn ci_policy_distinguishes_skipped_optional_and_missing_pipelines() {
    for (required, skipped_allowed, pipeline_status, known, passed) in [
        (true, Some(true), Some("skipped"), true, true),
        (true, Some(false), Some("skipped"), true, false),
        (true, None, Some("skipped"), false, false),
        (false, None, None, true, true),
        (true, None, None, false, false),
        (true, None, Some("future-state"), false, false),
    ] {
        let f = Fixture::new(move |r| {
            if r.path.ends_with("/merge_requests/7") {
                let mut v = mr();
                if let Some(status) = pipeline_status {
                    v["head_pipeline"] = json!({"id":19,"sha":"remote-A","status":status});
                }
                return reply(200, v);
            }
            if r.path.contains("/pipelines/") {
                return reply(200, json!([]));
            }
            if r.path.ends_with("Team%2FSub%2FProject") {
                let mut v = project();
                v["only_allow_merge_if_pipeline_succeeds"] = json!(required);
                v["only_allow_merge_if_all_discussions_are_resolved"] = json!(false);
                v["allow_merge_on_skipped_pipeline"] = json!(skipped_allowed);
                return reply(200, v);
            }
            observation_reply(r)
        })
        .await;
        let sc = f.provider();
        let o = sc.observe_review(&repo(), 7).await.unwrap();
        assert_eq!(o.signals.checks_known, known, "{pipeline_status:?}");
        assert_eq!(
            sc.mergeability(&repo(), 7)
                .await
                .unwrap()
                .required_checks_passed,
            passed,
            "{pipeline_status:?}"
        );
    }
}

#[tokio::test]
async fn file_and_commit_status_reads_encode_refs_and_follow_the_confirmed_commit() {
    let f = Fixture::new(|r| {
        if r.path.contains("/repository/files/") {
            return reply(200, json!({"encoding":"base64", "content":"aGVsbG8=\n"}));
        }
        if r.path.contains("/repository/commits/") {
            return if r.path.contains("/statuses") {
                reply(200, json!([{"name":"external","status":"success","target_url":"https://ci.example"}]))
            } else { reply(200, json!({"id":"confirmed-sha"})) };
        }
        if r.path.contains("/pipelines/19/jobs") {
            return reply(200, json!([{"name":"build","status":"success","allow_failure":false}]));
        }
        let mut response = reply(200, json!([{"id":19,"status":"success"}]));
        response.headers.push(("x-next-page".into(), String::new()));
        response
    }).await;
    let sc = f.provider();
    assert_eq!(
        sc.get_file_content(&repo(), "a/b.txt", Some("feature/a"))
            .await
            .unwrap(),
        Some("hello".into())
    );
    let checks = sc.check_runs(&repo(), "feature/a").await.unwrap();
    assert_eq!(
        checks.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        ["external", "GitLab pipeline", "build"]
    );
    let requests = f.requests();
    assert!(requests[0]
        .path
        .contains("/files/a%2Fb.txt?ref=feature%2Fa"));
    assert!(requests[1].path.ends_with("/commits/feature%2Fa"));
    assert!(requests[2].path.contains("/commits/confirmed-sha/statuses"));
    assert!(requests[3].path.contains("sha=confirmed-sha"));
}

#[tokio::test]
async fn discussion_comments_keep_reply_and_instance_qualified_thread_identity() {
    let f = Fixture::new(|_| reply(200, json!([{"id":"discussion-1","notes":[
        {"id":1,"type":"DiffNote","body":"Root","author":{"username":"alice"},"position":{"new_path":"src/a.rs","new_line":9},"resolvable":true,"resolved":false,"system":false,"created_at":"now","updated_at":"now"},
        {"id":2,"type":"DiffNote","body":"Reply","author":{"username":"bob"},"resolvable":false,"system":false,"created_at":"now","updated_at":"now"}
    ]}]))).await;
    let sc = f.provider();
    let comments = sc
        .list_review_comments(&repo(), 7, PageParams::first(20))
        .await
        .unwrap();
    assert_eq!(comments.items[1].in_reply_to_id, Some(1));
    let threads = sc
        .get_review_threads(&repo(), 7, PageParams::first(20))
        .await
        .unwrap();
    assert!(!threads.items[0].is_resolved);
    assert_eq!(threads.items[0].comments[1].path, "src/a.rs");
    assert_eq!(threads.items[0].comments[1].line, Some(9));
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(threads.items[0].id.strip_prefix("gitlab:").unwrap())
        .unwrap();
    let identity: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        identity,
        json!([INSTANCE, "Team/Sub/Project", 7, "discussion-1"])
    );
}

#[tokio::test]
async fn remaining_read_self_filters_are_exact_project_scopes_and_involves_is_unsupported() {
    let f = Fixture::new(|r| {
        assert!(r
            .path
            .contains("/projects/Team%2FSub%2FProject/merge_requests?"));
        reply(200, json!([mr()]))
    })
    .await;
    let sc = f.provider();
    for (involvement, scope) in [
        (PrInvolvement::Created, "created_by_me"),
        (PrInvolvement::Assigned, "assigned_to_me"),
        (PrInvolvement::ReviewRequested, "reviews_for_me"),
    ] {
        sc.list_prs(
            &repo(),
            PrQuery {
                involvement: Some(involvement),
                search: Some("needle/one".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let requests = f.requests();
        let path = &requests.last().unwrap().path;
        assert!(path.contains(&format!("scope={scope}")));
        assert!(path.contains("search=needle%2Fone"));
    }
    assert!(matches!(
        sc.list_prs(
            &repo(),
            PrQuery {
                involvement: Some(PrInvolvement::Involves),
                ..Default::default()
            }
        )
        .await,
        Err(Error::Unsupported(_))
    ));
    assert_eq!(
        f.requests().len(),
        3,
        "no /user or approximate participant fan-out"
    );
}

#[tokio::test]
async fn remaining_read_project_cursor_cannot_cross_connection_query_or_project_order() {
    let f = Fixture::new(|_| reply(200, json!([]))).await;
    let sc = f.provider().with_pagination_scope("original".into());
    let query = PrQuery {
        extra_repos: vec![RepoRef {
            owner: "Team".into(),
            name: "Second".into(),
        }],
        search: Some("needle".into()),
        ..Default::default()
    };
    let first = sc.list_prs(&repo(), query.clone()).await.unwrap();
    assert!(first.items.is_empty());
    let cursor = first
        .next_cursor
        .expect("continue through empty first project");
    let continuation = PrQuery {
        cursor: Some(cursor),
        ..query
    };
    let other = f.provider().with_pagination_scope("replacement".into());
    assert!(matches!(
        other.list_prs(&repo(), continuation.clone()).await,
        Err(Error::Config(_))
    ));
    assert!(matches!(
        sc.list_prs(
            &repo(),
            PrQuery {
                search: Some("changed".into()),
                ..continuation.clone()
            }
        )
        .await,
        Err(Error::Config(_))
    ));
    assert!(matches!(
        sc.list_prs(
            &repo(),
            PrQuery {
                extra_repos: vec![RepoRef {
                    owner: "Other".into(),
                    name: "Second".into()
                }],
                ..continuation.clone()
            }
        )
        .await,
        Err(Error::Config(_))
    ));
    assert_eq!(f.requests().len(), 1);
    let second = sc.list_prs(&repo(), continuation).await.unwrap();
    assert!(second.next_cursor.is_none());
    assert!(f.requests()[1]
        .path
        .contains("/projects/Team%2FSecond/merge_requests"));
}

fn complete_note(id: u64, kind: Value, resolvable: bool, resolved: Value) -> Value {
    let mut note = json!({"id":id,"body":"same body","author":{"username":"alice"},"created_at":"now","system":false,"resolvable":resolvable});
    note["type"] = kind;
    note["resolved"] = resolved;
    note
}

#[tokio::test]
async fn remaining_read_discussions_include_each_kind_with_canonical_identity_and_resolution() {
    let f = Fixture::new(|r| {
        assert!(r.path.contains("/merge_requests/7/discussions?"));
        let mut diff = complete_note(4, json!("DiffNote"), true, json!(false));
        diff["position"] = json!({"new_path":"src/a.rs","new_line":9,"head_sha":"a".repeat(40)});
        reply(200, json!([
            {"id":"standalone","individual_note":true,"notes":[complete_note(1, Value::Null, false, json!(false))]},
            {"id":"general","individual_note":false,"notes":[complete_note(2,json!("DiscussionNote"),false,Value::Null),complete_note(3,json!("DiscussionNote"),false,Value::Null)]},
            {"id":"diff","individual_note":false,"notes":[diff,complete_note(5,json!("DiffNote"),false,Value::Null)]},
            {"id":"resolved","individual_note":false,"notes":[complete_note(6,json!("DiscussionNote"),true,json!(true))]},
            {"id":"unknown","individual_note":false,"notes":[complete_note(7,json!("DiscussionNote"),true,Value::Null)]}
        ]))
    }).await;
    let page = f
        .provider()
        .list_discussions(&repo(), 7, PageParams::first(20))
        .await
        .unwrap();
    assert_eq!(page.items.len(), 5);
    assert_eq!(page.items.iter().map(|d| d.notes.len()).sum::<usize>(), 7);
    let standalone = &page.items[0];
    assert!(standalone.individual_note);
    assert!(!standalone.notes[0].resolvable);
    assert_eq!(standalone.notes[0].resolved, None);
    assert_eq!(standalone.notes[0].path, None);
    assert_eq!(standalone.notes[0].position_head_sha, None);
    let general = &page.items[1];
    assert_eq!(
        general.notes[1].in_reply_to_id.as_ref(),
        Some(&general.notes[0].id)
    );
    assert_ne!(
        general.notes[0].id, standalone.notes[0].id,
        "identical bodies are distinct notes"
    );
    let diff = &page.items[2];
    assert_eq!(diff.notes[0].path.as_deref(), Some("src/a.rs"));
    assert_eq!(diff.notes[0].line, Some(9));
    assert_eq!(
        diff.notes[0].position_head_sha.as_deref(),
        Some("a".repeat(40).as_str())
    );
    assert_eq!(diff.notes[0].resolved, Some(false));
    assert_eq!(
        diff.notes[1].in_reply_to_id.as_ref(),
        Some(&diff.notes[0].id)
    );
    assert_eq!(
        diff.notes[1].path, None,
        "a reply does not invent its own diff anchor"
    );
    assert_eq!(diff.notes[1].position_head_sha, None);
    assert_eq!(page.items[3].notes[0].resolved, Some(true));
    assert_eq!(page.items[4].notes[0].resolved, None);
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(general.id.strip_prefix("gitlab:").unwrap())
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&raw).unwrap(),
        json!([INSTANCE, "Team/Sub/Project", 7, "general"])
    );
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(general.notes[0].id.strip_prefix("gitlab-note:").unwrap())
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&raw).unwrap(),
        json!([INSTANCE, "Team/Sub/Project", 7, 2])
    );
    assert_eq!(
        f.requests().len(),
        1,
        "no separate notes or legacy comments fetch"
    );
}

#[tokio::test]
async fn remaining_read_discussions_refuse_ambiguous_identity_and_resolvability() {
    for mode in 0..4 {
        let f = Fixture::new(move |_| {
            let mut note = complete_note(1, Value::Null, false, Value::Null);
            if mode == 0 {
                note.as_object_mut().unwrap().remove("resolvable");
            }
            let mut thread = json!({"id":"one","individual_note":false,"notes":[note.clone()]});
            if mode == 1 {
                thread["notes"] = json!([note.clone(), note]);
            }
            if mode == 2 {
                thread.as_object_mut().unwrap().remove("individual_note");
            }
            reply(
                200,
                if mode == 3 {
                    json!([thread.clone(), thread])
                } else {
                    json!([thread])
                },
            )
        })
        .await;
        assert!(matches!(
            f.provider()
                .list_discussions(&repo(), 7, PageParams::first(20))
                .await,
            Err(Error::Decode(_))
        ));
        assert_eq!(f.requests().len(), 1);
    }
}

#[tokio::test]
async fn remaining_read_discussion_empty_page_continues_and_failure_retains_quota() {
    let f = Fixture::new(|r| {
        if r.path.contains("page=2&") {
            let mut response = reply(429, json!({"message":"slow down"}));
            response.headers.push(("retry-after".into(), "60".into()));
            return response;
        }
        let mut note = complete_note(1, Value::Null, false, Value::Null);
        note["system"] = json!(true);
        let mut response = reply(
            200,
            json!([{"id":"system","individual_note":true,"notes":[note]}]),
        );
        response.headers.push(("x-next-page".into(), "2".into()));
        response
    })
    .await;
    let sc = f.provider();
    let first = sc
        .list_discussions(&repo(), 7, PageParams::first(20))
        .await
        .unwrap();
    assert!(first.items.is_empty());
    let cursor = first
        .next_cursor
        .expect("system-only page still has continuation");
    assert!(matches!(
        sc.list_discussions(
            &repo(),
            8,
            PageParams {
                limit: 20,
                cursor: Some(cursor.clone())
            }
        )
        .await,
        Err(Error::Config(_))
    ));
    assert!(matches!(
        sc.list_discussions(
            &repo(),
            7,
            PageParams {
                limit: 20,
                cursor: Some(cursor)
            }
        )
        .await,
        Err(Error::RateLimited(_))
    ));
    assert_eq!(sc.rate_limit_status().await.unwrap().remaining, Some(0));
    assert_eq!(f.requests().len(), 2);
}

#[tokio::test]
async fn detail_identity_is_additive_and_absence_never_implies_reuse() {
    let f = Fixture::new(|_| reply(200, mr())).await;
    let mut details = f.provider().review_details(&repo(), 7).await.unwrap();
    let json = serde_json::to_value(&details).unwrap();
    assert_eq!(
        json["source"],
        json!({"instanceBaseUrl":INSTANCE,"projectId":73,"branch":"feature"})
    );
    assert!(json["review"].get("source").is_none());
    assert!(json["review"].get("target").is_none());
    assert!(details.matches_open(&identity("feature"), &identity("main")));
    details.source.as_mut().unwrap().project_id = 0;
    details.target.as_mut().unwrap().project_id = 0;
    let mut source = identity("feature");
    let mut target = identity("main");
    source.project_id = 0;
    target.project_id = 0;
    assert!(!details.matches_open(&source, &target));
}

fn review_with(field: &str, value: Option<&Value>) -> Value {
    let mut review = mr();
    if let Some(value) = value {
        review[field] = value.clone();
    } else {
        review.as_object_mut().unwrap().remove(field);
    }
    review
}

fn ambiguous_review_fields() -> Vec<(&'static str, Option<Value>)> {
    vec![
        ("draft", None),
        ("draft", Some(Value::Null)),
        ("draft", Some(json!("false"))),
        ("draft", Some(json!(0))),
        ("state", None),
        ("state", Some(Value::Null)),
        ("state", Some(json!(false))),
        ("state", Some(json!("unknown-state"))),
        ("state", Some(json!("locked"))),
    ]
}

#[tokio::test]
async fn confirmed_review_metadata_preserves_states_draft_and_legacy_shape() {
    for (state, confirmed) in [
        ("opened", ConfirmedReviewState::Open),
        ("locked", ConfirmedReviewState::Locked),
        ("closed", ConfirmedReviewState::Closed),
        ("merged", ConfirmedReviewState::Merged),
    ] {
        for draft in [false, true] {
            let f = Fixture::new(move |_| {
                let mut value = mr();
                value["state"] = json!(state);
                value["draft"] = json!(draft);
                reply(200, value)
            })
            .await;
            let sc = f.provider();
            let details = sc.review_details(&repo(), 7).await.unwrap();
            assert_eq!(details.confirmed_state, Some(confirmed));
            assert_eq!(details.confirmed_draft, Some(draft));
            let wire = serde_json::to_value(&details).unwrap();
            assert_eq!(wire["confirmedDraft"], json!(draft));
            assert_eq!(
                wire["confirmedState"],
                if state == "opened" { "open" } else { state }
            );
            let legacy = serde_json::to_value(sc.get_pr(&repo(), 7).await.unwrap()).unwrap();
            assert_eq!(wire["review"], legacy);
            assert!(legacy.get("confirmedDraft").is_none());
            assert!(legacy.get("confirmedState").is_none());
            assert_eq!(
                details.matches_open(&identity("feature"), &identity("main")),
                state == "opened"
            );
        }
    }
}

#[tokio::test]
async fn unknown_draft_metadata_never_establishes_reuse() {
    for draft in [
        None,
        Some(Value::Null),
        Some(json!("false")),
        Some(json!(0)),
    ] {
        let f = Fixture::new(move |_| reply(200, review_with("draft", draft.as_ref()))).await;
        let details = f.provider().review_details(&repo(), 7).await.unwrap();
        assert!(!details.review.draft);
        assert_eq!(details.confirmed_draft, None);
        assert_eq!(details.confirmed_state, Some(ConfirmedReviewState::Open));
        assert!(!details.matches_open(&identity("feature"), &identity("main")));
        assert!(serde_json::to_value(&details).unwrap()["confirmedDraft"].is_null());
    }
}

#[tokio::test]
async fn unknown_review_state_metadata_fails_without_synthetic_open() {
    for state in [
        None,
        Some(Value::Null),
        Some(json!("unknown-state")),
        Some(json!(false)),
    ] {
        let f = Fixture::new(move |_| reply(200, review_with("state", state.as_ref()))).await;
        assert!(matches!(
            f.provider().review_details(&repo(), 7).await,
            Err(Error::Decode(_))
        ));
    }
}

#[tokio::test]
async fn ambiguous_review_metadata_blocks_reuse_and_duplicate_post() {
    for (field, value) in ambiguous_review_fields() {
        let f = Fixture::new(move |r| {
            if r.path.contains("/merge_requests?") {
                reply(200, json!([review_with(field, value.as_ref())]))
            } else {
                create_reply(r)
            }
        })
        .await;
        assert!(
            f.provider()
                .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
                .await
                .is_err(),
            "{field}"
        );
        assert!(f.requests().iter().all(|r| r.method == "GET"));
        assert!(f
            .requests()
            .iter()
            .all(|r| !r.path.contains("/repository/branches/")));
    }
}

#[tokio::test]
async fn locked_review_metadata_blocks_reuse_and_duplicate_post() {
    let f = Fixture::new(|r| {
        if r.path.contains("/merge_requests?") {
            reply(200, json!([review_with("state", Some(&json!("locked")))]))
        } else {
            create_reply(r)
        }
    })
    .await;
    assert!(matches!(
        f.provider()
            .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
            .await,
        Err(Error::Conflict(_))
    ));
    assert!(f.requests().iter().all(|r| r.method == "GET"));
}

#[tokio::test]
async fn ambiguous_review_metadata_after_post_is_write_uncertain() {
    for (field, value) in ambiguous_review_fields() {
        let f = Fixture::new(move |r| {
            if r.method == "POST" {
                reply(201, review_with(field, value.as_ref()))
            } else {
                create_reply(r)
            }
        })
        .await;
        assert!(
            matches!(
                f.provider()
                    .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
                    .await,
                Err(Error::Provider(ProviderFailure {
                    kind: ProviderFailureKind::WriteUncertain,
                    ..
                }))
            ),
            "{field}"
        );
        assert_eq!(
            f.requests().iter().filter(|r| r.method == "POST").count(),
            1
        );
    }
}

#[tokio::test]
async fn confirmed_closed_or_merged_metadata_cannot_be_reused() {
    for state in ["closed", "merged"] {
        let f = Fixture::new(move |r| {
            if r.path.contains("/merge_requests?") {
                reply(200, json!([review_with("state", Some(&json!(state)))]))
            } else {
                create_reply(r)
            }
        })
        .await;
        let created = f
            .provider()
            .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
            .await
            .unwrap();
        assert_eq!(created.outcome, ReviewCreateOutcome::Created);
        assert_eq!(
            created.details.confirmed_state,
            Some(ConfirmedReviewState::Open)
        );
        assert_eq!(created.details.confirmed_draft, Some(false));
        assert_eq!(
            f.requests().iter().filter(|r| r.method == "POST").count(),
            1
        );
    }
}

#[tokio::test]
async fn old_detail_metadata_cannot_establish_confirmed_reuse() {
    let f = Fixture::new(|_| reply(200, mr())).await;
    let details = f.provider().review_details(&repo(), 7).await.unwrap();
    let mut old_wire = serde_json::to_value(&details).unwrap();
    old_wire.as_object_mut().unwrap().remove("confirmedDraft");
    old_wire.as_object_mut().unwrap().remove("confirmedState");
    let decoded: ReviewDetails = serde_json::from_value(old_wire).unwrap();
    assert_eq!(decoded.confirmed_draft, None);
    assert_eq!(decoded.confirmed_state, None);
    assert_eq!(decoded.review, details.review);
    assert!(!decoded.matches_open(&identity("feature"), &identity("main")));
}

#[tokio::test]
async fn malformed_and_transient_primary_responses_do_not_invalidate_as_denial() {
    for (status, body, kind) in [
        (200, "not-json", ProviderFailureKind::Unknown),
        (503, "unavailable", ProviderFailureKind::Transient),
        (408, "timeout", ProviderFailureKind::Transient),
    ] {
        let f = Fixture::new(move |_| Reply {
            status,
            headers: vec![],
            body: body.into(),
        })
        .await;
        let error = f.provider().get_pr(&repo(), 7).await.unwrap_err();
        assert!(matches!(error, Error::Provider(ProviderFailure{kind:k,..}) if k==kind));
    }
}

#[tokio::test]
async fn optional_authentication_rejection_fails_the_aggregate_after_primary_success() {
    for endpoint in ["/approvals", "/pipelines/19/jobs", "/discussions"] {
        let f = Fixture::new(move |r| {
            if r.path.split('?').next().unwrap().ends_with(endpoint) {
                reply(401, json!({"message":"credential rejected"}))
            } else {
                observation_reply(r)
            }
        })
        .await;
        let sc = f.provider();
        let error = sc.observe_review(&repo(), 7).await.unwrap_err();
        assert!(
            matches!(
                error,
                Error::Provider(ProviderFailure {
                    kind: ProviderFailureKind::CredentialRejected,
                    status: Some(401)
                })
            ),
            "{endpoint}: {error}"
        );
        assert!(f.requests()[0].path.ends_with("/merge_requests/7"));
        assert!(matches!(
            sc.pr_observation(&repo(), 7).await,
            Err(Error::Provider(ProviderFailure {
                kind: ProviderFailureKind::CredentialRejected,
                ..
            }))
        ));
    }
}

#[tokio::test]
async fn parent_project_denial_cannot_hide_as_missing_optional_policy() {
    for (status, kind) in [
        (401, ProviderFailureKind::CredentialRejected),
        (403, ProviderFailureKind::ProjectDenied),
        (404, ProviderFailureKind::ProjectDenied),
    ] {
        let f = Fixture::new(move |r| {
            if r.path.ends_with("Team%2FSub%2FProject") {
                reply(status, Value::Null)
            } else {
                observation_reply(r)
            }
        })
        .await;
        let sc = f.provider();
        let error = sc.observe_review(&repo(), 7).await.unwrap_err();
        assert!(
            matches!(error, Error::Provider(ProviderFailure{kind:k,status:Some(s)}) if k==kind && s==status)
        );
        assert!(matches!(sc.branch_rules(&repo(), "main").await,
            Err(Error::Provider(ProviderFailure{kind:k,..})) if k==kind));
        assert!(f.requests().iter().all(|r| !r.path.contains("/approvals")));
    }
}

#[tokio::test]
async fn project_denial_during_lookup_or_create_retains_project_scope() {
    for (status, kind) in [
        (401, ProviderFailureKind::CredentialRejected),
        (403, ProviderFailureKind::ProjectDenied),
        (404, ProviderFailureKind::ProjectDenied),
    ] {
        let f = Fixture::new(move |_| reply(status, Value::Null)).await;
        let sc = f.provider();
        let errors = [
            sc.get_repo("Team/Sub", "Project").await.unwrap_err(),
            sc.create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
                .await
                .unwrap_err(),
        ];
        for error in errors {
            assert!(
                matches!(error, Error::Provider(ProviderFailure{kind:k,status:Some(s)}) if k==kind && s==status),
                "{error}"
            );
        }
        assert_eq!(f.requests().len(), 2);
        assert!(f.requests().iter().all(
            |r| r.method == "GET" && r.path == "/fixture/api/v4/projects/Team%2FSub%2FProject"
        ));
    }
}

#[tokio::test]
async fn primary_review_denial_does_not_imply_parent_project_denial() {
    for (status, kind) in [
        (401, ProviderFailureKind::CredentialRejected),
        (403, ProviderFailureKind::ResourceDenied),
        (404, ProviderFailureKind::ResourceDenied),
    ] {
        let f = Fixture::new(move |_| reply(status, Value::Null)).await;
        let error = f.provider().observe_review(&repo(), 7).await.unwrap_err();
        assert!(
            matches!(error, Error::Provider(ProviderFailure{kind:k,status:Some(s)}) if k==kind && s==status),
            "{error}"
        );
        assert_eq!(f.requests().len(), 1);
        assert!(f.requests()[0].path.ends_with("/merge_requests/7"));
    }
}

#[tokio::test]
async fn remote_branch_denial_before_create_does_not_imply_project_denial() {
    for status in [403, 404] {
        let f = Fixture::new(move |r| {
            if r.path.contains("/repository/branches/") {
                reply(status, Value::Null)
            } else {
                create_reply(r)
            }
        })
        .await;
        let error = f
            .provider()
            .create_same_project(&repo(), input(), &identity("feature"), &identity("main"))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Provider(ProviderFailure {
            kind: ProviderFailureKind::ResourceDenied, status: Some(s),
        }) if s == status));
        assert!(f.requests()[0].path.ends_with("Team%2FSub%2FProject"));
        assert!(f.requests().iter().all(|r| r.method == "GET"));
    }
}

#[tokio::test]
async fn optional_rate_limit_retains_retry_after_despite_later_success_headers() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let start = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let f = Fixture::new(move |r| {
        if r.path.ends_with("/approvals") {
            let mut response = reply(429, Value::Null);
            response.headers = vec![
                ("retry-after".into(), "120".into()),
                ("ratelimit-reset".into(), (start + 5).to_string()),
                ("ratelimit-limit".into(), "600".into()),
            ];
            response
        } else {
            let mut response = observation_reply(r);
            response.headers = vec![
                ("ratelimit-remaining".into(), "500".into()),
                ("ratelimit-reset".into(), (start + 5).to_string()),
            ];
            response
        }
    })
    .await;
    let sc = f.provider();
    let observation = sc.observe_review(&repo(), 7).await.unwrap();
    assert_eq!(
        observation.availability.approvals,
        ProviderAvailability::RateLimited
    );
    let quota = sc.rate_limit_status().await.unwrap();
    assert_eq!(quota.remaining, Some(0));
    assert_eq!(quota.limit, Some(600));
    assert!(quota.reset_at.is_some_and(|at| at >= start + 120));
    assert!(matches!(
        sc.merge_requirements(&repo(), 7).await,
        Err(Error::RateLimited(_))
    ));
    assert!(matches!(
        sc.pr_observation(&repo(), 7).await,
        Err(Error::RateLimited(_))
    ));
}

#[tokio::test]
async fn retry_after_resolves_against_the_injected_clock() {
    use std::time::{Duration, UNIX_EPOCH};
    // Far from the real clock, so the exact deadline proves which clock was read.
    let fixed = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    let f = Fixture::new(|_| {
        let mut response = reply(429, json!({"message":"slow down"}));
        response.headers = vec![("retry-after".into(), "30".into())];
        response
    })
    .await;
    let sc = f
        .provider()
        .with_clock(Arc::new(move || fixed) as intent_sourcecontrol::WallClock);
    assert!(matches!(
        sc.pr_observation(&repo(), 7).await,
        Err(Error::RateLimited(_))
    ));
    let quota = sc.rate_limit_status().await.unwrap();
    assert_eq!(quota.reset_at, Some(2_000_000_030));
}

#[derive(Clone, Copy, Debug)]
enum LegacyProjection {
    ReviewDecision,
    MergeRequirements,
    Observation,
    Mergeability,
}

async fn legacy_projection(
    sc: &GitLabSourceControl,
    entry: LegacyProjection,
) -> intent_sourcecontrol::Result<()> {
    match entry {
        LegacyProjection::ReviewDecision => sc.review_decision(&repo(), 7).await.map(|_| ()),
        LegacyProjection::MergeRequirements => sc.merge_requirements(&repo(), 7).await.map(|_| ()),
        LegacyProjection::Observation => sc.pr_observation(&repo(), 7).await.map(|_| ()),
        LegacyProjection::Mergeability => sc.mergeability(&repo(), 7).await.map(|_| ()),
    }
}

async fn assert_legacy_optional_quota(entry: LegacyProjection) {
    use std::time::{SystemTime, UNIX_EPOCH};
    for endpoint in [
        "/discussions",
        "/pipelines/19/jobs",
        "/approvals",
        "Team%2FSub%2FProject",
    ] {
        let start = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let f = Fixture::new(move |r| {
            if r.path.split('?').next().unwrap().ends_with(endpoint) {
                let mut response = reply(429, Value::Null);
                response.headers = vec![
                    ("retry-after".into(), "120".into()),
                    ("ratelimit-reset".into(), (start + 5).to_string()),
                ];
                response
            } else {
                let mut response = observation_reply(r);
                response.headers = vec![
                    ("ratelimit-remaining".into(), "500".into()),
                    ("ratelimit-reset".into(), (start + 5).to_string()),
                ];
                response
            }
        })
        .await;
        let sc = f.provider();
        let partial = sc.review_observation(&repo(), 7).await.unwrap();
        let available = match endpoint {
            "/discussions" => partial.availability.discussions,
            "/pipelines/19/jobs" => partial.availability.checks,
            "/approvals" => partial.availability.approvals,
            _ => partial.availability.policy,
        };
        assert_eq!(available, ProviderAvailability::RateLimited, "{endpoint}");
        assert!(
            matches!(
                legacy_projection(&sc, entry).await,
                Err(Error::RateLimited(_))
            ),
            "{entry:?}: {endpoint}"
        );
        let quota = sc.rate_limit_status().await.unwrap();
        assert_eq!(quota.remaining, Some(0));
        assert!(quota.reset_at.is_some_and(|at| at >= start + 120));
    }
}

#[tokio::test]
async fn legacy_review_decision_propagates_each_optional_quota() {
    assert_legacy_optional_quota(LegacyProjection::ReviewDecision).await;
}

#[tokio::test]
async fn legacy_merge_requirements_propagates_each_optional_quota() {
    assert_legacy_optional_quota(LegacyProjection::MergeRequirements).await;
}

#[tokio::test]
async fn legacy_observation_propagates_each_optional_quota() {
    assert_legacy_optional_quota(LegacyProjection::Observation).await;
}

#[tokio::test]
async fn legacy_mergeability_propagates_each_optional_quota() {
    assert_legacy_optional_quota(LegacyProjection::Mergeability).await;
}

#[tokio::test]
async fn legacy_optional_restriction_is_not_a_quota_denial() {
    let f = Fixture::new(|r| {
        if r.path.ends_with("/approvals") {
            reply(403, Value::Null)
        } else {
            observation_reply(r)
        }
    })
    .await;
    let sc = f.provider();
    assert_eq!(
        sc.review_observation(&repo(), 7)
            .await
            .unwrap()
            .availability
            .approvals,
        ProviderAvailability::Restricted
    );
    for entry in [
        LegacyProjection::ReviewDecision,
        LegacyProjection::MergeRequirements,
        LegacyProjection::Observation,
        LegacyProjection::Mergeability,
    ] {
        assert!(legacy_projection(&sc, entry).await.is_ok(), "{entry:?}");
    }
    assert_eq!(sc.rate_limit_status().await.unwrap().remaining, None);
}

#[tokio::test]
async fn optional_admission_rejection_propagates_without_an_upstream_request() {
    let credentials = Arc::new(Mutex::new(None::<Arc<Credentials>>));
    let captured = credentials.clone();
    let f = Fixture::new(move |r| {
        if r.path.ends_with("Team%2FSub%2FProject") {
            *captured
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .token
                .lock()
                .unwrap() = None;
        }
        observation_reply(r)
    })
    .await;
    *credentials.lock().unwrap() = Some(f.credentials.clone());
    assert!(matches!(
        f.provider().observe_review(&repo(), 7).await,
        Err(Error::NotConfigured(_))
    ));
    assert_eq!(f.requests().len(), 2);
    assert!(f.requests().iter().all(|r| !r.path.contains("/approvals")));
}

struct AdmissionOnly {
    calls: std::sync::atomic::AtomicUsize,
    deny: bool,
}
#[async_trait]
impl GitlabRequestCredentials for AdmissionOnly {
    async fn token_for(&self, _: &GitlabInstance) -> intent_sourcecontrol::Result<SecretString> {
        panic!("HTTP bypassed the mandatory admission hook")
    }
    async fn admit_http_request(
        &self,
        prepared: intent_sourcecontrol::gitlab::GitlabPreparedRequest<'_>,
    ) -> intent_sourcecontrol::Result<intent_sourcecontrol::gitlab::GitlabAdmittedRequest> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let context = prepared.credential_request();
        assert_eq!(context.descriptor.instance().as_str(), INSTANCE);
        assert!(context.is_for_project("team/sub/project"));
        if self.deny {
            return Err(Error::AdmissionRetired);
        }
        Ok(prepared
            .authenticate(SecretString::from("admitted-test-token"))?
            .admit(None))
    }
}
#[tokio::test]
async fn http_admission_hook_is_mandatory_and_preserves_exact_request() {
    for deny in [false, true] {
        let f = Fixture::new(|request| {
            assert_eq!(request.method, "GET");
            assert!(request.path.starts_with(
                "/fixture/api/v4/projects/team%2Fsub%2Fproject/merge_requests/4/notes?"
            ));
            assert!(request.path.contains("per_page=100"));
            assert!(request.headers.contains("Bearer admitted-test-token"));
            reply(200, json!([]))
        })
        .await;
        let credentials = Arc::new(AdmissionOnly {
            calls: std::sync::atomic::AtomicUsize::new(0),
            deny,
        });
        let provider = GitLabSourceControl::new(
            GitlabDescriptor::with_loopback_endpoint(
                GitlabInstance::parse(INSTANCE).unwrap(),
                &f.endpoint,
            )
            .unwrap(),
            credentials.clone(),
        )
        .unwrap();
        let result = provider
            .list_comments(
                &RepoRef {
                    owner: "team/sub".into(),
                    name: "project".into(),
                },
                4,
            )
            .await;
        if deny {
            assert!(matches!(result, Err(Error::AdmissionRetired)));
        } else {
            result.unwrap();
        }
        assert_eq!(
            credentials.calls.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(f.requests().len(), usize::from(!deny));
    }
}
#[tokio::test]
async fn http_admission_redirect_never_releases_credentials_to_another_endpoint() {
    let destination = Fixture::new(|_| reply(200, json!([]))).await;
    for status in [301, 302, 307, 308] {
        let url = format!("{}/stolen", destination.endpoint);
        let f = Fixture::new(move |_| {
            let mut result = reply(status, json!({}));
            result.headers.push(("location".into(), url.clone()));
            result
        })
        .await;
        let credentials = Arc::new(AdmissionOnly {
            calls: std::sync::atomic::AtomicUsize::new(0),
            deny: false,
        });
        let provider = GitLabSourceControl::new(
            GitlabDescriptor::with_loopback_endpoint(
                GitlabInstance::parse(INSTANCE).unwrap(),
                &f.endpoint,
            )
            .unwrap(),
            credentials.clone(),
        )
        .unwrap();
        let result = provider
            .list_comments(
                &RepoRef {
                    owner: "team/sub".into(),
                    name: "project".into(),
                },
                4,
            )
            .await;
        assert!(matches!(result,Err(Error::Provider(p)) if p.kind==ProviderFailureKind::Unknown));
        assert_eq!(f.requests().len(), 1);
        assert_eq!(
            credentials.calls.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert!(destination.requests().is_empty());
    }
}

#[tokio::test]
async fn checkout_branch_beyond_first_page_and_scoped_cursor_restore() {
    let fixture = Fixture::new(|request| {
        let second = request.path.contains("page=2");
        let mut response = reply(200, if second {
            json!([{"name":"feature/beyond-page-one","commit":{"id":"2222222222222222222222222222222222222222"}}])
        } else {
            json!([{"name":"main","commit":{"id":"1111111111111111111111111111111111111111"}}])
        });
        response.headers.push(("x-next-page".into(), if second { "" } else { "2" }.into()));
        response
    }).await;
    let provider = fixture
        .provider()
        .with_pagination_scope("original-a".into());
    let first = provider
        .list_remote_branches("Group/Sub", "Project", None, PageParams::first(1))
        .await
        .unwrap();
    let cursor = first.next_cursor.unwrap();
    let page = || PageParams {
        limit: 1,
        cursor: Some(cursor.clone()),
    };
    assert!(provider
        .list_remote_branches("Group/Sub", "Other", None, page())
        .await
        .is_err());
    assert!(provider
        .list_remote_branches("Group/Sub", "Project", Some("feature/"), page())
        .await
        .is_err());
    let replaced = fixture
        .provider()
        .with_pagination_scope("replacement-b".into());
    assert!(replaced
        .list_remote_branches("Group/Sub", "Project", None, page())
        .await
        .is_err());
    assert_eq!(fixture.requests().len(), 1, "mismatches do not dispatch");
    let restored = provider
        .list_remote_branches("Group/Sub", "Project", None, page())
        .await
        .unwrap();
    assert_eq!(restored.items[0].name, "feature/beyond-page-one");
    assert_eq!(
        restored.items[0].commit_sha.as_deref(),
        Some("2222222222222222222222222222222222222222")
    );
    assert!(restored.next_cursor.is_none());
}

#[tokio::test]
async fn checkout_project_pagination_and_server_branch_search_preserve_missing_default() {
    let fixture = Fixture::new(|request| {
        if request.path.contains("repository/branches") {
            assert!(request.path.contains("search=%5Efeature%2Ffar"));
            reply(200, json!([{"name":"feature/far-away","commit":{"id":"3333333333333333333333333333333333333333"}}]))
        } else {
            let second = request.path.contains("page=2");
            let mut response = reply(200, json!([{
                "path_with_namespace": if second { "Group/Sub/Second" } else { "Group/Sub/First" },
                "web_url": format!("{INSTANCE}/Group/Sub/Project"),
                "default_branch": null
            }]));
            response.headers.push(("x-next-page".into(), if second { "" } else { "2" }.into()));
            response
        }
    }).await;
    let provider = fixture
        .provider()
        .with_pagination_scope("connection".into());
    let first = provider
        .search_repos("Group/Sub", PageParams::first(1))
        .await
        .unwrap();
    assert!(first.items[0].default_branch.is_none());
    let second = provider
        .search_repos(
            "Group/Sub",
            PageParams {
                limit: 1,
                cursor: first.next_cursor,
            },
        )
        .await
        .unwrap();
    assert_eq!(second.items[0].owner, "Group/Sub");
    assert_eq!(second.items[0].name, "Second");
    assert!(second.items[0].default_branch.is_none());
    let selected = provider
        .list_remote_branches(
            "Group/Sub",
            "Second",
            Some("feature/far"),
            PageParams::first(20),
        )
        .await
        .unwrap();
    assert_eq!(selected.items[0].name, "feature/far-away");
}

#[test]
fn checkout_callback_classifies_only_the_exact_read_picker_endpoints() {
    use intent_sourcecontrol::gitlab::GitlabCredentialRequest;
    let descriptor = GitlabDescriptor::new(GitlabInstance::parse(INSTANCE).unwrap());
    assert_eq!(
        GitlabCredentialRequest::direct(&descriptor, "projects", false)
            .checkout_project()
            .unwrap(),
        None
    );
    for path in [
        "projects/Group%2FSub%2FProject",
        "projects/Group%2FSub%2FProject/repository/branches",
        "projects/Group%2FSub%2FProject/repository/files/.intent%2Fconfig.json",
        "projects/Group%2FSub%2FProject/repository/branches/release%2Fcost%24usd",
        "projects/Group%2FSub%2FProject/repository/branches/main",
    ] {
        assert_eq!(
            GitlabCredentialRequest::direct(&descriptor, path, false)
                .checkout_project()
                .unwrap()
                .as_deref(),
            Some("Group/Sub/Project")
        );
        assert!(GitlabCredentialRequest::direct(&descriptor, path, true)
            .checkout_project()
            .is_err());
    }
    for path in [
        "users/1",
        "projects/123",
        "projects/Group%2FSub%2FProject/repository/files/x",
        "projects/Group%2FSub%2FProject/repository/branches/",
        "projects/Group%2FSub%2FProject/repository/branches/..",
        "projects/Group%2FSub%2FProject/repository/branches/%2E%2E",
        "projects/Group%2FSub%2FProject/repository/branches/main/protect",
        "projects/Group%2FSub%2FProject/repository/branches/main?ref=x",
        "projects/Group%2FSub%2FProject/repository/branches/main#x",
        "projects/Group%2FSub%2FProject/repository/branches/%",
        "projects/Group%2FSub%2FProject/repository/branches/%GG",
        "projects/Group%2FSub%2FProject/repository/files/.intent%2Fconfig.json/raw",
        "projects/Group%2FSub%2FProject/repository/files/.intent%252Fconfig.json",
        "projects/Group%2FSub%2FProject/repository/files/.intent%2Fconfig.json?ref=main",
        "projects/Group%2F..%2FProject",
    ] {
        assert!(GitlabCredentialRequest::direct(&descriptor, path, false)
            .checkout_project()
            .is_err());
    }
    assert!(GitlabCredentialRequest::direct(
        &descriptor,
        "projects/Group%2FSub%2FProject/repository/files/.intent%2Fconfig.json",
        true
    )
    .checkout_project()
    .is_err());
    assert!(
        GitlabCredentialRequest::direct(&descriptor, "projects", true)
            .checkout_project()
            .is_err()
    );
    // Namespace discovery for project creation: reads only, one encoded path.
    for path in [
        "user",
        "namespaces",
        "namespaces/Team%2FSub",
        "namespaces/alice",
    ] {
        assert_eq!(
            GitlabCredentialRequest::direct(&descriptor, path, false)
                .checkout_project()
                .unwrap(),
            None
        );
        assert!(GitlabCredentialRequest::direct(&descriptor, path, true)
            .checkout_project()
            .is_err());
    }
    for path in ["namespaces/", "namespaces/Team/Sub", "namespaces/1/members"] {
        assert!(GitlabCredentialRequest::direct(&descriptor, path, false)
            .checkout_project()
            .is_err());
    }
}

/// Records each admitted request's checkout classification, as the checkout
/// connection does before releasing a token.
/// `(path, writing, checkout classification or None when refused)`.
type Classified = (String, bool, Option<Option<String>>);
struct ClassifyingCredentials {
    classified: Mutex<Vec<Classified>>,
}
#[async_trait]
impl GitlabRequestCredentials for ClassifyingCredentials {
    async fn token_for(&self, _: &GitlabInstance) -> intent_sourcecontrol::Result<SecretString> {
        Ok(SecretString::from("fixture-token".to_string()))
    }
    async fn token_for_request(
        &self,
        _: &GitlabInstance,
        request: intent_sourcecontrol::gitlab::GitlabCredentialRequest<'_>,
    ) -> intent_sourcecontrol::Result<SecretString> {
        let classified = request.checkout_project().ok();
        self.classified.lock().unwrap().push((
            request.path.to_string(),
            request.writing,
            classified.clone(),
        ));
        if classified.is_none() {
            return Err(Error::AdmissionRetired);
        }
        Ok(SecretString::from("fixture-token".to_string()))
    }
}

fn classifying_provider(f: &Fixture) -> (GitLabSourceControl, Arc<ClassifyingCredentials>) {
    let credentials = Arc::new(ClassifyingCredentials {
        classified: Mutex::new(vec![]),
    });
    let provider = GitLabSourceControl::new(
        GitlabDescriptor::with_loopback_endpoint(
            GitlabInstance::parse(INSTANCE).unwrap(),
            &f.endpoint,
        )
        .unwrap(),
        credentials.clone(),
    )
    .unwrap();
    (provider, credentials)
}

#[tokio::test]
async fn namespaces_lead_with_the_personal_namespace_on_the_first_page_only() {
    let f = Fixture::new(|r| {
        if r.path == "/fixture/api/v4/user" {
            return reply(
                200,
                json!({"id":2,"username":"alice","name":"Alice A","avatar_url":"uploads/alice.png"}),
            );
        }
        let mut response = reply(
            200,
            json!([
                {"id":5,"kind":"group","full_path":"team","name":"Team","avatar_url":"uploads/team.png"},
                {"id":2,"kind":"user","full_path":"alice","name":"Alice A"},
                {"id":9,"kind":"group","full_path":"team/sub","name":"Sub"},
                {"id":11,"kind":"unknown","full_path":"x","name":"X"}
            ]),
        );
        if !r.path.contains("page=2") {
            response.headers.push(("x-next-page".into(), "2".into()));
        }
        response
    })
    .await;
    let (provider, credentials) = classifying_provider(&f);
    let first = provider
        .list_namespaces(None, PageParams::first(4))
        .await
        .unwrap();
    let paths: Vec<_> = first.items.iter().map(|n| n.full_path.as_str()).collect();
    assert_eq!(paths, ["alice", "team", "team/sub"]);
    assert_eq!(
        first.items[0].avatar_url.as_deref(),
        Some("https://git.example:8443/forge/uploads/alice.png")
    );
    let second = provider
        .list_namespaces(
            None,
            PageParams {
                limit: 4,
                cursor: first.next_cursor.clone(),
            },
        )
        .await
        .unwrap();
    let paths: Vec<_> = second.items.iter().map(|n| n.full_path.as_str()).collect();
    assert_eq!(
        paths,
        ["team", "team/sub"],
        "personal namespace leads page 1 only"
    );
    // A query keeps the personal namespace only when it matches.
    let searched = provider
        .list_namespaces(Some("SUB"), PageParams::first(4))
        .await
        .unwrap();
    assert!(searched.items.iter().all(|n| n.full_path != "alice"));
    let named = provider
        .list_namespaces(Some("alice a"), PageParams::first(4))
        .await
        .unwrap();
    assert_eq!(named.items[0].full_path, "alice");
    // A page never exceeds its limit, the personal namespace included: groups
    // are read `limit - 1` per page, and with limit 1 the personal namespace
    // stands alone and its cursor starts the groups.
    let requests_before = f.requests().len();
    let single = provider
        .list_namespaces(None, PageParams::first(1))
        .await
        .unwrap();
    assert_eq!(single.items.len(), 1);
    assert_eq!(single.items[0].full_path, "alice");
    let groups = provider
        .list_namespaces(
            None,
            PageParams {
                limit: 1,
                cursor: single.next_cursor.clone(),
            },
        )
        .await
        .unwrap();
    assert!(groups.items.iter().all(|n| n.full_path != "alice"));
    let new_requests = &f.requests()[requests_before..];
    assert!(new_requests.iter().any(|r| r.path.contains("/namespaces?")
        && r.path.contains("per_page=1")
        && r.path.contains("page=1")));
    let first_page_size = f
        .requests()
        .iter()
        .find(|r| r.path.contains("/namespaces?"))
        .map(|r| r.path.clone())
        .unwrap();
    assert!(first_page_size.contains("per_page=3"), "{first_page_size}");
    let namespace_requests: Vec<_> = f
        .requests()
        .into_iter()
        .filter(|r| r.path.contains("/namespaces"))
        .collect();
    assert!(namespace_requests[2].path.contains("search=SUB"));
    assert!(credentials
        .classified
        .lock()
        .unwrap()
        .iter()
        .all(|(_, writing, classified)| !writing && classified == &Some(None)));
}

#[tokio::test]
async fn create_project_resolves_the_namespace_and_posts_once_with_a_readme() {
    let f = Fixture::new(|r| {
        if r.method == "GET" {
            return reply(200, json!({"id":42,"kind":"group","full_path":"Team/Sub"}));
        }
        reply(
            201,
            json!({"id":99,"path_with_namespace":"Team/Sub/new-app","web_url":format!("{INSTANCE}/Team/Sub/new-app"),"default_branch":"main"}),
        )
    })
    .await;
    let (provider, credentials) = classifying_provider(&f);
    let repo = provider
        .create_project(
            "Team/Sub",
            "new-app",
            intent_sourcecontrol::gitlab::GitlabProjectVisibility::Private,
        )
        .await
        .unwrap();
    assert_eq!(
        (repo.owner.as_str(), repo.name.as_str()),
        ("Team/Sub", "new-app")
    );
    assert_eq!(repo.default_branch.as_deref(), Some("main"));
    let requests = f.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].path, "/fixture/api/v4/namespaces/Team%2FSub");
    assert_eq!(
        (requests[1].method.as_str(), requests[1].path.as_str()),
        ("POST", "/fixture/api/v4/projects")
    );
    assert_eq!(
        requests[1].body,
        json!({"namespace_id":42,"path":"new-app","name":"new-app","visibility":"private","initialize_with_readme":true})
    );
    // The checkout classifier admits exactly this write and nothing else.
    let classified = credentials.classified.lock().unwrap().clone();
    assert_eq!(classified[1], ("projects".into(), true, Some(None)));
}

#[tokio::test]
async fn create_project_reports_a_taken_path_apart_from_other_rejections() {
    for (body, taken) in [
        (
            json!({"message":{"path":["has already been taken"],"name":["has already been taken"]}}),
            true,
        ),
        (json!({"message":{"name":["has already been taken"]}}), true),
        (json!({"message":{"path":["is reserved"]}}), false),
        (json!("not an object"), false),
    ] {
        let f = Fixture::new(move |r| {
            if r.method == "GET" {
                return reply(200, json!({"id":42,"kind":"group","full_path":"team"}));
            }
            reply(400, body.clone())
        })
        .await;
        let (provider, _) = classifying_provider(&f);
        let error = provider
            .create_project(
                "team",
                "app",
                intent_sourcecontrol::gitlab::GitlabProjectVisibility::Public,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Conflict(_)), "{error:?}");
        assert_eq!(error.is_project_path_taken(), taken, "{error:?}");
        assert_eq!(f.requests()[1].body["visibility"], "public");
    }
}

#[tokio::test]
async fn create_project_refuses_a_namespace_answered_for_another_path() {
    let f = Fixture::new(|_| reply(200, json!({"id":42,"kind":"group","full_path":"other"}))).await;
    let (provider, _) = classifying_provider(&f);
    let error = provider
        .create_project(
            "team",
            "app",
            intent_sourcecontrol::gitlab::GitlabProjectVisibility::Private,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::NotFound(_)), "{error:?}");
    assert_eq!(
        f.requests().len(),
        1,
        "no POST after a mismatched namespace"
    );
}

#[tokio::test]
async fn create_project_denied_namespace_is_a_resource_denial() {
    let f = Fixture::new(|r| {
        if r.method == "GET" {
            return reply(200, json!({"id":42,"kind":"group","full_path":"team"}));
        }
        reply(403, json!({"message":"403 Forbidden"}))
    })
    .await;
    let (provider, _) = classifying_provider(&f);
    let error = provider
        .create_project(
            "team",
            "app",
            intent_sourcecontrol::gitlab::GitlabProjectVisibility::Private,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            Error::Provider(ProviderFailure {
                kind: ProviderFailureKind::ResourceDenied,
                status: Some(403)
            })
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn owner_avatar_mapping_reuses_project_list_search_detail_and_pagination_requests() {
    let f = Fixture::new(|r| {
        let mut value = project();
        value["namespace"] = json!({"full_path":"Team/Sub","avatar_url":"uploads/namespace.png"});
        value["avatar_url"] = json!("https://images.example/project.png");
        if r.path
            .starts_with("/fixture/api/v4/projects/Team%2FSub%2FProject")
        {
            return reply(200, value);
        }
        let mut response = reply(200, json!([value]));
        if r.path
            .split_once('?')
            .is_some_and(|(_, query)| query.split('&').any(|parameter| parameter == "page=1"))
        {
            response.headers.push(("x-next-page".into(), "2".into()));
        }
        response
    })
    .await;
    let provider = f.provider();
    let first = provider
        .list_repos(PageParams {
            limit: 1,
            cursor: None,
        })
        .await
        .unwrap();
    assert!(first.next_cursor.is_some());
    assert_ne!(
        first.next_cursor.as_deref(),
        Some("2"),
        "the cursor is scope-bound"
    );
    let second = provider
        .list_repos(PageParams {
            limit: 1,
            cursor: first.next_cursor.clone(),
        })
        .await
        .unwrap();
    let found = provider
        .search_repos(
            "Team/Sub",
            PageParams {
                limit: 1,
                cursor: None,
            },
        )
        .await
        .unwrap();
    let detail = provider.get_repo("Team/Sub", "Project").await.unwrap();
    for repo in [&first.items[0], &second.items[0], &found.items[0], &detail] {
        assert_eq!(
            repo.owner_avatar_url.as_deref(),
            Some("https://git.example:8443/forge/uploads/namespace.png")
        );
        assert_eq!(repo.owner, "Team/Sub");
        assert_eq!(repo.name, "Project");
        assert!(serde_json::to_value(repo)
            .unwrap()
            .get("ownerAvatarUrl")
            .is_none());
    }
    let requests = f.requests();
    assert_eq!(
        requests.len(),
        4,
        "mapping must not request an image, namespace or user"
    );
    assert_eq!(f.credentials.calls.lock().unwrap().len(), 4);
    assert!(requests
        .iter()
        .all(|r| r.method == "GET" && r.path.starts_with("/fixture/api/v4/projects")));
    assert!(
        requests[0].path.contains("membership=true")
            && requests[0].path.contains("simple=true")
            && requests[0].path.contains("per_page=1")
    );
    assert!(requests[1].path.contains("page=2"));
    assert!(
        requests[2].path.contains("search=Team%2FSub")
            && requests[2].path.contains("search_namespaces=true")
    );
    assert_eq!(
        requests[3].path,
        "/fixture/api/v4/projects/Team%2FSub%2FProject"
    );
}

#[tokio::test]
async fn checkout_config_requires_exact_file_identity_and_confirmed_absence() {
    const SHA: &str = "0123456789012345678901234567890123456789";
    for (status, body, expected) in [
        (
            200,
            json!({"file_path":".intent/config.json","commit_id":SHA,"encoding":"base64","content":"e30="}),
            Some(Some("{}")),
        ),
        (404, json!({"message":"404 File Not Found"}), Some(None)),
        (404, json!({"message":"404 Project Not Found"}), None),
        (404, json!({"message":"404 Commit Not Found"}), None),
        (404, json!({"message":"404 Not Found"}), None),
        (403, json!({"message":"404 File Not Found"}), None),
        (401, json!({}), None),
        (429, json!({}), None),
        (500, json!({}), None),
        (200, Value::Null, None),
        (
            200,
            json!({"file_path":"other","commit_id":SHA,"encoding":"base64","content":"e30="}),
            None,
        ),
        (
            200,
            json!({"file_path":".intent/config.json","commit_id":"wrong","encoding":"base64","content":"e30="}),
            None,
        ),
        (
            200,
            json!({"file_path":".intent/config.json","commit_id":SHA,"encoding":"base64","content":"!"}),
            None,
        ),
    ] {
        let f = Fixture::new(move |r| {
            assert_eq!(r.method, "GET");
            assert_eq!(r.path, format!("/fixture/api/v4/projects/Team%2FSub%2FProject/repository/files/.intent%2Fconfig.json?ref={SHA}"));
            reply(status, body.clone())
        }).await;
        let result = f
            .provider()
            .checkout_repo_config(&RepoRef::new("Team/Sub", "Project"), SHA)
            .await;
        match expected {
            Some(expected) => assert_eq!(result.unwrap().as_deref(), expected),
            None => assert!(result.is_err(), "status {status}: {result:?}"),
        }
    }
}

#[tokio::test]
async fn checkout_config_keeps_response_limits_and_rejects_mutable_refs_before_http() {
    let f = Fixture::new(|_| reply(200, json!({"content":"x".repeat(16 * 1024 * 1024)}))).await;
    let repo = RepoRef::new("Team/Sub", "Project");
    for sha in [
        "HEAD",
        "main",
        "a",
        "012345678901234567890123456789012345678x",
    ] {
        assert!(f.provider().checkout_repo_config(&repo, sha).await.is_err());
    }
    assert!(f.requests.lock().unwrap().is_empty());
    assert!(f
        .provider()
        .checkout_repo_config(&repo, "0123456789012345678901234567890123456789")
        .await
        .is_err());
    let f = Fixture::new(|_| {
        let mut response = reply(404, json!({"message":"404 File Not Found"}));
        response.body.push_str(&" ".repeat(1024));
        response
    })
    .await;
    assert!(f
        .provider()
        .checkout_repo_config(&repo, "0123456789012345678901234567890123456789")
        .await
        .is_err());
}

#[tokio::test]
async fn checkout_config_malformed_transport_json_is_not_tolerant_content_decode() {
    for status in [200, 404] {
        let f = Fixture::new(move |_| Reply {
            status,
            headers: vec![],
            body: "{invalid transport json".into(),
        })
        .await;
        let error = f
            .provider()
            .checkout_repo_config(&repo(), "0123456789012345678901234567890123456789")
            .await
            .unwrap_err();
        // Services tolerates Decode only after file/SHA identity was verified.
        // A corrupt HTTP envelope must remain a provider failure instead.
        assert!(matches!(error, Error::Provider(_)), "{error:?}");
    }
}

#[tokio::test]
async fn checkout_branch_reads_literal_ref_bytes_and_only_confirms_exact_absence() {
    const SHA: &str = "0123456789012345678901234567890123456789";
    const NAME: &str = "release/cost$usd%2F#part+é";
    for (status, body, expected) in [
        (200, json!({"name":NAME,"commit":{"id":SHA}}), Some(true)),
        (404, json!({"message":"404 Branch Not Found"}), Some(false)),
        (404, json!({"message":"404 Project Not Found"}), None),
        (404, json!({"message":"404 File Not Found"}), None),
        (404, json!({"message":"404 Not Found"}), None),
        (403, json!({"message":"404 Branch Not Found"}), None),
        (401, json!({}), None),
        (429, json!({}), None),
        (500, json!({}), None),
        (200, Value::Null, None),
        (200, json!({"name":"other","commit":{"id":SHA}}), None),
        (200, json!({"name":NAME}), None),
        (200, json!({"name":NAME,"commit":{"id":"wrong"}}), None),
    ] {
        let f = Fixture::new(move |r| {
            assert_eq!(r.method, "GET");
            assert_eq!(r.path, "/fixture/api/v4/projects/Team%2FSub%2FProject/repository/branches/release%2Fcost%24usd%252F%23part%2B%C3%A9");
            reply(status, body.clone())
        }).await;
        let result = f
            .provider()
            .checkout_branch(&RepoRef::new("Team/Sub", "Project"), NAME)
            .await;
        match expected {
            Some(true) => {
                let branch = result.unwrap().unwrap();
                assert_eq!(branch.name, NAME);
                assert_eq!(branch.commit_sha.as_deref(), Some(SHA));
            }
            Some(false) => assert!(result.unwrap().is_none()),
            None => assert!(result.is_err(), "status {status}: {result:?}"),
        }
    }
}

#[tokio::test]
async fn checkout_branch_rejects_corrupt_or_oversized_missing_responses() {
    for (status, body) in [
        (200, "{bad".into()),
        (404, "{bad".into()),
        (
            404,
            format!(
                "{{\"message\":\"404 Branch Not Found\"}}{}",
                " ".repeat(1024)
            ),
        ),
    ] {
        let f = Fixture::new(move |_| Reply {
            status,
            headers: vec![],
            body: body.clone(),
        })
        .await;
        assert!(matches!(
            f.provider()
                .checkout_branch(&repo(), "main")
                .await
                .unwrap_err(),
            Error::Provider(_)
        ));
    }
}

#[tokio::test]
async fn remaining_issue_filters_use_exact_current_user_scope_and_isolated_empty_continuation() {
    use intent_sourcecontrol::{IssueInvolvement, IssueQuery};
    let f = Fixture::new(|request| {
        let mut result = reply(200, json!([]));
        result.headers.push((
            "x-next-page".into(),
            if request.path.contains("page=1&") {
                "2"
            } else {
                ""
            }
            .into(),
        ));
        result
    })
    .await;
    let provider = f
        .provider()
        .with_pagination_scope("original-account".into());
    for (filter, scope) in [
        (IssueInvolvement::Created, "created_by_me"),
        (IssueInvolvement::Assigned, "assigned_to_me"),
    ] {
        let query = IssueQuery {
            state: Some("closed".into()),
            search: Some("needle/one".into()),
            limit: Some(2),
            ..IssueQuery::default()
        };
        let first = provider
            .list_issues_filtered(&repo(), query.clone(), filter)
            .await
            .unwrap();
        assert!(first.items.is_empty());
        let cursor = first.next_cursor.unwrap();
        let continuation = IssueQuery {
            cursor: Some(cursor),
            ..query
        };
        let before = f.requests().len();
        let other = if filter == IssueInvolvement::Created {
            IssueInvolvement::Assigned
        } else {
            IssueInvolvement::Created
        };
        assert!(matches!(
            provider
                .list_issues_filtered(&repo(), continuation.clone(), other)
                .await,
            Err(Error::Config(_))
        ));
        assert!(matches!(
            f.provider()
                .with_pagination_scope("replacement".into())
                .list_issues_filtered(&repo(), continuation.clone(), filter)
                .await,
            Err(Error::Config(_))
        ));
        assert_eq!(f.requests().len(), before);
        let last = provider
            .list_issues_filtered(&repo(), continuation, filter)
            .await
            .unwrap();
        assert!(last.next_cursor.is_none());
        let requests = f.requests();
        assert!(requests[before - 1].path.contains(&format!(
            "scope={scope}&state=closed&search=needle%2Fone&page=1&per_page=2"
        )));
        assert!(requests[before].path.contains("page=2&per_page=2"));
    }
    assert_eq!(
        f.requests().len(),
        4,
        "no user-identity or participant probe"
    );
}

#[tokio::test]
async fn complete_discussion_failures_use_optional_scope_without_losing_auth_or_quota() {
    for (status, kind) in [
        (403, ProviderFailureKind::OptionalRestricted),
        (404, ProviderFailureKind::OptionalUnavailable),
        (405, ProviderFailureKind::OptionalUnavailable),
        (501, ProviderFailureKind::OptionalUnavailable),
        (401, ProviderFailureKind::CredentialRejected),
    ] {
        let f = Fixture::new(move |_| {
            let mut response = reply(status, json!({"message":"unavailable"}));
            response
                .headers
                .push(("ratelimit-remaining".into(), "23".into()));
            response
        })
        .await;
        let provider = f.provider();
        let result = provider
            .list_discussions(&repo(), 7, PageParams::first(20))
            .await;
        assert!(
            matches!(result, Err(Error::Provider(ProviderFailure { kind:k, status:Some(s) })) if k == kind && s == status)
        );
        assert_eq!(
            provider.rate_limit_status().await.unwrap().remaining,
            Some(23)
        );
        assert_eq!(f.requests().len(), 1);
    }
}
