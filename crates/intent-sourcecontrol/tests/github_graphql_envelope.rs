//! GraphQL envelope regression coverage against a mock GitHub host, plus the
//! REST `/search/issues` multi-repo scope tolerance that needs the same
//! loopback HTTP stub (status codes + request recording).
//!
//! `octocrab::Octocrab::graphql` already unwraps the GraphQL envelope and
//! returns its `data` payload, so a second unwrap in this crate turned every
//! successful GraphQL read into an error (`graphql response returned no data`)
//! and silently degraded `pr.snapshot` to its REST fallback, where thread
//! resolution state is unavailable and every thread counts as unresolved
//! (intent-hq/monorepo#1533).

use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};

use intent_sourcecontrol::{
    Error, GitHubSourceControl, IssueQuery, PageParams, PrQuery, RepoRef, SourceControl,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Dead local proxy for this test binary: see
/// [`intentd_test_support::block_test_egress`].
#[ctor::ctor(unsafe)]
fn block_test_egress() {
    intentd_test_support::block_test_egress();
}

/// A mock GitHub API host that answers every `POST /graphql` with `body`.
struct MockGraphql {
    base_uri: String,
}

/// Per-request responder: raw request text (head + body) → `(status, body)`.
type Responder = Arc<dyn Fn(&str) -> (u16, String) + Send + Sync>;
type HeaderResponder = Arc<dyn Fn(&str) -> (u16, String, String) + Send + Sync>;

async fn spawn_mock_graphql(body: Value) -> MockGraphql {
    let body = serde_json::to_string(&body).expect("serialize mock body");
    spawn_mock_graphql_with(Arc::new(move |_| body.clone())).await
}

/// Like [`spawn_mock_graphql`], but the response is computed per request from
/// the raw request text (head + body) — lets a test answer the primary and
/// fallback shapes of a retried query differently. Always `200 OK`.
async fn spawn_mock_graphql_with(
    respond: Arc<dyn Fn(&str) -> String + Send + Sync>,
) -> MockGraphql {
    spawn_mock_with(Arc::new(move |request| (200, respond(request)))).await
}

/// Loopback HTTP stub whose responder picks the status code too — the REST
/// error paths (422 / 404 / 403) need it.
async fn spawn_mock_with(respond: Responder) -> MockGraphql {
    spawn_mock_with_headers(Arc::new(move |request| {
        let (status, body) = respond(request);
        (status, String::new(), body)
    }))
    .await
}

async fn spawn_mock_with_headers(respond: HeaderResponder) -> MockGraphql {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind mock graphql host");
    let port = listener.local_addr().expect("mock addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let respond = respond.clone();
            tokio::spawn(async move {
                let _ = serve_conn(stream, respond.as_ref()).await;
            });
        }
    });
    MockGraphql {
        base_uri: format!("http://127.0.0.1:{port}"),
    }
}

/// Minimal HTTP/1.1 handler: read one request (headers + content-length body),
/// answer with the responder's status + JSON, and close.
async fn serve_conn(
    mut stream: TcpStream,
    respond: &(dyn Fn(&str) -> (u16, String, String) + Send + Sync),
) -> std::io::Result<()> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 1024];
    let (head_end, body_start) = loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break (pos, pos + 4);
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let content_length = head
        .lines()
        .find_map(|l| {
            let (name, value) = l.split_once(':')?;
            name.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    while buf.len() < body_start + content_length {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let request = String::from_utf8_lossy(&buf).to_string();
    let (status, headers, body) = respond(&request);
    let reason = match status {
        200 => "OK",
        403 => "Forbidden",
        404 => "Not Found",
        422 => "Unprocessable Entity",
        _ => "Status",
    };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\n{headers}content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.flush().await
}

/// intent#5837: `/rate_limit` can disagree with the counters GitHub actually
/// enforces, even with a current Date and no-cache. A healthy overview must
/// not hide either exhausted PR-read resource, or supply its reset deadline.
#[tokio::test]
async fn quota_probe_uses_enforced_core_and_graphql_counters_not_the_overview() {
    for exhausted in ["core", "graphql"] {
        let recovered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let state = recovered.clone();
        let mock = spawn_mock_with_headers(Arc::new(move |request| {
            let target = request_target(request);
            if target.starts_with("/rate_limit") {
                return (200, String::new(), json!({"resources": {
                    "core": {"remaining": 4999, "limit": 5000, "reset": 9999},
                    "graphql": {"remaining": 5000, "limit": 5000, "reset": 9999}
                }}).to_string());
            }
            let resource = match target.as_str() {
                "/user" => "core",
                "/graphql" => "graphql",
                other => panic!("unexpected quota probe {other}"),
            };
            let limited = resource == exhausted
                && !state.load(std::sync::atomic::Ordering::SeqCst);
            let remaining = if limited { 0 } else { 4500 };
            let reset = if resource == exhausted { 1200 } else { 1800 };
            let headers = format!(
                "x-ratelimit-resource: {resource}\r\nx-ratelimit-remaining: {remaining}\r\nx-ratelimit-limit: 5000\r\nx-ratelimit-reset: {reset}\r\n"
            );
            let status = if limited && resource == "core" { 403 } else { 200 };
            (status, headers, json!({}).to_string())
        }))
        .await;
        let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
            .expect("build github client");
        let status = sc.rate_limit_status().await.expect("quota probe");
        assert_eq!(status.remaining, Some(0), "{exhausted} is exhausted");
        assert_eq!(
            status.reset_at,
            Some(1200),
            "the exhausted resource's reset"
        );
        assert_eq!(status.limit, Some(5000));

        recovered.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            sc.rate_limit_status()
                .await
                .expect("recovered quota")
                .remaining,
            Some(4500),
            "fresh evidence permits genuine recovery"
        );
    }
}

#[tokio::test]
async fn quota_probe_requires_valid_headers_for_both_resources() {
    for bad_headers in [
        String::new(),
        "x-ratelimit-resource: search\r\nx-ratelimit-remaining: 4999\r\nx-ratelimit-limit: 5000\r\n".into(),
        "x-ratelimit-resource: graphql\r\nx-ratelimit-remaining: 6000\r\nx-ratelimit-limit: 5000\r\n".into(),
    ] {
        let mock = spawn_mock_with_headers(Arc::new(move |request| {
            let headers = if request_target(request) == "/user" {
                "x-ratelimit-resource: core\r\nx-ratelimit-remaining: 4999\r\nx-ratelimit-limit: 5000\r\nx-ratelimit-reset: 1800\r\n".into()
            } else {
                bad_headers.clone()
            };
            (200, headers, "{}".into())
        })).await;
        let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri)).unwrap();
        assert_eq!(sc.rate_limit_status().await.unwrap().remaining, None);
    }
}

#[tokio::test]
async fn quota_probe_keeps_the_later_reset_when_both_resources_are_exhausted() {
    let mock = spawn_mock_with_headers(Arc::new(|request| {
        let (resource, reset) = if request_target(request) == "/user" {
            ("core", 1200)
        } else {
            ("graphql", 1800)
        };
        (200, format!("x-ratelimit-resource: {resource}\r\nx-ratelimit-remaining: 0\r\nx-ratelimit-limit: 5000\r\nx-ratelimit-reset: {reset}\r\n"), "{}".into())
    })).await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri)).unwrap();
    let status = sc.rate_limit_status().await.unwrap();
    assert_eq!(status.remaining, Some(0));
    assert_eq!(status.reset_at, Some(1800));
}

#[tokio::test]
async fn quota_probe_keeps_the_later_reset_when_resource_balances_are_equal() {
    for (core_reset, graphql_reset) in [(1200, 1800), (1800, 1200)] {
        let mock = spawn_mock_with_headers(Arc::new(move |request| {
            let (resource, reset) = if request_target(request) == "/user" {
                ("core", core_reset)
            } else {
                ("graphql", graphql_reset)
            };
            (200, format!("x-ratelimit-resource: {resource}\r\nx-ratelimit-remaining: 200\r\nx-ratelimit-limit: 5000\r\nx-ratelimit-reset: {reset}\r\n"), "{}".into())
        })).await;
        let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri)).unwrap();
        let status = sc.rate_limit_status().await.unwrap();
        assert_eq!(status.remaining, Some(200));
        assert_eq!(
            status.reset_at,
            Some(1800),
            "equal headroom cannot refill before both resources reset"
        );
    }
}

#[tokio::test]
async fn quota_probes_never_multiply_requests_with_immediate_http_retries() {
    for status in [429, 503] {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = calls.clone();
        let mock = spawn_mock_with_headers(Arc::new(move |_| {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            (status, String::new(), "{}".into())
        }))
        .await;
        let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri)).unwrap();
        assert_eq!(
            sc.rate_limit_probe_interval(),
            std::time::Duration::from_secs(60)
        );
        assert_eq!(sc.rate_limit_status().await.unwrap().remaining, None);
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "one request per resource for HTTP {status}"
        );
    }
}

// ---------------------------------------------------------------------------
// REST `/search/issues` multi-repo scope: unreadable-repo tolerance.
// ---------------------------------------------------------------------------

/// The request target (`GET <path?query>`) with the query percent-decoded, so
/// assertions can read the `q=` search string as GitHub would.
fn request_target(request: &str) -> String {
    let target = request
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap_or_default();
    let bytes = target.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("00");
                out.push(u8::from_str_radix(hex, 16).unwrap_or(b'%'));
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

/// GitHub's whole-search rejection when a `repo:` qualifier names something
/// the token cannot read (422 → [`Error::Conflict`]).
fn unsearchable_422() -> (u16, String) {
    (
        422,
        json!({
            "message": "Validation Failed",
            "errors": [{
                "message": "The listed users and repositories cannot be searched either because the resources do not exist or you do not have permission to view them.",
                "resource": "Search",
                "field": "q",
                "code": "invalid"
            }],
            "documentation_url": "https://docs.github.com/v3/search/"
        })
        .to_string(),
    )
}

fn search_hit(owner: &str, repo: &str, number: u64) -> Value {
    json!({
        "number": number,
        "title": format!("{owner}/{repo} #{number}"),
        "state": "open",
        "html_url": format!("https://github.com/{owner}/{repo}/pull/{number}"),
        "user": { "login": "octocat" },
        "pull_request": { "url": format!("https://api.github.com/repos/{owner}/{repo}/pulls/{number}") },
        "created_at": "2026-09-01T00:00:00Z",
        "updated_at": "2026-09-02T00:00:00Z",
    })
}

/// Records every request target and answers from `respond`.
fn recording(
    seen: Arc<Mutex<Vec<String>>>,
    respond: impl Fn(&str) -> (u16, String) + Send + Sync + 'static,
) -> Responder {
    Arc::new(move |request: &str| {
        let target = request_target(request);
        seen.lock().unwrap().push(target.clone());
        respond(&target)
    })
}

#[tokio::test]
async fn org_pr_search_uses_one_org_scope_and_sanitizes_free_text() {
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let mock =
        spawn_mock_with(recording(seen.clone(), |target| {
            assert!(
                target.starts_with("/search/issues?"),
                "no repository enumeration: {target}"
            );
            (200, json!({"total_count":2,"incomplete_results":false,"items":[
            search_hit("intent-hq","outside-home",7), search_hit("intent-hq","another-repo",8)
        ]}).to_string())
        }))
        .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri)).unwrap();
    let page = sc
        .list_org_prs(
            "intent-hq",
            PrQuery {
                state: Some(intent_sourcecontrol::PrState::Closed),
                involvement: Some(intent_sourcecontrol::PrInvolvement::Assigned),
                search: Some("fix OR org:elsewhere".into()),
                limit: Some(2),
                cursor: Some("3".into()),
                ..PrQuery::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.next_cursor.as_deref(), Some("4"));
    sc.list_org_prs("Wattenberger", PrQuery::default())
        .await
        .unwrap();
    let requests = seen.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].contains("q=is:pr user:Wattenberger"));
    assert!(
        requests[0]
            .contains("q=is:pr user:intent-hq is:closed assignee:@me fix \"OR\" \"org:elsewhere\""),
        "{}",
        requests[0]
    );
    assert!(requests[0].contains("sort=updated") && requests[0].contains("order=desc"));
    assert!(requests[0].contains("page=3") && requests[0].contains("per_page=2"));
    assert!(!requests[0].contains("repo:"));
}

#[tokio::test]
async fn org_pr_search_does_not_present_incomplete_results_as_complete() {
    let mock = spawn_mock_with(Arc::new(|_| {
        (
            200,
            json!({
                "total_count":20,"incomplete_results":true,"items":[search_hit("o","hidden",7)]
            })
            .to_string(),
        )
    }))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri)).unwrap();
    let error = sc.list_org_prs("o", PrQuery::default()).await.unwrap_err();
    assert!(error.to_string().contains("incomplete"), "{error}");
}

/// A multi-repo scope naming repos the token cannot read: the first search
/// (`repo:a/b repo:c/d repo:e/f`) is rejected 422, each scoped repo is probed
/// once, the not-found (`c/d`) and forbidden (`e/f`) ones are dropped, and the
/// search is retried ONCE over the readable remainder (`repo:a/b` only) —
/// returning results, not an error.
#[tokio::test]
async fn multi_repo_search_drops_unreadable_repos_and_retries_once() {
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let mock = spawn_mock_with(recording(seen.clone(), |target| {
        if target.starts_with("/search/issues") {
            if target.contains("repo:c/d") || target.contains("repo:e/f") {
                return unsearchable_422();
            }
            return (
                200,
                json!({ "total_count": 1, "incomplete_results": false,
                        "items": [search_hit("a", "b", 7)] })
                .to_string(),
            );
        }
        match target {
            "/repos/a/b" => (200, json!({ "full_name": "a/b" }).to_string()),
            "/repos/c/d" => (404, json!({ "message": "Not Found" }).to_string()),
            "/repos/e/f" => (
                403,
                json!({ "message": "Resource not accessible by personal access token" })
                    .to_string(),
            ),
            _ => (
                404,
                json!({ "message": format!("unexpected {target}") }).to_string(),
            ),
        }
    }))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");

    let page = sc
        .list_prs(
            &RepoRef::new("a", "b"),
            PrQuery {
                state: Some(intent_sourcecontrol::PrState::Open),
                extra_repos: vec![RepoRef::new("c", "d"), RepoRef::new("e", "f")],
                ..PrQuery::default()
            },
        )
        .await
        .expect("retry over the readable remainder must succeed");

    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].number, 7);
    assert_eq!(page.items[0].url, "https://github.com/a/b/pull/7");

    let seen = seen.lock().unwrap().clone();
    let searches: Vec<&String> = seen
        .iter()
        .filter(|t| t.starts_with("/search/issues"))
        .collect();
    assert_eq!(
        searches.len(),
        2,
        "one rejected search + one retry: {seen:?}"
    );
    assert!(
        searches[0].contains("q=is:pr repo:a/b repo:c/d repo:e/f is:open"),
        "first search spans the whole scope: {}",
        searches[0]
    );
    assert!(
        searches[1].contains("q=is:pr repo:a/b is:open"),
        "retry spans only the readable remainder: {}",
        searches[1]
    );
    assert!(
        !searches[1].contains("repo:c/d") && !searches[1].contains("repo:e/f"),
        "dropped repos must not be retried: {}",
        searches[1]
    );
    let probes: Vec<&String> = seen.iter().filter(|t| t.starts_with("/repos/")).collect();
    assert_eq!(
        probes,
        vec!["/repos/a/b", "/repos/c/d", "/repos/e/f"],
        "each scoped repo is probed exactly once, in scope order"
    );
}

/// The negative paths: when the retry over the readable remainder is still
/// rejected, the 422 surfaces as [`Error::Conflict`]; and when every probe
/// says readable (nothing droppable) the original rejection surfaces with NO
/// retry at all.
#[tokio::test]
async fn multi_repo_search_surfaces_rejection_when_nothing_helps() {
    // Retry still 422s → error surfaces (issues surface, same helper).
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let mock = spawn_mock_with(recording(seen.clone(), |target| {
        if target.starts_with("/search/issues") {
            return unsearchable_422();
        }
        match target {
            "/repos/a/b" => (200, json!({ "full_name": "a/b" }).to_string()),
            _ => (404, json!({ "message": "Not Found" }).to_string()),
        }
    }))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");
    let err = sc
        .list_issues(
            &RepoRef::new("a", "b"),
            IssueQuery {
                extra_repos: vec![RepoRef::new("c", "d")],
                ..IssueQuery::default()
            },
        )
        .await
        .expect_err("a retry that is still rejected must fail");
    assert!(matches!(err, Error::Conflict(_)), "{err:?}");
    let seen = seen.lock().unwrap().clone();
    let searches = seen
        .iter()
        .filter(|t| t.starts_with("/search/issues"))
        .count();
    assert_eq!(searches, 2, "exactly one retry, never more: {seen:?}");
    assert!(
        seen.iter().any(|t| t == "/repos/c/d"),
        "the unreadable repo was probed: {seen:?}"
    );

    // Nothing droppable (every probe readable) → original error, no retry.
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let mock = spawn_mock_with(recording(seen.clone(), |target| {
        if target.starts_with("/search/issues") {
            return unsearchable_422();
        }
        (200, json!({ "full_name": target }).to_string())
    }))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");
    let err = sc
        .list_prs(
            &RepoRef::new("a", "b"),
            PrQuery {
                extra_repos: vec![RepoRef::new("c", "d")],
                ..PrQuery::default()
            },
        )
        .await
        .expect_err("nothing droppable surfaces the original rejection");
    assert!(matches!(err, Error::Conflict(_)), "{err:?}");
    let seen = seen.lock().unwrap().clone();
    let searches = seen
        .iter()
        .filter(|t| t.starts_with("/search/issues"))
        .count();
    assert_eq!(
        searches, 1,
        "no retry when no repo can be dropped: {seen:?}"
    );
    assert_eq!(
        seen.iter().filter(|t| t.starts_with("/repos/")).count(),
        2,
        "both scoped repos were probed: {seen:?}"
    );

    // A single-repo scope never probes: the 422 surfaces straight away.
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let mock = spawn_mock_with(recording(seen.clone(), |_| unsearchable_422())).await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");
    let err = sc
        .list_prs(
            &RepoRef::new("a", "b"),
            PrQuery {
                search: Some("needle".into()),
                ..PrQuery::default()
            },
        )
        .await
        .expect_err("single-repo rejection surfaces unchanged");
    assert!(matches!(err, Error::Conflict(_)), "{err:?}");
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1, "one search, no probes: {seen:?}");
    assert!(seen[0].starts_with("/search/issues"), "{seen:?}");

    // A 422 unrelated to scope readability (here: a page past GitHub's
    // 1000-result window) on a multi-repo scope surfaces as-is — no probes,
    // no retry — and its detail is carried on the error message.
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let mock = spawn_mock_with(recording(seen.clone(), |_| {
        (
            422,
            json!({
                "message": "Validation Failed",
                "errors": [{
                    "message": "Only the first 1000 search results are available",
                    "resource": "Search",
                    "field": "q",
                    "code": "invalid"
                }],
                "documentation_url": "https://docs.github.com/v3/search/"
            })
            .to_string(),
        )
    }))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");
    let err = sc
        .list_prs(
            &RepoRef::new("a", "b"),
            PrQuery {
                extra_repos: vec![RepoRef::new("c", "d")],
                ..PrQuery::default()
            },
        )
        .await
        .expect_err("an unrelated 422 surfaces without probing");
    match &err {
        Error::Conflict(msg) => assert!(
            msg.contains("Only the first 1000 search results are available"),
            "422 detail folded into the message: {msg}"
        ),
        other => panic!("expected Conflict, got {other:?}"),
    }
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1, "one search, no probes, no retry: {seen:?}");
    assert!(seen[0].starts_with("/search/issues"), "{seen:?}");
}

fn review_threads_envelope() -> Value {
    json!({
        "data": {
            "repository": {
                "pullRequest": {
                    "reviewThreads": {
                        "pageInfo": { "hasNextPage": false, "endCursor": "Y3Vyc29yOjI=" },
                        "nodes": [
                            {
                                "id": "PRRT_resolved",
                                "isResolved": true,
                                "comments": { "nodes": [{
                                    "id": "PRRC_1", "body": "nit", "author": { "login": "octocat" },
                                    "path": "src/lib.rs", "line": 12, "createdAt": "2026-08-06T00:00:00Z"
                                }] }
                            },
                            {
                                "id": "PRRT_open",
                                "isResolved": false,
                                "comments": { "nodes": [{
                                    "id": "PRRC_2", "body": "please fix", "author": { "login": "octocat" },
                                    "path": "src/lib.rs", "line": 34, "createdAt": "2026-08-06T00:01:00Z"
                                }] }
                            }
                        ]
                    }
                }
            }
        }
    })
}

/// The success path: a real GitHub `{ "data": ... }` envelope must yield the
/// review threads with their `isResolved` state, not a decode error.
#[tokio::test]
async fn get_review_threads_parses_graphql_data_envelope() {
    let mock = spawn_mock_graphql(review_threads_envelope()).await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");

    let page = sc
        .get_review_threads(
            &RepoRef::new("intent-hq", "intentd"),
            928,
            PageParams::first(100),
        )
        .await
        .expect("graphql review threads");

    assert_eq!(page.next_cursor, None);
    let resolution: Vec<(String, bool)> = page
        .items
        .iter()
        .map(|t| (t.id.clone(), t.is_resolved))
        .collect();
    assert_eq!(
        resolution,
        vec![
            ("PRRT_resolved".to_string(), true),
            ("PRRT_open".to_string(), false)
        ]
    );
    assert_eq!(page.items[0].comments.len(), 1);
    assert_eq!(page.items[0].comments[0].path, "src/lib.rs");
}

/// A GraphQL error envelope must still surface as an error.
#[tokio::test]
async fn get_review_threads_surfaces_graphql_errors() {
    let mock = spawn_mock_graphql(json!({
        "data": null,
        "errors": [{ "message": "Could not resolve to a Repository" }]
    }))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");

    let err = sc
        .get_review_threads(
            &RepoRef::new("intent-hq", "nope"),
            928,
            PageParams::first(100),
        )
        .await
        .expect_err("graphql error envelope must fail");
    assert!(
        err.to_string()
            .contains("Could not resolve to a Repository"),
        "error should carry the GraphQL message: {err}"
    );
    assert!(
        matches!(err, Error::Api(_)),
        "a non-rate-limit GraphQL error stays a generic API error: {err:?}"
    );
}

/// GitHub reports GraphQL quota exhaustion as an HTTP 200 envelope carrying a
/// `RATE_LIMIT` error, not a 403/429 — the envelope must classify as
/// [`Error::RateLimited`] so callers pause the same way they do for REST.
fn rate_limit_envelope() -> Value {
    json!({
        "data": null,
        "errors": [{ "type": "RATE_LIMIT", "message": "API rate limit already exceeded" }]
    })
}

/// A `RATE_LIMIT` GraphQL envelope on the review-thread read surfaces as
/// [`Error::RateLimited`] carrying GitHub's message.
#[tokio::test]
async fn get_review_threads_classifies_graphql_rate_limit() {
    let mock = spawn_mock_graphql(rate_limit_envelope()).await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");

    let err = sc
        .get_review_threads(
            &RepoRef::new("intent-hq", "intentd"),
            928,
            PageParams::first(100),
        )
        .await
        .expect_err("rate-limit envelope must fail");
    assert!(
        matches!(&err, Error::RateLimited(msg) if msg.contains("API rate limit already exceeded")),
        "expected RateLimited carrying GitHub's message: {err:?}"
    );
}

/// The merge-requirements probe must NOT mistake a `RATE_LIMIT` envelope for
/// the merge-queue schema rejection: no degraded retry, the rate limit is a
/// hard [`Error::RateLimited`] failure after exactly one request.
#[tokio::test]
async fn merge_requirements_classifies_graphql_rate_limit_without_retry() {
    let requests = Arc::new(Mutex::new(0usize));
    let seen = requests.clone();
    let mock = spawn_mock_graphql_with(Arc::new(move |_: &str| {
        *seen.lock().unwrap() += 1;
        rate_limit_envelope().to_string()
    }))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");

    let err = sc
        .merge_requirements(&RepoRef::new("intent-hq", "intentd"), 928)
        .await
        .expect_err("rate-limit envelope must fail the probe");
    assert!(
        matches!(&err, Error::RateLimited(msg) if msg.contains("API rate limit already exceeded")),
        "expected RateLimited, got {err:?}"
    );
    assert_eq!(
        *requests.lock().unwrap(),
        1,
        "a rate limit must not trigger the merge-queue schema fallback retry"
    );
}

/// Schema tolerance for hosts that predate merge queues (older GHES): the
/// host rejects the WHOLE merge-requirements query over the unknown
/// `isInMergeQueue` field, and the probe retries once without that selection —
/// the signal degrades to `None` instead of failing the entire checklist.
#[tokio::test]
async fn merge_requirements_retries_without_is_in_merge_queue_on_old_schemas() {
    let mock = spawn_mock_graphql_with(Arc::new(|request: &str| {
        if request.contains("isInMergeQueue") {
            // The primary query names the field the schema lacks.
            json!({
                "data": null,
                "errors": [{
                    "message": "Field 'isInMergeQueue' doesn't exist on type 'PullRequest'"
                }]
            })
            .to_string()
        } else {
            // The degraded retry succeeds with the remaining signals.
            json!({
                "data": {
                    "repository": {
                        "pullRequest": {
                            "headRefOid": "0123456789abcdef0123456789abcdef01234567",
                        "mergeStateStatus": "CLEAN",
                            "reviewDecision": "APPROVED",
                            "commits": { "nodes": [{ "commit": { "oid": "0123456789abcdef0123456789abcdef01234567", "statusCheckRollup": {
                                "contexts": { "nodes": [], "totalCount": 0, "pageInfo": { "hasNextPage": false, "endCursor": null } }
                            } } }] }
                        }
                    }
                }
            })
            .to_string()
        }
    }))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");

    let signals = sc
        .merge_requirements(&RepoRef::new("intent-hq", "intentd"), 928)
        .await
        .expect("degraded retry must succeed");
    assert_eq!(signals.is_in_merge_queue, None, "signal degrades to None");
    assert_eq!(
        signals.merge_queue_removal, None,
        "removal event degrades to None alongside the flag"
    );
    assert_eq!(signals.merge_state_status.as_deref(), Some("CLEAN"));
    assert!(signals.checks_known, "the rollup survived the retry");
}

/// The success path fetches the PR's latest merge-queue removal event in the
/// same round trip and surfaces it as `merge_queue_removal`; an empty
/// timeline window (never ejected) yields `None`.
#[tokio::test]
async fn merge_requirements_parses_merge_queue_removal_event() {
    let envelope = |timeline_nodes: Value| {
        json!({
            "data": {
                "repository": {
                    "pullRequest": {
                        "headRefOid": "0123456789abcdef0123456789abcdef01234567",
                        "mergeStateStatus": "CLEAN",
                        "isInMergeQueue": false,
                        "timelineItems": { "nodes": timeline_nodes },
                        "reviewDecision": "APPROVED",
                        "commits": { "nodes": [{ "commit": { "oid": "0123456789abcdef0123456789abcdef01234567", "statusCheckRollup": {
                            "contexts": { "nodes": [], "totalCount": 0, "pageInfo": { "hasNextPage": false, "endCursor": null } }
                        } } }] }
                    }
                }
            }
        })
    };

    let mock = spawn_mock_graphql(envelope(json!([{
        "createdAt": "2026-08-26T22:26:36Z",
        "reason": "failed_checks"
    }])))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");
    let signals = sc
        .merge_requirements(&RepoRef::new("intent-hq", "intentd"), 1517)
        .await
        .expect("merge requirements");
    let removal = signals.merge_queue_removal.expect("removal event surfaced");
    assert_eq!(removal.at, "2026-08-26T22:26:36Z");
    assert_eq!(removal.reason.as_deref(), Some("failed_checks"));
    assert_eq!(signals.is_in_merge_queue, Some(false));

    let mock = spawn_mock_graphql(envelope(json!([]))).await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");
    let signals = sc
        .merge_requirements(&RepoRef::new("intent-hq", "intentd"), 1517)
        .await
        .expect("merge requirements");
    assert_eq!(signals.merge_queue_removal, None, "never ejected");
}

/// One mock host for the merge-requirements probe: the GraphQL read succeeds
/// with a PR on base `main`, and the nested REST `branch_rules` read
/// (`GET /repos/{owner}/{repo}/rules/branches/main`) answers `rules`.
fn merge_requirements_host_with_branch_rules(rules: (u16, String)) -> Responder {
    Arc::new(move |request: &str| {
        if request_target(request).starts_with("/repos/intent-hq/intentd/rules/branches/") {
            return rules.clone();
        }
        (
            200,
            json!({
                "data": {
                    "repository": {
                        "pullRequest": {
                            "headRefOid": "0123456789abcdef0123456789abcdef01234567",
                        "mergeStateStatus": "CLEAN",
                            "isInMergeQueue": false,
                            "timelineItems": { "nodes": [] },
                            "reviewDecision": "APPROVED",
                            "baseRefName": "main",
                            "commits": { "nodes": [{ "commit": { "oid": "0123456789abcdef0123456789abcdef01234567", "statusCheckRollup": {
                                "contexts": { "nodes": [], "totalCount": 0, "pageInfo": { "hasNextPage": false, "endCursor": null } }
                            } } }] }
                        }
                    }
                }
            })
            .to_string(),
        )
    })
}

/// Quota exhaustion on the nested `branch_rules` REST read is NOT a degradable
/// error: it must propagate as [`Error::RateLimited`] so the PR monitor opens
/// the shared forge rate-limit pause like it does for every other read in the
/// poll, instead of persisting a `rulesKnown: false` checklist as a successful
/// poll (intent-hq/intent#5281).
#[tokio::test]
async fn merge_requirements_propagates_rate_limited_branch_rules_read() {
    let mock = spawn_mock_with(merge_requirements_host_with_branch_rules((
        403,
        json!({ "message": "API rate limit exceeded for user ID 526899." }).to_string(),
    )))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");

    let err = sc
        .merge_requirements(&RepoRef::new("intent-hq", "intentd"), 928)
        .await
        .expect_err("a rate-limited branch_rules read must fail the probe");
    assert!(
        matches!(&err, Error::RateLimited(msg) if msg.contains("API rate limit exceeded")),
        "expected RateLimited carrying GitHub's message: {err:?}"
    );
}

/// Every other `branch_rules` failure (older GHES without the endpoint, a
/// token without the scope) keeps degrading: the probe succeeds with
/// `branch_rules: None` (`rulesKnown: false` on the checklist).
#[tokio::test]
async fn merge_requirements_degrades_branch_rules_on_non_rate_limit_error() {
    let mock = spawn_mock_with(merge_requirements_host_with_branch_rules((
        404,
        json!({ "message": "Not Found" }).to_string(),
    )))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");

    let signals = sc
        .merge_requirements(&RepoRef::new("intent-hq", "intentd"), 928)
        .await
        .expect("an unreadable branch_rules endpoint degrades, not fails");
    assert_eq!(signals.branch_rules, None, "rules degrade to unknown");
    assert_eq!(signals.merge_state_status.as_deref(), Some("CLEAN"));
    assert!(signals.checks_known, "the probe's other signals survive");
}

// ---------------------------------------------------------------------------
// Folded PR observation: count parity with the per-signal reads it replaces.
// ---------------------------------------------------------------------------

/// A PR past both per-signal ceilings: more conversation comments than the
/// single `per_page=100` page `list_comments` reads, and a review thread with
/// more replies than the `comments(first: 100)` window of the paged read.
const BUSY_CONVERSATION_COMMENTS: i64 = 2426;
const BUSY_THREAD_REPLIES: i64 = 250;

/// The folded observation the mock host reports for the busy PR: exact
/// `totalCount`s, as GitHub's GraphQL reports them.
fn busy_pr_observation_envelope() -> Value {
    json!({
        "data": {
            "repository": {
                "pullRequest": {
                    "number": 42,
                    "url": "https://github.com/intent-hq/intentd/pull/42",
                    "title": "busy",
                    "body": "",
                    "state": "OPEN",
                    "isDraft": false,
                    "headRefName": "feat/busy",
                    "headRefOid": "0123456789abcdef0123456789abcdef01234567",
                    "author": { "login": "octocat" },
                    "mergeable": "MERGEABLE",
                    "createdAt": "2026-08-06T00:00:00Z",
                    "updatedAt": "2026-08-06T00:00:00Z",
                    "mergeStateStatus": "CLEAN",
                    "isInMergeQueue": false,
                    "timelineItems": { "nodes": [] },
                    "reviewDecision": "APPROVED",
                    "baseRefName": "main",
                    "commits": { "nodes": [{ "commit": { "oid": "0123456789abcdef0123456789abcdef01234567", "statusCheckRollup": {
                        "contexts": { "nodes": [], "totalCount": 0, "pageInfo": { "hasNextPage": false, "endCursor": null } }
                    } } }] },
                    "reviews": { "pageInfo": { "hasPreviousPage": false }, "nodes": [] },
                    "reviewThreads": {
                        "pageInfo": { "hasNextPage": false },
                        "nodes": [
                            { "isResolved": false, "comments": { "totalCount": BUSY_THREAD_REPLIES } },
                            { "isResolved": true, "comments": { "totalCount": 1 } }
                        ]
                    },
                    "comments": { "totalCount": BUSY_CONVERSATION_COMMENTS }
                }
            }
        }
    })
}

/// The paged review-thread read for the same PR: the busy thread's
/// `comments(first: 100)` window carries exactly 100 of its replies.
fn busy_review_threads_envelope() -> Value {
    let comment = |i: i64| {
        json!({
            "id": format!("PRRC_{i}"), "body": "reply", "author": { "login": "octocat" },
            "path": "src/lib.rs", "line": 12, "createdAt": "2026-08-06T00:00:00Z"
        })
    };
    json!({
        "data": {
            "repository": {
                "pullRequest": {
                    "reviewThreads": {
                        "pageInfo": { "hasNextPage": false, "endCursor": "Y3Vyc29yOjI=" },
                        "nodes": [
                            {
                                "id": "PRRT_busy",
                                "isResolved": false,
                                "comments": { "nodes": (0..100).map(comment).collect::<Vec<_>>() }
                            },
                            {
                                "id": "PRRT_resolved",
                                "isResolved": true,
                                "comments": { "nodes": [comment(100)] }
                            }
                        ]
                    }
                }
            }
        }
    })
}

/// The single `per_page=100` page `list_comments` reads for the same PR.
fn busy_conversation_page() -> Value {
    Value::Array(
        (0..100)
            .map(|i| {
                json!({
                    "id": 1000 + i, "user": { "login": "octocat" }, "body": "comment",
                    "created_at": "2026-08-06T00:00:00Z",
                    "html_url": format!("https://github.com/intent-hq/intentd/pull/42#issuecomment-{i}")
                })
            })
            .collect(),
    )
}

/// One mock host serving the busy PR to both the folded observation and the
/// per-signal reads it replaces, so a test can compare what each reports.
fn busy_pr_host() -> Responder {
    Arc::new(|request: &str| {
        let body = if request.contains("GetPrObservation") {
            busy_pr_observation_envelope()
        } else if request.contains("GetReviewThreads") {
            busy_review_threads_envelope()
        } else if request_target(request).starts_with("/repos/intent-hq/intentd/issues/42/comments")
        {
            busy_conversation_page()
        } else {
            return (404, json!({ "message": "unexpected request" }).to_string());
        };
        (200, body.to_string())
    })
}

/// Count parity past the per-signal ceilings, against the real adapter: the
/// folded read's conversation and review-comment counts must equal what the
/// paged reads report for the same forge state (100 and 101 here), not the
/// unbounded `totalCount`s (2426 and 251). Otherwise a poll that fell back
/// to the per-signal reads on such a PR would see a count change the forge
/// never made and fabricate a new-comment wake.
#[tokio::test]
async fn pr_observation_counts_match_the_per_signal_reads_past_their_ceilings() {
    let mock = spawn_mock_with(busy_pr_host()).await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri))
        .expect("build github client");
    let repo = RepoRef::new("intent-hq", "intentd");

    let observation = sc
        .pr_observation(&repo, 42)
        .await
        .expect("folded read")
        .expect("github folds the read");
    let threads = sc
        .get_review_threads(&repo, 42, PageParams::first(100))
        .await
        .expect("paged review threads");
    let comments = sc
        .list_comments(&repo, 42)
        .await
        .expect("conversation page");

    let count = |n: usize| i64::try_from(n).expect("count fits in i64");
    let paged_conversation = count(comments.len());
    let paged_review_comments = count(threads.items.iter().map(|t| t.comments.len()).sum());
    let paged_unresolved = count(threads.items.iter().filter(|t| !t.is_resolved).count());
    assert!(
        paged_conversation < BUSY_CONVERSATION_COMMENTS
            && paged_review_comments < BUSY_THREAD_REPLIES,
        "the fixture must exceed the per-signal ceilings for parity to mean saturation"
    );

    let tally = observation.threads.expect("threads fit the folded window");
    assert_eq!(
        observation.conversation_count, paged_conversation,
        "folded conversation count must equal the single page list_comments reads"
    );
    assert_eq!(
        tally.review_comment_count, paged_review_comments,
        "folded review-comment count must equal the paged threads' comment windows"
    );
    assert_eq!(tally.unresolved, paged_unresolved);
}

#[tokio::test]
async fn traffic_counts_actual_pages_retries_errors_and_caller_without_payloads() {
    use intent_sourcecontrol::traffic::{
        with_caller, with_traffic, Caller, Operation, Resource, Traffic,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let server_calls = calls.clone();
    let mock = spawn_mock_with_headers(Arc::new(move |request| {
        let n = server_calls.fetch_add(1, Ordering::SeqCst);
        assert!(request.contains("authorization: Bearer secret-fixture-token"));
        let target = request_target(request);
        let (status, body) = if n == 0 {
            (500, json!({"message":"temporary"}))
        } else if target.contains("/rules/branches/") {
            (403, json!({"message":"forbidden private-body"}))
        } else if target.contains("/pulls/17") {
            (404, json!({"message":"missing"}))
        } else {
            (200, json!([]))
        };
        (status, "x-ratelimit-resource: core\r\nx-ratelimit-remaining: 12\r\nx-ratelimit-limit: 5000\r\nx-ratelimit-used: 4988\r\nx-ratelimit-reset: 1234\r\n".into(), body.to_string())
    })).await;
    let sc = GitHubSourceControl::new("secret-fixture-token", Some(&mock.base_uri)).unwrap();
    let traffic = Traffic::default();
    let repo = RepoRef::new("private-owner", "private-repo");
    with_traffic(
        traffic.clone(),
        with_caller(Caller::GitRootRefresh, async {
            for cursor in [None, Some("2".into())] {
                sc.list_prs(
                    &repo,
                    PrQuery {
                        cursor,
                        ..PrQuery::default()
                    },
                )
                .await
                .unwrap();
            }
            assert!(sc.get_pr(&repo, 17).await.is_err());
            assert!(sc.branch_rules(&repo, "private-branch").await.is_err());
        }),
    )
    .await;
    let snapshot = traffic.snapshot();
    let discovery = &snapshot.counts[&(Caller::GitRootRefresh, Operation::Discovery)];
    assert_eq!(
        discovery.rest_requests, 3,
        "first page retried once, then page two"
    );
    assert_eq!(discovery.page_requests, 3);
    assert_eq!(discovery.continuation_requests, 1);
    assert_eq!(discovery.http_errors, 1);
    assert_eq!(
        snapshot.counts[&(Caller::GitRootRefresh, Operation::PrDetail)].http_errors,
        1
    );
    assert_eq!(
        snapshot.counts[&(Caller::GitRootRefresh, Operation::Rules)].rest_requests,
        1
    );
    let quota = &snapshot.quotas[&(Caller::GitRootRefresh, Operation::Discovery, Resource::Core)];
    assert_eq!(
        (quota.remaining, quota.used, quota.reset),
        (Some(12), Some(4988), Some(1234))
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        5,
        "the collector must not probe GitHub"
    );
    let diagnostic = format!("{snapshot:?}");
    for private in [
        "secret-fixture-token",
        "private-owner",
        "private-repo",
        "private-branch",
        "private-body",
        &mock.base_uri,
    ] {
        assert!(!diagnostic.contains(private));
    }
}

#[tokio::test]
async fn traffic_separates_graphql_points_schema_fallback_and_unknown_cost() {
    use intent_sourcecontrol::traffic::{with_traffic, Caller, Operation, Traffic};
    let mock = spawn_mock_graphql_with(Arc::new(|request| {
        assert!(request.contains("rateLimit { cost }"));
        if request.contains("isInMergeQueue") {
            json!({"errors":[{"message":"Field 'isInMergeQueue' doesn't exist on type 'PullRequest'"}]}).to_string()
        } else {
            json!({"data":{"rateLimit":{"cost":7},"repository":{"pullRequest":{"mergeStateStatus":"CLEAN"}}}}).to_string()
        }
    })).await;
    let sc = GitHubSourceControl::new("fake", Some(&mock.base_uri)).unwrap();
    let traffic = Traffic::default();
    with_traffic(
        traffic.clone(),
        sc.merge_requirements(&RepoRef::new("o", "r"), 17),
    )
    .await
    .unwrap();
    let c = traffic.snapshot().counts[&(Caller::OnDemand, Operation::PrDetail)].clone();
    assert_eq!(c.graphql_requests, 2);
    assert_eq!(c.graphql_points, 7);
    assert_eq!(
        c.graphql_cost_observations, 1,
        "rejected query's cost remains unknown"
    );
    assert_eq!(c.graphql_errors, 1);
    assert_eq!(c.fallback_requests, 1);
    assert_eq!(c.rest_requests, 0);
}

#[tokio::test]
async fn traffic_counts_redirects_and_retains_task_attribution_across_octocrab_buffer() {
    use intent_sourcecontrol::traffic::{with_caller, with_traffic, Caller, Operation, Traffic};
    let mock = spawn_mock_with_headers(Arc::new(|request| {
        if request_target(request).contains("/pulls?") {
            (
                307,
                "location: /repos/o/r/pulls-redirected\r\n".into(),
                "{}".into(),
            )
        } else {
            (200, String::new(), "[]".into())
        }
    }))
    .await;
    let sc = GitHubSourceControl::new("fake", Some(&mock.base_uri)).unwrap();
    let traffic = Traffic::default();
    let repo = RepoRef::new("o", "r");
    with_traffic(traffic.clone(), async {
        let (a, b) = tokio::join!(
            with_caller(
                Caller::WorkspaceRefresh,
                sc.list_prs(&repo, PrQuery::default())
            ),
            with_caller(
                Caller::GitRootRefresh,
                sc.list_prs(&repo, PrQuery::default())
            )
        );
        a.unwrap();
        b.unwrap();
    })
    .await;
    let snapshot = traffic.snapshot();
    for caller in [Caller::WorkspaceRefresh, Caller::GitRootRefresh] {
        assert_eq!(
            snapshot.counts[&(caller, Operation::Discovery)].rest_requests,
            1
        );
        assert_eq!(
            snapshot.counts[&(caller, Operation::Other)].rest_requests,
            1
        );
    }
    assert!(!snapshot.counts.keys().any(|(c, _)| *c == Caller::OnDemand));
}

#[tokio::test]
async fn traffic_records_transport_failures_without_inventing_quota_or_success() {
    use intent_sourcecontrol::traffic::{with_traffic, Caller, Operation, Traffic};
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    // A bound, non-listening socket is not portable; close each accepted stream
    // instead so every attempt fails without reserving a supposedly unused port.
    let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = accepts.clone();
    let server = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            drop(stream);
        }
    });
    let sc = GitHubSourceControl::new("fake", Some(&format!("http://{address}"))).unwrap();
    let traffic = Traffic::default();
    let result = with_traffic(traffic.clone(), sc.get_pr(&RepoRef::new("o", "r"), 1)).await;
    server.abort();
    assert!(result.is_err());
    let s = traffic.snapshot();
    let c = &s.counts[&(Caller::OnDemand, Operation::PrDetail)];
    assert_eq!(
        c.rest_requests, 4,
        "original attempt and three configured retries"
    );
    assert_eq!(c.transport_errors, 4);
    assert_eq!(c.http_errors, 0);
    assert!(s.quotas.is_empty());
    assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 4);
}

#[tokio::test]
async fn traffic_quota_probes_are_separate_and_enterprise_paths_are_classified() {
    use intent_sourcecontrol::traffic::{with_traffic, Caller, Operation, Resource, Traffic};
    let mock = spawn_mock_with_headers(Arc::new(|request| {
        let target = request_target(request);
        assert!(target.starts_with("/api/v3/"));
        let resource = if target.ends_with("/graphql") { "graphql" } else { "core" };
        (200, format!("x-ratelimit-resource: {resource}\r\nx-ratelimit-limit: 5000\r\nx-ratelimit-remaining: 4999\r\n"), "[]".into())
    })).await;
    let sc = GitHubSourceControl::new("fake", Some(&format!("{}/api/v3", mock.base_uri))).unwrap();
    let traffic = Traffic::default();
    with_traffic(traffic.clone(), async {
        sc.rate_limit_status().await.unwrap();
        sc.list_prs(&RepoRef::new("o", "r"), PrQuery::default())
            .await
            .unwrap();
    })
    .await;
    let s = traffic.snapshot();
    let probes = &s.counts[&(Caller::OnDemand, Operation::QuotaProbe)];
    assert_eq!((probes.rest_requests, probes.graphql_requests), (1, 1));
    assert_eq!(
        s.counts[&(Caller::OnDemand, Operation::Discovery)].rest_requests,
        1
    );
    assert_eq!(
        s.quotas[&(Caller::OnDemand, Operation::QuotaProbe, Resource::Core)].responses,
        1
    );
    assert_eq!(
        s.quotas[&(Caller::OnDemand, Operation::QuotaProbe, Resource::Graphql)].responses,
        1
    );
}

#[tokio::test]
async fn traffic_transport_strips_authentication_on_cross_origin_redirects() {
    let destination = spawn_mock_with(Arc::new(|request| {
        assert!(
            !request.to_ascii_lowercase().contains("authorization:"),
            "redirect must not disclose credentials"
        );
        (200, "[]".into())
    }))
    .await;
    let location = format!("location: {}/repos/o/r/pulls\r\n", destination.base_uri);
    let origin = spawn_mock_with_headers(Arc::new(move |request| {
        assert!(request.contains("authorization: Bearer private-token"));
        (307, location.clone(), "{}".into())
    }))
    .await;
    let sc = GitHubSourceControl::new("private-token", Some(&origin.base_uri)).unwrap();
    sc.list_prs(&RepoRef::new("o", "r"), PrQuery::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn traffic_rest_branch_named_graphql_remains_rules_with_enterprise_prefix() {
    use intent_sourcecontrol::traffic::{with_traffic, Caller, Operation, Traffic};
    for prefix in ["", "/api/v3"] {
        let expected = format!("{prefix}/repos/o/r/rules/branches/graphql");
        let mock = spawn_mock_with(Arc::new(move |request| {
            assert_eq!(request_target(request), expected);
            (200, "[]".into())
        }))
        .await;
        let sc =
            GitHubSourceControl::new("fake", Some(&format!("{}{prefix}", mock.base_uri))).unwrap();
        let traffic = Traffic::default();
        with_traffic(
            traffic.clone(),
            sc.branch_rules(&RepoRef::new("o", "r"), "graphql"),
        )
        .await
        .unwrap();
        let snapshot = traffic.snapshot();
        let counts = snapshot
            .counts
            .get(&(Caller::OnDemand, Operation::Rules))
            .expect("REST rules attribution");
        assert_eq!(
            (
                counts.rest_requests,
                counts.graphql_requests,
                counts.page_requests
            ),
            (1, 0, 0)
        );
        assert_eq!(snapshot.counts.len(), 1);
    }
}

#[tokio::test]
async fn traffic_comments_count_the_single_first_page() {
    use intent_sourcecontrol::traffic::{with_traffic, Caller, Operation, Traffic};
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let mock = spawn_mock_with(Arc::new(move |request| {
        recorded.lock().unwrap().push(request_target(request));
        (200, "[]".into())
    }))
    .await;
    let sc = GitHubSourceControl::new("fake", Some(&mock.base_uri)).unwrap();
    let traffic = Traffic::default();
    with_traffic(
        traffic.clone(),
        sc.list_comments(&RepoRef::new("o", "r"), 1),
    )
    .await
    .unwrap();
    let snapshot = traffic.snapshot();
    let counts = &snapshot.counts[&(Caller::OnDemand, Operation::PrDetail)];
    assert_eq!(counts.rest_requests, 1);
    assert_eq!(counts.page_requests, 1);
    assert_eq!(counts.continuation_requests, 0);
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert!(calls[0].contains("per_page=100"));
    assert!(calls[0].contains("sort=created&direction=desc"));
}

/// intentd#2605: a hand-written watch read only the first page of reviews and
/// missed a `CHANGES_REQUESTED` review on a newer commit. `list_reviews` drains
/// every page and keeps each review's id and commit, so the PR checklist can
/// tell a fresh review from an older one with the same verdict.
#[tokio::test]
async fn list_reviews_reads_every_page_and_keeps_review_commit() {
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let mock = spawn_mock_with(recording(seen.clone(), |target| {
        assert!(
            target.starts_with("/repos/o/r/pulls/7/reviews?"),
            "{target}"
        );
        let page = target
            .split(['?', '&'])
            .find_map(|kv| kv.strip_prefix("page="))
            .expect("page param");
        let body = if page == "1" {
            Value::Array(
                (0..100)
                    .map(|i| {
                        json!({
                            "id": i,
                            "user": { "login": "bot" },
                            "state": "COMMENTED",
                            "submitted_at": format!("2026-10-24T10:{:02}:00Z", i % 60),
                            "commit_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        })
                    })
                    .collect(),
            )
        } else {
            json!([{
                "id": 5_639_064_405_u64,
                "user": { "login": "bot" },
                "state": "CHANGES_REQUESTED",
                "body": "still broken",
                "submitted_at": "2026-10-24T17:01:00Z",
                "commit_id": "c0f1e6f11c0f1e6f11c0f1e6f11c0f1e6f11c0f1",
            }])
        };
        (200, body.to_string())
    }))
    .await;
    let sc = GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri)).unwrap();
    let reviews = sc.list_reviews(&RepoRef::new("o", "r"), 7).await.unwrap();
    assert_eq!(reviews.len(), 101, "both pages are read");
    let last = reviews.last().unwrap();
    assert_eq!(
        last.verdict,
        intent_sourcecontrol::ReviewVerdict::RequestChanges
    );
    assert_eq!(last.id.as_deref(), Some("5639064405"));
    assert_eq!(
        last.commit_sha.as_deref(),
        Some("c0f1e6f11c0f1e6f11c0f1e6f11c0f1e6f11c0f1")
    );
    let requests = seen.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(
        requests[1].contains("&page=2") || requests[1].contains("?page=2"),
        "{}",
        requests[1]
    );
}
