//! `github.repos.owners` / `github.repos.create` against a loopback GitHub
//! host: owner order and paging, the user-vs-organization create route, the
//! request body, and the taken-name classification.

use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};

use intent_sourcecontrol::{
    Error, GitHubSourceControl, NewRepo, RepoOwner, RepoOwnerKind, SourceControl,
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

#[derive(Clone, Debug)]
struct Seen {
    method: String,
    target: String,
    body: Value,
}

type Responder = Arc<dyn Fn(&Seen) -> (u16, Value) + Send + Sync>;

struct Mock {
    base_uri: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

async fn spawn(respond: impl Fn(&Seen) -> (u16, Value) + Send + Sync + 'static) -> Mock {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let respond: Responder = Arc::new(respond);
    let log = seen.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let respond = respond.clone();
            let log = log.clone();
            tokio::spawn(async move {
                let _ = serve(stream, &log, respond.as_ref()).await;
            });
        }
    });
    Mock {
        base_uri: format!("http://127.0.0.1:{port}"),
        seen,
    }
}

async fn serve(
    mut stream: TcpStream,
    log: &Mutex<Vec<Seen>>,
    respond: &(dyn Fn(&Seen) -> (u16, Value) + Send + Sync),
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
    let length = head
        .lines()
        .find_map(|l| {
            let (name, value) = l.split_once(':')?;
            name.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    while buf.len() < body_start + length {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let mut first = head.lines().next().unwrap_or_default().split_whitespace();
    let seen = Seen {
        method: first.next().unwrap_or_default().into(),
        target: first.next().unwrap_or_default().into(),
        body: serde_json::from_slice(&buf[body_start..]).unwrap_or(Value::Null),
    };
    log.lock().unwrap().push(seen.clone());
    let (status, body) = respond(&seen);
    let body = body.to_string();
    let resp = format!(
        "HTTP/1.1 {status} Status\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.flush().await
}

fn client(mock: &Mock) -> GitHubSourceControl {
    GitHubSourceControl::new("token-not-a-real-secret", Some(&mock.base_uri)).unwrap()
}

fn user() -> Value {
    json!({"login":"Octo","id":1,"avatar_url":"https://avatars.example/octo"})
}

fn created(owner: &str, name: &str) -> Value {
    json!({"name":name,"owner":{"login":owner},"html_url":format!("https://github.com/{owner}/{name}"),"default_branch":"main"})
}

#[tokio::test]
async fn owners_list_the_user_first_then_every_org_page() {
    let mock = spawn(|seen| {
        if seen.target == "/user" {
            return (200, user());
        }
        assert!(seen.target.starts_with("/user/orgs?"), "{}", seen.target);
        if seen.target.ends_with("&page=1") {
            let orgs: Vec<Value> = (0..100)
                .map(|i| json!({"login":format!("org-{i}"),"avatar_url":format!("https://avatars.example/{i}")}))
                .collect();
            return (200, Value::Array(orgs));
        }
        (200, json!([{"login":"last-org"}]))
    })
    .await;
    let owners = client(&mock).list_repo_owners().await.unwrap();
    assert_eq!(owners.len(), 102);
    assert_eq!(
        owners[0],
        RepoOwner {
            login: "Octo".into(),
            kind: RepoOwnerKind::User,
            avatar_url: Some("https://avatars.example/octo".into()),
        }
    );
    assert_eq!(owners[1].login, "org-0");
    assert_eq!(owners[1].kind, RepoOwnerKind::Organization);
    assert_eq!(owners[101].login, "last-org");
    assert_eq!(owners[101].avatar_url, None);
    let targets: Vec<_> = mock
        .seen
        .lock()
        .unwrap()
        .iter()
        .map(|s| s.target.clone())
        .collect();
    assert_eq!(targets.len(), 3, "{targets:?}");
    assert!(targets[2].ends_with("&page=2"), "{targets:?}");
}

#[tokio::test]
async fn create_for_the_signed_in_user_posts_to_user_repos_case_insensitively() {
    let mock = spawn(|seen| match (seen.method.as_str(), seen.target.as_str()) {
        ("GET", "/user") => (200, user()),
        ("POST", "/user/repos") => (201, created("Octo", "new-app")),
        other => panic!("unexpected {other:?}"),
    })
    .await;
    let repo = client(&mock)
        .create_repo(NewRepo {
            owner: "octo".into(),
            name: "new-app".into(),
            private: true,
            description: Some("  A new app  ".into()),
        })
        .await
        .unwrap();
    assert_eq!(
        (repo.owner.as_str(), repo.name.as_str()),
        ("Octo", "new-app")
    );
    assert_eq!(repo.default_branch.as_deref(), Some("main"));
    let post = mock.seen.lock().unwrap()[1].clone();
    assert_eq!(
        post.body,
        json!({"name":"new-app","private":true,"auto_init":true,"description":"A new app"})
    );
}

#[tokio::test]
async fn create_for_another_owner_posts_to_the_org_and_omits_a_blank_description() {
    let mock = spawn(|seen| match (seen.method.as_str(), seen.target.as_str()) {
        ("GET", "/user") => (200, user()),
        ("POST", "/orgs/acme/repos") => (201, created("acme", "tool")),
        other => panic!("unexpected {other:?}"),
    })
    .await;
    client(&mock)
        .create_repo(NewRepo {
            owner: "acme".into(),
            name: "tool".into(),
            private: false,
            description: Some("   ".into()),
        })
        .await
        .unwrap();
    let post = mock.seen.lock().unwrap()[1].clone();
    assert_eq!(
        post.body,
        json!({"name":"tool","private":false,"auto_init":true})
    );
}

/// Only a `422` triggers the read-back that confirms a taken name: a found
/// repository is `NameTaken`, a missing one keeps the `422` conflict, and a
/// `409` or `403` never reads back. GitHub's error text is never parsed.
#[tokio::test]
async fn only_a_confirmed_422_is_a_taken_name() {
    for (status, exists, expect) in [
        (422, true, "taken"),
        (422, false, "conflict"),
        (409, true, "conflict"),
        (403, true, "auth"),
    ] {
        let mock = spawn(move |seen| match (seen.method.as_str(), seen.target.as_str()) {
            ("GET", "/user") => (200, user()),
            ("GET", "/repos/acme/tool") if exists => (200, created("acme", "tool")),
            ("GET", "/repos/acme/tool") => (404, json!({"message":"Not Found"})),
            _ => (status, json!({"message":"Repository creation failed.","errors":[{"message":"text the daemon ignores"}]})),
        })
        .await;
        let error = client(&mock)
            .create_repo(NewRepo {
                owner: "acme".into(),
                name: "tool".into(),
                private: true,
                description: None,
            })
            .await
            .unwrap_err();
        match expect {
            "taken" => assert!(
                matches!(error, Error::NameTaken(ref s) if s == "acme/tool"),
                "{error:?}"
            ),
            "conflict" => assert!(matches!(error, Error::Conflict(_)), "{error:?}"),
            _ => assert!(matches!(error, Error::Auth(_)), "{error:?}"),
        }
        let read_back = mock
            .seen
            .lock()
            .unwrap()
            .iter()
            .any(|s| s.target == "/repos/acme/tool");
        assert_eq!(read_back, status == 422, "{status}");
    }
}
