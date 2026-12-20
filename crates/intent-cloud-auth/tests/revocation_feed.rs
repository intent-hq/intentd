//! The revocation feed against a real `nats-server` and a fake catch-up
//! source (feature `client`). Skips when no `nats-server` is installed,
//! unless `INTENTD_REQUIRE_NATS=1`.

#![cfg(feature = "client")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_cloud_auth::client::ClientError;
use intent_cloud_auth::{
    run_revocation_feed, FeedConfig, RevocationEvent, RevocationSource, SharedRevocations,
};
use intentd_test_support::nats::{FaultProxy, NatsServer};
use intentd_test_support::test_timeout;
use tokio::sync::mpsc;

/// The account API's revocation table, served after a cursor.
#[derive(Default)]
struct FakeSource {
    rows: Mutex<Vec<RevocationEvent>>,
    reads: Mutex<Vec<i64>>,
    down: Mutex<bool>,
}

impl FakeSource {
    fn add(&self, event: RevocationEvent) {
        self.rows.lock().unwrap().push(event);
    }
}

impl RevocationSource for FakeSource {
    async fn revocations_after(
        &self,
        after: i64,
        limit: u32,
    ) -> Result<Vec<RevocationEvent>, ClientError> {
        self.reads.lock().unwrap().push(after);
        if *self.down.lock().unwrap() {
            return Err(ClientError::Status {
                path: "/internal/v1/revocations".into(),
                status: 503,
            });
        }
        Ok(self
            .rows
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.id > after)
            .take(limit as usize)
            .cloned()
            .collect())
    }
}

fn now() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs(),
    )
    .unwrap()
}

fn event(id: i64, user: &str) -> RevocationEvent {
    RevocationEvent {
        id,
        user: Some(user.into()),
        tenant: Some("t1".into()),
        sid: None,
        not_before: now() + 1,
        reason: "tenant-member-removed".into(),
    }
}

struct Feed {
    set: SharedRevocations,
    seen: mpsc::UnboundedReceiver<i64>,
    _stop: tokio::sync::oneshot::Sender<()>,
}

fn start(nats: Option<async_nats::Client>, source: Arc<FakeSource>, config: FeedConfig) -> Feed {
    let set = SharedRevocations::new();
    let (tx, seen) = mpsc::unbounded_channel();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(run_revocation_feed(
        nats,
        source,
        set.clone(),
        config,
        move |e: &RevocationEvent| {
            let _ = tx.send(e.id);
        },
        async move {
            let _ = stopped.await;
        },
    ));
    Feed {
        set,
        seen,
        _stop: stop,
    }
}

async fn next_seen(feed: &mut Feed) -> i64 {
    tokio::time::timeout(test_timeout(Duration::from_secs(10)), feed.seen.recv())
        .await
        .expect("no revocation reached the callback")
        .unwrap()
}

fn config(server: &NatsServer) -> FeedConfig {
    FeedConfig {
        catch_up_interval: Duration::from_secs(3600),
        reconnect_check_interval: Duration::from_millis(50),
        page_limit: 2,
        subject: format!("{}.intent.auth.revocations", server.subject_prefix()),
    }
}

#[tokio::test]
async fn start_reads_every_page_then_nats_delivers_once() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let source = Arc::new(FakeSource::default());
    for id in 1..=5 {
        source.add(event(id, &format!("u{id}")));
    }
    let nats = async_nats::connect(server.url()).await.unwrap();
    let config = config(&server);
    let subject = config.subject.clone();
    let mut feed = start(Some(nats.clone()), Arc::clone(&source), config);
    let mut got = Vec::new();
    for _ in 0..5 {
        got.push(next_seen(&mut feed).await);
    }
    assert_eq!(got, vec![1, 2, 3, 4, 5], "pages of two, oldest first");
    assert_eq!(feed.set.cursor(), 5);
    assert!(feed.set.is_revoked("u3", "t1", "s", now() - 10));

    // A live message, then the same message again (at-least-once): one call.
    let six = serde_json::to_vec(&event(6, "u6")).unwrap();
    nats.publish(subject.clone(), six.clone().into())
        .await
        .unwrap();
    nats.publish(subject.clone(), six.into()).await.unwrap();
    nats.publish(subject, b"not json".to_vec().into())
        .await
        .unwrap();
    let seven = serde_json::to_vec(&event(7, "u7")).unwrap();
    nats.publish(
        format!("{}.intent.auth.revocations", server.subject_prefix()),
        seven.into(),
    )
    .await
    .unwrap();
    nats.flush().await.unwrap();
    assert_eq!(next_seen(&mut feed).await, 6);
    assert_eq!(next_seen(&mut feed).await, 7, "the repeat of 6 was dropped");
    assert!(feed.set.is_revoked("u6", "t1", "s", now() - 10));
    assert_eq!(feed.set.cursor(), 5, "NATS never moves the cursor");
}

#[tokio::test]
async fn a_reconnect_catches_up_what_nats_missed() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let proxy = FaultProxy::start(server.addr()).await;
    let source = Arc::new(FakeSource::default());
    let nats = async_nats::ConnectOptions::new()
        .retry_on_initial_connect()
        .connect(proxy.url())
        .await
        .unwrap();
    let mut feed = start(Some(nats.clone()), Arc::clone(&source), config(&server));
    // Wait for the start read so the cut below is a reconnect.
    tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
        while source.reads.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // The connection drops; meanwhile a revocation is written but never
    // reaches this subscriber over NATS.
    proxy.set_down(true);
    proxy.cut();
    source.add(event(1, "u1"));
    proxy.set_down(false);
    assert_eq!(
        next_seen(&mut feed).await,
        1,
        "caught up after the reconnect"
    );
    assert!(feed.set.is_revoked("u1", "t1", "s", now() - 10));
}

#[tokio::test]
async fn without_nats_the_timer_catches_up_and_a_failed_read_keeps_the_set() {
    let source = Arc::new(FakeSource::default());
    source.add(event(1, "u1"));
    let mut feed = start(
        None,
        Arc::clone(&source),
        FeedConfig {
            catch_up_interval: Duration::from_millis(50),
            ..FeedConfig::default()
        },
    );
    assert_eq!(next_seen(&mut feed).await, 1);
    *source.down.lock().unwrap() = true;
    let reads = source.reads.lock().unwrap().len();
    tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
        while source.reads.lock().unwrap().len() < reads + 2 {
            tokio::time::sleep(Duration::from_millis(10)).await; // timing-guard: polls a fake's counter
        }
    })
    .await
    .unwrap();
    assert!(
        feed.set.is_revoked("u1", "t1", "s", now() - 10),
        "fail open: kept"
    );
    source.add(event(2, "u2"));
    *source.down.lock().unwrap() = false;
    assert_eq!(next_seen(&mut feed).await, 2);
}
