//! The NATS event fabric of the multi-tenant orchestrator: every process
//! serving a tenant sees the tenant's events, whichever process published
//! them (monorepo `docs/ARCHITECTURE.md`, design note N0).
//!
//! Core NATS, not `JetStream`: Postgres stays the only durable log. One
//! connection per process ([`NatsLink`]), shared by every tenant bus, with
//! one subscription per tenant on [`wire::subject`]. Each tenant's bus is a
//! [`SequencedFabric`]: this process's envelopes go on the local ring first
//! and then, numbered, to NATS; the other processes' envelopes join them in
//! seq order, with gaps read from the log on the primary.
//!
//! Every bus has its own origin (the process's plus a bus number). The
//! connection is `no_echo`, so two buses of one tenant in this process (a
//! replica that claimed its tenant keeps serving beside the new owner)
//! hand each other their envelopes in process, numbered as on the wire.
//!
//! Behind the `nats` feature, which only `intentd-server` turns on:
//! the desktop daemon never links the client.
mod wire;

use std::collections::HashMap;
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use futures_util::StreamExt as _;
use intent_core::{Error, Result};
use tokio::sync::{mpsc, watch};

use super::sequenced::{EventLog, SequencedFabric, WeakSequencedFabric};
use super::sequencer::{Outbound, RemoteBody};
use super::{BroadcastEvent, BROADCAST_CAPACITY};

/// Envelopes waiting for the NATS publisher, per tenant. Past it an
/// envelope is dropped (its `oseq` spent, so receivers see the gap).
const OUTBOUND_CAPACITY: usize = 8192;

/// How long [`NatsLink::connect`] waits for the first connection before it
/// starts degraded (serving, and polling the log) and keeps retrying.
const FIRST_CONNECT_WAIT: Duration = Duration::from_secs(2);

/// How long [`start`] waits for the server to confirm a tenant's
/// subscription before the bus starts without the confirmation, and how
/// long a reconnect waits for it to confirm the resubscribes.
const SUBSCRIBE_CONFIRM_WAIT: Duration = Duration::from_secs(2);

/// Bytes kept free under the server's `max_payload` for the header.
const HEADER_ROOM: usize = 512;

/// The server's payload limit when it has not said (the NATS default).
const DEFAULT_MAX_PAYLOAD: usize = 1024 * 1024;

/// Minimum interval between publish-failure WARNs per tenant.
const PUBLISH_WARN_INTERVAL: Duration = Duration::from_secs(10);

/// Where and how a process connects to NATS. Built once at start from the
/// orchestrator's environment ([`Self::parse`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NatsConfig {
    servers: Vec<String>,
    creds: Option<PathBuf>,
    require_tls: bool,
}

impl NatsConfig {
    /// Parse a comma-separated server list (`nats://host:port`,
    /// `tls://host:port`, or `host:port`) and an optional `.creds` file
    /// path. `None` when `url` is blank: the process keeps the in-process
    /// fabric.
    ///
    /// # Errors
    /// When a server is not a valid URL, uses another scheme, or is not on
    /// loopback without `tls://` (event payloads carry user data), or when
    /// `creds` is set but blank.
    pub fn parse(url: &str, creds: Option<&str>) -> std::result::Result<Option<Self>, String> {
        let url = url.trim();
        if url.is_empty() {
            return Ok(None);
        }
        let mut servers = Vec::new();
        let mut require_tls = false;
        for raw in url.split(',').map(str::trim) {
            if raw.is_empty() {
                return Err(format!("{url:?}: an empty server in the list"));
            }
            let full = if raw.contains("://") {
                raw.to_owned()
            } else {
                format!("nats://{raw}")
            };
            let parsed =
                url::Url::parse(&full).map_err(|e| format!("{raw:?} is not a server URL: {e}"))?;
            let host = parsed
                .host_str()
                .ok_or_else(|| format!("{raw:?} has no host"))?;
            match parsed.scheme() {
                "tls" => require_tls = true,
                "nats" if is_loopback(host) => {}
                "nats" => {
                    return Err(format!(
                        "{raw:?}: a server that is not on loopback needs tls://"
                    ))
                }
                other => return Err(format!("{raw:?}: scheme {other:?} is not nats or tls")),
            }
            servers.push(full);
        }
        let creds = match creds.map(str::trim) {
            None => None,
            Some("") => return Err("the credentials path is blank".into()),
            Some(path) => Some(PathBuf::from(path)),
        };
        Ok(Some(Self {
            servers,
            creds,
            require_tls,
        }))
    }
}

fn is_loopback(host: &str) -> bool {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// The tenant fabrics of one connection, told about its state.
#[derive(Default)]
struct Fabrics {
    /// The registered buses; entries whose fabric is gone are pruned.
    entries: Mutex<Vec<Registered>>,
    /// The number of the next bus, for its origin.
    next: AtomicU64,
    /// The connection's state as the buses see it. Held while the buses are
    /// told of a change, so a late confirmation cannot overtake a
    /// disconnect, and while a new bus takes its first state.
    link: Mutex<LinkState>,
    /// The connection, once [`NatsLink::connect`] has it.
    client: OnceLock<async_nats::Client>,
}

#[derive(Default)]
struct LinkState {
    /// Bumped on every connect and disconnect, so a reconnect's
    /// confirmation that comes after the next change is ignored.
    epoch: u64,
    /// Connected, and the server has every subscription sent before the
    /// connection's confirmation: the buses are told they are connected.
    confirmed: bool,
}

#[derive(Clone)]
struct Registered {
    tenant: Arc<str>,
    origin: Arc<str>,
    fabric: WeakSequencedFabric,
    /// Waiting for its own confirmation: it subscribed after the
    /// reconnect's request, so that answer does not cover it.
    pending: Arc<AtomicBool>,
}

impl Fabrics {
    fn add(&self, registered: Registered) {
        let mut fabrics = self.entries.lock().expect("nats fabrics");
        fabrics.retain(|entry| entry.fabric.upgrade().is_some());
        fabrics.push(registered);
    }

    fn live(&self) -> Vec<(Registered, SequencedFabric)> {
        let mut fabrics = self.entries.lock().expect("nats fabrics");
        fabrics.retain(|entry| entry.fabric.upgrade().is_some());
        fabrics
            .iter()
            .filter_map(|entry| Some((entry.clone(), entry.fabric.upgrade()?)))
            .collect()
    }

    /// Tell every bus of a disconnect. The next reconnect's request
    /// follows every subscription, so no bus waits for its own any more.
    fn set_disconnected(&self) {
        for (entry, fabric) in self.live() {
            entry.pending.store(false, Ordering::SeqCst);
            fabric.set_connected(false);
        }
    }

    /// Tell the buses the connection's confirmation covers that NATS is
    /// back: all but those waiting for their own.
    fn set_confirmed(&self) {
        for (entry, fabric) in self.live() {
            if !entry.pending.load(Ordering::SeqCst) {
                fabric.set_connected(true);
            }
        }
    }

    fn set_lagged(&self) {
        for (_, fabric) in self.live() {
            fabric.set_lagged();
        }
    }

    /// The other live buses of `tenant` in this process.
    fn siblings(&self, tenant: &str, origin: &str) -> Vec<SequencedFabric> {
        self.live()
            .into_iter()
            .filter(|(entry, _)| *entry.tenant == *tenant && *entry.origin != *origin)
            .map(|(_, fabric)| fabric)
            .collect()
    }
}

/// One process's NATS connection, shared by its tenant buses
/// ([`crate::events::EventBus::with_nats`]). Cheap to clone.
#[derive(Clone)]
pub struct NatsLink {
    client: async_nats::Client,
    origin: Arc<str>,
    connected: watch::Receiver<bool>,
    fabrics: Arc<Fabrics>,
}

impl NatsLink {
    /// Connect as process `instance`. The origin of this process is
    /// `instance` plus a random boot nonce, so two processes never share
    /// one; each bus adds its number to it. Waits briefly for the first connection; when NATS
    /// is unreachable it logs a WARN and returns anyway, and the client
    /// keeps retrying in the background (degraded: local events as usual,
    /// other processes' durable events from the log).
    ///
    /// # Errors
    /// When the credentials file cannot be read.
    pub async fn connect(config: &NatsConfig, instance: &str) -> Result<Self> {
        let origin: Arc<str> = format!("{instance}.{}", uuid::Uuid::new_v4().simple()).into();
        let fabrics = Arc::new(Fabrics::default());
        let (state_tx, connected) = watch::channel(false);
        let state_tx = Arc::new(state_tx);
        let mut options = match &config.creds {
            Some(path) => async_nats::ConnectOptions::with_credentials_file(path)
                .await
                .map_err(|e| {
                    Error::Internal(format!("NATS credentials {}: {e}", path.display()))
                })?,
            None => async_nats::ConnectOptions::new(),
        };
        // Weak: the link state holds the client, and the client's tasks
        // hold this callback, so a strong one would keep a dropped link's
        // connection alive.
        let events = Arc::downgrade(&fabrics);
        let state = Arc::clone(&state_tx);
        options = options
            .name(format!("intentd-server {origin}"))
            .no_echo()
            .retry_on_initial_connect()
            .require_tls(config.require_tls)
            .event_callback(move |event| {
                let events = Weak::clone(&events);
                let state = Arc::clone(&state);
                async move {
                    if let Some(events) = events.upgrade() {
                        on_event(&event, &events, &state);
                    }
                }
            });
        let servers: Vec<async_nats::ServerAddr> = config
            .servers
            .iter()
            .map(|server| {
                server
                    .parse()
                    .map_err(|e| Error::Internal(format!("NATS server {server:?}: {e}")))
            })
            .collect::<Result<_>>()?;
        let client = options
            .connect(servers)
            .await
            .map_err(|e| Error::Internal(format!("NATS connect: {e}")))?;
        let _ = fabrics.client.set(client.clone());
        let mut first = connected.clone();
        if tokio::time::timeout(FIRST_CONNECT_WAIT, first.wait_for(|up| *up))
            .await
            .is_err()
        {
            tracing::warn!(
                servers = ?config.servers,
                "NATS is not reachable yet: serving degraded (other processes' events from the log) and retrying"
            );
        }
        Ok(Self {
            client,
            origin,
            connected,
            fabrics,
        })
    }

    /// The underlying client, for another subscriber on the same
    /// connection (the server's cloud revocation feed).
    #[must_use]
    pub fn client(&self) -> async_nats::Client {
        self.client.clone()
    }

    /// This process's origin id.
    #[must_use]
    pub fn origin(&self) -> &str {
        &self.origin
    }

    fn is_connected(&self) -> bool {
        *self.connected.borrow()
    }

    /// Wake-ups for every message on `subject` (the payload is ignored): a
    /// channel of one, so a burst wakes the reader once. The subscription
    /// lasts while the receiver does and survives reconnects.
    ///
    /// # Errors
    /// When the subscription cannot be sent.
    pub async fn nudges(&self, subject: &str) -> Result<mpsc::Receiver<()>> {
        let mut subscriber = self
            .client
            .subscribe(subject.to_owned())
            .await
            .map_err(|e| Error::Internal(format!("NATS subscribe {subject}: {e}")))?;
        let (tx, rx) = mpsc::channel(1);
        intent_core::spawn_daemon(async move {
            while subscriber.next().await.is_some() {
                if tx.is_closed() {
                    break;
                }
                let _ = tx.try_send(());
            }
        });
        Ok(rx)
    }

    /// The link's connection state, updated on every connect and disconnect
    /// (for `server_process.nats_healthy` and `GET /ready`).
    #[must_use]
    pub fn connection_state(&self) -> watch::Receiver<bool> {
        self.connected.clone()
    }
}

fn on_event(event: &async_nats::Event, fabrics: &Arc<Fabrics>, state: &watch::Sender<bool>) {
    match event {
        async_nats::Event::Connected => {
            tracing::info!("NATS connected");
            let mut link = fabrics.link.lock().expect("nats link state");
            link.epoch += 1;
            state.send_replace(true);
            // No client yet: the first connection, before any bus.
            let Some(client) = fabrics.client.get().cloned() else {
                link.confirmed = true;
                fabrics.set_confirmed();
                return;
            };
            let epoch = link.epoch;
            intent_core::spawn_daemon(confirm(
                client,
                Arc::downgrade(fabrics),
                epoch,
                Confirm::Link,
            ));
        }
        async_nats::Event::Disconnected => {
            tracing::warn!("NATS disconnected: polling the event log until it is back");
            let mut link = fabrics.link.lock().expect("nats link state");
            link.epoch += 1;
            link.confirmed = false;
            state.send_replace(false);
            fabrics.set_disconnected();
        }
        // The server dropped messages for this process: the oseq gaps show
        // most, the event chain and fast polls recover the durable ones
        // (also a last one no later envelope names).
        async_nats::Event::SlowConsumer(sid) => {
            tracing::warn!(
                sid,
                "NATS slow consumer: messages dropped; reading the event log"
            );
            fabrics.set_lagged();
        }
        other => tracing::info!(event = %other, "NATS event"),
    }
}

/// What a confirmation tells once the server answers.
enum Confirm {
    /// Every bus, after a reconnect: the client resent their subscriptions
    /// before the request.
    Link,
    /// One bus that subscribed after the reconnect's request.
    Bus {
        fabric: WeakSequencedFabric,
        pending: Arc<AtomicBool>,
    },
}

/// Tell the buses NATS is back once the server has their subscriptions.
/// After a reconnect the client resends the subscriptions itself, and the
/// server can route another process's envelope before it reads them: that
/// envelope is missed. A bus's lost marker and new `oseq` baselines must
/// come after it, or the next envelope would not show the gap. Until then
/// the bus keeps polling the log, and an envelope that arrives is placed
/// as usual (before the marker).
///
/// Only the server's answer tells the buses: a slow subscribe can still be
/// on its way when [`SUBSCRIBE_CONFIRM_WAIT`] runs out. Past it this logs a
/// WARN and keeps waiting for the same answer (a new request would queue
/// behind the first); after a failed request it sends another. With no
/// answer at all (another client takes the request) the buses stay
/// degraded on the log polls. It stops at the next disconnect or
/// reconnect, once the link is dropped, or once the bus is.
async fn confirm(client: async_nats::Client, fabrics: Weak<Fabrics>, epoch: u64, target: Confirm) {
    let current = |fabrics: &Weak<Fabrics>| {
        let alive = match &target {
            Confirm::Link => true,
            Confirm::Bus { fabric, pending } => {
                pending.load(Ordering::SeqCst) && fabric.upgrade().is_some()
            }
        };
        alive
            && fabrics
                .upgrade()
                .is_some_and(|fabrics| fabrics.link.lock().expect("nats link state").epoch == epoch)
    };
    let mut warned = false;
    loop {
        let probe = server_round_trip(&client);
        tokio::pin!(probe);
        let answer = loop {
            match tokio::time::timeout(SUBSCRIBE_CONFIRM_WAIT, &mut probe).await {
                Ok(answer) => break answer,
                Err(_) if !current(&fabrics) => return,
                Err(_) => {
                    if !std::mem::replace(&mut warned, true) {
                        tracing::warn!(
                            "NATS has not confirmed the subscriptions yet (is another client subscribed to all of intentd.ev.v1.>?); polling the event log until it does"
                        );
                    }
                }
            }
        };
        match answer {
            Ok(()) => break,
            Err(error) => {
                if !std::mem::replace(&mut warned, true) {
                    tracing::warn!(%error, "NATS did not confirm the subscriptions; asking again");
                }
                tokio::time::sleep(SUBSCRIBE_CONFIRM_WAIT).await;
                if !current(&fabrics) {
                    return;
                }
            }
        }
    }
    let Some(fabrics) = fabrics.upgrade() else {
        return;
    };
    // A disconnect or another reconnect since: that one decides.
    let mut link = fabrics.link.lock().expect("nats link state");
    if link.epoch != epoch {
        return;
    }
    if warned {
        tracing::info!("NATS confirmed the subscriptions");
    }
    match target {
        Confirm::Link => {
            link.confirmed = true;
            fabrics.set_confirmed();
        }
        Confirm::Bus { fabric, pending } => {
            if pending.swap(false, Ordering::SeqCst) {
                if let Some(fabric) = fabric.upgrade() {
                    fabric.set_connected(true);
                }
            }
        }
    }
}

/// A tenant's fabric over `link`: subscribe first (buffering), then start
/// the sequencer at the log's head.
pub(crate) async fn start(
    log: Arc<dyn EventLog>,
    link: &NatsLink,
    tenant: &str,
) -> Result<SequencedFabric> {
    let subject = wire::subject(tenant);
    let subscriber = link
        .client
        .subscribe(subject.clone())
        .await
        .map_err(|e| Error::Internal(format!("NATS subscribe {subject}: {e}")))?;
    // The server must have the subscription before the cursor is read, so
    // an envelope of an event after the cursor reaches this bus. Without
    // the server's answer the bus starts anyway: it can miss the envelopes
    // sent until the server has the subscription (the tail checks place
    // their durable events). While NATS is down the reconnect resubscribes,
    // and the log polls cover the gap.
    // The connection's epoch and whether it was confirmed, when this bus
    // asks for its own confirmation.
    let probe = {
        let state = link.fabrics.link.lock().expect("nats link state");
        link.is_connected()
            .then_some((state.epoch, state.confirmed))
    };
    let mut answered = false;
    if probe.is_some() {
        let confirmed = server_round_trip(&link.client);
        match tokio::time::timeout(SUBSCRIBE_CONFIRM_WAIT, confirmed).await {
            Ok(Ok(())) => answered = true,
            Ok(Err(error)) => {
                tracing::warn!(%error, subject, "NATS did not confirm the subscription");
            }
            Err(_) => tracing::warn!(
                subject,
                "NATS did not confirm the subscription in time (is another client subscribed to all of intentd.ev.v1.>?)"
            ),
        }
    }
    let (tx, rx) = mpsc::channel(OUTBOUND_CAPACITY);
    let tenant: Arc<str> = tenant.into();
    let bus = link.fabrics.next.fetch_add(1, Ordering::Relaxed);
    let origin: Arc<str> = format!("{}/{bus}", link.origin).into();
    // Connected once the server has this bus's subscription: an answer to
    // a request sent after the subscribe covers it. Taken under the state
    // lock, so no change is lost.
    // - Its own request was answered on the same connection: connected.
    // - It asked while the connection was confirmed and got no answer: it
    //   starts anyway, as above.
    // - It asked during an unconfirmed reconnect and got no answer: the
    //   reconnect's request went before its subscribe, so it waits for its
    //   own confirmation (degraded on the log polls until then).
    // - It did not ask (NATS was down), or the connection changed since:
    //   that reconnect's request follows the subscribe, so the
    //   connection's confirmation covers it.
    let pending = Arc::new(AtomicBool::new(false));
    let fabric = {
        let state = link.fabrics.link.lock().expect("nats link state");
        let connected = match probe {
            Some((epoch, was_confirmed)) if epoch == state.epoch => {
                if !answered && !was_confirmed {
                    pending.store(true, Ordering::SeqCst);
                }
                answered || was_confirmed
            }
            _ => state.confirmed,
        };
        let fabric = SequencedFabric::new(BROADCAST_CAPACITY, tx, connected);
        link.fabrics.add(Registered {
            tenant: Arc::clone(&tenant),
            origin: Arc::clone(&origin),
            fabric: fabric.downgrade(),
            pending: Arc::clone(&pending),
        });
        if pending.load(Ordering::SeqCst) {
            intent_core::spawn_daemon(confirm(
                link.client.clone(),
                Arc::downgrade(&link.fabrics),
                state.epoch,
                Confirm::Bus {
                    fabric: fabric.downgrade(),
                    pending: Arc::clone(&pending),
                },
            ));
        }
        fabric
    };
    intent_core::spawn_daemon(receive(
        subscriber,
        fabric.downgrade(),
        fabric.closed(),
        format!("{}/", link.origin),
        Arc::clone(&tenant),
    ));
    intent_core::spawn_daemon(publish(
        rx,
        Sender {
            client: link.client.clone(),
            connected: link.connected.clone(),
            fabrics: Arc::clone(&link.fabrics),
            subject,
            origin,
            tenant: Arc::clone(&tenant),
        },
    ));
    fabric.start(log, tenant).await?;
    Ok(fabric)
}

/// Resolves once the server has handled every command this connection sent
/// before the call, such as a subscribe. `Client::flush` only writes the
/// socket, the client has no ping, and `no_echo` keeps this connection's own
/// messages away. So this requests a reply on a subject nobody serves, and
/// the server itself answers ("no responders"): it handles one connection's
/// commands in order. A client subscribed to all of `intentd.ev.v1.>` takes
/// the request and no answer comes: the caller bounds the wait.
async fn server_round_trip(client: &async_nats::Client) -> std::result::Result<(), String> {
    let (request, reply) = wire::probe_subjects();
    let mut answer = client
        .subscribe(reply.clone())
        .await
        .map_err(|e| e.to_string())?;
    client
        .publish_with_reply(request, reply, "".into())
        .await
        .map_err(|e| e.to_string())?;
    match answer.next().await {
        Some(_) => Ok(()),
        None => Err("the connection closed".into()),
    }
}

/// Receive the tenant's envelopes from the other processes until the
/// fabric is dropped (which unsubscribes). Envelopes of this process
/// (origins starting with `own`) come from its buses in process.
async fn receive(
    mut subscriber: async_nats::Subscriber,
    fabric: WeakSequencedFabric,
    closed: impl std::future::Future<Output = ()>,
    own: String,
    tenant: Arc<str>,
) {
    tokio::pin!(closed);
    let mut origins: HashMap<String, Arc<str>> = HashMap::new();
    loop {
        let message = tokio::select! {
            message = subscriber.next() => message,
            () = &mut closed => break,
        };
        let Some(message) = message else { break };
        let header = message
            .headers
            .as_ref()
            .and_then(|headers| headers.get(wire::ORIGIN_HEADER))
            .map(async_nats::HeaderValue::as_str);
        if header.is_some_and(|origin| origin.starts_with(&own)) {
            continue;
        }
        let Some((head, body)) = wire::decode(&message.payload) else {
            tracing::warn!(
                origin = header.unwrap_or("?"),
                "undecodable NATS event envelope dropped; its origin's next envelope shows the gap"
            );
            continue;
        };
        if *head.tenant != *tenant {
            tracing::error!(
                subject = %message.subject,
                expected = %tenant,
                got = %head.tenant,
                "NATS event envelope for another tenant dropped"
            );
            continue;
        }
        if head.origin.starts_with(&own) {
            continue;
        }
        let Some(fabric) = fabric.upgrade() else {
            break;
        };
        if origins.len() >= 1024 && !origins.contains_key(&head.origin) {
            origins.clear();
        }
        let origin = Arc::clone(
            origins
                .entry(head.origin.clone())
                .or_insert_with(|| head.origin.as_str().into()),
        );
        fabric.receive(&origin, head.oseq, body);
    }
    let _ = subscriber.unsubscribe().await;
}

/// What a bus's publisher sends with.
struct Sender {
    client: async_nats::Client,
    connected: watch::Receiver<bool>,
    fabrics: Arc<Fabrics>,
    subject: String,
    /// This bus's origin.
    origin: Arc<str>,
    tenant: Arc<str>,
}

/// Send one bus's envelopes for the tenant, in `oseq` order, until the
/// fabric is dropped: to the other buses of the tenant in this process,
/// then to NATS. While NATS is disconnected an envelope is not sent there
/// (the client would send it late, after the reconnect's Lost marker);
/// receivers see the gap and read durable events from the log. An
/// envelope over the server's payload limit goes as a reference when
/// durable (receivers read the row) and is skipped when transient
/// (receivers see the gap).
async fn publish(mut rx: mpsc::Receiver<Outbound>, sender: Sender) {
    let Sender {
        client,
        connected,
        fabrics,
        subject,
        origin,
        tenant,
    } = sender;
    let mut headers = async_nats::HeaderMap::new();
    headers.insert(wire::ORIGIN_HEADER, &*origin);
    let mut warned: Option<tokio::time::Instant> = None;
    while let Some(out) = rx.recv().await {
        let BroadcastEvent::Public(event, link, _) = out.envelope.as_ref() else {
            continue;
        };
        for sibling in fabrics.siblings(&tenant, &origin) {
            sibling.receive(
                &origin,
                out.oseq,
                RemoteBody::Event(Box::new((**event).clone()), *link),
            );
        }
        if !*connected.borrow() {
            continue;
        }
        let limit = match client.server_info().max_payload {
            0 => DEFAULT_MAX_PAYLOAD,
            max => max,
        }
        .saturating_sub(HEADER_ROOM);
        let encoded =
            wire::encode(&origin, out.oseq, &tenant, event, *link, true).and_then(|bytes| {
                if bytes.len() <= limit {
                    Ok(Some(bytes))
                } else if link.is_some_and(|link| link.prev.is_some()) {
                    wire::encode(&origin, out.oseq, &tenant, event, *link, false).map(Some)
                } else {
                    Ok(None)
                }
            });
        let payload = match encoded {
            Ok(Some(payload)) => payload,
            Ok(None) => {
                tracing::debug!(
                    event_type = %event.event_type,
                    "transient event over the NATS payload limit not sent"
                );
                continue;
            }
            Err(error) => {
                tracing::warn!(%error, "event envelope did not encode; not sent");
                continue;
            }
        };
        if let Err(error) = client
            .publish_with_headers(subject.clone(), headers.clone(), payload.into())
            .await
        {
            let now = tokio::time::Instant::now();
            if warned.is_none_or(|at| now >= at + PUBLISH_WARN_INTERVAL) {
                warned = Some(now);
                tracing::warn!(%error, "NATS publish failed; envelope not sent");
            }
        }
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
