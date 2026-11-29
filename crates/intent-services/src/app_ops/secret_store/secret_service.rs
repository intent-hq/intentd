//! The Linux and Intent OS backend: the freedesktop Secret Service
//! (`org.freedesktop.secrets`) on the D-Bus session bus, default collection
//! only (PROTOCOL §5.60 "Secret storage").
//!
//! One item per `(appId, name)`, attributes
//! `{ service: SERVICE, appId, name }`, label `Intent app <appId>: <name>`.
//! The backend never shows UI:
//! - it never starts a Secret Service through D-Bus activation (that can
//!   open a password manager window): it resolves the unique name of the
//!   running provider once per call and sends every call there, and the bus
//!   never activates a unique name. No provider, or one that exits during
//!   the call, is unavailable;
//! - it never unlocks a collection and never creates one; a missing or
//!   locked default collection is unavailable;
//! - it never runs a prompt; a call that answers with a prompt is a refusal.
//!
//! Each call opens its own session-bus connection on a private
//! current-thread runtime and has one deadline ([`CALL_TIMEOUT`]) for the
//! connect and every D-Bus call; the session `Close` after it is best effort
//! with its own short limit ([`CLOSE_TIMEOUT`]) and never changes the result
//! of the call. After a timeout, calls fail at once for
//! [`BACKOFF`], so a wedged store cannot stall every secret read. A daemon
//! without a session bus fails at the connect, at once.
//!
//! The session uses the `plain` algorithm: the session bus is the user's
//! own local socket, the same trust boundary as the store itself.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use zbus::zvariant::{DynamicType, ObjectPath, OwnedObjectPath, OwnedValue, Type, Value};
use zeroize::Zeroizing;

use super::{AppSecretStore, Unavailable, SERVICE};

const BUS_NAME: &str = "org.freedesktop.secrets";
const SERVICE_PATH: &str = "/org/freedesktop/secrets";
const SERVICE_IFACE: &str = "org.freedesktop.Secret.Service";
const COLLECTION_IFACE: &str = "org.freedesktop.Secret.Collection";
const ITEM_IFACE: &str = "org.freedesktop.Secret.Item";
const SESSION_IFACE: &str = "org.freedesktop.Secret.Session";
const PROPERTIES_IFACE: &str = "org.freedesktop.DBus.Properties";

/// The deadline of one store call: connect, session and every D-Bus call.
pub(crate) const CALL_TIMEOUT: Duration = Duration::from_secs(3);
/// The limit of the best-effort session `Close` after the call.
pub(crate) const CLOSE_TIMEOUT: Duration = Duration::from_millis(500);
/// After a timed-out call, later calls are unavailable at once for this long.
pub(crate) const BACKOFF: Duration = Duration::from_secs(30);

/// A Secret Service `Secret` struct: `(session, parameters, value, content type)`.
type Secret = (OwnedObjectPath, Vec<u8>, Vec<u8>, String);

pub(crate) struct SecretService {
    /// A D-Bus address; `None` is the session bus of the daemon user.
    address: Option<String>,
    /// Calls fail at once until this instant (set after a timeout).
    backoff_until: Mutex<Option<Instant>>,
}

impl SecretService {
    /// The daemon user's session bus.
    pub(crate) fn session() -> Self {
        Self {
            address: None,
            backoff_until: Mutex::new(None),
        }
    }

    /// A store on the bus at `address` (tests).
    #[cfg(test)]
    pub(crate) fn at(address: &str) -> Self {
        Self {
            address: Some(address.to_owned()),
            backoff_until: Mutex::new(None),
        }
    }

    /// Run `body` against an open, unlocked default collection, inside the
    /// call deadline.
    fn run<T, F, Fut>(&self, op: &str, body: F) -> Result<T, Unavailable>
    where
        F: FnOnce(Store) -> Fut,
        Fut: Future<Output = Result<T, Unavailable>>,
    {
        let fail = |why: String| Unavailable(format!("secret service {op}: {why}"));
        {
            let backoff = self
                .backoff_until
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if backoff.is_some_and(|t| Instant::now() < t) {
                return Err(fail("recently timed out".into()));
            }
        }
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| fail(format!("no runtime: {e}")))?;
        let address = self.address.clone();
        let outcome = rt.block_on(async move {
            let deadline = tokio::time::Instant::now() + CALL_TIMEOUT;
            let store =
                match tokio::time::timeout_at(deadline, Store::open(address.as_deref())).await {
                    Ok(Ok(store)) => store,
                    Ok(Err(e)) => return Ok(Err(e)),
                    Err(elapsed) => return Err(elapsed),
                };
            let bus = store.bus.clone();
            let session = store.session.clone();
            let result = tokio::time::timeout_at(deadline, body(store)).await?;
            // Best effort, outside the deadline: the service also closes the
            // session with the connection, and the result of a completed
            // operation (a saved item) stands either way.
            let _ = tokio::time::timeout(
                CLOSE_TIMEOUT,
                bus.call::<_, ()>(&session, SESSION_IFACE, "Close", &()),
            )
            .await;
            Ok(result)
        });
        let Ok(result) = outcome else {
            *self
                .backoff_until
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some(Instant::now() + BACKOFF);
            return Err(fail(format!("timed out after {CALL_TIMEOUT:?}")));
        };
        result.map_err(|e| fail(e.0))
    }
}

/// A connection and the unique bus name of the running provider.
#[derive(Clone)]
struct Bus {
    conn: zbus::Connection,
    /// Never the well-known name: the bus never activates a unique name.
    provider: String,
}

/// An open session and the unlocked default collection.
struct Store {
    bus: Bus,
    session: OwnedObjectPath,
    collection: OwnedObjectPath,
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "used as a `map_err` callback"
)]
fn dbus_err(e: zbus::Error) -> Unavailable {
    Unavailable(e.to_string())
}

impl Bus {
    /// Call `iface.method(body)` on the provider's object at `path`.
    async fn call<B, R>(
        &self,
        path: &str,
        iface: &str,
        method: &str,
        body: &B,
    ) -> Result<R, Unavailable>
    where
        B: serde::Serialize + DynamicType,
        R: Type + serde::de::DeserializeOwned,
    {
        let reply = self
            .conn
            .call_method(
                Some(self.provider.as_str()),
                path,
                Some(iface),
                method,
                body,
            )
            .await
            .map_err(dbus_err)?;
        reply.body().deserialize::<R>().map_err(dbus_err)
    }

    async fn property<R>(&self, path: &str, iface: &str, name: &str) -> Result<R, Unavailable>
    where
        R: TryFrom<OwnedValue>,
        R::Error: std::fmt::Display,
    {
        let v: OwnedValue = self
            .call(path, PROPERTIES_IFACE, "Get", &(iface, name))
            .await?;
        R::try_from(v).map_err(|e| Unavailable(format!("property {name}: {e}")))
    }
}

fn is_root(path: &ObjectPath<'_>) -> bool {
    path.as_str() == "/"
}

fn attributes<'a>(app_id: &'a str, name: &'a str) -> HashMap<&'a str, &'a str> {
    HashMap::from([("service", SERVICE), ("appId", app_id), ("name", name)])
}

impl Store {
    async fn open(address: Option<&str>) -> Result<Self, Unavailable> {
        let builder = match address {
            Some(a) => zbus::connection::Builder::address(a),
            None => zbus::connection::Builder::session(),
        }
        .map_err(dbus_err)?;
        let conn = builder
            .method_timeout(CALL_TIMEOUT)
            .build()
            .await
            .map_err(dbus_err)?;
        // Never start a Secret Service by activation (it can show UI): ask
        // the bus for the owner of the name (the bus itself never activates
        // on this) and talk only to that unique name.
        let provider: String = match conn
            .call_method(
                Some("org.freedesktop.DBus"),
                "/org/freedesktop/DBus",
                Some("org.freedesktop.DBus"),
                "GetNameOwner",
                &(BUS_NAME,),
            )
            .await
        {
            Ok(reply) => reply.body().deserialize().map_err(dbus_err)?,
            Err(zbus::Error::MethodError(name, _, _))
                if name.as_str() == "org.freedesktop.DBus.Error.NameHasNoOwner" =>
            {
                return Err(Unavailable("no Secret Service is running".into()));
            }
            Err(e) => return Err(dbus_err(e)),
        };
        let bus = Bus { conn, provider };
        let (_, session): (OwnedValue, OwnedObjectPath) = bus
            .call(
                SERVICE_PATH,
                SERVICE_IFACE,
                "OpenSession",
                &("plain", Value::from("")),
            )
            .await?;
        let collection: OwnedObjectPath = bus
            .call(SERVICE_PATH, SERVICE_IFACE, "ReadAlias", &("default",))
            .await?;
        if is_root(&collection) {
            return Err(Unavailable("no default collection".into()));
        }
        let locked: bool = bus
            .property(&collection, COLLECTION_IFACE, "Locked")
            .await?;
        if locked {
            return Err(Unavailable("the default collection is locked".into()));
        }
        Ok(Self {
            bus,
            session,
            collection,
        })
    }

    async fn search(
        &self,
        attrs: &HashMap<&str, &str>,
    ) -> Result<Vec<OwnedObjectPath>, Unavailable> {
        let mut items: Vec<OwnedObjectPath> = self
            .bus
            .call(&self.collection, COLLECTION_IFACE, "SearchItems", &(attrs,))
            .await?;
        items.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        Ok(items)
    }
}

impl AppSecretStore for SecretService {
    fn put(&self, app_id: &str, name: &str, value: &str) -> Result<(), Unavailable> {
        self.run("put", |s| async move {
            let label = format!("Intent app {app_id}: {name}");
            let props: HashMap<&str, Value<'_>> = HashMap::from([
                ("org.freedesktop.Secret.Item.Label", Value::from(label)),
                (
                    "org.freedesktop.Secret.Item.Attributes",
                    Value::from(attributes(app_id, name)),
                ),
            ]);
            let secret = (
                s.session.as_ref(),
                &[] as &[u8],
                value.as_bytes(),
                "text/plain; charset=utf8",
            );
            let (_, prompt): (OwnedObjectPath, OwnedObjectPath) = s
                .bus
                .call(
                    &s.collection,
                    COLLECTION_IFACE,
                    "CreateItem",
                    &(props, secret, true),
                )
                .await?;
            if is_root(&prompt) {
                Ok(())
            } else {
                Err(Unavailable("the store asked for a prompt".into()))
            }
        })
    }

    fn get(&self, app_id: &str, name: &str) -> Result<Option<Zeroizing<String>>, Unavailable> {
        self.run("get", |s| async move {
            let Some(item) = s
                .search(&attributes(app_id, name))
                .await?
                .into_iter()
                .next()
            else {
                return Ok(None);
            };
            let (_, _, value, _): Secret = s
                .bus
                .call(&item, ITEM_IFACE, "GetSecret", &(s.session.as_ref(),))
                .await?;
            let value = Zeroizing::new(value);
            std::str::from_utf8(&value)
                .map(|v| Some(Zeroizing::new(v.to_owned())))
                .map_err(|_| Unavailable("the item is not UTF-8".into()))
        })
    }

    fn delete(&self, app_id: &str, name: &str) -> Result<(), Unavailable> {
        self.run("delete", |s| async move {
            for item in s.search(&attributes(app_id, name)).await? {
                let prompt: OwnedObjectPath = s.bus.call(&item, ITEM_IFACE, "Delete", &()).await?;
                if !is_root(&prompt) {
                    return Err(Unavailable("the store asked for a prompt".into()));
                }
            }
            Ok(())
        })
    }

    fn list(&self) -> Result<Vec<(String, String)>, Unavailable> {
        self.run("list", |s| async move {
            let mut found = Vec::new();
            for item in s.search(&HashMap::from([("service", SERVICE)])).await? {
                let attrs: HashMap<String, String> =
                    s.bus.property(&item, ITEM_IFACE, "Attributes").await?;
                if attrs.get("service").map(String::as_str) != Some(SERVICE) {
                    continue;
                }
                if let (Some(app), Some(name)) = (attrs.get("appId"), attrs.get("name")) {
                    if !app.is_empty() && !name.is_empty() {
                        found.push((app.clone(), name.clone()));
                    }
                }
            }
            found.sort();
            found.dedup();
            Ok(found)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A bus that does not exist is unavailable at once, not after the
    /// deadline (a headless daemon without a session bus).
    #[test]
    fn no_bus_is_unavailable_fast() {
        let dir = tempfile::tempdir().unwrap();
        let address = format!("unix:path={}", dir.path().join("no-bus").display());
        let s = SecretService::at(&address);
        let start = Instant::now();
        assert!(s.put("app", "T", "v").is_err());
        assert!(s.get("app", "T").is_err());
        assert!(s.delete("app", "T").is_err());
        assert!(s.list().is_err());
        assert!(start.elapsed() < CALL_TIMEOUT, "{:?}", start.elapsed());
    }

    /// A bus that accepts the connection and then never answers ends at the
    /// deadline, and later calls fail at once (backoff).
    #[test]
    fn silent_bus_times_out_then_backs_off() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("silent-bus");
        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let s = SecretService::at(&format!("unix:path={}", path.display()));
        let start = Instant::now();
        let err = s.get("app", "T").unwrap_err();
        let took = start.elapsed();
        assert!(err.0.contains("timed out"), "{}", err.0);
        assert!(took >= CALL_TIMEOUT && took < CALL_TIMEOUT * 2, "{took:?}");
        let again = Instant::now();
        let err = s.put("app", "T", "v").unwrap_err();
        assert!(err.0.contains("recently timed out"), "{}", err.0);
        assert!(again.elapsed() < Duration::from_millis(500));
        drop(listener);
    }

    /// A real session bus with no Secret Service, or one whose default
    /// collection is locked or missing, is unavailable at once and nothing
    /// unlocks it. Manual only, like the round trip below.
    #[test]
    #[ignore = "needs a session bus without an unlocked Secret Service; run by hand"]
    fn real_secret_service_unavailable() {
        let k = SecretService::session();
        let start = Instant::now();
        let err = k.put("intentd-test-locked", "T", "v").unwrap_err();
        eprintln!("put: {}", err.0);
        assert!(k.get("intentd-test-locked", "T").is_err());
        assert!(k.delete("intentd-test-locked", "T").is_err());
        assert!(k.list().is_err());
        assert!(start.elapsed() < CALL_TIMEOUT, "{:?}", start.elapsed());
    }

    /// Round-trips a real Secret Service. Manual only: run on Linux in a
    /// D-Bus session with an unlocked default collection (for example
    /// gnome-keyring), with
    /// `cargo test -p intent-services --lib real_secret_service -- --ignored`.
    #[test]
    #[ignore = "touches the real Secret Service of the session bus; run by hand"]
    fn real_secret_service_round_trip() {
        let k = SecretService::session();
        let app = format!("intentd-test-{}", uuid::Uuid::new_v4().simple());
        assert_eq!(k.get(&app, "T").unwrap(), None);
        k.put(&app, "T", "v1").unwrap();
        k.put(&app, "T", "v2").unwrap();
        k.put(&app, "U", "other").unwrap();
        assert_eq!(
            k.get(&app, "T").unwrap().as_deref().map(String::as_str),
            Some("v2")
        );
        let listed = k.list().unwrap();
        assert!(
            listed.contains(&(app.clone(), "T".to_owned())),
            "{listed:?}"
        );
        assert!(
            listed.contains(&(app.clone(), "U".to_owned())),
            "{listed:?}"
        );
        assert_eq!(
            listed.iter().filter(|(a, n)| *a == app && n == "T").count(),
            1,
            "replace keeps one item"
        );
        k.delete(&app, "T").unwrap();
        k.delete(&app, "T").unwrap();
        assert_eq!(k.get(&app, "T").unwrap(), None);
        assert_eq!(
            k.get(&app, "U").unwrap().as_deref().map(String::as_str),
            Some("other")
        );
        // The daemon calls the store from a blocking thread of its runtime.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let app2 = app.clone();
        let got = rt
            .block_on(tokio::task::spawn_blocking(move || {
                let k = SecretService::session();
                let v = k.get(&app2, "U");
                k.delete(&app2, "U").unwrap();
                v
            }))
            .unwrap()
            .unwrap();
        assert_eq!(got.as_deref().map(String::as_str), Some("other"));
        assert!(!k.list().unwrap().iter().any(|(a, _)| *a == app));
    }
}
