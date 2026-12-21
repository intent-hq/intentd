//! Cloud tenant hosts: token check at the upgrade, the public wildcard
//! certificate, and revocation (A0 §5).
//!
//! A host under the cloud domain (`<tenant>.<cloud domain>`) is a
//! cloud tenant. Its upgrades must carry a tenant access token
//! (`intent-cloud-auth`) as `Authorization: Bearer <jwt>` or as the
//! WebSocket subprotocol `intent.bearer.<jwt>` beside `intent.v1`. The
//! router checks, in order: the tenant from the host → the token's
//! signature and `kid` → `aud == tenant:<host tenant>` → `exp` / `nbf` →
//! the revocation set → that the tenant exists. Any token failure is a
//! bare `401`. A `?token=` query is a `400`.
//!
//! Upstream, the router sends the token only as `Authorization: Bearer`,
//! with the bearer subprotocol removed and every client `x-intent-*`
//! header dropped; `intentd-server` verifies the token again and trusts no
//! identity header. Toward the client the `101` selects `intent.v1` and
//! never echoes the bearer.
//!
//! Each proxied cloud connection keeps its token's (`sub`, `tid`, `sid`,
//! `iat`); a revocation that covers it closes it with `1008`
//! (`access revoked`). Token expiry closes nothing.
//!
//! Hosts outside the cloud domain keep today's behavior.

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use intent_cloud_auth::{
    audience_for, Jwks, JwksCache, KeySet, RevocationEvent, SharedRevocations,
    DEFAULT_REFETCH_INTERVAL,
};
use intent_core::{Error, Result};
use intent_transport::http_head::strip_host_port;
use intent_transport::{build_server_tls_config, TlsCertificate};
use tokio::sync::broadcast;

/// The subprotocol a cloud client offers beside its bearer.
pub const CLOUD_SUBPROTOCOL: &str = "intent.v1";

/// Prefix of the subprotocol that carries the bearer.
pub const BEARER_SUBPROTOCOL_PREFIX: &str = "intent.bearer.";

/// WebSocket close reason sent with `1008` when a revocation covers a
/// connection's token.
pub const CLOSE_REASON_ACCESS_REVOKED: &str = "access revoked";

/// How often the key set is fetched again.
pub const JWKS_REFRESH_INTERVAL: Duration = Duration::from_secs(600);

/// How often the key set is fetched while the router has none.
pub const JWKS_RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// How often the wildcard certificate files are checked for a change.
pub const CERT_RELOAD_INTERVAL: Duration = Duration::from_secs(30);

/// Fetches the account API's JWKS (an internal-endpoint read in
/// production). It must bound its own time.
pub type KeySource = Arc<
    dyn Fn() -> Pin<Box<dyn Future<Output = std::result::Result<Jwks, String>> + Send>>
        + Send
        + Sync,
>;

/// Where a host falls relative to the cloud domain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloudHost {
    /// Not under the cloud domain: today's routing.
    NotCloud,
    /// A cloud tenant.
    Tenant(String),
    /// Under the cloud domain, but not one valid tenant label (`404`).
    Invalid,
    /// SNI and `Host` disagree, one of them is missing, or only one is
    /// under the cloud domain (`421`).
    Misdirected,
}

/// One host name relative to the cloud domain.
enum Label {
    /// No name given.
    Absent,
    /// Not under the cloud domain.
    Outside,
    /// Under it, but not one valid tenant label.
    Bad,
    /// A tenant.
    Tenant(String),
}

/// The identity of a checked cloud token, kept per proxied connection for
/// revocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudIdentity {
    /// The user id (`sub`).
    pub sub: String,
    /// The tenant id (`tid`).
    pub tid: String,
    /// The session id (`sid`).
    pub sid: String,
    /// Issued at (`iat`, Unix seconds).
    pub iat: i64,
    /// Token id, for logs.
    pub jti: String,
}

impl CloudIdentity {
    /// Whether `event` ends this connection.
    #[must_use]
    pub fn revoked_by(&self, event: &RevocationEvent) -> bool {
        event.covers(&self.sub, &self.tid, &self.sid, self.iat)
    }
}

/// The token a cloud upgrade presented, and how upstream sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudCredential {
    /// The JWT.
    pub token: String,
    /// Whether it came as the bearer subprotocol (then the `101` must
    /// select [`CLOUD_SUBPROTOCOL`]).
    pub via_subprotocol: bool,
    /// The client's subprotocols without the bearer, for upstream.
    pub upstream_protocols: Option<String>,
}

/// Why a cloud upgrade was refused before the token was checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialRefusal {
    /// A malformed request: a `?token=` query, two bearers, or a bearer
    /// subprotocol without `intent.v1` (`400`).
    BadRequest,
    /// No usable bearer (`401`).
    Unauthorized,
}

/// Reads the bearer of a cloud upgrade from `Authorization` or from the
/// subprotocol list (all `Sec-WebSocket-Protocol` values joined by `,`).
///
/// # Errors
/// A [`CredentialRefusal`].
pub fn extract_cloud_credential(
    target: &str,
    authorization: Option<&str>,
    subprotocols: Option<&str>,
) -> std::result::Result<CloudCredential, CredentialRefusal> {
    if has_query_token(target) {
        return Err(CredentialRefusal::BadRequest);
    }
    let mut bearer_protocol = None;
    let mut rest = Vec::new();
    for entry in subprotocols
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|e| !e.is_empty())
    {
        if let Some(token) = strip_bearer_prefix(entry) {
            if bearer_protocol.replace(token).is_some() {
                return Err(CredentialRefusal::BadRequest);
            }
        } else {
            rest.push(entry);
        }
    }
    let header = match authorization {
        None => None,
        Some(value) => {
            let (scheme, token) = value
                .trim()
                .split_once(' ')
                .ok_or(CredentialRefusal::Unauthorized)?;
            if !scheme.eq_ignore_ascii_case("bearer") {
                return Err(CredentialRefusal::Unauthorized);
            }
            Some(token.trim())
        }
    };
    let (token, via_subprotocol) = match (header, bearer_protocol) {
        (Some(_), Some(_)) => return Err(CredentialRefusal::BadRequest),
        (Some(token), None) => (token, false),
        (None, Some(token)) => {
            if !rest.contains(&CLOUD_SUBPROTOCOL) {
                return Err(CredentialRefusal::BadRequest);
            }
            (token, true)
        }
        (None, None) => return Err(CredentialRefusal::Unauthorized),
    };
    if token.is_empty() {
        return Err(CredentialRefusal::Unauthorized);
    }
    Ok(CloudCredential {
        token: token.to_owned(),
        via_subprotocol,
        upstream_protocols: upstream_protocols(&rest, via_subprotocol),
    })
}

/// The bearer in a `intent.bearer.<jwt>` entry; the prefix matches in any
/// case so no spelling of it slips through as an ordinary subprotocol.
fn strip_bearer_prefix(entry: &str) -> Option<&str> {
    let n = BEARER_SUBPROTOCOL_PREFIX.len();
    entry
        .get(..n)
        .filter(|p| p.eq_ignore_ascii_case(BEARER_SUBPROTOCOL_PREFIX))
        .and_then(|_| entry.get(n..))
}

/// What goes upstream in `Sec-WebSocket-Protocol`. A client that sent its
/// bearer as a subprotocol had to offer `intent.v1` beside it; the router
/// answers that itself, so the server is not asked to pick it (a server
/// that picks nothing would fail the upstream handshake).
fn upstream_protocols(rest: &[&str], via_subprotocol: bool) -> Option<String> {
    let kept: Vec<&str> = rest
        .iter()
        .copied()
        .filter(|p| !(via_subprotocol && *p == CLOUD_SUBPROTOCOL))
        .collect();
    (!kept.is_empty()).then(|| kept.join(", "))
}

/// Whether the query has a `token` parameter (any value, any escaping of
/// the name).
fn has_query_token(target: &str) -> bool {
    let Some((_, query)) = target.split_once('?') else {
        return false;
    };
    let query = query.split('#').next().unwrap_or(query);
    query.split('&').any(|pair| {
        let key = pair.split_once('=').map_or(pair, |(k, _)| k);
        decode_key(key).eq_ignore_ascii_case("token")
    })
}

fn decode_key(key: &str) -> String {
    let bytes = key.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok();
                if let Some(b) = hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                    out.push(b);
                    i += 3;
                    continue;
                }
                out.push(b'%');
            }
            b'+' => out.push(b' '),
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The selected subprotocol the client sees: never a bearer, and
/// [`CLOUD_SUBPROTOCOL`] when the bearer came as a subprotocol and the
/// upstream selected none.
#[must_use]
pub fn client_protocol(upstream_selected: Option<&str>, via_subprotocol: bool) -> Option<String> {
    let selected = upstream_selected
        .map(str::trim)
        .filter(|p| !p.is_empty() && strip_bearer_prefix(p).is_none());
    match selected {
        Some(p) => Some(p.to_owned()),
        None if via_subprotocol => Some(CLOUD_SUBPROTOCOL.to_owned()),
        None => None,
    }
}

/// Why a cloud token was refused. Every variant answers a bare `401`
/// except [`TokenRefusal::NoKeys`] and [`TokenRefusal::NotCaughtUp`]
/// (`503`: the router cannot judge the token yet).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenRefusal {
    /// The token failed verification.
    Invalid(intent_cloud_auth::VerifyError),
    /// A held revocation covers the token.
    Revoked,
    /// The router has not loaded the account API's keys yet.
    NoKeys,
    /// The router has not read the revocation list yet, so a revoked
    /// token would look valid.
    NotCaughtUp,
}

/// The wildcard certificate for the cloud domain, read from PEM files
/// (a cert-manager Secret) and reloaded when they change.
pub struct CloudCert {
    files: Option<(PathBuf, PathBuf)>,
    loaded: RwLock<Loaded>,
}

/// The installed config and the files' modification times it came from.
type Loaded = (Arc<rustls::ServerConfig>, Option<(SystemTime, SystemTime)>);

impl CloudCert {
    /// Loads `cert_path` and `key_path`.
    ///
    /// # Errors
    /// When a file cannot be read or does not hold a usable key pair.
    pub fn from_files(cert_path: PathBuf, key_path: PathBuf) -> Result<Self> {
        let (config, stamp) = load_files(&cert_path, &key_path)?;
        Ok(Self {
            files: Some((cert_path, key_path)),
            loaded: RwLock::new((config, Some(stamp))),
        })
    }

    /// A fixed certificate (tests).
    ///
    /// # Errors
    /// When the pair is unusable.
    pub fn from_pem(cert: &str, key: &str) -> Result<Self> {
        let config = build_server_tls_config(&TlsCertificate {
            cert: cert.to_owned(),
            key: key.to_owned(),
            fingerprint256: String::new(),
        })?;
        Ok(Self {
            files: None,
            loaded: RwLock::new((config, None)),
        })
    }

    /// The current server config.
    #[must_use]
    pub fn server_config(&self) -> Arc<rustls::ServerConfig> {
        Arc::clone(
            &self
                .loaded
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0,
        )
    }

    /// Reloads the files when either changed. A bad new pair keeps the old
    /// one (and logs). Returns whether a new one was installed.
    pub fn reload_if_changed(&self) -> bool {
        let Some((cert_path, key_path)) = &self.files else {
            return false;
        };
        let stamp = (modified(cert_path), modified(key_path));
        let current = self
            .loaded
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .1;
        let (Some(cert_at), Some(key_at)) = stamp else {
            return false;
        };
        if current == Some((cert_at, key_at)) {
            return false;
        }
        match load_files(cert_path, key_path) {
            Ok((config, stamp)) => {
                *self
                    .loaded
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = (config, Some(stamp));
                tracing::info!("cloud wildcard certificate reloaded");
                true
            }
            Err(error) => {
                tracing::warn!(%error, "cloud wildcard certificate reload failed; keeping the old one");
                false
            }
        }
    }
}

fn modified(path: &std::path::Path) -> Option<SystemTime> {
    std::fs::metadata(path).and_then(|m| m.modified()).ok()
}

fn load_files(
    cert_path: &std::path::Path,
    key_path: &std::path::Path,
) -> Result<(Arc<rustls::ServerConfig>, (SystemTime, SystemTime))> {
    let stamp = (
        modified(cert_path).unwrap_or(UNIX_EPOCH),
        modified(key_path).unwrap_or(UNIX_EPOCH),
    );
    let cert = std::fs::read_to_string(cert_path)
        .map_err(|e| Error::Internal(format!("cloud certificate {}: {e}", cert_path.display())))?;
    let key = std::fs::read_to_string(key_path).map_err(|e| {
        Error::Internal(format!("cloud certificate key {}: {e}", key_path.display()))
    })?;
    let config = build_server_tls_config(&TlsCertificate {
        cert,
        key,
        fingerprint256: String::new(),
    })?;
    Ok((config, stamp))
}

/// Everything the router needs for cloud hosts.
pub struct CloudAuth {
    domain: String,
    issuer: String,
    cert: CloudCert,
    keys: RwLock<Option<Arc<JwksCache>>>,
    key_source: KeySource,
    revocations: SharedRevocations,
    revoked_tx: broadcast::Sender<RevocationEvent>,
}

impl CloudAuth {
    /// Cloud auth for hosts under `domain`, accepting tokens issued by
    /// `issuer`, holding no keys until
    /// [`Self::refresh_keys`] succeeds.
    #[must_use]
    pub fn new(
        domain: &str,
        issuer: &str,
        cert: CloudCert,
        key_source: KeySource,
        revocations: SharedRevocations,
    ) -> Self {
        let (revoked_tx, _) = broadcast::channel(1024);
        Self {
            domain: domain.trim().trim_matches('.').to_ascii_lowercase(),
            issuer: issuer.to_owned(),
            cert,
            keys: RwLock::new(None),
            key_source,
            revocations,
            revoked_tx,
        }
    }

    /// The cloud domain.
    #[must_use]
    pub fn domain(&self) -> &str {
        &self.domain
    }

    /// The issuer tokens must carry.
    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    /// The wildcard certificate.
    #[must_use]
    pub fn cert(&self) -> &CloudCert {
        &self.cert
    }

    /// The revocation set the upgrade check reads.
    #[must_use]
    pub fn revocations(&self) -> &SharedRevocations {
        &self.revocations
    }

    /// Whether the router holds a key set.
    #[must_use]
    pub fn has_keys(&self) -> bool {
        self.keys
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some()
    }

    /// Fetches the key set and installs it. A failed or empty fetch keeps
    /// the old one. Returns whether a set was installed.
    pub async fn refresh_keys(&self) -> bool {
        let jwks = match (self.key_source)().await {
            Ok(jwks) => jwks,
            Err(error) => {
                tracing::warn!(%error, "cloud JWKS fetch failed; keeping the cached keys");
                return false;
            }
        };
        let current = self
            .keys
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(cache) = current {
            return cache.replace(&jwks).is_ok();
        }
        match KeySet::from_jwks(&jwks) {
            Ok(keys) => {
                *self
                    .keys
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::new(
                    JwksCache::new(keys, self.issuer.clone(), DEFAULT_REFETCH_INTERVAL),
                ));
                true
            }
            Err(error) => {
                tracing::warn!(%error, "cloud JWKS unusable; still without keys");
                false
            }
        }
    }

    /// Records a revocation the router learned of: adds it to the set and,
    /// when new, closes the connections it covers. Used by the feed's
    /// callback (with `already_held`) and by tests.
    pub fn revoke(&self, event: &RevocationEvent) {
        if self.revocations.insert(event.clone()) {
            self.notify_revoked(event);
        }
    }

    /// Closes the connections `event` covers (the event is already in the
    /// set). The revocation feed calls this for each new event.
    pub fn notify_revoked(&self, event: &RevocationEvent) {
        let _ = self.revoked_tx.send(event.clone());
    }

    pub(crate) fn subscribe_revoked(&self) -> broadcast::Receiver<RevocationEvent> {
        self.revoked_tx.subscribe()
    }

    /// Classifies an upgrade's SNI and `Host` against the cloud domain.
    /// `sni` may be absent only on a plain (insecure, test) listener.
    #[must_use]
    pub fn classify(&self, sni: Option<&str>, host: Option<&str>, sni_required: bool) -> CloudHost {
        let sni = sni.map_or(Label::Absent, |s| self.label(s));
        let host = host.map_or(Label::Absent, |h| self.label(h));
        let outside = |l: &Label| matches!(l, Label::Absent | Label::Outside);
        if outside(&sni) && outside(&host) {
            return CloudHost::NotCloud;
        }
        match (sni, host) {
            (Label::Tenant(s), Label::Tenant(h)) if s == h => CloudHost::Tenant(h),
            (Label::Absent, Label::Tenant(h)) if !sni_required => CloudHost::Tenant(h),
            (Label::Bad | Label::Absent, Label::Bad) => CloudHost::Invalid,
            _ => CloudHost::Misdirected,
        }
    }

    /// Whether `name` (an SNI value) is under the cloud domain, so it gets
    /// the wildcard certificate.
    #[must_use]
    pub fn is_cloud_name(&self, name: &str) -> bool {
        !matches!(self.label(name), Label::Outside)
    }

    fn label(&self, raw: &str) -> Label {
        let bare = strip_host_port(raw)
            .trim_end_matches('.')
            .to_ascii_lowercase();
        if bare == self.domain {
            return Label::Bad;
        }
        let Some(prefix) = bare.strip_suffix(&format!(".{}", self.domain)) else {
            return Label::Outside;
        };
        if !prefix.is_empty()
            && !prefix.contains('.')
            && intent_transport::http_head::is_valid_tenant_label(prefix)
        {
            Label::Tenant(prefix.to_owned())
        } else {
            Label::Bad
        }
    }

    /// Verifies `token` for `tenant` now and checks it against the
    /// revocation set.
    ///
    /// # Errors
    /// A [`TokenRefusal`].
    pub async fn authenticate(
        &self,
        token: &str,
        tenant: &str,
    ) -> std::result::Result<CloudIdentity, TokenRefusal> {
        let cache = self
            .keys
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or(TokenRefusal::NoKeys)?;
        if !self.revocations.is_caught_up() {
            return Err(TokenRefusal::NotCaughtUp);
        }
        let source = Arc::clone(&self.key_source);
        let claims = cache
            .verify(token, &audience_for(tenant), unix_now(), move || source())
            .await
            .map_err(TokenRefusal::Invalid)?;
        let identity = CloudIdentity {
            sub: claims.sub,
            tid: claims.tid,
            sid: claims.sid,
            iat: claims.iat,
            jti: claims.jti,
        };
        if self.is_revoked(&identity) {
            return Err(TokenRefusal::Revoked);
        }
        Ok(identity)
    }

    /// Whether a held revocation covers `identity`.
    #[must_use]
    pub fn is_revoked(&self, identity: &CloudIdentity) -> bool {
        self.revocations
            .is_revoked(&identity.sub, &identity.tid, &identity.sid, identity.iat)
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_from_header_or_subprotocol() {
        let got =
            extract_cloud_credential("/ws", Some("Bearer abc.def.ghi"), Some("intent.v1")).unwrap();
        assert_eq!(got.token, "abc.def.ghi");
        assert!(!got.via_subprotocol);
        assert_eq!(got.upstream_protocols.as_deref(), Some("intent.v1"));

        let got =
            extract_cloud_credential("/ws", None, Some("intent.v1, intent.bearer.abc.def.ghi"))
                .unwrap();
        assert_eq!(got.token, "abc.def.ghi");
        assert!(got.via_subprotocol);
        assert_eq!(
            got.upstream_protocols, None,
            "neither the bearer nor the intent.v1 the router answers goes upstream"
        );
        let got = extract_cloud_credential(
            "/ws",
            None,
            Some("intent.v1, chat, INTENT.BEARER.abc.def.ghi"),
        )
        .unwrap();
        assert_eq!(got.token, "abc.def.ghi");
        assert_eq!(got.upstream_protocols.as_deref(), Some("chat"));
        let got = extract_cloud_credential("/ws", Some("bearer  x"), None).unwrap();
        assert_eq!(got.token, "x");
    }

    #[test]
    fn refusals() {
        use CredentialRefusal::{BadRequest, Unauthorized};
        let cases: [(&str, Option<&str>, Option<&str>, CredentialRefusal); 12] = [
            ("/ws", None, None, Unauthorized),
            ("/ws", None, Some("intent.v1"), Unauthorized),
            ("/ws", Some("Basic dXNlcg=="), None, Unauthorized),
            ("/ws", Some("Bearer"), None, Unauthorized),
            ("/ws", None, Some("intent.v1, intent.bearer."), Unauthorized),
            ("/ws?token=abc", Some("Bearer x"), None, BadRequest),
            ("/ws?a=1&%74oken=abc", Some("Bearer x"), None, BadRequest),
            ("/ws?TOKEN", Some("Bearer x"), None, BadRequest),
            (
                "/ws",
                Some("Bearer x"),
                Some("intent.v1, intent.bearer.y"),
                BadRequest,
            ),
            ("/ws", None, Some("intent.bearer.y"), BadRequest),
            (
                "/ws",
                Some("Bearer x"),
                Some("intent.v1, Intent.Bearer.y"),
                BadRequest,
            ),
            ("/ws", None, Some("intent.v1, iNtEnT.bEaReR."), Unauthorized),
        ];
        for (target, auth, protocols, want) in cases {
            assert_eq!(
                extract_cloud_credential(target, auth, protocols),
                Err(want),
                "{target} {auth:?} {protocols:?}"
            );
        }
        assert_eq!(
            extract_cloud_credential(
                "/ws",
                None,
                Some("intent.v1, intent.bearer.a, intent.bearer.b")
            ),
            Err(BadRequest)
        );
        assert!(extract_cloud_credential("/ws?workspaceId=tok", Some("Bearer x"), None).is_ok());
    }

    #[test]
    fn the_client_never_sees_the_bearer() {
        assert_eq!(client_protocol(None, true).as_deref(), Some("intent.v1"));
        assert_eq!(client_protocol(None, false), None);
        assert_eq!(
            client_protocol(Some("intent.v1"), false).as_deref(),
            Some("intent.v1")
        );
        assert_eq!(
            client_protocol(Some("intent.bearer.abc"), true).as_deref(),
            Some("intent.v1")
        );
        assert_eq!(client_protocol(Some("intent.bearer.abc"), false), None);
        assert_eq!(client_protocol(Some("Intent.Bearer.abc"), false), None);
    }

    fn auth() -> CloudAuth {
        let pair = intent_transport::generate_certificate(vec!["*.cloud.test".into()]).unwrap();
        CloudAuth::new(
            "cloud.test",
            intent_cloud_auth::DEFAULT_ISSUER,
            CloudCert::from_pem(&pair.cert, &pair.key).unwrap(),
            Arc::new(|| Box::pin(async { Err("no".to_owned()) })),
            SharedRevocations::new(),
        )
    }

    #[test]
    fn classifies_hosts() {
        let a = auth();
        assert_eq!(
            a.classify(Some("t1.cloud.test"), Some("t1.cloud.test:443"), true),
            CloudHost::Tenant("t1".into())
        );
        assert_eq!(
            a.classify(Some("T1.Cloud.Test."), Some("t1.cloud.test"), true),
            CloudHost::Tenant("t1".into())
        );
        assert_eq!(
            a.classify(Some("alpha.intent.test"), Some("alpha.intent.test"), true),
            CloudHost::NotCloud
        );
        assert_eq!(a.classify(None, None, true), CloudHost::NotCloud);
        assert_eq!(
            a.classify(Some("t1.cloud.test"), Some("t2.cloud.test"), true),
            CloudHost::Misdirected
        );
        assert_eq!(
            a.classify(Some("t1.cloud.test"), Some("alpha.intent.test"), true),
            CloudHost::Misdirected
        );
        assert_eq!(
            a.classify(Some("alpha.intent.test"), Some("t1.cloud.test"), true),
            CloudHost::Misdirected
        );
        assert_eq!(
            a.classify(Some("t1.cloud.test"), None, true),
            CloudHost::Misdirected
        );
        assert_eq!(
            a.classify(None, Some("t1.cloud.test"), true),
            CloudHost::Misdirected
        );
        assert_eq!(
            a.classify(None, Some("t1.cloud.test"), false),
            CloudHost::Tenant("t1".into())
        );
        assert_eq!(
            a.classify(Some("cloud.test"), Some("cloud.test"), true),
            CloudHost::Invalid
        );
        assert_eq!(
            a.classify(Some("a.b.cloud.test"), Some("a.b.cloud.test"), true),
            CloudHost::Invalid
        );
        assert_eq!(
            a.classify(Some("evilcloud.test"), Some("evilcloud.test"), true),
            CloudHost::NotCloud
        );
    }
}
