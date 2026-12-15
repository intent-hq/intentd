//! Unit tests for `transport::auth`: token generate/validate (timing-safe,
//! length-checked), `extract_token` (header + `?token=`), and the origin
//! allow-list matrix. The keychain is replaced by an in-memory [`MemoryStore`]
//! so tests never touch the real OS keychain.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use super::*;

/// In-memory [`TokenStore`] for hermetic tests.
#[derive(Default)]
struct MemoryStore {
    token: Mutex<Option<String>>,
}

impl MemoryStore {
    fn with(token: &str) -> Self {
        Self {
            token: Mutex::new(Some(token.to_string())),
        }
    }
}

impl TokenStore for MemoryStore {
    fn load_token(&self) -> Option<String> {
        self.token.lock().unwrap().clone().filter(|t| !t.is_empty())
    }
    fn store_token(&self, token: &str) -> Result<()> {
        *self.token.lock().unwrap() = Some(token.to_string());
        Ok(())
    }
}

/// A `TokenStore` whose `load_token` sleeps well past the compressed test
/// timeout, counting calls so tests can prove concurrent callers are
/// coalesced into a single `spawn_blocking`.
#[derive(Default)]
struct BlockingTokenStore {
    load_calls: AtomicUsize,
}

impl TokenStore for BlockingTokenStore {
    fn load_token(&self) -> Option<String> {
        self.load_calls.fetch_add(1, Ordering::SeqCst);
        // Long enough to outlive the wrapper's compressed test timeout but
        // short enough that the tokio runtime's blocking-pool shutdown at
        // end-of-test doesn't hold up the whole test binary.
        thread::sleep(Duration::from_millis(500));
        None
    }
    fn store_token(&self, _token: &str) -> Result<()> {
        Ok(())
    }
}

/// A `TokenStore` whose `load_token` blocks until the test opens the gate,
/// then returns a token. A caller that sees `None` while the gate is still
/// shut was answered by the wrapper's timeout, not by the store — proof
/// with no clock.
#[derive(Default)]
struct GatedTokenStore {
    open: Mutex<bool>,
    opened: std::sync::Condvar,
}

impl GatedTokenStore {
    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.opened.notify_all();
    }
}

impl TokenStore for GatedTokenStore {
    fn load_token(&self) -> Option<String> {
        let open = self.open.lock().unwrap();
        drop(self.opened.wait_while(open, |open| !*open).unwrap());
        Some("late-token".to_string())
    }
    fn store_token(&self, _token: &str) -> Result<()> {
        Ok(())
    }
}

/// Opens the gate on drop, so a failing test never leaves the blocking-pool
/// thread parked past the runtime's shutdown.
struct OpenOnDrop(Arc<GatedTokenStore>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

/// A `TokenStore` whose `load_token` waits on a barrier so tests can hold
/// ONE call in flight while probing generation-guard semantics.
struct BarrierTokenStore {
    load_calls: AtomicUsize,
    barrier: Arc<Barrier>,
}

impl TokenStore for BarrierTokenStore {
    fn load_token(&self) -> Option<String> {
        self.load_calls.fetch_add(1, Ordering::SeqCst);
        self.barrier.wait();
        Some("old-token".to_string())
    }
    fn store_token(&self, _token: &str) -> Result<()> {
        Ok(())
    }
}

/// Wrap a [`MemoryStore`] as an [`AsyncTokenStore`]. Tests share the same
/// `Arc` so the inner store survives the wrapper for load-after-store checks.
fn async_of(inner: Arc<MemoryStore>) -> AsyncTokenStore {
    AsyncTokenStore::new(inner)
}

#[tokio::test]
async fn generate_token_is_64_lowercase_hex_and_persisted() {
    let store = Arc::new(MemoryStore::default());
    let token = generate_token(&async_of(store.clone())).await.unwrap();
    assert_eq!(token.len(), 64, "32 random bytes hex-encode to 64 chars");
    assert!(
        token
            .chars()
            .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)),
        "token must be lowercase hex",
    );
    assert_eq!(store.load_token().as_deref(), Some(token.as_str()));
}

#[tokio::test]
async fn generated_tokens_are_unique() {
    let a = generate_token(&async_of(Arc::new(MemoryStore::default())))
        .await
        .unwrap();
    let b = generate_token(&async_of(Arc::new(MemoryStore::default())))
        .await
        .unwrap();
    assert_ne!(a, b);
}

#[tokio::test]
async fn get_or_create_returns_existing_then_stable() {
    let store = async_of(Arc::new(MemoryStore::default()));
    let first = get_or_create_token(&store).await.unwrap();
    let second = get_or_create_token(&store).await.unwrap();
    assert_eq!(first, second, "must not regenerate when one already exists");
}

/// A [`WorkspaceApi`] with no principal store: the trait defaults — no
/// per-principal credentials, no primary principal.
struct NoPrincipals;

impl WorkspaceApi for NoPrincipals {}

/// A [`WorkspaceApi`] that knows exactly one hashed credential and a
/// primary principal.
struct OneCredential {
    token_hash: String,
    principal: intent_core::PrincipalId,
}

impl WorkspaceApi for OneCredential {
    fn principal_host_role(
        &self,
        principal_id: intent_core::PrincipalId,
    ) -> intent_core::BoxFuture<'_, Result<intent_core::HostRole>> {
        let role = if principal_id.0 == "primary" {
            intent_core::HostRole::Owner
        } else {
            intent_core::HostRole::Guest
        };
        Box::pin(async move { Ok(role) })
    }
    fn primary_principal_id(&self) -> intent_core::BoxFuture<'_, Result<intent_core::PrincipalId>> {
        Box::pin(async { Ok(intent_core::PrincipalId("primary".into())) })
    }

    fn resolve_principal_credential(
        &self,
        token_hash: String,
    ) -> intent_core::BoxFuture<'_, Result<Option<intent_core::PrincipalId>>> {
        let hit = (token_hash == self.token_hash).then(|| self.principal.clone());
        Box::pin(async move { Ok(hit) })
    }
}

#[tokio::test]
async fn validate_token_accepts_the_stored_value() {
    let token = generate_token(&async_of(Arc::new(MemoryStore::default())))
        .await
        .unwrap();
    let store = async_of(Arc::new(MemoryStore::with(&token)));
    assert_eq!(
        validate_token(&store, &NoPrincipals, &token).await,
        Some(ResolvedCredential::Legacy)
    );
}

#[tokio::test]
async fn validate_token_rejects_wrong_same_length_value() {
    // Same length, differs only in the last char — exercises the constant-time path.
    let stored = "a".repeat(64);
    let candidate = format!("{}b", "a".repeat(63));
    let store = async_of(Arc::new(MemoryStore::with(&stored)));
    assert_eq!(stored.len(), candidate.len());
    assert_eq!(
        validate_token(&store, &NoPrincipals, &candidate).await,
        None
    );
}

#[tokio::test]
async fn validate_token_rejects_empty_and_length_mismatch() {
    let store = async_of(Arc::new(MemoryStore::with(&"a".repeat(64))));
    assert_eq!(
        validate_token(&store, &NoPrincipals, "").await,
        None,
        "empty candidate rejected"
    );
    assert_eq!(
        validate_token(&store, &NoPrincipals, "a").await,
        None,
        "length mismatch rejected"
    );
    assert_eq!(
        validate_token(&store, &NoPrincipals, &"a".repeat(65)).await,
        None,
        "longer rejected"
    );
}

#[tokio::test]
async fn validate_token_rejects_when_nothing_stored() {
    let store = async_of(Arc::new(MemoryStore::default()));
    assert_eq!(
        validate_token(&store, &NoPrincipals, &"a".repeat(64)).await,
        None
    );
}

#[tokio::test]
async fn validate_token_resolves_hashed_principal_credential() {
    let token = "b".repeat(64);
    let api = OneCredential {
        token_hash: hash_token(&token),
        principal: intent_core::PrincipalId("p-collab".into()),
    };
    // Legacy token is a different value; the hashed row must win.
    let store = async_of(Arc::new(MemoryStore::with(&"a".repeat(64))));
    assert_eq!(
        validate_token(&store, &api, &token).await,
        Some(ResolvedCredential::Principal(intent_core::PrincipalId(
            "p-collab".into()
        )))
    );
    // Unknown token: neither legacy nor hashed.
    assert_eq!(validate_token(&store, &api, &"c".repeat(64)).await, None);
    // The store never sees plaintext: the lookup key is the hex SHA-256.
    assert_eq!(hash_token(&token).len(), 64);
    assert_ne!(hash_token(&token), token);
}

#[tokio::test]
async fn resolved_credential_binds_caller() {
    let api = OneCredential {
        token_hash: String::new(),
        principal: intent_core::PrincipalId("p-collab".into()),
    };
    assert_eq!(
        ResolvedCredential::Legacy.into_caller(&api).await,
        Some(Caller::Wire {
            principal_id: intent_core::PrincipalId("primary".into()),
            host_role: intent_core::HostRole::Owner,
        })
    );
    assert_eq!(
        ResolvedCredential::Principal(intent_core::PrincipalId("p-collab".into()))
            .into_caller(&api)
            .await,
        Some(Caller::Wire {
            principal_id: intent_core::PrincipalId("p-collab".into()),
            host_role: intent_core::HostRole::Guest,
        })
    );
    // No principal store: the legacy token is admitted with no caller bound.
    assert_eq!(
        ResolvedCredential::Legacy.into_caller(&NoPrincipals).await,
        None
    );
    // Even a previously resolved credential is not a caller when durable
    // authority is now unavailable. The upgrade path rejects this case.
    assert_eq!(
        ResolvedCredential::Principal(intent_core::PrincipalId("vanished".into()))
            .into_caller(&NoPrincipals)
            .await,
        None
    );
}

#[test]
fn token_matches_is_length_checked_then_equal() {
    assert!(token_matches("abc123", "abc123"));
    assert!(!token_matches("abc123", "abc124"));
    assert!(!token_matches("abc123", "abc12"));
    assert!(!token_matches("", "abc"));
    assert!(!token_matches("abc", ""));
}

#[test]
fn extract_bearer_token_parses_header_case_insensitively() {
    assert_eq!(
        extract_bearer_token(Some("Bearer abc123")).as_deref(),
        Some("abc123")
    );
    assert_eq!(
        extract_bearer_token(Some("bearer abc123")).as_deref(),
        Some("abc123")
    );
    assert_eq!(
        extract_bearer_token(Some("BEARER\tabc123")).as_deref(),
        Some("abc123")
    );
    assert_eq!(
        extract_bearer_token(Some("Bearer   abc123")).as_deref(),
        Some("abc123")
    );
}

#[test]
fn extract_bearer_token_rejects_malformed_headers() {
    assert_eq!(extract_bearer_token(None), None);
    assert_eq!(extract_bearer_token(Some("")), None);
    assert_eq!(extract_bearer_token(Some("Bearer")), None);
    assert_eq!(extract_bearer_token(Some("Bearer ")), None);
    assert_eq!(extract_bearer_token(Some("Bearerabc")), None);
    assert_eq!(extract_bearer_token(Some("Bearer a b")), None);
    assert_eq!(extract_bearer_token(Some("Token abc")), None);
    assert_eq!(extract_bearer_token(Some(" Bearer abc")), None);
}

#[test]
fn extract_token_prefers_header_then_query() {
    assert_eq!(
        extract_token(Some("Bearer headertok"), "/ws?token=querytok").as_deref(),
        Some("headertok"),
    );
    assert_eq!(
        extract_token(None, "/ws?token=querytok").as_deref(),
        Some("querytok"),
    );
    assert_eq!(
        extract_token(None, "/ws?foo=1&token=qt&bar=2").as_deref(),
        Some("qt"),
    );
    assert_eq!(extract_token(None, "/ws"), None);
    assert_eq!(extract_token(None, "/ws?token="), None);
    assert_eq!(
        extract_token(None, "/ws?token=a%2Bb").as_deref(),
        Some("a+b"),
        "percent-encoded query value is decoded",
    );
}

const LOCAL: &str = "clement";

#[test]
fn origin_allows_native_and_local_contexts() {
    assert!(
        is_allowed_origin_with_host(None, LOCAL),
        "no Origin (native client)"
    );
    assert!(is_allowed_origin_with_host(Some(""), LOCAL), "empty Origin");
    assert!(is_allowed_origin_with_host(Some("file://"), LOCAL));
    assert!(is_allowed_origin_with_host(
        Some("file:///Users/x/index.html"),
        LOCAL
    ));
}

#[test]
fn origin_allows_loopback_hosts() {
    for o in [
        "http://localhost",
        "http://localhost:5180",
        "https://127.0.0.1:5180",
        "http://[::1]:5180",
    ] {
        assert!(
            is_allowed_origin_with_host(Some(o), LOCAL),
            "{o} must be allowed"
        );
    }
}

#[test]
fn origin_allows_own_hostname_and_local_form() {
    assert!(is_allowed_origin_with_host(
        Some("https://clement:5180"),
        LOCAL
    ));
    assert!(is_allowed_origin_with_host(
        Some("https://clement.local:5180"),
        LOCAL
    ));
    // local_host already carries the `.local` suffix.
    assert!(is_allowed_origin_with_host(
        Some("https://clement"),
        "clement.local"
    ));
    // case-insensitive host comparison.
    assert!(is_allowed_origin_with_host(
        Some("https://CLEMENT:5180"),
        LOCAL
    ));
}

#[test]
fn origin_rejects_null_and_cross_origin() {
    assert!(
        !is_allowed_origin_with_host(Some("null"), LOCAL),
        "sandboxed null rejected"
    );
    assert!(!is_allowed_origin_with_host(
        Some("https://evil.example.com"),
        LOCAL
    ));
    assert!(!is_allowed_origin_with_host(
        Some("https://attacker.local"),
        LOCAL
    ));
    assert!(
        !is_allowed_origin_with_host(Some("not a url"), LOCAL),
        "unparseable rejected"
    );
}

#[test]
fn origin_rejects_cross_origin_when_local_host_unknown() {
    assert!(!is_allowed_origin_with_host(Some("https://clement"), ""));
    // loopback + file:// + native still pass with no known local host.
    assert!(is_allowed_origin_with_host(Some("http://localhost"), ""));
    assert!(is_allowed_origin_with_host(None, ""));
}

#[test]
fn real_hostname_wrapper_allows_loopback() {
    assert!(is_allowed_origin(Some("http://localhost:5180")));
    assert!(is_allowed_origin(None));
    assert!(!is_allowed_origin(Some("null")));
}

#[test]
fn auth_enabled_defaults_true_on_tcp_only() {
    assert!(is_auth_enabled(None, true), "TCP default is enabled");
    assert!(!is_auth_enabled(None, false), "UDS default is disabled");
    assert!(
        !is_auth_enabled(Some(false), true),
        "explicit override wins"
    );
    assert!(is_auth_enabled(Some(true), false), "explicit override wins");
}

#[test]
fn extract_bearer_token_rejects_short_and_non_whitespace_separator() {
    // header.get(..6) returns None for anything shorter than 6 bytes.
    assert_eq!(extract_bearer_token(Some("abc")), None);
    assert_eq!(extract_bearer_token(Some("Beare")), None);
    // 6 chars but no whitespace after.
    assert_eq!(extract_bearer_token(Some("Bearer")), None);
    // 6 chars then non-whitespace.
    assert_eq!(extract_bearer_token(Some("Bearer-x")), None);
    // Multi-byte char at byte 6 boundary: `header.get(..6)` succeeds on ASCII
    // prefix, but the next byte is a `-`, not whitespace.
    assert_eq!(extract_bearer_token(Some("BEARER-abc")), None);
}

#[test]
fn extract_token_decodes_plus_to_space_and_handles_no_value() {
    // `+` → space in the query value.
    assert_eq!(extract_token(None, "/ws?token=a+b").as_deref(), Some("a b"),);
    // First `token` wins (matches URLSearchParams.get semantics in TS).
    assert_eq!(
        extract_token(None, "/ws?token=first&token=second").as_deref(),
        Some("first"),
    );
    // Bare `?token` (no `=`) splits as ("token", "") and yields None for empty value.
    assert_eq!(extract_token(None, "/ws?token"), None);
    // Header neither present nor query.
    assert_eq!(extract_token(None, ""), None);
}

#[test]
fn extract_query_token_strips_fragment() {
    // Fragment after the query is stripped before scanning.
    assert_eq!(
        extract_token(None, "/ws?token=abc#frag").as_deref(),
        Some("abc"),
    );
    // Fragment-only target: split_once('?') is None → no token.
    assert_eq!(extract_token(None, "/ws#frag"), None);
}

#[test]
fn extract_query_token_handles_percent_escape_edges() {
    // Invalid hex escape — left verbatim (the `%` is preserved, scan continues).
    assert_eq!(
        extract_token(None, "/ws?token=%ZZ%21").as_deref(),
        Some("%ZZ!"),
        "invalid escape stays verbatim; valid one (%21) decodes",
    );
    // Trailing `%` with no two following bytes — fails the i+2 check, kept verbatim.
    assert_eq!(
        extract_token(None, "/ws?token=abc%").as_deref(),
        Some("abc%"),
    );
    // Percent-encoded key still matches `token` after decode.
    assert_eq!(extract_token(None, "/ws?%74oken=x").as_deref(), Some("x"),);
}

#[test]
fn origin_hostname_handles_userinfo_and_ipv6_and_paths() {
    // Userinfo is stripped (rsplit_once('@') keeps the host:port).
    assert!(is_allowed_origin_with_host(
        Some("https://user:pass@localhost:5180"),
        LOCAL
    ));
    // IPv6 literal in brackets is preserved as `[::1]` and matches the loopback set.
    assert!(is_allowed_origin_with_host(
        Some("https://[::1]:5180/path?q=1#frag"),
        LOCAL
    ));
    // Path/query/hash after the authority are correctly trimmed.
    assert!(is_allowed_origin_with_host(
        Some("https://localhost:5180/some/path?x=1#h"),
        LOCAL
    ));
}

#[test]
fn origin_rejects_empty_authority_and_missing_scheme() {
    // Missing scheme entirely — split_once("://") returns None → reject.
    assert!(!is_allowed_origin_with_host(Some("localhost:5180"), LOCAL));
    // Scheme present but authority empty (`https:///path`) → None hostname → reject.
    assert!(!is_allowed_origin_with_host(Some("https:///path"), LOCAL));
    // Scheme with only `:` after authority (empty host before port).
    assert!(!is_allowed_origin_with_host(Some("https://:5180"), LOCAL));
}

#[test]
fn origin_policy_allows_configured_domains_and_hosts_and_rejects_others() {
    let policy = OriginPolicy {
        allowed_domains: vec!["intent.example.com".to_owned()],
        allowed_hosts: vec!["custom.example.org".to_owned()],
    };
    assert!(policy.is_allowed_with_local_host(None, LOCAL));
    assert!(policy.is_allowed_with_local_host(Some("http://localhost:5180"), LOCAL));
    assert!(policy.is_allowed_with_local_host(Some("https://intent.example.com"), LOCAL));
    assert!(
        policy.is_allowed_with_local_host(Some("https://tenant-a.intent.example.com:443"), LOCAL)
    );
    assert!(policy.is_allowed_with_local_host(Some("https://custom.example.org:5191"), LOCAL));
    assert!(!policy.is_allowed_with_local_host(Some("https://evilintent.example.com"), LOCAL));
    assert!(!policy.is_allowed_with_local_host(Some("https://evil.example.net"), LOCAL));
    assert!(!policy.is_allowed_with_local_host(Some("null"), LOCAL));
}

#[test]
fn origin_policy_default_matches_desktop_origin_table_unchanged() {
    let default_policy = OriginPolicy::default();
    let cases = [
        None,
        Some(""),
        Some("file://"),
        Some("file:///Applications/Intent.app/index.html"),
        Some("http://localhost:5180"),
        Some("https://127.0.0.1:5181"),
        Some("https://[::1]:5181"),
        Some("https://clement-mac:5181"),
        Some("https://clement-mac.local:5181"),
        Some("null"),
        Some("https://evil.example"),
        Some("https://tenant-a.intent.example"),
        Some("not a url"),
        Some("https:///path"),
        Some("https://:5180"),
    ];
    for origin in cases {
        assert_eq!(
            default_policy.is_allowed_with_local_host(origin, LOCAL),
            is_allowed_origin_with_host(origin, LOCAL),
            "default OriginPolicy must match desktop origin table for {origin:?}"
        );
    }
}

/// A wedged keychain: `load_token` returns `None` within the timeout and the
/// caller sees an unset token instead of hanging forever.
///
/// The keychain stays wedged until the load has returned, so a `None` can
/// only come from the wrapper's timeout; a wrapper that waited for the store
/// would hang into the hang guard instead of passing slowly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn load_token_returns_none_on_timeout() {
    let gated = Arc::new(GatedTokenStore::default());
    let _open = OpenOnDrop(gated.clone());
    let inner: Arc<dyn TokenStore> = gated.clone();
    let store = AsyncTokenStore::with_timings(
        inner,
        Duration::from_millis(50),
        Duration::from_secs(1),
        Duration::from_secs(60),
        Duration::from_secs(60),
    );
    let v = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        store.load_token(),
    )
    .await
    .expect("load must not wait for a wedged keychain");
    assert!(v.is_none(), "wedged keychain must resolve to None");
}

/// Concurrent callers share the single in-flight keychain call — a wedged
/// keychain occupies one blocking-pool thread total, not one per caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_load_tokens_are_single_flight() {
    let sync = Arc::new(BlockingTokenStore::default());
    let inner: Arc<dyn TokenStore> = sync.clone();
    let store = Arc::new(AsyncTokenStore::with_timings(
        inner,
        Duration::from_millis(50),
        Duration::from_secs(1),
        Duration::from_secs(60),
        Duration::from_secs(60),
    ));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let s = store.clone();
        handles.push(tokio::spawn(async move { s.load_token().await }));
    }
    for h in handles {
        assert!(h.await.unwrap().is_none());
    }
    assert_eq!(
        sync.load_calls.load(Ordering::SeqCst),
        1,
        "single-flight must coalesce concurrent callers into ONE keychain load"
    );
}

/// A `store_token` that lands while a slow load is still parked in the
/// blocking pool must win: the delayed load result must not clobber the
/// fresher cache entry. Guards against the pre-generation-counter race.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn intervening_store_token_wins_over_slow_load() {
    let barrier = Arc::new(Barrier::new(2));
    let sync = Arc::new(BarrierTokenStore {
        load_calls: AtomicUsize::new(0),
        barrier: barrier.clone(),
    });
    let inner: Arc<dyn TokenStore> = sync.clone();
    let store = Arc::new(AsyncTokenStore::with_timings(
        inner,
        Duration::from_millis(50),
        Duration::from_secs(1),
        Duration::from_secs(60),
        Duration::from_secs(60),
    ));
    // Start a load; the caller times out but the sync `load_token` is still
    // parked on the barrier inside the blocking pool.
    assert!(store.load_token().await.is_none());
    // Fresh write lands while the slow load is still pending.
    store.store_token("new-token").await.unwrap();
    // Release the sync `load_token`; its completion task must refuse to
    // clobber the fresher Cached slot (the load_id no longer matches).
    barrier.wait();
    // Give the completion task time to run and observe the mismatch.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        store.load_token().await,
        Some("new-token".to_string()),
        "intervening store_token must win against a delayed load result"
    );
}

#[tokio::test]
async fn imported_owner_credential_lease_orders_rotation_at_pop() {
    use futures::FutureExt;
    use intent_core::caller::LegacyCredentialAuthority;
    let original = "ab".repeat(32);
    let replacement = "cd".repeat(32);
    let backing = Arc::new(MemoryStore::with(&original));
    let store = async_of(backing.clone());
    let authority = LegacyAdmission {
        store: store.clone(),
        token: original.clone(),
    };
    let lease = authority.authorize().await.unwrap();
    let mut rotation = Box::pin(store.store_token(&replacement));
    assert!((&mut rotation).now_or_never().is_none());
    assert_eq!(
        backing.load_token(),
        Some(original.clone()),
        "durable rotation cannot pass the authorized pop"
    );
    drop(lease);
    rotation.await.unwrap();
    assert!(authority.authorize().await.is_err());
    let fresh = LegacyAdmission {
        store: store.clone(),
        token: replacement.clone(),
    };
    drop(fresh.authorize().await.unwrap());
    store.store_token(&replacement).await.unwrap();
    drop(fresh.authorize().await.unwrap());
    store.store_token("").await.unwrap();
    assert!(fresh.authorize().await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn imported_owner_credential_late_write_keeps_fence_after_timeout_or_cancellation() {
    use futures::FutureExt;
    use intent_core::caller::LegacyCredentialAuthority;
    struct PausedWrite {
        token: Mutex<Option<String>>,
        pause: Arc<intentd_test_support::PausePoint>,
    }
    impl TokenStore for PausedWrite {
        fn load_token(&self) -> Option<String> {
            self.token.lock().unwrap().clone()
        }
        fn store_token(&self, token: &str) -> Result<()> {
            self.pause.pause_blocking();
            *self.token.lock().unwrap() = Some(token.to_owned());
            Ok(())
        }
    }
    for cancel in [false, true] {
        let old = "ab".repeat(32);
        let new = "cd".repeat(32);
        let backing = Arc::new(PausedWrite {
            token: Mutex::new(Some(old.clone())),
            pause: intentd_test_support::PausePoint::new("durable token write"),
        });
        let store = AsyncTokenStore::with_timings(
            backing.clone(),
            Duration::from_secs(1),
            if cancel {
                Duration::from_secs(10)
            } else {
                Duration::from_millis(20)
            },
            Duration::from_secs(60),
            Duration::from_secs(60),
        );
        assert_eq!(store.load_token().await, Some(old.clone()));
        let mut writer = tokio::spawn({
            let store = store.clone();
            let new = new.clone();
            async move { store.store_token(&new).await }
        });
        if cancel {
            // The 10 s write budget outlasts the pause: the writer is held.
            assert!(backing.pause.reached(&mut writer).await.is_none());
            writer.abort();
            assert!(writer.await.unwrap_err().is_cancelled());
        } else {
            // The 20 ms budget may expire before the blocking write arrives.
            backing.pause.wait_reached().await;
            assert!(writer.await.unwrap().is_err());
        }
        let authority = LegacyAdmission {
            store: store.clone(),
            token: old,
        };
        let mut admission = Box::pin(authority.authorize());
        assert!(
            (&mut admission).now_or_never().is_none(),
            "unfinished durable write retains exclusion after caller exits"
        );
        backing.pause.release();
        assert!(
            admission.await.is_err(),
            "late write publishes the new credential before releasing the fence"
        );
        assert_eq!(store.load_token().await, Some(new.clone()));
        assert_eq!(
            store.changes.borrow().as_deref(),
            Some(hash_token(&new).as_str())
        );
        drop(
            LegacyAdmission { store, token: new }
                .authorize()
                .await
                .unwrap(),
        );
    }
}

#[tokio::test]
async fn imported_owner_credential_wait_is_bounded_by_load_timeout() {
    use intent_core::caller::LegacyCredentialAuthority;
    let token = "ab".repeat(32);
    let store = AsyncTokenStore::with_timings(
        Arc::new(MemoryStore::with(&token)),
        Duration::from_millis(10),
        Duration::from_millis(10),
        Duration::from_secs(60),
        Duration::from_secs(60),
    );
    let authority = LegacyAdmission {
        store: store.clone(),
        token,
    };
    let writer = store.admission.write().await;
    let result = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_millis(500)),
        authority.authorize(),
    )
    .await;
    drop(writer);
    assert!(
        matches!(result, Ok(Err(_))),
        "authorization must refuse within its own bound while durable rotation is outstanding"
    );
    drop(authority.authorize().await.unwrap());
}

#[tokio::test]
async fn imported_owner_credential_write_wait_is_bounded_by_write_timeout() {
    use intent_core::caller::LegacyCredentialAuthority;
    let token = "ab".repeat(32);
    let backing = Arc::new(MemoryStore::with(&token));
    let store = AsyncTokenStore::with_timings(
        backing.clone(),
        Duration::from_millis(10),
        Duration::from_millis(10),
        Duration::from_secs(60),
        Duration::from_secs(60),
    );
    let authority = LegacyAdmission {
        store: store.clone(),
        token: token.clone(),
    };
    let lease = authority.authorize().await.unwrap();
    let result = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_millis(500)),
        store.store_token(&"cd".repeat(32)),
    )
    .await;
    drop(lease);
    assert!(
        matches!(result, Ok(Err(_))),
        "waiting for an admitted pop must share the token write deadline"
    );
    assert_eq!(backing.load_token(), Some(token));
    drop(authority.authorize().await.unwrap());
}

async fn exercise_writer_ready_after_wait(elapsed: Duration, expired: bool) {
    use futures::FutureExt;

    struct CountedWrites {
        memory: MemoryStore,
        writes: AtomicUsize,
    }
    impl TokenStore for CountedWrites {
        fn load_token(&self) -> Option<String> {
            self.memory.load_token()
        }
        fn store_token(&self, token: &str) -> Result<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.memory.store_token(token)
        }
    }

    let original = "ab".repeat(32);
    let replacement = "cd".repeat(32);
    let backing = Arc::new(CountedWrites {
        memory: MemoryStore::with(&original),
        writes: AtomicUsize::new(0),
    });
    let store = AsyncTokenStore::with_timings(
        backing.clone(),
        Duration::from_secs(5),
        Duration::from_secs(5),
        Duration::from_secs(60),
        Duration::from_secs(60),
    );
    assert_eq!(store.load_token().await, Some(original.clone()));
    let hash_before = store.changes.borrow().clone();
    let lease = store.admission.read().await;
    tokio::time::pause();
    let mut writer = Box::pin(store.store_token(&replacement));
    assert!((&mut writer).now_or_never().is_none());
    // This future is not spawned: advance the clock without polling it again,
    // then make its inner lock future ready before its timeout is repolled.
    tokio::time::advance(elapsed).await;
    drop(lease);
    let polled = (&mut writer).now_or_never();
    tokio::time::resume();
    let result = match polled {
        Some(result) => result,
        None => writer.await,
    };
    // A wrongly admitted blocking write owns the lock until publication. Wait
    // for that precise boundary before inspecting its effects, without sleeps.
    let idle = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        store.admission.write(),
    )
    .await
    .unwrap();
    assert_eq!(
        backing.writes.load(Ordering::SeqCst),
        usize::from(!expired),
        "an expired admission must not start a backing write: {result:?}"
    );
    let expected = if expired { &original } else { &replacement };
    assert_eq!(backing.load_token().as_ref(), Some(expected));
    let expected_hash = if expired {
        hash_before
    } else {
        Some(hash_token(&replacement))
    };
    assert_eq!(*store.changes.borrow(), expected_hash);
    drop(idle);
    if expired {
        assert!(matches!(result, Err(Error::Internal(_))));
        // An expired request does not consume the next request's admission.
        store.store_token(&replacement).await.unwrap();
        assert_eq!(backing.writes.load(Ordering::SeqCst), 1);
        assert_eq!(
            store.load_token().await.as_deref(),
            Some(replacement.as_str())
        );
    } else {
        result.unwrap();
    }
}

async fn exercise_authorizer_ready_after_wait(elapsed: Duration, expired: bool) {
    use futures::FutureExt;
    use intent_core::caller::LegacyCredentialAuthority;

    let token = "ab".repeat(32);
    let backing = Arc::new(MemoryStore::with(&token));
    let store = AsyncTokenStore::with_timings(
        backing.clone(),
        Duration::from_secs(5),
        Duration::from_secs(5),
        Duration::from_secs(60),
        Duration::from_secs(60),
    );
    assert_eq!(store.load_token().await, Some(token.clone()));
    let hash_before = store.changes.borrow().clone();
    let authority = LegacyAdmission {
        store: store.clone(),
        token: token.clone(),
    };
    let writer = store.admission.write().await;
    tokio::time::pause();
    let mut admission = authority.authorize();
    assert!((&mut admission).now_or_never().is_none());
    tokio::time::advance(elapsed).await;
    drop(writer);
    let polled = (&mut admission).now_or_never();
    tokio::time::resume();
    let result = match polled {
        Some(result) => result,
        None => admission.await,
    };
    if expired {
        assert!(
            matches!(result, Err(Error::Forbidden(_))),
            "a ready lease must not return queue authority at an expired deadline"
        );
    } else {
        drop(result.unwrap());
    }
    assert_eq!(backing.load_token(), Some(token.clone()));
    assert_eq!(*store.changes.borrow(), hash_before);
    drop(authority.authorize().await.unwrap());
}

#[tokio::test]
async fn imported_owner_credential_write_rejects_ready_lease_at_expired_deadline() {
    for elapsed in [Duration::from_secs(5), Duration::from_millis(5001)] {
        exercise_writer_ready_after_wait(elapsed, true).await;
    }
}

#[tokio::test]
async fn imported_owner_credential_authorize_rejects_ready_lease_at_expired_deadline() {
    for elapsed in [Duration::from_secs(5), Duration::from_millis(5001)] {
        exercise_authorizer_ready_after_wait(elapsed, true).await;
    }
}

#[tokio::test]
async fn imported_owner_credential_write_accepts_ready_lease_before_deadline() {
    exercise_writer_ready_after_wait(Duration::from_secs(1), false).await;
}

#[tokio::test]
async fn imported_owner_credential_authorize_accepts_ready_lease_before_deadline() {
    exercise_authorizer_ready_after_wait(Duration::from_secs(1), false).await;
}

/// The orchestrator's owner token lives in the tenant's secret store, under
/// the account `FileTokenStore` uses: a token created through one handle is
/// the token a second handle on the same store (another process serving the
/// tenant) loads and validates.
#[tokio::test]
async fn secret_token_store_keeps_the_owner_token_in_the_secret_store() {
    let secrets: intent_core::SharedSecretStore =
        Arc::new(intent_core::InMemorySecretStore::default());
    let first = AsyncTokenStore::new(Arc::new(SecretTokenStore::new(secrets.clone())));
    let token = get_or_create_token(&first).await.unwrap();
    assert_eq!(
        secrets.load(TOKEN_ACCOUNT).unwrap().as_deref(),
        Some(token.as_str())
    );
    let second = AsyncTokenStore::new(Arc::new(SecretTokenStore::new(secrets)));
    assert_eq!(get_or_create_token(&second).await.unwrap(), token);
    assert_eq!(second.load_token().await.as_deref(), Some(token.as_str()));
}
