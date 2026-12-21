//! Test signer and authority for Intent cloud sign-ins on a cloud tenant
//! (monorepo cloud accounts design §6.2): tokens verify against the
//! signer's key; revocations go into a real revocation set, as the feed
//! fills it; the account API's member list is a list the test edits.
#![allow(dead_code, reason = "each test binary uses part of it")]

use std::sync::{Arc, Mutex};

use intent_cloud_auth::{RevocationEvent, SharedRevocations};
use intent_core::cloud_session::{CloudAuthority, CloudMember, CloudMemberList, CloudSession};
use intent_core::HostMemberRole;
use intentd_server::cloud_auth::{JwksFetch, MembersFetch, RevocationCheck, ServerCloudAuthority};

pub struct CloudFixture {
    signer: intent_cloud_auth::Es256Signer,
    revocations: SharedRevocations,
    /// The account API's member list, with its member generation (bumped
    /// by every change, as the account API does).
    members: Arc<Mutex<CloudMemberList>>,
    /// When set, a member-list fetch takes its snapshot, then stops here.
    hold_fetch: Arc<Mutex<Option<Arc<intentd_test_support::PausePoint>>>>,
    authority: Arc<ServerCloudAuthority>,
    next_event: Mutex<i64>,
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .cast_signed()
}

/// A non-production issuer: the server takes it from its settings
/// (`INTENTD_ACCOUNTS_ISSUER`), so staging runs the same binary.
pub const FIXTURE_ISSUER: &str = "https://accounts.staging.test";

impl CloudFixture {
    pub fn new() -> Self {
        let signer = intent_cloud_auth::Es256Signer::generate("k1").unwrap();
        let jwks = intent_cloud_auth::Jwks {
            keys: vec![signer.public_jwk()],
        };
        let cache = Arc::new(intent_cloud_auth::JwksCache::new(
            intent_cloud_auth::KeySet::from_jwks(&jwks).unwrap(),
            FIXTURE_ISSUER,
            std::time::Duration::from_secs(30),
        ));
        let fetch: JwksFetch = Arc::new(|| Box::pin(async { Err("offline".to_owned()) }));
        let revocations = SharedRevocations::new();
        let set = revocations.clone();
        let revoked: RevocationCheck =
            Arc::new(move |s: &CloudSession| set.is_revoked(&s.user, &s.tenant, &s.sid, s.iat));
        let members = Arc::new(Mutex::new(CloudMemberList {
            generation: 1,
            members: Vec::new(),
        }));
        let listed = Arc::clone(&members);
        let hold_fetch: Arc<Mutex<Option<Arc<intentd_test_support::PausePoint>>>> = Arc::default();
        let held = Arc::clone(&hold_fetch);
        let fetch_members: MembersFetch = Arc::new(move |_tenant: String| {
            let listed = listed.lock().unwrap().clone();
            let pause = held.lock().unwrap().clone();
            Box::pin(async move {
                if let Some(pause) = pause {
                    pause.pause().await;
                }
                Ok(Some(listed))
            })
        });
        let authority =
            Arc::new(ServerCloudAuthority::new(cache, fetch, revoked).with_members(fetch_members));
        Self {
            signer,
            revocations,
            members,
            hold_fetch,
            authority,
            next_event: Mutex::new(0),
        }
    }

    pub fn authority(&self) -> Arc<dyn CloudAuthority> {
        Arc::clone(&self.authority) as Arc<dyn CloudAuthority>
    }

    /// An access token for `user` on `tenant`, issued a few seconds ago.
    pub fn token(&self, tenant: &str, user: &str, sid: &str, admin: bool) -> String {
        let now = now();
        self.signer
            .sign(&intent_cloud_auth::AccessClaims {
                iss: FIXTURE_ISSUER.into(),
                aud: intent_cloud_auth::audience_for(tenant),
                sub: user.into(),
                tid: tenant.into(),
                role: if admin {
                    intent_cloud_auth::TenantRole::Admin
                } else {
                    intent_cloud_auth::TenantRole::Member
                },
                sid: sid.into(),
                generation: self.generation(),
                iat: now - 5,
                nbf: now - 5,
                exp: now + 3600,
                jti: format!("j-{sid}"),
                name: Some(format!("{user} name")),
                avatar: None,
            })
            .unwrap()
    }

    /// The tenant's member generation now: tokens minted now carry it.
    pub fn generation(&self) -> i64 {
        self.members.lock().unwrap().generation
    }

    /// The account API lists `user` on the tenant with `role` (a new member
    /// or a role change: the generation moves).
    pub fn list_member(&self, user: &str, role: HostMemberRole) {
        let mut list = self.members.lock().unwrap();
        list.members.retain(|m| m.user != user);
        list.members.push(CloudMember {
            user: user.to_owned(),
            role,
        });
        list.members.sort_by(|a, b| a.user.cmp(&b.user));
        list.generation += 1;
    }

    /// Hold every later member-list fetch after it has taken its snapshot,
    /// until the returned pause point releases it: the account API answered
    /// before what the test does next.
    pub fn hold_member_fetch(&self) -> Arc<intentd_test_support::PausePoint> {
        let pause = intentd_test_support::PausePoint::new("cloud member fetch");
        *self.hold_fetch.lock().unwrap() = Some(Arc::clone(&pause));
        pause
    }

    /// The account API stops listing `user`, and publishes nothing: a
    /// removal NATS missed.
    pub fn unlist_member(&self, user: &str) {
        let mut list = self.members.lock().unwrap();
        list.members.retain(|m| m.user != user);
        list.generation += 1;
    }

    fn event(&self, user: Option<&str>, tenant: Option<&str>, sid: Option<&str>, why: &str) {
        let id = {
            let mut next = self.next_event.lock().unwrap();
            *next += 1;
            *next
        };
        let event = RevocationEvent {
            id,
            user: user.map(str::to_owned),
            tenant: tenant.map(str::to_owned),
            sid: sid.map(str::to_owned),
            not_before: now() + 1,
            reason: why.to_owned(),
        };
        if self.revocations.insert(event.clone()) {
            // As the feed does: the server's own filter picks what wakes a
            // membership reconcile.
            self.authority.revocation_seen(&event);
        }
    }

    /// One session signs out (`logout`).
    pub fn revoke(&self, sid: &str) {
        self.event(None, None, Some(sid), "logout");
    }

    /// The account API removes `user` from `tenant` and publishes it, as
    /// the revocation feed delivers it.
    pub fn remove_member(&self, tenant: &str, user: &str) {
        self.unlist_member(user);
        self.event(Some(user), Some(tenant), None, "tenant-member-removed");
    }
}
