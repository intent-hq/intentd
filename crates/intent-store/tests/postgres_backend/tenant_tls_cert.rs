//! Per-tenant TLS certificate store (`tenant_tls_cert`) and `tenant_exists`:
//! - Private keys are encrypted with `SecretKeyring` (no plaintext in Postgres,
//!   wrong keyring fails closed, tenant-bound AAD prevents cross-tenant copies).
//! - Concurrent `ensure_tenant_tls_cert` calls for the same tenant converge on
//!   a single stored certificate and fingerprint (insert-if-absent + re-read).
//! - `tenant_exists` reflects whether a tenant has been provisioned (`tenant_writer`).

use std::sync::Arc;

use intent_store::postgres::{
    ensure_tenant_tls_cert, get_tenant_tls_cert, get_tenant_tls_cert_fingerprint, tenant_exists,
    SecretKeyring, TenantId,
};
use tokio::sync::Barrier;

use crate::harness::{open, test_db};

const KEY_A: [u8; 32] = [0x11; 32];
const KEY_B: [u8; 32] = [0x22; 32];

fn tid(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

#[tokio::test]
async fn ensure_tenant_tls_cert_encrypts_key_and_persists_fingerprint() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let ring = SecretKeyring::new("k1", &KEY_A).unwrap();
    let wrong_ring = SecretKeyring::new("k1", &KEY_B).unwrap();

    assert!(get_tenant_tls_cert(&db.app, &tid("alpha"), &ring)
        .await
        .unwrap()
        .is_none());
    assert!(get_tenant_tls_cert_fingerprint(&db.app, &tid("alpha"))
        .await
        .unwrap()
        .is_none());

    let created = ensure_tenant_tls_cert(&db.app, &tid("alpha"), &ring, || {
        Ok((
            "-----BEGIN CERTIFICATE-----\nCERT-A\n-----END CERTIFICATE-----\n".to_owned(),
            "-----BEGIN PRIVATE KEY-----\nSECRET-KEY-A\n-----END PRIVATE KEY-----\n".to_owned(),
            "AA:BB:CC".to_owned(),
        ))
    })
    .await
    .unwrap();

    assert_eq!(created.tenant_id, "alpha");
    assert_eq!(created.fingerprint256, "AA:BB:CC");
    assert!(created.key_pem.contains("SECRET-KEY-A"));

    // Verify ciphertext in Postgres does not contain plaintext private key.
    let raw_ciphertext: Vec<u8> =
        sqlx::query_scalar("SELECT ciphertext FROM tenant_tls_cert WHERE tenant_id = $1")
            .bind("alpha")
            .fetch_one(&db.app)
            .await
            .unwrap();
    assert!(!raw_ciphertext
        .windows(b"SECRET-KEY-A".len())
        .any(|w| w == b"SECRET-KEY-A"));

    // Wrong key fails closed.
    assert!(get_tenant_tls_cert(&db.app, &tid("alpha"), &wrong_ring)
        .await
        .is_err());

    // Subsequent ensure returns the existing cert without calling generate.
    let second = ensure_tenant_tls_cert(&db.app, &tid("alpha"), &ring, || {
        panic!("generate must not be called when cert already exists");
    })
    .await
    .unwrap();
    assert_eq!(second.cert_pem, created.cert_pem);
    assert_eq!(second.key_pem.as_str(), created.key_pem.as_str());
    assert_eq!(second.fingerprint256, created.fingerprint256);

    assert_eq!(
        get_tenant_tls_cert_fingerprint(&db.app, &tid("alpha"))
            .await
            .unwrap()
            .as_deref(),
        Some("AA:BB:CC")
    );
}

#[tokio::test]
async fn concurrent_ensure_tenant_tls_cert_race_converges_on_single_cert() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let ring = Arc::new(SecretKeyring::new("k1", &KEY_A).unwrap());
    let racers = 8usize;
    let barrier = Arc::new(Barrier::new(racers));
    let mut handles = Vec::with_capacity(racers);

    for i in 0..racers {
        let pool = db.app.clone();
        let ring = ring.clone();
        let barrier = barrier.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            ensure_tenant_tls_cert(&pool, &tid("race-tenant"), &ring, move || {
                Ok((
                    format!("-----BEGIN CERTIFICATE-----\nCERT-{i}\n-----END CERTIFICATE-----\n"),
                    format!("-----BEGIN PRIVATE KEY-----\nKEY-{i}\n-----END PRIVATE KEY-----\n"),
                    format!("FP:{i:02X}"),
                ))
            })
            .await
            .unwrap()
        }));
    }

    let mut results = Vec::with_capacity(racers);
    for h in handles {
        results.push(h.await.unwrap());
    }

    let winner = &results[0];
    for r in &results[1..] {
        assert_eq!(
            r.cert_pem, winner.cert_pem,
            "all racing routers must observe the exact same certificate"
        );
        assert_eq!(
            r.key_pem.as_str(),
            winner.key_pem.as_str(),
            "all racing routers must observe the exact same private key"
        );
        assert_eq!(
            r.fingerprint256, winner.fingerprint256,
            "all racing routers must observe the exact same fingerprint"
        );
    }

    let row_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tenant_tls_cert WHERE tenant_id = $1")
            .bind("race-tenant")
            .fetch_one(&db.app)
            .await
            .unwrap();
    assert_eq!(row_count, 1);
}

#[tokio::test]
async fn tenant_tls_cert_row_copied_to_another_tenant_fails_aad_check() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let ring = SecretKeyring::new("k1", &KEY_A).unwrap();
    ensure_tenant_tls_cert(&db.app, &tid("tenant-src"), &ring, || {
        Ok((
            "CERT-SRC".to_owned(),
            "KEY-SRC".to_owned(),
            "FP:SRC".to_owned(),
        ))
    })
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO tenant_tls_cert \
         (tenant_id, cert_pem, key_id, nonce, ciphertext, fingerprint256, created_at) \
         SELECT 'tenant-dst', cert_pem, key_id, nonce, ciphertext, fingerprint256, created_at \
         FROM tenant_tls_cert WHERE tenant_id = 'tenant-src'",
    )
    .execute(&db.app)
    .await
    .unwrap();

    assert!(
        get_tenant_tls_cert(&db.app, &tid("tenant-dst"), &ring)
            .await
            .is_err(),
        "copied cert row must fail AAD decryption under a different tenant_id"
    );
}

#[tokio::test]
async fn tenant_exists_reflects_provisioned_tenants() {
    let Some(db) = test_db(false).await else {
        return;
    };
    assert!(!tenant_exists(&db.app, &tid("unknown-tenant"))
        .await
        .unwrap());
    let _store = open(&db, "known-tenant").await;
    assert!(tenant_exists(&db.app, &tid("known-tenant")).await.unwrap());
    assert!(!tenant_exists(&db.app, &tid("still-unknown")).await.unwrap());
}
