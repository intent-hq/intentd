//! Unit tests for `transport::tls`: generate/persist/reload round-trip,
//! fingerprint format parity with the TS implementation, regeneration on
//! expired/corrupt input, and persisted file modes.

use std::path::Path;

use rcgen::{CertificateParams, KeyPair, PKCS_ECDSA_P256_SHA256};
use time::{Duration, OffsetDateTime};

use super::*;

/// A fresh RAII temp directory for `tag` under the system temp root. The
/// returned guard removes the dir on drop (including on panic); set
/// `INTENTD_TEST_KEEP_TMP` (non-empty) to keep it around for debugging.
fn unique_dir(tag: &str) -> tempfile::TempDir {
    let mut dir = tempfile::Builder::new()
        .prefix(&format!("intentd-tls-{tag}-"))
        .tempdir()
        .expect("create test temp dir");
    if std::env::var_os("INTENTD_TEST_KEEP_TMP").is_some_and(|v| !v.is_empty()) {
        dir.disable_cleanup(true);
    }
    dir
}

fn write_cert_with_validity(dir: &Path, not_before: OffsetDateTime, not_after: OffsetDateTime) {
    let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    params.not_before = not_before;
    params.not_after = not_after;
    let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let cert = params.self_signed(&key_pair).unwrap();
    std::fs::write(dir.join("ws-cert.pem"), cert.pem()).unwrap();
    std::fs::write(dir.join("ws-key.pem"), key_pair.serialize_pem()).unwrap();
}

#[test]
fn generate_persist_reload_roundtrip_same_fingerprint() {
    let dir = unique_dir("roundtrip");
    let generated = generate_new_cert(dir.path()).unwrap();

    assert!(dir.path().join("ws-cert.pem").exists());
    assert!(dir.path().join("ws-key.pem").exists());

    let loaded = load_existing_cert(dir.path()).expect("valid cert should load");
    assert_eq!(generated.fingerprint256, loaded.fingerprint256);
    assert_eq!(generated.cert, loaded.cert);
    assert_eq!(generated.key, loaded.key);
}

#[test]
fn fingerprint_is_32_uppercase_hex_pairs() {
    let dir = unique_dir("fpformat");
    let cert = generate_new_cert(dir.path()).unwrap();

    let parts: Vec<&str> = cert.fingerprint256.split(':').collect();
    assert_eq!(parts.len(), 32, "SHA-256 fingerprint must be 32 byte pairs");
    for part in parts {
        assert_eq!(part.len(), 2, "each pair must be two hex digits");
        for ch in part.chars() {
            assert!(
                ch.is_ascii_digit() || ('A'..='F').contains(&ch),
                "fingerprint must be UPPERCASE hex, got {ch:?}",
            );
        }
    }
}

#[test]
fn expired_cert_triggers_regeneration() {
    let dir = unique_dir("expired");
    let now = OffsetDateTime::now_utc();
    write_cert_with_validity(dir.path(), now - Duration::days(2), now - Duration::days(1));

    assert!(
        load_existing_cert(dir.path()).is_none(),
        "expired cert must be rejected",
    );

    let regenerated = generate_new_cert(dir.path()).unwrap();
    let loaded = load_existing_cert(dir.path()).expect("fresh cert should load");
    assert_eq!(regenerated.fingerprint256, loaded.fingerprint256);
}

#[test]
fn corrupt_cert_triggers_regeneration() {
    let dir = unique_dir("corrupt");
    std::fs::write(dir.path().join("ws-cert.pem"), b"not a real certificate").unwrap();
    std::fs::write(dir.path().join("ws-key.pem"), b"not a real key").unwrap();

    assert!(
        load_existing_cert(dir.path()).is_none(),
        "corrupt cert must be rejected",
    );
}

#[test]
fn san_includes_localhost_and_loopback() {
    let san = collect_san();
    assert!(san.contains(&"localhost".to_string()));
    assert!(san.contains(&"127.0.0.1".to_string()));
    assert!(san.contains(&"::1".to_string()));
}

#[cfg(unix)]
#[test]
fn persisted_file_modes_are_0644_and_0600() {
    use std::os::unix::fs::PermissionsExt;

    let dir = unique_dir("modes");
    generate_new_cert(dir.path()).unwrap();

    let cert_mode = std::fs::metadata(dir.path().join("ws-cert.pem"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    let key_mode = std::fs::metadata(dir.path().join("ws-key.pem"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(cert_mode, 0o644, "cert must be world-readable 0644");
    assert_eq!(key_mode, 0o600, "key must be owner-only 0600");
}

#[test]
fn ensure_caches_and_exposes_fingerprint() {
    // Clear cache before test to ensure isolation from parallel tests.
    clear_cert_cache();

    let dir = unique_dir("ensure");
    let cert = ensure_tls_certificate(dir.path()).unwrap();
    assert_eq!(cert_fingerprint(), Some(cert.fingerprint256.clone()));

    let again = ensure_tls_certificate(dir.path()).unwrap();
    assert_eq!(cert.fingerprint256, again.fingerprint256);

    // Clear cache after test to avoid polluting other tests.
    clear_cert_cache();
}

#[test]
fn generated_pem_parses_with_rustls_pemfile() {
    // Regression test for the WSS acceptor path (`ws.rs`): the rcgen-generated
    // cert/key PEM must remain parseable by `rustls_pemfile`, otherwise the
    // WSS listener cannot start in secure mode.
    let dir = unique_dir("rustlsparse");
    let generated = generate_new_cert(dir.path()).unwrap();

    let mut cert_reader: &[u8] = generated.cert.as_bytes();
    let certs: Vec<_> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<std::result::Result<_, _>>()
        .expect("generated cert PEM must parse");
    assert!(!certs.is_empty(), "cert PEM must contain a certificate");

    let mut key_reader: &[u8] = generated.key.as_bytes();
    let key = rustls_pemfile::private_key(&mut key_reader)
        .expect("generated key PEM must parse")
        .expect("key PEM must contain a private key");
    assert!(matches!(key, rustls::pki_types::PrivateKeyDer::Pkcs8(_)));
}

#[test]
fn stateless_load_or_generate_and_parse_tls_certificate() {
    let dir_a = unique_dir("stateless_a");
    let dir_b = unique_dir("stateless_b");
    let cert_a = load_or_generate_cert(dir_a.path()).unwrap();
    let cert_b = load_or_generate_cert(dir_b.path()).unwrap();
    assert_ne!(
        cert_a.fingerprint256, cert_b.fingerprint256,
        "stateless loader does not share the process-global cache"
    );
    let parsed = parse_tls_certificate(&cert_a.cert, &cert_a.key).unwrap();
    assert_eq!(parsed.fingerprint256, cert_a.fingerprint256);
    assert!(parse_tls_certificate("not a cert", &cert_a.key).is_err());
    assert!(parse_tls_certificate(&cert_a.cert, "not a key").is_err());
}

#[tokio::test]
async fn mtls_server_accepts_trusted_client_and_rejects_untrusted() {
    use rcgen::{
        BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, PKCS_ECDSA_P256_SHA256,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let make_ca = |cn: &str| {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, cn);
        let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
        let cert = params.self_signed(&key).unwrap();
        let issuer = Issuer::new(params, key);
        (cert, issuer)
    };
    let sign_leaf = |issuer: &Issuer<'_, KeyPair>, san: &str, role_uri: Option<&str>| {
        let mut params = CertificateParams::new(vec![san.to_owned()]).unwrap();
        if let Some(uri) = role_uri {
            params
                .subject_alt_names
                .push(rcgen::SanType::URI(uri.try_into().unwrap()));
        }
        let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
        let cert = params.signed_by(&key, issuer).unwrap();
        (cert.pem(), key.serialize_pem())
    };

    let (ca_cert, ca_issuer) = make_ca("Cluster CA");
    let (_other_ca_cert, other_ca_issuer) = make_ca("Rogue CA");
    let (server_cert, server_key) = sign_leaf(&ca_issuer, "localhost", Some(PEER_ROLE_SERVER_URI));
    let (router_cert, router_key) = sign_leaf(&ca_issuer, "router", Some(PEER_ROLE_ROUTER_URI));
    let (rogue_cert, rogue_key) = sign_leaf(&other_ca_issuer, "rogue", Some(PEER_ROLE_ROUTER_URI));

    let server_cfg =
        build_mtls_server_tls_config(&server_cert, &server_key, &ca_cert.pem()).unwrap();
    let client_cfg =
        build_internal_client_tls_config(&router_cert, &router_key, &ca_cert.pem()).unwrap();
    let rogue_cfg =
        build_internal_client_tls_config(&rogue_cert, &rogue_key, &ca_cert.pem()).unwrap();

    let acceptor = tokio_rustls::TlsAcceptor::from(server_cfg);
    let (a, b) = tokio::io::duplex(4096);
    let server_task = tokio::spawn({
        let acceptor = acceptor.clone();
        async move {
            let mut tls = acceptor.accept(a).await.unwrap();
            tls.write_all(b"ok").await.unwrap();
            tls.shutdown().await.unwrap();
        }
    });
    let connector = tokio_rustls::TlsConnector::from(client_cfg);
    let name = rustls_pki_types::ServerName::try_from("localhost").unwrap();
    let mut tls = connector.connect(name.clone(), b).await.unwrap();
    let mut buf = Vec::new();
    tls.read_to_end(&mut buf).await.unwrap();
    server_task.await.unwrap();
    assert_eq!(buf, b"ok");

    // Rogue client signed by another CA is rejected by the mTLS server.
    let (a2, b2) = tokio::io::duplex(4096);
    let server_task = tokio::spawn(async move { acceptor.accept(a2).await });
    let rogue_connector = tokio_rustls::TlsConnector::from(rogue_cfg);
    let client_res = rogue_connector.connect(name, b2).await;
    let server_res = server_task.await.unwrap();
    assert!(
        server_res.is_err() || client_res.is_err(),
        "rogue client cert must be rejected"
    );
}

#[tokio::test]
async fn unlabelled_ca_signed_cert_refused_on_internal_port() {
    use rcgen::{
        BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, PKCS_ECDSA_P256_SHA256,
    };

    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "Cluster CA");
    let ca_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = Issuer::new(ca_params, ca_key);

    let srv_params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let srv_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let srv_cert = srv_params.signed_by(&srv_key, &ca_issuer).unwrap();

    // CA-signed client cert with NO urn:intent:peer:* role SAN must be refused.
    let unlabelled_params = CertificateParams::new(vec!["unlabelled".to_owned()]).unwrap();
    let unlabelled_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let unlabelled_cert = unlabelled_params
        .signed_by(&unlabelled_key, &ca_issuer)
        .unwrap();

    let server_cfg =
        build_mtls_server_tls_config(&srv_cert.pem(), &srv_key.serialize_pem(), &ca_cert.pem())
            .unwrap();
    let client_cfg = build_internal_client_tls_config(
        &unlabelled_cert.pem(),
        &unlabelled_key.serialize_pem(),
        &ca_cert.pem(),
    )
    .unwrap();

    let acceptor = tokio_rustls::TlsAcceptor::from(server_cfg);
    let (a, b) = tokio::io::duplex(4096);
    let server_task = tokio::spawn(async move { acceptor.accept(a).await });
    let connector = tokio_rustls::TlsConnector::from(client_cfg);
    let name = rustls_pki_types::ServerName::try_from("localhost").unwrap();
    let client_res = connector.connect(name, b).await;
    let server_res = server_task.await.unwrap();
    assert!(
        server_res.is_err() || client_res.is_err(),
        "CA-signed client cert without a positive role SAN must be refused"
    );

    // Dual-role cert (carrying BOTH router and server SANs) must also be refused.
    let mut dual_params = CertificateParams::new(vec!["dual".to_owned()]).unwrap();
    dual_params.subject_alt_names.push(rcgen::SanType::URI(
        PEER_ROLE_ROUTER_URI.try_into().unwrap(),
    ));
    dual_params.subject_alt_names.push(rcgen::SanType::URI(
        PEER_ROLE_SERVER_URI.try_into().unwrap(),
    ));
    let dual_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let dual_cert = dual_params.signed_by(&dual_key, &ca_issuer).unwrap();
    assert_eq!(classify_internal_peer_cert_pem(&dual_cert.pem()), None);

    // Dual-CA reverse isolation: router cert signed by peer CA is rejected.
    let mut peer_ca_params = CertificateParams::default();
    peer_ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let peer_ca_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let peer_ca_cert = peer_ca_params.self_signed(&peer_ca_key).unwrap();
    let peer_ca_issuer = Issuer::new(peer_ca_params, peer_ca_key);

    let mut wrong_router_params = CertificateParams::new(vec!["router".to_owned()]).unwrap();
    wrong_router_params
        .subject_alt_names
        .push(rcgen::SanType::URI(
            PEER_ROLE_ROUTER_URI.try_into().unwrap(),
        ));
    let wrong_router_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let wrong_router_cert = wrong_router_params
        .signed_by(&wrong_router_key, &peer_ca_issuer)
        .unwrap();

    let dual_ca_server = build_mtls_server_tls_config_with_peer_ca(
        &srv_cert.pem(),
        &srv_key.serialize_pem(),
        &ca_cert.pem(),
        Some(&peer_ca_cert.pem()),
    )
    .unwrap();
    let wrong_router_cfg = build_internal_client_tls_config(
        &wrong_router_cert.pem(),
        &wrong_router_key.serialize_pem(),
        &ca_cert.pem(),
    )
    .unwrap();
    let acceptor2 = tokio_rustls::TlsAcceptor::from(dual_ca_server);
    let (a2, b2) = tokio::io::duplex(4096);
    let srv_task2 = tokio::spawn(async move { acceptor2.accept(a2).await });
    let conn2 = tokio_rustls::TlsConnector::from(wrong_router_cfg);
    let name2 = rustls_pki_types::ServerName::try_from("localhost").unwrap();
    let cli_res2 = conn2.connect(name2, b2).await;
    let srv_res2 = srv_task2.await.unwrap();
    assert!(
        srv_res2.is_err() || cli_res2.is_err(),
        "router cert signed by peer CA must be refused when INTENTD_SERVER_PEER_CA is set"
    );
}
