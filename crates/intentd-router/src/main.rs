//! `intentd-router` binary entry point (Postgres feature only).

use std::process::ExitCode;
use std::sync::Arc;

use intent_cloud_auth::{
    run_revocation_feed, FeedConfig, InternalAccountsClient, SharedRevocations,
};
use intentd_router::{
    harden_process, keyring_from_env, CloudAuth, CloudCert, CloudSettings, InternalHopTls,
    KeySource, NatsSettings, Router, RouterConfig, KEY_ENV, POSTGRES_URL_ENV,
};

const POOL_CONNECTIONS: u32 = 16;

fn main() -> ExitCode {
    intent_transport::init_build_commit(option_env!("INTENTD_EMBEDDED_BUILD_COMMIT"));

    if matches!(std::env::args().nth(1).as_deref(), Some("--version" | "-V")) {
        println!(
            "intentd-router {} ({})",
            env!("CARGO_PKG_VERSION"),
            intent_transport::build_commit().unwrap_or("unknown commit")
        );
        return ExitCode::SUCCESS;
    }

    if let Err(error) = harden_process() {
        eprintln!("intentd-router: {error}");
        return ExitCode::FAILURE;
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli_insecure_internal = std::env::args().any(|a| a == "--insecure-internal");

    // Read and clear secrets while single-threaded.
    let url = std::env::var(POSTGRES_URL_ENV);
    std::env::remove_var(POSTGRES_URL_ENV);
    let keyring = keyring_from_env(|name| std::env::var(name).ok());
    std::env::remove_var(KEY_ENV);

    let Ok(url) = url else {
        tracing::error!("{POSTGRES_URL_ENV} is unset");
        return ExitCode::FAILURE;
    };
    let keyring = match keyring {
        Ok(k) => Arc::new(k),
        Err(error) => {
            tracing::error!(%error, "tenant TLS keyring");
            return ExitCode::FAILURE;
        }
    };
    let config =
        match RouterConfig::from_env(|name| std::env::var(name).ok(), cli_insecure_internal) {
            Ok(c) => c,
            Err(error) => {
                tracing::error!(%error, "router configuration");
                return ExitCode::FAILURE;
            }
        };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(error) => {
            tracing::error!(%error, "could not start async runtime");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run(url, keyring, config)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "intentd-router failed");
            ExitCode::FAILURE
        }
    }
}

async fn run(
    url: String,
    keyring: Arc<intent_store::postgres::SecretKeyring>,
    config: RouterConfig,
) -> Result<(), String> {
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    let pool = tokio::select! {
        pool = intent_store::postgres::connect(&url, POOL_CONNECTIONS) => {
            pool.map_err(|e| format!("postgres connect: {e}"))?
        }
        () = &mut shutdown => {
            tracing::info!("stopped before connecting");
            return Ok(());
        }
    };

    let cloud = match &config.cloud {
        Some(settings) => Some(start_cloud(settings, &config.internal_tls).await?),
        None => None,
    };
    let router = Router::start_with_cloud(
        pool,
        keyring,
        config,
        cloud.as_ref().map(|(auth, _)| Arc::clone(auth)),
    )
    .await
    .map_err(|e| format!("router start: {e}"))?;
    tracing::info!(port = router.port(), "intentd-router listening");

    shutdown.await;
    tracing::info!("intentd-router shutting down");
    if let Some((_, stop_feed)) = cloud {
        let _ = stop_feed.send(());
    }
    router.stop().await;
    Ok(())
}

/// Builds the cloud auth (keys from the account API's internal listener,
/// the wildcard certificate) and starts the revocation feed, which runs
/// until the returned sender fires.
async fn start_cloud(
    settings: &CloudSettings,
    internal_tls: &InternalHopTls,
) -> Result<(Arc<CloudAuth>, tokio::sync::oneshot::Sender<()>), String> {
    let tls = match internal_tls {
        InternalHopTls::Mtls {
            client_cert_pem,
            client_key_pem,
            server_ca_pem,
            ..
        } => (*intent_transport::build_internal_client_tls_config(
            client_cert_pem,
            client_key_pem,
            server_ca_pem,
        )
        .map_err(|e| format!("account API client certificate: {e}"))?)
        .clone(),
        InternalHopTls::Insecure => insecure_dev_client_tls(),
    };
    let accounts = Arc::new(
        InternalAccountsClient::new(&settings.accounts_url, tls).map_err(|e| e.to_string())?,
    );
    let cert = CloudCert::from_files(settings.cert_path.clone(), settings.key_path.clone())
        .map_err(|e| e.to_string())?;
    let source = Arc::clone(&accounts);
    let key_source: KeySource = Arc::new(move || {
        let source = Arc::clone(&source);
        Box::pin(async move { source.jwks().await.map_err(|e| e.to_string()) })
    });
    let revocations = SharedRevocations::new();
    let auth = Arc::new(CloudAuth::new(
        &settings.domain,
        &settings.issuer,
        cert,
        key_source,
        revocations.clone(),
    ));
    if !auth.refresh_keys().await {
        tracing::warn!(
            "cloud signing keys not loaded yet: cloud upgrades answer 503 until they are"
        );
    }
    let nats = if let Some(nats) = &settings.nats {
        Some(connect_nats(nats).await?)
    } else {
        tracing::warn!(
            "no NATS for revocations: open cloud connections close within the catch-up interval"
        );
        None
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let notify = Arc::clone(&auth);
    tokio::spawn(run_revocation_feed(
        nats,
        accounts,
        revocations,
        FeedConfig::default(),
        move |event| notify.notify_revoked(event),
        async move {
            let _ = stopped.await;
        },
    ));
    tracing::info!(domain = settings.domain, "cloud tenant hosts enabled");
    Ok((auth, stop))
}

/// With `--insecure-internal` (loopback only) the account API URL is a
/// loopback `http://` one, so no certificate is presented.
fn insecure_dev_client_tls() -> rustls::ClientConfig {
    rustls::ClientConfig::builder_with_provider(Arc::new(intent_transport::ring_crypto_provider()))
        .with_safe_default_protocol_versions()
        .expect("ring supports the default protocol versions")
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth()
}

async fn connect_nats(nats: &NatsSettings) -> Result<async_nats::Client, String> {
    let options = match &nats.creds {
        Some(path) => async_nats::ConnectOptions::with_credentials_file(path)
            .await
            .map_err(|e| format!("NATS credentials {}: {e}", path.display()))?,
        None => async_nats::ConnectOptions::new(),
    };
    options
        .name("intentd-router revocations")
        .retry_on_initial_connect()
        .require_tls(nats.require_tls)
        .connect(nats.servers.as_slice())
        .await
        .map_err(|e| format!("NATS connect: {e}"))
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
