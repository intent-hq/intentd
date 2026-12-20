//! `intentd-router` binary entry point (Postgres feature only).

use std::process::ExitCode;
use std::sync::Arc;

use intentd_router::{
    harden_process, keyring_from_env, Router, RouterConfig, KEY_ENV, POSTGRES_URL_ENV,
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

    let router = Router::start(pool, keyring, config)
        .await
        .map_err(|e| format!("router start: {e}"))?;
    tracing::info!(port = router.port(), "intentd-router listening");

    shutdown.await;
    tracing::info!("intentd-router shutting down");
    router.stop().await;
    Ok(())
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
