//! `intentd-repos` binary entry point (Postgres feature only).
//!
//! ```text
//! intentd-repos serve      # run the internal HTTP/2 mTLS service (default)
//! intentd-repos --version  # print version and embedded build commit
//! ```

use std::process::ExitCode;
use std::sync::Arc;

use intentd_repos::api::{serve_internal_h2, ReposApiState};
use intentd_repos::config::{secret_vars, ReposConfig, StorageConfig};
use intentd_repos::health::{serve_health, ReadyProbe};
use intentd_repos::metrics::ReposMetrics;
use intentd_repos::tls::repos_tls_config;
use tokio::net::TcpListener;

const POOL_CONNECTIONS: u32 = 32;

enum Command {
    Serve,
    Version,
}

fn parse_args() -> Result<Command, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        [] | ["serve"] => Ok(Command::Serve),
        ["--version" | "-V"] => Ok(Command::Version),
        _ => Err("usage: intentd-repos [serve | --version]".into()),
    }
}

fn harden_process() -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        nix::sys::prctl::set_dumpable(false)
            .map_err(|e| format!("prctl(PR_SET_DUMPABLE, 0): {e}"))?;
    }
    Ok(())
}

fn main() -> ExitCode {
    if let Err(error) = harden_process() {
        eprintln!("intentd-repos: {error}");
        return ExitCode::FAILURE;
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let command = match parse_args() {
        Ok(Command::Version) => {
            println!(
                "intentd-repos {} ({})",
                env!("CARGO_PKG_VERSION"),
                option_env!("INTENTD_EMBEDDED_BUILD_COMMIT").unwrap_or("unknown commit")
            );
            return ExitCode::SUCCESS;
        }
        Ok(command) => command,
        Err(usage) => {
            eprintln!("{usage}");
            return ExitCode::from(2);
        }
    };

    // Read configuration while single-threaded, then scrub secret env vars so
    // git subprocesses and later reads never see them.
    let cfg = ReposConfig::from_env(|k| std::env::var(k).ok());
    for var in secret_vars() {
        std::env::remove_var(var);
    }
    let cfg = match cfg {
        Ok(cfg) => cfg,
        Err(error) => {
            tracing::error!(%error, "invalid intentd-repos configuration");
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

    match command {
        Command::Serve => match runtime.block_on(serve(cfg)) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                tracing::error!(%error, "intentd-repos failed");
                ExitCode::FAILURE
            }
        },
        Command::Version => unreachable!(),
    }
}

async fn serve(cfg: ReposConfig) -> Result<(), String> {
    let cert_pem = std::fs::read_to_string(&cfg.tls_cert)
        .map_err(|e| format!("read {}: {e}", cfg.tls_cert.display()))?;
    let key_pem = zeroize::Zeroizing::new(
        std::fs::read_to_string(&cfg.tls_key)
            .map_err(|e| format!("read {}: {e}", cfg.tls_key.display()))?,
    );
    let ca_pem = std::fs::read_to_string(&cfg.tls_ca)
        .map_err(|e| format!("read {}: {e}", cfg.tls_ca.display()))?;
    let tls = repos_tls_config(&cert_pem, &key_pem, &ca_pem)?;
    drop(key_pem);

    let pool = intent_store::postgres::connect(cfg.postgres_url.as_str(), POOL_CONNECTIONS)
        .await
        .map_err(|e| format!("connect to postgres: {e}"))?;
    intent_store::postgres::check_schema(&pool)
        .await
        .map_err(|e| format!("postgres schema check failed: {e}"))?;

    let _object_store: Arc<dyn intent_object_store::ObjectStore> = match &cfg.storage {
        StorageConfig::S3 {
            config,
            kms_key_arn,
        } => {
            if kms_key_arn.is_some() {
                tracing::info!("KMS key ARN configured (bucket default SSE-KMS enforced)");
            }
            let store = intent_object_store::S3ObjectStore::new((**config).clone())
                .await
                .map_err(|e| format!("init S3 object store: {e}"))?;
            Arc::new(store)
        }
        StorageConfig::Fs { root } => {
            let store = intent_object_store::FsObjectStore::new(root.clone());
            Arc::new(store)
        }
    };

    // Placeholder backend until R5 (`intent-repo-engine`) merges on main.
    let backend: Arc<dyn intentd_repos::api::ReposBackend> = Arc::new(PendingEngineBackend {
        repo_store: intent_store::postgres::RepositoryStore::new(pool),
    });

    let metrics = Arc::new(ReposMetrics::new());
    let state = Arc::new(ReposApiState::new(
        Arc::clone(&backend),
        cfg.limits.clone(),
        Arc::clone(&metrics),
    ));

    let api_listener = TcpListener::bind(cfg.listen)
        .await
        .map_err(|e| format!("bind internal listener {}: {e}", cfg.listen))?;
    let health_listener = TcpListener::bind(cfg.health_listen)
        .await
        .map_err(|e| format!("bind health listener {}: {e}", cfg.health_listen))?;

    tracing::info!(
        listen = %cfg.listen,
        health_listen = %cfg.health_listen,
        cache_dir = %cfg.cache_dir.display(),
        "intentd-repos listening"
    );

    let ready_backend = Arc::clone(&backend);
    let ready: ReadyProbe = Arc::new(move || {
        let b = Arc::clone(&ready_backend);
        Box::pin(async move { b.ready().await.is_ok() })
    });

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let sig_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        tracing::info!("shutdown signal received; draining intentd-repos");
        sig_tx.send_replace(true);
    });

    let mut api_rx = shutdown_rx.clone();
    let mut health_rx = shutdown_rx;
    tokio::join!(
        serve_internal_h2(api_listener, tls, state, async move {
            let _ = api_rx.wait_for(|v| *v).await;
        }),
        serve_health(health_listener, ready, metrics, async move {
            let _ = health_rx.wait_for(|v| *v).await;
        }),
    );

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            let _ = sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

struct PendingEngineBackend {
    repo_store: intent_store::postgres::RepositoryStore,
}

#[async_trait::async_trait]
impl intentd_repos::api::ReposBackend for PendingEngineBackend {
    async fn ensure(
        &self,
        _tenant: &intent_object_store::TenantId,
        _req: intentd_repos::api::EnsureApiRequest,
    ) -> Result<intentd_repos::api::EnsureApiResponse, intentd_repos::error::ApiError> {
        Err(intentd_repos::error::ApiError::Internal(
            "engine backend pending R5 merge".into(),
        ))
    }

    async fn fetch(
        &self,
        _tenant: &intent_object_store::TenantId,
        _repo_id: &str,
        _req: intentd_repos::api::FetchApiRequest,
    ) -> Result<intentd_repos::api::FetchApiResponse, intentd_repos::error::ApiError> {
        Err(intentd_repos::error::ApiError::Internal(
            "engine backend pending R5 merge".into(),
        ))
    }

    async fn verify_repo_access(
        &self,
        tenant: &intent_object_store::TenantId,
        repo_id: &str,
    ) -> Result<(), intentd_repos::error::ApiError> {
        let pg_tenant = intent_store::postgres::TenantId::new(tenant.as_str())
            .map_err(|e| intentd_repos::error::ApiError::InvalidInput(e.to_string()))?;
        let found = self
            .repo_store
            .get_repository(&pg_tenant, repo_id)
            .await
            .map_err(|e| intentd_repos::error::ApiError::RepositoryUnavailable(e.to_string()))?;
        if found.is_none() {
            return Err(intentd_repos::error::ApiError::NotFound(format!(
                "repository {repo_id} not found"
            )));
        }
        Ok(())
    }

    async fn upload_pack(
        &self,
        _tenant: &intent_object_store::TenantId,
        _repo_id: &str,
        _req: intentd_repos::api::UploadPackHeader,
        _stdin: intentd_repos::api::BoxAsyncRead,
        _stdout: intentd_repos::api::BoxAsyncWrite,
    ) -> Result<(), intentd_repos::error::ApiError> {
        Err(intentd_repos::error::ApiError::Internal(
            "engine backend pending R5 merge".into(),
        ))
    }

    async fn receive_pack(
        &self,
        _tenant: &intent_object_store::TenantId,
        _repo_id: &str,
        _req: intentd_repos::api::ReceivePackHeader,
        _stdin: intentd_repos::api::BoxAsyncRead,
        _stdout: intentd_repos::api::BoxAsyncWrite,
    ) -> Result<(), intentd_repos::error::ApiError> {
        Err(intentd_repos::error::ApiError::Internal(
            "engine backend pending R5 merge".into(),
        ))
    }

    async fn list_refs(
        &self,
        _tenant: &intent_object_store::TenantId,
        _repo_id: &str,
        _prefix: Option<&str>,
    ) -> Result<Vec<intentd_repos::api::RefEntry>, intentd_repos::error::ApiError> {
        Err(intentd_repos::error::ApiError::Internal(
            "engine backend pending R5 merge".into(),
        ))
    }

    async fn update_refs(
        &self,
        _tenant: &intent_object_store::TenantId,
        _repo_id: &str,
        _req: intentd_repos::api::UpdateRefsRequest,
    ) -> Result<(), intentd_repos::error::ApiError> {
        Err(intentd_repos::error::ApiError::Internal(
            "engine backend pending R5 merge".into(),
        ))
    }

    async fn push_to_forge(
        &self,
        _tenant: &intent_object_store::TenantId,
        _repo_id: &str,
        _req: intentd_repos::api::PushToForgeApiRequest,
    ) -> Result<intentd_repos::api::PushToForgeApiResponse, intentd_repos::error::ApiError> {
        Err(intentd_repos::error::ApiError::Internal(
            "engine backend pending R5 merge".into(),
        ))
    }

    async fn delete_refs_by_prefix(
        &self,
        _tenant: &intent_object_store::TenantId,
        _repo_id: &str,
        _prefix: &str,
        _tenant_lease_epoch: i64,
    ) -> Result<u64, intentd_repos::error::ApiError> {
        Err(intentd_repos::error::ApiError::Internal(
            "engine backend pending R5 merge".into(),
        ))
    }

    async fn ready(&self) -> Result<(), intentd_repos::error::ApiError> {
        self.repo_store
            .ping()
            .await
            .map_err(|e| intentd_repos::error::ApiError::RepositoryUnavailable(e.to_string()))
    }
}
