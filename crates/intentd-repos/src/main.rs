//! `intentd-repos` binary entry point (Postgres feature only).
//!
//! ```text
//! intentd-repos serve      # run the internal HTTP/2 mTLS service (default)
//! intentd-repos --version  # print version and embedded build commit
//! ```

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use intent_repo_engine::{EngineConfig, PostgresRefStore, RepoEngine};
use intentd_repos::api::{serve_internal_h2, ReposApiState, ReposBackend};
use intentd_repos::backend::{BackendReadyCheck, EngineBackend};
use intentd_repos::config::{secret_vars, ReposConfig, StorageConfig};
use intentd_repos::error::ApiError;
use intentd_repos::health::{serve_health, ReadyProbe};
use intentd_repos::jobs::{MaintenanceConfig, MaintenanceRunner};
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

fn resolve_pre_receive_bin(configured: Option<&PathBuf>) -> Result<PathBuf, String> {
    if let Some(path) = configured {
        return Ok(path.clone());
    }
    let exe = std::env::current_exe().map_err(|e| format!("locate current executable: {e}"))?;
    let sibling = exe
        .parent()
        .map(|dir| dir.join("intent-repo-pre-receive"))
        .ok_or_else(|| "cannot resolve sibling intent-repo-pre-receive binary".to_owned())?;
    Ok(sibling)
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

    let pre_receive_bin = resolve_pre_receive_bin(cfg.pre_receive_bin.as_ref())?;

    let pool = intent_store::postgres::connect(cfg.postgres_url.as_str(), POOL_CONNECTIONS)
        .await
        .map_err(|e| format!("connect to postgres: {e}"))?;
    intent_store::postgres::check_schema(&pool)
        .await
        .map_err(|e| format!("postgres schema check failed: {e}"))?;

    let object_store: Arc<dyn intent_object_store::ObjectStore> = match &cfg.storage {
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

    if cfg.limits.egress_allowlist.is_empty() {
        tracing::info!(
            "no egress allowlist configured ({} unset); blocking all private, loopback, link-local, and cloud metadata clone targets",
            intent_git::egress_proxy::EGRESS_ALLOWLIST_ENV,
        );
    } else {
        tracing::info!(
            entries = cfg.limits.egress_allowlist.len(),
            "egress allowlist configured via {} for self-hosted tenants (cloud tenants always enforce an empty allowlist; cloud metadata endpoints remain blocked)",
            intent_git::egress_proxy::EGRESS_ALLOWLIST_ENV,
        );
    }

    let max_cached_tenant_kinds: usize = 16_384;
    let placement_pool = pool.clone();
    let operator_allowlist = cfg.limits.egress_allowlist.clone();
    let kind_cache: Arc<
        std::sync::RwLock<std::collections::HashMap<String, intent_store::postgres::PlacementKind>>,
    > = Arc::new(std::sync::RwLock::new(std::collections::HashMap::new()));
    let tenant_egress_policy: intent_repo_engine::TenantEgressPolicyResolver = Arc::new(
        move |tenant| {
            let pool = placement_pool.clone();
            let allowlist = operator_allowlist.clone();
            let cache = Arc::clone(&kind_cache);
            let tenant_str = tenant.as_str().to_owned();
            Box::pin(async move {
                if allowlist.is_empty() {
                    return intent_git::egress_proxy::EgressPolicy::restricted_default();
                }
                let cached = cache
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(&tenant_str)
                    .copied();
                if let Some(kind) = cached {
                    return match kind {
                        intent_store::postgres::PlacementKind::Cloud => {
                            intent_git::egress_proxy::EgressPolicy::restricted_default()
                        }
                        intent_store::postgres::PlacementKind::Static => {
                            intent_git::egress_proxy::EgressPolicy::restricted_with_allowlist(
                                allowlist,
                            )
                        }
                    };
                }
                let Ok(store_tenant) = intent_store::postgres::TenantId::new(&tenant_str) else {
                    return intent_git::egress_proxy::EgressPolicy::restricted_default();
                };
                match intent_store::postgres::tenant_placement_kind(&pool, &store_tenant).await {
                    Ok(Some(kind)) => {
                        let mut guard = cache
                            .write()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if guard.len() < max_cached_tenant_kinds {
                            guard.insert(tenant_str, kind);
                        }
                        match kind {
                            intent_store::postgres::PlacementKind::Cloud => {
                                intent_git::egress_proxy::EgressPolicy::restricted_default()
                            }
                            intent_store::postgres::PlacementKind::Static => {
                                intent_git::egress_proxy::EgressPolicy::restricted_with_allowlist(
                                    allowlist,
                                )
                            }
                        }
                    }
                    Ok(None) => {
                        intent_git::egress_proxy::EgressPolicy::restricted_with_allowlist(allowlist)
                    }
                    Err(error) => {
                        tracing::warn!(
                            tenant = %tenant_str,
                            %error,
                            "tenant_placement lookup failed; failing closed to empty egress allowlist"
                        );
                        intent_git::egress_proxy::EgressPolicy::restricted_default()
                    }
                }
            })
        },
    );

    let repo_store = intent_store::postgres::RepositoryStore::new(pool);
    let ping_store = repo_store.clone();
    let ready_check: BackendReadyCheck = Arc::new(move || {
        let store = ping_store.clone();
        Box::pin(async move {
            store
                .ping()
                .await
                .map_err(|e| ApiError::RepositoryUnavailable(e.to_string()))
        })
    });

    let mut engine_cfg = EngineConfig::new(cfg.cache_dir.clone(), pre_receive_bin);
    engine_cfg.cache_budget_bytes = cfg.cache_budget_bytes;
    engine_cfg.clone_timeout = cfg.limits.clone_timeout;
    engine_cfg.forge_timeout = cfg.limits.forge_timeout;
    engine_cfg.max_repos_per_tenant = Some(cfg.limits.max_repos_per_tenant);
    engine_cfg.max_bytes_per_tenant = Some(cfg.limits.max_tenant_bytes);
    engine_cfg.egress_policy = intent_git::egress_proxy::EgressPolicy::restricted_with_allowlist(
        cfg.limits.egress_allowlist.clone(),
    );
    engine_cfg.tenant_egress_policy = Some(Arc::clone(&tenant_egress_policy));

    let ref_store = Arc::new(PostgresRefStore::new(repo_store));
    let engine = Arc::new(
        RepoEngine::new(ref_store, engine_cfg)
            .map_err(|e| format!("init repository engine: {e}"))?,
    );
    let backend: Arc<dyn ReposBackend> = Arc::new(EngineBackend::new(
        Arc::clone(&engine),
        Arc::clone(&object_store),
        cfg.limits.clone(),
        Some(ready_check),
    ));

    let metrics = Arc::new(ReposMetrics::new());
    let maintenance = Arc::new(MaintenanceRunner::new(
        Arc::clone(&engine),
        Arc::clone(&object_store),
        Arc::clone(&metrics),
        MaintenanceConfig::default(),
    ));
    let state = Arc::new(
        ReposApiState::new(
            Arc::clone(&backend),
            cfg.limits.clone(),
            Arc::clone(&metrics),
        )
        .with_tenant_egress_policy(tenant_egress_policy),
    );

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
    let mut health_rx = shutdown_rx.clone();
    let mut maint_rx = shutdown_rx;
    tokio::join!(
        serve_internal_h2(api_listener, tls, state, async move {
            let _ = api_rx.wait_for(|v| *v).await;
        }),
        serve_health(health_listener, ready, metrics, async move {
            let _ = health_rx.wait_for(|v| *v).await;
        }),
        maintenance.serve(async move {
            let _ = maint_rx.wait_for(|v| *v).await;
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
