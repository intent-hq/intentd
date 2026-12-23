//! `intentd-accounts` binary entry point (Postgres feature only).
//!
//! ```text
//! intentd-accounts serve               # the account API (default)
//! intentd-accounts migrate             # run the account database migrations
//! intentd-accounts disable-user <id>   # disable a user, revoking every session
//! intentd-accounts --version           # or -V: the version and build commit
//! ```
//!
//! Settings come from the environment; see `intent_accounts::env`. `serve`
//! creates the first signing key if there is none, then runs a key
//! rotation step every five minutes. With `INTENTD_ACCOUNTS_NATS_URL` set it
//! also publishes revocations from the outbox (`intent_accounts::revocations`).

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::sync::Arc;

use intent_accounts::env::{
    secret_vars, InternalSettings, NatsSettings, ServeSettings, DATABASE_URL_ENV, INTERNAL_CA_ENV,
    INTERNAL_CERT_ENV, INTERNAL_KEY_ENV, INTERNAL_LISTEN_ENV, NATS_CREDS_ENV, NATS_URL_ENV,
    TENANT_DATABASE_URL_ENV,
};
use intent_accounts::keys::Keyring;
use intent_accounts::provisioning::StoreProvisioner;
use intent_accounts::{
    AccountService, AccountsConfig, GithubClient, GithubEndpoints, GoogleClient, GoogleEndpoints,
    Provider, ProviderClient, SystemClock,
};

const POOL_CONNECTIONS: u32 = 16;
/// How often `serve` runs a signing-key rotation step. Steps are due days
/// apart; this only bounds how late one runs.
const ROTATE_EVERY: std::time::Duration = std::time::Duration::from_secs(300);

enum Command {
    Serve,
    Version,
    Migrate,
    DisableUser(String),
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
        ["migrate"] => Ok(Command::Migrate),
        ["disable-user", id] => Ok(Command::DisableUser((*id).to_owned())),
        _ => Err(
            "usage: intentd-accounts [serve | migrate | disable-user <user id> | --version]".into(),
        ),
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
        eprintln!("intentd-accounts: {error}");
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
                "intentd-accounts {} ({})",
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

    // Read every secret while single-threaded, then remove it from the
    // environment, so child processes and later env reads never see it. The
    // kernel's copy (/proc/<pid>/environ) keeps the original values;
    // PR_SET_DUMPABLE=0 above keeps same-uid processes out of it (root and
    // CAP_SYS_PTRACE can still read it).
    let get = |name: &str| std::env::var(name).ok();
    let url = get(DATABASE_URL_ENV);
    let settings = matches!(command, Command::Serve).then(|| ServeSettings::from_env(get));
    for var in secret_vars() {
        std::env::remove_var(var);
    }
    let Some(url) = url else {
        tracing::error!("{DATABASE_URL_ENV} is unset");
        return ExitCode::FAILURE;
    };
    let settings = match settings.transpose() {
        Ok(settings) => settings,
        Err(error) => {
            tracing::error!(%error, "account API settings");
            return ExitCode::FAILURE;
        }
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            tracing::error!(%error, "could not start the async runtime");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(command, &url, settings)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "intentd-accounts failed");
            ExitCode::FAILURE
        }
    }
}

async fn run(command: Command, url: &str, settings: Option<ServeSettings>) -> Result<(), String> {
    // Use the store's URL parser so PlanetScale's `sslrootcert=system` maps
    // to sqlx's bundled webpki roots (with `sslmode=verify-full` enforced)
    // instead of trying to open a local file literally named `system`.
    let options = intent_store::postgres::connect_options(url)
        .map_err(|e| format!("connect to the account database: {e}"))?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(POOL_CONNECTIONS)
        .acquire_timeout(std::time::Duration::from_secs(10))
        .connect_with(options)
        .await
        .map_err(|e| format!("connect to the account database: {e}"))?;
    match command {
        Command::Migrate => intent_accounts::migrate(&pool)
            .await
            .map_err(|e| e.to_string()),
        Command::DisableUser(id) => {
            let service = AccountService::new(
                pool,
                AccountsConfig::new(
                    url::Url::parse(intent_accounts::env::DEFAULT_PUBLIC_URL).expect("url"),
                ),
                BTreeMap::new(),
                Arc::new(SystemClock),
                // Disabling signs nothing.
                Keyring::random("unused"),
            );
            service.disable_user(&id).await.map_err(|e| e.to_string())
        }
        Command::Serve => serve(pool, settings.expect("serve has settings")).await,
        Command::Version => unreachable!("main prints the version before connecting"),
    }
}

async fn serve(pool: sqlx::PgPool, settings: ServeSettings) -> Result<(), String> {
    intent_accounts::check_migrated(&pool)
        .await
        .map_err(|e| e.to_string())?;
    if settings.config.public_url.scheme() != "https" {
        tracing::warn!(
            public_url = %settings.config.public_url,
            "the public URL is plain http on loopback: a development setting, not for production"
        );
    }
    let mut providers: BTreeMap<Provider, Arc<dyn ProviderClient>> = BTreeMap::new();
    for (provider, app) in settings.providers {
        let client: Arc<dyn ProviderClient> = match provider {
            Provider::Github => Arc::new(
                GithubClient::new(app, GithubEndpoints::default()).map_err(|e| e.to_string())?,
            ),
            Provider::Google => Arc::new(
                GoogleClient::new(app, GoogleEndpoints::default()).map_err(|e| e.to_string())?,
            ),
        };
        providers.insert(provider, client);
    }
    let keyring = settings.keys.load()?;
    let service = Arc::new(AccountService::new(
        pool,
        settings.config,
        providers,
        Arc::new(SystemClock),
        keyring,
    ));
    // A signing key exists before the first request.
    service
        .rotate_keys()
        .await
        .map_err(|e| format!("signing keys: {e}"))?;
    let rotation = {
        let service = Arc::clone(&service);
        tokio::spawn(async move {
            let mut every = tokio::time::interval(ROTATE_EVERY);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            every.tick().await;
            loop {
                every.tick().await;
                if let Err(error) = service.rotate_keys().await {
                    tracing::error!(%error, "signing-key rotation failed; retrying later");
                }
            }
        })
    };
    let publisher = if let Some(nats) = &settings.nats {
        let client = connect_nats(nats).await?;
        Some(tokio::spawn(
            intent_accounts::revocations::run_outbox_publisher(Arc::clone(&service), client),
        ))
    } else {
        tracing::warn!(
            "{NATS_URL_ENV} is unset: revocations are recorded for catch-up but not \
             published, so open tenant connections do not close at once"
        );
        None
    };
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let internal = if let Some(internal) = &settings.internal {
        Some(start_internal(internal, Arc::clone(&service), stopped.clone()).await?)
    } else {
        tracing::warn!(
            "{INTERNAL_LISTEN_ENV} is unset: no internal listener, so routers and servers \
             cannot catch up on revocations or read tenant members"
        );
        None
    };
    let provisioner = if let Some(tenant_database) = &settings.tenant_database {
        // The store's parser: it maps `sslrootcert=system` (PlanetScale) to
        // the bundled roots. No session options: behind a transaction pooler
        // they may be refused or lost, so each seed is bounded on this side
        // by `ProvisionOptions::seed_timeout` instead.
        let options = intent_store::postgres::connect_options(tenant_database.expose())
            .map_err(|e| format!("{TENANT_DATABASE_URL_ENV}: {e}"))?;
        let provisioning = intent_accounts::provisioning::ProvisionOptions::default();
        let tenant_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(u32::try_from(provisioning.concurrency).unwrap_or(u32::MAX))
            .acquire_timeout(std::time::Duration::from_secs(10))
            // Connect on first use: a tenant database outage at start delays
            // provisioning instead of stopping serve.
            .connect_lazy_with(options);
        Some(tokio::spawn(
            intent_accounts::provisioning::run_provisioner(
                Arc::clone(&service),
                Arc::new(StoreProvisioner::new(tenant_pool)),
                provisioning,
            ),
        ))
    } else {
        tracing::warn!(
            "{TENANT_DATABASE_URL_ENV} is unset: new tenants stay provisioning (no tokens) \
             until a provisioner seeds them, suspended tenants stay served and resumed ones unserved"
        );
        None
    };
    let listener = tokio::net::TcpListener::bind(settings.listen)
        .await
        .map_err(|e| format!("listen on {}: {e}", settings.listen))?;
    tracing::info!(addr = %settings.listen, "intentd-accounts listening");
    let public_stopped = {
        let mut stopped = stopped.clone();
        async move {
            let _ = stopped.wait_for(|stop| *stop).await;
        }
    };
    tokio::spawn(async move {
        shutdown_signal().await;
        let _ = stop.send(true);
    });
    intent_accounts::http::serve_with(listener, service, settings.limits, public_stopped).await;
    if let Some(internal) = internal {
        if let Err(error) = internal.await {
            tracing::error!(%error, "the internal listener panicked");
        }
    }
    rotation.abort();
    if let Some(publisher) = publisher {
        publisher.abort();
    }
    if let Some(provisioner) = provisioner {
        provisioner.abort();
    }
    tracing::info!("intentd-accounts stopped");
    Ok(())
}

/// Binds the internal listener and serves it until `stopped` turns true.
async fn start_internal(
    internal: &InternalSettings,
    service: Arc<AccountService>,
    mut stopped: tokio::sync::watch::Receiver<bool>,
) -> Result<tokio::task::JoinHandle<()>, String> {
    let read = |name: &str, path: &std::path::Path| {
        std::fs::read_to_string(path).map_err(|e| format!("{name} {}: {e}", path.display()))
    };
    let cert = read(INTERNAL_CERT_ENV, &internal.cert)?;
    let key = zeroize::Zeroizing::new(read(INTERNAL_KEY_ENV, &internal.key)?);
    let ca = read(INTERNAL_CA_ENV, &internal.ca)?;
    let tls = intent_accounts::internal::internal_tls_config(&cert, &key, &ca)?;
    let listener = tokio::net::TcpListener::bind(internal.listen)
        .await
        .map_err(|e| format!("{INTERNAL_LISTEN_ENV} {}: {e}", internal.listen))?;
    tracing::info!(addr = %internal.listen, "internal listener (mTLS) listening");
    Ok(tokio::spawn(intent_accounts::internal::serve_internal(
        listener,
        tls,
        service,
        async move {
            let _ = stopped.wait_for(|stop| *stop).await;
        },
    )))
}

/// A NATS client that keeps reconnecting, including on its first connect,
/// so a NATS outage at start delays revocations instead of stopping serve.
async fn connect_nats(nats: &NatsSettings) -> Result<async_nats::Client, String> {
    let options = match &nats.creds {
        Some(path) => async_nats::ConnectOptions::with_credentials_file(path)
            .await
            .map_err(|e| format!("{NATS_CREDS_ENV} {}: {e}", path.display()))?,
        None => async_nats::ConnectOptions::new(),
    };
    options
        .name("intentd-accounts")
        .retry_on_initial_connect()
        .require_tls(nats.require_tls)
        .connect(nats.servers.as_slice())
        .await
        .map_err(|e| format!("{NATS_URL_ENV}: {e}"))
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
