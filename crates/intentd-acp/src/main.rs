//! `intentd-acp` binary entry point.
//!
//! Speaks ACP v1 JSON-RPC 2.0 over stdin/stdout and drives a running `intentd`
//! daemon over local UDS/named pipe, remote pinned-TLS WSS, or Tailcat.

use std::process::ExitCode;

use clap::Parser;
use tracing_subscriber::EnvFilter;

use intentd_acp::acp;
use intentd_acp::connection::ConnectionArgs;
use intentd_acp::daemon::DaemonClient;
use intentd_acp::session::AgentDefaults;

/// ACP v1 coding agent backed by an `intentd` daemon.
#[derive(Debug, Parser)]
#[command(
    name = "intentd-acp",
    version,
    about = "Expose a running intentd daemon as an ACP v1 coding agent over stdio"
)]
struct Cli {
    #[command(flatten)]
    connection: ConnectionArgs,

    #[command(flatten)]
    defaults: AgentDefaults,

    /// Tracing log filter sent to stderr (never stdout, which carries ACP frames).
    #[arg(long, env = "INTENTD_ACP_LOG", default_value = "warn")]
    log: String,
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    let filter = EnvFilter::try_new(&cli.log).unwrap_or_else(|_| EnvFilter::new("warn"));
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .with_ansi(false)
        .try_init();

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("intentd-acp: failed to build async runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run(cli)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("intentd-acp: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    let target = cli.connection.resolve()?;
    let daemon = DaemonClient::connect(&target).await?;
    tracing::info!(
        version = daemon.server_version().unwrap_or("unknown"),
        "connected to intentd"
    );
    acp::serve(
        tokio::io::stdin(),
        tokio::io::stdout(),
        daemon,
        cli.defaults,
    )
    .await
}
