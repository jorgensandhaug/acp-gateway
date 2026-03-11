use acp_gateway::spawn_gateway;
use anyhow::{Context, Result};
use clap::Parser;
use tokio::net::TcpListener;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

mod config;

use config::{load_config, no_auth_warning, Args};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let effective = load_config(Args::parse())?;
    let listener = TcpListener::bind(effective.listen)
        .await
        .with_context(|| format!("failed to bind {}", effective.listen))?;

    warn!("{}", no_auth_warning());
    info!(
        listen = %effective.listen,
        database = %effective.gateway.database_path.display(),
        agent_command = %effective.gateway.agent_command.display(),
        "starting acp-gateway"
    );

    let mut handle = spawn_gateway(listener, effective.gateway).await?;

    tokio::select! {
        result = handle.wait() => result,
        signal = shutdown_signal() => {
            signal?;
            info!("shutdown signal received");
            handle.shutdown().await
        }
    }
}

async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};

        let mut terminate =
            signal(SignalKind::terminate()).context("failed to install SIGTERM handler")?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                result.context("failed to install Ctrl-C handler")?;
            }
            _ = terminate.recv() => {}
        }
        Ok(())
    }

    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .context("failed to install Ctrl-C handler")
    }
}
