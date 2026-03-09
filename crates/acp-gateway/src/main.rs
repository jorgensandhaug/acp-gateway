use std::{net::SocketAddr, path::PathBuf};

use acp_gateway::{spawn_gateway, GatewayConfig};
use anyhow::{Context, Result};
use clap::Parser;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: SocketAddr,
    #[arg(long, default_value = "./acp-gateway.sqlite3")]
    database: PathBuf,
    #[arg(long)]
    agent_command: PathBuf,
    #[arg(long)]
    agent_arg: Vec<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let args = Args::parse();
    let listener = TcpListener::bind(args.listen)
        .await
        .with_context(|| format!("failed to bind {}", args.listen))?;

    let handle = spawn_gateway(
        listener,
        GatewayConfig {
            database_path: args.database,
            agent_command: args.agent_command,
            agent_args: args.agent_arg,
        },
    )
    .await?;

    handle.wait().await?;
    Ok(())
}
