use std::{
    fs,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{anyhow, bail, Context, Result};
use clap::Parser;
use serde::Deserialize;

use acp_gateway::GatewayConfig;

const NO_AUTH_WARNING: &str =
    "No application-layer auth is enabled. Deploy only on a trusted Tailnet/private network.";

#[derive(Debug, Parser)]
#[command(
    name = "acp-gateway",
    about = "ACP gateway for trusted private-network deployments",
    long_about = NO_AUTH_WARNING
)]
pub(crate) struct Args {
    #[arg(
        long,
        value_name = "PATH",
        help = "Load runtime settings from this TOML file"
    )]
    pub(crate) config: Option<PathBuf>,
    #[arg(
        long,
        value_name = "ADDR",
        help = "Listen address for the ACP HTTP endpoint; must stay on loopback, Tailnet, or another private address unless --allow-unsafe-public-listen is set"
    )]
    pub(crate) listen: Option<SocketAddr>,
    #[arg(long, value_name = "PATH", help = "SQLite database path")]
    pub(crate) database: Option<PathBuf>,
    #[arg(long, value_name = "PATH", help = "Child ACP agent executable")]
    pub(crate) agent_command: Option<PathBuf>,
    #[arg(long, help = "Append an argument for the child ACP agent")]
    pub(crate) agent_arg: Vec<String>,
    #[arg(
        long,
        value_name = "SECS",
        help = "Timeout for agent bootstrap and session load operations"
    )]
    pub(crate) agent_startup_timeout_secs: Option<u64>,
    #[arg(
        long,
        value_name = "SECS",
        help = "Timeout for control-plane agent RPCs such as set_mode and set_config_option"
    )]
    pub(crate) agent_control_timeout_secs: Option<u64>,
    #[arg(
        long,
        value_name = "SECS",
        help = "How long to wait for graceful shutdown before aborting"
    )]
    pub(crate) shutdown_timeout_secs: Option<u64>,
    #[arg(
        long,
        help = "Allow binding to unspecified or publicly routable addresses. Unsafe without app-layer auth."
    )]
    pub(crate) allow_unsafe_public_listen: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct EffectiveConfig {
    pub(crate) gateway: GatewayConfig,
    pub(crate) listen: SocketAddr,
}

#[derive(Debug, Default, Deserialize)]
struct FileConfig {
    #[serde(default)]
    server: ServerConfig,
    #[serde(default)]
    storage: StorageConfig,
    #[serde(default)]
    agent: AgentConfig,
}

#[derive(Debug, Default, Deserialize)]
struct ServerConfig {
    listen: Option<SocketAddr>,
    shutdown_timeout_secs: Option<u64>,
    allow_unsafe_public_listen: Option<bool>,
    idle_session_ttl_secs: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
struct StorageConfig {
    database: Option<PathBuf>,
    lease_ttl_secs: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
struct AgentConfig {
    command: Option<PathBuf>,
    #[serde(default)]
    args: Vec<String>,
    startup_timeout_secs: Option<u64>,
    control_timeout_secs: Option<u64>,
}

pub(crate) fn load_config(args: Args) -> Result<EffectiveConfig> {
    let file_config = match args.config.as_deref() {
        Some(path) => read_config_file(path)?,
        None => FileConfig::default(),
    };

    let listen = args
        .listen
        .or(file_config.server.listen)
        .unwrap_or_else(default_listen);
    let database_path = args
        .database
        .or(file_config.storage.database)
        .unwrap_or_else(default_database_path);
    let agent_command = args
        .agent_command
        .or(file_config.agent.command)
        .ok_or_else(|| {
            anyhow!("agent command is required via --agent-command or [agent].command")
        })?;
    let agent_args = if args.agent_arg.is_empty() {
        file_config.agent.args
    } else {
        args.agent_arg
    };
    let allow_unsafe_public_listen = args.allow_unsafe_public_listen
        || file_config
            .server
            .allow_unsafe_public_listen
            .unwrap_or(false);
    validate_listen_addr(listen, allow_unsafe_public_listen)?;

    Ok(EffectiveConfig {
        listen,
        gateway: GatewayConfig {
            database_path,
            agent_command,
            agent_args,
            idle_session_ttl: Duration::from_secs(
                file_config.server.idle_session_ttl_secs.unwrap_or(300),
            ),
            lease_ttl: Duration::from_secs(file_config.storage.lease_ttl_secs.unwrap_or(900)),
            agent_startup_timeout: Duration::from_secs(
                args.agent_startup_timeout_secs
                    .or(file_config.agent.startup_timeout_secs)
                    .unwrap_or(15),
            ),
            agent_control_timeout: Duration::from_secs(
                args.agent_control_timeout_secs
                    .or(file_config.agent.control_timeout_secs)
                    .unwrap_or(15),
            ),
            graceful_shutdown_timeout: Duration::from_secs(
                args.shutdown_timeout_secs
                    .or(file_config.server.shutdown_timeout_secs)
                    .unwrap_or(10),
            ),
            allow_unsafe_public_listen,
        },
    })
}

pub(crate) fn no_auth_warning() -> &'static str {
    NO_AUTH_WARNING
}

fn read_config_file(path: &Path) -> Result<FileConfig> {
    let contents =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    toml::from_str(&contents).with_context(|| format!("failed to parse {}", path.display()))
}

fn default_listen() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 8080))
}

fn default_database_path() -> PathBuf {
    PathBuf::from("./acp-gateway.sqlite3")
}

fn validate_listen_addr(addr: SocketAddr, allow_unsafe: bool) -> Result<()> {
    if allow_unsafe {
        return Ok(());
    }
    if is_private_bind(addr.ip()) {
        return Ok(());
    }
    bail!(
        "refusing to bind {addr} without app-layer auth; use a loopback, Tailnet, or other private address, or pass --allow-unsafe-public-listen if you accept the risk"
    );
}

fn is_private_bind(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_loopback() || ip.is_private() || is_tailscale_ipv4(ip) || ip.is_link_local()
        }
        IpAddr::V6(ip) => ip.is_loopback() || is_unique_local(ip) || ip.is_unicast_link_local(),
    }
}

fn is_tailscale_ipv4(ip: Ipv4Addr) -> bool {
    let value = u32::from(ip);
    let start = u32::from(Ipv4Addr::new(100, 64, 0, 0));
    let end = u32::from(Ipv4Addr::new(100, 127, 255, 255));
    (start..=end).contains(&value)
}

fn is_unique_local(ip: Ipv6Addr) -> bool {
    (ip.segments()[0] & 0xfe00) == 0xfc00
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};

    use super::validate_listen_addr;

    #[test]
    fn rejects_public_listen_without_override() {
        let addr = SocketAddr::from((Ipv4Addr::new(8, 8, 8, 8), 8080));
        assert!(validate_listen_addr(addr, false).is_err());
    }

    #[test]
    fn allows_tailscale_cgnat_range() {
        let addr = SocketAddr::from((Ipv4Addr::new(100, 100, 100, 100), 8080));
        assert!(validate_listen_addr(addr, false).is_ok());
    }
}
