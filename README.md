# acp-gateway

`acp-gateway` exposes an ACP agent over HTTP for a trusted private network.

This branch is intentionally `no-auth`: there is no application-layer authentication or authorization. Only deploy it on a Tailnet or another tightly controlled private network segment. It is not safe to expose directly to the public internet.

## What is production-ready in this branch

- SQLite-backed persistence with restart recovery for sessions, turns, and stream replay
- single-process database locking to prevent split-brain gateway instances on the same database
- single-writer session leases with expiry
- supervised child ACP agent sessions with idle eviction and restart reload
- liveness and readiness endpoints for service supervision
- TOML config file support plus CLI overrides
- graceful SIGINT/SIGTERM shutdown for long-running service use

## Quick start

1. Build the binary:

```bash
cargo build --release
```

2. Copy and edit the example config:

```bash
cp examples/acp-gateway.toml /etc/acp-gateway/config.toml
```

3. Start the gateway in the foreground:

```bash
./target/release/acp-gateway --config /etc/acp-gateway/config.toml
```

4. Probe health locally:

```bash
curl http://127.0.0.1:8080/livez
curl http://127.0.0.1:8080/readyz
```

## Configuration

Primary settings live in a TOML file:

- `[server].listen`: ACP HTTP bind address
- `[server].idle_session_ttl_secs`: how long an unused supervised agent process stays resident
- `[server].shutdown_timeout_secs`: graceful shutdown budget before the process aborts outstanding work
- `[storage].database`: SQLite path
- `[storage].lease_ttl_secs`: session writer lease duration
- `[agent].command`: child ACP agent executable
- `[agent].args`: child ACP agent arguments
- `[agent].startup_timeout_secs`: timeout for initialize/session load bootstrap
- `[agent].control_timeout_secs`: timeout for control RPCs like `session/set_mode`

CLI flags override the config file for one-off runs.

## Deployment notes

- Prefer binding directly to the host's Tailscale address.
- The binary refuses to bind to unspecified or public addresses unless `--allow-unsafe-public-listen` is set.
- Run exactly one `acp-gateway` process per SQLite database.
- Back up the SQLite database with the gateway stopped or with a SQLite-aware backup flow.

## Runbook

See [docs/tailscale-runbook.md](/home/jorge/repos/acp-gateway/docs/tailscale-runbook.md).
The current branch posture is summarized in [docs/no-auth-production-audit.md](/home/jorge/repos/acp-gateway/docs/no-auth-production-audit.md).
