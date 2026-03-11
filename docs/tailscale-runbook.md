# Tailscale Runbook

## Scope

This runbook is for the no-auth deployment path only.

- Safe target: a host reachable only through your Tailnet or another tightly controlled private network
- Unsafe target: any publicly reachable interface or reverse proxy path exposed to the internet

If you need internet exposure, that is a later auth phase and is intentionally out of scope for this branch.

## Recommended layout

- binary: `/usr/local/bin/acp-gateway`
- config: `/etc/acp-gateway/config.toml`
- data: `/var/lib/acp-gateway/gateway.sqlite3`
- service account: dedicated non-root user with access to the data directory and child agent command

## Preflight

1. Install the ACP agent binary or wrapper you intend to supervise.
2. Confirm the agent command is executable by the service user.
3. Choose a Tailscale IP or loopback bind.
4. Create the data directory and config file.

## Boot

Example foreground boot:

```bash
acp-gateway --config /etc/acp-gateway/config.toml
```

Expected startup behavior:

- the process opens the SQLite database in WAL mode
- it acquires an exclusive lock file next to the database
- `/livez` returns `200`
- `/readyz` returns `200` once the database is writable and the configured agent command is valid

## Health semantics

- `/livez`: process is up
- `/readyz`: process is up, the database is writable, and the agent command still looks executable
- `/health`: compatibility alias for `/readyz`

## Operational rules

- Do not run multiple `acp-gateway` processes against the same database.
- Do not bind to `0.0.0.0`, `::`, or a public IP without understanding that this branch has no app-layer auth.
- Treat the SQLite file and lock file as a unit in operational tooling.

## Recovery

After an unclean restart:

- incomplete turns are marked failed and become replayable as terminal errors
- incomplete session reservations are cleaned up during store recovery
- live child ACP processes are recreated lazily on the next `session/load` or `session/prompt`

## Troubleshooting

- `readyz` failing on `database`: check file permissions, disk space, and whether another gateway process still holds the lock
- startup failing with an exclusive lock error: another `acp-gateway` instance is already using that database
- startup failing on the agent command: check the configured path and executable bit
- repeated control-plane timeouts: the supervised agent is unhealthy; inspect the service logs and the child command itself
