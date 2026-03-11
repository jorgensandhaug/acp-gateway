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

## Session lifecycle

- Session history stays durable in SQLite until the operator removes it.
- The gateway keeps only a hot set of live child ACP processes in memory.
- `session/load` reads durable history and metadata from disk; it does not need to keep a child process resident.
- Idle live sessions are evicted after the configured idle TTL.
- The next prompt or control request cold-loads the child process from the stored agent session id, cwd, mode, config, and MCP server state.

This is the intended production model for a large historical corpus: large cold disk state, bounded hot in-memory/process state.

## Health semantics

- `/livez`: process is up
- `/readyz`: process is up, the database is writable, and the agent command still looks executable
- `/health`: compatibility alias for `/readyz`

## Operational rules

- Do not run multiple `acp-gateway` processes against the same database.
- Do not bind to `0.0.0.0`, `::`, or a public IP without understanding that this branch has no app-layer auth.
- Treat the SQLite file and lock file as a unit in operational tooling.
- Size TTLs for reclaimability, not for history deletion. Idle/session lease TTLs control the hot set and abandoned writer recovery; they do not delete durable history.
- Expect a resumed cold session to pay a child-process startup penalty on the next write/control operation. That is normal.
- If a writer disappears without closing, another client can reclaim the lease after expiry. Reclaim fences the stale owner and fails any stale in-progress turn so the session does not stay blocked forever.

## Recovery

After an unclean restart:

- incomplete turns are marked failed and become replayable as terminal errors
- incomplete session reservations are cleaned up during store recovery
- live child ACP processes are recreated lazily on the next prompt or session control operation that actually needs the child

## Troubleshooting

- `readyz` failing on `database`: check file permissions, disk space, and whether another gateway process still holds the lock
- startup failing with an exclusive lock error: another `acp-gateway` instance is already using that database
- startup failing on the agent command: check the configured path and executable bit
- repeated control-plane timeouts: the supervised agent is unhealthy; inspect the service logs and the child command itself
