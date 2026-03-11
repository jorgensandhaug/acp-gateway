## Session Lifecycle

The gateway now treats disk durability and live child supervision as separate concerns.

- Session metadata, prompt replay state, turn stream events, and session history live in SQLite and may outlive any child ACP process.
- A supervised child process is started only for the hot session set. If a session stays idle for 5 minutes, the gateway evicts that child from memory and kills the process.
- The next prompt or mutating control operation cold-loads the session back into a fresh child process by using the stored `agent_session_id`, `cwd`, and `mcpServers`.
- Session history replay is streamed directly from SQLite on `session/load`; the gateway no longer needs to materialize the full history in memory first.

## Writer Leases

Writer leases are durable and expiring.

- Each lease is bound to `lease_client_id` plus `lease_expires_at_ms`.
- Any successful writer operation refreshes the expiry window to 15 minutes from "now".
- If a client disappears and stops refreshing its lease, another client can reclaim the session after expiry without manual cleanup.
- Closed sessions clear the active lease immediately.

This keeps the hot in-memory/process set small while allowing the durable session corpus on disk to grow with available storage.
