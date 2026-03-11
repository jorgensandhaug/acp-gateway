# No-Auth Production Audit

Date: 2026-03-11

## Current posture

The current `recovered/acp-remote-gateway` branch is production-usable for a trusted Tailnet deployment without application-layer auth.

What is in place now:

- SQLite durability with WAL mode, restart recovery, and replayable terminal results
- exclusive lock-file enforcement so two gateway processes cannot share one database
- single-writer leases with expiry and reclaim behavior
- supervised child ACP sessions with lazy reload after restart and idle eviction
- private-network bind validation plus explicit no-auth warnings in CLI/docs
- liveness and readiness endpoints for service supervision
- foreground service behavior with graceful `SIGINT` and `SIGTERM` handling
- operator docs and a systemd unit example for long-running Linux deployment

## Verified behavior

Re-verified on 2026-03-11 with:

- `cargo test --all`

## Remaining work intentionally left out

These items belong to a later auth or observability phase and were intentionally not added here:

- application-layer auth or authorization
- public-internet exposure support
- metrics/exporters beyond HTTP health endpoints
- multi-node coordination around a shared database

## Operator boundary

This branch should be treated as safe only for a trusted private Tailnet or another equivalently controlled private network. If that trust boundary changes, the next step is an auth phase rather than more no-auth productization.
