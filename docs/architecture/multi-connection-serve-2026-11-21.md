# Multi-connection hosting (`runnel serve --serve-project`)

`runnel serve --serve-project <serve.yaml>` hosts multiple Connection documents inside one long-lived process (for example on a VM, Kubernetes pod, or always-on Cloud Run service). Each connection runs on its own timer or immediately after another connection commits, while connections in the same `budget_group` share one in-process request-budget window.

Without `--serve-project`, `runnel serve --connection <path>` runs in single-connection mode using child processes and external scheduler triggers.

## Serve project document (`kind: serve`)

The project file uses `api_version: runnel/v1`, `kind: serve`, validated against `schemas/runnel-serve.schema.json` by `runnel validate --serve-project <serve.yaml>` and at `runnel serve` startup:

```yaml
api_version: runnel/v1
kind: serve
limits:
  max_concurrent_runs: 4      # 1..=64 process-wide
  memory_bytes: 1073741824    # optional; split equally across max_concurrent_runs
  shutdown_seconds: 9         # 1..=3600, default 9
classes:
  frequent: { max_concurrent_runs: 3 }
  catch-up: { max_concurrent_runs: 1 }
connections:
  - connection: orders/connection.yaml
    class: frequent
  - connection: orders-derived/connection.yaml
    after: orders
  - connection: catalog/connection.yaml
    class: catch-up
    sha256: <optional 64-hex pin of this connection document>
```

Rules enforced offline by `runnel/cli/src/commands/serve/project.rs`:

- **Connections (`1..=256`):** each entry points to a Connection document (paths resolve relative to the serve project file). Duplicate connection IDs fail with `RNL-SERVE-CONNECTION-DUPLICATE`.
- **Cadence:** for timer-driven entries, cadence comes from `interval_seconds` when set, otherwise the uniform period of `schedule` (default `*/15 * * * *`, `900 s`). Non-uniform schedules are refused (`RNL-SERVE-CADENCE-UNSUPPORTED`) because the serve host runs an interval timer rather than a general cron engine.
- **Memory budget:** `limits.memory_bytes` overrides `--memory-limit-bytes` and instance memory detection. Each concurrent run receives `memory_bytes / max_concurrent_runs`, which must satisfy the per-run minimum (`8 * (batch + record)`).
- **Document pins:** `RUNNEL_CONNECTION_CONFIG_SHA256` applies to a single document and is refused in serve-project mode. Set per-entry `sha256` instead; it is checked at startup and before every run (`RNL-SERVE-CONNECTION-PIN-MISMATCH`).
- **Classes:** optional concurrency classes (`^[a-z][a-z0-9_-]{0,63}$`) cap simultaneous runs for their members (`RNL-SERVE-CLASS-INVALID`, `RNL-SERVE-CLASS-UNKNOWN`). Entries without a class belong to `default`, capped at `limits.max_concurrent_runs`.
- **Shared budget groups:** connections naming the same `budget_group` must declare matching `api_budget` limits (`RNL-SERVE-BUDGET-GROUP-MISMATCH`).

## Execution model

### Runnel connections (in-process)

Runnel connections execute in process via `run::execute` (`runnel/cli/src/commands/serve/hosted.rs`):

- All hosted connections share `BudgetGroups::process()` directly without an IPC broker.
- Each run thread runs inside `catch_unwind` so a panic records that run as `panicked` without terminating other loops.
- Cooperative cancellation flows through a per-host stop flag via `CancellationPort`.
- Because runs share one address space, an abort or OOM kill terminates the whole process; the platform restarts it and expired leases mark interrupted runs failed with `ended_by_expiry`. Connections requiring process isolation should run in separate single-connection services.

### Runnel Transform connections (child process)

A listed Connection document carrying a `transform` block runs as a `runnel-transform run` child process (`runnel/cli/src/commands/serve/transform.rs`), keeping DataFusion out of the `runnel` binary:

- `runnel validate --serve-project` invokes `runnel-transform validate` for each Runnel Transform entry (emitting `RNL-SERVE-TRANSFORM-MISSING` as a warning if `runnel-transform` is not installed; `runnel serve` refuses to start without it; invalid documents report `RNL-SERVE-TRANSFORM-INVALID`).
- The child consumes one global slot and one slot of its class, receives one run's memory share via `--memory-limit-bytes` and `RUNNEL_INSTANCE_MEMORY_BYTES`, receives any entry `sha256` via `RUNNEL_CONNECTION_CONFIG_SHA256`, and receives `SIGTERM` on shutdown.

## Scheduling, admission, and `after` chains

- **Timer loops:** each timer-driven connection gets one loop thread (`runnel/cli/src/commands/serve/multi.rs`). Ticks align to `floor(now / cadence) * cadence + phase` plus deterministic per-connection jitter (`sha256(connection_id)` mod `min(5 s, cadence / 4)`). The invocation key is `interval:<tick RFC 3339>`, so two hosts on the same tick derive the same run ID and the control lease serializes them (`connection_active`).
- **No queueing:** if a connection is already running, its tick is skipped (`skipped_running`). If either the global limit or the connection's class cap is full, the tick is skipped (`skipped_busy`). Setting a class cap (for example `catch-up: { max_concurrent_runs: 1 }` under global `4`) reserves remaining slots for faster loops without priority queues. A timer also waits after failed runs: a tick that falls inside the wait is skipped (`skipped_backoff`). The wait is one cadence after the first failure, doubled after each further failure in a row, and capped at 300 seconds unless `RUNNEL_SERVE_FAILURE_BACKOFF_MAX_SECONDS` sets another cap. A run refused because another process holds the connection's lease is a skip, not a failure.
- **Chains (`after`):** setting `after: <connection_id>` removes a connection's timer and triggers it once with key `after:<run_id>` whenever the upstream connection finishes with HTTP `200`, status `succeeded`, neither idle nor reused, and (for Runnel connections) committed new rows. If the follower is already busy or slots are full, at most one pending follow-up is held and newer triggers coalesce into it (`runnel_serve_after_coalesced`). Validation rejects unknown targets (`RNL-SERVE-AFTER-UNKNOWN`), cycles (`RNL-SERVE-AFTER-CYCLE`), and chains deeper than 3 links (`RNL-SERVE-AFTER-DEPTH-EXCEEDED`).
- **Maintenance:** each connection with `maintenance.enabled: true` keeps its own maintenance tick, skipped while that connection has an active run and holding no run slot.

## HTTP routes

| Route | Behavior in `--serve-project` mode |
| --- | --- |
| `POST /run?connection=<id>` | Runs the named connection once under normal admission (`400 connection_required`, `404 connection_unknown`, `503 service_busy`). Cloud Scheduler headers do not start a nested interval loop. |
| `POST /pubsub?connection=<id>` | Same connection selection and admission rules as `POST /run`, with Pub/Sub push answer formatting. |
| `GET /status?connection=<id>&run_id=<uuid>` | Queries the control store for any supported Runnel destination; returns `501 status_unavailable` for Runnel Transform connections. |
| `GET /readyz` | Runs each connection's readiness checks in parallel (cached 5 seconds) and reports ready only when every connection is ready. |
| `GET /healthz` | Process liveness check. |

## Telemetry, failure isolation, and shutdown

- **Metrics:** `runnel.serve.starts` (labels: `connection_id`, `class`, `outcome` in `started`, `skipped_running`, `skipped_busy`, `skipped_backoff`) and `runnel.serve.runs` (labels: `connection_id`, `outcome` in `succeeded`, `failed`, `panicked`), alongside existing run and budget-group metrics.
- **Logs:** `runnel_serve_started`, `runnel_serve_interval_skipped`, `runnel_serve_after_coalesced`, `runnel_serve_after_finished`, `runnel_serve_transform_exited`, `runnel_serve_summary` (on exit), and `runnel_serve_shutdown_incomplete` if runs outlive `shutdown_seconds`.
- **Failure isolation:** startup validates the entire project and refuses to start if any entry is invalid. Once running, a failed or panicked run affects only its own connection.
- **Shutdown:** `SIGTERM` closes the listener, stops new starts and follow-ups, cancels active in-process runs and Runnel Transform children, and waits up to `limits.shutdown_seconds` before exiting.

## Limits

- Configuration changes require a process restart; live reload is not implemented.
- Memory is split uniformly across `max_concurrent_runs`; per-connection memory budgets are not configurable.
- Priority classes and wait queues are not implemented; concurrency isolation relies on class caps.
- `GET /status` is unavailable for Runnel Transform entries (`501 status_unavailable`); inspect Runnel Transform runs with `runnel-transform` directly.
- See [Cloud Run scheduling](../operations/cloud-run-scheduling.md) and [Runnel Transform operations](../operations/transform.md) for deployment sizing and measured commit-to-derived timing.
