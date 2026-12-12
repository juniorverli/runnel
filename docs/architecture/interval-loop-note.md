# Sub-minute polling with `interval_seconds`

External cron schedulers such as Cloud Scheduler fire at most once per minute. To poll more frequently on a request-driven service, a Connection document can set `interval_seconds` alongside `schedule`, instructing `runnel serve` to run a timed loop inside each scheduled `POST /run` request.

## Configuration and validation

Set `interval_seconds` at the top level of the Connection document next to `schedule`:

```yaml
id: example-connection
schedule: "* * * * *"
interval_seconds: 30
```

Validation rules (`runnel/core/src/interval.rs`):

- Optional; when absent, each scheduled `POST /run` executes a single run.
- Must be an integer `>= 1` (`MIN_INTERVAL_SECONDS = 1`) that evenly divides the uniform period of `schedule` (default `*/15 * * * *` when `schedule` is omitted) with at most `60` starts per scheduled request (`MAX_INTERVAL_RUNS = 60`). For a one-minute schedule (`* * * * *`), valid values are `1`, `2`, `3`, `4`, `5`, `6`, `10`, `12`, `15`, `20`, `30`, and `60`.
- Non-uniform schedules or invalid values fail validation with `RNL-INTERVAL-SECONDS-INVALID`.
- An `interval_seconds` shorter than the connection's run deadline is allowed; `runnel validate` emits an `interval_warning` noting that starts occurring while a previous run is active will be skipped.
- Changing `interval_seconds` changes the connection digest.

## Request loop behavior in `runnel serve`

In single-connection mode (`runnel serve --connection <path>`), the interval loop (`runnel/cli/src/commands/serve/interval.rs`) runs when `POST /run` carries Cloud Scheduler headers (`X-CloudScheduler: true` and `X-CloudScheduler-ScheduleTime`). Non-scheduled `POST /run` calls still execute once.

1. **Schedule and deterministic jitter.** Each start `k` in `0 .. period / interval_seconds` targets `request_start + jitter + k * interval_seconds`, anchored to the request start so drift does not accumulate. Jitter is deterministic per connection: `sha256(connection_id)[..8 bytes] mod min(5000 ms, interval_ms / 4)` (zero when the bound is `<= 1 ms`), spreading concurrent connections without breaking redelivery stability. Starts stop once the offset exceeds the request deadline (`1800 s` default).
2. **Invocation keys.** Start `k` uses `chained_idempotency_key(base_key, k + 1)` derived from `scheduler:<ScheduleTime>`. A redelivered scheduler request maps to the same keys: completed data runs return `reused: true`, and idle runs execute again with no duplicate commit.
3. **Skip when busy.** If the previous run in the loop is still in flight or the service run slot cannot be acquired on a subsequent tick, that start is skipped (not queued) and `runnel_serve_interval_skipped` (`INFO`) is logged. If the very first start finds no available slot, `POST /run` responds `503 {"code":"service_busy"}`. A run rejected by the control store with `connection_active` also counts as skipped rather than failed.
4. **Failure-streak backoff, on by default.** After consecutive failed runs the loop waits `min(max_backoff, interval * 2^(streak - 1))`. `max_backoff` is 300 seconds unless `RUNNEL_SERVE_FAILURE_BACKOFF_MAX_SECONDS` sets it (`1..=3600`); `0` turns the backoff off. Ticks falling inside the backoff window are skipped and logged as `runnel_serve_backoff_skipped` (`WARNING`); a successful run resets the streak. With a one-second interval and runs that fail at once, a minute holds six runs, not sixty. `runnel serve --serve-project` applies the same backoff to each of its timers ([Multi-connection serve](multi-connection-serve-2026-11-21.md)).
5. **Graceful shutdown.** On `SIGTERM`, the loop schedules no further starts and waits for any in-flight run to finish through the normal shutdown path before releasing its slot.
6. **HTTP response.** Once all started runs finish and every slot is released, `POST /run` returns `200` if all started runs succeeded (including idle runs) or `502` if any started run failed or was cancelled. The JSON body lists `runs` (`[{run_id, status, idle, reused}, ...]`) and `skipped`.

## Interaction with leases and storage

- Run leases are renewed periodically and released immediately when a run commits or finishes idle (`object_run_lease_policy`: 90-second TTL, 30-second renewal), so healthy loops do not block subsequent ticks.
- If a process crashes while holding a lease, subsequent ticks see `connection_active` and skip until the lease expires plus clock skew, after which recovery marks the expired run failed and the next tick proceeds.
- Idle runs avoid staging writes and commit pointer churn; see [Idle runs](idle-run-note.md). High-frequency runs that commit data grow commit history; see [Run index](run-index-note.md).

## Single-connection vs. multi-connection hosting

Single-connection `runnel serve --connection <path>` does **not** include an in-process timer flag (no `--interval-timer`). Outside Cloud Scheduler, trigger `POST /run` from an external scheduler or host connections with `runnel serve --serve-project <serve.yaml>`, which runs an in-process timer loop per listed connection using `interval_seconds` (or the uniform period of `schedule`). See [Kubernetes deployment](../operations/kubernetes.md) and [Multi-connection serve](multi-connection-serve-2026-11-21.md).
