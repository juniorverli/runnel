# Short intervals, streaming reads and chaining

**Runnel pulls from the source at short intervals, and reads streaming interfaces where the API offers one.** A pipeline that needs fresh data runs short, frequent pulls via `interval_seconds` (one second at the least; only 30 and 60 second cadences have been measured, below) or a one-minute scheduler, and chains downstream transforms and enrichments from committed runs. Where an API offers a long-lived stream, a manifest stream can read it (server-sent events, newline-delimited JSON, long polling, WebSocket, gRPC server streaming, or webhooks) and commit micro-batches: a batch is committed one commit window (default 5 seconds, from 1 to 300) after its first record at the latest, plus the destination's commit time. Those forms are experimental and delivery is at-least-once. See [Streaming HTTP sources](../streaming-sources.md).

## Documented cadence and timing numbers

All figures below come from the live Cloud Run measurements in [`docs/operations/cloud-run-scheduling.md`](cloud-run-scheduling.md):

| Metric | Value | Source |
|---|---|---|
| Minimum `interval_seconds`, enforced today | `1` s (under `* * * * *`, any divisor of `60`: `1`, `2`, `3`, `4`, `5`, `6`, `10`, `12`, `15`, `20`, `30`, `60`; at most `60` runs per scheduled request) | [Cadences under one minute](cloud-run-scheduling.md#cadences-under-one-minute-with-interval_seconds) |
| Cold start to `/readyz` | `6.8` to `7.2` s (passed on second attempt); first request `20.1` s vs `8.4` s warm | [Measured: a 60-second cadence on Cloud Run](cloud-run-scheduling.md#measured-a-60-second-cadence-on-cloud-run) |
| 60 s cadence (async job stream, 1 stream) — Cloud Scheduler `* * * * *` | 19 runs (18 succeeded, 1 failed); run duration p50 `8.3 s` / p95 `13.3 s` / max `109 s`; start gap p50 `61.8 s` / max `160.5 s` (2 ticks skipped) | [Measured: a 60-second cadence on Cloud Run](cloud-run-scheduling.md#measured-a-60-second-cadence-on-cloud-run) |
| 60 s cadence (same workload) — `interval_seconds: 60` loop (`*/5 * * * *`) | 15 runs (all succeeded); run duration p50 `8.2 s` / p95 `8.7 s` / max `8.7 s`; start gap p50 `60.0 s` / max `62.0 s` | [Measured: a 60-second cadence on Cloud Run](cloud-run-scheduling.md#measured-a-60-second-cadence-on-cloud-run) |
| Synchronous paginated stream (4 streams) — Cloud Scheduler `* * * * *` | 13 runs; run duration p50 `3.6 s` / p95 `4.2 s` / max `5.5 s`; start gap p50 `60 s` / max `66 s` | [60 and 30 s stream measurements](cloud-run-scheduling.md#measured-the-synchronous-survey-stream-at-60-and-30-seconds) |
| Synchronous paginated stream — `interval_seconds: 60` loop | 14 runs; run duration p50 `4.9 s` / p95 `5.5 s` / max `7.3 s`; start gap p50 `60 s` / max `81 s` | [60 and 30 s stream measurements](cloud-run-scheduling.md#measured-the-synchronous-survey-stream-at-60-and-30-seconds) |
| Synchronous paginated stream — `interval_seconds: 30` loop | 29 runs; run duration p50 `4.7 s` / p95 `5.8 s` / max `6.6 s`; start gap p50 `30 s` / max `43 s` | [60 and 30 s stream measurements](cloud-run-scheduling.md#measured-the-synchronous-survey-stream-at-60-and-30-seconds) |

Two practical bounds from those measurements ([60-second cadence](cloud-run-scheduling.md#measured-a-60-second-cadence-on-cloud-run), [30-second cadence](cloud-run-scheduling.md#measured-the-synchronous-survey-stream-at-60-and-30-seconds)):
- **Source latency**: asynchronous provider jobs or delayed APIs can outlast a sub-minute cadence, causing skipped starts rather than faster data.
- **Cost**: a 30 s `interval_seconds` loop keeps a Cloud Run request open continuously (billed as always-active), whereas a 1-minute Cloud Scheduler target bills only while each 3–7 s run executes.

## Chaining extract, transform, and enrich

A pipeline with short intervals chains three separate binaries over committed GCS views:

1. **Extract (`runnel`)**: `runnel run` (or `runnel serve` on a schedule / `interval_seconds`) pulls from the source API and commits raw Parquet parts and a commit pointer update.
2. **Transform (`runnel-transform`)** on commit: Runnel Transform consumes the raw connection's committed view (`kind: runnel-view`) using one of two commit-driven triggers:
   - **Serve project `after:` rule** ([Runnel Transform in a serve project](transform.md#runnel-transform-in-a-serve-project)): in a long-lived `runnel serve --serve-project serve.yaml` process, set `after: <raw_connection_id>` on the Runnel Transform entry. Runnel Transform runs as a `runnel-transform run` child after each raw run that committed new rows (idempotency key `after:<run_id>`), coalescing overlapping triggers into one follow-up run. Local benchmarked median commit-to-derived latency was `0.184` to `0.190` s (`0.303` s max) on small increments ([Timing: from a raw commit to the end of the derived run](transform.md#timing-from-a-raw-commit-to-the-end-of-the-derived-run)). On non-loopback binds (`0.0.0.0`), `runnel serve` requires `RUNNEL_SERVE_AUTH_TOKEN` (`>= 32` random bytes via `openssl rand -base64 32 | tr -d '\n'`), sent in `X-Runnel-Token` (plus `Authorization: Bearer <id-token>` on a private Cloud Run service). The token must have no surrounding white space; write it to a secret without a trailing newline (for example `--from-literal` or `printf '%s'`, never `echo`).
   - **Commit event (`run.committed`) — blocked behind serve token for Pub/Sub push / Eventarc** ([Destination events](../destination-events.md), [`runnel-transform serve`](transform.md#runnel-transform-serve)): setting `commit_notifications: true` in a GCS destination's `output.events` block (`--features events`) publishes a `run.committed` CloudEvent to Pub/Sub after commit (and after any Iceberg snapshot). However, non-loopback `runnel-transform serve --listen 0.0.0.0:8080` requires `RUNNEL_TRANSFORM_SERVE_TOKEN` (`>= 32` random bytes, sent in `X-Runnel-Transform-Token` or `Authorization: Bearer`), and `runnel serve` requires `RUNNEL_SERVE_AUTH_TOKEN` (`X-Runnel-Token`) on `POST /pubsub`. Because Pub/Sub push subscriptions and Eventarc cannot add a custom token header, **Pub/Sub push and Eventarc cannot deliver to `POST /commit` or `POST /pubsub` behind the token** (both answer `401`) until Google identity-token verification is added. Until then, use either `after:` in `runnel serve --serve-project`, chained orchestrator steps (`runnel-transform run`), or an authenticated caller/relay that adds `X-Runnel-Transform-Token` (and `Authorization: Bearer <id-token>` on private Cloud Run).
3. **Enrich (`runnel-enrich`)** by chained command: `runnel-enrich` has no `serve` mode (`enrich/cli/src/main.rs` exposes `run`, `plan`, `validate`, `cache`, `taxonomy`, and `completions` only). Invoke `runnel-enrich run --connection <enrich.yaml> --idempotency-key <key> --json` (or `runnel enrich --connection ...`) as a chained step in your orchestrator or wrapper script after `runnel` or `runnel-transform` exits `0`. See [Runnel Enrich](enrich.md).

## Not in this release candidate

The items below are planned. None of them ships in this release candidate, and none has a date.

- **Message-bus sources.** Reading message buses such as Apache Kafka or Google Cloud Pub/Sub as source ingestion streams.
- **Measured intervals of a few seconds.** Running every few seconds is part of the project's premise. The enforced minimum is 1 second (`MIN_INTERVAL_SECONDS = 1` in `runnel/core/src/interval.rs`). The cadences measured so far are 30 and 60 seconds; no cadence below 30 seconds is measured yet.
