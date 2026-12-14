# Orchestrators

Runnel stays a single-process CLI (`runnel`, with companion tools `runnel-transform` and `runnel-enrich`). An external orchestrator decides when and where to invoke it and reads the exit code and JSON output.

## The orchestrator contract

Every orchestrator integration relies on the following contract:

| Aspect | Contract |
|---|---|
| Exit codes | `0` succeeded (including idle runs and reused successes); `1` negative non-run lookup (`runnel status` returned `RNL-STATUS-RUN-NOT-FOUND`); `2` invalid configuration, invalid `--idempotency-key`, config pin mismatch, or command refused before starting (do not retry unchanged); `3` started run failed, stored failure returned again (`reused: true`), or another run holds the pipeline lease (`pipeline_active`); `4` run cancelled by SIGINT/SIGTERM/SIGHUP; `64` argument parser rejected CLI flags; `101` uncaught panic on main thread (writes `runnel_panic` on stderr, no outcome stored; lease expiry recovers it). |
| `--json` on stdout | On exit `0`, or when returning a stored terminal outcome (`reused: true`, including exit `3` or `4`), `runnel run --json` writes one JSON object to stdout: `run_id`, `status`, `reused`, `run_record`, `outputs`, `bigquery_outputs`, `duckdb_outputs`, `error_code`, and optional `idle`, `windows_remaining`, `idempotency_key`, `code` (on reused failure). On a fresh failure or pre-start refusal (exit `2`, `3`, `4`), the JSON error object (`code`, optional `run_id`, `idempotency_key`, `diagnostics`, `http_error`, `history_error`) is written to stderr instead. |
| Lifecycle events on stderr | One-line JSON events on stderr: `runnel_run_lifecycle` per selected stream (`phase` `invocation` or `run`, `state` `started`, `succeeded`, `idle`, `failed`, or `cancelled`, `run_id`, `error_code`), `runnel_run_terminal` once per run, `runnel_run_progress` during GCS extraction, and `runnel_panic` on panic. Control verbosity with `--log-level`, `--quiet`, `RUNNEL_LOG_LEVEL`, or `RUNNEL_QUIET=1`. |
| `--idempotency-key` | 1 to 128 ASCII letters, digits, `.`, `_`, `:`, or `-`. Derives a deterministic UUIDv5 `run_id` from `(pipeline_id, key)`. **Idle runs** (`idle: true`, `run_record: null` on GCS): no outcome record is stored, so repeating the key runs again and `runnel status` answers `RNL-STATUS-RUN-NOT-FOUND`. **Failed keys**: a terminal failure is final for its key (re-running returns `reused: true` with exit `3`), so a retry after failure requires a **new** key—except when the previous attempt was killed (SIGKILL/OOM) and ended by lease expiry (`ended_by_expiry`), in which case GCS and DuckDB allow up to 3 attempts under the same key (BigQuery does not). |
| `runnel serve` HTTP auth | Non-loopback binds (`0.0.0.0`, including Cloud Run) require `RUNNEL_SERVE_AUTH_TOKEN` (`RUNNEL_TRANSFORM_SERVE_TOKEN` for `runnel-transform serve`) of at least 32 bytes of printable ASCII with no space or newline (generate it with `openssl rand -base64 32 \| tr -d '\n'` and store it without a trailing newline; a shorter token fails startup with `RNL-SERVE-AUTH-TOKEN-TOO-SHORT`, one with a space, newline or control byte with `RNL-SERVE-AUTH-TOKEN-MALFORMED`, both exit `2`). Callers send the token in `X-Runnel-Token` (`X-Runnel-Transform-Token` for `runnel-transform serve`; overridable via `RUNNEL_SERVE_AUTH_HEADER`/`RUNNEL_TRANSFORM_SERVE_TOKEN_HEADER`, never `Authorization`) or `Authorization: Bearer <token>` when no IAM proxy uses `Authorization`. Behind a private Cloud Run service, send the Google OIDC identity token in `Authorization: Bearer <id-token>` and the serve token in `X-Runnel-Token` (or `X-Runnel-Transform-Token`). `GET /healthz` and `GET /readyz` stay unauthenticated on a dedicated probe pool; `POST /pubsub` and `runnel-transform serve`'s `POST /commit` stay behind the token, so Pub/Sub push and Eventarc cannot call them until Google identity-token verification exists. A Cloud Run Job has no HTTP endpoint and is protected by IAM on the Job alone. |
| `runnel status` | Read-only lookup by commit pointer: `runnel status --pipeline <file> --run-id <uuid> --json`. Exits `0` with `state` (`pending`, `succeeded`, `failed`, or `cancelled`), `1` for `RNL-STATUS-RUN-NOT-FOUND`, or `2` for an invalid run id (`RNL-STATUS-RUN-ID-INVALID`) or an unavailable store (`RNL-STATUS-UNAVAILABLE`). Over HTTP, `runnel serve` exposes `GET /status?run_id=<uuid>` (`200`, `404 run_not_found`, `400 run_id_invalid`, `502 status_unavailable`, or `501` for Runnel Transform pipelines), also gated by the serve token. |
| Cancellation on SIGTERM | `runnel run` installs its signal handler at startup (`SIGINT`, `SIGTERM`, `SIGHUP`), stops cooperatively at the next checkpoint or page boundary, records `cancelled`, and exits `4`. `runnel serve` uses a **9-second** shutdown drain grace (`SHUTDOWN_GRACE`, reserving up to 1 s for OTel export when telemetry is active) before Cloud Run's 10 s SIGKILL, forwards SIGTERM to child processes, and waits within that grace. |
| One active run per pipeline | Enforced by a fenced lease in the pipeline's commit pointer (90 s TTL renewed every 10 s on object stores). A concurrent start on the same pipeline exits `3` with `error_code: pipeline_active` (`502` over HTTP). Different pipelines run in parallel (except DuckDB pipelines sharing one database file). |

## Supported shapes by orchestrator

### cron and systemd

- **Templates**: [`deploy/systemd/runnel.service`](../../deploy/systemd/runnel.service), [`deploy/systemd/runnel.timer`](../../deploy/systemd/runnel.timer).
- **Status**: Example only (not run in CI).
- **How it works**: A `Type=oneshot` systemd service runs `runnel run --pipeline /etc/runnel/pipeline.yaml --json` under `DynamicUser=yes` (which implies `ProtectSystem=strict`, `ProtectHome=read-only`, `PrivateTmp=yes`, and `NoNewPrivileges=yes`), `StateDirectory=runnel` (providing writable `/var/lib/runnel`, plus documented `ReadWritePaths=` for external `local` or `duckdb` destination paths), `MemoryMax=512M`, `Restart=no`, and `TimeoutStopSec=15s`. A systemd timer triggers it on `OnCalendar=*:0/15` with `Persistent=true`.

### Docker Compose

- **Templates**: [`deploy/compose/compose.yaml`](../../deploy/compose/compose.yaml), [`deploy/compose/.env.example`](../../deploy/compose/.env.example).
- **Status**: Example only. Validated as a file; not run (see [Docker Compose](docker-compose.md)).
- **How it works**: One load of the bundled PokeAPI source into PostgreSQL 17 with `runnel run`, in an image built from `deploy/Dockerfile` with `http,postgres-destination`. The password is an `env:` reference. Compose runs the load once; a scheduler repeats it.

### Kubernetes CronJob

- **Templates**: [`deploy/gcp/gke-cronjob.yaml`](../../deploy/gcp/gke-cronjob.yaml), [`deploy/gcp/gke-deployment.yaml`](../../deploy/gcp/gke-deployment.yaml), [`deploy/gcp/gke-networkpolicy.yaml`](../../deploy/gcp/gke-networkpolicy.yaml).
- **Status**: Example only (no Kubernetes cluster run has been performed).
- **How it works**: Runs one pipeline per CronJob with `concurrencyPolicy: Forbid`, `backoffLimit: 0`, `activeDeadlineSeconds: 840`, `terminationGracePeriodSeconds: 30`, UID/GID `65532`, `/tmp` `emptyDir`, ConfigMap bundle layout under `/etc/runnel/config`, and `--idempotency-key $(RUNNEL_JOB_NAME)` via the Downward API `job-name` label. See [Kubernetes deployment](kubernetes.md).

### Cloud Scheduler

- **Templates**: [`deploy/orchestrators/cloud-scheduler/README.md`](../../deploy/orchestrators/cloud-scheduler/README.md), [`deploy/gcp/cloud-run-job.yaml`](../../deploy/gcp/cloud-run-job.yaml), [`deploy/gcp/cloud-run-service.yaml`](../../deploy/gcp/cloud-run-service.yaml).
- **Status**: **Measured** on Cloud Run for `runnel serve` at 30 s, 60 s, and hourly cadences ([Cloud Run scheduling](cloud-run-scheduling.md#measured-a-60-second-cadence-on-cloud-run)). Cloud Run Job scheduling is documented from the deployment contract and untested in CI.
- **How it works**: Either targets a Cloud Run Job (`jobs.run` with OAuth; no HTTP endpoint, protected by IAM on the Job only) for long runs/backfills, or posts to `runnel serve` (`POST /run` with `oidcToken` for Cloud Run IAM and `X-Runnel-Token` for the `>= 32`-byte serve token; Scheduler stores header strings in plain text, so rotate with `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN`). Pub/Sub push and Eventarc cannot supply the serve token, so `POST /pubsub` and `runnel-transform serve`'s `POST /commit` are unusable behind the token. `runnel serve` derives `scheduler:<ScheduleTime>` from `X-CloudScheduler-ScheduleTime` and supports sub-minute `interval_seconds` loops.

### Google Workflows

- **Templates**: [`deploy/orchestrators/google-workflows/runnel-run.yaml`](../../deploy/orchestrators/google-workflows/runnel-run.yaml) (Cloud Run Job), [`deploy/orchestrators/google-workflows/runnel-serve.yaml`](../../deploy/orchestrators/google-workflows/runnel-serve.yaml) (`runnel serve` over HTTP).
- **Status**: Example only (not run in CI or against GCP).
- **How it works**: `runnel-run.yaml` invokes `googleapis.run.v2.projects.locations.jobs.run` with container argument overrides (`run`, `--pipeline`, `--idempotency-key`, `--json`) and `connector_params.timeout: 3660`, using Cloud Run IAM only (`run.jobs.run`, `run.jobs.runWithOverrides`, `run.executions.get`, `run.operations.get`). `runnel-serve.yaml` reads the `>= 32`-byte serve token from Secret Manager via `accessString` (never hardcoded) and calls `http.post` with `auth: {type: OIDC}` (`Authorization`) and `headers: {X-Runnel-Token: ...}`.

### Cloud Composer and Airflow

- **Templates**: [`deploy/orchestrators/airflow/runnel_cloud_run_dag.py`](../../deploy/orchestrators/airflow/runnel_cloud_run_dag.py) (Cloud Run Job), [`deploy/orchestrators/airflow/runnel_kubernetes_dag.py`](../../deploy/orchestrators/airflow/runnel_kubernetes_dag.py) (GKE Pod), [`deploy/orchestrators/airflow/runnel_serve_http_dag.py`](../../deploy/orchestrators/airflow/runnel_serve_http_dag.py) (`runnel serve` over HTTP).
- **Status**: Example only (syntax-checked with `py_compile`; not run in CI or against Airflow/Composer).
- **How it works**: `CloudRunExecuteJobOperator` (protected by IAM on the Job only) or `KubernetesPodOperator` (runs `runnel run` with no HTTP endpoint) pass `airflow-{{ dag.dag_id }}-{{ ts_nodash }}-try-{{ ti.try_number }}` so retries use a fresh key rather than hitting a stored terminal failure (`reused: true`, exit `3`), avoiding `{{ run_id }}` because `+` is rejected by `--idempotency-key`. `runnel_serve_http_dag.py` loads the serve token from an Airflow Connection password or Variable, mints a Google OIDC identity token in `Authorization: Bearer`, and sends the serve token in `X-Runnel-Token`.

### Dagster

- **Templates**: [`deploy/orchestrators/dagster/runnel_asset.py`](../../deploy/orchestrators/dagster/runnel_asset.py) (subprocess `runnel run`), [`deploy/orchestrators/dagster/runnel_serve_asset.py`](../../deploy/orchestrators/dagster/runnel_serve_asset.py) (`runnel serve` over HTTP).
- **Status**: Example only (syntax-checked with `py_compile`; not run in CI or against Dagster). See [Dagster orchestration](dagster-orchestration.md) for the local CLI tests that exercised exit codes and key reuse.
- **How it works**: `runnel_asset.py` invokes `runnel run --pipeline ... --idempotency-key dagster-<run_id>-retry-<retry_number> --json` as a subprocess (no HTTP endpoint), logs stderr events, selects the structured error object (`code` without `severity`), distinguishes exit `2` and `3`, and emits `MaterializeResult` metadata. `runnel_serve_asset.py` uses a `ConfigurableResource` (`EnvVar("RUNNEL_SERVE_AUTH_TOKEN")`) to send `Authorization: Bearer <id-token>` (on private Cloud Run) plus `X-Runnel-Token`.

## Measurement status

- **Measured against GCP**: Cloud Scheduler triggering `runnel serve` on Cloud Run (`us-central1`, 2026-11-20/21; see [Cloud Run scheduling](cloud-run-scheduling.md)).
- **Exercised locally**: `runnel run --idempotency-key` reuse, exit codes `0`, `2`, and `3`, and `GET /status` against DuckDB ([Dagster orchestration](dagster-orchestration.md#not-verified-here)).
- **Examples only (untested in CI or clusters)**: systemd, Docker Compose, Kubernetes CronJob/Deployment, Google Workflows, Cloud Composer / Airflow DAGs, the Dagster assets, and all `X-Runnel-Token` HTTP caller examples against a live Cloud Run revision.
