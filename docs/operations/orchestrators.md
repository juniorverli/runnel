# Orchestrators

Runnel stays a single-process CLI (`runnel`, with companion tools `runnel-transform` and `runnel-enrich`). An external orchestrator decides when and where to invoke it and reads the exit code and JSON output.

## The orchestrator contract

Every orchestrator integration relies on the following contract:

| Aspect | Contract |
|---|---|
| Exit codes | `0` succeeded (including idle runs and reused successes); `1` negative non-run lookup (`runnel status` returned `RNL-STATUS-RUN-NOT-FOUND`); `2` invalid configuration, invalid `--idempotency-key`, config pin mismatch, or command refused before starting (do not retry unchanged); `3` started run failed, or stored failure returned again (`reused: true`); `4` run cancelled by SIGINT/SIGTERM/SIGHUP; `64` argument parser rejected CLI flags; `75` refused because another run holds the pipeline lease (`pipeline_active`), nothing started, retry later with the same key; `101` uncaught panic on main thread (writes `runnel_panic` on stderr, no outcome stored; lease expiry recovers it). |
| `--json` on stdout | On exit `0`, or when returning a stored terminal outcome (`reused: true`, including exit `3` or `4`), `runnel run --json` writes one JSON object to stdout: `run_id`, `status`, `reused`, `run_record`, `outputs`, `bigquery_outputs`, `duckdb_outputs`, `error_code`, and optional `idle`, `windows_remaining`, `idempotency_key`, `code` (on reused failure). On a fresh failure or pre-start refusal (exit `2`, `3`, `4`), stdout carries one JSON error object (`code`, optional `run_id`, `idempotency_key`, `diagnostics`, `http_error`, `history_error`) in place of the result, and stderr carries the text diagnostic with its code: `Run <id>: <code>` or `<code>`, then any hint and diagnostics. |
| Lifecycle events on stderr | One-line JSON events on stderr: `runnel_run_lifecycle` per selected stream (`phase` `invocation` or `run`, `state` `started`, `succeeded`, `idle`, `failed`, or `cancelled`, `run_id`, `error_code`), `runnel_run_terminal` once per run, `runnel_run_progress` during GCS extraction, and `runnel_panic` on panic. Control verbosity with `--log-level`, `--quiet`, `RUNNEL_LOG_LEVEL`, or `RUNNEL_QUIET=1`. |
| `--idempotency-key` | 1 to 128 ASCII letters, digits, `.`, `_`, `:`, or `-`. Derives a deterministic UUIDv5 `run_id` from `(pipeline_id, key)`. **Idle runs** (`idle: true`, `run_record: null` on GCS): no outcome record is stored, so repeating the key runs again and `runnel status` answers `RNL-STATUS-RUN-NOT-FOUND`. **Failed keys**: a terminal failure is final for its key (re-running returns `reused: true` with exit `3`), so a retry after failure requires a **new** key—except when the previous attempt was killed (SIGKILL/OOM) and ended by lease expiry (`ended_by_expiry`), in which case GCS and DuckDB allow up to 3 attempts under the same key (BigQuery does not). |
| `runnel serve` HTTP auth | Non-loopback binds (`0.0.0.0`, including Cloud Run) require `RUNNEL_SERVE_AUTH_TOKEN` (`RUNNEL_TRANSFORM_SERVE_TOKEN` for `runnel-transform serve`) of at least 32 bytes of printable ASCII with no space or newline (generate it with `openssl rand -base64 32 \| tr -d '\n'` and store it without a trailing newline; a shorter token fails startup with `RNL-SERVE-AUTH-TOKEN-TOO-SHORT`, one with a space, newline or control byte with `RNL-SERVE-AUTH-TOKEN-MALFORMED`, both exit `2`). Callers send the token in `X-Runnel-Token` (`X-Runnel-Transform-Token` for `runnel-transform serve`; overridable via `RUNNEL_SERVE_AUTH_HEADER`/`RUNNEL_TRANSFORM_SERVE_TOKEN_HEADER`, never `Authorization`) or `Authorization: Bearer <token>` when no IAM proxy uses `Authorization`. Behind a private Cloud Run service, send the Google OIDC identity token in `Authorization: Bearer <id-token>` and the serve token in `X-Runnel-Token` (or `X-Runnel-Transform-Token`). `GET /healthz` and `GET /readyz` stay unauthenticated on a dedicated probe pool; `POST /pubsub` and `runnel-transform serve`'s `POST /commit` stay behind the token, so Pub/Sub push and Eventarc cannot call them until Google identity-token verification exists. A Cloud Run Job has no HTTP endpoint and is protected by IAM on the Job alone. |
| `runnel status` | Read-only lookup by commit pointer: `runnel status --pipeline <file> --run-id <uuid> --json`. Exits `0` with `state` (`pending`, `succeeded`, `failed`, or `cancelled`), `1` for `RNL-STATUS-RUN-NOT-FOUND`, or `2` for an invalid run id (`RNL-STATUS-RUN-ID-INVALID`) or an unavailable store (`RNL-STATUS-UNAVAILABLE`). Without `--run-id` it lists the newest runs of the pipeline (`--limit`), which is how a sensor finds the latest run without knowing its id (the list and its fields are in [Run status and logs](run-status-and-logs.md)). Over HTTP, `runnel serve` exposes `GET /status?run_id=<uuid>` for one run and `GET /status` or `GET /status?limit=<n>` for the list (`200`, `404 run_not_found`, `400 run_id_invalid` or `400 limit_invalid`, `502 status_unavailable`, or `501` for Runnel Transform pipelines), also gated by the serve token. |
| Cancellation on SIGTERM | `runnel run` installs its signal handler at startup (`SIGINT`, `SIGTERM`, `SIGHUP`), stops cooperatively at the next checkpoint or page boundary, records `cancelled`, and exits `4`. `runnel serve` uses a **9-second** shutdown drain grace (`SHUTDOWN_GRACE`, reserving up to 1 s for OTel export when telemetry is active) before Cloud Run's 10 s SIGKILL, forwards SIGTERM to child processes, and waits within that grace. |
| One active run per pipeline | Enforced by a fenced lease in the pipeline's commit pointer (90 s TTL renewed every 10 s on object stores). A concurrent start on the same pipeline exits `75` with `error_code: pipeline_active` (`502` over HTTP). Different pipelines run in parallel (except DuckDB pipelines sharing one database file). |

## What an orchestrator needs and what Runnel gives

| Need | What Runnel gives | Gap |
|---|---|---|
| Idempotent run key | `--idempotency-key`; one run id per `(pipeline, key)`; the same key returns the stored outcome with `reused: true`. `runnel serve` takes `x-runnel-idempotency-key`, and derives `scheduler:<ScheduleTime>` from Cloud Scheduler, `pubsub-<messageId>` and `interval:<tick>`. | A terminal failure is final for its key, so a wrapper that can read the result moves to a new key after a failure and keeps the key after a lost acknowledgement. See [Keys and retries](#keys-and-retries). |
| Exit codes | `0`, `1`, `2`, `3`, `4`, `64`, `75`, `101` as in the contract table. | Exit `3` covers two situations: a failed run (new key) and `commit_outcome_unknown` (check `runnel status` before any retry); a runner that sees only an exit code cannot tell them apart. A lease held by another run, which needs a retry later with the same key, exits `75`. |
| Machine-readable result | `--json`: one object on stdout for a success and for a stored outcome. | A Cloud Run Job or a container task returns no JSON to the orchestrator, only success or failure. |
| Logs | One-line JSON events on stderr (`runnel_run_lifecycle`, `runnel_run_terminal`, `runnel_run_progress`, `runnel_panic`). On Cloud Logging, filter on `jsonPayload.run_id`. | None. |
| Cancellation | SIGINT, SIGTERM and SIGHUP stop the run at the next checkpoint, record `cancelled` and exit `4`. A killed instance is recovered after lease expiry (90 s on object stores). | Where the runner kills after a short grace (Cloud Run: the contract table says 10 s), a cancel often ends as lease-expiry recovery, which is safe and slower. |
| Backfill ranges | Catch-up: the live cursor chained with `--max-runs` while `windows_remaining`. Repair: `runnel repair plan`, `run`, `list` and `abandon` for a named range `[from, to)` of one stream; the same command continues. | `runnel run` has no `--from` or `--to`: it reads from the committed cursor to now, so an orchestrator's logical date, data interval or partition never selects data. Repair refuses several stream shapes; it is stable on the destinations with a proof in the Gate, experimental on `snowflake` and `redshift`, and refused (`RNL-REPAIR-DESTINATION-UNSUPPORTED`) on `bigquery`, `databricks`, `clickhouse`, `kafka`, `pubsub`, `sheets` and `devnull` ([support table](../reference/repair.md#support-by-destination-and-operation)). |
| Sensors and asset events | A GCS destination with `events` publishes CloudEvents to Pub/Sub, including `run.committed` when `commit_notifications` is on. `runnel status --run-id` and `GET /status?run_id=` for one run; `runnel status` and `GET /status` without a run id list the newest runs on every control store `status` supports. | Idle runs on GCS and S3 store no record, so the list does not show them. Pub/Sub exists for GCS only. |
| Retries without a duplicate effect | The cursor and the data commit together; a retry reads from the committed cursor. Concurrent starts are refused by the lease. | See [Keys and retries](#keys-and-retries): a retry is harmless for an incremental stream with a cursor, and not for `full_refresh` with `append`. Delivery is at-least-once, so `lookback_window` and evicted partitions repeat rows. |

## Run id and keys

A caller that wants to ask `runnel status` about its own key needs the run id. It is derived, not assigned:

```text
run_id = UUIDv5(namespace = URL namespace, name = "runnel:pipeline:{pipeline_id}:invocation:{key}")
```

`{pipeline_id}` is the `id` of the Pipeline document and `{key}` is the `--idempotency-key` as given. The `n`th run of a `--max-runs` chain (from 1) uses the key `<key>:<n>`: the first run uses `<key>` itself, the second `<key>:2`. A retry key such as `<key>-r1` is a different key and so a different run. Golden vectors, for the pipeline `example-pipeline`:

| Key | Run id |
|---|---|
| `airflow-demo-1` | `4292e6a0-80d6-58ea-9fab-5429880617b9` |
| `airflow-demo-1:2` (second run of a chain) | `158d271f-35f4-5f1b-a72e-d763707216d8` |
| `airflow-demo-1-r1` | `96f4ee55-b6ef-59da-b711-bc984d108351` |

A unit test in `common/runtime` derives these three values from the code and checks that this page quotes them, so the page cannot drift from the code. To compute one:

```sh
python3 -c 'import sys, uuid; print(uuid.uuid5(uuid.NAMESPACE_URL, "runnel:pipeline:%s:invocation:%s" % (sys.argv[1], sys.argv[2])))' example-pipeline airflow-demo-1
```

`run_id` in the [result classifier](#the-result-classifier) does the same. Then `runnel status --pipeline <file> --run-id <id> --json` (or `GET /status?run_id=<id>` on `runnel serve`) reads the outcome of a Cloud Run Job, an ECS task or a pod, which returns no JSON of its own. Two limits:

- **Idle runs** store no record on GCS and S3, so `runnel status` answers `RNL-STATUS-RUN-NOT-FOUND` for them; read that as "nothing new", not as "never ran", when the task itself succeeded.
- **Keys** are 1 to 128 ASCII letters, digits, `.`, `_`, `:` or `-`. A key with any other character exits `2`.

## Keys and retries

A run reads from the committed cursor to now. An orchestrator's logical date, data interval or partition key therefore never selects data: it only labels the trigger and de-duplicates it. Use one asset or task per pipeline, not partitioned. Airflow `catchup` and backfills, and Dagster partition backfills, re-run the same extraction from the cursor; they are not range extraction. For a range, use [`runnel repair`](../reference/repair.md).

Behaviour of one key:

- After a success, the same key returns `reused: true` and exit `0`, and runs nothing.
- During a run, the same key exits `75` with `error_code: pipeline_active` and starts nothing.
- After a failure, the same key returns the stored failure (`reused: true`, exit `3`). A retry needs a new key, except after a killed attempt that ended by lease expiry, where GCS and DuckDB allow up to three attempts under the same key.

Policy for a wrapper that can read the result (a subprocess, or `runnel serve` over HTTP):

1. Start with a stable key per trigger (the schedule slot or the orchestrator's execution id).
2. On a stored failure (`reused: true`, exit `3`) or a killed attempt, retry with `<key>-r<n>`.
3. On `pipeline_active`, wait and keep the key.
4. Do not retry exit `2` or `64`: the input must change first.

A wrapper that cannot read the result (a Cloud Run Job alone, a container task alone) uses one key per try. That is safe for an incremental stream with a cursor: a retry after a lost acknowledgement costs one idle or small run. It is not safe for `full_refresh` with `append`, which delivers everything again; give such a pipeline a stable key and handle failure by hand.

The key stays within 128 characters. A long Airflow `dag_id` plus a run id can pass that and exit `2` (`RNL-RUN-IDEMPOTENCY-KEY-INVALID`); build the key from short parts.

A streaming plan chains micro-batches for as long as its session lasts, so it is a long-lived process (a Deployment, `runnel serve`, or a container service). Do not wrap it in a task with a timeout.

## The result classifier

[`deploy/orchestrators/lib/runnel_result.py`](../../deploy/orchestrators/lib/runnel_result.py) turns the exit code, stdout and stderr of one `runnel run --json` process into one outcome, so a wrapper does not scan for the error object itself. It uses the standard library only; copy the file next to the DAG, asset or flow that uses it. The table in its docstring is the rule:

| Kind | Exit | Retryable | Next key |
|---|---|---|---|
| `succeeded`, `idle`, `reused_success` | `0` | no | none |
| `refused` | `2`, `64` | no | none |
| `busy` (`pipeline_active`) | `75` (`3` from a build before the exit code existed) | yes | keep the key |
| `failed` (including a stored failure, `reused: true`) | `3` | yes, unless the run says `retryable: false` (`retry_class` `config` or `input`) | a new key, `<key>-r<n>`; none when not retryable |
| `unknown_outcome` (`commit_outcome_unknown`, a killed process, exit `0` without a result) | `3`, a signal, other | yes, after `runnel status` | keep the key |
| `cancelled` | `4` | yes | a new key |
| `panic` | `101` | yes | a new key |

A failed run's JSON carries `retryable` and `retry_class` ([Can this failure be retried](run-status-and-logs.md#can-this-failure-be-retried)); the outcome keeps `retry_class`, and a failure that carries neither field is retryable as before.

A new key is safe for an incremental stream with a cursor and not for `full_refresh` with `append` ([Keys and retries](#keys-and-retries)). `next_idempotency_key` builds the key and refuses what `runnel` would refuse.

`deploy/orchestrators/fixtures/` holds one case per kind, and `deploy/orchestrators/tests/test_runnel_result.py` replays them with `pytest`. **The fixtures are written by hand from the source, not recorded from a binary** (each file says `"recorded": false`); replace them with recorded runs one at a time. The Dagster subprocess asset uses the classifier.

## Backfill: ranges are repairs

An orchestrator's backfill, `catchup` or partition range does not select data (see [Keys and retries](#keys-and-retries)). To extract a named period of one stream again, run [`runnel repair`](../reference/repair.md), which is stable on the destinations with a proof in the Gate ([evidence](../reference/repair.md#evidence-per-destination)) and experimental on `snowflake` and `redshift`:

1. `runnel repair plan --pipeline <file> --stream <name> --from <instant> --to <instant>` resolves the defaults and prints the `run_arguments`.
2. `runnel repair run` with those arguments commits the range one window at a time and never moves the live cursor.
3. The same command, run again, continues the repair and reports `complete` when nothing is left. A different range or `--dedup` is a different repair. A repair has no idempotency key, so a task retry is safe.

Expect these refusals before anything runs: `RNL-REPAIR-TO-AHEAD-OF-CURSOR` (`to` is later than the live cursor), `RNL-REPAIR-BEFORE-START-DATE` (`from` is before the stream's start date), and `RNL-REPAIR-DESTINATION-UNSUPPORTED`. The repair refuses full-refresh streams, id and sync-token cursors, streams with a `files` block and the overwrite write modes; child streams, partitioned streams and asynchronous job streams are repaired (see [Streams with partitions](../reference/repair.md#streams-with-partitions)). An `append_deduped` stream is repaired without `--dedup`; any value is refused.

Examples that run it from an orchestrator: [`deploy/orchestrators/airflow/runnel_repair_dag.py`](../../deploy/orchestrators/airflow/runnel_repair_dag.py) (a DAG with parameters, no schedule) and [`deploy/orchestrators/dagster/runnel_repair_job.py`](../../deploy/orchestrators/dagster/runnel_repair_job.py) (a job with run config). Neither ran; they claim no partitions.

## Supported shapes by orchestrator

### cron and systemd

- **Templates**: [`deploy/systemd/runnel.service`](../../deploy/systemd/runnel.service), [`deploy/systemd/runnel.timer`](../../deploy/systemd/runnel.timer).
- **Status**: Example only (not run in CI).
- **How it works**: A `Type=oneshot` systemd service runs `runnel run --pipeline /etc/runnel/pipelines/example-pipeline/pipeline.yaml --json` (the bundle is `/etc/runnel`: the Pipeline under `pipelines/<id>/` and its source manifest under `manifests/<id>/`) under `DynamicUser=yes` (which implies `ProtectSystem=strict`, `ProtectHome=read-only`, `PrivateTmp=yes`, and `NoNewPrivileges=yes`), `StateDirectory=runnel` (providing writable `/var/lib/runnel`, plus documented `ReadWritePaths=` for external `local` or `duckdb` destination paths), `MemoryMax=512M`, `Restart=no`, and `TimeoutStopSec=15s`. A systemd timer triggers it on `OnCalendar=*:0/15` with `Persistent=true`. The service sets no idempotency key, so each tick runs under a fresh one, and has `OnFailure=runnel-failed@%n.service`, which starts [`deploy/systemd/runnel-failed@.service`](../../deploy/systemd/runnel-failed@.service): replace its one `logger` line with your notification. To read the terminal event of each run, use `journalctl -u runnel -o cat | jq -c 'select(.message == "runnel_run_terminal")'`. Statements about systemd are unverified.

### Docker Compose

- **Templates**: [`deploy/compose/compose.yaml`](../../deploy/compose/compose.yaml), [`deploy/compose/.env.example`](../../deploy/compose/.env.example).
- **Status**: Example only. Validated as a file; not run (see [Docker Compose](docker-compose.md)).
- **How it works**: One load of the bundled PokeAPI source into PostgreSQL 17 with `runnel run`, in an image built from `deploy/Dockerfile` with `http,postgres-destination`. The password is an `env:` reference. Compose runs the load once; a scheduler repeats it.

### Kubernetes CronJob

- **Templates**: [`deploy/gcp/gke-cronjob.yaml`](../../deploy/gcp/gke-cronjob.yaml), [`deploy/gcp/gke-deployment.yaml`](../../deploy/gcp/gke-deployment.yaml), [`deploy/gcp/gke-networkpolicy.yaml`](../../deploy/gcp/gke-networkpolicy.yaml).
- **Status**: Example only. A hosted job applies the CronJob and the short-interval Deployment to a kind cluster with a test image ([What the hosted job checks](#what-the-hosted-job-checks)); **that job has not run yet**, so no cluster run has been performed.
- **How it works**: Runs one pipeline per CronJob with `concurrencyPolicy: Forbid`, `backoffLimit: 0`, `activeDeadlineSeconds: 840`, `terminationGracePeriodSeconds: 30`, UID/GID `65532`, `/tmp` `emptyDir`, ConfigMap bundle layout under `/etc/runnel/config`, and `--idempotency-key $(RUNNEL_JOB_NAME)` via the Downward API `job-name` label. See [Kubernetes deployment](kubernetes.md).

### Cloud Scheduler

- **Templates**: [`deploy/orchestrators/cloud-scheduler/README.md`](../../deploy/orchestrators/cloud-scheduler/README.md), [`deploy/gcp/cloud-run-job.yaml`](../../deploy/gcp/cloud-run-job.yaml), [`deploy/gcp/cloud-run-service.yaml`](../../deploy/gcp/cloud-run-service.yaml).
- **Status**: **Measured** on Cloud Run for `runnel serve` at 30 s, 60 s, and hourly cadences ([Cloud Run scheduling](cloud-run-scheduling.md#measured-a-60-second-cadence-on-cloud-run)). Cloud Run Job scheduling is documented from the deployment contract and untested in CI.
- **How it works**: Either targets a Cloud Run Job (`jobs.run` with OAuth; no HTTP endpoint, protected by IAM on the Job only) for long runs/backfills, or posts to `runnel serve` (`POST /run` with `oidcToken` for Cloud Run IAM and `X-Runnel-Token` for the `>= 32`-byte serve token; Scheduler stores header strings in plain text, so rotate with `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN`). Pub/Sub push and Eventarc cannot supply the serve token, so `POST /pubsub` and `runnel-transform serve`'s `POST /commit` are unusable behind the token. `runnel serve` derives `scheduler:<ScheduleTime>` from `X-CloudScheduler-ScheduleTime` and supports sub-minute `interval_seconds` loops.
- **Key and retries on the Job path**: a Job execution started by the Scheduler gets a fresh random idempotency key (the Scheduler does not pass the schedule time into the Job), so a duplicate delivery becomes a second run. The lease and the cursor keep that harmless for an incremental stream, and not for `full_refresh` with `append` (see [Keys and retries](#keys-and-retries)). Keep `maxRetries: 0` on the Job: a task retry reuses the key and returns the stored failure instead of running again. For schedules under an hour, the `runnel serve` path is the one with measurements.

### Google Workflows

- **Templates**: [`deploy/orchestrators/google-workflows/runnel-run.yaml`](../../deploy/orchestrators/google-workflows/runnel-run.yaml) (Cloud Run Job), [`deploy/orchestrators/google-workflows/runnel-serve.yaml`](../../deploy/orchestrators/google-workflows/runnel-serve.yaml) (`runnel serve` over HTTP).
- **Status**: Example only (not run in CI or against GCP).
- **How it works**: `runnel-run.yaml` invokes `googleapis.run.v2.projects.locations.jobs.run` with container argument overrides (`run`, `--pipeline`, `--idempotency-key`, `--json`) and `connector_params.timeout: 3660`, using Cloud Run IAM only (`run.jobs.run`, `run.jobs.runWithOverrides`, `run.executions.get`, `run.operations.get`). `runnel-serve.yaml` reads the `>= 32`-byte serve token from Secret Manager via `accessString` (never hardcoded) and calls `http.post` with `auth: {type: OIDC}` (`Authorization`) and `headers: {X-Runnel-Token: ...}`.

### Cloud Composer and Airflow

- **Templates**: [`deploy/orchestrators/airflow/runnel_cloud_run_dag.py`](../../deploy/orchestrators/airflow/runnel_cloud_run_dag.py) (Cloud Run Job), [`deploy/orchestrators/airflow/runnel_kubernetes_dag.py`](../../deploy/orchestrators/airflow/runnel_kubernetes_dag.py) (GKE Pod), [`deploy/orchestrators/airflow/runnel_serve_http_dag.py`](../../deploy/orchestrators/airflow/runnel_serve_http_dag.py) (`runnel serve` over HTTP).
- **Status**: Example only (syntax-checked with `py_compile`; not run in CI or against Airflow/Composer).
- **How it works**: `CloudRunExecuteJobOperator` (protected by IAM on the Job only) or `KubernetesPodOperator` (runs `runnel run` with no HTTP endpoint) pass `airflow-<dag_id, first 40 characters>-<run_id with + as p>-try-<try number>`: one key per try, because a Job or a pod returns an exit status and no JSON. The `+` of an Airflow run id is refused by `--idempotency-key`, and the key must stay within 128 characters. Both set `execution_timeout`. `runnel_serve_http_dag.py` loads the serve token from an Airflow Connection password or Variable, mints a Google OIDC identity token in `Authorization: Bearer`, sends the serve token in `X-Runnel-Token`, reads the body of every answer, waits and keeps the key on `503` and on `502` with `pipeline_active`, and ends the task without a retry (`AirflowFailException`) on `400` and `401`.
- **Unverified**: that `ti.try_number` is 1 in the first try (it differs between Airflow versions), that the Jinja `replace` filter works in these fields, that run ids are unique per trigger, that `AirflowFailException` is not retried, and that `deferrable=True` is available on the Cloud Run operator you pin. Render the key for tries 1 and 2 against your Airflow version first.

### AWS (EventBridge Scheduler, ECS Fargate, Step Functions)

- **Document**: [Scheduling on AWS](aws-scheduling.md): a task definition fragment, a scheduler input with the schedule time in the key, a stopped-task alarm, a state machine and the Lambda position.
- **Status**: Documented from the contract, **not run**. No file creates AWS resources, and every statement about AWS is unverified. The `s3` destination is Emulator-tested only.

### Argo Workflows

- **Templates**: [`deploy/orchestrators/argo/runnel-cronworkflow.yaml`](../../deploy/orchestrators/argo/runnel-cronworkflow.yaml).
- **Status**: Example only (not run, not linted). Every statement about Argo is unverified.
- **How it works**: A `CronWorkflow` with `concurrencyPolicy: Forbid` runs one container. The key is `{{workflow.name}}-r{{retries}}`, and a `retryStrategy` expression skips the retry on exits `2` and `64`. Argo sees only the exit code: it retries exit `3` (a failed run) and exit `75` (the pipeline is held by another run) alike, each with a new key from `{{retries}}`, which is acceptable for an incremental stream with a cursor, and not for `full_refresh` with `append`.

### GitHub Actions

- **Templates**: [`deploy/orchestrators/github-actions/runnel.yml`](../../deploy/orchestrators/github-actions/runnel.yml).
- **Status**: Example only (not run, not checked with `actionlint`). Every statement about GitHub Actions is unverified.
- **How it works**: A scheduled workflow with a `concurrency` group and `cancel-in-progress: false` runs the pinned image with the key `gha-<run_id>-<run_attempt>` and writes the JSON result to the job summary. A manual re-run raises `run_attempt`, so it gets a new key. The schedule has a floor of 5 minutes, can start late or be dropped, and a public repository's schedule is disabled after 60 days without activity (all unverified): use it for small teams and loose cadences, and use `runnel serve` behind an external scheduler for a pipeline that must not miss a tick.

### Kestra

- **Templates**: [`deploy/orchestrators/kestra/runnel-flow.yaml`](../../deploy/orchestrators/kestra/runnel-flow.yaml).
- **Status**: Example only (not run). The task, trigger and runner type names are unverified.
- **How it works**: A flow with a `Schedule` trigger runs the image in a Docker task runner with the key `kestra-<execution id>`. It has no retry: a retry would reuse the key and return the stored failure.

### Prefect

- **Templates**: [`deploy/orchestrators/prefect/runnel_flow.py`](../../deploy/orchestrators/prefect/runnel_flow.py).
- **Status**: Example only (not run). Every statement about Prefect is unverified.
- **How it works**: A flow with one task runs `runnel run --json` with `Popen` and classifies the result with the [result classifier](#the-result-classifier). The key is `prefect-<flow run id>` and `-r<n>` on a task retry; the task retries only `failed`, `cancelled` and `panic` outcomes, and waits with the same key on `pipeline_active`. A deployment with a cron schedule on a work pool that holds the image schedules it.

### Dagster

- **Templates**: [`deploy/orchestrators/dagster/runnel_asset.py`](../../deploy/orchestrators/dagster/runnel_asset.py) (subprocess `runnel run`), [`deploy/orchestrators/dagster/runnel_multi_asset.py`](../../deploy/orchestrators/dagster/runnel_multi_asset.py) (one asset per stream from one run), [`deploy/orchestrators/dagster/runnel_serve_asset.py`](../../deploy/orchestrators/dagster/runnel_serve_asset.py) (`runnel serve` over HTTP).
- **Status**: Example only (syntax-checked with `py_compile`; not run in CI or against Dagster). The CLI behaviour the assets rely on (key reuse, exit codes `0`, `2` and `3`, `GET /status`) was exercised without Dagster; see [What was run](#what-was-run).
- **How it works**: `runnel_asset.py` starts `runnel run --pipeline ... --idempotency-key dagster-<run_id>[-r<retry_number>] --json` with `Popen` (no HTTP endpoint). It forwards SIGTERM to the child and waits 30 seconds before it kills, so Runnel can record `cancelled`. It logs the stderr events, picks the structured error object (`code` without `severity`), waits and keeps the key on `pipeline_active`, fails without a retry on exits `2` and `64`, and emits `MaterializeResult` metadata. `runnel_serve_asset.py` uses a `ConfigurableResource` (`EnvVar("RUNNEL_SERVE_AUTH_TOKEN")`) to send `Authorization: Bearer <id-token>` (on private Cloud Run) plus `X-Runnel-Token`, reads the body of every answer, and applies the same rules to `503`, `502`, `400` and `401`.
- **Unverified**: that `Failure(allow_retries=False)` skips the step retry policy, that a retry policy reuses `context.run_id` and numbers `context.retry_number`, how an interrupted step ends, and that `subprocess.run` kills its child with SIGKILL when interrupted.
- **A package**: [`deploy/orchestrators/dagster-runnel/`](../../deploy/orchestrators/dagster-runnel/README.md) holds the same rules as a `ConfigurableResource` and an asset factory (see [A package for each orchestrator](#a-package-for-each-orchestrator)). It is an example, unpublished and unverified.
- **One asset per stream**: `runnel_multi_asset.py` runs `runnel run` once and yields one `MaterializeResult` per stream from the `outputs` of the result. It is not partitioned: a partition would not select data. A stream with no output is reported with zero records.
- **State**: The cursor is stored with the destination, not in Dagster. Dagster needs no state of its own. A DuckDB file has one writer, so do not run two pipelines that write to the same file at the same time; use one file per pipeline, or serialize them.
- **A Cloud Run Job started from Dagster** fixes `--pipeline` in the Job and adds the per-run part (`--idempotency-key`, limits) as a container argument override on each execution. Overrides need the permission `run.jobs.runWithOverrides`, which a plain invoker role may lack (unverified here: check the role's permission list in the Google Cloud documentation). This repository ships no Terraform variable or role for it; grant the permission to the Dagster identity yourself, on the one Job. A Job execution returns an exit status and no JSON, so read the outcome with `runnel status` (see [Run status over HTTP](#run-status-over-http)).

## A package for each orchestrator

**Dagster: an example package, not published.** [`deploy/orchestrators/dagster-runnel/`](../../deploy/orchestrators/dagster-runnel/README.md) holds a resource (`RunnelResource`: `Popen`, SIGTERM forwarding, the key rule, a wait on `pipeline_active`), a `raise_unless_succeeded` that turns an outcome into a `Failure` with or without a retry, an asset factory (`runnel_assets`: one multi-asset per pipeline, one asset per stream), and a copy of the classifier. It carries the trove classifier `Private :: Do Not Upload` (which makes PyPI refuse an upload, unverified), has version `0.0.0`, and was written without a run against Dagster. It is there because Dagster is the orchestrator where the per-stream `outputs[]` of a run map onto assets, and because the example files repeat the same subprocess and key handling. A release, a version matrix against Dagster versions and a sensor over `runnel status` are not part of it.

**Airflow: no operator module.** The transport operators already exist for each shape (Cloud Run Job, Kubernetes pod, HTTP); what an Airflow DAG is missing is the classification of the result and the key rule, which the [classifier](#the-result-classifier) and the key section above give in about 50 lines that a DAG can import. A module of Runnel's own would add a second release train and a version matrix against Airflow versions and providers for that gap alone. It would become worth writing for something an operator cannot do today: a hook that chooses the Job, pod, Docker or serve shape; an `on_kill` that sends SIGTERM and waits; a deferrable trigger that polls `GET /status` without holding a worker; a sensor over `runnel status`; per-stream records in XCom. None of that is written, and each of these Airflow capabilities is **unverified** (from memory of the Airflow documentation).

## Run status over HTTP

`runnel serve` answers `GET /status?run_id=<uuid>` (one run) and `GET /status` or `GET /status?limit=<n>` (the newest runs, `limit` from 1 to 100, the child's default when absent) for the pipeline it serves. It reads nothing itself: it runs `runnel status` for that pipeline and destination and maps the result.

| Answer | Meaning |
|---|---|
| `200` + status JSON | The run is known: `state` is `pending`, `succeeded`, `failed` or `cancelled`, with `attempt_id`, timestamps, and `lease_deadline` while pending. |
| `404 run_not_found` | No such run for this pipeline, or a run that found nothing new (idle runs store no record). |
| `400 run_id_invalid` | A query that is neither exactly one `run_id=<uuid>` parameter nor the list form. |
| `400 limit_invalid` | A `limit` that is not a whole number (the child refuses one outside 1 to 100 with `502 status_unavailable`). |
| `502 status_unavailable` | The lookup failed; no detail is echoed. |

It is read-only and never starts a run (unlike `POST /run`). It has the same authentication as `/run` and adds no credential. A DuckDB destination opens the database read-only, so it cannot be read while a run holds the writer.

## What the hosted job checks

[`.github/workflows/orchestrators.yml`](../../.github/workflows/orchestrators.yml) runs on a hosted runner when a file under `deploy/orchestrators/`, the example files it names or this page changes. It has eight jobs. Three run no Runnel binary: the classifier against its fixtures; the Airflow DAGs (they import without errors, and the rendered idempotency key is valid, fits 128 characters for a very long DAG id, and differs between try 1 and try 2); and the Dagster assets (they load, and the subprocess asset, the multi-asset, the repair job and the example package materialize against a fake `runnel` that replays the fixtures for the success, refusal, unknown-outcome and busy cases). Four run the real binary, built once by the job `binary` with the `small` profile of [Build features](build-features.md) (the HTTP source and the local directory destination) against a loopback source: `airflow-e2e` (a DAG of four tasks: a first run, the same key again, a refused key, a new key), `dagster-e2e` (the example asset materialized twice, and once with a pipeline file that does not exist) and `kubernetes` (the CronJob and the short-interval Deployment on a kind cluster: one successful run, one concurrent run refused with exit `75`, and a serve process that commits on its own timer). The eighth, `deploy-helpers`, runs `shellcheck` on [`deploy/resolve-image.sh`](../../deploy/resolve-image.sh), runs that script against stub `docker` and `cosign` commands, and parses the two scheduled-stage examples ([`gke-cronjob-stages.yaml`](../../deploy/gcp/gke-cronjob-stages.yaml) and [`cloud-run-job-stages.yaml`](../../deploy/gcp/cloud-run-job-stages.yaml)); it contacts no registry and applies nothing, and it has not run. The files are in [`deploy/orchestrators/e2e/`](../../deploy/orchestrators/e2e/README.md). The requirements files pin the versions; the end-to-end jobs install Airflow 2.10.5 with its constraints file. A change to the Rust sources does not start the workflow.

**This workflow has not run yet.** It was written without running anything, and the pinned versions were written from memory. Until a run passes, no example file is "tested in CI". A passing run of the first three jobs would show only that the files import and behave as the fixtures say with a fake binary. A passing run of the end-to-end jobs would show that the real binary answers as the classifier expects when an Airflow `dags test`, a Dagster materialization and a kind cluster start it: it still does not show that a DAG or an asset works in a deployed Airflow, Composer or Dagster, and the kind cluster is a throwaway one with a host path in place of shared storage. The Dagster test does not materialize a failed run because the example's retry policy waits 60 seconds between tries; the classifier test covers that outcome.

## What was run

Nothing in this table ran from an orchestrator. The files under `deploy/orchestrators/` and `deploy/systemd/` are examples until a row below says otherwise.

| Item | What was run | Where |
|---|---|---|
| `runnel run --idempotency-key` reuse (`reused: false`, then `reused: true`) | The CLI twice with one key against DuckDB | Local, no orchestrator |
| Exit `2` (invalid source) and exit `3` (unreachable source host) | The CLI | `runnel/cli/tests/exit_codes.rs` |
| `GET /status` on a DuckDB destination: known run `200`, unknown `404`, malformed id `400`, other path `404` | A real `runnel serve` | Local, no orchestrator |
| Cloud Scheduler to `runnel serve` on Cloud Run at 30 s, 60 s and hourly | Measured (`us-central1`, 2026-11-20 and 21) | [Cloud Run scheduling](cloud-run-scheduling.md#measured-a-60-second-cadence-on-cloud-run) |
| Exit `4` after SIGTERM | Implemented from the same terminal state. `runnel/cli/tests/sigterm_exit.rs` sends SIGTERM to a real `runnel run` that waits on a slow loopback source and asserts exit `4`, the `cancelled` terminal event and the stored outcome under the same key. **It was written without being run.** The streaming-source test sends SIGTERM to a real run too and asserts only that the exit is not a success | `runnel/cli/tests/sigterm_exit.rs`, not run |
| `GET /status` on a GCS or BigQuery destination, and the Cloud Run authentication path | Not run | Not run |
| Airflow and Cloud Composer DAGs (including the repair DAG), Dagster assets, the repair job and the example package | Not run; syntax-checked by hand with `py_compile`. A hosted job to import and replay them exists and has not run yet | [What the hosted job checks](#what-the-hosted-job-checks) |
| The real binary from an Airflow `dags test` and from the Dagster example asset | Not run. Hosted jobs `airflow-e2e` and `dagster-e2e` exist and have not run yet | [`deploy/orchestrators/e2e/`](../../deploy/orchestrators/e2e/README.md) |
| Kubernetes CronJob and short-interval Deployment on a kind cluster | Not run. The hosted job `kubernetes` exists and has not run yet | [`deploy/orchestrators/e2e/`](../../deploy/orchestrators/e2e/README.md) |
| systemd, Docker Compose, Google Workflows, Cloud Scheduler to a Job, Argo, GitHub Actions, Kestra, Prefect | Not run in CI or in a cluster, project or VM | Not in CI |
| Every `X-Runnel-Token` caller example against a live Cloud Run revision | Not run | Not in CI |

Every statement about an outside product on this page (Airflow, Cloud Composer, Dagster, Cloud Scheduler, Cloud Run, Kubernetes, systemd) is **unverified**: it was written from memory of that product's documentation and has not been checked against a pinned version. Check each one before you rely on it.
