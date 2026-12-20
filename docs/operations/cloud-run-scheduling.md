# Cloud Run scheduling

A Cloud Scheduler job calls `POST /run` on the pipeline's Cloud Run Service, which scales to zero.
Two checks stand in front of the application, and a call must pass both:

1. **Cloud Run IAM** (when the Service requires authentication). The job uses a dedicated scheduler
   service account and an OIDC token; that account holds `roles/run.invoker` on the Service. Cloud
   Run reads the identity token from `Authorization` (or from `X-Serverless-Authorization`) and,
   before it hands the request to the container, replaces the token's signature with
   `SIGNATURE_REMOVED_BY_GOOGLE`.
2. **The serve token.** `runnel serve` refuses every route except `GET /healthz` and `GET /readyz`
   unless the request carries the token held in `RUNNEL_SERVE_AUTH_TOKEN` (or
   `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN`). On Cloud Run the token is mandatory: `K_SERVICE` makes the
   default bind `0.0.0.0`, and `serve` refuses a non-loopback bind without a token.

Because Cloud Run keeps the Google identity token in `Authorization`, the application cannot read its own
token from that header on a call that comes through IAM. The job therefore sends the token in
`X-Runnel-Token`. See [Who sends what](#who-sends-what).

This repository does not contain a Scheduler Terraform module (`deploy/terraform/multi-pipeline`
creates Pub/Sub topics and push subscriptions, secrets and an Artifact Registry repository). The
description of the Scheduler job below is what a job you create yourself must do. The later sections that
mention Terraform describe the Cloud Run Service module of a deployment outside this repository; no file here
creates a Scheduler job or a role for an orchestrator.

Batch jobs without an HTTP endpoint: [`deploy/gcp/cloud-run-job.yaml`](../../deploy/gcp/cloud-run-job.yaml) runs
`runnel run` as a Cloud Run Job, and [`deploy/gcp/cloud-run-job-stages.yaml`](../../deploy/gcp/cloud-run-job-stages.yaml)
runs `runnel-transform run` and `runnel-enrich run` the same way (example only, not run; see
[scheduled transform and enrich jobs](deployment-contract.md#scheduled-transform-and-enrich-jobs)). Cloud Run reads
Artifact Registry, not ghcr.io: [`deploy/resolve-image.sh --mirror`](deployment-contract.md#resolve-a-release-image)
verifies the release image and copies it to a registry you name.

## Who sends what

Every caller of `/run`, `/status` and the hosted routes sends the token. Send it as
`X-Runnel-Token: <token>`. The header name is the default of `RUNNEL_SERVE_AUTH_HEADER`; if you set
that variable, use the name you set. `Authorization: Bearer <token>` is accepted too, but behind Cloud
Run IAM that header holds the identity token, so do not rely on it there. A request passes when either
header holds the current or the previous token. An answer of `401` carries `WWW-Authenticate: Bearer`.

| Caller | What it sends | Notes |
| --- | --- | --- |
| Cloud Scheduler (HTTP target) | OIDC token (service account, audience = Service URL), set on the job; custom header `X-Runnel-Token: <token>` | The OIDC token goes to `Authorization` and passes IAM. The custom header carries the application token. Scheduler stores header values as plain text; see [Storing the token in the job](#storing-the-token-in-the-job). Untested on a deployed revision. |
| Google Workflows | `http.post` with `auth: {type: OIDC, audience: <Service URL>}` and `headers: {X-Runnel-Token: <token>}` | Read the token from Secret Manager in the workflow (`googleapis.secretmanager.v1.projects.secrets.versions.accessString`) instead of writing it in the workflow source. Untested here. |
| Airflow and Cloud Composer | An identity token for the Service URL in `X-Serverless-Authorization: Bearer <id-token>` and `X-Runnel-Token: <token>` | Cloud Run accepts the identity token in `X-Serverless-Authorization`, which leaves `Authorization` free. Mint the identity token with the task's service account. Keep the serve token in an Airflow connection or secrets backend. |
| Dagster | The same as Airflow | Keep the serve token in a Dagster secret or environment variable, never in code. |
| Kubernetes CronJob | The same as Airflow, for example `curl -fsS -X POST -H "X-Serverless-Authorization: Bearer $(gcloud auth print-identity-token --audiences=$URL)" -H "X-Runnel-Token: $TOKEN" $URL/run` | Mount the token from a Kubernetes Secret. The pod's identity needs `roles/run.invoker` on the Service. |
| `curl` by hand | `curl -X POST -H "Authorization: Bearer $(gcloud auth print-identity-token)" -H "X-Runnel-Token: $TOKEN" $URL/run` | If the Service allows unauthenticated invocations, the identity token is not needed and the serve token is the only check. |
| Cloud Run Job | Nothing: a Job has no HTTP endpoint | A Job is started through the Cloud Run Admin API and is protected by IAM on the Job alone (`run.jobs.run`, and `run.jobs.runWithOverrides` for per-execution overrides). The serve token does not apply. |
| Pub/Sub push, Eventarc | They cannot send the token | See [Pub/Sub push is not usable behind the token](#pubsub-push-is-not-usable-behind-the-token). |

### Storing the token in the job

A Scheduler job keeps header values as plain strings. A generic lookup of the Cloud Scheduler
documentation and the Terraform `google_cloud_scheduler_job` resource found no way to take a header
value from Secret Manager (the `http_target.headers` argument is a map of strings), and this
repository has not confirmed otherwise. The consequences are:

- anyone with `cloudscheduler.jobs.get` on the project can read the token;
- a Terraform-managed job also holds the token in the Terraform state file, so protect the state
  like a secret store (a `sensitive` variable hides the value in plan output only).

Rotate without downtime: set the new token as `RUNNEL_SERVE_AUTH_TOKEN`, move the old one to
`RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN`, update the callers, then remove the previous variable. When a
caller can read Secret Manager at call time (Workflows, Composer, a CronJob), prefer that to a stored
header. To keep the token out of the service, give its digest from `runnel serve-token-digest` in `RUNNEL_SERVE_AUTH_TOKEN_SHA256` and `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256` instead; rotation is the same and callers still send the token ([deployment contract](deployment-contract.md)).

The token is at least 32 bytes of printable ASCII with no space or newline. Generate it with
`openssl rand -base64 32 | tr -d '\n'`. Strip the newline: a token with a trailing newline, a space or a control byte
stops the start with `RNL-SERVE-AUTH-TOKEN-MALFORMED`, because HTTP libraries trim a header value and such a
token could never match. Add the secret version without a newline too, for example
`openssl rand -base64 32 | tr -d '\n' | gcloud secrets versions add NAME --data-file=-`. The service refuses a shorter
token at start-up with `RNL-SERVE-AUTH-TOKEN-TOO-SHORT` (exit code 2). The length is a floor, not a measure of randomness.

### Pub/Sub push is not usable behind the token

A Pub/Sub push subscription and an Eventarc trigger send a Google identity token and cannot add a
custom header, so they cannot carry the serve token. `POST /pubsub` on `runnel serve` and `POST /commit`
on `runnel-transform serve` stay behind the token and answer `401` to such a call. They are not usable behind the
token until Google identity-token verification is added to the application; that verification does not
exist yet. Cloud Run IAM does not replace the token check: IAM decides who may reach the Service, and the
application still requires the token. Until then, use `POST /run` from a caller that can send a header,
or a Scheduler tick. The Pub/Sub paragraphs below describe the route's behaviour for the day that
verification exists, and for a call from a caller that can send the token.

The pipeline YAML or JSON is the schedule source of truth. Omit `schedule`
for the default `*/15 * * * *` cadence, or provide a five-field numeric Unix
cron expression. The supported fields are minute, hour, day of month, month,
and day of week; supported syntax is numbers, `*`, comma lists, ranges, and
steps. Day of week accepts 0 through 7, with 0 and 7 both Sunday. Names and cron
extensions are rejected. Terraform reads the same local
document through `pipeline_config_file`, and refuses a mismatched
`pipeline_id`. Every job uses `Etc/UTC`.
`pipeline_config_file` must be the exact file used to build the immutable
pipeline document at `pipeline_path`. Terraform injects its SHA-256 digest
into both Cloud Run candidates, and Runnel checks the packaged file against that
digest before serving or starting a run.

```yaml
id: example
schedule: "0 */2 * * *"
streams:
  - name: items
    sync_mode: incremental
```

Cloud Scheduler delivers at least once. It sends
`X-CloudScheduler-ScheduleTime`; Runnel normalizes that timestamp to UTC and
uses it as the idempotency key. Redelivery of the same occurrence therefore
maps to the same pipeline-scoped UUIDv5 Run ID. A malformed scheduler marker
or missing timestamp receives HTTP 400 and does not start execution. Manual
requests retain their existing explicit-key or fresh-key behavior.

The configured retry policy retries a failed delivery for up to 15 minutes.
A successful HTTP response reports the run result; operators should still
inspect the Run outcome and committed pointer before treating the extraction
as complete. A later scheduled occurrence reads the cursor from the last
committed pointer. Runnel does not enqueue a run for each missed cadence.
A run that finds nothing new is idle: it answers `200` with `idle: true` and writes only its lease
claim and release, so a frequent schedule does not grow the pipeline's history
([runs with nothing new](run-status-and-logs.md#runs-with-nothing-new)). Runs that commit data still
grow it; see the [run index note](../architecture/run-index-note.md) before scheduling a pipeline
every minute. For cadences under one minute, see
[Cadences under one minute](#cadences-under-one-minute-with-interval_seconds).

Cloud Scheduler may deliver a failed occurrence soon after its API is
re-enabled. This remains the same occurrence key and is observable in the Run
record; subsequent occurrences use their own scheduled timestamps. Pausing a
job prevents new deliveries but does not cancel a request already in flight.

A pipeline's `limits` block sets the limits of its scheduled runs, which pass
no flags (for example `deadline_seconds: 1500` and `max_requests: 10000`). The
deadline covers extraction; loading (dynamic-stream discovery, within the same
limits) and the commit come on top. Cloud Scheduler waits at most 1800 seconds
for an HTTP target: past that it records the attempt as failed and redelivers the
same occurrence, which then gets `pipeline_active` while the first run is
still going. Keep a scheduled pipeline's `deadline_seconds` at 1500 or less.
A longer run belongs to the Cloud Run Job, whose timeout is `job_timeout_seconds`
(3600 by default, up to 86400). Allow additional time for loading, commit and
object-run history/manifest verification. The latter can use a fresh aggregate
budget up to the run deadline both before and after extraction, while each storage
operation retains its own timeout. A fixed 300-second margin is not sufficient
for every run with many objects. A multi-day backfill runs as
repeated Job executions with `commit_granularity: window`, each continuing
from the last checkpoint and succeeding; while the backfill is not done, each
run's run record (and `runnel run --json`) says `windows_remaining: true`.
`job_max_runs` (default 1) passes `--max-runs` to the Job, so one execution chains
runs until the backfill is done or the chain ends; keep `job_timeout_seconds`
above `job_max_runs` times the run deadline. `/run` stays synchronous: once a Service responds,
Cloud Run throttles its CPU and may stop the idle instance, so a run left going
in the background could be killed. The Job and Service run the image's
entrypoint (`tini`, then `runnel`), which forwards SIGTERM and reaps orphaned
processes.
Editing `limits` changes the pipeline digest Terraform pins, so apply
Terraform after the edit.

`runnel serve` admits one extraction at a time per process. Each accepted
`POST /run` holds one slot while its `runnel run` child works, and a request that
finds every slot held is answered `503` with `{"code":"service_busy"}` and
`Retry-After: 5`, without starting a child. Retry it with the same invocation
key; Cloud Scheduler already redelivers a failed occurrence under its own retry
policy. A request is validated first, so a malformed one still gets its `400`.
The slot is released on every exit of the run (success, failure, a panic in the
request thread) before the answer is sent, so a retry never meets its own run,
and `GET /status` is never gated: it stays responsive while a run holds the
slot. The Terraform Service sets `max_instance_request_concurrency = 1`, which
makes Cloud Run send one request at a time; the process limit is the
backstop for any other host. `--max-active-runs N` (default 1, at least 1)
raises it for an instance sized for N concurrent extractions. Memory then
scales with N: size the instance for N times the single-run figure in
[Memory sizing](memory-sizing.md), because the children share one memory limit.
The limit counts runs, not status lookups, and does not meter requests the
platform already refused.

`POST /pubsub` takes a Pub/Sub push instead of a scheduler request. Its body is
the push envelope, read up to 64 KiB: a larger body is answered `400` with
`{"code":"envelope_too_large"}`, and a body that is not an envelope with a
non-empty `message.messageId` is answered `400` with `{"code":"envelope_invalid"}`.
A body still arriving after ten seconds is answered `408` with
`{"code":"envelope_timeout"}`. The service handles at most 64 requests at once;
a request beyond that is answered `503` with `{"code":"service_busy"}` without
being read. All of these are refused before any run starts. `GET /status` is counted apart, at most eight at once, so a
service saturated by stalled pushes still answers a status lookup; other paths still get `503` at that point. The HTTP server
offers no socket read timeout, so a client that stops sending in the middle of
a read is not cut off; it holds one of the 64 handlers until it disconnects. The run's idempotency key is
`pubsub-<messageId>`, so a redelivered message asks for the run it already
started. Only the message ID names the run: `data`, `attributes` and
`subscription` are checked for shape and never read for behaviour. The slot
rules of `POST /run` apply unchanged: a busy service answers `503` with
`{"code":"service_busy"}`. A run that ends in failure on its first delivery
answers its error status (`502`), so the subscription redelivers the message.
A redelivery finds the run's stored outcome, which is not run again. When that
outcome is a failure or a cancellation, the service answers `200` with
`{"code":"run_already_failed"}`, so the message is acknowledged and the redelivery stops. Each
such answer logs `runnel_serve_pubsub_run_failed` at `WARNING`; alert on it.
The objects that run did not commit are not lost, but they are late. The stream cursor did not
advance, so the next delivery that reaches the service reads them: each derived run reads from its
own cursor, so any later push, from any raw commit, catches the stream up. The staleness of a
stored failure is therefore the time to the next raw commit, and in a quiet period it is
unbounded. Read the failed run's own lifecycle events, which carry its `run_id`, to find the
cause.

Set an explicit staleness bound with a tick. A Cloud Scheduler job publishes a message to the same
topic at a fixed interval, for example every five minutes. A tick has a new `messageId`, so it runs
as a new invocation and needs no code. The bound is then the tick interval plus one run. A dead-letter topic is required on the push subscription. A first delivery that fails answers
`502`, so Pub/Sub redelivers it; a redelivery of a stored failure is acknowledged, so the retries end
there. A message that keeps receiving a non-2xx answer (for example `503` while the service is busy, or
`401`) is retried for the subscription's retention without a dead-letter topic. Runnel does not
retry the same `messageId` on purpose. A retry of a stored failure would need a change to the run
lifecycle, which is deferred; see [Considered and deferred](run-status-and-logs.md#considered-and-deferred). A run that ends
successfully answers `200`, including a run that writes no records. The route is behind the serve token like `/run`;
a push subscription cannot send it (see [Pub/Sub push is not usable behind the token](#pubsub-push-is-not-usable-behind-the-token)). `POST /run`
is unchanged and still refuses any request body.

Run a derived Service (the one that takes pushes) with `max-instances 1` and `concurrency 1`. This is
recommended and inferred, not measured on derived. One extraction writes the commit pointer three times, so
the bucket notification sends three messages within about a second. With `max-instances 2` the
Cloud Run proof saw two instances run the same pipeline at once: the loser
answered `502 pipeline_active`, and once `502 commit_failed`; Pub/Sub redelivered every one and all were
acknowledged, at the cost of wasted invocations and a delay of 10 to 15 seconds for the last push. An
extract service with `max-instances 1` and `concurrency 1` took two simultaneous requests by queueing the
second one in Cloud Run, with no error, so one instance should turn the collisions into queueing.

The notification filter decides which writes reach the topic. A bucket notification filters by prefix
only, so the prefix must be the exact object name of the raw pipeline's pointer,
`_runnel/control/pipelines/<raw pipeline id>/commit-pointer.json`. A prefix of `_runnel/control/pipelines/` loops: the derived
pipeline keeps its own `_runnel/control/pipelines/<derived pipeline id>/commit-pointer.json` in the same bucket,
every derived run writes it, and each write would notify the topic and start another run. The exact name does
not reduce the three notifications per extraction: the proof used the exact name and still saw three
`OBJECT_FINALIZE` messages for the three pointer writes of each run. They differ in object generation only,
so a filter cannot tell them apart.

A Cloud Scheduler job that publishes a tick takes the full topic path:
`gcloud scheduler jobs create pubsub NAME --topic=projects/<project>/topics/<topic> --location=<region>
--project=<project>`. A short topic name is resolved in the gcloud default project and the API refuses it
when that is another project (in the proof the default was the production project; nothing was created).
`gcloud scheduler jobs run NAME` needs an enabled job and fails with `Job.state must be ENABLED for RunJob`
on a paused one: resume the job, run it, and pause it again, or wait for the schedule.

A new `roles/run.invoker` binding for the push identity takes about 30 to 60 seconds to apply, and the
first deliveries answer `403` until it does. Pub/Sub redelivers them; see the operational note in the
[deployment contract](deployment-contract.md#operational-note-iam-changes-take-time-to-apply).

`pubsub-<messageId>` is an idempotency key, so it shares one namespace with the
`x-runnel-idempotency-key` values of `POST /run`. A `POST /run` that sends a key
of this form asks for the run of the same name and gets its stored outcome. Only
`POST /pubsub` turns a stored failure into `200 run_already_failed`; `POST /run`
keeps its `502` for a stored failure.

## Cadences under one minute with interval_seconds

Cloud Scheduler fires at most once a minute (`* * * * *`). To run more often than once a minute on
a scale-to-zero Service, add `interval_seconds` next to `schedule` on the Pipeline document:

```yaml
id: example
schedule: "* * * * *"
interval_seconds: 30
streams:
  - name: items
    sync_mode: incremental
```

With `schedule: "* * * * *"` (60-second period), `interval_seconds` accepts any divisor of 60: `1`,
`2`, `3`, `4`, `5`, `6`, `10`, `12`, `15`, `20`, `30`, or `60`. More generally, `interval_seconds` must be
at least `1`, evenly divide the schedule's uniform period (default `*/15 * * * *`, 900 seconds when `schedule`
is omitted), and launch at most `60` runs per scheduled request. Other values fail validation with
`RNL-INTERVAL-SECONDS-INVALID`. An interval shorter than `limits.deadline_seconds` (or the default
600-second deadline) is allowed; `runnel validate` prints a warning (and emits `interval_warning`
with `--json`) to note that starts overlapping an active run will be skipped. Editing
`interval_seconds` changes the pipeline SHA-256 digest (`RUNNEL_PIPELINE_CONFIG_SHA256`), so
reapply Terraform after changing it.

Billing stays request-based on Cloud Run (`min-instances` can stay zero or scale to zero when not
handling a request): Cloud Scheduler opens one `/run` request every minute, and `runnel serve`
runs `period / interval_seconds` iterations inside that request before answering. The
`serve --interval-timer` in-process timer variant is not built.

Inside a scheduled `POST /run` request (`X-CloudScheduler: true`), `runnel serve` derives a
deterministic per-pipeline jitter delay `hash(pipeline_id) mod min(5 s, interval / 4)` from
the SHA-256 of `pipeline_id` and schedules start `k` at
`request_start + jitter + k * interval_seconds` until `period / interval_seconds` starts are
checked, the next start falls past the request deadline (1800 seconds), or SIGTERM arrives. The
first run uses `scheduler:<ScheduleTime>` and start `k + 1` (`k >= 1`) uses
`scheduler:<ScheduleTime>:<k + 1>`. If a previous run of the loop still holds the run slot at a
start time (or a run returns `pipeline_active`), that start is skipped rather than queued; a
slot-overlap skip logs `runnel_serve_interval_skipped` at `INFO`. Once the request finishes (and
every started run releases its slot), `runnel serve` answers `200` when every started run succeeded
(idle counts as success) or `502` when any started run failed, listing all started runs (`runs`)
and `skipped`. On `502`, Cloud Scheduler marks the delivery failed and retries the same
`ScheduleTime`: already-finished runs return `reused: true`, while idle runs run again because they
stored no durable outcome.

When Cloud Run stops an instance (scale-down, a new revision, a Job reaching
its timeout) it sends SIGTERM and, ten seconds later, SIGKILL. `runnel serve`
then stops taking requests, logs `runnel_serve_shutdown` with the number of runs
in flight, sends SIGTERM to each `runnel run` child (and at once to any child
started after shutdown began), and uses a nine-second shutdown budget. When
telemetry is active, the last second is reserved for the final export. A
`runnel run` installs its handler before it does anything else, so a SIGTERM
marks the run cancelled and it records its outcome; one that arrives before the
process reaches that point ends a run that has made no effect yet. A run still
going when the drain ends is killed with the instance and logged as
`runnel_serve_shutdown_incomplete`; recovery records it when its lease expires.
Some stops take longer than the grace: a provider request already in flight, a
rotated refresh token's write (at least five seconds), or a BigQuery query
waiting on its provider job. SIGHUP is handled like SIGTERM.

## Several pipelines in one service

`runnel serve --serve-project serve.yaml` hosts several pipelines in one process, for a VM or a
Cloud Run service with always-on CPU and `min-instances: 1`. The serve project (`kind: serve`,
`schemas/runnel-serve.schema.json`) lists Pipeline documents (each with its own source and destination blocks) and sets
the limits of the whole process:

```yaml
api_version: runnel/v1
kind: serve
limits: {max_concurrent_runs: 3, memory_bytes: 1073741824, shutdown_seconds: 9}
classes: {backfill: {max_concurrent_runs: 1}}
pipelines:
  - pipeline: frequent/pipeline.yaml
  - pipeline: dimensions/pipeline.yaml
    class: backfill
```

- Each pipeline runs on its own timer, at `interval_seconds`, else at the uniform period and
  offset of its `schedule` (a schedule that does not fire at a constant interval is refused with
  `RNL-SERVE-CADENCE-UNSUPPORTED`). Ticks fall on wall-clock boundaries plus the per-pipeline
  jitter, and a run's idempotency key is `interval:<tick>`, so two instances on one tick derive one
  run ID and the lease refuses the second. Cloud Scheduler is not needed.
- A tick is skipped, never queued, while the pipeline's previous run goes (`skipped_running`), or
  when every slot of the process (`max_concurrent_runs`) or of the pipeline's class is held
  (`skipped_busy`), or while the timer waits after failed runs (`skipped_backoff`). Each skip logs `runnel_serve_interval_skipped` with a `reason`.
- Every run of the process executes inside it, so sources that name one `budget_group` share the
  group's window and pause. `memory_bytes` (else `--memory-limit-bytes`, else the instance memory)
  is split evenly among `max_concurrent_runs`; `--max-active-runs` is not read.
- `POST /run`, `POST /pubsub` and `GET /status` take `?pipeline=<id>`: without it they answer
  `400 pipeline_required`, and with an unknown ID `404 pipeline_unknown`. `GET /readyz` is ready
  only when every pipeline is, and names each pipeline's checks.
- A failing or panicking run is counted for its pipeline only. SIGTERM stops the timers, the runs
  see the cancellation at their next page, and the process waits up to `shutdown_seconds` from the
  signal, then logs `runnel_serve_summary` with each pipeline's counts and each budget group's
  requests and waits. When telemetry is active, the service reserves up to one second of that
  budget to export the final metrics and traces.
- A change to the serve project or to a listed document takes effect on restart. Pin a document with
  the `sha256` of its entry; `RUNNEL_PIPELINE_CONFIG_SHA256` is refused with a serve project.
- A listed entry with `stage: <stage id>` runs that stage of the document's `transform` key as a `runnel-transform run --stage` child, holding a slot and one run's
  share of the memory like any run; `after: <pipeline_id>` runs an entry once after each run of that
  pipeline that committed new rows, instead of on a timer, one at a time with one follow-up held. See
  [Runnel Transform in a serve project](transform.md#runnel-transform-in-a-serve-project).

Check a serve project offline with `runnel validate --serve-project serve.yaml`. Without
`--serve-project`, `runnel serve` is unchanged. The design and a local load test are in
[multi-pipeline serve](../architecture/multi-pipeline-serve-2026-11-21.md).

## Server timeouts and limits

`runnel serve` runs on hyper over a current-thread Tokio runtime that only `serve` starts. It bounds
everything a client does before a run starts and nothing the run does, so a client that opens a
connection and sends nothing, or one byte a minute, does not hold the service. Once the head of a
`POST /run` is read, the run takes as long as it takes: the socket is not watched while a run is in
flight.

| Limit | Default | What happens when it is reached |
| --- | --- | --- |
| Header read | 10 s | The head of a request is not complete 10 s after its first byte, or, for a first request, after the connection opened. The service answers `408 {"code":"request_timeout"}` and closes the connection. |
| Body read | 30 s | A request body is still arriving. `POST /pubsub` answers `408 {"code":"envelope_timeout"}`. A Pub/Sub push keeps its own tighter limit of 10 s, because Pub/Sub gives a push ten seconds: the shorter of the two applies. |
| Request total | 120 s | Head and body of one request together. The body gets what is left of it. |
| Keep-alive idle | 60 s | No byte arrives between two requests on a connection. The service closes it without an answer. |
| Connections | 64 | A connection beyond 64 is served only if it asks for `GET /healthz` or `GET /readyz`. |
| Probe reserve | 4 | Connections 65 to 68 are held for the probes. Any other request on one answers `503 {"code":"service_busy"}` with `Retry-After: 5` and closes. Connection 69 and later are answered `503 service_busy` and closed without being read. |
| Request head size | 64 KiB | Request line and headers together; a larger head answers `431`. |

The request handler pools are unchanged and counted apart from the connections: 64 request handlers, 8
status lookups and 4 probe answers. A request beyond its pool answers `503 service_busy`. The body
limits are unchanged: a Pub/Sub push body is read through a 64 KiB limit, and `POST /run` takes no body.
A graceful stop (SIGTERM) closes idle connections and connections still sending a head at once, answers
each request in flight, and waits up to nine seconds for the runs.

## Health probes

`runnel serve` answers two `GET` paths that need no application credential. Each has its own pool of
four handlers, separate from the 64 request handlers and the run slot, and a reserve of four
connections beyond the 64, so both answer while pushes stall, a run holds the slot and the connections
are saturated. A saturated service still answers them, which is what the probes need.

| Path | Answer | Meaning |
| --- | --- | --- |
| `/healthz` | `200 {"status":"ok"}` | The process is up and its accept loop answers. Liveness. It checks nothing else and never reads a backend. |
| `/readyz` | `200 {"ready":true,"checks":{"configuration":"ok","secrets":"ok","control_store":"ok"}}` | The service can run: every check passed. |
| `/readyz` | `503 {"ready":false,"checks":{"configuration":"ok","secrets":"fail","control_store":"ok"}}` | At least one check failed; each failing check is named `fail`. |
| `/readyz` | `503 {"code":"shutting_down"}` | SIGTERM began. The service has stopped taking requests. |

The three readiness checks:

- `configuration`: the pipeline's documents still load and validate. This is the offline path of
  `runnel validate` and touches no network.
- `secrets`: the secret backend serves every secret reference the pipeline declares. Each reference must
  have a registered syntax. An `env:NAME` reference needs a variable that holds a value. A reference
  to a local secrets file (`RUNNEL_LOCAL_SECRETS_FILE`) must be in the file. A Secret Manager reference
  gets one metadata call (`GetSecretVersion`, never the payload) that must answer within 2 s and name an
  enabled version. A `PERMISSION_DENIED` answer counts as reachable: the runtime identity usually holds
  `secretmanager.versions.access` only, and the answer shows that the service is up and accepts the
  credentials. A secret value is never read, kept, logged or put in the answer, and the answer never
  names a reference.
- `control_store`: the control store answers a read of the pipeline's commit pointer path,
  `pipelines/<pipeline_id>/commit-pointer.json`, within 2 s. A pointer that exists and one that is
  absent are both fine; a store error or a timeout is not ready. The store is the control bucket, the
  local control database or the local destination's directory, as `GET /status` selects it.

Results are cached for 5 s, failures included, so a probe storm does not reach the backends; one check
answers every probe that arrives while it runs. `/readyz` can therefore lag a backend change by up to 5 s
plus the check itself, which stays under 2 s per backend call.

A probe answers `503` with `{"code":"service_busy"}` only when the probes' own pool of four is full,
which is transient. Any other path answers `404`, or `503` when the request handlers are full, as
every other request does. A configuration that fails validation at start stops `serve` with exit
code `2` before it binds.

Authentication: `POST /run`, `POST /pubsub` and `GET /status` require the serve token in the application
(see [Who sends what](#who-sends-what)), and Cloud Run IAM decides in front of it who may reach the
Service. Only `GET /healthz` and `GET /readyz` are answered without a token. Cloud Run sends its startup
and liveness probes from the platform. Whether those probes pass the service's IAM check is a platform
behavior this repository cannot test without cloud access, so confirm it on a deployed revision before
relying on the liveness probe.

Probe settings for the Cloud Run service. `port` is the `serve --port` value, 8080 by default. The
startup probe is `/readyz`, so a revision receives traffic only when it can run; the liveness probe is
`/healthz`, so a backend outage restarts nothing. A readiness check can take up to two seconds per
backend (4 s with a Secret Manager reference and a control store that both time out), so the startup
probe's `timeoutSeconds` is 5. Cloud Run requires `timeoutSeconds` to be less than `periodSeconds`,
so the period is 6:

```yaml
startupProbe:
  httpGet:
    path: /readyz
    port: 8080
  initialDelaySeconds: 0
  periodSeconds: 6
  timeoutSeconds: 5
  failureThreshold: 10
livenessProbe:
  httpGet:
    path: /healthz
    port: 8080
  periodSeconds: 10
  timeoutSeconds: 2
  failureThreshold: 3
```

These values were deployed on a first-generation Cloud Run revision with 256 MiB and 1 vCPU (see
[Measured: a 60-second cadence](#measured-a-60-second-cadence-on-cloud-run)). The earlier period of
3 seconds was refused at deploy time with `startup_probe.timeout_seconds: must be less than
period_seconds`. Cloud Run's platform probes reached `/readyz` and `/healthz` on a service that allows
only IAM-authenticated invocations, so the probes need no invoker grant.

Before planning, validate the Pipeline document (which holds its source and destination blocks) and pass the same
pipeline document to Terraform. Use [Run status and Cloud Run logs](run-status-and-logs.md)
to inspect a Run after delivery:

```sh
cargo run --locked -p runnel -- validate \
  --pipeline ./pipeline.yaml

terraform -chdir=<runnel-deploy>/gcp plan \
  -var-file=pipeline.tfvars \
  -var="pipeline_config_file=../../pipeline.yaml"
```

Enable the Cloud Scheduler API and configure the documented dedicated
identities before planning. Review the plan to confirm the cron expression,
UTC zone, Service URI, OIDC audience, and scheduler identity. Applying creates
the job; destroying this Terraform resource removes the schedule. Do not grant
the scheduler identity GCS, Secret Manager, or runtime service-account access.

## Measured: a 60-second cadence on Cloud Run

Measured on 2026-11-20 in a development project in `us-central1`, with the Orbital Herbarium source
(`sources/herbarium-cloud/manifest.yaml`). Only the `survey_details` stream was selected, with
`lookback_window: PT5M`, `requests_per_minute: 60`, `limits.deadline_seconds: 120` and an append GCS
destination.

The service ran on a first-generation Cloud Run revision. It had 256 MiB, 1 vCPU, concurrency 1, minimum
instances 0, maximum instances 1, and CPU only during requests. It allowed IAM-authenticated invocations
only, and used the probes in [Health probes](#health-probes). The image was the `runtime` stage of
`deploy/Dockerfile` with the release profile (fat LTO). Both pipeline documents were baked into the one
image. Switching between the two modes below changed only the `serve --pipeline` argument and the
`RUNNEL_PIPELINE_CONFIG_SHA256` pin, with no rebuild. A deploy of a prebuilt image took 20 to 21 seconds.
`RUNNEL_INSTANCE_MEMORY_BYTES` was set to the instance memory, which gave a 72 MiB run budget.

Cloud Run needs a `linux/amd64` image. It accepted an arm64-only manifest at deploy time, but the
container then failed with `exec format error`. Cloud Build with the default machine built the
fat-LTO image through `gcloud run deploy --source` in 27 minutes 46 seconds, 25 minutes 38 seconds of
it in `cargo build`. That is close to the 30-minute build timeout of a source deploy. For trials,
[`dev/scripts/cloud-build-test-image/`](../../dev/scripts/cloud-build-test-image/cloudbuild.yaml)
builds an amd64 test image without LTO and caches `target/`. Its first build took 5 minutes 29 seconds,
and a rebuild from the cache took about a minute. The release image of all binaries is described in
[release-image.md](release-image.md).
[`dev/scripts/cloud-run-cadence-report.py`](../../dev/scripts/cloud-run-cadence-report.py) turned the
service's Cloud Logging entries into the run figures below.

| | Scheduler every minute | `interval_seconds: 60` loop |
| --- | --- | --- |
| Trigger | `* * * * *`, OIDC, no retries | `*/5 * * * *`, attempt deadline 600 s, minimum instances 1 |
| Window | 21 minutes | 3 scheduled requests (15 minutes) |
| Runs | 19: 18 succeeded, 1 failed | 15, all succeeded |
| Run duration p50 / p95 / max | 8.3 s / 13.3 s / 109 s (the failed run) | 8.2 s / 8.7 s / 8.7 s |
| Gap between starts p50 / max | 61.8 s / 160.5 s | 60.0 s / 62.0 s |
| Skipped or overlapping | 2 ticks skipped, 0 overlaps | 0 skipped, 0 overlaps |
| Memory, p99 of `container/memory/utilizations` | 0.23 (about 59 MiB) | 0.19 (about 49 MiB) |
| CPU, p99 of `container/cpu/utilizations` | 0.03 or less | 0.04 or less |
| Billable instance time | 276 s in 22 minutes | 1188 s in 20 minutes |
| Records per run | 66, 0 new | 66, 0 new |

Measured details:

- **Cold start.** One instance start served the whole scheduler window, because the warm instance was
  kept between the one-minute requests. From instance start to a passing `/readyz` startup probe took
  6.8 to 7.2 seconds; the probe passed on its second attempt. The first request after a cold start took
  20.1 seconds against 8.4 seconds warm.
- **Start jitter.** Cloud Scheduler delivered each tick between 1 and 34 seconds after the minute. The
  loop started its runs on a fixed 60-second grid inside the request, so its gaps varied by under
  2 seconds.
- **Overlap.** One provider details job did not finish within 109 seconds, and that run failed with
  `error.kind: other`. Its job was left at the provider. Cloud Scheduler does not start an attempt while
  the previous attempt of the same job is in flight, so the next two ticks were skipped, not queued. No
  two runs overlapped in either mode, and `/readyz` answered every probe.
- **Requests per run.** Runnel does not log a request count. From the manifest's rules and the measured
  duration, a run makes about four or five provider requests. These are a token request (each `run`
  child fetches its own token), a job creation, one or two status polls at the fixed five-second poll
  interval, and one results page (`pages: 1`). The five-second poll interval sets the floor of the 8.2-second
  run. No `429` was seen.
- **Records.** Every run landed the same 66 surveys: 19 objects, 1,254 rows, 66 distinct
  `surveyId` values, and none new after the first run. The export jobs API returns data only up to
  its data availability date (`GET /api/v2/exports/surveys/details/jobs/availability`). That date
  was about 14 hours behind the clock during the test. The stream's cursor, the latest
  `surveyStart`, stayed before `start_date`, so each run read the whole window from `start_date`
  again.

What blocked a 60-second cadence was the source, not the platform. Cold start happened once. CPU
throttling between requests did not matter, because a run spends its time waiting for the provider. Token
refresh adds one request per run, and the rate limit was never reached. Two provider properties block it.
A details job can take longer than the cadence, which skips scheduler ticks. And the jobs API lags by
hours, so runs every minute re-read the same window and append duplicates. Schedule a pipeline that
reads the Herbarium export jobs API hourly or daily. Fresher Herbarium data needs another endpoint.

The loop costs more for the same cadence. Its request stays open between runs, about 253 of every 300
seconds, so its instance is billed while the loop waits. This trial also kept a minimum instance. The
scheduler mode is billed only while a run is active.

## Measured: the synchronous survey stream at 60 and 30 seconds

Measured on 2026-11-20 in a development project in `us-central1`, with the Orbital Herbarium source and
the short-interval group of Orbital Herbarium pipelines (`survey_details_query`,
`survey_memos`, `user_details`, `survey_aggregates`, `requests_per_minute: 60`,
`query_lookback_window: PT10M`, GCS destination with `layout: flat_parts`). The service had 256 MiB,
1 vCPU, concurrency 1 and maximum instances 1, on the no-LTO test image. The evening runs were in a
quiet period of the organization, so volumes are low. The service shared its OAuth client with another
extractor, and no run saw a `429`.

| | Scheduler every minute | `interval_seconds: 60` | `interval_seconds: 30` |
| --- | --- | --- | --- |
| Trigger | `* * * * *`, no retries | `*/5 * * * *`, attempt deadline 600 s, minimum instances 1 | same |
| Runs | 13 | 14 (3 requests) | 29 (3 requests) |
| Run duration p50 / p95 / max | 3.6 / 4.2 / 5.5 s | 4.9 / 5.5 / 7.3 s | 4.7 / 5.8 / 6.6 s |
| Gap between starts p50 / max | 60 s / 66 s | 60 s / 81 s | 30 s / 43 s |
| Skipped or overlapping | 0 | 0 | 0 |
| Failed runs, `429`, warnings | 0 | 0 | 0 |
| Rows of the details stream per run | 6 to 25 | 17 to 24 | 14 to 25 |

Measured details:

- **A run is short.** A run of the four streams takes 3 to 7 seconds, and a first run on an empty
  pipeline about 10 seconds. A 30-second start grid therefore leaves more than 20 seconds of slack
  and no start was skipped. A run holds one request for the details stream and one to three for each of
  the others, plus one per recorded survey that ended ten minutes ago.
- **Every run writes.** The lookback reads the last ten minutes again, so each run lands a part file in
  the current `dt=` partition even when no survey is new. Of the rows read per run about one
  survey in twenty is new (0.9 new surveys per run at this hour, 5.3 a minute in the
  afternoon on the older layout). Deduplicate on `surveyId`, for example with a `ROW_NUMBER()` over
  `_runnel_extracted_at`.
- **Resources.** Memory stayed at about half of the 256 MiB instance or less (the 99th-percentile
  utilization bucket began at 0.51) and CPU under 0.1.
- **Layout.** With `layout: flat_parts`, `prefix: herbarium` and `raw_path: herbarium`, data landed as
  `herbarium/raw/herbarium/surveys/dt=YYYY-MM-DD/part-NNNNNNNN.parquet` (the stream's `raw_name` is
  `surveys`; an unpartitioned stream has no `dt=` folder), one part file per run, and the control
  records (staging, commits, pipelines, manifests, raw owners) under `herbarium/_runnel/`. This trial
  used a prefix; a persistent deployment uses none, see
  [Persistent layout: one bucket, no prefix](#persistent-layout-one-bucket-no-prefix). A BigQuery
  external table with hive partitioning over `raw/herbarium/surveys/` read the landed rows and
  distinct surveys in about 1.7 seconds, and a view that keeps the newest row of each
  `surveyId` (`ROW_NUMBER()` over `_runnel_extracted_at`) answered in about 1.9 seconds.
- **Survey shape.** Across about 1,000 surveys read in one afternoon and evening, 1 percent
  were still open (no `surveyEnd`) when read. Of the ended ones, the survey duration had a
  p50 of 1 to 4 minutes, a p95 of 14 to 27 minutes and a maximum of 7.1 hours. One window crossed
  00:00 UTC, and 1 of its 18 ended surveys started on the previous UTC day (6 percent, a small
  sample); the afternoon and evening windows had none because none crossed midnight. A `dt=` partition by
  `surveyStart` therefore receives late rows for the previous day for a few hours after midnight.
- **Start dates.** A first run needs a `start_date` and an `ended_surveys_start_date` in the past
  and close to the first run. A start date in the future is refused by the provider with `400`, and one
  an hour back makes the survey_memos catch-up (one request a survey, paced by
  `requests_per_minute`) outlast `deadline_seconds`, so the run fails with `error.kind: deadline` and
  commits nothing.

What blocks a 30-second cadence is cost, not the platform. A request that holds ten runs stays open for
the whole five minutes, so the instance bills as active all the time (about 64 USD a month at list
prices for 1 vCPU and 256 MiB), against about 5 USD a month for the one-minute scheduler mode that
bills only the 3 to 7 seconds of each run. Token fetch (one request a run) and polling (none on the
synchronous stream) do not limit it, and a cold start happens once, because the minimum instance stays.

## Measured: an hourly group of 192 lists, scale to zero

Measured on 2026-11-21 in a development project in `us-central1`, with the Orbital Herbarium source and the
hourly group of Orbital Herbarium pipelines: 192 streams (every list the OAuth client may
read, except the four short-interval streams, the 12 lists that answer `403` and the per-survey
`surveys`), `requests_per_minute: 20`, reference lists replaced on each run (`write_mode:
overwrite`), `survey_details` appended by `dt=`, `limits.deadline_seconds: 1700`, and the
destination at the root of the bucket with no prefix (`raw/herbarium/<raw_name>/` and `_runnel/`).

The service had 1 vCPU, 1 GiB, concurrency 1, minimum instances 0, maximum instances 1, a first-generation
revision with CPU only during requests, and a request timeout of 3600 seconds. Cloud Scheduler posts
`/run` at minute 0 of every hour (`0 * * * *`, OIDC, `attemptDeadline` 1800 s, no retries), and the
instance exists only for that request. The request must end inside the Scheduler's 30 minutes, which
bounds the group: at 20 requests a minute that is about 600 requests, and the run deadline sits below it.
The image was the no-LTO test image of [release-image.md](release-image.md), built in Cloud Build from the
cache in 6 minutes 24 seconds (a rebuild with only the configuration changed took 2 minutes 3 seconds), and
the pipeline documents were baked into it.

- **A full pass.** `POST /run` answered `200` after 1,324 seconds (22 minutes) on the first pass and 1,327
  seconds on the second, each with `status: succeeded` and 99 committed outputs: 85 streams with rows
  (survey details land in 15 `dt=` folders) holding 4,040 rows in 944 KB of Parquet. The other 107
  lists answered `200` with no rows, wrote no file and cost one request each. Runnel logs no request
  count; from the manifest the pass makes about 435 requests (192 first pages, about 25 more pages of the
  long lists, one for each of the 99 queues for `queue_members` and for `queue_outcomeCodes`, one for each of
  the 6 data tables, and the analytics job's create, polls and result pages), which is what 20 a minute
  allows in 22 minutes. No `429` was seen.
- **The scheduled tick.** The Scheduler's own delivery at 22:00:00 UTC reached the service within a second
  and `POST /run` answered `200` after 1,355 seconds (22.6 minutes), with no retry. The two-hour lookback of
  `survey_details` read the last surveys again, so its table went from 135 to 207 rows with the
  same 135 distinct `surveyId` values; the reference tables kept their row counts (209 users, 99 queues)
  because each run replaces them.
- **Where the time goes.** Nearly all of it is waiting for the request window, not the provider: the two
  per-queue streams alone are 198 of the requests, about ten minutes. A faster pass needs a larger share of
  the client's 300 a minute, or those two streams in a group of their own.
- **Layout.** With no prefix, the control records (`_runnel/control/pipelines/herbarium-hourly/`, commits, manifests,
  staging, the raw owners) and `raw/herbarium/` sit at the bucket's root, and the short-interval service writes to
  the same root since it moved to the empty prefix (see "Persistent layout: one bucket, no prefix" below).
  The two pipelines tell their folders apart by raw name: a raw owner marker names the pipeline that
  claimed each `raw/herbarium/<raw_name>/`.
- **BigQuery.** An external table over each of
  the 85 folders with rows was created; each read back its committed row count exactly. A table over a folder with no
  file cannot infer a schema, so a list that starts to return rows needs its table then.
- **Deadline.** The pass used 78 percent of `deadline_seconds: 1700`. A run that outlasts the deadline fails
  with `error.kind: deadline` and commits nothing, so a larger organization needs more than this group's
  one request: split the two per-queue streams, or raise the request budget.
## Persistent layout: one bucket, no prefix

A persistent deployment, in development as in production, keeps every source in one bucket and sets no
`output.prefix` on its pipelines. The data lands at `raw/<raw_path>/<raw_name>/` (with `dt=` folders
under a partitioned stream) and the control records at `_runnel/` in the bucket's root. Sources are told
apart by `raw_path`, and pipelines by their ID: each pipeline keeps its commit pointer at
`_runnel/control/pipelines/<pipeline id>/`, and each raw folder has one owner marker,
`_runnel/control/owners/<raw_path>/<raw_name>.json`. Two pipelines can share `raw/herbarium/` without
colliding as long as no two of them write the same `raw_name`; a run that finds another pipeline's
marker is refused (`raw_folder_owned`).

The destination of the short-interval pipelines in the measurement above is such a destination. To move a running
pipeline from a prefixed layout to this one:

1. Change the destination, validate it with `runnel validate`, and bake it into the image.
2. Expect a clean start. The new location has no commit pointer, so the pipeline reads from its
   `start_date`, not from the old cursor. Set `start_date` about three hours back for the Herbarium
   short-interval group, and `ended_surveys_start_date` only a few minutes before the first run:
   the survey_memos stream makes one request for every survey that ended in that window, at
   `requests_per_minute`, and a first run that has more than a run's worth (about 20 at 30 a minute and
   a 55 second deadline) stops on the deadline and commits nothing, so the next run meets the same
   window. Measured on 2026-11-21: with a window of 25 to 40 minutes the first run failed with
   `error_code: execution_failed` and `http_error.stop_reason: deadline` (read it with `runnel status`).
3. Test the new image on a tagged revision with `--no-traffic`, a destination that has a throwaway
   `prefix` (for example `_<name>-test`) in the same bucket and a lower `requests_per_minute`, then move
   the traffic and keep the previous revision for rollback. Leave the Scheduler job as it is.
4. Point the external tables at `raw/<raw_path>/<raw_name>/` and keep the old tables and the old prefix
   until you have confirmed the new tables. Delete the old prefix last.

The old prefix keeps its objects and its pointer, so rolling back to the previous revision resumes from
the old cursor.
