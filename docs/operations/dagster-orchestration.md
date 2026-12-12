# Dagster orchestration

Dagster is the first orchestrator for Runnel. Runnel stays a single-process
extractor; Dagster decides when to run it and where (a local process, a
container, or a Cloud Run Job) and reads the outcome. Airbyte is not part of
this path.

## Contract

Dagster starts one process per connection run:

```sh
runnel run \
  --connection ./connection.yaml \
  --idempotency-key "<stable key for this materialization>" \
  --json
```

| Aspect | Behavior |
|---|---|
| Idempotency | The same `--idempotency-key` maps to the same `run_id`. A retry after the first call finished returns the stored outcome with `"reused": true` and does not extract again, unless that outcome is an attempt whose instance was killed (GCS and DuckDB, see below). Use the Dagster run ID, or the partition key, as the key. |
| Success | Exit code `0`, JSON on stdout with `status: "succeeded"`, `run_id`, and the per-destination outputs (`duckdb_outputs`, `bigquery_outputs`, `outputs` for GCS) with record counts. On GCS a run that found nothing new also carries `idle: true` and `manifest: null`: it stored no record, so a retry with the same key runs again instead of returning `reused`, and `runnel status` answers `RNL-STATUS-RUN-NOT-FOUND` for it (see [runs with nothing new](run-status-and-logs.md#runs-with-nothing-new)). |
| Invalid input | Exit code `2`: the run could not start from its input (bad configuration, unreadable document, invalid idempotency key). Dagster should not retry without a change. |
| Run failed | Exit code `3`: the run started and then failed (for example the source was unreachable), or a failed outcome stored for the same `--idempotency-key` was returned again (`reused: true`, still exit `3`). The JSON carries `status` and `error_code`. **A terminal failure is final for its key**, with one exception: an attempt whose instance was killed (SIGKILL, out of memory) is ended by recovery once its lease expires, and on GCS and DuckDB the same key then runs again as a new attempt, up to three such attempts. To re-attempt any other failure, start a new run with a new key. Exit `3` also covers start-time refusals such as another run being active on the connection (`error_code: connection_active`); read `error_code` to tell a retry-later refusal from a failed run. |
| Run cancelled | Exit code `4`: the run was cancelled (for example by SIGINT or SIGTERM). |
| Panic | Exit code `101`: a panic reached the main thread. The process records no outcome. Its lease expires and recovery records the run as failed, so the key follows the same rule as a killed instance. The process first writes one `runnel_panic` line on stderr; see [Exit codes and panics](run-status-and-logs.md#exit-codes-and-panics). |
| Progress and logs | One-line JSON lifecycle events on stderr (`run_id`, `phase`, `state`, `error_code`). |
| Later lookup | `runnel status --connection <file> --run-id <run_id> --json` (GCS, BigQuery, or DuckDB destination). Read-only; see [run status](run-status-and-logs.md). |
| Concurrency | One active run per connection, enforced by the commit pointer lease. Different connections run in parallel. A second start on a connection with an active run does not run concurrently. |
| State | The cursor is stored with the destination, not in Dagster. Dagster needs no state of its own. |

DuckDB allows one writer per database file, so Dagster must not run two
connections that write to the same file at the same time. Use one file per
connection, or serialize them.

## Where Dagster runs it

- **Local or container process:** `runnel run` as above. Memory is small; a
  measured PokeAPI to DuckDB run (1,351 records) peaked at about 21 MB in a
  release container, see [memory sizing](memory-sizing.md).
- **Cloud Run Job:** Dagster starts the Job with the same arguments and the
  `--idempotency-key`, then waits for completion and reads the result with
  `runnel status`. Per-run arguments need a Job execution override.
  [Cloud Run scheduling](cloud-run-scheduling.md) covers the Cloud Scheduler
  path, which Dagster can replace.
- **Cloud Run Service (`runnel serve`):** one request per run; Dagster sends an
  explicit idempotency key.

## Starting the Cloud Run Job from Dagster

The Cloud Run Job fixes `--connection` (whose document links the source and destination documents). Dagster
adds the per-run part (`--idempotency-key`, limits) as a Cloud Run Job argument
override on each execution.

Overrides need `run.jobs.runWithOverrides`, which `roles/run.invoker` lacks and
`roles/run.developer` includes together with the right to change the Job. Set
the optional Terraform variable `orchestrator_service_account` to the Dagster
identity. It creates a custom role with only `run.jobs.run`,
`run.jobs.runWithOverrides`, `run.executions.get` and `run.operations.get`, bound
on this connection's Job. The default (`null`) grants nothing. The identity must
be distinct from the scheduler, benchmark, runtime and deployment identities.

Checked offline with `terraform validate` and `terraform test` (mocked provider,
four new cases). Not checked against GCP: that the permission names are accepted
by IAM and that an execution with overrides then succeeds.

## Status over HTTP

`runnel serve` answers `GET /status?run_id=<uuid>` for the connection it serves.
It reads nothing itself: it runs `runnel status` for that connection and
destination and maps the result.

| Answer | Meaning |
|---|---|
| `200` + status JSON | The run is known: `state` is `pending`, `succeeded`, `failed` or `cancelled`, with `attempt_id`, timestamps, and `lease_deadline` while pending. |
| `404 run_not_found` | No such run for this connection, or a run that found nothing new (idle runs store no record). |
| `400 run_id_invalid` | Anything other than exactly one `run_id=<uuid>` parameter. |
| `502 status_unavailable` | The lookup failed; no detail is echoed. |

It is read-only and never starts a run (unlike `POST /run`). It has the same
Cloud Run authentication as `/run`; it adds no new credential. A DuckDB
destination opens the database read-only, so it cannot be read while a run
holds the writer.

## Not verified here

`GET /status` was exercised against a real `runnel serve` on a DuckDB
destination (known run `200`, unknown `404`, malformed id `400`, other path
`404`); a GCS or BigQuery destination and the Cloud Run authentication path
were not. The run contract above was exercised by running the CLI twice with one key
(`reused: false`, then `reused: true`), with an invalid source (exit `2`), and with an unreachable source host (exit `3`, covered by `runnel/cli/tests/exit_codes.rs`). Exit `4` is implemented from the same terminal state but has no test.
Nothing was run from Dagster itself, no Cloud Run Job was started, and
`runnel status` was not driven from Dagster. A Dagster asset wrapping the
command is a straightforward `subprocess` call parsing the JSON; it is not
shipped or tested in this repository.
