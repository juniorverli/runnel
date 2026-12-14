# End-to-end checks

These files run the real `runnel` binary from an orchestrator, in the hosted jobs `binary`, `airflow-e2e`, `dagster-e2e` and `kubernetes` of [`.github/workflows/orchestrators.yml`](../../../.github/workflows/orchestrators.yml). **They were written without a run: none of them has run on a runner.** Every statement about Airflow, Dagster, kind and Kubernetes below and in the files is from memory and unverified until the first run of the jobs.

| Job | What it does | What it asserts |
|---|---|---|
| `binary` | Builds `runnel` once with the `small` profile of [Build features](../../../docs/operations/build-features.md) (`--no-default-features --features http,localfs`) and keeps it as an artifact | the binary starts (`--version`) |
| `airflow-e2e` | `airflow dags test` of [`airflow/airflow_e2e_dag.py`](airflow/airflow_e2e_dag.py): four tasks that call `runnel run --json` through [`e2e_steps.py`](e2e_steps.py) | first run `succeeded`, the same key again `reused_success` with the same run id, a key with a space `refused` (exit 2, `RNL-RUN-IDEMPOTENCY-KEY-INVALID`), a new key `succeeded` with another run id; [`check_results.py`](check_results.py) reads the files the tasks leave |
| `dagster-e2e` | [`test_dagster_e2e.py`](test_dagster_e2e.py) materializes the example asset `runnel_pipeline_extract` of [`../dagster/runnel_asset.py`](../dagster/runnel_asset.py), unchanged, against the binary | two materializations succeed with a key and a run id each, and a pipeline file that does not exist fails the step without a retry |
| `kubernetes` | [`kubernetes/run-kind-checks.sh`](kubernetes/run-kind-checks.sh): a kind cluster, a test image around the same binary, the CronJob of [`deploy/gcp/gke-cronjob.yaml`](../../gcp/gke-cronjob.yaml) and the Deployment of [`deploy/short-interval/kubernetes-deployment.yaml`](../../short-interval/kubernetes-deployment.yaml) | one Job succeeds, a second Job started while the first holds the lease exits 75, the Deployment becomes available and its serve process commits on its own timer |

## The source and the destination

The source is [`bundle/source/items.json`](bundle/source/items.json), a static file that [`fixture_server.py`](fixture_server.py) serves on `127.0.0.1:8765` (standard library only). The Pipeline in [`bundle/pipelines/e2e-items/pipeline.yaml`](bundle/pipelines/e2e-items/pipeline.yaml) opts that one host into plain HTTP with `network.insecure_http_hosts` and `network.allow_hosts` ([Egress](../../../docs/operations/egress.md#plain-http-for-named-hosts)) and writes to a `local` directory next to itself. The workflow copies `bundle/` into the runner's temporary directory first, so a run writes nothing into the checkout.

The `kubernetes` job serves the same file from the runner with a 20 second delay on every answer, so the first Job is still reading when the second starts. Both Jobs share the destination through a host path of the kind node: a `local` destination keeps its lease in its own directory, and two pods with separate directories would never meet. The test image ([`kubernetes/Dockerfile`](kubernetes/Dockerfile)) is not the release image: it has no notices, no manifests and no pinned base digest.

## What these jobs do not show

- They do not start on a change to the Rust sources: the path filter of the workflow names `deploy/orchestrators/**`, the two Kubernetes examples, the page and the workflow.
- The `full_refresh` stream with `append` delivers its three records again on every new key. The checks assert run ids and outcome kinds, not row counts in the destination.
- No source that fails. The survey item of "a source that closes the port, exit 3" is not written: a failing read retries with backoff and its duration was not measured.
- The Kubernetes job reaches the source through the gateway address of the `kind` container network (unverified: that the pods route to it, and that the egress policy accepts a private gateway address listed in `allow_hosts`).
- Airflow runs in this process with SQLite and the sequential executor: it shows that the tasks run in order and call the binary, not how a scheduler, a worker pool or Composer would.
