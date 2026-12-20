# Kubernetes deployment

Runnel ships example Kubernetes manifests under [`deploy/gcp/`](../../deploy/gcp) for batch extraction and HTTP serving.

> [!WARNING]
> **Untested in a cluster.** No Kubernetes or GKE cluster run has been performed. Only YAML syntax validation (`yaml.safe_load_all`) was run locally. Workload Identity, ConfigMap/Secret mounts, NetworkPolicy enforcement, Downward API expansion, and probes have not been verified against a live cluster.

## What the templates provide

| Manifest | Kind | What it configures |
|---|---|---|
| [`deploy/gcp/gke-cronjob.yaml`](../../deploy/gcp/gke-cronjob.yaml) | `CronJob`, `ServiceAccount` | Runs `runnel run --pipeline /etc/runnel/config/pipelines/example-pipeline/pipeline.yaml --idempotency-key $(RUNNEL_JOB_NAME) --json` every 15 minutes (`concurrencyPolicy: Forbid`, `backoffLimit: 0`, `activeDeadlineSeconds: 840`, `startingDeadlineSeconds: 60`, `terminationGracePeriodSeconds: 30`; no HTTP endpoint, so no serve token applies). |
| [`deploy/gcp/gke-cronjob-stages.yaml`](../../deploy/gcp/gke-cronjob-stages.yaml) | two `CronJob`s | Runs `runnel-transform run` and `runnel-enrich run` from the same image, with the entrypoint replaced (`/usr/bin/tini -- /usr/local/bin/<binary>`), the same hardening and idempotency key as `gke-cronjob.yaml`, and its own ConfigMap `runnel-stage-config` (keys `transform-pipeline.yaml` and `enrich-pipeline.yaml`). Example only, not run; see [scheduled transform and enrich jobs](deployment-contract.md#scheduled-transform-and-enrich-jobs). Its pods carry other `app` labels than `runnel-sync`, so the NetworkPolicy below does not select them. |
| [`deploy/gcp/gke-deployment.yaml`](../../deploy/gcp/gke-deployment.yaml) | `Deployment`, `ServiceAccount` | Runs `runnel serve --pipeline /etc/runnel/config/pipelines/example-pipeline/pipeline.yaml --bind 0.0.0.0 --port 8080` with `replicas: 1`, `RUNNEL_SERVE_AUTH_TOKEN` from Secret `runnel-serve-auth` (key `token`), unauthenticated `/healthz` and `/readyz` probes, `terminationGracePeriodSeconds: 15`, and a GKE Workload Identity `ServiceAccount`. |
| [`deploy/gcp/gke-networkpolicy.yaml`](../../deploy/gcp/gke-networkpolicy.yaml) | `NetworkPolicy` | Restricts egress to DNS (UDP/TCP `53`), HTTPS (TCP `443`), and GKE Workload Identity metadata endpoints (`169.254.169.252/32` TCP `988`/`987` and Dataplane V2 `169.254.169.254/32` TCP `80`/`8080`); restricts `runnel-serve` ingress to TCP `8080`; denies all ingress to `runnel-sync`. Verify the metadata endpoints against the current GKE documentation for your dataplane. |

Shared hardening and volume layout across the pod specs (the pinned image reference comes from [`deploy/resolve-image.sh`](deployment-contract.md#resolve-a-release-image)):

- **Image reference**: In `ghcr.io/juniorverli/runnel:<version>@sha256:<image-digest>`, replace `<version>` and `<image-digest>` with the exact version tag and digest from the release asset `image-digest.txt`. The release workflow never pushes `:latest`.
- **Unprivileged UID/GID `65532`**: Matches `useradd --uid 65532 --gid 65532 runnel` in [`deploy/Dockerfile`](../../deploy/Dockerfile), with `runAsNonRoot: true`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, and `seccompProfile.type: RuntimeDefault`.
- **Writable `/tmp` (`emptyDir`)**: Even with a read-only root filesystem, `runnel` uses `std::env::temp_dir()` (`/tmp`) in three places:
  1. Deduplication merge spill (`append_deduped`, `overwrite_deduped`) and `runnel-transform`/`runnel-enrich` spool files (`common/runtime/src/resources.rs`).
  2. Bounded private configuration snapshots when loading `gs://` pipeline bundles (`runnel/cli/src/commands/config_snapshot.rs`).
  3. Binary stream spools (`providers/gcp/gcs/src/binary_transfer.rs`).
  Both templates mount an `emptyDir` at `/tmp`. Set `emptyDir.sizeLimit` to at least the deduplication spill cap for your container memory limit: by default that cap is a quarter of `limits.memory` up to 1 GiB (`common/runtime/src/resources.rs`), and `RUNNEL_DEDUP_SPILL_MAX_BYTES` bounds it explicitly (while `RUNNEL_DEDUP_SPILL_DIR` overrides the directory). With `limits.memory: 512Mi` (128 MiB default spill cap), `sizeLimit: 256Mi` leaves headroom for snapshots and binary spools.
- **Pipeline bundle layout and ConfigMap**: the templates mount `pipelines/<pipeline>/pipeline.yaml` and `manifests/<source>/manifest.yaml`, and the Pipeline's `source.manifest` names `<source>`. (`runnel pipeline create` writes one `pipeline.yaml` with a source block and a destination block, and finds the manifest in the `manifests/` folder beside `pipelines/`; it needs the same tree.) A flat mount fails to resolve the manifest and exits `2`, so both templates use ConfigMap `items` to project those two keys under `/etc/runnel/config` in the exact bundle tree (`example-pipeline` / `example-source` in the examples).
- **Serve token, probes, and memory awareness**: Non-loopback binds (`0.0.0.0`) require `RUNNEL_SERVE_AUTH_TOKEN` (at least 32 bytes; shorter values fail startup with `RNL-SERVE-AUTH-TOKEN-TOO-SHORT` and exit code `2`), read from Secret `runnel-serve-auth` key `token` (`RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN` supports rotation). The token is printable ASCII with no space or newline, so store it without a trailing newline (`RNL-SERVE-AUTH-TOKEN-MALFORMED` otherwise). Callers send the token in `X-Runnel-Token` (overridable via `RUNNEL_SERVE_AUTH_HEADER`, never `Authorization`; `runnel-transform serve` uses `X-Runnel-Transform-Token` from `RUNNEL_TRANSFORM_SERVE_TOKEN`) or in `Authorization: Bearer` when no IAM proxy consumes `Authorization`. `GET /healthz` and `GET /readyz` are routed to the dedicated probe pool before the token check (`runnel/cli/src/commands/serve/routes.rs`), so Kubernetes `httpGet` probes require no token headers. `POST /pubsub` (and `runnel-transform serve`'s `POST /commit`) stays behind the token check, so Pub/Sub push and Eventarc cannot call it while the token is set. `RUNNEL_INSTANCE_MEMORY_BYTES` is populated via the Downward API from `limits.memory` (and on Linux the runtime also reads cgroup v2/v1 memory limits when unset).
- **Workload Identity ServiceAccount**: Both `gke-cronjob.yaml` and `gke-deployment.yaml` include the `runnel-workload-identity` `ServiceAccount` so a CronJob-only apply succeeds; applying both files is idempotent.

## Creating the ConfigMap, Secret, and Workload Identity binding

Generate a bundle locally (see [`deploy/example/README.md`](../../deploy/example/README.md)), then create the ConfigMap and Secret in the target namespace before applying the manifests:

```sh
kubectl create configmap runnel-pipeline-config \
  --from-file=pipeline.yaml=pipelines/example-pipeline/pipeline.yaml \
  --from-file=manifest.yaml=manifests/example-source/manifest.yaml

# Required by `gke-deployment.yaml` (`RUNNEL_SERVE_AUTH_TOKEN` reads secret `runnel-serve-auth`, key `token`).
# At least 32 bytes of printable ASCII with no space or newline: generate it with
# `openssl rand -base64 32 | tr -d '\n'` and store it without a trailing newline.
kubectl create secret generic runnel-serve-auth \
  --from-literal=token="$(openssl rand -base64 32 | tr -d '\n')"
```

When an in-cluster caller triggers `POST /run` on `runnel-serve`, mount the Secret `runnel-serve-auth` into an environment variable (never hardcode it in the manifest) and send `X-Runnel-Token`:

```sh
curl -fsS -X POST -H "X-Runnel-Token: $RUNNEL_SERVE_AUTH_TOKEN" http://runnel-serve:8080/run
```

For GKE Workload Identity:

1. Ensure Workload Identity is enabled on the GKE cluster and node pool.
2. Create the Google service account (`runnel-worker@<project-id>.iam.gserviceaccount.com`) and grant it only the runtime roles required by the [deployment contract](deployment-contract.md#runtime-identities-and-permissions):
   - `roles/storage.objectAdmin` on the pipeline's managed folders (`_runnel/control/pipelines/<id>/`, `commits/<id>/`, `outcomes/<id>/`, `runs/<id>/`, `<prefix>/_runnel/staging/<id>/`, `<prefix>/raw/<id>/`) in the destination/control bucket (not bucket-wide).
   - `roles/secretmanager.secretAccessor` on each exact Secret Manager secret named in the Pipeline's `source.secrets` and `destination.secrets` (plus `roles/secretmanager.secretVersionAdder` and conditioned `roles/storage.objectAdmin` on `oauth-rotations/<sha256>/guard.json` only for rotating OAuth refresh tokens).
   - For BigQuery destinations only: `roles/bigquery.jobUser` on the project, `roles/bigquery.metadataViewer` on the dataset, and table write access (such as `roles/bigquery.dataEditor` on the target dataset).
3. Bind the Kubernetes `ServiceAccount` (`runnel-workload-identity` in `<namespace>`) to the Google service account:

```sh
gcloud iam service-accounts add-iam-policy-binding \
  runnel-worker@<project-id>.iam.gserviceaccount.com \
  --role=roles/iam.workloadIdentityUser \
  --member="serviceAccount:<project-id>.svc.id.goog[<namespace>/runnel-workload-identity]"
```

If you launch pods through the Airflow [`KubernetesPodOperator` example](../../deploy/orchestrators/airflow/runnel_kubernetes_dag.py), ensure the target namespace has the `runnel-pipeline-config` ConfigMap and `runnel-workload-identity` ServiceAccount and keep `labels={"app": "runnel-sync"}` on the task so `gke-networkpolicy.yaml` matches the pod.

## Operational constraints

- **One pipeline per CronJob**: Create one `CronJob` per pipeline (and one `Deployment` per single-pipeline `runnel serve` instance, or use `--serve-project` for a multi-pipeline `serve` pod).
- **No sharding across nodes**: Runnel does not shard a single pipeline across multiple pods or worker nodes. A pipeline's commit pointer holds a fenced lease (`one active run per pipeline`), so a second pod or replica running the same pipeline is refused with `pipeline_active` (exit `3` / HTTP `502`). Keep `replicas: 1` on `gke-deployment.yaml` and `concurrencyPolicy: Forbid` on `gke-cronjob.yaml`.
- **No built-in single-pipeline interval timer**: As documented in [the interval loop note](../architecture/interval-loop-note.md), `serve --interval-timer` was not built. Outside Cloud Run/Cloud Scheduler, single-pipeline `runnel serve --pipeline ...` executes `interval_seconds` loops only when triggered by an HTTP `POST /run` carrying `X-CloudScheduler: true` and `X-CloudScheduler-ScheduleTime` (otherwise each `POST /run` runs once). Until a single-pipeline in-process timer exists, either trigger `/run` from an external ticker (such as a CronJob or scheduler) or host pipelines under `runnel serve --serve-project`, which runs an in-process timer loop per listed pipeline.
