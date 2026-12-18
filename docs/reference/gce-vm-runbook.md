# Run Runnel on a Compute Engine VM

Use a Linux VM with systemd and a Runnel release binary for its architecture.
The [service](../../deploy/systemd/runnel.service) runs one extraction with a
512 MiB memory cap. The [timer](../../deploy/systemd/runnel.timer) starts it
every 15 minutes and catches up once after downtime. A timer tick while the
service is active leaves the current run in progress.

## Attach the runtime identity

Attach a dedicated user-managed service account with the
`https://www.googleapis.com/auth/cloud-platform` OAuth scope
(`--scopes=cloud-platform` when creating the VM with gcloud). Runnel uses
Application Default Credentials from the VM metadata server.
[Compute Engine service account setup](https://docs.cloud.google.com/compute/docs/access/create-enable-service-accounts-for-instances)

Match the Cloud Run runtime's grants, scoped to the resources this pipeline uses.
Use uniform bucket-level access on the GCS bucket.

| Use | Grant |
| --- | --- |
| GCS output and control | `roles/storage.objectAdmin` on the pipeline's managed folders for data, staging, pipeline state, commits, outcomes and manifests. Use the actual bucket layout and prefix. |
| Secret Manager references | `roles/secretmanager.secretAccessor` on each referenced secret. |
| OAuth refresh-token rotation | `roles/secretmanager.secretVersionAdder` on each rotating secret and conditioned `roles/storage.objectAdmin` on its guard object in the coordination bucket. |
| BigQuery destinations | `roles/bigquery.jobUser` on the project and `roles/bigquery.metadataViewer` on the dataset, plus the dataset write permissions needed by the configured operation. Scope control-store grants to the separate control bucket. |

See the [deployment contract](../operations/deployment-contract.md#runtime-identities-and-permissions) for
the managed-folder layout, OAuth guard object path and BigQuery grants.

## Install and verify a run

Stage the release binary and the pipeline bundle in `$HOME/runnel-install`: the
source manifest at `manifests/<source id>/manifest.yaml` and the Pipeline at
`pipelines/example-pipeline/pipeline.yaml` (rename the folder and edit the
`ExecStart` of the unit if the pipeline has another id). The Pipeline names its
source manifest by id, and the bundle must hold that manifest. Copy any
referenced files under `/etc/runnel` with the same relative layout. Use
Secret Manager references for credentials and keep `runnel.env` limited to
non-secret settings. The dynamic user must be able to traverse the configuration
directory and read the pipeline bundle. Systemd reads the environment file
as root.

From the repository root on the VM, install the staged files and units:

```sh
sudo install -m 0755 "$HOME/runnel-install/runnel" /usr/local/bin/runnel
sudo install -d -m 0755 /etc/runnel
sudo cp -r "$HOME/runnel-install/manifests" "$HOME/runnel-install/pipelines" /etc/runnel/
sudo chmod -R a+rX /etc/runnel
sudoedit /etc/runnel/runnel.env
sudo chmod 0600 /etc/runnel/runnel.env
sudo install -m 0644 deploy/systemd/runnel.service deploy/systemd/runnel.timer /etc/systemd/system/
sudo systemd-analyze verify /etc/systemd/system/runnel.service /etc/systemd/system/runnel.timer
sudo systemctl daemon-reload
```

Create the environment file even if it contains only a comment. Set
`RUNNEL_CONTROL_BUCKET` for a BigQuery destination and
`RUNNEL_OAUTH_COORDINATION_BUCKET` when the pipeline uses a separate OAuth
coordination bucket.

Start one run through the service and check its journal:

```sh
sudo systemctl start runnel.service
sudo journalctl -u runnel.service -n 100 --no-pager
```

Take the run ID from the journal. For a GCS destination, confirm the stored
outcome with the destination bucket and prefix. Omit `--prefix` when the
destination has none. For BigQuery, use the bucket named by `RUNNEL_CONTROL_BUCKET`
and omit `--prefix`. The operator running this command needs read access to the
pipeline's control objects; the service account's grants do not automatically
grant access to an operator using different credentials.
[Run status and required read access](../operations/run-status-and-logs.md)

```sh
runnel status --pipeline PIPELINE_FILE --run-id RUN_ID --json
```

Once the run succeeds, enable the timer and check the next firing:

```sh
sudo systemctl enable --now runnel.timer
systemctl list-timers runnel.timer
```

If a run fails, inspect its journal and `systemctl status runnel.service`.
Disable the timer before maintenance with
`sudo systemctl disable --now runnel.timer`. To also stop a running extraction,
use `sudo systemctl stop runnel.service` and check the terminal outcome.
