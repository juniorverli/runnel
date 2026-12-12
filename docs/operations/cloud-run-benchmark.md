# Cloud Run Job and Service benchmark

This runbook builds repeatable Job and Service candidates and turns raw execution
measurements into comparable execution-cost inputs. It does not select a production
topology. The checked-in extractor inventory is configuration data, not a measured
baseline, so a result without a separately agreed measured baseline is marked
`comparison: pending` and contains no percentage claim.

## Prerequisites and identity boundaries

Use an approved disposable GCP project, region, bucket, retention policy, and spend
limit. None is selected by this repository. Install Terraform 1.6 or later, the
Google Terraform provider, `gcloud`, and Rust for the benchmark utility. Build and
publish a container pinned by digest. The Job image runs `runnel run`; the Service
image runs `runnel serve`, which accepts authenticated `POST /run` requests at the
Cloud Run platform boundary and calls the same CLI/core transaction.

The repository [Dockerfile](../../deploy/Dockerfile) builds the locked runtime binary as a
non-root image and carries no connection configuration: the deployment supplies it at runtime. Check the image locally before any registry
publication:

```sh
docker build --tag runnel-runtime:local .
docker run --rm runnel-runtime:local --help
```

Create four different service accounts before planning:

* **Scheduler:** Terraform grants Cloud Run invocation only on the candidate Service.
  Cloud Scheduler uses this identity for authenticated requests.
* **Benchmark:** Terraform grants Cloud Run invocation only on the candidate Job.
  Benchmark operators use this identity for Job trials.
* **Runtime:** Terraform grants object access on managed folders under the
  connection's `connections`, `commits`, `outcomes`, `runs`, `staging`, and
  `data` prefixes, and Secret Manager access only on the listed secret IDs. Managed
  folders make prefix-scoped object listing possible; a bucket-level condition on
  `resource.name` cannot scope `storage.objects.list`. The existing bucket must have
  uniform bucket-level access enabled.
* **Deployment:** Terraform provider impersonates this identity. Provision its
  permissions out of band with a project-specific custom role, and grant it
  `iam.serviceAccounts.actAs` on the Scheduler identity (for example,
  `roles/iam.serviceAccountUser` on that service account) so it can create the OIDC
  Scheduler job. Do not grant it bucket object, secret, or invocation access.

The Terraform variables require four distinct identities. It never selects the
default Compute or Cloud Run service account, grants unauthenticated invocation, or
sets a nonzero minimum instance count. GCS conditional IAM is connection scoped;
the exact configured destination prefix must remain beneath the same connection
namespace, as required by the Runnel commit contract.

The source, connection, and destination paths are container-local paths. Package
reviewed immutable configuration with the benchmark image or its deployment bundle;
do not put credentials or secret values in the image. The Service endpoint does not
accept configuration paths from requests. Configure `secret_ids` with exact Secret
Manager resources referenced by that connection.

For rotating OAuth credentials, list the refresh-token secret in
`rotating_secret_ids` and configure a shared `oauth_coordination_bucket` when
connections use different buckets. Terraform grants access only to each
credential's exact guard object. See [OAuth rotation and recovery](oauth-rotation.md)
for the shared-bucket contract and generation-matched recovery procedure.

## Workload and trial matrix

Start with [example-workload.json](../../dev/benchmarks/cloud-run/example-workload.json).
It defines 20 configurations, a 15-minute default cadence, one explicit 30-minute
override, a region, and a grouping mode. Replace the example IDs, groups, and region
with the approved workload. For `per_connection`, provide a distinct group label for
each connection. `grouped` uses labels to assign connections to concurrent
measurement cohorts. The generated matrix includes one Job and one Service trial
per configuration. Both current deployment candidates run one configuration per
resource; co-locating several configs in one runtime is a separate, deferred
comparison.

```sh
cargo run --release --manifest-path dev/benchmarks/cloud-run/Cargo.toml -- \
  plan dev/benchmarks/cloud-run/example-workload.json /tmp/runnel-trial-plan.json
```

Create a separate Terraform variable file and isolated state workspace for each
connection candidate. The module intentionally provisions one connection at a time;
reusing one workspace would replace the preceding candidate. Each variable file must
contain explicit `project_id`, `region`, bucket, image digest, connection ID, the
local `connection_config_file` used for the managed cadence, container config paths,
the scheduler, benchmark, runtime, and deployment identity emails, and exact secret
IDs. Run formatting and static validation only:

```sh
terraform -chdir=<runnel-deploy>/gcp fmt -check
terraform -chdir=<runnel-deploy>/gcp init -backend=false
terraform -chdir=<runnel-deploy>/gcp validate
terraform -chdir=<runnel-deploy>/gcp plan -var-file=/path/to/approved.tfvars
```

Use a distinct Terraform workspace or backend key for each connection and preserve
the approved variable file-to-connection mapping with the benchmark artifacts. The
`group` field assigns connections to a trial cohort; this candidate deployment runs
each connection independently. It does not co-locate multiple connection configs
inside one Cloud Run runtime. A co-located runtime comparison remains open for a
future benchmark implementation.

These commands do not apply infrastructure. Inspect the plan for distinct principals,
conditional connection paths, exact secret bindings, authenticated invocation, and
zero minimum instances. Destroy the temporary deployment after the approved trial
using the same variable file. Each deployment also creates that connection's UTC
Cloud Scheduler job; the connection YAML schedule controls its cadence. Do not run
apply/destroy without approved target values and an explicit operator decision.

For each topology, launch all 20 independently provisioned connection trials as one
concurrent wave: execute
the Job candidates with the dedicated benchmark identity and invoke the Service candidates
with authenticated HTTP `POST /run` requests using the scheduler identity. Include
an explicit stable `x-runnel-idempotency-key` for each connection and topology. Use
the profile's grouping arrangement, then repeat the normal 15-minute cadence when
projecting monthly cost; cadence does not mean spacing the 20 benchmark invocations
15 minutes apart. Finish one topology's wave before starting the other so the
measurements do not compete for resources.

## Measurements and raw result schema

Retain raw Cloud Run execution/service observations for every sample. Use Cloud Run
execution timestamps and Cloud Monitoring's `run.googleapis.com/container/startup_latencies`,
`run.googleapis.com/container/memory/usage`, and `run.googleapis.com/container/billable_instance_time`
metrics for startup interval, observed container memory, and billable instance time.
Startup and memory metrics are sampled every 60 seconds; retain their raw
distributions and mark a sample incomplete when no observation covers its execution
window. Do not claim an exact peak from a window with no memory observation. Record
configured vCPU and memory allocations separately from observed memory. A measurement is complete
only when all 20 connections have one sample for each topology and every sample has:
`sample_id`, `topology` (`job` or `service`), `connection_id`, `group`, actual
`concurrency`, UTC execution start time, `startup_ms`, `peak_memory_bytes`,
`metrics_export_reference`, positive `startup_observation_count` and
`memory_observation_count`, `duration_ms` (including startup), `allocated_vcpu`,
`allocated_memory_gib`, measured billable vCPU/GiB-seconds, billed request count, and
a billing-export row reference. Cloud Run Jobs have no request fee; each successful
Service invocation has one request. Keep original metric exports and execution
references alongside the JSON. Do not substitute declared allocation for observed
memory or elapsed time times allocation for billable units.

The report checks concurrency against the measured execution windows: all 20
connections must overlap for each topology, and each sample's group concurrency must
match the maximum overlap in that group. Use Cloud Run execution/service timestamps
and durations for those windows; a planned group size or manually entered
concurrency number alone is rejected as evidence.

The rates input to `report` must contain dated, region-matched Cloud Run unit rates
and provenance, a `cost_basis` of `effective` or `list`, plus both shared-GCS
exclusion flags set to true. The baseline must use the same cost basis; prefer
effective rates from the approved billing account when comparing an actual measured
baseline. Billing units must come from the Cloud Billing export
and include startup and any platform minimums as billed. The monthly projection uses
those measured units and the connection cadence; startup, elapsed duration, peak
memory, and configured allocation remain separately reported measurements and do
not stand in for billed usage. It excludes shared GCS storage and network for both
sides. Preserve the raw samples in the output so another operator can recompute the
result.

```sh
cargo run --release --manifest-path dev/benchmarks/cloud-run/Cargo.toml -- \
  report workload.json raw-measurements.json measured-rates.json \
  --output benchmark-result.json
```

Without `--baseline`, the report marks comparison pending. To compare, supply a
separately agreed baseline JSON with schema version 1, the same workload SHA-256,
region, currency, and cost basis, measured monthly execution cost, provenance, `measured: true`,
and both shared-GCS exclusion flags true. The tool rejects a declared-only inventory,
different workload fingerprint, missing provenance, or incomplete measurement set.
It then reports each topology's savings percentage and whether it meets the 50%
target. The output is an internal benchmark artifact; it is not a public cost claim.

## 512 MiB profile trial (operator-run)

The memory gate judges the shipped `runnel run` inside a 512 MiB cgroup. This trial asks the
same question of a Cloud Run candidate at 512 MiB. Only a maintainer with access can run it: it needs an
approved project, billing and the deployment identities in
[Prerequisites and identity boundaries](#prerequisites-and-identity-boundaries). No command in
this repository runs it, and this page records no result.

1. Set the candidate's memory to 512 MiB in each connection's variable file:
   `job_memory = "512Mi"` and `service_memory = "512Mi"`. The variables are defined in
   `gcp/variables.tf` of the deployment repository (`runnel-deploy`): `job_memory` at line 166 and `service_memory` at
   line 200, both defaulting to `"1Gi"`. Keep `job_cpu` and `service_cpu` at `"1"` (lines 160
   and 194). Use the variable files, workspaces and plan checks of
   [Workload and trial matrix](#workload-and-trial-matrix).
2. Run the 20-configuration wave of [Workload and trial matrix](#workload-and-trial-matrix)
   unchanged, one topology at a time. The source must serve the page shape of the gate's
   `gate_cli_run_gcs` row: gzip-compressed JSON Lines, 1,000 rows per page. The gate's
   definition is in [`gate_run.rs`](../../dev/benchmarks/memory/tests/memory/gate_run.rs). The
   repository ships no Cloud Run source with that shape, so the operator supplies one.
3. For each trial, read two figures for its execution window:
   * the peak of `run.googleapis.com/container/memory/usage` in Cloud Monitoring. That metric is
     sampled every 60 seconds, so a window with no observation is incomplete, not a pass;
   * `process_peak_rss_kib` from the terminal `runnel_run_lifecycle` event. It is recorded for
     comparison with the gate's child RSS and does not decide the trial.
4. Accept the trial only if both hold for every trial:
   * the Cloud Monitoring peak is under 409 MiB, which is 80% of 512 MiB, the memory target of
     a run;
   * no execution ends with an OOM kill: no execution or instance log reports a memory limit
     exceeded condition.
5. Record the outcome by hand in [release numbers](release-numbers.md), with the run date. Keep
   the image digest, region and raw metric export references with the trial's other artifacts.
   Record a failed trial as failed, with its figures.

## Cleanup and idle check

After all trial invocations finish, inspect Cloud Run revisions and instances. The
Service candidate is configured with `min_instance_count = 0`; no Job task remains
after completion. Remove temporary resources and retain the Terraform plan, workload
profile, raw metric exports, result JSON, image digest, region, rate source/date, and
cleanup evidence together. Any residual always-on instance or worker is a failed
deployment check. Do not commit credentials, project-specific tfvars, or run data.

## Platform references

* [Cloud Run autoscaling](https://docs.cloud.google.com/run/docs/about-instance-autoscaling) documents scale-to-zero defaults and minimum-instance behavior.
* [Cloud Run metrics](https://docs.cloud.google.com/monitoring/api/metrics_gcp_p_z) documents startup latency, memory usage, billable instance time, sampling intervals, and resource types.
* [Cloud Run pricing](https://cloud.google.com/run/pricing) documents request-based Service billing, instance-based Job billing, and the one-minute Job minimum.
* [Cloud Scheduler HTTP authentication](https://docs.cloud.google.com/scheduler/docs/http-target-auth) documents OIDC invocation and the Cloud Run Invoker role.
* [Cloud Storage IAM](https://docs.cloud.google.com/storage/docs/access-control/iam) documents why object-prefix conditions cannot scope `storage.objects.list`; [managed folders](https://docs.cloud.google.com/storage/docs/managed-folders) provide prefix-scoped access instead.
