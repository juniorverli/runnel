# Connections repository templates

Copy these templates to the separate connections repository. Record the product
revision and runtime image digest in its `product.lock`. Keep connection
configuration, deployment parameters, proof drivers, and cloud evidence with the
connections repository. Keep secret values in Secret Manager and authenticate
operators and workloads with their own scoped identities.

## Cloud proofs

Copy [cloud-proofs.env.example](cloud-proofs.env.example) to
`proofs/cloud-proofs.env` and fill in a disposable development project, bucket,
BigQuery dataset and location. Use a fresh prefix for each proof. Keep the filled
file and the restricted credential file outside version control.

Load the filled file and review the target plan from the product checkout:

```sh
. /path/to/connections/proofs/cloud-proofs.env
dev/scripts/cloud-release-smoke.sh --dry-run
```

See [CI and release smoke](../../docs/operations/ci-and-release-smoke.md) for the
write opt-in, isolated resources and evidence checks. The release smoke already
reads `RUNNEL_SMOKE_*`. Use `RUNNEL_PROOF_PROJECT`, `RUNNEL_PROOF_BUCKET`,
`RUNNEL_PROOF_REGION` and `RUNNEL_PROOF_PREFIX` as the contract for relocated
drivers. When migrating the proof drivers under `dev/scripts/cloud-proofs/`, `dev/scripts/cloud-events-proof.sh`
and live fixtures such as `common/runtime/tests/events_live.rs`, replace
their fixed target names with required inputs and pass those inputs to any
child processes. Keep the live opt-in guard. Record run IDs, committed object
generations, destination checks and cleanup for each proof.

## Cloud Run benchmark

Copy [cloud-run-benchmarks.yaml](cloud-run-benchmarks.yaml) to `benchmarks/`.
Set the region, connection IDs and cohorts for an approved workload. The
existing planner reads JSON, so render the YAML first with the Go version of
`yq`:

```sh
yq -o=json '.' cloud-run-benchmarks.yaml > workload.json
```

Pass `workload.json` to the planner and reporter described in the
[Cloud Run benchmark runbook](../../docs/operations/cloud-run-benchmark.md).
Use the same workload for both topologies, separate Terraform state per
connection, and an isolated Job wave and Service wave. Store raw execution
windows, metrics and billing export references beside the report. A measured
baseline is required for a savings claim. The planner and its tests currently
live in `dev/benchmarks/cloud-run/`.
