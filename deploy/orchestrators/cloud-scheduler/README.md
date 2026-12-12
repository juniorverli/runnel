# Cloud Scheduler shapes for Runnel

<!-- This is an example/reference note for Cloud Scheduler setups; the snippets below have not been run in CI. -->

Cloud Scheduler supports two deployment shapes for Runnel on Google Cloud:

1. **Trigger a Cloud Run Job** (`deploy/gcp/cloud-run-job.yaml`):
   - **Target**: HTTP `POST` to `https://run.googleapis.com/v2/projects/example-project/locations/us-central1/jobs/example-job:run`.
   - **Auth**: OAuth token (`oauthToken`) for a dedicated scheduler service account holding `roles/run.invoker` on that Job (or a custom role with `run.jobs.run` and `run.jobs.runWithOverrides` if passing argument overrides). A Cloud Run Job has no HTTP endpoint and is protected by IAM on the Job only — no serve token applies.
   - **Behavior**: Runs `runnel run --connection ...` as a batch Job with `maxRetries: 0` and up to `timeoutSeconds` (3600 s default, up to 86400 s). Suitable for long runs and `commit_granularity: window` backfills. Because Cloud Scheduler does not inject `X-CloudScheduler-ScheduleTime` into a Cloud Run Job container, each triggered execution generates a fresh UUIDv4 idempotency key unless a caller (such as Google Workflows) passes `--idempotency-key` as an argument override.

2. **Call `runnel serve` with OIDC + serve token** (`deploy/gcp/cloud-run-service.yaml`):
   - **Target**: HTTP `POST https://runnel-serve-example-project.a.run.app/run` with an empty request body.
   - **Auth**: Two checks apply on a private Cloud Run Service:
     1. **Cloud Run IAM**: `oidcToken` (service account holding `roles/run.invoker` on that Service only, audience equal to the Service URI) puts a Google identity token in `Authorization`, whose signature Cloud Run removes (`SIGNATURE_REMOVED_BY_GOOGLE`) before passing the request to the container.
     2. **Serve token**: `runnel serve` binds `0.0.0.0` when `K_SERVICE` is set and requires `RUNNEL_SERVE_AUTH_TOKEN` (or `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN`) on non-loopback binds (`runnel/cli/src/commands/serve/auth.rs`). The token is at least 32 bytes of printable ASCII with no space or newline: generate it with `openssl rand -base64 32 | tr -d '\n'` (a shorter value stops startup with `RNL-SERVE-AUTH-TOKEN-TOO-SHORT`, one with a space, newline or control byte with `RNL-SERVE-AUTH-TOKEN-MALFORMED`, both exit code `2`). When storing it in Secret Manager for the service, add the version without a trailing newline (for example `openssl rand -base64 32 | tr -d '\n' | gcloud secrets versions add <secret> --data-file=-`). Because Cloud Run uses `Authorization` for the identity token, configure the Scheduler job's `httpTarget.headers` to send `X-Runnel-Token: <token>` (or the custom name set via `RUNNEL_SERVE_AUTH_HEADER`; `runnel-transform serve` uses `X-Runnel-Transform-Token`).
   - **Scheduler header storage caveat**: Cloud Scheduler stores `http_target.headers` as plain strings (anyone with `cloudscheduler.jobs.get` or access to Terraform state can read it); prefer rotating with `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN` or using a caller that reads Secret Manager at call time.
   - **Idempotency & cadence**: Cloud Scheduler sends `X-CloudScheduler: true` and `X-CloudScheduler-ScheduleTime`, which `runnel serve` normalizes to UTC as `scheduler:<ScheduleTime>`. For cadences under one minute, set `interval_seconds` on the Connection document so each scheduled `/run` request runs `period / interval_seconds` iterations inside the 1800 s Cloud Scheduler HTTP attempt deadline.

**Pub/Sub push and Eventarc note:** Pub/Sub push subscriptions and Eventarc triggers cannot send `X-Runnel-Token` or `X-Runnel-Transform-Token`, so `runnel serve`'s `POST /pubsub` and `runnel-transform serve`'s `POST /commit` are not usable behind the serve token (they return `401`) until Google identity-token verification is implemented.

For multi-connection Pub/Sub push subscriptions, OIDC push configuration, dead-letter topics, Secret Manager resources, and Artifact Registry setup, see [`deploy/terraform/multi-connection`](../../terraform/multi-connection/main.tf) rather than duplicating that module here.

See also:
- [Cloud Run scheduling](../../../docs/operations/cloud-run-scheduling.md) (measured cadences, `Who sends what`, and limits)
- [Deployment contract](../../../docs/operations/deployment-contract.md) (identities, pins, token rules, and environment variables)
