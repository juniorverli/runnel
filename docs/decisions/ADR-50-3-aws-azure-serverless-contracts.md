# ADR 50-3 — Serverless container runtime contracts

**Status** Proposed. The repository provides the Cloud Run deployment templates. The ECS Fargate and Azure Container Apps Jobs templates, their runbooks and the AWS, Azure and GCP provider-interface modules of the core were removed before any client used them; the rows for those targets below record the intended contract, and the [roadmap](../roadmap.md) lists the work. Live acceptance is pending.

## Decision

Use the digest-pinned Runnel release image with its existing entrypoint. A batch container runs `runnel run --connection <selector>` and reports the process exit code. Exit 0 indicates success, 2 indicates invalid startup input, and 3 indicates a failed run after startup. Keep checkpoints, commit metadata, and output in durable storage supported by the deployed binary. Treat the local filesystem as temporary scratch. Track batch completion separately from a successful scheduler delivery or launch API response.

| Target | Execution contract | Runtime identity and scheduling |
| --- | --- | --- |
| Cloud Run Job | One task with `run`, parallelism 1, and task retries disabled in the template. Follow execution status and task logs. | Use a dedicated service account. Grant the trigger only the permission to run this Job. |
| Cloud Run Service | Use `serve` on port 8080 for authenticated `POST /run`. Use `/readyz` for startup and `/healthz` for liveness. The template starts with concurrency and maximum instances set to one and scales to zero between requests. | Give the caller invoker access to this Service. Keep the invoker IAM check enabled and restrict the runtime service account to the configured resources. |
| ECS Fargate | Use the task definition to run one batch. Check task placement and the stopped container's exit code. | Use the execution role for image pulls and log delivery, and the task role for application access. Scope a scheduler's task launch and pass-role permissions to the selected task definition and roles. |
| AWS Lambda | Use a handler to launch the ECS task when a trigger needs to select a batch. Direct execution requires a Lambda handler or custom runtime that invokes the CLI, reports its status, and fits Lambda's invocation and scratch limits. | Scope the function's execution role to its trigger or runtime responsibilities. Reuse an ECS client token on retries of the same submission. |
| Azure Container Apps Jobs | Use the Job template for one manual execution, or configure a scheduled or event trigger in deployment. Follow execution status and container logs. | Use managed identity for application access and give the trigger only the permission needed to start the Job. |

See the [Cloud Run YAML reference](https://docs.cloud.google.com/run/docs/reference/yaml/v1).

## Cloud Run configuration

Render the placeholders in the [Job template](../../deploy/gcp/cloud-run-job.yaml) and [Service template](../../deploy/gcp/cloud-run-service.yaml). Select a release image with the adapters required by the Connection. Publish the Connection bundle under `gs://<config-bucket>/_runnel/config/` and pin the exact Connection bytes with `RUNNEL_CONNECTION_CONFIG_SHA256`. Set `RUNNEL_CONTROL_BUCKET` for BigQuery and set `RUNNEL_OAUTH_COORDINATION_BUCKET` when OAuth rotation needs a separate coordination bucket. Give the runtime identity read access to the configuration and scoped access to the required secrets, control state, and output. Keep the deployment identity separate from callers and the runtime identity. [External configuration](../operations/runnel-config-outside-image.md) · [Deployment contract](../operations/deployment-contract.md)

For the Service, grant the runtime identity access to the pinned version of the bearer-token secret through its secret-level binding. An HTTP caller supplies its Cloud Run ID token in `X-Serverless-Authorization` and the Runnel bearer token in `Authorization`. The caller uses the Service URL as the ID token audience and reuses its invocation key on retry. A scheduler that supplies only an OIDC Authorization header needs an intermediary that can supply both credentials. [Cloud Run service-to-service authentication](https://docs.cloud.google.com/run/docs/authenticating/service-to-service) · [Cloud Run scheduling](../operations/cloud-run-scheduling.md)

## Provider interfaces and acceptance

Secret lookups, event publishing, credential acquisition, Cloud SQL IAM login and catalog connections belong to the runtime integrations in `providers/gcp/`. The GCS generation header applies to the XML API. A transport using the JSON API supplies the equivalent generation-match query parameter. Confirm that the deployed image supports the configuration syntax and storage it receives. [Cloud Storage request preconditions](https://docs.cloud.google.com/storage/docs/request-preconditions)

Live acceptance requires executing the rendered templates with scoped identities and checking durable commits, retry behavior, logs, and failure status. Acceptance also requires the Job and Service benchmark with 20 concurrent connection configurations, idle behavior, and a measured cost baseline. Keep any cost comparison pending until comparable measurements exist. [Cloud Run benchmark](../operations/cloud-run-benchmark.md)
