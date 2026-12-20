# Deployment contract

This repository provides the Runnel product: `deploy/Dockerfile`, the `runnel` binary built from it, and this contract. It does not provide the infrastructure that runs an image.

A deployment repository provides everything outside the image: cloud infrastructure, service identities, schedules, the values that name buckets, secrets and paths, and the promotion of an image digest to each environment. This document states what a deployment must set and what the runtime reads, so that someone who has not seen the Terraform can deploy Runnel.

Citations of the form `gcp/<file>:<line>` point into the reference Terraform module, the `gcp/` directory of the deployment repository (`runnel-deploy`). Citations of any other path point into this repository.

## Image

Build the runtime image with the `runtime` target:

```sh
docker build --file deploy/Dockerfile --target runtime .
```

Docker builds the final `runtime` stage by default. The image runs as `runnel` (UID and GID 65532). Its entrypoint starts `tini` as PID 1 to forward signals and reap children.

`RUNNEL_FEATURES` replaces the CLI's default features when set; without it the image has the default build (`http`, `gcs`, `localfs`, `secrets`, `otel-otlp`), which is what the release image is. A list leaves out whatever it does not name: `--build-arg RUNNEL_FEATURES=http,gcs` builds an image with no local directory destination, no Secret Manager references and no OTLP export. `RUNNEL_OPS_FEATURES` does the same for `runnel-ops` in the `ops` target; the three companions are built with their own defaults. See [build features](build-features.md).

The image does not carry pipeline configuration. A deployment supplies the Pipeline document at runtime, as a `gs://` bundle under `_runnel/config/` or from a mounted configuration root (`RUNNEL_CONFIG_DIR`, defaulting to `~/.config/runnel`), whose `config/` bundle mirrors `_runnel/config/`. See [external configuration](runnel-config-outside-image.md). The image digest pins the binaries and the official manifests, not the pipeline. `--pipeline` does not take an `s3://` or `az://` URI: those schemes name a place a `files` source reads, not where the Pipeline document is read from.

Reference the image by digest, never by a mutable tag: `<registry path>@sha256:<64 lowercase hex digits>`. Every deployment follows this rule. The reference Terraform module of the deployment repository rejects any other form (`gcp/variables.tf:46-53`; that repository is not this one, so this repository cannot check the line). [`deploy/resolve-image.sh`](../../deploy/resolve-image.sh) turns a release tag into such a reference, verifies its signature with the identity the release workflow signs with, and can copy the image to a registry of your own ([resolve a release image](#resolve-a-release-image)).

The runtime image contains all five release binaries: `runnel`, `runnel-ops`, `runnel-transform`, `runnel-enrich` and `runnel-mcp`, in `/usr/local/bin/`. So does the `ops` image. The entrypoint of each starts `runnel` or `runnel-ops`; a job that runs another binary replaces the entrypoint and keeps `tini` (see [scheduled stages](#scheduled-transform-and-enrich-jobs)). See [release image contents](release-image.md).

### Resolve a release image

```sh
deploy/resolve-image.sh 0.1.11                                 # prints ghcr.io/<owner>/runnel@sha256:<digest>, after cosign verify
deploy/resolve-image.sh --ops 0.1.11                           # the operations image
deploy/resolve-image.sh --mirror <registry>/<path> 0.1.11      # copies the verified digest, prints the mirrored reference
```

The script is an example that was not run (see its header). It needs `docker` (for `buildx imagetools`), `cosign` v2 and, for `--mirror`, `docker` with a login to the target registry. It prints one line to standard output and every message to standard error, so `IMAGE=$(deploy/resolve-image.sh 0.1.11)` is the reference to put in a manifest. The digest it prints is the one that `cosign verify` accepted; it never prints a reference it did not verify. For a fork or another repository, set the variable `RUNNEL_IMAGE_REPOSITORY=<owner>/<name>` for the script (it is read by the script, not by `runnel`, so it is not in the table below); the image path and the signature identity follow from it.

### Scheduled transform and enrich jobs

`runnel-transform run` and `runnel-enrich run` take the same document as `runnel run` (`--pipeline`, `--idempotency-key`, `--json`, and `--stage` when the Pipeline holds more than one stage of the tool), exit with the same codes, and are scheduled the same way: one Job or CronJob execution is one run. The container runs the companion in place of `runnel`:

- the entrypoint is replaced with `/usr/bin/tini -- /usr/local/bin/runnel-transform` (or `runnel-enrich`) and the arguments follow: in Kubernetes the entrypoint is `command` and the arguments are `args`; in Cloud Run, `command` and `args`; with `docker run`, `--entrypoint` takes the executable only and the rest are arguments, so `--entrypoint /usr/bin/tini` followed by `-- /usr/local/bin/runnel-transform run ...`;
- `--pipeline` of the two companions is declared as a file path (`transform/cli/src/command.rs:88`), not a `gs://` address: the `gs://` and `RUNNEL_PIPELINE_CONFIG_SHA256` forms of the Cloud Run Job example for `runnel run` are not shown for them, and the document is a file in the image or in a mounted volume (read from the argument types, not run);
- the stage reads what the extractor committed, so run it after the extractor. Chain the two in your orchestrator (see [Orchestrators](orchestrators.md)) or on separate schedules, each with its own idempotency key;
- `runnel-enrich` calls the model with the job's Application Default Credentials (see [Runnel Enrich](enrich.md#the-model)), so the job's service account needs access to the model, and it needs `RUNNEL_TOKEN_LEDGER` when `RUNNEL_TOKEN_LIMIT` is set.

Examples, both **not run**: [`deploy/gcp/cloud-run-job-stages.yaml`](../../deploy/gcp/cloud-run-job-stages.yaml) (two Cloud Run Jobs) and [`deploy/gcp/gke-cronjob-stages.yaml`](../../deploy/gcp/gke-cronjob-stages.yaml) (two Kubernetes CronJobs).

## Invocation

A Job runs one batch:

```sh
runnel run --pipeline <path> [--max-runs <n>]
```

`--max-runs` takes 1 to 1000 and defaults to 1 (`runnel/cli/src/commands/run.rs:64-65`). A larger value lets one Job execution chain runs, each leaving windows for the next. Terraform passes the flag only when its value is above 1 (`gcp/variables.tf:348-352`). The path is the deployment's Pipeline document (which holds its source and destination blocks): a `gs://` bundle path or a file under the mounted configuration directory.

A Service serves runs over HTTP:

```sh
runnel serve --pipeline <path> --port 8080
```

`serve` binds `127.0.0.1` locally or `0.0.0.0` in Cloud Run by default, and listens on port 8080 by default; `--port 0` lets the system choose, and once the socket is bound `serve` logs one `runnel_serve_listening` event with its `address` and `port`, the place to read a chosen port. Non-loopback binds, including the Cloud Run default, require a configured serve token of at least 32 bytes; Cloud Run IAM alone does not satisfy this check, and a shorter token stops the start with `RNL-SERVE-AUTH-TOKEN-TOO-SHORT` and exit code 2. A run starts with `POST /run`. The caller sends the token as `X-Runnel-Token: <token>`, or as `Authorization: Bearer <token>`. Behind Cloud Run IAM the `Authorization` header holds the caller's Google identity token with its signature removed, so a caller there sends the token in `X-Runnel-Token` (the name is set by `RUNNEL_SERVE_AUTH_HEADER`). A request passes when either header holds the current or the previous token. A refused request is answered `401` with `WWW-Authenticate: Bearer`, and logs one `runnel_serve_unauthorized` warning that names the route and no credential. `POST /pubsub` and `runnel-transform serve`'s `POST /commit` stay behind the token, and Pub/Sub push and Eventarc cannot send it, so those routes are not usable behind the token until Google identity-token verification is added. A Cloud Run Job has no HTTP endpoint and is protected by IAM on the Job alone. What each caller sends is in [Cloud Run scheduling](cloud-run-scheduling.md#who-sends-what).

A Pipeline cannot read a serve token, in its `source` or `destination` block either: a secret given as `env:` naming `RUNNEL_SERVE_AUTH_TOKEN`, `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN`, `RUNNEL_TRANSFORM_SERVE_TOKEN`, `RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN` or the `_SHA256` variable of any of the four is refused at validation: `RNL-SECRET-ENV-RESERVED` for a Pipeline's `secrets` map and for an Iceberg catalog `credentials_ref`, and, at any other place a reference is resolved, a generic secret failure (the reference is treated as malformed and the value is never read). `runnel serve` and the companion launchers also remove the serve token and header variables from the environment of every child they start.

A token is at least 32 bytes of printable ASCII with no space or newline. Generate it with `openssl rand -base64 32 | tr -d '\n'` and store it without a trailing newline: a token with a trailing newline, a space or a control byte stops the start with `RNL-SERVE-AUTH-TOKEN-MALFORMED` (HTTP libraries trim a header value, so such a token could never match). When you store it in a secret manager, add the version without a newline, for example `... | tr -d '\n' | gcloud secrets versions add NAME --data-file=-`. The 32-byte minimum bounds the length of a token, not its randomness: a long, guessable value passes the check. `runnel serve` and `runnel-transform serve` speak plain HTTP and rely on the platform in front of them (Cloud Run, a load balancer, a service mesh) for TLS; do not expose either on a network you do not control.

**Serve token as a digest.** The server can hold the SHA-256 digest of the token instead of the token, so the process, its environment and its secret store never hold the value a caller sends. Print the digest offline with `printf %s "$TOKEN" | runnel serve-token-digest` (or pipe the token from the secret store); the command reads the token on standard input only, drops one trailing newline, applies the checks a plaintext token passes (at least 32 bytes of printable ASCII, no space), prints `sha256:` and 64 lowercase hex digits, and never prints the token or takes it as an argument. Give the output unchanged in `RUNNEL_SERVE_AUTH_TOKEN_SHA256` (`RUNNEL_TRANSFORM_SERVE_TOKEN_SHA256` for `runnel-transform serve`), and the previous token's digest in `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256` (`RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256`). The service hashes every presented token with SHA-256 and compares digests in constant time, so callers send the token exactly as before, and the digest string itself is refused as a credential. Each of the current and the previous slot takes the token or the digest, not both: both stop the start with `RNL-SERVE-AUTH-TOKEN-AND-DIGEST`, and a digest that is not `sha256:` followed by 64 lowercase hex digits stops it with `RNL-SERVE-AUTH-DIGEST-MALFORMED` (exit code 2 for both). A digest counts as a configured token: a non-loopback bind is accepted with a digest and refused with neither. Rotation is the same as with tokens, and the two forms may be mixed, for example a digest for the previous token while the current one is still plaintext. The digest is SHA-256 of a high-entropy token, 32 or more random bytes such as `openssl rand -base64 32`. It is not a password hash and is not meant for human-chosen passwords: a short or guessable token can be recovered from its digest by guessing.

**Post-quantum posture.** Outbound TLS from `runnel`, `runnel-ops`, `runnel-transform` and `runnel-enrich` uses rustls with the aws-lc-rs provider, and offers the hybrid X25519MLKEM768 key exchange first. Whether a recorded session is protected depends on the peer negotiating that group. Certificate signatures and token signatures are classical, and the peer chooses them: Google for its credentials, and Sigstore for release signatures. Digests and symmetric secrets need no migration. On the inbound side, the serve token and its SHA-256 digest are symmetric material and need no migration either. `runnel serve` and `runnel-transform serve` speak plain HTTP, so whether a recorded inbound session protects the bearer token depends on the TLS key exchange of the platform in front of them. A digest protects the token at rest on the server, not in transit, and rotation bounds the value of a captured token.

`serve` takes the Pipeline document (`runnel serve --pipeline <pipeline document> --port 8080`) or a multi-pipeline serve project (`--serve-project`). Its `run` child receives the same single Pipeline document, so the service starts only with a configuration every request can run.

The Service also answers `GET /healthz` (liveness, no checks) and `GET /readyz` (readiness and the startup probe: the configuration, the secret references and the control store) without an application credential, from a pool and a connection reserve of their own that a saturated service still has. Its socket timeouts and connection limits are in [Cloud Run scheduling](cloud-run-scheduling.md#server-timeouts-and-limits); probe settings are in [Cloud Run scheduling](cloud-run-scheduling.md#health-probes).

Exit code 2 means the run could not start from its input (`runnel/cli/tests/exit_codes.rs:2-3`). The refusals named in this document exit 2: `control_bucket_invalid` (`runnel/cli/src/commands/run.rs:359-360`), `RNL-RUN-PIPELINE-CONFIG-MISMATCH` (`runnel/cli/src/commands/run.rs:368-369`), and the `serve` start checks for the control bucket and the pipeline pin (`runnel/cli/src/commands/serve.rs:183-184`, `runnel/cli/src/commands/serve.rs:190-191`). Exit code 3 means a started run failed.

Cloud Run tuning, reference values only. The product does not enforce these; they are Cloud Run settings from `gcp/variables.tf`:

- Job: 1 vCPU, 1Gi memory, timeout 3600 s, `max_retries = 0` (`gcp/variables.tf:163`, `:169`, `:175`, `:332`).
- Service: concurrency 1, minimum instances 0, maximum instances 20, timeout 3600 s (`gcp/variables.tf:379-383`); 1 vCPU and 1Gi memory (`gcp/variables.tf:197`, `:203`).

- Derived Service, the one that takes Pub/Sub pushes at `POST /pubsub` (recommended, inferred, not measured on derived): concurrency 1 and maximum instances 1. Maximum instances 2 or more let two instances run the same pipeline at once. In the Cloud Run proof, a derived service with maximum instances 2 collided with its own three pushes: it answered `502 pipeline_active`, and once `502 commit_failed`, and Pub/Sub redelivered and acknowledged every message. A service with concurrency 1 and maximum instances 1 took two simultaneous requests in the same proof by queueing the second in Cloud Run, with no error; that service was the extract cadence service, so the effect on derived is inferred from it. Keep the extract Service at the reference values above.

The 512 MiB figure is a memory target measured in CI, not a default in this contract. The Terraform memory default is 1Gi (`gcp/variables.tf:169`).

### Webhook listener (experimental)

A pipeline whose manifest declares a stream with `streaming.form: webhook` receives its records as requests that a sender posts to a listener inside the run. The form is experimental and its delivery is at least once: the full rules, the manifest keys and the answers are in [Webhook streams](../reference/streaming-webhooks.md).

```sh
runnel serve --pipeline <pipeline document> --port 8080 \
  --webhook-bind 127.0.0.1 --webhook-port 9000
```

- `--webhook-port` is required for such a pipeline and has no default; without it `runnel serve` stops with `RNL-SERVE-WEBHOOK-PORT-REQUIRED` and `runnel run` with `RNL-RUN-WEBHOOK-NOT-CONFIGURED`. `runnel serve` also refuses port `0` (`RNL-SERVE-WEBHOOK-PORT-REQUIRED`) and `--max-active-runs` above 1 (`RNL-SERVE-WEBHOOK-ACTIVE-RUNS`), and it stops, instead of restarting for ever, when the listener's run cannot start or fails 10 times in a row (`RNL-SERVE-WEBHOOK-STOPPED`, exit code 2 or 3). `--webhook-bind` defaults to `127.0.0.1`. Binding any other address, `0.0.0.0` included, is a deliberate setting, and the listener then needs the network controls any public endpoint needs.
- The webhook port is separate from the serve port. The webhook listener serves only the paths the manifest declares and authenticates every request with the sender's signature or token; the serve token does not apply to it, and the sender never needs it. The serve routes stay behind the serve token and are not reachable on the webhook port.
- The listener speaks plain HTTP. TLS is terminated in front of it by a reverse proxy or load balancer, which reaches the listener on loopback or on a private address. Runnel has no server-side TLS stack.
- The service starts one `runnel run` for the pipeline and starts it again when it ends, waiting up to 30 seconds between failed starts. A run that exits because it could not start is not started again. That run holds one of the service's run slots (`--max-active-runs`) while it lives, so with the default of one slot `POST /run` answers `503 service_busy`. Between restarts the webhook port refuses connections and the sender posts again.
- `GET /webhooks`, behind the serve token like `/status`, reports the address, port and paths, whether the run is up and how many times it was started again. The run logs `runnel_webhook_listening` once and `runnel_webhook_counters` every 30 seconds; the service forwards both. The counters hold counts only, never a body, a header or a secret.
- A serve project (`--serve-project`) does not host webhook pipelines. Run one `runnel serve` per webhook pipeline.
- A sender signs with a secret that the Pipeline supplies by reference in `source.secrets`, like any other secret in this contract. The MCP server has no tool that opens a listener.

Cloud Run bills CPU and may stop an instance with no request in flight, which does not suit a listener that must be up between requests. Keep a webhook pipeline on a platform that keeps the process running (a VM, a Kubernetes Deployment) and put the TLS proxy in front of it.

## Environment variables

Each product has one prefix: `RUNNEL_` for `runnel` and `runnel-ops`, `RUNNEL_TRANSFORM_` for `runnel-transform`, `RUNNEL_ENRICH_` for `runnel-enrich`. A variable the shared runtime reads (`RUNNEL_PIPELINE_CONFIG_SHA256`, `RUNNEL_INSTANCE_MEMORY_BYTES`, `RUNNEL_DEDUP_SPILL_DIR`, `RUNNEL_DEDUP_SPILL_MAX_BYTES`, `RUNNEL_LOCAL_SECRETS_FILE`) keeps the `RUNNEL_` prefix in all three binaries.

The product reads the runtime variables. The hook variables exist for tests and image builds; a production deployment must not set them.

### Runtime variables

| Variable | Read at | Required | Meaning |
| --- | --- | --- | --- |
| `RUNNEL_CONTROL_BUCKET` | `runnel/cli/src/commands/run.rs:341`, `runnel/cli/src/commands/composition.rs`, `runnel/cli/src/commands/serve.rs:179`, `runnel/cli/src/commands/serve.rs:408`, `runnel/cli/src/commands/destination.rs:810`, `providers/gcp/secret-manager/src/secret_manager/rotation.rs:160` | Yes for BigQuery destinations. GCS destinations ignore it. | Bucket that holds run control state for destinations that need one. It must be a valid GCS bucket name (`providers/gcp/bigquery/src/bigquery_run.rs:60-70`). A BigQuery run exits 2 with `control_bucket_invalid` otherwise (`runnel/cli/src/commands/run.rs:359`), and `serve` refuses to start (`runnel/cli/src/commands/serve.rs:176-185`). A GCS destination keeps run state in its own data bucket (`runnel/cli/src/commands/run.rs:352-357`). It is also the fallback for `RUNNEL_OAUTH_COORDINATION_BUCKET`. |
| `RUNNEL_OAUTH_COORDINATION_BUCKET` | `providers/gcp/secret-manager/src/secret_manager/rotation.rs:159` | Yes for a source that rotates a refresh token, unless `RUNNEL_CONTROL_BUCKET` is set and serves as the fallback. | Bucket for credential-scoped OAuth guards under `oauth-rotations/`. It must be 3 to 222 characters from `a-z`, `0-9`, `_`, `.` and `-` (`providers/gcp/secret-manager/src/secret_manager/rotation.rs:162-168`). The product reads it when it first claims a rotating secret (`providers/gcp/secret-manager/src/secret_manager.rs:137-142`). Every pipeline that uses the same rotating secret must use the same bucket (`gcp/variables.tf:154-155`). The reference module sets it to `oauth_coordination_bucket`, which defaults to the destination bucket (`gcp/variables.tf:244`, `:345-346`). |
| `RUNNEL_PIPELINE_CONFIG_SHA256` | `runnel/cli/src/commands/mod.rs:209` | No. Unset means no check. | The configuration pin: the expected SHA-256 of the pipeline document, 64 hex digits, compared case-insensitively with `report.pipeline_sha256` (`runnel/cli/src/commands/mod.rs:212-218`). A mismatch, or a value that is not 64 hex digits, makes `run` print `RNL-RUN-PIPELINE-CONFIG-MISMATCH` and exit 2 (`runnel/cli/src/commands/run.rs:364-370`). It makes `serve` exit 2 before it starts (`runnel/cli/src/commands/serve.rs:186-192`). See [Configuration pin](#configuration-pin). |
| `RUNNEL_MANIFEST_SHA256` | `runnel/cli/src/commands/config_snapshot.rs` | No. Unset means no check. | Pins exact unofficial manifest bytes with a 64-digit SHA-256; a mismatch stops the run or service. Official manifests are pinned by the image digest. See [External configuration](runnel-config-outside-image.md). |
| `RUNNEL_ENRICH_MCP_PIPELINE_SHA256` | `runnel/mcp/src/tools.rs` | Yes, to run a Runnel Enrich Pipeline through the MCP server. Unset means the tool refuses the run. | The operator-approved SHA-256 of the Runnel Enrich Pipeline document, 64 hex digits. The MCP server passes it to the tool only when it starts with `--pass-env RUNNEL_ENRICH_MCP_PIPELINE_SHA256`. The Pipeline sets the model pricing used to estimate spend, so a Pipeline with another digest is refused. See [MCP](mcp.md). |
| `RUNNEL_INSTANCE_MEMORY_BYTES` | `common/runtime/src/resources.rs:22` (`instance_limits`, read by `limits`), `common/runtime/src/resources.rs:79` (`child_environment`), `runnel/cli/src/commands/serve.rs:530` (set on each `run` child of `serve`) | No. Unset means the cgroup files decide, and without a limit the core defaults apply. | The memory of the instance this process runs in, in decimal bytes, from 64 MiB to 1 TiB. Any other value is ignored. It sets the run budget, the dedup buffer and the DuckDB defaults (see [Resource controls](memory-sizing.md#resource-controls)). Without it the process reads `/sys/fs/cgroup/memory.max` (v2), then `/sys/fs/cgroup/memory/memory.limit_in_bytes` (v1); `max`, an unlimited value and a value at or above the host memory count as no limit (`common/runtime/src/resources.rs:54`). An explicit `--memory-limit-bytes` still wins. `serve` sets it on each child to that child's share, so set it on `serve` only when the cgroup files do not show the instance's memory. |
| `RUNNEL_DEDUP_SPILL_DIR` | `common/runtime/src/resources.rs:130` (`dedup_spill`), passed to the sink in `common/runtime/src/object.rs:142` | No. Unset or empty means the system's temporary directory, when the process can write there; when it cannot, the deduplicating modes merge in memory. A destination with `incremental_merge: true` merges in memory unless the variable is set, because that merge is not a spill merge. | An existing absolute directory on local storage where `append_deduped` and `overwrite_deduped` spill their merge (an external sort), so a run whose buffered rows and committed view pass the dedup buffer merges instead of being refused, with the same rows in the same order. `runnel-transform run` and `runnel-enrich run` also keep the rows they read, and the rows of each output before it commits, in spool files there (`runnel-spool-<digest>-<pid>-<n>`). Each run creates its own subdirectory, `runnel-dedup-<digest of run and attempt ids>-<pid>-<n>`, mode `0700`, with files `0600`, and removes it on success, failure and cancellation; a process killed by a signal leaves it behind. The files hold record contents (row data), never secrets, and nothing else is written there. It is a runtime setting: it is not part of the Pipeline, its identity, or the output identity. A missing, relative or unwritable directory that the variable names fails the run with `RNL-EXECUTION-DEDUP-SPILL-UNUSABLE` when the run builds its destination sink, and nothing is published. On Cloud Run the local filesystem is memory unless a volume is mounted, so point it at a mounted volume. Children of `serve` inherit it, and each run spills under its own subdirectory. See [Dedup ceiling](memory-sizing.md#dedup-ceiling-product-decision). |
| `RUNNEL_DEDUP_SPILL_MAX_BYTES` | `common/runtime/src/resources.rs:133` (`dedup_spill`) | No. Unset or empty means a quarter of the instance memory when it is known (see `RUNNEL_INSTANCE_MEMORY_BYTES`), at most 1 GiB, and 1 GiB when it is not: a spill directory may be backed by the instance's memory, as Cloud Run's local filesystem is. It also bounds the spill under the default directory. | The most bytes one run's spill files may hold at once, in decimal bytes. Spill files that would pass it fail the run with `RNL-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED`, nothing is published, and the files are removed. A value that is not a positive integer fails the run with `RNL-EXECUTION-DEDUP-SPILL-UNUSABLE`. With `serve --max-active-runs N` the disk can hold N times this figure. |
| `RUNNEL_TOKEN_LIMIT` | `enrich/cli/src/ledger.rs` (`GlobalConfig::from_env`) | No. Unset means no installation total. | The most input plus output tokens that every Pipeline run by `runnel-enrich` in this installation may spend, in a positive integer. A value that is not one stops `runnel-enrich run` before it starts (`ENR-TOKEN-LEDGER-INVALID`, exit code 2). It needs `RUNNEL_TOKEN_LEDGER` (`ENR-TOKEN-LEDGER-REQUIRED`). A call that would pass it is not made, and the run ends with exit code 0 and the status `limit_reached`. See [Token limits](enrich.md#token-limits). |
| `RUNNEL_TOKEN_LIMIT_PERIOD` | `enrich/cli/src/ledger.rs` | No. Unset means the total never restarts. | `day` or `month`, UTC: the period after which the installation total starts again from zero. Any other value is `ENR-TOKEN-LEDGER-INVALID`. |
| `RUNNEL_TOKEN_LEDGER` | `enrich/cli/src/ledger.rs` | Yes when `RUNNEL_TOKEN_LIMIT` is set. | Where the running total lives: an absolute directory, or `gs://<bucket>[/<prefix>]`. Every Pipeline that shares the limit uses the same value. When the ledger cannot be read or written no call is made (`ENR-TOKEN-LEDGER-UNREACHABLE`, exit code 3). `runnel-enrich ledger release --entry ID` takes back the reservations of a run that died. `runnel-mcp` passes the three variables, when set in its own environment, to every `runnel-enrich` it starts. |
| `RUNNEL_TRACEPARENT` | `runnel/cli/src/commands/telemetry/trace_context.rs` (`CHILD_TRACEPARENT`) | No. Set by `runnel serve` for the child process of one run; never set by an operator. | The W3C `traceparent` of the run's root span, so the run process continues the trace of the request. Read strictly (version 00, lowercase hex, exact lengths, non-zero ids); a malformed value is ignored. Never sent to a source API. |
| `RUNNEL_TRACESTATE` | `runnel/cli/src/commands/telemetry/trace_context.rs` (`CHILD_TRACESTATE`) | No. Set together with `RUNNEL_TRACEPARENT`. | The W3C `tracestate` that goes with it, passed through unchanged when `RUNNEL_TRACEPARENT` is valid. |
| `RUNNEL_SOURCES_URL` | `runnel/cli/src/commands/source_pull.rs` | No. Unset or empty means the `sources/` folder on the `main` branch of the public repository. | The base URL `runnel source pull` reads `index.json` and the manifest files from: a mirror, over `https://` (plain `http://` only for a mirror on this machine). Every file is checked against its SHA-256 in the index. `run` and `serve` never read it. |
| `RUNNEL_LOG_LEVEL` | `runnel/cli/src/main.rs` (read before dispatch), `runnel/cli/src/commands/serve.rs` (`run_command`, set on each `run` child of `serve`) | No. Unset means `info`. | The level of the structured events on stderr: `error`, `warn`, `info` or `debug`, in any letter case. `--log-level` on the command line wins over it. A value that is not a level, or an empty one, makes the binary exit 2 with `RNL-LOG-LEVEL-INVALID` before any other effect. The levels and the events they print are in [Log levels](run-status-and-logs.md#log-levels). |
| `RUNNEL_QUIET` | `runnel/cli/src/main.rs`, `runnel/ops/src/main.rs` (each read before dispatch) | No. Unset means the level from `--log-level` or `RUNNEL_LOG_LEVEL`. | The value `1`, and only that value, has the effect of the global `--quiet` flag: the structured events on stderr print at level `error`, so progress and information lines are dropped and errors still print. It wins over `RUNNEL_LOG_LEVEL`; `--log-level` on the command line wins over it. It does not change the exit code or what a command writes to stdout. |
| `RUNNEL_TRANSFORM_LOG_LEVEL`, `RUNNEL_ENRICH_LOG_LEVEL` | `transform/cli/src/main.rs`, `enrich/cli/src/main.rs` (each read before dispatch); `runnel/cli/src/commands/serve/transform.rs` sets `RUNNEL_TRANSFORM_LOG_LEVEL` on each `runnel-transform run` child of `serve` | No. Unset means `info`. | What `RUNNEL_LOG_LEVEL` is to `runnel`, for `runnel-transform` and for `runnel-enrich`: the same levels, the same refusal of a value that is not a level. |
| `RUNNEL_TRANSFORM_QUIET`, `RUNNEL_ENRICH_QUIET` | `transform/cli/src/main.rs`, `enrich/cli/src/main.rs` (each read before dispatch) | No. | What `RUNNEL_QUIET` is to `runnel`, for `runnel-transform` and for `runnel-enrich`: the value `1` has the effect of the global `--quiet` flag. |
| `RUNNEL_TRANSFORM_SERVE_TOKEN` | `transform/cli/src/serve.rs` | Required when `runnel-transform serve --listen` names a non-loopback address. | The serve token of `runnel-transform serve`, at least 32 bytes (`RNL-SERVE-AUTH-TOKEN-TOO-SHORT` otherwise, exit code 2). A caller sends it as `X-Runnel-Transform-Token: <token>` or `Authorization: Bearer <token>`. Unset on a loopback address means no authentication. Every route requires it, including `/commit`, which Pub/Sub push and Eventarc cannot call while it is set. |
| `RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN` | `transform/cli/src/serve.rs` | No. | A second token accepted during rotation, with the same length rule. Either token enables authentication. |
| `RUNNEL_TRANSFORM_SERVE_TOKEN_SHA256` | `transform/cli/src/serve.rs` | No. | The SHA-256 digest of the serve token, `sha256:` and 64 lowercase hex digits, from `runnel serve-token-digest`, in place of `RUNNEL_TRANSFORM_SERVE_TOKEN`. Setting both is refused (`RNL-SERVE-AUTH-TOKEN-AND-DIGEST`), and a malformed digest is refused (`RNL-SERVE-AUTH-DIGEST-MALFORMED`), both with exit code 2. It satisfies the token requirement of a non-loopback address. |
| `RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256` | `transform/cli/src/serve.rs` | No. | The digest of the previous token, accepted during rotation, in place of `RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN`; the same rules. |
| `RUNNEL_TRANSFORM_SERVE_TOKEN_HEADER` | `transform/cli/src/serve.rs` | No. Default `X-Runnel-Transform-Token`. | The header that carries the raw token. `Authorization` is refused as a name. |
| `RUNNEL_TRANSFORM_BIN`, `RUNNEL_ENRICH_BIN`, `RUNNEL_BIN`, `RUNNEL_OPS_BIN` | `common/runtime/src/companion.rs` | No. Unset means the executable beside the calling executable; `PATH` is never searched. | Absolute path of the `runnel-transform`, `runnel-enrich`, `runnel`, or `runnel-ops` executable used by `runnel serve`, `runnel validate --serve-project`, `runnel pipeline add` and `runnel help`. |
| `RUNNEL_SERVE_FAILURE_BACKOFF_MAX_SECONDS` | `runnel/cli/src/commands/serve/interval.rs` (`failure_backoff_from_env`) | No. Unset means a 300-second cap; `0` turns the backoff off. | The longest wait, in seconds from 1 to 3600, that a timer waits after a failed run, capping `interval_seconds * 2^(failure_streak - 1)` (the pipeline's cadence under `--serve-project`). A value that is not a whole number keeps the 300-second cap, and a larger value is capped at 3600. It applies to each timed loop of `runnel serve`: a Pipeline with `interval_seconds`, and each timer of `--serve-project`. |
| `RUNNEL_SERVE_AUTH_TOKEN` | `runnel/cli/src/commands/serve/auth.rs` | Required for non-loopback binds unless the previous token is set. | The serve token of `runnel serve`, at least 32 bytes (`RNL-SERVE-AUTH-TOKEN-TOO-SHORT` otherwise, exit code 2). It is required on `/run`, `/status`, `/pubsub` and the hosted routes, as `X-Runnel-Token: <token>` or `Authorization: Bearer <token>`. `/healthz` and `/readyz` stay unauthenticated for probes. A document cannot read it through `env:` (`RNL-SECRET-ENV-RESERVED`). |
| `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN` | `runnel/cli/src/commands/serve/auth.rs` | No. | A second token accepted during rotation, with the same length rule. Remove it after callers switch to the primary token. Either token enables authentication. |
| `RUNNEL_SERVE_AUTH_TOKEN_SHA256` | `runnel/cli/src/commands/serve/auth.rs` | No. | The SHA-256 digest of the serve token, `sha256:` and 64 lowercase hex digits, from `runnel serve-token-digest`, in place of `RUNNEL_SERVE_AUTH_TOKEN`. The process holds no plaintext token: it hashes the presented token and compares digests in constant time. Setting both is refused (`RNL-SERVE-AUTH-TOKEN-AND-DIGEST`), and a malformed digest is refused (`RNL-SERVE-AUTH-DIGEST-MALFORMED`), both with exit code 2. It satisfies the token requirement of a non-loopback bind. A document cannot read it through `env:`. |
| `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256` | `runnel/cli/src/commands/serve/auth.rs` | No. | The digest of the previous token, accepted during rotation, in place of `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN`; the same rules. |
| `RUNNEL_SERVE_AUTH_HEADER` | `runnel/cli/src/commands/serve/auth.rs` | No. Default `X-Runnel-Token`. | The header that carries the raw token. `Authorization` is refused as a name. |
| `RUNNEL_CONFIG_DIR` | `runnel/cli/src/commands/config_dir.rs` (`root`) | No. Unset means `$XDG_CONFIG_HOME/runnel`, then `~/.config/runnel`. | The local root, the analog of `_runnel/`: `config/` holds the bundle (`pipelines/`, `sources/`, `destinations/`, `manifests/`) and `control/` holds the runtime control area. A bare `--pipeline <name>` resolves in `<root>/config/pipelines/` in the layout `runnel pipeline create` writes (`<id>/pipeline.yaml`). A selector with a path or a `gs://` URI is used as written. See [External configuration](runnel-config-outside-image.md). |
| `OTEL_SDK_DISABLED` | `runnel/cli/src/commands/telemetry.rs` (`from_environment`) | No. Unset means not disabled. | The standard OpenTelemetry switch: `true`, in any letter case, keeps telemetry off. Read only by a build with `--features otel`; see [observability](observability.md). |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `runnel/cli/src/commands/telemetry.rs` (`from_environment`) | No. | The standard OpenTelemetry collector base URL (a sidecar, usually `http://localhost:4318`). A build with `--features otel-otlp` and the SDK not disabled exports spans and metrics to it; unset or blank keeps telemetry off. A build with `--features otel` only prints one `runnel_telemetry_unavailable` warning and exports nothing. A build without either feature ignores it. See [observability](observability.md). |
| `RUNNEL_LOCAL_SECRETS_FILE` | `runnel/cli/src/commands/composition.rs:185` | No | A local JSON file of secret entries, at most 1 MiB (`runnel/cli/src/commands/composition.rs:231-245`), read in place of Secret Manager. Never set it in a cloud deployment. |
| `RUNNEL_DATABRICKS_QUIESCENT_OPERATION` | `adapters/databricks/src/publication.rs` | No | Only for a Databricks destination whose recovery cannot find a lost statement id in `system.query.history`. An operator sets it to the one operation tag of the interrupted publication to confirm that no statement with that tag is running. Without it, the recovery waits. See [the Databricks destination](../reference/destinations/databricks.md). |
| `RUNNEL_TEST_MYSQL_DISPOSABLE` | `adapters/mysql/src/cdc.rs`, `adapters/mysql/src/source.rs` (ignored live tests only) | No. Read only by the ignored live tests. | Must be `1` before the ignored live MySQL tests connect to a disposable MySQL 8.4 server. |
| `RUNNEL_TEST_MYSQL_PORT` | `adapters/mysql/src/cdc.rs`, `adapters/mysql/src/source.rs` (ignored live tests only) | No. Read only by the ignored live tests. | The decimal port of the disposable MySQL server that the ignored live MySQL tests use. |
| `RUNNEL_TEST_MYSQL_PASSWORD` | `adapters/mysql/src/cdc.rs`, `adapters/mysql/src/source.rs` (ignored live tests only) | No. Read only by the ignored live tests. | The password the ignored live MySQL tests log in with. |
| `RUNNEL_TEST_PG_CDC_PORT` | `adapters/postgres/src/cdc.rs` (ignored live test only) | No. Read only by the ignored live test. | The decimal port of a disposable PostgreSQL 17 server started with `wal_level=logical`, used by the ignored live CDC test. |
| `RUNNEL_TEST_PG_CDC_PASSWORD` | `adapters/postgres/src/cdc.rs` (ignored live test only) | No. Read only by the ignored live test. | The password for that disposable PostgreSQL server. |
| `CLOUD_RUN_JOB` | `common/runtime/src/cloud_execution.rs:4` | No. Cloud Run sets it for a Job. | Read only; do not set. The run records it in its execution reference, `job:<job>/execution:<execution>` (`common/runtime/src/cloud_execution.rs:18-30`, `runnel/cli/src/commands/run.rs:405-406`). |
| `CLOUD_RUN_EXECUTION` | `common/runtime/src/cloud_execution.rs:5` | No. Cloud Run sets it for a Job. | Read only; do not set. Second half of the Job execution reference (see `CLOUD_RUN_JOB`). |
| `K_SERVICE` | `common/runtime/src/cloud_execution.rs:6` | No. Cloud Run sets it for a Service. | Read only; do not set. The run records it in its execution reference, `service:<service>/revision:<revision>` (`common/runtime/src/cloud_execution.rs:26-27`). |
| `K_REVISION` | `common/runtime/src/cloud_execution.rs:7` | No. Cloud Run sets it for a Service. | Read only; do not set. Second half of the Service execution reference (see `K_SERVICE`). |

Example `env` block for a Job, as the reference module sets it (`gcp/variables.tf:336-347`), with placeholder values:

```yaml
env:
  - name: RUNNEL_CONTROL_BUCKET
    value: <destination-bucket-name>
  - name: RUNNEL_OAUTH_COORDINATION_BUCKET
    value: <coordination-bucket-name>
  - name: RUNNEL_PIPELINE_CONFIG_SHA256
    value: <sha256-of-pipeline-document-64-hex-digits>
```

### Hooks for tests and image builds

Do not set these in a production deployment.

| Variable | Read at | Required | Meaning |
| --- | --- | --- | --- |
| `RUNNEL_TEST_CA_CERT` | `runnel/cli/src/commands/mod.rs:239` | No | Test only. A PEM root certificate added to the HTTPS client. Honored in debug builds only; a release build refuses the HTTP run (`runnel/cli/src/commands/mod.rs:240-255`). For a private certificate authority in a release build, use the Source field `network.extra_ca_file`, which needs no variable (see [egress](egress.md#a-private-certificate-authority)). |
| `RUNNEL_TEST_EGRESS_STRICT` | `runnel/cli/src/commands/mod.rs:193` | No | Test only. Makes a debug build's source client refuse private, loopback and metadata destinations as a release build does (`egress_policy`, `runnel/cli/src/commands/mod.rs:203`). A release build is strict without it, so it has no effect there. See `docs/operations/egress.md`. |
| `RUNNEL_TEST_ABORT_AT` | `common/runtime/src/flat_parts.rs` (`abort_at`) | No | Test only. Names a point (`after_upload`, `before_flat_parts`) at which the run stops dead, as a killed instance does, so a test can inspect what it left behind. |
| `RUNNEL_TEST_HOLD_AT` | `common/runtime/src/flat_parts.rs` (`hold_at`) | No | Test only. `after_upload:N` makes the run wait for good, after one `runnel_test_hold` WARNING line on stderr, once the Nth part of the process is staged and before its commit, so a test can kill it there with a signal. |
| `RUNNEL_GCS_LOOPBACK_ENDPOINT` | `common/runtime/src/composition.rs` (`gcs_client`) | No | Test only. Points the GCS data client and the control client of a `runnel run`, and the client of `runnel destination check` for a `gcs` destination, at an `http://` loopback endpoint (`127.0.0.0/8`, `[::1]` or `localhost`, with an explicit port) with anonymous credentials (`providers/gcp/gcs-client/src/loopback.rs`). A value that is not such an endpoint fails the run; the real endpoint is never a fallback. A set variable prints one `runnel_gcs_loopback_endpoint_active` WARNING line on stderr for each client it builds. |

## Configuration pin

`RUNNEL_PIPELINE_CONFIG_SHA256` pins the SHA-256 of the exact bytes of the pipeline document. The product computes `report.pipeline_sha256` as the hash of the bytes it read from that file (`runnel/core/src/load.rs:421`, `runnel/core/src/load.rs:1122`, `runnel/core/src/document.rs:111-113`, `runnel/core/src/document.rs:127-150`). `runnel validate --json` prints it in the report, and `runnel validate` prints it as `Pipeline SHA-256:` (`runnel/cli/src/commands/validate.rs:14-18`, `runnel/cli/src/commands/validate.rs:37`).

The pin exists because the deployment reads the schedule and the `pipeline_id` from the same file (`gcp/variables.tf:229-231`, `gcp/variables.tf:499-503`). Terraform takes the hash of the local file named by `pipeline_config_file` (`gcp/variables.tf:74-77`, `gcp/variables.tf:231`) and passes it to the runtime. The runtime then checks the bytes it read against that value (`runnel/cli/src/commands/run.rs:364-370`). So a pin that does not match the pipeline document stops the run with exit 2.

Procedure:

1. Edit the pipeline document. Keep the file Terraform reads as `pipeline_config_file` byte-identical to the object the runtime reads.
2. Publish the bundle under `_runnel/config/`, or mount it in the configuration directory.
3. Run `runnel validate --pipeline <selector>` and take the `Pipeline SHA-256:` line. Or run `sha256sum <pipeline file>`. Both give the same value.
4. Set `RUNNEL_PIPELINE_CONFIG_SHA256` to that value and deploy the revision. Plan and apply.

## Secret references

A Secret Manager reference is `projects/<project>/secrets/<secret>/versions/<version>`. `<project>` is the
project ID (`example-project`) or the project number; both work. `<version>` is a number or `latest`.

Secret Manager answers a read with the resource name in the project number form, whatever the
reference names. A run compares that answer with the reference and refuses the run
(`ExecutionError::Secret`) unless:

- the secret name is the same;
- the version is the same when the reference names a number (a `latest` reference accepts the
  number the service resolved it to);
- the project segment is the same, or the reference names the project by ID and the answer names it by
  number. A reference by number never accepts a different number, and an ID never stands for a number the
  reference did not name.

The request itself names the project, so the service answers from that project only. The answer is
the project number of the project in the request, and the check never widens what the request reads.
A version pin recorded for a run (an explicit `.../versions/<n>`, always in the answer's form) must name a number
version of the same secret: `latest` is never accepted as a pin. A reference by ID and the same
reference by number resolve to the same secret and run the same way.

### AWS Secrets Manager references

A build with the `aws-secrets` feature reads AWS Secrets Manager. A reference is
`awssm:<region>/<secret>` for the current version of a secret, or `awssm:<region>/<secret>#<version>`
for one version. `<region>` is an AWS region code such as `eu-west-1`, `<secret>` is the name of the
secret (letters, digits and `/_+=.@-`; an ARN is not a reference), and `<version>` is the `VersionId`
the service assigned: 32 to 64 hexadecimal digits and hyphens. A reference without a version reads
`AWSCURRENT`.

The run reads the secret with one signed `GetSecretValue` call to
`https://secretsmanager.<region>.amazonaws.com/`, never retried, with the standard AWS credential chain
(environment, shared config, web identity, then the instance metadata service). The identity needs
`secretsmanager:GetSecretValue` on the secret, and `kms:Decrypt` on its key when the secret uses a
customer managed key. Only a text secret (`SecretString`) of 1 to 65,536 bytes is accepted. A read
reports the version it got as `awssm:<region>/<secret>#<VersionId>`, and a pinned reference is refused
unless the service answers that same version. A failure is told by a closed class (`denied`, `not_found`,
`deadline`, `unavailable`, `invalid`); the text of the service's answer is never kept, and a secret
value is never printed.

This backend only reads. Rotation of a refresh token needs `secrets` (Secret Manager and a Cloud Storage
claim bucket): an `awssm:` reference is read, never written. A build without `aws-secrets` refuses the
reference.

## Runtime identities and permissions

The reference module takes five identities as inputs and grants each one only what is listed below. Grants are as the GCP reference module gives them.

| Identity | Purpose | Grants (as the GCP reference module gives them) | Must not have |
| --- | --- | --- | --- |
| Runtime (`gcp/variables.tf:120`) | Runs the Job or the Service and reads and writes the run's scoped data. | `roles/storage.objectAdmin` on the managed folders `pipelines/<id>/`, `commits/<id>/`, `outcomes/<id>/`, `runs/<id>/`, `staging/<id>/` and `data/<id>/` of the destination bucket (since the hidden-area change these objects are named `_runnel/control/pipelines/<id>/`, `_runnel/control/commits/<id>/`, `_runnel/control/outcomes/<id>/`, `_runnel/control/runs/<id>/`, `<prefix>/_runnel/staging/<id>/` and, with `layout: flat_parts`, `<prefix>/raw/<id>/`; the reference module must grant those folders before it deploys a binary with the change) (`gcp/variables.tf:243`, `:251-263`); the bucket must use uniform bucket-level access (`gcp/variables.tf:365-367`). `roles/secretmanager.secretAccessor` on each exact secret in `secret_ids` (`gcp/variables.tf:265-271`). `roles/secretmanager.secretVersionAdder` only on `rotating_secret_ids` (`gcp/variables.tf:275-289`). One conditioned `roles/storage.objectAdmin` per rotating secret, limited to the guard object `oauth-rotations/<sha256("projects/<project>/secrets/<id>")>/guard.json` in the coordination bucket (`gcp/variables.tf:294-304`). For BigQuery destinations only: `roles/bigquery.jobUser` on the project (`gcp/variables.tf:308-313`) and `roles/bigquery.metadataViewer` on the dataset (`gcp/variables.tf:315-321`). | Object access on the whole destination bucket or the whole coordination bucket. `secretVersionAdder` on a secret that is not rotating. A default Google-managed service account (`gcp/variables.tf:124-128`). |
| Scheduler (`gcp/variables.tf:84`) | Must post to `POST /run` on the Service with the header `X-Runnel-Token`, on the schedule in the pipeline document (default `*/15 * * * *`, `gcp/variables.tf:230`). | `roles/run.invoker` on the Service only (`gcp/variables.tf:462-468`). An OIDC token whose audience is the Service URI (`gcp/variables.tf:485-488`). | Any data, secret or runtime-identity access. Invoker rights on the Job. |
| Benchmark (`gcp/variables.tf:95`) | Starts the benchmark Job. | `roles/run.invoker` on the Job only (`gcp/variables.tf:454-460`). | Invoker rights on the Service. Data, secret or runtime-identity access. |
| Orchestrator (optional, `gcp/variables.tf:106`) | Starts this Job with per-execution overrides and reads its executions. Null, the default, grants nothing (`gcp/variables.tf:107-109`). | A custom role with `run.jobs.run`, `run.jobs.runWithOverrides`, `run.executions.get` and `run.operations.get`, bound on the one Job (`gcp/variables.tf:431-452`). | `roles/run.developer`, which lets the holder change the Job, and `roles/run.invoker`, which lacks `run.jobs.runWithOverrides` (`gcp/variables.tf:428-430`). |
| Deployment (`gcp/variables.tf:131`) | Provisions the resources. | None in this configuration (`gcp/variables.tf:131-132`). | Runtime data access: no role on the destination or coordination bucket, the secrets or the BigQuery dataset. |

The five identities are the scheduler, benchmark, runtime, deployment and, when set, orchestrator. They must be distinct, and none may be a default Google-managed service account. The reference module checks both rules (`gcp/variables.tf:88-92`, `gcp/variables.tf:99-103`, `gcp/variables.tf:111-117`, `gcp/variables.tf:124-128`, `gcp/variables.tf:135-139`, `gcp/variables.tf:242`, `gcp/variables.tf:362-364`, `gcp/variables.tf:417-420`).

The reference module grants no BigQuery table write role. Its only BigQuery grants are `roles/bigquery.jobUser` and `roles/bigquery.metadataViewer` (`gcp/variables.tf:308-321`), so BigQuery table write access is deployment specific. An append that adds optional columns (see the BigQuery migration guide) also needs `bigquery.tables.update` on the target dataset, which a predefined role such as `roles/bigquery.dataEditor` on that dataset provides; the reference module does not grant it.

### Operational note: IAM changes take time to apply

A new `roles/run.invoker` binding on a Service did not apply at once in the Cloud Run proof: the push subscription's first deliveries answered `403` for about 30 to 60 seconds before the first `200`. A binding removal had not taken effect after 30 seconds. Create the invoker binding some minutes before the first message, or accept the early `403` answers: Pub/Sub redelivers a non-2xx push with its retry backoff, so a message is delivered once the binding applies. Keep the dead-letter `maxDeliveryAttempts` high enough for the retries to span that time (the proof used 5 attempts, with retry delays of 10 to 60 seconds, and lost no message). Do not remove a binding to inject a failure on a short timer; its effect arrives late.

## Verifying a deployment

The product does not run these checks. Each one is an operator check that needs only `gcloud` and `docker`.

1. Operator check: the image is pinned by digest. `gcloud run jobs describe JOB --region REGION --format='value(template.template.containers[0].image)'` and `gcloud run services describe SERVICE --region REGION --format='value(template.containers[0].image)'` each end in `@sha256:` followed by 64 lowercase hex digits.
2. Operator check: the image validates its own configuration. `docker run --rm IMAGE@sha256:DIGEST validate --pipeline PIPELINE_PATH` prints `Pipeline is valid`, and it prints the `Pipeline SHA-256:` line used in the next check.
3. Operator check: the environment block is present and the pin matches. `gcloud run jobs describe JOB --region REGION --format='yaml(template.template.containers[0].env)'` lists `RUNNEL_CONTROL_BUCKET`, `RUNNEL_OAUTH_COORDINATION_BUCKET` and `RUNNEL_PIPELINE_CONFIG_SHA256`, and the pin equals the `Pipeline SHA-256:` value from check 2. Do the same for the Service with `--format='yaml(template.containers[0].env)'`.
4. Operator check: the identities are distinct. `gcloud run jobs describe JOB --region REGION --format='value(template.template.serviceAccount)'` gives the runtime identity, and `gcloud scheduler jobs describe NAME --location REGION --format='value(httpTarget.oidcToken.serviceAccountEmail)'` gives the scheduler identity. Compare both with the benchmark, deployment and orchestrator identities. None may end in `-compute@developer.gserviceaccount.com` or `@appspot.gserviceaccount.com`.
5. Operator check: no bucket-wide grant reaches the runtime identity, except the guard object. `gcloud storage buckets get-iam-policy gs://BUCKET --format=json` for the destination bucket and for the coordination bucket shows no binding for the runtime identity, except the conditioned `oauth-rotations/` binding on the coordination bucket. For each managed folder `gs://BUCKET/NAMESPACE/PIPELINE_ID/`, `gcloud storage managed-folders get-iam-policy gs://BUCKET/NAMESPACE/PIPELINE_ID/ --format=json` lists the runtime identity only with `roles/storage.objectAdmin`.
6. Operator check: the runtime identity has no project-level role except, for BigQuery deployments, `roles/bigquery.jobUser`. `gcloud projects get-iam-policy PROJECT_ID --flatten=bindings --filter='bindings.members:serviceAccount:RUNTIME_EMAIL' --format='table(bindings.role)'` lists only those roles.
7. Operator check: the scheduler can invoke the Service and nothing else. `gcloud run services get-iam-policy SERVICE --region REGION --format=json` binds `roles/run.invoker` to the scheduler identity. `gcloud run jobs get-iam-policy JOB --region REGION --format=json` has no binding for it. `gcloud scheduler jobs describe NAME --location REGION --format='value(httpTarget.uri)'` ends in `/run` and starts with the Service URI.

## What stays in the deployment repository

- Infrastructure code for each cloud, including the GCP reference module.
- Variable values (tfvars): project, region, bucket names, pipeline ID, in-image paths and the image digest.
- Schedules and the choice of pipeline document for each deployment.
- Creation of the five identities and the grants in [Runtime identities and permissions](#runtime-identities-and-permissions).
- Image promotion: pushing the built image and recording its digest for each environment.
