# Coordinating rotating OAuth credentials

A native manifest declares the rotation with `rotate` on an `oauth2_refresh_token` auth (`rotate: true` reads the response field `refresh_token`; `rotate: {response_field: <name>}` names another one). It lowers to the `refresh_token_updater` described below, with the config key of the grant's `refresh_token` as the secret it replaces. See [Rotating refresh tokens](../reference/runnel-manifest.md#rotating-refresh-tokens).

Every `refresh_token_updater` exchange uses a GCS generation-guarded claim for the
Secret Manager secret, across `read`, `discover`, `execute`
and scheduled runs. Set `RUNNEL_OAUTH_COORDINATION_BUCKET` to one shared bucket for
every invocation using that credential. It defaults to `RUNNEL_CONTROL_BUCKET`.
Source-only commands need the bucket environment variable and Google credentials;
they do not need a destination configuration. Nonrotating authentication needs no
coordination bucket.

Use the same complete `projects/PROJECT/secrets/SECRET` resource name in every
pipeline sharing a credential; numbered versions and `latest` share one claim.
Project ID versus project number spellings are not interchangeable in Runnel's
existing secret-reference contract. Credentials copied into different secrets are
independent to the runtime and must not share a single-use provider token.

The runtime checks `secretmanager.versions.add` on the exact secret before it
claims and reads the newest credential. It drops cached aliases and uses the
last completed guard's concrete version when that version is ahead of `latest`.
Secret Manager documents that numbered version access is strongly consistent,
while [`latest` and aliases are not](https://docs.cloud.google.com/secret-manager/docs/reference/consistency).
A stale rotating run pin cannot cause the provider request to use an older credential.
When multiple declared updater paths reference the same exact secret, their
resolved values and recorded pins advance together. An ordinary reference to an
explicit numbered version remains pinned; sharing the secret name does not
implicitly make that configuration path a rotating updater.
The provider exchange makes one attempt, including on transport errors, 429, or
5xx (the retry with `Retry-After` and backoff of the other token exchanges does
not apply to it). Once a response supplies a replacement refresh token, persistence still
precedes cancellation, deadline, lease-stop, and access-token validation.

The guard lives at
`gs://BUCKET/oauth-rotations/SHA256_OF_SECRET_RESOURCE/guard.json`. Its JSON contains
only a schema version, claim flag/timestamp, and concrete Secret Manager version
name. It contains no credential payload or source URL. Terraform grants
`secretVersionAdder` on `rotating_secret_ids`, and conditional object access on
each exact guard object. Set `oauth_coordination_bucket` when pipelines use
different destination buckets. These grants require no object listing and give
no access to other credentials' guard objects.

An exchange with an uncertain outcome retains its claim. This includes a lost
response, retryable provider failure, malformed success/refresh-token field, or
failed persistence/pin recording. Permission denial never sends a provider
request. A failure while reading the fresh credential releases the unspent claim
when storage is available. A successfully parsed and handled rotation releases
the claim with an exact generation precondition, even if the run then stops or
the access token is invalid. A provider that omits or nulls the refresh-token
field retains the current durable credential, as in the existing OAuth contract.
If a guard release itself fails, subsequent invocations also fail closed with
`RNL-SECRET`; SDK error details and credential values are not exposed.

## Tokens within one run

Identical effective dynamic authenticator declarations share one in-memory token cache
across stream and window workers. Nested asynchronous requesters and state
delegates use the same declaration registry, so an independently compiled branch
cannot reuse another provider's token by colliding with its local index. For
legacy session authentication, the effective identity includes the resolved
login and validation endpoints, including the requester's base URL.
Only one worker obtains or refreshes a given token at a time. Waiting peers
continue checking cancellation, deadline and lease bounds, and a failed or
panicked owner wakes them with a failure. A delayed rejection of an older token
does not invalidate a newer cached generation.

The cache lasts only for the run and requires no coordination service for
nonrotating authentication. Rotating credentials continue using the durable
guard above and execute serially. All auxiliary and delegate updater declarations
participate in writer preflight and this serial execution rule.

## Recover an uncertain exchange

Claims never expire and are never automatically stolen. A suspended process
cannot be fenced by the OAuth provider, so a timeout cannot prove the credential
is safe to replay. Recovery is an explicit operator action; these instructions
do not authorize changes to a live system.

1. Pause every schedule and stop every Job, Service instance, and local command
   using this credential. Confirm that the old owner cannot resume. Keep all
   invocations stopped until recovery is complete.
2. Reauthenticate with the provider and securely add the usable refresh token as
   a new version of this same secret. Record its concrete version resource name
   without printing its value. If the previous persistence actually succeeded,
   reconcile the provider's current credential before choosing a version.
3. Calculate the guard path from the exact secret resource string. Inspect its
   contents and record the exact current GCS object generation. For example,
   `gcloud storage objects describe gs://BUCKET/oauth-rotations/DIGEST/guard.json --format='value(generation)'`
   reads the generation without credential data. Retain this observed generation
   throughout recovery; do not silently fetch a newer one after a conflict.
4. Write a local recovery JSON file containing the confirmed version name:

   ```json
   {"schema_version":1,"claimed":false,"claimed_at":null,"version":"projects/PROJECT/secrets/SECRET/versions/NEW_VERSION"}
   ```

5. Replace the guard only at the generation inspected in step 3:

   ```sh
   gcloud storage cp recovery.json gs://BUCKET/oauth-rotations/DIGEST/guard.json --if-generation-match=OBSERVED_GENERATION
   ```

   The [generation precondition](https://docs.cloud.google.com/storage/docs/request-preconditions)
   must fail if another actor changed the object. Investigate that change rather
   than retrying with an updated generation. Do not delete the guard: its
   concrete version handoff protects against a stale `latest` alias.
6. Verify the idle guard and concrete version, remove the local metadata file,
   and resume a single invocation before restoring the schedules.

The checked-in verification uses injected Secret Manager SDK and GCS CAS fakes,
including concurrent contenders, stale-generation release, denied/timed-out IAM,
and stale aliases. Terraform uses mocked providers. These tests make no live
provider exchange and perform no recovery or cloud deployment.
