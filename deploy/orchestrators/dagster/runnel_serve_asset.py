# Example Dagster asset + `ConfigurableResource` calling `runnel serve` (`POST /run`) on a
# private Cloud Run Service (or GKE Service) over HTTP.
# This is an example only and has not been run in CI or against a Dagster deployment.
#
# Auth & secret handling:
# - Uses a Dagster `ConfigurableResource` backed by `EnvVar("RUNNEL_SERVE_AUTH_TOKEN")` (or a
#   Dagster secret), never hardcoding the token in code.
# - The serve token must be at least 32 bytes of printable ASCII with no space or newline (`openssl rand -base64 32 | tr -d '\n'`);
#   `serve` refuses shorter tokens with exit code 2 (`RNL-SERVE-AUTH-TOKEN-TOO-SHORT`). The token
#   must be stored without a trailing newline (for example
#   `export RUNNEL_SERVE_AUTH_TOKEN="$(openssl rand -base64 32 | tr -d '\n')"` or pipe `printf '%s'`
#   instead of `echo` when writing to a secret store).
# - When `private_cloud_run=True`, sends the Google OIDC identity token in
#   `Authorization: Bearer <id_token>` and the serve token in `X-Runnel-Token` (or the custom
#   `RUNNEL_SERVE_AUTH_HEADER`; `runnel-transform serve` uses `X-Runnel-Transform-Token`).
# - Pub/Sub push and Eventarc cannot send `X-Runnel-Token`, so `POST /pubsub` (and `runnel-transform serve`
#   `POST /commit`) cannot be invoked by push subscriptions while the token is enabled.
#
# Answers of `POST /run` and what this asset does with them (docs/operations/orchestrators.md,
# "Keys and retries"). The body is always read before the status is judged, so a `502` keeps its
# `code`, `run_id` and `reused`:
# - `200`: the run succeeded (or a stored success was returned: `reused: true`).
# - `503` `service_busy`, and `502` with `code: pipeline_active`: nothing started. Wait (the
#   `Retry-After` header when present) and keep the SAME key.
# - `502` with any other code: the run failed. A failure is final for its key, so the step retry
#   (`context.retry_number` > 0) uses `<key>-r<n>`.
# - `400`, `401`: the request must change first; the step fails without a retry (unverified: that
#   `Failure(allow_retries=False)` skips the step `RetryPolicy`, from memory of the Dagster API).

# No `from __future__ import annotations` here on purpose: Dagster reads the `config` or resource
# annotation of the step function when it decorates it, and a postponed annotation is a string that
# Dagster 1.9 cannot resolve (DagsterInvalidConfigDefinitionError).

import time
from typing import Any, Optional

import requests
from dagster import (
    AssetExecutionContext,
    ConfigurableResource,
    Definitions,
    EnvVar,
    Failure,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
)
from google.auth.transport.requests import Request as GoogleAuthRequest
from google.oauth2 import id_token


class RunnelServeResource(ConfigurableResource):
    """Dagster resource holding the target `runnel serve` URL and secret token."""

    service_url: str = "https://runnel-serve-example-project.a.run.app"
    serve_token: str
    token_header: str = "X-Runnel-Token"
    private_cloud_run: bool = True
    request_timeout_seconds: int = 1800

    def trigger_run(self, idempotency_key: str) -> tuple[int, dict[str, Any], Optional[float]]:
        """POST /run once; return the status, the JSON body and the `Retry-After` seconds."""
        headers: dict[str, str] = {
            self.token_header: self.serve_token,
            "x-runnel-idempotency-key": idempotency_key,
        }
        if self.private_cloud_run:
            identity_token = id_token.fetch_id_token(GoogleAuthRequest(), self.service_url)
            headers["Authorization"] = f"Bearer {identity_token}"

        response = requests.post(
            f"{self.service_url.rstrip('/')}/run",
            headers=headers,
            timeout=self.request_timeout_seconds,
        )
        try:
            body = response.json()
        except ValueError:
            body = {}
        if not isinstance(body, dict):
            body = {}
        retry_after: Optional[float] = None
        try:
            retry_after = float(response.headers.get("Retry-After", ""))
        except ValueError:
            pass
        return response.status_code, body, retry_after


BUSY_WAIT_SECONDS = 30.0
BUSY_ATTEMPTS = 5


@asset(
    description="Example Dagster asset triggering `runnel serve` over HTTP (not run in CI).",
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def runnel_serve_extract(
    context: AssetExecutionContext,
    runnel_serve: RunnelServeResource,
) -> MaterializeResult:
    # A first try uses the stable key; a step retry follows a failure, which is final for its key.
    idempotency_key = f"dagster-{context.run_id}"
    if context.retry_number > 0:
        idempotency_key = f"{idempotency_key}-r{context.retry_number}"

    status, payload, retry_after = 0, {}, None
    for attempt in range(BUSY_ATTEMPTS):
        status, payload, retry_after = runnel_serve.trigger_run(idempotency_key)
        busy = status == 503 or (status == 502 and payload.get("code") == "pipeline_active")
        if not busy or attempt == BUSY_ATTEMPTS - 1:
            break
        time.sleep(retry_after if retry_after is not None else BUSY_WAIT_SECONDS)

    metadata = {
        "http_status": status,
        "code": MetadataValue.text(str(payload.get("code", ""))),
        "run_id": MetadataValue.text(str(payload.get("run_id", ""))),
        "idempotency_key": MetadataValue.text(idempotency_key),
    }
    if status in (400, 401):
        raise Failure(
            description=f"Serve refused the request (HTTP {status}); fix the request first.",
            metadata=metadata,
            allow_retries=False,
        )
    if status == 503 or (status == 502 and payload.get("code") == "pipeline_active"):
        raise Failure(
            description=f"Nothing ran: the service stayed busy (HTTP {status}) after {BUSY_ATTEMPTS} tries.",
            metadata=metadata,
        )
    if status != 200:
        raise Failure(
            description=f"Runnel run failed or the service errored (HTTP {status}).",
            metadata={**metadata, "reused": bool(payload.get("reused", False))},
        )
    return MaterializeResult(
        metadata={
            "run_id": MetadataValue.text(str(payload.get("run_id", ""))),
            "status": MetadataValue.text(str(payload.get("status", ""))),
            "reused": bool(payload.get("reused", False)),
            "idle": bool(payload.get("idle", False)),
            "idempotency_key": MetadataValue.text(idempotency_key),
        }
    )


defs = Definitions(
    assets=[runnel_serve_extract],
    resources={
        "runnel_serve": RunnelServeResource(
            service_url="https://runnel-serve-example-project.a.run.app",
            serve_token=EnvVar("RUNNEL_SERVE_AUTH_TOKEN"),
        )
    },
)
