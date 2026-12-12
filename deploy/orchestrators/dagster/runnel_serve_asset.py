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

from __future__ import annotations

from typing import Any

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

    def trigger_run(self, idempotency_key: str) -> dict[str, Any]:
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
        if response.status_code == 401:
            raise Failure(description="Serve authentication failed (HTTP 401).")
        if response.status_code == 503:
            raise Failure(description="Service busy (HTTP 503); retry with the same idempotency key.")
        response.raise_for_status()
        return response.json()


@asset(
    description="Example Dagster asset triggering `runnel serve` over HTTP (not run in CI).",
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def runnel_serve_extract(
    context: AssetExecutionContext,
    runnel_serve: RunnelServeResource,
) -> MaterializeResult:
    idempotency_key = f"dagster-{context.run_id}-retry-{context.retry_number}"
    payload = runnel_serve.trigger_run(idempotency_key)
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
