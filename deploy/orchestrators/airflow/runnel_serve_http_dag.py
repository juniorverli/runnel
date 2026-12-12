# Example Apache Airflow / Cloud Composer DAG calling `runnel serve` (`POST /run`) on a private
# Cloud Run Service over HTTP.
# This is an example only and has not been run in CI or against Airflow / Cloud Composer.
#
# Auth & secret handling:
# - Behind Cloud Run IAM, the Google OIDC identity token travels in `Authorization: Bearer <id_token>`
#   and Cloud Run strips its signature before reaching the container. Therefore, send the Runnel serve
#   token in `X-Runnel-Token` (or `RUNNEL_SERVE_AUTH_HEADER`; `runnel-transform serve` uses `X-Runnel-Transform-Token`).
# - Read the serve token (>= 32 bytes of printable ASCII, no space or newline, generated with `openssl rand -base64 32 | tr -d '\n'`)
#   from an Airflow Connection password or Variable/Secrets backend, never hardcoded in DAG code.
#   Write it without a trailing newline (for
#   example `airflow variables set runnel_serve_auth_token "$(openssl rand -base64 32 | tr -d '\n')"`
#   or `printf '%s' "$TOKEN"` when seeding a secrets backend).
# - Pub/Sub push and Eventarc cannot send `X-Runnel-Token`, so `POST /pubsub` (and `runnel-transform serve`
#   `POST /commit`) cannot be reached by push subscriptions while the token is enabled.

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from google.auth.transport.requests import Request as GoogleAuthRequest
from google.oauth2 import id_token

SERVICE_URL = "https://runnel-serve-example-project.a.run.app"
SERVE_AUTH_CONN_ID = "runnel_serve_auth"
REQUEST_TIMEOUT_SECONDS = 1800


def _load_serve_token() -> str:
    """Load the >= 32-byte serve token from an Airflow Connection password or Variable."""
    try:
        conn = BaseHook.get_connection(SERVE_AUTH_CONN_ID)
        if conn.password:
            return conn.password
    except Exception:
        pass
    token = Variable.get("runnel_serve_auth_token", default_var="")
    if not token:
        raise ValueError(
            "Missing serve token: store >= 32 random bytes in Airflow Connection "
            f"`{SERVE_AUTH_CONN_ID}` password or Variable `runnel_serve_auth_token`."
        )
    return token


with DAG(
    dag_id="runnel_serve_http_extract",
    description="Example DAG invoking `runnel serve` over HTTP (not run in CI).",
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["runnel", "serve", "example"],
) as dag:

    @task
    def trigger_runnel_serve(**context: Any) -> dict[str, Any]:
        serve_token = _load_serve_token()
        identity_token = id_token.fetch_id_token(GoogleAuthRequest(), SERVICE_URL)
        idempotency_key = (
            f"airflow-{context['dag'].dag_id}-{context['ts_nodash']}"
            f"-try-{context['ti'].try_number}"
        )
        headers = {
            "Authorization": f"Bearer {identity_token}",
            "X-Runnel-Token": serve_token,
            "x-runnel-idempotency-key": idempotency_key,
        }
        response = requests.post(
            f"{SERVICE_URL}/run",
            headers=headers,
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        return response.json()

    trigger_runnel_serve()
