# Example Apache Airflow DAG that runs `runnel run` in Kubernetes via `KubernetesPodOperator`.
# This is an example only and has not been run in CI or against a Kubernetes cluster.
# Runs `runnel run` as a Pod (no HTTP endpoint, so no serve token applies). To call `runnel serve`
# over HTTP instead, see `runnel_serve_http_dag.py`.
# Parameters checked against `apache-airflow-providers-cncf-kubernetes` 10.x documentation.
#
# Prerequisites in the target namespace:
# - ServiceAccount `runnel-workload-identity` (see `deploy/gcp/gke-cronjob.yaml`).
# - ConfigMap `runnel-connection-config` holding `connection.yaml`, `source.yaml`,
#   `destination.yaml`, and `manifest.yaml` (see `docs/operations/kubernetes.md`).
# - Pod label `app: runnel-sync` so `deploy/gcp/gke-networkpolicy.yaml` selects this Pod.
#
# Idempotency and retry contract:
# - A terminal failure (`exit 3`) is final for its `--idempotency-key`, so Airflow retries use
#   `-try-{{ ti.try_number }}` to get a fresh key.
# - Use `{{ ts_nodash }}` (alphanumeric) rather than `{{ run_id }}` (which may contain `+`,
#   refused by `--idempotency-key`).
# - Matches `deploy/gcp/gke-cronjob.yaml` security settings: UID/GID 65532, non-root,
#   readOnlyRootFilesystem, dropped capabilities, RuntimeDefault seccomp, and `/tmp` emptyDir.

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

# Replace `<version>@sha256:<image-digest>` with the version tag and digest of the release image.
RUNNEL_IMAGE = "ghcr.io/juniorverli/runnel:<version>@sha256:<image-digest>"

with DAG(
    dag_id="runnel_kubernetes_extract",
    description="Example DAG invoking Runnel via KubernetesPodOperator (not run in CI).",
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["runnel", "kubernetes", "example"],
) as dag:
    extract = KubernetesPodOperator(
        task_id="runnel_run",
        name="runnel-sync",
        namespace="default",
        labels={"app": "runnel-sync"},
        service_account_name="runnel-workload-identity",
        image=RUNNEL_IMAGE,
        arguments=[
            "run",
            "--connection",
            "/etc/runnel/config/connections/example-connection/connection.yaml",
            "--idempotency-key",
            "airflow-{{ dag.dag_id }}-{{ ts_nodash }}-try-{{ ti.try_number }}",
            "--json",
        ],
        env_vars=[
            k8s.V1EnvVar(
                name="RUNNEL_INSTANCE_MEMORY_BYTES",
                value="536870912",
            ),
            # Optional pin: sha256 of connection.yaml.
            # k8s.V1EnvVar(name="RUNNEL_CONNECTION_CONFIG_SHA256", value="<sha256>"),
            # Required for BigQuery destinations; ignored by GCS destinations.
            # k8s.V1EnvVar(name="RUNNEL_CONTROL_BUCKET", value="example-control-bucket"),
        ],
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "250m", "memory": "256Mi"},
            limits={"cpu": "1", "memory": "512Mi"},
        ),
        security_context=k8s.V1PodSecurityContext(
            run_as_non_root=True,
            run_as_user=65532,
            run_as_group=65532,
            fs_group=65532,
            seccomp_profile=k8s.V1SeccompProfile(type="RuntimeDefault"),
        ),
        container_security_context=k8s.V1SecurityContext(
            allow_privilege_escalation=False,
            read_only_root_filesystem=True,
            capabilities=k8s.V1Capabilities(drop=["ALL"]),
        ),
        volumes=[
            k8s.V1Volume(
                name="runnel-config",
                config_map=k8s.V1ConfigMapVolumeSource(
                    name="runnel-connection-config",
                    items=[
                        k8s.V1KeyToPath(
                            key="connection.yaml",
                            path="connections/example-connection/connection.yaml",
                        ),
                        k8s.V1KeyToPath(
                            key="source.yaml",
                            path="connections/example-connection/source.yaml",
                        ),
                        k8s.V1KeyToPath(
                            key="destination.yaml",
                            path="connections/example-connection/destination.yaml",
                        ),
                        k8s.V1KeyToPath(
                            key="manifest.yaml",
                            path="manifests/example-source/manifest.yaml",
                        ),
                    ],
                ),
            ),
            k8s.V1Volume(
                name="tmp",
                empty_dir=k8s.V1EmptyDirVolumeSource(size_limit="256Mi"),
            ),
        ],
        volume_mounts=[
            k8s.V1VolumeMount(
                name="runnel-config",
                mount_path="/etc/runnel/config",
                read_only=True,
            ),
            k8s.V1VolumeMount(
                name="tmp",
                mount_path="/tmp",
            ),
        ],
        termination_grace_period=30,
        active_deadline_seconds=840,
        on_finish_action="delete_pod",
        get_logs=True,
    )
