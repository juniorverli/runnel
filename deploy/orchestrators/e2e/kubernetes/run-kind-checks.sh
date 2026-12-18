#!/usr/bin/env bash
# The Kubernetes check of the orchestrator examples, on a throwaway kind cluster:
#
#   deploy/orchestrators/e2e/kubernetes/run-kind-checks.sh <path to the runnel binary>
#
# It builds a test image around the binary (the small-profile build of the workflow), loads it into a
# new cluster, and applies deploy/gcp/gke-cronjob.yaml and deploy/short-interval/kubernetes-deployment.yaml
# with only the image, the Pipeline documents and one host-path volume changed. It asserts:
#   1. a Job made from the CronJob runs `runnel run` and succeeds;
#   2. a second Job started while the first still holds the Pipeline's lease is refused with exit 75
#      (`pipeline_active`) and starts nothing;
#   3. the Deployment becomes available and its serve process commits at least one run on its own timer.
# The source is a static file served from this host with a delay, so the first Job is still reading
# when the second starts. Needs docker, kind, kubectl and python3 (all on a hosted ubuntu-24.04 runner,
# unverified). It deletes its cluster on exit.
set -euo pipefail

binary=${1:?usage: run-kind-checks.sh <runnel binary>}
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../../.." && pwd)
cluster=runnel-e2e
node="$cluster-control-plane"
image=runnel-e2e:ci
work=$(mktemp -d)
server_pid=

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

cleanup() {
  status=$?
  if [[ $status -ne 0 ]]; then
    echo "== diagnostics (exit status $status)" >&2
    kubectl get pods,jobs,cronjobs,deployments --all-namespaces >&2 || true
    kubectl describe pods >&2 || true
    for pod in $(kubectl get pods -o name 2>/dev/null || true); do
      echo "== logs of $pod" >&2
      kubectl logs "$pod" --tail=60 >&2 || true
    done
  fi
  [[ -n $server_pid ]] && kill "$server_pid" 2>/dev/null || true
  kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT

[[ -x $binary ]] || fail "$binary is not an executable file"
for tool in docker kind kubectl python3; do
  command -v "$tool" >/dev/null || fail "$tool is not installed"
done

echo '== build the test image'
mkdir "$work/image"
cp "$binary" "$work/image/runnel"
cp "$here/Dockerfile" "$work/image/Dockerfile"
docker build --tag "$image" "$work/image"

echo '== create the cluster and load the image'
kind create cluster --name "$cluster" --wait 180s
kind load docker-image "$image" --name "$cluster"
docker exec "$node" mkdir -p -m 0777 /data

# The runner host as the cluster's pods see it: the gateway of the container network `kind`.
gateway=$(docker network inspect kind --format '{{range .IPAM.Config}}{{println .Gateway}}{{end}}' \
  | grep -E '^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$' | head -n 1)
[[ -n $gateway ]] || fail 'no IPv4 gateway on the docker network kind'
echo "gateway: $gateway"

echo '== start the source'
python3 "$repo/deploy/orchestrators/e2e/fixture_server.py" \
  --directory "$repo/deploy/orchestrators/e2e/bundle/source" --bind 0.0.0.0 --port 8765 --delay 20 &
server_pid=$!
for _ in $(seq 1 50); do
  (: </dev/tcp/127.0.0.1/8765) 2>/dev/null && break
  sleep 0.2
done
(: </dev/tcp/127.0.0.1/8765) 2>/dev/null || fail 'the source did not start'

render() { # render <template> <manifest id>
  sed -e "s/@GATEWAY@/$gateway/g" -e "s/@MANIFEST_ID@/${2:-}/g" "$1"
}
render "$here/manifest.template" example-source >"$work/cronjob-manifest.yaml"
render "$here/cronjob-pipeline.template" >"$work/cronjob-pipeline.yaml"
# The Deployment example mounts its manifest at manifests/<id>/manifest.yaml and a descriptor file
# next to it; both names are read from the example, so the check follows a rename there.
deployment_example="$repo/deploy/short-interval/kubernetes-deployment.yaml"
serve_manifest_id=$(grep -o 'manifests/[^/]*/manifest.yaml' "$deployment_example" | head -n 1 | cut -d/ -f2)
serve_descriptor_key=$(grep -o 'key: [^ ]*\.pb' "$deployment_example" | head -n 1 | cut -d' ' -f2)
[[ -n $serve_manifest_id && -n $serve_descriptor_key ]] || fail 'the Deployment example names no manifest folder or descriptor file'
render "$here/manifest.template" "$serve_manifest_id" >"$work/serve-manifest.yaml"
render "$here/serve-pipeline.template" "$serve_manifest_id" >"$work/serve-pipeline.yaml"
: >"$work/$serve_descriptor_key"
use_test_image() {
  sed 's|ghcr.io/juniorverli/runnel:<version>@sha256:<image-digest>|'"$image"'|' "$1"
}
host_path_patch() { # host_path_patch <path of the pod spec in the object>
  printf '[{"op":"add","path":"%s/volumes/-","value":{"name":"data","hostPath":{"path":"/data","type":"Directory"}}},{"op":"add","path":"%s/containers/0/volumeMounts/-","value":{"name":"data","mountPath":"/data"}}]' "$1" "$1"
}

echo '== the CronJob example'
kubectl create configmap runnel-pipeline-config \
  --from-file=pipeline.yaml="$work/cronjob-pipeline.yaml" --from-file=manifest.yaml="$work/cronjob-manifest.yaml"
use_test_image "$repo/deploy/gcp/gke-cronjob.yaml" >"$work/cronjob.yaml"
kubectl apply -f "$work/cronjob.yaml"
kubectl patch cronjob runnel-sync --type=json -p "$(host_path_patch /spec/jobTemplate/spec/template/spec)"

kubectl create job runnel-sync-first --from=cronjob/runnel-sync
phase=
for _ in $(seq 1 60); do
  phase=$(kubectl get pods -l job-name=runnel-sync-first -o jsonpath='{.items[0].status.phase}' 2>/dev/null || true)
  [[ $phase == Running ]] && break
  sleep 2
done
[[ $phase == Running ]] || fail "the first Job's pod is $phase, not Running"
# The first run holds the lease for the 20 seconds the source takes to answer.
sleep 5
kubectl create job runnel-sync-second --from=cronjob/runnel-sync
kubectl wait --for=condition=failed job/runnel-sync-second --timeout=120s
exit_code=$(kubectl get pods -l job-name=runnel-sync-second -o jsonpath='{.items[0].status.containerStatuses[0].state.terminated.exitCode}')
[[ $exit_code == 75 ]] || fail "the second Job's container exited $exit_code, expected 75 (pipeline_active)"
# Read the whole log first: `grep -q` exits at the first match, and under pipefail the writer's SIGPIPE
# would fail the check when the log is longer than the pipe buffer.
second_log=$(kubectl logs job/runnel-sync-second)
grep -q pipeline_active <<<"$second_log" || fail "the second Job's output does not name pipeline_active"
kubectl wait --for=condition=complete job/runnel-sync-first --timeout=180s
first_log=$(kubectl logs job/runnel-sync-first)
grep -q '"run_id"' <<<"$first_log" || fail "the first Job's output holds no run_id"
echo 'CronJob: one successful run, one refused concurrent run'

echo '== the short-interval Deployment example'
kubectl create secret generic runnel-serve-auth --from-literal=token="$(openssl rand -hex 32)"
kubectl create configmap runnel-transit-feeds-config \
  --from-file=serve.yaml="$repo/deploy/short-interval/serve.yaml" \
  --from-file=pipeline.yaml="$work/serve-pipeline.yaml" \
  --from-file=manifest.yaml="$work/serve-manifest.yaml" \
  --from-file="$serve_descriptor_key=$work/$serve_descriptor_key"
use_test_image "$deployment_example" >"$work/deployment.yaml"
kubectl apply -f "$work/deployment.yaml"
kubectl patch deployment runnel-transit-feeds --type=json -p "$(host_path_patch /spec/template/spec)"
kubectl rollout status deployment/runnel-transit-feeds --timeout=180s
committed=
for _ in $(seq 1 60); do
  committed=$(docker exec "$node" find /data/lake-serve -type f 2>/dev/null | head -n 1 || true)
  [[ -n $committed ]] && break
  sleep 2
done
[[ -n $committed ]] || fail 'the serve process wrote nothing to its destination within 120 seconds'
echo 'Deployment: available, and its serve process committed on its own timer'
echo 'kubernetes checks: ok'
