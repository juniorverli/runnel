#!/bin/sh
# A small loop for a container that must run one `runnel run` per pull and has no timer of its own
# (a Deployment with this script as its command, in place of a CronJob, which cannot fire more than
# once a minute). Prefer `runnel serve --serve-project` (kubernetes-deployment.yaml), which keeps
# one process; this script starts one for every pull. Example only; not tested in CI.
#
#   PULL_INTERVAL_SECONDS   seconds between the starts of two pulls (default 20)
#   RUNNEL_PIPELINE       path of the Pipeline document (default /etc/runnel/pipelines/transit-feeds/pipeline.yaml)
#
# Each start is aligned to the interval from the first one, so a slow pull does not move the
# next starts later and one that overruns skips the starts it covers. Stops on SIGTERM.
interval="${PULL_INTERVAL_SECONDS:-20}"
pipeline="${RUNNEL_PIPELINE:-/etc/runnel/pipelines/transit-feeds/pipeline.yaml}"
stop=0
trap 'stop=1' TERM INT
next=$(date +%s)
while [ "$stop" -eq 0 ]; do
  /usr/local/bin/runnel run --pipeline "$pipeline" --json || echo "pull failed with exit code $?" >&2
  next=$((next + interval))
  now=$(date +%s)
  while [ "$next" -le "$now" ]; do
    next=$((next + interval))
  done
  # `sleep` in the background so that SIGTERM interrupts the wait.
  sleep $((next - now)) &
  wait $!
done
