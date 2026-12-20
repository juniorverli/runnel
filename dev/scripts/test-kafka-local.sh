#!/usr/bin/env bash
# Counted correctness checks of the Kafka destination against an explicitly disposable loopback
# broker. --external never provisions or calls a container tool. --local-podman starts one
# disposable Redpanda in rootless Podman for this run only, with a 768 MiB memory limit, published
# on a free loopback port, and removes it when the script ends. The broker takes plain connections
# and creates no topic on first use: the tests create the topics they read and leave the missing
# one missing.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='usage: dev/scripts/test-kafka-local.sh [--external|--local-podman]'
[[ $# -le 1 ]] || { echo "$usage" >&2; exit 64; }
mode=${1:---local-podman}
container_name=
test_log=
cleanup() {
  [[ -z $container_name ]] || podman rm --force "$container_name" >/dev/null 2>&1 || true
  [[ -z $test_log ]] || rm -f "$test_log"
}
case "$mode" in
  --external)
    [[ ${RUNNEL_TEST_KAFKA_DISPOSABLE:-} == 1 ]] || { echo '--external requires RUNNEL_TEST_KAFKA_DISPOSABLE=1 for a disposable loopback broker' >&2; exit 64; }
    port=${RUNNEL_TEST_KAFKA_PORT:-}
    if ! [[ $port =~ ^[1-9][0-9]{0,4}$ ]] || ((port > 65535)); then
      echo '--external requires RUNNEL_TEST_KAFKA_PORT in 1..65535' >&2
      exit 64
    fi
    ;;
  --local-podman)
    command -v podman >/dev/null || { echo '--local-podman needs podman' >&2; exit 69; }
    command -v python3 >/dev/null || { echo '--local-podman needs python3 to pick a free port' >&2; exit 69; }
    ;;
  *) echo "$usage" >&2; exit 64 ;;
esac
ci_bin=$(dev/scripts/runnel-ci.sh --print-path)
test_log=$(mktemp)
trap cleanup EXIT
if [[ $mode == --local-podman ]]; then
  container_name="runnel-kafka-test-${RANDOM}-${RANDOM}"
  # The broker advertises the address a client must come back to, so the port is chosen first and
  # the container listens, publishes and advertises that same one.
  port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
  podman run --detach --rm --name "$container_name" --memory 768m \
    --publish "127.0.0.1:${port}:${port}" docker.io/redpandadata/redpanda:v24.3.7 \
    redpanda start --mode dev-container --smp 1 --memory 512M --reserve-memory 0M \
    --kafka-addr "0.0.0.0:${port}" --advertise-kafka-addr "127.0.0.1:${port}" \
    --set redpanda.auto_create_topics_enabled=false >/dev/null
fi
ready=false
for _ in $(seq 1 90); do
  if [[ -z $container_name ]] || podman exec "$container_name" rpk cluster info --brokers "127.0.0.1:${port}" >/dev/null 2>&1; then
    if nc -z -w 1 127.0.0.1 "$port"; then ready=true; break; fi
  fi
  sleep 1
done
if [[ $ready != true ]]; then
  [[ -z $container_name ]] || podman logs "$container_name" 2>&1 | sed 's/^/  /' >&2
  echo 'Disposable loopback Kafka broker did not become ready.' >&2
  exit 1
fi
export RUNNEL_TEST_KAFKA_DISPOSABLE=1 RUNNEL_TEST_KAFKA_PORT="$port"
# Each check is one ignored test run alone, so the harness check counts exactly one passing test.
broker_tests=(
  a_run_delivers_every_record_as_one_keyed_message
  a_compressed_run_reads_back_the_same_messages
  an_unkeyed_run_spreads_over_the_partitions
  a_missing_topic_ends_the_run_as_a_failed_write
  an_unreachable_broker_ends_the_run_as_a_failed_write
)
executed=0
failed=()
cargo_status=0
# check KIND TEST COMMAND...: run one ignored test and require that exactly one test ran and passed.
# A test that fails, or that does not run as exactly one passing test, is recorded and the run goes
# on, so one run shows every failure; the script fails at the end with the list.
check() {
  local kind=$1 test=$2 status=0
  shift 2
  "$@" | tee "$test_log" || status=$?
  if ((status != 0)); then
    echo "Kafka gate: the $kind test $test failed (cargo exit status $status)." >&2
    failed+=("$kind: $test")
    ((cargo_status != 0)) || cargo_status=$status
  elif ! "$ci_bin" verify-harness "$test_log"; then
    echo "Disposable Kafka gate must execute exactly one passing $kind test: $test." >&2
    failed+=("$kind: $test (did not run as exactly one passing test)")
  else
    executed=$((executed + 1))
  fi
}
for test in "${broker_tests[@]}"; do
  check broker "$test" cargo test --locked -p runnel-kafka --test broker "$test" -- --ignored --exact --nocapture
done
# Each loop passed only after the harness check saw exactly one passing test, so this counts tests
# that ran. It fails when none did, as an empty list would.
if ((${#failed[@]} > 0)); then
  echo "Kafka gate: ${#failed[@]} of $((executed + ${#failed[@]})) tests failed:" >&2
  printf '  %s\n' "${failed[@]}" >&2
  # The exit status of the first failing cargo run is kept, as before; a test that ran but was not
  # exactly one passing test exits 1.
  exit "$((cargo_status != 0 ? cargo_status : 1))"
fi
echo "Kafka gate: $executed tests ran, each checked to be exactly one passing test; none skipped."
if ((executed == 0)); then
  echo 'Kafka gate: no test ran, so the run proves nothing.' >&2
  exit 1
fi
