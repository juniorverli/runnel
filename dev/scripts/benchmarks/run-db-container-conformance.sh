#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} == --help ]]; then
  cat <<'HELP'
Run SQL conformance checks against fresh, disposable containers.
DB_CONTAINER_RUNTIME selects docker or podman. With no override, the first
reachable engine is used. DB_ENGINES is a space-separated list, defaulting
to postgres mysql mssql clickhouse starrocks trino. DB_OUTPUT_DIR selects a
new directory for evidence and report.json. No database ports are published.

Override images via DB_POSTGRES_IMAGE, DB_MYSQL_IMAGE, DB_MSSQL_IMAGE,
DB_CLICKHOUSE_IMAGE, DB_STARROCKS_IMAGE and DB_TRINO_IMAGE.
DB_STARTUP_TIMEOUT_SECONDS (240) and DB_QUERY_TIMEOUT_SECONDS (30) bound
readiness and individual SQL client calls. DB_PLATFORM overrides the image
platform when an engine needs emulation. Selecting MSSQL accepts its EULA.
An optional DB_CONFORMANCE_DRIVER executable runs after the built-in SQL
checks. It receives the family, runtime executable and container ID, and
must return nonzero on failure. Requires Python 3.
HELP
  exit 0
fi

die() { printf '%s\n' "$*" >&2; exit 2; }

command -v python3 >/dev/null
runtime=${DB_CONTAINER_RUNTIME:-}
if [[ -z $runtime ]]; then
  for candidate in docker podman; do
    if command -v "$candidate" >/dev/null && "$candidate" info >/dev/null 2>&1; then
      runtime=$candidate
      break
    fi
  done
fi
if [[ -z $runtime ]] || ! "$runtime" info >/dev/null 2>&1; then
  die "No reachable container runtime"
fi

startup_timeout=${DB_STARTUP_TIMEOUT_SECONDS:-240}
query_timeout=${DB_QUERY_TIMEOUT_SECONDS:-30}
[[ $startup_timeout =~ ^[1-9][0-9]{0,8}$ && $query_timeout =~ ^[1-9][0-9]{0,8}$ ]] ||
  die "Timeouts must be positive integers"
engine_list=${DB_ENGINES:-postgres mysql mssql clickhouse starrocks trino}
read -r -a engines <<<"$engine_list"
[[ ${#engines[@]} -gt 0 && $engine_list != *$'\n'* ]] || die "Set DB_ENGINES on one line"
seen=' '
for family in "${engines[@]}"; do
  case $family in postgres | mysql | mssql | clickhouse | starrocks | trino) ;; *) die "Unknown engine: $family" ;; esac
  [[ $seen != *" $family "* ]] || die "Duplicate engine: $family"
  seen+="$family "
done
driver=${DB_CONFORMANCE_DRIVER:-}
[[ -z $driver || ( -f $driver && -x $driver ) ]] || die "DB_CONFORMANCE_DRIVER must be executable"

out=${DB_OUTPUT_DIR:-target/benchmarks/db-$(date -u +%Y%m%dT%H%M%SZ)-$$}
mkdir -p "$(dirname "$out")"
mkdir "$out"
printf 'connector.name=memory\n' >"$out/memory.properties"
# Trino runs as an unprivileged user inside the container.
chmod 644 "$out/memory.properties"
password="RunnelFixture_$(python3 -c 'import secrets; print(secrets.token_hex(12))')"

container=
cleanup() {
  if [[ -n $container ]]; then "$runtime" rm -fv "$container" >/dev/null; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

timed_exec() {
  local seconds=$1
  shift
  python3 - "$seconds" "$runtime" exec "$container" "$@" <<'PY'
import subprocess
import sys

try:
    result = subprocess.run(sys.argv[2:], stdin=subprocess.DEVNULL, timeout=int(sys.argv[1]))
except subprocess.TimeoutExpired:
    sys.exit("SQL client timed out")
sys.exit(result.returncode)
PY
}

sql() {
  local query=$1
  local seconds=${2:-$query_timeout}
  case $family in
    postgres)
      timed_exec "$seconds" psql -X -h 127.0.0.1 -U fixture -d fixture -At \
        -v ON_ERROR_STOP=1 -c "$query" ;;
    mysql)
      timed_exec "$seconds" mysql -h 127.0.0.1 -u fixture --batch --skip-column-names \
        fixture -e "$query" ;;
    mssql)
      # sqlcmd's -b propagates SQL errors. -C trusts the fixture's self-signed certificate.
      timed_exec "$seconds" /opt/mssql-tools18/bin/sqlcmd -S 127.0.0.1 -U sa \
        -d tempdb -b -C -h -1 -W -Q "SET NOCOUNT ON; $query" ;;
    clickhouse)
      timed_exec "$seconds" clickhouse-client --format TSVRaw --query "$query" ;;
    starrocks)
      timed_exec "$seconds" mysql -h 127.0.0.1 -P 9030 -u root --batch \
        --skip-column-names -e "$query" ;;
    trino)
      timed_exec "$seconds" trino --server http://localhost:8080 --output-format TSV \
        --execute "$query" ;;
  esac
}

ready() {
  local remaining deadline=$((SECONDS + startup_timeout))
  while (( SECONDS < deadline )); do
    remaining=$((deadline - SECONDS))
    if (( remaining > query_timeout )); then remaining=$query_timeout; fi
    case $family in
      starrocks)
        if timed_exec "$remaining" mysql -h 127.0.0.1 -P 9030 -u root --batch -e 'SHOW BACKENDS' |
           awk -F '\t' 'NR == 1 { for (i = 1; i <= NF; i++) if ($i == "Alive") alive = i }
                        NR > 1 && alive && tolower($alive) == "true" { ready = 1 }
                        END { exit !ready }'; then
          return 0
        fi ;;
      *) if sql 'SELECT 1' "$remaining" >/dev/null; then return 0; fi ;;
    esac
    if (( SECONDS < deadline )); then sleep 1; fi
  done
  printf '%s did not become ready within %ss\n' "$family" "$startup_timeout" >&2
  return 1
}

expect() {
  local check=$1 expected=$2 query=$3 actual
  actual=$(sql "$query") || return 1
  # sqlcmd may append blank lines and CRs. Expected values contain only IDs.
  actual=$(printf '%s\n' "$actual" | tr -d '\r' | sed '/^[[:space:]]*$/d')
  if [[ $actual != "$expected" ]]; then
    printf '%s: expected [%s], got [%s]\n' "$check" "$expected" "$actual" >&2
    return 1
  fi
  printf 'PASS %s\n' "$check"
}

check_family() {
  local image table=conformance_rows schema='(id BIGINT NOT NULL, payload VARCHAR(32))'
  local -a args=()
  if [[ -n ${DB_PLATFORM:-} ]]; then args+=(--platform "$DB_PLATFORM"); fi
  case $family in
    postgres)
      image=${DB_POSTGRES_IMAGE:-postgres:17}
      args+=(-e POSTGRES_USER=fixture -e POSTGRES_DB=fixture -e POSTGRES_HOST_AUTH_METHOD=trust) ;;
    mysql)
      image=${DB_MYSQL_IMAGE:-mysql:8.4}
      args+=(-e MYSQL_DATABASE=fixture -e MYSQL_USER=fixture -e "MYSQL_PASSWORD=$password"
        -e MYSQL_RANDOM_ROOT_PASSWORD=yes -e "MYSQL_PWD=$password") ;;
    mssql)
      image=${DB_MSSQL_IMAGE:-mcr.microsoft.com/mssql/server:2022-latest}
      args+=(-e ACCEPT_EULA=Y -e MSSQL_PID=Developer -e "MSSQL_SA_PASSWORD=$password" -e "SQLCMDPASSWORD=$password") ;;
    clickhouse)
      image=${DB_CLICKHOUSE_IMAGE:-clickhouse/clickhouse-server:25.8}
      schema='(id Int64, payload Nullable(String)) ENGINE = MergeTree ORDER BY id' ;;
    starrocks)
      image=${DB_STARROCKS_IMAGE:-starrocks/allin1-ubuntu:latest}
      table=fixture.conformance_rows
      schema+=' ENGINE=OLAP DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")' ;;
    trino)
      image=${DB_TRINO_IMAGE:-trinodb/trino:475}
      table=conformance.default.conformance_rows
      schema='(id BIGINT, payload VARCHAR(32))' ;;
  esac
  printf '%s\n' "$image" >"$out/$family.image"
  container=$("$runtime" create ${args[@]+"${args[@]}"} "$image") || return 1
  "$runtime" inspect -f '{{.Image}}' "$container" >"$out/$family.image-id" || return 1
  if [[ $family == trino ]]; then
    "$runtime" cp "$out/memory.properties" "$container:/etc/trino/catalog/conformance.properties" || return 1
  fi
  "$runtime" start "$container" || return 1
  ready || return 1
  if [[ $family == starrocks ]]; then sql 'CREATE DATABASE fixture' || return 1; fi
  sql "CREATE TABLE $table $schema" || return 1
  sql "INSERT INTO $table (id, payload) VALUES (30, 'third'), (10, 'first'), (20, NULL)" || return 1

  if [[ $family == mssql ]]; then
    expect first_page $'10\n20' "SELECT TOP (2) id FROM $table ORDER BY id" || return 1
    expect next_page 30 "SELECT TOP (2) id FROM $table WHERE id > 20 ORDER BY id" || return 1
  else
    expect first_page $'10\n20' "SELECT id FROM $table ORDER BY id LIMIT 2" || return 1
    expect next_page 30 "SELECT id FROM $table WHERE id > 20 ORDER BY id LIMIT 2" || return 1
  fi
  expect nullable_value 20 "SELECT id FROM $table WHERE payload IS NULL" || return 1
  expect text_value 10 "SELECT id FROM $table WHERE payload = 'first'" || return 1
  sql "INSERT INTO $table (id, payload) VALUES (40, 'appended')" || return 1
  expect append_count 4 "SELECT COUNT(*) FROM $table" || return 1
  if [[ -n $driver ]]; then "$driver" "$family" "$runtime" "$container" || return 1; fi
  sql "DROP TABLE $table" || return 1
}

for family in "${engines[@]}"; do
  printf 'Checking %s\n' "$family" >&2
  status=0
  check_family >"$out/$family.log" 2>&1 || status=$?
  if (( status != 0 )) && [[ -n $container ]]; then
    "$runtime" logs "$container" >"$out/$family.container.log" 2>&1 || true
  fi
  if ! cleanup 2>>"$out/$family.log"; then
    printf 'Container cleanup failed for %s\n' "$family" >&2
    status=1
    # Preserve the ID for the EXIT trap's retry.
    printf '%s\n' "$status" >"$out/$family.exit"
    break
  fi
  container=
  printf '%s\n' "$status" >"$out/$family.exit"
done

python3 - "$out" "$runtime" "${engines[@]}" <<'PY'
import json
from pathlib import Path
import sys

out, runtime, *families = sys.argv[1:]
root = Path(out)
report = {"runtime": runtime, "engines": {}}


def read_evidence(family, suffix):
    path = root / f"{family}.{suffix}"
    return path.read_text().strip() if path.exists() else None


for family in families:
    status = read_evidence(family, "exit")
    report["engines"][family] = {
        "image": read_evidence(family, "image"),
        "image_id": read_evidence(family, "image-id"),
        "exit_code": int(status) if status is not None else None,
        "passed": status == "0",
        "log": f"{family}.log" if status is not None else None,
    }
report["passed"] = all(engine["passed"] for engine in report["engines"].values())
path = root / "report.json"
path.write_text(json.dumps(report, indent=2) + "\n")
print(path)
sys.exit(0 if report["passed"] else 1)
PY
