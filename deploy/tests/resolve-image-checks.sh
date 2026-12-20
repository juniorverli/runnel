#!/usr/bin/env bash
# Checks deploy/resolve-image.sh against stub `docker` and `cosign` commands. No registry, no network,
# no signature: the stubs answer from files in a temporary directory. Written without a run.
#
#   deploy/tests/resolve-image-checks.sh
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
script=$(cd "$here/.." && pwd)/resolve-image.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin"

digest="sha256:$(printf 'a%.0s' {1..64})"
other="sha256:$(printf 'b%.0s' {1..64})"

# The stub docker prints the digest named in $STUB_DIGEST for `imagetools inspect`, records every call.
cat > "$work/bin/docker" <<'STUB'
#!/usr/bin/env bash
echo "docker $*" >> "$STUB_LOG"
case "$*" in
  "buildx imagetools inspect ghcr.io/"*) echo "\"${STUB_DIGEST}\"" ;;
  "buildx imagetools inspect "*) echo "\"${STUB_MIRROR_DIGEST:-$STUB_DIGEST}\"" ;;
  "buildx imagetools create "*) ;;
  *) echo "unexpected: $*" >&2; exit 9 ;;
esac
STUB
# The stub cosign fails when $STUB_COSIGN_FAIL is set, and prints JSON on standard output as the real one does.
cat > "$work/bin/cosign" <<'STUB'
#!/usr/bin/env bash
echo "cosign $*" >> "$STUB_LOG"
[[ -z ${STUB_COSIGN_FAIL:-} ]] || { echo "no matching signatures" >&2; exit 1; }
echo '[{"critical":{}}]'
STUB
chmod +x "$work/bin/docker" "$work/bin/cosign"

export STUB_LOG="$work/log"
export DOCKER="$work/bin/docker"
export COSIGN="$work/bin/cosign"
failures=0

check() { # check <name> <condition command...>
  local name=$1
  shift
  if "$@"; then echo "ok   $name"; else echo "FAIL $name"; failures=$((failures + 1)); fi
}

run() { # run <expected status> <args...>; leaves stdout in $work/out and stderr in $work/err
  local expected=$1 status=0
  shift
  : > "$STUB_LOG"
  "$script" "$@" > "$work/out" 2> "$work/err" || status=$?
  [[ $status -eq $expected ]] || { echo "  status $status, expected $expected" >&2; return 1; }
}

export STUB_DIGEST=$digest

out_is() { [[ $(cat "$work/out") == "$1" ]]; }
out_empty() { [[ ! -s $work/out ]]; }
log_has() { grep -q -- "$1" "$STUB_LOG"; }
log_lacks() { ! grep -q -- "$1" "$STUB_LOG"; }
err_has() { grep -q -- "$1" "$work/err"; }

check "a version exits 0" run 0 0.1.9
check "a version prints one pinned reference" out_is "ghcr.io/juniorverli/runnel@$digest"
check "the signature is checked with the release workflow identity" log_has \
  "^cosign verify ghcr.io/juniorverli/runnel@$digest --certificate-identity-regexp ^https://github.com/juniorverli/runnel/.github/workflows/release.yml@refs/tags/v --certificate-oidc-issuer https://token.actions.githubusercontent.com\$"

check "--ops exits 0" run 0 --ops 0.1.9
check "--ops resolves the -ops tag" log_has "inspect ghcr.io/juniorverli/runnel:0.1.9-ops"

: > "$STUB_LOG"
RUNNEL_IMAGE_REPOSITORY=Example-Org/Runnel "$script" 1.2.3 > "$work/out" 2> "$work/err"
check "the image path is lower case" log_has "ghcr.io/example-org/runnel:1.2.3"
check "the identity keeps the case of the repository" log_has "github.com/Example-Org/Runnel/"

export STUB_COSIGN_FAIL=1
check "a failed verification exits 1" run 1 0.1.9
check "a failed verification prints nothing on standard output" out_empty
unset STUB_COSIGN_FAIL

STUB_DIGEST=not-a-digest check "a malformed digest exits 1" run 1 0.1.9
check "a malformed digest is refused before cosign runs" log_lacks "^cosign"
check "a malformed digest prints nothing on standard output" out_empty

check "--mirror exits 0" run 0 --mirror registry.example/team/runnel 0.1.9
check "--mirror prints the mirror reference" out_is "registry.example/team/runnel@$digest"
check "--mirror copies by digest" log_has \
  "^docker buildx imagetools create --tag registry.example/team/runnel:0.1.9 ghcr.io/juniorverli/runnel@$digest\$"

STUB_MIRROR_DIGEST=$other check "a mirror that holds another digest exits 1" run 1 --mirror registry.example/team/runnel 0.1.9
check "a mirror that holds another digest prints nothing" out_empty

check "no version exits 2" run 2
check "no version prints the usage" err_has "^usage:"
check "a leading v exits 2" run 2 v0.1.9
check "a mirror with a tag exits 2" run 2 --mirror registry.example/team/runnel:tag 0.1.9
check "a mirror with a tag prints nothing" out_empty
check "an unknown option exits 2" run 2 --bogus 0.1.9
check "an unknown option is named" err_has "unknown option"

if [[ $failures -ne 0 ]]; then
  echo "$failures check(s) failed" >&2
  exit 1
fi
echo "all checks passed"
