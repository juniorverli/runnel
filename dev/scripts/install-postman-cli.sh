#!/usr/bin/env bash
# Supply a reviewed HTTPS URL to the raw binary for this runner and its SHA-256.
# Usage: POSTMAN_CLI_URL=https://... POSTMAN_CLI_SHA256=<64 hex digits> \
#   dev/scripts/install-postman-cli.sh [bin-directory]
set -euo pipefail

: "${POSTMAN_CLI_SHA256:?set POSTMAN_CLI_SHA256 to the approved binary digest}"
: "${POSTMAN_CLI_URL:?set POSTMAN_CLI_URL to the approved HTTPS binary URL}"

if [[ ! $POSTMAN_CLI_SHA256 =~ ^[0-9a-fA-F]{64}$ ]]; then
  echo 'POSTMAN_CLI_SHA256 must contain exactly 64 hexadecimal characters.' >&2
  exit 2
fi

bin_dir=${1:-"$HOME/.local/bin"}
expected_sha256=$(printf '%s' "$POSTMAN_CLI_SHA256" | tr 'A-F' 'a-f')
umask 077
download_dir=$(mktemp -d)
staging_dir=
cleanup() {
  rm -rf "$download_dir"
  if [[ -n $staging_dir ]]; then
    rm -rf "$staging_dir"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

curl --fail --silent --show-error --location --proto '=https' \
  --proto-redir '=https' --retry 3 --output "$download_dir/postman" -- "$POSTMAN_CLI_URL"

if command -v sha256sum >/dev/null 2>&1; then
  checksum=$(sha256sum < "$download_dir/postman")
else
  checksum=$(shasum -a 256 < "$download_dir/postman")
fi
if [[ ${checksum%% *} != "$expected_sha256" ]]; then
  echo 'Postman CLI SHA-256 mismatch. Installation aborted.' >&2
  exit 1
fi

mkdir -p "$bin_dir"
if [[ -d $bin_dir/postman ]]; then
  echo 'The Postman CLI destination is a directory.' >&2
  exit 1
fi
staging_dir=$(mktemp -d "$bin_dir/.postman-install.XXXXXXXX")
install -m 0755 "$download_dir/postman" "$staging_dir/postman"
mv -f "$staging_dir/postman" "$bin_dir/postman"
printf 'Installed Postman CLI at %s/postman\n' "$bin_dir"
