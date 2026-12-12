#!/usr/bin/env bash
# AZURE_SUBSCRIPTION, AZURE_RESOURCE_GROUP, AZURE_STORAGE_ACCOUNT required.
# Uses Azure CLI login and Storage Blob Data Contributor on a public Azure HNS account.
# Verifies the provider primitives for 41-7 in a newly created filesystem.
set -euo pipefail
: "${AZURE_SUBSCRIPTION:?Set AZURE_SUBSCRIPTION}"
: "${AZURE_RESOURCE_GROUP:?Set AZURE_RESOURCE_GROUP}"
: "${AZURE_STORAGE_ACCOUNT:?Set AZURE_STORAGE_ACCOUNT}"
[[ "$AZURE_STORAGE_ACCOUNT" =~ ^[a-z0-9]{3,24}$ ]]
az_account=(--subscription "$AZURE_SUBSCRIPTION")
storage=(--account-name "$AZURE_STORAGE_ACCOUNT" --auth-mode login "${az_account[@]}")
work=$(mktemp -d)
container="runnel-proof-$(date +%s)-$(openssl rand -hex 6)"
created=0
cleanup() {
    local rc=$?
    if (( created )) && ! az storage fs delete --name "$container" "${storage[@]}" --yes --only-show-errors; then
        echo "Cleanup failed for $AZURE_STORAGE_ACCOUNT/$container" >&2
        rc=1
    fi
    rm -rf -- "$work"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

[[ $(az storage account show --name "$AZURE_STORAGE_ACCOUNT" --resource-group "$AZURE_RESOURCE_GROUP" \
    "${az_account[@]}" --query isHnsEnabled --output tsv) == true ]]
az storage fs create --name "$container" "${storage[@]}" --only-show-errors --output json |
    jq -e '.created == true' >/dev/null
created=1
az storage fs directory create --file-system "$container" --name control "${storage[@]}" --only-show-errors >/dev/null

token=$(az account get-access-token "${az_account[@]}" --resource https://storage.azure.com/ --query accessToken --output tsv)
url="https://$AZURE_STORAGE_ACCOUNT.blob.core.windows.net/$container/control/pointer.json"
# Pass the bearer header on stdin, outside curl's command-line arguments.
request() {
    printf 'header = "Authorization: Bearer %s"\n' "$token" |
        curl --disable --config - --silent --show-error --max-time 30 --output "$work/body" \
            --dump-header "$work/headers" --write-out '%{http_code}' \
            --header 'x-ms-version: 2023-11-03' \
            --header "x-ms-date: $(LC_ALL=C date -u '+%a, %d %b %Y %T GMT')" "$@" "$url"
}
expect() {
    local actual
    actual=$(request "${@:2}")
    if [[ "$actual" != "$1" ]]; then
        echo "Azure HTTP status $actual, expected $1" >&2
        cat "$work/body" >&2
        return 1
    fi
}
printf '%s\n' '{"objects":["old"]}' >"$work/old"
printf '%s\n' '{"objects":["old","new"]}' >"$work/new"
put=(--request PUT --header 'x-ms-blob-type: BlockBlob')
expect 201 "${put[@]}" --header 'If-None-Match: *' --data-binary "@$work/old"
etag=$(awk 'tolower($1) == "etag:" {sub(/\r$/, "", $2); print $2}' "$work/headers")
[[ "$etag" == \"*\" ]]
expect 412 "${put[@]}" --header 'If-None-Match: *' --data-binary "@$work/new"
expect 200 --header "If-Match: $etag"
cmp "$work/old" "$work/body"
expect 201 "${put[@]}" --header "If-Match: $etag" --data-binary "@$work/new"
expect 412 "${put[@]}" --header "If-Match: $etag" --data-binary "@$work/old"
expect 412 --header "If-Match: $etag"
expect 200
cmp "$work/new" "$work/body"
echo "ADLS Gen2 conditional create, ETag-pinned read, and stale ETag rejection passed"
