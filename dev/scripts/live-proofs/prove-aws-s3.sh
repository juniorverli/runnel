#!/usr/bin/env bash
# AWS_REGION required. Uses the AWS CLI credential chain and a new versioned bucket.
# Verifies S3's provider primitives for 40-7. Requires a current AWS CLI and jq.
set -euo pipefail
: "${AWS_REGION:?Set AWS_REGION to the approved proof region}"
export AWS_PAGER=""
unset AWS_ENDPOINT_URL AWS_ENDPOINT_URL_S3
export AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true
aws_s3() { aws --region "$AWS_REGION" s3api "$@"; }
work=$(mktemp -d)
bucket="runnel-proof-$(date +%s)-$(openssl rand -hex 6)"
created=0
remove_bucket() {
    aws_s3 list-object-versions --bucket "$bucket" --output json |
        jq -c '{Objects: ([.Versions[]?, .DeleteMarkers[]?] | map({Key, VersionId}))}' >"$work/delete.json" || return 1
    if jq -e '.Objects | length > 0' "$work/delete.json" >/dev/null; then
        aws_s3 delete-objects --bucket "$bucket" --delete "file://$work/delete.json" --output json |
            jq -e '(.Errors // []) | length == 0' >/dev/null || return 1
    fi
    aws_s3 delete-bucket --bucket "$bucket"
}
cleanup() {
    local rc=$?
    trap - EXIT
    if (( created )); then
        if ! remove_bucket; then
            echo "Cleanup failed for s3://$bucket" >&2
            rc=1
        fi
    fi
    rm -rf -- "$work"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

location=()
if [[ "$AWS_REGION" != us-east-1 ]]; then
    location=(--create-bucket-configuration "LocationConstraint=$AWS_REGION")
fi
aws_s3 create-bucket --bucket "$bucket" ${location[@]+"${location[@]}" >/dev/null
created=1
aws_s3 put-public-access-block --bucket "$bucket" \
    --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws_s3 put-bucket-versioning --bucket "$bucket" --versioning-configuration Status=Enabled

printf '%s\n' '{"objects":["old"]}' >"$work/old"
printf '%s\n' '{"objects":["old","new"]}' >"$work/new"
put() { aws_s3 put-object --bucket "$bucket" --key pointer.json --output json "$@"; }

# S3 documents an eventual propagation period after first enabling versioning.
for ((attempt=1; attempt<=30; attempt++)); do
    first=$(put --body "$work/old")
    if jq -e '.VersionId | type == "string" and . != "null" and length > 0' <<<"$first" >/dev/null; then break; fi
    sleep 30
done
version=$(jq -er '.VersionId | strings | select(. != "null" and length > 0)' <<<"$first")
etag=$(jq -er '.ETag | strings | select(length > 0)' <<<"$first")
expect_conflict() {
    if put "$@" >"$work/conflict" 2>"$work/error"; then
        echo "Conditional write unexpectedly succeeded" >&2
        return 1
    fi
    if ! grep -Fq '(PreconditionFailed)' "$work/error"; then
        cat "$work/error" >&2
        return 1
    fi
}
expect_conflict --body "$work/new" --if-none-match '*'
aws_s3 get-object --bucket "$bucket" --key pointer.json "$work/read" >/dev/null
cmp "$work/old" "$work/read"
put --body "$work/new" --if-match "$etag" >/dev/null
expect_conflict --body "$work/old" --if-match "$etag"
aws_s3 get-object --bucket "$bucket" --key pointer.json --version-id "$version" "$work/read" >/dev/null
cmp "$work/old" "$work/read"
aws_s3 get-object --bucket "$bucket" --key pointer.json "$work/read" >/dev/null
cmp "$work/new" "$work/read"
echo "S3 version-pinned read, conditional create, and stale ETag rejection passed"
