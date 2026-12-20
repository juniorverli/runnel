#!/usr/bin/env bash
# Resolve a release tag of the Runnel image to a digest, verify the signature the release workflow
# made, and print one digest-pinned reference. Example only, not run: nothing in this repository
# has run it against a registry.
#
#   deploy/resolve-image.sh [--ops] [--mirror <registry/path>] <version>
#
#   <version>   the release version without the leading `v`, for example 0.1.9.
#   --ops       resolve the `<version>-ops` image (entrypoint `runnel-ops`) instead of the runtime image.
#   --mirror    copy the verified image, by digest, to <registry/path> (for example an Artifact Registry
#               repository, which Cloud Run reads and ghcr.io it does not) and print the mirror reference.
#               The signature is verified on the source before the copy. The copy keeps the digest, but the
#               signature object is not copied by `imagetools create` (unverified for a given registry):
#               verify against the ghcr.io reference, which this script printed to standard error, not the mirror.
#
# Environment:
#   RUNNEL_IMAGE_REPOSITORY  the source repository, `<owner>/<name>` as GitHub writes it. Default
#                            juniorverli/runnel. The image path is that value in lower case on ghcr.io, and
#                            the signature identity is built from the same value, as release.yml does.
#   DOCKER                   the docker command (needs `buildx imagetools`); default `docker`.
#   COSIGN                   the cosign command; default `cosign`.
#
# Output: standard output holds exactly one line, `<registry/path>@sha256:<64 hex digits>`, and only
# after `cosign verify` succeeded. Every message goes to standard error. The script never prints a
# reference it did not verify. Exit 2 for a usage error, 1 for any failure.
#
# `cosign verify` checks that the signature was made by `release.yml` of the repository on a `v*` tag,
# through GitHub's OIDC issuer. It does not tell whether you trust the repository, nor whether the
# release was reviewed. Needs network access to the registry and to the Sigstore transparency log.
set -euo pipefail

usage() {
  echo "usage: resolve-image.sh [--ops] [--mirror <registry/path>] <version>" >&2
  exit 2
}

suffix=""
mirror=""
version=""
while [[ $# -gt 0 ]]; do
  case $1 in
    --ops)
      suffix="-ops"
      shift
      ;;
    --mirror)
      [[ $# -ge 2 && -n $2 ]] || usage
      mirror=$2
      shift 2
      ;;
    -h | --help)
      usage
      ;;
    -*)
      echo "resolve-image: unknown option $1" >&2
      usage
      ;;
    *)
      [[ -z $version ]] || usage
      version=$1
      shift
      ;;
  esac
done
[[ -n $version ]] || usage

# A release version: digits and dots, an optional pre-release part. A leading `v` is the Git tag, not the image tag.
if [[ ! $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$ ]]; then
  echo "resolve-image: '$version' is not a release version such as 0.1.9 (no leading v)" >&2
  exit 2
fi

repository=${RUNNEL_IMAGE_REPOSITORY:-juniorverli/runnel}
if [[ ! $repository =~ ^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$ ]]; then
  echo "resolve-image: RUNNEL_IMAGE_REPOSITORY must look like <owner>/<name>" >&2
  exit 2
fi
docker=${DOCKER:-docker}
cosign=${COSIGN:-cosign}

image="ghcr.io/${repository,,}"
tag="${version}${suffix}"

echo "resolve-image: resolving ${image}:${tag}" >&2
digest=$("$docker" buildx imagetools inspect "${image}:${tag}" --format '{{json .Manifest.Digest}}')
digest=${digest//\"/}
if [[ ! $digest =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "resolve-image: the registry returned '$digest', not a sha256 digest" >&2
  exit 1
fi
reference="${image}@${digest}"

echo "resolve-image: verifying the signature of ${reference}" >&2
"$cosign" verify "$reference" \
  --certificate-identity-regexp "^https://github.com/${repository}/.github/workflows/release.yml@refs/tags/v" \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com" >&2

if [[ -n $mirror ]]; then
  if [[ ! $mirror =~ ^[A-Za-z0-9._:/-]+$ || ${mirror##*/} == *:* ]]; then
    echo "resolve-image: --mirror takes a repository path without a tag or digest" >&2
    exit 2
  fi
  echo "resolve-image: copying ${reference} to ${mirror}:${tag}" >&2
  "$docker" buildx imagetools create --tag "${mirror}:${tag}" "$reference" >&2
  mirrored=$("$docker" buildx imagetools inspect "${mirror}:${tag}" --format '{{json .Manifest.Digest}}')
  mirrored=${mirrored//\"/}
  if [[ $mirrored != "$digest" ]]; then
    echo "resolve-image: the mirror holds $mirrored, not $digest; not printing a reference" >&2
    exit 1
  fi
  reference="${mirror}@${digest}"
fi

echo "$reference"
