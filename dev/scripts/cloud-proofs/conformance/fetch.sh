#!/usr/bin/env bash
# Downloads the commit pointer and every view object of each profile into $PROOF_WORK/dl/<set>/ (read only on the bucket).
set -euo pipefail
# Set RUNNEL_PROOF_PROJECT and RUNNEL_PROOF_BUCKET to a disposable development project and bucket.
# The defaults are placeholders that name nothing real.
readonly PROJECT="${RUNNEL_PROOF_PROJECT:-example-project}"
readonly BUCKET="${RUNNEL_PROOF_BUCKET:-example-bucket}"
readonly WORK="${PROOF_WORK:?}"
readonly POINTER_PY="${POINTER_PY:?}"
export GOOGLE_CLOUD_PROJECT="${PROJECT}"

read -r -a SETS <<<"${PROOF_SETS:-runnel airbyte airbyte-raw}"
for set in "${SETS[@]}"; do
    id="runnel-e2e-${PROOF_TAG:-conf}-${set}"
    dir="${WORK}/dl/${set}"
    rm -rf "${dir}"
    mkdir -p "${dir}/segments" "${dir}/view"
    gcloud storage cp --project "${PROJECT}" "gs://${BUCKET}/connections/${id}/commit-pointer.json" "${dir}/pointer.json" >/dev/null
    python3 -I "${POINTER_PY}" shape "${dir}/pointer.json" >"${dir}/shape.json"
    python3 -I "${POINTER_PY}" segment-paths "${dir}/pointer.json" pokemon >"${dir}/segments.paths"
    while IFS= read -r path; do
        [[ -n "${path}" ]] || continue
        gcloud storage cp --project "${PROJECT}" "gs://${BUCKET}/${path}" "${dir}/segments/$(basename -- "${path}")" >/dev/null
    done <"${dir}/segments.paths"
    python3 -I "${POINTER_PY}" objects "${dir}/pointer.json" pokemon "${dir}/segments" >"${dir}/objects.tsv"
    : >"${dir}/files.txt"
    index=0
    while IFS=$'\t' read -r path generation sha256 bytes records; do
        file="${dir}/view/$(printf '%06d' "${index}")-$(basename -- "${path}")"
        gcloud storage cp --project "${PROJECT}" "gs://${BUCKET}/${path}" "${file}" >/dev/null
        [[ "$(shasum -a 256 "${file}" | cut -d' ' -f1)" == "${sha256}" ]] || { echo "digest mismatch ${path}" >&2; exit 7; }
        [[ "$(wc -c <"${file}" | tr -d ' ')" == "${bytes}" ]] || { echo "size mismatch ${path}" >&2; exit 7; }
        echo "${file}" >>"${dir}/files.txt"
        echo "${set} ${path} bytes=${bytes} records=${records} sha256=${sha256}"
        index=$((index + 1))
    done <"${dir}/objects.tsv"
done
