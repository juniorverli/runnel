"""Writes the runnel-view (derived) project documents of the proof (offline)."""
import os, sys

root = sys.argv[1]
BUCKET = "example-bucket"
TAG = os.environ.get("PROOF_TAG", "conf")
DATA = os.environ.get("PROOF_DATA", "conformance")
# Each raw set: (name, column profile of the origin, record layout of the origin).
ALL = [("runnel", "runnel", "direct"), ("airbyte", "airbyte", "direct"), ("airbyte-raw", "airbyte", "legacy_raw")]
WANTED = os.environ.get("PROOF_SETS", "runnel airbyte airbyte-raw").split()
for origin, profile, layout in [row for row in ALL if row[0] in WANTED]:
    name = "derived-" + origin
    d = os.path.join(root, name)
    os.makedirs(d, exist_ok=True)
    open(os.path.join(d, "runnel.yaml"), "w").write(
        "api_version: runnel/v1\nsource:\n  id: pokemon-view\n  type: view\n  manifest: source.yaml\n"
        "connection: connection.yaml\ndestination:\n  type: gcs\n  config: destination.yaml\n"
    )
    open(os.path.join(d, "source.yaml"), "w").write(
        "api_version: runnel/v1\nkind: runnel-view\norigin:\n"
        f"  connection_id: runnel-e2e-{TAG}-{origin}\n  bucket: {BUCKET}\n  format: parquet\n"
        f"  column_profile: {profile}\n  record_layout: {layout}\n"
        "streams:\n  - name: pokemon\n"
    )
    open(os.path.join(d, "connection.yaml"), "w").write(
        f"id: runnel-e2e-{TAG}-{name}\nstreams:\n  - name: pokemon\n    sync_mode: incremental\n"
    )
    open(os.path.join(d, "destination.yaml"), "w").write(
        f"type: gcs\nbucket: {BUCKET}\nprefix: e2e-{DATA}/{name}/\nformat: parquet\nwrite_mode: append_deduped\n"
        f"column_profile: {profile}\nrecord_layout: direct\nschema:\n  type: object\n  properties:\n"
        "    name: {type: string}\n    url: {type: string, format: uri}\n  required: [name, url]\n"
    )
print("ok")
