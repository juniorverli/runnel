"""Writes the three scratch configuration sets of the proof (offline; no cloud call)."""
import os, sys

root = sys.argv[1]
# PROOF_TAG and PROOF_DATA name the connections and the data directory; PROOF_SETS picks the sets (see cloud.sh).
TAG = os.environ.get("PROOF_TAG", "conf")
DATA = os.environ.get("PROOF_DATA", "conformance")
ALL = [("runnel", "runnel", "direct"), ("airbyte", "airbyte", "direct"), ("airbyte-raw", "airbyte", "legacy_raw")]
WANTED = os.environ.get("PROOF_SETS", "runnel airbyte airbyte-raw").split()
SETS = [row for row in ALL if row[0] in WANTED]
for name, profile, layout in SETS:
    d = os.path.join(root, name)
    os.makedirs(d, exist_ok=True)
    open(os.path.join(d, "source.yaml"), "w").write(
        "api_version: runnel/v1\nconfig:\n  batch_size: 20\nid: pokeapi\nkind: source\nmanifest: ../manifest.yaml\n"
    )
    open(os.path.join(d, "destination.yaml"), "w").write(
        "api_version: runnel/v1\nbucket: example-bucket\nformat: parquet\n"
        f"id: gcs-runnel-e2e-{TAG}-{name}\nkind: destination\nprefix: e2e-{DATA}/{name}/\ntype: gcs\n"
    )
    open(os.path.join(d, "connection.yaml"), "w").write(
        "api_version: runnel/v1\n"
        f"id: runnel-e2e-{TAG}-{name}\n"
        "destination: destination.yaml\nkind: connection\noutput:\n"
        f"  column_profile: {profile}\n  record_layout: {layout}\n"
        "  schema:\n    properties:\n      id:\n        type: integer\n      name:\n        type: string\n"
        "      url:\n        format: uri\n        type: string\n    required:\n    - id\n    - name\n    - url\n"
        "    type: object\n  write_mode: append\nsource: source.yaml\nstreams:\n- name: pokemon\n  sync_mode: incremental\n"
    )
print("ok")
