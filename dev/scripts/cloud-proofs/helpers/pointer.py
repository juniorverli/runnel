#!/usr/bin/env python3
"""Reads a Runnel commit pointer (<output prefix>/_runnel/control/pipelines/<id>/commit-pointer.json) for the proof scripts.

Run with `python3 -I`, which ignores the user's site packages and the current directory.

  pointer.py shape PATH                    JSON summary: schema version, top-level keys, streams, history counts
  pointer.py segment-paths PATH STREAM     the bucket paths of the stream's view segments, oldest first
  pointer.py objects PATH STREAM SEGDIR    TSV of the whole view, oldest first: path, generation, sha256,
                                           bytes, records. Segments are read from SEGDIR, where the caller
                                           downloaded them under their base names, and each one is checked
                                           against its pointer reference (size, digest, object count).
  pointer.py history PATH                  TSV of the committed runs kept inline: run_id, stream, mode, objects, records

Exit status 2 means a usage or pointer error; 4 means a segment does not match its reference.
"""

import hashlib
import json
import os
import sys


def load(path):
    with open(path, "rb") as handle:
        return json.loads(handle.read())


def stream_key(streams, name):
    # A pointer keys each stream by its JSON tuple of namespace and name, for example [null,"pokemon"].
    if name in streams:
        return name
    for key in streams:
        try:
            if json.loads(key) == [None, name]:
                return key
        except ValueError:
            continue
    sys.stderr.write(f"pointer has no stream {name!r}\n")
    sys.exit(2)


def stream_view(pointer, name):
    streams = pointer.get("streams", {})
    return streams[stream_key(streams, name)]


def shape(pointer):
    streams = {}
    for name, view in sorted(pointer.get("streams", {}).items()):
        objects = view.get("objects", [])
        streams[name] = {
            "inline_objects": len(objects),
            "inline_records": sum(int(obj["records"]) for obj in objects),
            "segments": len(view.get("segments", [])),
            "segment_objects": sum(int(seg["objects"]) for seg in view.get("segments", [])),
            "identity_keys": sorted(view.get("identity", {}).keys()),
            "object_keys": sorted(objects[0].keys()) if objects else [],
        }
    return {
        "schema_version": pointer.get("schema_version"),
        "top_level_keys": sorted(pointer.keys()),
        "streams": streams,
        "history_entries_inline": len(pointer.get("history", [])),
        "terminal_outcomes": len(pointer.get("terminal_outcomes", [])),
        "state_reset_audits": len(pointer.get("state_reset_audits", [])),
        "active_run": pointer.get("active_run") is not None,
        "archive_head": pointer.get("archive_head") is not None,
    }


def segment_paths(pointer, name):
    for seg in stream_view(pointer, name).get("segments", []):
        print(seg["path"])


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def fail_segment(message):
    sys.stderr.write(f"view segment does not match its pointer reference: {message}\n")
    sys.exit(4)


def objects(pointer, name, segdir):
    view = stream_view(pointer, name)
    rows = []
    for seg in view.get("segments", []):
        local = os.path.join(segdir, os.path.basename(seg["path"]))
        if os.path.getsize(local) != int(seg["bytes"]):
            fail_segment(f"size of {seg['path']}")
        if sha256_of(local) != seg["sha256"]:
            fail_segment(f"digest of {seg['path']}")
        body = load(local)
        if len(body.get("objects", [])) != int(seg["objects"]):
            fail_segment(f"object count of {seg['path']}")
        rows.extend(body["objects"])
    rows.extend(view.get("objects", []))
    for obj in rows:
        print("\t".join(str(obj[key]) for key in ("path", "generation", "sha256", "bytes", "records")))


def history(pointer):
    for run in pointer.get("history", []):
        objs = run.get("objects", [])
        print(
            "\t".join(
                [
                    run["run_id"],
                    run["stream"],
                    str(run.get("mode")),
                    str(len(objs)),
                    str(sum(int(obj["records"]) for obj in objs)),
                ]
            )
        )


def main(argv):
    if len(argv) < 3:
        sys.stderr.write(__doc__)
        return 2
    command, path = argv[1], argv[2]
    pointer = load(path)
    if command == "shape" and len(argv) == 3:
        print(json.dumps(shape(pointer), indent=2, sort_keys=True))
    elif command == "segment-paths" and len(argv) == 4:
        segment_paths(pointer, argv[3])
    elif command == "objects" and len(argv) == 5:
        objects(pointer, argv[3], argv[4])
    elif command == "history" and len(argv) == 3:
        history(pointer)
    else:
        sys.stderr.write(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
