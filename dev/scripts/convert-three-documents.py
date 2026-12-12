#!/usr/bin/env python3
"""Convert one retired three-document set into a Connection bundle.

Runnel no longer reads a Connection that links a Source and a Destination document by file name
to the block-form Connection. This script writes the equivalent
bundle once:

    <bundle>/manifests/<source id>/manifest.yaml       the Source's manifest, byte for byte
    <bundle>/connections/<connection id>/connection.yaml

The conversion:

- the Source's `config`, `secrets`, `network` and `budget_group` move to the `source` block,
  unchanged; its `id` names the manifest and its `type` is dropped;
- the Destination's `type` becomes `destination.manifest`; each `*_secret` field moves to
  `destination.secrets` and every other field to `destination.config`, under the same name; its
  `id` is dropped;
- a relative `path` of a `local` destination is rebased to the directory of the new Connection
  document, and written absolute when the rebased path would climb out of it.

Files the old Connection names by a relative path (a serve file, a taxonomy) are not moved: copy
them beside the new Connection document. The old documents are left as they were; delete them when
`runnel validate --connection <new file>` passes.

Usage: convert-three-documents.py CONNECTION BUNDLE [--official-manifests DIR]
"""

import argparse
import os
import pathlib
import shutil
import sys

import yaml

SOURCE_VALUES = ("config", "secrets", "network", "budget_group")
ENVELOPE = ("api_version", "kind", "id", "type")


def read(path):
    with open(path, encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def leading_comment(path):
    lines = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            if not line.startswith("#"):
                break
            lines.append(line)
    return "".join(lines)


def linked(document, field, base, what):
    name = document.get(field)
    if not isinstance(name, str):
        sys.exit(f"{what}: `{field}` is not a file name; the document is not in the old form")
    return base / name


def manifest_of(source, source_path, official):
    link = source.get("manifest", "manifest.yaml")
    if link.startswith("official:"):
        name = link.removeprefix("official:")
        candidates = [official / f"{name}.yaml", official / name / "manifest.yaml"]
        for candidate in candidates:
            if candidate.is_file():
                return candidate
        sys.exit(f"{source_path}: no manifest named {name} under {official}")
    return source_path.parent / link


def destination_block(destination, destination_path, connection_directory):
    kind = destination.get("type")
    if not isinstance(kind, str):
        sys.exit(f"{destination_path}: a Destination document names its type")
    config, secrets = {}, {}
    for key, value in destination.items():
        if key in ENVELOPE:
            continue
        if kind == "local" and key == "path" and not os.path.isabs(value):
            absolute = os.path.normpath(destination_path.parent.resolve() / value)
            relative = os.path.relpath(absolute, connection_directory.resolve())
            value = absolute if relative.startswith("..") else relative
        (secrets if key.endswith("_secret") else config)[key] = value
    block = {"manifest": kind}
    if config:
        block["config"] = config
    if secrets:
        block["secrets"] = secrets
    return block


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("connection", type=pathlib.Path)
    parser.add_argument("bundle", type=pathlib.Path)
    parser.add_argument(
        "--official-manifests",
        type=pathlib.Path,
        default=pathlib.Path("/usr/share/runnel/manifests"),
        help="where `manifest: official:<name>` is read from",
    )
    arguments = parser.parse_args()

    old = read(arguments.connection)
    if not isinstance(old, dict) or old.get("kind") != "connection":
        sys.exit(f"{arguments.connection}: not a Connection document")
    base = arguments.connection.parent
    source_path = linked(old, "source", base, arguments.connection)
    destination_path = linked(old, "destination", base, arguments.connection)
    source, destination = read(source_path), read(destination_path)

    manifests = arguments.bundle / "manifests" / source["id"]
    directory = arguments.bundle / "connections" / old["id"]
    manifests.mkdir(parents=True, exist_ok=True)
    directory.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(
        manifest_of(source, source_path, arguments.official_manifests),
        manifests / "manifest.yaml",
    )

    block = {"manifest": source["id"]}
    block.update({key: source[key] for key in SOURCE_VALUES if key in source})
    new = {}
    for key, value in old.items():
        if key == "source":
            new["source"] = block
        elif key == "destination":
            new["destination"] = destination_block(destination, destination_path, directory)
        else:
            new[key] = value

    target = directory / "connection.yaml"
    with open(target, "w", encoding="utf-8") as handle:
        handle.write(leading_comment(arguments.connection))
        yaml.safe_dump(new, handle, sort_keys=False, default_flow_style=False, width=100)
    print(target)


if __name__ == "__main__":
    main()
