#!/usr/bin/env python3
"""Convert one retired three-document set into a Pipeline bundle.

Runnel no longer reads a Pipeline that links a Source and a Destination document by file name
to the block-form Pipeline. This script writes the equivalent
bundle once:

    <bundle>/manifests/<source id>/manifest.yaml       the Source's manifest, byte for byte
    <bundle>/pipelines/<pipeline id>/pipeline.yaml

The conversion:

- the Source's `config`, `secrets`, `network` and `budget_group` move to the `source` block,
  unchanged; its `id` names the manifest and its `type` is dropped;
- the Destination's `type` becomes `destination.manifest`; each `*_secret` field moves to
  `destination.secrets` and every other field to `destination.config`, under the same name; its
  `id` is dropped;
- a relative `path` of a `local` destination is rebased to the directory of the new Pipeline
  document, and written absolute when the rebased path would climb out of it.

Files the old Pipeline names by a relative path (a serve file, a taxonomy) are not moved: copy
them beside the new Pipeline document. The old documents are left as they were; delete them when
`runnel validate --pipeline <new file>` passes.

Usage: convert-three-documents.py PIPELINE BUNDLE [--official-manifests DIR]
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


def destination_block(destination, destination_path, pipeline_directory):
    kind = destination.get("type")
    if not isinstance(kind, str):
        sys.exit(f"{destination_path}: a Destination document names its type")
    config, secrets = {}, {}
    for key, value in destination.items():
        if key in ENVELOPE:
            continue
        if kind == "local" and key == "path" and not os.path.isabs(value):
            absolute = os.path.normpath(destination_path.parent.resolve() / value)
            relative = os.path.relpath(absolute, pipeline_directory.resolve())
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
    parser.add_argument("pipeline", type=pathlib.Path)
    parser.add_argument("bundle", type=pathlib.Path)
    parser.add_argument(
        "--official-manifests",
        type=pathlib.Path,
        default=pathlib.Path("/usr/share/runnel/manifests"),
        help="where `manifest: official:<name>` is read from",
    )
    arguments = parser.parse_args()

    old = read(arguments.pipeline)
    if not isinstance(old, dict) or old.get("kind") != "pipeline":
        sys.exit(f"{arguments.pipeline}: not a Pipeline document")
    base = arguments.pipeline.parent
    source_path = linked(old, "source", base, arguments.pipeline)
    destination_path = linked(old, "destination", base, arguments.pipeline)
    source, destination = read(source_path), read(destination_path)

    manifests = arguments.bundle / "manifests" / source["id"]
    directory = arguments.bundle / "pipelines" / old["id"]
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

    target = directory / "pipeline.yaml"
    with open(target, "w", encoding="utf-8") as handle:
        handle.write(leading_comment(arguments.pipeline))
        yaml.safe_dump(new, handle, sort_keys=False, default_flow_style=False, width=100)
    print(target)


if __name__ == "__main__":
    main()
