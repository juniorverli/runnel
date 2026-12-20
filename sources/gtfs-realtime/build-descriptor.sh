#!/bin/sh
# Builds gtfs-realtime.pb, the serialized FileDescriptorSet that manifest.yaml names, from the
# public gtfs-realtime.proto beside it, into the version folder given as the one argument
# (`sh sources/gtfs-realtime/build-descriptor.sh sources/gtfs-realtime/0.1.0`). It needs protoc
# (protobuf-compiler 3.x or later) and nothing else, and it writes only gtfs-realtime.pb there.
# A published version never changes: when gtfs-realtime.proto changes, build the descriptor into
# the folder of a new version and list it in sources/index.json.
#
# This is the canonical path wherever protoc exists. build-descriptor.py beside it is the
# fallback for a machine without protoc (it needs python3 and the protobuf package); both must
# give descriptors that are equal in content.
set -eu
if [ "$#" -ne 1 ]; then
    echo "usage: build-descriptor.sh <version folder, e.g. sources/gtfs-realtime/0.1.0>" >&2
    exit 64
fi
out="$(cd "$1" && pwd)"
cd "$(dirname "$0")"
protoc --include_imports --descriptor_set_out="$out/gtfs-realtime.pb" gtfs-realtime.proto
