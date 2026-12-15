#!/bin/sh
# Builds gtfs-realtime.pb, the serialized FileDescriptorSet that manifest.yaml names, from the
# public gtfs-realtime.proto beside it. It needs protoc (protobuf-compiler 3.x or later) and
# nothing else, and it writes only gtfs-realtime.pb. Run it again, and commit the file, when
# gtfs-realtime.proto changes.
#
# This is the canonical path wherever protoc exists. build-descriptor.py beside it is the
# fallback for a machine without protoc (it needs python3 and the protobuf package); both must
# give descriptors that are equal in content.
set -eu
cd "$(dirname "$0")"
protoc --include_imports --descriptor_set_out=gtfs-realtime.pb gtfs-realtime.proto
