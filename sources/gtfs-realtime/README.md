# gtfs-realtime source

A native manifest for GTFS Realtime feeds: vehicle positions, trip updates and service alerts. The
body of each feed is one protobuf message, `transit_realtime.FeedMessage`, which the publisher
replaces with a new snapshot every few seconds. Runnel reads it by pulling at short intervals; the
feed is a snapshot the publisher replaces, not a stream the publisher keeps open.

Evidence: the manifest loads and lowers, and a recorded-feed test reads a synthetic snapshot
through the checked-in descriptor. It has not been run against a live publisher.

Reference: [gtfs-realtime](../../docs/reference/sources/gtfs-realtime.md).

## Versions

| Version | Needs Runnel | Date | What changed |
|---|---|---|---|
| `0.1.0` | 0.1.7 | 2026-12-18 | First published version: the manifest as it was, with its descriptor. |

A version is a folder, `<x.y.z>/`, that holds every file the manifest needs; it never changes once
published. [`runnel source pull gtfs-realtime`](../../docs/reference/cli.md#runnel-source-pull) downloads
both files of a version into `manifests/gtfs-realtime/` of the bundle, checks each against its own
SHA-256 in [`index.json`](../index.json) and writes none unless both verify.

## Files

| File | What it is |
|---|---|
| `<x.y.z>/manifest.yaml` | The native manifest of that version: three streams, `records_path: [entity]`, an optional API key as a secret reference. |
| `<x.y.z>/gtfs-realtime.pb` | The serialized `FileDescriptorSet` of the `.proto`, which the decoder reads. It is a build product, checked in beside the manifest because the decoder reads it from the manifest folder at load. |
| `gtfs-realtime.proto` | The public message definition, copied unchanged (origin and licence below). Not part of a version. |
| `build-descriptor.sh` | Runs `protoc --include_imports` on the `.proto` and writes the descriptor into the version folder given as its one argument. The only tool it needs is `protoc`. The canonical way to build the descriptor. |
| `build-descriptor.py` | The fallback where `protoc` does not exist: a small parser of the proto2 subset the `.proto` uses, which builds the same descriptor with python3 and the `protobuf` package, then checks it. Run it as `python3 -I sources/gtfs-realtime/build-descriptor.py sources/gtfs-realtime/0.1.0`. |

Build a descriptor with `sh sources/gtfs-realtime/build-descriptor.sh sources/gtfs-realtime/<x.y.z>`
when the `.proto` changes, into the folder of a new version, and list both files of it in
`sources/index.json` (see [versions of the official manifests](../../docs/reference/sources/README.md#versions-of-the-official-manifests)).
Never rebuild into a published folder. The checked-in `0.1.0` descriptor was written by
`build-descriptor.py`; the two scripts must give descriptors that are equal in content, and a test that
compares them where `protoc` exists is unverified until it is written and run.

## Origin and licence

`gtfs-realtime.proto` is the unmodified file
`gtfs-realtime/proto/gtfs-realtime.proto` of the public `google/transit` repository
(`https://github.com/google/transit`), fetched from
`https://raw.githubusercontent.com/google/transit/master/gtfs-realtime/proto/gtfs-realtime.proto`.
Its SHA-256 digest is `8feff2c5499e0ff08777e203e49ef702e07be0a8376b8bb2126add311a709299`.
The file is licensed under Apache-2.0, and its header reads "Copyright 2015 The GTFS Specifications
Authors". The notice is repeated in
[THIRD_PARTY_NOTICES](../../docs/compatibility/THIRD_PARTY_NOTICES.md). The descriptor is a
compiled form of the same file and carries the same licence.

## Configuration

| Setting | Meaning |
|---|---|
| `vehicle_positions_url`, `trip_updates_url`, `alerts_url` | The publisher's three feed URLs. Required. |
| `auth_mode` | `none` (default) or `api_key`. |
| `api_key` | A secret reference. Sent in the `x-api-key` header when `auth_mode` is `api_key`. |

## What a run writes

Each stream reads the whole snapshot and keeps the `entity` list as its records. The header
timestamp is not part of an entity, so the decoder's `carry` option copies it into every record as
`snapshot_time`. That field is the cursor: a record is kept only when its snapshot is newer than the
one the last run committed, so a snapshot the publisher has not replaced yet writes nothing.
Delivery is at-least-once.

The primary key is the entity `id`, plus the entity's own `timestamp` for vehicle positions and trip
updates, where the feed has one.

## Pulling every 15 to 30 seconds

The feed is a snapshot the publisher replaces, so Runnel pulls it at short intervals. Set
`schedule: "* * * * *"` and `interval_seconds: 20` (or `15`, `30`, any divisor of 60) in the
Pipeline document, and host it with one long-lived `runnel serve --serve-project`, which starts
the run on its own timer. A pull that finds the snapshot it already committed writes no record, and
on an object-store destination the run is idle: it claims and releases its lease and writes nothing
else. [`deploy/short-interval/`](../../deploy/short-interval/README.md) has the Pipeline, the
serve project, a systemd service and timer, a Kubernetes Deployment and a loop script for a 20
second cadence, none of them run.

Each stream sets `conditional_get: true`: the first request of a run sends the `ETag` and the
`Last-Modified` of the response the last run committed, as `If-None-Match` and `If-Modified-Since`.
A publisher that answers `304 Not Modified` ends the read before any body is downloaded or decoded,
and `runnel run --json` lists the stream under `not_modified`. A publisher that sends no validator,
or answers `200` whatever it is sent, costs the download and nothing else, and the filter above
still keeps the snapshot from writing records. Whether a given publisher sends validators and
answers `304` is not known from here: it is unverified until a run against it shows it (see
[conditional requests](../../docs/architecture/conditional-get-note.md)).

## Reading it

The decoder needs the `protobuf` Cargo feature, which is not in the default build:
`cargo build -p runnel --features protobuf` (the `grpc` feature includes it). A build without it
loads and validates the manifest and refuses to read a feed with `RNL-EXECUTION-UNSUPPORTED`.
