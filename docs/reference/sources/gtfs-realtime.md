# gtfs-realtime source

A shipped native manifest for GTFS Realtime feeds: vehicle positions, trip updates and service
alerts. It is an `api` source, so a Pipeline names it by id like any manifest; the files are in
`sources/gtfs-realtime/`.

## At a glance

| Fact | gtfs-realtime |
|---|---|
| Status | Experimental. |
| Cargo feature | `protobuf` (not in the default build; `grpc` includes it). |
| Sync modes | `full_refresh`, `incremental` (the cursor is the time in the feed header). |
| Change capture | No. |
| What a stream is | One feed URL of the publisher: `vehicle_positions`, `trip_updates` or `alerts`. A record is one entity of the feed. |
| Required settings | `vehicle_positions_url`, `trip_updates_url`, `alerts_url`. `auth_mode: api_key` and a secret reference `api_key` when the publisher asks for a key. |
| Against a real server | Not run. The tests read synthetic snapshots through the shipped descriptor. |

## How the feed is read

The publisher serves each feed as one protobuf message, `transit_realtime.FeedMessage`, and replaces
it with a new snapshot every few seconds. It is a snapshot the publisher replaces, not a stream it
keeps open, so Runnel pulls it at short intervals. Each pull is one `GET`, read whole by the
[`protobuf` decoder](../runnel-manifest.md#the-protobuf-decoder) through the descriptor
`gtfs-realtime.pb`, and the `entity` list is the records.

The header time of the feed is not part of an entity. The decoder's `carry` option copies it into
every record as `snapshot_time`, and that field is the cursor of the stream. A record filter keeps
a record only when its `snapshot_time` is newer than the one the last run committed, so a pull that
finds the snapshot the publisher has not replaced yet produces no records. Delivery is
at-least-once: a run that fails after it wrote reads the same snapshot again.

## Streams

| Stream | Primary key | Note |
|---|---|---|
| `vehicle_positions` | `id`, `vehicle.timestamp` | One record per vehicle in the snapshot. |
| `trip_updates` | `id`, `trip_update.timestamp` | One record per trip with a prediction. |
| `alerts` | `id` | One record per active service alert. |

A key part the feed does not set for an entity is absent in its record. `is_deleted` is kept as the
feed sends it. Nested messages stay nested in the record; the destination stores them as JSON.

## Configuration

```yaml
source:
  manifest: gtfs-realtime
  config:
    vehicle_positions_url: https://feeds.example.com/vehicle-positions
    trip_updates_url: https://feeds.example.com/trip-updates
    alerts_url: https://feeds.example.com/alerts
    auth_mode: api_key
  secrets:
    api_key: projects/123/secrets/transit-api-key/versions/latest
```

The key is sent in the `x-api-key` header; a publisher that uses another header or a query
parameter needs a manifest of its own. The three URLs are the publisher's: the manifest names none.

## Pulling every 15 to 30 seconds

Set `schedule: "* * * * *"` and `interval_seconds: 20` in the Pipeline document (any divisor of
60 from 1 to 60 works), and host the Pipeline with one long-lived
`runnel serve --serve-project serve.yaml`. The process holds a timer for each listed Pipeline and
starts the run in itself, so nothing starts or stops between two pulls and no scheduler or local
timer is needed. [Cadences under one minute](../../operations/cloud-run-scheduling.md#cadences-under-one-minute-with-interval_seconds)
has the rules and [multi-pipeline serve](../../architecture/multi-pipeline-serve-2026-11-21.md)
the process. `deploy/short-interval/` has a worked example: the Pipeline, the serve project, a
systemd service, a systemd timer with one `runnel run` per pull, a Kubernetes Deployment that
needs no CronJob (a CronJob cannot fire more than once a minute) and a loop script. See its
[README](../../../deploy/short-interval/README.md) for which to use.

- **A pull that finds nothing new.** Each stream sets `conditional_get`, so the first request of a
  run sends the `ETag` and `Last-Modified` of the response the last run committed. A publisher that
  answers `304 Not Modified` ends the read before the body is downloaded, and `runnel run --json`
  lists the stream under `not_modified`; a publisher that answers `200` whatever it is sent costs
  the download. Whether a publisher sends validators and answers `304` is unverified: no run
  against a real feed was made. Either way the filter of the manifest keeps the unchanged snapshot
  from writing records. On an object-store destination the run is then idle: it claims the lease and
  releases it, and writes no commit record, run record or history entry
  ([the idle run](../../architecture/idle-run-note.md)); `runnel run --json` reports
  `idle: true`. It cannot write nothing at all, because the claim is what keeps two runs of one
  Pipeline apart. For another kind of destination, read its page first: the idle path is that of
  the object-store commit protocol.
- **Skipped starts.** A start that finds the previous run still going is skipped, never queued. A
  run of one small feed takes seconds, so a 20 second grid leaves slack; a feed that takes longer
  than the interval loses ticks.
- **Not measured.** No run of this source at 15 or 30 seconds has been measured. The 30 and 60
  second runs in the scheduling document read another source.
- **Not measured.** The saving of a `304` over a full download is not measured, and no publisher
  was asked: the tests answer `304` from a script. [Conditional
  requests](../../architecture/conditional-get-note.md) is the design.

## Building the descriptor

`sources/gtfs-realtime/build-descriptor.sh <version folder>` runs `protoc --include_imports` on
`gtfs-realtime.proto` and writes `gtfs-realtime.pb` into that folder (`sources/gtfs-realtime/0.1.0`
today; the manifest and the descriptor of a version live together and never change once published). Where `protoc` does not exist, `build-descriptor.py` in the same folder is
the fallback: it reads the `.proto` with its own parser, writes a descriptor equal in content, and
checks it (a round trip of a small feed and a second reading of the field numbers and types). The
`.proto` is the public definition of
`google/transit`, Apache-2.0, copied unchanged; its origin, digest and licence are in the
[source README](../../../sources/gtfs-realtime/README.md) and in the
[third-party notices](../../compatibility/THIRD_PARTY_NOTICES.md).
