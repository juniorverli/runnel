# Pulling every 20 seconds

Examples for a Pipeline that pulls a source every 20 seconds, using the [gtfs-realtime source](../../sources/gtfs-realtime/README.md). A GTFS Realtime feed is a snapshot the publisher replaces every few seconds, so Runnel pulls it at short intervals. None of these files was run: they are examples, not tested in CI.

The cadence is `interval_seconds: 20` next to `schedule: "* * * * *"` in the Pipeline document ([`pipelines/transit-feeds/pipeline.yaml`](pipelines/transit-feeds/pipeline.yaml)). The value must divide the period of the schedule (20 divides 60) and starts at most 60 runs per period. See [cadences under one minute](../../docs/operations/cloud-run-scheduling.md#cadences-under-one-minute-with-interval_seconds).

## Which form

| Form | Files | Process | Use when |
|---|---|---|---|
| One serve process, its own timer | `serve.yaml`, `runnel-serve.service` or `kubernetes-deployment.yaml` | One long-lived `runnel serve --serve-project`; the runs happen inside it | The default. A machine of any size: nothing starts or stops between two pulls, and no external timer is involved. |
| systemd timer, one `runnel run` per pull | `runnel-pull.service`, `runnel-pull.timer` | A new `runnel run` process every 20 seconds | The host already runs systemd and a serve process is not wanted. Each pull pays a process start, the source's TLS handshake and the control-store reads of a run. |
| Loop container, one `runnel run` per pull | `pull-loop.sh` | A shell loop that starts `runnel run` every 20 seconds | A Deployment is wanted and the serve project is not. A Kubernetes CronJob cannot fire more than once a minute. |

A local timer that triggers a long-lived serve process covers nothing the serve project does not already do. With `runnel serve --pipeline` (one Pipeline) each `POST /run` starts a `runnel run` child process, so a timer plus `curl` costs the same as the one-shot form, and the in-process interval loop of that mode answers only a Cloud Scheduler request. With `--serve-project` the process holds a timer for each listed Pipeline, so the timer is the serve process itself.

## Layout

The files assume the bundle layout `pipelines/` beside `manifests/`:

```text
/etc/runnel/
  serve.yaml
  runnel.env
  pipelines/transit-feeds/pipeline.yaml
  manifests/gtfs-realtime/manifest.yaml
  manifests/gtfs-realtime/gtfs-realtime.pb
```

`runnel source pull gtfs-realtime --dir /etc/runnel` writes `manifests/gtfs-realtime/manifest.yaml` and `gtfs-realtime.pb` together, each checked against the index; or copy both from `sources/gtfs-realtime/<version>/`. The `runnel` binary needs the `protobuf` Cargo feature to read the feeds (`cargo build -p runnel --features protobuf`); a build without it loads the Pipeline and fails the read with `RNL-EXECUTION-UNSUPPORTED`.

`runnel validate --serve-project serve.yaml` checks the serve project offline; `runnel validate --pipeline pipelines/transit-feeds/pipeline.yaml` checks the Pipeline.

## What a pull that finds nothing new costs

On an object-store destination, a run that finds nothing new is idle: it claims the lease and releases it, and writes no commit record, run record or history entry ([the idle run](../../docs/architecture/idle-run-note.md)). Every claim still advances the fencing epoch in the commit pointer, so a run that writes nothing cannot be written as no change at all: the lease is what keeps two runs of one Pipeline apart. `runnel run --json` reports `idle: true`.

What an idle pull still pays is the request, the download and the decoding of the snapshot, then the lease's control-store reads and two pointer writes. The gtfs-realtime manifest sets `conditional_get`, so the first request of a pull sends the validators of the last committed response and a publisher that answers `304 Not Modified` spares the download; one that does not costs the download, and the record filter of the manifest is what keeps the unchanged snapshot from writing records. The run reports `not_modified` for such a stream in `runnel run --json`. Whether a given publisher answers `304` is unverified. See [conditional requests](../../docs/architecture/conditional-get-note.md).

At 20 seconds a Pipeline starts 4,320 runs a day. Runs that commit data add history; see the [run index note](../../docs/architecture/run-index-note.md) before running a busy feed at this cadence. For a destination that is not an object store, the idle path described above is not the one that runs; read its page under `docs/reference/destinations/` first.
