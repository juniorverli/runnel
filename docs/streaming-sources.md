# Streaming HTTP Sources (Experimental)

> **Experimental.** Streaming HTTP sources are experimental. Wire forms, defaults, and session limits may change before stabilisation.

Runnel pulls from source APIs. Most streams are read by request, response, and pagination. Where an HTTP API exposes a stream that the server keeps open, a manifest stream can declare a `streaming` block so Runnel holds the connection open and commits records in micro-batches. A batch is committed at the latest one commit window after its first record (default 5 seconds, configurable from 1 to 300 seconds), plus the time the destination takes to commit it.

## Supported wire forms

A `streaming` block chooses one wire form with `streaming.form`:

1. **`event_stream` — Server-Sent Events (`text/event-stream`).**
   Follows the WHATWG HTML Living Standard parsing and processing rules: strips an optional UTF-8 byte order mark, handles `CRLF`, `LF`, and `CR` line endings, ignores comment lines starting with `:`, joins multi-line `data:` fields with `\n`, honours numeric `retry:` delays (bounded by `reconnect.max_delay_seconds`), persists the last `id:` across events and reconnects (ignoring values containing NUL), discards any partial event cut off before its blank line, ends the stream on HTTP `204 No Content`, and refuses any non-`text/event-stream` response. Sends `Accept: text/event-stream` and `Cache-Control: no-cache` unless the manifest already sets those headers. The request timeout (300 seconds) that ends a connection which has delivered bytes, keep-alive comments included, is a clean reconnect too.
2. **`ndjson` — Long-lived newline-delimited JSON.**
   Reads a long-lived HTTP `2xx` response (including `Transfer-Encoding: chunked`) with one JSON object per line (`LF` or `CRLF`). Blank lines are treated as keep-alives and ignored. A line cut off before its line feed is discarded on disconnect and re-read on reconnect. Also covers HTTP long-polling endpoints when `on_close: reconnect` (the default) is used: each completed response commits its batch and opens the next request with the committed position. A response the server ends, empty or not, is the protocol working and never a failure: it does not count toward `reconnect.max_attempts`, and the next request opens at most `reconnect.initial_delay_ms` after the previous one opened, so an endpoint that answers at once is asked once per delay and not in a tight loop.
3. **`websocket` — WebSocket messages (RFC 6455).**
   Opens the stream's `https://` endpoint (or `http://` for a host opted into `network.insecure_http_hosts`) with an HTTP/1.1 `101 Switching Protocols` Upgrade handshake and verifies `Sec-WebSocket-Accept`. Reassembles text (`0x1`) and binary (`0x2`) messages including fragmented continuation frames (`0x0`), answers server `Ping` frames (`0x9`) with masked `Pong` frames (`0xA`), handles `Close` handshakes (`0x8`), and refuses masked server frames or invalid reserved bits.
4. **`webhook` — Requests the sender posts to a listener of Runnel's.**
   Runnel opens no connection: `runnel run` starts a listener for the declared path, authenticates each request (an HMAC signature over the raw body, or a bearer token), and answers success only after the micro-batch holding the request's records is committed. A full queue or a failed commit gets the retryable status, so the sender sends the request again. Delivery is at-least-once. The manifest keys, the answers, the listener's limits and the serve integration are in [Webhook streams](reference/streaming-webhooks.md); `docs/examples/streaming-webhook/manifest.yaml` is a complete manifest.
5. **`grpc` — gRPC server streaming (experimental, behind the `grpc` Cargo feature).**
   Calls one server-streaming method and treats each response message as an event. The endpoint is the stream's `url` (scheme, host and port), the metadata comes from its `headers` and `auth`, and the request message is a JSON template in `streaming.grpc.request.message` with the resumption position written into the field named by `position_field`. Message types come from a compiled descriptor set next to the manifest (`descriptor_file`) or from server reflection (`reflection: true`) and are converted to JSON dynamically. The call is read into a bounded queue of 16 messages or about 4 MiB, so a slow reader closes the HTTP/2 window and slows the server. `UNAVAILABLE` and `DEADLINE_EXCEEDED` reconnect from the committed position; `UNAUTHENTICATED` and `PERMISSION_DENIED` fail the run as configuration errors. Delivery is at-least-once. See [gRPC streaming source](reference/streaming-grpc.md) and [`docs/examples/streaming-grpc/manifest.yaml`](examples/streaming-grpc/manifest.yaml).

## Manifest declaration

Add a `streaming` block to a stream in a `kind: manifest` document instead of `pagination`, `partitions`, `incremental`, `job`, `files`, `decoder`, or `records_path`. See [`docs/examples/streaming-source/manifest.yaml`](examples/streaming-source/manifest.yaml) for a complete runnable example.

```yaml
api_version: runnel/v1
kind: manifest
id: event-feed
version: 0.1.0
base_url: https://events.example.com/v1/
auth:
  type: none
streams:
  - name: readings
    path: readings/stream
    method: GET
    streaming:
      form: event_stream
      records_path: [readings]
      position:
        event_id: true
        send_as: header
        name: Last-Event-ID
      batch:
        max_records: 500
        window_seconds: 5
        max_bytes: 4194304
      max_event_bytes: 262144
      idle_timeout_seconds: 60
      max_duration_seconds: 3600
      reconnect:
        initial_delay_ms: 1000
        max_delay_seconds: 60
        max_attempts: 5
    schema:
      type: object
      properties:
        sensor: {type: string}
        value: {type: number}
        at: {type: string}
      required: [sensor, value]
```

### Fields, defaults, and hard ranges

Every numeric limit is validated strictly at manifest load time; values outside the allowed range are refused and never clamped.

| Field | Required | Default | Range / Values | Meaning |
|---|---|---|---|---|
| `form` | yes | — | `event_stream`, `ndjson`, `websocket`, `webhook`, `grpc` | Wire form of the stream. A `webhook` stream takes a `webhook` block in place of `position` and the connection fields (`event_types`, `on_close`, `idle_timeout_seconds`, `reconnect`); see [Webhook streams](reference/streaming-webhooks.md). |
| `records_path` | no | `[]` | Array of 0..16 keys (1..256 bytes) | Path inside each event's JSON to the records. An array yields one record per object; an object yields one record; `[]` uses the event object itself. |
| `position.event_id` | one of `event_id` or `field` | — | `true` (`event_stream` only) | Use the SSE `id` field as the resumption position. |
| `position.field` | one of `event_id` or `field` | — | Array of 1..16 keys (1..256 bytes) | Path to a string or numeric field inside each event's JSON (required for `ndjson` and `websocket`; optional alternative to `event_id` for `event_stream`). |
| `position.send_as` | yes | — | `header`, `request_parameter` | Where Runnel sends the committed position on reconnect. |
| `position.name` | yes | — | 1..256 bytes | Header name (such as `Last-Event-ID`) or query parameter name carrying the position. |
| `position.start` | no | none | 1..4096 bytes | Optional initial position (literal or `config` template) sent on the first connection when no state is committed yet. |
| `event_types` | no | all types | Array of 0..32 names (1..128 bytes), `event_stream` only | Event types to emit. Other event types emit no records, while their event ids still advance the position. |
| `on_close` | no | `reconnect` | `reconnect`, `finish` | Meaning of a clean server close: reconnect from the committed position, or end the stream session cleanly. |
| `batch.max_records` | no | `1000` | `1..=100000` | Commit a micro-batch after this many records. A batch holds whole events and an event is never split, so a batch can pass this number by the records of its last event. The run's own cap is stricter, see [Record caps](#record-caps-and-whole-events). |
| `batch.window_seconds` | no | `5` | `1..=300` | Commit a micro-batch this many seconds after its first record arrives. Quiet streams make no empty batches. |
| `batch.max_bytes` | no | `4194304` (4 MiB) | `1024..=67108864` (64 MiB), `>= max_event_bytes` | Commit a micro-batch after this many event bytes. |
| `max_duration_seconds` | no | `3600` (1 hour) | `1..=86400` (24 hours) | End the streaming session cleanly after this duration, committing any open batch. |
| `idle_timeout_seconds` | no | `60` | `5..=3600` | Drop and reconnect if no byte (including keep-alives or WebSocket pings) arrives for this duration. Only time Runnel spends waiting for the connection counts: time spent committing a batch does not, and bytes already received are read before a connection is called idle. An idle drop is a failure and counts toward `reconnect.max_attempts`. |
| `max_event_bytes` | no | `1048576` (1 MiB) | `1024..=16777216` (16 MiB) | Maximum size of one event or message. Larger events fail the run with `RNL-EXECUTION-STREAM-EVENT-TOO-LARGE` and are never truncated. |
| `reconnect.initial_delay_ms` | no | `1000` | `10..=60000` | First reconnect wait (replaced on the first failure by an SSE `retry:` hint when present, bounded by `max_delay_seconds`). |
| `reconnect.max_delay_seconds` | no | `60` | `1..=3600` | Upper bound for exponential backoff (doubling with up to 20% jitter). It does not bound a `Retry-After`: when the open of an HTTP form (`event_stream`, `ndjson`) is refused with `429` or `503` and the answer carries `Retry-After` (seconds or an HTTP date), the reconnect waits exactly that long, at most one hour and within the session's own duration, once the run's retry budget for the request has run out. A WebSocket handshake does not read it. |
| `reconnect.max_attempts` | no | `5` | `1..=100` | Consecutive connection failures before failing the run with `RNL-EXECUTION-STREAM-RECONNECTS-EXHAUSTED`. A failure is a connection that could not be opened, was reset, went idle, or timed out before any byte arrived. A connection the server ended, or whose 300-second request timeout ended it after bytes arrived, is not a failure and starts the count again, as does any event delivered. The count is checked when the next connection is due, so the whole events read before a drop are published first, even with `1`. |

## Micro-batch commit model and delivery semantics

Runnel's commit path remains batch-oriented. A streaming session cuts incoming events into micro-batches and commits each micro-batch as one normal Runnel run:

1. A batch ends at the first of `batch.max_records`, `batch.max_bytes`, `batch.window_seconds` (measured from the batch's first record), a connection drop, end of stream, `max_duration_seconds`, or cancellation.
2. The records of the batch pass through the standard stream processing (schema checks, transformations, destination mapping, and destination publication).
3. The stream's resumption position is stored as a `SyncTokenCursor` state and advances **only after the destination confirms durable publication** of the batch.
4. If destination publication fails, the open batch is abandoned, the committed state stays at the previous position, and the connection is dropped so the next attempt reconnects from the last committed position.
5. On a dropped connection or idle timeout, any whole events already collected are published first (also with `reconnect.max_attempts: 1`); the next batch reconnects with exponential backoff from the committed position. Partial cut-off events are discarded and re-delivered by the server on reconnect. A server that ends a response cleanly is reconnected without a backoff, as the `ndjson` long-polling paragraph above says.
6. **Delivery is at-least-once across reconnects and retries.** Any event read after the last committed position is sent again on reconnect, and a destination that persists a batch without confirming it causes that batch to arrive again. Deduplicate downstream or use `write_mode: append_deduped` with a primary key where duplicates must be absorbed. Whether events emitted while Runnel is disconnected can be replayed depends on the server's retention behind the resumption position.

### Session lifecycle, signals, and `runnel serve`

* **`runnel run`** chains micro-batch runs over one open streaming session until `max_duration_seconds` elapses (committing the open batch cleanly), the server ends the stream (HTTP `204` on `event_stream`, or a clean close when `on_close: finish`), or a termination signal arrives.
* **Signals (`SIGTERM` / `SIGINT`)** cancel the active run cleanly and discard the uncommitted open batch without advancing the cursor; earlier committed batches stay durable, and the next run resumes from the last committed position.
* **`runnel read`, `dry-run`, and `check`** open the connection, take one bounded batch (capped at 5 seconds), and close it without committing state. A `webhook` stream opens no listener there and reads an empty stream.
* **`runnel serve`** requires no special streaming daemon mode: each scheduled interval starts `runnel run` again from the committed position after the previous session reaches `max_duration_seconds` or ends. A `webhook` connection is the exception: `runnel serve --webhook-port <port>` keeps one `runnel run` up so that the listener is always there, and starts it again when it ends (see [Webhook streams](reference/streaming-webhooks.md#under-runnel-serve)).

### Record caps and whole events

A batch holds whole events and an event is never split. Two caps apply, and they differ on purpose:

* `batch.max_records` is a soft cap. A batch ends once it holds that many records, so it can hold up to the records of one event more.
* The run's `limits.max_records` is a hard cap: a batch never holds more than the records the run may still read. An event that would pass it is held back, and it is the first event of the next batch (the next run). Nothing is read twice and nothing is dropped. With `limits.max_records: 500`, `batch.max_records: 1000` and events of 7 records, a batch holds 497 records and the next run starts with the held-back event.
* One event that holds more records than `limits.max_records` can never be read. The run fails with `RNL-EXECUTION-STREAM-EVENT-TOO-MANY-RECORDS` instead of reading the same event again at every start. Raise `limits.max_records` in the connection so that one whole event fits.

The same rules hold for a `webhook` stream, where an event is one request: a request that holds more records than `limits.max_records` gets the retry status and the run fails with that diagnostic.

## Bounds, backpressure, and HTTP safety

* **Bounded memory and backpressure.** Each pull feed reads its socket on one dedicated reader thread feeding a bounded queue of 4 chunks (up to 16 KiB per chunk for HTTP streams, or 4 messages for WebSocket). While Runnel is mapping and committing a batch, the reader blocks on the full queue and stops reading from the socket so TCP flow control slows down the sender instead of growing memory. The bound is in wire bytes: `batch.max_bytes` plus one event of up to `max_event_bytes`, plus what is queued behind the batch: 4 chunks of 16 KiB for the HTTP forms, up to 4 messages of `max_event_bytes` each for WebSocket (up to 64 MiB at the largest `max_event_bytes`), and about 4 MiB for gRPC. Decoded JSON is larger than the wire bytes, usually several times; the figures are not a measured resident size.
* **Oversized events.** An event or message exceeding `max_event_bytes` (checked before allocating WebSocket payloads, and per line/event for SSE and NDJSON) fails the run immediately with `RNL-EXECUTION-STREAM-EVENT-TOO-LARGE`. Nothing from that failing batch is committed and the cursor does not advance.
* **HTTP client rules unchanged.** Connections open through the same HTTP client and policies as paginated sources: HTTPS by default (plain `http://` only for hosts listed in `network.insecure_http_hosts`), strict egress policy (`network.allow_hosts` plus resolved-IP filtering, metadata endpoints always refused), custom trust roots (`network.extra_ca_file`), client certificates, secret handling and the credential of the stream. The rules differ by form where the transport differs:

  * **HTTP forms** (`event_stream`, `ndjson`): every rule above, including token refresh (a rejected token is dropped, a new one is acquired and the request is sent once more), API rate policies and the run budgets `limits.max_requests`, `limits.max_records`, `limits.max_response_bytes` and `limits.max_total_bytes`. Each underlying HTTP request is bounded by the 300-second request timeout and `limits.max_response_bytes`; reaching the timeout after bytes arrived, or the byte limit, cleanly ends the open connection and reconnects from the committed position.
  * **`websocket`**: the plain-HTTP rule, the egress check and resolved-address filtering, custom trust roots, the client certificate, API rate policies, `limits.max_requests` (every handshake is a request) and token refresh at the handshake (a `401` drops the token, acquires a new one and tries once more; a second `401`, or a `403`, fails the run).
  * **`grpc`**: the plain-HTTP rule, the egress check and resolved-address filtering (the call connects to the address that was checked), custom trust roots, the client certificate (mutual TLS), API rate policies and `limits.max_requests`. A gRPC call does not refresh a token: `UNAUTHENTICATED` fails the run.
  * **WebSocket and gRPC bytes** are not charged to `limits.max_total_bytes`, because they are not responses. A batch of any form is cut at `limits.max_response_bytes` of event bytes, and the session at `max_duration_seconds`.

## Destinations

A streaming stream supports **`sync_mode: incremental` only**. Selecting `sync_mode: full_refresh` is refused at validation with `RNL-SYNC-MODE-INCOMPATIBLE`.

Destinations that refuse incremental selections refuse streaming streams through the existing destination capability checks, with no destination-specific changes. Incremental-capable object stores (`local`, `gcs`, `s3`, `azure_blob`) and warehouse/database destinations commit each micro-batch through their existing incremental commit path.

## What is not proven

Every form is tested against local servers and in-process stand-ins. None has run against a live provider's stream, and no delay was measured against one: the commit window bounds when a batch is committed, and the destination adds its own commit time.

- **gRPC** was tested against a local test server only.
- **Webhooks:** the `runnel serve --webhook-port` supervisor was not run end to end. A listener that checks an HMAC signature reads the whole body first, so a sender with a slow body needs a proxy in front of it ([Webhook streams](reference/streaming-webhooks.md)).
- **Crash between staging and commit:** no test kills a process at that point for a streaming stream. The behaviour rests on the commit protocol the other run paths share.
- **WebSocket token refresh:** no end-to-end test runs a handshake that is refused with `401`, refreshes the token and then succeeds.
- **Destinations:** a streaming stream commits through each destination's incremental path. Only the object stores and `local` were exercised for streaming; the database and warehouse destinations follow the same code and have no streaming test of their own.
