# Webhook streams (experimental)

A stream with `streaming.form: webhook` is read from requests that the sender posts to a listener
Runnel runs. Nothing is requested from the source: the sender decides when a record is sent, and
Runnel commits what arrives in micro-batches. The form is experimental. Its manifest fields, its
answers and its operating rules can change before they are declared stable.

It is one form of the streaming reads in [Streaming HTTP sources](../streaming-sources.md). The other forms keep a connection open that Runnel
made; this one waits for the sender to call. The batch settings, the commit protocol, the state
format and the destination checks are the same ones.

## What is promised, and what is not

* **A request is answered with success only after its records are committed.** The records of a
  request wait in a queue until a micro-batch takes them. The batch is written to the destination
  and committed with the stream's position, and only then does the listener answer the sender.
* **Delivery is at least once.** When a batch is not committed, or the answer is lost on its way
  back, the sender posts the request again, and the records that were committed the first time
  arrive a second time. The sender's retries are the only source of repeats; Runnel never sends a
  record twice on its own. Runnel does not make a sender retry for a reason of its own: a manifest
  whose `request_timeout_seconds` is shorter than `batch.window_seconds` plus 10 seconds is refused
  (below), because such a request would be answered with the retry status while its records
  commit.
* **Nothing deduplicates by itself.** A repeat is removed by the identity the stream already has:
  give the stream a `primary_key` and write it with `write_mode: append_deduped`, which keeps one
  record per key. The random `_runnel_raw_id` of the [output contract](output-contract.md) is new
  for every record and cannot recognise a repeat. A stream without a primary key keeps the repeats.
* **A request that cannot be committed is answered with the retryable status** (503 unless the
  manifest says another), never with a success: the queue is full, the listener has no free
  request slot, the batch failed to commit, or the listener is stopping.
* **A request that runs out of time while its records are still queued is taken back out of the
  queue**, so its resend cannot repeat it. A request that runs out of time after a batch took its
  records may still commit; its resend then repeats those records.
* **Order is the order of arrival**, within one listener. A sender that retries or sends from
  several connections can deliver out of order; a field that orders the records is the position
  (below) and a destination that deduplicates keeps the last record that arrived for a key.

## The manifest

```yaml
streams:
  - name: readings
    streaming:
      form: webhook
      records_path: [readings]
      batch: {max_records: 500, window_seconds: 5}
      max_event_bytes: 262144
      max_duration_seconds: 3600
      webhook:
        path: /hooks/readings
        position_field: [sequence]
        auth:
          scheme: hmac
          secret: "{{ config.signing_secret }}"
          header: X-Example-Signature
          algorithm: sha256
          encoding: hex
          prefix: "sha256="
          timestamp: {header: X-Example-Timestamp, tolerance_seconds: 300}
          signed_payload: "{timestamp}.{body}"
        handshake:
          when: {field: [type], equals: url_verification}
          challenge: {field: [challenge]}
          respond: {as: json, field: challenge}
        responses: {accepted: 200, retry: 503}
```

A complete manifest is [`docs/examples/streaming-webhook/manifest.yaml`](../examples/streaming-webhook/manifest.yaml);
`runnel/cli/tests/streaming_webhook_run.rs` runs it. The stream is read incrementally (it needs a
destination that accepts an incremental stream, as every streaming form does) and takes none of
`pagination`, `partitions`, `incremental`, `job`, `files`, `decoder` or `records_path` outside the
`streaming` block. Every HTTP manifest names its API, so `base_url` stays; a webhook stream never
contacts it.

### Keys of `streaming`

| Key | Default | Meaning |
| --- | --- | --- |
| `form` | required | `webhook`. |
| `records_path` | the body | Where the records are in a request body: a list of keys. An array there gives one record per item, an object gives one record. Every record must be an object. |
| `batch.max_records` | 1000 (1 to 100000) | A batch ends at this many records. A request is never split, so a batch can pass this by the records of its last request. The run's `limits.max_records` is a hard cap: a request that would pass it waits for the next batch, and a request that holds more records than `limits.max_records` fails the run with `RNL-EXECUTION-STREAM-EVENT-TOO-MANY-RECORDS` (see [record caps](../streaming-sources.md#record-caps-and-whole-events)). |
| `batch.window_seconds` | 5 (1 to 300) | A batch ends this long after its first record. A quiet listener makes no empty batch. |
| `batch.max_bytes` | 4194304 (1024 to 67108864) | A batch ends at this many bytes of request bodies. It must be at least `max_event_bytes`. |
| `max_event_bytes` | 1048576 (1024 to 16777216) | **The largest request body.** A larger one is refused with `413`. |
| `max_duration_seconds` | 3600 (1 to 86400) | The session ends, with its open batch committed, after this long. Under `runnel serve` the listener's `runnel run` is then started again. |

The keys `position`, `event_types`, `on_close`, `idle_timeout_seconds` and `reconnect` belong to
forms that hold a connection and are refused with `webhook`.

### Keys of `streaming.webhook`

| Key | Default | Meaning |
| --- | --- | --- |
| `path` | required | The path the sender posts to: `/`, then letters, digits and `/ - . _ ~`, at most 256 characters, no `..` segment. The listener has no other route. |
| `position_field` | none | A field of the body, a string or a number, that orders the requests. The last one of a committed batch is stored as the stream's position. It is stored, not sent anywhere: a sender cannot be asked to replay from it. Without it the stream has no position and commits without one. |
| `auth` | required | How the sender proves who it is. See below. |
| `handshake` | none | The verification the sender performs when a subscription is created. See below. |
| `responses.accepted` | 200 | The status of a committed request: 200, 201 or 204 (no body). `202` is refused: it would say the records are not durable yet. |
| `responses.retry` | 503 | The status of a request the sender must send again: 429, 500, 502, 503 or 504. |
| `queue_limit` | 1000 (1 to 100000) | Requests waiting for a batch. A request beyond it is answered with the retry status at once. A batch also takes no more than `batch.max_bytes` of bodies from the queue. Every queued request also holds one of `max_concurrent_requests`, so with the defaults (1000 against 64) the limit never bites and `queue_full` comes from the byte bound; the limit matters when `max_concurrent_requests` is raised above it. |
| `max_concurrent_requests` | 64 (1 to 1024) | Requests the listener holds open at once for this path. A request keeps its slot from its head until its answer, the wait for the commit included. |
| `request_timeout_seconds` | 30 (1 to 300) | How long a request may take from its head to its answer, the wait for the commit included. It must be at least `batch.window_seconds` plus 10 seconds (the time a commit may take); a smaller value is refused when the manifest is read, with `RNL-MANIFEST-INVALID` at `/streams/<n>/streaming/webhook/request_timeout_seconds`. With the default window of 5 seconds that is 15, so a window can be at most 20 seconds under the default timeout and at most 290 under the largest. Keep it below the sender's own timeout. |

## Authentication

Every request must be authenticated; a webhook block without `auth` is refused when the manifest
is read. A secret is never written in the manifest. `secret` names a field of `config_schema` with
`secret: true`, in the template form every manifest uses (`"{{ config.signing_secret }}"`), and the
connection supplies its value by reference in `source.secrets`:

```yaml
source:
  manifest: webhook-feed
  secrets:
    signing_secret: env:EXAMPLE_SIGNING_SECRET
```

A secret that is missing or empty stops the start with `RNL-RUN-WEBHOOK-SECRET-UNAVAILABLE`.

### `scheme: hmac`

The sender signs the raw body (and a timestamp) with a shared secret.

| Key | Default | Meaning |
| --- | --- | --- |
| `secret` | required | The config field holding the shared secret. |
| `header` | required | The header that carries the signature. |
| `algorithm` | `sha256` | `sha256` or `sha512`. |
| `encoding` | `hex` | How the header spells the digest: `hex`, `base64` or `base64url`. |
| `prefix` | none | Text before the digest, removed before decoding, for example `sha256=`. A header without it is refused. |
| `timestamp.header` | none | The header that carries the time the request was signed. |
| `timestamp.tolerance_seconds` | 300 (1 to 86400) | A timestamp further from the listener's clock than this, in either direction, is refused. |
| `timestamp.format` | `unix_seconds` | `unix_seconds` or `rfc3339`. |
| `signed_payload` | `{timestamp}.{body}` with a timestamp, else `{body}` | What is signed, as literal text and the two placeholders `{timestamp}` (the header value as received) and `{body}` (the raw body bytes; it must appear one time). |

A declared timestamp must appear in `signed_payload`, and a `signed_payload` that names
`{timestamp}` must declare one: a timestamp outside the signed bytes could be replaced by anyone
who replays a request, so the manifest is refused instead. A signature header that carries several
signatures or extra fields is not parsed; use the one-signature form of the sender.

### `scheme: bearer`

The sender sends `Authorization: Bearer <token>`. `secret` names the config field with the token.

### What a refusal looks like

* A bearer token, the presence of a signature header and the range of a timestamp are decided from
  the request head, before any body is read. Only the signature itself needs the body, which is
  read up to `max_event_bytes` and no further.
* Signatures and tokens are compared in constant time, over the decoded digest.
* Every refusal for authentication is the same answer, `401 {"code":"unauthorized"}`: the sender
  learns nothing about which check failed.
* A replay inside the tolerance is not detected: the same signed request is accepted again, and
  its records repeat. That is the at-least-once rule above; deduplicate by key.

## The verification handshake

Some senders confirm a new subscription by sending a request that asks the receiver to echo a value.
The manifest declares how to recognise it and what to echo.

```yaml
handshake:
  method: POST              # POST (default) or GET
  when: {field: [type], equals: url_verification}
  challenge: {field: [challenge]}
  respond: {as: json, field: challenge}   # or {as: text}
```

* **`POST`** (the default): a request that passes the same authentication as any other, whose body
  has `when.field` equal to `when.equals`. The value at `challenge.field` is echoed, as
  `text/plain` or as a JSON object with the value in `respond.field` (default `challenge`). A
  handshake request queues nothing.
* **`GET`**: for a sender that cannot sign a subscription check. The query must carry the
  parameters `when.param` (equal to `when.equals`) and `challenge.param`, and a verify token:

  ```yaml
  handshake:
    method: GET
    when: {param: hub.mode, equals: subscribe}
    challenge: {param: hub.challenge}
    verification: {param: hub.verify_token, secret: "{{ config.verify_token }}"}
    respond: {as: text}
  ```

  `verification` is required for `GET`, so an unauthenticated request can never make the listener
  echo anything. The token is compared in constant time; a wrong or missing one is a `401`.

A challenge is echoed only if it is 1 to 256 printable ASCII characters; anything else is a `400`.
It is never put in an HTML context: the text form is `text/plain` with `X-Content-Type-Options: nosniff`.

## Answers

| Status | Body `code` | When |
| --- | --- | --- |
| `responses.accepted` (200) | `committed` | The records are committed. The body holds the number of records. |
| `responses.accepted` | `committed` | The body has no records: nothing was queued and nothing needs to be. |
| `responses.retry` (503), `Retry-After: 2` | `queue_full` | The queue or the batch's byte bound has no room. Nothing was taken. |
| `responses.retry`, `Retry-After: 2` | `overloaded` | `max_concurrent_requests` requests are already open on this path. |
| `responses.retry`, `Retry-After: 2` | `not_committed` | The batch holding the request was not committed, the request ran out of time, or the listener is stopping. |
| `400` | `body_not_json`, `body_not_records`, `challenge_invalid`, `not_a_handshake` | The body is not JSON, the path in `records_path` is not records, or a handshake is malformed. Not worth resending unchanged. |
| `401` | `unauthorized` | The request is not authenticated. |
| `404` | `not_found` | Any path that is not declared. Nothing says which paths exist. |
| `405` | `method_not_allowed` | Not `POST` (and not the declared `GET` handshake). `Allow` names what is. |
| `408` | `body_timeout` | The body did not arrive within 10 seconds. |
| `413` | `body_too_large` | The declared length, or the body as read, is over `max_event_bytes`. |

A refusal for size or authentication closes the connection.

## The listener

The listener is part of `runnel run`: it starts before the first run of a connection that declares a
webhook stream, serves for as long as the chain of runs lasts, and stops when the chain ends. Under
`runnel serve` the service starts that `runnel run` and starts it again whenever it ends.

| Setting | Meaning |
| --- | --- |
| `--webhook-port <port>` | The port. Required for a connection with a webhook stream; without it the start fails with `RNL-RUN-WEBHOOK-NOT-CONFIGURED` (`runnel serve` says `RNL-SERVE-WEBHOOK-PORT-REQUIRED`). `0` lets the system choose; the port in use is in the `runnel_webhook_listening` event. `runnel serve` refuses `0` with `RNL-SERVE-WEBHOOK-PORT-REQUIRED`: it starts the listener again after every end, and each start would pick another port. |
| `--webhook-bind <address>` | The address. Defaults to `127.0.0.1`, so nothing outside the host can reach it. Any other address is a deliberate act: `0.0.0.0` or a public interface exposes the listener to the network. |

Both flags are accepted by `runnel serve` and `runnel run`; `runnel serve` hands them to its child.
They are settings of the process, not of the manifest: the same manifest can be served on any
address.

What the listener bounds:

| Bound | Value |
| --- | --- |
| Routes | The declared paths, exactly. Any other path is `404`. |
| Request head | 16 KiB; it must arrive within 10 seconds of its first byte. |
| Body | `max_event_bytes`. A declared length over it is refused before a byte of the body is read; a body that grows past it stops the read. |
| Body read | 10 seconds, and no more than the request's own time. |
| Request | `request_timeout_seconds`, from the head to the answer. |
| Concurrent requests | `max_concurrent_requests` per path; more get the retry status. A request holds its slot while it reads its body, which is before an HMAC signature can be checked (a bearer token is checked from the head). A sender that opens many slow connections can therefore hold every slot of a path for the body read time (10 seconds each), and real senders then get the retry status. Put an HMAC listener behind a proxy that limits slow bodies and connections per client; the listener has no per-client limit. |
| Connections | four times the concurrent requests of every path, at least 64; a connection beyond that is closed unread. |
| Memory | Bodies are held only until queued, then the queue holds at most `batch.max_bytes` of them. At the defaults that is under 70 MiB for the open requests plus 4 MiB queued, counted in wire bytes: the decoded records are larger, and the figure is not a measured resident size. |

The listener never logs a body, a header value, a query or a secret. A refused request is counted,
not described.

### TLS

The listener speaks plain HTTP. Runnel has no server-side TLS stack (its TLS is outbound, with
rustls), and a webhook does not justify adding one. Put a reverse proxy or a load balancer that
terminates TLS in front of it, and bind the listener to loopback or to a private address that only
the proxy can reach. A sender that signs its requests is protected from tampering behind the
proxy; a bearer token is not protected from anyone who can read the plain connection, so keep that
hop private.

### Status and metrics

* `runnel_webhook_listening` is logged once when the listener starts, with its address, port,
  paths and whether the address is public.
* `runnel_webhook_counters` is logged every 30 seconds and at stop. For each path it carries the
  counts `received`, `committed_requests`, `committed_records`, `refused_unauthenticated`,
  `refused_invalid`, `refused_too_large`, `retry_queue_full`, `retry_not_committed`, `handshakes` and
  `queued`. Counts only: no value of a request.
* `runnel serve` forwards both events to its own log, and answers `GET /webhooks` (behind the
  serve token, like `/status`) with the address, port and paths it was given, whether the
  listener's run is up (`running`) and how many times it was started again (`restarts`).
  The counters of the listener are in the forwarded events; OpenTelemetry instruments for them are
  not implemented.

The MCP server has no tool that opens a listener. Its `run` tool never passes `--webhook-port`, so a
webhook connection run through it fails with `RNL-RUN-WEBHOOK-NOT-CONFIGURED`.

## Under `runnel serve`

```sh
runnel serve --connection connection.yaml --port 8080 \
  --webhook-bind 127.0.0.1 --webhook-port 9000
```

The service starts one `runnel run` for the connection and keeps it running. That run owns the
listener and commits the batches, and holds one of the service's run slots (`--max-active-runs`)
for as long as it lives, so `POST /run` to a service with one slot answers `503 service_busy`
while the listener is up. A webhook connection needs `--max-active-runs 1` (the default): with
more slots a scheduled or requested run would start next to the listener's run and try to bind
its port, so `runnel serve` refuses to start with `RNL-SERVE-WEBHOOK-ACTIVE-RUNS`. When the run
ends (its `max_duration_seconds` passed, a run failed, the process was stopped) the service starts
another after a wait that doubles from one second to 30 for failures in a row. While no run is up
the port refuses connections and a sender posts again.

A restart can fix what went wrong while the service ran, not what was wrong at the start. When the
run exits with the code of a start that failed (`RNL-RUN-WEBHOOK-SECRET-UNAVAILABLE`,
`RNL-RUN-WEBHOOK-LISTENER-FAILED` or an invalid configuration), the service does not restart it:
it logs `runnel_serve_webhook_stopped` with the diagnostic code the run gave, prints
`RNL-SERVE-WEBHOOK-STOPPED` and exits with code 2. A run that fails 10 times in a row, each within
a minute of its start, ends the service the same way, with exit code 3. The platform that runs the
service then sees the failure and restarts it or reports it, instead of a service that is up and
takes nothing.

A stopping service hands its SIGTERM to that run, which answers the requests it owes with the retry
status, commits no half batch and exits.

A serve project (`--serve-project`) does not host webhook connections: a connection with a webhook
stream in a project fails its runs with `RNL-RUN-WEBHOOK-NOT-CONFIGURED`. Run one `runnel serve` per
webhook connection.

## Diagnostics

| Code | Meaning |
| --- | --- |
| `RNL-RUN-WEBHOOK-NOT-CONFIGURED` | The connection declares a webhook stream and `--webhook-port` was not given. |
| `RNL-RUN-WEBHOOK-SECRET-UNAVAILABLE` | A secret the webhook block names is not in `source.secrets`, could not be read, or is empty. |
| `RNL-RUN-WEBHOOK-LISTENER-FAILED` | `--webhook-bind` is not an IP address, the port is taken, or two streams declare the same path. |
| `RNL-SERVE-WEBHOOK-PORT-REQUIRED` | `runnel serve` was started for a connection with a webhook stream without `--webhook-port`, or with `--webhook-port 0`. |
| `RNL-SERVE-WEBHOOK-ACTIVE-RUNS` | `runnel serve` was started for a connection with a webhook stream and `--max-active-runs` above 1. |
| `RNL-SERVE-WEBHOOK-STOPPED` | The listener's run could not start, or failed 10 times in a row, so the service stopped instead of restarting it for ever. |
| `RNL-EXECUTION-STREAM-EVENT-TOO-MANY-RECORDS` | One request holds more records than `limits.max_records`. The sender gets the retry status and the run fails; raise `limits.max_records`. |

An invalid `streaming` block is reported by `runnel validate` at the stream's `streaming` path.

## Not done

* Several webhook connections in one serve project.
* OpenTelemetry instruments for the listener's counters.
* Server-side TLS in the listener.
* Replay protection inside the timestamp tolerance (deduplicate by key).
* A sender whose signature header carries several signatures.
* `runnel read` and `runnel check` do not listen: a webhook stream there reads an empty stream.
