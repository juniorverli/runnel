# gRPC streaming source (experimental)

A streaming stream with `form: grpc` calls one server-streaming gRPC method and treats every response message as an event. The feed is experimental: its manifest fields, its limits and its diagnostics may change before they are declared stable.

Delivery is at-least-once. Runnel commits the position of the last message it read together with the rows it wrote, and only after the destination confirms them. When a call is lost, Runnel calls the method again with the committed position, so a message that was read but not yet committed is read a second time. A destination that needs each record once must deduplicate on the primary key. See [Delivery guarantees](delivery-guarantees.md).

This page covers only what is specific to the `grpc` form. The shared streaming settings (`records_path`, `position`, `batch`, `max_event_bytes`, `idle_timeout_seconds`, `max_duration_seconds`, `reconnect`) are described with the other forms in [Streaming HTTP sources](../streaming-sources.md), and the manifest fields in the [manifest reference](runnel-manifest.md).

## Building it in

The feed is behind the `grpc` Cargo feature, which is off by default:

```sh
cargo build -p runnel --features grpc
```

Without the feature, a manifest with `form: grpc` loads and validates, and a run fails with `RNL-EXECUTION-UNSUPPORTED`.

The feature uses [tonic](https://crates.io/crates/tonic) 0.14 as the HTTP/2 client and [prost-reflect](https://crates.io/crates/prost-reflect) for the dynamic message types. tonic sits on the same `h2`, `hyper` and `rustls` crates that the default build already links for the Google Secret Manager client, so the feature adds no second TLS stack and no C toolchain requirement. It adds three small crates (`prost-reflect`, `serde-value`, `ordered-float`) and about 700 lines of adapter code in `runnel-http`. The size of the binary was not measured.

The transport lives in `runnel-http`, so it uses the same egress policy, resolver checks, pinned connection address, and extra root certificates as every other request. `runnel-core` holds only the port (`HttpPort::open_grpc_stream`) and the feed.

## A manifest

```yaml
streams:
  - name: readings
    url: https://feed.example.com:443
    streaming:
      form: grpc
      records_path: [readings]
      position:
        field: [seq]
        start: "0"
      grpc:
        method: example.feed.v1.Feed/Subscribe
        descriptor_file: feed.pb
        request:
          message:
            topic: "{{ config['topic'] }}"
          position_field: [after]
        connect_timeout_seconds: 10
        keep_alive:
          interval_seconds: 30
          timeout_seconds: 10
```

A complete manifest, the `.proto` file and its compiled descriptor set are in `docs/examples/streaming-grpc/`.

## Fields of `streaming.grpc`

| Field | Meaning |
| --- | --- |
| `method` | The fully qualified method, `package.Service/Method`. It must be server-streaming. |
| `descriptor_file` | Path, relative to the manifest, of a compiled `FileDescriptorSet`. |
| `reflection` | `true` to ask the server for its message types instead. Exactly one of `descriptor_file` and `reflection` is set. |
| `request.message` | The request message as JSON, in the protobuf JSON field names. A string may be a template over the pipeline config. A string that is exactly one expression keeps the type of its value. |
| `request.position_field` | Path inside the request message where the position goes, as a string. Without it no position is sent, and `position.start` is refused because nothing would send it. |
| `deadline_seconds` | Optional deadline for one call, 1 to 86400. When it passes the call ends as deadline exceeded and the feed reconnects. |
| `connect_timeout_seconds` | Time allowed to connect, 1 to 300, default 10. |
| `keep_alive.interval_seconds` | Interval of HTTP/2 PING frames, also while the call is idle. |
| `keep_alive.timeout_seconds` | Time to wait for the answer to a PING, default 20. |

The endpoint is the stream's own `url`, and only its scheme, host and port are used. The method's path comes from `method`. The metadata of the call is the stream's `headers` and `auth`, so a secret reference in a header or in `auth` is resolved and masked the way it is for every other request. Header names that gRPC reserves, names that start with `grpc-`, and names that end in `-bin` are refused.

## Position and request

`position.field` names the field of each message that holds the position, `position.start` is the position of the first call, and `request.position_field` is where that position is written into the request message when the call is made. After a commit, the position of the last committed message is written there instead. A message without the position field fails the run, because Runnel could not resume.

The position is always carried as a string in the manifest. The request field may be a string or an integer type; the value is converted when the request is encoded.

## Message types

Messages are converted to JSON dynamically. No generated code is needed. The conversion is the one the [`protobuf` response decoder](runnel-manifest.md#the-protobuf-decoder) of an HTTP stream uses, so the same message has the same record shape in both; the gRPC form depends on that decoder's `protobuf` feature.

* **Descriptor file.** Build a descriptor set that contains the method's service and every message it names, with its imports:

  ```sh
  protoc --include_imports --descriptor_set_out=feed.pb feed.proto
  ```

  The file must sit inside the manifest's folder, is read when the manifest loads, is at most 4 MiB, and travels with the manifest as base64. A file outside the folder is refused with `RNL-GRPC-DESCRIPTOR-OUTSIDE-BUNDLE`.
* **Reflection.** With `reflection: true` the feed asks the server for the file that defines the method, using `grpc.reflection.v1` and, when the server does not offer it, `grpc.reflection.v1alpha`. The server must offer it to clients; many production servers switch it off. A descriptor file is the more predictable choice.

The JSON mapping uses the protobuf field names, writes 64-bit integers as numbers, writes enums by name, bytes as base64 and well-known types in their canonical JSON form, and includes fields that have their default value. The request message is checked against the method's request type with unknown fields refused, so a misspelled field fails before any call. A response message that does not decode as the method's response type fails with `RNL-EXECUTION-STREAM-GRPC-DESCRIPTOR`.

## Limits and backpressure

* **Message size.** `streaming.max_event_bytes` is the largest response message, measured on the wire. A larger message fails the run with the oversized-event code; it is never truncated. The same value sets the HTTP/2 flow-control window, between 64 KiB and 4 MiB.
* **Memory.** The call is read on its own thread into a queue of at most 16 messages and about 4 MiB of wire bytes. When the queue is full the thread stops reading, the HTTP/2 window closes, and the server is slowed down. No buffer grows without bound.
* **Idle time.** `idle_timeout_seconds` is how long the feed waits for a message before it treats the call as lost. Only time spent waiting counts: the time a batch takes to commit does not.
* **Budgets.** Message bytes are not charged to `limits.max_total_bytes`. A batch ends at `limits.max_response_bytes` of message bytes, and the session at `max_duration_seconds`. A call is one request for `limits.max_requests` and the API rate policies. A gRPC call does not refresh a token: `UNAUTHENTICATED` fails the run.
* **A call that ends.** A call the server ends with a success status is opened again when `on_close` is `reconnect` (the default), after at most `reconnect.initial_delay_ms`, and does not count toward `reconnect.max_attempts`.
* **Duration.** `max_duration_seconds` ends the run cleanly after the committed batches.

Compression is not negotiated: the feed sends no compression and does not accept a compressed message. Only server-streaming methods are supported. Unary, client-streaming and bidirectional methods are refused with `RNL-EXECUTION-STREAM-GRPC-METHOD`.

## Status mapping

| Status of the call | Class | What the host does |
| --- | --- | --- |
| `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `ABORTED`, `RESOURCE_EXHAUSTED`, `CANCELLED` | Transient | Reconnects with backoff from the committed position. |
| A lost connection, a reset or a protocol error, whatever its code | Transient | The same. |
| `UNAUTHENTICATED`, `PERMISSION_DENIED`, `INVALID_ARGUMENT`, `NOT_FOUND`, `FAILED_PRECONDITION`, `ALREADY_EXISTS` | Configuration | Fails the run; a retry would fail the same way. |
| `UNIMPLEMENTED` | Method unknown | Fails with `RNL-EXECUTION-STREAM-GRPC-METHOD`. |
| `OUT_OF_RANGE` | Too large | Fails with the oversized-event code (tonic answers this when a message is above the limit). |
| Any other | Refused | Fails the run. |

A call that ends with status `OK` ends the feed when `on_close` is `finish`, and otherwise counts as a lost call and is made again.

Reconnecting follows `streaming.reconnect`: an initial delay, a maximum delay and a maximum number of attempts in a row. When the attempts run out the run fails; everything committed before stays committed.

## TLS and host rules

A `https` URL uses TLS with the platform's root certificates and the pipeline's `extra_ca_file`, if any. When the pipeline sets a client certificate (`network.client_certificate`), the call presents it, so a server that requires mutual TLS accepts it. There is no setting that turns certificate verification off. A certificate that does not verify fails with the certificate diagnostic, not as a transient error.

A `http` URL sends the call, and its credentials, in plain text. It is accepted only for a host listed in the pipeline's `insecure_http_hosts`; any other host is refused when the manifest is validated with `RNL-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED`. The strict egress policy applies to the endpoint like it does to any request: the resolved addresses are checked and the pipeline goes to a checked address.

## Diagnostics

| Code | Meaning |
| --- | --- |
| `RNL-EXECUTION-STREAM-GRPC-METHOD` | The method is not in the descriptor, is not server-streaming, or the server does not offer it. |
| `RNL-EXECUTION-STREAM-GRPC-DESCRIPTOR` | The descriptor is not valid, the request does not fit the request message, or a response does not decode. |
| `RNL-GRPC-DESCRIPTOR-OUTSIDE-BUNDLE` | `descriptor_file` is outside the manifest's folder. |
| `RNL-GRPC-DESCRIPTOR-READ` | `descriptor_file` could not be read or is empty. |
| `RNL-GRPC-DESCRIPTOR-TOO-LARGE` | `descriptor_file` is larger than 4 MiB. |

The full list is in [diagnostic codes](diagnostics.md).

## What is tested

`runnel/cli/tests/streaming_grpc_run.rs` builds an HTTP/2 test server in the test and runs the example manifest against it, with the `local`, `gcs`, `s3` and `azure_blob` destinations. It covers messages arriving over time and committed in several batches, a dropped connection resumed from the committed position, an oversized message, an unknown method, a descriptor that does not match the server, a bearer token sent as metadata, a descriptor outside the manifest's folder, and reflection. The object-store destinations are tested against in-process test doubles of the Cloud Storage, S3 and Azure Blob APIs, not against the cloud services or the local emulators of `dev/scripts/test-*-emulator.sh`. Nothing was run against a real gRPC service.
