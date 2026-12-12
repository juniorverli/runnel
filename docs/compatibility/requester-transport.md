# Declarative requester transport controls

Runnel accepts a bounded subset of the Airbyte CDK 7.45.0 `HttpRequester`
transport controls. The core validates one `HttpTransportOptions` value and
carries it with the existing request; the HTTPS adapter applies it. Retry,
checkpoint and publication behavior remain in the existing core.

| Manifest field | Accepted value | When omitted |
|---|---|---|
| `connect_timeout_in_seconds` | Finite positive JSON number, at most 1,000,000 seconds | Retain Runnel's 10-second connection limit |
| `read_timeout_in_seconds` | Finite positive JSON number, at most 1,000,000 seconds | No additional read limit; total request/run bounds still apply |
| `use_tcp_keepalive` | JSON boolean | Retain the installed reqwest defaults |

Fractional seconds must convert to a nonzero Rust `Duration`. Strings, templates,
nulls, negative/zero values and excessive durations fail offline. An explicitly
false keepalive value is different from omission: it disables all three keepalive
settings. True requests 60-second idle, 10-second interval and six probes.

```yaml
requester:
  type: HttpRequester
  url_base: https://api.example.invalid
  path: records
  connect_timeout_in_seconds: 5
  read_timeout_in_seconds: 30
  use_tcp_keepalive: true
```

The existing timeout argument to `HttpPort` still limits the whole exchange,
including the response body. The core bounds it by the remaining run budget;
cleanup retains its shorter existing budget. A large manifest setting never
extends those limits. Connection and read failures use existing safe transport
errors and retry rules. Failure before durable publication retains the prior
committed checkpoint.

## Timing and platform boundaries

The locked reqwest 0.13.5 read timer starts when the request starts, including
connection/TLS and the wait for complete response headers. Partial header bytes
do not restart that timer. After headers, successful body frames restart it;
this is not a timer reset on every socket byte. A body making progress can take
longer than one read interval, while the total timeout still bounds the request.
Delayed caller polling can also consume time between frames.

These semantics are narrower than the CDK's Requests/urllib3 socket-read
semantics. Omitted connect/keepalive settings also preserve Runnel's existing
defaults rather than changing existing manifests to the CDK defaults. No exact
phase-timing parity is claimed.

Keepalive is a socket setting, not an HTTP header or a periodic API call. Its
application and probe behavior are platform-dependent and best-effort in
reqwest/hyper. Configuring 60/10/6 does not prove that the operating system applied
every option. Existing OS/transport connection-failure controls still apply.

## Request paths and injected transports

Each requester has its own policy, including pagination/retries, async
creation/polling/download/abort/deletion, schema/property fetchers and
`SessionTokenAuthenticator.login_requester`. Internal OAuth and legacy session
requests retain their defaults; they do not inherit a data requester's policy.

Custom `HttpPort` implementations default to accepting only unspecified options.
They must explicitly implement `supports_transport_options` to advertise the
controls they actually honor. Runnel checks the reachable compiled requesters
and actual worker handles before source-secret resolution or source/auth HTTP,
and checks requests again at dispatch. Dynamic discovery checks its compiled
template probes before executing the resolver. A custom transport that creates
different capabilities in later forks can still reject final execution after
discovery; no data execution then begins.

Rust callers constructing `HttpRequest` must now supply `transport`, normally
`Default::default()` for synthetic requests. Wrappers copying an existing request
must preserve its policy. The adapter shares a cache of at most eight retained
configured clients across worker handles; in-flight responses can keep an
evicted client alive until their reads finish. Root certificates, the scheme
rule (HTTPS, and plain HTTP only for the hosts a source lists in `network.insecure_http_hosts`, see
[egress](../operations/egress.md#plain-http-for-named-hosts)), disabled redirects/proxies and disabled implicit decompression apply to
every cached client.

Eviction retires clients off the request path through one process-wide worker and
an eight-entry queue. A full queue refuses a new policy without dropping the
cached client on the caller thread; in-flight readers pin retired clients until
their work ends. Destroying the entire adapter can still wait on ordinary
reqwest client teardown; the bounded retirement mechanism protects eviction
during requests.

The locked blocking response implementation needs an active Tokio timer context
when a configured read timer is polled. One lazy, single-worker timer runtime is
shared by the adapter's handles and retained by active response readers. Omitted
read settings create no such runtime. Tokio was already locked in the workspace;
no dependency version changed. Final timer ownership uses nonblocking shutdown,
including when a Send response is dropped inside an async task.

## Evidence and references

Core fixtures in `runnel/core/tests/unit/execution/tests/requester_transport.rs` and
`tests/cdk_baseline.rs` cover validation, request propagation, capability refusal
and failed-publication visibility. Adapter tests in
`common/http/tests/unit/tests/policy_tests.rs` use actual local TLS peers for stalled
handshake/headers/body, progress, total timeout, roots and worker reuse. These
are local caller evidence, not real-provider or kernel socket-option proof.
Final commands/results belong to the
implementation spec.

Pinned primary sources:

- [CDK requester timeout tuple](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/airbyte_cdk/sources/declarative/requesters/http_requester.py).
- [CDK socket keepalive settings](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/airbyte_cdk/sources/streams/http/tcp_keepalive.py).
- Locked reqwest sources: `async_impl/client.rs` (`read_timeout`, pending-request timers), `async_impl/body.rs` (frame timeout reset), and `blocking/client.rs` (`From<ClientBuilder>`). The async builder converts to the existing blocking client; the shared timer context above supports its existing body polling.
