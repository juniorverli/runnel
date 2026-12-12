# Source HTTP error conformance

`runnel/cli/tests/http_error_conformance.rs` exercises the actual `runnel
read` executable, manifest loader, HTTP adapter, response decisions and record
decoder against a local HTTPS server. It requires only the `http` feature;
DuckDB, cloud credentials, Postman and live provider access are unnecessary.
The workspace CI test command discovers this suite automatically.

Run it independently with:

```sh
cargo test --locked -p runnel --no-default-features --features http --test http_error_conformance
```

The fixture generates a temporary localhost certificate, supplies it through
the debug-only `RUNNEL_TEST_CA_CERT` hook, and records every HTTP request line.
Each case asserts its exit outcome, emitted records/state and observed attempt
count. Failure cases additionally require empty stdout and prohibit sensitive
canaries from provider bodies, headers and configuration in diagnostics. The
server has bounded reads and writes, closes connections, stops when its fixture
is dropped, and removes its temporary files. Child CLI processes have an external
30-second watchdog with both output pipes drained concurrently.

Native `check --json` and `discover --json`
cases verify structured failures through actual command boundaries; discovery
uses a dynamic schema request. Connections closed before response headers test
no-response retry exhaustion and recovery through the real HTTPS adapter,
including `status: null` and safe protocol output.

## Independent behavioral baseline

Expectations follow Airbyte Python CDK v7.32.0 at immutable commit
[`d51a6d9de0f6c5f8ae1c6a1cdbe4a0ddc97cd743`](https://github.com/airbytehq/airbyte-python-cdk/tree/d51a6d9de0f6c5f8ae1c6a1cdbe4a0ddc97cd743).
They are explicit case expectations, rather than snapshots generated from
Runnel's previous behavior or the broad corpus tool's all-200 transport.

| Cases | Expected result |
| --- | --- |
| 200, 201, 202 with selected records | One request, records followed by state |
| Zero-byte 200/204; literal `{}` at root or missing `items` path | One request, zero records, state |
| 400, 401, 403, 404, 405 | Failure after one request |
| 408, 429, 500, 502, 503, 504 | Recovery on the second reply, or exhaustion after two failed attempts with runtime retry cap 1 |
| Unmapped 409, 422, 501, 599; extension 600 | Same retry fallback and exhaustion behavior |
| No declared handler: 500 and 409 then 200 | Recovery using the default handler and global exponential backoff |
| Explicit `IGNORE` for 404 | One request, zero records, state |
| Explicit `FAIL` for 429 | Failure after one request |
| Composite first child `FAIL`, later child `RETRY` | Later retry recovers; first child's `max_retries: 0` stops after one attempt |
| HTML, whitespace or truncated JSON in a 200 body | Response decode failure, one request |
| Application error in a valid 200 JSON body | Normal selection unless an explicit predicate chooses `FAIL` |
| 301, 302, 304, 307, 308 without an override | Default failure without following the reachable redirect target |

The response decision baseline is implemented upstream by
[`DefaultErrorHandler`](https://github.com/airbytehq/airbyte-python-cdk/blob/d51a6d9de0f6c5f8ae1c6a1cdbe4a0ddc97cd743/airbyte_cdk/sources/declarative/requesters/error_handlers/default_error_handler.py),
[`CompositeErrorHandler`](https://github.com/airbytehq/airbyte-python-cdk/blob/d51a6d9de0f6c5f8ae1c6a1cdbe4a0ddc97cd743/airbyte_cdk/sources/declarative/requesters/error_handlers/composite_error_handler.py)
and the
[`HTTP error mapping`](https://github.com/airbytehq/airbyte-python-cdk/blob/d51a6d9de0f6c5f8ae1c6a1cdbe4a0ddc97cd743/airbyte_cdk/sources/streams/http/error_handlers/default_error_mapping.py).
Most retry cases declare constant zero backoff to keep tests fast; the two
undeclared-handler cases exercise actual default waits.

## Status table tests

Two layers cover the statuses and transport faults the local HTTPS suite does not.
Neither needs a network, a cloud resource or the `runnel` executable.

- `runnel/core/tests/unit/execution/retry/status_table_tests.rs` scripts one `HttpPort`
  fake per case and returns the exact response, or the exact transport error the
  adapter returns. Each case asserts the diagnostic code, the diagnostic fields, the
  number of requests (so whether it retried), the time waited on the fake clock and
  what the operator reads. It covers 206; 301 to 308 with a `Location` that names
  another origin, loopback, a private network or the metadata address (the target is
  never requested, so the `Authorization` header never leaves the original host);
  406, 409, 411, 412, 422, 423, 425, 501 and 520 to 530; nonstandard codes; a 200 error
  envelope handled by a `predicate` or an `error_message_contains` filter; a body that is
  not JSON; a gzip body that does not expand; a content-type mismatch; an oversized body;
  a transport failure with no answer (DNS, connect timeout, read timeout, truncated
  body); a 403 used as a rate limit; and a POST that is retried.
- `common/http/tests/unit/tests/transport_fault_tests.rs` uses local TLS peers to show what the
  adapter returns for a truncated body, 303, 307 and 308 answers that are not followed, a
  destination the egress policy refuses, and a name that does not resolve.

## Intentional differences

The CDK reference is `airbyte-python-cdk` 7.45.0, commit
`fd9e6c221f30e7b513428f22db87331275459799`. Each row is a case where Runnel does something
else on purpose. The maintainers decided D-02, D-03, D-05 and D-06 on 2026-11-18. The status
table, row by row, is `http-status-matrix-2026-11-18.tsv` (in the historical archive):
70 cases, each `CORRECT` (47), `INTENTIONAL DIFFERENCE` (21, with its reason) or `OPEN` (2, with
its reason). In that file `CON` is `runnel/cli/tests/http_error_conformance.rs`, `RTS` is
`runnel/core/tests/unit/execution/retry/tests.rs` and its submodules, and `RET:<line>`, `STR`, `HTP`
and the like are the source files the review of 2026-11-18 names; their line numbers are from its
base commit `62b4bf9a`.

| Case | CDK 7.45.0 | Runnel | Reason |
| --- | --- | --- | --- |
| 410, 413, 414, 415 | Not in the default mapping, so retried as `system_error` | Fails after one request as `system_error`. A manifest filter with `action: RETRY` still retries them | The same request gets the same answer, so a retry only spends the retry budget and delays the real error by about 15 seconds. D-03 |
| 406, 501 and every other unmapped status | Retried | Retried, as the CDK does | Not a difference. D-03 keeps them |
| Certificate error (unknown issuer, expired, wrong host name) | A `requests` `SSLError` is a `RequestException`: retried | Fails at once with `RNL-EXECUTION-HTTP-CERTIFICATE`, no retry | Waiting cannot fix a certificate. D-03 |
| `Retry-After` on 429 and 503 | Read only when the manifest declares `WaitTimeFromHeader` or an `api_budget`; the numeric parser ignores an HTTP date | Honored by default when no declared strategy yields a wait: seconds or an HTTP date, waited exactly. A value past the remaining retry-delay budget or run deadline fails the request at once with `stop_reason=wait_exceeds_budget` instead of sleeping | The server knows best how long to wait. The existing budgets still bound every wait. D-06 |
| Backoff jitter | The default backoff has none | The default backoff (1, 2, 4, 8, 16 seconds, the same as the CDK) adds up to 20 percent, drawn through `Clock::jitter_unit`. Declared strategies and `Retry-After` waits are not jittered | Clients that fail together do not retry together. The run's clock supplies the draw, so tests script it. D-06 |
| Retry caps | `max_retries` 5 for each request, `max_time` 600 seconds | At most 5 retries for one request (whatever `max_retries` the manifest declares), at most 20 retries in a run (`limits.max_retries`, default 20), 30 seconds of total wait (`limits.max_retry_delay_seconds`) and the run deadline | A long run survives scattered transient failures, and a failing request still cannot retry for ever. D-02 |
| Request ID in a failure | The message prints the request URL and the filtered response headers | The diagnostic keeps one provider request ID from the response: the first usable of `x-request-id`, `cf-ray` and `x-amzn-requestid`, at most 128 bytes, visible ASCII only. No other header, no URL and no body | An operator can quote the ID to the provider. The allow-list and the length cap bound what a hostile server can write. D-05 |
| `error_message_contains` | Matches a message the CDK parses from known JSON keys of the body | Matches its text anywhere in the raw body: case sensitive, literal, in another JSON field, in a body that is not JSON, and in text a server echoes back. A filter written for the CDK still matches what it matched there, and can match more | Runnel reads no provider-specific error shape, and a body that is not JSON has no message to parse. H66; `h66_error_message_contains_matches_the_raw_body_not_a_parsed_message` |
| 3xx | Followed by `requests`; 304 is a success | Never followed; fails | Credentials stay on the host they were sent to |
| 200 whose body is not JSON | The decoder yields `{}` and the page is a success with no records | `RNL-EXECUTION-RESPONSE`, one request, no retry | A CDN error page must not look like an empty source. D-04: `HttpResponseFilter` cannot express "the body is not JSON". `predicate` and `error_message_contains` in the CDK read the parsed JSON, which is `{}` for HTML and for a valid empty page alike, so no opt-in filter was added |
| `Content-Encoding` other than identity | Decompressed | Refused with `RNL-EXECUTION-RESPONSE`. Runnel sends no `Accept-Encoding` | A server that compresses unasked cannot be read |
| Response above the byte cap | No cap | Refused with `RNL-RUN-BUDGET` | A bounded memory budget |
| URL in a failure | Printed | Never printed | A secret may sit in the URL path or query |

The default wait is no longer a difference: Runnel waits 1, 2, 4, 8, 16 seconds, as the pinned CDK
source does (`backoff.expo` with its default factor). Only the jitter is added. Under the default
30-second budget four retries fit (1 + 2 + 4 + 8 = 15 seconds), and the fifth wait, 16 seconds,
ends the request with `stop_reason=wait_exceeds_budget`. A handler that declares a larger budget
reaches the per-request cap of five.

Two matrix rows stay open, both design items queued with the change to the persisted failure
record: H69 (the transport cause is not in the diagnostic, except for a certificate) and H70 (the
failing stream is not in the diagnostic).

## Empty JSON and deliberate differences

Pinned upstream
[`JsonDecoder`](https://github.com/airbytehq/airbyte-python-cdk/blob/d51a6d9de0f6c5f8ae1c6a1cdbe4a0ddc97cd743/airbyte_cdk/sources/declarative/decoders/json_decoder.py)
yields an empty object when its decoder yields nothing and also catches parse
exceptions. Runnel accepts exactly zero input bytes as `{}` and continues to
reject nonempty malformed JSON, including whitespace-only input. This preserves
useful failures for HTML error pages or truncated payloads. Compressed JSON uses
the same rule after expansion, with existing expansion budgets intact.

Pinned upstream
[`DpathExtractor`](https://github.com/airbytehq/airbyte-python-cdk/blob/d51a6d9de0f6c5f8ae1c6a1cdbe4a0ddc97cd743/airbyte_cdk/sources/declarative/extractors/dpath_extractor.py)
selects no records from an empty object. Runnel follows that behavior at the
response root and at a selected object path. An empty object explicitly inside
a selected array remains a record. Focused core tests in
`runnel/core/tests/unit/execution/decode/empty_response_tests.rs` also cover invalid UTF-8 and empty
gzip content.

Runnel fails 3xx responses by default and never follows `Location`, including
a target on the same origin. Explicit response filters retain their declared
actions; they cannot enable redirect following. This is an intentional
request-origin security boundary, not a claim of CDK redirect parity. This
suite establishes the listed local HTTP behaviors; it does not establish
complete manifest, Airbyte Protocol or live-provider compatibility.

Safe numeric diagnostics also accept nonstandard three-digit status codes up to
999, matching the HTTP adapter's representable status range. These codes use the
unmapped retry fallback; this does not make them registered HTTP status codes.

## Authentication and bounded-stop context

The same real HTTPS suite exercises session login refusals (400/401/403),
429/503 and no-response exhaustion, recovery, and malformed/missing token
responses. Native JSON retains the original error
reason plus status, action, attempt count and an enumerated `stop_reason`.
No-response cases use actual TLS connections closed before response headers.

Retry-stop cases cover request count, constant retry-delay budget, header-derived
wait budget/maximum, and deadline limits. They assert exactly one request and no
refused sleep, distinguish a local stop from retry-attempt exhaustion, and reject
provider/configuration canaries in output. Core regressions additionally cover
all asynchronous job phases, job deadline abort handling, OAuth token rotation
before a pending deadline, legacy session validation fallback, and durable
manifest/status projection. These diagnostics extend local observability without
changing the authenticator's existing retry policy.

OAuth-specific real HTTPS tests run the production core and HTTPS adapter with an
injected test SecretPort. They cover refusals, exhaustion, parse errors, budget
stops and recovery. Separate native JSON projection tests verify OAuth wire
names and primary codes; CLI subprocess OAuth is not exercised because its
SecretManager uses the Google SDK. No new credential bypass is enabled.

Additional HTTPS cases cover oversized responses with Content-Length and with
streamed close framing, including 503 followed by an oversized 200. Current
response metadata supersedes earlier failures even when body reading stops.

## Secrets in the request URL

A secret in a request URL's path or query (decision of 2026-10-12: allowed in a path or
query, never in a host, header or body) reaches no failure output. The URL-secret matrix in
`runnel/cli/tests/http_error_conformance/url_secret.rs` runs both secrets, read from `env:`
references, through each failure class: HTTP 400, 401, 403, 404, 429, 500 and 503, a 302 whose
`Location` names the request target, an undecodable 200, a DNS failure, a refused connection, a
TLS error, a read timeout and a connect timeout. Each row runs `read` and `check --json`. The check fails on any copy of either secret in stdout or stderr: the raw
text, upper- and lower-case percent-encoding, form encoding, and the distinctive text of each
secret. A companion test proves the check fails on each of those forms.
The run outcome and its lifecycle line are not in this matrix: a destination that writes a run
needs DuckDB or cloud access. Their error class is covered by
`run::tests::failed_lifecycle_events_name_their_stable_error_kind`.
