# Airbyte CDK 7.45.0 baseline and remaining gaps

Updated 2026-11-03. The user selected 7.45.0 as the forward compatibility
reference. The [matrix](airbyte-cdk-v7.45.0.md) and embedded schema are pinned to
`fd9e6c221f30e7b513428f22db87331275459799`; this is not a claim of complete CDK,
connector, actor-protocol or destination parity.

## Measured schema delta

Comparing the exact 7.32.0 and 7.45.0 schema artifacts gives 138 -> 140 definitions,
two additions, no removals, and changes in eight existing definitions. Some
changes are descriptions/references rather than new executable fields. This
schema comparison does not inventory every behavioral change in the CDK code.

| Contract | Current Runnel behavior | Work and reuse boundary |
| --- | --- | --- |
| `SyncTokenCursor` (new definition) | Implemented synchronous, unpartitioned subset | Reuses request options, fixed per-pass state and atomic publication. Only the successfully delivered terminal response supplies a candidate; records never determine token order. Completion, absent-token retention, empty marker state and exact integer-to-string conversion are covered by original committed two-read/failure tests. Partitions, async/partial-pass combinations and foreign state migration remain explicitly refused. See the implementation spec. |
| `WaitTimeFromResponse` (new definition) | Implemented bounded subset through the existing strategy chain and supervised sleep | The shared template-engine expression is limited to 4096 bytes, `config`, `response`, `headers`, `parameters` and supported clock macros; secret config and other contexts are refused. Invalid or non-positive results fall through. A finite maximum from 0 to 1,000,000 seconds is resolved from a literal or config/parameters at construction and is inclusive. Response reads use the existing buffered path; header/config-only expressions preserve eligible success streaming. Runnel floors computed waits to 1 second; the pinned CDK sleeps the evaluated wait plus 1 second. Runnel's existing fallback is 5, 10, 20, … seconds. |
| `HttpRequester.connect_timeout_in_seconds`, `read_timeout_in_seconds`, `use_tcp_keepalive` | Implemented bounded literal settings through existing request/transport capabilities | Each requester carries its own policy, including nested async/discovery/session login. Total deadlines remain separate. Omission preserves existing defaults; read timing uses reqwest's connection/complete-header and body-frame boundaries, not exact CDK socket-read semantics. Keepalive is platform-dependent. See the [transport contract](requester-transport.md). |
| `HttpResponseFilter.predicate`: `request_url` context | Implemented through the existing ordered response filters | Each attempt supplies its normalized sent URL with query, fragment and userinfo removed; scheme, host, port and encoded path remain. Ordinary requests, async phases and deferred cleanup share this context. URLs never enter diagnostics or state. The shipped transport does not follow redirects; a 3xx predicate sees the sent URL, never `Location`. Post-redirect URL semantics remain outside the supported subset. |
| `HttpResponseFilter.error_message`: `request_url` context | Messages remain inert under the existing Runnel policy | This is an existing diagnostic-output divergence, not newly implemented message interpolation. Review safe output semantics before enabling provider-derived messages. |
| `OAuthAuthenticator.refresh_token_error_messages` | Accepted opaque string map; custom text remains inert | Shared classifier uses the pinned defaults and whole-triple selection, promotes matching returned failures to `config_error`, and preserves retry/rotation ordering. Only canonical messages are emitted; CDK provider-description matching and custom-message output remain unsupported. See [OAuth refresh errors](oauth-refresh-errors.md). |
| Datetime feed/client-side lookback | Implemented through the same lower-bound helper as request windows: committed cursor minus lookback, floored at the configured start. | Original Rust fixtures cover both modes, late records, inclusive bounds, calendar months, independent partitions, durable failure/retry and monotonic published state. The pinned upstream cursor and sequential-state implementation were inspected. Arbitrary concurrent CDK date-range state and runtime-derived global lookback remain outside this evidence. |
| `CustomPaginationStrategy`, `CustomRetriever` reference changes | Custom execution remains refused | Preserve the permanent exclusion; no provider-specific Rust substitute is introduced automatically. |

The release also adds a `check-section` operation. That actor/Builder capability
is separate from manifest schema compatibility and is not enabled by this pin.
The release reference is [Airbyte v7.45.0](https://github.com/airbytehq/airbyte-python-cdk/releases/tag/v7.45.0).

## Existing gaps and corrected inventory

- `UnionPartitionRouter`, `PredicateValidator`,
  `RateLimitedMultipleTokenAuthenticator`, `QuotaStatusSource` and `TokenQuota`
  remain deferred: five definitions in the current matrix. `SyncTokenCursor` is
  approved only for its documented subset.
  Custom definitions stay permanently refused: a stream that reaches one is left out of the manifest and a
  selection of it is refused (`RNL-MANIFEST-STREAM-CUSTOM-UNSUPPORTED`), while the manifest's other streams
  run (see `docs/architecture/partial-manifests-note.md`). The same holds for every other cause: a stream that
  fails a validation pass or does not compile is left out and its selection is refused with
  `RNL-MANIFEST-STREAM-UNSUPPORTED`, while a defect that every stream shares, or a manifest in which no stream is
  supported, still refuses the manifest (see `runnel/core/src/stream_refusal.rs`).
  `ParentFieldPath` is approved only as the bounded `RecordExpander`
  `parent_fields` entry of ABM-DEF-137. Its implementation closes
  that documented field gap, but the connector stays blocked: it also names
  eight `Custom*` families and `RateLimitedMultipleTokenAuthenticator`, so no
  connector verdict changes.
- `CombineMode` already implements `union` and `first_match`; its old deferred
  label was stale. It is not a new implementation task.
- Missing/explicit-null config-transformation conditions now skip the
  transformation instead of failing normalization. Both add and remove use the
  existing condition helper. Rendered-string/literal-evaluation distinctions
  remain a separate semantic audit item; this fix does not claim to solve them.
- The names a template may use have their own [supported set](template-engine-supported-set.md).
  The reader checks names, not call arity. Tests of the set do not establish full Jinja evaluation parity.
- Whole-manifest acceptance, synthetic execution and independently specified
  request/record/state evidence remain distinct. That work stays in progress.

## Order of work

1. **Locally complete:** baseline switch, refusal/regression tests, usage/reporting
   checks and pinned-corpus gates. Old schema, matrices, reports and fixture provenance are preserved.
2. Client-side/data-feed lookback, bounded response-derived waits and the
   response-predicate `request_url` context are implemented. Message interpolation
   remains a separate gap; preserve explicit transport timing/platform
   boundaries rather than routing them through unrelated timeout or output fields.
3. Opaque sync tokens now reuse state/publication with committed consecutive-read,
   late-page, sink and publication-failure fixtures. Requester transport settings now
   reuse the existing HTTPS adapter, with bounded client reuse and explicit timing
   differences. OAuth refresh failures now use one shared classifier and existing
   diagnostics; configured/provider messages remain inert.
4. Use the refreshed manifest incidence and qualified priority below to select
   remaining reusable declarative gaps. Confirm actual subset needs before writing
   code. The older broad-corpus usage report is historical, not evidence of current
   7.45 adoption.
5. Continue destination/protocol qualification separately. Local tests do not
   close hosted CI or real-provider evidence requirements.

Each implementation needs original fixtures and explicit supported bounds.
SQL-driven requests, data-platform-specific raw layouts, business rules,
additional account orchestration and new destination families are not part of
this compatibility work. Shared state, metadata and retry semantics remain in
the existing core; provider transports and physical encodings stay in adapters.

## Refreshed manifest usage and priorities

A 7.45 usage report, its JSON and a manifest hash list counted the current
public manifest-only registry against the unchanged 7.45 schema. The three
files were removed from the repository on 2026-12-05. The connector
repository is pinned separately at `80bfec8cb8edba90328d300be53530f69b1cc373`;
the registry SHA-256 is
`8442388b1dc470656133ad4a926fcb55c4fa01a0224cf6c1e9cdce7879af06d0`,
fetched 2026-11-03T20:14:00Z. Of 509
in-scope sources, 505 were counted. `source-service-now`,
`source-sharepoint-lists-enterprise`, `source-workday`, and
`source-workday-rest` returned 404 and were not counted. The historical 7.32 report was removed on 2026-12-05 with the Airbyte-wide census it measured.

The matrix still records six non-permanent deferred definitions. In the
counted corpus, five appear in the same high-tier connector, `source-github`;
none is observed in a second connector. Ordering by shared semantics and then
occurrences gives these candidates, not five independent connector gains:

| Priority | Definitions | Counted connectors | Occurrences | Reason |
| --- | --- | ---: | ---: | --- |
| 1 | `RateLimitedMultipleTokenAuthenticator`, `QuotaStatusSource`, `TokenQuota` | 1 shared | 132, 132, 264 | One token rotation and quota-tracking contract; inspect and design as a group. |
| 2 | `UnionPartitionRouter` | 1 | 40 | Separate reusable routing semantics with observed use. |
| 3 | `ParentFieldPath` | 1 | 8 | Separate parent-field expansion semantics with observed use. |
| 4 | `PredicateValidator` | 0 | 0 | No observed use in the counted corpus. |

The occurrence counts reflect resolved references, not independent customers;
they do not measure implementation cost or executable compatibility. The
manifest of that connector also declares permanently rejected custom component
families, so these candidates do not establish whole-connector acceptance.
Unknown type labels require position and runtime triage. The usage report
counts root-key presence and component names, not supported field values,
expressions or runtime behavior; approved entries still carry their documented
subsets. The report therefore emits no connector-unblocked estimate. Its
matrix dispositions reflect the existing matrix; `--no-matrix-update` keeps
the six historical deferral labels unchanged despite the five observed uses.

To reproduce this snapshot from the preserved fetch cache, rebuild
`airbyte-usage` from the current checkout and run
`target/debug/airbyte-usage report --cache-dir target/airbyte-usage-20261103-refresh --matrix docs/compatibility/airbyte-cdk-v7.45.0.md --no-matrix-update`.
The cache is ignored and must be provisioned separately; its registry and each
manifest should be checked against the recorded hashes. A report from a 7.32
binary or a diff against a 7.32-schema report is not a 7.45 measurement.

Closed:

- A `RecordFilter.condition` the native grammar reads but a record filter does not take natively (`is string` with a `[:n]` head, as in reddit-ads' `record['date'] is string and record['date'][:10] <= stream_slice['end_time']`) is read by the template engine over the same names.
- A request parameter that is the whole text `{{ parameters["k"] }}` takes a `$parameters` list of plain values as one value per item (`fields[]=a&fields[]=b`), as in openai-ads' `fields[]`; `{{ parameters.get("k", []) }}` takes the bag's list, or sends nothing when the bag has no such key.
- A JSON Schema property fragment kept among the `definitions` (`date: {type: string, format: date}`) is data, not a component; a template inside it is still audited.

Triaged and not closed: quickbooks (a `url_base` template reading `config['credentials'].get(...)` counts as reading the secrets under `credentials`, an endpoint-safety rule), gnews (an optional config key read in an unused `definitions` bag is audited as required), ramp and avni (a login `error_handler` with response filters, a nested session authenticator, and a whole-object `request_parameters` template), and the reddit-ads `AddFields` value that copies the secret `ad_account_id` into records (a secret rule).

## Verification boundary

The active seven-case fixture is
[`semantic-v2-cdk-7.45.0.json`](../../dev/tools/manifest-conformance/replays/semantic-v2-cdk-7.45.0.json).
Its upstream reference comparison retained every expected request, record, state
and checkpoint. Seven of nine compared upstream files were unchanged. The two
changed PageIncrement files support the filtered-full-page expectation on 7.45;
the historical fixture does not prove that case equivalent on 7.32. Neither
Python/CDK execution nor whole-connector parity is claimed. Local commands and
results belong to the baseline implementation report, not inferred from this
inventory.

Client-side/data-feed lookback has separate execution and committed-publication
fixtures documented in the implementation spec.
The original seven replay cases remain request-window evidence. This fix does
not change the separate existing distinction between raw and selector-processed
last records used to stop a data feed, or assert full cursor/protocol parity.

Response-derived wait coverage is in `runnel/core/tests/unit/execution/retry/response_tests.rs` and
`tests/cdk_baseline.rs`; it covers conversion, fallback, the inclusive cap,
retry budgets, contexts and offline refusal. These scoped tests do not imply
full upstream Jinja or retry-timing parity.

Request-URL predicates have local fixtures in `runnel/core/tests/unit/execution/retry/request_url_tests.rs`,
`runnel/core/tests/unit/execution/tests/request_url.rs`, expression tests and `tests/cdk_baseline.rs`.
They cover sanitization, context isolation, ordered/OR matching, authenticated
pagination, ordinary retry, OAuth refresh, async phases, cleanup retry, a 3xx
response and safe diagnostics.
The implementation spec
records the validation results. These fixtures inspect the sent URL through Rust
ports; they do not establish redirect-following or live-provider parity.
Mixed URL/body predicates inherit the engine's signed-64-bit integer boundary: an
oversized integer anywhere in the body makes them nonmatching, even if that
field is unused. A simple legacy response-only predicate can still match the
same body. The matrix and a focused regression record this limitation; URL-only
predicates remain independent of body conversion.

The response-wait expression uses the bounded scalar mode documented under
ABM-DEF-140. JSON retention and the engine's inputs and result are charged to the run;
budget exhaustion never becomes an ordinary fallback. Exact integers wider than
signed 64 bits remain a shared-engine limitation: if present in a body read
by the expression, evaluation falls through, even when that field is unused.

Sync-token fixtures cover buffered capture on a streaming-capable transport,
committed empty-marker resume, failure/conflict at final publication CAS and
external publication validation. They are local Rust evidence, not live-provider
or whole-CDK parity. The subset uses JSON document decoders (plain or gzip).
Completion expressions use the shared bounded evaluator with charged input
copies and at most 4 MiB workspace. If a completion condition reads a body
containing an integer outside signed i64, evaluation fails and the preceding
checkpoint remains visible; default/header-only completion captures wider
integer tokens exactly. Destination deduplication still requires a static record
cursor field. These inherited boundaries and unsupported partitioned/foreign
state forms remain explicit in ABM-DEF-139.
