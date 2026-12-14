# Manifest acceptance and smoke gate

This maintainer tool records validation acceptance separately from bounded execution
against synthetic responses generated from each manifest. Neither result measures
CDK semantic parity. Independent original-corpus record/state assertions live in
`runnel/core/tests/airbyte_corpus.rs`; the template reference cases cover only their
listed expressions.

The checked-in [semantic replay artifact](replays/semantic-v2-cdk-7.45.0.json) measures seven
specific contracts independently of manifest-generated smoke. Every expected
request, response, record, final state and checkpoint is hand-authored. The Rust
matcher compares ordered calls, method, origin, path, decoded query multiset,
headers and JSON/form body. Header names compare case-insensitively, with exact
values; missing, unexpected, wrong-value or ambiguously duplicated header names
fail. Every request explicitly declares its complete expected header map,
including runtime-generated content types. The matcher runs at the core
`HttpPort` boundary, before the network transport adds headers such as Host,
Content-Length or User-Agent; those transport additions are outside this replay's
contract. It preserves repeated query/form values and rejects missing,
extra, reordered or changed calls; it never empties a response merely because a
path has appeared before.

Both the synthetic smoke transport and the replay accept valid requester transport
options as metadata at the core port boundary. They do not open sockets or measure
connect, read, or TCP keepalive behavior. A replay request may independently specify
`transport`, for example `{"connect_timeout":{"secs":1,"nanos":500000000},
"read_timeout":{"secs":3,"nanos":0},"tcp_keepalive":false}`. Missing fields
mean unspecified options, as does an absent `transport` object; a mismatch fails the
request comparison. Existing replay files and request digests remain unchanged when
all options are unspecified.

Run these cases without an external corpus, provider, credentials or destination:

```sh
cargo test --locked -p runnel-core --features airbyte-import --test integration semantic_replays::
cargo run --locked -p manifest-conformance -- --replay-only \
  --report target/independent-semantic-replays.json
```

The cases cover query partitions with page reset and filtered-full-page
continuation; POST JSON partitions plus paging; static headers with header
partition/pagination injection and page reset; a resumed lookback that recovers
a late record; and interruption midway through a window followed by restart.
For the last case, the sink persists the actual checkpoint callback and its
records to a local artifact, then a new runner reloads it. A record emitted from
the incomplete window is absent from that checkpoint. Restart deliberately
replays the inclusive completed boundary before reading the failed window;
destination deduplication is outside this fixture's claims. Two further cases use
the `format_datetime` expression with independently
authored compact ISO timestamps: one checks emitted values and record-derived
cursor maxima over consecutive lookback reads; the other checks a persisted
checkpoint, interrupted window, late boundary record and retry. The example input
is not an observed provider response.

Expected paginator and partition behavior follows CDK v7.45.0 commit
`fd9e6c221f30e7b513428f22db87331275459799`: its
[PageIncrement implementation](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/airbyte_cdk/sources/declarative/requesters/paginators/strategies/page_increment.py)
and [reference tests](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/unit_tests/sources/declarative/requesters/paginators/test_page_increment.py)
use the selector's raw extracted record count when filtering removes the page's
records. The v7.45.0 implementation and test added this behavior for a
`PageIncrement` without a separate extractor; the previous implementation used
the emitted count in that configuration.
The [list partition reference tests](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/unit_tests/sources/declarative/partition_routers/test_list_partition_router.py)
cover slice ordering and request-option placement. The
[cursor pagination source](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/airbyte_cdk/sources/declarative/requesters/paginators/strategies/cursor_pagination_strategy.py)
takes subsequent tokens from its response; the
[retriever](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/airbyte_cdk/sources/declarative/retrievers/simple_retriever.py)
initializes pagination on each page-read sequence. The header replay asserts that the East token never reaches West's
initial request and that header values retain their original case. The
[datetime cursor](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/airbyte_cdk/legacy/sources/declarative/incremental/datetime_based_cursor.py)
and its [reference tests](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/unit_tests/legacy/sources/declarative/incremental/test_datetime_based_cursor.py)
define the bounded lookback and maximum cursor contracts. Expected values are
manually derived from those sources; upstream Python is not executed. Runnel's
destination checkpoint/restart behavior is a separate local contract.
The pinned [interpolation macros](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/airbyte_cdk/sources/declarative/interpolation/macros.py)
delegate string dates to `dateutil.isoparse`; the [dateutil parser reference](https://dateutil.readthedocs.io/en/2.8.2/parser.html)
documents basic calendar date and time forms. This is not a measurement of
whole-connector or complete ISO parser parity.

The earlier [v7.32.0 artifact](replays/semantic-v1.json) is retained as historical
evidence, not the active suite. The nine references inherited from that fixture
were compared at the two exact commits: seven were unchanged; only the
PageIncrement implementation and test changed. The current fixture adds
`simple_retriever.py` as a tenth reference, inspected at 7.45 for page-token reset;
it was not part of that two-revision comparison. The v7.45.0 fixture retains the
same hand-authored assertions with updated CDK and manifest versions. The v7.32.0 artifact is not evidence that its
filtered-full-page case matched that older CDK configuration.

Every `--execute` run, including baseline gates, executes this fixed suite too.
Failure fails the command. Reports record its exact fixture SHA-256 and each
case's request/record/state/checkpoint digests under `independent_replays`,
separate from connector rows. Once included in a reviewed baseline, missing or
changed replay evidence fails comparison. Legacy v2 baselines remain readable;
new execution still runs and requires passing replays. No connector's broad
`semantic_parity: unmeasured` classification is upgraded by these fixed cases.
The broad smoke transport still uses synthetic responses and path-limited
exhaustion; its counts are observations rather than semantic reference results.

```sh
dev/scripts/gate.sh corpus
```

That step runs the assertions on the five manifests written in this repository
(`dev/corpus/airbyte-format`), builds the tool and `runnel`, and runs:

```sh
target/debug/manifest-conformance --execute \
  --manifests dev/corpus/airbyte-format/manifests \
  --corpus-provenance dev/corpus/airbyte-format/provenance.json \
  --baseline dev/tools/manifest-conformance/baselines/in-repository-five-strict.json \
  --report target/in-repository-five-conformance.json
```

For each manifest the tool writes a bundle to a scratch directory: the manifest under
`manifests/<id>/manifest.yaml`, and a Pipeline whose `source` block names it (with its `config` and
`secrets`), whose `destination` block names the destination, and which holds the streams and the `output`
block. It then calls `runnel validate --pipeline` on the Pipeline document. `--keep` leaves the
bundle in place. `--runnel` defaults to
`debug/runnel` under `CARGO_TARGET_DIR`, or under `target` when that variable is not set.

Native DuckDB 1.5.6 must be installed and available to the linker/loader. CI uses
`dev/scripts/install-ci-duckdb.sh` on Linux x86_64, verifying the official release's
SHA-256. On macOS with the existing Homebrew installation, set
`DUCKDB_LIB_DIR=/opt/homebrew/lib DYLD_LIBRARY_PATH=/opt/homebrew/lib`.

The active [baseline](baselines/in-repository-five-strict.json) was generated on 2026-12-05
by executing the 7.45 runtime on the five manifests written in this repository. It pins all five
connector rows, including record/state digests and both consecutive reads for the two stateful
fixtures, and all seven independent replay cases. Its binary hashes identify the executables
that produced it.

A manifest with streams the loader leaves out is measured as a partial manifest. A stream is left out when it
reaches a Custom component, fails a validation pass or does not compile (and a `SelectiveAuthenticator` branch the
config does not select never counts). The tool asks `runnel-core` (`stream_support`, given the pipeline fixture it
generated, so the selective authenticator is read with the config the smoke uses) which streams the loader keeps,
selects its fixture stream among them, and with `--execute` runs each supported stream in its own smoke (an
incremental one twice, as before). Its smoke is `ok` only when every supported stream is. Each connector row carries `streams` (`supported`, `ignored`) and, for a
partial manifest, `smoke.streams_run` and `smoke.streams_ok`; the summary prints the totals. Stream names are
not written to the report. A manifest with nothing left out is measured exactly as before, so a reviewed
baseline compares unchanged.

The default manifest policy is `strict`, and the tool ships no overlays. To
measure adaptations, supply an external directory containing JSON patches with
`--overlay-dir DIR --manifest-policy allow-adaptations`. Each patch must match
the original manifest SHA-256. Reports record the candidate and applied patch
identities. Unchanged inputs still use `runnel validate`. Adapted inputs use
source-only validation and smoke execution in the tool's own process.
Baselines cannot be compared across policies or CDK schema versions.
`--corpus-provenance` accepts the corpus provenance JSON, or the fetch cache's
`target/airbyte-usage/fetch.json`. Exact manifest hashes and their aggregate
corpus digest are always recorded, even without upstream provenance.

Create a proposed baseline deliberately with `--write-baseline PATH --execute`
instead of `--baseline PATH`, then review the generated report. Baseline creation
requires complete unsampled input and validates required identities and execution
evidence. Expected refusal codes remain explicit; they are not counted as smoke
successes. An accepted-to-refused change, changed refusal classification, successful
smoke becoming failed/missing, changed first/second-read counts or record/state
digests, changed applied overlay, changed fixture/stream, or any
changed/missing/extra corpus member fails the gate. Acceptance improvements are
allowed when their fixture identity remains stable. Changed synthetic execution
evidence requires explicit baseline review; it is not a judgment of CDK parity.
Executable identities must be valid SHA-256 hashes, and the corpus digest must
identify the report's actual members.

Exit status is 0 for a successful measurement/gate, 1 for a regression against a
valid baseline, and 2 for invalid input or tool/report failures. A requested report
is persisted for baseline regressions, malformed baselines and empty input.
`--only`, `--every` sampling and `SMOKE_MODE`, `SMOKE_RECORDS` or `SMOKE_SCHEMA`
overrides cannot be used for baseline operations. Descriptive reports disclose
these overrides and cannot become baselines while overrides are recorded.
Inspection without `--baseline` still reports expected upstream/fixture refusals
and smoke errors without treating those coverage limits as a process failure;
tool spawn/write failures and unrecognized validator output return 2 after the
requested report is saved.

Report v2 records manifest/config digests, selected stream, policy/overlay metadata,
observed workspace revision/dirty state, both executable digests, CDK version/schema
digest and upstream provenance. Workspace metadata is an observation, while binary
hashes identify the exact executables used. Smoke results include first/second-read
request/page/record counts and record/state digests; their content is synthetic,
and is not published as a golden reference. No upstream YAML is committed here.

## Fetching more manifests

`cargo run -p airbyte-usage -- fetch` downloads Airbyte's registry and the manifests of its
manifest-only sources into `target/airbyte-usage`, and `--manifests` takes that directory. The tool
reads the licence of each connector from its registry entry before it downloads anything, and
refuses every connector that is not MIT, naming the connector and its licence. A registry entry with
no licence is refused too. There is no option to override this: Runnel converts and fetches only
connectors that Airbyte publishes under the MIT licence.
