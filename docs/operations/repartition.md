# Repartitioning committed objects

`runnel-ops repartition` rewrites one committed stream without requesting its records again from the source. It ships in the separate `runnel-ops` binary, which the `ops` image target builds; `runnel` refuses the command with `RNL-COMMAND-MOVED`. It reads the exact generations and digests in the commit pointer, writes new immutable files, then replaces the selected view through the existing lease and compare-and-swap protocol. Old objects remain retained. This operation does not advance the source cursor or reserve another metadata generation.

The initial implementation supports the existing GCS destination with Avro or Parquet output, which always carries the `_runnel_*` control columns. A CSV or ORC destination is refused with `repartition_target_unsupported`. Source and target must use the same format, append/overwrite mode, schema apart from the owned partition column, and destination namespace/prefix. The target configuration must specify `date_partitioning`. Empty views, format conversion, dynamic sources and ambiguous transformed/compacted history are outside this release.

## Plan and apply

Prepare a Connection document whose `output` block holds the desired `date_partitioning`, retaining the original `source` and `destination` blocks and the rest of the connection. The commands use offline configuration loading; they do not resolve source secrets or call the source API. They do read GCS control records, and apply writes GCS objects. Use the normal destination credentials for those storage operations.

```sh
runnel-ops repartition plan \
  --connection connection-with-date-policy.yaml \
  --stream vehicles \
  --plan repartition.json --json

runnel-ops repartition apply \
  --connection connection-with-date-policy.yaml \
  --plan repartition.json --json
```

`--connection` names the Connection document, which holds its `source` and `destination` blocks. Each operation handles one eligible stream. Use `--stream` with the stream's name, or `namespace/name` for a stream with a namespace; it may be omitted when the connection selects exactly one stream. Keep the original connection selection intact, because its semantic digest is part of the provenance proof. Apply obtains the stream from the saved plan.

The local plan is create-only and stores configuration and state digests, output identities, a compact committed-view snapshot, limits and an operation ID. The snapshot identifies exact input objects through verified view segments; legacy plans store their references directly. It contains neither row data nor cursor values nor source credentials. Apply reloads the target configuration and revalidates the snapshot after acquiring its lease and before publication. A changed view or extraction state requires a fresh plan.

After publication, configure subsequent extraction jobs with the same target date policy and schema. The preserved checkpoint allows a compatible incremental run to continue. A job using the former output identity is refused; it cannot silently append files with incompatible partition semantics. Keep a copy of the plan: repeating a successful operation can recover its durable result without rewriting its output again.

For a connection with multiple selected streams, keep scheduled extraction paused while migrating each stream with its own plan. The destination date policy applies to all selected streams, so migrate every incompatible view before resuming the all-stream job with the target configuration. Each maintenance publication preserves the other streams and their state.

## What is preserved

The operation preserves record order, duplicates, typed values, payload/meta strings, raw IDs, extraction timestamps and generation IDs. Only `_runnel_partition_date` and physical file organization change. It does not remap, normalize, filter or deduplicate existing rows. The selected stream's checkpoint and metadata allocation state remain unchanged, as do other streams.

Date selection uses the same policy as normal extraction. A present valid source value selects its date; zoned timestamps use UTC. Only an absent member permits fallback to the stored extraction date. Explicit null, invalid values and scalar/array ancestors fail. The rewrite clock never becomes an ingestion fallback. Original source-selection values must be provable from the payload and producing configuration history; unknown or transformed provenance is refused.

Rows are processed in committed order. A date switch can flush a file, so alternating dates may create many small files. Repartitioning does not promise compaction, fewer objects, storage savings or query-engine partition pruning.

## Bounds, failures and compatibility

Plan limits cover input object count, encoded bytes per object and in total, record count, memory, output objects and elapsed time. Apply checks physical schemas and compressed block/page sizes before decoding, and shares the regular writer's partition and buffer limits. It reads one encoded object at a time; it is not an unbounded streaming reader. An oversized historical object can be refused even when the total view fits. Use `runnel-ops repartition plan --help` for the exact limits.

The memory limit is a conservative retained-buffer estimate, not a hard process-RSS ceiling. Accounting includes encoded input/copies, decoded blocks/pages/rows, Arrow batches, payload parsing allowance, writer buffers and output references. Existing encoder conversion and codec scratch can temporarily exceed their retained-buffer share. Size the process with headroom; neither the configured encoded-byte ceiling nor the total-view ceiling guarantees that an individual object fits its decoding budget.

New plans use version 2, storing a compact snapshot of the committed view and binding the operation ID, configuration and limits. Repeating `apply` with the same saved plan creates a new attempt and resumes after the last completely confirmed input object. Confirmation flushes its output and durably records exact references before advancing; a partially processed input is rewritten. Progress uses the existing `connections/<connection>/continuations/` registry and record protocol, with immutable chunks in `continuation-segments/`. Extraction checkpoints and metadata allocations remain unchanged.

An interruption or lost lease leaves the old view authoritative. Confirmed output from earlier attempts remains protected by the shared continuation and GC protocol; unconfirmed output remains invisible and eligible for staging cleanup. Only the final pointer CAS publishes the replacement. A lost final acknowledgement is recovered from the maintenance terminal record. Deterministic invalid-output or capacity errors, including final-publication capacity failures, close the owned generation and allow a corrected new plan after ruling out an already published result. Transient failures or ambiguous reconciliation preserve progress. A stale binding or corrupt evidence is refused, never silently adopted.

The continuation allows eight attempts and expires after seven days without a confirmation. Cleanup keeps the carried output of a generation for as long as its registry entry exists, expired or not. Expired, closed or exhausted generations can be superseded with a new plan, which replaces the entry and releases the old output to cleanup; the old saved plan does not silently restart. Each complete input may produce at most 128 output files. The per-attempt part-counter map permits at most 1,024 partition directories and must fit the 64 KiB continuation record. These are additional bounds to the configured totals; high date cardinality may require smaller original input files.

Cleanup shares the operation deadline. If it expires before a failure can be recorded, the ordinary expired-run recovery resolves the remaining lease on a later attempt. Retrying the saved plan can still reconcile a publication whose acknowledgement was lost.

Version 2 maintenance introduces sticky commit-pointer schema version 8 when its continuation is registered, plus a segmented version 2 `maintenance/` terminal record. Existing version 1 saved plans and terminal records remain supported; that legacy execution path starts a fresh rewrite on failure and uses pointer version 7. Older binaries must fail closed on newer state. Upgrade all readers and writers before applying maintenance; reverting a binary is not a pointer-format rollback.

The materialized run record API refuses maintenance inventories above 20,000 objects or 16 MiB of serialized output entries. Persisted manifest projections additionally must fit the common 1 MiB control-record read limit, including their envelope, so retries can read back exactly what was written. These projection limits do not truncate the committed view. Run status and bounded stream-view traversal remain available for larger output inventories.

Atomic visibility applies to readers that resolve the commit pointer. A bucket prefix listing or wildcard can include staged, historical and current files together and therefore cannot determine the visible dataset. No live GCS or external query-engine qualification is implied by the local codec and injected-store tests.

The separate November 3 qualification records actual disposable GCS execution and host memory measurements. Native execution uses the production Rust storage adapter and coordinator with a synthetic source; it is not a managed-cloud deployment or a cloud throughput benchmark. Its opt-in `native_gcs_repartition_qualification` test requires explicit project, project number, bucket, location, account and fresh run ID through `RUNNEL_MAINTENANCE_*`; it verifies identity and bucket policies, refuses existing namespaces and removes only confirmed exact generations. Ordinary test runs do not enable provider effects.

## Reading a committed date range

Applications using Runnel's Rust crates can call `runnel_formats::scan_visible_dates` with the connection and stream, the published output identity and its schema document, an inclusive date range, and explicit object, byte, row, memory and time limits. The reader currently supports Avro or Parquet output with date partitioning. It captures the pointer once and visits each verified view segment in order, reads each referenced exact generation under a byte cap, checks its digest and physical schema, and filters the native `_runnel_partition_date` values in decoded rows. The callback receives matching rows in committed order, including duplicates. A callback can run before a later object fails, so retain its results only if the scan returns success. A missing stream returns `None`.

The returned metrics report objects and bytes read, rows read and matched, the largest reference batch and an estimated peak of decoder buffers. The estimate is not process RSS. The scan reads every visible object; it never infers dates from path names, lists a bucket, or claims object pruning. The core `visit_stream_view_for_read` API exposes the same bounded segment traversal to other consumers, which must use `read_output` on every object they consume and honor its shared history deadline.

Version 2 maintenance also traverses input and confirmed output in bounded segments. It permits configured totals above the legacy 4,096-object / 4 GiB limits, while each encoded object, control record, reference batch and final pointer retains its own bound. A large configured maximum does not guarantee that every physical object or final segment inventory fits. Rewrite memory admission accounts for two reference batches during rewriting and confirmation; core preflight/control metadata has separate bounded-record limits and is not covered by that writer-buffer estimate. Source pagination tokens and extraction checkpoints are not maintenance positions.

The resumable maintenance report records actual DuckDB 1.5.6 execution against configured Parquet. The qualification exports verified pointer-selected bytes into fresh temporary files, then queries an explicit file list with Hive path inference disabled. Native `DATE` predicates, duplicate/control-metadata preservation and subsequent incremental extraction passed. This is local SQL row filtering, not file pruning or direct GCS qualification; never substitute a bucket wildcard for the published inventory.
