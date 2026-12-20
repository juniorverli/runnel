# Backup observed attachment bytes

`runnel-ops attachments sync` reads one exact committed source view, inventories attachment metadata, then rereads that pinned view and copies each eligible observation. It uses a reviewed HTTPS origin allowlist; it does not send source credentials to download URLs. Configure network egress and DNS so the allowlisted service cannot resolve to unintended private destinations. Signed URLs remain in the source data and memory; they are not included in receipts, run markers or command output. The command ships in the separate `runnel-ops` binary, which the `ops` image target builds; `runnel` refuses it with `RNL-COMMAND-MOVED`.

The source must use a direct, permissive unmapped Avro, Parquet, CSV, ORC or JSON Lines schema. Provide the exact GCS commit-pointer generation, the stream (its name, or `namespace/name`) and a JSON descriptor with explicit paths. For example, this describes an image array; paths and size semantics must be verified for the provider and stream before use:

```json
{"resource":"images","parent_id":["id"],"declared_count":["images_count"],"collection":{"kind":"array","path":["images"],"item_id":["id"],"url":["file_url"],"size":["file_size"],"observed_version":null},"max_items_per_parent":1000,"max_item_bytes":104857600}
```

```sh
runnel-ops attachments sync \
  --pipeline PIPELINE_FILE --stream STREAM \
  --pointer-generation GENERATION --format parquet --descriptor descriptor.json \
  --target-bucket TARGET_BUCKET --target-prefix raw/provider/attachments \
  --allowed-origin https://reviewed-download-origin.example \
  --max-attempts 1000 --max-transfer-bytes 1073741824 --item-timeout-seconds 120
```

Only configure origins independently verified for the provider; never derive the allowlist from a record. Set the target prefix outside staging and GC-managed paths. Each transfer reserves the descriptor's full per-item byte limit from the invocation budget, even when a download fails or an existing receipt is reused. Successful bytes use content-addressed names; immutable success receipts are verified against the exact destination generation before reuse. Separate immutable failure and parent-gap events record unresolved observations without URLs. Start and finish markers identify traversals; a missing finish marker means the attempt is incomplete. The attempt ID is emitted at startup.

A completed traversal covers only the captured committed view. Its report and finish marker explicitly state that provider-wide coverage is unverified and backup completion is false. Missing arrays, unavailable counts, conflicting identities, failed downloads, exhausted budgets, expired URLs, source changes and inaccessible provider resources remain pending. A fresh source extraction produces a new observation and cannot retroactively prove that an older observation was recovered. Keep the source view and descriptor available for reconciliation. This operation does not establish archival coverage, restore completeness, or original-file semantics on its own.
