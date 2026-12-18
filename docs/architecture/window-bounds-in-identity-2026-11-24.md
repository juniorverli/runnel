# Window bounds in the output identity (2026-11-24)

Question: should a window stream's `start_date` and `end_date` leave the identity composition, so a backfill and
its live continuation share one output identity and one view?

Answer: not in this change. Excluding them alters the identity of every scope-bound stream that reads those
keys, so existing committed views would be refused on upgrade. This note records what hashes, what each option
would cost, and what a migration would need. No code or identity changed.

## What hashes today

The output identity of a date-partitioned stream is the schema-document identity of
`{mapping_policy, base_output, composition}` (`runnel/core/src/mapping/date_partitioning.rs`,
`with_partition_composition`). `base_output` is the mapper's own document: the columns, policy and record layout.
`composition` is built in `runnel/core/src/execution/stream_outputs.rs`, in one of two policies:

| Policy | When | `declarations_sha256` hashes |
| --- | --- | --- |
| `partition-record-composition-v1` | the stream has composition, but no transformation outside the safe set | the fragment only: transformations, record filter condition, normalization flags and source schema, `transform_before_filtering`, `pipeline_operations: null` |
| `partition-scope-composition-v4` | some transformation is not partition-composition-safe (`transform.rs`, `partition_composition_safe`) | what gives the partitions their meaning, from the native form: each partition router's kind, keys, values (or the parent and key of a `resolve`), `group_size` and `scope`, the config keys and secret references the stream's transformations read, the stream name and namespace, and the fragment |

Under v4 (v3 hashed the stream's whole resolved definition, so an edit of authentication or pagination changed it), "the config keys the transformations read" means the top-level keys that its `{{ }}` and `{% %}` templates
and selective-authenticator path reference (`source_identity.rs`, `stream_referenced_config_keys`). The config
subset keeps only the keys that are present, so a key that is absent hashes differently from a key that is set.

Pipeline `config` values are therefore in the output identity only through v4, and only for the keys the stream's
transformations and partitions read. The fragment and the resolved definition are the same for a backfill and its live continuation.

## Why the window pair differs

A backfill with `end_date` set and a live pipeline without it have the same resolved definition, the same
columns and the same fragment. The v4 config subset differs: the backfill holds `end_date` (and `start_date`, if
the definition references it) and the live pipeline does not. The declarations digest therefore differs, and
so does the schema identity. The append is refused with `AppendIdentityMismatch` (publish, and the preflight in
`view.rs`).

This is derived from the code. No run with the two configurations was made for this note.

## What the cursor identity hashes

The cursor identity is separate, and it does not hash config values. For declarative sources
(`runnel/core/src/validation.rs`, cursor identity of a selected stream):

- `manifest_sha256` is the semantic digest of the stream's resolved definition;
- `cursor_definition_sha256` is the cursor-map digest of the stream's cursor fields (and of the bound
  `source_identity` label, when set).

The same resolved definition and cursor fields give the same cursor identity, so for the window pair the backfill
checkpoint would pass the cursor preflight of the live pipeline. The refusal is on the output identity alone.
This is consistent with `docs/operations/source-identity.md`, which says a config change alone reuses the
previous cursor.

Since 0.1.6 the section above is out of date in one respect: `cursor_definition_sha256` is the digest of the
cursor's meaning (see `docs/reference/schema-drift.md#cursor-identity`), and `manifest_sha256` no longer blocks
a resume. The conclusion for the window pair is the same.

## Options

**A. Keep the composition; release the identity on reset (shipped in this change).** A reset releases the view
identity for one stream. The next publication continues the same folder when the format is equal and the two
recorded schema documents have equal `mapping_policy` and `base_output` (the same columns). Cost: a reset clears
the cursor, so the stream replays from its configured start. For an append stream, rows already in the folder
repeat unless they are removed or ignored first. No migration is needed.

**B. Exclude the window bounds from the v3 config subset.** Output identity would then match between a backfill
and its live continuation with no operator action. Costs and risks:

- Every scope-bound stream that reads `start_date` or `end_date` changes its identity once. Each such committed
  view is then refused until it is released (option A, which replays the stream) or migrated (below).
- The window bounds decide which rows a run reads. Removing them from the output identity leaves the cursor
  identity as the only guard, and the cursor identity does not hash config values. A later `start_date` moved
  past an existing cursor would then append without refusal and skip rows silently. `start_date` must stay in the
  identity.
- `end_date` looks like an upper bound only: a datetime cursor is advanced by the records read, and a run without
  it reads from the cursor onward. Excluding `end_date` alone is plausible, but the window code must confirm that
  the cursor never has to be read against `end_date` before this is decided.

**C. Keep the identity; release it without clearing the cursor (follow-up, not implemented).** An operator action
that releases the view identity under the same column rule, but keeps the cursor. The cursor preflight still
checks the cursor identity, so a changed definition or source label still refuses. For the window pair the cursor
identity matches, so the backfill cursor could carry into the live pipeline without a replay. No migration of
other streams is needed. This is the smallest change that avoids replay for the window pair.

## Migration needed for B

If B is chosen, the migration has to cover the committed views, not only new runs:

1. Enumerate, per pipeline, the scope-bound streams whose resolved definition references `start_date` or
   `end_date`. Compute each stream's old and new identity with the offline harness in
   `runnel/core/tests/stream_identity_isolation.rs`, from the committed revisions and the working tree.
2. Accept each old identity as the same view as its new one. Either record an alias per stream in the pointer
   (a new, optional pointer field, read by the publication and the preflight), or do one pointer-level release per
   stream with the same column rule as option A, without a cursor clear (which is option C's operation).
3. Record the new identity's schema document before the first publication, as today (`record_output_schema`).
4. Add offline tests for each affected stream: the old view continues under the new identity, the columns are
   checked, and an unrelated stream keeps its identity.

Option C is the same operation without the alias, and it needs no change to the identity composition. An alias
needs a pointer schema change, which the commit-pointer archive and the golden control-record fixtures would then
carry.

## Decision needed

Whether `start_date` and `end_date` are output-schema concerns (B) or cursor concerns (A or C). The window code
decides which. Until that is settled, keep the composition. For the dev window pair, option C avoids a replay; the
current release (A) replays the stream.

## Since 0.1.6

The v3 digest hashed the stream's whole resolved definition, so editing authentication, pagination or headers of
a partitioned stream changed its output identity and stopped extraction. Under the rule that editing a manifest
never stops extraction, v4 hashes only what gives the partitions their meaning (the table above), from the
native form and never from the internal component graph. A view written under v3 is accepted once: the
current definition is written back in the 0.1.5 form (`state_identity_legacy::scope_compositions`), its v3
identity is a predecessor of the v4 identity, and the first commit continues the view and writes v4. The
record composition v1 has the same predecessor for the renamed transformations. A stream that stays idle
keeps the old form until it commits.
