# Binding an incremental cursor to a source

Set the optional `source_identity` field on a Pipeline document to a stable,
non-secret label for the logical source, tenant, or region that the pipeline
reads:

```yaml
id: orders-prod
source_identity: tenant-a/usw2
streams:
  - name: orders
    sync_mode: incremental
```

## Format and secret rule

`source_identity` is a string of 1 to 128 ASCII letters, digits, dots (`.`),
hyphens (`-`), underscores (`_`), or non-empty slash-separated segments (`/`),
without leading, trailing, or repeated slashes or `.` / `..` segments. Invalid
values fail validation with `RNL-SOURCE-IDENTITY-INVALID`, and the error message
never echoes the rejected value.

`source_identity` is **not a secret**:

- It is stored in plain text in the Pipeline document.
- Checkpoints store a domain-separated SHA-256 digest of the cursor definition
  and the label, and a digest does not make a secret safe.
- Never put a password, token, credentialed URL, or secret reference (such as
  `projects/.../secrets/...` or `env:...`) in `source_identity`; secret
  references are rejected at validation.

## When to set it

Set `source_identity` whenever a pipeline's `config` chooses which tenant,
account, environment, or region it reads (for example, setting `source_identity`
to the configured region on a multi-region source). Each selected stream's cursor
identity hashes its own `cursor_sync` definition (bound to `source_identity`)
and its own resolved stream definition (plus the `#/...` shared definitions it
actually references), so changing other streams, `spec`, or unreferenced
definitions leaves unrelated streams' cursors valid, while changing `config`
alone would reuse the previous cursor and could silently skip records.

Keep the same `source_identity` when rotating secret versions, adjusting
`schedule` or `limits`, or changing unrelated pipeline options. Change
`source_identity` whenever the logical source, tenant, or region changes. Runnel
cannot inspect the remote account behind a credential to verify that the label
still matches.

The setting applies to declarative sources and `view` sources, and binds
every selected stream of the pipeline.

## Changing `source_identity` and external read state

- **Omitted**: leaving `source_identity` unset preserves the existing cursor
  definition digest and legacy checkpoint behavior.
- **Added, changed, or removed**: if an incremental checkpoint already exists in
  the commit pointer, cursor preflight refuses the run before ordinary
  extraction with `RNL-STATE-IDENTITY-MISMATCH`. This is the one change of a stored cursor
  that still refuses: a change of the meaning of the cursor (its field, kind, format or
  partitions) continues from the stored value when it still reads and starts the stream again
  when it does not, with a warning. Existing state and output stay intact;
  an unbound checkpoint is never silently adopted.
- **Adopting on an existing pipeline**: pause scheduled runs and verify that
  any existing destination output belongs to the same logical source. Then
  clear the stream checkpoint with `runnel state reset` (and handle any
  necessary destination cleanup or overwrite).
- **External read state (`runnel read`)**: `runnel read` rejects pipelines
  with `source_identity` set (`RNL-READ-SOURCE-IDENTITY-UNSUPPORTED`), because
  the read state format does not carry the bound cursor identity. Use `runnel run` for
  identity-protected checkpoints.

## Herbarium upgrades of the surveys group (observed 2026-11-23)

The preflight refuses an incremental stream before extraction when either its append identity (the output
schema and partition scope) or its cursor identity (its resolved definition) changed. Three upgrades of the
Herbarium surveys group were run offline against the committed state of the one before them
(`runnel/core/tests/stream_identity_isolation.rs`):

| Upgrade | Stream | Result |
| --- | --- | --- |
| 7de99657 to 744e20c8 (identity fix) | `survey_aggregates` | Both identities changed, refused (`AppendIdentityMismatch`). The other three streams stay valid. |
| 744e20c8 to 8245759b (scope columns) | `survey_details_query` | Both identities changed (`interval_scope` added to its definition, two typed columns declared), refused with `AppendIdentityMismatch`. A reset of its cursor alone does not clear the refusal. `survey_aggregates`, `survey_memos` and `user_details` stay valid. |
| 8245759b to the aligned analytics bodies | `survey_aggregates` and `survey_details_query` | Both refused. Changing a request body field changes the resolved definition, so the cursor identity changes too. `survey_memos` and `user_details` stay valid. |

Since 0.1.6 the cursor identity is the meaning of the stored cursor (see
[cursor identity](../reference/schema-drift.md#cursor-identity)), not the resolved definition. The
two cursor refusals in the second and third rows no longer happen: a changed request body, a new
scope column or an edit of authentication, pagination or retries resumes from the stored cursor.
The output identity of those rows is unchanged and still decides, by the `schema_drift` policy.

What this means for an upgrade on an existing pipeline:

- An additive typed column is not accepted without a migration. The refusal is the same as for a changed
  column type.
- `runnel state reset` clears the cursor and releases the output identity of the stream's view. The next append
  then continues the same folder only when its output format and columns are unchanged, and only the partition
  composition (the configuration, scope and definition the stream reads) differs. A composition-only change
  therefore needs no overwrite. The reset replays the stream from its configured start, so rows already in the
  folder repeat unless they are removed or ignored first. See
  [Continuing under a new identity](run-status-and-logs.md#continuing-under-a-new-identity).
- A change of columns (an added, removed or retyped column, or a changed format) is not released by a reset. The
  stream's rows already in the folder were written under the old output identity, so the stream needs one of
  these, decided per folder:
  - an overwrite run for that stream, which replaces its folder with the rows of one run (the history of the
    folder is lost unless it is backfilled again), or
  - a new pipeline and a new raw folder, so the old rows stay as they are.
- Until one of these is done, or a reset that the columns allow, the deployed short-interval pipeline cannot append
  `survey_details_query` or `survey_aggregates` after its manifest is upgraded. The other streams of
  the pipeline keep running.
