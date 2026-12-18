# Repair state contract

Status: implemented for `runnel repair` (experimental). The design and its
reasons are in [the repair design note](../architecture/repair-design-2026-12-05.md); the commands are in
[Repair a stream's history](repair.md).

This page is the contract of the state a repair keeps: where it lives, its fields, how its identity is made,
which commands read and write it, and the rules no code path may break. The word `repair` names the
capability in one place: the command group `runnel repair`, the pointer field `repairs`, the run IDs
`repair-…`, the control object `repair-yield.json` and the diagnostic family `RNL-REPAIR-*`. A rename is a
replacement of that word.

Control paths on this page are logical, as on [Commit pointer archive](../operations/commit-pointer-archive.md):
in a bucket, `pipelines/<pipeline_id>/…` is the object `[<prefix>/]_runnel/pipelines/<pipeline_id>/…`.

## Where the state lives

A repair keeps its state in two places and nowhere else.

| Place | What it holds | Who writes it |
| --- | --- | --- |
| The commit pointer, `pipelines/<pipeline_id>/commit-pointer.json`, field `repairs` | Every repair of the pipeline that is open or complete: its range, its identity and its progress. | Only the holder of the pipeline's lease, in the same compare-and-swap that commits a repair window. |
| The commit pointer, field `active_run.repair_id` | The repair whose run holds the lease now, if any. | The claim of a repair run. |
| The commit pointer, field `repair_id` of each `history` entry | The repair that committed that entry, if any. Archived entries keep it. | The commit of a repair window. |
| `pipelines/<pipeline_id>/repair-yield.json` | A request from a live run that found a repair holding the lease. | A live run (`runnel run`, a `runnel serve` tick). Read by repair runs. |

On a table destination (`duckdb`, `postgres`, `mysql`, `mssql`; experimental) the commit pointer is a row of the
control table the destination already keeps for its cursor and its lease (`runnel_control_objects`, in the database
file, the target schema or the database), and a window's rows are committed in the same transaction as the compare-and-swap of that row. Nothing
else changes in this contract: the fields, the rules and the pointer version are the ones above. A table destination
does not use `repair-yield.json`; a live run that finds a repair holding the lease fails with `pipeline_active`
and leaves no request.

There is no other repair object. A repair has no record file, no segment and no staged object that outlives
its run: each window's objects are committed with the window's progress, or left unreferenced for
[collection](../operations/automatic-maintenance.md).

The live cursor stays where it is: `cursor_states[<stream>]` in the same pointer. A repair never writes it
(rule R1 below).

## Pointer version

The field `repairs`, the field `active_run.repair_id` and the field `repair_id` of a history entry are present
only at pointer version 11 (`POINTER_SCHEMA_VERSION_REPAIRS`). The first repair claim raises the pointer to
version 11, and the version is never lowered. A binary that predates version 11 refuses the pointer instead of
dropping the fields on its next write, as for every earlier version
(`runnel/core/src/commit/archive.rs`, `schema_version_valid_through`). After the first repair of a pipeline,
every binary that runs, inspects or collects that pipeline must know version 11.

## The `repairs` field

```json
"repairs": {
  "next_sequence": 8,
  "entries": {
    "r7": { "...": "a repair entry, below" }
  }
}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `next_sequence` | integer, at least 1 | The number the next new repair takes. It only grows, so a repair ID and the run IDs made from it are never reused, even after an entry leaves the pointer. |
| `entries` | object | The open and complete repairs of the pipeline, by ID. At most 64. An abandoned repair leaves this map. |

### A repair entry

| Field | Type | Meaning |
| --- | --- | --- |
| `schema_version` | integer | `1`. |
| `id` | string | `r<sequence>`, for example `r7`. The handle the commands print and take. |
| `key` | string | 64 lowercase hex digits: the SHA-256 of the canonical JSON of the repair key (below). Two invocations with the same key mean the same repair. Only the digest of the cursor meaning is in it, so editing authentication or pagination between runs goes on with the same repair. An entry written by 0.1.5 holds the former key; the first claim on 0.1.6 matches it by range, deduplication and identities and rewrites the key. |
| `stream` | string | The stream key exactly as the pointer stores it in `cursor_states` and `streams`: the JSON tuple of namespace and name, such as `[null,"items"]`. Commands print and take the label (`items`, or `namespace/items`). |
| `from` | string | The first instant of the range, RFC 3339 in UTC with `Z`. Included. |
| `to` | string | The instant the range ends before, RFC 3339 in UTC with `Z`. Excluded. |
| `dedup` | string | `replace`, `skip_existing` or `when_changed` for an `append` stream, or `merge` for an `append_deduped` stream (the command line takes no value for it). |
| `cursor_identity` | object | The stream's cursor identity when the repair was created: `manifest_version`, `manifest_sha256`, `cursor_definition_sha256`, the same object as a cursor checkpoint's `identity`, with the optional `cursor_meaning` the digest was computed from. |
| `output_identity` | object | The output identity the repair appends under: `schema` and `format`, the same object as a stream view's `identity`. |
| `live_cursor_at_creation` | string | The value of `cursor_states[<stream>].value` that the first claim read, as stored. It bounds `to` and is kept for audit. A cursor kept for each partition is a map of values: the entry then holds the SHA-256 of the map's canonical JSON, 64 lowercase hex digits, so no partition's value is in the entry. |
| `status` | string | `open` while windows remain, `complete` once every window of the range is committed. |
| `done_through` | string | RFC 3339 in UTC. Every window that ends at or before this instant is committed. It equals `from` before the first window commits and `to` when the repair is complete. For a stream with partitions it is the same instant for every partition: a window is read through all of them and committed once. |
| `windows_committed` | integer | Windows committed so far, in all runs. |
| `last_step` | string | The `--step` of the latest run, an ISO 8601 duration such as `P1D`. Informational: the step is not part of the identity. |
| `counts` | object | Totals over all runs: `rows_written`, `rows_skipped_existing`, `rows_skipped_unchanged`, `rows_outside_range`, `existing_rows_without_key`, and `rows_removed` (the rows of a replaced period that the source no longer returned; left out while zero). Each a non-negative integer. |
| `runs` | integer | The runs this repair has claimed. The next run of the repair is `repair-<id>-<runs + 1>`. |
| `created_at` | string | RFC 3339, when the first claim wrote the entry. |
| `updated_at` | string | RFC 3339, the latest write of the entry. |
| `completed_at` | string or null | RFC 3339 when `status` became `complete`, otherwise `null`. |

No field holds a value of a source record. `from`, `to` and `done_through` are instants the operator named or
window boundaries. `live_cursor_at_creation` is a cursor value, which the pointer already holds in
`cursor_states`. Run records, logs and events never copy `live_cursor_at_creation`.

### The repair key

The key is the SHA-256 of the canonical JSON (RFC 8785, as `canonical_sha256_hex` writes it) of this document:

```json
{
  "pipeline_id": "example-items",
  "stream": "[null,\"items\"]",
  "from": "2026-03-01T00:00:00Z",
  "to": "2026-03-08T00:00:00Z",
  "dedup": "skip_existing",
  "cursor_identity": {
    "manifest_version": "1.4.0",
    "manifest_sha256": "5c1e…",
    "cursor_definition_sha256": "a90b…"
  },
  "output_identity": { "schema": "77d2…", "format": "parquet" }
}
```

- The key holds the explicit range, never a default. `runnel repair run` takes `--from` and `--to` explicitly,
  so the same command names the same repair, whenever it runs.
- The key holds the meaning of the stream's cursor (`cursor_definition_sha256`, not the manifest digest or
  version) and the output identity. A change of what the cursor means or of the output identity gives a new
  key, so a repair never mixes windows read under two meanings; an edit of authentication, requests,
  pagination or retries gives the same key, and an open repair goes on.
- `--step`, the limits and the resources are not in the key. They change how a run cuts and bounds its work,
  not what the repair is.

### Example

The pointer of pipeline `example-items` while repair `r7` is open, abbreviated to the fields this page
defines:

```json
{
  "schema_version": 11,
  "cursor_states": {
    "[null,\"items\"]": { "kind": "datetime", "value": "2026-11-28T06:14:09Z", "...": "unchanged by any repair" }
  },
  "active_run": {
    "run_id": "repair-r7-2",
    "attempt_id": "1f0c…",
    "repair_id": "r7",
    "...": "the other fields of an active run"
  },
  "history": [
    { "run_id": "repair-r7-2", "stream": "[null,\"items\"]", "mode": "append", "source_mode": "incremental",
      "repair_id": "r7", "objects": ["…"], "...": "" }
  ],
  "repairs": {
    "next_sequence": 8,
    "entries": {
      "r7": {
        "schema_version": 1,
        "id": "r7",
        "key": "3fa9c2d1…",
        "stream": "[null,\"items\"]",
        "from": "2026-03-01T00:00:00Z",
        "to": "2026-03-08T00:00:00Z",
        "dedup": "skip_existing",
        "cursor_identity": {
          "manifest_version": "1.4.0",
          "manifest_sha256": "5c1e…",
          "cursor_definition_sha256": "a90b…"
        },
        "output_identity": { "schema": "77d2…", "format": "parquet" },
        "live_cursor_at_creation": "2026-11-27T05:58:41Z",
        "status": "open",
        "done_through": "2026-03-04T00:00:00Z",
        "windows_committed": 3,
        "last_step": "P1D",
        "counts": {
          "rows_written": 1830,
          "rows_skipped_existing": 41210,
          "rows_skipped_unchanged": 0,
          "rows_outside_range": 12,
          "existing_rows_without_key": 0
        },
        "runs": 2,
        "created_at": "2026-11-27T06:02:10Z",
        "updated_at": "2026-11-28T06:31:55Z",
        "completed_at": null
      }
    }
  }
}
```

### JSON Schema of an entry

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "Repair entry",
  "type": "object",
  "additionalProperties": false,
  "required": ["schema_version", "id", "key", "stream", "from", "to", "dedup", "cursor_identity",
               "output_identity", "live_cursor_at_creation", "status", "done_through",
               "windows_committed", "last_step", "counts", "runs", "created_at", "updated_at",
               "completed_at"],
  "properties": {
    "schema_version": { "const": 1 },
    "id": { "type": "string", "pattern": "^r[1-9][0-9]{0,19}$" },
    "key": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
    "stream": { "type": "string", "minLength": 1, "maxLength": 512, "description": "No control character." },
    "from": { "type": "string", "format": "date-time" },
    "to": { "type": "string", "format": "date-time" },
    "dedup": { "enum": ["replace", "skip_existing", "when_changed", "merge"] },
    "cursor_identity": {
      "type": "object",
      "additionalProperties": false,
      "required": ["manifest_version", "manifest_sha256", "cursor_definition_sha256"],
      "properties": {
        "manifest_version": { "type": "string" },
        "manifest_sha256": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
        "cursor_definition_sha256": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
        "cursor_meaning": { "type": "object", "description": "What the stored cursor value means; absent on state written before 0.1.6." }
      }
    },
    "output_identity": {
      "type": "object",
      "additionalProperties": false,
      "required": ["schema", "format"],
      "properties": { "schema": { "type": "string" }, "format": { "type": "string" } }
    },
    "live_cursor_at_creation": { "type": "string", "maxLength": 256 },
    "status": { "enum": ["open", "complete"] },
    "done_through": { "type": "string", "format": "date-time" },
    "windows_committed": { "type": "integer", "minimum": 0 },
    "last_step": { "type": "string", "pattern": "^P" },
    "counts": {
      "type": "object",
      "additionalProperties": false,
      "required": ["rows_written", "rows_skipped_existing", "rows_skipped_unchanged",
                   "rows_outside_range", "existing_rows_without_key"],
      "properties": {
        "rows_written": { "type": "integer", "minimum": 0 },
        "rows_skipped_existing": { "type": "integer", "minimum": 0 },
        "rows_skipped_unchanged": { "type": "integer", "minimum": 0 },
        "rows_outside_range": { "type": "integer", "minimum": 0 },
        "existing_rows_without_key": { "type": "integer", "minimum": 0 },
        "rows_removed": { "type": "integer", "minimum": 0 }
      }
    },
    "runs": { "type": "integer", "minimum": 1 },
    "created_at": { "type": "string", "format": "date-time" },
    "updated_at": { "type": "string", "format": "date-time" },
    "completed_at": { "type": ["string", "null"], "format": "date-time" }
  }
}
```

A reader also checks what a schema cannot say: `from < to`; `from ≤ done_through ≤ to`; `status` is `complete`
exactly when `done_through = to`; `completed_at` is set exactly when `status` is `complete`; `id` is below
`r<next_sequence>`; the map key equals `id`; no two entries share a `key`; no two `open` entries of one stream have
overlapping ranges. For the pointer as a whole it checks that `active_run.repair_id` names an entry and that the run
ID is `repair-<id>-<runs>` of that entry, that the `repair_id` of a history entry is spelled as an ID, and that the
three fields exist only at version 11. A pointer that breaks one of these is refused as `control_state_invalid`
(the commit error `RNL-COMMIT-INVALID-POINTER`).

## The yield request

`pipelines/<pipeline_id>/repair-yield.json`:

```json
{
  "schema_version": 1,
  "pipeline_id": "example-items",
  "repair_id": "r7",
  "requested_at": "2026-11-28T06:30:00Z"
}
```

| Field | Meaning |
| --- | --- |
| `repair_id` | The repair that held the lease when the live run asked. |
| `requested_at` | When the live run found the lease held. |

A live run writes the object with a compare-and-swap on the generation it read, or creates it, only when its
claim finds `active_run.repair_id` set. A repair run reads it before each window. A request is satisfied when
the pointer shows a run that is not a repair, created after `requested_at`, in `active_run`, `history` or
`terminal_outcomes`. A request older than the repair run's own deadline counts as satisfied, so a live
pipeline that stopped running does not hold a repair back. The object is never deleted; the next request
replaces it. It lies outside the pointer on purpose: a write to the pointer by a run that does not hold the
lease would fail the holder's next compare-and-swap.

## Run IDs

A repair run's ID is `repair-<id>-<n>`, where `n` is the entry's `runs` after the claim: `repair-r7-1`,
`repair-r7-2`. The claim increments `runs` in the same compare-and-swap that sets `active_run`. The ID is derived from the pointer the resolution read, so the caller can name the run's staging area before the claim, and the claim derives it again from the pointer it reads and refuses (`ConcurrentModification`, so the caller resolves again) when that pointer derives another ID. Two
invocations of one repair at the same time compute the same run ID; one claim wins and the other finds the
run active (`pipeline_active`). A run ID is never reused, because `next_sequence` never goes back.

## Rules

No code path may break these rules. Each has a test in the design note's plan.

- **R1. The live cursor is never written.** A repair commit leaves `cursor_states` byte for byte as it found it.
  The commit function compares the two and refuses the commit (`InvalidPreparedOutput`) otherwise.
- **R2. The live cursor is read for one purpose.** `repair plan` reads `cursor_states[<stream>].value` to
  propose `--to`, and `repair run` reads it to check `to ≤` that value before the claim. The claim itself
  compares the pointer's stored value with the one that check read, byte for byte, and proceeds only when they
  are equal, so a repair never starts under a cursor nobody judged; the first claim records it in
  `live_cursor_at_creation`. Nothing else reads it: the windows are cut from `from`, `to`, `--step` and
  `done_through` alone. A stream with no committed cursor has no live position, and its repair is refused
  (`RNL-REPAIR-NO-LIVE-CURSOR`). For a stream whose cursor is kept for each partition, a run also reads each
  partition's own value, to read that partition only up to it, and never writes one.
- **R3. Progress and rows commit together.** A window's objects join the stream's view in the same
  compare-and-swap that moves `done_through` past the window. There is no second write that could be lost
  between them.
- **R4. A repair only appends, except for a stream that merges by key and a repair that replaces its period.** A
  repair commit appends objects to the stream's view under the view's identity, which must equal `output_identity`.
  With `skip_existing` and `when_changed` it never replaces, removes or reorders an object of the view. A stream
  whose `write_mode` is `append_deduped` is the first exception: a window's commit puts the merged view (the
  committed rows merged with the window's by the stream's own rule) in place of the view's objects, as a normal run
  of that stream does, under the same identity. A repair with `dedup: replace` on an object store is the second:
  a window's commit adds the window's parts and the rewrites of the objects that held rows of other periods, and
  removes from the view the objects that held rows of the period (R9 to R11). No field of the state changes.
- **R5. One writer.** Only the holder of the lease writes `repairs`. A repair run holds the lease from its
  claim to its terminal record, like any run.
- **R6. No overlap.** Two `open` entries of one stream never have overlapping ranges.
- **R7. Monotonic progress.** `done_through` never goes back, and `complete` is final until the entry is
  abandoned. A stream with partitions has no position of its own for each of them: a window is read through
  every partition the live run would read for it and committed once, so `done_through` is the one position.
- **R8. No configuration is changed.** No repair writes a Pipeline, and
  the window bounds never pass through `config`: they are given to the runner directly, so the stream's output
  identity is the live one.
- **R9. Write, commit, then delete.** A window of a `replace` repair on an object store writes its parts and its
  rewrites first. One compare-and-swap then adds them to the view, removes the superseded objects from it and moves
  `done_through`. Only after that swap is published is a superseded object deleted. An object the view still holds
  is never deleted.
- **R10. The superseded record.** The objects a swap removes are written to the superseded record before the swap
  (see below). A swap that never landed leaves objects in the record that the view still holds; the next settle
  keeps them and drops them from the record.
- **R11. A window that read no rows removes nothing.** A `replace` window whose source read succeeded with no rows
  commits as a quiet window does: no object leaves the view.

## The superseded record

`pipelines/<pipeline id>/repair-superseded.json`, in the destination's control location beside the commit pointer,
names the objects that the swap of a `replace` window removes from a stream's view and that have not been deleted
yet. It lies outside the pointer because an entry of `repairs` is limited to 2048 bytes, and a window can supersede
many objects. It exists only between a window's record and its delete; an empty record means nothing is pending.

| Field | Type | Meaning |
| --- | --- | --- |
| `schema_version` | integer | `1`. |
| `pipeline_id` | string | The pipeline. |
| `repair_id` | string | The repair whose window superseded the objects. |
| `stream` | string | The stream key as the pointer stores it. |
| `objects` | array | Each object as the pointer stores an object reference: its path and generation. At most 20,000. |

It is written with a compare-and-swap, and the objects of an earlier record stay in it, so nothing pending is
forgotten. A run settles it at its start, and `repair abandon` settles it too: an object of the record that the
stream's view does not hold is deleted at the generation the record names, and an object already gone is dropped.
A record that cannot be read or does not match the pipeline fails the settle without deleting anything.

## How each command sees the state

| Command | Reads | Writes |
| --- | --- | --- |
| `runnel repair plan` | The pointer (`repairs`, `cursor_states`, the stream's view and its segments). With `--count data`, the cursor column of the view's objects. | Nothing. |
| `runnel repair run` | The pointer, `repair-yield.json`, the superseded record, and for `replace` the objects of the view that hold rows of a window's period. | The claim (`active_run`, the entry, `runs`), one compare-and-swap per committed window, the terminal record; for `replace` also the superseded record, and the delete of the objects it names. |
| `runnel repair list` | The pointer. | Nothing. |
| `runnel repair abandon` | The pointer, and the superseded record. | One compare-and-swap that removes the entry, on a pointer no run holds. Before it: the delete of the objects the superseded record names that the view does not hold, and of the staged parts `repair-<id>-<n>` that no view holds (best effort). It takes no lease: while any run holds the pipeline it is refused (`RNL-REPAIR-RUNNING` for the repair's own run, `pipeline_active` for another). |
| `runnel status --run-id repair-r7-2` | The run as for any run, with `repair_id`. | Nothing. |
| `runnel state reset` | Unchanged. It clears the live cursor and may release the view identity; it leaves `repairs` as they are. The next repair run then refuses with `RNL-REPAIR-NO-LIVE-CURSOR` or `RNL-REPAIR-IDENTITY-MISMATCH`, and the operator abandons the repair. | Unchanged. |
| `runnel run` | It sees `active_run.repair_id` when its claim finds a repair holding the lease. | `repair-yield.json` in that case only. Never `repairs`. |
| `runnel-ops gc` | Unchanged. Repair objects are in the view and the history like any committed object. | Unchanged. |

There is no `runnel state export`: the one command of `runnel state` is `reset`, and a pointer that holds
`repairs` keeps them, at version 11, through a reset. `runnel-ops export` reads the objects
the view lists, so it exports the rows a repair added like any other; it never reads `repairs`.

## Limits

- At most 64 entries in `repairs.entries`. A claim that would add a 65th is refused
  (`RNL-REPAIR-LIMIT`). Abandon a complete repair to make room.
- An entry is at most 2 KiB of JSON. It shares the pointer's 1 MiB bound with everything else.
- A range has at most 100,000 windows at the step of any run.
