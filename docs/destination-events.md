# Destination events

A GCS destination can publish one domain event to a Google Cloud Pub/Sub topic for each row that a
committed run wrote and that the block selects. Consumers that react to new data, such as a worker that
calls another service for each new call, read the topic. The feature is `events`; see
[build features](operations/build-features.md). A build without the feature refuses the block.

Each event is a CloudEvents 1.0 event in binary content mode (see [the event](#the-event)). Delivery is at-least-once,
so a consumer must ignore a repeated event: it deduplicates on the pair `(ce-source, ce-id)`. A row whose event cannot
be built is skipped and counted, not retried, and a publication never fails the extraction run.

## Configuration reference

The block sits in the Connection document's `output` block, beside `write_mode` and `schema`:
which events a committed run publishes belongs to the connection, not to the destination's
storage settings.

```yaml
# connection.yaml
output:
  write_mode: append_deduped
  schema:
    type: object
  events:
    topic: projects/example-project/topics/call-events
    source: urn:runnel:example-org:connections:example-connection
    key: "{{ record['call_id'] }}"
    condition: "{{ record['direction'] == 'inbound' }}"
    ordering: false
    attributes:
      direction: "{{ record['direction'] }}"
```

The fields are:

- `topic`, required. A full topic path, `projects/PROJECT/topics/TOPIC`. The project is a project ID, optionally
  scoped to a domain (`example.com:PROJECT`). The topic is 3 to 255 characters, starts with a letter, and uses
  letters, digits and `-`, `.`, `_`, `~` or `+`. It must not start with `goog`. A percent sign is refused. The
  topic must exist, and the runtime's credential must hold permission to publish to it.
- `commit_notifications`, optional boolean, defaults to `false`. When enabled,
  the topic also receives a `run.committed` CloudEvent with `connection_id`,
  `run_id`, and the committed `streams`. The event has a stable ID and shares
  the row events' publication cursor, so a failed delivery stays pending.
  [Runnel Transform can use it to start a transform](operations/transform.md#runnel-transform-serve).
- `source`, required. The CloudEvents `source` of every event: a URI-reference that names this connection. Choose it
  once and keep it. It must be unique to the connection across deployments, because consumers tell events apart by
  `(source, id)`. An absolute URI is recommended, such as `urn:runnel:example-org:connections:example-connection`. It
  must be non-empty, at most 1024 bytes, and a URI-reference under RFC 3986 with no credentials (no `user@` or
  `user:password@` in its authority). It must not be a secret reference, such as `projects/PROJECT/secrets/NAME`.
  A block without a source, or with one that fails these checks, is refused with `RNL-DESTINATION-EVENTS-SOURCE-REQUIRED`
  or `RNL-DESTINATION-EVENTS-SOURCE-INVALID`. Changing the source of a running connection changes the identity every
  consumer sees, so events already published under the old source are not recognised as repeats.
- `key`, required. A record template that names each row, such as `{{ record['id'] }}`. It must read at least
  one field of the row, so that rows do not share a key. It must give a non-empty scalar of at most 1024 bytes.
  The key is part of the event identity and is copied into the payload. Do not key on values that must not leave
  the destination.
- `condition`, optional. A record filter condition. A row for which it does not hold has no event. Without a
  condition, every selected row has an event.
- `attributes`, optional. A map from attribute name to record template. Names may not start with `ce-` (in any
  letter case), and may not be `content-type`, `traceparent` or `tracestate` (in any letter case):
  those names belong to CloudEvents or W3C trace context. Names may not start
  with `goog`, each name is at most 256 bytes, each value is a scalar of at most 1024 bytes, and there may be at
  most 93 attributes. A message carries at most 100 attributes: five CloudEvents attributes and two optional W3C trace context attributes take the rest.
- `ordering`, optional, `false` (the default). `true` is refused with `RNL-DESTINATION-EVENTS-ORDERING-UNSUPPORTED`,
  because order needs a regional endpoint and this release does not use one. See [ordering](#ordering).

The templates for `key`, `condition` and `attributes` use the record grammar of record filters. They read the row
and nothing else: no clock, no `config`, no state and no partition. A template that reads anything else is refused
before the run starts.

The event identity reads the row version from the raw ID column `_runnel_raw_id`, one of the control columns
every connection's output carries.

Every refusal is reported together, with its JSON pointer and a registered code under `RNL-DESTINATION-EVENTS-*`,
listed in the [diagnostic reference](reference/diagnostics.md). The block is checked when the destination is
validated, and again before a run's commit. A refused block stops the run before any store access, so nothing is
committed.

In a build without the `events` feature, a destination with an events block is refused with
`RNL-DESTINATION-EVENTS-NOT-COMPILED`.

## The event

Each event is one Pub/Sub message, and the message is a CloudEvents 1.0 event in binary content mode. The payload is
the event data, and the context attributes are message attributes named `ce-` plus the attribute name, as the Google
Cloud Pub/Sub protocol binding for CloudEvents defines them. The binding is a working draft, and this release follows
its binary-mode rules.

- **Payload**: the event data, a JSON document with `event_type` (`runnel.row_written`), `table` (the committed stream
  key), `key`, `version` (the row's raw ID) and `extracted_at` (the row's extraction time). The payload does not contain
  the row itself. It does contain the key, and the key is whatever template you configured. The payload's media type is
  `application/json`.
- **Attributes**: the five CloudEvents attributes below, plus the configured attributes.
- **Ordering key**: none. This release does not send ordering keys; see [ordering](#ordering).

| Message attribute | Value |
|---|---|
| `ce-specversion` | `1.0` |
| `ce-id` | The event identity, described below. |
| `ce-source` | The block's `source`. |
| `ce-type` | `runnel.row_written` |
| `content-type` | `application/json`. In binary mode the binding maps the payload's media type to this attribute. |

No `ce-time` attribute is sent. CloudEvents makes `time` optional, and this release has no value for it that stays the
same when an event is published again. The row's extraction time is not the time the event happened, and a publication
time changes on a repeat that keeps the same `ce-id`. The extraction time is in the payload as `extracted_at`.

One complete message, for the row whose key is `42` in table `surveys`, with the `direction` attribute configured as in
the example above:

```json
{
  "ce-specversion": "1.0",
  "ce-id": "58720555b7514c73c63e37419b51508c944a27a86f3c7c58410b32cfe23d7aa6",
  "ce-source": "urn:runnel:example-org:connections:example-connection",
  "ce-type": "runnel.row_written",
  "content-type": "application/json",
  "direction": "inbound"
}
```

Its payload, shown as the decoded UTF-8 text of the message data:

```json
{"event_type":"runnel.row_written","extracted_at":"2026-11-16T10:00:00Z","key":"42","table":"surveys","version":"raw-1"}
```

Consumers deduplicate on `(ce-source, ce-id)`: two events with the same source and identity are the same event.

The `ce-id` is the SHA-256 of the table, the key and the version, each length-prefixed. The same row always
gets the same identity, so a consumer that stores the identities it has seen can ignore a repeat. The version is
the row's raw ID, which names one row written by one run. A compaction that copies a row keeps its raw ID, so the
copy has the same identity. A row written again by a later run has a new identity.

A full-refresh run writes every row again, with new raw IDs. Each such run therefore emits one event for every
row it selects, on every run. Use an incremental or deduplicating stream, or a condition, if that is not what you
want.

### Deduplicating streams publish only new rows

A stream with `write_mode: append_deduped` commits the complete merged table in every run. Its run publishes an
event only for a row whose `key` is not in the table before that run. A key that the table already held has no
event, whether its row is unchanged or was updated by the run, and a run with no new keys publishes nothing while
its entry still moves the cursor. The table before the run is the stream's view just before the run's entry, read
from the commit history. The events code reads that table once more for the comparison, so a publication can read up
to about twice the object budget. Nothing is added to the commit records and no setting turns this off.

The comparison is by the event `key`, not by the stream's primary key:

- Use a key that does not change when a row is updated. A key that reads a field that changes makes the updated row
  look new, and it gets an event.
- Rows must not share a key. Two rows with one key hide each other: the second is never new.
- A row whose key cannot be built has no key to compare. It is compared by its version, so an unchanged row is not
  counted as skipped again on every run.
- If the previous table cannot be decoded under the current schema, the entry has nothing to compare with, and its
  whole table is published once. The event ids are the same as before, so a consumer drops the repeats.

Plain `append` entries, and `overwrite` and `overwrite_deduped` entries, keep one event for every row they wrote. A
destination that sets `compact_every_runs` above 1 commits the runs between compactions as appends of their own rows,
so each such run publishes every row it wrote, updates included. The compacting run then compares with the whole
view before it, so it does not send those rows again.

## When events are published

Events are published only after a run's commit, in this order:

1. Before the run commits, the connection's event cursor is recorded if it does not exist yet, anchored at the
   newest run already in the history. If the cursor cannot be read or created, the run does not start.
2. The run commits its objects with the commit pointer.
3. If the destination declares an Iceberg table, the run's snapshot is published to the catalog. Events wait for this
   step. If it did not complete, the events stay pending, and the next successful run publishes them.
4. The events of every committed run after the cursor are published, up to and including the newest run that the
   snapshot of step 3 covers, and the cursor moves past the runs that were fully covered. A run that committed after
   that run waits for its own snapshot, so no event goes out before the rows it describes are in the catalog. A
   destination without an Iceberg table has no snapshot to wait for. With `layout: flat_parts`, its runs are covered
   once the raw copy that follows each run is complete; a pending raw copy holds the events back.

A run that fails before its commit has no history entries, so it publishes nothing. A run that failed after some of
its streams or checkpoints committed has those committed entries in the history. They are published by the next
successful run, because that run covers every entry after the cursor. A run with no new rows still writes an empty
history entry, so its publication moves the cursor past it and sends nothing.

## What an event announces

An event announces rows that a commit made visible. It does not reference a raw snapshot, and it does not name the
parts of `raw/` that hold those rows. With `layout: flat_parts`, this is what a consumer sees:

- The `raw/` folder of an `overwrite` stream holds the latest completed view of the stream. It does not hold one
  folder per run.
- While a publication runs, `raw/` trails the commit pointer. It can hold parts of two generations at once.
- A publication that catches up after a failed copy can release the events of earlier runs after `raw/` already holds
  a newer view. The events of both runs are still published, once, and the rows that an earlier event announces can
  be replaced in `raw/` by then.

Treat an event as a signal to read `raw/` again in full. The view that you read is the latest completed one, not the
view of the run that sent the event. See [Delivery guarantees](reference/delivery-guarantees.md#gcs-raw-files-and-events).

A call that a deadline cut may still have been applied. The next run finds a flat part or an Iceberg snapshot it
created and keeps it, and a Pub/Sub batch it sent is sent again with the same event ids, so a consumer that removes
repeats by `ce-id` sees each event once. A flat-parts copy of an overwrite view that a later run replaced can still
reach the store after the cut. The raw publication of the stream is pending from then until the next
publication, which probes the names the cut publication had reserved, deletes that copy (a name below the first
number of the current list) and finishes the publication; an idle run does the same. The run whose publication
was cut reports it as pending in its result and its log. A copy that arrives after that probe is not found by
it.

## Delivery and skipped rows

Delivery is at-least-once. The cursor is the object `connections/CONNECTION/event-cursor.json` in the control
store. It names the newest committed run whose every event was accepted by the topic or skipped. The cursor moves
only past runs that are covered in that way.

A row whose event cannot be built is skipped, counted, and not retried. The cursor moves past it, so one bad row
does not hold back the connection. A row is skipped for one of these reasons:

- `RNL-EVENTS-ROW-INVALID`: a template cannot be read from the row, or the row has no version.
- `RNL-EVENTS-CONDITION-INVALID`: the condition cannot be evaluated on the row, for example an ordering comparison
  of a value that is neither a number nor text. Such a row has no event. A skipped row is never retried, so a later
  fix to the condition does not send its event; only rows committed after the fix follow the corrected condition.
- `RNL-EVENTS-KEY-INVALID`: the key is missing, null, empty, longer than 1024 bytes, or not a scalar.
- `RNL-EVENTS-ATTRIBUTE-INVALID`: an attribute is not a scalar, or is longer than 1024 bytes.
- `RNL-EVENTS-MESSAGE-TOO-LARGE`: the event does not fit in one publish request.

Other failures stop the publication, and the cursor stays at the last run it fully covered:

- `RNL-EVENTS-READ-FAILED` and `RNL-EVENTS-DECODE-FAILED`: a committed object could not be read or decoded.
- `RNL-EVENTS-SCHEMA-MISMATCH`: a committed object's columns do not match the stream's current schema, so its rows
  cannot be decoded. The publication stops at the run that committed the object, and that run and every later run stay
  pending. The log names the run by `error_run_id`. Restore the schema the run committed with, and the next publication
  sends its events; or move the cursor past the run to skip them (see [cursor and repair](#cursor-and-repair)).
- `RNL-EVENTS-STREAM-REMOVED`: a pending run wrote a stream that the commit pointer no longer holds. The publication
  stops at that run, which the log names by `error_run_id`. Restore the stream to the connection, or move the cursor past
  the run to skip its events.
- `RNL-EVENTS-OBJECT-TOO-LARGE`: a committed object is larger than 64 MiB, or it decodes to more than the publication's
  memory budget of 128 MiB, or it holds more than 1,000,000 rows. The budget counts the decoded rows, so an object of a few
  megabytes can exceed it; a 4.5 MB Avro object of 11 columns is estimated to. The publication stops at that object, and
  the cursor does not move, so its events are not skipped. The log names the object by `error_object`, its SHA-256 digest.
  A retry does not help, and this release has no setting that raises the limit. The events of the connection stay pending
  until the object is smaller. Resetting the cursor past its run skips the object's events (see
  [cursor and repair](#cursor-and-repair))
- `RNL-EVENTS-PUBLISH-UNAVAILABLE`: the service stayed throttled or unavailable through the retries.
- `RNL-EVENTS-PUBLISH-REJECTED`, `RNL-EVENTS-PUBLISH-CREDENTIALS`, `RNL-EVENTS-PUBLISH-TRANSPORT` and
  `RNL-EVENTS-PUBLISH-RESPONSE-INVALID`: the call was refused, could not be authorised, could not be sent or answered,
  or was answered without the acknowledgement the call asked for.
- `RNL-EVENTS-CURSOR-UNAVAILABLE`: the control store failed to read or write the cursor. This is transient.
- `RNL-EVENTS-CURSOR-INVALID`: the cursor is missing when it is needed, unreadable, belongs to another connection,
  or names a run that the history does not hold. Nothing is published, and an operator must repair it (see
  [cursor and repair](#cursor-and-repair)).
- `RNL-EVENTS-CURSOR-POSITION-STALE`: the position in the cursor no longer matches the history. The run it names is
  not the first run after the cursor, or its object is gone, has another digest or record count, or is shorter than the
  offset. Nothing is published and the cursor stays as it is; the log names the run by `error_run_id`. Remove `position`
  from the cursor to publish the run again from its start, or move `run_id` to that run to skip its events (see
  [cursor and repair](#cursor-and-repair)).
- `RNL-EVENTS-CURSOR-CONFLICT`: another writer moved the cursor during the publication.

After every publication, the run logs one structured event on standard error, `runnel_events_publication`. It carries
`run_id`, `published` (the events the topic accepted), `skipped` and `skip_reason` (the code of the first skipped row),
`pending_runs` and `pending_rows`, `cursor_run_id` (the newest run the cursor covers after the publication, `null` at the
beginning of the history), `resumed_from` (`run_id`, `object` and `row` of the saved position the publication continued
from, or `null`; see [resuming inside a run](#resuming-inside-a-run)), `error_code`, `error_object` (the SHA-256 digest of the committed object that stopped the publication, when an object
did), `error_run_id` (the run whose committed entry stopped the publication, when a read, decode or stream lookup did),
and `operator_action`, the next step for an operator, when the publication stopped. An invalid cursor,
`RNL-EVENTS-SCHEMA-MISMATCH` and `RNL-EVENTS-STREAM-REMOVED` need repair, and nothing at or after the named run is
published until then. Any other failure heals on the next successful run, which publishes the pending events. The pending count is an upper bound, counted from the history without reading the objects,
because a row may not match the condition. The severity is `WARNING` when a row was skipped or the publication stopped,
and `INFO` otherwise. `runnel serve` forwards the event to its own log, so an alert on `skipped` or `error_code` works
for a served connection too.

While the run's Iceberg snapshot is not in the catalog, the events are not published, and the run logs the same event
with `pending` set to `true` and `reason` (the reason class of the Iceberg publication). The Iceberg publication logs
`runnel_iceberg_publication_pending` for the table, so a served connection shows both while its events wait.

A publication does a bounded amount of work, so a long backlog does not hold the run for long. It reads at most 256
committed objects, unless a single run has more, and it stops starting new runs after it has sent 50,000 events.
A run is taken whole under these limits: the budget is checked between runs. The rest stays pending for the next
publication, and a publication that stopped on a failure reads nothing after the failure. The object count does not
include the earlier table that a deduplicating entry is compared with, so a publication can read up to about twice as
many objects.

## Publishing

- A publish call sends at most 1000 messages and at most 8 MiB of request body. The size is measured in the body
  as the service receives it, so characters that JSON must escape count at their escaped size.
- A throttled answer (429) or a server error (5xx) is retried three times, with waits of 250 ms, 500 ms and 1 s.
  After the last retry the call fails with `RNL-EVENTS-PUBLISH-UNAVAILABLE`.
- A 401 is `RNL-EVENTS-PUBLISH-CREDENTIALS`. Other 4xx answers are `RNL-EVENTS-PUBLISH-REJECTED`, and they are not retried.
- A transport failure or a timeout is not retried, because the service may have accepted the call. It is
  `RNL-EVENTS-PUBLISH-TRANSPORT`, and the next publication sends the events again.
- The adapter uses the Pub/Sub scope with the runtime's application default credentials, and calls
  `pubsub.googleapis.com` over HTTPS only.

## Ordering

This release does not order events. `ordering: true` is refused when the destination is validated, with
`RNL-DESTINATION-EVENTS-ORDERING-UNSUPPORTED`, and the block is not used. The reason is that Pub/Sub gives order only
for a subscription with message ordering enabled (`enableMessageOrdering`, set by
`gcloud pubsub subscriptions create --enable-message-ordering`) and only when the publisher uses a regional endpoint.
This release calls the global endpoint, so a publisher that sent ordering keys would promise an order it cannot give.

To add ordering later, the publisher must select the regional endpoint of the topic, and the block must be accepted
only together with that change. The live behaviour of ordering keys on the global endpoint is recorded in
the events proof, for that decision. It recorded that `ordering: true` is refused at validation (`RNL-DESTINATION-EVENTS-ORDERING-UNSUPPORTED`, exit 2), and that an ordering key of 1024 bytes is accepted on an unordered subscription while 1025 bytes is refused. The full record is kept outside the repository.

## Resuming inside a run

A run can be larger than one publication finishes, and a publication can be killed. The cursor therefore records a
position inside the first run it has not covered, after every batch the topic accepted. The next publication
validates the position, skips the objects before it without reading them, skips the rows of its object that are
handled, and sends the rest once.

The position is part of cursor schema version 2:

```json
{
  "schema_version": 2,
  "connection_id": "herbarium-memos-derived",
  "run_id": "run-41",
  "pointer_generation": 17,
  "position": {"run_id": "run-42", "object": 3, "object_sha256": "9f2c...", "records": 20000, "row": 14000}
}
```

`run_id` is the newest run covered whole. `position.object` is the index of an object among the committed objects of
the run, in history order (its entries in commit order, each entry's objects in order). `position.row` is the number of
rows of that object already handled: sent, skipped or outside the delta. The digest and the record count repeat what the
history says about the object, so a position that no longer matches is refused. A cursor with no position is written as
version 1, the same as in earlier builds, and a version 1 cursor is read as before. A version 1 cursor that holds a
position is invalid.

Delivery stays at-least-once. After a kill the batch in flight may already have been accepted, so up to one batch is
sent again: at most 1,000 messages and 8 MiB. If the cursor write after a batch fails, the walk stops before the next
call, so the window does not grow. A call that failed with a transport error may have been accepted, and its batch is
sent again. The repeats have the same `ce-source` and `ce-id`.

## Cursor and repair

The cursor is `connections/CONNECTION/event-cursor.json` in the control store. Its content is a JSON object with
`schema_version` (1, or 2 while a run is partly published; see [resuming inside a run](#resuming-inside-a-run)),
`connection_id`, `run_id` (the newest run covered; absent means the beginning of the history), `pointer_generation`
and, in version 2, `position`. The publication never creates it after a commit. The preparation before a run creates it
only when it is absent.

Three operator actions repair a stuck connection. All are manual. None happens by itself.

- **Reset to a named run.** Write the cursor so that `run_id` names a run that the history holds. The next
  publication covers every committed run after that run, and nothing before it. Use this to skip a gap on purpose:
  name the newest run whose events should not be published. Leaving `run_id` out means the beginning of the history,
  so the next publication sends every committed row the connection ever wrote. Do not do that by accident.
- **Drop the position.** Write the cursor without `position` (and as version 1). The next publication sends the run
  that the position named again from its first row. Use this when `RNL-EVENTS-CURSOR-POSITION-STALE` is reported and the
  repeats are acceptable. Moving `run_id` to that run instead skips its events.
- **Delete the cursor.** The next run's preparation creates a new cursor at the newest run in the history. Every event
  of a run committed before that run, and not yet published, is then never published. Deleting the cursor can lose
  pending events. Prefer a reset to a named run.

Store failures on the cursor are transient, `RNL-EVENTS-CURSOR-UNAVAILABLE`, and the next run retries them. A cursor
that is corrupt, belongs to another connection, or names a run that the history does not hold, is
`RNL-EVENTS-CURSOR-INVALID`. Nothing is published while it stays in that state, and the run's events stay
pending until the cursor is repaired.

## Re-enabling after a gap

While the block is absent, no publication runs, so the cursor stays where it was. When the block is added back, the
next publication covers every committed run after the cursor at once. A connection that committed for a long time
without events sends its whole backlog in the first publications after the block returns. The first publication of
a connection, with no earlier cursor, starts at the newest run instead, so history from before events were
configured is never sent. To skip a gap that you do not want sent, reset the cursor to the newest run of the gap, as
described in [cursor and repair](#cursor-and-repair).

## Limits of this release

- One block applies to every stream the run selects. A per-stream block is not available.
- A run with `commit_granularity: window` publishes its events once, after its last commit.
- A deduplicating stream compares rows by the event `key`, and a destination with `compact_every_runs` above 1 publishes updates
  in the runs between compactions (see [deduplicating streams](#deduplicating-streams-publish-only-new-rows)).
- The commit history does not record the schema a run wrote under. A pending run whose schema changed after it
  committed is not decoded under its own schema: its events are refused with `RNL-EVENTS-SCHEMA-MISMATCH` (see
  [cursor and repair](#cursor-and-repair)). Keep the schema compatible across the runs that remain pending.
- An event is not a promise that its row is in the raw prefix. For an overwrite stream published as flat parts the raw
  prefix holds the newest view only (see [when events are published](#when-events-are-published)).
- `ordering: true` is refused. Events carry no ordering key, and no order is promised.
- No automatic reset exists. Deleting or moving the cursor is always an operator action.
