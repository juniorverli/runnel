//! The `--json` documents of the four `runnel repair` commands, as the tools return them under
//! `output`. Sources: `runnel/cli/src/commands/repair/report.rs` (`PlanReport::value`,
//! `CountReport::fields`, `Outcome::value`), `repair/list.rs` (`list_value`), `repair/abandon.rs`
//! and `repair/shared.rs` (`RunArguments::value`); a repair entry is `RepairEntry` in
//! `runnel/core/src/commit/repair.rs`.
//!
//! The helpers that build a schema from pairs are shared with `ops`.
//!
//! The properties are built from lists of `(name, schema)` pairs, not from one large `json!`
//! literal: that macro expands recursively for each key, and a schema this wide would pass the
//! compiler's recursion limit.
use serde_json::{Map, Value, json};

use super::{Success, counter, document, object};

/// The tools this file describes: the unit tests of `output.rs` hold it to the catalog.
#[cfg(test)]
pub(super) const NAMES: &[&str] = &["repair_plan", "repair_run", "repair_list", "repair_abandon"];

/// A JSON object of schemas from `(name, schema)` pairs.
pub(super) fn props<const N: usize>(pairs: [(&str, Value); N]) -> Value {
    let mut map = Map::new();
    for (name, schema) in pairs {
        map.insert(name.to_owned(), schema);
    }
    Value::Object(map)
}

pub(super) fn text() -> Value {
    json!({"type": "string"})
}

pub(super) fn flag() -> Value {
    json!({"type": "boolean"})
}

pub(super) fn note(mut schema: Value, description: &str) -> Value {
    schema["description"] = json!(description);
    schema
}

/// An instant as RFC 3339 text.
pub(super) fn instant() -> Value {
    note(text(), "An instant, RFC 3339 in UTC.")
}

pub(super) fn nullable_counter() -> Value {
    json!({"type": ["integer", "null"], "minimum": 0})
}

pub(super) fn nullable_text() -> Value {
    json!({"type": ["string", "null"]})
}

/// The arguments of `repair run` that a plan or a run prints, to be given back unchanged.
fn run_arguments() -> Value {
    object(
        props([
            ("pipeline", text()),
            ("stream", text()),
            ("from", instant()),
            ("to", instant()),
            ("step", note(text(), "An ISO 8601 duration.")),
            ("allow_before_start_date", flag()),
            (
                "dedup",
                note(text(), "Left out for a stream that merges by its own rule."),
            ),
            (
                "client_side_range",
                note(flag(), "Present, and true, only when the repair needs it."),
            ),
        ]),
        &[
            "pipeline",
            "stream",
            "from",
            "to",
            "step",
            "allow_before_start_date",
        ],
    )
}

fn days() -> Value {
    note(
        json!({
            "type": "array",
            "items": object(
                props([
                    ("day", note(text(), "YYYY-MM-DD.")),
                    ("objects", nullable_counter()),
                    ("rows", nullable_counter()),
                    ("source_rows", nullable_counter()),
                    ("would_write", nullable_counter()),
                    ("would_skip", nullable_counter()),
                    (
                        "flag",
                        note(nullable_text(), "`empty`, `low` or null."),
                    ),
                ]),
                &[
                    "day",
                    "objects",
                    "rows",
                    "source_rows",
                    "would_write",
                    "would_skip",
                    "flag",
                ],
            )
        }),
        "One object for each UTC day of the range, oldest first.",
    )
}

fn partitions() -> Value {
    object(
        props([
            ("known", nullable_counter()),
            (
                "parents",
                json!({"type": "array", "items": {"type": "string"}}),
            ),
            ("cursor_per_partition", flag()),
            ("asynchronous_job", flag()),
            ("windows_per_partition", counter()),
            ("requests_at_least", nullable_counter()),
            ("requests_bounded", flag()),
        ]),
        &[
            "known",
            "parents",
            "cursor_per_partition",
            "asynchronous_job",
            "windows_per_partition",
            "requests_at_least",
            "requests_bounded",
        ],
    )
}

/// What `repair plan --json` prints.
fn plan() -> Value {
    let range = object(
        props([
            ("from", instant()),
            ("to", instant()),
            ("from_basis", note(text(), "`argument` or `start_date`.")),
            ("to_basis", note(text(), "`argument` or `live_cursor`.")),
        ]),
        &["from", "to", "from_basis", "to_basis"],
    );
    let step = object(
        props([
            ("value", text()),
            (
                "basis",
                note(text(), "`argument`, `manifest` or `default`."),
            ),
        ]),
        &["value", "basis"],
    );
    let dedup = object(
        props([
            ("value", text()),
            ("basis", text()),
            (
                "primary_key",
                json!({"type": ["array", "null"], "items": {"type": "string"}}),
            ),
        ]),
        &["value", "basis", "primary_key"],
    );
    let count = object(
        props([
            ("basis", note(text(), "`metadata`, `data` or `source`.")),
            ("partition_column", nullable_text()),
            ("partition_is_cursor", flag()),
            ("partial", flag()),
            ("counted_through", nullable_text()),
        ]),
        &[
            "basis",
            "partition_column",
            "partition_is_cursor",
            "partial",
            "counted_through",
        ],
    );
    let totals = object(
        props([("objects", nullable_counter()), ("rows", counter())]),
        &["objects", "rows"],
    );
    let gaps = json!({
        "type": "array",
        "items": object(
            props([("from", instant()), ("to", instant()), ("days", counter())]),
            &["from", "to", "days"],
        )
    });
    let overlapping = json!({
        "type": "array",
        "items": object(
            props([
                ("id", text()),
                ("status", note(text(), "`open` or `complete`.")),
                ("from", instant()),
                ("to", instant()),
            ]),
            &["id", "status", "from", "to"],
        )
    });
    let warnings = json!({
        "type": "array",
        "items": object(
            props([("code", text()), ("message", text())]),
            &["code", "message"],
        )
    });
    note(
        object(
            props([
                ("pipeline_id", text()),
                (
                    "stream",
                    note(text(), "The stream's label: its name, or `namespace/name`."),
                ),
                ("range", range),
                ("start_date", instant()),
                (
                    "live_cursor",
                    note(text(), "The live cursor's committed value, as stored."),
                ),
                ("cursor_field", text()),
                ("step", step),
                ("windows", counter()),
                ("dedup", dedup),
                ("count", count),
                ("days", days()),
                ("median_rows", nullable_counter()),
                ("first_day_with_rows", nullable_text()),
                ("days_missing_before_first", nullable_counter()),
                ("rows_before_start_date", nullable_counter()),
                ("totals", totals),
                ("gaps", gaps),
                ("overlapping_repairs", overlapping),
                ("warnings", warnings),
                (
                    "repair_id",
                    note(
                        nullable_text(),
                        "The repair these arguments continue, null when a run would start a new one.",
                    ),
                ),
                ("run_arguments", run_arguments()),
                ("partitions", partitions()),
                (
                    "whole_range",
                    note(flag(), "Present, and true, only with `client_side_range`."),
                ),
            ]),
            &[
                "pipeline_id",
                "stream",
                "range",
                "start_date",
                "live_cursor",
                "cursor_field",
                "step",
                "windows",
                "dedup",
                "count",
                "days",
                "median_rows",
                "first_day_with_rows",
                "days_missing_before_first",
                "rows_before_start_date",
                "totals",
                "gaps",
                "overlapping_repairs",
                "warnings",
                "repair_id",
                "run_arguments",
            ],
        ),
        "The repair plan: the resolved range, step and deduplication, the counts for each day, the overlapping repairs, the warnings and the arguments that run it.",
    )
}

/// What `repair run --json` prints.
fn run() -> Value {
    let windows = object(
        props([
            ("committed_this_run", counter()),
            ("committed_total", counter()),
            ("total", counter()),
            ("remaining", counter()),
        ]),
        &[
            "committed_this_run",
            "committed_total",
            "total",
            "remaining",
        ],
    );
    let rows = object(
        props([
            ("written", counter()),
            ("skipped_existing", counter()),
            ("skipped_unchanged", counter()),
            ("outside_range", counter()),
            ("existing_without_key", counter()),
            ("removed", counter()),
        ]),
        &[
            "written",
            "skipped_existing",
            "skipped_unchanged",
            "outside_range",
            "existing_without_key",
            "removed",
        ],
    );
    note(
        object(
            props([
                ("repair_id", nullable_text()),
                (
                    "repair_status",
                    note(text(), "`open` or `complete`, after the run."),
                ),
                (
                    "ran",
                    note(
                        flag(),
                        "False when the repair was already complete and nothing ran.",
                    ),
                ),
                ("run_id", nullable_text()),
                (
                    "run_state",
                    note(
                        nullable_text(),
                        "`succeeded`, `failed`, `cancelled` or `unknown`; null when nothing ran.",
                    ),
                ),
                ("error_code", nullable_text()),
                (
                    "stopped_by",
                    note(
                        nullable_text(),
                        "`range_end`, `deadline`, `window_limit`, `yield`, `failure` or `cancelled`.",
                    ),
                ),
                (
                    "range",
                    object(
                        props([("from", instant()), ("to", instant())]),
                        &["from", "to"],
                    ),
                ),
                ("dedup", text()),
                ("step", text()),
                ("done_through", instant()),
                ("windows", windows),
                ("rows", rows),
                (
                    "checkpoint_outputs",
                    json!({"type": "array", "items": {"type": "object"}}),
                ),
                (
                    "run_record",
                    note(
                        nullable_text(),
                        "The address of the run record, null when the destination keeps none.",
                    ),
                ),
                ("publication_warnings", json!({"type": "array"})),
                (
                    "run_arguments",
                    json!({
                        "description": "The arguments that continue the repair; null when it is complete.",
                        "anyOf": [run_arguments(), {"type": "null"}]
                    }),
                ),
                ("runs", note(counter(), "The runs this call made.")),
            ]),
            &[
                "repair_id",
                "repair_status",
                "ran",
                "run_id",
                "run_state",
                "error_code",
                "stopped_by",
                "range",
                "dedup",
                "step",
                "done_through",
                "windows",
                "rows",
                "checkpoint_outputs",
                "run_record",
                "publication_warnings",
                "run_arguments",
                "runs",
            ],
        ),
        "The outcome of the call: the repair, how far it got, what the windows of this call wrote, and the arguments that continue it.",
    )
}

/// One repair of `repair list --json`.
fn entry() -> Value {
    let counts = object(
        props([
            ("rows_written", counter()),
            ("rows_skipped_existing", counter()),
            ("rows_skipped_unchanged", counter()),
            ("rows_outside_range", counter()),
            ("existing_rows_without_key", counter()),
            ("rows_removed", counter()),
        ]),
        &[
            "rows_written",
            "rows_skipped_existing",
            "rows_skipped_unchanged",
            "rows_outside_range",
            "existing_rows_without_key",
        ],
    );
    object(
        props([
            ("schema_version", counter()),
            ("id", text()),
            ("stream", text()),
            ("from", instant()),
            ("to", instant()),
            ("dedup", text()),
            ("cursor_identity", json!({"type": "object"})),
            (
                "output_identity",
                object(
                    props([("schema", text()), ("format", text())]),
                    &["schema", "format"],
                ),
            ),
            ("status", note(text(), "`open` or `complete`.")),
            ("done_through", instant()),
            ("windows_committed", counter()),
            ("last_step", text()),
            ("counts", counts),
            ("runs", counter()),
            ("created_at", instant()),
            ("updated_at", instant()),
            ("completed_at", nullable_text()),
            ("windows_total", nullable_counter()),
            ("active", flag()),
        ]),
        &[
            "schema_version",
            "id",
            "stream",
            "from",
            "to",
            "dedup",
            "cursor_identity",
            "output_identity",
            "status",
            "done_through",
            "windows_committed",
            "last_step",
            "counts",
            "runs",
            "created_at",
            "updated_at",
            "completed_at",
            "windows_total",
            "active",
        ],
    )
}

/// What `repair list --json` prints.
fn list() -> Value {
    note(
        object(
            props([
                ("pipeline_id", text()),
                (
                    "active_repair_id",
                    note(nullable_text(), "The repair whose run holds the lease now."),
                ),
                ("repairs", json!({"type": "array", "items": entry()})),
            ]),
            &["pipeline_id", "active_repair_id", "repairs"],
        ),
        "The open and complete repairs of the pipeline, each with its range and progress.",
    )
}

/// What `repair abandon --json` prints.
fn abandon() -> Value {
    note(
        object(
            props([
                ("repair_id", text()),
                ("previous_status", note(text(), "`open` or `complete`.")),
                ("done_through", instant()),
                ("windows_committed", counter()),
                ("rows_written", counter()),
                ("superseded_deleted", counter()),
                ("orphan_parts_deleted", counter()),
                ("cleanup_failed", counter()),
                (
                    "run_id",
                    note(
                        json!({"type": "null"}),
                        "Always null: an abandon is not a run.",
                    ),
                ),
            ]),
            &[
                "repair_id",
                "previous_status",
                "done_through",
                "windows_committed",
                "rows_written",
                "superseded_deleted",
                "orphan_parts_deleted",
                "cleanup_failed",
                "run_id",
            ],
        ),
        "What the abandoned repair held when it ended, and what its cleanup deleted.",
    )
}

pub(super) fn success(name: &str) -> Option<Success> {
    Some(document(match name {
        "repair_plan" => plan(),
        "repair_run" => run(),
        "repair_list" => list(),
        "repair_abandon" => abandon(),
        _ => return None,
    }))
}
