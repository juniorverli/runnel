//! The documents the `runnel-ops` commands print, as the tools return them under `output`.
//! Sources, all under `runnel/ops/src/commands/`: `attachments.rs` (`InventoryReport`,
//! `SyncReport`), `export.rs` (`export_to_jsonl`), `flat_parts.rs`, `gc.rs` and `gc/local.rs`,
//! `history.rs` (`HistoryAuditReport`, `RunIndexReport` and `CollectReport` of
//! `runnel/core/src/commit/`), `migrate.rs` (`report_value`, `outcome_value`) and
//! `repartition.rs`. The properties are built from lists of pairs: see `repair.rs`.
use serde_json::{Value, json};

use super::repair::{flag, instant, note, nullable_counter, nullable_text, props, text};
use super::{Success, counter, document, keys, object};

/// The tools this file describes: the unit tests of `output.rs` hold it to the catalog.
#[cfg(test)]
pub(super) const NAMES: &[&str] = &[
    "ops_attachments_inventory",
    "ops_attachments_sync",
    "ops_export",
    "ops_flat_parts",
    "ops_gc",
    "ops_history_audit",
    "ops_history_index",
    "ops_migrate",
    "ops_repartition_plan",
    "ops_repartition_apply",
];

fn list_of(items: Value) -> Value {
    json!({"type": "array", "items": items})
}

fn strings() -> Value {
    list_of(text())
}

fn provenance() -> Value {
    object(
        props([
            ("pointer_generation", counter()),
            ("stream", text()),
            ("object_path", text()),
            ("object_generation", counter()),
            ("object_sha256", text()),
            ("object_bytes", counter()),
            ("row", counter()),
        ]),
        &[
            "pointer_generation",
            "stream",
            "object_path",
            "object_generation",
            "object_sha256",
            "object_bytes",
            "row",
        ],
    )
}

/// `runnel-ops attachments inventory`: `InventoryReport`.
fn inventory() -> Value {
    let item = object(
        props([
            ("identity", text()),
            ("expected_bytes", nullable_counter()),
            ("observed_version_hash", nullable_text()),
            ("provenance", provenance()),
            ("item_index", counter()),
            ("pending", strings()),
        ]),
        &["identity", "provenance", "item_index", "pending"],
    );
    let item = note(
        item,
        "An item also carries a key that says whether the version of its object was checked.",
    );
    let parent = object(
        props([
            ("parent_identity", text()),
            ("provenance", provenance()),
            ("declared_count", nullable_counter()),
            ("observed_count", nullable_counter()),
            ("pending", strings()),
            ("items", list_of(item)),
        ]),
        &[
            "parent_identity",
            "provenance",
            "declared_count",
            "observed_count",
            "pending",
            "items",
        ],
    );
    note(
        object(
            props([
                ("pointer_generation", counter()),
                ("input_objects", counter()),
                ("input_bytes", counter()),
                ("rows", counter()),
                (
                    "inventory_complete",
                    note(
                        flag(),
                        "A check of the observed metadata only, not of provider coverage.",
                    ),
                ),
                ("provider_coverage_unverified", flag()),
                ("binary_files_copied", flag()),
                ("duplicate_parents", counter()),
                ("parents", list_of(parent)),
            ]),
            &[
                "pointer_generation",
                "input_objects",
                "input_bytes",
                "rows",
                "inventory_complete",
                "provider_coverage_unverified",
                "binary_files_copied",
                "duplicate_parents",
                "parents",
            ],
        ),
        "The attachment inventory of one pinned stream: what the committed rows name, with the checks that did not pass for each parent and item.",
    )
}

/// `runnel-ops attachments sync`: `SyncReport`.
fn sync() -> Value {
    note(
        object(
            props([
                ("attempt", text()),
                ("source_pointer_generation", counter()),
                ("observed_parents", counter()),
                ("observed_items", counter()),
                ("copied", counter()),
                ("reused", counter()),
                ("pending_items", counter()),
                ("parent_gaps", counter()),
                ("reserved_bytes", counter()),
                ("inventory_complete", flag()),
                ("provider_coverage_unverified", flag()),
                ("backup_complete", flag()),
            ]),
            &[
                "attempt",
                "source_pointer_generation",
                "observed_parents",
                "observed_items",
                "copied",
                "reused",
                "pending_items",
                "parent_gaps",
                "reserved_bytes",
                "inventory_complete",
                "provider_coverage_unverified",
                "backup_complete",
            ],
        ),
        "What one attachment copy did: how many items it copied and reused, and what is still pending.",
    )
}

/// `runnel-ops export --jsonl`: one record on each line of standard output. The tool returns a
/// text of several lines as a string, one line as the record's object, and no line as no `output`.
fn export() -> Value {
    json!({
        "type": ["string", "object"],
        "description": "The records as JSON Lines, one record on each line. A single record is its object, and no record leaves `output` out."
    })
}

/// `runnel-ops flat-parts`: the report of each stream.
fn flat_parts() -> Value {
    let outcome = object(
        props([
            (
                "status",
                note(
                    text(),
                    "`published`, `already_published`, `stale` or `pending`.",
                ),
            ),
            ("copied", counter()),
            ("reused", counter()),
            ("retired", counter()),
            ("code", text()),
        ]),
        &["status"],
    );
    let stream = object(
        props([
            ("stream", text()),
            ("outcome", outcome),
            (
                "pruned",
                note(
                    json!({"type": ["integer", "object", "null"]}),
                    "The count of names deleted with `prune`, an object with a `code` when it failed, null without `prune`.",
                ),
            ),
            (
                "compacted",
                note(
                    json!({"type": ["array", "object", "null"]}),
                    "The days merged with `compact`, an object with a `code` when it failed, null without `compact`.",
                ),
            ),
        ]),
        &["stream", "outcome", "pruned", "compacted"],
    );
    note(
        object(props([("streams", list_of(stream))]), &["streams"]),
        "The publication of the flat parts of each stream.",
    )
}

fn staged() -> Value {
    list_of(object(
        props([
            ("path", text()),
            ("generation", counter()),
            ("updated_at", instant()),
        ]),
        &["path", "generation", "updated_at"],
    ))
}

fn local_files() -> Value {
    list_of(object(
        props([
            ("path", text()),
            ("bytes", counter()),
            ("modified", instant()),
        ]),
        &["path", "bytes", "modified"],
    ))
}

fn stopped() -> Value {
    note(
        nullable_text(),
        "The code of the reason a deletion stopped early, null when it did not.",
    )
}

/// `runnel-ops gc`: the report of a Cloud Storage destination, or of a local one.
fn gc() -> Value {
    let files = |items: Value| {
        object(
            props([
                ("listed", counter()),
                ("found", items.clone()),
                ("deleted", items.clone()),
                ("skipped", items.clone()),
                ("failed", items.clone()),
                ("not_attempted", items),
                ("stopped", stopped()),
            ]),
            &[
                "listed",
                "found",
                "deleted",
                "skipped",
                "failed",
                "not_attempted",
            ],
        )
    };
    let staging = object(
        props([
            ("listed", counter()),
            ("found", staged()),
            ("deleted", staged()),
            ("skipped", staged()),
            ("failed", staged()),
            ("not_attempted", staged()),
            ("stopped", stopped()),
        ]),
        &[
            "listed",
            "found",
            "deleted",
            "skipped",
            "failed",
            "not_attempted",
        ],
    );
    let mut report = object(
        props([
            (
                "bucket",
                note(text(), "A Cloud Storage destination: its bucket."),
            ),
            ("found", staged()),
            ("deleted", staged()),
            ("skipped", staged()),
            ("failed", staged()),
            ("not_attempted", staged()),
            ("stopped", stopped()),
            ("stopped_progress", json!({"type": ["object", "null"]})),
            ("path", note(text(), "A local destination: its directory.")),
            ("staging", staging),
            (
                "files",
                note(
                    json!({"anyOf": [files(staged()), files(local_files()), {"type": "null"}]}),
                    "The raw files collected with `files`, null without it.",
                ),
            ),
        ]),
        &[],
    );
    report["anyOf"] = json!([
        {"required": ["bucket", "found"]},
        {"required": ["path", "staging"]}
    ]);
    note(
        report,
        "The staged objects that no committed state references: found, deleted, skipped, failed and not attempted. A Cloud Storage destination lists them at the top, a local one under `staging`.",
    )
}

/// `runnel-ops history audit`: `HistoryAuditReport`.
fn history_audit() -> Value {
    note(
        object(
            props([
                ("pointer_generation", counter()),
                ("pointer_schema_version", counter()),
                ("head_sequence", nullable_counter()),
                ("segments_verified", counter()),
                ("history_entries", counter()),
                ("terminal_outcomes", counter()),
                ("state_reset_audits", counter()),
                ("elapsed_ms", counter()),
            ]),
            &[
                "pointer_generation",
                "pointer_schema_version",
                "head_sequence",
                "segments_verified",
                "history_entries",
                "terminal_outcomes",
                "state_reset_audits",
                "elapsed_ms",
            ],
        ),
        "What the audit verified: the pointer and every archive segment of the chain.",
    )
}

/// `runnel-ops history index`: `RunIndexReport` for a build or a removal, `CollectReport` with
/// `collect`.
fn history_index() -> Value {
    note(
        object(
            props([
                ("pointer_generation", counter()),
                ("pointer_schema_version", counter()),
                (
                    "status",
                    note(
                        text(),
                        "Without `collect`: `indexed`, `current`, `not_archived`, `removed` or `not_indexed`.",
                    ),
                ),
                ("head_sequence", nullable_counter()),
                ("covers_through_sequence", nullable_counter()),
                ("segments_verified", counter()),
                ("elapsed_ms", counter()),
                (
                    "applied",
                    note(flag(), "With `collect`: whether objects were deleted."),
                ),
                ("reachable_objects", counter()),
                ("reachable_bytes", counter()),
                ("listed_objects", counter()),
                ("listed_bytes", counter()),
                ("unrecognized_objects", counter()),
                ("too_young_objects", counter()),
                ("too_young_bytes", counter()),
                ("eligible_objects", counter()),
                ("eligible_bytes", counter()),
                ("deleted_objects", counter()),
                ("deleted_bytes", counter()),
                ("skipped_objects", counter()),
                ("failed_objects", counter()),
                ("remaining_objects", counter()),
                ("reference_changes", counter()),
                ("stopped", json!({"type": ["object", "null"]})),
            ]),
            &["pointer_generation", "pointer_schema_version"],
        ),
        "What the run index of the pipeline's history was made to be, or, with `collect`, what its unreachable objects are.",
    )
}

/// `runnel-ops migrate`: `outcome_value`.
fn migrate() -> Value {
    let step = object(
        props([
            ("from", counter()),
            ("to", counter()),
            (
                "streams",
                list_of(object(
                    props([
                        ("stream", text()),
                        ("already_current", flag()),
                        ("parts", counter()),
                        ("records", counter()),
                        ("bytes", counter()),
                        ("parts_rewritten", counter()),
                        ("parts_deleted", counter()),
                        ("parts_kept", counter()),
                        ("table", text()),
                        ("missing", flag()),
                        (
                            "renamed",
                            list_of(object(
                                props([("from", text()), ("to", text())]),
                                &["from", "to"],
                            )),
                        ),
                        ("identity", text()),
                    ]),
                    &["stream"],
                )),
            ),
            (
                "parts_settled",
                note(
                    counter(),
                    "Present only when an earlier attempt left superseded parts and this one deleted them.",
                ),
            ),
        ]),
        &["from", "to", "streams"],
    );
    let stage = object(
        props([
            ("tool", text()),
            ("stage", text()),
            ("table", nullable_text()),
            ("pipeline_id", text()),
            (
                "status",
                note(
                    text(),
                    "The same words as the pipeline's own, or `skipped`.",
                ),
            ),
            ("from_version", nullable_counter()),
            ("to_version", counter()),
            ("mode", text()),
            ("steps", list_of(step.clone())),
            ("steps_remaining", counter()),
            (
                "code",
                note(text(), "A skipped stage: why no step applies."),
            ),
        ]),
        &["tool", "stage", "status"],
    );
    note(
        object(
            props([
                (
                    "status",
                    note(text(), "`new`, `current`, `planned` or `migrated`."),
                ),
                ("from_version", nullable_counter()),
                ("to_version", counter()),
                (
                    "mode",
                    note(
                        text(),
                        "How the destination was moved: `objects`, `tables`, `version_only` or `none`.",
                    ),
                ),
                ("steps", list_of(step)),
                (
                    "steps_remaining",
                    note(counter(), "Steps a dry run did not report."),
                ),
                ("stages", list_of(stage)),
            ]),
            &[
                "status",
                "from_version",
                "to_version",
                "mode",
                "steps",
                "steps_remaining",
                "stages",
            ],
        ),
        "What the migration did or, with `dry_run`, would do: the steps of the pipeline's own destination, then one report for each stage.",
    )
}

/// `runnel-ops repartition plan`.
fn repartition_plan() -> Value {
    note(
        object(
            props([
                ("status", note(text(), "`planned`.")),
                ("input_objects", counter()),
                ("input_bytes", counter()),
                ("records", counter()),
            ]),
            &["status", "input_objects", "input_bytes", "records"],
        ),
        "The plan that was saved: the committed parts it would read.",
    )
}

/// `runnel-ops repartition apply`.
fn repartition_apply() -> Value {
    note(
        object(
            props([
                ("status", note(text(), "`succeeded` or `reused`.")),
                ("input_objects", counter()),
                ("output_objects", nullable_counter()),
                ("records", nullable_counter()),
            ]),
            &["status"],
        ),
        "What the repartition published; a repartition that was already published has only `status`.",
    )
}

pub(super) fn success(name: &str) -> Option<Success> {
    Some(match name {
        "ops_attachments_inventory" => document(inventory()),
        "ops_attachments_sync" => document(sync()),
        "ops_export" => keys(vec![("output", export())], &[]),
        "ops_flat_parts" => document(flat_parts()),
        "ops_gc" => document(gc()),
        "ops_history_audit" => document(history_audit()),
        "ops_history_index" => document(history_index()),
        "ops_migrate" => document(migrate()),
        "ops_repartition_plan" => document(repartition_plan()),
        "ops_repartition_apply" => document(repartition_apply()),
        _ => return None,
    })
}
