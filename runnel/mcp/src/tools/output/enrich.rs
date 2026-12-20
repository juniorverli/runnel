//! The results of the `runnel-enrich` tools. Each shape is written from the serializer of its
//! command in `enrich/cli/src/`, and describes what the command prints with `--json` when it
//! succeeds.
//!
//! - `enrich_run`: `run.rs` (`add_totals`, `print_waiting`), `limit_result.rs` and the run result
//!   of `common/runtime/src/result.rs`;
//! - `enrich_validate`: `validate.rs` (`report_value`), after the report of `runnel validate`;
//! - `enrich_describe`: `describe.rs` (`stage_value`), `cost.rs` and `limits.rs`;
//! - `enrich_plan`: `plan.rs` (`report`, `table_value`);
//! - `enrich_status`: `status.rs`;
//! - `enrich_cache_prune`: `cache_prune.rs`;
//! - the three taxonomy commands: `taxonomy/propose.rs`, `approve.rs` and `drift.rs`.
use serde_json::{Value, json};

use super::repair::props;
use super::{Success, counter, document, object};

/// The tools this file describes: the unit tests of `output.rs` hold it to the catalog.
#[cfg(test)]
pub(super) const NAMES: &[&str] = &[
    "enrich_run",
    "enrich_validate",
    "enrich_describe",
    "enrich_plan",
    "enrich_status",
    "enrich_cache_prune",
    "enrich_taxonomy_propose",
    "enrich_taxonomy_approve",
    "enrich_taxonomy_drift",
];

fn string() -> Value {
    json!({"type": "string"})
}

fn nullable_string() -> Value {
    json!({"type": ["string", "null"]})
}

fn nullable_counter() -> Value {
    json!({"type": ["integer", "null"], "minimum": 0})
}

fn number() -> Value {
    json!({"type": "number", "minimum": 0})
}

fn boolean() -> Value {
    json!({"type": "boolean"})
}

/// A diagnostic as a validation report lists it in `warnings`: `code`, `document`, `path` and
/// `message`, with a `detail` and a `hint` when there are any.
pub(super) fn diagnostic() -> Value {
    object(
        json!({
            "code": string(),
            "document": string(),
            "path": string(),
            "message": string(),
            "detail": string(),
            "hint": string()
        }),
        &["code"],
    )
}

/// The report of the documents that `validate` prints, which `runnel-transform validate` and
/// `runnel-enrich validate` carry before their own key: what was read, its digests and how many
/// streams are selected. `extra` is the object of the tool's own properties and `required` its
/// own required keys. The names the report keeps for older documents are not listed here: the
/// shape is open.
pub(super) fn validation_report(extra: Value, required: &[&str]) -> Value {
    let mut properties = json!({
        "source_type": {"type": "string", "description": "The type of the Source."},
        "source_sha256": string(),
        "source_semantic_sha256": string(),
        "pipeline_sha256": string(),
        "pipeline_semantic_sha256": string(),
        "destination_sha256": string(),
        "destination_semantic_sha256": string(),
        "cursor_definition_sha256": string(),
        "selected_streams": counter(),
        "ignored_streams": object(
            json!({
                "count": counter(),
                "streams": {"type": "array", "items": object(
                    json!({
                        "kind": string(),
                        "name": string(),
                        "custom_component": string(),
                        "path": string(),
                        "code": string(),
                        "cause": string()
                    }),
                    &["kind", "name", "path", "code", "cause"],
                )}
            }),
            &["count", "streams"],
        ),
        "warnings": {"type": "array", "items": diagnostic()}
    });
    if let (Some(base), Some(more)) = (properties.as_object_mut(), extra.as_object()) {
        base.extend(more.clone());
    }
    let mut needed = vec![
        "source_type",
        "source_sha256",
        "pipeline_sha256",
        "destination_sha256",
        "selected_streams",
        "ignored_streams",
    ];
    needed.extend_from_slice(required);
    object(properties, &needed)
}

/// The rate of one price list, per million tokens: `OperationCost::to_json` in `cost.rs`.
fn rate() -> Value {
    object(
        json!({
            "input_text_per_million": number(),
            "input_audio_per_million": number(),
            "output_per_million": number()
        }),
        &[
            "input_text_per_million",
            "input_audio_per_million",
            "output_per_million",
        ],
    )
}

/// The cost line of one operation: `OperationCost::to_json` in `cost.rs`.
fn cost() -> Value {
    json!({
        "type": "object",
        "description": "The price per million tokens that applies to the operation's model, online and batch apart; `null` for a mode without a declared price.",
        "properties": {
            "model": string(),
            "model_overridden": boolean(),
            "mode": string(),
            "online": {"oneOf": [rate(), {"type": "null"}]},
            "batch": {"oneOf": [rate(), {"type": "null"}]},
            "price_source": nullable_string()
        },
        "required": ["model", "model_overridden", "mode", "online", "batch", "price_source"]
    })
}

/// The skip counts of a plan or a run: `Skips::to_json` in `plans.rs`.
fn skipped_reasons() -> Value {
    object(
        json!({
            "not_in_population": counter(),
            "too_old": counter(),
            "media_too_small": counter(),
            "media_too_large": counter(),
            "status": counter(),
            "no_file": counter(),
            "skip_list": counter(),
            "over_run_cap": counter()
        }),
        &[
            "not_in_population",
            "too_old",
            "media_too_small",
            "media_too_large",
            "status",
            "no_file",
            "skip_list",
            "over_run_cap",
        ],
    )
}

/// What `runnel-enrich run --json` prints when it exits `0`: a run that succeeded, one that ended
/// waiting for a taxonomy or for its batch jobs, and one a token total stopped (`limit_reached`).
fn run() -> Value {
    let output = object(
        json!({
            "stream": string(),
            "uri": string(),
            "generation": counter(),
            "sha256": string(),
            "bytes": counter(),
            "records": counter()
        }),
        &["stream", "uri", "generation", "sha256", "bytes", "records"],
    );
    // A long list of keys is built from pairs: one `json!` literal this wide, with a nested one
    // in it, comes near the recursion limit of the macro.
    let mut shape = object(
        props([
            ("run_id", string()),
            (
                "status",
                json!({"type": "string", "description": "`succeeded`, `waiting_for_taxonomy`, `waiting_for_batch` or `limit_reached`."}),
            ),
            (
                "reused",
                json!({"type": "boolean", "description": "The result of an earlier run with the same idempotency key."}),
            ),
            ("run_record", nullable_string()),
            ("outputs", json!({"type": "array", "items": output})),
            ("error_code", nullable_string()),
            ("idempotency_key", string()),
            ("idle", boolean()),
            ("runs", counter()),
            (
                "published",
                json!({"description": "With `limit_reached`, false: nothing was published. With an idle run, what earlier runs left pending."}),
            ),
            (
                "waiting_operations",
                json!({"type": "array", "items": string()}),
            ),
            (
                "batch",
                object(
                    props([
                        ("open_jobs", counter()),
                        ("queued_calls", counter()),
                        ("submitted_job", json!({})),
                    ]),
                    &["open_jobs", "queued_calls"],
                ),
            ),
            (
                "limit",
                object(
                    props([
                        ("level", string()),
                        ("key", string()),
                        ("used", counter()),
                        ("limit", counter()),
                        ("remaining", counter()),
                        ("needed", counter()),
                        ("period", nullable_string()),
                        ("reached", boolean()),
                        ("items_done", counter()),
                        ("items_remaining", counter()),
                        ("ledger", string()),
                    ]),
                    &[
                        "level",
                        "key",
                        "used",
                        "limit",
                        "remaining",
                        "needed",
                        "period",
                        "reached",
                        "items_done",
                        "items_remaining",
                    ],
                ),
            ),
            ("provider_calls", counter()),
            ("cache_hits", counter()),
            ("cost_usd", number()),
            ("skipped", counter()),
            ("skipped_reasons", skipped_reasons()),
            ("items", counter()),
            ("input_tokens", counter()),
            ("output_tokens", counter()),
        ]),
        &[
            "run_id",
            "status",
            "reused",
            "outputs",
            "provider_calls",
            "cache_hits",
            "cost_usd",
            "skipped",
            "skipped_reasons",
            "items",
            "input_tokens",
            "output_tokens",
        ],
    );
    shape["description"] =
        json!("The result of the run: its id, its status, what it committed and what it spent.");
    shape
}

/// What `runnel-enrich validate --json` prints: the report of the documents and the `enrich` key.
fn validate() -> Value {
    validation_report(
        json!({
            "enrich": object(
                json!({
                    "stream": string(),
                    "model": string(),
                    "outputs": {"type": "array", "items": object(
                        json!({
                            "table": string(),
                            "digest": string(),
                            "operations": {"type": "array", "items": object(
                                json!({"name": string(), "kind": string(), "digest": string()}),
                                &["name", "kind", "digest"],
                            )}
                        }),
                        &["table", "digest", "operations"],
                    )}
                }),
                &["stream", "model", "outputs"],
            )
        }),
        &["enrich"],
    )
}

/// The three token limits: `View::to_json` in `limits.rs`.
fn limits() -> Value {
    object(
        json!({
            "call": object(
                json!({
                    "max_input_tokens_per_item": nullable_counter(),
                    "max_output_tokens_per_item": counter()
                }),
                &["max_input_tokens_per_item", "max_output_tokens_per_item"],
            ),
            "pipeline": object(
                json!({
                    "key": string(),
                    "max_tokens": nullable_counter(),
                    "period": nullable_string(),
                    "used": nullable_counter(),
                    "remaining": nullable_counter(),
                    "used_usd": number()
                }),
                &["key", "max_tokens", "period", "used", "remaining"],
            ),
            "global": {
                "type": ["object", "null"],
                "properties": {
                    "key": string(),
                    "limit": counter(),
                    "period": nullable_string(),
                    "ledger": string(),
                    "used": nullable_counter(),
                    "remaining": nullable_counter()
                },
                "required": ["key", "limit", "period", "ledger", "used", "remaining"]
            }
        }),
        &["call", "pipeline", "global"],
    )
}

/// What `runnel-enrich describe --json` prints: `describe_value` in `describe.rs`.
fn describe() -> Value {
    let operation = object(
        json!({
            "name": string(),
            "kind": string(),
            "reads": {"type": "string", "description": "What the operation reads: `audio`, `input.<column>` or `operation.<name>`."},
            "model": string(),
            "cost": cost(),
            "prompt": nullable_string(),
            "instructions": {"type": ["array", "null"], "items": string()}
        }),
        &[
            "name",
            "kind",
            "reads",
            "model",
            "cost",
            "prompt",
            "instructions",
        ],
    );
    let output = object(
        json!({
            "table": string(),
            "pipeline_id": string(),
            "primary_key": {"type": "array", "items": string()},
            "order_by": nullable_string(),
            "operations": {"type": "array", "items": operation},
            "schema": {"type": "object", "description": "The complete schema of the output table."}
        }),
        &[
            "table",
            "pipeline_id",
            "primary_key",
            "operations",
            "schema",
        ],
    );
    let stage = object(
        json!({
            "id": string(),
            "input": object(json!({"stream": string()}), &["stream"]),
            "mode": string(),
            "audio": {"type": "object"},
            "model": object(
                json!({
                    "provider": string(),
                    "project": string(),
                    "location": string(),
                    "name": string(),
                    "thinking_budget": {},
                    "pricing": {
                        "type": ["object", "null"],
                        "properties": {
                            "input_text": number(),
                            "input_audio": number(),
                            "output": number()
                        }
                    }
                }),
                &["provider", "name", "pricing"],
            ),
            "limits": limits(),
            "outputs": {"type": "array", "items": output}
        }),
        &["id", "input", "mode", "model", "limits", "outputs"],
    );
    let mut shape = object(
        json!({
            "schema_version": {"const": 1},
            "tool": string(),
            "stages": {"type": "array", "items": stage}
        }),
        &["schema_version", "tool", "stages"],
    );
    shape["description"] =
        json!("What each Runnel Enrich stage reads, calls and writes, and its token limits.");
    shape
}

/// What `runnel-enrich plan --json` prints: `report` and `table_value` in `plan.rs`. A pipeline
/// with no new input rows prints a shorter document with a `note`, so only the keys both forms
/// carry are required.
fn plan() -> Value {
    let operation = object(
        json!({
            "operation": string(),
            "model": nullable_string(),
            "cost": {"oneOf": [cost(), {"type": "null"}]},
            "calls": counter(),
            "cache_hits": counter(),
            "input_tokens": counter(),
            "audio_tokens": counter(),
            "max_output_tokens": counter(),
            "usd": number(),
            "units": {"type": "array", "items": object(
                json!({"field": string(), "cached": counter(), "missing": counter()}),
                &["field", "cached", "missing"],
            )}
        }),
        &[
            "operation",
            "model",
            "cost",
            "calls",
            "cache_hits",
            "input_tokens",
            "audio_tokens",
            "max_output_tokens",
            "usd",
            "units",
        ],
    );
    let table = object(
        json!({
            "table": string(),
            "items": counter(),
            "skipped": counter(),
            "skipped_reasons": skipped_reasons(),
            "items_skipped_too_large": counter(),
            "calls": counter(),
            "cache_hits": counter(),
            "operations": {"type": "array", "items": operation}
        }),
        &[
            "table",
            "items",
            "skipped",
            "skipped_reasons",
            "calls",
            "cache_hits",
            "operations",
        ],
    );
    let mut shape = object(
        json!({
            "pipeline": string(),
            "items": counter(),
            "skipped": counter(),
            "skipped_reasons": skipped_reasons(),
            "calls": counter(),
            "cache_hits": counter(),
            "input_tokens": counter(),
            "max_output_tokens": counter(),
            "estimated_tokens": counter(),
            "estimated_usd": number(),
            "count_token_calls": counter(),
            "max_tokens": nullable_counter(),
            "period": nullable_string(),
            "over_max_tokens": boolean(),
            "max_items_per_run": counter(),
            "input_items": counter(),
            "over_max_items_per_run": boolean(),
            "max_calls_per_run": nullable_counter(),
            "over_max_calls_per_run": boolean(),
            "note": string(),
            "tables": {"type": "array", "items": table}
        }),
        &[
            "pipeline",
            "items",
            "skipped",
            "skipped_reasons",
            "calls",
            "cache_hits",
            "estimated_tokens",
            "estimated_usd",
            "max_tokens",
            "max_items_per_run",
            "input_items",
            "over_max_items_per_run",
            "max_calls_per_run",
            "tables",
        ],
    );
    shape["description"] = json!(
        "The estimate of a run: items, model calls, tokens and cost, in all and for each table and operation."
    );
    shape
}

/// What `runnel-enrich status --json` prints: `status.rs`.
fn status() -> Value {
    let job = object(
        json!({
            "id": string(),
            "table": string(),
            "model": string(),
            "phase": {"type": "string", "description": "`created`, `open`, `succeeded` or `failed`."},
            "attempt": counter(),
            "calls": counter(),
            "created_at": string(),
            "finished_at": nullable_string(),
            "error": nullable_string(),
            "estimated_tokens": counter(),
            "reserved_in": nullable_string(),
            "accounted": boolean()
        }),
        &[
            "id",
            "table",
            "model",
            "phase",
            "attempt",
            "calls",
            "created_at",
            "estimated_tokens",
            "accounted",
        ],
    );
    let reservation = object(
        json!({
            "entry": string(),
            "kind": {"type": "string", "description": "`batch_job` or `run`."},
            "reserved": counter(),
            "used": counter()
        }),
        &["entry", "kind", "reserved", "used"],
    );
    let mut shape = object(
        json!({
            "schema_version": {"const": 1},
            "tool": string(),
            "stage": string(),
            "mode": string(),
            "observed_at": string(),
            "limits": limits(),
            "batch": {
                "type": ["object", "null"],
                "description": "The batch settings and state; `null` for a stage that is not in batch mode.",
                "properties": {
                    "open_jobs": counter(),
                    "max_open_jobs": counter(),
                    "last_poll_at": nullable_string(),
                    "next_poll_after": nullable_string(),
                    "last_submit_at": nullable_string(),
                    "next_submit_after": nullable_string(),
                    "waiting_since": nullable_string(),
                    "failed_calls": counter()
                },
                "required": ["open_jobs", "max_open_jobs", "failed_calls"]
            },
            "jobs": {"type": "array", "items": job},
            "reservations": {
                "type": ["array", "null"],
                "description": "The holds of the installation's ledger; `null` when no installation total is set.",
                "items": reservation
            }
        }),
        &[
            "schema_version",
            "tool",
            "stage",
            "mode",
            "observed_at",
            "limits",
            "batch",
            "jobs",
            "reservations",
        ],
    );
    shape["description"] = json!(
        "The batch jobs, the token holds and the use of a Runnel Enrich stage, as the control records of the stage show them."
    );
    shape
}

/// What `runnel-enrich cache prune --json` prints: `summary` in `cache_prune.rs`.
fn cache_prune() -> Value {
    object(
        json!({
            "pipeline": string(),
            "entries": counter(),
            "live_digests": counter(),
            "unreferenced": counter(),
            "unreferenced_bytes": counter(),
            "retention_days": counter(),
            "deletable": counter(),
            "deleted": counter(),
            "deleting": boolean()
        }),
        &[
            "pipeline",
            "entries",
            "live_digests",
            "unreferenced",
            "unreferenced_bytes",
            "retention_days",
            "deletable",
            "deleted",
            "deleting",
        ],
    )
}

/// What `runnel-enrich taxonomy propose --json` prints: `taxonomy/propose.rs`. A draft that
/// exists already (`status` `exists`) is answered with the first five keys and `calls` 0.
fn propose() -> Value {
    object(
        json!({
            "pipeline": string(),
            "operation": string(),
            "name": string(),
            "version": counter(),
            "store_object": string(),
            "status": {"type": "string", "description": "`proposed` for a new draft, `exists` for one that was there."},
            "calls": counter(),
            "parent_version": nullable_counter(),
            "labels": {"type": "array", "items": string()},
            "sample": object(
                json!({
                    "seed": counter(),
                    "size": counter(),
                    "texts_found": counter(),
                    "digest": string()
                }),
                &["seed", "size", "texts_found", "digest"],
            ),
            "chunks": counter(),
            "count_token_calls": counter(),
            "cost_usd": number(),
            "draft_file": string(),
            "draft_file_written": boolean()
        }),
        &[
            "pipeline",
            "operation",
            "name",
            "version",
            "store_object",
            "status",
            "calls",
        ],
    )
}

/// What `runnel-enrich taxonomy approve --json` prints: `taxonomy/approve.rs`.
fn approve() -> Value {
    object(
        json!({
            "status": string(),
            "name": string(),
            "version": counter(),
            "approved_by": string(),
            "approved_at": string(),
            "file": string(),
            "backfill": {
                "type": ["object", "null"],
                "properties": {
                    "pipeline_id": string(),
                    "files": {"type": "array", "items": object(
                        json!({"path": string(), "written": boolean()}),
                        &["path", "written"],
                    )}
                },
                "required": ["pipeline_id", "files"]
            }
        }),
        &[
            "status",
            "name",
            "version",
            "approved_by",
            "approved_at",
            "file",
            "backfill",
        ],
    )
}

/// What `runnel-enrich taxonomy drift --json` prints: `result_value` in `taxonomy/drift.rs`.
fn drift() -> Value {
    object(
        json!({
            "pipeline": string(),
            "operation": string(),
            "version": counter(),
            "next_version": counter(),
            "status": {"type": "string", "description": "`below_min_items`, `within_threshold`, `proposed` or `exists`."},
            "event": {"type": "string", "description": "`not_due`, `not_configured`, `sent` or `failed`."},
            "event_error": string(),
            "store_object": string(),
            "window": object(
                json!({"days": counter(), "from": string(), "to": string()}),
                &["days", "from", "to"],
            ),
            "threshold": number(),
            "min_items": counter(),
            "runs": counter(),
            "classified": counter(),
            "other": counter(),
            "other_rate": number()
        }),
        &[
            "pipeline",
            "operation",
            "version",
            "next_version",
            "status",
            "event",
            "store_object",
            "window",
            "threshold",
            "min_items",
            "runs",
            "classified",
            "other",
            "other_rate",
        ],
    )
}

pub(super) fn success(name: &str) -> Option<Success> {
    Some(document(match name {
        "enrich_run" => run(),
        "enrich_validate" => validate(),
        "enrich_describe" => describe(),
        "enrich_plan" => plan(),
        "enrich_status" => status(),
        "enrich_cache_prune" => cache_prune(),
        "enrich_taxonomy_propose" => propose(),
        "enrich_taxonomy_approve" => approve(),
        "enrich_taxonomy_drift" => drift(),
        _ => return None,
    }))
}
