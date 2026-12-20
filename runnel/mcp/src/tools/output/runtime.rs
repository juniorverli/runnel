//! The shapes of the commands that validate, read and run a Pipeline, and of the state commands:
//! `validate`, `explain`, `discover`, `dry_run`, `check`, `read`, `status`, `state_show`,
//! `state_reset`, `run`, `inspect` and `iceberg_maintain`.
//!
//! Each shape is written from the serializer of its command: `runnel validate` prints
//! `ValidationReport` (`runnel/core/src/load.rs`) and the notices of
//! `runnel/cli/src/commands/validate.rs`; `discover` prints `DiscoveredStream`
//! (`runnel/core/src/execution/plan.rs`); `dry-run` and `check` print `ExecutionReport`
//! (`runnel/core/src/execution/runner/report.rs`); `read` prints one JSON line for each record and
//! one for the state (`runnel/cli/src/commands/read.rs`), which the server gathers; `status` prints
//! the object of `status_value` or `runs_value` (`runnel/cli/src/commands/status.rs`); `state show`
//! prints `StateView` (`runnel/core/src/commit/inspection.rs`); `run` prints
//! `run_result_value_with` (`common/runtime/src/result.rs`).
use serde_json::{Value, json};

use super::{Success, counter, document, keys, object};

/// The tools this file describes: the unit tests of `output.rs` hold it to the catalog.
#[cfg(test)]
pub(super) const NAMES: &[&str] = &[
    "validate",
    "explain",
    "discover",
    "dry_run",
    "check",
    "read",
    "status",
    "state_show",
    "state_reset",
    "run",
    "inspect",
    "iceberg_maintain",
];

pub(super) fn success(name: &str) -> Option<Success> {
    Some(match name {
        "validate" => document(validate()),
        "explain" => document(explain()).local(),
        "discover" => document(discover()),
        "dry_run" | "check" => document(execution_report()),
        "read" => read(),
        "status" => document(status()),
        "state_show" => document(state_show()),
        "state_reset" => keys(
            vec![(
                "output",
                json!({
                    "type": "string",
                    "description": "The lines the command printed: the pointer generation of the reset and what it cleared for the stream."
                }),
            )],
            &["output"],
        ),
        "run" => document(run()),
        "inspect" => document(inspect()),
        "iceberg_maintain" => keys(
            vec![(
                "output",
                json!({
                    "type": "string",
                    "description": "One line for each table the destination publishes: the snapshot references expired. Absent when there is no table."
                }),
            )],
            &[],
        ),
        _ => return None,
    })
}

fn string() -> Value {
    json!({"type": "string"})
}

/// An object of properties from a list of entries: a long `json!` literal passes the macro
/// recursion limit, a list does not.
fn properties(entries: Vec<(&'static str, Value)>) -> Value {
    Value::Object(
        entries
            .into_iter()
            .map(|(name, schema)| (name.to_owned(), schema))
            .collect(),
    )
}

fn nullable_string() -> Value {
    json!({"type": ["string", "null"]})
}

fn described(mut schema: Value, text: &str) -> Value {
    schema["description"] = json!(text);
    schema
}

/// `runnel validate --json`: the report of a Pipeline, or the report of a serve project, or, when
/// the Pipeline holds stages that a companion checks, the report followed by one text line for each
/// stage, which is then text and not one JSON document.
fn validate() -> Value {
    let ignored = object(
        json!({
            "count": counter(),
            "streams": {
                "type": "array",
                "items": object(
                    json!({
                        "kind": {"type": "string", "description": "`stream`, `dynamic_stream` or `validation`."},
                        "name": string(),
                        "custom_component": string(),
                        "path": string(),
                        "code": string(),
                        "cause": string()
                    }),
                    &["kind", "name", "path", "code", "cause"],
                )
            }
        }),
        &["count", "streams"],
    );
    let pipeline = object(
        json!({
            "source_type": string(),
            "source_sha256": string(),
            "source_semantic_sha256": string(),
            "pipeline_sha256": string(),
            "pipeline_semantic_sha256": string(),
            "destination_sha256": string(),
            "destination_semantic_sha256": string(),
            "cursor_definition_sha256": string(),
            "selected_streams": counter(),
            "ignored_streams": ignored,
            "insecure_transport": object(
                json!({
                    "insecure_http_hosts": {"type": "array", "items": string()},
                    "warning": string()
                }),
                &["insecure_http_hosts", "warning"],
            ),
            "interval_warning": object(
                json!({
                    "interval_seconds": counter(),
                    "deadline_seconds": counter(),
                    "warning": string()
                }),
                &["interval_seconds", "deadline_seconds", "warning"],
            ),
            "experimental_destination": object(
                json!({
                    "destination_type": string(),
                    "stability": string(),
                    "notice": string()
                }),
                &["destination_type", "stability", "notice"],
            )
        }),
        &[
            "source_type",
            "source_sha256",
            "source_semantic_sha256",
            "pipeline_sha256",
            "pipeline_semantic_sha256",
            "destination_sha256",
            "destination_semantic_sha256",
            "cursor_definition_sha256",
            "selected_streams",
            "ignored_streams",
        ],
    );
    let serve_project = object(
        json!({
            "max_concurrent_runs": counter(),
            "shutdown_seconds": counter(),
            "classes": {"type": "object", "additionalProperties": counter()},
            "pipelines": {
                "type": "array",
                "items": object(
                    json!({
                        "pipeline_id": string(),
                        "runner": string(),
                        "class": string(),
                        "cadence_seconds": {"type": ["integer", "null"]},
                        "phase_seconds": {"type": ["integer", "null"]},
                        "after": nullable_string(),
                        "budget_group": nullable_string(),
                        "pipeline_sha256": string()
                    }),
                    &["pipeline_id", "runner", "class"],
                )
            },
            "warnings": {"type": "array", "items": {"type": "object"}}
        }),
        &[
            "max_concurrent_runs",
            "shutdown_seconds",
            "classes",
            "pipelines",
            "warnings",
        ],
    );
    json!({
        "description": "The report of a valid Pipeline (the digests of its documents, the streams selected and the streams left out), or, with `serve_project`, the report of the project. A Pipeline with stages adds one text line for each stage after the report, and the output is then that text.",
        "anyOf": [
            pipeline,
            serve_project,
            {"type": "string"}
        ]
    })
}

/// What `explain` prints: the entry of the diagnostic registry (`runnel_core::diagnostic_registry`).
fn explain() -> Value {
    described(
        object(
            json!({
                "code": string(),
                "summary": string(),
                "action": string()
            }),
            &["code", "summary", "action"],
        ),
        "The registered diagnostic: its code, what it means and the action that resolves it.",
    )
}

/// `runnel discover --json`: `{"streams": [DiscoveredStream]}`.
fn discover() -> Value {
    let stream = object(
        json!({
            "name": string(),
            "namespace": nullable_string(),
            "json_schema": {
                "type": ["object", "boolean", "null"],
                "description": "The JSON Schema of the stream's records; null when the manifest declares a schema loaded at run time."
            },
            "schema_is_dynamic": {"type": "boolean"},
            "supported_sync_modes": {"type": "array", "items": string()},
            "source_mode": {"type": ["string", "null"], "description": "The sync mode the Pipeline selects for the stream; null when it is not selected."},
            "primary_key": {"type": "array", "items": {"type": "array", "items": string()}},
            "cursor_field": nullable_string()
        }),
        &[
            "name",
            "schema_is_dynamic",
            "supported_sync_modes",
            "primary_key",
        ],
    );
    described(
        object(
            json!({"streams": {"type": "array", "items": stream}}),
            &["streams"],
        ),
        "The streams the source offers, each with its JSON Schema and sync modes.",
    )
}

/// `runnel dry-run --json` and `runnel check --json`: the `ExecutionReport` of the source
/// exercise. The keys that are left out when empty (`credentials_rested`, `ignored_responses`,
/// `nulled_values`, `coerced_values`, `files`, `partition_retries`, `not_modified`, `repair`) are
/// not required.
fn execution_report() -> Value {
    let by_source_index = |value: Value| json!({"type": "object", "additionalProperties": value});
    let observation = object(
        json!({
            "examined": counter(),
            "matching": counter(),
            "mismatching": counter()
        }),
        &["examined", "matching", "mismatching"],
    );
    let memory = object(
        json!({
            "limit_bytes": counter(),
            "peak_bytes": counter(),
            "waits": counter(),
            "wait_micros": counter(),
            "forced_admissions": counter(),
            "rejections": counter(),
            "streamed_pages": counter(),
            "skipped_read_ahead": counter(),
            "selected_pages": counter(),
            "buffered_pages": counter()
        }),
        &[
            "limit_bytes",
            "peak_bytes",
            "waits",
            "wait_micros",
            "forced_admissions",
            "rejections",
            "streamed_pages",
            "selected_pages",
            "buffered_pages",
        ],
    );
    described(
        object(
            properties(vec![
                ("requests", counter()),
                ("pages", counter()),
                ("records", counter()),
                ("response_bytes", counter()),
                ("destination_buffer_peak_bytes", counter()),
                ("partitions", counter()),
                ("retries", counter()),
                ("credentials_rested", counter()),
                (
                    "credentials_removed",
                    json!({"type": "array", "items": string()}),
                ),
                ("partition_states_evicted", counter()),
                (
                    "partition_states_evicted_by_stream",
                    by_source_index(counter()),
                ),
                ("partition_state_warning", string()),
                ("ignored_responses", counter()),
                ("incomplete_sampling", json!({"type": "boolean"})),
                ("windows_remaining", json!({"type": "boolean"})),
                ("repair", json!({"type": "object"})),
                ("checked_streams", counter()),
                ("schemas_validated", counter()),
                ("source_schema_observations", by_source_index(observation)),
                ("nulled_values", by_source_index(json!({"type": "object"}))),
                ("coerced_values", by_source_index(counter())),
                ("async_jobs_deleted", counter()),
                ("async_job_delete_failures", counter()),
                ("state_delegations", by_source_index(string())),
                ("files", by_source_index(json!({"type": "object"}))),
                (
                    "partition_retries",
                    by_source_index(json!({"type": "object"})),
                ),
                ("not_modified", json!({"type": "array", "items": string()})),
                ("memory_estimate", memory),
            ]),
            &[
                "requests",
                "pages",
                "records",
                "response_bytes",
                "destination_buffer_peak_bytes",
                "partitions",
                "retries",
                "partition_states_evicted",
                "partition_states_evicted_by_stream",
                "incomplete_sampling",
                "windows_remaining",
                "checked_streams",
                "schemas_validated",
                "source_schema_observations",
                "async_jobs_deleted",
                "async_job_delete_failures",
                "state_delegations",
                "memory_estimate",
            ],
        ),
        "What the source exercise counted: requests, pages, records and bytes, and how many records matched the declared schema. Nothing was written. Counters by stream are keyed by the index of the stream in the source.",
    )
}

/// `runnel read`: the records and the state, which the server gathers from the lines of the
/// command. A record line is `{"record": {"stream", "namespace", "data"}}`; the last line is
/// `{"state": {"streams": {...}}}`.
fn read() -> Success {
    keys(
        vec![
            (
                "records_read",
                described(
                    counter(),
                    "Every record the read returned, not only the ones listed.",
                ),
            ),
            (
                "records",
                json!({
                    "type": "array",
                    "description": "The first records of the read, up to `max_returned_records`.",
                    "items": object(
                        json!({
                            "stream": string(),
                            "namespace": nullable_string(),
                            "data": {"description": "The record."}
                        }),
                        &["stream", "namespace", "data"],
                    )
                }),
            ),
            (
                "state",
                described(
                    object(json!({"streams": {"type": "object"}}), &["streams"]),
                    "The state the read reached, by stream. Nothing was saved.",
                ),
            ),
        ],
        &["records_read", "records", "state"],
    )
}

fn active_run() -> Value {
    json!({
        "type": ["object", "null"],
        "description": "The run that holds the lease now; null when none does.",
        "properties": {
            "run_id": string(),
            "attempt_id": string(),
            "started_at": nullable_string(),
            "lease_deadline": string(),
            "repair_id": string()
        },
        "required": ["run_id"]
    })
}

/// `runnel status --json`: the status of one run (`status_value`), or the newest runs
/// (`runs_value`).
fn status() -> Value {
    let one_run = object(
        json!({
            "pipeline_id": string(),
            "run_id": string(),
            "state": {"type": "string", "description": "`pending`, `succeeded`, `failed` or `cancelled`."},
            "attempt_id": string(),
            "lease_deadline": nullable_string(),
            "created_at": nullable_string(),
            "finished_at": nullable_string(),
            "run_record": {"type": ["string", "null"], "description": "Where the run record is; null for a run that is not finished."},
            "execution_reference": nullable_string(),
            "error_code": nullable_string(),
            "http_error": {"type": "object"},
            "memory_estimate": {"type": "object"},
            "progress": {"type": "boolean"},
            "progress_streams": {"type": "array", "items": {"type": "object"}},
            "empty_streams": {"type": "array", "items": string()},
            "warning": {"type": "object"},
            "quality": {"type": "object"}
        }),
        &[
            "pipeline_id",
            "run_id",
            "state",
            "attempt_id",
            "run_record",
            "execution_reference",
        ],
    );
    let listing = object(
        json!({
            "pipeline_id": string(),
            "pointer_generation": counter(),
            "active_run": active_run(),
            "runs": {
                "type": "array",
                "items": object(
                    json!({
                        "run_id": string(),
                        "attempt_id": string(),
                        "state": {"type": "string", "description": "`succeeded`, `failed` or `cancelled`."},
                        "started_at": string(),
                        "finished_at": string(),
                        "rows": counter(),
                        "error_code": nullable_string(),
                        "exit_code": {"type": "integer", "description": "The exit code `run` returned for that outcome: 0, 3 or 4."}
                    }),
                    &[
                        "run_id",
                        "attempt_id",
                        "state",
                        "started_at",
                        "finished_at",
                        "rows",
                        "exit_code",
                    ],
                )
            },
            "more": {"type": "boolean", "description": "Older runs exist than `limit` let the list hold."},
            "streams": {
                "type": "array",
                "description": "When each stream last made progress.",
                "items": object(
                    json!({
                        "stream": string(),
                        "last_progress_run_id": nullable_string(),
                        "last_progress_at": nullable_string()
                    }),
                    &["stream"],
                )
            }
        }),
        &[
            "pipeline_id",
            "pointer_generation",
            "active_run",
            "runs",
            "more",
        ],
    );
    json!({
        "description": "With `run_id`, the status of that run; without it, the newest runs of the Pipeline, newest first.",
        "anyOf": [one_run, listing]
    })
}

/// `runnel state show --json --redact-cursors`: `StateView`. The tool always redacts, so no cursor
/// carries a value.
fn state_show() -> Value {
    let cursor = object(
        json!({
            "kind": {"type": "string", "description": "`datetime`, `incrementing` or `sync_token`."},
            "sync_mode": {"type": "string", "description": "The mode of the run that saved the cursor."},
            "manifest_version": string(),
            "partitions": counter(),
            "value": {"type": "null", "description": "Never returned by this tool."},
            "redacted": {"const": true},
            "definition": string(),
            "previous": object(
                json!({
                    "kind": string(),
                    "manifest_version": string(),
                    "definition": string(),
                    "partitions": counter(),
                    "value": {"type": "null"},
                    "redacted": {"const": true},
                    "value_kept": {"type": "boolean"}
                }),
                &[
                    "kind",
                    "manifest_version",
                    "definition",
                    "redacted",
                    "value_kept",
                ],
            )
        }),
        &[
            "kind",
            "sync_mode",
            "manifest_version",
            "value",
            "redacted",
            "definition",
        ],
    );
    let output = object(
        json!({
            "schema": {"type": "string", "description": "Digest of the output schema."},
            "format": {"type": "string", "description": "Digest of the output format."},
            "previous_identities": counter(),
            "identity_reset": {"type": "boolean"},
            "table": string()
        }),
        &["schema", "format", "previous_identities", "identity_reset"],
    );
    let last_commit = object(
        json!({
            "run_id": string(),
            "attempt_id": string(),
            "write_mode": string(),
            "source_mode": string(),
            "repair_id": string()
        }),
        &["run_id", "attempt_id", "write_mode", "source_mode"],
    );
    described(
        object(
            json!({
                "pipeline_id": string(),
                "pointer_generation": counter(),
                "pointer_schema_version": counter(),
                "active_run": active_run(),
                "streams": {
                    "type": "array",
                    "items": object(
                        json!({
                            "stream_key": string(),
                            "stream": string(),
                            "output": {"anyOf": [output, {"type": "null"}]},
                            "cursor": {"anyOf": [cursor, {"type": "null"}]},
                            "last_commit": {"anyOf": [last_commit, {"type": "null"}]}
                        }),
                        &["stream_key", "stream", "output", "cursor", "last_commit"],
                    )
                }
            }),
            &[
                "pipeline_id",
                "pointer_generation",
                "pointer_schema_version",
                "active_run",
                "streams",
            ],
        ),
        "The committed state of every stream: its output identity, its cursor (kind, mode and manifest version, never the value) and the last run that committed it.",
    )
}

/// `runnel run --json`: `run_result_value_with`, and with `max_runs` above 1 the number of runs and
/// their ids.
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
    described(
        object(
            properties(vec![
                ("run_id", string()),
                (
                    "status",
                    json!({"type": "string", "description": "`succeeded` for a run that exits 0."}),
                ),
                (
                    "reused",
                    json!({"type": "boolean", "description": "The result is the stored outcome of an earlier run with the same idempotency key."}),
                ),
                (
                    "run_record",
                    json!({"type": ["string", "null"], "description": "Where the run record is; null for an idle run or a destination that keeps none."}),
                ),
                ("outputs", json!({"type": "array", "items": output})),
                (
                    "bigquery_outputs",
                    json!({"type": "array", "items": {"type": "object"}}),
                ),
                (
                    "duckdb_outputs",
                    json!({"type": "array", "items": {"type": "object"}}),
                ),
                ("error_code", nullable_string()),
                ("code", string()),
                ("idle", json!({"type": "boolean"})),
                ("published", json!({"type": "object"})),
                ("http_error", json!({"type": "object"})),
                ("retryable", json!({"type": "boolean"})),
                ("retry_class", string()),
                ("execution_failure", json!({"type": "object"})),
                (
                    "schema_changes",
                    json!({"type": "array", "items": {"type": "object"}}),
                ),
                (
                    "schema_undeclared",
                    json!({"type": "array", "items": {"type": "object"}}),
                ),
                ("idempotency_key", string()),
                ("windows_remaining", json!({"type": "boolean"})),
                ("destination_buffer_peak_bytes", counter()),
                ("memory_estimate", json!({"type": "object"})),
                ("continuation", json!({"type": "object"})),
                ("source_schema_observations", json!({"type": "object"})),
                ("partition_states_evicted", counter()),
                ("partition_state_warning", string()),
                ("dedup_deltas", json!({"type": "boolean"})),
                ("partition_retries", json!({"type": "object"})),
                ("publication_warnings", json!({"type": "array"})),
                (
                    "checkpoint_outputs",
                    json!({"type": "array", "items": {"type": "object"}}),
                ),
                ("insecure_transport", json!({"type": "boolean"})),
                ("quality", json!({"type": "object"})),
                ("schema_validation", json!({"type": "object"})),
                ("not_modified", json!({"type": "array", "items": string()})),
                ("progress", json!({"type": "boolean"})),
                (
                    "progress_streams",
                    json!({"type": "array", "items": {"type": "object"}}),
                ),
                ("empty_streams", json!({"type": "array", "items": string()})),
                ("warning", json!({"type": "object"})),
                (
                    "runs",
                    json!({"type": "integer", "minimum": 1, "description": "With `max_runs` above 1: how many runs the call made."}),
                ),
                (
                    "run_ids",
                    json!({"type": "array", "items": string(), "description": "With `max_runs` above 1: the id of each run, in order."}),
                ),
            ]),
            &[
                "run_id",
                "status",
                "reused",
                "run_record",
                "outputs",
                "bigquery_outputs",
                "duckdb_outputs",
                "error_code",
            ],
        ),
        "The result of the run, or of the last run of a chain: its id, status, the outputs it committed with their digest and record count, and the notes the run added (idle, windows remaining, quality, schema changes).",
    )
}

/// `runnel inspect --json`: for a Pipeline a summary that never echoes the document, for any other
/// document the document itself.
fn inspect() -> Value {
    json!({
        "description": "For a Pipeline (`kind` is `pipeline`), a summary: the streams selected, the normalized config, the names of its secrets and its quality checks. For a manifest or a run record, the document itself.",
        "if": {
            "type": "object",
            "properties": {"kind": {"const": "pipeline"}},
            "required": ["kind"]
        },
        "then": object(
            json!({
                "kind": {"const": "pipeline"},
                "selected_streams": counter(),
                "config": {"type": "object"},
                "secrets": {"type": "array", "items": string()},
                "quality": {"type": "object"}
            }),
            &["kind", "selected_streams"],
        )
    })
}
