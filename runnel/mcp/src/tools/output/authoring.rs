//! The result shapes of the manifest, source, destination and Pipeline commands. Each is read from
//! the serializer of the command's `--json` document (`runnel/cli/src/commands/`): `source.rs`,
//! `source_pull.rs`, `destination.rs`, `values.rs`, `pipeline/list.rs`, `pipeline/create.rs`,
//! `pipeline/add.rs` and `manifest/`.
use serde_json::{Value, json};

use super::{Success, counter, document, keys, object};

/// The tools this file describes: the unit tests of `output.rs` hold it to the catalog.
#[cfg(test)]
pub(super) const NAMES: &[&str] = &[
    "manifest_import",
    "manifest_create",
    "source_describe",
    "manifest_infer_schema",
    "manifest_detect_pagination",
    "source_list",
    "source_pull",
    "destination_list",
    "destination_describe",
    "destination_check",
    "pipeline_list",
    "pipeline_create",
    "pipeline_add",
];

fn text_or_null() -> Value {
    json!({"type": ["string", "null"]})
}

fn text_list() -> Value {
    json!({"type": "array", "items": {"type": "string"}})
}

/// One value a `config_schema` asks for (`values.rs`, `ValueDescription::to_json`), as
/// `source describe` and `destination describe` list it.
fn value_description() -> Value {
    json!({
        "type": "array",
        "description": "Every value the config schema asks for, required values first.",
        "items": object(
            json!({
                "name": {"type": "string", "description": "The property name, dotted for a nested property."},
                "path": {"type": "string", "description": "The JSON Pointer the diagnostics use for the value in the Pipeline."},
                "type": {"type": "string"},
                "required": {"type": "boolean"},
                "secret": {"type": "boolean"},
                "default": {"description": "The declared default, `null` when there is none or the value is secret."},
                "rules": {"type": "object", "description": "The bound keywords, as the manifest writes them."},
                "description": text_or_null(),
                "flag": {"type": "string", "description": "The `pipeline create` flag that gives the value."}
            }),
            &["name", "path", "type", "required", "secret", "default", "rules", "description", "flag"],
        )
    })
}

fn version_entry() -> Value {
    object(
        json!({
            "version": {"type": "string"},
            "min_runnel": {"type": "string", "description": "The first release that can use the version."},
            "date": {"type": "string"},
            "supported": {"type": "boolean", "description": "This release can use the version."}
        }),
        &["version", "min_runnel", "date", "supported"],
    )
}

fn source_list() -> Value {
    object(
        json!({
            "schema_version": counter(),
            "sources": {
                "type": "array",
                "items": object(
                    json!({
                        "id": {"type": "string"},
                        "version": text_or_null(),
                        "kind": {"type": "string"},
                        "origin": {"type": "string", "description": "`shipped` or `local`."},
                        "path": {"type": ["string", "null"], "description": "Relative to the bundle; `null` for a shipped manifest."},
                        "shadows_shipped": {"type": "boolean"},
                        "versions": {"type": "array", "items": version_entry()}
                    }),
                    &["id", "version", "kind", "origin", "path", "shadows_shipped", "versions"],
                )
            }
        }),
        &["schema_version", "sources"],
    )
}

fn source_describe() -> Value {
    object(
        json!({
            "schema_version": counter(),
            "role": {"type": "string"},
            "id": {"type": "string"},
            "version": text_or_null(),
            "kind": {"type": "string"},
            "origin": {"type": "string", "description": "`shipped` or `local`."},
            "path": text_or_null(),
            "streams": {
                "type": "array",
                "items": object(
                    json!({
                        "name": {"type": "string"},
                        "namespace": text_or_null(),
                        "sync_modes": text_list(),
                        "primary_key": text_list(),
                        "cursor_field": text_or_null(),
                        "schema_declared": {"type": "boolean"}
                    }),
                    &["name", "namespace", "sync_modes", "primary_key", "cursor_field", "schema_declared"],
                )
            },
            "values": value_description()
        }),
        &[
            "schema_version",
            "role",
            "id",
            "version",
            "kind",
            "origin",
            "path",
            "streams",
            "values",
        ],
    )
}

fn source_pull() -> Value {
    object(
        json!({
            "schema_version": counter(),
            "id": {"type": "string"},
            "version": {"type": "string"},
            "files": {
                "type": "array",
                "description": "Every file of the version, the manifest first.",
                "items": object(
                    json!({
                        "path": {"type": "string", "description": "Relative to the bundle."},
                        "sha256": {"type": "string"}
                    }),
                    &["path", "sha256"],
                )
            },
            "replaced": {"type": "boolean"},
            "previous_version": text_or_null(),
            "unchanged": {"type": "boolean", "description": "The bundle already held these bytes: nothing was written."}
        }),
        &[
            "schema_version",
            "id",
            "version",
            "files",
            "replaced",
            "previous_version",
            "unchanged",
        ],
    )
}

fn destination_list() -> Value {
    object(
        json!({
            "schema_version": counter(),
            "destinations": {
                "type": "array",
                "items": object(
                    json!({
                        "id": {"type": "string"},
                        "destination_type": {"type": "string"},
                        "available": {"type": "boolean", "description": "This build can run the destination type."},
                        "stability": {"type": "string", "description": "`stable` or `experimental`."},
                        "feature": {"type": "string", "description": "The Cargo feature to rebuild with, when the type is not available."}
                    }),
                    &["id", "destination_type", "available", "stability"],
                )
            }
        }),
        &["schema_version", "destinations"],
    )
}

fn destination_describe() -> Value {
    object(
        json!({
            "schema_version": counter(),
            "role": {"type": "string"},
            "id": {"type": "string"},
            "destination_type": {"type": "string"},
            "available": {"type": "boolean"},
            "stability": {"type": "string", "description": "`stable` or `experimental`."},
            "write_modes": text_list(),
            "formats": text_list(),
            "dual_source": {"type": "boolean"},
            "cdc_supported": {"type": "boolean"},
            "schema_drift": {"description": "The schema drift policy the destination declares, `null` when it declares none."},
            "values": value_description(),
            "feature": {"type": "string", "description": "The Cargo feature to rebuild with, when the type is not available."},
            "specification": {"type": "object", "description": "The JSON Schema of the Destination document; only a destination this build compiles has one."}
        }),
        &[
            "schema_version",
            "role",
            "id",
            "destination_type",
            "available",
            "stability",
            "write_modes",
            "formats",
            "dual_source",
            "cdc_supported",
            "schema_drift",
            "values",
        ],
    )
}

fn pipeline_list() -> Value {
    object(
        json!({
            "schema_version": counter(),
            "pipelines": {
                "type": "array",
                "items": object(
                    json!({
                        "id": {"type": "string"},
                        "source": {"type": ["string", "null"], "description": "The manifest the source names."},
                        "destination": {"type": ["string", "null"], "description": "The manifest the destination names."},
                        "streams": text_list(),
                        "path": {"type": "string", "description": "Relative to the bundle."},
                        "problem": {"type": ["string", "null"], "description": "The diagnostic of a file that does not parse."}
                    }),
                    &["id", "source", "destination", "streams", "path", "problem"],
                )
            }
        }),
        &["schema_version", "pipelines"],
    )
}

fn pipeline_create() -> Value {
    object(
        json!({
            "schema_version": counter(),
            "pipeline": {"type": "string", "description": "The path of the new Pipeline document, relative to the bundle."},
            "files": {"type": "array", "items": {"type": "string"}, "description": "The files written, relative to the bundle."},
            "equivalent_command": {"type": ["string", "null"], "description": "The command line that gives the same result, when values were asked for."}
        }),
        &["schema_version", "pipeline", "files", "equivalent_command"],
    )
}

fn pipeline_add() -> Value {
    object(
        json!({
            "schema_version": counter(),
            "pipeline": {"type": "string", "description": "The Pipeline document the stage was added to."},
            "stage": {"type": "string", "description": "The id of the new stage."},
            "files": {"type": "array", "items": {"type": "string"}, "description": "The starter files written beside the Pipeline document."},
            "warning": {"type": ["string", "null"]}
        }),
        &["schema_version", "pipeline", "stage", "files", "warning"],
    )
}

fn manifest_text(description: &str) -> Value {
    json!({"type": "string", "description": description})
}

pub(super) fn success(name: &str) -> Option<Success> {
    Some(match name {
        "manifest_import" => keys(
            vec![
                (
                    "manifest",
                    manifest_text("The draft manifest, as YAML text. No file is written."),
                ),
                (
                    "report",
                    object(
                        json!({
                            "status": {"type": "string"},
                            "id": {"type": "string"},
                            "gaps": {"type": "integer", "minimum": 0, "description": "What the draft could not carry over; each gap is one of `messages`."}
                        }),
                        &["status", "id", "gaps"],
                    ),
                ),
            ],
            &["manifest", "report"],
        ),
        "manifest_create" => keys(
            vec![
                (
                    "manifest",
                    manifest_text("The new manifest, as YAML text. No file is written."),
                ),
                (
                    "report",
                    object(
                        json!({
                            "status": {"type": "string"},
                            "id": {"type": "string"},
                            "streams": counter(),
                            "auth": {"type": ["string", "null"], "description": "The authentication type of the manifest."},
                            "secrets": {"type": "array", "items": {"type": "string"}, "description": "The config schema entries marked secret."}
                        }),
                        &["status", "id", "streams", "auth", "secrets"],
                    ),
                ),
            ],
            &["manifest", "report"],
        ),
        "manifest_infer_schema" => keys(
            vec![(
                "manifest",
                manifest_text(
                    "The manifest, as YAML text, with the inferred schema of each stream sampled. No file is written.",
                ),
            )],
            &["manifest"],
        ),
        "manifest_detect_pagination" => keys(
            vec![(
                "manifest",
                manifest_text(
                    "The manifest, as YAML text, with the pagination found, or a `# GAP:` comment when none was. No file is written.",
                ),
            )],
            &["manifest"],
        ),
        "source_describe" => document(source_describe()),
        "source_list" => document(source_list()),
        "source_pull" => document(source_pull()),
        "destination_list" => document(destination_list()),
        "destination_describe" => document(destination_describe()),
        "destination_check" => document(object(
            json!({"status": {"const": "SUCCEEDED"}}),
            &["status"],
        )),
        "pipeline_list" => document(pipeline_list()),
        "pipeline_create" => document(pipeline_create()),
        "pipeline_add" => document(pipeline_add()),
        _ => return None,
    })
}
