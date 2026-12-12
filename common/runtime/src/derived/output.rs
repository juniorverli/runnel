//! The output connections of a derived output: one synthetic connection per output table.
//!
//! A tool that derives tables from another connection's committed rows (Runnel Transform with SQL, Runnel Enrich with
//! enrichment) writes each output table through a nested run of its own, under the connection ID
//! `<connection>--<table>`. This module reads the output definition ([`OutputSpec`]), builds the
//! one Connection of each nested run, with the document of its source family attached, and names the
//! keys the commit protocol uses for it.

use std::collections::BTreeMap;
use std::path::Path;

use runnel_core::{Diagnostic, ValidatedConfiguration, ValidationFailure};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::family::SOURCE_TYPE;

/// The joiner of the origin connection ID and an output table name in an output run's connection ID.
const OUTPUT_ID_JOINER: &str = "--";
/// Destination fields that belong to the Connection's `output` block.
/// The connection-owned destination fields, from the one list the document model owns.
const OUTPUT_FIELDS: &[&str] = runnel_core::documents::CONNECTION_OWNED_DESTINATION_FIELDS;

/// One output table of a derived output, read: the text that defines its rows (the SQL of a Runnel Transform
/// block) and the destination schema its rows are checked against.
#[derive(Clone)]
pub struct OutputSpec {
    pub table: String,
    /// The text that defines the output's rows. It is part of the output's definition digest.
    pub sql: String,
    pub primary_key: Vec<String>,
    /// The column whose greatest value wins a key, when the block names one (`order_by`).
    pub order_by: Option<String>,
    /// The JSON schema the connection declares for the table, `output.stream_schemas.<table>`.
    pub schema: Value,
}

impl OutputSpec {
    /// A SHA-256 over what makes the output's rows: its SQL text, its declared table schema, its
    /// primary key and its order column. An edit to any of them is another output, so it is not
    /// skipped as written. An output without an order column digests as it did before the column
    /// existed.
    pub fn definition_digest(&self) -> String {
        let mut digest = Sha256::new();
        digest.update(self.sql.as_bytes());
        digest.update([0]);
        digest.update(self.schema.to_string().as_bytes());
        for column in &self.primary_key {
            digest.update([0]);
            digest.update(column.as_bytes());
        }
        if let Some(column) = &self.order_by {
            digest.update([1]);
            digest.update(column.as_bytes());
        }
        hex::encode(digest.finalize())
    }

    /// The kind of the order column, as the output's source family declares its cursor: `integer`
    /// or `date-time`. `None` without an order column.
    fn order_kind(&self) -> Option<&'static str> {
        let column = self.order_by.as_deref()?;
        match runnel_core::dedup::declared_cursor(&self.schema, column)? {
            runnel_core::dedup::CursorType::Integer => Some("integer"),
            runnel_core::dedup::CursorType::DateTime => Some("date-time"),
            runnel_core::dedup::CursorType::Date => None,
        }
    }
}

/// One output table's nested run: the synthetic connection that writes it.
pub struct OutputConfig {
    pub table: String,
    pub connection_id: String,
    pub loaded: ValidatedConfiguration,
}

/// The loaded destination document as a JSON value. The loaded bytes are the document as written,
/// JSON or YAML. `Null` when they are not a document.
pub fn destination_value(loaded: &ValidatedConfiguration) -> Value {
    runnel_core::destinations::destination_document(&loaded.destination_bytes)
        .unwrap_or(Value::Null)
}

/// A refusal at `path` of the connection document, with a registered code. A path into the block
/// is shown at the pointer of the stage the command loaded.
pub fn refuse(code: &'static str, path: &str, message: &'static str) -> ValidationFailure {
    ValidationFailure(vec![Diagnostic {
        code,
        document: "connection",
        path: runnel_core::transform::retarget(path),
        message,
        http_error: None,
    }])
}

/// The relation name of each selected input stream, by source index.
pub fn stream_names(loaded: &ValidatedConfiguration) -> Option<BTreeMap<usize, String>> {
    loaded
        .plan
        .selected_stream_descriptors()
        .into_iter()
        .map(|stream| {
            let (_, name): (Option<String>, String) =
                serde_json::from_str(&stream.stream_key).ok()?;
            Some((stream.source_index, name))
        })
        .collect()
}

/// The synthetic connection of each output table: one stream named for the table, from the
/// in-memory family, written with `append_deduped` to the connection's destination. The table's
/// schema is the connection's `output.stream_schemas.<table>`, which the output run takes as its
/// one `schema`.
///
/// `content_identity` is true when the input rows carry no identity of their own (a `files`
/// source): an output row's raw ID, and with it its event version, is then its content, so it is the
/// same in every run that writes it.
pub fn output_configurations(
    block: super::Block,
    loaded: &ValidatedConfiguration,
    outputs: &[OutputSpec],
    content_identity: bool,
) -> Result<Vec<OutputConfig>, ValidationFailure> {
    let destination = destination_value(loaded);
    outputs
        .iter()
        .map(|output| {
            let connection_id = format!("{}{OUTPUT_ID_JOINER}{}", loaded.connection_id, output.table);
            if !runnel_core::commit::valid_segment(&connection_id) {
                return Err(refuse(
                    "RNL-TRANSFORM-OUTPUT-CONNECTION-INVALID",
                    &block.output_path(&output.table),
                    "The connection ID joined with the output table name is not a valid connection ID: it is too long or holds a character a connection ID does not allow.",
                ));
            }
            let documents =
                output_documents_for(&connection_id, &destination, output, outputs.len() > 1);
            let mut output_loaded = runnel_core::load_connection_with_family(
                &documents.connection,
                Path::new("derived-connection.json"),
                &documents.family,
                Path::new("derived-source.json"),
                SOURCE_TYPE,
            )?;
            output_loaded
                .plan
                .set_resources(loaded.plan.resources())
                .expect("outer plan resources stay valid for output plan");
            if content_identity {
                output_loaded.plan.set_content_record_identity();
            }
            Ok(OutputConfig {
                table: output.table.clone(),
                connection_id,
                loaded: output_loaded,
            })
        })
        .collect()
}

/// What an output run is loaded from: its Connection, and the document of its source family.
pub struct OutputDocuments {
    /// The one Connection of the output run, with `source` and `destination` blocks.
    pub connection: Vec<u8>,
    /// The document the `derived` family compiles. Its bytes are the ones the output run has always
    /// been digested from, so the family identity and every checkpoint of an output stay as they
    /// were.
    pub family: Vec<u8>,
}

/// The Connection of an output run and its family document, from the input connection's composed
/// destination.
pub fn output_documents(
    connection_id: &str,
    destination: &Value,
    output: &OutputSpec,
) -> OutputDocuments {
    output_documents_for(connection_id, destination, output, false)
}

/// [`output_documents`] for one of several outputs. When the destination is an Iceberg table and
/// the connection writes more than one output, each output takes its own Iceberg table name, so
/// the outputs never publish into the same table.
pub fn output_documents_for(
    connection_id: &str,
    destination: &Value,
    output: &OutputSpec,
    several_outputs: bool,
) -> OutputDocuments {
    let table = &output.table;
    let mut config =
        json!({"table": table, "primary_key": output.primary_key, "slot": connection_id});
    if let (Some(column), Some(kind)) = (&output.order_by, output.order_kind()) {
        config["order_by"] = json!(column);
        config["order_kind"] = json!(kind);
    }
    let family = json!({
        "api_version": "runnel/v1",
        "kind": "source",
        "id": SOURCE_TYPE,
        "type": SOURCE_TYPE,
        "config": config.clone(),
    });
    let mut owned = Map::new();
    let mut kept = Map::new();
    for (key, value) in destination.as_object().into_iter().flatten() {
        if OUTPUT_FIELDS.contains(&key.as_str()) {
            owned.insert(key.clone(), value.clone());
        } else {
            kept.insert(key.clone(), value.clone());
        }
    }
    // A family source takes one schema for its stream, not a schema per stream: the table's
    // declared schema is the output run's `schema`.
    owned.remove("stream_schemas");
    owned.remove("stream_overrides");
    owned.insert("schema".to_owned(), output.schema.clone());
    // The retry safety of an output rests on this mode and the table's primary key.
    owned.insert("write_mode".to_owned(), json!("append_deduped"));
    if several_outputs
        && destination.get("table").and_then(Value::as_str) == Some("iceberg")
        && let Some(iceberg) = kept.get_mut("iceberg").and_then(Value::as_object_mut)
    {
        iceberg.insert("table".to_owned(), json!(table));
    }
    // The destination block: the adapter the destination names becomes the manifest, the references
    // to its secrets move under `secrets`, and every other adapter value stays under `config`.
    let adapter = kept.remove("type").unwrap_or(Value::Null);
    let mut values = Map::new();
    let mut secrets = Map::new();
    for (key, value) in kept {
        if matches!(key.as_str(), "api_version" | "kind" | "id") {
            continue;
        }
        if key.ends_with("_secret") {
            secrets.insert(key, value);
        } else {
            values.insert(key, value);
        }
    }
    let mut block = Map::from_iter([
        ("manifest".to_owned(), adapter),
        ("config".to_owned(), Value::Object(values)),
    ]);
    if !secrets.is_empty() {
        block.insert("secrets".to_owned(), Value::Object(secrets));
    }
    let connection = Map::from_iter([
        ("api_version".to_owned(), json!("runnel/v1")),
        ("kind".to_owned(), json!("connection")),
        ("id".to_owned(), json!(connection_id)),
        (
            "source".to_owned(),
            json!({"manifest": SOURCE_TYPE, "config": config}),
        ),
        ("destination".to_owned(), Value::Object(block)),
        (
            "streams".to_owned(),
            json!([{"name": table, "sync_mode": "incremental"}]),
        ),
        ("output".to_owned(), Value::Object(owned)),
    ]);
    OutputDocuments {
        connection: to_bytes(&Value::Object(connection)),
        family: to_bytes(&family),
    }
}

fn to_bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).expect("a JSON value serializes")
}

/// The key of an output run: a UUID over the window digest, the output's table, the digest of its
/// definition (SQL, table schema and primary key) and the number of runs of this window and
/// definition that already failed.
pub fn output_run_id(connection_id: &str, window: &str, definition: &str, n: u32) -> String {
    Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        format!(
            "runnel:derived:{connection_id}:window:{window}:definition:{definition}:attempt:{n}"
        )
        .as_bytes(),
    )
    .to_string()
}

/// Where the control store records which transform owns an output connection ID.
pub fn owner_marker_path(connection_id: &str) -> String {
    format!("derived-outputs/{connection_id}.json")
}

#[cfg(test)]
#[path = "../../tests/unit/derived/output/tests.rs"]
mod tests;
