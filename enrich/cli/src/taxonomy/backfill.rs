//! The backfill connection stub that `runnel-enrich taxonomy approve` writes for a classification whose
//! `on_version_change` is `reclassify`.
//!
//! The stub is a one-shot connection, `<connection>-reclassify-<operation>-v<N>`, that reads the
//! committed view of the connection's own output table (a `runnel-view` source) and runs only that
//! classification over it, from the same text. It writes its own table, `<operation>_v<N>`, keyed
//! by the input's primary key and the taxonomy version, so the main table is never rewritten: a
//! Runnel Transform model picks the newest version per key. Two documents are written, create-only: the
//! Connection, beside the connection it backfills, with the same destination block, and the view
//! manifest its source block names, in the `manifests` directory of the bundle.
//!
//! The stub is built as a value and checked with the engine's own parser, so what is written is a
//! block `runnel-enrich validate` accepts.

use std::path::Path;

use runnel_enrich::{Diagnostic, OperationKind, Source, Taxonomy, VersionChange, YamlNode};
use serde_json::{Map, Value, json};

use super::Target;
use crate::validate::{Valid, connection_value};

/// The default `write_mode` of the stub's table: the greatest `_runnel_enrich_enriched_at` wins a key.
const WRITE_MODE: &str = "append_deduped";
const DEFAULT_FORMAT: &str = "parquet";

/// The documents of the stub.
pub(crate) struct Stub {
    pub connection_id: String,
    /// The Connection document, to write as `<connection_id>.yaml` beside the connection.
    pub connection: String,
    /// The view manifest, to write as `manifests/<connection_id>/manifest.yaml` of the bundle.
    pub manifest: String,
}

fn problem(detail: impl Into<String>) -> Diagnostic {
    Diagnostic::new(
        "ENR-TAXONOMY-WRITE-FAILED",
        "taxonomy",
        "",
        "A taxonomy or backfill file could not be written.",
    )
    .with_detail(detail)
}

fn copy(from: &Value, key: &str, into: &mut Map<String, Value>) {
    if let Some(value) = from.get(key) {
        into.insert(key.to_owned(), value.clone());
    }
}

/// Where the origin of the view is: the destination of the connection.
fn origin(valid: &Valid, output_connection: &str) -> Result<Value, Diagnostic> {
    let loaded = &valid.loaded;
    let destination = loaded.plan.destination();
    let (bucket, prefix) = destination
        .map(|d| (d.bucket.clone(), d.prefix.clone()))
        .unwrap_or_default();
    let document = runnel_core::destinations::destination_document(&loaded.destination_bytes)
        .unwrap_or(Value::Null);
    let format = document
        .get("format")
        .and_then(Value::as_str)
        .unwrap_or(DEFAULT_FORMAT);
    let mut origin = Map::new();
    origin.insert("connection_id".to_owned(), json!(output_connection));
    if loaded.destination_type == crate::documents::LOCAL {
        let path = Path::new(&bucket);
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| problem(format!("the working directory: {}", e.kind())))?
                .join(path)
        };
        origin.insert("path".to_owned(), json!(absolute.display().to_string()));
    } else {
        origin.insert("bucket".to_owned(), json!(bucket));
        if !prefix.is_empty() {
            origin.insert("prefix".to_owned(), json!(prefix));
        }
    }
    origin.insert("format".to_owned(), json!(format));
    Ok(Value::Object(origin))
}

/// The stub for `target` once `taxonomy` is approved.
pub(crate) fn stub(
    valid: &Valid,
    target: &Target<'_>,
    taxonomy: &Taxonomy,
    destination: Option<&Value>,
) -> Result<Stub, Diagnostic> {
    let connection = connection_value(&valid.loaded);
    let main = connection
        .get("enrich")
        .ok_or_else(|| problem("the connection has no enrich block"))?;
    let operation = target.operation;
    let id = format!(
        "{}-reclassify-{}-v{}",
        valid.loaded.connection_id, operation.name, taxonomy.version
    );
    let table = format!("{}_v{}", operation.name, taxonomy.version);
    let stream = target.table;
    let version_column = format!("{}_taxonomy_version", operation.name);
    let output = valid
        .block
        .outputs
        .iter()
        .find(|o| o.table == target.table)
        .ok_or_else(|| problem("the table of the classification is not in the block"))?;
    let mut key = output.primary_key.clone();
    key.push(version_column);

    let from = match &operation.from {
        Source::Audio => "audio".to_owned(),
        Source::Operation(name) => format!("input.{name}"),
        Source::Input(column) => format!("input.{column}"),
    };
    let multi_label = matches!(
        &operation.kind,
        OperationKind::Classification(c) if c.multi_label
    );
    let mut classification = json!({
        "kind": "classification",
        "from": from,
        "taxonomy": {"file": target.file},
    });
    if multi_label {
        classification["multi_label"] = json!(true);
    }
    let mut enrich = Map::new();
    enrich.insert("stream".to_owned(), json!(stream));
    for key in ["audio", "model", "rate", "budget"] {
        copy(main, key, &mut enrich);
    }
    enrich.insert(
        "outputs".to_owned(),
        json!({
            table.clone(): {
                "primary_key": key,
                "operations": {operation.name.clone(): classification},
            }
        }),
    );
    let enrich = Value::Object(enrich);
    let streams = json!([{"name": stream, "sync_mode": "incremental"}]);
    let block = runnel_enrich::parse_enrich(&enrich, &json!({"streams": streams}), None).map_err(
        |found| {
            problem(
                found
                    .first()
                    .map_or_else(|| "the stub does not parse".to_owned(), ToString::to_string),
            )
        },
    )?;
    let mut schema = runnel_enrich::output_schema(&block, &table)
        .ok_or_else(|| problem("the stub has no schema for its table"))?;
    // The key columns are the input's: they keep the types the main table declares.
    let declared = main_schema(&connection, stream);
    for column in &output.primary_key {
        if let Some(property) = declared.and_then(|s| s.pointer(&format!("/properties/{column}"))) {
            schema["properties"][column] = property.clone();
        }
    }

    runnable(&mut schema);
    let settings = connection.get("output").cloned().unwrap_or(Value::Null);
    let setting = |name: &str, default: &str| {
        settings
            .get(name)
            .cloned()
            .unwrap_or_else(|| json!(default))
    };
    let mut entries = vec![
        ("api_version".to_owned(), YamlNode::text("runnel/v1")),
        ("kind".to_owned(), YamlNode::text("connection")),
        ("id".to_owned(), YamlNode::text(&id)),
        (
            "source".to_owned(),
            YamlNode::Map(vec![("manifest".to_owned(), YamlNode::text(&id))]),
        ),
    ];
    // The stub writes where the connection writes: it repeats the destination block.
    if let Some(destination) = destination {
        entries.push(("destination".to_owned(), YamlNode::of(destination)));
    }
    entries.push(("streams".to_owned(), YamlNode::of(&streams)));
    entries.push(("enrich".to_owned(), YamlNode::of(&enrich)));
    entries.push((
        "output".to_owned(),
        YamlNode::Map(vec![
            (
                "write_mode".to_owned(),
                YamlNode::of(&setting("write_mode", WRITE_MODE)),
            ),
            (
                "schema".to_owned(),
                YamlNode::of(settings.get("schema").unwrap_or(&json!({"type": "object"}))),
            ),
            (
                "stream_schemas".to_owned(),
                YamlNode::Map(vec![(table.clone(), YamlNode::of(&schema))]),
            ),
        ]),
    ));
    let mut header = format!(
        "# One-shot backfill written by `runnel-enrich taxonomy approve` for {}@{}.\n# It reclassifies the rows of {} with the approved taxonomy and writes them to the table {table},\n# keyed by the input key and the taxonomy version. The main table is not rewritten.\n# Run it once: runnel-enrich run --connection {id}.yaml --idempotency-key reclassify-{}-v{}\n",
        taxonomy.name, taxonomy.version, stream, operation.name, taxonomy.version
    );
    if let VersionChange::ReclassifySince(date) = &target.classification.on_version_change {
        header.push_str(&format!(
            "# The connection asks to reclassify only the rows since {date}. This stub reads the whole view,\n# because the enrich block has no row filter yet: take the rows since {date} when you read the table.\n"
        ));
    }
    if destination.is_none() {
        header.push_str("# TODO: add the `destination` block (the connection has none).\n");
    }
    let connection_text = format!("{header}{}", YamlNode::Map(entries).emit());

    let output_connection = format!("{}--{stream}", valid.loaded.connection_id);
    let view = YamlNode::Map(vec![
        ("api_version".to_owned(), YamlNode::text("runnel/v1")),
        ("kind".to_owned(), YamlNode::text("runnel-view")),
        (
            "origin".to_owned(),
            YamlNode::of(&origin(valid, &output_connection)?),
        ),
        (
            "streams".to_owned(),
            YamlNode::List(vec![YamlNode::Map(vec![(
                "name".to_owned(),
                YamlNode::text(stream),
            )])]),
        ),
    ])
    .emit();
    Ok(Stub {
        connection_id: id,
        connection: connection_text,
        manifest: view,
    })
}

fn main_schema<'a>(connection: &'a Value, table: &str) -> Option<&'a Value> {
    connection.pointer(&format!("/output/stream_schemas/{table}"))
}

/// Rewrites the engine's schema into the form the output writer reads: a column that may be null
/// is `{type: T, nullable: true}`, not a union with `null`, and `required` names a column once.
fn runnable(schema: &mut Value) {
    if let Some(Value::Object(properties)) = schema.get_mut("properties") {
        for property in properties.values_mut() {
            let Some(kinds) = property.get("type").and_then(Value::as_array).cloned() else {
                continue;
            };
            let named: Vec<&Value> = kinds.iter().filter(|k| *k != "null").collect();
            if let (Some(kind), true) = (named.first(), kinds.len() != named.len()) {
                property["type"] = (*kind).clone();
                property["nullable"] = json!(true);
                if let Some(options) = property.get_mut("enum").and_then(Value::as_array_mut) {
                    options.retain(|option| !option.is_null());
                }
            }
        }
    }
    if let Some(Value::Array(required)) = schema.get_mut("required") {
        let mut seen = std::collections::BTreeSet::new();
        required.retain(|name| seen.insert(name.to_string()));
    }
}
