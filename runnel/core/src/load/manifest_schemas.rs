//! The schema a stream is written with when the connection declares none: the one its source
//! declares for it. A schema the connection does declare is checked against the source's, so a
//! column whose type no record can have is refused by `validate` and not by the first record.
use super::*;

/// The code of a declared output schema that contradicts the source's schema of the stream.
const INCOMPATIBLE: &str = "RNL-DESTINATION-SCHEMA-INCOMPATIBLE";

/// One selected stream: where the connection selects it and what the source declares for it.
struct Selected<'a> {
    index: usize,
    name: &'a str,
    /// The source's schema of the stream, when it declares a usable one.
    declared: Option<Value>,
}

/// Fill the merged `destination` of a manifest source with the schemas its streams are written
/// with by default, and refuse a declared schema that contradicts the manifest. Returns whether
/// `destination` changed.
///
/// A connection with a `runnel-transform` or an `enrich` block is left as written: its schemas are those
/// of its output tables. While HTTP-resolved dynamic streams are still stand-ins (`resolved` is
/// false) a selected stream the source does not name yet is written as an open object.
pub(super) fn apply_manifest_schemas(
    source: &Value,
    connection: &Value,
    destination: &mut Value,
    resolved: bool,
) -> Result<bool, ValidationFailure> {
    if connection.get("transform").is_some() || connection.get("enrich").is_some() {
        return Ok(false);
    }
    let streams = source.get("streams").and_then(Value::as_array);
    let selected = connection
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(index, selection)| {
            let wanted = crate::stream_descriptor(selection)?;
            let found = streams.into_iter().flatten().find(|stream| {
                crate::stream_descriptor(stream).is_some_and(|declared| declared == wanted)
            });
            let declared = match found {
                Some(stream) => manifest_schema(stream),
                None if !resolved => Some(serde_json::json!({"type": "object"})),
                None => None,
            };
            Some(Selected {
                index,
                name: selection.get("name")?.as_str()?,
                declared,
            })
        })
        .collect::<Vec<_>>();
    let schemas: Vec<Option<Value>> = selected.iter().map(|s| s.declared.clone()).collect();
    let names: Vec<&str> = selected.iter().map(|s| s.name).collect();
    refuse_incompatible(&selected, destination)?;
    let per_stream = destination
        .get("type")
        .and_then(Value::as_str)
        .and_then(destinations::registered)
        .is_some_and(|registration| {
            registration
                .contract
                .allowed_fields()
                .contains(&"stream_schemas")
        })
        && destination.get("decimal").is_none();
    Ok(crate::documents::default_output_schemas(
        destination,
        &names,
        &schemas,
        per_stream,
    ))
}

/// The schema a manifest stream declares, when it is an object schema a destination can compile.
fn manifest_schema(stream: &Value) -> Option<Value> {
    let loader = stream.get("schema_loader")?;
    if loader.get("type").and_then(Value::as_str) != Some("InlineSchemaLoader") {
        return None;
    }
    let mut schema = loader.get("schema")?.clone();
    execution::dedupe_schema_types(&mut schema);
    (schema.get("type").and_then(Value::as_str) == Some("object")
        && jsonschema::validator_for(&schema).is_ok())
    .then_some(schema)
}

/// Refuse a schema the connection declares for a stream when one of its columns has a type no
/// value of the manifest's column can have.
fn refuse_incompatible(
    selected: &[Selected<'_>],
    destination: &Value,
) -> Result<(), ValidationFailure> {
    let mut errors = Vec::new();
    for stream in selected {
        let Some(declared) = &stream.declared else {
            continue;
        };
        let own = destination
            .get("stream_schemas")
            .and_then(|schemas| schemas.get(stream.name));
        let (written, base) = match (own, destination.get("schema")) {
            (Some(schema), _) => (schema, format!("/streams/{}/schema", stream.index)),
            (None, Some(schema)) => (schema, "/output/schema".to_owned()),
            (None, None) => continue,
        };
        let mut paths = Vec::new();
        contradictions(declared, written, &base, &mut paths);
        errors.extend(paths.into_iter().map(|path| {
            diagnostic(
                INCOMPATIBLE,
                "connection",
                path,
                "The output schema gives this column a type that no value of the manifest's schema for the stream can have.",
            )
        }));
    }
    // One `output.schema` is checked once per stream: report each column once.
    let mut reported = BTreeSet::new();
    errors.retain(|error| reported.insert(error.path.clone()));
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ValidationFailure(errors))
    }
}

/// The JSON types a schema allows, without `null`; `None` when it does not say.
fn types(schema: &Value) -> Option<BTreeSet<&str>> {
    let found: BTreeSet<&str> = match schema.get("type")? {
        Value::String(kind) => [kind.as_str()].into(),
        Value::Array(kinds) => kinds.iter().filter_map(Value::as_str).collect(),
        _ => return None,
    };
    Some(found.into_iter().filter(|kind| *kind != "null").collect())
}

/// The paths, below `base`, of the columns of `written` whose types share no value with the same
/// column of `declared`. An integer is a number, so those two overlap.
fn contradictions(declared: &Value, written: &Value, base: &str, paths: &mut Vec<String>) {
    let (Some(declared), Some(written)) = (
        declared.get("properties").and_then(Value::as_object),
        written.get("properties").and_then(Value::as_object),
    ) else {
        return;
    };
    for (name, column) in written {
        let Some(source) = declared.get(name) else {
            continue;
        };
        let path = format!(
            "{base}/properties/{}",
            crate::documents::pointer_segment(name)
        );
        let (Some(from), Some(to)) = (types(source), types(column)) else {
            continue;
        };
        if from.is_empty() || to.is_empty() {
            continue;
        }
        let numeric =
            |kinds: &BTreeSet<&str>| kinds.contains("integer") || kinds.contains("number");
        if from.is_disjoint(&to) && !(numeric(&from) && numeric(&to)) {
            paths.push(path);
        } else if from.contains("object") && to.contains("object") {
            contradictions(source, column, &path, paths);
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/load/manifest_schemas/tests.rs"]
mod tests;
