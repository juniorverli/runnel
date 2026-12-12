//! The Runnel Transform stage `connection add --with transform` writes: the streams it reads, one output table
//! for each with a starter SQL file, the primary key, and the table's schema.
use super::{Built, Problem, StreamInfo};
use serde_json::{Map, Value, json};
use std::path::PathBuf;

/// The most characters of a table name a starter SQL file is written for.
const MAX_TABLE_NAME: usize = 64;

/// The flags of the Runnel Transform stage.
#[derive(Default)]
pub(super) struct Flags {
    pub(super) stage: Option<String>,
    pub(super) inputs: Vec<String>,
    pub(super) tables: Vec<String>,
    pub(super) keys: Vec<String>,
}

/// One input of the stage.
struct Input {
    stream: String,
    connection: Option<String>,
    relation: String,
}

impl Input {
    /// The input as the stage writes it: `connection` and `as` only when they say something.
    fn value(&self) -> Value {
        let mut input = Map::new();
        if let Some(connection) = &self.connection {
            input.insert("connection".to_owned(), json!(connection));
        }
        input.insert("stream".to_owned(), json!(self.stream));
        if self.relation != self.stream {
            input.insert("as".to_owned(), json!(self.relation));
        }
        Value::Object(input)
    }
}

/// A table name that is also a safe file name and a plain SQL identifier.
fn valid_table(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first == '_')
        && name.len() <= MAX_TABLE_NAME
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn quoted(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn property_names(schema: &Value) -> Vec<String> {
    schema["properties"]
        .as_object()
        .map(|properties| properties.keys().cloned().collect())
        .unwrap_or_default()
}

/// The deduplication key of a table: the source's primary key, or the schema's required columns.
fn key_columns(stream: &StreamInfo, columns: &[String]) -> Option<Vec<String>> {
    let usable = |key: &[String]| !key.is_empty() && key.iter().all(|c| columns.contains(c));
    let declared: Vec<String> = stream
        .primary_key
        .iter()
        .filter_map(|path| match path.as_slice() {
            [column] => Some(column.clone()),
            _ => None,
        })
        .collect();
    if usable(&declared) && declared.len() == stream.primary_key.len() {
        return Some(declared);
    }
    let required: Vec<String> = stream
        .schema
        .as_ref()
        .and_then(|schema| schema["required"].as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    usable(&required).then_some(required)
}

fn starter_sql(relation: &str, columns: &[String]) -> String {
    let list: Vec<String> = columns
        .iter()
        .map(|column| format!("  {}", quoted(column)))
        .collect();
    format!(
        "-- Runnel Transform starter for stream `{relation}`. Edit freely: rename, cast and filter columns.\n\
         -- `{relation}` is the raw relation: the rows the raw connection committed.\n\
         SELECT\n{}\nFROM {relation}\n",
        list.join(",\n")
    )
}

/// `NAME=VALUE` as the pair, or a refusal naming the flag.
fn pair<'a>(flag: &str, text: &'a str) -> Result<(&'a str, &'a str), Problem> {
    text.split_once('=')
        .ok_or_else(|| Problem::refused(format!("{flag} takes NAME=VALUE, not {text:?}")))
}

pub(super) fn build(
    connection_id: &str,
    streams: &[StreamInfo],
    selected: &[String],
    flags: &Flags,
) -> Result<Built, Problem> {
    let id = flags
        .stage
        .clone()
        .unwrap_or_else(|| format!("{connection_id}-transform"));
    // Each input: the stream, the Connection that committed it when it is another one, and the
    // relation the SQL reads it as.
    let mut inputs: Vec<Input> = Vec::new();
    for text in &flags.inputs {
        let (place, relation) = match text.split_once('=') {
            Some((place, relation)) => (place, Some(relation)),
            None => (text.as_str(), None),
        };
        let (connection, stream) = match place.split_once(':') {
            Some((connection, stream)) => (Some(connection), stream),
            None => (None, place),
        };
        if connection.is_none() && !selected.iter().any(|name| name == stream) {
            return Err(Problem::coded(
                "RNL-STAGE-INPUT-INVALID",
                format!("--transform-input {text:?} is not a stream this Connection selects"),
            ));
        }
        inputs.push(Input {
            stream: stream.to_owned(),
            connection: connection.map(str::to_owned),
            relation: relation.unwrap_or(stream).to_owned(),
        });
    }
    if inputs.is_empty() {
        inputs = selected
            .iter()
            .map(|stream| Input {
                stream: stream.clone(),
                connection: None,
                relation: stream.clone(),
            })
            .collect();
    }
    // One table for each input of the Connection's own, named after its relation, unless
    // --transform-table names them. A starter is written from the stream's declared columns, which
    // only the Connection's own source gives.
    let mut tables: Vec<(String, String)> = Vec::new();
    for entry in &flags.tables {
        let (table, relation) = pair("--transform-table", entry)?;
        if !inputs.iter().any(|input| input.relation == relation) {
            return Err(Problem::coded(
                "RNL-STAGE-INPUT-INVALID",
                format!("--transform-table {entry:?}: {relation:?} is not an input of the stage"),
            ));
        }
        tables.push((table.to_owned(), relation.to_owned()));
    }
    if tables.is_empty() {
        tables = inputs
            .iter()
            .filter(|input| input.connection.is_none())
            .map(|input| (input.relation.clone(), input.relation.clone()))
            .collect();
    }
    if tables.is_empty() {
        return Err(Problem::refused(
            "the stage reads no stream of this Connection, so no starter table can be written: add one of its streams with --transform-input",
        ));
    }
    let mut keys = Map::new();
    for entry in &flags.keys {
        let (table, columns) = pair("--transform-key", entry)?;
        keys.insert(
            table.to_owned(),
            json!(columns.split(',').map(str::to_owned).collect::<Vec<_>>()),
        );
    }
    let mut outputs = Map::new();
    let mut files = Vec::new();
    for (table, relation) in &tables {
        if !valid_table(table) {
            return Err(Problem::refused(format!(
                "{table:?} cannot name a Runnel Transform table: use lower-case letters, digits and '_' (at most {MAX_TABLE_NAME} characters, not starting with a digit)"
            )));
        }
        let input = inputs
            .iter()
            .find(|input| &input.relation == relation)
            .expect("a table names an input");
        if input.connection.is_some() {
            return Err(Problem::refused(format!(
                "--transform-table {table}={relation}: {relation:?} is a stream of another Connection, whose columns this command does not read; name a stream of this Connection, and join the other in the SQL"
            )));
        }
        let stream = streams
            .iter()
            .find(|stream| stream.name == input.stream)
            .ok_or_else(|| {
                Problem::refused(format!("the source offers no stream {:?}", input.stream))
            })?;
        let schema = stream.schema.clone().unwrap_or(Value::Null);
        let columns = property_names(&schema);
        if columns.is_empty() {
            return Err(Problem::refused(format!(
                "stream {relation:?} declares no columns, so there is nothing to select for its Runnel Transform table"
            )));
        }
        let key = match keys.get(table) {
            Some(key) => key.clone(),
            None => json!(key_columns(stream, &columns).ok_or_else(|| Problem::refused(format!(
                "stream {relation:?} has no primary key and no required columns to deduplicate on: name the key with --transform-key {table}=COLUMN"
            )))?),
        };
        let sql = format!("sql/{table}.sql");
        outputs.insert(
            table.clone(),
            json!({"sql": sql, "primary_key": key, "schema": schema}),
        );
        files.push((PathBuf::from(sql), starter_sql(relation, &columns)));
    }
    Ok(Built {
        id,
        fields: vec![
            (
                "inputs".to_owned(),
                Value::Array(inputs.iter().map(Input::value).collect()).to_string(),
            ),
            ("outputs".to_owned(), Value::Object(outputs).to_string()),
        ],
        files,
        table: None,
    })
}
