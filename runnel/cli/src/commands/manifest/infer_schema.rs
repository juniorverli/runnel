//! `runnel manifest infer-schema`: infer Draft-07 JSON Schema from a bounded sample read.
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use chrono::{DateTime, NaiveDate};
use runnel_core::execution::Limits;
use runnel_core::read_document_value;
use serde_json::{Map, Value, json};

const MAX_PAGES_CAP: usize = 10;
const MAX_RECORDS_CAP: usize = 5_000;
const MAX_SCHEMA_DEPTH: usize = 32;

#[derive(clap::Args)]
pub(crate) struct InferSchemaArgs {
    /// The Connection document: the manifest it names, under `manifests/<id>/manifest.yaml` of its bundle, is read and annotated.
    #[arg(long)]
    connection: PathBuf,
    /// Infer schema only for this stream: its name, or NAMESPACE/NAME (defaults to all selected streams).
    #[arg(long)]
    stream: Option<String>,
    /// Maximum pages to read per stream (default 3, max 10).
    #[arg(long, default_value_t = 3)]
    max_pages: usize,
    /// Maximum total records to sample (default 500, max 5000).
    #[arg(long, default_value_t = 500)]
    max_records: usize,
    /// Update the Connection's manifest in place.
    #[arg(long, conflicts_with = "output")]
    write: bool,
    /// Write the updated manifest to this path instead of stdout.
    #[arg(long)]
    output: Option<PathBuf>,
}

pub(super) fn run(args: InferSchemaArgs) -> Result<(), String> {
    if args.max_pages == 0 || args.max_pages > MAX_PAGES_CAP {
        return Err(format!(
            "RNL-MANIFEST-INFER-LIMIT: --max-pages must be between 1 and {MAX_PAGES_CAP}."
        ));
    }
    if args.max_records == 0 || args.max_records > MAX_RECORDS_CAP {
        return Err(format!(
            "RNL-MANIFEST-INFER-LIMIT: --max-records must be between 1 and {MAX_RECORDS_CAP}."
        ));
    }

    let (source, connection) = super::connection_manifest(&args.connection)?;
    let mut manifest =
        read_document_value(&source, "source").map_err(|failure| failure.to_string())?;
    runnel_core::adapters::require_runnel_manifest(&manifest).map_err(|error| {
        runnel_core::ValidationFailure(vec![error])
            .to_string()
            .trim_end()
            .to_owned()
    })?;
    // `--stream` names one stream, or NAMESPACE/NAME; a bare name that streams of several namespaces
    // share names all of them, each inferred from its own records.
    let targets = args
        .stream
        .as_deref()
        .map(|target| super::locate_streams(&manifest, target))
        .transpose()?;

    let limits = Limits {
        pages: args.max_pages,
        records: args.max_records,
        ..Limits::default()
    };

    let mut http = crate::commands::source_client(runnel_core::read_connection_transport(Some(
        &args.connection,
    )))
    .map_err(|error| error.to_string())?;
    let mut secrets = crate::commands::composition::secrets().map_err(|error| error.to_string())?;
    let mut clock = runnel_core::execution::SystemClock::default();

    let loaded = runnel_core::load_source_read_with_ports(
        &source,
        connection.clone(),
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(|failure| failure.to_string())?;
    crate::commands::insecure_transport::warn_on_stderr(loaded.plan.insecure_http_hosts());

    let records_out = sample_records(
        &loaded.plan,
        &loaded.resolver_secret_pins,
        loaded.remaining_execution_limits(&limits),
        &mut http,
        &mut secrets,
        &mut clock,
    )?;

    // Records are grouped by the stream's full key, its namespace and its name: two streams of one
    // name in different namespaces have schemas of their own.
    let mut grouped: BTreeMap<(Option<String>, String), Vec<Value>> = BTreeMap::new();
    for (key, record) in records_out {
        let (namespace, name) = crate::commands::read::decode_stream_key(&key);
        if targets.as_ref().is_some_and(|targets| {
            !targets
                .iter()
                .any(|(own, declared, _)| *own == namespace && *declared == name)
        }) {
            continue;
        }
        grouped.entry((namespace, name)).or_default().push(record);
    }

    if let Some(target) = args.stream.as_deref()
        && grouped.is_empty()
    {
        return Err(format!(
            "RNL-MANIFEST-INFER-NO-RECORDS: sample read returned 0 records for stream '{target}'."
        ));
    }
    if grouped.is_empty() {
        return Err(
            "RNL-MANIFEST-INFER-NO-RECORDS: sample read returned 0 records; cannot infer schema."
                .to_owned(),
        );
    }

    let is_native = manifest.get("kind").and_then(Value::as_str) == Some("manifest");
    let mut summaries = Vec::new();
    let streams = manifest
        .get_mut("streams")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| "RNL-MANIFEST-INVALID: manifest must contain a streams array.".to_owned())?;

    for stream in streams.iter_mut() {
        let Some(name) = stream
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_owned)
        else {
            continue;
        };
        let namespace = stream
            .get("namespace")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let Some(records) = grouped.get(&(namespace.clone(), name.clone())) else {
            continue;
        };
        let schema = infer_stream_schema(records);
        let prop_count = schema
            .get("properties")
            .and_then(Value::as_object)
            .map_or(0, Map::len);
        if is_native {
            stream["schema"] = schema;
        } else {
            stream["schema_loader"] = json!({
                "type": "InlineSchemaLoader",
                "schema": schema,
            });
        }
        let label = namespace.map_or(name.clone(), |namespace| format!("{namespace}.{name}"));
        summaries.push((label, records.len(), prop_count));
    }

    let yaml_text = super::serialize_yaml_clean(&manifest)?;
    super::validate_manifest_offline(&yaml_text, &connection)?;
    super::write_or_print_manifest(&source, args.output.as_deref(), args.write, &yaml_text)?;

    for (name, record_count, prop_count) in summaries {
        eprintln!(
            "inferred schema for stream '{name}' from {record_count} records ({prop_count} top-level properties)"
        );
    }
    Ok(())
}

fn sample_records(
    plan: &runnel_core::execution::ExecutionPlan,
    resolver_secret_pins: &BTreeMap<String, String>,
    remaining_limits: Limits,
    http: &mut dyn runnel_core::execution::HttpPort,
    secrets: &mut dyn runnel_core::execution::SecretPort,
    clock: &mut dyn runnel_core::execution::Clock,
) -> Result<Vec<(String, Value)>, String> {
    let stream_descriptors = plan.selected_stream_descriptors();
    let stream_names: BTreeMap<usize, &str> = stream_descriptors
        .iter()
        .map(|d| (d.source_index, d.stream_key.as_str()))
        .collect();
    let mut sink = SampleSink::new(remaining_limits.records);
    let context = runnel_core::sources::SourceRunContext {
        config: plan.source_config(),
        secret_references: plan.secret_references(),
        selected_streams: stream_descriptors.clone(),
        adapter_plan: plan.source_adapter_plan(),
        committed_cursor_states: BTreeMap::new(),
        limits: &remaining_limits,
        mode: runnel_core::execution::Mode::Read,
        allow_incremental: false,
        pins: resolver_secret_pins,
        http,
        secrets,
        clock,
        sink: &mut sink,
        lease_supervisor: None,
        cancellation: None,
    };
    let outcome = runnel_core::sources::execute_selected(plan, plan.source_type(), context);
    match outcome {
        Ok(_) => {}
        Err(
            runnel_core::execution::ExecutionError::Budget
            | runnel_core::execution::ExecutionError::Sink,
        ) if sink.hit_limit && !sink.records.is_empty() => {}
        Err(err) => return Err(err.to_string()),
    }
    let mut out = Vec::new();
    for (index, record) in sink.records {
        if let Some(key) = stream_names.get(&index) {
            out.push(((*key).to_owned(), record));
        }
    }
    Ok(out)
}

struct SampleSink {
    records: Vec<(usize, Value)>,
    max_records: usize,
    hit_limit: bool,
}

impl SampleSink {
    fn new(max_records: usize) -> Self {
        Self {
            records: Vec::new(),
            max_records,
            hit_limit: false,
        }
    }
}

impl runnel_core::execution::RecordSink for SampleSink {
    fn page(
        &mut self,
        stream_index: usize,
        records: &[Value],
    ) -> Result<(), runnel_core::execution::ExecutionError> {
        for record in records {
            if self.records.len() >= self.max_records {
                self.hit_limit = true;
                return Err(runnel_core::execution::ExecutionError::Budget);
            }
            self.records.push((stream_index, record.clone()));
        }
        if self.records.len() >= self.max_records {
            self.hit_limit = true;
            return Err(runnel_core::execution::ExecutionError::Budget);
        }
        Ok(())
    }
}

/// Structural JSON Schema accumulator. Never retains sample values, enums, or examples.
#[derive(Default)]
struct SchemaAcc {
    nullable: bool,
    types: BTreeSet<PrimitiveType>,
    string_format: StringFormatState,
    object_count: usize,
    properties: BTreeMap<String, (usize, SchemaAcc)>,
    saw_array: bool,
    array_items: Option<Box<SchemaAcc>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum PrimitiveType {
    Boolean,
    Integer,
    Number,
    String,
}

impl PrimitiveType {
    fn as_str(self) -> &'static str {
        match self {
            Self::Boolean => "boolean",
            Self::Integer => "integer",
            Self::Number => "number",
            Self::String => "string",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum StringFormatState {
    #[default]
    Unseen,
    Date,
    DateTime,
    Plain,
}

impl StringFormatState {
    fn observe(&mut self, value: &str) {
        let detected = classify_string_format(value);
        *self = match (*self, detected) {
            (Self::Unseen, next) => next,
            (a, b) if a == b => a,
            (Self::Date | Self::DateTime, Self::Date | Self::DateTime) => Self::DateTime,
            _ => Self::Plain,
        };
    }

    fn as_format(self) -> Option<&'static str> {
        match self {
            Self::Date => Some("date"),
            Self::DateTime => Some("date-time"),
            Self::Unseen | Self::Plain => None,
        }
    }
}

fn classify_string_format(s: &str) -> StringFormatState {
    if s.len() == 10 && NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok() {
        return StringFormatState::Date;
    }
    if s.len() >= 20 && DateTime::parse_from_rfc3339(s).is_ok() {
        return StringFormatState::DateTime;
    }
    StringFormatState::Plain
}

impl SchemaAcc {
    fn observe(&mut self, value: &Value, depth: usize) {
        if depth >= MAX_SCHEMA_DEPTH {
            return;
        }
        match value {
            Value::Null => {
                self.nullable = true;
            }
            Value::Bool(_) => {
                self.types.insert(PrimitiveType::Boolean);
            }
            Value::Number(num) => {
                if num.is_i64() || num.is_u64() {
                    if !self.types.contains(&PrimitiveType::Number) {
                        self.types.insert(PrimitiveType::Integer);
                    }
                } else {
                    self.types.remove(&PrimitiveType::Integer);
                    self.types.insert(PrimitiveType::Number);
                }
            }
            Value::String(text) => {
                self.types.insert(PrimitiveType::String);
                self.string_format.observe(text);
            }
            Value::Array(items) => {
                self.saw_array = true;
                let item_acc = self
                    .array_items
                    .get_or_insert_with(|| Box::new(SchemaAcc::default()));
                for item in items {
                    item_acc.observe(item, depth + 1);
                }
            }
            Value::Object(map) => {
                self.object_count += 1;
                for (key, field_val) in map {
                    let entry = self
                        .properties
                        .entry(key.clone())
                        .or_insert_with(|| (0, SchemaAcc::default()));
                    entry.0 += 1;
                    entry.1.observe(field_val, depth + 1);
                }
            }
        }
    }

    fn to_json_schema(&self, top_level: bool) -> Value {
        let mut type_names: Vec<&'static str> = self.types.iter().map(|t| t.as_str()).collect();
        if self.saw_array {
            type_names.push("array");
        }
        if self.object_count > 0 {
            type_names.push("object");
        }

        let mut out = Map::new();
        if top_level {
            out.insert(
                "$schema".to_owned(),
                Value::String("http://json-schema.org/draft-07/schema#".to_owned()),
            );
        }

        if type_names.is_empty() {
            if self.nullable {
                out.insert("type".to_owned(), Value::String("null".to_owned()));
            }
            return Value::Object(out);
        }

        if type_names.len() == 1 && !self.nullable {
            out.insert("type".to_owned(), Value::String(type_names[0].to_owned()));
        } else {
            let mut arr: Vec<Value> = type_names
                .iter()
                .map(|t| Value::String((*t).to_owned()))
                .collect();
            if self.nullable {
                arr.push(Value::String("null".to_owned()));
            }
            out.insert("type".to_owned(), Value::Array(arr));
        }

        if self.types.len() == 1
            && self.types.contains(&PrimitiveType::String)
            && !self.saw_array
            && self.object_count == 0
            && let Some(fmt) = self.string_format.as_format()
        {
            out.insert("format".to_owned(), Value::String(fmt.to_owned()));
        }

        if self.saw_array {
            let items_schema = self
                .array_items
                .as_ref()
                .map_or_else(|| json!({}), |acc| acc.to_json_schema(false));
            out.insert("items".to_owned(), items_schema);
        }

        if self.object_count > 0 {
            let mut props = Map::new();
            for (key, (seen_count, acc)) in &self.properties {
                let mut field_schema = acc.to_json_schema(false);
                if *seen_count < self.object_count {
                    mark_nullable(&mut field_schema);
                }
                props.insert(key.clone(), field_schema);
            }
            out.insert("properties".to_owned(), Value::Object(props));
            out.insert("additionalProperties".to_owned(), Value::Bool(true));
        }

        Value::Object(out)
    }
}

fn mark_nullable(schema: &mut Value) {
    let Some(obj) = schema.as_object_mut() else {
        return;
    };
    match obj.get_mut("type") {
        Some(Value::String(single)) if single != "null" => {
            let first = Value::String(single.clone());
            obj.insert(
                "type".to_owned(),
                Value::Array(vec![first, Value::String("null".to_owned())]),
            );
        }
        Some(Value::Array(arr)) if !arr.iter().any(|v| v.as_str() == Some("null")) => {
            arr.push(Value::String("null".to_owned()));
        }
        _ => {}
    }
}

pub(crate) fn infer_stream_schema(records: &[Value]) -> Value {
    let mut acc = SchemaAcc::default();
    for record in records {
        acc.observe(record, 0);
    }
    acc.to_json_schema(true)
}
