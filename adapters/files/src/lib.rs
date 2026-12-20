//! The `files` source family. A run lists the Parquet objects under each stream's object-storage
//! prefix, reads the ones its cursor has not consumed (new names, and names rewritten with a new
//! generation), and hands their rows to the sink as Arrow batches.
//!
//! The objects can be written by anything: no Runnel commit has to exist, and the rows carry no
//! Runnel control column. The family names no storage provider: the composition root registers the
//! URI schemes it can open and an opener that returns a [`SourceObjectStore`] for a bucket, given
//! the settings of the run (the pipeline's source `config` and the secret it names, see
//! [`store_settings`]).
//!
//! The source document is native:
//!
//! ```yaml
//! api_version: runnel/v1
//! kind: files
//! format: parquet
//! streams:
//!   - name: orders
//!     path: gs://raw-bucket/exports/orders/
//!     primary_key: [order_id]   # optional; required when the destination deduplicates
//!     columns:                  # optional; without it the stream reads the objects' own columns
//!       - {name: order_id, type: integer, nullable: false}
//!       - {name: customer, type: string}
//! ```
//!
//! A stream that declares `columns` reads exactly those columns: see [`columns`] for the types and
//! for which Parquet types an object may hold them in.
//!
//! Objects are read in the order `(update time, name, generation)` the store reports, one at a time,
//! each under its own budget. The cursor is the set of consumed objects; see [`cursor`] for its
//! bound and why it is atomic with the run's commit. A deleted object is not detected, and its rows
//! stay wherever an earlier run wrote them. A rewritten object is read again in full.
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use runnel_core::Diagnostic;
use runnel_core::commit::{
    CommitError, CursorStateKind, MAX_OBJECT_BYTES, MAX_OBJECT_RECORDS, StagedListing,
};
use runnel_core::execution::{ExecutionError, ExecutionOutcome, Limits, SyncMode};
use runnel_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceCursorKind, SourceDocumentPlan,
    SourceObjectStore, SourceRunContext, SourceStreamDefinition,
};
use serde_json::{Map, Value, json};

pub mod columns;
pub mod cursor;
pub mod decode;
mod decode_avro;
mod decode_csv;
mod decode_json;
mod decode_orc;
pub mod decode_tabular;
mod decode_xlsx;
pub mod format;
pub mod local_store;
mod location;
pub mod store_settings;

use columns::Declared;
use cursor::{MAX_LISTED_OBJECTS, Records, Token, object_id};
use decode::{DecodeBudget, DecodeError};
pub use format::{Format, FormatOptions};
pub use local_store::LocalDirectorySourceStore;
pub use store_settings::{ConfiguredStoreOpener, StoreSettings};

pub const SOURCE_TYPE: &str = "files";

/// The `kind` a files document declares.
const DOCUMENT_KIND: &str = "files";
/// The only `api_version` a files document may declare.
const API_VERSION: &str = runnel_core::product::document::API_VERSION;
/// The only object format the family reads.
pub const FORMAT: &str = "parquet";
/// The cursor field each stream declares. The cursor is the family's own token; no row holds it.
const CURSOR_FIELD: &str = "files_object";
const MAX_STREAMS: usize = 256;
/// The most columns a stream's primary key names.
const MAX_KEY_COLUMNS: usize = 16;
/// Ceiling on the memory of decoding one object. The run's memory share lowers it.
const OBJECT_MEMORY_BYTES: usize = 512 * 1024 * 1024;
/// The longest one listing or one object read may take, before the lease bounds it. Each call is
/// bounded with the lease's `bound_effect_timeout`: a read that starts just before the renewal
/// point runs past it rather than getting the sliver left (which failed a run of a few hundred
/// objects at the first renewal point, about 30 s in), and the next call renews.
const STORE_TIMEOUT: Duration = Duration::from_secs(60);

/// Opens the store of one bucket for a URI scheme the composition root registered.
pub type StoreOpener =
    Arc<dyn Fn(&str, &str) -> Result<Box<dyn SourceObjectStore>, ExecutionError> + Send + Sync>;

/// The `files` source family, reading through the stores its opener returns.
pub struct FilesSource {
    schemes: &'static [&'static str],
    open: ConfiguredStoreOpener,
}

/// Register the family in the process composition root, for the URI `schemes` the opener opens.
/// The opener is given the bucket only: use [`register_configured`] for a store that reads the
/// pipeline's settings. Registration is idempotent: the first registration wins.
pub fn register(
    schemes: &'static [&'static str],
    open: StoreOpener,
) -> Result<bool, sources::RegistrationError> {
    register_configured(
        schemes,
        Arc::new(move |scheme: &str, bucket: &str, _: &StoreSettings| open(scheme, bucket)),
    )
}

/// Register the family for the URI `schemes` its opener opens, the opener being given the settings
/// of each run (the pipeline's source `config`, and the secret it names, resolved). Registration
/// is idempotent: the first registration wins.
pub fn register_configured(
    schemes: &'static [&'static str],
    open: ConfiguredStoreOpener,
) -> Result<bool, sources::RegistrationError> {
    sources::register(Arc::new(FilesSource { schemes, open }))
}

impl SourceAdapter for FilesSource {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "region": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 32,
                        "description": "s3:// paths: the AWS region of the bucket, as the S3 destination's region. Without it the AWS environment (AWS_REGION, then AWS_DEFAULT_REGION) decides, else us-east-1."
                    },
                    "endpoint": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 2048,
                        "description": "s3:// and az:// paths: the origin of an S3-compatible or Blob-compatible service, as the destination's endpoint. Without it the public service of the cloud is used."
                    },
                    "allow_insecure_loopback": {
                        "type": "boolean",
                        "default": false,
                        "description": "s3:// and az:// paths: allow plain http to a loopback endpoint (an emulator), as the destination's setting of the same name."
                    },
                    "account": {
                        "type": "string",
                        "minLength": 3,
                        "maxLength": 24,
                        "description": "az:// paths: the storage account; the path names the container only. Required when a stream has an az:// path."
                    },
                    "auth": {
                        "type": "string",
                        "enum": ["shared_key", "sas", "workload_identity", "managed_identity"],
                        "description": "az:// paths: how requests are authorized, as the Azure Blob Storage destination's auth. Default shared_key."
                    },
                    "client_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 256,
                        "description": "az:// paths: the client id of a user-assigned managed identity (auth: managed_identity only)."
                    },
                    "secret": {
                        "type": "string",
                        "minLength": 1,
                        "description": "az:// paths: the account key (auth: shared_key) or the shared access signature (auth: sas). Supply using source.secrets.secret."
                    }
                }
            }
        }))
    }

    fn compile_source_document(
        &self,
        source_document: &Value,
        pipeline: &Value,
    ) -> Result<SourceDocumentPlan, Diagnostic> {
        let plan = compile_document(source_document, self.schemes)?;
        store_settings::check(&plan.adapter_plan, pipeline)?;
        Ok(plan)
    }

    fn execute(
        &self,
        mut context: SourceRunContext<'_>,
    ) -> Result<ExecutionOutcome, ExecutionError> {
        // The secret a store takes (an account key or a signature) is resolved once, before any
        // store is opened, and its version is recorded with the run as every source's is.
        let (settings, pins) =
            runnel_core::sources::failure::with_step(SOURCE_TYPE, step::SECRET, |_| {
                store_settings::resolve(&mut context)
            })?;
        if let Some(lease) = context.lease_supervisor.as_deref_mut()
            && !pins.is_empty()
        {
            lease.record_secret_versions(&pins, context.clock.now())?;
        }
        let configured = Arc::clone(&self.open);
        let open: StoreOpener =
            Arc::new(move |scheme: &str, bucket: &str| configured(scheme, bucket, &settings));
        let mut outcome = execute(&open, context)?;
        outcome.secret_pins.extend(pins);
        Ok(outcome)
    }
}

/// Why a run of the family stopped, with its registered code. Kept for the thread that ran it, so a
/// caller can name the refusal; the line is also printed on standard error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub path: String,
    pub message: &'static str,
    /// The object and generation the refusal is about, and what differs, when it is about one.
    pub detail: Option<String>,
}

thread_local! {
    static REFUSAL: RefCell<Option<Refusal>> = const { RefCell::new(None) };
}

/// The last refusal of a run on this thread, taken.
pub fn take_refusal() -> Option<Refusal> {
    REFUSAL.with(|refusal| refusal.borrow_mut().take())
}

/// Records and prints a run's refusal. Object names and column names are printed; no cell value is.
pub(crate) fn refuse(
    code: &'static str,
    at: &'static str,
    path: &str,
    message: &'static str,
    detail: Option<String>,
) {
    match &detail {
        Some(detail) => eprintln!("files source: {code} at {path}: {message} ({detail})"),
        None => eprintln!("files source: {code} at {path}: {message}"),
    }
    // The line above is for the operator and names objects and columns. The event is for the log:
    // the step and a closed class of the refusal, never an object, a column or a path.
    runnel_core::object_failure::failed(SOURCE_TYPE, at, refusal_class(code));
    REFUSAL.with(|refusal| {
        *refusal.borrow_mut() = Some(Refusal {
            code,
            path: path.to_owned(),
            message,
            detail,
        });
    });
}

/// The closed class of a refusal, from its registered code: `limit` for a prefix or an object over
/// the bounds, `unreadable` for an object that could not be decoded, `schema` for columns that do not
/// match, and `other` for a code this function does not know.
fn refusal_class(code: &str) -> &'static str {
    match code {
        "RNL-FILES-PREFIX-TOO-LARGE" | "RNL-FILES-OBJECT-TOO-LARGE" => "limit",
        "RNL-FILES-OBJECT-UNREADABLE" => "unreadable",
        "RNL-FILES-SCHEMA-MISMATCH" => "schema",
        _ => "other",
    }
}

/// One stream, as the adapter plan carries it to the run.
#[derive(Clone, Debug, PartialEq, Eq)]
struct StreamPlan {
    name: String,
    scheme: String,
    bucket: String,
    prefix: String,
    format: Format,
    options: FormatOptions,
    /// The columns the stream declares, when it declares any.
    columns: Option<Declared>,
}

fn compile_document(document: &Value, schemes: &[&str]) -> Result<SourceDocumentPlan, Diagnostic> {
    let object = document.as_object().ok_or_else(|| {
        diag(
            "RNL-FILES-SOURCE-INVALID",
            "",
            "Source document must be an object.",
        )
    })?;
    reject_unknown(
        object,
        &[
            "api_version",
            "kind",
            "format",
            "delimiter",
            "sheet",
            "streams",
        ],
        "",
    )?;
    if object.get("api_version").and_then(Value::as_str) != Some(API_VERSION) {
        return Err(diag(
            "RNL-FILES-SOURCE-INVALID",
            "/api_version",
            "Source api_version must be runnel/v1.",
        ));
    }
    if object.get("kind").and_then(Value::as_str) != Some(DOCUMENT_KIND) {
        return Err(diag(
            "RNL-FILES-SOURCE-INVALID",
            "/kind",
            "Source kind must be files.",
        ));
    }
    let format = object
        .get("format")
        .and_then(Value::as_str)
        .and_then(Format::parse)
        .ok_or_else(|| {
            diag(
                "RNL-FILES-FORMAT-UNSUPPORTED",
                "/format",
                "A files source supports parquet, csv, json, jsonl, avro, orc and xlsx.",
            )
        })?;
    let default_delimiter = match object.get("delimiter") {
        None => b',',
        Some(value) => parse_delimiter(value, "/delimiter")?,
    };
    let default_sheet = match object.get("sheet") {
        None => None,
        Some(value) => Some(parse_sheet(value, "/sheet")?),
    };
    let items = object
        .get("streams")
        .and_then(Value::as_array)
        .filter(|items| (1..=MAX_STREAMS).contains(&items.len()))
        .ok_or_else(|| {
            diag(
                "RNL-FILES-STREAMS-INVALID",
                "/streams",
                "Source must declare between 1 and 256 streams.",
            )
        })?;
    let mut names = BTreeSet::new();
    let mut locations: Vec<location::Location> = Vec::with_capacity(items.len());
    let mut streams = Vec::with_capacity(items.len());
    let mut plans = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let path = format!("/streams/{index}");
        let stream_invalid = |at: String| {
            diag(
                "RNL-FILES-STREAM-INVALID",
                at,
                "Each stream is an object with a name of 1 to 512 characters, a path and an optional primary_key of 1 to 16 column names.",
            )
        };
        let fields = item
            .as_object()
            .ok_or_else(|| stream_invalid(path.clone()))?;
        reject_unknown(
            fields,
            &[
                "name",
                "path",
                "primary_key",
                "columns",
                "delimiter",
                "sheet",
            ],
            &path,
        )?;
        let name = fields
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| {
                !name.trim().is_empty() && name.len() <= 512 && !name.chars().any(char::is_control)
            })
            .ok_or_else(|| stream_invalid(format!("{path}/name")))?;
        if !names.insert(name) {
            return Err(diag(
                "RNL-FILES-STREAM-DUPLICATE",
                format!("{path}/name"),
                "Source declares the same stream name twice.",
            ));
        }
        let at = format!("{path}/path");
        let text = fields.get("path").and_then(Value::as_str).ok_or_else(|| {
            diag(
                "RNL-FILES-PATH-INVALID",
                at.clone(),
                "Each stream names its objects in path: a URI <scheme>://<bucket>/<prefix>/.",
            )
        })?;
        let location = location::parse(text, &at, schemes)?;
        if locations.iter().any(|seen| seen.overlaps(&location)) {
            return Err(diag(
                "RNL-FILES-PATH-OVERLAP",
                at,
                "Two streams' paths overlap: one prefix starts the other in the same bucket, so an object would be read by both. Give each stream a prefix of its own.",
            ));
        }
        let primary_key = match fields.get("primary_key") {
            None => Vec::new(),
            Some(value) => {
                primary_key(value).ok_or_else(|| stream_invalid(format!("{path}/primary_key")))?
            }
        };
        let delimiter = match fields.get("delimiter") {
            None => default_delimiter,
            Some(value) => parse_delimiter(value, &format!("{path}/delimiter"))?,
        };
        let sheet = match fields.get("sheet") {
            None => default_sheet.clone(),
            Some(value) => Some(parse_sheet(value, &format!("{path}/sheet"))?),
        };
        let declared = fields
            .get("columns")
            .map(|columns| columns::compile(columns, &path))
            .transpose()?;
        let json_schema = declared.as_ref().map(|d| {
            let mut props = Map::new();
            let mut required = Vec::new();
            for col in &d.columns {
                props.insert(
                    col.name.clone(),
                    decode_tabular::column_type_json_schema(col.column_type, col.nullable),
                );
                if !col.nullable {
                    required.push(Value::String(col.name.clone()));
                }
            }
            let mut schema = json!({
                "type": "object",
                "properties": props,
                "additionalProperties": false,
            });
            if !required.is_empty() {
                schema["required"] = Value::Array(required);
            }
            schema
        });
        streams.push(SourceStreamDefinition {
            name: name.to_owned(),
            namespace: None,
            json_schema,
            supported_sync_modes: vec![SyncMode::FullRefresh, SyncMode::Incremental],
            primary_key: primary_key.into_iter().map(|column| vec![column]).collect(),
            cursor_field: Some(CURSOR_FIELD.to_owned()),
            cursor_kind: Some(SourceCursorKind::SyncToken),
            partitioned_cursor_state: false,
        });
        let mut stream_plan = json!({
            "name": name,
            "scheme": location.scheme,
            "bucket": location.bucket,
            "prefix": location.prefix,
            "delimiter": (delimiter as char).to_string(),
        });
        if let Some(sheet) = sheet {
            stream_plan["sheet"] = Value::String(sheet);
        }
        if let Some(declared) = &declared {
            stream_plan["columns"] = declared.plan();
        }
        plans.push(stream_plan);
        locations.push(location);
    }
    let selected_streams = (0..streams.len())
        .map(|source_index| SelectedSourceStream {
            source_index,
            sync_mode: SyncMode::Incremental,
        })
        .collect();
    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan: json!({"format": format.as_str(), "streams": plans}),
    };
    plan.validate()?;
    Ok(plan)
}

fn parse_delimiter(value: &Value, path: &str) -> Result<u8, Diagnostic> {
    let text = value.as_str().ok_or_else(|| {
        diag(
            "RNL-FILES-STREAM-INVALID",
            path,
            "delimiter must be a single non-control ASCII character (or tab).",
        )
    })?;
    let bytes = text.as_bytes();
    if bytes.len() != 1 || (bytes[0].is_ascii_control() && bytes[0] != b'\t') {
        return Err(diag(
            "RNL-FILES-STREAM-INVALID",
            path,
            "delimiter must be a single non-control ASCII character (or tab).",
        ));
    }
    Ok(bytes[0])
}

fn parse_sheet(value: &Value, path: &str) -> Result<String, Diagnostic> {
    let text = value
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 256 && !s.chars().any(char::is_control))
        .ok_or_else(|| {
            diag(
                "RNL-FILES-STREAM-INVALID",
                path,
                "sheet must be a non-empty string of at most 256 characters without control characters.",
            )
        })?;
    Ok(text.to_owned())
}

/// A stream's primary key: 1 to 16 distinct column names of at most 256 bytes.
fn primary_key(value: &Value) -> Option<Vec<String>> {
    let columns = value
        .as_array()
        .filter(|columns| (1..=MAX_KEY_COLUMNS).contains(&columns.len()))?;
    let mut seen = BTreeSet::new();
    columns
        .iter()
        .map(|column| {
            column
                .as_str()
                .filter(|name| {
                    !name.is_empty() && name.len() <= 256 && !name.chars().any(char::is_control)
                })
                .filter(|name| seen.insert(*name))
                .map(str::to_owned)
        })
        .collect()
}

fn stream_plans(adapter_plan: &Value) -> Result<Vec<StreamPlan>, ExecutionError> {
    let format = adapter_plan
        .get("format")
        .and_then(Value::as_str)
        .and_then(Format::parse)
        .ok_or(ExecutionError::Configuration)?;
    adapter_plan
        .get("streams")
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|stream| {
            let text = |key: &str| {
                stream
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .ok_or(ExecutionError::Configuration)
            };
            let delimiter = stream
                .get("delimiter")
                .and_then(Value::as_str)
                .and_then(|s| s.as_bytes().first().copied())
                .unwrap_or(b',');
            let sheet = stream
                .get("sheet")
                .and_then(Value::as_str)
                .map(str::to_owned);
            Ok(StreamPlan {
                name: text("name")?,
                scheme: text("scheme")?,
                bucket: text("bucket")?,
                prefix: text("prefix")?,
                format,
                options: FormatOptions { delimiter, sheet },
                columns: match stream.get("columns") {
                    None => None,
                    Some(plan) => {
                        Some(Declared::from_plan(plan).ok_or(ExecutionError::Configuration)?)
                    }
                },
            })
        })
        .collect()
}

/// The Arrow schema of each stream that declares columns, by stream name, from a compiled plan. A
/// stream that declares none has no entry: its columns are the objects' own, known to a run only.
pub fn declared_schemas(adapter_plan: &Value) -> BTreeMap<String, arrow::datatypes::SchemaRef> {
    stream_plans(adapter_plan)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|stream| Some((stream.name, stream.columns?.schema)))
        .collect()
}

/// The budget of one object of a run with `limits`, whose sink admits `memory_limit` bytes. It is
/// per object, as a view's is: a run cannot resume inside a prefix, so a total over the run would
/// fail every later run of a large backlog the same way.
fn object_budget(limits: &Limits, memory_limit: Option<usize>) -> DecodeBudget {
    DecodeBudget {
        max_bytes: limits.total_bytes.min(MAX_OBJECT_BYTES),
        max_records: limits.records.min(MAX_OBJECT_RECORDS),
        memory_bytes: memory_limit
            .unwrap_or(OBJECT_MEMORY_BYTES)
            .min(OBJECT_MEMORY_BYTES),
    }
}

/// The order objects are read in: update time, then name, then generation, as the store reports
/// them. A later object of the order is a later row of the stream.
fn processing_order(a: &StagedListing, b: &StagedListing) -> std::cmp::Ordering {
    (a.updated_at, &a.path, a.generation).cmp(&(b.updated_at, &b.path, b.generation))
}

/// The steps of a run, as a failure names them (see [`runnel_core::sources::failure`]).
mod step {
    pub const PLAN: &str = "plan";
    pub const CURSOR_READ: &str = "cursor_read";
    pub const SECRET: &str = "secret";
    pub const STORE_OPEN: &str = "store_open";
    pub const LEASE: &str = "lease";
    pub const LIST: &str = "list";
    pub const OBJECT_READ: &str = "object_read";
    pub const OBJECT_DECODE: &str = "object_decode";
    pub const ROWS_EMIT: &str = "rows_emit";
    pub const CURSOR_WRITE: &str = "cursor_write";
}

fn execute(
    open: &StoreOpener,
    context: SourceRunContext<'_>,
) -> Result<ExecutionOutcome, ExecutionError> {
    runnel_core::sources::failure::with_step(SOURCE_TYPE, step::PLAN, |at| {
        execute_steps(open, context, at)
    })
}

fn execute_steps(
    open: &StoreOpener,
    context: SourceRunContext<'_>,
    at: &std::cell::Cell<&'static str>,
) -> Result<ExecutionOutcome, ExecutionError> {
    let SourceRunContext {
        adapter_plan,
        selected_streams,
        committed_cursor_states,
        limits,
        mode,
        sink,
        clock,
        lease_supervisor,
        cancellation,
        ..
    } = context;
    let plans = stream_plans(adapter_plan.ok_or(ExecutionError::Configuration)?)?;
    let mut lease_supervisor = lease_supervisor;
    let budget = object_budget(
        limits,
        sink.admitted_run_memory().map(|budget| budget.limit()),
    );
    let mut outcome = ExecutionOutcome::new();
    let mut total_emitted = 0_usize;
    for selected in &selected_streams {
        let index = selected.source_index;
        let stream = plans.get(index).ok_or(ExecutionError::Configuration)?;
        let path = format!("/streams/{index}");
        at.set(step::CURSOR_READ);
        let committed = committed_cursor_states
            .get(&index)
            .map(Token::parse)
            .transpose()?;
        let consumed = match (&committed, lease_supervisor.as_deref_mut()) {
            (Some(token), Some(lease)) => {
                Records::new(lease, &stream.name, clock.now()).read_set(token)?
            }
            (Some(_), None) => return Err(ExecutionError::Configuration),
            (None, _) => BTreeSet::new(),
        };
        at.set(step::STORE_OPEN);
        let mut store = match open(&stream.scheme, &stream.bucket) {
            Ok(store) => store,
            Err(error) => {
                // A store that cannot be opened (settings the store refuses, a client that cannot
                // be built) is a closed event of its own; the step and the error's code are on the
                // run's terminal event.
                runnel_core::object_failure::failed(SOURCE_TYPE, step::STORE_OPEN, "other");
                return Err(error);
            }
        };
        at.set(step::LEASE);
        let timeout = if let Some(lease) = lease_supervisor.as_deref_mut() {
            lease.before_effect(clock.now())?;
            lease.bound_effect_timeout(clock.now(), STORE_TIMEOUT)?
        } else {
            STORE_TIMEOUT
        };
        at.set(step::LIST);
        let listed: Vec<StagedListing> = match store.list(&stream.prefix, MAX_LISTED_OBJECTS, timeout) {
            Ok(listed) => listed,
            Err(CommitError::StagingLimitExceeded) => {
                refuse(
                    "RNL-FILES-PREFIX-TOO-LARGE",
                    step::LIST,
                    &path,
                    "A stream's prefix lists more objects than its cursor holds, so the run stopped before it read any. Split the prefix into several streams, or move consumed objects out of it.",
                    Some(format!("more than {MAX_LISTED_OBJECTS} objects")),
                );
                return Err(ExecutionError::Budget);
            }
            Err(_) => return Err(ExecutionError::Sink),
        }
        .into_iter()
        .filter(|object| {
            object.path.starts_with(&stream.prefix)
                && location::readable_object_for(&object.path, stream.format)
        })
        .collect();
        let mut pending: Vec<&StagedListing> = listed
            .iter()
            .filter(|object| !consumed.contains(&object_id(&object.path, object.generation)))
            .collect();
        // A store that lists one object under two names of the same identity is read once.
        let mut distinct = HashSet::new();
        pending.retain(|object| distinct.insert(object_id(&object.path, object.generation)));
        pending.sort_by(|a, b| processing_order(a, b));
        let mut schema = None;
        let mut read = BTreeSet::new();
        for object in pending {
            if cancellation.is_some_and(|cancellation| cancellation.is_cancelled()) {
                return Err(ExecutionError::Cancelled);
            }
            // Before each object: a prefix of many objects can take longer than one lease.
            at.set(step::LEASE);
            let timeout = if let Some(lease) = lease_supervisor.as_deref_mut() {
                lease.before_effect(clock.now())?;
                lease.bound_effect_timeout(clock.now(), STORE_TIMEOUT)?
            } else {
                STORE_TIMEOUT
            };
            at.set(step::OBJECT_READ);
            let named = || format!("object {} generation {}", object.path, object.generation);
            let bytes = match store.read_generation(
                &object.path,
                object.generation,
                budget.max_bytes,
                timeout,
            ) {
                Ok(Some(bytes)) => bytes,
                // Deleted or rewritten since the listing: a rewrite is listed by the next run.
                Ok(None) => continue,
                Err(CommitError::ViewMaterializationLimitExceeded) => {
                    return Err(too_large(step::OBJECT_READ, &path, named()));
                }
                Err(_) => return Err(ExecutionError::Sink),
            };
            at.set(step::OBJECT_DECODE);
            let decoded = match &stream.columns {
                Some(declared) => decode::decode_declared_format(
                    stream.format,
                    bytes,
                    declared,
                    &stream.options,
                    budget,
                )
                .map(|batches| (declared.schema.clone(), batches)),
                None => decode::decode_format(
                    stream.format,
                    bytes,
                    schema.as_ref(),
                    &stream.options,
                    budget,
                ),
            };
            let (object_schema, batches) = match decoded {
                Ok(decoded) => decoded,
                Err(DecodeError::Budget) => {
                    return Err(too_large(step::OBJECT_DECODE, &path, named()));
                }
                Err(DecodeError::Unreadable) => {
                    refuse(
                        "RNL-FILES-OBJECT-UNREADABLE",
                        step::OBJECT_DECODE,
                        &path,
                        "An object under a stream's prefix could not be decoded in the declared format, so the run stopped before it committed.",
                        Some(named()),
                    );
                    return Err(ExecutionError::SourceObjectIntegrity);
                }
                Err(DecodeError::Mismatch(difference)) => {
                    let message = if stream.columns.is_some() {
                        "An object does not hold each of the stream's declared columns with a compatible type, so the run stopped before it committed."
                    } else {
                        "An object's columns differ from those of the stream's other objects in this run, so the run stopped before it committed."
                    };
                    refuse(
                        "RNL-FILES-SCHEMA-MISMATCH",
                        step::OBJECT_DECODE,
                        &path,
                        message,
                        Some(format!("{}: {difference}", named())),
                    );
                    return Err(ExecutionError::SourceOriginMismatch);
                }
            };
            at.set(step::ROWS_EMIT);
            if matches!(mode, runnel_core::execution::Mode::Discover) {
                schema.get_or_insert(object_schema);
                break;
            }
            if batches.is_empty() {
                // An object with no row still announces the stream's columns to Arrow sinks.
                let _ = sink.typed_page(index, &RecordBatch::new_empty(object_schema.clone()))?;
            }
            for batch in &batches {
                total_emitted = emit_batch(sink, index, batch, limits.records, total_emitted)?;
            }
            schema.get_or_insert(object_schema);
            read.insert(object_id(&object.path, object.generation));
        }
        at.set(step::CURSOR_WRITE);
        if let Some(lease) = lease_supervisor.as_deref_mut() {
            if !read.is_empty() {
                let still: HashSet<_> = listed
                    .iter()
                    .map(|object| object_id(&object.path, object.generation))
                    .collect();
                let set: BTreeSet<_> = consumed
                    .into_iter()
                    .filter(|id| still.contains(id))
                    .chain(read)
                    .collect();
                let schema_bytes = schema.as_ref().and_then(decode::schema_bytes);
                let token = Records::new(lease, &stream.name, clock.now()).write(
                    &set,
                    schema_bytes.as_deref(),
                    committed.as_ref(),
                )?;
                outcome.set_cursor_candidate(index, CursorStateKind::SyncToken, token.state())?;
            } else if sink.wants_idle_origin_schema() {
                if let Some(declared) = &stream.columns {
                    let _ =
                        sink.typed_page(index, &RecordBatch::new_empty(declared.schema.clone()))?;
                } else if let Some(token) = &committed
                    && let Some(bytes) =
                        Records::new(lease, &stream.name, clock.now()).read_schema(token)?
                    && let Some(schema) = decode::schema_from_bytes(&bytes)
                {
                    let _ = sink.typed_page(index, &RecordBatch::new_empty(schema))?;
                }
            }
        }
        if matches!(mode, runnel_core::execution::Mode::Discover)
            && let Some(resolved_schema) = &schema
        {
            outcome
                .discovered_schemas
                .insert(index, arrow_schema_to_json_schema(resolved_schema));
        }
    }
    outcome.report.records = total_emitted;
    Ok(outcome)
}

fn arrow_schema_to_json_schema(schema: &arrow::datatypes::SchemaRef) -> Value {
    use arrow::datatypes::DataType;
    let mut props = Map::new();
    let mut required = Vec::new();
    for field in schema.fields() {
        let base = match field.data_type() {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => "integer",
            DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _) => "number",
            DataType::Boolean => "boolean",
            _ => "string",
        };
        let mut prop = Map::new();
        if field.is_nullable() {
            prop.insert("type".to_owned(), json!([base, "null"]));
        } else {
            prop.insert("type".to_owned(), json!(base));
            required.push(Value::String(field.name().clone()));
        }
        match field.data_type() {
            DataType::Date32 | DataType::Date64 => {
                prop.insert("format".to_owned(), json!("date"));
            }
            DataType::Timestamp(_, _) => {
                prop.insert("format".to_owned(), json!("date-time"));
            }
            _ => {}
        }
        props.insert(field.name().clone(), Value::Object(prop));
    }
    let mut obj = json!({
        "type": "object",
        "properties": props,
        "additionalProperties": false,
    });
    if !required.is_empty() {
        obj["required"] = Value::Array(required);
    }
    obj
}

/// Hands one Arrow batch to the sink via `typed_page` when supported (Runnel Transform/Runnel Enrich), or converts
/// each row into JSON records for standard Runnel sinks (`runnel run`, `read`, `dry-run`, etc.).
fn emit_batch(
    sink: &mut dyn runnel_core::execution::RecordSink,
    index: usize,
    batch: &RecordBatch,
    max_records: usize,
    already_emitted: usize,
) -> Result<usize, ExecutionError> {
    let next_total = already_emitted.saturating_add(batch.num_rows());
    if next_total > max_records {
        return Err(ExecutionError::Budget);
    }
    if sink.typed_page(index, batch)? {
        return Ok(next_total);
    }
    let records = decode_tabular::batch_to_json_records(batch)
        .map_err(|_| ExecutionError::SourceObjectIntegrity)?;
    sink.owned_page(index, records)?;
    Ok(next_total)
}

fn too_large(at: &'static str, path: &str, object: String) -> ExecutionError {
    refuse(
        "RNL-FILES-OBJECT-TOO-LARGE",
        at,
        path,
        "An object is over the bytes, rows or memory one object may take, so the run stopped before it committed. Raise limits.max_total_bytes or limits.max_records, or write smaller objects.",
        Some(object),
    );
    ExecutionError::Budget
}

pub(crate) fn reject_unknown(
    object: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
) -> Result<(), Diagnostic> {
    match object.keys().find(|key| !allowed.contains(&key.as_str())) {
        Some(key) => Err(diag(
            "RNL-FILES-FIELD-UNKNOWN",
            format!("{path}/{key}"),
            "Source document has a field that a files source does not accept.",
        )),
        None => Ok(()),
    }
}

pub(crate) fn diag(
    code: &'static str,
    path: impl Into<String>,
    message: &'static str,
) -> Diagnostic {
    runnel_core::diagnostic(code, "source", path, message)
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../tests/unit/multiformat.rs"]
mod multiformat_tests;

#[cfg(test)]
#[path = "../tests/unit/store_settings.rs"]
mod store_settings_tests;
