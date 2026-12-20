//! The `runnel-view` source family. A run reads the committed views another pipeline wrote and
//! emits the records of the objects its cursor has not consumed.
//!
//! The origin writes its objects and its pointer through the commit protocol; this family only
//! reads them. Which objects are new, and the cursor that records them, is provider-neutral and
//! lives in `runnel_core::commit::read_view_increment`. This crate decodes the objects and hands
//! the rows to the shared sink: as Arrow batches, a few thousand rows at a time, to a sink that
//! takes typed pages (`runnel_formats::decode_committed_batches`), and as JSON rows, one object at
//! a time, to any other (`runnel_formats::decode_committed_records`). Records keep
//! the origin's `_runnel_*` control columns, which every pipeline writes. A run refuses an origin
//! whose committed schema has no control columns. When the origin rewrites a view it has already
//! published, the whole view is read again, so the destination must deduplicate by the raw-id
//! column, `_runnel_raw_id`.
//!
//! The source document is native:
//!
//! ```yaml
//! api_version: runnel/v1
//! kind: runnel-view
//! origin:
//!   pipeline_id: herbarium-memos
//!   bucket: raw-bucket    # or `path: /var/lib/runnel/raw`, the directory of a local destination
//!   format: parquet
//! streams:
//!   - name: surveys
//! ```
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use runnel_core::Diagnostic;
use runnel_core::commit::{
    CommitControlPort, CommitError, CursorStateKind, MAX_OBJECT_BYTES, MAX_OBJECT_RECORDS,
    ObjectRef, ViewCursor, read_schema_document, read_view_increment, valid_segment,
};
use runnel_core::execution::{
    Clock, DestinationFormat, ExecutionError, ExecutionOutcome, LeaseSupervisor, Limits, SyncMode,
};
use runnel_core::mapping::OutputIdentity;
use runnel_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceCursorKind, SourceDocumentPlan,
    SourceRunContext, SourceStreamDefinition,
};
use serde_json::{Map, Value, json};

pub const SOURCE_TYPE: &str = "view";

/// The `kind` a view document declares.
const DOCUMENT_KIND: &str = runnel_core::product::document::VIEW_KIND;
/// The only `api_version` a view document may declare.
const API_VERSION: &str = runnel_core::product::document::API_VERSION;
/// The column that identifies an origin row: the column the destination deduplicates on and the
/// stream's primary key.
pub use runnel_core::mapping::RUNNEL_RAW_ID_COLUMN as RAW_ID_COLUMN;
const MAX_STREAMS: usize = 256;
/// Ceiling on the retained-memory estimate for decoding one origin object. The run's memory share
/// lowers it.
const DECODE_MEMORY_BYTES: usize = 512 * 1024 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(60);
/// Rows in one Arrow batch handed to a sink that takes typed pages. A batch of this size keeps
/// each column's buffer small: with 8,192 rows the buffers of one batch were megabytes, allocated
/// and freed for every batch, and the resident memory of a run followed the rate of that churn.
const BATCH_ROWS: usize = 2_048;
/// The key under which a schema wrapper keeps the document it wraps.
const BASE_OUTPUT: &str = "base_output";
/// The key of the wrapper that binds a stream's write mode (`stream_overrides`).
const STREAM_WRITE_MODE_WRAPPER: &str = "stream_write_mode";

/// What decoding one origin object may take. The run's limits and memory share set it, and the
/// family's ceilings above cap it. It is per object: a view cannot resume mid-run, so a total over
/// the run would fail every later run of a large increment the same way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DecodeBudget {
    max_bytes: usize,
    max_records: usize,
    memory_bytes: usize,
}

impl DecodeBudget {
    /// The budget for one object of a run with `limits`, whose sink admits `memory_limit` bytes.
    fn for_object(limits: &Limits, memory_limit: Option<usize>) -> Self {
        Self {
            max_bytes: limits.total_bytes.min(MAX_OBJECT_BYTES),
            max_records: limits.records.min(MAX_OBJECT_RECORDS),
            memory_bytes: memory_limit
                .unwrap_or(DECODE_MEMORY_BYTES)
                .min(DECODE_MEMORY_BYTES),
        }
    }
}

/// Where the origin pipeline's committed state lives: a bucket of an object store, or a directory
/// of a local destination. A source document names exactly one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OriginLocation {
    /// The bucket of the origin's object store and the origin destination's prefix, under whose
    /// hidden root (`[<prefix>/]_runnel/`) its commit pointer lies.
    Bucket { bucket: String, prefix: String },
    /// The absolute directory of the origin's local store.
    Directory(String),
}

impl OriginLocation {
    /// The bucket name or the directory path.
    pub fn name(&self) -> &str {
        match self {
            Self::Bucket { bucket: name, .. } | Self::Directory(name) => name,
        }
    }
}

/// Opens the control store of the origin pipeline's location. The composition root supplies it,
/// so this crate names no storage provider.
pub type OriginOpener = Arc<
    dyn Fn(&OriginLocation) -> Result<Box<dyn CommitControlPort>, ExecutionError> + Send + Sync,
>;

/// The `runnel-view` source family, reading through the store its opener returns.
pub struct RunnelViewSource {
    open_origin: OriginOpener,
}

/// Register the family in the process composition root. Registration is idempotent.
pub fn register(open_origin: OriginOpener) -> Result<bool, sources::RegistrationError> {
    sources::register(Arc::new(RunnelViewSource { open_origin }))
}

impl SourceAdapter for RunnelViewSource {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn document_kind(&self) -> &'static str {
        DOCUMENT_KIND
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            }
        }))
    }

    fn compile_source_document(
        &self,
        source_document: &Value,
        _pipeline: &Value,
    ) -> Result<SourceDocumentPlan, Diagnostic> {
        compile_document(source_document)
    }

    fn committed_record_key(&self) -> Option<&'static str> {
        Some(RAW_ID_COLUMN)
    }

    fn execute(&self, context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
        execute(&self.open_origin, context)
    }
}

/// The origin a compiled source document names, carried to the run in the adapter plan.
struct OriginPlan {
    pipeline_id: String,
    location: OriginLocation,
    format: DestinationFormat,
    streams: Vec<String>,
    /// For a stream read from another pipeline of the store, or under another name: the
    /// pipeline that committed it and its name there.
    stream_origins: BTreeMap<String, (String, String)>,
}

impl OriginPlan {
    /// The pipeline that committed `stream` and the stream's name in its commits.
    fn origin_of<'a>(&'a self, stream: &'a str) -> (&'a str, &'a str) {
        match self.stream_origins.get(stream) {
            Some((pipeline_id, name)) => (pipeline_id, name),
            None => (&self.pipeline_id, stream),
        }
    }
}

fn compile_document(document: &Value) -> Result<SourceDocumentPlan, Diagnostic> {
    let object = document.as_object().ok_or_else(|| {
        diag(
            "RNL-VIEW-SOURCE-INVALID",
            "",
            "Source document must be an object.",
        )
    })?;
    reject_unknown(object, &["api_version", "kind", "origin", "streams"], "")?;
    if object.get("api_version").and_then(Value::as_str) != Some(API_VERSION) {
        return Err(diag(
            "RNL-VIEW-SOURCE-INVALID",
            "/api_version",
            "Source api_version must be runnel/v1.",
        ));
    }
    if object.get("kind").and_then(Value::as_str) != Some(DOCUMENT_KIND) {
        return Err(diag(
            "RNL-VIEW-SOURCE-INVALID",
            "/kind",
            "Source kind must be runnel-view.",
        ));
    }
    let (pipeline_id, location, format) = compile_origin(object.get("origin"))?;
    let key = RAW_ID_COLUMN;
    let selected = compile_streams(object.get("streams"))?;
    let names: Vec<String> = selected.iter().map(|stream| stream.name.clone()).collect();
    let streams: Vec<SourceStreamDefinition> = names
        .iter()
        .map(|name| SourceStreamDefinition {
            name: name.clone(),
            namespace: None,
            json_schema: None,
            supported_sync_modes: vec![SyncMode::Incremental],
            // The origin row identity. A rewrite repeats rows, so the destination keys them on it.
            primary_key: vec![vec![key.to_owned()]],
            // The cursor is the family's own token over the origin view. The raw ID column names
            // the rows that token has consumed.
            cursor_field: Some(key.to_owned()),
            cursor_kind: Some(SourceCursorKind::SyncToken),
            partitioned_cursor_state: false,
        })
        .collect();
    let selected_streams = (0..names.len())
        .map(|source_index| SelectedSourceStream {
            source_index,
            sync_mode: SyncMode::Incremental,
        })
        .collect();
    let mut origin_plan = json!({
        "pipeline_id": pipeline_id,
        (location_key(&location)): location.name(),
        "format": format,
    });
    // Only an origin under a prefix names one, so a plan without it stays the plan it was.
    if let OriginLocation::Bucket { prefix, .. } = &location
        && !prefix.is_empty()
    {
        origin_plan["prefix"] = Value::String(prefix.clone());
    }
    let mut adapter_plan = json!({
        "origin": origin_plan,
        "streams": names,
    });
    // Only a document that names a stream's own origin carries the map, so a plan of one origin
    // stays the plan it was.
    let foreign: Map<String, Value> = selected
        .iter()
        .filter_map(|stream| {
            let (own, origin_stream) = stream.origin.as_ref()?;
            Some((
                stream.name.clone(),
                json!({
                    "pipeline_id": own.as_deref().unwrap_or(&pipeline_id),
                    "stream": origin_stream,
                }),
            ))
        })
        .collect();
    if !foreign.is_empty() {
        adapter_plan["stream_origins"] = Value::Object(foreign);
    }
    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan,
    };
    plan.validate()?;
    Ok(plan)
}

/// The origin's pipeline ID, location (bucket or directory) and object format, validated. The
/// format is not in the object identity, which holds a digest, so the document states it.
fn compile_origin(value: Option<&Value>) -> Result<(String, OriginLocation, String), Diagnostic> {
    let object = value.and_then(Value::as_object).ok_or_else(|| {
        diag(
            "RNL-VIEW-ORIGIN-INVALID",
            "/origin",
            "Source origin must name a pipeline_id, a bucket or a path, and a format.",
        )
    })?;
    reject_unknown(
        object,
        &["pipeline_id", "bucket", "prefix", "path", "format"],
        "/origin",
    )?;
    let pipeline_id = object
        .get("pipeline_id")
        .and_then(Value::as_str)
        .filter(|id| valid_segment(id))
        .ok_or_else(|| {
            diag(
                "RNL-VIEW-ORIGIN-INVALID",
                "/origin/pipeline_id",
                "Origin pipeline_id is not a valid pipeline identifier.",
            )
        })?;
    let location = compile_location(object)?;
    let format = object
        .get("format")
        .and_then(Value::as_str)
        .filter(|format| destination_format(format).is_ok())
        .ok_or_else(|| {
            diag(
                "RNL-VIEW-ORIGIN-INVALID",
                "/origin/format",
                "Origin format must be avro, parquet, csv, orc, or jsonl.",
            )
        })?;
    Ok((pipeline_id.to_owned(), location, format.to_owned()))
}

/// The origin's location: exactly one of `bucket` (a valid bucket name) and `path` (an absolute
/// directory). Both are checked as text; no file or bucket is touched.
fn compile_location(object: &Map<String, Value>) -> Result<OriginLocation, Diagnostic> {
    match (object.get("bucket"), object.get("path")) {
        (Some(_), Some(_)) | (None, None) => Err(diag(
            "RNL-VIEW-ORIGIN-INVALID",
            "/origin",
            "Origin must name exactly one of bucket and path.",
        )),
        (Some(bucket), None) => {
            let bucket = bucket
                .as_str()
                .filter(|bucket| valid_bucket(bucket))
                .ok_or_else(|| {
                    diag(
                        "RNL-VIEW-ORIGIN-INVALID",
                        "/origin/bucket",
                        "Origin bucket name is not valid.",
                    )
                })?;
            let prefix = match object.get("prefix") {
                None => "",
                Some(prefix) => prefix.as_str().filter(|prefix| valid_prefix(prefix)).ok_or_else(|| {
                    diag(
                        "RNL-VIEW-ORIGIN-INVALID",
                        "/origin/prefix",
                        "Origin prefix must be the origin destination's relative prefix, with no dot segment or backslash.",
                    )
                })?,
            };
            Ok(OriginLocation::Bucket {
                bucket: bucket.to_owned(),
                prefix: prefix.trim_matches('/').to_owned(),
            })
        }
        (None, Some(_)) if object.contains_key("prefix") => Err(diag(
            "RNL-VIEW-ORIGIN-INVALID",
            "/origin/prefix",
            "Origin prefix goes with bucket; a local origin's path is its whole store.",
        )),
        (None, Some(path)) => path
            .as_str()
            .filter(|path| runnel_core::destinations::valid_absolute_directory(path))
            .map(|path| OriginLocation::Directory(path.to_owned()))
            .ok_or_else(|| {
                diag(
                    "RNL-VIEW-ORIGIN-INVALID",
                    "/origin/path",
                    "Origin path must be an absolute directory with no relative, empty or dot segment.",
                )
            }),
    }
}

/// A relative destination prefix: no leading slash, dot segment or backslash.
fn valid_prefix(prefix: &str) -> bool {
    prefix.len() <= 1024
        && !prefix.starts_with('/')
        && !prefix.contains('\\')
        && prefix
            .trim_end_matches('/')
            .split('/')
            .all(|part| !matches!(part, "." | ".."))
        && !prefix.chars().any(char::is_control)
}

/// The key a location has in the adapter plan.
fn location_key(location: &OriginLocation) -> &'static str {
    match location {
        OriginLocation::Bucket { .. } => "bucket",
        OriginLocation::Directory(_) => "path",
    }
}

/// One stream the document selects: the name it is read under, and where it was committed when
/// that is not the document's origin under the same name.
struct SelectedStream {
    name: String,
    /// The pipeline that committed the stream, when it is not the document's origin, and the
    /// stream's name there.
    origin: Option<(Option<String>, String)>,
}

/// A stream's own `origin`: `pipeline_id` and `stream`, each optional, in the document's store.
fn compile_stream_origin(
    value: &Value,
    name: &str,
    path: &str,
) -> Result<(Option<String>, String), Diagnostic> {
    let invalid = || {
        diag(
            "RNL-VIEW-STREAM-INVALID",
            path.to_owned(),
            "A stream's origin names a pipeline_id, a stream, or both, in the store of the document's origin.",
        )
    };
    let object = value
        .as_object()
        .filter(|object| !object.is_empty())
        .ok_or_else(invalid)?;
    reject_unknown(object, &["pipeline_id", "stream"], path)?;
    let pipeline_id = match object.get("pipeline_id") {
        None => None,
        Some(Value::String(id)) if valid_segment(id) => Some(id.clone()),
        Some(_) => return Err(invalid()),
    };
    let stream = match object.get("stream") {
        None => name.to_owned(),
        Some(Value::String(stream))
            if !stream.trim().is_empty()
                && stream.len() <= 512
                && !stream.chars().any(char::is_control) =>
        {
            stream.clone()
        }
        Some(_) => return Err(invalid()),
    };
    Ok((pipeline_id, stream))
}

fn compile_streams(value: Option<&Value>) -> Result<Vec<SelectedStream>, Diagnostic> {
    let items = value
        .and_then(Value::as_array)
        .filter(|items| (1..=MAX_STREAMS).contains(&items.len()))
        .ok_or_else(|| {
            diag(
                "RNL-VIEW-STREAMS-INVALID",
                "/streams",
                "Source must select between 1 and 256 origin streams.",
            )
        })?;
    let mut seen = BTreeSet::new();
    let mut names = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let path = format!("/streams/{index}");
        let object = item.as_object().ok_or_else(|| {
            diag(
                "RNL-VIEW-STREAM-INVALID",
                path.clone(),
                "Each stream must be an object with a name.",
            )
        })?;
        reject_unknown(object, &["name", "origin"], &path)?;
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| {
                !name.trim().is_empty() && name.len() <= 512 && !name.chars().any(char::is_control)
            })
            .ok_or_else(|| {
                diag(
                    "RNL-VIEW-STREAM-INVALID",
                    format!("{path}/name"),
                    "Stream name must be 1 to 512 characters without control characters.",
                )
            })?;
        if !seen.insert(name) {
            return Err(diag(
                "RNL-VIEW-STREAM-DUPLICATE",
                format!("{path}/name"),
                "Source selects the same origin stream twice.",
            ));
        }
        let origin = object
            .get("origin")
            .map(|origin| compile_stream_origin(origin, name, &format!("{path}/origin")))
            .transpose()?;
        names.push(SelectedStream {
            name: name.to_owned(),
            origin,
        });
    }
    Ok(names)
}

/// The steps of a run, as a failure names them (see [`runnel_core::sources::failure`]).
mod step {
    pub const PLAN: &str = "plan";
    pub const ORIGIN_OPEN: &str = "origin_open";
    pub const CURSOR: &str = "cursor";
    pub const ORIGIN_VIEW: &str = "origin_view";
    pub const LEASE: &str = "lease";
    pub const ORIGIN_SCHEMA: &str = "origin_schema";
    pub const OBJECT_READ: &str = "object_read";
    pub const ROWS_EMIT: &str = "rows_emit";
}

fn execute(
    open_origin: &OriginOpener,
    context: SourceRunContext<'_>,
) -> Result<ExecutionOutcome, ExecutionError> {
    runnel_core::sources::failure::with_step(SOURCE_TYPE, step::PLAN, |at| {
        execute_steps(open_origin, context, at)
    })
}

/// Refuses an origin written under an older output contract version, which names its columns
/// differently, as a run is refused: `runnel-ops migrate` moves it first. The code is noted as the
/// failure of the step, where the run reports it.
fn require_current_origins<'a, S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipelines: impl Iterator<Item = &'a str>,
) -> Result<(), ExecutionError> {
    for pipeline in pipelines {
        match runnel_core::commit::read_data_version(store, pipeline, READ_TIMEOUT) {
            Ok(runnel_core::commit::DataVersion::Version(version))
                if version < runnel_core::output_contract::CONTRACT_VERSION =>
            {
                runnel_core::sources::failure::note_code(
                    SOURCE_TYPE,
                    step::ORIGIN_OPEN,
                    runnel_core::commit::MIGRATION_REQUIRED,
                );
                return Err(ExecutionError::Unsupported);
            }
            Ok(_) => {}
            Err(error) => return Err(origin_read_failure(error)),
        }
    }
    Ok(())
}

fn execute_steps(
    open_origin: &OriginOpener,
    context: SourceRunContext<'_>,
    at: &Cell<&'static str>,
) -> Result<ExecutionOutcome, ExecutionError> {
    // Each port is its own binding, so the closures below each borrow exactly the port they use.
    let SourceRunContext {
        adapter_plan,
        selected_streams,
        committed_cursor_states,
        limits,
        sink,
        clock,
        lease_supervisor,
        ..
    } = context;
    let plan = origin_plan(adapter_plan.ok_or(ExecutionError::Configuration)?)?;
    at.set(step::ORIGIN_OPEN);
    let mut store = open_origin(&plan.location)?;
    require_current_origins(
        &mut *store,
        std::iter::once(plan.pipeline_id.as_str()).chain(
            plan.stream_origins
                .values()
                .map(|(pipeline, _)| pipeline.as_str()),
        ),
    )?;
    // The run's memory share, when the sink's coordinator admitted one.
    let memory_limit = sink.admitted_run_memory().map(|budget| budget.limit());
    // A cell, so that each object's closure borrows the lease for its own call and no longer.
    let lease = RefCell::new(lease_supervisor);
    // The sink is used by the page closure and by the idle closure of each stream.
    let sink = RefCell::new(sink);
    let wants_idle = sink.borrow().wants_idle_origin_schema();
    let mut outcome = ExecutionOutcome::new();
    for selected in &selected_streams {
        let index = selected.source_index;
        let selected_name = plan
            .streams
            .get(index)
            .ok_or(ExecutionError::Configuration)?;
        // Every origin of a document is in one store: a stream of another pipeline is read from
        // the same store, under that pipeline's id, in the same run.
        let (origin_pipeline, stream) = plan.origin_of(selected_name);
        at.set(step::CURSOR);
        let cursor = committed_cursor_states
            .get(&index)
            .map(cursor_from_state)
            .transpose()?;
        at.set(step::ORIGIN_VIEW);
        // The schema is the origin stream's, read once for this stream. The sink is told of it
        // before the first page, so it can type the rows; the closures below share the cells.
        let schema: RefCell<Option<(Value, OutputIdentity)>> = RefCell::new(None);
        let announced = Cell::new(false);
        // Whether the sink takes typed pages. Asked once, with the stream's empty batch, when the
        // first object is read.
        let typed: Cell<Option<bool>> = Cell::new(None);
        let next = read_new_records(
            store.as_mut(),
            origin_pipeline,
            stream,
            cursor.as_ref(),
            |store, identity, object| {
                // Before each origin object: the read takes the run's time, and a view of many
                // objects can take longer than one lease.
                at.set(step::LEASE);
                supervise(&mut lease.borrow_mut(), &*clock)?;
                at.set(step::ORIGIN_SCHEMA);
                ensure_schema(store, origin_pipeline, identity, &schema)?;
                let known = schema.borrow();
                let (document, _) = known.as_ref().ok_or(ExecutionError::Configuration)?;
                let budget = DecodeBudget::for_object(limits, memory_limit);
                if typed.get().is_none() {
                    at.set(step::ROWS_EMIT);
                    if !announced.replace(true) {
                        sink.borrow_mut()
                            .origin_schema(index, document, identity, plan.format);
                    }
                    let empty = runnel_formats::committed_records_batch(
                        plan.format,
                        document,
                        identity,
                        &[],
                    )
                    .map_err(origin_decode_failure)?;
                    typed.set(Some(sink.borrow_mut().typed_page(index, &empty)?));
                }
                at.set(step::OBJECT_READ);
                if typed.get() != Some(true) {
                    return read_origin_rows(
                        store,
                        plan.format,
                        document,
                        identity,
                        object,
                        budget,
                    )
                    .map(Decoded::Rows);
                }
                // A sink that takes typed pages receives each batch as it is decoded, so the
                // object's rows are never held as JSON.
                read_origin_batches(
                    store,
                    plan.format,
                    document,
                    identity,
                    object,
                    budget,
                    |batch| {
                        at.set(step::ROWS_EMIT);
                        if !sink.borrow_mut().typed_page(index, batch)? {
                            return Err(ExecutionError::Configuration);
                        }
                        at.set(step::OBJECT_READ);
                        Ok(())
                    },
                )
                .map(Decoded::Delivered)
            },
            |rows| {
                at.set(step::ROWS_EMIT);
                if !announced.replace(true)
                    && let Some((document, identity)) = schema.borrow().as_ref()
                {
                    sink.borrow_mut()
                        .origin_schema(index, document, identity, plan.format);
                }
                sink.borrow_mut().page(index, rows)
            },
            |store, identity| {
                // A stream with nothing new has no page. A sink that types an empty relation for it
                // asks for the schema all the same.
                if !wants_idle {
                    return Ok(());
                }
                at.set(step::LEASE);
                supervise(&mut lease.borrow_mut(), &*clock)?;
                at.set(step::ORIGIN_SCHEMA);
                ensure_schema(store, origin_pipeline, identity, &schema)?;
                at.set(step::ROWS_EMIT);
                if !announced.replace(true)
                    && let Some((document, identity)) = schema.borrow().as_ref()
                {
                    sink.borrow_mut()
                        .origin_schema(index, document, identity, plan.format);
                }
                Ok(())
            },
        )?;
        at.set(step::CURSOR);
        if let Some(cursor) = next {
            outcome.set_cursor_candidate(
                index,
                CursorStateKind::SyncToken,
                cursor_state(&cursor),
            )?;
        }
    }
    Ok(outcome)
}

/// Reads the origin stream's schema document once, the first time a view's identity is known.
fn ensure_schema<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    identity: &OutputIdentity,
    schema: &RefCell<Option<(Value, OutputIdentity)>>,
) -> Result<(), ExecutionError> {
    if schema.borrow().is_some() {
        return Ok(());
    }
    let document = read_schema_document(store, pipeline_id, &identity.schema, READ_TIMEOUT)
        .map_err(origin_read_failure)?
        .ok_or(ExecutionError::SourceObjectIntegrity)?;
    // The committed schema is the authority. A view without control columns refuses here,
    // before it reads any row of the origin.
    check_origin_shape(&document)?;
    *schema.borrow_mut() = Some((document, identity.clone()));
    Ok(())
}

/// Renews the run's lease when renewal is due, before an effect of the run. A lease that is not renewed
/// expires, and the run's commit then fails with `lease_lost`. Without a supervisor (a read outside a
/// committed run) there is no lease to keep.
fn supervise(
    lease: &mut Option<&mut dyn LeaseSupervisor>,
    clock: &dyn Clock,
) -> Result<(), ExecutionError> {
    match lease.as_deref_mut() {
        Some(lease) => lease.before_effect(clock.now()),
        None => Ok(()),
    }
}

/// What `records` did with one origin object.
pub enum Decoded {
    /// The object's rows, for `emit` to hand on once their count is verified.
    Rows(Vec<Value>),
    /// The rows were handed on while the object was decoded; this is how many.
    Delivered(u64),
}

impl From<Vec<Value>> for Decoded {
    fn from(rows: Vec<Value>) -> Self {
        Self::Rows(rows)
    }
}

/// Read the records of the origin objects `cursor` has not consumed, through `records` and
/// `emit`, and return the cursor to commit with them. `None` means the origin has no view of this
/// stream yet: nothing is emitted and the caller keeps its cursor.
///
/// An object's rows ([`Decoded::Rows`]) are emitted only after they match the object's declared
/// row count. Rows that `records` delivered itself ([`Decoded::Delivered`]) are counted after the
/// fact, and a mismatch fails the read all the same. A cursor returned here is valid only once the
/// caller has committed every emitted row.
///
/// `idle` is called once, with the view's output identity, when the stream's view exists and has
/// nothing past the cursor. It lets a caller type an empty relation for the stream.
pub fn read_new_records<S, R, T, E, I>(
    store: &mut S,
    pipeline_id: &str,
    stream: &str,
    cursor: Option<&ViewCursor>,
    mut records: R,
    mut emit: E,
    mut idle: I,
) -> Result<Option<ViewCursor>, ExecutionError>
where
    S: CommitControlPort + ?Sized,
    R: FnMut(&mut S, &OutputIdentity, &ObjectRef) -> Result<T, ExecutionError>,
    T: Into<Decoded>,
    E: FnMut(&[Value]) -> Result<(), ExecutionError>,
    I: FnMut(&mut S, &OutputIdentity) -> Result<(), ExecutionError>,
{
    let key = origin_stream_key(stream);
    let step = read_view_increment(
        store,
        pipeline_id,
        &key,
        READ_TIMEOUT,
        cursor,
        |store, identity, batch| {
            if batch.is_empty() {
                return idle(store, identity);
            }
            for object in batch {
                let decoded = records(store, identity, object)?.into();
                let count = match &decoded {
                    Decoded::Rows(rows) => rows.len() as u64,
                    Decoded::Delivered(count) => *count,
                };
                if count != object.records {
                    runnel_core::sources::failure::note_code(
                        SOURCE_TYPE,
                        "verify_row_count",
                        "RNL-EXECUTION-SOURCE-OBJECT-INTEGRITY",
                    );
                    return Err(ExecutionError::SourceObjectIntegrity);
                }
                if let Decoded::Rows(rows) = decoded {
                    emit(&rows)?;
                }
            }
            Ok(())
        },
        origin_read_failure,
    )?;
    Ok(step.map(|step| step.cursor))
}

/// The origin's key for a stream its commit wrote: the JSON tuple of namespace and name, as the
/// commit pointer names it. The family's streams have no namespace, so the key is `[null,"name"]`.
fn origin_stream_key(name: &str) -> String {
    runnel_core::commit::stream_key(None, name)
}

/// The committed state that carries a view cursor: a `sync_token` whose token is the cursor's
/// JSON, so the common state validation accepts it unchanged.
fn cursor_state(cursor: &ViewCursor) -> Value {
    json!({
        "state_type": "sync_token",
        "token": serde_json::to_string(cursor).unwrap_or_default(),
    })
}

/// The cursor a committed state carries. A cursor that does not parse, or names another schema
/// version, is refused with its own error: the run cannot start from it, and nothing is read.
fn cursor_from_state(state: &Value) -> Result<ViewCursor, ExecutionError> {
    state
        .get("token")
        .and_then(Value::as_str)
        .and_then(|token| serde_json::from_str::<ViewCursor>(token).ok())
        .filter(|cursor| cursor.schema_version == runnel_core::commit::VIEW_CURSOR_SCHEMA_VERSION)
        .ok_or(ExecutionError::SourceCursorInvalid)
}

/// Whether the origin's committed schema document has the control columns. A schema without them
/// has no raw-id column to key on, so the run refuses it.
fn check_origin_shape(document: &Value) -> Result<(), ExecutionError> {
    if runnel_core::mapping::has_control_columns(mapper_document(document)) {
        Ok(())
    } else {
        Err(ExecutionError::SourceOriginMismatch)
    }
}

/// The mapper's own document inside a committed schema document, which names the mapping policy.
/// A destination wraps it at most twice, each wrapper keeping it as `base_output`: a
/// date-partitioned output (`date_partitioning`) inside, and a destination with `stream_overrides`
/// binds each stream's write mode (`stream_write_mode`) outside, as a `flat_parts` origin with
/// per-stream date partitioning writes it. Any other nesting stays as it is, and so differs.
fn mapper_document(document: &Value) -> &Value {
    let mut document = document;
    // The outer wrapper, only when it is the write-mode binding.
    if document.get(STREAM_WRITE_MODE_WRAPPER).is_some()
        && let Some(inner) = document.get(BASE_OUTPUT)
    {
        document = inner;
    }
    // The inner wrapper: the date-partitioned output's.
    document.get(BASE_OUTPUT).unwrap_or(document)
}

fn origin_plan(value: &Value) -> Result<OriginPlan, ExecutionError> {
    let origin = value
        .get("origin")
        .and_then(Value::as_object)
        .ok_or(ExecutionError::Configuration)?;
    let text = |key: &str| {
        origin
            .get(key)
            .and_then(Value::as_str)
            .ok_or(ExecutionError::Configuration)
    };
    let streams = value
        .get("streams")
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?
        .iter()
        .map(|name| name.as_str().map(str::to_owned))
        .collect::<Option<Vec<_>>>()
        .ok_or(ExecutionError::Configuration)?;
    let location = match (text("bucket"), text("path")) {
        (Ok(bucket), Err(_)) => OriginLocation::Bucket {
            bucket: bucket.to_owned(),
            prefix: origin
                .get("prefix")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        },
        (Err(_), Ok(path)) => OriginLocation::Directory(path.to_owned()),
        _ => return Err(ExecutionError::Configuration),
    };
    let mut stream_origins = BTreeMap::new();
    for (name, origin) in value
        .get("stream_origins")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        let part = |key: &str| {
            origin
                .get(key)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or(ExecutionError::Configuration)
        };
        stream_origins.insert(name.clone(), (part("pipeline_id")?, part("stream")?));
    }
    Ok(OriginPlan {
        stream_origins,
        pipeline_id: text("pipeline_id")?.to_owned(),
        location,
        format: destination_format(text("format")?)?,
        streams,
    })
}

fn destination_format(format: &str) -> Result<DestinationFormat, ExecutionError> {
    match format {
        "avro" => Ok(DestinationFormat::Avro),
        "parquet" => Ok(DestinationFormat::Parquet),
        "csv" => Ok(DestinationFormat::Csv),
        "orc" => Ok(DestinationFormat::Orc),
        "jsonl" => Ok(DestinationFormat::Jsonl),
        _ => Err(ExecutionError::Unsupported),
    }
}

/// The rows of one origin object: its bytes, read through `read_output` (which verifies the exact
/// generation, digest and size), decoded under `budget`. The budget is checked before the read.
fn read_origin_rows<S: CommitControlPort + ?Sized>(
    store: &mut S,
    format: DestinationFormat,
    schema: &Value,
    identity: &OutputIdentity,
    object: &ObjectRef,
    budget: DecodeBudget,
) -> Result<Vec<Value>, ExecutionError> {
    if object.bytes > budget.max_bytes as u64 {
        return Err(ExecutionError::Budget);
    }
    let bytes = store
        .read_output(object, budget.max_bytes, READ_TIMEOUT)
        .map_err(origin_read_failure)?;
    runnel_formats::decode_committed_records(
        format,
        &bytes,
        schema,
        identity,
        budget.max_bytes,
        budget.max_records,
        budget.memory_bytes,
    )
    .map_err(origin_decode_failure)
}

/// One origin object as Arrow batches, each handed to `deliver` as it is decoded; returns the rows
/// delivered. The read and the budget are those of [`read_origin_rows`]. A failure of `deliver` is
/// the caller's own and is returned as it is, not as a failure of the object.
fn read_origin_batches<S: CommitControlPort + ?Sized>(
    store: &mut S,
    format: DestinationFormat,
    schema: &Value,
    identity: &OutputIdentity,
    object: &ObjectRef,
    budget: DecodeBudget,
    mut deliver: impl FnMut(&dyn std::any::Any) -> Result<(), ExecutionError>,
) -> Result<u64, ExecutionError> {
    if object.bytes > budget.max_bytes as u64 {
        return Err(ExecutionError::Budget);
    }
    let bytes = store
        .read_output(object, budget.max_bytes, READ_TIMEOUT)
        .map_err(origin_read_failure)?;
    let mut refused = None;
    let decoded = runnel_formats::decode_committed_batches(
        format,
        bytes,
        schema,
        identity,
        budget.max_bytes,
        budget.max_records,
        budget.memory_bytes,
        BATCH_ROWS,
        |batch| {
            deliver(batch).map_err(|error| {
                refused = Some(error);
                ExecutionError::Sink
            })
        },
    );
    match (decoded, refused) {
        (_, Some(error)) => Err(error),
        (decoded, None) => decoded.map_err(origin_decode_failure),
    }
}

/// Origin store failures. Cancellation and a deadline keep their meaning. A reference or pointer
/// that does not match what was committed is an integrity failure of the source object. Other
/// store failures stay sink failures, as they were.
fn origin_read_failure(error: CommitError) -> ExecutionError {
    runnel_core::sources::failure::note_commit_failure(SOURCE_TYPE, "read_origin", &error);
    let primary = match error {
        CommitError::Cancelled => ExecutionError::Cancelled,
        CommitError::HistoryRead(diagnostic) => match diagnostic.failure {
            runnel_core::commit::HistoryReadFailure::Cancelled => ExecutionError::Cancelled,
            runnel_core::commit::HistoryReadFailure::DeadlineExceeded => ExecutionError::Deadline,
            runnel_core::commit::HistoryReadFailure::InvalidSegment => {
                ExecutionError::SourceObjectIntegrity
            }
            _ => ExecutionError::Sink,
        },
        CommitError::InvalidPreparedOutput
        | CommitError::InvalidPointer
        | CommitError::ManifestIntegrity => ExecutionError::SourceObjectIntegrity,
        _ => ExecutionError::Sink,
    };
    ExecutionError::WithOriginReadCause {
        primary: Box::new(primary),
        cause: error,
    }
}

/// A decode failure of an origin object is an integrity failure. The budget, deadline and
/// cancellation the run itself imposed keep their own errors.
fn origin_decode_failure(error: ExecutionError) -> ExecutionError {
    runnel_core::sources::failure::note_failure(SOURCE_TYPE, "decode_origin", &error);
    match error.primary_error() {
        ExecutionError::Budget | ExecutionError::Deadline | ExecutionError::Cancelled => error,
        _ => ExecutionError::WithOriginDecodeCause {
            primary: Box::new(ExecutionError::SourceObjectIntegrity),
            cause: Box::new(error),
        },
    }
}

/// A bucket name the origin's control store can address. The store adapter validates it again.
fn valid_bucket(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 222
        && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_' | b'.')
        })
}

fn reject_unknown(
    object: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
) -> Result<(), Diagnostic> {
    match object.keys().find(|key| !allowed.contains(&key.as_str())) {
        Some(key) => Err(diag(
            "RNL-VIEW-FIELD-UNKNOWN",
            format!("{path}/{key}"),
            "Source document has a field that runnel-view does not accept.",
        )),
        None => Ok(()),
    }
}

fn diag(code: &'static str, path: impl Into<String>, message: &'static str) -> Diagnostic {
    runnel_core::diagnostic(code, "source", path, message)
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
