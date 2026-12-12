//! The only module that names the engine. It is internal: changing the engine changes this file and
//! the dependencies in `Cargo.toml`, not the public interface in `lib.rs`.
//!
//! Engine: DataFusion. Each input relation is registered as a streaming table: a query pulls its
//! batches from [`Relation::scan`] while it runs, a few at a time, and hands each result batch to
//! the caller as it is made. Neither the input nor the result is held here. No file, URL or object
//! store is reachable from here: the object-store registry refuses every store, URL tables are off
//! by default, and the disk manager is disabled so an operator cannot spill to disk.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::ObjectStore;
use url::Url;

use crate::{LimitKind, Relation};

/// The input relations of a query, by name.
pub(crate) type Relations = BTreeMap<String, Arc<dyn Relation>>;

/// Batches of one relation that wait between its reader and the query. The reader blocks when the
/// query is slower, so a scan holds this many batches and the one it is making.
const SCAN_AHEAD_BATCHES: usize = 1;
/// Result batches that wait between the query and the caller. The query blocks when the caller is
/// slower.
const RESULT_AHEAD_BATCHES: usize = 1;
/// Rows in one batch the engine makes. The engine's own default is 8,192: a batch of wide rows
/// was then megabytes that every operator allocated and freed again, and the resident memory of a
/// run followed the rate of that churn. A quarter of it keeps each column's buffer small.
const BATCH_ROWS: usize = 2_048;
/// How often a waiting side looks at the deadline and the cancellation flags.
const POLL: Duration = Duration::from_millis(5);

/// Refuses every object store. The default registry resolves `file:///`, so without this a `COPY`
/// would write a local file.
#[derive(Debug)]
struct NoObjectStores;

impl ObjectStoreRegistry for NoObjectStores {
    fn register_store(
        &self,
        _url: &Url,
        _store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        None
    }

    fn get_store(&self, url: &Url) -> DfResult<Arc<dyn ObjectStore>> {
        Err(DataFusionError::Plan(format!(
            "object stores are disabled, refused {url}"
        )))
    }
}

/// The most bytes of an engine planning message that leave Runnel Transform.
pub(crate) const MAX_MESSAGE_BYTES: usize = 512;

/// What one query may take.
#[derive(Debug, Clone, Copy)]
pub(crate) struct QueryLimits {
    /// The working memory of the query's operators, in bytes.
    pub(crate) max_memory_bytes: u64,
    /// The rows the query may read, over all relations.
    pub(crate) max_input_rows: u64,
    /// The Arrow array bytes the query may read, over all relations.
    pub(crate) max_input_bytes: u64,
}

/// The engine's result, classified by what the caller should do about it.
#[derive(Debug)]
pub(crate) enum EngineError {
    /// The SQL failed to plan or run. The text never holds a value of the input: a planning error
    /// carries the engine's message (it names columns, functions and fragments of the SQL), and an
    /// execution error carries only its class (see [`run_failure`]).
    Sql(String),
    /// The memory pool refused an allocation. The query stopped instead of spilling.
    ResourcesExhausted,
    /// The query was still running at its deadline.
    TimedOut,
    /// Cooperative cancellation was requested via the cancel flag.
    Cancelled,
    /// The query read more input than a limit allows. `actual` is what it had read when it stopped.
    InputLimit {
        kind: LimitKind,
        max: u64,
        actual: u64,
    },
    /// A relation's scan failed. The text is the relation's own.
    Read { relation: String, message: String },
    /// A relation's scan gave a batch with another schema than the relation's.
    Schema { relation: String },
    /// The caller refused a result batch, so the query stopped.
    Refused,
    /// The engine failed for a reason that is not the SQL.
    Other(String),
}

/// What the query's reads of its input add up to, and why a read stopped the query.
///
/// A query may scan one relation more than once (a self join). The relation counts once, as the
/// largest of its scans, so the limits bound the input and not the plan.
#[derive(Debug)]
struct Reads {
    limits: QueryLimits,
    /// The rows and bytes read of each relation.
    read: Mutex<BTreeMap<String, (u64, u64)>>,
    /// The first reason a scan stopped the query.
    stopped: Mutex<Option<EngineError>>,
}

impl Reads {
    fn new(limits: QueryLimits) -> Self {
        Self {
            limits,
            read: Mutex::new(BTreeMap::new()),
            stopped: Mutex::new(None),
        }
    }

    /// Records that one scan of `relation` has read `rows` and `bytes` so far. `false` when the
    /// input passed a limit: the reason is kept and the scan stops.
    fn admit(&self, relation: &str, rows: u64, bytes: u64) -> bool {
        let (total_rows, total_bytes) = {
            let mut read = self.read.lock().unwrap_or_else(PoisonError::into_inner);
            let entry = read.entry(relation.to_owned()).or_default();
            *entry = (entry.0.max(rows), entry.1.max(bytes));
            read.values().fold((0_u64, 0_u64), |(r, b), (rows, bytes)| {
                (r.saturating_add(*rows), b.saturating_add(*bytes))
            })
        };
        let passed = if total_rows > self.limits.max_input_rows {
            Some((LimitKind::InputRows, self.limits.max_input_rows, total_rows))
        } else if total_bytes > self.limits.max_input_bytes {
            Some((
                LimitKind::InputBytes,
                self.limits.max_input_bytes,
                total_bytes,
            ))
        } else {
            None
        };
        match passed {
            Some((kind, max, actual)) => {
                self.stop(EngineError::InputLimit { kind, max, actual });
                false
            }
            None => true,
        }
    }

    fn stop(&self, reason: EngineError) {
        self.stopped
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(reason);
    }

    fn take_stop(&self) -> Option<EngineError> {
        self.stopped
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

/// One relation as the engine reads it: each scan of the table opens the relation again and pulls
/// its batches on a blocking thread, counted against the query's input limits.
struct Scan {
    name: String,
    schema: SchemaRef,
    relation: Arc<dyn Relation>,
    reads: Arc<Reads>,
}

impl std::fmt::Debug for Scan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scan").field("name", &self.name).finish()
    }
}

impl PartitionStream for Scan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut builder =
            RecordBatchReceiverStreamBuilder::new(self.schema.clone(), SCAN_AHEAD_BATCHES);
        let sender = builder.tx();
        let (name, schema) = (self.name.clone(), self.schema.clone());
        let (relation, reads) = (Arc::clone(&self.relation), Arc::clone(&self.reads));
        builder.spawn_blocking(move || {
            // The engine sees only that the scan stopped; the reason is in `reads`.
            let stopped = || DataFusionError::Execution("the input scan stopped".to_owned());
            let (mut rows, mut bytes) = (0_u64, 0_u64);
            for batch in relation.scan() {
                let batch = match batch {
                    Ok(batch) => batch,
                    Err(message) => {
                        reads.stop(EngineError::Read {
                            relation: name,
                            message,
                        });
                        return Err(stopped());
                    }
                };
                if batch.schema() != schema {
                    reads.stop(EngineError::Schema { relation: name });
                    return Err(stopped());
                }
                rows = rows.saturating_add(batch.num_rows() as u64);
                bytes = bytes.saturating_add(batch.get_array_memory_size() as u64);
                if !reads.admit(&name, rows, bytes) {
                    return Err(stopped());
                }
                // The query dropped the scan: it needs no more of this relation.
                if sender.blocking_send(Ok(batch)).is_err() {
                    break;
                }
            }
            Ok(())
        });
        builder.build()
    }
}

/// What the query thread tells the caller, in order: the result schema once, each result batch,
/// then how the query ended.
enum Message {
    Schema(SchemaRef),
    Batch(RecordBatch),
    End(Result<(), EngineError>),
}

/// Runs one query over `relations` and hands each result batch to `on_batch` as the query makes it,
/// on the caller's thread. Returns the schema of the result, which a query with no row still has.
/// `on_batch` returns `false` to stop the query.
///
/// The query runs on its own thread. The caller waits for it at most `max_duration`, the time its
/// own `on_batch` takes included, and stops waiting once `cancel` is set. A query the caller stopped
/// waiting for is told to stop at its next poll point; a CPU-bound operator ends on its own, held to
/// the memory limit.
pub(crate) fn execute(
    sql: &str,
    relations: &Relations,
    limits: QueryLimits,
    max_duration: Option<Duration>,
    cancel: &Arc<AtomicBool>,
    on_batch: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<SchemaRef, EngineError> {
    if cancel.load(Ordering::Relaxed) {
        return Err(EngineError::Cancelled);
    }
    let (sql, relations) = (sql.to_owned(), relations.clone());
    let abandoned = Arc::new(AtomicBool::new(false));
    let stops = Stops {
        cancel: Arc::clone(cancel),
        abandoned: Arc::clone(&abandoned),
    };
    let (sender, receiver) = std::sync::mpsc::sync_channel(RESULT_AHEAD_BATCHES);
    std::thread::Builder::new()
        .name("transform-query".to_owned())
        .spawn(move || {
            let end = query(&sql, &relations, limits, &stops, &sender);
            let _ = sender.send(Message::End(end));
        })
        .map_err(|e| EngineError::Other(e.to_string()))?;
    let result = receive(&receiver, max_duration, cancel, on_batch);
    if result.is_err() {
        abandoned.store(true, Ordering::Relaxed);
    }
    result
}

fn receive(
    receiver: &Receiver<Message>,
    max_duration: Option<Duration>,
    cancel: &AtomicBool,
    on_batch: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<SchemaRef, EngineError> {
    let started = Instant::now();
    let mut schema = None;
    loop {
        if cancel.load(Ordering::Relaxed) {
            return Err(EngineError::Cancelled);
        }
        let wait = match max_duration {
            Some(limit) => {
                let elapsed = started.elapsed();
                if elapsed >= limit {
                    return Err(EngineError::TimedOut);
                }
                (limit - elapsed).min(POLL)
            }
            None => POLL,
        };
        match receiver.recv_timeout(wait) {
            Ok(Message::Schema(planned)) => schema = Some(planned),
            Ok(Message::Batch(batch)) => {
                if !on_batch(batch) {
                    return Err(EngineError::Refused);
                }
            }
            Ok(Message::End(Ok(()))) => {
                return schema.ok_or_else(|| {
                    EngineError::Other("the query ended without a result schema".to_owned())
                });
            }
            Ok(Message::End(Err(error))) => return Err(error),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                return Err(EngineError::Other(
                    "the query thread ended without a result".to_owned(),
                ));
            }
        }
    }
}

/// Why a running query should stop: the invocation cancelled it, or its caller stopped waiting.
struct Stops {
    cancel: Arc<AtomicBool>,
    abandoned: Arc<AtomicBool>,
}

impl Stops {
    fn any(&self) -> bool {
        self.cancel.load(Ordering::Relaxed) || self.abandoned.load(Ordering::Relaxed)
    }
}

/// The session both a run and a plan use: the memory pool, the refusal of every object store and
/// of the disk, one partition, the JSON functions, and `relations` registered as streaming tables
/// whose reads `reads` counts.
fn session(
    relations: &Relations,
    max_memory_bytes: u64,
    reads: &Arc<Reads>,
) -> Result<SessionContext, EngineError> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(max_memory_bytes as usize, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .with_object_store_registry(Arc::new(NoObjectStores))
        .build_arc()
        .map_err(|e| EngineError::Other(e.to_string()))?;
    let mut config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(BATCH_ROWS);
    // A cast to VARCHAR gives Utf8, the type the destination columns have, not a string view that
    // no declared column can match.
    config.options_mut().sql_parser.map_string_types_to_utf8view = false;
    let mut ctx = SessionContext::new_with_config_rt(config, runtime);
    datafusion_functions_json::register_all(&mut ctx)
        .map_err(|e| EngineError::Other(e.to_string()))?;

    ctx.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(
        crate::json_bool::StrictJsonGetBool::default(),
    ));

    for (name, relation) in relations {
        let schema = relation.schema();
        let scan = Scan {
            name: name.clone(),
            schema: schema.clone(),
            relation: Arc::clone(relation),
            reads: Arc::clone(reads),
        };
        let table = StreamingTable::try_new(schema, vec![Arc::new(scan)])
            .map_err(|e| EngineError::Other(e.to_string()))?;
        ctx.register_table(name.as_str(), Arc::new(table))
            .map_err(|e| EngineError::Other(e.to_string()))?;
    }
    Ok(ctx)
}

/// The query thread: plans the SQL, then sends the result schema and each result batch. A send
/// waits for the caller, so the thread holds one batch besides those in the channel.
fn query(
    sql: &str,
    relations: &Relations,
    limits: QueryLimits,
    stops: &Stops,
    sender: &SyncSender<Message>,
) -> Result<(), EngineError> {
    if stops.any() {
        return Err(EngineError::Cancelled);
    }
    let reads = Arc::new(Reads::new(limits));
    let ctx = session(relations, limits.max_memory_bytes, &reads)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| EngineError::Other(e.to_string()))?;
    let result = runtime.block_on(async {
        let df = ctx.sql(sql).await.map_err(plan_failure)?;
        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
        // The caller went away: it already has its answer.
        let gone = |_| EngineError::Cancelled;
        sender.send(Message::Schema(schema)).map_err(gone)?;
        let stopped = async {
            while !stops.any() {
                tokio::time::sleep(POLL).await;
            }
        };
        tokio::select! {
            () = stopped => Err(EngineError::Cancelled),
            result = async {
                let mut stream = df.execute_stream().await.map_err(run_failure)?;
                while let Some(batch) =
                    std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await
                {
                    sender
                        .send(Message::Batch(batch.map_err(run_failure)?))
                        .map_err(gone)?;
                    // A stream may always be ready. Let the stop branch run between batches.
                    tokio::task::yield_now().await;
                }
                Ok(())
            } => result,
        }
    });
    // A scan that stopped the query is the cause of whatever the engine reported after it.
    match reads.take_stop() {
        Some(cause) => Err(cause),
        None => result,
    }
}

/// Plans one query over empty relations that have the given schemas, and returns the schema of its
/// result. Nothing is read or run: the query is parsed, analyzed (names and types), optimized and
/// planned physically, so an unknown column, an unknown function or a type error is found here, in
/// the engine's own message. The message can only name columns, functions and SQL fragments,
/// because no row exists.
pub(crate) fn plan(
    sql: &str,
    relations: &BTreeMap<String, SchemaRef>,
    max_memory_bytes: u64,
) -> Result<SchemaRef, EngineError> {
    let empty: Relations = relations
        .iter()
        .map(|(name, schema)| {
            let relation: Arc<dyn Relation> = Arc::new(NoRows(schema.clone()));
            (name.clone(), relation)
        })
        .collect();
    let limits = QueryLimits {
        max_memory_bytes,
        max_input_rows: 0,
        max_input_bytes: 0,
    };
    let ctx = session(&empty, max_memory_bytes, &Arc::new(Reads::new(limits)))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| EngineError::Other(e.to_string()))?;
    runtime.block_on(async {
        let df = ctx.sql(sql).await.map_err(plan_failure)?;
        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
        df.create_physical_plan().await.map_err(plan_failure)?;
        Ok(schema)
    })
}

/// A relation with a schema and no row, for planning.
struct NoRows(SchemaRef);

impl Relation for NoRows {
    fn schema(&self) -> SchemaRef {
        self.0.clone()
    }

    fn scan(&self) -> crate::Batches {
        Box::new(std::iter::empty())
    }
}

/// A failure to parse or plan the SQL. No input row has been read yet, so the engine's message can
/// only name columns, functions and fragments of the SQL text: it is kept, printable and truncated.
fn plan_failure(error: DataFusionError) -> EngineError {
    match error.find_root() {
        DataFusionError::ResourcesExhausted(_) => EngineError::ResourcesExhausted,
        DataFusionError::Internal(message) => EngineError::Other(message.clone()),
        other => EngineError::Sql(printable(&other.to_string(), MAX_MESSAGE_BYTES)),
    }
}

/// A failure while the query runs over the input. The engine's message can quote a cell (a cast of a
/// value, an overflow of two values), so it is dropped: the text names the class of the error only.
fn run_failure(error: DataFusionError) -> EngineError {
    match error.find_root() {
        DataFusionError::ResourcesExhausted(_) => EngineError::ResourcesExhausted,
        DataFusionError::Internal(message) => EngineError::Other(message.clone()),
        other => EngineError::Sql(format!(
            "the query failed while it ran over the input ({}); the engine's message is not shown \
             because it can quote a value",
            error_class(other)
        )),
    }
}

/// The class of an execution error, from its type and never from its text.
fn error_class(error: &DataFusionError) -> &'static str {
    use arrow::error::ArrowError;
    match error {
        DataFusionError::ArrowError(arrow, _) => match arrow.as_ref() {
            ArrowError::CastError(_) => "cast error",
            ArrowError::ParseError(_) => "parse error",
            ArrowError::DivideByZero => "division by zero",
            ArrowError::ArithmeticOverflow(_) => "arithmetic overflow",
            ArrowError::ComputeError(_) => "compute error",
            ArrowError::InvalidArgumentError(_) => "invalid argument",
            ArrowError::JsonError(_) => "json error",
            _ => "arrow error",
        },
        DataFusionError::Execution(_) => "execution error",
        DataFusionError::External(_) => "function error",
        DataFusionError::Plan(_) | DataFusionError::SchemaError(..) => "plan error",
        DataFusionError::NotImplemented(_) => "not implemented",
        _ => "engine error",
    }
}

/// `text` with every control character as a space, cut to at most `max` bytes at a character
/// boundary.
pub(crate) fn printable(text: &str, max: usize) -> String {
    let mut out = String::new();
    for c in text.chars() {
        let c = if c.is_control() { ' ' } else { c };
        if out.len() + c.len_utf8() > max {
            break;
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
#[path = "../tests/unit/engine/tests.rs"]
mod tests;
