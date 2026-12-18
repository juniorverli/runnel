//! Effect ports the interpreter drives (HTTP, secrets, objects, clock,
//! cancellation, and lease supervision) and the record sinks it feeds.
//! Adapters implement these; the core never performs I/O itself.
use super::{ExecutionError, Result};
use crate::dedup::DeduplicationInput;
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    time::{Duration, Instant},
};

/// Maximum serialized size of one durable async-source job control record.
pub const MAX_SOURCE_JOB_RECORD_BYTES: usize = 65_536;

/// Per-requester transport controls, independent of the run's total deadline.
/// `None` preserves the transport's existing default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct HttpTransportOptions {
    pub connect_timeout: Option<Duration>,
    pub read_timeout: Option<Duration>,
    pub tcp_keepalive: Option<bool>,
    /// The longest one attempt may take, from the first byte sent to the last byte read. It never
    /// exceeds the engine's per-attempt ceiling or what remains of the run. It is read by the
    /// engine at each send, not by the transport, so it plays no part in client selection.
    pub total_timeout: Option<Duration>,
}
impl HttpTransportOptions {
    /// Whether these values are within the supported requester transport bounds.
    pub fn validate(&self) -> bool {
        [self.connect_timeout, self.read_timeout]
            .into_iter()
            .flatten()
            .all(|value| !value.is_zero() && value <= Duration::from_secs(1_000_000))
            && self
                .total_timeout
                .is_none_or(|value| !value.is_zero() && value <= super::limits::REQUEST_TIMEOUT)
    }

    /// The most one attempt may take: the declared total, else the engine's ceiling.
    pub(crate) fn attempt_ceiling(&self) -> Duration {
        self.total_timeout
            .map_or(super::limits::REQUEST_TIMEOUT, |total| {
                total.min(super::limits::REQUEST_TIMEOUT)
            })
    }
}

// These deliberately have no Debug implementation: all fields may be sensitive.
pub struct HttpRequest {
    pub url: String,
    pub method: HttpMethod,
    pub headers: BTreeMap<String, String>,
    pub body: Option<Vec<u8>>,
    pub json_rpc_id: Option<Value>,
    pub transport: HttpTransportOptions,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpMethod {
    Get,
    Post,
    /// Object storage writes (Azure Blob Storage and other REST object stores).
    Put,
    Delete,
    Head,
}
impl HttpMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Delete => "DELETE",
            Self::Head => "HEAD",
        }
    }
}
pub struct HttpResponse {
    pub status: u16,
    /// Response headers by lower-case name; repeated headers are joined with `, `.
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}
/// A bidirectional byte stream (plain TCP or TLS) for an upgraded connection such as WebSocket.
pub trait BidirectionalStream: Read + Write + Send {}

impl<T: Read + Write + Send> BidirectionalStream for T {}

/// A response whose body is read incrementally. The reader returns a failure when the transport
/// times out or breaks; the core wraps it, so an adapter need not enforce `max_bytes` exactly.
pub struct HttpStreamResponse {
    pub status: u16,
    /// Response headers by lower-case name; repeated headers are joined with `, `.
    pub headers: BTreeMap<String, String>,
    pub body: Box<dyn Read + Send>,
}

impl HttpStreamResponse {
    /// An already buffered response as a reader, for ports that do not stream.
    pub fn buffered(response: HttpResponse) -> Self {
        Self {
            status: response.status,
            headers: response.headers,
            body: Box::new(std::io::Cursor::new(response.body)),
        }
    }
}

#[derive(Clone)]
pub struct SecretValue {
    pub version: String,
    pub value: String,
}
/// A transport must not transparently follow redirects: each response belongs to the URL in
/// the request passed to `send` or `send_streaming`. Redirect responses remain available to
/// the requester's rules, and credentials are never forwarded to a redirect target.
pub trait HttpPort {
    /// Whether this transport can honor all explicitly declared requester controls.
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        *options == HttpTransportOptions::default()
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse>;

    /// Send `request` and hand back the body as a reader instead of buffering it. `timeout`
    /// bounds the whole exchange, body included. The default buffers through
    /// [`send`](Self::send), so a port that does not stream keeps working; the runner reads
    /// incrementally only when [`streams_bodies`](Self::streams_bodies) says the reader is lazy.
    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse> {
        self.send(request, max_bytes, timeout)
            .map(HttpStreamResponse::buffered)
    }

    /// Whether [`send_streaming`](Self::send_streaming) reads the body lazily. A port that
    /// answers `false` is always called through `send`.
    fn streams_bodies(&self) -> bool {
        false
    }

    /// Open a TCP (or TLS for `https://`) connection to the host and port of `url`, applying the
    /// same scheme (`insecure_http_hosts`), egress, trust-root, and client-identity policies as
    /// [`send`](Self::send). Used by upgrade protocols such as WebSocket.
    fn open_socket(
        &mut self,
        url: &str,
        timeout: Duration,
    ) -> Result<Box<dyn BidirectionalStream>> {
        let _ = (url, timeout);
        Err(ExecutionError::Unsupported)
    }

    /// Create an independent transport handle for one scheduler worker.
    /// Stateful test or custom transports may keep the default and remain
    /// sequential; execution must not claim parallel support without handles.
    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        None
    }

    /// Present `pem` as the client certificate for a server that asks for one. The buffer holds
    /// the certificate chain and exactly one private key. An implementor keeps the key only inside
    /// its TLS client configuration, and never in an error, a log or a `Debug` output. A failed
    /// call leaves the previously installed identity in place. A transport without client
    /// certificates keeps this default, which refuses.
    fn install_client_identity(&mut self, pem: &[u8]) -> Result<()> {
        let _ = pem;
        Err(ExecutionError::Unsupported)
    }

    /// Open a gRPC server-streaming call (see [`GrpcCall`]). A transport without gRPC keeps this
    /// default, which refuses.
    fn open_grpc_stream(
        &mut self,
        call: &super::GrpcCall,
    ) -> std::result::Result<Box<dyn super::GrpcMessages>, super::GrpcFailure> {
        let _ = call;
        Err(super::GrpcFailure::Host(ExecutionError::Unsupported))
    }
}
pub trait SecretBackend {
    fn access(&mut self, resource: &str, timeout: Duration) -> Result<SecretValue>;

    /// The write side, for runtimes granted permission to add a version to the pipeline's
    /// named secrets (AD-7). A read-only runtime keeps the default, and a manifest whose OAuth
    /// authenticator rotates its refresh token is then refused when the run starts.
    fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
        None
    }

    /// Why the last call of this backend failed with `error`, as a closed class. A deadline is
    /// told by the error itself; a backend that knows more keeps the class of its last failure
    /// and says it here. The default says only that the store was not usable. It never carries a
    /// reference, a name or the store's text.
    fn failure_class(&self, error: &ExecutionError) -> super::SecretClass {
        match error {
            ExecutionError::Deadline => super::SecretClass::Deadline,
            _ => super::SecretClass::Unavailable,
        }
    }
}

/// The name the execution ports used before `SecretBackend`. Implementations and bounds written
/// against either name are the same trait.
pub use self::SecretBackend as SecretPort;

/// Adds a version to an existing secret. Never used by a run that has no
/// `token_rotation`.
pub trait SecretWritePort {
    /// Claim the credential across processes, verify that rotation can be persisted, and read
    /// its freshest version while holding that claim. Implementations must fail closed unless
    /// they provide shared exclusion. The claim covers the provider exchange and persistence;
    /// an ambiguous exchange must never be automatically taken over.
    fn begin_rotation(&mut self, _secret: &str, _timeout: Duration) -> Result<SecretValue> {
        Err(ExecutionError::Secret)
    }

    /// Release a successfully handled exchange under its original generation. `version` is
    /// the durable current version, allowing the next owner to bypass stale `latest` aliases.
    fn finish_rotation(&mut self, _secret: &str, _version: &str, _timeout: Duration) -> Result<()> {
        Err(ExecutionError::Secret)
    }

    /// Add `value` as a new version of `secret` (a secret resource name, without a version) and
    /// return the new version's resource name. Never retried: the caller fails the run if this
    /// fails, because the provider may already have invalidated the previous value.
    fn add_version(&mut self, secret: &str, value: &str, timeout: Duration) -> Result<String>;
}
/// Measured retained format buffers, not a process RSS measurement. Codec and footer
/// scratch and one bounded encoding slice may temporarily exceed the admission limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DestinationBufferMetrics {
    pub buffered_bytes: usize,
    pub peak_buffered_bytes: usize,
    pub limit_bytes: usize,
}

pub struct SinkCompletion {
    pub objects: Vec<crate::commit::ObjectRef>,
    pub buffer_metrics: DestinationBufferMetrics,
    /// For each stream merged incrementally (see [`RecordSink::merge_incrementally`]), the indexes of the
    /// committed objects it rewrote. The other committed objects of such a stream stay in the view.
    pub incremental: BTreeMap<usize, Vec<usize>>,
}

/// What reads the committed rows of one object: it hands them over a batch at a time to the
/// function it is given.
pub type CommittedRowsVisitor<'a> =
    dyn FnMut(&CommittedObject<'_>, &mut dyn FnMut(&[Value]) -> Result<()>) -> Result<()> + 'a;

/// One committed object a repair's deduplication read decodes: its bytes, read whole from the
/// control store, and what the decode verifies them against.
pub struct CommittedObject<'a> {
    pub format: super::DestinationFormat,
    pub bytes: &'a [u8],
    /// The row count the commit pointer records for the object.
    pub records: u64,
    /// The document of the output schema the object was written under.
    pub schema_document: &'a Value,
    pub identity: &'a crate::mapping::OutputIdentity,
}

pub trait RecordSink {
    /// Where this sink's destination lands raw files, when it can hold them. A stream that
    /// declares `files` fails the run with a configuration error when this is `None`. Wrappers
    /// forward this.
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn super::FileSinkProvider>> {
        None
    }

    /// The run budget already admitted for this sink, if an outer coordinator owns it.
    /// Wrappers forward this so source execution uses the same budget and does not reserve the
    /// destination a second time.
    fn admitted_run_memory(&self) -> Option<std::sync::Arc<super::MemoryBudget>> {
        None
    }

    /// Keep the run's destination reservation until this sink finishes, when supported.
    /// The default returns it to the runner, which holds it for extraction only. This is an
    /// estimated reservation, not a measurement of native allocations or process memory.
    fn retain_destination_reservation(
        &mut self,
        permit: super::MemoryPermit,
    ) -> Option<super::MemoryPermit> {
        Some(permit)
    }

    /// Destinations that map their own rows request a durable metadata context.
    fn wants_record_contexts(&self) -> bool {
        false
    }

    /// Whether the run reserves control-column metadata on the pipeline pointer before reading.
    /// A capture sink that writes no objects overrides to `false` so runs with no new input still
    /// take the idle release path even when output schemas use metadata columns.
    fn reserves_record_metadata(&self) -> bool {
        true
    }

    fn set_record_contexts(&mut self, _contexts: BTreeMap<String, crate::mapping::RecordContext>) {}

    /// A source that reads another pipeline's committed view announces, once per stream and
    /// before the stream's first page, the origin schema document, output identity and object
    /// format its rows were written under. A sink that needs typed columns for those rows reads
    /// them from the document, which the run has already verified. The default ignores it.
    fn origin_schema(
        &mut self,
        _stream_index: usize,
        _schema: &Value,
        _identity: &crate::mapping::OutputIdentity,
        _format: super::DestinationFormat,
    ) {
    }

    /// Whether the sink wants [`RecordSink::origin_schema`] for a stream that has nothing new in this
    /// run, as it does for a stream with pages (the announcement then comes with no page after it). A
    /// sink that types an empty relation for an idle stream says yes. The default says no, so an
    /// ordinary run reads no schema document for a stream it has nothing to read from.
    fn wants_idle_origin_schema(&self) -> bool {
        false
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<()>;

    /// Deliver a page whose records may be moved into the destination's buffers.
    fn owned_page(&mut self, stream_index: usize, records: Vec<Value>) -> Result<()> {
        self.page(stream_index, &records)
    }

    /// A page that a source decoded into a typed, columnar value the core does not know (the Arrow
    /// batch of a file source). The core does not map it: only a sink that takes such pages reads it,
    /// by downcasting, and answers `true`. A page with no row announces the stream's columns. The
    /// default answers `false`, and a source that has no other way to deliver its rows then fails.
    fn typed_page(&mut self, _stream_index: usize, _page: &dyn std::any::Any) -> Result<bool> {
        Ok(false)
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        DestinationBufferMetrics::default()
    }

    /// Whether this sink is, right now, the one an ordered delivery is blocked on: the first
    /// worker whose output has not been fully taken. A stage waiting for memory is admitted
    /// past the budget while it is, so the delivery can always advance. A sink that is not one
    /// of several ordered streams keeps the default.
    fn delivery_head(&self) -> bool {
        true
    }

    /// Whether this sink commits a checkpoint at the end of each completed
    /// datetime interval. Only destinations that declare `checkpoint_commit`
    /// answer yes; the runner then calls [`checkpoint`](Self::checkpoint).
    fn wants_checkpoints(&self) -> bool {
        false
    }

    /// Commit everything staged for `stream_index` together with `checkpoint`
    /// as one destination transaction. Returns the commit pointer generation
    /// when the destination also advanced the pointer, so the lease holder can
    /// keep renewing against it.
    ///
    /// `expected_generation` is the pointer generation the lease holder last
    /// saw. The destination must refuse the checkpoint when the pointer moved
    /// since, which fences a holder whose lease was taken over.
    fn checkpoint(
        &mut self,
        _stream_index: usize,
        _checkpoint: &crate::commit::CursorCheckpoint,
        _expected_generation: Option<u64>,
    ) -> Result<Option<u64>> {
        Ok(None)
    }

    /// Commit a checkpoint with access to the run clock. Transactional sinks
    /// can recheck lease expiry immediately before advancing the pointer.
    fn checkpoint_with_clock(
        &mut self,
        stream_index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
        _now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>> {
        self.checkpoint(stream_index, checkpoint, expected_generation)
    }

    /// Whether this sink keeps its rows in tables and commits each window of a repair itself, in
    /// one destination transaction ([`commit_repair_window`](Self::commit_repair_window)), instead of
    /// handing objects to the run's control store. Such a sink also answers `true` to
    /// [`wants_checkpoints`](Self::wants_checkpoints) for a repair run, and the runner leaves the
    /// deduplication of the window to it: the table is the authority for which keys exist.
    fn repair_commits_in_destination(&self) -> bool {
        false
    }

    /// Commit the rows staged for `stream_index` as one window of a repair, together with the
    /// repair's progress, in one destination transaction.
    ///
    /// The sink replaces or adds the staged rows as `window.dedup` says (see [`RepairWindowCommit`]),
    /// moves the pipeline's commit pointer by the window's progress in the same transaction, and
    /// never touches the stream's live cursor. `expected_generation` is the pointer generation the
    /// lease holder last saw: the sink refuses the window when the pointer moved since, which fences
    /// a holder whose lease was taken over. Returns the new generation and the counts the window
    /// adds, which are the runner's counts with the sink's own skipped and written figures.
    fn commit_repair_window(
        &mut self,
        _stream_index: usize,
        _window: &RepairWindowCommit<'_>,
        _expected_generation: Option<u64>,
        _now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<RepairWindowCommitted> {
        Err(ExecutionError::Unsupported)
    }

    /// Whether this sink holds the rows of a repair window of an `append_deduped` stream until
    /// [`merge_repair_window`](Self::merge_repair_window) merges them into the committed view. Only
    /// the deduplicating object sink answers yes; its repair stays in the commit pointer and not in
    /// a table.
    fn repair_merges_window(&self) -> bool {
        false
    }

    /// Merge the rows buffered for `stream_index` since the last call (one repair window) into the
    /// committed view `input` carries, by the stream's own dedup rule: the version with the
    /// greatest cursor value wins, and on a tie the one extracted last. Stage the merged view as
    /// new objects and return them. The sink holds nothing of the stream afterwards. This is the
    /// merge a run's `finish_deduplicated` makes, for one window instead of one run.
    ///
    /// # Errors
    /// [`ExecutionError::Unsupported`] for a sink that does not merge, and the merge's own errors
    /// (`Budget` for a view that does not fit the dedup buffer) otherwise. Nothing is committed.
    fn merge_repair_window(
        &mut self,
        _stream_index: usize,
        _input: DeduplicationInput,
        _progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        Err(ExecutionError::Unsupported)
    }

    /// Write `rows`, committed rows a repair keeps from an object whose period it replaces, as new
    /// objects of `stream_index`, and return them. The rows are written as they were stored and
    /// are not the run's records: no quality check counts them and no progress reports them. A
    /// sink that writes no object keeps the default.
    ///
    /// # Errors
    /// [`ExecutionError::Unsupported`] for a sink that does not write objects, and the write's own
    /// errors otherwise. Nothing is committed.
    fn repair_rewrite_rows(
        &mut self,
        _stream_index: usize,
        _rows: &[Value],
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        Err(ExecutionError::Unsupported)
    }

    /// Decode one committed object of this sink's own format into the output rows it holds, a batch
    /// at a time, for a repair's deduplication read. A sink that writes no object keeps the default.
    ///
    /// # Errors
    /// [`ExecutionError::Unsupported`] for a sink or a format that cannot decode, and the error of
    /// the decode or of `on_rows` otherwise.
    fn visit_committed_rows(
        &mut self,
        _object: &CommittedObject<'_>,
        _on_rows: &mut dyn FnMut(&[Value]) -> Result<()>,
    ) -> Result<()> {
        Err(ExecutionError::Unsupported)
    }

    /// For a sink whose checkpoints the run's control store publishes (GCS objects): stage
    /// everything buffered for `stream_index` and hand over the objects staged for it since
    /// the last checkpoint, which the final output then no longer includes. `None` means the
    /// sink commits its checkpoints itself, through [`checkpoint`](Self::checkpoint).
    fn take_checkpoint_objects(
        &mut self,
        _stream_index: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        Ok(None)
    }

    /// The control store published the staged objects and cursor for this stream.
    fn checkpoint_published(&mut self, _stream_index: usize) {}

    /// Best-effort publication of a checkpoint's committed view using the run's control store.
    fn publish_checkpoint_view(
        &mut self,
        _stream_index: usize,
        _control: &mut dyn crate::commit::CommitControlPort,
        _budget: Duration,
    ) {
    }

    /// Whether this sink stages each complete page of a full-refresh stream as objects it hands
    /// over ([`take_confirmed_page_objects`](Self::take_confirmed_page_objects)): what a plan that
    /// continues interrupted full refreshes (`resume_full_refresh`) needs. A run on a plan that
    /// does, with a sink that does not, fails before its first request.
    fn confirms_pages(&self) -> bool {
        false
    }

    /// Whether a complete page is worth confirming now: what the sink holds for `stream_index`
    /// is big enough to be cut as an object. A run confirms when it is (or a minute has passed),
    /// so a stream of small pages does not stage and save an object per page.
    fn page_confirmation_due(&self, _stream_index: usize) -> bool {
        true
    }

    /// For a sink that confirms pages: stage everything buffered for `stream_index` and hand over
    /// the objects staged for it since the last call, which the final output then no longer
    /// includes. The run saves them with the page's pagination position, so a later attempt
    /// publishes them without reading the page again. Called only after a complete page.
    fn take_confirmed_page_objects(
        &mut self,
        _stream_index: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        Ok(None)
    }

    /// The stream read the windows its run could hold and leaves the rest for the next run.
    fn windows_remaining(&mut self, _stream_index: usize) {}

    /// The stream stopped opening request windows because the run used its soft share of the
    /// deadline (`limits.soft_stop`), leaving `windows_left` for the next run (at least, when it
    /// also holds back windows past its partition limit). Called once per such stream, after
    /// [`Self::windows_remaining`], when the extraction ends. A sink that does not report keeps
    /// the default.
    fn soft_stopped(&mut self, _stream_index: usize, _windows_left: usize) {}

    /// A child stream stopped before the parent window it was reading closed (its soft stop, its
    /// deadline, a `max_*` limit) and committed the partitions of the window it had read in full:
    /// `committed` partitions of the window are done, this run's and earlier runs', and
    /// `remaining` are left for the next run, which reads only those. Called when the partial
    /// checkpoint is published. A sink that does not report keeps the default.
    fn window_committed_partially(
        &mut self,
        _stream_index: usize,
        _committed: usize,
        _remaining: usize,
    ) {
    }

    /// Cumulative observations for this extraction. Replaces the previous snapshot;
    /// called before checkpoints and once after successful extraction.
    fn source_schema_observations(
        &mut self,
        _observations: &BTreeMap<usize, super::SourceSchemaObservation>,
    ) {
    }

    /// What the run validated of each stream so far: the source observations and the values the
    /// mapper wrote as null, cumulative for the run. Replaces the previous snapshot; called with
    /// [`Self::source_schema_observations`], before a commit unit ends and once after a successful
    /// extraction. Counters and declared field names only; a sink that does not read them keeps
    /// the default.
    fn schema_validations(&mut self, _validations: &BTreeMap<usize, super::SchemaValidation>) {}

    /// Successful extraction evicted cursor entries that may be replayed next run.
    /// Only safe counts are passed; adapters persist them with their publication.
    fn partition_states_evicted(&mut self, _stream_index: usize, _count: usize) {}

    /// The same evictions as [`Self::partition_states_evicted`], by reason (entries of partitions
    /// the run did not resolve, and the oldest cursors) and with the size of the state kept. Called
    /// once per stream after a successful extraction, only for a stream that evicted something. A
    /// sink that does not report keeps the default.
    fn partition_state_evictions(
        &mut self,
        _stream_index: usize,
        _evictions: super::PartitionEvictions,
    ) {
    }

    /// A stream's cursor state could not be kept within `limit_bytes` even after evicting what
    /// may be evicted, or a single cursor value is larger than the limit: the run fails with a
    /// budget error. `state_bytes` is the size of the state that did not fit. The failed run's
    /// outcome code is the same `execution_failed` for every failure, so this is where a process
    /// can say which state it was. A sink that does not report keeps the default.
    fn partition_state_budget_exceeded(
        &mut self,
        _stream_index: usize,
        _state_bytes: usize,
        _limit_bytes: usize,
    ) {
    }

    /// Records of this stream were dated after its cursor's ceiling (the earlier of the window end
    /// and the run's clock), and `incremental.beyond` held the cursor to it (`clamp`), discarded
    /// them (`drop`) or failed the run (`fail`, called once before the failure). Called once per
    /// stream after a successful extraction for `clamp` and `drop`. A sink that does not report
    /// keeps the default.
    fn cursor_beyond_ceiling(&mut self, _stream_index: usize, _beyond: super::CursorBeyondCeiling) {
    }

    /// A response filter of `IGNORE` dropped `count` responses of this stream whose status was of
    /// `status_class` (`1xx` to `5xx`, or `other`). `first_page` says whether the read had not
    /// started paginating, so the partition or window was skipped with no record, or had, so
    /// the read stopped incomplete and the run fails. The first kind is called once for each
    /// class after a successful extraction, with the count; the second at once, with a count
    /// of one, from the thread that reads the page. No partition key or response value is
    /// passed. A sink that does not report keeps the default.
    fn response_ignored(
        &mut self,
        _stream_index: usize,
        _status_class: &str,
        _first_page: bool,
        _count: usize,
    ) {
    }

    /// A budget ended the run while this stream was read: its memory, a record's size, or a quota
    /// of requests, pages, records or partitions. The failed run's outcome code is the same
    /// `execution_failed` for every failure, so this is where a process can say which limit it was
    /// and which setting changes it. Called at most once for a window, from the thread that reads
    /// it; a sink that does not report keeps the default.
    fn budget_refused(&mut self, _stream_index: usize, _refusal: &BudgetRefusal) {}

    /// The run's memory budget could not hold the destination's buffer and the reserve kept free
    /// for the reader, so the run stopped before its first request. Called once, from the thread
    /// that starts the run; a sink that does not report keeps the default.
    fn admission_refused(&mut self, _refusal: &super::AdmissionRefusal) {}
}

/// One window of a repair that a table sink commits.
#[derive(Clone, Debug)]
pub struct RepairWindowCommit<'a> {
    pub repair_id: &'a str,
    pub dedup: crate::commit::RepairDedup,
    /// The window `[begin, end)` on the cursor field. Every staged row lies inside it.
    pub begin: chrono::DateTime<chrono::Utc>,
    pub end: chrono::DateTime<chrono::Utc>,
    /// The instant the repair is done through once this window commits (the window's end).
    pub done_through: chrono::DateTime<chrono::Utc>,
    /// Windows read since the last commit, this one included, and the counts the runner holds for
    /// them: `rows_written` is the number of rows staged, the skipped counts are zero until the sink
    /// sets them.
    pub windows: u64,
    pub counts: crate::commit::RepairCounts,
}

/// What a table sink committed for one window of a repair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RepairWindowCommitted {
    /// The pointer generation the transaction wrote, or `None` when it recorded nothing.
    pub generation: Option<u64>,
    /// The counts the window added to the repair: what the sink wrote and skipped.
    pub counts: crate::commit::RepairCounts,
}

/// The limit a [`BudgetRefusal`] names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BudgetLimit {
    /// The run's retained-memory budget (`--memory-limit-bytes`): an admission was refused.
    Memory,
    /// The parent-stream rows held at once would pass `resources.parent_cache_bytes`.
    ParentRows,
    /// A record is larger than one record may be (`resources.record_bytes`), or a page passed the run's
    /// record or response limit while it was being read, before its records were counted.
    Record,
    /// The error did not retain enough information to identify the limit.
    Unknown,
    Records,
    Pages,
    Requests,
    Partitions,
}

impl BudgetLimit {
    pub fn name(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::ParentRows => "parent_rows",
            Self::Record => "record",
            Self::Unknown => "unknown",
            Self::Records => "records",
            Self::Pages => "pages",
            Self::Requests => "requests",
            Self::Partitions => "partitions",
        }
    }

    /// What an operator changes to raise it, and what makes a run need less of it.
    pub fn remedy(self) -> &'static str {
        match self {
            Self::Memory => {
                "Lower the provider's page size, or raise --memory-limit-bytes with the instance memory"
            }
            Self::ParentRows => {
                "Raise resources.parent_cache_bytes (and --memory-limit-bytes with it) if the parent rows of one run are real, or read fewer parent rows per run: a shorter window or a bounded end date"
            }
            Self::Record => {
                "Raise resources.record_bytes (and --memory-limit-bytes with it) if records this large are real, raise limits.max_records or limits.max_response_bytes if the page is what passed its limit, or lower the provider's page size"
            }
            Self::Unknown => {
                "Inspect the run settings and source response; the limit was not identified"
            }
            Self::Records => {
                "Raise limits.max_records (at most 1000000) or read fewer streams per run"
            }
            Self::Pages => {
                "Raise limits.max_pages (at most 10000) or raise the provider's page size"
            }
            Self::Requests => {
                "Raise limits.max_requests (at most 10000) or raise the provider's page size"
            }
            Self::Partitions => "Raise limits.max_partitions (at most 10000) or read fewer parents",
        }
    }
}

/// What a run knew when a budget ended it: counters of the run and estimates of retained heap, never
/// process memory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BudgetRefusal {
    pub limit: BudgetLimit,
    /// The run's retained-memory budget (`--memory-limit-bytes`).
    pub memory_limit_bytes: usize,
    /// What the run held when it was refused.
    pub memory_held_bytes: usize,
    /// The most the run held at once.
    pub memory_peak_bytes: usize,
    /// A batch handed to the destination holds this many estimated bytes (`resources.batch_bytes`).
    pub batch_bytes: usize,
    /// The most estimated bytes one record may retain (`resources.record_bytes`).
    pub record_bytes: usize,
    /// The records per page the stream's paginator asks for, when the manifest sets one.
    pub page_size: Option<usize>,
    /// What the run had read when it stopped.
    pub records: usize,
    pub pages: usize,
    pub requests: usize,
}

/// A destination collector that turns completed source pages into its own
/// publication input after the coordinator has derived selected cursors.
pub trait DestinationRecordSink: RecordSink {
    type Input;

    fn finish_selected(
        self,
        cursor_checkpoints: &BTreeMap<usize, crate::commit::CursorCheckpoint>,
    ) -> Result<Self::Input>;
}

pub trait CompletingRecordSink: RecordSink {
    fn finish(self) -> Result<Vec<crate::commit::ObjectRef>>;

    /// Preserve destination metrics when completion consumes the sink. Format writers
    /// override this to include the final footer and deduplicating compaction.
    fn finish_with_metrics(self) -> Result<SinkCompletion>
    where
        Self: Sized,
    {
        let buffer_metrics = self.destination_buffer_metrics();
        self.finish().map(|objects| SinkCompletion {
            objects,
            buffer_metrics,
            incremental: BTreeMap::new(),
        })
    }

    /// [`Self::finish_with_metrics`] for a run that keeps its lease while the sink finishes. A sink
    /// whose finish takes long, or hands its work to a stage that does, supervises the lease
    /// through `progress` whatever the write mode is. The default finishes as before and does not
    /// touch `progress`.
    fn finish_supervised_with_metrics(
        self,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<SinkCompletion>
    where
        Self: Sized,
    {
        let _ = progress;
        self.finish_with_metrics()
    }

    fn finish_deduplicated(
        self,
        _input: DeduplicationInput,
    ) -> Result<Vec<crate::commit::ObjectRef>>
    where
        Self: Sized,
    {
        Err(ExecutionError::Unsupported)
    }

    /// Ask a deduplicating sink to merge these streams incrementally: only the committed objects that
    /// hold a changed key are rewritten, and the rest stay in the view. Returns whether the sink will;
    /// a sink that does not deduplicate, or spills its merge, declines and merges every stream whole.
    fn merge_incrementally(&mut self, _streams: &std::collections::BTreeSet<usize>) -> bool {
        false
    }

    /// Whether this sink merges deduplicated output through local spill files (an opt-in
    /// runtime setting). Such a sink takes the committed view one object at a time through
    /// [`CompletingRecordSink::spill_committed_object`], so the view is read up to the response
    /// quota rather than the sink's buffer room, and the merge input then carries no objects.
    fn spills_deduplication(&self) -> bool {
        false
    }

    /// Hand one committed object of `stream_index`, in commit order, to a spilling sink, which
    /// decodes it to its spill files and drops it. `max_records` and `max_bytes` are the merge's
    /// quotas, as in [`DeduplicationInput`].
    fn spill_committed_object(
        &mut self,
        _stream_index: usize,
        _object: Vec<u8>,
        _max_records: usize,
        _max_bytes: usize,
        _progress: &mut dyn DeduplicationProgress,
    ) -> Result<()> {
        Err(ExecutionError::Unsupported)
    }

    /// Finish deduplicated output while periodically checking the run's lease,
    /// deadline, and cancellation state. Implementations that do not perform
    /// long-running compaction may use the default single checkpoint.
    fn finish_deduplicated_supervised(
        self,
        input: DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<crate::commit::ObjectRef>>
    where
        Self: Sized,
    {
        progress.checkpoint()?;
        self.finish_deduplicated(input)
    }

    fn finish_deduplicated_supervised_with_metrics(
        self,
        input: DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<SinkCompletion>
    where
        Self: Sized,
    {
        let buffer_metrics = self.destination_buffer_metrics();
        self.finish_deduplicated_supervised(input, progress)
            .map(|objects| SinkCompletion {
                objects,
                buffer_metrics,
                incremental: BTreeMap::new(),
            })
    }
}

/// A cooperative run-control hook used during bounded destination compaction.
pub trait DeduplicationProgress {
    /// Renew the lease when due and stop on cancellation or work-deadline expiry.
    fn checkpoint(&mut self) -> Result<()>;

    /// Apply lease and run-deadline bounds to one destination object write.
    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration>;

    /// How long work that does not renew the lease may run from now on, with the lease renewed
    /// first when it is due: until a third of the lease's time to live before it lapses, the end
    /// the commit's verifications and every checkpoint publication keep to, and never past the
    /// run's work deadline. `None` when this progress holds no lease, which bounds nothing.
    fn lease_window(&mut self) -> Result<Option<Duration>> {
        Ok(None)
    }
}
pub struct DiscardSink;
impl RecordSink for DiscardSink {
    fn page(&mut self, _: usize, _: &[Value]) -> Result<()> {
        Ok(())
    }
}
pub trait ObjectPort {
    /// Create an immutable object and return its nonzero numeric generation.
    /// The generation must identify that exact stored incarnation across
    /// handles and process restarts; a process-local token is insufficient.
    /// A separate data store may use the actual generation of a durable,
    /// write-once control binding to its exact provider version. Every read and
    /// verification must resolve that binding; opaque versions cannot be
    /// hashed/truncated into numbers or substituted for control CAS/fencing.
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64>;

    /// Where this destination lands raw files beside its data, when it can hold them.
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn super::FileSinkProvider>> {
        None
    }
}

/// Write a part at the immutable name its commit pointer will reference.
/// A destination may still copy the part when publishing a separate layout.
pub fn write_immutable_part(
    store: &mut (impl ObjectPort + ?Sized),
    path: String,
    data: Vec<u8>,
    records: u64,
    timeout: Duration,
) -> Result<crate::commit::ObjectRef> {
    let bytes = data.len() as u64;
    let sha256 = crate::digest::sha256_hex(&data);
    let generation = store.put(&path, data, timeout)?;
    if generation == 0 {
        return Err(ExecutionError::Sink);
    }
    Ok(crate::commit::ObjectRef {
        path,
        generation,
        sha256,
        bytes,
        records,
    })
}

pub trait Clock {
    fn now(&self) -> DateTime<Utc>;
    fn elapsed(&self) -> Duration;
    fn sleep(&mut self, duration: Duration);

    /// One draw in `[0, 1]` for the jitter on a retry wait. The default is `0.0`, which adds no
    /// jitter, so an injected clock keeps every wait exact. [`SystemClock`] draws a random value;
    /// a test clock returns the draw it scripts.
    fn jitter_unit(&self) -> f64 {
        0.0
    }

    /// Fork a worker clock that shares this run's monotonic origin.
    /// Injected or stateful clocks can keep the default and remain sequential.
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        None
    }
}

/// The repair a run holds: what its claim returned, and the one thing the windows start from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairHold {
    pub repair_id: String,
    /// The run's own ID (`repair-<id>-<n>`), which its claim derived.
    pub run_id: String,
    /// The first window starts here.
    pub done_through: DateTime<Utc>,
    /// Whether the stream is `append_deduped`: each window's commit replaces the view with the
    /// merge of the view and the window, under the stream's own dedup rule, instead of appending.
    pub merges_view: bool,
}

pub trait LeaseSupervisor: Send {
    /// Transfer saved occurrence counts for one selected append stream.
    fn take_cursor_boundary(&mut self, _: usize) -> BTreeMap<String, u32> {
        BTreeMap::new()
    }

    /// Transfer the validators (`ETag`, `Last-Modified`) the last commit of one conditional
    /// stream stored. The default holds none, so a supervisor that does not keep them never
    /// makes a stream send a conditional request.
    fn take_http_validators(&mut self, _: usize) -> Option<crate::commit::HttpValidators> {
        None
    }

    fn record_context(
        &mut self,
        _stream: &str,
        _now: DateTime<Utc>,
    ) -> Result<Option<crate::mapping::RecordContext>> {
        Ok(None)
    }

    fn before_effect(&mut self, now: DateTime<Utc>) -> Result<()>;

    /// Adopt the pointer generation after the destination advanced the pointer
    /// inside its own transaction (a checkpoint commit).
    fn adopt_pointer_generation(&mut self, _generation: u64) {}

    /// The commit pointer generation this holder last observed or wrote.
    fn pointer_generation(&self) -> Option<u64> {
        None
    }

    fn bound_timeout(&self, now: DateTime<Utc>, timeout: Duration) -> Result<Duration>;

    /// The time one effect of `timeout` may take, asked right after [`Self::before_effect`]. As
    /// [`Self::bound_timeout`], except near the renewal point: an effect that would get less than
    /// half its time there, and that is too early to renew, runs past the point instead, ending a
    /// third of the TTL before the lease deadline at the latest (the rule a commit's verification
    /// follows). A source that makes many effects in a row, such as one object read each, asks this,
    /// so none of them gets only the sliver left before the point. The next `before_effect` renews.
    fn bound_effect_timeout(&self, now: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        self.bound_timeout(now, timeout)
    }

    fn record_secret_versions(
        &mut self,
        pins: &BTreeMap<String, String>,
        now: DateTime<Utc>,
    ) -> Result<()>;

    /// Publish one checkpoint of this run's `stream` (an incremental append): `objects`
    /// join its committed view and `checkpoint` becomes its cursor, while the run stays
    /// active. `clock` must be live, so the lease is renewed while the objects are verified;
    /// `work_left` bounds each effect by the run's remaining work time, or is `None` once the
    /// run must stop. Returns the new pointer generation, or `None` when there was nothing to
    /// publish.
    fn commit_checkpoint(
        &mut self,
        _stream: &str,
        _identity: &crate::mapping::OutputIdentity,
        _objects: Vec<crate::commit::ObjectRef>,
        _checkpoint: &crate::commit::CursorCheckpoint,
        _clock: &dyn Fn() -> DateTime<Utc>,
        _work_left: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        Err(ExecutionError::Unsupported)
    }

    /// Publish a checkpoint with cumulative, value-free source diagnostics.
    /// Existing supervisors retain the checkpoint behavior through the default.
    #[allow(clippy::too_many_arguments)]
    fn commit_checkpoint_with_observation(
        &mut self,
        stream: &str,
        identity: &crate::mapping::OutputIdentity,
        objects: Vec<crate::commit::ObjectRef>,
        checkpoint: &crate::commit::CursorCheckpoint,
        _observation: Option<super::SourceSchemaObservation>,
        clock: &dyn Fn() -> DateTime<Utc>,
        work_left: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        self.commit_checkpoint(stream, identity, objects, checkpoint, clock, work_left)
    }

    /// The repair this holder's run performs: its ID and where the first window starts. `None`
    /// for a run that is not a repair.
    fn repair_hold(&self) -> Option<&RepairHold> {
        None
    }

    /// Whether a live run has asked this repair run to step aside since the run's claim (see
    /// `commit::write_yield_request`). A control read that fails answers `false`: the request is a
    /// courtesy, and a store that fails fails the next commit as well. `false` for a run that is
    /// not a repair.
    fn repair_yield_requested(&mut self, _now: DateTime<Utc>) -> bool {
        false
    }

    /// Commit one window of this run's repair in one pointer swap: `objects` join `stream`'s view and
    /// `progress` moves the repair's entry, while the run stays active and the stream's cursor stays
    /// as it is. With no object the swap records progress alone. `clock` and `work_left` are as for
    /// [`commit_checkpoint`](Self::commit_checkpoint). Returns the new pointer generation, or `None`
    /// when there was nothing to record.
    #[allow(clippy::too_many_arguments)]
    fn commit_repair_window(
        &mut self,
        _stream: &str,
        _identity: &crate::mapping::OutputIdentity,
        _objects: Vec<crate::commit::ObjectRef>,
        _progress: &crate::commit::RepairProgress,
        _observation: Option<super::SourceSchemaObservation>,
        _clock: &dyn Fn() -> DateTime<Utc>,
        _work_left: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        Err(ExecutionError::Unsupported)
    }

    /// Commit one window of a replacing repair in one pointer swap: the stream's view becomes `kept`
    /// (objects of the view the window leaves alone, in view order) followed by `objects` (the
    /// window's parts and the rewrites of mixed objects). Objects the view loses are not deleted
    /// here; the caller deletes them after this commit is published. Other arguments are as for
    /// [`commit_repair_window`](Self::commit_repair_window).
    #[allow(clippy::too_many_arguments)]
    fn commit_repair_replacement(
        &mut self,
        _stream: &str,
        _identity: &crate::mapping::OutputIdentity,
        _objects: Vec<crate::commit::ObjectRef>,
        _kept: &[crate::commit::ObjectRef],
        _progress: &crate::commit::RepairProgress,
        _observation: Option<super::SourceSchemaObservation>,
        _clock: &dyn Fn() -> DateTime<Utc>,
        _work_left: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        Err(ExecutionError::Unsupported)
    }

    /// Give a post-checkpoint publisher the control store and a total budget within this lease.
    fn with_checkpoint_control(
        &mut self,
        _now: DateTime<Utc>,
        _work_left: Duration,
        _publish: &mut dyn FnMut(&mut dyn crate::commit::CommitControlPort, Duration),
    ) {
    }

    /// The pipeline this lease belongs to: a full-refresh continuation is scoped to it.
    fn pipeline_id(&self) -> Option<&str> {
        None
    }

    /// Start or continue the full-refresh generation `identity` names (see
    /// [`crate::commit::begin_continuation`]); adopt the pointer generation its registry write
    /// produced. `clock` must be live. A supervisor without a commit pointer keeps the default,
    /// and a plan that asks for continuation then fails before its first request.
    fn continuation_begin(
        &mut self,
        _identity: &crate::commit::ContinuationIdentity,
        _max_age: Duration,
        _clock: &dyn Fn() -> DateTime<Utc>,
    ) -> Result<crate::commit::Begun> {
        Err(ExecutionError::Unsupported)
    }

    /// Save a complete page: `objects` and the position after it (see
    /// [`crate::commit::confirm_continuation`]). Fails when another attempt took the record over.
    fn continuation_confirm(
        &mut self,
        _handle: &mut crate::commit::ContinuationHandle,
        _objects: Vec<crate::commit::ObjectRef>,
        _position: crate::commit::ContinuationPosition,
        _clock: &dyn Fn() -> DateTime<Utc>,
    ) -> Result<()> {
        Err(ExecutionError::Unsupported)
    }

    /// Stable logical-run identity for namespacing resumable source jobs.
    /// Destination adapters expose the run ID already fenced by this lease.
    fn source_job_run_id(&self) -> Option<&str> {
        None
    }

    /// Read a durable source-job record under the current run lease. Keys are
    /// lowercase SHA-256 digests; records are adapter-owned, bounded bytes.
    fn read_source_job_record(
        &mut self,
        _key: &str,
        _now: DateTime<Utc>,
        _timeout: Duration,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        Err(ExecutionError::SourceJobControl)
    }

    /// Create or replace a durable source-job record with a generation guard.
    /// The coordinator scopes the record to its pipeline and checks the
    /// current owner/fence before the control-store write.
    fn compare_and_swap_source_job_record(
        &mut self,
        _key: &str,
        _expected_generation: Option<u64>,
        _bytes: Vec<u8>,
        _now: DateTime<Utc>,
        _timeout: Duration,
    ) -> Result<u64> {
        Err(ExecutionError::SourceJobControl)
    }
}

pub trait CancellationPort {
    fn is_cancelled(&self) -> bool;

    /// Fork a worker-safe view of this run's cancellation signal. Stateful
    /// single-thread fixtures may keep the default and remain sequential.
    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        None
    }

    /// Fork a view of this signal for threads that end before the port does (a scoped pool of
    /// downloads inside one worker): the fork may borrow from the port. A port whose signal lives
    /// only for a batch of workers forks here, where it cannot fork for the whole run. The default
    /// is [`Self::fork_for_worker`].
    fn fork_scoped(&self) -> Option<Box<dyn CancellationPort + Send + '_>> {
        self.fork_for_worker()
            .map(|port| port as Box<dyn CancellationPort + Send + '_>)
    }
}

pub struct NeverCancelled;
impl CancellationPort for NeverCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }

    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        Some(Box::new(Self))
    }
}

pub struct SystemClock(Instant);
impl Default for SystemClock {
    fn default() -> Self {
        Self(Instant::now())
    }
}
impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }
    fn sleep(&mut self, d: Duration) {
        std::thread::sleep(d);
    }

    fn jitter_unit(&self) -> f64 {
        // UUID v4's low 53 bits are random (outside its version and variant bits): the mantissa
        // of an `f64` in the unit interval.
        const MASK: u64 = (1u64 << 53) - 1;
        (uuid::Uuid::new_v4().as_u128() as u64 & MASK) as f64 / MASK as f64
    }

    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        Some(Box::new(Self(self.0)))
    }
}
