//! The raw-file execution stage: for each record of a stream that declares `files`, download the
//! file the record points to into the destination's [`FileSink`] and write the outcome into the
//! row's `_runnel_file_*` columns. The files land before the record is mapped and handed to the
//! destination; the columns join the mapped row, so the raw payload the row keeps is the record
//! exactly as the source sent it.
//!
//! * A bounded pool: at most `concurrency` downloads run at once, each on its own forked HTTP
//!   transport and its own sink, which the run keeps from page to page (a child stream's page
//!   often holds one file). Outcomes are written back in record order, whatever the order
//!   the downloads finished in, so checkpoints and raw ids stay sequential.
//! * The run reserves `concurrency x (upload_chunk_bytes + 1 MiB)` from its memory budget before
//!   the first download and holds it to the end of the run.
//! * `max_files_per_run` and `max_run_bytes` are run-wide: a file that would start past either is
//!   `deferred` and retried when the source sends its record again. Five `auth_failed` in a row
//!   open a stream's circuit, and the rest of that stream is `deferred` for the run.
//! * Every file object exists before its row reaches the destination, and so before the commit
//!   pointer moves: this stage runs ahead of the sink, never after it.
//! * A stream whose `file_uploader` lists its files (`list_path`) reads each element of the record's
//!   list as a file, and the record's row holds one JSON array of their outcomes
//!   ([`FILE_LIST_COLUMN`]). A file that fails is a status in its own element; the record and the
//!   other files still land. A list over `max_files_per_run` is a run-stopping diagnostic, never a
//!   shortened list.
//! * A download under the requester's own token gets one refresh and one retry when the source
//!   answers 401; a second 401 is `auth_failed`.
//! * No download URL, header or provider body reaches a column, a report or an error.
use super::auth::FileCredential;
use super::{
    ExecutionError, FileLandingFault, HttpPort, MemoryBudget, MemoryPermit, Result, safe_url,
};
use crate::attachments::SensitiveUrl;
use crate::expression::{Context, Page, Template};
use crate::file_download::{
    CODE_SINK_UNAVAILABLE, FileFetchPolicy, FileFetchTimeouts, FileOutcome, FileReason,
    FileRequest, FileSink, FileSinkError, FileSinkProvider, FileSpan, FileStreamReport,
    OriginPolicy, StorageClass, TraceContext, fetch_file, origin_refused, sink_reason,
};
use crate::files::{FileUploader, FilesConfig};
use crate::mapping::file_columns::{
    FILE_BYTES_COLUMN, FILE_COLUMN_PREFIX, FILE_CONTENT_TYPE_COLUMN, FILE_GENERATION_COLUMN,
    FILE_HTTP_STATUS_COLUMN, FILE_LIST_COLUMN, FILE_PATH_COLUMN, FILE_REASON_COLUMN,
    FILE_SHA256_COLUMN, FILE_STATUS_COLUMN, FileStatus,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// The diagnostic code of a record whose list holds more files than `max_files_per_run` allows.
pub(crate) const CODE_LIST_LIMIT: &str = "RNL-FILES-LIST-LIMIT";

/// Five `auth_failed` in a row open a stream's circuit for the rest of the run.
pub const AUTH_FAILURE_CIRCUIT_LIMIT: u32 = 5;
/// What each in-flight download holds besides the upload chunk: the read buffers and the
/// hash and header state around it.
pub const FILE_BUFFER_SLACK_BYTES: usize = 1024 * 1024;
/// The longest object name below the stream directory, in bytes.
pub const MAX_FILE_NAME_BYTES: usize = 512;
/// The published area below the destination prefix that landed files live in.
pub const RAW_DIRECTORY: &str = "raw";
/// The directory of landed files below `raw/<raw_path>/`:
/// `raw/<raw_path>/_files/<raw_name>/<name>`. It sits beside the stream directories of committed
/// data and never inside one, so a stream's table wildcard (`raw/<raw_path>/<raw_name>/*`) never
/// reads a file.
pub const FILES_DIRECTORY: &str = "_files";

/// One stream's file landing, compiled from the pipeline's `files` block and the manifest's
/// `file_uploader`.
#[derive(Clone)]
pub(crate) struct StreamFiles {
    /// The stream's raw name: its directory segment below `raw/<raw_path>/_files/`.
    pub(crate) stream_name: String,
    pub(crate) config: FilesConfig,
    pub(crate) uploader: FileUploader,
    pub(crate) name_template: Template,
    pub(crate) policy: FileFetchPolicy,
    /// The download URL template, when the requester builds the URL from the record.
    pub(crate) url: Option<Template>,
    /// Query parameters of that URL, each value a template.
    pub(crate) parameters: Vec<(String, Template)>,
    /// Request headers, each value a template. Sent only to the origin of the rendered URL.
    pub(crate) headers: Vec<(String, Template)>,
    /// The static credential the requester names, read from the run's config for each request.
    pub(crate) credential: Option<FileCredential>,
    /// Where the record's list of files sits, when the stream lists its files: each element is one
    /// file, and the download target is read from the element.
    pub(crate) list: Option<Vec<String>>,
}

impl StreamFiles {
    /// Compile one stream's landing.
    ///
    /// # Errors
    /// [`ExecutionError::Configuration`] when an origin or a template is refused.
    pub(crate) fn new(
        stream_name: &str,
        config: FilesConfig,
        uploader: FileUploader,
        insecure_http: crate::insecure_http::InsecureHttpHosts,
        credential: Option<FileCredential>,
    ) -> Result<Self> {
        let origins = OriginPolicy::new(&config.allowed_origins)
            .map_err(|_| ExecutionError::Configuration)?;
        let timeouts = FileFetchTimeouts {
            first_byte: Duration::from_secs(config.timeouts.first_byte_seconds),
            idle: Duration::from_secs(config.timeouts.idle_seconds),
            file: Duration::from_secs(config.timeouts.file_seconds),
        };
        let mut policy = FileFetchPolicy::new(
            origins,
            config.content_types.clone(),
            config.max_file_bytes,
            timeouts,
        );
        policy.reuse_existing = config.reuse_existing;
        policy.insecure_http = insecure_http;
        let name_template = Template::parse_record_value(&uploader.filename_template)
            .map_err(|_| ExecutionError::Configuration)?;
        let url = uploader
            .url_template
            .as_deref()
            .map(Template::parse_record_value)
            .transpose()
            .map_err(|_| ExecutionError::Configuration)?;
        let parse_pairs = |pairs: &BTreeMap<String, String>| {
            pairs
                .iter()
                .map(|(name, text)| {
                    Template::parse_record_value(text)
                        .map(|template| (name.clone(), template))
                        .map_err(|_| ExecutionError::Configuration)
                })
                .collect::<Result<Vec<_>>>()
        };
        let parameters = parse_pairs(&uploader.parameters)?;
        let headers = parse_pairs(&uploader.headers)?;
        let list = uploader.list_path.clone();
        Ok(Self {
            stream_name: stream_name.to_owned(),
            config,
            uploader,
            name_template,
            policy,
            url,
            parameters,
            headers,
            credential,
            list,
        })
    }

    fn chunk_bytes(&self) -> usize {
        usize::try_from(self.config.upload_chunk_bytes).unwrap_or(usize::MAX)
    }

    /// The memory this stream's downloads hold at once.
    fn reserve_bytes(&self) -> usize {
        let chunk = usize::try_from(self.config.upload_chunk_bytes).unwrap_or(usize::MAX);
        let each = chunk.saturating_add(FILE_BUFFER_SLACK_BYTES);
        usize::try_from(self.config.concurrency)
            .unwrap_or(usize::MAX)
            .saturating_mul(each)
    }
}

/// The streams of a plan that land files, by source index, and the raw path they land under
/// (`raw/<raw_path>/_files/<raw_name>/`; see `crate::raw_names`).
#[derive(Clone, Default)]
pub(crate) struct FileLanding {
    raw_path: String,
    streams: BTreeMap<usize, StreamFiles>,
    /// How many workers land a stream's files at once: the partitions its run reads at once
    /// (`partitions.concurrency`), each landing the files of its own pages. A stream that is not
    /// in the map has one.
    pools: BTreeMap<usize, usize>,
}

impl FileLanding {
    pub(crate) fn new(raw_path: &str, streams: BTreeMap<usize, StreamFiles>) -> Self {
        Self {
            raw_path: raw_path.to_owned(),
            streams,
            pools: BTreeMap::new(),
        }
    }

    /// The source indices of the streams that land files.
    pub(crate) fn indices(&self) -> Vec<usize> {
        self.streams.keys().copied().collect()
    }

    /// Set how many workers land each stream's files at once.
    pub(crate) fn set_pools(&mut self, pools: BTreeMap<usize, usize>) {
        self.pools = pools;
    }

    /// Whether a stream that lands files has more than one worker landing them.
    pub(crate) fn is_pooled(&self) -> bool {
        self.pools.values().any(|pool| *pool > 1)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    pub(crate) fn of(&self, stream_index: usize) -> Option<&StreamFiles> {
        self.streams.get(&stream_index)
    }

    pub(crate) fn contains_any(&self, indices: &[usize]) -> bool {
        indices.iter().any(|index| self.streams.contains_key(index))
    }

    /// The memory the run reserves before its first download: the most any one stream holds,
    /// because streams run one after another. A stream whose partitions are read at once holds
    /// the downloads of every worker together: workers x `files.concurrency` x
    /// (`upload_chunk_bytes` + the read buffers).
    pub(crate) fn reserve_bytes(&self) -> usize {
        self.streams
            .iter()
            .map(|(index, stream)| {
                let workers = self.pools.get(index).copied().unwrap_or(1).max(1);
                stream.reserve_bytes().saturating_mul(workers)
            })
            .max()
            .unwrap_or(0)
    }

    /// The name a record's file has below the destination prefix, or why it has none.
    fn object_name(
        &self,
        stream: &StreamFiles,
        config: &Map<String, Value>,
        record: &Value,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Option<String> {
        let rendered = render_text(&stream.name_template, config, record, now)?;
        let name = format!(
            "{RAW_DIRECTORY}/{}/{FILES_DIRECTORY}/{}/{rendered}",
            self.raw_path, stream.stream_name
        );
        valid_object_name(&name).then_some(name)
    }
}

/// A template rendered for one record, or `None` when it reads a value the record lacks or is not
/// text.
fn render_text(
    template: &Template,
    config: &Map<String, Value>,
    record: &Value,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<String> {
    let (empty, none) = (Map::new(), Value::Null);
    let context = Context {
        config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now,
    };
    let page = Page {
        response: &none,
        headers: &none,
        last_record: &none,
        record,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters: &none,
    };
    match template.record_value(&context, &page).ok()? {
        Value::String(text) => Some(text),
        _ => None,
    }
}

/// Whether `name` is `/`-separated segments of `[A-Za-z0-9._-]`, none empty, `.` or `..`, within
/// [`MAX_FILE_NAME_BYTES`] of the rendered part.
pub(crate) fn valid_object_name(name: &str) -> bool {
    // `raw/<pipeline>/_files/<stream>/` comes first; the rest is the rendered name.
    let rendered = name.splitn(5, '/').nth(4).unwrap_or_default();
    !rendered.is_empty()
        && rendered.len() <= MAX_FILE_NAME_BYTES
        && name.split('/').all(|segment| {
            !segment.is_empty()
                && segment != "."
                && segment != ".."
                && segment
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        })
}

/// Whether `segment` is one layout segment (a stream or pipeline name).
pub(crate) fn valid_layout_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && segment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// The download URL a record holds at `path`, as text. A record without one is `None`.
fn record_url(record: &Value, path: &[String]) -> Option<String> {
    let mut at = record;
    for segment in path {
        at = at.get(segment)?;
    }
    at.as_str()
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

/// The elements of the list at `path` in `record`: none when the list is missing, empty or not an
/// array.
fn list_of<'a>(record: &'a Value, path: &[String]) -> &'a [Value] {
    let mut at = record;
    for segment in path {
        match at.get(segment) {
            Some(next) => at = next,
            None => return &[],
        }
    }
    at.as_array().map_or(&[], Vec::as_slice)
}

/// `text` with `query` appended as encoded parameters. Text that is no URL is returned as it is:
/// the origin check refuses it before any call.
fn with_query(text: &str, query: &[(String, String)]) -> String {
    match url::Url::parse(text) {
        Ok(mut url) if !query.is_empty() => {
            url.query_pairs_mut().extend_pairs(
                query
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str())),
            );
            url.to_string()
        }
        _ => text.to_owned(),
    }
}

/// Each `(name, template)` rendered for `record`, or `None` when one of them does not render.
fn render_pairs(
    pairs: &[(String, Template)],
    page: &PageLanding<'_>,
    record: &Value,
) -> Option<Vec<(String, String)>> {
    pairs
        .iter()
        .map(|(name, template)| {
            render_text(template, page.config, record, page.now).map(|text| (name.clone(), text))
        })
        .collect()
}

/// What one record's request sends: its URL (`None` when the record gives none), its headers, and
/// the origin those headers and the credential may go to.
struct Asked {
    url: Option<SensitiveUrl>,
    headers: BTreeMap<String, String>,
    credential_origin: Option<String>,
}

/// The request of one record. A credential the run cannot read refuses the record. A URL or header
/// the record does not render leaves the URL absent, so an object already landed still reuses.
fn ask_of(
    page: &PageLanding<'_>,
    stream: &StreamFiles,
    record: &Value,
) -> std::result::Result<Asked, FileReason> {
    let (url, headers) = match &stream.url {
        Some(template) => {
            let url = render_text(template, page.config, record, page.now).and_then(|text| {
                let query = render_pairs(&stream.parameters, page, record)?;
                Some(with_query(&text, &query))
            });
            (url, render_pairs(&stream.headers, page, record))
        }
        None => (
            record_url(
                record,
                stream
                    .uploader
                    .download_target_path
                    .as_deref()
                    .unwrap_or_default(),
            ),
            Some(Vec::new()),
        ),
    };
    let (url, headers) = match (url, headers) {
        (Some(url), Some(headers)) => (Some(url), headers),
        _ => (None, Vec::new()),
    };
    let mut sent: BTreeMap<String, String> = headers.into_iter().collect();
    // A token credential sets its header per attempt, in `run_job`: only its origin is fixed here.
    if let Some(credential) = stream
        .credential
        .as_ref()
        .filter(|credential| !credential.is_dynamic())
    {
        let (name, value) = credential
            .header(page.config)
            .map_err(|_| FileReason::Credentials)?;
        sent.insert(name, value);
    }
    let credentialed = stream.credential.is_some();
    let credential_origin = match &url {
        Some(url) if credentialed || !sent.is_empty() => safe_url(url)
            .ok()
            .map(|target| target.origin().ascii_serialization()),
        _ => None,
    };
    Ok(Asked {
        url: url.map(SensitiveUrl::new),
        headers: sent,
        credential_origin,
    })
}

#[derive(Default)]
struct RunCounters {
    /// Files that started a download (or will), across every stream.
    started: u64,
    /// Bytes `stored` files wrote, across every stream.
    stored_bytes: u64,
    /// Files admitted and not yet settled: each may still store up to `max_file_bytes`.
    in_flight: u64,
    auth_streak: BTreeMap<usize, u32>,
    reservation: Option<MemoryPermit>,
}

/// A worker's sink, kept between pages.
type PooledSink = Box<dyn FileSink + Send>;

/// What the run has landed so far. One per run, shared by every worker.
#[derive(Default)]
pub(super) struct FileRunState {
    counters: Mutex<RunCounters>,
    /// The sinks of earlier pages, by stream, kept to the end of the run. Opening a sink can build
    /// a storage client with its own token and pipelines, and a child stream's page often holds
    /// the one file of one parent record, so each worker's sink is opened once per run, never once
    /// per page. A sink whose page failed is dropped, never reused.
    sinks: Mutex<BTreeMap<usize, Vec<PooledSink>>>,
}

impl FileRunState {
    fn pool(&self) -> std::sync::MutexGuard<'_, BTreeMap<usize, Vec<PooledSink>>> {
        self.sinks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// `count` sinks for a page of `stream_index`: the ones the run holds first, then new ones.
    fn take_sinks(
        &self,
        provider: &dyn FileSinkProvider,
        (stream_index, chunk_bytes): (usize, usize),
        count: usize,
    ) -> Result<Vec<PooledSink>> {
        let mut sinks = self
            .pool()
            .get_mut(&stream_index)
            .map_or_else(Vec::new, |held| {
                held.split_off(held.len().saturating_sub(count))
            });
        while sinks.len() < count {
            sinks.push(provider.open(chunk_bytes).map_err(sink_failure)?);
        }
        Ok(sinks)
    }

    /// Keep the sinks of a page that ended well for the next page of the stream.
    fn keep_sinks(&self, stream_index: usize, sinks: impl IntoIterator<Item = PooledSink>) {
        self.pool().entry(stream_index).or_default().extend(sinks);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RunCounters> {
        self.counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Hold `bytes` of the run budget for the files of this run, once.
    fn reserve(&self, memory: &std::sync::Arc<MemoryBudget>, bytes: usize) -> Result<()> {
        let mut counters = self.lock();
        if counters.reservation.is_none() && bytes > 0 {
            counters.reservation = Some(memory.reserve_or_fail(bytes)?);
        }
        Ok(())
    }

    /// Whether a file of `stream` may start now. `Some(reason)` defers it; `None` admits it and
    /// counts it against `max_files_per_run`.
    fn admit(&self, stream_index: usize, stream: &StreamFiles) -> Option<FileReason> {
        let mut counters = self.lock();
        if counters
            .auth_streak
            .get(&stream_index)
            .is_some_and(|streak| *streak >= AUTH_FAILURE_CIRCUIT_LIMIT)
        {
            return Some(FileReason::CircuitOpen);
        }
        if counters.started >= stream.config.max_files_per_run {
            return Some(FileReason::FileCount);
        }
        // Every file in flight may still store `max_file_bytes`, so a file starts only when the
        // run could hold it on top of what is stored and what is in flight: the run never
        // stores more than `max_run_bytes`, whatever the concurrency.
        let reserved = counters
            .in_flight
            .saturating_add(1)
            .saturating_mul(stream.config.max_file_bytes);
        if counters.stored_bytes.saturating_add(reserved) > stream.config.max_run_bytes {
            return Some(FileReason::RunBytes);
        }
        counters.started += 1;
        counters.in_flight += 1;
        None
    }

    /// Settle an admitted file: refund the count when it made no source call, add the stored
    /// bytes, and move the stream's `auth_failed` streak.
    fn settle(&self, stream_index: usize, outcome: &FileOutcome) {
        let mut counters = self.lock();
        counters.in_flight = counters.in_flight.saturating_sub(1);
        let no_source_call = outcome.status == FileStatus::Reused
            || (outcome.status == FileStatus::Skipped
                && outcome.http_status.is_none()
                && matches!(
                    outcome.reason,
                    Some(FileReason::NoUrl | FileReason::OriginRefused | FileReason::BadName)
                ));
        if no_source_call {
            counters.started = counters.started.saturating_sub(1);
        }
        if outcome.status == FileStatus::Stored {
            counters.stored_bytes = counters
                .stored_bytes
                .saturating_add(outcome.object.as_ref().map_or(0, |object| object.bytes));
        }
        if outcome.status == FileStatus::AuthFailed {
            *counters.auth_streak.entry(stream_index).or_default() += 1;
        } else if !no_source_call {
            counters.auth_streak.insert(stream_index, 0);
        }
    }

    /// Give back an admitted file that is about to be retried with a fresh token: it neither stores
    /// nor counts as an `auth_failed` yet, and the retry admits it again.
    fn release(&self) {
        let mut counters = self.lock();
        counters.in_flight = counters.in_flight.saturating_sub(1);
        counters.started = counters.started.saturating_sub(1);
    }
}

/// What a page needs besides its records.
pub(super) struct PageLanding<'a> {
    pub(super) landing: &'a FileLanding,
    pub(super) state: &'a FileRunState,
    pub(super) provider: &'a dyn FileSinkProvider,
    pub(super) memory: &'a std::sync::Arc<MemoryBudget>,
    pub(super) config: &'a Map<String, Value>,
    pub(super) now: chrono::DateTime<chrono::Utc>,
    /// The run's deadline, when it has one: no download starts with less than `file_seconds` left.
    pub(super) deadline: Option<Instant>,
}

struct Job {
    request: Option<FileRequest>,
    /// Set when the record never reaches the engine (bad name).
    refused: Option<FileOutcome>,
}

/// What one attempt at a job produced. `Unauthorized` is a 401 on a token the run may refresh: the
/// job's counters stay released until its retry, and the retry is its last attempt.
enum Attempt {
    Done(FileOutcome),
    Unauthorized,
}

type Slot = Mutex<Option<Result<Attempt>>>;

/// A worker's sink that could not be opened. No key: the destination refused the run's sink.
fn sink_failure(error: FileSinkError) -> ExecutionError {
    ExecutionError::FileLanding(FileLandingFault {
        code: CODE_SINK_UNAVAILABLE,
        key: None,
        reason: sink_reason(error),
    })
}

/// What landing a page produced: for each record, in order, the `_runnel_file_*` columns of its
/// row, and the page's counts. The columns are the caller's to add to the mapped row: the record
/// itself, and so the raw payload the row keeps, stays as the source sent it.
#[derive(Default)]
pub(super) struct PageLanded {
    pub(super) columns: Vec<Map<String, Value>>,
    pub(super) report: FileStreamReport,
    /// What the page's jobs and columns are charged to the run's memory budget. The caller keeps
    /// it until the columns are mapped into rows.
    pub(super) held: Option<MemoryPermit>,
}

/// Land the files of `records`, a page of stream `stream_index`.
///
/// # Errors
/// [`ExecutionError::Budget`] when the run budget cannot hold the reservation,
/// [`ExecutionError::FileLanding`] when the destination refuses an object, with its code,
/// [`ExecutionError::Cancelled`] on cancellation. A failed file is never an error: it is a status in
/// its row.
/// The token a pass sends with its downloads, and whether a 401 on it earns a retry.
#[derive(Clone, Copy)]
struct Pass<'a> {
    /// The jobs to run, in order: all of the page, or the ones a retry asks for.
    order: &'a [usize],
    /// The run's token for the credential the stream inherits, when it has one.
    token: Option<&'a str>,
    /// Whether this pass is the first one, so a 401 on `token` is refreshed rather than final.
    may_refresh: bool,
}

/// A page's files between its passes. The first pass runs every job; a second runs only the jobs a
/// 401 on a refreshable token left unanswered, with a fresh token. Then [`Self::finish`] turns the
/// outcomes into the page's columns.
pub(super) struct PageRun {
    stream_index: usize,
    listed: bool,
    /// For each record, the range of its files in `jobs`, in list order.
    spans: Vec<Range<usize>>,
    jobs: Vec<Job>,
    slots: Vec<Slot>,
    /// The jobs, their slots and the columns they will become, charged to the run's budget.
    held: MemoryPermit,
}

/// What an outcome costs from its job's slot until its row is mapped: the outcome itself, its
/// columns, and its element of a record's list column. An estimate above what a stored file
/// takes, so a page that fits the budget here fits it when finished.
const OUTCOME_BYTES: usize = 1024;

/// What a job holds in memory until its page is mapped.
fn job_bytes(job: &Job) -> usize {
    let request = job.request.as_ref().map_or(0, |request| {
        // The name is held twice: in the request, and in the outcome's object.
        request.name.len() * 2
            + request.url.as_ref().map_or(0, |url| url.expose().len())
            + request
                .headers
                .iter()
                .map(|(name, value)| name.len() + value.len())
                .sum::<usize>()
            + request.credential_origin.as_ref().map_or(0, String::len)
    });
    std::mem::size_of::<Job>() + std::mem::size_of::<Slot>() + OUTCOME_BYTES + request
}

impl PageRun {
    /// Reserve the run's memory and build each record's files. `None` when the stream lands none.
    ///
    /// # Errors
    /// [`ExecutionError::Budget`] when the run budget cannot hold the reservation, and
    /// [`ExecutionError::FileLanding`] with [`CODE_LIST_LIMIT`] when a record lists more files than
    /// `max_files_per_run` allows. The page is refused whole: no file of it is downloaded.
    pub(super) fn start(
        page: &PageLanding<'_>,
        stream_index: usize,
        records: &[Value],
    ) -> Result<Option<Self>> {
        let Some(stream) = page.landing.of(stream_index) else {
            return Ok(None);
        };
        page.state
            .reserve(page.memory, page.landing.reserve_bytes())?;
        let mut jobs = Vec::new();
        let mut spans = Vec::with_capacity(records.len());
        let mut held = page.memory.empty_permit();
        // Each job is charged as it is built, so a page of long lists is refused by the budget
        // before it is held, not after.
        let mut push = |jobs: &mut Vec<Job>, job: Job| -> Result<()> {
            held.try_grow(job_bytes(&job))?;
            jobs.push(job);
            Ok(())
        };
        for record in records {
            let first = jobs.len();
            match &stream.list {
                None => push(&mut jobs, job_of(page, stream, record))?,
                Some(path) => {
                    let items = list_of(record, path);
                    let over = u64::try_from(items.len())
                        .map_or(true, |count| count > stream.config.max_files_per_run);
                    if over {
                        return Err(ExecutionError::FileLanding(FileLandingFault {
                            code: CODE_LIST_LIMIT,
                            key: None,
                            reason: "list_over_max_files_per_run",
                        }));
                    }
                    for item in items {
                        push(&mut jobs, job_of(page, stream, item))?;
                    }
                }
            }
            spans.push(first..jobs.len());
        }
        let slots = (0..jobs.len()).map(|_| Mutex::new(None)).collect();
        Ok(Some(Self {
            stream_index,
            listed: stream.list.is_some(),
            spans,
            jobs,
            slots,
            held,
        }))
    }

    /// Whether the page holds no file at all, so it needs no token.
    pub(super) fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }

    /// Run the jobs `only` names, or every job. `token` is the run's token for an inherited
    /// credential; a 401 on it is refreshed once when `only` is `None`, the first pass.
    ///
    /// # Errors
    /// The errors of [`run_jobs`]: a destination refusal, a cancellation, a failed heartbeat.
    pub(super) fn run(
        &mut self,
        page: &PageLanding<'_>,
        http: &mut dyn HttpPort,
        control: Control<'_>,
        token: Option<&str>,
        only: Option<&[usize]>,
    ) -> Result<()> {
        let Some(stream) = page.landing.of(self.stream_index) else {
            return Ok(());
        };
        let all = (0..self.jobs.len()).collect::<Vec<_>>();
        let pass = Pass {
            order: only.unwrap_or(&all),
            token,
            may_refresh: only.is_none() && token.is_some(),
        };
        run_jobs(
            page,
            self.stream_index,
            stream,
            (&self.jobs, &self.slots),
            http,
            control,
            pass,
        )
    }

    /// The jobs a 401 left for a retry with a fresh token, in order.
    pub(super) fn unauthorized(&self) -> Vec<usize> {
        self.slots
            .iter()
            .enumerate()
            .filter(|(_, slot)| {
                matches!(
                    slot.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .as_ref(),
                    Some(Ok(Attempt::Unauthorized))
                )
            })
            .map(|(index, _)| index)
            .collect()
    }

    /// The page's columns, one map per record in order, and its counts.
    ///
    /// # Errors
    /// [`ExecutionError::Concurrency`] when a job has no settled outcome.
    pub(super) fn finish(self) -> Result<PageLanded> {
        let mut outcomes = Vec::with_capacity(self.jobs.len());
        for slot in self.slots {
            let attempt = slot
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .ok_or(ExecutionError::Concurrency)??;
            match attempt {
                Attempt::Done(outcome) => outcomes.push(outcome),
                Attempt::Unauthorized => return Err(ExecutionError::Concurrency),
            }
        }
        let mut landed = PageLanded::default();
        let mut outcomes = outcomes.into_iter();
        for span in &self.spans {
            let own = outcomes.by_ref().take(span.len()).collect::<Vec<_>>();
            for outcome in &own {
                landed.report.record(outcome);
            }
            if self.listed {
                landed.columns.push(Map::from_iter([(
                    FILE_LIST_COLUMN.to_owned(),
                    list_value(&own),
                )]));
            } else {
                let outcome = own.first().ok_or(ExecutionError::Concurrency)?;
                landed.columns.push(columns_of(outcome));
            }
        }
        landed.held = Some(self.held);
        Ok(landed)
    }
}

fn job_of(page: &PageLanding<'_>, stream: &StreamFiles, record: &Value) -> Job {
    let Some(name) = page
        .landing
        .object_name(stream, page.config, record, page.now)
    else {
        return Job {
            request: None,
            refused: Some(FileOutcome::skipped(FileReason::BadName)),
        };
    };
    match ask_of(page, stream, record) {
        Ok(asked) => Job {
            request: Some(FileRequest {
                name,
                url: asked.url,
                headers: asked.headers,
                credential_origin: asked.credential_origin,
            }),
            refused: None,
        },
        Err(reason) => Job {
            request: None,
            refused: Some(FileOutcome::skipped(reason)),
        },
    }
}

fn cancelled(cancellation: Option<&dyn super::CancellationPort>) -> bool {
    cancellation.is_some_and(super::CancellationPort::is_cancelled)
}

/// Run one job: admit it under the run's caps, fetch it with the pass's token, settle the counters.
/// A 401 on a token the pass may refresh is released for its retry instead of settled.
fn run_job(
    page: &PageLanding<'_>,
    stream_index: usize,
    stream: &StreamFiles,
    job: &Job,
    http: &mut dyn HttpPort,
    sink: &mut dyn FileSink,
    pass: Pass<'_>,
) -> Result<Attempt> {
    if let Some(outcome) = &job.refused {
        return Ok(Attempt::Done(outcome.clone()));
    }
    let request = job.request.as_ref().ok_or(ExecutionError::Configuration)?;
    // A file the origin policy refuses reserves nothing: it is skipped before it is admitted.
    if origin_refused(&stream.policy, request) {
        return Ok(Attempt::Done(FileOutcome::skipped(
            FileReason::OriginRefused,
        )));
    }
    if let Some(reason) = page.state.admit(stream_index, stream) {
        return Ok(Attempt::Done(FileOutcome::deferred(reason)));
    }
    let with_token;
    let request = match (pass.token, stream.credential.as_ref()) {
        (Some(token), Some(credential)) => {
            let (name, value) = credential.token_header(token)?;
            with_token = request.with_header(name, value);
            &with_token
        }
        _ => request,
    };
    let land = FileSpan::start("runnel.file.land");
    let fetched = fetch_file(http, sink, &stream.policy, request, page.deadline);
    match &fetched {
        Ok(done) if done.status != FileStatus::Failed => land.end(),
        Ok(done) => land.fail(done.reason.map_or("failed", FileReason::as_str)),
        Err(ExecutionError::FileLanding(fault)) => land.fail(fault.reason),
        Err(_) => land.fail("error"),
    }
    let outcome = fetched?;
    if pass.may_refresh && outcome.credential_rejected {
        page.state.release();
        return Ok(Attempt::Unauthorized);
    }
    page.state.settle(stream_index, &outcome);
    Ok(Attempt::Done(outcome))
}

/// One record's outcomes as the value of its [`FILE_LIST_COLUMN`]: a JSON array of one element per
/// file, each holding the single-file columns without their prefix. No file is null, not `[]`.
fn list_value(outcomes: &[FileOutcome]) -> Value {
    if outcomes.is_empty() {
        return Value::Null;
    }
    let elements = outcomes
        .iter()
        .map(|outcome| {
            Value::Object(
                columns_of(outcome)
                    .into_iter()
                    .map(|(key, value)| {
                        let name = key
                            .strip_prefix(FILE_COLUMN_PREFIX)
                            .unwrap_or(&key)
                            .to_owned();
                        (name, value)
                    })
                    .collect(),
            )
        })
        .collect();
    Value::String(Value::Array(elements).to_string())
}

/// How often the calling thread looks at the lease while downloads run.
const HEARTBEAT_TICK: Duration = Duration::from_millis(50);

/// What the caller keeps for itself while the stage runs.
pub(super) struct Control<'a> {
    pub(super) cancellation: Option<&'a dyn super::CancellationPort>,
    /// Called by the calling thread about every [`HEARTBEAT_TICK`] while downloads run on the
    /// workers, so a run lease outlives a file that takes longer than a third of it. Without
    /// forked transports the files run on the calling thread and it is called between files. An
    /// error ends the page and is its result.
    pub(super) heartbeat: &'a mut dyn FnMut() -> Result<()>,
}

fn run_jobs(
    page: &PageLanding<'_>,
    stream_index: usize,
    stream: &StreamFiles,
    (jobs, slots): (&[Job], &[Slot]),
    http: &mut dyn HttpPort,
    control: Control<'_>,
    pass: Pass<'_>,
) -> Result<()> {
    let workers = usize::try_from(stream.config.concurrency)
        .unwrap_or(1)
        .min(pass.order.len())
        .max(1);
    let forks = (0..workers)
        .map(|_| http.fork_for_worker())
        .collect::<Option<Vec<_>>>();
    let cancels = (0..workers)
        .map(|_| match control.cancellation {
            None => Some(None),
            Some(port) => port.fork_for_worker().map(Some),
        })
        .collect::<Option<Vec<_>>>();
    let next = AtomicUsize::new(0);
    let failed = std::sync::atomic::AtomicBool::new(false);
    let Control {
        cancellation,
        heartbeat,
    } = control;
    let sink_of = (stream_index, stream.chunk_bytes());
    let (Some(forks), Some(cancels)) = (forks, cancels) else {
        let mut sink = page
            .state
            .take_sinks(page.provider, sink_of, 1)?
            .pop()
            .ok_or(ExecutionError::Concurrency)?;
        let result = worker_loop(
            page,
            (stream_index, stream),
            (jobs, slots),
            (http, sink.as_mut(), cancellation),
            (&next, &failed, pass),
            heartbeat,
        );
        if result.is_ok() {
            page.state.keep_sinks(stream_index, [sink]);
        } else if let Err(error) = &result {
            note_worker_errors([(error, sink.storage_class())]);
        }
        return result;
    };
    let sinks = page.state.take_sinks(page.provider, sink_of, workers)?;
    // The workers run in the caller's trace context, so the spans of their files join the run's.
    let context = TraceContext::current();
    std::thread::scope(|scope| {
        let (next, failed) = (&next, &failed);
        let handles = forks
            .into_iter()
            .zip(sinks)
            .zip(cancels)
            .map(|((mut worker_http, mut sink), cancel)| {
                let context = context.clone();
                scope.spawn(move || {
                    let _attached = context.attach();
                    let result = worker_loop(
                        page,
                        (stream_index, stream),
                        (jobs, slots),
                        (
                            worker_http.as_mut(),
                            sink.as_mut(),
                            cancel
                                .as_deref()
                                .map(|port| port as &dyn super::CancellationPort),
                        ),
                        (next, failed, pass),
                        &mut || Ok(()),
                    );
                    (result, sink)
                })
            })
            .collect::<Vec<_>>();
        // The calling thread keeps the lease alive until every worker is done.
        let mut outcome = Ok(());
        while !handles
            .iter()
            .all(std::thread::ScopedJoinHandle::is_finished)
        {
            if outcome.is_ok()
                && let Err(error) = heartbeat()
            {
                failed.store(true, Ordering::Release);
                outcome = Err(error);
            }
            std::thread::sleep(HEARTBEAT_TICK);
        }
        let mut kept = Vec::with_capacity(workers);
        let mut errors = Vec::new();
        for handle in handles {
            let (joined, sink) = handle.join().map_err(|_| ExecutionError::Concurrency)?;
            match &joined {
                Ok(()) => kept.push(sink),
                Err(error) => errors.push((error.clone(), sink.storage_class())),
            }
            outcome = outcome.and(joined);
        }
        note_worker_errors(errors.iter().map(|(error, class)| (error, *class)));
        if outcome.is_ok() {
            page.state.keep_sinks(stream_index, kept);
        }
        outcome
    })
}

/// Keep what the workers that failed said, for the note of the refusal that stops the run: the
/// class of the first one's answer, when its error is a landing refusal, and how many failed.
fn note_worker_errors<'a>(
    failed: impl IntoIterator<Item = (&'a ExecutionError, Option<StorageClass>)>,
) {
    let mut failed = failed.into_iter().peekable();
    let class = failed.peek().and_then(|(error, class)| {
        matches!(error.primary_error(), ExecutionError::FileLanding(_))
            .then(|| class.map(StorageClass::as_str))
            .flatten()
    });
    let count = u32::try_from(failed.count()).unwrap_or(u32::MAX);
    if count > 0 {
        crate::sources::failure::note_landing_workers(class, count);
    }
}

/// Take the pass's jobs in order until none is left, a worker failed, or the run was cancelled.
/// `between` runs before each job.
fn worker_loop(
    page: &PageLanding<'_>,
    (stream_index, stream): (usize, &StreamFiles),
    (jobs, slots): (&[Job], &[Slot]),
    (http, sink, cancellation): (
        &mut dyn HttpPort,
        &mut dyn FileSink,
        Option<&dyn super::CancellationPort>,
    ),
    (next, failed, pass): (&AtomicUsize, &std::sync::atomic::AtomicBool, Pass<'_>),
    between: &mut dyn FnMut() -> Result<()>,
) -> Result<()> {
    loop {
        if failed.load(Ordering::Acquire) {
            return Ok(());
        }
        let position = next.fetch_add(1, Ordering::AcqRel);
        let Some(&index) = pass.order.get(position) else {
            return Ok(());
        };
        let Some(job) = jobs.get(index) else {
            return Ok(());
        };
        let checked = if cancelled(cancellation) {
            Err(ExecutionError::Cancelled)
        } else {
            between()
        };
        let result = match checked {
            Ok(()) => run_job(page, stream_index, stream, job, http, sink, pass),
            Err(error) => Err(error),
        };
        let error = result.as_ref().err().cloned();
        *slots[index]
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(result);
        if let Some(error) = error {
            failed.store(true, Ordering::Release);
            return Err(error);
        }
    }
}

/// One file's outcome as the `_runnel_file_*` columns of its row. A column with no value is null.
/// The download URL is never in them.
fn columns_of(outcome: &FileOutcome) -> Map<String, Value> {
    let object = outcome.object.as_ref();
    let nullable = |value: Option<Value>| value.unwrap_or(Value::Null);
    Map::from_iter([
        (
            FILE_PATH_COLUMN.to_owned(),
            nullable(object.map(|o| Value::from(o.path.clone()))),
        ),
        (
            FILE_GENERATION_COLUMN.to_owned(),
            nullable(object.and_then(|o| o.generation).map(Value::from)),
        ),
        (
            FILE_BYTES_COLUMN.to_owned(),
            nullable(object.map(|o| Value::from(o.bytes))),
        ),
        (
            FILE_SHA256_COLUMN.to_owned(),
            nullable(object.map(|o| Value::from(o.sha256.clone()))),
        ),
        (
            FILE_CONTENT_TYPE_COLUMN.to_owned(),
            nullable(outcome.content_type.clone().map(Value::from)),
        ),
        (
            FILE_STATUS_COLUMN.to_owned(),
            Value::from(outcome.status.as_str()),
        ),
        (
            FILE_REASON_COLUMN.to_owned(),
            nullable(outcome.reason.map(|reason| Value::from(reason.as_str()))),
        ),
        (
            FILE_HTTP_STATUS_COLUMN.to_owned(),
            nullable(outcome.http_status.map(Value::from)),
        ),
    ])
}

/// Add each record's file columns to its row. `rows` and `columns` have the same length, or
/// `columns` is empty (the stream lands no files).
pub(super) fn attach_columns(rows: &mut [Value], columns: Vec<Map<String, Value>>) {
    for (row, columns) in rows.iter_mut().zip(columns) {
        if let Some(row) = row.as_object_mut() {
            row.extend(columns);
        }
    }
}

/// The `(status, reason)` of each file a row's columns name: one for a single-file row, one per
/// element of a listed row's [`FILE_LIST_COLUMN`]. A row that names no file (a null list) has none.
pub(crate) fn file_states(columns: &Map<String, Value>) -> Vec<(String, Option<String>)> {
    if let Some(list) = columns.get(FILE_LIST_COLUMN) {
        let elements = list
            .as_str()
            .and_then(|text| serde_json::from_str::<Value>(text).ok());
        return elements
            .as_ref()
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|element| {
                let status = element.get("status")?.as_str()?.to_owned();
                let reason = element
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                Some((status, reason))
            })
            .collect();
    }
    let status = columns.get(FILE_STATUS_COLUMN).and_then(Value::as_str);
    let reason = columns.get(FILE_REASON_COLUMN).and_then(Value::as_str);
    status
        .map(|status| (status.to_owned(), reason.map(str::to_owned)))
        .into_iter()
        .collect()
}

/// The output-schema properties the file columns add, every one nullable: the eight single-file
/// columns, or the one list column of a stream that lists its files.
pub(crate) fn column_properties(listed: bool) -> Vec<(&'static str, Value)> {
    let nullable = |kind: &str| serde_json::json!({"type": [kind, "null"]});
    if listed {
        return vec![(FILE_LIST_COLUMN, nullable("string"))];
    }
    vec![
        (FILE_PATH_COLUMN, nullable("string")),
        (FILE_GENERATION_COLUMN, nullable("integer")),
        (FILE_BYTES_COLUMN, nullable("integer")),
        (FILE_SHA256_COLUMN, nullable("string")),
        (FILE_CONTENT_TYPE_COLUMN, nullable("string")),
        (FILE_STATUS_COLUMN, nullable("string")),
        (FILE_REASON_COLUMN, nullable("string")),
        (FILE_HTTP_STATUS_COLUMN, nullable("integer")),
    ]
}

#[cfg(test)]
#[path = "../../tests/unit/execution/file_stage/tests.rs"]
mod tests;
