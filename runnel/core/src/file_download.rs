//! Raw-file landing: the download engine and the sink port. [`crate::files`] reads the
//! configuration; this module fetches one file and streams it into a [`FileSink`].
//!
//! * No spool file. The HTTP body is read in bounded steps by the sink, through a reader that
//!   hashes (SHA-256), counts and bounds the bytes in flight.
//! * Header checks run before a byte reaches the sink: the content type against the allow-list,
//!   `Content-Length` against the size cap. The cap is enforced again while streaming.
//! * Redirects are followed by hand, at most [`FileFetchPolicy::max_redirects`] hops. Every hop is
//!   checked against the allowed origins again. Plain `http` reaches a loopback host, or a host the
//!   pipeline's `insecure_http_hosts` lists when no credential goes there; a redirect from `https`
//!   to `http` is refused. A credential is dropped once the origin changes.
//! * The result is one of the eight [`FileStatus`] values with a [`FileReason`]. A single file
//!   never fails the run: only a sink failure or a cancellation is an `Err`.
//! * The download URL is a [`SensitiveUrl`]. No URL, header or provider body reaches an error,
//!   a `Debug` output or a log.
use crate::attachments::SensitiveUrl;
use crate::digest::BodyDigest;
use crate::execution::{
    ExecutionError, FileLandingFault, HttpMethod, HttpPort, HttpRequest, HttpTransportOptions,
    safe_url,
};
use crate::insecure_http::InsecureHttpHosts;
use crate::mapping::file_columns::FileStatus;
use std::collections::BTreeMap;
use std::io::{ErrorKind, Read};
use std::time::{Duration, Instant};

mod origin;
use origin::forbidden_header;
pub use origin::{OriginPolicy, check_download_request};

/// Why a file has the status it has, as the `_runnel_file_reason` column spells it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FileReason {
    NotFound,
    Signature,
    Credentials,
    TooLarge,
    ContentType,
    NoUrl,
    OriginRefused,
    RateLimited,
    Http5xx,
    Timeout,
    Truncated,
    /// A 4xx other than the ones above.
    Http4xx,
    /// A status, header or redirect the engine cannot use.
    BadResponse,
    /// The server's certificate was refused.
    Certificate,
    /// The sink found the bytes were not stored as sent.
    Integrity,
    /// A run-level reason: no new download starts past the run's deadline.
    Deadline,
    /// A run-level reason: the run already landed `max_run_bytes`.
    RunBytes,
    /// A run-level reason: the run already started `max_files_per_run` downloads.
    FileCount,
    /// A stream-level reason: five `auth_failed` in a row opened the stream's circuit.
    CircuitOpen,
    /// The rendered object name is empty, too long, or has a segment outside `[A-Za-z0-9._-]`.
    BadName,
    /// The host answered 202: the file is still being prepared, and may be for good. The next run
    /// that sees the record again asks again.
    NotReady,
    /// A successful media response contained no bytes.
    EmptyMedia,
    /// An empty existing object cannot be replaced safely by this sink.
    EmptyObject,
}

impl FileReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::Signature => "signature",
            Self::Credentials => "credentials",
            Self::TooLarge => "too_large",
            Self::ContentType => "content_type",
            Self::NoUrl => "no_url",
            Self::OriginRefused => "origin_refused",
            Self::RateLimited => "rate_limited",
            Self::Http5xx => "http_5xx",
            Self::Timeout => "timeout",
            Self::Truncated => "truncated",
            Self::Http4xx => "http_4xx",
            Self::BadResponse => "bad_response",
            Self::Certificate => "certificate",
            Self::Integrity => "integrity",
            Self::Deadline => "deadline",
            Self::RunBytes => "run_bytes",
            Self::FileCount => "file_count",
            Self::CircuitOpen => "circuit_open",
            Self::BadName => "bad_name",
            Self::NotReady => "not_ready",
            Self::EmptyMedia => "empty_media",
            Self::EmptyObject => "empty_object",
        }
    }
}

/// The three timeouts of one download. The port gets the connect and idle values as transport
/// options; the whole file is bounded here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileFetchTimeouts {
    pub first_byte: Duration,
    pub idle: Duration,
    pub file: Duration,
}

/// The largest object a schema may declare (16 GiB). `reuse_existing: any` reads an adopted object up
/// to this bound, not to the stream's `max_file_bytes`.
pub const MAX_FILE_BYTES_LIMIT: u64 = 17_179_869_184;

/// The registered code of an object at a record's key whose stored size is over `max_file_bytes`
/// while `reuse_existing` is `size_match`.
pub const CODE_EXISTING_SIZE_MISMATCH: &str = "RNL-FILES-EXISTING-SIZE-MISMATCH";
/// The registered code of an existing object the destination could not report, read, touch or record.
pub const CODE_EXISTING_UNREADABLE: &str = "RNL-FILES-EXISTING-UNREADABLE";
/// The registered code of a new object the destination could not write, or did not finish writing.
pub const CODE_WRITE_FAILED: &str = "RNL-FILES-WRITE-FAILED";
/// The registered code of a destination that could not open a sink for a worker.
pub const CODE_SINK_UNAVAILABLE: &str = "RNL-FILES-SINK-UNAVAILABLE";

/// What a record's file does when an object already exists at its key.
///
/// * `size_match` (the default, and the behaviour of earlier releases). An object that has a recorded
///   digest is reused as it is. An object with no digest is read once to record one, and that read is
///   bounded by the stream's `max_file_bytes`: a larger object stops the run with
///   `RNL-FILES-EXISTING-SIZE-MISMATCH`.
/// * `any`. Every existing object is adopted as stored, whatever its size. An object with no digest is
///   read once, bounded by [`MAX_FILE_BYTES_LIMIT`], and its `bytes` column is the stored size.
///
/// Neither value sends a request to the media link of an object that exists: the record's link is
/// never fetched, and nothing is compared with it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReuseExisting {
    #[default]
    SizeMatch,
    Any,
}

impl ReuseExisting {
    /// The value the pipeline's `files.reuse_existing` names, or `None` for any other text.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "size_match" => Some(Self::SizeMatch),
            "any" => Some(Self::Any),
            _ => None,
        }
    }

    /// The pipeline's spelling of this value.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SizeMatch => "size_match",
            Self::Any => "any",
        }
    }
}

/// What the operator reviewed for one stream, in the shape the engine needs.
#[derive(Clone, Debug)]
pub struct FileFetchPolicy {
    pub origins: OriginPolicy,
    /// Lowercase `type/subtype` values.
    pub content_types: Vec<String>,
    pub max_file_bytes: u64,
    pub timeouts: FileFetchTimeouts,
    /// What an object that already exists at a key does. See [`ReuseExisting`].
    pub reuse_existing: ReuseExisting,
    /// Hosts that may be reached over plain `http`. Empty means `https` only.
    pub insecure_http: InsecureHttpHosts,
    /// At most three hops by design.
    pub max_redirects: usize,
    /// Retries after the first attempt, all inside the file timeout. Two by design.
    pub retries: u32,
    /// The wait before a retry when the server sent no `Retry-After`.
    pub retry_delay: Duration,
    /// The longest `Retry-After` honoured. Thirty seconds by design.
    pub max_retry_after: Duration,
}

impl FileFetchPolicy {
    /// A policy with the design's redirect, retry and wait limits.
    #[must_use]
    pub fn new(
        origins: OriginPolicy,
        content_types: Vec<String>,
        max_file_bytes: u64,
        timeouts: FileFetchTimeouts,
    ) -> Self {
        Self {
            origins,
            content_types,
            max_file_bytes,
            timeouts,
            reuse_existing: ReuseExisting::SizeMatch,
            insecure_http: InsecureHttpHosts::none(),
            max_redirects: 3,
            retries: 2,
            retry_delay: Duration::from_secs(1),
            max_retry_after: Duration::from_secs(30),
        }
    }
}

/// One file to fetch. Neither the URL nor the headers are printable.
pub struct FileRequest {
    /// The object name below the stream's layout, rendered from the record.
    pub name: String,
    /// `None` when the record has no URL.
    pub url: Option<SensitiveUrl>,
    /// Sent only to `credential_origin`, and dropped once a redirect leaves that origin.
    pub headers: BTreeMap<String, String>,
    /// The origin of the manifest's `url_base`: where `headers` may go.
    pub credential_origin: Option<String>,
}

impl FileRequest {
    /// This request with one more header, for one attempt: a token the run sets per attempt is
    /// never kept in the request the caller holds.
    #[must_use]
    pub(crate) fn with_header(&self, name: String, value: String) -> Self {
        let mut headers = self.headers.clone();
        headers.insert(name, value);
        Self {
            name: self.name.clone(),
            url: self
                .url
                .as_ref()
                .map(|url| SensitiveUrl::new(url.expose().to_owned())),
            headers,
            credential_origin: self.credential_origin.clone(),
        }
    }
}

impl std::fmt::Debug for FileRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileRequest")
            .field("name", &self.name)
            .field("url", &"[REDACTED]")
            .field(
                "headers",
                &format_args!("[{} redacted]", self.headers.len()),
            )
            .finish_non_exhaustive()
    }
}

/// An object the sink already holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExistingFile {
    pub path: String,
    /// `None` for a sink that has no generations.
    pub generation: Option<u64>,
    pub bytes: u64,
    /// `None` when an earlier run stopped before it recorded the digest.
    pub sha256: Option<String>,
    pub content_type: Option<String>,
}

/// An object whose upload completed and whose digest is not recorded yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedFile {
    pub path: String,
    pub generation: Option<u64>,
}

/// A landed object with its digest recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileObject {
    pub path: String,
    pub generation: Option<u64>,
    pub bytes: u64,
    pub sha256: String,
    pub content_type: Option<String>,
}

/// What a sink reports. No variant carries text, so no URL can travel in one. Each has a closed
/// label (`sink_deadline`, ...) that a failed run reports as its `reason`; a sink names the most
/// exact variant it can, and `Unavailable` is for one that cannot say more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileSinkError {
    /// Create-only write refused: an object exists at the name (another writer won).
    Exists,
    /// The source reader returned an error, so the sink stored nothing.
    Source,
    /// The stored object does not match the bytes sent.
    Integrity,
    /// The sink could not be reached or refused the write, and cannot say more.
    Unavailable,
    /// A call to the store ran out of its time; it may have taken effect (`sink_deadline`).
    Deadline,
    /// The store answered a call with an error (`sink_storage`).
    Storage,
    /// No client to talk to the store could be built (`sink_client`).
    Client,
    /// The object, or a directory of its path, is gone (`sink_not_found`).
    NotFound,
    /// The request was refused as input: a name or path, a size over the bound (`sink_invalid`).
    InvalidInput,
}

/// What a create-only write needs to know before it reads the first byte.
#[derive(Clone, Copy, Debug)]
pub struct FileCreate<'a> {
    pub name: &'a str,
    pub content_type: &'a str,
    /// The `Content-Length` the source sent, when it sent one.
    pub expected_bytes: Option<u64>,
    pub max_bytes: u64,
    /// The time left for the whole file (the file timeout less what its earlier attempts used).
    pub timeout: Duration,
}

/// Where downloaded files land. An implementation never spools the body to disk or memory
/// beyond its own bounded upload buffer, and never puts a request URL in an error.
pub trait FileSink {
    /// The object at `name`, if one exists.
    ///
    /// # Errors
    /// [`FileSinkError::Unavailable`] when the sink cannot say.
    fn existing(&mut self, name: &str) -> Result<Option<ExistingFile>, FileSinkError>;

    /// Mark a reused object as young again, so garbage collection keeps it.
    ///
    /// # Errors
    /// [`FileSinkError::Unavailable`] when the mark cannot be written.
    fn touch(&mut self, _file: &ExistingFile) -> Result<(), FileSinkError> {
        Ok(())
    }

    /// Hash an object that has no recorded digest by a bounded read (at most `max_bytes`) and
    /// record the digest. Makes no source call.
    ///
    /// # Errors
    /// [`FileSinkError::Unavailable`] when the object cannot be read or the digest recorded.
    fn adopt(&mut self, file: &ExistingFile, max_bytes: u64) -> Result<FileObject, FileSinkError>;

    /// Stream `source` into a new object at `request.name`, create-only. The sink reads `source`
    /// to its end. When `source` returns an error the sink makes no object visible and returns
    /// [`FileSinkError::Source`]. When an object exists, it returns [`FileSinkError::Exists`].
    ///
    /// # Errors
    /// See [`FileSinkError`].
    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError>;

    /// Replace the exact generation of an existing empty file, or refuse when unsupported.
    ///
    /// # Errors
    /// [`FileSinkError::Exists`] when the generation changed, or another sink error on failure.
    fn replace_empty(
        &mut self,
        _request: &FileCreate<'_>,
        _existing: &ExistingFile,
        _source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        Err(FileSinkError::Unavailable)
    }

    /// Whether this sink can replace a specific generation without overwriting another one.
    fn supports_empty_replacement(&self) -> bool {
        false
    }

    /// Record the digest of a completed upload.
    ///
    /// # Errors
    /// [`FileSinkError::Integrity`] when the stored object does not match. With
    /// [`FileSinkError::Deadline`] or [`FileSinkError::Storage`] the stage tries the file again: the
    /// next `create` returns [`FileSinkError::Exists`] and the object is adopted. Any other error
    /// stops the run.
    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError>;
}

/// Opens a [`FileSink`] for each worker of a run. A destination that can hold raw files gives its
/// record sink one; the stage never names the destination. Every sink lands under the destination
/// prefix, with the name the stage passes (`raw/<pipeline>/_files/<stream>/<name>`).
pub trait FileSinkProvider: Send + Sync {
    /// A sink for one worker. `upload_chunk_bytes` is the stream's `files.upload_chunk_bytes`: the
    /// most the sink holds of a file in flight.
    ///
    /// # Errors
    /// [`FileSinkError::Unavailable`] when the destination cannot be reached.
    fn open(
        &self,
        upload_chunk_bytes: usize,
    ) -> std::result::Result<Box<dyn FileSink + Send>, FileSinkError>;
}

/// What one stream's files did in a run: how many files ended in each status, and the bytes the
/// run stored for them. Safe to report: it holds no name, URL or reason text.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct FileStreamReport {
    /// Files by [`FileStatus::as_str`], only for statuses that occurred.
    pub counts: BTreeMap<&'static str, u64>,
    /// Bytes written to the destination by `stored` files (a `reused` file wrote none).
    pub stored_bytes: u64,
}

impl FileStreamReport {
    /// Add `other` to this report.
    pub fn merge(&mut self, other: &Self) {
        for (status, count) in &other.counts {
            *self.counts.entry(status).or_default() += count;
        }
        self.stored_bytes = self.stored_bytes.saturating_add(other.stored_bytes);
    }

    /// Count one file by its outcome, and its stored bytes when it stored them.
    pub fn record(&mut self, outcome: &FileOutcome) {
        *self.counts.entry(outcome.status.as_str()).or_default() += 1;
        if outcome.status == FileStatus::Stored {
            self.stored_bytes = self
                .stored_bytes
                .saturating_add(outcome.object.as_ref().map_or(0, |object| object.bytes));
        }
    }

    /// The number of files in `status`.
    #[must_use]
    pub fn count(&self, status: FileStatus) -> u64 {
        self.counts.get(status.as_str()).copied().unwrap_or(0)
    }
}

/// The result of fetching one file. It holds no URL, header or provider body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileOutcome {
    pub status: FileStatus,
    pub reason: Option<FileReason>,
    /// Set for `stored` and `reused`.
    pub object: Option<FileObject>,
    /// The content type the source sent, when the response got that far.
    pub content_type: Option<String>,
    /// The HTTP status of the last attempt, when there was one.
    pub http_status: Option<u16>,
    /// The last hop carried the request's credential and answered 401: the credential, not the
    /// link, was refused. A 401 from a hop that carried none (a redirect to another origin) is not.
    pub credential_rejected: bool,
}

impl FileOutcome {
    /// A file the run did not try: its status is `deferred` and `reason` says which cap, deadline
    /// or open circuit held it back.
    #[must_use]
    pub fn deferred(reason: FileReason) -> Self {
        Self::refused(FileStatus::Deferred, reason, None)
    }

    /// A file the run refused before any request: its status is `skipped`.
    #[must_use]
    pub fn skipped(reason: FileReason) -> Self {
        Self::refused(FileStatus::Skipped, reason, None)
    }

    fn refused(status: FileStatus, reason: FileReason, http_status: Option<u16>) -> Self {
        Self {
            status,
            reason: Some(reason),
            object: None,
            content_type: None,
            http_status,
            credential_rejected: false,
        }
    }

    fn landed(status: FileStatus, object: FileObject, http_status: Option<u16>) -> Self {
        Self {
            status,
            reason: None,
            content_type: object.content_type.clone(),
            object: Some(object),
            http_status,
            credential_rejected: false,
        }
    }
}

const READ_CHUNK: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StreamFailure {
    Oversize,
    Truncated,
    Timeout,
}

/// Counts, hashes and bounds the body as the sink reads it. Errors it returns carry no text of
/// the transport's error, which may name the URL.
struct BodyReader {
    inner: Box<dyn Read + Send>,
    hasher: BodyDigest,
    size: u64,
    cap: u64,
    expected: Option<u64>,
    deadline: Instant,
    failure: Option<StreamFailure>,
    complete: bool,
    empty_at_eof: bool,
}

impl BodyReader {
    fn fail(&mut self, failure: StreamFailure, kind: ErrorKind) -> std::io::Error {
        self.failure.get_or_insert(failure);
        std::io::Error::new(kind, "file download failed")
    }
}

impl Read for BodyReader {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if let Some(failure) = self.failure {
            let kind = if failure == StreamFailure::Timeout {
                ErrorKind::TimedOut
            } else {
                ErrorKind::Other
            };
            return Err(std::io::Error::new(kind, "file download failed"));
        }
        if Instant::now() >= self.deadline {
            return Err(self.fail(StreamFailure::Timeout, ErrorKind::TimedOut));
        }
        let limit = buffer.len().min(READ_CHUNK);
        match self.inner.read(&mut buffer[..limit]) {
            Ok(0) => {
                self.empty_at_eof = self.size == 0;
                if self.expected.is_some_and(|expected| expected != self.size) {
                    return Err(self.fail(StreamFailure::Truncated, ErrorKind::UnexpectedEof));
                }
                self.complete = true;
                Ok(0)
            }
            Ok(n) => {
                self.size = self.size.saturating_add(n as u64);
                if self.size > self.cap {
                    return Err(self.fail(StreamFailure::Oversize, ErrorKind::Other));
                }
                self.hasher.update(&buffer[..n]);
                Ok(n)
            }
            Err(error) if matches!(error.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) => {
                Err(self.fail(StreamFailure::Timeout, ErrorKind::TimedOut))
            }
            Err(_) => Err(self.fail(StreamFailure::Truncated, ErrorKind::UnexpectedEof)),
        }
    }
}

/// The result of one attempt: final, or worth another try.
enum Attempt {
    Done(FileOutcome),
    Retry {
        outcome: FileOutcome,
        retry_after: Option<Duration>,
    },
    /// The upload completed and its seal failed with a deadline or a storage error. The next
    /// attempt adopts the object; with the attempts used up, the fault stops the run.
    RetrySeal(FileLandingFault),
}

fn retryable(outcome: FileOutcome) -> Attempt {
    Attempt::Retry {
        outcome,
        retry_after: None,
    }
}

/// Fetch one file into `sink`.
///
/// An object already at `request.name` is `reused` and makes no source call: with its recorded
/// digest as it is, or after one bounded read under `policy.reuse_existing` (see [`ReuseExisting`]).
/// `run_deadline`, when set, defers the file if less than the file timeout remains.
/// A non-empty object already at `request.name` is `reused` and makes no source call. An empty
/// object is replaceable only by a sink that can guard its observed generation. `run_deadline`,
/// when set, defers the file if less than the file timeout remains.
///
/// A seal that fails with [`FileSinkError::Deadline`] or [`FileSinkError::Storage`] is retried for
/// this file like a stream timeout: the retry adopts the object (`reused`).
///
/// # Errors
/// [`ExecutionError::FileLanding`] when the destination refuses the object at the key (its code and
/// key say which), and [`ExecutionError::Cancelled`] when the transport reports a cancellation. Every
/// other failure is a [`FileOutcome`].
pub fn fetch_file(
    http: &mut dyn HttpPort,
    sink: &mut dyn FileSink,
    policy: &FileFetchPolicy,
    request: &FileRequest,
    run_deadline: Option<Instant>,
) -> Result<FileOutcome, ExecutionError> {
    let started = Instant::now();
    if run_deadline
        .is_some_and(|deadline| deadline.saturating_duration_since(started) < policy.timeouts.file)
    {
        return Ok(FileOutcome::refused(
            FileStatus::Deferred,
            FileReason::Deadline,
            None,
        ));
    }
    let existing = sink.existing(&request.name).map_err(|error| {
        landing_fault(CODE_EXISTING_UNREADABLE, &request.name, sink_reason(error))
    })?;
    let replacement = match existing {
        Some(existing) if existing.bytes == 0 => Some(existing),
        Some(existing) => return reuse_existing(sink, policy, &request.name, existing),
        None => None,
    };
    let Some(url) = &request.url else {
        return Ok(FileOutcome::refused(
            FileStatus::Skipped,
            FileReason::NoUrl,
            None,
        ));
    };
    if replacement.is_some() && !sink.supports_empty_replacement() {
        return Ok(FileOutcome::refused(
            FileStatus::Failed,
            FileReason::EmptyObject,
            None,
        ));
    }
    if !request.headers.is_empty()
        && (request.credential_origin.is_none()
            || request.headers.keys().any(|name| forbidden_header(name)))
    {
        return Ok(FileOutcome::refused(
            FileStatus::Skipped,
            FileReason::OriginRefused,
            None,
        ));
    }
    let deadline = started + policy.timeouts.file;
    let mut attempts = 0_u32;
    loop {
        attempts += 1;
        let attempt = attempt_once(
            http,
            sink,
            policy,
            request,
            url.expose(),
            deadline,
            replacement.as_ref(),
        )?;
        let (outcome, retry_after) = match attempt {
            Attempt::Done(outcome) => return Ok(outcome),
            Attempt::Retry {
                outcome,
                retry_after,
            } => (Ok(outcome), retry_after),
            // A seal that failed takes the same attempts and file deadline as a stream timeout.
            Attempt::RetrySeal(fault) => (Err(fault), None),
        };
        let wait = retry_after.map_or(policy.retry_delay, |after| {
            after.min(policy.max_retry_after)
        });
        let fits = deadline.saturating_duration_since(Instant::now()) > wait;
        if attempts > policy.retries || !fits {
            return outcome.map_err(ExecutionError::FileLanding);
        }
        // A retry-after longer than the cap is not honoured by waiting longer.
        std::thread::sleep(wait);
    }
}

/// The object's key below its stream directory. The name is `raw/<raw_path>/_files/<stream>/<key>`,
/// and `raw_path` is one segment, so the key is what follows the fourth separator.
#[must_use]
pub fn key_of(name: &str) -> String {
    name.splitn(5, '/').nth(4).unwrap_or(name).to_owned()
}

/// The closed label of a sink refusal, for a diagnostic.
pub(crate) fn sink_reason(error: FileSinkError) -> &'static str {
    match error {
        FileSinkError::Exists => "sink_exists",
        FileSinkError::Source => "sink_source",
        FileSinkError::Integrity => "sink_integrity",
        FileSinkError::Unavailable => "sink_unavailable",
        FileSinkError::Deadline => "sink_deadline",
        FileSinkError::Storage => "sink_storage",
        FileSinkError::Client => "sink_client",
        FileSinkError::NotFound => "sink_not_found",
        FileSinkError::InvalidInput => "sink_invalid",
    }
}

/// A landing refusal for the object `name`, carrying its code and key.
fn landing_fault(code: &'static str, name: &str, reason: &'static str) -> ExecutionError {
    ExecutionError::FileLanding(FileLandingFault {
        code,
        key: Some(key_of(name)),
        reason,
    })
}

/// `reused` when the object exists with a digest, or has one recorded now by a bounded read.
/// `reused` when a non-empty object exists with a digest, or has one recorded by a bounded read.
fn reuse(
    sink: &mut dyn FileSink,
    policy: &FileFetchPolicy,
    name: &str,
) -> Result<Option<FileOutcome>, ExecutionError> {
    let unreadable = |error| landing_fault(CODE_EXISTING_UNREADABLE, name, sink_reason(error));
    let Some(existing) = sink.existing(name).map_err(unreadable)? else {
        return Ok(None);
    };
    if existing.bytes == 0 {
        return Ok(None);
    }
    reuse_existing(sink, policy, name, existing).map(Some)
}

fn reuse_existing(
    sink: &mut dyn FileSink,
    policy: &FileFetchPolicy,
    name: &str,
    existing: ExistingFile,
) -> Result<FileOutcome, ExecutionError> {
    let unreadable = |error| landing_fault(CODE_EXISTING_UNREADABLE, name, sink_reason(error));
    let object = match &existing.sha256 {
        Some(sha256) => {
            sink.touch(&existing).map_err(unreadable)?;
            FileObject {
                path: existing.path,
                generation: existing.generation,
                bytes: existing.bytes,
                sha256: sha256.clone(),
                content_type: existing.content_type,
            }
        }
        None => adopt_existing(sink, policy, name, &existing)?,
    };
    Ok(FileOutcome::landed(FileStatus::Reused, object, None))
}

/// Hash an existing object that has no recorded digest, under the bound `policy.reuse_existing` sets.
fn adopt_existing(
    sink: &mut dyn FileSink,
    policy: &FileFetchPolicy,
    name: &str,
    existing: &ExistingFile,
) -> Result<FileObject, ExecutionError> {
    let unreadable = |error| landing_fault(CODE_EXISTING_UNREADABLE, name, sink_reason(error));
    match policy.reuse_existing {
        ReuseExisting::SizeMatch => {
            if existing.bytes > policy.max_file_bytes {
                return Err(landing_fault(
                    CODE_EXISTING_SIZE_MISMATCH,
                    name,
                    "stored_over_max_file_bytes",
                ));
            }
            sink.adopt(existing, policy.max_file_bytes)
                .map_err(unreadable)
        }
        ReuseExisting::Any => {
            let mut object = sink
                .adopt(existing, MAX_FILE_BYTES_LIMIT)
                .map_err(unreadable)?;
            object.bytes = existing.bytes;
            Ok(object)
        }
    }
}

fn media_type(value: &str) -> String {
    value
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
}

fn retry_after(headers: &BTreeMap<String, String>) -> Option<Duration> {
    headers
        .get("retry-after")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
}

/// The status of a response that is not a redirect and not a 200.
///
/// `signed` says the URL carries a signature or an expiry (see [`url_is_signed`]): a presigned
/// link that the host no longer honours is `expired`, whether it says 403 or 410.
fn classify_status(
    status: u16,
    credentialed: bool,
    signed: bool,
    headers: &BTreeMap<String, String>,
) -> Attempt {
    let done = |file_status, reason| {
        Attempt::Done(FileOutcome::refused(file_status, reason, Some(status)))
    };
    match status {
        // Still being prepared: ask again within the file's time, then leave it for the next run.
        202 => Attempt::Retry {
            outcome: FileOutcome::refused(FileStatus::Deferred, FileReason::NotReady, Some(status)),
            retry_after: retry_after(headers),
        },
        410 if signed && !credentialed => done(FileStatus::Expired, FileReason::Signature),
        404 | 410 => done(FileStatus::Missing, FileReason::NotFound),
        401 => Attempt::Done(FileOutcome {
            credential_rejected: credentialed,
            ..FileOutcome::refused(
                FileStatus::AuthFailed,
                FileReason::Credentials,
                Some(status),
            )
        }),
        403 if credentialed => done(FileStatus::AuthFailed, FileReason::Credentials),
        400 | 403 if !credentialed => done(FileStatus::Expired, FileReason::Signature),
        408 => retryable(FileOutcome::refused(
            FileStatus::Failed,
            FileReason::Timeout,
            Some(status),
        )),
        429 => Attempt::Retry {
            outcome: FileOutcome::refused(
                FileStatus::Failed,
                FileReason::RateLimited,
                Some(status),
            ),
            retry_after: retry_after(headers),
        },
        500..=599 => Attempt::Retry {
            outcome: FileOutcome::refused(FileStatus::Failed, FileReason::Http5xx, Some(status)),
            retry_after: retry_after(headers),
        },
        400..=499 => done(FileStatus::Failed, FileReason::Http4xx),
        _ => done(FileStatus::Failed, FileReason::BadResponse),
    }
}

/// Query parameters that mark a link as presigned: it carries a signature or an expiry.
const SIGNING_PARAMETERS: &[&str] = &[
    "sig",
    "se",
    "exp",
    "expires",
    "expiry",
    "x-amz-expires",
    "x-goog-expires",
];

/// Whether `url` is a presigned link: a query parameter names a signature or an expiry. Only the
/// parameter names are read, never a value.
fn url_is_signed(url: &url::Url) -> bool {
    url.query_pairs().any(|(name, _)| {
        let name = name.to_ascii_lowercase();
        name.contains("signature") || SIGNING_PARAMETERS.contains(&name.as_str())
    })
}

fn transport_failure(
    error: &ExecutionError,
    credentialed: bool,
    signed: bool,
) -> Result<Attempt, ExecutionError> {
    let outcome = |status, reason| FileOutcome::refused(status, reason, None);
    Ok(match error {
        ExecutionError::Cancelled => return Err(ExecutionError::Cancelled),
        // The port refuses a declared length over the cap before it returns the response.
        ExecutionError::Budget | ExecutionError::HttpResponseBudget { status: 200 } => {
            Attempt::Done(outcome(FileStatus::Skipped, FileReason::TooLarge))
        }
        // A large body on another status: the status decides, as it would without the body.
        ExecutionError::HttpResponseBudget { status } => {
            classify_status(*status, credentialed, signed, &BTreeMap::new())
        }
        ExecutionError::Deadline | ExecutionError::Http | ExecutionError::SourceHttp(_) => {
            retryable(outcome(FileStatus::Failed, FileReason::Timeout))
        }
        ExecutionError::HttpCertificate => {
            Attempt::Done(outcome(FileStatus::Failed, FileReason::Certificate))
        }
        ExecutionError::UnsafeRequest
        | ExecutionError::InsecureHttpRefused
        | ExecutionError::DownloadOriginRefused => {
            Attempt::Done(outcome(FileStatus::Skipped, FileReason::OriginRefused))
        }
        _ => Attempt::Done(outcome(FileStatus::Failed, FileReason::BadResponse)),
    })
}

/// Whether a hop may use the scheme of `target`. `https` always may; the origin check still applies.
/// Plain `http` may reach a loopback host, and any other host only when the pipeline lists it in
/// `insecure_http_hosts` and no credential goes there.
fn plain_http_permitted(policy: &FileFetchPolicy, target: &url::Url, credentialed: bool) -> bool {
    match target.scheme() {
        "https" => true,
        "http" => loopback(target) || (!credentialed && policy.insecure_http.permits(target)),
        _ => false,
    }
}

/// Whether `url` names the loopback interface: `localhost`, or an address in 127.0.0.0/8 or ::1.
fn loopback(url: &url::Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        None => false,
    }
}

fn attempt_once(
    http: &mut dyn HttpPort,
    sink: &mut dyn FileSink,
    policy: &FileFetchPolicy,
    request: &FileRequest,
    first_url: &str,
    deadline: Instant,
    replacement: Option<&ExistingFile>,
) -> Result<Attempt, ExecutionError> {
    let refused = |reason| Attempt::Done(FileOutcome::refused(FileStatus::Skipped, reason, None));
    let credential_origin = request
        .credential_origin
        .as_deref()
        .and_then(|origin| safe_url(origin).ok())
        .map(|url| url.origin());
    let mut current = first_url.to_owned();
    let mut credentials_dropped = false;
    let mut hops = 0_usize;
    let options = HttpTransportOptions {
        connect_timeout: Some(policy.timeouts.first_byte),
        read_timeout: Some(policy.timeouts.idle),
        tcp_keepalive: None,
    };
    let options = if http.supports_transport_options(&options) {
        options
    } else {
        HttpTransportOptions::default()
    };
    loop {
        let Ok(target) = safe_url(&current) else {
            return Ok(refused(FileReason::OriginRefused));
        };
        let credentialed = !credentials_dropped
            && !request.headers.is_empty()
            && credential_origin.as_ref() == Some(&target.origin());
        if !policy.origins.permits(&target) || !plain_http_permitted(policy, &target, credentialed)
        {
            return Ok(refused(FileReason::OriginRefused));
        }
        if hops == 0 && !request.headers.is_empty() && !credentialed {
            return Ok(refused(FileReason::OriginRefused));
        }
        let Some(remaining) =
            Some(deadline.saturating_duration_since(Instant::now())).filter(|left| !left.is_zero())
        else {
            return Ok(retryable(FileOutcome::refused(
                FileStatus::Failed,
                FileReason::Timeout,
                None,
            )));
        };
        let wire = HttpRequest {
            url: current.clone(),
            method: HttpMethod::Get,
            headers: if credentialed {
                request.headers.clone()
            } else {
                BTreeMap::new()
            },
            body: None,
            json_rpc_id: None,
            transport: options,
        };
        let max_bytes = usize::try_from(policy.max_file_bytes).unwrap_or(usize::MAX);
        let response = match http.send_streaming(&wire, max_bytes, remaining) {
            Ok(response) => response,
            Err(error) => return transport_failure(&error, credentialed, url_is_signed(&target)),
        };
        let status = response.status;
        if matches!(status, 301 | 302 | 303 | 307 | 308) {
            hops += 1;
            let next = response
                .headers
                .get("location")
                .and_then(|location| target.join(location.trim()).ok());
            let Some(next) = next.filter(|_| hops <= policy.max_redirects) else {
                return Ok(refused(FileReason::OriginRefused));
            };
            // A redirect never moves a download from https to plain http, loopback or not.
            if target.scheme() == "https" && next.scheme() == "http" {
                return Ok(refused(FileReason::OriginRefused));
            }
            if next.origin() != target.origin() {
                credentials_dropped = true;
            }
            current = next.into();
            continue;
        }
        if status != 200 {
            return Ok(classify_status(
                status,
                credentialed,
                url_is_signed(&target),
                &response.headers,
            ));
        }
        return stream_body(sink, policy, request, response, deadline, replacement);
    }
}

fn stream_body(
    sink: &mut dyn FileSink,
    policy: &FileFetchPolicy,
    request: &FileRequest,
    response: crate::execution::HttpStreamResponse,
    deadline: Instant,
    replacement: Option<&ExistingFile>,
) -> Result<Attempt, ExecutionError> {
    let status = Some(response.status);
    let skipped = |reason| {
        Ok(Attempt::Done(FileOutcome::refused(
            FileStatus::Skipped,
            reason,
            status,
        )))
    };
    let bad_response = || {
        Ok(Attempt::Done(FileOutcome::refused(
            FileStatus::Failed,
            FileReason::BadResponse,
            status,
        )))
    };
    let content_type = response
        .headers
        .get("content-type")
        .map(|value| media_type(value))
        .filter(|value| policy.content_types.contains(value));
    // A repeated Content-Length is joined with ", " by the port; a joined value does not parse.
    let expected = match response.headers.get("content-length") {
        None => None,
        Some(value) => match value.trim().parse::<u64>() {
            Ok(length) => Some(length),
            Err(_) => return bad_response(),
        },
    };
    if expected.is_some_and(|length| length > policy.max_file_bytes) {
        return skipped(FileReason::TooLarge);
    }
    // A compressed body has a Content-Length that counts the encoded bytes.
    let encoded = response
        .headers
        .get("content-encoding")
        .is_some_and(|value| !value.trim().eq_ignore_ascii_case("identity"));
    let mut body = BodyReader {
        inner: response.body,
        hasher: BodyDigest::new(),
        size: 0,
        cap: policy.max_file_bytes,
        expected: expected.filter(|_| !encoded),
        deadline,
        failure: None,
        complete: false,
        empty_at_eof: false,
    };
    // Do not start an upload before seeing a byte: a successful empty response is not a file,
    // even when Content-Length is absent. BodyReader enforces its limits on this first read too.
    let mut first = [0_u8; 1];
    match body.read(&mut first) {
        Ok(0) => {
            return Ok(Attempt::Done(FileOutcome::refused(
                FileStatus::Deferred,
                FileReason::EmptyMedia,
                status,
            )));
        }
        Ok(_) => {}
        Err(_) if body.empty_at_eof => {
            return Ok(Attempt::Done(FileOutcome::refused(
                FileStatus::Deferred,
                FileReason::EmptyMedia,
                status,
            )));
        }
        Err(_) => {
            return Ok(stream_failure(
                body.failure.expect("reader records its failure"),
                status,
            ));
        }
    }
    let Some(content_type) = content_type else {
        return skipped(FileReason::ContentType);
    };
    let create = FileCreate {
        name: &request.name,
        content_type: &content_type,
        expected_bytes: expected,
        max_bytes: policy.max_file_bytes,
        timeout: deadline.saturating_duration_since(Instant::now()),
    };
    let write_failed =
        |error: FileSinkError| landing_fault(CODE_WRITE_FAILED, &request.name, sink_reason(error));
    let created = {
        let mut source = std::io::Cursor::new(first).chain(&mut body);
        match replacement {
            Some(existing) => sink.replace_empty(&create, existing, &mut source),
            None => sink.create(&create, &mut source),
        }
    };
    if let Some(failure) = body.failure {
        return Ok(stream_failure(failure, status));
    }
    match created {
        Ok(created) if body.complete => {
            let sha256 = body.hasher.finalize_hex();
            match sink.seal(&created, &sha256, body.size, &content_type) {
                Ok(object) => Ok(Attempt::Done(FileOutcome::landed(
                    FileStatus::Stored,
                    object,
                    status,
                ))),
                Err(FileSinkError::Integrity) => Ok(Attempt::Done(FileOutcome::refused(
                    FileStatus::Failed,
                    FileReason::Integrity,
                    status,
                ))),
                Err(error @ (FileSinkError::Deadline | FileSinkError::Storage)) => {
                    Ok(Attempt::RetrySeal(FileLandingFault {
                        code: CODE_WRITE_FAILED,
                        key: Some(key_of(&request.name)),
                        reason: sink_reason(error),
                    }))
                }
                Err(error) => Err(write_failed(error)),
            }
        }
        Err(FileSinkError::Exists) => {
            // Another writer won the create. Treat the object as step one does.
            reuse_after_race(sink, policy, &request.name, status)
        }
        Err(FileSinkError::Integrity) => Ok(Attempt::Done(FileOutcome::refused(
            FileStatus::Failed,
            FileReason::Integrity,
            status,
        ))),
        // A sink that stopped before the end of the body, or one that failed.
        Ok(_) => Err(landing_fault(
            CODE_WRITE_FAILED,
            &request.name,
            "sink_incomplete",
        )),
        Err(error) => Err(write_failed(error)),
    }
}

fn stream_failure(failure: StreamFailure, status: Option<u16>) -> Attempt {
    let (file_status, reason) = match failure {
        StreamFailure::Oversize => (FileStatus::Skipped, FileReason::TooLarge),
        StreamFailure::Truncated => (FileStatus::Failed, FileReason::Truncated),
        StreamFailure::Timeout => (FileStatus::Failed, FileReason::Timeout),
    };
    let outcome = FileOutcome::refused(file_status, reason, status);
    if file_status == FileStatus::Failed {
        retryable(outcome)
    } else {
        Attempt::Done(outcome)
    }
}

fn reuse_after_race(
    sink: &mut dyn FileSink,
    policy: &FileFetchPolicy,
    name: &str,
    status: Option<u16>,
) -> Result<Attempt, ExecutionError> {
    let Some(mut outcome) = reuse(sink, policy, name)? else {
        return Err(landing_fault(CODE_WRITE_FAILED, name, "object_vanished"));
    };
    outcome.http_status = status;
    Ok(Attempt::Done(outcome))
}

#[cfg(test)]
#[path = "../tests/unit/file_download/tests.rs"]
mod tests;
