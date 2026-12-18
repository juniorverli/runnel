//! Request metrics port. Only stream identifiers, closed classes and numbers cross it.
use std::sync::Arc;
use std::time::Duration;

/// Status classes exposed to metrics. HTTP response bodies and headers never cross this port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatusClass {
    Success,
    Redirect,
    ClientError,
    ServerError,
    TransportError,
}
impl StatusClass {
    pub fn from_status(status: u16) -> Self {
        match status {
            200..=299 => Self::Success,
            300..=399 => Self::Redirect,
            400..=499 => Self::ClientError,
            500..=599 => Self::ServerError,
            _ => Self::TransportError,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "2xx",
            Self::Redirect => "3xx",
            Self::ClientError => "4xx",
            Self::ServerError => "5xx",
            Self::TransportError => "transport_error",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryReason {
    Status,
    Transport,
    RetryAfter,
}
impl RetryReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::Transport => "transport",
            Self::RetryAfter => "retry_after",
        }
    }
}

/// What a request that is not a source request is for. A closed set: no value is text of a source.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RequestPurpose {
    /// The download of one raw file, one request for each redirect hop.
    FileDownload,
    /// A call to a token endpoint (an OAuth grant or a session login), one for each attempt.
    TokenEndpoint,
}
impl RequestPurpose {
    /// Every purpose, in the order the documents list them.
    pub const ALL: [Self; 2] = [Self::FileDownload, Self::TokenEndpoint];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FileDownload => "file_download",
            Self::TokenEndpoint => "token_endpoint",
        }
    }
}

/// The class a finished transport call reports: its status, or a transport error when no status
/// came back (a refused response over budget still carries its status).
pub(crate) fn status_class_of<T>(
    result: &std::result::Result<T, super::ExecutionError>,
    status: impl FnOnce(&T) -> u16,
) -> StatusClass {
    match result {
        Ok(response) => StatusClass::from_status(status(response)),
        Err(super::ExecutionError::HttpResponseBudget { status }) => {
            StatusClass::from_status(*status)
        }
        Err(_) => StatusClass::TransportError,
    }
}

/// Retry number, counted from one and capped by the executor's per-request limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryAttempt(u8);
impl RetryAttempt {
    pub fn new(attempt: usize) -> Self {
        Self(attempt.clamp(1, super::limits::MAX_RETRIES_PER_REQUEST) as u8)
    }
    pub fn get(self) -> u8 {
        self.0
    }
}

/// Optional, thread-safe observer of source request attempts and their retry waits.
/// Implementations must return promptly and must not change the run's outcome.
/// No request, URL, header, error text or record is accepted by this interface.
pub trait RequestObserver: Send + Sync {
    fn attempt_finished(&self, stream: &str, status: StatusClass, duration: Duration);
    fn retry_scheduled(&self, stream: &str, reason: RetryReason, attempt: RetryAttempt);
    fn backoff_waited(&self, stream: &str, duration: Duration);
    /// One attempt of a request that is not a source request ended: a raw-file download hop or a
    /// call to a token endpoint. `stream` is the stream the download belongs to, and `None` for a
    /// token call (a token belongs to the run, not to a stream). It counts in the same series as
    /// the source attempts, apart by `purpose`. Only closed values and a duration cross this port:
    /// no URL, header, body, file name or token.
    fn auxiliary_attempt_finished(
        &self,
        _purpose: RequestPurpose,
        _stream: Option<&str>,
        _status: StatusClass,
        _duration: Duration,
    ) {
    }
    /// `count` files of `stream` ended in `status` (a `_runnel_file_status` value). Only the
    /// stream name, the closed status text and numbers cross this port; no file name or URL.
    fn files_landed(&self, _stream: &str, _status: &'static str, _count: u64) {}
    /// `bytes` were written to the destination by the `stored` files of one page of `stream`.
    fn file_bytes_stored(&self, _stream: &str, _bytes: u64) {}
    /// A call to the file sink ended or was repeated, or a file's landing stopped the run. Only
    /// closed labels, the stream name and the key of a short printable object name cross this port.
    /// Core leaves `pipeline_id` empty; the observer that wraps the run's own fills it in.
    fn file_landing(&self, _event: &crate::file_download::FileLandingEvent<'_>) {}
    /// `count` owed partitions of `stream` had `outcome` (`partition_retry`): `retried`,
    /// `landed_late`, `owed`, `postponed` or `dropped_<reason>`. Never a partition value.
    fn partition_retries(&self, _stream: &str, _outcome: &'static str, _count: u64) {}
    /// `count` pages of `stream` were read, whatever their records became. Only the stream name
    /// and a number cross this port.
    fn pages_read(&self, _stream: &str, _count: u64) {}
    /// A request of a run in `group` (its source's `budget_group`) took a call from the group's
    /// shared window. Only the group name the configuration chose crosses this port.
    fn budget_group_request(&self, _group: &str) {}
    /// A request of a run in `group` waited `duration` for the group's window or pause.
    fn budget_group_waited(&self, _group: &str, _duration: Duration) {}
    /// A credential of a token pool of `stream` was rate limited and rests until its reset.
    /// `credential` is the config key that holds it, never its value.
    fn credential_rested(&self, _stream: &str, _credential: &str) {}
    /// A credential of a token pool of `stream` was refused with an authentication failure and is
    /// out for the run. `credential` is the config key that holds it, never its value.
    fn credential_removed(&self, _stream: &str, _credential: &str) {}
    /// A step of a refresh-token rotation failed. Only the closed step and the closed class
    /// cross this port: no secret reference, name, version or value, and no text of the answer.
    fn secret_rotation_failed(&self, _stage: super::RotationStage, _class: super::SecretClass) {}
}

impl super::ExecutionPlan {
    /// Set the observer in this plan's runtime context. Compilation defaults to `None`;
    /// worker executions share the same observer without a global SDK dependency.
    pub fn set_request_observer(&mut self, observer: Option<Arc<dyn RequestObserver>>) {
        self.request_observer = observer;
    }
}
