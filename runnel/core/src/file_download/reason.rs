//! The closed reasons a file has the status it has.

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
