//! What a raw-file landing tells the run's observer: each call to the sink, each repeat of a call,
//! and the class of the store's answer when a call fails.
//!
//! The sinks stay free of telemetry. A sink only keeps its own repeats ([`SinkRetry`]) and the class
//! of its last failure ([`StorageClass`]); [`ObservingProvider`] wraps the sinks the run opens and
//! turns what they say into [`FileLandingEvent`]s for the run's [`RequestObserver`], with one span
//! for each upload and each seal. Only closed labels cross the port: never a file name, URL, header
//! or provider text. The key of the object below its stream directory is the one free value, and
//! only when it is short printable ASCII (see [`crate::sources::failure::is_forwardable_file_key`]).
use super::{
    CreatedFile, ExistingFile, FileCreate, FileObject, FileSink, FileSinkError, FileSinkProvider,
    FileSpan, key_of, sink_reason,
};
use crate::execution::RequestObserver;
use crate::sources::failure::is_forwardable_file_key;
use std::io::Read;
use std::sync::Arc;

/// The class of a store's answer to a failed call, from its HTTP or gRPC status. No variant holds
/// text. A sink that cannot tell says [`Self::Other`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StorageClass {
    /// 401, or a credential the client could not obtain.
    Unauthenticated,
    /// 403.
    Forbidden,
    /// 404.
    NotFound,
    /// 409 or 412: a precondition of the call failed, such as an object that already exists.
    Precondition,
    /// 429.
    RateLimited,
    /// 5xx.
    Server,
    /// The call ran out of its time, on the client side or as a 408 or a gRPC deadline.
    Timeout,
    /// No answer came: a connection, a read or a write failed on the wire.
    Transport,
    /// Anything else.
    Other,
}

impl StorageClass {
    /// Every class, in the order the documents list them.
    pub const ALL: [Self; 9] = [
        Self::Unauthenticated,
        Self::Forbidden,
        Self::NotFound,
        Self::Precondition,
        Self::RateLimited,
        Self::Server,
        Self::Timeout,
        Self::Transport,
        Self::Other,
    ];

    /// The label of the class on events and metrics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unauthenticated => "unauthenticated",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not_found",
            Self::Precondition => "precondition",
            Self::RateLimited => "rate_limited",
            Self::Server => "server",
            Self::Timeout => "timeout",
            Self::Transport => "transport",
            Self::Other => "other",
        }
    }
}

/// The part of a file's landing a call belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FileStage {
    /// The check for an object at the file's name, before anything is downloaded.
    Lookup,
    /// The streaming upload of the body (`create` and `replace_empty`). A sink may repeat it, within
    /// its own call, while it still holds the whole body it has read.
    Upload,
    /// Recording the digest on the uploaded object.
    Seal,
    /// Reusing an object that already exists: marking it young again, or hashing it by a bounded read.
    Adopt,
}

impl FileStage {
    /// Every stage, in the order the documents list them.
    pub const ALL: [Self; 4] = [Self::Lookup, Self::Upload, Self::Seal, Self::Adopt];

    /// The label of the stage on events and metrics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Lookup => "lookup",
            Self::Upload => "upload",
            Self::Seal => "seal",
            Self::Adopt => "adopt",
        }
    }
}

/// How one call to the sink ended, or was repeated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AttemptResult {
    /// The call succeeded.
    Ok,
    /// The call failed and the sink repeated it inside its own call.
    Retried,
    /// The call ended in an error. The stage may still be tried again (a seal is, within the
    /// file's attempts).
    Failed,
}

impl AttemptResult {
    /// Every result, in the order the documents list them.
    pub const ALL: [Self; 3] = [Self::Ok, Self::Retried, Self::Failed];

    /// The label of the result on events and metrics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Retried => "retried",
            Self::Failed => "failed",
        }
    }
}

/// One repeat a sink made of a failed call, said once the call has ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SinkRetry {
    pub stage: FileStage,
    /// The class of the answer that earned the repeat.
    pub class: StorageClass,
    /// The attempt that just failed, counted from 1.
    pub attempt: u32,
    /// The most attempts the call makes, the first one included.
    pub max_attempts: u32,
}

/// What a file landing says to the observer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileSignal {
    /// One call of `stage` ended, or was repeated (`result`). `class` is set for a call that failed
    /// or was repeated and whose sink could tell the class.
    Attempt {
        stage: FileStage,
        result: AttemptResult,
        class: Option<StorageClass>,
    },
    /// `stage` is tried again after a failed attempt.
    Retry {
        stage: FileStage,
        class: StorageClass,
        attempt: u32,
        max_attempts: u32,
    },
    /// The landing of a file stopped the run, with the closed `reason` the failed events carry.
    Failed { reason: &'static str },
}

/// One observation of a raw-file landing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileLandingEvent<'a> {
    /// The pipeline of the run. Core does not know it and says `""`; the observer that wraps the
    /// run's own (it knows the run) fills it in.
    pub pipeline_id: &'a str,
    /// The stream's raw name, the directory of its files.
    pub stream: &'a str,
    /// The object's key below its stream directory, when it is short printable ASCII.
    pub file_key: Option<&'a str>,
    pub signal: FileSignal,
}

/// The stream directory of an object name `raw/<raw_path>/_files/<stream>/<key>`.
fn stream_of(name: &str) -> Option<&str> {
    name.split('/').nth(3)
}

/// Opens the sinks of `inner`, each watched for the observer.
pub(crate) struct ObservingProvider<'a> {
    inner: &'a dyn FileSinkProvider,
    observer: Arc<dyn RequestObserver>,
}

impl<'a> ObservingProvider<'a> {
    pub(crate) fn new(inner: &'a dyn FileSinkProvider, observer: Arc<dyn RequestObserver>) -> Self {
        Self { inner, observer }
    }
}

impl FileSinkProvider for ObservingProvider<'_> {
    fn open(
        &self,
        upload_chunk_bytes: usize,
    ) -> std::result::Result<Box<dyn FileSink + Send>, FileSinkError> {
        let inner = self.inner.open(upload_chunk_bytes)?;
        Ok(Box::new(ObservedSink {
            inner,
            observer: Arc::clone(&self.observer),
            name: None,
            failed_seal: None,
        }))
    }
}

/// A sink that says each call it makes to the run's observer. It adds nothing to what the calls do.
struct ObservedSink {
    inner: Box<dyn FileSink + Send>,
    observer: Arc<dyn RequestObserver>,
    /// The name of the file the calls are about, as the lookup or the upload gave it: the later
    /// calls carry only the object's path.
    name: Option<String>,
    /// The class of the seal that failed last, kept until the stage repeats it.
    failed_seal: Option<StorageClass>,
}

impl ObservedSink {
    fn signal(&self, signal: FileSignal) {
        let name = self.name.as_deref();
        let key = name.map(key_of);
        self.observer.file_landing(&FileLandingEvent {
            pipeline_id: "",
            stream: name.and_then(stream_of).unwrap_or(""),
            file_key: key.as_deref().filter(|key| is_forwardable_file_key(key)),
            signal,
        });
    }

    /// Make `call` on the sink, then say its repeats and its end. A call that has a `span` runs in
    /// it; the span ends with the call's reason when the call fails.
    fn observed<T>(
        &mut self,
        stage: FileStage,
        span: Option<&'static str>,
        call: impl FnOnce(&mut dyn FileSink) -> Result<T, FileSinkError>,
    ) -> Result<T, FileSinkError> {
        let span = span.map(FileSpan::start);
        let result = call(self.inner.as_mut());
        for retry in self.inner.take_retries() {
            self.signal(FileSignal::Retry {
                stage: retry.stage,
                class: retry.class,
                attempt: retry.attempt,
                max_attempts: retry.max_attempts,
            });
            self.signal(FileSignal::Attempt {
                stage: retry.stage,
                result: AttemptResult::Retried,
                class: Some(retry.class),
            });
        }
        let (outcome, class) = match &result {
            Ok(_) => (AttemptResult::Ok, None),
            Err(_) => (AttemptResult::Failed, self.inner.storage_class()),
        };
        self.signal(FileSignal::Attempt {
            stage,
            result: outcome,
            class,
        });
        // The span ends with the call: failed with the sink's reason, or as it is.
        if let (Some(span), Err(error)) = (span, &result) {
            span.fail(sink_reason(*error));
        }
        result
    }
}

impl FileSink for ObservedSink {
    fn existing(&mut self, name: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        self.name = Some(name.to_owned());
        self.observed(FileStage::Lookup, None, |sink| sink.existing(name))
    }

    fn touch(&mut self, file: &ExistingFile) -> Result<(), FileSinkError> {
        self.observed(FileStage::Adopt, None, |sink| sink.touch(file))
    }

    fn adopt(&mut self, file: &ExistingFile, max_bytes: u64) -> Result<FileObject, FileSinkError> {
        self.observed(FileStage::Adopt, None, |sink| sink.adopt(file, max_bytes))
    }

    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        self.name = Some(request.name.to_owned());
        self.observed(FileStage::Upload, Some("runnel.file.upload"), |sink| {
            sink.create(request, source)
        })
    }

    fn replace_empty(
        &mut self,
        request: &FileCreate<'_>,
        existing: &ExistingFile,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        self.name = Some(request.name.to_owned());
        self.observed(FileStage::Upload, Some("runnel.file.upload"), |sink| {
            sink.replace_empty(request, existing, source)
        })
    }

    fn supports_empty_replacement(&self) -> bool {
        self.inner.supports_empty_replacement()
    }

    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        let result = self.observed(FileStage::Seal, Some("runnel.file.seal"), |sink| {
            sink.seal(created, sha256, bytes, content_type)
        });
        self.failed_seal = match &result {
            Err(FileSinkError::Deadline | FileSinkError::Storage) => self.inner.storage_class(),
            _ => None,
        };
        result
    }

    fn retrying(&mut self, stage: FileStage, attempt: u32, max_attempts: u32) {
        self.inner.retrying(stage, attempt, max_attempts);
        let class = self.failed_seal.take().unwrap_or(StorageClass::Other);
        self.signal(FileSignal::Retry {
            stage,
            class,
            attempt,
            max_attempts,
        });
    }

    fn storage_class(&self) -> Option<StorageClass> {
        self.inner.storage_class()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/file_download/observation.rs"]
mod tests;
