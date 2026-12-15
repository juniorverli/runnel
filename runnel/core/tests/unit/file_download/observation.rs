use super::*;
use std::collections::VecDeque;
use std::io::Cursor;
use std::sync::Mutex;

const NAME: &str = "raw/memos/_files/memos/c1/r1.opus";

/// What the observer saw: the stream, the key and the signal of each event.
#[derive(Default)]
struct Recorder(Mutex<Vec<(String, Option<String>, FileSignal)>>);

impl RequestObserver for Recorder {
    fn attempt_finished(&self, _: &str, _: crate::execution::StatusClass, _: std::time::Duration) {}
    fn retry_scheduled(
        &self,
        _: &str,
        _: crate::execution::RetryReason,
        _: crate::execution::RetryAttempt,
    ) {
    }
    fn backoff_waited(&self, _: &str, _: std::time::Duration) {}
    fn file_landing(&self, event: &FileLandingEvent<'_>) {
        self.0.lock().unwrap().push((
            event.stream.to_owned(),
            event.file_key.map(str::to_owned),
            event.signal,
        ));
    }
}

impl Recorder {
    fn signals(&self) -> Vec<FileSignal> {
        self.0.lock().unwrap().iter().map(|seen| seen.2).collect()
    }
}

/// A sink that answers as scripted, with the repeats and the class a sink of its own would say.
#[derive(Default)]
struct Scripted {
    /// What each call returns, in order, whatever the call. An empty script is success.
    errors: VecDeque<FileSinkError>,
    /// The repeats the next call made, said once.
    retries: Vec<SinkRetry>,
    class: Option<StorageClass>,
    retrying_calls: Vec<(FileStage, u32, u32)>,
}

impl Scripted {
    fn answer<T>(&mut self, value: T) -> Result<T, FileSinkError> {
        match self.errors.pop_front() {
            Some(error) => Err(error),
            None => Ok(value),
        }
    }
}

fn object() -> FileObject {
    FileObject {
        path: format!("mem://{NAME}"),
        generation: Some(1),
        bytes: 3,
        sha256: "a".repeat(64),
        content_type: None,
    }
}

impl FileSink for Scripted {
    fn existing(&mut self, _: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        self.answer(None)
    }
    fn adopt(&mut self, _: &ExistingFile, _: u64) -> Result<FileObject, FileSinkError> {
        self.answer(object())
    }
    fn create(
        &mut self,
        _: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        let mut sink = Vec::new();
        let _ = source.read_to_end(&mut sink);
        self.answer(CreatedFile {
            path: format!("mem://{NAME}"),
            generation: Some(1),
        })
    }
    fn seal(
        &mut self,
        _: &CreatedFile,
        _: &str,
        _: u64,
        _: &str,
    ) -> Result<FileObject, FileSinkError> {
        self.answer(object())
    }
    fn take_retries(&mut self) -> Vec<SinkRetry> {
        std::mem::take(&mut self.retries)
    }
    fn storage_class(&self) -> Option<StorageClass> {
        self.class
    }
    fn retrying(&mut self, stage: FileStage, attempt: u32, max_attempts: u32) {
        self.retrying_calls.push((stage, attempt, max_attempts));
    }
}

/// A provider that opens the one scripted sink it holds.
struct Provider(Mutex<Option<Scripted>>);

impl FileSinkProvider for Provider {
    fn open(&self, _: usize) -> Result<Box<dyn FileSink + Send>, FileSinkError> {
        Ok(Box::new(self.0.lock().unwrap().take().unwrap()))
    }
}

fn observed(sink: Scripted) -> (Box<dyn FileSink + Send>, Arc<Recorder>) {
    let recorder = Arc::new(Recorder::default());
    let provider = Provider(Mutex::new(Some(sink)));
    let observer: Arc<dyn RequestObserver> = recorder.clone();
    let sink = ObservingProvider::new(&provider, observer)
        .open(1024)
        .unwrap();
    (sink, recorder)
}

fn create_request() -> FileCreate<'static> {
    FileCreate {
        name: NAME,
        content_type: "audio/ogg",
        expected_bytes: None,
        max_bytes: 1000,
        timeout: std::time::Duration::from_secs(30),
    }
}

fn attempt(stage: FileStage, result: AttemptResult, class: Option<StorageClass>) -> FileSignal {
    FileSignal::Attempt {
        stage,
        result,
        class,
    }
}

#[test]
fn every_call_that_succeeds_is_one_ok_attempt_of_its_stage() {
    let (mut sink, recorder) = observed(Scripted::default());
    assert!(sink.existing(NAME).unwrap().is_none());
    let mut body = Cursor::new(b"abc".to_vec());
    let created = sink.create(&create_request(), &mut body).unwrap();
    sink.seal(&created, &"a".repeat(64), 3, "audio/ogg")
        .unwrap();
    assert_eq!(
        recorder.signals(),
        [
            attempt(FileStage::Lookup, AttemptResult::Ok, None),
            attempt(FileStage::Upload, AttemptResult::Ok, None),
            attempt(FileStage::Seal, AttemptResult::Ok, None),
        ]
    );
    // The stream and the key come from the object's name.
    let seen = recorder.0.lock().unwrap();
    assert!(
        seen.iter()
            .all(|(stream, key, _)| stream == "memos" && key.as_deref() == Some("c1/r1.opus"))
    );
}

#[test]
fn an_upload_that_fails_is_one_failed_attempt_and_never_a_retry() {
    for class in [
        StorageClass::RateLimited,
        StorageClass::Server,
        StorageClass::Forbidden,
        StorageClass::Timeout,
    ] {
        let (mut sink, recorder) = observed(Scripted {
            errors: VecDeque::from([FileSinkError::Storage]),
            class: Some(class),
            ..Scripted::default()
        });
        let mut body = Cursor::new(b"abc".to_vec());
        assert!(matches!(
            sink.create(&create_request(), &mut body),
            Err(FileSinkError::Storage)
        ));
        assert_eq!(
            recorder.signals(),
            [attempt(
                FileStage::Upload,
                AttemptResult::Failed,
                Some(class)
            )],
            "{class:?}: the create is attempted once"
        );
    }
}

#[test]
fn the_repeats_a_sink_made_are_said_as_retries_and_as_retried_attempts() {
    let retry = |attempt| SinkRetry {
        stage: FileStage::Seal,
        class: StorageClass::Server,
        attempt,
        max_attempts: 4,
    };
    let (mut sink, recorder) = observed(Scripted {
        retries: vec![retry(1), retry(2)],
        ..Scripted::default()
    });
    let created = CreatedFile {
        path: format!("mem://{NAME}"),
        generation: Some(1),
    };
    // The name comes from the lookup that always comes first. The scripted sink says its repeats on
    // its first call, which is that lookup, so they come before the lookup's own attempt.
    sink.existing(NAME).unwrap();
    sink.seal(&created, &"a".repeat(64), 3, "audio/ogg")
        .unwrap();
    let retried = |attempt| FileSignal::Retry {
        stage: FileStage::Seal,
        class: StorageClass::Server,
        attempt,
        max_attempts: 4,
    };
    assert_eq!(
        recorder.signals(),
        [
            retried(1),
            attempt(
                FileStage::Seal,
                AttemptResult::Retried,
                Some(StorageClass::Server)
            ),
            retried(2),
            attempt(
                FileStage::Seal,
                AttemptResult::Retried,
                Some(StorageClass::Server)
            ),
            attempt(FileStage::Lookup, AttemptResult::Ok, None),
            attempt(FileStage::Seal, AttemptResult::Ok, None),
        ]
    );
}

#[test]
fn a_seal_the_stage_tries_again_is_a_retry_with_the_class_of_the_failed_answer() {
    let (mut sink, recorder) = observed(Scripted {
        errors: VecDeque::from([FileSinkError::Storage]),
        class: Some(StorageClass::RateLimited),
        ..Scripted::default()
    });
    let created = CreatedFile {
        path: format!("mem://{NAME}"),
        generation: Some(1),
    };
    assert!(matches!(
        sink.seal(&created, "x", 3, "audio/ogg"),
        Err(FileSinkError::Storage)
    ));
    sink.retrying(FileStage::Seal, 1, 3);
    assert_eq!(
        recorder.signals(),
        [
            attempt(
                FileStage::Seal,
                AttemptResult::Failed,
                Some(StorageClass::RateLimited)
            ),
            FileSignal::Retry {
                stage: FileStage::Seal,
                class: StorageClass::RateLimited,
                attempt: 1,
                max_attempts: 3,
            },
        ]
    );
    // The sink still answers for the class of its last failure.
    assert_eq!(sink.storage_class(), Some(StorageClass::RateLimited));
}

#[test]
fn a_key_that_is_not_short_printable_ascii_is_left_out_and_the_event_stays_whole() {
    let long = format!("raw/memos/_files/memos/{}", "k".repeat(300));
    let (mut sink, recorder) = observed(Scripted::default());
    sink.existing(&long).unwrap();
    let (mut sink2, recorder2) = observed(Scripted::default());
    sink2
        .existing("raw/memos/_files/memos/caf\u{e9}.opus")
        .unwrap();
    for recorder in [recorder, recorder2] {
        let seen = recorder.0.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0, "memos");
        assert_eq!(seen[0].1, None);
    }
}

#[test]
fn closed_labels_are_the_documented_ones() {
    assert_eq!(
        StorageClass::ALL.map(StorageClass::as_str),
        [
            "unauthenticated",
            "forbidden",
            "not_found",
            "precondition",
            "rate_limited",
            "server",
            "timeout",
            "transport",
            "other"
        ]
    );
    assert_eq!(
        FileStage::ALL.map(FileStage::as_str),
        ["lookup", "upload", "seal", "adopt"]
    );
    assert_eq!(
        AttemptResult::ALL.map(AttemptResult::as_str),
        ["ok", "retried", "failed"]
    );
}

#[cfg(feature = "otel")]
#[test]
fn the_upload_and_seal_spans_end_with_the_sink_reason_when_a_call_fails() {
    use opentelemetry::global::BoxedTracer;
    use opentelemetry::trace::{Status, TraceContextExt, Tracer, TracerProvider};
    use opentelemetry::{Context, KeyValue};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("runnel-core-test");
    let context = Context::new().with_span(tracer.start("run"));
    let parent = context.span().span_context().clone();
    let context = crate::telemetry::with_phase_tracer(context, BoxedTracer::new(Box::new(tracer)));
    let _guard = context.attach();

    let (mut sink, _) = observed(Scripted {
        errors: VecDeque::from([FileSinkError::Storage, FileSinkError::Deadline]),
        ..Scripted::default()
    });
    let mut body = Cursor::new(b"abc".to_vec());
    assert!(sink.create(&create_request(), &mut body).is_err());
    let created = CreatedFile {
        path: format!("mem://{NAME}"),
        generation: Some(1),
    };
    assert!(sink.seal(&created, "x", 3, "audio/ogg").is_err());
    assert!(sink.seal(&created, "x", 3, "audio/ogg").is_ok());

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(
        spans
            .iter()
            .map(|span| span.name.as_ref())
            .collect::<Vec<_>>(),
        ["runnel.file.upload", "runnel.file.seal", "runnel.file.seal"]
    );
    for span in &spans {
        assert_eq!(span.parent_span_id, parent.span_id());
    }
    assert_eq!(spans[0].status, Status::error(""));
    assert_eq!(
        spans[0].attributes,
        [KeyValue::new("reason", "sink_storage")]
    );
    assert_eq!(spans[1].status, Status::error(""));
    assert_eq!(
        spans[1].attributes,
        [KeyValue::new("reason", "sink_deadline")]
    );
    assert_eq!(spans[2].status, Status::Unset);
    assert!(spans[2].attributes.is_empty());
}
