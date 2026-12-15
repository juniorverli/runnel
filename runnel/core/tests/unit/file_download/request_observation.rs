use super::*;
use crate::execution::{
    HttpMethod, HttpResponse, HttpStreamResponse, RetryAttempt, RetryReason, StatusClass,
};
use std::collections::{BTreeMap, VecDeque};
use std::io::Cursor;
use std::sync::Mutex;

const SECRET_URL: &str = "https://files.example.test/private/canary-path?sig=canary-signature";

/// What the observer saw of the requests that are not source requests.
type Seen = Vec<(RequestPurpose, Option<String>, StatusClass)>;

#[derive(Default)]
struct Recorder(Mutex<Seen>);

impl RequestObserver for Recorder {
    fn attempt_finished(&self, _: &str, _: StatusClass, _: Duration) {
        panic!("a download is not a source request");
    }
    fn retry_scheduled(&self, _: &str, _: RetryReason, _: RetryAttempt) {}
    fn backoff_waited(&self, _: &str, _: Duration) {}
    fn auxiliary_attempt_finished(
        &self,
        purpose: RequestPurpose,
        stream: Option<&str>,
        status: StatusClass,
        _: Duration,
    ) {
        self.0
            .lock()
            .unwrap()
            .push((purpose, stream.map(str::to_owned), status));
    }
}

/// A transport that answers as scripted, and hands a copy of itself to a worker.
#[derive(Clone, Default)]
struct Scripted {
    answers: VecDeque<Result<u16, ExecutionError>>,
}

impl Scripted {
    fn answering(answers: Vec<Result<u16, ExecutionError>>) -> Self {
        Self {
            answers: answers.into(),
        }
    }
}

impl HttpPort for Scripted {
    fn streams_bodies(&self) -> bool {
        true
    }
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.answers
            .pop_front()
            .expect("an unscripted request")
            .map(|status| HttpResponse {
                status,
                headers: BTreeMap::new(),
                body: Vec::new(),
            })
    }
    fn send_streaming(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        self.answers
            .pop_front()
            .expect("an unscripted request")
            .map(|status| HttpStreamResponse {
                status,
                headers: BTreeMap::new(),
                body: Box::new(Cursor::new(Vec::new())),
            })
    }
    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

fn request() -> HttpRequest {
    HttpRequest {
        url: SECRET_URL.to_owned(),
        method: HttpMethod::Get,
        headers: BTreeMap::from([("authorization".to_owned(), "Bearer canary-token".to_owned())]),
        body: None,
        json_rpc_id: None,
        transport: HttpTransportOptions::default(),
    }
}

fn observed(
    answers: Vec<Result<u16, ExecutionError>>,
) -> (ObservedHttp<Box<Scripted>>, Arc<Recorder>) {
    let recorder = Arc::new(Recorder::default());
    let http = ObservedHttp::new(
        Box::new(Scripted::answering(answers)),
        recorder.clone(),
        "memos",
    );
    (http, recorder)
}

#[test]
fn each_download_request_is_said_once_with_its_status_class() {
    let (mut http, recorder) = observed(vec![
        Ok(200),
        Ok(302),
        Ok(404),
        Ok(503),
        Err(ExecutionError::Http),
        Err(ExecutionError::HttpResponseBudget { status: 413 }),
        Ok(200),
    ]);
    for _ in 0..6 {
        let _ = http.send_streaming(&request(), 1024, Duration::from_secs(1));
    }
    let _ = http.send(&request(), 1024, Duration::from_secs(1));
    let seen = recorder.0.lock().unwrap();
    let classes: Vec<StatusClass> = seen.iter().map(|call| call.2).collect();
    assert_eq!(
        classes,
        [
            StatusClass::Success,
            StatusClass::Redirect,
            StatusClass::ClientError,
            StatusClass::ServerError,
            StatusClass::TransportError,
            StatusClass::ClientError,
            StatusClass::Success,
        ]
    );
    for (purpose, stream, _) in seen.iter() {
        assert_eq!(*purpose, RequestPurpose::FileDownload);
        assert_eq!(stream.as_deref(), Some("memos"));
    }
    // Nothing of the request crosses the port: the recorder holds closed values and a stream.
    let debug = format!("{seen:?}");
    for private in [
        "canary-path",
        "canary-signature",
        "canary-token",
        "files.example",
    ] {
        assert!(!debug.contains(private));
    }
}

#[test]
fn the_wrapper_passes_the_answer_through_unchanged() {
    let (mut http, _) = observed(vec![Ok(200), Err(ExecutionError::Deadline)]);
    let response = http
        .send_streaming(&request(), 1024, Duration::from_secs(1))
        .unwrap();
    assert_eq!(response.status, 200);
    let error = http
        .send_streaming(&request(), 1024, Duration::from_secs(1))
        .err()
        .unwrap();
    assert_eq!(error, ExecutionError::Deadline);
    assert!(http.streams_bodies());
}

#[test]
fn a_worker_handle_says_its_requests_to_the_same_observer_for_the_same_stream() {
    let recorder = Arc::new(Recorder::default());
    let http = ObservedHttp::new(
        Box::new(Scripted::answering(vec![Ok(503)])),
        recorder.clone(),
        "memos",
    );
    // The copy a worker gets starts with the script it was cloned from.
    let mut worker = http.fork_for_worker().expect("a worker handle");
    let answer = worker.send_streaming(&request(), 1024, Duration::from_secs(1));
    assert_eq!(answer.unwrap().status, 503);
    assert_eq!(
        *recorder.0.lock().unwrap(),
        [(
            RequestPurpose::FileDownload,
            Some("memos".to_owned()),
            StatusClass::ServerError
        )]
    );
}

#[cfg(feature = "otel")]
#[test]
fn a_download_request_is_a_client_span_with_the_purpose_and_error_status_on_failure() {
    use opentelemetry::global::BoxedTracer;
    use opentelemetry::trace::{SpanKind, Status, TraceContextExt, Tracer, TracerProvider};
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

    let (mut http, _) = observed(vec![Ok(200), Ok(503), Err(ExecutionError::Http)]);
    for _ in 0..3 {
        let _ = http.send_streaming(&request(), 1024, Duration::from_secs(1));
    }

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 3);
    for span in &spans {
        assert_eq!(span.name.as_ref(), "runnel.request");
        assert_eq!(span.span_kind, SpanKind::Client);
        assert_eq!(span.parent_span_id, parent.span_id());
    }
    let head = [
        KeyValue::new("runnel.stream", "memos"),
        KeyValue::new("runnel.request.purpose", "file_download"),
        KeyValue::new("http.request.method", "GET"),
    ];
    assert_eq!(spans[0].status, Status::Unset);
    assert_eq!(
        spans[0].attributes,
        [
            head.to_vec(),
            vec![KeyValue::new("http.response.status_code", 200_i64)]
        ]
        .concat()
    );
    assert_eq!(spans[1].status, Status::error(""));
    assert_eq!(
        spans[1].attributes,
        [
            head.to_vec(),
            vec![KeyValue::new("http.response.status_code", 503_i64)]
        ]
        .concat()
    );
    // No answer came: an error span with no status code.
    assert_eq!(spans[2].status, Status::error(""));
    assert_eq!(spans[2].attributes, head.to_vec());
    // The URL, the headers and the token are in no attribute.
    let dump = format!(
        "{:?}",
        spans.iter().map(|s| &s.attributes).collect::<Vec<_>>()
    );
    for private in [
        "canary-path",
        "canary-signature",
        "canary-token",
        "files.example",
    ] {
        assert!(!dump.contains(private));
    }
}
