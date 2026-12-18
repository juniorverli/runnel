//! A loopback receiver for the shipped binaries' OTLP integration tests.
use opentelemetry_proto::tonic::{
    collector::{
        logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest,
        trace::v1::ExportTraceServiceRequest,
    },
    common::v1::{AnyValue, KeyValue, any_value::Value},
    metrics::v1::{metric::Data, number_data_point::Value as Number},
    trace::v1::Span,
};
use prost::Message;
use std::{
    io::Write,
    process::{Command, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

type Requests = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

pub struct Receiver {
    endpoint: String,
    requests: Requests,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Receiver {
    pub fn start() -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", server.server_addr());
        let requests = Requests::default();
        let stop = Arc::new(AtomicBool::new(false));
        let worker = {
            let requests = requests.clone();
            let stop = stop.clone();
            thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    if let Some(mut request) =
                        server.recv_timeout(Duration::from_millis(50)).unwrap()
                    {
                        let uri = request.url().to_owned();
                        let mut data = Vec::new();
                        request.as_reader().read_to_end(&mut data).unwrap();
                        requests.lock().unwrap().push((uri, data));
                        request.respond(tiny_http::Response::empty(200)).unwrap();
                    }
                }
            })
        };
        Self {
            endpoint,
            requests,
            stop,
            thread: Some(worker),
        }
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// All three signals arrived for `service`; returns its span named `span_name`.
    pub fn assert_signals(&self, service: &str, span_name: &str) -> Span {
        self.collect(service, span_name, true)
    }

    /// Only the span: a process that logs nothing at its level (a quiet child) has no log records.
    #[allow(dead_code)]
    pub fn assert_span(&self, service: &str, span_name: &str) -> Span {
        self.collect(service, span_name, false)
    }

    /// Every exported log record, decoded and written out as text, to look for a value that must
    /// not have left the process.
    #[allow(dead_code)]
    pub fn log_text(&self) -> String {
        let requests = self.requests.lock().unwrap();
        requests
            .iter()
            .filter(|(path, _)| path == "/v1/logs")
            .map(|(_, body)| {
                format!(
                    "{:?}",
                    ExportLogsServiceRequest::decode(body.as_slice()).unwrap()
                )
            })
            .collect()
    }

    /// The body of every exported log record that is a structured event, as JSON.
    #[allow(dead_code)]
    pub fn log_events(&self) -> Vec<serde_json::Value> {
        let requests = self.requests.lock().unwrap();
        requests
            .iter()
            .filter(|(path, _)| path == "/v1/logs")
            .flat_map(|(_, body)| {
                ExportLogsServiceRequest::decode(body.as_slice())
                    .unwrap()
                    .resource_logs
            })
            .flat_map(|resource| resource.scope_logs)
            .flat_map(|scope| scope.log_records)
            .filter_map(|record| record.body)
            .map(|body| json(&body))
            .collect()
    }

    /// The name of every metric exported for `service`, in any request, each once and sorted.
    #[allow(dead_code)]
    pub fn metric_names(&self, service: &str) -> Vec<String> {
        let requests = self.requests.lock().unwrap();
        let mut names: Vec<String> = requests
            .iter()
            .filter(|(path, _)| path == "/v1/metrics")
            .flat_map(|(_, body)| {
                ExportMetricsServiceRequest::decode(body.as_slice())
                    .unwrap()
                    .resource_metrics
            })
            .filter(|signal| {
                signal
                    .resource
                    .as_ref()
                    .is_some_and(|r| service_matches(&r.attributes, service))
            })
            .flat_map(|signal| signal.scope_metrics)
            .flat_map(|scope| scope.metrics)
            .map(|metric| metric.name)
            .collect();
        names.sort();
        names.dedup();
        names
    }

    /// The value of the counter `name` exported for `service`, over the data points that carry
    /// `label` (a key and a string value) when it is given, and 0 when it was never exported. A
    /// request holds the counter as the process saw it, so the greatest total of any one request is
    /// the answer: it holds for a cumulative counter exported again and for one exported once.
    #[allow(dead_code)]
    pub fn metric_total(&self, service: &str, name: &str, label: Option<(&str, &str)>) -> i64 {
        let requests = self.requests.lock().unwrap();
        requests
            .iter()
            .filter(|(path, _)| path == "/v1/metrics")
            .map(|(_, body)| {
                ExportMetricsServiceRequest::decode(body.as_slice())
                    .unwrap()
                    .resource_metrics
                    .into_iter()
                    .filter(|signal| {
                        signal
                            .resource
                            .as_ref()
                            .is_some_and(|r| service_matches(&r.attributes, service))
                    })
                    .flat_map(|signal| signal.scope_metrics)
                    .flat_map(|scope| scope.metrics)
                    .filter(|metric| metric.name == name)
                    .filter_map(|metric| match metric.data {
                        Some(Data::Sum(sum)) => Some(sum.data_points),
                        _ => None,
                    })
                    .flatten()
                    .filter(|point| {
                        label.is_none_or(|(key, wanted)| {
                            point.attributes.iter().any(|entry| {
                                entry.key == key
                                    && matches!(
                                        entry.value.as_ref().and_then(|value| value.value.as_ref()),
                                        Some(Value::StringValue(text)) if text == wanted
                                    )
                            })
                        })
                    })
                    .map(|point| match point.value {
                        Some(Number::AsInt(number)) => number,
                        Some(Number::AsDouble(number)) => number as i64,
                        None => 0,
                    })
                    .sum::<i64>()
            })
            .max()
            .unwrap_or(0)
    }

    /// The name of every span exported for `service`, each once and sorted.
    #[allow(dead_code)]
    pub fn span_names(&self, service: &str) -> Vec<String> {
        let requests = self.requests.lock().unwrap();
        let mut names: Vec<String> = requests
            .iter()
            .filter(|(path, _)| path == "/v1/traces")
            .flat_map(|(_, body)| {
                ExportTraceServiceRequest::decode(body.as_slice())
                    .unwrap()
                    .resource_spans
            })
            .filter(|signal| {
                signal
                    .resource
                    .as_ref()
                    .is_some_and(|r| service_matches(&r.attributes, service))
            })
            .flat_map(|signal| signal.scope_spans)
            .flat_map(|scope| scope.spans)
            .map(|span| span.name)
            .collect();
        names.sort();
        names.dedup();
        names
    }

    fn collect(&self, service: &str, span_name: &str, all_signals: bool) -> Span {
        let requests = self.requests.lock().unwrap();
        let mut spans = Vec::new();
        let mut metrics = 0;
        let mut logs = 0;
        for (path, body) in requests.iter() {
            match path.as_str() {
                "/v1/traces" => {
                    for signal in ExportTraceServiceRequest::decode(body.as_slice())
                        .unwrap()
                        .resource_spans
                    {
                        if signal
                            .resource
                            .is_some_and(|r| service_matches(&r.attributes, service))
                        {
                            spans.extend(
                                signal.scope_spans.into_iter().flat_map(|scope| scope.spans),
                            );
                        }
                    }
                }
                "/v1/metrics" => {
                    for signal in ExportMetricsServiceRequest::decode(body.as_slice())
                        .unwrap()
                        .resource_metrics
                    {
                        if signal
                            .resource
                            .is_some_and(|r| service_matches(&r.attributes, service))
                        {
                            metrics += signal
                                .scope_metrics
                                .iter()
                                .map(|scope| scope.metrics.len())
                                .sum::<usize>();
                        }
                    }
                }
                "/v1/logs" => {
                    for signal in ExportLogsServiceRequest::decode(body.as_slice())
                        .unwrap()
                        .resource_logs
                    {
                        if signal
                            .resource
                            .is_some_and(|r| service_matches(&r.attributes, service))
                        {
                            logs += signal
                                .scope_logs
                                .iter()
                                .map(|scope| scope.log_records.len())
                                .sum::<usize>();
                        }
                    }
                }
                _ => panic!("unexpected OTLP path {path}"),
            }
        }
        let received: Vec<_> = requests
            .iter()
            .map(|(path, body)| format!("{path}:{}", body.len()))
            .collect();
        if all_signals {
            assert!(
                metrics > 0,
                "missing metrics for {service}; received {received:?}"
            );
            assert!(
                logs > 0,
                "missing logs for {service}; received {received:?}"
            );
        }
        spans
            .into_iter()
            .find(|span| span.name == span_name)
            .unwrap_or_else(|| panic!("missing span {span_name} for {service}"))
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.thread.take().unwrap().join().unwrap();
    }
}

fn json(value: &AnyValue) -> serde_json::Value {
    match value.value.as_ref() {
        Some(Value::StringValue(text)) => text.clone().into(),
        Some(Value::BoolValue(flag)) => (*flag).into(),
        Some(Value::IntValue(number)) => (*number).into(),
        Some(Value::DoubleValue(number)) => (*number).into(),
        Some(Value::ArrayValue(array)) => array.values.iter().map(json).collect(),
        Some(Value::KvlistValue(list)) => list
            .values
            .iter()
            .map(|entry| {
                (
                    entry.key.clone(),
                    entry.value.as_ref().map_or(serde_json::Value::Null, json),
                )
            })
            .collect::<serde_json::Map<_, _>>()
            .into(),
        _ => serde_json::Value::Null,
    }
}

fn service_matches(attributes: &[KeyValue], service: &str) -> bool {
    attributes.iter().any(|entry| {
        entry.key == "service.name"
            && matches!(entry.value.as_ref().and_then(|value| value.value.as_ref()),
                Some(Value::StringValue(name)) if name == service)
    })
}

pub fn clean_environment(command: &mut Command) {
    command.env_clear();
    for key in [
        "PATH",
        "SystemRoot",
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
        "DYLD_FALLBACK_LIBRARY_PATH",
    ] {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
}

pub fn without_endpoint(command: &mut Command, input: &[u8]) -> Output {
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    command.env(
        "HTTP_PROXY",
        format!("http://{}", proxy.local_addr().unwrap()),
    );
    let result = run(command, input);
    assert_eq!(
        proxy.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert!(!String::from_utf8_lossy(&result.stderr).contains("runnel_telemetry_"));
    result
}

pub fn run(command: &mut Command, input: &[u8]) -> Output {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start binary");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input)
        .expect("write fixture input");
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let stdout = thread::spawn(move || std::io::read_to_string(stdout).unwrap());
    let stderr = thread::spawn(move || std::io::read_to_string(stderr).unwrap());
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("binary took more than 20 seconds");
        }
        thread::sleep(Duration::from_millis(20));
    };
    Output {
        status,
        stdout: stdout.join().unwrap().into_bytes(),
        stderr: stderr.join().unwrap().into_bytes(),
    }
}
