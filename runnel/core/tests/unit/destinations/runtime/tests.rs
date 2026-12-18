use crate::fixture_pipeline;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use serde_json::json;

use super::*;
use crate::execution::{HttpMethod, NeverCancelled, SystemClock};

const CUSTOM: HttpTransportOptions = HttpTransportOptions {
    connect_timeout: Some(Duration::from_secs(1)),
    read_timeout: None,
    tcp_keepalive: None,
    total_timeout: None,
};

fn request() -> HttpRequest {
    HttpRequest {
        url: "https://example.invalid/".into(),
        method: HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: HttpTransportOptions::default(),
    }
}

fn response() -> HttpResponse {
    HttpResponse {
        status: 200,
        headers: BTreeMap::new(),
        body: b"{}".to_vec(),
    }
}

/// Overrides every method of the port, so forwarding is observable.
struct StreamingHttp {
    sends: Arc<AtomicUsize>,
    streamed: Arc<AtomicUsize>,
}

impl HttpPort for StreamingHttp {
    fn supports_transport_options(&self, _options: &HttpTransportOptions) -> bool {
        false
    }

    fn send(
        &mut self,
        _request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.sends.fetch_add(1, SeqCst);
        Ok(response())
    }

    fn send_streaming(
        &mut self,
        _request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        self.streamed.fetch_add(1, SeqCst);
        Ok(HttpStreamResponse::buffered(response()))
    }

    fn streams_bodies(&self) -> bool {
        true
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(Forked))
    }
}

struct Forked;

impl HttpPort for Forked {
    fn send(
        &mut self,
        _request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Ok(response())
    }
}

/// Implements only `send`, so every other method keeps its default.
#[derive(Default)]
struct PlainHttp {
    sends: usize,
}

impl HttpPort for PlainHttp {
    fn send(
        &mut self,
        _request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.sends += 1;
        Ok(response())
    }
}

/// Implements only `access`, so `writer` keeps its default.
struct ReadOnlySecrets;

impl SecretBackend for ReadOnlySecrets {
    fn access(
        &mut self,
        resource: &str,
        _timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: "1".into(),
            value: resource.into(),
        })
    }
}

/// Provides a writer that numbers the versions it adds.
#[derive(Default)]
struct WritableSecrets {
    added: usize,
}

impl SecretBackend for WritableSecrets {
    fn access(
        &mut self,
        resource: &str,
        _timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: "1".into(),
            value: resource.into(),
        })
    }

    fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
        Some(self)
    }
}

impl SecretWritePort for WritableSecrets {
    fn add_version(
        &mut self,
        secret: &str,
        _value: &str,
        _timeout: Duration,
    ) -> Result<String, ExecutionError> {
        self.added += 1;
        Ok(format!("{secret}/versions/{}", self.added + 1))
    }
}

/// Forks a worker clock, so the forwarded `fork_for_worker` is observable.
struct ForkingClock;

impl Clock for ForkingClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }

    fn elapsed(&self) -> Duration {
        Duration::from_secs(3)
    }

    fn sleep(&mut self, _duration: Duration) {}

    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        Some(Box::new(ForkingClock))
    }
}

struct ForkingCancellation;

impl CancellationPort for ForkingCancellation {
    fn is_cancelled(&self) -> bool {
        true
    }

    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        Some(Box::new(ForkingCancellation))
    }
}

#[test]
fn dyn_http_forwards_every_port_method() {
    let sends = Arc::new(AtomicUsize::new(0));
    let streamed = Arc::new(AtomicUsize::new(0));
    let mut inner = StreamingHttp {
        sends: sends.clone(),
        streamed: streamed.clone(),
    };
    let mut wrapped = DynHttp(&mut inner);
    assert!(wrapped.streams_bodies());
    // The port default would accept the default options and refuse CUSTOM.
    assert!(!wrapped.supports_transport_options(&HttpTransportOptions::default()));
    assert!(!wrapped.supports_transport_options(&CUSTOM));
    assert!(wrapped.fork_for_worker().is_some());
    assert!(
        wrapped
            .send_streaming(&request(), 1024, Duration::from_secs(1))
            .is_ok()
    );
    assert_eq!(streamed.load(SeqCst), 1);
    assert_eq!(
        sends.load(SeqCst),
        0,
        "streaming is not buffered through send"
    );
    assert!(
        wrapped
            .send(&request(), 1024, Duration::from_secs(1))
            .is_ok()
    );
    assert_eq!(sends.load(SeqCst), 1);
}

#[test]
fn dyn_http_keeps_the_defaults_of_a_plain_transport() {
    let mut plain = PlainHttp::default();
    {
        let mut wrapped = DynHttp(&mut plain);
        assert!(!wrapped.streams_bodies());
        assert!(wrapped.supports_transport_options(&HttpTransportOptions::default()));
        assert!(!wrapped.supports_transport_options(&CUSTOM));
        assert!(wrapped.fork_for_worker().is_none());
        let streamed = wrapped.send_streaming(&request(), 1024, Duration::from_secs(1));
        assert_eq!(streamed.map(|stream| stream.status).ok(), Some(200));
    }
    assert_eq!(
        plain.sends, 1,
        "the default streaming call buffers through send"
    );
}

/// Overrides `install_client_identity`, so forwarding is observable.
#[derive(Default)]
struct IdentityHttp {
    installed: Vec<Vec<u8>>,
}

impl HttpPort for IdentityHttp {
    fn send(
        &mut self,
        _request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Ok(response())
    }

    fn install_client_identity(&mut self, pem: &[u8]) -> Result<(), ExecutionError> {
        self.installed.push(pem.to_vec());
        Ok(())
    }
}

#[test]
fn dyn_http_forwards_the_client_identity_install() {
    let mut presenting = IdentityHttp::default();
    DynHttp(&mut presenting)
        .install_client_identity(b"pem")
        .expect("the wrapped transport presents the identity");
    assert_eq!(presenting.installed, vec![b"pem".to_vec()]);

    // A transport that keeps the default still refuses through the wrapper.
    let mut plain = PlainHttp::default();
    assert_eq!(
        DynHttp(&mut plain).install_client_identity(b"pem"),
        Err(ExecutionError::Unsupported)
    );
}

#[test]
fn dyn_secrets_forwards_access_and_writer() {
    let mut writable = WritableSecrets::default();
    let mut wrapped = DynSecrets(&mut writable);
    let value = wrapped
        .access("projects/p/secrets/s", Duration::from_secs(1))
        .ok()
        .map(|value| value.value);
    assert_eq!(value.as_deref(), Some("projects/p/secrets/s"));
    let writer = wrapped.writer().expect("the inner writer is forwarded");
    let version = writer
        .add_version("projects/p/secrets/s", "v", Duration::from_secs(1))
        .ok();
    assert_eq!(version.as_deref(), Some("projects/p/secrets/s/versions/2"));
    let mut read_only = ReadOnlySecrets;
    assert!(DynSecrets(&mut read_only).writer().is_none());
}

#[test]
fn dyn_clock_forwards_its_reads_and_fork_for_worker() {
    let mut clock = ForkingClock;
    let mut wrapped = DynClock(&mut clock);
    assert_eq!(wrapped.elapsed(), Duration::from_secs(3));
    wrapped.sleep(Duration::ZERO);
    let _ = wrapped.now();
    assert!(wrapped.fork_for_worker().is_some());
}

#[test]
fn dyn_cancellation_forwards_is_cancelled_and_fork_for_worker() {
    let cancellation = ForkingCancellation;
    let wrapped = DynCancellation(&cancellation);
    assert!(wrapped.is_cancelled());
    assert!(wrapped.fork_for_worker().is_some());
}

/// Overrides every defaulted method and answers each with a distinct value.
struct Recording {
    code: &'static str,
}

impl Recording {
    fn new(code: &'static str) -> Arc<Self> {
        Arc::new(Self { code })
    }
}

impl DestinationRuntime for Recording {
    fn local_control(&self) -> LocalControl {
        LocalControl::Required
    }

    fn validate_control_database(&self, _path: &Path) -> Result<(), &'static str> {
        Err("control-database-rejected")
    }

    fn prepare(
        &self,
        _invocation: PrepareInvocation<'_>,
    ) -> Result<Option<Prepared>, &'static str> {
        Ok(Some(Box::new(7_u8)))
    }

    fn allows_dynamic_resolution(&self) -> bool {
        false
    }

    fn verify_loaded(
        &self,
        _loaded: &ValidatedConfiguration,
        _prepared: Option<&Prepared>,
    ) -> Result<(), &'static str> {
        Err("verify-rejected")
    }

    fn run(&self, _invocation: RunInvocation<'_>, prepared: Option<&Prepared>) -> RunResult {
        let carried = prepared.and_then(|state| state.downcast_ref::<u8>()) == Some(&7);
        Err(RunFailure::Execution(if carried {
            self.code
        } else {
            "prepared-state-missing"
        }))
    }

    fn control_bucket(&self, configured: Option<String>) -> Result<Option<String>, &'static str> {
        Ok(configured.map(|bucket| format!("{bucket}-control")))
    }

    fn describe_outputs(&self, _manifest: &RunManifest) -> RunOutputs {
        RunOutputs {
            lines: vec!["described".to_owned()],
            json: vec![("kind", json!("recording"))],
        }
    }

    fn manifest_uri(
        &self,
        destination_bucket: &str,
        pipeline_id: &str,
        run_id: &str,
    ) -> Option<String> {
        Some(format!("{destination_bucket}/{pipeline_id}/{run_id}"))
    }

    fn control_database_path(&self, _loaded: &ValidatedConfiguration) -> Option<PathBuf> {
        Some(PathBuf::from("control.db"))
    }

    fn validate_document(&self, _destination: &Value) -> Result<(), &'static str> {
        Err("document-rejected")
    }

    fn check(
        &self,
        _destination: &Value,
        _secrets: SecretSource<'_>,
        _timeout: Duration,
    ) -> Result<(), &'static str> {
        Err("check-rejected")
    }
}

/// Implements only the required methods, so every default applies.
struct Bare;

impl DestinationRuntime for Bare {
    fn run(&self, _invocation: RunInvocation<'_>, _prepared: Option<&Prepared>) -> RunResult {
        Err(RunFailure::Execution("bare-run"))
    }

    fn describe_outputs(&self, _manifest: &RunManifest) -> RunOutputs {
        RunOutputs {
            lines: Vec::new(),
            json: Vec::new(),
        }
    }
}

struct Ports {
    limits: Limits,
    http: PlainHttp,
    secrets: ReadOnlySecrets,
    clock: SystemClock,
    cancellation: NeverCancelled,
}

impl Ports {
    fn new() -> Self {
        Self {
            limits: Limits::default(),
            http: PlainHttp::default(),
            secrets: ReadOnlySecrets,
            clock: SystemClock::default(),
            cancellation: NeverCancelled,
        }
    }

    fn invoke<'a>(&'a mut self, loaded: &'a ValidatedConfiguration) -> RunInvocation<'a> {
        RunInvocation {
            loaded,
            run_id: "run",
            attempt_id: "attempt",
            owner: "owner",
            limits: &self.limits,
            deadline_seconds: 60,
            instance: None,
            control_bucket: "",
            control_database: None,
            http: &mut self.http,
            secrets: &mut self.secrets,
            clock: &mut self.clock,
            cancellation: &self.cancellation,
        }
    }
}

fn no_secrets() -> Result<Box<dyn SecretBackend>, &'static str> {
    Err("no secret backend in this test")
}

fn stream(name: &str) -> Value {
    json!({"name":name,"path":name,"records_path":["items"],"schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}})
}

/// A validated configuration of a registered test destination, loaded from files
/// in a directory unique to `tag`.
fn loaded(tag: &str) -> ValidatedConfiguration {
    let directory =
        std::env::temp_dir().join(format!("runnel-runtime-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let source = json!({"api_version":"runnel/v1","kind":"manifest","id":"runtime-test","version":"0.1.0","base_url":"https://example.invalid/","check":{"stream_names":["items"]},"streams":[stream("items")]});
    let pipeline = json!({"id":"test","streams":[{"name":"items","sync_mode":"full_refresh"}]});
    let destination = json!({"type":"gcs","bucket":"runnel-test-bucket","format":"avro","write_mode":"overwrite","schema":{"type":"object","properties":{"id":{"type":"integer"}}}});
    for (name, value) in [
        ("source.json", source),
        ("pipeline.json", pipeline),
        ("destination.json", destination),
    ] {
        std::fs::write(directory.join(name), serde_json::to_vec(&value).unwrap()).unwrap();
    }
    fixture_pipeline::load(
        &directory.join("source.json"),
        &directory.join("pipeline.json"),
        &directory.join("destination.json"),
    )
    .unwrap()
}

#[test]
fn register_runtime_accepts_each_type_once() {
    assert!(register_runtime(
        "runtime-test-once",
        Recording::new("once")
    ));
    assert!(!register_runtime(
        "runtime-test-once",
        Recording::new("again")
    ));
    assert!(runtime("runtime-test-once").is_some());
    assert!(runtime("unknown").is_none());
}

#[test]
fn registered_runtime_types_keep_registration_order() {
    assert!(register_runtime("runtime-test-order-b", Arc::new(Bare)));
    assert!(register_runtime("runtime-test-order-a", Arc::new(Bare)));
    let ours: Vec<&str> = registered_runtime_types()
        .into_iter()
        .filter(|kind| kind.starts_with("runtime-test-order"))
        .collect();
    assert_eq!(ours, ["runtime-test-order-b", "runtime-test-order-a"]);
}

#[test]
fn a_registered_runtime_runs_through_the_lookup() {
    assert!(register_runtime(
        "runtime-test-lookup",
        Recording::new("lookup-run")
    ));
    let loaded = loaded("lookup");
    let mut ports = Ports::new();
    let runtime = runtime("runtime-test-lookup").expect("registered runtime");
    let prepared = runtime
        .prepare(PrepareInvocation {
            loaded: &loaded,
            control_database: None,
            control_bucket: "",
            secrets: &mut ports.secrets,
        })
        .ok()
        .flatten();
    let result = runtime.run(ports.invoke(&loaded), prepared.as_ref());
    assert_eq!(
        result.err().map(|failure| failure.safe_code()),
        Some("lookup-run"),
        "the prepared state reaches run"
    );
}

#[test]
fn an_overriding_runtime_answers_through_the_lookup() {
    assert!(register_runtime(
        "runtime-test-overrides",
        Recording::new("override-run")
    ));
    let rt = runtime("runtime-test-overrides").expect("registered runtime");
    assert_eq!(rt.local_control(), LocalControl::Required);
    assert_eq!(
        rt.validate_control_database(Path::new("db")),
        Err("control-database-rejected")
    );
    let loaded = loaded("overrides");
    let mut ports = Ports::new();
    let prepared = rt
        .prepare(PrepareInvocation {
            loaded: &loaded,
            control_database: None,
            control_bucket: "",
            secrets: &mut ports.secrets,
        })
        .ok()
        .flatten();
    assert!(prepared.is_some());
    assert!(!rt.allows_dynamic_resolution());
    assert_eq!(rt.verify_loaded(&loaded, None), Err("verify-rejected"));
    assert_eq!(
        rt.control_bucket(Some("bucket".to_owned())),
        Ok(Some("bucket-control".to_owned()))
    );
    assert_eq!(
        rt.manifest_uri("bucket", "pipeline", "run"),
        Some("bucket/pipeline/run".to_owned())
    );
    assert_eq!(
        rt.control_database_path(&loaded),
        Some(PathBuf::from("control.db"))
    );
    assert_eq!(rt.validate_document(&json!({})), Err("document-rejected"));
    assert_eq!(
        rt.check(&json!({}), &no_secrets, Duration::from_secs(1)),
        Err("check-rejected")
    );
    let result = rt.run(ports.invoke(&loaded), prepared.as_ref());
    assert_eq!(
        result.err().map(|failure| failure.safe_code()),
        Some("override-run")
    );
}

#[test]
fn defaults_answer_as_the_port_documents_them() {
    let bare = Bare;
    let loaded = loaded("defaults");
    let mut ports = Ports::new();
    assert_eq!(bare.local_control(), LocalControl::Unsupported);
    assert_eq!(bare.validate_control_database(Path::new("db")), Ok(()));
    assert!(matches!(
        bare.prepare(PrepareInvocation {
            loaded: &loaded,
            control_database: None,
            control_bucket: "",
            secrets: &mut ports.secrets,
        }),
        Ok(None)
    ));
    assert!(bare.allows_dynamic_resolution());
    assert_eq!(bare.verify_loaded(&loaded, None), Ok(()));
    assert_eq!(bare.control_bucket(Some("bucket".to_owned())), Ok(None));
    assert_eq!(bare.manifest_uri("bucket", "pipeline", "run"), None);
    assert_eq!(bare.control_database_path(&loaded), None);
    assert_eq!(bare.validate_document(&json!({})), Ok(()));
    assert_eq!(
        bare.check(&json!({}), &no_secrets, Duration::from_secs(1)),
        Err("RNL-DESTINATION-TYPE-UNAVAILABLE")
    );
}
