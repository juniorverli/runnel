use super::*;
use crate::commands::serve::routes::{Service, probe_reply};
use crate::commands::serve::server::ServerLimits;
use crate::commands::serve::tests::test_serve_args;
use crate::commands::serve::{RunRunner, ServeArgs};
use runnel_core::commit::{CasResult, CommitControlPort, CommitError, VersionedObject};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A reference that looks like a secret's name: it must never reach an answer.
const SECRET_LOOKING_REFERENCE: &str = "projects/p/secrets/hunter2-api-key/versions/7";

/// A clock the test moves.
#[derive(Clone)]
struct FakeClock {
    origin: Instant,
    elapsed: Arc<Mutex<Duration>>,
}

impl FakeClock {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            elapsed: Arc::new(Mutex::new(Duration::ZERO)),
        }
    }

    fn advance(&self, by: Duration) {
        *self.elapsed.lock().unwrap() += by;
    }
}

impl ReadinessClock for FakeClock {
    fn now(&self) -> Instant {
        self.origin + *self.elapsed.lock().unwrap()
    }
}

/// Probes that answer what the test says and count how often they are asked.
#[derive(Clone)]
struct CountedProbes {
    configuration: bool,
    secrets: bool,
    control_store: bool,
    calls: Arc<AtomicUsize>,
    timeouts: Arc<Mutex<Vec<Duration>>>,
}

impl CountedProbes {
    fn new(configuration: bool, secrets: bool, control_store: bool) -> Self {
        Self {
            configuration,
            secrets,
            control_store,
            calls: Arc::new(AtomicUsize::new(0)),
            timeouts: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn all_ok() -> Self {
        Self::new(true, true, true)
    }
}

impl ReadinessProbes for CountedProbes {
    fn configuration(&self) -> bool {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.configuration
    }
    fn secrets(&self, timeout: Duration) -> bool {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.timeouts.lock().unwrap().push(timeout);
        self.secrets
    }
    fn control_store(&self, timeout: Duration) -> bool {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.timeouts.lock().unwrap().push(timeout);
        self.control_store
    }
}

fn readiness_with(probes: &CountedProbes, clock: &FakeClock) -> Readiness {
    Readiness::new(
        Box::new(probes.clone()),
        Box::new(clock.clone()),
        READINESS_CACHE_TTL,
    )
}

/// A service that answers probes with `readiness`, without a socket.
fn service_with(readiness: Readiness, stopping: bool) -> Arc<Service> {
    let runner: Arc<RunRunner> = Arc::new(|_, _| panic!("no run may start"));
    Arc::new(Service::new(
        Arc::new(test_serve_args()),
        runner,
        Arc::new(AtomicBool::new(stopping)),
        Arc::new(readiness),
        ServerLimits::default(),
    ))
}

/// `GET path` answered by the handler directly: status and body text.
fn answer(service: &Arc<Service>, path: &str) -> (u16, String) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let reply = runtime.block_on(probe_reply(service, path));
    let (status, body) = reply.parts();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[test]
fn readiness_reports_each_required_check() {
    let clock = FakeClock::new();
    let probes = CountedProbes::all_ok();
    let service = service_with(readiness_with(&probes, &clock), false);
    let (status, body) = answer(&service, "/readyz");
    assert_eq!(status, 200);
    assert_eq!(
        body,
        r#"{"ready":true,"checks":{"configuration":"ok","secrets":"ok","control_store":"ok"}}"#
    );
}

#[test]
fn every_failing_check_is_named_with_a_503() {
    let cases = [
        (
            CountedProbes::new(false, true, true),
            r#"{"ready":false,"checks":{"configuration":"fail","secrets":"ok","control_store":"ok"}}"#,
        ),
        (
            CountedProbes::new(true, false, true),
            r#"{"ready":false,"checks":{"configuration":"ok","secrets":"fail","control_store":"ok"}}"#,
        ),
        (
            CountedProbes::new(true, true, false),
            r#"{"ready":false,"checks":{"configuration":"ok","secrets":"ok","control_store":"fail"}}"#,
        ),
        (
            CountedProbes::new(false, false, false),
            r#"{"ready":false,"checks":{"configuration":"fail","secrets":"fail","control_store":"fail"}}"#,
        ),
    ];
    for (probes, expected) in cases {
        let service = service_with(readiness_with(&probes, &FakeClock::new()), false);
        let (status, body) = answer(&service, "/readyz");
        assert_eq!(status, 503, "{expected}");
        assert_eq!(body, expected);
        // The answer is JSON, and one check failing does not stop the others from running.
        assert!(serde_json::from_str::<serde_json::Value>(&body).is_ok());
        assert_eq!(probes.calls.load(Ordering::SeqCst), 3);
    }
}

#[test]
fn backend_checks_are_bounded_to_two_seconds() {
    let clock = FakeClock::new();
    let probes = CountedProbes::all_ok();
    readiness_with(&probes, &clock).report();
    assert_eq!(
        *probes.timeouts.lock().unwrap(),
        vec![Duration::from_secs(2), Duration::from_secs(2)]
    );
}

#[test]
fn an_answer_is_cached_for_five_seconds_by_the_clock() {
    let clock = FakeClock::new();
    let probes = CountedProbes::all_ok();
    let readiness = readiness_with(&probes, &clock);
    assert!(readiness.report().ready());
    assert_eq!(probes.calls.load(Ordering::SeqCst), 3);
    // A probe storm inside the window reaches no backend.
    for _ in 0..100 {
        clock.advance(Duration::from_millis(49));
        assert!(readiness.report().ready());
    }
    // 4.9 s after the check.
    assert_eq!(probes.calls.load(Ordering::SeqCst), 3);
    clock.advance(Duration::from_millis(99));
    assert_eq!(probes.calls.load(Ordering::SeqCst), 3);
    // Five seconds after the check, the backends are asked again.
    clock.advance(Duration::from_millis(1));
    assert!(readiness.report().ready());
    assert_eq!(probes.calls.load(Ordering::SeqCst), 6);
    assert_eq!(READINESS_CACHE_TTL, Duration::from_secs(5));
}

#[test]
fn a_failure_is_cached_too_and_recovers_after_the_window() {
    let clock = FakeClock::new();
    let healthy = Arc::new(AtomicBool::new(false));
    struct Switch(Arc<AtomicBool>, Arc<AtomicUsize>);
    impl ReadinessProbes for Switch {
        fn configuration(&self) -> bool {
            self.1.fetch_add(1, Ordering::SeqCst);
            true
        }
        fn secrets(&self, _: Duration) -> bool {
            true
        }
        fn control_store(&self, _: Duration) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }
    let checks = Arc::new(AtomicUsize::new(0));
    let readiness = Readiness::new(
        Box::new(Switch(Arc::clone(&healthy), Arc::clone(&checks))),
        Box::new(clock.clone()),
        READINESS_CACHE_TTL,
    );
    assert!(!readiness.report().ready());
    // The store recovers, but the answer stands for five seconds.
    healthy.store(true, Ordering::SeqCst);
    clock.advance(Duration::from_secs(4));
    assert!(!readiness.report().ready());
    assert_eq!(checks.load(Ordering::SeqCst), 1);
    clock.advance(Duration::from_secs(1));
    assert!(readiness.report().ready());
    assert_eq!(checks.load(Ordering::SeqCst), 2);
}

#[test]
fn healthz_is_liveness_only_and_never_asks_a_backend() {
    let probes = CountedProbes::new(false, false, false);
    let service = service_with(readiness_with(&probes, &FakeClock::new()), false);
    assert_eq!(
        answer(&service, "/healthz"),
        (200, r#"{"status":"ok"}"#.to_owned())
    );
    assert_eq!(probes.calls.load(Ordering::SeqCst), 0);
    // Also while the service is stopping.
    let stopping = service_with(readiness_with(&probes, &FakeClock::new()), true);
    assert_eq!(answer(&stopping, "/healthz").0, 200);
    assert_eq!(probes.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn a_stopping_service_is_not_ready_without_asking_a_backend() {
    let probes = CountedProbes::all_ok();
    let service = service_with(readiness_with(&probes, &FakeClock::new()), true);
    assert_eq!(
        answer(&service, "/readyz"),
        (503, r#"{"code":"shutting_down"}"#.to_owned())
    );
    assert_eq!(probes.calls.load(Ordering::SeqCst), 0);
}

/// A secret backend that records what it is asked and never holds a value.
struct FakeSecrets {
    unusable: Vec<String>,
    asked: Arc<Mutex<Vec<(String, Duration)>>>,
}

impl SecretProbe for FakeSecrets {
    fn check(&mut self, reference: &str, timeout: Duration) -> Result<(), CheckFailed> {
        self.asked
            .lock()
            .unwrap()
            .push((reference.to_owned(), timeout));
        if self.unusable.iter().any(|bad| bad == reference) {
            Err(CheckFailed)
        } else {
            Ok(())
        }
    }
}

/// A control store that answers one read as the test says.
struct FakeControl {
    answer: Result<(), CheckFailed>,
    read: Arc<Mutex<Vec<(String, Duration)>>>,
}

impl ControlProbe for FakeControl {
    fn read(&mut self, path: &str, timeout: Duration) -> Result<(), CheckFailed> {
        self.read.lock().unwrap().push((path.to_owned(), timeout));
        match self.answer {
            Ok(()) => Ok(()),
            Err(CheckFailed) => Err(CheckFailed),
        }
    }
}

type Asked = Arc<Mutex<Vec<(String, Duration)>>>;

fn live_probes(
    references: &[&str],
    unusable: &[&str],
    control: Result<(), CheckFailed>,
    configuration: bool,
) -> (LiveProbes<FakeSecrets, FakeControl>, Asked, Asked) {
    let asked: Asked = Arc::default();
    let read: Asked = Arc::default();
    let probes = LiveProbes::new(
        Box::new(move || configuration),
        references.iter().map(|r| (*r).to_owned()).collect(),
        FakeSecrets {
            unusable: unusable.iter().map(|r| (*r).to_owned()).collect(),
            asked: Arc::clone(&asked),
        },
        FakeControl {
            answer: control,
            read: Arc::clone(&read),
        },
        "orders",
    );
    (probes, asked, read)
}

#[test]
fn every_declared_secret_reference_is_checked_within_the_bound() {
    let (probes, asked, _) = live_probes(
        &[
            "projects/p/secrets/a/versions/1",
            "projects/p/secrets/b/versions/latest",
        ],
        &[],
        Ok(()),
        true,
    );
    assert!(probes.secrets(READINESS_BACKEND_TIMEOUT));
    let asked = asked.lock().unwrap();
    assert_eq!(
        *asked,
        vec![
            (
                "projects/p/secrets/a/versions/1".to_owned(),
                Duration::from_secs(2)
            ),
            (
                "projects/p/secrets/b/versions/latest".to_owned(),
                Duration::from_secs(2)
            ),
        ]
    );
}

#[test]
fn one_unusable_secret_reference_fails_the_secrets_check() {
    let (probes, _, _) = live_probes(
        &[
            "projects/p/secrets/a/versions/1",
            "projects/p/secrets/b/versions/1",
        ],
        &["projects/p/secrets/b/versions/1"],
        Ok(()),
        true,
    );
    assert!(!probes.secrets(READINESS_BACKEND_TIMEOUT));
}

#[test]
fn a_connection_without_secret_references_passes_the_secrets_check() {
    let (probes, asked, _) = live_probes(&[], &[], Ok(()), true);
    assert!(probes.secrets(READINESS_BACKEND_TIMEOUT));
    assert!(asked.lock().unwrap().is_empty());
}

#[test]
fn the_control_store_is_read_at_the_commit_pointer_path_with_the_bound() {
    let (probes, _, read) = live_probes(&[], &[], Ok(()), true);
    assert!(probes.control_store(READINESS_BACKEND_TIMEOUT));
    assert_eq!(
        *read.lock().unwrap(),
        vec![(
            "connections/orders/commit-pointer.json".to_owned(),
            Duration::from_secs(2)
        )]
    );
    assert_eq!(
        read.lock().unwrap()[0].0,
        runnel_core::commit::pointer_path("orders")
    );
}

#[test]
fn a_control_store_error_is_not_ready() {
    let (probes, _, _) = live_probes(&[], &[], Err(CheckFailed), true);
    assert!(!probes.control_store(READINESS_BACKEND_TIMEOUT));
}

#[test]
fn the_configuration_check_follows_the_configuration_closure() {
    let (ok, _, _) = live_probes(&[], &[], Ok(()), true);
    let (bad, _, _) = live_probes(&[], &[], Ok(()), false);
    assert!(ok.configuration());
    assert!(!bad.configuration());
}

#[test]
fn no_secret_reference_or_value_appears_in_a_failing_answer() {
    let (probes, _, _) = live_probes(
        &[SECRET_LOOKING_REFERENCE],
        &[SECRET_LOOKING_REFERENCE],
        Err(CheckFailed),
        false,
    );
    let service = service_with(
        Readiness::new(
            Box::new(probes),
            Box::new(FakeClock::new()),
            READINESS_CACHE_TTL,
        ),
        false,
    );
    let (status, body) = answer(&service, "/readyz");
    assert_eq!(status, 503);
    assert_eq!(
        body,
        r#"{"ready":false,"checks":{"configuration":"fail","secrets":"fail","control_store":"fail"}}"#
    );
    assert!(!body.contains("hunter2"), "{body}");
    assert!(!body.contains("projects/"), "{body}");
}

#[test]
fn the_readiness_module_writes_no_log_and_no_text_of_its_own() {
    // Source of the module, without its test include.
    let source = include_str!("../../../../src/commands/serve/readiness.rs");
    let code = source.split("#[cfg(test)]").next().unwrap();
    for forbidden in ["log::", "eprintln!", "println!", "dbg!", "tracing::"] {
        assert!(!code.contains(forbidden), "readiness.rs uses {forbidden}");
    }
}

/// A commit control store whose reads answer as the test says.
struct FakeStore(Result<Option<VersionedObject>, CommitError>);

impl CommitControlPort for FakeStore {
    fn read(
        &mut self,
        _path: &str,
        _timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.0.clone()
    }
    fn create_immutable(
        &mut self,
        _path: &str,
        _bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, CommitError> {
        unreachable!("readiness never writes")
    }
    fn compare_and_swap(
        &mut self,
        _path: &str,
        _expected_generation: Option<u64>,
        _bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        unreachable!("readiness never writes")
    }
}

#[test]
fn a_pointer_that_exists_or_is_absent_is_ready_and_a_store_error_is_not() {
    let timeout = READINESS_BACKEND_TIMEOUT;
    let path = runnel_core::commit::pointer_path("orders");
    let present = VersionedObject {
        bytes: b"{}".to_vec(),
        generation: 3,
    };
    assert_eq!(
        read_pointer(&mut FakeStore(Ok(Some(present))), &path, timeout),
        Ok(())
    );
    assert_eq!(
        read_pointer(&mut FakeStore(Ok(None)), &path, timeout),
        Ok(())
    );
    assert_eq!(
        read_pointer(
            &mut FakeStore(Err(CommitError::StoreFailure)),
            &path,
            timeout
        ),
        Err(CheckFailed)
    );
}

#[cfg(feature = "localfs")]
#[test]
fn a_local_directory_store_with_no_pointer_is_ready() {
    let directory = std::env::temp_dir().join(format!("runnel-readiness-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let path = runnel_core::commit::pointer_path("orders");
    let mut store = ControlStore::new(Some(ControlTarget::Directory(directory.clone())));
    assert_eq!(store.read(&path, READINESS_BACKEND_TIMEOUT), Ok(()));
    // A store that cannot be opened is not ready.
    let mut relative = ControlStore::new(Some(ControlTarget::Directory("relative".into())));
    assert_eq!(
        relative.read(&path, READINESS_BACKEND_TIMEOUT),
        Err(CheckFailed)
    );
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn a_configuration_that_names_no_control_store_is_never_ready() {
    let mut store = ControlStore::new(None);
    assert_eq!(
        store.read("any", READINESS_BACKEND_TIMEOUT),
        Err(CheckFailed)
    );
}

#[test]
fn the_configuration_check_fails_for_files_that_are_not_there() {
    let args = Arc::new(ServeArgs {
        serve_project: None,
        connection: Some("/nonexistent/connection.yaml".into()),
        ..test_serve_args()
    });
    assert!(!configuration_check(args)());
}
