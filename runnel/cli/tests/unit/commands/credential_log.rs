use super::*;
use runnel_core::file_download::AttemptResult;
use std::sync::Mutex;

/// Keeps the events the wrapper passes on, with the pipeline each carried.
#[derive(Default)]
struct Seen(Mutex<Vec<(String, FileSignal)>>);

impl RequestObserver for Seen {
    fn attempt_finished(&self, _: &str, _: StatusClass, _: Duration) {}
    fn retry_scheduled(&self, _: &str, _: RetryReason, _: RetryAttempt) {}
    fn backoff_waited(&self, _: &str, _: Duration) {}
    fn file_landing(&self, event: &FileLandingEvent<'_>) {
        self.0
            .lock()
            .unwrap()
            .push((event.pipeline_id.to_owned(), event.signal));
    }
}

/// Keeps the rotation failures the wrapper passes on.
#[derive(Default)]
struct Rotations(Mutex<Vec<(RotationStage, SecretClass)>>);

impl RequestObserver for Rotations {
    fn attempt_finished(&self, _: &str, _: StatusClass, _: Duration) {}
    fn retry_scheduled(&self, _: &str, _: RetryReason, _: RetryAttempt) {}
    fn backoff_waited(&self, _: &str, _: Duration) {}
    fn secret_rotation_failed(&self, stage: RotationStage, class: SecretClass) {
        self.0.lock().unwrap().push((stage, class));
    }
}

fn retry(key: Option<&str>) -> (FileLandingEvent<'_>, FileSignal) {
    let signal = FileSignal::Retry {
        stage: FileStage::Seal,
        class: StorageClass::RateLimited,
        attempt: 2,
        max_attempts: 4,
    };
    (
        FileLandingEvent {
            pipeline_id: "",
            stream: "memos",
            file_key: key,
            signal,
        },
        signal,
    )
}

#[test]
fn a_file_retry_line_carries_its_closed_fields_and_the_key() {
    let log = CredentialLog::new(None, "run-1", "pipeline-1");
    let (event, _) = retry(Some("c1/r1.opus"));
    let line = log.file_retry_line(&event, (FileStage::Seal, StorageClass::RateLimited), (2, 4));
    assert_eq!(line["severity"], "WARNING");
    assert_eq!(line["message"], "runnel_file_retry");
    assert_eq!(line["run_id"], "run-1");
    assert_eq!(line["pipeline_id"], "pipeline-1");
    assert_eq!(line["stream"], "memos");
    assert_eq!(line["stage"], "seal");
    assert_eq!(line["storage_class"], "rate_limited");
    assert_eq!(line["reason"], "sink_storage");
    assert_eq!(line["attempt"], 2);
    assert_eq!(line["max_attempts"], 4);
    assert_eq!(line["file_key"], "c1/r1.opus");
    // Written through the logger, the line carries `event` as a top-level key.
    assert_eq!(
        runnel_runtime::log::format_event(&line)["event"],
        "runnel_file_retry"
    );
}

#[test]
fn a_timeout_retry_names_the_deadline_reason_and_a_keyless_one_has_no_key() {
    let log = CredentialLog::new(None, "run-1", "pipeline-1");
    let (event, _) = retry(None);
    let line = log.file_retry_line(&event, (FileStage::Adopt, StorageClass::Timeout), (1, 4));
    assert_eq!(line["reason"], "sink_deadline");
    assert_eq!(line["stage"], "adopt");
    assert!(line.get("file_key").is_none());
}

#[test]
fn the_wrapper_fills_the_pipeline_in_before_the_metrics_see_the_signal() {
    let seen = Arc::new(Seen::default());
    let log = CredentialLog::new(Some(seen.clone()), "run-1", "pipeline-1");
    let attempt = FileSignal::Attempt {
        stage: FileStage::Upload,
        result: AttemptResult::Ok,
        class: None,
    };
    log.file_landing(&FileLandingEvent {
        pipeline_id: "",
        stream: "memos",
        file_key: None,
        signal: attempt,
    });
    let (event, retried) = retry(None);
    log.file_landing(&event);
    assert_eq!(
        *seen.0.lock().unwrap(),
        vec![
            ("pipeline-1".to_owned(), attempt),
            ("pipeline-1".to_owned(), retried),
        ]
    );
}

#[test]
fn a_rotation_failure_line_carries_only_its_closed_step_and_class() {
    let log = CredentialLog::new(None, "run-1", "pipeline-1");
    for (stage, severity) in [
        (RotationStage::Claim, "ERROR"),
        (RotationStage::Persist, "ERROR"),
        (RotationStage::Release, "WARNING"),
    ] {
        for class in SecretClass::ALL {
            let line = log.secret_rotation_line(stage, class);
            assert_eq!(line["severity"], severity);
            assert_eq!(line["message"], "runnel_secret_rotation_failed");
            assert_eq!(line["run_id"], "run-1");
            assert_eq!(line["pipeline_id"], "pipeline-1");
            assert_eq!(line["stage"], stage.as_str());
            assert_eq!(line["reason"], class.as_str());
            // Nothing else: no secret name, reference, version, value or error text.
            let mut keys = line
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>();
            keys.sort_unstable();
            assert_eq!(
                keys,
                [
                    "message",
                    "pipeline_id",
                    "reason",
                    "run_id",
                    "severity",
                    "stage"
                ]
            );
            // Written through the logger, every closed field is a top-level key.
            let written = runnel_runtime::log::format_event(&line);
            assert_eq!(written["event"], "runnel_secret_rotation_failed");
            assert_eq!(written["stage"], stage.as_str());
            assert_eq!(written["reason"], class.as_str());
        }
    }
}

#[test]
fn the_wrapper_passes_a_rotation_failure_on_to_the_observer_it_wraps() {
    let seen = Arc::new(Rotations::default());
    let log = CredentialLog::new(Some(seen.clone()), "run-1", "pipeline-1");
    log.secret_rotation_failed(RotationStage::Persist, SecretClass::Denied);
    assert_eq!(
        *seen.0.lock().unwrap(),
        vec![(RotationStage::Persist, SecretClass::Denied)]
    );
}
