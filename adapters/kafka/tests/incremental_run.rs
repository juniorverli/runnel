//! Whole incremental runs of the Kafka destination under a declared control location.
//!
//! A topic holds no cursor, so the cursor, the run lease and the receipt of every run live in the
//! control location of the destination document (a directory here). The brokers are a recording
//! stand-in behind the producer port, so these runs need no broker. They prove what the control
//! location gives: a second run reads from the cursor the first committed, a batch that the brokers
//! did not acknowledge moves no cursor, two runs of one pipeline cannot both produce, and a
//! pointer write that fails after the brokers acknowledged every batch leaves the cursor where it
//! was, so the retry sends the batches again (the delivery is at-least-once).

#[path = "../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;
#[path = "../../../dev/test-fixtures/src/incremental_run.rs"]
mod incremental_run;

use std::path::Path;
use std::sync::{Arc, Mutex};

use incremental_run::{
    Documents, SourceHttp, fail_next_pointer_write, failure_code, properties, record,
    register_local_control, run_attempt, succeeded,
};
use runnel_core::commit::{RunFailure, RunManifest};
use runnel_core::output_contract::RAW_ID_COLUMN;
use runnel_kafka::{
    KafkaDestinationConfig, KafkaDestinationRuntime, OutgoingMessage, ProduceFailure, TopicProducer,
};
use serde_json::{Value, json};

type RunResult = Result<(RunManifest, bool), RunFailure>;

fn destination(control: &Path) -> String {
    json!({
        "type": "kafka",
        "bootstrap_servers": ["broker.example:9092"],
        "topic": "raw-events",
        "batch_max_records": 2,
        "write_mode": "append",
        "control": {"type": "local", "path": control.to_str().unwrap()},
        "schema": {"type": "object", "properties": properties()},
    })
    .to_string()
}

/// What the brokers hold, and how they behave: a topic of one partition, so the batches of a run
/// are the consecutive pairs of its records.
/// What a test runs at the first batch sent.
type OnFirstSend = Box<dyn FnOnce() + Send>;

#[derive(Clone, Default)]
struct Topic {
    /// The record IDs of each acknowledged batch.
    batches: Arc<Mutex<Vec<Vec<String>>>>,
    /// The batch (counted from 0 over the whole test) from which the brokers acknowledge nothing.
    fail_from_batch: Arc<Mutex<Option<usize>>>,
    /// Runs once, at the first batch sent: the test's way to act while a run is publishing.
    on_first_send: Arc<Mutex<Option<OnFirstSend>>>,
}

impl Topic {
    fn ids(&self) -> Vec<Vec<String>> {
        self.batches.lock().unwrap().clone()
    }

    fn flat_ids(&self) -> Vec<String> {
        self.ids().concat()
    }

    fn count(&self) -> usize {
        self.flat_ids().len()
    }
}

struct Recording {
    topic: Topic,
}

impl TopicProducer for Recording {
    fn partitions(&mut self, _: &str) -> Result<Vec<i32>, ProduceFailure> {
        Ok(vec![0])
    }

    fn send(&mut self, _: &str, _: i32, batch: &[&OutgoingMessage]) -> Result<(), ProduceFailure> {
        let hook = self.topic.on_first_send.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        let sent = self.topic.batches.lock().unwrap().len();
        if self
            .topic
            .fail_from_batch
            .lock()
            .unwrap()
            .is_some_and(|from| sent >= from)
        {
            return Err(ProduceFailure::TimedOut);
        }
        let ids = batch
            .iter()
            .map(|message| {
                let row: Value = serde_json::from_slice(&message.value).unwrap();
                row[RAW_ID_COLUMN].as_str().unwrap().to_owned()
            })
            .collect();
        self.topic.batches.lock().unwrap().push(ids);
        Ok(())
    }
}

fn runtime(topic: &Topic) -> KafkaDestinationRuntime {
    let topic = topic.clone();
    KafkaDestinationRuntime::with_producer_factory(Arc::new(
        move |_: &KafkaDestinationConfig,
              _: Option<&str>|
              -> Result<Box<dyn TopicProducer>, ProduceFailure> {
            Ok(Box::new(Recording {
                topic: topic.clone(),
            }))
        },
    ))
}

fn setup(
    label: &str,
) -> (
    Documents,
    std::path::PathBuf,
    runnel_core::ValidatedConfiguration,
) {
    let _ = runnel_kafka::register_destination();
    register_local_control();
    let documents = Documents::new(label);
    let control = documents.directory("control");
    let loaded = documents.load(&destination(&control), true);
    (documents, control, loaded)
}

struct Run {
    result: RunResult,
    http: SourceHttp,
}

fn go(
    topic: &Topic,
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt: &str,
    start: i64,
    records: Vec<Value>,
) -> Run {
    // The brokers speak no HTTP: a request that reaches the answer is a defect.
    let mut http = SourceHttp::new(
        records,
        Box::new(|_| panic!("the destination sent an HTTP request")),
    );
    let result = run_attempt(&runtime(topic), loaded, run_id, attempt, start, &mut http);
    Run { result, http }
}

const FIRST: i64 = 1_780_000_000;
const LATER: i64 = 1_780_100_000;

fn six_records() -> Vec<Value> {
    (1..=6).map(|id| record(id, "2024-01-02")).collect()
}

/// The first run reads from the start the source declares; the next one reads from the cursor the
/// first one committed, and each produces only its own rows.
#[test]
fn a_resumed_run_reads_from_the_cursor_the_first_run_committed() {
    let (_documents, _, loaded) = setup("kafka-resume");
    let topic = Topic::default();

    let first = go(
        &topic,
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
    );
    assert_eq!(first.http.first_start(), "2024-01-01");
    succeeded(first.result);
    let first_ids = topic.flat_ids();
    assert_eq!(first_ids.len(), 1);

    let second = go(
        &topic,
        &loaded,
        "run-2",
        "attempt-2",
        LATER,
        vec![record(2, "2024-01-03")],
    );
    assert_ne!(
        second.http.first_start(),
        "2024-01-01",
        "the committed cursor is read back"
    );
    succeeded(second.result);
    let all_ids = topic.flat_ids();
    assert_eq!(all_ids.len(), 2);
    assert_ne!(all_ids[0], all_ids[1], "the second run sent its own row");
    assert_eq!(all_ids[0], first_ids[0], "the first row was not sent again");
}

/// A batch the brokers did not acknowledge fails the run and moves no cursor: the next run asks the
/// source for the same range and sends the same rows again.
#[test]
fn a_batch_the_brokers_did_not_acknowledge_moves_no_cursor() {
    let (_documents, _, loaded) = setup("kafka-unacknowledged");
    let topic = Topic::default();
    *topic.fail_from_batch.lock().unwrap() = Some(0);

    let failed = go(
        &topic,
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
    );
    assert_eq!(failure_code(&failed.result), "destination_write_failed");
    assert_eq!(topic.count(), 0);

    *topic.fail_from_batch.lock().unwrap() = None;
    let retried = go(
        &topic,
        &loaded,
        "run-2",
        "attempt-2",
        LATER,
        vec![record(1, "2024-01-02")],
    );
    assert_eq!(
        retried.http.first_start(),
        "2024-01-01",
        "no cursor moved, so the retry reads the range again"
    );
    succeeded(retried.result);
    assert_eq!(topic.count(), 1, "the next run sends the row");
}

/// The batches before a failed one stay in the topic. The failed run is final, so the next run is a
/// new run: it reads the same range and sends all of it under new record IDs, and a consumer tells
/// the repeat by a key from the record itself.
#[test]
fn a_failed_batch_leaves_the_earlier_batches_and_the_next_run_sends_the_range_again() {
    let (_documents, _, loaded) = setup("kafka-partial");
    let topic = Topic::default();
    *topic.fail_from_batch.lock().unwrap() = Some(1);

    let failed = go(&topic, &loaded, "run-1", "attempt-1", FIRST, six_records());
    assert_eq!(failure_code(&failed.result), "destination_write_failed");
    let first_attempt = topic.flat_ids();
    assert_eq!(first_attempt.len(), 2, "one batch of two was acknowledged");

    *topic.fail_from_batch.lock().unwrap() = None;
    let next = go(&topic, &loaded, "run-2", "attempt-2", LATER, six_records());
    assert_eq!(
        next.http.first_start(),
        "2024-01-01",
        "no cursor moved, so the range is read again"
    );
    succeeded(next.result);
    let all = topic.flat_ids();
    assert_eq!(all.len(), 2 + 6, "the next run sends the whole range");
    assert!(
        all[2..].iter().all(|id| !first_attempt.contains(id)),
        "the record ID is scoped to the run, so the repeat carries new IDs"
    );
}

/// While one run produces, a second run of the same pipeline is refused: the lease is held, so
/// only one run at a time reaches the topic.
#[test]
fn two_competing_runs_do_not_both_produce() {
    let (_documents, control, loaded) = setup("kafka-compete");
    let topic = Topic::default();
    let rival: Arc<Mutex<Option<Run>>> = Arc::new(Mutex::new(None));
    let slot = rival.clone();
    let rival_document = destination(&control);
    let rival_topic = topic.clone();
    *topic.on_first_send.lock().unwrap() = Some(Box::new(move || {
        // The first run is inside its publication: its lease is held.
        let documents = Documents::new("kafka-rival");
        let rival_loaded = documents.load(&rival_document, true);
        let attempt = go(
            &rival_topic,
            &rival_loaded,
            "run-2",
            "attempt-2",
            FIRST + 1,
            vec![record(9, "2024-01-02")],
        );
        *slot.lock().unwrap() = Some(attempt);
    }));

    let first = go(
        &topic,
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
    );
    succeeded(first.result);

    let rival = rival
        .lock()
        .unwrap()
        .take()
        .expect("the rival run happened");
    assert_eq!(failure_code(&rival.result), "pipeline_active");
    assert_eq!(topic.count(), 1, "only the first run reached the topic");
}

/// The brokers acknowledged every batch and the pointer write failed. The cursor stays where it was,
/// so the retry sends the batches again: a message bus is at-least-once, and the retry is the repeat.
#[test]
fn a_retry_after_the_pointer_write_failed_sends_the_batches_again() {
    let (_documents, control, loaded) = setup("kafka-pointer-fails");
    let topic = Topic::default();
    *topic.on_first_send.lock().unwrap() = Some(Box::new(move || {
        // The batch is accepted, and the next write to the control store is refused.
        fail_next_pointer_write(&control);
    }));

    let failed = go(
        &topic,
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
    );
    assert_eq!(
        failure_code(&failed.result),
        "commit_concurrent_modification"
    );
    let first_ids = topic.flat_ids();
    assert_eq!(first_ids.len(), 1, "the brokers took the batch");

    let retried = go(
        &topic,
        &loaded,
        "run-1",
        "attempt-2",
        LATER,
        vec![record(1, "2024-01-02")],
    );
    assert_eq!(
        retried.http.first_start(),
        "2024-01-01",
        "the cursor did not move, so the range is read again"
    );
    succeeded(retried.result);
    let all = topic.flat_ids();
    assert_eq!(all.len(), 2);
    assert_eq!(
        all[0], all[1],
        "the retry sends the batch again under the same record ID"
    );
}

/// A cancel that arrives while the batches are going out stops the write before the next batch.
#[test]
fn a_cancel_during_the_publication_stops_before_the_next_batch() {
    let (_documents, _, loaded) = setup("kafka-cancel");
    let topic = Topic::default();
    let raised = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = raised.clone();
    *topic.on_first_send.lock().unwrap() = Some(Box::new(move || {
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
    }));
    let mut http = SourceHttp::new(
        six_records(),
        Box::new(|_| panic!("the destination sent an HTTP request")),
    );
    let result = incremental_run::run_attempt_with(
        &runtime(&topic),
        &loaded,
        "run-1",
        "attempt-1",
        &mut buffered_run::SteppingClock::fine_from_seconds(FIRST),
        &incremental_run::Raised(raised),
        &mut http,
    );
    assert_eq!(
        runnel_core::commit::run_outcome_state(&result).0,
        "cancelled"
    );
    assert_eq!(topic.ids().len(), 1, "no batch is sent after the cancel");
}

/// An incremental selection without a control location is refused at validation, and the message
/// names the setting that is missing.
#[test]
fn an_incremental_selection_without_a_control_location_names_the_setting() {
    let _ = runnel_kafka::register_destination();
    let documents = Documents::new("kafka-no-control");
    let destination = json!({
        "type": "kafka",
        "bootstrap_servers": ["broker.example:9092"],
        "topic": "raw-events",
        "write_mode": "append",
        "schema": {"type": "object", "properties": properties()},
    })
    .to_string();
    let failure = documents
        .try_load(&destination, true)
        .err()
        .expect("an incremental selection needs a control location");
    let text = format!("{failure:?}");
    assert!(text.contains("RNL-SYNC-DESTINATION-INCOMPATIBLE"), "{text}");
    assert!(text.contains("/control"), "{text}");

    // The same document runs a full refresh as before.
    documents
        .try_load(&destination, false)
        .expect("full refresh needs no control location");
}
