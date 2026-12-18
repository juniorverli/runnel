//! Whole incremental runs of the Pub/Sub destination under a declared control location.
//!
//! A topic holds no cursor, so the cursor, the run lease and the receipt of every run live in the
//! control location of the destination document (a directory here). These runs prove what that
//! gives: a second run reads from the cursor the first committed, a publication whose
//! acknowledgement was lost is sent again by the retry, two runs of one pipeline cannot both
//! publish, and a pointer write that fails after the topic took the batches leaves the cursor where
//! it was, so the retry publishes them again (the delivery is at-least-once).

#[path = "../../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;
#[path = "../../../../dev/test-fixtures/src/incremental_run.rs"]
mod incremental_run;

use std::path::Path;
use std::sync::{Arc, Mutex};

use incremental_run::{
    Documents, SourceHttp, fail_next_pointer_write, failure_code, properties, record,
    register_local_control, run_attempt, succeeded,
};
use runnel_core::commit::{RunFailure, RunManifest};
use runnel_core::output_contract::RAW_ID_COLUMN;
use runnel_pubsub::destination::PubSubDestinationRuntime;
use serde_json::{Value, json};

type RunResult = Result<(RunManifest, bool), RunFailure>;

fn destination(control: &Path) -> String {
    json!({
        "type": "pubsub",
        "project": "acme-gcp",
        "topic": "raw-events",
        "api_root": "https://pubsub.example/v1",
        "access_token_secret": "env:RUNNEL_TEST_PUBSUB_TOKEN",
        "batch_size": 2,
        "write_mode": "append",
        "control": {"type": "local", "path": control.to_str().unwrap()},
        "schema": {"type": "object", "properties": properties()},
    })
    .to_string()
}

fn setup(
    label: &str,
) -> (
    Documents,
    std::path::PathBuf,
    runnel_core::ValidatedConfiguration,
) {
    let _ = runnel_pubsub::destination::register_destination();
    register_local_control();
    let documents = Documents::new(label);
    let control = documents.directory("control");
    let loaded = documents.load(&destination(&control), true);
    (documents, control, loaded)
}

/// What a run sent to the topic: the record IDs of its messages, one list per publish call.
struct Run {
    result: RunResult,
    http: SourceHttp,
}

impl Run {
    fn publishes(&self) -> Vec<Vec<String>> {
        publishes(&self.http.destination_requests.lock().unwrap())
    }
}

fn publishes(requests: &[(String, String)]) -> Vec<Vec<String>> {
    requests
        .iter()
        .filter(|(url, _)| url.ends_with(":publish"))
        .map(|(_, body)| {
            let body: Value = serde_json::from_str(body).unwrap();
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|message| {
                    message["attributes"][RAW_ID_COLUMN]
                        .as_str()
                        .unwrap()
                        .to_owned()
                })
                .collect()
        })
        .collect()
}

/// The service accepts every batch: one message ID for each message.
fn accepting() -> buffered_run::Answer {
    Box::new(|request| {
        let body: Value = serde_json::from_slice(request.body.as_deref().unwrap_or(b"{}")).unwrap();
        let count = body["messages"].as_array().map_or(0, Vec::len);
        let ids: Vec<String> = (0..count).map(|n| format!("id-{n}")).collect();
        (200, json!({ "messageIds": ids }).to_string().into_bytes())
    })
}

fn go(
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt: &str,
    start: i64,
    records: Vec<Value>,
    destination: buffered_run::Answer,
) -> Run {
    let mut http = SourceHttp::new(records, destination);
    let result = run_attempt(
        &PubSubDestinationRuntime,
        loaded,
        run_id,
        attempt,
        start,
        &mut http,
    );
    Run { result, http }
}

const FIRST: i64 = 1_780_000_000;
const LATER: i64 = 1_780_100_000;

/// The first run reads from the start the source declares; the next one reads from the cursor the
/// first one committed, and each publishes only its own rows.
#[test]
fn a_resumed_run_reads_from_the_cursor_the_first_run_committed() {
    let (_documents, _, loaded) = setup("pubsub-resume");

    let first = go(
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
        accepting(),
    );
    assert_eq!(first.http.first_start(), "2024-01-01");
    let first_ids = first.publishes();
    succeeded(first.result);
    assert_eq!(first_ids.concat().len(), 1);

    let second = go(
        &loaded,
        "run-2",
        "attempt-2",
        LATER,
        vec![record(2, "2024-01-03")],
        accepting(),
    );
    assert_ne!(
        second.http.first_start(),
        "2024-01-01",
        "the committed cursor is read back"
    );
    let second_ids = second.publishes();
    succeeded(second.result);
    assert_eq!(second_ids.concat().len(), 1);
    assert_ne!(
        first_ids, second_ids,
        "the second run published its own row"
    );
}

/// A publication whose answer never arrived fails the run and moves no cursor: the next run asks
/// the source for the same range and sends the same rows again.
#[test]
fn a_retry_after_a_lost_acknowledgement_publishes_the_same_rows_again() {
    let (_documents, _, loaded) = setup("pubsub-lost-ack");
    let delivered = Arc::new(Mutex::new(0_usize));
    let seen = delivered.clone();

    // The service takes the batch and the answer is lost: the caller sees a server error.
    let lost: buffered_run::Answer = Box::new(move |_| {
        *seen.lock().unwrap() += 1;
        (503, b"unavailable".to_vec())
    });
    let failed = go(
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
        lost,
    );
    let lost_ids = failed.publishes();
    assert_eq!(failure_code(&failed.result), "destination_write_failed");
    assert!(*delivered.lock().unwrap() >= 1);
    assert!(!lost_ids.is_empty());

    let retried = go(
        &loaded,
        "run-2",
        "attempt-2",
        LATER,
        vec![record(1, "2024-01-02")],
        accepting(),
    );
    assert_eq!(
        retried.http.first_start(),
        "2024-01-01",
        "no cursor moved, so the retry reads the range again"
    );
    let retried_ids = retried.publishes();
    succeeded(retried.result);
    assert_eq!(
        retried_ids.concat().len(),
        lost_ids.concat().len(),
        "the next run sends the same rows again"
    );
}

/// While one run publishes, a second run of the same pipeline is refused: the lease is held, so
/// only one run at a time reaches the topic.
#[test]
fn two_competing_runs_do_not_both_publish() {
    let (_documents, control, loaded) = setup("pubsub-compete");
    let rival: Arc<Mutex<Option<Run>>> = Arc::new(Mutex::new(None));
    let slot = rival.clone();
    let rival_document = destination(&control);

    let answer: buffered_run::Answer = Box::new(move |request| {
        // The first run is inside its publication: its lease is held.
        if slot.lock().unwrap().is_none() {
            let rival_documents = Documents::new("pubsub-rival");
            let rival_loaded = rival_documents.load(&rival_document, true);
            let attempt = go(
                &rival_loaded,
                "run-2",
                "attempt-2",
                FIRST + 1,
                vec![record(9, "2024-01-02")],
                Box::new(|_| panic!("the refused run reached the topic")),
            );
            *slot.lock().unwrap() = Some(attempt);
        }
        let body: Value = serde_json::from_slice(request.body.as_deref().unwrap_or(b"{}")).unwrap();
        let count = body["messages"].as_array().map_or(0, Vec::len);
        let ids: Vec<String> = (0..count).map(|n| format!("id-{n}")).collect();
        (200, json!({ "messageIds": ids }).to_string().into_bytes())
    });
    let first = go(
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
        answer,
    );
    succeeded(first.result);

    let rival = rival
        .lock()
        .unwrap()
        .take()
        .expect("the rival run happened");
    assert_eq!(failure_code(&rival.result), "pipeline_active");
    assert!(rival.publishes().is_empty());
}

/// The topic took the batches and the pointer write failed. The cursor stays where it was, so the
/// retry publishes the batches again: a message bus is at-least-once, and the retry is the repeat.
#[test]
fn a_retry_after_the_publication_succeeded_and_the_pointer_failed_publishes_again() {
    let (_documents, control, loaded) = setup("pubsub-pointer-fails");
    let published = Arc::new(Mutex::new(0_usize));
    let seen = published.clone();
    let directory = control.clone();

    let answer: buffered_run::Answer = Box::new(move |request| {
        *seen.lock().unwrap() += 1;
        // The batch is accepted, and the next write to the control store is refused.
        fail_next_pointer_write(&directory);
        let body: Value = serde_json::from_slice(request.body.as_deref().unwrap_or(b"{}")).unwrap();
        let count = body["messages"].as_array().map_or(0, Vec::len);
        let ids: Vec<String> = (0..count).map(|n| format!("id-{n}")).collect();
        (200, json!({ "messageIds": ids }).to_string().into_bytes())
    });
    let failed = go(
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
        answer,
    );
    let first_ids = failed.publishes();
    assert_eq!(
        failure_code(&failed.result),
        "commit_concurrent_modification"
    );
    assert_eq!(*published.lock().unwrap(), 1, "the topic took the batch");

    let retried = go(
        &loaded,
        "run-1",
        "attempt-2",
        LATER,
        vec![record(1, "2024-01-02")],
        accepting(),
    );
    assert_eq!(
        retried.http.first_start(),
        "2024-01-01",
        "the cursor did not move, so the range is read again"
    );
    let second_ids = retried.publishes();
    succeeded(retried.result);
    assert_eq!(
        second_ids.concat(),
        first_ids.concat(),
        "the retry publishes the batch again under the same record IDs"
    );
}

/// An incremental selection without a control location is refused at validation, and the message
/// names the setting that is missing.
#[test]
fn an_incremental_selection_without_a_control_location_names_the_setting() {
    let _ = runnel_pubsub::destination::register_destination();
    let documents = Documents::new("pubsub-no-control");
    let destination = json!({
        "type": "pubsub",
        "project": "acme-gcp",
        "topic": "raw-events",
        "api_root": "https://pubsub.example/v1",
        "access_token_secret": "env:RUNNEL_TEST_PUBSUB_TOKEN",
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

/// A topic that answers slowly: every batch takes longer than the lease that is left.
fn slow(lag: Arc<std::sync::atomic::AtomicU64>, seconds: u64) -> buffered_run::Answer {
    let mut accept = accepting();
    Box::new(move |request| {
        lag.fetch_add(seconds, std::sync::atomic::Ordering::SeqCst);
        accept(request)
    })
}

fn six_records() -> Vec<Value> {
    (1..=6).map(|id| record(id, "2024-01-02")).collect()
}

/// The write phase has the time the lease leaves, and no more. A topic that takes an hour for its
/// first batch has used it all: the second and third batch are never sent, so the write cannot
/// outlive the lease and overlap the next run of the pipeline.
#[test]
fn a_slow_topic_does_not_publish_past_the_lease() {
    let (_documents, _, loaded) = setup("pubsub-slow");
    let lag = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut http = SourceHttp::new(six_records(), slow(lag.clone(), 3600));
    let result = incremental_run::run_attempt_with(
        &PubSubDestinationRuntime,
        &loaded,
        "run-1",
        "attempt-1",
        &mut incremental_run::LaggingClock::new(FIRST, lag),
        &buffered_run::NotCancelled,
        &mut http,
    );
    let sent = publishes(&http.destination_requests.lock().unwrap());
    assert_eq!(failure_code(&result), "destination_write_failed");
    assert_eq!(sent.len(), 1, "no batch is sent after the budget is spent");
}

/// A cancel that arrives while the batches are going out stops the write before the next batch.
#[test]
fn a_cancel_during_the_publication_stops_before_the_next_batch() {
    let (_documents, _, loaded) = setup("pubsub-cancel");
    let raised = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = raised.clone();
    let mut accept = accepting();
    let answer: buffered_run::Answer = Box::new(move |request| {
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
        accept(request)
    });
    let mut http = SourceHttp::new(six_records(), answer);
    let result = incremental_run::run_attempt_with(
        &PubSubDestinationRuntime,
        &loaded,
        "run-1",
        "attempt-1",
        &mut buffered_run::SteppingClock::fine_from_seconds(FIRST),
        &incremental_run::Raised(raised),
        &mut http,
    );
    let sent = publishes(&http.destination_requests.lock().unwrap());
    assert_eq!(
        runnel_core::commit::run_outcome_state(&result).0,
        "cancelled"
    );
    assert_eq!(sent.len(), 1, "no batch is sent after the cancel");
}

/// The messages a run holds until it publishes them are part of its memory: the run's budget
/// reserves what the source limits let the sink receive (twice the response bytes of the run, at most half the run budget),
/// so concurrent runs are admitted against it.
#[test]
fn the_memory_budget_reserves_the_messages_the_run_buffers() {
    let (_documents, _, loaded) = setup("pubsub-memory");
    let run = go(
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
        accepting(),
    );
    let manifest = succeeded(run.result);
    let reserved = (buffered_run::limits().total_bytes * 2)
        .min(runnel_core::execution::DEFAULT_MEMORY_BYTES / 2);
    let memory = manifest
        .memory_estimate
        .expect("the run reports its memory");
    assert!(
        memory.peak_bytes >= reserved,
        "peak {} is under the reservation {reserved}",
        memory.peak_bytes
    );
}
