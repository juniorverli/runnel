//! Whole incremental runs of the Google Sheets destination under a declared control location.
//!
//! A spreadsheet cannot fence a cursor, so the cursor, the run lease and the receipt of every run
//! live in the control location of the destination document (a directory here). These runs prove
//! what that gives: a second run reads from the cursor the first committed, a write whose
//! acknowledgement was lost is sent again by the retry, two runs of one pipeline cannot both
//! write, and a pointer write that fails after the tab took the rows leaves the cursor where it
//! was, so the retry writes them again (the delivery is at-least-once).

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
use runnel_core::execution::HttpMethod;
use runnel_sheets::destination::SheetsDestinationRuntime;
use serde_json::{Value, json};

type RunResult = Result<(RunManifest, bool), RunFailure>;

/// The column of the record identity in a written row: the declared columns (id, name,
/// updated_at), the payload, then the identity.
const RAW_ID_CELL: usize = 4;

fn destination(control: &Path) -> String {
    json!({
        "type": "sheets",
        "spreadsheet_id": "sheet_1",
        "api_root": "https://sheets.example/v4",
        "access_token_secret": "env:RUNNEL_TEST_SHEETS_TOKEN",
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
    let _ = runnel_sheets::destination::register_destination();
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

impl Run {
    /// The record IDs of the rows the run wrote to the tab, one list per write call.
    fn writes(&self) -> Vec<Vec<String>> {
        writes(&self.http.destination_requests.lock().unwrap())
    }
}

fn writes(requests: &[(String, String)]) -> Vec<Vec<String>> {
    requests
        .iter()
        .filter(|(url, _)| url.ends_with(":batchUpdate"))
        .map(|(_, body)| {
            let body: Value = serde_json::from_str(body).unwrap();
            let rows = body["requests"]
                .as_array()
                .unwrap()
                .iter()
                .find_map(|request| request["updateCells"]["rows"].as_array())
                .expect("one updateCells request");
            rows.iter()
                .skip(1)
                .map(|row| {
                    row["values"][RAW_ID_CELL]["userEnteredValue"]["stringValue"]
                        .as_str()
                        .expect("the record identity is a string cell")
                        .to_owned()
                })
                .collect()
        })
        .collect()
}

/// The service answers a listing with no tabs and accepts every write.
fn accepting() -> buffered_run::Answer {
    Box::new(|request| {
        let body = if request.method == HttpMethod::Get {
            json!({ "sheets": [] })
        } else {
            json!({})
        };
        (200, body.to_string().into_bytes())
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
        &SheetsDestinationRuntime,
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
/// first one committed, and each writes only its own rows.
#[test]
fn a_resumed_run_reads_from_the_cursor_the_first_run_committed() {
    let (_documents, _, loaded) = setup("sheets-resume");

    let first = go(
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
        accepting(),
    );
    assert_eq!(first.http.first_start(), "2024-01-01");
    let first_ids = first.writes();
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
    let second_ids = second.writes();
    succeeded(second.result);
    assert_eq!(second_ids.concat().len(), 1);
    assert_ne!(first_ids, second_ids, "the second run wrote its own row");
}

/// A write whose answer never arrived fails the run and moves no cursor: the next run asks the
/// source for the same range and writes the same rows again.
#[test]
fn a_retry_after_a_lost_acknowledgement_writes_the_same_rows_again() {
    let (_documents, _, loaded) = setup("sheets-lost-ack");
    let delivered = Arc::new(Mutex::new(0_usize));
    let seen = delivered.clone();

    // The service takes the write and the answer is lost: the caller sees a server error.
    let lost: buffered_run::Answer = Box::new(move |request| {
        if request.method == HttpMethod::Get {
            return (200, json!({ "sheets": [] }).to_string().into_bytes());
        }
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
    let lost_ids = failed.writes();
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
    let retried_ids = retried.writes();
    succeeded(retried.result);
    assert_eq!(
        retried_ids.concat().len(),
        lost_ids.concat().len(),
        "the next run sends the same rows again"
    );
}

/// While one run writes, a second run of the same pipeline is refused: the lease is held, so
/// only one run at a time reaches the spreadsheet.
#[test]
fn two_competing_runs_do_not_both_write() {
    let (_documents, control, loaded) = setup("sheets-compete");
    let rival: Arc<Mutex<Option<Run>>> = Arc::new(Mutex::new(None));
    let slot = rival.clone();
    let rival_document = destination(&control);

    let answer: buffered_run::Answer = Box::new(move |request| {
        // The first run is inside its write: its lease is held.
        if request.method != HttpMethod::Get && slot.lock().unwrap().is_none() {
            let rival_documents = Documents::new("sheets-rival");
            let rival_loaded = rival_documents.load(&rival_document, true);
            let attempt = go(
                &rival_loaded,
                "run-2",
                "attempt-2",
                FIRST + 1,
                vec![record(9, "2024-01-02")],
                Box::new(|_| panic!("the refused run reached the spreadsheet")),
            );
            *slot.lock().unwrap() = Some(attempt);
        }
        let body = if request.method == HttpMethod::Get {
            json!({ "sheets": [] })
        } else {
            json!({})
        };
        (200, body.to_string().into_bytes())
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
    assert!(rival.writes().is_empty());
}

/// The tab took the rows and the pointer write failed. The cursor stays where it was, so the retry
/// writes the rows again: the delivery is at-least-once, and the retry is the repeat.
#[test]
fn a_retry_after_the_write_succeeded_and_the_pointer_failed_writes_again() {
    let (_documents, control, loaded) = setup("sheets-pointer-fails");
    let written = Arc::new(Mutex::new(0_usize));
    let seen = written.clone();
    let directory = control.clone();

    let answer: buffered_run::Answer = Box::new(move |request| {
        if request.method == HttpMethod::Get {
            return (200, json!({ "sheets": [] }).to_string().into_bytes());
        }
        *seen.lock().unwrap() += 1;
        // The write is accepted, and the next write to the control store is refused.
        fail_next_pointer_write(&directory);
        (200, json!({}).to_string().into_bytes())
    });
    let failed = go(
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
        answer,
    );
    let first_ids = failed.writes();
    assert_eq!(
        failure_code(&failed.result),
        "commit_concurrent_modification"
    );
    assert_eq!(*written.lock().unwrap(), 1, "the tab took the rows");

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
    let second_ids = retried.writes();
    succeeded(retried.result);
    assert_eq!(
        second_ids.concat(),
        first_ids.concat(),
        "the retry writes the rows again under the same record IDs"
    );
}

/// An incremental selection without a control location is refused at validation, and the message
/// names the setting that is missing.
#[test]
fn an_incremental_selection_without_a_control_location_names_the_setting() {
    let _ = runnel_sheets::destination::register_destination();
    let documents = Documents::new("sheets-no-control");
    let destination = json!({
        "type": "sheets",
        "spreadsheet_id": "sheet_1",
        "api_root": "https://sheets.example/v4",
        "access_token_secret": "env:RUNNEL_TEST_SHEETS_TOKEN",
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

/// The write phase has the time the lease leaves, and no more. A spreadsheet that takes an hour
/// to list its tabs has used it all: the write of the rows is never sent, so it cannot outlive the
/// lease and overlap the next run of the pipeline.
#[test]
fn a_slow_spreadsheet_does_not_write_past_the_lease() {
    let (_documents, _, loaded) = setup("sheets-slow");
    let lag = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let slowed = lag.clone();
    let slow: buffered_run::Answer = Box::new(move |request| {
        slowed.fetch_add(3600, std::sync::atomic::Ordering::SeqCst);
        let body = if request.method == HttpMethod::Get {
            json!({ "sheets": [] })
        } else {
            json!({})
        };
        (200, body.to_string().into_bytes())
    });
    let mut http = SourceHttp::new(vec![record(1, "2024-01-02")], slow);
    let result = incremental_run::run_attempt_with(
        &SheetsDestinationRuntime,
        &loaded,
        "run-1",
        "attempt-1",
        &mut incremental_run::LaggingClock::new(FIRST, lag),
        &buffered_run::NotCancelled,
        &mut http,
    );
    let sent = writes(&http.destination_requests.lock().unwrap());
    assert_eq!(failure_code(&result), "destination_write_failed");
    assert!(
        sent.is_empty(),
        "no write is sent after the budget is spent"
    );
}

/// A cancel that arrives while the tabs are being read stops the write before it is sent.
#[test]
fn a_cancel_during_the_write_stops_before_the_rows_are_sent() {
    let (_documents, _, loaded) = setup("sheets-cancel");
    let raised = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = raised.clone();
    let answer: buffered_run::Answer = Box::new(move |request| {
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
        let body = if request.method == HttpMethod::Get {
            json!({ "sheets": [] })
        } else {
            json!({})
        };
        (200, body.to_string().into_bytes())
    });
    let mut http = SourceHttp::new(vec![record(1, "2024-01-02")], answer);
    let result = incremental_run::run_attempt_with(
        &SheetsDestinationRuntime,
        &loaded,
        "run-1",
        "attempt-1",
        &mut buffered_run::SteppingClock::fine_from_seconds(FIRST),
        &incremental_run::Raised(raised),
        &mut http,
    );
    let sent = writes(&http.destination_requests.lock().unwrap());
    assert_eq!(
        runnel_core::commit::run_outcome_state(&result).0,
        "cancelled"
    );
    assert!(sent.is_empty(), "no write is sent after the cancel");
}

/// The rows a run holds until it writes them are part of its memory: the run's budget reserves
/// what the source limits let the sink receive (twice the response bytes of the run, at most half the run budget), so
/// concurrent runs are admitted against it.
#[test]
fn the_memory_budget_reserves_the_rows_the_run_buffers() {
    let (_documents, _, loaded) = setup("sheets-memory");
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
