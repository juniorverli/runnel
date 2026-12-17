//! Checkpoints of a date-partitioned (`dt=`) append backfill on GCS. Each completed window publishes
//! the parts of every date it touched with the window's cursor, and a later run resumes from that
//! cursor. The partitioned backfill must commit what the unpartitioned one commits, window by window.
#![allow(dead_code, unused_imports)]
use super::*;
use runnel_core::commit::{CommitPointer, TerminalStatus};
use runnel_core::date_partitioning::PARTITION_COLUMN;
use serde_json::Value;

const SOURCE: &str = r#"{
  "type":"DeclarativeSource","version":"7.28.0",
  "check":{"type":"CheckStream","stream_names":["items"]},
  "streams":[{"type":"DeclarativeStream","name":"items",
    "retriever":{"type":"SimpleRetriever",
      "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
      "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
    "primary_key":"id",
    "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
      "cursor_granularity":"P1D","step":"P1D",
      "start_datetime":"2024-01-01","end_datetime":"2024-01-04",
      "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
      "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}},
    "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
}"#;

/// The backfill of `SOURCE`, loaded for `format`, with its windows committed one by one (`window`)
/// or at the end of the run (`run`), and partitioned by the record's `date` when `dated`.
fn backfill(
    fixture: &FixtureDir,
    label: &str,
    format: &str,
    dated: bool,
    granularity: &str,
) -> runnel_core::ValidatedConfiguration {
    let source = fixture.write(&format!("{label}-source.json"), SOURCE);
    let granularity = if granularity.is_empty() {
        String::new()
    } else {
        format!("commit_granularity: {granularity}\n")
    };
    let pipeline = fixture.write(
        &format!("{label}-pipeline.yaml"),
        &format!(
            "id: synthetic\n{granularity}streams:\n  - name: items\n    sync_mode: incremental\n"
        ),
    );
    let partitioning = if dated {
        "date_partitioning: {source_path: [date], source_type: date}\n"
    } else {
        ""
    };
    let destination = fixture.write(
        &format!("{label}-destination.yaml"),
        &format!(
            "type: gcs\nbucket: example-bucket\nformat: {format}\nwrite_mode: append\n{partitioning}schema:\n  type: object\n  required: [id]\n  properties:\n    id: {{type: integer}}\n    date: {{type: string, format: date}}\n"
        ),
    );
    load_files(&source, &pipeline, &destination).unwrap()
}

/// The result of one run of `loaded` against the control store of `control`.
fn run_backfill(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &Store,
    control: &mut Store,
    run_id: &str,
    http: &mut impl HttpPort,
) -> Result<(runnel_core::commit::RunManifest, bool), runnel_core::commit::RunFailure> {
    run_with_ports(
        loaded,
        run_id,
        "attempt",
        "test-worker",
        &Limits::default(),
        store.clone(),
        control,
        http,
        &mut NoSecrets,
        &mut SharedClock(std::sync::Arc::new(std::sync::Mutex::new(
            DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .to_utc(),
        ))),
        &runnel_core::execution::NeverCancelled,
        runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
    )
}

/// What the committed view of `control` publishes, and the objects it names.
#[derive(Debug, PartialEq)]
struct Committed {
    ids: Vec<i64>,
    cursor: Option<String>,
    idle: bool,
    paths: Vec<String>,
}

fn committed(control: &mut Store, store: &Store, format: &str) -> Committed {
    let pointer: CommitPointer = serde_json::from_slice(
        &control
            .read(
                "pipelines/synthetic/commit-pointer.json",
                Duration::from_secs(5),
            )
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    let mut ids = Vec::new();
    let mut paths = Vec::new();
    for object in pointer
        .streams
        .values()
        .flat_map(|view| view.objects.clone())
    {
        let bytes = store
            .objects
            .lock()
            .unwrap()
            .iter()
            .find(|(path, _)| *path == object.path)
            .map(|(_, bytes)| bytes.clone())
            .unwrap();
        let records = match format {
            "avro" => runnel_formats::decode_avro_records(&bytes, usize::MAX, usize::MAX),
            _ => runnel_formats::decode_parquet_records(&bytes, usize::MAX, usize::MAX),
        }
        .unwrap();
        for record in &records {
            // A dated object sits in the folder of the date its rows carry.
            if let Some(date) = record
                .get(PARTITION_COLUMN)
                .and_then(|value| value.as_str())
            {
                assert!(
                    object.path.contains(&format!("/partition_date={date}/")),
                    "{} holds a row of {date}",
                    object.path
                );
            }
            ids.push(record["id"].as_i64().unwrap());
        }
        paths.push(object.path.clone());
    }
    let cursor = pointer
        .cursor_states
        .values()
        .next()
        .and_then(|state| state.value.as_str().map(str::to_owned));
    Committed {
        ids,
        cursor,
        idle: pointer.active_run.is_none(),
        paths,
    }
}

/// The rows, cursor and idleness of a committed view, without the names of its objects.
fn rows(committed: &Committed) -> (Vec<i64>, Option<String>, bool) {
    (
        committed.ids.clone(),
        committed.cursor.clone(),
        committed.idle,
    )
}

fn healthy() -> DailyRecords {
    DailyRecords {
        days: Vec::new(),
        fail_on: None,
    }
}
