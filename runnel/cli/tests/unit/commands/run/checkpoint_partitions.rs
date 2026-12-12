//! Checkpoints of a date-partitioned (`dt=`) append backfill on GCS. Each completed window publishes
//! the parts of every date it touched with the window's cursor, and a later run resumes from that
//! cursor. The partitioned backfill must commit what the unpartitioned one commits, window by window.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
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
    let connection = fixture.write(
        &format!("{label}-connection.yaml"),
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
    load_files(&source, &connection, &destination).unwrap()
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
                "connections/synthetic/commit-pointer.json",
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

/// A window that fails leaves the windows before it committed; the next run resumes at their
/// cursor. The same backfill without partitions commits the same rows at the same cursors.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_partitioned_backfill_checkpoints_each_window_and_resumes_after_a_failed_window() {
    let fixture = FixtureDir::new();
    for format in ["avro", "parquet"] {
        let loaded = backfill(&fixture, &format!("dated-{format}"), format, true, "");
        assert_eq!(
            loaded.commit_granularity,
            runnel_core::CommitGranularity::Window
        );
        let plain = backfill(
            &fixture,
            &format!("plain-{format}"),
            format,
            false,
            "window",
        );
        let store = Store::default();
        let mut control = store.clone();
        let mut failing = DailyRecords {
            days: Vec::new(),
            fail_on: Some("2024-01-03"),
        };
        let (manifest, _) =
            run_backfill(&loaded, &store, &mut control, "run-1", &mut failing).unwrap();
        assert_eq!(manifest.status, TerminalStatus::Failed);
        assert!(manifest.outputs.is_empty());
        assert_eq!(
            manifest
                .checkpoint_outputs
                .iter()
                .map(|output| output.records)
                .collect::<Vec<_>>(),
            [1, 1]
        );
        for (output, day) in manifest.checkpoint_outputs.iter().zip(["01", "02"]) {
            assert!(
                output
                    .uri
                    .contains(&format!("/partition_date=2024-01-{day}/")),
                "{}",
                output.uri
            );
        }
        let after_failure = committed(&mut control, &store, format);
        assert_eq!(
            (
                after_failure.ids.clone(),
                after_failure.cursor.clone(),
                after_failure.idle
            ),
            (vec![1, 2], Some("2024-01-02".to_owned()), true)
        );

        let plain_store = Store::default();
        let mut plain_control = plain_store.clone();
        let mut plain_failing = DailyRecords {
            days: Vec::new(),
            fail_on: Some("2024-01-03"),
        };
        run_backfill(
            &plain,
            &plain_store,
            &mut plain_control,
            "run-1",
            &mut plain_failing,
        )
        .unwrap();
        assert_eq!(
            rows(&committed(&mut plain_control, &plain_store, format)),
            rows(&after_failure)
        );

        let mut resumed = healthy();
        let (manifest, _) =
            run_backfill(&loaded, &store, &mut control, "run-2", &mut resumed).unwrap();
        assert_eq!(manifest.status, TerminalStatus::Succeeded);
        assert_eq!(resumed.days, ["2024-01-02", "2024-01-03", "2024-01-04"]);
        let finished = committed(&mut control, &store, format);
        assert_eq!(
            (finished.ids.clone(), finished.cursor.clone(), finished.idle),
            (vec![1, 2, 3, 4], Some("2024-01-04".to_owned()), true)
        );
        let mut plain_resumed = healthy();
        run_backfill(
            &plain,
            &plain_store,
            &mut plain_control,
            "run-2",
            &mut plain_resumed,
        )
        .unwrap();
        assert_eq!(
            rows(&committed(&mut plain_control, &plain_store, format)),
            rows(&finished)
        );
    }
}

/// The pointer write of the third window's checkpoint lands, but its acknowledgement is lost: the
/// run treats the checkpoint as committed, and the window's rows are published once.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_checkpoint_whose_acknowledgement_is_lost_publishes_its_window_once() {
    let fixture = FixtureDir::new();
    let loaded = backfill(&fixture, "lost-ack", "avro", true, "window");
    let store = Store::default();
    let mut control = store.clone();
    control.cas_fault = Some(CasFault {
        path_part: "partition_date=2024-01-03/",
        landed: true,
        failures: 1,
    });
    let mut http = healthy();
    let (manifest, _) = run_backfill(&loaded, &store, &mut control, "run-1", &mut http).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(control.cas_fault.as_ref().unwrap().failures, 0);
    let finished = committed(&mut control, &store, "avro");
    assert_eq!(
        (finished.ids, finished.cursor, finished.idle),
        (vec![1, 2, 3, 4], Some("2024-01-04".to_owned()), true)
    );
}

/// A checkpoint whose pointer write never lands is not published: the run is fenced at that
/// window and reports that the write was not applied, its staged parts stay unpublished, and the
/// next run reads the window again from the cursor.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_checkpoint_that_does_not_land_leaves_its_window_for_the_next_run() {
    let fixture = FixtureDir::new();
    for format in ["avro", "parquet"] {
        let loaded = backfill(
            &fixture,
            &format!("unlanded-{format}"),
            format,
            true,
            "window",
        );
        let store = Store::default();
        let mut control = store.clone();
        // Two refusals: the commit retries the write once, as the final commit does. The fencing
        // write that follows lands, so the outcome is known: the write was not applied.
        control.cas_fault = Some(CasFault {
            path_part: "partition_date=2024-01-03/",
            landed: false,
            failures: 2,
        });
        let mut http = healthy();
        assert!(matches!(
            run_backfill(&loaded, &store, &mut control, "run-1", &mut http),
            Err(runnel_core::commit::RunFailure::Commit(
                runnel_core::commit::CommitError::PointerWriteNotApplied
            ))
        ));
        let manifest = runnel_core::commit::materialize_run_manifest(
            &mut control,
            "synthetic",
            "run-1",
            Duration::from_secs(5),
        )
        .unwrap();
        assert_eq!(manifest.status, TerminalStatus::Failed);
        assert_eq!(manifest.safe_error_code.as_deref(), Some("commit_failed"));
        assert_eq!(control.cas_fault.as_ref().unwrap().failures, 0);
        let lost = committed(&mut control, &store, format);
        assert_eq!(
            (lost.ids.clone(), lost.cursor.clone(), lost.idle),
            (vec![1, 2], Some("2024-01-02".to_owned()), true)
        );
        assert!(
            lost.paths
                .iter()
                .all(|path| !path.contains("/run-1/")
                    || !path.contains("partition_date=2024-01-03/")),
            "{:?}",
            lost.paths
        );

        let mut resumed = healthy();
        let (manifest, _) =
            run_backfill(&loaded, &store, &mut control, "run-2", &mut resumed).unwrap();
        assert_eq!(manifest.status, TerminalStatus::Succeeded);
        assert_eq!(resumed.days, ["2024-01-02", "2024-01-03", "2024-01-04"]);
        let finished = committed(&mut control, &store, format);
        assert_eq!(
            (finished.ids, finished.cursor, finished.idle),
            (vec![1, 2, 3, 4], Some("2024-01-04".to_owned()), true)
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_resumed_window_keeps_new_occurrences_at_the_committed_timestamp() {
    struct LateRecords(DailyRecords);

    impl HttpPort for LateRecords {
        fn send(
            &mut self,
            request: &HttpRequest,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            let mut response = self.0.send(request, max_bytes, timeout)?;
            if self.0.days.last().is_some_and(|day| day == "2024-01-02") {
                response.body = br#"{"items":[{"id":2,"date":"2024-01-02"},{"id":20,"date":"2024-01-02"},{"id":2,"date":"2024-01-02"}]}"#.to_vec();
            }
            Ok(response)
        }
    }

    let fixture = FixtureDir::new();
    let loaded = backfill(&fixture, "late-records", "avro", true, "");
    let store = Store::default();
    let mut control = store.clone();
    let mut failing = DailyRecords {
        days: Vec::new(),
        fail_on: Some("2024-01-03"),
    };
    let (failed, _) = run_backfill(&loaded, &store, &mut control, "run-1", &mut failing).unwrap();
    assert_eq!(failed.status, TerminalStatus::Failed);
    assert_eq!(committed(&mut control, &store, "avro").ids, [1, 2]);

    let mut resumed = LateRecords(healthy());
    let (finished, _) = run_backfill(&loaded, &store, &mut control, "run-2", &mut resumed).unwrap();
    assert_eq!(finished.status, TerminalStatus::Succeeded);
    let mut ids = committed(&mut control, &store, "avro").ids;
    ids.sort_unstable();
    assert_eq!(ids, [1, 2, 2, 3, 4, 20]);

    let (finished, _) =
        run_backfill(&loaded, &store, &mut control, "run-3", &mut healthy()).unwrap();
    assert_eq!(finished.status, TerminalStatus::Succeeded);
    let mut ids = committed(&mut control, &store, "avro").ids;
    ids.sort_unstable();
    assert_eq!(ids, [1, 2, 2, 3, 4, 20]);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn default_checkpoints_publish_completed_windows_not_individual_pages() {
    #[derive(Default)]
    struct PaginatedWindows(Vec<(String, bool)>);

    impl HttpPort for PaginatedWindows {
        fn send(
            &mut self,
            request: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            let query = request.url.split_once('?').unwrap().1;
            let parameters = query.split('&').filter_map(|pair| pair.split_once('='));
            let mut parameters = parameters.collect::<std::collections::BTreeMap<_, _>>();
            let day = parameters.remove("start").unwrap();
            let later_page = parameters.get("page") == Some(&"2");
            self.0.push((day.to_owned(), later_page));
            if day == "2024-01-02" && later_page {
                return Ok(HttpResponse {
                    status: 400,
                    headers: Default::default(),
                    body: b"{}".to_vec(),
                });
            }
            let day_number: u32 = day[8..].parse().unwrap();
            let id = day_number * 10 + if later_page { 2 } else { 1 };
            let body = serde_json::json!({
                "items":[{"id":id,"date":day}],
                "next": if later_page { Value::Null } else { Value::from("2") }
            });
            Ok(HttpResponse {
                status: 200,
                headers: Default::default(),
                body: serde_json::to_vec(&body).unwrap(),
            })
        }
    }

    let fixture = FixtureDir::new();
    let mut source: Value = serde_json::from_str(SOURCE).unwrap();
    source["streams"][0]["retriever"]["paginator"] = serde_json::json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{
            "type":"CursorPagination",
            "cursor_value":"{{ response.get('next') }}",
            "stop_condition":"{{ not response.get('next') }}"
        },
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}
    });
    let source = fixture.write("paged-source.json", &source.to_string());
    let connection = fixture.write(
        "paged-connection.yaml",
        "id: synthetic\nstreams: [{name: items, sync_mode: incremental}]\n",
    );
    let destination = fixture.write(
        "paged-destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: parquet\nwrite_mode: append\nschema: {type: object, properties: {id: {type: integer}, date: {type: string, format: date}}}\n",
    );
    let loaded = load_files(&source, &connection, &destination).unwrap();
    assert_eq!(
        loaded.commit_granularity,
        runnel_core::CommitGranularity::Window
    );
    let store = Store::default();
    let mut control = store.clone();
    let mut api = PaginatedWindows::default();
    let (manifest, _) = run_backfill(&loaded, &store, &mut control, "run-1", &mut api).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Failed);
    assert_eq!(
        api.0
            .iter()
            .map(|(day, second)| (day.as_str(), *second))
            .collect::<Vec<_>>(),
        [
            ("2024-01-01", false),
            ("2024-01-01", true),
            ("2024-01-02", false),
            ("2024-01-02", true)
        ]
    );
    assert_eq!(manifest.checkpoint_outputs.len(), 1);
    assert_eq!(manifest.checkpoint_outputs[0].records, 2);
    let view = committed(&mut control, &store, "parquet");
    assert_eq!(view.ids, [11, 12]);
    assert_eq!(view.cursor.as_deref(), Some("2024-01-01"));
}

/// With explicit `commit_granularity: run` a partitioned backfill publishes nothing before its end,
/// as before: a failed window commits no rows, and the next run reads the whole backfill again.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_partitioned_run_without_checkpoints_commits_only_at_its_end() {
    let fixture = FixtureDir::new();
    let loaded = backfill(&fixture, "run-only", "avro", true, "run");
    assert_eq!(
        loaded.commit_granularity,
        runnel_core::CommitGranularity::Run
    );
    let store = Store::default();
    let mut control = store.clone();
    let mut failing = DailyRecords {
        days: Vec::new(),
        fail_on: Some("2024-01-03"),
    };
    let (manifest, _) = run_backfill(&loaded, &store, &mut control, "run-1", &mut failing).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Failed);
    assert!(manifest.checkpoint_outputs.is_empty());
    let lost = committed(&mut control, &store, "avro");
    assert_eq!((lost.ids, lost.idle), (Vec::new(), true));
    let mut resumed = healthy();
    run_backfill(&loaded, &store, &mut control, "run-2", &mut resumed).unwrap();
    assert_eq!(
        resumed.days,
        ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04"]
    );
    let finished = committed(&mut control, &store, "avro");
    assert_eq!(
        (finished.ids, finished.cursor),
        (vec![1, 2, 3, 4], Some("2024-01-04".to_owned()))
    );
}

/// A child stream reads its parent's rows before its partitions, so its windows do not checkpoint:
/// the checkpoint setting still refuses it at load.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_stream_partitioned_by_routers_still_refuses_checkpoints() {
    let fixture = FixtureDir::new();
    let source = fixture.write(
        "routed-source.json",
        &SOURCE.replace(
            r#""requester":{"type":"HttpRequester","url":"https://example.invalid/items"},"#,
            r#""requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
      "partition_router":{"type":"ListPartitionRouter","values":["a","b"],"cursor_field":"partition"},"#,
        ),
    );
    let connection = fixture.write(
        "routed-connection.yaml",
        "id: synthetic\ncommit_granularity: window\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination = fixture.write(
        "routed-destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\ndate_partitioning: {source_path: [date], source_type: date}\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
    );
    let failure = load_files(&source, &connection, &destination)
        .err()
        .expect("a router-partitioned stream must not checkpoint");
    assert!(
        failure
            .0
            .iter()
            .any(|item| item.code == "RNL-COMMIT-GRANULARITY-INVALID"),
        "{:?}",
        failure.0.iter().map(|item| &item.code).collect::<Vec<_>>()
    );
}
