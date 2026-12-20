use super::*;
use chrono::Utc;
use runnel_core::commit::{
    ActiveRun, CommitControlPort, CursorCheckpoint, ManifestInputs, SourceSyncMode, WriteMode,
};
use runnel_core::destinations::{DestinationContract, StreamSelection};
use serde_json::Value;
use std::collections::BTreeMap;

fn active_run(run_id: &str, attempt_id: &str) -> ActiveRun {
    active_run_for_streams(run_id, attempt_id, &["pokemon"])
}

fn active_run_for_streams(run_id: &str, attempt_id: &str, streams: &[&str]) -> ActiveRun {
    let now = Utc::now();
    ActiveRun {
        repair_id: None,
        source_schema_observations: Default::default(),
        run_id: run_id.to_owned(),
        attempt_id: attempt_id.to_owned(),
        owner: "test-owner".to_owned(),
        fence: 1,
        lease_deadline: now + chrono::Duration::minutes(5),
        created_at: Some(now),
        manifest_inputs: ManifestInputs {
            schema_version: runnel_core::commit::MANIFEST_INPUTS_SCHEMA_VERSION,
            source_sha256: "a".repeat(64),
            source_semantic_sha256: "b".repeat(64),
            pipeline_sha256: "c".repeat(64),
            pipeline_semantic_sha256: "d".repeat(64),
            destination_sha256: "e".repeat(64),
            destination_semantic_sha256: "f".repeat(64),
            source_type: Some(runnel_core::sources::SourceType::API.as_str().into()),
            destination_type: DESTINATION_TYPE.into(),
            destination_bucket: String::new(),
            selected_streams: streams.len(),
            selected_stream_names: streams.iter().map(|name| (*name).to_owned()).collect(),
            runtime_execution_id: None,
        },
        cursor_boundaries: BTreeMap::new(),
        resolved_secret_versions: BTreeMap::new(),
    }
}

#[test]
fn duckdb_executes_transactional_local_sql() {
    let mut connection = open_in_memory().unwrap();
    let transaction = connection.transaction().unwrap();
    transaction
        .execute_batch("CREATE TABLE records (id BIGINT, payload VARCHAR);")
        .unwrap();
    transaction
        .execute(
            "INSERT INTO records VALUES (?, ?)",
            duckdb::params![1, "{}"],
        )
        .unwrap();
    transaction.commit().unwrap();

    let count: i64 = connection
        .query_row("SELECT COUNT(*) FROM records", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 1);
}

#[test]
fn control_store_uses_persistent_schema_when_temp_table_shadows_name() {
    use std::time::Duration;

    let mut store = DuckDbControlStore::in_memory().unwrap();
    store
        .connection()
        .lock()
        .unwrap()
        .execute_batch("CREATE TEMP TABLE runnel_control_objects (shadow VARCHAR);")
        .unwrap();

    let generation = store
        .create_immutable("control/test", b"payload".to_vec(), Duration::from_secs(1))
        .unwrap();
    let stored = store
        .read("control/test", Duration::from_secs(1))
        .unwrap()
        .unwrap();

    assert_eq!(generation, 1);
    assert_eq!(stored.generation, 1);
    assert_eq!(stored.bytes, b"payload");
}

/// Stage one record per stream key and publish a full-refresh overwrite.
fn publish_streams(
    control: &DuckDbControlStore,
    path: &std::path::Path,
    keys: &[&str],
) -> Result<DuckDbPublishReceipt, String> {
    use runnel_core::execution::{DestinationRecordSink, RecordSink};

    register().unwrap();
    let mut sink = control
        .record_sink(keys.iter().enumerate().map(|(index, key)| {
            (
                index,
                (*key).to_owned(),
                SourceSyncMode::FullRefresh,
                Vec::new(),
                None,
            )
        }))
        .unwrap();
    for index in 0..keys.len() {
        sink.page(index, &[serde_json::json!({"id": index})])
            .unwrap();
    }
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb",
        "path":path,
        "write_mode":"overwrite",
        "schema":{"type":"object"}
    }))
    .unwrap();
    sink.finish_selected(&BTreeMap::new()).unwrap().publish(
        &config,
        "keyed-pipeline",
        &active_run_for_streams("run-keyed", "attempt-keyed", keys),
        &BTreeMap::new(),
        &runnel_core::execution::Limits::default(),
        &runnel_core::execution::NeverCancelled,
        &runnel_core::execution::SystemClock::default(),
        std::time::Duration::ZERO,
        std::time::Duration::from_secs(30),
    )
}

#[test]
fn real_stream_keys_publish_under_the_stream_name_and_stay_readable() {
    let path = std::env::temp_dir().join(format!(
        "runnel-duckdb-keyed-{}-{}.duckdb",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap()
    ));
    let control = DuckDbControlStore::open(&path).unwrap();
    let published = publish_streams(&control, &path, &[r#"[null,"pokemon"]"#]).unwrap();
    assert_eq!(published.outputs[0].table, "runnel_pokemon");
    assert_eq!(published.record.outputs[0].target.table, "runnel_pokemon");
    drop(control);

    // The read-only handle `runnel status --database` uses must still find
    // the terminal record through the catalog-qualified control table.
    let read_only = DuckDbControlStore::open_read_only(&path).unwrap();
    let terminal = format!("{DUCKDB_COMMIT_PREFIX}/keyed-pipeline/run-keyed/attempt-keyed.json");
    let mut read_only = read_only;
    assert!(
        read_only
            .read(&terminal, std::time::Duration::from_secs(1))
            .unwrap()
            .is_some()
    );
    drop(read_only);
    let connection = open(&path).unwrap();
    let rows: i64 = connection
        .query_row("SELECT COUNT(*) FROM runnel_pokemon", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 1);
    drop(connection);
    for suffix in ["", ".wal"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
}

#[test]
fn table_names_that_collide_are_rejected_before_any_write() {
    let path = std::path::Path::new("memory.duckdb");
    // A stream named like the adapter's control table must not reach it.
    let control = DuckDbControlStore::in_memory().unwrap();
    assert_eq!(
        publish_streams(&control, path, &[r#"[null,"control_objects"]"#]).unwrap_err(),
        "table_name_conflict"
    );
    // Distinct keys that flatten to one table, ignoring case.
    let control = DuckDbControlStore::in_memory().unwrap();
    assert_eq!(
        publish_streams(&control, path, &[r#"["a","b_c"]"#, r#"["a_b","C"]"#]).unwrap_err(),
        "table_name_conflict"
    );
}

#[test]
fn dedup_modes_reject_records_without_a_primary_key_before_staging_them() {
    use runnel_core::execution::{DestinationRecordSink, ExecutionError, RecordSink};

    let control = DuckDbControlStore::in_memory().unwrap();
    let stream = || {
        [(
            0,
            "pokemon".to_owned(),
            SourceSyncMode::Incremental,
            vec![vec!["id".to_owned()]],
            None,
        )]
    };
    let mut sink = control
        .record_sink(stream())
        .unwrap()
        .with_required_primary_keys(true);
    sink.page(0, &[serde_json::json!({"id": 1, "name": "ok"})])
        .unwrap();
    // The second page starts at extraction position 1; the keyless record
    // is its second record, so position 2.
    let error = sink
        .page(
            0,
            &[
                serde_json::json!({"id": 2}),
                serde_json::json!({"id": null, "name": "secret-canary"}),
            ],
        )
        .unwrap_err();
    let ExecutionError::Mapping(error) = error else {
        panic!("expected a mapping diagnostic");
    };
    assert_eq!(error.code(), runnel_core::dedup::PRIMARY_KEY_MISSING_CODE);
    assert_eq!((error.stream_index(), error.record_index()), (0, 2));
    assert_eq!(error.path(), "/id");
    for rendered in [
        format!("{error:?}"),
        format!("{error}"),
        serde_json::to_string(&error).unwrap(),
    ] {
        assert!(!rendered.contains("secret-canary"), "{rendered}");
    }
    // The rejected page left nothing staged.
    let staged = sink.finish_selected(&BTreeMap::new()).unwrap();
    assert_eq!(staged.record_count(), 1);

    // Without a dedup mode the same record is accepted.
    let mut plain = control.record_sink(stream()).unwrap();
    plain
        .page(0, &[serde_json::json!({"name": "no key needed"})])
        .unwrap();
}

#[test]
fn run_lease_policy_outlives_the_run_deadline() {
    for deadline in [30_u64, 600, 86_400] {
        let policy = duckdb_run_lease_policy(deadline).unwrap();
        assert!(policy.ttl >= policy.run_deadline, "deadline {deadline}");
        assert_eq!(policy.run_deadline.as_secs(), deadline);
    }
}

#[test]
fn tables_are_named_after_the_stream_not_its_key() {
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb",
        "path":"memory.duckdb",
        "table_prefix":"runnel",
        "schema":{"type":"object"}
    }))
    .unwrap();
    assert_eq!(config.table_name(r#"[null,"pokemon"]"#), "runnel_pokemon");
    assert_eq!(
        config.table_name(r#"["v2","pokemon"]"#),
        "runnel_v2_pokemon"
    );
    assert_eq!(config.table_name("pokemon"), "runnel_pokemon");
}

#[test]
fn duckdb_rolls_back_an_uncommitted_transaction() {
    let mut connection = open_in_memory().unwrap();
    connection
        .execute_batch("CREATE TABLE records (id BIGINT);")
        .unwrap();
    {
        let transaction = connection.transaction().unwrap();
        transaction
            .execute("INSERT INTO records VALUES (?)", duckdb::params![1])
            .unwrap();
        transaction.rollback().unwrap();
    }
    let count: i64 = connection
        .query_row("SELECT COUNT(*) FROM records", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn read_only_status_open_does_not_create_a_missing_database() {
    let path = std::env::temp_dir().join(format!(
        "runnel-duckdb-read-only-{}.duckdb",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    assert!(DuckDbControlStore::open_read_only(&path).is_err());
    assert!(!path.exists());
}

#[test]
fn record_sink_stages_pages_in_duckdb_without_retaining_records() {
    use runnel_core::execution::{DestinationRecordSink, RecordSink};

    let connection = open_in_memory().unwrap();
    connection
        .execute_batch("CREATE TABLE main.runnel_stage (sentinel VARCHAR); INSERT INTO main.runnel_stage VALUES ('keep');")
        .unwrap();
    let mut sink = DuckDbRecordSink::new(
        connection,
        [(
            0,
            "pokemon".to_owned(),
            SourceSyncMode::FullRefresh,
            Vec::new(),
            None,
        )],
    )
    .unwrap();
    sink.page(0, &[serde_json::json!({"id": 132, "name": "ditto"})])
        .unwrap();
    let staged = sink.finish_selected(&BTreeMap::new()).unwrap();
    let sentinel: String = staged
        .with_staged_connection(|connection| {
            connection.query_row("SELECT sentinel FROM memory.main.runnel_stage", [], |row| {
                row.get(0)
            })
        })
        .unwrap()
        .unwrap();
    assert_eq!(sentinel, "keep");
    assert_eq!(staged.record_count(), 1);
    assert_eq!(
        staged.streams().get(&0).map(String::as_str),
        Some("pokemon")
    );
    let record: String = staged
        .with_staged_connection(|connection| {
            connection.query_row("SELECT data FROM runnel_stage", [], |row| row.get(0))
        })
        .unwrap()
        .unwrap();
    assert_eq!(record, r#"{"id":132,"name":"ditto"}"#);
}

#[test]
fn staged_run_publishes_full_refresh_rows_to_a_queryable_table() {
    use runnel_core::execution::{DestinationRecordSink, RecordSink};
    use std::time::{SystemTime, UNIX_EPOCH};

    register().unwrap();

    let path = std::env::temp_dir().join(format!(
        "runnel-duckdb-publish-{}-{}.duckdb",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let control = DuckDbControlStore::open(&path).unwrap();
    let mut sink = control
        .record_sink([(
            0,
            "pokemon".to_owned(),
            SourceSyncMode::FullRefresh,
            Vec::new(),
            None,
        )])
        .unwrap();
    sink.page(0, &[serde_json::json!({"id": 132, "name": "ditto"})])
        .unwrap();
    let staged = sink.finish_selected(&BTreeMap::new()).unwrap();
    let active = active_run("run-ditto-example", "attempt-1");
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb",
        "path":path,
        "write_mode":"overwrite",
        "schema":{"type":"object"}
    }))
    .unwrap();
    let clock = runnel_core::execution::SystemClock::default();
    let published = staged
        .publish(
            &config,
            "pokeapi-example",
            &active,
            &BTreeMap::new(),
            &runnel_core::execution::Limits::default(),
            &runnel_core::execution::NeverCancelled,
            &clock,
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(30),
        )
        .unwrap();
    assert_eq!(published.outputs[0].records, 1);

    // Reopening the database models a retry after the original writer has
    // exited. The stable run identity returns the durable receipt without
    // duplicating the staged rows.
    drop(control);
    let control = DuckDbControlStore::open(&path).unwrap();
    let mut retry_sink = control
        .record_sink([(
            0,
            "pokemon".to_owned(),
            SourceSyncMode::FullRefresh,
            Vec::new(),
            None,
        )])
        .unwrap();
    retry_sink
        .page(0, &[serde_json::json!({"id": 132, "name": "ditto"})])
        .unwrap();
    let replayed = retry_sink
        .finish_selected(&BTreeMap::new())
        .unwrap()
        .publish(
            &config,
            "pokeapi-example",
            &active,
            &BTreeMap::new(),
            &runnel_core::execution::Limits::default(),
            &runnel_core::execution::NeverCancelled,
            &clock,
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(30),
        )
        .unwrap();
    assert_eq!(replayed.outputs, published.outputs);
    assert_eq!(replayed.terminal_record, published.terminal_record);

    drop(control);
    let connection = open(&config.path).unwrap();
    let rows: i64 = connection
        .query_row("SELECT COUNT(*) FROM runnel_pokemon", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 1);
    let name: String = connection
        .query_row(
            "SELECT json_extract_string(_runnel_record_json, '$.name') FROM runnel_pokemon",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(name, "ditto");
    drop(connection);
    std::fs::remove_file(&config.path).unwrap();
}

#[test]
fn incremental_dedup_uses_cursor_then_current_run_then_position() {
    use runnel_core::execution::{DestinationRecordSink, RecordSink};

    register().unwrap();

    let mut control = DuckDbControlStore::in_memory().unwrap();
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb",
        "path":"memory.duckdb",
        "write_mode":"append_deduped",
        "schema":{
            "type":"object",
            "properties":{
                "id":{"type":"integer"},
                "name":{"type":"string"},
                "updated_at":{"type":"string", "format":"date-time"}
            }
        }
    }))
    .unwrap();
    let stream = || {
        (
            0,
            "pokemon".to_owned(),
            SourceSyncMode::Incremental,
            vec![vec!["id".to_owned()]],
            Some("updated_at".to_owned()),
        )
    };
    let publish = |control: &mut DuckDbControlStore, run_id: &str, records: &[Value]| {
        let mut sink = control.record_sink([stream()]).unwrap();
        sink.page(0, records).unwrap();
        let staged = sink.finish_selected(&BTreeMap::new()).unwrap();
        let active = active_run(run_id, &format!("attempt-{run_id}"));
        let clock = runnel_core::execution::SystemClock::default();
        staged
            .publish(
                &config,
                "pokemon-pipeline",
                &active,
                &BTreeMap::new(),
                &runnel_core::execution::Limits::default(),
                &runnel_core::execution::NeverCancelled,
                &clock,
                std::time::Duration::ZERO,
                std::time::Duration::from_secs(30),
            )
            .unwrap();
    };

    publish(
        &mut control,
        "run-one",
        &[
            serde_json::json!({"id":1, "name":"cursor-winner", "updated_at":"2024-01-02T00:00:00Z"}),
            serde_json::json!({"id":2, "name":"prior-run", "updated_at":"2024-01-03T00:00:00Z"}),
        ],
    );
    publish(
        &mut control,
        "run-two",
        &[
            serde_json::json!({"id":1, "name":"older-cursor", "updated_at":"2024-01-01T00:00:00Z"}),
            serde_json::json!({"id":2, "name":"current-run", "updated_at":"2024-01-03T00:00:00Z"}),
        ],
    );

    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let rows: i64 = connection
        .query_row("SELECT COUNT(*) FROM runnel_pokemon", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 2);
    let winners: Vec<(i64, String)> = {
        let mut statement = connection.prepare(
            "SELECT CAST(json_extract_string(_runnel_record_json, '$.id') AS BIGINT), json_extract_string(_runnel_record_json, '$.name') FROM runnel_pokemon ORDER BY CAST(json_extract_string(_runnel_record_json, '$.id') AS BIGINT)",
        ).unwrap();
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert_eq!(
        winners,
        [
            (1, "cursor-winner".to_owned()),
            (2, "current-run".to_owned())
        ]
    );
}

/// Publish `records` as one run of a deduplicated `items` stream.
fn publish_deduped(
    control: &mut DuckDbControlStore,
    write_mode: &str,
    source_mode: SourceSyncMode,
    run_id: &str,
    records: &[Value],
) {
    try_publish_deduped(control, write_mode, source_mode, run_id, records).unwrap();
}

fn try_publish_deduped(
    control: &mut DuckDbControlStore,
    write_mode: &str,
    source_mode: SourceSyncMode,
    run_id: &str,
    records: &[Value],
) -> Result<(), String> {
    use runnel_core::execution::{DestinationRecordSink, RecordSink};

    register().unwrap();
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb",
        "path":"memory.duckdb",
        "write_mode":write_mode,
        "schema":{"type":"object","properties":{
            "id":{"type":"integer"},"name":{"type":"string"},"version":{"type":"integer"}
        }}
    }))
    .unwrap();
    let cursor = (source_mode == SourceSyncMode::Incremental).then(|| "version".to_owned());
    let mut sink = control
        .record_sink([(
            0,
            "items".to_owned(),
            source_mode,
            vec![vec!["id".to_owned()]],
            cursor,
        )])
        .unwrap();
    sink.page(0, records).unwrap();
    sink.finish_selected(&BTreeMap::new())
        .unwrap()
        .publish(
            &config,
            "items-pipeline",
            &active_run_for_streams(run_id, &format!("attempt-{run_id}"), &["items"]),
            &BTreeMap::new(),
            &runnel_core::execution::Limits::default(),
            &runnel_core::execution::NeverCancelled,
            &runnel_core::execution::SystemClock::default(),
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(30),
        )
        .map(|_| ())
}

#[test]
fn a_cloud_database_path_is_rejected_offline() {
    for path in [
        "md:analytics",
        "MD:analytics",
        "motherduck:analytics",
        "s3://bucket/db.duckdb",
    ] {
        let parsed = DestinationConfig::parse(&serde_json::json!({
            "type":"duckdb", "path":path, "schema":{"type":"object"}
        }));
        assert_eq!(parsed.err().as_deref(), Some("/path"), "{path}");
    }
    assert!(
        DestinationConfig::parse(&serde_json::json!({
            "type":"duckdb", "path":"./data/local.duckdb", "schema":{"type":"object"}
        }))
        .is_ok()
    );
}

struct AlwaysCancelled;

impl runnel_core::execution::CancellationPort for AlwaysCancelled {
    fn is_cancelled(&self) -> bool {
        true
    }

    fn fork_for_worker(&self) -> Option<Box<dyn runnel_core::execution::CancellationPort + Send>> {
        Some(Box::new(AlwaysCancelled))
    }
}

/// Stage two keyed rows and publish them with the given limits and
/// cancellation, returning the publish error.
fn publish_two_rows_expecting_error(
    control: &mut DuckDbControlStore,
    limits: &runnel_core::execution::Limits,
    cancellation: &dyn runnel_core::execution::CancellationPort,
) -> String {
    use runnel_core::execution::{DestinationRecordSink, RecordSink};

    register().unwrap();
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb", "path":"memory.duckdb", "write_mode":"overwrite_deduped",
        "schema":{"type":"object","properties":{"id":{"type":"integer"}}}
    }))
    .unwrap();
    let mut sink = control
        .record_sink([(
            0,
            "items".to_owned(),
            SourceSyncMode::FullRefresh,
            vec![vec!["id".to_owned()]],
            None,
        )])
        .unwrap();
    sink.page(
        0,
        &[serde_json::json!({"id":1}), serde_json::json!({"id":2})],
    )
    .unwrap();
    let published = sink.finish_selected(&BTreeMap::new()).unwrap().publish(
        &config,
        "items-pipeline",
        &active_run_for_streams("run-one", "attempt-one", &["items"]),
        &BTreeMap::new(),
        limits,
        cancellation,
        &runnel_core::execution::SystemClock::default(),
        std::time::Duration::ZERO,
        std::time::Duration::from_secs(30),
    );
    match published {
        Err(error) => error,
        Ok(_) => panic!("the publish must fail"),
    }
}

fn table_exists(control: &DuckDbControlStore, table: &str) -> bool {
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    connection
        .query_row(
            "SELECT COUNT(*) > 0 FROM duckdb_tables() WHERE table_name = ?",
            duckdb::params![table],
            |row| row.get(0),
        )
        .unwrap()
}

#[test]
fn a_deduplicated_publish_over_the_record_limit_fails_and_leaves_no_table() {
    let mut control = DuckDbControlStore::in_memory().unwrap();
    let limits = runnel_core::execution::Limits {
        records: 1,
        ..runnel_core::execution::Limits::default()
    };
    let error = publish_two_rows_expecting_error(
        &mut control,
        &limits,
        &runnel_core::execution::NeverCancelled,
    );
    assert_eq!(error, "deduplication_limit_exceeded");
    assert!(!table_exists(&control, "runnel_items"));
}

#[test]
fn a_cancelled_publish_rolls_back_tables_and_state() {
    let mut control = DuckDbControlStore::in_memory().unwrap();
    let error = publish_two_rows_expecting_error(
        &mut control,
        &runnel_core::execution::Limits::default(),
        &AlwaysCancelled,
    );
    assert_eq!(error, "cancelled");
    assert!(!table_exists(&control, "runnel_items"));
}

fn item_rows(control: &DuckDbControlStore) -> Vec<(i64, String, i64)> {
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let mut statement = connection
        .prepare("SELECT CAST(json_extract_string(_runnel_record_json, '$.id') AS BIGINT), json_extract_string(_runnel_record_json, '$.name'), rowid FROM runnel_items ORDER BY 1")
        .unwrap();
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn append_deduped_upserts_only_the_keys_of_the_run() {
    let mut control = DuckDbControlStore::in_memory().unwrap();
    let row = |id: i64, name: &str, version: i64| serde_json::json!({"id":id,"name":name,"version":version});
    publish_deduped(
        &mut control,
        "append_deduped",
        SourceSyncMode::Incremental,
        "run-one",
        &[row(1, "one", 1), row(2, "two", 1), row(3, "three", 1)],
    );
    let before = item_rows(&control);
    publish_deduped(
        &mut control,
        "append_deduped",
        SourceSyncMode::Incremental,
        "run-two",
        &[
            row(1, "one-newer", 2),
            row(2, "two-stale", 0),
            row(4, "four", 1),
        ],
    );
    let after = item_rows(&control);
    let names: Vec<_> = after
        .iter()
        .map(|(id, name, _)| (*id, name.as_str()))
        .collect();
    assert_eq!(
        names,
        [(1, "one-newer"), (2, "two"), (3, "three"), (4, "four")]
    );
    // Rows the run did not change keep their physical row: the table is
    // not deleted and rewritten.
    assert_eq!(after[2].2, before[2].2);
    assert_eq!(after[1].2, before[1].2);
}

#[test]
fn overwrite_deduped_drops_missing_keys_and_keeps_unchanged_rows() {
    let mut control = DuckDbControlStore::in_memory().unwrap();
    let row = |id: i64, name: &str| serde_json::json!({"id":id,"name":name});
    publish_deduped(
        &mut control,
        "overwrite_deduped",
        SourceSyncMode::FullRefresh,
        "run-one",
        &[row(1, "one"), row(2, "two"), row(3, "three")],
    );
    let before = item_rows(&control);
    publish_deduped(
        &mut control,
        "overwrite_deduped",
        SourceSyncMode::FullRefresh,
        "run-two",
        &[row(2, "two"), row(3, "three-new"), row(3, "three-newest")],
    );
    let after = item_rows(&control);
    let names: Vec<_> = after
        .iter()
        .map(|(id, name, _)| (*id, name.as_str()))
        .collect();
    assert_eq!(names, [(2, "two"), (3, "three-newest")]);
    assert_eq!(after[0].2, before[1].2);
}

/// What a plain-mode run leaves: the key index is gone and rows can repeat a key.
fn simulate_plain_mode_rows(control: &DuckDbControlStore, rows: &[(i64, &str)]) {
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    connection
        .execute_batch("DROP INDEX runnel_items__runnel_key;")
        .unwrap();
    for (id, name) in rows {
        connection
            .execute(
                "INSERT INTO runnel_items (id, name, _runnel_record_json) VALUES (?, ?, CAST(? AS JSON))",
                duckdb::params![id, name, format!(r#"{{"id":{id},"name":"{name}"}}"#)],
            )
            .unwrap();
    }
}

#[test]
fn overwrite_deduped_replaces_rows_a_plain_mode_left() {
    let mut control = DuckDbControlStore::in_memory().unwrap();
    let row = |id: i64, name: &str| serde_json::json!({"id":id,"name":name});
    publish_deduped(
        &mut control,
        "overwrite_deduped",
        SourceSyncMode::FullRefresh,
        "run-one",
        &[row(1, "one")],
    );
    simulate_plain_mode_rows(&control, &[(1, "stale"), (9, "gone")]);
    publish_deduped(
        &mut control,
        "overwrite_deduped",
        SourceSyncMode::FullRefresh,
        "run-two",
        &[row(2, "two")],
    );
    let names: Vec<_> = item_rows(&control)
        .into_iter()
        .map(|(id, name, _)| (id, name))
        .collect();
    assert_eq!(names, [(2, "two".to_owned())]);
}

#[test]
fn append_deduped_keys_the_rows_a_plain_mode_left_so_they_conflict() {
    let mut control = DuckDbControlStore::in_memory().unwrap();
    let row = |id: i64, name: &str| serde_json::json!({"id":id,"name":name});
    publish_deduped(
        &mut control,
        "append_deduped",
        SourceSyncMode::Incremental,
        "run-one",
        &[row(1, "one")],
    );
    simulate_plain_mode_rows(&control, &[(2, "plain")]);
    publish_deduped(
        &mut control,
        "append_deduped",
        SourceSyncMode::Incremental,
        "run-two",
        &[row(2, "two")],
    );
    let names: Vec<_> = item_rows(&control)
        .into_iter()
        .map(|(id, name, _)| (id, name))
        .collect();
    assert_eq!(names, [(1, "one".to_owned()), (2, "two".to_owned())]);
}

#[test]
fn append_deduped_refuses_rows_a_plain_mode_left_with_a_repeated_key() {
    let mut control = DuckDbControlStore::in_memory().unwrap();
    let row = |id: i64, name: &str| serde_json::json!({"id":id,"name":name});
    publish_deduped(
        &mut control,
        "append_deduped",
        SourceSyncMode::Incremental,
        "run-one",
        &[row(1, "one")],
    );
    simulate_plain_mode_rows(&control, &[(1, "repeat")]);
    let error = try_publish_deduped(
        &mut control,
        "append_deduped",
        SourceSyncMode::Incremental,
        "run-two",
        &[row(3, "three")],
    )
    .unwrap_err();
    assert_eq!(error, "deduplication_key_conflict");
    // The refused run changed nothing.
    assert_eq!(item_rows(&control).len(), 2);
}

fn staging_rows(control: &DuckDbControlStore, run_id: &str) -> i64 {
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    connection
        .query_row(
            "SELECT COUNT(*) FROM runnel_staging_rows WHERE run_id = ?",
            duckdb::params![run_id],
            |row| row.get(0),
        )
        .unwrap()
}

fn staging_sink(control: &DuckDbControlStore) -> DuckDbRecordSink {
    register().unwrap();
    control
        .record_sink([(
            0,
            "items".to_owned(),
            SourceSyncMode::FullRefresh,
            Vec::new(),
            None,
        )])
        .unwrap()
}

#[test]
fn durable_staging_is_reused_only_when_its_digest_verifies() {
    use runnel_core::execution::{DestinationRecordSink, RecordSink};

    let control = DuckDbControlStore::in_memory().unwrap();
    let boundaries = BTreeMap::from([("items".to_owned(), "a".repeat(64))]);
    let mut sink = staging_sink(&control);
    sink.page(
        0,
        &[serde_json::json!({"id":1}), serde_json::json!({"id":2})],
    )
    .unwrap();
    let staged = sink.finish_selected(&BTreeMap::new()).unwrap();
    staged
        .persist_staging("run-1", "identity", &boundaries, &BTreeMap::new())
        .unwrap();
    assert_eq!(staging_rows(&control, "run-1"), 2);

    // A new process starts with an empty temporary stage and loads the copy.
    let mut retry = staging_sink(&control);
    let manifest = retry.resume_staging("run-1", "identity").unwrap().unwrap();
    assert_eq!(manifest.rows, 2);
    assert_eq!(manifest.cursor_boundaries, boundaries);
    let staged = retry.finish_selected(&BTreeMap::new()).unwrap();
    assert_eq!(staged.record_count(), 2);

    // Another destination identity never reuses it, and discards it.
    let mut other = staging_sink(&control);
    assert!(other.resume_staging("run-1", "other").unwrap().is_none());
    assert_eq!(staging_rows(&control, "run-1"), 0);

    // A row changed after the copy fails the digest and extracts again.
    let mut sink = staging_sink(&control);
    sink.page(0, &[serde_json::json!({"id":1})]).unwrap();
    sink.finish_selected(&BTreeMap::new())
        .unwrap()
        .persist_staging("run-2", "identity", &boundaries, &BTreeMap::new())
        .unwrap();
    control
        .connection()
        .lock()
        .unwrap()
        .execute("UPDATE runnel_staging_rows SET data = '{\"id\":9}'", [])
        .unwrap();
    let mut tampered = staging_sink(&control);
    assert!(
        tampered
            .resume_staging("run-2", "identity")
            .unwrap()
            .is_none()
    );
    assert_eq!(staging_rows(&control, "run-2"), 0);
    assert_eq!(
        tampered
            .finish_selected(&BTreeMap::new())
            .unwrap()
            .record_count(),
        0
    );
}

#[test]
fn staging_of_other_runs_is_discarded_and_a_commit_removes_its_own() {
    use runnel_core::execution::{DestinationRecordSink, RecordSink};

    let control = DuckDbControlStore::in_memory().unwrap();
    let persist = |run_id: &str| {
        let mut sink = staging_sink(&control);
        sink.page(0, &[serde_json::json!({"id":1})]).unwrap();
        sink.partition_states_evicted(0, 17);
        // Replacing cumulative snapshots must not double count checkpoint totals.
        sink.source_schema_observations(&BTreeMap::from([(
            0,
            runnel_core::execution::SourceSchemaObservation {
                examined: 1,
                matching: 1,
                mismatching: 0,
            },
        )]));
        sink.source_schema_observations(&BTreeMap::from([(
            0,
            runnel_core::execution::SourceSchemaObservation {
                examined: 3,
                matching: 2,
                mismatching: 1,
            },
        )]));
        sink.windows_remaining(0);
        sink.finish_selected(&BTreeMap::new())
            .unwrap()
            .persist_staging(run_id, "identity", &BTreeMap::new(), &BTreeMap::new())
            .unwrap();
    };
    persist("abandoned");
    persist("run-keep");
    {
        let mut sink = staging_sink(&control);
        sink.page(0, &[serde_json::json!({"id":2})]).unwrap();
        sink.finish_selected(&BTreeMap::new())
            .unwrap()
            .discard_other_staging("run-keep")
            .unwrap();
    }
    assert_eq!(staging_rows(&control, "abandoned"), 0);
    assert_eq!(staging_rows(&control, "run-keep"), 1);

    // Publishing the run removes its staging in the commit transaction.
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb","path":"memory.duckdb","write_mode":"overwrite","schema":{"type":"object"}
    }))
    .unwrap();
    let mut sink = staging_sink(&control);
    let manifest = sink
        .resume_staging("run-keep", "identity")
        .unwrap()
        .unwrap();
    assert_eq!(manifest.rows, 1);
    assert_eq!(manifest.partition_states_evicted, 17);
    assert_eq!(manifest.source_schema_observations[&0].examined, 3);
    assert!(manifest.windows_remaining);
    let receipt = sink
        .finish_selected(&BTreeMap::new())
        .unwrap()
        .publish(
            &config,
            "keyed-pipeline",
            &active_run_for_streams("run-keep", "attempt-2", &["items"]),
            &BTreeMap::new(),
            &runnel_core::execution::Limits::default(),
            &runnel_core::execution::NeverCancelled,
            &runnel_core::execution::SystemClock::default(),
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(30),
        )
        .unwrap();
    assert_eq!(receipt.record.partition_states_evicted, 17);
    assert!(receipt.record.windows_remaining);
    use runnel_core::commit::TerminalRecordReader;
    let recovered = DuckDbTerminalRecords
        .run_manifest(
            &receipt.terminal_record,
            &serde_json::to_vec(&receipt.record).unwrap(),
            "keyed-pipeline",
            "run-keep",
        )
        .unwrap();
    assert_eq!(recovered.partition_states_evicted, 17);
    assert_eq!(
        recovered.source_schema_observations["items"],
        runnel_core::execution::SourceSchemaObservation {
            examined: 3,
            matching: 2,
            mismatching: 1
        }
    );
    assert!(recovered.windows_remaining);
    assert_eq!(staging_rows(&control, "run-keep"), 0);
    let published: i64 = control
        .connection()
        .lock()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM runnel_items", [], |row| row.get(0))
        .unwrap();
    assert_eq!(published, 1);
}

#[test]
fn destination_config_maps_all_supported_sync_mode_pairs() {
    let pairs = [
        (SourceSyncMode::FullRefresh, "append", WriteMode::Append),
        (
            SourceSyncMode::FullRefresh,
            "overwrite",
            WriteMode::Overwrite,
        ),
        (
            SourceSyncMode::FullRefresh,
            "overwrite_deduped",
            WriteMode::OverwriteDeduped,
        ),
        (SourceSyncMode::Incremental, "append", WriteMode::Append),
        (
            SourceSyncMode::Incremental,
            "append_deduped",
            WriteMode::AppendDeduped,
        ),
    ];
    for (source_mode, write_mode, expected) in pairs {
        let config = DestinationConfig::parse(&serde_json::json!({
            "type":"duckdb",
            "path":"/tmp/runnel.duckdb",
            "write_mode":write_mode,
            "schema":{"type":"object"}
        }))
        .unwrap();
        assert_eq!(config.mode_for_source(source_mode).unwrap(), expected);
    }
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb",
        "path":"/tmp/runnel.duckdb",
        "schema":{"type":"object"}
    }))
    .unwrap();
    assert_eq!(config.table_prefix, "runnel");
    assert!(config.mode_for_source(SourceSyncMode::Incremental).is_err());
    for (write_mode, mode) in [
        ("append_deduped", SourceSyncMode::FullRefresh),
        ("overwrite_deduped", SourceSyncMode::Incremental),
    ] {
        let config = DestinationConfig::parse(&serde_json::json!({
            "type":"duckdb",
            "path":"/tmp/runnel.duckdb",
            "write_mode":write_mode,
            "schema":{"type":"object"}
        }))
        .unwrap();
        assert!(config.mode_for_source(mode).is_err());
    }
}

#[test]
fn all_supported_mode_pairs_publish_rows_cursors_and_terminal_receipts() {
    register().unwrap();
    use runnel_core::execution::{DestinationRecordSink, RecordSink};

    let cases = [
        (SourceSyncMode::FullRefresh, "append", WriteMode::Append, 2),
        (
            SourceSyncMode::FullRefresh,
            "overwrite",
            WriteMode::Overwrite,
            2,
        ),
        (
            SourceSyncMode::FullRefresh,
            "overwrite_deduped",
            WriteMode::OverwriteDeduped,
            1,
        ),
        (SourceSyncMode::Incremental, "append", WriteMode::Append, 2),
        (
            SourceSyncMode::Incremental,
            "append_deduped",
            WriteMode::AppendDeduped,
            1,
        ),
    ];
    let schema = serde_json::json!({
        "type":"object",
        "properties":{
            "id":{"type":"integer"},
            "name":{"type":"string"},
            "updated_at":{"type":"string", "format":"date-time"}
        }
    });
    let records = [
        serde_json::json!({"id":1,"name":"older","updated_at":"2024-01-01T00:00:00Z"}),
        serde_json::json!({"id":1,"name":"newer","updated_at":"2024-01-02T00:00:00Z"}),
    ];

    for (case_index, (source_mode, destination_mode, expected_mode, expected_rows)) in
        cases.into_iter().enumerate()
    {
        let pipeline_id = format!("mode-pipeline-{case_index}");
        let run_id = format!("mode-run-{case_index}");
        let attempt_id = "attempt-1";
        let deduped = destination_mode.ends_with("deduped");
        let stream = (
            0,
            "pokemon".to_owned(),
            source_mode,
            if deduped {
                vec![vec!["id".to_owned()]]
            } else {
                Vec::new()
            },
            deduped.then(|| "updated_at".to_owned()),
        );
        let control = DuckDbControlStore::in_memory().unwrap();
        let mut sink = control.record_sink([stream]).unwrap();
        sink.page(0, &records).unwrap();
        let staged = sink.finish_selected(&BTreeMap::new()).unwrap();
        let config = DestinationConfig::parse(&serde_json::json!({
            "type":"duckdb",
            "path":"in-memory.duckdb",
            "table_prefix":"runnel",
            "write_mode":destination_mode,
            "schema":schema.clone()
        }))
        .unwrap();
        assert_eq!(config.mode_for_source(source_mode).unwrap(), expected_mode);
        let checkpoints = if source_mode == SourceSyncMode::Incremental {
            BTreeMap::from([(
                0,
                CursorCheckpoint {
                    boundary_records: Default::default(),
                    http_validators: None,
                    schema_version: runnel_core::commit::CURSOR_STATE_SCHEMA_VERSION,
                    kind: runnel_core::commit::CursorStateKind::Datetime,
                    identity: runnel_core::commit::CursorIdentity {
                        manifest_version: "v1".to_owned(),
                        manifest_sha256: "a".repeat(64),
                        cursor_definition_sha256: "b".repeat(64),
                        cursor_meaning: None,
                    },
                    sync_mode: SourceSyncMode::Incremental,
                    value: serde_json::json!("2024-01-02T00:00:00Z"),
                    previous: None,
                },
            )])
        } else {
            BTreeMap::new()
        };
        let active = active_run(&run_id, attempt_id);
        let clock = runnel_core::execution::SystemClock::default();
        let receipt = staged
            .publish(
                &config,
                &pipeline_id,
                &active,
                &checkpoints,
                &runnel_core::execution::Limits::default(),
                &runnel_core::execution::NeverCancelled,
                &clock,
                std::time::Duration::ZERO,
                std::time::Duration::from_secs(30),
            )
            .unwrap();

        let connection = control.connection();
        let connection = connection.lock().unwrap();
        let rows: i64 = connection
            .query_row("SELECT COUNT(*) FROM main.runnel_pokemon", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rows, expected_rows, "{source_mode:?} + {destination_mode}");
        if deduped {
            let winner: String = connection
                .query_row(
                    "SELECT json_extract_string(_runnel_record_json, '$.name') FROM main.runnel_pokemon",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(winner, "newer", "{source_mode:?} + {destination_mode}");
        }
        let terminal_rows: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM main.runnel_control_objects WHERE path = ?",
                duckdb::params![receipt.terminal_record.path.as_str()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(terminal_rows, 1);
        if source_mode == SourceSyncMode::Incremental {
            let cursor_rows: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM main.runnel__runnel_state WHERE pipeline_id = ? AND stream_name = ?",
                    duckdb::params![pipeline_id, "pokemon"],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(cursor_rows, 1);
            assert_eq!(receipt.record.cursor_states.len(), 1);
        } else {
            assert!(receipt.record.cursor_states.is_empty());
        }
    }
}

#[test]
fn required_cursor_validation_preserves_explicit_nullable_and_optional_contracts() {
    use runnel_core::execution::{ExecutionError, RecordSink};
    use serde_json::json;
    for (required, nullable) in [(true, true), (true, false), (false, false)] {
        let control = DuckDbControlStore::in_memory().unwrap();
        let mut schema = json!({"type":"object","properties":{
            "updated_at":{"type":"string","format":"date-time"}
        }});
        if required {
            schema["required"] = json!(["updated_at"]);
        }
        if nullable {
            schema["properties"]["updated_at"]["type"] = json!(["string", "null"]);
        }
        let mut sink = control
            .record_sink([(
                0,
                "items".to_owned(),
                SourceSyncMode::Incremental,
                vec![vec!["id".to_owned()]],
                Some("updated_at".to_owned()),
            )])
            .unwrap()
            .with_required_cursors(&schema);
        for (row, accepts) in [
            (
                json!({"id":1,"updated_at":"2026-10-29T11:00:00.123456+01:00"}),
                true,
            ),
            (json!({"id":2,"updated_at":null}), !required || nullable),
            (json!({"id":3}), !required),
            (json!({"id":4,"updated_at":"2026-10-29"}), !required),
        ] {
            let result = sink.page(0, &[row]);
            assert_eq!(
                result.is_ok(),
                accepts,
                "required={required}, nullable={nullable}"
            );
            if let Err(ExecutionError::Mapping(error)) = result {
                assert_eq!(error.code(), "RNL-DEDUP-CURSOR-INVALID");
                assert_eq!(error.path(), "/updated_at");
            }
        }
    }
}

#[test]
fn invalid_cursor_rolls_back_output_checkpoint_and_terminal_receipt() {
    use runnel_core::execution::{DestinationRecordSink, RecordSink};

    let control = DuckDbControlStore::in_memory().unwrap();
    let mut sink = control
        .record_sink([(
            0,
            "pokemon".to_owned(),
            SourceSyncMode::Incremental,
            vec![vec!["id".to_owned()]],
            Some("updated_at".to_owned()),
        )])
        .unwrap();
    sink.page(
        0,
        &[serde_json::json!({
            "id":1,
            "name":"bad-cursor",
            "updated_at":"not-a-timestamp"
        })],
    )
    .unwrap();
    let staged = sink.finish_selected(&BTreeMap::new()).unwrap();
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb",
        "path":"in-memory.duckdb",
        "table_prefix":"runnel",
        "write_mode":"append_deduped",
        "schema":{
            "type":"object",
            "properties":{
                "id":{"type":"integer"},
                "name":{"type":"string"},
                "updated_at":{"type":"string", "format":"date-time"}
            }
        }
    }))
    .unwrap();
    let checkpoints = BTreeMap::from([(
        0,
        CursorCheckpoint {
            boundary_records: Default::default(),
            http_validators: None,
            schema_version: runnel_core::commit::CURSOR_STATE_SCHEMA_VERSION,
            kind: runnel_core::commit::CursorStateKind::Datetime,
            identity: runnel_core::commit::CursorIdentity {
                manifest_version: "v1".to_owned(),
                manifest_sha256: "a".repeat(64),
                cursor_definition_sha256: "b".repeat(64),
                cursor_meaning: None,
            },
            sync_mode: SourceSyncMode::Incremental,
            value: serde_json::json!("2024-01-02T00:00:00Z"),
            previous: None,
        },
    )]);
    let active = active_run("run-invalid-cursor", "attempt-1");
    let clock = runnel_core::execution::SystemClock::default();

    let error = staged
        .publish(
            &config,
            "invalid-cursor-pipeline",
            &active,
            &checkpoints,
            &runnel_core::execution::Limits::default(),
            &runnel_core::execution::NeverCancelled,
            &clock,
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(30),
        )
        .unwrap_err();
    assert_eq!(error, "cursor_value_invalid");

    let connection = control.connection();
    let connection = connection.lock().unwrap();
    for table in ["runnel_pokemon", "runnel__runnel_state"] {
        let table_count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'main' AND table_name = ?",
                duckdb::params![table],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(table_count, 0, "{table} should be rolled back");
    }
    let terminal_count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM main.runnel_control_objects WHERE path = ?",
            duckdb::params![
                "duckdb-commits/invalid-cursor-pipeline/run-invalid-cursor/attempt-1.json"
            ],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(terminal_count, 0);
}

#[test]
fn destination_contract_rejects_incremental_overwrite_offline() {
    let destination = serde_json::json!({
        "type":"duckdb",
        "path":"must-not-be-opened.duckdb",
        "write_mode":"overwrite",
        "schema":{"type":"object"}
    });
    let streams = [StreamSelection {
        index: 0,
        name: None,
        sync_mode: Some("incremental".to_owned()),
        primary_key: Ok(None),
        cursor: None,
    }];

    let diagnostics = DuckDbDestinationContract.validate(&destination, &streams);

    assert_eq!(diagnostics.len(), 1);
    assert_eq!(diagnostics[0].code, "RNL-SYNC-DESTINATION-INCOMPATIBLE");
}

#[test]
fn destination_config_rejects_urls_and_invalid_schemas_before_opening_a_database() {
    for path in [
        "",
        ":memory:",
        "https://example.invalid/db.duckdb",
        "file:///tmp/x",
    ] {
        assert!(
            DestinationConfig::parse(&serde_json::json!({
                "type":"duckdb",
                "path":path,
                "schema":{"type":"object"}
            }))
            .is_err()
        );
    }
    assert!(
        DestinationConfig::parse(&serde_json::json!({
            "type":"duckdb",
            "path":"local.duckdb",
            "schema":{"type":"integer"}
        }))
        .is_err()
    );
}
#[test]
fn checkpoint_schema_snapshots_survive_failure_and_expiry_without_double_counting() {
    use runnel_core::commit::{
        TerminalStatus, claim_run_with_manifest_inputs, finish_failed_run, read_run_manifest,
        recover_expired_run,
    };
    use runnel_core::execution::{RecordSink, SourceSchemaObservation};
    register().unwrap();
    for expire in [false, true] {
        let mut control = DuckDbControlStore::in_memory().unwrap();
        let active = active_run_for_streams("schema-checkpoint", "attempt", &["items"]);
        let created = active.created_at.unwrap();
        let timeout = std::time::Duration::from_secs(1);
        let policy = duckdb_run_lease_policy(60).unwrap();
        let (mut generation, fence) = claim_run_with_manifest_inputs(
            &mut control,
            "conn",
            &active.run_id,
            &active.attempt_id,
            "worker",
            created,
            policy,
            timeout,
            active.manifest_inputs,
        )
        .unwrap();
        let config = DestinationConfig::parse(&serde_json::json!({"type":"duckdb","path":"memory.duckdb","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}}})).unwrap();
        let mut sink = control
            .record_sink([(
                0,
                "items".into(),
                SourceSyncMode::Incremental,
                Vec::new(),
                None,
            )])
            .unwrap()
            .with_checkpoint_commits(config, "conn");
        for (position, examined) in [(1, 2), (2, 5)] {
            sink.page(0, &[serde_json::json!({"id":position})]).unwrap();
            sink.source_schema_observations(&BTreeMap::from([(
                0,
                SourceSchemaObservation {
                    examined,
                    matching: examined - 1,
                    mismatching: 1,
                },
            )]));
            let checkpoint = CursorCheckpoint {
                boundary_records: Default::default(),
                http_validators: None,
                schema_version: runnel_core::commit::CURSOR_STATE_SCHEMA_VERSION,
                kind: runnel_core::commit::CursorStateKind::Datetime,
                identity: runnel_core::commit::CursorIdentity {
                    manifest_version: "v1".into(),
                    manifest_sha256: "a".repeat(64),
                    cursor_definition_sha256: "b".repeat(64),
                    cursor_meaning: None,
                },
                sync_mode: SourceSyncMode::Incremental,
                value: serde_json::json!(format!("2026-01-0{position}")),
                previous: None,
            };
            if expire && position == 1 {
                let calls = std::cell::Cell::new(0);
                let clock = || {
                    let call = calls.get();
                    calls.set(call + 1);
                    if call == 0 {
                        created
                    } else {
                        created + chrono::Duration::seconds(121)
                    }
                };
                assert!(
                    sink.checkpoint_with_clock(0, &checkpoint, Some(generation), &clock)
                        .is_err()
                );
                assert_eq!(calls.get(), 3);
                let stored = control
                    .read(&runnel_core::commit::pointer_path("conn"), timeout)
                    .unwrap()
                    .unwrap();
                assert_eq!(stored.generation, generation);
                let pointer: runnel_core::commit::CommitPointer =
                    serde_json::from_slice(&stored.bytes).unwrap();
                assert!(pointer.cursor_states.is_empty());
            }
            generation = sink
                .checkpoint_with_clock(0, &checkpoint, Some(generation), &|| created)
                .unwrap()
                .unwrap();
        }
        drop(sink);
        let rows: i64 = control
            .connection()
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM runnel_items", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 2);
        let manifest = if expire {
            recover_expired_run(
                &mut control,
                "conn",
                created + chrono::Duration::seconds(121),
                timeout,
            )
            .unwrap()
            .unwrap()
        } else {
            finish_failed_run(
                &mut control,
                "conn",
                "schema-checkpoint",
                "attempt",
                "worker",
                fence,
                created + chrono::Duration::seconds(1),
                TerminalStatus::Failed,
                Some("execution_failed"),
                timeout,
            )
            .unwrap();
            read_run_manifest(&mut control, "conn", "schema-checkpoint", timeout).unwrap()
        };
        assert_eq!(
            manifest.source_schema_observations["items"],
            SourceSchemaObservation {
                examined: 5,
                matching: 4,
                mismatching: 1
            }
        );
    }
}

fn widening(field: &str, old: &str, new: &str) -> runnel_core::schema_drift::Change {
    runnel_core::schema_drift::Change {
        class: runnel_core::schema_drift::DriftClass::Widening,
        field: field.to_owned(),
        old_type: Some(old.to_owned()),
        new_type: Some(new.to_owned()),
    }
}

/// Make the table of the `items` stream fit `schema`, as a run's publication does, and say what
/// the table is called.
fn ensure_items(
    connection: &Connection,
    schema: Value,
    changes: &[runnel_core::schema_drift::Change],
) -> (String, Result<(), String>) {
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb",
        "path":"memory.duckdb",
        "write_mode":"append",
        "schema":schema
    }))
    .unwrap();
    let durable = durable_schema(connection).unwrap();
    let table = config.table_name("items");
    let output = format!("{durable}.{}", quote_identifier(&table));
    let result = crate::apply::ensure_output_table(
        connection, &durable, &output, &table, &config, "items", changes,
    );
    (output, result)
}

fn note_type(connection: &Connection, output: &str) -> String {
    connection
        .query_row(
            &format!("SELECT typeof(note) FROM {output} LIMIT 1"),
            [],
            |row| row.get(0),
        )
        .unwrap()
}

fn items_schema(note: Value) -> Value {
    serde_json::json!({"type":"object","properties":{"id":{"type":"integer"},"note":note}})
}

#[test]
fn a_widening_the_policy_approved_retypes_the_column_and_keeps_the_rows() {
    let control = DuckDbControlStore::in_memory().unwrap();
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let (output, created) = ensure_items(
        &connection,
        items_schema(serde_json::json!({"type":"integer"})),
        &[],
    );
    created.unwrap();
    connection
        .execute_batch(&format!(
            "INSERT INTO {output} (\"id\", \"note\") VALUES (1, 7), (2, 9);"
        ))
        .unwrap();
    assert_eq!(note_type(&connection, &output), "BIGINT");

    // Without the approval nothing is retyped: the drift check refuses before this point.
    let wider = items_schema(serde_json::json!({"type":"number"}));
    ensure_items(&connection, wider.clone(), &[]).1.unwrap();
    assert_eq!(note_type(&connection, &output), "BIGINT");

    let approved = [widening("note", "integer", "number")];
    ensure_items(&connection, wider, &approved).1.unwrap();
    assert_eq!(note_type(&connection, &output), "DOUBLE");
    let notes: Vec<String> = connection
        .prepare(&format!(
            "SELECT CAST(note AS VARCHAR) FROM {output} ORDER BY id"
        ))
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(notes, ["7.0", "9.0"]);

    // The same approval a second time finds the type already wide and changes nothing.
    ensure_items(
        &connection,
        items_schema(serde_json::json!({"type":"number"})),
        &approved,
    )
    .1
    .unwrap();
    assert_eq!(note_type(&connection, &output), "DOUBLE");
}

#[test]
fn a_widening_that_would_change_how_values_read_is_a_type_conflict_and_changes_nothing() {
    let control = DuckDbControlStore::in_memory().unwrap();
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let decimal = serde_json::json!({
        "type":"number","format":"decimal","x-runnel-precision":10,"x-runnel-scale":2
    });
    let (output, created) = ensure_items(&connection, items_schema(decimal), &[]);
    created.unwrap();
    connection
        .execute_batch(&format!(
            "INSERT INTO {output} (\"id\", \"note\") VALUES (1, 7.5);"
        ))
        .unwrap();
    let text = items_schema(serde_json::json!({"type":"string"}));
    let error = ensure_items(
        &connection,
        text,
        &[widening("note", "decimal(10,2)", "string")],
    )
    .1
    .unwrap_err();
    assert_eq!(error, "schema_type_conflict");
    assert_eq!(note_type(&connection, &output), "DECIMAL(10,2)");
}

#[test]
fn duckdb_widening_pairs_keep_every_value_and_its_text() {
    use crate::columns::{Kind, canonical_type};
    let decimal = |precision, scale| Kind::Decimal { precision, scale };
    assert!(Kind::Double.widens_from("BIGINT"));
    assert!(decimal(19, 0).widens_from("BIGINT"));
    assert!(!decimal(18, 0).widens_from("BIGINT"));
    assert!(Kind::Text.widens_from("BIGINT"));
    assert!(decimal(12, 4).widens_from("DECIMAL(10,2)"));
    assert!(!decimal(11, 4).widens_from("DECIMAL(10,2)"));
    assert!(!decimal(12, 1).widens_from("DECIMAL(10,2)"));
    assert!(Kind::LocalTimestamp.widens_from("DATE"));
    assert!(Kind::Text.widens_from("DATE"));
    // Another reading of the stored values, or a time zone the destination does not own.
    assert!(!Kind::Timestamp.widens_from("DATE"));
    assert!(!Kind::Text.widens_from("DECIMAL(10,2)"));
    assert!(!Kind::Text.widens_from("BOOLEAN"));
    assert!(!Kind::Text.widens_from("TIMESTAMPTZ"));
    assert!(!Kind::Integer.widens_from("VARCHAR"));
    assert!(!Kind::Double.widens_from("DECIMAL(10,2)"));
    assert!(!Kind::Json.widens_from("VARCHAR"));
    assert_eq!(
        canonical_type("TIMESTAMP WITH TIME ZONE"),
        canonical_type(&Kind::Timestamp.sql())
    );
    assert_eq!(canonical_type("DECIMAL(10,2)"), "DECIMAL(10,2)");
}

mod contract_migration_tests {
    use super::*;
    use crate::contract_migration::rename_contract_columns;
    use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};

    const RENAMES: &[(&str, &str)] = &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)];

    fn config() -> DestinationConfig {
        DestinationConfig::parse(&serde_json::json!({
            "type":"duckdb",
            "path":"unused.duckdb",
            "write_mode":"append",
            "schema":{"type":"object"}
        }))
        .unwrap()
    }

    fn columns(connection: &Connection, table: &str) -> Vec<String> {
        let mut statement = connection
            .prepare("SELECT column_name FROM duckdb_columns() WHERE table_name = ? ORDER BY column_index")
            .unwrap();
        statement
            .query_map(duckdb::params![table], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    fn table_with(connection: &Connection, table: &str, payload: &str) {
        connection
            .execute_batch(&format!(
                "CREATE TABLE \"{table}\" (id BIGINT, \"{payload}\" VARCHAR); INSERT INTO \"{table}\" VALUES (1, '{{\"a\":1}}');"
            ))
            .unwrap();
    }

    #[test]
    fn a_table_of_the_old_contract_has_its_column_renamed_and_keeps_its_rows() {
        let config = config();
        let table = config.table_name("items");
        let connection = open_in_memory().unwrap();
        table_with(&connection, &table, RETIRED_PAYLOAD_COLUMN);
        let report =
            rename_contract_columns(&connection, &config, &["items".into()], RENAMES, false)
                .unwrap();
        assert_eq!(report.len(), 1);
        assert_eq!(
            report[0].renamed,
            [(RETIRED_PAYLOAD_COLUMN.to_owned(), PAYLOAD_COLUMN.to_owned())]
        );
        assert!(!report[0].missing);
        assert_eq!(columns(&connection, &table), ["id", PAYLOAD_COLUMN]);
        let payload: String = connection
            .query_row(
                &format!("SELECT \"{PAYLOAD_COLUMN}\" FROM \"{table}\""),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(payload, "{\"a\":1}");
    }

    fn index_count(connection: &Connection, name: &str) -> i64 {
        connection
            .query_row(
                "SELECT COUNT(*) FROM duckdb_indexes() WHERE index_name = ? AND is_unique",
                duckdb::params![name],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[test]
    fn a_table_with_the_key_index_of_a_deduplicating_mode_is_renamed_and_keeps_the_index() {
        // DuckDB refuses to alter a table an index depends on, and a deduplicating mode keeps a
        // unique index over the key columns: the migration drops it, renames and makes it again.
        let config = config();
        let table = config.table_name("items");
        let index = format!("{table}__runnel_key");
        let connection = open_in_memory().unwrap();
        table_with(&connection, &table, RETIRED_PAYLOAD_COLUMN);
        connection
            .execute_batch(&format!(
                "CREATE UNIQUE INDEX \"{index}\" ON \"{table}\" (id);"
            ))
            .unwrap();
        let report =
            rename_contract_columns(&connection, &config, &["items".into()], RENAMES, false)
                .unwrap();
        assert_eq!(report[0].renamed.len(), 1);
        assert_eq!(columns(&connection, &table), ["id", PAYLOAD_COLUMN]);
        assert_eq!(index_count(&connection, &index), 1);
        // The index still keeps the key unique, and the row is still there.
        assert!(
            connection
                .execute_batch(&format!("INSERT INTO \"{table}\" VALUES (1, 'again');"))
                .is_err()
        );
        let rows: i64 = connection
            .query_row(&format!("SELECT COUNT(*) FROM \"{table}\""), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rows, 1);
        let again =
            rename_contract_columns(&connection, &config, &["items".into()], RENAMES, false)
                .unwrap();
        assert!(again[0].renamed.is_empty());
        assert_eq!(index_count(&connection, &index), 1);
    }

    #[test]
    fn an_index_over_the_renamed_column_stops_the_migration_before_any_change() {
        let config = config();
        let first = config.table_name("first");
        let second = config.table_name("second");
        let connection = open_in_memory().unwrap();
        table_with(&connection, &first, RETIRED_PAYLOAD_COLUMN);
        table_with(&connection, &second, RETIRED_PAYLOAD_COLUMN);
        connection
            .execute_batch(&format!(
                "CREATE INDEX \"{second}__other\" ON \"{second}\" (\"{RETIRED_PAYLOAD_COLUMN}\");"
            ))
            .unwrap();
        let refused = rename_contract_columns(
            &connection,
            &config,
            &["first".into(), "second".into()],
            RENAMES,
            false,
        );
        assert_eq!(refused.unwrap_err(), "migrate_column_dependency");
        assert_eq!(columns(&connection, &first), ["id", RETIRED_PAYLOAD_COLUMN]);
        assert_eq!(
            columns(&connection, &second),
            ["id", RETIRED_PAYLOAD_COLUMN]
        );
    }

    /// The migration of a table a run of the destination made, faked back to version 2: the payload
    /// column under its old name and the indexes the mode keeps, which a table made by hand lacks.
    /// The engine refuses to alter a table an index depends on, so the fake drops each index
    /// around its rename and makes it again from its own statement.
    fn migrate_a_table_a_run_made(
        write_mode: &str,
        source_mode: SourceSyncMode,
        second_run: &[Value],
        expected: &[(i64, &str)],
        indexed: bool,
    ) {
        let config = config();
        let table = config.table_name("items");
        let mut control = DuckDbControlStore::in_memory().unwrap();
        let row = |id: i64, name: &str, version: i64| serde_json::json!({"id": id, "name": name, "version": version});
        publish_deduped(
            &mut control,
            write_mode,
            source_mode,
            "run-one",
            &[row(1, "one", 1), row(2, "two", 1)],
        );
        let indexes_of = |connection: &Connection| -> Vec<(String, String)> {
            let mut statement = connection
                .prepare("SELECT index_name, sql FROM duckdb_indexes() WHERE table_name = ? ORDER BY index_name")
                .unwrap();
            statement
                .query_map(duckdb::params![table], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        {
            let connection = control.connection();
            let connection = connection.lock().unwrap();
            let held = indexes_of(&connection);
            assert_eq!(held.len(), usize::from(indexed), "{held:?}");
            for (name, _) in &held {
                connection
                    .execute_batch(&format!("DROP INDEX \"{name}\""))
                    .unwrap();
            }
            connection
                .execute_batch(&format!(
                    "ALTER TABLE \"{table}\" RENAME COLUMN \"{PAYLOAD_COLUMN}\" TO \"{RETIRED_PAYLOAD_COLUMN}\""
                ))
                .unwrap();
            for (_, statement) in &held {
                connection.execute_batch(statement).unwrap();
            }
            assert!(columns(&connection, &table).contains(&RETIRED_PAYLOAD_COLUMN.to_owned()));
        }
        let held = {
            let connection = control.connection();
            let connection = connection.lock().unwrap();
            let held = indexes_of(&connection);
            let report =
                rename_contract_columns(&connection, &config, &["items".into()], RENAMES, false)
                    .unwrap();
            assert_eq!(report[0].renamed.len(), 1);
            let after = columns(&connection, &table);
            assert!(after.contains(&PAYLOAD_COLUMN.to_owned()));
            assert!(!after.contains(&RETIRED_PAYLOAD_COLUMN.to_owned()));
            // The indexes are the ones the mode made, and a second migration changes nothing.
            assert_eq!(indexes_of(&connection), held);
            let again =
                rename_contract_columns(&connection, &config, &["items".into()], RENAMES, false)
                    .unwrap();
            assert!(again[0].renamed.is_empty());
            assert_eq!(columns(&connection, &table), after);
            held
        };
        assert_eq!(held.len(), usize::from(indexed));
        let kept: Vec<_> = item_rows(&control)
            .into_iter()
            .map(|(id, name, _)| (id, name))
            .collect();
        assert_eq!(kept, [(1, "one".to_owned()), (2, "two".to_owned())]);
        // The next run in the same mode takes the migrated table.
        publish_deduped(&mut control, write_mode, source_mode, "run-two", second_run);
        let names: Vec<_> = item_rows(&control)
            .into_iter()
            .map(|(id, name, _)| (id, name))
            .collect();
        let expected: Vec<_> = expected
            .iter()
            .map(|(id, name)| (*id, (*name).to_owned()))
            .collect();
        assert_eq!(names, expected);
    }

    #[test]
    fn a_table_an_append_run_made_is_migrated_and_the_next_run_takes_it() {
        let row = |id: i64, name: &str| serde_json::json!({"id": id, "name": name, "version": 1});
        migrate_a_table_a_run_made(
            "append",
            SourceSyncMode::FullRefresh,
            &[row(3, "three")],
            &[(1, "one"), (2, "two"), (3, "three")],
            false,
        );
    }

    #[test]
    fn a_table_an_append_deduped_run_made_is_migrated_with_its_key_index_and_the_next_run_takes_it()
    {
        let row = |id: i64, name: &str, version: i64| serde_json::json!({"id": id, "name": name, "version": version});
        migrate_a_table_a_run_made(
            "append_deduped",
            SourceSyncMode::Incremental,
            &[row(1, "one-newer", 2), row(3, "three", 1)],
            &[(1, "one-newer"), (2, "two"), (3, "three")],
            true,
        );
    }

    #[test]
    fn a_table_an_overwrite_deduped_run_made_is_migrated_with_its_key_index_and_the_next_run_takes_it()
     {
        let row = |id: i64, name: &str, version: i64| serde_json::json!({"id": id, "name": name, "version": version});
        migrate_a_table_a_run_made(
            "overwrite_deduped",
            SourceSyncMode::FullRefresh,
            &[row(1, "one-newer", 2), row(3, "three", 1)],
            &[(1, "one-newer"), (3, "three")],
            true,
        );
    }

    #[test]
    fn running_the_migration_again_renames_nothing() {
        let config = config();
        let table = config.table_name("items");
        let connection = open_in_memory().unwrap();
        table_with(&connection, &table, RETIRED_PAYLOAD_COLUMN);
        rename_contract_columns(&connection, &config, &["items".into()], RENAMES, false).unwrap();
        let again =
            rename_contract_columns(&connection, &config, &["items".into()], RENAMES, false)
                .unwrap();
        assert!(again[0].renamed.is_empty());
        assert_eq!(columns(&connection, &table), ["id", PAYLOAD_COLUMN]);
    }

    #[test]
    fn a_dry_run_reports_the_rename_and_changes_nothing() {
        let config = config();
        let table = config.table_name("items");
        let connection = open_in_memory().unwrap();
        table_with(&connection, &table, RETIRED_PAYLOAD_COLUMN);
        let report =
            rename_contract_columns(&connection, &config, &["items".into()], RENAMES, true)
                .unwrap();
        assert_eq!(report[0].renamed.len(), 1);
        assert_eq!(columns(&connection, &table), ["id", RETIRED_PAYLOAD_COLUMN]);
    }

    #[test]
    fn a_stream_whose_table_does_not_exist_is_reported_missing() {
        let connection = open_in_memory().unwrap();
        let report =
            rename_contract_columns(&connection, &config(), &["items".into()], RENAMES, false)
                .unwrap();
        assert!(report[0].missing);
        assert!(report[0].renamed.is_empty());
    }

    #[test]
    fn a_table_with_both_names_is_refused_and_no_table_is_changed() {
        let config = config();
        let first = config.table_name("first");
        let second = config.table_name("second");
        let connection = open_in_memory().unwrap();
        table_with(&connection, &first, RETIRED_PAYLOAD_COLUMN);
        connection
            .execute_batch(&format!(
                "CREATE TABLE \"{second}\" (id BIGINT, \"{RETIRED_PAYLOAD_COLUMN}\" VARCHAR, \"{PAYLOAD_COLUMN}\" VARCHAR);"
            ))
            .unwrap();
        let refused = rename_contract_columns(
            &connection,
            &config,
            &["first".into(), "second".into()],
            RENAMES,
            false,
        );
        assert_eq!(refused.unwrap_err(), "migrate_columns_conflict");
        assert_eq!(columns(&connection, &first), ["id", RETIRED_PAYLOAD_COLUMN]);
    }
}
