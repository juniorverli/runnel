//! SQL Server 2022 tests. The configured database must be disposable.
use super::*;
use crate::{
    control::{Control, TIMEOUT},
    sql::quote,
};
use runnel_core::commit::{CasResult, CommitControlPort, SourceSyncMode};
use serde_json::json;
use std::time::{SystemTime, UNIX_EPOCH};

fn settings(mode: WriteMode) -> Option<(DestinationConfig, Connector)> {
    let url = url::Url::parse(&std::env::var("RUNNEL_TEST_MSSQL_URL").ok()?)
        .expect("SQL Server test URL");
    let decode = |value: &str| {
        let query = format!("value={}", value.replace('+', "%2B"));
        url::form_urlencoded::parse(query.as_bytes())
            .next()
            .unwrap()
            .1
            .into_owned()
    };
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let config = DestinationConfig {
        host: url.host_str().unwrap().trim_matches(['[', ']']).into(),
        port: url.port().unwrap_or(1433),
        database: decode(url.path().trim_start_matches('/')),
        target_schema: format!("suite_{suffix}"),
        username: Some(decode(url.username())),
        credential_reference: String::new(),
        plaintext: url
            .query_pairs()
            .any(|(key, value)| key == "ssl_mode" && value == "disable"),
        table_prefix: "suite".into(),
        write_mode: mode.as_str().into(),
        schema: json!({"type":"object","properties":{
            "id":{"type":"integer"},
            "q]; --":{"type":"string"},
            "cursor":{"type":"integer"}
        }}),
        reject_empty_overwrite: Some(false),
    };
    assert!(!config.plaintext || crate::config::loopback(&config.host));
    let credentials = Connector::new(&config, &decode(url.password().unwrap()));
    Some((config, credentials))
}

fn descriptor(mode: WriteMode) -> SelectedStreamDescriptor {
    SelectedStreamDescriptor {
        source_index: 0,
        stream_key: "[null,\"entry]; --\"]".into(),
        source_mode: if mode == WriteMode::AppendDeduped {
            SourceSyncMode::Incremental
        } else {
            SourceSyncMode::FullRefresh
        },
        primary_key_paths: vec![vec!["id".into()]],
        cursor_field: Some("cursor".into()),
    }
}

/// A staging area for the stream with the durable context a run reserves on the commit pointer
/// before it reads the source (`wants_record_contexts`). Without it `page` refuses every record
/// with `Sink`, because the control columns of a row are derived from that context.
fn staged(
    config: &DestinationConfig,
    connector: &Connector,
    stream: &SelectedStreamDescriptor,
) -> Staging {
    let mut stage = Staging::new(
        config,
        connector.clone(),
        std::slice::from_ref(stream),
        1 << 20,
    )
    .unwrap();
    let now = chrono::Utc::now();
    stage.set_record_contexts(BTreeMap::from([(
        stream.stream_key.clone(),
        runnel_core::mapping::RecordContext {
            pipeline_id: "pipeline".into(),
            stream_key: stream.stream_key.clone(),
            record_offset: 0,
            generation_id: 1,
            extracted_at: now,
            loaded_at: now,
            run_id: "run".into(),
            attempt_id: "attempt".into(),
        },
    )]));
    stage
}

fn rows(session: &mut Session, table: &str) -> Value {
    let row = session
        .query(
            &format!(
                "SELECT (SELECT [id], [q]]; --] AS [label], [cursor] FROM {table}
            ORDER BY [id], [cursor], [q]]; --] FOR JSON PATH)"
            ),
            &[],
            TIMEOUT,
        )
        .unwrap()
        .unwrap();
    serde_json::from_str(row.get::<&str, _>(0).unwrap()).unwrap()
}

fn tear_down(session: &mut Session, config: &DestinationConfig, tables: &[String]) {
    let schema = quote(&config.target_schema).unwrap();
    for table in tables {
        session
            .batch(&format!("DROP TABLE IF EXISTS {table}"), TIMEOUT)
            .unwrap();
    }
    session.batch(&format!(
        "DROP TABLE {schema}.[runnel_table_owners], {schema}.[runnel_control_objects]; DROP SCHEMA {schema}"
    ), TIMEOUT).unwrap();
}

#[test]
#[ignore = "needs a disposable SQL Server 2022 database configured by RUNNEL_TEST_MSSQL_URL"]
fn all_modes_with_hostile_identifiers_and_exact_rows() {
    for mode in WriteMode::ALL {
        let Some((config, connector)) = settings(mode) else {
            return;
        };
        let mut reader = Control::new(
            Session::new(connector.clone()).unwrap(),
            &config.target_schema,
            false,
        )
        .unwrap();
        reader.initialize(&config.target_schema).unwrap();
        let stream = descriptor(mode);
        let table = format!(
            "{}.{}",
            quote(&config.target_schema).unwrap(),
            quote(&config.table_name(&stream.stream_key)).unwrap()
        );
        for rows in [
            vec![
                json!({"id":1,"q]; --":"a","cursor":3}),
                json!({"id":2,"q]; --":"b","cursor":1}),
            ],
            vec![
                json!({"id":1,"q]; --":"c","cursor":2}),
                json!({"id":3,"q]; --":"d","cursor":1}),
                json!({"id":3,"q]; --":"e","cursor":1}),
            ],
        ] {
            let mut stage = staged(&config, &connector, &stream);
            stage.page(0, &rows).unwrap();
            stage.session.batch("BEGIN TRANSACTION", TIMEOUT).unwrap();
            stage.tables[&0]
                .publish(&mut stage.session, &config, "pipeline")
                .unwrap();
            stage.session.batch("COMMIT TRANSACTION", TIMEOUT).unwrap();
        }
        let a = json!({"id":1,"label":"a","cursor":3});
        let b = json!({"id":2,"label":"b","cursor":1});
        let c = json!({"id":1,"label":"c","cursor":2});
        let d = json!({"id":3,"label":"d","cursor":1});
        let e = json!({"id":3,"label":"e","cursor":1});
        let expected = match mode {
            WriteMode::Append => vec![c, a, b, d, e],
            WriteMode::Overwrite => vec![c, d, e],
            WriteMode::AppendDeduped => vec![a, b, e],
            WriteMode::OverwriteDeduped => vec![c, e],
        };
        assert_eq!(rows(&mut reader.session, &table), json!(expected));
        if config.deduplicates() {
            for invalid in [json!({"cursor":2}), json!({"id":null,"cursor":2})] {
                let mut stage = staged(&config, &connector, &stream);
                assert!(matches!(
                    stage.page(0, &[invalid]),
                    Err(ExecutionError::Mapping(_))
                ));
                assert_eq!(rows(&mut reader.session, &table), json!(expected));
            }
        }
        tear_down(&mut reader.session, &config, &[table]);
    }
}

#[test]
#[ignore = "needs SQL Server 2022, RUNNEL_TEST_MSSQL_URL and permission to KILL another session"]
fn killed_before_commit_and_after_commit_before_batch_reply() {
    let Some((config, connector)) = settings(WriteMode::Append) else {
        return;
    };
    let mut observer = Control::new(
        Session::new(connector.clone()).unwrap(),
        &config.target_schema,
        false,
    )
    .unwrap();
    observer.initialize(&config.target_schema).unwrap();
    let stream = descriptor(WriteMode::Append);
    let table = format!(
        "{}.{}",
        quote(&config.target_schema).unwrap(),
        quote(&config.table_name(&stream.stream_key)).unwrap()
    );
    for commit in [false, true] {
        let mut stage = staged(&config, &connector, &stream);
        stage
            .page(0, &[json!({"id":1,"q]; --":"one","cursor":1})])
            .unwrap();
        let mut transaction = Control::new(stage.session, &config.target_schema, true).unwrap();
        let id = transaction
            .session
            .query("SELECT CONVERT(int, @@SPID)", &[], TIMEOUT)
            .unwrap()
            .unwrap()
            .get::<i32, _>(0)
            .unwrap();
        transaction
            .session
            .batch("BEGIN TRANSACTION", TIMEOUT)
            .unwrap();
        stage.tables[&0]
            .publish(&mut transaction.session, &config, "pipeline")
            .unwrap();
        transaction
            .create_immutable("terminal/run", b"receipt".to_vec(), TIMEOUT)
            .unwrap();
        transaction
            .compare_and_swap("pointer", None, b"cursor".to_vec(), TIMEOUT)
            .unwrap();
        if commit {
            std::thread::scope(|scope| {
                let pending = scope.spawn(|| {
                    transaction
                        .session
                        .batch("COMMIT TRANSACTION; WAITFOR DELAY '00:00:20';", TIMEOUT)
                });
                assert_eq!(
                    observer.read("pointer", TIMEOUT).unwrap().unwrap().bytes,
                    b"cursor"
                );
                observer
                    .session
                    .batch(&format!("KILL {id}"), TIMEOUT)
                    .unwrap();
                assert!(pending.join().unwrap().is_err());
            });
            assert_eq!(
                observer
                    .read("terminal/run", TIMEOUT)
                    .unwrap()
                    .unwrap()
                    .bytes,
                b"receipt"
            );
            assert_eq!(
                rows(&mut observer.session, &table),
                json!([{"id":1,"label":"one","cursor":1}])
            );
            assert_eq!(
                observer
                    .compare_and_swap("pointer", None, b"retry".to_vec(), TIMEOUT)
                    .unwrap(),
                CasResult::Conflict
            );
        } else {
            observer
                .session
                .batch(&format!("KILL {id}"), TIMEOUT)
                .unwrap();
            assert!(
                transaction
                    .session
                    .batch("COMMIT TRANSACTION", TIMEOUT)
                    .is_err()
            );
            assert!(observer.read("terminal/run", TIMEOUT).unwrap().is_none());
            assert!(observer.read("pointer", TIMEOUT).unwrap().is_none());
            let missing = observer
                .session
                .query("SELECT OBJECT_ID(@P1, 'U')", &[&table], TIMEOUT)
                .unwrap()
                .unwrap();
            assert_eq!(missing.get::<i32, _>(0), None);
        }
    }
    tear_down(&mut observer.session, &config, &[table]);
}

#[test]
#[ignore = "needs a disposable SQL Server 2022 database configured by RUNNEL_TEST_MSSQL_URL"]
fn two_concurrent_publications_only_one_wins() {
    let Some((config, connector)) = settings(WriteMode::Append) else {
        return;
    };
    let mut observer = Control::new(
        Session::new(connector.clone()).unwrap(),
        &config.target_schema,
        false,
    )
    .unwrap();
    observer.initialize(&config.target_schema).unwrap();
    observer
        .compare_and_swap("pointer", None, b"initial".to_vec(), TIMEOUT)
        .unwrap();
    let stream = descriptor(WriteMode::Append);
    let table = format!(
        "{}.{}",
        quote(&config.target_schema).unwrap(),
        quote(&config.table_name(&stream.stream_key)).unwrap()
    );
    let mut expected = Vec::new();
    for round in 0..30 {
        let starting = std::sync::Barrier::new(2);
        let stage = |label: &str| {
            let mut input = staged(&config, &connector, &stream);
            input
                .page(0, &[json!({"id":round,"q]; --":label,"cursor":round})])
                .unwrap();
            let mut tx = Control::new(input.session, &config.target_schema, true).unwrap();
            tx.session.batch("BEGIN TRANSACTION", TIMEOUT).unwrap();
            (tx, input.tables)
        };
        let left = stage("left");
        let right = stage("right");
        let write = |(mut tx, tables): (Control, BTreeMap<usize, Stage>), label: &str| {
            starting.wait();
            match tx
                .compare_and_swap(
                    "pointer",
                    Some(round + 1),
                    label.as_bytes().to_vec(),
                    TIMEOUT,
                )
                .unwrap()
            {
                CasResult::Conflict => {
                    tx.session.batch("ROLLBACK TRANSACTION", TIMEOUT).unwrap();
                    false
                }
                CasResult::Written { .. } => {
                    tables[&0]
                        .publish(&mut tx.session, &config, "pipeline")
                        .unwrap();
                    tx.session.batch("COMMIT TRANSACTION", TIMEOUT).unwrap();
                    true
                }
            }
        };
        let (left, right) = std::thread::scope(|scope| {
            let left = scope.spawn(|| write(left, "left"));
            let right = write(right, "right");
            (left.join().unwrap(), right)
        });
        assert_ne!(left, right);
        let winner = if left { "left" } else { "right" };
        expected.push(json!({"id":round,"label":winner,"cursor":round}));
        assert_eq!(
            observer.read("pointer", TIMEOUT).unwrap().unwrap().bytes,
            winner.as_bytes()
        );
        assert_eq!(rows(&mut observer.session, &table), json!(expected));
    }
    tear_down(&mut observer.session, &config, &[table]);
}
