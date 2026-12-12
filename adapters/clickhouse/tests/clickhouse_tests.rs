use runnel_clickhouse::client::ClickHouseClient;
use runnel_clickhouse::config::validate_clickhouse_url;
use runnel_clickhouse::control::deduplication_token;
use runnel_clickhouse::sink::{create_target_table_sql, visibility_statement_sql};
use runnel_clickhouse::types::{
    ClickHouseColumn, ClickHouseType, alter_add_columns_sql, map_json_schema_type,
    plan_schema_evolution, quote_identifier,
};
use runnel_core::InsecureHttpHosts;
use runnel_core::commit::WriteMode;
use runnel_http::{ClientSettings, EgressPolicy, HttpsClient};
use serde_json::json;
use std::collections::BTreeMap;

#[test]
fn quote_identifier_escapes_backticks() {
    assert_eq!(quote_identifier("users"), "`users`");
    assert_eq!(quote_identifier("weird`name"), "`weird``name`");
}

#[test]
fn type_mapping_covers_required_types_and_never_low_cardinality() {
    assert_eq!(
        map_json_schema_type(&json!({"type": "object"}), true).unwrap(),
        ClickHouseType::Json
    );
    assert_eq!(
        map_json_schema_type(&json!({"type": "object"}), false).unwrap(),
        ClickHouseType::String
    );
    assert_eq!(
        map_json_schema_type(
            &json!({"type": "number", "precision": 18, "scale": 4}),
            false
        )
        .unwrap(),
        ClickHouseType::Decimal(18, 4)
    );
    assert_eq!(
        map_json_schema_type(&json!({"type": "string", "format": "date-time"}), false).unwrap(),
        ClickHouseType::DateTime64Utc
    );
    assert_eq!(
        map_json_schema_type(&json!({"type": ["string", "null"]}), false).unwrap(),
        ClickHouseType::Nullable(Box::new(ClickHouseType::String))
    );
    assert!(!ClickHouseType::String.to_sql().contains("LowCardinality"));
}

#[test]
fn statement_generation_and_schema_evolution() {
    let cols = vec![
        ClickHouseColumn {
            name: "id".to_owned(),
            ty: ClickHouseType::Int64,
        },
        ClickHouseColumn {
            name: "amount".to_owned(),
            ty: ClickHouseType::Decimal(10, 2),
        },
    ];
    let tgt_sql = create_target_table_sql(
        "analytics",
        "orders",
        &cols,
        WriteMode::AppendDeduped,
        &["id".to_owned()],
    );
    assert!(tgt_sql.contains("ENGINE = ReplacingMergeTree(`_runnel_version`) ORDER BY (`id`)"));

    let exch = visibility_statement_sql(
        "analytics",
        "stg_orders",
        "orders",
        &cols,
        WriteMode::Overwrite,
        1,
    );
    assert_eq!(
        exch,
        "EXCHANGE TABLES `analytics`.`orders` AND `analytics`.`stg_orders`"
    );

    let desired = vec![
        cols[0].clone(),
        cols[1].clone(),
        ClickHouseColumn {
            name: "note".to_owned(),
            ty: ClickHouseType::String,
        },
    ];
    let diff = plan_schema_evolution(&cols, &desired).unwrap();
    let alters = alter_add_columns_sql("analytics", "orders", &diff);
    assert_eq!(
        alters,
        vec!["ALTER TABLE `analytics`.`orders` ADD COLUMN IF NOT EXISTS `note` String"]
    );
}

#[test]
fn dedup_token_is_stable_per_connection_run_and_stream() {
    let t1 = deduplication_token("conn1", "run1", "users");
    let t2 = deduplication_token("conn1", "run1", "users");
    let t3 = deduplication_token("conn1", "run2", "users");
    assert_eq!(t1, t2);
    assert_ne!(t1, t3);
    // The token of a run that was recorded before this release must not change.
    assert_eq!(
        t1,
        "2053ee8201865891a8e54f36def9cc85248ab5fcae0050493513c25614b44709"
    );
}

#[test]
fn tls_required_by_default_and_loopback_http_only_when_explicit() {
    assert!(validate_clickhouse_url("https://ch.example.com:8443", false).is_ok());
    assert!(validate_clickhouse_url("http://ch.example.com:8123", false).is_err());
    assert!(validate_clickhouse_url("http://ch.example.com:8123", true).is_err());
    assert!(validate_clickhouse_url("http://127.0.0.1:8123", false).is_err());
    assert!(validate_clickhouse_url("http://127.0.0.1:8123", true).is_ok());
}

#[test]
fn client_executes_sql_against_loopback_http_server() {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let addr = server.server_addr().to_ip().unwrap();
    let handle = std::thread::spawn(move || {
        if let Ok(req) = server.recv() {
            let resp = tiny_http::Response::from_string("1\n");
            let _ = req.respond(resp);
        }
    });

    // Plain HTTP goes only to a host the settings name, and here that is the test server.
    let settings = ClientSettings::new(EgressPolicy::permissive())
        .insecure_http_hosts(InsecureHttpHosts::parse([addr.to_string().as_str()]).unwrap());
    let mut http = HttpsClient::with_settings(settings).unwrap();
    let client =
        ClickHouseClient::with_credentials(&format!("http://{addr}"), "default", "default", "")
            .unwrap();
    let res = client
        .execute_sql(&mut http, "SELECT 1", &BTreeMap::new(), None)
        .unwrap();
    assert_eq!(res.body.trim(), "1");
    let _ = handle.join();
}

/// Runs the publication path of the runtime against a real server and reads the tables back.
/// `RUNNEL_TEST_CLICKHOUSE_URL` names a disposable server whose `default` user has no password;
/// the test creates and drops its own tables in the `default` database.
#[test]
#[ignore = "needs a disposable ClickHouse server in RUNNEL_TEST_CLICKHOUSE_URL"]
fn integration_write_modes_and_recovery_against_clickhouse() {
    use runnel_clickhouse::control::{
        ClickHouseControlStore, PublicationMarker, STATUS_PUBLISHING,
    };
    use runnel_clickhouse::publish::{Publisher, StreamRows};
    use runnel_clickhouse::sink::{create_staging_table_sql, staging_table_name};

    let url = std::env::var("RUNNEL_TEST_CLICKHOUSE_URL")
        .expect("RUNNEL_TEST_CLICKHOUSE_URL names the server");
    let host = url::Url::parse(&url).unwrap();
    let settings = ClientSettings::new(EgressPolicy::permissive()).insecure_http_hosts(
        InsecureHttpHosts::parse([format!(
            "{}:{}",
            host.host_str().unwrap(),
            host.port_or_known_default().unwrap()
        )
        .as_str()])
        .unwrap(),
    );
    let mut http = HttpsClient::with_settings(settings).unwrap();
    let client = ClickHouseClient::with_credentials(&url, "default", "default", "").unwrap();
    let prefix = format!("runnel_it_{}", std::process::id());
    let control = ClickHouseControlStore::new("default", prefix.as_str());
    control.ensure_tables(&client, &mut http).unwrap();
    let columns = vec![
        ClickHouseColumn {
            name: "id".to_owned(),
            ty: ClickHouseType::Int64,
        },
        ClickHouseColumn {
            name: "_runnel_metadata_json".to_owned(),
            ty: ClickHouseType::String,
        },
    ];
    let key = ["id".to_owned()];
    let rows = |run: &str, ids: &[i64]| -> Vec<serde_json::Value> {
        ids.iter()
            .map(
                |id| json!({"id": id, "_runnel_metadata_json": json!({"run_id": run}).to_string()}),
            )
            .collect()
    };
    let sql = |http: &mut HttpsClient, statement: &str| {
        client
            .execute_sql(http, statement, &BTreeMap::new(), None)
            .unwrap()
            .body
    };
    let run = |http: &mut HttpsClient,
               mode: WriteMode,
               stream: &str,
               run_id: &str,
               attempt: &str,
               rows: &[serde_json::Value]| {
        Publisher {
            client: &client,
            control: &control,
            write_mode: mode,
            columns: &columns,
            connection_id: "conn",
            run_id,
            attempt_id: attempt,
            version: 1,
            lease: None,
        }
        .publish(
            http,
            &[StreamRows {
                stream_key: stream,
                primary_key: &key,
                rows,
                cursor: None,
            }],
        )
    };
    let ids = |table: &str| {
        format!(
            "SELECT groupArray(id) FROM (SELECT id FROM default.`{table}` FINAL ORDER BY id) FORMAT TabSeparated"
        )
    };

    // Overwrite replaces the table, and an empty answer leaves the previous rows in place.
    let over = format!("{prefix}_over");
    run(
        &mut http,
        WriteMode::Overwrite,
        "over",
        "r1",
        "a1",
        &rows("r1", &[1, 2]),
    )
    .unwrap();
    run(
        &mut http,
        WriteMode::Overwrite,
        "over",
        "r2",
        "a1",
        &rows("r2", &[3]),
    )
    .unwrap();
    assert_eq!(sql(&mut http, &ids(&over)).trim(), "[3]");
    assert_eq!(
        run(&mut http, WriteMode::Overwrite, "over", "r3", "a1", &[]),
        Err("empty_overwrite_rejected")
    );
    assert_eq!(sql(&mut http, &ids(&over)).trim(), "[3]");

    // A publish interrupted after its exchange: the staging name of attempt a1 holds the old
    // target. The retry must end with exactly the rows of the retry.
    let dead = staging_table_name(&prefix, "conn", "r4", "a1", "over");
    sql(
        &mut http,
        &create_staging_table_sql("default", &dead, &columns, WriteMode::Overwrite, &key),
    );
    sql(
        &mut http,
        &format!("INSERT INTO default.`{dead}` (id) VALUES (9)"),
    );
    sql(
        &mut http,
        &format!("EXCHANGE TABLES default.`{over}` AND default.`{dead}`"),
    );
    control
        .record_marker(
            &client,
            &mut http,
            "conn",
            "r4",
            STATUS_PUBLISHING,
            &PublicationMarker {
                stream_key: "over".to_owned(),
                attempt_id: "a1".to_owned(),
                staging_table: dead.clone(),
                target_table: over.clone(),
                rows: 1,
                cursor: None,
            },
        )
        .unwrap();
    run(
        &mut http,
        WriteMode::Overwrite,
        "over",
        "r4",
        "a2",
        &rows("r4", &[7, 8]),
    )
    .unwrap();
    assert_eq!(sql(&mut http, &ids(&over)).trim(), "[7,8]");
    let leftovers = format!(
        "SELECT count() FROM system.tables WHERE database = 'default' AND startsWith(name, '{prefix}_stg_') FORMAT TabSeparated"
    );
    assert_eq!(sql(&mut http, &leftovers).trim(), "0");

    // overwrite_deduped drops a key that left the origin.
    let dedup = format!("{prefix}_dedup");
    run(
        &mut http,
        WriteMode::OverwriteDeduped,
        "dedup",
        "r5",
        "a1",
        &rows("r5", &[1, 2]),
    )
    .unwrap();
    run(
        &mut http,
        WriteMode::OverwriteDeduped,
        "dedup",
        "r6",
        "a1",
        &rows("r6", &[2]),
    )
    .unwrap();
    assert_eq!(sql(&mut http, &ids(&dedup)).trim(), "[2]");

    // Append adds rows, a repeated run adds nothing, and another layout is refused.
    let app = format!("{prefix}_app");
    run(
        &mut http,
        WriteMode::Append,
        "app",
        "r7",
        "a1",
        &rows("r7", &[1]),
    )
    .unwrap();
    run(
        &mut http,
        WriteMode::Append,
        "app",
        "r7",
        "a2",
        &rows("r7", &[1]),
    )
    .unwrap();
    run(
        &mut http,
        WriteMode::Append,
        "app",
        "r8",
        "a1",
        &rows("r8", &[2]),
    )
    .unwrap();
    assert_eq!(sql(&mut http, &ids(&app)).trim(), "[1,2]");
    sql(
        &mut http,
        &format!("ALTER TABLE default.`{app}` ADD COLUMN note String"),
    );
    assert_eq!(
        run(
            &mut http,
            WriteMode::Append,
            "app",
            "r9",
            "a1",
            &rows("r9", &[3])
        ),
        Err("append_layout_mismatch")
    );
    assert_eq!(sql(&mut http, &ids(&app)).trim(), "[1,2]");

    for table in [
        over,
        dedup,
        app,
        format!("{prefix}_control"),
        format!("{prefix}_lease_log"),
    ] {
        sql(
            &mut http,
            &format!("DROP TABLE IF EXISTS default.`{table}`"),
        );
    }
}

#[test]
fn the_encoded_row_and_its_batch_carry_the_contract_values() {
    use chrono::DateTime;
    use runnel_clickhouse::sink::{ClickHouseRecordSink, contract_columns, encode_clickhouse_row};
    use runnel_core::output_contract::{
        CONTROL_COLUMNS, EXTRACTED_AT_COLUMN, GENERATION_ID_COLUMN, LOADED_AT_COLUMN,
        PAYLOAD_COLUMN, RAW_ID_COLUMN, RunLoad,
    };
    use serde_json::Value;

    let cols = contract_columns(false);
    assert_eq!(cols.len(), 1 + CONTROL_COLUMNS.len());
    assert_eq!(cols[0].name, PAYLOAD_COLUMN);
    for (idx, col) in CONTROL_COLUMNS.iter().enumerate() {
        assert_eq!(cols[1 + idx].name, col.name);
    }

    let extracted_at = DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let load = RunLoad::new(
        "conn-ch",
        "run-1",
        "attempt-4",
        extracted_at,
        extracted_at + chrono::Duration::seconds(5),
    );
    let context = load.context("[null,\"events\"]", 3);
    let data_cols = vec!["id".to_owned(), "name".to_owned()];
    let (row, ctrl) = encode_clickhouse_row(
        &json!({"id": 42, "name": "Runnel"}),
        &data_cols,
        &context,
        0,
        0,
    )
    .expect("encode row");
    assert_eq!(row[GENERATION_ID_COLUMN], json!(3));
    assert_eq!(row[LOADED_AT_COLUMN], json!("2026-06-01T00:00:05.000000Z"));
    assert_eq!(
        row[EXTRACTED_AT_COLUMN],
        json!("2026-06-01T00:00:00.000000Z")
    );
    // The offset of the record in the extraction moves its id.
    let (next, _) = encode_clickhouse_row(
        &json!({"id": 42, "name": "Runnel"}),
        &data_cols,
        &context,
        0,
        1,
    )
    .expect("encode row");
    assert_ne!(next[RAW_ID_COLUMN], row[RAW_ID_COLUMN]);
    assert_eq!(row["id"], json!(42));
    assert_eq!(row["name"], json!("Runnel"));
    assert_eq!(row[PAYLOAD_COLUMN], json!(ctrl.payload));
    assert_eq!(row[RAW_ID_COLUMN], json!(ctrl.raw_id.to_string()));

    // Verify JSONEachRow HTTP batch write against a loopback server.
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let addr = server.server_addr().to_ip().unwrap();
    let handle = std::thread::spawn(move || {
        let mut req = server.recv().unwrap();
        let mut body = String::new();
        req.as_reader().read_to_string(&mut body).unwrap();
        let _ = req.respond(tiny_http::Response::from_string(""));
        body
    });
    let settings = ClientSettings::new(EgressPolicy::permissive())
        .insecure_http_hosts(InsecureHttpHosts::parse([addr.to_string().as_str()]).unwrap());
    let mut http = HttpsClient::with_settings(settings).unwrap();
    let client =
        ClickHouseClient::with_credentials(&format!("http://{addr}"), "analytics", "default", "")
            .unwrap();
    let sink = ClickHouseRecordSink {
        database: "analytics".to_owned(),
        table_prefix: "runnel".to_owned(),
        write_mode: WriteMode::Append,
    };
    let written = sink
        .write_batch(&client, &mut http, "stg_events", &[row], 1)
        .expect("write batch");
    assert_eq!(written, 1);
    let sent = handle.join().unwrap();
    let parsed: Value = serde_json::from_str(sent.trim()).unwrap();
    assert_eq!(parsed[PAYLOAD_COLUMN], json!(ctrl.payload));
    assert_eq!(parsed[RAW_ID_COLUMN], json!(ctrl.raw_id.to_string()));
}
