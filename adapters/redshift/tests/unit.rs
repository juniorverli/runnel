//! Unit tests for `runnel-redshift`: SigV4 signing, statement generation, quoting,
//! type mapping, polling state machine, client token, recovery decision table, and
//! loopback HTTP server (`tiny_http`) Data API calls.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use runnel_redshift::{
    ColumnDef, CommitOutcome, DataApiConfig, DataApiError, DataApiHttpResponse, PollState,
    RecoveryDecision, RedshiftTarget, RedshiftType, ReqwestRedshiftHttp, StreamLoadPlan, WriteMode,
    build_s3_manifest, cancel_statement, check_destination_document, classify_response,
    client_token_for_run, commit_staged_run, decide_recovery, map_json_type, plan_commit_batch,
    plan_schema_evolution, qualified_table, quote_ident, sign_data_api_request,
};
use runnel_s3_client::StaticCredentials;
use serde_json::json;

#[test]
fn quote_ident_escapes_double_quotes() {
    assert_eq!(quote_ident("orders"), "\"orders\"");
    assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
    assert_eq!(
        quote_ident("x\"; DROP TABLE y; --"),
        "\"x\"\"; DROP TABLE y; --\""
    );
    assert_eq!(
        qualified_table("analytics", "orders"),
        "\"analytics\".\"orders\""
    );
}

#[test]
fn type_mapping_covers_all_required_types() {
    assert_eq!(
        map_json_type(&json!({"type": "boolean"})),
        RedshiftType::Boolean
    );
    assert_eq!(
        map_json_type(&json!({"type": "integer"})),
        RedshiftType::Int64
    );
    assert_eq!(
        map_json_type(&json!({"type": "number"})),
        RedshiftType::Float64
    );
    assert_eq!(
        map_json_type(&json!({"type": "number", "format": "decimal", "scale": 6})),
        RedshiftType::Decimal { scale: 6 }
    );
    assert_eq!(
        map_json_type(&json!({"type": "string", "format": "date-time"})),
        RedshiftType::TimestampTz
    );
    assert_eq!(
        map_json_type(&json!({"type": "string", "format": "timestamp"})),
        RedshiftType::Timestamp
    );
    assert_eq!(
        map_json_type(&json!({"type": "string", "format": "binary"})),
        RedshiftType::Binary
    );
    assert_eq!(
        map_json_type(&json!({"type": "string", "maxLength": 120})),
        RedshiftType::String { max_len: 120 }
    );
    assert_eq!(
        map_json_type(&json!({"type": "string", "maxLength": 100000})),
        RedshiftType::String { max_len: 65_535 }
    );
    assert_eq!(
        map_json_type(&json!({"type": "object"})),
        RedshiftType::Super
    );
    assert_eq!(
        map_json_type(&json!({"type": "array"})),
        RedshiftType::Super
    );
}

#[test]
fn client_token_is_deterministic_and_within_limit() {
    let t1 = client_token_for_run("conn-1:run-42");
    let t2 = client_token_for_run("conn-1:run-42");
    let t3 = client_token_for_run("conn-1:run-43");
    assert_eq!(t1, t2);
    assert_ne!(t1, t3);
    assert!(t1.len() <= 64);
}

#[test]
fn sigv4_signs_redshift_data_api_headers() {
    let creds = StaticCredentials::new(
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        None,
    );
    let headers = sign_data_api_request(
        "BatchExecuteStatement",
        "https://redshift-data.us-east-1.amazonaws.com/",
        "us-east-1",
        "{\"Sqls\":[\"SELECT 1\"]}",
        &creds.0,
        1_700_000_000,
    )
    .expect("signing should succeed");

    assert_eq!(
        headers.get("x-amz-target").map(String::as_str),
        Some("RedshiftData.BatchExecuteStatement")
    );
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("application/x-amz-json-1.1")
    );
    let auth = headers.get("authorization").expect("authorization header");
    assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20231114/us-east-1/redshift-data/aws4_request"));
    assert!(auth.contains("SignedHeaders=content-type;host;x-amz-date;x-amz-target"));
}

#[test]
fn polling_state_machine_classifies_statuses() {
    for s in ["SUBMITTED", "PICKED", "STARTED"] {
        let resp = DataApiHttpResponse {
            status: 200,
            body: format!("{{\"Status\":\"{s}\"}}"),
        };
        assert_eq!(classify_response(&resp).unwrap(), PollState::Pending);
    }
    let finished = DataApiHttpResponse {
        status: 200,
        body: "{\"Status\":\"FINISHED\"}".to_owned(),
    };
    assert_eq!(classify_response(&finished).unwrap(), PollState::Finished);

    let aborted = DataApiHttpResponse {
        status: 200,
        body: "{\"Status\":\"ABORTED\"}".to_owned(),
    };
    assert_eq!(classify_response(&aborted).unwrap(), PollState::Aborted);

    let failed = DataApiHttpResponse {
        status: 200,
        body: "{\"Status\":\"FAILED\",\"Error\":\"division by zero\"}".to_owned(),
    };
    assert_eq!(
        classify_response(&failed).unwrap(),
        PollState::Failed("division by zero".to_owned())
    );

    let throttled = DataApiHttpResponse {
        status: 429,
        body: "TooManyRequests".to_owned(),
    };
    assert!(matches!(
        classify_response(&throttled),
        Err(DataApiError::ExecutionFailed { status: 429, .. })
    ));
}

#[test]
fn recovery_decision_table() {
    assert_eq!(
        decide_recovery(Some("run-2"), "run-2", Some("run-1")),
        RecoveryDecision::AlreadyCommitted
    );
    assert_eq!(
        decide_recovery(None, "run-1", None),
        RecoveryDecision::SafeToRetry
    );
    assert_eq!(
        decide_recovery(Some("run-1"), "run-2", Some("run-1")),
        RecoveryDecision::SafeToRetry
    );
    assert_eq!(
        decide_recovery(Some("run-other"), "run-2", Some("run-1")),
        RecoveryDecision::LostRace {
            observed_run_key: "run-other".to_owned()
        }
    );
}

#[test]
fn statement_generation_for_all_write_modes_and_manifest() {
    let manifest = build_s3_manifest(&["s3://bucket/prefix/part-0.parquet".to_owned()]);
    assert_eq!(manifest.entries.len(), 1);
    assert!(manifest.entries[0].mandatory);

    let cols = vec![
        ColumnDef {
            name: "id".to_owned(),
            data_type: RedshiftType::Int64,
            nullable: false,
        },
        ColumnDef {
            name: "payload".to_owned(),
            data_type: RedshiftType::Super,
            nullable: true,
        },
    ];

    let append_plan = plan_commit_batch(
        "analytics",
        runnel_redshift::DEFAULT_CONTROL_TABLE,
        "conn-1",
        "run-1",
        None,
        &[StreamLoadPlan {
            stream_name: "events".to_owned(),
            write_mode: WriteMode::Append,
            primary_key: vec![],
            columns: cols.clone(),
            existing_columns: cols.clone(),
            manifest_s3_uri: "s3://bucket/prefix/manifest.json".to_owned(),
            iam_role_arn: "arn:aws:iam::123456789012:role/RedshiftRead".to_owned(),
        }],
    )
    .expect("append plan");
    assert!(
        append_plan
            .batch_sqls
            .iter()
            .any(|s| s.contains("FORMAT AS PARQUET MANIFEST"))
    );
    assert!(
        append_plan
            .batch_sqls
            .iter()
            .any(|s| s.contains("SELECT 1 / CASE WHEN EXISTS"))
    );

    let overwrite_plan = plan_commit_batch(
        "analytics",
        runnel_redshift::DEFAULT_CONTROL_TABLE,
        "conn-1",
        "run-2",
        Some("run-1"),
        &[StreamLoadPlan {
            stream_name: "events".to_owned(),
            write_mode: WriteMode::Overwrite,
            primary_key: vec![],
            columns: cols.clone(),
            existing_columns: cols.clone(),
            manifest_s3_uri: "s3://bucket/prefix/manifest.json".to_owned(),
            iam_role_arn: "arn:aws:iam::123456789012:role/RedshiftRead".to_owned(),
        }],
    )
    .expect("overwrite plan");
    assert!(
        overwrite_plan
            .batch_sqls
            .iter()
            .any(|s| s.starts_with("DELETE FROM \"analytics\".\"events\""))
    );
    assert!(
        !overwrite_plan
            .batch_sqls
            .iter()
            .any(|s| s.contains("TRUNCATE"))
    );

    let dedup_missing_pk = plan_commit_batch(
        "analytics",
        runnel_redshift::DEFAULT_CONTROL_TABLE,
        "conn-1",
        "run-3",
        Some("run-2"),
        &[StreamLoadPlan {
            stream_name: "events".to_owned(),
            write_mode: WriteMode::DedupAppend,
            primary_key: vec![],
            columns: cols.clone(),
            existing_columns: cols.clone(),
            manifest_s3_uri: "s3://bucket/prefix/manifest.json".to_owned(),
            iam_role_arn: "arn:aws:iam::123456789012:role/RedshiftRead".to_owned(),
        }],
    );
    assert!(dedup_missing_pk.is_err());

    let evo = plan_schema_evolution("analytics", "events", &cols[..1], &cols);
    assert_eq!(
        evo,
        vec!["ALTER TABLE \"analytics\".\"events\" ADD COLUMN \"payload\" SUPER"]
    );
}

#[test]
fn destination_document_validation() {
    let valid = json!({
        "region": "us-east-1",
        "database": "dev",
        "target_schema": "public",
        "workgroup_name": "default-wg",
        "s3_bucket": "my-bucket",
        "iam_role_arn": "arn:aws:iam::123456789012:role/RedshiftRead"
    });
    assert!(check_destination_document(&valid).is_ok());

    let both = json!({
        "region": "us-east-1",
        "database": "dev",
        "target_schema": "public",
        "cluster_identifier": "c1",
        "workgroup_name": "wg1",
        "s3_bucket": "my-bucket",
        "iam_role_arn": "arn:aws:iam::123456789012:role/RedshiftRead"
    });
    assert!(check_destination_document(&both).is_err());
}

#[test]
fn loopback_http_server_executes_commit_and_cancel() {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("bind loopback");
    let addr = server.server_addr().to_ip().expect("ip addr");
    let endpoint = format!("http://{addr}/");

    let responses = Arc::new(Mutex::new(VecDeque::from(vec![
        // 3 pre-batch DDLs: ExecuteStatement + DescribeStatement(FINISHED) each
        json!({"Id": "ddl-1"}).to_string(),
        json!({"Status": "FINISHED"}).to_string(),
        json!({"Id": "ddl-2"}).to_string(),
        json!({"Status": "FINISHED"}).to_string(),
        json!({"Id": "ddl-3"}).to_string(),
        json!({"Status": "FINISHED"}).to_string(),
        // BatchExecuteStatement + DescribeStatement(STARTED -> FINISHED)
        json!({"Id": "batch-1"}).to_string(),
        json!({"Status": "STARTED"}).to_string(),
        json!({"Status": "FINISHED"}).to_string(),
        // CancelStatement
        json!({}).to_string(),
    ])));

    let resp_clone = Arc::clone(&responses);
    let handle = std::thread::spawn(move || {
        for req in server.incoming_requests() {
            let body = resp_clone
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| "{}".to_owned());
            let response = tiny_http::Response::from_string(body).with_status_code(200);
            let _ = req.respond(response);
            if resp_clone.lock().unwrap().is_empty() {
                break;
            }
        }
    });

    let cfg = DataApiConfig {
        region: "us-east-1".to_owned(),
        target: RedshiftTarget::Serverless {
            workgroup_name: "wg-test".to_owned(),
            database: "dev".to_owned(),
            secret_arn: None,
        },
        endpoint_override: Some(endpoint),
        poll_interval: Duration::from_millis(1),
        poll_timeout: Duration::from_secs(5),
    };
    let creds = StaticCredentials::new("AKIATEST", "SECRETTEST", None);
    let mut http = ReqwestRedshiftHttp::new(Duration::from_secs(5)).unwrap();

    let cols = vec![ColumnDef {
        name: "id".to_owned(),
        data_type: RedshiftType::Int64,
        nullable: false,
    }];
    let outcome = commit_staged_run(
        &mut http,
        &cfg,
        &creds,
        "analytics",
        "conn-1",
        "run-1",
        None,
        &[StreamLoadPlan {
            stream_name: "events".to_owned(),
            write_mode: WriteMode::Append,
            primary_key: vec![],
            columns: cols.clone(),
            existing_columns: cols,
            manifest_s3_uri: "s3://bucket/manifest.json".to_owned(),
            iam_role_arn: "arn:aws:iam::123456789012:role/RedshiftRead".to_owned(),
        }],
        1_700_000_000,
    )
    .expect("commit_staged_run");

    assert_eq!(
        outcome,
        CommitOutcome::Committed {
            client_token: client_token_for_run("run-1")
        }
    );

    cancel_statement(&mut http, &cfg, &creds, "batch-1", 1_700_000_000).expect("cancel");
    let _ = handle.join();
}

/// The check of an existing table compares what the service reports with what a `CREATE TABLE`
/// of this destination makes, so the two spellings of every kind must say the same thing.
#[test]
fn the_catalog_spelling_of_every_column_kind_agrees_with_its_definition() {
    use runnel_redshift::ColumnKind;
    let kinds = [
        (
            ColumnKind::Text,
            "VARCHAR(65535)",
            "character varying",
            Some(65_535),
            None,
        ),
        (
            ColumnKind::Json,
            "VARCHAR(65535)",
            "character varying",
            Some(65_535),
            None,
        ),
        (ColumnKind::BigInt, "BIGINT", "bigint", None, None),
        (
            ColumnKind::Double,
            "DOUBLE PRECISION",
            "double precision",
            None,
            None,
        ),
        (
            ColumnKind::Decimal {
                precision: 18,
                scale: 4,
            },
            "DECIMAL(18, 4)",
            "numeric",
            None,
            Some((18, 4)),
        ),
        (ColumnKind::Boolean, "BOOLEAN", "boolean", None, None),
        (ColumnKind::Date, "DATE", "date", None, None),
        (
            ColumnKind::Timestamp,
            "TIMESTAMP",
            "timestamp without time zone",
            None,
            None,
        ),
        (
            ColumnKind::TimestampTz,
            "TIMESTAMPTZ",
            "timestamp with time zone",
            None,
            None,
        ),
        (
            ColumnKind::Time,
            "TIME",
            "time without time zone",
            None,
            None,
        ),
    ];
    for (kind, sql, data_type, length, numeric) in kinds {
        let catalog = kind.catalog();
        assert_eq!(kind.sql(), sql);
        assert_eq!(catalog.data_type, data_type, "{sql}");
        assert_eq!(catalog.length, length, "{sql}");
        assert_eq!(catalog.numeric, numeric, "{sql}");
    }
}
