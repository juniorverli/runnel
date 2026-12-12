use std::time::Duration;

use crate::auth::{
    JWT_TTL_SECONDS, SnowflakeAuth, build_jwt_claims, public_key_fingerprint_from_spki_der,
};
use crate::control::{RecoveryDecision, decide_recovery};
use crate::planner::{
    ColumnDef, PlannerError, SnowflakeType, StreamLoadPlan, WriteMode, map_json_type,
    plan_commit_transaction, plan_schema_evolution, quote_ident,
};
use crate::run::{CommitOutcome, commit_staged_run};
use crate::sql_api::{
    PollState, ReqwestSnowflakeHttp, SqlApiConfig, SqlApiHttpResponse, classify_response,
};

#[test]
fn jwt_claims_and_fingerprint() {
    let spki = b"mock-spki-der-bytes";
    let fp = public_key_fingerprint_from_spki_der(spki);
    assert!(!fp.is_empty());

    let claims =
        build_jwt_claims("xy12345.us-east-1", "runnel_svc", &fp, 1_700_000_000).expect("claims");
    assert_eq!(
        claims.iss,
        format!("XY12345.US-EAST-1.RUNNEL_SVC.SHA256:{fp}")
    );
    assert_eq!(claims.sub, "XY12345.US-EAST-1.RUNNEL_SVC");
    assert_eq!(claims.iat, 1_700_000_000);
    assert_eq!(claims.exp, 1_700_000_000 + JWT_TTL_SECONDS);
}

#[test]
fn identifier_quoting_preserves_case_and_escapes_quotes() {
    assert_eq!(quote_ident("Orders").unwrap(), "\"Orders\"");
    assert_eq!(
        quote_ident("weird\"name; DROP TABLE x;--").unwrap(),
        "\"weird\"\"name; DROP TABLE x;--\""
    );
    assert_eq!(quote_ident(""), Err(PlannerError::EmptyIdentifier));
    assert!(matches!(
        quote_ident("bad\0id"),
        Err(PlannerError::InvalidIdentifier(_))
    ));
}

#[test]
fn type_mapping_and_schema_evolution() {
    assert_eq!(map_json_type("object", None, None), SnowflakeType::Variant);
    assert_eq!(
        map_json_type("number", None, Some(6)),
        SnowflakeType::Number {
            precision: 38,
            scale: 6
        }
    );
    assert_eq!(
        map_json_type("string", Some("date-time"), None),
        SnowflakeType::TimestampTz
    );
    assert_eq!(
        map_json_type("string", Some("date-time-ntz"), None),
        SnowflakeType::TimestampNtz
    );
    assert_eq!(
        map_json_type("string", Some("binary"), None),
        SnowflakeType::Binary
    );

    let existing = vec![ColumnDef {
        name: "id".to_owned(),
        data_type: SnowflakeType::Number {
            precision: 38,
            scale: 0,
        },
        nullable: false,
    }];
    let incoming = vec![
        ColumnDef {
            name: "id".to_owned(),
            data_type: SnowflakeType::Number {
                precision: 38,
                scale: 0,
            },
            nullable: false,
        },
        ColumnDef {
            name: "payload".to_owned(),
            data_type: SnowflakeType::Variant,
            nullable: true,
        },
    ];
    let ddl = plan_schema_evolution("\"DB\".\"SCH\".\"T\"", &existing, &incoming).unwrap();
    assert_eq!(
        ddl,
        vec!["ALTER TABLE \"DB\".\"SCH\".\"T\" ADD COLUMN \"payload\" VARIANT"]
    );
}

#[test]
fn statement_generation_for_all_write_modes() {
    for mode in [
        WriteMode::Append,
        WriteMode::Overwrite,
        WriteMode::IncrementalDedup,
        WriteMode::OverwriteDeduped,
    ] {
        let plan = plan_commit_transaction(
            "ANALYTICS",
            "PUBLIC",
            crate::control::DEFAULT_CONTROL_TABLE,
            "conn-1",
            "run-1",
            &[StreamLoadPlan {
                stream: "orders".to_owned(),
                target_table: "orders".to_owned(),
                staging_table: "_runnel_stage_orders_run1".to_owned(),
                stage_name: "RUNNEL_STAGE".to_owned(),
                staged_files: vec!["orders/part-0.parquet".to_owned()],
                columns: vec![
                    ColumnDef {
                        name: "id".to_owned(),
                        data_type: SnowflakeType::Number {
                            precision: 38,
                            scale: 0,
                        },
                        nullable: false,
                    },
                    ColumnDef {
                        name: "raw".to_owned(),
                        data_type: SnowflakeType::Variant,
                        nullable: true,
                    },
                ],
                primary_key: vec!["id".to_owned()],
                write_mode: mode,
            }],
        )
        .expect("plan");

        assert!(
            plan.pre_transaction_ddl
                .iter()
                .all(|s| !s.starts_with("BEGIN"))
        );
        assert!(plan.transaction_sql.starts_with("BEGIN;\n"));
        assert!(plan.transaction_sql.ends_with(";\nCOMMIT"));
        assert!(
            plan.transaction_sql
                .contains("FILES = ('orders/part-0.parquet')")
        );
        assert!(
            plan.transaction_sql
                .contains("MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE")
        );
        assert_eq!(plan.bindings.get("1").unwrap().value, "conn-1");
        assert_eq!(plan.bindings.get("2").unwrap().value, "run-1");
    }
}

#[test]
fn polling_state_machine_and_recovery_table() {
    assert_eq!(
        classify_response(&SqlApiHttpResponse {
            status: 200,
            body: r#"{"code":"090001","message":"Statement executed successfully."}"#.to_owned(),
        })
        .unwrap(),
        PollState::Succeeded(None)
    );
    assert_eq!(
        classify_response(&SqlApiHttpResponse {
            status: 202,
            body: r#"{"statementHandle":"handle-123"}"#.to_owned(),
        })
        .unwrap(),
        PollState::Pending {
            handle: "handle-123".to_owned()
        }
    );

    assert_eq!(
        decide_recovery(Some("run-2"), "run-2", Some("run-1")),
        RecoveryDecision::AlreadyCommitted
    );
    assert_eq!(
        decide_recovery(Some("run-1"), "run-2", Some("run-1")),
        RecoveryDecision::SafeToRetry
    );
    assert_eq!(
        decide_recovery(None, "run-2", None),
        RecoveryDecision::SafeToRetry
    );
    assert_eq!(
        decide_recovery(Some("run-9"), "run-2", Some("run-1")),
        RecoveryDecision::LostRace {
            observed_run_key: "run-9".to_owned()
        }
    );
}

#[test]
fn loopback_sql_api_async_poll_and_commit() {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("bind loopback");
    let addr = server.server_addr().to_ip().unwrap();
    let base_url = format!("http://{addr}");

    let handle = std::thread::spawn(move || {
        // Expect 4 pre-transaction DDL statements (200), 1st tx POST (202), 1st poll GET (200).
        for i in 0..6 {
            let req = server.recv().expect("recv");
            let url = req.url().to_owned();
            if i == 4 && url.starts_with("/api/v2/statements?") {
                let resp = tiny_http::Response::from_string(
                    r#"{"statementHandle":"h-1","message":"Async"}"#,
                )
                .with_status_code(202);
                req.respond(resp).unwrap();
            } else {
                let resp = tiny_http::Response::from_string(
                    r#"{"code":"090001","message":"Statement executed successfully."}"#,
                )
                .with_status_code(200);
                req.respond(resp).unwrap();
            }
        }
    });

    let cfg = SqlApiConfig {
        base_url,
        database: "ANALYTICS".to_owned(),
        schema: "PUBLIC".to_owned(),
        warehouse: Some("COMPUTE_WH".to_owned()),
        role: None,
        auth: SnowflakeAuth::OAuth {
            token: "test-oauth-token".to_owned(),
        },
        poll_interval: Duration::from_millis(1),
        max_polls: 5,
    };
    let mut http = ReqwestSnowflakeHttp::default();
    let outcome = commit_staged_run(
        &mut http,
        &cfg,
        "conn-1",
        "run-1",
        None,
        &[StreamLoadPlan {
            stream: "orders".to_owned(),
            target_table: "orders".to_owned(),
            staging_table: "_runnel_stage_orders_run1".to_owned(),
            stage_name: "RUNNEL_STAGE".to_owned(),
            staged_files: vec!["orders/part-0.parquet".to_owned()],
            columns: vec![ColumnDef {
                name: "id".to_owned(),
                data_type: SnowflakeType::Number {
                    precision: 38,
                    scale: 0,
                },
                nullable: false,
            }],
            primary_key: vec!["id".to_owned()],
            write_mode: WriteMode::Append,
        }],
        "req-uuid-1",
        1_700_000_000,
    )
    .expect("commit");

    assert_eq!(
        outcome,
        CommitOutcome::Committed {
            request_id: "req-uuid-1".to_owned()
        }
    );
    handle.join().unwrap();
}

// ---- the run path ----------------------------------------------------------------------------

mod run_path {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use runnel_core::commit::{CasResult, CommitControlPort, CommitError};
    use serde_json::{Value, json};

    use crate::columns::{Column, DescribedColumn, Kind, Origin, columns, missing_columns};
    use crate::control::{account_base_url, check_destination_document, valid_account_identifier};
    use crate::sink::{target_name, target_names};
    use crate::sql_api::{
        SnowflakeHttpPort, SqlApiConfig, SqlApiError, SqlApiHttpResponse, SqlApiMethod,
    };
    use crate::store::{Control, Move, Planned, Session, publication_statements};
    use crate::{SnowflakeAuth, classify_response};

    type Sent = Arc<Mutex<Vec<(String, Value)>>>;

    /// Records each statement with its bindings and answers from a queue of result sets.
    struct Scripted {
        sent: Sent,
        answers: VecDeque<Value>,
    }

    impl SnowflakeHttpPort for Scripted {
        fn send(
            &mut self,
            _: SqlApiMethod,
            _: &str,
            _: &[(String, String)],
            body: Option<&str>,
        ) -> Result<SqlApiHttpResponse, SqlApiError> {
            let body: Value = serde_json::from_str(body.unwrap()).unwrap();
            self.sent.lock().unwrap().push((
                body["statement"].as_str().unwrap().to_owned(),
                body.get("bindings").cloned().unwrap_or(Value::Null),
            ));
            Ok(SqlApiHttpResponse {
                status: 200,
                body: json!({"data": self.answers.pop_front().expect("an answer is scripted")})
                    .to_string(),
            })
        }
    }

    fn control(answers: Vec<Value>) -> (Control, Sent) {
        let sent = Sent::default();
        let session = Session::new(
            Box::new(Scripted {
                sent: sent.clone(),
                answers: answers.into(),
            }),
            SqlApiConfig {
                base_url: "https://myorg-myaccount.snowflakecomputing.com".into(),
                database: "ANALYTICS".into(),
                schema: "RAW".into(),
                warehouse: None,
                role: None,
                auth: SnowflakeAuth::OAuth {
                    token: "token".into(),
                },
                poll_interval: Duration::from_millis(1),
                max_polls: 1,
            },
        );
        let db = Arc::new(Mutex::new(session));
        (
            Control {
                db,
                table: "\"ANALYTICS\".\"RAW\".\"runnel_control_objects\"".into(),
            },
            sent,
        )
    }

    const IO: Duration = Duration::from_secs(1);

    #[test]
    fn an_account_is_an_identifier_and_never_a_url() {
        for account in ["myorg-myaccount", "xy12345.us-east-1.aws", "my_org-acct_1"] {
            assert!(valid_account_identifier(account), "{account}");
            assert_eq!(
                account_base_url(account).unwrap(),
                format!("https://{account}.snowflakecomputing.com")
            );
        }
        for account in [
            "",
            "https://collector.example",
            "http://127.0.0.1:8080",
            "collector.example/path",
            "collector.example:443",
            "user@collector.example",
            "collector.example?x",
            "collector.example#x",
            "a..b",
            ".a",
            "a.b.c.d.e",
            "-a",
            "a b",
        ] {
            assert!(!valid_account_identifier(account), "{account}");
            assert_eq!(account_base_url(account), None);
            let document = json!({
                "type": "snowflake", "account": account, "database": "D",
                "oauth_token_secret": "env:TOKEN", "schema": {"type": "object"}
            });
            assert_eq!(
                check_destination_document(&document, IO),
                Err("/account"),
                "{account}"
            );
        }
    }

    #[test]
    fn the_namespace_is_part_of_the_table_and_two_streams_never_share_one() {
        assert_eq!(target_name("", "[\"sales\",\"orders\"]"), "sales_orders");
        assert_eq!(target_name("", "[\"ops\",\"orders\"]"), "ops_orders");
        assert_eq!(target_name("", "[null,\"orders\"]"), "orders");
        assert_eq!(
            target_name("raw", "[\"sales\",\"orders\"]"),
            "raw_sales_orders"
        );
        assert_eq!(
            target_names("", &["[\"sales\",\"orders\"]", "[\"ops\",\"orders\"]"]).unwrap(),
            ["sales_orders", "ops_orders"]
        );
        // A namespace and a name that join to one table are refused, before anything is written.
        for colliding in [
            ["[\"a\",\"b_c\"]", "[\"a_b\",\"c\"]"],
            ["[null,\"Orders\"]", "[null,\"orders\"]"],
            ["[null,\"runnel_control_objects\"]", "[null,\"x\"]"],
        ] {
            assert_eq!(
                target_names("", &colliding).unwrap_err(),
                CommitError::InvalidPreparedOutput
            );
        }
    }

    #[test]
    fn typed_columns_come_from_the_schema_and_refuse_what_they_cannot_hold() {
        let schema = json!({"type": "object", "properties": {
            "id": {"type": "integer"},
            "price": {"type": "number", "format": "decimal", "x-runnel-precision": 10, "x-runnel-scale": 2},
            "ratio": {"type": ["number", "null"]},
            "at": {"type": "string", "format": "date-time"},
            "tags": {"type": "array"},
            "ok": {"type": "boolean"}
        }});
        let all = columns(&schema).unwrap();
        let declared: Vec<(&str, String)> = all
            .iter()
            .filter(|column| column.origin == Origin::Declared)
            .map(|column| (column.name.as_str(), column.kind.sql()))
            .collect();
        assert_eq!(
            declared,
            [
                ("at", "TIMESTAMP_TZ".to_owned()),
                ("id", "NUMBER(38, 0)".to_owned()),
                ("ok", "BOOLEAN".to_owned()),
                ("price", "NUMBER(10, 2)".to_owned()),
                ("ratio", "NUMBER(38, 9)".to_owned()),
                ("tags", "VARIANT".to_owned()),
            ]
        );
        assert!(all.len() > declared.len(), "the contract columns follow");

        let text = |kind: Kind, value: Value| kind.encode(&value);
        assert_eq!(text(Kind::Integer, json!(12)), Ok(Some(json!("12"))));
        assert_eq!(text(Kind::Integer, json!(1.2e1)), Ok(Some(json!("12"))));
        assert_eq!(
            text(Kind::Integer, json!(1.5)),
            Err(CommitError::InvalidPreparedOutput)
        );
        let price = Kind::Decimal {
            precision: 10,
            scale: 2,
        };
        assert_eq!(text(price, json!(-0.05)), Ok(Some(json!("-0.05"))));
        assert_eq!(
            text(price, json!(1.005)),
            Err(CommitError::InvalidPreparedOutput)
        );
        assert_eq!(
            text(price, json!(123456789.5)),
            Err(CommitError::InvalidPreparedOutput)
        );
        assert_eq!(
            text(Kind::Timestamp, json!("2026-06-01T02:00:00.5+02:00")),
            Ok(Some(json!("2026-06-01 00:00:00.500000000 +0000")))
        );
        assert_eq!(text(Kind::Text, Value::Null), Ok(None));
        assert_eq!(
            text(Kind::Text, json!(7)),
            Err(CommitError::InvalidPreparedOutput)
        );
        assert_eq!(
            text(Kind::Json, json!({"a": [1, "x"]})),
            Ok(Some(json!("{\"a\":[1,\"x\"]}")))
        );
        let long: Value = serde_json::from_str("{\"a\": 0.12345678901234567890}").unwrap();
        assert_eq!(
            text(Kind::Json, long),
            Err(CommitError::InvalidPreparedOutput)
        );
    }

    #[test]
    fn an_existing_table_is_compared_column_by_column() {
        let expected = vec![
            Column {
                name: "id".into(),
                kind: Kind::Integer,
                origin: Origin::Declared,
            },
            Column {
                name: "name".into(),
                kind: Kind::Text,
                origin: Origin::Declared,
            },
        ];
        let described = |name: &str, data_type: &str, precision, scale| DescribedColumn {
            name: name.into(),
            data_type: data_type.into(),
            precision,
            scale,
        };
        // The same columns in another order are the same table: rows are written by name.
        let same = [
            described("name", "TEXT", None, None),
            described("id", "NUMBER", Some(38), Some(0)),
        ];
        assert!(missing_columns(&same, &expected).unwrap().is_empty());
        // A column the table lacks is reported, to be added.
        let lacking = [described("id", "NUMBER", Some(38), Some(0))];
        assert_eq!(
            missing_columns(&lacking, &expected).unwrap(),
            [&expected[1]]
        );
        // A column under another type, or another precision, is a mismatch.
        for other in [
            described("id", "TEXT", None, None),
            described("id", "NUMBER", Some(10), Some(0)),
            described("id", "FLOAT", None, None),
        ] {
            assert_eq!(
                missing_columns(&[other], &expected).unwrap_err(),
                CommitError::AppendIdentityMismatch
            );
        }
    }

    #[test]
    fn the_publication_is_one_guarded_transaction_and_truncates_nothing() {
        let ctl = "\"D\".\"S\".\"runnel_control_objects\"";
        let swap = (
            "connections/c/commit-pointer.json".to_owned(),
            7,
            b"{\"p\":1}".to_vec(),
        );
        let creates = vec![(
            "snowflake-commits/c/r/a.json".to_owned(),
            b"{\"r\":1}".to_vec(),
        )];
        let moves = vec![
            Move {
                target: "\"D\".\"S\".\"full\"".into(),
                stage: "\"D\".\"S\".\"s1\"".into(),
                columns: "\"a\"".into(),
                overwrite: true,
            },
            Move {
                target: "\"D\".\"S\".\"inc\"".into(),
                stage: "\"D\".\"S\".\"s2\"".into(),
                columns: "\"a\"".into(),
                overwrite: false,
            },
        ];
        let statements = publication_statements(ctl, &swap, &creates, &moves).unwrap();
        let pointer = "eyJwIjoxfQ==";
        let receipt = "eyJyIjoxfQ==";
        // A path holds exactly one row, and that row is the expected one: a second row of the
        // path, which the table's unenforced key allows, fails the condition.
        let exactly = |path: &str, generation: u32, bytes: &str| {
            format!(
                "(SELECT COUNT(*) FROM {ctl} WHERE \"path\" = '{path}') = 1 AND (SELECT COUNT(*) FROM {ctl} WHERE \"path\" = '{path}' AND \"generation\" = {generation} AND SHA2(\"bytes\", 256) = '{}') = 1",
                runnel_core::digest::sha256_hex(bytes)
            )
        };
        let fenced = exactly("connections/c/commit-pointer.json", 8, pointer);
        let receipt_held = exactly("snowflake-commits/c/r/a.json", 1, receipt);
        assert_eq!(
            statements,
            [
                "BEGIN".to_owned(),
                format!(
                    "UPDATE {ctl} SET \"bytes\" = '{pointer}', \"generation\" = \"generation\" + 1, \"updated_at\" = CURRENT_TIMESTAMP() WHERE \"path\" = 'connections/c/commit-pointer.json' AND \"generation\" = 7"
                ),
                format!("SELECT 1 / IFF({fenced}, 1, 0)"),
                format!(
                    "INSERT INTO {ctl} (\"path\", \"generation\", \"bytes\") SELECT 'snowflake-commits/c/r/a.json', 1, '{receipt}' WHERE NOT EXISTS (SELECT 1 FROM {ctl} WHERE \"path\" = 'snowflake-commits/c/r/a.json')"
                ),
                format!("SELECT 1 / IFF({receipt_held}, 1, 0)"),
                format!("DELETE FROM \"D\".\"S\".\"full\" WHERE {fenced}"),
                format!(
                    "INSERT INTO \"D\".\"S\".\"full\" (\"a\") SELECT \"a\" FROM \"D\".\"S\".\"s1\" WHERE {fenced}"
                ),
                format!(
                    "INSERT INTO \"D\".\"S\".\"inc\" (\"a\") SELECT \"a\" FROM \"D\".\"S\".\"s2\" WHERE {fenced}"
                ),
                format!("SELECT 1 / IFF({fenced}, 1, 0)"),
                format!("SELECT 1 / IFF({receipt_held}, 1, 0)"),
                "COMMIT".to_owned(),
            ]
        );
        // A path that could end a literal never reaches a statement.
        let hostile = (
            "connections/c'; DROP TABLE x; --/p.json".to_owned(),
            7,
            Vec::new(),
        );
        assert_eq!(
            publication_statements(ctl, &hostile, &[], &[]).unwrap_err(),
            CommitError::InvalidPreparedOutput
        );
    }

    #[test]
    fn the_control_table_binds_every_path_and_every_byte() {
        // A path and bytes that a string literal would read differently.
        let path = "connections/it's\\n/commit-pointer.json";
        let bytes = b"{\"note\":\"a'b\\\\n\"}".to_vec();
        let encoded = "eyJub3RlIjoiYSdiXFxuIn0=";
        let (mut store, sent) = control(vec![
            json!([["1", "0"]]),
            json!([["0", "0"]]),
            json!([["4", encoded]]),
        ]);
        assert_eq!(
            store
                .compare_and_swap(path, Some(3), bytes.clone(), IO)
                .unwrap(),
            CasResult::Written { generation: 4 }
        );
        assert_eq!(
            store
                .compare_and_swap(path, Some(3), bytes.clone(), IO)
                .unwrap(),
            CasResult::Conflict
        );
        let read = store.read(path, IO).unwrap().unwrap();
        assert_eq!((read.generation, read.bytes), (4, bytes));
        let sent = sent.lock().unwrap();
        let table = "\"ANALYTICS\".\"RAW\".\"runnel_control_objects\"";
        assert_eq!(
            sent[0].0,
            format!(
                "UPDATE {table} SET \"bytes\" = ?, \"generation\" = \"generation\" + 1, \"updated_at\" = CURRENT_TIMESTAMP() WHERE \"path\" = ? AND \"generation\" = ?"
            )
        );
        assert_eq!(
            sent[0].1,
            json!({
                "1": {"type": "TEXT", "value": encoded},
                "2": {"type": "TEXT", "value": path},
                "3": {"type": "FIXED", "value": "3"}
            })
        );
        assert_eq!(
            sent[2].0,
            format!("SELECT \"generation\", \"bytes\" FROM {table} WHERE \"path\" = ?")
        );
        assert_eq!(sent[2].1, json!({"1": {"type": "TEXT", "value": path}}));
    }

    #[test]
    fn a_planned_store_records_the_writes_of_a_publication_and_sends_none() {
        let (mut store, sent) = control(vec![json!([]), json!([])]);
        let mut planned = Planned::new(&mut store);
        assert_eq!(
            planned.create_immutable("r/1.json", b"one".to_vec(), IO),
            Ok(1)
        );
        assert_eq!(
            planned.read("r/1.json", IO).unwrap().unwrap().bytes,
            b"one".to_vec()
        );
        assert_eq!(
            planned.create_immutable("r/1.json", b"two".to_vec(), IO),
            Err(CommitError::ConcurrentModification)
        );
        assert_eq!(
            planned.compare_and_swap("p.json", Some(5), b"next".to_vec(), IO),
            Ok(CasResult::Written { generation: 6 })
        );
        assert_eq!(
            planned.swap,
            Some(("p.json".to_owned(), 5, b"next".to_vec()))
        );
        assert_eq!(planned.creates, [("r/1.json".to_owned(), b"one".to_vec())]);
        // The only request was the read that found the receipt path free.
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert!(
            sent[0]
                .0
                .starts_with("SELECT \"generation\", \"bytes\" FROM ")
        );
    }

    #[test]
    fn a_result_that_spans_partitions_is_refused_not_read_in_part() {
        let response = SqlApiHttpResponse {
            status: 200,
            body: json!({
                "data": [["1"]],
                "resultSetMetaData": {"partitionInfo": [{"rowCount": 1}, {"rowCount": 9}]}
            })
            .to_string(),
        };
        assert!(matches!(
            classify_response(&response),
            Err(SqlApiError::InvalidResponse(_))
        ));
    }
}
