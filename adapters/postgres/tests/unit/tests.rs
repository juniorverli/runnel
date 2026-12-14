use postgres::NoTls;
#[path = "tests/json_contract.rs"]
mod json_contract;
#[path = "tests/memory.rs"]
mod memory;
#[path = "tests/publication.rs"]
mod publication;
#[path = "tests/support.rs"]
mod support;

/// A server that refuses the SSL request (`N`) and then records any further
/// bytes, as a plaintext-only server would receive a startup message and
/// password.
fn plaintext_only_server() -> (u16, std::thread::JoinHandle<usize>) {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut ssl_request = [0_u8; 8];
        stream.read_exact(&mut ssl_request).unwrap();
        stream.write_all(b"N").unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_millis(500)))
            .unwrap();
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest);
        rest.len()
    });
    (port, handle)
}

#[test]
fn a_server_that_refuses_tls_is_not_sent_the_startup_message_or_password() {
    let (port, server) = plaintext_only_server();
    let mut options = Config::new();
    options
        .host("127.0.0.1")
        .port(port)
        .user("u")
        .password("secret-password")
        .dbname("d")
        .connect_timeout(std::time::Duration::from_secs(3));
    assert!(connect_client(&mut options, SslMode::Require, None).is_err());
    assert_eq!(
        server.join().unwrap(),
        0,
        "nothing may follow a refused SSL request"
    );
}

use super::*;
use runnel_core::execution::{
    CancellationPort, HttpPort, Limits, Mode, SecretPort, SecretValue, SystemClock,
};
use runnel_core::secrets::SecretRef;
use serde_json::Map;
use std::collections::BTreeMap;

fn documents() -> (Value, Value) {
    register().unwrap();
    (
        json!({"kind":"postgres","streams":[{"name":"orders","schema":"public","table":"orders","primary_key":["id"],"cursor_field":"updated_id","json_schema":{"type":"object"}}]}),
        json!({"streams":[{"name":"orders","sync_mode":"incremental"}],"config":{"host":"localhost","database":"runnel","username":"reader"},"secrets":{"password":"projects/test/secrets/postgres/versions/latest"}}),
    )
}

#[test]
fn compiles_full_and_incremental_table_contract() {
    let (source, pipeline) = documents();
    let plan = compile_document(&source, &pipeline).unwrap();
    assert_eq!(
        plan.streams[0].supported_sync_modes,
        [SyncMode::FullRefresh, SyncMode::Incremental]
    );
    assert_eq!(plan.selected_streams[0].sync_mode, SyncMode::Incremental);
    assert_eq!(plan.adapter_plan["queries"][0]["table"], "orders");
}

#[test]
fn a_datetime_cursor_is_declared_and_reaches_the_adapter_plan() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["cursor_field"] = json!("updated_at");
    source["streams"][0]["cursor_kind"] = json!("datetime");
    source["streams"][0]["json_schema"] = json!({
        "type": "object",
        "properties": {"updated_at": {"type": "string", "format": "date-time"}}
    });
    let plan = compile_document(&source, &pipeline).unwrap();
    assert_eq!(
        plan.streams[0].cursor_kind,
        Some(SourceCursorKind::Datetime)
    );
    assert_eq!(plan.adapter_plan["queries"][0]["cursor_kind"], "datetime");
}

#[test]
fn an_absent_cursor_kind_stays_incrementing() {
    let (source, pipeline) = documents();
    let plan = compile_document(&source, &pipeline).unwrap();
    assert_eq!(
        plan.streams[0].cursor_kind,
        Some(SourceCursorKind::Incrementing)
    );
    assert_eq!(
        plan.adapter_plan["queries"][0]["cursor_kind"],
        "incrementing"
    );
}

#[test]
fn a_cursor_kind_that_is_unknown_or_has_no_cursor_is_refused() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["cursor_kind"] = json!("timestamp");
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-POSTGRES-CURSOR-KIND-INVALID"
    );

    let (mut source, pipeline) = documents();
    source["streams"][0]["cursor_kind"] = json!("datetime");
    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("cursor_field");
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-POSTGRES-CURSOR-KIND-INVALID"
    );
}

#[test]
fn gcp_iam_does_not_require_a_password_reference() {
    let (source, mut pipeline) = documents();
    pipeline["secrets"]
        .as_object_mut()
        .unwrap()
        .remove("password");
    pipeline["config"]["auth"] = json!("gcp_iam");
    #[cfg(not(feature = "gcp-iam"))]
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-POSTGRES-IAM-NOT-COMPILED"
    );
    #[cfg(feature = "gcp-iam")]
    compile_document(&source, &pipeline).expect("the IAM build accepts gcp_iam");
}

#[test]
fn gcp_iam_refuses_disabled_tls() {
    let (source, mut pipeline) = documents();
    pipeline["config"]["ssl_mode"] = json!("disable");
    compile_document(&source, &pipeline).expect("password authentication allows TLS off");

    pipeline["config"]["auth"] = json!("gcp_iam");
    let error = compile_document(&source, &pipeline).unwrap_err();
    assert_eq!(error.code, "RNL-POSTGRES-IAM-NEEDS-TLS");
}

#[cfg(feature = "gcp-iam")]
#[test]
fn gcp_iam_requests_the_cloud_sql_login_scope() {
    assert_eq!(
        CLOUD_SQL_LOGIN_SCOPE,
        "https://www.googleapis.com/auth/sqlservice.login"
    );
}

#[test]
fn an_unknown_auth_mode_is_refused() {
    let (source, mut pipeline) = documents();
    pipeline["config"]["auth"] = json!("kerberos");
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-SOURCE-CONFIG-INVALID"
    );
}

#[test]
fn client_certificate_references_come_in_pairs_and_need_tls() {
    let (source, mut pipeline) = documents();
    pipeline["secrets"]["client_certificate"] = json!("projects/p/secrets/client-cert/versions/1");
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-POSTGRES-CLIENT-CERTIFICATE-INCOMPLETE"
    );

    pipeline["secrets"]["client_key"] = json!("projects/p/secrets/client-key/versions/1");
    compile_document(&source, &pipeline).expect("a pair validates");

    pipeline["config"]["ssl_mode"] = json!("disable");
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-POSTGRES-CLIENT-CERTIFICATE-NEEDS-TLS"
    );
}

#[test]
fn pipeline_preflight_accepts_secret_reference_without_inline_password() {
    register().unwrap();
    let config = json!({"host":"db.internal","database":"runnel","username":"reader"});
    let references = BTreeSet::from(["password".to_owned()]);
    assert!(sources::validate_configuration(SOURCE_TYPE, &config, &references).is_empty());
    assert!(sources::validate_configuration(SOURCE_TYPE, &config, &BTreeSet::new()).is_empty());
}

#[test]
fn rejects_unsupported_tls_and_missing_password_reference_offline() {
    let (source, mut pipeline) = documents();
    pipeline["config"]["ssl_mode"] = json!("prefer");
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-SOURCE-CONFIG-INVALID"
    );

    let (source, mut pipeline) = documents();
    pipeline.as_object_mut().unwrap().remove("secrets");
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-POSTGRES-PASSWORD-REFERENCE-MISSING"
    );
}

#[test]
fn rejects_sql_in_identifiers_and_unknown_fields_before_connecting() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["table"] = json!("orders; DROP TABLE users");
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-POSTGRES-IDENTIFIER-INVALID"
    );
    let (mut source, pipeline) = documents();
    source["surprise"] = json!(true);
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-POSTGRES-SOURCE-INVALID"
    );
}

#[test]
fn a_name_is_quoted_so_that_it_cannot_end_its_identifier() {
    assert_eq!(quote_identifier("orders"), r#""orders""#);
    assert_eq!(quote_identifier(r#"we"ird"#), r#""we""ird""#);
    assert_eq!(
        quote_identifier(r#"id" FROM secrets --"#),
        r#""id"" FROM secrets --""#
    );
}

#[test]
fn check_probes_the_declared_key_and_cursor_with_quoted_names() {
    let plan = json!({"schema":"public","table":"orders","primary_key":["we\"ird","id"],"cursor_field":"updated_id"});
    let statements = check_statements(&plan, false).unwrap();
    assert_eq!(
        statements.table,
        r#"SELECT * FROM "public"."orders" LIMIT 0"#
    );
    assert_eq!(statements.all_columns, None);
    assert_eq!(
        statements.columns.as_deref(),
        Some(r#"SELECT "we""ird", "id", "updated_id" FROM "public"."orders" LIMIT 0"#)
    );
    assert_eq!(statements.cursor_field, Some("updated_id"));
    let plan = json!({"schema":"public","table":"orders","primary_key":["id\u{0}"]});
    assert!(check_statements(&plan, false).is_err());
}

#[test]
fn check_of_a_table_without_key_or_cursor_probes_only_the_table() {
    let plan = json!({"schema":"public","table":"orders","primary_key":[],"cursor_field":null});
    let statements = check_statements(&plan, false).unwrap();
    assert_eq!(
        statements.table,
        r#"SELECT * FROM "public"."orders" LIMIT 0"#
    );
    assert_eq!(statements.columns, None);
    assert_eq!(statements.cursor_field, None);
}

#[test]
fn check_of_a_change_capture_stream_does_not_query_the_synthetic_cursor() {
    let pipeline = json!({"id":"orders_cdc","streams":[{"name":"orders","primary_key":["id"]}],"config":{"host":"localhost","database":"runnel","username":"reader","replication_method":"cdc"},"secrets":{"password":"projects/test/secrets/postgres/versions/latest"}});
    register().unwrap();
    let plan = compile_document(&json!({"kind":"postgres"}), &pipeline).unwrap();
    let query = &plan.adapter_plan["queries"][0];
    assert_eq!(query["cursor_field"], "_runnel_cdc_cursor");
    let statements = check_statements(query, true).unwrap();
    assert_eq!(
        statements.columns.as_deref(),
        Some(r#"SELECT "id" FROM "public"."orders" LIMIT 0"#)
    );
    assert_eq!(statements.cursor_field, None);
    // The slot is fixed when the pipeline is compiled, and belongs to this pipeline.
    let slot = plan.adapter_plan["cdc_slot"].as_str().unwrap();
    assert!(slot.starts_with("runnel_cdc_"));
    let mut other = pipeline.clone();
    other["id"] = json!("orders_cdc_copy");
    let other = compile_document(&json!({"kind":"postgres"}), &other).unwrap();
    assert_ne!(other.adapter_plan["cdc_slot"], json!(slot));
}

#[test]
fn rejects_incremental_selection_without_cursor() {
    let (mut source, pipeline) = documents();
    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("cursor_field");
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-POSTGRES-SELECTION-INVALID"
    );
}

#[test]
fn imported_incrementing_cursor_accepts_number_or_decimal_string() {
    assert_eq!(
        parse_cursor_value(&json!(20), CursorKind::Incrementing),
        Ok(CursorValue::Integer(20))
    );
    assert_eq!(
        parse_cursor_value(&json!("20"), CursorKind::Incrementing),
        Ok(CursorValue::Integer(20))
    );
    assert_eq!(
        parse_cursor_value(&json!("20.5"), CursorKind::Incrementing),
        Err(ExecutionError::Configuration)
    );
}

#[test]
fn imported_datetime_cursor_accepts_rfc3339_and_naive_timestamps() {
    let rfc3339 = parse_cursor_value(&json!("2026-01-02T03:04:05Z"), CursorKind::Datetime).unwrap();
    let naive = parse_cursor_value(&json!("2026-01-02T03:04:05"), CursorKind::Datetime).unwrap();
    assert_eq!(rfc3339, naive);
    assert!(parse_cursor_value(&json!("not a date"), CursorKind::Datetime).is_err());
}

struct TestSecret;
impl SecretPort for TestSecret {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: "projects/local-fixture/secrets/postgres-test/versions/1".into(),
            value: "runnel-test".into(),
        })
    }
}

struct Collect(Vec<Value>);
impl runnel_core::execution::RecordSink for Collect {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.0.extend_from_slice(records);
        Ok(())
    }
}

struct NoHttp;
impl HttpPort for NoHttp {
    fn send(
        &mut self,
        _: &runnel_core::execution::HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<runnel_core::execution::HttpResponse, ExecutionError> {
        Err(ExecutionError::Unsupported)
    }
}

struct AlwaysCancelled;
impl CancellationPort for AlwaysCancelled {
    fn is_cancelled(&self) -> bool {
        true
    }
}

// dev/scripts/test-postgres-local.sh provisions this disposable service and
// sets the local-only connection environment for this integration check.
#[test]
#[ignore = "requires the disposable local PostgreSQL from dev/scripts/test-postgres-local.sh"]
fn local_postgres_snapshot_and_incremental_resume() {
    let port = support::port().to_string();
    register().unwrap();
    let mut db = Config::new();
    db.host("127.0.0.1");
    db.port(port.parse().unwrap());
    db.dbname("runnel_test");
    db.user("runnel_test");
    db.password("runnel-test");
    let mut client = db.connect(NoTls).unwrap();
    client.batch_execute("DROP TABLE IF EXISTS public.runnel_orders; CREATE TABLE public.runnel_orders (id BIGINT PRIMARY KEY, updated_id BIGINT NOT NULL, total DOUBLE PRECISION NOT NULL, label TEXT NOT NULL, created DATE NOT NULL, external_id UUID NOT NULL); INSERT INTO public.runnel_orders SELECT i, i * 10, (i * 12.5)::double precision, 'record-' || i, DATE '2026-10-01' + (i % 30)::int, md5(i::text)::uuid FROM generate_series(1, 1200) AS i;").unwrap();

    let source = json!({"kind":"postgres","streams":[{"name":"orders","schema":"public","table":"runnel_orders","primary_key":["id"],"cursor_field":"updated_id","json_schema":{"type":"object"}}]});
    let pipeline = json!({"streams":[{"name":"orders","sync_mode":"incremental"}],"config":{"host":"localhost","database":"runnel","username":"reader"},"secrets":{"password":"projects/test/secrets/postgres/versions/latest"}});
    let document_plan = compile_document(&source, &pipeline).unwrap();
    let descriptor = |source_mode| runnel_core::execution::SelectedStreamDescriptor {
        source_index: 0,
        stream_key: "public.orders".into(),
        source_mode,
        primary_key_paths: vec![vec!["id".into()]],
        cursor_field: Some("updated_id".into()),
    };
    let run = |source_mode,
               mode,
               cancellation: Option<&dyn CancellationPort>,
               committed_cursor_states: BTreeMap<usize, Value>,
               limits: &Limits| {
        let mut config = Map::new();
        config.insert("host".into(), json!("127.0.0.1"));
        config.insert("port".into(), json!(port.parse::<u16>().unwrap()));
        config.insert("database".into(), json!("runnel_test"));
        config.insert("username".into(), json!("runnel_test"));
        config.insert("ssl_mode".into(), json!("disable"));
        let secrets = BTreeMap::from([(
            "password".into(),
            SecretRef::from_backend("local/test".into()),
        )]);
        let mut secret_port = TestSecret;
        let mut clock = SystemClock::default();
        let mut sink = Collect(Vec::new());
        let mut http = NoHttp;
        let pins = BTreeMap::new();
        PostgresSource
            .execute(SourceRunContext {
                config: &config,
                secret_references: &secrets,
                selected_streams: vec![descriptor(source_mode)],
                adapter_plan: Some(&document_plan.adapter_plan),
                committed_cursor_states,
                limits,
                mode,
                allow_incremental: true,
                pins: &pins,
                http: &mut http,
                secrets: &mut secret_port,
                clock: &mut clock,
                sink: &mut sink,
                lease_supervisor: None,
                cancellation,
            })
            .map(|outcome| (sink.0, outcome))
    };
    let mut discover_config = Map::new();
    discover_config.insert("host".into(), json!("127.0.0.1"));
    discover_config.insert("port".into(), json!(1));
    discover_config.insert("database".into(), json!("runnel_test"));
    discover_config.insert("username".into(), json!("runnel_test"));
    let discover_secrets = BTreeMap::new();
    let mut discover_secret_port = TestSecret;
    let mut discover_clock = SystemClock::default();
    let mut discover_sink = Collect(Vec::new());
    let mut discover_http = NoHttp;
    let discover_outcome = PostgresSource
        .execute(SourceRunContext {
            config: &discover_config,
            secret_references: &discover_secrets,
            selected_streams: vec![descriptor(runnel_core::commit::SourceSyncMode::FullRefresh)],
            adapter_plan: Some(&document_plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &Limits::default(),
            mode: Mode::Discover,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut discover_http,
            secrets: &mut discover_secret_port,
            clock: &mut discover_clock,
            sink: &mut discover_sink,
            lease_supervisor: None,
            cancellation: None,
        })
        .unwrap();
    assert_eq!(
        discover_outcome.discovered_schemas.get(&0),
        Some(&json!({"type":"object"}))
    );
    assert!(discover_sink.0.is_empty());
    let (checked, check_outcome) = run(
        runnel_core::commit::SourceSyncMode::FullRefresh,
        Mode::Check,
        None,
        BTreeMap::new(),
        &Limits::default(),
    )
    .unwrap();
    assert!(checked.is_empty());
    assert_eq!(check_outcome.report.checked_streams, 1);
    let (snapshot, first) = run(
        runnel_core::commit::SourceSyncMode::FullRefresh,
        Mode::Read,
        None,
        BTreeMap::new(),
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(snapshot.len(), 1_200);
    assert_eq!(first.report.pages, 3);
    let first_record = snapshot.iter().find(|record| record["id"] == 1).unwrap();
    assert_eq!(first_record["total"], 12.5);
    assert_eq!(first_record["label"], "record-1");
    assert_eq!(first_record["created"], "2026-10-02");
    assert_eq!(
        first_record["external_id"],
        "c4ca4238-a0b9-2382-0dcc-509a6f75849b"
    );
    assert!(first.next_cursor_states.is_empty());
    let (resumed, second) = run(
        runnel_core::commit::SourceSyncMode::Incremental,
        Mode::Read,
        None,
        BTreeMap::from([(0, json!(11_990))]),
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0]["id"], 1_200);
    assert_eq!(second.report.records, 1);

    client
        .batch_execute("ALTER TABLE public.runnel_orders ADD COLUMN large_value TEXT NOT NULL DEFAULT ''; UPDATE public.runnel_orders SET large_value = repeat('x', 100_000) WHERE id = 1200;")
        .unwrap();
    let tight_limits = Limits {
        response_bytes: 1_024,
        total_bytes: 8 * 1024 * 1024,
        ..Limits::default()
    };
    let oversized = run(
        runnel_core::commit::SourceSyncMode::Incremental,
        Mode::Read,
        None,
        BTreeMap::from([(0, json!(11_990))]),
        &tight_limits,
    );
    assert_eq!(oversized.err(), Some(ExecutionError::Budget));

    let cancelled = AlwaysCancelled;
    let cancelled_result = run(
        runnel_core::commit::SourceSyncMode::FullRefresh,
        Mode::Read,
        Some(&cancelled),
        BTreeMap::new(),
        &Limits::default(),
    );
    assert_eq!(cancelled_result.err(), Some(ExecutionError::Cancelled));

    // `numeric` is a supported column type (docs/reference/sources/postgres.md): every read inspects the
    // columns again, so a column added after the first run is read, with its exact value, and is
    // neither refused nor left out of the record.
    client
        .batch_execute("ALTER TABLE public.runnel_orders ADD COLUMN opaque NUMERIC DEFAULT 1")
        .unwrap();
    let (widened, _) = run(
        runnel_core::commit::SourceSyncMode::Incremental,
        Mode::Read,
        None,
        BTreeMap::from([(0, json!(11_990))]),
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(widened.len(), 1);
    assert_eq!(widened[0]["opaque"], json!(1));

    // A column of a type outside the supported list is refused rather than dropped.
    client
        .batch_execute("ALTER TABLE public.runnel_orders ADD COLUMN unreadable TSVECTOR")
        .unwrap();
    let failed = run(
        runnel_core::commit::SourceSyncMode::Incremental,
        Mode::Read,
        None,
        BTreeMap::from([(0, json!(11_990))]),
        &Limits::default(),
    );
    assert_eq!(failed.err(), Some(ExecutionError::Unsupported));
}

fn column_documents() -> (Value, Value) {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["json_schema"] = json!({
        "type": "object",
        "required": ["id"],
        "properties": {
            "id": {"type": "integer"},
            "updated_id": {"type": "integer"},
            "email": {"type": "string"},
            "total": {"type": "number"}
        }
    });
    pipeline["streams"][0]["columns"] = json!(["id", "updated_id", "total"]);
    (source, pipeline)
}

#[test]
fn listed_columns_reach_the_plan_and_narrow_the_declared_schema() {
    let (source, pipeline) = column_documents();
    let plan = compile_document(&source, &pipeline).unwrap();
    assert_eq!(
        plan.adapter_plan["queries"][0]["columns"],
        json!(["id", "updated_id", "total"])
    );
    let schema = plan.streams[0].json_schema.as_ref().unwrap();
    assert!(schema["properties"].get("email").is_none());
    assert!(schema["properties"].get("total").is_some());
    assert!(
        plan.adapter_plan["queries"][0]["json_schema"]["properties"]
            .get("email")
            .is_none()
    );
}

#[test]
fn an_unknown_column_and_a_dropped_key_or_cursor_are_refused_offline() {
    let (source, mut pipeline) = column_documents();
    pipeline["streams"][0]["columns"] = json!(["id", "updated_id", "nope"]);
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-COLUMNS-UNKNOWN"
    );
    pipeline["streams"][0]["columns"] = json!(["updated_id", "total"]);
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-COLUMNS-KEY-OMITTED"
    );
    pipeline["streams"][0]["columns"] = json!(["id", "total"]);
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-COLUMNS-KEY-OMITTED"
    );
    pipeline["streams"][0]["columns"] = json!([]);
    assert_eq!(
        compile_document(&source, &pipeline).unwrap_err().code,
        "RNL-COLUMNS-INVALID"
    );
}

#[test]
fn check_of_a_listed_stream_probes_the_listed_columns_and_proves_each_exists() {
    let plan =
        json!({"schema":"public","table":"orders","primary_key":["id"],"columns":["id","total"]});
    let statements = check_statements(&plan, false).unwrap();
    assert_eq!(
        statements.table,
        r#"SELECT "id", "total" FROM "public"."orders" LIMIT 0"#
    );
    assert_eq!(
        statements.all_columns.as_deref(),
        Some(r#"SELECT * FROM "public"."orders" LIMIT 0"#)
    );
    assert_eq!(
        statements.selected,
        Some(vec!["id".to_owned(), "total".to_owned()])
    );
}
