use super::*;
use postgres::NoTls;
use runnel_core::commit::SourceSyncMode;
use runnel_core::execution::{RecordSink, SelectedStreamDescriptor};
use runnel_core::secrets::SecretRef;

pub(super) fn database() -> postgres::Client {
    let mut config = Config::new();
    config
        .host("127.0.0.1")
        .port(port())
        .dbname("runnel_test")
        .user("runnel_test")
        .password("runnel-test");
    config.connect(NoTls).unwrap()
}

pub(super) fn port() -> u16 {
    selected_port(
        std::env::var("RUNNEL_TEST_POSTGRES_DISPOSABLE")
            .ok()
            .as_deref(),
        std::env::var("RUNNEL_TEST_POSTGRES_PORT").ok().as_deref(),
    )
    .expect("native tests require explicit disposable PostgreSQL selection before any SQL")
}

fn selected_port(disposable: Option<&str>, port: Option<&str>) -> Result<u16, &'static str> {
    if disposable != Some("1") {
        return Err("set RUNNEL_TEST_POSTGRES_DISPOSABLE=1 for an owned disposable fixture");
    }
    port.filter(|value| {
        value
            .as_bytes()
            .first()
            .is_some_and(|byte| matches!(byte, b'1'..=b'9'))
            && value.bytes().all(|byte| byte.is_ascii_digit())
    })
    .and_then(|value| value.parse::<u16>().ok())
    .filter(|port| *port != 0)
    .ok_or("RUNNEL_TEST_POSTGRES_PORT must be an explicit nonzero u16 port")
}

#[test]
fn fixture_selection_requires_disposable_marker_before_accepting_a_port() {
    for marker in [None, Some(""), Some("0"), Some("true"), Some("yes")] {
        assert!(selected_port(marker, Some("5432")).is_err());
    }
    assert_eq!(selected_port(Some("1"), Some("5432")), Ok(5432));
    assert_eq!(selected_port(Some("1"), Some("65535")), Ok(65535));
}

#[test]
fn fixture_selection_refuses_absent_zero_and_invalid_ports() {
    for port in [
        None,
        Some(""),
        Some("0"),
        Some("-1"),
        Some("+5432"),
        Some("05432"),
        Some("65536"),
        Some("localhost:5432"),
        Some(" 5432"),
    ] {
        assert!(selected_port(Some("1"), port).is_err());
    }
}

pub(super) fn source(table: &str) -> Value {
    json!({"kind":"postgres","streams":[{"name":"items","schema":"public","table":table,"primary_key":["id"],"cursor_field":"id","json_schema":{"type":"object"}}]})
}

pub(super) fn connection() -> Value {
    json!({"id":"postgres-json-test","streams":[{"name":"items","sync_mode":"incremental"}],"config":{"host":"127.0.0.1","port":port(),"database":"runnel_test","username":"runnel_test","ssl_mode":"disable"},"secrets":{"password":"local/disposable-postgres"}})
}

pub(super) fn plan(table: &str) -> SourceDocumentPlan {
    register().unwrap();
    compile_document(&source(table), &connection()).unwrap()
}

pub(super) fn execute_with(
    plan: &SourceDocumentPlan,
    source_mode: SourceSyncMode,
    committed_cursor_states: BTreeMap<usize, Value>,
    limits: &Limits,
    sink: &mut impl RecordSink,
) -> Result<ExecutionOutcome, ExecutionError> {
    let connection = connection();
    let mut secret = TestSecret;
    let mut http = NoHttp;
    let mut clock = SystemClock::default();
    PostgresSource.execute(SourceRunContext {
        config: connection["config"].as_object().unwrap(),
        secret_references: &BTreeMap::from([(
            "password".into(),
            SecretRef::from_backend("local/disposable-postgres".into()),
        )]),
        selected_streams: plan
            .selected_streams
            .iter()
            .map(|selected| SelectedStreamDescriptor {
                source_index: selected.source_index,
                stream_key: format!("public.{}", plan.streams[selected.source_index].name),
                source_mode,
                primary_key_paths: plan.streams[selected.source_index].primary_key.clone(),
                cursor_field: plan.streams[selected.source_index].cursor_field.clone(),
            })
            .collect(),
        adapter_plan: Some(&plan.adapter_plan),
        committed_cursor_states,
        limits,
        mode: Mode::Read,
        allow_incremental: true,
        pins: &BTreeMap::new(),
        http: &mut http,
        secrets: &mut secret,
        clock: &mut clock,
        sink,
        lease_supervisor: None,
        cancellation: None,
    })
}

pub(super) fn read(
    table: &str,
    source_mode: SourceSyncMode,
    state: BTreeMap<usize, Value>,
) -> Result<(Vec<Value>, ExecutionOutcome), ExecutionError> {
    let mut sink = Collect(Vec::new());
    let outcome = execute_with(
        &plan(table),
        source_mode,
        state,
        &Limits::default(),
        &mut sink,
    )?;
    Ok((sink.0, outcome))
}
