//! Local composition through the real binary, HTTPS fixture and durable DuckDB.
use super::*;

fn run(fixture: &Fixture, key: &str) -> Output {
    run_with_secrets(fixture, key, None)
}

fn run_with_secrets(fixture: &Fixture, key: &str, secrets: Option<&std::path::Path>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command.env_remove("RUNNEL_LOCAL_SECRETS_FILE");
    if let Some(path) = secrets {
        command.env("RUNNEL_LOCAL_SECRETS_FILE", path);
    }
    let args = super::legacy_args::expand(&[
        "run".to_owned(),
        "--source".to_owned(),
        fixture
            .dir
            .join("source.json")
            .to_string_lossy()
            .into_owned(),
        "--connection".to_owned(),
        fixture
            .dir
            .join("connection.json")
            .to_string_lossy()
            .into_owned(),
        "--destination".to_owned(),
        fixture
            .dir
            .join("destination.json")
            .to_string_lossy()
            .into_owned(),
        "--idempotency-key".to_owned(),
        key.to_owned(),
        "--json".to_owned(),
    ]);
    bounded_output(
        command
            .args(args)
            .env("RUNNEL_TEST_CA_CERT", fixture.dir.join("ca.pem")),
    )
}

#[test]
fn local_cli_persists_output_reuses_run_and_inspects_control_without_cloud() {
    let fixture = Fixture::new(vec![Reply::new(200, RECORDS), Reply::new(200, RECORDS)]);
    // A native manifest: this test runs in builds without the Airbyte importer.
    let (origin, _) = fixture
        .url
        .rsplit_once("/items")
        .expect("the fixture serves /items");
    let source = json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "local-composition",
        "version": "0.1.0", "base_url": format!("{origin}/"),
        "config_schema": {"type": "object", "additionalProperties": false, "properties": {}},
        "check": {"stream_names": ["items"]},
        "streams": [{"name": "items", "path": "items", "records_path": ["items"]}]
    });
    let initial = fixture.local_run(&source);
    assert!(initial.status.success(), "{}", safe_output(&initial));
    let first: Value = serde_json::from_slice(&initial.stdout).unwrap();
    let second = run(&fixture, "local-persisted");
    assert!(second.status.success(), "{}", safe_output(&second));
    let second: Value = serde_json::from_slice(&second.stdout).unwrap();
    assert_eq!(second["reused"], false);
    let reused = run(&fixture, "local-persisted");
    assert!(reused.status.success(), "{}", safe_output(&reused));
    let reused: Value = serde_json::from_slice(&reused.stdout).unwrap();
    assert_eq!(reused["run_id"], second["run_id"]);
    assert_eq!(reused["reused"], true);
    assert_eq!(fixture.attempts(), 2, "reuse must not read the source");
    assert_ne!(first["run_id"], second["run_id"]);
    let database = runnel_duckdb::open(fixture.dir.join("data.duckdb")).unwrap();
    let count: i64 = database
        .query_row("select count(*) from runnel_items", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 1);
    drop(database);
    let status = bounded_output(
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["status", "--connection"])
            .arg(
                super::legacy_args::last_documents()
                    .expect("the run composed a connection")
                    .1,
            )
            .args(["--run-id", second["run_id"].as_str().unwrap(), "--json"]),
    );
    assert!(status.status.success(), "{}", safe_output(&status));
    assert_eq!(
        serde_json::from_slice::<Value>(&status.stdout).unwrap()["state"],
        "succeeded"
    );
    let history = bounded_output(
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args([
                "history",
                "audit",
                "--connection-id",
                "postman-hardening",
                "--database",
            ])
            .arg(fixture.dir.join("data.duckdb"))
            .arg("--json"),
    );
    // `history` left the runtime binary; `runnel-ops` owns the audit.
    assert_eq!(history.status.code(), Some(2));
    assert!(
        safe_output(&history).contains("RNL-COMMAND-MOVED"),
        "{}",
        safe_output(&history)
    );
}

#[cfg(not(feature = "gcs"))]
#[test]
fn local_cli_rejects_cloud_control_and_missing_secrets_before_effects() {
    for (args, marker) in [
        (
            vec![
                "status",
                "--connection",
                "connection.yaml",
                "--run-id",
                "00000000-0000-4000-8000-000000000001",
                "--json",
            ],
            "RNL-CONFIGURATION-INVALID",
        ),
        // `history` and `gc` left the runtime binary: it refuses them before any effect.
        (
            vec![
                "history",
                "audit",
                "--connection",
                "connection.yaml",
                "--json",
            ],
            "RNL-COMMAND-MOVED",
        ),
        (
            vec![
                "state",
                "reset",
                "--connection",
                "connection.yaml",
                "--stream-key",
                "items",
                "--confirm",
                "items",
            ],
            "RNL-CONFIGURATION-INVALID",
        ),
        (vec!["gc", "--json"], "RNL-COMMAND-MOVED"),
    ] {
        let output = bounded_output(Command::new(env!("CARGO_BIN_EXE_runnel")).args(&args));
        assert_eq!(output.status.code(), Some(2));
        assert!(
            format!(
                "{}{}",
                safe_output(&output),
                String::from_utf8_lossy(&output.stdout)
            )
            .contains(marker),
            "{args:?}: {}",
            safe_output(&output)
        );
    }
    let fixture = Fixture::new(vec![Reply::new(200, RECORDS)]);
    let _ = fixture.native_command(json!(["items"]), 0, "read");
    // The connection below names a secret `token`; the manifest declares it.
    let path = fixture.dir.join("source.json");
    let mut source: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    source["config_schema"]["properties"]["token"] = json!({"type": "string", "secret": true});
    std::fs::write(&path, serde_json::to_vec(&source).unwrap()).unwrap();
    let connection = json!({"id":"local","streams":[{"name":"items","sync_mode":"full_refresh"}],
        "secrets":{"token":"projects/local/secrets/token/versions/latest"}});
    std::fs::write(
        fixture.dir.join("connection.json"),
        serde_json::to_vec(&connection).unwrap(),
    )
    .unwrap();
    std::fs::write(fixture.dir.join("destination.json"), serde_json::to_vec(&json!({"type":"duckdb","path":fixture.dir.join("data.duckdb"),"table_prefix":"runnel","write_mode":"overwrite","schema":{"type":"object"}})).unwrap()).unwrap();
    let output = run(&fixture, "reject-secret");
    assert_eq!(output.status.code(), Some(2));
    assert!(
        safe_output(&output).contains("RNL-SECRET-BACKEND-UNAVAILABLE"),
        "{}",
        safe_output(&output)
    );
    assert!(!fixture.dir.join("data.duckdb").exists());
    assert_eq!(
        fixture.attempts(),
        1,
        "rejected run must not request its source"
    );
}

fn prepare(fixture: &Fixture, source: Value, connection: Value, mode: &str) {
    for (name, document) in [
        ("source.json", super::native::native_value(source)),
        ("connection.json", connection),
        (
            "destination.json",
            json!({"type":"duckdb","path":fixture.dir.join("data.duckdb"),"table_prefix":"runnel","write_mode":mode,"schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}}}),
        ),
    ] {
        std::fs::write(
            fixture.dir.join(name),
            serde_json::to_vec(&document).unwrap(),
        )
        .unwrap();
    }
}

fn simple_source(fixture: &Fixture) -> Value {
    json!({"type":"DeclarativeSource","version":"7.32.0", "check":{"type":"CheckStream","stream_names":["items"]},
        "streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":fixture.url},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}}}]})
}

#[cfg(feature = "airbyte-import")]
#[test]
fn local_cli_two_incremental_reads_restore_the_committed_cursor() {
    use runnel_core::commit::CommitControlPort;
    let fixture = Fixture::new(vec![
        Reply::new(200, br#"{"items":[{"id":1,"date":"2026-09-02"}]}"#),
        Reply::new(200, br#"{"items":[{"id":2,"date":"2026-09-03"}]}"#),
    ]);
    let mut source = simple_source(&fixture);
    source["streams"][0]["incremental_sync"] = json!({"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2026-09-01","start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}});
    prepare(
        &fixture,
        source,
        json!({"id":"local","streams":[{"name":"items","sync_mode":"incremental"}]}),
        "append",
    );
    for key in ["incremental-1", "incremental-2"] {
        let output = run(&fixture, key);
        assert!(output.status.success(), "{}", safe_output(&output));
    }
    let requests = fixture.observed_requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].contains("start=2026-09-01"), "{requests:?}");
    assert!(requests[1].contains("start=2026-09-02"), "{requests:?}");
    let mut control =
        runnel_duckdb::DuckDbControlStore::open_read_only(fixture.dir.join("data.duckdb")).unwrap();
    let pointer = control
        .read(
            "connections/local/commit-pointer.json",
            Duration::from_secs(2),
        )
        .unwrap()
        .unwrap();
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&pointer.bytes).unwrap();
    assert_eq!(pointer.cursor_states.len(), 1);
    assert_eq!(
        pointer.cursor_states.values().next().unwrap().value,
        json!("2026-09-03")
    );
    drop(control);
    let database = runnel_duckdb::open(fixture.dir.join("data.duckdb")).unwrap();
    assert_eq!(
        database
            .query_row::<i64, _, _>("select count(*) from runnel_items", [], |row| row.get(0))
            .unwrap(),
        2
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn explicit_local_secret_file_runs_and_invalid_file_never_falls_back() {
    let fixture = Fixture::new(vec![Reply::new(200, RECORDS)]);
    let mut source = simple_source(&fixture);
    source["streams"][0]["retriever"]["requester"]["authenticator"] =
        json!({"type":"BearerAuthenticator","api_token":"{{ config['token'] }}"});
    prepare(
        &fixture,
        source,
        json!({"id":"local","streams":[{"name":"items","sync_mode":"full_refresh"}],"secrets":{"token":"projects/local/secrets/token/versions/latest"}}),
        "overwrite",
    );
    let secrets = fixture.dir.join("secrets.json");
    std::fs::write(&secrets, br#"{"projects/local/secrets/token/versions/latest":{"version":"projects/local/secrets/token/versions/1","value":"HTTP-PROVIDER-SECRET-MUST-NOT-LEAK"}}"#).unwrap();
    let output = run_with_secrets(&fixture, "local-secrets", Some(&secrets));
    assert!(output.status.success(), "{}", safe_output(&output));
    std::fs::write(&secrets, b"{invalid-json").unwrap();
    let output = run_with_secrets(&fixture, "invalid-secrets", Some(&secrets));
    assert_eq!(output.status.code(), Some(2));
    assert!(safe_output(&output).contains("RNL-SECRET-BACKEND-UNAVAILABLE"));
    assert_eq!(fixture.attempts(), 1);
}

#[test]
fn read_only_local_secret_store_rejects_rotation_before_database_or_http_effects() {
    let fixture = Fixture::new(vec![Reply::new(200, RECORDS)]);
    // Refresh-token rotation is carried by a raw authenticator: the native `oauth2_refresh_token`
    // has no updater.
    let origin = fixture
        .url
        .rsplit_once("/items")
        .expect("the fixture serves /items")
        .0;
    let source = json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "source", "version": "0.1.0",
        "base_url": format!("{origin}/"),
        "config_schema": {"type": "object", "additionalProperties": false,
            "properties": {
                "client_id": {"type": "string", "secret": true},
                "client_secret": {"type": "string", "secret": true},
                "refresh_token": {"type": "string", "secret": true}
            }},
        "auth": {"type": "custom", "raw": {
            "type": "OAuthAuthenticator", "grant_type": "refresh_token",
            "client_id": "{{ config['client_id'] }}",
            "client_secret": "{{ config['client_secret'] }}",
            "refresh_token": "{{ config['refresh_token'] }}",
            "token_refresh_endpoint": format!("{origin}/token"),
            "refresh_token_updater": {"refresh_token_name": "refresh_token",
                "refresh_token_config_path": ["refresh_token"]}
        }},
        "streams": [{"name": "items", "path": "items", "records_path": ["items"],
            "schema": {"type": "object"}}]
    });
    let mut references = serde_json::Map::new();
    let mut entries = serde_json::Map::new();
    for key in ["client_id", "client_secret", "refresh_token"] {
        let reference = format!("projects/local/secrets/{key}/versions/latest");
        references.insert(key.into(), json!(reference));
        entries.insert(
            reference,
            json!({"version":format!("projects/local/secrets/{key}/versions/1"), "value":CANARY}),
        );
    }
    prepare(
        &fixture,
        source,
        json!({"id":"local","streams":[{"name":"items","sync_mode":"full_refresh"}],"secrets":references}),
        "overwrite",
    );
    let secrets = fixture.dir.join("secrets.json");
    std::fs::write(&secrets, serde_json::to_vec(&entries).unwrap()).unwrap();
    let output = run_with_secrets(&fixture, "reject-rotation", Some(&secrets));
    assert_eq!(output.status.code(), Some(2));
    assert!(
        safe_output(&output).contains("RNL-SECRET-WRITER-UNAVAILABLE"),
        "{}",
        safe_output(&output)
    );
    assert!(!fixture.dir.join("data.duckdb").exists());
    assert_eq!(fixture.attempts(), 0);
}
