#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#[path = "tests/sync_token.rs"]
mod sync_token;

use super::*;
use crate::tests::{ClockAt, FixedClock, FixtureDir, NoSecrets, Replies, load_files};
use chrono::DateTime;
use runnel_core::execution::{ExecutionError, HttpRequest, HttpResponse};
use std::time::Duration;

struct CursorReply;
impl runnel_core::execution::HttpPort for CursorReply {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert!(request.url.starts_with("https://example.invalid/items"));
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: br#"{"items":[{"id":1,"date":"2026-01-03"}]}"#.to_vec(),
        })
    }
}

fn incremental_loaded() -> (FixtureDir, runnel_core::ValidatedConfiguration) {
    let fixture = FixtureDir::new();
    let source = fixture.write(
        "manifest.json",
        r#"{"type":"DeclarativeSource","version":"7.28.0","check":{"type":"CheckStream","stream_names":["items"]},"streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/items"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},"incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},"schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]}"#,
    );
    let connection = fixture.write(
        "connection.json",
        r#"{"id":"read-identity-test","streams":[{"name":"items","sync_mode":"incremental"}]}"#,
    );
    let destination_document = if cfg!(feature = "gcs") {
        r#"{"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}"#
    } else {
        r#"{"type":"bigquery","project_id":"demo-project","dataset_id":"analytics","location":"US","table_prefix":"runnel","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}"#
    };
    let destination = fixture.write("destination.json", destination_document);
    let loaded = load_files(&source, &connection, &destination).unwrap();
    (fixture, loaded)
}

#[cfg(feature = "airbyte-import")]
#[test]
fn reads_refuse_configured_source_identity_without_sending_cursor_or_emitting_state() {
    let (fixture, legacy) = incremental_loaded();
    let source = fixture.write(
        "bound-source.json",
        std::str::from_utf8(&legacy.source_bytes).unwrap(),
    );
    let destination = fixture.write(
        "bound-destination.json",
        std::str::from_utf8(&legacy.destination_bytes).unwrap(),
    );
    let mut connection: Value = serde_json::from_slice(&legacy.connection_bytes).unwrap();
    connection["source_identity"] = "tenant-b/usw2".into();
    let connection_path = fixture.write("bound-connection.json", &connection.to_string());
    let full = load_files(&source, &connection_path, &destination).unwrap();
    let source_only = runnel_core::load_source_execution(&source, connection).unwrap();
    assert!(full.plan.source_identity_bound());
    assert!(source_only.plan.source_identity_bound());
    assert!(!legacy.plan.source_identity_bound());
    let mut http = Replies { calls: 0 };
    let mut secrets = NoSecrets;
    let mut clock = FixedClock;
    for state in [
        BTreeMap::new(),
        BTreeMap::from([(
            r#"[null,"items"]"#.to_owned(),
            Value::String("2026-01-01".into()),
        )]),
    ] {
        let error = execute_source_read(
            &full,
            state.clone(),
            &mut http,
            &mut secrets,
            &mut clock,
            &Limits::default(),
        )
        .err()
        .unwrap();
        assert!(
            error
                .to_string()
                .contains("RNL-READ-SOURCE-IDENTITY-UNSUPPORTED")
        );
        let error = execute_source_only_read(
            &source_only,
            state,
            &mut http,
            &mut secrets,
            &mut clock,
            &Limits::default(),
        )
        .err()
        .unwrap();
        assert!(
            error
                .to_string()
                .contains("RNL-READ-SOURCE-IDENTITY-UNSUPPORTED")
        );
    }
    assert_eq!(http.calls, 0);
}

#[test]
fn native_state_round_trips_stream_cursor_values() {
    let path = std::env::temp_dir().join(format!("runnel-read-state-{}", std::process::id()));
    std::fs::write(
        &path,
        br#"{"streams":{"[null,\"items\"]":{"2026-01-01T00:00:00Z":1}}}"#,
    )
    .unwrap();
    let state = read_state(Some(&path)).unwrap();
    assert_eq!(state[r#"[null,"items"]"#]["2026-01-01T00:00:00Z"], 1);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn read_state_rejects_malformed_keys_without_exposing_values() {
    let path =
        std::env::temp_dir().join(format!("runnel-read-state-invalid-{}", std::process::id()));
    std::fs::write(&path, br#"{"streams":{"secret":"do-not-print"}}"#).unwrap();
    let error = read_state(Some(&path)).unwrap_err();
    assert_eq!(error, "Read state contains an invalid stream key.");
    assert!(!error.contains("do-not-print"));
    std::fs::remove_file(path).unwrap();
}

#[cfg(feature = "airbyte-import")]
#[test]
fn native_read_emits_records_and_candidate_state_without_destination_writes() {
    let fixture = FixtureDir::new();
    let source = fixture.write(
        "manifest.json",
        r#"{"type":"DeclarativeSource","version":"7.28.0","check":{"type":"CheckStream","stream_names":["items"]},"streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/items"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},"schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}}]}"#,
    );
    let connection = fixture.write(
        "connection.json",
        r#"{"id":"read-test","streams":[{"name":"items","sync_mode":"full_refresh"}]}"#,
    );
    let destination_document = if cfg!(feature = "gcs") {
        r#"{"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}"#
    } else {
        r#"{"type":"bigquery","project_id":"demo-project","dataset_id":"analytics","location":"US","table_prefix":"runnel","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}"#
    };
    let destination = fixture.write("destination.json", destination_document);
    let before = fixture.count();
    let loaded = load_files(&source, &connection, &destination).unwrap();
    let mut http = Replies { calls: 0 };
    let mut secrets = NoSecrets;
    let mut clock = FixedClock;

    let result = execute_source_read(
        &loaded,
        BTreeMap::new(),
        &mut http,
        &mut secrets,
        &mut clock,
        &Limits::default(),
    )
    .unwrap();

    assert_eq!(result.records.len(), 1);
    assert_eq!(result.records[0].0, r#"[null,"items"]"#);
    assert_eq!(result.records[0].1, serde_json::json!({"id":1}));
    assert!(result.state.is_empty());
    assert_eq!(http.calls, 1);
    assert_eq!(fixture.count(), before);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn native_read_consumes_and_returns_incremental_cursor_state() {
    let fixture = FixtureDir::new();
    let source = fixture.write(
        "manifest.json",
        r#"{"type":"DeclarativeSource","version":"7.28.0","check":{"type":"CheckStream","stream_names":["items"]},"streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/items"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},"incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},"schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]}"#,
    );
    let connection = fixture.write(
        "connection.json",
        r#"{"id":"read-cursor-test","streams":[{"name":"items","sync_mode":"incremental"}]}"#,
    );
    let destination_document = if cfg!(feature = "gcs") {
        r#"{"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}"#
    } else {
        r#"{"type":"bigquery","project_id":"demo-project","dataset_id":"analytics","location":"US","table_prefix":"runnel","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}"#
    };
    let destination = fixture.write("destination.json", destination_document);
    let loaded = load_files(&source, &connection, &destination).unwrap();
    let key = r#"[null,"items"]"#.to_owned();
    let initial = BTreeMap::from([(key.clone(), Value::String("2026-01-01".into()))]);
    let mut http = CursorReply;
    let mut secrets = NoSecrets;
    let mut clock = ClockAt(DateTime::from_timestamp(1_790_812_800, 0).unwrap());

    let result = execute_source_read(
        &loaded,
        initial,
        &mut http,
        &mut secrets,
        &mut clock,
        &Limits::default(),
    )
    .unwrap();

    assert_eq!(result.state[&key], "2026-01-03");
    assert_eq!(
        result.records[0].1,
        serde_json::json!({"id":1,"date":"2026-01-03"})
    );
}

#[test]
fn read_refuses_removed_limit_flags() {
    #[derive(clap::Parser)]
    struct Cli {
        #[command(flatten)]
        args: ReadArgs,
    }
    for (flag, _) in runnel_runtime::limits::REMOVED_LIMIT_FLAGS {
        assert!(
            <Cli as clap::Parser>::try_parse_from(["runnel", flag, "10"]).is_err(),
            "{flag} must be refused"
        );
    }
}
