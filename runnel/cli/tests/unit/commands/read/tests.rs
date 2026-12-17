#![allow(dead_code, unused_imports)]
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
    let pipeline = fixture.write(
        "pipeline.json",
        r#"{"id":"read-identity-test","streams":[{"name":"items","sync_mode":"incremental"}]}"#,
    );
    let destination_document = if cfg!(feature = "gcs") {
        r#"{"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}"#
    } else {
        r#"{"type":"bigquery","project_id":"demo-project","dataset_id":"analytics","location":"US","table_prefix":"runnel","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}"#
    };
    let destination = fixture.write("destination.json", destination_document);
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    (fixture, loaded)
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
