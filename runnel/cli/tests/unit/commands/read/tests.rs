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
