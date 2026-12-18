use super::*;
use crate::commit::{CURSOR_STATE_SCHEMA_VERSION, CursorIdentity, CursorStateKind, SourceSyncMode};

fn golden_checkpoint(value: serde_json::Value) -> CursorCheckpoint {
    CursorCheckpoint {
        boundary_records: Default::default(),
        http_validators: None,
        schema_version: CURSOR_STATE_SCHEMA_VERSION,
        kind: CursorStateKind::Incrementing,
        identity: CursorIdentity {
            manifest_version: "v1".into(),
            manifest_sha256: "b".repeat(64),
            cursor_definition_sha256: "c".repeat(64),
            cursor_meaning: None,
            accepts: None,
        },
        sync_mode: SourceSyncMode::Incremental,
        value,
        previous: None,
    }
}

#[test]
fn cursor_boundary_integer_matches_the_recorded_literal() {
    assert_eq!(
        cursor_boundary_digest(&golden_checkpoint(serde_json::json!(42))),
        Some("762e62df0d15fa1bef522dd2c1f4a23eb45a0ffe8618db91e55ce5bca6ca8e7b".into())
    );
}

#[test]
fn cursor_boundary_string_matches_the_recorded_literal() {
    assert_eq!(
        cursor_boundary_digest(&golden_checkpoint(serde_json::json!("2026-09-27"))),
        Some("458b92f3f898c3c378a67341a51f2faf060422d52da6708ae2df2faac27f6a61".into())
    );
}
