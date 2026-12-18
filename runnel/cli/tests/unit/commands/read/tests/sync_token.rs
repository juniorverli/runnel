#![allow(dead_code, unused_imports)]
use super::*;

/// A sync-token stream of a Runnel manifest: the state one read emits is the state the next read
/// takes, the token goes to the API in the declared header, and the stream has no record cursor.
#[test]
fn sync_token_state_round_trips_across_two_reads_without_a_record_cursor() {
    struct TokenReplies {
        seen: Vec<Option<String>>,
    }
    impl runnel_core::execution::HttpPort for TokenReplies {
        fn send(
            &mut self,
            request: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            self.seen.push(request.headers.get("x-sync").cloned());
            let token = if self.seen.len() == 1 { "z" } else { "a" };
            Ok(HttpResponse {
                status: 200,
                headers: Default::default(),
                body: serde_json::to_vec(&serde_json::json!({"items":[{"id":1}],"sync":token}))
                    .unwrap(),
            })
        }
    }
    let fixture = FixtureDir::new();
    let source = fixture.write(
        "manifest.json",
        &serde_json::json!({
            "api_version": "runnel/v1", "kind": "manifest", "id": "read-sync-token", "version": "0.1.0",
            "base_url": "https://example.invalid/", "check": {"stream_names": ["items"]},
            "streams": [{
                "name": "items", "path": "items", "records_path": ["items"],
                "incremental": {
                    "type": "sync_token", "token_path": ["sync"], "initial_token": "*",
                    "token_param": "x-sync", "inject_into": "header"
                },
                "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
            }]
        })
        .to_string(),
    );
    let pipeline = fixture.write(
        "pipeline.json",
        r#"{"id":"read-sync-token","streams":[{"name":"items","sync_mode":"incremental"}]}"#,
    );
    let destination = fixture.write("destination.json", if cfg!(feature = "gcs") {
        r#"{"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}"#
    } else {
        r#"{"type":"bigquery","project_id":"demo-project","dataset_id":"analytics","location":"US","table_prefix":"runnel","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}"#
    });
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let mut http = TokenReplies { seen: Vec::new() };
    let selected = loaded.plan.selected_stream_descriptors();
    assert_eq!(selected[0].cursor_field, None);
    let first = execute_source_read(
        &loaded,
        BTreeMap::new(),
        &mut http,
        &mut NoSecrets,
        &mut FixedClock,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(first.records.len(), 1);
    // The state a read emits is the state the next read takes.
    let state = first.state;
    assert_eq!(state[r#"[null,"items"]"#]["state_type"], "sync_token");
    assert_eq!(state[r#"[null,"items"]"#]["token"], "z");
    let second = execute_source_read(
        &loaded,
        state,
        &mut http,
        &mut NoSecrets,
        &mut FixedClock,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(second.state[r#"[null,"items"]"#]["token"], "a");
    assert_eq!(http.seen, vec![Some("*".into()), Some("z".into())]);
}
