#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
use super::*;

#[cfg(feature = "airbyte-import")]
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
    let source = fixture.write("manifest.json", r#"{"type":"DeclarativeSource","version":"7.45.0","check":{"type":"CheckStream","stream_names":["items"]},"streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/items"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},"incremental_sync":{"type":"SyncTokenCursor","token_path":["sync"],"initial_token":"*","token_option":{"type":"RequestOption","inject_into":"header","field_name":"x-sync"}},"schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}}]}"#);
    let connection = fixture.write(
        "connection.json",
        r#"{"id":"read-sync-token","streams":[{"name":"items","sync_mode":"incremental"}]}"#,
    );
    let destination = fixture.write("destination.json", if cfg!(feature = "gcs") {
        r#"{"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}"#
    } else {
        r#"{"type":"bigquery","project_id":"demo-project","dataset_id":"analytics","location":"US","table_prefix":"runnel","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}"#
    });
    let loaded = load_files(&source, &connection, &destination).unwrap();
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
