use super::*;
use serde_json::json;

#[test]
fn golden_canonical_config_digest_and_polling_key_are_fixed() {
    let config = json!({"region":"eu","retries":3,"paths":["data","items"],"nested":{"b":2,"a":1}});
    let got = [
        canonical_config_digest(&config).unwrap(),
        polling_response_config_key(&["data".to_owned(), "status".to_owned()]).unwrap(),
    ];
    assert_eq!(
        got,
        [
            "5d94605b598affb122dcfa3413a84194e2aeadce2233a528b01ec82eb98e56db",
            "__runnel_async_polling_response_970da923b5dde12c1f3032e1314aebd2a1cd96dd001aa4d9f3f540bcb7c97953",
        ]
    );
}

#[test]
fn compile_aux_requester_compiles_with_dynamic_check_and_sibling_definitions() {
    let source = json!({
        "type": "DeclarativeSource",
        "version": "7.45.0",
        "check": {"type": "CheckDynamicStream", "stream_count": 1},
        "definitions": {"extra": {"a": [1, 2, 3]}},
        "schemas": {"huge": {"type": "object"}},
        "streams": [
            {
                "type": "DeclarativeStream",
                "name": "sibling",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {"type": "HttpRequester", "url_base": "https://api.example.com/", "path": "sibling"},
                    "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
                }
            }
        ]
    });
    let declaration = json!({
        "type": "DeclarativeStream",
        "name": "reports",
        "retriever": {
            "type": "AsyncRetriever",
            "creation_requester": {"type": "HttpRequester", "url_base": "https://api.example.com/", "path": "jobs", "http_method": "POST"},
            "polling_requester": {"type": "HttpRequester", "url_base": "https://api.example.com/", "path": "jobs/{{ creation_response.id }}"},
            "download_requester": {"type": "HttpRequester", "url_base": "https://api.example.com/", "path": "jobs/{{ creation_response.id }}/download"},
            "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": []}}
        }
    });
    let connection = json!({
        "id": "c1",
        "config": {},
        "streams": [{"name": "sibling", "sync_mode": "full_refresh"}, {"name": "reports", "sync_mode": "full_refresh"}]
    });
    let requester = json!({"type": "HttpRequester", "url_base": "https://api.example.com/", "path": "jobs/{{ config['__runnel_async_job_id'] }}"});
    let mut tokens = Vec::new();
    let stream = compile_aux_requester(
        &source,
        &connection,
        &declaration,
        &requester,
        &BTreeSet::new(),
        None,
        &mut tokens,
    )
    .unwrap();
    assert_eq!(stream.metric_stream, "reports");
}
