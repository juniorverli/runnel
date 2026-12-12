use super::*;

/// A native manifest: the same stream and schema as the Airbyte-format original, written by hand.
fn native_stream(name: &str, path: &str) -> Value {
    json!({"name": name, "path": path.trim_start_matches('/'), "method": "GET",
        "records_path": ["items"],
        "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}})
}

fn native_manifest(streams: Vec<Value>, check: &[&str]) -> Value {
    json!({"api_version": "runnel/v1", "kind": "manifest", "id": "synthetic", "version": "0.1.0",
        "base_url": "https://api.example.invalid/",
        "check": {"stream_names": check}, "streams": streams})
}

#[test]
#[ignore = "FINDING: the native manifest has no connect_timeout, read_timeout or tcp keepalive field, so the requester transport literals (connect_timeout_in_seconds, read_timeout_in_seconds, use_tcp_keepalive) cannot be written into the manifest this smoke run loads; only the rest of the stream is ported"]
fn manifest_with_requester_transport_literals_executes_in_synthetic_smoke() {
    let source = native_manifest(vec![native_stream("items", "/items")], &["items"]);
    let connection = json!({"id":"synthetic-transport", "streams":[{"name":"items","sync_mode":"full_refresh"}], "config":{}, "secrets":{}});
    let file = std::env::temp_dir().join(format!(
        "manifest-conformance-transport-{}.json",
        std::process::id()
    ));
    std::fs::write(&file, serde_json::to_vec(&source).unwrap()).unwrap();
    let observed = smoke(&file, &source, &connection);
    std::fs::remove_file(file).unwrap();
    assert_eq!(observed.status, "ok", "{:?}", observed.error);
    assert!(observed.transport_requests > 0);
}

#[test]
fn every_supported_stream_of_a_partial_manifest_runs_and_the_others_are_not_asked_for() {
    // A native manifest has no custom record extractor; a raw `custom` authenticator is the
    // component no engine runs, so the stream that reaches it is the one left out.
    let mut custom = native_stream("custom", "/custom");
    custom["auth"] = json!({"type": "custom",
        "raw": {"type": "CustomAuthenticator", "class_name": "source_x.components.Auth"}});
    let source = native_manifest(
        vec![
            native_stream("one", "/one"),
            custom,
            native_stream("two", "/two"),
        ],
        &["one"],
    );
    let connection = json!({"id":"partial-smoke", "config":{}, "secrets":{}});
    let file = std::env::temp_dir().join(format!(
        "manifest-conformance-partial-{}.json",
        std::process::id()
    ));
    std::fs::write(&file, serde_json::to_vec(&source).unwrap()).unwrap();
    let plan = [("one", false), ("two", false)].map(|(name, incremental)| StreamPlan {
        name: name.to_owned(),
        incremental,
    });
    let observed = smoke_streams(&file, &source, &connection, &plan);
    std::fs::remove_file(file).unwrap();
    assert_eq!(observed.status, "ok", "{:?}", observed.error);
    assert_eq!(observed.streams_run, Some(2));
    assert_eq!(observed.streams_ok, Some(2));
    assert!(observed.first_read.is_some());
}

fn get(url: &str) -> HttpRequest {
    HttpRequest {
        url: url.to_owned(),
        method: runnel_core::execution::HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    }
}

fn manifest() -> Value {
    json!({
        "definitions": {"streams": {
            "groups": {"name": "groups", "retriever": {
                "requester": {"path": "/v4/groups"},
                "record_selector": {"extractor": {"field_path": ["groups"]}}}},
            "links": {"name": "links", "retriever": {
                "requester": {"path": "/v4/groups/{{ stream_partition.guid }}/bitlinks"},
                "record_selector": {"extractor": {"field_path": ["links"]}}}},
            "whole": {"name": "whole", "retriever": {
                "requester": {"path": "/items"},
                "record_selector": {"extractor": {"field_path": []}}}}
        }},
        "streams": [
            {"$ref": "#/definitions/streams/links"},
            {"$ref": "#/definitions/streams/whole"}
        ]
    })
}

#[test]
fn a_sign_in_is_told_from_its_path_and_not_from_the_host_or_the_query() {
    assert!(signs_in(&get("https://api.example.invalid/oauth/token")));
    assert!(signs_in(&get("https://api.example.invalid/v1/login")));
    assert!(!signs_in(&get("https://api.gologin.com/browser/v2")));
    assert!(!signs_in(&get(
        "https://api.example.invalid/reviews?api_token=x"
    )));
}

#[test]
fn a_data_request_is_answered_by_the_stream_it_reaches() {
    let routes = routes(&manifest());
    let ask = |url: &str, selected: &str, first: bool| {
        serde_json::from_slice::<Value>(&answer(&routes, selected, &get(url), false, first))
            .unwrap()
    };
    let two = json!([{"id": "1"}, {"id": "1"}]);
    // The parent's own path gets the parent's records, even though the selected stream's
    // templated path opens with the same text.
    assert_eq!(
        ask("https://x.invalid/v4/groups", "links", true)["groups"],
        two
    );
    assert_eq!(
        ask("https://x.invalid/v4/groups/abc/bitlinks", "links", true)["links"],
        two
    );
    // Records that are the whole body: the list itself.
    assert_eq!(ask("https://x.invalid/items", "whole", true), two);
    // A page after the first holds none, so a paginator that follows the last record stops.
    assert_eq!(ask("https://x.invalid/items", "whole", false), json!([]));
}

#[test]
fn a_sign_in_carries_a_token_where_the_manifest_looks_for_one() {
    let manifest = json!({"streams": [{"retriever": {"requester": {"authenticator": {
        "type": "SessionTokenAuthenticator",
        "session_token_path": ["data", "auth", "jwt"],
        "login_requester": {"authenticator": {"type": "OAuthAuthenticator", "access_token_name": "bearer"}}
    }}}}]});
    let answer: Value = serde_json::from_slice(&sign_in_answer(&manifest)).unwrap();
    assert_eq!(answer["data"]["auth"]["jwt"], "t0ken");
    assert_eq!(answer["bearer"], "t0ken");
    assert_eq!(answer["access_token"], "t0ken");
}

#[test]
fn an_xml_manifest_is_answered_with_xml_along_its_record_path() {
    let routes = routes(&json!({"streams": [{"name": "s", "retriever": {
        "requester": {"path": "/list"},
        "record_selector": {"extractor": {"field_path": ["Response", "Invoices", "Invoice"]}}}}]}));
    let body = answer(&routes, "s", &get("https://x.invalid/list"), true, true);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "<?xml version=\"1.0\"?><Response><Invoices></Invoices></Response>"
    );
}
