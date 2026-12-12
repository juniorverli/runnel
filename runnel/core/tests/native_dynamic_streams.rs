//! `dynamic_streams` of a native manifest: one template and a list of instances, each instance a
//! stream of its own. The list is written in the manifest, read from the Connection's config or
//! read from a request. Discovery lists the streams, selection, cursors and state are per stream,
//! the engine's limit on the number of streams holds, and a selected stream whose instance has
//! disappeared is reported. The feature is experimental.
mod common;

use common::scripted::{Documents, Rows, Secrets, Time, reply};
use runnel_core::execution::{
    ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse, Limits,
};
use runnel_core::{LoadPorts, LoadScope, load_connection, load_source_execution};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

fn template() -> Value {
    json!({
        "name": "items_{{ instance.slug }}",
        "path": "collections/{{ instance.id }}/items",
        "params": {"kind": "{{ instance.kind }}", "fixed": "1"},
        "headers": {"X-Collection": "{{ instance.id }}"},
        "records_path": ["items"],
        "primary_key": ["id"],
        "incremental": {
            "cursor_field": "updated_at", "format": "%Y-%m-%d", "start": "2026-01-01",
            "start_param": "since", "inject_into": "request_parameter"
        },
        "schema": {"type": "object", "properties": {
            "id": {"type": "integer"}, "updated_at": {"type": "string"}}}
    })
}

fn instances() -> Vec<Value> {
    vec![
        json!({"id": "c1", "slug": "alpha", "kind": "red"}),
        json!({"id": "c2", "slug": "beta", "kind": "green"}),
        json!({"id": "c3", "slug": "gamma", "kind": "blue"}),
    ]
}

fn manifest(instances: Value) -> Value {
    json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "collections", "version": "0.1.0",
        "base_url": "https://api.example.com/v1/",
        "config_schema": {
            "type": "object",
            "additionalProperties": false,
            "properties": {"collections": {"type": "array", "items": {
                "type": "object", "additionalProperties": false,
                "properties": {"id": {"type": "string"}, "slug": {"type": "string"},
                    "kind": {"type": "string"}}
            }}}
        },
        "dynamic_streams": [{"name": "collections", "instances": instances, "template": template()}],
        "streams": [{"name": "status", "path": "status", "schema": {"type": "object"}}]
    })
}

fn connection(streams: &[&str], config: Value) -> Value {
    json!({
        "id": "collections-example",
        "streams": streams.iter().map(|name| json!({
            "name": name,
            "sync_mode": if *name == "status" { "full_refresh" } else { "incremental" }
        })).collect::<Vec<_>>(),
        "config": config
    })
}

/// Serves the instance list and every collection's items.
#[derive(Default)]
struct Api {
    listing: Vec<Value>,
    requests: Vec<Seen>,
}

/// What a request carried that the tests read.
struct Seen {
    url: String,
    headers: BTreeMap<String, String>,
}

impl HttpPort for Api {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert_eq!(request.method, HttpMethod::Get);
        self.requests.push(Seen {
            url: request.url.clone(),
            headers: request
                .headers
                .iter()
                .map(|(name, value)| (name.to_ascii_lowercase(), value.clone()))
                .collect(),
        });
        let url = url::Url::parse(&request.url).unwrap();
        Ok(match url.path() {
            "/v1/collections" => reply(200, json!({"results": self.listing})),
            "/v1/status" => reply(200, json!([{"ok": true}])),
            path => {
                let id = path.split('/').nth(3).unwrap();
                reply(
                    200,
                    json!({"items": [{"id": 1, "updated_at": format!("2026-02-0{}", &id[1..])}]}),
                )
            }
        })
    }
}

fn names(plan: &runnel_core::execution::ExecutionPlan) -> Vec<String> {
    plan.discover_streams()
        .into_iter()
        .map(|s| s.name)
        .collect()
}

#[test]
fn a_list_in_the_manifest_makes_one_stream_for_each_instance() {
    let documents = Documents::new();
    let source = documents.write("source", &manifest(json!({"values": instances()})));
    let loaded = load_source_execution(
        &source,
        connection(&["items_alpha", "items_gamma", "status"], json!({})),
    )
    .unwrap();
    assert_eq!(
        names(&loaded.plan),
        ["status", "items_alpha", "items_beta", "items_gamma"]
    );
    // Only the selected streams run, and the fields of their instance reach the path, the
    // parameters and the headers.
    let mut http = Api::default();
    let mut rows = Rows::default();
    let outcome = loaded
        .plan
        .execute_from_state(
            &mut http,
            &mut Secrets,
            &mut Time::default(),
            &mut rows,
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    let urls: Vec<String> = http.requests.iter().map(|r| r.url.clone()).collect();
    assert!(
        urls.iter().any(
            |u| u.starts_with("https://api.example.com/v1/collections/c1/items?")
                && u.contains("kind=red")
                && u.contains("fixed=1")
        ),
        "{urls:?}"
    );
    assert!(
        urls.iter()
            .any(|u| u.contains("/collections/c3/items?") && u.contains("kind=blue"))
    );
    assert!(
        !urls.iter().any(|u| u.contains("/collections/c2/")),
        "{urls:?}"
    );
    let c1 = http
        .requests
        .iter()
        .find(|r| r.url.contains("/c1/"))
        .unwrap();
    assert_eq!(
        c1.headers.get("x-collection").map(String::as_str),
        Some("c1")
    );
    // The cursor of each stream is its own: two incremental streams, two states.
    assert_eq!(
        outcome.next_cursor_states.len(),
        2,
        "{:?}",
        outcome.next_cursor_states
    );
    assert_eq!(rows.0.values().map(Vec::len).sum::<usize>(), 3);
}

#[test]
fn a_list_in_the_config_makes_the_streams() {
    let documents = Documents::new();
    let source = documents.write("source", &manifest(json!({"config_path": ["collections"]})));
    let config = json!({"collections": instances()});
    let loaded = load_source_execution(&source, connection(&["items_beta"], config)).unwrap();
    assert_eq!(
        names(&loaded.plan),
        ["status", "items_alpha", "items_beta", "items_gamma"]
    );
}

#[test]
fn the_records_of_a_request_make_the_streams_and_the_request_runs_at_load() {
    let documents = Documents::new();
    let request = json!({"request": {"path": "collections", "records_path": ["results"],
        "params": {"page": "1"}}});
    let source = documents.write("source", &manifest(request));
    let mut http = Api {
        listing: instances(),
        ..Api::default()
    };
    let loaded = runnel_core::load_source_execution_with_ports(
        &source,
        connection(&["items_beta"], json!({})),
        &mut http,
        &mut Secrets,
        &mut Time::default(),
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(
        names(&loaded.plan),
        ["status", "items_alpha", "items_beta", "items_gamma"]
    );
    assert_eq!(http.requests.len(), 1);
    assert!(
        http.requests[0].url.contains("/v1/collections?page=1"),
        "{}",
        http.requests[0].url
    );
}

#[test]
fn the_engine_limit_on_the_number_of_streams_holds() {
    let documents = Documents::new();
    let many: Vec<Value> = (0..300)
        .map(|n| json!({"id": format!("c{n}"), "slug": format!("s{n}"), "kind": "k"}))
        .collect();
    let source = documents.write(
        "source",
        &manifest(json!({"request": {"path": "collections", "records_path": ["results"]}})),
    );
    let mut http = Api {
        listing: many,
        ..Api::default()
    };
    let failure = runnel_core::load_source_execution_with_ports(
        &source,
        connection(&["status"], json!({})),
        &mut http,
        &mut Secrets,
        &mut Time::default(),
        &Limits::default(),
    )
    .err()
    .expect("300 generated streams are over the limit");
    assert!(
        failure
            .0
            .iter()
            .any(|d| d.code == "RNL-MANIFEST-BUDGET-EXCEEDED"),
        "{failure}"
    );
}

/// A bundle on disk: the manifest, and a Connection that selects `streams`.
fn bundle(documents: &Documents, manifest: &Value, streams: &[&str]) -> std::path::PathBuf {
    let root = documents.path();
    std::fs::create_dir_all(root.join("manifests/collections")).unwrap();
    std::fs::create_dir_all(root.join("connections")).unwrap();
    std::fs::write(
        root.join("manifests/collections/manifest.yaml"),
        serde_json::to_vec(manifest).unwrap(),
    )
    .unwrap();
    let path = root.join("connections/connection.json");
    std::fs::write(
        &path,
        serde_json::to_vec(&json!({
            "api_version": "runnel/v1", "kind": "connection", "id": "collections-example",
            "source": {"manifest": "collections"},
            "destination": {"manifest": "gcs", "config": {"bucket": "example-bucket", "format": "parquet"}},
            "streams": streams.iter().map(|name| json!({
                "name": name,
                "sync_mode": if *name == "status" { "full_refresh" } else { "incremental" }
            })).collect::<Vec<_>>(),
            "output": {"write_mode": "append"}
        }))
        .unwrap(),
    )
    .unwrap();
    path
}

fn load_with(
    path: &std::path::Path,
    http: &mut Api,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    let limits = Limits::default();
    load_connection(
        path,
        LoadScope::All,
        Some(LoadPorts {
            http,
            secrets: &mut Secrets,
            clock: &mut Time::default(),
            limits: &limits,
        }),
    )
}

#[test]
fn an_instance_that_disappears_is_reported_and_not_silently_dropped() {
    common::register_objects();
    let documents = Documents::new();
    let request = json!({"request": {"path": "collections", "records_path": ["results"]}});
    let path = bundle(
        &documents,
        &manifest(request),
        &["items_alpha", "items_beta"],
    );
    // While the list holds both instances, the Connection loads.
    let mut http = Api {
        listing: instances(),
        ..Api::default()
    };
    let loaded = load_with(&path, &mut http).expect("both instances are listed");
    assert_eq!(loaded.report.selected_streams, 2);
    // The API stops listing `beta`: the selected stream is reported, by the selection it is at.
    http.listing.retain(|item| item["slug"] != "beta");
    let failure = load_with(&path, &mut http).err().expect("beta is gone");
    let missing: Vec<_> = failure
        .0
        .iter()
        .filter(|d| d.code == "RNL-STREAM-DYNAMIC-INSTANCE-MISSING")
        .collect();
    assert_eq!(missing.len(), 1, "{failure}");
    assert_eq!(missing[0].path, "/streams/1");
    assert!(runnel_core::diagnostic_registry::lookup(missing[0].code).is_some());
    // No diagnostic carries a value of the list.
    assert!(!failure.to_string().contains("beta"), "{failure}");
}

#[test]
fn cursors_and_state_belong_to_each_generated_stream() {
    let documents = Documents::new();
    let source = documents.write("source", &manifest(json!({"values": instances()})));
    let loaded = load_source_execution(
        &source,
        connection(&["items_alpha", "items_beta"], json!({})),
    )
    .unwrap();
    let mut http = Api::default();
    let first = loaded
        .plan
        .execute_from_state(
            &mut http,
            &mut Secrets,
            &mut Time::default(),
            &mut Rows::default(),
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(
        first.next_cursor_states.len(),
        2,
        "{:?}",
        first.next_cursor_states
    );
    // The second run resumes each stream from its own cursor.
    let mut http = Api::default();
    loaded
        .plan
        .execute_from_state(
            &mut http,
            &mut Secrets,
            &mut Time::default(),
            &mut Rows::default(),
            &Limits::default(),
            first.next_cursor_states.clone(),
        )
        .unwrap();
    let since = |needle: &str| {
        let request = http
            .requests
            .iter()
            .find(|r| r.url.contains(needle))
            .unwrap();
        request
            .url
            .split("since=")
            .nth(1)
            .unwrap()
            .split('&')
            .next()
            .unwrap()
            .to_owned()
    };
    assert_eq!(since("/c1/"), "2026-02-01");
    assert_eq!(since("/c2/"), "2026-02-02");
}

#[test]
fn malformed_declarations_are_refused_with_registered_codes() {
    let documents = Documents::new();
    let group = |edit: &dyn Fn(&mut Value)| {
        let mut manifest = manifest(json!({"values": instances()}));
        edit(&mut manifest["dynamic_streams"][0]);
        manifest
    };
    let cases: Vec<(&str, Value, &str)> = vec![
        (
            "a name that does not read the instance",
            group(&|g| g["template"]["name"] = json!("items")),
            "/dynamic_streams/0/template/name",
        ),
        (
            "a key that reads the instance",
            group(&|g| g["template"]["params"] = json!({"{{ instance.kind }}": "x"})),
            "/dynamic_streams/0/template",
        ),
        (
            "a condition on the template",
            group(&|g| g["template"]["when"] = json!("{{ config.x }}")),
            "/dynamic_streams/0/template/when",
        ),
        (
            "two forms of instances",
            group(&|g| g["instances"] = json!({"values": [{}], "config_path": ["x"]})),
            "/dynamic_streams/0/instances",
        ),
        (
            "an empty list of values",
            group(&|g| g["instances"] = json!({"values": []})),
            "/dynamic_streams/0/instances",
        ),
        (
            "an unknown request key",
            group(&|g| g["instances"] = json!({"request": {"path": "x", "unknown": 1}})),
            "/dynamic_streams/0/instances",
        ),
        (
            "a group name with capitals",
            group(&|g| g["name"] = json!("Collections")),
            "/dynamic_streams/0/name",
        ),
    ];
    for (what, manifest, path) in cases {
        let source = documents.write("source", &manifest);
        let failure = load_source_execution(&source, connection(&["status"], json!({})))
            .err()
            .unwrap_or_else(|| panic!("{what} must be refused"));
        assert!(
            failure
                .0
                .iter()
                .any(|d| d.code == "RNL-MANIFEST-INVALID" && d.path.starts_with(path)),
            "{what}: {failure}"
        );
    }
    // Two groups with one name.
    let mut twice = manifest(json!({"values": instances()}));
    let again = twice["dynamic_streams"][0].clone();
    twice["dynamic_streams"].as_array_mut().unwrap().push(again);
    let source = documents.write("source", &twice);
    let failure = load_source_execution(&source, connection(&["status"], json!({})))
        .err()
        .expect("duplicate group names are refused");
    assert!(
        failure
            .0
            .iter()
            .any(|d| d.code == "RNL-MANIFEST-INVALID" && d.path == "/dynamic_streams/1/name"),
        "{failure}"
    );
    // A manifest with neither streams nor groups.
    let mut empty = manifest(json!({"values": instances()}));
    empty.as_object_mut().unwrap().remove("dynamic_streams");
    empty["streams"] = json!([]);
    let source = documents.write("source", &empty);
    let failure = load_source_execution(&source, connection(&[], json!({})))
        .err()
        .expect("nothing to read is refused");
    assert!(
        failure
            .0
            .iter()
            .any(|d| d.code == "RNL-MANIFEST-INVALID" && d.path == "/streams"),
        "{failure}"
    );
}

#[test]
fn a_value_of_the_list_cannot_inject_a_template() {
    // An instance whose field reads like a template must not make a generated stream read the
    // config: the engine finds the executable text in the generated stream and refuses the load.
    let documents = Documents::new();
    for hostile in [
        json!([{"id": "c1", "slug": "{{ config.api_key }}", "kind": "red"}]),
        json!([{"id": "{{ config.api_key }}", "slug": "alpha", "kind": "red"}]),
        json!([{"id": "c1", "slug": "alpha", "kind": "{% if true %}x{% endif %}"}]),
    ] {
        let source = documents.write("source", &manifest(json!({"values": hostile})));
        let failure = load_source_execution(&source, connection(&["status"], json!({})))
            .err()
            .expect("an instance that carries a template is refused");
        assert!(
            failure
                .0
                .iter()
                .any(|d| d.code == "RNL-MANIFEST-COMPONENT-UNSUPPORTED"),
            "{failure}"
        );
    }
}
