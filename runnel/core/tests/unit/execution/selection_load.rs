use super::*;
use crate::fixture_connection;
use serde_json::{Value, json};
use std::{cell::RefCell, collections::BTreeMap, time::Duration};

thread_local! {
    static COMPILED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

pub(super) fn record_compilation(stream: &Value) {
    COMPILED.with_borrow_mut(|compiled| {
        compiled.push(stream["name"].as_str().unwrap().to_owned());
    });
}

fn stream(name: &str, path: &str) -> Value {
    json!({"name":name, "path":path.trim_start_matches('/'), "schema":{"type":"object"}})
}

fn child(name: &str, path: &str, parent: &Value) -> Value {
    let mut child = stream(name, path);
    child["partitions"] = json!({"resolve":{
        "parent_stream":parent["name"], "parent_key":"id",
        "param":"parent_id", "inject_into":"path"}});
    child
}

#[derive(Default)]
struct Api(Vec<String>);
impl HttpPort for Api {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let path = url::Url::parse(&request.url).unwrap().path().to_owned();
        self.0.push(path.clone());
        let id = match path.as_str() {
            "/grandparents" => 1,
            "/parents/1" => 2,
            "/children/2" => 3,
            _ => panic!("unexpected request {path}"),
        };
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!([{"id":id}])).unwrap(),
        })
    }
}
struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue> {
        panic!("no secrets in this fixture")
    }
}
#[derive(Default)]
struct Records(Vec<(usize, Value)>);
impl RecordSink for Records {
    fn page(&mut self, index: usize, records: &[Value]) -> Result<()> {
        self.0
            .extend(records.iter().cloned().map(|record| (index, record)));
        Ok(())
    }
}

#[test]
fn selected_child_recompiles_its_ancestor_closure_and_reuses_unrelated_audit_result() {
    let grandparent = stream("grandparents", "/grandparents");
    let parent = child(
        "parents",
        "/parents/{{ stream_partition.parent_id }}",
        &grandparent,
    );
    let child = child(
        "children",
        "/children/{{ stream_partition.parent_id }}",
        &parent,
    );
    let source = json!({"api_version":"runnel/v1", "kind":"manifest", "id":"selection-example",
        "version":"0.1.0", "base_url":"https://api.example.com/",
        "check":{"stream_names":["children"]},
        "streams":[stream("unrelated", "/unrelated"), grandparent, parent, child]});
    let directory = std::env::temp_dir().join(format!("runnel-selection-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("manifest.json");
    std::fs::write(&path, serde_json::to_vec(&source).unwrap()).unwrap();
    COMPILED.with_borrow_mut(Vec::clear);
    let connection = json!({
        "id":"selection-example",
        "streams":[{"name":"children", "sync_mode":"full_refresh"}]
    });
    let loaded = crate::load_source_execution(&path, connection.clone()).unwrap();
    let mut api = Api::default();
    let mut records = Records::default();
    loaded
        .plan
        .execute(
            &mut api,
            &mut NoSecrets,
            &mut SystemClock::default(),
            &mut records,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(api.0, ["/grandparents", "/parents/1", "/children/2"]);
    assert_eq!(records.0, [(3, json!({"id":3}))]);
    COMPILED.with_borrow(|compiled| {
        for name in ["grandparents", "parents", "children"] {
            assert_eq!(
                compiled
                    .iter()
                    .filter(|entry| entry.as_str() == name)
                    .count(),
                2,
                "the audit and selected compile both need {name}"
            );
        }
        assert_eq!(
            compiled
                .iter()
                .filter(|name| name.as_str() == "unrelated")
                .count(),
            1,
            "the mandatory diagnostic audit compiles this once; final compilation must reuse it"
        );
    });

    COMPILED.with_borrow_mut(Vec::clear);
    let connection_path = directory.join("connection.json");
    std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();
    let mut read_api = Api::default();
    let selected = crate::load_source_read_files_with_ports(
        &path,
        &connection_path,
        &mut read_api,
        &mut NoSecrets,
        &mut SystemClock::default(),
        &Limits::default(),
    )
    .unwrap();
    COMPILED.with_borrow(|compiled| {
        assert_eq!(&**compiled, ["grandparents", "parents", "children"]);
    });
    assert!(read_api.0.is_empty());
    assert_eq!(selected.plan.selected, loaded.plan.selected);
    assert_eq!(
        selected.plan.available_stream_keys,
        loaded.plan.available_stream_keys
    );
    let mut selected_records = Records::default();
    selected
        .plan
        .execute(
            &mut read_api,
            &mut NoSecrets,
            &mut SystemClock::default(),
            &mut selected_records,
            &Limits::default(),
            Mode::Read,
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(read_api.0, api.0);
    assert_eq!(selected_records.0, records.0);

    crate::destinations::register(crate::destinations::DestinationRegistration {
        destination_type: "selection-objects",
        contract: std::sync::Arc::new(crate::destinations::ObjectDestinationContract::new(
            "selection-objects",
        )),
        flags: Default::default(),
        terminal_records: None,
    })
    .unwrap();
    let destination_path = directory.join("destination.json");
    std::fs::write(
        &destination_path,
        serde_json::to_vec(&json!({
            "type": "selection-objects", "bucket": "test-output-bucket", "format": "avro",
            "write_mode": "append", "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        })).unwrap(),
    )
    .unwrap();
    let full = fixture_connection::load(&path, &connection_path, &destination_path).unwrap();
    COMPILED.with_borrow_mut(Vec::clear);
    let fixture =
        fixture_connection::ConnectionFixture::new(&path, &connection_path, &destination_path)
            .unwrap();
    let execution =
        crate::load_connection(&fixture.connection, crate::LoadScope::Selected, None).unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    COMPILED.with_borrow(|compiled| {
        assert_eq!(&**compiled, ["grandparents", "parents", "children"]);
    });
    assert_eq!(execution.plan.selected, full.plan.selected);
    assert_eq!(
        execution.plan.cursor_identity_of(3),
        full.plan.cursor_identity_of(3)
    );
    assert_eq!(
        execution.plan.output_identity(),
        full.plan.output_identity()
    );
    assert_eq!(
        execution.report.source_semantic_sha256,
        full.report.source_semantic_sha256
    );
    assert_eq!(
        execution.plan.manifest_inputs(),
        full.plan.manifest_inputs()
    );
    assert_eq!(
        execution.plan.discover_streams_by_index()[&3].name,
        "children"
    );
}

#[test]
fn http_resolver_preflight_compiles_its_probe_without_compiling_unselected_streams() {
    struct ResolverApi(Vec<String>);
    impl HttpPort for ResolverApi {
        fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
            let path = url::Url::parse(&request.url).unwrap().path().to_owned();
            let body = match path.as_str() {
                "/catalog" => json!([{"name":"generated","path":"/generated"}]),
                "/items" => json!([{"id":7}]),
                _ => panic!("unexpected request {path}"),
            };
            self.0.push(path);
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&body).unwrap(),
            })
        }
    }

    let mut template = stream("{{ instance.name }}", "{{ instance.path }}");
    template["records_path"] = json!([]);
    let mut catalog = json!({"path":"catalog"});
    catalog["records_path"] = json!([]);
    let source = json!({
        "api_version":"runnel/v1", "kind":"manifest", "id":"selection-example",
        "version":"0.1.0", "base_url":"https://api.example.com/",
        "check":{"stream_names":["items"]},
        "streams":[stream("unrelated", "/unrelated"), stream("items", "/items")],
        "dynamic_streams":[{"name":"generated", "instances":{"request":catalog},
            "template":template}]
    });
    let directory = std::env::temp_dir().join(format!("runnel-selection-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let manifest_path = directory.join("manifest.json");
    let connection_path = directory.join("connection.json");
    std::fs::write(&manifest_path, serde_json::to_vec(&source).unwrap()).unwrap();
    std::fs::write(
        &connection_path,
        br#"{"id":"selection-example","streams":[{"name":"items","sync_mode":"full_refresh"}]}"#,
    )
    .unwrap();

    COMPILED.with_borrow_mut(Vec::clear);
    let mut api = ResolverApi(Vec::new());
    let loaded = crate::load_source_read_files_with_ports(
        &manifest_path,
        &connection_path,
        &mut api,
        &mut NoSecrets,
        &mut SystemClock::default(),
        &Limits::default(),
    );
    std::fs::remove_dir_all(directory).unwrap();
    let loaded = loaded.unwrap();
    assert_eq!(api.0, ["/catalog"]);
    COMPILED.with_borrow(|compiled| {
        assert_eq!(
            &**compiled,
            [
                "items",
                "__runnel_preflight_dynamic_0",
                "__runnel_dynamic_resolver_0",
                "items"
            ]
        );
    });
    let mut records = Records::default();
    loaded
        .plan
        .execute(
            &mut api,
            &mut NoSecrets,
            &mut SystemClock::default(),
            &mut records,
            &Limits::default(),
            Mode::Read,
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(api.0, ["/catalog", "/items"]);
    assert_eq!(records.0, [(1, json!({"id":7}))]);
}
