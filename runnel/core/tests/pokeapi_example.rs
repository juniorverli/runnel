//! The checked-in source, connection and destination compose without a cloud account.
mod common;

use runnel_core::execution::{
    Clock, ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse, Limits, Mode,
    RecordSink, SecretPort, SecretValue,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Duration};

struct FixedClock;
impl Clock for FixedClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-10-01T10:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc)
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

#[derive(Default)]
struct Catalog {
    requests: usize,
}

impl HttpPort for Catalog {
    fn send(
        &mut self,
        request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.requests += 1;
        assert_eq!(self.requests, 1, "the short terminal page ends pagination");
        assert_eq!(request.method, HttpMethod::Get);
        let url = url::Url::parse(&request.url).unwrap();
        assert_eq!(url.host_str(), Some("pokeapi.co"));
        assert_eq!(url.path(), "/api/v2/pokemon");
        let query: BTreeMap<_, _> = url.query_pairs().collect();
        assert_eq!(query.get("limit").map(|v| v.as_ref()), Some("200"));
        assert_eq!(query.get("offset").map(|v| v.as_ref()), Some("0"));
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({
                "count": 2,
                "next": null,
                "previous": null,
                "results": [
                    {"name": "bulbasaur", "url": "https://pokeapi.co/api/v2/pokemon/1/"},
                    {"name": "ivysaur", "url": "https://pokeapi.co/api/v2/pokemon/2/"}
                ]
            }))
            .unwrap(),
        })
    }
}

struct NoSecrets;

impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("the public example must not access secrets")
    }
}

#[derive(Default)]
struct Records(Vec<Value>);

impl RecordSink for Records {
    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        assert_eq!(stream_index, 0);
        self.0.extend_from_slice(records);
        Ok(())
    }
}

#[test]
fn checked_in_pokeapi_project_maps_catalog_records_to_its_gcs_schema() {
    common::register_objects();
    let connection = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/pokeapi/connections/pokeapi-example/connection.yaml");
    let configuration =
        runnel_core::load_connection(&connection, runnel_core::LoadScope::All, None)
            .expect("the checked-in connection validates");
    let mut http = Catalog::default();
    let mut sink = Records::default();
    let outcome = configuration
        .plan
        .execute(
            &mut http,
            &mut NoSecrets,
            &mut FixedClock,
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        )
        .expect("catalog records satisfy the configured destination schema");
    assert_eq!(http.requests, 1);
    assert_eq!(outcome.report.records, 2);
    for (index, (name, url)) in [
        ("bulbasaur", "https://pokeapi.co/api/v2/pokemon/1/"),
        ("ivysaur", "https://pokeapi.co/api/v2/pokemon/2/"),
    ]
    .into_iter()
    .enumerate()
    {
        let row = &sink.0[index];
        assert_eq!(row["name"], name);
        assert_eq!(row["url"], url);
        assert_eq!(
            serde_json::from_str::<Value>(row["_runnel_data_json"].as_str().unwrap()).unwrap(),
            json!({"name":name,"url":url})
        );
        assert_eq!(row["_runnel_extracted_at"], "2026-10-01T10:00:00+00:00");
        assert_eq!(row["_runnel_loaded_at"], "2026-10-01T10:00:00+00:00");
        assert_eq!(
            row["_runnel_metadata_json"],
            r#"{"field_changes":[],"origin_type":"run","run_id":null}"#
        );
        // This source-only extraction has no durable publication lease/allocation.
        assert!(row["_runnel_generation_id"].is_null());
        assert_eq!(
            row["_runnel_raw_id"]
                .as_str()
                .unwrap()
                .parse::<uuid::Uuid>()
                .unwrap()
                .get_version_num(),
            5
        );
    }
    assert_ne!(sink.0[0]["_runnel_raw_id"], sink.0[1]["_runnel_raw_id"]);
    assert!(outcome.next_cursor_states.is_empty());
}
