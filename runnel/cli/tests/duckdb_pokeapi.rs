#![cfg(all(feature = "http", feature = "duckdb"))]

#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use runnel_core::execution::{
    CancellationPort, ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse, Limits,
    SecretPort, SecretValue,
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::PathBuf, time::Duration};

type Catalog = BTreeSet<(String, String)>;
struct TempArtifacts(Vec<PathBuf>);
impl Drop for TempArtifacts {
    fn drop(&mut self) {
        for path in &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}
struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}
struct NotCancelled;
impl CancellationPort for NotCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }
    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        Some(Box::new(Self))
    }
}
fn catalog(body: &Value) -> Catalog {
    body["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["name"].as_str().unwrap().to_owned(),
                row["url"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}
/// Observe provider pagination separately from the runtime's own record counters.
struct ObservedHttp<H> {
    inner: H,
    expected: Catalog,
    seen: Catalog,
    count_consistent: bool,
    terminal: bool,
    requests: usize,
}
impl<H> ObservedHttp<H> {
    fn new(inner: H, expected: Catalog) -> Self {
        Self {
            inner,
            expected,
            seen: Catalog::new(),
            count_consistent: true,
            terminal: false,
            requests: 0,
        }
    }
    fn complete(&self, stored: &Catalog) -> bool {
        self.requests > 0
            && self.terminal
            && self.count_consistent
            && self.seen == self.expected
            && stored == &self.expected
    }
}
impl<H: HttpPort> HttpPort for ObservedHttp<H> {
    fn send(
        &mut self,
        request: &HttpRequest,
        max: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let response = self.inner.send(request, max, timeout)?;
        if response.status == 200 {
            let body: Value = serde_json::from_slice(&response.body).unwrap();
            self.count_consistent &= body["count"].as_u64() == Some(self.expected.len() as u64);
            self.terminal = body.get("next").is_some_and(Value::is_null);
            self.seen.extend(catalog(&body));
            self.requests += 1;
        }
        Ok(response)
    }
}
fn publish_catalog(http: &mut impl HttpPort, page_size: usize) -> (Catalog, u64) {
    runnel_duckdb::register().unwrap();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let nonce = uuid::Uuid::new_v4();
    let database = std::env::temp_dir().join(format!("runnel-pokeapi-{nonce}.duckdb"));
    let destination_path =
        std::env::temp_dir().join(format!("runnel-pokeapi-destination-{nonce}.yaml"));
    let connection_path =
        std::env::temp_dir().join(format!("runnel-pokeapi-connection-{nonce}.json"));
    let _temp_artifacts = TempArtifacts(vec![
        database.clone(),
        PathBuf::from(format!("{}.wal", database.display())),
        destination_path.clone(),
        connection_path.clone(),
    ]);
    std::fs::write(&destination_path, format!(
        "type: duckdb\npath: {:?}\ntable_prefix: runnel\nwrite_mode: overwrite\nschema:\n  type: object\n  properties:\n    name: {{type: string}}\n    url: {{type: string, format: uri}}\n  required: [name, url]\n", database.to_string_lossy()
    )).unwrap();
    std::fs::write(
        &connection_path,
        serde_json::to_vec(&json!({
            "id":"pokeapi", "streams":[{"name":"pokemon","sync_mode":"full_refresh"}],
            "config":{"page_size":page_size}
        }))
        .unwrap(),
    )
    .unwrap();
    let loaded = fixture_connection::load(
        &root.join("sources/pokeapi/manifest.yaml"),
        &connection_path,
        &destination_path,
    )
    .unwrap();
    let limits = Limits {
        requests: 100,
        pages: 100,
        records: 100_000,
        response_bytes: 8 * 1024 * 1024,
        total_bytes: 64 * 1024 * 1024,
        partitions: 1_000,
        retries: 3,
        retry_delay: Duration::from_secs(30),
        elapsed: Duration::from_secs(600),
    };
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let (manifest, reused) = runnel_duckdb::run_duckdb_with_ports(
        &loaded,
        "pokeapi-catalog",
        "attempt-1",
        "owner-1",
        &limits,
        &mut control,
        http,
        &mut NoSecrets,
        &mut runnel_core::execution::SystemClock::default(),
        &NotCancelled,
        runnel_duckdb::duckdb_run_lease_policy(600).unwrap(),
    )
    .unwrap_or_else(|error| panic!("PokeAPI run failed: {}", error.safe_code()));
    assert!(!reused);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(manifest.external_outputs.len(), 1);
    let connection = runnel_duckdb::open(&database).unwrap();
    let mut statement = connection.prepare("SELECT json_extract_string(_runnel_data_json, '$.name'), json_extract_string(_runnel_data_json, '$.url') FROM runnel_pokemon").unwrap();
    let rows: Vec<(String, String)> = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows.len() as u64, manifest.counts.records);
    let stored: Catalog = rows.iter().cloned().collect();
    assert_eq!(stored.len(), rows.len(), "duplicate catalog identities");
    (stored, manifest.counts.records)
}
struct FixtureCatalog {
    truncate: bool,
}
impl HttpPort for FixtureCatalog {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert_eq!(request.method, HttpMethod::Get);
        let query = url_query(&request.url);
        let offset = query["offset"].parse::<usize>().unwrap();
        let limit = query["limit"].parse::<usize>().unwrap();
        let total = 5;
        let available = if self.truncate { 3 } else { total };
        let end = (offset + limit).min(available);
        let results: Vec<Value> = (offset..end).map(|id| json!({"name":format!("pokemon-{id}"),"url":format!("https://pokeapi.co/api/v2/pokemon/{id}/")})).collect();
        Ok(HttpResponse { status:200, headers:Default::default(), body:serde_json::to_vec(&json!({
            "count":total,"results":results,"next":if offset+limit < total {json!(format!("https://pokeapi.co/api/v2/pokemon?offset={}&limit={limit}",offset+limit))} else {Value::Null}
        })).unwrap() })
    }
}
fn url_query(url: &str) -> std::collections::BTreeMap<String, String> {
    // These controlled offset/limit values contain no URL escapes.
    url.split_once('?')
        .unwrap()
        .1
        .split('&')
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap();
            (key.into(), value.into())
        })
        .collect()
}
fn reference_fixture() -> Catalog {
    (0..5)
        .map(|id| {
            (
                format!("pokemon-{id}"),
                format!("https://pokeapi.co/api/v2/pokemon/{id}/"),
            )
        })
        .collect()
}
#[test]
fn controlled_catalog_requires_reference_ids_and_terminal_page() {
    let mut http = ObservedHttp::new(FixtureCatalog { truncate: false }, reference_fixture());
    let (stored, count) = publish_catalog(&mut http, 2);
    assert_eq!(count, 5);
    assert_eq!(http.requests, 3);
    assert!(http.complete(&stored));
}
#[test]
fn prematurely_short_page_cannot_prove_complete_catalog() {
    let mut http = ObservedHttp::new(FixtureCatalog { truncate: true }, reference_fixture());
    let (stored, count) = publish_catalog(&mut http, 2);
    assert_eq!(
        count, 3,
        "a successful runtime alone can still be truncated"
    );
    assert!(!http.terminal);
    assert!(
        !http.complete(&stored),
        "reference identities and terminal evidence detect truncation"
    );
}
#[test]
#[ignore = "makes live requests to the public PokeAPI"]
fn reads_all_pokemon_pages_and_publishes_them_to_duckdb() {
    let mut client = runnel_http::HttpsClient::new().unwrap();
    let response = client
        .send(
            &HttpRequest {
                url: "https://pokeapi.co/api/v2/pokemon?limit=100000&offset=0".into(),
                method: HttpMethod::Get,
                headers: Default::default(),
                body: None,
                json_rpc_id: None,
                transport: Default::default(),
            },
            8 * 1024 * 1024,
            Duration::from_secs(60),
        )
        .unwrap();
    assert_eq!(response.status, 200);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    let reference = catalog(&body);
    assert!(
        body["next"].is_null(),
        "reference response itself must be complete"
    );
    assert_eq!(body["count"].as_u64(), Some(reference.len() as u64));
    let mut http = ObservedHttp::new(client, reference);
    let (stored, count) = publish_catalog(&mut http, 200);
    assert!(
        http.complete(&stored),
        "catalog differs from independent provider reference or did not reach terminal page"
    );
    println!(
        "PokeAPI catalog reconciled: records={count}, pages={}",
        http.requests
    );
}
