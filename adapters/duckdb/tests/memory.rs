//! Volume-scaling workloads for the DuckDB destination, run by `dev/scripts/measure-duckdb-memory.sh`.
//!
//! The DuckDB destination runs through the same `run_duckdb_with_ports` the shipped `runnel run`
//! calls; the source here is an in-process fake that serves pages of wide rows on demand. A
//! workload loads `DUCKDB_PAGES` pages of `ROWS_PER_PAGE` rows into a database file and asserts
//! the exact row count in the table and in the manifest. The script runs it at one volume and
//! at four times it, under the platform's peak-RSS reporter, with and without the destination's
//! `memory_limit_bytes`. It is a host measurement: it says what DuckDB's native allocations do
//! on this machine, and is not a cgroup result (no Linux libduckdb is part of the gate).
//!
//! Both tests are `#[ignore]`d: they take a while and need no assertion beyond exactness.

#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use runnel_core::commit::TerminalStatus;
use runnel_core::execution::{
    CancellationPort, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, SecretPort,
    SecretValue,
};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

const ROWS_PER_PAGE: usize = 1_000;

struct Pages {
    pages: usize,
    served: usize,
}

impl HttpPort for Pages {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let page: usize = request
            .url
            .split("page=")
            .nth(1)
            .and_then(|page| page.split('&').next())
            .and_then(|page| page.parse().ok())
            .unwrap_or(1);
        self.served += 1;
        let first = (page - 1) * ROWS_PER_PAGE;
        let rows = if page <= self.pages { ROWS_PER_PAGE } else { 0 };
        let results: Vec<_> = (0..rows)
            .map(|offset| {
                let id = first + offset;
                serde_json::json!({
                    "id": id,
                    "name": format!("customer-{id:08}"),
                    "notes": format!("row {id:08} {}", "synthetic note ".repeat(20)),
                })
            })
            .collect();
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&serde_json::json!({ "results": results })).unwrap(),
        })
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

const SOURCE: &str = r#"type: DeclarativeSource
version: 0.1.0
check: {type: CheckStream, stream_names: [items]}
streams:
  - type: DeclarativeStream
    name: items
    primary_key: id
    retriever:
      type: SimpleRetriever
      requester: {type: HttpRequester, url_base: "https://fake.example/api/", path: items, http_method: GET, authenticator: {type: NoAuth}}
      record_selector: {type: RecordSelector, extractor: {type: DpathExtractor, field_path: [results]}}
      paginator:
        type: DefaultPaginator
        page_token_option: {type: RequestOption, inject_into: request_parameter, field_name: page}
        pagination_strategy: {type: PageIncrement, page_size: 1000, start_from_page: 1}
    schema_loader:
      type: InlineSchemaLoader
      schema:
        type: object
        properties:
          id: {type: integer}
          name: {type: string}
          notes: {type: string}
        required: [id, name]
"#;

fn pages() -> usize {
    std::env::var("DUCKDB_PAGES")
        .ok()
        .and_then(|pages| pages.parse().ok())
        .filter(|pages| *pages > 0)
        .expect("DUCKDB_PAGES must be a positive whole number")
}

/// Load `pages()` pages through the production run path into a fresh database, optionally with
/// the destination's engine memory limit, and check the rows exactly.
fn load(extra_destination: &str) {
    runnel_duckdb::register().unwrap();
    let pages = pages();
    let nonce = std::process::id();
    let dir: PathBuf = std::env::temp_dir().join(format!("runnel-duckdb-memory-{nonce}"));
    std::fs::create_dir_all(&dir).unwrap();
    let database = dir.join("memory.duckdb");
    let (source, connection, destination) = (
        dir.join("source.yaml"),
        dir.join("connection.yaml"),
        dir.join("destination.yaml"),
    );
    std::fs::write(&source, SOURCE).unwrap();
    std::fs::write(
        &connection,
        "id: memory-connection\nstreams:\n  - name: items\n    sync_mode: full_refresh\nconfig: {}\n",
    )
    .unwrap();
    std::fs::write(
        &destination,
        format!(
            "type: duckdb\npath: {:?}\ntable_prefix: runnel\nwrite_mode: overwrite\nschema:\n  type: object\n  properties:\n    id: {{type: integer}}\n    name: {{type: string}}\n    notes: {{type: string}}\n  required: [id, name]\n{extra_destination}",
            database.to_string_lossy()
        ),
    )
    .unwrap();
    let loaded = fixture_connection::load(&source, &connection, &destination)
        .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let mut control = runnel_duckdb::DuckDbControlStore::open_with_resources(
        &database,
        &runnel_duckdb::destination_config(&loaded)
            .unwrap()
            .resources,
    )
    .unwrap();
    let mut http = Pages { pages, served: 0 };
    let expected = pages * ROWS_PER_PAGE;
    let (manifest, reused) = runnel_duckdb::run_duckdb_with_ports(
        &loaded,
        "run-1",
        "attempt-1",
        "owner",
        &Limits {
            requests: 10_000,
            pages: 10_000,
            records: 1_000_000,
            response_bytes: 32 * 1024 * 1024,
            total_bytes: 16 * 1024 * 1024 * 1024,
            partitions: 1_000,
            retries: 0,
            retry_delay: Duration::from_secs(1),
            elapsed: Duration::from_secs(3_600),
        },
        &mut control,
        &mut http,
        &mut NoSecrets,
        &mut runnel_core::execution::SystemClock::default(),
        &NotCancelled,
        runnel_duckdb::duckdb_run_lease_policy(3_600).unwrap(),
    )
    .unwrap_or_else(|failure| panic!("run failed: {}", failure.safe_code()));
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.counts.records, expected as u64);
    let stored: i64 = control
        .connection()
        .lock()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM runnel_items", [], |row| row.get(0))
        .unwrap();
    assert_eq!(stored, expected as i64, "every row lands in the table");
    println!("duckdb-memory rows={expected} pages={pages}");
    drop(control);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "host measurement: dev/scripts/measure-duckdb-memory.sh"]
fn duckdb_default_engine_limits() {
    load("");
}

#[test]
#[ignore = "host measurement: dev/scripts/measure-duckdb-memory.sh"]
fn duckdb_limited_engine() {
    load("memory_limit_bytes: 134217728\nthreads: 2\n");
}
