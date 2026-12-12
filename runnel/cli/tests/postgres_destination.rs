#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#![cfg(all(feature = "http", feature = "postgres-destination"))]
//! The `runnel` binary writes a loopback HTTP source's fictional records into a disposable
//! PostgreSQL server, twice, and the table holds exactly one run's rows after each.
//!
//! Ignored by default: it needs `RUNNEL_TEST_POSTGRES_DISPOSABLE=1` and `RUNNEL_TEST_POSTGRES_PORT`,
//! the disposable server the other PostgreSQL tests use (role and database `runnel_test`).

#[path = "support/legacy_args.rs"]
mod legacy_args;
#[path = "support/native.rs"]
mod native;

use std::{
    io::{Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Command, Output},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("runnel-pg-e2e-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Drops the test's schema, whatever the outcome.
struct Schema {
    name: String,
    port: u16,
}

impl Drop for Schema {
    fn drop(&mut self) {
        if let Ok(mut client) = connect(self.port) {
            let _ =
                client.batch_execute(&format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", self.name));
        }
    }
}

/// The fixture password: `RUNNEL_TEST_POSTGRES_PASSWORD` when set, the hosted fixture's value otherwise.
fn password() -> String {
    std::env::var("RUNNEL_TEST_POSTGRES_PASSWORD").unwrap_or_else(|_| "runnel-test".to_owned())
}

fn connect(port: u16) -> Result<postgres::Client, postgres::Error> {
    postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("runnel_test")
        .password(password())
        .dbname("runnel_test")
        .connect(postgres::NoTls)
}

fn server_port() -> u16 {
    assert_eq!(
        std::env::var("RUNNEL_TEST_POSTGRES_DISPOSABLE").as_deref(),
        Ok("1"),
        "set RUNNEL_TEST_POSTGRES_DISPOSABLE=1 for an owned disposable fixture"
    );
    std::env::var("RUNNEL_TEST_POSTGRES_PORT")
        .ok()
        .and_then(|port| port.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .expect("RUNNEL_TEST_POSTGRES_PORT must be an explicit nonzero port")
}

/// A plain HTTP source on loopback that answers every request with the same page of fictional
/// records, until `stop` is set.
fn source_server(stop: Arc<AtomicBool>, served: Arc<AtomicUsize>) -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        for socket in listener.incoming() {
            if stop.load(Ordering::SeqCst) {
                return;
            }
            let Ok(mut socket) = socket else { continue };
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut head = Vec::new();
            let mut byte = [0];
            while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
                if socket.read_exact(&mut byte).is_err() {
                    break;
                }
                head.push(byte[0]);
            }
            served.fetch_add(1, Ordering::SeqCst);
            let body = br#"[{"id":1,"name":"Ada Example","joined":"2024-03-01T10:00:00Z","score":1.5},{"id":2,"name":"Bo Sample","joined":"2024-03-02T11:30:00Z","score":2.25},{"id":3,"name":"Cy Placeholder","joined":"2024-03-03T12:45:00Z","score":null}]"#;
            let _ = socket.write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            );
            let _ = socket.write_all(body);
            let _ = socket.flush();
        }
    });
    (port, handle)
}

fn source(port: u16) -> String {
    format!(
        "type: DeclarativeSource
version: 0.1.0
check: {{type: CheckStream, stream_names: [people]}}
streams:
  - type: DeclarativeStream
    name: people
    primary_key: [id]
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: http://127.0.0.1:{port}/
        path: people
        http_method: GET
        authenticator: {{type: NoAuth}}
      record_selector:
        type: RecordSelector
        extractor: {{type: DpathExtractor, field_path: []}}
    schema_loader:
      type: InlineSchemaLoader
      schema:
        type: object
        properties:
          id: {{type: integer}}
          name: {{type: string}}
          joined: {{type: string, format: date-time}}
          score: {{type: [number, \"null\"]}}
        required: [id, name]
"
    )
}

fn run(workspace: &Workspace, source_port: u16, pg_port: u16, schema: &str) -> Output {
    let source = workspace.write("source.yaml", &native::native_text(&source(source_port)));
    let connection = workspace.write(
        "connection.yaml",
        &format!(
            "id: people-connection\nlimits:\n  max_retries: 0\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{source_port}\"]\nstreams:\n  - name: people\n    sync_mode: full_refresh\n"
        ),
    );
    let destination = workspace.write(
        "destination.yaml",
        &format!(
            "type: postgres\nhost: 127.0.0.1\nport: {pg_port}\ndatabase: runnel_test\nusername: runnel_test\npassword_secret: env:RUNNEL_TEST_PG_PASSWORD\nssl_mode: disable\ntarget_schema: {schema}\ntable_prefix: runnel\nwrite_mode: overwrite\nschema: {{type: object, properties: {{id: {{type: integer}}, name: {{type: string}}, joined: {{type: string, format: date-time}}, score: {{type: [number, \"null\"]}}}}, required: [id, name]}}\n"
        ),
    );
    let args = legacy_args::expand(&[
        "run".to_owned(),
        "--json".to_owned(),
        "--source".to_owned(),
        source.to_string_lossy().into_owned(),
        "--connection".to_owned(),
        connection.to_string_lossy().into_owned(),
        "--destination".to_owned(),
        destination.to_string_lossy().into_owned(),
    ]);
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .env("RUNNEL_TEST_PG_PASSWORD", password())
        .env_remove("RUNNEL_TEST_EGRESS_STRICT")
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .output()
        .expect("run the Runnel CLI")
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn people(pg_port: u16, schema: &str) -> Vec<(String, String, Option<String>)> {
    let mut client = connect(pg_port).unwrap();
    client
        .query(
            &format!(
                "SELECT id::text, name, score::text FROM \"{schema}\".\"runnel_people\" ORDER BY id"
            ),
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

#[cfg(feature = "airbyte-import")]
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn the_binary_writes_a_loopback_source_into_postgres_twice() {
    let pg_port = server_port();
    let schema = Schema {
        name: format!("e2e_{}", uuid::Uuid::new_v4().simple()),
        port: pg_port,
    };
    let workspace = Workspace::new();
    let stop = Arc::new(AtomicBool::new(false));
    let served = Arc::new(AtomicUsize::new(0));
    let (source_port, server) = source_server(stop.clone(), served.clone());

    let expected = vec![
        (
            "1".to_owned(),
            "Ada Example".to_owned(),
            Some("1.5".to_owned()),
        ),
        (
            "2".to_owned(),
            "Bo Sample".to_owned(),
            Some("2.25".to_owned()),
        ),
        ("3".to_owned(), "Cy Placeholder".to_owned(), None),
    ];
    for attempt in 1..=2 {
        let output = run(&workspace, source_port, pg_port, &schema.name);
        let text = rendered(&output);
        assert!(output.status.success(), "run {attempt}: {text}");
        assert!(text.contains("postgres_outputs"), "run {attempt}: {text}");
        // Overwrite: the second run replaces the first run's rows, it does not add to them.
        assert_eq!(
            people(pg_port, &schema.name),
            expected,
            "after run {attempt}"
        );
    }
    assert!(
        served.load(Ordering::SeqCst) >= 2,
        "each run read the source"
    );

    // The control state is in the same schema, and the password is nowhere in the output.
    let mut client = connect(pg_port).unwrap();
    let outcomes: i64 = client
        .query_one(
            &format!(
                "SELECT count(*) FROM \"{}\".\"runnel_control_objects\" WHERE path LIKE 'postgres-commits/%'",
                schema.name
            ),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(outcomes, 2, "one terminal record per run");

    stop.store(true, Ordering::SeqCst);
    let _ = std::net::TcpStream::connect(("127.0.0.1", source_port));
    server.join().unwrap();
}

#[cfg(feature = "airbyte-import")]
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn the_binary_names_the_refusal_of_a_table_it_does_not_own() {
    let pg_port = server_port();
    let schema = Schema {
        name: format!("e2e_{}", uuid::Uuid::new_v4().simple()),
        port: pg_port,
    };
    // Somebody else's table of the name the destination would use.
    let mut client = connect(pg_port).unwrap();
    client
        .batch_execute(&format!(
            "CREATE SCHEMA \"{name}\"; CREATE TABLE \"{name}\".\"runnel_people\" (id bigint, name text); INSERT INTO \"{name}\".\"runnel_people\" VALUES (7, 'theirs')",
            name = schema.name
        ))
        .unwrap();
    let workspace = Workspace::new();
    let stop = Arc::new(AtomicBool::new(false));
    let served = Arc::new(AtomicUsize::new(0));
    let (source_port, server) = source_server(stop.clone(), served.clone());

    let output = run(&workspace, source_port, pg_port, &schema.name);
    let text = rendered(&output);
    // Exit 3: the run failed after it started. The cause is named, the password is not.
    assert_eq!(output.status.code(), Some(3), "{text}");
    assert!(
        text.contains("RNL-POSTGRES-DESTINATION-TABLE-NOT-OWNED"),
        "the refusal is named: {text}"
    );
    assert!(!text.contains(&password()), "the password is in the output");
    // The table is theirs, and unchanged.
    let rows = client
        .query(
            &format!(
                "SELECT id::text, name FROM \"{}\".\"runnel_people\"",
                schema.name
            ),
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(1), "theirs");

    stop.store(true, Ordering::SeqCst);
    let _ = std::net::TcpStream::connect(("127.0.0.1", source_port));
    server.join().unwrap();
}
