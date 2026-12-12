#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#![cfg(all(feature = "http", feature = "mssql"))]
//! The `runnel` binary writes a loopback HTTP source's fictional records into a disposable SQL Server
//! server, twice, and the table holds exactly one run's rows after each.
//!
//! Ignored by default: it needs `RUNNEL_TEST_MSSQL_DISPOSABLE=1`, `RUNNEL_TEST_MSSQL_PORT` and
//! `RUNNEL_TEST_MSSQL_PASSWORD`, the disposable server the SQL Server destination tests use (account
//! `sa`; the local script generates the password for the run).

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
use tiberius::{AuthMethod, Client, Config, EncryptionLevel};
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("runnel-mssql-e2e-{}", uuid::Uuid::new_v4()));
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

fn password() -> String {
    std::env::var("RUNNEL_TEST_MSSQL_PASSWORD").expect("RUNNEL_TEST_MSSQL_PASSWORD")
}

fn server_port() -> u16 {
    assert_eq!(
        std::env::var("RUNNEL_TEST_MSSQL_DISPOSABLE").as_deref(),
        Ok("1"),
        "set RUNNEL_TEST_MSSQL_DISPOSABLE=1 for an owned disposable fixture"
    );
    std::env::var("RUNNEL_TEST_MSSQL_PORT")
        .ok()
        .and_then(|port| port.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .expect("RUNNEL_TEST_MSSQL_PORT must be an explicit nonzero port")
}

/// A blocking administrator on its own connection.
struct Admin {
    runtime: tokio::runtime::Runtime,
    client: Client<Compat<tokio::net::TcpStream>>,
}

fn admin(port: u16) -> Admin {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut config = Config::new();
    config.host("127.0.0.1");
    config.port(port);
    config.encryption(EncryptionLevel::NotSupported);
    config.authentication(AuthMethod::sql_server("sa", password()));
    let client = runtime
        .block_on(async {
            let socket = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
            Client::connect(config, socket.compat_write())
                .await
                .map_err(std::io::Error::other)
        })
        .unwrap();
    Admin { runtime, client }
}

impl Admin {
    fn run(&mut self, sql: &str) {
        self.runtime
            .block_on(async { self.client.simple_query(sql).await?.into_results().await })
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    fn rows(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
        let rows = self
            .runtime
            .block_on(async {
                self.client
                    .simple_query(sql)
                    .await?
                    .into_first_result()
                    .await
            })
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        rows.iter()
            .map(|row| {
                (0..row.len())
                    .map(|index| row.get::<&str, _>(index).map(str::to_owned))
                    .collect()
            })
            .collect()
    }
}

/// A database of the test's own, dropped whatever the outcome.
struct Database {
    name: String,
    port: u16,
}

impl Database {
    fn new(port: u16) -> Self {
        let name = format!("e2e_{}", uuid::Uuid::new_v4().simple());
        admin(port).run(&format!("CREATE DATABASE [{name}]"));
        Self { name, port }
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        admin(self.port).run(&format!(
            "ALTER DATABASE [{0}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE IF EXISTS [{0}]",
            self.name
        ));
    }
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

fn run(workspace: &Workspace, source_port: u16, mssql_port: u16, database: &str) -> Output {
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
            "type: mssql\nhost: 127.0.0.1\nport: {mssql_port}\ndatabase: {database}\nusername: sa\npassword_secret: env:RUNNEL_TEST_MSSQL_PASSWORD\nssl_mode: disable\ntable_prefix: runnel\nwrite_mode: overwrite\nschema: {{type: object, properties: {{id: {{type: integer}}, name: {{type: string}}, joined: {{type: string, format: date-time}}, score: {{type: [number, \"null\"]}}}}, required: [id, name]}}\n"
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
        .env("RUNNEL_TEST_MSSQL_PASSWORD", password())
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

fn people(port: u16, database: &str) -> Vec<(String, String, Option<String>)> {
    admin(port)
        .rows(&format!(
            "SELECT CAST([id] AS varchar(20)), CAST([name] AS nvarchar(100)), CONVERT(varchar(40), [score]) FROM [{database}].[dbo].[runnel_people] ORDER BY [id]"
        ))
        .into_iter()
        .map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap(), row[2].clone()))
        .collect()
}

#[cfg(feature = "airbyte-import")]
#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn the_binary_writes_a_loopback_source_into_sql_server_twice() {
    let port = server_port();
    let database = Database::new(port);
    let workspace = Workspace::new();
    let stop = Arc::new(AtomicBool::new(false));
    let served = Arc::new(AtomicUsize::new(0));
    let (source_port, server) = source_server(stop.clone(), served.clone());

    let expected = vec![
        (
            "1".to_owned(),
            "Ada Example".to_owned(),
            Some("1.500000000".to_owned()),
        ),
        (
            "2".to_owned(),
            "Bo Sample".to_owned(),
            Some("2.250000000".to_owned()),
        ),
        ("3".to_owned(), "Cy Placeholder".to_owned(), None),
    ];
    for attempt in 1..=2 {
        let output = run(&workspace, source_port, port, &database.name);
        let text = rendered(&output);
        assert!(output.status.success(), "run {attempt}: {text}");
        assert!(text.contains("mssql_outputs"), "run {attempt}: {text}");
        assert!(
            !text.contains(&password()),
            "run {attempt}: the password is in the output"
        );
        // Overwrite: the second run replaces the first run's rows, it does not add to them.
        assert_eq!(
            people(port, &database.name),
            expected,
            "after run {attempt}"
        );
    }
    assert!(
        served.load(Ordering::SeqCst) >= 2,
        "each run read the source"
    );

    // The control state is in the same database: one terminal record per run.
    let outcomes = admin(port).rows(&format!(
        "SELECT CAST(COUNT(*) AS varchar(10)) FROM [{}].[dbo].[runnel_control_objects] WHERE CAST([bytes] AS varchar(max)) LIKE '%\"attempt_id\"%' AND CAST([bytes] AS varchar(max)) LIKE '%\"total_records\"%'",
        database.name
    ));
    assert_eq!(
        outcomes[0][0].as_deref(),
        Some("2"),
        "one terminal record per run"
    );

    stop.store(true, Ordering::SeqCst);
    let _ = std::net::TcpStream::connect(("127.0.0.1", source_port));
    server.join().unwrap();
}

#[cfg(feature = "airbyte-import")]
#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn the_binary_names_the_refusal_of_a_table_it_does_not_own() {
    let port = server_port();
    let database = Database::new(port);
    // Somebody else's table of the name the destination would use.
    let mut client = admin(port);
    client.run(&format!(
        "CREATE TABLE [{name}].[dbo].[runnel_people] ([id] bigint, [name] nvarchar(max))",
        name = database.name
    ));
    client.run(&format!(
        "INSERT INTO [{name}].[dbo].[runnel_people] VALUES (7, N'theirs')",
        name = database.name
    ));
    let workspace = Workspace::new();
    let stop = Arc::new(AtomicBool::new(false));
    let served = Arc::new(AtomicUsize::new(0));
    let (source_port, server) = source_server(stop.clone(), served.clone());

    let output = run(&workspace, source_port, port, &database.name);
    let text = rendered(&output);
    // Exit 3: the run failed after it started. The cause is named, the password is not.
    assert_eq!(output.status.code(), Some(3), "{text}");
    assert!(
        text.contains("RNL-MSSQL-DESTINATION-TABLE-NOT-OWNED"),
        "the refusal is named: {text}"
    );
    assert!(!text.contains(&password()), "the password is in the output");
    // The table is theirs, and unchanged.
    let rows = client.rows(&format!(
        "SELECT CAST([id] AS varchar(20)), CAST([name] AS nvarchar(100)) FROM [{}].[dbo].[runnel_people]",
        database.name
    ));
    assert_eq!(
        rows,
        vec![vec![Some("7".to_owned()), Some("theirs".to_owned())]]
    );

    stop.store(true, Ordering::SeqCst);
    let _ = std::net::TcpStream::connect(("127.0.0.1", source_port));
    server.join().unwrap();
}
