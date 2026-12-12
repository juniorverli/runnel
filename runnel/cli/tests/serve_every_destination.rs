//! `runnel serve --connection` accepts every destination type that `runnel
//! run` accepts, by consulting the destination contract instead of a hardcoded type list.
#![cfg(feature = "http")]
// Its helpers serve the tests of the destinations; a build with none leaves them unused.
#![cfg_attr(
    not(any(
        feature = "gcs",
        feature = "bigquery",
        feature = "databricks",
        feature = "azure",
        feature = "duckdb",
        feature = "localfs",
        feature = "mssql",
        feature = "mysql",
        feature = "postgres-destination",
        feature = "s3"
    )),
    allow(dead_code, unused_imports)
)]

#[cfg(any(feature = "gcs", feature = "bigquery", feature = "databricks"))]
#[allow(dead_code)]
#[path = "audit_regression/fake_gcs.rs"]
mod fake_gcs;
#[path = "support/object_doubles.rs"]
mod object_doubles;

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);
#[cfg(feature = "azure")]
const AZURE_KEY_ENV: &str = "RUNNEL_SERVE_EVERY_AZURE_KEY";
#[cfg(feature = "azure")]
const AZURE_KEY_VALUE: &str = "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=";

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-serve-every-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct RunningServe {
    child: Child,
    addr: SocketAddr,
}

impl RunningServe {
    fn start(
        workspace: &Workspace,
        destination_yaml: &str,
        output_yaml: &str,
        envs: &[(&str, &str)],
    ) -> Self {
        workspace.write(
            "manifests/pokeapi/manifest.yaml",
            include_str!("../../../sources/pokeapi/manifest.yaml"),
        );
        let connection = workspace.write(
            "connections/connection.yaml",
            &format!(
                "api_version: runnel/v1\nkind: connection\nid: serve-every\nsource:\n  manifest: pokeapi\n{destination_yaml}streams:\n  - name: pokemon\n    sync_mode: full_refresh\n{output_yaml}"
            ),
        );
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_runnel"));
        cmd.args([
            "serve",
            "--bind",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--connection",
            connection.to_str().unwrap(),
        ])
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_GCS_LOOPBACK_ENDPOINT")
        .env_remove("RUNNEL_SERVE_AUTH_TOKEN")
        .env_remove("RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN")
        .env_remove("RUNNEL_SERVE_AUTH_TOKEN_SHA256")
        .env_remove("RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256")
        .env_remove("RUNNEL_SERVE_AUTH_HEADER")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let child = cmd.spawn().expect("spawn runnel serve");
        Self {
            child,
            addr: SocketAddr::from(([127, 0, 0, 1], port)),
        }
    }

    fn get(&mut self, path: &str) -> (u16, String) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                let mut stderr = String::new();
                if let Some(mut pipe) = self.child.stderr.take() {
                    let _ = pipe.read_to_string(&mut stderr);
                }
                panic!("runnel serve exited early with {status}: {stderr}");
            }
            if let Ok(mut stream) = TcpStream::connect(self.addr) {
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                write!(
                    stream,
                    "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                let mut raw = String::new();
                stream.read_to_string(&mut raw).unwrap();
                let status = raw
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .and_then(|code| code.parse::<u16>().ok())
                    .expect("HTTP status code");
                let body = raw
                    .split_once("\r\n\r\n")
                    .map(|(_, body)| body.to_owned())
                    .unwrap_or_default();
                return (status, body);
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for runnel serve on {}",
                self.addr
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

impl Drop for RunningServe {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(feature = "localfs")]
#[test]
fn serve_reports_ready_for_local_directory() {
    let workspace = Workspace::new("local");
    let store = workspace.0.join("store");
    runnel_local::LocalObjectStore::new(store.clone()).unwrap();
    let mut service = RunningServe::start(
        &workspace,
        &format!(
            "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            store.display()
        ),
        "output:\n  write_mode: overwrite\n",
        &[],
    );
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}

#[cfg(feature = "duckdb")]
#[test]
fn serve_reports_ready_for_duckdb() {
    let workspace = Workspace::new("duckdb");
    let database = workspace.0.join("state.duckdb");
    runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let mut service = RunningServe::start(
        &workspace,
        &format!(
            "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
            database.display()
        ),
        "output:\n  write_mode: overwrite\n",
        &[],
    );
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}

#[cfg(feature = "gcs")]
#[test]
fn serve_reports_ready_for_gcs() {
    let workspace = Workspace::new("gcs");
    let fake = fake_gcs::FakeGcs::start();
    let mut service = RunningServe::start(
        &workspace,
        "destination:\n  manifest: gcs\n  config:\n    bucket: serve-gcs-bucket\n    format: parquet\n",
        "output:\n  prefix: pokeapi/\n  write_mode: overwrite\n",
        &[("RUNNEL_GCS_LOOPBACK_ENDPOINT", &fake.endpoint())],
    );
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}

#[cfg(feature = "bigquery")]
#[test]
fn serve_reports_ready_for_bigquery() {
    let workspace = Workspace::new("bigquery");
    let fake = fake_gcs::FakeGcs::start();
    let mut service = RunningServe::start(
        &workspace,
        "destination:\n  manifest: bigquery\n  config:\n    project_id: demo-project\n    dataset_id: analytics\n    location: US\n",
        "output:\n  table_prefix: runnel\n  write_mode: overwrite\n",
        &[
            ("RUNNEL_CONTROL_BUCKET", "serve-bq-control"),
            ("RUNNEL_GCS_LOOPBACK_ENDPOINT", &fake.endpoint()),
        ],
    );
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}

#[cfg(feature = "s3")]
#[test]
fn serve_starts_and_reports_ready_for_s3() {
    let workspace = Workspace::new("s3");
    let fake = object_doubles::FakeS3::start();
    let mut service = RunningServe::start(
        &workspace,
        &format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: serve-s3-bucket\n    region: us-east-1\n    endpoint: {}\n    allow_insecure_loopback: true\n    format: parquet\n",
            fake.endpoint()
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: overwrite\n",
        &[
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
    );
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}

#[cfg(feature = "azure")]
#[test]
fn serve_starts_and_reports_ready_for_azure_blob() {
    let workspace = Workspace::new("azure");
    let fake = object_doubles::FakeAzureBlob::start();
    let mut service = RunningServe::start(
        &workspace,
        &format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: devacct\n    container: serve-az-container\n    endpoint: {}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{AZURE_KEY_ENV}\n",
            fake.endpoint()
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: overwrite\n",
        &[(AZURE_KEY_ENV, AZURE_KEY_VALUE)],
    );
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}

#[cfg(feature = "databricks")]
#[test]
fn serve_starts_and_reports_ready_for_databricks() {
    let workspace = Workspace::new("databricks");
    let fake = fake_gcs::FakeGcs::start();
    let mut service = RunningServe::start(
        &workspace,
        "destination:\n  manifest: databricks\n  config:\n    host: https://dbc-1234.cloud.databricks.com\n    warehouse_id: abcdef0123456789\n    catalog: main\n    target_schema: analytics\n    staging_bucket: dbx-staging-bucket\n    staging_prefix: stage\n  secrets:\n    pat_secret: env:RUNNEL_SERVE_DBX_PAT\n",
        "output:\n  table_prefix: runnel\n  write_mode: overwrite\n",
        &[
            ("RUNNEL_CONTROL_BUCKET", "dbx-serve-control"),
            ("RUNNEL_GCS_LOOPBACK_ENDPOINT", &fake.endpoint()),
            ("RUNNEL_SERVE_DBX_PAT", "test-pat-value"),
        ],
    );
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}

#[cfg(feature = "postgres-destination")]
#[test]
fn serve_starts_for_postgres_connection() {
    let workspace = Workspace::new("postgres");
    let mut service = RunningServe::start(
        &workspace,
        "destination:\n  manifest: postgres\n  config:\n    host: 127.0.0.1\n    port: 1\n    database: runnel_test\n    username: runnel_test\n    ssl_mode: disable\n    target_schema: public\n  secrets:\n    password_secret: env:RUNNEL_SERVE_PG_PW\n",
        "output:\n  table_prefix: runnel\n  write_mode: overwrite\n",
        &[("RUNNEL_SERVE_PG_PW", "test-pw")],
    );
    let (status, body) = service.get("/healthz");
    assert_eq!(status, 200, "{body}");
}

#[cfg(feature = "mysql")]
#[test]
fn serve_starts_for_mysql_connection() {
    let workspace = Workspace::new("mysql");
    let mut service = RunningServe::start(
        &workspace,
        "destination:\n  manifest: mysql\n  config:\n    host: 127.0.0.1\n    port: 1\n    database: runnel_test\n    user: root\n    allow_plain_loopback: true\n  secrets:\n    password_secret: env:RUNNEL_SERVE_MYSQL_PW\n",
        "output:\n  table_prefix: runnel\n  write_mode: overwrite\n",
        &[("RUNNEL_SERVE_MYSQL_PW", "test-pw")],
    );
    let (status, body) = service.get("/healthz");
    assert_eq!(status, 200, "{body}");
}

#[cfg(feature = "mssql")]
#[test]
fn serve_starts_for_mssql_connection() {
    let workspace = Workspace::new("mssql");
    let mut service = RunningServe::start(
        &workspace,
        "destination:\n  manifest: mssql\n  config:\n    host: 127.0.0.1\n    port: 1\n    database: runnel_test\n    username: sa\n    ssl_mode: disable\n  secrets:\n    password_secret: env:RUNNEL_SERVE_MSSQL_PW\n",
        "output:\n  table_prefix: runnel\n  write_mode: overwrite\n",
        &[("RUNNEL_SERVE_MSSQL_PW", "test-pw")],
    );
    let (status, body) = service.get("/healthz");
    assert_eq!(status, 200, "{body}");
}

#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable postgres database on loopback"]
fn serve_reports_ready_for_live_postgres() {
    let workspace = Workspace::new("live-postgres");
    let port = std::env::var("RUNNEL_TEST_PG_PORT").expect("database port is set");
    let password = std::env::var("RUNNEL_TEST_PG_PASSWORD").expect("database password is set");
    let mut service = RunningServe::start(
        &workspace,
        &format!(
            "destination:\n  manifest: postgres\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: postgres\n    username: postgres\n    ssl_mode: disable\n  secrets:\n    password_secret: env:RUNNEL_TEST_PG_PASSWORD\n"
        ),
        "output:\n  table_prefix: runnel\n  write_mode: overwrite\n",
        &[("RUNNEL_TEST_PG_PASSWORD", &password)],
    );
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}

#[cfg(feature = "mysql")]
#[test]
#[ignore = "needs a disposable mysql database on loopback"]
fn serve_reports_ready_for_live_mysql() {
    let workspace = Workspace::new("live-mysql");
    let port = std::env::var("RUNNEL_TEST_MYSQL_PORT").expect("database port is set");
    let password = std::env::var("RUNNEL_TEST_MYSQL_PASSWORD").expect("database password is set");
    let mut service = RunningServe::start(
        &workspace,
        &format!(
            "destination:\n  manifest: mysql\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: runnel_test\n    user: root\n    allow_plain_loopback: true\n  secrets:\n    password_secret: env:RUNNEL_TEST_MYSQL_PASSWORD\n"
        ),
        "output:\n  table_prefix: runnel\n  write_mode: overwrite\n",
        &[("RUNNEL_TEST_MYSQL_PASSWORD", &password)],
    );
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}

#[cfg(feature = "mssql")]
#[test]
#[ignore = "needs a disposable mssql database on loopback"]
fn serve_reports_ready_for_live_mssql() {
    let workspace = Workspace::new("live-mssql");
    let port = std::env::var("RUNNEL_TEST_MSSQL_PORT").expect("database port is set");
    let password = std::env::var("RUNNEL_TEST_MSSQL_PASSWORD").expect("database password is set");
    let mut service = RunningServe::start(
        &workspace,
        &format!(
            "destination:\n  manifest: mssql\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: master\n    username: sa\n    ssl_mode: disable\n  secrets:\n    password_secret: env:RUNNEL_TEST_MSSQL_PASSWORD\n"
        ),
        "output:\n  table_prefix: runnel\n  write_mode: overwrite\n",
        &[("RUNNEL_TEST_MSSQL_PASSWORD", &password)],
    );
    let (status, body) = service.get("/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}
