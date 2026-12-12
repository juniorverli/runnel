#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#![cfg(feature = "http")]

#[path = "support/legacy_args.rs"]
mod legacy_args;
#[path = "support/native.rs"]
mod native;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::thread;
use std::time::Duration;

struct TestRequest {
    target: String,
    host: String,
}

impl TestRequest {
    fn url(&self) -> &str {
        &self.target
    }

    fn host_header(&self) -> &str {
        &self.host
    }
}

fn runnel(args: &[&str]) -> Command {
    let args: Vec<String> = args.iter().map(|argument| (*argument).to_owned()).collect();
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command.args(legacy_args::expand(&args));
    command
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "runnel-manifest-bootstrap-{label}-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct MockServer {
    addr: String,
    hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(&TestRequest) -> (u16, Vec<(&'static str, String)>, String) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let hits_bg = Arc::clone(&hits);
        let stop_bg = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let mut buf = [0u8; 8192];
                        let n = stream.read(&mut buf).unwrap_or(0);
                        let raw = String::from_utf8_lossy(&buf[..n]);
                        let mut lines = raw.lines();
                        let request_line = lines.next().unwrap_or("");
                        let target = request_line
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or("/")
                            .to_owned();
                        let host = lines
                            .find_map(|line| {
                                let (name, val) = line.split_once(':')?;
                                name.trim()
                                    .eq_ignore_ascii_case("host")
                                    .then(|| val.trim().to_owned())
                            })
                            .unwrap_or_else(|| "127.0.0.1".to_owned());
                        hits_bg.fetch_add(1, Ordering::Relaxed);
                        let req = TestRequest { target, host };
                        let (status, headers, body) = handler(&req);
                        let reason = if status == 200 { "OK" } else { "Error" };
                        let mut response = format!(
                            "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                            body.len()
                        );
                        for (name, val) in headers {
                            response.push_str(&format!("{name}: {val}\r\n"));
                        }
                        response.push_str("\r\n");
                        response.push_str(&body);
                        let _ = stream.write_all(response.as_bytes());
                        let _ = stream.flush();
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(15));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            addr,
            hits,
            stop,
            handle: Some(handle),
        }
    }

    fn hit_count(&self) -> usize {
        self.hits.load(Ordering::Relaxed)
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn write_source_and_connection(
    dir: &Path,
    base_url: &str,
    method: &str,
    stream_path: &str,
    paginator: Option<serde_json::Value>,
) -> (PathBuf, PathBuf, PathBuf) {
    let source_path = dir.join("manifest.yaml");
    let conn_path = dir.join("connection.yaml");
    let dest_path = dir.join("destination.yaml");

    let mut retriever = serde_json::json!({
        "type": "SimpleRetriever",
        "requester": {
            "type": "HttpRequester",
            "url_base": base_url,
            "path": stream_path,
            "http_method": method
        },
        "record_selector": {
            "type": "RecordSelector",
            "extractor": {
                "type": "DpathExtractor",
                "field_path": ["data"]
            }
        }
    });
    if let Some(p) = paginator {
        retriever["paginator"] = p;
    }

    let source_doc = serde_json::json!({
        "version": "7.45.0",
        "type": "DeclarativeSource",
        "check": {
            "type": "CheckStream",
            "stream_names": ["items"]
        },
        "streams": [{
            "type": "DeclarativeStream",
            "name": "items",
            "retriever": retriever,
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "type": "object",
                    "properties": {},
                    "additionalProperties": true
                }
            }
        }]
    });
    let source_yaml = serde_saphyr::to_string(&source_doc).unwrap();

    let conn_doc = serde_json::json!({
        "id": "demo-conn",
        "network": {"insecure_http_hosts": ["127.0.0.1"]},
        "streams": [{
            "name": "items",
            "sync_mode": "full_refresh"
        }]
    });
    let conn_yaml = serde_saphyr::to_string(&conn_doc).unwrap();

    let dest_doc = serde_json::json!({
        "type": "local",
        "path": dir.join("out").to_string_lossy(),
        "format": "parquet",
        "write_mode": "overwrite",
        "schema": {
            "type": "object",
            "properties": {},
            "additionalProperties": true
        }
    });
    let dest_yaml = serde_saphyr::to_string(&dest_doc).unwrap();

    std::fs::write(&source_path, native::native_text(&source_yaml)).unwrap();
    std::fs::write(&conn_path, conn_yaml).unwrap();
    std::fs::write(&dest_path, dest_yaml).unwrap();
    (source_path, conn_path, dest_path)
}

fn assert_validate_passes(source: &Path, conn: &Path, dest: &Path) {
    // The probe only requires HTTP; validating the generated connection also needs its sink.
    if !cfg!(feature = "localfs") {
        return;
    }
    let out = runnel(&[
        "validate",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--destination",
        dest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "runnel validate failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn infer_schema_merges_types_nullability_dates_nested_and_omits_values() {
    let secret_canary = "canary-value-never-leak-98765";
    let server = MockServer::start(move |_req| {
        let body = serde_json::json!({
            "data": [
                {
                    "id": 1,
                    "amount": 10,
                    "created_at": "2026-11-25T10:00:00Z",
                    "issued_on": "2026-11-25",
                    "active": true,
                    "meta": { "code": "A1" },
                    "tags": ["alpha"],
                    "note": secret_canary
                },
                {
                    "id": 2,
                    "amount": 12.5,
                    "created_at": "2026-11-25T11:30:00+00:00",
                    "issued_on": "2026-11-26",
                    "active": null,
                    "meta": { "code": "B2", "extra": 42 },
                    "tags": ["beta"]
                }
            ]
        })
        .to_string();
        (200, vec![], body)
    });

    let dir = temp_dir("infer-merge");
    let (source, conn, dest) =
        write_source_and_connection(&dir, &server.addr, "GET", "/items", None);
    let out_manifest = dir.join("inferred.yaml");

    let out = runnel(&[
        "manifest",
        "infer-schema",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--output",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let written = std::fs::read_to_string(&out_manifest).unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !written.contains(secret_canary),
        "sample value leaked into manifest"
    );
    assert!(
        !stdout.contains(secret_canary),
        "sample value leaked into stdout"
    );
    assert!(
        !stderr.contains(secret_canary),
        "sample value leaked into stderr"
    );

    let doc: serde_json::Value = serde_saphyr::from_str(&written).unwrap();
    let props = &doc["streams"][0]["schema"]["properties"];
    assert_eq!(props["id"]["type"], serde_json::json!("integer"));
    assert_eq!(props["amount"]["type"], serde_json::json!("number"));
    assert_eq!(props["created_at"]["type"], serde_json::json!("string"));
    assert_eq!(
        props["created_at"]["format"],
        serde_json::json!("date-time")
    );
    assert_eq!(props["issued_on"]["type"], serde_json::json!("string"));
    assert_eq!(props["issued_on"]["format"], serde_json::json!("date"));
    assert_eq!(
        props["active"]["type"],
        serde_json::json!(["boolean", "null"])
    );
    assert_eq!(props["note"]["type"], serde_json::json!(["string", "null"]));
    assert_eq!(props["tags"]["type"], serde_json::json!("array"));
    assert_eq!(props["tags"]["items"]["type"], serde_json::json!("string"));
    assert_eq!(
        props["meta"]["properties"]["extra"]["type"],
        serde_json::json!(["integer", "null"])
    );

    assert_validate_passes(&out_manifest, &conn, &dest);
}

/// A native manifest of two streams called `items`, one per namespace, and a connection that
/// selects `selected` of them (a connection reads one stream at a time here). A third stream, `ping`, comes first and has a name of its own: the check of a
/// source names a stream by its name alone, so it needs one that no other stream shares.
fn write_two_namespaces(dir: &Path, base_url: &str, selected: &[&str]) -> (PathBuf, PathBuf) {
    let stream = |namespace: &str| {
        serde_json::json!({
            "name": "items", "namespace": namespace, "path": namespace,
            "records_path": ["data"],
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        })
    };
    let source = dir.join("manifest.yaml");
    let manifest = serde_json::json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "two-namespaces",
        "version": "0.1.0", "base_url": format!("{base_url}/"),
        "streams": [
            {"name": "ping", "path": "ping", "records_path": ["data"],
             "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}},
            stream("north"), stream("south")
        ]
    });
    std::fs::write(&source, serde_saphyr::to_string(&manifest).unwrap()).unwrap();
    let select = |namespace: &str| {
        serde_json::json!({
            "name": "items", "namespace": namespace, "raw_name": format!("items_{namespace}"),
            "sync_mode": "full_refresh"
        })
    };
    let conn = dir.join("connection.yaml");
    let connection = serde_json::json!({
        "id": "demo-conn",
        "network": {"insecure_http_hosts": ["127.0.0.1"]},
        "streams": selected.iter().map(|namespace| select(namespace)).collect::<Vec<_>>()
    });
    std::fs::write(&conn, serde_saphyr::to_string(&connection).unwrap()).unwrap();
    (source, conn)
}

#[test]
fn infer_schema_keeps_two_streams_of_one_name_in_different_namespaces_apart() {
    let server = MockServer::start(move |req| {
        let body = if req.url().starts_with("/north") {
            serde_json::json!({"data": [{"id": 1, "north_only": "a"}]})
        } else {
            serde_json::json!({"data": [{"id": 2, "south_only": true}]}) // never sampled
        };
        (200, vec![], body.to_string())
    });
    let dir = temp_dir("infer-namespaces");
    // Only the north stream is sampled; the south stream of the same name must stay as it was.
    let (source, conn) = write_two_namespaces(&dir, &server.addr, &["north"]);
    let output = dir.join("inferred.yaml");
    let out = runnel(&[
        "manifest",
        "infer-schema",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--output",
        output.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&output).unwrap()).unwrap();
    let properties = |index: usize| -> Vec<String> {
        doc["streams"][index]["schema"]["properties"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    };
    assert_eq!(properties(1), ["id", "north_only"]);
    assert_eq!(
        properties(2),
        ["id"],
        "the south stream keeps its own schema"
    );
}

#[test]
fn detect_pagination_needs_the_namespace_when_two_streams_share_a_name() {
    let server = MockServer::start(|req| {
        let host = req.host_header();
        let link = format!("<http://{host}{}?cursor=abc>; rel=\"next\"", req.url());
        (
            200,
            vec![("Link", link)],
            serde_json::json!({ "data": [{ "id": 1 }] }).to_string(),
        )
    });
    let dir = temp_dir("detect-namespaces");
    let (source, conn) = write_two_namespaces(&dir, &server.addr, &["north", "south"]);
    let detect = |stream: &str, output: &Path| {
        runnel(&[
            "manifest",
            "detect-pagination",
            "--source",
            source.to_str().unwrap(),
            "--connection",
            conn.to_str().unwrap(),
            "--stream",
            stream,
            "--output",
            output.to_str().unwrap(),
        ])
        .output()
        .unwrap()
    };
    let refused = detect("items", &dir.join("refused.yaml"));
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("RNL-MANIFEST-STREAM-AMBIGUOUS"),
        "stderr: {}",
        String::from_utf8_lossy(&refused.stderr)
    );
    assert_eq!(server.hit_count(), 0, "no request before the refusal");
    let output = dir.join("south.yaml");
    let out = detect("south/items", &output);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&output).unwrap()).unwrap();
    assert!(doc["streams"][1].get("pagination").is_none());
    assert!(doc["streams"][2].get("pagination").is_some());
}

#[cfg(feature = "airbyte-import")]
#[test]
fn infer_schema_respects_max_records_and_rejects_excessive_caps() {
    let server = MockServer::start(move |req| {
        let page = if req.url().contains("page=2") { 2 } else { 1 };
        let body = if page == 1 {
            serde_json::json!({
                "data": [{ "id": 1 }, { "id": 2 }],
                "next": "2"
            })
        } else {
            serde_json::json!({
                "data": [{ "id": 3, "page2_only": "x" }]
            })
        };
        (200, vec![], body.to_string())
    });

    let dir = temp_dir("infer-bounds");
    let paginator = serde_json::json!({
        "type": "DefaultPaginator",
        "pagination_strategy": {
            "type": "CursorPagination",
            "cursor_value": "{{ response.get('next', '') }}",
            "stop_condition": "{{ not response.get('next') }}"
        },
        "page_token_option": {
            "type": "RequestOption",
            "inject_into": "request_parameter",
            "field_name": "page"
        }
    });
    let (source, conn, _) =
        write_source_and_connection(&dir, &server.addr, "GET", "/items", Some(paginator));

    let bounded = runnel(&[
        "manifest",
        "infer-schema",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--max-pages",
        "1",
        "--max-records",
        "2",
    ])
    .output()
    .unwrap();
    assert!(
        bounded.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&bounded.stderr)
    );
    assert_eq!(server.hit_count(), 1);
    let stdout = String::from_utf8_lossy(&bounded.stdout);
    assert!(!stdout.contains("page2_only"));

    let bad_pages = runnel(&[
        "manifest",
        "infer-schema",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--max-pages",
        "11",
    ])
    .output()
    .unwrap();
    assert!(!bad_pages.status.success());
    assert_eq!(bad_pages.status.code(), Some(2));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn detect_pagination_refuses_post_stream_before_any_request() {
    let server = MockServer::start(|_| (200, vec![], "{\"data\": []}".to_owned()));
    let dir = temp_dir("detect-post");
    let (source, conn, _) = write_source_and_connection(&dir, &server.addr, "POST", "/items", None);

    let out = runnel(&[
        "manifest",
        "detect-pagination",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--stream",
        "items",
    ])
    .output()
    .unwrap();
    assert!(!out.status.success());
    assert_eq!(out.status.code(), Some(2));
    assert_eq!(
        server.hit_count(),
        0,
        "GET-only guard must refuse POST before any HTTP request"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("RNL-MANIFEST-DETECT-GET-ONLY"));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn detect_pagination_link_header_next() {
    let server = MockServer::start(|req| {
        let host = req.host_header();
        let link = format!("<http://{host}/items?cursor=abc>; rel=\"next\"");
        (
            200,
            vec![("Link", link)],
            serde_json::json!({ "data": [{ "id": 1 }] }).to_string(),
        )
    });

    let dir = temp_dir("detect-link");
    let (source, conn, dest) =
        write_source_and_connection(&dir, &server.addr, "GET", "/items", None);
    let out_manifest = dir.join("out.yaml");
    let out = runnel(&[
        "manifest",
        "detect-pagination",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--output",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    let paginator = &doc["streams"][0]["pagination"];
    assert_eq!(paginator["type"], "link_header");
    assert_validate_passes(&out_manifest, &conn, &dest);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn detect_pagination_body_next_url() {
    let server = MockServer::start(|_| {
        (
            200,
            vec![],
            serde_json::json!({
                "data": [{ "id": 1 }],
                "links": { "next": "/items?page=2" }
            })
            .to_string(),
        )
    });
    let dir = temp_dir("detect-next-url");
    let (source, conn, dest) =
        write_source_and_connection(&dir, &server.addr, "GET", "/items", None);
    let out_manifest = dir.join("out.yaml");
    let out = runnel(&[
        "manifest",
        "detect-pagination",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--output",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    let paginator = &doc["streams"][0]["pagination"];
    assert_eq!(paginator["type"], "next_url");
    assert_validate_passes(&out_manifest, &conn, &dest);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn detect_pagination_cursor_token() {
    let server = MockServer::start(|req| {
        if req.url().contains("cursor=tok_2") {
            (
                200,
                vec![],
                serde_json::json!({ "data": [{ "id": 2 }] }).to_string(),
            )
        } else {
            (
                200,
                vec![],
                serde_json::json!({ "data": [{ "id": 1 }], "next_cursor": "tok_2" }).to_string(),
            )
        }
    });
    let dir = temp_dir("detect-cursor");
    let (source, conn, dest) =
        write_source_and_connection(&dir, &server.addr, "GET", "/items", None);
    let out_manifest = dir.join("out.yaml");
    let out = runnel(&[
        "manifest",
        "detect-pagination",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--output",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(server.hit_count(), 2);
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    let paginator = &doc["streams"][0]["pagination"];
    assert_eq!(paginator["type"], "cursor");
    assert_eq!(paginator["param"], "cursor");
    assert_validate_passes(&out_manifest, &conn, &dest);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn detect_pagination_offset_limit() {
    let server = MockServer::start(|_| {
        (
            200,
            vec![],
            serde_json::json!({
                "data": [{ "id": 1 }, { "id": 2 }],
                "offset": 0,
                "limit": 2,
                "total": 10
            })
            .to_string(),
        )
    });
    let dir = temp_dir("detect-offset");
    let (source, conn, dest) =
        write_source_and_connection(&dir, &server.addr, "GET", "/items", None);
    let out_manifest = dir.join("out.yaml");
    let out = runnel(&[
        "manifest",
        "detect-pagination",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--output",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    let paginator = &doc["streams"][0]["pagination"];
    assert_eq!(paginator["type"], "offset");
    assert_eq!(paginator["page_size"], 2);
    assert_eq!(paginator["offset_param"], "offset");
    assert_eq!(paginator["limit_param"], "limit");
    assert_validate_passes(&out_manifest, &conn, &dest);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn detect_pagination_page_increment() {
    let server = MockServer::start(|_| {
        (
            200,
            vec![],
            serde_json::json!({
                "data": [{ "id": 1 }],
                "page": 1,
                "total_pages": 5,
                "per_page": 25
            })
            .to_string(),
        )
    });
    let dir = temp_dir("detect-page");
    let (source, conn, dest) =
        write_source_and_connection(&dir, &server.addr, "GET", "/items", None);
    let out_manifest = dir.join("out.yaml");
    let out = runnel(&[
        "manifest",
        "detect-pagination",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--output",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    let paginator = &doc["streams"][0]["pagination"];
    assert_eq!(paginator["type"], "page_number");
    assert_eq!(paginator["page_size"], 25);
    assert_eq!(paginator["start_page"], 1);
    assert_eq!(paginator["page_param"], "page");
    assert_validate_passes(&out_manifest, &conn, &dest);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn detect_pagination_unknown_envelope_writes_gap_without_guessing() {
    let server = MockServer::start(|_| {
        (
            200,
            vec![],
            serde_json::json!({ "data": [{ "id": 1 }] }).to_string(),
        )
    });
    let dir = temp_dir("detect-gap");
    let (source, conn, dest) =
        write_source_and_connection(&dir, &server.addr, "GET", "/items", None);
    let out_manifest = dir.join("out.yaml");
    let out = runnel(&[
        "manifest",
        "detect-pagination",
        "--source",
        source.to_str().unwrap(),
        "--connection",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--output",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = std::fs::read_to_string(&out_manifest).unwrap();
    assert!(text.starts_with("# GAP: pagination for stream 'items' was not detected"));
    let doc: serde_json::Value = serde_saphyr::from_str(&text).unwrap();
    assert!(doc["streams"][0].get("pagination").is_none());
    assert_validate_passes(&out_manifest, &conn, &dest);
}
