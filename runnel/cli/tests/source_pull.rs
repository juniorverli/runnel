//! `runnel source pull`: the newest and a pinned version, a version this binary does not support,
//! a file that does not match the index, an unknown id or version, a manifest already in the bundle
//! (`--replace`), and a server that cannot be reached. The binary reads a local HTTP fixture through
//! `RUNNEL_SOURCES_URL`; nothing leaves the machine.
#![cfg(feature = "http")]
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const OLD: &str = "api_version: runnel/v1\nkind: manifest\nid: items\nversion: 0.1.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
const NEW: &str = "api_version: runnel/v1\nkind: manifest\nid: items\nversion: 0.2.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
const LATER: &str = "api_version: runnel/v1\nkind: manifest\nid: items\nversion: 0.3.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
const PAIR: &str = "api_version: runnel/v1\nkind: manifest\nid: pairs\nversion: 0.1.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
const SIDECAR: &str = "descriptor bytes of the pair";

fn digest(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The release number of the binary under test, without a pre-release suffix.
fn running() -> String {
    env!("CARGO_PKG_VERSION")
        .split(['-', '+'])
        .next()
        .unwrap()
        .to_owned()
}

fn index() -> String {
    let entry = |version: &str, text: &str, min_runnel: &str| {
        json!({
            "version": version,
            "min_runnel": min_runnel,
            "date": "2026-12-18",
            "files": [{
                "path": format!("items/{version}/manifest.yaml"),
                "sha256": digest(text),
            }],
        })
    };
    json!({
        "schema_version": 1,
        "sources": {
            "items": {"versions": [
                entry("0.1.0", OLD, "0.1.0"),
                entry("0.2.0", NEW, &running()),
                entry("0.3.0", LATER, "99.0.0"),
            ]},
            "pairs": {"versions": [{
                "version": "0.1.0",
                "min_runnel": "0.1.0",
                "date": "2026-12-18",
                "files": [
                    {"path": "pairs/0.1.0/manifest.yaml", "sha256": digest(PAIR)},
                    {"path": "pairs/0.1.0/pairs.pb", "sha256": digest(SIDECAR)},
                ],
            }]},
        },
    })
    .to_string()
}

/// The answers of the mirror by path: status and body.
type Answers = Arc<Mutex<BTreeMap<String, (u16, Vec<u8>)>>>;

/// A loopback server that answers from a table of paths and counts the requests it saw.
struct Mirror {
    port: u16,
    answers: Answers,
    seen: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Mirror {
    fn start() -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind a loopback port");
        let port = server.server_addr().to_ip().expect("an address").port();
        let answers: Answers = Arc::default();
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (answers, seen, stop) = (answers.clone(), seen.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(25)) else {
                        continue;
                    };
                    let path = request.url().to_owned();
                    seen.lock().unwrap().push(path.clone());
                    let (status, body) = answers
                        .lock()
                        .unwrap()
                        .get(&path)
                        .cloned()
                        .unwrap_or((404, b"not found".to_vec()));
                    let _ = request
                        .respond(tiny_http::Response::from_data(body).with_status_code(status));
                }
            })
        };
        let mirror = Self {
            port,
            answers,
            seen,
            stop,
            thread: Some(thread),
        };
        mirror.put("/sources/index.json", 200, &index());
        for (version, text) in [("0.1.0", OLD), ("0.2.0", NEW), ("0.3.0", LATER)] {
            mirror.put(
                &format!("/sources/items/{version}/manifest.yaml"),
                200,
                text,
            );
        }
        mirror.put("/sources/pairs/0.1.0/manifest.yaml", 200, PAIR);
        mirror.put("/sources/pairs/0.1.0/pairs.pb", 200, SIDECAR);
        mirror
    }

    fn put(&self, path: &str, status: u16, body: &str) {
        self.answers
            .lock()
            .unwrap()
            .insert(path.to_owned(), (status, body.as_bytes().to_vec()));
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}/sources", self.port)
    }

    fn requests(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

impl Drop for Mirror {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A scratch bundle, removed on drop.
struct Bundle(PathBuf);

impl Bundle {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("runnel-pull-it-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn manifest(&self) -> PathBuf {
        self.0.join("manifests/items/manifest.yaml")
    }

    fn put(&self, relative: &str, text: &str) {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn pull(url: &str, bundle: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["source", "pull"])
        .args(args)
        .arg("--dir")
        .arg(bundle)
        .env("RUNNEL_SOURCES_URL", url)
        .env_remove("RUNNEL_CONFIG_DIR")
        .output()
        .expect("runnel binary runs")
}

fn out(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn err(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn refused_with(output: &Output, code: &str) {
    assert_eq!(output.status.code(), Some(2), "{}", err(output));
    assert!(err(output).contains(code), "{code} not in {}", err(output));
    assert!(out(output).is_empty(), "a refusal prints nothing on stdout");
}

#[test]
fn without_a_version_the_newest_supported_one_is_written_to_the_bundle() {
    let mirror = Mirror::start();
    let bundle = Bundle::new();
    let output = pull(&mirror.url(), &bundle.0, &["items"]);
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    assert_eq!(
        out(&output).trim(),
        "pulled items 0.2.0 into manifests/items/manifest.yaml"
    );
    assert_eq!(std::fs::read_to_string(bundle.manifest()).unwrap(), NEW);
    assert_eq!(
        mirror.requests(),
        ["/sources/index.json", "/sources/items/0.2.0/manifest.yaml"],
        "the newest version this binary supports is fetched, and no other"
    );
}

#[test]
fn a_pinned_version_is_written_and_json_reports_it() {
    let mirror = Mirror::start();
    let bundle = Bundle::new();
    let output = pull(&mirror.url(), &bundle.0, &["items@0.1.0"]);
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    assert_eq!(std::fs::read_to_string(bundle.manifest()).unwrap(), OLD);
    let json_output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args([
            "--json",
            "source",
            "pull",
            "items@0.2.0",
            "--replace",
            "--dir",
        ])
        .arg(&bundle.0)
        .env("RUNNEL_SOURCES_URL", mirror.url())
        .env_remove("RUNNEL_CONFIG_DIR")
        .output()
        .unwrap();
    assert_eq!(json_output.status.code(), Some(0), "{}", err(&json_output));
    let report: Value = serde_json::from_str(&out(&json_output)).unwrap();
    assert_eq!(
        report,
        json!({
            "schema_version": 1,
            "id": "items",
            "version": "0.2.0",
            "files": [{"path": "manifests/items/manifest.yaml", "sha256": digest(NEW)}],
            "replaced": true,
            "previous_version": "0.1.0",
            "unchanged": false,
        })
    );
}

#[test]
fn a_version_this_binary_does_not_support_is_refused_and_nothing_is_written() {
    let mirror = Mirror::start();
    let bundle = Bundle::new();
    let output = pull(&mirror.url(), &bundle.0, &["items@0.3.0"]);
    refused_with(&output, "RNL-SOURCE-PULL-VERSION-UNSUPPORTED");
    assert!(err(&output).contains("99.0.0"), "{}", err(&output));
    assert!(!bundle.0.join("manifests").exists());
    assert_eq!(
        mirror.requests(),
        ["/sources/index.json"],
        "the manifest is not even downloaded"
    );
}

#[test]
fn a_file_that_does_not_match_the_index_is_never_written() {
    let mirror = Mirror::start();
    mirror.put(
        "/sources/items/0.2.0/manifest.yaml",
        200,
        &format!("{NEW}# changed after it was published\n"),
    );
    let bundle = Bundle::new();
    let output = pull(&mirror.url(), &bundle.0, &["items"]);
    refused_with(&output, "RNL-SOURCE-PULL-HASH-MISMATCH");
    assert!(!bundle.0.join("manifests").exists());
    let entries: Vec<_> = std::fs::read_dir(&bundle.0).unwrap().collect();
    assert!(entries.is_empty(), "the bundle is untouched");
}

#[test]
fn a_manifest_that_does_not_load_in_this_binary_leaves_the_bundle_as_it_was() {
    let mirror = Mirror::start();
    // The file matches the index, and carries a stream field this release does not know.
    let unreadable = format!("{NEW}    a_field_of_a_later_release: true\n");
    mirror.put(
        "/sources/index.json",
        200,
        &index().replace(&digest(NEW), &digest(&unreadable)),
    );
    mirror.put("/sources/items/0.2.0/manifest.yaml", 200, &unreadable);
    let bundle = Bundle::new();
    bundle.put("manifests/items/manifest.yaml", OLD);
    let output = pull(&mirror.url(), &bundle.0, &["items", "--replace"]);
    refused_with(&output, "RNL-SOURCE-PULL-MANIFEST-INVALID");
    assert!(
        err(&output).contains("RNL-MANIFEST-INVALID"),
        "{}",
        err(&output)
    );
    assert!(err(&output).contains("unchanged"), "{}", err(&output));
    assert_eq!(std::fs::read_to_string(bundle.manifest()).unwrap(), OLD);
    let folder: Vec<_> = std::fs::read_dir(bundle.0.join("manifests/items"))
        .unwrap()
        .collect();
    assert_eq!(folder.len(), 1, "no temporary file stays");

    let empty = Bundle::new();
    refused_with(
        &pull(&mirror.url(), &empty.0, &["items"]),
        "RNL-SOURCE-PULL-MANIFEST-INVALID",
    );
    assert!(!empty.0.join("manifests").exists());
}

#[test]
fn an_unknown_id_and_an_unknown_version_are_refused_with_their_own_codes() {
    let mirror = Mirror::start();
    let bundle = Bundle::new();
    refused_with(
        &pull(&mirror.url(), &bundle.0, &["nothing"]),
        "RNL-SOURCE-PULL-ID-UNKNOWN",
    );
    let unknown = pull(&mirror.url(), &bundle.0, &["items@9.9.9"]);
    refused_with(&unknown, "RNL-SOURCE-PULL-VERSION-UNKNOWN");
    assert!(
        err(&unknown).contains("0.1.0, 0.2.0, 0.3.0"),
        "{}",
        err(&unknown)
    );
    refused_with(
        &pull(&mirror.url(), &bundle.0, &["items@latest"]),
        "RNL-SOURCE-PULL-ARGUMENT-INVALID",
    );
    assert!(!bundle.0.join("manifests").exists());
}

#[test]
fn a_manifest_in_the_bundle_is_replaced_only_with_replace_and_other_files_stay() {
    let mirror = Mirror::start();
    let bundle = Bundle::new();
    bundle.put("manifests/items/manifest.yaml", OLD);
    bundle.put("pipelines/p/pipeline.yaml", "kept pipeline\n");
    bundle.put("state/p/cursor.json", "{\"cursor\": 41}\n");
    let refused = pull(&mirror.url(), &bundle.0, &["items"]);
    refused_with(&refused, "RNL-SOURCE-PULL-REPLACE-REQUIRED");
    assert!(err(&refused).contains("version 0.1.0"), "{}", err(&refused));
    assert!(err(&refused).contains("pulling 0.2.0"), "{}", err(&refused));
    assert!(err(&refused).contains("--replace"), "{}", err(&refused));
    assert_eq!(std::fs::read_to_string(bundle.manifest()).unwrap(), OLD);

    let replaced = pull(&mirror.url(), &bundle.0, &["items", "--replace"]);
    assert_eq!(replaced.status.code(), Some(0), "{}", err(&replaced));
    assert_eq!(
        out(&replaced).trim(),
        "replaced items 0.1.0 with 0.2.0 in manifests/items/manifest.yaml"
    );
    assert_eq!(std::fs::read_to_string(bundle.manifest()).unwrap(), NEW);
    assert_eq!(
        std::fs::read_to_string(bundle.0.join("pipelines/p/pipeline.yaml")).unwrap(),
        "kept pipeline\n"
    );
    assert_eq!(
        std::fs::read_to_string(bundle.0.join("state/p/cursor.json")).unwrap(),
        "{\"cursor\": 41}\n",
        "stored state is not touched"
    );

    let again = pull(&mirror.url(), &bundle.0, &["items"]);
    assert_eq!(again.status.code(), Some(0), "{}", err(&again));
    assert!(
        out(&again).contains("nothing was written"),
        "{}",
        out(&again)
    );
}

#[test]
fn a_server_that_cannot_be_reached_and_one_that_answers_an_error_have_their_own_codes() {
    let bundle = Bundle::new();
    // A port nobody listens on: bind, note the port and close.
    let closed = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let offline = pull(
        &format!("http://127.0.0.1:{closed}/sources"),
        &bundle.0,
        &["items"],
    );
    refused_with(&offline, "RNL-SOURCE-PULL-OFFLINE");
    assert!(
        err(&offline).contains("RUNNEL_SOURCES_URL"),
        "{}",
        err(&offline)
    );

    let mirror = Mirror::start();
    mirror.put("/sources/index.json", 503, "busy");
    refused_with(
        &pull(&mirror.url(), &bundle.0, &["items"]),
        "RNL-SOURCE-PULL-HTTP-STATUS",
    );
    mirror.put("/sources/index.json", 200, "<html>not an index</html>");
    refused_with(
        &pull(&mirror.url(), &bundle.0, &["items"]),
        "RNL-SOURCE-PULL-INDEX-INVALID",
    );
    assert!(!bundle.0.join("manifests").exists());
}

#[test]
fn plain_http_is_refused_for_a_mirror_that_is_not_on_this_machine() {
    let bundle = Bundle::new();
    refused_with(
        &pull(
            "http://mirror.example.invalid/sources",
            &bundle.0,
            &["items"],
        ),
        "RNL-SOURCE-PULL-OFFLINE",
    );
}

#[test]
fn a_failed_pull_writes_one_event_that_names_no_address() {
    let mirror = Mirror::start();
    let bundle = Bundle::new();
    let output = pull(&mirror.url(), &bundle.0, &["nothing@1.2.3"]);
    refused_with(&output, "RNL-SOURCE-PULL-ID-UNKNOWN");
    let text = err(&output);
    let events: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("runnel_source_pull_failed"))
        .collect();
    assert_eq!(events.len(), 1, "{text}");
    assert!(
        events[0].contains("RNL-SOURCE-PULL-ID-UNKNOWN"),
        "{}",
        events[0]
    );
    assert!(!events[0].contains("127.0.0.1"), "{}", events[0]);
}

#[test]
fn a_version_with_a_sidecar_writes_both_files_and_a_bad_sidecar_writes_none() {
    let mirror = Mirror::start();
    mirror.put("/sources/pairs/0.1.0/pairs.pb", 200, "not the descriptor");
    let bundle = Bundle::new();
    let refused = pull(&mirror.url(), &bundle.0, &["pairs"]);
    refused_with(&refused, "RNL-SOURCE-PULL-HASH-MISMATCH");
    assert!(err(&refused).contains("pairs.pb"), "{}", err(&refused));
    assert!(
        !bundle.0.join("manifests").exists(),
        "not even the manifest"
    );

    mirror.put("/sources/pairs/0.1.0/pairs.pb", 200, SIDECAR);
    let pulled = pull(&mirror.url(), &bundle.0, &["pairs"]);
    assert_eq!(pulled.status.code(), Some(0), "{}", err(&pulled));
    assert_eq!(
        out(&pulled).trim(),
        "pulled pairs 0.1.0 into manifests/pairs/manifest.yaml with pairs.pb"
    );
    assert_eq!(
        std::fs::read_to_string(bundle.0.join("manifests/pairs/manifest.yaml")).unwrap(),
        PAIR
    );
    assert_eq!(
        std::fs::read_to_string(bundle.0.join("manifests/pairs/pairs.pb")).unwrap(),
        SIDECAR
    );
}
