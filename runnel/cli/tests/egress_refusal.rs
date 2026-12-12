#![cfg(all(feature = "http", any(feature = "gcs", feature = "localfs")))]
//! The egress policy of the source client, seen from the CLI: a `dry-run` against a private or
//! metadata address is refused as `UnsafeRequest` unless the connection allows the host, and a
//! debug build reaches loopback addresses only when the strict hook is not set.

#[path = "support/legacy_args.rs"]
mod legacy_args;
#[path = "support/native.rs"]
mod native;
use std::{
    path::PathBuf,
    process::{Command, Output},
    time::{Duration, Instant},
};

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("runnel-egress-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn source(url_base: &str) -> String {
    format!(
        "type: DeclarativeSource
version: 0.1.0
check: {{type: CheckStream, stream_names: [items]}}
streams:
  - type: DeclarativeStream
    name: items
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: {url_base}
        path: items
        http_method: GET
        authenticator: {{type: NoAuth}}
      record_selector:
        type: RecordSelector
        extractor: {{type: DpathExtractor, field_path: []}}
    schema_loader:
      type: InlineSchemaLoader
      schema: {{type: object, properties: {{id: {{type: integer}}}}}}
"
    )
}

/// A connection, with `network.allow_hosts` written as the given YAML list when one is passed.
fn connection(allow_hosts: Option<&str>) -> String {
    let allow = allow_hosts
        .map(|hosts| format!("network:\n  allow_hosts: {hosts}\n"))
        .unwrap_or_default();
    format!("id: egress-refusal\n{allow}streams:\n  - name: items\n    sync_mode: full_refresh\n")
}

/// Runs `dry-run` against `url_base`. `strict_hook` sets `RUNNEL_TEST_EGRESS_STRICT`; without it
/// the variable is removed, so the run sees the build's own default.
fn dry_run(
    name: &str,
    url_base: &str,
    allow_hosts: Option<&str>,
    strict_hook: bool,
) -> (Output, Duration) {
    run_cli(
        name,
        url_base,
        allow_hosts,
        strict_hook,
        &["dry-run", "--json"],
    )
}

/// Runs the file-based `read` against `url_base`, with the strict hook set.
fn file_read(name: &str, url_base: &str, allow_hosts: Option<&str>) -> (Output, Duration) {
    run_cli(name, url_base, allow_hosts, true, &["read"])
}

/// Runs the command `args` with a source and a connection written from the arguments.
fn run_cli(
    name: &str,
    url_base: &str,
    allow_hosts: Option<&str>,
    strict_hook: bool,
    args: &[&str],
) -> (Output, Duration) {
    let workspace = Workspace::new(name);
    let dir = &workspace.0;
    std::fs::write(
        dir.join("source.yaml"),
        native::native_text(&source(url_base)),
    )
    .unwrap();
    std::fs::write(
        dir.join("connection.yaml"),
        format!("{}limits:\n  max_retries: 0\n", connection(allow_hosts)),
    )
    .unwrap();
    let mut expanded: Vec<String> = args.iter().map(|argument| (*argument).to_owned()).collect();
    expanded.extend([
        "--source".to_owned(),
        dir.join("source.yaml").to_string_lossy().into_owned(),
        "--connection".to_owned(),
        dir.join("connection.yaml").to_string_lossy().into_owned(),
    ]);
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command
        .args(legacy_args::expand(&expanded))
        .env_remove("RUNNEL_TEST_CA_CERT");
    if strict_hook {
        command.env("RUNNEL_TEST_EGRESS_STRICT", "1");
    } else {
        command.env_remove("RUNNEL_TEST_EGRESS_STRICT");
    }
    let start = Instant::now();
    let output = command.output().expect("run the Runnel CLI");
    (output, start.elapsed())
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn strict_hook_refuses_loopback_before_any_connection() {
    let (output, elapsed) = dry_run("strict-loopback", "https://127.0.0.1:1/", None, true);
    let text = rendered(&output);
    assert!(!output.status.success(), "{text}");
    assert!(text.contains("RNL-EXECUTION-UNSAFE-REQUEST"), "{text}");
    assert!(elapsed < Duration::from_secs(5), "took {elapsed:?}");
}

#[test]
fn an_allowed_loopback_host_reaches_the_network_and_fails_as_http() {
    let (output, _) = dry_run(
        "allowed-loopback",
        "https://127.0.0.1:1/",
        Some("[127.0.0.1]"),
        true,
    );
    let text = rendered(&output);
    assert!(!output.status.success(), "{text}");
    assert!(text.contains("RNL-SOURCE-HTTP"), "{text}");
    assert!(!text.contains("RNL-EXECUTION-UNSAFE-REQUEST"), "{text}");
}

#[cfg(debug_assertions)]
#[test]
fn a_debug_build_without_the_hook_reaches_loopback_and_fails_as_http() {
    let (output, _) = dry_run("permissive-loopback", "https://127.0.0.1:1/", None, false);
    let text = rendered(&output);
    assert!(!output.status.success(), "{text}");
    assert!(text.contains("RNL-SOURCE-HTTP"), "{text}");
    assert!(!text.contains("RNL-EXECUTION-UNSAFE-REQUEST"), "{text}");
}

#[test]
fn the_metadata_address_is_refused_even_when_loopback_is_allowed() {
    let (output, elapsed) = dry_run(
        "metadata",
        "https://169.254.169.254/",
        Some("[127.0.0.1]"),
        true,
    );
    let text = rendered(&output);
    assert!(!output.status.success(), "{text}");
    assert!(text.contains("RNL-EXECUTION-UNSAFE-REQUEST"), "{text}");
    assert!(elapsed < Duration::from_secs(5), "took {elapsed:?}");
}

#[test]
fn file_read_refuses_loopback_without_an_allow_list() {
    let (output, elapsed) = file_read("read-strict-loopback", "https://127.0.0.1:1/", None);
    let text = rendered(&output);
    assert!(!output.status.success(), "{text}");
    assert!(text.contains("RNL-EXECUTION-UNSAFE-REQUEST"), "{text}");
    assert!(elapsed < Duration::from_secs(5), "took {elapsed:?}");
}

#[test]
fn file_read_with_an_allowed_loopback_host_reaches_the_network_and_fails_as_http() {
    let (output, _) = file_read(
        "read-allowed-loopback",
        "https://127.0.0.1:1/",
        Some("[127.0.0.1]"),
    );
    let text = rendered(&output);
    assert!(!output.status.success(), "{text}");
    assert!(text.contains("RNL-SOURCE-HTTP"), "{text}");
    assert!(!text.contains("RNL-EXECUTION-UNSAFE-REQUEST"), "{text}");
}
