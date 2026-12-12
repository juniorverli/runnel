//! Guard: every production reqwest client is built by `runnel_http::hardened_*`.
//!
//! Std only. It scans product, common, source and destination sources and fails on any bare client builder outside
//! `common/http/src/hardened.rs`. Files under a `tests/` directory, files named `tests.rs` or
//! `*_tests.rs`, and the text after a column-0 `#[cfg(test)]` line are not production code.
use std::{
    fs,
    path::{Path, PathBuf},
};

const BARE_BUILDERS: [&str; 4] = [
    "Client::builder(",
    "ClientBuilder::new(",
    "reqwest::Client::new(",
    "reqwest::blocking::Client::new(",
];
const HARDENED_FILE: &str = "common/http/src/hardened.rs";

/// `(path relative to the repository, absolute path)` for every `.rs` file under product, common, source and destination crates.
fn production_sources() -> Vec<(String, PathBuf)> {
    let crates = fs::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .expect("crates directory");
    let mut sources = Vec::new();
    for area in ["runnel", "transform", "common", "sources", "destinations"] {
        for entry in fs::read_dir(crates.join(area)).expect("read crate area") {
            let src = entry.expect("crate entry").path().join("src");
            if !src.is_dir() {
                continue;
            }
            let mut files = Vec::new();
            rust_files(&src, &mut files);
            for path in files {
                if is_test_file(&path, &src) {
                    continue;
                }
                let display = path
                    .strip_prefix(&crates)
                    .expect("file under crates")
                    .to_string_lossy()
                    .replace('\\', "/");
                sources.push((display, path));
            }
        }
    }
    sources.sort();
    sources
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap_or_else(|e| panic!("read {}: {e}", dir.display())) {
        let path = entry.expect("directory entry").path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

fn is_test_file(path: &Path, src: &Path) -> bool {
    let relative = path.strip_prefix(src).expect("file under src");
    let under_tests_dir = relative
        .parent()
        .into_iter()
        .flat_map(Path::components)
        .any(|component| component.as_os_str() == "tests");
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    under_tests_dir || name == "tests.rs" || name.ends_with("_tests.rs")
}

/// `file:line` for each production line of `source` that names a bare client builder.
fn bare_builder_hits(display: &str, source: &str) -> Vec<String> {
    source
        .lines()
        .take_while(|line| !line.starts_with("#[cfg(test)]"))
        .enumerate()
        .filter(|(_, line)| BARE_BUILDERS.iter().any(|pattern| line.contains(pattern)))
        .map(|(index, _)| format!("{display}:{}", index + 1))
        .collect()
}

#[test]
fn production_clients_are_built_only_by_the_hardened_builder() {
    let sources = production_sources();
    assert!(
        sources
            .iter()
            .any(|(display, _)| display == "common/http/src/lib.rs"),
        "the walk must reach common/http/src/lib.rs, found {} files",
        sources.len()
    );
    let mut hits = Vec::new();
    for (display, path) in sources {
        if display == HARDENED_FILE {
            continue;
        }
        let source = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {display}: {e}"));
        hits.extend(bare_builder_hits(&display, &source));
    }
    assert!(
        hits.is_empty(),
        "bare reqwest client builders outside {HARDENED_FILE}; build them with \
         runnel_http::hardened_blocking_client or hardened_blocking_builder:\n{}",
        hits.join("\n")
    );
}

#[test]
fn the_scan_finds_a_bare_builder_in_a_string_literal() {
    let fixture = r#"fn build() -> reqwest::blocking::ClientBuilder {
    reqwest::blocking::Client::builder()
}
#[cfg(test)]
fn probe() { let _ = reqwest::blocking::Client::builder(); }
"#;
    let hits = bare_builder_hits("fixture.rs", fixture);
    assert_eq!(hits, vec!["fixture.rs:2".to_owned()]);
}

/// APIs that turn a certificate or host-name check off. No production code may name one: the
/// `insecure_http_hosts` and `extra_ca_file` settings add a scheme and trust roots, and nothing
/// else weakens TLS.
const VERIFICATION_OFF: [&str; 6] = [
    "danger_accept_invalid_certs",
    "danger_accept_invalid_hostnames",
    "tls_danger_accept",
    "with_custom_certificate_verifier",
    "ServerCertVerifier",
    ".dangerous()",
];

/// The one file that installs a certificate verifier through rustls' `dangerous()` hatch, which
/// is the only way to give rustls a verifier of its own. The verifier it installs is
/// `rustls_platform_verifier::Verifier`: the platform's own certificate and host-name check.
const PLATFORM_VERIFIER_FILE: &str = "adapters/postgres/src/connect.rs";

#[test]
fn no_production_code_can_turn_certificate_verification_off() {
    let mut hits = Vec::new();
    for (display, path) in production_sources() {
        if display == PLATFORM_VERIFIER_FILE {
            let source = fs::read_to_string(&path).expect("the PostgreSQL adapter source");
            assert!(
                source.contains("rustls_platform_verifier::Verifier::new"),
                "the allowance is for the platform verifier only"
            );
            continue;
        }
        let source = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {display}: {e}"));
        for (index, line) in source
            .lines()
            .take_while(|line| !line.starts_with("#[cfg(test)]"))
            .enumerate()
        {
            if VERIFICATION_OFF
                .iter()
                .any(|pattern| line.contains(pattern))
            {
                hits.push(format!("{display}:{}", index + 1));
            }
        }
    }
    assert!(
        hits.is_empty(),
        "an API that disables certificate verification is named in production code:\n{}",
        hits.join("\n")
    );
}

/// The files allowed to hand an `insecure_http_hosts` list to a client: the client's own crate
/// and the one composition function that builds the source client. Destination and control-store
/// clients (object storage, BigQuery, Pub/Sub, the Iceberg REST catalog, the secret store) are
/// built elsewhere and stay HTTPS-only.
const INSECURE_LIST_OWNERS: [&str; 3] = [
    "common/http/src/client_policy.rs",
    "common/http/src/lib.rs",
    "runnel/cli/src/commands/mod.rs",
];

#[test]
fn an_insecure_host_list_reaches_only_the_source_client() {
    let mut users = Vec::new();
    for (display, path) in production_sources() {
        let source = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {display}: {e}"));
        // The whole file, not only the text before `#[cfg(test)]`: the composition root declares
        // its test module before the function that builds the client.
        let production = &source;
        if production.contains("ClientSettings") {
            users.push(display);
        }
    }
    let stray: Vec<&String> = users
        .iter()
        .filter(|display| !INSECURE_LIST_OWNERS.contains(&display.as_str()))
        .collect();
    assert!(
        stray.is_empty(),
        "only the source client may take an insecure host list: {stray:?}"
    );
    assert!(
        users
            .iter()
            .any(|display| display == "runnel/cli/src/commands/mod.rs"),
        "the composition root must be where the source client is given its list: {users:?}"
    );
}
