//! Guard: no code of the repository picks a rustls crypto provider by accident.
//!
//! rustls chooses a provider by itself only while exactly one of its `aws-lc-rs` and `ring`
//! features is on. A dependency can switch the other one on (the Kafka client does), and then every
//! entry point that names no provider panics at its first call. The repository standardises on
//! aws-lc-rs, so each configuration and each certificate verifier is built with
//! `builder_with_provider`. Std only: the scan reads every `.rs` file of the repository, tests and
//! tools included, except this one.
use std::{
    fs,
    path::{Path, PathBuf},
};

/// The rustls entry points that look for a provider in the process or in the crate features.
const IMPLICIT_PROVIDER: [&str; 6] = [
    "ClientConfig::builder()",
    "ServerConfig::builder()",
    "ClientConfig::builder_with_protocol_versions(",
    "ServerConfig::builder_with_protocol_versions(",
    "WebPkiClientVerifier::builder(",
    "WebPkiServerVerifier::builder(",
];

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap_or_else(|e| panic!("read {}: {e}", dir.display())) {
        let path = entry.expect("directory entry").path();
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        if path.is_dir() {
            if !matches!(name, "target" | ".git" | "node_modules") {
                rust_files(&path, out);
            }
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

/// `line` of `source` for each use of an entry point that names no provider. A line that is only a
/// comment is not a use.
fn implicit_provider_hits(source: &str) -> Vec<usize> {
    source
        .lines()
        .enumerate()
        .filter(|(_, line)| !line.trim_start().starts_with("//"))
        .filter(|(_, line)| IMPLICIT_PROVIDER.iter().any(|entry| line.contains(entry)))
        .map(|(index, _)| index + 1)
        .collect()
}

#[test]
fn every_rustls_configuration_and_verifier_is_built_with_an_explicit_provider() {
    let root = fs::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .expect("repository root");
    let mut files = Vec::new();
    rust_files(&root, &mut files);
    assert!(
        files
            .iter()
            .any(|path| path.ends_with("common/http/src/lib.rs")),
        "the walk must reach common/http/src/lib.rs, found {} files",
        files.len()
    );
    let mut hits = Vec::new();
    for path in files {
        if path.ends_with("common/http/tests/explicit_tls_provider.rs") {
            continue;
        }
        let source =
            fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        let display = path.strip_prefix(&root).unwrap_or(&path).display();
        hits.extend(
            implicit_provider_hits(&source)
                .into_iter()
                .map(|line| format!("{display}:{line}")),
        );
    }
    assert!(
        hits.is_empty(),
        "rustls entry points that name no provider; use builder_with_provider with \
         rustls::crypto::aws_lc_rs::default_provider():\n{}",
        hits.join("\n")
    );
}

#[test]
fn the_scan_finds_an_implicit_entry_point_and_not_an_explicit_one() {
    let fixture = "fn a() { rustls::ClientConfig::builder(); }\n\
        fn b() { rustls::ServerConfig::builder_with_provider(p); }\n\
        // rustls::ServerConfig::builder()\n\
        fn c() { WebPkiClientVerifier::builder(roots); }\n\
        fn d() { WebPkiClientVerifier::builder_with_provider(roots, p); }\n";
    assert_eq!(implicit_provider_hits(fixture), vec![1, 4]);
}
