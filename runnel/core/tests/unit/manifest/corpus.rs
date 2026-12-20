//! The manifests the repository keeps must keep loading.
//!
//! A manifest is a contract with whoever wrote one: a change to the schema or to the loader must
//! never turn a manifest that loaded into one that is refused. This test collects every manifest
//! the repository holds as a file or as a documentation example, so a manifest added later is
//! covered by being added, and sends each one through the steps the loader takes on a manifest
//! before it reads a pipeline: parse, the schema and the lowering, the resolution of references and
//! parameters, the component findings, and the two defects of a `config_schema`.
//!
//! What it collects:
//! - every `*.yaml` and `*.yml` file that has a `kind: manifest` line at column 0 (the official
//!   sources, one folder per published version, the examples of `docs/`, the fixtures of the tests,
//!   the corpus of the fuzzers);
//! - every ```` ```yaml ```` block of a `*.md` page that has such a line.
//!
//! What it does not collect: a manifest written inline in a Rust test (those are exercised by the
//! test that owns them), and a manifest embedded in a shell script.
//!
//! The reference page `docs/reference/runnel-manifest.md` is covered by
//! `native_manifest::tests::every_manifest_of_the_reference_lowers_and_resolves`, which checks its
//! examples one by one with the same steps; it is skipped here so that one page is not checked
//! twice.
use serde_json::Value;
use std::path::{Path, PathBuf};

/// Directories that never hold a manifest to keep: version control and build output.
const NOT_SCANNED: [&str; 3] = [".git", "target", "node_modules"];

/// Pages whose manifests another test checks (path from the repository root, and where).
const CHECKED_ELSEWHERE: [(&str, &str); 1] = [(
    "docs/reference/runnel-manifest.md",
    "native_manifest::tests::every_manifest_of_the_reference_lowers_and_resolves",
)];

fn repository() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// A line that says the document is a manifest, at column 0 (an indented one belongs to some other
/// document that merely contains the words).
fn declares_manifest(text: &str) -> bool {
    text.lines().any(|line| line.trim_end() == "kind: manifest")
}

/// `(origin, yaml)` of every manifest in `directory`, depth first, in name order.
fn collect(root: &Path, directory: &Path, found: &mut Vec<(String, String)>) {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(directory)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", directory.display()))
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_owned();
        let relative = path
            .strip_prefix(root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if path.is_dir() {
            if !NOT_SCANNED.contains(&name.as_str()) {
                collect(root, &path, found);
            }
            continue;
        }
        let extension = path.extension().and_then(|extension| extension.to_str());
        if !matches!(extension, Some("yaml" | "yml" | "md")) {
            continue;
        }
        // A file that is not text is not a document that holds a manifest.
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        if extension == Some("md") {
            if CHECKED_ELSEWHERE.iter().any(|(page, _)| *page == relative) {
                continue;
            }
            for (index, block) in text.split("```yaml\n").skip(1).enumerate() {
                let Some((yaml, _)) = block.split_once("```") else {
                    continue;
                };
                if declares_manifest(yaml) {
                    found.push((format!("{relative}#yaml-block-{}", index + 1), yaml.into()));
                }
            }
        } else if declares_manifest(&text) {
            found.push((relative, text));
        }
    }
}

fn corpus() -> Vec<(String, String)> {
    let root = repository();
    let mut found = Vec::new();
    collect(&root, &root, &mut found);
    found
}

/// The steps the loader takes on a manifest, up to the configuration of a pipeline: what it
/// refuses here, it refuses every pipeline that names the manifest.
fn load(yaml: &str) -> Result<(), String> {
    let document =
        crate::document::parse_document(yaml.as_bytes(), "source", Path::new("manifest.yaml"))
            .map_err(|error| format!("is not readable: {error:?}"))?;
    crate::adapters::require_runnel_manifest(&document)
        .map_err(|error| format!("is not a runnel/v1 manifest: {error:?}"))?;
    crate::extensions::forbid_forged(&document)
        .map_err(|error| format!("names an extension class: {error:?}"))?;
    let graph = crate::native_manifest::lower(&document)
        .map_err(|error| format!("is refused by the schema or the lowering: {error}"))?;
    let mut resolved =
        crate::manifest::resolve(&graph).map_err(|error| format!("does not resolve: {error:?}"))?;
    // The loader checks the graph with the dynamic stream groups left out: it expands them first.
    if let Some(groups) = resolved.get_mut("dynamic_streams") {
        *groups = Value::Array(Vec::new());
    }
    let findings = crate::components::graph_findings(&resolved);
    if !findings.is_empty() {
        return Err(format!("has component findings: {findings:?}"));
    }
    if let Some(schema) = document.get("config_schema") {
        let open = crate::check_config_schema_closed(schema);
        if !open.is_empty() {
            return Err(format!("has an open config_schema: {open:?}"));
        }
        let mut schema = schema.clone();
        crate::execution::dedupe_required(&mut schema);
        crate::native_manifest::config_validator(&schema)
            .map_err(|error| format!("has a config_schema that does not compile: {error}"))?;
    }
    let undeclared = crate::check_config_keys_declared(&document);
    if !undeclared.is_empty() {
        return Err(format!("reads undeclared config keys: {undeclared:?}"));
    }
    Ok(())
}

/// Every manifest the repository keeps loads. A failure names the file (or the page and the block)
/// and the step. A manifest that no longer loads is either a regression of the loader or a
/// deliberate break of the manifest contract: the second needs the owner's decision and a
/// migration for every user, never an edit of the example.
#[test]
fn every_manifest_the_repository_keeps_still_loads() {
    let corpus = corpus();
    let failures: Vec<String> = corpus
        .iter()
        .filter_map(|(origin, yaml)| load(yaml).err().map(|error| format!("{origin}: {error}")))
        .collect();
    assert!(
        failures.is_empty(),
        "{} of {} manifests no longer load:\n{}",
        failures.len(),
        corpus.len(),
        failures.join("\n")
    );
}

/// The collection is not empty by accident (a moved directory, a renamed marker line): it holds
/// the official sources, the examples of `docs/`, and the fixtures of the tests.
#[test]
fn the_corpus_holds_the_official_sources_the_examples_and_the_fixtures() {
    let origins: Vec<String> = corpus().into_iter().map(|(origin, _)| origin).collect();
    for expected in [
        "sources/api/0.1.0/manifest.yaml",
        "sources/gtfs-realtime/0.1.0/manifest.yaml",
        "sources/pokeapi/0.1.0/manifest.yaml",
        "docs/examples/streaming-source/manifest.yaml",
        "runnel/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml",
        "docs/operations/run-locally.md#yaml-block-1",
    ] {
        assert!(
            origins.iter().any(|origin| origin == expected),
            "{expected} is not in the corpus: {origins:?}"
        );
    }
    assert!(
        origins.len() >= 20,
        "only {} manifests in the corpus: {origins:?}",
        origins.len()
    );
}

/// Every published version of every official source is in the corpus, whatever its folder holds
/// now: the index is the list of what users can pin, and each of them must keep loading.
#[test]
fn every_published_version_of_the_index_is_in_the_corpus() {
    let root = repository();
    let index: Value =
        serde_json::from_slice(&std::fs::read(root.join("sources/index.json")).unwrap())
            .expect("sources/index.json is JSON");
    let origins: Vec<String> = corpus().into_iter().map(|(origin, _)| origin).collect();
    let mut listed = 0;
    for (id, source) in index["sources"].as_object().expect("a sources object") {
        for entry in source["versions"].as_array().expect("a versions list") {
            let version = entry["version"].as_str().expect("a version");
            let manifest = format!("sources/{id}/{version}/manifest.yaml");
            assert!(
                origins.contains(&manifest),
                "{manifest} is published in the index but is not in the corpus"
            );
            listed += 1;
        }
    }
    assert!(listed >= 3, "the index lists {listed} versions");
}

/// A manifest the loader refuses is reported, and one it accepts is not: the check can fail.
#[test]
fn a_manifest_the_loader_refuses_fails_the_check() {
    let accepted = r#"api_version: runnel/v1
kind: manifest
id: pokeapi
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties:
    page_size: { type: integer, minimum: 1, maximum: 1000, default: 200 }
base_url: https://pokeapi.co/api/v2/
auth:
  type: none
streams:
  - name: pokemon
    path: pokemon
    method: GET
    records_path: [results]
    pagination:
      type: offset
      page_size: "{{ config.page_size }}"
      offset_param: offset
      limit_param: limit
    schema:
      type: object
      properties:
        name: { type: string }
        url: { type: string, format: uri }
      required: [name, url]
"#;
    load(accepted).unwrap_or_else(|error| panic!("{error}"));
    let unknown_field = format!("{accepted}unknown_top_level_field: true\n");
    assert!(load(&unknown_field).is_err());
    let open_config = accepted.replace("  additionalProperties: false\n", "");
    assert_ne!(open_config, accepted);
    assert!(load(&open_config).is_err());
}
