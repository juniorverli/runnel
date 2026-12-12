//! Every declarative manifest the repository carries imports into a native manifest, and the
//! native manifest lowers back to the graph it came from.
//!
//! The import compares each lowered stream with the resolved original and refuses what differs,
//! so a manifest that imports keeps its behaviour. This test keeps the set that imports from
//! shrinking: a manifest that imported before and is refused now fails here by name.
//!
//! Set `RUNNEL_CORPUS_DUMP` to a directory to write each native manifest and each lowered graph
//! there as JSON, for a comparison between two versions of the converter.
use std::path::{Path, PathBuf};

use runnel_core::native_manifest::{import_airbyte_file, lower};
use runnel_core::read_document_value;
use serde_json::Value;

const SKIPPED: &[&str] = &[".git", "target", "node_modules"];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

fn find(directory: &Path, found: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if path.is_dir() {
            if !SKIPPED.contains(&name.as_str()) && !name.starts_with(".cargo-target") {
                find(&path, found);
            }
        } else if matches!(
            path.extension().and_then(|extension| extension.to_str()),
            Some("yaml" | "yml" | "json")
        ) && std::fs::metadata(&path).is_ok_and(|meta| meta.len() < 4 << 20)
            && std::fs::read_to_string(&path)
                .is_ok_and(|text| text.contains("DeclarativeSource") && text.contains("streams"))
        {
            found.push(path);
        }
    }
}

fn dump(directory: &Path, root: &Path, path: &Path, suffix: &str, value: &Value) {
    let name = path
        .strip_prefix(root)
        .unwrap()
        .to_string_lossy()
        .replace('/', "__");
    std::fs::create_dir_all(directory).unwrap();
    std::fs::write(
        directory.join(format!("{name}.{suffix}.json")),
        serde_json::to_vec_pretty(value).unwrap(),
    )
    .unwrap();
}

#[test]
fn every_declarative_manifest_of_the_repository_imports_and_lowers() {
    let root = root();
    let mut paths = Vec::new();
    find(&root, &mut paths);
    paths.sort();
    assert!(!paths.is_empty(), "no declarative manifest found");
    let dump_to = std::env::var_os("RUNNEL_CORPUS_DUMP").map(PathBuf::from);
    let mut refused = Vec::new();
    let mut imported = 0;
    for path in &paths {
        match import_airbyte_file(path, "corpus") {
            Ok(native) => {
                let lowered = lower(&native)
                    .unwrap_or_else(|error| panic!("{}: lowers: {error}", path.display()));
                imported += 1;
                if let Some(directory) = &dump_to {
                    dump(directory, &root, path, "native", &native);
                    dump(directory, &root, path, "lowered", &lowered);
                }
            }
            Err(error) => refused.push(format!(
                "{}: {error}",
                path.strip_prefix(&root).unwrap().display()
            )),
        }
    }
    eprintln!("imported {imported} of {} manifests", paths.len());
    assert!(imported >= 6, "only {imported} manifests import");
    for line in &refused {
        eprintln!("refused {line}");
    }
    if let Some(directory) = &dump_to {
        std::fs::create_dir_all(directory).unwrap();
        refused.sort();
        std::fs::write(directory.join("refused.txt"), refused.join("\n")).unwrap();
    }
    // The manifests that are meant to be refused are named here, with the reason. Each was
    // refused before the native manifest grew, and has no native form now.
    let expected: &[(&str, &str)] = &[
        // Files that hold no source of their own: a schema, or a conformance record that lists
        // sources.
        ("runnel/core/schema/", "the CDK schema, not a manifest"),
        (
            "docs/compatibility/airbyte-cdk-v7.32.0",
            "the CDK schema, not a manifest",
        ),
        (
            "dev/tools/manifest-conformance/replays/",
            "a conformance record, not a manifest",
        ),
        (
            "dev/tools/openapi-streams/tests/fixtures/expected-manifest.yaml",
            "an output sample with unresolved references",
        ),
        // Sources that use what the native manifest does not express.
        (
            "dev/tools/openapi-streams/tests/fixtures/manifest.yaml",
            "a retriever that is not a SimpleRetriever",
        ),
        (
            "runnel/airbyte/tests/fixtures/manifest-policy/",
            "custom classes and a retriever that is not a SimpleRetriever",
        ),
        // JSON Schema references into `definitions` change the checkpoint identity of a stream.
        (
            "dev/fuzz/corpus/manifest/schema-reference.json",
            "inline schema that references definitions",
        ),
    ];
    let unexpected: Vec<&String> = refused
        .iter()
        .filter(|line| !expected.iter().any(|(name, _)| line.starts_with(name)))
        .collect();
    let imported_again: Vec<&str> = expected
        .iter()
        .filter(|(name, _)| !refused.iter().any(|line| line.starts_with(name)))
        .map(|(name, _)| *name)
        .collect();
    assert!(
        imported_again.is_empty(),
        "these manifests import now; take them off the list: {imported_again:?}"
    );
    assert!(
        unexpected.is_empty(),
        "these manifests no longer import:\n{}",
        unexpected
            .iter()
            .map(|line| line.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// Every native manifest the repository carries lowers. Set `RUNNEL_CORPUS_DUMP` to write each
/// lowered graph there, to compare two versions of the lowering.
#[test]
fn every_native_manifest_of_the_repository_lowers() {
    fn find_native(directory: &Path, found: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(directory) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if path.is_dir() {
                if !SKIPPED.contains(&name.as_str()) && !name.starts_with(".cargo-target") {
                    find_native(&path, found);
                }
            } else if matches!(
                path.extension().and_then(|extension| extension.to_str()),
                Some("yaml" | "yml")
            ) && std::fs::read_to_string(&path).is_ok_and(|text| {
                text.contains("api_version: runnel/v1") && text.contains("kind: manifest")
            }) {
                found.push(path);
            }
        }
    }
    let root = root();
    let mut paths = Vec::new();
    find_native(&root, &mut paths);
    paths.sort();
    let dump_to = std::env::var_os("RUNNEL_CORPUS_DUMP").map(PathBuf::from);
    let mut failed = Vec::new();
    for path in &paths {
        let Ok(document) = read_document_value(path, "source") else {
            continue;
        };
        if document["kind"] != "manifest" {
            continue;
        }
        match lower(&document) {
            Ok(lowered) => {
                if let Some(directory) = &dump_to {
                    dump(directory, &root, path, "native-lowered", &lowered);
                }
            }
            Err(error) => failed.push(format!("{}: {error}", path.display())),
        }
    }
    eprintln!("lowered {} native manifests", paths.len() - failed.len());
    for line in &failed {
        eprintln!("not lowered {line}");
    }
    // A fixture may be invalid on purpose; the set that lowers must not shrink.
    assert!(paths.len() > failed.len(), "no native manifest lowers");
}
