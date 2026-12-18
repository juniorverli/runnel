use runnel_core::sources::SourceType;
use std::fs;
use std::path::Path;

/// `x.y.z` as numbers: three plain numbers, no sign, no leading zero, no suffix.
fn semver(text: &str) -> Option<(u64, u64, u64)> {
    let parts: Vec<&str> = text.split('.').collect();
    if parts.len() != 3 {
        return None;
    }
    let mut numbers = [0u64; 3];
    for (slot, part) in numbers.iter_mut().zip(parts) {
        let plain = !part.is_empty()
            && part.bytes().all(|byte| byte.is_ascii_digit())
            && (part == "0" || !part.starts_with('0'));
        if !plain {
            return None;
        }
        *slot = part.parse().ok()?;
    }
    Some((numbers[0], numbers[1], numbers[2]))
}

/// The manifest of a folder of `sources/`: its own `manifest.yaml`, or, for a versioned source, the
/// one of its newest `x.y.z` folder.
fn manifest_file(directory: &Path) -> std::path::PathBuf {
    let flat = directory.join("manifest.yaml");
    if flat.is_file() {
        return flat;
    }
    let mut versions: Vec<_> = fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_dir())
        .filter_map(|path| {
            let number = semver(path.file_name()?.to_str()?)?;
            Some((number, path))
        })
        .collect();
    versions.sort();
    versions
        .pop()
        .map(|(_, folder)| folder.join("manifest.yaml"))
        .unwrap_or(flat)
}

/// Reads every reference under `sources/`. Returns the names of the native manifests (`kind: manifest`,
/// which must lower) and the names of the other references (the document or config of a source
/// family, which must have the form that family reads). A descriptor with no adapter behind it fails
/// here.
fn read_references() -> (Vec<String>, Vec<String>) {
    let sources = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources");
    let mut native = Vec::new();
    let mut other = Vec::new();

    for entry in fs::read_dir(&sources).unwrap() {
        let directory = entry.unwrap().path();
        if !directory.is_dir() {
            continue;
        }
        // Git tracks no empty directory: one left behind by a local import is not shipped.
        if fs::read_dir(&directory).unwrap().next().is_none() {
            continue;
        }
        let name = directory.file_name().unwrap().to_str().unwrap().to_owned();
        let manifest = manifest_file(&directory);
        let yaml = fs::read_to_string(&manifest)
            .unwrap_or_else(|error| panic!("could not read {}: {error}", manifest.display()));
        let doc: serde_json::Value = serde_saphyr::from_str(&yaml)
            .unwrap_or_else(|error| panic!("invalid YAML in {}: {error}", manifest.display()));
        if doc["api_version"] == "runnel/v1" && doc["kind"] == "manifest" {
            runnel_core::native_manifest::lower(&doc)
                .unwrap_or_else(|error| panic!("could not lower {}: {error}", manifest.display()));
            native.push(name);
        } else {
            assert!(
                is_family_document(&name, &doc),
                "sources/{name} has no adapter that reads it"
            );
            other.push(name);
        }
    }

    native.sort();
    other.sort();
    (native, other)
}

/// Whether a directory whose manifest is not `kind: manifest` holds the document or the config that
/// its source family reads.
fn is_family_document(name: &str, doc: &serde_json::Value) -> bool {
    match name {
        // The PostgreSQL source family (`--features postgres`).
        "postgres" => doc["kind"] == "postgres",
        // The DuckDB source family (`--features duckdb`).
        "duckdb" => doc["kind"] == "duckdb",
        // The MySQL source family (`--features mysql`).
        "mysql" => doc["kind"] == "mysql",
        // The SQL Server source family (`--features mssql`).
        "mssql" => doc["kind"] == "mssql",
        // The BigQuery source family (`--features bigquery`).
        "bigquery" => doc["kind"] == "bigquery",
        // The files source family, which runnel-transform and runnel-enrich register (adapters/files).
        "files" => doc["kind"] == "files",
        // The view source family (`--features view`, adapters/runnel-view).
        "view" => doc["kind"] == "runnel-view",
        // The Google Sheets source family (`--features sheets`): its document holds the tabs and the
        // config_schema of its values.
        "sheets" => {
            doc["sheets"].is_array()
                && doc.as_object().is_some_and(|object| {
                    object
                        .keys()
                        .all(|key| key == "sheets" || key == "config_schema")
                })
        }
        // The derived source family reads the config of its pipeline (common/runtime/src/derived).
        "derived" => {
            doc["config"]["table"].is_string()
                && doc["config"]["primary_key"].is_array()
                && doc["config"]["slot"].is_string()
        }
        _ => false,
    }
}

/// Every directory of `sources/` holds a manifest some documented build reads: a Runnel manifest
/// (`kind: manifest`, which must lower) or the document or config of a source family.
#[test]
fn every_shipped_source_directory_holds_a_manifest_an_adapter_reads() {
    let (native, other) = read_references();
    assert_eq!(native, ["api", "gtfs-realtime", "pokeapi"]);
    assert_eq!(
        other,
        [
            "bigquery", "derived", "duckdb", "files", "mssql", "mysql", "postgres", "sheets",
            "view"
        ]
    );
}

/// The built-in source type has a reference under `sources/`, and every non-native reference names
/// a valid adapter source selector distinct from the built-in type. A native manifest is an API
/// source, so its type is `api`; `pokeapi` is one API written in that form and needs no type name
/// of its own.
#[test]
fn every_source_type_has_a_reference_and_every_typed_reference_names_one() {
    let (_native, other) = read_references();
    let sources = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources");
    assert!(
        manifest_file(&sources.join(SourceType::API.as_str())).is_file(),
        "built-in source type {} has no reference under sources/",
        SourceType::API
    );
    for name in &other {
        assert!(
            SourceType::is_valid_selector(name) && name != SourceType::API.as_str(),
            "sources/{name} is not a valid adapter source selector"
        );
    }
}

// ---- the index of published versions (`sources/index.json`) --------------------------------------

fn sources_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources")
}

fn read_index(bytes: &[u8]) -> serde_json::Value {
    serde_json::from_slice(bytes).expect("sources/index.json is JSON")
}

/// Every `(id, entry)` of an index document.
fn entries_of(index: &serde_json::Value) -> Vec<(String, serde_json::Value)> {
    let mut entries = Vec::new();
    for (id, source) in index["sources"].as_object().expect("a sources object") {
        for entry in source["versions"].as_array().expect("a versions list") {
            entries.push((id.clone(), entry.clone()));
        }
    }
    entries
}

fn is_hex_digest(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// The entries of `base` that `current` no longer holds exactly as they were: a published version
/// never changes and is never withdrawn.
fn changed_published_entries(base: &serde_json::Value, current: &serde_json::Value) -> Vec<String> {
    let current = entries_of(current);
    entries_of(base)
        .into_iter()
        .filter(|(id, entry)| {
            !current
                .iter()
                .any(|(other, candidate)| other == id && candidate == entry)
        })
        .map(|(id, entry)| format!("{id} {}", entry["version"]))
        .collect()
}

/// The files of one entry as `(path, sha256)`.
fn files_of(entry: &serde_json::Value) -> Vec<(String, String)> {
    entry["files"]
        .as_array()
        .expect("a files list")
        .iter()
        .map(|file| {
            (
                file["path"].as_str().expect("a path").to_owned(),
                file["sha256"].as_str().expect("a sha256").to_owned(),
            )
        })
        .collect()
}

#[test]
fn the_index_lists_every_version_file_with_its_digest() {
    let sources = sources_dir();
    let index = read_index(&fs::read(sources.join("index.json")).unwrap());
    assert_eq!(index["schema_version"], 1);
    let mut seen = std::collections::BTreeSet::new();
    let entries = entries_of(&index);
    assert!(!entries.is_empty(), "the index lists no version");
    for (id, entry) in &entries {
        let version = entry["version"].as_str().expect("a version");
        assert!(semver(version).is_some(), "{id} {version} is not x.y.z");
        let minimum = entry["min_runnel"].as_str().expect("a min_runnel");
        assert!(
            semver(minimum).is_some(),
            "{id} {version}: min_runnel {minimum}"
        );
        let date = entry["date"].as_str().expect("a date");
        assert!(
            chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok(),
            "{id} {version}: date {date}"
        );
        assert!(
            seen.insert((id.clone(), version.to_owned())),
            "{id} {version} is listed twice"
        );
        let files = files_of(entry);
        let mut names = std::collections::BTreeSet::new();
        for (path, digest) in &files {
            assert!(is_hex_digest(digest), "{path}: sha256 {digest}");
            let name = path
                .strip_prefix(&format!("{id}/{version}/"))
                .unwrap_or_else(|| panic!("{path} is not under {id}/{version}/"));
            assert!(
                !name.is_empty() && !name.contains('/') && !name.starts_with('.'),
                "{path} is not a plain file name"
            );
            assert!(names.insert(name.to_owned()), "{path} is listed twice");
            let bytes = fs::read(sources.join(path))
                .unwrap_or_else(|error| panic!("{path} is listed but cannot be read: {error}"));
            assert_eq!(
                runnel_core::digest::sha256_hex(&bytes),
                *digest,
                "{path} differs from the digest of the index: a published version never changes, so publish a new version instead"
            );
        }
        assert!(
            names.contains("manifest.yaml"),
            "{id} {version} lists no manifest.yaml"
        );
        let manifest = fs::read(sources.join(format!("{id}/{version}/manifest.yaml"))).unwrap();
        let document: serde_json::Value =
            serde_saphyr::from_str(std::str::from_utf8(&manifest).unwrap()).unwrap();
        assert_eq!(
            document["id"],
            id.as_str(),
            "{id} {version} declares another id"
        );
        assert_eq!(
            document["version"], version,
            "{id} {version} declares another version than its folder"
        );
        assert_eq!(document["kind"], "manifest", "{id} {version}");
    }
}

#[test]
fn every_version_folder_is_listed_and_holds_exactly_the_files_the_index_lists() {
    let sources = sources_dir();
    let index = read_index(&fs::read(sources.join("index.json")).unwrap());
    let listed: std::collections::BTreeMap<(String, String), std::collections::BTreeSet<String>> =
        entries_of(&index)
            .into_iter()
            .map(|(id, entry)| {
                let names = files_of(&entry)
                    .into_iter()
                    .map(|(path, _)| path.rsplit('/').next().unwrap().to_owned())
                    .collect();
                ((id, entry["version"].as_str().unwrap().to_owned()), names)
            })
            .collect();
    let mut found = std::collections::BTreeMap::new();
    for source in fs::read_dir(&sources).unwrap() {
        let source = source.unwrap().path();
        if !source.is_dir() {
            continue;
        }
        let id = source.file_name().unwrap().to_str().unwrap().to_owned();
        for folder in fs::read_dir(&source).unwrap() {
            let folder = folder.unwrap().path();
            let Some(version) = folder
                .file_name()
                .and_then(|name| name.to_str())
                .filter(|name| semver(name).is_some())
            else {
                continue;
            };
            let files: std::collections::BTreeSet<String> = fs::read_dir(&folder)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            found.insert((id.clone(), version.to_owned()), files);
        }
        if listed.keys().any(|(listed_id, _)| *listed_id == id) {
            assert!(
                !source.join("manifest.yaml").exists(),
                "sources/{id} is versioned: its manifest.yaml belongs in a version folder"
            );
        }
    }
    assert_eq!(
        found, listed,
        "the version folders and the index disagree: a folder holds exactly the files its entry lists"
    );
}

#[test]
fn the_image_ships_the_newest_listed_version_of_each_id() {
    let sources = sources_dir();
    let index = read_index(&fs::read(sources.join("index.json")).unwrap());
    let entries = entries_of(&index);
    let allowlist = fs::read_to_string(sources.join("image-manifest-allowlist.sha256")).unwrap();
    let mut ids = Vec::new();
    for line in allowlist
        .lines()
        .filter(|line| !line.trim().is_empty() && !line.starts_with('#'))
    {
        let (digest, path) = line.split_once("  ").expect("digest and path");
        let parts: Vec<&str> = path.split('/').collect();
        assert_eq!(parts.len(), 4, "{path}");
        assert_eq!((parts[0], parts[3]), ("sources", "manifest.yaml"), "{path}");
        let (id, version) = (parts[1], parts[2]);
        ids.push(id.to_owned());
        let newest = entries
            .iter()
            .filter(|(listed, _)| listed == id)
            .filter_map(|(_, entry)| semver(entry["version"].as_str()?))
            .max()
            .unwrap_or_else(|| panic!("{id} is shipped but not in the index"));
        assert_eq!(
            semver(version),
            Some(newest),
            "{id}: the image ships {version}, not the newest listed version"
        );
        let listed = entries
            .iter()
            .find(|(listed, entry)| listed == id && entry["version"] == version)
            .unwrap_or_else(|| panic!("{id} {version} is not in the index"));
        assert!(
            files_of(&listed.1)
                .iter()
                .any(
                    |(listed_path, listed_digest)| path.ends_with(listed_path.as_str())
                        && listed_digest == digest
                ),
            "{path}: the index lists another digest"
        );
    }
    let mut unique = ids.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique, ids, "the allowlist ships one version of each id");
}

#[test]
fn a_published_entry_that_changed_or_disappeared_is_found() {
    let entry = |digest: &str| {
        serde_json::json!({
            "version": "0.1.0", "min_runnel": "0.1.7", "date": "2026-12-18",
            "files": [{"path": "items/0.1.0/manifest.yaml", "sha256": digest}],
        })
    };
    let index = |entries: Vec<serde_json::Value>| serde_json::json!({"schema_version": 1, "sources": {"items": {"versions": entries}}});
    let base = index(vec![entry(&"a".repeat(64))]);
    // A new version beside the published one is fine.
    let mut added = entry(&"b".repeat(64));
    added["version"] = "0.2.0".into();
    added["files"][0]["path"] = "items/0.2.0/manifest.yaml".into();
    assert!(
        changed_published_entries(&base, &index(vec![entry(&"a".repeat(64)), added])).is_empty()
    );
    // The bytes of a published version changed.
    assert_eq!(
        changed_published_entries(&base, &index(vec![entry(&"c".repeat(64))])),
        ["items \"0.1.0\""]
    );
    // A published version was withdrawn.
    assert_eq!(
        changed_published_entries(&base, &index(Vec::new())),
        ["items \"0.1.0\""]
    );
}

/// Published versions never change. The index of the base branch (`RUNNEL_SOURCES_INDEX_BASE`,
/// default `origin/main`) is read with git: every entry of it must still be in the index, byte for
/// byte. Without git, without that branch or without an index on it, there is nothing published to
/// compare with and the test says so.
#[test]
fn the_published_entries_of_the_base_index_are_unchanged() {
    let base = std::env::var("RUNNEL_SOURCES_INDEX_BASE").unwrap_or_else(|_| "origin/main".into());
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let shown = std::process::Command::new("git")
        .arg("-C")
        .arg(&root)
        .args(["show", &format!("{base}:sources/index.json")])
        .output();
    let Some(shown) = shown.ok().filter(|output| output.status.success()) else {
        eprintln!("no sources/index.json at {base}: nothing published to compare with");
        return;
    };
    let current = read_index(&fs::read(sources_dir().join("index.json")).unwrap());
    let changed = changed_published_entries(&read_index(&shown.stdout), &current);
    assert!(
        changed.is_empty(),
        "published versions changed or disappeared since {base}: {changed:?}. A published version is immutable: publish a new version instead."
    );
}

#[test]
fn a_version_is_three_plain_numbers() {
    assert_eq!(semver("0.1.8"), Some((0, 1, 8)));
    for refused in [
        "",
        "1",
        "1.2",
        "1.2.3.4",
        "01.2.3",
        "1.2.x",
        "1.2.3-rc.1",
        "v1.2.3",
    ] {
        assert_eq!(semver(refused), None, "{refused:?}");
    }
}
