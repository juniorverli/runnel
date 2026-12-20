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

/// The manifests of a folder of `sources/`, oldest first: its own `manifest.yaml`, or, for a
/// versioned source, the one of each `x.y.z` folder in version order (numbers, so `0.10.0` follows
/// `0.9.0`).
fn manifest_files(directory: &Path) -> Vec<std::path::PathBuf> {
    let flat = directory.join("manifest.yaml");
    if flat.is_file() {
        return vec![flat];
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
    let files: Vec<_> = versions
        .into_iter()
        .map(|(_, folder)| folder.join("manifest.yaml"))
        .collect();
    if files.is_empty() { vec![flat] } else { files }
}

/// The manifest of a folder of `sources/`: its own `manifest.yaml`, or, for a versioned source, the
/// one of its newest `x.y.z` folder.
fn manifest_file(directory: &Path) -> std::path::PathBuf {
    manifest_files(directory)
        .pop()
        .expect("manifest_files returns at least one path")
}

fn read_yaml(manifest: &Path) -> serde_json::Value {
    let yaml = fs::read_to_string(manifest)
        .unwrap_or_else(|error| panic!("could not read {}: {error}", manifest.display()));
    serde_saphyr::from_str(&yaml)
        .unwrap_or_else(|error| panic!("invalid YAML in {}: {error}", manifest.display()))
}

fn is_native(doc: &serde_json::Value) -> bool {
    doc["api_version"] == "runnel/v1" && doc["kind"] == "manifest"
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
        // Every published version is read, not only the newest: a user may pin an older one with
        // `id@version`, so a change that refuses it is a break of the manifest contract.
        let files = manifest_files(&directory);
        let newest = read_yaml(files.last().expect("at least one manifest"));
        if is_native(&newest) {
            for manifest in &files {
                let doc = read_yaml(manifest);
                assert!(
                    is_native(&doc),
                    "{} is not a native manifest, but a newer version of {name} is",
                    manifest.display()
                );
                runnel_core::native_manifest::lower(&doc).unwrap_or_else(|error| {
                    panic!(
                        "could not lower {}: {error}. A published version must keep loading: \
                         this is a break of the manifest contract, not a manifest to edit.",
                        manifest.display()
                    )
                });
            }
            native.push(name);
        } else {
            let doc = newest;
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

/// Whether the environment says this is a CI run: GitHub sets `CI=true`, and a value of `false` or
/// `0` or an empty one says it is not.
fn running_in_ci() -> bool {
    std::env::var("CI").is_ok_and(|value| !matches!(value.as_str(), "" | "0" | "false"))
}

/// A file of the base branch, read with git. Two outcomes that `git show` reports alike are told
/// apart here: `Err` says the base itself cannot be read (git is missing, the branch or commit does
/// not exist), and `Ok(None)` says the base is readable and has no such path (nothing was published
/// there). The path is looked up with `git ls-tree`, which succeeds with no output for an absent
/// path.
fn base_file(root: &Path, base: &str, path: &str) -> Result<Option<Vec<u8>>, String> {
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output()
            .map_err(|error| format!("git did not run: {error}"))
    };
    let failed =
        |output: &std::process::Output| String::from_utf8_lossy(&output.stderr).trim().to_owned();
    let commit = git(&[
        "rev-parse",
        "--verify",
        "--quiet",
        &format!("{base}^{{commit}}"),
    ])?;
    if !commit.status.success() {
        return Err(format!("{base} is not a commit this checkout holds"));
    }
    let listed = git(&["ls-tree", "--name-only", base, "--", path])?;
    if !listed.status.success() {
        return Err(failed(&listed));
    }
    if listed.stdout.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    let shown = git(&["show", &format!("{base}:{path}")])?;
    if shown.status.success() {
        Ok(Some(shown.stdout))
    } else {
        Err(failed(&shown))
    }
}

/// The index of the base branch: see `base_file`.
fn base_index(root: &Path, base: &str) -> Result<Option<Vec<u8>>, String> {
    base_file(root, base, "sources/index.json")
}

/// Published versions never change. The index of the base branch (`RUNNEL_SOURCES_INDEX_BASE`,
/// default `origin/main`) is read with git: every entry of it must still be in the index, byte for
/// byte.
///
/// A check that passes because it found nothing to compare with proves nothing, so when the base
/// cannot be read the test fails in two cases: the base was named with `RUNNEL_SOURCES_INDEX_BASE`
/// (somebody asked for that comparison), and `CI` is set (a hosted checkout holds only the commit
/// under test, so the jobs fetch the base first, with `dev/scripts/fetch-sources-index-base.sh`).
/// Only a local run without either says that there is nothing published to compare with and passes.
///
/// A base that can be read and has no index is a different case: the index did not exist there, so
/// nothing was published and there is no entry to compare. That passes with a note, in CI too.
#[test]
fn the_published_entries_of_the_base_index_are_unchanged() {
    let named = std::env::var("RUNNEL_SOURCES_INDEX_BASE")
        .ok()
        .filter(|base| !base.is_empty());
    let required = named.is_some() || running_in_ci();
    let base = named.unwrap_or_else(|| "origin/main".into());
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let shown = match base_index(&root, &base) {
        Ok(Some(shown)) => shown,
        Ok(None) => {
            eprintln!(
                "{base} has no sources/index.json: nothing was published there, so no published entry is compared"
            );
            return;
        }
        Err(reason) => {
            assert!(
                !required,
                "the published index of {base} cannot be read ({reason}), so no published entry was compared. \
                 In CI, fetch the base first: dev/scripts/fetch-sources-index-base.sh; elsewhere, name a base that has \
                 sources/index.json in RUNNEL_SOURCES_INDEX_BASE."
            );
            eprintln!("{base} cannot be read ({reason}): nothing published to compare with");
            return;
        }
    };
    let current = read_index(&fs::read(sources_dir().join("index.json")).unwrap());
    let changed = changed_published_entries(&read_index(&shown), &current);
    assert!(
        changed.is_empty(),
        "published versions changed or disappeared since {base}: {changed:?}. A published version is immutable: publish a new version instead."
    );
}

/// A base that does not exist is an error with git's reason, which the test above turns into a
/// failure whenever the comparison was asked for.
#[test]
fn a_base_that_does_not_exist_cannot_be_read() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let reason = base_index(&root, "runnel-no-such-branch-for-the-index-check")
        .expect_err("a branch that does not exist has no index");
    assert!(!reason.is_empty(), "the failure carries git's reason");
}

/// A base that exists and lacks the path is not an error: it is the case of a base from before the
/// index, and it must not be confused with a base that cannot be read.
#[test]
fn a_readable_base_without_the_path_has_nothing_published() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    // Without git or without a commit (a source archive) there is no base to read at all.
    if base_file(&root, "HEAD", "Cargo.toml").is_err() {
        eprintln!("no git history here: nothing to read a base from");
        return;
    }
    assert_eq!(
        base_file(
            &root,
            "HEAD",
            "sources/runnel-no-such-file-in-the-tree.json"
        ),
        Ok(None)
    );
    assert!(
        matches!(base_file(&root, "HEAD", "Cargo.toml"), Ok(Some(bytes)) if !bytes.is_empty()),
        "a path the base holds is read"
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

/// Every version the index lists lowers, whatever the folders hold: the index is what a user can
/// pin with `id@version`, and a change to the schema or the lowering that refuses an older
/// published manifest breaks that user's pipelines. The failure names the version and its
/// `min_runnel`.
#[test]
fn every_published_version_of_the_index_lowers() {
    let sources = sources_dir();
    let index = read_index(&fs::read(sources.join("index.json")).unwrap());
    let entries = entries_of(&index);
    assert!(!entries.is_empty(), "the index lists no version");
    for (id, entry) in &entries {
        let version = entry["version"].as_str().expect("a version");
        let doc = read_yaml(&sources.join(format!("{id}/{version}/manifest.yaml")));
        assert!(is_native(&doc), "{id} {version} is not a native manifest");
        runnel_core::native_manifest::lower(&doc).unwrap_or_else(|error| {
            panic!(
                "{id} {version} (min_runnel {}) no longer lowers: {error}. A published version must keep loading: this is a break of the manifest contract.",
                entry["min_runnel"]
            )
        });
    }
}

/// Versions are read in version order, numbers and not text, and every folder is read: the check
/// above the index does not depend on how the folders sort.
#[test]
fn every_version_folder_of_a_versioned_source_is_read_in_version_order() {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join("shipped-sources-versions");
    let _ = fs::remove_dir_all(&directory);
    for version in ["0.10.0", "0.9.0", "1.0.0", "0.2.1"] {
        fs::create_dir_all(directory.join(version)).unwrap();
        fs::write(directory.join(version).join("manifest.yaml"), version).unwrap();
    }
    // Not a version: ignored.
    fs::create_dir_all(directory.join("extras")).unwrap();
    fs::write(directory.join("README.md"), "x").unwrap();
    let order: Vec<String> = manifest_files(&directory)
        .iter()
        .map(|path| fs::read_to_string(path).unwrap())
        .collect();
    assert_eq!(order, ["0.2.1", "0.9.0", "0.10.0", "1.0.0"]);
    assert_eq!(
        fs::read_to_string(manifest_file(&directory)).unwrap(),
        "1.0.0"
    );
    // A folder with its own manifest.yaml is not versioned.
    fs::write(directory.join("manifest.yaml"), "flat").unwrap();
    assert_eq!(
        manifest_files(&directory),
        [directory.join("manifest.yaml")]
    );
}

/// The copies of the PokeAPI manifest that tests and the fuzzer read are the shipped file of the
/// version they declare, byte for byte. A fixture that drifts from what ships stops testing what
/// users run; one that must change is changed together with a new published version, never alone.
#[test]
fn the_copies_of_the_pokeapi_manifest_equal_the_shipped_file() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for copy in [
        "runnel/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml",
        "runnel/cli/tests/fixtures/pipeline-create-pokeapi/manifests/pokeapi/manifest.yaml",
        "dev/fuzz/corpus/document/pokeapi-manifest.yaml",
    ] {
        let bytes = fs::read(root.join(copy)).unwrap_or_else(|error| panic!("{copy}: {error}"));
        let doc = read_yaml(&root.join(copy));
        assert_eq!(doc["id"], "pokeapi", "{copy}");
        let version = doc["version"].as_str().expect("a version");
        let shipped = sources_dir().join(format!("pokeapi/{version}/manifest.yaml"));
        let shipped_bytes = fs::read(&shipped)
            .unwrap_or_else(|_| panic!("{copy} declares pokeapi {version}, which does not ship"));
        assert!(
            bytes == shipped_bytes,
            "{copy} differs from sources/pokeapi/{version}/manifest.yaml"
        );
    }
}
