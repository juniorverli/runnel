//! The Connection document with `source` and `destination` blocks.
mod common;

use runnel_core::{LoadScope, load_connection};
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// A scratch directory, removed on drop.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "runnel-connection-document-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The directories of the repository that hold configuration documents: fixtures, examples,
/// deployment templates and shipped sources. Dated design notes are history and are not read.
const DOCUMENT_ROOTS: &[&str] = &[
    "adapters",
    "common",
    "deploy",
    "destinations",
    "dev",
    "enrich",
    "providers",
    "runnel",
    "transform",
    "sources",
];

/// Every YAML file under `directory`, found recursively.
fn yaml_files(directory: &Path, found: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if !path.file_name().is_some_and(|name| name == "target") {
                yaml_files(&path, found);
            }
        } else if path
            .extension()
            .is_some_and(|extension| extension == "yaml" || extension == "yml")
        {
            found.push(path);
        }
    }
}

/// No document of the repository is in the retired three-document form: none declares
/// `kind: source` or `kind: destination`, and every Connection holds its `source` and its
/// `destination` as a block. The loader that read the old form is deleted, so a file left in it
/// would be a fixture no test can load.
#[test]
fn u10_no_document_of_the_repository_is_in_the_retired_form() {
    let repo = repo_root();
    let mut files = Vec::new();
    for root in DOCUMENT_ROOTS {
        yaml_files(&repo.join(root), &mut files);
    }
    files.sort();
    let (mut connections, mut retired) = (0, Vec::new());
    for file in &files {
        // A file that is not one YAML document (a template, a multi-document manifest) is none of
        // Runnel's documents.
        let Ok(document) = runnel_core::read_document_value(file, "connection") else {
            continue;
        };
        let kind = document.get("kind").and_then(serde_json::Value::as_str);
        let envelope = document
            .get("api_version")
            .and_then(serde_json::Value::as_str)
            == Some("runnel/v1");
        match kind {
            Some("source" | "destination") if envelope => retired.push(file.clone()),
            Some("connection") if envelope => {
                connections += 1;
                let linked = ["source", "destination"]
                    .into_iter()
                    .any(|block| document.get(block).is_some_and(|value| !value.is_object()));
                if linked {
                    retired.push(file.clone());
                }
            }
            _ => {}
        }
    }
    assert!(
        retired.is_empty(),
        "documents in the retired form: {retired:#?}"
    );
    assert!(
        connections >= 8,
        "found only {connections} Connection documents under {DOCUMENT_ROOTS:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Bundles built by hand: a Connection with blocks and the manifests it names.
// ---------------------------------------------------------------------------------------------

fn connection_json() -> serde_json::Value {
    serde_json::json!({
        "api_version": "runnel/v1",
        "kind": "connection",
        "id": "pokeapi-example",
        "source": {"manifest": "pokeapi", "config": {"page_size": 200}},
        "destination": {"manifest": "gcs", "config": {"bucket": "example", "format": "parquet"}},
        "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}],
        "output": {"prefix": "pokeapi/", "write_mode": "overwrite"},
    })
}

/// Writes the PokeAPI manifest as `<bundle>/manifests/<id>/manifest.yaml`.
fn write_manifest(bundle: &Path, id: &str) {
    let directory = bundle.join("manifests").join(id);
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::copy(
        repo_root().join("sources/pokeapi/manifest.yaml"),
        directory.join("manifest.yaml"),
    )
    .unwrap();
}

/// Writes `document` at `<bundle>/<relative>` and returns the path.
fn write_connection(bundle: &Path, relative: &str, document: &serde_json::Value) -> PathBuf {
    let path = bundle.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, serde_json::to_vec_pretty(document).unwrap()).unwrap();
    path
}

/// The (code, document, path) of every diagnostic a load is refused with.
fn refusal(path: &Path) -> Vec<(String, String, String)> {
    match load_connection(path, LoadScope::All, None) {
        Ok(_) => panic!("{} loads", path.display()),
        Err(failure) => failure
            .0
            .into_iter()
            .map(|d| (d.code.to_owned(), d.document.to_owned(), d.path))
            .collect(),
    }
}

fn refused_with(path: &Path, code: &str, document: &str, pointer: &str) {
    let found = refusal(path);
    assert!(
        found.contains(&(code.to_owned(), document.to_owned(), pointer.to_owned())),
        "{code} at {document}{pointer} is not in {found:?}"
    );
}

/// A document of `kind: source` or `kind: destination` is no longer a document of its own: given as
/// the Connection, or embedded in a block, it is refused with a diagnostic that says what to do.
#[test]
fn u1_t2_the_retired_kinds_are_refused_with_what_to_do() {
    common::register_objects();
    let scratch = Scratch::new();
    write_manifest(&scratch.0, "pokeapi");
    for (kind, block) in [
        ("source", "source and destination blocks"),
        ("destination", "source and destination blocks"),
    ] {
        let document = serde_json::json!({"api_version": "runnel/v1", "kind": kind, "id": "x"});
        let path = write_connection(&scratch.0, &format!("connections/{kind}.yaml"), &document);
        let failure = load_connection(&path, LoadScope::All, None).err().unwrap();
        assert_eq!(failure.0.len(), 1, "{failure:?}");
        let diagnostic = &failure.0[0];
        assert_eq!(diagnostic.code, "RNL-DOCUMENT-KIND-RETIRED");
        assert_eq!(diagnostic.path, "/kind");
        assert!(
            diagnostic.message.contains(block)
                && diagnostic.message.contains("manifest by id")
                && diagnostic.message.contains("runnel connection create"),
            "{}",
            diagnostic.message
        );

        // The same document embedded where the block goes.
        let mut embedded = connection_json();
        embedded[kind] = serde_json::json!({"api_version": "runnel/v1", "kind": kind, "id": "x"});
        let path = write_connection(&scratch.0, "connections/embedded.yaml", &embedded);
        refused_with(
            &path,
            "RNL-DOCUMENT-KIND-RETIRED",
            "connection",
            &format!("/{kind}/kind"),
        );
    }
}

/// The bundle is the parent of the nearest folder named `connections`: the layout
/// `connection create` writes, the flat configuration directory, the `gs://` snapshot's
/// `_runnel/config/` and a deeper nesting all find `manifests/<id>/manifest.yaml`; a Connection
/// outside a `connections` folder is refused.
#[test]
fn u2_t3_the_bundle_root_is_the_parent_of_the_nearest_connections_folder() {
    common::register_objects();
    for (bundle, relative) in [
        ("create", "connections/pokeapi-example/connection.yaml"),
        ("flat", "connections/pokeapi-example.yaml"),
        (
            "snapshot",
            "_runnel/config/connections/pokeapi-example.yaml",
        ),
        ("deep", "connections/team/pokeapi-example/connection.yaml"),
    ] {
        let scratch = Scratch::new();
        let root = scratch.0.join(bundle);
        let manifests_at = if bundle == "snapshot" {
            root.join("_runnel/config")
        } else {
            root.clone()
        };
        write_manifest(&manifests_at, "pokeapi");
        let path = write_connection(&root, relative, &connection_json());
        let loaded = load_connection(&path, LoadScope::All, None)
            .unwrap_or_else(|failure| panic!("{bundle}: {failure:?}"));
        assert_eq!(loaded.connection_id, "pokeapi-example", "{bundle}");
    }

    // The nearest `connections` folder wins over an outer one.
    let scratch = Scratch::new();
    write_manifest(&scratch.0.join("inner"), "pokeapi");
    let path = write_connection(
        &scratch.0,
        "connections/inner/connections/pokeapi-example.yaml",
        &connection_json(),
    );
    refused_with(
        &path,
        "RNL-MANIFEST-NOT-FOUND",
        "connection",
        "/source/manifest",
    );

    // Outside a `connections` folder there is no bundle.
    let scratch = Scratch::new();
    write_manifest(&scratch.0, "pokeapi");
    let path = write_connection(
        &scratch.0,
        "pipelines/pokeapi-example.yaml",
        &connection_json(),
    );
    refused_with(&path, "RNL-CONNECTION-BUNDLE-MISSING", "connection", "");
}

/// A manifest id that resolves nowhere is refused where it is written; an id that is no
/// identifier (a path, a link prefix, capitals) is refused as an id; and a source id and a destination
/// id never meet: the slot says which catalog is read, so an id both roles use is not ambiguous.
#[test]
fn u2_t5_missing_and_misplaced_ids_are_refused_where_they_are_written() {
    common::register_objects();
    let scratch = Scratch::new();
    write_manifest(&scratch.0, "pokeapi");
    let at = |document: &serde_json::Value| {
        write_connection(&scratch.0, "connections/c/connection.yaml", document)
    };

    let mut missing_source = connection_json();
    missing_source["source"]["manifest"] = "tickets".into();
    refused_with(
        &at(&missing_source),
        "RNL-MANIFEST-NOT-FOUND",
        "connection",
        "/source/manifest",
    );

    let mut missing_destination = connection_json();
    missing_destination["destination"]["manifest"] = "warehouse".into();
    refused_with(
        &at(&missing_destination),
        "RNL-MANIFEST-NOT-FOUND",
        "connection",
        "/destination/manifest",
    );

    // A bundle cannot hold a destination manifest: the id is read in the compiled catalog only.
    std::fs::create_dir_all(scratch.0.join("manifests/warehouse")).unwrap();
    std::fs::write(
        scratch.0.join("manifests/warehouse/manifest.yaml"),
        std::fs::read(repo_root().join("destinations/gcs/manifest.yaml")).unwrap(),
    )
    .unwrap();
    refused_with(
        &at(&missing_destination),
        "RNL-MANIFEST-NOT-FOUND",
        "connection",
        "/destination/manifest",
    );

    // The destination catalog is not a source catalog, and a source id is no destination.
    let mut swapped = connection_json();
    swapped["source"]["manifest"] = "gcs".into();
    refused_with(
        &at(&swapped),
        "RNL-MANIFEST-NOT-FOUND",
        "connection",
        "/source/manifest",
    );
    let mut swapped = connection_json();
    swapped["destination"]["manifest"] = "pokeapi".into();
    refused_with(
        &at(&swapped),
        "RNL-MANIFEST-NOT-FOUND",
        "connection",
        "/destination/manifest",
    );

    // `official:` and every other way to name a file are no ids.
    for (slot, id) in [
        ("source", "official:pokeapi"),
        ("source", "../pokeapi"),
        ("source", "a/b"),
        ("source", "Pokeapi"),
        ("source", ""),
        ("destination", "gcs/../gcs"),
    ] {
        let mut document = connection_json();
        document[slot]["manifest"] = id.into();
        refused_with(
            &at(&document),
            "RNL-DOCUMENT-ID-INVALID",
            "connection",
            &format!("/{slot}/manifest"),
        );
    }

    // An id that both roles use is not ambiguous: a local source manifest named `gcs` loads as a
    // source while destination `gcs` is the compiled one.
    write_manifest(&scratch.0, "gcs");
    let mut both = connection_json();
    both["source"]["manifest"] = "gcs".into();
    load_connection(&at(&both), LoadScope::All, None).expect("the slot says which catalog is read");
}

/// A file name where a block belongs is the link of the retired three-document form: it is
/// refused where it is written, beside a block or not.
#[test]
fn a_string_link_is_refused_as_the_retired_form() {
    common::register_objects();
    let scratch = Scratch::new();
    write_manifest(&scratch.0, "pokeapi");
    let mut mixed = connection_json();
    mixed["destination"] = "destination.yaml".into();
    let path = write_connection(&scratch.0, "connections/c.yaml", &mixed);
    refused_with(
        &path,
        "RNL-DOCUMENT-KIND-RETIRED",
        "connection",
        "/destination",
    );
}

/// A Connection without a `destination` block is a document the loader reads: its source side is
/// given to the commands that read a source, and a load that compiles what a destination writes
/// refuses it with the code that says which commands need the block.
#[test]
fn g4_a_connection_without_a_destination_gives_its_source_and_refuses_a_full_load() {
    common::register_objects();
    let scratch = Scratch::new();
    write_manifest(&scratch.0, "pokeapi");
    let mut document = connection_json();
    document.as_object_mut().unwrap().remove("destination");
    document.as_object_mut().unwrap().remove("output");
    let path = write_connection(&scratch.0, "connections/c.yaml", &document);

    let (manifest, connection) = runnel_core::read_connection_source(&path).unwrap();
    assert!(manifest.ends_with("manifests/pokeapi/manifest.yaml"));
    assert_eq!(connection["id"], document["id"]);
    assert!(connection.get("destination").is_none());

    refused_with(
        &path,
        "RNL-CONNECTION-DESTINATION-REQUIRED",
        "connection",
        "/destination",
    );
    // The source values are still checked against the manifest's config_schema.
    document["source"]["config"] = serde_json::json!({"no_such_value": 1});
    let path = write_connection(&scratch.0, "connections/invalid.yaml", &document);
    assert!(runnel_core::read_connection_source(&path).is_err());
}

/// What the Connection owns stays out of the destination values, and a value is written once.
#[test]
fn destination_values_cannot_take_connection_owned_names() {
    common::register_objects();
    let scratch = Scratch::new();
    write_manifest(&scratch.0, "pokeapi");
    for (map, name) in [
        ("config", "write_mode"),
        ("config", "table_prefix"),
        ("config", "streams"),
        ("config", "type"),
        ("secrets", "id"),
    ] {
        let mut document = connection_json();
        document["destination"][map] = serde_json::json!({ name: "x" });
        let path = write_connection(&scratch.0, "connections/c.yaml", &document);
        refused_with(
            &path,
            "RNL-DOCUMENT-FIELD-MISPLACED",
            "connection",
            &format!("/destination/{map}/{name}"),
        );
    }
    let mut twice = connection_json();
    twice["destination"]["secrets"] = serde_json::json!({"bucket": "env:BUCKET"});
    let path = write_connection(&scratch.0, "connections/c.yaml", &twice);
    refused_with(
        &path,
        "RNL-DOCUMENT-FIELD-MISPLACED",
        "connection",
        "/destination/secrets/bucket",
    );

    // Source fields do not belong beside the blocks, and each block knows its own fields.
    let mut stray = connection_json();
    stray["config"] = serde_json::json!({"page_size": 5});
    stray["source"]["bucket"] = "x".into();
    stray["destination"]["network"] = serde_json::json!({});
    let path = write_connection(&scratch.0, "connections/c.yaml", &stray);
    for pointer in ["/config", "/source/bucket", "/destination/network"] {
        refused_with(&path, "RNL-DOCUMENT-UNKNOWN-FIELD", "connection", pointer);
    }
}

/// A diagnostic of a merged value names the Connection as written: a source value under
/// `/source`, a destination value under `/destination/config`, an output field under `/output`.
#[test]
fn diagnostics_name_the_values_as_written_in_the_connection() {
    common::register_objects();
    let scratch = Scratch::new();
    write_manifest(&scratch.0, "pokeapi");
    let mut document = connection_json();
    document["source"]["config"]["page_size"] = "many".into();
    let path = write_connection(&scratch.0, "connections/c.yaml", &document);
    let found = refusal(&path);
    assert!(
        found
            .iter()
            .all(|(_, document, _)| document == "connection"),
        "{found:?}"
    );
    assert!(
        found
            .iter()
            .any(|(_, _, pointer)| pointer.starts_with("/source/config/page_size")),
        "{found:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// The value check, at every load of a Connection.
// ---------------------------------------------------------------------------------------------

/// The (code, pointer, message) of every diagnostic a load is refused with.
fn refusal_with_messages(path: &Path) -> Vec<(String, String, String)> {
    match load_connection(path, LoadScope::All, None) {
        Ok(_) => panic!("{} loads", path.display()),
        Err(failure) => failure
            .0
            .into_iter()
            .map(|d| (d.code.to_owned(), d.path, d.message.to_owned()))
            .collect(),
    }
}

/// A Connection edited by hand after it was created is checked again on every load, so
/// `validate` and `run` (both load the Connection) refuse it before any request is made.
#[test]
fn u5_t11_a_hand_edited_connection_is_refused_by_the_load() {
    let scratch = Scratch::new();
    write_manifest(&scratch.0, "pokeapi");
    let mut document = connection_json();
    let path = write_connection(&scratch.0, "connections/example.json", &document);
    load_connection(&path, LoadScope::All, None).expect("the Connection as created loads");

    document["source"]["config"]["page_size"] = serde_json::json!(5000);
    write_connection(&scratch.0, "connections/example.json", &document);
    let found = refusal_with_messages(&path);
    let invalid: Vec<_> = found
        .iter()
        .filter(|(code, _, _)| code == "RNL-VALUE-INVALID")
        .collect();
    assert_eq!(invalid.len(), 1, "{found:?}");
    assert_eq!(invalid[0].1, "/source/config/page_size");
    assert_eq!(
        invalid[0].2,
        "page_size is 5000; the manifest pokeapi allows at most 1000 (maximum)."
    );

    document["source"]["config"] = serde_json::json!({"pagesize": 50});
    write_connection(&scratch.0, "connections/example.json", &document);
    refused_with(
        &path,
        "RNL-VALUE-UNKNOWN",
        "connection",
        "/source/config/pagesize",
    );
}

/// The two defects of a native manifest are refused at the pointer in the manifest, at every load
/// of a Connection that names it.
#[test]
fn u5_a_manifest_with_an_open_schema_or_an_undeclared_key_is_refused() {
    let scratch = Scratch::new();
    write_manifest(&scratch.0, "pokeapi");
    let path = write_connection(&scratch.0, "connections/example.json", &connection_json());
    let manifest = scratch.0.join("manifests/pokeapi/manifest.yaml");
    let original = std::fs::read_to_string(&manifest).unwrap();

    std::fs::write(
        &manifest,
        original.replacen("  additionalProperties: false\n", "", 1),
    )
    .unwrap();
    refused_with(
        &path,
        "RNL-MANIFEST-CONFIG-SCHEMA-OPEN",
        "source",
        "/config_schema",
    );

    std::fs::write(
        &manifest,
        original.replace("{{ config.page_size }}", "{{ config.pagesize }}"),
    )
    .unwrap();
    refused_with(
        &path,
        "RNL-MANIFEST-CONFIG-UNDECLARED",
        "source",
        "/streams/0/pagination/page_size",
    );
}

/// Review finding 5. The values of the destination block are checked against the destination
/// manifest's `config_schema` before the two maps are flattened into the adapter's configuration:
/// an ordinary value under `secrets` is refused where it is written, whatever the adapter would
/// have done with it, and so is a value that breaks a rule of the schema.
#[test]
fn a_destination_block_is_checked_against_the_destination_manifest_before_it_is_flattened() {
    let scratch = Scratch::new();
    write_manifest(&scratch.0, "pokeapi");
    let load_with = |destination: serde_json::Value| {
        let mut document = connection_json();
        document["destination"] = destination;
        let path = write_connection(&scratch.0, "connections/example.json", &document);
        refusal_with_messages(&path)
    };
    let codes = |found: &[(String, String, String)]| -> Vec<(String, String)> {
        found
            .iter()
            .map(|(code, path, _)| (code.clone(), path.clone()))
            .collect()
    };

    // An ordinary value under secrets is not a secret, and the adapter never sees it as one.
    let found = load_with(serde_json::json!({
        "manifest": "local",
        "config": {"format": "parquet"},
        "secrets": {"path": "/srv/runnel/data"},
    }));
    assert!(
        codes(&found).contains(&(
            "RNL-VALUE-NOT-SECRET".to_owned(),
            "/destination/secrets/path".to_owned()
        )),
        "{found:?}"
    );

    // A value that breaks a rule of the schema, at the pointer it is written at.
    let found = load_with(serde_json::json!({
        "manifest": "local",
        "config": {"path": "/srv/runnel/data", "format": "parquet", "compression": "bogus"},
    }));
    assert!(
        codes(&found).contains(&(
            "RNL-VALUE-INVALID".to_owned(),
            "/destination/config/compression".to_owned()
        )),
        "{found:?}"
    );

    // A value the manifest does not declare.
    let found = load_with(serde_json::json!({
        "manifest": "local",
        "config": {"path": "/srv/runnel/data", "format": "parquet", "pth": "x"},
    }));
    assert!(
        codes(&found).contains(&(
            "RNL-VALUE-UNKNOWN".to_owned(),
            "/destination/config/pth".to_owned()
        )),
        "{found:?}"
    );

    // A secret as a plain value under config, and a secret that is not a reference.
    let postgres = |config_secret: Option<&str>, reference: Option<&str>| {
        let mut config = serde_json::json!({"host": "db", "database": "d", "username": "u"});
        let mut block = serde_json::json!({"manifest": "postgres"});
        if let Some(value) = config_secret {
            config["password_secret"] = serde_json::json!(value);
        }
        block["config"] = config;
        if let Some(value) = reference {
            block["secrets"] = serde_json::json!({"password_secret": value});
        }
        block
    };
    let found = load_with(postgres(Some("hunter2"), None));
    assert!(
        codes(&found).contains(&(
            "RNL-INLINE-SECRET".to_owned(),
            "/destination/config/password_secret".to_owned()
        )),
        "{found:?}"
    );
    assert!(
        found
            .iter()
            .all(|(_, _, message)| !message.contains("hunter2")),
        "{found:?}"
    );
    let found = load_with(postgres(None, Some("hunter2")));
    assert!(
        codes(&found).contains(&(
            "RNL-SECRET-REFERENCE-INVALID".to_owned(),
            "/destination/secrets/password_secret".to_owned()
        )),
        "{found:?}"
    );
}
