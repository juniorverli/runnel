//! The Connection document with its `source` and `destination` blocks: where each value belongs,
//! what the report digests, and how the retired three-document form is refused.
mod common;

use runnel_core::{Diagnostic, ValidatedConfiguration, ValidationFailure};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

fn sha256_of(path: &Path) -> String {
    hex::encode(Sha256::digest(std::fs::read(path).unwrap()))
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/pokeapi/connections")
        .join(name)
        .join("connection.yaml")
}

#[test]
fn one_destination_serves_two_connections() {
    common::register_objects();
    let first = runnel_core::load_connection(
        &fixture("pokeapi-example"),
        runnel_core::LoadScope::All,
        None,
    )
    .unwrap();
    let second = runnel_core::load_connection(
        &fixture("pokeapi-second"),
        runnel_core::LoadScope::All,
        None,
    )
    .unwrap();

    assert_eq!(first.connection_id, "pokeapi-example");
    assert_eq!(second.connection_id, "pokeapi-second");
    assert_eq!(
        first.report.destination_semantic_sha256,
        second.report.destination_semantic_sha256
    );
    assert_eq!(first.output_identity, second.output_identity);
    assert_eq!(
        first.report.source_semantic_sha256,
        second.report.source_semantic_sha256
    );
    assert_ne!(
        first.report.connection_sha256,
        second.report.connection_sha256
    );
}

/// The report names the Connection document by its bytes as written, and the destination by the
/// values the loader merges from the `destination` block and the `output` block.
#[test]
fn the_report_digests_the_connection_as_written() {
    common::register_objects();
    let loaded = runnel_core::load_connection(
        &fixture("pokeapi-example"),
        runnel_core::LoadScope::All,
        None,
    )
    .unwrap();
    assert_eq!(
        loaded.report.connection_sha256,
        sha256_of(&fixture("pokeapi-example"))
    );
    let merged = serde_json::json!({
        "type": "gcs", "bucket": "replace-with-your-bucket", "format": "parquet",
        "prefix": "pokeapi/", "write_mode": "overwrite"
    });
    assert_eq!(
        loaded.report.destination_sha256,
        hex::encode(Sha256::digest(serde_json::to_vec(&merged).unwrap()))
    );
}

/// The manifest of the fixture bundle is the shipped one, byte for byte.
#[test]
fn the_fixture_bundle_holds_the_shipped_manifest() {
    let bundled = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml");
    assert_eq!(
        sha256_of(&bundled),
        sha256_of(&repo_root().join("sources/pokeapi/manifest.yaml"))
    );
}

/// A temporary bundle holding the shipped manifest under `manifests/pokeapi/`, removed on drop.
struct Staged(PathBuf);

impl Staged {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "runnel-connection-blocks-{}-{tag}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(path.join("manifests/pokeapi")).unwrap();
        std::fs::create_dir_all(path.join("connections")).unwrap();
        std::fs::copy(
            repo_root().join("sources/pokeapi/manifest.yaml"),
            path.join("manifests/pokeapi/manifest.yaml"),
        )
        .unwrap();
        Self(path)
    }

    /// Writes `text` as `connections/<name>`.
    fn write(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join("connections").join(name);
        std::fs::write(&path, text).unwrap();
        path
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const SOURCE: &str = "source:\n  manifest: pokeapi\n  config:\n    page_size: 200\n";
const DESTINATION: &str =
    "destination:\n  manifest: gcs\n  config:\n    bucket: example\n    format: parquet\n";
const HEAD: &str = "api_version: runnel/v1\nkind: connection\nid: pokeapi-example\n";
const TAIL: &str = "streams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n  schema:\n    type: object\n    properties:\n      name: {type: string}\n    required: [name]\n";

/// The Connection document with `source` and `destination` as its two blocks.
fn connection(source: &str, destination: &str) -> String {
    format!("{HEAD}{source}{destination}{TAIL}")
}

/// Stage a bundle with `connection` as its Connection document.
fn stage(tag: &str, connection: &str) -> (Staged, PathBuf) {
    let staged = Staged::new(tag);
    let connection = staged.write("connection.yaml", connection);
    (staged, connection)
}

fn load(connection: &Path) -> Result<ValidatedConfiguration, ValidationFailure> {
    runnel_core::load_connection(connection, runnel_core::LoadScope::All, None)
}

/// The diagnostics a load failed with; panics when it loads.
fn failure_of(result: Result<ValidatedConfiguration, ValidationFailure>) -> Vec<Diagnostic> {
    match result {
        Ok(_) => panic!("the document set should not load"),
        Err(failure) => failure.0,
    }
}

fn assert_reports(
    result: Result<ValidatedConfiguration, ValidationFailure>,
    code: &str,
    document: &str,
    path: &str,
) {
    let diagnostics = failure_of(result);
    assert!(
        diagnostics
            .iter()
            .any(|d| d.code == code && d.document == document && d.path == path),
        "expected {code} at {document} {path}, got {diagnostics:?}"
    );
}

#[test]
fn connection_owned_field_in_the_destination_is_misplaced() {
    common::register_objects();
    let destination = format!("{DESTINATION}    write_mode: append\n");
    let (_staged, path) = stage("misplaced-destination", &connection(SOURCE, &destination));
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-FIELD-MISPLACED",
        "connection",
        "/destination/config/write_mode",
    );
}

#[test]
fn source_config_outside_the_source_block_is_refused() {
    common::register_objects();
    let text = format!(
        "{}config:\n  page_size: 1\n",
        connection(SOURCE, DESTINATION)
    );
    let (_staged, path) = stage("misplaced-config", &text);
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-UNKNOWN-FIELD",
        "connection",
        "/config",
    );
}

#[test]
fn source_secret_references_outside_the_source_block_are_refused() {
    common::register_objects();
    let text = format!(
        "{}secrets:\n  token: projects/x/secrets/y/versions/1\n",
        connection(SOURCE, DESTINATION)
    );
    let (_staged, path) = stage("misplaced-secrets", &text);
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-UNKNOWN-FIELD",
        "connection",
        "/secrets",
    );
}

#[test]
fn a_destination_field_inside_output_is_misplaced() {
    common::register_objects();
    let text = format!("{}  bucket: example\n", connection(SOURCE, DESTINATION));
    let (_staged, path) = stage("misplaced-output", &text);
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-FIELD-MISPLACED",
        "connection",
        "/output/bucket",
    );
}

#[test]
fn streams_in_the_source_block_are_refused() {
    common::register_objects();
    let source = format!("{SOURCE}  streams: []\n");
    let (_staged, path) = stage("misplaced-source", &connection(&source, DESTINATION));
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-UNKNOWN-FIELD",
        "connection",
        "/source/streams",
    );
}

#[test]
fn a_prefix_in_the_destination_is_misplaced() {
    common::register_objects();
    for field in ["prefix", "table_prefix", "raw_path"] {
        let destination = format!("{DESTINATION}    {field}: pokeapi\n");
        let (_staged, path) = stage("misplaced-prefix", &connection(SOURCE, &destination));
        assert_reports(
            load(&path),
            "RNL-DOCUMENT-FIELD-MISPLACED",
            "connection",
            &format!("/destination/config/{field}"),
        );
    }
}

#[test]
fn a_wrong_api_version_is_reported() {
    common::register_objects();
    let text = connection(SOURCE, DESTINATION).replace("runnel/v1", "runnel/v2");
    let (_staged, path) = stage("version", &text);
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-VERSION-INVALID",
        "connection",
        "/api_version",
    );
}

#[test]
fn a_missing_or_wrong_kind_is_reported() {
    common::register_objects();
    let text = connection(SOURCE, DESTINATION);
    let (_staged, path) = stage("kind-missing", &text.replace("kind: connection\n", ""));
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-KIND-INVALID",
        "connection",
        "/kind",
    );

    // A Source or Destination document given as the Connection is a retired document, not an
    // unknown kind (design 2026-12-05): the diagnostic says what to do instead.
    for kind in ["source", "destination"] {
        let retired = text.replace("kind: connection", &format!("kind: {kind}"));
        let (_staged, path) = stage("kind-retired", &retired);
        assert_reports(
            load(&path),
            "RNL-DOCUMENT-KIND-RETIRED",
            "connection",
            "/kind",
        );
    }

    let (_staged, path) = stage(
        "kind-unknown",
        &text.replace("kind: connection", "kind: widget"),
    );
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-KIND-INVALID",
        "connection",
        "/kind",
    );
}

#[test]
fn an_invalid_manifest_id_is_reported_in_its_block() {
    common::register_objects();
    for (block, text) in [
        (
            "source",
            connection(
                &SOURCE.replace("manifest: pokeapi", "manifest: Poke Api"),
                DESTINATION,
            ),
        ),
        (
            "destination",
            connection(
                SOURCE,
                &DESTINATION.replace("manifest: gcs", "manifest: GCS Pokeapi"),
            ),
        ),
    ] {
        let (_staged, path) = stage("id", &text);
        assert_reports(
            load(&path),
            "RNL-DOCUMENT-ID-INVALID",
            "connection",
            &format!("/{block}/manifest"),
        );
    }
}

#[test]
fn a_missing_source_block_is_reported_in_the_connection() {
    common::register_objects();
    let (_staged, path) = stage("source-missing", &connection("", DESTINATION));
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-FIELD-MISPLACED",
        "connection",
        "/source",
    );
}

/// The retired three-document form: a Connection that links a Source or a Destination document by
/// file name. Whatever the link is (relative, absolute, with a backslash, to a file that exists or
/// not), it is refused where it is written, and the message says what to do.
#[test]
fn a_linked_source_or_destination_document_is_refused_as_retired() {
    common::register_objects();
    let staged = Staged::new("links");
    staged.write(
        "source.yaml",
        "api_version: runnel/v1\nkind: source\nid: pokeapi\nconfig:\n  page_size: 200\n",
    );
    staged.write(
        "destination.yaml",
        "api_version: runnel/v1\nkind: destination\nid: gcs-pokeapi\ntype: gcs\nbucket: example\nformat: parquet\n",
    );
    std::fs::create_dir_all(staged.0.join("connections/a-directory")).unwrap();
    let absolute = staged.0.join("connections/source.yaml");
    for link in [
        "source.yaml",
        absolute.to_str().unwrap(),
        "'sub\\source.yaml'",
        "absent.yaml",
        "a-directory",
    ] {
        let linked = connection(&format!("source: {link}\n"), DESTINATION);
        let path = staged.write("linked-source.yaml", &linked);
        let diagnostics = failure_of(load(&path));
        let found = diagnostics
            .iter()
            .find(|d| d.code == "RNL-DOCUMENT-KIND-RETIRED" && d.path == "/source")
            .unwrap_or_else(|| panic!("{link}: {diagnostics:?}"));
        assert!(
            found.message.contains("runnel connection create"),
            "{found:?}"
        );
        assert!(
            found
                .message
                .contains("dev/scripts/convert-three-documents.py"),
            "{found:?}"
        );
    }
    let linked = connection(SOURCE, "destination: destination.yaml\n");
    let path = staged.write("linked-destination.yaml", &linked);
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-KIND-RETIRED",
        "connection",
        "/destination",
    );
    // Both links, the whole retired form, are reported together.
    let both = connection("source: source.yaml\n", "destination: destination.yaml\n");
    let path = staged.write("linked-both.yaml", &both);
    let refused: Vec<(&str, String)> = failure_of(load(&path))
        .iter()
        .map(|d| (d.code, d.path.clone()))
        .collect();
    assert_eq!(
        refused,
        [
            ("RNL-DOCUMENT-KIND-RETIRED", "/source".to_owned()),
            ("RNL-DOCUMENT-KIND-RETIRED", "/destination".to_owned()),
        ]
    );
}

#[test]
fn a_missing_manifest_is_reported_in_the_source_block() {
    common::register_objects();
    let source = SOURCE.replace("manifest: pokeapi", "manifest: not-there");
    let (_staged, path) = stage("manifest", &connection(&source, DESTINATION));
    assert_reports(
        load(&path),
        "RNL-MANIFEST-NOT-FOUND",
        "connection",
        "/source/manifest",
    );
}

#[test]
fn retired_connection_field_mappings_are_unknown() {
    common::register_objects();
    let text = format!("{}field_mappings: []\n", connection(SOURCE, DESTINATION));
    let (_staged, path) = stage("field-mappings", &text);
    assert_reports(
        load(&path),
        "RNL-DOCUMENT-UNKNOWN-FIELD",
        "connection",
        "/field_mappings",
    );
}

#[test]
fn an_embedded_source_or_destination_is_refused_as_a_retired_kind() {
    common::register_objects();
    let staged = Staged::new("embedded");
    let mut document: serde_json::Value =
        serde_saphyr::from_str(&connection(SOURCE, DESTINATION)).unwrap();
    document["source"] = serde_json::json!({
        "api_version": "runnel/v1", "kind": "source", "id": "pokeapi", "config": {"page_size": 200}
    });
    document["destination"] = serde_json::json!({
        "api_version": "runnel/v1", "kind": "destination", "id": "gcs-pokeapi", "type": "gcs",
        "bucket": "example", "format": "parquet"
    });
    let inline_path = staged.write("embedded.json", &document.to_string());
    let errors = failure_of(load(&inline_path));
    let refused: Vec<(&str, &str)> = errors
        .iter()
        .map(|error| (error.code, error.path.as_str()))
        .collect();
    assert_eq!(
        refused,
        [
            ("RNL-DOCUMENT-KIND-RETIRED", "/source/kind"),
            ("RNL-DOCUMENT-KIND-RETIRED", "/destination/kind"),
        ]
    );
}

/// The quickstart shape: a connection that declares no schema.
const PLAIN_CONNECTION: &str = "api_version: runnel/v1\nkind: connection\nid: pokeapi-example\nsource:\n  manifest: pokeapi\n  config:\n    page_size: 200\ndestination:\n  manifest: gcs\n  config:\n    bucket: example\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n";

#[test]
fn a_stream_without_a_declared_schema_is_written_with_the_manifest_schema() {
    common::register_objects();
    let (_staged, connection) = stage("manifest-schema", PLAIN_CONNECTION);
    let loaded = load(&connection).unwrap();
    let destination =
        runnel_core::destinations::destination_document(&loaded.destination_bytes).unwrap();
    assert_eq!(
        destination["schema"],
        serde_json::json!({
            "type": "object",
            "properties": {"name": {"type": "string"}, "url": {"type": "string", "format": "uri"}},
            "required": ["name", "url"]
        })
    );
    // The same schema written out gives the same output: the default is not another identity.
    let explicit = format!(
        "{PLAIN_CONNECTION}  schema:\n    type: object\n    properties:\n      name: {{type: string}}\n      url: {{type: string, format: uri}}\n    required: [name, url]\n"
    );
    let (_staged, connection) = stage("manifest-schema-explicit", &explicit);
    let written = load(&connection).unwrap();
    assert_eq!(written.output_identity, loaded.output_identity);
    assert_eq!(
        written.report.destination_semantic_sha256,
        loaded.report.destination_semantic_sha256
    );
}

#[test]
fn a_declared_schema_that_contradicts_the_manifest_is_refused_by_validate() {
    common::register_objects();
    // `name` is a string in the manifest: no record can hold an integer there.
    let whole = format!(
        "{PLAIN_CONNECTION}  schema:\n    type: object\n    properties:\n      name: {{type: integer}}\n"
    );
    let (_staged, connection) = stage("schema-contradiction", &whole);
    assert_reports(
        load(&connection),
        "RNL-DESTINATION-SCHEMA-INCOMPATIBLE",
        "connection",
        "/output/schema/properties/name",
    );
    let own = PLAIN_CONNECTION.replace(
        "    sync_mode: full_refresh\n",
        "    sync_mode: full_refresh\n    schema:\n      type: object\n      properties:\n        name: {type: integer}\n",
    );
    let (_staged, connection) = stage("stream-schema-contradiction", &own);
    assert_reports(
        load(&connection),
        "RNL-DESTINATION-SCHEMA-INCOMPATIBLE",
        "connection",
        "/streams/0/schema/properties/name",
    );
    // A narrower or wider schema of compatible types is the connection's choice.
    let narrower = format!(
        "{PLAIN_CONNECTION}  schema:\n    type: object\n    properties:\n      name: {{type: [string, \"null\"]}}\n"
    );
    let (_staged, connection) = stage("schema-narrower", &narrower);
    load(&connection).unwrap();
}
