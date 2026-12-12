//! The checked-in PokeAPI project pins its output identities, and a Connection that declares
//! `field_mappings` is refused as an unknown field.
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use runnel_core::{ValidatedConfiguration, ValidationFailure};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

/// Pinned on the base commit 52551629d4a30c98186d51a33baf9afc26435ae3, before any deletion.
const POKEAPI_SCHEMA: &str = "d2e28bb3cc74fa227bdbc8a9e44554f336cc56e6ba18fbe02b4128d875e9ac75";
const POKEAPI_FORMAT_DIGEST: &str =
    "e54a1a226ca751b5f60b214c42af08fbf552aa84fe62f1f1fdf6ce94ed564dbd";

fn yaml(path: &Path) -> Value {
    serde_saphyr::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn writing_golden() -> bool {
    std::env::var_os("RUNNEL_WRITE_GOLDEN").is_some()
}

/// The neutral incremental source and its documents, which this test reads as its fixture.
fn fixture_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/migration-incremental")
}

struct Documents {
    directory: PathBuf,
    source: Value,
    connection: Value,
    destination: Value,
}

impl Documents {
    fn maintained(tag: &str) -> Self {
        let dir = fixture_dir();
        Self {
            directory: std::env::temp_dir()
                .join(format!("runnel-no-mappings-{}-{tag}", std::process::id())),
            source: yaml(&dir.join("manifest.yaml")),
            connection: yaml(&dir.join("connection.yaml")),
            destination: yaml(&dir.join("destination.yaml")),
        }
    }

    fn load(&self) -> Result<ValidatedConfiguration, ValidationFailure> {
        std::fs::create_dir_all(&self.directory).unwrap();
        for (name, document) in [
            ("source.json", &self.source),
            ("connection.json", &self.connection),
            ("destination.json", &self.destination),
        ] {
            std::fs::write(
                self.directory.join(name),
                serde_json::to_vec(document).unwrap(),
            )
            .unwrap();
        }
        fixture_connection::load(
            &self.directory.join("source.json"),
            &self.directory.join("connection.json"),
            &self.directory.join("destination.json"),
        )
    }
}

impl Drop for Documents {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn load_pokeapi() -> ValidatedConfiguration {
    let connection = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/pokeapi/connections/pokeapi-example/connection.yaml");
    runnel_core::load_connection(&connection, runnel_core::LoadScope::All, None)
        .expect("the checked-in connection validates")
}

#[test]
fn pokeapi_project_identity_is_pinned() {
    common::register_objects();
    let first = load_pokeapi();
    let second = load_pokeapi();
    assert_eq!(first.output_identity, second.output_identity);
    assert_eq!(
        first.plan.output_identity_of(0),
        second.plan.output_identity_of(0)
    );
    assert_eq!(
        first
            .plan
            .mapper_of(0)
            .map(|mapper| mapper.identity_document().clone()),
        second
            .plan
            .mapper_of(0)
            .map(|mapper| mapper.identity_document().clone()),
    );
    if writing_golden() {
        eprintln!("POKEAPI_SCHEMA={}", first.output_identity.schema);
        eprintln!("POKEAPI_FORMAT_DIGEST={}", first.output_identity.format);
        return;
    }
    assert_eq!(first.output_identity.schema, POKEAPI_SCHEMA);
    assert_eq!(first.output_identity.format, POKEAPI_FORMAT_DIGEST);
}

#[test]
fn connection_declaring_field_mappings_is_rejected_as_unknown_field() {
    common::register_objects();
    let mut docs = Documents::maintained("rejection");
    for field_mappings in [
        json!([]),
        json!([{"stream": {"name": "orders"}, "operations": [{"type": "drop", "path": ["email"]}]}]),
    ] {
        docs.connection["field_mappings"] = field_mappings;
        let failure = match docs.load() {
            Ok(_) => panic!("a connection declaring field_mappings was admitted"),
            Err(failure) => failure,
        };
        assert!(
            failure.0.iter().any(|diagnostic| {
                diagnostic.code == "RNL-DOCUMENT-UNKNOWN-FIELD"
                    && diagnostic.path == "/field_mappings"
            }),
            "unexpected diagnostics: {failure}"
        );
    }
}
