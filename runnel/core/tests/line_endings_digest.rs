mod common;

use std::path::{Path, PathBuf};

const SOURCE_LF: &str = r#"api_version: runnel/v1
kind: manifest
id: lf-crlf-source
version: 0.1.0
base_url: https://example.invalid/
streams:
  - name: items
    path: items
    records_path:
      - items
    schema:
      type: object
      properties:
        id:
          type: integer
      required:
        - id
"#;

const CONNECTION_LF: &str = r#"api_version: runnel/v1
kind: connection
id: lf-crlf-check
source:
  manifest: lf-crlf-source
destination:
  manifest: gcs
  config:
    bucket: example-bucket
    format: avro
streams:
  - name: items
    sync_mode: full_refresh
output:
  write_mode: overwrite
  schema:
    type: object
    properties:
      id:
        type: integer
    required:
      - id
"#;

fn load_variant(label: &str, crlf: bool) -> runnel_core::ValidatedConfiguration {
    common::register_objects();
    let dir = std::env::temp_dir().join(format!(
        "runnel-eol-digest-{label}-{}",
        uuid::Uuid::new_v4()
    ));
    let convert = |s: &str| {
        if crlf {
            s.replace('\n', "\r\n")
        } else {
            s.to_owned()
        }
    };
    let manifests = dir.join("manifests/lf-crlf-source");
    std::fs::create_dir_all(&manifests).unwrap();
    std::fs::create_dir_all(dir.join("connections")).unwrap();
    let connection = dir.join("connections/connection.yaml");
    std::fs::write(manifests.join("manifest.yaml"), convert(SOURCE_LF)).unwrap();
    std::fs::write(&connection, convert(CONNECTION_LF)).unwrap();
    let loaded =
        runnel_core::load_connection(&connection, runnel_core::LoadScope::All, None).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    loaded
}

#[test]
fn gitattributes_pins_lf_and_semantic_digests_ignore_line_endings() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let gitattributes_path: PathBuf = repo_root.join(".gitattributes");
    let gitattributes = std::fs::read_to_string(&gitattributes_path)
        .expect(".gitattributes must exist at repository root");
    assert!(
        gitattributes
            .lines()
            .any(|l| l.trim() == "* text=auto eol=lf"),
        ".gitattributes must pin '* text=auto eol=lf'"
    );

    let lf = load_variant("lf", false);
    let crlf = load_variant("crlf", true);

    assert_ne!(
        lf.report.source_sha256, crlf.report.source_sha256,
        "raw-byte source_sha256 differs between LF and CRLF"
    );
    assert_ne!(
        lf.report.connection_sha256, crlf.report.connection_sha256,
        "raw-byte connection_sha256 differs between LF and CRLF"
    );
    assert_eq!(
        lf.report.source_semantic_sha256, crlf.report.source_semantic_sha256,
        "semantic source digest must be invariant to LF vs CRLF"
    );
    assert_eq!(
        lf.report.connection_semantic_sha256, crlf.report.connection_semantic_sha256,
        "semantic connection digest must be invariant to LF vs CRLF"
    );
    assert_eq!(
        lf.report.cursor_definition_sha256, crlf.report.cursor_definition_sha256,
        "cursor definition digest must be invariant to LF vs CRLF"
    );
}
