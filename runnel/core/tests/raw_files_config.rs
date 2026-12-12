//! Raw-file landing configuration (slice 3 of the raw-files design): the manifest's `file_uploader`,
//! the connection's `files` block, the destination refusal and the column profile. Nothing here
//! downloads a file or touches a network.
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use runnel_core::destinations::{
    DestinationFlags, DestinationRegistration, ObjectDestinationContract, TableFormat,
    accepts_files, register, register_table_format,
};
use runnel_core::files::{FILES_UNSUPPORTED_DESTINATION, FilesConfig};
use runnel_core::mapping::file_columns::{FILE_COLUMNS, FileStatus};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The Runnel manifest of the fixture bundle: one record per memo, with the raw file it points to.
/// `files` says how to fetch it; the connection says how much to land.
const MEMOS_MANIFEST: &str = r#"api_version: runnel/v1
kind: manifest
id: memos
version: 0.1.0
base_url: https://api.example.com/
config_schema:
  type: object
  additionalProperties: false
  properties:
    tenant:
      type: string
      default: example
check:
  stream_names: [memo_files]
streams:
  - name: memo_files
    path: survey_memos
    method: GET
    records_path: [entities]
    primary_key: [id]
    files:
      url_path: [memoUris, S, memoUri]
      method: GET
      filename: "{{ config['tenant'] }}/{{ record.surveyId }}/{{ record.id }}.opus"
    schema:
      type: object
      properties:
        id: {type: string}
        surveyId: {type: string}
      required: [id]
"#;

fn fixture_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/raw-files")
}

/// Write the fixture bundle into its own directory, applying `(file, from, to)` text edits (`file`
/// is `manifest.yaml` or `connection.yaml`), and return the Connection document's path. The
/// manifest is [`MEMOS_MANIFEST`] and lands under `manifests/memos/`; the Connection document is
/// the fixture's, written as `connections/connection.yaml`. Each edit must find its text, so a
/// fixture change cannot hide one.
fn variant(case: &str, edits: &[(&str, &str, &str)]) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("raw-files-{case}"));
    let connection = std::fs::read_to_string(
        fixture_dir().join("connections/survey-memos-example/connection.yaml"),
    )
    .unwrap();
    let files = [
        ("manifests/memos/manifest.yaml", MEMOS_MANIFEST.to_owned()),
        ("connections/connection.yaml", connection),
    ];
    for (to_copy, mut text) in files {
        for (file, from, to) in edits.iter().filter(|(file, _, _)| to_copy.ends_with(file)) {
            assert!(text.contains(from), "{file} has no `{from}`");
            text = text.replacen(from, to, 1);
        }
        let target = dir.join(to_copy);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(&target, text).unwrap();
    }
    dir.join("connections/connection.yaml")
}

/// One line per diagnostic: `code [document] path`.
fn refusal(path: &Path) -> Vec<String> {
    common::register_objects();
    register_refusing_destinations();
    runnel_core::load_connection(path, runnel_core::LoadScope::All, None)
        .err()
        .unwrap_or_else(|| panic!("{} must be refused", path.display()))
        .0
        .iter()
        .map(|d| format!("{} [{}] {}", d.code, d.document, d.path))
        .collect()
}

/// A case name, its `(file, from, to)` edits and the diagnostics it must give.
type Case<'a> = (&'a str, Vec<(&'a str, &'a str, &'a str)>, Vec<&'a str>);

struct RefusingFormat;
impl TableFormat for RefusingFormat {
    fn name(&self) -> &'static str {
        "files-refusing-format"
    }
    fn validate(&self, _: &serde_json::Value, _: usize, _: &mut Vec<runnel_core::Diagnostic>) {}
}

fn register_refusing_destinations() {
    // Both calls return an error or false when a sibling test already registered the name.
    let _ = register(DestinationRegistration {
        destination_type: "plain-objects",
        contract: Arc::new(
            ObjectDestinationContract::new("plain-objects").with_uri_prefix("mem://"),
        ),
        flags: DestinationFlags::default(),
        terminal_records: None,
    });
    // A destination that takes files and has no manifest in the catalog, so a table format of this
    // test can be named in its values.
    let _ = register(DestinationRegistration {
        destination_type: "file-objects",
        contract: Arc::new(
            ObjectDestinationContract::new("file-objects").with_uri_prefix("mem://"),
        ),
        flags: DestinationFlags {
            accepts_files: true,
            ..DestinationFlags::default()
        },
        terminal_records: None,
    });
    register_table_format(Arc::new(RefusingFormat));
}

#[test]
fn the_design_declaration_loads_on_a_gcs_destination() {
    common::register_objects();
    let loaded =
        runnel_core::load_connection(&variant("design", &[]), runnel_core::LoadScope::All, None)
            .expect("manifest files and connection files validate together");
    assert_eq!(loaded.connection_id, "survey-memos-example");
}

#[test]
fn only_a_stream_with_a_files_block_has_a_file_folder() {
    common::register_objects();
    let loaded =
        runnel_core::load_connection(&variant("folder", &[]), runnel_core::LoadScope::All, None)
            .unwrap();
    let key = "[null,\"memo_files\"]".to_owned();
    assert_eq!(
        loaded.file_raw_names().into_iter().collect::<Vec<_>>(),
        [(key.clone(), "memo_files".to_owned())]
    );
    assert_eq!(
        loaded.raw_names().into_iter().collect::<Vec<_>>(),
        [(key, "memo_files".to_owned())]
    );
}

#[test]
fn the_files_block_changes_the_connection_identity_and_nothing_else_does() {
    common::register_objects();
    let with_files = runnel_core::load_connection(
        &variant("identity-base", &[]),
        runnel_core::LoadScope::All,
        None,
    )
    .unwrap();
    let without = variant(
        "identity",
        &[(
            "connection.yaml",
            "      concurrency: 2\n",
            "      concurrency: 1\n",
        )],
    );
    let plain = runnel_core::load_connection(&without, runnel_core::LoadScope::All, None).unwrap();
    assert_ne!(
        with_files.report.connection_semantic_sha256, plain.report.connection_semantic_sha256,
        "a files limit is part of the connection identity"
    );
    assert_eq!(
        with_files.report.source_semantic_sha256, plain.report.source_semantic_sha256,
        "a files limit is not part of the source identity"
    );
}

/// The diagnostics of each refused declaration, as one snapshot table.
#[test]
fn refused_declarations_report_these_diagnostics() {
    let manifest = "manifest.yaml";
    let connection = "connection.yaml";
    let cases: Vec<Case> = vec![
        (
            "post-requester",
            vec![(
                manifest,
                "      method: GET\n      filename",
                "      method: POST\n      filename",
            )],
            vec!["RNL-MANIFEST-INVALID [source] /streams/0/files/method"],
        ),
        (
            "no-filename",
            vec![(
                manifest,
                "      filename: \"{{ config['tenant'] }}/{{ record.surveyId }}/{{ record.id }}.opus\"\n",
                "",
            )],
            vec!["RNL-MANIFEST-INVALID [source] /streams/0/files/filename"],
        ),
        (
            "filename-reads-stream-slice",
            vec![(
                manifest,
                "{{ record.id }}.opus",
                "{{ stream_slice.id }}.opus",
            )],
            vec!["RNL-MANIFEST-INVALID [source] /streams/0/files/filename"],
        ),
        (
            "filename-reads-no-record",
            vec![(
                manifest,
                "{{ config['tenant'] }}/{{ record.surveyId }}/{{ record.id }}.opus",
                "{{ config['tenant'] }}.opus",
            )],
            vec!["RNL-MANIFEST-INVALID [source] /streams/0/files/filename"],
        ),
        (
            "fixed-url",
            vec![(
                manifest,
                "      url_path: [memoUris, S, memoUri]\n      method: GET\n",
                "      request: {url: \"https://fixed.example.com/\"}\n",
            )],
            // The native block has no extractor that a fixed URL leaves unused: one diagnostic.
            vec!["RNL-MANIFEST-INVALID [source] /streams/0/files/request/url"],
        ),
        (
            "no-origins",
            vec![(
                connection,
                "      allowed_origins: [\"https://media.example.com\"]\n",
                "",
            )],
            vec!["RNL-FILES-CONFIG-INVALID [connection] /streams/0/files/allowed_origins"],
        ),
        (
            "http-origin",
            vec![(
                connection,
                "https://media.example.com",
                "http://media.example.com",
            )],
            vec!["RNL-FILES-CONFIG-INVALID [connection] /streams/0/files/allowed_origins/0"],
        ),
        (
            "chunk-not-a-quantum",
            vec![(
                connection,
                "upload_chunk_bytes: 4194304",
                "upload_chunk_bytes: 4194305",
            )],
            vec!["RNL-FILES-CONFIG-INVALID [connection] /streams/0/files/upload_chunk_bytes"],
        ),
        (
            "file-larger-than-run",
            vec![(
                connection,
                "max_file_bytes: 268435456",
                "max_file_bytes: 8589934592",
            )],
            vec!["RNL-FILES-CONFIG-INVALID [connection] /streams/0/files/max_file_bytes"],
        ),
        (
            "unknown-files-field",
            vec![(
                connection,
                "      concurrency: 2\n",
                "      concurrency: 2\n      follow_redirects: true\n",
            )],
            vec!["RNL-FILES-CONFIG-INVALID [connection] /streams/0/files/follow_redirects"],
        ),
    ];
    for (case, edits, expected) in cases {
        assert_eq!(refusal(&variant(case, &edits)), expected, "case {case}");
    }
}

#[test]
fn files_without_a_manifest_file_uploader_are_refused() {
    let without = variant(
        "no-uploader",
        &[(
            "manifest.yaml",
            "    files:\n      url_path: [memoUris, S, memoUri]\n      method: GET\n      filename: \"{{ config['tenant'] }}/{{ record.surveyId }}/{{ record.id }}.opus\"\n",
            "",
        )],
    );
    assert_eq!(
        refusal(&without),
        ["RNL-FILES-UPLOADER-MISSING [connection] /streams/0/files"]
    );
}

#[test]
fn a_destination_without_file_support_refuses_files() {
    let plain = variant(
        "plain",
        &[(
            "connection.yaml",
            "manifest: gcs",
            "manifest: plain-objects",
        )],
    );
    assert_eq!(
        refusal(&plain),
        ["RNL-FILES-UNSUPPORTED-DESTINATION [connection] /streams/0/files"]
    );
    let diagnostics = runnel_core::load_connection(&plain, runnel_core::LoadScope::All, None)
        .err()
        .unwrap()
        .0;
    assert!(
        diagnostics[0]
            .message
            .starts_with(FILES_UNSUPPORTED_DESTINATION)
    );
}

#[test]
fn a_table_format_refuses_files_unless_it_says_otherwise() {
    let formatted = variant(
        "table-format",
        &[
            ("connection.yaml", "manifest: gcs", "manifest: file-objects"),
            (
                "connection.yaml",
                "    format: parquet\n",
                "    format: parquet\n    table: files-refusing-format\n",
            ),
        ],
    );
    // The same destination without the table format takes the files.
    let plain = variant(
        "table-format-none",
        &[("connection.yaml", "manifest: gcs", "manifest: file-objects")],
    );
    register_refusing_destinations();
    common::register_objects();
    runnel_core::load_connection(&plain, runnel_core::LoadScope::All, None)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(
        refusal(&formatted),
        ["RNL-FILES-UNSUPPORTED-DESTINATION [connection] /streams/0/files"]
    );
    register_refusing_destinations();
    common::register_objects();
    let gcs = json!({"type": "gcs", "bucket": "b"});
    assert!(accepts_files("gcs", &gcs));
    assert!(accepts_files(
        "gcs",
        &json!({"type": "gcs", "table": "files"})
    ));
    assert!(!accepts_files(
        "gcs",
        &json!({"type": "gcs", "table": "files-refusing-format"})
    ));
    assert!(!accepts_files("plain-objects", &gcs));
    assert!(!accepts_files("unregistered-type", &gcs));
}

#[test]
fn the_column_profile_names_eight_columns_and_eight_statuses() {
    assert_eq!(FILE_COLUMNS.len(), 8);
    assert_eq!(FileStatus::ALL.len(), 8);
    assert!(
        FilesConfig::parse(&json!({}), "/files").is_err(),
        "an empty block is refused"
    );
}

#[test]
fn a_file_uploader_stream_without_a_files_block_is_refused() {
    let bare = variant("no-files-block", &[]);
    let text = std::fs::read_to_string(&bare).unwrap();
    let start = text.find("    files:").unwrap();
    let end = text.find("output:").unwrap();
    std::fs::write(&bare, format!("{}{}", &text[..start], &text[end..])).unwrap();
    assert_eq!(
        refusal(&bare),
        ["RNL-FILES-LIMITS-REQUIRED [connection] /streams/0/files"]
    );
}

/// The loader keeps the Connection document as read: YAML here. The raw folders must still find the
/// stream's `files` block and its custom raw name in it.
#[test]
fn the_file_folders_are_found_in_a_yaml_connection() {
    common::register_objects();
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("raw-files-yaml-connection");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("source.yaml"), MEMOS_MANIFEST).unwrap();
    std::fs::write(
        dir.join("connection.yaml"),
        "id: survey-memos-example
config: {tenant: example}
streams:
  - name: memo_files
    sync_mode: full_refresh
    raw_name: media_files
    files:
      allowed_origins: [\"https://media.example.com\"]
      content_types: [audio/ogg]
      max_file_bytes: 1048576
      max_run_bytes: 104857600
      max_files_per_run: 100
      concurrency: 1
      upload_chunk_bytes: 262144
      timeouts: {first_byte_seconds: 10, idle_seconds: 10, file_seconds: 60}
",
    )
    .unwrap();
    std::fs::write(
        dir.join("destination.yaml"),
        "type: gcs\nbucket: example-bucket\nprefix: survey_memos/\nformat: parquet\nwrite_mode: append\nschema: {type: object, properties: {id: {type: string}}}\n",
    )
    .unwrap();
    let loaded = fixture_connection::load(
        &dir.join("source.yaml"),
        &dir.join("connection.yaml"),
        &dir.join("destination.yaml"),
    )
    .unwrap_or_else(|failure| panic!("{failure:?}"));
    let key = "[null,\"memo_files\"]".to_owned();
    assert_eq!(
        loaded.file_raw_names().into_iter().collect::<Vec<_>>(),
        [(key, "media_files".to_owned())]
    );
}
