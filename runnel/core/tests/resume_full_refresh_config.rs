//! `resume_full_refresh` is opt-in, and a selection a continuation cannot serve is refused
//! offline, before any source request or bucket write.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use std::path::{Path, PathBuf};

fn project(name: &str) -> PathBuf {
    common::register_objects();
    let dir = std::env::temp_dir().join(format!("runnel-resume-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

const TOKEN_SOURCE: &str = r#"
type: DeclarativeSource
version: 0.1.0
check: {type: CheckStream, stream_names: [items]}
streams:
  - type: DeclarativeStream
    name: items
    retriever:
      type: SimpleRetriever
      requester: {type: HttpRequester, url_base: "https://example.invalid/", path: items}
      paginator:
        type: DefaultPaginator
        pagination_strategy: {type: CursorPagination, cursor_value: "{{ response.next }}"}
        page_token_option: {type: RequestOption, inject_into: request_parameter, field_name: after}
      record_selector:
        type: RecordSelector
        extractor: {type: DpathExtractor, field_path: [items]}
    schema_loader:
      type: InlineSchemaLoader
      schema: {type: object, properties: {id: {type: integer}}, required: [id]}
"#;

const OFFSET_SOURCE: &str = r#"
type: DeclarativeSource
version: 0.1.0
check: {type: CheckStream, stream_names: [items]}
streams:
  - type: DeclarativeStream
    name: items
    retriever:
      type: SimpleRetriever
      requester: {type: HttpRequester, url_base: "https://example.invalid/", path: items}
      paginator:
        type: DefaultPaginator
        pagination_strategy: {type: OffsetIncrement, page_size: 10}
        page_token_option: {type: RequestOption, inject_into: request_parameter, field_name: offset}
      record_selector:
        type: RecordSelector
        extractor: {type: DpathExtractor, field_path: [items]}
    schema_loader:
      type: InlineSchemaLoader
      schema: {type: object, properties: {id: {type: integer}}, required: [id]}
"#;

const CONNECTION: &str = "id: conn\nstreams:\n  - {name: items, sync_mode: full_refresh}\n";

fn destination(extra: &str) -> String {
    format!(
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: overwrite\nschema:\n  type: object\n  properties:\n    id: {{type: integer}}\n  required: [id]\n{extra}"
    )
}

fn load(
    dir: &Path,
    source: &str,
    connection: &str,
    extra: &str,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    std::fs::write(dir.join("source.yaml"), source).unwrap();
    std::fs::write(dir.join("connection.yaml"), connection).unwrap();
    std::fs::write(dir.join("destination.yaml"), destination(extra)).unwrap();
    fixture_connection::load(
        &dir.join("source.yaml"),
        &dir.join("connection.yaml"),
        &dir.join("destination.yaml"),
    )
}

fn refused(
    result: Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure>,
) -> (String, String) {
    let failure = result.err().expect("the configuration is refused");
    let item = failure
        .0
        .iter()
        // A value of the wrong type or out of range is refused by the destination manifest's
        // `config_schema` first; a combination is refused by the destination's own validation.
        .find(|item| {
            item.code == "RNL-DESTINATION-RESUME-INVALID" || item.code == "RNL-VALUE-INVALID"
        })
        .unwrap_or_else(|| panic!("no resume diagnostic: {failure}"));
    (item.path.clone(), item.message.to_owned())
}

#[cfg(feature = "airbyte-import")]
#[test]
fn the_default_changes_nothing_and_the_opt_in_is_visible_on_the_plan() {
    let dir = project("default");
    let plain = load(&dir, TOKEN_SOURCE, CONNECTION, "").unwrap();
    assert!(!plain.plan.resumes_full_refresh());
    let off = load(
        &dir,
        TOKEN_SOURCE,
        CONNECTION,
        "resume_full_refresh: false\n",
    )
    .unwrap();
    assert!(!off.plan.resumes_full_refresh());

    let on = load(
        &dir,
        TOKEN_SOURCE,
        CONNECTION,
        "resume_full_refresh: true\n",
    )
    .unwrap();
    assert_eq!(
        on.plan.continuation_policy().unwrap().max_age,
        std::time::Duration::from_secs(3600)
    );
    let aged = load(
        &dir,
        TOKEN_SOURCE,
        CONNECTION,
        "resume_full_refresh: true\nresume_max_age_seconds: 900\n",
    )
    .unwrap();
    assert_eq!(
        aged.plan.continuation_policy().unwrap().max_age,
        std::time::Duration::from_secs(900)
    );
    // The setting is part of the destination document, so a run's identity sees it.
    assert_ne!(
        plain.report.destination_semantic_sha256,
        on.report.destination_semantic_sha256
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn unsupported_combinations_are_rejected_offline_with_their_reason() {
    let dir = project("rejected");
    let append_deduped =
        destination("resume_full_refresh: true\n").replace("overwrite", "append_deduped");
    let cases: Vec<(&str, &str, &str, String, &str, &str)> = vec![
        // Wrong types and ranges.
        (
            "token",
            CONNECTION,
            "resume_full_refresh: \"yes\"\n",
            String::new(),
            "/destination/config/resume_full_refresh",
            "boolean",
        ),
        (
            "token",
            CONNECTION,
            "resume_max_age_seconds: 900\n",
            String::new(),
            "/destination/config/resume_max_age_seconds",
            "needs resume_full_refresh",
        ),
        (
            "token",
            CONNECTION,
            "resume_full_refresh: true\nresume_max_age_seconds: 59\n",
            String::new(),
            "/destination/config/resume_max_age_seconds",
            "60",
        ),
        (
            "token",
            CONNECTION,
            "resume_full_refresh: true\nresume_max_age_seconds: 604801\n",
            String::new(),
            "/destination/config/resume_max_age_seconds",
            "604800",
        ),
        (
            "token",
            CONNECTION,
            "resume_full_refresh: true\nresume_max_age_seconds: \"1h\"\n",
            String::new(),
            "/destination/config/resume_max_age_seconds",
            "integer",
        ),
        // A deduplicated write mode.
        (
            "token",
            CONNECTION,
            "",
            append_deduped,
            "/destination/config/resume_full_refresh",
            "append or overwrite",
        ),
        // An incremental stream.
        (
            "token",
            "id: conn\nstreams:\n  - {name: items, sync_mode: incremental}\n",
            "resume_full_refresh: true\n",
            String::new(),
            "/destination/config/resume_full_refresh",
            "full-refresh",
        ),
        // Page and offset counts are not tokens a resume can ask for.
        (
            "offset",
            CONNECTION,
            "resume_full_refresh: true\n",
            String::new(),
            "/destination/config/resume_full_refresh",
            "cursor-token pagination",
        ),
    ];
    for (source, connection, extra, replaced, path, needle) in cases {
        let source = if source == "token" {
            TOKEN_SOURCE
        } else {
            OFFSET_SOURCE
        };
        let result = if replaced.is_empty() {
            load(&dir, source, connection, extra)
        } else {
            std::fs::write(dir.join("source.yaml"), source).unwrap();
            std::fs::write(dir.join("connection.yaml"), connection).unwrap();
            std::fs::write(dir.join("destination.yaml"), &replaced).unwrap();
            fixture_connection::load(
                &dir.join("source.yaml"),
                &dir.join("connection.yaml"),
                &dir.join("destination.yaml"),
            )
        };
        let (actual_path, message) = refused(result);
        assert_eq!(actual_path, path, "{extra}{needle}");
        assert!(
            message.contains(needle),
            "{message} should mention {needle}"
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn two_selected_streams_are_rejected_offline() {
    let dir = project("two");
    // A second stream that is as resumable as the first: only the count is wrong.
    let paginator = TOKEN_SOURCE
        .split("      paginator:\n")
        .nth(1)
        .unwrap()
        .split("      record_selector:")
        .next()
        .unwrap();
    let doubled = format!(
        "{}{}",
        TOKEN_SOURCE.trim_end(),
        "\n  - type: DeclarativeStream\n    name: other\n    retriever:\n      type: SimpleRetriever\n      requester: {type: HttpRequester, url_base: \"https://example.invalid/\", path: other}\n      paginator:\n".to_owned()
            + paginator
            + "      record_selector:\n        type: RecordSelector\n        extractor: {type: DpathExtractor, field_path: [items]}\n    schema_loader:\n      type: InlineSchemaLoader\n      schema: {type: object, properties: {id: {type: integer}}, required: [id]}\n"
    );
    let connection = "id: conn\nstreams:\n  - {name: items, sync_mode: full_refresh}\n  - {name: other, sync_mode: full_refresh}\n";
    let (path, message) = refused(load(
        &dir,
        &doubled,
        connection,
        "resume_full_refresh: true\n",
    ));
    assert_eq!(path, "/destination/config/resume_full_refresh");
    assert!(message.contains("one"), "{message}");
}

#[test]
fn a_registered_destination_does_not_accept_the_settings() {
    // BigQuery and DuckDB declare their own fields: an unknown one is refused by name.
    let dir = project("other");
    let destination = "type: duckdb\npath: out.duckdb\nresume_full_refresh: true\n";
    std::fs::write(dir.join("source.yaml"), TOKEN_SOURCE).unwrap();
    std::fs::write(dir.join("connection.yaml"), CONNECTION).unwrap();
    std::fs::write(dir.join("destination.yaml"), destination).unwrap();
    let result = fixture_connection::load(
        &dir.join("source.yaml"),
        &dir.join("connection.yaml"),
        &dir.join("destination.yaml"),
    );
    assert!(result.is_err());
}
