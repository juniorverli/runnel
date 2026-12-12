#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
use super::*;
use crate::tests::FixtureDir;

#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
fn loaded_with_connection(
    fixture: &FixtureDir,
    allow_hosts: Option<&str>,
) -> runnel_core::ValidatedConfiguration {
    let source = fixture.write(
        "manifest.json",
        r#"{"type":"DeclarativeSource","version":"7.28.0",
          "check":{"type":"CheckStream","stream_names":["items"]},
          "streams":[{"type":"DeclarativeStream","name":"items",
            "retriever":{"type":"SimpleRetriever",
              "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
              "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}}]}"#,
    );
    let allow = allow_hosts
        .map(|hosts| format!("network:\n  allow_hosts: {hosts}\n"))
        .unwrap_or_default();
    let connection = fixture.write(
        "connection.yaml",
        &format!(
            "id: egress-loaded\n{allow}streams:\n  - name: items\n    sync_mode: full_refresh\n"
        ),
    );
    let destination = fixture.write(
        "destination.yaml",
        if cfg!(feature = "gcs") {
            "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n"
        } else {
            "type: bigquery\nproject_id: demo-project\ndataset_id: analytics\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n"
        },
    );
    crate::tests::load_files(&source, &connection, &destination).unwrap()
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
#[test]
fn loaded_connection_hosts_are_the_listed_ones() {
    let fixture = FixtureDir::new();
    let loaded = loaded_with_connection(&fixture, Some("[10.0.0.5]"));
    assert_eq!(hosts_from_loaded(&loaded), ["10.0.0.5"]);
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
#[test]
fn loaded_connection_without_a_list_gives_no_hosts() {
    let fixture = FixtureDir::new();
    let loaded = loaded_with_connection(&fixture, None);
    assert!(hosts_from_loaded(&loaded).is_empty());
}
